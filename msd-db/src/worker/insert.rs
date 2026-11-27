// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

use std::vec;

use msd_request::{InsertResponse, RequestError, RequestKey};
use msd_store::{MsdStore, StoreBatchOp};
use msd_table::{
  Series, Table, Variant, VariantRef, decode_all_series, encode_chunk_v2, get_local_offset,
  now_with_tz, round_ts_with_tz,
};
use rustc_hash::FxHashMap;
use tracing::{debug, trace, warn};

use super::Worker;
use crate::errors::DbError;
use crate::index::IndexItem;
use crate::request::{InsertRequest, MsdRequest};
use crate::schema::TableSchema;
use crate::worker::cache::{CacheValue, LastChunk};

struct LoadedHistChunk {
  seq: u32,
  pk_series: Vec<i64>,
  groups: FxHashMap<u16, (Vec<Series>, bool)>,
}

impl<S: MsdStore> Worker<S> {
  pub(super) fn handle_insert(&mut self, req: InsertRequest) -> Result<InsertResponse, DbError> {
    if req.key.obj.is_empty() {
      return Err(DbError::RequestError(RequestError::InvalidRequest(
        "Object name is required".to_string(),
      )));
    }

    let key = req.key.clone();
    if req.truncate.unwrap_or(false) {
      let schema_opt = self.schema.get(&req.key.table).cloned();
      let removed = self.cache.remove(&req.key);
      let index_len = removed.as_ref().map(|item| item.index.len());
      Self::delete_object_data(&*self.store, schema_opt.as_deref(), &req.key, index_len)?;
    } else {
      self.ensure_cache_initialized(&req.key)?;
    }

    let (resp, chan_table) = self.on_insert_existing(req)?;

    if let Some(table) = chan_table {
      self.on_insert_chan(&key, table)?;
    }
    Ok(resp)
  }

  fn on_insert_existing(
    &mut self,
    mut req: InsertRequest,
  ) -> Result<(InsertResponse, Option<Vec<Option<Table>>>), DbError> {
    let schema = self
      .schema
      .get(&req.key.table)
      .ok_or_else(|| DbError::TableNotFound(req.key.table.clone()))?
      .clone();
    let pk_col = schema.pk_col;
    let round_unit = schema.round_unit;
    let chunk_size = schema.chunk_size;
    let tz_offset = get_local_offset();

    let mut incoming = req.take_table()?;
    incoming.sort_by_pk(false);

    if !self.cache.contains_key(&req.key) {
      self.cache.insert(
        req.key.clone(),
        CacheValue {
          index: vec![IndexItem::default()],
          last: LastChunk::Materialized(schema.new_empty_series()),
          lazy_prev: None,
          state: schema.build_agg_states(),
          chan: schema.clone_chans(),
          last_changed: 0,
          dirty: false,
          last_access: 0,
          cached_bytes: 0,
        },
      );
    }
    let cache = self.cache.get_mut(&req.key).unwrap();
    cache.materialize_for_write(&*self.store, &req.key, &schema)?;

    let cached_last_pk = cache.last_pk(pk_col);
    debug!(
      key = ?req.key,
      cached_last_pk,
      "Found existing cache for insert"
    );

    let mut new_chunks: Vec<(u32, Vec<Series>)> = Vec::new();
    let mut loaded_chunk: Option<LoadedHistChunk> = None;
    let mut last_dirty = false;

    let mut chan_table = cache.chan.as_ref().map(|a| {
      a.iter()
        .map(|c| {
          c.table()
            .and_then(|name| self.schema.get(name))
            .map(|s| s.table.to_empty())
        })
        .collect::<Vec<_>>()
    });

    let LastChunk::Materialized(cols) = &mut cache.last else {
      unreachable!("cache must be materialized after materialize_for_write");
    };
    let index = &mut cache.index;
    let state = &mut cache.state;
    let chan_opt = &mut cache.chan;
    let lazy_prev = &mut cache.lazy_prev;

    let mut incoming_iter = incoming.rows(false);
    while let Some(row) = incoming_iter.next_cached() {
      let raw_pk = row[pk_col].get_datetime().copied().unwrap_or(0);
      let pk = round_ts_with_tz(raw_pk, &round_unit, tz_offset).unwrap_or(raw_pk);
      let cached_row_count = cols.first().map_or(0, |s| s.len());
      let cached_last_pk = cols
        .get(pk_col)
        .and_then(|s| s.get_datetime())
        .and_then(|ts| ts.last())
        .copied()
        .unwrap_or(0);

      // Handle historical rows with pk less than cached last pk
      if cached_row_count > 0 && pk < cached_last_pk {
        let cached_first_pk = cols
          .get(pk_col)
          .and_then(|s| s.get_datetime())
          .and_then(|ts| ts.first())
          .copied()
          .unwrap_or(0);
        if pk >= cached_first_pk {
          // Case 1: pk falls within the range of current last chunk
          if let Some(row_idx) = Self::find_pk_row_in_series(cols, pk_col, pk) {
            Self::overwrite_series_row(cols, row_idx, pk_col, row);
            last_dirty = true;
          } else {
            warn!(
              key = ?req.key,
              incoming_pk = pk,
              cached_last_pk,
              "Skipping row with non-existent pk in cache"
            );
          }
        } else {
          // Case 2: pk is older than current last chunk, search historical chunks in index
          let hist_index = &index[..index.len().saturating_sub(1)];
          let target_seq = hist_index
            .binary_search_by(|item| {
              if pk < item.start {
                std::cmp::Ordering::Greater
              } else if pk > item.end {
                std::cmp::Ordering::Less
              } else {
                std::cmp::Ordering::Equal
              }
            })
            .ok()
            .map(|idx| idx as u32);

          if let Some(seq) = target_seq {
            if loaded_chunk.as_ref().is_some_and(|c| c.seq != seq) {
              if let Some(old) = loaded_chunk.take() {
                Self::flush_hist_groups(&*self.store, &schema, &req.key, old.seq, old.groups)?;
                if lazy_prev.as_ref().is_some_and(|(s, _)| *s == old.seq) {
                  *lazy_prev = None;
                }
              }
            }

            if loaded_chunk.is_none() {
              let (pk_group_id, pk_local) = schema.col_loc[pk_col];
              let data_key = schema.data_key(&req.key.obj, pk_group_id, seq);
              let data = self
                .store
                .get(data_key, &req.key.table)?
                .ok_or_else(|| DbError::ChunkMissing(req.key.clone(), seq))?;
              let (_, pk_group_series) = decode_all_series(&data)?;
              let pk_series = pk_group_series
                .get(pk_local as usize)
                .and_then(|s| s.get_datetime())
                .cloned()
                .unwrap_or_default();
              let mut groups = FxHashMap::default();
              groups.insert(pk_group_id, (pk_group_series, false));
              loaded_chunk = Some(LoadedHistChunk {
                seq,
                pk_series,
                groups,
              });
            }

            if let Some(loaded) = loaded_chunk.as_mut() {
              if let Ok(row_idx) = loaded.pk_series.binary_search(&pk) {
                let hist_rows = loaded.pk_series.len();
                for (col_idx, cell_value) in row.iter().enumerate() {
                  if col_idx == pk_col || cell_value.is_empty() {
                    continue;
                  }
                  let (g, local_idx) = schema.col_loc[col_idx];
                  if !loaded.groups.contains_key(&g) {
                    let data_key = schema.data_key(&req.key.obj, g, seq);
                    let group_series = match self.store.get(data_key, &req.key.table)? {
                      Some(bytes) => decode_all_series(&bytes)?.1,
                      None if schema.is_grouped() && g > 0 => schema.group_global_cols[g as usize]
                        .iter()
                        .map(|&gi| Series::empty_rows(schema.col_types[gi], hist_rows))
                        .collect(),
                      None => return Err(DbError::ChunkMissing(req.key.clone(), seq)),
                    };
                    loaded.groups.insert(g, (group_series, false));
                  }
                  if let Some((group_series, dirty)) = loaded.groups.get_mut(&g) {
                    if let Some(series) = group_series.get_mut(local_idx as usize) {
                      if let Some(cell_mut) = series.get_mut(row_idx) {
                        let _ = cell_mut.set(cell_value.to_variant());
                        *dirty = true;
                      }
                    }
                  }
                }
              } else {
                warn!(
                  key = ?req.key,
                  incoming_pk = pk,
                  seq,
                  "Skipping row with non-existent pk in historical chunk"
                );
              }
            }
          } else {
            // Case 3: pk does not fall into any existing chunk
            warn!(
              key = ?req.key,
              incoming_pk = pk,
              cached_last_pk,
              "Skipping row with non-existent pk"
            );
          }
        }
        continue;
      }

      trace!(
        key = %req.key,
        raw_pk,
        pk,
        cached_last_pk,
        "Processing incoming row"
      );

      if pk == cached_last_pk && cached_row_count > 0 {
        // Update existing row using sparse agg states
        let last_row_idx = cached_row_count - 1;
        for (col_idx, cell_value) in row.iter().enumerate() {
          if col_idx == pk_col || cell_value.is_empty() {
            continue;
          }

          let cell_value: Variant = cell_value.to_variant();
          if let Ok(state_pos) = state.binary_search_by_key(&col_idx, |&(c, _)| c) {
            let agg_state = &mut state[state_pos].1;
            agg_state.update(&cell_value);
            let agg_value = agg_state.get();
            if let Some(cell_mut) = cols[col_idx].get_mut(last_row_idx) {
              let _ = cell_mut.set(agg_value);
            }
          } else if let Some(cell_mut) = cols[col_idx].get_mut(last_row_idx) {
            let _ = cell_mut.set(cell_value);
          }
        }
        last_dirty = true;
      } else {
        // Append new row; check chunk rotation first
        if cached_row_count >= chunk_size {
          assert!(
            !index.is_empty(),
            "Cache index should have at least one item when rotating chunk"
          );
          let seq = (index.len() - 1) as u32;
          let old_cols = std::mem::replace(cols, schema.new_empty_series());
          *lazy_prev = None;
          index.push(IndexItem::default());
          new_chunks.push((seq, old_cols));
        }

        // Reset sparse agg states
        for (_, s) in state.iter_mut() {
          s.reset();
        }

        // Build row with rounded pk
        let mut new_row: Vec<Variant> = row.iter().map(|r| r.clone().into()).collect();
        new_row[pk_col] = Variant::DateTime(pk);

        // Update sparse agg states for this new row
        for (col_idx, s) in state.iter_mut() {
          if *col_idx != pk_col {
            s.update(&new_row[*col_idx]);
          }
        }

        if let Some((chans, tables)) = chan_opt.as_mut().zip(chan_table.as_mut()) {
          for (chan, table) in chans.iter_mut().zip(tables.iter_mut()) {
            if let Some(table) = table {
              if let Err(err) = table.push_row(chan.apply(&new_row)) {
                debug!(
                  key = ?req.key,
                  %err,
                  "Failed to push row to chan table"
                );
              }
            }
          }
        }

        if new_row.len() != cols.len() {
          return Err(DbError::TableError(
            msd_table::TableError::ColumnCountMismatch(cols.len(), new_row.len()),
          ));
        }
        for (series, val) in cols.iter_mut().zip(new_row) {
          series.push(val).map_err(DbError::from)?;
        }

        if let Some(item) = index.last_mut() {
          if item.count == 0 {
            item.start = pk;
          }
          item.count += 1;
          item.end = pk;
        }
        last_dirty = true;
      }
    }

    if let Some(old) = loaded_chunk.take() {
      let seq = old.seq;
      let had_dirty = old.groups.values().any(|(_, d)| *d);
      Self::flush_hist_groups(&*self.store, &schema, &req.key, seq, old.groups)?;
      if had_dirty && lazy_prev.as_ref().is_some_and(|(s, _)| *s == seq) {
        *lazy_prev = None;
      }
    }

    // Flush all rotated historical chunks atomically
    for (seq, chunk_cols) in &new_chunks {
      if lazy_prev.as_ref().is_some_and(|(s, _)| s == seq) {
        *lazy_prev = None;
      }
      Self::flush_chunk_groups(&*self.store, &schema, &req.key, chunk_cols, *seq)?;
    }

    if last_dirty {
      cache.dirty = true;
      cache.last_changed = now_with_tz(tz_offset);
    }
    self.cache.touch_and_refresh(&req.key, None);
    self.maybe_evict_cache(Some(&req.key));
    Ok((Table::default(), chan_table))
  }

  fn flush_hist_groups(
    store: &S,
    schema: &TableSchema,
    key: &RequestKey,
    seq: u32,
    groups: FxHashMap<u16, (Vec<Series>, bool)>,
  ) -> Result<(), DbError> {
    let mut encoded: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for (g, (group_series, dirty)) in groups {
      if !dirty {
        continue;
      }
      let row_count = group_series.first().map_or(0, |s| s.len());
      let data_key = schema.data_key(&key.obj, g, seq).into_bytes();
      let data_val = encode_chunk_v2(group_series.iter(), row_count)?;
      encoded.push((data_key, data_val));
    }
    if encoded.is_empty() {
      return Ok(());
    }
    let ops: Vec<StoreBatchOp<'_>> = encoded
      .iter()
      .map(|(k, v)| StoreBatchOp::Put { key: k, value: v })
      .collect();
    store
      .write_batch(&key.table, &ops)
      .map_err(DbError::from)
  }

  fn find_pk_row_in_series(cols: &[Series], pk_col: usize, pk: i64) -> Option<usize> {
    cols
      .get(pk_col)
      .and_then(|s| s.get_datetime())
      .and_then(|ts| ts.binary_search(&pk).ok())
  }

  fn overwrite_series_row(
    cols: &mut [Series],
    row_idx: usize,
    pk_col: usize,
    row: &[VariantRef<'_>],
  ) {
    for (col_idx, cell_value) in row.iter().enumerate() {
      if col_idx == pk_col || cell_value.is_empty() {
        continue;
      }
      if let Some(series) = cols.get_mut(col_idx) {
        if let Some(cell_mut) = series.get_mut(row_idx) {
          let _ = cell_mut.set(cell_value.to_variant());
        }
      }
    }
  }

  fn on_insert_chan(
    &mut self,
    key: &RequestKey,
    chan_tables: Vec<Option<Table>>,
  ) -> Result<(), DbError> {
    if let Some(chans) = self.cache.get(key).and_then(|cache| cache.chan.as_ref()) {
      for (chan, chan_table) in chans.iter().zip(chan_tables.iter()) {
        if let Some(chan_table) = chan_table {
          for table in chan.tables() {
            let chan_request = InsertRequest {
              key: RequestKey {
                table: table.clone(),
                obj: key.obj.clone(),
              },
              data: msd_request::InsertData::Table(chan_table.clone()),
              truncate: None,
            };

            let (chan_request, _rx) = MsdRequest::insert(chan_request);

            match self.tx.send(chan_request) {
              Ok(_) => {
                debug!(from = %key, to = table.as_str(), "Sent chan insert request");
              }
              Err(e) => {
                warn!("Failed to send chan insert request: {}", e);
              }
            }
          }
        }
      }
    }
    Ok(())
  }
}
