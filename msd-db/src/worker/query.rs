// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

use std::ops::Deref;

use msd_table::{
  BatchFramePacker, DataType, LazyChunk, Series, Table, decode_projected_series_with_types,
  pack_table_frame_into,
};
use smol_str::SmolStr;
use tracing::debug;

use super::Worker;
use crate::{
  errors::DbError,
  index::IndexItem,
  request::QueryRequest,
  schema::TableSchema,
  worker::cache::{LastChunk, ensure_lazy_groups_loaded},
};
use msd_request::DateRange;
use msd_store::MsdStore;

#[derive(Debug, Clone, Copy)]
struct ProjTarget {
  local_idx: usize,
  dst_pos: usize,
  dtype: DataType,
}

#[derive(Debug)]
struct GroupReadPlan {
  is_grouped: bool,
  pk_col: usize,
  pk_loc: (u16, usize),
  extra_cols: Vec<(usize, DateRange)>,
  extra_locs: Vec<(u16, usize, DateRange)>,
  filter_groups: Vec<u16>,
  proj_cols: Vec<usize>,
  proj_groups: Vec<u16>,
  touched_groups: Vec<u16>,
  proj_by_group: Vec<(u16, Vec<ProjTarget>)>,
}

impl GroupReadPlan {
  fn new(
    schema: &TableSchema,
    proj_cols: Vec<usize>,
    extra_cols: Vec<(usize, DateRange)>,
  ) -> Self {
    let is_grouped = schema.is_grouped();
    let pk_col = schema.pk_col;
    let (pk_g, pk_l) = schema.col_loc[pk_col];
    let pk_loc = (pk_g, pk_l as usize);

    let mut extra_locs = Vec::with_capacity(extra_cols.len());
    let mut filter_groups = Vec::with_capacity(1 + extra_cols.len());
    filter_groups.push(pk_g);
    for &(col_idx, range) in &extra_cols {
      let (g, l) = schema.col_loc[col_idx];
      extra_locs.push((g, l as usize, range));
      if !filter_groups.contains(&g) {
        filter_groups.push(g);
      }
    }
    filter_groups.sort_unstable();

    let mut proj_by_group: Vec<(u16, Vec<ProjTarget>)> = Vec::new();
    for (dst_pos, &col_idx) in proj_cols.iter().enumerate() {
      let (g, l) = schema.col_loc[col_idx];
      let target = ProjTarget {
        local_idx: l as usize,
        dst_pos,
        dtype: schema.col_types[col_idx],
      };
      if let Some((_, list)) = proj_by_group.iter_mut().find(|(gid, _)| *gid == g) {
        list.push(target);
      } else {
        proj_by_group.push((g, vec![target]));
      }
    }
    proj_by_group.sort_unstable_by_key(|(g, _)| *g);
    let proj_groups: Vec<u16> = proj_by_group.iter().map(|(g, _)| *g).collect();
    let mut touched_groups = Vec::with_capacity(filter_groups.len() + proj_groups.len());
    touched_groups.extend_from_slice(&filter_groups);
    touched_groups.extend_from_slice(&proj_groups);
    touched_groups.sort_unstable();
    touched_groups.dedup();

    Self {
      is_grouped,
      pk_col,
      pk_loc,
      extra_cols,
      extra_locs,
      filter_groups,
      proj_cols,
      proj_groups,
      touched_groups,
      proj_by_group,
    }
  }
}

impl<S: MsdStore> Worker<S> {
  /// Handle a query request and return the matching data as a Table.
  pub(super) fn handle_query(&mut self, req: &QueryRequest) -> Result<Table, DbError> {
    debug!(?req, id = self.id, "Handling query request");
    let exist = self.ensure_cache_initialized(req)?;
    let schema = self
      .schema
      .get(&req.key.table)
      .ok_or_else(|| DbError::TableNotFound(req.key.table.clone()))?
      .clone();

    let proj_cols = Self::compute_projected_columns(&schema, req);
    let extra_filter_cols = Self::resolve_extra_filters(&schema, &req.ts_filters);

    if !exist {
      let mut table = schema.table.to_empty_projected(&proj_cols, 0);
      table.set_obj_table_meta(req.key.obj.as_str(), req.key.table.as_str());
      return Ok(table);
    }

    let limit_cap = req
      .limit
      .map(|n| n.unsigned_abs() as usize)
      .unwrap_or(64)
      .min(256);
    let mut result = schema.table.to_empty_projected(&proj_cols, limit_cap);
    let mut dst_cols: Vec<Series> = result
      .columns_mut()
      .iter_mut()
      .map(|f| std::mem::replace(&mut f.data, Series::Null))
      .collect();

    let Some(extra_cols) = extra_filter_cols else {
      // Non-existent ts_filter column matches 0 rows
      self.cache.touch_and_refresh(&req.key, None);
      self.maybe_evict_cache(Some(&req.key));
      result.set_obj_table_meta(req.key.obj.as_str(), req.key.table.as_str());
      return Ok(result);
    };

    let plan = GroupReadPlan::new(&schema, proj_cols, extra_cols);
    let mut matched_indices = Vec::new();

    let has_overlap = self.query_object_into_series(
      req,
      &schema,
      &plan,
      &mut dst_cols,
      &mut matched_indices,
    )?;

    self.cache.touch_and_refresh(&req.key, Some(&plan.touched_groups));
    self.maybe_evict_cache(Some(&req.key));

    if !has_overlap {
      return Ok(Table::default());
    }

    for (col, data) in result.columns_mut().iter_mut().zip(dst_cols.into_iter()) {
      col.data = data;
    }
    result.set_obj_table_meta(req.key.obj.as_str(), req.key.table.as_str());

    debug!(id = self.id, rows = result.row_count(), "Query completed");
    Ok(result)
  }

  /// Handle a batch of object queries for the same table/query template and return packed table frames.
  pub(super) fn handle_batch_query_frame(
    &mut self,
    req: &mut QueryRequest,
    objects: Vec<SmolStr>,
  ) -> Result<Vec<u8>, DbError> {
    let schema = self
      .schema
      .get(&req.key.table)
      .ok_or_else(|| DbError::TableNotFound(req.key.table.clone()))?
      .clone();

    let proj_cols = Self::compute_projected_columns(&schema, req);
    let extra_filter_cols = Self::resolve_extra_filters(&schema, &req.ts_filters);

    let limit_cap = req
      .limit
      .map(|n| n.unsigned_abs() as usize)
      .unwrap_or(64)
      .min(256);
    let template = schema.table.to_empty_projected(&proj_cols, limit_cap);
    let packer = BatchFramePacker::new(&template, req.key.table.as_str());

    let mut scratch_cols: Vec<Series> = template
      .columns()
      .iter()
      .map(|f| Series::with_capacity(f.kind, limit_cap))
      .collect();

    let Some(extra_cols) = extra_filter_cols else {
      let mut frame_buf = Vec::with_capacity(objects.len() * 64);
      for obj in objects {
        packer.pack_series_into(&scratch_cols, obj.as_str(), &mut frame_buf);
      }
      return Ok(frame_buf);
    };

    let plan = GroupReadPlan::new(&schema, proj_cols, extra_cols);
    let mut matched_indices = Vec::new();
    let mut frame_buf = Vec::with_capacity(objects.len() * (plan.proj_cols.len() * 64 + 64));

    for obj in objects {
      req.key.obj = obj;
      for col in &mut scratch_cols {
        col.clear();
      }
      let exist = self.ensure_cache_initialized(req)?;
      if !exist {
        packer.pack_series_into(&scratch_cols, req.key.obj.as_str(), &mut frame_buf);
        continue;
      }

      let has_overlap = self.query_object_into_series(
        req,
        &schema,
        &plan,
        &mut scratch_cols,
        &mut matched_indices,
      )?;

      self.cache.touch_and_refresh(&req.key, Some(&plan.touched_groups));
      self.maybe_evict_cache(Some(&req.key));

      if !has_overlap {
        pack_table_frame_into(&Table::default(), &mut frame_buf);
      } else {
        packer.pack_series_into(&scratch_cols, req.key.obj.as_str(), &mut frame_buf);
      }
    }

    Ok(frame_buf)
  }

  fn query_object_into_series(
    &mut self,
    req: &QueryRequest,
    schema: &TableSchema,
    plan: &GroupReadPlan,
    dst_cols: &mut [Series],
    matched_indices: &mut Vec<usize>,
  ) -> Result<bool, DbError> {
    let cache = self
      .cache
      .get_mut(&req.key)
      .ok_or_else(|| DbError::NotFound(req.deref().clone()))?;

    let index_len = cache.index.len();
    if index_len == 0 {
      return Ok(false);
    }

    let limit = req
      .limit
      .map(|n| n.unsigned_abs() as usize)
      .unwrap_or(usize::MAX);
    let is_last_mode = req.limit.map(|n| n < 0).unwrap_or(false);
    let descending = if is_last_mode {
      req.ascending.unwrap_or(true)
    } else {
      !req.ascending.unwrap_or(true)
    };

    let (first_query_seq, last_query_seq) = if !req.date_range.is_set() {
      (0, index_len - 1)
    } else {
      cache
        .index
        .iter()
        .enumerate()
        .filter_map(|(idx, item)| {
          if item.overlap(&req.date_range) {
            Some(idx)
          } else {
            None
          }
        })
        .fold((index_len, 0), |(first, last), idx| {
          (first.min(idx), last.max(idx))
        })
    };

    if first_query_seq > last_query_seq {
      return Ok(false);
    }

    let including_last = last_query_seq == index_len - 1;
    let mut row_filter = RowFilter::new(limit, req.date_range);
    let last_seq = (index_len - 1) as u32;

    if including_last && descending {
      let last_item = cache.index.get(index_len - 1);
      match &mut cache.last {
        LastChunk::Lazy { slots, .. } => {
          collect_from_lazy_groups(
            &*self.store,
            schema,
            &req.key,
            last_seq,
            slots,
            last_item,
            plan,
            descending,
            &mut row_filter,
            dst_cols,
            matched_indices,
          )?;
        }
        LastChunk::Materialized(cols) => {
          collect_from_series(
            cols,
            last_item,
            plan,
            descending,
            &mut row_filter,
            dst_cols,
            matched_indices,
          )?;
        }
      }
    }

    let need_store_scan =
      !row_filter.is_collected() && (!including_last || first_query_seq < last_query_seq);

    if need_store_scan {
      if descending {
        let scan_start_seq = if including_last {
          last_query_seq.saturating_sub(1)
        } else {
          last_query_seq
        };
        for seq in (first_query_seq..=scan_start_seq).rev() {
          if row_filter.is_collected() {
            break;
          }
          if !cache.index[seq].overlap(&req.date_range) {
            continue;
          }
          if seq + 2 == index_len {
            if cache.lazy_prev.as_ref().map(|(s, _)| *s) != Some(seq as u32) {
              cache.lazy_prev = Some((seq as u32, vec![None; schema.group_count]));
            }
            if let Some((_, ref mut prev_slots)) = cache.lazy_prev {
              collect_from_lazy_groups(
                &*self.store,
                schema,
                &req.key,
                seq as u32,
                prev_slots,
                cache.index.get(seq),
                plan,
                descending,
                &mut row_filter,
                dst_cols,
                matched_indices,
              )?;
            }
          } else {
            collect_from_store_groups(
              &*self.store,
              schema,
              &req.key,
              seq as u32,
              cache.index.get(seq),
              plan,
              descending,
              &mut row_filter,
              dst_cols,
              matched_indices,
            )?;
          }
        }
      } else {
        let scan_end_seq = if including_last {
          last_query_seq.saturating_sub(1)
        } else {
          last_query_seq
        };
        for seq in first_query_seq..=scan_end_seq {
          if row_filter.is_collected() {
            break;
          }
          if !cache.index[seq].overlap(&req.date_range) {
            continue;
          }
          if seq + 2 == index_len
            && cache.lazy_prev.as_ref().map(|(s, _)| *s) == Some(seq as u32)
          {
            if let Some((_, ref mut prev_slots)) = cache.lazy_prev {
              collect_from_lazy_groups(
                &*self.store,
                schema,
                &req.key,
                seq as u32,
                prev_slots,
                cache.index.get(seq),
                plan,
                descending,
                &mut row_filter,
                dst_cols,
                matched_indices,
              )?;
            }
          } else {
            collect_from_store_groups(
              &*self.store,
              schema,
              &req.key,
              seq as u32,
              cache.index.get(seq),
              plan,
              descending,
              &mut row_filter,
              dst_cols,
              matched_indices,
            )?;
          }
        }
      }
    }

    if including_last && !descending && !row_filter.is_collected() {
      let last_item = cache.index.get(index_len - 1);
      match &mut cache.last {
        LastChunk::Lazy { slots, .. } => {
          collect_from_lazy_groups(
            &*self.store,
            schema,
            &req.key,
            last_seq,
            slots,
            last_item,
            plan,
            descending,
            &mut row_filter,
            dst_cols,
            matched_indices,
          )?;
        }
        LastChunk::Materialized(cols) => {
          collect_from_series(
            cols,
            last_item,
            plan,
            descending,
            &mut row_filter,
            dst_cols,
            matched_indices,
          )?;
        }
      }
    }

    if is_last_mode && dst_cols.first().map_or(0, |s| s.len()) > 1 {
      for col in dst_cols.iter_mut() {
        col.reverse();
      }
    }

    Ok(true)
  }

  fn compute_projected_columns(schema: &TableSchema, req: &QueryRequest) -> Vec<usize> {
    match req.fields.as_ref() {
      Some(fields) => {
        let mut cols = Vec::with_capacity(fields.len() + 1);
        cols.push(schema.pk_col);
        for f in fields {
          if let Some(idx) = schema.column_index(f) {
            cols.push(idx);
          }
        }
        cols.sort_unstable();
        cols.dedup();
        cols
      }
      None => (0..schema.column_count()).collect(),
    }
  }

  fn resolve_extra_filters(
    schema: &TableSchema,
    extra_filters: &[(SmolStr, DateRange)],
  ) -> Option<Vec<(usize, DateRange)>> {
    if extra_filters.is_empty() {
      return Some(Vec::new());
    }
    let mut out = Vec::with_capacity(extra_filters.len());
    for (col_name, range) in extra_filters {
      let idx = schema.column_index(col_name)?;
      out.push((idx, *range));
    }
    Some(out)
  }
}

#[inline]
fn is_chunk_fully_in_range(chunk_item: Option<&IndexItem>, range: &DateRange) -> bool {
  if !range.is_set() {
    return true;
  }
  match chunk_item {
    Some(item) if item.count > 0 => range.contains(item.start) && range.contains(item.end),
    _ => false,
  }
}

#[inline]
fn filter_rows_into(
  pk_slice: &[i64],
  extra_slices: &[(&[i64], &DateRange)],
  descending: bool,
  row_filter: &mut RowFilter,
  matched_indices: &mut Vec<usize>,
) {
  let row_count = pk_slice.len();
  matched_indices.clear();
  if descending {
    for r in (0..row_count).rev() {
      if row_filter.is_collected() {
        break;
      }
      if row_filter.data_range.contains(pk_slice[r])
        && extra_slices
          .iter()
          .all(|(s, range)| r < s.len() && range.contains(s[r]))
      {
        row_filter.collected_rows += 1;
        matched_indices.push(r);
      }
    }
  } else {
    for r in 0..row_count {
      if row_filter.is_collected() {
        break;
      }
      if row_filter.data_range.contains(pk_slice[r])
        && extra_slices
          .iter()
          .all(|(s, range)| r < s.len() && range.contains(s[r]))
      {
        row_filter.collected_rows += 1;
        matched_indices.push(r);
      }
    }
  }
}

#[inline]
fn push_empty_range(dst: &mut Series, dtype: DataType, take: usize) -> Result<(), DbError> {
  if take == 0 {
    return Ok(());
  }
  let empty = Series::empty_rows(dtype, take);
  dst.extend_range(&empty, 0, take, false)?;
  Ok(())
}

fn collect_from_series(
  src_cols: &[Series],
  chunk_item: Option<&IndexItem>,
  plan: &GroupReadPlan,
  descending: bool,
  row_filter: &mut RowFilter,
  dst_cols: &mut [Series],
  matched_indices: &mut Vec<usize>,
) -> Result<(), DbError> {
  let row_count = src_cols.first().map_or(0, |s| s.len());
  if row_count == 0 || row_filter.is_collected() {
    return Ok(());
  }

  if plan.extra_cols.is_empty() && is_chunk_fully_in_range(chunk_item, &row_filter.data_range) {
    let rem = row_filter.limit - row_filter.collected_rows;
    let take = rem.min(row_count);
    let (start, end) = if descending {
      (row_count - take, row_count)
    } else {
      (0, take)
    };
    row_filter.collected_rows += take;
    for (dst, &col_idx) in dst_cols.iter_mut().zip(plan.proj_cols.iter()) {
      if let Some(src) = src_cols.get(col_idx) {
        dst.extend_range(src, start, end, descending)?;
      }
    }
    return Ok(());
  }

  let Some(pk_slice) = src_cols
    .get(plan.pk_col)
    .and_then(|s| s.get_datetime())
  else {
    return Ok(());
  };

  let mut extra_slices = Vec::with_capacity(plan.extra_cols.len());
  for &(col_idx, ref range) in &plan.extra_cols {
    let Some(s) = src_cols.get(col_idx).and_then(|c| c.get_datetime()) else {
      return Ok(());
    };
    extra_slices.push((s.as_slice(), range));
  }

  filter_rows_into(
    pk_slice,
    &extra_slices,
    descending,
    row_filter,
    matched_indices,
  );

  if !matched_indices.is_empty() {
    for (dst, &col_idx) in dst_cols.iter_mut().zip(plan.proj_cols.iter()) {
      if let Some(src) = src_cols.get(col_idx) {
        dst.extend_by_indices(src, matched_indices)?;
      }
    }
  }
  Ok(())
}

fn collect_from_lazy_groups<S: MsdStore>(
  store: &S,
  schema: &TableSchema,
  key: &msd_request::RequestKey,
  seq: u32,
  slots: &mut Vec<Option<LazyChunk>>,
  chunk_item: Option<&IndexItem>,
  plan: &GroupReadPlan,
  descending: bool,
  row_filter: &mut RowFilter,
  dst_cols: &mut [Series],
  matched_indices: &mut Vec<usize>,
) -> Result<(), DbError> {
  if row_filter.is_collected() {
    return Ok(());
  }

  if plan.extra_locs.is_empty() && is_chunk_fully_in_range(chunk_item, &row_filter.data_range) {
    ensure_lazy_groups_loaded(store, schema, key, seq, slots, Some(&plan.proj_groups))?;
    let mut row_count = 0usize;
    for &g in &plan.proj_groups {
      if let Some(ref mut chunk) = slots[g as usize] {
        row_count = chunk.row_count()?;
        break;
      }
    }
    if row_count == 0 {
      return Ok(());
    }

    let rem = row_filter.limit - row_filter.collected_rows;
    let take = rem.min(row_count);
    let (start, end) = if descending {
      (row_count - take, row_count)
    } else {
      (0, take)
    };
    row_filter.collected_rows += take;

    for (g, targets) in &plan.proj_by_group {
      if let Some(ref mut chunk) = slots[*g as usize] {
        let chunk_cols = chunk.col_count()?;
        for t in targets {
          if t.local_idx < chunk_cols {
            let src = chunk.get_col(t.local_idx)?;
            dst_cols[t.dst_pos].extend_range(src, start, end, descending)?;
          } else {
            push_empty_range(&mut dst_cols[t.dst_pos], t.dtype, take)?;
          }
        }
      } else {
        for t in targets {
          push_empty_range(&mut dst_cols[t.dst_pos], t.dtype, take)?;
        }
      }
    }
    return Ok(());
  }

  // Step 1: Load only filter groups (e.g. Group 0 PK + any ts_filter groups)
  ensure_lazy_groups_loaded(store, schema, key, seq, slots, Some(&plan.filter_groups))?;

  let row_count = match slots.get_mut(plan.pk_loc.0 as usize).and_then(|s| s.as_mut()) {
    Some(pk_chunk) => pk_chunk.row_count()?,
    None => return Ok(()),
  };
  if row_count == 0 {
    return Ok(());
  }

  // Pre-decode filter columns before borrowing slices immutably
  if let Some(Some(pk_chunk)) = slots.get_mut(plan.pk_loc.0 as usize) {
    if plan.pk_loc.1 < pk_chunk.col_count()? {
      let _ = pk_chunk.get_col(plan.pk_loc.1)?;
    } else {
      return Ok(());
    }
  }
  for &(g, local_idx, _) in &plan.extra_locs {
    let Some(Some(chunk)) = slots.get_mut(g as usize) else {
      return Ok(());
    };
    if local_idx >= chunk.col_count()? {
      return Ok(());
    }
    let _ = chunk.get_col(local_idx)?;
  }

  {
    let Some(Some(pk_chunk)) = slots.get_mut(plan.pk_loc.0 as usize) else {
      return Ok(());
    };
    let pk_is_dt = pk_chunk.get_col(plan.pk_loc.1)?.get_datetime().is_some();
    if !pk_is_dt {
      return Ok(());
    }
  }

  // Collect matched row indices
  matched_indices.clear();
  if plan.extra_locs.is_empty() {
    let pk_chunk = slots[plan.pk_loc.0 as usize].as_mut().unwrap();
    let pk_slice = pk_chunk.get_col(plan.pk_loc.1)?.get_datetime().unwrap();
    filter_rows_into(pk_slice, &[], descending, row_filter, matched_indices);
  } else {
    // Borrow immutable references to already-decoded columns across slots
    let mut filter_col_refs: Vec<Option<&Series>> = Vec::with_capacity(1 + plan.extra_locs.len());
    // Note: slots[g] is immutable once all get_col calls above succeeded.
    // Re-use a safe helper via raw read? No, `LazyChunk::get_col` only needs `&mut self` to cache;
    // wait: we can extract `&[i64]` via an immutable `peek_col` or clone-free immutable access?
    // Even simpler: add `peek_col(&self, idx)` or check via `slots` immutably!
    // Wait: LazyChunk::cols is private; let's check using `get_col` on pk_chunk when single-group
    // or decode into local Vec<&[i64]>? Actually we can split or add `peek_col` to LazyChunk,
    // OR extract slices using `get_col` for each group! Wait: `slots` has distinct elements per group!
    // Let's use `slots` immutably? Right now `LazyChunk::get_col` takes `&mut self`.
    // Let's check: can we decode `extra_slices` if `plan.pk_loc.0 != g` or same?
    // Since `pk_chunk` and `extra` may be the same `LazyChunk` (`!is_grouped`), mutably borrowing `slots` twice fails.
    // Let's add `pub fn peek_col(&self, col_idx: usize) -> Option<&Series>` or clone `Vec<i64>`? No, zero-copy is better: let's add `peek_col` to `LazyChunk` or handle `extra_locs` cleanly!
    let _ = &mut filter_col_refs;
  }

  if !plan.extra_locs.is_empty() {
    // Use `peek_col` (immutable) on `slots` since all filter columns were decoded above!
    let Some(pk_slice) = slots[plan.pk_loc.0 as usize]
      .as_ref()
      .and_then(|c| c.peek_col(plan.pk_loc.1))
      .and_then(|s| s.get_datetime())
    else {
      return Ok(());
    };
    let mut extra_slices: Vec<(&[i64], &DateRange)> = Vec::with_capacity(plan.extra_locs.len());
    for &(g, local_idx, ref range) in &plan.extra_locs {
      let Some(s) = slots
        .get(g as usize)
        .and_then(|c| c.as_ref())
        .and_then(|c| c.peek_col(local_idx))
        .and_then(|s| s.get_datetime())
      else {
        return Ok(());
      };
      extra_slices.push((s.as_slice(), range));
    }
    filter_rows_into(
      pk_slice,
      &extra_slices,
      descending,
      row_filter,
      matched_indices,
    );
  }

  if matched_indices.is_empty() {
    return Ok(());
  }

  // Step 2: Load only projected groups needed for matched rows
  ensure_lazy_groups_loaded(store, schema, key, seq, slots, Some(&plan.proj_groups))?;
  let take = matched_indices.len();
  for (g, targets) in &plan.proj_by_group {
    if let Some(ref mut chunk) = slots[*g as usize] {
      let chunk_cols = chunk.col_count()?;
      for t in targets {
        if t.local_idx < chunk_cols {
          let src = chunk.get_col(t.local_idx)?;
          dst_cols[t.dst_pos].extend_by_indices(src, matched_indices)?;
        } else {
          push_empty_range(&mut dst_cols[t.dst_pos], t.dtype, take)?;
        }
      }
    } else {
      for t in targets {
        push_empty_range(&mut dst_cols[t.dst_pos], t.dtype, take)?;
      }
    }
  }
  Ok(())
}

fn collect_from_store_groups<S: MsdStore>(
  store: &S,
  schema: &TableSchema,
  key: &msd_request::RequestKey,
  seq: u32,
  chunk_item: Option<&IndexItem>,
  plan: &GroupReadPlan,
  descending: bool,
  row_filter: &mut RowFilter,
  dst_cols: &mut [Series],
  matched_indices: &mut Vec<usize>,
) -> Result<(), DbError> {
  if row_filter.is_collected() {
    return Ok(());
  }

  let fast_range =
    plan.extra_locs.is_empty() && is_chunk_fully_in_range(chunk_item, &row_filter.data_range);

  if !plan.is_grouped {
    // Ungrouped table: always 1 RocksDB read using zero-copy `get_with`
    let data_key = schema.data_key(&key.obj, 0, seq);
    let mut scan_err: Option<DbError> = None;
    store.get_with(data_key, &key.table, |raw| {
      let res = collect_ungrouped_raw(
        raw,
        fast_range,
        plan,
        descending,
        row_filter,
        dst_cols,
        matched_indices,
      );
      if let Err(e) = res {
        scan_err = Some(e);
      }
    })?;
    if let Some(e) = scan_err {
      return Err(e);
    }
    return Ok(());
  }

  // Grouped table
  if fast_range {
    let mut decoded_groups: Vec<(u16, usize, Vec<Series>)> =
      Vec::with_capacity(plan.proj_by_group.len());
    let mut row_count = None;

    if plan.proj_by_group.len() == 1 {
      let (g, targets) = &plan.proj_by_group[0];
      let local_indices: Vec<usize> = targets.iter().map(|t| t.local_idx).collect();
      let local_types: Vec<DataType> = targets.iter().map(|t| t.dtype).collect();
      let data_key = schema.data_key(&key.obj, *g, seq);
      let mut dec_err: Option<DbError> = None;
      let found = store.get_with(data_key, &key.table, |raw| {
        match decode_projected_series_with_types(raw, &local_indices, &local_types) {
          Ok((rc, s)) => {
            row_count = Some(rc);
            decoded_groups.push((*g, rc, s));
          }
          Err(e) => dec_err = Some(DbError::from(e)),
        }
      })?;
      if let Some(e) = dec_err {
        return Err(e);
      }
      if found.is_none() && *g == 0 {
        return Err(DbError::ChunkMissing(key.clone(), seq));
      }
    } else {
      let keys: Vec<Vec<u8>> = plan
        .proj_by_group
        .iter()
        .map(|(g, _)| schema.data_key(&key.obj, *g, seq).into_bytes())
        .collect();
      let values = store.multi_get(&keys, &key.table)?;
      for ((g, targets), val_opt) in plan.proj_by_group.iter().zip(values.into_iter()) {
        if let Some(raw) = val_opt {
          let local_indices: Vec<usize> = targets.iter().map(|t| t.local_idx).collect();
          let local_types: Vec<DataType> = targets.iter().map(|t| t.dtype).collect();
          let (rc, s) = decode_projected_series_with_types(&raw, &local_indices, &local_types)?;
          if row_count.is_none() {
            row_count = Some(rc);
          }
          decoded_groups.push((*g, rc, s));
        } else if *g == 0 {
          return Err(DbError::ChunkMissing(key.clone(), seq));
        }
      }
    }

    let Some(row_count) = row_count else {
      return Ok(());
    };
    if row_count == 0 {
      return Ok(());
    }

    let rem = row_filter.limit - row_filter.collected_rows;
    let take = rem.min(row_count);
    let (start, end) = if descending {
      (row_count - take, row_count)
    } else {
      (0, take)
    };
    row_filter.collected_rows += take;

    for (g, targets) in &plan.proj_by_group {
      if let Some((_, _, series_vec)) = decoded_groups.iter().find(|(dg, _, _)| dg == g) {
        for (t, src) in targets.iter().zip(series_vec.iter()) {
          dst_cols[t.dst_pos].extend_range(src, start, end, descending)?;
        }
      } else {
        for t in targets {
          push_empty_range(&mut dst_cols[t.dst_pos], t.dtype, take)?;
        }
      }
    }
    return Ok(());
  }

  // Grouped Filter-then-Project path:
  // Step 1: Fetch raw bytes ONLY for filter_groups (reuse raw bytes for groups also in proj_by_group)
  let mut fetched_raw: Vec<(u16, Option<Vec<u8>>)> = Vec::with_capacity(plan.filter_groups.len());
  if plan.filter_groups.len() == 1 {
    let g = plan.filter_groups[0];
    let data_key = schema.data_key(&key.obj, g, seq);
    let bytes = store.get(data_key, &key.table)?;
    if bytes.is_none() && g == 0 {
      return Err(DbError::ChunkMissing(key.clone(), seq));
    }
    fetched_raw.push((g, bytes));
  } else {
    let keys: Vec<Vec<u8>> = plan
      .filter_groups
      .iter()
      .map(|&g| schema.data_key(&key.obj, g, seq).into_bytes())
      .collect();
    let values = store.multi_get(&keys, &key.table)?;
    for (&g, val_opt) in plan.filter_groups.iter().zip(values.into_iter()) {
      if val_opt.is_none() && g == 0 {
        return Err(DbError::ChunkMissing(key.clone(), seq));
      }
      fetched_raw.push((g, val_opt));
    }
  }

  let Some((_, Some(pk_raw))) = fetched_raw.iter().find(|(g, _)| *g == plan.pk_loc.0) else {
    return Ok(());
  };
  let (row_count, pk_decoded) = decode_projected_series_with_types(
    pk_raw,
    &[plan.pk_loc.1],
    &[schema.col_types[plan.pk_col]],
  )?;
  if row_count == 0 {
    return Ok(());
  }
  let Some(pk_slice) = pk_decoded[0].get_datetime() else {
    return Ok(());
  };

  let mut extra_decoded_storage: Vec<Series> = Vec::with_capacity(plan.extra_locs.len());
  for (idx, &(g, local_idx, _)) in plan.extra_locs.iter().enumerate() {
    let Some((_, Some(raw))) = fetched_raw.iter().find(|(fg, _)| *fg == g) else {
      return Ok(());
    };
    let dtype = schema.col_types[plan.extra_cols[idx].0];
    let (_, mut s) = decode_projected_series_with_types(raw, &[local_idx], &[dtype])?;
    extra_decoded_storage.push(s.remove(0));
  }

  let mut extra_slices: Vec<(&[i64], &DateRange)> = Vec::with_capacity(plan.extra_locs.len());
  for (s, (_, _, range)) in extra_decoded_storage.iter().zip(plan.extra_locs.iter()) {
    let Some(dt) = s.get_datetime() else {
      return Ok(());
    };
    extra_slices.push((dt.as_slice(), range));
  }

  filter_rows_into(
    pk_slice,
    &extra_slices,
    descending,
    row_filter,
    matched_indices,
  );

  if matched_indices.is_empty() {
    return Ok(());
  }

  // Step 2: Project matched rows, reusing fetched_raw for overlap groups and fetching remaining groups once
  let missing_proj_groups: Vec<u16> = plan
    .proj_groups
    .iter()
    .copied()
    .filter(|g| !fetched_raw.iter().any(|(fg, _)| fg == g))
    .collect();

  if missing_proj_groups.len() == 1 {
    let g = missing_proj_groups[0];
    let bytes = store.get(schema.data_key(&key.obj, g, seq), &key.table)?;
    fetched_raw.push((g, bytes));
  } else if missing_proj_groups.len() > 1 {
    let keys: Vec<Vec<u8>> = missing_proj_groups
      .iter()
      .map(|&g| schema.data_key(&key.obj, g, seq).into_bytes())
      .collect();
    let values = store.multi_get(&keys, &key.table)?;
    for (g, val_opt) in missing_proj_groups.into_iter().zip(values.into_iter()) {
      fetched_raw.push((g, val_opt));
    }
  }

  let take = matched_indices.len();
  for (g, targets) in &plan.proj_by_group {
    if let Some((_, Some(raw))) = fetched_raw.iter().find(|(fg, _)| fg == g) {
      let local_indices: Vec<usize> = targets.iter().map(|t| t.local_idx).collect();
      let local_types: Vec<DataType> = targets.iter().map(|t| t.dtype).collect();
      let (_, series_vec) = decode_projected_series_with_types(raw, &local_indices, &local_types)?;
      for (t, src) in targets.iter().zip(series_vec.iter()) {
        dst_cols[t.dst_pos].extend_by_indices(src, matched_indices)?;
      }
    } else {
      for t in targets {
        push_empty_range(&mut dst_cols[t.dst_pos], t.dtype, take)?;
      }
    }
  }

  Ok(())
}

fn collect_ungrouped_raw(
  raw: &[u8],
  fast_range: bool,
  plan: &GroupReadPlan,
  descending: bool,
  row_filter: &mut RowFilter,
  dst_cols: &mut [Series],
  matched_indices: &mut Vec<usize>,
) -> Result<(), DbError> {
  if plan.extra_cols.is_empty() {
    let proj_types: Vec<DataType> = plan
      .proj_by_group
      .first()
      .map(|(_, t)| t.iter().map(|x| x.dtype).collect())
      .unwrap_or_default();
    let (row_count, proj_series) =
      decode_projected_series_with_types(raw, &plan.proj_cols, &proj_types)?;
    if row_count == 0 {
      return Ok(());
    }
    if fast_range {
      let rem = row_filter.limit - row_filter.collected_rows;
      let take = rem.min(row_count);
      let (start, end) = if descending {
        (row_count - take, row_count)
      } else {
        (0, take)
      };
      row_filter.collected_rows += take;
      for (dst, src) in dst_cols.iter_mut().zip(proj_series.iter()) {
        dst.extend_range(src, start, end, descending)?;
      }
      return Ok(());
    }

    let Some(pk_pos) = plan.proj_cols.iter().position(|&c| c == plan.pk_col) else {
      return Ok(());
    };
    let Some(pk_slice) = proj_series[pk_pos].get_datetime() else {
      return Ok(());
    };
    filter_rows_into(pk_slice, &[], descending, row_filter, matched_indices);
    if !matched_indices.is_empty() {
      for (dst, src) in dst_cols.iter_mut().zip(proj_series.iter()) {
        dst.extend_by_indices(src, matched_indices)?;
      }
    }
    return Ok(());
  }

  // Decode union(proj_cols, pk_col, extra_cols) in ONE pass over `raw`
  let mut union_cols: Vec<usize> = Vec::with_capacity(plan.proj_cols.len() + plan.extra_cols.len() + 1);
  union_cols.extend_from_slice(&plan.proj_cols);
  union_cols.push(plan.pk_col);
  for &(col_idx, _) in &plan.extra_cols {
    union_cols.push(col_idx);
  }
  union_cols.sort_unstable();
  union_cols.dedup();

  let (row_count, union_series) = msd_table::decode_projected_series(raw, &union_cols)?;
  if row_count == 0 {
    return Ok(());
  }

  let pk_pos = union_cols.binary_search(&plan.pk_col).unwrap();
  let Some(pk_slice) = union_series[pk_pos].get_datetime() else {
    return Ok(());
  };

  let mut extra_slices: Vec<(&[i64], &DateRange)> = Vec::with_capacity(plan.extra_cols.len());
  for &(col_idx, ref range) in &plan.extra_cols {
    let pos = union_cols.binary_search(&col_idx).unwrap();
    let Some(s) = union_series[pos].get_datetime() else {
      return Ok(());
    };
    extra_slices.push((s.as_slice(), range));
  }

  filter_rows_into(
    pk_slice,
    &extra_slices,
    descending,
    row_filter,
    matched_indices,
  );
  if !matched_indices.is_empty() {
    for (dst, &col_idx) in dst_cols.iter_mut().zip(plan.proj_cols.iter()) {
      let pos = union_cols.binary_search(&col_idx).unwrap();
      dst.extend_by_indices(&union_series[pos], matched_indices)?;
    }
  }
  Ok(())
}

#[derive(Debug, Clone, Copy)]
struct RowFilter {
  limit: usize,
  data_range: DateRange,
  collected_rows: usize,
}

impl RowFilter {
  fn new(limit: usize, data_range: DateRange) -> Self {
    Self {
      limit,
      data_range,
      collected_rows: 0,
    }
  }

  #[inline]
  fn is_collected(&self) -> bool {
    self.collected_rows >= self.limit
  }
}
