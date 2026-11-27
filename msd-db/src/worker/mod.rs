// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

//! Worker module handling database requests.
//!
//! Worker is responsible for processing database requests such as insertions and queries.
//! Each worker maintains its own cache and interacts with the underlying store.

use std::collections::HashMap;
use std::sync::Arc;

use msd_store::{MsdStore, StoreBatchOp};
use msd_table::{Series, Table, encode_chunk_v2, now};
use smol_str::SmolStr;
use tokio::sync::mpsc;
use tracing::{debug, info, trace, warn};

use crate::errors::DbError;
use crate::index::IndexItem;
use crate::request::{Broadcast, MsdRequest, RequestKey};
use crate::schema::TableSchema;
use crate::serde::DbBinary;
use crate::worker::cache::{LastChunk, WorkerCache};
use msd_request::Key;
pub(crate) mod agg_state;
mod cache;
mod chan;
mod delete;
mod init;
mod insert;
mod query;
mod sender;

pub use chan::Chan;
pub use sender::WorkSender;

/// Database worker that processes requests.
pub struct Worker<S: MsdStore> {
  pub id: usize,
  pub store: Arc<S>,
  pub cache: WorkerCache,
  pub schema: HashMap<SmolStr, Arc<TableSchema>>,
  pub tx: Arc<WorkSender>,
  pub refresh_interval: i64,
}

/// # management functions for Worker
impl<S: MsdStore> Worker<S> {
  pub fn new(
    id: usize,
    store: Arc<S>,
    tx: Arc<WorkSender>,
    refresh_interval: i64,
    max_cache_bytes: usize,
  ) -> Self {
    Self {
      id,
      store,
      cache: WorkerCache::new(max_cache_bytes),
      schema: HashMap::new(),
      tx,
      refresh_interval,
    }
  }

  pub async fn run(mut self, mut rx: mpsc::Receiver<MsdRequest>) {
    info!(id = self.id, "worker started");
    while let Some(req) = rx.recv().await {
      match req {
        MsdRequest::Insert { req, resp_tx } => {
          let res = self.handle_insert(req);
          let _ = resp_tx.send(res);
        }
        MsdRequest::Query { req, resp_tx } => {
          let res = self.handle_query(&req);
          let _ = resp_tx.send(res);
        }
        MsdRequest::BatchQuery {
          mut req,
          objects,
          resp_tx,
        } => {
          let mut results = Vec::with_capacity(objects.len());
          let mut err = None;
          for obj in objects {
            req.key.obj = obj;
            match self.handle_query(&req) {
              Ok(t) => results.push(t),
              Err(e) => {
                err = Some(e);
                break;
              }
            }
          }
          let _ = resp_tx.send(match err {
            Some(e) => Err(e),
            None => Ok(results),
          });
        }
        MsdRequest::BatchQueryFrame {
          mut req,
          objects,
          resp_tx,
        } => {
          let res = self.handle_batch_query_frame(&mut req, objects);
          let _ = resp_tx.send(res);
        }
        MsdRequest::Delete { req, resp_tx } => {
          let res = self.handle_delete(req);
          let _ = resp_tx.send(res);
        }
        MsdRequest::Comment { table, field, desc } => {
          warn!(
            table = table.as_str(),
            field = field.as_str(),
            desc = desc.as_str(),
            "Comment should not be handled by Worker"
          );
        }
        MsdRequest::Broadcast(Broadcast::Shutdown) => {
          self.handle_shutdown();
          rx.close();
          break;
        }
        MsdRequest::Broadcast(message) => {
          self.handle_broadcast(message);
        }
        MsdRequest::ListObjects { .. } => {
          panic!("ListObjects should not be handled by Worker");
        }
      }
    }
    info!(id = self.id, "Worker stopped");
  }

  fn handle_broadcast(&mut self, message: Broadcast) {
    match message {
      Broadcast::UpdateSchema(schema) => {
        self.schema = schema
          .into_iter()
          .map(|(k, v)| (k, Arc::new(TableSchema::from_table(v))))
          .collect();
      }
      Broadcast::CreateTable(name, table) => {
        self
          .schema
          .insert(name, Arc::new(TableSchema::from_table(table)));
      }
      Broadcast::DropTable(table) => {
        let schema_opt = self.schema.remove(&table);
        let store_exists = self
          .store
          .list_tables()
          .map(|cfs| cfs.iter().any(|s| s.eq(&table)))
          .unwrap_or(true);
        self.cache.retain(|key, item| {
          let should_drop = key.table == table;
          if should_drop && store_exists {
            let _ = Self::delete_object_data(
              &*self.store,
              schema_opt.as_deref(),
              key,
              Some(item.index.len()),
            );
          }
          !should_drop
        });
      }
      Broadcast::Flush => {
        let now = now();
        for (key, cache_item) in self.cache.iter_mut() {
          if !cache_item.dirty {
            continue;
          }
          let Some(schema) = self.schema.get(&key.table) else {
            continue;
          };
          if let LastChunk::Materialized(ref cols) = cache_item.last {
            let seq = cache_item.index.len().saturating_sub(1) as u32;
            trace!(?key, "Flushing cache");
            if let Err(err) =
              Self::flush_chunk_and_index(&*self.store, schema, key, cols, &cache_item.index, seq)
            {
              warn!(%key, %err, "Failed to flush cache for key");
            } else {
              cache_item.dirty = false;
              cache_item.last_changed = now;
            }
          }
        }
        self.cache.recompute_total_bytes();
        self.maybe_evict_cache(None);
      }
      _ => { /* ignore other broadcast messages */ }
    }
  }

  fn handle_shutdown(&mut self) {
    info!(id = self.id, "worker stopping");
    let mut flushed = 0usize;
    for (key, cache_item) in self.cache.iter_mut() {
      if !cache_item.dirty {
        continue;
      }
      let Some(schema) = self.schema.get(&key.table) else {
        continue;
      };
      if let LastChunk::Materialized(ref cols) = cache_item.last {
        let seq = cache_item.index.len().saturating_sub(1) as u32;
        debug!(?key, "Flushing cache before shutdown");
        if let Err(err) =
          Self::flush_chunk_and_index(&*self.store, schema, key, cols, &cache_item.index, seq)
        {
          warn!(%key, %err, "Failed to flush cache for key during shutdown");
        } else {
          cache_item.dirty = false;
          flushed += 1;
        }
      }
    }
    info!(id = self.id, flushed, "worker cache flushed");
  }
}

/// # helper functions for Worker
impl<S: MsdStore> Worker<S> {
  pub(crate) fn maybe_evict_cache(&mut self, pinned: Option<&RequestKey>) {
    if !self.cache.needs_eviction() {
      return;
    }
    let schema_map = &self.schema;
    let store = &*self.store;
    let stats = self.cache.evict_to_budget(
      pinned,
      |tbl| schema_map.get(tbl).map_or(1, |s| s.group_count),
      |key, item| {
        let Some(schema) = schema_map.get(&key.table) else {
          return Ok(false);
        };
        if let LastChunk::Materialized(ref cols) = item.last {
          let seq = item.index.len().saturating_sub(1) as u32;
          Self::flush_chunk_and_index(store, schema, key, cols, &item.index, seq)?;
          Ok(true)
        } else {
          Ok(false)
        }
      },
    );
    debug!(
      id = self.id,
      evicted_prev = stats.evicted_prev,
      evicted_groups = stats.evicted_groups,
      demoted_materialized = stats.demoted_materialized,
      evicted_entries = stats.evicted_entries,
      flushed_dirty = stats.flushed_dirty,
      bytes_before = stats.bytes_before,
      bytes_after = stats.bytes_after,
      "worker cache eviction completed"
    );
  }

  /// Flush the index for a given key to the store.
  #[allow(dead_code)]
  pub(crate) fn flush_index(
    store: Arc<S>,
    key: &RequestKey,
    index: &Vec<IndexItem>,
  ) -> Result<(), DbError> {
    let index_key = Key::new_index(&key.obj);
    let index_val = DbBinary::to_bytes(index)?;
    store
      .put(&index_key, index_val, &key.table, None)
      .map_err(DbError::from)
  }

  /// Flush a legacy `Table` chunk to the store (used for compatibility helpers/tests).
  #[allow(dead_code)]
  pub(crate) fn flush_chunk(
    store: Arc<S>,
    key: &RequestKey,
    data: &Table,
    seq: u32,
  ) -> Result<(), DbError> {
    let data_key = Key::new_data(&key.obj, seq);
    let data_val = DbBinary::to_bytes(data)?;
    store
      .put(&data_key, data_val, &key.table, None)
      .map_err(DbError::from)
  }

  pub(crate) fn encode_chunk_groups(
    schema: &TableSchema,
    key: &RequestKey,
    cols: &[Series],
    seq: u32,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, DbError> {
    let row_count = cols.first().map_or(0, |s| s.len());
    let mut entries = Vec::with_capacity(schema.group_count);
    for g in 0..schema.group_count {
      let data_key = schema.data_key(&key.obj, g as u16, seq).into_bytes();
      let data_val = if schema.is_grouped() {
        let group_cols = &schema.group_global_cols[g];
        encode_chunk_v2(group_cols.iter().map(|&idx| &cols[idx]), row_count)?
      } else {
        encode_chunk_v2(cols.iter(), row_count)?
      };
      entries.push((data_key, data_val));
    }
    Ok(entries)
  }

  /// Atomically flush all column groups for a chunk `seq`.
  pub(crate) fn flush_chunk_groups(
    store: &S,
    schema: &TableSchema,
    key: &RequestKey,
    cols: &[Series],
    seq: u32,
  ) -> Result<(), DbError> {
    let entries = Self::encode_chunk_groups(schema, key, cols, seq)?;
    let ops: Vec<StoreBatchOp<'_>> = entries
      .iter()
      .map(|(k, v)| StoreBatchOp::Put { key: k, value: v })
      .collect();
    store
      .write_batch(&key.table, &ops)
      .map_err(DbError::from)
  }

  /// Atomically flush all column groups for `seq` together with `index`.
  pub(crate) fn flush_chunk_and_index(
    store: &S,
    schema: &TableSchema,
    key: &RequestKey,
    cols: &[Series],
    index: &Vec<IndexItem>,
    seq: u32,
  ) -> Result<(), DbError> {
    let entries = Self::encode_chunk_groups(schema, key, cols, seq)?;
    let index_key = Key::new_index(&key.obj);
    let index_val = DbBinary::to_bytes(index)?;

    let mut ops = Vec::with_capacity(entries.len() + 1);
    ops.push(StoreBatchOp::Put {
      key: index_key.as_bytes(),
      value: &index_val,
    });
    for (k, v) in &entries {
      ops.push(StoreBatchOp::Put { key: k, value: v });
    }
    store
      .write_batch(&key.table, &ops)
      .map_err(DbError::from)
  }
}
