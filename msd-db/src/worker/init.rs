// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

use crate::{
  errors::DbError,
  index::IndexItem,
  serde::DbBinary,
  worker::cache::{CacheValue, LastChunk},
};

use super::Worker;
use msd_request::{Key, RequestKey};
use msd_store::MsdStore;

impl<S: MsdStore> Worker<S> {
  /// Ensure that the cache for the given request key is initialized.
  /// Loads only `index` from the store; data chunks/groups are lazily loaded on demand.
  pub(crate) fn ensure_cache_initialized(&mut self, key: &RequestKey) -> Result<bool, DbError> {
    if self.cache.contains_key(key) {
      return Ok(true);
    }
    let schema = self
      .schema
      .get(&key.table)
      .ok_or_else(|| DbError::TableNotFound(key.table.clone()))?;

    let index_key = Key::new_index(&key.obj);
    let mut decode_err: Option<DbError> = None;
    let index_opt = self.store.get_with(index_key, &key.table, |bytes| {
      let res: Result<Vec<IndexItem>, DbError> = DbBinary::from_bytes(bytes);
      match res {
        Ok(idx) => Some(idx),
        Err(e) => {
          decode_err = Some(e);
          None
        }
      }
    })?;
    if let Some(e) = decode_err {
      return Err(e);
    }
    let index = match index_opt.flatten() {
      Some(idx) if !idx.is_empty() => idx,
      _ => return Ok(false),
    };

    self.cache.insert(
      key.clone(),
      CacheValue {
        last: LastChunk::Lazy {
          slots: vec![None; schema.group_count],
          access: vec![0; schema.group_count],
        },
        lazy_prev: None,
        index,
        state: Vec::new(),
        chan: None,
        last_changed: 0,
        dirty: false,
        last_access: 0,
        cached_bytes: 0,
      },
    );
    Ok(true)
  }
}
