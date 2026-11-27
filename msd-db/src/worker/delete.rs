// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

use super::Worker;
use crate::{
  errors::DbError, index::IndexItem, request::DeleteResponse, schema::TableSchema,
  serde::DbBinary,
};
use msd_request::{DeleteRequest, Key, RequestKey};
use msd_store::{MsdStore, StoreBatchOp};

impl<S: MsdStore> Worker<S> {
  pub(crate) fn handle_delete(&mut self, req: DeleteRequest) -> Result<DeleteResponse, DbError> {
    if req.table.is_empty() {
      return Err(DbError::RequestError(
        msd_request::RequestError::InvalidRequest("table is empty".into()),
      ));
    }
    if req.obj.contains(|c| c == '*' || c == '?') {
      return Err(DbError::RequestError(
        msd_request::RequestError::InvalidRequest("obj contains * or ?".into()),
      ));
    }

    //TODO: remove only the specified date range, but now remove the whole object

    if req.obj.is_empty() {
      // remove the all objects in the table, also remove the store entries when the store table exists
      self.cache.retain(|k, _| k.table != req.table);
      self.store.drop_table(&req.table).ok();
      self.store.new_table(&req.table).ok();
    } else {
      let schema_opt = self.schema.get(&req.key.table).cloned();
      let removed = self.cache.remove(&req.key);
      let index_len = removed.as_ref().map(|item| item.index.len());
      Self::delete_object_data(&*self.store, schema_opt.as_deref(), &req.key, index_len)?;
    }

    Ok(DeleteResponse::default())
  }

  pub(crate) fn delete_object_data(
    store: &S,
    schema: Option<&TableSchema>,
    key: &RequestKey,
    known_index_len: Option<usize>,
  ) -> Result<(), DbError> {
    let index_key = Key::new_index(&key.obj);

    if schema.is_some_and(|s| s.is_grouped()) {
      let (range_start, range_end) = Key::data_group_range(&key.obj);
      let ops = [
        StoreBatchOp::Delete {
          key: index_key.as_bytes(),
        },
        StoreBatchOp::DeleteRange {
          start: &range_start,
          end: &range_end,
        },
      ];
      let _ = store.write_batch(&key.table, &ops);
      return Ok(());
    }

    let index_len = match known_index_len {
      Some(len) => len,
      None => match store.get(&index_key, &key.table)? {
        Some(bytes) => Vec::<IndexItem>::from_bytes(&bytes)
          .map(|v| v.len())
          .unwrap_or(0),
        None => 0,
      },
    };

    let data_keys: Vec<Key> = (0..index_len)
      .map(|i| Key::new_data(&key.obj, i as u32))
      .collect();
    let mut ops = Vec::with_capacity(data_keys.len() + 1);
    ops.push(StoreBatchOp::Delete {
      key: index_key.as_bytes(),
    });
    for dk in &data_keys {
      ops.push(StoreBatchOp::Delete { key: dk.as_bytes() });
    }
    let _ = store.write_batch(&key.table, &ops);

    Ok(())
  }
}
