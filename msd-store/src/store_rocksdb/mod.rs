// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

use std::{path::Path, sync::Arc};

use crate::{MsdStore, StoreBatchOp};
pub use crate::StoreError;
use rocksdb::{
  BlockBasedOptions, BoundColumnFamily, Cache, ColumnFamilyDescriptor, DB, DBCompressionType,
  Direction, Env, IteratorMode, Options, WriteBatch,
};
use time::OffsetDateTime;
use tracing::warn;

const TTL_CF: &'static str = "__TTL__";

pub struct RocksDbStore {
  db: rocksdb::DB,
  block_cache: Cache,
}

impl std::fmt::Debug for RocksDbStore {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("RocksDbStore").field("db", &self.db).finish()
  }
}

fn safe_utf8(s: &[u8]) -> &str {
  unsafe { std::str::from_utf8_unchecked(s) }
}

impl RocksDbStore {
  fn build_cf_options(block_cache: &Cache) -> Options {
    let mut bbt = BlockBasedOptions::default();
    bbt.set_block_cache(block_cache);
    bbt.set_bloom_filter(10.0, false);

    let mut opts = Options::default();
    opts.set_block_based_table_factory(&bbt);
    opts.set_enable_blob_files(true);
    opts.set_min_blob_size(64 * 1024);
    opts.set_blob_compression_type(DBCompressionType::Lz4);
    opts.set_compression_type(DBCompressionType::Lz4);
    opts.set_compression_per_level(&[
      DBCompressionType::None,
      DBCompressionType::None,
      DBCompressionType::None,
      DBCompressionType::None,
      DBCompressionType::None,
      DBCompressionType::Lz4,
      DBCompressionType::Zstd,
    ]);
    opts
  }

  pub fn new<P: AsRef<Path>>(path: P) -> Result<Self, StoreError> {
    let block_cache = Cache::new_lru_cache(256 * 1024 * 1024);
    let (opts, cfs) = rocksdb::Options::load_latest(
      path.as_ref(),
      Env::new()?,
      true,
      block_cache.clone(),
    )
    .unwrap_or_else(|_e| {
      // create a new options and column families if the database does not exist
      let mut opts = Self::build_cf_options(&block_cache);
      opts.create_if_missing(true);
      opts.create_missing_column_families(true);
      opts.set_max_background_jobs(4);

      (
        opts,
        vec![TTL_CF]
          .iter()
          .map(|&cf| ColumnFamilyDescriptor::new(cf, Self::build_cf_options(&block_cache)))
          .collect(),
      )
    });

    let db = DB::open_cf_descriptors(&opts, path, cfs).map_err(|e| StoreError::from(e))?;

    Ok(Self { db, block_cache })
  }

  fn cf_handle(&self, name: &str) -> Result<Arc<BoundColumnFamily<'_>>, StoreError> {
    self
      .db
      .cf_handle(name)
      .ok_or(StoreError::TableNotFound(name.into()))
  }
}

fn make_ttl_key(ttl: u64) -> [u8; 8] {
  let now = OffsetDateTime::now_utc();
  let now = now.unix_timestamp() as u64;
  let ttl = u64::MAX - (now + ttl);
  ttl.to_be_bytes()
}

impl MsdStore for RocksDbStore {
  fn get<K: AsRef<[u8]>>(&self, key: K, table: &str) -> Result<Option<Vec<u8>>, StoreError> {
    let cf = self.cf_handle(table)?;
    self.db.get_cf(&cf, key.as_ref()).map_err(StoreError::from)
  }

  fn get_with<K: AsRef<[u8]>, R, F: FnOnce(&[u8]) -> R>(
    &self,
    key: K,
    table: &str,
    f: F,
  ) -> Result<Option<R>, StoreError> {
    let cf = self.cf_handle(table)?;
    match self.db.get_pinned_cf(&cf, key.as_ref()).map_err(StoreError::from)? {
      Some(slice) => Ok(Some(f(&slice))),
      None => Ok(None),
    }
  }

  fn get_next<K: AsRef<[u8]>>(
    &self,
    key: K,
    table: &str,
    buf: Option<(Vec<u8>, Vec<u8>)>,
  ) -> Result<Option<(Vec<u8>, Vec<u8>)>, StoreError> {
    let cf = self.cf_handle(table)?;
    let mut iter = self
      .db
      .iterator_cf(&cf, IteratorMode::From(key.as_ref(), Direction::Forward));
    iter
      .next()
      .map(|res| {
        res.map(|(k, v)| match buf {
          Some((mut bk, mut bv)) => {
            bk.clear();
            bk.extend_from_slice(&k);
            bv.clear();
            bv.extend_from_slice(&v);
            (bk, bv)
          }
          None => (k.into_vec(), v.into_vec()),
        })
      })
      .transpose()
      .map_err(StoreError::from)
  }

  fn put<K: AsRef<[u8]>, V: Into<Vec<u8>>>(
    &self,
    key: K,
    value: V,
    table: &str,
    ttl: Option<u64>,
  ) -> Result<(), StoreError> {
    let cf = self.cf_handle(table)?;
    let key = key.as_ref();
    let value = value.into();
    self.db.put_cf(&cf, key, &value).map_err(StoreError::from)?;
    if let Some(ttl) = ttl {
      let cf = self.cf_handle(TTL_CF)?;
      let ttl_key = make_ttl_key(ttl);
      let ttl_value = [table.as_bytes(), b":", key].concat();
      self
        .db
        .put_cf(&cf, &ttl_key, &ttl_value)
        .map_err(StoreError::from)?;
    }
    Ok(())
  }

  fn delete<K: AsRef<[u8]>>(&self, key: K, table: &str) -> Result<(), StoreError> {
    let cf = self.cf_handle(table)?;
    let key = key.as_ref();
    self.db.delete_cf(&cf, key).map_err(StoreError::from)
  }

  fn write_batch(&self, table: &str, ops: &[StoreBatchOp<'_>]) -> Result<(), StoreError> {
    if ops.is_empty() {
      return Ok(());
    }
    let cf = self.cf_handle(table)?;
    let mut batch = WriteBatch::default();
    for op in ops {
      match op {
        StoreBatchOp::Put { key, value } => batch.put_cf(&cf, *key, *value),
        StoreBatchOp::Delete { key } => batch.delete_cf(&cf, *key),
        StoreBatchOp::DeleteRange { start, end } => batch.delete_range_cf(&cf, *start, *end),
      }
    }
    self.db.write(batch).map_err(StoreError::from)
  }

  fn multi_get<K: AsRef<[u8]>>(
    &self,
    keys: &[K],
    table: &str,
  ) -> Result<Vec<Option<Vec<u8>>>, StoreError> {
    if keys.is_empty() {
      return Ok(Vec::new());
    }
    let cf = self.cf_handle(table)?;
    let results = self
      .db
      .multi_get_cf(keys.iter().map(|k| (&cf, k.as_ref())));
    let mut out = Vec::with_capacity(results.len());
    for res in results {
      out.push(res.map_err(StoreError::from)?);
    }
    Ok(out)
  }

  fn prefix_with<K: AsRef<[u8]>, F: FnMut(&[u8], &[u8]) -> bool>(
    &self,
    start_from: K,
    prefix: Option<usize>,
    table: &str,
    rev: bool,
    mut f: F,
  ) -> Result<(), StoreError> {
    let cf = self.cf_handle(table)?;
    let iter = self.db.iterator_cf(
      &cf,
      IteratorMode::From(
        start_from.as_ref(),
        if rev {
          Direction::Reverse
        } else {
          Direction::Forward
        },
      ),
    );

    let prefix = prefix
      .map(|p| &start_from.as_ref()[..p])
      .unwrap_or(start_from.as_ref());

    for i in iter {
      match i {
        Ok((k, v)) => {
          if !k.starts_with(prefix) {
            break;
          }
          if !f(&k, &v) {
            break;
          }
        }
        Err(e) => {
          warn!(%e, "iterator error");
          continue;
        }
      }
    }
    Ok(())
  }

  fn new_table(&self, name: &str) -> Result<bool, StoreError> {
    if self.db.cf_handle(name).is_some() {
      return Ok(false);
    }
    let cf_opts = Self::build_cf_options(&self.block_cache);
    self
      .db
      .create_cf(name, &cf_opts)
      .map_err(|e| StoreError::from(e))
      .map(|_| true)
  }

  fn drop_table(&self, name: &str) -> Result<(), StoreError> {
    let _ = self.db.drop_cf(name);
    Ok(())
  }

  fn list_tables(&self) -> Result<Vec<String>, StoreError> {
    DB::list_cf(&Options::default(), self.db.path())
      .map_err(StoreError::from)
      .map(|cfs| cfs.into_iter().filter(|cf| !cf.starts_with("__")).collect())
  }

  fn remove_expired(&self) -> Result<(), StoreError> {
    let now = make_ttl_key(0);
    let cf = self.cf_handle(TTL_CF)?;
    let iter = self
      .db
      .iterator_cf(&cf, IteratorMode::From(&now, Direction::Forward));

    let mut batch = WriteBatch::new();
    for entry in iter {
      match entry {
        Ok((ttl_key, ttl_value)) => {
          if let Some(mid) = ttl_value.iter().position(|&b| b == b':') {
            let (table, key) = ttl_value.split_at(mid);
            match self.cf_handle(safe_utf8(table)) {
              Ok(table_cf) => {
                batch.delete_cf(&table_cf, &key[1..]);
              }
              Err(err) => {
                warn!(%err, ?table, "failed to get table");
              }
            }
            batch.delete_cf(&cf, ttl_key);
          } else {
            warn!(entry = ?ttl_value, "invalid ttl entry");
          }
        }
        Err(e) => return Err(StoreError::from(e)),
      }
    }
    self.db.write(batch).map_err(StoreError::from)
  }
}
