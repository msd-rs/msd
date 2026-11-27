// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

//! MsdDb implementation.
//!

mod flusher;

use std::collections::HashSet;
use std::ops::Deref;
use std::sync::{Arc, RwLock};

use crate::serde::DbBinary;
use msd_request::{DeleteRequest, InsertRequest, Key, ListObjectsRequest, QueryRequest};
use msd_store::MsdStore;
use msd_table::{DataType, Table, Variant, parse_unit, table};
use smol_str::SmolStr;
use std::collections::HashMap;
use tokio::sync::mpsc;
use tracing::{info, warn};
use wildcard::Wildcard;

use crate::errors::DbError;
use crate::request::{Broadcast, MsdRequest};
use crate::schema::{
  AUTO_GROUP_COL_THRESHOLD, DEFAULT_AUTO_GROUP_SIZE, TableSchema, get_table_meta_ci,
};
use crate::worker::{Chan, WorkSender, Worker};

const SCHEMA_TABLE_NAME: &'static str = "__SCHEMA__";
const TABLE_SCHEMA_KEY_PREFIX: &'static str = "table.";

#[derive(Debug, Clone, Default)]
pub struct MsdDbOptions {
  pub worker_count: usize,
  pub refresh_interval: i64,
  /// Maximum in-memory cache size across all workers in bytes (0 = unlimited).
  pub max_cache_bytes: usize,
}

/// MSD Database
pub struct MsdDb<S: MsdStore> {
  store: Arc<S>,
  workers: Arc<WorkSender>,
  // all schemas in memory for quick access, key is table name
  schemas: Arc<RwLock<HashMap<SmolStr, Arc<TableSchema>>>>,
  // all objects for each table in memory for quick access, key is table name, value is set of objects
  objects: Arc<RwLock<HashMap<SmolStr, HashSet<SmolStr>>>>,
  flusher: mpsc::Sender<Broadcast>,
}

/// ## Public methods
impl<S: MsdStore + Send + Sync + 'static> MsdDb<S> {
  /// Create a new MsdDb instance with the given store and number of workers
  pub async fn new(store: S, options: MsdDbOptions) -> Result<Self, DbError> {
    let store = Arc::new(store);
    let mut workers = Vec::with_capacity(options.worker_count);
    let mut flush_workers = Vec::with_capacity(options.worker_count);

    info!(workers = options.worker_count, "database workers starting");
    let mut workers_rx = Vec::with_capacity(options.worker_count);
    for _ in 0..options.worker_count {
      let (tx, rx) = mpsc::channel(200_000);
      workers.push(tx.clone());
      workers_rx.push(rx);
      flush_workers.push(tx.clone());
    }

    let workers = Arc::new(WorkSender::new(workers));
    let worker_cache_bytes = if options.max_cache_bytes == 0 {
      0
    } else {
      (options.max_cache_bytes / options.worker_count.max(1)).max(1)
    };

    for (i, rx) in workers_rx.into_iter().enumerate() {
      let worker = Worker::new(
        i,
        store.clone(),
        workers.clone(),
        options.refresh_interval,
        worker_cache_bytes,
      );
      tokio::spawn(worker.run(rx));
    }

    let schemas = Arc::new(RwLock::new(HashMap::new()));
    let objects = Arc::new(RwLock::new(HashMap::new()));
    let (flusher_tx, flusher_rx) = mpsc::channel(1);

    let db = Self {
      store: store.clone(),
      workers,
      schemas,
      objects,
      flusher: flusher_tx,
    };

    if options.refresh_interval > 0 {
      let _ = tokio::spawn(flusher::bg_flush(
        options.refresh_interval,
        flush_workers,
        flusher_rx,
      ));
    }

    // ensure schema table exists
    store.new_table(SCHEMA_TABLE_NAME)?;

    info!("loading database schema");
    match db.load_schema() {
      Ok(schema_map) => {
        // Load objects for each table
        let mut objects_map = HashMap::new();
        for name in schema_map.keys() {
          // Skip objects loading for KV tables
          if schema_map.get(name).map(|s| s.is_kv).unwrap_or(false) {
            continue;
          }
          match db.load_objects_for_table(name.as_str()) {
            Ok(objs) => {
              objects_map.insert(name.clone(), objs);
            }
            Err(e) => {
              warn!(%e, table = name.as_str(), "Failed to load objects for table");
            }
          }
        }

        let worker_schemas: HashMap<SmolStr, Table> = schema_map
          .iter()
          .map(|(k, v)| (k.clone(), v.table.clone()))
          .collect();

        {
          let mut schemas = db.schemas.write().unwrap();
          *schemas = schema_map;
        }
        {
          let mut objects = db.objects.write().unwrap();
          *objects = objects_map;
        }

        db.request(MsdRequest::update_schema(worker_schemas)).await?;
      }
      Err(err) => {
        warn!(?err, "Failed to load database schema");
      }
    }

    Ok(db)
  }

  pub async fn shutdown(&self) {
    info!("database workers stopping");
    let _ = self.flusher.send(Broadcast::Shutdown).await;
    self.workers.close().await;
    info!("database workers stopped");
  }

  pub async fn request(&self, req: MsdRequest) -> Result<(), DbError> {
    let key = req.deref();
    match key.is_broadcast() {
      true => {
        let req = match req {
          MsdRequest::Broadcast(Broadcast::CreateTable(name, mut table)) => {
            self.create_table(&name, &mut table)?;
            MsdRequest::Broadcast(Broadcast::CreateTable(name, table))
          }
          MsdRequest::Broadcast(Broadcast::DropTable(ref name)) => {
            self.drop_table(name)?;
            req
          }
          other => other,
        };
        self.workers.broadcast(req)?;
      }
      false => match req {
        MsdRequest::ListObjects { req, resp_tx } => {
          let resp = self.matched_objects(&req).map(
            |s| table!({name: "objects", kind: string, data: s.into_iter().collect::<Vec<_>>()}),
          );
          match resp_tx.send(resp) {
            Ok(_) => {}
            Err(_) => {
              warn!(req = ?req, "Failed to send ListObjects response");
            }
          }
        }
        MsdRequest::Delete { req, resp_tx } => {
          if self.is_kv_table(&req.key.table) {
            let result = self.handle_kv_delete(&req);
            let _ = resp_tx.send(result);
          } else {
            self.delete_objects(req, resp_tx)?;
          }
        }
        MsdRequest::Insert { req, resp_tx } => {
          if self.is_kv_table(&req.key.table) {
            let result = self.handle_kv_insert(req);
            let _ = resp_tx.send(result);
          } else {
            {
              if let Ok(mut guard) = self.objects.write() {
                if let Some(set) = guard.get_mut(&req.key.table) {
                  set.insert(req.key.obj.clone());
                }
              }
            }
            let req = MsdRequest::Insert { req, resp_tx };
            self.workers.send(req)?;
          }
        }
        MsdRequest::Query { req, resp_tx } => {
          if self.is_kv_table(&req.key.table) {
            let result = self.handle_kv_query(&req);
            let _ = resp_tx.send(result);
          } else {
            let req = MsdRequest::Query { req, resp_tx };
            self.workers.send(req)?;
          }
        }
        MsdRequest::Comment { table, field, desc } => {
          self.update_schema_desc(table, field, desc)?;
        }
        _ => self.workers.send(req)?,
      },
    }
    Ok(())
  }

  pub fn query_batch(
    &self,
    req: &QueryRequest,
    objects: Vec<SmolStr>,
  ) -> Result<Vec<crate::request::RequestReceiver<Vec<Table>>>, DbError> {
    let worker_count = self.workers.worker_count();
    let mut buckets: Vec<Vec<SmolStr>> = (0..worker_count)
      .map(|_| Vec::with_capacity(objects.len() / worker_count.max(1) + 1))
      .collect();

    let mut key = req.key.clone();
    for obj in objects {
      key.obj = obj;
      let idx = self.workers.worker_index(&key);
      buckets[idx].push(std::mem::take(&mut key.obj));
    }

    const BATCH_CHUNK_SIZE: usize = 256;
    let mut receivers = Vec::with_capacity(worker_count * 4);
    for (idx, objs) in buckets.into_iter().enumerate() {
      if objs.is_empty() {
        continue;
      }
      for chunk in objs.chunks(BATCH_CHUNK_SIZE) {
        let (msd_req, rx) = MsdRequest::batch_query(req.clone(), chunk.to_vec());
        self.workers.send_to(idx, msd_req)?;
        receivers.push(rx);
      }
    }
    Ok(receivers)
  }

  pub fn query_batch_frames(
    &self,
    req: &QueryRequest,
    objects: Vec<SmolStr>,
  ) -> Result<Vec<crate::request::RequestReceiver<Vec<u8>>>, DbError> {
    let worker_count = self.workers.worker_count();
    let mut buckets: Vec<Vec<SmolStr>> = (0..worker_count)
      .map(|_| Vec::with_capacity(objects.len() / worker_count.max(1) + 1))
      .collect();

    let mut key = req.key.clone();
    for obj in objects {
      key.obj = obj;
      let idx = self.workers.worker_index(&key);
      buckets[idx].push(std::mem::take(&mut key.obj));
    }

    const BATCH_CHUNK_SIZE: usize = 256;
    let mut receivers = Vec::with_capacity(worker_count * 4);
    for (idx, objs) in buckets.into_iter().enumerate() {
      if objs.is_empty() {
        continue;
      }
      for chunk in objs.chunks(BATCH_CHUNK_SIZE) {
        let (msd_req, rx) = MsdRequest::batch_query_frame(req.clone(), chunk.to_vec());
        self.workers.send_to(idx, msd_req)?;
        receivers.push(rx);
      }
    }
    Ok(receivers)
  }

  fn delete_objects(
    &self,
    req: DeleteRequest,
    resp_tx: tokio::sync::oneshot::Sender<Result<Table, DbError>>,
  ) -> Result<(), DbError> {
    Ok(if req.key.obj.is_empty() {
      // Delete all objects in the table
      let objects_cache = self.objects.clone();
      let table = req.key.table.clone();
      let objects = {
        let mut guard = objects_cache.write().unwrap();
        guard.remove(&table).unwrap_or_default()
      };

      // drop the table for fast delete
      self.store.drop_table(&table)?;

      // We need to send response back, but we are triggering multiple deletes.
      // Ideally we should wait for all, but for now let's just trigger them and return empty table.
      // Or better, since it's "delete table", we can iterate and delete.

      for obj in objects {
        let mut sub_req = req.clone();
        sub_req.key.obj = obj;
        // We don't have response channel for sub-requests, so we just send to worker as "fire and forget"
        // by wrapping in MsdRequest::Delete but we can't easily because we need a channel.
        // Actually we can create a new channel and ignore it, or just not wait.
        // But MsdRequest::Delete EXPECTS a channel.
        // So we have to create a dummy channel.
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let wrapper = MsdRequest::Delete {
          req: sub_req,
          resp_tx: tx,
        };
        self.workers.send(wrapper)?;
      }

      // restore the table
      self.store.new_table(&table)?;
      self.objects.write().unwrap().insert(table, HashSet::new());

      let _ = resp_tx.send(Ok(msd_table::Table::default()));
    } else {
      // Specific object delete
      // Expand logic not needed if obj is specific, just send to worker.
      // But wait, user said "expand the obj by matched_objects, then dispatch to workers".
      // This implies obj could be a pattern?
      // If obj is specific, matched_objects returns just it.
      // Use matched_objects to support patterns.
      let list_req = ListObjectsRequest {
        key: req.key.clone(),
      };
      match self.matched_objects(&list_req) {
        Ok(objs) => {
          {
            // remove objects from objects cache
            let mut guard = self.objects.write().unwrap();
            match guard.get_mut(&req.table) {
              Some(set) => {
                set.retain(|obj| !objs.contains(obj));
              }
              None => {}
            }
          }

          for obj in objs {
            let mut sub_req = req.clone();
            sub_req.key.obj = obj;
            let (tx, _rx) = tokio::sync::oneshot::channel();
            let wrapper = MsdRequest::Delete {
              req: sub_req,
              resp_tx: tx,
            };
            self.workers.send(wrapper)?;
          }
          let _ = resp_tx.send(Ok(msd_table::Table::default()));
        }
        Err(e) => {
          let _ = resp_tx.send(Err(e));
        }
      }
    })
  }

  pub fn get_schema_arc(&self, table: &str) -> Result<Arc<TableSchema>, DbError> {
    let guard = self
      .schemas
      .read()
      .map_err(|_| DbError::InternalError("Lock poisoned".into()))?;
    guard
      .get(table)
      .cloned()
      .ok_or(DbError::TableNotFound(table.into()))
  }

  pub fn get_schema(&self, table: &str) -> Result<Table, DbError> {
    let guard = self
      .schemas
      .read()
      .map_err(|_| DbError::InternalError("Lock poisoned".into()))?;
    guard
      .get(table)
      .map(|s| s.table.clone())
      .ok_or(DbError::TableNotFound(table.into()))
  }

  pub fn list_tables(&self) -> Result<HashMap<SmolStr, Table>, DbError> {
    let guard = self
      .schemas
      .read()
      .map_err(|_| DbError::InternalError("Lock poisoned".into()))?;

    Ok(
      guard
        .iter()
        .map(|(k, v)| (k.clone(), v.table.clone()))
        .collect(),
    )
  }

  /// get the underlying store
  pub fn store(&self) -> &Arc<S> {
    &self.store
  }

  pub fn matched_objects(&self, req: &ListObjectsRequest) -> Result<HashSet<SmolStr>, DbError> {
    // KV tables: enumerate keys from store directly
    if self.is_kv_table(&req.table) {
      let wildcard = if req.obj.is_empty() {
        None
      } else {
        Some(Wildcard::new(req.obj.as_bytes()).map_err(|e| DbError::KeyPatternError(e))?)
      };
      let mut objects = HashSet::new();
      self
        .store
        .prefix_with(b"", None, &req.table, false, |k, _v| {
          let obj: SmolStr = unsafe { str::from_utf8_unchecked(k).into() };
          match &wildcard {
            Some(wc) => {
              if wc.is_match(obj.as_bytes()) {
                objects.insert(obj);
              }
            }
            None => {
              objects.insert(obj);
            }
          }
          true
        })?;
      return Ok(objects);
    }

    let objects_cache = self.objects.clone();
    let result = (|| {
      let guard = objects_cache
        .read()
        .map_err(|_| DbError::InternalError("Lock poisoned".into()))?;
      let set = guard
        .get(&req.table)
        .ok_or(DbError::TableNotFound(req.table.clone()))?;

      let wildcard = if req.obj.is_empty() {
        None
      } else {
        Some(Wildcard::new(req.obj.as_bytes()).map_err(|e| DbError::KeyPatternError(e))?)
      };

      let mut objects = HashSet::new();
      for obj in set {
        match &wildcard {
          Some(wc) => {
            if wc.is_match(obj.as_bytes()) {
              objects.insert(obj.clone());
            }
          }
          None => {
            objects.insert(obj.clone());
          }
        }
      }

      Ok::<HashSet<SmolStr>, DbError>(objects)
    })();
    result
  }

  pub fn matched_objects_vec(&self, req: &ListObjectsRequest) -> Result<Vec<SmolStr>, DbError> {
    if self.is_kv_table(&req.table) {
      let wildcard = if req.obj.is_empty() {
        None
      } else {
        Some(Wildcard::new(req.obj.as_bytes()).map_err(DbError::KeyPatternError)?)
      };
      let mut objects = Vec::new();
      self
        .store
        .prefix_with(b"", None, &req.table, false, |k, _v| {
          let obj: SmolStr = unsafe { str::from_utf8_unchecked(k).into() };
          match &wildcard {
            Some(wc) => {
              if wc.is_match(obj.as_bytes()) {
                objects.push(obj);
              }
            }
            None => {
              objects.push(obj);
            }
          }
          true
        })?;
      return Ok(objects);
    }

    let guard = self
      .objects
      .read()
      .map_err(|_| DbError::InternalError("Lock poisoned".into()))?;
    let set = guard
      .get(&req.table)
      .ok_or_else(|| DbError::TableNotFound(req.table.clone()))?;

    if req.obj.is_empty() || req.obj == "*" {
      let mut objects = Vec::with_capacity(set.len());
      objects.extend(set.iter().cloned());
      return Ok(objects);
    }

    let wildcard = Wildcard::new(req.obj.as_bytes()).map_err(DbError::KeyPatternError)?;
    let mut objects = Vec::new();
    for obj in set {
      if wildcard.is_match(obj.as_bytes()) {
        objects.push(obj.clone());
      }
    }
    Ok(objects)
  }
}

/// ## Private methods
impl<S: MsdStore + Send + Sync + 'static> MsdDb<S> {
  fn load_objects_for_table(&self, table: &str) -> Result<HashSet<SmolStr>, DbError> {
    let mut objects = HashSet::new();
    self
      .store
      .prefix_with(Key::index_prefix(), None, table, false, |k, _v| {
        if k.len() > Key::index_prefix().len() + 1 {
          let key = &k[Key::index_prefix().len() + 1..];
          objects.insert(unsafe { str::from_utf8_unchecked(key).into() });
        }
        true
      })?;
    Ok(objects)
  }

  fn load_schema(&self) -> Result<HashMap<SmolStr, Arc<TableSchema>>, DbError> {
    let mut schema_map: HashMap<SmolStr, Arc<TableSchema>> = HashMap::new();
    self.store.prefix_with(
      TABLE_SCHEMA_KEY_PREFIX.as_bytes(),
      None,
      SCHEMA_TABLE_NAME,
      false,
      |k, v| {
        let key: SmolStr =
          unsafe { str::from_utf8_unchecked(&k[TABLE_SCHEMA_KEY_PREFIX.len()..]).into() };
        match DbBinary::from_bytes(&v) {
          Ok(table) => {
            schema_map.insert(key, Arc::new(TableSchema::from_table(table)));
          }
          Err(err) => {
            warn!(key=key.as_str(), ?v, %err, "failed to deserialize table for schema entry");
          }
        }
        true
      },
    )?;
    Ok(schema_map)
  }

  fn create_table(&self, name: &str, table: &mut Table) -> Result<(), DbError> {
    // Before creating the table, validate its schema

    // must have at least one column
    if table.column_count() == 0 {
      return Err(DbError::InvalidTableSchema(
        "table must have at least one column".to_string(),
      ));
    }

    // KV table: must have exactly 2 columns, both String or Bytes
    if table.is_kv() {
      if table.column_count() != 2 {
        return Err(DbError::InvalidTableSchema(
          "KV table must have exactly 2 columns (key, value)".to_string(),
        ));
      }
      if let Some(group_size) = get_table_meta_ci(table, "groupSize") {
        let val = group_size.get_u32().copied().unwrap_or(1);
        if val != 0 {
          return Err(DbError::InvalidTableSchema(
            "KV table does not support groupSize".to_string(),
          ));
        }
      }
      for col in table.columns() {
        if col.kind != DataType::String && col.kind != DataType::Bytes {
          return Err(DbError::InvalidTableSchema(format!(
            "KV table column '{}' must be String or Bytes, got {:?}",
            col.name, col.kind
          )));
        }
      }
    } else {
      // For non-KV tables, validate more schema rules

      // primary key must be of type DateTime
      match table.column_by_index(table.pk_column()) {
        Some(pk_column) => {
          if pk_column.kind != DataType::DateTime {
            return Err(DbError::InvalidTableSchema(
              "primary key must be of type datetime".to_string(),
            ));
          }
        }
        None => {
          return Err(DbError::InvalidTableSchema(
            "table must have a primary key".to_string(),
          ));
        }
      }

      // chunkSize should be UInt32 and greater than 0 if exists
      if let Some(chunk_size) = get_table_meta_ci(table, "chunkSize") {
        // if chunkSize metadata exists, it must be of type UInt32
        let chunk_size = chunk_size.get_u32().ok_or(DbError::InvalidTableSchema(
          "chunkSize metadata must be of type UInt32".to_string(),
        ))?;
        if *chunk_size == 0 {
          return Err(DbError::InvalidTableSchema(
            "chunkSize metadata must be greater than 0".to_string(),
          ));
        }
      }

      // groupSize: case-insensitive, must be UInt32 if present; auto-set for wide tables if omitted
      let existing_group_key = table.metadata().and_then(|meta| {
        meta
          .keys()
          .find(|k| k.eq_ignore_ascii_case("groupSize"))
          .cloned()
      });
      if let Some(existing_key) = existing_group_key {
        let gs = table
          .get_table_meta(&existing_key)
          .and_then(|v| v.get_u32())
          .copied()
          .ok_or_else(|| {
            DbError::InvalidTableSchema("groupSize metadata must be of type UInt32".to_string())
          })?;
        if existing_key != "groupSize" {
          table.set_table_meta("groupSize", Variant::UInt32(gs))?;
        }
      } else if table.column_count() > AUTO_GROUP_COL_THRESHOLD {
        table.set_table_meta("groupSize", Variant::UInt32(DEFAULT_AUTO_GROUP_SIZE))?;
      }

      // round should be a valid time unit string if exists
      if let Some(round) = get_table_meta_ci(table, "round") {
        // if round metadata exists, it must be of type String
        let round = round.get_str().ok_or(DbError::InvalidTableSchema(
          "round metadata must be of type String".to_string(),
        ))?;
        // validate round unit
        parse_unit(round).map_err(|_| {
          DbError::InvalidTableSchema("round metadata has invalid time unit".to_string())
        })?;
      }

      if let Some(chan) = get_table_meta_ci(table, "chan") {
        // if chan metadata exists, it must be of type String
        let _chan = chan.get_str().ok_or(DbError::InvalidTableSchema(
          "chan metadata must be of type String".to_string(),
        ))?;

        let chans = Chan::parse_from_table(table);

        if let Some(chans) = chans {
          for chan in chans {
            for target in chan.tables() {
              let schema = self.schemas.read().unwrap();
              let target_schema = schema
                .get(target)
                .ok_or(DbError::TableNotFound(target.clone()))?;

              if !chan.match_target(&target_schema.table) {
                return Err(DbError::InvalidTableSchema(format!(
                  "chan targets have different schema for '{}' and '{}'",
                  target, name
                )));
              }
            }
          }
        }
      }
    }

    // Create the table in the store
    self.store.new_table(SCHEMA_TABLE_NAME)?;
    if !self.store.new_table(name)? {
      // table already exists
      return Ok(());
    }

    let key = format!("{}{}", TABLE_SCHEMA_KEY_PREFIX, name);
    let value = table.to_bytes()?;
    self
      .store
      .put(key.as_bytes(), value, SCHEMA_TABLE_NAME, None)?;

    let name: SmolStr = name.into();
    let table_schema = Arc::new(TableSchema::from_table(table.clone()));

    let mut schemas = self.schemas.write().unwrap();
    schemas.insert(name.clone(), table_schema);
    let mut objects = self.objects.write().unwrap();
    objects.insert(name.clone(), HashSet::new());
    Ok(())
  }

  fn drop_table(&self, name: &str) -> Result<(), DbError> {
    let key = format!("{}{}", TABLE_SCHEMA_KEY_PREFIX, name);
    self.store.delete(key.as_bytes(), SCHEMA_TABLE_NAME)?;

    {
      let mut schemas = self.schemas.write().unwrap();
      schemas.remove(name);
    }
    {
      let mut objects = self.objects.write().unwrap();
      objects.remove(name);
    }
    self.store.drop_table(name)?;
    Ok(())
  }

  /// Check whether the given table is a KV table without cloning its schema
  pub fn is_kv_table(&self, table_name: &str) -> bool {
    self
      .schemas
      .read()
      .ok()
      .and_then(|guard| guard.get(table_name).map(|s| s.is_kv))
      .unwrap_or(false)
  }

  fn handle_kv_insert(&self, mut req: InsertRequest) -> Result<Table, DbError> {
    let table = req.take_table().map_err(|e| DbError::from(e))?;
    if table.column_count() < 2 {
      return Err(DbError::InternalError(
        "KV table must have at least 2 columns".into(),
      ));
    }
    let mut rows = table.rows(false);
    while let Some(row) = rows.next_cached() {
      let key_bytes: &[u8] = match row[0].get_str() {
        Some(s) => s.as_bytes(),
        None => match row[0].get_bytes() {
          Some(b) => b,
          None => {
            return Err(DbError::InternalError(
              "KV key must be String or Bytes".into(),
            ));
          }
        },
      };
      let value_bytes = match row[1].get_str() {
        Some(s) => s.as_bytes().to_vec(),
        None => match row[1].get_bytes() {
          Some(b) => b.to_vec(),
          None => {
            return Err(DbError::InternalError(
              "KV value must be String or Bytes".into(),
            ));
          }
        },
      };
      self
        .store
        .put(key_bytes, value_bytes, &req.key.table, None)?;
    }
    Ok(Table::default())
  }

  fn handle_kv_query(&self, req: &QueryRequest) -> Result<Table, DbError> {
    let schema_arc = self.get_schema_arc(&req.key.table)?;
    let schema = &schema_arc.table;

    let key_col = schema
      .column_by_index(0)
      .ok_or(DbError::InternalError("KV table missing key column".into()))?;
    let value_col = schema.column_by_index(1).ok_or(DbError::InternalError(
      "KV table missing value column".into(),
    ))?;

    let mut result = schema.to_empty();

    if req.key.obj.is_empty() || req.key.obj.contains('*') || req.key.obj.contains('?') {
      let prefix = if req.key.obj.is_empty() || req.key.obj == "*" {
        b""
      } else {
        let end = req
          .key
          .obj
          .find(|c| c == '*' || c == '?')
          .unwrap_or(req.key.obj.len());
        &req.key.obj.as_bytes()[..end]
      };
      let prefix_len = if prefix.is_empty() {
        None
      } else {
        Some(prefix.len())
      };
      self
        .store
        .prefix_with(prefix, prefix_len, &req.key.table, false, |k, v| {
          let obj_str = String::from_utf8_lossy(k);
          let val_str = String::from_utf8_lossy(v);
          let key_val = match key_col.kind {
            DataType::Bytes => Variant::Bytes(obj_str.as_bytes().to_vec()),
            _ => Variant::String(obj_str.to_string()),
          };
          let val = match value_col.kind {
            DataType::Bytes => Variant::Bytes(val_str.as_bytes().to_vec()),
            _ => Variant::String(val_str.to_string()),
          };
          let _ = result.push_row(vec![key_val, val]);
          true
        })?;
    } else {
      match self.store.get(req.key.obj.as_bytes(), &req.key.table)? {
        Some(bytes) => {
          let val_str = String::from_utf8_lossy(&bytes);
          let key_val = match key_col.kind {
            DataType::Bytes => Variant::Bytes(req.key.obj.as_bytes().to_vec()),
            _ => Variant::String(req.key.obj.to_string()),
          };
          let val = match value_col.kind {
            DataType::Bytes => Variant::Bytes(val_str.as_bytes().to_vec()),
            _ => Variant::String(val_str.to_string()),
          };
          result.push_row(vec![key_val, val])?;
        }
        None => {}
      }
    }

    result = result.replace_metadata([("table", &req.key.table.to_string())]);
    Ok(result)
  }

  fn handle_kv_delete(&self, req: &DeleteRequest) -> Result<Table, DbError> {
    if req.key.obj.is_empty() || req.key.obj.contains('*') || req.key.obj.contains('?') {
      let prefix = if req.key.obj.is_empty() || req.key.obj == "*" {
        b""
      } else {
        let end = req
          .key
          .obj
          .find(|c| c == '*' || c == '?')
          .unwrap_or(req.key.obj.len());
        &req.key.obj.as_bytes()[..end]
      };
      let prefix_len = if prefix.is_empty() {
        None
      } else {
        Some(prefix.len())
      };
      let mut keys: Vec<Vec<u8>> = Vec::new();
      self
        .store
        .prefix_with(prefix, prefix_len, &req.key.table, false, |k, _v| {
          keys.push(k.to_vec());
          true
        })?;
      for key in keys {
        self.store.delete(key, &req.key.table)?;
      }
    } else {
      self.store.delete(req.key.obj.as_bytes(), &req.key.table)?;
    }
    Ok(Table::default())
  }

  /// update the schema description
  fn update_schema_desc(
    &self,
    table_name: SmolStr,
    field: SmolStr,
    desc: SmolStr,
  ) -> Result<(), DbError> {
    let updated_table = {
      let mut guard = self
        .schemas
        .write()
        .map_err(|_| DbError::InternalError("Lock poisoned".into()))?;
      let current = guard
        .get(&table_name)
        .ok_or(DbError::TableNotFound(table_name.clone()))?;
      let mut table = current.table.clone();

      if field.is_empty() {
        table.set_table_meta("desc", desc.as_str().into())?;
      } else {
        table.set_field_meta(field, "desc", desc.as_str().into())?;
      }

      let key = format!("{}{}", TABLE_SCHEMA_KEY_PREFIX, table_name.as_str());
      let value = table.to_bytes()?;
      self.store.put(key, value, SCHEMA_TABLE_NAME, None)?;

      guard.insert(
        table_name.clone(),
        Arc::new(TableSchema::from_table(table.clone())),
      );
      table
    };

    let _ = self
      .workers
      .broadcast(MsdRequest::create_table(table_name, updated_table));

    Ok(())
  }
}
