// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

use std::{path::Path, sync::Once, vec};

use anyhow::Result;
use msd_db::{
  MsdDb,
  MsdDbOptions,
  request::{DeleteRequest, InsertData, InsertRequest, MsdRequest, QueryRequest, RequestKey}, // Added DeleteRequest
};
use msd_request::AggStateId;
use msd_store::RocksDbStore;
use msd_table::{Series, Table, Variant, parse_datetime, table, v};
use tempfile::Builder as TempDirBuilder;
use tracing::info;

type Db = MsdDb<RocksDbStore>;

static INIT: Once = Once::new();

fn setup() {
  INIT.call_once(|| {
    tracing_subscriber::fmt()
      .with_env_filter("msd_db=trace")
      .try_init()
      .ok();
  });
}

async fn create_db<P: AsRef<Path>>(path: P) -> Result<Db> {
  let s = RocksDbStore::new(path)?;
  let opts = MsdDbOptions {
    worker_count: 1,
    ..Default::default()
  };
  let db = MsdDb::new(s, opts).await?;
  Ok(db)
}

fn remove_db<P: AsRef<Path>>(path: P) -> Result<()> {
  let _ = std::fs::remove_dir_all(path);
  Ok(())
}

fn create_table() -> Table {
  let table = table!(
    {name: "ts", kind: datetime},
    {name: "open", kind: f64},
  );

  let metadata = [("chunkSize", v!(10u32)), ("round", v!("1d"))];

  table.replace_metadata(metadata)
}

async fn init_db<P: AsRef<Path>>(path: P, clear: bool, table: &str, schema: Table) -> Result<Db> {
  if clear {
    remove_db(path.as_ref())?;
  }
  let db = create_db(path.as_ref()).await?;
  let req = MsdRequest::create_table(table, schema);
  db.request(req).await?;
  Ok(db)
}

const ONE_DAY: i64 = 86400;

fn sample_data(n: usize, start_date: &str, step_secs: i64) -> Vec<Series> {
  let ts = build_datetime_series(start_date, n, step_secs).unwrap();
  let open = build_f64_series(10.0, n, 1.0);
  vec![ts, open]
}

fn build_datetime_series(start: &str, count: usize, step_secs: i64) -> Result<Series> {
  let ts = parse_datetime(start)?;
  let step = step_secs * 1_000_000; // microseconds
  let v = (0..count).map(|i| ts + i as i64 * step).collect();
  Ok(Series::DateTime(v))
}

fn build_f64_series(start: f64, count: usize, step: f64) -> Series {
  let v = (0..count).map(|i| start + i as f64 * step).collect();
  Series::Float64(v)
}

async fn do_query(db: &Db, table: &str, obj: &str) -> Result<Table> {
  let (req, rx) = MsdRequest::query(QueryRequest {
    key: RequestKey::new(table, obj),
    ..Default::default()
  });
  db.request(req).await?;
  let table = rx.await??;
  Ok(table)
}
async fn do_delete(db: &Db, table: &str, obj: &str) -> Result<()> {
  let (req, rx) = MsdRequest::delete(DeleteRequest {
    key: RequestKey::new(table, obj),
    ..Default::default()
  });
  db.request(req).await?;
  rx.await??;
  Ok(())
}

async fn do_drop_table(db: &Db, table: &str) -> Result<()> {
  let req = MsdRequest::drop_table(table);
  db.request(req).await?;
  Ok(())
}

#[tokio::test]
async fn test_create_db() -> Result<()> {
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;
  let db = init_db(path, true, "kline1d", create_table()).await?;

  let invalid_table = table!(
    {name: "ts", kind: u64}, // invalid primary key
    {name: "open", kind: f64},
  );
  let req = MsdRequest::create_table("invalid_t1", invalid_table);
  let res = db.request(req).await;
  assert!(res.is_err());

  Ok(())
}

#[tokio::test]
async fn test_insert_new() -> Result<()> {
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;
  let db = init_db(path, true, "kline1d", create_table()).await?;
  let n = 25;
  let req = InsertRequest {
    key: RequestKey::new("kline1d", "SH600000"),
    data: InsertData::Columns(sample_data(n, "2023-01-01", ONE_DAY)),
    truncate: None,
  };
  // Convert to table using schema
  let schema = db.get_schema("kline1d")?;
  let mut req_vec = req.to_table(&schema)?;
  let (req, rx) = MsdRequest::insert(req_vec.remove(0));

  db.request(req).await?;
  let _res = rx.await??;
  Ok(())
}

async fn insert_data(
  db: &Db,
  table: &str,
  obj: &str,
  count: usize,
  start_date: &str,
  step_secs: i64,
) -> Result<()> {
  let req = InsertRequest {
    key: RequestKey::new(table, obj),
    data: InsertData::Columns(sample_data(count, start_date, step_secs)),
    truncate: None,
  };
  let mut req = req.to_table(&db.get_schema(table)?)?;
  assert!(req.len() == 1);
  let (req, rx) = MsdRequest::insert(req.remove(0));
  db.request(req).await?;
  let _res = rx.await??;
  Ok(())
}

#[tokio::test]
async fn test_insert_existing() -> Result<()> {
  setup();
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;
  let db = init_db(path, true, "kline1d", create_table()).await?;
  let n = 25;
  insert_data(&db, "kline1d", "SH600000", n, "2023-01-01", ONE_DAY).await?;
  let table = do_query(&db, "kline1d", "SH600000").await?;
  assert_eq!(table.column_count(), 2);
  assert_eq!(table.row_count(), n);

  insert_data(&db, "kline1d", "SH600000", n, "2023-01-26", ONE_DAY).await?;

  let table = do_query(&db, "kline1d", "SH600000").await?;
  assert_eq!(table.column_count(), 2);
  assert_eq!(table.row_count(), n * 2);

  Ok(())
}

#[tokio::test]
async fn test_insert_multiple_objects() -> Result<()> {
  setup();
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;
  let db = init_db(path, true, "kline1d", create_table()).await?;
  let objects = vec![
    "SH600000", "SH600001", "SH600002", "SZ000001", "SZ000002", "SZ000003",
  ];
  for obj in objects {
    insert_data(&db, "kline1d", obj, 25, "2023-01-01", ONE_DAY).await?;
  }
  Ok(())
}

#[tokio::test]
async fn test_query() -> Result<()> {
  // Use insert_existing test path to reuse data? No, concurrency issue.
  // Re-init db with false? But previous test handles lifecycle.
  // Better just create new DB.
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;
  let db = init_db(path, true, "kline1d", create_table()).await?;

  // Need data to query
  insert_data(&db, "kline1d", "SH600000", 25, "2023-01-01", ONE_DAY).await?;
  insert_data(&db, "kline1d", "SH600000", 25, "2023-01-26", ONE_DAY).await?;

  let n = 25;

  let (req, rx) = MsdRequest::query(QueryRequest {
    key: RequestKey::new("kline1d", "SH600000"),
    ..Default::default()
  });

  db.request(req).await?;
  let table = rx.await??;
  assert_eq!(table.column_count(), 2);
  assert_eq!(table.row_count(), n * 2);
  Ok(())
}

#[tokio::test]
async fn test_create_db_kline() -> Result<()> {
  setup();
  let path = "/tmp/msd_store_test_db";
  let db = init_db(path, true, "kline1d", create_table()).await?;

  let table = table!(
    {name: "ts", kind: datetime},
    {name: "open", kind: f64},
    {name: "high", kind: f64},
    {name: "low", kind: f64},
    {name: "close", kind: f64},
    {name: "volume", kind: f64},
    {name: "amount", kind: f64},
  );

  let table = table.replace_metadata([("chunkSize", v!(250u32)), ("round", v!("1d"))]);

  info!(?table, "Creating table");

  let req = MsdRequest::create_table("kline", table);
  db.request(req).await?;

  Ok(())
}

#[tokio::test]
async fn test_create_db_with_chan() -> Result<()> {
  setup();
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;
  let db = init_db(path, true, "kline1d", create_table()).await?;

  let kline_schema = table!(
    {name: "ts", kind: datetime},
    {name: "open", kind: f64},
    {name: "high", kind: f64},
    {name: "low", kind: f64},
    {name: "close", kind: f64},
    {name: "volume", kind: f64},
    {name: "amount", kind: f64},
  );
  let table = kline_schema.replace_metadata([("chan", v!("kline1d:ts,changed_if(open, close)"))]);

  info!(?table, "Creating table with chan");

  let req = MsdRequest::create_table("kline_chan", table);
  db.request(req).await?;

  //do_query(&db, "kline_chan", "SH600000").await?;

  Ok(())
}

#[tokio::test]
async fn test_delete() -> Result<()> {
  setup();
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;
  let db = init_db(path, true, "kline1d", create_table()).await?;

  // Insert data
  insert_data(&db, "kline1d", "SH600000", 25, "2023-01-01", ONE_DAY).await?;
  insert_data(&db, "kline1d", "SH600001", 25, "2023-01-01", ONE_DAY).await?;

  let table = do_query(&db, "kline1d", "SH600000").await?;
  assert_eq!(table.row_count(), 25, "SH600000 inserted failed");

  // Delete SH600000
  do_delete(&db, "kline1d", "SH600000").await?;

  // Verify deleted, should return error
  assert!(
    do_query(&db, "kline1d", "SH600000").await.is_err(),
    "SH600000 deleted failed"
  );

  // Verify SH600001 still exists
  let table = do_query(&db, "kline1d", "SH600001").await?;
  assert_eq!(table.row_count(), 25, "SH600001 deleted failed");

  // Delete entire table
  do_delete(&db, "kline1d", "").await?;

  // Verify SH600001 is gone, should return error
  assert!(
    do_query(&db, "kline1d", "SH600001").await.is_err(),
    "SH600001 deleted failed"
  );

  // Delete entire table
  do_delete(&db, "kline1d", "").await?;

  // Verify SH600001 is gone, should return error
  assert!(
    do_query(&db, "kline1d", "SH600001").await.is_err(),
    "SH600001 deleted failed"
  );

  // Insert data again, should be ok
  insert_data(&db, "kline1d", "SH600000", 25, "2023-01-01", ONE_DAY).await?;
  insert_data(&db, "kline1d", "SH600001", 25, "2023-01-01", ONE_DAY).await?;

  // Verify inserted
  let table = do_query(&db, "kline1d", "SH600000").await?;
  assert_eq!(table.row_count(), 25, "SH600000 inserted failed");

  // Drop table
  do_drop_table(&db, "kline1d").await?;

  // Verify SH600001 is gone, should return error
  assert!(
    do_query(&db, "kline1d", "SH600001").await.is_err(),
    "SH600001 deleted failed"
  );

  // can't insert data to dropped table
  assert!(
    insert_data(&db, "kline1d", "SH600000", 25, "2023-01-01", ONE_DAY)
      .await
      .is_err(),
    "SH600000 inserted to dropped table failed"
  );

  Ok(())
}

#[tokio::test]
async fn test_insert_agg() -> Result<()> {
  setup();
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;

  let table = table!(
    {name: "ts", kind: datetime},
    {name: "open", kind: f64},
    {name: "high", kind: f64},
    {name: "low", kind: f64},
    {name: "close", kind: f64},
    {name: "volume", kind: f64},
  );

  let mut table = table.replace_metadata([("chunkSize", v!(250u32)), ("round", v!("1m"))]);

  let fields_agg = [
    ("open", AggStateId::First),
    ("high", AggStateId::Max),
    ("low", AggStateId::Min),
    ("volume", AggStateId::Sum),
  ];

  fields_agg
    .iter()
    .for_each(|(name, agg)| match table.column_mut(name) {
      Some(col) => col.add_metadata("agg".into(), Variant::String(agg.to_string())),
      None => {}
    });

  let n = 60 * 4;

  // build snapshot data every 3 seconds
  let data = vec![
    build_datetime_series("2023-01-01 09:30:00", n, 3).unwrap(),
    build_f64_series(0.0, n, 1.0), // open
    build_f64_series(0.0, n, 1.0), // high
    build_f64_series(0.0, n, 1.0), // low
    build_f64_series(0.0, n, 1.0), // close
    build_f64_series(1.0, n, 0.0), // volume
  ];

  let db = init_db(path, true, "kline1m", table).await?;

  let req = InsertRequest {
    key: RequestKey::new("kline1m", "SH600000"),
    data: InsertData::Columns(data),
    truncate: None,
  };
  let mut req = req.to_table(&db.get_schema("kline1m")?)?;
  assert!(req.len() == 1);
  let (req, rx) = MsdRequest::insert(req.remove(0));
  db.request(req).await?;
  let _res = rx.await??;

  let table = do_query(&db, "kline1m", "SH600000").await?;
  assert_eq!(table.column_count(), 6);
  assert_eq!(table.row_count(), n * 3 / 60);

  assert_eq!(
    table.column("ts").unwrap().data,
    Series::DateTime(vec![
      1672536600000000, // 2023-01-01 09:30:00
      1672536660000000, // 2023-01-01 09:31:00
      1672536720000000, // 2023-01-01 09:32:00
      1672536780000000, // 2023-01-01 09:33:00
      1672536840000000, // 2023-01-01 09:34:00
      1672536900000000, // 2023-01-01 09:35:00
      1672536960000000, // 2023-01-01 09:36:00
      1672537020000000, // 2023-01-01 09:37:00
      1672537080000000, // 2023-01-01 09:38:00
      1672537140000000, // 2023-01-01 09:39:00
      1672537200000000, // 2023-01-01 09:40:00
      1672537260000000, // 2023-01-01 09:41:00
    ])
  );

  assert_eq!(
    table.column("open").unwrap().data,
    Series::Float64(vec![
      0.0, 20.0, 40.0, 60.0, 80.0, 100.0, 120.0, 140.0, 160.0, 180.0, 200.0, 220.0
    ]),
    "open wrong, should be first value of each minute"
  );

  assert_eq!(
    table.column("high").unwrap().data,
    Series::Float64(vec![
      19.0, 39.0, 59.0, 79.0, 99.0, 119.0, 139.0, 159.0, 179.0, 199.0, 219.0, 239.0
    ]),
    "high wrong, should be max value of each minute"
  );

  assert_eq!(
    table.column("low").unwrap().data,
    Series::Float64(vec![
      0.0, 20.0, 40.0, 60.0, 80.0, 100.0, 120.0, 140.0, 160.0, 180.0, 200.0, 220.0
    ]),
    "low wrong, should be min value of each minute"
  );

  assert_eq!(
    table.column("close").unwrap().data,
    Series::Float64(vec![
      19.0, 39.0, 59.0, 79.0, 99.0, 119.0, 139.0, 159.0, 179.0, 199.0, 219.0, 239.0
    ]),
    "close wrong, should be last value of each minute"
  );

  assert_eq!(
    table.column("volume").unwrap().data,
    Series::Float64(vec![
      20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0
    ]),
    "volume sum wrong, should be sum of each minute"
  );

  Ok(())
}

// This test chan function, we insert data to snapshot table, and chan to kline1m table
#[tokio::test]
async fn test_chan() -> Result<()> {
  setup();
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;

  let snapshot_table = table!(
    {name: "ts", kind: datetime},
    {name: "open", kind: f64},
    {name: "high", kind: f64},
    {name: "low", kind: f64},
    {name: "close", kind: f64},
    {name: "volume", kind: f64},
  );

  let mut kline1m_table = snapshot_table
    .clone()
    .replace_metadata([("chunkSize", v!(250u32)), ("round", v!("1m"))]);

  let snapshot_table = snapshot_table.replace_metadata([
    ("chunkSize", v!(250u32)),
    ("chan", v!("kline1m: ts, open, high, low, close, volume")),
  ]);

  let fields_agg = [
    ("open", AggStateId::First),
    ("high", AggStateId::Max),
    ("low", AggStateId::Min),
    ("volume", AggStateId::Sum),
  ];

  fields_agg
    .iter()
    .for_each(|(name, agg)| match kline1m_table.column_mut(name) {
      Some(col) => col.add_metadata("agg".into(), Variant::String(agg.to_string())),
      None => {}
    });

  let n = 60 * 4;

  // build snapshot data every 3 seconds
  let data = vec![
    build_datetime_series("2023-01-01 09:30:00", n, 3).unwrap(),
    build_f64_series(0.0, n, 1.0), // open
    build_f64_series(0.0, n, 1.0), // high
    build_f64_series(0.0, n, 1.0), // low
    build_f64_series(0.0, n, 1.0), // close
    build_f64_series(1.0, n, 0.0), // volume
  ];

  let db = init_db(path, true, "kline1m", kline1m_table).await?;
  db.request(MsdRequest::create_table("snapshot", snapshot_table))
    .await?;

  let req = InsertRequest {
    key: RequestKey::new("snapshot", "SH600000"),
    data: InsertData::Columns(data),
    truncate: None,
  };
  let mut req = req.to_table(&db.get_schema("snapshot")?)?;
  assert!(req.len() == 1);
  let (req, rx) = MsdRequest::insert(req.remove(0));
  db.request(req).await?;
  let _res = rx.await??;

  let table = do_query(&db, "kline1m", "SH600000").await?;
  assert_eq!(table.column_count(), 6);
  assert_eq!(table.row_count(), n * 3 / 60);

  assert_eq!(
    table.column("ts").unwrap().data,
    Series::DateTime(vec![
      1672536600000000, // 2023-01-01 09:30:00
      1672536660000000, // 2023-01-01 09:31:00
      1672536720000000, // 2023-01-01 09:32:00
      1672536780000000, // 2023-01-01 09:33:00
      1672536840000000, // 2023-01-01 09:34:00
      1672536900000000, // 2023-01-01 09:35:00
      1672536960000000, // 2023-01-01 09:36:00
      1672537020000000, // 2023-01-01 09:37:00
      1672537080000000, // 2023-01-01 09:38:00
      1672537140000000, // 2023-01-01 09:39:00
      1672537200000000, // 2023-01-01 09:40:00
      1672537260000000, // 2023-01-01 09:41:00
    ])
  );

  assert_eq!(
    table.column("open").unwrap().data,
    Series::Float64(vec![
      0.0, 20.0, 40.0, 60.0, 80.0, 100.0, 120.0, 140.0, 160.0, 180.0, 200.0, 220.0
    ]),
    "open wrong, should be first value of each minute"
  );

  assert_eq!(
    table.column("high").unwrap().data,
    Series::Float64(vec![
      19.0, 39.0, 59.0, 79.0, 99.0, 119.0, 139.0, 159.0, 179.0, 199.0, 219.0, 239.0
    ]),
    "high wrong, should be max value of each minute"
  );

  assert_eq!(
    table.column("low").unwrap().data,
    Series::Float64(vec![
      0.0, 20.0, 40.0, 60.0, 80.0, 100.0, 120.0, 140.0, 160.0, 180.0, 200.0, 220.0
    ]),
    "low wrong, should be min value of each minute"
  );

  assert_eq!(
    table.column("close").unwrap().data,
    Series::Float64(vec![
      19.0, 39.0, 59.0, 79.0, 99.0, 119.0, 139.0, 159.0, 179.0, 199.0, 219.0, 239.0
    ]),
    "close wrong, should be last value of each minute"
  );

  assert_eq!(
    table.column("volume").unwrap().data,
    Series::Float64(vec![
      20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0
    ]),
    "volume sum wrong, should be sum of each minute"
  );

  Ok(())
}

#[tokio::test]
async fn test_drop_table() -> Result<()> {
  setup();
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;

  let schema = create_table();

  let db = init_db(path, true, "kline1d", schema.clone()).await?;

  let data = sample_data(10, "2023-01-01", ONE_DAY);
  let insert_req = InsertRequest {
    key: RequestKey::new("kline1d", "SH600000"),
    data: InsertData::Columns(data),
    truncate: None,
  };
  let mut req = insert_req.clone().to_table(&schema)?;
  assert!(req.len() == 1);
  let (req, rx) = MsdRequest::insert(req.remove(0));
  db.request(req).await?;
  let _res = rx.await??;

  let table = do_query(&db, "kline1d", "SH600000").await?;
  assert_eq!(table.row_count(), 10);

  db.request(MsdRequest::drop_table("kline1d")).await?;

  let res = do_query(&db, "kline1d", "SH600000").await;
  assert!(res.is_err(), "table should be dropped");

  // create table again
  let req = MsdRequest::create_table("kline1d", schema.clone());
  db.request(req).await?;

  let res = do_query(&db, "kline1d", "SH600000").await;
  assert!(
    res.is_err(),
    "table should not exist after table is dropped"
  );

  // insert data again
  let mut req = insert_req.clone().to_table(&schema)?;
  assert!(req.len() == 1);
  let (req, rx) = MsdRequest::insert(req.remove(0));
  db.request(req).await?;
  let _res = rx.await??;

  let table = do_query(&db, "kline1d", "SH600000").await?;
  assert_eq!(table.row_count(), 10);

  Ok(())
}

#[tokio::test]
async fn test_kv_mode() -> Result<()> {
  setup();
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;
  let db = create_db(path).await?;

  // 1. Create a KV table using SQL
  let sql_create = "CREATE TABLE config (key STRING, value STRING) WITH (engine='kv');";
  let requests = msd_db::request::sql_to_request(sql_create)?;
  assert_eq!(requests.len(), 1);
  match &requests[0] {
    msd_db::request::SqlRequest::CreateTable(name, table) => {
      assert_eq!(name, "config");
      assert!(table.is_kv());
      let req = MsdRequest::create_table(name.clone(), table.clone());
      db.request(req).await?;
    }
    _ => panic!("Expected CreateTable request"),
  }

  // Verify get_schema
  let schema = db.get_schema("config")?;
  assert!(schema.is_kv());
  assert_eq!(schema.column_count(), 2);

  // 2. Insert KV pairs using SQL
  let sql_insert = "INSERT INTO config VALUES ('host', 'localhost'), ('port', '8080');";
  let requests = msd_db::request::sql_to_request(sql_insert)?;
  // sql_to_request splits it by object, so we should have 2 requests: 'host' and 'port'
  assert_eq!(requests.len(), 2);

  for req in requests {
    match req {
      msd_db::request::SqlRequest::Insert(insert_req) => {
        let sub_reqs = insert_req.to_table(&schema)?;
        assert_eq!(sub_reqs.len(), 1);
        for sub_req in sub_reqs {
          let (m_req, rx) = MsdRequest::insert(sub_req);
          db.request(m_req).await?;
          let _ = rx.await??;
        }
      }
      _ => panic!("Expected Insert request"),
    }
  }

  // 3. Query a single KV pair using SQL
  let sql_query_host = "SELECT * FROM config WHERE obj='host';";
  let requests = msd_db::request::sql_to_request(sql_query_host)?;
  assert_eq!(requests.len(), 1);
  match &requests[0] {
    msd_db::request::SqlRequest::Query(query_req) => {
      let (m_req, rx) = MsdRequest::query(query_req.clone());
      db.request(m_req).await?;
      let table = rx.await??;
      assert_eq!(table.row_count(), 1);
      assert_eq!(table.column_count(), 2);
      assert_eq!(
        table
          .column("key")
          .unwrap()
          .data
          .get(0)
          .unwrap()
          .get_str()
          .unwrap(),
        "host"
      );
      assert_eq!(
        table
          .column("value")
          .unwrap()
          .data
          .get(0)
          .unwrap()
          .get_str()
          .unwrap(),
        "localhost"
      );
    }
    _ => panic!("Expected Query request"),
  }

  // 4. Query all KV pairs using wildcard
  let sql_query_all = "SELECT * FROM config WHERE obj='*';";
  let requests = msd_db::request::sql_to_request(sql_query_all)?;
  assert_eq!(requests.len(), 1);
  match &requests[0] {
    msd_db::request::SqlRequest::Query(query_req) => {
      let (m_req, rx) = MsdRequest::query(query_req.clone());
      db.request(m_req).await?;
      let table = rx.await??;
      assert_eq!(table.row_count(), 2);

      let keys = table.column("key").unwrap().data.get_string().unwrap();
      let values = table.column("value").unwrap().data.get_string().unwrap();
      assert_eq!(keys, &vec!["host".to_string(), "port".to_string()]);
      assert_eq!(values, &vec!["localhost".to_string(), "8080".to_string()]);
    }
    _ => panic!("Expected Query request"),
  }

  // 5. Delete a KV pair
  let sql_delete = "DELETE FROM config WHERE obj='port';";
  let requests = msd_db::request::sql_to_request(sql_delete)?;
  assert_eq!(requests.len(), 1);
  match &requests[0] {
    msd_db::request::SqlRequest::Delete(delete_req) => {
      let (m_req, rx) = MsdRequest::delete(delete_req.clone());
      db.request(m_req).await?;
      let _ = rx.await??;
    }
    _ => panic!("Expected Delete request"),
  }

  // Query all again, should only have 'host'
  let requests = msd_db::request::sql_to_request(sql_query_all)?;
  match &requests[0] {
    msd_db::request::SqlRequest::Query(query_req) => {
      let (m_req, rx) = MsdRequest::query(query_req.clone());
      db.request(m_req).await?;
      let table = rx.await??;
      assert_eq!(table.row_count(), 1);
      assert_eq!(
        table
          .column("key")
          .unwrap()
          .data
          .get(0)
          .unwrap()
          .get_str()
          .unwrap(),
        "host"
      );
    }
    _ => panic!("Expected Query request"),
  }

  // 6. Delete all KV pairs using wildcard
  let sql_delete_all = "DELETE FROM config WHERE obj='*';";
  let requests = msd_db::request::sql_to_request(sql_delete_all)?;
  assert_eq!(requests.len(), 1);
  match &requests[0] {
    msd_db::request::SqlRequest::Delete(delete_req) => {
      let (m_req, rx) = MsdRequest::delete(delete_req.clone());
      db.request(m_req).await?;
      let _ = rx.await??;
    }
    _ => panic!("Expected Delete request"),
  }

  // Query all again, should be empty
  let requests = msd_db::request::sql_to_request(sql_query_all)?;
  match &requests[0] {
    msd_db::request::SqlRequest::Query(query_req) => {
      let (m_req, rx) = MsdRequest::query(query_req.clone());
      db.request(m_req).await?;
      let table = rx.await??;
      assert_eq!(table.row_count(), 0);
    }
    _ => panic!("Expected Query request"),
  }

  Ok(())
}

#[tokio::test]
async fn test_insert_overwrite_existing_pk() -> Result<()> {
  setup();
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;
  // chunkSize = 10, round = 2d so we have gaps between existing PKs to test non-existent PKs inside chunk ranges
  let schema = table!(
    {name: "ts", kind: datetime},
    {name: "open", kind: f64},
  )
  .replace_metadata([("chunkSize", v!(10u32)), ("round", v!("1d"))]);

  let db = init_db(path, true, "kline1d", schema.clone()).await?;

  // Insert 25 rows with step = 2 days:
  // Chunk 0 (flushed): index 0..10  (day 0, 2, 4, ..., 18)
  // Chunk 1 (flushed): index 10..20 (day 20, 22, 24, ..., 38)
  // Chunk 2 (in cache): index 20..25 (day 40, 42, 44, 46, 48)
  // Initial open values: 10.0, 11.0, ..., 34.0
  let n = 25;
  insert_data(&db, "kline1d", "SH600000", n, "2023-01-01", ONE_DAY * 2).await?;

  let base_ts = parse_datetime("2023-01-01")?;
  let day_us = ONE_DAY * 1_000_000;

  // Prepare an update batch covering:
  // 1. Non-existent PK before all chunks: base_ts - 2 * day_us (ignored)
  // 2. Existing PKs in historical chunk 0: day 0 (idx 0 -> 100.0) and day 4 (idx 2 -> 102.0)
  // 3. Non-existent PK inside historical chunk 0: day 1 (ignored)
  // 4. Non-existent PK between chunk 0 and chunk 1: day 19 (ignored)
  // 5. Existing PK in historical chunk 1: day 22 (idx 11 -> 111.0)
  // 6. Existing PK in cache (chunk 2): day 42 (idx 21 -> 121.0)
  // 7. Non-existent PK inside cache range: day 43 (ignored)
  // 8. Existing cached_last_pk: day 48 (idx 24 -> 124.0)
  // 9. New PK after cached_last_pk: day 50 (idx 25 -> 125.0)
  let update_ts = Series::DateTime(vec![
    base_ts - 2 * day_us,
    base_ts + 0 * day_us,
    base_ts + 1 * day_us,
    base_ts + 4 * day_us,
    base_ts + 19 * day_us,
    base_ts + 22 * day_us,
    base_ts + 42 * day_us,
    base_ts + 43 * day_us,
    base_ts + 48 * day_us,
    base_ts + 50 * day_us,
  ]);
  let update_open = Series::Float64(vec![
    999.0, 100.0, 999.0, 102.0, 999.0, 111.0, 121.0, 999.0, 124.0, 125.0,
  ]);

  let req = InsertRequest {
    key: RequestKey::new("kline1d", "SH600000"),
    data: InsertData::Columns(vec![update_ts, update_open]),
    truncate: None,
  };
  let mut req = req.to_table(&schema)?;
  let (req, rx) = MsdRequest::insert(req.remove(0));
  db.request(req).await?;
  let _res = rx.await??;

  let table = do_query(&db, "kline1d", "SH600000").await?;
  assert_eq!(table.row_count(), 26);

  let opens = table.column("open").unwrap().data.get_float64().unwrap();
  assert_eq!(opens[0], 100.0);
  assert_eq!(opens[1], 11.0);
  assert_eq!(opens[2], 102.0);
  assert_eq!(opens[11], 111.0);
  assert_eq!(opens[21], 121.0);
  assert_eq!(opens[24], 124.0);
  assert_eq!(opens[25], 125.0);

  Ok(())
}

#[tokio::test]
async fn test_query_multi_ts_columns() -> Result<()> {
  let path = TempDirBuilder::new().prefix("msd_test_").tempdir()?;
  let schema = table!(
    {name: "ts", kind: datetime},
    {name: "expire_ts", kind: datetime},
    {name: "open", kind: f64},
  )
  .replace_metadata([("chunkSize", v!(2u32))]);

  let db = init_db(path, true, "opt_quote", schema.clone()).await?;

  let ts_col = Series::DateTime(vec![
    parse_datetime("2023-01-10")?,
    parse_datetime("2023-01-11")?,
    parse_datetime("2023-02-10")?,
    parse_datetime("2023-02-11")?,
  ]);
  let expire_col = Series::DateTime(vec![
    parse_datetime("2023-06-15")?,
    parse_datetime("2023-12-15")?,
    parse_datetime("2023-12-20")?,
    parse_datetime("2023-09-20")?,
  ]);
  let open_col = Series::Float64(vec![1.0, 2.0, 3.0, 4.0]);

  let req = InsertRequest {
    key: RequestKey::new("opt_quote", "SH600000"),
    data: InsertData::Columns(vec![ts_col, expire_col, open_col]),
    truncate: None,
  };
  let mut req = req.to_table(&schema)?;
  let (req, rx) = MsdRequest::insert(req.remove(0));
  db.request(req).await?;
  let _ = rx.await??;

  let sql = "SELECT open FROM opt_quote WHERE obj = 'SH600000' AND year(ts) = 2023 AND month(expire_ts) = 12 AND expire_ts >= '2023-12-15'";
  let mut sql_reqs = msd_request::sql_to_request(sql)?;
  let query_req = match sql_reqs.remove(0) {
    msd_request::SqlRequest::Query(q) => q,
    _ => panic!("Expected QueryRequest"),
  };

  let (req, rx) = MsdRequest::query(query_req);
  db.request(req).await?;
  let res = rx.await??;
  assert_eq!(res.column_count(), 2);
  assert_eq!(res.row_count(), 2);
  let opens = res.column("open").unwrap().data.get_float64().unwrap();
  assert_eq!(opens, &[2.0, 3.0]);

  Ok(())
}

#[tokio::test]
async fn test_v1_backward_compatibility() -> Result<()> {
  use msd_db::DbBinary;
  use msd_db::index::IndexItem;
  use msd_request::Key;
  use msd_store::MsdStore;
  use msd_table::{Field, is_chunk_v2};

  let path = TempDirBuilder::new().prefix("msd_v1_compat_").tempdir()?;
  let schema = table!(
    {name: "ts", kind: datetime},
    {name: "expire_ts", kind: datetime},
    {name: "v1", kind: f64},
    {name: "v2", kind: f64},
  )
  .replace_metadata([("chunkSize", v!(2u32))]);

  {
    let db = init_db(path.path(), false, "compat_t", schema.clone()).await?;
    db.shutdown().await;
  }

  // Write legacy V1 Table chunks directly into RocksDB
  let base_ts = parse_datetime("2024-01-01")?;
  let day_us = ONE_DAY * 1_000_000;
  {
    let store = RocksDbStore::new(path.path())?;
    let mut c0 = schema.to_empty();
    c0.push_row(vec![
      Variant::DateTime(base_ts),
      Variant::DateTime(base_ts + 10 * day_us),
      Variant::Float64(1.0),
      Variant::Float64(10.0),
    ])?;
    c0.push_row(vec![
      Variant::DateTime(base_ts + day_us),
      Variant::DateTime(base_ts + 20 * day_us),
      Variant::Float64(2.0),
      Variant::Float64(20.0),
    ])?;

    let mut c1 = schema.to_empty();
    c1.push_row(vec![
      Variant::DateTime(base_ts + 2 * day_us),
      Variant::DateTime(base_ts + 30 * day_us),
      Variant::Float64(3.0),
      Variant::Float64(30.0),
    ])?;

    let c0_bytes = DbBinary::to_bytes(&c0)?;
    let c1_bytes = DbBinary::to_bytes(&c1)?;
    assert!(!is_chunk_v2(&c0_bytes));
    assert!(!is_chunk_v2(&c1_bytes));

    let index = vec![
      IndexItem {
        start: base_ts,
        end: base_ts + day_us,
        count: 2,
      },
      IndexItem {
        start: base_ts + 2 * day_us,
        end: base_ts + 2 * day_us,
        count: 1,
      },
    ];
    store.put(Key::new_index("OBJ1"), DbBinary::to_bytes(&index)?, "compat_t", None)?;
    store.put(Key::new_data("OBJ1", 0), c0_bytes, "compat_t", None)?;
    store.put(Key::new_data("OBJ1", 1), c1_bytes, "compat_t", None)?;
  }

  // Reopen MsdDb and verify V1 reads (both normal and ts_filters) + V2 upgrade on write
  {
    let db = create_db(path.path()).await?;

    let sql = "SELECT v2 FROM compat_t WHERE obj = 'OBJ1'";
    let q = match msd_request::sql_to_request(sql)?.remove(0) {
      msd_request::SqlRequest::Query(q) => q,
      _ => unreachable!(),
    };
    let (req, rx) = MsdRequest::query(q);
    db.request(req).await?;
    let res = rx.await??;
    assert_eq!(res.row_count(), 3);
    assert_eq!(res.column("v2").unwrap().data.get_float64().unwrap(), &[10.0, 20.0, 30.0]);

    let sql_f = "SELECT v1 FROM compat_t WHERE obj = 'OBJ1' AND expire_ts >= '2024-01-21'";
    let q_f = match msd_request::sql_to_request(sql_f)?.remove(0) {
      msd_request::SqlRequest::Query(q) => q,
      _ => unreachable!(),
    };
    let (req, rx) = MsdRequest::query(q_f);
    db.request(req).await?;
    let res_f = rx.await??;
    assert_eq!(res_f.row_count(), 2);
    assert_eq!(res_f.column("v1").unwrap().data.get_float64().unwrap(), &[2.0, 3.0]);

    // Insert a new row -> materializes V1 last chunk and writes V2 on shutdown
    let ins = InsertRequest {
      key: RequestKey::new("compat_t", "OBJ1"),
      data: InsertData::Columns(vec![
        Series::DateTime(vec![base_ts + 3 * day_us]),
        Series::DateTime(vec![base_ts + 40 * day_us]),
        Series::Float64(vec![4.0]),
        Series::Float64(vec![40.0]),
      ]),
      truncate: None,
    };
    let mut reqs = ins.to_table(&schema)?;
    let (req, rx) = MsdRequest::insert(reqs.remove(0));
    db.request(req).await?;
    let _ = rx.await??;
    db.shutdown().await;
  }

  // Reopen again and verify chunk 1 is now Chunk V2 and all 4 rows are intact
  {
    let db = create_db(path.path()).await?;
    let raw_c1 = db.store().get(Key::new_data("OBJ1", 1), "compat_t")?.unwrap();
    assert!(is_chunk_v2(&raw_c1));

    let tbl = do_query(&db, "compat_t", "OBJ1").await?;
    assert_eq!(tbl.row_count(), 4);
    assert_eq!(
      tbl.column("v1").unwrap().data.get_float64().unwrap(),
      &[1.0, 2.0, 3.0, 4.0]
    );
    let _ = Field::new("x", msd_table::DataType::Null, 0);
  }

  Ok(())
}

#[tokio::test]
async fn test_wide_table_grouped_lifecycle() -> Result<()> {
  use msd_store::MsdStore;
  use msd_table::{DataType, Field};

  // Test both pk_col = 0 and non-zero pk_col = 2
  for pk_pos in [0usize, 2usize] {
    let path = TempDirBuilder::new().prefix("msd_wide_grp_").tempdir()?;
    let col_count = 1024usize;
    let mut fields = Vec::with_capacity(col_count);
    let mut data_idx = 0usize;
    for i in 0..col_count {
      if i == pk_pos {
        let mut f = Field::new("ts", DataType::DateTime, 0);
        f.add_metadata("primary_key".to_string(), v!(true));
        fields.push(f);
      } else if i == pk_pos + 1 {
        fields.push(Field::new("expire_ts", DataType::DateTime, 0));
      } else {
        fields.push(Field::new(format!("f{:04}", data_idx), DataType::Float64, 0));
        data_idx += 1;
      }
    }
    let schema = Table::from_columns(fields)
      .replace_metadata([("chunkSize", v!(20u32)), ("groupSize", v!(64u32))]);

    let base_ts = parse_datetime("2024-01-01")?;
    let day_us = ONE_DAY * 1_000_000;
    let rows = 55usize;

    {
      let db = init_db(path.path(), false, "wide_t", schema.clone()).await?;

      for obj in ["OBJ_A", "OBJ_B"] {
        let mut cols = Vec::with_capacity(col_count);
        let mut d_idx = 0usize;
        for i in 0..col_count {
          if i == pk_pos {
            cols.push(Series::DateTime(
              (0..rows).map(|r| base_ts + (r as i64) * 2 * day_us).collect(),
            ));
          } else if i == pk_pos + 1 {
            cols.push(Series::DateTime(
              (0..rows)
                .map(|r| base_ts + (r as i64 + 100) * day_us)
                .collect(),
            ));
          } else {
            let cur = d_idx;
            cols.push(Series::Float64(
              (0..rows).map(|r| (cur * 1000 + r) as f64).collect(),
            ));
            d_idx += 1;
          }
        }
        let req = InsertRequest {
          key: RequestKey::new("wide_t", obj),
          data: InsertData::Columns(cols),
          truncate: None,
        };
        let mut reqs = req.to_table(&schema)?;
        let (mreq, rx) = MsdRequest::insert(reqs.remove(0));
        db.request(mreq).await?;
        let _ = rx.await??;
      }
      db.shutdown().await;
    }

    // Reopen from disk to test lazy grouped cold & warm reads + historical partial update
    {
      let db = create_db(path.path()).await?;

      // 1. Projected query across multiple groups, limit -8 (crosses chunk 2 -> chunk 1)
      let sql = "SELECT f0000, f0070, f0500, f1000 FROM wide_t WHERE obj = 'OBJ_A' LIMIT -8";
      let q = match msd_request::sql_to_request(sql)?.remove(0) {
        msd_request::SqlRequest::Query(q) => q,
        _ => unreachable!(),
      };
      let (mreq, rx) = MsdRequest::query(q.clone());
      db.request(mreq).await?;
      let res = rx.await??;
      assert_eq!(res.column_count(), 5);
      assert_eq!(res.row_count(), 8);
      let f1000 = res.column("f1000").unwrap().data.get_float64().unwrap();
      let expected_tail: Vec<f64> = (47..55).map(|r| (1000 * 1000 + r) as f64).collect();
      assert_eq!(f1000, expected_tail.as_slice());

      // Warm query hit
      let (mreq2, rx2) = MsdRequest::query(q);
      db.request(mreq2).await?;
      let res2 = rx2.await??;
      assert_eq!(res2.column("f1000").unwrap().data.get_float64().unwrap(), expected_tail.as_slice());

      // 2. Query with ts_filters + date_range + ascending=false + limit>0
      let sql_f = "SELECT f0000, f0900 FROM wide_t WHERE obj = 'OBJ_A' AND ts >= '2024-01-11' AND expire_ts >= '2024-05-01' ORDER BY ts DESC LIMIT 5";
      let q_f = match msd_request::sql_to_request(sql_f)?.remove(0) {
        msd_request::SqlRequest::Query(q) => q,
        _ => unreachable!(),
      };
      let (mreq, rx) = MsdRequest::query(q_f);
      db.request(mreq).await?;
      let res_f = rx.await??;
      assert_eq!(res_f.row_count(), 5);
      let f0900 = res_f.column("f0900").unwrap().data.get_float64().unwrap();
      assert_eq!(
        f0900,
        &[
          (900 * 1000 + 54) as f64,
          (900 * 1000 + 53) as f64,
          (900 * 1000 + 52) as f64,
          (900 * 1000 + 51) as f64,
          (900 * 1000 + 50) as f64,
        ]
      );

      // 3. Historical chunk partial overwrite (row 5 in chunk 0) + non-existent pk skipped
      let mut upd_cols = Vec::with_capacity(col_count);
      for i in 0..col_count {
        if i == pk_pos {
          upd_cols.push(Series::DateTime(vec![
            base_ts + 5 * 2 * day_us,
            base_ts + 5 * 2 * day_us + day_us, // gap -> non-existent
          ]));
        } else if i == pk_pos + 1 {
          upd_cols.push(Series::DateTime(vec![0, 0]));
        } else {
          // Only modify f0900 (set others to NaN which is_empty() skips)
          let val = if (i < pk_pos && i == 900) || (i > pk_pos + 1 && i - 2 == 900) {
            -777.0
          } else {
            f64::NAN
          };
          upd_cols.push(Series::Float64(vec![val, 999.0]));
        }
      }
      let upd_req = InsertRequest {
        key: RequestKey::new("wide_t", "OBJ_A"),
        data: InsertData::Columns(upd_cols),
        truncate: None,
      };
      let mut reqs = upd_req.to_table(&schema)?;
      let (mreq, rx) = MsdRequest::insert(reqs.remove(0));
      db.request(mreq).await?;
      let _ = rx.await??;

      let sql_chk = "SELECT f0000, f0900 FROM wide_t WHERE obj = 'OBJ_A' LIMIT 10";
      let q_chk = match msd_request::sql_to_request(sql_chk)?.remove(0) {
        msd_request::SqlRequest::Query(q) => q,
        _ => unreachable!(),
      };
      let (mreq, rx) = MsdRequest::query(q_chk);
      db.request(mreq).await?;
      let res_chk = rx.await??;
      assert_eq!(res_chk.column("f0900").unwrap().data.get_float64().unwrap()[5], -777.0);
      assert_eq!(res_chk.column("f0000").unwrap().data.get_float64().unwrap()[5], 5.0);

      // 4. Cold delete OBJ_B (never queried/loaded in this db instance) & hot delete OBJ_A
      do_delete(&db, "wide_t", "OBJ_B").await?;
      do_delete(&db, "wide_t", "OBJ_A").await?;
      // Ensure worker processed deletes via query
      let q_after = do_query(&db, "wide_t", "OBJ_A").await?;
      assert_eq!(q_after.row_count(), 0);

      let mut remaining_keys = 0usize;
      db.store().prefix_with(b"", None, "wide_t", false, |_k, _v| {
        remaining_keys += 1;
        true
      })?;
      assert_eq!(remaining_keys, 0, "all grouped keys and index keys must be deleted");

      db.shutdown().await;
    }
  }

  Ok(())
}

#[tokio::test]
async fn test_group_size_case_insensitive_and_auto() -> Result<()> {
  use msd_table::{DataType, Field};

  let path = TempDirBuilder::new().prefix("msd_auto_grp_").tempdir()?;
  let db = create_db(path.path()).await?;

  // 1. SQL case-insensitive groupSize
  for (tbl_name, opt) in [
    ("t_gs1", "groupsize = 16"),
    ("t_gs2", "GROUPSIZE = 32"),
  ] {
    let sql = format!(
      "CREATE TABLE {} (ts DATETIME, a DOUBLE) WITH (chunkSize = 10, {});",
      tbl_name, opt
    );
    let mut reqs = msd_request::sql_to_request(&sql)?;
    if let msd_request::SqlRequest::CreateTable(name, table) = reqs.remove(0) {
      db.request(MsdRequest::create_table(name, table)).await?;
    }
    let s = db.get_schema_arc(tbl_name)?;
    let expected = if tbl_name == "t_gs1" { 16 } else { 32 };
    assert_eq!(s.group_size, expected);
    assert_eq!(s.table.get_table_meta("groupSize"), Some(&v!(expected as u32)));
  }

  // 2. Auto groupSize for > 128 columns when omitted
  let fields_150: Vec<Field> = (0..150)
    .map(|i| {
      if i == 0 {
        Field::new("ts", DataType::DateTime, 0)
      } else {
        Field::new(format!("c{}", i), DataType::Float64, 0)
      }
    })
    .collect();
  let t_auto = Table::from_columns(fields_150.clone());
  db.request(MsdRequest::create_table("t_auto", t_auto)).await?;
  let s_auto = db.get_schema_arc("t_auto")?;
  assert_eq!(s_auto.group_size, 64);
  assert!(s_auto.is_grouped());
  assert_eq!(s_auto.table.get_table_meta("groupSize"), Some(&v!(64u32)));

  // 3. Explicit groupSize = 0 disables auto grouping even for > 128 columns
  let t_disabled = Table::from_columns(fields_150).replace_metadata([("groupSize", v!(0u32))]);
  db.request(MsdRequest::create_table("t_disabled", t_disabled)).await?;
  let s_disabled = db.get_schema_arc("t_disabled")?;
  assert_eq!(s_disabled.group_size, 0);
  assert!(!s_disabled.is_grouped());

  // 4. KV table rejects non-zero groupSize
  let kv_t = table!({name: "k", kind: string}, {name: "v", kind: string})
    .with_metadata([("groupSize".to_string(), v!(16u32))].into_iter().collect());
  let mut kv_t = kv_t;
  kv_t.set_is_kv(true);
  assert!(db.request(MsdRequest::create_table("kv_bad", kv_t)).await.is_err());

  db.shutdown().await;
  Ok(())
}

#[tokio::test]
async fn test_flush_idempotency() -> Result<()> {
  use msd_db::request::Broadcast;
  use msd_request::Key;
  use msd_store::MsdStore;

  let path = TempDirBuilder::new().prefix("msd_flush_idem_").tempdir()?;
  let schema = create_table();
  let db = init_db(path.path(), false, "kline1d", schema.clone()).await?;

  insert_data(&db, "kline1d", "SH600000", 5, "2024-01-01", ONE_DAY).await?;

  // First flush writes data to store and clears dirty
  db.request(MsdRequest::Broadcast(Broadcast::Flush)).await?;
  // Wait for worker to process Flush by issuing a query
  let _ = do_query(&db, "kline1d", "SH600000").await?;

  let data_key = Key::new_data("SH600000", 0);
  let orig = db.store().get(&data_key, "kline1d")?.expect("chunk must exist after flush");
  assert!(!orig.is_empty());

  // Replace stored bytes with a marker; a second Flush must NOT overwrite it because dirty == false
  let marker = b"SENTINEL_NO_REWRITE".to_vec();
  db.store().put(&data_key, marker.clone(), "kline1d", None)?;

  db.request(MsdRequest::Broadcast(Broadcast::Flush)).await?;
  let _ = do_query(&db, "kline1d", "SH600000").await?;

  let after = db.store().get(&data_key, "kline1d")?.unwrap();
  assert_eq!(after, marker, "second flush must not rewrite unchanged cache");

  // Restore original bytes so shutdown (clean) succeeds
  db.store().put(&data_key, orig, "kline1d", None)?;
  db.shutdown().await;
  Ok(())
}

#[tokio::test]
async fn test_bounded_cache_eviction_and_reload() -> Result<()> {
  use msd_db::request::Broadcast;
  use msd_table::{DataType, Field};

  let path = TempDirBuilder::new().prefix("msd_bounded_cache_").tempdir()?;
  let col_count = 256usize;
  let mut fields = Vec::with_capacity(col_count);
  fields.push(Field::new("ts", DataType::DateTime, 0));
  for c in 1..col_count {
    fields.push(Field::new(format!("f{:03}", c), DataType::Float64, 0));
  }
  let schema = Table::from_columns(fields)
    .replace_metadata([("chunkSize", v!(10u32)), ("groupSize", v!(32u32))]);

  let s = RocksDbStore::new(path.path())?;
  let db = MsdDb::new(
    s,
    MsdDbOptions {
      worker_count: 1,
      refresh_interval: 0,
      max_cache_bytes: 256 * 1024, // 256 KB strict budget
    },
  )
  .await?;
  db.request(MsdRequest::create_table("bounded_t", schema.clone()))
    .await?;

  let base_ts = parse_datetime("2024-01-01")?;
  let day_us = ONE_DAY * 1_000_000;
  let obj_count = 30usize;
  let rows = 25usize; // 3 chunks per object (10, 10, 5)

  // Write 30 objects x 25 rows x 256 cols (> 1.5 MB raw, well over 256 KB budget -> triggers Tier 4 dirty flush+demote)
  for o in 0..obj_count {
    let mut cols = Vec::with_capacity(col_count);
    cols.push(Series::DateTime(
      (0..rows).map(|r| base_ts + (r as i64) * day_us).collect(),
    ));
    for c in 1..col_count {
      cols.push(Series::Float64(
        (0..rows).map(|r| (o * 1000 + c * 10 + r) as f64).collect(),
      ));
    }
    let req = InsertRequest {
      key: RequestKey::new("bounded_t", format!("OBJ{:03}", o)),
      data: InsertData::Columns(cols),
      truncate: None,
    };
    let mut reqs = req.to_table(&schema)?;
    let (mreq, rx) = MsdRequest::insert(reqs.remove(0));
    db.request(mreq).await?;
    let _ = rx.await??;
  }

  db.request(MsdRequest::Broadcast(Broadcast::Flush)).await?;

  // Query LIMIT -8 (crosses chunk 2 -> chunk 1, populates lazy_prev and triggers Tier 1/2/3 eviction)
  let sql = "SELECT f001, f040, f150, f255 FROM bounded_t LIMIT -8";
  let q_template = match msd_request::sql_to_request(sql)?.remove(0) {
    msd_request::SqlRequest::Query(q) => q,
    _ => unreachable!(),
  };

  for pass in 0..2 {
    for o in 0..obj_count {
      let mut q = q_template.clone();
      q.key.obj = format!("OBJ{:03}", o).into();
      let (mreq, rx) = MsdRequest::query(q);
      db.request(mreq).await?;
      let res = rx.await??;
      assert_eq!(res.row_count(), 8, "pass {} obj {}", pass, o);
      assert_eq!(res.column_count(), 5);
      let expected_f255: Vec<f64> = (17..25).map(|r| (o * 1000 + 255 * 10 + r) as f64).collect();
      assert_eq!(
        res.column("f255").unwrap().data.get_float64().unwrap(),
        expected_f255.as_slice(),
        "pass {} obj {}",
        pass,
        o
      );
      let expected_f040: Vec<f64> = (17..25).map(|r| (o * 1000 + 40 * 10 + r) as f64).collect();
      assert_eq!(
        res.column("f040").unwrap().data.get_float64().unwrap(),
        expected_f040.as_slice()
      );
    }
  }

  db.shutdown().await;
  Ok(())
}

#[ignore]
#[tokio::test]
async fn bench_wide_table() -> Result<()> {
  use msd_table::{DataType, Field};
  use std::time::Instant;

  let db_root = std::env::var("MSD_DB_PATH").unwrap_or_else(|_| {
    let env_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../.env");
    std::fs::read_to_string(env_path)
      .ok()
      .and_then(|s| {
        s.lines()
          .find_map(|l| l.trim().strip_prefix("MSD_DB_PATH=").map(|v| v.to_string()))
      })
      .unwrap_or_else(|| "/tmp/msd_store_test_db/".to_string())
  });
  let db_path = Path::new(&db_root);
  if db_path.exists() {
    std::fs::remove_dir_all(db_path)?;
  }
  std::fs::create_dir_all(db_path)?;

  fn dir_size_bytes(p: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = std::fs::read_dir(p) {
      for entry in entries.flatten() {
        let ep = entry.path();
        if ep.is_dir() {
          total += dir_size_bytes(&ep);
        } else if let Ok(meta) = entry.metadata() {
          total += meta.len();
        }
      }
    }
    total
  }

  let col_count = 1200usize;
  let obj_count = 300usize;
  let row_count = 100usize;
  let chunk_size = 50u32;

  let mut fields = Vec::with_capacity(col_count);
  fields.push(Field::new("ts", DataType::DateTime, 0));
  for c in 1..col_count {
    fields.push(Field::new(format!("f{:04}", c), DataType::Float64, 0));
  }
  let base_schema = Table::from_columns(fields);
  let base_ts = parse_datetime("2024-01-01")?;
  let day_us = ONE_DAY * 1_000_000;

  let ts_series = Series::DateTime((0..row_count).map(|r| base_ts + (r as i64) * day_us).collect());

  for (mode_name, group_size) in [("ungrouped_v2", 0u32), ("grouped_64_v2", 64u32)] {
    let mode_path = db_path.join(mode_name);
    let schema = base_schema
      .clone()
      .replace_metadata([("chunkSize", v!(chunk_size)), ("groupSize", v!(group_size))]);

    let t_write = Instant::now();
    {
      let s = RocksDbStore::new(&mode_path)?;
      let db = MsdDb::new(
        s,
        MsdDbOptions {
          worker_count: 8,
          refresh_interval: 0,
          ..Default::default()
        },
      )
      .await?;
      db.request(MsdRequest::create_table("wide_bench", schema.clone()))
        .await?;

      for o in 0..obj_count {
        let mut cols = Vec::with_capacity(col_count);
        cols.push(ts_series.clone());
        for c in 1..col_count {
          cols.push(Series::Float64(
            (0..row_count)
              .map(|r| (o * 10000 + c * 100 + r) as f64)
              .collect(),
          ));
        }
        let req = InsertRequest {
          key: RequestKey::new("wide_bench", format!("OBJ{:04}", o)),
          data: InsertData::Columns(cols),
          truncate: None,
        };
        let mut reqs = req.to_table(&schema)?;
        let (mreq, rx) = MsdRequest::insert(reqs.remove(0));
        db.request(mreq).await?;
        let _ = rx.await??;
      }
      db.shutdown().await;
    }
    let write_elapsed = t_write.elapsed();
    let disk_bytes = dir_size_bytes(&mode_path);
    assert!(
      dir_size_bytes(db_path) < 10 * 1024 * 1024 * 1024,
      "benchmark exceeded 10GB limit"
    );

    // Cold & Warm BatchQueryFrame for 6 columns, limit -8
    let objects: Vec<smol_str::SmolStr> =
      (0..obj_count).map(|o| format!("OBJ{:04}", o).into()).collect();
    let sql = "SELECT f0001, f0120, f0450, f0800, f1199 FROM wide_bench LIMIT -8";
    let q_req = match msd_request::sql_to_request(sql)?.remove(0) {
      msd_request::SqlRequest::Query(q) => q,
      _ => unreachable!(),
    };

    let s = RocksDbStore::new(&mode_path)?;
    let db = MsdDb::new(
      s,
      MsdDbOptions {
        worker_count: 8,
        refresh_interval: 0,
        ..Default::default()
      },
    )
    .await?;

    let t_cold = Instant::now();
    let rxs = db.query_batch_frames(&q_req, objects.clone())?;
    let mut cold_bytes = 0usize;
    for rx in rxs {
      cold_bytes += rx.await??.len();
    }
    let cold_elapsed = t_cold.elapsed();

    let t_warm = Instant::now();
    let rxs = db.query_batch_frames(&q_req, objects)?;
    let mut warm_bytes = 0usize;
    for rx in rxs {
      warm_bytes += rx.await??.len();
    }
    let warm_elapsed = t_warm.elapsed();

    println!(
      "[{}] write={:?}, disk={:.2} MB, cold={:?} ({} B), warm={:?} ({} B)",
      mode_name,
      write_elapsed,
      disk_bytes as f64 / (1024.0 * 1024.0),
      cold_elapsed,
      cold_bytes,
      warm_elapsed,
      warm_bytes
    );

    db.shutdown().await;
  }

  let total_bytes = dir_size_bytes(db_path);
  println!(
    "Total benchmark disk usage under {}: {:.2} MB",
    db_path.display(),
    total_bytes as f64 / (1024.0 * 1024.0)
  );
  assert!(total_bytes < 10 * 1024 * 1024 * 1024);
  Ok(())
}
