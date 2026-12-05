// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

use anyhow::Result;
use msd_table::{DataType, Variant, parse_datetime};
use smol_str::ToSmolStr;

#[test]
fn test_sql_parse_create_table() -> Result<()> {
  let sql = r#"
 CREATE TABLE kline1d (
   ts DATETIME,
   open FLOAT64 AGG_FIRST COMMENT 'open price',
   high DECIMAL64 AGG_MAX,
   low DECIMAL64 AGG_MIN,
   close DECIMAL64,
   volume DOUBLE AGG_DIFF_FIRST,
   amount DOUBLE AGG_DIFF_PREV
 ) 
 COMMENT 'daily kline'
 WITH (
   chunkSize = 10,
   round = '1d',
   chan = "stock_kline_1m:ts,changed_if(open, close),changed_if(high, close),changed_if(low, close),close,volume,amount
   stock_kline_1d:ts,open,changed_if(high, close),changed_if(low, close),close,volume,amount"
 ) 
 ; 
  "#;

  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 1);

  match &req[0] {
    super::SqlRequest::CreateTable(table_name, table) => {
      assert_eq!(table_name, "kline1d");
      assert_eq!(table.column_count(), 7);
      assert_eq!(table.column("ts").unwrap().kind, DataType::DateTime);
      assert_eq!(table.column("open").unwrap().kind, DataType::Float64);
      assert_eq!(table.column("high").unwrap().kind, DataType::Decimal64);
      assert_eq!(table.column("low").unwrap().kind, DataType::Decimal64);
      assert_eq!(table.column("close").unwrap().kind, DataType::Decimal64);

      let chunk_size = table.get_table_meta("chunkSize").cloned();
      assert_eq!(chunk_size, Some(Variant::UInt32(10)));

      let round = table.get_table_meta("round").cloned();
      assert_eq!(round, Some(Variant::String("1d".into())));

      let agg_open = table.get_field_meta("open", "agg").cloned();
      assert_eq!(agg_open, Some(Variant::String("first".into())));

      let agg_high = table.get_field_meta("high", "agg").cloned();
      assert_eq!(agg_high, Some(Variant::String("max".into())));

      let agg_low = table.get_field_meta("low", "agg").cloned();
      assert_eq!(agg_low, Some(Variant::String("min".into())));

      let agg_volume = table.get_field_meta("volume", "agg").cloned();
      assert_eq!(agg_volume, Some(Variant::String("diff_first".into())));

      let agg_amount = table.get_field_meta("amount", "agg").cloned();
      assert_eq!(agg_amount, Some(Variant::String("diff_prev".into())));

      let chan_meta = table.get_table_meta("chan").cloned();
      assert_eq!(
        chan_meta,
        Some(Variant::String(
          "stock_kline_1m:ts,changed_if(open, close),changed_if(high, close),changed_if(low, close),close,volume,amount\n   stock_kline_1d:ts,open,changed_if(high, close),changed_if(low, close),close,volume,amount"
            .into()
        ))
      );
    }
    _ => panic!("Expected CreateTable request"),
  }

  Ok(())
}

#[test]
fn test_sql_parse_insert() -> Result<()> {
  let sql = r#"
 INSERT INTO kline1d VALUES
   ('SH600000', '2023-01-01', 100.0, 110.0, 90.0, 105.0),
   ('SH600000', '2023-01-02', 105.0, 115.0, 95.0, 110.0),
   ('SH600001', '2023-01-01', 100.0, 110.0, 90.0, 105.0),
   ('SH600001', '2023-01-02', 105.0, 115.0, 95.0, 110.0);
  "#;

  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 2);

  match &req[0] {
    super::SqlRequest::Insert(insert_req) => {
      assert_eq!(insert_req.table, "kline1d");
      assert_eq!(insert_req.obj, "SH600000");
      match &insert_req.data {
        crate::sql::InsertData::Rows(table) => {
          assert_eq!(table.row_count(), 2);
          assert_eq!(table.rows[0].len(), 5);
          assert_eq!(table.rows[1].len(), 5);
        }
        _ => panic!("Expected Rows data"),
      }
    }
    _ => panic!("Expected Insert request"),
  }
  match &req[1] {
    super::SqlRequest::Insert(insert_req) => {
      assert_eq!(insert_req.table, "kline1d");
      assert_eq!(insert_req.obj, "SH600001");
      match &insert_req.data {
        crate::sql::InsertData::Rows(table) => {
          assert_eq!(table.row_count(), 2);
          assert_eq!(table.rows[0].len(), 5);
          assert_eq!(table.rows[1].len(), 5);
        }
        _ => panic!("Expected Rows data"),
      }
    }
    _ => panic!("Expected Insert request"),
  }
  Ok(())
}

#[test]
fn test_sql_parse_copy() -> Result<()> {
  let sql = r#"
COPY kline1d FROM STDIN WITH (FORMAT CSV, HEADER TRUE)
'SH600000','2023-01-01',100.0,110.0,90.0,105.0
'SH600000','2023-01-02',105.0,115.0,95.0,110.0
'SH600001','2023-01-01',100.0,110.0,90.0,105.0
'SH600001','2023-01-02',105.0,115.0,95.0,110.0
;
  "#;

  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 2);

  match &req[0] {
    super::SqlRequest::Insert(insert_req) => {
      assert_eq!(insert_req.table, "kline1d");
      assert_eq!(insert_req.obj, "SH600000");
      match &insert_req.data {
        crate::sql::InsertData::Csv(rows) => {
          assert_eq!(
            rows,
            "'2023-01-01',100.0,110.0,90.0,105.0\n'2023-01-02',105.0,115.0,95.0,110.0"
          );
        }
        _ => panic!("Expected Rows data"),
      }
    }
    _ => panic!("Expected Copy request"),
  }

  match &req[1] {
    super::SqlRequest::Insert(insert_req) => {
      assert_eq!(insert_req.table, "kline1d");
      assert_eq!(insert_req.obj, "SH600001");
      match &insert_req.data {
        crate::sql::InsertData::Csv(rows) => {
          assert_eq!(
            rows,
            "'2023-01-01',100.0,110.0,90.0,105.0\n'2023-01-02',105.0,115.0,95.0,110.0"
          );
        }
        _ => panic!("Expected Rows data"),
      }
    }
    _ => panic!("Expected Copy request"),
  }

  Ok(())
}

#[test]
fn test_sql_parse_query() -> Result<()> {
  let sql = r#"
 SELECT ts, open, high, low, close
 FROM kline1d
 WHERE obj="SH6000000" AND ts >= "2023-01-01" AND ts < '2023-02-01'
 ORDER BY ts DESC
 LIMIT 10;
  "#;

  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 1);
  match &req[0] {
    super::SqlRequest::Query(query_req) => {
      assert_eq!(query_req.key.table, "kline1d");
      assert_eq!(query_req.key.obj, "SH6000000");
      assert_eq!(
        query_req.fields,
        Some(vec![
          "ts".into(),
          "open".into(),
          "high".into(),
          "low".into(),
          "close".into()
        ])
      );
      assert_eq!(query_req.ascending, Some(false));
      assert_eq!(query_req.limit, Some(10));
      assert_eq!(
        query_req.date_range.start,
        Some((parse_datetime("2023-01-01").unwrap(), true))
      );
      assert_eq!(
        query_req.date_range.end,
        Some((parse_datetime("2023-02-01").unwrap(), false))
      );
    }
    _ => panic!("Expected Query request"),
  }

  let sql_eq = "SELECT * FROM kline1d WHERE obj = 'SH600000' AND ts = '2023-01-15';";
  let req_eq = super::sql_to_request(sql_eq)?;
  assert_eq!(req_eq.len(), 1);
  match &req_eq[0] {
    super::SqlRequest::Query(query_req) => {
      let ts = parse_datetime("2023-01-15").unwrap();
      assert_eq!(query_req.date_range.start, Some((ts, true)));
      assert_eq!(query_req.date_range.end, Some((ts, true)));
    }
    _ => panic!("Expected Query request"),
  }

  Ok(())
}

#[test]
fn test_sql_parse_query_in() -> Result<()> {
  let sql = r#"
 SELECT ts, open, high, low, close
 FROM kline1d
 WHERE obj IN ('SH600000', 'SH600001')
 ORDER BY ts DESC
 LIMIT 10;
  "#;

  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 1);

  match &req[0] {
    super::SqlRequest::Query(query_req) => {
      assert_eq!(query_req.key.table, "kline1d");
      assert_eq!(query_req.key.obj, "");
      assert_eq!(
        query_req.fields,
        Some(vec![
          "ts".into(),
          "open".into(),
          "high".into(),
          "low".into(),
          "close".into()
        ])
      );
      assert_eq!(query_req.ascending, Some(false));
      assert_eq!(query_req.limit, Some(10));
      assert_eq!(query_req.date_range.start, None);
      assert_eq!(query_req.date_range.end, None);
      assert_eq!(
        query_req.objects,
        Some(vec!["SH600000".into(), "SH600001".into()])
      );
    }
    _ => panic!("Expected Query request"),
  }

  Ok(())
}

#[test]
fn test_sql_parse_delete() -> Result<()> {
  let sql = "DELETE FROM kline1d";
  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 1);
  match &req[0] {
    super::SqlRequest::Delete(del) => {
      assert_eq!(del.key.table, "kline1d");
      assert_eq!(del.key.obj, "");
    }
    _ => panic!("Expected Delete request"),
  }

  let sql = "DELETE FROM kline1d WHERE obj='SH600000'";
  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 1);
  match &req[0] {
    super::SqlRequest::Delete(del) => {
      assert_eq!(del.key.table, "kline1d");
      assert_eq!(del.key.obj, "SH600000");
    }
    _ => panic!("Expected Delete request"),
  }

  let sql = "DELETE FROM kline1d WHERE obj='SH600000' AND ts >= '2023-01-01'";
  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 1);
  match &req[0] {
    super::SqlRequest::Delete(del) => {
      assert_eq!(del.key.table, "kline1d");
      assert_eq!(del.key.obj, "SH600000");
      assert_eq!(
        del.date_range.start,
        Some((parse_datetime("2023-01-01").unwrap(), true))
      );
    }
    _ => panic!("Expected Delete request"),
  }

  Ok(())
}

#[test]
fn test_sql_parse_comment() -> Result<()> {
  let sql = "COMMENT ON TABLE kline1d IS 'daily kline'";
  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 1);
  match &req[0] {
    super::SqlRequest::Comment(table, field, comment) => {
      assert_eq!(table, "kline1d");
      assert_eq!(field, "");
      assert_eq!(comment, "daily kline");
    }
    _ => panic!("Expected Comment request"),
  }

  let sql = "COMMENT ON COLUMN kline1d.open IS 'open price'";
  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 1);
  match &req[0] {
    super::SqlRequest::Comment(table, field, comment) => {
      assert_eq!(table, "kline1d");
      assert_eq!(field, "open");
      assert_eq!(comment, "open price");
    }
    _ => panic!("Expected Comment request"),
  }

  let sql = "COMMENT ON TABLE kline1d.open IS 'open price'";
  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 1);
  match &req[0] {
    super::SqlRequest::Comment(table, field, comment) => {
      assert_eq!(table, "kline1d");
      assert_eq!(field, "open");
      assert_eq!(comment, "open price");
    }
    _ => panic!("Expected Comment request"),
  }

  Ok(())
}

#[test]
fn test_sql_parse_query_ts_features() -> Result<()> {
  let sql = r#"
  SELECT ts, close
  FROM kline1d
  WHERE obj = 'SH600000' AND year(ts) = 2023 AND month(ts) = 12 AND ts.day = 15 AND hour(ts) = 9
  "#;
  let req = super::sql_to_request(sql)?;
  assert_eq!(req.len(), 1);
  match &req[0] {
    super::SqlRequest::Query(query_req) => {
      assert_eq!(query_req.key.table, "kline1d");
      assert_eq!(query_req.key.obj, "SH600000");
      assert_eq!(query_req.date_range.year, Some(2023));
      assert_eq!(query_req.date_range.month, Some(12));
      assert_eq!(query_req.date_range.day, Some(15));
      assert_eq!(query_req.date_range.hour, Some(9));

      let ts_match = parse_datetime("2023-12-15 09:30:00")?;
      let ts_wrong_month = parse_datetime("2023-11-15 09:30:00")?;
      let ts_wrong_day = parse_datetime("2023-12-16 09:30:00")?;
      assert!(query_req.in_range(ts_match));
      assert!(!query_req.in_range(ts_wrong_month));
      assert!(!query_req.in_range(ts_wrong_day));
    }
    _ => panic!("Expected Query request"),
  }

  let sql_extract = "SELECT * FROM kline1d WHERE EXTRACT(MONTH FROM ts) = 12 AND weekday(ts) = 5";
  let req = super::sql_to_request(sql_extract)?;
  match &req[0] {
    super::SqlRequest::Query(query_req) => {
      assert_eq!(query_req.date_range.month, Some(12));
      assert_eq!(query_req.date_range.weekday, Some(5));
      // 2023-12-15 is Friday (5)
      assert!(query_req.in_range(parse_datetime("2023-12-15 10:00:00")?));
      // 2023-12-16 is Saturday (6)
      assert!(!query_req.in_range(parse_datetime("2023-12-16 10:00:00")?));
    }
    _ => panic!("Expected Query request"),
  }

  let sql_multi_ts = r#"
  SELECT ts, expire_ts, close
  FROM kline1d
  WHERE obj = 'SH600000'
    AND ts >= '2023-01-01'
    AND month(ts) = 1
    AND expire_ts < '2024-01-01'
    AND month(expire_ts) = 12
    AND expire_ts.day = 31
    AND EXTRACT(YEAR FROM update_ts) = 2023
  "#;
  let req = super::sql_to_request(sql_multi_ts)?;
  match &req[0] {
    super::SqlRequest::Query(query_req) => {
      assert_eq!(
        query_req.date_range.start,
        Some((parse_datetime("2023-01-01")?, true))
      );
      assert_eq!(query_req.date_range.month, Some(1));
      assert_eq!(query_req.ts_filters.len(), 2);

      let (col1, range1) = &query_req.ts_filters[0];
      assert_eq!(col1, "expire_ts");
      assert_eq!(range1.end, Some((parse_datetime("2024-01-01")?, false)));
      assert_eq!(range1.month, Some(12));
      assert_eq!(range1.day, Some(31));
      assert!(range1.contains(parse_datetime("2023-12-31 15:00:00")?));
      assert!(!range1.contains(parse_datetime("2023-12-30 15:00:00")?));

      let (col2, range2) = &query_req.ts_filters[1];
      assert_eq!(col2, "update_ts");
      assert_eq!(range2.year, Some(2023));
      assert!(range2.contains(parse_datetime("2023-06-01 00:00:00")?));
      assert!(!range2.contains(parse_datetime("2024-06-01 00:00:00")?));
    }
    _ => panic!("Expected Query request"),
  }

  Ok(())
}

#[test]
fn test_split_sql_statements() {
  let sql = r#"
-- header comment; ignored
SELECT 'a;b', 'it''s;ok', 'esc\';still', 'slash\\';
/* block; comment
   /* nested; comment */
   still comment; */
INSERT INTO t VALUES ("col;1", `col;2`, [col;3], '你好;世界');;
SELECT '--not_comment;in_str'; -- trailing; comment
"#;

  let stmts = super::split_sql_statements(sql);
  assert_eq!(
    stmts,
    vec![
      "SELECT 'a;b', 'it''s;ok', 'esc\\';still', 'slash\\\\'",
      "INSERT INTO t VALUES (\"col;1\", `col;2`, [col;3], '你好;世界')",
      "SELECT '--not_comment;in_str'",
    ]
  );

  // Without trailing semicolon and with leading/trailing empty statements
  assert_eq!(
    super::split_sql_statements(";; SELECT 1; SELECT 'x;y'"),
    vec!["SELECT 1", "SELECT 'x;y'"]
  );
  assert!(super::split_sql_statements("   ; -- only comment;\n/* block; */ ").is_empty());
}

#[test]
fn test_sql_to_request_semicolon_in_string() -> Result<()> {
  let sql = r#"
    SELECT ts, close FROM kline1d WHERE obj = 'SH;600000';
    COMMENT ON TABLE kline1d IS 'first;second';
  "#;
  let reqs = super::sql_to_request(sql)?;
  assert_eq!(reqs.len(), 2);

  match &reqs[0] {
    super::SqlRequest::Query(q) => assert_eq!(q.key.obj, "SH;600000"),
    _ => panic!("Expected Query request"),
  }
  match &reqs[1] {
    super::SqlRequest::Comment(table, field, comment) => {
      assert_eq!(table, "kline1d");
      assert_eq!(field, "");
      assert_eq!(comment, "first;second");
    }
    _ => panic!("Expected Comment request"),
  }
  Ok(())
}

#[test]
fn test_sql_parse_group_size_case_insensitive() -> Result<()> {
  for opt in ["groupSize = 32", "groupsize = 32", "GROUPSIZE = 32"] {
    let sql = format!(
      "CREATE TABLE wide_t (ts DATETIME, f1 DOUBLE) WITH (chunkSize = 50, {});",
      opt
    );
    let req = super::sql_to_request(&sql)?;
    assert_eq!(req.len(), 1);
    match &req[0] {
      super::SqlRequest::CreateTable(name, table) => {
        assert_eq!(name, "wide_t");
        assert_eq!(table.get_table_meta("chunkSize"), Some(&Variant::UInt32(50)));
        assert_eq!(table.get_table_meta("groupSize"), Some(&Variant::UInt32(32)));
      }
      _ => panic!("Expected CreateTable request"),
    }
  }
  Ok(())
}
