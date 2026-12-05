// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

//! SQL parser for MSD requests.
//!

use crate::sql::msd_dialect::MsdSqlDialect;
use crate::{DeleteRequest, InsertRequest, QueryRequest, RequestError};

use msd_table::{DataType as TableDataType, Field, RowsTable, Table, Variant};
use smol_str::SmolStr;
use sqlparser::ast::{
  BinaryOperator, ColumnOption, CommentObject, CreateTableOptions, Expr, FromTable,
  FunctionArguments, Ident, InTarget, LimitClause, ObjectName, Query, Select, SelectItem,
  SetExpr, Statement, TableFactor, UnaryOperator, Value, ValueWithSpan,
};
use sqlparser::parser::{Parser, ParserError};

mod msd_dialect;

use crate::{AggStateId, InsertData, RequestKey};
use std::collections::{HashMap, HashSet};

#[derive(Debug)]
pub enum SqlRequest {
  Query(QueryRequest),
  CreateTable(String, Table),
  DropTable(String),
  Insert(InsertRequest),
  Delete(DeleteRequest),
  Schema(String),
  Comment(String, String, String),
  ListTables(Option<String>),
}

#[derive(Debug, PartialEq)]
pub enum SqlRequestType {
  Unknown,
  Query,
  CreateTable,
  DropTable,
  Insert,
  Delete,
  Schema,
  Comment,
  ListTables,
}

/// Determine the type of SQL request, based on the first command word.
/// Only supports single-statement SQL.
/// It's a quick check before full parsing to test if the SQL is supported.
pub fn sql_request_type(sql: &str) -> SqlRequestType {
  if let Some(first_line) = sql.split('\n').next() {
    let command = first_line.split_whitespace().next().unwrap_or("");
    if command.eq_ignore_ascii_case("COPY") {
      return SqlRequestType::Insert;
    } else if command.eq_ignore_ascii_case("INSERT") {
      return SqlRequestType::Insert;
    } else if command.eq_ignore_ascii_case("SELECT") {
      return SqlRequestType::Query;
    } else if command.eq_ignore_ascii_case("CREATE") {
      return SqlRequestType::CreateTable;
    } else if command.eq_ignore_ascii_case("DELETE") {
      return SqlRequestType::Delete;
    } else if command.eq_ignore_ascii_case("DESC") || command.eq_ignore_ascii_case("DESCRIBE") {
      return SqlRequestType::Schema;
    } else if command.eq_ignore_ascii_case("DROP") {
      return SqlRequestType::DropTable;
    } else if command.eq_ignore_ascii_case("COMMENT") {
      return SqlRequestType::Comment;
    } else if command.eq_ignore_ascii_case(".tables") || command.eq_ignore_ascii_case("\\dt") {
      return SqlRequestType::ListTables;
    }
  }
  return SqlRequestType::Unknown;
}

/// Split multi-statement SQL text on top-level semicolons, ignoring semicolons
/// inside string literals, quoted identifiers, and SQL comments.
pub fn split_sql_statements(sql: &str) -> Vec<&str> {
  #[derive(Clone, Copy, PartialEq, Eq)]
  enum State {
    Normal,
    SingleQuote,
    DoubleQuote,
    Backtick,
    Bracket,
  }

  let bytes = sql.as_bytes();
  let len = bytes.len();
  let mut statements = Vec::new();
  let mut state = State::Normal;
  let mut stmt_start = 0;
  let mut has_code = false;
  let mut i = 0;

  while i < len {
    match state {
      State::Normal => match bytes[i] {
        b';' => {
          if has_code {
            let stmt = sql[stmt_start..i].trim();
            if !stmt.is_empty() {
              statements.push(stmt);
            }
          }
          i += 1;
          stmt_start = i;
          has_code = false;
        }
        b'\'' => {
          has_code = true;
          state = State::SingleQuote;
          i += 1;
        }
        b'"' => {
          has_code = true;
          state = State::DoubleQuote;
          i += 1;
        }
        b'`' => {
          has_code = true;
          state = State::Backtick;
          i += 1;
        }
        b'[' => {
          has_code = true;
          state = State::Bracket;
          i += 1;
        }
        b'-' if bytes.get(i + 1) == Some(&b'-') => {
          i += 2;
          while i < len && bytes[i] != b'\n' {
            i += 1;
          }
          if i < len && bytes[i] == b'\n' {
            i += 1;
          }
          if !has_code {
            stmt_start = i;
          }
        }
        b'/' if bytes.get(i + 1) == Some(&b'*') => {
          i += 2;
          let mut depth = 1usize;
          while i < len && depth > 0 {
            if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
              depth += 1;
              i += 2;
            } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
              depth -= 1;
              i += 2;
            } else {
              i += 1;
            }
          }
          if !has_code {
            stmt_start = i;
          }
        }
        b if b.is_ascii_whitespace() => {
          i += 1;
          if !has_code {
            stmt_start = i;
          }
        }
        _ => {
          has_code = true;
          i += 1;
        }
      },
      State::SingleQuote => match bytes[i] {
        b'\\' => {
          i += if i + 1 < len { 2 } else { 1 };
        }
        b'\'' => {
          if bytes.get(i + 1) == Some(&b'\'') {
            i += 2;
          } else {
            state = State::Normal;
            i += 1;
          }
        }
        _ => i += 1,
      },
      State::DoubleQuote => match bytes[i] {
        b'\\' => {
          i += if i + 1 < len { 2 } else { 1 };
        }
        b'"' => {
          if bytes.get(i + 1) == Some(&b'"') {
            i += 2;
          } else {
            state = State::Normal;
            i += 1;
          }
        }
        _ => i += 1,
      },
      State::Backtick => {
        if bytes[i] == b'`' {
          if bytes.get(i + 1) == Some(&b'`') {
            i += 2;
          } else {
            state = State::Normal;
            i += 1;
          }
        } else {
          i += 1;
        }
      }
      State::Bracket => {
        if bytes[i] == b']' {
          state = State::Normal;
        }
        i += 1;
      }
    }
  }

  if has_code && stmt_start < len {
    let stmt = sql[stmt_start..].trim();
    if !stmt.is_empty() {
      statements.push(stmt);
    }
  }

  statements
}

/// Parse SQL string to a list of SqlRequest
pub fn sql_to_request(text: &str) -> Result<Vec<SqlRequest>, RequestError> {
  let mut requests = Vec::new();
  for sql in split_sql_statements(text) {
    if sql_request_type(sql) == SqlRequestType::Schema {
      requests.extend(parse_schema(sql)?);
      continue;
    }

    if sql_request_type(sql) == SqlRequestType::ListTables {
      requests.extend(parse_list_tables(sql)?);
      continue;
    }

    if let Some((first_line, rest)) = sql.split_once('\n') {
      let mut part = first_line.split_whitespace();
      if part.next().map(|s| s.eq_ignore_ascii_case("COPY")) == Some(true) {
        while let Some(token) = part.next() {
          // skip empty tokens
          if token.is_empty() {
            continue;
          }
          // next non-empty token is table name
          requests.extend(parse_copy(token, rest)?);
          break;
        }
        continue;
      }
    }

    let dialect = MsdSqlDialect {};
    let ast = Parser::parse_sql(&dialect, sql)?;

    for stmt in ast {
      requests.extend(parse_stmt(stmt)?);
    }
  }
  Ok(requests)
}

fn parse_stmt(stmt: Statement) -> Result<Vec<SqlRequest>, RequestError> {
  match stmt {
    Statement::Insert(_) => parse_insert(stmt),
    Statement::Query(_) => parse_query(stmt),
    Statement::CreateTable(_) => parse_create_table(stmt),
    Statement::Delete(_) => parse_delete(stmt),
    Statement::Drop { .. } => parse_drop(stmt),
    Statement::Comment { .. } => parse_comment(stmt),
    _ => Err(RequestError::UnsupportedSqlStatement),
  }
}

fn parse_comment(stmt: Statement) -> Result<Vec<SqlRequest>, RequestError> {
  match stmt {
    Statement::Comment {
      object_type,
      object_name,
      comment,
      if_exists: _,
    } => match object_type {
      CommentObject::Table => {
        let object_name = object_name.to_string();
        if let Some((table, column)) = object_name.rsplit_once('.') {
          return Ok(vec![SqlRequest::Comment(
            table.to_string(),
            column.to_string(),
            comment.unwrap_or_default(),
          )]);
        } else {
          Ok(vec![SqlRequest::Comment(
            object_name,
            String::default(),
            comment.unwrap_or_default(),
          )])
        }
      }
      CommentObject::Column => {
        if object_name.0.len() != 2 {
          return Err(RequestError::SqlParseError(ParserError::ParserError(
            "column name is missing for COMMENT command".to_string(),
          )));
        }
        let table = object_name.0[0].to_string();
        let column = object_name.0[1].to_string();
        Ok(vec![SqlRequest::Comment(
          table,
          column,
          comment.unwrap_or_default(),
        )])
      }
      _ => Err(RequestError::UnsupportedSqlStatement),
    },
    _ => Err(RequestError::UnsupportedSqlStatement),
  }
}

fn parse_schema(sql: &str) -> Result<Vec<SqlRequest>, RequestError> {
  match sql.split_once(char::is_whitespace) {
    Some((cmd, table)) => {
      if cmd.eq_ignore_ascii_case("DESC") || cmd.eq_ignore_ascii_case("DESCRIBE") {
        return Ok(vec![SqlRequest::Schema(table.to_string())]);
      } else {
        return Err(RequestError::UnsupportedSqlStatement);
      }
    }
    None => {
      return Err(RequestError::SqlParseError(ParserError::ParserError(
        "table name is missing for DESC command".to_string(),
      )));
    }
  }
}

fn parse_list_tables(sql: &str) -> Result<Vec<SqlRequest>, RequestError> {
  let pattern = sql
    .split_once(char::is_whitespace)
    .map(|(_, s)| s.trim().to_string());
  Ok(vec![SqlRequest::ListTables(pattern)])
}

fn parse_drop(stmt: Statement) -> Result<Vec<SqlRequest>, RequestError> {
  match stmt {
    Statement::Drop { names, .. } => {
      if names.len() == 1 {
        Ok(vec![SqlRequest::DropTable(names[0].to_string())])
      } else {
        Err(RequestError::SqlParseError(ParserError::ParserError(
          "table name is missing or multiple tables are not supported for DROP command".to_string(),
        )))
      }
    }
    _ => Err(RequestError::UnsupportedSqlStatement),
  }
}

/// Parse INSERT statement
/// values will be grouped by object name (obj), which is the fixed first column in the table
/// Example:
/// INSERT INTO kline1d VALUES
///   ('SH600000', '2023-01-01', 100.0, 110.0, 90.0, 105.0),
///   ('SH600000', '2023-01-02', 106.0, 112.0, 91.0, 108.0),
///   ('SZ000001', '2023-01-01', 50.0, 55.0, 45.0, 52.0);
/// will be parsed to two InsertRequest with obj 'SH600000' and 'SZ000001'
///
/// Columns definition is ignored in this function, assuming the order of values matches the table schema
///
/// COPY statement will be treated as a variant of INSERT statement, only CSV from STDIN is supported
/// the cvs data will be like the values in INSERT statement
fn parse_insert(stmt: Statement) -> Result<Vec<SqlRequest>, RequestError> {
  match stmt {
    Statement::Insert(insert) => {
      let table = insert.table.to_string();
      let columns = insert.columns;
      let source = insert.source.ok_or(RequestError::UnsupportedSqlStatement)?;
      let obj_idx = columns
        .iter()
        .position(|c| {
          c.0.iter().all(|x| {
            x.as_ident()
              .map(|ident| ident.value.eq_ignore_ascii_case("obj"))
              .unwrap_or(false)
          })
        })
        .unwrap_or(0);

      let mut rows: Vec<SqlRequest> = Vec::new();
      let mut current_obj = String::default();
      let mut current_rows = Vec::new();
      match *source.body {
        SetExpr::Values(values) => {
          for row in values.rows {
            let mut obj = String::new();
            let mut parsed_row = Vec::with_capacity(row.len());
            for (idx, expr) in row.iter().enumerate() {
              if idx == obj_idx {
                obj = expr_to_string(expr)?;
                continue;
              }
              parsed_row.push(expr_to_variant(
                expr,
                columns
                  .get(idx)
                  .and_then(|c| c.0.last())
                  .and_then(|x| x.as_ident()),
              )?);
            }
            if parsed_row.is_empty() {
              continue;
            }
            if obj != current_obj && !current_obj.is_empty() {
              let req = SqlRequest::Insert(InsertRequest {
                key: RequestKey::new(&table, &current_obj),
                data: InsertData::Rows(RowsTable::new(None, std::mem::take(&mut current_rows))),
                truncate: None,
              });
              rows.push(req);
            }
            current_obj = obj;
            current_rows.push(parsed_row);
          }
          if current_rows.len() > 0 {
            let req = SqlRequest::Insert(InsertRequest {
              key: RequestKey::new(&table, &current_obj),
              data: InsertData::Rows(RowsTable::new(None, std::mem::take(&mut current_rows))),
              truncate: None,
            });
            rows.push(req);
          }
          Ok(rows)
        }
        _ => return Err(RequestError::UnsupportedSqlStatement),
      }
    }
    _ => Err(RequestError::UnsupportedSqlStatement),
  }
}

fn parse_query(stmt: Statement) -> Result<Vec<SqlRequest>, RequestError> {
  match stmt {
    Statement::Query(query) => parse_query_inner(*query).map(|req| vec![req]),
    _ => Err(RequestError::UnsupportedSqlStatement),
  }
}

fn parse_delete(stmt: Statement) -> Result<Vec<SqlRequest>, RequestError> {
  match stmt {
    Statement::Delete(delete) => {
      // Try 'from' field if 'tables' is empty, or assume 'from' is the correct one for DELETE FROM
      let tables = match delete.from {
        FromTable::WithFromKeyword(tables) => tables,
        FromTable::WithoutKeyword(tables) => tables,
      };

      if tables.len() != 1 {
        return Err(RequestError::UnsupportedSqlStatement);
      }

      let table_name = match &tables[0].relation {
        TableFactor::Table { name, .. } => object_name_to_string(name),
        _ => return Err(RequestError::UnsupportedSqlStatement),
      };

      // Note: sqlparser Delete struct: pub tables: Vec<TableFactor>
      // DELETE [FROM] table_name [WHERE ...]

      let mut req = DeleteRequest {
        key: RequestKey::new(table_name.clone(), "".to_string()),
        date_range: Default::default(),
      };
      let mut objects = HashSet::new();
      let mut object = String::default();

      if let Some(selection) = delete.selection {
        parse_filter_common(
          selection,
          &mut object,
          &mut objects,
          &mut req.date_range,
          None,
        )?;
      }

      if !objects.is_empty() {
        if !object.is_empty() {
          objects.insert(object.into());
        }
        Ok(
          objects
            .into_iter()
            .map(|obj| {
              SqlRequest::Delete(DeleteRequest {
                key: RequestKey::new(&table_name, obj),
                date_range: req.date_range.clone(),
              })
            })
            .collect(),
        )
      } else {
        req.key.obj = object.into();
        Ok(vec![SqlRequest::Delete(req)])
      }
    }
    _ => Err(RequestError::UnsupportedSqlStatement),
  }
}

fn parse_query_inner(query: Query) -> Result<SqlRequest, RequestError> {
  let Query {
    body,
    order_by,
    limit_clause,
    ..
  } = query;

  let select = match *body {
    SetExpr::Select(select) => select,
    _ => return Err(RequestError::UnsupportedSqlStatement),
  };

  let Select {
    projection,
    from,
    selection,
    ..
  } = *select;

  let table_name = from
    .first()
    .and_then(|t| match &t.relation {
      TableFactor::Table { name, .. } => Some(object_name_to_string(name)),
      _ => None,
    })
    .ok_or(RequestError::UnsupportedSqlStatement)?;

  let mut req = QueryRequest::default();
  req.key.table = table_name.into();
  req.fields = parse_projection(&projection);
  let mut objects = HashSet::new();

  if let Some(expr) = selection {
    let mut obj = String::default();
    parse_filter_common(
      expr,
      &mut obj,
      &mut objects,
      &mut req.date_range,
      Some(&mut req.ts_filters),
    )?;
    req.key.obj = obj.into();
  }

  if let Some(order) = parse_order_by(order_by.as_ref()) {
    req.ascending = Some(order);
  }

  if let Some(limit) = limit_clause {
    if let LimitClause::LimitOffset { limit, offset, .. } = limit {
      if let Some(limit_expr) = limit {
        if let Some(limit_value) = expr_to_i32(&limit_expr)? {
          req.limit = Some(limit_value);
        }
      }

      if let Some(off) = offset {
        if let Some(off_val) = expr_to_i32(&off.value)? {
          req.limit = req.limit.map(|l| l + off_val).or(Some(off_val));
        }
      }
    }
  }
  if !objects.is_empty() {
    if !req.key.obj.is_empty() {
      objects.insert(req.key.obj.clone());
    }
    req.objects = Some(objects.into_iter().collect());
  }

  Ok(SqlRequest::Query(req))
}

fn parse_create_table(stmt: Statement) -> Result<Vec<SqlRequest>, RequestError> {
  match stmt {
    Statement::CreateTable(ct) => {
      let name = ct.name;
      let columns = ct.columns;
      let mut fields: Vec<Field> = Vec::with_capacity(columns.len());
      for col in columns {
        let dtype = sql_datatype_to_table(&col.data_type)?;
        let mut field = Field::new(col.name.value.clone(), dtype, 0);

        let mut metadata: HashMap<String, Variant> = HashMap::new();
        for opt in col.options {
          match opt.option {
            ColumnOption::DialectSpecific(tokens) => {
              if let Some(agg) = tokens
                .first()
                .and_then(|t| match t {
                  sqlparser::tokenizer::Token::Word(w) => Some(w.value.clone()),
                  _ => None,
                })
                .as_deref()
              {
                if let Some(agg_id) = agg_keyword_to_state(agg) {
                  metadata.insert("agg".into(), Variant::String(agg_id.to_string()));
                }
              }
            }
            ColumnOption::Comment(comment) => {
              metadata.insert("desc".into(), Variant::String(comment));
            }
            _ => {}
          }
        }

        if !metadata.is_empty() {
          field.metadata = Some(metadata);
        }

        fields.push(field);
      }

      let mut table = Table::from_columns(fields);
      let mut meta: HashMap<String, Variant> = HashMap::new();
      if let CreateTableOptions::With(options) = ct.table_options {
        for opt in options {
          let kv = opt.to_string();
          if let Some((k, v_raw)) = kv.split_once('=') {
            let key = k.trim();
            let v_clean = v_raw.trim().trim_matches('"').trim_matches('\'');
            if key.eq_ignore_ascii_case("engine") {
              if v_clean.eq_ignore_ascii_case("kv") {
                table.set_is_kv(true);
              }
              continue;
            }
            let (norm_key, value) = if key.eq_ignore_ascii_case("chunkSize") {
              let val = match v_clean.parse::<u32>() {
                Ok(n) => Variant::UInt32(n),
                Err(_) => Variant::String(v_clean.to_string()),
              };
              ("chunkSize".to_string(), val)
            } else if key.eq_ignore_ascii_case("groupSize") {
              let val = match v_clean.parse::<u32>() {
                Ok(n) => Variant::UInt32(n),
                Err(_) => Variant::String(v_clean.to_string()),
              };
              ("groupSize".to_string(), val)
            } else if let Ok(n) = v_clean.parse::<f64>() {
              (key.to_string(), Variant::Float64(n))
            } else {
              (key.to_string(), Variant::String(v_clean.to_string()))
            };
            meta.insert(norm_key, value);
          }
        }
      }
      if let Some(comment) = ct.comment {
        meta.insert("desc".into(), Variant::String(comment.to_string()));
      }

      if !meta.is_empty() {
        table = table.with_metadata(meta);
      }

      Ok(vec![SqlRequest::CreateTable(
        object_name_to_string(&name),
        table,
      )])
    }
    _ => Err(RequestError::UnsupportedSqlStatement),
  }
}

fn parse_copy(table_name: &str, csv_data: &str) -> Result<Vec<SqlRequest>, RequestError> {
  let mut rows = Vec::new();
  let mut current_obj = "";
  let mut current_rows = String::new();
  for line in csv_data.lines() {
    let line = line.trim();
    if line.is_empty() {
      continue;
    }
    if let Some((obj, values)) = line.split_once(',') {
      let obj = obj.trim().trim_matches(|c| c == '\'' || c == '"');
      if current_obj != "" && current_obj != obj {
        let req = SqlRequest::Insert(InsertRequest {
          key: RequestKey::new(table_name, current_obj),
          data: InsertData::Csv(std::mem::take(&mut current_rows)),
          truncate: None,
        });
        rows.push(req);
      }
      current_obj = obj;
      if !current_rows.is_empty() {
        current_rows.push('\n');
      }
      current_rows.push_str(values);
    }
  }
  if !current_rows.is_empty() {
    let req = SqlRequest::Insert(InsertRequest {
      key: RequestKey::new(table_name, current_obj),
      data: InsertData::Csv(std::mem::take(&mut current_rows)),
      truncate: None,
    });
    rows.push(req);
  }
  Ok(rows)
}

fn parse_projection(items: &[SelectItem]) -> Option<Vec<SmolStr>> {
  if items
    .iter()
    .any(|item| matches!(item, SelectItem::Wildcard(_)))
  {
    return None;
  }

  let mut fields = Vec::new();
  for item in items {
    match item {
      SelectItem::UnnamedExpr(Expr::Identifier(ident)) => fields.push(ident.value.as_str().into()),
      SelectItem::ExprWithAlias { expr, alias } => match expr {
        Expr::Identifier(_) => fields.push(alias.value.as_str().into()),
        _ => return None,
      },
      _ => return None,
    }
  }

  Some(fields)
}

struct FilterTarget {
  col: String,
  feature: Option<String>,
}

fn parse_filter_common(
  expr: Expr,
  obj: &mut String,
  objects: &mut HashSet<SmolStr>,
  date_range: &mut crate::DateRange,
  mut ts_filters: Option<&mut Vec<(SmolStr, crate::DateRange)>>,
) -> Result<(), RequestError> {
  match expr {
    Expr::BinaryOp { left, op, right } => {
      if op == BinaryOperator::And {
        parse_filter_common(
          *left,
          obj,
          objects,
          date_range,
          ts_filters.as_deref_mut(),
        )?;
        parse_filter_common(*right, obj, objects, date_range, ts_filters)?;
        return Ok(());
      }

      match expr_to_filter_target(*left) {
        Ok(target) => {
          apply_predicate_common(target, op, *right, obj, date_range, ts_filters)?;
        }
        Err(left_expr) => {
          if let Ok(target) = expr_to_filter_target(*right) {
            apply_predicate_common(target, op, left_expr, obj, date_range, ts_filters)?;
          }
        }
      }
      Ok(())
    }
    Expr::In {
      expr,
      target: InTarget::List(list),
      ..
    } => {
      let expr = expr_to_string(&expr)?;
      if expr == "obj" {
        for item in list {
          let item = expr_to_string(&item)?;
          objects.insert(item.into());
        }
      }
      Ok(())
    }
    _ => Ok(()),
  }
}

fn expr_to_filter_target(expr: Expr) -> Result<FilterTarget, Expr> {
  match expr {
    Expr::Identifier(ident) => {
      let lower = ident.value.to_ascii_lowercase();
      if let Some(feat) = lower.strip_prefix("ts_")
        && matches!(
          feat,
          "year" | "month" | "day" | "hour" | "minute" | "second" | "weekday"
        )
      {
        return Ok(FilterTarget {
          col: "ts".to_string(),
          feature: Some(feat.to_string()),
        });
      }
      Ok(FilterTarget {
        col: ident.value,
        feature: None,
      })
    }
    Expr::CompoundIdentifier(mut idents) if idents.len() == 2 => {
      let feat = idents.remove(1).value;
      let col = idents.remove(0).value;
      Ok(FilterTarget {
        col,
        feature: Some(feat),
      })
    }
    Expr::Function(func) => {
      let col = match &func.args {
        FunctionArguments::List(list) => list
          .args
          .first()
          .map(|a| a.to_string())
          .unwrap_or_else(|| "ts".to_string()),
        _ => "ts".to_string(),
      };
      Ok(FilterTarget {
        col,
        feature: Some(func.name.to_string()),
      })
    }
    Expr::Extract { field, expr, .. } => Ok(FilterTarget {
      col: expr.to_string(),
      feature: Some(field.to_string()),
    }),
    other => Err(other),
  }
}

fn apply_predicate_common(
  target: FilterTarget,
  op: BinaryOperator,
  value_expr: Expr,
  obj: &mut String,
  date_range: &mut crate::DateRange,
  ts_filters: Option<&mut Vec<(SmolStr, crate::DateRange)>>,
) -> Result<(), RequestError> {
  if target.feature.is_none() && target.col.eq_ignore_ascii_case("obj") {
    if op == BinaryOperator::Eq {
      *obj = expr_to_string(&value_expr)?;
    }
    return Ok(());
  }

  let target_range = if target.col.eq_ignore_ascii_case("ts") {
    date_range
  } else if let Some(filters) = ts_filters {
    if let Some(pos) = filters
      .iter()
      .position(|(c, _)| c.eq_ignore_ascii_case(&target.col))
    {
      &mut filters[pos].1
    } else {
      filters.push((target.col.into(), crate::DateRange::default()));
      &mut filters.last_mut().unwrap().1
    }
  } else {
    return Ok(());
  };

  match target.feature.as_deref().map(str::to_ascii_lowercase).as_deref() {
    None => {
      let ts = expr_to_datetime(value_expr)?;
      match op {
        BinaryOperator::Eq => {
          target_range.start = Some((ts, true));
          target_range.end = Some((ts, true));
        }
        BinaryOperator::Gt => target_range.start = Some((ts, false)),
        BinaryOperator::GtEq => target_range.start = Some((ts, true)),
        BinaryOperator::Lt => target_range.end = Some((ts, false)),
        BinaryOperator::LtEq => target_range.end = Some((ts, true)),
        _ => {}
      }
    }
    Some("year") if op == BinaryOperator::Eq => {
      target_range.year = expr_to_i32(&value_expr)?;
    }
    Some("month") if op == BinaryOperator::Eq => {
      target_range.month = expr_to_i32(&value_expr)?.map(|v| v as u8);
    }
    Some("day") if op == BinaryOperator::Eq => {
      target_range.day = expr_to_i32(&value_expr)?.map(|v| v as u8);
    }
    Some("hour") if op == BinaryOperator::Eq => {
      target_range.hour = expr_to_i32(&value_expr)?.map(|v| v as u8);
    }
    Some("minute") if op == BinaryOperator::Eq => {
      target_range.minute = expr_to_i32(&value_expr)?.map(|v| v as u8);
    }
    Some("second") if op == BinaryOperator::Eq => {
      target_range.second = expr_to_i32(&value_expr)?.map(|v| v as u8);
    }
    Some("weekday") if op == BinaryOperator::Eq => {
      target_range.weekday = expr_to_i32(&value_expr)?.map(|v| v as u8);
    }
    _ => {}
  }
  Ok(())
}

fn parse_order_by(order_by: Option<&sqlparser::ast::OrderBy>) -> Option<bool> {
  let ob = order_by?;
  let repr = ob.to_string().to_ascii_uppercase();
  if repr.contains("DESC") {
    Some(false)
  } else if repr.contains("ASC") {
    Some(true)
  } else {
    None
  }
}

fn expr_to_variant(expr: &Expr, col: Option<&Ident>) -> Result<Variant, RequestError> {
  match expr {
    Expr::Value(v) => value_to_variant(v.value.clone(), col),
    _ => Ok(Variant::Null),
  }
}

fn expr_to_string(expr: &Expr) -> Result<String, RequestError> {
  match expr {
    Expr::Value(v) => match &v.value {
      Value::Number(s, _) => Ok(s.to_string()),
      _ => v
        .value
        .clone()
        .into_string()
        .ok_or(RequestError::UnsupportedSqlStatement),
    },
    Expr::Identifier(ident) => Ok(ident.value.clone()),
    _ => Err(RequestError::UnsupportedSqlStatement),
  }
}

fn expr_to_datetime(expr: Expr) -> Result<i64, RequestError> {
  let s = expr_to_string(&expr)?;
  msd_table::parse_datetime(&s).map_err(RequestError::from)
}

fn expr_to_i32(expr: &Expr) -> Result<Option<i32>, RequestError> {
  match expr {
    Expr::Value(ValueWithSpan {
      value: Value::Number(s, _),
      ..
    }) => Ok(s.parse::<i32>().ok()),
    Expr::UnaryOp { op, expr } => match op {
      UnaryOperator::Minus => expr_to_i32(expr).map(|v| v.map(|x| -x)),
      UnaryOperator::Plus => expr_to_i32(expr),
      _ => Ok(None),
    },
    _ => Ok(None),
  }
}

fn value_to_variant(value: Value, col: Option<&Ident>) -> Result<Variant, RequestError> {
  match value {
    Value::Null => Ok(Variant::Null),
    Value::Number(s, _) => {
      if s.contains('.') || s.contains('e') || s.contains('E') {
        Ok(Variant::Float64(s.parse::<f64>().unwrap_or_default()))
      } else {
        Ok(Variant::Int64(s.parse::<i64>().unwrap_or_default()))
      }
    }
    Value::SingleQuotedString(s) => {
      if let Some(col) = col {
        if col.value.eq_ignore_ascii_case("ts") {
          return msd_table::parse_datetime(&s)
            .map(Variant::DateTime)
            .map_err(RequestError::from);
        }
      }
      Ok(Variant::String(s))
    }
    Value::Boolean(b) => Ok(Variant::Bool(b)),
    _ => Ok(Variant::Null),
  }
}

fn sql_datatype_to_table(dt: &sqlparser::ast::DataType) -> Result<TableDataType, RequestError> {
  let dtype = dt.to_string().to_ascii_uppercase();

  if dtype.contains("TIME") && dtype.contains("DATE") {
    return Ok(TableDataType::DateTime);
  }

  // if dtype.contains("DECIMAL128") || dtype.contains("D128") {
  //   return Ok(TableDataType::Decimal128);
  // }

  if dtype.contains("DECIMAL64") || dtype.contains("D64") || dtype.contains("DECIMAL") {
    return Ok(TableDataType::Decimal64);
  }

  if dtype.starts_with("UINT") || dtype.starts_with("U64") {
    return Ok(TableDataType::UInt64);
  }

  if dtype.starts_with("BOOL") {
    return Ok(TableDataType::Bool);
  }

  if dtype.starts_with("F32") || dtype.starts_with("FLOAT32") || dtype.starts_with("SINGLE") {
    return Ok(TableDataType::Float32);
  }

  if dtype.starts_with("F64") || dtype.starts_with("DOUBLE") || dtype.starts_with("FLOAT64") {
    return Ok(TableDataType::Float64);
  }

  if dtype.starts_with("I64") || dtype.contains("INT") {
    return Ok(TableDataType::Int64);
  }

  if dtype.starts_with("I32") || dtype.starts_with("INT32") {
    return Ok(TableDataType::Int32);
  }
  if dtype.starts_with("U32") || dtype.starts_with("UINT32") {
    return Ok(TableDataType::UInt32);
  }

  if dtype.contains("CHAR") || dtype.contains("STRING") || dtype.contains("TEXT") {
    return Ok(TableDataType::String);
  }

  Ok(TableDataType::String)
}

fn agg_keyword_to_state(kw: &str) -> Option<AggStateId> {
  match kw.to_ascii_uppercase().as_str() {
    "AGG_FIRST" => Some(AggStateId::First),
    "AGG_MIN" => Some(AggStateId::Min),
    "AGG_MAX" => Some(AggStateId::Max),
    "AGG_SUM" => Some(AggStateId::Sum),
    "AGG_COUNT" => Some(AggStateId::Count),
    "AGG_AVG" => Some(AggStateId::Avg),
    "AGG_UNIQ_COUNT" => Some(AggStateId::UniqCount),
    "AGG_DIFF_FIRST" => Some(AggStateId::DiffFirst),
    "AGG_DIFF_PREV" => Some(AggStateId::DiffPrev),
    _ => None,
  }
}

fn object_name_to_string(name: &ObjectName) -> String {
  name.to_string()
}

#[cfg(test)]
mod tests;
