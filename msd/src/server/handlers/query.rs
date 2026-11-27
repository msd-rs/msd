// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;

use super::is_msd_client;
use crate::{
  app_config::{MSD_TABLE_FORMAT, MSD_TABLE_FORMAT_V2},
  server::AppStateRef,
};
use axum::{
  Json,
  body::{Body, HttpBody},
  extract::{ConnectInfo, State},
  http::{HeaderMap, Response},
  response::IntoResponse,
};
use axum_streams::{StreamBodyAs, StreamBodyAsOptions, StreamingFormat};
use futures::{StreamExt, stream::BoxStream};
use http_body::Frame;
use msd_db::{
  errors::DbError,
  request::{MsdRequest, RequestReceiver},
};
use msd_request::{
  DeleteRequest, InsertRequest, ListObjectsRequest, QueryRequest, RequestKey, SqlRequest,
  sql_to_request,
};
use msd_store::MsdStore;
use msd_table::{
  Table, pack_table_frame, pack_table_frame_v2, pack_table_frame_v2_into, table,
};
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use tokio::task::JoinSet;
use tokio_stream::{self as stream};
use tracing::{debug, info, warn};

#[derive(Debug, Serialize, Deserialize)]
pub struct DataRequest {
  pub query: String,
  pub only_schema: Option<bool>,
}

use crate::server::handlers::permission::Permission;

pub async fn handle_data(
  State(state): State<AppStateRef>,
  ConnectInfo(remote_addr): ConnectInfo<SocketAddr>,
  headers: HeaderMap,
  Json(body): Json<DataRequest>,
) -> Result<impl IntoResponse, (axum::http::StatusCode, String)> {
  debug!(remote_addr = %remote_addr, sql= body.query, "query");

  let requests = sql_to_request(&body.query).map_err(|e| {
    (
      axum::http::StatusCode::BAD_REQUEST,
      format!("SQL parse error: {}", e),
    )
  })?;

  for req in &requests {
    Permission::check(&headers, &remote_addr, req)?;
  }

  let requests = flatten_requests_by_object(state.clone(), requests);

  debug!(count = requests.len(), "start to handle requests");

  let client_ver = is_msd_client(&headers);
  let resp = if client_ver > 0 {
    let body = TableFrameBody::new(state.clone(), requests, client_ver);
    body.into_response()
  } else {
    let requests = expand_query_requests_for_ndjson(requests);
    let s = stream::iter(requests)
      .then(move |r| handle_sql_request(state.clone(), r))
      .map(|r| r.map_err(|e| axum::Error::new(e)));

    StreamBodyAs::new(TableNdJsonFormat {}, s).into_response()
  };
  Ok(resp)
}

async fn handle_sql_request(db: AppStateRef, req: SqlRequest) -> Result<Table, DbError> {
  debug!("Handling SQL request: {:?}", req);
  let res = match req {
    SqlRequest::Query(query_req) => handle_query(db, query_req).await,
    SqlRequest::CreateTable(name, table) => handle_create_table(db, name, table).await,
    SqlRequest::Schema(name) => handle_schema(db, name).await,
    SqlRequest::DropTable(name) => handle_drop_table(db, name).await,
    SqlRequest::Insert(insert_request) => handle_insert(db, insert_request).await,
    SqlRequest::Delete(delete_request) => handle_delete(db, delete_request).await,
    SqlRequest::Comment(table, field, desc) => handle_comment(db, table, field, desc).await,
    SqlRequest::ListTables(pattern) => handle_list_tables(db, pattern).await,
  };
  match res {
    Ok(table) => Ok(table),
    Err(e) => {
      debug!(%e, "Failed to handle SQL request");
      Err(e)
    }
  }
}

fn flatten_requests_by_object(state: AppStateRef, requests: Vec<SqlRequest>) -> Vec<SqlRequest> {
  requests
    .into_iter()
    .flat_map(|r| match r {
      SqlRequest::Query(mut query_req) => {
        if is_list_objects(&query_req) {
          let table = query_req.table.clone();
          let fields = query_req.fields.clone();
          let mut objs = query_req.objects.unwrap_or_default();
          if !query_req.key.obj.is_empty() {
            objs.push(query_req.key.obj);
          }
          return objs
            .into_iter()
            .map(|obj| {
              SqlRequest::Query(QueryRequest {
                key: RequestKey {
                  table: table.clone(),
                  obj: obj,
                },
                fields: fields.clone(),
                ..Default::default()
              })
            })
            .collect();
        }
        // KV tables: pass through without object expansion
        if state.db.is_kv_table(&query_req.table) {
          return vec![SqlRequest::Query(query_req)];
        }

        let objects = query_req.objects.take().unwrap_or_default();

        let cap = objects.len();
        let objects = if cap == 0 {
          // if no specific objects, use obj in key
          matched_objects(state.clone(), &query_req.table, &query_req.obj)
        } else {
          objects
            .into_iter()
            .fold(Vec::with_capacity(cap), |mut acc, obj| {
              if obj.is_empty()
                || obj.contains('*')
                || obj.contains('?')
                || obj.starts_with('@')
              {
                acc.extend(matched_objects(state.clone(), &query_req.table, &obj));
              } else {
                acc.push(obj);
              }
              acc
            })
        };
        if objects.is_empty() {
          return vec![];
        }
        query_req.objects = Some(objects);
        vec![SqlRequest::Query(query_req)]
      }
      SqlRequest::Insert(insert_req) => {
        let sub_requests = match state.db.get_schema_arc(&insert_req.table) {
          Ok(schema) => insert_req.to_table(&schema.table).unwrap_or_default(),
          Err(e) => {
            warn!(%e, table = insert_req.table.as_str(), "Failed to get schema");
            vec![]
          }
        };
        sub_requests
          .into_iter()
          .map(|req| SqlRequest::Insert(req))
          .collect()
      }
      _ => vec![r],
    })
    .collect()
}

fn matched_objects(state: AppStateRef, table: &str, pattern: &str) -> Vec<SmolStr> {
  if pattern.is_empty() || pattern.contains(|c| c == '*' || c == '?') {
    let req = ListObjectsRequest {
      key: RequestKey::new(table, pattern),
    };
    match state.db.matched_objects_vec(&req) {
      Ok(objects) => objects,
      Err(e) => {
        warn!(%e, table, pattern, "Failed to get matched objects");
        vec![]
      }
    }
  } else if pattern.starts_with("@") {
    // read from a kv table, eg. "!stock_block:block_name"
    if let Some((table, key)) = pattern[1..].split_once(':') {
      if let Ok(Some(val)) = state.db.store().get(key, table) {
        if val.starts_with(b"[") {
          // a json array
          if let Ok(v) = serde_json::from_slice::<Vec<SmolStr>>(val.as_slice()) {
            return v;
          }
        } else {
          // should be string sep by ,
          return val
            .split(|&b| b == b',')
            // give back what user had set
            .map(|buf: &[u8]| unsafe { str::from_utf8_unchecked(buf).into() })
            .collect::<Vec<SmolStr>>();
        }
      }
    }
    vec![]
  } else {
    vec![pattern.into()]
  }
}

fn is_list_objects(req: &QueryRequest) -> bool {
  req
    .fields
    .as_ref()
    .map(|f| f.len() == 1 && f[0] == "obj")
    .unwrap_or(false)
}

async fn handle_schema(state: AppStateRef, name: String) -> Result<Table, DbError> {
  state.db.get_schema(&name)
}

async fn handle_query(state: AppStateRef, req: QueryRequest) -> Result<Table, DbError> {
  if is_list_objects(&req) {
    let req = ListObjectsRequest { key: req.key };
    let mut objs = state.db.matched_objects_vec(&req)?;
    objs.sort();
    return Ok(table!({name : "obj", kind : string, data : objs}));
  }

  let (msd_req, resp_rx) = MsdRequest::query(req);
  state.db.request(msd_req).await.map_err(|e| e)?;
  resp_rx.await.map_err(|e| e)?
}

async fn handle_insert(state: AppStateRef, req: InsertRequest) -> Result<Table, DbError> {
  let (msd_req, _resp_rx) = MsdRequest::insert(req);
  state.db.request(msd_req).await.map_err(|e| e)?;
  Ok(Table::default())
}

async fn handle_delete(state: AppStateRef, req: DeleteRequest) -> Result<Table, DbError> {
  let (msd_req, _resp_rx) = MsdRequest::delete(req);
  state.db.request(msd_req).await.map_err(|e| e)?;
  Ok(Table::default())
}

async fn handle_create_table(
  state: AppStateRef,
  name: String,
  table: Table,
) -> Result<Table, DbError> {
  let msd_req = MsdRequest::create_table(name, table);
  state.db.request(msd_req).await.map_err(|e| e)?;
  Ok(Table::default())
}

async fn handle_comment(
  state: AppStateRef,
  table: String,
  field: String,
  desc: String,
) -> Result<Table, DbError> {
  let msd_req = MsdRequest::comment(table, field, desc);
  state.db.request(msd_req).await.map_err(|e| e)?;
  Ok(Table::default())
}

async fn handle_list_tables(
  state: AppStateRef,
  _pattern: Option<String>,
) -> Result<Table, DbError> {
  let all = state.db.list_tables()?;
  let mut items = all.into_iter().collect::<Vec<_>>();
  items.sort_by(|a, b| a.0.cmp(&b.0));

  let mut names = Vec::with_capacity(items.len());
  let mut schemas = Vec::with_capacity(items.len());

  for (name, schema) in items {
    names.push(name);
    schemas.push(serde_json::to_string(&schema).unwrap());
  }

  Ok(
    table!({name : "name", kind : string, data : names}, {name : "schema", kind : string, data : schemas}),
  )
}

async fn handle_drop_table(state: AppStateRef, name: String) -> Result<Table, DbError> {
  info!(name, "Dropping table");
  let msd_req = MsdRequest::drop_table(name);
  state.db.request(msd_req).await.map_err(|e| e)?;
  Ok(Table::default())
}

fn expand_query_requests_for_ndjson(requests: Vec<SqlRequest>) -> Vec<SqlRequest> {
  requests
    .into_iter()
    .flat_map(|r| match r {
      SqlRequest::Query(mut query_req) => {
        if let Some(objects) = query_req.objects.take() {
          objects
            .into_iter()
            .map(|obj| {
              let mut q = query_req.clone();
              q.key.obj = obj;
              SqlRequest::Query(q)
            })
            .collect()
        } else {
          vec![SqlRequest::Query(query_req)]
        }
      }
      other => vec![other],
    })
    .collect()
}

#[derive(Debug)]
struct TableFrameBody {
  frame_rxs: Vec<RequestReceiver<Vec<u8>>>,
  set: JoinSet<Result<Vec<u8>, DbError>>,
  version: u32,
}

impl TableFrameBody {
  fn new(db: AppStateRef, requests: Vec<SqlRequest>, version: u32) -> Self {
    let mut frame_rxs = Vec::new();
    let mut set = JoinSet::new();
    for req in requests {
      match req {
        SqlRequest::Query(mut query_req)
          if !is_list_objects(&query_req) && query_req.objects.is_some() =>
        {
          let objects = query_req.objects.take().unwrap_or_default();
          if version != 2 {
            match db.db.query_batch_frames(&query_req, objects) {
              Ok(mut receivers) => {
                frame_rxs.append(&mut receivers);
              }
              Err(e) => {
                set.spawn(async move { Err(e) });
              }
            }
          } else {
            match db.db.query_batch(&query_req, objects) {
              Ok(receivers) => {
                for rx in receivers {
                  set.spawn(async move {
                    let tables = rx.await.map_err(DbError::from)??;
                    let mut buf = Vec::with_capacity(tables.len() * 256);
                    for t in &tables {
                      pack_table_frame_v2_into(t, &mut buf);
                    }
                    Ok(buf)
                  });
                }
              }
              Err(e) => {
                set.spawn(async move { Err(e) });
              }
            }
          }
        }
        other => {
          let db = db.clone();
          set.spawn(async move {
            handle_sql_request(db, other).await.map(|t| {
              if version == 2 {
                pack_table_frame_v2(&t)
              } else {
                pack_table_frame(&t)
              }
            })
          });
        }
      }
    }
    Self {
      frame_rxs,
      set,
      version,
    }
  }
}

impl HttpBody for TableFrameBody {
  type Data = axum::body::Bytes;
  type Error = axum::Error;

  fn poll_frame(
    self: std::pin::Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
    let this = self.get_mut();

    let mut i = 0;
    while i < this.frame_rxs.len() {
      match Pin::new(&mut this.frame_rxs[i]).poll(cx) {
        std::task::Poll::Ready(res) => {
          let _ = this.frame_rxs.swap_remove(i);
          return match res {
            Ok(Ok(buf)) => {
              let frame = Frame::data(axum::body::Bytes::from(buf));
              std::task::Poll::Ready(Some(Ok(frame)))
            }
            Ok(Err(e)) => std::task::Poll::Ready(Some(Err(axum::Error::new(e)))),
            Err(e) => std::task::Poll::Ready(Some(Err(axum::Error::new(DbError::from(e))))),
          };
        }
        std::task::Poll::Pending => {
          i += 1;
        }
      }
    }

    match this.set.poll_join_next(cx) {
      std::task::Poll::Ready(None) => {
        if this.frame_rxs.is_empty() {
          std::task::Poll::Ready(None)
        } else {
          std::task::Poll::Pending
        }
      }
      std::task::Poll::Pending => std::task::Poll::Pending,
      std::task::Poll::Ready(Some(Ok(Ok(table)))) => {
        let frame = Frame::data(axum::body::Bytes::from(table));
        std::task::Poll::Ready(Some(Ok(frame)))
      }
      std::task::Poll::Ready(Some(Ok(Err(e)))) => {
        std::task::Poll::Ready(Some(Err(axum::Error::new(e))))
      }
      std::task::Poll::Ready(Some(Err(e))) => {
        std::task::Poll::Ready(Some(Err(axum::Error::new(e))))
      }
    }
  }
}

impl IntoResponse for TableFrameBody {
  fn into_response(self) -> Response<Body> {
    let version = self.version;
    let mut resp = Response::new(Body::new(self));
    if version == 2 {
      resp.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::header::HeaderValue::from_static(MSD_TABLE_FORMAT_V2),
      );
    } else {
      resp.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::header::HeaderValue::from_static(MSD_TABLE_FORMAT),
      );
    }
    resp
  }
}

struct TableNdJsonFormat {}

impl StreamingFormat<Table> for TableNdJsonFormat {
  fn to_bytes_stream<'a, 'b>(
    &'a self,
    stream: BoxStream<'b, Result<Table, axum::Error>>,
    _: &'a StreamBodyAsOptions,
  ) -> BoxStream<'b, Result<axum::body::Bytes, axum::Error>> {
    Box::pin({
      stream.map(|obj_res| match obj_res {
        // ignore error
        Err(_) => Ok(axum::body::Bytes::default()),
        Ok(table) => {
          let mut package = serde_json::to_vec(&table).unwrap();
          package.push(b'\n');
          Ok(axum::body::Bytes::from(package))
        }
      })
    })
  }

  fn http_response_headers(&self, _: &StreamBodyAsOptions) -> Option<HeaderMap> {
    let mut header_map = HeaderMap::new();
    header_map.insert(
      axum::http::header::CONTENT_TYPE,
      axum::http::header::HeaderValue::from_static("application/x-ndjson"),
    );
    Some(header_map)
  }
}
