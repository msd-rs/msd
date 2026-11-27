// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

pub mod handlers;
pub mod iplist;

use std::{net::SocketAddr, sync::Arc};

use crate::app_config::ServerOptions;
use anyhow::Result;
use axum::{
  Router,
  routing::{any, get, post, put},
  serve::ListenerExt,
};
use handlers::Broker;
use msd_db::{MsdDb, MsdDbOptions};
use msd_store::RocksDbStore;
use tokio_util::sync::CancellationToken;
use tower_http::{
  compression::CompressionLayer, cors::CorsLayer, decompression::RequestDecompressionLayer,
};
use tracing::{info, trace};

pub use handlers::permission::{Permission, parse_roles};
pub use iplist::{IPList, parse_auth_whitelist};

const VERSION: &str = env!("CARGO_PKG_VERSION");

pub const QUERY_PATH: &str = "/query";
pub const TABLE_PUT_PATH: &str = "/table/";
pub const MCP_PATH: &str = "/mcp";
pub const WS_PATH: &str = "/ws";
pub const HEALTH_PATH: &str = "/health";
const TABLE_PUT_PARAM_PATH: &str = "/table/{table_name}";

pub struct AppState {
  pub db: MsdDb<RocksDbStore>,
  pub broker: Broker,
}
type AppStateRef = Arc<AppState>;

pub async fn run(server_options: &ServerOptions) -> Result<()> {
  let app_options = super::app_config::app_config();

  info!("msd server version {}", VERSION);
  info!("Database path:     {}", app_options.db_path);
  info!("Listening on:      {}", server_options.listen_addr);
  info!("Worker threads:    {}", server_options.worker_threads);
  info!("Max cache MB:      {}", server_options.max_cache_mb);
  info!("Timezone offset:   {}", app_options.tz_offset.unwrap());
  info!(
    "Log directory:     {}",
    app_options.log_dir.as_deref().unwrap_or("stdout")
  );
  let pid = std::process::id();
  if let Some(pid_file) = server_options.pid_file.as_ref() {
    std::fs::write(pid_file, format!("{}", pid))?;
    info!("Wrote pid {} to {}", pid, pid_file);
  } else {
    info!("Process id:        {}", pid);
  }
  info!("Query Path:        {}", QUERY_PATH);
  info!("Table Put Path:    {}", TABLE_PUT_PARAM_PATH);
  info!("MCP Path:          {}", MCP_PATH);
  info!("Notify Path:       {}", WS_PATH);
  info!("Health Path:       {}", HEALTH_PATH);

  let db_path = app_options.db_path.clone();
  let listener = tokio::net::TcpListener::bind(server_options.listen_addr.as_str())
    .await?
    .tap_io(|tcp_stream| {
      if let Err(err) = tcp_stream.set_nodelay(true) {
        trace!("failed to set TCP_NODELAY on incoming connection: {err:#}");
      }
    });

  let store = RocksDbStore::new(&db_path)?;
  let options = MsdDbOptions {
    worker_count: server_options.worker_threads,
    refresh_interval: server_options.flush_interval.whole_microseconds() as i64,
    max_cache_bytes: server_options.max_cache_mb.saturating_mul(1024 * 1024),
  };
  let db = MsdDb::new(store, options).await?;

  let ct = tokio_util::sync::CancellationToken::new();
  let state = Arc::new(AppState {
    db,
    broker: Broker::new(),
  });
  let app = Router::new()
    .route(QUERY_PATH, post(handlers::handle_data))
    .route(TABLE_PUT_PARAM_PATH, put(handlers::handle_table))
    .route(WS_PATH, any(handlers::handle_ws))
    .route(HEALTH_PATH, get(handlers::handle_health))
    .nest_service(
      MCP_PATH,
      handlers::mcp_service(state.clone(), ct.child_token()),
    )
    .with_state(state.clone())
    .layer(RequestDecompressionLayer::new())
    .layer(CorsLayer::permissive())
    .layer(CompressionLayer::new());
  info!("msd server start");

  axum::serve(
    listener,
    app.into_make_service_with_connect_info::<SocketAddr>(),
  )
  .with_graceful_shutdown(shutdown_signal(ct))
  .await?;
  state.db.shutdown().await;
  info!("msd server stopped");
  Ok(())
}

async fn shutdown_signal(ct: CancellationToken) {
  #[cfg(unix)]
  {
    let mut ctrlc = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
      .expect("Failed to install interrupt signal handler");
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
      .expect("Failed to install terminate signal handler");
    tokio::select! {
      _ = ctrlc.recv() => {},
      _ = terminate.recv() => {},
    }
    ct.cancel();
  }
  #[cfg(not(unix))]
  {
    tokio::signal::ctrl_c()
      .await
      .expect("Failed to install Ctrl+C handler");
  }
  info!("shutdown signal received");
}
