// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

mod import;
mod mcp;
pub mod permission;
mod query;
pub mod ws;

pub use import::handle_table;
pub use mcp::mcp_service;
pub use query::handle_data;
pub use ws::{Broker, handle_ws};

pub async fn handle_health() -> &'static str {
  concat!("OK, MSD v", env!("CARGO_PKG_VERSION"))
}

use crate::app_config::{MSD_TABLE_FORMAT, MSD_USER_AGENT, MSD_USER_AGENT_V2};

fn is_msd_client(headers: &axum::http::HeaderMap) -> u32 {
  let ua = headers
    .get(axum::http::header::USER_AGENT)
    .and_then(|ua| ua.to_str().ok())
    .map(|ua| {
      if ua.contains(MSD_USER_AGENT_V2) {
        2
      } else if ua.contains(MSD_USER_AGENT) {
        1
      } else {
        0
      }
    })
    .unwrap_or(0);
  if ua == 0 {
    headers
      .get("x-msd-client")
      .and_then(|v| v.to_str().ok())
      .and_then(|v| v.parse::<u32>().ok())
      .unwrap_or(0)
  } else {
    ua
  }
}

fn is_msd_table_format(headers: &axum::http::HeaderMap) -> bool {
  headers
    .get(axum::http::header::CONTENT_TYPE)
    .and_then(|accept| accept.to_str().ok())
    .map(|accept| accept.contains(MSD_TABLE_FORMAT))
    .unwrap_or(false)
}

#[cfg(test)]
mod tests {
  use super::handle_health;

  #[tokio::test]
  async fn test_handle_health() {
    assert_eq!(
      handle_health().await,
      format!("OK, MSD v{}", env!("CARGO_PKG_VERSION"))
    );
  }
}
