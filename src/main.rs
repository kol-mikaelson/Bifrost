//! Bifrost — async database failover proxy for ClickHouse.
//!
//! Wires together the four modules and starts the proxy on `0.0.0.0:9001`.

mod pool;
mod protocol;
mod server;
mod state;

use std::sync::Arc;

use anyhow::Context;
use tokio::net::TcpListener;
use tracing::info;

use pool::build_pool;
use protocol::ClickHousePassThrough;
use state::{ClusterState, spawn_health_checker};

/// ClickHouse replica addresses.
const CLICKHOUSE_NODES: [&str; 3] = [
    "node1:9000",
    "node2:9000",
    "node3:9000",
];

/// Inbound listener address.
const PROXY_LISTEN_ADDR: &str = "0.0.0.0:9001";

/// Maximum number of pooled backend connections.
const POOL_MAX_SIZE: usize = 16;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("bifrost=info")),
        )
        .init();

    info!(version = env!("CARGO_PKG_VERSION"), "Bifrost starting");

    let nodes: Vec<String> = CLICKHOUSE_NODES.iter().map(|s| s.to_string()).collect();
    let state = ClusterState::new(nodes);

    spawn_health_checker(state.clone());
    info!("Health checker spawned");

    let pool = build_pool(state, POOL_MAX_SIZE)
        .context("failed to build connection pool")?;
    info!(max_size = POOL_MAX_SIZE, "Connection pool ready");

    let listener = TcpListener::bind(PROXY_LISTEN_ADDR)
        .await
        .with_context(|| format!("failed to bind listener on {PROXY_LISTEN_ADDR}"))?;
    info!(addr = PROXY_LISTEN_ADDR, "Proxy listener bound");

    // Swap `ClickHousePassThrough` for a `PostgresHandler` to support PG.
    let handler: Arc<dyn protocol::ProtocolHandler> = Arc::new(ClickHousePassThrough);

    server::run(listener, pool, handler).await
}
