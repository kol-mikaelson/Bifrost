//! # Bifrost — Async Database Failover Proxy
//!
//! Entry point: wires together all four modules and starts the proxy.
//!
//! ## Startup sequence
//! 1. Initialise `tracing` for structured logging.
//! 2. Build `ClusterState` with the 3 ClickHouse replica addresses.
//! 3. Spawn the background health-checker task.
//! 4. Build the `deadpool` connection pool.
//! 5. Bind `TcpListener` on `0.0.0.0:9001`.
//! 6. Run the accept loop until an unrecoverable error.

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

// ---------------------------------------------------------------------------
// Configuration constants
// (In production these would come from env-vars / a config file.)
// ---------------------------------------------------------------------------

/// Addresses of the three ClickHouse replicas.
const CLICKHOUSE_NODES: [&str; 3] = [
    "node1:9000",
    "node2:9000",
    "node3:9000",
];

/// Port the proxy listens on for inbound SOC Kubernetes jobs.
const PROXY_LISTEN_ADDR: &str = "0.0.0.0:9001";

/// Maximum number of pooled backend connections.
/// Each SOC job typically holds one connection; raise if job parallelism is high.
const POOL_MAX_SIZE: usize = 16;

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // ── Logging ───────────────────────────────────────────────────────────
    //
    // Reads the RUST_LOG env-var for filter configuration.
    // Example: RUST_LOG=bifrost=debug,deadpool=warn ./bifrost
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("bifrost=info")),
        )
        .init();

    info!(version = env!("CARGO_PKG_VERSION"), "Bifrost starting");

    // ── Cluster state & health checker ────────────────────────────────────
    let nodes: Vec<String> = CLICKHOUSE_NODES
        .iter()
        .map(|s| s.to_string())
        .collect();

    let state = ClusterState::new(nodes);

    // Spawn the background TCP health-check loop (runs every 5 seconds).
    // Returns immediately; the task runs independently for the lifetime of
    // the process.
    spawn_health_checker(state.clone());
    info!("Health checker spawned");

    // ── Connection pool ───────────────────────────────────────────────────
    let pool = build_pool(state, POOL_MAX_SIZE)
        .context("failed to build connection pool")?;
    info!(max_size = POOL_MAX_SIZE, "Connection pool ready");

    // ── TCP listener ──────────────────────────────────────────────────────
    let listener = TcpListener::bind(PROXY_LISTEN_ADDR)
        .await
        .with_context(|| format!("failed to bind listener on {PROXY_LISTEN_ADDR}"))?;

    info!(addr = PROXY_LISTEN_ADDR, "Proxy listener bound");

    // ── Protocol handler ─────────────────────────────────────────────────
    //
    // Wrap in Arc so each spawned connection-task gets a cheap reference.
    // Swap `ClickHousePassThrough` for a `PostgresHandler` here to support PG.
    let handler: Arc<dyn protocol::ProtocolHandler> = Arc::new(ClickHousePassThrough);

    // ── Accept loop ───────────────────────────────────────────────────────
    //
    // Runs until an OS-level accept() failure (e.g. EMFILE).
    server::run(listener, pool, handler).await
}
