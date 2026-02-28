//! Connection pool backed by [`deadpool`] over live ClickHouse replicas.
//!
//! Key types: [`ManagedTcpStream`], [`ClickHouseConnectionManager`], [`ClickHousePool`].

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use anyhow::Context;
use deadpool::managed::{self, Metrics, RecycleError, RecycleResult};
use tokio::net::TcpStream;

use crate::state::ClusterState;

/// Pooled object wrapping a raw `TcpStream`.
///
/// The public inner field lets `server.rs` call `copy_bidirectional` without
/// manually unwrapping the pool wrapper.
pub struct ManagedTcpStream(pub TcpStream);

impl std::ops::Deref for ManagedTcpStream {
    type Target = TcpStream;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for ManagedTcpStream {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// `deadpool` connection manager for ClickHouse TCP connections.
///
/// Picks backend nodes with a lock-free round-robin counter and always routes
/// to the healthy replica list maintained by the health checker.
pub struct ClickHouseConnectionManager {
    state:   Arc<ClusterState>,
    counter: AtomicUsize,
}

impl ClickHouseConnectionManager {
    pub fn new(state: Arc<ClusterState>) -> Self {
        Self {
            state,
            counter: AtomicUsize::new(0),
        }
    }
}

impl managed::Manager for ClickHouseConnectionManager {
    type Type  = ManagedTcpStream;
    type Error = anyhow::Error;

    async fn create(&self) -> Result<ManagedTcpStream, anyhow::Error> {
        // Clone the address and drop the read-lock before `.await` to avoid
        // blocking the health-checker's write-lock during a TCP handshake.
        let addr = {
            let nodes = self.state.healthy_nodes.read().await;
            if nodes.is_empty() {
                anyhow::bail!("no healthy ClickHouse replicas available");
            }
            let idx = self.counter.fetch_add(1, Ordering::Relaxed) % nodes.len();
            nodes[idx].clone()
        };

        tracing::debug!(addr = %addr, "opening new pooled connection");

        let stream = TcpStream::connect(&addr)
            .await
            .with_context(|| format!("failed to connect to ClickHouse node `{addr}`"))?;

        // Disable Nagle — ClickHouse sends many small packets and batching
        // would add up to 200 ms of artificial latency.
        stream
            .set_nodelay(true)
            .context("failed to set TCP_NODELAY on backend stream")?;

        Ok(ManagedTcpStream(stream))
    }

    async fn recycle(
        &self,
        conn: &mut ManagedTcpStream,
        _metrics: &Metrics,
    ) -> RecycleResult<anyhow::Error> {
        // `peer_addr()` is a zero-cost syscall; it returns Err if the OS has
        // already closed or reset the socket. We avoid sending a probe byte
        // to prevent corrupting in-flight ClickHouse protocol state.
        conn.0.peer_addr().map(|_| ()).map_err(|e| {
            tracing::debug!(error = %e, "stale connection detected — discarding");
            RecycleError::Message(format!("TCP socket no longer live: {e}").into())
        })
    }
}

/// Convenience alias used by `server.rs`.
pub type ClickHousePool = managed::Pool<ClickHouseConnectionManager>;

/// Build a [`ClickHousePool`] with the given maximum size.
pub fn build_pool(state: Arc<ClusterState>, max_size: usize) -> anyhow::Result<ClickHousePool> {
    let mgr = ClickHouseConnectionManager::new(state);
    managed::Pool::builder(mgr)
        .max_size(max_size)
        .build()
        .context("failed to build ClickHouse connection pool")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::ClusterState;

    fn make_state(nodes: &[&str]) -> Arc<ClusterState> {
        ClusterState::new(nodes.iter().map(|s| s.to_string()).collect())
    }

    /// `build_pool` should succeed given valid state and a non-zero max size.
    #[test]
    fn build_pool_succeeds_with_valid_state() {
        let state = make_state(&["node1:9000", "node2:9000"]);
        let pool = build_pool(state, 4);
        assert!(pool.is_ok(), "build_pool should not fail");
    }

    /// `build_pool` with max_size = 1 should still succeed.
    #[test]
    fn build_pool_min_pool_size_one() {
        let state = make_state(&["node1:9000"]);
        let pool = build_pool(state, 1);
        assert!(pool.is_ok());
    }

    /// The round-robin counter wraps correctly and stays within bounds of the
    /// node list. We call `fetch_add` directly on the struct's counter to avoid
    /// needing a live TCP connection.
    #[test]
    fn round_robin_counter_wraps_within_node_count() {
        let state = make_state(&["node1:9000", "node2:9000", "node3:9000"]);
        let mgr = ClickHouseConnectionManager::new(state);
        let node_count = 3;

        // Simulate 9 sequential `create()` calls and verify the modulo wraps.
        for i in 0..9usize {
            let idx = mgr.counter.fetch_add(1, Ordering::Relaxed) % node_count;
            assert!(idx < node_count, "idx {idx} must be < {node_count}");
            assert_eq!(idx, i % node_count);
        }
    }

    /// `ClickHouseConnectionManager::new` initialises the counter at 0.
    #[test]
    fn manager_counter_starts_at_zero() {
        let state = make_state(&["node1:9000"]);
        let mgr = ClickHouseConnectionManager::new(state);
        assert_eq!(mgr.counter.load(Ordering::Relaxed), 0);
    }
}
