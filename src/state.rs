//! # Module: state
//!
//! Manages the live view of which ClickHouse replicas are currently healthy.
//!
//! ## Responsibilities
//! - Hold the static list of all known replica addresses.
//! - Maintain a concurrently-readable, exclusively-writable list of *healthy* nodes.
//! - Run a background Tokio task that probes each node via TCP every 5 seconds,
//!   updating the healthy list without any blocking I/O.

use std::{sync::Arc, time::Duration};

use tokio::{
    net::TcpStream,
    sync::RwLock,
    time::{interval, timeout},
};
use tracing::{debug, info, warn};

// ---------------------------------------------------------------------------
// ClusterState
// ---------------------------------------------------------------------------

/// Shared state describing the health of the ClickHouse replica cluster.
///
/// `all_nodes` is set once at startup and never mutated.
/// `healthy_nodes` is updated concurrently by the health-checker background task.
///
/// Both the health-checker and the connection-pool manager hold an `Arc<ClusterState>`,
/// so no other synchronisation primitives are needed at the call sites.
#[derive(Debug)]
pub struct ClusterState {
    /// Immutable full list of replica addresses (e.g. `"node1:9000"`).
    pub all_nodes: Vec<String>,

    /// Subset of `all_nodes` that are currently reachable.
    ///
    /// Uses `tokio::sync::RwLock` (not `std::sync::RwLock`) so that waiting
    /// for the write-lock yields to the Tokio executor instead of blocking the
    /// OS thread, preserving throughput across the whole runtime.
    pub healthy_nodes: Arc<RwLock<Vec<String>>>,
}

impl ClusterState {
    /// Build a new `ClusterState`.
    ///
    /// All nodes start in the *healthy* list on the assumption that they are
    /// reachable until proven otherwise.  The health-checker will correct this
    /// within the first 5-second sweep if any node is already down.
    pub fn new(nodes: Vec<String>) -> Arc<Self> {
        Arc::new(Self {
            healthy_nodes: Arc::new(RwLock::new(nodes.clone())),
            all_nodes: nodes,
        })
    }
}

// ---------------------------------------------------------------------------
// Health Checker
// ---------------------------------------------------------------------------

/// Spawn a background Tokio task that actively probes every replica in
/// `state.all_nodes` every **5 seconds**, updating `state.healthy_nodes`.
///
/// ### Design notes
///
/// * **Concurrent probes** – all three nodes are probed in parallel via
///   `tokio::join!` so the entire sweep takes ≤ 2 s (the per-node timeout)
///   rather than up to 6 s if done sequentially.
///
/// * **No blocking I/O** – `TcpStream::connect` is the Tokio async variant;
///   `std::net::TcpStream` is never used inside async context.
///
/// * **Interval vs. sleep** – `tokio::time::interval` self-corrects for drift
///   (each tick is anchored to the start of the previous period), whereas
///   `sleep(5s)` would accumulate drift over time.
///
/// * **Write-lock scope** – the lock is acquired *after* all three TCP probes
///   complete so reads from the connection pool are never blocked for longer
///   than a single write-lock operation (a Vec swap).
pub fn spawn_health_checker(state: Arc<ClusterState>) {
    tokio::spawn(async move {
        let mut tick = interval(Duration::from_secs(5));

        loop {
            tick.tick().await;
            info!("Health check sweep starting");

            // Probe all nodes concurrently.
            // Each future resolves independently; failures do not cancel siblings.
            let probes: Vec<(String, bool)> = {
                // Build one probe future per node.
                let futures: Vec<_> = state
                    .all_nodes
                    .iter()
                    .map(|node| {
                        let node = node.clone();
                        async move {
                            let reachable = probe_node(&node).await;
                            (node, reachable)
                        }
                    })
                    .collect();

                // Drive all probes to completion simultaneously.
                futures::future::join_all(futures).await
            };

            // Acquire a single write lock for the entire update to minimise
            // contention: one lock acquisition vs. one per node.
            let mut healthy = state.healthy_nodes.write().await;

            for (node, reachable) in probes {
                if reachable {
                    if !healthy.contains(&node) {
                        info!(node = %node, "Node recovered — adding to healthy pool");
                        healthy.push(node);
                    } else {
                        debug!(node = %node, "Node healthy");
                    }
                } else {
                    if let Some(pos) = healthy.iter().position(|n| n == &node) {
                        warn!(node = %node, "Node unreachable — removing from healthy pool");
                        healthy.swap_remove(pos); // O(1) removal; order is not significant
                    } else {
                        debug!(node = %node, "Node still unreachable");
                    }
                }
            }

            info!(
                healthy_count = healthy.len(),
                total = state.all_nodes.len(),
                "Health check sweep complete"
            );
        }
    });
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Attempt a lightweight TCP connection to `addr` within a 2-second window.
///
/// Returns `true` if the TCP handshake completes successfully.
/// The connection is **immediately dropped** — we only need proof of liveness,
/// not an open socket.
async fn probe_node(addr: &str) -> bool {
    match timeout(Duration::from_secs(2), TcpStream::connect(addr)).await {
        Ok(Ok(_stream)) => true,   // handshake succeeded; stream drops here
        Ok(Err(e))      => {
            debug!(addr = %addr, error = %e, "TCP connect failed");
            false
        }
        Err(_)          => {
            debug!(addr = %addr, "TCP connect timed out");
            false
        }
    }
}
