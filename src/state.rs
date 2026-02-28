//! Shared cluster state and background health checker.
//!
//! Maintains a concurrently-readable list of healthy ClickHouse replicas,
//! updated by a Tokio task that probes every node via TCP every 5 seconds.

use std::{sync::Arc, time::Duration};

use tokio::{
    net::TcpStream,
    sync::RwLock,
    time::{interval, timeout},
};
use tracing::{debug, info, warn};

/// Shared state describing ClickHouse replica health.
///
/// `all_nodes` is set at startup and never mutated.
/// `healthy_nodes` is updated concurrently by the health-checker task.
#[derive(Debug)]
pub struct ClusterState {
    /// Full list of replica addresses (e.g. `"node1:9000"`).
    pub all_nodes: Vec<String>,

    /// Currently reachable subset of `all_nodes`.
    ///
    /// Uses `tokio::sync::RwLock` so waiters yield to the executor rather
    /// than blocking an OS thread.
    pub healthy_nodes: Arc<RwLock<Vec<String>>>,
}

impl ClusterState {
    /// Create a new `ClusterState`. All nodes start as healthy until the first
    /// health-check sweep (within 5 seconds) can correct the list.
    pub fn new(nodes: Vec<String>) -> Arc<Self> {
        Arc::new(Self {
            healthy_nodes: Arc::new(RwLock::new(nodes.clone())),
            all_nodes: nodes,
        })
    }
}

/// Spawn a background task that probes every replica every 5 seconds and
/// updates `state.healthy_nodes`.
///
/// All nodes are probed concurrently via `join_all`, so one sweep takes at
/// most 2 s (the per-node timeout) regardless of cluster size.
pub fn spawn_health_checker(state: Arc<ClusterState>) {
    tokio::spawn(async move {
        let mut tick = interval(Duration::from_secs(5));

        loop {
            tick.tick().await;
            info!("health check sweep starting");

            let probes: Vec<(String, bool)> = {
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

                futures::future::join_all(futures).await
            };

            // Acquire a single write lock for the entire update.
            let mut healthy = state.healthy_nodes.write().await;

            for (node, reachable) in probes {
                if reachable {
                    if !healthy.contains(&node) {
                        info!(node = %node, "node recovered — adding to healthy pool");
                        healthy.push(node);
                    } else {
                        debug!(node = %node, "node healthy");
                    }
                } else if let Some(pos) = healthy.iter().position(|n| n == &node) {
                    warn!(node = %node, "node unreachable — removing from healthy pool");
                    healthy.swap_remove(pos);
                } else {
                    debug!(node = %node, "node still unreachable");
                }
            }

            info!(
                healthy_count = healthy.len(),
                total = state.all_nodes.len(),
                "health check sweep complete"
            );
        }
    });
}

/// Attempt a TCP connection to `addr` within 2 seconds.
///
/// Returns `true` if the handshake succeeded. The connection is dropped
/// immediately — we only need proof of liveness.
async fn probe_node(addr: &str) -> bool {
    match timeout(Duration::from_secs(2), TcpStream::connect(addr)).await {
        Ok(Ok(_)) => true,
        Ok(Err(e)) => {
            debug!(addr = %addr, error = %e, "TCP connect failed");
            false
        }
        Err(_) => {
            debug!(addr = %addr, "TCP connect timed out");
            false
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_nodes() -> Vec<String> {
        vec![
            "node1:9000".to_string(),
            "node2:9000".to_string(),
            "node3:9000".to_string(),
        ]
    }

    /// All nodes should be in the healthy list immediately after construction.
    #[tokio::test]
    async fn initial_state_all_nodes_healthy() {
        let state = ClusterState::new(sample_nodes());
        let healthy = state.healthy_nodes.read().await;
        assert_eq!(*healthy, state.all_nodes);
    }

    /// Removing a single node should leave the rest intact and untouched.
    #[tokio::test]
    async fn remove_one_node_leaves_others() {
        let state = ClusterState::new(sample_nodes());
        {
            let mut healthy = state.healthy_nodes.write().await;
            if let Some(pos) = healthy.iter().position(|n| n == "node2:9000") {
                healthy.swap_remove(pos);
            }
        }

        let healthy = state.healthy_nodes.read().await;
        assert_eq!(healthy.len(), 2);
        assert!(!healthy.contains(&"node2:9000".to_string()));
        assert!(healthy.contains(&"node1:9000".to_string()));
        assert!(healthy.contains(&"node3:9000".to_string()));
    }

    /// A recovered node should be re-added exactly once (idempotent push guard).
    #[tokio::test]
    async fn recovered_node_appears_exactly_once() {
        let state = ClusterState::new(sample_nodes());

        // Evict node1.
        {
            let mut healthy = state.healthy_nodes.write().await;
            healthy.retain(|n| n != "node1:9000");
        }

        // Simulate the health-checker re-adding it (twice, to check idempotency).
        {
            let mut healthy = state.healthy_nodes.write().await;
            for _ in 0..2 {
                let node = "node1:9000".to_string();
                if !healthy.contains(&node) {
                    healthy.push(node);
                }
            }
        }

        let healthy = state.healthy_nodes.read().await;
        let occurrences = healthy
            .iter()
            .filter(|n| n.as_str() == "node1:9000")
            .count();
        assert_eq!(
            occurrences, 1,
            "node should appear exactly once after recovery"
        );
        assert_eq!(healthy.len(), 3);
    }

    /// When all nodes are unreachable, the healthy list should be empty.
    #[tokio::test]
    async fn all_nodes_down_yields_empty_healthy_list() {
        let state = ClusterState::new(sample_nodes());
        {
            let mut healthy = state.healthy_nodes.write().await;
            healthy.clear();
        }

        let healthy = state.healthy_nodes.read().await;
        assert!(healthy.is_empty());
    }

    /// `all_nodes` must remain unchanged regardless of healthy list mutations.
    #[tokio::test]
    async fn all_nodes_is_immutable() {
        let state = ClusterState::new(sample_nodes());
        {
            let mut healthy = state.healthy_nodes.write().await;
            healthy.clear();
        }
        assert_eq!(state.all_nodes, sample_nodes());
    }
}
