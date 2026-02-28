//! # Module: pool
//!
//! Implements a `deadpool`-managed connection pool over live ClickHouse replicas.
//!
//! ## Key types
//! - [`ManagedTcpStream`] — the pooled object (a raw `TcpStream`).
//! - [`ClickHouseConnectionManager`] — implements `deadpool::managed::Manager`,
//!   the trait required for custom pool backends.
//!
//! ## Design decisions
//!
//! ### Round-robin via `AtomicUsize`
//! Node selection uses a single `AtomicUsize` counter with `Ordering::Relaxed`.
//! `Relaxed` is safe here because the only invariant we need is that the counter
//! eventually increments — we don't need ordering guarantees relative to other
//! memory operations.  Using a stronger ordering (e.g. `SeqCst`) would add
//! unnecessary cache-coherence traffic across cores.
//!
//! ### Read-lock released before `.await`
//! The `RwLock` guard acquired in `create()` is explicitly dropped before the
//! `TcpStream::connect` await point.  Holding the guard across an async yield
//! point would block all writers (the health-checker) for the duration of the
//! TCP handshake — a correctness hazard under load.
//!
//! ### `recycle()` uses `peer_addr()` only
//! `peer_addr()` is a synchronous, zero-cost syscall that reads the kernel socket
//! state.  It returns `Err` as soon as the OS marks the socket as closed/reset.
//! We deliberately avoid sending a probe byte: doing so would require knowledge
//! of the ClickHouse wire protocol to avoid corrupting an in-flight query.
//! "Half-open" connections (firewall silently dropped) are surfaced immediately
//! by `copy_bidirectional` on first real read/write.

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use anyhow::Context;
use deadpool::managed::{self, Metrics, RecycleError, RecycleResult};
use tokio::net::TcpStream;

use crate::state::ClusterState;

// ---------------------------------------------------------------------------
// Pooled object
// ---------------------------------------------------------------------------

/// Newtype wrapper around a `TcpStream` so that `deadpool` can manage its
/// lifecycle (creation, recycling, destruction) through the `Manager` trait.
///
/// `pub` inner field allows `server.rs` to `DerefMut` into the raw stream for
/// use with `tokio::io::copy_bidirectional`.
pub struct ManagedTcpStream(pub TcpStream);

// Implement Deref/DerefMut so callers can treat an `Object<ClickHouseConnectionManager>`
// transparently as a `&mut TcpStream` without manually unwrapping the pool wrapper.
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

// ---------------------------------------------------------------------------
// Connection manager
// ---------------------------------------------------------------------------

/// `deadpool` connection manager for ClickHouse TCP connections.
///
/// Holds a reference to the shared [`ClusterState`] (so it always routes to
/// healthy replicas) and an atomic round-robin counter for node selection.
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

// ---------------------------------------------------------------------------
// deadpool::managed::Manager implementation
// ---------------------------------------------------------------------------

impl managed::Manager for ClickHouseConnectionManager {
    type Type  = ManagedTcpStream;
    type Error = anyhow::Error;

    // -----------------------------------------------------------------------
    // create() — open a fresh TCP connection to a healthy replica
    // -----------------------------------------------------------------------
    async fn create(&self) -> Result<ManagedTcpStream, anyhow::Error> {
        // --- Step 1: read the healthy node list and pick one ---
        //
        // We clone the chosen address and DROP the read-lock BEFORE entering
        // the `.await` below.  This is critical: holding a `tokio::sync::RwLock`
        // guard across an await point would stall the health-checker's write-lock
        // for the entire duration of the TCP handshake.
        let addr = {
            let nodes = self.state.healthy_nodes.read().await;

            if nodes.is_empty() {
                anyhow::bail!(
                    "No healthy ClickHouse replicas available — \
                     all nodes are currently unreachable"
                );
            }

            // Relaxed increment: we only need eventual uniqueness, not strict
            // happens-before ordering relative to other memory operations.
            let idx = self.counter.fetch_add(1, Ordering::Relaxed) % nodes.len();
            nodes[idx].clone()
            // read-lock guard drops here, before the await below
        };

        // --- Step 2: open the connection ---
        tracing::debug!(addr = %addr, "Opening new pooled connection");

        let stream = TcpStream::connect(&addr)
            .await
            .with_context(|| format!("failed to connect to ClickHouse node `{addr}`"))?;

        // Disable Nagle's algorithm for lower latency on small protocol frames.
        // ClickHouse sends many small packets during query execution; Nagle
        // batching would add up to 200ms of artificial delay.
        stream
            .set_nodelay(true)
            .context("failed to set TCP_NODELAY on backend stream")?;

        tracing::debug!(addr = %addr, "Pooled connection established");
        Ok(ManagedTcpStream(stream))
    }

    // -----------------------------------------------------------------------
    // recycle() — fast liveness check before handing connection to a caller
    // -----------------------------------------------------------------------
    async fn recycle(
        &self,
        conn: &mut ManagedTcpStream,
        _metrics: &Metrics,
    ) -> RecycleResult<anyhow::Error> {
        // `peer_addr()` is a zero-cost synchronous kernel call.
        // It returns Ok if the socket file descriptor is still open and associated
        // with a remote address; Err(ENOTCONN / EBADF) if the OS has already
        // closed or reset the connection.
        //
        // We do NOT send a probe byte here — that would require understanding the
        // ClickHouse binary protocol to avoid corrupting in-flight query state.
        match conn.0.peer_addr() {
            Ok(addr) => {
                tracing::trace!(addr = %addr, "Connection recycled successfully");
                Ok(())
            }
            Err(e) => {
                tracing::debug!(error = %e, "Stale connection detected during recycle — discarding");
                // RecycleError::Message tells deadpool to destroy this object
                // and call create() for the next caller.
                Err(RecycleError::Message(
                    format!("TCP socket no longer live: {e}").into(),
                ))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Pool type alias
// ---------------------------------------------------------------------------

/// Convenience alias so `server.rs` can refer to the pool without repeating
/// the full generic parameter.
pub type ClickHousePool = managed::Pool<ClickHouseConnectionManager>;

/// Build a `ClickHousePool` with sane defaults.
///
/// `max_size` caps the number of open backend sockets.  16 is a good starting
/// point for a proxy serving Kubernetes jobs: each job typically holds one
/// connection, and k8s job parallelism is usually in the single digits to low
/// tens.  Raise this if you see pool-exhaustion errors under load.
pub fn build_pool(state: Arc<ClusterState>, max_size: usize) -> anyhow::Result<ClickHousePool> {
    let mgr = ClickHouseConnectionManager::new(state);
    managed::Pool::builder(mgr)
        .max_size(max_size)
        .build()
        .context("failed to build ClickHouse connection pool")
}
