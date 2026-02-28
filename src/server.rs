//! # Module: server
//!
//! The TCP front-door for the Bifrost proxy.
//!
//! ## Responsibilities
//! - Bind a `TcpListener` on `0.0.0.0:9001`.
//! - Accept inbound connections from SOC Kubernetes jobs.
//! - For each connection, spawn an isolated Tokio task that:
//!     1. Pulls a healthy backend connection from the `deadpool` pool.
//!     2. Calls `Object::take()` to move the raw `ManagedTcpStream` out of
//!        the pool wrapper — intentionally skipping recycle for used connections.
//!     3. Delegates to the `ProtocolHandler` for optional handshake negotiation.
//!     4. Drives a zero-copy bidirectional pipe between client ↔ backend.
//!
//! ## Why `Object::take()` instead of `DerefMut`?
//! `intercept_handshake` takes `backend: TcpStream` by value so a future
//! `PostgresHandler` can wrap it in a `TlsStream` and return the upgraded type.
//! After that, the stream's bytes are "spent" — query traffic has flowed through
//! it — so returning it to the pool for reuse would be incorrect.  `Object::take()`
//! is deadpool's official API for exactly this pattern: move the object out and
//! let the pool create a fresh connection for the next caller.
//!
//! ## Zero-copy pipeline
//! `tokio::io::copy_bidirectional` uses the OS `splice(2)` syscall on Linux
//! when possible, bypassing userspace buffers entirely.  On other platforms it
//! falls back to a pair of 8 KiB read/write buffers — still zero allocation on
//! the hot path from copy_bidirectional's perspective.
//!
//! ## Error isolation
//! Per-connection errors are logged and swallowed; they never propagate to the
//! accept loop.  A single broken client cannot affect other in-flight sessions.

use std::sync::Arc;

use anyhow::Context;
use deadpool::managed::Object;
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
};
use tracing::{info, warn};

use crate::{
    pool::{ClickHouseConnectionManager, ClickHousePool, ManagedTcpStream},
    protocol::ProtocolHandler,
};

// ---------------------------------------------------------------------------
// run() — public entry point
// ---------------------------------------------------------------------------

/// Bind a `TcpListener` and accept connections indefinitely.
///
/// Returns only if `listener.accept()` fails at the OS level (e.g. EMFILE —
/// too many open file descriptors), which is unrecoverable.
pub async fn run(
    listener: TcpListener,
    pool:     ClickHousePool,
    handler:  Arc<dyn ProtocolHandler>,
) -> anyhow::Result<()> {
    info!(
        addr = %listener.local_addr()?,
        "Bifrost proxy listening"
    );

    loop {
        let (client_stream, peer_addr) = listener
            .accept()
            .await
            .context("accept() failed on the proxy listener")?;

        // Both `pool` and `handler` are cheaply cloneable:
        //   pool    — internally Arc-backed by deadpool
        //   handler — Arc<dyn ProtocolHandler>
        let pool    = pool.clone();
        let handler = handler.clone();

        tokio::spawn(async move {
            info!(%peer_addr, "Accepted inbound connection");

            match handle_connection(client_stream, pool, handler).await {
                Ok((c2b, b2c)) => info!(
                    %peer_addr,
                    client_to_backend = c2b,
                    backend_to_client = b2c,
                    "Connection closed cleanly"
                ),
                Err(e) => warn!(%peer_addr, error = %e, "Connection closed with error"),
            }
        });
    }
}

// ---------------------------------------------------------------------------
// handle_connection() — per-connection task body
// ---------------------------------------------------------------------------

/// Drive a single client ↔ backend proxy session.
///
/// Returns `(client_to_backend_bytes, backend_to_client_bytes)` on success.
async fn handle_connection(
    mut client: TcpStream,
    pool:       ClickHousePool,
    handler:    Arc<dyn ProtocolHandler>,
) -> anyhow::Result<(u64, u64)> {

    // ── Step 1: acquire a pooled backend connection ───────────────────────
    //
    // `pool.get()` recycles an idle connection via `recycle()` or opens a
    // fresh one via `create()`.  Fails fast if no healthy nodes are available.
    let backend_obj: Object<ClickHouseConnectionManager> = pool
        .get()
        .await
        .map_err(|e| anyhow::anyhow!("failed to acquire backend connection from pool: {e}"))?;

    // ── Step 2: extract the raw TcpStream from the pool object ───────────
    //
    // `Object::take()` moves the inner `ManagedTcpStream` out of the pool
    // wrapper.  deadpool marks the slot as "detached" — it will not attempt
    // to recycle this object.  A fresh connection is created for the next
    // caller that calls `pool.get()`.
    //
    // We intentionally bypass recycling here because:
    //   a) `intercept_handshake` may transform the stream (e.g. TLS upgrade).
    //   b) After `copy_bidirectional` completes, the stream state is exhausted.
    let managed: ManagedTcpStream = Object::take(backend_obj);
    let backend_stream: TcpStream = managed.0; // unwrap the newtype

    // ── Step 3: protocol handshake ────────────────────────────────────────
    //
    // ClickHousePassThrough: returns `backend_stream` immediately (no-op).
    // PostgresHandler: would parse StartupMessage, negotiate SSL, relay auth.
    let mut backend_stream = handler
        .intercept_handshake(&mut client, backend_stream)
        .await
        .context("protocol handshake failed")?;

    // ── Step 4: zero-copy bidirectional pipe ──────────────────────────────
    //
    // Drives two concurrent async copy loops:
    //   client → backend_stream  (SQL queries / commands)
    //   backend_stream → client  (result sets / responses)
    //
    // Returns when either side closes the connection or an error occurs.
    // On Linux, Tokio's copy_bidirectional leverages splice(2) for true
    // zero-copy data transfer through the kernel.
    let counts = copy_bidirectional(&mut client, &mut backend_stream)
        .await
        .context("bidirectional copy failed mid-session")?;

    Ok(counts)
}
