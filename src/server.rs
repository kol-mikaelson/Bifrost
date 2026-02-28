//! TCP accept loop and per-connection proxy task.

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

/// Accept connections from `listener` and proxy them to the backend pool.
///
/// Returns only if `listener.accept()` fails at the OS level (e.g. EMFILE).
pub async fn run(
    listener: TcpListener,
    pool:     ClickHousePool,
    handler:  Arc<dyn ProtocolHandler>,
) -> anyhow::Result<()> {
    info!(addr = %listener.local_addr()?, "Bifrost proxy listening");

    loop {
        let (client_stream, peer_addr) = listener
            .accept()
            .await
            .context("accept() failed on the proxy listener")?;

        let pool    = pool.clone();
        let handler = handler.clone();

        tokio::spawn(async move {
            info!(%peer_addr, "accepted inbound connection");

            match handle_connection(client_stream, pool, handler).await {
                Ok((c2b, b2c)) => info!(
                    %peer_addr,
                    client_to_backend = c2b,
                    backend_to_client = b2c,
                    "connection closed cleanly"
                ),
                Err(e) => warn!(%peer_addr, error = %e, "connection closed with error"),
            }
        });
    }
}

/// Drive a single client ↔ backend proxy session.
///
/// Returns `(client_to_backend_bytes, backend_to_client_bytes)` on success.
async fn handle_connection(
    mut client: TcpStream,
    pool:       ClickHousePool,
    handler:    Arc<dyn ProtocolHandler>,
) -> anyhow::Result<(u64, u64)> {
    let backend_obj: Object<ClickHouseConnectionManager> = pool
        .get()
        .await
        .map_err(|e| anyhow::anyhow!("failed to acquire backend connection: {e}"))?;

    // `Object::take()` moves the stream out of the pool and marks the slot as
    // detached — the pool will open a fresh connection for the next caller.
    // We bypass recycling intentionally: after copy_bidirectional the stream
    // state is exhausted, and a protocol handler may have transformed it.
    let managed: ManagedTcpStream = Object::take(backend_obj);
    let backend_stream: TcpStream = managed.0;

    let mut backend_stream = handler
        .intercept_handshake(&mut client, backend_stream)
        .await
        .context("protocol handshake failed")?;

    let counts = copy_bidirectional(&mut client, &mut backend_stream)
        .await
        .context("bidirectional copy failed mid-session")?;

    Ok(counts)
}
