//! # Module: protocol
//!
//! Defines the `ProtocolHandler` trait that decouples connection handshake logic
//! from the TCP acceptor loop in `server.rs`.
//!
//! ## Extension point
//! The trait is the single seam where a future `PostgresHandler` (or a
//! `MySQLHandler`) would live.  `server.rs` depends only on the trait, never on
//! a concrete handler, so adding a new database protocol requires zero changes
//! to the acceptor or proxy-pipe code.
//!
//! ## Dynamic dispatch & async-trait
//! `server.rs` stores the handler as `Arc<dyn ProtocolHandler>` so that the
//! concrete handler type can be chosen at runtime (config file, CLI flag).
//! Native AFIT (`-> impl Future`) is NOT dyn-compatible — Rust cannot build a
//! vtable for a method that returns an opaque type.  We therefore use the
//! `async-trait` proc-macro, which rewrites `async fn` into:
//!   `fn intercept_handshake(...) -> Pin<Box<dyn Future<...> + Send>>`
//! This IS dyn-compatible and incurs one heap allocation per connection (not
//! per byte), which is negligible compared to the TCP handshake cost.

use anyhow::Result;
use async_trait::async_trait;
use tokio::net::TcpStream;

// ---------------------------------------------------------------------------
// ProtocolHandler trait
// ---------------------------------------------------------------------------

/// A hook called **once per inbound connection**, between accepting the client
/// socket and starting the bidirectional proxy pipe.
///
/// ## Contract
/// - `client`:  the inbound `TcpStream` from the SOC job.  Implementations
///              may read from or write to it to perform handshake negotiation.
/// - `backend`: a fresh `TcpStream` taken from the connection pool.
///              Implementations may upgrade it (e.g. TLS wrap) before returning.
/// - Returns the (possibly transformed) backend stream, ready for
///   `copy_bidirectional`.
///
/// ## Why `#[async_trait]` and not native AFIT?
/// `Arc<dyn ProtocolHandler>` requires the trait to be dyn-compatible.  Native
/// AFIT (`-> impl Future`) is NOT dyn-compatible because the vtable cannot hold
/// an opaque return type.  `async-trait` rewrites the method to return
/// `Pin<Box<dyn Future + Send + 'async_trait>>`, which IS dyn-compatible.
/// The cost is one `Box` allocation per connection — far below the noise floor.
#[async_trait]
pub trait ProtocolHandler: Send + Sync {
    /// Intercept and (optionally) negotiate the protocol handshake.
    async fn intercept_handshake(
        &self,
        client:  &mut TcpStream,
        backend: TcpStream,
    ) -> Result<TcpStream>;
}

// ---------------------------------------------------------------------------
// ClickHousePassThrough — the no-op implementation
// ---------------------------------------------------------------------------

/// A pass-through `ProtocolHandler` for ClickHouse.
///
/// ClickHouse's native binary protocol does not require the *proxy* to perform
/// any up-front handshake — the client and server negotiate directly once the
/// pipe is open.  This handler therefore returns the backend stream immediately
/// without reading or writing any bytes.
pub struct ClickHousePassThrough;

#[async_trait]
impl ProtocolHandler for ClickHousePassThrough {
    async fn intercept_handshake(
        &self,
        _client: &mut TcpStream,
        backend: TcpStream,
    ) -> Result<TcpStream> {
        // ── ClickHouse pass-through ───────────────────────────────────────
        // No proxy-level handshake needed.  The ClickHouse binary protocol
        // (port 9000) begins with the client sending a Hello packet; the
        // server responds in kind.  Both sides negotiate directly — the proxy
        // does not need to inspect or modify these packets.
        //
        // ── FUTURE: PostgresHandler ──────────────────────────────────────
        //
        // A PostgresHandler implementation would do the following here:
        //
        // STEP 1 — Read the client StartupMessage
        //   The Postgres wire protocol (§53.1) begins with a 4-byte
        //   big-endian length prefix followed by the StartupMessage body.
        //
        //   ```
        //   let mut len_buf = [0u8; 4];
        //   client.read_exact(&mut len_buf).await?;
        //   let msg_len = u32::from_be_bytes(len_buf) as usize - 4;
        //   let mut body = vec![0u8; msg_len];
        //   client.read_exact(&mut body).await?;
        //   ```
        //
        // STEP 2 — Parse the StartupMessage
        //   Extract null-terminated key=value pairs to read:
        //     - "user"             → authenticate / authorise
        //     - "database"         → route to the correct shard/replica
        //     - "application_name" → surface in pg_stat_activity
        //
        // STEP 3 — Optional: SSL negotiation with the backend
        //   If the backend requires TLS:
        //   ```
        //   let ssl_request = [0x00, 0x00, 0x00, 0x08,   // length = 8
        //                      0x04, 0xd2, 0x16, 0x2f];  // SSLRequest magic
        //   backend.write_all(&ssl_request).await?;
        //   let mut response = [0u8; 1];
        //   backend.read_exact(&mut response).await?;
        //   if response[0] == b'S' {
        //       backend = upgrade_to_tls(backend, server_name).await?;
        //   }
        //   ```
        //
        // STEP 4 — Forward StartupMessage to backend & relay auth exchange
        //   Write the 4-byte length header + body to the backend, then relay
        //   all subsequent Auth packets back to the client (AuthenticationOk,
        //   ParameterStatus, BackendKeyData, ReadyForQuery) before handing
        //   the stream to copy_bidirectional.
        //
        // STEP 5 — Return the (possibly TLS-wrapped) backend stream
        //   At that point copy_bidirectional takes over for query traffic.

        Ok(backend)
    }
}
