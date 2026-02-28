//! Protocol handler trait and built-in implementations.
//!
//! The [`ProtocolHandler`] trait is the seam where database-specific handshake
//! logic lives, keeping `server.rs` protocol-agnostic.

use anyhow::Result;
use async_trait::async_trait;
use tokio::net::TcpStream;

/// Called once per inbound connection, between accepting the client socket
/// and starting the bidirectional proxy pipe.
///
/// Implementations may read/write `client` for handshake negotiation and may
/// transform `backend` (e.g. TLS upgrade) before returning it.
///
/// Uses `#[async_trait]` to remain `dyn`-compatible: native AFIT is not
/// object-safe because vtables cannot hold opaque return types.
#[async_trait]
pub trait ProtocolHandler: Send + Sync {
    async fn intercept_handshake(
        &self,
        client:  &mut TcpStream,
        backend: TcpStream,
    ) -> Result<TcpStream>;
}

/// Pass-through handler for ClickHouse.
///
/// The ClickHouse native protocol (port 9000) negotiates directly between
/// client and server, so no proxy-level handshake is needed.
///
/// To add PostgreSQL support, implement `ProtocolHandler` in a `PostgresHandler`
/// struct that reads the `StartupMessage`, optionally negotiates SSL with the
/// backend, and relays the auth exchange before returning the stream.
pub struct ClickHousePassThrough;

#[async_trait]
impl ProtocolHandler for ClickHousePassThrough {
    async fn intercept_handshake(
        &self,
        _client: &mut TcpStream,
        backend: TcpStream,
    ) -> Result<TcpStream> {
        Ok(backend)
    }
}
