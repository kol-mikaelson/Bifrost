# Bifrost

An async, high-performance TCP proxy for ClickHouse with automatic failover.

Bifrost sits between your application clients and a cluster of ClickHouse replicas. It continuously health-checks every node and routes new connections only to healthy replicas, providing transparent failover without any changes to client code.

## Features

- **Automatic failover** — unhealthy nodes are removed from the routing pool within 5 seconds and re-added once they recover.
- **Connection pooling** — backed by [`deadpool`](https://crates.io/crates/deadpool); configurable pool size, connection recycling via fast `peer_addr()` liveness checks.
- **Round-robin load balancing** — new backend connections are distributed across healthy replicas using a lock-free atomic counter.
- **Zero-copy data transfer** — uses `tokio::io::copy_bidirectional`, which leverages `splice(2)` on Linux to avoid userspace copies.
- **Extensible protocol layer** — a `ProtocolHandler` trait decouples handshake logic from the proxy pipe; a future `PostgresHandler` requires zero changes to the core.

## Architecture

```
Client (SOC job)
      │  TCP :9001
      ▼
┌─────────────┐
│   server.rs │  Accept loop — spawns one task per connection
└──────┬──────┘
       │
       ▼
┌─────────────┐     ┌────────────────────────────────────────┐
│   pool.rs   │────▶│ ClickHouse node1:9000 / node2 / node3  │
│  (deadpool) │     └────────────────────────────────────────┘
└─────────────┘
       ▲
┌─────────────┐
│   state.rs  │  Health checker — probes all nodes every 5 s
└─────────────┘
       +
┌──────────────┐
│ protocol.rs  │  ProtocolHandler trait (ClickHousePassThrough by default)
└──────────────┘
```

## Getting Started

### Prerequisites

- Rust 1.85+ (edition 2024)
- Reachable ClickHouse nodes on TCP port 9000

### Build

```bash
cargo build --release
```

### Run

```bash
# Default log level: bifrost=info
./target/release/bifrost

# Debug logging
RUST_LOG=bifrost=debug ./target/release/bifrost
```

The proxy listens on `0.0.0.0:9001` by default.

### Configuration

Configuration is currently compile-time constants in `src/main.rs`:

| Constant             | Default                                    | Description                     |
|----------------------|--------------------------------------------|---------------------------------|
| `CLICKHOUSE_NODES`   | `["node1:9000","node2:9000","node3:9000"]` | Replica addresses               |
| `PROXY_LISTEN_ADDR`  | `0.0.0.0:9001`                             | Inbound listener address        |
| `POOL_MAX_SIZE`      | `16`                                       | Maximum pooled backend sockets  |

### Connecting clients

Point your ClickHouse client at `<proxy-host>:9001` instead of a replica directly. No other changes are required.

## Running Tests

```bash
cargo test
```

## Module Overview

| Module        | Responsibility                                                          |
|---------------|-------------------------------------------------------------------------|
| `state.rs`    | `ClusterState` + background health-checker task                        |
| `pool.rs`     | `deadpool` manager — creates and recycles backend `TcpStream`s         |
| `server.rs`   | TCP accept loop + per-connection proxy task                             |
| `protocol.rs` | `ProtocolHandler` trait + `ClickHousePassThrough` (no-op) impl         |

## Extending to PostgreSQL

1. Add a `PostgresHandler` struct implementing `ProtocolHandler` in `protocol.rs`.
2. In `main.rs`, replace `ClickHousePassThrough` with `PostgresHandler`.
3. No other files need to change.

The `protocol.rs` source contains a detailed commented sketch of the Postgres startup/SSL handshake sequence for reference.

## License

MIT
