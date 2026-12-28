//! The [`redis`](https://docs.rs/redis) crate, for dreads and for Redis alike. Only `Cargo.toml` changes:
//!
//! ```toml
//! redis = { package = "dreads-client", version = "0.1" }
//! ```
//!
//! With a dreads that has a port for each shard (`--shards N --shard-port-base PORT`), a connection sends a
//! command about one key straight to the shard that owns it. The rest (several keys, pipelines,
//! transactions, pub/sub) goes by the usual port, where dreads finds the owner itself. (Keys of several
//! shards in one command are `CROSSSLOT` there, as in Redis Cluster: `{tags}` keep them together.) With a
//! Redis, a unix socket, TLS, or `DREADS_CLIENT_SMART=0` in the environment, it is redis and no more.
//!
//! `redis::testing`, with the feature of that name, has a real server for unit tests.

pub use ::redis::*;

mod client;
mod commands;
mod connection;
mod shards;

pub use client::Client;
pub use connection::Connection;

/// Those of `redis::aio`.
#[cfg(feature = "aio")]
pub mod aio {
    #[cfg(feature = "connection-manager")]
    pub use crate::multiplexed::ConnectionManager;
    pub use crate::multiplexed::MultiplexedConnection;
    pub use ::redis::aio::*;
}

#[cfg(feature = "aio")]
mod multiplexed;

#[cfg(all(feature = "testing", unix))]
pub mod testing;
