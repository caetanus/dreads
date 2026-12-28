use crate::client::Client;
use crate::shards::{gone, shard, way_of, Topology, Way};
use redis::aio::ConnectionLike;
use redis::{AsyncConnectionConfig, Cmd, ConnectionAddr, ConnectionInfo, Pipeline, RedisFuture, RedisResult, Value};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::OnceCell;

type Plain = redis::aio::MultiplexedConnection;

/// The connections to the shards, which clones of a connection have in common.
#[derive(Clone)]
struct Smart {
    topology: Arc<Topology>,
    info: Arc<ConnectionInfo>,
    config: AsyncConnectionConfig,
    /// All goes by the one connection: something was sent that is about that.
    one: Arc<AtomicBool>,
    set: Arc<Mutex<Arc<Set>>>,
}

struct Set {
    version: u64,
    shards: Vec<(ConnectionAddr, OnceCell<Plain>)>,
}

impl Smart {
    fn new(client: &Client, config: AsyncConnectionConfig) -> Option<Smart> {
        client.topology.as_ref().map(|t| Smart {
            topology: t.clone(),
            info: Arc::new(client.plain.get_connection_info().clone()),
            config,
            one: Default::default(),
            set: Arc::new(Mutex::new(Arc::new(Set { version: 0, shards: vec![] }))),
        })
    }

    fn set(&self, version: u64) -> Arc<Set> {
        let mut set = self.set.lock().unwrap_or_else(|e| e.into_inner());
        if set.version != version {
            let (version, addrs) = self.topology.addrs();
            *set = Arc::new(Set { version, shards: addrs.iter().map(|a| (a.clone(), OnceCell::new())).collect() });
        }
        set.clone()
    }

    /// The connection to the shard of the command, and the version it is of. None: as without shards.
    async fn of(&self, cmd: &Cmd) -> Option<(Plain, u64)> {
        if self.one.load(Ordering::Relaxed) {
            return None;
        }
        let key = match way_of(cmd) {
            Way::Key(key) => key,
            Way::State => {
                self.one.store(true, Ordering::Relaxed);
                return None;
            }
            Way::Other => return None,
        };
        let set = self.set(self.topology.check()?);
        if set.shards.is_empty() {
            return None;
        }
        let (addr, cell) = &set.shards[shard(key, set.shards.len())];
        let connect = || async {
            let client = self.topology.client(&self.info, addr)?;
            client.get_multiplexed_async_connection_with_config(&self.config).await
        };
        match cell.get_or_try_init(connect).await {
            Ok(c) => Some((c.clone(), set.version)),
            Err(_) => {
                self.topology.lost(set.version);
                None
            }
        }
    }

    fn pipeline(&self, p: &Pipeline) {
        // (the MULTI of a transaction is not among them)
        if !self.one.load(Ordering::Relaxed) && p.cmd_iter().any(|c| way_of(c) == Way::State) {
            self.one.store(true, Ordering::Relaxed);
        }
    }
}

macro_rules! connection {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone)]
        pub struct $name {
            plain: redis::aio::$name,
            smart: Option<Smart>,
            timeout: Option<Duration>,
        }

        impl $name {
            pub async fn send_packed_command(&mut self, cmd: &Cmd) -> RedisResult<Value> {
                if let Some(smart) = &self.smart {
                    if let Some((mut c, version)) = smart.of(cmd).await {
                        if let Some(t) = self.timeout {
                            c.set_response_timeout(t);
                        }
                        let r = c.send_packed_command(cmd).await;
                        if r.as_ref().is_err_and(gone) {
                            smart.topology.lost(version);
                        }
                        return r;
                    }
                }
                self.plain.send_packed_command(cmd).await
            }

            pub async fn send_packed_commands(
                &mut self,
                cmd: &Pipeline,
                offset: usize,
                count: usize,
            ) -> RedisResult<Vec<Value>> {
                if let Some(smart) = &self.smart {
                    smart.pipeline(cmd);
                }
                self.plain.send_packed_commands(cmd, offset, count).await
            }
        }

        impl ConnectionLike for $name {
            fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
                Box::pin(self.send_packed_command(cmd))
            }

            fn req_packed_commands<'a>(
                &'a mut self,
                cmd: &'a Pipeline,
                offset: usize,
                count: usize,
            ) -> RedisFuture<'a, Vec<Value>> {
                Box::pin(self.send_packed_commands(cmd, offset, count))
            }

            fn get_db(&self) -> i64 {
                self.plain.get_db()
            }
        }

        /// All else is as in redis.
        impl Deref for $name {
            type Target = redis::aio::$name;
            fn deref(&self) -> &Self::Target {
                &self.plain
            }
        }

        impl DerefMut for $name {
            fn deref_mut(&mut self) -> &mut Self::Target {
                &mut self.plain
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.plain.fmt(f)
            }
        }
    };
}

connection! {
    /// `redis::aio::MultiplexedConnection`, with one more to each shard that it has had something for.
    MultiplexedConnection
}

impl MultiplexedConnection {
    pub fn set_response_timeout(&mut self, timeout: Duration) {
        self.plain.set_response_timeout(timeout);
        self.timeout = Some(timeout);
    }
}

#[cfg(feature = "connection-manager")]
connection! {
    /// `redis::aio::ConnectionManager`, with one more connection to each shard that it has had something for.
    ConnectionManager
}

#[cfg(feature = "connection-manager")]
impl ConnectionManager {
    pub async fn new(client: Client) -> RedisResult<Self> {
        Self::new_with_config(client, Default::default()).await
    }

    pub async fn new_with_config(client: Client, config: redis::aio::ConnectionManagerConfig) -> RedisResult<Self> {
        client.get_connection_manager_with_config(config).await
    }

    pub fn new_lazy_with_config(client: Client, config: redis::aio::ConnectionManagerConfig) -> RedisResult<Self> {
        client.get_connection_manager_lazy(config)
    }

    fn of(plain: redis::aio::ConnectionManager, client: &Client, config: &redis::aio::ConnectionManagerConfig) -> Self {
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(config.connection_timeout())
            .set_response_timeout(config.response_timeout());
        ConnectionManager { plain, smart: Smart::new(client, config), timeout: None }
    }
}

impl Client {
    pub async fn get_multiplexed_async_connection(&self) -> RedisResult<MultiplexedConnection> {
        self.get_multiplexed_async_connection_with_config(&AsyncConnectionConfig::new()).await
    }

    pub async fn get_multiplexed_async_connection_with_config(
        &self,
        config: &AsyncConnectionConfig,
    ) -> RedisResult<MultiplexedConnection> {
        let plain = self.plain.get_multiplexed_async_connection_with_config(config).await?;
        Ok(MultiplexedConnection { plain, smart: Smart::new(self, config.clone()), timeout: None })
    }
}

#[cfg(feature = "connection-manager")]
impl Client {
    pub async fn get_connection_manager(&self) -> RedisResult<ConnectionManager> {
        self.get_connection_manager_with_config(Default::default()).await
    }

    pub fn get_connection_manager_lazy(
        &self,
        config: redis::aio::ConnectionManagerConfig,
    ) -> RedisResult<ConnectionManager> {
        let plain = self.plain.get_connection_manager_lazy(config.clone())?;
        Ok(ConnectionManager::of(plain, self, &config))
    }

    pub async fn get_connection_manager_with_config(
        &self,
        config: redis::aio::ConnectionManagerConfig,
    ) -> RedisResult<ConnectionManager> {
        let plain = self.plain.get_connection_manager_with_config(config.clone()).await?;
        Ok(ConnectionManager::of(plain, self, &config))
    }
}
