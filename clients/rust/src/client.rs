use crate::connection::Connection;
use crate::shards::{self, Topology};
use redis::{Cmd, ConnectionLike, IntoConnectionInfo, RedisResult, Value};
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

/// `redis::Client`, whose connections find the shard of a key.
#[derive(Debug, Clone)]
pub struct Client {
    pub(crate) plain: redis::Client,
    pub(crate) topology: Option<Arc<Topology>>,
}

impl Client {
    pub fn open<T: IntoConnectionInfo>(params: T) -> RedisResult<Client> {
        Ok(redis::Client::open(params)?.into())
    }

    pub fn get_connection(&self) -> RedisResult<Connection> {
        Ok(Connection::new(self.plain.get_connection()?, self))
    }

    pub fn get_connection_with_timeout(&self, timeout: Duration) -> RedisResult<Connection> {
        Ok(Connection::new(self.plain.get_connection_with_timeout(timeout)?, self))
    }

    /// Whether the shards are known, after asking for them if they are not. There is no need for it: a
    /// client finds them in the background, and does without until then.
    pub fn find_shards(&self) -> bool {
        self.topology.as_ref().is_some_and(|t| t.ask_now())
    }
}

impl From<redis::Client> for Client {
    fn from(plain: redis::Client) -> Client {
        let topology = shards::of(plain.get_connection_info());
        Client { plain, topology }
    }
}

/// All else is as in redis.
impl Deref for Client {
    type Target = redis::Client;
    fn deref(&self) -> &redis::Client {
        &self.plain
    }
}

impl ConnectionLike for Client {
    fn req_packed_command(&mut self, cmd: &[u8]) -> RedisResult<Value> {
        self.plain.req_packed_command(cmd)
    }
    fn req_packed_commands(&mut self, cmd: &[u8], offset: usize, count: usize) -> RedisResult<Vec<Value>> {
        self.plain.req_packed_commands(cmd, offset, count)
    }
    fn req_command(&mut self, cmd: &Cmd) -> RedisResult<Value> {
        self.plain.req_command(cmd)
    }
    fn get_db(&self) -> i64 {
        self.plain.get_db()
    }
    fn check_connection(&mut self) -> bool {
        self.plain.check_connection()
    }
    fn is_open(&self) -> bool {
        self.plain.is_open()
    }
}

#[cfg(feature = "r2d2")]
impl r2d2::ManageConnection for Client {
    type Connection = Connection;
    type Error = redis::RedisError;

    fn connect(&self) -> RedisResult<Connection> {
        self.get_connection()
    }
    fn is_valid(&self, conn: &mut Connection) -> RedisResult<()> {
        redis::cmd("PING").exec(conn)
    }
    fn has_broken(&self, conn: &mut Connection) -> bool {
        !conn.is_open()
    }
}

#[cfg(feature = "bb8")]
impl bb8::ManageConnection for Client {
    type Connection = crate::aio::MultiplexedConnection;
    type Error = redis::RedisError;

    async fn connect(&self) -> RedisResult<Self::Connection> {
        self.get_multiplexed_async_connection().await
    }
    async fn is_valid(&self, conn: &mut Self::Connection) -> RedisResult<()> {
        redis::cmd("PING").exec_async(conn).await
    }
    fn has_broken(&self, _: &mut Self::Connection) -> bool {
        false
    }
}
