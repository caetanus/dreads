use crate::client::Client;
use crate::shards::{gone, shard, way_of, ways, Topology, Way};
use redis::{Cmd, ConnectionAddr, ConnectionInfo, ConnectionLike, RedisResult, Value};
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// `redis::Connection`, with one more to each shard that it has had something for.
pub struct Connection {
    plain: redis::Connection,
    smart: Option<Smart>,
}

struct Smart {
    topology: Arc<Topology>,
    info: ConnectionInfo,
    version: u64,
    addrs: Arc<[ConnectionAddr]>,
    shards: Vec<Option<redis::Connection>>,
    timeouts: Mutex<[Option<Duration>; 2]>, // of reads, of writes
}

impl Connection {
    pub(crate) fn new(plain: redis::Connection, client: &Client) -> Connection {
        let smart = client.topology.as_ref().map(|t| Smart {
            topology: t.clone(),
            info: client.plain.get_connection_info().clone(),
            version: 0,
            addrs: Arc::new([]),
            shards: vec![],
            timeouts: Mutex::new([None; 2]),
        });
        Connection { plain, smart }
    }

    /// What is sent so is out of sight here: from now on all goes by this one connection.
    pub fn send_packed_command(&mut self, cmd: &[u8]) -> RedisResult<()> {
        self.smart = None;
        self.plain.send_packed_command(cmd)
    }

    pub fn recv_response(&mut self) -> RedisResult<Value> {
        self.plain.recv_response()
    }

    pub fn as_pubsub(&mut self) -> redis::PubSub<'_> {
        self.plain.as_pubsub()
    }

    pub fn set_push_sender(&mut self, sender: std::sync::mpsc::Sender<redis::PushInfo>) {
        self.plain.set_push_sender(sender)
    }

    pub fn set_read_timeout(&self, dur: Option<Duration>) -> RedisResult<()> {
        self.plain.set_read_timeout(dur)?;
        self.set(0, dur, redis::Connection::set_read_timeout)
    }

    pub fn set_write_timeout(&self, dur: Option<Duration>) -> RedisResult<()> {
        self.plain.set_write_timeout(dur)?;
        self.set(1, dur, redis::Connection::set_write_timeout)
    }

    fn set(
        &self,
        which: usize,
        dur: Option<Duration>,
        f: fn(&redis::Connection, Option<Duration>) -> RedisResult<()>,
    ) -> RedisResult<()> {
        if let Some(s) = &self.smart {
            s.timeouts.lock().unwrap_or_else(|e| e.into_inner())[which] = dur;
            s.shards.iter().flatten().try_for_each(|c| f(c, dur))?;
        }
        Ok(())
    }

    /// By the way that is right for it.
    fn send(&mut self, way: Way, f: impl Fn(&mut redis::Connection) -> RedisResult<Value>) -> RedisResult<Value> {
        let Some(smart) = &mut self.smart else { return f(&mut self.plain) };
        let key = match way {
            Way::Key(key) => key,
            Way::State => {
                self.smart = None;
                return f(&mut self.plain);
            }
            Way::Other => return f(&mut self.plain),
        };
        let Some(c) = smart.of(key) else { return f(&mut self.plain) };
        let r = f(c);
        if let Err(e) = &r {
            if gone(e) {
                smart.topology.lost(smart.version);
                // most likely the server is gone, and is_open is to say so
                self.plain.check_connection();
            }
        }
        r
    }
}

impl Smart {
    /// The connection to the shard of the key. None: as without shards.
    fn of(&mut self, key: &[u8]) -> Option<&mut redis::Connection> {
        let version = self.topology.check()?;
        if version != self.version {
            (self.version, self.addrs) = self.topology.addrs();
            self.shards = self.addrs.iter().map(|_| None).collect();
        }
        if self.addrs.is_empty() {
            return None;
        }
        let i = shard(key, self.addrs.len());
        if !self.shards[i].as_ref().is_some_and(|c| c.is_open()) {
            match self.connect(i) {
                Ok(c) => self.shards[i] = Some(c),
                Err(_) => {
                    self.topology.lost(self.version);
                    return None;
                }
            }
        }
        self.shards[i].as_mut()
    }

    fn connect(&self, i: usize) -> RedisResult<redis::Connection> {
        let client = self.topology.client(&self.info, &self.addrs[i])?;
        let c = client.get_connection_with_timeout(Duration::from_secs(1))?;
        let [read, write] = *self.timeouts.lock().unwrap_or_else(|e| e.into_inner());
        c.set_read_timeout(read)?;
        c.set_write_timeout(write)?;
        Ok(c)
    }
}

/// All else is as in redis.
impl Deref for Connection {
    type Target = redis::Connection;
    fn deref(&self) -> &redis::Connection {
        &self.plain
    }
}

impl ConnectionLike for Connection {
    fn req_command(&mut self, cmd: &Cmd) -> RedisResult<Value> {
        self.send(way_of(cmd), |c| c.req_command(cmd))
    }

    fn req_packed_command(&mut self, cmd: &[u8]) -> RedisResult<Value> {
        let way = ways(cmd).pop().unwrap_or(Way::State);
        self.send(way, |c| c.req_packed_command(cmd))
    }

    fn req_packed_commands(&mut self, cmd: &[u8], offset: usize, count: usize) -> RedisResult<Vec<Value>> {
        // (MULTI is the one of a transaction, which ends with it)
        if self.smart.is_some() && offset == 0 && ways(cmd).contains(&Way::State) {
            self.smart = None;
        }
        self.plain.req_packed_commands(cmd, offset, count)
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

    fn supports_pipelining(&self) -> bool {
        self.plain.supports_pipelining()
    }
}

impl redis::HotkeysCommands for Connection {}

impl redis::PubSubCommands for Connection {
    fn subscribe<C, F, U>(&mut self, channels: C, f: F) -> RedisResult<U>
    where
        F: FnMut(redis::Msg) -> redis::ControlFlow<U>,
        C: redis::ToRedisArgs,
    {
        self.plain.subscribe(channels, f)
    }

    fn psubscribe<P, F, U>(&mut self, patterns: P, f: F) -> RedisResult<U>
    where
        F: FnMut(redis::Msg) -> redis::ControlFlow<U>,
        P: redis::ToRedisArgs,
    {
        self.plain.psubscribe(patterns, f)
    }
}
