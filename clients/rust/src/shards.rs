//! Where the shards of a server listen, and which of them owns a key.

use crate::commands::ONE_KEY;
use redis::{Arg, Cmd, ConnectionAddr, ConnectionInfo, FromRedisValue, RedisError, RedisResult};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::{Duration, Instant};

const SLOTS: usize = 16384;
/// Until a server that has no shards to offer is asked again.
const AGAIN: Duration = Duration::from_secs(60);
/// Until one that was not there is.
const SOON: Duration = Duration::from_secs(1);
/// For one that does not answer. Only the thread that asks waits.
const WAIT: Duration = Duration::from_secs(1);

static CRC: [u16; 256] = {
    let mut t = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = (i as u16) << 8;
        let mut bit = 0;
        while bit < 8 {
            c = if c & 0x8000 != 0 { c << 1 ^ 0x1021 } else { c << 1 };
            bit += 1;
        }
        t[i] = c;
        i += 1;
    }
    t
};

/// CRC16 (XMODEM) of the key, or of what is in its first `{}`, modulo 16384.
fn slot(key: &[u8]) -> usize {
    let mut key = key;
    if let Some(a) = key.iter().position(|&c| c == b'{') {
        if let Some(n) = key[a + 1..].iter().position(|&c| c == b'}') {
            if n > 0 {
                key = &key[a + 1..a + 1 + n];
            }
        }
    }
    let crc = key.iter().fold(0u16, |c, &b| c << 8 ^ CRC[usize::from((c >> 8) as u8 ^ b)]);
    usize::from(crc) % SLOTS
}

pub(crate) fn shard(key: &[u8], shards: usize) -> usize {
    (slot(key) / (SLOTS / shards)).min(shards - 1)
}

/// What a command means for a connection.
#[derive(Debug, PartialEq)]
pub(crate) enum Way<'a> {
    /// It is about this key only.
    Key(&'a [u8]),
    /// It changes what the connection is: all that comes after it belongs there.
    State,
    Other,
}

pub(crate) fn way<'a>(name: &[u8], first: Option<&'a [u8]>) -> Way<'a> {
    let mut b = [0u8; 24];
    let Some(name_) = b.get_mut(..name.len()) else { return Way::Other };
    name_.copy_from_slice(name);
    name_.make_ascii_uppercase();
    match (&*name_, first) {
        (b"SELECT" | b"MULTI" | b"AUTH" | b"HELLO" | b"RESET", _) => Way::State,
        (b"CLIENT", Some(what)) => {
            let state: [&[u8]; 5] = [b"REPLY", b"TRACKING", b"CACHING", b"NO-TOUCH", b"NO-EVICT"];
            if state.iter().any(|s| s.eq_ignore_ascii_case(what)) {
                Way::State
            } else {
                Way::Other
            }
        }
        (n, Some(key)) if ONE_KEY.binary_search_by(|x| x.as_bytes().cmp(n)).is_ok() => Way::Key(key),
        _ => Way::Other,
    }
}

pub(crate) fn way_of(cmd: &Cmd) -> Way<'_> {
    let mut a = cmd.args_iter().map(|x| match x {
        Arg::Simple(x) => Some(x),
        _ => None,
    });
    match a.next() {
        Some(Some(name)) => way(name, a.next().flatten()),
        _ => Way::Other,
    }
}

/// The commands of a buffer as it is sent. What is not understood ends it.
pub(crate) fn ways(mut b: &[u8]) -> Vec<Way<'_>> {
    fn number(b: &mut &[u8], sign: u8) -> Option<usize> {
        let end = b.iter().position(|&c| c == b'\r')?;
        let n = std::str::from_utf8(b.get(1..end)?).ok()?.parse().ok()?;
        (b[0] == sign).then_some(())?;
        *b = b.get(end + 2..)?;
        Some(n)
    }
    fn one<'a>(b: &mut &'a [u8]) -> Option<Way<'a>> {
        let (mut name, mut first) = (None, None);
        for i in 0..number(b, b'*')? {
            let n = number(b, b'$')?;
            let whole: &'a [u8] = b;
            match i {
                0 => name = whole.get(..n),
                1 => first = whole.get(..n),
                _ => {}
            }
            *b = whole.get(n + 2..)?;
        }
        Some(way(name?, first))
    }
    std::iter::from_fn(|| one(&mut b)).collect()
}

/// What is known of the server at one address. Found out in a thread of its own: until then, and wherever
/// anything is not as expected, there are no shards, and a connection goes on without them.
#[derive(Debug)]
pub(crate) struct Topology {
    info: ConnectionInfo,
    known: AtomicBool,
    /// Changes with what is known.
    version: AtomicU64,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    addrs: Arc<[ConnectionAddr]>,
    due: Option<Instant>,
}

type Who = (String, u16, Option<String>, Option<String>);
static KNOWN: LazyLock<Mutex<HashMap<Who, Arc<Topology>>>> = LazyLock::new(Default::default);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The one for a server. None where shards cannot be used: no TCP, or TLS.
pub(crate) fn of(info: &ConnectionInfo) -> Option<Arc<Topology>> {
    let ConnectionAddr::Tcp(host, port) = info.addr() else { return None };
    if std::env::var_os("DREADS_CLIENT_SMART").is_some_and(|x| x == "0") {
        return None;
    }
    let r = info.redis_settings();
    let who = (host.clone(), *port, r.username().map(str::to_owned), r.password().map(str::to_owned));
    let new = || {
        Arc::new(Topology {
            info: info.clone(),
            known: AtomicBool::new(false),
            version: AtomicU64::new(1),
            state: Mutex::new(State { addrs: Arc::new([]), due: None }),
        })
    };
    Some(lock(&KNOWN).entry(who).or_insert_with(new).clone())
}

impl Topology {
    /// The version of what is known, if that is any shards. If not, asks for them when it is time to, and
    /// returns at once.
    pub(crate) fn check(self: &Arc<Self>) -> Option<u64> {
        if self.known.load(Ordering::Acquire) {
            return Some(self.version.load(Ordering::Acquire));
        }
        {
            let mut s = self.state.try_lock().ok()?;
            let now = Instant::now();
            if s.due.is_some_and(|d| now < d) {
                return None;
            }
            s.due = Some(now + AGAIN);
        }
        let me = self.clone();
        // (no thread to be had: without shards)
        let _ = std::thread::Builder::new().name("dreads-shards".into()).spawn(move || me.ask());
        None
    }

    pub(crate) fn ask_now(self: &Arc<Self>) -> bool {
        if !self.known.load(Ordering::Acquire) {
            self.ask();
        }
        self.known.load(Ordering::Acquire)
    }

    pub(crate) fn addrs(&self) -> (u64, Arc<[ConnectionAddr]>) {
        let s = lock(&self.state);
        (self.version.load(Ordering::Acquire), s.addrs.clone())
    }

    /// A shard was not there: the server may have been restarted with others.
    pub(crate) fn lost(&self, version: u64) {
        let mut s = lock(&self.state);
        if self.version.load(Ordering::Acquire) == version {
            self.version.store(version + 1, Ordering::Release);
            self.known.store(false, Ordering::Release);
            s.addrs = Arc::new([]);
            s.due = None;
        }
    }

    fn ask(&self) {
        match self.find() {
            Ok(Some(addrs)) => {
                let mut s = lock(&self.state);
                s.addrs = addrs.into();
                self.version.fetch_add(1, Ordering::AcqRel);
                self.known.store(true, Ordering::Release);
            }
            Ok(None) => {}
            Err(e) if e.is_io_error() => lock(&self.state).due = Some(Instant::now() + SOON),
            Err(_) => {} // not a dreads, or not allowed to ask: all the same
        }
    }

    fn find(&self) -> RedisResult<Option<Vec<ConnectionAddr>>> {
        let Some((id, told)) = self.ask_one(self.info.addr().clone())? else { return Ok(None) };
        let mut addrs = Vec::new();
        for x in &told {
            let Some((host, port)) = x.rsplit_once(':') else { return Ok(None) };
            let Ok(port) = port.parse() else { return Ok(None) };
            addrs.push(ConnectionAddr::Tcp(host.trim_matches(['[', ']']).to_owned(), port));
        }
        // behind a port mapping they may be out of reach, or be another's
        for a in &addrs {
            if self.ask_one(a.clone())?.is_none_or(|x| x.0 != id) {
                return Ok(None);
            }
        }
        Ok((addrs.len() > 1).then_some(addrs))
    }

    /// The id of the server there, and the addresses of its shards.
    fn ask_one(&self, addr: ConnectionAddr) -> RedisResult<Option<(String, Vec<String>)>> {
        let c = redis::Client::open(self.info.clone().set_addr(addr))?;
        let mut c = c.get_connection_with_timeout(WAIT)?;
        c.set_read_timeout(Some(WAIT))?;
        c.set_write_timeout(Some(WAIT))?;
        let mut a: HashMap<String, redis::Value> = redis::cmd("DREADS").arg("SHARDS").query(&mut c)?;
        let mut take = |k| a.remove(k).unwrap_or(redis::Value::Nil);
        if Option::<usize>::from_redis_value(take("slots"))? != Some(SLOTS) {
            return Ok(None);
        }
        Ok(Some((String::from_redis_value(take("id"))?, Vec::from_redis_value(take("shards"))?)))
    }

    pub(crate) fn client(&self, info: &ConnectionInfo, addr: &ConnectionAddr) -> RedisResult<redis::Client> {
        redis::Client::open(info.clone().set_addr(addr.clone()))
    }
}

/// Whether the connection it came from is of no more use.
pub(crate) fn gone(e: &RedisError) -> bool {
    e.is_io_error() && !e.is_timeout()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slots() {
        for (k, s) in
            [("123456789", 12739), ("foo", 12182), ("{foo}bar", 12182), ("a{foo}{b}", 12182), ("{}a", slot(b"{}a"))]
        {
            assert_eq!(slot(k.as_bytes()), s, "{k}");
        }
        assert_ne!(slot(b"{}a"), slot(b"{}b"));
        assert!(ONE_KEY.is_sorted());
        assert_eq!((shard(b"foo", 1), shard(b"foo", 3), shard(b"foo", 4)), (0, 2, 2));
    }

    #[test]
    fn what_is_sent() {
        let get = redis::cmd("get").arg("k").arg(1).clone();
        assert_eq!(way_of(&get), Way::Key(b"k"));
        assert_eq!(way_of(redis::cmd("Client").arg("reply").arg("off")), Way::State);
        assert_eq!(way_of(redis::cmd("CLIENT").arg("ID")), Way::Other);
        assert_eq!(way_of(&redis::cmd("GET")), Way::Other);
        assert_eq!(way(&[b'a'; 99], None), Way::Other);
        let mut p = redis::pipe();
        p.atomic().set("a", "\r\n*1\r\n$5\r\nMULTI").cmd("DEL").arg("x").arg("y");
        let b = p.get_packed_pipeline();
        assert_eq!(ways(&b), [Way::State, Way::Key(b"a"), Way::Other, Way::Other]);
        for n in 0..b.len() {
            assert!(ways(&b[..n]).len() < 4);
        }
        assert_eq!(ways(b"PING\r\n"), []);
    }
}
