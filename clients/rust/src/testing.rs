//! A real server for tests, in place of an imitation of one.
//!
//! ```no_run
//! # use dreads_client as redis;
//! let server = redis::testing::Server::new(&[]).unwrap();
//! let mut con = server.client().get_connection().unwrap();
//! ```
//!
//! It is there in some 10 ms and nobody else reaches it: no TCP port, only a unix socket in a directory of
//! its own, which goes with it. It ends when it is dropped, and with this process, however that ends.

use crate::Client;
use std::io::{Error, ErrorKind, Read, Result, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};
use std::{env, fs, thread};

/// A dreads of one's own.
#[derive(Debug)]
pub struct Server {
    child: Child,
    dir: PathBuf,
}

/// The dreads to run: `$DREADS_BIN`, or the one in the `PATH`.
pub fn binary() -> Result<PathBuf> {
    if let Some(b) = env::var_os("DREADS_BIN") {
        return Ok(b.into());
    }
    let path = env::var_os("PATH").unwrap_or_default();
    env::split_paths(&path)
        .map(|d| d.join("dreads"))
        .find(|b| b.is_file())
        .ok_or_else(|| Error::new(ErrorKind::NotFound, "no dreads: put it in the PATH, or its path in DREADS_BIN"))
}

impl Server {
    /// An empty server, up when this returns. The options are those of its command line:
    /// `Server::new(&["--shards", "4"])`.
    pub fn new(options: &[&str]) -> Result<Server> {
        static N: AtomicU32 = AtomicU32::new(0);
        let bin = binary()?;
        // (short: the path of a unix socket has 107 bytes at most)
        let dir = loop {
            let n = N.fetch_add(1, Ordering::Relaxed);
            let dir = env::temp_dir().join(format!("dreads-{}-{n}", std::process::id()));
            match fs::create_dir(&dir) {
                Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                r => break r.map(|()| dir)?,
            }
        };
        let start = || {
            let log = fs::File::create(dir.join("log"))?;
            let mut c = Command::new(bin);
            c.args(["--port", "0", "--exit-with-stdin", "yes", "--dir"]).arg(&dir);
            c.arg("--unixsocket").arg(dir.join("s")).args(options);
            for (k, _) in env::vars_os() {
                // (options too, and not meant for this one)
                if k.to_string_lossy().starts_with("DREADS_") {
                    c.env_remove(k);
                }
            }
            c.stdin(Stdio::piped()).stdout(log.try_clone()?).stderr(log).spawn()
        };
        let child = start().inspect_err(|_| drop(fs::remove_dir_all(&dir)))?;
        let mut s = Server { child, dir };
        let end = Instant::now() + Duration::from_secs(10);
        while let Err(e) = s.ping() {
            if s.child.try_wait()?.is_some() || Instant::now() > end {
                return Err(Error::other(format!("dreads did not come up: {e}\n{}", s.log())));
            }
            thread::sleep(Duration::from_millis(1));
        }
        Ok(s)
    }

    fn ping(&self) -> Result<()> {
        let mut c = UnixStream::connect(self.path())?;
        c.set_read_timeout(Some(Duration::from_secs(1)))?;
        c.write_all(b"PING\r\n")?;
        // (whatever it says: with a password it is not PONG)
        c.read(&mut [0; 64]).map(drop)
    }

    /// Of its unix socket.
    pub fn path(&self) -> PathBuf {
        self.dir.join("s")
    }

    /// Where it keeps its files.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn url(&self) -> String {
        format!("redis+unix://{}", self.path().display())
    }

    /// A new client to this server.
    pub fn client(&self) -> Client {
        Client::open(redis::ConnectionAddr::Unix(self.path())).expect("a unix socket is always supported")
    }

    /// Empty again, scripts and functions too: cheaper than a new one for each test.
    pub fn flush(&self) -> redis::RedisResult<()> {
        let mut c = self.client().get_connection()?;
        redis::cmd("FLUSHALL").exec(&mut c)?;
        redis::cmd("SCRIPT").arg("FLUSH").exec(&mut c)?;
        redis::cmd("FUNCTION").arg("FLUSH").exec(&mut c)
    }

    /// What it has written so far.
    pub fn log(&self) -> String {
        fs::read(self.dir.join("log")).map(|b| String::from_utf8_lossy(&b).into_owned()).unwrap_or_default()
    }
}

/// Nothing of it stays.
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// Which of `shards` owns the key.
pub fn shard_of(key: &str, shards: usize) -> usize {
    crate::shards::shard(key.as_bytes(), shards)
}
