//! `DREADS_BIN`: the server. `REDIS_URL`: a Redis (or other) to try the same on; its database is emptied.

use dreads_client as redis;
use redis::testing::{shard_of, Server};
use redis::{AsyncCommands, Client, Commands, ConnectionLike, ErrorKind, RedisResult};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;
use std::{env, fs, thread};

const SHARDS: usize = 4;

/// `n` in a row, below those that the system gives out by itself.
fn free_ports(n: u16) -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    loop {
        let base = 24000 + (std::process::id() % 6000) as u16 + NEXT.fetch_add(n, Ordering::Relaxed) % 2000;
        if (0..n).all(|i| TcpListener::bind(("127.0.0.1", base + i)).is_ok()) {
            return base;
        }
    }
}

fn on(port: u16, more: &[&str]) -> Server {
    let (p, base, n) = (port.to_string(), (port + 1).to_string(), SHARDS.to_string());
    let s = Server::new(&[&["--port", &p, "--shards", &n, "--shard-port-base", &base], more].concat()).unwrap();
    for i in 0..SHARDS as u16 {
        // the first answers a moment before the last is there
        while TcpStream::connect(("127.0.0.1", port + 1 + i)).is_err() {
            thread::sleep(Duration::from_millis(1));
        }
    }
    s
}

fn sharded(more: &[&str]) -> (Server, u16) {
    let port = free_ports(SHARDS as u16 + 1);
    (on(port, more), port)
}

fn client(port: u16) -> Client {
    Client::open(("127.0.0.1", port)).unwrap()
}

fn smart(port: u16) -> Client {
    let c = client(port);
    assert!(c.find_shards());
    c
}

/// How many connections there are to each shard's own address, by what the server says.
fn arrived(port: u16) -> [usize; SHARDS] {
    std::array::from_fn(|i| {
        let port = port + 1 + i as u16; // (a shard lists its own)
        let mut c = client(port).get_connection().unwrap();
        let l: String = redis::cmd("CLIENT").arg("LIST").query(&mut c).unwrap();
        l.matches(&format!(":{port} ")).count() - 1
    })
}

fn the_same(client: &Client) -> RedisResult<()> {
    let mut c = client.get_connection()?;
    redis::cmd("FLUSHDB").exec(&mut c)?;
    assert_eq!(c.set::<_, _, String>("a", 1)?, "OK");
    assert_eq!(c.incr::<_, _, i64>("a", 1)?, 2);
    assert_eq!(c.get::<_, Option<String>>("none")?, None);
    assert_eq!(c.hset_multiple::<_, _, _, ()>("h", &[("x", 1), ("y", 2)])?, ());
    assert_eq!(c.hget::<_, _, i32>("h", "y")?, 2);
    assert_eq!(c.rpush::<_, _, i32>("l", &[1, 2, 3])?, 3);
    assert_eq!(c.blpop::<_, (String, i32)>("l", 1.0)?.1, 1);
    c.mset::<_, _, ()>(&[("{m}1", 1), ("{m}2", 2)])?;
    assert_eq!(c.mget::<_, Vec<Option<i32>>>(&["{m}1", "{m}2", "{m}3"])?, [Some(1), Some(2), None]);
    assert_eq!(c.scan_match::<_, String>("{m}*")?.count(), 2);
    let (n,): (i32,) = redis::pipe().atomic().set("p", 1).ignore().incr("p", 1).query(&mut c)?;
    assert_eq!(n, 2);
    let (a, b): (i32, i32) = redis::pipe().get("a").get("p").query(&mut c)?;
    assert_eq!((a, b), (2, 2));
    let (n,): (i32,) = redis::transaction(&mut c, &["p"], |c, p| {
        let n: i32 = c.get("p")?;
        p.set("p", n + 1).ignore().get("p").query(c)
    })?;
    assert_eq!(n, 3);
    let v: Vec<String> = redis::Script::new("return {KEYS[1], ARGV[1]}").key("k").arg("v").invoke(&mut c)?;
    assert_eq!(v, ["k", "v"]);
    let e = c.lpush::<_, _, ()>("a", 1).unwrap_err();
    assert_eq!(e.code(), Some("WRONGTYPE"));
    let mut other = client.get_connection()?;
    let mut s = other.as_pubsub();
    s.subscribe("ch")?;
    assert_eq!(c.publish::<_, _, i32>("ch", "hi")?, 1);
    assert_eq!(s.get_message()?.get_payload::<String>()?, "hi");
    Ok(())
}

async fn the_same_async(c: &mut (impl AsyncCommands + Clone)) -> RedisResult<()> {
    redis::cmd("FLUSHDB").exec_async(c).await?;
    assert_eq!(c.set::<_, _, String>("a", 1).await?, "OK");
    assert_eq!(c.incr::<_, _, i64>("a", 1).await?, 2);
    assert_eq!(c.get::<_, Option<String>>("none").await?, None);
    let (a, n): (i32, i32) = redis::pipe().atomic().get("a").incr("p", 1).query_async(c).await?;
    assert_eq!((a, n), (2, 1));
    let mut d = c.clone();
    let (x, y) = tokio::join!(c.append::<_, _, i32>("j", "x"), d.append::<_, _, i32>("j", "y"));
    assert_eq!((x?, y?), (1, 2)); // in the order they were sent
    assert_eq!(c.lpush::<_, _, ()>("a", 1).await.unwrap_err().code(), Some("WRONGTYPE"));
    Ok(())
}

async fn all_async(client: &Client) {
    the_same_async(&mut client.get_multiplexed_async_connection().await.unwrap()).await.unwrap();
    the_same_async(&mut client.get_connection_manager().await.unwrap()).await.unwrap();
}

#[tokio::test]
async fn the_same_on_any_server() {
    let s = Server::new(&[]).unwrap();
    assert!(!s.client().find_shards());
    the_same(&s.client()).unwrap();
    all_async(&s.client()).await;
    the_same(&Client::open(s.url()).unwrap()).unwrap();

    let (_s, port) = sharded(&[]);
    for url in [format!("redis://127.0.0.1:{port}"), format!("redis://127.0.0.1:{port}/?protocol=resp3")] {
        let c = Client::open(url).unwrap();
        assert!(c.find_shards());
        the_same(&c).unwrap();
        all_async(&c).await;
    }
    if let Ok(url) = env::var("REDIS_URL") {
        let c = Client::open(url).unwrap();
        assert!(!c.find_shards());
        the_same(&c).unwrap();
        all_async(&c).await;
    }
}

/// By the server's own logs, one of each shard.
#[tokio::test]
async fn the_owner_gets_it() {
    let mut keys: Vec<String> = ["{}a", "a{b", "a{b}{c}", "é", "{é}1", "x}{y}"].map(String::from).into();
    keys.extend((0..200).flat_map(|i| [format!("k{i}"), format!("{{t{}}}{i}", i % 7)]));
    let (s, port) = sharded(&["--appendonly", "yes", "--appendfsync", "always"]);
    let client = smart(port);
    let mut c = client.get_connection().unwrap();
    let mut a = client.get_multiplexed_async_connection().await.unwrap();
    for (i, k) in keys.iter().enumerate() {
        let v = format!("v:{k};");
        match i % 3 {
            0 => c.set::<_, _, ()>(k, v).unwrap(),
            1 => a.set::<_, _, ()>(k, v).await.unwrap(),
            _ => drop(c.req_packed_command(&redis::cmd("set").arg(k).arg(v).get_packed_command()).unwrap()),
        }
    }
    assert_eq!(arrived(port), [2; SHARDS]); // one of each kind
    for k in &keys {
        assert_eq!(c.get::<_, String>(k).unwrap(), format!("v:{k};"));
    }
    let logs: Vec<Vec<u8>> = (0..SHARDS)
        .map(|i| if i == 0 { "dreads.aof".into() } else { format!("dreads.aof.{i}") })
        .map(|name| fs::read(s.dir().join(name)).unwrap())
        .collect();
    for k in &keys {
        let v = format!("v:{k};");
        for (i, log) in logs.iter().enumerate() {
            let there = log.windows(v.len()).any(|w| w == v.as_bytes());
            assert_eq!(there, shard_of(k, SHARDS) == i, "{k} and shard {i}");
        }
    }
}

/// What is sent straight to a shard does not pass through another: only so does this one count it.
#[test]
fn straight_there() {
    let (_s, port) = sharded(&[]);
    let mut c = smart(port).get_connection().unwrap();
    let mut n = 0;
    for i in 0..100 {
        c.set::<_, _, ()>(format!("k{i}"), i).unwrap();
    }
    for i in 0..SHARDS as u16 {
        let mut one = Client::open(("127.0.0.1", port + 1 + i)).unwrap().get_connection().unwrap();
        let l: String = redis::cmd("CLIENT").arg("LIST").query(&mut one).unwrap();
        n += l.lines().filter(|l| l.contains(&format!(":{} ", port + 1 + i)) && l.contains("cmd=set")).count();
    }
    assert_eq!(n, SHARDS);
}

/// What changes a connection holds for all that comes after.
#[tokio::test]
async fn one_connection_stays_one() {
    let (_s, port) = sharded(&[]);
    let client = smart(port);
    let mut plain = client.get_connection().unwrap();
    plain.set::<_, _, ()>("k1", "in 0").unwrap();
    let select = redis::cmd("SELECT").arg(5).clone();
    let mut by_cmd = client.get_connection().unwrap();
    select.exec(&mut by_cmd).unwrap();
    let mut by_pipe = client.get_connection().unwrap();
    redis::pipe().add_command(select.clone()).exec(&mut by_pipe).unwrap();
    let mut by_hand = client.get_connection().unwrap();
    by_hand.send_packed_command(&select.get_packed_command()).unwrap();
    by_hand.recv_response().unwrap();
    for c in [&mut by_cmd, &mut by_pipe, &mut by_hand] {
        assert_eq!(c.get::<_, Option<String>>("k1").unwrap(), None);
        for i in 0..20 {
            c.set::<_, _, ()>(format!("in5:{i}"), 5).unwrap();
            assert!(!plain.exists::<_, bool>(format!("in5:{i}")).unwrap());
        }
    }
    let mut by_cmd = client.get_multiplexed_async_connection().await.unwrap();
    let mut clone = by_cmd.clone();
    select.exec_async(&mut by_cmd).await.unwrap();
    let mut by_pipe = client.get_multiplexed_async_connection().await.unwrap();
    redis::pipe().add_command(select).exec_async(&mut by_pipe).await.unwrap();
    for c in [&mut by_cmd, &mut clone, &mut by_pipe] {
        assert_eq!(c.get::<_, Option<i32>>("in5:0").await.unwrap(), Some(5));
        assert_eq!(c.get::<_, Option<String>>("k1").await.unwrap(), None);
    }
    // the database of the address is that of the shards' connections too
    let c = Client::open(format!("redis://127.0.0.1:{port}/5")).unwrap();
    assert!(c.find_shards());
    assert_eq!(c.get_connection().unwrap().get::<_, i32>("in5:0").unwrap(), 5);
}

#[tokio::test]
async fn pools_and_many_at_once() {
    let (_s, port) = sharded(&[]);
    let client = client(port); // (finds the shards on the way)
    let pool = r2d2::Pool::builder().max_size(8).build(client.clone()).unwrap();
    thread::scope(|s| {
        for n in 0..16 {
            let pool = &pool;
            s.spawn(move || {
                for i in 0..100 {
                    let (k, mut c) = (format!("{n}:{i}"), pool.get().unwrap());
                    c.set::<_, _, ()>(&k, &k).unwrap();
                    assert_eq!(c.get::<_, String>(&k).unwrap(), k);
                }
            });
        }
    });
    let pool = bb8::Pool::builder().max_size(2).build(client.clone()).await.unwrap();
    pool.get().await.unwrap().set::<_, _, ()>("bb8", 1).await.unwrap();
    assert!(client.find_shards());
    let c = client.get_multiplexed_async_connection().await.unwrap();
    let before = arrived(port);
    let tasks: Vec<_> = (0..200)
        .map(|n| {
            let mut c = c.clone();
            tokio::spawn(async move {
                for i in 0..20 {
                    let k = format!("a{n}:{i}");
                    c.set::<_, _, ()>(&k, &k).await.unwrap();
                    assert_eq!(c.get::<_, String>(&k).await.unwrap(), k);
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(arrived(port), before.map(|n| n + 1)); // clones have them in common
    let n: i32 = redis::cmd("DBSIZE").query(&mut client.get_connection().unwrap()).unwrap();
    assert_eq!(n, 16 * 100 + 1 + 200 * 20);
}

#[test]
fn password_and_acl() {
    let (_s, port) = sharded(&["--requirepass", "secret"]);
    let c = Client::open(format!("redis://:secret@127.0.0.1:{port}")).unwrap();
    assert!(c.find_shards());
    let mut c = c.get_connection().unwrap();
    c.set::<_, _, ()>("k", 1).unwrap();
    redis::cmd("ACL").arg(&["SETUSER", "poor", "on", ">p", "~*", "+get", "+ping"]).exec(&mut c).unwrap();
    let poor = Client::open(format!("redis://poor:p@127.0.0.1:{port}")).unwrap();
    assert!(!poor.find_shards()); // may not ask: without shards, and nobody notices
    assert_eq!(poor.get_connection().unwrap().get::<_, i32>("k").unwrap(), 1);
    let e = client(port).get_connection().unwrap().get::<_, i32>("k").unwrap_err();
    assert_eq!(e.code(), Some("NOAUTH"));
}

#[tokio::test]
async fn restarted_with_and_without_shards() {
    let (s, port) = sharded(&[]);
    let client = smart(port);
    let mut manager = client.get_connection_manager().await.unwrap();
    let mut c = client.get_connection().unwrap();
    for i in 0..20 {
        manager.set::<_, _, ()>(format!("k{i}"), i).await.unwrap();
        c.set::<_, _, ()>(format!("k{i}"), i).unwrap();
    }
    drop(s);
    let mut s = Some(on(port, &[]));
    for shards in [true, false] {
        // as in redis: a connection that is gone says so, by an error and by is_open
        assert!(c.get::<_, Option<i32>>("k").unwrap_err().is_io_error());
        assert!(!c.is_open());
        c = client.get_connection().unwrap();
        let mut errors = 0;
        for i in 0..20 {
            c.set::<_, _, ()>(format!("k{i}"), i).unwrap();
            if let Err(e) = manager.set::<_, _, ()>(format!("k{i}"), i).await {
                assert_eq!(e.kind(), ErrorKind::Io);
                errors += 1;
            }
        }
        assert!(errors <= 2, "{errors} errors");
        assert_eq!(client.find_shards(), shards);
        if shards {
            drop(s.take());
            s = Some(Server::new(&["--port", &port.to_string()]).unwrap());
        }
    }
}

#[test]
fn the_server_of_tests() {
    let (a, b) = (Server::new(&[]).unwrap(), Server::new(&["--shards", "2"]).unwrap());
    let mut c = a.client().get_connection().unwrap();
    c.set::<_, _, ()>("k", 1).unwrap();
    assert!(!b.client().get_connection().unwrap().exists::<_, bool>("k").unwrap());
    a.flush().unwrap();
    assert!(!c.exists::<_, bool>("k").unwrap());
    let dir = a.dir().to_owned();
    drop(a);
    assert!(!dir.exists());
    let e = Server::new(&["--aclfile", "x"]).unwrap_err();
    assert!(e.to_string().contains("aclfile"), "{e}");
}
