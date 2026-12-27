"""Threads, or greenlets when run as `python -m gevent.monkey --module pytest`."""

import subprocess
import sys
import threading

import pytest
from common import SHARDS, arrived, sharded

import dreads_client as redis
from dreads_client import _topology


def smart(port, **kwargs):
    r = redis.Redis(port=port, **kwargs)
    r.ping()
    r.get("k")  # (makes it look for the shards)
    assert r._router.topology.settled()
    return r


def test_the_same_on_any_server(any_url):
    r = redis.from_url(any_url, decode_responses=True)
    r.flushdb()
    assert r.set("a", "1") is True
    assert r.incr("a") == 2
    assert r.get("a") == "2" and r.get("none") is None
    assert r.hset("h", mapping={"x": 1, "y": 2}) == 2
    assert r.hgetall("h") == {"x": "1", "y": "2"}
    assert r.rpush("l", 1, 2, 3) == 3 and r.blpop("l", timeout=1) == ("l", "1")
    assert r.zadd("z", {"a": 1, "b": 2}) == 2
    assert r.zrange("z", 0, -1, withscores=True) in ([("a", 1.0), ("b", 2.0)], [["a", 1.0], ["b", 2.0]])
    assert r.mset({"m1": 1, "m2": 2}) and r.mget("m1", "m2", "m3") == ["1", "2", None]
    assert sorted(r.scan_iter("m*")) == ["m1", "m2"]
    with r.pipeline() as p:
        p.multi()
        p.set("p", 1).incr("p").get("p")
        assert p.execute() == [True, 2, "2"]
    assert r.pipeline(transaction=False).set("q", 1).get("q").get("m1").execute() == [True, "1", "1"]
    assert r.transaction(lambda p: (p.get("p"), p.multi(), p.incr("p")), "p") == [3]
    assert r.register_script("return {KEYS[1], ARGV[1]}")(keys=["k"], args=["v"]) == ["k", "v"]
    with r.lock("lock", timeout=5):
        assert r.exists("lock")
    with pytest.raises(redis.ResponseError):
        r.lpush("a", 1)
    with r.pubsub() as s:
        s.subscribe("ch")
        assert s.get_message(timeout=2)["type"] == "subscribe"
        assert r.publish("ch", "hi") == 1
        assert s.get_message(timeout=2)["data"] == "hi"
    r.close()


def test_the_owner_gets_it(tmp_path):
    """By the server's own logs, one of each shard."""
    keys = ["k%d" % i for i in range(200)] + ["{t}%d" % i for i in range(5)] + ["é%d" % i for i in range(9)] + ["{}a", "a{b", "a{b}{c}"]
    with sharded("--appendonly", "yes", "--dir", str(tmp_path)) as port:
        r = smart(port)
        for k in keys:
            assert r.set(k, "v:" + k + ";") is True
        assert min(arrived(port)) == 1  # each shard at its own address, and by one connection
        for k in keys:
            assert r.get(k) == ("v:" + k + ";").encode()
        assert r.dbsize() == len(keys)
        r.close()
        assert max(arrived(port)) == 0
    logs = [(tmp_path / ("dreads.aof" + (".%d" % i if i else ""))).read_bytes() for i in range(SHARDS)]
    for k in keys:
        t = _topology.of({"host": "localhost", "port": port})
        assert [("v:" + k + ";").encode() in x for x in logs] == [i == t.shard(k.encode()) for i in range(SHARDS)], k


def test_state_of_a_client_goes_along(port):
    r = smart(port, decode_responses=True, db=0, client_name="me")
    r.set("s", "é")
    assert r.get("s") == "é"
    r.set_response_callback("GET", lambda x, **_: ("mine", x))
    assert [r.get("s%d" % i) for i in range(8)] == [("mine", None)] * 8
    assert r.get(b"s") == ("mine", "é") and r.get(memoryview(b"s")) == ("mine", "é")
    assert {x["name"] for x in r.client_list() if x["laddr"].endswith(":%d" % (port + 2))} <= {"me"}
    one = r.client()  # one connection, as said: nothing of it may go elsewhere
    one.client_setname("only")
    one.get("s1"), one.get("s2")
    assert one.client_getname() == "only" and one._router.topology is None
    one.close()
    r.close()


def test_many_at_once(port):
    r = smart(port)
    bad = []

    def work(n):
        try:
            for i in range(200):
                k = "w%d:%d" % (n, i)
                r.set(k, k)
                if r.get(k) != k.encode():
                    bad.append(k)
        except Exception as e:
            bad.append(e)

    ts = [threading.Thread(target=work, args=(n,)) for n in range(16)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert not bad
    r.close()


def test_password_and_acl():
    with sharded("--requirepass", "secret") as port:
        r = smart(port, password="secret")
        assert r.set("k", 1) and r.get("k") == b"1"
        r.execute_command("ACL", "SETUSER", "poor", "on", ">p", "~*", "+get", "+set", "+ping")
        poor = redis.Redis(port=port, username="poor", password="p")
        assert poor.get("k") == b"1"
        assert not poor._router.topology.settled()  # may not ask: without shards, and nobody notices
        assert poor.get("k") == b"1"
        r.close(), poor.close()


def test_restarted_with_and_without_shards():
    with sharded() as port:
        r = smart(port)
        r.set("k", 1)
    with sharded(port=port) as port:  # the same, but none of the connections
        for i in range(20):
            assert r.set("k%d" % i, i)
    with sharded("--shard-port-base", "0", port=port):
        seen = 0
        for i in range(20):
            try:
                assert r.set("k%d" % i, i)
            except redis.ConnectionError:
                seen += 1
        assert seen <= 1  # it learns from the first
        assert r.dbsize() >= 19
    r.close()


def test_fork(port):
    code = """
import os, sys
import dreads_client as redis
r = redis.Redis(port=%d)
r.get('k'); assert r._router.topology.settled(); r.set('f', 1)
pid = os.fork()
for i in range(100):
    k = '%%d:%%d' %% (pid == 0, i); r.set(k, k); assert r.get(k) == k.encode()
if pid == 0: os._exit(0)
sys.exit(os.waitpid(pid, 0)[1])
""" % port
    assert subprocess.run([sys.executable, "-W", "ignore", "-c", code]).returncode == 0


def test_switched_off(port, monkeypatch):
    monkeypatch.setenv("DREADS_CLIENT_SMART", "0")
    r = redis.Redis(port=port)
    r.get("k")
    assert r._router.topology is None
    r.close()
