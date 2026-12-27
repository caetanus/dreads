import asyncio

import pytest
from common import arrived

import dreads_client.asyncio as redis

pytestmark = pytest.mark.asyncio


async def smart(port, **kwargs):
    r = redis.Redis(port=port, **kwargs)
    await r.get("k")
    assert await asyncio.to_thread(r._router.topology.settled)
    return r


async def test_the_same_on_any_server(any_url):
    r = redis.from_url(any_url, decode_responses=True)
    await r.flushdb()
    assert await r.set("a", "1") is True and await r.incr("a") == 2 and await r.get("a") == "2"
    assert await r.hset("h", mapping={"x": 1}) == 1 and await r.hgetall("h") == {"x": "1"}
    assert await r.rpush("l", 1) == 1 and await r.blpop("l", timeout=1) == ("l", "1")
    async with r.pipeline(transaction=True) as p:
        assert await p.set("p", 1).incr("p").get("p").execute() == [True, 2, "2"]
    assert sorted([k async for k in r.scan_iter("*")]) == ["a", "h", "p"]
    async with r.pubsub() as s:
        await s.subscribe("ch")
        assert (await s.get_message(timeout=2))["type"] == "subscribe"
        assert await r.publish("ch", "hi") == 1
        assert (await s.get_message(timeout=2))["data"] == "hi"
    await r.aclose()


async def test_shards(port):
    r = await smart(port)

    async def work(n):
        for i in range(100):
            k = "a%d:%d" % (n, i)
            await r.set(k, k)
            assert await r.get(k) == k.encode()

    await asyncio.gather(*(work(n) for n in range(16)))
    assert min(arrived(port)) >= 1
    await r.aclose()
    assert max(arrived(port)) == 0


async def test_a_blocked_one_holds_nobody(port):
    r = await smart(port)
    waiting = asyncio.create_task(r.blpop("q", timeout=5))
    await asyncio.sleep(0.05)
    assert await r.set("other", 1)
    await r.rpush("q", "x")
    assert await waiting == (b"q", b"x")
    await r.aclose()
