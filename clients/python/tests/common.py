"""What the tests share. DREADS_BIN: the server. REDIS_URL: a Redis (or other) to try the same on."""

import contextlib
import os
import socket
import subprocess
import tempfile
import time

import redis

SHARDS = 4


def free_ports(n):
    """`n` in a row, below those that the system gives out by itself."""
    for base in range(24000 + os.getpid() % 6000, 32000, n):
        held = []
        try:
            for i in range(n):
                s = socket.socket()
                held.append(s)
                s.bind(("127.0.0.1", base + i))
            return base
        except OSError:
            continue
        finally:
            for s in held:
                s.close()
    raise RuntimeError("no free ports")


@contextlib.contextmanager
def sharded(*more, port=None):
    port = port or free_ports(SHARDS + 1)
    with tempfile.TemporaryDirectory() as d, open(os.path.join(d, "log"), "wb") as log:
        p = subprocess.Popen(
            [os.environ["DREADS_BIN"], "--port", str(port), "--shards", str(SHARDS), "--shard-port-base",
             str(port + 1), "--dir", d, "--exit-with-stdin", "yes", *more],
            stdin=subprocess.PIPE, stdout=log, stderr=log)
        try:
            with redis.Redis(port=port) as c:
                for _ in range(2000):
                    try:
                        c.execute_command("PING")
                        break
                    except redis.AuthenticationError:
                        break
                    except redis.ConnectionError:
                        time.sleep(0.005)
            if "0" not in more:  # the first answers a moment before the last is there
                for i in range(SHARDS):
                    while True:
                        try:
                            socket.create_connection(("127.0.0.1", port + 1 + i)).close()
                            break
                        except ConnectionRefusedError:
                            time.sleep(0.001)
            yield port
        finally:
            p.stdin.close()
            p.wait(10)


def arrived(port):
    """How many connections there are to each shard's own address, by what the server says."""
    n = []
    for i in range(SHARDS):  # (a shard lists its own)
        with redis.Redis(port=port + 1 + i, decode_responses=True) as c:
            n.append(sum(x["laddr"].endswith(":%d" % (port + 1 + i)) for x in c.client_list()) - 1)
    return n
