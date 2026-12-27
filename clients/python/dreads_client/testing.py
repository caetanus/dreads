"""A real server for tests, in place of an imitation of one.

    from dreads_client.testing import Server

    with Server() as server:
        r = server.client(decode_responses=True)
        r.set("k", "v")

It is there in some 10 ms and nobody else reaches it: no TCP port, only a unix socket in a directory of
its own, which goes with it. It ends with this process, however that ends. In pytest: the fixtures of
``dreads_client.pytest_plugin``.
"""

import atexit
import os
import shutil
import subprocess
import tempfile
import time

import redis

__all__ = ["Server", "binary"]


def binary():
    """The dreads to run: $DREADS_BIN, or the one in the PATH."""
    b = os.environ.get("DREADS_BIN") or shutil.which("dreads")
    if not b:
        raise FileNotFoundError("no dreads: put it in the PATH, or its path in DREADS_BIN")
    return b


class Server:
    """An empty dreads, up when this returns. `options` are its own: ``Server(shards=4, appendonly="yes")``."""

    def __init__(self, bin=None, timeout=10.0, **options):
        self.dir = tempfile.mkdtemp(prefix="dreads-")  # (short: the path of a unix socket has 107 bytes at most)
        self.path = os.path.join(self.dir, "s")
        args = [bin or binary(), "--port", "0", "--dir", self.dir, "--unixsocket", self.path, "--exit-with-stdin", "yes"]
        for k, v in options.items():
            args += ["--" + k.replace("_", "-"), str(v)]
        self._proc = None
        try:
            with open(os.path.join(self.dir, "log"), "wb") as log:
                # (DREADS_... in the environment are options too, and not meant for this one)
                env = {k: v for k, v in os.environ.items() if not k.startswith("DREADS_")}
                self._proc = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=log, stderr=log, env=env)
            atexit.register(self.close)
            self._wait(timeout)
        except BaseException:
            self.close()
            raise

    def _wait(self, timeout):
        end = time.monotonic() + timeout
        with redis.Redis(unix_socket_path=self.path) as c:
            while True:
                try:
                    c.execute_command("PING")
                    return
                except redis.AuthenticationError:
                    return
                except redis.ConnectionError:
                    pass
                if self._proc.poll() is not None or time.monotonic() > end:
                    raise RuntimeError("dreads did not come up:\n" + self.log()[-2000:])
                time.sleep(0.001)

    def log(self):
        with open(os.path.join(self.dir, "log"), errors="replace") as f:
            return f.read()

    @property
    def url(self):
        return "unix://" + self.path

    def client(self, **kwargs):
        from . import Redis

        return Redis(unix_socket_path=self.path, **kwargs)

    def async_client(self, **kwargs):
        from .asyncio import Redis

        return Redis(unix_socket_path=self.path, **kwargs)

    def flush(self):
        """Empty again, scripts and functions too: cheaper than a new one for each test."""
        with redis.Redis(unix_socket_path=self.path) as c:
            c.flushall()
            c.script_flush()
            c.function_flush()

    def close(self):
        p, self._proc = self._proc, None
        if p is not None:
            atexit.unregister(self.close)
            p.kill()  # (nothing of it is to be kept)
            p.stdin.close()
            p.wait()
        shutil.rmtree(self.dir, ignore_errors=True)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
