"""Where the shards of a server listen, and which of them owns a key."""

import binascii
import os
import threading
import time

import redis

SLOTS = 16384
AGAIN = 60.0  # seconds until a server that has no shards to offer is asked again
SOON = 1.0  # until one that was not there is
WAIT = 1.0  # for one that does not answer; nobody waits for this but the thread that asks


def slot(key: bytes) -> int:
    """CRC16 (XMODEM) of the key, or of what is in its first {}, modulo 16384."""
    a = key.find(b"{")
    if a >= 0:
        b = key.find(b"}", a + 1)
        if b > a + 1:
            key = key[a + 1 : b]
    return binascii.crc_hqx(key, 0) % SLOTS


class Topology:
    """What is known of the server at one host and port. Found out in a thread of its own: until then,
    and wherever anything is not as expected, `shards` is empty and a client goes on without them."""

    def __init__(self, kwargs):
        self.kwargs = {
            k: kwargs[k]
            for k in ("host", "port", "username", "password", "credential_provider")
            if kwargs.get(k) is not None
        }
        self.shards = ()  # (host, port) of each
        self.version = 0  # changes with what is known
        self._due = 0.0
        self._lock = threading.Lock()
        self._asking = None

    def shard(self, key: bytes) -> int:
        n = len(self.shards)
        return min(slot(key) // (SLOTS // n), n - 1) if n else 0

    def check(self):
        """Ask if it is time to. Returns at once."""
        if self.shards or time.monotonic() < self._due:
            return
        with self._lock:
            if self.shards or time.monotonic() < self._due:
                return
            self._due = time.monotonic() + AGAIN
            self._asking = threading.Thread(target=self._ask, name="dreads-topology", daemon=True)
            self._asking.start()

    def lost(self):
        """A shard was not there: it may have been restarted with others."""
        with self._lock:
            self.shards = ()
            self.version += 1
            self._due = 0.0

    def settled(self, timeout=5.0):
        """Wait until the question under way is answered. For tests and measurements."""
        self.check()
        t = self._asking
        if t is not None:
            t.join(timeout)
        return bool(self.shards)

    def _ask_one(self, **where):
        """The id of the server there, and the addresses of its shards."""
        c = redis.Redis(
            **{**self.kwargs, **where},
            socket_timeout=WAIT,
            socket_connect_timeout=WAIT,
            decode_responses=True,
            protocol=2,
        )
        try:
            a = c.execute_command("DREADS", "SHARDS")
        finally:
            c.close()
        a = dict(zip(a[::2], a[1::2]))
        return a["id"] if a["slots"] == SLOTS else None, a["shards"]

    def _ask(self):
        try:
            me, told = self._ask_one()
            if me is None or len(told) < 2:
                return
            shards = []
            for x in told:
                host, _, port = x.rpartition(":")
                shards.append((host.strip("[]"), int(port)))
            for host, port in shards:  # behind a port mapping they may be out of reach, or be another's
                if self._ask_one(host=host, port=port)[0] != me:
                    return
        except (redis.ConnectionError, redis.TimeoutError) as e:
            if not isinstance(e, redis.AuthenticationError):
                self._due = time.monotonic() + SOON
            return
        except Exception:  # not a dreads, or not allowed to ask: all the same
            return
        with self._lock:
            self.shards = tuple(shards)
            self.version += 1


_known = {}
_known_lock = threading.Lock()


def _forget():
    global _known_lock
    _known_lock = threading.Lock()
    _known.clear()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forget)  # (the thread that asks is not in the child)


def of(kwargs):
    """The one for a pool's connection arguments. None where shards cannot be used: no TCP, or TLS."""
    if "host" not in kwargs or "path" in kwargs or any(k.startswith("ssl") for k in kwargs):
        return None
    if os.environ.get("DREADS_CLIENT_SMART", "1") == "0":
        return None
    who = (kwargs["host"], int(kwargs.get("port", 6379)), kwargs.get("username"), kwargs.get("password"))
    with _known_lock:
        t = _known.get(who)
        if t is None:
            t = _known[who] = Topology(kwargs)
        return t
