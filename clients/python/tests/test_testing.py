import os
import signal
import subprocess
import sys
import time

import pytest

from dreads_client.testing import Server


def test_each_has_its_own():
    with Server() as a, Server(shards=4, requirepass="x") as b:
        assert a.client().set("k", 1)
        c = b.client(password="x")
        assert c.get("k") is None and c.set("k", 2)
        assert a.client().get("k") == b"1"
        where = a.dir, b.dir
    assert not any(map(os.path.exists, where))


def test_it_says_why_not():
    with pytest.raises(RuntimeError, match="did not come up"):
        Server(raft_node_id=1, amqp_db=0)


def test_fixture_one(dreads):
    assert dreads.dbsize() == 0 and dreads.set("left", 1)


def test_fixture_two(dreads):
    assert dreads.dbsize() == 0


def test_it_ends_with_us_however_we_end():
    p = subprocess.Popen([sys.executable, "-c", "import time; from dreads_client.testing import Server; s = Server(); print(s._proc.pid, flush=True); time.sleep(60)"], stdout=subprocess.PIPE, text=True)
    server = int(p.stdout.readline())
    os.kill(server, 0)
    p.send_signal(signal.SIGKILL)
    p.wait()
    for _ in range(300):
        try:
            os.kill(server, 0)
        except ProcessLookupError:
            return
        time.sleep(0.01)
    os.kill(server, signal.SIGKILL)
    pytest.fail("still there")
