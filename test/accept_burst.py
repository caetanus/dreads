#!/usr/bin/env python3
"""Clients that connect together are taken in together, on every listener.

    python3 test/accept_burst.py BIN SCRATCH [PORT] [SHARDS,...]    (t3 = --threads 3: RESP only)

Every shard is kept busy by 24 clients counting the bits of a big string, so a
turn of its event loop takes some ms. 60 clients then connect at once to one port, each says hello and waits for
the answer. One accept per turn would take them over 20 rounds of the 24; the limit is 8.
"""
import binascii, multiprocessing as mp, os, shutil, socket, struct, subprocess, sys, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 17900
SHARDS = [x for x in (sys.argv[4] if len(sys.argv) > 4 else "1,3").split(",")]
N, bad = 60, []
HTTP = b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
KAFKA = struct.pack(">hhih", 18, 0, 1, 1) + b"x"

def cmd(*args):
    return b"*%d\r\n" % len(args) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in args)


def own_key(shard, shards):
    """A key of `shard` (see dreads.shard shardOfSlot)."""
    for i in range(9999):
        k = b"big%d" % i
        if min(binascii.crc_hqx(k, 0) % 16384 // (16384 // shards), shards - 1) == shard:
            return k


def mqtt(i):
    cid = b"burst%d" % i
    return b"\x10" + bytes([12 + len(cid)]) + b"\x00\x04MQTT\x04\x02\x00\x3c" + struct.pack(">H", len(cid)) + cid


def conn(to):
    if isinstance(to, str):
        s = socket.socket(socket.AF_UNIX)
        s.connect(to)
    else:
        s = socket.create_connection(("127.0.0.1", to))
    s.settimeout(20)
    return s


def run(at, mode):
    thr, shards = mode[0] == "t", int(mode.lstrip("t"))
    p0, d = PORT + 40 * at, os.path.join(BASE, "accept-%d" % (PORT + 40 * at))
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    sock = d + "/s"
    base = p0 + 20
    opts = ["--threads", str(shards)] if thr else [
        "--shards", str(shards), "--shard-port-base", str(base), "--mqtt-port", str(p0 + 1), "--amqp-port", str(p0 + 2),
        "--kafka-port", str(p0 + 10), "--sqs-port", str(p0 + 3), "--management-port", str(p0 + 4)]
    srv = subprocess.Popen([BIN, "--port", str(p0), "--dir", d, "--unixsocket", sock] + opts,
                           stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT, cwd=d)
    turns = [mp.Value("l", 0) for _ in range(shards)]
    ts = []

    def busy(sh):
        cs = [conn(p0 if thr else base + sh) for _ in range(24)]
        key = own_key(sh, shards)
        cs[0].sendall(cmd(b"SETBIT", key, b"2000000", b"1"))
        cs[0].recv(99)
        work = cmd(b"BITCOUNT", key) * 4
        while True:
            for c in cs:
                c.sendall(work)
            for c in cs:
                left = 4
                while left:
                    left -= c.recv(999).count(b"\n")
            turns[sh].value += 1

    try:
        for _ in range(400):
            try:
                [conn(x).close() for x in ([p0, sock] if thr else [base + shards - 1, p0 + 4, sock])]
                break
            except OSError:
                time.sleep(.02)
        ts = [mp.get_context("fork").Process(target=busy, args=(s,), daemon=True) for s in range(shards)]
        [t.start() for t in ts]
        time.sleep(.3)
        a = sum(t.value for t in turns)
        time.sleep(.6)
        turn = .6 * shards / max(1, sum(t.value for t in turns) - a)  # one round of the 24
        assert all(t.is_alive() for t in ts) and turn < .3, "the load does not run"
        ping = lambda i: b"PING\r\n"
        ports = [("resp", p0, ping), ("unix", sock, ping), ("mqtt", p0 + 1, mqtt), ("amqp", p0 + 2, lambda i: b"AMQP\x00\x00\x09\x01"),
                 ("kafka", p0 + 10, lambda i: struct.pack(">i", len(KAFKA)) + KAFKA),
                 ("sqs", p0 + 3, lambda i: HTTP), ("mgmt", p0 + 4, lambda i: HTTP)]
        if thr:
            ports = ports[:2]
        else:
            ports += [("shard %d" % s, base + s, ping) for s in range(shards)]
        for name, to, hello in ports:
            t = time.time()
            cs = [conn(to) for _ in range(N)]
            [c.sendall(hello(i)) for i, c in enumerate(cs)]
            silent = 0
            for c in cs:
                try:
                    silent += not c.recv(999)
                except OSError:
                    silent += 1
            ms, addr = time.time() - t, 0
            if hello is ping and name != "unix":  # each connection knows its own client
                for c in cs:
                    c.sendall(b"CLIENT INFO\r\n")
                    addr += (b" addr=127.0.0.1:%d " % c.getsockname()[1]) not in c.recv(9999).replace(b"[::ffff:127.0.0.1]", b"127.0.0.1").replace(b"::ffff:", b"")
            [c.close() for c in cs]
            ok = not silent and not addr and ms < 8 * turn
            if not ok:
                bad.append(name)
            print("%s %s %d %-8s %d clients in %.0f ms = %.1f rounds of %.1f ms; silent %d, wrong address %d"
                  % ("ok  " if ok else "FAIL", "threads" if thr else "shards", shards, name, N, ms * 1e3, ms / turn, turn * 1e3, silent, addr), flush=True)
    finally:
        for t in ts:
            t.kill()
        srv.kill()
        srv.wait()


for i, n in enumerate(SHARDS):
    run(i, n)
print("FAILS", len(bad))
sys.exit(1 if bad else 0)
