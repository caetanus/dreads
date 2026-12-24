#!/usr/bin/env python3
"""--threads N: TLS clients are spread over the threads and answered right.

    python3 test/threads_tls.py BIN SCRATCH [PORT] [THREADS]

8 processes with 8 TLS connections each: INCR of one shared key, SET/GET of their
own, and big GETs (the server's cost there is encryption). Every thread must have
used CPU.
"""
import multiprocessing, os, shutil, socket, ssl, subprocess, sys, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 17980
THREADS = int(sys.argv[4]) if len(sys.argv) > 4 else 4
PROCS, CONNS, SECS, BIG = 8, 8, 4, int(os.environ.get("BIG", 16000))
mp = multiprocessing.get_context("fork")
CTX = ssl._create_unverified_context()


def read(c, n):
    b = bytearray()
    while len(b) < n:
        x = c.recv(1 << 18)
        if not x:
            raise EOFError
        b += x
    return bytes(b)


def client(w, bad, done, incrs):
    cs = [CTX.wrap_socket(socket.create_connection(("127.0.0.1", PORT + 1))) for _ in range(CONNS)]
    big = b"$%d\r\n" % BIG + b"x" * BIG + b"\r\n"
    end, n = time.time() + SECS, 0
    while time.time() < end:
        n += 1
        for i, c in enumerate(cs):
            v = b"%09d" % n
            c.sendall(b"SET own%d:%d %s\r\nGET own%d:%d\r\nINCRBY sum 1\r\n" % (w, i, v, w, i) + b"GET big%d\r\n" % (w * CONNS + i) * 32)
        for c in cs:
            b = read(c, 32)
            j = b.index(b"\r\n", 20) + 2  # after the INCRBY reply
            b += read(c, j + len(big) * 32 - len(b))
            if b[:21] != b"+OK\r\n$9\r\n%09d\r\n:" % n or b[j:] != big * 32:
                bad.value += 1
            with incrs.get_lock():
                incrs.value += 1
    with done.get_lock():
        done.value += n * CONNS * 35


def cpu(pid):
    out = {}
    for t in os.listdir("/proc/%d/task" % pid):
        f = open("/proc/%d/task/%s/stat" % (pid, t)).read().rsplit(")", 1)[1].split()
        out[t] = int(f[11]) + int(f[12])
    return out


d = os.path.join(BASE, "ttls-%d" % PORT)
shutil.rmtree(d, ignore_errors=True)
os.makedirs(d)
subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", d + "/k.pem", "-out", d + "/c.pem",
                "-days", "2", "-subj", "/CN=localhost"], stderr=subprocess.DEVNULL, check=True)
pin = os.environ.get("SERVER_CPUS")
srv = subprocess.Popen((["taskset", "-c", pin] if pin else []) + [BIN, "--port", str(PORT), "--threads", str(THREADS), "--tls-port", str(PORT + 1),
                        "--tls-cert-file", d + "/c.pem", "--tls-key-file", d + "/k.pem", "--dir", d],
                       stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT, cwd=d)
fail = 0
try:
    for _ in range(300):
        try:
            c = CTX.wrap_socket(socket.create_connection(("127.0.0.1", PORT + 1)))
            break
        except OSError:
            time.sleep(.02)
    time.sleep(.3)
    for i in range(PROCS * CONNS):  # one each: a shared one would measure its partition's lock
        k = b"big%d" % i
        c.sendall(b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n" % (len(k), k, BIG, b"x" * BIG))
        assert read(c, 5) == b"+OK\r\n"
    bad, done, incrs = mp.Value("l", 0), mp.Value("l", 0), mp.Value("l", 0)
    a = cpu(srv.pid)
    ps = [mp.Process(target=client, args=(w, bad, done, incrs)) for w in range(PROCS)]
    [p.start() for p in ps]
    [p.join(SECS + 20) for p in ps]
    b = cpu(srv.pid)
    used = sorted((b[t] - a.get(t, 0) for t in b), reverse=True)[:THREADS]
    c.sendall(b"GET sum\r\n")
    s = int(c.recv(99).split(b"\r\n")[1])
    fail = bad.value or s != incrs.value or not done.value or any(p.exitcode for p in ps) or min(used) < 10
    print("%s threads=%d: %.0f K ops/s, wrong %d, sum %d of %d, CPU per thread %s x10ms"
          % ("FAIL" if fail else "ok  ", THREADS, done.value / SECS / 1e3, bad.value, s, incrs.value, used))
finally:
    srv.terminate()
    srv.wait(10)
sys.exit(1 if fail or srv.returncode else 0)
