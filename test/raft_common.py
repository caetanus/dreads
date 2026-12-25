#!/usr/bin/env python3
"""What the raft tests still in Python share (they exec this file); in D it is test/d/lib.d."""
import os, shutil, socket, subprocess, sys, threading, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 18720
N = 48


class C:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), 10)
        self.f = self.s.makefile("rb")

    def read(self):
        l = self.f.readline()
        if not l:
            raise EOFError
        if l[:1] == b"$":
            return None if l[1:2] == b"-" else self.f.read(int(l[1:]) + 2)[:-2]
        if l[:1] == b"*":
            return None if l[1:2] == b"-" else [self.read() for _ in range(int(l[1:]))]
        return l[:-2]

    def many(self, *cmds):
        self.s.sendall(b"".join(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(str(x)), str(x).encode()) for x in a) for a in cmds))
        return [self.read() for _ in cmds]

    def __call__(self, *a):
        return self.many(a)[0]


def leader(ports, secs=20):
    end = time.time() + secs
    while time.time() < end:
        for p in ports:
            try:
                if C(p)("SET", "up", 1) == b"+OK":
                    return p
            except (OSError, EOFError):
                pass
        time.sleep(.1)
    raise SystemExit("no leader")
