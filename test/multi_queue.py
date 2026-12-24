#!/usr/bin/env python3
"""Everything between MULTI and EXEC waits for EXEC, commands about the connection
and the users too (SELECT, AUTH, ACL...), and runs in its place there.

    python3 test/multi_queue.py BIN SCRATCH [PORT] [MODE,...]

MODE: 1, 4 (shards), raft, raft4, and the others test/watch.py knows. Replies as Redis 8 and Valkey 9 give them.
Uses PORT..PORT+9 and +100.
"""
import os, sys
sys.argv[3:3] = [] if len(sys.argv) > 3 else ["19430"]
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "watch.py")).read().split("S = (")[0])
OK, Q, PONG = b"+OK", b"+QUEUED", b"+PONG"
ABORT = b"-EXECABORT Transaction discarded because of previous errors."
KEYS = ["k%d" % i for i in range(12)]  # on every shard
ARGS = lambda n: b"-ERR wrong number of arguments for '%s' command" % n.encode()

# commands after MULTI, their replies, EXEC's
CASES = [
    ([("SELECT", 99)], [Q], [b"-ERR DB index is out of range"]),
    ([("SELECT", "x")], [Q], [b"-ERR value is not an integer or out of range"]),
    ([("SELECT",), ("SET", "never", 1)], [ARGS("select"), Q], ABORT),
    ([("UNWATCH",)], [Q], [OK]),
    ([("ACL", "WHOAMI"), ("AUTH", "u", "pw"), ("ACL", "WHOAMI"), ("AUTH", "u", "no"), ("ACL", "WHOAMI"), ("AUTH", "default", "x")],
     [Q] * 6, [b"default", OK, b"u", b"-WRONGPASS invalid username-password pair or user is disabled.", b"u", OK]),
    ([("ACL", "NOSUCH")], [b"-ERR unknown subcommand 'NOSUCH'. Try ACL HELP."], ABORT),
    ([("ACL",)], [ARGS("acl")], ABORT),
    ([("READONLY",), ("READWRITE",)], [Q, Q], [OK, OK]),
    ([("MULTI",)], [b"-ERR Command 'multi' not allowed inside a transaction"], ABORT),
    ([("WATCH", "a")], [b"-ERR Command 'watch' not allowed inside a transaction"], ABORT),
    ([("WATCH",)], [ARGS("watch")], ABORT),
    ([("DISCARD", "a")], [ARGS("discard")], ABORT),
    ([("SAVE",)], [b"-ERR Command 'save' not allowed inside a transaction"], ABORT),
    ([("SHUTDOWN", "NOSAVE")], [b"-ERR Command 'shutdown' not allowed inside a transaction"], ABORT),
    ([("MONITOR",), ("SSUBSCRIBE", "c"), ("GET", "nokey")], [Q] * 3,
     [b"-ERR MONITOR isn't allowed for DENY BLOCKING client", b"-ERR SSUBSCRIBE isn't allowed for a DENY BLOCKING client", None]),
]


def run(mode, port):
    d = os.path.join(BASE, "mqueue-%d" % port)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    p, bad = start(mode, port, d), []

    def check(what, got, want):
        if got != want:
            bad.append("%s: %.300r, not %.300r" % (what, got, want))

    try:
        a, b = C(port), C(port)
        check("user", a("ACL", "SETUSER", "u", "on", ">pw", "~*", "&*", "+@all"), OK)
        for cmds, now, then in CASES:
            c = C(port)
            check(cmds, c.many(("MULTI",), *cmds, ("EXEC",), ("PING",)), [OK] + now + [then, PONG])
        # SELECT holds from its place on, for keys of every shard, and after EXEC
        got = a.many(("MULTI",), *[("SET", k, 0) for k in KEYS], ("SELECT", 3), *[("SET", k, 3) for k in KEYS])
        check("SELECT queued", got, [OK] + [Q] * (2 * len(KEYS) + 1))
        check("nothing ran yet", b.many(*[("GET", k) for k in KEYS]), [None] * len(KEYS))
        check("SELECT exec", a("EXEC"), [OK] * (2 * len(KEYS) + 1))
        check("SET after", a("SET", "after", 1), OK)
        # DISCARD takes it back
        a.many(("MULTI",), ("SELECT", 5), ("ACL", "SETUSER", "gone", "on"), ("DISCARD",))
        check("SELECT discarded", a("GET", KEYS[0]), b"3")
        # users: nobody sees the change before EXEC
        a.many(("MULTI",), ("ACL", "SETUSER", "late", "on", "nopass", "+@all", "~*"), ("SET", "{x}late", 1))
        check("users before", sorted(b("ACL", "USERS")), [b"default", b"u"])
        check("users exec", a("EXEC"), [OK, OK])
        check("users after", sorted(b("ACL", "USERS")), [b"default", b"late", b"u"])
        # a right taken away in the transaction is gone for the commands after it
        c = C(port)
        for k in KEYS: # wherever its shard is, the replies keep their places
            b("ACL", "SETUSER", "late", "+set")
            got = c.many(("AUTH", "late", "x"), ("MULTI",), ("SET", k, 0), ("ACL", "SETUSER", "late", "-set"), ("SET", k, 2),
                         ("SELECT", 0), ("AUTH", "late", "x"), ("EXEC",))[-1]
            check("own rights, " + k, [x[:7] for x in got], [OK, OK, b"-NOPERM", OK, OK])
        # AUTH is for whoever has a password, in a transaction too
        b("ACL", "SETUSER", "poor", "on", "nopass", "+multi", "+exec")
        c = C(port)
        check("AUTH without +auth", c.many(("AUTH", "poor", "x"), ("MULTI",), ("AUTH", "u", "pw"), ("ACL", "WHOAMI"), ("EXEC",))[-1][:1], [OK])
        b("ACL", "DELUSER", "poor")
        c = C(port)
        # UNWATCH in the transaction comes too late to save it
        c.many(("AUTH", "u", "pw"), ("SET", "w", 1), ("WATCH", "w"))
        b("SET", "w", 2)
        check("watched", c.many(("MULTI",), ("UNWATCH",), ("SET", "w", 3), ("EXEC",))[-1], None)
        # QUIT does not wait
        check("QUIT", c.many(("MULTI",), ("SET", "w", 9), ("QUIT",)), [OK, Q, OK])
        try:
            c.many(("EXEC",))
            bad.append("QUIT: still connected")
        except (EOFError, OSError):
            pass
        check("EXEC with arguments", b.many(("MULTI",), ("SET", "w", 9), ("EXEC", "a"), ("EXEC",)),
              [OK, Q, b"-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command", b"-ERR EXEC without MULTI"])
        check("SHUTDOWN x", b("SHUTDOWN", "x"), b"-ERR syntax error")
        check("SHUTDOWN ABORT", b("SHUTDOWN", "ABORT"), b"-ERR No shutdown in progress.")
        want = [b"0"] * len(KEYS) + [None, b"2"], [b"3"] * len(KEYS) + [b"1", None]
        for when in ("now", "after a restart"):
            for db, w in zip((0, 3), want):
                x = C(port)
                x("SELECT", db)
                check("db %d %s" % (db, when), x.many(*[("GET", k) for k in KEYS + ["after", "w"]]), w)
            check("users " + when, sorted(C(port)("ACL", "USERS")), [b"default", b"late", b"u"])
            if when == "now":
                p.terminate()
                p.wait(20)
                p = start(mode, port, d)
    except Exception as e:
        bad.append(repr(e))
    finally:
        p.kill(), p.wait()
    for x in bad[:8]:
        print("  FAIL %s: %s" % (mode, x))
    print("%s %s" % ("FAIL" if bad else "ok  ", mode), flush=True)
    return not bad


if __name__ == "__main__":
    modes = sys.argv[4].split(",") if len(sys.argv) > 4 else list(MODES)
    if len(modes) == 1:
        sys.exit(not run(modes[0], PORT))
    ps = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + i), m]) for i, m in enumerate(modes)]
    sys.exit(any([p.wait() for p in ps]))
