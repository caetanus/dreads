/// CLIENT REPLY OFF and SKIP silence exactly the right replies, wherever they come from. [MODE,...]
///
/// Random pipelines with SKIP, OFF and ON in the middle, small and big values, sent in one or
/// several pieces; what must come back is computed here. 1 and 4 shards, and a raft node alone,
/// whose writes answer at the commit (tN = --threads N).
module checks.reply_suppress;

import lib, raw;
import std.random : choice, Random, uniform;

private enum PIPELINES = 200;

private struct Pipeline
{
    string bytes, want;
}

/// A random one; `db` follows what it does to the keys.
private Pipeline make(ref Random rnd, ref string[string] db)
{
    Pipeline p;
    bool off, skip;
    foreach (_; 0 .. uniform(1, 60, rnd))
    {
        immutable k = format("k%d", uniform(0, 40, rnd));
        immutable what = ["get", "get", "set", "strlen", "getset", "ping", "dbsize", "skip", "skip", "off", "on"].choice(rnd);
        if (what == "skip" || what == "off" || what == "on")
        {
            p.bytes ~= enc("CLIENT", "REPLY", what);
            if (what == "skip")
                skip = skip || !off;
            else
                off = what == "off";
            if (what == "on")
            {
                skip = false;
                p.want ~= "+OK\r\n";
            }
            continue;
        }
        immutable old = k in db ? bulk(db[k]) : "$-1\r\n";
        immutable v = uniform(0, 1_000_000, rnd).to!string.repeat([1, 1, 1, 30, 900, 30_000].choice(rnd)).join;
        string r;
        final switch (what)
        {
        case "get":
            p.bytes ~= enc("GET", k);
            r = old;
            break;
        case "set":
            p.bytes ~= enc("SET", k, v);
            r = "+OK\r\n";
            db[k] = v;
            break;
        case "getset":
            p.bytes ~= enc("GETSET", k, v);
            r = old;
            db[k] = v;
            break;
        case "strlen":
            p.bytes ~= enc("STRLEN", k);
            r = format(":%d\r\n", db.get(k, "").length);
            break;
        case "dbsize":
            p.bytes ~= enc("DBSIZE");
            r = format(":%d\r\n", db.length);
            break;
        case "ping":
            p.bytes ~= enc("PING");
            r = "+PONG\r\n";
            break;
        }
        if (!off && !skip)
            p.want ~= r;
        skip = false;
    }
    p.bytes ~= enc("CLIENT", "REPLY", "ON") ~ enc("ECHO", "end");
    p.want ~= "+OK\r\n" ~ bulk("end");
    return p;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, format("%s/suppress-%d", e.dir, port), port, mode == "raft"
            ? ["--raft-node-id", "1", "--raft-peers", format("1@127.0.0.1:%d", port + 100), "--raft-port", (port + 100).to!string] : spread(mode));
    scope (exit) s.stop();
    s.start(true).up;
    // (a raft node takes writes once it leads)
    if (!eventually(() => ask(port, q("SET", "probe", 1), q("DEL", "probe")).map!(r => r.toString).equal(["OK", ":1"])))
        throw new Exception("it takes no writes");
    auto c = new Raw(port, 5.seconds);
    scope (exit) c.close();
    auto rnd = Random(7);
    string[string] db;
    immutable t0 = clock;
    scope (exit) note(format("%s: %.1f s", mode, clock - t0));
    foreach (n; 0 .. PIPELINES)
    {
        auto p = make(rnd, db);
        foreach (piece; p.bytes.chunkBytes([size_t.max, 5000, p.bytes.length < 9000 ? 97 : 40_000].choice(rnd)))
            c.send(piece);
        c.expect(p.want, format("pipeline %d", n));
    }
}

private string[] chunkBytes(string s, size_t n)
{
    string[] r;
    for (; s.length; s = s[min($, n) .. $])
        r ~= s[0 .. min($, n)];
    return r;
}

int run(Env e) { return eachMode(e, ["1", "4", "raft"], 1, &one); }
