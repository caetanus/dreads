/// What other clients send while a script holds a shard is answered, and the server lives on. [CASE,...]
///
/// 1 and 4 shards: commands that concern every shard, from six connections. "raft": a snapshot that
/// a follower makes meanwhile has the writes put aside, and while writes keep coming each of them
/// is in it, or in the log behind it, once.
module checks.while_script;

import lib, state, threads;
import std.file : exists, timeLastModified;
import std.path : buildPath;

/// Holds the shards of its keys for about a quarter of a second, calling now and then (its clock
/// stands still, so it counts).
private enum SCRIPT = "local n=0 repeat n=n+1 for i=1,50000 do end redis.call(ARGV[1],KEYS[n%#KEYS+1]) until n==300 return n";

private string key(int i) { return format("k%d", i); }

/// Start one, and wait until it holds the first of its keys. To join.
private Task script(ushort port, string[] keys, string call, Report rep)
{
    auto t = guard(rep, {
        auto r = (new Client(port, 15.seconds)).many(q("EVAL", SCRIPT, keys.length, keys, call))[0];
        if (r != ":300")
            throw new Exception("the script was answered " ~ r.toString);
    });
    held(port, keys[0]);
    return t;
}

private void answered(Env e, ushort port, string shards, Report rep)
{
    auto s = new Server(e.bin, format("%s/wscript-%s", e.dir, shards), port, shards.options ~ ["--appendonly", "yes"]);
    scope (exit) s.stop();
    s.start(true).up;
    auto keys = iota(8).map!key.array;
    foreach (cmd; [q("INFO"), q("ACL", "SETUSER", "u", "on"), q("BGREWRITEAOF"), q("EVALSHA", "SHA", 0), q("SCRIPT", "EXISTS", "SHA"),
            q("CONFIG", "SET", "maxmemory", 0), q("FLUSHALL"), q("PUBLISH", "a", "b")])
    {
        auto bad = new Report;
        immutable sha = ask(port, q("SCRIPT", "LOAD", "return 1"))[0].s;
        auto line = cmd.map!(a => a == "SHA" ? sha : a).array;
        foreach (_; 0 .. 2)
        {
            auto t = script(port, keys, "INCR", bad);
            auto cs = iota(6).map!(i => new Client(port, 8.seconds)).array;
            foreach (c; cs)
                c.post(line);
            if (!t.running)
                bad.fail("the script was over before the others came");
            foreach (c; cs)
                try
                    c.read();
                catch (Exception x)
                    bad.fail(x.msg);
            t.join();
            if (!bad.ok)
                break;
        }
        try
            ask(port, q("PING") ~ keys.map!(k => q("GET", k)).array);
        catch (Exception x)
            bad.fail("afterwards: " ~ x.msg);
        if (bad.end(format("%s shard(s), %-(%s %)", shards, cmd)))
        {
            rep.fail(cmd[0]);
            s.again; // (for the others)
        }
    }
}

private void snapshot(Env e, ushort port, Report rep)
{
    auto r = new Raft(e, "wscriptr", port, "4");
    scope (exit) r.stopAll();
    immutable lead = r.leader, slow = (lead + 1) % 3;
    auto c = r.client(lead);
    auto f = r.nodes[slow];
    auto keys = iota(64).map!key.array;
    c.many(keys.map!(k => q("SET", k, 0)).array ~ keys.map!(k => q("SET", k ~ "n", 0)).array);
    r.level;
    immutable snap = f.dir.buildPath("dreads.aof.raft.raftsnap");
    // all keys of the follower, started again, have this value
    void look(string what, string suffix, long v)
    {
        r.level;
        auto got = ask(f.port, keys.map!(k => q("GET", k ~ suffix)).array);
        immutable bad = got.count!(g => g != v.to!string);
        if (bad)
            rep.fail(format("%s, after a restart: %d of %d keys are not %d, e.g. %s", what, bad, keys.length, v, got.filter!(g => g != v.to!string).front));
    }

    foreach (n; 1 .. 5)
    {
        immutable old = snap.exists ? snap.timeLastModified.stdTime : 0;
        auto t = script(f.port, [key(n)], "GET", rep);
        foreach (a; c.many(keys.map!(k => q("SET", k, n)).array))
            if (a != "OK")
                rep.fail("SET on the leader: " ~ a.toString);
        rep.want("RAFT COMPACT", ask(f.port, q("RAFT", "COMPACT"))[0].toString, "OK");
        t.join();
        if (!onChange(f.dir, () => snap.exists && snap.timeLastModified.stdTime != old))
            throw new Exception("no snapshot");
        f.again;
        look(format("round %d", n), "", n);
        if (!rep.ok)
            return;
    }
    // and while writes keep coming
    immutable end = clock + 2;
    long n;
    together(rep, {
        while (clock < end)
        {
            foreach (a; c.many(keys.map!(k => q("INCR", k ~ "n")).array))
                if (a.type != ':')
                    throw new Exception("INCR on the leader: " ~ a.toString);
            n++;
        }
    }, {
        auto x = new Client(f.port);
        while (clock < end)
            x("RAFT", "COMPACT");
    });
    r.level;
    f.again;
    look("INCR under RAFT COMPACT", "n", n);
}

int run(Env e)
{
    bool ok = true;
    foreach (i, name; e.args.length ? e.args[0].split(",") : e.withThreads("1", "4") ~ "raft")
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 10 * i);
        try
            name == "raft" ? snapshot(e, port, rep) : answered(e, port, name, rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(name == "raft" ? "raft, snapshot of a follower" : name ~ " shard(s)") == 0;
    }
    return !ok;
}
