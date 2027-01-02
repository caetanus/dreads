/// The log of a node with one shard has commands whose keys a node with more has on several: RENAME, BITOP, LMOVE,
/// ZUNIONSTORE, a transaction or script with them, and SWAPDB. A node with shards never lets them in, but it must
/// apply them: started again with more shards (or threads), or beside a leader with one. Up to v0.13.16 it ran
/// them on a single shard, without a word, and most of those keys were wrong from then on. [MODES ...]
module checks.raft_grown;

import lib;
import core.sys.posix.signal : SIGCONT, SIGKILL, SIGSTOP;

private enum N = 24; // (so that every pair of shards has some)

int run(Env e)
{
    int bad;
    Raft.usual = true;
    foreach (i, m; e.args.length ? e.args : ["4", "3", "T4"])
    {
        auto rep = new Report;
        again(e, rep, m, cast(ushort)(e.port + i * 10));
        bad |= rep.end("one shard, then " ~ m);
    }
    auto rep = new Report;
    beside(e, rep, cast(ushort)(e.port + 40));
    return bad | rep.end("beside a leader with one shard");
}

/// (database, command)
private string[][] commands()
{
    string[][] all;
    foreach (i; 0 .. N)
        foreach (l; ["SET a# xy", "SET b# zw", "BITOP OR bo# a# b#", "RPUSH l# 1 2 3", "RPOPLPUSH l# m#", "LMOVE l# n# LEFT LEFT",
                "PEXPIRE a# 5000000", "RENAME a# r#", "SADD s# 1 2 3", "SADD t# 2 3", "SINTERSTORE si# s# t#", "SMOVE s# mv# 1",
                "ZADD z# 1 a 2 b", "ZADD y# 3 a", "ZUNIONSTORE zu# 2 z# y#", "ZRANGESTORE zr# z# 0 -1", "COPY b# c#",
                "PFADD p# a b", "PFMERGE pm# p#", "SORT s# STORE so#", "MSET q# 1 w# 2", "DEL y# t#", "COPY b# cd# DB 3",
                "HSET h# title word g 1", "HPEXPIRE h# 5000000 FIELDS 1 g", "RENAME h# k#", "XADD x# 1-1 f v",
                "XGROUP CREATE x# g 0", "XREADGROUP GROUP g c STREAMS x# >", "RENAME x# xr#", "RENAMENX b# r#", "LMPOP 2 none# m# LEFT"])
            all ~= l.replace("#", i.to!string).split(" ");
    foreach (i; 0 .. N)
    {
        all ~= ["EVAL", "redis.call('SET', KEYS[1], 's') return redis.call('RENAME', KEYS[1], KEYS[2])", "2", format("ev%d", i), format("ew%d", i)];
        all ~= [["MULTI"], ["SET", format("mu%d", i), "1"], ["RENAME", format("mu%d", i), format("mw%d", i)], ["SELECT", "3"],
            ["RPUSH", format("ml%d", i), "1", "2"], ["LMOVE", format("ml%d", i), format("mk%d", i), "LEFT", "LEFT"],
            ["SELECT", "0"], ["INCR", format("mw%d", i)], ["EXEC"]];
    }
    return all ~ [["SWAPDB", "3", "5"]];
}

/// All there is, a line for each key.
private string[] held(ushort port)
{
    auto c = new Client(port, 20.seconds);
    cast(void) c("READONLY");
    string[] o;
    foreach (db; ["0", "3", "5"])
    {
        cast(void) c("SELECT", db);
        foreach (k; c("KEYS", "*").a.map!(x => x.toString).array.sort)
            if (k != "up" && !k.startsWith("lvl") && !k.startsWith("{"))
                o ~= format("%s %s: %s", db, k, [c("DEBUG", "DIGEST-VALUE", k), c("PEXPIRETIME", k), c("TYPE", k)].map!(x => x.toString).join(" "));
    }
    return o;
}

private void same(Report rep, string what, string[] had, string[] has)
{
    auto gone = had.filter!(x => !has.canFind(x)).array, more = has.filter!(x => !had.canFind(x)).array;
    rep.want(what ~ ": keys there were", had.length > N * 15, true);
    rep.want(format("%s: of %d keys, lost or not the same %s", what, had.length, gone[0 .. min($, 3)]), gone.length, 0);
    rep.want(format("%s: that should not be there %s", what, more[0 .. min($, 3)]), more.length, 0);
}

private void write(Report rep, ushort port)
{
    auto c = new Client(port, 20.seconds);
    auto all = commands();
    foreach (i, a; c.many(all))
        if (a.err)
            rep.fail(all[i].join(" ") ~ ": " ~ a.toString);
}

private void again(Env e, Report rep, string mode, ushort port)
{
    auto r = new Raft(e, "raft-grown-" ~ mode, port, "1", 1);
    scope (exit) r.stopAll();
    cast(void) r.leader;
    write(rep, port);
    auto had = held(port);
    auto n = r.nodes[0];
    n.stop(SIGKILL);
    n.opts = modeOf(mode, 0) ~ n.opts[2 .. $];
    n.start(false).up;
    cast(void) r.leader; // (what the log has is applied before it takes a write)
    same(rep, mode, had, held(port));
}

private void beside(Env e, Report rep, ushort port)
{
    auto r = new Raft(e, "raft-grown-beside", port, "1/4/T4", 3);
    scope (exit) r.stopAll();
    int lead = r.leader;
    foreach (_; 0 .. 30)
    {
        if (lead == 0)
            break;
        r.nodes[lead].signal(SIGSTOP);
        immutable next = r.leader(lead);
        r.nodes[lead].signal(SIGCONT);
        lead = next;
    }
    if (lead != 0)
        return rep.fail("the node with one shard never led");
    auto c = new Client(port, 20.seconds);
    rep.want("FT.CREATE", c("FT.CREATE", "ix", "PREFIX", "1", "k", "SCHEMA", "title", "TEXT").toString, "OK");
    r.level;
    // who keeps copies of what those nodes have is told
    Client[] near;
    foreach (n; r.nodes[1 .. $])
    {
        auto t = new Client(n.port, 20.seconds);
        cast(void) t("HELLO", "3");
        cast(void) t("READONLY");
        rep.want("CLIENT TRACKING", t("CLIENT", "TRACKING", "ON").toString, "OK");
        foreach (i; 0 .. N)
            cast(void) t("GET", format("r%d", i));
        near ~= t;
    }
    write(rep, port);
    r.level;
    auto had = held(port);
    foreach (i, n; r.nodes[1 .. $])
    {
        immutable what = ["4", "T4"][i];
        same(rep, what, had, held(n.port));
        bool[string] told;
        cast(void) eventually({
            near[i].post(["PING"]);
            for (;;)
            {
                auto a = near[i].read().toString;
                if (a == "PONG")
                    break;
                foreach (k; 0 .. N)
                    if (a.canFind(format("r%d]", k)) || a.canFind(format("r%d,", k)) || a.canFind(format("r%d ", k)))
                        told[format("r%d", k)] = true;
            }
            return told.length == N;
        }, 5.seconds, 20.msecs);
        rep.want(what ~ ": told of a key that changed", told.length, N);
        auto f = new Client(n.port, 20.seconds);
        cast(void) f("READONLY");
        string found;
        cast(void) eventually({ found = f("FT.SEARCH", "ix", "word", "LIMIT", "0", "0").toString; return found.canFind(N.to!string); }, 5.seconds, 20.msecs);
        rep.want(what ~ ": found by the index", found, format("[:%d]", N));
    }
}
