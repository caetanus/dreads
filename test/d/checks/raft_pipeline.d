/// Pipelines of a raft leader: every reply in its place, every command after the ones before it. [SHARDS,...]
///
/// 3 nodes. Clients on every shard send random pipelines (writes, reads, MULTI, errors,
/// CLIENT REPLY SKIP, RESP2 and RESP3), each over keys of its own, and compare with a model;
/// then every node must have what the model has.
module checks.raft_pipeline;

import threads : hasThreads;
import lib;
import std.random : Random, uniform, uniform01;

private enum CLIENTS = 12;
private enum LOAD = 2.5; // seconds

/// One client: what it sends, and what it knows its keys to be.
private struct Model
{
    int n;
    Random rnd;
    string none; // nil, in its protocol
    string[string] has;

    private T pick(T)(T[] from...) { return from[uniform(0, $, rnd)]; }

    /// A command, and its reply with the type byte before it; "-" is any error.
    string one(out string[] cmd, bool inside = false)
    {
        immutable k = format("p%d:%d", n, uniform(0, 8, rnd));
        immutable how = uniform01(rnd);
        auto v = k in has;
        string want;
        if (how < .35)
        {
            cmd = q("SET", k, uniform(0, 1000, rnd));
            has[k] = cmd[2];
            want = "+OK";
        }
        else if (how < .5 && (v is null || (*v).length < 100))
        {
            has[k] = ((v is null ? 0 : (*v).to!long) + 1).to!string;
            cmd = q("INCR", k);
            want = ":" ~ has[k];
        }
        else if (how < .55)
        {
            cmd = q("DEL", k);
            want = v is null ? ":0" : ":1";
            has.remove(k);
        }
        else if (how < .6)
        {
            cmd = q("GETEX", k, "EX", 1000);
            want = v is null ? none : "$" ~ *v;
        }
        else if (how < .62)
        {
            has[k] = uniform01(rnd) < .2 ? "x".replicate(30_000) : "7";
            cmd = q("SET", k, has[k]);
            want = "+OK";
        }
        else if (how < .65 && v !is null)
        {
            cmd = q("LPUSH", k, 1);
            want = "-";
        }
        else if (how < .7 && !inside)
        {
            cmd = q("PING");
            want = "+PONG";
        }
        else if (how < .73 && !inside)
        {
            cmd = q("NOSUCH");
            want = "-";
        }
        else
        {
            cmd = q("GET", k);
            want = v is null ? none : "$" ~ *v;
        }
        return want;
    }
}

/// Is that the reply? `want` has several for an EXEC.
private bool same(const R got, string[] want, bool many)
{
    if (many)
        return got.wire == '*' && got.a.length == want.length && iota(want.length).all!(i => same(got.a[i], want[i .. i + 1], false));
    immutable w = want[0];
    return w == "-" ? got.err : got.nil ? got.exact == w : got.wire == w[0] && got.s == w[1 .. $];
}

private void client(ushort port, ref Model m, double end, ref long sent)
{
    static struct Want
    {
        string[] replies;
        bool many;
    }

    auto c = new Client(port);
    if (m.n % 2)
        c("HELLO", 3);
    while (clock < end)
    {
        string[][] cmds;
        Want[] want;
        void put(string[] cmd, string reply)
        {
            cmds ~= cmd;
            want ~= Want([reply]);
        }

        foreach (_; 0 .. m.pick(1, 3, 20, 200))
        {
            string[] cmd;
            if (uniform01(m.rnd) < .03)
            {
                string[] inner;
                put(q("MULTI"), "+OK");
                foreach (__; 0 .. 3)
                {
                    inner ~= m.one(cmd, true);
                    put(cmd, "+QUEUED");
                }
                cmds ~= q("EXEC");
                want ~= Want(inner, true);
                continue;
            }
            immutable skip = uniform01(m.rnd) < .03;
            if (skip)
                cmds ~= q("CLIENT", "REPLY", "SKIP");
            immutable w = m.one(cmd);
            cmds ~= cmd;
            if (!skip)
                want ~= Want([w]);
        }
        put(q("ECHO", "end"), "$end");
        c.post(cmds);
        foreach (i, w; want)
        {
            auto got = c.read();
            if (!same(got, w.replies, w.many))
                throw new Exception(format("client %d, reply %d of %d: %.60s, not %-(%.60s %)", m.n, i, want.length, got.exact, w.replies));
        }
        sent += cmds.length;
    }
}

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    long sent;
    auto r = new Raft(e, "rpipe", port, sh);
    scope (exit) r.stopAll();
    try
    {
        immutable at = r.nodes[r.leader].port;
        immutable end = clock + LOAD;
        auto ms = iota(CLIENTS).map!(n => Model(n, Random(n + 1), n % 2 ? "_-1" : "$-1")).array;
        void delegate()[] jobs;
        foreach (n; 0 .. CLIENTS)
            (int n) { jobs ~= () => client(at, ms[n], end, sent); }(n);
        together(rep, jobs);
        if (rep.ok) // (else a model is ahead of what was answered)
        {
            r.level;
            auto keys = iota(CLIENTS * 8).map!(i => format("p%d:%d", i / 8, i % 8)).array;
            foreach (i, n; r.nodes)
            {
                auto got = ask(n.port, keys.map!(k => q("GET", k)).array);
                auto wrong = iota(keys.length).filter!(j => got[j].toString != ms[j / 8].has.get(keys[j], "nil")).array;
                if (wrong.length)
                    rep.fail(format("node %d: %d of %d keys differ, e.g. %s: %.60s", i, wrong.length, keys.length, keys[wrong[0]], got[wrong[0]].toString));
            }
        }
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s shard(s), %d commands", sh, sent)) == 0;
}

int run(Env e)
{
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        ok &= one(e, s, cast(ushort)(e.port + 10 * i));
    return !ok;
}
