/// Blocking commands on a raft cluster: what the leader hands out is gone everywhere. [SHARDS,...]
///
/// 3 nodes, and a server alone to compare with. Every command of the family with data ready,
/// waiting for it, inside MULTI and timing out, in RESP2 and RESP3: the replies are those of the
/// server alone, and the followers have what the leader has. A crowd of consumers gets each item
/// once; the leader is killed and no item comes back.
module checks.raft_blocking;

import threads : hasThreads;
import lib;

private enum N = 5; // keys per case, so that several shards own some
private enum CROWD = 1.2; // seconds

/// A command of the family: what fills its key, and the command with a time limit in seconds.
private struct Case
{
    string name;
    string[][] function(string k) data;
    string[] function(string k, double limit) cmd;
}

private string[][] list(string k) { return [q("RPUSH", k, 1, 2, 3)]; }
private string[][] zset(string k) { return [q("ZADD", k, 1.5, "a", 2, "b", 3, "c")]; }
private string[][] stream(string k) { return [q("XADD", k, "1-1", "f", "v"), q("XADD", k, "1-2", "f", "w")]; }
private string other(string k) { return "{" ~ k ~ "}d"; }
private string none(string k) { return "{" ~ k ~ "}none"; }

private immutable Case[] CASES = [
    Case("BLPOP", &list, (k, t) => q("BLPOP", k, t)),
    Case("BRPOP", &list, (k, t) => q("BRPOP", none(k), k, t)),
    Case("BLMOVE", &list, (k, t) => q("BLMOVE", k, other(k), "LEFT", "RIGHT", t)),
    Case("BLMOVEM", &list, (k, t) => q("BLMOVEM", k, other(k), "LEFT", "LEFT", t, "EXACTLY", 2, "OBO")),
    Case("BRPOPLPUSH", &list, (k, t) => q("BRPOPLPUSH", k, other(k), t)),
    Case("BLMPOP", &list, (k, t) => q("BLMPOP", t, 2, none(k), k, "LEFT", "COUNT", 2)),
    Case("BZPOPMIN", &zset, (k, t) => q("BZPOPMIN", k, t)),
    Case("BZPOPMAX", &zset, (k, t) => q("BZPOPMAX", k, t)),
    Case("BZMPOP", &zset, (k, t) => q("BZMPOP", t, 1, k, "MIN")),
    Case("XREADGROUP", &stream, (k, t) => q("XREADGROUP", "GROUP", "g", "me", "COUNT", 1, "BLOCK", cast(int)(t * 1000), "STREAMS", k, ">"))
];
private enum HOWS = ["ready", "waited", "multi", "nothing"];

private string key(string name, string how, int resp, int i) { return format("%s:%s:%d:%d", name, how, resp, i); }

private Client open(ushort port, int resp)
{
    auto c = new Client(port);
    if (resp == 3)
        c("HELLO", 3);
    return c;
}

/// Wait until so many clients are blocked.
private void blocked(Client c, size_t n)
{
    if (!eventually(() => c("INFO").s.canFind(format("blocked_clients:%d\r\n", n))))
        throw new Exception(format("no %d clients blocked", n));
}

/// Everything a client sees, case by case: the same on a cluster and alone.
private string[string] script(ushort port, int resp, Report rep)
{
    auto a = open(port, resp);
    auto ws = CASES.map!(_ => open(port, resp)).array;
    string[string] seen;
    // every command at once, each on its own connection
    void each(void delegate(size_t n, ref immutable Case c) job)
    {
        void delegate()[] jobs;
        foreach (n, ref c; CASES)
            (size_t n, ref immutable Case c) { jobs ~= () => job(n, c); }(n, c);
        together(rep, jobs);
    }

    foreach (how; HOWS)
        foreach (i; 0 .. N)
        {
            void saw(string name, string what) { seen[name ~ " " ~ how] ~= what ~ "; "; }

            string[][] before, data;
            foreach (ref c; CASES)
            {
                immutable k = key(c.name, how, resp, i);
                if (c.name == "XREADGROUP")
                    before ~= q("XGROUP", "CREATE", k, "g", 0, "MKSTREAM");
                data ~= c.data(k);
            }
            a.many(before ~ (how == "ready" || how == "multi" ? data : null));
            if (how == "waited")
            {
                foreach (n, ref c; CASES)
                    ws[n].post(q("SET", "before", i), c.cmd(key(c.name, how, resp, i), 5), q("GET", "before"));
                blocked(a, CASES.length);
                immutable t = clock;
                a.many(data);
                each((n, ref c) {
                    foreach (_; 0 .. 3)
                        saw(c.name, ws[n].read().exact);
                    saw(c.name, clock - t < 2 ? "soon" : "late");
                });
                continue;
            }
            each((n, ref c) {
                immutable k = key(c.name, how, resp, i);
                if (how == "ready")
                    saw(c.name, ws[n].many(c.cmd(k, 5))[0].exact);
                else if (how == "multi")
                    saw(c.name, ws[n].atomic(c.cmd(k, 5), c.cmd(k, 5)).exact);
                else
                {
                    immutable t = clock;
                    saw(c.name, ws[n].many(c.cmd(k, .05))[0].exact);
                    immutable took = clock - t;
                    saw(c.name, took > .03 && took < 2 ? "in time" : "not in time");
                }
            });
        }
    auto w = ws[0];
    seen["errors"] = w.many(q("BLPOP", "x"), q("BLPOP", "x", "y"), q("BLPOP", "x", -1), q("BLMPOP", 1, 0, "x", "LEFT"),
            q("BLMPOP", 1, 1, "x", "UP"), q("BLMOVE", "x", "x", "UP", "LEFT", 1),
            q("XREADGROUP", "GROUP", "g", "c", "BLOCK", 10, "STREAMS", "x", ">"), q("BZPOPMIN", key("BLPOP", "ready", resp, 0), 1)).map!(r => r.exact).join("; ");
    // CLIENT UNBLOCK reaches a waiter
    immutable me = w("CLIENT", "ID").num;
    foreach (i; 0 .. N)
    {
        w.post(q("BLPOP", format("never%d", i), 5));
        blocked(a, 1);
        seen["unblock"] ~= a("CLIENT", "UNBLOCK", me, "ERROR").exact ~ "; " ~ w.read().exact ~ "; ";
    }
    return seen;
}

/// What a node has of all that.
private string[string] state(ushort port, int resp)
{
    auto c = new Client(port);
    scope (exit) c.close();
    string[string] r;
    foreach (ref x; CASES)
        foreach (how; HOWS)
            foreach (i; 0 .. N)
            {
                immutable k = key(x.name, how, resp, i);
                if (x.name == "XREADGROUP")
                {
                    auto v = c.many(q("XPENDING", k, "g"), q("XPENDING", k, "g", "-", "+", 9));
                    r[k] = v[0].exact ~ v[1].a.map!(e => format(" %s of %s, %s times", e.a[0], e.a[1], e.a[3])).join; // (not how long ago)
                }
                else if (x.name[1] == 'Z')
                    r[k] = c("ZRANGE", k, 0, -1).exact;
                else
                    r[k] = c.many(q("LRANGE", k, 0, -1), q("LRANGE", other(k), 0, -1)).map!(v => v.exact).join(" ");
            }
    return r;
}

/// Report the keys that differ.
private void same(Report rep, string what, string[string] got, string[string] want)
{
    auto wrong = want.keys.filter!(k => got.get(k, "nothing") != want[k]).array.sort;
    if (!wrong.empty)
        rep.fail(format("%s: %d of %d differ, e.g. %s:\n         %s\n         not %s", what, wrong.length, want.length, wrong[0],
                cut(got.get(wrong[0], "nothing")), cut(want[wrong[0]])));
}

/// 12 consumers on 4 lists, 4 producers: each item once. How many there were.
private long crowd(ushort port, Report rep)
{
    bool stop;
    int[string] taken;
    int[4] pushed;
    void eat(int n)
    {
        auto c = new Client(port);
        while (!stop)
        {
            auto r = c("BLPOP", format("q%d", n % 4), .2);
            if (r.a.length == 2)
                taken[r.a[1].s]++;
            else if (r.exact != "*-1")
                throw new Exception("crowd: BLPOP answers " ~ r.exact);
        }
    }

    void feed(int n)
    {
        auto c = new Client(port);
        for (immutable end = clock + CROWD; clock < end; pushed[n] += 3)
            c.many(q("RPUSH", format("q%d", n)) ~ iota(3).map!(j => format("%d:%d", n, pushed[n] + j)).array);
    }

    Task[] eaters;
    foreach (n; 0 .. 12)
        (int n) { eaters ~= guard(rep, () => eat(n)); }(n);
    together(rep, () => feed(0), () => feed(1), () => feed(2), () => feed(3));
    auto lens = iota(4).map!(i => q("LLEN", format("q%d", i))).array;
    if (!eventually(() => ask(port, lens).all!(r => r == ":0"), 5.seconds))
        rep.fail("crowd: the lists do not empty");
    stop = true; // (each has the reply to its last BLPOP before it ends)
    foreach (t; eaters)
        t.join();
    string[] wrong;
    foreach (n; 0 .. 4)
        foreach (j; 0 .. pushed[n])
        {
            immutable k = format("%d:%d", n, j);
            if (taken.get(k, 0) != 1)
                wrong ~= format("%s %d times", k, taken.get(k, 0));
        }
    immutable all = pushed[].sum;
    if (wrong.length || taken.length != all || all < 100)
        rep.fail(format("crowd: %d pushed, %d different ones taken; %s", all, taken.length, wrong[0 .. min($, 4)]));
    return all;
}

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    long items;
    auto r = new Raft(e, "rbl", port, sh);
    auto alone = new Server(e.bin, format("%s/rbl-%d", e.dir, port + 3), cast(ushort)(port + 3), "--shards", "1");
    scope (exit)
    {
        r.stopAll();
        alone.stop();
    }
    try
    {
        alone.start(true).up;
        immutable lead = r.leader;
        immutable at = r.nodes[lead].port;
        foreach (resp; [2, 3])
        {
            immutable what = format("RESP%d, ", resp);
            string[string] got, want;
            together(rep, { got = script(at, resp, rep); }, { want = script(alone.port, resp, rep); });
            same(rep, what ~ "replies unlike those of a server alone", got, want);
            r.level;
            auto has = state(at, resp);
            foreach (i, n; r.nodes)
                if (i != lead)
                    same(rep, what ~ "a follower unlike the leader", state(n.port, resp), has);
            same(rep, what ~ "keys unlike those of a server alone", has, state(alone.port, resp));
            if (!rep.ok) // (each wait could last its 5 s)
                break;
        }
        foreach (c; [q("BLPOP", "x", .1), q("BZPOPMIN", "x", .1), q("XREADGROUP", "GROUP", "g", "c", "BLOCK", 10, "STREAMS", "x", ">")])
        {
            auto a = ask(r.nodes[(lead + 1) % 3].port, c)[0].toString;
            if (!a.startsWith("-READONLY"))
                rep.fail(c[0] ~ " on a follower: " ~ a);
        }
items = crowd(at, rep);
r.nodes[lead].stop();
        rep.want("items left on the next leader", ask(r.nodes[r.leader(lead)].port, iota(4).map!(i => q("LLEN", format("q%d", i))).array)
                .map!(a => a.toString).array, ":0".repeat(4).array);
    }
    catch (Exception x)
        rep.fail(x.msg);
return rep.end(format("%s shard(s), %d items through the crowd", sh, items)) == 0;
}

int run(Env e)
{
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        ok &= one(e, s, cast(ushort)(e.port + 10 * i));
    return !ok;
}
