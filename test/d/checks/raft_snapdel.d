/// What was deleted while a follower was cut off is gone there too. [SHARDS,...]
///
/// It is no longer in the log, so the follower only has the leader's snapshot to tell: users,
/// functions, keys; and whoever was logged in there as a deleted user is put out. The same after
/// a restart. Then scripts that write while others upload scripts and functions: nobody waits long.
module checks.raft_snapdel;

import threads : hasThreads;
import lib;
import core.sys.posix.signal : SIGCONT, SIGSTOP;
import std.file : exists, mkdirRecurse, rmdirRecurse;
import std.typecons : tuple;

private enum LOAD = 2.0; // seconds of scripts amid uploads

private string code(string lib, string fn, int n)
{
    return format("#!lua name=%s\nredis.register_function('%s', function() return %d end)", lib, fn, n);
}

/// What a node has of all that is looked at.
private string state(ushort port, string sha)
{
    auto a = ask(port, q("ACL", "USERS"), q("FUNCTION", "LIST"), q("SCRIPT", "EXISTS", sha), q("GET", "gone"), q("GET", "stays"));
    return format("users %s, libraries %s, script %s, keys %s %s", a[0].a.map!(x => x.s).array.sort, a[1].a.map!(x => x.a[1].s).array.sort, a[2], a[3], a[4]);
}

private void deletions(Raft r, Report rep)
{
    immutable lead = r.leader, slow = (lead + 1) % 3;
    auto c = r.client(lead);
    foreach (u; ["gone", "back", "stays"])
        rep.want("a user", c("ACL", "SETUSER", u, "on", "nopass", "~*", "+@all").s, "OK");
    foreach (i, l; ["lgone", "lnew", "lstays"])
        rep.want("a library", c("FUNCTION", "LOAD", code(l, "f" ~ l, cast(int) i)).s, l);
    immutable sha = c("SCRIPT", "LOAD", "return 'old'").s;
    c.many(q("SET", "gone", 1), q("SET", "stays", 1));
    r.level;
    enum before = `users ["back", "default", "gone", "stays"], libraries ["lgone", "lnew", "lstays"], script [:1], keys 1 1`;
    enum after = `users ["back", "default", "stays"], libraries ["lnew", "lstays"], script [:1], keys nil 1`;
    if (!eventually(() => state(r.nodes[slow].port, sha) == before))
        rep.want("before", state(r.nodes[slow].port, sha), before);
    auto inside = r.client(slow);
    rep.want("login", inside("AUTH", "gone", "x").s, "OK");

    r.nodes[slow].signal(SIGSTOP);
    {
        scope (exit) r.nodes[slow].signal(SIGCONT);
        foreach (i; 0 .. 40) // more than what goes out unanswered to a node
            c.many(iota(1000).map!(j => q("SET", format("k%d", j), i)).array);
        rep.want("users deleted", c("ACL", "DELUSER", "gone", "back").toString, ":2");
        c("ACL", "SETUSER", "back", "on", "nopass", "~a", "+get");
        c("FUNCTION", "DELETE", "lgone");
        c("FUNCTION", "LOAD", "REPLACE", code("lnew", "flnew", 7));
        c("DEL", "gone");
        r.compact(lead);
    }
    string end = "still served";
    if (eventually({
            try
                inside("SET", "x", 1);
            catch (Exception x)
            {
                end = x.msg;
                return true;
            }
            return false;
        }, 10.seconds, 20.msecs))
        rep.want("who was logged in as the deleted user", end, "connection closed");
    else
        rep.fail("who was logged in as the deleted user is still served");

    void look(string when)
    {
        r.level;
        foreach (i, n; r.nodes)
            if (!eventually(() => state(n.port, sha) == after, 3.seconds))
                rep.want(format("%s, %s node", when, i == slow ? "cut-off" : "other"), state(n.port, sha), after);
    }

    look("after the snapshot");
    foreach (n; r.nodes)
        n.stop();
    foreach (n; r.nodes)
        n.start();
    immutable now = r.leader;
    look("after a restart");
    c = r.client(now);
    rep.want("the new function", c("FCALL", "flnew", 0).toString, ":7");
    if (!c("FUNCTION", "LOAD", code("lnew", "x", 1)).toString.startsWith("-ERR Library"))
        rep.fail("a library is loaded twice");
    if (!r.client((now + 1) % 3)("FUNCTION", "LOAD", code("other", "x", 1)).toString.startsWith("-READONLY"))
        rep.fail("a follower loads a library");
}

private string uploads(Raft r, Report rep)
{
    immutable lead = r.leader, end = clock + LOAD;
    long[3] n;
    double[3] worst = 0;
    int[2] last;
    void work(int kind, int k)
    {
        auto c = r.client(lead);
        for (int i = 1; clock < end; i++)
        {
            immutable t = clock;
            immutable w = format("w%d", k);
            auto a = kind == 0 ? c("EVAL", "redis.call('INCR',KEYS[1]) return redis.call('INCR',KEYS[2])", 2, format("a%d", k), format("b%d", k))
                : kind == 1 ? c("SCRIPT", "LOAD", format("return %d", i % 50 + 1000 * k)) : c("FUNCTION", "LOAD", "REPLACE", code(w, w, i));
            n[kind]++;
            worst[kind] = max(worst[kind], clock - t);
            if (a.err)
                throw new Exception("amid uploads: " ~ a.toString);
            if (kind == 2)
                last[k] = i;
        }
    }

    void delegate()[] jobs;
    foreach (x; [tuple(0, 0), tuple(0, 1), tuple(0, 2), tuple(0, 3), tuple(1, 0), tuple(1, 1), tuple(2, 0), tuple(2, 1)])
        (int kind, int k) { jobs ~= () => work(kind, k); }(x[0], x[1]);
    together(rep, jobs);
    // How many get done in all is the pace of the storage; that uploads keep up with the scripts is ours.
    if (worst[].maxElement >= 2 || n[].minElement <= 25 || n[1 .. $].minElement * 10 < n[0])
        rep.fail(format("somebody waits long: %s done, at most %(%.2f %) s", n, worst[]));
    r.level;
    foreach (i, node; r.nodes)
        if (!eventually(() => ask(node.port, q("FCALL", "w0", 0), q("FCALL", "w1", 0)).map!(a => a.toString).array == last[].map!(x => format(":%d", x)).array, 3.seconds))
            rep.fail(format("node %d does not have the last functions", i));
    return format("%d scripts, %d and %d uploads, at most %.2f s", n[0], n[1], n[2], worst[].maxElement);
}

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    string done;
    auto r = new Raft(e, "rdel", port, sh);
    scope (exit) r.stopAll();
    try
    {
        deletions(r, rep);
        done = uploads(r, rep);
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s shard(s), %s", sh, done)) == 0;
}

int run(Env e)
{
    // In memory: every write waits for the storage of two nodes, and a disk that is busy tidying itself up
    // is up to seven times slower than the same disk a minute later.
    if ("/dev/shm".exists)
        e.dir = format("/dev/shm/dreads-snapdel-%d", e.port);
    scope (exit)
        if (e.dir.startsWith("/dev/shm/") && e.dir.exists)
            e.dir.rmdirRecurse;
    e.dir.mkdirRecurse;
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        ok &= one(e, s, cast(ushort)(e.port + 10 * i));
    return !ok;
}
