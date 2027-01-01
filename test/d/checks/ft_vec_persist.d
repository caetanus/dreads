/// A Search index with a VECTOR field answers the same after a restart, and on every raft node. [CASE,...]
///
/// 1 and 4 shards: documents added, changed and deleted, a restart from the log, one from a
/// rewritten log with more behind it. Raft: the followers agree with the leader, one that was away
/// is brought up by a snapshot, and all of them start again. The search is exhaustive (EF_RUNTIME
/// above the number of documents), so the answers have to be identical, distances too.
module checks.ft_vec_persist;

import lib, raw, state, threads;
import std.random : Random, uniform;

private enum DIM = 8, QUERIES = 40; // (enough of them that most documents are an answer)

private struct Vectors
{
    Random rnd;
    string next()
    {
        float[DIM] v;
        foreach (ref x; v)
            x = uniform(-1.0f, 1.0f, rnd);
        return (cast(const(char)[]) v[]).idup;
    }
}

private string[] create()
{
    return q("FT.CREATE", "vi", "PREFIX", 1, "p:", "SCHEMA", "t", "TAG", "v", "VECTOR", "HNSW", 6, "TYPE", "FLOAT32", "DIM", DIM, "DISTANCE_METRIC", "COSINE");
}

private string[] doc(int i, string tag, string v) { return q("HSET", format("p:%d", i), "t", tag, "v", v); }

/// The nearest to each of `wanted`, of all and of those with a tag.
private string[] nearest(Client c, string[] wanted)
{
    string[] r;
    foreach (v; wanted)
        foreach (query; ["*=>[KNN 5", "@t:{a}=>[KNN 3"])
        {
            auto a = c("FT.SEARCH", "vi", query ~ " @v $q EF_RUNTIME 1000 AS d]", "PARAMS", 2, "q", v, "SORTBY", "d", "RETURN", 1, "d", "DIALECT", 2);
            if (a.a.length != (query[0] == '*' ? 11 : 7))
                throw new Exception("FT.SEARCH: " ~ a.toString);
            r ~= a.toString;
        }
    return r;
}

private void compare(Report rep, string what, string[] got, string[] want)
{
    auto d = iota(want.length).filter!(i => got[i] != want[i]).array;
    if (d.length)
        rep.fail(format("%s: %d of %d answers differ, e.g. %s, want %s", what, d.length, want.length, got[d[0]], want[d[0]]));
}

private void does(Client c, string[][] cmds)
{
    foreach (i, r; c.many(cmds))
        if (r.err)
            throw new Exception(format("%s: %s", cmds[i][0], r));
}

private void alone(Env e, string shards, ushort port, Report rep)
{
    auto vs = Vectors(Random(1));
    auto wanted = iota(QUERIES).map!(_ => vs.next).array;
    auto s = new Server(e.bin, format("%s/vpaof%s", e.dir, shards), port, shards.spread ~ ["--appendonly", "yes"]);
    scope (exit) s.stop();
    Client c;
    void restart()
    {
        c.post(q("SHUTDOWN"));
        if (!s.ends(15.seconds))
            throw new Exception("SHUTDOWN does not end it");
        gone(port);
        s.start().up;
        c = new Client(port);
    }

    s.start(true).up;
    c = new Client(port);
    does(c, [create] ~ iota(400).map!(i => doc(i, i % 2 ? "b" : "a", vs.next)).array);
    does(c, iota(0, 400, 7).map!(i => q("DEL", format("p:%d", i))).array);
    does(c, iota(1, 400, 11).map!(i => q("HSET", format("p:%d", i), "v", vs.next)).array);
    auto before = nearest(c, wanted);
    restart();
    compare(rep, "after a restart", nearest(c, wanted), before);
    c("BGREWRITEAOF");
    rep.want("the rewrite", c.rewritten, "ok");
    does(c, [doc(1000, "a", wanted[0])]);
    before = nearest(c, wanted);
    if (!before[0].canFind("p:1000"))
        rep.fail("a document is not the nearest to its own vector: " ~ before[0]);
    restart();
    compare(rep, "after a rewrite and a restart", nearest(c, wanted), before);
}

private void raft(Env e, string shards, ushort port, Report rep)
{
    auto vs = Vectors(Random(2));
    auto wanted = iota(QUERIES).map!(_ => vs.next).array;
    auto r = new Raft(e, "vpraft", port, shards);
    scope (exit) r.stopAll();
    immutable lead = r.leader, away = (lead + 1) % 3;
    auto c = r.client(lead);
    void same(string what, string[] want, int[] nodes...)
    {
        r.level;
        foreach (i; nodes)
            compare(rep, format("%s, node %d", what, i), nearest(r.client(i), wanted), want);
    }

    does(c, [create] ~ iota(300).map!(i => doc(i, i % 2 ? "b" : "a", vs.next)).array);
    same("replicated", nearest(c, wanted), 0, 1, 2);
    r.nodes[away].stop();
    does(c, iota(300, 360).map!(i => doc(i, "a", vs.next)).array);
    r.compact(lead); // (what it missed is no longer in the log)
    does(c, iota(360, 370).map!(i => doc(i, "b", vs.next)).array);
    auto want = nearest(c, wanted);
    gone(r.nodes[away].port);
    r.nodes[away].start();
    same("from a snapshot", want, away);
    foreach (n; r.nodes)
        n.stop();
    foreach (n; r.nodes)
    {
        gone(n.port);
        n.start();
    }
    same("after a restart of all", want, 0, 1, 2);
}

int run(Env e)
{
    bool ok = true;
    foreach (i, name; e.args.length ? e.args[0].split(",") : ["1", "4", "raft1", "raft4"] ~ (e.bin.hasThreads ? ["T4", "raftT4"] : null))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 10 * i);
        try
        {
            if (name.startsWith("raft"))
                raft(e, name[4 .. $], port, rep);
            else
                alone(e, name, port, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(name) == 0;
    }
    return !ok;
}
