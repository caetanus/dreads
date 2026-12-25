/// What the stream groups have pending is the same on every raft node, also on one rebuilt from
/// a snapshot and on one that replays its log. Claims depend on how long an entry has been
/// waiting: each node must see the time of the log. [SHARDS]
module checks.raft_streams;

import lib;
import std.datetime.systime : Clock;
import std.math : abs;

private enum K = 12;

private void work(Client c, int lo)
{
    string id(int i) { return format("%d-1", i); }

    foreach (k; 0 .. K)
    {
        immutable s = format("s%d", k);
        c.many(iota(lo, lo + 20).map!(i => q("XADD", s, id(i), "f", i)).array);
        c("XGROUP", "CREATE", s, "g", "0");
        c("XREADGROUP", "GROUP", "g", "a", "COUNT", 15, "STREAMS", s, ">");
    }
    Thread.sleep(120.msecs); // (what is tested: some are old enough below, some are not)
    foreach (k; 0 .. K)
    {
        immutable s = format("s%d", k), how = ["KEEPREF", "DELREF", "ACKED"][k % 3];
        c("XREADGROUP", "GROUP", "g", "b", "COUNT", 3, "STREAMS", s, ">");
        c("XCLAIM", s, "g", "c", 100, iota(lo, lo + 20, 2).map!id.array);
        c("XAUTOCLAIM", s, "g", "d", 100 + k, 0, "COUNT", 4);
        c("XACK", s, "g", id(lo + 3));
        c("XDEL", s, id(lo + 5), id(lo + 6));
        c("XACKDEL", s, "g", how, "IDS", 2, id(lo + 4), id(lo + 5));
        c("XDELEX", s, how, "IDS", 2, id(lo + 7), id(lo + 3));
    }
}

/// What one node has of one stream; the time each entry was delivered apart.
private struct Seen
{
    string what;
    double[] when;
}

private Seen[] state(Client c)
{
    Seen[] r;
    foreach (k; 0 .. K)
    {
        immutable s = format("s%d", k), t = Clock.currStdTime / 1e4; // ms
        auto p = c("XPENDING", s, "g", "-", "+", 999);
        Seen x;
        foreach (e; p.a)
        {
            x.what ~= format("%s %s %s;", e.a[0], e.a[1], e.a[3]);
            x.when ~= t - e.a[2].num;
        }
        x.what ~= c("XINFO", "GROUPS", s).toString ~ c("XRANGE", s, "-", "+").toString;
        r ~= x;
    }
    return r;
}

int run(Env e)
{
    immutable sh = e.args.length ? e.args[0] : "4";
    auto rep = new Report;
    auto r = new Raft(e, "rstr", e.port, sh);
    scope (exit) r.stopAll();

    void same(string stage)
    {
        r.level;
        auto s = iota(3).map!(i => state(r.client(i))).array;
        foreach (k; 0 .. K)
        {
            if (s[0][k].when.length == 0)
                rep.fail(format("%s: nothing pending in s%d", stage, k));
            foreach (i; 1 .. 3)
            {
                if (s[i][k].what != s[0][k].what)
                    rep.fail(format("%s: s%d on node %d: %s, on node 0: %s", stage, k, i, cut(s[i][k].what), cut(s[0][k].what)));
                else if (iota(s[0][k].when.length).any!(j => abs(s[i][k].when[j] - s[0][k].when[j]) > 60))
                    rep.fail(format("%s: s%d on node %d was delivered at another time", stage, k, i));
            }
        }
    }

    immutable lead = r.leader;
    work(r.client(lead), 1);
    same("as applied");
    auto others = iota(3).filter!(i => i != lead).array;
    r.compact(others[0]);
    foreach (i; others) // one comes back from its snapshot, one from its log; one at a time
    {
        r.nodes[i].stop();
        r.nodes[i].start().up;
        r.level;
    }
    same("from snapshot and from log");
    work(r.client(r.leader), 100);
    same("after more claims");
    return rep.end(sh ~ " shard(s)");
}
