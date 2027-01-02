/// Three nodes. Fields of a hash are about to run out when a write that renews them (or that takes the
/// deadline away, or adds to one) is on its way through the log; the time runs out, and somebody reads them
/// before the write is there. The read must not take them out by itself: up to v0.13.16 it did, the write found
/// nothing at that node, and from then on the nodes were not the same. And those nobody renewed go, with
/// nobody reading: of all three. [SHARDS ...]
module checks.raft_fields;

import lib;
import std.datetime.systime : Clock;
import std.range : zip;
import core.sys.posix.signal : SIGCONT, SIGSTOP;

int run(Env e)
{
    int bad;
    Raft.usual = true; // (the leader must go on leading while the others stand still)
    foreach (i, m; e.args.length ? e.args : ["1", "4"])
        foreach (active; [false, true])
        {
            auto rep = new Report;
            one(e, rep, m, cast(ushort)(e.port + i * 20 + (active ? 10 : 0)), active);
            bad |= rep.end(m ~ (active ? ", active-expire" : ""));
        }
    return bad;
}

private void one(Env e, Report rep, string mode, ushort port, bool active)
{
    enum N = 24; // (hashes, of every shard; every third with more fields than a small one has)
    auto r = new Raft(e, "raft-fields-" ~ mode, port, mode, 3, active ? ["--active-expire", "yes"] : []);
    scope (exit) r.stopAll();
    immutable lead = r.leader;
    auto c = new Client(r.nodes[lead].port, 20.seconds);
    string[][] all, run;
    foreach (i; 0 .. N)
    {
        foreach (k; ["h", "n", "p", "gone"])
            all ~= ["HSET", format("%s%d", k, i), "f", "5", "g", "1"] ~ (i % 3 ? null : iota(200).map!(j => [format("x%d", j), "y"]).join);
        foreach (k; ["h", "n", "p", "gone"])
            run ~= ["HPEXPIREAT", format("%s%d", k, i), null, "FIELDS", "1", "f"];
    }
    foreach (a; c.many(all))
        if (a.err)
            return rep.fail(a.toString);
    // (one moment for all of them, far enough for a slow disk: what follows is on its way before it)
    immutable over = Clock.currTime.toUnixTime!long * 1000 + 2500;
    foreach (ref x; run)
        x[2] = over.to!string;
    foreach (a; c.many(run))
        if (a.err)
            return rep.fail(a.toString);
    sleep(300.msecs);
    foreach (i, n; r.nodes)
        if (i != lead)
            n.signal(SIGSTOP);
    string[][] put, get;
    foreach (i; 0 .. N)
    {
        put ~= ["HPEXPIRE", format("h%d", i), "600000", "FIELDS", "1", "f"];
        put ~= ["HINCRBY", format("n%d", i), "f", "1"];
        put ~= ["HPERSIST", format("p%d", i), "FIELDS", "1", "f"];
        foreach (k; ["h", "n", "p", "gone"])
            get ~= [["HGET", format("%s%d", k, i), "f"], ["HLEN", format("%s%d", k, i)], ["HEXISTS", format("%s%d", k, i), "f"]];
    }
    // (a connection each: what comes behind another waits for it, and would be too late)
    auto w = put.map!(_ => new Client(r.nodes[lead].port, 20.seconds)).array;
    foreach (i, p; put)
        w[i].post(p);
    long now() { return Clock.currTime.toUnixTime!long * 1000 + Clock.currTime.fracSecs.total!"msecs"; }
    rep.want(mode ~ ": they are on their way in time", now < over, true);
    sleep(msecs(max(over - now, 0) + 100));
    auto seen = new Client(r.nodes[lead].port, 20.seconds).many(get);
    foreach (i, n; r.nodes)
        if (i != lead)
            n.signal(SIGCONT);
    foreach (i, a; seen)
        rep.want(mode ~ ": while it is on its way, " ~ get[i].join(" "), a.toString, ["nil", i / 12 % 3 ? ":1" : ":201", ":0"][i % 3]);
    foreach (i, p; put)
        rep.want(mode ~ ": " ~ p.join(" "), w[i].read().toString, ["[:1]", ":6", "[:1]"][i % 3]);
    sleep(active ? 600.msecs : 1.msecs);
    if (!active)
        cast(void) c.many(get); // (who has run out goes when it is read)
    sleep(300.msecs);
    r.level;
    string[] had;
    foreach (n; r.nodes)
    {
        auto x = new Client(n.port, 10.seconds);
        cast(void) x("READONLY");
        string[] s;
        foreach (i; 0 .. N)
            foreach (k; ["h", "n", "p", "gone"])
            {
                auto fields = x("HGETALL", format("%s%d", k, i)).a.map!(y => y.toString).array;
                s ~= format("%s%d %s", k, i, iota(0, fields.length / 2).map!(y => fields[2 * y] ~ "=" ~ fields[2 * y + 1]).array.sort.join(" "));
            }
        had ~= s.join("\n");
    }
    foreach (i; 1 .. 3)
        if (had[i] != had[0])
            foreach (a, b; zip(had[0].split("\n"), had[i].split("\n")))
                if (a != b)
                    return rep.fail(format("%s: node 1 has %s, node %d %s", mode, a[0 .. min($, 60)], i + 1, b[0 .. min($, 60)]));
    foreach (l; had[0].split("\n"))
        rep.want(mode ~ ": in the end " ~ l[0 .. min($, 20)], l.canFind(" f=5"), l.startsWith("h") || l.startsWith("p"));
}
