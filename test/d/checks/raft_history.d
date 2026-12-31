/// What clients are told, while raft nodes are killed, paused, cut off from each other and made
/// to take snapshots: is there one order of the writes that explains every answer and agrees with
/// the time at which each was asked and answered (linearizability)? Each write also tells what it
/// replaced (SET key value GET), so the answers give the order themselves. [SHARDS [SECONDS [SEED]]]
module checks.raft_history;

import lib;
import std.path : buildPath;
import std.random : Random, uniform;
import std.range : enumerate;
import vibe.core.core : runTask;
import vibe.core.net : connectTCP, listenTCP, TCPConnection;
import eventcore.driver : IOMode;

private enum NODES = 3, CLIENTS = 12, KEYS = 6;

private struct Write
{
    string value, old; // (old: "nil" if there was none)
    double from, to;
    bool told; // answered; else it may have happened or not
    bool refused; // answered with an error
}

int run(Env e)
{
    immutable sh = e.args.length ? e.args[0] : "4";
    immutable secs = e.args.length > 1 ? e.args[1].to!double : 25;
    auto rnd = Random(e.args.length > 2 ? e.args[2].to!uint : 1);
    auto rep = new Report;
    tryJudge(rep);
    // the network between the nodes: a relay for each direction
    auto links = new Links(e.port);
    Server[] nodes;
    foreach (i; 0 .. NODES)
        nodes ~= new Server(e.bin, e.dir.buildPath(format("history-%d", e.port + i)), cast(ushort)(e.port + i),
                [sh[0] == 'T' ? "--threads" : "--shards", sh.stripLeft('T'), "--raft-node-id", (i + 1).to!string, "--raft-port", (e.port + 100 + i).to!string, "--raft-peers",
                    iota(NODES).filter!(j => j != i).map!(j => format("%d@127.0.0.1:%d", j + 1, links.port(i, j))).join(",")]);
    foreach (n; nodes)
        n.start(true);
    scope (exit)
    {
        foreach (n; nodes)
            n.stop();
        links.close();
    }
    if (!eventually(() => nodes.any!(n => ask(n.port, q("SET", "up", 1))[0] == "OK")))
        throw new Exception("no leader");

    Write[][KEYS] all;
    bool over;
    int serial;
    void client(int me)
    {
        auto r = Random(1000 * me + 7);
        int at = me % NODES;
        Client c;
        while (!over)
        {
            immutable k = uniform(0, KEYS, r);
            auto w = Write(format("%d", ++serial), null, clock);
            bool sent;
            try
            {
                if (c is null)
                    c = new Client(nodes[at].port, 3.seconds);
                sent = true;
                auto x = c("SET", format("h%d", k), w.value, "GET");
                w.told = !x.err;
                w.refused = x.err;
                w.old = x.toString;
            }
            catch (Exception)
            {
                if (c !is null)
                    c.close();
                c = null;
            }
            w.to = clock;
            if (sent)
                all[k] ~= w;
            if (!w.told) // another node may lead
            {
                if (c !is null)
                    c.close();
                c = null;
                at = (at + 1) % NODES;
                sleep(20.msecs);
            }
            else
                sleep(uniform(0, 4, r).msecs);
        }
    }

    Task[] ts;
    foreach (i; 0 .. CLIENTS)
        ts ~= ((int i) => guard(rep, () => client(i)))(i);
    // trouble
    immutable end = clock + secs;
    int[string] did;
    int leader()
    {
        foreach (i, n; nodes)
            try
                if (n.running && ask(n.port, q("SET", "up", 1))[0] == "OK")
                    return cast(int) i;
            catch (Exception)
            {
            }
        return uniform(0, NODES, rnd);
    }

    while (clock < end)
    {
        immutable v = uniform(0, 3, rnd) ? leader : uniform(0, NODES, rnd);
        immutable how = ["kill", "kill", "kill all", "pause", "cut off", "cut off", "deaf", "mute", "snapshot"][uniform(0, 9, rnd)];
        did[how]++;
        immutable t = uniform(200, 2500, rnd).msecs;
        switch (how)
        {
        case "kill":
            nodes[v].stop();
            sleep(t);
            nodes[v].start();
            break;
        case "kill all":
            foreach (n; nodes)
                n.stop();
            foreach (n; nodes)
                n.start();
            break;
        case "pause":
            nodes[v].signal(19); // SIGSTOP
            sleep(t);
            nodes[v].signal(18);
            break;
        case "snapshot":
            foreach (n; nodes)
                try
                    ask(n.port, q("RAFT", "COMPACT"));
                catch (Exception)
                {
                }
            break;
        default:
            foreach (j; 0 .. NODES)
            {
                if (how != "deaf")
                    links.cut[v][j] = true;
                if (how != "mute")
                    links.cut[j][v] = true;
            }
            sleep(t);
            foreach (ref x; links.cut)
                x[] = false;
        }
        sleep(uniform(0, 1500, rnd).msecs);
    }
    over = true;
    foreach (t; ts)
        t.join();
    foreach (n; nodes)
        n.up;
    // the last word: a write to each key, and what every node then shows
    if (!eventually(() => nodes.any!(n => ask(n.port, q("SET", "up", 1))[0] == "OK"), 20.seconds))
        throw new Exception("no leader at the end");
    string[KEYS] last;
    foreach (k; 0 .. KEYS)
    {
        auto w = Write(format("end%d", k), null, clock);
        if (!eventually({
                foreach (n; nodes)
                {
                    auto x = ask(n.port, q("SET", format("h%d", k), w.value, "GET"))[0];
                    if (!x.err && x != w.value)
                    {
                        w.old = x.toString;
                        return true;
                    }
                }
                return false;
            }, 20.seconds))
            rep.fail("no last write");
        w.told = true;
        w.to = clock;
        all[k] ~= w;
    }
    foreach (i, n; nodes)
        if (!eventually(() => ask(n.port, iota(KEYS).map!(k => q("GET", format("h%d", k))).array).enumerate.all!(x => x.value == format("end%d", x.index)), 20.seconds))
            rep.fail(format("node %d does not get to the last state", i + 1));
    size_t told, open, hidden;
    immutable blind = all[].count!(ws => !ws.any!(w => w.told && w.old == "nil")); // keys
    foreach (k, ws; all)
    {
        judge(rep, format("h%d", k), ws);
        bool[string] seen;
        foreach (ref w; ws)
            if (w.told)
                seen[w.old] = true;
        told += ws.count!(w => w.told);
        open += ws.count!(w => !w.told);
        hidden += ws.count!(w => w.refused && w.value in seen);
    }
    note(format("%d writes answered, %d not or refused (%d of the refused were done), the first of %d keys not; %-(%s %d, %)", told, open, hidden, blind, did));
    if (told < 1000)
        rep.fail("too few writes to tell anything");
    return rep.end(sh ~ " shard(s)");
}

/// Is there an order? `old` chains the answered writes. One that was not answered begins a new
/// chain, if somebody saw it; the chains can be put in an order if no two must each be before
/// the other.
private void judge(Report rep, string key, Write[] ws)
{
    if (!ws.any!(w => w.told))
        return rep.fail(key ~ ": no write was answered");
    size_t[string] byValue;
    foreach (i, ref w; ws)
        byValue[w.value] = i;
    string[string] next; // of a value, the one that replaced it
    foreach (ref w; ws)
        if (w.told)
        {
            if (auto p = w.old in next)
                return rep.fail(format("%s: both %s and %s replaced %s: a write was lost", key, *p, w.value, w.old));
            if (w.old != "nil" && w.old !in byValue)
                return rep.fail(format("%s: %s replaced %s, which nobody wrote", key, w.value, w.old));
            next[w.old] = w.value;
        }
    struct Chain
    {
        size_t[] ops;
        double lastFrom = 0, firstTo = double.max; // the latest start, the earliest end
    }

    Chain[] chains;
    size_t placed;
    void follow(string v)
    {
        Chain c;
        for (; v !is null; v = next.get(v, null))
        {
            immutable i = byValue[v];
            // (what was over before an earlier one of the chain began)
            if (ws[i].told && ws[i].to < c.lastFrom)
                return rep.fail(format("%s: %s was answered before a write that it comes after was asked for", key, v));
            c.lastFrom = max(c.lastFrom, ws[i].from);
            if (ws[i].told)
                c.firstTo = min(c.firstTo, ws[i].to);
            c.ops ~= i;
            placed += ws[i].told;
        }
        chains ~= c;
    }

    // The first write may be one that was not answered: then nobody tells of the empty key, and
    // any chain that begins so may be the first.
    immutable toldFirst = ("nil" in next) !is null;
    if (toldFirst)
        follow(next["nil"]);
    foreach (ref w; ws)
        if (!w.told && w.value in next)
            follow(w.value);
    if (placed != ws.count!(w => w.told))
        return rep.fail(format("%s: %d answered writes replaced each other in a circle", key, ws.count!(w => w.told) - placed));
    // A before B if one of A ended before one of B began. The one that found the empty key is the first.
    bool before(size_t a, size_t b) { return toldFirst && a == 0 || chains[a].firstTo < chains[b].lastFrom; }
    bool[] gone = new bool[chains.length];
    foreach (_; 0 .. chains.length)
    {
        immutable k = iota(chains.length).countUntil!(b => !gone[b] && iota(chains.length).all!(a => a == b || gone[a] || !before(a, b)));
        if (k < 0)
            return rep.fail(format("%s: no order of the writes agrees with the time they were made", key));
        gone[k] = true;
    }
}

/// The judge itself: what it must take, and what it must not.
private void tryJudge(Report rep)
{
    static Write w(string v, string old, double from, double to) { return Write(v, old, from, to, old !is null); }

    void see(string what, bool good, Write[] ws)
    {
        auto r = new Report;
        judge(r, "k", ws);
        if (r.ok != good)
            rep.fail("the judge is wrong on: " ~ what);
    }

    see("one after the other", true, [w("1", "nil", 0, 1), w("2", "1", 2, 3)]);
    see("the first was not answered", true, [w("1", null, 0, 1), w("2", "1", 2, 3), w("3", "2", 4, 5)]);
    see("one in the middle was not answered", true, [w("1", "nil", 0, 1), w("2", null, 2, 3), w("3", "2", 4, 5)]);
    see("first, not answered, but asked for after the others were over", false, [w("1", null, 9, 10), w("2", "1", 2, 3)]);
    see("a write lost", false, [w("1", "nil", 0, 1), w("2", "1", 2, 3), w("3", "1", 4, 5)]);
    see("all lost", false, [w("1", "nil", 0, 1), w("2", "nil", 2, 3)]);
    see("all lost, the first not answered", false, [w("1", null, 0, 1), w("2", "1", 2, 3), w("3", "nil", 4, 5)]);
    see("in a circle", false, [w("1", "2", 0, 1), w("2", "1", 0, 1)]);
    see("a value nobody wrote", false, [w("1", "7", 0, 1)]);
    see("against the clock", false, [w("1", "nil", 4, 5), w("2", "1", 0, 1)]);
    see("two beginnings, each before the other", false,
            [w("1", null, 0, 9), w("2", "1", 0, 1), w("3", "2", 6, 7), w("4", null, 0, 9), w("5", "4", 0, 1), w("6", "5", 6, 7)]);
}

/// A relay for each direction between two nodes, that can fall silent.
private final class Links
{
    import vibe.core.net : TCPListener;

    bool[NODES][NODES] cut; // [from][to]
    private ushort base;
    private TCPListener[] ls;

    ushort port(int i, int j) { return cast(ushort)(base + 200 + NODES * i + j); }

    this(ushort base)
    {
        this.base = base;
        foreach (i; 0 .. NODES)
            foreach (j; 0 .. NODES)
                if (i != j)
                    ls ~= ((int i, int j) => listenTCP(port(i, j), (TCPConnection c) nothrow { relay(c, i, j); }, "127.0.0.1"))(i, j);
    }

    void close()
    {
        foreach (l; ls)
            l.stopListening();
    }

    // What is sent into a cut is lost, and the connection with it once the cut is over.
    private void relay(TCPConnection a, int i, int j) nothrow
    {
        try
        {
            while (cut[i][j])
                sleep(5.msecs);
            auto b = connectTCP("127.0.0.1", cast(ushort)(base + 100 + j));
            a.tcpNoDelay = true;
            b.tcpNoDelay = true;
            auto back = runTask(&pump, b, a, j, i);
            pump(a, b, i, j);
            back.join();
        }
        catch (Exception)
        {
        }
        a.close();
    }

    private void pump(TCPConnection a, TCPConnection b, int i, int j) nothrow
    {
        ubyte[16_384] buf = void;
        bool lost;
        try
            while (a.waitForData())
            {
                immutable n = a.read(buf[], IOMode.once);
                if (cut[i][j])
                    lost = true;
                else if (lost)
                    break;
                else
                    b.write(buf[0 .. n]);
            }
        catch (Exception)
        {
        }
        a.close();
        b.close();
    }
}
