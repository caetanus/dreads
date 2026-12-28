/// A node that the network cuts off for a while, and then has again, does not cost the leader its lead, and
/// has all that was written meanwhile. And if it is the leader that is cut off, another leads. [ROUNDS]
module checks.raft_cutoff;

import lib;
import eventcore.driver : IOMode;
import vibe.core.net : connectTCP, listenTCP, TCPConnection, TCPListener;

/// What goes from one node to another goes through here.
private final class Line
{
    int from, to;
    ushort port;
    TCPListener door;
    TCPConnection[] open;
    static int cut = -1; // this node hears nobody, and nobody hears it

    this(int from, int to, ushort at, ushort port)
    {
        this.from = from;
        this.to = to;
        this.port = port;
        door = listenTCP(at, (TCPConnection c) nothrow { serve(c); }, "127.0.0.1");
    }

    bool dead() nothrow { return from == cut || to == cut; }

    private void serve(TCPConnection c) nothrow
    {
        try
        {
            auto o = connectTCP("127.0.0.1", port);
            c.tcpNoDelay = true;
            o.tcpNoDelay = true;
            open ~= [c, o];
            scope (exit)
            {
                c.close();
                o.close();
            }
            ubyte[65_536] b = void;
            while (c.waitForData)
            {
                immutable n = c.read(b[], IOMode.once);
                if (!dead) // (else it is lost, and nobody is told)
                    o.write(b[0 .. n]);
            }
        }
        catch (Exception)
        {
        }
        c.close();
    }

    void hangUp()
    {
        foreach (c; open)
            c.close();
        open = null;
    }
}

int run(Env e)
{
    import std.file : exists, rmdirRecurse;

    // (in memory: a disk that makes a node wait may well cost an election)
    e.dir = format("/dev/shm/dreads-cutoff-%d", e.port);
    scope (exit)
        if (e.dir.exists)
            e.dir.rmdirRecurse;
    immutable rounds = e.args.length ? e.args[0].to!int : 4;
    auto rep = new Report;
    Line[] lines;
    Raft.via = (int from, int to, ushort port) {
        immutable at = cast(ushort)(e.port + 200 + 10 * from + to);
        lines ~= new Line(from, to, at, port);
        return at;
    };
    scope (exit)
    {
        Raft.via = null;
        Line.cut = -1;
        foreach (l; lines)
        {
            l.hangUp();
            l.door.stopListening();
        }
    }
    void heal()
    {
        auto were = lines.filter!(l => l.dead).array;
        Line.cut = -1;
        foreach (l; were)
            l.hangUp();
    }

    auto r = new Raft(e, "cutoff", e.port, "1");
    scope (exit) r.stopAll();
    int lead = r.leader, lost;
    r.level;
    string set(int at, string v)
    {
        try
            return ask(r.nodes[at].port, q("SET", "k", v))[0].toString;
        catch (Exception x)
            return x.msg;
    }

    foreach (round; 0 .. rounds)
    {
        immutable other = (lead + 1 + round % 2) % 3;
        Line.cut = other;
        sleep(2500.msecs); // (elections of its own after 0.4 to 0.8 s)
        rep.want(format("round %d: a write while one is cut off", round), set(lead, format("away%d", round)), "OK");
        heal();
        immutable until = clock + 2;
        string said = "OK";
        while (said == "OK" && clock < until)
        {
            said = set(lead, format("back%d", round));
            sleep(5.msecs);
        }
        if (said != "OK")
        {
            lost++;
            lead = r.leader;
        }
        r.level;
        rep.want(format("round %d: what it has", round), ask(r.nodes[other].port, q("GET", "k"))[0].toString, format("back%d", round));
    }
    rep.want(format("of %d times that a node was cut off and came back, the leader lost the lead", rounds), lost, 0);

    Line.cut = lead;
    immutable t = clock;
    immutable next = r.leader(lead);
    note(format("the leader was cut off: another led after %.1f s", clock - t));
    heal();
    r.level;
    rep.want("the one that was cut off follows", ask(r.nodes[lead].port, q("SET", "k", 1))[0].toString.canFind("READONLY"), true);
    rep.want("the other leads on", set(next, "end"), "OK");
    return rep.end(format("%d rounds", rounds));
}
