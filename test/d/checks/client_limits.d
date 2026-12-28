/// maxclients, timeout and tcp-keepalive are what they say. [SHARDS,...]
module checks.client_limits;

import lib, raw, state;
import std.algorithm : canFind;
import std.file : readText;
import std.path : buildPath;
import std.string : split, splitLines;

/// The server's ends of connections to `port` that the system will ask whether they are there.
private int watched(ushort port)
{
    int n;
    foreach (l; "/proc/net/tcp".readText.splitLines[1 .. $])
    {
        auto f = l.split;
        if (f[1].endsWith(format(":%04X", port)) && f[3] == "01" && f[5].startsWith("02:"))
            n++;
    }
    return n;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("limits-" ~ mode), port);
    s.opts = spread(mode) ~ ["--maxclients", "6"];
    scope (exit) s.stop;
    s.start(true).up;
    bool alive(Client c)
    {
        try
            return c("PING").toString == "PONG";
        catch (Exception)
            return false;
    }

    auto a = new Client(port);
    eventually(() => a.info("clients", "connected_clients") == "1");
    Client[] cs = [a];
    foreach (_; 0 .. 5)
        cs ~= new Client(port);
    rep.want("six of six", cs.count!alive, 6);
    rep.want("they are looked after", eventually(() => watched(port) == 6, 3.seconds), true);
    string more()
    {
        try
        {
            auto c = new Client(port, 2.seconds);
            scope (exit) c.close;
            return c.read.toString;
        }
        catch (Exception x)
            return x.msg;
    }
    rep.want("a seventh is told", more.canFind("max number of clients reached"), true);
    rep.want("rejected_connections", a.info("stats", "rejected_connections"), "1");
    rep.want("maxclients", a.info("clients", "maxclients"), "6");
    cs[5].close;
    cs[5] = null;
    rep.want("after one went there is room", eventually(() {
        cs[5] = new Client(port, 2.seconds);
        return alive(cs[5]);
    }, 3.seconds), true);
    rep.want("CONFIG SET", a("CONFIG", "SET", "maxclients", 7).toString, "OK");
    rep.want("CONFIG GET", a("CONFIG", "GET", "maxclients").toString, "[maxclients, 7]");
    auto b = new Client(port);
    rep.want("one more", alive(b), true);
    rep.want("no clients at all", a("CONFIG", "SET", "maxclients", 0).err, true);
    rep.want("more than can be", a("CONFIG", "SET", "maxclients", 4_000_000_000).toString.canFind("operating system"), true);

    // who waits for something is not idle
    cs[1].post(q("BLPOP", "none", 0));
    cs[2]("SUBSCRIBE", "ch");
    cs[3].post(q("MONITOR"));
    cs[3].read;
    a("CONFIG", "SET", "timeout", 2);
    immutable t = clock;
    while (clock - t < 6)
    {
        a("PING");
        sleep(200.msecs);
    }
    rep.want("one that did nothing is gone", alive(cs[4]), false);
    rep.want("so is another", alive(b), false);
    rep.want("one who gave commands is not", alive(a), true);
    rep.want("nor one who waits for a message", a("PUBLISH", "ch", "m").toString == ":1" && cs[2].read.a[2].s == "m", true);
    a("RPUSH", "none", "v");
    rep.want("nor one who waits for a key", cs[1].read.toString, "[none, v]");
    sleep(1200.msecs); // (it has just been answered)
    rep.want("who is there still a second later", alive(cs[1]), true);
    a("CONFIG", "SET", "timeout", 0, "tcp-keepalive", 0);
    auto d = new Client(port);
    d("PING");
    immutable n = watched(port);
    rep.want("without tcp-keepalive", eventually(() => a.info("clients", "connected_clients").to!int == n + 1, 3.seconds), true);
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
