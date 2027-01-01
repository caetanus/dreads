/// The dashboard of a server with 1 and 4 shards (and 4 threads) counts every key and command,
/// reads and writes the keys clients see, and what it wrote is there after a restart; a raft
/// follower refuses its writes; PUBSUB TAP polled by several clients amid publishes on every
/// shard shows the messages and does not crash the server. [MODE,...]
module checks.dash_shards;

import core.sys.posix.signal : SIGTERM;
import lib;
import modes;
import state : info;
import std.json : JSONValue, parseJSON;
import std.path : buildPath;
import vibe.core.net : connectTCP, TCPConnection;
import eventcore.driver : IOMode;

private enum string[] OPTS = ["--dashboard", "yes", "--dashboard-write", "yes", "--dashboard-interval", "100", "--appendonly", "yes"];

/// A connection to the dashboard of the server on `port`.
private struct Http
{
    TCPConnection s;
    ubyte[] buf;

    this(ushort port, string request)
    {
        s = connectTCP("127.0.0.1", cast(ushort)(port + 1));
        s.write(cast(const(ubyte)[]) request);
    }

    /// The next n bytes.
    string take(size_t n)
    {
        while (buf.length < n)
        {
            ubyte[65_536] t = void;
            if (!s.waitForData(5.seconds))
                throw new Exception("no answer of the dashboard");
            buf ~= t[0 .. s.read(t[], IOMode.once)];
        }
        auto r = cast(string) buf[0 .. n].idup;
        buf = buf[n .. $];
        return r;
    }

    /// The head of the response.
    string head()
    {
        string h;
        while (!h.endsWith("\r\n\r\n"))
            h ~= take(1);
        return h;
    }

    /// The next message of a WebSocket.
    string message()
    {
        auto h = take(2);
        size_t n = h[1] & 127;
        if (n >= 126)
        {
            immutable wide = n == 126 ? 2 : 8;
            n = 0;
            foreach (ubyte b; cast(const(ubyte)[]) take(wide))
                n = n << 8 | b;
        }
        return take(n);
    }
}

/// The answer to a POST.
package(checks) string posted(ushort port, string path, string body_)
{
    import std.string : toLower;

    auto h = Http(port, format("POST %s HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: %d\r\n\r\n%s", path, body_.length, body_));
    scope (exit) h.s.close();
    foreach (l; h.head.splitter("\r\n"))
        if (l.toLower.startsWith("content-length:"))
            return h.take(l["content-length:".length .. $].strip!(c => c == ' ').to!size_t);
    throw new Exception("no Content-Length");
}

/// What the command panel answers, as it is on the wire, | for the line ends.
private string panel(A...)(ushort port, A args)
{
    auto cmd = q(args);
    return posted(port, "/api/exec", format("*%d\r\n%-(%s%)", cmd.length, cmd.map!(x => format("$%d\r\n%s\r\n", x.length, x)))).replace("\r\n", "|");
}

private string bulk(string s) { return format("$%d|%s|", s.length, s); }

/// The counters, once they are `want` (within 3 s), and in the message after that.
private void metrics(ushort port, Report rep, string want)
{
    auto h = Http(port, "GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
            ~ "Sec-WebSocket-Key: MDAwMDAwMDAwMDAwMDAwMA==\r\nSec-WebSocket-Version: 13\r\n\r\n");
    scope (exit) h.s.close();
    h.head;
    JSONValue m;
    string next()
    {
        string s;
        do
            s = h.message;
        while (!s.startsWith(`{"t"`));
        m = s.parseJSON;
        return format("keys %s %s, strings %s, lists %s, publishes %s, channels %s", m["keys"], m["db"][0], m["str"], m["list"], m["pub"], m["channels"]);
    }

    eventually(() => next == want, 3.seconds);
    rep.want("counters", next, want);
    if (m["cmds"].integer < 850 || m["clients"].integer < 9)
        rep.fail(format("commands and clients: %s, %s", m["cmds"], m["clients"]));
}

private void check(Report rep, ushort port, string mode, Server srv)
{
    auto cs = 8.iota.map!(_ => new Client(port)).array; // on several threads
    ask(port, q("DEL", "up")); // (what `writable` wrote: one string command more)
    foreach (i; 0 .. 400)
    {
        cs[i % 8]("SET", format("k%d", i), i);
        cs[i % 8]("RPUSH", format("l%d", i % 10), i);
    }
    auto sub = new Client(port);
    sub("SUBSCRIBE", "c");
    foreach (i; 0 .. 50)
        cs[i % 8]("PUBLISH", "c", "x");
    metrics(port, rep, "keys 410 410, strings 401, lists 400, publishes 50, channels 1");
    void written(string when)
    {
        foreach (i; 0 .. 20)
            rep.want("GET " ~ when, panel(port, "GET", format("p%d", i)), bulk(i.to!string));
    }

    foreach (i; 0 .. 20)
    {
        rep.want("GET", panel(port, "GET", format("k%d", i)), bulk(i.to!string));
        rep.want("SET", panel(port, "SET", format("p%d", i), i), "+OK|");
        rep.want("SET, seen by a client", cs[0]("GET", format("p%d", i)).toString, i.to!string);
    }
    rep.want("DBSIZE", panel(port, "DBSIZE"), ":430|");
    rep.want("BLPOP of nothing", panel(port, "BLPOP", "nothing", 0), "*-1|");
    rep.want("LLEN", panel(port, "LLEN", "l3"), ":40|");
    rep.want("TYPE", panel(port, "TYPE", "l3"), "+list|");
    rep.want("EVAL", panel(port, "EVAL", "return redis.call('GET',KEYS[1])", 1, "k7"),
            mode == "T4" ? "-ERR this command is not supported with threads > 1|" : "$1|7|");
    rep.want("PUBSUB", panel(port, "PUBSUB", "NUMSUB", "c"), "*2|$1|c|:1|");
    // the tap, with nobody subscribed
    sub.close();
    if (!eventually(() => cs.all!(c => c("PUBSUB", "NUMSUB", "c") == "[c, :0]")))
        rep.fail("a subscriber that left is still counted");
    panel(port, "PUBSUB", "TAP");
    foreach (i, c; cs)
        c("PUBLISH", "tap", format("m%d", i));
    size_t tapped; // (each poll takes what is there)
    eventually(() => (tapped += panel(port, "PUBSUB", "TAP").count("tap")) >= 8, 2.seconds, 20.msecs);
    rep.want("tap", tapped, 8);
    // (without the log: what is written here, over 1 GB in 3 s, uses up the fast part of a disk, and then no
    // client is answered for seconds, as is right; the log is not what this looks at)
    ask(port, q("CONFIG", "SET", "appendonly", "no"));
    auto said = new Report;
    tapping(port, cs, said);
    if (!said.ok)
    {
        note(srv.ends(5.seconds) ? "died with PUBSUB TAP amid publishes" : "a client was cut off with PUBSUB TAP amid publishes");
        rep.fail("PUBSUB TAP amid publishes: " ~ said.why);
        return;
    }
    ask(port, q("CONFIG", "SET", "appendonly", "yes"));
    if (!eventually(() => cs[0].info("persistence", "aof_enabled") == "1" && cs[0].info("persistence", "aof_rewrite_in_progress") == "0"))
        rep.fail("the log did not come back");
    srv.stop(SIGTERM);
    srv.start.up;
    // (the dashboard comes up after the server)
    eventually({
        try
            return panel(port, "PING") == "+PONG|";
        catch (Exception)
            return false;
    }, 3.seconds);
    written("after a restart");
}

/// Clients take the tap while others publish, to somebody and to nobody.
private void tapping(ushort port, Client[] cs, Report rep)
{
    immutable end = clock + 3;
    int publishing = 8;
    void publish(int i)
    {
        scope (exit)
            if (--publishing == 0)
                ask(port, q("PUBLISH", "end", "bye"));
        auto c = new Client(port);
        auto cmds = 200.iota.map!(j => q("PUBLISH", format("ch%d", i), 'x'.repeat(20 + j).to!string)).array;
        while (clock < end)
            c.many(cmds);
    }

    // Values of the size of the messages, and of the ring they are in: that is not to be the keyspace's
    // memory, which with threads belongs to who holds the partition.
    void write(int i)
    {
        auto c = new Client(port);
        auto cmds = 200.iota.map!(j => q("SET", format("w%d:%d", i, j), 'x'.repeat(j % 8 ? 20 + j : 4000 + 150 * j).to!string)).array
            ~ 200.iota.map!(j => q("DEL", format("w%d:%d", i, j))).array;
        while (clock < end)
            c.many(cmds);
    }

    void poll()
    {
        while (clock < end)
        {
            foreach (c; cs)
                c("PUBSUB", "TAP");
            sleep(20.msecs);
        }
    }

    void listen(int i) // (on every shard, for every other channel)
    {
        auto c = new Client(port);
        c.many(q("SUBSCRIBE", "end"));
        c.many(q("SUBSCRIBE", format("ch%d", 2 * (i % 4))));
        size_t heard;
        scope (failure)
            rep.fail(format("listener %d had %d messages, %.1f s after the end", i, heard, clock - end));
        while (c.read.a[2] != "bye")
            heard++;
    }

    void delegate()[] jobs = [&poll];
    foreach (i; 0 .. 8)
        (int i) { jobs ~= { listen(i); }; jobs ~= { publish(i); }; if (i < 4) jobs ~= { write(i); }; }(i);
    together(rep, jobs);
}

int run(Env e)
{
    auto rc = 0;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.threaded ? ["T4"] : []))
    {
        // (the dashboard has the port after the server's)
        auto one = Env(e.bin, e.dir, cast(ushort)(e.port + 20 * i), [mode]);
        rc |= each(one, "dash", [], (rep, mode, port, srv) {
            check(rep, port, mode, srv);
            if (mode == "T4") // (no raft there)
                return;
            // a follower with nobody to follow
            auto f = new Server(e.bin, e.dir.buildPath("dash-follower"), cast(ushort)(port + 5), OPTS ~ ["--shards", mode, "--raft-node-id", "1",
                    "--raft-port", (port + 105).to!string, "--raft-peers", format("2@127.0.0.1:%d", port + 106)]);
            scope (exit) f.stop();
            f.start(true).up;
            string got;
            eventually({
                try
                    got = panel(f.port, "SET", "a", 1);
                catch (Exception x) // (the dashboard may come up after the server)
                    got = x.msg;
                return got.startsWith("-READONLY");
            }, 3.seconds);
            if (!got.startsWith("-READONLY"))
                rep.fail("SET on a follower: " ~ got);
        }, OPTS);
    }
    return rc;
}
