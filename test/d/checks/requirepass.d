/// --requirepass and --bind close what they say, from the first client on, on every shard and after any
/// kind of restart; and a server does not start where it would have to go on without such an option. [MODE,...]
module checks.requirepass;

import lib, raw;
import std.file : exists, mkdirRecurse, readText, rmdirRecurse, write;
import std.path : buildPath;
import vibe.core.net : connectTCP;

private bool open(string host, ushort port)
{
    try
    {
        connectTCP(host, port, null, 0, 2.seconds).close();
        return true;
    }
    catch (Exception)
        return false;
}

int run(Env e)
{
    int bad;
    immutable port = e.port;
    foreach (mode; e.args.length ? e.args[0].split(",") : ["1", "4", "raft1", "raft4"])
    {
        auto rep = new Report;
        immutable raft = mode.startsWith("raft");
        auto opts = spread(raft ? mode[4 .. $] : mode) ~ (raft ? ["--raft-node-id", "1", "--raft-port",
                (port + 100).to!string] : ["--appendonly", "yes"]);
        auto s = new Server(e.bin, e.dir.buildPath("requirepass-" ~ mode), port);
        scope (exit) s.stop;

        /// By many connections, so by every shard: what those get that say no password, a wrong one, the right one.
        string all(string pass)
        {
            string[] seen;
            foreach (i; 0 .. 24)
            {
                auto c = new Client(port, 5.seconds);
                scope (exit) c.close;
                auto k = format("k%d", i);
                auto r = c.many(q("SET", k, "v"), q("AUTH", "wrong"), q("GET", k), q("AUTH", pass), q("SET", k, "v"), q("GET", k));
                seen ~= r.map!(x => x.toString.until(' ').to!string).join(" ");
            }
            return seen.sort.uniq.join(" | ");
        }

        enum CLOSED = "-NOAUTH -WRONGPASS -NOAUTH OK OK v";
        bool answers() { return eventually(() => ask(port, q("PING"))[0].toString.length != 0); }
        string first(string pass)
        {
            // (a raft node takes no write before it leads)
            eventually(() { auto c = new Client(port, 5.seconds); scope (exit) c.close; return c.many(q("AUTH", pass), q("SET", "k", "v"))[1] == "OK"; });
            return all(pass);
        }

        s.opts = opts ~ ["--requirepass", "se cret"];
        s.start(true);
        rep.want("it comes up", answers, true);
        rep.want("at the first start", first("se cret"), CLOSED);
        {
            auto c = new Client(port);
            scope (exit) c.close;
            c("AUTH", "se cret");
            rep.want("CONFIG GET", c("CONFIG", "GET", "requirepass").toString, "[requirepass, se cret]");
        }
        s.stop(9);
        s.start;
        rep.want("again, after a kill", answers, true);
        rep.want("after a kill", first("se cret"), CLOSED);
        s.stop(15);
        s.opts = opts ~ ["--requirepass", "other"];
        s.start;
        rep.want("again, with another", answers, true);
        rep.want("with another", first("other"), CLOSED);
        if (!raft)
        {
            // what the log says of that user comes second
            auto c = new Client(port);
            c("AUTH", "other");
            rep.want("nopass", c("ACL", "SETUSER", "default", "nopass"), "OK");
            c.close;
            rep.want("then it is open", ask(port, q("GET", "k"))[0], "v");
            s.stop(15);
            s.start;
            rep.want("again, open in the log", answers, true);
            rep.want("open in the log", first("other"), CLOSED);
        }
        {
            // changed while it runs: who is in stays in, whoever comes needs the new one, on every shard
            auto c = new Client(port), old = new Client(port);
            string set(string pass) { return c("CONFIG", "SET", "requirepass", pass, "timeout", "1000").toString; }
            immutable pass = "a \r\n>b";
            foreach (x; [c, old])
                x("AUTH", "other");
            rep.want("CONFIG SET", set(pass), "OK");
            rep.want("what else it set", c("CONFIG", "GET", "timeout").toString, "[timeout, 1000]");
            rep.want("CONFIG GET of it", c("CONFIG", "GET", "requirepass").a[1].s, pass);
            rep.want("who was in", old("GET", "k").toString, "v");
            rep.want("the new one", all(pass), CLOSED);
            rep.want("the one before", ask(port, q("AUTH", "other"))[0].err, true);
            rep.want("with a value that is refused", c("CONFIG", "SET", "requirepass", "no", "timeout", "x").err, true);
            rep.want("then all is as it was", all(pass), CLOSED);
            rep.want("hashed in the list", c("ACL", "LIST").toString.canFind(pass), false);
            rep.want("none", set(""), "OK");
            rep.want("then nobody is asked", ask(port, q("GET", "k"))[0], "v");
            rep.want("CONFIG GET of none", c("CONFIG", "GET", "requirepass").a[1].s, "");
            rep.want("again", set("last"), "OK");
            c.close;
            old.close;
            s.stop(9);
            s.opts = opts;
            s.start;
            rep.want("and without the option", answers, true);
            rep.want("what was set is in the log", first("last"), CLOSED);
        }
        s.stop;
        bad |= rep.end(mode);
    }

    auto rep = new Report;
    immutable dir = e.dir.buildPath("requirepass-conf"), conf = dir.buildPath("c");
    auto s = new Server(e.bin, dir, port);
    scope (exit) s.stop;
    if (dir.exists)
        dir.rmdirRecurse;
    dir.mkdirRecurse;
    conf.write("requirepass \"in quotes\"\nbind 127.0.0.1 -::1\n");
    enum other = "127.0.0.2"; // (of this machine too, and one that who listens on all would answer)
    foreach (shards; ["1", "4"])
    {
        s.opts = ["--shards", shards, "--amqp-port", (port + 1).to!string, "--shard-port-base", (port + 10).to!string, conf];
        s.start;
        rep.want(shards ~ ": by a file", eventually(() => ask(port, q("AUTH", "in quotes"))[0] == "OK"), true);
        rep.want(shards ~ ": by a file, without", ask(port, q("GET", "k"))[0].toString.startsWith("-NOAUTH"), true);
        foreach (i; [0, 1, 10])
        {
            immutable p = cast(ushort)(port + i);
            rep.want(format("%s: port + %d here", shards, i), eventually(() => open("127.0.0.1", p), 3.seconds), true);
            rep.want(format("%s: port + %d outside", shards, i), open(other, p), false);
        }
        s.stop;
    }
    s.opts = ["--bind", "192.0.2.1"];
    s.start;
    rep.want("an address that is not here", s.ends(3.seconds) && s.code == 1, true);
    s.stop;
    {
        // the port is that of another program
        import vibe.core.net : listenTCP, TCPListenOptions;

        auto l = listenTCP(port, (c) nothrow {}, "0.0.0.0", TCPListenOptions.defaults & ~TCPListenOptions.reusePort);
        scope (exit) l.stopListening;
        s.opts = [];
        s.second = true;
        s.start;
        rep.want("a port that is taken", s.ends(20.seconds) && s.code == 1, true);
        s.stop;
        s.second = false;
    }
    foreach (o; [["--aclfile", "x"], ["--rename-command", "FLUSHALL x"]])
    {
        s.opts = o;
        s.start;
        rep.want(o[0], s.ends(3.seconds) && s.code == 1, true);
        s.stop;
    }
    conf.write("user default on nopass\n");
    s.opts = [conf];
    s.start;
    rep.want("user in a file", s.ends(3.seconds) && s.code == 1, true);
    s.stop;
    rep.want("and it says so", dir.buildPath("log").readText.canFind("user is not supported"), true);
    bad |= rep.end("bind, files and refusals");
    return bad;
}
