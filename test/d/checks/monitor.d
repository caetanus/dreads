/// MONITOR sees the commands of every client, whichever thread serves it, as Redis shows them; no password.
/// [MODE,...]
module checks.monitor;

import lib, raw, state;
import std.path : buildPath;
import std.exception : enforce;
import std.regex : ctRegex, replaceAll;
import std.string : strip;

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("monitor-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;

    auto m = new Raw(port, 5.seconds);
    m.send(enc("MONITOR"));
    m.expect("+OK\r\n");
    /// The lines up to the one that has `last`, without their times and with C for the client's address.
    string[] lines(string me, string last)
    {
        string got;
        ubyte[4096] b;
        while (!got.canFind(last ~ "\"\r\n"))
        {
            immutable n = m.some(b[]);
            enforce(n, "closed: " ~ got);
            got ~= cast(string) b[0 .. n].idup;
        }
        return got.replaceAll(ctRegex!`\+\d{10}\.\d{6} `, "").replace(me, "C").strip.split("\r\n");
    }

    immutable t4 = mode[0] == 't';
    foreach (round; 0 .. 12) // connections land on any thread
    {
        auto c = new Raw(port, 5.seconds);
        c.send(enc("ECHO", "hello"));
        c.expect("$5\r\nhello\r\n");
        immutable me = c.sock.localAddress.toString;
        immutable end = format("end%d", round);
        string all;
        foreach (x; [["SET", "a", "1"], ["SELECT", "3"], ["GET", "a"], ["SELECT", "0"], ["NOSUCH", "x"], ["GET"],
                ["AUTH", "default", "secret"], ["HELLO", "2", "AUTH", "default", "secret"], ["CONFIG", "SET", "maxclients", "9999"],
                ["ACL", "WHOAMI"], ["MULTI"], ["SET", "m", "1"], ["INCR", "m"], ["EXEC"], ["MULTI"], ["SET", "m", "2"], ["DISCARD"],
                ["MGET", "a", "b", "c", "d"], ["GET", "a"], ["GET", "a"], ["GET", "a"]])
            all ~= enc(x);
        auto want = [`[0 C] "ECHO" "hello"`, `[0 C] "SET" "a" "1"`, `[3 C] "SELECT" "3"`, `[3 C] "GET" "a"`, `[0 C] "SELECT" "0"`,
            `[0 C] "AUTH" "(redacted)" "(redacted)"`, `[0 C] "HELLO" "2" "AUTH" "(redacted)" "(redacted)"`, `[0 C] "ACL" "WHOAMI"`,
            `[0 C] "MULTI"`, `[0 C] "SET" "m" "1"`, `[0 C] "INCR" "m"`, `[0 C] "EXEC"`, `[0 C] "MULTI"`, `[0 C] "DISCARD"`,
            `[0 C] "MGET" "a" "b" "c" "d"`, `[0 C] "GET" "a"`, `[0 C] "GET" "a"`, `[0 C] "GET" "a"`];
        if (!t4)
        {
            all ~= enc("EVAL", "return redis.call('SET',KEYS[1],ARGV[1])", "1", "k", "v");
            want ~= [`[0 C] "EVAL" "return redis.call('SET',KEYS[1],ARGV[1])" "1" "k" "v"`, `[0 lua] "SET" "k" "v"`];
        }
        c.send(all ~ enc("PUBLISH", "nobody", end));
        want ~= format(`[0 C] "PUBLISH" "nobody" "%s"`, end);
        const got = lines(me, end);
        rep.want("the lines", got.join("\n"), want.join("\n"));
        if (got != want)
            return;
    }

    // From many at once: none is missing, and each client's are in order.
    enum CLIENTS = 8, EACH = 3000;
    size_t[string] next;
    size_t bad, seen;
    void delegate()[] jobs;
    jobs ~= {
        ubyte[1 << 16] b;
        string rest;
        while (seen < CLIENTS * EACH)
        {
            immutable n = m.some(b[]);
            enforce(n, "closed");
            auto l = (rest ~ cast(string) b[0 .. n].idup).split("\r\n");
            rest = l[$ - 1];
            foreach (x; l[0 .. $ - 1])
            {
                auto w = x.split('"'); // "SET" "cN" "i"
                if (w.length != 7 || w[1] != "SET")
                    continue;
                bad += w[5] != next.get(w[3], 0).to!string;
                next[w[3]] = next.get(w[3], 0) + 1;
                seen++;
            }
        }
    };
    foreach (i; 0 .. CLIENTS)
        (int i) {
            jobs ~= { (new Client(port)).many(iota(EACH).map!(k => q("SET", format("c%d", i), k.to!string)).array); };
        }(i);
    together(rep, jobs);
    rep.want("lines of many", seen, CLIENTS * EACH);
    rep.want("out of order", bad, 0);

    // It goes, and another takes its place.
    m.sock.close;
    auto c = new Client(port);
    c("SET", "a", "2");
    m = new Raw(port, 5.seconds);
    m.send(enc("MONITOR") ~ enc("MONITOR") ~ enc("PING"));
    m.expect("+OK\r\n+PONG\r\n");
    c("SET", "a", "last");
    rep.want("its own, too", lines("?", "last").map!(x => x.findSplitAfter("] ")[1]).join("\n"), "\"PING\"\n\"SET\" \"a\" \"last\"");

    foreach (k; 0 .. 200) // what ran before MONITOR is not for it, though the one before it was not told yet
    {
        c("SET", "a", "early");
        auto n = new Raw(port, 5.seconds);
        n.send(enc("MONITOR") ~ enc("ECHO", "mine"));
        n.expect("+OK\r\n$4\r\nmine\r\n");
        const got = n.line;
        if (!got.canFind("ECHO"))
        {
            rep.fail("a new monitor was told of: " ~ got);
            break;
        }
        n.sock.close;
    }

    // RESET: as a connection just made, whatever it was before.
    auto r = new Raw(port, 5.seconds);
    c("SET", "where", "zero");
    r.send(enc("SELECT", "5") ~ enc("SET", "where", "five"));
    r.expect("+OK\r\n+OK\r\n");
    foreach (before; [enc("SELECT", "5"), enc("CLIENT", "SETNAME", "bob"), enc("MULTI"), enc("SUBSCRIBE", "ch"),
            enc("CLIENT", "REPLY", "OFF"), enc("MONITOR"), enc("HELLO", "3") ~ enc("SUBSCRIBE", "ch")])
    {
        r = new Raw(port, 5.seconds);
        r.send(before);
        sleep(30.msecs);
        r.send(enc("RESET") ~ enc("GET", "where") ~ enc("CLIENT", "GETNAME") ~ enc("HGETALL", "none") ~ enc("ECHO", "end"));
        string got;
        ubyte[4096] b;
        while (!got.endsWith("$3\r\nend\r\n"))
        {
            immutable n = r.some(b[]);
            enforce(n, "closed: " ~ got);
            got ~= cast(string) b[0 .. n].idup;
        }
        rep.want("after " ~ before.replace("\r\n", " "), got.findSplit("+RESET\r\n")[2],
                "$4\r\nzero\r\n$-1\r\n*0\r\n$3\r\nend\r\n");
        c("PUBLISH", "ch", "x");
        r.send(enc("PING"));
        r.expect("+PONG\r\n");
    }
    rep.want("one argument too many", c("RESET", "x").err, true);
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
