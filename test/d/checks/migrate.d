/// MIGRATE loses no key and no write: all the keys named go whatever their shards, an answer that is an error leaves
/// the kept connection as good as before, several at once do not mix, and what is written meanwhile arrives. [MODE,...]
///
/// Redis 8 gives the same answers. `=PORT` as the mode asks a server that is already there.
module checks.migrate;

import lib, modes;
import core.time : MonoTime;
import std.path : buildPath;
import vibe.core.net : listenTCP, TCPConnection;

private enum BUSY = "-ERR Target instance replied with error: BUSYKEY Target key name already exists.";

private void look(Env e, Report rep, string mode, ushort port, Server srv)
{
    immutable to = cast(ushort)(port + 20), locked = cast(ushort)(port + 40);
    auto there = new Server(e.bin, e.dir.buildPath("migrate-to-" ~ mode), to), closed = new Server(e.bin,
            e.dir.buildPath("migrate-lock-" ~ mode), locked, "--requirepass", "secret");
    scope (exit)
    {
        there.stop;
        closed.stop;
    }
    there.start(true).up;
    closed.start(true);
    if (!eventually(() => ask(locked, q("PING"))[0].toString.canFind("NOAUTH"), 20.seconds))
        return rep.fail("no server with a password");
    auto a = new Client(port, 30.seconds), b = new Client(to, 30.seconds);
    string mig(A...)(Client c, string key, A more) { return c("MIGRATE", "127.0.0.1", to, key, 0, 5000, more).toString; }
    string many(Client c, string[] opts, string[] keys) { return c.opCall(["MIGRATE", "127.0.0.1", to.to!string, "", "0", "5000"] ~ opts ~ ["KEYS"] ~ keys).toString; }
    void clear() { a("FLUSHALL"); b("FLUSHALL"); }

    // all of them, of every type, with their time to live
    clear;
    auto names = iota(600).map!(i => format("k%d", i)).array;
    foreach (n; names)
        a("SET", n, "v" ~ n);
    rep.want("600 keys", many(a, [], names), "OK");
    rep.want("600 keys: left", a("DBSIZE").toString, ":0");
    rep.want("600 keys: arrived", b("DBSIZE").toString, ":600");
    rep.want("a value", b("GET", "k599").toString, "vk599");
    clear;
    a("RPUSH", "l", 1, 2, 3); a("HSET", "h", "f", "v"); a("ZADD", "z", 1.5, "m"); a("SADD", "s", "x"); a("XADD", "x", "1-1", "f", "v");
    a("SET", "t", "v", "PX", 100_000);
    rep.want("types", many(a, [], ["l", "h", "gone", "z", "s", "x", "t"]), "OK");
    rep.want("types: left", a("DBSIZE").toString, ":0");
    rep.want("types", [b("LRANGE", "l", 0, -1), b("HGETALL", "h"), b("ZRANGE", "z", 0, -1, "WITHSCORES"), b("SMEMBERS", "s"), b("XLEN", "x")]
            .map!(r => r.toString).join(" "), "[1, 2, 3] [f, v] [m, 1.5] [x] :1");
    immutable ttl = b("PTTL", "t").toString[1 .. $].to!long;
    if (ttl < 50_000 || ttl > 100_000)
        rep.fail(format("the time to live arrived as %d", ttl));
    rep.want("none of them", many(a, [], ["l", "gone"]), "NOKEY");
    rep.want("none, and nobody there", a("MIGRATE", "127.0.0.1", 1, "gone", 0, 300).toString, "NOKEY");

    // one is refused: the others go, and the next call reads its own answers
    clear;
    b("SET", "p1", "theirs");
    foreach (i; 0 .. 4)
        a("SET", format("p%d", i), "mine");
    rep.want("one is there already", many(a, [], ["p0", "p1", "p2", "p3"]), BUSY);
    rep.want("one is there already: left", a("KEYS", "*").toString, "[p1]");
    rep.want("one is there already: arrived", b("DBSIZE").toString, ":4");
    a("SET", "q", "mine");
    b("SET", "q", "theirs");
    foreach (_; 0 .. 5)
        rep.want("the next one", mig(a, "q"), BUSY);
    rep.want("the next one: here", a("GET", "q").toString, "mine");
    rep.want("COPY and REPLACE", mig(a, "q", "COPY", "REPLACE"), "OK");
    rep.want("COPY: here", a("GET", "q").toString, "mine");
    rep.want("REPLACE: there", b("GET", "q").toString, "mine");
    rep.want("another database", a("MIGRATE", "127.0.0.1", to, "q", 3, 5000).toString, "OK");
    a("SET", "q2", 1);
    rep.want("and back in the first", mig(a, "q2"), "OK");
    rep.want("the first", b("EXISTS", "q2").toString, ":1");
    b("SELECT", 3);
    rep.want("the other", b("GET", "q").toString, "mine");
    b("SELECT", 0);

    // the target closed the kept connection
    a("SET", "again", 1);
    b("CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes");
    rep.want("after it was closed", mig(a, "again"), "OK");

    // passwords
    string locks(string[] opts) { return a.opCall(["MIGRATE", "127.0.0.1", locked.to!string, "pw", "0", "5000"] ~ opts).toString; }
    a("SET", "pw", "v");
    if (!locks([]).canFind("NOAUTH"))
        rep.fail("without a password: " ~ locks([]));
    if (!locks(["AUTH", "wrong"]).canFind("WRONGPASS"))
        rep.fail("with a wrong one: " ~ locks(["AUTH", "wrong"]));
    rep.want("refused: it stays", a("GET", "pw").toString, "v");
    rep.want("AUTH", locks(["COPY", "AUTH", "secret"]), "OK");
    if (!locks(["REPLACE"]).canFind("NOAUTH"))
        rep.fail("the password of another call was used");
    rep.want("AUTH2", locks(["REPLACE", "AUTH2", "default", "secret"]), "OK");
    rep.want("AUTH2: left", a("EXISTS", "pw").toString, ":0");

    // several at once, each over a connection of its own; then once more while somebody holds the writes
    // back again and again: one that is half done waits, as any write does
    immutable big = "z".replicate(100_000);
    foreach (what; ["at once", "at once, writes held back"])
    {
        clear;
        foreach (i; 0 .. 200)
            a("SET", format("a%d", i), format("%d-%s", i, big));
        void delegate()[] each;
        foreach (w; 0 .. 4)
            each ~= ((int w) => () {
                auto c = new Client(port, 30.seconds);
                for (int i = w; i < 200; i += 4)
                    if (auto r = mig(c, format("a%d", i)))
                        if (r != "OK")
                            rep.fail(what ~ ": " ~ r);
            })(w);
        bool gone;
        auto holding = what == "at once" ? Task.init : guard(rep, () {
            auto c = new Client(port);
            while (!gone)
            {
                c("CLIENT", "PAUSE", 30, "WRITE");
                sleep(40.msecs);
            }
        });
        together(rep, each);
        gone = true;
        if (holding != Task.init)
            holding.join();
        foreach (i; 0 .. 200)
            if (b("GET", format("a%d", i)).toString != format("%d-%s", i, big))
                rep.fail(format("%s: a%d is not what it was", what, i));
        rep.want(what ~ ": left", a("DBSIZE").toString, ":0");
    }

    // no write is lost: what is added is here or there
    clear;
    long done, found, moved;
    bool over;
    together(rep, () {
        auto c = new Client(port, 30.seconds);
        while (!over)
        {
            c("INCR", "n");
            done++;
        }
    }, () {
        scope (exit) over = true;
        for (immutable from = MonoTime.currTime; moved < 200 && MonoTime.currTime - from < 5.seconds;)
        {
            auto r = mig(a, "n");
            if (r == "OK")
            {
                found += b("GETDEL", "n").toString.to!long;
                moved++;
            }
            else if (r != "NOKEY")
                rep.fail("written meanwhile: " ~ r);
        }
    });
    auto rest = a("GET", "n");
    rep.want(format("written meanwhile (%d moved)", moved), found + (rest.toString.length && rest.toString[0] >= '0' && rest.toString[0] <= '9' ? rest.toString.to!long : 0), done);
    if (moved < 20)
        rep.fail(format("written meanwhile: only %d were moved", moved));

    // a target that says nothing, and one that takes nothing
    auto mute = listenTCP(0, (TCPConnection c) nothrow { try sleep(20.seconds); catch (Exception) {} }, "127.0.0.1");
    scope (exit) mute.stopListening();
    a("SET", "h", 1);
    a("SET", "huge", "z".replicate(30_000_000));
    foreach (k; ["h", "huge"])
    {
        immutable from = MonoTime.currTime;
        auto r = a("MIGRATE", "127.0.0.1", mute.bindAddress.port, k, 0, 700).toString;
        immutable took = MonoTime.currTime - from;
        if (!r.startsWith("-IOERR error or timeout") || took > 6.seconds)
            rep.fail(format("a silent target (%s): %s after %s", k, r, took));
        rep.want("it stays", a("EXISTS", k).toString, ":1");
    }
    a("DEL", "huge");

    // in a transaction, and after a restart what left is not back
    foreach (other; ["after", "{m}after"]) // (another shard's, and the same one's)
        foreach (watch; [false, true])
        {
            a("SET", "m", other);
            if (watch)
                a("WATCH", "m");
            a("MULTI");
            mig(a, "m", "REPLACE");
            a("SET", other, 1);
            a("EXISTS", "m");
            rep.want("MULTI " ~ other, a("EXEC").toString, "[OK, OK, :0]");
            rep.want("MULTI: there", b("GET", "m").toString, other);
        }
    if (srv)
    {
        srv.stop;
        srv.start;
        writable(port);
        auto c = new Client(port, 30.seconds);
        rep.want("after a restart", [c("EXISTS", "m"), c("EXISTS", "a7"), c("EXISTS", "h")].map!(r => r.toString).join(" "), ":0 :0 :1");
    }
}

int run(Env e) { return each(e, "migrate", ALL, (r, mode, port, srv) { look(e, r, mode, port, srv); }, "--appendonly", "yes"); }
