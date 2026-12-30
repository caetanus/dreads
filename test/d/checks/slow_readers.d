/// What is sent to a client that others send to: all of it, however fast it comes; one that does not read is
/// let go (client-output-buffer-limit), not left without some of it and none the wiser. [MODE,...]
module checks.slow_readers;

import lib, raw, state;
import core.memory : GC;
import std.path : buildPath;

private enum LIMIT = "client-output-buffer-limit";

/// What comes, until `want` bytes have or no more does. True: the other side closed.
private bool drain(Raw r, ref size_t got, size_t want)
{
    static ubyte[1 << 18] b; // (nothing of it is looked at)
    try
        while (got < want)
        {
            immutable n = r.some(b[]);
            if (n == 0)
                return true;
            got += n;
        }
    catch (Exception x)
        return x.msg.canFind("connection lost");
    return false;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("slowreaders-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port);
    string limits() { return c("CONFIG", "GET", LIMIT).a[1].s; }
    string kills() { return c.info("stats", "client_output_buffer_limit_disconnections").to!string; }

    rep.want("as in Redis", limits, "normal 0 0 0 slave 268435456 67108864 60 pubsub 33554432 8388608 60");

    // Many publishers at once, for readers that do nothing else.
    enum SUBS = 4, PUBS = 8, EACH = 12_000;
    enum message = "*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$5\r\nhello\r\n", hello = "*3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n";
    Raw[] subs;
    foreach (_; 0 .. SUBS)
    {
        subs ~= new Raw(port, 3.seconds);
        subs[$ - 1].send(enc("SUBSCRIBE", "ch"));
        subs[$ - 1].expect(hello);
    }
    size_t[SUBS] got;
    void delegate()[] jobs;
    foreach (i; 0 .. SUBS)
        (int i) { jobs ~= { cast(void) subs[i].drain(got[i], message.length * PUBS * EACH); }; }(i);
    foreach (_; 0 .. PUBS)
        jobs ~= { (new Client(port)).many(iota(EACH).map!(i => q("PUBLISH", "ch", "hello")).array); };
    together(rep, jobs);
    foreach (i; 0 .. SUBS)
        rep.want(format("messages to %d", i), got[i] / message.length, PUBS * EACH);

    // Replies to a subscriber are its own affair: they wait for it, and all come.
    auto big = 'x'.repeat(1_000_000).array.idup;
    c("SET", "big", big);
    {
        auto r = new Raw(port, 3.seconds);
        r.send(enc("HELLO", "3") ~ enc("SUBSCRIBE", "quiet"));
        enum REPLIES = 60;
        auto t = guard(rep, () { r.send(enc("GET", "big").repeat(REPLIES).join ~ enc("PING", "the end")); });
        sleep(300.msecs);
        rep.want("nobody is let go for them", kills, "0");
        size_t n;
        cast(void) r.drain(n, REPLIES * (big.length + 12));
        rep.want("the replies", n >= REPLIES * (big.length + 12), true);
        t.join;
    }

    // One that does not read.
    auto line = 'y'.repeat(100_000).array.idup;
    int until(string what, string channel, int most)
    {
        foreach (i; 0 .. most)
            if (c("PUBLISH", channel, line).toString == ":0")
                return i;
        return most;
    }
    Raw deaf(string channel)
    {
        auto r = new Raw(port, 3.seconds);
        r.send(enc("SUBSCRIBE", channel));
        cast(void) r.take(4);
        return r;
    }
    auto r = deaf("hard");
    immutable at = until("hard", "hard", 1000);
    rep.want(format("let go beyond 32 MB (after %d of 0.1 MB)", at), at >= 320 && at < 420, true); // (the system holds some, too)
    size_t n;
    rep.want("it is told so", r.drain(n, size_t.max), true);
    rep.want("counted", kills, "1");

    rep.want("CONFIG SET", c("CONFIG", "SET", LIMIT, "pubsub 0 1mb 1").s, "OK");
    r = deaf("soft");
    GC.collect(); // (nobody looks at it again: it is there all the same, see Raw)
    foreach (_; 0 .. 100)
        c("PUBLISH", "soft", line);
    rep.want("not at once", c("PUBLISH", "soft", "x").toString, ":1");
    rep.want("but in time, with nothing more said", eventually(() => kills == "2", 5.seconds), true);
    r = deaf("back");
    foreach (_; 0 .. 100)
        c("PUBLISH", "back", line);
    n = 0;
    cast(void) r.drain(n, 100 * line.length);
    sleep(2500.msecs);
    rep.want("one that read in time stays", c("PUBLISH", "back", "x").toString, ":1");

    // `normal`: what is said about keys that somebody keeps, too
    c("CONFIG", "SET", LIMIT, "pubsub 0 0 0 normal 2mb 0 0");
    rep.want("CONFIG GET", limits, "normal 2097152 0 0 slave 268435456 67108864 60 pubsub 0 0 0");
    r = new Raw(port, 3.seconds);
    r.send(enc("HELLO", "3") ~ enc("CLIENT", "TRACKING", "ON", "BCAST"));
    cast(void) r.take(4);
    sleep(100.msecs);
    c.many(iota(200).map!(i => q("SET", line ~ i.to!string, "1")).array);
    n = 0;
    rep.want("a tracker that does not read", r.drain(n, size_t.max), true);
    r = new Raw(port, 3.seconds);
    c("SET", "huge", 'z'.repeat(3_000_000).array.idup);
    r.send(enc("GET", "big"));
    cast(void) r.take(big.length);
    r = new Raw(port, 3.seconds);
    r.send(enc("GET", "huge"));
    n = 0;
    rep.want("a reply beyond the limit", r.drain(n, 3_000_000), true);

    c("CONFIG", "SET", LIMIT, "normal 0 0 0");
    foreach (bad; ["pubsub 1 2", "master 0 0 0", "pubsub x 2 3", "pubsub 1 2 -3"])
        rep.want(bad, c("CONFIG", "SET", LIMIT, bad).err, true);
    rep.want("as it was", limits, "normal 0 0 0 slave 268435456 67108864 60 pubsub 0 0 0");
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
