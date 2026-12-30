/// `active-expire sweep`: keys and fields whose time has run out go without anybody reading them, however they
/// got it, also after a restart; those that have time stay; who listens hears. [MODE,...]
module checks.expiry_sweep;

import lib, raw, state;
import std.datetime.systime : Clock;
import std.path : buildPath;

private enum PLAIN = 60_000, MANY = 100_000;

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("sweep-" ~ mode), port);
    s.opts = spread(mode) ~ ["--appendonly", "yes", "--notify-keyspace-events", "Exh", "--active-expire", "sweep"];
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port, 20.seconds);
    c("CONFIG", "SET", "active-expire", "no"); // all is to have run out first
    for (int i; i < PLAIN; i += 1000)
        c.many(iota(i, i + 1000).map!(n => q("SET", format("plain:%d", n), n)).array);

    // every way to a deadline, one key each
    long names;
    void way(string[][] cmds...)
    {
        foreach (r; c.many(cmds.dup))
            if (r.err)
                rep.fail(format("%s: %s", cmds, r));
    }
    enum T = 1500;
    immutable at = format("%d", Clock.currTime.toUnixTime * 1000 + T);
    way(q("SET", "a1", 1, "PX", T));
    way(q("SET", "a2", 1), q("PEXPIRE", "a2", T));
    way(q("SET", "a3", 1), q("PEXPIREAT", "a3", at));
    way(q("PSETEX", "a4", T, 1));
    way(q("SET", "a5", 1), q("GETEX", "a5", "PX", T));
    way(q("RPUSH", "a6", 1), q("EXPIRE", "a6", 1));
    way(q("SET", "{a}7", 1, "PX", T), q("COPY", "{a}7", "{a}8"));
    way(q("SET", "{a}9x", 1, "PX", T), q("RENAME", "{a}9x", "{a}9"));
    way(q("SETEX", "a10", 1, 1));
    way(q("HSET", "h1", "f", 1), q("HPEXPIRE", "h1", T, "FIELDS", 1, "f"));
    way(q("HSET", "h2", "f", 1, "stays", 2), q("HPEXPIRE", "h2", T, "FIELDS", 1, "f"));
    way(q("XADD", "a11", "*", "f", "v"), q("PEXPIRE", "a11", T));
    way(q("SET", "a12", 1, "PX", 100_000), q("SET", "a12", 2, "KEEPTTL"), q("PEXPIRE", "a12", T));
    way(q("SET", "m1", 1, "PX", T), q("MOVE", "m1", 3));
    c("RESTORE", "a13", T, c("DUMP", "plain:1").s);
    // these stay
    way(q("SET", "s1", 1, "PX", T), q("PERSIST", "s1"), q("SET", "s2", 1, "PX", T), q("SET", "s2", 2),
        q("SET", "s3", 1, "EX", 1000), q("SET", "s4", 1, "PX", T), q("PEXPIRE", "s4", 900_000));
    foreach (i; 0 .. MANY / 1000)
        c.many(iota(i * 1000, i * 1000 + 1000).map!(n => q("SET", format("gone:%d", n), n, "PX", T)).array);
    sleep(1700.msecs);

    auto l = new Client(port, 5.seconds);
    l("PSUBSCRIBE", "__keyevent@*");
    if (mode != "4") // (there the listener's own shard is enough for the question)
        c("SELECT", 0);
    immutable t = clock;
    c("CONFIG", "SET", "active-expire", "sweep");
    immutable want = PLAIN + 5; // s1..s4, h2
    if (!eventually(() => c("DBSIZE").num == want, 15.seconds))
        rep.fail(format("%d keys are left, want %d", c("DBSIZE").num, want));
    immutable took = clock - t;
    if (took > 8)
        rep.fail(format("%.1f s for %d keys", took, MANY));
    c("SELECT", 3);
    if (!eventually(() => c("DBSIZE").num == 0, 5.seconds))
        rep.fail("the one in database 3 is left");
    c("SELECT", 0);
    rep.want("the field that had no time", c("HGETALL", "h2").toString, "[stays, 2]");

    // a database where only fields have a time
    c("SELECT", 5);
    c.many([q("HSET", "only", "f", 1), q("HPEXPIRE", "only", 200, "FIELDS", 1, "f")]);
    if (!eventually(() => c("DBSIZE").num == 0, 5.seconds))
        rep.fail("a hash whose only field ran out is left, no key had a time");
    c("SELECT", 0);
    rep.want("those that stay", c("EXISTS", "s1").num == 1 && c("GET", "s2") == "2" && c("PTTL", "s3").num > 900_000 && c("PTTL", "s4").num > 800_000, true);
    long heard;
    bool[string] seen;
    try
        while (heard < MANY)
        {
            auto m = l.read;
            if (m.a.length == 4 && m.a[2].s.endsWith(":expired"))
            {
                heard++;
                seen[m.a[3].s] = true;
            }
        }
    catch (Exception)
    {
    }
    rep.want("told of, each once", heard == seen.length && heard >= MANY, true);

    // while asked for others: nobody waits long
    auto w = new Client(port, 20.seconds);
    double worst = 0, ours = 0, disk = 0; // (the longest; of it, what our own loop or the disk stood still)
    auto waits = new Waits(e, false);
    foreach (i; 0 .. MANY / 1000)
        c.many(iota(i * 1000, i * 1000 + 1000).map!(n => q("SET", format("gone:%d", n), n, "PX", 1200)).array);
    immutable end = clock + 2.5;
    while (clock < end)
    {
        immutable b = clock;
        w("GET", "plain:7");
        immutable took1 = clock - b;
        if (took1 > worst)
        {
            worst = took1;
            disk = waits.disks(b); // (waits: the other loop has been there then)
            ours = waits.ours(b);
        }
        sleep(1.msecs);
    }
    waits.end();
    note(format("the longest read took %.0f ms; of these our own loop stood still for %.0f, and the disk for %.0f", worst * 1000, ours * 1000, disk * 1000));
    if (worst - ours > 0.05)
        rep.fail(format("a read waited %.0f ms", worst * 1000));
    if (!eventually(() => c("DBSIZE").num == want, 10.seconds))
        rep.fail("the second time some are left");

    // what the log gives back has its time too
    way(q("SET", "late", 1, "PX", 1500), q("HSET", "hl", "f", 1), q("HPEXPIRE", "hl", 1500, "FIELDS", 1, "f"));
    s.stop;
    s.start(false).up;
    c = new Client(port, 20.seconds);
    if (!eventually(() => c("DBSIZE").num == want, 6.seconds))
        rep.fail(format("after a restart: %d keys, want %d", c("DBSIZE").num, want));
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
