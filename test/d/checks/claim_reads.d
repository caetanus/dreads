/// XREADGROUP CLAIM (redis 8.4): what others left behind and what is new, in one read. [MODE,... [SEED]]
///
/// A model of the group beside the server's: commands by chance, every answer the model's. Then the waits, and
/// all again after kill -9. A MODE that is none of these: the server is
/// already there on PORT (redis, to see that the model is right).
module checks.claim_reads;

import lib, modes;
import std.math : abs;
import std.random : uniform, unpredictableSeed, Rnd = Xorshift;
import std.range : chunks;

/// The time of day, in s.
private double wall()
{
    import std.datetime.systime : Clock;

    return (Clock.currStdTime - 621_355_968_000_000_000L) / 1e7;
}

private struct Held
{
    string who;
    double since; // when it was delivered, in s
    int times;
    int turn; // the how-manyeth delivery it was
}

private struct Model
{
    int[] stream; // ids as n-1
    bool[int] gone;
    int last; // delivered
    Held[int] held;
    int turns;
    bool byTurn; // of those delivered in the same ms: redis gives them as they were, we by id

    /// What XREADGROUP gives, as "id times" (idle is looked at by the caller), and does.
    string[] read(string who, size_t count, long idle, bool noack, double now)
    {
        string[] r;
        if (idle >= 0)
        {
            auto old = held.keys.filter!(i => i !in gone && now - held[i].since >= idle / 1e3).array;
            old.sort!((a, b) => held[a].since < held[b].since || held[a].since == held[b].since
                    && (byTurn ? held[a].turn < held[b].turn : a < b));
            foreach (i; old)
            {
                if (count && r.length == count)
                    break;
                r ~= format("%d-1 %d", i, held[i].times);
                held[i] = Held(who, now, held[i].times + 1, ++turns);
            }
        }
        foreach (i; stream)
            if (i > last && i !in gone && !(count && r.length == count))
            {
                r ~= idle >= 0 ? format("%d-1 0", i) : format("%d-1", i);
                last = i;
                if (!noack)
                    held[i] = Held(who, now, 1, ++turns);
            }
        return r;
    }
}

private void one(Report rep, string mode, ushort port, Server s, uint seed)
{
    auto rnd = Rnd(seed);
    auto c = new Client(port, 20.seconds);
    c("DEL", "s", "w", "t");
    c("XGROUP", "CREATE", "s", "g", "$", "MKSTREAM");
    Model m;
    m.byTurn = s is null;
    immutable born = cast(long)(wall * 1e3); // (the ms of what is made old are exact)
    int next;
    immutable whos = ["ann", "bob", "eve"];

    void same()
    {
        auto got = c("XPENDING", "s", "g", "-", "+", 100_000).a.map!(x => format("%s %s %s", x.a[0], x.a[1], x.a[3])).array;
        auto want = m.held.keys.sort.map!(i => format("%d-1 %s :%d", i, m.held[i].who, m.held[i].times)).array;
        rep.want("what is pending", got, want);
        foreach (who; whos)
        {
            immutable n = m.held.byValue.count!(h => h.who == who);
            auto info = c("XINFO", "CONSUMERS", "s", "g").a.filter!(x => x.a[1] == who).array;
            if (info.length || n)
                rep.want("pending of " ~ who, info[0].a[3].num, n);
        }
    }

    foreach (step; 0 .. 1200)
    {
        immutable who = whos[uniform(0, $, rnd)], k = uniform(0, 100, rnd);
        if (k < 30)
        {
            m.stream ~= ++next;
            c("XADD", "s", format("%d-1", next), "f", next);
        }
        else if (k < 60)
        {
            immutable count = [0, 1, 2, 5, 40][uniform(0, $, rnd)];
            // (ages are multiples of 100 s: a few ms do not matter)
            immutable idle = [-1, 0, 50_000, 150_000, 550_000, 10_000_000][uniform(0, $, rnd)];
            immutable noack = uniform(0, 5, rnd) == 0;
            auto cmd = q("XREADGROUP", "GROUP", "g", who) ~ (count ? q("COUNT", count) : null) ~ (idle >= 0 ? q("CLAIM", idle) : null)
                ~ (noack ? q("NOACK") : null) ~ q("STREAMS", "s", ">");
            // times are kept in ms: each delivery in one of its own, so the order is known
            sleep(3.msecs);
            immutable now = wall;
            double[int] since;
            foreach (i, h; m.held)
                since[i] = h.since;
            auto want = m.read(who, count, idle, noack, now);
            string[] got;
            foreach (x; c(cmd).a)
                foreach (y; x.a[1].a)
                {
                    got ~= idle >= 0 ? format("%s %d", y.a[0], y.a[3].num) : y.a[0].s;
                    immutable id = y.a[0].s.until('-').to!int;
                    rep.want("the fields of " ~ y.a[0].s, y.a[1].toString, format("[f, %d]", id));
                    if (idle >= 0)
                    {
                        immutable age = y.a[3].num ? (now - since[id]) * 1e3 : 0;
                        if (abs(y.a[2].num - age) > 5_000)
                            rep.fail(format("%s idle for %d ms, want %.0f", y.a[0], y.a[2].num, age));
                    }
                }
            rep.want(format("step %d: %-(%s %)", step, cmd), got, want);
        }
        else if (k < 72 && m.held.length)
        {
            immutable i = m.held.keys.sort.array[uniform(0, $, rnd)];
            c("XACK", "s", "g", format("%d-1", i));
            m.held.remove(i);
        }
        else if (k < 90 && m.held.length)
        {
            immutable i = m.held.keys.sort.array[uniform(0, $, rnd)], at = born - 100_000 * uniform(1, 9, rnd) - i % 7;
            if (i in m.gone)
                continue; // (XCLAIM lets go of it)
            c("XCLAIM", "s", "g", who, 0, format("%d-1", i), "TIME", at, "JUSTID");
            m.held[i] = Held(who, at / 1e3, m.held[i].times, ++m.turns);
        }
        else if (k < 95 && m.stream.length)
        {
            immutable i = m.stream[uniform(0, $, rnd)];
            c("XDEL", "s", format("%d-1", i));
            m.gone[i] = true;
        }
        else if (k == 99)
        {
            c("XGROUP", "DELCONSUMER", "s", "g", who);
            foreach (i; m.held.keys)
                if (m.held[i].who == who)
                    m.held.remove(i);
        }
        if (step % 100 == 99)
            same();
        if (step == 600 && s)
        {
            sleep(1200.msecs); // (the log is written once a second)
            s.stop(9);
            s.start.up;
            writable(port);
            c = new Client(port, 20.seconds);
            same();
        }
        if (!rep.ok)
        {
            rep.fail(format("seed %d", seed));
            return;
        }
    }

    // the waits: it wakes when something is old enough, whether anybody writes or not
    c("XGROUP", "CREATE", "w", "g", "$", "MKSTREAM");
    c("XADD", "w", "1-1", "f", "v");
    // (given out no earlier than this: with raft the time is that of the entry, and until the answer
    // comes, with the log on the disk, a good part of the 300 ms may be over)
    auto due = clock;
    c("XREADGROUP", "GROUP", "g", "ann", "STREAMS", "w", ">");
    foreach (block; [0, 5000])
    {
        immutable t = clock;
        auto r = c("XREADGROUP", "GROUP", "g", "bob", "BLOCK", block, "CLAIM", 300, "STREAMS", "w", ">");
        immutable took = clock - t;
        rep.want("given after a wait", r.toString.startsWith("[[w, [[1-1, [f, v], :"), true);
        if (rep.ok && r.a[0].a[1].a[0].a[2].num < 300)
            rep.fail("given before its time: " ~ r.toString);
        due += .3;
        if (t + took < due - .002 || took > 1.5)
            rep.fail(format("BLOCK %d CLAIM 300 took %.0f ms, %.0f ms from when it could be given", block, took * 1e3, (t + took - due) * 1e3));
    }
    immutable t = clock;
    rep.want("nothing old enough", c("XREADGROUP", "GROUP", "g", "bob", "BLOCK", 200, "CLAIM", 60_000, "STREAMS", "w", ">").toString, "nil");
    if (clock - t < .19 || clock - t > 1.2)
        rep.fail(format("BLOCK 200 took %.0f ms", (clock - t) * 1e3));
    if (s !is null) // (redis lets it sleep)
    {
        auto b = new Client(port, 20.seconds);
        b.post(q("XREADGROUP", "GROUP", "g", "eve", "BLOCK", 0, "CLAIM", 60_000, "STREAMS", "w", ">"));
        sleep(50.msecs);
        c("XCLAIM", "w", "g", "ann", 0, "1-1", "IDLE", 90_000); // made old by another
        rep.want("told that it is old now", b.read.toString.startsWith("[[w, [[1-1, [f, v], :9"), true);
    }

    foreach (x; [["-1", "must be a positive integer"], ["x", "is not an integer or out of range"], ["1.5", "is not an integer or out of range"],
            ["99999999999999999999", "is not an integer or out of range"]])
        rep.want("CLAIM " ~ x[0], c("XREADGROUP", "GROUP", "g", "b", "CLAIM", x[0], "STREAMS", "w", ">").toString, "-ERR min-idle-time " ~ x[1]);
    rep.want("CLAIM of long.max", c("XREADGROUP", "GROUP", "g", "b", "CLAIM", long.max, "STREAMS", "w", ">").toString, "nil");
    rep.want("XREAD CLAIM", c("XREAD", "CLAIM", 5, "STREAMS", "w", 0).toString,
            "-ERR The CLAIM option is only supported by XREADGROUP. You called XREAD instead.");

    // a lot of them, few at a time: each read costs what it gives
    enum MANY = 60_000;
    c("XGROUP", "CREATE", "t", "g", "$", "MKSTREAM");
    foreach (chunk; iota(MANY).chunks(1000))
        c.many(chunk.map!(i => q("XADD", "t", format("%d-1", i + 1), "f", "v")).array);
    c("XREADGROUP", "GROUP", "g", "ann", "STREAMS", "t", ">");
    sleep(5.msecs);
    immutable t1 = clock;
    int given;
    foreach (chunk; iota(MANY / 10).chunks(100))
        foreach (r; c.many(chunk.map!(i => q("XREADGROUP", "GROUP", "g", "bob", "COUNT", 10, "CLAIM", 1, "STREAMS", "t", ">")).array))
            foreach (x; r.a)
                given += x.a[1].a.length;
    immutable took = clock - t1;
    note(format("%s: %d claimed 10 at a time in %.2f s", mode, given, took));
    rep.want("all given", given >= MANY, true);
    if (took > 6)
        rep.fail(format("%d claimed 10 at a time took %.1f s", given, took));
}

int run(Env e)
{
    immutable seed = e.args.length > 1 ? e.args[1].to!uint : unpredictableSeed;
    return each(e, "claim", ALL, (r, mode, port, srv) => one(r, mode, port, srv, seed), "--appendonly", "yes");
}
