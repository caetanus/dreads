/// A batch that an idempotent producer sends again is stored once: after a SIGKILL amid the first time, and when the first
/// is still on its way on another connection. (Up to v0.13.18 the messages went in one step and the number of the batch in
/// another, in another shard: a stop in between, or both at once, stored it twice.) [MODE ...]
module checks.kafka_twice;

import lib, kafkav2, modes : options;
import core.sys.posix.signal : SIGKILL;
import core.time : usecs;
import vibe.core.core : runTask, sleep;

int run(Env e)
{
    int bad;
    foreach (i, mode; e.args.length ? e.args : ["1", "4", "T4", "raft", "raft4", "raftT4"])
    {
        auto rep = new Report;
        try
            one(e, mode, cast(ushort)(e.port + i * 20), rep);
        catch (Exception why)
            rep.fail(why.msg);
        bad |= rep.end(mode);
    }
    return bad;
}

enum PARTS = 8, WRITERS = 24, ROUNDS = 5, EACH = 3;

private void one(Env e, string mode, ushort port, Report rep)
{
    immutable kport = cast(ushort)(port + 10);
    auto s = new Server(e.bin, e.dir ~ format("/ktwice-%d", port), port, options(mode, port) ~ ["--kafka-port", kport.to!string, "--appendonly", "yes"]);
    scope (exit) s.stop;
    Kafka open() // (a raft node is no leader yet when it answers)
    {
        foreach (i; 0 .. 1000)
            try
            {
                auto k = new Kafka(kport, 8.seconds);
                k.create("t", PARTS);
                k.offset("t", 0, -1);
                return k;
            }
            catch (Exception)
                sleep(10.msecs);
        throw new Exception("no Kafka");
    }

    s.start(true).up;
    Producer[WRITERS] who;
    int[WRITERS] seq; // (of the batch that is not acknowledged yet)
    long[WRITERS] acked = -1; // where the last one went
    {
        auto k = open();
        foreach (ref w; who)
            rep.want("an id", k.init("", w), 0);
        k.close;
    }
    static string[] values(int w, int seq) { return EACH.iota.map!(i => format("%d:%d", w, seq + i)).array; }

    /// What there is: each message of each writer once, in order, as far as acknowledged at least.
    void look(string when)
    {
        auto k = open();
        scope (exit) k.close;
        int[WRITERS] next;
        foreach (p; 0 .. PARTS)
            for (long at;;)
            {
                auto b = k.fetch("t", p, at, 1 << 20);
                if (!b.values.length)
                    break;
                foreach (i, v; b.values)
                {
                    immutable w = v.findSplit(":")[0].to!int, n = v.findSplit(":")[2].to!int;
                    if (n != next[w])
                        return rep.fail(format("%s: writer %d: the message %d where %d was to come, at %d of %d", when, w, n, next[w], at + i, p));
                    next[w]++;
                }
                at += b.values.length;
            }
        foreach (w; 0 .. WRITERS)
            if (next[w] < seq[w])
                return rep.fail(format("%s: writer %d: %d messages of %d that were acknowledged", when, w, next[w], seq[w]));
    }

    long again;
    foreach (round; 0 .. ROUNDS)
    {
        bool over;
        int busy;
        foreach (int w; 0 .. WRITERS)
        {
            busy++;
            runTask((int w) nothrow {
                try
                {
                    auto k = new Kafka(kport, 8.seconds);
                    scope (exit) k.close;
                    while (!over)
                    {
                        long at;
                        immutable err = k.produceAs(who[w], "t", w % PARTS, seq[w], values(w, seq[w]), at);
                        if (err)
                            rep.fail(format("round %d, writer %d, %d: error %d", round, w, seq[w], err));
                        if (err)
                            break;
                        seq[w] += EACH;
                        if (at <= acked[w])
                            rep.fail(format("round %d, writer %d: at %d, and the one before at %d", round, w, at, acked[w]));
                        acked[w] = at;
                    }
                }
                catch (Exception x)
                    if (!over)
                        try
                            rep.fail(x.msg);
                        catch (Exception)
                        {
                        }
                busy--;
            }, w);
        }
        sleep(msecs(300 + 37 * round));
        over = true;
        s.stop(SIGKILL);
        while (busy)
            sleep(2.msecs);
        s.start(false).up;
        auto k = open();
        foreach (int w; 0 .. WRITERS) // nobody knows whether these were stored: again
        {
            long at;
            immutable err = k.produceAs(who[w], "t", w % PARTS, seq[w], values(w, seq[w]), at);
            if (err)
                return rep.fail(format("round %d, writer %d, %d again: error %d", round, w, seq[w], err));
            seq[w] += EACH;
            // where it is told to be, it is
            auto b = k.fetch("t", w % PARTS, at, 1 << 12);
            if (!b.values.length || b.values[0] != format("%d:%d", w, seq[w] - EACH))
                return rep.fail(format("round %d, writer %d: %d is told to be at %d, and there is %s", round, w, seq[w] - EACH, at, b.values.length ? b.values[0] : "nothing"));
            acked[w] = at;
            again++;
        }
        k.close;
        look(format("round %d", round));
        if (!rep.ok)
            return;
    }

    // the same batch on several connections at once: one place, told to all
    Kafka[4] ks;
    foreach (ref k; ks)
        k = open();
    foreach (turn; 0 .. 400)
    {
        immutable w = turn % WRITERS;
        long[ks.length] at, err;
        int busy;
        foreach (i; 0 .. ks.length)
        {
            busy++;
            runTask((size_t i) nothrow {
                try
                    err[i] = ks[i].produceAs(who[w], "t", w % PARTS, seq[w], values(w, seq[w]), at[i]);
                catch (Exception x)
                    err[i] = 1000;
                busy--;
            }, i);
        }
        while (busy)
            sleep(50.usecs);
        seq[w] += EACH;
        if (err != [0, 0, 0, 0] || at != [at[0], at[0], at[0], at[0]])
            return rep.fail(format("the same batch on four connections at once: errors %s, at %s", err, at));
    }
    foreach (k; ks)
        k.close;
    look("at the end");

    // while the first ones are thrown away: each is where it is told to be, also when it is asked for again
    bool over;
    int busy;
    long cuts;
    void go(void delegate() what)
    {
        busy++;
        runTask((void delegate() w) nothrow {
            try
                w();
            catch (Exception x)
                try
                    rep.fail(x.msg);
                catch (Exception)
                {
                }
            busy--;
        }, what);
    }

    void cutter(int p)
    {
        auto k = open();
        scope (exit) k.close;
        while (!over)
        {
            immutable from = k.offset("t", p, -2), to = k.offset("t", p, -1);
            if (to - from > 200)
            {
                immutable low = k.throwAway("t", p, from + 7);
                if (low != from + 7)
                    throw new Exception(format("it begins at %d, asked for %d", low, from + 7));
                cuts++;
            }
            else
                sleep(1.msecs);
        }
    }

    void writer(int w)
    {
        immutable p = w % PARTS;
        auto k = open();
        scope (exit) k.close;
        foreach (turn; 0 .. 60)
        {
            auto mine = values(w, seq[w]);
            long at, at2;
            immutable err = k.produceAs(who[w], "t", p, seq[w], mine, at), err2 = k.produceAs(who[w], "t", p, seq[w], mine, at2);
            seq[w] += EACH;
            if (at < 0)
                throw new Exception(format("writer %d, amid cuts: %s is told to be at %d (error %d)", w, mine[0], at, err));
            auto b = k.fetch("t", p, at, 1 << 12);
            if (err || err2 || at2 != at || !b.values.startsWith(mine))
                throw new Exception(format("writer %d, amid cuts: %s is told to be at %d, again at %d (errors %d %d), and there is %s", w, mine[0], at, at2, err, err2,
                        b.values.length ? b.values[0] : "nothing"));
            // and one of nobody in particular
            immutable at3 = k.produce("t", p, ["z" ~ mine[0]]);
            if (at3 < 0)
                throw new Exception(format("writer %d, amid cuts: z%s is told to be at %d", w, mine[0], at3));
            b = k.fetch("t", p, at3, 1 << 12);
            if (!b.values.length || b.values[0] != "z" ~ mine[0])
                throw new Exception(format("writer %d, amid cuts: z%s is told to be at %d, and there is %s", w, mine[0], at3, b.values.length ? b.values[0] : "nothing"));
        }
    }

    foreach (int p; 0 .. PARTS)
        (int q) { go({ cutter(q); }); }(p);
    immutable all = busy;
    foreach (int w; 0 .. WRITERS)
        (int q) { go({ writer(q); }); }(w);
    while (busy > all)
        sleep(1.msecs);
    over = true;
    while (busy)
        sleep(1.msecs);
    rep.want(format("messages were thrown away (%d times)", cuts), cuts > 100, true);
}
