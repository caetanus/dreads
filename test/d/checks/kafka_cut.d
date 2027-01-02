/// Messages of a partition thrown away (DeleteRecords) while others write and read it: every message keeps its number, also
/// over a SIGKILL amid it. (Up to v0.13.17 the messages went in one step and where the partition begins changed in another,
/// in another shard: a stop in between gave all messages other numbers, for ever.) [MODE ...]
module checks.kafka_cut;

import lib, kafkav2, modes : options;
import core.sys.posix.signal : SIGKILL;
import core.time : MonoTime;
import vibe.core.core : runTask, sleep;

int run(Env e)
{
    int bad;
    foreach (i, mode; e.args.length ? e.args : ["1", "4", "T4", "raft", "raft4"])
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

enum PARTS = 4, ROUNDS = 4;

private void one(Env e, string mode, ushort port, Report rep)
{
    immutable kport = cast(ushort)(port + 10);
    auto s = new Server(e.bin, e.dir ~ format("/kcut-%d", port), port, options(mode, port) ~ ["--kafka-port", kport.to!string, "--appendonly", "yes"]);
    scope (exit) s.stop;
    s.start(true).up;
    void serving() // (a raft node is no leader yet when it answers)
    {
        foreach (i; 0 .. 400)
            try
            {
                auto k = new Kafka(kport, 5.seconds);
                scope (exit) k.close;
                k.create("c", PARTS);
                k.offset("c", 0, -1);
                return;
            }
            catch (Exception x)
            {
                if (i == 399)
                    throw x;
                sleep(20.msecs);
            }
    }

    serving();

    long[PARTS] next; // (as far as its writer knows)
    long cuts, reads;
    foreach (round; 0 .. ROUNDS)
    {
        bool over;
        int busy;
        void go(void delegate() what)
        {
            busy++;
            runTask((void delegate() w) nothrow {
                try
                    w();
                catch (Exception x)
                    if (!over)
                        try
                            rep.fail(x.msg);
                        catch (Exception)
                        {
                        }
                busy--;
            }, what);
        }

        void writer(int p)
        {
            auto c = new Kafka(kport, 5.seconds);
            scope (exit) c.close;
            while (!over)
            {
                string[] some;
                foreach (i; 0 .. 20)
                    some ~= format("%d", next[p] + i);
                next[p] += some.length; // (what is not acknowledged may be there or not: see below)
                c.produce("c", p, some);
            }
        }

        void reader(int p)
        {
            auto c = new Kafka(kport, 5.seconds);
            scope (exit) c.close;
            long at = c.offset("c", p, -2);
            while (!over)
            {
                Batch b;
                try
                    b = c.fetch("c", p, at, 1000, 50);
                catch (Exception x)
                {
                    if (!x.msg.endsWith("error 1")) // (thrown away before it was read)
                        throw x;
                    immutable was = at;
                    at = c.offset("c", p, -2);
                    if (at <= was)
                        throw new Exception(format("the number %d is told not to be there, and it begins at %d", was, at));
                }
                foreach (i, v; b.values)
                    if (v != (at + i).to!string)
                        throw new Exception(format("round %d, partition %d: the number %d is %s", round, p, at + i, v));
                reads += b.values.length;
                at += b.values.length;
            }
        }

        void cutter(int p, int step)
        {
            auto c = new Kafka(kport, 5.seconds);
            scope (exit) c.close;
            while (!over)
            {
                immutable from = c.offset("c", p, -2), to = c.offset("c", p, -1);
                if (to - from > step)
                {
                    immutable low = c.throwAway("c", p, from + step);
                    if (low < from + step)
                        throw new Exception(format("it begins at %d, asked for %d", low, from + step));
                    cuts++;
                }
                else
                    sleep(1.msecs);
            }
        }

        foreach (int p; 0 .. PARTS)
        {
            go({ writer(p); });
            go({ reader(p); });
            go({ cutter(p, 7); });
            go({ cutter(p, 15); });
        }
        sleep(700.msecs);
        over = true;
        s.stop(SIGKILL);
        while (busy)
            sleep(5.msecs);
        s.start(false).up;
        serving();
        auto c = new Kafka(kport, 5.seconds);
        scope (exit) c.close;
        foreach (int p; 0 .. PARTS)
        {
            immutable from = c.offset("c", p, -2);
            next[p] = c.offset("c", p, -1);
            auto b = c.fetch("c", p, from, 1 << 20);
            foreach (i, v; b.values)
                if (v != (from + i).to!string)
                {
                    rep.fail(format("round %d, partition %d, after the stop: the number %d is %s", round, p, from + i, v));
                    return;
                }
        }
    }
    if (mode.startsWith("raft"))
    {
        // much to apply after a stop: who asks the first moment the node leads is told what there is, not what was applied so far
        {
            auto db = new Client(port, 20.seconds);
            foreach (_; 0 .. 20)
                foreach (x; db.many(iota(5000).map!(i => ["SET", format("k%d", i), "v"]).array))
                    if (x.err)
                        return rep.fail(x.toString);
        }
        auto k = new Kafka(kport, 5.seconds);
        k.produce("c", 1, [next[1].to!string]);
        immutable was = [k.offset("c", 1, -2), k.offset("c", 1, -1)];
        k.close;
        s.stop(SIGKILL);
        s.start(false);
        long[] now;
        foreach (i; 0 .. 10_000)
        {
            try
            {
                auto x = new Kafka(kport, 5.seconds);
                scope (exit) x.close;
                now = [x.offset("c", 1, -2), x.offset("c", 1, -1)];
                break;
            }
            catch (Exception)
                sleep(1.msecs);
        }
        rep.want("where it begins and ends, asked at once after a stop", now, was);
    }
    auto c = new Kafka(kport, 5.seconds);
    scope (exit) c.close;
    rep.want(format("messages were thrown away (%d times) and read (%d)", cuts, reads), cuts > 100 && reads > 1000, true);
    immutable from = c.offset("c", 0, -2), to = c.offset("c", 0, -1);
    rep.want("before where it begins: nothing to do", c.throwAway("c", 0, from - 1), from);
    rep.want("more than there is", c.throwAway("c", 0, to + 1), -1);
    rep.want("all there is", c.throwAway("c", 0, -1), to);
    rep.want("it begins where it ends", c.offset("c", 0, -2), to);
    rep.want("and the next one goes on from there", c.produce("c", 0, ["x"]), to);
}
