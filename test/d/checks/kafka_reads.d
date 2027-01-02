/// What a consumer reads is what was written, each message under its own number: small and big ones mixed and little room in a
/// fetch, in partitions of every shard, and at the end of a partition that others write to; a message is found by its time
/// however many there are; what was set of a topic is told. [MODE ...]
module checks.kafka_reads;

import lib, kafkav2;
import core.time : MonoTime;
import vibe.core.core : runTask;

int run(Env e)
{
    int bad;
    foreach (i, mode; e.args.length ? e.args : ["1", "4", "T4"])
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

/// The message with this number: its length depends on it.
private string message(int part, long n)
{
    enum LONG = 300_000;
    static string stuff;
    if (!stuff.length)
        foreach (i; 0 .. LONG)
            stuff ~= cast(char)('a' + i * 7 % 26);
    immutable long[7] sizes = [20, 60_000, 90, LONG - 10, 5000, 300, 150_000];
    return format("%d:%d:", part, n) ~ stuff[0 .. cast(size_t) sizes[cast(size_t)(n * n + part) % $]];
}

private void one(Env e, string mode, ushort port, Report rep)
{
    enum PARTS = 8;
    immutable kport = cast(ushort)(port + 10);
    auto s = new Server(e.bin, e.dir ~ format("/krd-%d", port), port, modeOf(mode, 0) ~ ["--kafka-port", kport.to!string]);
    scope (exit) s.stop;
    s.start(true).up;
    auto k = new Kafka(kport);
    scope (exit) k.close;

    // little room
    k.create("mix", PARTS);
    immutable since = MonoTime.currTime;
    foreach (p; 0 .. PARTS)
    {
        enum MANY = 60;
        foreach (n; 0 .. MANY)
            k.produce("mix", p, [message(p, n)]);
        long at;
        while (at < MANY)
        {
            auto b = k.fetch("mix", p, at, 100_000);
            if (!b.values.length)
                break;
            foreach (i, v; b.values)
                if (v != message(p, at + i))
                {
                    rep.fail(format("partition %d: at %d stands %s", p, at + i, v[0 .. min(v.length, 12)]));
                    return;
                }
            at += b.values.length;
        }
        rep.want(format("all of partition %d", p), at, MANY);
    }

    // read while it is written
    k.create("tail", PARTS);
    enum ROUNDS = 400, EACH = 10;
    int writing = PARTS;
    string wrong;
    long read;
    Task[] all;
    foreach (p; 0 .. PARTS)
    {
        all ~= runTask((int p) nothrow {
            scope (exit) writing--;
            try
            {
                auto w = new Kafka(kport);
                scope (exit) w.close;
                foreach (r; 0 .. ROUNDS)
                {
                    string[] vs;
                    foreach (i; 0 .. EACH)
                        vs ~= format("%d:%d:%s", p, r * EACH + i, message(0, 0)[0 .. 10 + (r + i) % 10]);
                    w.produce("tail", p, vs);
                }
            }
            catch (Exception x)
                wrong = x.msg;
        }, p);
        all ~= runTask((int p) nothrow {
            try
            {
                auto c = new Kafka(kport);
                scope (exit) c.close;
                long at;
                while (at < ROUNDS * EACH && !wrong.length)
                {
                    auto b = c.fetch("tail", p, at);
                    foreach (i, v; b.values)
                        if (!v.startsWith(format("%d:%d:", p, at + i)))
                            throw new Exception(format("partition %d: at %d stands %s", p, at + i, v));
                    at += b.values.length;
                }
                read += at;
            }
            catch (Exception x)
                wrong = x.msg;
        }, p);
    }
    foreach (t; all)
        t.join;
    rep.want("read while it was written: nothing wrong", wrong, "");
    rep.want("read while it was written: all", read, PARTS * ROUNDS * EACH);

    // by its time
    k.create("times", PARTS);
    immutable first = k.stamp;
    string[] hundred;
    foreach (i; 0 .. 100)
        hundred ~= "x";
    foreach (p; 0 .. PARTS)
    {
        foreach (i; 0 .. 120)
        {
            k.stamp = first + i * 10;
            k.produce("times", p, hundred);
        }
        long when;
        rep.want(format("by time in %d: one far on", p), k.atTime("times", p, first + 895, when), 9000);
        rep.want("its time", when, first + 900);
        rep.want("one near the start", k.atTime("times", p, first + 20, when), 200);
        rep.want("one that is too late", k.atTime("times", p, first + 1191, when), -1);
        rep.want("the latest of all", k.atTime("times", p, -3, when), 11_900);
        rep.want("its time", when, first + 1190);
    }

    // what was set
    rep.want("set", k.configure("mix", "retention.ms", "60000"), 0);
    rep.want("told", k.configuration("mix", "retention.ms"), "60000");
    rep.want("the other one: the standard", k.configuration("mix", "cleanup.policy"), "delete");
    rep.want("a wrong value", k.configure("mix", "retention.ms", "soon"), 40);
    rep.want("one that there is not", k.configure("mix", "retention", "1"), 40);
    rep.want("nothing changed", k.configuration("mix", "retention.ms"), "60000");
}
