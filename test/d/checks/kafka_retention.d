/// Messages of Kafka that are older than retention.ms, or more than retention.bytes, go; from the first one on, and only these.
/// [MODE ...] or at:PORT (what another server does, e.g. Kafka itself, where each batch is to be a segment of its own)
module checks.kafka_retention;

import lib, kafkav2, modes : options;
import core.sys.posix.signal : SIGKILL;
import core.time : Duration;
import std.stdio : writeln;
import std.string : leftJustify, strip;
import vibe.core.core : runTask, sleep;

int run(Env e)
{
    if (e.args.length && e.args[0].startsWith("at:"))
    {
        foreach (x; ask(e.args[0][3 .. $].to!ushort, 40.seconds)) // (Kafka looks for the first time after 30 s)
            writeln(x);
        return 0;
    }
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

enum HOUR = 3_600_000L;

/// What apache/kafka 3.7.0 answers.
immutable string[] KAFKA = [
    "all-old: 3-3",
    "old-and-new: 2-4",
    "new-before-old: 0-4",
    "old-new-old: 1-4",
    "of-the-future: 0-3",
    "for-ever: 0-3",
    "compact: 0-3",
    "compact-delete: 2-3",
    "bytes: 6-10",
    "bytes-0: 3-3",
    "bytes-enough: 0-3",
    "open: 4-5",
    "open, and it ended: 4-6",
];

private long ms()
{
    import std.datetime.systime : Clock;

    immutable t = Clock.currTime;
    return t.toUnixTime * 1000 + t.fracSecs.total!"msecs";
}

/// Each: a topic, and where it begins and ends once there was time to throw away.
private string[] ask(ushort kport, Duration wait)
{
    auto k = new Kafka(kport, 10.seconds);
    scope (exit) k.close;
    string[] names;
    void topic(string name, string[string] conf, void delegate(string) fill)
    {
        k.create(name, 1);
        foreach (i; 0 .. 200) // (Kafka is ready for it a little later)
            try
            {
                k.offset(name, 0, -1);
                break;
            }
            catch (Exception)
                sleep(50.msecs);
        k.configure(name, "segment.bytes", name == "bytes" ? "1100" : "100"); // (a batch each)
        fill(name);
        foreach (key, v; conf)
            if (immutable err = k.configure(name, key, v))
                throw new Exception(format("%s: %s=%s: error %d", name, key, v, err));
        names ~= name;
    }

    /// A batch each, this much younger than now.
    void put(string name, long[] ages, size_t size = 10)
    {
        foreach (a; ages)
        {
            k.stamp = ms - a;
            k.produce(name, 0, ["x".replicate(size)]);
        }
        k.stamp = ms;
    }

    enum old = 2 * HOUR, now = 0L;
    auto hour = ["retention.ms": "3600000"];
    topic("all-old", hour.dup, (n) { put(n, [old, old, old]); });
    topic("old-and-new", hour.dup, (n) { put(n, [old, old, now, now]); });
    topic("new-before-old", hour.dup, (n) { put(n, [now, old, old, now]); });
    topic("old-new-old", hour.dup, (n) { put(n, [old, now, old, now]); });
    topic("of-the-future", hour.dup, (n) { put(n, [-old, old, now]); });
    topic("for-ever", ["retention.ms": "-1"], (n) { put(n, [old, old, now]); });
    topic("compact", ["retention.ms": "3600000", "cleanup.policy": "compact"], (n) { put(n, [old, old, now]); });
    topic("compact-delete", ["retention.ms": "3600000", "cleanup.policy": "compact,delete"], (n) { put(n, [old, old, now]); });
    topic("bytes", ["retention.bytes": "3500"], (n) { put(n, [now, now, now, now, now, now, now, now, now, now], 1000); });
    topic("bytes-0", ["retention.bytes": "0"], (n) { put(n, [now, now, now]); });
    topic("bytes-enough", ["retention.bytes": "100000"], (n) { put(n, [old, now, now]); });
    Producer p;
    topic("open", hour.dup, (n) {
        put(n, [old, old]);
        long err;
        foreach (i; 0 .. 150) // (Kafka's coordinator is not there at once: who asks where it is has it made)
        {
            k.coordinator("t-open", true);
            err = k.init("t-open", p);
            if (!err)
                err = k.join(p, n, [0]);
            if (!err)
                break;
            sleep(100.msecs);
        }
        if (err)
            throw new Exception(format("no transaction begins: error %d", err));
        k.stamp = ms - old;
        long at;
        err = k.produceAs(p, n, 0, 0, ["t"], at);
        if (err)
            throw new Exception(format("in a transaction: error %d", err));
        k.produce(n, 0, ["after"]);
        k.stamp = ms;
        put(n, [now]);
    });
    sleep(wait);
    string[] r;
    void look(string n, string also = "")
    {
        r ~= format("%s%s: %d-%d", n, also, k.offset(n, 0, -2), k.offset(n, 0, -1));
    }

    foreach (n; names)
        look(n);
    if (immutable err = k.finish(p, true))
        throw new Exception(format("the transaction does not end: error %d", err));
    sleep(1500.msecs);
    look("open", ", and it ended");
    return r;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    immutable kport = cast(ushort)(port + 10);
    auto s = new Server(e.bin, e.dir ~ format("/kret-%d", port), port, options(mode, port) ~ ["--kafka-port", kport.to!string, "--appendonly", "yes",
            "--kafka-retention-check-interval-ms", "200"]);
    scope (exit) s.stop;
    s.start(true).up;
    foreach (i; 0 .. 400) // (a raft node is no leader yet when it answers)
        try
        {
            auto k = new Kafka(kport, 5.seconds);
            scope (exit) k.close;
            k.create("first", 1);
            k.offset("first", 0, -1);
            break;
        }
        catch (Exception x)
        {
            if (i == 399)
                throw x;
            sleep(20.msecs);
        }
    rep.want("where each begins and ends", ask(kport, 2.seconds).join("\n"), KAFKA.join("\n"));
    living(s, kport, rep);
    again(kport, rep);
}

/// While they are written and read, and over a SIGKILL, every message keeps its number.
private void living(Server s, ushort kport, Report rep)
{
    enum KEEP = 50_000, SIZE = 1000;
    Kafka open()
    {
        foreach (i; 0 .. 400)
            try
            {
                auto k = new Kafka(kport, 5.seconds);
                k.create("live", 2); // 0 and 1: no more than so many bytes; "aged": no older than so many ms
                k.create("aged", 2);
                k.offset("live", 0, -1);
                return k;
            }
            catch (Exception)
                sleep(20.msecs);
        throw new Exception("Kafka does not answer");
    }

    auto k = open();
    k.configure("live", "retention.bytes", KEEP.to!string);
    k.configure("aged", "retention.ms", "400");
    k.close;
    string text(long n) { return format("%d", n).leftJustify(SIZE).to!string; }

    long reads, gone;
    foreach (round; 0 .. 3)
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

        void writer(string topic, int p)
        {
            auto c = new Kafka(kport, 5.seconds);
            scope (exit) c.close;
            long next = c.offset(topic, p, -1);
            while (!over)
            {
                c.stamp = ms;
                immutable n = next;
                immutable at = c.produce(topic, p, iota(20).map!(i => text(n + i)).array);
                if (at != next)
                    throw new Exception(format("%s %d: written at %d, and it ended at %d", topic, p, at, next));
                next += 20;
                immutable from = c.offset(topic, p, -2);
                if (topic == "aged" && ms - c.stamp < 300 && from > at)
                    throw new Exception(format("the message %d is gone at once (it begins at %d)", at, from));
                if (topic == "live" && next - from < 20)
                    throw new Exception(format("of %d only %d are left", next, next - from));
                sleep(2.msecs);
            }
        }

        void reader(string topic, int p)
        {
            auto c = new Kafka(kport, 5.seconds);
            scope (exit) c.close;
            long at = c.offset(topic, p, -2);
            while (!over)
            {
                Batch b;
                try
                    b = c.fetch(topic, p, at, 50_000, 50);
                catch (Exception x)
                {
                    if (!x.msg.endsWith("error 1")) // (thrown away before it was read)
                        throw x;
                    gone++;
                    at = c.offset(topic, p, -2);
                }
                foreach (i, v; b.values)
                    if (v != text(at + i))
                        throw new Exception(format("round %d, %s %d: the number %d is %s", round, topic, p, at + i, v.strip));
                reads += b.values.length;
                at += b.values.length;
                if (p == 1)
                    sleep(30.msecs); // (a slow one)
            }
        }

        foreach (topic; ["live", "aged"])
            foreach (int p; 0 .. 2)
            {
                // (each its own copies: what runs later must not see the next ones)
                (string t, int q) { go({ writer(t, q); }); go({ reader(t, q); }); }(topic, p);
            }
        sleep(900.msecs);
        over = true;
        s.stop(SIGKILL);
        while (busy)
            sleep(5.msecs);
        s.start(false).up;
        k = open();
        foreach (topic; ["live", "aged"])
            foreach (int p; 0 .. 2)
            {
                long from;
                Batch b;
                foreach (_; 0 .. 20) // (it may be thrown away in between)
                    try
                    {
                        from = k.offset(topic, p, -2);
                        b = k.fetch(topic, p, from, 1 << 20);
                        break;
                    }
                    catch (Exception)
                    {
                    }
                foreach (i, v; b.values)
                    if (v != text(from + i))
                        return rep.fail(format("round %d, %s %d, after the stop: the number %d is %s", round, topic, p, from + i, v.strip));
            }
        k.close;
    }
    sleep(1.seconds);
    k = open();
    scope (exit) k.close;
    foreach (int p; 0 .. 2)
    {
        immutable left = k.offset("live", p, -1) - k.offset("live", p, -2);
        rep.want(format("live %d: about %d bytes are left (%d messages)", p, KEEP, left), left * (SIZE + 100) >= KEEP && left <= KEEP / SIZE, true);
        rep.want(format("aged %d: nothing is left", p), k.offset("aged", p, -2), k.offset("aged", p, -1));
    }
    rep.want(format("messages were read (%d)", reads), reads > 1000, true);
}

/// A topic that is deleted and made again amid it: nothing of the new one goes for what the old one had.
private void again(ushort kport, Report rep)
{
    auto k = new Kafka(kport, 5.seconds);
    scope (exit) k.close;
    foreach (i; 0 .. 12)
    {
        k.create("again", 1);
        k.stamp = ms - 2 * HOUR;
        k.produce("again", 0, "old".repeat(300).array);
        k.configure("again", "retention.ms", "3600000");
        sleep((i * 17 % 200).msecs);
        k.drop("again");
        k.create("again", 1);
        k.stamp = ms;
        k.produce("again", 0, "new".repeat(400).array);
        k.configure("again", "retention.ms", "3600000");
        sleep(250.msecs);
        if (immutable from = k.offset("again", 0, -2))
            return rep.fail(format("the new topic begins at %d", from));
        k.drop("again");
    }
}
