/// A consumer that reads on goes on where it was, and does not pay for what is before it, also
/// while others produce. Where it was is of no use when the topic is another one of that name.
/// [MODE,...]
module checks.kafka_cursor;

import lib, modes;
import kafka;
import raw : spread;
import std.exception : enforce;
import std.file : readText;
import std.range : enumerate, take;

/// A topic deleted and created again, with as many records, of other sizes.
private void again(ushort ka, Report rep)
{
    enum N = 120, ROUNDS = 40;
    auto k = new Kafka(ka);
    scope (exit) k.close;
    foreach (size; [12, 3000])
        foreach (round; 0 .. ROUNDS)
        {
            immutable name = format("again%d", size);
            rep.want("create", k.create(name), 0);
            string value(int i) { return format("%d/%d/", round, i) ~ "x".replicate(size + (i * 7 + round * 13) % 11); }
            k.produce(name, 0, N.iota.map!(i => value(i)).array);
            // (after a round, the place where the first fetch of the last one ended is asked for first)
            static long[int] ended;
            foreach (from; [ended.get(size, 0), 0])
            {
                auto f = k.fetch(name, [0: from], 100, (size + 60) * N / 3)[0];
                if (f.recs.empty || f.recs.enumerate.any!(r => r.value.offset != from + r.index || r.value.value != value(cast(int)(from + r.index))))
                    return rep.fail(format("%s, round %d: what was read from %d is not what was written: %s", name, round, from,
                            f.recs.length ? f.recs[0].value.take(60).to!string : "nothing"));
                if (from == 0)
                    ended[size] = f.recs[$ - 1].offset + 1;
            }
            rep.want("delete", k.remove(name), 0);
        }
}

/// The server's processor time for reading at the end of a partition of `n` records, one
/// for each that is written, by some readers.
private double tail(ushort ka, int pid, int n)
{
    enum TURNS = 800, READERS = 3;
    auto k = new Kafka(ka);
    scope (exit) k.close;
    immutable name = format("tail%d", n);
    k.create(name);
    auto some = "a small record".repeat(5000).array;
    for (int i; i < n; i += some.length)
        k.produce(name, 0, some[0 .. min($, n - i)]);
    foreach (who; 0 .. READERS) // (each has its place)
        enforce(k.fetch(name, [0: long(n) - 10 - who])[0].recs.length == 10 + who, "not the last ones");
    double spent()
    {
        auto f = readText(format("/proc/%d/stat", pid)).findSplitAfter(") ")[1].split;
        return (f[11].to!long + f[12].to!long) / 100.0;
    }

    immutable before = spent;
    foreach (i; 0 .. TURNS)
    {
        immutable at = k.produce(name, 0, "one more");
        auto f = k.fetch(name, [0: at])[0];
        enforce(f.recs.length == 1 && f.recs[0].value == "one more", "not the one just written");
    }
    return spent - before;
}

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : PLAIN)
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), ka = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/kcur-%s", e.dir, mode), port, spread(mode) ~ ["--kafka-port", ka.to!string]);
        scope (exit) s.stop;
        s.start(true).up;
        again(ka, rep);
        immutable few = tail(ka, s.id, 1000), many = tail(ka, s.id, 600_000);
        note(format("800 records written and read at the end of 1000: %.2f s, of 600,000: %.2f s", few, many));
        if (many > few * 2 + 0.15)
            rep.fail(format("reading at the end of a long partition pays for what is before: %.2f s, and %.2f s for a short one", many, few));
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
