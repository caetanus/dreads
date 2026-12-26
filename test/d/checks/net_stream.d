/// The byte stream survives any mix of sizes and speeds, on any event driver. [SHARDS,...]
///
/// 32 connections, each going back and forth between runs of tiny commands and runs of big ones
/// (the io_uring driver changes how it receives and sends at 16 KB), cut at random places, read
/// slowly now and then; ECHO, SET and GET of random bytes, all checked. Then clients that
/// half-close, which get every answer, or vanish in the middle. (tN = --threads N)
module checks.net_stream;

import lib, raw;
import std.exception : enforce;
import std.random : choice, Random, uniform, uniform01;

private enum LOAD = 2.5; // seconds
private enum CONNS = 32;

private struct Done
{
    long batches, bytes;
}

private void client(ushort port, int w, string blob, ref Done done)
{
    auto rnd = Random(w + 1);
    auto c = new Raw(port);
    for (immutable end = clock + LOAD; clock < end;)
    {
        immutable size = [8, 60, 1500, 5000, 16_000, 17_000, 70_000, 400_000].choice(rnd);
        auto o = appender!string, want = appender!string;
        foreach (k; 0 .. uniform(1, size < 100 ? 200 : size < 20_000 ? 12 : 4, rnd))
        {
            immutable at = uniform(0, blob.length - size, rnd);
            immutable v = blob[at .. at + uniform(0, size, rnd)];
            if (uniform01(rnd) < .5)
                o ~= enc("ECHO", v);
            else
            {
                immutable key = format("w%d:%d", w, k);
                o ~= enc("SET", key, v);
                o ~= enc("GET", key);
                want ~= "+OK\r\n";
            }
            want ~= bulk(v);
        }
        auto b = o[];
        if (uniform01(rnd) < .3)
        {
            immutable cut = uniform(0, b.length, rnd);
            c.send(b[0 .. cut]);
            sleep(uniform(0, 3000, rnd).dur!"usecs");
            b = b[cut .. $];
        }
        c.send(b);
        if (uniform01(rnd) < .05)
            sleep(50.msecs); // (reads slowly)
        c.expect(want[], format("size %d", size));
        done.batches++;
        done.bytes += want[].length;
    }
    // everything sent before a half-close is answered
    immutable v = blob[0 .. 300_000];
    c.send(enc("ECHO", v).repeat(3).join);
    c.half();
    c.expect(bulk(v).repeat(3).join, "after a half-close");
    enforce(c.ended, "not closed after a half-close");
    c.close();
    immutable m = enc("ECHO", blob[0 .. 400_000]).repeat(4).join;
    foreach (_; 0 .. 5) // gone in the middle of a big command, or of a big reply
    {
        c = new Raw(port, 20.msecs);
        c.send(m[0 .. uniform(0, m.length, rnd)]);
        try
            c.take(uniform(1, 9999, rnd));
        catch (Exception) // (there may be no whole command to answer)
        {
        }
        c.reset();
    }
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, format("%s/netstream-%d", e.dir, port), port, spread(mode));
    scope (exit) s.stop();
    s.start(true).up;
    auto rnd = Random(99);
    immutable blob = noise(rnd, 1 << 20);
    Done done;
    void delegate()[] jobs;
    foreach (w; 0 .. CONNS)
        (int w) { jobs ~= () => client(port, w, blob, done); }(w);
    together(rep, jobs);
    note(format("%s: %d batches, %d MB checked", mode, done.batches, done.bytes >> 20));
    rep.want("PING after it", ask(port, q("PING"))[0].s, "PONG");
    if (!s.stop(15, 15.seconds))
        rep.fail("it does not stop");
    rep.want("exit code", s.code, 0);
}

int run(Env e) { return eachMode(e, ["1", "3"], 1, &one); }
