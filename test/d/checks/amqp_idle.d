/// Consumers of empty queues cost next to nothing, and have a message at once, whatever kind they are:
/// of a plain queue, of one with priorities, over AMQP 1.0. [SHARDS,...]
module checks.amqp_idle;

import lib, amqp, amqp10;
import raw : spread;
import std.file : readText;
import std.string : strip;

private enum N = 200; // consumers of a kind

/// What the server's threads have used, in seconds.
private double used(Server s)
{
    auto f = readText(format("/proc/%d/stat", s.id)).findSplitAfter(") ")[1].split;
    return (f[11].to!double + f[12].to!double) / 100;
}

/// How many times they went to sleep: what they do, whatever else the computer has to do.
private long slept(Server s)
{
    import std.file : dirEntries, SpanMode;

    long n;
    foreach (t; dirEntries(format("/proc/%d/task", s.id), SpanMode.shallow))
        foreach (l; readText(t.name ~ "/status").splitter('\n'))
            if (l.startsWith("voluntary_ctxt_switches:"))
                n += l.findSplitAfter(":")[1].strip.to!long;
    return n;
}

private void check(Server s, ushort port, Report rep)
{
    auto see = new Amqp(port);
    see.queue("plain");
    Decl d = {args: ["x-max-priority": Val(5)]};
    see.queue("prio", d);
    see.queue("ten");
    // what is there comes as soon as one consumes
    double[] first;
    see.confirms();
    foreach (_; 0 .. 9)
    {
        see.publish("", "plain", "x");
        auto c = new Amqp(port);
        immutable t = clock;
        c.consume("plain", 10);
        c.expect(1);
        first ~= clock - t;
        c.cut();
        eventually(() => see.queue("plain") == 1, 3.seconds, 2.msecs); // (it comes back)
        see.purge("plain");
    }
    if (first.sort[$ / 2] > .02)
        rep.fail(format("a new consumer has its first message after %.0f ms", first[$ / 2] * 1e3));
    Amqp[] cs;
    Receiver[] rs;
    void costs(string kind)
    {
        sleep(500.msecs);
        immutable was = s.used, slept = s.slept;
        sleep(2.seconds);
        immutable share = (s.used - was) / 2;
        note(format("%d consumers of an empty queue (%s): %.1f%% of a core, awake %d times a second", N, kind, share * 100, (s.slept - slept) / 2));
        // (8 to 15% as it is, more or less with what else the computer does; 150% when each looks again and again)
        if (share > .3)
            rep.fail(format("%d consumers of an empty queue (%s) keep %.0f%% of a core busy", N, kind, share * 100));
    }

    costs("no");
    foreach (queue; ["plain", "prio"])
    {
        foreach (_; 0 .. N)
        {
            cs ~= new Amqp(port);
            cs[$ - 1].consume(queue, 10);
        }
        costs(queue);
        // each level, and right after one another
        double worst = 0;
        auto mine = cs[$ - N .. $];
        size_t all() { return mine.map!(c => c.got.length).sum; }
        foreach (i; 0 .. 60)
        {
            immutable t = clock, before = all;
            see.post("", queue, "x", Props(i % 7)); // (6 is more than it has)
            if (!eventually(() => all == before + 1, 3.seconds, 1.msecs))
                return rep.fail(format("message %d to %s does not come", i, queue));
            worst = max(worst, clock - t);
            sleep((i % 3 * 5).msecs);
        }
        if (worst > .05)
            rep.fail(format("%s: a message took %.0f ms", queue, worst * 1e3));
        foreach (c; mine)
            c.cut();
    }

    foreach (_; 0 .. N)
        rs ~= new Receiver(port, "ten", 0);
    costs("AMQP 1.0, without credit");
    see.post("", "ten", "x");
    double[] waits;
    foreach (i, r; rs[0 .. 20]) // (has it at once when it gives credit)
    {
        immutable t = clock;
        r.credit(1);
        r.next();
        waits ~= clock - t;
        r.settle(0, 0, Outcome.released);
        if (i % 2)
            r.cut();
        else
            r.detach();
    }
    if (waits.sort[$ / 2] > .02)
        rep.fail(format("AMQP 1.0: a message comes %.0f ms after the credit for it", waits[$ / 2] * 1e3));
    foreach (r; rs)
        r.cut();
    rs = null;
    see.purge("ten");
    foreach (_; 0 .. N)
        rs ~= new Receiver(port, "ten", 100);
    costs("AMQP 1.0");
    foreach (r; rs[1 .. $])
        r.cut();
    sleep(200.msecs);
    foreach (i; 0 .. 40) // (one, and the rest are gone)
    {
        immutable t = clock;
        see.post("", "ten", "x");
        rs[0].next();
        rs[0].settle(i, i, Outcome.accepted);
        if (i > 0 && clock - t > .05)
            rep.fail(format("AMQP 1.0: message %d took %.0f ms", i, (clock - t) * 1e3));
        sleep((i % 3 * 5).msecs);
    }
    immutable t = clock;
    rs[0].detach();
    if (clock - t > .05)
        rep.fail(format("AMQP 1.0: a link that waits took %.0f ms to end", (clock - t) * 1e3));
    rs[0].cut();
    see.cut();
}

int run(Env e)
{
    bool ok = true;
    foreach (i, shards; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/amqp_idle%s", e.dir, shards), port, spread(shards) ~ ["--amqp-port", at.to!string]);
        scope (exit) s.stop();
        s.start(true).up;
        try
            check(s, at, rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(shards) == 0;
        Client.closeAll();
    }
    return !ok;
}
