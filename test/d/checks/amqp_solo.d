/// Queues that feed one consumer at a time, and consumers that go. [SHARDS,...]
///
/// x-single-active-consumer: the first is fed, whatever thread the others are on, and when it leaves
/// (cancel, channel, connection) the next, in the order they came. An exclusive consumer is alone or
/// refused (403). One with a higher priority goes first, and is forgotten when it goes, in both protocols.
module checks.amqp_solo;

import lib, amqp, amqp10;
import raw : spread;

private enum N = 6;

private int code(scope void delegate() f)
{
    try
        f();
    catch (Closed x)
        return x.code;
    return 0;
}

private void check(ushort port, Report rep)
{
    auto see = new Amqp(port);
    scope (exit) see.cut();
    Table one = ["x-single-active-consumer": Val(true)];
    Decl d = {args: one, durable: true};
    see.queue("one", d);
    see.queue("one", d);
    Decl other = {durable: true, args: ["x-single-active-consumer": Val(false)]};
    rep.want("declared otherwise", code({ auto x = new Amqp(port); scope (exit) x.cut(); x.queue("one", other); }), 406);

    // each on a connection of its own, so on any thread
    Amqp[] cs;
    foreach (i; 0 .. N)
    {
        cs ~= new Amqp(port);
        cs[i].consume("one", 10);
    }
    // more than its window: what is left is not for the others
    foreach (i; 0 .. 13)
        see.post("", "one", "first");
    cs[0].expect(10);
    sleep(50.msecs);
    rep.want("within its window", cs.map!(c => c.got.length).array, [size_t(10), 0, 0, 0, 0, 0]);
    if (cs[0].got.length != 10)
        return;
    foreach (m; cs[0].got)
        cs[0].ack(m.tag);
    cs[0].expect(13);
    foreach (m; cs[0].got[10 .. $])
        cs[0].ack(m.tag);
    cs[0].got = null;

    string[] held; // what the one before had and did not acknowledge
    foreach (at, c; cs)
    {
        auto want = held;
        foreach (i; 0 .. 3)
        {
            want ~= format("%d-%d", at, i);
            see.post("", "one", want[$ - 1]);
        }
        c.expect(want.length);
        sleep(30.msecs);
        rep.want(format("consumer %d, whose turn it is", at), c.got.map!(m => m.body_).array, want);
        rep.want(format("those after %d", at), cs[at + 1 .. $].map!(x => x.got.length).sum, 0);
        held = at % 3 == 0 ? want : null;
        if (at % 3 != 0)
            foreach (m; c.got)
                c.ack(m.tag);
        if (at % 3 == 1)
            c.cancel();
        else if (at % 3 == 2)
            c.bye();
        else
            c.cut();
    }
    foreach (c; cs)
        c.cut();
}

private void alone(ushort port, Report rep)
{
    auto see = new Amqp(port), a = new Amqp(port), b = new Amqp(port);
    scope (exit)
        foreach (c; [see, a, b])
            c.cut();
    see.queue("ex");
    a.consume("ex", 5, true);
    rep.want("a second one beside an exclusive", code({ b.consume("ex", 5); }), 403);
    b.reopen();
    a.cancel();
    if (!eventually(() { if (code({ b.consume("ex", 5); }) == 0) return true; b.reopen(); return false; }, 2.seconds, 20.msecs))
        rep.fail("the exclusive one left and still nobody may consume");
    rep.want("exclusive where there is one", code({ a.consume("ex", 5, true); }), 403);
}

/// A channel that closes while its consumer is fed gives all back, in order.
private void whole(ushort port, Report rep)
{
    enum MANY = 3000;
    auto see = new Amqp(port), c = new Amqp(port);
    scope (exit)
    {
        see.cut();
        c.cut();
    }
    foreach (round; 0 .. 5)
    {
        immutable queue = format("whole%d", round); // (another shard's, or our own)
        see.queue(queue);
        foreach (i; 0 .. MANY)
            see.post("", queue, i.to!string);
        see.sync();
        c.got = null;
        c.consume(queue, 500);
        c.expect(500);
        c.closeChannel();
        c.reopen();
        Decl p = {passive: true};
        eventually(() => see.queue(queue, p) == MANY, 1.seconds);
        rep.want("given back by a channel that closes", see.queue(queue, p), MANY);
        rep.want("in order", see.drain(queue).map!(m => m.body_).equal(iota(MANY).map!(i => i.to!string)), true);
    }
}

/// A consumer that comes before the others and goes must leave them the queue.
private void gone(ushort port, Report rep)
{
    enum queue = "prio";
    auto see = new Amqp(port), low = new Amqp(port);
    scope (exit)
    {
        see.cut();
        low.cut();
    }
    see.queue(queue);
    low.consume(queue, 100);
    foreach (way; ["detach", "end", "cut"])
    {
        auto high = new Receiver(port, queue, 100, 5);
        scope (exit) high.cut();
        high.ready(100); // (without credit it is not the first)
        see.post("", queue, "to the higher");
        try
            high.next();
        catch (Exception x)
            return rep.fail(format("%s: the one with a higher priority has nothing, the lower one %s, in the queue %d (before the %s)",
                    x.msg, low.got.map!(m => m.body_), see.queue(queue, Decl(true)), way));
        high.settle(high.ids.length - 1, high.ids.length - 1, Outcome.accepted);
        rep.want("the lower one meanwhile", low.got.length, 0);
        if (way == "detach")
            high.detach();
        else if (way == "end")
            high.end();
        else
            high.cut();
        see.post("", queue, "to the lower");
        if (!low.expect(1, 2.seconds))
            return rep.fail(format("after the %s of one with a higher priority (AMQP 1.0) nobody is fed", way));
        low.ack(low.got[0].tag);
        low.got = null;
    }
    // one that has no room leaves the rest to the others
    auto high = new Receiver(port, queue, 2, 5);
    scope (exit) high.cut();
    high.ready(2);
    foreach (i; 0 .. 6)
        see.post("", queue, i.to!string);
    high.next();
    high.next();
    low.expect(4, 2.seconds);
    rep.want("to the lower when the higher has no credit", low.got.map!(m => m.body_).array, ["2", "3", "4", "5"]);
    low.got = null;
    // from when the server says that it knows of new credit it is the first again
    foreach (i; 0 .. 5)
    {
        sleep(3.msecs); // (it is known to have none)
        high.ready(1);
        see.post("", queue, "again");
        high.next();
        rep.want("the lower one after new credit", low.got.length, 0);
    }
}

/// The same between two of AMQP 1.0, and as soon as the lower one is there: it may be asking right now.
private void soon(ushort port, Report rep)
{
    auto see = new Amqp(port);
    scope (exit) see.cut();
    foreach (round; 0 .. 20)
    {
        immutable queue = format("soon%d", round); // (another shard's, or our own)
        see.queue(queue);
        auto low = new Receiver(port, queue, 100);
        scope (exit) low.cut();
        low.ready(100);
        sleep(round.msecs / 2);
        auto high = new Receiver(port, queue, 1, 5);
        scope (exit) high.cut();
        high.ready(1);
        see.post("", queue, "to the higher");
        try
            high.next();
        catch (Exception x)
            return rep.fail(format("AMQP 1.0, round %d: %s: the one with a higher priority has nothing", round, x.msg));
    }
}

int run(Env e)
{
    bool ok = true;
    foreach (i, shards; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/amqp_solo%s", e.dir, shards), port, spread(shards) ~ ["--amqp-port", at.to!string, "--appendonly", "yes"]);
        scope (exit) s.stop();
        s.start(true).up;
        static foreach (f; [&check, &alone, &whole, &gone, &soon])
            try
                f(at, rep);
            catch (Exception x)
                rep.fail(x.msg);
        s.stop();
        s.start(false).up;
        auto c = new Amqp(at);
        Decl there = {passive: true}, other = {args: ["x-single-active-consumer": Val(false)]};
        rep.want("the queue after a restart", code({ c.queue("one", there); }), 0);
        rep.want("declared otherwise after a restart", code({ c.queue("one", other); }), 406);
        c.cut();
        ok &= rep.end(shards) == 0;
        Client.closeAll();
    }
    return !ok;
}
