/// AMQP transactions: a commit does all that was asked in it, and only that. [SHARDS,...]
///
/// More messages and acks than any bound on their number; an "all until now" that does not take in
/// what came after it; rollback; one that is too large is refused as a whole. And a channel closed
/// for an error gives back what it held.
module checks.amqp_tx;

import lib, amqp;
import raw : spread;

private enum MANY = 120_000;

private uint waiting(Amqp c, string queue)
{
    Decl d = {passive: true};
    return c.queue(queue, d);
}

/// How many wait there in the end (what a consumer held is on its way back when it leaves).
private uint finally_(Amqp c, string queue, uint want)
{
    eventually(() => waiting(c, queue) == want, 3.seconds, 20.msecs);
    return waiting(c, queue);
}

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
    foreach (q; ["many", "later", "back", "large", "held"])
        see.queue(q);

    auto c = new Amqp(port);
    c.select();
    foreach (i; 0 .. MANY)
        c.post("", "many", i.to!string);
    c.sync();
    rep.want("before the commit", waiting(see, "many"), 0);
    c.commit();
    rep.want("published in one transaction", waiting(see, "many"), MANY);

    c.consume("many", 65_535);
    c.consume("many", 65_535);
    if (!c.expect(MANY, 30.seconds))
        rep.fail(format("%d of %d delivered", c.got.length, MANY));
    immutable t = clock;
    foreach (m; c.got)
        c.ack(m.tag);
    c.commit();
    immutable took = clock - t;
    c.cut();
    rep.want("left after they were acked in one transaction", finally_(see, "many", 0), 0);
    if (took > 5)
        rep.fail(format("%d acks took %.1f s", MANY, took));

    // "all until now", then more come, then the commit
    c = new Amqp(port);
    c.consume("later", 100);
    foreach (i; 0 .. 10)
        see.post("", "later", i.to!string);
    c.expect(10);
    c.select();
    c.ack(0, true);
    c.sync();
    foreach (i; 10 .. 15)
        see.post("", "later", i.to!string);
    c.expect(15);
    c.commit();
    c.cut();
    rep.want("came after the ack", finally_(see, "later", 5), 5);
    rep.want("which", see.drain("later").map!(m => m.body_).join(" "), "10 11 12 13 14");

    // rollback, and what is settled twice
    foreach (i; 0 .. 4)
        see.post("", "back", i.to!string);
    see.sync();
    c = new Amqp(port);
    c.select();
    Msg[4] m;
    foreach (ref x; m)
        c.get("back", x);
    c.ack(m[1].tag, true);
    c.nack(m[2].tag, false);
    c.post("", "back", "never");
    c.rollback();
    c.commit();
    c.ack(m[0].tag); // (known again)
    c.nack(m[3].tag, true);
    c.commit();
    rep.want("given back in a transaction", waiting(see, "back"), 1);
    c.ack(m[1].tag);
    rep.want("acked twice in one", code({ c.ack(m[1].tag); c.sync(); }), 406);
    rep.want("given back when the channel is closed", finally_(see, "back", 3), 3);
    c.cut();
    rep.want("after a rollback", see.drain("back").map!(m => m.body_).join(" "), "1 2 3");

    // the same without a transaction
    foreach (i; 0 .. 3)
        see.post("", "held", i.to!string);
    see.sync();
    c = new Amqp(port);
    foreach (ref x; m[0 .. 3])
        c.get("held", x);
    rep.want("an unknown tag", code({ c.ack(999); c.sync(); }), 406);
    rep.want("given back when a channel is closed for an error", finally_(see, "held", 3), 3);
    c.reopen();
    rep.want("on a new channel of the connection", c.drain("held").length, 3);
    c.cut();

    // more than it may hold
    c = new Amqp(port);
    c.select();
    immutable big = "x".replicate(100_000);
    rep.want("too large", code({
            foreach (i; 0 .. 2800)
                c.post("", "large", big);
            c.commit();
        }), 406);
    rep.want("of one too large", waiting(see, "large"), 0);
    c.cut();
}

int run(Env e)
{
    bool ok = true;
    foreach (i, shards; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/amqp_tx%s", e.dir, shards), port, spread(shards) ~ ["--amqp-port", at.to!string]);
        scope (exit) s.stop();
        try
        {
            s.start(true).up;
            check(at, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(shards) == 0;
        Client.closeAll();
    }
    return !ok;
}
