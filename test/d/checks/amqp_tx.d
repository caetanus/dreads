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

/// The same rules for a message as without a transaction. (As RabbitMQ 3.13 and 4 have it.)
private void rules(ushort port, Report rep)
{
    auto see = new Amqp(port);
    scope (exit) see.cut();
    string bodies(string queue) { return see.drain(queue).map!(m => m.body_).join(" "); }

    Decl prio = {args: ["x-max-priority": Val(5)]};
    Decl full = {args: ["x-max-length": Val(3), "x-overflow": Val("reject-publish")]};
    Decl newest = {args: ["x-max-length": Val(3)]};
    see.queue("prio", prio);
    see.queue("full", full);
    see.queue("newest", newest);
    foreach (q; ["other", "copied"])
        see.queue(q);

    auto c = new Amqp(port);
    c.select();
    foreach (i, p; [0, 5, 1, 5, -1])
        c.post("", "prio", "abcde"[i .. i + 1], Props(p));
    foreach (i; 0 .. 6)
        c.post("", "newest", i.to!string);
    Props copies = {headers: ["CC": Val.of("copied", "other"), "BCC": Val.of("copied", "prio")]};
    c.post("", "other", "x", copies);
    c.commit();
    rep.want("by priority", bodies("prio"), "b d c a e x");
    rep.want("the newest", bodies("newest"), "3 4 5");
    rep.want("where it was sent, once", bodies("other"), "x");
    rep.want("a copy, once", bodies("copied"), "x");

    see.post("", "full", "old");
    see.post("", "other", "to be acked");
    see.sync();
    Msg m;
    c.get("other", m);
    c.ack(m.tag);
    foreach (i; 0 .. 4)
    {
        c.post("", "full", i.to!string);
        c.post("", "other", i.to!string);
    }
    rep.want("some refused", code({ c.commit(); }), 406);
    c.cut();
    sleep(50.msecs);
    rep.want("those that found room", bodies("full"), "old 0 1");
    rep.want("the rest of that transaction", bodies("other"), "0 1 2 3");

    // Refused by a full queue is not "nowhere to go".
    see.exchange("else", "fanout");
    see.bind("other", "else");
    Decl ae = {args: ["alternate-exchange": Val("else")]};
    see.exchange("first", "direct", ae);
    see.bind("full", "first", "k");
    c = new Amqp(port);
    c.confirms();
    foreach (i; 0 .. 3)
        rep.want("there is room", c.publish("first", "k", "x"), "ok");
    rep.want("there is none", c.publish("first", "k", "x"), "nack");
    rep.want("nor is it given back", c.wasReturned, false);
    rep.want("nor sent elsewhere", bodies("other"), "");
    c.cut();
}

/// What a queue that refuses when it is full has confirmed stays in it, however its room is counted.
private void bounds(ushort port, Report rep)
{
    auto see = new Amqp(port);
    scope (exit) see.cut();
    Decl d = {args: ["x-max-length-bytes": Val(800_000), "x-overflow": Val("reject-publish")]};
    see.queue("bytes", d);
    auto c = new Amqp(port);
    scope (exit) c.cut();
    c.confirms();
    immutable big = "x".replicate(120_000);
    string said;
    foreach (i; 0 .. 12)
        said ~= c.publish("", "bytes", big)[0];
    rep.want("confirmed or refused", said, "oooooonnnnnn");
    rep.want("there", see.drain("bytes").length, 6);
    foreach (i; 0 .. 6)
        c.publish("", "bytes", big);
    Msg m;
    see.get("bytes", m);
    see.nack(m.tag, true);
    see.sync();
    rep.want("one given back", see.drain("bytes").length, 6);

    // AMQP 1.0
    import amqp10 : Sender;

    d.args = ["x-max-length": Val(2), "x-overflow": Val("reject-publish")];
    see.queue("ten", d);
    auto s = new Sender(port, "/queues/ten");
    string[] states;
    foreach (i; 0 .. 4)
        states ~= s.outcome(i.to!string);
    rep.want("AMQP 1.0", states.map!(x => x[0] == '\x24' ? "accepted" : x[0] == '\x25' ? "rejected" : "else").join(" "),
            "accepted accepted rejected rejected");
    rep.want("why", states[3].canFind("amqp:resource-limit-exceeded") && states[3].canFind("queue 'ten' exceeded maximum length"), true);
    rep.want("those that were accepted", see.drain("ten").map!(m => m.body_).join(" "), "0 1");
    Decl newest = {args: ["x-max-length": Val(2)]};
    see.queue("ten newest", newest);
    s = new Sender(port, "/queues/ten%20newest");
    foreach (i; 0 .. 4)
        rep.want("one that lets the oldest go", s.outcome(i.to!string)[0], '\x24');
    rep.want("the newest", see.drain("ten newest").map!(m => m.body_).join(" "), "2 3");
    see.exchange("tenth", "fanout");
    see.bind("ten", "tenth");
    see.queue("beside");
    see.bind("beside", "tenth");
    s = new Sender(port, "/exchanges/tenth");
    states = null;
    foreach (i; 0 .. 4)
        states ~= s.outcome(i.to!string);
    rep.want("by an exchange", states.map!(x => x[0] == '\x24' ? "accepted" : x[0] == '\x25' ? "rejected" : "else").join(" "),
            "accepted accepted rejected rejected");
    rep.want("why", states[3].canFind("amqp:resource-limit-exceeded") && states[3].canFind("queue 'ten' exceeded maximum length"), true);
    rep.want("in the full one", see.drain("ten").map!(m => m.body_).join(" "), "0 1");
    rep.want("in the other", see.drain("beside").map!(m => m.body_).join(" "), "0 1 2 3");
}

/// at:PORT asks a server that is there already.
int run(Env e)
{
    if (e.args.length && e.args[0].startsWith("at:"))
    {
        auto rep = new Report;
        immutable port = e.args[0][3 .. $].to!ushort;
        rules(port, rep);
        bounds(port, rep);
        return rep.end(e.args[0]);
    }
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
            rules(at, rep);
            bounds(at, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(shards) == 0;
        Client.closeAll();
    }
    return !ok;
}
