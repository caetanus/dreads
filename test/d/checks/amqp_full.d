/// AMQP queues with a bound: what is given to them by other queues, and what counts. [SHARDS,... | at:PORT [old]]
///
/// at:PORT puts the same questions to a server that is there (a RabbitMQ; old: 3.13, without AMQP 1.0).
module checks.amqp_full;

import lib, amqp;
import raw : spread;

private string bodies(Amqp c, string queue) { return c.drain(queue).map!(m => m.body_).join(" "); }

/// `n` messages, named by their number, are in `queue`; then all are rejected.
private void die(Amqp c, string queue, int n)
{
    foreach (i; 0 .. n)
        c.publish("", queue, i.to!string);
    Msg m;
    foreach (i; 0 .. n)
    {
        while (!c.get(queue, m))
            sleep(2.msecs);
        c.nack(m.tag, false);
        c.sync();
    }
}

/// In the end `queue` has these.
private void ends(Report rep, Amqp c, string what, string queue, string want)
{
    Decl d = {passive: true};
    immutable n = want.length ? want.split(" ").length : 0;
    eventually(() => c.queue(queue, d) == n, 2.seconds);
    sleep(100.msecs); // (and no more come)
    rep.want(what, bodies(c, queue), want);
}

private void ask(ushort port, Report rep, bool ten = true)
{
    auto c = new Amqp(port);
    scope (exit) c.cut();
    c.confirms();
    Decl to(string key, Table more = null)
    {
        Decl d = {args: ["x-dead-letter-exchange": Val(""), "x-dead-letter-routing-key": Val(key)]};
        foreach (k, v; more)
            d.args[k] = v;
        return d;
    }

    // dead letters into a full queue
    Decl d = {args: ["x-max-length": Val(2)]};
    c.queue("full oldest", d);
    c.queue("from 1", to("full oldest"));
    die(c, "from 1", 5);
    ends(rep, c, "rejected ones, the oldest go", "full oldest", "3 4");

    d.args["x-overflow"] = Val("reject-publish");
    c.queue("full refuses", d);
    c.queue("from 2", to("full refuses"));
    die(c, "from 2", 5);
    ends(rep, c, "rejected ones, refused", "full refuses", "0 1");

    c.queue("from 3", to("full oldest", ["x-message-ttl": Val(50)]));
    foreach (i; 0 .. 5)
        c.publish("", "from 3", i.to!string);
    ends(rep, c, "those whose time ran out", "full oldest", "3 4");

    c.queue("from 4", to("full oldest", ["x-max-length": Val(1)]));
    foreach (i; 0 .. 6)
        c.publish("", "from 4", i.to!string);
    ends(rep, c, "those that had no room", "full oldest", "3 4");

    // what goes from there goes on
    c.queue("last");
    c.queue("middle", to("last", ["x-max-length": Val(2)]));
    c.queue("from 5", to("middle"));
    die(c, "from 5", 5);
    ends(rep, c, "the last two", "middle", "3 4");
    ends(rep, c, "the others", "last", "0 1 2");

    // by way of an exchange
    c.exchange("dead", "fanout");
    c.queue("all");
    c.bind("all", "dead");
    c.bind("full oldest", "dead");
    c.bind("full refuses", "dead");
    d.args = ["x-dead-letter-exchange": Val("dead")];
    c.queue("from 6", d);
    die(c, "from 6", 5);
    ends(rep, c, "to the one without a bound", "all", "0 1 2 3 4");
    ends(rep, c, "to the one that lets go", "full oldest", "3 4");
    ends(rep, c, "to the one that refuses", "full refuses", "0 1");

    // refused, and dead at once
    Msg m;
    d.args = to("last", ["x-max-length": Val(2), "x-overflow": Val("reject-publish-dlx")]).args;
    c.queue("full kills", d);
    string said;
    foreach (i; 0 .. 5)
        said ~= c.publish("", "full kills", i.to!string)[0];
    rep.want("the publisher hears", said, "oonnn");
    ends(rep, c, "what it took", "full kills", "0 1");
    ends(rep, c, "what it did not take", "last", "2 3 4");
    foreach (i; 0 .. 3)
        c.publish("", "full kills", i.to!string);
    eventually(() => c.get("last", m), 2.seconds);
    foreach (w; ["maxlen", "full kills", "x-death"])
        rep.want("why: " ~ w, m.about.canFind(w), true);
    c.nack(m.tag, false);
    c.queue("from 7", to("full kills"));
    die(c, "from 7", 3);
    ends(rep, c, "dead ones that find it full", "last", "0 1 2");
    ends(rep, c, "it still has", "full kills", "0 1");
    auto tx = new Amqp(port);
    scope (exit) tx.cut();
    tx.select();
    foreach (i; 0 .. 4)
        tx.post("", "full kills", i.to!string);
    string end = "committed";
    try
        tx.commit();
    catch (Exception x)
        end = x.msg;
    rep.want("a transaction", end.canFind("406"), true);
    ends(rep, c, "of a transaction, taken", "full kills", "0 1");
    ends(rep, c, "of a transaction, dead", "last", "2 3");
    d.args.remove("x-dead-letter-exchange");
    d.args.remove("x-dead-letter-routing-key");
    c.queue("full kills, to nowhere", d);
    said = null;
    foreach (i; 0 .. 4)
        said ~= c.publish("", "full kills, to nowhere", i.to!string)[0];
    rep.want("with nowhere to go", said, "oonn");
    ends(rep, c, "with nowhere to go, taken", "full kills, to nowhere", "0 1");
    d.args["x-overflow"] = Val("reject-publish");
    end = "same";
    try
        c.queue("full kills, to nowhere", d);
    catch (Exception x)
        end = x.msg;
    rep.want("declared as another", end.canFind("406"), true);
    c.reopen();
    d.args = ["x-queue-type": Val("quorum"), "x-overflow": Val("reject-publish-dlx")];
    end = "taken";
    try
        c.queue("full quorum", d);
    catch (Exception x)
        end = x.msg;
    rep.want("a quorum queue", end, "taken");
    c.confirms();
    import amqp10 : Sender;

    if (ten)
    {
        auto s = new Sender(port, "/queues/full%20kills");
        foreach (i; 0 .. 4)
            rep.want("AMQP 1.0", s.outcome(i.to!string)[0], i < 2 ? '\x24' : '\x25');
        ends(rep, c, "by AMQP 1.0, dead", "last", "2 3");
    }

    // two that send to each other, both full
    c.queue("here", to("there", ["x-max-length": Val(1)]));
    c.queue("there", to("here", ["x-max-length": Val(1)]));
    foreach (i; 0 .. 40)
        c.publish("", i & 1 ? "here" : "there", i.to!string);
    foreach (i; 0 .. 40)
        if (c.get(i & 1 ? "here" : "there", m))
        {
            c.nack(m.tag, false);
            c.sync();
        }
    foreach (q; ["here", "there"])
        rep.want("one at most", c.drain(q).length <= 1, true);

    // in bytes: the bodies alone
    d.args = ["x-max-length-bytes": Val(100)];
    c.queue("hundred", d);
    foreach (i; 10 .. 25)
        c.publish("", "hundred", format("%d        ", i));
    rep.want("ten of ten bytes", c.drain("hundred").map!(m => m.body_[0 .. 2]).join(" "), iota(15, 25).map!(i => i.to!string).join(" "));
    d.args["x-overflow"] = Val("reject-publish");
    c.queue("hundred refuses", d);
    said = null;
    foreach (i; 10 .. 25)
        said ~= c.publish("", "hundred refuses", format("%d        ", i))[0];
    rep.want("ten, then no more", said, "oooooooooonnnnn");
    rep.want("those that were confirmed", c.drain("hundred refuses").length, said.count('o'));
    foreach (i; 0 .. 3)
        c.publish("", "hundred", "x".replicate(60));
    rep.want("one of sixty", c.drain("hundred").length, 1);
    foreach (i; 0 .. 3)
        c.publish("", "hundred", "x".replicate(101));
    rep.want("one that is too large", c.drain("hundred").length, 0);
    foreach (i; 0 .. 300)
        c.publish("", "hundred", "");
    rep.want("without a body", c.drain("hundred").length, 300);

    // many, more than are looked at one by one
    d.args = ["x-max-length-bytes": Val(10_000)];
    c.queue("many", d);
    d.args["x-overflow"] = Val("reject-publish");
    c.queue("many refuses", d);
    d.args = ["x-max-length-bytes": Val(10_000), "x-max-priority": Val(3)];
    c.queue("many levels", d);
    foreach (q; ["many", "many refuses", "many levels"])
    {
        foreach (i; 0 .. 1500)
            c.post("", q, "0123456789", Props.init);
        c.settle();
        rep.want(q, c.drain(q).length, 1000);
    }
}

int run(Env e)
{
    if (e.args.length && e.args[0].startsWith("at:"))
    {
        auto rep = new Report;
        ask(e.args[0][3 .. $].to!ushort, rep, e.args.length < 2);
        return rep.end(e.args[0]);
    }
    bool ok = true;
    foreach (i, shards; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/amqp_full%s", e.dir, shards), port, spread(shards) ~ ["--amqp-port", at.to!string]);
        scope (exit) s.stop();
        try
        {
            s.start(true).up;
            ask(at, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(shards) == 0;
        Client.closeAll();
    }
    return !ok;
}
