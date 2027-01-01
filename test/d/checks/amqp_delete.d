/// A queue is deleted only when it may be: if-unused and if-empty hold, and one that is auto-delete
/// lives until the last of its consumers goes, wherever they are connected. [SHARDS,...], or =PORT to
/// ask any server.
module checks.amqp_delete;

import lib, amqp;
import raw : spread;

private void check(ushort port, Report rep)
{
    auto a = new Amqp(port);
    Amqp[] cs;
    Decl live = {passive: true};

    void refused(string queue, int flags, string what)
    {
        try
        {
            a.deleteQueue(queue, flags);
            rep.fail("deleted although " ~ what);
        }
        catch (Closed x)
        {
            if (x.code != 406)
                rep.fail(what ~ ": " ~ x.msg);
            a.reopen();
        }
        if (!a.has(queue))
            rep.fail("refused, and gone all the same: " ~ what);
    }

    // the last one
    foreach (_; 0 .. 12) // (so that they are on all threads)
        cs ~= new Amqp(port);
    Decl auto_ = {autoDelete: true};
    a.queue("last", auto_);
    foreach (c; cs)
        c.consume("last", 1);
    a.queue("last", live);
    if (a.consumers != cs.length)
        rep.fail(format("%d consumers told, %d there", a.consumers, cs.length));
    foreach (i, c; cs[0 .. $ - 1])
    {
        if (i % 2)
            c.cut();
        else
            c.cancel();
        sleep(30.msecs);
        if (!a.has("last"))
        {
            rep.fail(format("an auto-delete queue went with %d of its %d consumers left", cs.length - 1 - i, cs.length));
            break;
        }
    }
    cs[$ - 1].cut();
    if (!eventually(() => !a.has("last"), 3.seconds, 20.msecs))
        rep.fail("an auto-delete queue stays without consumers");

    foreach (c; cs)
        c.cut();
    cs = null;
    foreach (_; 0 .. 12)
        cs ~= new Amqp(port);

    // conditions
    a.queue("used");
    foreach (i, c; cs)
    {
        c.consume("used", 1);
        refused("used", 1, format("connection %d consumes", i));
        if (!a.has("used"))
            a.queue("used");
        a.queue("used", live);
        if (a.consumers != 1)
            rep.fail(format("%d consumers told, 1 there", a.consumers));
        c.cancel();
        if (!eventually(() { a.queue("used", live); return a.consumers == 0; }, 3.seconds, 5.msecs))
            rep.fail("a consumer that has ended is still counted");
    }
    a.confirms();
    a.publish("", "used", "x");
    refused("used", 2, "it has a message");
    refused("used", 3, "it has a message (both)");
    a.queue("used", live);
    a.deleteQueue("used", 1); // unused, though not empty
    if (a.has("used"))
        rep.fail("not deleted, though unused");
    a.queue("used");
    a.deleteQueue("used", 3);
    if (a.has("used"))
        rep.fail("not deleted, though unused and empty");

    // no answer when none is wanted: the next one is that of the declaration
    a.queue("quiet");
    a.confirms(); // (the channel is another one)
    a.publish("", "quiet", "x");
    a.purgeQuietly("quiet");
    if (a.queue("quiet") != 0 || a.stray != 0)
        rep.fail("purge without an answer: it is answered, or not done");
    a.deleteQueue("quiet");
    try
    {
        a.purge("quiet");
        rep.fail("a queue that is not there is purged");
    }
    catch (Closed x)
        if (x.code != 404)
            rep.fail("purge of no queue: " ~ x.msg);
    a.cut();
}

int run(Env e)
{
    bool ok = true;
    if (e.args.length && e.args[0].startsWith("="))
    {
        auto rep = new Report;
        check(e.args[0][1 .. $].to!ushort, rep);
        return rep.end(e.args[0]);
    }
    foreach (i, shards; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/amqp_delete%s", e.dir, shards), port, spread(shards) ~ ["--amqp-port", at.to!string]);
        scope (exit) s.stop();
        s.start(true).up;
        try
            check(at, rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(shards) == 0;
        Client.closeAll();
    }
    return !ok;
}
