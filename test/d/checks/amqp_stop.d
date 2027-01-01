/// What was delivered and not acknowledged goes back to its queue, in order. [SHARDS,...]
///
/// When the consumer's connection drops, and when the server is stopped with SIGTERM (with an
/// auto-delete queue too), whatever the number of consumers. And a stop is quick.
module checks.amqp_stop;

import lib, amqp;
import raw : spread;

private enum N = 400;

private void fill(ushort p, string queue, bool autoDelete = false)
{
    auto c = new Amqp(p);
    Decl d = {autoDelete: autoDelete};
    c.queue(queue, d);
    c.confirms();
    foreach (i; 0 .. N)
        c.post("", queue, i.to!string);
    c.settle();
    c.bye();
}

/// Take `n` without acknowledging.
private Amqp hold(ushort p, string queue, int n)
{
    auto c = new Amqp(p);
    c.consume(queue, n);
    c.expect(n);
    return c;
}

private int[] rest(ushort p, string queue, bool autoDelete = false)
{
    auto c = new Amqp(p);
    Decl d = {autoDelete: autoDelete};
    c.queue(queue, d);
    auto r = c.drain(queue).map!(m => m.body_.to!int).array;
    c.bye();
    return r;
}

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    double took = 0;
    immutable p = cast(ushort)(port + 10);
    auto s = new Server(e.bin, format("%s/astd-%d", e.dir, port), port, spread(sh) ~ ["--appendonly", "yes", "--amqp-port", p.to!string]);
    scope (exit) s.stop();
    try
    {
        s.start(true).up;
        fill(p, "drop");
        auto c = hold(p, "drop", 100);
        rep.want("delivered", c.got.map!(m => m.body_.to!int).array, iota(100).array);
        c.cut();
        Decl look = {passive: true};
        auto l = new Amqp(p);
        if (!eventually(() => l.queue("drop", look) == N))
            rep.fail("connection dropped: not all came back");
        rep.want("connection dropped", rest(p, "drop"), iota(N).array);

        foreach (x; ["one", "many", "auto"])
        {
            fill(p, x, x == "auto");
            foreach (_; 0 .. x == "many" ? 5 : 1)
                hold(p, x, 60);
        }
        immutable t = clock;
        if (!s.stop(15))
            rep.fail("it does not stop");
        took = clock - t;
        if (took > 3)
            rep.fail(format("the stop took %.1f s", took));
        s.start().up;
        foreach (x; ["one", "many", "auto"])
        {
            auto r = rest(p, x, x == "auto");
            if (x == "many") // (nothing says which of the five gives back first)
                r.sort;
            rep.want(x ~ " after the stop", r, iota(N).array);
        }
        auto idle = new Amqp(p); // somebody who only looks
        immutable t1 = clock;
        s.stop(15);
        if (clock - t1 > 2)
            rep.fail(format("an idle stop took %.1f s", clock - t1));
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s shard(s), stop: %.2f s", sh, took)) == 0;
}

int run(Env e)
{
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"])
        ok &= one(e, s, cast(ushort)(e.port + 20 * i));
    return !ok;
}
