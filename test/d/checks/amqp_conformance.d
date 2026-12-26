/// What an AMQP 0-9-1 client may count on, on 4 shards: all that is confirmed is there and in order,
/// also over many queues; what nobody has a queue for is returned; a consumer with a window gets
/// all, and one that stops takes nothing along; and the queue arguments do what they say: x-max-length,
/// x-max-length-bytes, x-overflow, x-delivery-limit, x-max-priority.
module checks.amqp_conformance;

import core.time : usecs;
import lib, amqp, amqpraw, skin;

int run(Env e) { return conform(e, "amqp_conformance", "amqp", (p, s, r) => all(p, r)); }

private string[] bodies(Msg[] ms) { return ms.map!(m => m.body_).array; }
private string[] numbered(string prefix, int n) { return iota(n).map!(i => format("%s%04d", prefix, i)).array; }

private Decl with_(Table args)
{
    Decl d = {args: args};
    return d;
}

/// How many are in it: `n`, at the latest soon (without confirms nobody says when they are).
private void holds(Report rep, Amqp c, string what, string queue, uint n, Decl d)
{
    uint got;
    eventually(() => (got = c.queue(queue, d)) == n, 3.seconds);
    rep.want(what, got, n);
}

private void all(ushort p, Report rep)
{
    auto c = new Amqp(p);
    void part(string what, void delegate() job)
    {
        try
            job();
        catch (Closed x)
        {
            rep.fail(what ~ ": " ~ x.msg);
            c.reopen();
            c.confirms();
        }
        catch (Exception x)
        {
            rep.fail(what ~ ": " ~ x.msg);
            c = new Amqp(p);
            c.confirms();
        }
    }

    c.confirms();
    part("order", {
        c.queue("q1");
        auto n = numbered("m", 5000);
        foreach (i, m; n)
            if (i < 1000) // each one confirmed, then many at once
            {
                if (c.publish("", "q1", m) != "ok")
                    rep.fail("not confirmed: " ~ m);
            }
            else
                c.post("", "q1", m);
        rep.want("all confirmed", c.settle(), true);
        auto got = bodies(c.drain("q1"));
        rep.want("messages of a queue", got.length, n.length);
        rep.want("their order", got == n, true);
    });

    part("8 queues", {
        foreach (k; 0 .. 8)
            c.queue(format("mq%d", k));
        foreach (k; 0 .. 8)
            foreach (m; numbered(format("%d:", k), 500))
                c.post("", format("mq%d", k), m);
        rep.want("8 queues, all confirmed", c.settle(), true);
        foreach (k; 0 .. 8)
            rep.want(format("queue %d of 8", k), bodies(c.drain(format("mq%d", k))), numbered(format("%d:", k), 500));
    });

    // each message asks how long the queue is, on another shard as a rule, while the others publish
    part("bounded queues", {
        void delegate()[] jobs;
        foreach (k; 0 .. 12)
            (int k) {
                jobs ~= {
                    auto d = new Amqp(p);
                    immutable name = format("bounded%d", k);
                    Decl how;
                    how.args = ["x-max-length": Val(10_000), "x-overflow": Val("reject-publish")];
                    if (k % 3 == 0)
                        how.args["x-max-priority"] = Val(3);
                    d.queue(name, how);
                    d.confirms();
                    foreach (m; numbered(format("%d:", k), 300))
                        d.post("", name, m, Props(k % 3 ? -1 : 2));
                    d.settle();
                    rep.want(name, bodies(d.drain(name)), numbered(format("%d:", k), 300));
                    d.bye();
                };
            }(k);
        together(rep, jobs);
    });

    part("mandatory", { rep.want("nobody has a queue for it", c.publish("", "nonexistent.xyz", "orphan"), "returned"); });

    // (one connection and no waiting: declare, publish and get keep their order)
    part("interleaved", {
        auto d = new Amqp(p);
        d.queue("mix");
        foreach (m; numbered("x", 1000))
            d.post("", "mix", m);
        rep.want("publish and then get", bodies(d.drain("mix")), numbered("x", 1000));
        d.bye();
    });

    // a message wakes the consumer of an empty queue: with a look every 1 ms 1000 took 1.2 s, and a
    // wake that is lost costs 0.1 s
    foreach (many; [1, 4])
        part("a message wakes its consumer", {
            enum N = 1000;
            immutable name = format("idle%d", many);
            c.queue(name);
            Amqp[] ks;
            foreach (_; 0 .. many)
            {
                ks ~= new Amqp(p);
                ks[$ - 1].consume(name, 0);
            }
            double best = double.max;
            foreach (turn; 0 .. 3)
            {
                immutable t = clock, had = ks.map!(k => k.got.length).sum;
                foreach (i; 0 .. N)
                {
                    c.post("", name, format("%d", i));
                    if (many == 1)
                        ks[0].expect(had + i + 1);
                    else
                        for (immutable limit = clock + 5; ks.map!(k => k.got.length).sum < had + i + 1 && clock < limit;)
                            sleep(20.usecs);
                }
                best = min(best, clock - t);
                rep.want(format("%d consumer(s) got", many), ks.map!(k => k.got.length).sum - had, size_t(N));
                if (best < .6)
                    break;
            }
            if (best >= .6)
                rep.fail(format("%d messages, one at a time, to %d idle consumer(s) took %.2f s", N, many, best));
            foreach (k; ks)
                k.cut();
        });

    // the ack is what lets the next one go, not a clock of 1 ms: 1000 took 1.2 s
    part("an ack opens the window", {
        enum N = 1000;
        double best = double.max;
        foreach (turn; 0 .. 3) // (something else may hold the machine once)
        {
            immutable name = format("fast%d", turn);
            c.queue(name);
            foreach (m; numbered("f", N))
                c.post("", name, m);
            c.settle();
            auto k = new Amqp(p);
            immutable t = clock;
            k.consume(name, 1);
            foreach (i; 0 .. N)
                if (k.expect(i + 1))
                    k.ack(k.got[i].tag);
                else
                    break;
            best = min(best, clock - t);
            rep.want("all of them", bodies(k.got), numbered("f", N));
            k.bye();
            if (best < .5)
                break;
        }
        if (best >= .5)
            rep.fail(format("%d messages, each acknowledged before the next, took %.2f s", N, best));
    });

    // each acknowledged as it comes: a window that is full must not hold back what it already has
    foreach (window; [1, 5, 50])
        part("window", {
            immutable name = format("qos%d", window);
            c.queue(name);
            foreach (m; numbered("q", 120))
                c.post("", name, m);
            c.settle();
            auto k = new Amqp(p);
            k.consume(name, window);
            foreach (i; 0 .. 120)
                if (k.expect(i + 1))
                    k.ack(k.got[i].tag);
                else
                    break;
            rep.want(format("a consumer with a window of %d", window), bodies(k.got), numbered("q", 120));
            k.bye();
        });

    // one that stops with a window of 1: what it had fetched and not delivered goes back, in order
    part("cancel", {
        c.queue("tail");
        foreach (m; numbered("b", 200))
            c.post("", "tail", m);
        c.settle();
        auto k = new AmqpRaw(p);
        k.consume(1, "tail", 1, "t");
        rep.want("the first of 200", k.more() ? k.got[0].body_ : "nothing", "b0000");
        k.ack(1, k.got[0].tag);
        k.call(1, 60, 30, shortStr("t") ~ "\0", 31);
        k.bye();
        holds(rep, c, "left by a consumer that stopped", "tail", 199, Decl.init);
        rep.want("in order", bodies(c.drain("tail")), numbered("b", 200)[1 .. $]);
    });

    arguments(p, rep, c, &part);
    c.bye();
}

private void arguments(ushort p, Report rep, ref Amqp c, void delegate(string, void delegate()) part)
{
    part("x-overflow", {
        auto d = with_(["x-max-length": Val(2), "x-overflow": Val("reject-publish")]);
        c.queue("ovf", d);
        rep.want("reject-publish", iota(8).map!(i => c.publish("", "ovf", format("o%d", i))).array, ["ok", "ok"] ~ "nack".repeat(6).array);
        rep.want("reject-publish keeps the first", bodies(c.drain("ovf")), ["o0", "o1"]);
        d = with_(["x-max-length": Val(2)]);
        c.queue("ovfdh", d);
        rep.want("drop-head", iota(8).map!(i => c.publish("", "ovfdh", format("d%d", i))).array, "ok".repeat(8).array);
        rep.want("drop-head keeps the last", bodies(c.drain("ovfdh")), ["d6", "d7"]);
    });

    part("x-delivery-limit", {
        c.queue("dldead");
        auto d = with_(["x-delivery-limit": Val(2), "x-dead-letter-exchange": Val(""), "x-dead-letter-routing-key": Val("dldead")]);
        c.queue("dlsrc", d);
        c.queue("dlnone");
        int deliveries(string queue, int most)
        {
            c.publish("", queue, "poison");
            foreach (n; 0 .. most)
            {
                Msg m;
                if (!c.get(queue, m))
                    return n;
                c.nack(m.tag, true);
            }
            return most;
        }

        immutable n = deliveries("dlsrc", 10);
        if (n < 2 || n > 4)
            rep.fail(format("x-delivery-limit 2: delivered %d times", n));
        holds(rep, c, "it left the queue", "dlsrc", 0, d);
        holds(rep, c, "it is a dead letter", "dldead", 1, Decl.init);
        rep.want("the dead letter", bodies(c.drain("dldead")), ["poison"]);
        rep.want("without a limit", deliveries("dlnone", 6), 6);
    });

    part("x-max-priority", {
        auto d = with_(["x-max-priority": Val(5)]);
        immutable string[] order = ["p5", "p5b", "p3", "p1", "p0"];
        void fill(string queue)
        {
            c.queue(queue, d);
            foreach (x; [q(1, "p1"), q(5, "p5"), q(0, "p0"), q(3, "p3"), q(5, "p5b")])
                c.post("", queue, x[1], Props(x[0].to!int));
            c.settle();
            holds(rep, c, "depth over all levels", queue, 5, d);
        }

        fill("prio");
        rep.want("get, the highest first", bodies(c.drain("prio")), order);
        fill("prio2");
        auto k = new Amqp(p);
        k.consume("prio2", 0);
        k.expect(5);
        rep.want("a consumer, the highest first", bodies(k.got), order);
        foreach (m; k.got)
            k.ack(m.tag);
        k.bye();
        c.queue("prio3", d);
        c.publish("", "prio3", "hi", Props(4));
        c.publish("", "prio3", "lo", Props(0));
        Msg m;
        c.get("prio3", m);
        rep.want("the higher of two", m.body_, "hi");
        c.nack(m.tag, true);
        rep.want("returned to its level", bodies(c.drain("prio3")), ["hi", "lo"]);
        fill("prio4");
        c.purge("prio4");
        rep.want("purged, all levels", c.queue("prio4", d), 0);
    });

    part("x-max-priority with x-max-length", {
        auto d = with_(["x-max-priority": Val(10), "x-max-length": Val(2)]);
        c.queue("prio5", d);
        foreach (i; 0 .. 6)
            c.publish("", "prio5", format("m%d", i), Props(7));
        rep.want("x-max-length is of the whole queue", c.queue("prio5", d), 2);
        c.queue("prio6", d);
        c.publish("", "prio6", "low1", Props(0));
        c.publish("", "prio6", "low2", Props(0));
        c.publish("", "prio6", "high", Props(9));
        rep.want("the lowest goes first", bodies(c.drain("prio6")), ["high", "low2"]);
    });

    // a queue called like the list of another queue's level is a queue of its own
    part("names", {
        c.queue("col", with_(["x-max-priority": Val(5)]));
        c.queue("col.p001");
        c.publish("", "col", "level1", Props(1));
        c.publish("", "col.p001", "other");
        rep.want("a queue with levels", bodies(c.drain("col")), ["level1"]);
        rep.want("a queue called like a level", bodies(c.drain("col.p001")), ["other"]);
    });

    part("x-max-length-bytes", {
        auto d = with_(["x-max-length-bytes": Val(1000)]);
        immutable x = 'x'.repeat(100).array.idup;
        c.queue("mlb", d);
        c.queue("mlb2");
        foreach (i; 0 .. 50)
        {
            c.publish("", "mlb", x);
            c.publish("", "mlb2", x);
        }
        immutable n = c.queue("mlb", d);
        if (n < 1 || n > 12)
            rep.fail(format("x-max-length-bytes 1000: holds %d of 100 bytes", n));
        rep.want("without it", c.queue("mlb2"), 50);
    });
}
