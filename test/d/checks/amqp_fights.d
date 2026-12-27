/// Clients on several shards or threads declare, bind and delete the same queues and exchanges all at once.
/// What there is after that is what the log has, and all shards agree. [MODE,...]
module checks.amqp_fights;

import lib, amqp;
import raw : spread;
import core.time : MonoTime;
import std.random : Random, uniform;

private enum QUEUES = 3, WHO = 12;

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/amqp_fights%s", e.dir, mode), port, spread(mode) ~ ["--amqp-port", at.to!string, "--appendonly", "yes", "--test-skins-in-reach", "yes", "--amqp-db", "5"]);
        scope (exit) s.stop();
        s.start(true).up;
        auto cs = WHO.iota.map!(_ => new Amqp(at)).array;
        int rounds;
        immutable until = MonoTime.currTime + 6.seconds;
        for (; MonoTime.currTime < until && rep.ok; rounds++)
        {
            void delegate()[] jobs;
            foreach (n, c; cs)
                (int n, Amqp c) {
                    jobs ~= {
                        auto r = Random(rounds * 100 + n);
                        foreach (_; 0 .. 8)
                            try
                            {
                                immutable q = format("fought%d", uniform(0, QUEUES, r));
                                switch (uniform(0, 5, r))
                                {
                                case 0, 1: c.queue(q); c.bind(q, "ring", q); break;
                                case 2: c.unbind(q, "ring", q); break;
                                case 3: c.deleteQueue(q); break;
                                default: c.exchange("ring", "direct"); break;
                                }
                                if (uniform(0, 12, r) == 0)
                                    c.deleteExchange("ring");
                            }
                            catch (Closed) // (there is no such queue or exchange just now)
                                c.reopen();
                    };
                }(cast(int) n, c);
            together(rep, jobs);
            // nothing is under way now
            auto log = ask(port, q("SELECT", 5), q("HKEYS", "amq.topology"))[1].a.map!(x => x.s).array;
            immutable ring = log.any!(f => f[0] == 'x' && f.canFind("ring"));
            foreach (k; 0 .. QUEUES)
            {
                immutable name = format("fought%d", k);
                bool there, bound;
                foreach (n, c; cs)
                {
                    immutable has = c.has(name);
                    bool routed;
                    if (c.has("ring", false))
                    {
                        c.confirms();
                        routed = c.publish("ring", name, "m") == "ok";
                    }
                    if (n == 0)
                    {
                        there = has;
                        bound = routed;
                    }
                    rep.want(format("round %d: %s is there for client %d as for the first", rounds, name, n), has, there);
                    rep.want(format("round %d: %s is bound for client %d as for the first", rounds, name, n), routed, bound);
                }
                rep.want(format("round %d: %s in the log", rounds, name), log.any!(f => f[0] == 'q' && f.canFind(name)), there);
                rep.want(format("round %d: binding of %s in the log", rounds, name), log.any!(f => f[0] == 'b' && f.canFind(name)), bound);
            }
            rep.want(format("round %d: the exchange in the log", rounds), ring, cs[0].has("ring", false));
        }
        foreach (c; cs)
            c.cut();
        if (rounds < 20 && rep.ok)
            rep.fail(format("only %d rounds", rounds));
        ok &= rep.end(format("%s, %d rounds", mode, rounds)) == 0;
        Client.closeAll();
    }
    return !ok;
}
