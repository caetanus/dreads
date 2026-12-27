/// Clients that declare the same name at once, each in its own way: one way wins, who asked for that is
/// answered ok, and the others are refused as if they had come later. Half of them speak AMQP 1.0.
/// [MODE,... [WHAT,...]]
module checks.amqp_same_name;

import lib, amqp;
import amqp10 : Manager;
import raw : spread;
import core.time : MonoTime;

private enum WHO = 8;

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/amqp_same%s", e.dir, mode), port, spread(mode) ~ ["--amqp-port", at.to!string, "--appendonly", "yes"]);
        scope (exit) s.stop();
        s.start(true).up;
        auto cs = (WHO / 2).iota.map!(_ => new Amqp(at)).array;
        auto ms = (WHO / 2).iota.map!(_ => new Manager(at)).array;
        int rounds;
        immutable until = MonoTime.currTime + 3.seconds;
        for (; MonoTime.currTime < until && rep.ok; rounds++)
            foreach (what; e.args.length > 1 ? e.args[1].split(",") : ["arguments", "durable", "type", "exclusive"])
            {
                immutable name = format("%s%d", what, rounds);
                bool declared(int who, int way) // (each way is wanted by one of each protocol)
                {
                    way /= 2;
                    if (who % 2)
                    {
                        auto m = ms[who / 2];
                        return what == "type" ? m.exchange(name, ["direct", "topic", "fanout", "headers"][way])
                            : m.queue(name, what != "durable" || way % 2 == 0, what == "exclusive", what == "arguments" ? 10 + way : -1);
                    }
                    auto c = cs[who / 2];
                    Decl d;
                    if (what == "arguments")
                        d.args = ["x-max-length": Val(10 + way)];
                    if (what == "exclusive")
                        d.exclusive = true;
                    if (what == "durable")
                        d.durable = way % 2 == 0;
                    try
                    {
                        if (what == "type")
                            c.exchange(name, ["direct", "topic", "fanout", "headers"][way], d);
                        else
                            c.queue(name, d);
                        return true;
                    }
                    catch (Closed)
                        c.reopen();
                    return false;
                }

                bool[WHO] won;
                void delegate()[] jobs;
                foreach (n; 0 .. WHO)
                    (int n) { jobs ~= { won[n] = declared(n, n); }; }(n);
                together(rep, jobs);
                if (what == "exclusive")
                {
                    rep.want(format("round %d: who has the exclusive queue", rounds), won[].count(true), 1);
                    foreach (n; 0 .. WHO)
                        rep.want(format("round %d: client %d has the exclusive queue as before", rounds, n), declared(n, n), won[n]);
                    continue;
                }
                // who asks again is answered the same, by whatever shard
                foreach (n; 0 .. WHO)
                    foreach (c; [n, (n + 1) % WHO])
                        rep.want(format("round %d, %s: way %d is taken as before", rounds, what, n), declared(c, n), won[n]);
                rep.want(format("round %d, %s: somebody won", rounds, what), won[].any, true);
            }
        foreach (c; cs)
            c.cut();
        foreach (m; ms)
            m.cut();
        ok &= rep.end(format("%s, %d rounds", mode, rounds)) == 0;
        Client.closeAll();
    }
    return !ok;
}
