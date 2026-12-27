/// What one connection was told is declared, bound or deleted is so for every other, on whatever shard or
/// thread it is, though these are busy. [MODE,...]
module checks.amqp_seen;

import lib, amqp;
import raw : spread;
import core.time : MonoTime;
import vibe.core.core : runTask;

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/amqp_seen%s", e.dir, mode), port, spread(mode) ~ ["--amqp-port", at.to!string]);
        scope (exit) s.stop();
        s.start(true).up;
        // (each counts the bits of 4 MB, a good part of a ms of a thread, again and again)
        foreach (n; 0 .. 3)
            ask(port, q("SETRANGE", format("big%d", n), 4 << 20, "x"));
        bool over;
        auto noise = 3.iota.map!(n => runTask(() nothrow {
            try
                while (!over)
                    ask(port, q("BITCOUNT", format("big%d", n)));
            catch (Exception)
            {
            }
        })).array;
        auto cs = 8.iota.map!(_ => new Amqp(at)).array;
        foreach (c; cs)
            c.confirms();
        int lost, there, other, rounds;
        immutable until = MonoTime.currTime + 6.seconds;
        for (; MonoTime.currTime < until; rounds++)
        {
            auto a = cs[rounds % $], b = cs[(rounds + 1 + rounds / 8 % 7) % $], c = cs[(rounds + 3) % $];
            Decl d = {args: ["x-max-length": Val(10 + rounds)]};
            immutable name = format("seen%d", rounds % 5);
            try
                a.queue(name, d);
            catch (Closed x)
            {
                there++; // (the one before of that name)
                a.reopen();
                a.confirms();
                continue;
            }
            a.bind(name, "amq.direct", name);
            lost += b.publish("amq.direct", name, "m") != "ok"; // (returned: no queue is bound there)
            try
                c.queue(name, d);
            catch (Closed x)
            {
                other++;
                c.reopen();
                c.confirms();
            }
            a.remove(name);
            if (b.has(name))
                there++;
            else
                b.confirms(); // (it has a new channel)
        }
        over = true;
        foreach (t; noise)
            t.join();
        rep.want("messages for a queue just bound that came back", lost, 0);
        rep.want("a queue that is declared as it is, refused", other, 0);
        rep.want("deleted queues that are still there", there, 0);
        if (rounds < 30)
            rep.fail(format("only %d rounds", rounds));
        foreach (c; cs)
            c.cut();
        ok &= rep.end(format("%s, %d rounds", mode, rounds)) == 0;
        Client.closeAll();
    }
    return !ok;
}
