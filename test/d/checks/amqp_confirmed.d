/// What a server has confirmed to who publishes is in its log: a kill -9 at once does not lose it,
/// with AMQP 0-9-1 and 1.0. [MODE,...]
module checks.amqp_confirmed;

import lib, amqp, amqp10;
import raw : spread;

private enum N = 300;
private enum ROUNDS = 3;

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), p = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/confirmed-%s", e.dir, mode), port, spread(mode) ~ ["--appendonly", "yes", "--amqp-port", p.to!string]);
        scope (exit) s.stop();
        s.start(true).up;
        foreach (round; 1 .. ROUNDS + 1)
        {
            auto c = new Amqp(p);
            c.queue("old");
            c.queue("new");
            c.confirms();
            foreach (k; 0 .. N)
                c.post("", "old", k.to!string);
            auto t = new Sender(p, "new");
            t.confirmed(iota(N).map!(k => k.to!string).array);
            c.settle();
            s.stop();
            c.cut();
            t.cut();
            s.start().up;
            c = new Amqp(p);
            Decl there = {passive: true};
            rep.want(format("0-9-1, killed %d times", round), c.queue("old", there), N * round);
            rep.want(format("1.0, killed %d times", round), c.queue("new", there), N * round);
            c.bye();
        }
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
