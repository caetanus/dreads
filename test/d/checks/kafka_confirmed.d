/// What a server has confirmed to a Kafka producer (acks = 1) is in its log: a kill -9 at once does
/// not lose it. With no other skin on: it is not theirs to see to it. [MODE,...]
module checks.kafka_confirmed;

import lib, kafka, raw, threads;
import raw : spread;

private enum N = 300;
private enum ROUNDS = 3;
private enum PARTS = 4;

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : e.withThreads("1", "4"))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), p = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/kconf-%s", e.dir, mode), port, spread(mode)
                ~ ["--appendonly", "yes", "--kafka-port", p.to!string]);
        scope (exit) s.stop();
        s.start(true).up;
        foreach (round; 1 .. ROUNDS + 1)
        {
            Kafka[] c;
            foreach (t; 0 .. PARTS) // topics, which live on several shards
                c ~= Kafka.leader(p, format("told%d", t));
            foreach (k; 0 .. N)
                c[k % PARTS].produce(format("told%d", k % PARTS), 0, k.to!string);
            s.stop();
            foreach (k; c)
                k.close();
            s.start().up;
            foreach (t; 0 .. PARTS)
            {
                auto k = Kafka.leader(p, format("told%d", t));
                scope (exit) k.close();
                rep.want(format("told%d, killed %d times", t, round), k.offset(format("told%d", t), 0, -1), N / PARTS * round);
            }
        }
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
