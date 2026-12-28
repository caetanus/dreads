/// A connection whose next command is always there does not keep the thread from the others; and one that was
/// killed is not listed any more, whatever its own fiber got to know. [MODE,...]
module checks.fair_reads;

import lib, raw, state;
import core.time : MonoTime;
import std.path : buildPath;

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("fair-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;

    // Much to do for short answers, all of it sent at once: each read finds the next piece.
    enum MANY = 60_000, LONG = 1_000_000;
    auto busy = new Client(port), other = new Client(port);
    busy("SETRANGE", "b", LONG, "x");
    foreach (_; 0 .. 5)
        other("PING");
    bool done;
    long before, during;
    auto t = guard(rep, () {
        busy.many(iota(MANY).map!(i => q("BITCOUNT", "b")).array);
        done = true;
    });
    MonoTime last = MonoTime.currTime;
    long worst;
    while (!done && t.running)
    {
        immutable a = MonoTime.currTime;
        other("PING");
        worst = max(worst, (MonoTime.currTime - a).total!"msecs");
        during++;
    }
    t.join;
    note(format("%d answers to another meanwhile, the slowest after %d ms", during, worst));
    rep.want("another was answered meanwhile", during > 8, true); // (it was 1 or 2)

    // Killed: gone from the list in the very next command.
    auto me = new Client(port);
    int still;
    foreach (_; 0 .. 300)
    {
        auto v = new Client(port);
        immutable id = v("CLIENT", "ID").toString[1 .. $];
        auto r = me.many(q("CLIENT", "KILL", "ID", id), q("CLIENT", "LIST", "ID", id));
        rep.want("killed", r[0].toString, ":1");
        still += r[1].toString.canFind("id=" ~ id ~ " ");
    }
    rep.want("killed and listed", still, 0);
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
