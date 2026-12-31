/// With --amqp-durable-unacked what a consumer got and did not ack survives a crash. [MODE,...]
///
/// It is back in its queue, in order and marked redelivered, after a kill -9 (1 and 4 shards, with
/// and without a rewrite of the log meanwhile) and, in raft, when the leader is killed; what it
/// acked, rejected or what went with its queue is not; and once all is settled nothing of it stays.
/// What is rejected as the server is killed is in its queue or in the dead letters.
/// "off" is the option off: those are lost, or this check would not tell.
module checks.amqp_unacked;

import lib, amqp, amqp10;
import raw : spread;

private enum N = 300;
private enum WINDOW = 90;
private enum SETTLED = 17; // of these: 10 acked, 5 acked at once, 1 rejected, 1 given back
private enum DB = 5; // (a database RESP can look into)

private struct Queue
{
    string name;
    Table args;
}

private Queue[] queues()
{
    return [Queue("plain"), Queue("a{}b}c"), Queue("{tag}x"), Queue("prio", ["x-max-priority": Val(3)]),
        Queue("dlx", ["x-dead-letter-exchange": Val(""), "x-dead-letter-routing-key": Val("dead")])];
}

private void declare(Amqp c)
{
    c.queue("dead");
    foreach (q; queues)
    {
        Decl d = {args: q.args};
        c.queue(q.name, d);
    }
}

private void fill(Amqp c)
{
    c.confirms();
    foreach (q; queues)
    {
        foreach (i; 0 .. N)
        {
            Props p = {priority: q.name == "prio" ? i % 3 : -1};
            c.post("", q.name, i.to!string, p);
        }
        c.settle();
    }
}

/// How many wait in it.
private uint waiting(Amqp c, string queue)
{
    Decl d = {passive: true};
    return c.queue(queue, d);
}

/// Of one queue: what it owes, which of that a consumer has, and which were out more than once.
private struct Owed
{
    string queue;
    int[] all, held, again;
}

/// Consumers that have some of every queue and settled a part.
private struct Held
{
    Amqp[] keep;
    Owed[] owed;
}

private Held hold(ushort p)
{
    Held h;
    foreach (q; queues)
    {
        auto c = new Amqp(p), g = new Amqp(p);
        h.keep ~= [c, g];
        c.consume(q.name, WINDOW);
        if (!c.expect(WINDOW))
            throw new Exception(format("%s: %d delivered", q.name, c.got.length));
        auto own = c.got[0 .. WINDOW].dup;
        int[] gone;
        foreach (m; own[0 .. 5] ~ iota(10, 40, 3).map!(i => own[i]).array ~ own[50])
            gone ~= m.body_.to!int;
        foreach (i; iota(10, 40, 3))
            c.ack(own[i].tag);
        c.ack(own[4].tag, true);
        c.nack(own[50].tag, false);
        c.nack(own[51].tag, true);
        if (!c.expect(WINDOW + SETTLED)) // (it is given more for them)
            throw new Exception(format("%s: %d delivered after the acks", q.name, c.got.length));
        Msg m;
        if (!g.get(q.name, m))
            throw new Exception(q.name ~ ": nothing to get");
        Owed o = {q.name};
        o.all = iota(N).filter!(i => !gone.canFind(i)).array;
        o.held = own.map!(x => x.body_.to!int).filter!(i => !gone.canFind(i)).array ~ m.body_.to!int;
        // one was out once more, after others; the other is another connection's: nothing says which gives back first
        o.again = [own[51].body_.to!int, m.body_.to!int];
        h.owed ~= o;
    }
    return h;
}

/// The same over AMQP 1.0: of 10 delivered 0..4 are accepted, 8 is rejected, 5 is released.
private Receiver hold10(ushort p, Amqp c)
{
    c.queue("ten");
    foreach (i; 0 .. 40)
        c.post("", "ten", i.to!string);
    c.settle();
    auto r = new Receiver(p, "ten", 10);
    foreach (_; 0 .. 10)
        r.next();
    r.settle(0, 4, Outcome.accepted);
    r.settle(8, 8, Outcome.rejected);
    r.settle(5, 5, Outcome.released);
    if (!eventually(() => c.waiting("ten") == 31))
        throw new Exception(format("AMQP 1.0: %d wait after one is released", c.waiting("ten")));
    return r;
}

/// Take all that is there, acknowledging each.
private Msg[] rest(ushort p, string queue)
{
    auto c = new Amqp(p);
    Msg[] r;
    for (Msg m; c.get(queue, m);)
    {
        r ~= m;
        c.ack(m.tag);
    }
    c.sync();
    c.bye();
    return r;
}

private int[] numbers(Msg[] ms) { return ms.map!(m => m.body_.to!int).array; }

/// What is wrong with what came back.
private string[] check(ushort p, Owed[] owed, string when)
{
    string[] bad;
    auto c = new Amqp(p);
    declare(c);
    c.bye();
    foreach (o; owed)
    {
        auto r = rest(p, o.queue);
        auto ids = r.numbers;
        auto order = ids.dup;
        if (o.queue == "prio")
            order.sort!((a, b) => a % 3 != b % 3 ? a % 3 > b % 3 : a < b);
        else
            order.sort;
        auto kept(int[] l) { return l.filter!(i => !o.again.canFind(i)).array; }
        auto marked = r.filter!(m => m.again).array.numbers;
        auto unmarked = o.held.filter!(i => !marked.canFind(i)).array;
        if (ids.dup.sort.array != o.all)
            bad ~= format("%s, %s: %d messages of %d, %d missing, %d not owed", when, o.queue, ids.length, o.all.length,
                    o.all.count!(i => !ids.canFind(i)), ids.count!(i => !o.all.canFind(i)));
        else if (kept(ids) != kept(order))
            bad ~= format("%s, %s: out of order: %s", when, o.queue, ids[0 .. 40]);
        else if (unmarked.length)
            bad ~= format("%s, %s: not marked redelivered: %s", when, o.queue, unmarked);
    }
    immutable dead = rest(p, "dead").length;
    if (dead != 1)
        bad ~= format("%s: the rejected one is %d times in the dead letters", when, dead);
    return bad;
}

/// Nothing is kept of what is settled.
private void clean(ushort port, string when, Report rep)
{
    string[] keys() { return ask(port, q("SELECT", DB), q("KEYS", "*"))[1].a.map!(k => k.s).filter!(k => k.canFind("amq.") && k != "amq.topology").array; }
    if (!eventually(() => keys.length == 0, 2.seconds))
        rep.fail(format("%s: something stays: %s", when, keys));
}

private string[] serverOptions(string unacked) { return ["--test-skins-in-reach", "yes", "--amqp-db", DB.to!string, "--amqp-durable-unacked", unacked]; }

private void alone(Env e, string mode, ushort port, Report rep)
{
    immutable p = cast(ushort)(port + 10);
    immutable off = mode == "off";
    auto s = new Server(e.bin, format("%s/unack-%s", e.dir, mode), port, spread(off ? "1" : mode) ~ ["--appendonly", "yes",
            "--amqp-port", p.to!string] ~ serverOptions(off ? "no" : "yes"));
    scope (exit) s.stop();
    s.start(true).up;
    foreach (when; ["killed", "killed after a rewrite"])
    {
        auto c = new Amqp(p);
        declare(c);
        fill(c);
        Decl brief = {durable: false, args: ["x-max-priority": Val(3)]};
        c.queue("gone", brief);
        foreach (i; 0 .. 9)
        {
            Props pr = {priority: i % 3};
            c.post("", "gone", "1", pr);
        }
        c.settle();
        Msg m;
        c.get("gone", m);
        c.deleteQueue("gone");
        auto h = hold(p);
        auto ten = hold10(p, c);
        if (when != "killed")
        {
            ask(port, q("BGREWRITEAOF"));
            if (!eventually(() => ask(port, q("INFO", "persistence"))[0].s.canFind("aof_rewrite_in_progress:0")))
                rep.fail("the rewrite does not end");
        }
        s.stop();
        foreach (x; h.keep ~ c)
            x.cut();
        ten.cut();
        s.start().up;
        auto bad = check(p, h.owed, when);
        if (off)
        {
            immutable lost = bad.count!(b => b.canFind("missing") && !b.canFind(" 0 missing"));
            note(format("off: %d queues lose what was not acked, as told", lost));
            if (!lost)
                rep.fail("nothing is lost, so this tells nothing");
            return;
        }
        foreach (b; bad)
            rep.fail(b);
        auto left = rest(p, "ten").numbers; // (5 was back before: the others go in front of it)
        rep.want(when ~ ", AMQP 1.0", left, [6, 7, 9, 5] ~ iota(10, 40).array);
        clean(port, when, rep);
        if (!rep.ok)
            return;
    }
    // no crash: what a dropped connection held goes back once, though it is kept too
    auto c = new Amqp(p);
    declare(c);
    fill(c);
    auto h = hold(p);
    foreach (x; h.keep)
        x.cut();
    foreach (o; h.owed)
        if (!eventually(() => c.waiting(o.queue) >= o.all.length))
            rep.fail(format("dropped, %s: only %d came back", o.queue, c.waiting(o.queue)));
    c.bye();
    foreach (b; check(p, h.owed, "dropped"))
        rep.fail(b);
    clean(port, "dropped", rep);
}

/// Many reject at the moment of the kill: a message is in its queue or in the dead letters (in both, if
/// nobody was told), never in none.
private void dying(Env e, ushort port, Report rep)
{
    enum ALL = 6000, WHO = 12;
    immutable p = cast(ushort)(port + 10);
    foreach (round; 0 .. 4)
    {
        auto s = new Server(e.bin, format("%s/unack-dying", e.dir), port, ["--shards", "4", "--appendonly", "yes",
                "--amqp-port", p.to!string] ~ serverOptions("yes"));
        scope (exit) s.stop();
        s.start(true).up;
        auto c = new Amqp(p);
        foreach (i; 0 .. 4) // (on several shards)
        {
            c.queue(format("dead%d", i));
            Decl d = {args: ["x-dead-letter-exchange": Val(""), "x-dead-letter-routing-key": Val(format("dead%d", i))]};
            c.queue(format("src%d", i), d);
        }
        c.confirms();
        foreach (i; 0 .. ALL)
            c.post("", format("src%d", i % 4), i.to!string);
        c.settle();
        void delegate()[] jobs;
        foreach (w; 0 .. WHO)
            (int w) {
                jobs ~= {
                    try
                    {
                        auto x = new Amqp(p);
                        scope (exit) x.cut();
                        x.consume(format("src%d", w % 4), 10);
                        for (size_t n; x.waitFor(() => x.got.length > n || x.ended, 2.seconds) && !x.ended;)
                            for (; n < x.got.length; n++)
                                x.nack(x.got[n].tag, false);
                    }
                    catch (Exception)
                    {
                    }
                };
            }(w);
        jobs ~= {
            eventually(() => c.waiting("dead0") >= 100 + 50 * round, 5.seconds, 1.msecs);
            s.stop();
        };
        together(rep, jobs);
        c.cut();
        s.start().up;
        bool[int] there;
        size_t dead;
        foreach (i; 0 .. 4)
            foreach (name; ["src", "dead"])
                foreach (n; rest(p, format("%s%d", name, i)).numbers)
                {
                    there[n] = true;
                    dead += name == "dead";
                }
        rep.want("killed while they reject", dead > 0 && dead < ALL, true);
        rep.want("messages that are there", there.length, ALL);
    }
}

/// Killed while messages die of old age, or because their queue is full: each is still in one queue or the
/// other, or in both.
private void dyingAlone(Env e, ushort port, Report rep, bool full)
{
    enum ALL = 6000, WHO = 12;
    immutable p = cast(ushort)(port + 10);
    foreach (round; 0 .. 3)
    {
        auto s = new Server(e.bin, format("%s/unack-dying", e.dir), port, ["--shards", "4", "--appendonly", "yes",
                "--amqp-port", p.to!string] ~ serverOptions("yes"));
        scope (exit) s.stop();
        s.start(true).up;
        auto c = new Amqp(p);
        foreach (i; 0 .. 4)
        {
            c.queue(format("dead%d", i));
            Decl d = {args: ["x-dead-letter-exchange": Val(""), "x-dead-letter-routing-key": Val(format("dead%d", i)),
                    full ? "x-max-length" : "x-message-ttl": Val(full ? 5 : 700)]};
            c.queue(format("src%d", i), d);
        }
        bool[int] sent; // and confirmed
        void delegate()[] jobs;
        foreach (w; 0 .. WHO)
            (int w) {
                jobs ~= {
                    try
                    {
                        auto x = new Amqp(p);
                        scope (exit) x.cut();
                        x.confirms();
                        for (int i = w; i < ALL; i += WHO)
                            if (x.publish("", format("src%d", w % 4), i.to!string) == "ok")
                                sent[i] = true;
                    }
                    catch (Exception)
                    {
                    }
                };
            }(w);
        jobs ~= {
            eventually(() => c.waiting("dead0") >= 100 + 50 * round, 5.seconds, 1.msecs);
            s.stop();
        };
        together(rep, jobs);
        c.cut();
        s.start().up;
        auto again = new Amqp(p);
        if (!full)
            eventually(() => 4.iota.all!(i => again.waiting(format("src%d", i)) == 0), 10.seconds, 20.msecs);
        again.cut();
        foreach (i; 0 .. 4)
            foreach (name; ["src", "dead"])
                foreach (n; rest(p, format("%s%d", name, i)).numbers)
                    sent.remove(n);
        rep.want(format("messages that are nowhere, %s", full ? "full" : "old"), sent.length, 0);
    }
}

private void raft(Env e, string shards, ushort port, Report rep)
{
    auto r = new Raft(e, "unack-raft" ~ shards, port, shards, 3, ["--amqp-port", "+10"] ~ serverOptions("yes"));
    scope (exit) r.stopAll();
    immutable lead = r.leader;
    immutable p = cast(ushort)(r.nodes[lead].port + 10);
    auto c = new Amqp(p);
    declare(c);
    fill(c);
    auto h = hold(p);
    r.level;
    r.nodes[lead].stop();
    foreach (x; h.keep ~ c)
        x.cut();
    foreach (b; check(cast(ushort)(r.nodes[r.leader(lead)].port + 10), h.owed, "leader killed"))
        rep.fail(b);
}

int run(Env e)
{
    enum modes = ["1", "4", "off", "raft1", "raft4", "t4", "raftT4"], usual = modes[0 .. $ - 2];
    bool ok = true;
    foreach (mode; e.args.length ? e.args[0].split(",") : usual)
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * modes.countUntil(mode));
        try
        {
            if (mode.startsWith("raft"))
                raft(e, mode[4 .. $], port, rep);
            else
            {
                alone(e, mode, port, rep);
                if (mode == "4")
                {
                        dying(e, port, rep);
                    dyingAlone(e, port, rep, false);
                    dyingAlone(e, port, rep, true);
                }
            }
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
