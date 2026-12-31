/// What an AMQP connection keeps in memory is given back where it was taken: connections and channels
/// that come, publish and go, on all threads at once, and what waits in the queues stays what it was. [MODE,...]
///
/// Memory left to the collector goes back on whatever thread collects: another shard's free blocks
/// are then in two places, and a message turns into another one or the server dies.
module checks.amqp_churn;

import core.time : MonoTime;

import vibe.core.core : runTask;

import lib, modes, amqp, amqp10;

private enum MANY = 14; // clients at once
private enum SECONDS_ = 8;

/// A body that tells by itself whether it is whole.
private string made(uint seed, size_t n)
{
    auto b = new char[n];
    foreach (i, ref c; b)
        c = cast(char)('a' + (seed + i / 7) % 26);
    return b.idup;
}

private bool whole(string b)
{
    foreach (i, c; b)
        if (c != 'a' + (b[0] - 'a' + i / 7) % 26)
            return false;
    return b.length != 0;
}

int run(Env e)
{
    immutable am = cast(ushort)(e.port + 5);
    return each(e, "amqp_churn", PLAIN, (Report rep, string mode, ushort port, Server srv) {
        size_t went, read, spoilt;
        string stopped;
        immutable end = MonoTime.currTime + SECONDS_.seconds;
        void one(uint me)
        {
            immutable q = format("q%d", me);
            for (uint turn; MonoTime.currTime < end && stopped is null; turn++)
                try
                {
                    auto c = new Amqp(am, 10.seconds);
                    scope (exit)
                        c.cut();
                    c.queue(q);
                    c.confirms();
                    foreach (i; 0 .. 6)
                        c.post("", q, made(me + turn + i, 200 + (me * 977 + turn * 331 + i * 1201) % 30_000));
                    c.settle();
                    foreach (i; 0 .. 6)
                    {
                        Msg m;
                        if (!c.get(q, m, true))
                            break;
                        read++;
                        spoilt += !whole(m.body_);
                    }
                    // to an exchange that is not there: the channel is closed for it, with what it had
                    c.post(format("none%0*d", 1 + turn % 200, 0), "k", made(turn, 5000 + turn * 773 % 60_000));
                    try
                        c.queue(q);
                    catch (Closed)
                    {
                    }
                    if (turn % 4 == 0)
                    {
                        auto s = new Sender(am, "/queues/" ~ q);
                        scope (exit)
                            s.cut();
                        s.confirmed(iota(40).map!(i => made(turn + i, 200)).array);
                    }
                    went++;
                }
                catch (Exception e)
                    if (stopped is null)
                        stopped = format("client %d, turn %d: %s", me, turn, e.msg);
        }

        Task[] all;
        foreach (i; 0 .. MANY)
            all ~= runTask((uint me) nothrow {
                try
                    one(me);
                catch (Exception e)
                    stopped = "?";
            }, i);
        foreach (t; all)
            t.join();
        rep.want("a client was let down", stopped, cast(string) null);
        rep.want("messages that came back as something else", spoilt, size_t(0));
        if (went < 200 || read < 1000)
            rep.fail(format("only %d connections and %d messages: this tells nothing", went, read));
        auto c = new Client(port);
        rep.want("the server is there", c("PING").toString, "PONG");
        c.close();
    }, "--amqp-port", am.to!string);
}
