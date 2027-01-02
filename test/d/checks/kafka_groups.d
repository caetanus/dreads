/// Groups of Kafka: who does not fit in is told so at once (a client waited until the limit for it); a static member that
/// starts again gets its work back and the others do not rebalance, and who had its id before is out; after a restart of
/// the server members are told to join anew. [MODE ...]
module checks.kafka_groups;

import lib, kafkav2;
import core.sys.posix.signal : SIGKILL;
import core.time : MonoTime;
import vibe.core.core : runTask, sleep;

int run(Env e)
{
    int bad;
    foreach (i, mode; e.args.length ? e.args : ["1", "4", "T4"])
    {
        auto rep = new Report;
        try
            one(e, mode, cast(ushort)(e.port + i * 20), rep);
        catch (Exception why)
            rep.fail(why.msg);
        bad |= rep.end(mode);
    }
    return bad;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir ~ format("/kgrp-%d", port), port, modeOf(mode, 0) ~ ["--kafka-port", (port + 10).to!string, "--appendonly", "yes"]);
    scope (exit) s.stop;
    s.start(true).up;
    auto k = new Kafka(cast(ushort)(port + 10), 2.seconds);

    // one that is asked to come again with its id
    auto a = k.join("g", "", "", "range", "m");
    rep.want("a new one gets an id first", a.error, 79);
    a = k.join("g", a.member, "", "range", "m");
    rep.want("and is in with it", a.error, 0);
    rep.want("alone, it leads", a.leader, a.member);
    long error;
    rep.want("it shares out", k.share("g", a, "", "work", error), "work");

    // (each has to be answered now: there is nobody to wait for)
    immutable since = MonoTime.currTime;
    rep.want("an id that nobody has", k.join("g", "nobody", "", "range", "m").error, 25);
    rep.want("an id in a group that is not there", k.join("none", "nobody", "", "range", "m").error, 25);
    rep.want("another protocol", k.join("g", "", "", "roundrobin", "m").error, 23);
    rep.want("another type", k.join("g", "", "", "range", "m", "connect").error, 23);
    rep.want("no type", k.join("g", "", "", "range", "m", "").error, 23);
    rep.want("no group", k.join("", "", "", "range", "m").error, 24);
    rep.want("none of them waited", MonoTime.currTime - since < 1.seconds, true);
    rep.want("who was in goes on", k.heartbeat("g", a), 0);
    rep.want("no group, no heartbeat", k.heartbeat("", a), 24);

    // one that waits for another that went without a word, or with one
    foreach (how; ["dies", "leaves"])
    {
        auto g = "w" ~ how;
        auto first = k.join(g, "", "", "range", "m");
        first = k.join(g, first.member, "", "range", "m");
        k.share(g, first, "", "work", error);
        auto other = new Kafka(cast(ushort)(port + 10), 9.seconds);
        scope (exit) other.close;
        auto second = other.join(g, "", "", "range", "m");
        immutable began = MonoTime.currTime;
        if (how == "leaves")
            runTask(() nothrow {
                try
                {
                    sleep(300.msecs);
                    k.leave(g, first.member);
                }
                catch (Exception)
                {
                }
            });
        second = other.join(g, second.member, "", "range", "m");
        immutable took = MonoTime.currTime - began;
        rep.want(how ~ ": the other one is in", second.error, 0);
        rep.want(how ~ ": and alone", second.members, 1);
        rep.want(how ~ ": in time", took < (how == "dies" ? 6500 : 1000).msecs, true);
    }

    // a static member, started again
    auto b = k.join("st", "", "one", "range", "m");
    rep.want("static: in at once", b.error, 0);
    rep.want("static: shares out", k.share("st", b, "one", "its work", error), "its work");
    auto c = k.join("st", "", "one", "range", "m");
    rep.want("static: again", c.error, 0);
    rep.want("static: nobody rebalances", c.generation, b.generation);
    rep.want("static: another id", c.member != b.member, true);
    rep.want("static: its work is its own again", k.share("st", c, "one", "", error), "its work");
    rep.want("static: no error", error, 0);
    rep.want("static: the one before is out", k.heartbeat("st", b, "one"), 82);
    rep.want("static: the new one is in", k.heartbeat("st", c, "one"), 0);
    rep.want("static: another instance is not", k.heartbeat("st", c, "two"), 25);
    auto d = k.join("st", "", "one", "range", "other topics");
    rep.want("static: with other topics it is shared out anew", d.generation, c.generation + 1);
    rep.want("static: by the one that is there", d.leader, d.member);
    rep.want("static: an administrator takes it out by its name", k.leave("st", "", "one"), 0);
    rep.want("static: it is out", k.heartbeat("st", d, "one"), 25);
    k.close;

    s.stop(SIGKILL);
    s.start(false).up;
    k = new Kafka(cast(ushort)(port + 10), 2.seconds);
    rep.want("after a restart: join anew", k.heartbeat("g", a), 25);
    rep.want("with the old id too", k.join("g", a.member, "", "range", "m").error, 25);
    auto n = k.join("g", "", "", "range", "m");
    n = k.join("g", n.member, "", "range", "m");
    rep.want("and it is in", n.error, 0);
    k.close;
}
