/// What MQTT promises to keep is there after a kill -9 or a stop, and on the next raft leader. [MODE,...]
///
/// 1 and 4 shards, with a rewrite of the log; raft with 1 and 4 shards. Retained messages as they
/// were last (value, QoS, properties, what is left of their expiry; not the deleted ones), and the
/// sessions of clients that were connected or away, with their subscriptions, so that what is
/// published before a client returns is delivered when it does. Ended sessions are not there, and
/// a client that returns through another shard keeps its session after its old connection ended.
module checks.mqtt_persist;

import lib, mqtt, raw, threads;
import std.typecons : Tuple, tuple;

private enum KEEP = 1000; // seconds
private enum WITHIN = 2.seconds; // for what is owed to come
private enum SENDS = ["s/here", "s/a/1", "s/a/2", "s/b", "s/no", "s/3", "s/o", "s/shared", "s/e", "s/s", "s/roams"];

/// The retained messages: value, QoS and the publisher's properties by topic; what is left of an expiry.
private alias Kept = Tuple!(string[string], "all", long, "left");

private Kept retained(ushort p)
{
    auto c = new Mqtt(p, "reads");
    scope (exit) c.bye();
    c.sub("r/#", 2);
    // they come from every shard: until nothing more does
    for (size_t n = size_t.max; n != c.got.length;)
    {
        n = c.got.length;
        c.waitFor(() => c.got.length > n, 250.msecs);
    }
    Kept k;
    foreach (m; c.got)
    {
        k.all[m.topic] = format("%d %s %s %(%02x%)", m.qos, m.prop(CONTENT), m.prop(USER), cast(const(ubyte)[]) m.payload);
        if (m.topic == "r/expires")
            k.left = m.prop(EXPIRY).to!long;
    }
    return k;
}

/// What is written before the server dies.
private struct Made
{
    Mqtt here; // a session that is connected then
    Kept was;
    double at; // when the last thing that expires was made
}

private Made make(ushort p, Report rep)
{
    auto a = new Mqtt(p, "maker");
    foreach (i; 0 .. 30)
    {
        a.pub(format("r/%d", i), "old", 1, true);
        a.pub(format("r/%d", i), format("v%d", i), i % 3, true);
    }
    foreach (t; [["r/deleted", "x"], ["r/deleted", ""], ["r/again", "x"], ["r/again", ""], ["r/again", "back"]])
        a.pub(t[0], t[1], 1, true);
    a.pub("r/props", "p", 2, true, Prop(CONTENT, "text/x"), Prop(USER, "k=v"));
    a.pub("r/expires", "e", 1, true, Prop(EXPIRY, "1000"));
    a.pub("r/bin", iota(256).map!(i => cast(char) i).array.repeat(40).join.idup, 1, true);
    How willing = {willTopic: "r/will", willPayload: "w"};
    (new Mqtt(p, "willing", willing)).cut();
    // one topic from every shard at once
    void delegate()[] races;
    foreach (i; 0 .. 5)
        (int i) {
            races ~= {
                auto c = new Mqtt(p, format("f%d", i));
                foreach (k; 0 .. 40)
                    c.pub("r/race", format("%d.%d", i, k), 1, true);
                c.bye();
            };
        }(i);
    together(rep, races);

    How keep = {keep: KEEP}, three = {keep: KEEP, v5: false}, brief = {keep: 1};
    Made m;
    m.here = (new Mqtt(p, "here", keep)).sub("s/here", 1);
    (new Mqtt(p, "away", keep)).sub("s/a/+", 1).sub("s/b", 0).sub("s/no", 1).unsub("s/no").sub("s/b", 1).bye();
    (new Mqtt(p, "three", three)).sub("s/3", 1).bye();
    (new Mqtt(p, "opts", keep)).sub("s/o", 1 | 8).sub("$share/g/s/shared", 1).bye();
    (new Mqtt(p, "ended", keep)).sub("s/e", 1).bye();
    (new Mqtt(p, "ended")).bye();
    (new Mqtt(p, "roams", keep)).sub("s/roams", 1).bye();
    foreach (i; 0 .. 12) // through some other shard, sooner or later; some with the old one still connected
    {
        auto r = new Mqtt(p, "roams", keep);
        if (!r.present)
            throw new Exception(format("roams: its session was not there on return %d", i));
        if (i % 3 == 0)
        {
            (new Mqtt(p, "roams", keep)).bye();
            r.cut();
        }
        else if (i % 3 == 1)
            r.bye();
        else
            r.cut();
    }
    a.pub("r/expired", "e", 1, true, Prop(EXPIRY, "2"));
    (new Mqtt(p, "short", brief)).sub("s/s", 1).bye();
    m.at = clock;
    if (!eventually(() => ("r/will" in (m.was = retained(p)).all) !is null, 5.seconds))
        rep.fail("no will");
    sleep(1500.msecs); // the old connections of "roams" have ended by now
    m.was = retained(p);
    a.bye();
    return m;
}

/// The server is there again.
private void check(ushort p, ref Made m, Report rep, string when)
{
    while (clock < m.at + 2.3) // ("short" and "r/expired" have had their time)
        sleep(50.msecs);
    auto now = retained(p);
    auto was = m.was.all.dup;
    was.remove("r/expired");
    rep.want(when ~ ", retained", now.all.keys.sort.array, was.keys.sort.array);
    rep.want(when ~ ", values that changed", now.all.keys.filter!(t => now.all[t] != was.get(t, now.all[t])).array, string[].init);
    if (now.left <= 900 || now.left > m.was.left || m.was.left > 1000)
        rep.fail(format("%s: expiry was %d, is %d", when, m.was.left, now.left));

    static struct Client
    {
        string id;
        uint keep;
        string[] owed;
    }

    auto a = new Mqtt(p, "sender");
    foreach (t; SENDS)
        a.pub(t, t);
    foreach (x; [Client("here", KEEP, ["s/here"]), Client("away", KEEP, ["s/a/1", "s/a/2", "s/b"]), Client("three", KEEP, ["s/3"]),
            Client("opts", KEEP, ["s/o", "s/shared"]), Client("roams", KEEP, ["s/roams"]), Client("ended", KEEP), Client("short", 1)])
    {
        How how = {keep: x.keep, v5: x.id != "three"};
        auto c = new Mqtt(p, x.id, how);
        c.expect(x.owed.length, WITHIN);
        if (x.owed.length)
        {
            // and it is subscribed, not only given what waited; nothing came in between
            a.pub(x.owed[0], "live");
            c.expect(x.owed.length + 1, WITHIN);
        }
        else
            sleep(100.msecs); // (nothing is to come)
        rep.want(when ~ ", session of " ~ x.id, tuple(c.present, c.got[0 .. min($, x.owed.length)].map!(g => g.topic).array.sort.array),
                tuple(x.owed.length != 0, x.owed));
        rep.want(when ~ ", live to " ~ x.id, c.got[min($, x.owed.length) .. $].map!(g => g.payload).array, x.owed.length ? ["live"] : string[].init);
        c.bye(x.owed.length == 0);
    }
    a.bye();
}

private void alone(Env e, string shards, ushort port, Report rep)
{
    auto s = new Server(e.bin, format("%s/mqttd%s", e.dir, shards), port, shards.spread ~ ["--appendonly", "yes", "--mqtt-port", (port + 10).to!string]);
    scope (exit) s.stop();
    s.start(true).up;
    immutable p = cast(ushort)(port + 10);
    auto m = make(p, rep);
    foreach (when; ["killed", "killed after a rewrite", "stopped"])
    {
        if (when.endsWith("rewrite"))
        {
            ask(port, q("BGREWRITEAOF"));
            if (!eventually(() => ask(port, q("INFO", "persistence"))[0].s.canFind("aof_rewrite_in_progress:0")))
                rep.fail("the rewrite does not end");
        }
        if (!s.stop(when == "stopped" ? 15 : 9))
            rep.fail("it does not stop");
        m.here.cut();
        s.start().up;
        check(p, m, rep, when);
        if (!rep.ok)
            break;
        How keep = {keep: KEEP};
        m.here = new Mqtt(p, "here", keep);
    }
}

/// Killed at once: the session that was acknowledged is there, with its subscriptions; one that was ended is not.
private void atOnce(Env e, string shards, ushort port, Report rep)
{
    auto s = new Server(e.bin, format("%s/mqttk%s", e.dir, shards), port, shards.spread ~ ["--appendonly", "yes", "--mqtt-port", (port + 10).to!string]);
    scope (exit) s.stop();
    s.start(true).up;
    immutable p = cast(ushort)(port + 10);
    How keep = {keep: KEEP};
    foreach (i; 0 .. 6)
    {
        immutable name = format("now%d", i);
        auto c = new Mqtt(p, name, keep).sub("s/now", 1);
        if (i % 2)
            c.unsub("s/now");
        if (!s.stop(9))
            rep.fail("it does not stop");
        c.cut();
        s.start().up;
        auto d = new Mqtt(p, name, keep);
        rep.want(name ~ ", its session", d.present, true);
        auto a = new Mqtt(p, "pub");
        a.pub("s/now", "x", 1);
        if (i % 2 == 0)
            d.expect(1);
        d.ping();
        rep.want(name ~ ", its subscription", d.got.length, i % 2 ? 0 : 1);
        d.cut();
        new Mqtt(p, name).sub("s/other", 1); // (a clean start, without a session to keep)
        s.stop(9);
        s.start().up;
        d = new Mqtt(p, name, keep);
        rep.want(name ~ ", ended", d.present, false);
        d.bye();
        if (!rep.ok)
            return;
    }
}

private void raft(Env e, string shards, ushort port, Report rep)
{
    auto r = new Raft(e, "mqttr", port, shards, 3, "--appendonly", "yes", "--mqtt-port", "+10");
    scope (exit) r.stopAll();
    immutable lead = r.leader;
    auto m = make(cast(ushort)(r.nodes[lead].port + 10), rep);
    r.nodes[lead].stop();
    m.here.cut();
    check(cast(ushort)(r.nodes[r.leader(lead)].port + 10), m, rep, "leader killed");
}

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["1", "4", "raft1", "raft4", "1now", "4now"] ~ (e.bin.hasThreads ? ["T4", "raftT4", "T4now"] : null))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i);
        try
        {
            if (mode.startsWith("raft"))
                raft(e, mode[4 .. $], port, rep);
            else if (mode.endsWith("now"))
                atOnce(e, mode[0 .. $ - 3], port, rep);
            else
                alone(e, mode, port, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
