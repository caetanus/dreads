/// What a persistent MQTT session is owed comes when its client returns. [MODE,...]
///
/// QoS 1 and 2 messages not acknowledged go again, marked, in the order they went, with their
/// topic though they went under an alias; a PUBREL goes again; what was published while the client
/// was away comes after, all of it and in order, though it is more than the send window, with its
/// subscription identifier and what is left of its expiry. The same when the server was stopped
/// in between, 1 and 4 shards, or the raft leader was; and with --mqtt-durable-queue yes when it
/// was killed. INFO tells how much waits.
module checks.mqtt_queue;

import lib, mqtt, raw, threads;
import std.typecons : tuple;

private enum MANY = 2500; // (the window is 1024)
private enum KEEP = 1000; // seconds

private string[] nums(int a, int b) { return iota(a, b).map!(i => i.to!string).array; }

private Mqtt session(ushort p, string id, bool acks, ushort aliases = 0, ushort window = 0)
{
    How how = {keep: KEEP, acks: acks, aliases: aliases, window: window};
    return new Mqtt(p, id, how);
}

/// `meanwhile` gives the server's port again after what is to happen in between.
private void owed(ushort p, Report rep, ushort delegate() meanwhile)
{
    auto a = new Mqtt(p, "pub");
    auto c = session(p, "order", false, 10).sub("o/#", 1);
    a.pubs("o/x", nums(0, 60));
    c.expect(60);
    auto first = c.got.dup;
    rep.want("under an alias", tuple(first.length, first.count!(m => m.topic == "")), tuple(60, 59));
    if (!rep.ok)
        return;
    foreach (m; first[0 .. 10] ~ first[20 .. 30])
        c.ack(m.id);
    c.drop();
    a.pubs("o/x", nums(60, 60 + MANY));

    auto d = session(p, "half", false).sub("h/#", 2);
    a.pubs("h/x", nums(0, 6), 2);
    d.expect(6);
    auto six = d.got.dup;
    foreach (m; six[1 .. 4])
        d.send(0x50, be(m.id, 2));
    if (!d.waitFor(() => d.rels.length == 3))
        rep.fail("no PUBREL");
    d.drop();

    session(p, "props", false).sub("p/#", 1, 77).drop();
    a.pub("p/x", "long", 1, false, Prop(EXPIRY, "500"), Prop(USER, "k=v"));
    a.pub("p/x", "brief", 1, false, Prop(EXPIRY, "1"));
    immutable at = clock;
    a.pub("p/x", "last");

    auto f = session(p, "small", false, 0, 5).sub("s/#", 1);
    a.pubs("s/x", nums(0, 40)); // 5 on their way, 35 wait
    f.expect(5);
    f.waitFor(() => f.got.length > 5, 50.msecs); // (nothing is to come)
    rep.want("window of 5", f.got.length, 5);

    p = meanwhile();
    while (clock < at + 1.2) // ("brief" has had its time)
        sleep(20.msecs);

    c = session(p, "order", true, 10);
    rep.want("its session was there", c.present, true);
    c.expect(40 + MANY);
    c.ping();
    auto again = c.got.dup, went = first[10 .. 20] ~ first[30 .. $];
    auto left = went.map!(m => m.payload).array ~ nums(60, 60 + MANY);
    auto came = again.map!(m => m.payload).array;
    if (came != left)
    {
        immutable i = came.length < left.length && left.startsWith(came) ? came.length : mismatch(came, left)[0].length ? came.length - mismatch(came, left)[0].length : left.length;
        rep.fail(format("order: %d messages of %d, from the %dth on: %s", came.length, left.length, i, came[min(i, $) .. min(i + 10, $)]));
        return;
    }
    rep.want("marked and with a topic", again[0 .. 40].all!(m => m.dup && m.topic == "o/x"), true);
    rep.want("the same ids", again[0 .. 40].map!(m => m.id).array, went.map!(m => m.id).array);
    rep.want("those that waited", again[40 .. $].all!(m => !m.dup && m.topic == "o/x" && m.id > 0), true);
    c.drop();
    c = session(p, "order", true);
    a.cut();
    a = new Mqtt(p, "pub");
    a.pub("o/x", "mark");
    c.expect(1);
    rep.want("all acknowledged", c.got.map!(m => m.payload).array, ["mark"]);
    foreach (i; 0 .. 40) // back at once, through any shard: always the session as it is now
    {
        c.drop();
        immutable v = format("again %d", i);
        a.pub("o/x", v);
        c = session(p, "order", true);
        c.expect(1);
        c.waitFor(() => c.got.length > 1, 10.msecs); // (nothing is to come)
        rep.want(format("return %d", i), c.got.map!(m => m.topic ~ " " ~ m.payload).array, ["o/x " ~ v]);
        if (!rep.ok)
            return;
    }
    c.cut();

    d = session(p, "half", false);
    d.waitFor(() => d.got.length >= 3 && d.rels.length >= 3, 3.seconds);
    d.ping();
    rep.want("QoS 2 not received", d.got.map!(m => tuple(m.payload, m.id, m.dup)).array, (six[0 .. 1] ~ six[4 .. $]).map!(m => tuple(m.payload, m.id, true)).array);
    rep.want("PUBREL", d.rels, six[1 .. 4].map!(m => m.id).array);
    d.cut();

    auto e = session(p, "props", true);
    e.expect(2, 3.seconds);
    e.ping();
    rep.want("expired", e.got.map!(m => m.payload).array, ["long", "last"]);
    rep.want("subscription identifiers", e.got.map!(m => m.prop(SUBSCRIPTION)).array, ["77", "77"]);
    if (e.got.length)
    {
        immutable x = e.got[0].prop(EXPIRY);
        rep.want("what is left (" ~ x ~ ")", x.length && x.to!int >= 440 && x.to!int <= 499, true);
        rep.want("the publisher's property", e.got[0].prop(USER), "k=v");
    }
    e.cut();

    auto old = f;
    f = session(p, "small", false, 0, 5);
    f.expect(5);
    f.waitFor(() => f.got.length > 5, 50.msecs); // (nothing is to come)
    rep.want("still a window of 5", f.got.length, 5);
    f.ackAll();
    f.expect(40, 3.seconds);
    f.ping();
    rep.want("the rest", f.got.map!(m => m.payload).array, nums(0, 40));
    foreach (x; [f, old, a])
        x.cut();
}

/// INFO says how much waits for clients that are away or do not acknowledge, and that it is gone.
private void counted(ushort resp, ushort p, Report rep)
{
    import state : info;

    enum SIZE = 10_000, N = 30;
    auto c = new Client(resp);
    long waits() { return c.info("memory", "mem_mqtt_waiting").to!long; }
    rep.want("nothing waits", waits, 0);
    auto slow = session(p, "slow", false).sub("w/#", 1);
    session(p, "away", true).sub("w/#", 1).drop();
    auto a = new Mqtt(p, "feeds");
    a.pubs("w/x", iota(N).map!(i => "x".replicate(SIZE)).array);
    slow.expect(N);
    immutable n = waits; // (and the topics and headers)
    if (n < 2 * N * SIZE || n > 2 * N * (SIZE + 100))
        rep.fail(format("%d bytes wait, INFO says %d", 2 * N * SIZE, n));
    slow.ackAll();
    auto back = session(p, "away", true);
    back.expect(N);
    back.ping();
    if (!eventually(() => waits == 0, 3.seconds))
        rep.fail(format("all is acknowledged, INFO says %d bytes wait", waits));
    foreach (x; [slow, back, a])
        x.cut();
}

/// End it: with SIGKILL if `kills`, after `written` (what is owed is written on the server's own time, and nothing tells when).
private void end(Server s, bool kills, Duration written, Report rep)
{
    if (kills)
        sleep(written);
    immutable t = clock;
    if (!s.stop(kills ? 9 : 15) || clock - t > 3)
        rep.fail(format("stopping took %.1f s", clock - t));
}

private void alone(Env e, string mode, ushort port, Report rep)
{
    immutable kills = mode.endsWith("kill"), stops = mode.endsWith("stop");
    auto s = new Server(e.bin, format("%s/mqq%s", e.dir, mode), port, mode[0 .. mode[0] == 'T' ? 2 : 1].spread ~ ["--appendonly", "yes", "--mqtt-port",
            (port + 10).to!string] ~ (kills ? ["--mqtt-durable-queue", "yes"] : null));
    scope (exit) s.stop();
    s.start(true).up;
    if (!kills && !stops)
        counted(port, cast(ushort)(port + 10), rep);
    owed(cast(ushort)(port + 10), rep, {
        if (kills || stops)
        {
            end(s, kills, 400.msecs, rep); // (every 100 ms)
            s.start().up;
        }
        return cast(ushort)(port + 10);
    });
}

private void raft(Env e, string mode, ushort port, Report rep)
{
    import std.file : exists, rmdirRecurse;

    immutable kills = mode.endsWith("kill");
    // (in memory: it is killed 400 ms after, and a disk may take longer to write what is owed)
    e.dir = format("/dev/shm/dreads-mqttqueue-%d", port);
    scope (exit)
        if (e.dir.exists)
            e.dir.rmdirRecurse;
    auto r = new Raft(e, "mqq" ~ mode, port, "1", 3, ["--appendonly", "yes", "--mqtt-port", "+10"] ~ (kills ? ["--mqtt-durable-queue", "yes"] : null));
    scope (exit) r.stopAll();
    immutable lead = r.leader;
    owed(cast(ushort)(r.nodes[lead].port + 10), rep, {
        end(r.nodes[lead], kills, 400.msecs, rep);
        return cast(ushort)(r.nodes[r.leader(lead)].port + 10);
    });
}

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["1", "4", "1stop", "4stop", "1kill", "4kill", "raft", "raftkill"]
            ~ (e.bin.hasThreads ? ["T4", "T4stop", "T4kill"] : null))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i);
        try
        {
            if (mode.startsWith("raft"))
                raft(e, mode, port, rep);
            else
                alone(e, mode, port, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
