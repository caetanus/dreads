/// A persistent session whose client leaves and is back at once, through any shard, while others
/// publish to it without a pause: no QoS 1 or 2 message is lost, and none comes twice but marked as
/// a repetition. ARGS: how many returns (100).
module checks.mqtt_moves;

import lib, raw, threads, mqtt;
import std.range : enumerate, stride, take;
import vibe.core.core : runTask;

private enum PUBLISHERS = 3;

/// Arguments: how often they come back, and the modes.
int run(Env e)
{
    bool ok = true;
    foreach (mode; e.args.length > 1 ? e.args[1].split(",") : e.withThreads("4"))
        ok &= one(e, mode, e.args.length ? e.args[0].to!int : 100) == 0;
    return !ok;
}

private int one(Env e, string mode, int returns)
{
    auto rep = new Report;
    immutable port = cast(ushort)(e.port + 10);
    auto s = new Server(e.bin, e.dir ~ "/mqtt_moves" ~ mode, e.port, mode.spread ~ ["--mqtt-port", port.to!string]);
    scope (exit) s.stop();
    s.start(true).up;

    How how = {keep: 600};
    auto c = new Mqtt(port, "roams", how).sub("m/#", 2);
    bool over;
    int[PUBLISHERS] sent;
    Task[] tasks;
    void publisher(int k)
    {
        tasks ~= runTask(() nothrow {
            try
            {
                auto p = new Mqtt(port, format("pub%d", k));
                for (; !over; sent[k]++)
                    p.pub(format("m/%d", k), format("%d %05d", k, sent[k]), k == 0 ? 2 : 1);
                p.cut();
            }
            catch (Exception x)
                rep.fail("a publisher: " ~ x.msg);
        });
    }

    foreach (k; 0 .. PUBLISHERS)
        publisher(k);
    Msg[] got;
    int fresh;
    size_t[] ends; // of what each connection got, in `got`
    foreach (i; 0 .. returns)
    {
        if (!c.expect(5))
            rep.fail(format("connection %d gets no messages", i));
        // sometimes without a word, so that the old connection still seems alive
        if (i % 4 == 3)
            c.cut();
        else
            c.drop();
        got ~= c.got;
        ends ~= got.length;
        c = new Mqtt(port, "roams", how);
        fresh += !c.present;
    }
    over = true;
    foreach (t; tasks)
        t.join();
    auto p = new Mqtt(port, "last");
    p.pub("m/end", "end");
    if (!c.waitFor(() => c.got.any!(m => m.payload == "end")))
        rep.fail(format("the last message is not there after 10 s, %d others are", c.got.length));
    for (size_t n = size_t.max; n != c.got.length;) // (what is still sent on)
    {
        n = c.got.length;
        c.waitFor(() => false, 300.msecs);
    }
    got ~= c.got;

    int[string] first, again;
    foreach (m; got)
        if (m.dup)
            again[m.payload]++;
        else
            first[m.payload]++;
    string[] lost;
    foreach (k; 0 .. PUBLISHERS)
        lost ~= iota(sent[k]).map!(i => format("%d %05d", k, i)).filter!(x => x !in first && x !in again).array;
    rep.want("returns without the session", fresh, 0);
    foreach (k; 0 .. PUBLISHERS)
        rep.want(format("lost, QoS %d", k == 0 ? 2 : 1), lost.count!(l => l.startsWith(k.to!string)), 0);
    rep.want("twice, not marked", first.byPair.filter!(x => x.value > 1).map!(x => x.key).array.sort.array, string[].init);
    if (!rep.ok)
    {
        note(ask(e.port, q("INFO"))[0].s.splitter("\r\n").filter!(l => l.canFind("mqtt")).join(" "));
        string runs;
        int from = -1, prev = -2;
        foreach (l; lost.filter!(l => l.startsWith("1")).map!(l => l[2 .. $].to!int))
        {
            if (l != prev + 1)
            {
                if (from >= 0)
                    runs ~= format("%d-%d ", from, prev);
                from = l;
            }
            prev = l;
        }
        foreach (x; first.byPair.filter!(x => x.value > 1).map!(x => x.key).array.sort.take(400).stride(40))
            note(x ~ ": " ~ got.enumerate.filter!(g => g.value.payload == x).map!(g => format("connection %d (its %d of %d), id %d%s", ends.countUntil!(n => n > g.index),
                    g.index - (ends.filter!(n => n <= g.index).maxElement(0)), ends.filter!(n => n > g.index).minElement(got.length) - ends.filter!(n => n <= g.index).maxElement(0),
                    g.value.id, g.value.dup ? " dup" : "")).join("; "));
        note("lost of the second publisher: " ~ runs ~ format("%d-%d", from, prev));
    }
    if (!s.running)
        rep.fail("the server is dead");
    return rep.end(format("mqtt_moves, %d returns, %d messages", returns, sent[].sum));
}
