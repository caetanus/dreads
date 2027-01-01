/// What is in flight, or delayed, comes to its queue when its time is over: all of it, however much, in time
/// and not before, also after a kill -9; and while nothing is due it costs nothing. [MODE,...]
module checks.sqs_sweep;

import lib, raw, threads;
import checks.sqs_conformance : Sqs;
import raw : spread;
import std.file : readText;
import std.json;
import std.range : chunks;

private enum MANY = 2000, BIG = 2000;

/// What the server's threads have used, in seconds.
private double used(Server s)
{
    auto f = readText(format("/proc/%d/stat", s.id)).findSplitAfter(") ")[1].split;
    return (f[11].to!double + f[12].to!double) / 100;
}

private void check(Server s, ushort p, Report rep)
{
    auto c = new Sqs(p, rep, true);
    void fill(string url, size_t n, string text)
    {
        foreach (part; iota(n).chunks(10))
            c.ok("SendMessageBatch", JSONValue(["QueueUrl": JSONValue(url),
                    "Entries": JSONValue(part.map!(k => JSONValue(["Id": k.to!string, "MessageBody": text])).array)]));
    }
    JSONValue[] take(string url, size_t n, int away)
    {
        JSONValue[] r;
        while (r.length < n)
        {
            auto got = c.receive(url, away);
            if (got.length == 0)
                break;
            r ~= got;
        }
        return r;
    }
    string count(string url, string what = "") { return c.ok("GetQueueAttributes", JSONValue(["QueueUrl": url]))["Attributes"]["ApproximateNumberOfMessages" ~ what].str; }

    // much of it, for long
    immutable big = c.create("big");
    fill(big, BIG, "x".replicate(20_000));
    auto held = take(big, BIG, 600);
    rep.want("in flight", held.length, BIG);
    sleep(1200.msecs);
    immutable was = s.used;
    sleep(3.seconds);
    immutable share = (s.used - was) / 3;
    note(format("%d messages in flight, of 20 KB: %.1f%% of a core", BIG, share * 100));
    if (share > .05)
        rep.fail(format("%d messages in flight keep %.0f%% of a core busy", BIG, share * 100));

    // many at a time
    immutable many = c.create("many");
    fill(many, MANY, "y");
    immutable t = clock;
    rep.want("received", take(many, MANY, 4).length, MANY);
    immutable last = clock;
    if (last - t < 3.5)
        rep.want("back before the time", count(many), "0");
    eventually(() => count(many) == MANY.to!string, 30.seconds, 20.msecs);
    rep.want("back", [count(many), count(many, "NotVisible")], [MANY.to!string, "0"]);
    note(format("%d messages were back %.1f s after their time", MANY, clock - last - 4));
    if (clock - last > 4 + 3)
        rep.fail(format("%d messages were back %.1f s after their time", MANY, clock - last - 4));

    // the time is changed, both ways
    immutable few = c.create("few");
    foreach (x; ["sooner", "later", "gone", "as it was"])
        c.send(few, x);
    foreach (m; take(few, 4, 2))
    {
        immutable text = m["Body"].str;
        if (text == "gone")
            c.remove(few, m);
        else if (text != "as it was")
            c.ok("ChangeMessageVisibility", JSONValue(["QueueUrl": JSONValue(few), "ReceiptHandle": m["ReceiptHandle"],
                    "VisibilityTimeout": JSONValue(text == "sooner" ? 1 : 600)]));
    }
    c.send(few, "delayed", JSONValue(["DelaySeconds": 1]));
    c.send(few, "delayed for long", JSONValue(["DelaySeconds": 600]));
    string[] got;
    immutable since = clock;
    while (clock - since < 4)
    {
        got ~= c.receive(few, 600).map!(m => m["Body"].str).array;
        sleep(50.msecs);
    }
    rep.want("in time", got.sort.array, ["as it was", "delayed", "sooner"]);

    // a server that starts knows of no times
    immutable old = c.create("old");
    fill(old, 30, "z");
    rep.want("before the kill", take(old, 30, 3).length, 30);
    c.send(old, "delayed", JSONValue(["DelaySeconds": 3]));
    c.cut();
    s.stop();
    s.start().up;
    c = new Sqs(p, rep, true);
    scope (exit) c.cut();
    eventually(() => count(old) == "31", 7.seconds, 20.msecs);
    rep.want("after a restart", count(old), "31");
    rep.want("for long still, after it", [count(big, "NotVisible"), count(few, "Delayed")], [BIG.to!string, "1"]);
}

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : e.withThreads("1", "4"))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), p = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/sqssweep-%s", e.dir, mode), port, spread(mode) ~ ["--appendonly", "yes", "--sqs-port", p.to!string]);
        scope (exit) s.stop();
        s.start(true).up;
        try
            check(s, p, rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
