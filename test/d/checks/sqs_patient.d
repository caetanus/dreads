/// Who waits (WaitTimeSeconds) at a FIFO queue all of whose groups are taken holds up nobody, and costs
/// nothing; what frees a group, or brings a message of another one, is noticed at once. Also in a server
/// that has no port of another protocol. [MODE,...]
module checks.sqs_patient;

import lib, raw, threads;
import checks.sqs_conformance : Sqs;
import raw : spread;
import std.file : readText;
import std.json;

private enum QUEUES = 8; // (of different shards)

private double used(Server s)
{
    auto f = readText(format("/proc/%d/stat", s.id)).findSplitAfter(") ")[1].split;
    return (f[11].to!double + f[12].to!double) / 100;
}

private void check(Server s, ushort port, ushort p, Report rep)
{
    auto c = new Sqs(p, rep, true);
    scope (exit) c.cut();
    void add(string url, string text, string group)
    {
        c.send(url, text, JSONValue(["MessageGroupId": group, "MessageDeduplicationId": text]));
    }
    string[] wait(string url, int secs)
    {
        auto w = new Sqs(p, rep);
        auto r = w.ok("ReceiveMessage", JSONValue(["QueueUrl": JSONValue(url), "WaitTimeSeconds": JSONValue(secs), "VisibilityTimeout": JSONValue(600)]));
        return "Messages" in r ? r["Messages"].array.map!(m => m["Body"].str).array : null;
    }

    string[] urls;
    JSONValue[] first;
    foreach (i; 0 .. QUEUES)
    {
        urls ~= c.create(format("patient%d.fifo", i), ["FifoQueue": "true"]);
        add(urls[i], "a", "g");
        add(urls[i], "b", "g");
        first ~= c.receive(urls[i], 600);
        rep.want("the first of the group", first[i]["Body"].str, "a");
    }

    // nothing comes
    double slowest = 0;
    immutable was = s.used, t = clock;
    void delegate()[] all;
    foreach (u; urls)
        (string u) { all ~= { rep.want("nothing of a group that is taken", wait(u, 2), string[].init); }; }(u);
    all ~= {
        auto r = new Client(port);
        scope (exit) r.close();
        while (clock - t < 1.8)
        {
            immutable at = clock;
            r("PING");
            slowest = max(slowest, clock - at);
            sleep(20.msecs);
        }
    };
    together(rep, all);
    immutable busy = (s.used - was) / (clock - t);
    note(format("PING took %.0f ms at most, %.0f%% of a core", slowest * 1000, busy * 100));
    if (slowest > .3)
        rep.fail(format("PING took %.2f s while others waited", slowest));
    if (busy > .4)
        rep.fail(format("%d that wait use %.0f%% of a core", QUEUES, busy * 100));

    // something does
    foreach (i, u; urls[0 .. 4])
    {
        double at;
        string[] got;
        double came;
        together(rep, { got = wait(u, 5); came = clock; }, {
            sleep(300.msecs);
            auto o = new Sqs(p, rep);
            at = clock;
            if (i % 2)
                o.remove(u, first[i]);
            else
                o.send(u, "c", JSONValue(["MessageGroupId": "h", "MessageDeduplicationId": "c"]));
        });
        rep.want("waited for", got, [i % 2 ? "b" : "c"]);
        if (came - at > .1)
            rep.fail(format("it came %.2f s after its group was free", came - at));
    }
    rep.want("an empty queue", wait(c.create("empty"), 1), string[].init);
    rep.want("it is up", ask(port, q("PING"))[0].toString, "PONG");
}

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : e.withThreads("1", "4"))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), p = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/sqspatient-%s", e.dir, mode), port, spread(mode) ~ ["--sqs-port", p.to!string]);
        scope (exit) s.stop();
        s.start(true).up;
        guard(rep, { check(s, port, p, rep); }).join();
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
