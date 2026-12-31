/// The other protocols under raft: what AMQP, Kafka and SQS confirmed is on the next leader when
/// this one is killed amid the writes; without a majority nothing is confirmed; a consumer of an
/// empty queue does not write to the log; a follower serves none. [SHARDS,...]
///
/// Ports: PORT..+2, +100 raft, +10 AMQP, +20 MQTT, +30 Kafka, +40 SQS; 200 apart for each count.
module checks.raft_skins;

import threads : hasThreads;
import lib, amqp, kafkav2, sqs;
import core.sys.posix.signal : SIGCONT, SIGSTOP;
import std.file : exists, mkdirRecurse, rmdirRecurse;
import std.json : JSONValue;

private enum NAMES = ["AMQP", "Kafka", "SQS"];
private enum MANY = 60; // confirmed of each, before something is done to the servers

/// What was confirmed, by protocol.
private alias Sets = bool[string][3];

private size_t[3] counts(ref Sets s) { return [s[0].length, s[1].length, s[2].length]; }

/// What the writers share.
private final class Load
{
    Sets done;
    bool stop;
}

private ushort at(ushort port, int offset) { return cast(ushort)(port + offset); }

private JSONValue url(ushort port, string action = "CreateQueue")
{
    return sqs.sqs(at(port, 40), action, JSONValue(["QueueName": "s"]))["QueueUrl"];
}

/// Two writers of each protocol, until told to stop or the server goes.
private Task[] writers(ushort port, string tag, Load l)
{
    void delegate(string)[] kinds = [
        (string tag) {
            auto a = new Amqp(at(port, 10));
            a.queue("q");
            a.confirms();
            for (int i; !l.stop; i++)
            {
                immutable m = format("%s%d", tag, i);
                if (a.publish("", "q", m) == "ok")
                    l.done[0][m] = true;
            }
            a.bye();
        },
        (string tag) {
            auto k = new Kafka(at(port, 30));
            scope (exit) k.close();
            k.partitions("t");
            for (int i; !l.stop; i++)
            {
                auto ms = iota(20).map!(j => format("%s%d-%d", tag, i, j)).array;
                k.produce("t", 0, ms);
                foreach (m; ms)
                    l.done[1][m] = true;
            }
        },
        (string tag) {
            auto u = url(port);
            for (int i; !l.stop; i++)
            {
                immutable m = format("%s%d", tag, i);
                if ("MessageId" in sqs.sqs(at(port, 40), "SendMessage", JSONValue(["QueueUrl": u, "MessageBody": JSONValue(m)])))
                    l.done[2][m] = true;
            }
        }
    ];
    Task[] ts;
    foreach (f; kinds)
        foreach (n; 0 .. 2)
            (void delegate(string) f, int n) {
                ts ~= guard(new Report, () => f(format("%s%d.", tag, n))); // (it may fail: the server is killed)
            }(f, n);
    return ts;
}

private void idle(Raft r, int lead, Report rep)
{
    auto a = new Amqp(at(r.nodes[lead].port, 10));
    a.queue("q");
    a.consume("q", 0);
    string log() { return ask(r.nodes[lead].port, q("RAFT", "STATUS"))[0].a.filter!(x => x.type == ':').map!(x => x.s).join(" "); }

    string was;
    eventually({ // (what the declaration wrote is done with)
        immutable old = was;
        was = log;
        return was == old;
    }, 5.seconds, 100.msecs);
    sleep(700.msecs); // (nothing is to happen)
    rep.want("the log after a while of an idle consumer", log, was);
    a.bye();
}

private void follower(ushort port, Report rep)
{
    void refused(string name, void delegate() f)
    {
        try
            f();
        catch (Exception)
            return;
        rep.fail("a follower serves " ~ name);
    }

    refused("AMQP", { (new Amqp(at(port, 10), 300.msecs)).queue("q"); });
    refused("SQS", { sqs.sqs(at(port, 40), "ListQueues", JSONValue.emptyObject); });
}

/// All that is there.
private Sets everything(ushort port, Report rep)
{
    Sets got;
    auto a = new Amqp(at(port, 10));
    immutable n = a.queue("q");
    a.consume("q", 500);
    for (size_t seen; seen < n; seen = a.got.length)
    {
        if (!a.expect(seen + 1))
        {
            rep.fail(format("AMQP: %d of %d messages come", seen, n));
            break;
        }
        a.ack(a.got[$ - 1].tag, true);
    }
    foreach (m; a.got)
        got[0][m.body_] = true;
    a.sync();
    a.bye();
    rep.want("AMQP messages left after all were taken", (new Amqp(at(port, 10))).queue("q"), 0);

    auto k = new Kafka(at(port, 30));
    rep.want("partitions of the topic", k.partitions("t") > 0, true);
    for (long from;;)
    {
        auto b = k.fetch("t", 0, from);
        foreach (v; b.values)
            got[1][v] = true;
        from += b.values.length;
        if (from >= b.end || !b.values.length)
            break;
    }
    k.close();

    auto u = url(port, "GetQueueUrl");
    for (;;)
    {
        auto r = sqs.sqs(at(port, 40), "ReceiveMessage", JSONValue(["QueueUrl": u, "MaxNumberOfMessages": JSONValue(10), "VisibilityTimeout": JSONValue(600)]));
        if ("Messages" !in r || !r["Messages"].array.length)
            break;
        foreach (m; r["Messages"].array)
            got[2][m["Body"].str] = true;
    }
    return got;
}

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    auto l = new Load;
    auto r = new Raft(e, "rsk", port, sh, 3, "--amqp-port", "+10", "--mqtt-port", "+20", "--kafka-port", "+30", "--sqs-port", "+40");
    scope (exit) r.stopAll();
    try
    {
        immutable lead = r.leader;
        idle(r, lead, rep);
        follower(r.nodes[(lead + 1) % 3].port, rep);

        auto ts = writers(r.nodes[lead].port, "a", l);
        if (!eventually(() => counts(l.done)[].minElement >= MANY))
            rep.fail(format("the writers do not get on: %s confirmed", counts(l.done)));
        auto others = [(lead + 1) % 3, (lead + 2) % 3];
        foreach (i; others)
            r.nodes[i].signal(SIGSTOP);
        sleep(200.msecs); // (what was under way)
        auto n = counts(l.done);
        sleep(800.msecs); // (nothing is to happen)
        rep.want("confirmed without a majority", counts(l.done), n);
        foreach (i; others)
            r.nodes[i].signal(SIGCONT);
        eventually(() => iota(3).all!(i => l.done[i].length > n[i]), 1.seconds); // (or another leader is elected)
        r.nodes[lead].stop();
        foreach (t; ts)
            t.join();
        immutable first = counts(l.done);

        immutable now = r.nodes[r.leader(lead)].port;
        ts = writers(now, "b", l);
        if (!eventually(() => iota(3).all!(i => l.done[i].length >= first[i] + MANY / 3)))
            rep.fail(format("the next leader does not take writes: %s confirmed, %s before", counts(l.done), first));
        l.stop = true;
        foreach (t; ts)
            t.join();
        auto got = everything(now, rep);
        foreach (i, name; NAMES)
        {
            auto lost = l.done[i].keys.filter!(m => m !in got[i]).array.sort.array;
            if (lost.length)
                rep.fail(format("%s: %d confirmed (%d by the first leader), %d of them gone: %s", name, l.done[i].length, first[i], lost.length, lost[0 .. min($, 3)]));
        }
        foreach (i; others)
            if (!r.nodes[i].running)
                rep.fail("a node died");
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s shard(s), confirmed by %-(%s, %): %s", sh, NAMES, counts(l.done))) == 0;
}

int run(Env e)
{
    // In memory: the servers are killed, the machine is not, and a disk that others use takes the writers' time.
    if ("/dev/shm".exists)
        e.dir = format("/dev/shm/dreads-rskins-%d", e.port);
    scope (exit)
        if (e.dir.startsWith("/dev/shm/") && e.dir.exists)
            e.dir.rmdirRecurse;
    e.dir.mkdirRecurse;
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        ok &= one(e, s, cast(ushort)(e.port + 200 * i));
    return !ok;
}
