/// A message older than the MessageRetentionPeriod of its queue is gone: nobody receives it, and it
/// is not counted. Where that was never set, nothing goes. (The least a client may set is 60 s: here
/// it is written below the skin.) [MODE,...]
module checks.sqs_retention;

import lib, raw, threads;
import checks.sqs_conformance : Sqs;
import raw : spread;
import std.json;

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : e.withThreads("1", "4"))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), p = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/sqsold-%s", e.dir, mode), port, spread(mode) ~ ["--sqs-port", p.to!string, "--test-skins-in-reach", "yes", "--sqs-db", "5"]);
        scope (exit) s.stop();
        s.start(true).up;
        auto c = new Sqs(p, rep, true);
        scope (exit) c.cut();
        string[] urls;
        foreach (k; 0 .. 6)
        {
            immutable fifo = k % 2 == 1;
            urls ~= c.create(format("old%d%s", k, fifo ? ".fifo" : ""), fifo ? ["FifoQueue": "true"] : null);
            foreach (m; 0 .. 150)
                c.send(urls[k], "old", fifo ? JSONValue(["MessageGroupId": format("%d", m % 3)]) : JSONValue((JSONValue[string]).init));
            if (k < 4)
                ask(port, q("SELECT", 5), q("HSET", format("sqs.at.old%d%s", k, fifo ? ".fifo" : ""), "MessageRetentionPeriod", k < 2 ? 1 : 100));
        }
        string count(size_t k) { return c.ok("GetQueueAttributes", JSONValue(["QueueUrl": urls[k]]))["Attributes"]["ApproximateNumberOfMessages"].str; }
        sleep(1100.msecs);
        foreach (k; 0 .. 2)
        {
            c.send(urls[k], "new", k == 1 ? JSONValue(["MessageGroupId": "0"]) : JSONValue((JSONValue[string]).init));
            auto got = c.receive(urls[k], 600);
            if (got.any!(m => m["Body"].str != "new"))
                rep.fail("an old message was received");
            if (got.length == 0)
            {
                eventually({ got = c.receive(urls[k], 600); return got.length > 0; }, 3.seconds);
                rep.want("the new one", got.map!(m => m["Body"].str).array, ["new"]);
            }
            eventually(() => count(k) == "0", 3.seconds);
            rep.want("old ones left", count(k), "0");
        }
        foreach (k; 2 .. 6)
            rep.want(k < 4 ? "not old enough" : "never set", count(k), "150");
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
