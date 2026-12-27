/// What a server has answered to an SQS client is in its log: a kill -9 at once does not lose a
/// message that was sent, nor bring back one that was deleted; and what was being received at that moment
/// is received again, no group of a FIFO queue stays taken. [MODE,...]
module checks.sqs_confirmed;

import lib;
import checks.sqs_conformance : Sqs;
import raw : spread;
import std.json;
import vibe.core.core : runTask;

private enum N = 200;
private enum ROUNDS = 3;

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), p = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/sqsconf-%s", e.dir, mode), port, spread(mode) ~ ["--appendonly", "yes", "--sqs-port", p.to!string]);
        scope (exit) s.stop();
        s.start(true).up;
        string url;
        foreach (round; 1 .. ROUNDS + 1)
        {
            auto c = new Sqs(p, rep);
            url = c.create("told");
            foreach (k; 0 .. N)
                c.send(url, format("%d-%d", round, k));
            auto got = c.receive(url, 600); // (they are of the first round: the oldest)
            foreach (m; got)
                c.remove(url, m);
            rep.want("received", got.length, 10);
            s.stop();
            s.start().up;
            c = new Sqs(p, rep);
            auto a = c.ok("GetQueueAttributes", JSONValue(["QueueUrl": url]))["Attributes"];
            rep.want(format("killed %d times: there", round), a["ApproximateNumberOfMessages"].str, format("%d", (N - 10) * round));
            rep.want(format("killed %d times: in flight", round), a["ApproximateNumberOfMessagesNotVisible"].str, "0");
        }
        foreach (fifo; [true, false])
            crowd(s, p, rep, fifo);
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}

private void crowd(Server s, ushort p, Report rep, bool fifo)
{
    enum GROUPS = 40;
    immutable EACH = fifo ? 20 : 100; // (it goes faster)
    auto c = new Sqs(p, rep, true);
    immutable url = fifo ? c.create("killed.fifo", ["FifoQueue": "true"]) : c.create("killed");
    foreach (k; 0 .. GROUPS * EACH)
        c.send(url, format("%d-%d", k % GROUPS, k / GROUPS), fifo ? JSONValue(["MessageGroupId": format("g%d", k % GROUPS)]) : JSONValue((JSONValue[string]).init));
    c.cut();
    bool[string] asked, gone; // to be deleted; deleted, as the server has said
    size_t before;
    void work(int[] who, double until, bool killed) // receive and delete
    {
        void delegate()[] jobs;
        foreach (_; who)
            jobs ~= {
                try
                {
                    auto x = new Sqs(p, rep, true);
                    scope (exit) x.cut();
                    while (clock < until && gone.length < GROUPS * EACH)
                        foreach (m; x.receive(url, 1, 2))
                        {
                            immutable b = m["Body"].str;
                            if (b in gone)
                                rep.fail(format("%s was deleted, and came back (%s)", b, fifo ? "FIFO" : "no FIFO"));
                            asked[b] = true;
                            x.remove(url, m);
                            gone[b] = true;
                        }
                }
                catch (Exception e)
                    if (!killed)
                        rep.fail("a client: " ~ e.msg);
            };
        together(rep, jobs);
    }

    foreach (round; 0 .. 4)
    {
        auto killer = runTask(() nothrow {
            try
            {
                sleep(((fifo ? 40 : 15) + 7 * round).msecs);
                s.stop();
            }
            catch (Exception)
            {
            }
        });
        work(iota(12).array, clock + 5, true);
        killer.join();
        rep.want("clients were at it when it was killed", gone.length > before && gone.length < GROUPS * EACH, true);
        before = gone.length;
        s.start().up;
    }
    work(iota(12).array, clock + 6, false);
    // (one whose deletion was asked for as the server died may be gone without a word)
    foreach (k; 0 .. GROUPS * EACH)
    {
        immutable b = format("%d-%d", k % GROUPS, k / GROUPS);
        if (b !in gone && b !in asked)
            rep.fail(format("%s never came (%s)", b, fifo ? "FIFO" : "no FIFO"));
    }
}
