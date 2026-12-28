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
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["1", "4", "raft1", "raft4"])
    {
        auto rep = new Report;
        if (mode.startsWith("raft"))
        {
            try
                leaders(e, mode[4 .. $], cast(ushort)(e.port + 400 + 20 * i), rep);
            catch (Exception x)
                rep.fail(x.msg);
            ok &= rep.end(mode) == 0;
            continue;
        }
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
            crowd(p, { s.stop(); }, { s.start().up; return p; }, rep, fifo);
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}

/// The same with raft: the leader is killed, and another goes on.
private void leaders(Env e, string shards, ushort port, Report rep)
{
    // (in memory: when the disk makes us wait for seconds, what is in flight comes back, as it should)
    import std.file : exists, rmdirRecurse;

    e.dir = format("/dev/shm/dreads-sqslead-%d", port);
    scope (exit)
        if (e.dir.exists)
            e.dir.rmdirRecurse;
    foreach (fifo; [true, false])
    {
        auto r = new Raft(e, "sqslead", port, shards, 3, "--sqs-port", "+10");
        scope (exit) r.stopAll();
        int lead = r.leader;
        ushort at() { return cast(ushort)(r.nodes[lead].port + 10); }
        crowd(at, { r.nodes[lead].stop(); }, {
            immutable was = lead;
            lead = r.leader(was);
            r.nodes[was].start().up;
            return at;
        }, rep, fifo, true);
    }
}

/// `kill` the server at `p` that serves; `next`: where the one is that serves then.
private void crowd(ushort p, void delegate() kill, ushort delegate() next, Report rep, bool fifo, bool raft = false)
{
    enum GROUPS = 40;
    immutable away = raft ? 6 : 2; // seconds in flight (another leader takes a while)
    immutable EACH = raft ? 10 : fifo ? 20 : 100; // (it goes faster)
    auto c = new Sqs(p, rep, true);
    immutable url = fifo ? c.create("killed.fifo", ["FifoQueue": "true"]) : c.create("killed");
    foreach (k; 0 .. GROUPS * EACH)
        c.send(url, format("%d-%d", k % GROUPS, k / GROUPS), fifo ? JSONValue(["MessageGroupId": format("g%d", k % GROUPS)]) : JSONValue((JSONValue[string]).init));
    c.cut();
    bool[string] asked, gone; // to be deleted; deleted, as the server has said
    double[string] at;
    double all = double.infinity; // when the last was asked for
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
                    while (clock < until && gone.length < GROUPS * EACH && clock < all + 1)
                        foreach (m; x.receive(url, 1, away))
                        {
                            immutable b = m["Body"].str;
                            if (b in gone)
                                rep.fail(format("%s was deleted, and came back (%s, %.2f s after, %s)", b, fifo ? "FIFO" : "no FIFO", clock - at[b], killed));
                            asked[b] = true;
                            if (asked.length == GROUPS * EACH)
                                all = min(all, clock); // (one more second: does any come back?)
                            x.remove(url, m);
                            gone[b] = true;
                            at[b] = clock;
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
                if (raft)
                    eventually(() => gone.length >= before + 30 + 5 * round, 5.seconds, 1.msecs);
                else
                {
                        sleep(((fifo ? 40 : 15) + 7 * round).msecs);
                    eventually(() => gone.length > before, 3.seconds, 1.msecs); // (the machine may be busy)
                }
                kill();
            }
            catch (Exception)
            {
            }
        });
        work(iota(12).array, clock + 5, true);
        killer.join();
        if (gone.length <= before || gone.length >= GROUPS * EACH)
            rep.fail(format("killed %d times, %s: clients were not at it, %d were deleted before, %d now, of %d", round,
                    fifo ? "FIFO" : "no FIFO", before, gone.length, GROUPS * EACH));
        before = gone.length;
        p = next();
    }
    work(iota(12).array, clock + (raft ? 20 : 6), false);
    // (one whose deletion was asked for as the server died may be gone without a word)
    foreach (k; 0 .. GROUPS * EACH)
    {
        immutable b = format("%d-%d", k % GROUPS, k / GROUPS);
        if (b !in gone && b !in asked)
            rep.fail(format("%s never came (%s)", b, fifo ? "FIFO" : "no FIFO"));
    }
}
