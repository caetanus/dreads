/// The leader freezes under load (a stuck disk, a paused machine): another takes over. [SHARDS,...]
///
/// 3 nodes, clients sending deep pipelines of SETs to the leader. It is stopped (SIGSTOP) until
/// another leads and takes writes, then goes on; four times, whoever leads. The last time what
/// it had sent is lost (the others are killed and come back) and they drop the log it missed:
/// it returns from a snapshot. Every command sent gets a reply, OK or an error; no write
/// answered with OK is lost; the three nodes end up the same, and still take writes.
module checks.raft_failover;

import threads : hasThreads;
import lib;
import core.atomic;
import core.sys.posix.signal : SIGCONT, SIGSTOP;
import std.file : exists, getSize, mkdirRecurse, rmdirRecurse, timeLastModified;
import std.path : buildPath;

private enum CONNS = 40, DEPTH = 200, KEYS = 64;

/// The last number of each key that was answered with OK, and what a client has sent.
private struct Sent
{
    long[KEYS] acked = -1;
    shared int batches;
}

private void client(Raft r, int lead, int n, int turn, ref Sent s, Report rep)
{
    auto c = new Client(r.nodes[lead].port, 45.seconds); // (the leader may be frozen for long)
    int got;
    try
        for (long i = turn * 100_000_000L;; i += DEPTH)
        {
            got = 0;
            c.post(iota(i, i + DEPTH).map!(x => q("SET", format("fo%d:%d", n, x % KEYS), x)).array);
            bool failed;
            foreach (x; i .. i + DEPTH)
            {
                auto a = c.read();
                got++;
                if (a == "OK")
                    s.acked[x % KEYS] = x;
                else
                    failed = true;
            }
            atomicOp!"+="(s.batches, 1);
            if (failed)
                return;
        }
    catch (Exception e)
        rep.fail(format("client %d: %d of %d replies, then %s", n, got, DEPTH, e.msg));
}

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    auto sent = new Sent[CONNS];
    double[] waits;
    double longest = 0;
    Raft.usual = true;
    auto r = new Raft(e, "rfail", port, sh);
    scope (exit) r.stopAll();
    try
        foreach (turn; 0 .. 4)
        {
            immutable lead = r.leader;
            auto old = r.nodes[lead];
            auto others = iota(3).filter!(i => i != lead).array;
            auto before = sent.map!(s => atomicLoad(s.batches)).array;
            Task[] ts;
            foreach (n; 0 .. CONNS)
                (int n) { ts ~= guard(rep, () => client(r, lead, n, turn, sent[n], rep)); }(n);
            if (!eventually(() => iota(CONNS).all!(n => atomicLoad(sent[n].batches) >= before[n] + 5)))
                rep.fail(format("turn %d: some client does not get on", turn));
            immutable t0 = clock;
            if (turn == 3) // what comes now is in the leader's log only
            {
                foreach (i; others)
                    r.nodes[i].signal(SIGSTOP);
                immutable log = old.dir.buildPath("dreads.aof.raft.raftlog"), size = log.getSize;
                eventually(() => log.getSize > size, 2.seconds);
            }
            old.signal(SIGSTOP);
            int next;
            {
                scope (exit) old.signal(SIGCONT);
                if (turn == 3)
                    foreach (i; others)
                    {
                        r.nodes[i].stop();
                        r.nodes[i].start();
                    }
                next = r.leader(lead, 8.seconds);
                waits ~= clock - t0;
                auto c = r.client(next);
                if (turn == 3) // until both have dropped the log the old leader needs
                {
                    foreach (_; 0 .. 20)
                        c.many(iota(1000).map!(_ => q("SET", "small", 1)).array);
                    auto snaps = others.map!(i => r.nodes[i].dir.buildPath("dreads.aof.raft.raftsnap")).array;
                    long[] was = snaps.map!(f => f.exists ? f.timeLastModified.stdTime : 0).array;
                    auto big = 'x'.repeat(100_000).array.idup;
                    if (!eventually({
                            c.many(iota(100).map!(i => q("SET", format("big%d", i), big)).array);
                            return iota(2).all!(k => snaps[k].exists && snaps[k].timeLastModified.stdTime != was[k]);
                        }, 20.seconds))
                        rep.fail("no snapshot on the nodes that went on");
                }
                sleep(300.msecs); // (it is to be some terms and many heartbeats behind)
            }
            longest = max(longest, clock - t0);
            immutable end = clock + 10;
            immutable waiting = eventually(() => ts.all!(t => !t.running), 10.seconds) ? 0 : ts.count!(t => t.running);
            if (waiting)
            {
                rep.fail(format("turn %d: %d clients still waiting 10 s after it went on", turn, waiting));
                r.stopAll(); // (lets them go)
                break;
            }
            string[][] want;
            foreach (n; 0 .. CONNS)
                foreach (j; 0 .. KEYS)
                    want ~= q("GET", format("fo%d:%d", n, j));
            r.level;
            auto vals = iota(3).map!(p => r.client(p).many(want).map!(v => v.nil ? -1 : v.num).array).array;
            foreach (p; 0 .. 3)
            {
                rep.want(format("turn %d, node %d: keys that differ from node 0", turn, p), iota(want.length).count!(k => vals[p][k] != vals[0][k]), 0);
                rep.want(format("turn %d, %s: keys older than their last OK", turn, p == lead ? "old leader" : p == next ? "new leader" : "follower"),
                        iota(want.length).count!(k => vals[p][k] < sent[k / KEYS].acked[k % KEYS]), 0);
            }
            if (!rep.ok)
                break;
        }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s shard(s), new leader after %(%.1f %) s, frozen at most %.1f s", sh, waits, longest)) == 0;
}

int run(Env e)
{
    // In memory: some hundred MB are to be written in time, and the disk may be busy with what others write.
    if ("/dev/shm".exists)
        e.dir = format("/dev/shm/dreads-failover-%d", e.port);
    scope (exit)
        if (e.dir.startsWith("/dev/shm/") && e.dir.exists)
            e.dir.rmdirRecurse;
    e.dir.mkdirRecurse;
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null)) // one after the other: they measure time
        ok &= one(e, s, cast(ushort)(e.port + 10 * i));
    return !ok;
}
