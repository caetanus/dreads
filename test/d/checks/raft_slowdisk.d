/// The leader's disk stops answering: for a moment nobody notices, for long another leads. [SHARDS,...]
///
/// 3 nodes under writes; the fdatasync of one waits as long as a file exists (LD_PRELOAD). 2.5 s:
/// the leader and its term stay, and what the followers have on disk is committed. For good:
/// another takes over, takes writes, and all end up the same. No write answered with OK is lost.
module checks.raft_slowdisk;

import threads : hasThreads;
import lib;
import std.file : exists, mkdirRecurse, remove, write;
import std.path : buildPath;
import std.process : execute;

private enum KEYS = 8;
private enum shim = q{
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
int fdatasync(int fd) {
    static int (*real)(int);
    char f[512];
    snprintf(f, sizeof f, "%s.%s", getenv("STUCK"), getenv("NODE"));
    while (access(f, F_OK) == 0) usleep(2000);
    if (!real) real = (int (*)(int)) dlsym(RTLD_NEXT, "fdatasync");
    return real(fd);
}
};

private bool one(Env e, string sh, ushort port, string so)
{
    auto rep = new Report;
    long[KEYS] acked;
    double slow = 0, took = 0;
    immutable stuck = e.dir.buildPath(format("rdiskd-%d", port));
    foreach (i; 0 .. 3)
        if (format("%s.%d", stuck, i).exists)
            remove(format("%s.%d", stuck, i));
    Raft.usual = true;
    auto r = new Raft(e, "rdisk", port, sh, i => ["LD_PRELOAD": so, "STUCK": stuck, "NODE": i.to!string]);
    scope (exit)
    {
        r.stopAll();
        foreach (i; 0 .. 3)
            if (format("%s.%d", stuck, i).exists)
                remove(format("%s.%d", stuck, i));
    }
    try
    {
        immutable lead = r.leader;
        immutable flag = format("%s.%d", stuck, lead);
        bool stop;
        Task[] ts;
        void writes()
        {
            stop = false;
            ts = null;
            foreach (n; 0 .. KEYS)
                (int n) {
                    ts ~= guard(rep, {
                        auto c = new Client(r.nodes[lead].port, 40.seconds);
                        while (!stop)
                        {
                            immutable t = clock;
                            auto a = c("SET", format("k%d", n), acked[n] + 1);
                            slow = max(slow, clock - t);
                            if (a != "OK")
                                return;
                            acked[n]++;
                        }
                    });
                }(n);
            immutable had = acked[].sum;
            if (!eventually(() => acked[].sum > had + 200))
                rep.fail("the writes do not get on");
        }

        void same(string what)
        {
            r.level;
            auto got = iota(3).map!(i => ask(r.nodes[i].port, iota(KEYS).map!(n => q("GET", format("k%d", n))).array).map!(a => a.nil ? 0 : a.num).array).array;
            if (got[0] != got[1] || got[0] != got[2] || iota(KEYS).any!(n => got[0][n] < acked[n]))
                rep.fail(format("%s: acked %s, nodes have %s", what, acked, got));
        }

        writes();
        auto sees = iota(3).map!(i => r.client(i)).array;
        bool[int] who;
        double answer = 0;
        void ledBy()
        {
            foreach (int i, c; sees)
            {
                immutable t = clock;
                if (c("RAFT", "STATUS").a[1] == "leader")
                    who[i] = true;
                answer = max(answer, clock - t);
            }
        }

        write(flag, "");
        for (immutable end = clock + 2.5; clock < end; sleep(20.msecs))
            ledBy();
        remove(flag);
        if (answer > .5)
            rep.fail(format("a short stop: a node took %.1f s to answer", answer));
        immutable had = acked[].sum;
        if (!eventually(() => acked[].sum > had + 200))
            rep.fail("a short stop: no writes after it");
        ledBy();
        rep.want("a short stop: who led", who.keys, [cast(int) lead]);
        stop = true;
        foreach (t; ts)
            t.join();
        same("a short stop");

        writes();
        write(flag, "");
        immutable t0 = clock;
        int next = -1;
        eventually({
            foreach (int i, c; sees)
                if (i != lead && c("RAFT", "STATUS").a[1] == "leader")
                    next = i;
            return next >= 0;
        }, 15.seconds);
        took = clock - t0;
        if (next < 0)
            rep.fail("stuck for good: nobody took over");
        else
            rep.want("a write to the new leader", r.client(next)("SET", "after", 1).toString, "OK");
        remove(flag);
        stop = true;
        if (!eventually(() => ts.all!(t => !t.running), 40.seconds))
            rep.fail("a client was never answered");
        same("stuck for good");
        if (!r.nodes.all!(n => n.running))
            rep.fail("a node died");
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s shard(s), %d writes, slowest %.1f s; another leads after %.1f s", sh, acked[].sum, slow, took)) == 0;
}

int run(Env e)
{
    e.dir.mkdirRecurse;
    immutable src = e.dir.buildPath("stuck-d.c"), so = e.dir.buildPath("stuck-d.so");
    write(src, shim);
    auto cc = execute(["cc", "-shared", "-fPIC", "-o", so, src, "-ldl"]);
    if (cc.status)
        throw new Exception("the stuck fdatasync does not compile: " ~ cc.output);
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        ok &= one(e, s, cast(ushort)(e.port + 10 * i), so);
    return !ok;
}
