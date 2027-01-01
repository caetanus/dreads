/// A slow disk does not keep the nodes from electing a leader. [SHARDS,...]
///
/// 3 nodes whose every fsync and fdatasync takes 0.3 s (LD_PRELOAD). The leader is killed and
/// comes back, a few times: another leads soon, and a node syncs its vote about once for each
/// term (it was three times, and the elections timed out waiting for each other). A failed sync
/// of the vote stops the node: it may not vote twice.
module checks.raft_election;

import threads : hasThreads;
import lib;
import std.file : exists, getSize, mkdirRecurse, read, remove, rmdirRecurse, write;
import std.path : buildPath;
import std.process : execute;

private enum ROUNDS = 4, LIMIT = 15.0;
private enum shim = q{
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <sys/prctl.h>
#include <unistd.h>
static int slow(const char *name, int fd) {
    char p[64], f[512], count[600];
    const char *bad = getenv("BAD_FILE");
    snprintf(p, sizeof p, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(p, f, sizeof f - 1);
    f[n > 0 ? n : 0] = 0;
    if (strstr(f, "raftmeta")) {
        if (access(bad, F_OK) == 0) {
            prctl(PR_SET_DUMPABLE, 0); /* it is to stop now: a dump takes up to 10 s on a busy disk */
            errno = EIO; return -1;
        }
        snprintf(count, sizeof count, "%.*s/syncs", (int)(strrchr(f, '/') - f), f);
        FILE *c = fopen(count, "a");
        fputc('.', c), fclose(c);
    }
    usleep(300000);
    return ((int (*)(int)) dlsym(RTLD_NEXT, name))(fd);
}
int fsync(int fd) { return slow("fsync", fd); }
int fdatasync(int fd) { return slow("fdatasync", fd); }
};

private bool one(Env e, string sh, ushort port, string so)
{
    auto rep = new Report;
    double[] took;
    ulong syncs, last;
    immutable flag = e.dir.buildPath(format("relec-%d.bad", port));
    if (flag.exists)
        flag.remove;
    Raft.usual = true;
    auto r = new Raft(e, "relec", port, sh, ["LD_PRELOAD": so, "BAD_FILE": flag]);
    scope (exit) r.stopAll();
    ulong term(int i) { return *cast(ulong*)(cast(ubyte[]) read(r.nodes[i].dir.buildPath("dreads.aof.raft.raftmeta"), 8)).ptr; }

    try
    {
        int lead = r.leader(-1, 40.seconds);
        foreach (turn; 0 .. ROUNDS)
        {
            immutable gone = lead, t = clock;
            r.nodes[gone].stop();
            lead = r.leader(gone, 40.seconds);
            took ~= clock - t;
            rep.want(format("turn %d: a write to the new leader", turn), r.client(lead)("SET", "k", turn).toString, "OK");
            r.nodes[gone].start();
            // it is back when it has what was written without it
            if (!eventually(() => ask(r.nodes[gone].port, q("GET", "k"))[0] == turn.to!string, 20.seconds))
                rep.fail(format("turn %d: the old leader does not come back", turn));
        }
        if (took.maxElement > LIMIT)
            rep.fail(format("a new leader took up to %.1f s", took.maxElement));
        syncs = iota(3).map!(i => r.nodes[i].dir.buildPath("syncs").getSize).sum;
        last = term(lead);
        if (syncs > 1.5 * 3 * last)
            rep.fail(format("%d syncs of the vote in %d terms", syncs, last));
        // the vote cannot be written: a node that goes on could vote for two in one term
        write(flag, "");
        immutable gone = r.leader(-1, 40.seconds);
        r.nodes[gone].stop();
        if (!eventually(() => iota(3).any!(i => i != gone && !r.nodes[i].running)))
            rep.fail("votes that cannot be written are given all the same");
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s shard(s), new leader after %(%.1f %) s, %d syncs of the vote in %d terms", sh, took, syncs, last)) == 0;
}

int run(Env e)
{
    // In memory: the slow disk is ours. That of the machine, when it was busy, came on top of it.
    if ("/dev/shm".exists)
        e.dir = format("/dev/shm/dreads-election-%d", e.port);
    scope (exit)
        if (e.dir.startsWith("/dev/shm/") && e.dir.exists)
            e.dir.rmdirRecurse;
    e.dir.mkdirRecurse;
    immutable src = e.dir.buildPath("slowsync-d.c"), so = e.dir.buildPath("slowsync-d.so");
    write(src, shim);
    auto cc = execute(["cc", "-shared", "-fPIC", "-o", so, src, "-ldl"]);
    if (cc.status)
        throw new Exception("the slow fsync does not compile: " ~ cc.output);
    // side by side: nearly all of it is waiting for the slow disk
    int bad;
    void delegate()[] jobs;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        (string s, ushort port) { jobs ~= { bad += !one(e, s, port, so); }; }(s, cast(ushort)(e.port + 10 * i));
    together(new Report, jobs);
    return bad;
}
