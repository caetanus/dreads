/// BGREWRITEAOF goes on beside the clients. [MODE,...]
///
/// While it runs nobody waits, and what is written meanwhile is in the new file: counters, lists,
/// two databases, transactions, checked after a kill -9. A copy cut short (its process killed, or
/// no file for it) leaves the old log at work and says so; a server killed meanwhile leaves no
/// process behind that holds its port.
module checks.aof_rewrite;

import lib, state;
import std.algorithm : canFind;
import std.file : dirEntries, exists, getSize, mkdir, read, rmdir, SpanMode;
import std.path : baseName;
import std.string : lastIndexOf, splitLines;

private enum KEYS = 500_000; // (small ones: a disk that is not up to it would be what is measured)
private double share; // seconds a mode has for its rewrites
private enum MARGIN = 0.06; // seconds more than without a rewrite, for the others

private string[] files(Server s) { return dirEntries(s.dir, SpanMode.shallow).map!(f => f.name).array; }

private ulong logSize(Server s) { return s.files.filter!(f => f.baseName.startsWith("dreads.aof")).map!getSize.sum; }

/// Clients that write all the time, each what can be told afterwards.
private final class Writers
{
    long[4] n; /// rounds of each
    double worst = 0; /// the longest wait, without what our own loop stood still
    private bool stop;
    private Task[] ts;

    this(ushort port, Waits waits, Report rep)
    {
        foreach (w; 0 .. 4)
            (int w) { ts ~= guard(rep, () => write(port, w, waits)); }(w);
    }

    private void write(ushort port, int w, Waits waits)
    {
        auto c = new Client(port, 20.seconds);
        if (w == 1)
            c("SELECT", 5);
        for (long i = 1; !stop; i++)
        {
            auto cmds = w == 3 ? [q("MULTI"), q("INCR", "{w3}a"), q("RPUSH", "{w3}l", i), q("EXEC")]
                : [q("INCR", format("w%d", w)), q("RPUSH", format("wl%d", w), i), q("SET", format("k%d", i * 7 % KEYS), i)]
                ~ q("SET", format("big%d", i % 50), "y".replicate(2000)).repeat(10).array;
            immutable t = clock;
            foreach (r; c.many(cmds))
                if (r.err)
                    throw new Exception("a writer was answered " ~ r.toString);
            worst = max(worst, clock - t - waits.ours(t));
            n[w] = i;
            sleep(4.msecs);
        }
    }

    void end()
    {
        stop = true;
        foreach (t; ts)
            t.join();
    }

    /// All they wrote is there, and nothing twice.
    void check(Client c, Report rep)
    {
        foreach (w; 0 .. 4)
        {
            c("SELECT", w == 1 ? 5 : 0);
            auto count = c("GET", w == 3 ? "{w3}a" : format("w%d", w)), list = c("LRANGE", w == 3 ? "{w3}l" : format("wl%d", w), 0, -1);
            if (count != n[w].to!string || !list.a.map!(x => x.s).equal(iota(1, n[w] + 1).map!(i => i.to!string)))
                rep.fail(format("writer %d: counted %s, %d entries, not %d", w, count, list.a.length, n[w]));
        }
        c("SELECT", 0);
    }
}

/// How long clients wait during a rewrite, and for its reply.
/// `copies`: one per shard, one after the other, before the reply.
private string waiting(Client c, Writers w, Waits waits, int copies, Report rep)
{
    sleep(500.msecs); // (what is usual)
    immutable usual = w.worst;
    double[] replies, longs;
    double disk = 0;
    int counted, turns;
    // When the disk makes everybody wait nothing is learned about the server: that turn does not
    // count, and another is made. Three have to count; a wait in two of them is the server's (one
    // may be that of a computer with much else to do).
    static double left = 0; // (one that finds the disk calm leaves its time to the next)
    immutable until = clock + share + left;
    for (; counted < 3 && clock < until; turns++)
    {
        w.worst = 0;
        immutable t = clock;
        auto r = c("BGREWRITEAOF");
        immutable took = clock - t;
        if (r.err || r.type != '+')
            rep.fail("BGREWRITEAOF: " ~ r.toString);
        if (turns == 0)
        {
            r = c("BGREWRITEAOF");
            if (c.info("persistence", "aof_rewrite_in_progress") == "1" && !r.s.canFind("in progress"))
                rep.fail("a second one meanwhile: " ~ r.toString);
        }
        if (c.rewritten != "ok")
            rep.fail("a rewrite failed");
        immutable n = w.n;
        eventually(() => iota(4).all!(i => w.n[i] > n[i])); // (who waits has its answer)
        immutable d = waits.disks(t - .05);
        if (d > 0)
        {
            disk = max(disk, d);
            sleep(1.seconds);
            continue;
        }
        counted++;
        replies ~= took;
        longs ~= w.worst;
    }
    left = max(0, until - clock);
    if (counted < 3)
        rep.fail(format("the disk made us wait in %d of %d rewrites: nothing measured", turns - counted, turns));
    replies.sort!"a > b";
    longs.sort!"a > b";
    immutable reply = replies.length ? replies[0] : 0, longest = longs.length ? longs[0] : 0;
    auto note = format("longest wait %.0f ms (%.0f without), reply in %.0f ms", longest * 1e3, usual * 1e3, reply * 1e3);
    if (turns > counted)
        note ~= format("; %d rewrites not counted, the disk waited up to %.0f ms", turns - counted, disk * 1e3);
    if (counted > 1 && (replies[1] > .05 * copies || longs[1] > usual + MARGIN))
        rep.fail("clients waited, more than once: " ~ note);
    return note;
}

/// A rewrite that does not come to its end.
private void cutShort(Server s, Client c, Report rep)
{
    import core.sys.posix.signal : kill, SIGKILL;

    int killed;
    foreach (_; 0 .. 5) // (it may be over before it is killed)
    {
        c("BGREWRITEAOF");
        try
            foreach (k; children(s.id))
                killed += kill(k, SIGKILL) == 0;
        catch (Exception) // (gone meanwhile)
        {
        }
        if (killed)
            break;
        c.rewritten;
    }
    immutable status = c.rewritten;
    if (!killed || status != "err")
        rep.fail(format("the copy was killed (%d processes) and the status is %s", killed, status));
    if (s.files.any!(f => f.baseName.canFind(".rewrite")))
        rep.fail("the killed copy's file stays");
    // no file for it
    auto dirs = s.files.filter!(f => f.baseName.startsWith("dreads.aof") && !f.endsWith(".shards")).map!(f => f ~ ".rewrite").array;
    dirs.each!mkdir;
    auto r = c("BGREWRITEAOF");
    if (!r.err || c.rewritten != "err")
        rep.fail("no file for the copy: " ~ r.toString);
    dirs.each!rmdir;
    c("BGREWRITEAOF");
    if (c.rewritten != "ok")
        rep.fail("the next one fails too");
}

/// Gone, or killed already: one that waits for the disk ends only when that answers.
private bool dying(int pid)
{
    import std.file : readText;

    try
    {
        enum PF_EXITING = 4;
        auto stat = readText(format("/proc/%d/stat", pid)); // PID (NAME) STATE PPID PGRP SESSION TTY TPGID FLAGS
        if (stat[stat.lastIndexOf(')') + 2 .. $].split[6].to!uint & PF_EXITING)
            return true;
        foreach (l; readText(format("/proc/%d/status", pid)).splitLines)
            if ((l.startsWith("SigPnd:") || l.startsWith("ShdPnd:")) && l.split[1].to!ulong(16) & 1 << 9 - 1) // SIGKILL
                return true;
        return false;
    }
    catch (Exception)
        return true;
}

private string one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, format("%s/aofrw-%s", e.dir, mode), port, ["--appendonly", "yes", "--auto-aof-rewrite-percentage", "0"]
            ~ (mode == "1" ? [] : mode[0] == 'T' ? ["--threads", mode[1 .. $]] : ["--shards", mode]));
    auto waits = new Waits(e, false);
    scope (exit)
    {
        waits.end();
        s.stop();
    }
    s.start(true).up;
    auto c = new Client(port, 20.seconds);
    foreach (k; iota(0, KEYS, 10_000))
        c.many(iota(k, k + 10_000).map!(i => q("SET", format("k%d", i), "vvvvvvvv")).array);
    auto w = new Writers(port, waits, rep);
    immutable note = waiting(c, w, waits, mode[0] == 'T' ? 1 : mode.to!int, rep);
    cutShort(s, c, rep);
    immutable t = w.n;
    eventually(() => iota(4).all!(i => w.n[i] > t[i] + 5)); // (and it goes on)
    w.end();

    // the server killed meanwhile
    immutable want = c("DBSIZE").num;
    c("BGREWRITEAOF");
    auto kids = children(s.id);
    s.stop();
    if (!eventually(() => !kids.any!(k => !dying(k)), 100.msecs))
        rep.fail("the copy goes on without its server");
    s.again;
    c = new Client(port, 20.seconds);
    rep.want("keys", c("DBSIZE").num, want);
    if (s.files.any!(f => f.endsWith(".rewrite")))
        rep.fail("a cut copy's file stays after a restart");
    w.check(c, rep);
    // and what the compact file alone gives (no load, so nothing is behind it)
    c("BGREWRITEAOF");
    if (c.rewritten != "ok")
        rep.fail("the last rewrite");
    s.stop();
    if (s.logSize > 60 * KEYS * 3 / 2)
        rep.fail(format("the file did not shrink: %d MB", s.logSize >> 20));
    s.again;
    c = new Client(port, 20.seconds);
    rep.want("keys from the compact file", c("DBSIZE").num, want);
    w.check(c, rep);
    return note;
}

int run(Env e)
{
    import std.file : rmdirRecurse;

    // In memory: what is measured is how long the server stands still. On a disk that is busy with
    // others every write of the log waits, with or without a rewrite.
    if ("/dev/shm".exists)
        e.dir = format("/dev/shm/dreads-aofrw-%d", e.port);
    scope (exit)
        if (e.dir.startsWith("/dev/shm/") && e.dir.exists)
            e.dir.rmdirRecurse;
    auto modes = ["1", "4"];
    if ((cast(const(char)[]) read(e.bin)).canFind("dreads threads policy:"))
        modes ~= "T4";
    bool ok = true;
    if (e.args.length)
        modes = e.args[0].split(",");
    share = 105.0 / modes.length;
    foreach (i, mode; modes)
    {
        auto rep = new Report;
        string note;
        try
            note = one(e, mode, cast(ushort)(e.port + i), rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(mode ~ ": " ~ note) == 0;
    }
    return !ok;
}
