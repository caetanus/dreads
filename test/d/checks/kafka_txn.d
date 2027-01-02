/// Transactions of Kafka, and producers that do not store twice, over a kill -9 amid their writes (append only file),
/// or of the raft leader: of a transaction all is there or nothing, in its partitions and the place of its group; one
/// that was confirmed is there and an aborted one never; what its producer left open is aborted when it comes back, or
/// when its time is over; who was followed writes no more; a repeated batch is stored once. [aof:MODE|raft:MODE ...]
module checks.kafka_txn;

import lib, kafkav2;
import core.sys.posix.signal : SIGKILL;
import core.time : MonoTime;
import vibe.core.core : runTask;

private enum WRITERS = 8;
private enum PARTS = 3;
private enum TWICE = 2; // kills

int run(Env e)
{
    int bad;
    foreach (i, x; e.args.length ? e.args : ["aof:1", "aof:4", "aof:T4", "raft:1", "raft:4", "raft:T4"])
    {
        auto rep = new Report;
        try
            one(e, x.split(":")[0] == "raft", x.split(":")[1], cast(ushort)(e.port + i % 3 * 20 + (x[0] == 'r' ? 60 : 0)), rep);
        catch (Exception why)
            rep.fail(why.msg);
        bad |= rep.end(x);
    }
    return bad;
}

/// What a writer knows of its transactions: the n-th was
private enum How
{
    unknown,
    committed,
    aborted,
}

private final class Writer
{
    string id;
    How[] done;
    long asked; /// highest place given to the group
}

private void one(Env e, bool raft, string mode, ushort port, Report rep)
{
    Server alone;
    Raft group;
    if (raft)
        group = new Raft(e, "ktxn", port, mode, 3, "--kafka-port", "+10");
    else
    {
        alone = new Server(e.bin, e.dir ~ format("/ktxn-%d", port), port, modeOf(mode, 0) ~ ["--kafka-port", (port + 10).to!string, "--appendonly", "yes",
                "--appendfsync", "always"]);
        alone.start(true).up;
    }
    scope (exit)
        raft ? group.stopAll : cast(void) alone.stop;
    int lead = raft ? group.leader : 0;
    ushort kafka() { return cast(ushort)(port + lead + 10); }

    /// Kill whoever serves, and have another.
    void kill()
    {
        if (!raft)
        {
            alone.stop(SIGKILL);
            alone.start(false).up;
            return;
        }
        immutable old = lead;
        group.nodes[old].stop(SIGKILL);
        lead = group.leader(old);
        group.nodes[old].start(false).up;
    }

    // by hand, before
    auto k = connect(kafka);
    k.partitions("t");
    k.partitions("plain");
    k.partitions("late");
    Producer open, late, twice, old;
    long at;
    rep.want("open: init", k.init("open", open), 0);
    rep.want("open: join", k.join(open, "t", [0]), 0);
    rep.want("open: write", k.produceAs(open, "t", 0, 0, ["open"], at), 0);
    rep.want("old: init", k.init("old", old), 0);
    rep.want("old: join", k.join(old, "t", [1]), 0);
    rep.want("old: write", k.produceAs(old, "t", 1, 0, ["old-aborted"], at), 0);
    rep.want("old: abort", k.finish(old, false), 0);
    rep.want("old: join", k.join(old, "t", [1]), 0);
    rep.want("old: write", k.produceAs(old, "t", 1, 1, ["old-good"], at), 0);
    rep.want("old: commit", k.finish(old, true), 0);
    rep.want("twice: init", k.init("", twice), 0);
    foreach (i; 0 .. 6)
        rep.want("twice: write", k.produceAs(twice, "plain", 0, i, [format("once%d", i)], at), 0);
    rep.want("before: what is open is not seen", k.committed("t", 0), (string[]).init);
    rep.want("before: a good one after an aborted one", k.committed("t", 1), ["old-good"]);
    rep.want("late: init", k.init("late", late, 3000), 0);
    rep.want("late: join", k.join(late, "late", [0]), 0);
    rep.want("late: write", k.produceAs(late, "late", 0, 0, ["late"], at), 0);
    immutable since = MonoTime.currTime;
    k.close;

    // amid the writes
    Writer[] ws;
    foreach (i; 0 .. WRITERS)
        ws ~= new Writer;
    foreach (i, w; ws)
        w.id = format("w%d", i);
    foreach (_; 0 .. TWICE)
    {
        bool stop;
        Task[] ts;
        foreach (w; ws)
            ts ~= runTask((Writer w, ushort to) nothrow{
                try
                    write(w, to, stop);
                catch (Exception) // (killed)
                {
                }
            }, w, kafka);
        sleep(400.msecs);
        kill();
        stop = true;
        foreach (t; ts)
            t.join;
    }

    // after
    k = connect(kafka);
    scope (exit) k.close;
    foreach (i; 1 .. 6) // (the last five)
    {
        rep.want(format("twice: batch %d again", i), k.produceAs(twice, "plain", 0, i, [format("once%d", i)], at), 0);
        rep.want(format("twice: where batch %d is", i), at, i);
    }
    Producer another;
    rep.want("another: init", k.init("", another), 0);
    rep.want("another: write", k.produceAs(another, "plain", 0, 0, ["another"], at), 0);
    rep.want("another: where", at, 6);
    rep.want("stored once", k.committed("plain", 0), iota(6).map!(i => format("once%d", i)).array ~ "another");

    immutable had = k.partitions("t");
    rep.want("a topic that is there is not made again", k.create("t", cast(int) had + 3), 36);
    rep.want("and has as many partitions as before", k.partitions("t"), had);
    rep.want("another is made", k.create("another", 7), 0);
    rep.want("with its partitions", k.partitions("another"), 7);

    Producer next;
    rep.want("open: still not seen", k.committed("t", 0).canFind("open"), false);
    rep.want("open: it comes back", again(() => k.init("open", next)), 0);
    rep.want("open: the same id", next.pid, open.pid);
    rep.want("open: another epoch", next.epoch > open.epoch, true);
    rep.want("open: the one before joins no more", k.join(open, "t", [0]), 47);
    rep.want("open: nor ends one", k.finish(open, true), 47);
    rep.want("open: nor writes", k.produceAs(open, "t", 0, 1, ["ghost"], at), 47);
    rep.want("old: commit once more", k.finish(old, true), 0);
    rep.want("old: not the other way", k.finish(old, false), 48);

    rep.want("late: aborted in time", eventually({
        Producer p;
        return k.produceAs(Producer(), "late", 0, 0, ["x"], at) == 0 && k.committed("late", 0).canFind("x");
    }, 15.seconds, 100.msecs), true);
    rep.want("late: not seen", k.committed("late", 0).canFind("late"), false);
    rep.want("late: not before its time", MonoTime.currTime - since > 2900.msecs, true);
    rep.want("late: its producer was followed", k.join(late, "late", [0]), 47);

    foreach (w; ws)
    {
        Producer p;
        rep.want(w.id ~ " comes back", again(() => k.init(w.id, p)), 0);
    }
    size_t[string] seen;
    foreach (p; 0 .. PARTS)
        foreach (m; k.committed("t", p))
            seen[m]++;
    rep.want("only good ones of before", "old-aborted" in seen || "open" in seen || "ghost" in seen ? true : false, false);
    size_t good, lost;
    foreach (w; ws)
    {
        long highest;
        foreach (i, how; w.done)
        {
            immutable n = seen.get(format("%s-%d", w.id, i), 0);
            if (n != 0 && n != PARTS)
                rep.fail(format("%s-%d is in %d partitions of %d", w.id, i, n, PARTS));
            if (how == How.committed && !n)
                rep.fail(format("%s-%d was committed and is not there", w.id, i));
            if (how == How.aborted && n)
                rep.fail(format("%s-%d was aborted and is there", w.id, i));
            if (n)
            {
                highest = i + 1;
                good++;
            }
            lost += !n;
        }
        rep.want(w.id ~ ": the group's place is that of its last committed one", k.committed("g" ~ w.id, "t", 0), highest ? highest : -1);
    }
    rep.want("there were some of both", good > 20 && lost > 5, true);
    if (mode == "T4" && !raft)
        inOrder(e.dir ~ format("/ktxn-%d/dreads.aof", port), rep);
}

/// With threads all is in one file, but what each partition of the keys did goes there one after the other: a stop amid such
/// a write keeps some of it. So how a transaction ends has to be there before that it has ended in a partition. (Up to
/// v0.13.17 both went in one write, in any order, and who was stopped amid it showed aborted messages.)
private void inOrder(string file, Report rep)
{
    import std.file : read;
    import std.regex : matchAll, regex;

    auto log = cast(const(char)[]) (cast(const(ubyte)[]) read(file)).map!(b => cast(char)(b < 128 ? b : 0)).array;
    string[string] ends; // by producer: how its transaction is to end, as far as the log says
    size_t seen;
    foreach (m; log.matchAll(regex(`kafka\.tx\.w\d+\r\n\$1\r\ns\r\n\$\d+\r\n(\d+) \d+ \d+ \d+ (\d) \d|hdel\r\n\$\d+\r\nkafka\.pid\.[^\r]*\r\n\$\d+\r\ntxn:(\d+)`)))
    {
        if (m[1].length)
            ends[m[1].idup] = m[2].idup;
        else if (auto how = m[3].idup in ends)
        {
            seen++;
            if (*how == "0")
                return rep.fail(format("in the log the transaction of %s has ended in a partition before it says how it ends", m[3]));
        }
    }
    rep.want(format("ends in the log: %d", seen), seen > 60, true);
}

/// (a server that just began does not answer at once)
private Kafka connect(ushort port)
{
    Kafka k;
    enforceIt(eventually({
        k = new Kafka(port, 20.seconds);
        return k.partitions("t") > 0;
    }, 20.seconds), "Kafka does not come up");
    return k;
}

private void enforceIt(bool ok, string what)
{
    if (!ok)
        throw new Exception(what);
}

/// Until nobody is ending the transaction before.
private long again(scope long delegate() f)
{
    immutable end = MonoTime.currTime + 10.seconds; // (not `eventually`: that one goes on after an error)
    for (;;)
    {
        immutable e = f();
        if ((e != 51 && e != 15) || MonoTime.currTime > end)
            return e;
        sleep(20.msecs);
    }
}

private void write(Writer w, ushort port, ref bool stop)
{
    auto k = connect(port);
    scope (exit) k.close;
    Producer p;
    if (again(() => k.init(w.id, p)) != 0)
        return;
    for (int seq; !stop; seq++)
    {
        immutable n = w.done.length;
        w.done ~= How.unknown;
        if (again(() => k.join(p, "t", iota(PARTS).array)) != 0)
            return;
        foreach (x; 0 .. PARTS)
        {
            long at;
            if (k.produceAs(p, "t", x, seq, [format("%s-%d", w.id, n)], at) != 0)
                return;
        }
        if (k.commitWith(p, "g" ~ w.id, "t", 0, n + 1) != 0)
            return;
        immutable good = n % 4 != 3;
        if (again(() => k.finish(p, good)) != 0)
            return;
        w.done[n] = good ? How.committed : How.aborted;
    }
}
