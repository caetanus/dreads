/// What the tests of the log, of a restart and of scripts share: the whole keyspace as text,
/// INFO, a server killed and started again, a shard held by a script, waits that are the disk's.
module state;

import lib;
import std.range : chunks;

/// Every key of these databases ("db key"): type and value. Sets and hashes are in one order.
string[string] keyspace(Client c, int[] dbs...)
{
    string[string] all;
    foreach (db; dbs)
    {
        c("SELECT", db);
        auto ks = c("KEYS", "*").a.map!(k => k.s).array;
        auto types = c.many(ks.map!(k => q("TYPE", k)).array);
        foreach (i, k; ks)
        {
            R v;
            switch (types[i].s)
            {
            case "string": v = c("GET", k); break;
            case "list": v = c("LRANGE", k, 0, -1); break;
            case "zset": v = c("ZRANGE", k, 0, -1, "WITHSCORES"); break;
            case "set": v = c("SMEMBERS", k); v.a.sort!((a, b) => a.s < b.s); break;
            case "hash":
                foreach (p; c("HGETALL", k).a.chunks(2).array.sort!((a, b) => a[0].s < b[0].s))
                    v.a ~= p;
                v.type = '*';
                break;
            case "stream": v = c("XRANGE", k, "-", "+"); break;
            case "none": continue; // (it expired)
            default: throw new Exception("a key of type " ~ types[i].s);
            }
            all[format("%d %s", db, k)] = types[i].s ~ " " ~ v.toString;
        }
    }
    c("SELECT", 0);
    return all;
}

/// Where `got` is not `want`: how many keys, and some of them. Null when they are the same.
string differs(string[string] got, string[string] want)
{
    auto d = (want.keys ~ got.keys.filter!(k => k !in want).array).filter!(k => got.get(k, "nil") != want.get(k, "nil")).array;
    return d.length == 0 ? null : format("%d of %d keys differ, e.g. %-(%s; %)", d.length, want.length,
            d[0 .. min($, 3)].map!(k => format("%s: got %.60s, want %.60s", k, got.get(k, "nil"), want.get(k, "nil"))));
}

/// A field of INFO.
string info(Client c, string section, string field)
{
    auto r = c("INFO", section).s.findSplitAfter("\r\n" ~ field ~ ":");
    return r[0].length ? r[1].until('\r').to!string : null;
}

/// Wait for the end of a rewrite of the log; its outcome ("ok", "err").
string rewritten(Client c, Duration limit = 40.seconds)
{
    if (!eventually(() => c.info("persistence", "aof_rewrite_in_progress") == "0", limit))
        throw new Exception("the rewrite does not end");
    return c.info("persistence", "aof_last_bgrewrite_status");
}

/// kill -9, and start it again on what is there. The kernel takes some ms to undo an io_uring:
/// until then the port of the dead one still accepts.
Server again(Server s)
{
    s.stop();
    gone(s.port);
    return s.start().up;
}

/// Wait until nobody listens there.
void gone(ushort port)
{
    import vibe.core.net : connectTCP;

    if (!eventually({
            try
                connectTCP("127.0.0.1", port).close();
            catch (Exception)
                return true;
            return false;
        }))
        throw new Exception(format("port %d is still served", port));
}

/// The processes a process has started.
int[] children(int pid)
{
    import std.file : dirEntries, readText, SpanMode;
    import std.string : split;

    int[] r;
    foreach (t; dirEntries(format("/proc/%d/task", pid), SpanMode.shallow))
        r ~= readText(t.name ~ "/children").split.map!(to!int).array;
    return r;
}

/// Wait until a script holds `key`: a GET of it is not answered. The client that asked, whose
/// next `read` is the answer. Throws when none comes to hold it.
Client held(ushort port, string key, Duration limit = 5.seconds)
{
    Client c;
    if (!eventually({
            auto x = new Client(port, 50.msecs);
            x.post(q("GET", key));
            try
                x.read();
            catch (Exception e)
                if (e.msg == "no answer in time")
                {
                    x.timeout = 10.seconds;
                    c = x;
                    return true;
                }
            x.close();
            return false;
        }, limit, 1.msecs))
        throw new Exception("no script holds " ~ key);
    return c;
}

/// Connections (so shards) that go on with a batch of commands. An error, as an exception,
/// goes to the report at the end.
final class Busy
{
    private bool stop;
    private string[] errs;
    private Task[] ts;

    this(ushort port, int clients, int depth, string[][] cmds...)
    {
        import vibe.core.core : runTask;

        auto batch = cmds.dup.repeat(depth).join;
        foreach (_; 0 .. clients)
            ts ~= runTask(() nothrow {
                try
                {
                    auto c = new Client(port, 20.seconds);
                    while (!stop)
                        foreach (r; c.many(batch))
                            if (r.err)
                                errs ~= r.s;
                    c.close();
                }
                catch (Exception e)
                    errs ~= e.msg;
            });
    }

    void end(Report rep, string what)
    {
        stop = true;
        foreach (t; ts)
            t.join();
        if (errs.length)
            rep.fail(format("%s: the clients beside it: %d errors, e.g. %s", what, errs.length, errs[0]));
    }
}

/// The waits that are not the server's: a small append of our own to a file of our own, again
/// and again (by the event loop's threads), and how long our own loop stood still.
final class Waits
{
    import eventcore.core : eventDriver;
    import eventcore.driver : FileFD, IOMode, IOStatus;

    private struct Span
    {
        double from, to;
    }

    private Span[] disk, own;
    private FileFD fd;
    private double began, ended = 0;
    private bool stop;
    private ulong at;
    private Task loop;
    private static immutable ubyte[200] bytes = 'x';

    /// `synced`: the append is over when it is on the disk.
    this(Env e, bool synced)
    {
        import core.sys.posix.fcntl;
        import std.file : mkdirRecurse;
        import std.string : toStringz;
        import vibe.core.core : runTask;

        e.dir.mkdirRecurse;
        fd = eventDriver.files.adopt(open(format("%s/waits-%d", e.dir, e.port).toStringz, O_CREAT | O_TRUNC | O_WRONLY | (synced ? O_DSYNC : 0), 0x1A4));
        append();
        loop = runTask(() nothrow {
            try
                for (double t = clock; !stop;)
                {
                    sleep(4.msecs);
                    immutable now = clock;
                    if (now - t > .03)
                        own ~= Span(t, now);
                    t = now;
                    if (ended > began)
                        append();
                }
            catch (Exception)
            {
            }
        });
    }

    private void append()
    {
        began = clock;
        eventDriver.files.write(fd, at, bytes[], IOMode.all, &appended);
        at += bytes.length;
    }

    private void appended(FileFD, IOStatus, size_t) nothrow @trusted
    {
        try
            ended = clock;
        catch (Exception)
        {
        }
        if (ended - began > .02)
            disk ~= Span(began, ended);
    }

    /// How long the disk made an append wait between then and now, at most.
    double disks(double since)
    {
        immutable now = clock;
        while (!stop && began < now) // (one that began before is still to end)
            sleep(2.msecs);
        return longest(disk, since, now);
    }

    /// All the time since then that appends waited for the disk, where one took more than 20 ms.
    double stood(double since) const
    {
        double all = 0;
        foreach (x; disk)
            if (x.to > since)
                all += x.to - max(x.from, since);
        if (began > ended && clock - began > .02) // (one is still at it)
            all += clock - max(began, since);
        return all;
    }

    /// The same of our own loop.
    double ours(double since) { return longest(own, since, clock); }

    private static double longest(Span[] s, double from, double to)
    {
        return s.filter!(x => x.from < to && x.to > from).map!(x => x.to - x.from).fold!max(0.0);
    }

    void end()
    {
        stop = true;
        loop.join();
        eventually(() => ended >= began);
        eventDriver.files.close(fd, (FileFD, scope _) nothrow {});
    }
}
