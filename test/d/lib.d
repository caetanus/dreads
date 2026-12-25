/// What the server tests share: a RESP client, server processes, and waiting for the event
/// itself rather than for a time in which it should have happened.
module lib;

public import core.thread : Thread;
public import core.time : Duration, dur, msecs, seconds;
public import std.algorithm, std.array, std.conv : to;
public import std.format : format;
public import std.range : iota, walkLength;
import core.stdc.errno : EINTR, errno;
import core.sync.mutex : Mutex;
import core.time : MonoTime;
import std.exception : enforce;
import std.file : exists, mkdirRecurse, rmdirRecurse;
import std.path : buildPath;
import std.process : Pid, kill, spawnProcess, tryWait, wait;
import std.socket;
import std.stdio : File, stderr, stdout, writeln;

/// What a test is given.
struct Env
{
    string bin; /// the server
    string dir; /// scratch
    ushort port; /// the first of its ports
    string[] args; /// the rest
}

/// What went wrong, from any thread.
final class Report
{
    private string[] bad;
    private Mutex m;

    this() { m = new Mutex; }

    /// Note a failure.
    void fail(string s) { synchronized (m) bad ~= s; }

    /// Note a failure unless `got` is `want`.
    void want(A, B)(string what, A got, B exp)
    {
        if (got != exp)
            fail(format("%s: got %s, want %s", what, cut(got.to!string), cut(exp.to!string)));
    }

    /// Nothing failed.
    bool ok() { synchronized (m) return bad.length == 0; }

    /// Print the outcome; the exit code.
    int end(string name)
    {
        synchronized (m)
        {
            stdout.writeln(bad.length ? "FAIL " : "ok   ", name);
            foreach (b; bad[0 .. min($, 9)])
                stdout.writeln("       ", b);
            stdout.flush();
            return bad.length != 0;
        }
    }
}

/// Say something that is not a failure.
void note(string s)
{
    synchronized
        stdout.writeln("       ", s);
}

/// The first 300 characters.
string cut(string s) { return s.length > 300 ? s[0 .. 300] ~ "..." : s; }

/// A RESP reply as text: a bulk or simple string as it is, `:5`, `-ERR ...`, `nil`, `[a, b]`.
struct R
{
    char type;
    string s;
    R[] a;

    bool nil() const { return type == '_'; }
    bool err() const { return type == '-'; }
    long num() const { return s.to!long; }

    string toString() const
    {
        switch (type)
        {
        case '_': return "nil";
        case ':': return ":" ~ s;
        case '-': return "-" ~ s;
        case '*': return "[" ~ a.map!(x => x.toString).join(", ") ~ "]";
        default: return s;
        }
    }

    bool opEquals(string t) const { return toString == t; }
    bool opEquals(const R r) const { return toString == r.toString; }
}

/// One command for `Client.many`.
string[] q(A...)(A args)
{
    string[] r;
    foreach (x; args)
        static if (is(typeof(x) : const(string)[]))
            r ~= x;
        else
            r ~= x.to!string;
    return r;
}

/// A RESP connection. One thread at a time.
final class Client
{
    private Socket sock;
    private char[] buf;
    private size_t pos;

    this(ushort port, Duration timeout = 10.seconds)
    {
        sock = new TcpSocket(new InternetAddress("127.0.0.1", port));
        sock.setOption(SocketOptionLevel.SOCKET, SocketOption.RCVTIMEO, timeout);
        sock.setOption(SocketOptionLevel.TCP, SocketOption.TCP_NODELAY, true);
    }

    void close() { sock.close(); }

    void send(const(char)[] b)
    {
        while (b.length)
        {
            immutable n = sock.send(b);
            if (n < 0 && errno == EINTR)
                continue;
            enforce(n > 0, "connection lost while sending");
            b = b[n .. $];
        }
    }

    private void more()
    {
        char[65_536] t = void;
        ptrdiff_t n;
        do
            n = sock.receive(t[]);
        while (n < 0 && errno == EINTR); // (the collector stops threads with a signal)
        enforce(n != 0, "connection closed");
        enforce(n > 0, "no answer in time");
        if (pos == buf.length)
        {
            buf.length = 0;
            buf.assumeSafeAppend;
            pos = 0;
        }
        buf ~= t[0 .. n];
    }

    private string line()
    {
        for (size_t from = pos;;)
        {
            immutable i = buf[from .. $].countUntil('\n');
            if (i >= 0)
            {
                auto l = buf[pos .. from + i - 1].idup;
                pos = from + i + 1;
                return l;
            }
            immutable seen = buf.length - pos;
            more();
            from = pos + seen;
        }
    }

    /// The next reply or push.
    R read()
    {
        auto l = line();
        immutable t = l[0];
        if (t == '$' || t == '=')
        {
            immutable n = l[1 .. $].to!long;
            if (n < 0)
                return R('_');
            while (buf.length - pos < n + 2)
                more();
            auto s = buf[pos .. pos + n].idup;
            pos += n + 2;
            return R('$', s);
        }
        if (t == '*' || t == '~' || t == '>' || t == '%')
        {
            immutable n = l[1 .. $].to!long * (t == '%' ? 2 : 1);
            if (n < 0)
                return R('_');
            auto r = R('*');
            foreach (_; 0 .. n)
                r.a ~= read();
            return r;
        }
        return t == '_' ? R('_') : R(t, l[1 .. $]);
    }

    /// Send commands without waiting for their replies (`read` gives them).
    void post(string[][] cmds...)
    {
        auto o = appender!string;
        foreach (c; cmds)
        {
            o ~= format("*%d\r\n", c.length);
            foreach (x; c)
            {
                o ~= format("$%d\r\n", x.length);
                o ~= x;
                o ~= "\r\n";
            }
        }
        send(o[]);
    }

    /// Several commands at once; their replies.
    R[] many(string[][] cmds...)
    {
        post(cmds);
        R[] r;
        foreach (_; cmds)
            r ~= read();
        return r;
    }

    /// One command.
    R opCall(A...)(A args) { return many(q(args))[0]; }

    /// MULTI, the commands, EXEC: what EXEC answers.
    R atomic(string[][] cmds...) { return many([q("MULTI")] ~ cmds ~ [q("EXEC")])[$ - 1]; }
}

/// Ask again until it is so. False when it is not within `limit`.
bool eventually(scope bool delegate() so, Duration limit = 10.seconds, Duration step = 5.msecs)
{
    immutable end = MonoTime.currTime + limit;
    for (;;)
    {
        try
            if (so())
                return true;
        catch (Exception) // (a server that is not there yet)
        {
        }
        if (MonoTime.currTime >= end)
            return false;
        Thread.sleep(step);
    }
}

/// Seconds since the first call.
double clock()
{
    __gshared MonoTime t0;
    if (t0 is MonoTime.init)
        t0 = MonoTime.currTime;
    return (MonoTime.currTime - t0).total!"usecs" / 1e6;
}

/// Run them side by side; what one throws goes to the report.
void together(Report r, void delegate()[] jobs...)
{
    Thread[] ts;
    foreach (j; jobs.dup)
        ts ~= guard(r, j).start();
    foreach (t; ts)
        t.join();
}

/// A thread (not started) whose exceptions go to the report.
Thread guard(Report r, void delegate() job)
{
    return new Thread({
        try
            job();
        catch (Throwable e)
            r.fail(e.classinfo.name ~ ": " ~ e.msg);
    });
}

/// A server process in a directory of its own.
final class Server
{
    string bin, dir;
    ushort port;
    string[] opts;
    private Pid pid;

    this(string bin, string dir, ushort port, string[] opts...)
    {
        this.bin = bin;
        this.dir = dir;
        this.port = port;
        this.opts = opts.dup;
    }

    /// Start it, on an empty directory if `wipe`. Does not wait for it.
    Server start(bool wipe = false)
    {
        if (wipe && dir.exists)
            dir.rmdirRecurse;
        dir.mkdirRecurse;
        auto log = File(dir.buildPath("log"), "a");
        pid = spawnProcess([bin, "--port", port.to!string, "--dir", dir] ~ opts, File("/dev/null"), log, log);
        return this;
    }

    /// Wait until it answers.
    Server up(Duration limit = 20.seconds)
    {
        enforce(eventually(() => new Client(port)("PING") == "PONG" || !running, limit) && running,
                format("the server on port %d did not come up, see %s/log", port, dir));
        return this;
    }

    bool running() { return pid !is null && !pid.tryWait.terminated; }

    int id() { return pid.processID; }

    /// End it with `sig` and wait for that (SIGKILL after `limit`). False if it had to be killed.
    bool stop(int sig = 9, Duration limit = 20.seconds)
    {
        if (!running)
            return true;
        pid.kill(sig);
        immutable ended = sig == 9 || eventually(() => !running, limit);
        if (running)
        {
            if (!ended)
                pid.kill(9);
            pid.wait;
        }
        return ended;
    }
}

/// Raft nodes on `port`, `port` + 1, ... (raft on + 100).
final class Raft
{
    Server[] nodes;

    this(Env e, string name, ushort port, string shards, int count = 3, string[] opts...)
    {
        foreach (i; 0 .. count)
        {
            string[] peers;
            foreach (j; 0 .. count)
                if (j != i)
                    peers ~= format("%d@127.0.0.1:%d", j + 1, port + j + 100);
            nodes ~= new Server(e.bin, e.dir.buildPath(format("%s-%d", name, port + i)), cast(ushort)(port + i),
                    ["--shards", shards, "--raft-node-id", (i + 1).to!string, "--raft-port",
                        (port + i + 100).to!string, "--raft-peers", peers.join(",")] ~ opts);
        }
        foreach (n; nodes)
            n.start(true);
    }

    /// The node that takes writes (index).
    int leader(Duration limit = 20.seconds)
    {
        int found = -1;
        enforce(eventually({
            foreach (i, n; nodes)
                if (n.running)
                {
                    try
                        if (new Client(n.port, 5.seconds)("SET", "up", 1) == "OK")
                        {
                            found = cast(int) i;
                            return true;
                        }
                    catch (Exception)
                    {
                    }
                }
            return false;
        }, limit), "no leader");
        return found;
    }

    /// Wait until every node that runs shows all that was written so far. A mark in each of
    /// 64 slot groups goes behind it, so in every shard's own order too.
    void level(Duration limit = 20.seconds)
    {
        static shared int serial;
        import core.atomic : atomicOp;

        immutable token = format("%d.%d", nodes[0].port, atomicOp!"+="(serial, 1));
        string[][] put, get;
        foreach (i; 0 .. 64)
        {
            put ~= q("SET", format("level%d", i), token);
            get ~= q("GET", format("level%d", i));
        }
        foreach (r; client(leader()).many(put))
            enforce(r == "OK", "mark refused: " ~ r.toString);
        foreach (n; nodes)
            if (n.running)
                enforce(eventually(() => new Client(n.port).many(get).all!(r => r == token), limit),
                        format("node on port %d does not catch up", n.port));
    }

    /// Have node `i` put its state in a snapshot, and wait until that is on disk and the log
    /// before it is gone: OK comes earlier, and a node stopped then comes back from its log.
    void compact(int i)
    {
        import std.file : getSize, timeLastModified;

        immutable snap = nodes[i].dir.buildPath("dreads.aof.raft.raftsnap"), log = nodes[i].dir.buildPath("dreads.aof.raft.raftlog");
        immutable old = snap.exists ? snap.timeLastModified.stdTime : 0, size = log.getSize;
        auto r = client(i)("RAFT", "COMPACT");
        enforce(r == "OK", "RAFT COMPACT: " ~ r.toString);
        enforce(eventually(() => snap.exists && snap.timeLastModified.stdTime != old && log.getSize < size),
                format("no snapshot on node %d", i));
    }

    Client client(int i) { return new Client(nodes[i].port); }

    void stopAll()
    {
        foreach (n; nodes)
            n.stop();
    }
}
