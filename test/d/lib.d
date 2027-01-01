/// What the server tests share: a RESP client, server processes, and waiting for the event
/// itself rather than for a time in which it should have happened. All on one thread of
/// vibe-core: a client is a fiber.
module lib;

public import core.time : Duration, dur, msecs, seconds;
public import std.algorithm, std.array, std.conv : to;
public import std.format : format;
public import vibe.core.core : sleep;
public import vibe.core.task : Task;
public import std.range : iota, repeat, walkLength;
import core.time : MonoTime;
import std.exception : enforce;
import std.file : exists, mkdirRecurse, rmdirRecurse;
import std.path : buildPath;
import std.process : Config, spawnProcess;
import std.stdio : File, stdout;
import vibe.core.core : runTask, yield;
import vibe.core.file : DirectoryChange, watchDirectory;
import vibe.core.net : connectTCP, TCPConnection;
import vibe.core.process : adoptProcessID, Process;
import eventcore.driver : IOMode;

/// What a test is given.
struct Env
{
    string bin; /// the server
    string dir; /// scratch
    ushort port; /// the first of its ports
    string[] args; /// the rest
}

/// Servers that are up already, for the checks that share them (see checks/conformance.d). Each has
/// a database of its own there: every `Client` begins in it.
struct Shared
{
    static ushort one, four; /// dreads, with that many shards
    static ushort reference; /// a Redis 8, 0 if there is none
    static ushort skins; /// the first port of the protocols of `four`, in the order of `PROTOCOLS`
    static int db;
    enum PROTOCOLS = ["amqp", "mqtt", "kafka", "sqs"];

    static bool on() { return four != 0; }
    static ushort of(int shards) { return shards == 1 ? one : four; }
    static ushort skin(string protocol) { return cast(ushort)(skins + PROTOCOLS.countUntil(protocol)); }

    /// From the environment: what `text` wrote.
    static void read(string s)
    {
        if (!s.length)
            return;
        auto n = s.splitter(',').map!(x => x.to!int).array;
        one = cast(ushort) n[0], four = cast(ushort) n[1], reference = cast(ushort) n[2], skins = cast(ushort) n[3], db = n[4];
    }

    static string text(int db) { return format("%d,%d,%d,%d,%d", one, four, reference, skins, db); }
}

/// What went wrong, in any fiber.
final class Report
{
    private string[] bad;

    /// Note a failure.
    void fail(string s) nothrow { bad ~= s; }

    /// Note a failure unless `got` is `want`.
    void want(A, B)(string what, A got, B exp)
    {
        if (got != exp)
            fail(format("%s: got %s, want %s", what, cut(got.to!string), cut(exp.to!string)));
    }

    /// Nothing failed.
    bool ok() { return bad.length == 0; }

    /// What failed, in one line.
    string why() { return bad.join("; "); }

    /// Print the outcome; the exit code.
    int end(string name)
    {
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
    char wire; /// the type byte as it came ('*' for `*-1`, `%` for a map...)
    bool push; /// it came by itself (RESP3)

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

    /// With its type as it came, for a comparison to the byte.
    string exact() const { return wire ~ (nil ? "-1" : type == '*' ? "[" ~ a.map!(x => x.exact).join(", ") ~ "]" : s); }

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

/// A RESP connection. One fiber at a time.
final class Client
{
    private TCPConnection sock;
    private char[] buf;
    private size_t pos;

    this(ushort port, Duration timeout = 10.seconds)
    {
        doing = format("connecting to port %d", port);
        sock = connectTCP("127.0.0.1", port);
        doing = null;
        sock.tcpNoDelay = true;
        open ~= this;
        this.timeout = timeout;
        if (Shared.db)
            enforce(opCall("SELECT", Shared.db) == "OK", "no such database");
    }

    /// To the unix socket `path`.
    this(string path, Duration timeout = 10.seconds)
    {
        import core.sys.posix.sys.un : sockaddr_un;
        import std.socket : AddressFamily;
        import vibe.core.net : anyAddress, NetworkAddress;

        sockaddr_un un;
        un.sun_family = AddressFamily.UNIX;
        enforce(path.length < un.sun_path.length, "too long for a unix socket: " ~ path);
        un.sun_path[0 .. path.length] = cast(const(byte)[]) path;
        NetworkAddress to;
        to.family = AddressFamily.UNIX;
        *to.sockAddrUnix = un;
        NetworkAddress from;
        from.family = AddressFamily.UNIX;
        sock = connectTCP(to, from);
        open ~= this;
        this.timeout = timeout;
    }

    Duration timeout; /// for a reply
    private static Client[] open;

    /// Close what the check left open.
    static void closeAll() nothrow
    {
        foreach (c; open)
            try
                c.sock.close();
            catch (Exception)
            {
            }
        open = null;
    }

    void close()
    {
        sock.close();
        open = open.filter!(c => c !is this).array;
    }

    void send(const(char)[] b) { sock.write(cast(const(ubyte)[]) b); }

    private void more()
    {
        import vibe.core.net : WaitForDataStatus;

        immutable w = sock.waitForDataEx(timeout);
        enforce(w != WaitForDataStatus.timeout, "no answer in time");
        enforce(w == WaitForDataStatus.dataAvailable, "connection closed");
        char[65_536] t = void;
        immutable n = sock.read(cast(ubyte[]) t[], IOMode.once);
        if (pos == buf.length)
        {
            buf.length = 0;
            buf.assumeSafeAppend;
            pos = 0;
        }
        buf ~= t[0 .. n];
    }

    /// The next line, without its end.
    string line()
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

    /// The next `n` bytes, and the end of line after them.
    string take(size_t n)
    {
        while (buf.length - pos < n + 2)
            more();
        auto s = buf[pos .. pos + n].idup;
        pos += n + 2;
        return s;
    }

    /// The next reply or push.
    R read()
    {
        if (pos == buf.length)
            more();
        immutable t = buf[pos];
        auto r = reply();
        r.wire = t;
        return r;
    }

    private R reply()
    {
        auto l = line();
        enforce(l.length && "+-:$*_#,(=~>%!".canFind(l[0]), "not a server that speaks RESP: " ~ l); // (another's port)
        immutable t = l[0];
        if (t == '$' || t == '=')
        {
            immutable n = l[1 .. $].to!long;
            if (n < 0)
                return R('_');
            return R('$', take(n));
        }
        if (t == '*' || t == '~' || t == '>' || t == '%')
        {
            immutable n = l[1 .. $].to!long * (t == '%' ? 2 : 1);
            if (n < 0)
                return R('_');
            auto r = R('*');
            r.push = t == '>';
            foreach (_; 0 .. n)
                r.a ~= read();
            return r;
        }
        return t == '_' ? R('_') : R(t, l[1 .. $]);
    }

    /// What comes up to and with `mark`, as it is on the wire.
    string until(string mark)
    {
        for (;;)
        {
            immutable i = buf[pos .. $].countUntil(mark);
            if (i >= 0)
            {
                auto s = buf[pos .. pos + i + mark.length].idup;
                pos += s.length;
                return s;
            }
            more();
        }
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

/// Does anybody?
bool listening(ushort port)
{
    try
        connectTCP("127.0.0.1", port).close();
    catch (Exception)
        return false;
    return true;
}

/// Ask on a connection of its own.
R[] ask(ushort port, string[][] cmds...)
{
    auto c = new Client(port, 5.seconds);
    scope (exit) c.close();
    return c.many(cmds);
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
        sleep(step);
    }
}

/// What the check waits for without a limit of its own: said when it does not end in time (see main).
__gshared string doing;

/// A process started so is killed when we end, however that comes: none is left on its port.
private Config withUs() @safe
{
    static bool ask() nothrow @nogc @trusted
    {
        import core.sys.linux.sys.prctl : PR_SET_PDEATHSIG, prctl;
        import core.sys.posix.signal : SIGKILL;

        return prctl(PR_SET_PDEATHSIG, SIGKILL, 0, 0, 0) == 0;
    }

    Config c;
    c.preExecFunction = &ask;
    return c;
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
    Task[] ts;
    foreach (j; jobs.dup)
        ts ~= guard(r, j);
    foreach (t; ts)
        t.join();
}

/// Start a fiber whose exceptions go to the report.
Task guard(Report r, void delegate() job)
{
    return runTask(() nothrow {
        try
            job();
        catch (Exception e)
        {
            try
                r.fail(e.msg);
            catch (Exception)
            {
            }
        }
    });
}

/// Wait until something in `dir` changed and `so` holds. False when it does not within `limit`.
bool onChange(string dir, scope bool delegate() so, Duration limit = 20.seconds)
{
    auto w = watchDirectory(dir, false);
    DirectoryChange[] seen;
    for (immutable end = MonoTime.currTime + limit;;)
    {
        if (so())
            return true;
        immutable left = end - MonoTime.currTime;
        if (left <= Duration.zero || !w.readChanges(seen, left))
            return so();
        seen = null;
    }
}

/// A server process in a directory of its own.
final class Server
{
    string bin, dir;
    ushort port;
    string[] opts;
    string[string] env; /// added to ours
    string[] under; /// a command to run it under (taskset, strace), with its arguments
    private Process pid;
    private bool started;

    /// All there were. The collector must not come to end a `Process`: eventcore takes its lock for
    /// that, and its thread that waits for children allocates while it holds the same lock. With the
    /// collector's lock in the other's hands neither goes on. So they are let go here, by `letGo`.
    private static Server[] all;

    static void letGo()
    {
        foreach (s; all)
            s.pid = Process.init;
        all = null;
    }

    this(string bin, string dir, ushort port, string[] opts...)
    {
        all ~= this;
        this.bin = bin;
        this.dir = dir;
        this.port = port;
        this.opts = opts.dup;
    }

    /// One of the shared ones: not ours to start or stop.
    static Server shared_(ushort port, string dir)
    {
        auto s = new Server(null, dir, port);
        s.theirs = true;
        return s;
    }

    private bool theirs;
    bool second; /// it is to find its port taken

    /// Start it, on an empty directory if `wipe`. Does not wait for it.
    Server start(bool wipe = false)
    {
        if (theirs)
            return this;
        if (wipe && dir.exists)
            dir.rmdirRecurse;
        dir.mkdirRecurse;
        doing = "starting " ~ bin;
        scope (exit) doing = null;
        // Another program's server there would get what is for ours, and we its answers.
        enforce(second || eventually(() => !listening(port), 2.seconds), format("somebody else listens on port %d", port));
        auto log = File(dir.buildPath("log"), "a");
        pid = adoptProcessID(spawnProcess(under ~ [bin, "--port", port.to!string, "--dir", dir] ~ opts, File("/dev/null"), log, log, env, withUs));
        started = true;
        return this;
    }

    /// Wait until it answers.
    Server up(Duration limit = 20.seconds)
    {
        enforce(eventually(() => ask(port, q("PING"))[0] == "PONG" || !running, limit) && running,
                format("the server on port %d did not come up, see %s/log", port, dir));
        return this;
    }

    bool running()
    {
        if (!theirs)
            return started && !pid.exited;
        try
            return ask(port, q("PING"))[0] == "PONG";
        catch (Exception)
            return false;
    }

    int id() { return cast(int) pid.pid; }

    /// The exit code (minus the signal) of one that has ended.
    int code() { return pid.wait; }

    /// SIGSTOP, SIGCONT...
    /// Send it that signal. After SIGSTOP it has stopped, all its threads: where the cores are busy it goes
    /// on for a while, until the one that got the signal has its turn.
    void signal(int sig)
    {
        import core.sys.posix.signal : SIGSTOP;
        import std.file : dirEntries, readText, SpanMode;

        pid.kill(sig);
        if (sig != SIGSTOP)
            return;
        enforce(eventually(() => dirEntries(format("/proc/%d/task", id), SpanMode.shallow)
                .all!(t => readText(t.name ~ "/stat").findSplitAfter(") ")[1].startsWith("T")), 5.seconds, 1.msecs), "it does not stop");
    }

    /// End it with `sig` and wait for that (SIGKILL after `limit`). False if it had to be killed.
    bool stop(int sig = 9, Duration limit = 20.seconds)
    {
        if (theirs || !running)
            return true;
        doing = format("ending process %d", id);
        scope (exit) doing = null;
        pid.kill(sig);
        if (sig == 9)
            pid.wait;
        else if (pid.wait(limit).isNull)
        {
            pid.forceKill;
            pid.wait;
            return false;
        }
        return true;
    }

    /// Wait for it to end by itself.
    bool ends(Duration limit) { return !running || !pid.wait(limit).isNull; }
}

/// "4" (shards), "T4" (threads) or one for each node: "4/T4/1".
string[] modeOf(string shards, size_t node)
{
    auto each = shards.split("/");
    auto m = each[node % $];
    return m[0] == 'T' ? ["--threads", m[1 .. $]] : ["--shards", m];
}

/// Raft nodes on `port`, `port` + 1, ... (raft on + 100). An option "+N" is a node's own port + N.
final class Raft
{
    Server[] nodes;

    /// Elections after 1 to 2 s without a leader, as servers have it by default. Else after 0.4 to 0.8:
    /// most checks have several, and look at something else.
    static bool usual;

    /// If set: the port by which node `from` reaches node `to`, whose raft port is `port`.
    static ushort delegate(int from, int to, ushort port) via;

    this(Env e, string name, ushort port, string shards, int count = 3, string[] opts...)
    {
        foreach (i; 0 .. count)
        {
            string[] peers;
            foreach (j; 0 .. count)
                if (j != i)
                    peers ~= format("%d@127.0.0.1:%d", j + 1, via is null ? port + j + 100 : via(i, j, cast(ushort)(port + j + 100)));
            nodes ~= new Server(e.bin, e.dir.buildPath(format("%s-%d", name, port + i)), cast(ushort)(port + i),
                    modeOf(shards, i) ~ ["--raft-node-id", (i + 1).to!string, "--raft-port",
                        (port + i + 100).to!string, "--raft-peers", peers.join(","),
                        "--raft-election-timeout", usual ? "50" : "20"]
                    ~ opts.map!(o => o.startsWith("+") ? (port + i + o[1 .. $].to!int).to!string : o).array);
        }
        foreach (i, n; nodes)
        {
            n.env = own is null ? env : own(cast(int) i);
            n.start(true);
        }
    }

    /// (an environment for each node)
    this(Env e, string name, ushort port, string shards, string[string] delegate(int) own)
    {
        this.own = own;
        this(e, name, port, shards);
    }

    private string[string] delegate(int) own;

    /// (`env` for every node)
    this(Env e, string name, ushort port, string shards, string[string] env)
    {
        this.env = env;
        this(e, name, port, shards);
    }

    private string[string] env;

    /// The node that takes writes (index), other than `but`.
    int leader(int but = -1, Duration limit = 20.seconds)
    {
        int found = -1;
        enforce(eventually({
            foreach (i, n; nodes)
                if (i != but && n.running)
                {
                    try
                        if (ask(n.port, q("SET", "up", 1))[0] == "OK")
                        {
                            found = cast(int) i;
                            return true;
                        }
                    catch (Exception)
                    {
                    }
                }
            return false;
        }, limit, 20.msecs), "no leader");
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
        foreach (r; ask(nodes[leader()].port, put))
            enforce(r == "OK", "mark refused: " ~ r.toString);
        foreach (n; nodes)
            if (n.running)
                enforce(eventually(() => ask(n.port, get).all!(r => r == token), limit),
                        format("node on port %d does not catch up", n.port));
    }

    /// Have node `i` put its state in a snapshot, and wait until that is on disk and the log
    /// before it is gone: OK comes earlier, and a node stopped then comes back from its log.
    void compact(int i)
    {
        import std.file : getSize, timeLastModified;

        immutable snap = nodes[i].dir.buildPath("dreads.aof.raft.raftsnap"), log = nodes[i].dir.buildPath("dreads.aof.raft.raftlog");
        immutable old = snap.exists ? snap.timeLastModified.stdTime : 0, size = log.exists ? log.getSize : ulong.max;
        auto r = ask(nodes[i].port, q("RAFT", "COMPACT"))[0];
        enforce(r == "OK", "RAFT COMPACT: " ~ r.toString);
        bool done()
        {
            try
                return snap.exists && snap.timeLastModified.stdTime != old && log.getSize < size;
            catch (Exception) // (there is no log for a moment, between the old one and the new)
                return false;
        }

        enforce(onChange(nodes[i].dir, &done),
                format("no snapshot on node %d", i));
    }

    Client client(int i) { return new Client(nodes[i].port); }

    void stopAll()
    {
        foreach (n; nodes)
            n.stop();
    }
}
