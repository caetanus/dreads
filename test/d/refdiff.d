/// For the checks that compare us with a reference Redis 8: that server (a container of our own), a
/// client that keeps the exact type of each reply, random cases from a seed, and the comparison.
module refdiff;

public import lib;
public import std.range : chunks, enumerate;
public import std.random : Mt19937, randomShuffle, uniform;
import std.exception : enforce;
import std.path : buildPath;
import std.process : execute;
import std.string : strip;

/// The reference server, on a port of its own. Needs the image: it is never pulled.
final class Reference
{
    enum image = "redis:8";
    ushort port;
    private string name;

    this(ushort port)
    {
        this.port = port;
        name = format("dtest-ref-%d", port);
    }

    /// Start it (it ends by itself if we die), empty, and wait until it answers.
    Reference start()
    {
        stop();
        static int started;
        name = format("dtest-ref-%d-%d", port, ++started); // (the name of one that is just being removed is taken)
        // (it crashes on a few commands: without a core written and its memory tested first that is
        // seen at once, and not when the disk has the time)
        auto r = execute(["docker", "run", "-d", "--rm", "--pull", "never", "--name", name, "--network", "host", "--memory", "4g",
            "--ulimit", "core=0",
            image, "timeout", "300", "docker-entrypoint.sh", "redis-server", "--bind", "127.0.0.1", "--port", port.to!string, "--save", "",
            // (to have deleted documents leave its statistics when we say so)
            "--enable-debug-command", "yes", "--crash-memcheck-enabled", "no", "--search-fork-gc-clean-threshold", "0"]);
        enforce(r.status == 0, "docker: " ~ r.output);
        enforce(eventually(() => ask(port, q("PING"))[0] == "PONG", 30.seconds, 20.msecs), "the reference does not come up");
        return this;
    }

    /// Whether the process ended.
    bool gone() { return execute(["docker", "inspect", "-f", "{{.State.Running}}", name]).output.strip != "true"; }

    void stop() { execute(["docker", "rm", "-f", "-v", name]); }
}

/// A connection whose replies keep all RESP2 and RESP3 types: `R.type` is the type byte, a map is
/// its keys and values in turn, a null is `_` (with the type it came as in `s`).
final class Wire
{
    private Client c;

    this(ushort port, int proto = 2)
    {
        c = new Client(port, 30.seconds);
        if (proto == 3)
            opCall("HELLO", 3);
    }

    void close() { c.close(); }
    void post(string[][] cmds...) { c.post(cmds); }

    R read()
    {
        auto l = c.line();
        immutable t = l[0];
        switch (t)
        {
        case '$', '=', '!':
            immutable n = l[1 .. $].to!long;
            return n < 0 ? R('_', [t]) : R(t, c.take(n));
        case '*', '~', '>', '%', '|':
            immutable n = l[1 .. $].to!long;
            if (n < 0)
                return R('_', [t]);
            auto r = R(t);
            foreach (_; 0 .. t == '%' || t == '|' ? 2 * n : n)
                r.a ~= read();
            return r;
        case '_':
            return R('_', "_");
        default:
            enforce("+-:,#(".canFind(t), "not RESP: " ~ l);
            return R(t, l[1 .. $]);
        }
    }

    R[] many(string[][] cmds...)
    {
        post(cmds);
        R[] r;
        foreach (_; cmds)
            r ~= read();
        return r;
    }

    R opCall(A...)(A args) { return many(q(args))[0]; }
}

/// A reply with its types, as text: equal texts are equal replies.
string typed(const R r)
{
    auto o = appender!string;
    void put(const R r)
    {
        o ~= r.type;
        if ("*~>%|".canFind(r.type))
        {
            o ~= "[";
            foreach (i, x; r.a)
            {
                if (i)
                    o ~= " ";
                put(x);
            }
            o ~= "]";
        }
        else
            o ~= visible(r.s);
        if ("$=!".canFind(r.type))
            o ~= "'";
    }

    put(r);
    return o[];
}

/// Control and non-ASCII bytes, `'` and `\` escaped.
string visible(const(char)[] s)
{
    import std.string : representation;

    auto o = appender!string;
    foreach (b; s.representation)
        if (b < 32 || b > 126 || b == '\'' || b == '\\')
            o ~= format("\\x%02x", b);
        else
            o ~= cast(char) b;
    return o[];
}

/// A command as text.
string shown(string[] cmd) { return cmd.map!(x => x.length > 120 ? visible(x[0 .. 120]) ~ "..." : visible(x)).join(" "); }

/// The value of a key in a map, or in a RESP2 list that stands for one.
R field(R m, string key)
{
    for (size_t i = 0; i + 1 < m.a.length; i += 2)
        if (m.a[i].s == key)
            return m.a[i + 1];
    return R('_', "_");
}

/// The reference and us, given the same commands.
final class Pair
{
    Wire theirs, ours;
    Report rep;
    int total;

    this(Report rep, ushort reference, ushort dreads, int proto = 2)
    {
        this.rep = rep;
        theirs = new Wire(reference, proto);
        ours = new Wire(dreads, proto);
    }

    void close()
    {
        theirs.close();
        ours.close();
    }

    /// The replies of both: [0] theirs, [1] ours.
    R[][2] many(string[][] cmds...)
    {
        // (a few at a time: a server that is not read from may stop reading)
        R[][2] r;
        foreach (some; cmds.chunks(64))
        {
            theirs.post(some);
            ours.post(some);
            foreach (_; some)
                r[0] ~= theirs.read();
            foreach (_; some)
                r[1] ~= ours.read();
        }
        return r;
    }

    R[2] opCall(A...)(A args)
    {
        auto r = many(q(args));
        return [r[0][0], r[1][0]];
    }

    /// Commands that only prepare: none may fail, on either.
    void setup(string[][] cmds...)
    {
        auto r = many(cmds);
        foreach (i, c; cmds)
            foreach (k, who; ["reference", "dreads"])
                enforce(!r[k][i].err, format("%s: %s: %s", who, shown(c), r[k][i]));
    }

    /// Note a failure unless these are equal.
    bool same(lazy string what, string theirs, string ours)
    {
        total++;
        if (theirs == ours)
            return true;
        // from a little before the first difference
        immutable at = max(0, cast(long) commonPrefix(theirs, ours).length - 30);
        static string part(string s, size_t at) { return (at ? "..." : "") ~ (s.length > at + 110 ? s[at .. at + 110] ~ "..." : s[at .. $]); }
        rep.fail(format("%s: dreads %s, redis %s", what, part(ours, at), part(theirs, at)));
        return false;
    }

    bool same(lazy string what, R[2] r) { return same(what, typed(r[0]), typed(r[1])); }
}

/// Random choices, the same for the same seed.
struct Random
{
    private Mt19937 g;

    this(uint seed) { g.seed(seed); }

    /// lo to hi, both included.
    int among(int lo, int hi) { return uniform!"[]"(lo, hi, g); }
    double real_(double lo, double hi) { return uniform(lo, hi, g); }
    bool chance(double p) { return uniform(0.0, 1.0, g) < p; }
    T pick(T)(T[] of...) { return of[uniform(0, $, g)]; }

    /// `n` different ones.
    T[] sample(T)(T[] of, size_t n)
    {
        auto a = of.dup;
        a.randomShuffle(g);
        return a[0 .. min(n, $)];
    }

    /// Normally distributed.
    double[] gauss(size_t n)
    {
        import std.math : cos, log, PI, sqrt;

        double[] r;
        foreach (_; 0 .. n)
            r ~= sqrt(-2 * log(1 - real_(0, 1))) * cos(2 * PI * real_(0, 1));
        return r;
    }
}

/// Run `job` for each number of shards in ARGS[0] (else `shards`), with a fresh dreads and one reference.
/// ARGS[1] is the seed, 1 if absent. `crashes`: it may end the reference, and so never shares one.
int compared(Env e, string name, int[] shards, void delegate(Report, Reference, Server, int shards, uint seed) job, bool crashes = false)
{
    if (e.args.length)
        shards = e.args[0].splitter(',').map!(x => x.to!int).array;
    immutable seed = e.args.length > 1 ? e.args[1].to!uint : 1;
    immutable borrowed = Shared.on && !crashes;
    auto redis = new Reference(borrowed ? Shared.reference : cast(ushort)(e.port + 1));
    scope (exit)
        if (!borrowed)
            redis.stop();
    if (!borrowed)
        redis.start();
    int bad;
    foreach (n; shards)
    {
        auto rep = new Report;
        auto s = Shared.on ? Server.shared_(Shared.of(n), e.dir) : new Server(e.bin, e.dir.buildPath(name), e.port, "--shards", n.to!string);
        scope (exit) s.stop();
        s.start(true).up();
        try
            job(rep, redis, s, n, seed);
        catch (Exception x)
            rep.fail(x.msg);
        if (!s.running)
            rep.fail("dreads is gone, see " ~ s.dir ~ "/log");
        bad |= rep.end(format("%s, %d shard(s), seed %d", name, n, seed));
        Client.closeAll();
    }
    return bad;
}

/// A vector as arguments: VALUES n x y...
string[] values(const double[] v...)
{
    return ["VALUES", v.length.to!string] ~ v.map!(x => format("%.17g", x)).array;
}

/// A vector as the bytes of a type.
string blob(T)(const double[] v...)
{
    string r;
    foreach (x; v)
    {
        T[1] one = [cast(T) x];
        r ~= cast(string)(cast(char[]) one[]).idup;
    }
    return r;
}
