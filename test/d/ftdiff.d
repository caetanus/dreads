/// The Query Engine (FT.*) against a stock redis:8: the same commands go to both, and the replies
/// must be the same, RESP types included, but for what redis:8 itself leaves without an order.
///
/// Every check takes [SHARDS,...] [seed=N,...] [n=QUERIES] [skew=A=>B] [all] (print every difference,
/// not nine). The servers under test (one per SHARDS, 1 and 4 if not said) are asked at once and
/// compared with one reference, a container of our own. `skew` replaces A (^A: only where it is a
/// whole argument) with B in what goes to dreads alone: the way to see a check fail.
module ftdiff;

public import lib;
import core.time : MonoTime;
import eventcore.driver : IOMode;
import std.exception : enforce;
import refdiff : Reference;
import std.utf : byCodeUnit, byDchar;
public import std.range : chunks;
import std.random : Mt19937, uniform, uniform01, randomShuffle;
import std.string : toUpper;
import vibe.core.net : connectTCP, TCPConnection, WaitForDataStatus;

/// A reply with its RESP types. A map is its keys and values in a row.
struct V
{
    char t;
    string s;
    V[] a;
    bool nil;

    string toString() const
    {
        if (nil)
            return t ~ "nil";
        if (t.among('*', '~', '>', '%'))
            return t ~ "[" ~ a.map!(x => x.toString).join(" ") ~ "]";
        return t ~ s;
    }

    /// The value under a name, in a map or in a list of names and values. Null if there is none.
    const(V)* opBinaryRight(string op : "in")(string name) const
    {
        for (size_t i = 0; i + 1 < a.length; i += 2)
            if (a[i].s == name)
                return &a[i + 1];
        return null;
    }
}

/// Names and values of a map (or of a list used as one).
alias Pair = const(V)[];
/// ditto
Pair[] pairs(const V v) { return v.a.chunks(2).filter!(p => p.length == 2).map!(p => p[0 .. $]).array; }

/// A connection that keeps the types (`lib.Client` does not).
final class Typed
{
    private TCPConnection sock;
    private char[] buf;
    private size_t pos;

    this(ushort port, int proto)
    {
        sock = connectTCP("127.0.0.1", port);
        sock.tcpNoDelay = true;
        post([q("HELLO", proto)]);
        enforce(read().t != '-', "HELLO refused");
    }

    void close() { sock.close(); }

    void post(const string[][] cmds)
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
        sock.write(cast(const(ubyte)[]) o[]);
    }

    private void more()
    {
        enforce(sock.waitForDataEx(30.seconds) == WaitForDataStatus.dataAvailable, "no answer, or the connection was closed");
        char[65_536] t = void;
        immutable n = sock.read(cast(ubyte[]) t[], IOMode.once);
        if (pos == buf.length)
        {
            buf.length = pos = 0;
            buf.assumeSafeAppend;
        }
        buf ~= t[0 .. n];
    }

    private string line()
    {
        for (size_t seen = 0;;)
        {
            immutable i = (cast(const(ubyte)[]) buf[pos + seen .. $]).countUntil(cast(const(ubyte)[]) "\r\n"); // (it may be no UTF-8)
            if (i >= 0)
            {
                auto l = buf[pos .. pos + seen + i].idup;
                pos += seen + i + 2;
                enforce(l.length, "not RESP: an empty line, before " ~ buf[pos .. min($, pos + 200)].idup);
                return l;
            }
            seen = max(1, buf.length - pos) - 1; // (the end may be between the two)
            more();
        }
    }

    V read()
    {
        auto l = line();
        immutable t = l[0];
        if (t.among('+', '-', ',', '(', '#', ':'))
            return V(t, l[1 .. $]);
        immutable n = t == '_' ? -1 : l[1 .. $].to!long;
        if (n < 0)
            return V(t, null, null, true);
        if (t.among('$', '=', '!'))
        {
            while (buf.length - pos < n + 2)
                more();
            auto s = buf[pos .. pos + n].idup;
            pos += n + 2;
            return V(t, s);
        }
        enforce(t.among('*', '~', '>', '%'), "not RESP: " ~ l);
        V v = V(t);
        foreach (_; 0 .. n * (t == '%' ? 2 : 1))
            v.a ~= read();
        return v;
    }
}

/// The random choices of a check, all from the printed seed.
struct Rnd
{
    Mt19937 g;

    /// True with probability `x`.
    bool chance(double x) { return uniform01(g) < x; }
    /// One in `0 .. 1`: for a choice among cases of unequal weight.
    double part() { return uniform01(g); }
    /// Both ends included.
    int between(int lo, int hi) { return uniform!"[]"(lo, hi, g); }
    double real_(double lo, double hi) { return uniform(lo, hi, g); }
    T one(T)(T[] a...) { return a[uniform(0, a.length, g)]; }
    /// `n` different ones, in any order.
    T[] some(T)(T[] a, size_t n)
    {
        auto x = a.dup;
        randomShuffle(x, g);
        return x[0 .. min(n, $)];
    }

    /// `lo` to `hi` of them (some twice), in a row.
    string words(string[] a, int lo, int hi, string sep = " ") { return iota(between(lo, hi)).map!(_ => one(a)).join(sep); }
}

/// The keys of FT.INFO that both have.
enum INFO = ["index_name", "index_options", "index_definition", "attributes", "num_docs", "hash_indexing_failures",
        "num_terms", "indexing", "percent_indexed", "Index Errors"];

/// The reference, the servers under test, and the comparison.
final class Diff
{
    Report rep;
    Rnd rnd;
    int n; /// (how many random queries, 0 if not said)
    string[] names; /// of the servers; the reference first
    int proto = 2; /// what the next commands are asked with
    size_t checks, errors, known; /// (errors: replies that are one at the reference too)
    string[] info = INFO;
    private Typed[][int] conns;
    private string[] skew;
    private bool chatty;

    private void run(Env e, string name, string[] shards, scope void delegate(Diff) body_)
    {
        auto r = new Reference(e.port);
        Server[] servers;
        scope (exit)
        {
            foreach (c; conns.byValue.joiner)
                c.close();
            foreach (s; servers)
                s.stop();
            if (!Shared.on)
                r.stop();
        }
        try
        {
            names = ["redis"];
            ushort[] ports = [Shared.on ? Shared.reference : e.port];
            if (!Shared.on)
                r.start();
            foreach (i, s; shards)
            {
                ports ~= Shared.on ? Shared.of(s.to!int) : cast(ushort)(e.port + 1 + i);
                servers ~= (Shared.on ? Server.shared_(ports[$ - 1], e.dir) : new Server(e.bin, format("%s/%s-%s", e.dir, name, s),
                        ports[$ - 1], "--shards", s)).start(true);
                names ~= s ~ " shard(s)";
            }
            foreach (s; servers)
                s.up;
            foreach (p; [2, 3])
                foreach (i; 0 .. names.length)
                    conns[p] ~= new Typed(ports[i], p);
            all([q("FLUSHDB")]); // (what one before us left, if they are shared)
            body_(this);
            if (errors * 2 > checks)
                rep.fail("most of what was asked is an error");
        }
        catch (Exception x)
            rep.fail(x.msg);
    }

    /// What each server answers to each command: `[command][server]`. All are asked at once.
    V[][] all(const string[][] cmds)
    {
        auto r = new V[][](cmds.length, names.length);
        size_t at;
        foreach (part; cmds.chunks(64)) // (so few that nobody waits for us to read)
        {
            foreach (i, c; conns[proto])
                c.post(i && skew.length ? part.map!(x => x.map!(w => skewed(w)).array).array : part);
            foreach (i, c; conns[proto])
                foreach (j; 0 .. part.length)
                    r[at + j][i] = c.read();
            at += part.length;
        }
        return r;
    }

    private string skewed(string w)
    {
        return skew[0].startsWith("^") ? (w == skew[0][1 .. $] ? skew[1] : w) : w.replace(skew[0], skew[1]);
    }

    /// ditto, for one
    V[] both(const string[] cmd) { return all([cmd])[0]; }

    /// One server's answer.
    V only(size_t server, const string[] cmd)
    {
        auto c = conns[proto][server];
        c.post([cmd]);
        return c.read();
    }

    /// Note a failure unless server `i` has what the reference has.
    bool want(string what, size_t i, string reference, string got)
    {
        checks++;
        if (reference == got)
            return true;
        immutable at = max(0L, cast(long) reference.byCodeUnit.commonPrefix(got.byCodeUnit).length - 80);
        string near(string s) { return at >= s.length ? "(ends)" : s[at .. min($, at + 240)]; }
        auto line = format("%s, RESP%d, %s:\n         redis  %s\n         dreads %s", names[i], proto,
                what.byDchar.map!(c => c < ' ' || c > '~' && c < 0xA0 ? '?' : c).to!string.cut, near(reference).escaped, near(got).escaped);
        rep.fail(line);
        if (chatty)
            note(line);
        return false;
    }

    /// Run them everywhere; the replies must be the same, as `as` writes them. A difference that
    /// `but` says is known is counted, no more.
    void same(const string[][] cmds, scope string delegate(const V, const string[]) as = null,
            scope bool delegate(size_t server, const V reference, const V got, const string[]) but = null)
    {
        foreach (j, r; all(cmds))
        {
            errors += r[0].t == '-';
            immutable w = as ? as(r[0], cmds[j]) : usual(r[0], cmds[j]);
            foreach (i; 1 .. r.length)
            {
                immutable got = as ? as(r[i], cmds[j]) : usual(r[i], cmds[j]);
                if (got != w && but && but(i, r[0], r[i], cmds[j]))
                    known++;
                else
                    want(cmds[j].join(" "), i, w, got);
            }
        }
    }

    /// The same where some are known to differ: not more than such a part of them, on any server.
    void nearly(const string[][] cmds, double part, scope string delegate(const V, const string[]) as)
    {
        auto bad = new size_t[names.length];
        foreach (j, r; all(cmds))
            foreach (i; 1 .. r.length)
                if (as(r[0], cmds[j]) != as(r[i], cmds[j]))
                {
                    bad[i]++;
                    if (chatty)
                        note(format("%s, known? %-(%s %)\n         redis  %s\n         dreads %s", names[i], cmds[j], r[0].toString.cut, r[i].toString.cut));
                }
        known += bad.sum;
        foreach (i; 1 .. bad.length)
            if (bad[i] > part * cmds.length)
                rep.fail(format("%s: %d of %d differ where only a few are known to", names[i], bad[i], cmds.length));
    }

    /// How a reply is compared when nothing else is said.
    string usual(const V v, const string[] cmd)
    {
        switch (cmd[0])
        {
        case "FT.SEARCH": return searched(v, cmd);
        case "FT.INFO": return informed(v, info);
        case "FT._LIST": return v.t ~ v.a.map!(x => x.toString).array.sort.join(" ");
        default: return v.toString;
        }
    }

    /// Make an index everywhere, and wait until it is ready: redis:8 looks through the keyspace
    /// behind our back, and what is written meanwhile would come in twice.
    void index(const string[] spec)
    {
        foreach (i, v; both(["FT.CREATE"] ~ spec))
            enforce(v.t == '+', format("%s: FT.CREATE %-(%s %): %s", names[i], spec, v));
        foreach (i; 0 .. names.length)
            enforce(eventually({
                auto v = only(i, q("FT.INFO", spec[0]));
                enforce(v.t != '-', names[i] ~ ": FT.INFO: " ~ v.s);
                return ("indexing" in v).s.to!double == 0 && ("percent_indexed" in v).s.to!double == 1;
            }), "the index is never ready");
    }

    /// Write them everywhere, one after the other: documents that score the same come in the order
    /// they were indexed in, and shards take what is sent at once in an order of their own. An
    /// error is an exception.
    void put(const string[][] cmds)
    {
        foreach (c; cmds)
            foreach (i, v; both(c))
                enforce(v.t != '-', format("%s: %-(%s %): %s", names[i], c, v));
    }
}

private string escaped(string s) { return s.byDchar.map!(c => c < ' ' || c == 0xFFFD ? '.' : c).to!string; }

/// A document's fields when sorted: redis:8 gives the same document with another order of those
/// after the first for ASC and DESC.
private string fields(const V v)
{
    if (!v.t.among('*', '%') || v.a.length == 0 || v.a.length % 2)
        return v.toString;
    auto p = v.pairs.map!(x => x[0].toString ~ " " ~ x[1].toString).array;
    p[1 .. $].sort;
    return v.t ~ "[" ~ p.join(" ") ~ "]";
}

/// An FT.SEARCH reply: a set unless there is a SORTBY; only its size if it is one page of a set.
string searched(const V v, const string[] cmd)
{
    if (!v.t.among('*', '%'))
        return v.toString;
    auto up = cmd.map!toUpper.array;
    bool has(string s) { return up[2 .. $].canFind(s); }
    immutable sorted = has("SORTBY"), ret = up.countUntil("RETURN"), lim = up.countUntil("LIMIT");
    long from = 0;
    if (lim >= 0 && lim + 2 < cmd.length)
        try
            from = cmd[lim + 1].to!long;
        catch (Exception)
        {
        }
    string total;
    string[] docs;
    bool page = from > 0;
    if (v.t == '*')
    {
        immutable per = 1 + has("WITHSCORES") + has("WITHPAYLOADS") + has("WITHSORTKEYS") + (!has("NOCONTENT") && !(ret >= 0 && cmd[ret + 1] == "0"));
        total = v.a[0].toString;
        docs = v.a[1 .. $].chunks(per).map!(d => d.map!(x => sorted ? fields(x) : x.toString).join(" ")).array;
        page |= v.a[0].t == ':' && v.a[0].s.to!long > docs.length + from;
    }
    else
    {
        total = v.pairs.filter!(p => p[0].s != "results").map!(p => p[0].toString ~ " " ~ p[1].toString).join(" ");
        foreach (d; ("results" in v).a)
            docs ~= sorted && d.t == '%' ? d.pairs.map!(p => p[0].toString ~ " " ~ (p[0].s == "extra_attributes" ? fields(p[1]) : p[1].toString)).join(" ") : d.toString;
    }
    if (sorted)
        return total ~ " | " ~ docs.join(" | ");
    if (page)
        return format("%s, a page of %d", total, docs.length);
    return total ~ " | " ~ docs.sort.join(" | ");
}

/// A reply whose maps are in any order.
string unordered(const V v)
{
    if (v.nil || !v.t.among('*', '~', '>', '%'))
        return v.toString;
    return v.t ~ "[" ~ (v.t == '%' ? v.pairs.map!(p => unordered(p[0]) ~ " " ~ unordered(p[1])).array.sort.join(" ") : v.a.map!unordered.join(" ")) ~ "]";
}

/// An FT.INFO reply: those keys.
string informed(const V v, const string[] keys)
{
    return v.t == '-' ? v.toString : v.pairs.filter!(p => keys.canFind(p[0].s)).map!(p => p[0].s ~ " " ~ p[1].toString).join(" ");
}

/// Numbers as bytes, for a vector field.
string blob(const float[] f...) { return (cast(const(char)[]) f).idup; }

/// Start everything, run `body_`, print the outcome; for each seed.
int differ(Env e, string name, int n, scope void delegate(Diff) body_)
{
    uint[] seeds = [1];
    auto shards = ["1", "4"];
    string[] skew;
    bool chatty;
    foreach (a; e.args)
    {
        if (a.startsWith("seed="))
            seeds = a[5 .. $].split(",").to!(uint[]);
        else if (a.startsWith("n="))
            n = a[2 .. $].to!int;
        else if (a.startsWith("skew="))
            skew = a[5 .. $].split("=>");
        else if (a == "all")
            chatty = true;
        else
            shards = a.split(",");
    }
    int bad;
    foreach (seed; seeds)
    {
        auto d = new Diff;
        d.rep = new Report;
        d.n = n;
        d.skew = skew;
        d.chatty = chatty;
        d.rnd.g.seed(seed);
        d.run(e, name, shards, body_);
        bad += d.rep.end(format("%s, seed %d: %d comparisons, %d with an error%s", name, seed, d.checks, d.errors,
                d.known ? format(", %d more known to differ", d.known) : ""));
    }
    return bad != 0;
}
