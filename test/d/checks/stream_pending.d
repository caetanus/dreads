/// What a stream group has pending outlives the server: who has it, how many times, since when. [MODE,...] [SEED]
///
/// With 1 and 4 shards (and 4 threads): random reads, claims, acks, deletions, trims and groups
/// over several streams; after a kill -9, after BGREWRITEAOF and a kill -9, and through DUMP +
/// RESTORE and COPY, everything XPENDING and XINFO say has to be the same. Entries deleted and
/// still pending are in it too. Last, entries-read and lag against a model, and claims as Valkey
/// does them.
module checks.stream_pending;

import lib, threads;
import std.random : Mt19937, uniform, uniform01, unpredictableSeed;
import std.range : chunks, take, zip;
import std.typecons : Nullable, nullable, tuple;

private alias Rnd = Mt19937;

private bool contains(string text, string line) { return text.splitter("\r\n").canFind(line); }

/// A flat reply of names and values.
private R[string] pairs(R r)
{
    R[string] m;
    foreach (p; r.a.chunks(2))
        m[p[0].s] = p[1];
    return m;
}

/// Everything about a stream; the times apart, as moments.
private struct State
{
    string[] what;
    double[string] times;
}

private State state(Client c, string k)
{
    State s;
    auto info = c("XINFO", "STREAM", k).pairs;
    s.what = [c("XRANGE", k, "-", "+").toString] ~ ["last-generated-id", "entries-added", "max-deleted-entry-id"].map!(f => info[f].toString).array;
    foreach (r; c("XINFO", "GROUPS", k).a.sort!((a, b) => a.toString < b.toString))
    {
        immutable name = r.pairs["name"].s;
        auto pend = c("XPENDING", k, name, "-", "+", 10_000).a;
        double t = clock;
        foreach (p; pend)
            s.times[name ~ " " ~ p.a[0].s] = t - p.a[2].num / 1e3;
        auto who = c("XINFO", "CONSUMERS", k, name).a.map!pairs.array;
        t = clock;
        foreach (x; who)
        {
            immutable id = name ~ " " ~ x["name"].s, inactive = x["inactive"].num;
            s.times[id ~ " seen"] = t - x["idle"].num / 1e3;
            s.times[id ~ " active"] = inactive < 0 ? inactive : t - inactive / 1e3;
        }
        s.what ~= r.toString;
        s.what ~= pend.map!(p => format("%s %s %s", p.a[0], p.a[1], p.a[3])).join(", ");
        s.what ~= who.map!(x => format("%s %s", x["name"], x["pending"])).array.sort.join(", ");
    }
    return s;
}

private void same(string what, State want, State got, Report rep, bool seen = true)
{
    if (want.what != got.what)
    {
        rep.want(what ~ ", parts", got.what.length, want.what.length);
        foreach (p; zip(got.what, want.what))
            rep.want(what, p[0], p[1]);
    }
    else
        foreach (id, t; want.times)
        {
            if (!seen && (id.endsWith(" seen") || id.endsWith(" active")))
                continue; // (a log has these only as far as they come with a delivery)
            if (id in got.times && got.times[id] - t <= .3 && t - got.times[id] <= .3)
                continue;
            return rep.fail(format("%s: the times moved: %s by %.1f s", what, id, got.times.get(id, 0) - t));
        }
}

private T pick(T)(ref Rnd rnd, T[] from...) { return from[uniform(0, $, rnd)]; }

/// `n` random commands on a stream.
private void play(Client c, string k, int n, ref Rnd rnd)
{
    import std.datetime.systime : Clock;

    int last;
    string[] some() { return iota(uniform(1, 6, rnd)).map!(_ => format("%d-1", uniform(1, last + 2, rnd))).array; }
    foreach (_; 0 .. n)
    {
        immutable g = format("g%d", uniform(0, 3, rnd)), who = format("c%d", uniform(0, 4, rnd)), x = uniform01(rnd);
        if (x < .3 || !last)
        {
            last += uniform(1, 4, rnd);
            c("XADD", k, format("%d-1", last), "f", last, "g", "v".repeat(uniform(0, 40, rnd)).join);
        }
        else if (x < .38)
            c("XGROUP", "CREATE", k, g, pick(rnd, "0", "$"));
        else if (x < .6)
            c("XREADGROUP", "GROUP", g, who, "COUNT", uniform(1, 7, rnd), x < .4 ? ["NOACK"] : null, "STREAMS", k, x < .56 ? ">" : "0");
        else if (x < .75)
            c("XCLAIM", k, g, who, pick(rnd, 0, 0, 3, 60_000), some(), pick(rnd, null, q("JUSTID"), q("FORCE"), q("FORCE", "JUSTID"),
                    q("RETRYCOUNT", 7), q("IDLE", 5000), q("LASTID", format("%d-1", last)), q("TIME", (Clock.currTime.toUnixTime - 90) * 1000)));
        else if (x < .82)
            c("XAUTOCLAIM", k, g, who, pick(rnd, 0, 3, 60_000), "0", "COUNT", uniform(1, 6, rnd), x < .78 ? ["JUSTID"] : null);
        else if (x < .88)
            c("XACK", k, g, some());
        else if (x < .905)
        {
            auto ids = some();
            c(pick(rnd, ["XACKDEL", k, g], ["XDELEX", k]), pick(rnd, "KEEPREF", "DELREF", "ACKED"), "IDS", ids.length, ids);
        }
        else if (x < .94)
            c("XDEL", k, some());
        else if (x < .95)
            c("XTRIM", k, "MAXLEN", uniform(0, 12, rnd));
        else if (x < .97)
            c("XGROUP", pick(rnd, "CREATECONSUMER", "DELCONSUMER"), k, g, format("c%d", uniform(0, 6, rnd)));
        else if (x < .98)
            c("XGROUP", "SETID", k, g, some()[0], x < .975 ? ["ENTRIESREAD", "3"] : null);
        else if (x < .985)
            c("XGROUP", "DESTROY", k, g);
    }
}

private alias Count = Nullable!long;

/// entries-read and lag as Valkey 9.2 gives them (this agreed with it in 6000 random runs).
private struct Model
{
    static struct Group
    {
        long at;
        Count read;
    }

    long[] ids;
    long added, last, gone; // (gone: the highest id deleted)
    Group[] groups;

    bool holes(long at) const
    {
        if (!gone || !ids.length)
            return false;
        return at == 0 ? gone > ids[0] : gone > at || gone == at && at >= ids[0];
    }

    /// How many were added up to `id`, if that is known.
    Count upto(long id) const
    {
        if (!added || id > last)
            return Count.init;
        if (!ids.length || id == last)
            return Count(added);
        if (id < ids[0])
            return holes(id) ? Count.init : Count(added - ids.length);
        return id == ids[0] && gone < id ? Count(added - ids.length + 1) : Count.init;
    }

    void read(size_t g, int n)
    {
        auto x = &groups[g];
        foreach (id; ids.filter!(i => i > x.at).array.take(n))
        {
            x.read = !x.read.isNull && !holes(x.at) && x.at >= ids[0] ? Count(x.read.get + 1) : upto(id);
            x.at = id;
        }
    }

    Count lag(size_t g) const
    {
        immutable at = groups[g].at, read = groups[g].read;
        if (!added)
            return Count(0);
        if (!ids.length)
            return !read.isNull || at <= last ? Count(0) : Count.init;
        if (!read.isNull && at >= ids[0])
            return !holes(at) ? Count(added - read.get) : at == last ? Count(0) : Count.init;
        immutable u = upto(at);
        return u.isNull ? Count.init : Count(added - u.get);
    }
}

private string text(Count c) { return c.isNull ? "nil" : format(":%d", c.get); }

/// A random run against the model; what differs.
private string lags(Client c, ref Rnd rnd)
{
    Model m;
    m.groups = [Model.Group(0)];
    string[] log = ["XGROUP CREATE lag g0 0 MKSTREAM"];
    c.many(q("DEL", "lag"), log[0].split);
    foreach (_; 0 .. uniform(3, 26, rnd))
    {
        immutable o = uniform01(rnd);
        immutable g = uniform(0, m.groups.length, rnd);
        if (o < .4)
        {
            m.last += uniform(1, 3, rnd);
            m.added++;
            m.ids ~= m.last;
            log ~= format("XADD lag %d-0 f 1", m.last);
        }
        else if (o < .62)
        {
            immutable n = uniform(1, 4, rnd);
            m.read(g, n);
            log ~= format("XREADGROUP GROUP g%d c COUNT %d STREAMS lag >", g, n);
        }
        else if (o < .75 && m.last)
        {
            immutable id = uniform(1, m.last + 1, rnd);
            if (m.ids.canFind(id))
            {
                m.ids = m.ids.filter!(i => i != id).array;
                m.gone = max(m.gone, id);
            }
            log ~= format("XDEL lag %d-0", id);
        }
        else if (o < .85)
        {
            immutable n = uniform(0, 6, rnd);
            m.ids = m.ids[$ - min(n, $) .. $];
            log ~= format("XTRIM lag MAXLEN %d", n);
        }
        else if (m.groups.length < 4)
        {
            immutable at = pick(rnd, 0L, m.last, uniform(0, m.last + 2, rnd));
            immutable read = uniform(0, 3, rnd) ? Count.init : Count(uniform(0, m.added + 1, rnd));
            log ~= format("XGROUP CREATE lag g%d %d-0", m.groups.length, at) ~ (read.isNull ? "" : format(" ENTRIESREAD %d", read.get));
            m.groups ~= Model.Group(at, read);
        }
        else
            continue;
        auto r = c.many(log[$ - 1].split, q("XINFO", "GROUPS", "lag"));
        if (r[1].a.length != m.groups.length)
            return format("%d groups after %-(%s; %)", r[1].a.length, log);
        foreach (x; r[1].a.map!pairs)
        {
            immutable i = x["name"].s[1 .. $].to!size_t;
            immutable got = format("%s and %s", x["entries-read"], x["lag"]), want = format("%s and %s", m.groups[i].read.text, m.lag(i).text);
            if (got != want)
                return format("%s: %s, not %s, after %-(%s; %)", x["name"].s, got, want, log);
        }
    }
    return null;
}

/// XACKDEL and XDELEX. (6 entries: "a" has 1 to 4 pending, "b" has 1 and 2, "n" is at the end)
private void deletes(Client c, Report rep)
{
    foreach (x; [ // the command, its reply, the entries, pending in a, in b
            ["XACKDEL x a IDS 3 1 1 5", "[:1, :-1, :-1]", "23456", "234", "12"], ["XACKDEL x n IDS 1 1", "[:-1]", "123456", "1234", "12"],
            ["XACKDEL x a DELREF IDS 2 2 3", "[:1, :1]", "1456", "14", "1"], ["XACKDEL x a ACKED IDS 2 1 3", "[:2, :2]", "123456", "24", "12"],
            ["XDELEX x IDS 3 1 5 99", "[:1, :1, :-1]", "2346", "1234", "12"], ["XDELEX x DELREF IDS 2 1 99", "[:1, :-1]", "23456", "234", "2"],
            ["XDELEX x ACKED IDS 3 1 5 99", "[:2, :2, :-1]", "123456", "1234", "12"], ["XDELEX no IDS 2 1 2", "[:-1, :-1]", "123456", "1234", "12"],
            ["XACKDEL x a FOO IDS 1 1", "-ERR syntax error", "123456", "1234", "12"], ["XDELEX x IDS 2 1", "-ERR syntax error", "123456", "1234", "12"]])
    {
        c("DEL", "x");
        foreach (i; 1 .. 7)
            c("XADD", "x", format("%d-0", i), "f", "v");
        foreach (g; [["a", "0"], ["b", "0"], ["n", "$"]])
            c("XGROUP", "CREATE", "x", g);
        c("XREADGROUP", "GROUP", "a", "c", "COUNT", 4, "STREAMS", "x", ">");
        c("XREADGROUP", "GROUP", "b", "c", "COUNT", 2, "STREAMS", "x", ">");
        string ids(R r) { return r.a.map!(e => e.a[0].s[0 .. 1]).join; }
        immutable r = c(x[0].split).toString;
        rep.want(x[0], [r, ids(c("XRANGE", "x", "-", "+")), ids(c("XPENDING", "x", "a", "-", "+", 99)), ids(c("XPENDING", "x", "b", "-", "+", 99))], x[1 .. $]);
    }
}

/// Claims and the like as Valkey has them.
private void claims(Client c, Report rep)
{
    string counts() { return c("XPENDING", "x", "g", "-", "+", 9).a.map!(e => format("%s %s %s", e.a[0], e.a[1], e.a[3].s)).join(", "); }
    string group(string field) { return c("XINFO", "GROUPS", "x").a.map!(g => g.pairs.get(field, R.init).toString).join; }

    c("DEL", "x");
    foreach (i; 1 .. 6)
        c("XADD", "x", format("%d-1", i), "f", i);
    c("XGROUP", "CREATE", "x", "g", "0");
    c("XREADGROUP", "GROUP", "g", "a", "COUNT", 3, "STREAMS", "x", ">");
    c("XREADGROUP", "GROUP", "g", "a", "COUNT", 2, "STREAMS", "x", "0");
    rep.want("history is a delivery", counts, "1-1 a 2, 2-1 a 2, 3-1 a 1");
    c("XCLAIM", "x", "g", "b", 0, "4-1", "FORCE", "JUSTID");
    c("XCLAIM", "x", "g", "b", 0, "5-1", "FORCE");
    rep.want("forced", counts.findSplit("3-1 a 1, ")[2], "4-1 b 1, 5-1 b 2");
    rep.want("an id said twice", c("XCLAIM", "x", "g", "b", 0, "1-1", "1-1", "JUSTID").toString, "[1-1, 1-1]");
    sleep(30.msecs); // (it has to be idle for 20)
    rep.want("claimed once", c("XCLAIM", "x", "g", "b", 20, "1-1", "1-1", "JUSTID").toString, "[1-1]");
    c("XCLAIM", "x", "g", "b", 0, "1-1", "bad", "LASTID", "5-1");
    rep.want("a claim refused moves nothing", group("last-delivered-id"), "3-1");
    c("XGROUP", "SETID", "x", "g", "2-1", "ENTRIESREAD", 2);
    rep.want("SETID", group("entries-read"), ":2");
    c("XGROUP", "SETID", "x", "g", "2-1");
    rep.want("SETID without it", group("entries-read"), "nil");
}

/// Kill it and start it again; a new client.
private Client again(Server s)
{
    s.stop();
    s.start().up;
    return new Client(s.port);
}

/// A reader that finds nothing and waits: its consumer is made, told to who watches, and kept.
private Client waits(Client c, Server s, bool threads, Report rep)
{
    static immutable wait = ["XREADGROUP", "GROUP", "g", "waits", "BLOCK", "0", "STREAMS", "w", ">"];
    static immutable counters = ["blocked_clients:1", "total_blocking_keys:1", "total_blocking_keys_on_nokey:1"];
    string clients() { return c("INFO", "clients").s; }

    c("XGROUP", "CREATE", "w", "g", "$", "MKSTREAM");
    c("WATCH", "w");
    new Client(s.port).post(wait.dup);
    string who() { return c("XINFO", "CONSUMERS", "w", "g").a.map!(x => x.a[1].s).join(" "); }
    if (!eventually(() => who == "waits"))
        rep.fail("a blocked reader makes no consumer");
    if (!threads && !eventually(() => counters.all!(f => clients.contains(f)), 2.seconds))
        rep.fail(format("INFO has no %s", counters.filter!(f => !clients.contains(f))));
    if (!c.atomic(q("PING")).nil)
        rep.fail("a consumer made by a blocked reader does not abort WATCH");
    c = again(s);
    rep.want("the blocked reader's consumer", who, "waits");
    auto b = new Client(s.port);
    b.post(wait.dup);
    if (threads)
        sleep(100.msecs); // (it does not count who waits)
    else if (!eventually(() => clients.contains(counters[0])))
        rep.fail("the reader does not wait");
    c("XGROUP", "DESTROY", "w", "g");
    rep.want("who waited in a group that is gone", b.read().toString, "-NOGROUP No such key 'w' or consumer group 'g' in XREADGROUP with GROUP option");
    return c;
}

private void one(Server s, bool threads, ref Rnd rnd, Report rep)
{
    s.start(true).up;
    auto c = new Client(s.port);
    auto keys = iota(24).map!(i => format("s%d", i)).array;
    foreach (k; keys)
        play(c, k, uniform(5, 121, rnd), rnd);
    c.many(q("XGROUP", "CREATE", "bare", "g", "0", "MKSTREAM"), q("XGROUP", "DESTROY", "bare", "g"),
            q("XGROUP", "CREATE", "bare2", "g", "0", "MKSTREAM"), q("XGROUP", "CREATECONSUMER", "bare2", "g", "idle"),
            q("XADD", "bare3", "9-9", "f", "v"), q("XDEL", "bare3", "9-9"), q("XADD", "big", "1-0", "f", "v"), q("XGROUP", "CREATE", "big", "g", "0"));
    if (threads)
        c.many(iota(2, 1501).map!(i => q("XADD", "big", format("%d-0", i), "f", i)).array);
    else
        c("EVAL", "for i=2,1500 do redis.call('XADD',KEYS[1],i..'-0','f',i) end", 1, "big");
    c("XREADGROUP", "GROUP", "g", "a", "COUNT", 1000, "STREAMS", "big", ">");
    c("XAUTOCLAIM", "big", "g", "b", 0, "300-0", "COUNT", 400);
    c("XTRIM", "big", "MAXLEN", 1200);
    keys ~= ["bare", "bare2", "bare3", "big"];

    State[string] all() { return keys.map!(k => tuple(k, state(c, k))).assocArray; }
    auto before = all;
    if (before.byValue.map!(x => x.times.length).sum <= 1000)
        rep.fail("nothing pending: the test tests nothing");
    foreach (k; keys)
    {
        immutable copy = "{" ~ k ~ "}-copy", restored = "{" ~ k ~ "}-restored";
        c("COPY", k, copy);
        same("COPY of " ~ k, before[k], state(c, copy), rep);
        rep.want("RESTORE of " ~ k, c("RESTORE", restored, 0, c("DUMP", k).s).s, "OK");
        same("DUMP + RESTORE of " ~ k, before[k], state(c, restored), rep);
    }
    keys ~= keys.map!(k => "{" ~ k ~ "}-restored").array;
    foreach (when; ["kill -9", "BGREWRITEAOF"])
    {
        before = all;
        sleep(1.seconds); // (what is as of the restart shows)
        if (when == "BGREWRITEAOF")
        {
            c("BGREWRITEAOF");
            if (!eventually(() => c("INFO", "persistence").s.canFind("aof_rewrite_in_progress:0")))
                rep.fail("the rewrite does not end");
        }
        c = again(s);
        foreach (k; keys)
            same(when ~ ", " ~ k, before[k], state(c, k), rep, when != "kill -9");
    }
    foreach (_; 0 .. 300)
        if (auto bad = lags(c, rnd))
        {
            rep.fail(bad);
            break;
        }
    deletes(c, rep);
    c = waits(c, s, threads, rep);
    claims(c, rep);
    if (!s.running)
        rep.fail("the server died");
}

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : withThreads(e, "1", "4"))
    {
        auto rep = new Report;
        immutable seed = e.args.length > 1 ? e.args[1].to!uint : unpredictableSeed;
        auto rnd = Rnd(seed);
        auto s = new Server(e.bin, format("%s/spend-%s", e.dir, mode), cast(ushort)(e.port + 200 * i), ["--appendonly", "yes"] ~ options(mode));
        scope (exit) s.stop();
        try
            one(s, mode[0] == 'T', rnd, rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(rep.ok ? mode : format("%s (seed %d)", mode, seed)) == 0;
    }
    return !ok;
}
