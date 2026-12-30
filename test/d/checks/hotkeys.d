/// HOTKEYS: the keys with the most traffic and time, whichever shard has them, as redis 8.10.2 tells them; nothing
/// is counted before START nor after STOP, and SLOWLOG does not take what HOTKEYS wants timed. [MODE,...]
module checks.hotkeys;

import lib, modes, state;
import core.thread : Thread;

private immutable REFUSED = [
    "HOTKEYS" : "wrong number of arguments for 'hotkeys' command",
    "HOTKEYS START" : "METRICS parameter is required",
    "HOTKEYS START METRICS" : "METRICS parameter is required",
    "HOTKEYS START COUNT 5 METRICS 1 CPU" : "METRICS parameter is required",
    "HOTKEYS START METRICS 0 CPU" : "METRICS count must be > 0 and <= 2",
    "HOTKEYS START METRICS x CPU" : "METRICS count must be > 0 and <= 2",
    "HOTKEYS START METRICS 3 CPU NET CPU" : "METRICS count must be > 0 and <= 2",
    "HOTKEYS START METRICS 1 FOO" : "METRICS no valid metrics passed. Supported: CPU|NET",
    "HOTKEYS START METRICS 2 CPU CPU" : "METRICS CPU defined more than once!",
    "HOTKEYS START METRICS 2 CPU" : "METRICS count does not match number of metric types provided",
    "HOTKEYS START METRICS 1 CPU COUNT 0" : "COUNT must be between 1 and 64",
    "HOTKEYS START METRICS 1 CPU COUNT 65" : "COUNT must be between 1 and 64",
    "HOTKEYS START METRICS 1 CPU COUNT abc" : "COUNT must be between 1 and 64",
    "HOTKEYS START METRICS 1 CPU DURATION 0" : "DURATION must be between 1 and 1000000",
    "HOTKEYS START METRICS 1 CPU DURATION 1000001" : "DURATION must be between 1 and 1000000",
    "HOTKEYS START METRICS 1 CPU SAMPLE 0" : "SAMPLE ratio must be positive",
    "HOTKEYS START METRICS 1 CPU SAMPLE 2147483648" : "SAMPLE ratio must be positive",
    "HOTKEYS START METRICS 1 CPU SLOTS 1 0" : "SLOTS parameter cannot be used in non-cluster mode",
    "HOTKEYS START METRICS 1 CPU FOO" : "syntax error",
    "HOTKEYS START METRICS 1 CPU NET" : "syntax error",
    "HOTKEYS START METRICS 1 CPU COUNT" : "syntax error",
    "HOTKEYS START METRICS 1 CPU METRICS 1 NET" : "syntax error",
];

/// Commands, and the bytes that each key had of them.
private immutable string[2][] BYTES = [
    ["PING", ""], ["GET a", "a 25"], ["SET a 1", "a 32"], ["MSET {a}1 1 {a}22 22", "{a}1 27 {a}22 27"], ["MGET a a a", "a 54"],
    ["SET a 1;LPUSH a 1", "a 129"], ["GET", ""], ["FOO a", ""], ["SET a 1 FOO", "a 55"], ["SUNION a a a", "a 39"],
    ["OBJECT ENCODING a", "a 42"], ["PUBLISH ch m", ""], ["KEYS *", ""], ["SELECT 1;SET a 1;SELECT 0;SET a 1", "a 64"],
    ["MULTI;SET a 1;GET a;EXEC", "a 59"], ["RENAME {a}1 {a}2", "{a}1 27 {a}2 27"],
];

private struct Told
{
    R[string] all;
    long num(string f) { return all[f].num; }
    string keys(string by = "net-bytes") { return all["by-" ~ by].a.map!(x => x.s.length ? x.s : x.num.to!string).join(" "); }
}

private Told get(Client c)
{
    Told t;
    auto g = c("HOTKEYS", "GET").a[0].a;
    foreach (i; 0 .. g.length / 2)
        t.all[g[2 * i].s] = g[2 * i + 1];
    return t;
}

private void fresh(Client c, string how = "METRICS 2 CPU NET")
{
    c("HOTKEYS", "STOP");
    c("HOTKEYS", "RESET");
    auto r = c(("HOTKEYS START " ~ how).split(" "));
    if (r.toString != "OK")
        throw new Exception("HOTKEYS START " ~ how ~ ": " ~ r.toString);
}

int run(Env e)
{
    auto rc = each(e, "hotkeys", ALL, (r, mode, port, srv) {
        auto c = new Client(port, 10.seconds), other = new Client(port, 10.seconds);
        foreach (l, why; REFUSED)
            r.want(l, c(l.split(" ")).toString, "-ERR " ~ why);
        r.want("no session", [c("HOTKEYS", "GET"), c("HOTKEYS", "STOP")].map!(x => x.nil).array, [true, true]);
        r.want("nothing to forget", c("HOTKEYS", "RESET").toString, "OK");
        c("CONFIG", "SET", "slowlog-log-slower-than", 5_000_000);

        foreach (b; BYTES)
        {
            c("FLUSHALL");
            fresh(c);
            foreach (l; b[0].split(";"))
                c(l.split(" "));
            r.want(b[0], get(other).keys, b[1]);
        }
        r.want("one at a time", c("HOTKEYS", "START", "METRICS", 1, "CPU").toString, "-ERR hotkey tracking session already in progress");
        r.want("not while it goes on", c("HOTKEYS", "RESET").toString, "-ERR hotkey tracking session in progress, stop tracking first");

        // all shards together; the first COUNT
        fresh(c, "METRICS 2 CPU NET COUNT 5");
        foreach (k; 0 .. 40)
            c.many(iota(10 * (k + 1)).map!(i => q("SET", format("k%02d", k), "0123456789")).array);
        auto t = get(other);
        enum ONE = 44; // a SET of k00
        r.want("the first five", t.keys, iota(5).map!(i => format("k%d %d", 39 - i, 10 * (40 - i) * ONE)).join(" "));
        r.want("of all", t.num("net-bytes-all-commands-all-slots"), 10 * 820 * ONE);
        r.want("nothing left out", t.num("total-net-bytes"), 10 * 820 * ONE);
        r.want("it took time", t.num("all-commands-all-slots-us") > 0 && t.all["by-cpu-time-us"].a.length == 10, true);
        r.want("going on", [t.num("tracking-active"), t.num("sample-ratio")], [1L, 1]);
        r.want("the slots", t.all["selected-slots"].toString, "[[:0, :16383]]");
        r.want("STOP", c("HOTKEYS", "STOP").toString, "OK");
        c("SET", "k00", "0123456789");
        auto after = get(other);
        r.want("nothing after STOP", after.num("net-bytes-all-commands-all-slots"), 10 * 820 * ONE);
        r.want("over", after.num("tracking-active"), 0);
        r.want("the log has none of it", c("SLOWLOG", "LEN").toString, ":0");

        // one of so many
        fresh(c, "METRICS 1 NET SAMPLE 10");
        foreach (i; 0 .. 20)
            c.many(iota(1000).map!(j => q("SET", format("k%02d", j % 5), "0123456789")).array);
        t = get(other);
        r.want("all of them", t.num("net-bytes-all-commands-all-slots"), 20_000 * ONE);
        immutable part = t.num("total-net-bytes") / ONE;
        r.want("about 2000 looked at", part > 1700 && part < 2300, true);
        r.want("no time asked for", ("by-cpu-time-us" in t.all) is null && ("total-cpu-time-sys-ms" in t.all) is null, true);

        // far more keys than there are places for
        fresh(c, "METRICS 1 NET COUNT 3");
        foreach (i; 0 .. 60)
        {
            c.many(iota(1000).map!(j => q("SET", format("few%06d", i * 1000 + j), "x")).array);
            c.many(iota(300).map!(j => q("SET", format("hot%d", j % 3), "0123456789")).array);
        }
        t = get(other);
        r.want("the three", t.all["by-net-bytes"].a.map!(x => x.s).filter!(s => s.startsWith("hot")).array.sort.array, ["hot0", "hot1", "hot2"]);
        r.want("never more than it had", t.all["by-net-bytes"].a.filter!(x => x.s.length == 0).all!(x => x.num <= 6000 * 46 && x.num > 5000 * 46), true);

        // who waits, and a script by the keys it is given (not those it takes)
        fresh(c, "METRICS 1 NET");
        c.post(q("BLPOP", "wq", 5));
        Thread.sleep(100.msecs);
        other("RPUSH", "wq", "v");
        cast(void) c.read;
        r.want("BLPOP and RPUSH", get(other).keys.startsWith("wq "), true);
        if (mode != "T4") // (no scripts there)
        {
            fresh(c, "METRICS 2 CPU NET");
            c("EVAL", `redis.call("SET",KEYS[1],1) redis.call("GET",KEYS[1]) return 1`, 1, "sk");
            // (with raft what it wrote is a command of its own in the log)
            r.want("a script", get(other).keys, mode.startsWith("raft") ? "sk 135" : "sk 102");
            r.want("not from a script", c("EVAL", `return redis.call("HOTKEYS","GET")`, 0).err, true);
        }

        // it stops by itself
        fresh(c, "METRICS 1 NET DURATION 1");
        c("SET", "d", 1);
        Thread.sleep(1200.msecs);
        c("SET", "d", 1);
        t = get(other);
        r.want("over by itself", [t.num("tracking-active"), t.num("collection-duration-ms")], [0L, 1000]);
        r.want("what came later is not in it", t.keys, "d 32");
        r.want("nothing to stop", c("HOTKEYS", "STOP").nil, true);
        r.want("a new one", c("HOTKEYS", "START", "METRICS", 1, "NET").toString, "OK");
        r.want("begins with nothing", get(other).keys, "");
        c("HOTKEYS", "STOP");
        r.want("RESET", c("HOTKEYS", "RESET").toString, "OK");
        r.want("forgotten", c("HOTKEYS", "GET").nil, true);

        c("ACL", "SETUSER", "u", "on", ">p", "~*", "+@all", "-@dangerous");
        other("AUTH", "u", "p");
        r.want("not for everybody", other("HOTKEYS", "GET").toString.startsWith("-NOPERM"), true);
    });
    return rc | slots(e);
}

/// In a cluster: some slots only.
private int slots(Env e)
{
    import std.path : buildPath;

    auto r = new Report;
    immutable port = cast(ushort)(e.port + 40);
    auto s = new Server(e.bin, e.dir.buildPath("hotkeys-cluster"), port, "--cluster-enabled", "yes", "--cluster-nodes",
        format("0-16000@127.0.0.1:%d,16001-16383@127.0.0.1:%d", port, port + 1));
    scope (exit)
        s.stop;
    s.start(true).up;
    auto c = new Client(port, 10.seconds);
    foreach (l, why; ["0" : "SLOTS count must be between 1 and 16384", "x 5" : "SLOTS count must be between 1 and 16384",
            "16385 1" : "SLOTS count must be between 1 and 16384", "1" : "not enough slot numbers provided",
            "2 5" : "not enough slot numbers provided", "2 5 5" : "duplicate slot number", "1 16384" : "Invalid or out of range slot",
            "1 x" : "Invalid or out of range slot", "1 -1" : "Invalid or out of range slot",
            "1 16100" : "slot 16100 not handled by this node", "1 5 6" : "syntax error"])
        r.want("SLOTS " ~ l, c(("HOTKEYS START METRICS 1 NET SLOTS " ~ l).split(" ")).toString, "-ERR " ~ why);
    fresh(c, "METRICS 1 NET");
    r.want("the slots of this node", get(c).all["selected-slots"].toString, "[[:0, :16000]]");
    fresh(c, "METRICS 2 CPU NET SLOTS 2 15495 3300"); // of a and of b
    c("SET", "a", 1);
    c("SET", "b", 1);
    c("SET", "foo", 1);
    auto t = get(c);
    r.want("two slots", t.all["selected-slots"].toString, "[[:3300], [:15495]]");
    r.want("their keys", t.keys, "a 32 b 32");
    r.want("in them", t.num("net-bytes-all-commands-selected-slots"), 64);
    r.want("in all", t.num("net-bytes-all-commands-all-slots"), 98);
    r.want("all looked at", ("net-bytes-sampled-commands-selected-slots" in t.all) is null, true);
    fresh(c, "METRICS 1 NET SAMPLE 2 SLOTS 3 5 6 7");
    t = get(c);
    r.want("a range", t.all["selected-slots"].toString, "[[:5, :7]]");
    r.want("and some of it", t.num("net-bytes-sampled-commands-selected-slots") + t.num("sampled-commands-selected-slots-us"), 0);
    return r.end("cluster");
}
