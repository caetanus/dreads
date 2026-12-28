/// SLOWLOG has what took long, whichever shard it ran on, and nothing else. [SHARDS,...]
module checks.slowlog;

import lib, raw, state;
import std.algorithm : canFind;
import std.path : buildPath;

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("slowlog-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port), other = new Client(port);
    c("CLIENT", "SETNAME", "me");
    R[] log(int n = -1) { return other("SLOWLOG", "GET", n).a; }
    string words(R r) { return r.a[3].a.map!(x => x.s).join(" "); }
    string[] all() { return log.map!words.array; }

    rep.want("the options", c("CONFIG", "GET", "slowlog-*").a.map!(x => x.s).array.sort.array.length, 8);
    rep.want("not slow", c("SLOWLOG", "LEN").toString, ":0");

    // long ones, of many keys, on every shard
    enum KEYS = 8;
    foreach (k; 0 .. KEYS)
        foreach (part; 0 .. 20)
            c.many(iota(100).map!(i => q("SADD", format("set%d", k)) ~ iota(100).map!(j => format("%d", part * 10_000 + i * 100 + j)).array).array);
    c("SLOWLOG", "RESET");
    c("CONFIG", "SET", "slowlog-log-slower-than", 2000);
    foreach (k; 0 .. KEYS)
        c("SMEMBERS", format("set%d", k));
    foreach (i; 0 .. 2000)
        c("GET", "nothing");
    auto seen = all;
    foreach (k; 0 .. KEYS)
        rep.want(format("SMEMBERS %d", k), seen.canFind(format("SMEMBERS set%d", k)), true);
    foreach (r; log)
    {
        rep.want("of 7 parts", r.a.length, 7);
        rep.want("it took so long", r.a[2].toString[1 .. $].to!long >= 2000, true);
        rep.want("arguments", r.a[6].toString, format(":%d", r.a[3].a.length));
        rep.want("by us, or another shard's", r.a[5].s == "me" && r.a[4].s.startsWith("127.0.0.1:") || mode == "4" && r.a[5].s == "", true);
    }
    auto ids = log.map!(r => r.a[0].toString[1 .. $].to!long).array;
    rep.want("the newest first", ids.isSorted!"a > b", true);
    rep.want("SLOWLOG GET 3", log(3).length, 3);
    rep.want("SLOWLOG GET 0", log(0).length, 0);
    rep.want("SLOWLOG GET -2", c("SLOWLOG", "GET", -2).err, true);

    // who waits is not slow
    c("SLOWLOG", "RESET");
    c("BLPOP", "nobody", "0.1");
    rep.want("one that waited", all, string[].init);

    // everything, with what is secret left out
    c("CONFIG", "SET", "slowlog-max-len", 1000, "slowlog-log-slower-than", 0);
    c("SLOWLOG", "RESET");
    c("SET", "k", "v".replicate(200));
    c("GET", "k");
    c("INCR", "n");
    c.many(q("MULTI"), q("LPUSH", "l", "x"), q("EXEC"));
    c("CONFIG", "SET", "requirepass", "");
    c("ACL", "SETUSER", "bob", ">secret");
    c("AUTH", "default", "secret");
    c(q("RPUSH", "many") ~ iota(50).map!(i => i.to!string).array);
    seen = all;
    foreach (w; ["SET k " ~ "v".replicate(128) ~ "... (72 more bytes)", "GET k", "INCR n", "LPUSH l x",
            "CONFIG SET requirepass (redacted)", "ACL SETUSER (redacted) (redacted)", "AUTH (redacted) (redacted)",
            "RPUSH many " ~ iota(29).map!(i => i.to!string).join(" ") ~ " ... (21 more arguments)"])
        rep.want(w[0 .. min($, 40)], seen.count(w), 1);
    rep.want("no secret", seen.join(" ").canFind("secret"), false);
    if (!mode.startsWith("t"))
    {
        c("EVAL", "local t = 0; for i = 1, 3e6 do t = t + i end; return t", 0);
        rep.want("a script", all.canFind!(x => x.startsWith("EVAL local t")), true);
        c("CONFIG", "SET", "slowlog-log-slower-than", 5000);
        c("SLOWLOG", "RESET");
        c.many(q("MULTI"), q("GET", "k"), q("EVAL", "local t = 0; for i = 1, 5e6 do t = t + i end; return t", 0), q("EXEC"));
        rep.want("a script in a transaction", all.map!(x => x[0 .. min($, 12)]).array, ["EVAL local t"]);
        c("SLOWLOG", "RESET");
        c.many(q("MULTI"), q("DEBUG", "SLEEP", "0.01"), q("EXEC"));
        rep.want("DEBUG in a transaction", all, ["DEBUG SLEEP 0.01"]);
        c("CONFIG", "SET", "slowlog-log-slower-than", 0);
    }
    c.many(iota(10).map!(_ => q("GET", "k")).array);

    c("CONFIG", "SET", "slowlog-max-len", 5);
    rep.want("no more than it may", c("SLOWLOG", "LEN").toString, ":5");
    foreach (_; 0 .. 20)
        c("GET", "k");
    rep.want("still", log.length, 5);
    c("CONFIG", "SET", "slowlog-log-slower-than", -1);
    c("SLOWLOG", "RESET");
    c("SMEMBERS", "set0");
    rep.want("none is kept", c("SLOWLOG", "LEN").toString, ":0");
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
