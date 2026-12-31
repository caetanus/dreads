/// CONFIG SET appendonly turns the log on and off for real. [SHARDS,...]
///
/// What was there before OK and what is written after it is back after a kill -9, with clients writing
/// all the time; what comes after `no` is not. The log of an earlier run is put aside, not mixed in;
/// without a file for the log the answer is an error and `appendonly` stays `no`.
module checks.aof_config;

import lib, raw, state;
import threads : withThreads;
static import std.file;
import std.file : exists, mkdir, rmdir, write;
import std.path : buildPath;

private enum KEYS = 20_000;

private void turnedOn(Client c, Report rep)
{
    rep.want("appendonly yes", c("CONFIG", "SET", "appendonly", "yes").toString, "OK");
    if (!eventually(() => c.info("persistence", "aof_rewrite_in_progress") == "0", 20.seconds))
        rep.fail("the rewrite does not end");
    rep.want("the rewrite", c.info("persistence", "aof_last_bgrewrite_status"), "ok");
    rep.want("CONFIG GET", c("CONFIG", "GET", "appendonly").toString, "[appendonly, yes]");
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto off = spread(mode), on = off ~ ["--appendonly", "yes"];
    auto s = new Server(e.bin, format("%s/aofcfg-%d", e.dir, port), port, off);
    scope (exit) s.stop();
    s.start(true).up;
    auto c = new Client(port, 20.seconds);
    foreach (b; iota(0, KEYS, 5000))
        c.many(iota(b, b + 5000).map!(i => q("SET", format("k%d", i), i)).array);
    c("RPUSH", "list", "a", "b");
    c("SELECT", 5);
    c("HSET", "h5", "f", "v");
    c("SELECT", 0);
    c("SET", "ttl", 1, "EX", 1000);
    c("ACL", "SETUSER", "ana", "on", ">x", "~a*", "+get");

    // counters that go on over the change: what was answered is there
    long[4] n;
    bool stop;
    Task[] ts;
    foreach (w; 0 .. 4)
        (int w) {
            ts ~= guard(rep, () {
                auto cl = new Client(port, 20.seconds);
                while (!stop)
                {
                    n[w] = cl("INCR", format("n%d", w)).num;
                    if (n[w] % 50 == 0)
                        sleep(1.msecs);
                }
            });
        }(w);
    eventually(() => n[].all!(x => x > 100));
    turnedOn(c, rep);
    immutable then = n;
    if (!eventually(() => iota(4).all!(w => n[w] > then[w] + 100)))
        rep.fail("the writers do not go on");
    stop = true;
    foreach (t; ts)
        t.join();
    c("SET", "after", "1");
    c("DEL", "k0");
    s.stop();
    s.opts = on;
    s.start().up;
    c = new Client(port, 20.seconds);
    rep.want("keys", c("DBSIZE").num, KEYS - 1 + 3 + 4);
    foreach (w; 0 .. 4)
        rep.want(format("counter %d", w), c("GET", format("n%d", w)).s, n[w].to!string);
    rep.want("a key", c("GET", format("k%d", KEYS - 1)).s, (KEYS - 1).to!string);
    rep.want("a list", c("LRANGE", "list", 0, -1).toString, "[a, b]");
    rep.want("a TTL", c("TTL", "ttl").num > 900, true);
    rep.want("a user", c("ACL", "USERS").toString.canFind("ana"), true);
    c("SELECT", 5);
    rep.want("another database", c("HGET", "h5", "f").s, "v");
    c("SELECT", 0);

    // off: what was answered before is there, what came after is not
    c("SET", "last", 1);
    rep.want("appendonly no", c("CONFIG", "SET", "appendonly", "no").toString, "OK");
    rep.want("CONFIG GET", c("CONFIG", "GET", "appendonly").toString, "[appendonly, no]");
    c("SET", "unlogged", 1);
    s.stop();
    s.start().up;
    c = new Client(port, 20.seconds);
    rep.want("before and after `no`", c.many([q("GET", "last"), q("GET", "unlogged")]).map!(r => r.toString).join(" "), "1 nil");
    s.stop();

    // on again in a server that did not read that log
    s.opts = off;
    s.start().up;
    c = new Client(port, 20.seconds);
    c("SET", "mine", 1);
    turnedOn(c, rep);
    rep.want("no, yes", c("CONFIG", "SET", "appendonly", "no").toString, "OK");
    c("SET", "between", 1);
    turnedOn(c, rep);
    c("FLUSHALL");
    c("SET", "mine", 2);
    if (!s.dir.buildPath("dreads.aof.before").exists)
        rep.fail("the earlier log is not kept");
    s.stop();
    s.opts = on;
    s.start().up;
    c = new Client(port, 20.seconds);
    rep.want("only what this server had", c("KEYS", "*").toString ~ c("GET", "mine").s, "[mine]2");
    s.stop();

    // no file for it
    s.opts = off;
    s.start(true).up;
    c = new Client(port, 20.seconds);
    c("SET", "x", 1);
    immutable last = mode != "4" ? "dreads.aof.rewrite" : "dreads.aof.2.rewrite"; // (one of the shards cannot)
    mkdir(s.dir.buildPath(last));
    write(s.dir.buildPath(last, "f"), "");
    rep.want("without a file", c("CONFIG", "SET", "appendonly", "yes").err, true);
    rep.want("CONFIG GET", c("CONFIG", "GET", "appendonly").toString, "[appendonly, no]");
    rep.want("the server", c("GET", "x").s, "1");
    std.file.remove(s.dir.buildPath(last, "f"));
    rmdir(s.dir.buildPath(last));
    eventually(() => c.info("persistence", "aof_rewrite_in_progress") == "0", 20.seconds);
    turnedOn(c, rep);
}

int run(Env e) { return eachMode(e, e.withThreads("1", "4"), 1, &one); }
