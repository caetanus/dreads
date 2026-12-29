/// INFO: the sections asked for, the numbers a monitor reads, how many keys have a time to live however they got
/// or lost it (counted, not looked for: INFO is asked again and again), who leads. [MODE,...]
module checks.info_fields;

import lib, raw, state;
import std.path : buildPath;
import std.random : Random, uniform;
import std.string : lineSplitter;

private string[] sections(Client c, string[] asked...)
{
    return c.many([["INFO"] ~ asked])[0].s.lineSplitter.filter!(l => l.startsWith("# ")).map!(l => l[2 .. $]).array;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("info-" ~ mode), port);
    s.opts = spread(mode) ~ ["--appendonly", "yes"];
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port, 20.seconds);

    c("SET", "k", 1);
    c("GET", "k", "x");
    auto usual = sections(c);
    foreach (w; ["Server", "Clients", "Memory", "Stats", "Persistence", "Replication", "CPU", "Errorstats", "Cluster", "Keyspace"])
        rep.want("INFO has " ~ w, usual.canFind(w), true);
    rep.want("INFO has the commands", usual.canFind("Commandstats"), false);
    rep.want("INFO default", sections(c, "default"), usual);
    rep.want("INFO all has the commands", sections(c, "all").canFind("Commandstats"), true);
    rep.want("INFO everything", sections(c, "EVERYTHING").canFind("Commandstats"), true);
    rep.want("INFO commandstats", sections(c, "CommandStats"), ["Commandstats"]);
    rep.want("INFO keyspace server", sections(c, "keyspace", "server"), ["Server", "Keyspace"]);
    rep.want("INFO nosuch", c("INFO", "nosuch").s, "");

    immutable pid = c.info("server", "process_id").to!int;
    rep.want("process_id", pid, s.id);
    rep.want("tcp_port", c.info("server", "tcp_port"), port.to!string);
    rep.want("run_id", c.info("server", "run_id").length, 40);
    rep.want("role", c.info("replication", "role"), "master");
    foreach (f; ["used_memory_human", "used_memory_rss", "used_memory_peak", "total_system_memory", "mem_fragmentation_ratio", "maxmemory"])
        if (!c.info("memory", f).length)
            rep.fail("no " ~ f);
    if (c.info("memory", "used_memory").to!long > c.info("memory", "used_memory_peak").to!long)
        rep.fail("more is used than there ever was");
    if (c.info("cpu", "used_cpu_user").to!double <= 0)
        rep.fail("no CPU time");

    // found and missed: what Redis 8 counts for these
    long[2] seen() { return [c.info("stats", "keyspace_hits").to!long, c.info("stats", "keyspace_misses").to!long]; }
    void counts(long hits, long misses, string[] cmd)
    {
        immutable a = seen;
        c.many([cmd]);
        immutable b = seen;
        if (b[0] - a[0] != hits || b[1] - a[1] != misses)
            rep.fail(format("%s: %d found and %d missed, want %d and %d", cmd, b[0] - a[0], b[1] - a[1], hits, misses));
    }
    c("RPUSH", "l", 1);
    c("HSET", "h", "f", 1);
    counts(1, 0, q("GET", "k"));
    counts(0, 1, q("GET", "none"));
    counts(2, 1, q("MGET", "k", "{k}none", "k"));
    counts(1, 1, q("EXISTS", "k", "{k}none"));
    counts(1, 0, q("LRANGE", "l", 0, -1));
    counts(0, 1, q("HGET", "none", "f"));
    counts(1, 0, q("HGETALL", "h"));
    counts(1, 0, q("EVAL", "return redis.call('GET', KEYS[1])", 1, "k"));
    counts(1, 0, q("GETSET", "k", 2)); // what a write gives back was read
    counts(0, 1, q("GETDEL", "none"));
    counts(1, 0, q("SET", "k", 3, "GET"));
    counts(2, 0, q("LCS", "k", "k"));
    counts(1, 1, q("TOUCH", "k", "{k}none"));
    counts(0, 0, q("SET", "k", 2));
    counts(0, 0, q("INCR", "n"));
    counts(0, 0, q("RPUSH", "l", 2));
    counts(0, 0, q("DEL", "none"));

    immutable before = c.info("stats", "total_commands_processed").to!long;
    c.many(q("GET", "k").repeat(5000).array);
    if (c.info("stats", "total_commands_processed").to!long < before + 5000)
        rep.fail("total_commands_processed does not follow");
    double best = 0;
    immutable end = clock + 2.5;
    while (clock < end)
    {
        c.many(q("GET", "k").repeat(100).array);
        best = max(best, c.info("stats", "instantaneous_ops_per_sec").to!double);
    }
    if (best < 500)
        rep.fail(format("%s commands a second, there were many more", best));

    // every way to give, keep and lose a time to live
    auto rnd = Random(port);
    string key() { return format("{t}%d", uniform(0, 40, rnd)); }
    foreach (round; 0 .. 40)
    {
        string[][] cmds;
        foreach (_; 0 .. 60)
        {
            immutable k = key, o = key;
            cmds ~= [q("SET", k, 1), q("SET", k, 1, "EX", 900), q("SET", k, 2, "KEEPTTL"), q("SETEX", k, 900, 1), q("GETEX", k, "EX", 800),
                q("GETEX", k, "PERSIST"), q("GETDEL", k), q("DEL", k), q("UNLINK", k), q("EXPIRE", k, 700), q("EXPIRE", k, -1),
                q("PERSIST", k), q("RENAME", k, o), q("COPY", k, o, "REPLACE"), q("RPUSH", k, 1), q("LPOP", k), q("SADD", k, 1, 2),
                q("SREM", k, 1, 2), q("SUNIONSTORE", k, o), q("ZADD", k, 1, 1), q("ZUNIONSTORE", k, 1, o), q("HSET", k, "f", 1),
                q("HEXPIRE", k, 900, "FIELDS", 1, "f"), q("HPEXPIRE", k, 1, "FIELDS", 1, "f"), q("HDEL", k, "f"), q("INCR", k), q("APPEND", k, "x"),
                q("BITOP", "NOT", k, o), q("SORT", o, "STORE", k), q("GETSET", k, 5), q("MSET", k, 1, o, 2), q("SETRANGE", k, 2, "x"),
                q("PEXPIRE", k, 1), q("LMOVE", k, o, "LEFT", "LEFT"), q("PFADD", k, 1), q("PFMERGE", k, o), q("GEOADD", k, 1, 1, "a"),
                q("XADD", k, "*", "f", 1), q("SPOP", k, 5), q("ZPOPMIN", k, 5), q("MOVE", k, 3), q("RESTORE", k, 9000, "\x00\x01v\x0b\x00", "REPLACE"),
                q("EVAL", "redis.call('SET', KEYS[1], 1, 'EX', 500) redis.call('DEL', KEYS[2])", 2, k, o),
                q("SETNX", k, 1), q("HSETEX", k, "EX", 100, "FIELDS", 1, "g", 1)][uniform(0, 45, rnd)];
        }
        c.many(cmds);
        sleep(3.msecs);
        foreach (db; [0, 3])
        {
            c("SELECT", db);
            c.many([["EXISTS"] ~ iota(40).map!(n => format("{t}%d", n)).array]); // (KEYS hides those that have run out, INFO counts them)
            auto ks = c("KEYS", "*").a.map!(k => k.s).array; // (a look at each: those that have run out are gone)
            immutable timed = c.many(ks.map!(k => q("PTTL", k)).array).count!(r => r.num >= 0),
                fields = c.many(ks.map!(k => q("EVAL", "if redis.call('TYPE', KEYS[1]).ok ~= 'hash' then return 0 end "
                    ~ "for _, f in ipairs(redis.call('HKEYS', KEYS[1])) do if redis.call('HTTL', KEYS[1], 'FIELDS', 1, f)[1] >= 0 then return 1 end end return 0", 1, k)).array)
                    .count!(r => r.num == 1);
            immutable l = c.info("keyspace", format("db%d", db));
            immutable want = format("keys=%s,expires=%d,avg_ttl=0,keys_with_volatile_items=%d", c("DBSIZE"), timed, fields).replace("keys=:", "keys=");
            if (ks.length && l != want)
                return rep.fail(format("round %d, db%d: %s, want %s", round, db, l, want));
        }
        c("SELECT", 0);
        if (round == 20)
        {
            s.stop;
            s.start(false).up;
            c = new Client(port, 20.seconds);
        }
        if (round == 30)
        {
            c("FLUSHALL");
            rep.want("nothing after FLUSHALL", c.info("keyspace", "db0"), "");
        }
    }
    foreach (i; 0 .. 200)
        c("EVAL", format("return redis.error_reply('E%d x')", i), 1, "k");
    immutable codes = c.info("errorstats", "errorstat_ERRORSTATS_DISABLED");
    rep.want("200 kinds of error", codes.length > 0, true);
    c("CONFIG", "RESETSTAT");
    if (c.info("stats", "total_commands_processed").to!long > 40)
        rep.fail("CONFIG RESETSTAT leaves the count of commands");
}

/// Who leads, as INFO, ROLE and HELLO tell it, and how many follow: one that is gone is not counted.
private void group(Env e, string sh, ushort port, Report rep)
{
    auto r = new Raft(e, "info", port, sh);
    scope (exit) r.stopAll();
    immutable lead = r.leader;
    foreach (i, n; r.nodes)
    {
        auto c = r.client(cast(int) i);
        immutable leads = i == lead;
        rep.want(format("node %d, role", i), c.info("replication", "role"), leads ? "master" : "slave");
        rep.want(format("node %d, ROLE", i), c("ROLE").a[0].s, leads ? "master" : "slave");
        rep.want(format("node %d, HELLO", i), c("HELLO", 2).toString.canFind(leads ? "role, master" : "role, replica"), true);
        if (!leads)
            rep.want(format("node %d, link", i), c.info("replication", "master_link_status"), "up");
    }
    auto c = r.client(lead);
    if (!eventually(() => c.info("replication", "connected_slaves") == "2", 5.seconds))
        rep.fail("connected_slaves is " ~ c.info("replication", "connected_slaves") ~ ", want 2");
    r.nodes[(lead + 1) % 3].stop;
    if (!eventually(() => c.info("replication", "connected_slaves") == "1", 10.seconds))
        rep.fail("one is gone, connected_slaves is still " ~ c.info("replication", "connected_slaves"));
}

int run(Env e)
{
    return eachMode(e, ["1", "4", "raft1", "raft4"], 10, (Env e, string mode, ushort port, Report rep) {
        mode.startsWith("raft") ? group(e, mode[4 .. $], port, rep) : one(e, mode, port, rep);
    });
}
