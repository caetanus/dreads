/// What a write command did, no more and no less. [MODE,...]
///
/// One that changed nothing aborts no WATCH, tells no client that caches the key and is not
/// logged; what one did change is all there after kill -9. 1 and 4 shards, one raft node, a
/// restart with 3 shards instead of 4, and 4 threads. A MODE that is none of these: the server
/// is already there on PORT, to compare with another.
module checks.effects;

import lib, threads;
import std.ascii : isDigit;
import std.file : dirEntries, SpanMode;
import std.range : chunks;
import std.string : strip;

/// The setup; the command; does it change key k (as Redis and Valkey have it)? '' is an empty argument.
private enum CASES = `
SET k abc ; SETNX k q ; 0
- ; SETNX k q ; 1
SET k abc ; SET k q NX ; 0
SET k abc ; SET k q NX GET ; 0
- ; SET k q NX GET ; 1
- ; SET k q XX ; 0
SET k abc ; SET k q XX PX 90000 ; 1
SET k abc ; SET k abc ; 1
SET k abc ; SET k q IFEQ abc ; 1
SET k abc ; SET k q IFEQ abd ; 0
- ; SET k q IFEQ abc ; 0
SET k abc ; SET k q IFNE abc ; 0
SET k abc ; SET k q IFNE abd PX 90000 ; 1
- ; SET k q IFNE abc ; 1
SET k abc ; SET k q IFDEQ 0000000000000000 ; 0
SET k abc ; SET k q IFDNE 0000000000000000 ; 1
- ; DELEX k ; 0
RPUSH k a ; DELEX k ; 1
SET k abc ; DELEX k IFEQ abc ; 1
SET k abc ; DELEX k IFEQ abd ; 0
SET k abc ; DELEX k IFNE abc ; 0
SET k abc ; DELEX k IFDNE 0000000000000000 ; 1
SET k abc ; DELEX k IFDEQ 0000000000000000 ; 0
SET k abc ; MSETNX k 1 k:o 2 ; 0
SET k abc ; SETRANGE k 0 '' ; 0
- ; SETRANGE k 3 x ; 1
SET k abc ; PERSIST k ; 0
SET k abc PX 90000 ; PERSIST k ; 1
- ; DEL k ; 0
SET k abc ; DEL k:n k ; 1
- ; UNLINK k ; 0
- ; EXPIRE k 90 ; 0
SET k abc ; EXPIRE k 90 XX ; 0
SET k abc PX 90000 ; EXPIRE k 80 GT ; 0
SET k abc ; EXPIRE k 90 ; 1
SET k abc ; GETEX k ; 0
SET k abc ; GETEX k PERSIST ; 0
SET k abc PX 90000 ; GETEX k PERSIST ; 1
SET k abc ; GETEX k EX 90 ; 1
SET k abc ; GETEX k PXAT 4000000000000 ; 1
SET k abc ; GETEX k PXAT 1 ; 1
- ; GETDEL k ; 0
SET k abc ; GETDEL k ; 1
SET k abc ; COPY k:n k ; 0
SET k abc ; COPY k k:c ; 0
MSET k abc k:a 1 ; RENAMENX k:a k ; 0
MSET k abc k:a 1 ; COPY k:a k ; 0
MSET k abc k:a 1 ; COPY k:a k REPLACE ; 1
MSET k abc k:a 1 ; RENAME k:a k ; 1
SET k 5 ; INCR k ; 1
SET k 1.5 ; INCRBYFLOAT k 1.1 ; 1
- ; INCREX k ; 1
SET k 5 ; INCREX k BYINT 3 EX 90 ; 1
SET k 5 EX 90 ; INCREX k BYINT 3 PERSIST ; 1
SET k 5 EX 90 ; INCREX k BYINT 3 EX 9 ENX ; 1
SET k 1.5 ; INCREX k BYFLOAT 1.1 PXAT 4000000000000 ; 1
SET k 5 ; INCREX k BYINT 9 UBOUND 7 EX 90 ; 0
SET k 5 ; INCREX k BYINT 9 UBOUND 7 SATURATE EX 90 ; 1
SET k 5 ; INCREX k BYINT 9 EXAT 1 ; 1
- ; INCREX k BYINT 9 EXAT 1 ; 0
SET k -9223372036854775808 ; INCR k ; 1
SET k abc ; SETBIT k 0 0 ; 0
SET k abc ; SETBIT k 1 0 ; 1
SET k abc ; BITFIELD k GET u8 0 ; 0
SET k abc ; BITFIELD k SET u8 0 9 ; 1
- ; BITOP AND k k:1 k:2 ; 0
SET k abc ; BITOP AND k k:1 k:2 ; 1
HSET k f v ; HSETNX k f w ; 0
HSET k f v ; HDEL k n ; 0
HSET k f v g w ; HDEL k g ; 1
HSET k f v ; HSET k f v ; 1
HSET k f v ; HINCRBYFLOAT k n 1.5 ; 1
HSET k f v ; HPERSIST k FIELDS 1 f ; 0
HSET k f v ; HEXPIRE k 90 XX FIELDS 1 f ; 0
HSET k f v ; HEXPIRE k 90 FIELDS 1 n ; 0
HSET k f v g w ; HEXPIRE k 90 FIELDS 2 f g ; 1
HSET k f v g w ; HGETEX k EX 90 FIELDS 1 f ; 1
HSET k f v g w ; HGETEX k PXAT 4000000000000 FIELDS 2 f g ; 1
HSET k f v ; HGETEX k FIELDS 1 f ; 0
- ; LPUSHX k a ; 0
- ; LPOP k ; 0
- ; RPOP k ; 0
RPUSH k a b ; LPOP k 0 ; 0
RPUSH k a b ; LPOP k 5 ; 1
RPUSH k a b ; LREM k 0 z ; 0
RPUSH k a b a ; LREM k 1 a ; 1
RPUSH k a b ; LTRIM k 0 -1 ; 0
RPUSH k a b c ; LTRIM k 1 1 ; 1
RPUSH k a b ; LINSERT k BEFORE z q ; 0
RPUSH k a b ; LINSERT k BEFORE b q ; 1
RPUSH k a b ; LSET k 0 a ; 1
- ; LMOVE k k:2 LEFT RIGHT ; 0
RPUSH k a b c ; LMOVE k k LEFT RIGHT ; 1
- ; LMOVEM k k:2 LEFT RIGHT COUNT 2 OBO ; 0
RPUSH k a b c ; LMOVEM k k:2 LEFT LEFT COUNT 2 OBO ; 1
RPUSH k a b c ; LMOVEM k k:2 RIGHT LEFT EXACTLY 4 BULK ; 0
RPUSH k a b c ; LMOVEM k k RIGHT LEFT EXACTLY 2 BULK ; 1
RPUSH k a b c ; BLMOVEM k k:2 LEFT RIGHT 1 COUNT 2 BULK ; 1
RPUSH k a b c ; BLMOVEM k k:2 LEFT RIGHT 0.01 EXACTLY 4 BULK ; 0
- ; LMPOP 1 k LEFT ; 0
RPUSH k a b ; LMPOP 2 k:n k LEFT ; 1
RPUSH k a b ; BLPOP k 1 ; 1
RPUSH k a b ; BLMOVE k k:2 LEFT RIGHT 1 ; 1
RPUSH k b a ; SORT k ALPHA ; 0
RPUSH k b a ; SORT k ALPHA STORE k ; 1
SADD k a b ; SADD k a ; 0
SADD k a b ; SADD k a c ; 1
SADD k a b ; SREM k z ; 0
SADD k a ; SREM k a ; 1
- ; SPOP k ; 0
SADD k a b c d ; SPOP k 2 ; 1
SADD k a b ; SMOVE k k:2 z ; 0
SADD k a b ; SMOVE k k a ; 0
SADD k a b ; SMOVE k k:2 a ; 1
- ; SINTERSTORE k k:1 k:2 ; 0
SADD k a ; SINTERSTORE k k:1 k:2 ; 1
ZADD k 1 a 2 b ; ZADD k 1 a ; 0
ZADD k 1 a 2 b ; ZADD k NX 9 a ; 0
ZADD k 1 a 2 b ; ZADD k XX 9 q ; 0
ZADD k 1 a 2 b ; ZADD k GT 0 a ; 0
ZADD k 1 a 2 b ; ZADD k 7 a ; 1
ZADD k 1 a 2 b ; ZREM k z ; 0
ZADD k 1 a 2 b ; ZINCRBY k 0 a ; 0
ZADD k 1 a 2 b ; ZINCRBY k 0 z ; 1
- ; ZPOPMIN k ; 0
ZADD k 1 a 2 b ; ZPOPMIN k ; 1
ZADD k 1 a 2 b ; ZREMRANGEBYSCORE k 50 60 ; 0
ZADD k 1 a 2 b ; ZREMRANGEBYRANK k 0 0 ; 1
- ; ZRANGESTORE k k:n 0 -1 ; 0
- ; ZMPOP 1 k MIN ; 0
- ; ZUNIONSTORE k 1 k:n ; 0
ZADD k 1 a ; ZUNIONSTORE k 1 k:n ; 1
GEOADD k 1 1 a ; GEOADD k 1 1 a ; 0
GEOADD k 1 1 a ; GEORADIUS k 1 1 10 km ; 0
GEOADD k:g 1 1 a ; GEORADIUS k:g 1 1 10 km STORE k ; 1
GEOADD k:g 1 1 a ; GEORADIUSBYMEMBER k:g a 10 km STORE k ; 1
GEOADD k:g 1 1 a ; GEORADIUSBYMEMBER_RO k:g a 10 km ; 0
XADD k 1-1 f v ; XDEL k 5-5 ; 0
XADD k 1-1 f v ; XTRIM k MAXLEN 10 ; 0
XADD k 1-1 f v ; XTRIM k MAXLEN 0 ; 1
- ; XADD k NOMKSTREAM * f v ; 0
XADD k 1-1 f v ; XADD k * f w ; 1
XADD k 1-1 f v ; XADD k IDMP p i * f w ; 1
XADD k IDMP p i * f v ; XADD k IDMP p i * f w ; 0
XADD k IDMPAUTO p * f v ; XADD k IDMPAUTO p * f v ; 0
XADD k IDMPAUTO p * f v ; XADD k IDMPAUTO p * f w ; 1
XADD k 1-1 f v ; XCFGSET k IDMP-MAXSIZE 9 ; 1
XADD k 1-1 f v ; XCFGSET k IDMP-DURATION 100 IDMP-MAXSIZE 100 ; 0
XADD k 1-1 f v ; XIDMPRECORD k p i 1-1 ; 1
XADD k 1-1 f v ; XACK k g 9-9 ; 0
XADD k 1-1 f v ; XACKDEL k g IDS 1 1-1 ; 0
XADD k 1-1 f v ; XDELEX k IDS 1 9-9 ; 0
XADD k 1-1 f v ; XDELEX k DELREF IDS 2 1-1 9-9 ; 1
- ; XDELEX k IDS 1 1-1 ; 0
XADD k 1-1 f v ; XGROUP DESTROY k g ; 0
XADD k 1-1 f v ; XGROUP CREATE k g 0 ; 1
PFADD k a ; PFADD k a ; 0
PFADD k a ; PFADD k b ; 1
`;

private struct Case
{
    string setup, cmd;
    bool changes;
}

private Case[] cases()
{
    return CASES.strip.split("\n").map!((l) { auto p = l.split(" ; "); return Case(p[0] == "-" ? "" : p[0], p[1], p[2] == "1"); }).array;
}

private enum MODES = ["1", "4", "raft", "raft4", "4to3"];

/// The options of a mode; of its restart.
private string[] how(string mode, ushort port, bool again)
{
    if (mode == "4to3")
        return options(again ? "3" : "4");
    if (mode.startsWith("raft"))
        return options(mode == "raft" ? "1" : mode[4 .. $]) ~ ["--raft-node-id", "1", "--raft-peers", format("1@127.0.0.1:%d", port + 100),
            "--raft-port", (port + 100).to!string];
    return options(mode);
}

/// The command, with k, k:1... being keys of the slot of `key`.
private string[] words(string text, string key)
{
    return text.split.map!(w => w == "''" ? "" : w == "k" || w.startsWith("k:") ? "{" ~ key ~ "}" ~ w[1 .. $] : w).array;
}

/// A connection that keeps apart what it is told of the keys it caches.
private struct Caching
{
    Client c;
    size_t told;

    R opCall(string[] cmd...)
    {
        for (c.post(cmd);;)
        {
            auto r = c.read();
            if (r.type != '*' || !r.a.length || r.a[0].s != "invalidate")
                return r;
            told++;
        }
    }
}

/// Every key: its type, value and deadline.
private string[string] state(Client c)
{
    string[string] r;
    foreach (k; c("KEYS", "*").a.map!(x => x.s))
    {
        auto t = c("TYPE", k).s;
        string v;
        switch (t)
        {
        case "string": v = c("GET", k).s; break;
        case "hash":
            string[] fs;
            foreach (f; c("HGETALL", k).a.chunks(2))
                fs ~= format("%s=%s until %s", f[0], f[1], c("HPEXPIRETIME", k, "FIELDS", 1, f[0].s));
            v = fs.sort.join(", ");
            break;
        case "list": v = c("LRANGE", k, 0, -1).toString; break;
        case "set": v = c("SMEMBERS", k).a.map!(x => x.s).array.sort.join(", "); break;
        case "zset": v = c("ZRANGE", k, 0, -1, "WITHSCORES").toString; break;
        case "stream": v = c("XRANGE", k, "-", "+").toString ~ c("XINFO", "GROUPS", k).toString; break;
        default: v = "unknown";
        }
        r[k] = format("%s %s until %s", t, v, c("PEXPIRETIME", k));
    }
    return r;
}

/// Each command alone: who hears of it, and the log.
private void effects(Case[] all, ushort port, string mode, Server s, Report rep)
{
    ulong logs() { return s.dir.dirEntries(SpanMode.shallow).filter!(f => f.name.canFind(".aof")).map!(f => f.size).sum; }
    immutable logged = s !is null && !mode.startsWith("raft");
    auto o = new Client(port), w = new Client(port);
    auto t = Caching(new Client(port));
    t("HELLO", "3");
    t("CLIENT", "TRACKING", "ON");
    foreach (i, x; all)
    {
        immutable key = format("a%d", i), what = x.setup ~ " | " ~ x.cmd;
        if (x.setup.length)
            o(words(x.setup, key));
        w("WATCH", "{" ~ key ~ "}");
        t("EXISTS", "{" ~ key ~ "}");
        immutable size = logged ? logs : 0;
        auto r = o(words(x.cmd, key));
        if (r.err)
            rep.fail(x.cmd ~ ": " ~ r.toString);
        if (w.atomic(q("PING")).nil != x.changes && !(mode.canFind('T') && x.cmd.canFind(" k k:"))) // (it watches the partition)
            rep.fail(format("%s: WATCH %s", what, x.changes ? "did not notice" : "aborted by nothing"));
        if (x.changes) // (another shard tells it: a moment later)
            eventually({ t("PING"); return t.told > 0; }, 500.msecs, 1.msecs);
        else
            t("PING");
        if ((t.told > 0) != x.changes)
            rep.fail(format("%s: a client that caches it was %s", what, x.changes ? "not told" : "told"));
        t.told = 0;
        if (logged && (logs > size) != x.changes && !x.cmd.startsWith("COPY k k:c"))
            rep.fail(format("%s: %s the log", what, x.changes ? "not in" : "in"));
    }
}

/// Again from connections on whatever shard, in transactions and in scripts.
private void everyWay(Case[] all, ushort port, string mode)
{
    foreach (i, x; all)
        foreach (way; ["plain", "multi", "script"][0 .. x.cmd[0] == 'B' && x.cmd.canFind("k 1") ? 2 : 3])
        {
            immutable key = format("%s%d", way, i);
            auto cmd = words(x.cmd, key);
            string[][] cs = x.setup.length ? [words(x.setup, key)] : null;
            if (way == "plain")
                cs ~= cmd;
            else if (way == "multi")
                cs ~= [q("MULTI"), cmd, q("EXEC")];
            else
                cs ~= q("EVAL", "return redis.call(unpack(ARGV))", 1, "{" ~ key ~ "}", cmd);
            ask(port, cs);
        }
}

/// Who may not touch a key may not do it through a container command either.
private void containers(ushort port, Report rep)
{
    auto o = new Client(port), x = new Client(port);
    o("ACL", "SETUSER", "u", "on", "nopass", "~mine:*", "+@all");
    foreach (k; ["his:s", "mine:s"])
        o("XADD", k, "1-1", "f", "v");
    x("AUTH", "u", "x");
    foreach (cmd; ["XGROUP CREATE %s g 0", "XINFO STREAM %s", "XINFO GROUPS %s", "OBJECT ENCODING %s", "MEMORY USAGE %s", "XGROUP DESTROY %s g"])
        foreach (whose; ["his:s", "mine:s"])
        {
            auto r = x(format(cmd, whose).split);
            if (r.toString.startsWith("-NOPERM") != (whose == "his:s"))
                rep.fail(format("ACL, "~cmd~": %s", whose, r));
        }
}

private void one(Env e, string mode, ushort port, bool external, Report rep)
{
    auto all = cases;
    Server s;
    void start(bool again)
    {
        if (!external)
        {
            s = new Server(e.bin, format("%s/eff-%s", e.dir, mode), port, ["--appendonly", mode.startsWith("raft") ? "no" : "yes"] ~ how(mode, port, again));
            s.start(!again).up;
        }
        if (!eventually(() => ask(port, q("SET", "up", 1))[0] == "OK"))
            throw new Exception("it takes no writes");
    }

    start(false);
    scope (exit)
        if (s !is null)
            s.stop();
    effects(all, port, mode, s, rep);
    everyWay(all, port, mode);
    containers(port, rep);
    // a lock refused must not be granted by a restart
    auto o = new Client(port);
    o("SET", "lock", "A", "NX", "PX", 400);
    immutable at = clock;
    o("SET", "lock", "B", "NX", "PX", 90_000);
    if (external)
        return;
    auto before = state(o);
    s.stop();
    while (clock < at + .45)
        sleep(10.msecs);
    start(true);
    auto after = state(new Client(port));
    if ("lock" in after)
        rep.fail("the lock that was refused is granted after a restart");
    before.remove("lock");
    after.remove("lock");
    foreach (k; (before.keys ~ after.keys).sort.uniq)
        if (before.get(k, "nothing") != after.get(k, "nothing"))
        {
            auto n = k.findSplit("}")[0].filter!(c => c.isDigit).to!string;
            rep.fail(format("after kill -9, %s (%s): %s, was %s", k, n.length ? all[n.to!size_t].cmd : "", after.get(k, "nothing"), before.get(k, "nothing")));
        }
}

int run(Env e)
{
    auto known = withThreads(e, MODES) ~ (e.bin.hasThreads ? ["raftT4"] : null);
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : known)
    {
        auto rep = new Report;
        immutable external = !known.canFind(mode);
        try
            one(e, mode, cast(ushort)(e.port + i), external, rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(format("%s (%d commands)", mode, cases.length)) == 0;
    }
    return !ok;
}
