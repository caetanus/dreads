/// A script on a raft leader is one entry of the log: whole or not at all, everywhere. [SHARDS,...]
///
/// 3 nodes. (1) Scripts with random and time-dependent commands, several databases and shards,
/// errors half way, amid plain writes, transactions, blocked clients, keys that expire and
/// compactions of the log: all nodes end up with the same keys and expiry times. (2) A script
/// whose entry is lost (its leader is cut off, another takes over): the client gets an error and
/// the old leader undoes what it had written, with and without a snapshot. (3) The leader is
/// killed amid scripts: none is half there.
module checks.raft_script;

import threads : hasThreads;
import lib;
import core.sys.posix.signal : SIGCONT, SIGSTOP;
import std.datetime.systime : Clock;
import std.digest.sha : sha1Of, toHexString, LetterCase;
import std.typecons : Tuple, tuple;

private enum MIX = `
local i, n = ARGV[1], tonumber(ARGV[2])
redis.call('SADD', KEYS[1], i, i..'a', i..'b', i..'c')
local s = redis.call('SPOP', KEYS[1])
redis.call('SET', KEYS[2], s, 'PX', 100000 + n)
redis.call('XADD', KEYS[3], 'MAXLEN', '50', '*', 'f', s)
if redis.call('GET', KEYS[2]) ~= s then return redis.error_reply('DIRTY') end
redis.call('SET', KEYS[4], i, 'PX', 5)
redis.call('APPEND', KEYS[5], s)
redis.call('SELECT', n % 3)
redis.call('INCRBYFLOAT', 'fl'..(n % 7), '0.1')
redis.call('RPUSH', 'li'..(n % 7), s)
redis.call('SELECT', 0)
redis.call('ZADD', KEYS[6], n % 100, s)
redis.call('ZREMRANGEBYRANK', KEYS[6], 0, -20)
if n % 5 == 0 then redis.call('LPUSH', KEYS[2], 'x') end
return redis.call('INCR', KEYS[7])
`;
private enum ADD = "for i = 1, #KEYS do redis.call('INCR', KEYS[i]) end return redis.call('GET', KEYS[1])";
private enum LOAD = 3.0; // seconds of mixed load
private enum BATCH = 12; // clients whose scripts queue up

private alias Key = Tuple!(int, string);

/// Every key of every database: type, value and expiry time (not those about to expire).
private string[Key] dump(ushort port)
{
    auto c = new Client(port);
    scope (exit) c.close();
    immutable now = (Clock.currTime.toUnixTime + 1) * 1000;
    string[Key] all;
    foreach (db; 0 .. 3)
    {
        c("SELECT", db);
        auto ks = c("KEYS", "*").a.map!(k => k.s).array;
        auto types = c.many(ks.map!(k => q("TYPE", k)).array);
        auto ends = c.many(ks.map!(k => q("PEXPIRETIME", k)).array);
        foreach (i, k; ks)
        {
            immutable end = ends[i].num;
            if (end > 0 && end < now + 1000)
                continue;
            R v;
            switch (types[i].s)
            {
            case "string": v = c("GET", k); break;
            case "set": v = c("SMEMBERS", k); v.a.sort!((a, b) => a.s < b.s); break;
            case "zset": v = c("ZRANGE", k, 0, -1, "WITHSCORES"); break;
            case "list": v = c("LRANGE", k, 0, -1); break;
            case "stream": v = c("XRANGE", k, "-", "+"); break;
            case "hash": v = c("HGETALL", k); break;
            default: continue; // (gone since)
            }
            all[Key(db, k)] = format("%s %s %s", types[i].s, end, v.toString);
        }
    }
    return all;
}

/// Wait until the three nodes have the same; what they have.
private string[Key] equal(Raft r, Report rep, string what)
{
    string[Key][3] got;
    if (!eventually({
            foreach (i, n; r.nodes)
                got[i] = dump(n.port);
            return got[0] == got[1] && got[0] == got[2];
        }, 15.seconds, 50.msecs))
        foreach (i; 1 .. 3)
        {
            auto d = (got[0].keys ~ got[i].keys).filter!(k => got[0].get(k, "") != got[i].get(k, "")).array;
            if (d.length)
                rep.fail(format("%s: node %d differs in some keys, e.g. %s: %.90s / %.90s", what, i, d[0][1], got[0].get(d[0], "nil"), got[i].get(d[0], "nil")));
        }
    return got[0];
}

/// The value of a string of database 0, 0 if it is not there.
private long number(string[Key] all, string k)
{
    auto v = all.get(Key(0, k), "string -1 0");
    return v[v.lastIndexOf(' ') + 1 .. $].to!long;
}

private size_t lastIndexOf(string s, char c)
{
    foreach_reverse (i, x; s)
        if (x == c)
            return i;
    return size_t.max;
}

private void mixed(Raft r, int lead, string sh, ref long[6] count, Report rep)
{
    immutable end = clock + LOAD;
    auto port = r.nodes[lead].port;
    void mix(int n)
    {
        auto c = new Client(port);
        for (int i = 1; clock < end; i++)
        {
            immutable k = i % 9;
            auto ev = q("EVAL", MIX, 7) ~ "abcdefg".map!(x => format("m%s%d", x, k)).array ~ [format("%d.%d", n, i), i.to!string];
            R a;
            if (i % 4 || sh != "1")
                a = c.many(ev)[0];
            else
            {
                a = c.atomic(q("INCR", format("mg%d", k)), ev);
                if (a.a.length == 2)
                    a = a.a[1];
            }
            if (a.type != ':' && !a.s.canFind("WRONGTYPE"))
                throw new Exception("a script was answered " ~ a.toString);
            count[n]++;
        }
    }

    void plain(int n)
    {
        auto c = new Client(port);
        for (int i = 1; clock < end; i++)
        {
            immutable mg = format("mg%d", i % 9);
            c.many(q("MULTI"), q("APPEND", format("me%d", i % 9), "T"), q("INCR", mg), q("SET", format("short%d", i % 20), i, "PX", 3), q("EXEC"),
                    q("LPUSH", "work", i), q("INCR", mg), q("GET", format("short%d", (i + 7) % 20)), q("GET", format("md%d", i % 9)));
            count[n]++;
        }
    }

    void take()
    {
        auto c = new Client(port);
        while (clock < end)
        {
            c("BLPOP", "work", 1);
            count[5]++;
        }
    }

    void compact()
    {
        while (clock < end)
        {
            foreach (n; r.nodes)
                ask(n.port, q("RAFT", "COMPACT"));
            sleep(150.msecs);
        }
    }

    together(rep, () => mix(0), () => mix(1), () => mix(2), () => plain(3), () => plain(4), &take, &compact);
    if (count[].minElement < 20)
        rep.fail(format("mixed load: some client does not get on: %s", count));
}

/// One of the clients whose scripts are lost: how many were answered, and the error at last.
private struct Busy
{
    long acks;
    R last;
}

private void cutOff(Raft r, int turn, Report rep)
{
    immutable lead = r.leader;
    auto old = r.nodes[lead];
    auto others = iota(3).filter!(i => i != lead).array;
    auto c = r.client(lead);
    auto ks = iota(8).map!(i => format("u%d", i)).array;
    c.many(ks.map!(k => q("SET", k, 10)).array ~ q("SET", "gone", 1));
    r.level;
    if (turn) // the log is compacted right before; else long before
    {
        r.compact(lead);
        c("SET", "after", turn);
    }

    // scripts that queue up share an entry: some of these are lost together
    auto pairs = new Busy[BATCH];
    void busy(int n)
    {
        auto x = new Client(old.port, 60.seconds);
        for (;;)
        {
            auto a = x("EVAL", ADD, 2, format("b%d.%d:x", turn, n), format("b%d.%d:y", turn, n));
            if (a.type != '$')
            {
                pairs[n].last = a;
                return;
            }
            pairs[n].acks++;
        }
    }

    Task[] bs;
    foreach (n; 0 .. BATCH)
        (int n) { bs ~= guard(rep, () => busy(n)); }(n);
    if (!eventually(() => pairs.all!(p => p.acks >= 5)))
        rep.fail("the scripts of a batch do not get on");
    foreach (i; others)
        r.nodes[i].signal(SIGSTOP);
    immutable frozen = clock;
    R said;
    auto t = guard(rep, {
        said = (new Client(old.port, 60.seconds)).many(q("EVAL", "redis.call('DEL', 'gone') redis.call('SET', 'only here', 1) " ~ ADD, 8) ~ ks)[0];
    });
    if (turn) // nobody comes for long: the leader itself gives up, and serves reads
    {
        eventually(() => !t.running, 12.seconds);
        if (!said.s.startsWith("NOREPLICAS"))
            rep.fail("alone: the script was answered " ~ said.toString);
        eventually(() => bs.all!(b => !b.running), dur!"msecs"(cast(long)(max(0, frozen + 9 - clock) * 1000)));
        if (immutable late = bs.count!(b => b.running)) // each in its turn, but not each for as long as the first
            rep.fail(format("alone: %d scripts not answered after 9 s", late));
        rep.want("alone: what the script wrote and undid", ask(old.port, (ks ~ ["gone", "only here"]).map!(k => q("GET", k)).array).map!(v => v.toString).array,
                "10".repeat(8).array ~ ["1", "nil"]);
    }
    else
        sleep(500.msecs); // (nothing tells that the script has run and waits)
    old.signal(SIGSTOP);
    {
        scope (exit) old.signal(SIGCONT);
        foreach (i; others) // what the leader sent them meanwhile is lost
        {
            r.nodes[i].stop();
            r.nodes[i].start();
        }
        r.client(r.leader(lead)).many(ks.map!(k => q("INCRBY", k, 100)).array);
    }
    immutable what = format("cut off %d", turn);
    if (!eventually(() => !t.running, 30.seconds) || !(said.s.startsWith("NOREPLICAS") || said.s.startsWith("READONLY")))
        rep.fail(format("%s: the script was answered %s", what, said));
    if (!eventually(() => bs.all!(b => !b.running), 20.seconds))
        rep.fail(what ~ ": scripts of a batch never answered");
    if (!turn)
        rep.want(what ~ ": the old leader knows the script", ask(old.port, q("SCRIPT", "EXISTS", sha1Of(MIX).toHexString!(LetterCase.lower)[].idup))[0].toString, "[:1]");
    r.level;
    auto got = equal(r, rep, what);
    foreach (n, p; pairs)
    {
        immutable x = got.number(format("b%d.%d:x", turn, n)), y = got.number(format("b%d.%d:y", turn, n));
        if (x != y || x < p.acks || x > p.acks + 1 || !p.last.err)
            rep.fail(format("%s: a script of a batch: %d answered, then %s; its keys %d and %d", what, p.acks, p.last, x, y));
    }
    rep.want(what ~ ": the keys of the lost script", ks.map!(k => got.number(k)).array, 110L.repeat(8).array);
    rep.want(what ~ ": what it made and deleted", [(Key(0, "only here") in got) !is null, (Key(0, "gone") in got) !is null], [false, true]);
}

private void killed(Raft r, Report rep)
{
    immutable lead = r.leader;
    auto ks = iota(10).map!(i => format("w%d", i)).array;
    long done;
    void adds()
    {
        auto c = r.client(lead);
        try
            for (;;)
            {
                c.many(q("EVAL", ADD, 10) ~ ks);
                done++;
            }
        catch (Exception) // (it was killed)
        {
        }
    }

    Task[] ts;
    foreach (_; 0 .. 4)
        ts ~= guard(rep, &adds);
    if (!eventually(() => done >= 500))
        rep.fail("killed: the scripts do not get on");
    r.nodes[lead].stop();
    foreach (t; ts)
        t.join();
    r.leader(lead);
    r.nodes[lead].start();
    r.level;
    auto got = equal(r, rep, "killed");
    auto vals = ks.map!(k => got.number(k)).array;
    if (vals.minElement != vals.maxElement || vals[0] < done)
        rep.fail(format("killed: half a script, or one lost: %s after %d answers", vals, done));
}

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    long[6] count;
    auto r = new Raft(e, "rscr", port, sh);
    scope (exit) r.stopAll();
    try
    {
        mixed(r, r.leader, sh, count, rep);
        r.level;
        equal(r, rep, "mixed load");
        foreach (turn; 0 .. 2)
            if (rep.ok)
                cutOff(r, turn, rep);
        if (rep.ok)
            killed(r, rep);
        if (!r.nodes.all!(n => n.running))
            rep.fail("a node died");
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s shard(s), %d scripts amid %d other rounds", sh, count[0 .. 3].sum, count[3 .. $].sum)) == 0;
}

int run(Env e)
{
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        ok &= one(e, s, cast(ushort)(e.port + 10 * i));
    return !ok;
}
