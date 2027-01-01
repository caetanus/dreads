/// With several shards a script works on the data of its clients, as with one. [CASE,...]
///
/// 1, 3 and 4 shards: what a script or function writes is what clients read and the other way
/// round, also in a pipeline, a transaction, another database; commands about the whole keyspace,
/// blocked clients, PUBLISH, keyspace events and the caller's ACL; many clients at once; all of it
/// there after a kill -9 right behind the last answer. Raft with 1 and 4 shards: on every node.
module checks.script_sharded;

import lib, state, threads;

private enum N = 40; // keys, spread over every shard
private enum SET = "return redis.call('SET',KEYS[1],ARGV[1])", GET = "return redis.call('GET',KEYS[1])";
private enum LIB = `#!lua name=l
redis.register_function('fset', function(k,a) return redis.call('SET',k[1],a[1]) end)
redis.register_function('fsize', function(k,a) return redis.call('DBSIZE') end)`;

private string key(int i) { return format("k%d", i); }

/// The replies as text.
private string[] texts(R[] r) { return r.map!(x => x.toString).array; }

/// What "k0".."k39" should hold: the key behind a mark.
private string[] marked(string mark) { return iota(N).map!(i => mark ~ key(i)).array; }

private string[] each(string delegate(int) f, int n = N) { return iota(n).map!f.array; }

private string[] getAll(Client c) { return texts(c.many(iota(N).map!(i => q("GET", key(i))).array)); }

private void battery(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, format("%s/scrsh%s", e.dir, mode), port, mode.options ~ ["--appendonly", "yes"]);
    scope (exit) s.stop();
    s.start(true).up;
    auto c = new Client(port), c2 = new Client(port);
    R ev(A...)(string script, string[] keys, A args) { return c("EVAL", script, keys.length, keys, args); }
    void fails(string what, R r, string word = "")
    {
        if (!r.err || !r.s.canFind(word))
            rep.fail(format("%s: got %s, want an error with '%s'", what, r, word));
    }

    auto oks = "OK".repeat(N).array;
    // the same data both ways
    rep.want("EVAL SET", each(i => ev(SET, [key(i)], "v" ~ key(i)).toString), oks);
    rep.want("GET after it", getAll(c2), marked("v"));
    c2.many(iota(N).map!(i => q("SET", key(i), "w" ~ key(i))).array);
    rep.want("EVAL GET after SET", each(i => ev(GET, [key(i)]).toString), marked("w"));
    // in a pipeline with commands on the same keys: in order
    rep.want("in a pipeline", texts(c.many(iota(N).map!(i => [q("SET", key(i), "p"), q("EVAL", GET, 1, key(i)), q("EVAL", SET, 1, key(i), "q"),
            q("GET", key(i))]).join)), ["OK", "p", "OK", "q"].repeat(N).join);
    // functions, cached scripts
    rep.want("FUNCTION LOAD", c("FUNCTION", "LOAD", LIB).toString, "l");
    rep.want("FCALL", each(i => c("FCALL", "fset", 1, key(i), "f" ~ key(i)).toString), oks);
    rep.want("GET after FCALL", getAll(c2), marked("f"));
    immutable sha = c("SCRIPT", "LOAD", GET).s;
    rep.want("EVALSHA", each(i => c2("EVALSHA", sha, 1, key(i)).toString), marked("f"));
    // one script, keys of several shards
    rep.want("many keys", ev("local n=0 for i=0,39 do if redis.call('GET','k'..i)=='fk'..i then n=n+1 end end return n", []).toString, ":40");
    auto r = ev("return redis.pcall('MSET','k1','a','k2','b')", []);
    if (mode == "3" || mode == "4")
        fails("MSET over two shards", r, "CROSSSLOT");
    else
        rep.want("MSET", r.toString, "OK");
    // commands about the whole keyspace
    rep.want("DBSIZE", ev("return redis.call('DBSIZE')", []).toString, ":40");
    rep.want("DBSIZE in a function", c("FCALL", "fsize", 0).toString, ":40");
    rep.want("KEYS", ev("return #redis.call('KEYS','*')", []).toString, ":40");
    rep.want("SCAN", ev("local cur,n='0',0 repeat local r=redis.call('SCAN',cur) cur=r[1] n=n+#r[2] until cur=='0' return n", []).toString, ":40");
    r = ev("return redis.call('RANDOMKEY')", []);
    if (!iota(N).any!(i => r == key(i)))
        rep.fail("RANDOMKEY: " ~ r.toString);
    // another database
    ev("redis.call('SELECT',3) return redis.call('SET',KEYS[1],'db3')", ["dbk"]);
    rep.want("SELECT in a script does not reach its client", c("GET", "dbk").toString, "nil");
    c2("SELECT", 3);
    rep.want("SELECT in a script", c2("GET", "dbk").toString, "db3");
    c2("SELECT", 0);
    // RESP3 inside the script
    c("HSET", "h", "f", "1");
    rep.want("setresp 3", ev("redis.setresp(3) return redis.call('HGETALL',KEYS[1])['map']['f']", ["h"]).toString, "1");
    // an error after a write keeps the write
    fails("an error in a script", ev("redis.call('SET',KEYS[1],'kept') error('boom')", ["ek"]), "boom");
    rep.want("the write before the error", c("GET", "ek").toString, "kept");
    fails("EVAL_RO that writes", c("EVAL_RO", SET, 1, "ek", "x"));
    blocked(port, c, rep);
    events(port, c, rep);
    // in a transaction
    rep.want("MULTI", c.atomic(q("EVAL", SET, 1, "tx", "1"), q("GET", "tx")).toString, "[OK, 1]");
    // the caller's ACL holds for every call
    c("ACL", "SETUSER", "bob", "on", ">pw", "~ok*", "+@all", "-del");
    auto bob = new Client(port);
    bob("AUTH", "bob", "pw");
    foreach (i; 0 .. 8)
    {
        rep.want("ACL, allowed", bob("EVAL", format("return redis.call('SET','ok%d','1')", i), 0).toString, "OK");
        fails("ACL, key", bob("EVAL", format("return redis.call('SET','no%d','1')", i), 0), "NOPERM");
        fails("ACL, command", bob("EVAL", format("return redis.call('DEL','ok%d')", i), 0), "NOPERM");
    }
    crowd(port, c, rep);
    // durable when the answer arrives: the process dies right after it
    foreach (i; 0 .. N)
        ev(SET, [key(i)], "aof" ~ key(i));
    s.again;
    c = new Client(port);
    rep.want("after a kill -9", getAll(c), marked("aof"));
    c("SELECT", 3);
    rep.want("after a kill -9, database 3", c("GET", "dbk").toString, "db3");
    c("SELECT", 0);
    rep.want("FLUSHALL", c("EVAL", "return redis.call('FLUSHALL')", 0).toString, "OK");
    rep.want("after it", texts(c.many(q("DBSIZE"), q("GET", "k1"))), [":0", "nil"]);
    if (!s.stop(15))
        rep.fail("it does not stop");
    else
        rep.want("exit code", s.code, 0);
}

/// A script wakes blocked clients, wherever the key lives.
private void blocked(ushort port, Client c, Report rep)
{
    void wakes(string what, string[] block, string script, string key, string want)
    {
        auto b = new Client(port, 1.seconds); // (well before they would give up)
        scope (exit) b.close();
        b.post(block);
        if (!eventually(() => c.info("clients", "blocked_clients") == "1", 5.seconds, 1.msecs))
            rep.fail(what ~ " does not block");
        c("EVAL", script, 1, key);
        auto got = b.read;
        rep.want(what, want.length ? got.toString : got.a[0].a[0].s, want.length ? want : key);
    }

    foreach (i; 0 .. 8)
    {
        immutable l = format("bl%d", i), x = format("xs%d", i);
        wakes("BLPOP", q("BLPOP", l, 5), "return redis.call('RPUSH',KEYS[1],'x')", l, format("[%s, x]", l));
        wakes("XREAD", q("XREAD", "BLOCK", 5000, "STREAMS", x, "$"), "return redis.call('XADD',KEYS[1],'*','a','1')", x, "");
    }
}

/// PUBLISH from a script, and the keyspace events of what it writes.
private void events(ushort port, Client c, Report rep)
{
    auto subs = iota(6).map!(_ => new Client(port)).array;
    foreach (s; subs)
        s("SUBSCRIBE", "ch");
    rep.want("PUBLISH", c("EVAL", "return redis.call('PUBLISH','ch','hey')", 0).toString, ":6");
    foreach (s; subs)
        rep.want("a subscriber", s.read.toString, "[message, ch, hey]");
    c("CONFIG", "SET", "notify-keyspace-events", "KEA");
    auto n = new Client(port);
    n("PSUBSCRIBE", "__keyevent@0__:set");
    foreach (i; 0 .. 8)
        c("EVAL", SET, 1, key(i), "n");
    rep.want("keyspace events", iota(8).map!(_ => n.read.a[3].s).array.sort.array, iota(8).map!key.array);
    c("CONFIG", "SET", "notify-keyspace-events", "");
}

/// Many clients at once: nothing lost, nothing stuck.
private void crowd(ushort port, Client c, Report rep)
{
    void count()
    {
        auto x = new Client(port, 20.seconds);
        foreach (_; 0 .. 10)
            foreach (r; x.many(iota(50).map!(i => q("EVAL", "return redis.call('INCR',KEYS[1])", 1, format("ctr%d", i % 10))).array))
                if (r.type != ':')
                    throw new Exception("many clients: " ~ r.toString);
    }

    void delegate()[] jobs = [&count, &count, &count, &count, &count, &count, &count, &count];
    together(rep, jobs);
    rep.want("many clients, INCRs in all", iota(10).map!(i => c("GET", format("ctr%d", i)).num).sum, 4000);
    // commands about all shards amid scripts and functions with keys: neither waits for the other for ever
    void mixed(int w)
    {
        auto x = new Client(port, 20.seconds);
        foreach (i; 0 .. 100)
        {
            auto a = [x("FCALL", "fsize", 0), x("FCALL", "fset", 1, key((i + w) % N), "m"), x("DBSIZE")];
            if (a[0].type != ':' || a[1] != "OK" || a[2].type != ':')
                throw new Exception(format("mixed: %s", a));
        }
    }

    jobs = null;
    foreach (w; 0 .. 6)
        (int w) { jobs ~= () => mixed(w); }(w);
    together(rep, jobs);
}

private void raft(Env e, string shards, ushort port, Report rep)
{
    auto r = new Raft(e, "scrshr", port, shards);
    scope (exit) r.stopAll();
    immutable lead = r.leader;
    auto c = r.client(lead);
    rep.want("EVAL SET", each(i => c("EVAL", SET, 1, key(i), "r" ~ key(i)).toString), "OK".repeat(N).array);
    rep.want("EVAL GET", each(i => c("EVAL", GET, 1, key(i)).toString), marked("r"));
    r.level;
    foreach (i; 0 .. 3)
        rep.want(format("node %d%s", i, i == lead ? " (leader)" : ""), getAll(r.client(i)), marked("r"));
    auto a = r.client((lead + 1) % 3)("EVAL", SET, 1, "k1", "x");
    if (!a.err || !a.s.canFind("READONLY"))
        rep.fail("a follower's script that writes: " ~ a.toString);
    rep.want("FLUSHALL", c("EVAL", "return redis.call('FLUSHALL')", 0).toString, "OK");
    foreach (i; 0 .. 3)
        if (!eventually(() => ask(r.nodes[i].port, q("DBSIZE"))[0] == ":0"))
            rep.fail(format("node %d has %s keys after a FLUSHALL", i, ask(r.nodes[i].port, q("DBSIZE"))[0]));
}

int run(Env e)
{
    bool ok = true;
    foreach (i, name; e.args.length ? e.args[0].split(",") : ["1", "3", "4", "raft1", "raft4"] ~ (e.bin.hasThreads ? ["T4", "raftT4"] : null))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 5 * i);
        try
        {
            if (name.startsWith("raft"))
                raft(e, name[4 .. $], port, rep);
            else
                battery(e, name, port, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(name) == 0;
    }
    return !ok;
}
