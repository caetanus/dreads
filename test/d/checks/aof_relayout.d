/// A change of the shard count neither loses nor invents data. [FROM-TO,...] (sN shards, tN threads)
///
/// A log full of commands whose keys end up on different shards afterwards (MSET, SINTERSTORE,
/// RENAME, SWAPDB, DEL of many, FLUSHALL, other databases, a time to live, a user, a Search index)
/// is started with another count; the whole keyspace is the same, also after one more restart.
module checks.aof_relayout;

import lib, state, threads;

private string[] mode(string m) { return [m[0] == 't' ? "--threads" : "--shards", m[1 .. $]]; }

private void history(Client c, string from, bool search)
{
    void does(A...)(A args)
    {
        auto r = c(args);
        if (r.err)
            throw new Exception(format("%-(%s %): %s", q(args)[0 .. min($, 3)], r));
    }

    does("SET", "ghost", 1);
    does("FLUSHALL");
    if (search)
        does("FT.CREATE", "ix", "PREFIX", 1, "doc:", "SCHEMA", "t", "TAG");
    auto keys = iota(60).map!(i => format("k%d", i)).array;
    if (from == "s1" || from[0] == 't') // any keys go together
    {
        does("MSET", keys.map!(k => [k, "v" ~ k]).join);
        does("DEL", keys[0 .. 20]);
    }
    else
        foreach (k; keys[20 .. $])
            does("SET", k, "v" ~ k);
    foreach (i; 0 .. 30)
    {
        does("SADD", format("s%d", i), "a", "b", i);
        does("RPUSH", format("l%d", i), 1, 2, 3);
        does("LPOP", format("l%d", i));
        does("INCR", format("n%d", i % 7));
    }
    if (from == "s1")
    {
        foreach (i; iota(0, 20, 2))
        {
            does("SINTERSTORE", format("i%d", i), format("s%d", i), format("s%d", i + 1));
            does("RENAME", format("k%d", 20 + i), format("moved%d", i));
        }
        does("SELECT", 7);
        does("MSET", "sw1", 1, "sw2", 2);
        does("SWAPDB", 7, 5);
        does("SELECT", 0); // (Search indexes only this one)
    }
    foreach (i; 0 .. 20)
        does("HSET", format("doc:%d", i), "t", i % 2 ? "b" : "a");
    does("SELECT", 5);
    does("HSET", "h", "f", 1, "g", 2);
    does("SELECT", 0);
    does("SET", "ttl", "x", "EX", 1000);
    does("ACL", "SETUSER", "ana", "on", ">pw", "~*", "+get");
}

private string[string] state_(Client c, bool search)
{
    auto all = c.keyspace(0, 5);
    if (search)
        all["search"] = c("FT.SEARCH", "ix", "@t:{a}", "LIMIT", 0, 0).toString;
    foreach (db; [0, 5]) // what KEYS lists must also be reachable by its key
    {
        c("SELECT", db);
        all[format("size of %d", db)] = c("DBSIZE").toString;
    }
    c("SELECT", 0);
    all["it expires"] = (c("TTL", "ttl").num > 900).to!string;
    all["ana"] = c("ACL", "LIST").toString.canFind("user ana ").to!string;
    return all;
}

private string pair(Env e, string from, string to, Report rep)
{
    enum search = true;
    auto s = new Server(e.bin, e.dir ~ "/relayout", e.port, ["--appendonly", "yes"] ~ mode(from));
    scope (exit) s.stop();
    gone(e.port);
    s.start(true).up;
    auto c = new Client(e.port);
    history(c, from, search);
    auto want = state_(c, search);
    immutable n = want.length;
    rep.want("before: Search, ttl, user", [want.get("search", ":10"), want["it expires"], want["ana"]], [search ? "[:10]" : ":10", "true", "true"]);
    s.opts = s.opts[0 .. 2] ~ mode(to);
    foreach (step; ["first", "second"])
    {
        s.again;
        c = new Client(e.port);
        if (auto d = differs(state_(c, search), want))
        {
            rep.fail(step ~ " restart: " ~ d);
            break;
        }
        c("INCR", "n0");
        want = state_(c, search);
    }
    return format("%d keys", n);
}

int run(Env e)
{
    bool ok = true;
    foreach (p; (e.args.length ? e.args[0] : "s1-s4,s4-s1,s4-s8,s8-s3,s1-s1" ~ (e.bin.hasThreads ? ",t4-t2,t4-s4,s4-t4,s1-t2,t2-s1" : "")).split(","))
    {
        auto rep = new Report;
        auto x = p.split("-");
        string note;
        try
            note = pair(e, x[0], x[1], rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(format("%s -> %s, %s", x[0], x[1], note)) == 0;
    }
    return !ok;
}
