/// DEBUG RELOAD, LOADAOF, DIGEST, DIGEST-VALUE, POPULATE and OBJECT do what they say: keys of every kind come
/// back as they were, the digest is the same over any number of shards and moves with any change. [MODE,...]
module checks.debug_words;

import lib, modes;
import std.conv : text;

private string digest(Client c) { return c("DEBUG", "DIGEST").toString; }

private void fill(Client c)
{
    c("SET", "s", "hello");
    c("SET", "n", 12345);
    c("SET", "bin", "\0\r\n\xff$");
    c("SET", "late", "x", "PXAT", 4_000_000_000_000);
    c("RPUSH", "l", 1, 2, "three", "x".replicate(9000));
    c("RPUSH", "nums", 1, 2, 3);
    c("SADD", "ints", 3, 1, 2);
    c("SADD", "words", "a", "b", "");
    c("ZADD", "z", 1.5, "a", "-inf", "b", 0.1, "c", 3, "d");
    c("HSET", "h", "f", 1, "g", "two");
    c("HSET", "ht", "f", 1, "g", "two");
    c("HPEXPIREAT", "ht", 4_000_000_000_000, "FIELDS", 1, "g");
    c("XADD", "x", "1-1", "a", 1);
    c("XADD", "x", "2-1", "a", 2, "b", 3);
    c("XDEL", "x", "2-1");
    c("PFADD", "hll", "a", "b", "c");
    c("GEOADD", "geo", 13.361389, 38.115556, "Palermo");
    c("VADD", "vs", "VALUES", 3, 1, 2, 3, "e1");
    c("JSON.SET", "j", "$", `{"b":[1,2.5,null],"a":{"x":"y"}}`);
    foreach (i; 0 .. 1000)
        c("HSET", "big", "field" ~ i.text, i);
    foreach (i; 0 .. 300)
        c("SADD", "bigset", "m" ~ i.text);
    c("SELECT", 9);
    c("SET", "s", "of nine");
    c("SELECT", 0);
}

private string all(Client c)
{
    string o;
    foreach (cmd; ["GET s", "GET n", "GET bin", "PEXPIRETIME late", "LRANGE l 0 -1", "LRANGE nums 0 -1", "ZRANGE z 0 -1 WITHSCORES",
            "HGET h g", "HPEXPIRETIME ht FIELDS 2 f g", "XRANGE x - +", "XPENDING x grp", "PFCOUNT hll", "GEOPOS geo Palermo", "VSIM vs VALUES 3 1 2 3 WITHSCORES",
            "JSON.GET j", "HLEN big", "HGET big field77", "SCARD bigset", "SMISMEMBER words a b c", "SMISMEMBER ints 1 2 3 4", "DBSIZE",
            "OBJECT ENCODING ints", "OBJECT ENCODING h", "OBJECT ENCODING big", "OBJECT ENCODING nums", "OBJECT ENCODING z"])
        o ~= cmd ~ " " ~ c(cmd.split(" ")).toString ~ "\n";
    return o ~ c("XINFO", "STREAM", "x").toString;
}

private __gshared string first; // the digest in the first mode

private void one(Report rep, string mode, ushort port)
{
    void must(bool ok, string what, string got)
    {
        if (!ok)
            rep.fail(what ~ ": " ~ got);
    }

    auto c = new Client(port, 20.seconds);
    c("DEL", "up");
    rep.want("digest of nothing", digest(c), "0".replicate(40));
    c.fill;
    immutable plain = digest(c);
    must(plain.length == 40 && plain != "0".replicate(40), "a digest", plain);
    if (first is null)
        first = plain;
    rep.want("the digest is the one of the first mode", plain, first);
    c("XGROUP", "CREATE", "x", "grp", 0); // (when it was given to whom is in the digest too)
    c("XREADGROUP", "GROUP", "grp", "one", "COUNT", 1, "STREAMS", "x", ">");
    immutable d = digest(c), were = all(c);
    must(d != plain, "the digest sees a group", "the same");

    foreach (cmd; ["RELOAD", "RELOAD NOSAVE", "RELOAD NOSAVE NOFLUSH MERGE"])
    {
        rep.want(cmd, c(["DEBUG"] ~ cmd.split(" ")).toString, "OK");
        rep.want("digest after " ~ cmd, digest(c), d);
        rep.want("all after " ~ cmd, all(c), were);
    }

    // any change is seen, and undone gives the old one
    foreach (x; [["APPEND s x", "SET s hello"], ["LSET l 0 2", "LSET l 0 1"], ["SADD ints 9", "SREM ints 9"], ["ZADD z 2 a", "ZADD z 1.5 a"],
            ["HSET h f 2", "HSET h f 1"], ["PERSIST late", "PEXPIREAT late 4000000000000"], ["RENAME s {s}2", "RENAME {s}2 s"], ["MOVE s 3", ""],
            ["XGROUP CREATECONSUMER x grp two", "XGROUP DELCONSUMER x grp two"]])
    {
        c(x[0].split(" "));
        must(digest(c) != d, "the digest sees " ~ x[0], "the same");
        if (x[1].length)
            c(x[1].split(" "));
        else
        {
            c("SELECT", 3);
            c("MOVE", "s", 0);
            c("SELECT", 0);
        }
        rep.want("digest after " ~ x[0] ~ " and " ~ x[1], digest(c), d);
    }

    // values: the name does not count, the content does
    c("COPY", "big", "{big}2");
    c("COPY", "z", "{z}2");
    auto v = c("DEBUG", "DIGEST-VALUE", "big", "{big}2", "z", "{z}2", "none").a;
    rep.want("values", v.length, 5);
    must(v[0].toString == v[1].toString && v[2].toString == v[3].toString && v[0].toString != v[2].toString, "digests of values", v.to!string);
    rep.want("of no key", v[4].toString, "0".replicate(40));
    c("DEL", "{big}2");
    c("DEL", "{z}2");
    foreach (k; ["s", "l", "z", "h", "x", "big"])
        must(c("DEBUG", "OBJECT", k).toString.canFind("encoding:"), "OBJECT " ~ k, "no answer");
    rep.want("OBJECT none", c("DEBUG", "OBJECT", "none").toString, "-ERR no such key");

    // who watched is told
    auto w = new Client(port, 20.seconds);
    w("WATCH", "s");
    c("DEBUG", "RELOAD");
    w("MULTI");
    w("PING");
    must(w("EXEC").nil, "EXEC after RELOAD", "went through");

    immutable raft = mode.startsWith("raft"), log = mode == "1" || mode == "4";
    // the log: what it holds is what comes back
    immutable loaded = c("DEBUG", "LOADAOF").toString;
    rep.want("LOADAOF", loaded, log ? "OK" : "-ERR Error trying to load the AOF files, check server logs.");
    rep.want("digest after LOADAOF", digest(c), d);
    rep.want("all after LOADAOF", all(c), were);
    if (log)
    {
        immutable had = c("DBSIZE").num;
        c("DEBUG", "POPULATE", 5, "unlogged");
        rep.want("with keys past the log", c("DBSIZE").num, had + 5);
        c("DEBUG", "LOADAOF");
        rep.want("they are not in the log", digest(c), d);
        c("SET", "s", "after"); // and the log goes on
        c("DEBUG", "LOADAOF");
        rep.want("a write after LOADAOF", c("GET", "s").toString, "after");
        c("SET", "s", "hello");
    }

    if (raft)
        must(c("DEBUG", "POPULATE", 5).err, "POPULATE in raft", "said yes");
    else
    {
        immutable n = c("DBSIZE").num;
        c("SET", "key:7", "mine");
        rep.want("POPULATE", c("DEBUG", "POPULATE", 5000).toString, "OK");
        rep.want("so many", c("DBSIZE").num, n + 5000);
        rep.want("the one that was there", c("GET", "key:7").toString, "mine");
        rep.want("one of them", c("GET", "key:4999").toString, "value:4999");
        c("DEBUG", "POPULATE", 2, "pp", 20);
        rep.want("filled", c("GET", "pp:1").toString, "value:1" ~ "\0".replicate(13));
        c("DEBUG", "POPULATE", 2, "pq", 3);
        rep.want("cut", c("GET", "pq:1").toString, "val");
        c("DEBUG", "POPULATE", 1, "wide", 3_000_000);
        rep.want("wide", c("STRLEN", "wide:0").num, 3_000_000);
    }
    foreach (x; BAD)
        rep.want("DEBUG " ~ x[0], c(["DEBUG"] ~ x[0].split(" ")).toString, x[1]);
}

private enum WRONG(string s) = "-ERR unknown subcommand or wrong number of arguments for '" ~ s ~ "'. Try DEBUG HELP.";
private immutable string[2][] BAD = [
    ["POPULATE", WRONG!"POPULATE"], ["POPULATE x", "-ERR value is out of range, must be positive"],
    ["POPULATE -1", "-ERR value is out of range, must be positive"], ["POPULATE 1 a x", "-ERR value is out of range, must be positive"],
    ["POPULATE 1 a 2 3", WRONG!"POPULATE"], ["RELOAD FOO", "-ERR DEBUG RELOAD only supports the MERGE, NOFLUSH and NOSAVE options."],
    ["DIGEST x", WRONG!"DIGEST"], ["OBJECT", WRONG!"OBJECT"], ["OBJECT a b", WRONG!"OBJECT"], ["FOO", WRONG!"FOO"],
];

int run(Env e) { return each(e, "debug-words", ALL, (r, mode, port, srv) => one(r, mode, port), "--appendonly", "yes"); }
