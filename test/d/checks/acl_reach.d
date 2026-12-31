/// A user reaches nothing but what a rule of theirs gives: through a search index, a script, a transaction,
/// a command between shards, or a name nobody knows. [MODE,...]
module checks.acl_reach;

import lib, modes, state;

private enum CREATE = ["ON", "HASH", "PREFIX", "1", "pay:", "SCHEMA", "who", "TEXT", "sum", "TEXT"];

int run(Env e)
{
    return each(e, "acl-reach", ALL, (Report rep, string mode, ushort port, Server srv) {
        if (mode[0] == 'T')
            return; // (no search there)
        writable(port);
        auto a = new Client(port);
        a("DEL", "up");
        foreach (i; 0 .. 20)
        {
            a("HSET", format("pay:%d", i), "who", "ann", "sum", "9000");
            a("HSET", format("mine:%d", i), "who", "bob", "sum", "1");
        }
        rep.want("create", a.many([q("FT.CREATE", "ix") ~ CREATE, q("FT.CREATE", "all", "ON", "HASH", "SCHEMA", "who", "TEXT"),
            q("FT.CREATE", "my", "ON", "HASH", "PREFIX", "1", "mine:", "SCHEMA", "who", "TEXT"),
            q("FT.CREATE", "two", "ON", "HASH", "PREFIX", "2", "mine:", "pay:", "SCHEMA", "who", "TEXT"),
            q("FT.ALIASADD", "al", "ix")]).to!string, "[OK, OK, OK, OK, OK]");
        rep.want("indexed", eventually(() => a("FT.SEARCH", "ix", "ann", "LIMIT", "0", "0").toString == "[:20]", 10.seconds), true);

        enum NO = "-NOPERM User does not have the required permissions to query the index";
        Client as(string name, string[] rules...)
        {
            rep.want("setuser " ~ name, a(q("ACL", "SETUSER", name, "reset", "on", ">p") ~ rules).toString, "OK");
            auto c = new Client(port);
            rep.want("auth " ~ name, eventually(() => c("AUTH", name, "p").toString == "OK", 5.seconds), true);
            return c;
        }

        auto u = as("lim", "~mine:*", "+@all");
        string[][] ask(string ix)
        {
            return [q("FT.SEARCH", ix, "*"), q("FT.AGGREGATE", ix, "*", "LOAD", "1", "sum"), q("FT.EXPLAIN", ix, "ann"),
                q("FT.EXPLAINCLI", ix, "ann"), q("FT.INFO", ix), q("FT.TAGVALS", ix, "who"), q("FT.PROFILE", ix, "SEARCH", "QUERY", "*"),
                q("FT.SPELLCHECK", ix, "anm"), q("FT.SYNDUMP", ix), q("FT.SYNUPDATE", ix, "g", "ann", "eve"),
                q("FT.CURSOR", "READ", ix, "1"), q("FT.ALTER", ix, "SCHEMA", "ADD", "z", "TEXT"), q("FT.ALIASADD", "b", ix),
                q("FT.ALIASUPDATE", "al2", ix), q("FT.DROPINDEX", ix), q("FT.DROPINDEX", ix, "DD")];
        }

        foreach (ix; ["ix", "al", "all", "two"])
            foreach (cmd; ask(ix))
            {
                rep.want(cmd.join(" "), u(cmd).toString, NO);
                auto way = u.many([q("MULTI"), cmd, q("EXEC")]);
                rep.want("multi " ~ cmd.join(" "), way[1].toString, NO);
                auto s = u(q("EVAL", "return redis.pcall(unpack(ARGV))", "0") ~ cmd).toString;
                rep.want("script " ~ cmd.join(" "), s.canFind("not have the required permissions") || s.canFind("not allowed from script"), true);
            }
        rep.want("alias gone", u("FT.ALIASDEL", "al").toString, NO);
        rep.want("no index", u("FT.SEARCH", "nix", "*").toString, "-SEARCH_INDEX_NOT_FOUND Index not found: nix");
        rep.want("what is theirs", u("FT.SEARCH", "my", "bob", "LIMIT", "0", "0").toString, "[:20]");
        rep.want("an index of others' keys", u(q("FT.CREATE", "new") ~ CREATE).toString, NO);
        rep.want("of all keys", u("FT.CREATE", "new", "SCHEMA", "who", "TEXT").toString, NO);
        rep.want("of one of theirs and one not", u("FT.CREATE", "new", "PREFIX", "2", "mine:", "p", "SCHEMA", "who", "TEXT").toString, NO);
        rep.want("of theirs", u("FT.CREATE", "new", "PREFIX", "1", "mine:1", "SCHEMA", "who", "TEXT").toString, "OK");
        rep.want("nothing was done", a("DBSIZE").toString, ":40");

        // which patterns are enough: one that has every key of the prefix, readable; to delete them, writable
        string may(string[] rules...)
        {
            a(q("ACL", "SETUSER", "p", "reset", "on", ">p", "+@all") ~ rules);
            string got;
            foreach (cmd; [q("FT.SEARCH", "ix", "*"), q("FT.DROPINDEX", "ix", "DD")])
            {
                const r = a(q("ACL", "DRYRUN", "p") ~ cmd).toString;
                got ~= r == "OK" ? 'y' : 'n';
            }
            return got;
        }

        foreach (x; [["~*", "yy"], ["~pay:*", "yy"], ["~pay:**", "yy"], ["~pa*", "yy"], ["~pay:1*", "nn"], ["~pay:", "nn"], ["~pay:?*", "nn"],
                ["~p?y:*", "nn"], ["~pay[:]*", "nn"], ["~pay\\:*", "nn"], ["~*:*", "nn"], ["%R~pay:*", "yn"], ["%W~pay:*", "nn"], ["%R~*", "yn"],
                ["~mine:*", "nn"], ["resetkeys", "nn"]])
            rep.want(x[0], may(x[0]), x[1]);
        rep.want("one pattern, told in two", may("%R~pay:*", "%W~pay:*"), "yy");
        rep.want("two halves are no whole", may("%R~pay:*", "%W~pa*"), "yn");
        rep.want("a selector", may("~mine:*", "(+@all ~pay:*)"), "yy");
        rep.want("a selector without the command", may("~mine:*", "(+get ~pay:*)"), "nn");
        rep.want("the command and the keys in different ones", may("-@search", "~pay:*", "(+@search ~mine:*)"), "nn");

        // SORT makes names of keys out of the data: BY (with a star) and GET are for who may read all keys. The answers are
        // those of Redis 8: y(es), b(y) and g(et) refused, k(ey), c(ommand), e(rror in the words)
        static immutable SORTS = ["SORT {t}l", "SORT {t}l BY {t}w_*", "SORT {t}l BY nosort", "SORT {t}l BY {t}w_1", "SORT {t}l GET {t}w_*", "SORT {t}l GET {t}w_1", "SORT {t}l GET #", "SORT {t}l BY nosort GET #", "SORT_RO {t}l GET {t}w_*", "SORT_RO {t}l BY {t}w_*", "SORT_RO {t}l GET #", "SORT {t}l STORE {t}d", "SORT {t}l GET # STORE {t}d", "SORT {t}l GET {t}w_* STORE {t}d", "SORT {t}l STORE {t}x", "SORT {t}l LIMIT 0 1 GET {t}w_*", "SORT {t}l BY", "SORT {t}l GET", "SORT {t}l foo GET {t}w_*", "SORT {t}l LIMIT GET {t}w_*", "SORT {t}l by {t}w_* STORE {t}x", "SORT {t}l STORE BY {t}w_*", "SORT {t}l GET BY"];
        a("RPUSH", "{t}l", "1", "2");
        a("SET", "{t}w_1", "9");
        static char letter(string r)
        {
            return r.startsWith("-ERR BY") ? 'b' : r.startsWith("-ERR GET") ? 'g' : r.canFind("access a key") ? 'k'
                : r.startsWith("-NOPERM") ? 'c' : r.startsWith("-") ? 'e' : 'y';
        }

        foreach (x; [["+@all;~{t}l;~{t}d", "ybyygggggbgyggkgeeeekkg"],
                ["+@all;%R~*;~{t}d", "yyyyyyyyyyyyyykyeeeekky"],
                ["+@all;%W~*;%R~{t}l", "ybyygggggbgyggygeeeebeg"],
                ["+@all;~*", "yyyyyyyyyyyyyyyyeeeeyey"],
                ["+@all;~{t}l;(+sort ~*)", "yyyyyyyygbgyyyyyeeeeyey"],
                ["+@all;~{t}l;(+get ~*)", "ybyygggggbgkkkkgeeeekkg"],
                ["+@all;~{t}l;(+sort %R~*)", "yyyyyyyygbgkkkkyeeeekky"],
                ["+@all;~{t}*", "ybyygggggbgyggygeeeebkg"],
                ["-@all;+get;~*", "ccccccccccccccccccccccc"]])
        {
            auto s = as("s" ~ x[0].length.to!string, x[0].split(";"));
            rep.want("sort of " ~ x[0], SORTS.map!(w => letter(s(w.split).toString)).to!string, x[1]);
            rep.want("queued, of " ~ x[0], SORTS.map!((w) {
                auto r = s.many([q("MULTI"), w.split, q("EXEC")]);
                return r[1].toString == "QUEUED" ? letter(r[2].a[0].toString) : letter(r[1].toString);
            }).to!string, x[1]);
            rep.want("in a script, of " ~ x[0], SORTS.map!((w) {
                auto r = s(q("EVAL", "local r = redis.pcall(unpack(ARGV)); if type(r) == 'table' and r.err then return {'-' .. r.err} end; return 'y'", "1", "{t}l") ~ w.split);
                return letter(r.a.length ? r.a[0].toString : r.toString);
            }).to!string, mode.endsWith("4") && x[1][$ - 2] == 'k' ? x[1][0 .. $ - 2] ~ 'e' ~ x[1][$ - 1] : x[1]); // (a key named BY is in another shard)
        }
        a("DEL", "{t}l", "{t}w_1", "{t}d", "{t}x", "BY");

        // a key named like a word, and a word where a name is: the keys Redis 8 tells, and no other is asked about
        foreach (x; [[`SORT s STORE store ALPHA`, "s store"],
                [`SORT s STORE by STORE d`, "s d"],
                [`SORT s STORE get STORE d`, "s d"],
                [`SORT s STORE limit STORE d`, "s d"],
                [`SORT s BY store ALPHA`, "s"],
                [`SORT s GET store STORE d`, "s d"],
                [`SORT s LIMIT store store STORE d`, "s d"],
                [`SORT s LIMIT 0 1 STORE d DESC`, "s d"],
                [`SORT s STORE a STORE b`, "s b"],
                [`GEORADIUS s 1 1 1 km STORE store`, "s store"],
                [`GEORADIUS s 1 1 1 km STORE storedist`, "s storedist"],
                [`GEORADIUS s 1 1 1 km STOREDIST store WITHDIST`, "s store"],
                [`GEORADIUSBYMEMBER s store 1 km`, "s"],
                [`GEORADIUSBYMEMBER s store 1 km STORE d`, "s d"],
                [`XREAD STREAMS streams 0`, "streams"],
                [`XREAD STREAMS block 0`, "block"],
                [`XREAD COUNT 1 BLOCK 1 STREAMS a streams 0 0`, "a streams"],
                [`XREADGROUP GROUP streams c STREAMS k >`, "k"],
                [`XREADGROUP GROUP streams streams STREAMS k >`, "k"],
                [`XREADGROUP GROUP block streams COUNT 1 NOACK STREAMS k >`, "k"],
                [`XREADGROUP GROUP noack count STREAMS k1 k2 > >`, "k1 k2"],
                [`XREADGROUP GROUP g c BLOCK 1 NOACK STREAMS block streams > >`, "block streams"],
                [`MIGRATE h 1 k 0 1`, "k"],
                [`MIGRATE h 1 "" 0 1 AUTH keys KEYS a b`, "a b"],
                [`MIGRATE h 1 "" 0 1 AUTH2 u keys KEYS a b`, "a b"],
                [`MIGRATE h 1 "" 0 1 AUTH2 keys auth KEYS keys`, "keys"],
                [`MIGRATE keys 1 "" 0 1 COPY KEYS a`, "a"]])
        {
            const cmd = x[0].split.map!(w => w == `""` ? "" : w).array, keys = x[1].split;
            rep.want("keys of " ~ x[0], a(q("COMMAND", "GETKEYS") ~ cmd).a.map!(k => k.toString).array.sort.array, keys.dup.sort.array);
            string dry(const string[] have)
            {
                a(q("ACL", "SETUSER", "p", "reset", "on", "nopass", "+@all") ~ have.map!(k => "~" ~ k).array);
                return a(q("ACL", "DRYRUN", "p") ~ cmd).toString;
            }

            if (!x[0].canFind(" GET "))
                rep.want("may, " ~ x[0], dry(keys), "OK");
            foreach (i, k; keys) // (without this one, and with every other word there is)
                rep.want("without " ~ k ~ ", " ~ x[0], dry(cmd[1 .. $].filter!(w => w != k && w.length).array), "User p has no permissions to access the '" ~ k ~ "' key");
        }
        a("XADD", "{t}k", "1-1", "f", "v");
        a("XADD", "block", "1-1", "f", "v");
        foreach (g; ["streams", "block"])
        {
            a("XGROUP", "CREATE", "{t}k", g, "0");
            rep.want("a group named " ~ g, a("XREADGROUP", "GROUP", g, "streams", "BLOCK", "10", "STREAMS", "{t}k", ">").toString, "[[{t}k, [[1-1, [f, v]]]]]");
        }
        rep.want("a stream named block", a("XREAD", "STREAMS", "block", "0").toString, "[[block, [[1-1, [f, v]]]]]");
        a("DEL", "{t}k");
        a("DEL", "block");

        // a right taken away counts at once, and at EXEC
        auto w = as("w", "~*", "+@all");
        w.many([q("MULTI"), q("FT.SEARCH", "ix", "*")]);
        a("ACL", "SETUSER", "w", "resetkeys", "~mine:*");
        rep.want("exec after", w("EXEC").toString.canFind(NO[1 .. $]), true);
        rep.want("after", w("FT.SEARCH", "ix", "*").toString, NO);

        // what is between shards, or is not at all, is nobody's
        foreach (cmd; [q("DREADS.FTSEARCHPART", "ix", "*"), q("DREADS.FTAGGPART", "ix", "*"), q("DREADS.VINIT", "mine:v"), q("QSTATS", "pay:1"),
                q("QBYTES", "pay:1"), q("NOSUCH", "pay:1"), q("N".replicate(25), "x"), q("N".replicate(33), "x"), q("N".replicate(70), "x")])
            rep.want(cmd[0], u(cmd).toString.startsWith("-ERR unknown command '" ~ cmd[0]), true);
        foreach (cmd; [q("CONFIG", "NOSUCH"), q("CLIENT", "S".replicate(40)), q("OBJECT", "NOSUCH", "pay:1"), q("XINFO", "NOSUCH", "pay:1")])
            rep.want(cmd.join(" "), u(cmd).toString.startsWith("-ERR unknown subcommand"), true);
        rep.want("log", a("ACL", "LOG").toString.canFind("nosuch"), false);
    });
}
