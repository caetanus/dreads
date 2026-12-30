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
