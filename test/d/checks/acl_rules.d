/// What a rule of ACL SETUSER gives is what its command may then do, and a rule that would do nothing is refused.
/// [MODE,...]
///
/// Who may only write (%W~k) or only read (%R~k) a key, for the commands on keys, as Redis 8 has it: run for real
/// by such a user, and asked with ACL DRYRUN, with the same answer. The refusals say which rule. A command is allowed
/// that the user's rules, or one of the selectors `(rules)`, allow whole. All of it is there after a kill -9.
module checks.acl_rules;

import lib, raw;
import std.path : buildPath;
import std.range : only;
import std.typecons : tuple;

private enum WRITES = ["SET k v", "SET k v EX 100", "SETNX k v", "SETEX k 100 v", "APPEND k v", "SETRANGE k 0 v", "MSET k v", "DEL k", "UNLINK k",
        "EXPIRE k 100", "PEXPIRE k 100000", "PERSIST k", "LPUSH l v", "RPUSH l v", "LPUSHX l v", "RPUSHX l v", "LSET l 0 v", "LREM l 0 x",
        "LTRIM l 0 100", "LINSERT l BEFORE v x", "SADD s v", "SREM s x", "HSET h f v", "HMSET h f v", "HSETNX h f v", "HDEL h x",
        "HEXPIRE h 100 FIELDS 1 f", "HPERSIST h FIELDS 1 f", "ZADD z 1 v", "ZADD z INCR 1 v", "ZREM z x", "ZREMRANGEBYRANK z 9 9",
        "ZREMRANGEBYSCORE z 90 99", "GEOADD g 1 1 v", "PFADD p v", "XADD x * f v", "XDEL x 1-1", "XTRIM x MAXLEN 100",
        "JSON.SET j $ 1", "JSON.DEL j"];
private enum READS = ["GET k", "MGET k", "GETRANGE k 0 1", "BITCOUNT k", "BITFIELD k GET u8 0", "TTL k", "DUMP k", "LRANGE l 0 1", "LINDEX l 0",
        "SMEMBERS s", "SRANDMEMBER s", "HGET h f", "HGETALL h", "HKEYS h", "ZRANGE z 0 1", "ZSCORE z v", "GEOPOS g v", "PFCOUNT p",
        "XRANGE x - +", "JSON.GET j"];
private enum BOTH = ["SET k v GET", "GETSET k v", "GETDEL k", "INCR k", "BITFIELD k SET u8 0 1", "SETBIT k 0 1", "LPOP l", "SPOP s",
        "HINCRBY n f 1", "ZPOPMIN z", "ZINCRBY z 1 v"];
private enum EITHER = ["STRLEN k", "EXISTS k", "TOUCH k", "TYPE k", "OBJECT ENCODING k", "LLEN l", "SCARD s", "SISMEMBER s v", "HLEN h",
        "HEXISTS h f", "HSTRLEN h f", "ZCARD z", "XLEN x"];

private void whoMay(Client admin, ushort port, Report rep)
{
    auto w = new Client(port), r = new Client(port), n = new Client(port);
    scope (exit) { w.close; r.close; n.close; }
    w("AUTH", "w", "x"); r("AUTH", "r", "x"); n("AUTH", "n", "x");
    void those(string[] forms, bool toW, bool toR)
    {
        foreach (f; forms)
        {
            auto cmd = f.split(" ");
            foreach (who; only(tuple("w", w, toW), tuple("r", r, toR), tuple("n", n, false)))
            {
                immutable what = who[0] ~ ": " ~ f;
                rep.want(what, !who[1](cmd).toString.startsWith("-NOPERM"), who[2]);
                rep.want("DRYRUN " ~ what, admin(q("ACL", "DRYRUN", who[0]) ~ cmd).toString,
                        who[2] ? "OK" : format("User %s has no permissions to access the '%s' key", who[0], cmd[0] == "OBJECT" ? cmd[2] : cmd[1]));
            }
        }
    }
    those(WRITES, true, false);
    those(READS, false, true);
    those(BOTH, false, false);
    those(EITHER, true, true);
}

/// Those who may everything but one thing: at once, in a transaction and from a script.
private void allBut(Client admin, ushort port, bool scripts, Report rep)
{
    enum DB = "-NOPERM No permissions to access database", CH = "-NOPERM No permissions to access a channel";
    foreach (t; only(tuple("nodb", "resetdbs", q("GET", "k"), DB), tuple("db3", "db=3", q("COPY", "k", "{k}2", "DB", "3"), DB),
            tuple("db3", "db=3", q("SELECT", "4"), DB), tuple("db0", "db=0", q("COPY", "k", "{k}2", "DB", "3"), DB),
            tuple("nosub", "-config|set", q("CONFIG", "SET", "maxmemory", "0"), "-NOPERM User nosub has no permissions to run the 'config|set' command"),
            tuple("noenc", "-object|encoding", q("OBJECT", "ENCODING", "k"), "-NOPERM User noenc has no permissions to run the 'object|encoding' command"),
            tuple("noch", "&!x*", q("PUBLISH", "x1", "m"), CH), tuple("noch", "&!x*", q("SUBSCRIBE", "x1"), CH)))
    {
        admin("ACL", "SETUSER", t[0], "reset", "on", "nopass", "+@all", "~*", "&*", t[1]);
        auto c = new Client(port);
        scope (exit) c.close;
        immutable what = t[0] ~ ": " ~ t[2].join(" ");
        c("AUTH", t[0], "x");
        rep.want(what, c(t[2]).toString, t[3]);
        c("MULTI");
        rep.want(what ~ ", in MULTI", c(t[2]).toString, t[3]);
        rep.want(what ~ ", EXEC", c("EXEC").toString.startsWith("-EXECABORT"), true);
        if (scripts && !t[2][0].among("CONFIG", "SUBSCRIBE", "SELECT"))
            rep.want(what ~ ", in a script", c(q("EVAL", "return redis.call(unpack(ARGV))", "1", "k") ~ t[2]).toString.startsWith(t[3]), true);
    }
    auto c = new Client(port);
    scope (exit) c.close;
    c("AUTH", "noch", "x");
    rep.want("another channel", c("PUBLISH", "y", "m").toString, ":0");
    if (!scripts)
        return;
    c("AUTH", "db0", "x");
    rep.want("another database, from a script", c("EVAL", "redis.call('SELECT', 3); return redis.call('GET', KEYS[1])", 1, "k").toString.startsWith("-NOPERM"), true);
    rep.want("its own database", c("EVAL", "return redis.call('GET', KEYS[1])", 1, "k").toString.startsWith("-NOPERM"), false);
}

/// Of the root and the selectors one has to allow all of a command.
private void selectors(Client admin, ushort port, bool scripts, Report rep)
{
    enum KEY = "-NOPERM No permissions to access a key", CMD = "-NOPERM User sel has no permissions to run the '%s' command";
    auto c = new Client(port);
    scope (exit) c.close;
    c("AUTH", "sel", "x");
    foreach (t; only(tuple(q("GET", "{k}read1"), "nil", ""), tuple(q("SET", "{k}write1", "v"), "OK", ""),
            tuple(q("GET", "{k}write1"), KEY, "{k}write1"), tuple(q("SET", "{k}read1", "v"), KEY, "{k}read1"),
            tuple(q("COPY", "{k}read1", "{k}write1"), KEY, "{k}write1"), tuple(q("MGET", "{k}read1", "{k}read2", "{k}write1"), KEY, "{k}write1"),
            tuple(q("STRLEN", "{k}own"), CMD.format("strlen"), ""), tuple(q("LLEN", "{k}own"), ":0", ""),
            tuple(q("LLEN", "{k}read1"), KEY, "{k}read1"),
            tuple(q("PUBLISH", "news", "m"), ":0", ""), tuple(q("PUBLISH", "else", "m"), "-NOPERM No permissions to access a channel", "else")))
    {
        immutable what = "selectors: " ~ t[0].join(" ");
        rep.want(what, c(t[0]).toString.replace(":", ""), t[1].replace(":", ""));
        c("MULTI");
        rep.want(what ~ ", in MULTI", c(t[0]).toString, t[1][0] == '-' ? t[1] : "QUEUED");
        rep.want(what ~ ", EXEC", c("EXEC").toString.startsWith("-EXECABORT"), t[1][0] == '-');
        immutable dry = admin(q("ACL", "DRYRUN", "sel") ~ t[0]).toString;
        rep.want(what ~ ", DRYRUN", dry, t[1][0] != '-' ? "OK" : t[1].canFind("run the") ? t[1]["-NOPERM ".length .. $]
                : format("User sel has no permissions to access the '%s' %s", t[2], t[1].endsWith("key") ? "key" : "channel"));
        if (scripts)
            rep.want(what ~ ", in a script", admin2(port, t[0]).startsWith("-NOPERM"), t[1][0] == '-');
    }
}

/// The same command from a script of the user "selx": as "sel", and may run scripts.
private string admin2(ushort port, string[] cmd)
{
    auto c = new Client(port);
    scope (exit) c.close;
    c("AUTH", "selx", "x");
    return c(q("EVAL", "return redis.call(unpack(ARGV))", "1", "{k}") ~ cmd).toString;
}

int run(Env e)
{
    int bad;
    foreach (mode; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        auto s = new Server(e.bin, e.dir.buildPath("aclrules-" ~ mode), e.port, spread(mode) ~ ["--appendonly", "yes"]);
        scope (exit) s.stop;
        s.start(true).up;
        auto c = new Client(e.port);

        string set(string[] rules...) { return c(q("ACL", "SETUSER", "u") ~ rules).toString; }
        string refused(string rule, string why) { return "-ERR Error in ACL SETUSER modifier '" ~ rule ~ "': " ~ why; }
        string has(Client by, string user, string what)
        {
            auto a = by("ACL", "GETUSER", user).a;
            foreach (i; 0 .. a.length / 2)
                if (a[2 * i].s == what)
                    return a[2 * i + 1].toString;
            return "nothing";
        }

        rep.want("words in any case", set("ON", "NOPASS", "ALLKEYS", "ALLCHANNELS", "+@ALL"), "OK");
        rep.want("words in any case, done", has(c, "u", "flags") ~ has(c, "u", "keys") ~ has(c, "u", "commands"), "[on, nopass]~*+@all");
        enum NONE = "Unknown command or category name in ACL";
        foreach (bad_; ["+", "-", "+@", "+foo", "-foo", "+@foo", "+config|foo", "-select|0", "+" ~ 'a'.repeat(80).to!string])
            rep.want("SETUSER " ~ bad_, set(bad_), refused(bad_, NONE));
        foreach (bad_; ["foo", "%", "%X~a", "+get|", "a b"])
            rep.want("SETUSER " ~ bad_, set(bad_), refused(bad_, "Syntax error"));
        rep.want("a line break in a rule", set("a\r\nb"), refused("a  b", "Syntax error"));
        rep.want("no such password", set("<none"), refused("<none", "The password you are trying to remove from the user does not exist"));
        rep.want("a pattern after all keys", set("~x").canFind("modifier '~x': Adding a pattern after the * pattern"), true);
        rep.want("a pattern after all channels", set("&x").canFind("modifier '&x': Adding a pattern after the * pattern"), true);
        rep.want("a channel out of all", set("&!x"), "OK");
        rep.want("no such database", set("db=99"), refused("db=99", "The provided database ID is out of range"));
        rep.want("what was refused did nothing", has(c, "u", "keys") ~ has(c, "u", "commands"), "~*+@all");

        rep.want("the same pattern again", set("resetkeys", "~a", "%R~b", "%W~b", "~a", "%W~c", "%W~c"), "OK");
        rep.want("the same pattern again, added up", has(c, "u", "keys"), "~a ~b %W~c");
        rep.want("some databases", set("db=3,5"), "OK");
        foreach (rule; [q("w", "%W~*"), q("r", "%R~*"), q("n", "~other")])
            c("ACL", "SETUSER", rule[0], "on", "nopass", "+@all", rule[1]);
        c("ACL", "SETUSER", "ch", "on", "nopass", "+@all", "~*", "&c*", "resetdbs");
        rep.want("a selector in pieces", c("ACL", "SETUSER", "u", "(~a", "+get)", "(", ")").toString, "OK");
        rep.want("two selectors", c("ACL", "LIST").a.map!(x => x.s).canFind!(x => x.endsWith("(~a resetchannels -@all +get) (resetchannels -@all)")), true);
        rep.want("no selectors", c("ACL", "SETUSER", "u", "clearselectors").toString ~ c("ACL", "LIST").a.map!(x => x.s).canFind!(x => x.canFind("(")).to!string,
                "OKfalse");
        foreach (bad_; ["(foo)", "(on)", "(>pw)", "((~a))", "(reset)"])
            rep.want("SETUSER " ~ bad_, set(bad_), refused(bad_, "Syntax error"));
        rep.want("a selector without an end", set("(~a", "+get"), "-ERR Unmatched parenthesis in acl selector starting at '(~a'.");
        enum SELECTORS = q("~{k}own", "+llen", "(%R~{k}read* +@all -llen -strlen)", "(%W~{k}write* +@write)", "(+publish &news)");
        c(q("ACL", "SETUSER", "sel", "on", "nopass", "+multi", "+exec") ~ SELECTORS);
        c(q("ACL", "SETUSER", "selx", "on", "nopass", "+eval") ~ SELECTORS);
        selectors(c, e.port, !mode.startsWith("t"), rep);
        whoMay(c, e.port, rep);
        rep.want("DRYRUN, a channel", c("ACL", "DRYRUN", "ch", "PUBLISH", "d", "m").toString, "User ch has no permissions to access the 'd' channel");
        rep.want("DRYRUN, another", c("ACL", "DRYRUN", "ch", "PUBLISH", "c1", "m").toString, "OK");
        rep.want("DRYRUN, too few arguments", c("ACL", "DRYRUN", "w", "SET", "k").toString, "-ERR wrong number of arguments for 'set' command");
        rep.want("DRYRUN, no such subcommand", c("ACL", "DRYRUN", "w", "CONFIG", "foo").toString, "-ERR Command 'CONFIG' not found");

        foreach (when; ["before", "after a kill"])
        {
            rep.want("databases, " ~ when, has(c, "u", "databases") ~ " " ~ has(c, "ch", "databases") ~ " " ~ has(c, "w", "databases"),
                    "db=3,5 resetdbs nothing");
            rep.want("ACL LIST, " ~ when, c("ACL", "LIST").a.map!(x => x.s).filter!(x => x.startsWith("user u ") || x.startsWith("user ch ")).array.sort
                    .join("; "), "user ch on nopass ~* resetchannels &c* resetdbs +@all; user u on nopass ~a ~b %W~c &* &!x db=3,5 +@all");
            if (when == "before")
            {
                c.close;
                s.stop(9);
                s.start.up;
                c = new Client(e.port);
            }
        }
        selectors(c, e.port, !mode.startsWith("t"), rep);
        whoMay(c, e.port, rep);
        allBut(c, e.port, !mode.startsWith("t"), rep); // (threads have no scripts)
        bad |= rep.end(mode);
    }
    return bad;
}
