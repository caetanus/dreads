/// What a command must look like before anything of it runs: the containers'
/// subcommands with their arity, and the server commands whose handlers do not check
/// their arguments. `FLUSHALL x` is an error, not a FLUSHALL.
module dreads.cmdform;

import dreads.aclcat : cmdIx, gCmdCats;
import dreads.mem : ByteBuffer;
import dreads.resp : RVal, repError;

package struct Sub
{
    string name;
    short arity; // as in cmdarity: >0 exact, <0 minimum, both names counted
}

package struct Container
{
    string name;
    Sub[] subs;
}

// From `COMMAND` of redis 8 and valkey 9 (where they differ, the looser one).
package immutable Container[] gContainers = [
    Container("acl", [Sub("cat", -2), Sub("deluser", -3), Sub("dryrun", -4), Sub("genpass", -2),
            Sub("getuser", 3), Sub("help", 2), Sub("list", 2), Sub("load", 2), Sub("log", -2),
            Sub("save", 2), Sub("setuser", -3), Sub("users", 2), Sub("whoami", 2)]),
    Container("client", [Sub("caching", 3), Sub("capa", -3), Sub("getname", 2), Sub("getredir", 2),
            Sub("help", 2), Sub("id", 2), Sub("import-source", 3), Sub("info", 2), Sub("kill", -3),
            Sub("list", -2), Sub("no-evict", 3), Sub("no-touch", 3), Sub("pause", -3),
            Sub("reply", 3), Sub("setinfo", 4), Sub("setname", 3), Sub("tracking", -3),
            Sub("trackinginfo", 2), Sub("unblock", -3), Sub("unpause", 2)]),
    Container("cluster", [Sub("addslots", -3), Sub("addslotsrange", -4), Sub("bumpepoch", 2),
            Sub("count-failure-reports", 3), Sub("countkeysinslot", 3), Sub("delslots", -3),
            Sub("delslotsrange", -4), Sub("failover", -2), Sub("flushslots", 2), Sub("forget", 3),
            Sub("getkeysinslot", 4), Sub("help", 2), Sub("info", 2), Sub("keyslot", 3),
            Sub("links", 2), Sub("meet", -4), Sub("myid", 2), Sub("myshardid", 2), Sub("nodes", 2),
            Sub("replicas", 3), Sub("replicate", -3), Sub("reset", -2), Sub("saveconfig", 2),
            Sub("set-config-epoch", 3), Sub("setslot", -4), Sub("shards", 2), Sub("slaves", 3),
            Sub("slot-stats", -4), Sub("slots", 2)]),
    Container("command", [Sub("count", 2), Sub("docs", -2), Sub("getkeys", -3),
            Sub("getkeysandflags", -3), Sub("help", 2), Sub("info", -2), Sub("list", -2)]),
    Container("commandlog", [Sub("get", 4), Sub("help", 2), Sub("len", 3), Sub("reset", 3)]),
    Container("config", [Sub("get", -3), Sub("help", 2), Sub("resetstat", 2), Sub("rewrite", 2),
            Sub("set", -4)]),
    Container("function", [Sub("delete", 3), Sub("dump", 2), Sub("flush", -2), Sub("help", 2),
            Sub("kill", 2), Sub("list", -2), Sub("load", -3), Sub("restore", -3), Sub("stats", 2)]),
    Container("hotkeys", [Sub("get", 2), Sub("help", 2), Sub("reset", 2), Sub("start", -2), Sub("stop", 2)]),
    Container("latency", [Sub("doctor", 2), Sub("graph", 3), Sub("help", 2), Sub("histogram", -2),
            Sub("history", 3), Sub("latest", 2), Sub("reset", -2)]),
    Container("memory", [Sub("doctor", 2), Sub("help", 2), Sub("malloc-stats", 2), Sub("purge", 2),
            Sub("stats", 2), Sub("usage", -3)]),
    Container("module", [Sub("help", 2), Sub("list", 2), Sub("load", -3), Sub("loadex", -3), Sub("unload", 3)]),
    Container("object", [Sub("encoding", 3), Sub("freq", 3), Sub("help", 2), Sub("idletime", 3),
            Sub("refcount", 3)]),
    Container("pubsub", [Sub("channels", -2), Sub("help", 2), Sub("numpat", 2), Sub("numsub", -2),
            Sub("shardchannels", -2), Sub("shardnumsub", -2)]),
    Container("script", [Sub("debug", -3), Sub("exists", -3), Sub("flush", -2), Sub("help", 2),
            Sub("kill", 2), Sub("load", 3), Sub("show", 3)]),
    Container("slowlog", [Sub("get", -2), Sub("help", 2), Sub("len", 2), Sub("reset", 2)]),
    Container("xgroup", [Sub("create", -5), Sub("createconsumer", 5), Sub("delconsumer", 5),
            Sub("destroy", 4), Sub("help", 2), Sub("setid", -5)]),
    Container("xinfo", [Sub("consumers", 4), Sub("groups", 3), Sub("help", 2), Sub("stream", -3)]),
];

private immutable string[] gPlain = ["asking", "bgrewriteaof", "bgsave", "bitfield_ro", "blmove", "blmpop", "blpop",
    "brpop", "brpoplpush", "bzmpop", "bzpopmax", "bzpopmin", "dbsize", "eval_ro", "evalsha_ro", "exec", "flushall",
    "flushdb", "georadius", "georadius_ro", "georadiusbymember", "georadiusbymember_ro", "geosearch", "geosearchstore",
    "lastsave", "monitor", "randomkey", "readonly", "readwrite", "reset", "role", "save", "sort_ro", "substr", "time",
    "unwatch", "wait", "waitaof", "xread", "xreadgroup", "xrevrange", "xtrim", "zdiff", "zdiffstore", "zinter",
    "zintercard", "zinterstore", "zunion", "zunionstore"];

private immutable bool[gCmdCats.length] gContains = () {
    bool[gCmdCats.length] t;
    foreach (i, ref c; gCmdCats)
        foreach (ref k; gContainers)
            t[i] |= k.name == c.name;
    return t;
}();

/// The commands `refusedForm` has something to say about.
public immutable bool[gCmdCats.length] gFormChecked = () {
    bool[gCmdCats.length] t;
    foreach (i, ref c; gCmdCats)
    {
        foreach (ref k; gContainers)
            t[i] |= k.name == c.name;
        foreach (p; gPlain)
            t[i] |= p == c.name;
    }
    return t;
}();

package bool isWord(scope const(char)[] s, scope string lower) @safe pure nothrow @nogc
{
    if (s.length != lower.length)
        return false;
    foreach (i, ch; s)
        if ((ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch) != lower[i])
            return false;
    return true;
}

private bool arityBad(int a, size_t argc) @safe pure nothrow @nogc
{
    return a > 0 ? argc != a : argc < -a;
}

private void upper(ref ByteBuffer o, scope const(char)[] s) nothrow @nogc
{
    foreach (ch; s)
        o.appendByte(ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch);
}

/// FLUSHALL/FLUSHDB take nothing or one of ASYNC and SYNC.
public bool flushArgsOk(scope const(RVal)[] args) @trusted pure nothrow @nogc
{
    return args.length == 0 || args.length == 1 && (isWord(args[0].str, "async")
            || isWord(args[0].str, "sync"));
}

/// Whether the command (gFormChecked) is malformed; the error is then written.
/// `cluster`: cluster mode is on, and CLUSTER/ASKING have their own handler. `queueing`:
/// for MULTI, which refuses an unknown subcommand or a wrong number of arguments; what
/// is wrong IN the arguments is EXEC's to answer, and the rest of the transaction runs.
public bool refusedForm(int op, scope const(char)[] lname, scope const(RVal)[] arr, bool cluster,
        bool queueing, ref ByteBuffer o) nothrow @nogc
{
    import dreads.cmdarity : gCmdArity;
    import dreads.commands : arityErr, parseLong;

    bool err(string msg)
    {
        repError(o, msg);
        return true;
    }

    immutable isCluster = op == cmdIx!"cluster" || op == cmdIx!"asking";
    if (isCluster && cluster)
        return false;
    if (op == cmdIx!"asking")
    {
        if (arr.length == 1)
            return !queueing && err("ERR This instance has cluster support disabled");
        arityErr(o, lname);
        return true;
    }
    if (gContains[op]) foreach (ref k; gContainers)
    {
        if (k.name != lname)
            continue;
        if (arr.length < 2)
        {
            if (op == cmdIx!"command")
                return false; // (alone it lists the commands)
            arityErr(o, lname);
            return true;
        }
        auto sub = arr[1].str;
        foreach (ref s; k.subs)
            if (isWord(sub, s.name))
            {
                if (arityBad(s.arity, arr.length))
                {
                    o.append("-ERR wrong number of arguments for '");
                    o.append(k.name);
                    o.append("|");
                    o.append(s.name);
                    o.append("' command\r\n");
                    return true;
                }
                if (queueing)
                    return false;
                if (isCluster)
                    return err("ERR This instance has cluster support disabled");
                if (arr.length > 2 && s.name == "flush" && (arr.length > 3 || !flushArgsOk(arr[2 .. $])))
                    return op == cmdIx!"script" ? err("ERR SCRIPT FLUSH only support SYNC|ASYNC option")
                        : err("ERR FUNCTION FLUSH only supports SYNC|ASYNC option");
                if (op == cmdIx!"module" && arr.length > 2)
                    return err("ERR MODULE command not allowed: the modules are built in, see MODULE LIST");
                long n;
                if (op == cmdIx!"slowlog" && arr.length > 2 && (!parseLong(arr[2].str, n) || n < -1))
                    return err("ERR count should be greater than or equal to -1");
                return false;
            }
        o.append("-ERR unknown subcommand '");
        foreach (ch; sub.length > 128 ? sub[0 .. 128] : sub) // (it must not break the line)
            o.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
        o.append("'. Try ");
        upper(o, k.name);
        o.append(" HELP.\r\n");
        return true;
    }
    if (arityBad(gCmdArity[op], arr.length))
    {
        arityErr(o, lname);
        return true;
    }
    if (queueing)
        return false;
    if (op == cmdIx!"flushall" || op == cmdIx!"flushdb")
        return !flushArgsOk(arr[1 .. $]) && err("ERR syntax error");
    if (op == cmdIx!"bgsave")
        return arr.length > 1 && (arr.length > 2 || !isWord(arr[1].str, "schedule")) && err("ERR syntax error");
    if (op == cmdIx!"waitaof")
    {
        long n;
        if (!parseLong(arr[1].str, n) || n < 0 || n > 1)
            return err("ERR value is out of range, value must between 0 and 1");
        if (!parseLong(arr[2].str, n) || n < 0)
            return err("ERR value is out of range, must be positive");
        if (!parseLong(arr[3].str, n))
            return err("ERR timeout is not an integer or out of range");
        if (n < 0)
            return err("ERR timeout is negative");
    }
    if (op == cmdIx!"wait")
    {
        long n;
        if (!parseLong(arr[1].str, n))
            return err("ERR value is not an integer or out of range");
        if (!parseLong(arr[2].str, n))
            return err("ERR timeout is not an integer or out of range");
        if (n < 0)
            return err("ERR timeout is negative");
    }
    return false;
}

unittest
{
    static bool refused(string[] words...)
    {
        import dreads.acl : aclCmdIndex;
        import dreads.resp : RType;

        RVal[] a;
        foreach (w; words)
        {
            RVal v;
            v.type = RType.BulkString;
            v.str = w;
            a ~= v;
        }
        ByteBuffer o;
        immutable op = aclCmdIndex(words[0]);
        assert(op >= 0 && gFormChecked[op], words[0]);
        immutable r = refusedForm(op, words[0], a, false, false, o);
        assert(r == (o.length > 0));
        return r;
    }

    assert(!refused("flushall") && !refused("flushdb", "ASYNC") && !refused("flushall", "sync"));
    assert(refused("flushall", "x") && refused("flushdb", "async", "sync"));
    assert(refused("object") && refused("object", "foo") && refused("object", "help", "x"));
    assert(!refused("object", "ENCODING", "k") && !refused("command") && refused("reset", "x"));
    assert(refused("cluster", "info") && refused("cluster", "foo") && refused("wait", "0", "-1"));
}
