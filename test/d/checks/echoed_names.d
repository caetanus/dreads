/// What a client sends comes back in errors and lists: a very long name brings nothing of the server's memory
/// with it, and a line break in it does not end the reply there. Every command and subcommand, the name in
/// each place. [MODE,...]
module checks.echoed_names;

import lib, raw, state;
import std.path : buildPath;

private enum string[] SKIP = ["shutdown", "quit", "monitor", "subscribe", "psubscribe", "ssubscribe", "unsubscribe", "punsubscribe", "sunsubscribe", "sync", "psync", "reset",
    "debug", "multi", "exec", "hello", "auth", "failover", "replicaof", "slaveof", "wait", "waitaof", "select",
    "blpop", "brpop", "blmove", "brpoplpush", "blmpop", "bzpopmin", "bzpopmax", "bzmpop", "swapdb", "raft"];

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("echoed-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port, 20.seconds);

    string[][] names;
    foreach (r; c("COMMAND").a)
    {
        immutable n = r.a[0].s;
        if (SKIP.canFind(n) || n.startsWith("dreads."))
            continue;
        names ~= [n];
        if (r.a.length > 9)
            foreach (sub; r.a[9].a)
                names ~= sub.a[0].s.split("|").array;
    }
    if (names.length < 300)
        rep.fail(format("only %d commands", names.length));

    immutable string longName = 'A'.repeat(3000).array.idup, broken = "x\r\n:77\r\n+y";
    size_t asked;
    void ask(string[] cmd, string odd)
    {
        if (cmd[0] == "client" && cmd.length > 1 && ["reply", "pause", "kill"].canFind(cmd[1]) && cmd.length < 4)
            return;
        asked++;
        R[] r;
        try
            r = c.many([cmd, ["PING"]]);
        catch (Exception x)
        {
            rep.fail(format("%s: %s", cmd.map!(w => w.length > 40 ? w[0 .. 40] ~ "..." : w), x.msg));
            c = new Client(port, 20.seconds);
            return;
        }
        if (r[1].toString != "PONG")
        {
            rep.fail(format("%s: the reply after it is %.60s", cmd.map!(w => w.length > 40 ? w[0 .. 40] ~ "..." : w), r[1]));
            c = new Client(port, 20.seconds);
            return;
        }
        if (r[0].err)
            foreach (ch; cast(immutable(ubyte)[]) r[0].s)
                if (ch < 32 || ch > 126)
                    return rep.fail(format("%s: byte %d in the error", cmd.map!(w => w.length > 40 ? w[0 .. 40] ~ "..." : w), ch));
    }
    c("FT.CREATE", "numbers", "SCHEMA", "n", "NUMERIC", "t", "TEXT");
    c("JSON.SET", "doc", "$", `{"a":1}`);
    foreach (odd; [longName, broken])
    {
        foreach (w; ["FT.SEARCH", "FT.EXPLAIN", "FT.AGGREGATE", "FT.SPELLCHECK"])
            foreach (query; [odd, "@" ~ odd ~ ":[1 2]", "@n:[" ~ odd ~ " 2]", "(" ~ odd, "@t:" ~ odd ~ ")"])
                ask([w, "numbers", query], odd);
        foreach (w; ["FT.SEARCH", "FT.AGGREGATE"])
            foreach (more; [[odd], ["LIMIT", odd, "1"], ["SORTBY", odd], ["SORTBY", "1", odd], ["PARAMS", "2", odd, "1"], ["DIALECT", odd],
                    ["APPLY", odd, "AS", "x"], ["FILTER", odd], ["GROUPBY", "1", odd], ["GROUPBY", "1", "@n", "REDUCE", odd, "0"],
                    ["LANGUAGE", odd], ["SCORER", odd], ["LOAD", "1", odd], ["RETURN", "1", odd], ["TIMEOUT", odd]])
                ask([w, "numbers", "*"] ~ more, odd);
        foreach (more; [["SCHEMA", odd, "TEXT"], ["SCHEMA", "n", odd], ["ON", odd], [odd], ["SCHEMA", "n", "TEXT", odd], ["LANGUAGE", odd, "SCHEMA", "n", "TEXT"]])
            ask(["FT.CREATE", "other"] ~ more, odd);
        ask(["JSON.SET", "doc", "$", odd], odd);
        ask(["JSON.SET", "doc", odd, "1"], odd);
        ask(["JSON.GET", "doc", odd], odd);
        ask(["JSON.NUMINCRBY", "doc", "$.a", odd], odd);
        ask(["JSON.ARRAPPEND", "doc", odd, "1"], odd);
        ask(["FUNCTION", "LOAD", odd], odd);
        ask(["FUNCTION", "LOAD", "#!lua name=" ~ odd ~ "\n"], odd);
        ask(["CONFIG", "SET", "maxmemory-policy", odd], odd);
        ask(["ACL", "SETUSER", "u", odd], odd);
        ask(["ACL", "SETUSER", "u", "+" ~ odd], odd);
        ask(["ACL", "SETUSER", "u", "(" ~ odd ~ ")"], odd);
        ask([odd], odd);
        foreach (n; names)
            foreach (args; 1 .. 5)
                foreach (at; 0 .. args)
                {
                    auto a = "1".repeat(args).array;
                    a[at] = odd;
                    ask(n ~ a, odd);
                }
        foreach (n; names)
            if (n.length > 1)
                ask([n[0], odd], odd);
        foreach (f; ["TYPE", "ID", "USER", "NOT-USER", "ADDR", "FLAGS", "SKIPME", "MAXAGE", "NOSUCH"])
        {
            ask(["CLIENT", "LIST", f, odd], odd);
            ask(["CLIENT", "KILL", f, odd, "ID", "999999"], odd);
        }
        ask(["CLIENT", "SETINFO", odd, "x"], odd);
        ask(["EVAL", "return redis.error_reply(ARGV[1])", "0", odd], odd);
        ask(["EVAL", "return redis.call(ARGV[1])", "0", odd], odd);
        ask(["EVAL", "error(ARGV[1])", "0", odd], odd);
        ask(["EVAL", "return {ok = ARGV[1]}", "0", odd], odd);
    }

    // what a client says of itself, in the list
    auto d = new Client(port, 20.seconds);
    d("CLIENT", "SETNAME", longName);
    d("CLIENT", "SETINFO", "lib-name", longName);
    auto own = d("CLIENT", "INFO").s;
    if (!own.canFind("name=" ~ longName ~ " ") || !own.canFind("lib-name=" ~ longName ~ " ") || !own.canFind("tot-cmds="))
        rep.fail("CLIENT INFO with a long name is not whole");
    foreach (ch; cast(immutable(ubyte)[]) c("CLIENT", "LIST").s)
        if (ch != '\n' && (ch < 32 || ch > 126))
        {
            rep.fail(format("byte %d in CLIENT LIST", ch));
            break;
        }
    immutable plan = c("FT.EXPLAIN", "numbers", "@n:[1e300 1e308]").toString;
    if (plan.any!(ch => ch != '\n' && (ch < 32 || ch > 126)))
        rep.fail("FT.EXPLAIN of a large number shows something else");
    note(format("%d questions", asked));
}

int run(Env e)
{
    return eachMode(e, ["1", "4"], 10, &one);
}
