/// Everything between MULTI and EXEC waits for EXEC, commands about the connection and the users
/// too (SELECT, AUTH, ACL...), and runs in its place there. Replies as Redis 8 and Valkey 9 give
/// them. [MODE,...]
module checks.multi_queue;

import core.sys.posix.signal : SIGTERM;
import lib;
import modes;

private struct Case
{
    string[][] cmds; /// after MULTI
    string now, then; /// their replies, EXEC's
}

private enum ABORT = "-EXECABORT Transaction discarded because of previous errors.";

private string args(string cmd) { return format("-ERR wrong number of arguments for '%s' command", cmd); }

private string barred(string cmd) { return format("-ERR Command '%s' not allowed inside a transaction", cmd); }

private Case[] CASES()
{
    return [
        Case([q("SELECT", 99)], "QUEUED", "[-ERR DB index is out of range]"),
        Case([q("SELECT", "x")], "QUEUED", "[-ERR value is not an integer or out of range]"),
        Case([q("SELECT"), q("SET", "never", 1)], args("select") ~ ", QUEUED", ABORT),
        Case([q("UNWATCH")], "QUEUED", "[OK]"),
        Case([q("ACL", "WHOAMI"), q("AUTH", "u", "pw"), q("ACL", "WHOAMI"), q("AUTH", "u", "no"), q("ACL", "WHOAMI"), q("AUTH", "default", "x")],
            "QUEUED, QUEUED, QUEUED, QUEUED, QUEUED, QUEUED",
            "[default, OK, u, -WRONGPASS invalid username-password pair or user is disabled., u, OK]"),
        Case([q("ACL", "NOSUCH")], "-ERR unknown subcommand 'NOSUCH'. Try ACL HELP.", ABORT),
        Case([q("ACL")], args("acl"), ABORT),
        Case([q("READONLY"), q("READWRITE")], "QUEUED, QUEUED", "[OK, OK]"),
        Case([q("MULTI")], barred("multi"), ABORT),
        Case([q("WATCH", "a")], barred("watch"), ABORT),
        Case([q("WATCH")], args("watch"), ABORT),
        Case([q("DISCARD", "a")], args("discard"), ABORT),
        Case([q("SAVE")], barred("save"), ABORT),
        Case([q("SHUTDOWN", "NOSAVE")], barred("shutdown"), ABORT),
        Case([q("MONITOR"), q("SSUBSCRIBE", "c"), q("GET", "nokey")], "QUEUED, QUEUED, QUEUED",
            "[-ERR MONITOR isn't allowed for DENY BLOCKING client, -ERR SSUBSCRIBE isn't allowed for a DENY BLOCKING client, nil]"),
    ];
}

private void check(Report rep, ushort port, Server srv)
{
    void want(string what, R[] got, string exp) { rep.want(what, R('*', null, got).toString, "[" ~ exp ~ "]"); }

    string users(Client c) { return c("ACL", "USERS").a.map!(x => x.s).array.sort.join(" "); }

    auto keys = 12.iota.map!(i => format("k%d", i)).array; // on every shard
    string each(string reply, size_t n) { return reply.repeat(n).join(", "); }

    auto a = new Client(port), b = new Client(port);
    rep.want("user", a("ACL", "SETUSER", "u", "on", ">pw", "~*", "&*", "+@all").toString, "OK");
    foreach (x; CASES)
        want(x.cmds.to!string, new Client(port).many([q("MULTI")] ~ x.cmds ~ [q("EXEC"), q("PING")]), format("OK, %s, %s, PONG", x.now, x.then));
    // SELECT holds from its place on, for keys of every shard, and after EXEC
    immutable many = 2 * keys.length + 1;
    want("SELECT queued", a.many([q("MULTI")] ~ keys.map!(k => q("SET", k, 0)).array ~ [q("SELECT", 3)] ~ keys.map!(k => q("SET", k, 3)).array),
            "OK, " ~ each("QUEUED", many));
    want("nothing ran yet", b.many(keys.map!(k => q("GET", k)).array), each("nil", keys.length));
    want("SELECT exec", a("EXEC").a, each("OK", many));
    rep.want("SET after", a("SET", "after", 1).toString, "OK");
    // DISCARD takes it back
    a.many(q("MULTI"), q("SELECT", 5), q("ACL", "SETUSER", "gone", "on"), q("DISCARD"));
    rep.want("SELECT discarded", a("GET", keys[0]).toString, "3");
    // users: nobody sees the change before EXEC
    a.many(q("MULTI"), q("ACL", "SETUSER", "late", "on", "nopass", "+@all", "~*"), q("SET", "{x}late", 1));
    rep.want("users before", users(b), "default u");
    rep.want("users exec", a("EXEC").toString, "[OK, OK]");
    rep.want("users after", users(b), "default late u");
    // a right taken away in the transaction is gone for the commands after it
    auto c = new Client(port);
    foreach (k; keys) // wherever its shard is, the replies keep their places
    {
        b("ACL", "SETUSER", "late", "+set");
        auto got = c.many(q("AUTH", "late", "x"), q("MULTI"), q("SET", k, 0), q("ACL", "SETUSER", "late", "-set"), q("SET", k, 2),
                q("SELECT", 0), q("AUTH", "late", "x"), q("EXEC"))[$ - 1];
        rep.want("own rights, " ~ k, got.a.map!(x => x.toString.splitter(' ').front).join(", "), "OK, OK, -NOPERM, OK, OK");
    }
    // AUTH is for whoever has a password, in a transaction too
    b("ACL", "SETUSER", "poor", "on", "nopass", "+multi", "+exec");
    auto got = new Client(port).many(q("AUTH", "poor", "x"), q("MULTI"), q("AUTH", "u", "pw"), q("ACL", "WHOAMI"), q("EXEC"))[$ - 1];
    if (got.a.length == 0 || got.a[0] != "OK")
        rep.fail("AUTH without +auth: " ~ got.toString);
    b("ACL", "DELUSER", "poor");
    c = new Client(port);
    // UNWATCH in the transaction comes too late to save it
    c.many(q("AUTH", "u", "pw"), q("SET", "w", 1), q("WATCH", "w"));
    b("SET", "w", 2);
    rep.want("watched", c.atomic(q("UNWATCH"), q("SET", "w", 3)).toString, "nil");
    // QUIT does not wait
    want("QUIT", c.many(q("MULTI"), q("SET", "w", 9), q("QUIT")), "OK, QUEUED, OK");
    string end = "still connected";
    try
        c("EXEC");
    catch (Exception x)
        end = x.msg;
    if (end == "still connected" || end == "no answer in time")
        rep.fail("QUIT: " ~ end);
    want("EXEC with arguments", b.many(q("MULTI"), q("SET", "w", 9), q("EXEC", "a"), q("EXEC")),
            "OK, QUEUED, -EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command, -ERR EXEC without MULTI");
    rep.want("SHUTDOWN x", b("SHUTDOWN", "x").toString, "-ERR syntax error");
    rep.want("SHUTDOWN ABORT", b("SHUTDOWN", "ABORT").toString, "-ERR No shutdown in progress.");
    void state(string when)
    {
        foreach (db, w; [0 : each("0", keys.length) ~ ", nil, 2", 3 : each("3", keys.length) ~ ", 1, nil"])
            want(format("db %d %s", db, when), ask(port, [q("SELECT", db)] ~ (keys ~ ["after", "w"]).map!(k => q("GET", k)).array)[1 .. $], w);
        rep.want("users " ~ when, users(new Client(port)), "default late u");
    }

    state("now");
    if (srv is null)
        return;
    if (!srv.stop(SIGTERM))
        rep.fail("SIGTERM does not end the server");
    srv.start();
    writable(port);
    state("after a restart");
}

int run(Env e)
{
    return each(e, "mqueue", ALL, (rep, mode, port, srv) { check(rep, port, srv); }, "--appendonly", "yes");
}
