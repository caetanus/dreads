/// Users, whatever shard the client was on, come back from the log as they were. [FROM-TO,...]
///
/// Each change goes through a connection of its own, which the kernel hands to any shard: users
/// created, changed, deleted, recreated, amid a rewrite of the log. A deleted one must not return,
/// also when the number of shards is another after the restart.
module checks.aof_acl_sharded;

import lib, state;

private string[] users(ushort port)
{
    return ask(port, q("ACL", "LIST"))[0].a.map!(u => u.s).array.sort.array;
}

private void pair(Env e, string from, string to, Report rep)
{
    auto s = new Server(e.bin, e.dir ~ "/aclsh", e.port, "--appendonly", "yes", "--shards", from);
    scope (exit) s.stop();
    gone(e.port);
    s.start(true).up;
    void does(string[] cmd...)
    {
        auto r = ask(e.port, cmd)[0];
        if (r.err)
            rep.fail(format("%-(%s %): %s", cmd, r));
    }

    foreach (n; 0 .. 24)
    {
        immutable u = format("u%d", n);
        does("ACL", "SETUSER", u, "on", ">p", "~a*", "+get");
        if (n % 4 > 0)
            does("ACL", "SETUSER", u, format("~b%d*", n), "-get", "+set");
        if (n % 4 > 1)
            does("ACL", "DELUSER", u);
        if (n % 4 > 2)
            does("ACL", "SETUSER", u, "off", "~c*", "+del");
        if (n == 12)
        {
            does("BGREWRITEAOF");
            rep.want("the rewrite", (new Client(e.port)).rewritten, "ok");
        }
    }
    auto want = users(e.port);
    rep.want("users", want.length, 19); // (6 of 24 are deleted, and there is "default")
    s.opts[$ - 1] = to;
    foreach (step; ["first", "second"])
    {
        s.again;
        auto got = users(e.port);
        if (got != want)
        {
            rep.fail(format("%s restart: changed or back from the dead %s, missing %s", step,
                    got.filter!(u => !want.canFind(u)).array, want.filter!(u => !got.canFind(u)).array));
            return;
        }
    }
}

int run(Env e)
{
    bool ok = true;
    foreach (p; (e.args.length ? e.args[0] : "4-4,4-2,2-4,4-1,1-4").split(","))
    {
        auto rep = new Report;
        auto x = p.split("-");
        try
            pair(e, x[0], x[1], rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(format("%s -> %s shards", x[0], x[1])) == 0;
    }
    return !ok;
}
