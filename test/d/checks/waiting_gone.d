/// Who waits for a list, a sorted set or a stream and is gone: the server knows soon, gives it nothing, and
/// the others keep their turn. And CLIENT UNBLOCK, whatever is waited for. [MODE,...]
module checks.waiting_gone;

import lib, raw, state;
import std.path : buildPath;

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("gone-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    auto a = new Client(port, 20.seconds);
    long waiting() { return a.info("clients", "blocked_clients").to!long; }
    string at; // (told if an answer does not come)
    scope (failure)
        rep.fail(format("at %s; %d wait; clients:\n%s", at, waiting, a("CLIENT", "LIST").s));

    foreach (i, cmd; [q("BLPOP", "KEY", 0), q("BLMOVE", "KEY", "DST", "LEFT", "LEFT", 0), q("BLMPOP", 0, 1, "KEY", "LEFT"),
            q("BLMOVEM", "KEY", "DST", "LEFT", "LEFT", 0, "EXACTLY", 1, "OBO"),
            q("BZPOPMIN", "KEY", 0), q("BZMPOP", 0, 1, "KEY", "MIN"), q("XREAD", "BLOCK", 0, "STREAMS", "KEY", "$"),
            q("XREADGROUP", "GROUP", "g", "WHO", "BLOCK", 0, "STREAMS", "KEY", ">")])
        foreach (k; 0 .. 5)
        {
            immutable key = format("w%d:%d", i, k);
            immutable group = cmd[0] == "XREADGROUP", take = cmd[0] != "XREAD";
            Client wait(string who)
            {
                auto c = new Client(port, 5.seconds);
                immutable was = waiting;
                c.post(cmd.map!(w => w == "KEY" ? key : w == "DST" ? "{" ~ key ~ "}d" : w == "WHO" ? who : w).array);
                if (!eventually(() => waiting == was + 1))
                    rep.fail(cmd[0] ~ " does not wait");
                return c;
            }

            if (group)
                a("XGROUP", "CREATE", key, "g", "$", "MKSTREAM");
            else if (cmd[0] == "XREAD")
                a("XADD", key, "1-1", "f", "old");
            // unblocked
            foreach (how; ["TIMEOUT", "ERROR"])
            {
                auto c = new Client(port, 5.seconds);
                immutable id = c("CLIENT", "ID").num, was = waiting;
                at = format("%s %d, unblock %s", cmd[0], k, how);
                c.post(cmd.map!(w => w == "KEY" ? key : w == "DST" ? "{" ~ key ~ "}d" : w).array);
                eventually(() => waiting == was + 1);
                rep.want(cmd[0] ~ ": CLIENT UNBLOCK", a("CLIENT", "UNBLOCK", id, how).toString, ":1");
                rep.want(cmd[0] ~ " unblocked, " ~ how, c.read.toString, how == "ERROR" ? "-UNBLOCKED client unblocked via CLIENT UNBLOCK" : "nil");
                rep.want("and served after it", c("PING").toString, "PONG");
                c.close;
            }
            // gone: the first of the line, one in the middle, the last
            at = format("%s %d, line", cmd[0], k);
            auto line = 6.iota.map!(n => wait(format("c%d", n))).array;
            foreach (n; [0, 2, 5])
                line[n].close;
            if (!eventually(() => waiting == 3, 5.seconds))
                rep.fail(format("%s: %d still wait, want 3", cmd[0], waiting));
            foreach (n; [1, 3, 4])
            {
                at = format("%s %d, given to %d", cmd[0], k, n);
                cmd[0].startsWith("BZ") ? a("ZADD", key, n, format("v%d", n)) : cmd[0][0] == 'X'
                    ? a("XADD", key, format("2-%d", n), "f", format("v%d", n)) : a("RPUSH", key, format("v%d", n));
                if (take || n == 1)
                    foreach (x; take ? [n] : [1, 3, 4])
                        rep.want(format("%s: what the one in place %d has", cmd[0], x), line[x].read.toString.canFind(format("v%d", n)), true);
            }
            if (group)
                rep.want("given to who is gone", a("XPENDING", key, "g").toString, "[:3, 2-1, 2-4, [[c1, 1], [c3, 1], [c4, 1]]]");
            foreach (n; [1, 3, 4])
                line[n].close;
        }
    rep.want("nobody waits", waiting, 0);
    if (!eventually(() => a.info("clients", "connected_clients") == "1", 5.seconds))
        rep.fail("connections that stay: " ~ a.info("clients", "connected_clients"));
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
