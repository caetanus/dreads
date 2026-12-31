/// The raft port gets what no server of ours sends: entries that are no commands, that do not follow each
/// other, or that would undo what is committed. The server goes on, and what is right after them is done.
/// With `raft-secret`, nothing of who does not have it is; without, the start says so. [SHARDS,...]
///
/// An entry stays in the log and goes to every node: one that ends a server ends it at each start.
module checks.raft_port;

import threads : hasThreads;
import lib, wire;
import raw : spread;
import std.file : readText;
import std.path : buildPath;

/// Little-endian.
private string le(ulong x, int bytes)
{
    string r;
    foreach (i; 0 .. bytes)
        r ~= cast(char)(x >> 8 * i);
    return r;
}

private string cmd(string[] a...)
{
    return format("*%d\r\n%-(%s%)", a.length, a.map!(s => format("$%d\r\n%s\r\n", s.length, s)));
}

private struct Entry
{
    ulong index;
    string bytes;
    ulong term = TERM;
}

private enum TERM = 5, START = 10;

private string framed(char kind, string fields)
{
    auto b = le(2, 4) ~ kind ~ fields; // from node 2
    return le(b.length, 4) ~ b;
}

private string entries(ulong prev, Entry[] es, ulong commit, ulong term = TERM)
{
    auto b = le(term, 8) ~ le(2, 4) ~ le(prev, 8) ~ le(TERM, 8) ~ le(commit, 8) ~ le(es.length, 4);
    foreach (e; es)
    {
        immutable p = le(1_800_000_000_000, 8) ~ le(0, 2) ~ e.bytes;
        b ~= le(e.term, 8) ~ le(e.index, 8) ~ le(p.length, 4) ~ p;
    }
    return framed(3, b);
}

private string snapshot(string data)
{
    return framed(5, le(TERM, 8) ~ le(2, 4) ~ le(START, 8) ~ le(TERM, 8) ~ le(0, 8) ~ le(data.length, 8) ~ "\x01" ~ le(0, 4) ~ le(data.length, 4) ~ data);
}

private immutable string[] NO_COMMANDS = ["*1\r\n:1\r\n", "*2\r\n:99\r\n$1\r\na\r\n", "*-1\r\n", "*0\r\n", "$-1\r\n", "+SET\r\n", ":7\r\n",
    "*1\r\n$-1\r\n", "*1\r\n*1\r\n$1\r\na\r\n", "*3\r\n$3\r\nSET\r\n$1\r\nx\r\n:5\r\n", "*2\r\n$3\r\nDEL\r\n*2\r\n:1\r\n:2\r\n", "", "\0\0", "*3\r\n$3\r\nSE"];

int run(Env e)
{
    bool ok = true;
    foreach (i, shards; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        foreach (j, secret; [false, true])
        {
            immutable port = cast(ushort)(e.port + 2 * i + j), at = cast(ushort)(port + 100);
            auto r = new Report;
            auto srv = new Server(e.bin, e.dir.buildPath(format("raft_port-%s-%s", shards, secret)), port, spread(shards) ~ ["--raft-node-id", "1", "--raft-port", at.to!string,
                    "--raft-peers", format("2@127.0.0.1:%d,3@127.0.0.1:%d", port + 110, port + 120)] ~ (secret ? ["--raft-secret", "known to three"] : null));
            scope (exit)
                srv.stop();
            try
            {
                srv.start(true);
                string get(string k)
                {
                    return ask(port, q("GET", k))[0].to!string;
                }

                Wire w; // (it is open a little after the clients' port)
                r.want("the port", eventually({ try { w = new Wire(at); return true; } catch (Exception) return false; }, 5.seconds), true);
                w.write(snapshot(cmd("SET", "was", "there")));
                if (secret)
                {
                    sleep(500.msecs);
                    r.want("of who has no secret", get("was"), "nil");
                    r.want("the start says nothing", readText(srv.dir.buildPath("log")).canFind("raft-secret"), false);
                }
                else
                {
                    r.want("a snapshot", eventually(() => get("was") == "there", 5.seconds), true);
                    r.want("the start says who may write", readText(srv.dir.buildPath("log")).canFind("raft-secret"), true);
                    ulong n = START;
                    void sure(string what)
                    {
                        n++;
                        w.write(entries(n - 1, [Entry(n, cmd("SET", "last", n.to!string))], n));
                        r.want(what, eventually(() => get("last") == n.to!string, 3.seconds), true);
                    }

                    sure("an entry");
                    foreach (c; NO_COMMANDS)
                    {
                        n++;
                        w.write(entries(n - 1, [Entry(n, c)], n));
                        sure(format("after %(%s%)", [c]));
                    }
                    foreach (c; NO_COMMANDS)
                    {
                        n++;
                        w.write(entries(n - 1, [Entry(n, cmd("MULTI", "", cmd("SET", "a", "1"), c, cmd("SET", "b", "2")))], n));
                        sure(format("after a transaction with %(%s%)", [c]));
                    }
                    w.write(entries(n, [Entry(n + 5, cmd("SET", "last", "far"))], n + 5));
                    w.write(entries(n, [Entry(ulong.max, cmd("SET", "last", "far"))], ulong.max));
                    sure("after entries that do not follow");
                    w.write(entries(0, [Entry(START + 1, cmd("SET", "last", "other"), TERM + 1)], START + 1, TERM + 1));
                    w = new Wire(at);
                    n++;
                    w.write(entries(n - 1, [Entry(n, cmd("SET", "last", "whole"), TERM + 1)], n, TERM + 1));
                    r.want("what is committed is not undone", eventually(() => get("last") == "whole", 3.seconds), true);
                    r.want("a snapshot's key is still there", get("was"), "there");
                }
            }
            catch (Exception x)
                r.fail(x.msg);
            if (!srv.running)
                r.fail("the server died");
            ok &= r.end(shards ~ (secret ? " secret" : "")) == 0;
            Client.closeAll();
        }
    return !ok;
}
