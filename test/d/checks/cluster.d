/// Cluster mode, two nodes: every command goes to the node of its keys, wherever they are among
/// the arguments, and to no other; and COMMAND says where they are.
module checks.cluster;

import lib;
import std.path : buildPath;

private enum Where { here = "here", moved = "moved", cross = "cross" }

private Where where(R r)
{
    immutable s = r.toString;
    return s.startsWith("-MOVED") ? Where.moved : s.startsWith("-CROSSSLOT") ? Where.cross : Where.here;
}

// K a key, L another of its slot, X one of the other node
private immutable CMDS = ["SET K 1", "GET K", "MGET K L", "MSET K 1 L 2", "DEL K L", "EVAL return(1) 1 K", "EVAL return(1) 2 K L", "EVAL_RO return(1) 1 K",
    "EVALSHA abc 1 K", "FCALL f 1 K", "LMPOP 2 K L LEFT", "ZUNION 2 K L", "ZUNIONSTORE K 1 L", "BITOP AND K L", "XREAD COUNT 1 STREAMS K 0",
    "XREADGROUP GROUP g c STREAMS K >", "XINFO STREAM K", "XGROUP CREATE K g 0", "OBJECT ENCODING K", "MEMORY USAGE K",
    "SORT K", "SORT K STORE L", "WATCH K", "SPUBLISH K m", "SMOVE K L m", "RENAME K L", "BLPOP K L 0.01"];
private immutable CROSSED = ["MGET K X", "MSET K 1 X 1", "EVAL return(1) 2 K X", "LMPOP 2 K X LEFT", "ZUNIONSTORE K 1 X", "SORT K STORE X", "RENAME K X", "WATCH K X"];
private immutable ANYWHERE = ["PING", "EVAL return(1) 0", "DBSIZE", "KEYS *", "SCAN 0", "OBJECT HELP", "MEMORY DOCTOR", "XINFO HELP", "COMMAND COUNT",
    "SCRIPT LOAD return(1)", "CLUSTER INFO"];
private immutable KEYS = ["get": "[:1, :1, :1]", "mset": "[:1, :-1, :2]", "blpop": "[:1, :-2, :1]", "rename": "[:1, :2, :1]", "bitop": "[:2, :-1, :1]",
    "xread": "[:0, :0, :0]", "spublish": "[:1, :1, :1]", "ping": "[:0, :0, :0]"];

private void routes(Client[2] cs, ushort port, Report rep)
{
    long slot(string k) { return cs[0]("CLUSTER", "KEYSLOT", k).num; }

    string[][2] of; // hash tags of each node
    foreach (i; 0 .. 40)
        of[slot(format("{t%d}", i)) > 8191] ~= format("{t%d}", i);
    foreach (side; 0 .. 2)
        foreach (n; 0 .. 6)
        {
            immutable tag = of[side][n], other = of[1 - side][n];
            immutable moved = format("-MOVED %d 127.0.0.1:%d", slot(tag), port + side);
            void all(const string[] cmds, Where home, Where away)
            {
                foreach (cmd; cmds)
                    foreach (right; [true, false])
                    {
                        auto c = cs[right ? side : 1 - side];
                        auto r = c(cmd.split.map!(w => w == "K" ? tag ~ "a" : w == "L" ? tag ~ "b" : w == "X" ? other ~ "x" : w).array);
                        immutable want = right ? home : away;
                        if (r.where != want || (want == Where.moved && r != moved))
                            rep.fail(format("%s on the %s node: not %s: %s", cmd, right ? "right" : "other", want == Where.moved ? moved : want, cut(r.toString)));
                        c("UNWATCH");
                    }
            }

            all(CMDS, Where.here, Where.moved);
            all(CROSSED, Where.cross, Where.cross);
            all(ANYWHERE, Where.here, Where.here);
            // a transaction with another node's key: nothing of it runs
            auto r = cs[side].many(q("MULTI"), q("SET", tag ~ "tx", 1), q("SET", other ~ "tx", 1), q("EXEC"), q("EXISTS", tag ~ "tx"));
            if (r[2].where != Where.moved || !r[3].toString.startsWith("-EXECABORT") || r[4] != ":0")
                rep.fail(format("transaction: %s", r));
        }
}

private void answers(Client[2] cs, Report rep)
{
    auto a = cs[0];
    auto r = a.many(q("PING"), q("CLUSTER", "INFO"), q("PING"));
    if (r[0] != "PONG" || !r[1].s.canFind("cluster_state:ok") || r[2] != "PONG")
        rep.fail(format("CLUSTER INFO in a pipeline: %s", r));
    auto ids = cs[].map!(c => c("CLUSTER", "MYID").s).array;
    auto shards = a("CLUSTER", "SHARDS").a;
    rep.want("CLUSTER SHARDS, slots", shards.map!(s => s.a[1].toString).array, ["[:0, :8191]", "[:8192, :16383]"]);
    rep.want("CLUSTER SHARDS, ids", shards.map!(s => s.a[3].a[0].a[1].s).array, ids);
    rep.want("CLUSTER SLOTS, ids", a("CLUSTER", "SLOTS").a.map!(s => s.a[2].a[2].s).array, ids);
    rep.want("CLUSTER NODES, ids", a("CLUSTER", "NODES").s.splitter('\n').filter!(l => l.length).map!(l => l.splitter(' ').front).array, ids);

    string where(R entry) { return R('*', null, entry.a[3 .. 6]).toString; }

    R[string] every;
    foreach (e; a("COMMAND").a)
        every[e.a[0].s] = e;
    foreach (k, v; KEYS)
        rep.want("COMMAND, " ~ k, where(every[k]), v);
    rep.want("COMMAND COUNT", a("COMMAND", "COUNT").num, every.length);
    rep.want("COMMAND LIST", a("COMMAND", "LIST").a.count!(x => !x.toString.canFind('|')), every.length); // (and the subcommands)
    auto i = a("COMMAND", "INFO", "GET", "nosuch", "object|encoding").a;
    rep.want("COMMAND INFO GET", i[0].toString, every["get"].toString);
    rep.want("COMMAND INFO nosuch", i[1].toString, "nil");
    rep.want("COMMAND INFO object|encoding", where(i[2]), "[:2, :2, :1]");
    foreach (cmd, want; ["MSET a 1 b 2": "[a, b]", "EVAL x 2 a b c": "[a, b]", "XREAD COUNT 1 STREAMS a b 0 0": "[a, b]", "LMPOP 1 a LEFT": "[a]"])
        rep.want("GETKEYS " ~ cmd, a(q("COMMAND", "GETKEYS") ~ cmd.split).toString, want);
}

int run(Env e)
{
    bool ok = true;
    foreach (i, shards; ["1", "4"])
    {
        immutable port = cast(ushort)(e.port + 4 * i);
        auto rep = new Report;
        Server[] nodes;
        scope (exit)
            foreach (n; nodes)
                n.stop();
        try
        {
            foreach (ushort p; port .. cast(ushort)(port + 2))
                nodes ~= new Server(e.bin, e.dir.buildPath(format("cluster-%d", p)), p, "--shards", shards, "--cluster-enabled", "yes", "--cluster-nodes",
                        format("0-8191@127.0.0.1:%d,8192-16383@127.0.0.1:%d", port, port + 1)).start(true);
            foreach (n; nodes)
                n.up;
            Client[2] cs = [new Client(port), new Client(cast(ushort)(port + 1))];
            routes(cs, port, rep);
            answers(cs, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(shards ~ " shard(s)") == 0;
    }
    return !ok;
}
