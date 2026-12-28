/// CLIENT LIST and CLIENT KILL are about all the connections, on whatever shard they and the one that asks
/// are. [MODE,...]
module checks.client_shards;

import lib, raw;
import std.path : buildPath;
import std.range : chain;
import std.string : splitLines;

int run(Env e)
{
    return eachMode(e, ["1", "4"], 1, &one);
}

private void one(Env e, string mode, ushort port, Report rep)
{
    enum N = 24;
    auto s = new Server(e.bin, e.dir.buildPath("client-shards-" ~ mode), port);
    s.opts = spread(mode);
    s.start(true);
    s.up;
    scope (exit) s.stop;

    Client[] all;
    long[] ids;
    foreach (i; 0 .. N)
    {
        all ~= new Client(port);
        all[$ - 1]("CLIENT", "SETNAME", format("%s%d", i % 2 ? "odd" : "even", i));
        ids ~= all[$ - 1]("CLIENT", "ID").toString[1 .. $].to!long;
    }

    static string[] field(string list, string name)
    {
        if (list.startsWith("txt:")) // RESP3 says that it is text
            list = list[4 .. $];
        return list.splitLines.map!(l => l.split(" ").filter!(f => f.startsWith(name ~ "="))
                .front[name.length + 1 .. $]).array;
    }

    string[] listed(size_t by, string[] filter...)
    {
        return field(all[by](["CLIENT", "LIST"] ~ filter).toString, "id");
    }

    bool gone(size_t i)
    {
        try
            all[i]("PING");
        catch (Exception)
            return true;
        return false;
    }

    auto want = ids.dup.sort.map!(x => x.to!string).array;
    rep.want("each sees all, the oldest first", iota(N).all!(i => listed(i) == want), true);
    rep.want("with RESP3 too", { auto c = all[5]; c("HELLO", "3"); auto r = listed(5); c("HELLO", "2"); return r; }(), want);
    rep.want("by id", iota(N).all!(i => listed(i, "ID", ids[3].to!string, ids[8].to!string)
            == [ids[3], ids[8]].sort.map!(x => x.to!string).array), true);
    rep.want("by name", iota(N).all!(i => listed(i, "NAME", "odd7") == [ids[7].to!string]), true);
    rep.want("SKIPME leaves out who asks, only", iota(N).all!(i => listed(i, "SKIPME", "YES")
            == want.filter!(x => x != ids[i].to!string).array), true);
    rep.want("a wrong filter", all[0]("CLIENT", "LIST", "ID", "x").toString.startsWith("-ERR"), true);
    rep.want("in the order asked", all[0].many(q("SET", "a", "1"), q("CLIENT", "LIST", "NAME", "even0"), q("GET", "a"))
            .map!(r => r.toString.startsWith("id=") ? "list" : r.toString).array, ["OK", "list", "1"]);

    // by id, each by another
    foreach (i; 1 .. 9)
        rep.want(format("KILL ID, %d", i), all[0]("CLIENT", "KILL", "ID", ids[i].to!string), ":1");
    rep.want("they are gone", iota(1, 9).all!gone, true);
    rep.want("and no more there", all[0]("CLIENT", "KILL", "ID", ids[1].to!string), ":0");
    // by address, in the old form
    foreach (i; 9 .. 15)
    {
        auto a = field(all[0]("CLIENT", "LIST", "ID", ids[i].to!string).toString, "addr");
        rep.want("KILL address", a.length ? all[0]("CLIENT", "KILL", a[0]).toString : "not listed", "OK");
    }
    rep.want("they are gone too", iota(9, 15).all!gone, true);
    rep.want("no such address", all[0]("CLIENT", "KILL", "127.0.0.1:1").toString, "-ERR No such client");
    // what is left: 0 and 15 to 23. Itself among them: the answer comes first
    rep.want("KILL TYPE spares who asks", all[15]("CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes", "ID", ids[16].to!string,
            ids[15].to!string), ":1");
    rep.want("it goes on", all[15]("PING"), "PONG");
    rep.want("SKIPME no: all, and itself", all[15]("CLIENT", "KILL", "TYPE", "normal", "SKIPME", "no"), ":9");
    rep.want("none is left", chain([0], iota(15, N).array).all!gone, true);
    auto c = new Client(port);
    rep.want("but a new one", field(c("CLIENT", "LIST").toString, "id").length, 1);
}
