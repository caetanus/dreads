/// Users under concurrent change, whatever shard each client is on: a change is in force on
/// every shard once it is answered, two changes to one user both count, and what is in force is
/// what a restart brings back. [MODE,...]
module checks.acl_shards;

import lib;
import modes;
import std.exception : enforce;
import std.string : toLower;

/// The first word of a reply, or what it is.
private string word(R r) { return r.toString.splitter(' ').front; }

private string users(Client c) { return c("ACL", "LIST").a.map!(x => x.s).array.sort.join("\n"); }

/// A field of a reply that is a map.
private R field(R r, string name) { return r.a[r.a.countUntil!(x => x == name) + 1]; }

private Client login(ushort port, string user, out R said)
{
    auto c = new Client(port);
    said = c("AUTH", user, "x");
    return c;
}

private void check(Report rep, string mode, ushort port, Server srv)
{
    enum CLIENTS = 16;
    auto cs = CLIENTS.iota.map!(_ => new Client(port)).array;
    R r;
    // answered = in force everywhere
    foreach (i; 0 .. 24)
    {
        rep.want("setuser", cs[i % $]("ACL", "SETUSER", "u", "reset", "on", "nopass", "+@all", format("~k%d", i)).toString, "OK");
        auto got = cs.map!(x => x("ACL", "GETUSER", "u")).array;
        if (!got.all!(g => g == got[0] && g.field("keys") == format("~k%d", i)))
            rep.fail(format("not the same everywhere: %s", got.map!(g => g.field("keys"))));
    }
    // a connection keeps to its user's rules as they change
    auto lim = 8.iota.map!(_ => login(port, "u", r)).array;
    void all(string what, string want, scope R delegate(Client) f)
    {
        foreach (x; lim)
            rep.want(what, f(x).word, want);
    }

    cs[3]("ACL", "SETUSER", "u", "-get");
    all("rules change under way", "-NOPERM", x => x("GET", "k23"));
    cs[4]("ACL", "SETUSER", "u", "+get");
    all("and back", "nil", x => x("GET", "k23"));
    if (mode != "T4") // (no scripts there)
    {
        enum may = "return {redis.acl_check_cmd('GET',KEYS[1]) and 1 or 0, redis.acl_check_cmd('GET','other') and 1 or 0, redis.acl_check_cmd('DEL','other') and 1 or 0}";
        foreach (x; lim)
            rep.want("asked from a script", x("EVAL", may, 1, "k23").toString, "[:1, :0, :0]");
        all("a script obeys", "-NOPERM", x => x("EVAL", "return redis.call('GET','other')", 0));
        if (!cs[0]("EVAL", "return redis.call('ACL','SETUSER','s','on')", 0).err)
            rep.fail("ACL in a script");
    }
    // what each is doing, for who looks at the list from any shard
    foreach (i, t; [["N"], ["x", "MULTI"], ["P", "HELLO 3", "SUBSCRIBE c"], ["P", "SSUBSCRIBE c"], ["t", "HELLO 3", "CLIENT TRACKING ON"],
            ["eT", "CLIENT NO-EVICT ON", "CLIENT NO-TOUCH ON"], ["N", "CLIENT NO-EVICT ON", "MULTI", "RESET"],
            ["PxtBeT", "HELLO 3", "CLIENT TRACKING ON BCAST", "CLIENT NO-EVICT ON", "CLIENT NO-TOUCH ON", "SUBSCRIBE x", "MULTI"]])
    {
        auto x = new Client(port);
        immutable id = x("CLIENT", "ID").num;
        foreach (w; t[1 .. $])
            x(w.split(" "));
        rep.want(format("flags after %s", t[1 .. $]), cs[i]("CLIENT", "LIST", "ID", id).s.findSplit("flags=")[2].until(' ').to!string, t[0]);
        x.close;
    }
    // who waits and loses the right is told so, not served, whatever shard has the key
    foreach (i, cmd; [q("BLPOP", "KEY", 9), q("BRPOP", "KEY", 9), q("BZPOPMIN", "KEY", 9), q("BLMOVE", "KEY", "KEY", "LEFT", "LEFT", 9),
            q("BRPOPLPUSH", "KEY", "KEY", 9), q("BLMPOP", 9, 1, "KEY", "LEFT"), q("BZMPOP", 9, 1, "KEY", "MIN"),
            q("XREAD", "BLOCK", 9000, "STREAMS", "KEY", "0"), q("XREADGROUP", "GROUP", "g", "c", "BLOCK", 9000, "STREAMS", "KEY", ">")])
        foreach (k; 0 .. 6)
        {
            immutable key = format("wait%d:%d", i, k), name = cmd[0].toLower;
            if (name == "xreadgroup")
                cs[0]("XGROUP", "CREATE", key, "g", "$", "MKSTREAM");
            // (and with the right to the waiting form alone it does wait)
            cs[0]("ACL", "SETUSER", "w", "reset", "on", "nopass", "+" ~ name, "+client", "~wait*");
            auto x = login(port, "w", r);
            immutable id = x("CLIENT", "ID").num;
            x.post(cmd.map!(w => w == "KEY" ? key : w).array);
            enforce(eventually(() => cs[0]("CLIENT", "LIST", "ID", id).s.canFind("flags=b")), cmd[0] ~ " does not wait");
            if (k % 2)
                cs[1]("ACL", "SETUSER", "w", "resetkeys");
            else
                cs[1]("ACL", "SETUSER", "w", "-" ~ name);
            name.startsWith("bz") ? cs[2]("ZADD", key, 1, "secret") : name[0] == 'x' ? cs[2]("XADD", key, "*", "f", "secret") : cs[2]("RPUSH", key, "secret");
            rep.want(cmd[0] ~ " without the right any more", x.read.word, "-NOPERM");
            x.close;
        }
    // refused commands, whoever refused them, are in the one log as soon as they are answered:
    // a RESET leaves none of them, a LOG misses none
    size_t late;
    foreach (n; 0 .. 150)
    {
        foreach (i, x; lim)
            x("GET", format("early%d", i));
        cs[n % $]("ACL", "LOG", "RESET");
        late += cs[(n + 1) % $]("ACL", "LOG", 50).a.length;
    }
    rep.want("log after a reset", late, 0);
    foreach (n; 0 .. 150)
    {
        cs[n % $]("ACL", "LOG", "RESET");
        foreach (i, x; lim)
            x.post(q("GET", format("log%d", i)));
        foreach (x; lim)
            x.read;
        auto log = cs[(n + 1) % $]("ACL", "LOG", 50).a;
        rep.want("log: entries", log.length, 8);
        rep.want("log: their ids", log.map!(x => x.field("entry-id").s).array.sort.uniq.walkLength, 8);
    }
    // a bad rule changes nothing
    auto was = users(cs[0]);
    void same(string what, Client[] all)
    {
        auto other = all.map!(x => users(x)).filter!(u => u != was).array;
        if (other.length)
            rep.fail(format("%s: %d of %d clients see other users than %s, e.g. %s", what, other.length, all.length, cut(was), cut(other[0])));
    }

    rep.want("bad rule", cs[1]("ACL", "SETUSER", "u", "off", "nonsense").word, "-ERR");
    rep.want("bad rule, new user", cs[1]("ACL", "SETUSER", "nobody", "nonsense").word, "-ERR");
    same("after a bad rule", cs);
    // deleted: its connections close, on every shard; who deletes itself gets the reply
    rep.want("deluser", cs[5]("ACL", "DELUSER", "u", "u", "nobody").toString, ":1");
    foreach (x; lim)
    {
        string end = "still served";
        try
            x("PING");
        catch (Exception ex)
            end = ex.msg;
        if (end == "still served" || end == "no answer in time")
            rep.fail("a connection of the deleted user: " ~ end);
    }
    foreach (_; 0 .. 8)
    {
        login(port, "u", r);
        rep.want("gone", r.word, "-WRONGPASS");
    }
    foreach (_; 0 .. 7)
    {
        cs[0]("ACL", "SETUSER", "me", "on", "nopass", "+@all");
        rep.want("deletes itself", login(port, "me", r)("ACL", "DELUSER", "me").toString, ":1");
    }
    // a definition bigger than a message slot
    auto big = 400.iota.map!(i => format("~%s%d*", 'p'.repeat(200), i)).array;
    rep.want("big", cs[2](q("ACL", "SETUSER", "big", "on") ~ big).toString, "OK");
    foreach (x; cs)
        rep.want("big, everywhere", x("ACL", "GETUSER", "big").field("keys").s, big.join(" "));
    // at once: each client adds its own rules to shared users, while others come and go
    enum ADDERS = 12, RULES = 20;
    immutable end = clock + 2;
    void add(int i)
    {
        auto c = new Client(port);
        foreach (n; 0 .. RULES)
            rep.want("at once", c("ACL", "SETUSER", format("s%d", n % 3), "on", "nopass", "+@all", format("~c%d:%d", i, n)).toString, "OK");
        for (int n = 1; clock < end; n++)
        {
            c(q("ACL", "SETUSER", format("t%d", n % 5), "reset", "on", "nopass", "+@all") ~ iota(n % 9).map!(j => format("~k%d:%d*", i, j)).array);
            if (n % 5 == 4)
                c("ACL", "DELUSER", format("t%d", n % 4));
            c("ACL", "LIST"), c("AUTH", "s0", "x"), c("GET", format("c%d:0", i)), c("GET", format("no%d", n));
        }
    }

    void delegate()[] jobs;
    foreach (i; 0 .. ADDERS)
        (int i) { jobs ~= { add(i); }; }(i);
    together(rep, jobs);
    foreach (s; 0 .. 3)
    {
        auto keys = cs[s]("ACL", "GETUSER", format("s%d", s)).field("keys").s.split;
        foreach (i; 0 .. ADDERS)
            foreach (n; iota(s, RULES, 3))
                if (!keys.canFind(format("~c%d:%d", i, n)))
                    rep.fail(format("rule %d of client %d for s%d was lost", n, i, s));
    }
    was = users(cs[0]);
    same("on every shard in the end", cs);
    if (srv is null)
        return;
    srv.stop();
    srv.start();
    writable(port);
    same("after kill -9", 8.iota.map!(_ => new Client(port)).array);
}

int run(Env e)
{
    return each(e, "acls", ALL, (rep, mode, port, srv) { check(rep, mode, port, srv); }, "--appendonly", "yes");
}
