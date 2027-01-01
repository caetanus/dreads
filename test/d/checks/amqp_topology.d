/// Durable AMQP queues, exchanges and the bindings between them outlive the server. [MODE,...]
///
/// With their arguments, after a kill -9 (1 and 4 shards, with a rewrite of the log, twice in a
/// row) and on the next raft leader, before any client is served and on every shard; what was
/// deleted, unbound, exclusive or not durable is not there, and clients that declare at the same
/// time from different shards leave no more than what the server itself knows.
module checks.amqp_topology;

import lib, amqp;
import raw : spread;
import std.file : dirEntries, SpanMode;

private enum DB = 5;
private enum RACED = 5; // queues that many declare and delete at once
private enum LOOK = ["again", "alts", "both", "dead", "h", "in", "max", "one", "prio", "two", "unbound"]; // who may get a message
private enum EXCHANGES = ["top", "hdr", "inner", "dlx", "alt", "withalt"]; // that stay

private Decl with_(Table args, bool durable = true)
{
    Decl d = {durable: durable, args: args};
    return d;
}

private Table maxArgs() { return ["x-max-length": Val(2), "x-overflow": Val("reject-publish")]; }
private Table ttlArgs() { return ["x-message-ttl": Val(1), "x-dead-letter-exchange": Val("dlx"), "x-dead-letter-routing-key": Val("k")]; }

/// Which of the raced queues there are.
private string[] raced(ushort p)
{
    auto c = new Amqp(p);
    scope (exit) c.bye();
    return iota(RACED).map!(i => format("race%d", i)).filter!(q => c.has(q)).array;
}

/// Everything is made; gives the connection that has the exclusive queue.
private Amqp make(ushort p, Report rep)
{
    auto c = new Amqp(p);
    foreach (x; [["top", "topic"], ["hdr", "headers"], ["inner", "fanout"], ["dlx", "direct"], ["alt", "fanout"], ["gone.x", "fanout"]])
        c.exchange(x[0], x[1]);
    c.exchange("withalt", "direct", with_(["alternate-exchange": Val("alt")]));
    c.exchange("temp.x", "fanout", with_(null, false));
    foreach (q; ["one", "two", "h", "dead", "alts", "in", "gone", "unbound", "both", "late", "again"])
        c.queue(q);
    c.queue("max", with_(maxArgs));
    c.queue("ttl", with_(ttlArgs));
    c.queue("prio", with_(["x-max-priority": Val(3)]));
    c.queue("temp", with_(null, false));
    Decl own = {exclusive: true};
    c.queue("mine", own);
    foreach (b; [["one", "top", "a.*"], ["two", "top", "#.z"], ["one", "amq.topic", "w.#"], ["dead", "dlx", "k"], ["alts", "alt", ""], ["in", "inner", ""],
            ["temp", "top", "#"], ["one", "temp.x", ""], ["one", "gone.x", ""], ["gone", "top", "g"], ["unbound", "top", "u"], ["both", "top", "x"], ["both", "top", "y"]])
        c.bind(b[0], b[1], b[2]);
    c.bind("h", "hdr", "", ["x-match": Val("all"), "k": Val("v"), "n": Val(3)]);
    c.bind("h", "hdr", "", ["x-match": Val("any"), "o": Val("1")]);
    c.bindExchange("inner", "top", "e.*");
    c.bindExchange("gone.x", "top", "#");
    c.bindExchange("alt", "top", "never");
    c.unbindExchange("alt", "top", "never");
    c.unbind("unbound", "top", "u");
    c.unbind("both", "top", "y");
    c.deleteQueue("gone");
    c.deleteExchange("gone.x");
    c.deleteQueue("again");
    c.queue("again", with_(["x-max-length": Val(1)]));
    c.bind("again", "top", "again");
    // the same names from many connections, so from every shard, at once
    void delegate()[] fights;
    foreach (i; 0 .. 6)
        (int i) {
            fights ~= {
                auto d = new Amqp(p);
                foreach (k; 0 .. 30)
                    try
                    {
                        immutable q = format("race%d", k % RACED);
                        d.queue(q);
                        d.bind(q, "top", q);
                        d.deleteQueue(format("race%d", (k + i) % RACED));
                    }
                    catch (Closed) // (another one deleted it meanwhile)
                        d.reopen();
                d.bye();
            };
        }(i);
    together(rep, fights);
    return c;
}

/// Who gets it, asked on a connection (so a shard) of its own; `n` are to.
private string[] routed(ushort p, string exchange, string key, Table headers, size_t n)
{
    auto c = new Amqp(p);
    scope (exit) c.bye();
    c.confirms();
    Props pr = {headers: headers};
    immutable how = c.publish(exchange, key, "m", pr);
    if (how != "ok")
        return how == "returned" ? null : [how];
    string[] got;
    void look()
    {
        Msg m;
        foreach (q; LOOK)
            if (c.get(q, m, true))
                got ~= q;
    }

    eventually({ look(); return got.length >= n; }, 3.seconds); // (a dead letter takes a moment)
    look();
    return got.sort.array;
}

private void check(ushort p, string[] races, Report rep, string when)
{
    auto c = new Amqp(p); // (served from now on, and so all is known)
    string[] still = ["gone", "temp", "mine"].filter!(q => c.has(q)).array ~ ["gone.x", "temp.x"].filter!(x => c.has(x, false)).array;
    rep.want(when ~ ", gone", still, string[].init);
    rep.want(when ~ ", raced", raced(p), races);

    static struct Case
    {
        string exchange, key;
        string[] to;
        Table headers;
    }

    foreach (x; [Case("top", "a.b", ["one"]), Case("top", "a.z", ["one", "two"]), Case("top", "e.q", ["in"]), Case("top", "u"), Case("top", "g"),
            Case("top", "x", ["both"]), Case("top", "y"), Case("top", "never"), Case("top", "again", ["again"]), Case("amq.topic", "w.1", ["one"]),
            Case("withalt", "none", ["alts"]), Case("hdr", "", ["h"], ["k": Val("v"), "n": Val(3)]), Case("hdr", "", null, ["k": Val("v")]),
            Case("hdr", "", ["h"], ["o": Val("1")]), Case("", "ttl", ["dead"]), Case("", "late")])
        rep.want(format("%s, to %s %s %s", when, x.exchange, x.key, x.headers.keys), routed(p, x.exchange, x.key, x.headers, x.to.length), x.to);

    c.confirms();
    foreach (i; 0 .. 4)
    {
        c.publish("", "max", i.to!string);
        Props pr = {priority: i};
        c.publish("", "prio", i.to!string, pr);
    }
    Decl look = {passive: true};
    rep.want(when ~ ", max-length", c.queue("max", look), 2);
    rep.want(when ~ ", priorities", c.drain("prio").map!(m => m.body_).array, ["3", "2", "1", "0"]);
    c.purge("max");
    // and it is the same queue to who declares it again, not to who declares another
    c.queue("max", with_(maxArgs));
    try
    {
        c.queue("one", with_(null, false));
        rep.fail(when ~ ": declared again as not durable");
    }
    catch (Closed)
        c.reopen();
    c.bye();
}

private string[] options() { return ["--appendonly", "yes", "--test-skins-in-reach", "yes", "--amqp-db", DB.to!string]; }

private void alone(Env e, string shards, ushort port, Report rep)
{
    immutable p = cast(ushort)(port + 10);
    auto s = new Server(e.bin, format("%s/topo%s", e.dir, shards), port, options ~ spread(shards) ~ ["--amqp-port", p.to!string]);
    scope (exit) s.stop();
    s.start(true).up;
    auto keep = make(p, rep);
    auto races = raced(p);
    foreach (when; ["killed", "killed again", "killed after a rewrite", "stopped"])
    {
        if (when.endsWith("rewrite"))
        {
            ask(port, q("BGREWRITEAOF"));
            if (!eventually(() => ask(port, q("INFO", "persistence"))[0].s.canFind("aof_rewrite_in_progress:0")))
                rep.fail("the rewrite does not end");
        }
        s.stop(when == "stopped" ? 15 : 9);
        keep.cut();
        s.start().up;
        check(p, races, rep, when);
        if (!rep.ok)
            return;
    }

    // declaring again what is there writes nothing
    ulong size() { return s.dir.dirEntries(SpanMode.shallow).filter!(f => f.name.canFind(".aof")).map!(f => f.size).sum; }
    auto c = new Amqp(p);
    ulong was;
    if (!eventually(() { immutable old = was; was = size; return old == was; }, 5.seconds, 100.msecs) || !was)
        rep.fail(format("the log does not come to rest at %d bytes", was));
    foreach (_; 0 .. 50)
    {
        c.queue("ttl", with_(ttlArgs));
        c.exchange("top", "topic");
        c.bind("one", "top", "a.*");
    }
    sleep(100.msecs); // (nothing is to come)
    rep.want("the log after declaring again", size, was);

    foreach (q; LOOK ~ ["ttl", "late"] ~ races)
        c.deleteQueue(q);
    foreach (x; EXCHANGES)
        c.deleteExchange(x);
    c.bye();
    rep.want("what is left when all is deleted", ask(port, q("SELECT", DB), q("HGETALL", "amq.topology"))[1].toString, "[]");
}

private void raft(Env e, string shards, ushort port, Report rep)
{
    auto r = new Raft(e, "topor" ~ shards, port, shards, 3, options ~ ["--amqp-port", "+10"]);
    scope (exit) r.stopAll();
    ushort at(int i) { return cast(ushort)(r.nodes[i].port + 10); }

    immutable a = r.leader;
    auto keep = make(at(a), rep);
    auto races = raced(at(a));
    r.nodes[a].stop();
    keep.cut();
    immutable b = r.leader(a);
    check(at(b), races, rep, "leader killed");
    auto c = new Amqp(at(b));
    c.deleteQueue("two");
    c.queue("new");
    c.bye();
    // the first one comes back, and leads again: what it knew is old
    r.nodes[a].start().up;
    int lead = b;
    for (int i; lead != a && i < 12; i++)
    {
        r.level;
        r.nodes[lead].stop();
        immutable next = r.leader(lead);
        r.nodes[lead].start().up;
        lead = next;
    }
    if (lead != a)
        note(format("raft%s: the first leader never led again", shards));
    c = new Amqp(at(lead));
    if (c.has("two") || !c.has("new"))
        rep.fail("the next leader knows old things");
    c.bye();
}

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["1", "4", "raft1", "raft4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i);
        try
        {
            if (mode.startsWith("raft"))
                raft(e, mode[4 .. $], port, rep);
            else
                alone(e, mode, port, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
