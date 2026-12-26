/// A malformed command does nothing but answer an error, wherever it is run. [MODE,...]
/// (another MODE: the server already at the port)
module checks.forms;

import lib;
import modes;

private immutable ERASERS = ["FLUSHALL x", "FLUSHDB x", "FLUSHALL ASYNC SYNC", "FLUSHDB SYNC x"];
private immutable WRONG = [ // command: the error's text
    "OBJECT foo": "unknown subcommand 'foo'. Try OBJECT HELP.", "XINFO": "wrong number of arguments for 'xinfo' command",
    "LATENCY foo": "unknown subcommand 'foo'", "SLOWLOG foo": "unknown subcommand 'foo'", "COMMAND foo": "unknown subcommand 'foo'",
    "CONFIG GET": "'config|get' command", "XGROUP CREATE s": "'xgroup|create' command", "OBJECT HELP x": "'object|help' command",
    "SCRIPT FLUSH x": "SYNC|ASYNC", "SLOWLOG GET x": "count should be", "WAIT 0 -1": "timeout is negative",
    "BGREWRITEAOF x": "'bgrewriteaof' command", "DBSIZE x": "'dbsize' command", "SAVE x": "'save' command",
    "CLUSTER INFO": "cluster support disabled", "XGROUP DESTROY none g": "requires the key to exist",
    "CONFIG SET nosuch 1": "CONFIG SET - 'nosuch'"];
// what is wrong in the arguments is EXEC's to say
private immutable LATE = ["SCRIPT FLUSH", "SLOWLOG GET", "WAIT", "CLUSTER", "XGROUP DESTROY", "CONFIG SET"];
private immutable RIGHT = ["OBJECT HELP", "OBJECT ENCODING k0", "CONFIG GET maxmemory", "SLOWLOG GET", "SLOWLOG GET -1", "SLOWLOG LEN", "SLOWLOG RESET",
    "LATENCY RESET", "LATENCY LATEST", "COMMAND COUNT", "COMMAND DOCS", "SCRIPT FLUSH ASYNC", "PUBSUB NUMPAT", "PUBSUB CHANNELS",
    "CLIENT ID", "CLIENT LIST", "MEMORY USAGE k0", "XINFO HELP", "WAIT 0 0", "DBSIZE", "CONFIG RESETSTAT"];

private void check(Report rep, string mode, ushort port)
{
    auto c = new Client(port);
    auto ks = 50.iota.map!(i => format("k%d", i)).array;
    foreach (k; ks)
        c("SET", k, k);
    void kept(string what)
    {
        if (!c.many(ks.map!(k => q("GET", k)).array).map!(r => r.toString).equal(ks))
            rep.fail(what ~ ": keys were lost");
    }

    foreach (e; ERASERS)
    {
        auto a = e.split;
        if (!c(a).err)
            rep.fail(e ~ ": accepted");
        kept(e);
        auto r = c.many(q("MULTI"), a, q("EXEC"));
        if (r[1] != "QUEUED" || r[2].a.length != 1 || !r[2].a[0].err)
            rep.fail(format("%s in MULTI: %s", e, r));
        kept(e ~ " in MULTI");
        if (mode == "T4") // (no scripts there)
            continue;
        if (!c("EVAL", format("return redis.call(%-('%s'%|,%))", a), 0).err)
            rep.fail(e ~ " in a script: accepted");
        kept(e ~ " in a script");
    }
    foreach (w, text; WRONG)
    {
        auto r = c(w.split);
        if (!r.err || !r.s.canFind(text))
            rep.fail(format("%s: %s", w, r));
        auto m = c.many(q("MULTI"), w.split, q("EXEC"));
        immutable late = m[2].type == '*';
        if (late != LATE.canFind!(x => w.startsWith(x)) || !(late ? m[2].a[0] : m[1]).err)
            rep.fail(format("%s in MULTI: %s", w, m));
    }
    foreach (w; RIGHT)
    {
        auto r = c(w.split);
        if (r.err)
            rep.fail(format("%s: %s", w, r));
    }
    // the error comes in its place among answers on their way from other shards
    auto r = c.many(ks.map!(k => [q("GET", k), q("OBJECT", "foo"), q("GET", k)]).join);
    foreach (i, k; ks)
        if (r[3 * i] != k || !r[3 * i + 1].err || r[3 * i + 2] != k)
            rep.fail(format("order in a pipeline: %s", r[3 * i .. 3 * i + 3]));
    foreach (e; [q("FLUSHDB", "async"), q("FLUSHALL")])
    {
        c("SET", "k", 1), c(e);
        rep.want(format("keys after %-(%s %)", e), c("DBSIZE").toString, ":0");
    }
}

int run(Env e)
{
    return each(e, "forms", PLAIN, (rep, mode, port, srv) { check(rep, mode, port); });
}
