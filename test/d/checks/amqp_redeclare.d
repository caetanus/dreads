/// A queue declared again: who asks for another thing than there is, is refused as RabbitMQ does. [SHARDS,...|=PORT]
///
/// Every pair of the declarations in `WAYS`. With `=PORT` a server that runs already is asked (a RabbitMQ), and
/// the answers are printed; else they are compared with `amqp_redeclare.txt`, which has those of RabbitMQ 3.13 (4.3 says the same, but for
/// what it does not take: a queue that is neither durable nor exclusive).
module checks.amqp_redeclare;

import lib, amqp;
import raw : spread;
import std.stdio : writeln;
import std.string : splitLines;

private struct Way
{
    string name;
    Table args;
    bool durable = true, autoDelete;
}

private Way[] ways()
{
    Way w(string arg, Val v) { return Way(arg ~ "=" ~ (v.isInt ? v.n.to!string : v.isBool ? (v.n ? "true" : "false") : v.s), [arg: v]); }
    return [
        Way("none"), Way("transient", null, false), Way("auto-delete", null, true, true),
        w("x-message-ttl", Val(60_000)), w("x-message-ttl", Val(70_000)),
        w("x-expires", Val(60_000)), w("x-expires", Val(70_000)),
        w("x-max-length", Val(10)), w("x-max-length", Val(20)),
        w("x-max-length-bytes", Val(1000)), w("x-max-length-bytes", Val(2000)),
        w("x-max-priority", Val(3)), w("x-max-priority", Val(5)),
        w("x-overflow", Val("drop-head")), w("x-overflow", Val("reject-publish")),
        w("x-dead-letter-exchange", Val("")), w("x-dead-letter-exchange", Val("other")),
        Way("x-dead-letter-exchange+key", ["x-dead-letter-exchange": Val(""), "x-dead-letter-routing-key": Val("k")]),
        w("x-single-active-consumer", Val(true)), w("x-single-active-consumer", Val(false)),
        w("x-delivery-limit", Val(3)), w("x-queue-type", Val("classic")), w("x-queue-type", Val("quorum")),
        w("x-unknown", Val("a")),
        Way("x-message-ttl=60000 (long)", ["x-message-ttl": Val.wide(60_000)]),
        w("x-queue-mode", Val("lazy")), w("x-queue-version", Val(2)), w("x-queue-leader-locator", Val("client-local")),
        w("x-max-age", Val("1h")), w("x-dead-letter-strategy", Val("at-most-once")),
        Way("two of them", ["x-max-length": Val(10), "x-message-ttl": Val(60_000)]),
    ];
}

/// One line for each way to declare it first: the codes of all ways to declare it again.
private string[] table(ushort port, void delegate(string) texts = null, bool there = false)
{
    auto c = new Amqp(port);
    scope (exit) c.cut();
    int declare(string queue, Way w)
    {
        Decl d = {durable: w.durable, autoDelete: w.autoDelete, args: w.args};
        try
            c.queue(queue, d);
        catch (Closed x)
        {
            if (texts !is null)
                texts(format("%s: %s", w.name, x.msg));
            c.reopen();
            return x.code;
        }
        catch (Exception x) // (the connection with it)
        {
            if (texts !is null)
                texts(format("%s: %s", w.name, x.msg));
            c.cut();
            c = new Amqp(port);
            return 541;
        }
        return 0;
    }

    string[] r;
    foreach (i, first; ways)
    {
        immutable queue = format("redeclared%d", i);
        string line = first.name ~ ":";
        if (immutable no = there ? 0 : declare(queue, first))
            line ~= format(" refused %d", no);
        else
            foreach (again; ways)
                line ~= " " ~ declare(queue, again).to!string;
        r ~= line;
    }
    return r;
}

/// What one connection has declared or deleted another knows, on whatever thread it is; one that is
/// passive asks for nothing, and changes nothing.
private void others(ushort port, Report rep)
{
    auto cs = 6.iota.map!(_ => new Amqp(port)).array;
    scope (exit)
        foreach (c; cs)
            c.cut();
    int code(Amqp c, Decl d)
    {
        try
            c.queue("passed on", d);
        catch (Closed x)
        {
            c.reopen();
            return x.code;
        }
        return 0;
    }

    foreach (i; 0 .. 200)
    {
        Decl d = {args: ["x-max-length": Val(100 + i)]}, none, passive = {passive: true, args: ["x-max-length": Val(7)]};
        if (immutable no = code(cs[i % $], d))
            return rep.fail(format("round %d: declared after another had deleted it: %d", i, no));
        rep.want("passive, with other arguments", code(cs[(i + 1) % $], passive), 0);
        rep.want("as it is, by another", code(cs[(i + 2) % $], d), 0);
        rep.want("without what it has, by another", code(cs[(i + 3) % $], none), 406);
        cs[(i + 4) % $].remove("passed on");
    }
}

int run(Env e)
{
    if (e.args.length && e.args[0].startsWith("="))
    {
        table(e.args[0][1 .. $].to!ushort, (s) => writeln("# ", s)).each!writeln;
        return 0;
    }
    static immutable WANT = import("amqp_redeclare.txt").splitLines;
    bool ok = true;
    foreach (i, shards; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/amqp_redeclare%s", e.dir, shards), port, spread(shards) ~ ["--amqp-port", at.to!string, "--appendonly", "yes"]);
        scope (exit) s.stop();
        s.start(true).up;
        foreach (n, line; table(at))
            if (!WANT[n].canFind("refused")) // (arguments of another type of queue: here they are taken)
                rep.want("declared again", line, WANT[n]);
        others(at, rep);
        // the log knows with what each was declared
        s.stop();
        s.start(false).up;
        foreach (n, line; table(at, null, true))
            if (!WANT[n].canFind("refused") && ways[n].durable && !ways[n].name.startsWith("x-expires"))
                rep.want("declared again after a restart", line, WANT[n]);
        ok &= rep.end(shards) == 0;
        Client.closeAll();
    }
    return !ok;
}
