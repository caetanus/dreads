/// Commands typed as a line, with quotes: what they mean, by whichever shard, in a transaction, and after a
/// restart, that has them from the log. [MODE,...]
module checks.inline_quotes;

import lib, raw;
import std.path : buildPath;

int run(Env e)
{
    return eachMode(e, ["1", "4"], 1, &one);
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("inline-quotes-" ~ mode), port);
    s.opts = spread(mode) ~ ["--appendonly", "yes"];
    s.start(true);
    s.up;
    scope (exit) s.stop;

    auto c = new Client(port);
    string say(string line)
    {
        c.send(line ~ "\r\n");
        return c.read().toString;
    }

    enum N = 40; // (keys of every shard)
    rep.want("SET", iota(N).map!(i => say(format(`SET "k %d" "a \"b\" \x00\r\n%d"`, i, i))).uniq.array, ["OK"]);
    rep.want("an empty one, and in ''", [say(`SET empty ""`), say(`SET 'it\'s' '\n'`), say(`GET empty`), say(`GET "it's"`)], ["OK", "OK", "", `\n`]);
    say("MULTI");
    rep.want("in MULTI", [say(`SET "in it" "x y"`), say(`APPEND "in it" " z"`)], ["QUEUED", "QUEUED"]);
    say("EXEC");
    c.send("SET a 1\r\nSET 'b c' \"2 3\"\r\n*2\r\n$3\r\nGET\r\n$1\r\na\r\nGET 'b c'\r\n");
    rep.want("some at a time", iota(4).map!(_ => c.read().toString).array, ["OK", "OK", "1", "2 3"]);

    void all(string when)
    {
        auto r = new Client(port);
        rep.want(when, iota(N).all!(i => r("GET", format("k %d", i)) == format("a \"b\" \0\r\n%d", i)), true);
        rep.want(when ~ ", the others", [r("GET", "in it").toString, r("GET", "b c").toString, r("DBSIZE").toString], ["x y z", "2 3", format(":%d", N + 5)]);
    }

    all("as it is");
    foreach (line; [`SET k "a`, `SET k 'a`, `SET k "a"b`])
    {
        auto w = new Client(port);
        w.send("PING\r\n" ~ line ~ "\r\n");
        rep.want(line, [w.read().toString, w.read().toString], ["PONG", "-ERR Protocol error: unbalanced quotes in request"]);
        bool closed;
        try
            w("PING");
        catch (Exception)
            closed = true;
        rep.want(line ~ ": and that is the end", closed, true);
    }
    s.stop;
    s.start;
    s.up;
    all("after a restart");
}
