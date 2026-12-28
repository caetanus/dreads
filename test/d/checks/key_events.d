/// Which keyspace events each command fires. data/key_events.txt has what Redis 8.10 fired for the same
/// commands in the same order ("command => event key, ..."; "1:" before an event is its database), but where
/// dreads does as Valkey: a deadline in the past is `expired`, not `del`. And what a client that is
/// subscribed can do. [MODE,...]
module checks.key_events;

import lib, raw;
import std.path : buildPath;
import std.string : splitLines;

int run(Env e)
{
    return eachMode(e, ["1", "4"], 1, &one);
}

private string[] words(string line)
{
    string[] r;
    bool inside, any;
    string w;
    for (size_t i; i < line.length; i++)
    {
        immutable c = line[i];
        if (c == '"')
            inside = !inside, any = true;
        else if (c == '\\' && inside)
            w ~= line[++i];
        else if (c == ' ' && !inside)
        {
            r ~= w;
            w = null;
            any = false;
        }
        else
            w ~= c;
    }
    return w.length || any ? r ~ w : r;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("key-events-" ~ mode), port);
    s.opts = spread(mode);
    s.start(true);
    s.up;
    scope (exit) s.stop;

    auto c = new Client(port), ear = new Client(port, 2.seconds);
    c("CONFIG", "SET", "notify-keyspace-events", "EA");
    ear("PSUBSCRIBE", "__keyevent@*");

    // the next `n` events, or what has come of them
    string[] heard(size_t n)
    {
        string[] r;
        try
            while (r.length < n)
            {
                auto m = ear.read.a; // pmessage, pattern, __keyevent@N__:event, key
                immutable at = m[2].s.findSplit("__:");
                immutable db = at[0]["__keyevent@".length .. $];
                r ~= (db == "0" ? "" : db ~ ":") ~ at[2] ~ " " ~ m[3].s;
            }
        catch (Exception x)
            r ~= x.msg;
        return r;
    }

    size_t asked, wrong;
    foreach (line; import("key_events.txt").splitLines)
    {
        immutable p = line.findSplit(" => ");
        auto want = p[2].length ? p[2].split(", ") : null;
        if (mode.startsWith("t") && p[0].startsWith("EVAL")) // (no scripts there)
            continue;
        c(words(p[0]));
        asked++;
        // (one that should not be there shows up in the next command's)
        auto got = heard(want.length).sort.array;
        rep.want(p[0], got, want.dup.sort.array);
        if (got != want.dup.sort.array && ++wrong == 5) // (each may have waited, and spoils the next)
            return;
    }
    sleep(100.msecs);
    c("PUBLISH", "__keyevent@0__:the", "end");
    rep.want("no other event", heard(1), ["the end"]);
    rep.want("commands", asked > 180, true);

    // a RESP2 client that is subscribed
    auto a = new Client(port), b = new Client(port);
    b("SET", "k", "v");
    auto t = a.many(["MULTI"], ["SUBSCRIBE", "x"], ["GET", "k"], ["SET", "k", "w"], ["EXEC"]);
    rep.want("the rest of a transaction that subscribes", t[$ - 1].toString, "[[subscribe, x, :1], v, OK]");
    rep.want("and it was done", b("GET", "k").toString, "w");

    auto d = new Client(port);
    foreach (ch; ["s1", "{s1}2"])
        d("SSUBSCRIBE", ch);
    d.post(["SUNSUBSCRIBE"]);
    rep.want("SUNSUBSCRIBE without names", [d.read, d.read].map!(r => r.a[1].s).array.sort.array, ["s1", "{s1}2"]);
    rep.want("leaves none", b("SPUBLISH", "s1", "m").toString, ":0");
    rep.want("and the client is free", d("GET", "k").toString, "w");
}
