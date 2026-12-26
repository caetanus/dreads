/// A glob pattern matches what it does in the reference Redis 8, wherever one is taken: KEYS, SCAN and HSCAN MATCH,
/// PSUBSCRIBE, PUBSUB CHANNELS, the key patterns of ACL users. [SHARDS,... [SEED]]
///
/// Random patterns of `* ? [ ] ^ - \` and a few letters and other bytes, against random names of the same.
module checks.glob_diff;

import refdiff;

private enum KEYS_PATTERNS = 6000;

private string[] fixed = [
    "a[bc", "a[", "[", "[]", "[]a]", "[^]a]", "[a-]", "[-a]", "[z-a]", "[a-c]", "[^a-c]", `\`, `a\`, `\*`, `\?`, `\[`,
    `[\]]`, `[a\-c]`, `[\`, "[^", "[^]", "*[", `*\`, "[a-", `[a-\]`, "[]-a]", "*[]*", "?[^-]", "[[]", "[]]", "[^^]", "[a^]"
];

/// The replies' strings as a set.
private string set(R[] a) { return a.map!(x => visible(x.s)).array.sort.uniq.join(" "); }

/// All that a scan gives, whatever its order and repetitions.
private string scan(Wire c, string[] cmd, string pattern, int step)
{
    R[] all;
    string cursor = "0";
    do
    {
        auto r = c(cmd, cursor, "MATCH", pattern, "COUNT", 50);
        if (r.err)
            return r.toString;
        cursor = r.a[0].s;
        foreach (i, x; r.a[1].a)
            if (i % step == 0)
                all ~= x;
    }
    while (cursor != "0");
    return set(all);
}

/// What a subscriber to the pattern gets of one message on each channel, and which channels PUBSUB lists.
private string[2] published(ushort port, string pattern, string[] channels)
{
    enum END = "the end"; // published last
    auto by = new Wire(port), other = new Wire(port), c = new Wire(port);
    scope (exit)
        foreach (x; [by, other, c])
            x.close();
    by.many(q("PSUBSCRIBE", pattern), q("SUBSCRIBE", END));
    other.post(q("SUBSCRIBE", channels));
    foreach (_; channels)
        other.read();
    auto listed = set(c("PUBSUB", "CHANNELS", pattern).a);
    c.many(channels.map!(ch => q("PUBLISH", ch, "x")).array ~ q("PUBLISH", END, "x"));
    R[] got;
    for (;;)
    {
        auto m = by.read();
        if (m.a[0].s == "message")
            break;
        if (m.a[2].s != END)
            got ~= m.a[2];
    }
    return [set(got), listed];
}

int run(Env e)
{
    return compared(e, "glob_diff", [1, 4], (rep, redis, dreads, shards, seed) {
        auto rnd = Random(seed);
        string word(string of, int lo, int hi) { return iota(rnd.among(lo, hi)).map!(_ => of[rnd.among(0, cast(int) $ - 1)]).to!(char[]).idup; }

        string[] keys = ["", "a", "b", "-", "]", "[", "^", `\`, "a-c", "a]", "[a]", `\a`, "abc", "aXc", `a\b`];
        foreach (_; 0 .. 400)
            keys ~= word(`abc[]^-\*?`, 0, 5);
        foreach (_; 0 .. 200)
            keys ~= word("abcZz09\xff[]-*", 1, 9);
        keys = keys.sort.uniq.array;
        keys = rnd.sample(keys, keys.length);
        string[] patterns = fixed.dup;
        foreach (i; 0 .. KEYS_PATTERNS)
            patterns ~= i % 3 ? word(`abc*?[]^-\*?[]^-\`, 1, 7) : word("abc*?[]^-\\Zz09\xff", 4, 14);

        auto p = new Pair(rep, redis.port, dreads.port);
        p.setup(q("FLUSHDB"));
        p.setup(keys.map!(k => q("SET", k, 1)).array);
        foreach (some; patterns.chunks(64))
        {
            auto r = p.many(some.map!(x => q("KEYS", x)).array);
            foreach (i, x; some)
                p.same("KEYS " ~ visible(x), set(r[0][i].a), set(r[1][i].a));
        }

        // the other users of a pattern: a part of them
        auto named = keys.filter!(k => k.length > 0).array;
        p.setup(q("HSET", "gh", named[0 .. 150].map!(k => [k, "1"]).join));
        auto part = patterns[0 .. 40] ~ rnd.sample(patterns[40 .. $], 160);
        foreach (x; part)
        {
            p.same("SCAN " ~ visible(x), scan(p.theirs, q("SCAN"), x, 1), scan(p.ours, q("SCAN"), x, 1));
            p.same("HSCAN " ~ visible(x), scan(p.theirs, q("HSCAN", "gh"), x, 2), scan(p.ours, q("HSCAN", "gh"), x, 2));
        }
        foreach (x; part[0 .. 60])
        {
            auto a = published(redis.port, x, named[0 .. 60]), b = published(dreads.port, x, named[0 .. 60]);
            p.same("PSUBSCRIBE " ~ visible(x), a[0], b[0]);
            p.same("PUBSUB CHANNELS " ~ visible(x), a[1], b[1]);

            p.setup(q("ACL", "SETUSER", "globu", "reset", "on", "nopass", "+get", "~" ~ x));
            auto r = p.many(keys[0 .. 80].map!(k => q("ACL", "DRYRUN", "globu", "GET", k)).array);
            string allowed(R[] a) { return iota(80).filter!(i => a[i] == "OK").map!(i => visible(keys[i])).join(" "); }

            p.same("ACL ~" ~ visible(x), allowed(r[0]), allowed(r[1]));
            p.setup(q("ACL", "DELUSER", "globu"));
        }
        note(format("%d patterns, %d comparisons", patterns.length, p.total));
    });
}
