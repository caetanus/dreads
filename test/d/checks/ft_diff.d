/// FT.CREATE, SEARCH, INFO, _LIST and DROPINDEX over TAG and NUMERIC fields answer as redis:8 does.
///
/// In the three dialects, RESP2 and RESP3, errors too; then what is written, renamed and deleted
/// after the index was made is found, or not, as there. Options: see ftdiff.d.
module checks.ft_diff;

import ftdiff;

private enum DOCS = [
        q("ftd:1", "color", "Red", "price", "10", "name", "Ab", "cats", "a;b", "qty", "3"),
        q("ftd:2", "color", "blue", "price", "20.5", "name", "ab", "cats", "b", "qty", "-1"),
        q("ftd:3", "color", "red, green", "price", "7", "name", "x y", "cats", "c;d ;e e"),
        q("ftd:4", "other", "1"),
        q("ftd:5", "color", "GREEN", "price", "-3", "name", "Zed", "qty", "100"),
        q("ftd:6", "color", "yellow,blue", "price", "1e3", "name", "ab"),
        q("ftd:7", "color", "", "price", "0", "name", ""),
        q("ftd:8", "color", "Red", "price", "inf"),
        q("ftd:9", "color", "teal", "price", "oops"), // (not a number: not indexed)
        q("ftd:10", "color", "red", "price", "15", "name", "AB", "cats", "a"),
        q("ftd:11", "color", "purple", "price", "15", "qty", "15"),
        q("ftd:12", "price", "-0.5", "cats", "z"),
        q("fte:1", "color", "red", "price", "1"), // (another prefix)
    ];

private enum INDEXES = [
        q("ftdi", "ON", "HASH", "PREFIX", 1, "ftd:", "SCHEMA", "color", "TAG", "SORTABLE", "price", "NUMERIC", "SORTABLE",
                "name", "TAG", "CASESENSITIVE", "cats", "TAG", "SEPARATOR", ";", "qty", "NUMERIC"),
        q("ftdj", "PREFIX", 2, "ftd:1", "fte:", "SCHEMA", "color", "AS", "c", "TAG", "price", "AS", "p", "NUMERIC"),
    ];

/// In every dialect.
private enum QUERIES = [
        "*", "@color:{red}", "@color:{RED}", "@color:{red|blue}", "@color:{ red }", "@color:{gr*}", "@color:{g*}", "@color:{*een}",
        "@color:{*ee*}", "@name:{ab}", "@name:{Ab}", "@name:{x y}", `@name:{x\ y}`, "@cats:{e e}", "@cats:{d}", "@price:[10 20]",
        "@price:[(10 20]", "@price:[10 (20.5]", "@price:[-inf 0]", "@price:[1000 +inf]", "@price:[inf inf]", "@price:[0 0]",
        "-@color:{red}", "@color:{red} @price:[0 12]", "@color:{red} -@price:[0 12]", "(@color:{red} | @color:{blue}) @price:[0 100]",
        "@price:[0 100] (@color:{red} | @color:{blue})", "@qty:[0 50] @price:[0 50]", "@price:{red}", "@color:[1 2]", "hello",
        "@nope:{x}", "", "-*", "@price:[a b]", "@color:{red} @price:[2 2] | @color:{blue}"
    ];

/// In dialects 2 and 3.
private enum LATER = [
        q("@price>10"), q("@price >= 10"), q("@price<10"), q("@price <= 10"), q("@price == 15"), q("@price != 15"), q("@price:[15]"),
        q(`@color:{"red"}`), q("@color:{$c}", "PARAMS", 2, "c", "blue"), q("@price:[$lo $hi]", "PARAMS", 4, "lo", 5, "hi", 15),
        q("@price:[$lo $hi]", "PARAMS", 2, "lo", 5), q("@color:{red} | @color:{blue}")
    ];

/// The options of a search.
private enum OPTIONS = [
        q("*", "NOCONTENT"), q("*", "SORTBY", "price"), q("*", "SORTBY", "price", "DESC"),
        q("*", "SORTBY", "price", "ASC", "LIMIT", 2, 3), q("*", "SORTBY", "color", "NOCONTENT", "WITHSORTKEYS"),
        q("*", "SORTBY", "name", "NOCONTENT", "WITHSORTKEYS"), q("*", "SORTBY", "qty", "DESC", "WITHSORTKEYS"),
        q("*", "SORTBY", "price", "WITHSCORES", "NOCONTENT"), q("*", "WITHSCORES", "NOCONTENT"), q("*", "SORTBY", "nope"),
        q("*", "SORTBY", "other"), q("*", "SORTBY", "price", "SORTBY", "qty"), q("*", "RETURN", 2, "price", "nope"),
        q("*", "RETURN", 3, "price", "AS", "pp"), q("*", "RETURN", 1, "@price"), q("*", "RETURN", 0), q("*", "LIMIT", 0, 0),
        q("*", "LIMIT", 0), q("*", "LIMIT", -1, 2), q("*", "LIMIT", 100, 10), q("*", "DIALECT", 5), q("*", "DIALECT", 0),
        q("*", "FOO"), q("*", "NOCONTENT", "BAR", "1"), q("*", "FILTER", "price", 0, "(15", "NOCONTENT"),
        q("*", "FILTER", "qty", "-inf", "+inf", "NOCONTENT"), q("*", "FILTER", "color", 0, 1),
        q("*", "INKEYS", 3, "ftd:1", "ftd:99", "ftd:5", "NOCONTENT"), q("@color:{red}", "INKEYS", 2, "ftd:1", "ftd:2", "NOCONTENT"),
        q("*", "TIMEOUT", 100, "VERBATIM", "NOSTOPWORDS", "NOCONTENT"),
        q("*", "SORTBY", "price", "WITHCOUNT", "LIMIT", 0, 2, "NOCONTENT")
    ];

/// Mostly refused.
private enum CREATES = [
        q("ftdk", "ON", "FOO", "SCHEMA", "t", "TAG"), q("ftdk", "SCHEMA", "t", "TAG", "SEPARATOR", ";;"),
        q("ftdk", "PREFIX", 3, "a", "SCHEMA", "t", "TAG"), q("ftdk", "BOGUS", "SCHEMA", "t", "TAG"),
        q("ftdk", "SCHEMA", "t", "TAG", "BOGUS"), q("ftdk", "SCHEMA", "t", "FOO"), q("ftdk", "SCHEMA", "a", "TAG", "a", "NUMERIC"),
        q("ftdk", "t", "TAG"), q("ftdk", "SCHEMA"), q("ftdk", "NOFIELDS", "MAXTEXTFIELDS", "SCHEMA", "t", "TAG"),
        q("ftdk", "SCHEMA", "t", "TAG", "SCHEMA", "u", "TAG")
    ];

/// Writes under a live index. (Those of one {tag} are in one shard: a RENAME needs that.)
private enum WRITES = [
        [q("HSET", "ftd:20", "color", "red", "price", "5")], [q("HSET", "ftd:1", "color", "blue")], [q("HDEL", "ftd:2", "color")],
        [q("DEL", "ftd:3")], [q("HSET", "ftd:{r}5", "color", "red", "price", "4")], [q("HSET", "ftd:{r}6", "color", "blue", "price", "6")],
        [q("RENAME", "ftd:{r}5", "ftx:{r}5")], [q("RENAME", "ftd:{r}6", "ftd:{r}66")], [q("SET", "ftd:7", "str")],
        [q("HSET", "ftd:9", "price", "9")], [q("HSET", "ftd:10", "price", "bad")], [q("HINCRBY", "ftd:11", "qty", "5")],
        [q("MULTI"), q("HSET", "ftd:21", "color", "red"), q("DEL", "ftd:20"), q("EXEC")]
    ];

int run(Env e)
{
    return differ(e, "ft_diff", 0, (d) {
        foreach (ix; INDEXES)
            d.index(ix);
        d.put(DOCS.map!(x => "HSET" ~ x).array);
        foreach (p; [2, 3])
        {
            d.proto = p;
            string[][] c;
            foreach (dialect; 1 .. 4)
            {
                foreach (s; QUERIES)
                    c ~= q("FT.SEARCH", "ftdi", s, "DIALECT", dialect);
                foreach (s; ["@c:{red}", "@p:[0 100]", "@color:{red}"])
                    c ~= q("FT.SEARCH", "ftdj", s, "DIALECT", dialect);
                if (dialect > 1)
                    foreach (s; LATER)
                        c ~= q("FT.SEARCH", "ftdi", s, "DIALECT", dialect);
            }
            foreach (s; OPTIONS)
                c ~= q("FT.SEARCH", "ftdi", s);
            c ~= [q("FT.SEARCH", "nope", "*"), q("FT.SEARCH", "ftdi"), q("FT.CREATE", "ftdi", "SCHEMA", "x", "TAG")];
            foreach (s; CREATES)
                c ~= [q("FT.CREATE", s), q("FT.DROPINDEX", s[0])];
            c ~= [q("FT._LIST"), q("FT.INFO", "ftdi"), q("FT.INFO", "ftdj"), q("FT.INFO", "nope"), q("FT.INFO"),
                q("FT.DROPINDEX", "nope"), q("FT.DROPINDEX", "ftdi", "XX")];
            d.same(c);
        }

        d.proto = 2;
        foreach (w; WRITES)
        {
            foreach (x; w)
                d.same([x]); // (one by one, see Diff.put)
            d.same([q("FT.SEARCH", "ftdi", "@color:{red|blue}", "NOCONTENT"),
                q("FT.SEARCH", "ftdi", "*", "SORTBY", "price", "NOCONTENT", "LIMIT", 0, 100),
                q("FT.SEARCH", "ftdi", "@qty:[10 30]", "NOCONTENT"), q("FT.SEARCH", "ftdj", "*", "NOCONTENT")]);
        }
        d.same([q("FT.INFO", "ftdi"), q("FT.DROPINDEX", "ftdj", "DD")]);
        d.same([q("EXISTS", "ftd:1"), q("EXISTS", "fte:1"), q("EXISTS", "ftd:2")]); // (the documents went with it)
    });
}
