/// An index ON JSON answers as in the reference Redis 8: documents with arrays, nulls, nested objects and values of the
/// wrong type (these stay out), TEXT, TAG, NUMERIC, GEO and VECTOR fields on JSONPaths, RETURN by name and by path, SORTBY,
/// FT.AGGREGATE with LOAD, FT.INFO, in RESP2 and RESP3; and it follows every kind of write. [SHARDS,... [SEED]]
module checks.ft_json_diff;

import searchdiff;
import refdiff;

private enum INDEX = q("FT.CREATE", "jx", "ON", "JSON", "PREFIX", 1, "jd:", "SCHEMA", "$.title", "AS", "title", "TEXT", "SORTABLE",
            "$.tags", "AS", "tags", "TAG", "$.price", "AS", "price", "NUMERIC", "SORTABLE", "$.loc", "AS", "loc", "GEO",
            "$.emb", "AS", "emb", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 3, "DISTANCE_METRIC", "L2",
            "$.meta.author", "AS", "author", "TAG", "$.meta.n", "AS", "n", "NUMERIC");

private string document(ref Random rnd)
{
    string word() { return rnd.pick("hello", "world", "redis", "json", "search", "vector", "apple", "banana", "cherry"); }
    string tag() { return rnd.pick(`"a"`, `"b"`, `"c"`, `"x y"`, `"Q"`); }

    string[string] d;
    if (rnd.chance(0.9))
        d["title"] = `"` ~ iota(rnd.among(1, 4)).map!(_ => word()).join(" ") ~ `"`;
    else if (rnd.chance(0.5))
        d["title"] = format(`["%s", "%s"]`, word(), word());
    if (rnd.chance(0.85))
        d["tags"] = rnd.pick("[" ~ tag() ~ "]", "[" ~ tag() ~ ", " ~ tag() ~ "]", tag(), "[]", "null");
    if (rnd.chance(0.85))
        d["price"] = rnd.pick(rnd.among(0, 100).to!string, format("%.2f", rnd.real_(0, 100)),
                format("[%d, %d]", rnd.among(0, 50), rnd.among(50, 100)), "null");
    if (rnd.chance(0.6))
        d["loc"] = format(`"%.4f,%.4f"`, rnd.real_(-5, 5), rnd.real_(40, 50));
    if (rnd.chance(0.8))
        d["emb"] = format("[%.3f, %.3f, %.3f]", rnd.real_(-1, 1), rnd.real_(-1, 1), rnd.real_(-1, 1));
    // these keep the document out: not a number, not a string, a wrong dimension
    if (rnd.chance(0.05))
        d["price"] = `"not a number"`;
    if (rnd.chance(0.04))
        d["tags"] = "[1, 2]";
    if (rnd.chance(0.03))
        d["emb"] = "[1, 2]";
    d["meta"] = format(`{"author": "%s", "n": %d}`, rnd.pick("ann", "bob", "cid"), rnd.among(1, 5));
    return "{" ~ d.byPair.map!(x => format(`"%s": %s`, x.key, x.value)).array.sort.join(", ") ~ "}";
}

private string[][] searches()
{
    immutable v = blob!float(0.1, -0.2, 0.3);
    string[][] r;
    foreach (d; [2, 3])
    {
        void add(A...)(A a) { r ~= q("jx", a, "DIALECT", d); }

        enum ALL = ["LIMIT", "0", "100"];
        add("*", ALL);
        add("*", "NOCONTENT", ALL);
        add("@tags:{a}", "NOCONTENT", ALL);
        add("@tags:{a|Q}", "RETURN", 2, "tags", "price", ALL);
        add("@tags:{x y}", "NOCONTENT", ALL);
        add("@price:[20 60]", "RETURN", 1, "price", ALL);
        add("@price:[20 60]", "SORTBY", "price", "RETURN", 1, "price", ALL);
        add("*", "SORTBY", "price", "DESC", "WITHSORTKEYS", "NOCONTENT", ALL);
        add("*", "SORTBY", "title", "WITHSORTKEYS", "NOCONTENT", ALL);
        add("hello", "RETURN", 2, "title", "$.meta", ALL);
        add("@title:(redis|json)", "RETURN", 3, "$.meta.author", "AS", "who", ALL);
        add("@author:{bob}", "RETURN", 1, "$.emb", ALL);
        add("@n:[2 3] @author:{ann}", "NOCONTENT", ALL);
        add("@loc:[0 45 300 km]", "NOCONTENT", ALL);
        add("-@tags:{a}", "NOCONTENT", ALL);
        add("*=>[KNN 5 @emb $v AS dist]", "PARAMS", 2, "v", v, "SORTBY", "dist", "RETURN", 2, "dist", "title");
        add("@tags:{b}=>[KNN 3 @emb $v]", "PARAMS", 2, "v", v, "NOCONTENT");
        add("@emb:[VECTOR_RANGE 1 $v]", "PARAMS", 2, "v", v, "NOCONTENT", ALL);
        add("*", "RETURN", 1, "$.nope", "LIMIT", 0, 5);
        add("*", "RETURN", 1, "$..n", ALL);
    }
    return r;
}

private enum AGGREGATES = [
        q("jx", "*", "LOAD", 2, "@title", "@price", "SORTBY", 2, "@price", "ASC", "LIMIT", 0, 100),
        q("jx", "*", "LOAD", 3, "$.meta.author", "AS", "who", "GROUPBY", 1, "@who", "REDUCE", "COUNT", 0, "AS", "c", "SORTBY", 2,
                "@who", "ASC"),
        q("jx", "@tags:{a}", "LOAD", 1, "$.tags", "LIMIT", 0, 100),
        q("jx", "*", "GROUPBY", 1, "@author", "REDUCE", "SUM", 1, "@n", "AS", "s", "SORTBY", 2, "@author", "ASC"),
    ];

/// An FT.AGGREGATE reply: the total, and the rows as a set.
private string rows(R r)
{
    if (r.type == '%')
        return typed(r.field("total_results")) ~ " " ~ r.field("results").a.map!typed.array.sort.join(" ");
    return r.type == '*' ? typed(r.a[0]) ~ " " ~ r.a[1 .. $].map!typed.array.sort.join(" ") : typed(r);
}

int run(Env e)
{
    return compared(e, "ft_json_diff", [1, 4], (rep, redis, dreads, shards, seed) {
        auto rnd = Random(seed);
        int total;
        foreach (proto; [2, 3])
        {
            auto p = new Pair(rep, redis.port, dreads.port, proto);
            if (proto == 2)
            {
                p.setup(q("FLUSHDB"), INDEX);
                settled(p, "jx");
                p.setup(iota(80).map!(i => q("JSON.SET", format("jd:%03d", i), "$", document(rnd))).array);
            }
            immutable r = format("RESP%d ", proto);
            foreach (c; searches)
                search(p, c, r, shards > 1); // (what has no order comes in that of indexing, and each shard has its own)
            foreach (c; AGGREGATES)
            {
                auto a = p.many("FT.AGGREGATE" ~ c);
                p.same(r ~ "FT.AGGREGATE " ~ shown(c), rows(a[0][0]), rows(a[1][0]));
            }
            auto a = settled(p, "jx");
            static immutable parts = ["index_name", "index_definition", "attributes", "num_docs", "hash_indexing_failures"];
            p.same(r ~ "FT.INFO", info(a[0], parts), info(a[1], parts));
            total += p.total;
        }

        auto p = new Pair(rep, redis.port, dreads.port);
        foreach (w; [
                q("JSON.SET", "jd:000", "$.tags", `["zz"]`), q("JSON.ARRAPPEND", "jd:001", "$.tags", `"zz"`),
                q("JSON.DEL", "jd:002", "$.tags"), q("JSON.NUMINCRBY", "jd:003", "$.meta.n", 10),
                q("JSON.SET", "jd:004", "$.price", `"bad"`), q("DEL", "jd:005"),
                q("JSON.MERGE", "jd:006", "$", `{"tags":["zz"],"price":null}`)
            ])
        {
            auto a = p.many(w);
            p.same(shown(w), typed(a[0][0]), typed(a[1][0]));
            foreach (c; [q("jx", "@tags:{zz}", "NOCONTENT", "LIMIT", 0, 100), q("jx", "@n:[11 20]", "NOCONTENT"), q("jx", "*", "NOCONTENT", "LIMIT", 0, 0)])
                search(p, c, "after " ~ shown(w) ~ ": ");
        }
        note(format("%d comparisons", total + p.total));
    });
}
