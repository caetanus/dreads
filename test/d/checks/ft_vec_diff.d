/// VECTOR fields answer as in the reference Redis 8, distances to the last printed digit: FLAT and HNSW, every type and
/// metric, KNN with all its options, VECTOR_RANGE, RESP2 and RESP3, dialects 2 to 4, the text of every error of FT.SEARCH and
/// FT.CREATE, FT.INFO; and the index follows every kind of write. [SHARDS,... [SEED]]
///
/// 40 documents a type: two different HNSW graphs agree only where the search sees them all.
module checks.ft_vec_diff;

import searchdiff;
import refdiff;

private enum DIM = 4;
private immutable TYPES = ["FLOAT32", "FLOAT64", "FLOAT16", "BFLOAT16", "INT8", "UINT8"], METRICS = ["L2", "IP", "COSINE"];

private struct Index
{
    string name, prefix, type, metric, algo;
}

private Index[] indexes()
{
    Index[] r;
    foreach (ti, t; TYPES)
        foreach (mi, m; METRICS)
            foreach (algo; ["FLAT", "HNSW"])
                if (t == "FLOAT32" || t == "FLOAT16" || algo == "HNSW" || m == "L2") // (FLAT covers the scan)
                    r ~= Index(format("vx%d%d%s", ti, mi, algo[0]), format("vd%d:", ti), t, m, algo);
    return r;
}

/// A vector in the bytes of a field type.
private string pack(string type, const double[] v...)
{
    // the upper bits of a float; every value here is exact in a half
    static uint bits(double x) { immutable f = cast(float) x; return *cast(const uint*)&f; }
    static ushort half(double x)
    {
        immutable b = bits(x);
        return cast(ushort)((b >> 16 & 0x8000) | ((b & 0x7fffffff) ? ((b >> 23 & 255) - 112) << 10 | (b >> 13 & 0x3ff) : 0));
    }

    static string shorts(ushort[] a) { return (cast(char[]) a).idup; }

    switch (type)
    {
    case "FLOAT32": return blob!float(v);
    case "FLOAT64": return blob!double(v);
    case "FLOAT16": return shorts(v.map!half.array);
    case "BFLOAT16": return shorts(v.map!(x => cast(ushort)(bits(x) >> 16)).array);
    case "INT8": return blob!byte(v);
    case "UINT8": return blob!ubyte(v);
    default: assert(false);
    }
}

private string anyVector(ref Random rnd, string type)
{
    double[] v;
    foreach (_; 0 .. DIM)
        v ~= type == "INT8" ? rnd.among(-100, 100) : type == "UINT8" ? rnd.among(0, 200)
            // few different ones: equal distances of different documents
            : rnd.pick(-1.0, -0.5, 0.0, 0.25, 0.5, 1.0, 2.0) + rnd.pick(0, 0.125);
    return pack(type, v);
}

private string[][] searches(ref Random rnd)
{
    string[][] r;
    foreach (x; indexes)
    {
        string[] with_;
        void add(A...)(string query, A a) { r ~= q(x.name, query, with_, a); }

        foreach (_; 0 .. 2)
        {
            with_ = q("PARAMS", 2, "q", anyVector(rnd, x.type));
            foreach (d; [2, 3, 4])
            {
                add("*=>[KNN 5 @v $q]", "DIALECT", d);
                add("*=>[KNN 5 @v $q]", "RETURN", 1, "__v_score", "DIALECT", d);
            }
            add("*=>[KNN 7 @v $q AS dist]", "SORTBY", "dist", "RETURN", 2, "dist", "n", "DIALECT", 2);
            add("*=>[KNN 7 @v $q AS dist]", "SORTBY", "dist", "DESC", "RETURN", 1, "dist", "DIALECT", 2);
            add("@tag:{a}=>[KNN 4 @v $q]", "SORTBY", "__v_score", "RETURN", 2, "__v_score", "tag", "DIALECT", 2);
            add("@n:[2 6]=>[KNN 6 @v $q]=>{$YIELD_DISTANCE_AS: d}", "SORTBY", "d", "RETURN", 1, "d", "DIALECT", 2);
            add("(@tag:{a|b} @n:[0 5])=>[KNN 3 @v $q]", "NOCONTENT", "DIALECT", 3);
            // (as RedisVL writes it)
            add("((@tag:{b} @n:[-inf (6]))=>[KNN 5 @v $q AS vector_distance]", "RETURN", 2, "n", "vector_distance",
                    "SORTBY", "vector_distance", "ASC", "DIALECT", 2, "LIMIT", 0, 5);
            add("@tag:{c}=>[KNN 3 @v $q HYBRID_POLICY ADHOC_BF]", "NOCONTENT", "DIALECT", 3);
            add("*=>[KNN 50 @v $q]", "NOCONTENT", "LIMIT", 0, 100, "DIALECT", 2);
            add("*=>[KNN 5 @v $q EF_RUNTIME 100]", "SORTBY", "n", "DIALECT", 2);
            add("*=>[KNN 5 @v $q]", "WITHSCORES", "NOCONTENT", "DIALECT", 2);
        }
        // a radius of the order of the distances
        immutable bytes = x.type.endsWith("INT8");
        immutable radius = x.metric == "L2" ? (bytes ? "20000" : "4") : x.metric == "IP" ? (bytes ? "1" : "0.5") : "0.3";
        immutable range = format("@v:[VECTOR_RANGE %s $q]", radius), v = anyVector(rnd, x.type);
        with_ = q("PARAMS", 2, "q", v);
        add(range, "NOCONTENT", "LIMIT", 0, 100, "DIALECT", 2);
        add(range ~ "=>{$YIELD_DISTANCE_AS: d}", "SORTBY", "d", "RETURN", 1, "d", "LIMIT", 0, 100, "DIALECT", 2);
        add(range ~ " @tag:{a}", "NOCONTENT", "LIMIT", 0, 100, "DIALECT", 2);
        with_ = q("PARAMS", 4, "q", v, "r", radius);
        add("@v:[VECTOR_RANGE $r $q]=>{$EPSILON: 0.5; $YIELD_DISTANCE_AS: d}", "SORTBY", "d", "RETURN", 1, "d", "LIMIT", 0, 100,
                "DIALECT", 2);
    }

    immutable v = pack("FLOAT32", 1, 0.5, 0, 0.25);
    foreach (query; GRAMMAR)
        foreach (x; ["vx00F", "vx00H"])
            r ~= q(x, query, "PARAMS", 4, "q", v, "k", 3, "DIALECT", 2, "NOCONTENT");
    void add(A...)(string query, A a) { r ~= q("vx00H", query, a); }

    auto with_ = q("PARAMS", 2, "q", v);
    add("*=>[KNN 2 @v $q]", "PARAMS", 2, "q", "abc", "DIALECT", 2);
    add("*=>[KNN 2 @v $q]", with_, "DIALECT", 1);
    add("@v:[VECTOR_RANGE 2 $q]", with_, "DIALECT", 1);
    add("*=>[KNN 3 @v $q AS d]", with_, "SORTBY", "d", "WITHSORTKEYS", "RETURN", 1, "d", "DIALECT", 2);
    add("*=>[KNN 3 @v $q]", with_, "RETURN", 1, "v", "DIALECT", 2);
    add("*=>[KNN 3 @v $q]", with_, "RETURN", 3, "n", "__v_score", "AS", "DIALECT", 2);
    add("*=>[KNN 3 @v $q]", with_, "RETURN", 3, "n", "__v_score", "AS", "x", "DIALECT", 2);
    add("*", "SORTBY", "v", "NOCONTENT", "LIMIT", 0, 100);
    add("*", "SORTBY", "__v_score");
    add("@v:[VECTOR_RANGE 3 $q]=>{$YIELD_DISTANCE_AS: a} @v:[VECTOR_RANGE 1 $q]=>{$YIELD_DISTANCE_AS: b}", with_,
            "LIMIT", 0, 100, "DIALECT", 2);
    return r;
}

/// What a query may say, and what it may not (the error's text counts).
private enum GRAMMAR = [
    "*=>[KNN 2 @v $q]", "*=>[KNN $k @v $q]", "*=>[ KNN 2 @v $q ]", "*=>[knn 2 @v $q]", "* => [KNN 2 @v $q]",
    "*=>[KNN 2 @v $q AS d EF_RUNTIME 5]", "*=>[KNN 2 @v $q EF_RUNTIME 5 AS d]", "*=>[KNN 2 @v $q HYBRID_POLICY ADHOC_BF]",
    "*=>[KNN 2 @v $q BATCH_SIZE 10]", "*=>[KNN 2 @v $q EPSILON 0.1]", "*=>[KNN 0 @v $q]", "*=>[KNN -1 @v $q]",
    "*=>[KNN x @v $q]", "*=>[KNN 1.5 @v $q]", "*=>[KNN 2 @x $q]", "*=>[KNN 2 @tag $q]", "*=>[KNN 2 @v $z]",
    "*=>[KNN 2 @v $k]", "*=>[KNN 2 @v]", "*=>[KNN 2 @v $q", "*=>[KNN 2 @v $q] @tag:{a}", "*=>[KNN 2 @v $q] foo",
    "@tag:{a} @n:[0 3]=>[KNN 2 @v $q]", "@tag:{a} | @tag:{b}=>[KNN 2 @v $q]", "-@tag:{a}=>[KNN 2 @v $q]",
    "*=>[KNN 2 @v $q AS d]=>{$YIELD_DISTANCE_AS: dd}", "@tag:{a}=>[KNN 2 @v $q HYBRID_POLICY FOO]",
    "@tag:{a}=>[KNN 2 @v $q HYBRID_POLICY ADHOC_BF BATCH_SIZE 3]",
    "@tag:{a}=>[KNN 2 @v $q HYBRID_POLICY BATCHES BATCH_SIZE 3]", "@tag:{a}=>[KNN 2 @v $q BATCH_SIZE 0]",
    "@tag:{a}=>[KNN 2 @v $q EF_RUNTIME x]", "*=>[KNN 2 @v $q EF_RUNTIME]", "*=>[KNN 2 @v $q EF_RUNTIME 0]",
    "*=>[KNN 2 @v $q FOO 1]", "*=>[KNN 2 @v $q]=>{$FOO: 1}", "*=>[KNN 2 @v $q]=>{$yield_distance_as: tag}",
    "*=>[KNN 2 @v $q]=>{$EF_RUNTIME: 30}", "*=>[KNN 2 @v $q]=>{$HYBRID_POLICY: ADHOC_BF}", "*=>[KNN 2 @v $q AS]",
    "*=>[KNN 2 @v $q AS n]", "*=>[KNN 2 @v $q AS __v_score]", "*=>[KNN 2 @v $q]=>{$EPSILON: 0.1}", "@v:[VECTOR_RANGE 2 $q]",
    "@v:[VECTOR_RANGE $k $q]", "@v:[vector_range 2 $q]", "@v:[VECTOR_RANGE 2 $q] | @tag:{a}", "-@v:[VECTOR_RANGE 2 $q]",
    "@v:[VECTOR_RANGE 2 $q]=>[KNN 1 @v $q]", "@v:[VECTOR_RANGE -1 $q]", "@v:[VECTOR_RANGE x $q]", "@tag:[VECTOR_RANGE 2 $q]",
    "@v:[VECTOR_RANGE 2 $q]=>{$EPSILON: 0}", "@v:[VECTOR_RANGE 2 $q]=>{$EF_RUNTIME: 3}", "@v:[VECTOR_RANGE 2 $q]=>{$FOO: 3}",
    "@v:[VECTOR_RANGE 2 $q] => {$YIELD_DISTANCE_AS:d}", "@v:[VECTOR_RANGE 2 $q]=>{$YIELD_DISTANCE_AS: n}",
    "@v:[VECTOR_RANGE 2 $z]", "@v:[VECTOR_RANGE 2 $q", "@v:[1 2]", "@v:{a}",
];

/// Definitions of a vector field: [the algorithm, its parameters, how many it says there are (else as many as there are)].
private string[][] definitions()
{
    enum GOOD = "TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2";
    string[][] r;
    foreach (d; [
            ["HNSW", ""], ["HNSW", "", "6"], ["HNSW", "TYPE FLOAT32 DIM 2", "5"], ["HNSW", "TYPE FLOAT32 DIM 2"],
            ["HNSW", "TYPE FLOAT32 DIM 2 DISTANCE_METRIC XX"], ["HNSW", "TYPE FOO DIM 2 DISTANCE_METRIC L2"],
            ["HNSW", "TYPE FLOAT32 DIM 0 DISTANCE_METRIC L2"], ["HNSW", "TYPE FLOAT32 DIM x DISTANCE_METRIC L2"],
            ["FOO", GOOD], ["HNSW", GOOD ~ " M 0"], ["HNSW", GOOD ~ " M x"], ["HNSW", GOOD ~ " FOO 1"],
            ["HNSW", GOOD ~ " M 8 EF_CONSTRUCTION 100 EF_RUNTIME 20 EPSILON 0.5"],
            ["FLAT", GOOD ~ " INITIAL_CAP 100 BLOCK_SIZE 50"], ["FLAT", GOOD ~ " M 8"], ["HNSW", GOOD ~ " INITIAL_CAP 100"],
            ["HNSW", GOOD ~ " BLOCK_SIZE 100"], ["HNSW", "type float32 dim 2 distance_metric cosine"],
            ["HNSW", "TYPE FLOAT32 DISTANCE_METRIC L2"], ["HNSW", "DIM 2 DISTANCE_METRIC L2"], ["HNSW", "DISTANCE_METRIC L2"],
            ["HNSW", GOOD ~ " EF_RUNTIME 0"], ["HNSW", GOOD ~ " EF_CONSTRUCTION 0"], ["HNSW", GOOD ~ " EPSILON 0"],
            ["HNSW", GOOD ~ " EPSILON x"], ["HNSW", GOOD ~ " INITIAL_CAP -1"], ["FLAT", GOOD ~ " BLOCK_SIZE 0"],
            // and what may come after them
            ["HNSW", GOOD ~ " SORTABLE", "6"], ["HNSW", GOOD ~ " INDEXMISSING", "6"], ["HNSW", GOOD ~ " NOINDEX", "6"],
            ["HNSW", GOOD ~ " DIM 3", "6"], ["HNSW", GOOD ~ " INDEXEMPTY", "6"]
        ])
    {
        auto a = d[1].splitter(' ').filter!(x => x.length > 0).array;
        r ~= q("vxe", "SCHEMA", "v", "VECTOR", d[0], d.length > 2 ? d[2] : a.length.to!string, a);
    }
    return r ~ [q("vxe", "SCHEMA", "v", "VECTOR"), q("vxe", "SCHEMA", "v", "VECTOR", "HNSW"), q("vxe", "SCHEMA", "v", "VECTOR", "HNSW", "x")];
}

/// (without num_records: the reference counts old versions of a document until its collector runs)
private immutable PARTS = [
    "index_name", "index_options", "index_definition", "attributes", "num_docs", "hash_indexing_failures", "num_terms",
    "indexing", "percent_indexed", "Index Errors", "field statistics"
];

/// FT.INFO without which failure was the last: that depends on the order of the scan.
private R noLast(R r)
{
    auto o = R(r.type, r.s);
    foreach (i, x; r.a)
        o.a ~= i && r.a[i - 1].s.startsWith("last indexing error") ? R('$', "...") : noLast(x);
    return o;
}

/// VECTOR_RANGE on HNSW is approximate in the reference, which may miss documents, and exact here: we have all of
/// its documents (under a negation, it has all of ours).
private bool containing(string[] cmd, Found redis, Found dreads)
{
    if (redis.kind != dreads.kind || redis.kind == "error")
        return false;
    if (redis.kind == "page")
        return redis.docs.length == dreads.docs.length;
    auto less = redis.docs, more = dreads.docs;
    if (cmd[1].startsWith("-"))
        swap(less, more);
    return less.all!(x => more.canFind(x));
}

/// KNN: the last places may go to any of the documents at the same distance.
private bool sameDistance(Pair p, string[] cmd, Found redis, Found dreads)
{
    auto odd = setSymmetricDifference(redis.names.dup.sort, dreads.names.dup.sort).array;
    if (!cmd[1].canFind("[KNN ") || redis.kind != "all" || dreads.kind != "all" || redis.names.length != dreads.names.length || !odd.length)
        return false;
    auto r = p.theirs("FT.SEARCH", cmd[0], "*=>[KNN 64 @v $q]", "PARAMS", 2, "q", cmd.after("PARAMS", 3), "SORTBY", "__v_score",
            "RETURN", 1, "__v_score", "LIMIT", 0, 64, "DIALECT", 2);
    double[string] far;
    if (r.type == '%')
        foreach (d; r.field("results").a)
            far[d.field("id").s] = d.field("extra_attributes").field("__v_score").s.to!double;
    else
        foreach (d; r.a[1 .. $].chunks(2))
            far[d[0].s] = d[1].field("__v_score").s.to!double;
    immutable last = redis.names.map!(n => far[n]).maxElement;
    auto rest(Found f) { return f.docs.filter!(d => !odd.any!(n => d.canFind(n ~ "'"))); }

    return odd.all!(n => far[n] == last) && rest(redis).equal(rest(dreads));
}

int run(Env e)
{
    return compared(e, "ft_vec_diff", [1, 4], (rep, redis, dreads, shards, seed) {
        import std.uni : toUpper;

        auto rnd = Random(seed);
        auto all = searches(rnd);
        int total;
        foreach (proto; [2, 3])
        {
            auto p = new Pair(rep, redis.port, dreads.port, proto);
            if (proto == 2)
            {
                p.setup(q("FLUSHDB"));
                foreach (x; indexes)
                {
                    p.setup(q("FT.CREATE", x.name, "PREFIX", 1, x.prefix, "SCHEMA", "tag", "TAG", "n", "NUMERIC", "SORTABLE",
                            "v", "VECTOR", x.algo, 6, "TYPE", x.type, "DIM", DIM, "DISTANCE_METRIC", x.metric));
                    settled(p, x.name); // (no scan amid the writes below)
                }
                foreach (ti, t; TYPES)
                {
                    foreach (i; 0 .. 40)
                        p.setup(q("HSET", format("vd%d:%02d", ti, i), "tag", rnd.pick("a", "b", "c"), "n", rnd.among(0, 9))
                                ~ (i % 13 == 5 ? null : ["v", anyVector(rnd, t)])); // (a few without a vector)
                    p.setup(q("HSET", format("vd%d:bad", ti), "tag", "a", "v", "xyz")); // stays out: the wrong size
                }
            }
            immutable r = format("RESP%d ", proto);
            foreach (c; all)
                if (c[0].endsWith("H") && c[1].toUpper.canFind("VECTOR_RANGE"))
                    search(p, c, r, true, (a, b) => containing(c, a, b));
                else
                    search(p, c, r, true, (a, b) => sameDistance(p, c, a, b));
            foreach (c; definitions)
            {
                auto a = p.many("FT.CREATE" ~ c);
                p.same(r ~ "FT.CREATE " ~ shown(c), typed(a[0][0]), typed(a[1][0]));
                if (a[0][0] == "OK")
                {
                    auto i = settled(p, "vxe");
                    p.same(r ~ "FT.INFO after FT.CREATE " ~ shown(c), info(noLast(i[0]), PARTS), info(noLast(i[1]), PARTS));
                }
                p("FT.DROPINDEX", "vxe");
            }
            foreach (x; indexes[0 .. 6])
            {
                auto i = settled(p, x.name);
                p.same(r ~ "FT.INFO " ~ x.name, info(i[0], PARTS), info(i[1], PARTS));
            }
            auto l = p("FT._LIST");
            p.same(r ~ "FT._LIST", l[0].type ~ l[0].a.map!typed.array.sort.join(" "), l[1].type ~ l[1].a.map!typed.array.sort.join(" "));
            total += p.total;
        }

        auto p = new Pair(rep, redis.port, dreads.port);
        immutable v = pack("FLOAT32", 0.5, 0.5, 0.5, 0.5);
        foreach (w; [
                q("HSET", "vd0:{m}1", "v", v, "tag", "z"), q("HSET", "vd0:{m}2", "v", pack("FLOAT32", 0.5, 0.5, 0.5, 0.75), "tag", "z"),
                q("HSET", "vd0:{m}1", "v", pack("FLOAT32", 9, 9, 9, 9)), q("HSET", "vd0:{m}2", "n", 4), q("HDEL", "vd0:{m}2", "v"),
                q("HSET", "vd0:{m}2", "v", "short"), q("HSET", "vd0:{m}2", "v", pack("FLOAT32", 0.5, 0.5, 0.5, 0.625)),
                q("DEL", "vd0:00"), q("RENAME", "vd0:{m}2", "vd0:{m}3"),
                q("MULTI"), q("HSET", "vd0:{m}4", "v", v, "tag", "z"), q("DEL", "vd0:{m}1"), q("EXEC")
            ])
        {
            auto a = p.many(w);
            p.same(shown(w), typed(a[0][0]), typed(a[1][0]));
            foreach (c; [
                    q("vx00H", "*=>[KNN 4 @v $q]", "PARAMS", 2, "q", v, "SORTBY", "__v_score", "RETURN", 2, "__v_score", "tag", "DIALECT", 2),
                    q("vx00F", "@tag:{z}=>[KNN 4 @v $q]", "PARAMS", 2, "q", v, "NOCONTENT", "DIALECT", 3),
                    q("vx02H", "@v:[VECTOR_RANGE 0.01 $q]", "PARAMS", 2, "q", v, "NOCONTENT", "DIALECT", 2)
                ])
                search(p, c, "after " ~ shown(w) ~ ": ");
        }
        auto i = settled(p, "vx00H");
        p.same("FT.INFO after the writes", info(i[0], PARTS), info(i[1], PARTS));
        note(format("%d comparisons", total + p.total));
    });
}
