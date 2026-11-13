module tests.ftindex_tests;

// Query Engine F0 (ftindex.d): index maintenance through the keyspace-event
// hook, TAG / NUMERIC queries, the dialect precedence rule, SORTBY, the AOF
// rewrite form and DROPINDEX DD. The wire contract lives in
// test/conformance/ft_diff.py (diffed against redis:8).

version (unittest)
{
    import fluent.asserts;

    import dreads.commands;
    import dreads.mem : Arena, ByteBuffer;
    import dreads.obj : Keyspace;
    import dreads.resp;

    private string respCmd(string[] args...)
    {
        import std.conv : to;

        string r = "*" ~ args.length.to!string ~ "\r\n";
        foreach (a; args)
            r ~= "$" ~ a.length.to!string ~ "\r\n" ~ a ~ "\r\n";
        return r;
    }

    private string run(ref Keyspace ks, string[] cmdArgs...)
    {
        import dreads.notify : flushPendingNotify;

        Arena arena;
        ByteBuffer o;
        RVal v;
        size_t pos = 0;
        propagationOverride.clear();
        auto encoded = cmdArgs.respCmd;
        parseValue(cast(const(ubyte)[]) encoded, pos, arena, v).expect.to.equal(ParseStatus.ok);
        v.dispatch(ks, o, arena);
        flushPendingNotify(); // what the server does after every command
        return (cast(string) o.data).idup;
    }

    // Search indexes db 0 of the current partition (siblingDb(0)): the tests
    // run on it and leave it empty.
    private ref Keyspace db0()
    {
        import dreads.shard : siblingDb;

        return *siblingDb(0);
    }

    private void hooks()
    {
        import dreads.notify : gFtDirtyHook, gFtFlushHook, gFtClearHook;
        import dreads.ftindex : ftMarkDirty, ftFlush, ftOnClear;

        gFtDirtyHook = &ftMarkDirty;
        gFtFlushHook = &ftFlush;
        gFtClearHook = &ftOnClear;
    }

    @("ft.maintenance")
    unittest
    {
        hooks();
        auto ks = &db0();
        scope (exit)
        {
            run(*ks, "FT.DROPINDEX", "ut");
            ks.clear();
        }
        run(*ks, "HSET", "u:pre", "t", "a", "n", "1").expect.to.equal(":2\r\n");
        run(*ks, "FT.CREATE", "ut", "PREFIX", "1", "u:", "SCHEMA", "t", "TAG", "n",
                "NUMERIC", "SORTABLE").expect.to.equal("+OK\r\n");
        run(*ks, "FT.CREATE", "ut", "SCHEMA", "x", "TAG")
            .expect.to.equal("-SEARCH_INDEX_EXISTS Index already exists\r\n");
        // the initial scan saw the existing document
        run(*ks, "FT.SEARCH", "ut", "@t:{a}", "NOCONTENT").expect.to.equal(
                "*2\r\n:1\r\n$5\r\nu:pre\r\n");
        run(*ks, "HSET", "u:1", "t", "A, b", "n", "5");
        run(*ks, "HSET", "u:2", "t", "c", "n", "bad"); // invalid numeric: not indexed
        run(*ks, "HSET", "x:1", "t", "a"); // other prefix
        run(*ks, "FT.SEARCH", "ut", "@t:{a}", "NOCONTENT", "SORTBY", "n").expect.to.equal(
                "*3\r\n:2\r\n$5\r\nu:pre\r\n$3\r\nu:1\r\n");
        run(*ks, "FT.SEARCH", "ut", "@t:{c}", "NOCONTENT").expect.to.equal("*1\r\n:0\r\n");
        // fix the numeric: now it is indexed
        run(*ks, "HSET", "u:2", "n", "7");
        run(*ks, "FT.SEARCH", "ut", "@t:{c}", "NOCONTENT").expect.to.equal(
                "*2\r\n:1\r\n$3\r\nu:2\r\n");
        // update / delete move the document out of the old postings
        run(*ks, "HSET", "u:1", "t", "z");
        run(*ks, "DEL", "u:pre");
        run(*ks, "FT.SEARCH", "ut", "@t:{a}", "NOCONTENT").expect.to.equal("*1\r\n:0\r\n");
        run(*ks, "FT.SEARCH", "ut", "@n:[5 7]", "NOCONTENT", "SORTBY", "n", "DESC")
            .expect.to.equal("*3\r\n:2\r\n$3\r\nu:2\r\n$3\r\nu:1\r\n");
        // a non-hash value under the prefix is not a document
        run(*ks, "SET", "u:2", "str");
        run(*ks, "FT.SEARCH", "ut", "*", "NOCONTENT").expect.to.equal(
                "*2\r\n:1\r\n$3\r\nu:1\r\n");
        run(*ks, "FT._LIST").expect.to.equal("*1\r\n+ut\r\n"); // simple strings, as on the wire
        // FLUSHDB drops the definitions too (as redis:8 does)
        run(*ks, "FLUSHDB");
        run(*ks, "FT._LIST").expect.to.equal("*0\r\n");
    }

    @("ft.dialects")
    unittest
    {
        hooks();
        auto ks = &db0();
        scope (exit)
        {
            run(*ks, "FT.DROPINDEX", "ud");
            ks.clear();
        }
        run(*ks, "FT.CREATE", "ud", "SCHEMA", "t", "TAG", "n", "NUMERIC");
        run(*ks, "HSET", "d1", "t", "a", "n", "1");
        run(*ks, "HSET", "d2", "t", "b", "n", "2");
        run(*ks, "HSET", "d3", "t", "c", "n", "3");
        // dialect 1: OR binds tighter — a AND (n=2 OR c) -> nothing
        run(*ks, "FT.SEARCH", "ud", "@t:{a} @n:[2 2] | @t:{c}", "NOCONTENT")
            .expect.to.equal("*1\r\n:0\r\n");
        // dialect 2: AND binds tighter — (a AND n=2) OR c -> d3
        run(*ks, "FT.SEARCH", "ud", "@t:{a} @n:[2 2] | @t:{c}", "NOCONTENT", "DIALECT", "2")
            .expect.to.equal("*2\r\n:1\r\n$2\r\nd3\r\n");
        // dialect-2-only syntax
        run(*ks, "FT.SEARCH", "ud", "@n>1", "NOCONTENT", "DIALECT", "2")
            .expect.to.equal("*3\r\n:2\r\n$2\r\nd2\r\n$2\r\nd3\r\n");
        run(*ks, "FT.SEARCH", "ud", "@t:{$v}", "NOCONTENT", "PARAMS", "2", "v", "b",
                "DIALECT", "2").expect.to.equal("*2\r\n:1\r\n$2\r\nd2\r\n");
        // unknown field: empty in dialect 1, an error from dialect 2
        run(*ks, "FT.SEARCH", "ud", "@x:{a}").expect.to.equal("*1\r\n:0\r\n");
        run(*ks, "FT.SEARCH", "ud", "@x:{a}", "DIALECT", "2").expect.to.equal(
                "-SEARCH_SYNTAX Unknown field at offset 0 near x\r\n");
        run(*ks, "FT.SEARCH", "ud", "-@t:{a} -@t:{b}", "NOCONTENT")
            .expect.to.equal("*2\r\n:1\r\n$2\r\nd3\r\n");
    }

    private string f32(float[] v...)
    {
        return (cast(immutable(char)*) v.dup.ptr)[0 .. v.length * 4];
    }

    @("ft.vector")
    unittest
    {
        // F1: VECTOR fields — KNN (HNSW / FLAT), VECTOR_RANGE, yields, the
        // blob-size failure; replies as test/conformance/ft_vec_diff.py pins them
        hooks();
        auto ks = &db0();
        scope (exit)
        {
            run(*ks, "FT.DROPINDEX", "uv");
            run(*ks, "FT.DROPINDEX", "uf");
            ks.clear();
        }
        run(*ks, "FT.CREATE", "uv", "PREFIX", "1", "p:", "SCHEMA", "t", "TAG", "v", "VECTOR",
                "HNSW", "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2")
            .expect.to.equal("+OK\r\n");
        run(*ks, "FT.CREATE", "uf", "PREFIX", "1", "p:", "SCHEMA", "v", "VECTOR", "FLAT", "6",
                "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "COSINE").expect.to.equal("+OK\r\n");
        foreach (i; 0 .. 6)
        {
            import std.conv : to;

            run(*ks, "HSET", "p:" ~ i.to!string, "t", i % 2 ? "b" : "a", "v", f32(i, i * 0.5f));
        }
        run(*ks, "HSET", "p:bad", "v", "xyz"); // wrong blob size: not a document
        auto q = f32(1, 1);
        // the 2 nearest (L2: squared distance), in indexing order, score first
        run(*ks, "FT.SEARCH", "uv", "*=>[KNN 2 @v $q]", "PARAMS", "2", "q", q, "RETURN", "1",
                "__v_score", "DIALECT", "2").expect.to.equal(
                "*5\r\n:2\r\n$3\r\np:1\r\n*2\r\n$9\r\n__v_score\r\n$4\r\n0.25\r\n"
                ~ "$3\r\np:2\r\n*2\r\n$9\r\n__v_score\r\n$1\r\n1\r\n");
        // hybrid: the filter first, then the nearest of it; SORTBY the alias
        run(*ks, "FT.SEARCH", "uv", "@t:{a}=>[KNN 2 @v $q AS d]", "PARAMS", "2", "q", q,
                "SORTBY", "d", "DESC", "NOCONTENT", "DIALECT", "2").expect.to.equal(
                "*3\r\n:2\r\n$3\r\np:0\r\n$3\r\np:2\r\n");
        // range + yielded distance
        run(*ks, "FT.SEARCH", "uv", "@v:[VECTOR_RANGE 1 $q]=>{$YIELD_DISTANCE_AS: d}", "PARAMS",
                "2", "q", q, "SORTBY", "d", "RETURN", "1", "d", "DIALECT", "2").expect.to.equal(
                "*5\r\n:2\r\n$3\r\np:1\r\n*2\r\n$1\r\nd\r\n$4\r\n0.25\r\n"
                ~ "$3\r\np:2\r\n*2\r\n$1\r\nd\r\n$1\r\n1\r\n");
        // FLAT COSINE: every (i, i/2) shares one direction — a tie, won by the
        // first indexed; the zero vector p:0 is the farthest
        run(*ks, "FT.SEARCH", "uf", "*=>[KNN 1 @v $q]", "PARAMS", "2", "q", q, "NOCONTENT",
                "DIALECT", "2").expect.to.equal("*2\r\n:1\r\n$3\r\np:1\r\n");
        // errors
        run(*ks, "FT.SEARCH", "uv", "*=>[KNN 2 @v $q]", "PARAMS", "2", "q", "abc", "DIALECT", "2")
            .expect.to.equal("-SEARCH_QUERY_BAD Error parsing vector similarity query: query vector "
                    ~ "blob size (3) does not match index's expected size (8).\r\n");
        run(*ks, "FT.SEARCH", "uf", "*=>[KNN 2 @v $q EF_RUNTIME 5]", "PARAMS", "2", "q", q,
                "DIALECT", "2").expect.to.equal(
                "-SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)\r\n");
        // an update moves the vector; a delete takes it out
        run(*ks, "HSET", "p:5", "v", f32(1, 1));
        run(*ks, "DEL", "p:1");
        run(*ks, "FT.SEARCH", "uv", "*=>[KNN 1 @v $q]", "PARAMS", "2", "q", q, "NOCONTENT",
                "DIALECT", "2").expect.to.equal("*2\r\n:1\r\n$3\r\np:5\r\n");
    }

    @("ft.text")
    unittest
    {
        // F2: TEXT fields — BM25STD scores to the last bit, stem expansion,
        // weights, phrases, FT.EXPLAIN (values pinned against redis:8; the
        // wire contract lives in test/conformance/ft_text_diff.py)
        hooks();
        auto ks = &db0();
        scope (exit)
        {
            run(*ks, "FT.DROPINDEX", "ut");
            ks.clear();
        }
        run(*ks, "FT.CREATE", "ut", "PREFIX", "1", "q:", "SCHEMA", "t", "TEXT", "u", "TEXT",
                "WEIGHT", "2").expect.to.equal("+OK\r\n");
        run(*ks, "HSET", "q:1", "t", "hello world, the running dogs", "u", "hello");
        run(*ks, "HSET", "q:2", "t", "hello hello there");
        run(*ks, "HSET", "q:3", "t", "nothing here", "u", "worlds apart");
        run(*ks, "FT.SEARCH", "ut", "hello", "WITHSCORES", "NOCONTENT").expect.to.equal(
                "*5\r\n:2\r\n$3\r\nq:2\r\n$18\r\n0.7700059546629228\r\n"
                ~ "$3\r\nq:1\r\n$18\r\n0.6959669185804949\r\n");
        // "worlds" -> worlds | +world | world: q:3 by both forms, q:1 by "world"
        run(*ks, "FT.SEARCH", "ut", "worlds", "WITHSCORES", "NOCONTENT").expect.to.equal(
                "*5\r\n:2\r\n$3\r\nq:3\r\n$17\r\n2.126512475870976\r\n"
                ~ "$3\r\nq:1\r\n$18\r\n0.8781843295249644\r\n");
        run(*ks, "FT.SEARCH", "ut", "worlds", "VERBATIM", "WITHSCORES", "NOCONTENT")
            .expect.to.equal("*3\r\n:1\r\n$3\r\nq:3\r\n$18\r\n1.2483281463460116\r\n");
        // a stopword alone matches nothing; phrases keep word order
        run(*ks, "FT.SEARCH", "ut", "the", "NOCONTENT").expect.to.equal("*1\r\n:0\r\n");
        run(*ks, "FT.SEARCH", "ut", "\"running dogs\"", "NOCONTENT")
            .expect.to.equal("*2\r\n:1\r\n$3\r\nq:1\r\n");
        run(*ks, "FT.SEARCH", "ut", "\"dogs running\"", "NOCONTENT")
            .expect.to.equal("*1\r\n:0\r\n");
        run(*ks, "FT.EXPLAIN", "ut", "hello -worlds").expect.to.equal(
                "$146\r\nINTERSECT {\n  UNION {\n    hello\n    +hello(expanded)\n  }\n"
                ~ "  NOT{\n    UNION {\n      worlds\n      +world(expanded)\n      world(expanded)\n    }\n  }\n}\n\r\n");
        // maintenance: a delete leaves the statistics of the live documents
        run(*ks, "DEL", "q:2");
        run(*ks, "FT.SEARCH", "ut", "hello", "WITHSCORES", "NOCONTENT").expect.to.equal(
                "*3\r\n:1\r\n$3\r\nq:1\r\n$17\r\n1.089231294979177\r\n");
    }

    @("ft.aggregate")
    unittest
    {
        // F4: FT.AGGREGATE — the pull pipeline's reply `total`, the rows an
        // evaluation error lets through, the expression language's
        // precedences and number format, GROUPBY / SORTBY / LIMIT, cursors
        // (values pinned against redis:8; the wire contract lives in
        // test/conformance/ft_agg_diff.py)
        hooks();
        auto ks = &db0();
        scope (exit)
        {
            run(*ks, "FT.DROPINDEX", "ua");
            ks.clear();
        }
        run(*ks, "FT.CREATE", "ua", "PREFIX", "1", "e:", "SCHEMA", "t", "TEXT", "n", "NUMERIC",
                "SORTABLE", "g", "TAG", "SORTABLE").expect.to.equal("+OK\r\n");
        foreach (i, g; ["x", "y", "x", "y", "x", "y", "x", "z"])
        {
            import std.conv : to;

            if (i == 6) // e:7 has no n
                run(*ks, "HSET", "e:7", "t", "a", "g", g);
            else
                run(*ks, "HSET", "e:" ~ (i + 1).to!string, "t", i == 3 ? "5" : "a",
                        "n", (i + 1).to!string, "g", g);
        }
        string row(string k, string v)
        {
            import std.conv : to;

            return "*2\r\n$" ~ k.length.to!string ~ "\r\n" ~ k ~ "\r\n$"
                ~ v.length.to!string ~ "\r\n" ~ v ~ "\r\n";
        }
        // the sorter takes everything (total 8), MAX keeps 3
        run(*ks, "FT.AGGREGATE", "ua", "*", "SORTBY", "2", "@n", "DESC", "MAX", "3")
            .expect.to.equal("*4\r\n:8\r\n" ~ row("n", "8") ~ row("n", "6") ~ row("n", "5"));
        // a FILTER un-counts what it drops; e:7 (no n) ends the rows
        run(*ks, "FT.AGGREGATE", "ua", "*", "FILTER", "@n > 2").expect.to.equal(
                "*5\r\n:1\r\n" ~ row("n", "3") ~ row("n", "4") ~ row("n", "5") ~ row("n", "6"));
        // ...but behind a LOAD (it buffers) the error is the whole reply
        run(*ks, "FT.AGGREGATE", "ua", "*", "APPLY", "@n", "AS", "m", "LOAD", "1", "@t")
            .expect.to.equal("-SEARCH_VALUE_NOT_FOUND Could not find the value for a "
                    ~ "parameter name, consider using EXISTS if applicable for n\r\n");
        run(*ks, "FT.AGGREGATE", "ua", "*", "LIMIT", "3", "2")
            .expect.to.equal("*3\r\n:4\r\n*0\r\n*0\r\n");
        run(*ks, "FT.AGGREGATE", "ua", "*", "GROUPBY", "1", "@g", "REDUCE", "COUNT", "0", "AS",
                "c", "SORTBY", "2", "@g", "ASC").expect.to.equal("*4\r\n:3\r\n"
                ~ "*4\r\n$1\r\ng\r\n$1\r\nx\r\n$1\r\nc\r\n$1\r\n4\r\n"
                ~ "*4\r\n$1\r\ng\r\n$1\r\ny\r\n$1\r\nc\r\n$1\r\n3\r\n"
                ~ "*4\r\n$1\r\ng\r\n$1\r\nz\r\n$1\r\nc\r\n$1\r\n1\r\n");
        // the expression language: precedences, signed literals, formats
        run(*ks, "FT.AGGREGATE", "ua", "*", "APPLY", "2 + 3 * 4", "AS", "x", "APPLY", "1/3",
                "AS", "y", "APPLY", "!!3", "AS", "z", "LIMIT", "0", "1").expect.to.equal(
                "*2\r\n:1\r\n*6\r\n$1\r\nx\r\n$2\r\n14\r\n$1\r\ny\r\n$14\r\n"
                ~ "0.333333333333\r\n$1\r\nz\r\n$1\r\n3\r\n");
        run(*ks, "FT.AGGREGATE", "ua", "*", "APPLY", "1+2", "AS", "x").expect.to.equal(
                "-SEARCH_EXPR Syntax error at offset 1 near '+2'\r\n");
        // a cursor: pages of 3, then 0
        auto c1 = run(*ks, "FT.AGGREGATE", "ua", "*", "SORTBY", "2", "@n", "ASC", "MAX", "5",
                "WITHCURSOR", "COUNT", "3");
        import std.algorithm.searching : startsWith;
        import std.string : lastIndexOf;

        c1.startsWith("*2\r\n*4\r\n:8\r\n").expect.to.equal(true);
        auto idAt = c1.lastIndexOf(':');
        auto id = c1[idAt + 1 .. $ - 2];
        run(*ks, "FT.CURSOR", "READ", "ua", id).expect.to.equal(
                "*2\r\n*3\r\n:0\r\n" ~ row("n", "4") ~ row("n", "5") ~ ":0\r\n");
        run(*ks, "FT.CURSOR", "READ", "ua", id).expect.to.equal(
                "-Cursor not found, id: " ~ id ~ "\r\n");
    }

    @("ft.rewrite_and_dd")
    unittest
    {
        import dreads.ftindex : ftDumpDefs;

        hooks();
        auto ks = &db0();
        scope (exit)
            ks.clear();
        run(*ks, "FT.CREATE", "uw", "PREFIX", "1", "w:", "SCHEMA", "t", "TAG");
        ByteBuffer b;
        ftDumpDefs(b);
        (cast(string) b.data).expect.to.equal(respCmd("FT.CREATE", "uw", "PREFIX", "1",
                "w:", "SCHEMA", "t", "TAG"));
        b.release();
        run(*ks, "HSET", "w:1", "t", "x");
        run(*ks, "HSET", "v:1", "t", "x");
        run(*ks, "FT.DROPINDEX", "uw", "DD").expect.to.equal("+OK\r\n");
        run(*ks, "EXISTS", "w:1").expect.to.equal(":0\r\n");
        run(*ks, "EXISTS", "v:1").expect.to.equal(":1\r\n");
        run(*ks, "FT.INFO", "uw").expect.to.equal("-SEARCH_INDEX_NOT_FOUND Index not found: uw\r\n");
    }

    @("ft.geo")
    unittest
    {
        // F3: GEO radius queries (stored cell centers), GEOFILTER, the value
        // grammar's failures, ismissing(), SORTBY on a GEO field
        hooks();
        auto ks = &db0();
        scope (exit)
        {
            run(*ks, "FT.DROPINDEX", "ug");
            ks.clear();
        }
        run(*ks, "FT.CREATE", "ug", "PREFIX", "1", "g:", "SCHEMA", "loc", "GEO", "INDEXMISSING",
                "SORTABLE", "t", "TAG").expect.to.equal("+OK\r\n");
        run(*ks, "HSET", "g:1", "loc", "2.35,48.85", "t", "a");
        run(*ks, "HSET", "g:2", "loc", "13.4 52.52", "t", "b");
        run(*ks, "HSET", "g:3", "loc", "-0.12, 51.5", "t", "c");
        run(*ks, "HSET", "g:4", "loc", "200,10", "t", "d"); // out of range: not indexed
        run(*ks, "HSET", "g:5", "t", "e"); // no loc
        run(*ks, "FT.SEARCH", "ug", "@loc:[2.35 48.85 500 km]", "NOCONTENT").expect.to.equal(
                "*3\r\n:2\r\n$3\r\ng:1\r\n$3\r\ng:3\r\n");
        run(*ks, "FT.SEARCH", "ug", "@loc:[2.35 48.85 500 mi]", "NOCONTENT").expect.to.equal(
                "*3\r\n:2\r\n$3\r\ng:1\r\n$3\r\ng:3\r\n");
        run(*ks, "FT.SEARCH", "ug", "*", "GEOFILTER", "loc", "13.4", "52.52", "1000", "km",
                "NOCONTENT").expect.to.equal("*4\r\n:3\r\n$3\r\ng:1\r\n$3\r\ng:2\r\n$3\r\ng:3\r\n");
        run(*ks, "FT.SEARCH", "ug", "@loc:[2.35 48.85 0 km]").expect.to.equal(
                "-SEARCH_SYNTAX Invalid GeoFilter radius\r\n");
        run(*ks, "FT.SEARCH", "ug", "@loc:[2.35 48.85 5 xx]").expect.to.equal(
                "-SEARCH_SYNTAX Invalid GeoFilter unit\r\n");
        run(*ks, "FT.SEARCH", "ug", "*", "GEOFILTER", "loc", "1", "2", "3", "xx").expect.to.equal(
                "-SEARCH_PARSE_ARGS Unknown distance unit xx\r\n");
        run(*ks, "FT.SEARCH", "ug", "ismissing(@loc)", "NOCONTENT", "DIALECT", "2").expect.to.equal(
                "*2\r\n:1\r\n$3\r\ng:5\r\n");
        run(*ks, "FT.SEARCH", "ug", "*", "SORTBY", "loc", "NOCONTENT").expect.to.equal(
                "*5\r\n:4\r\n$3\r\ng:3\r\n$3\r\ng:2\r\n$3\r\ng:1\r\n$3\r\ng:5\r\n");
        run(*ks, "FT.EXPLAIN", "ug", "@loc:[2.35 48.85 500 KM]").expect.to.equal(
                "$47\r\nGEO loc:{2.350000,48.850000 --> 500.000000 km}\n\r\n");
    }

    @("ft.geoshape")
    unittest
    {
        // F3: GEOSHAPE FLAT / SPHERICAL, WKT, the four predicates, failures
        // that keep the document indexed
        hooks();
        auto ks = &db0();
        scope (exit)
        {
            run(*ks, "FT.DROPINDEX", "us");
            run(*ks, "FT.DROPINDEX", "up");
            ks.clear();
        }
        run(*ks, "FT.CREATE", "us", "PREFIX", "1", "s:", "SCHEMA", "g", "GEOSHAPE", "FLAT")
            .expect.to.equal("+OK\r\n");
        run(*ks, "FT.CREATE", "up", "PREFIX", "1", "s:", "SCHEMA", "g", "GEOSHAPE")
            .expect.to.equal("+OK\r\n");
        run(*ks, "HSET", "s:1", "g", "POINT (1 1)");
        run(*ks, "HSET", "s:2", "g", "POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0), (1 1, 2 1, 2 2, 1 2, 1 1))");
        run(*ks, "HSET", "s:3", "g", "POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))");
        run(*ks, "HSET", "s:4", "g", "LINESTRING (0 0, 1 1)"); // a failure, still a document
        run(*ks, "HSET", "s:5", "g", "POINT (0 76)");
        immutable big = "POLYGON ((-1 -1, 5 -1, 5 5, -1 5, -1 -1))";
        run(*ks, "FT.SEARCH", "us", "*", "NOCONTENT").expect.to.contain(":5\r\n");
        run(*ks, "FT.SEARCH", "us", "@g:[WITHIN $p]", "PARAMS", "2", "p", big, "NOCONTENT", "DIALECT",
                "3").expect.to.equal("*4\r\n:3\r\n$3\r\ns:1\r\n$3\r\ns:2\r\n$3\r\ns:3\r\n");
        run(*ks, "FT.SEARCH", "us", "@g:[CONTAINS $p]", "PARAMS", "2", "p", "POINT (1.5 1.5)",
                "NOCONTENT", "DIALECT", "3").expect.to.equal("*2\r\n:1\r\n$3\r\ns:3\r\n");
        run(*ks, "FT.SEARCH", "us", "@g:[INTERSECTS $p]", "PARAMS", "2", "p", "POINT (1 1)",
                "NOCONTENT", "DIALECT", "3").expect.to.equal(
                "*4\r\n:3\r\n$3\r\ns:1\r\n$3\r\ns:2\r\n$3\r\ns:3\r\n");
        run(*ks, "FT.SEARCH", "us", "@g:[DISJOINT $p]", "PARAMS", "2", "p", "POINT (1 1)",
                "NOCONTENT", "DIALECT", "3").expect.to.equal("*2\r\n:1\r\n$3\r\ns:5\r\n");
        // great-circle edges bulge poleward: (0, 76) is inside on the sphere only
        immutable band = "POLYGON ((-60 60, 60 60, 60 70, -60 70, -60 60))";
        run(*ks, "FT.SEARCH", "up", "@g:[WITHIN $p]", "PARAMS", "2", "p", band, "NOCONTENT",
                "DIALECT", "3").expect.to.equal("*2\r\n:1\r\n$3\r\ns:5\r\n");
        run(*ks, "FT.SEARCH", "us", "@g:[WITHIN $p]", "PARAMS", "2", "p", band, "NOCONTENT",
                "DIALECT", "3").expect.to.equal("*1\r\n:0\r\n");
        run(*ks, "FT.SEARCH", "us", "@g:[WITHIN $p]", "PARAMS", "2", "p",
                "POLYGON ((0 0, 1 1, 0 1, 1 0, 0 0))", "DIALECT", "3").expect.to.equal(
                "-SEARCH_VALUE_BAD Error querying geoshape index: invalid geometry: Geometry has wrong orientation\r\n");
        run(*ks, "FT.EXPLAIN", "us", "@g:[CONTAINS $p]", "PARAMS", "2", "p", "POINT (1 1)",
                "DIALECT", "3").expect.to.equal("$24\r\nGEOSHAPE{1 POINT (1 1)}\n\r\n");
    }
}

@("FT.HYBRID: RRF / LINEAR fusion, yields, LOAD, GROUPBY (redis:8 replies)")
unittest
{
    import std.regex : regex, replaceAll;

    hooks();
    auto ks = &db0();
    scope (exit)
    {
        run(*ks, "FT.DROPINDEX", "hy");
        ks.clear();
    }
    string vec(float x, float y)
    {
        float[2] v = [x, y];
        return (cast(immutable(char)*) v.ptr)[0 .. 8].idup;
    }
    // (execution_time is a measurement: dropped before comparing)
    string h(string[] a...)
    {
        return run(*ks, "FT.HYBRID" ~ a).replaceAll(regex(`\+execution_time\r\n\$\d+\r\n[0-9.e+-]+\r\n`), "");
    }

    run(*ks, "FT.CREATE", "hy", "PREFIX", "1", "u:", "SCHEMA", "t", "TEXT", "g", "TAG", "v", "VECTOR",
            "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2").expect.to.equal("+OK\r\n");
    run(*ks, "HSET", "u:1", "t", "red shoe", "g", "a", "v", vec(0, 0));
    run(*ks, "HSET", "u:2", "t", "blue shoe", "g", "b", "v", vec(1, 0));
    run(*ks, "HSET", "u:3", "t", "red car", "g", "a", "v", vec(0, 1));
    run(*ks, "HSET", "u:4", "t", "green", "g", "b", "v", vec(3, 3));
    immutable q = vec(0.9, 0.1);
    h("hy", "SEARCH", "shoe", "VSIM", "@v", "$q", "PARAMS", "2", "q", q).expect.to.equal(
            "*8\r\n+total_results\r\n:4\r\n+results\r\n*4\r\n"
            ~ "*4\r\n$5\r\n__key\r\n$3\r\nu:1\r\n$7\r\n__score\r\n$14\r\n0.032522474881\r\n"
            ~ "*4\r\n$5\r\n__key\r\n$3\r\nu:2\r\n$7\r\n__score\r\n$14\r\n0.032522474881\r\n"
            ~ "*4\r\n$5\r\n__key\r\n$3\r\nu:3\r\n$7\r\n__score\r\n$14\r\n0.015873015873\r\n"
            ~ "*4\r\n$5\r\n__key\r\n$3\r\nu:4\r\n$7\r\n__score\r\n$8\r\n0.015625\r\n+warnings\r\n*0\r\n");
    h("hy", "SEARCH", "red", "YIELD_SCORE_AS", "ts", "VSIM", "@v", "$q", "KNN", "2", "K", "2",
            "YIELD_SCORE_AS", "vs", "COMBINE", "LINEAR", "4", "ALPHA", "0.5", "BETA", "0.5", "LOAD", "1", "@g",
            "PARAMS", "2", "q", q).expect.to.equal("*8\r\n+total_results\r\n:3\r\n+results\r\n*3\r\n"
            ~ "*6\r\n$2\r\nts\r\n$14\r\n0.654875249692\r\n$1\r\ng\r\n$1\r\na\r\n$2\r\nvs\r\n$14\r\n0.549450569604\r\n"
            ~ "*4\r\n$1\r\ng\r\n$1\r\nb\r\n$2\r\nvs\r\n$14\r\n0.980392151921\r\n"
            ~ "*4\r\n$2\r\nts\r\n$14\r\n0.654875249692\r\n$1\r\ng\r\n$1\r\na\r\n+warnings\r\n*0\r\n");
    h("hy", "SEARCH", "shoe", "VSIM", "@v", "$q", "COMBINE", "RRF", "2", "CONSTANT", "1", "GROUPBY", "1", "@g",
            "REDUCE", "COUNT", "0", "AS", "c", "SORTBY", "2", "@g", "ASC", "PARAMS", "2", "q", q).expect.to.equal(
            "*8\r\n+total_results\r\n:2\r\n+results\r\n*2\r\n*4\r\n$1\r\ng\r\n$1\r\na\r\n$1\r\nc\r\n$1\r\n2\r\n"
            ~ "*4\r\n$1\r\ng\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\n2\r\n+warnings\r\n*0\r\n");
    h("hy", "SEARCH", "shoe", "VSIM", "@v", "$q", "KNN", "2", "K", "0", "PARAMS", "2", "q", q)
        .expect.to.equal("-SEARCH_SYNTAX Invalid K value\r\n");
}

@("FT.ALTER and aliases (redis:8 replies)")
unittest
{
    hooks();
    auto ks = &db0();
    scope (exit)
    {
        run(*ks, "FT.DROPINDEX", "ia");
        run(*ks, "FT.DROPINDEX", "ib");
        ks.clear();
    }
    run(*ks, "FT.CREATE", "ia", "PREFIX", "1", "a:", "SCHEMA", "t", "TEXT").expect.to.equal("+OK\r\n");
    run(*ks, "FT.CREATE", "ib", "PREFIX", "1", "b:", "SCHEMA", "t", "TEXT").expect.to.equal("+OK\r\n");
    run(*ks, "HSET", "a:1", "t", "hello", "n", "5", "g", "x");
    run(*ks, "HSET", "a:2", "t", "world", "n", "7");
    run(*ks, "FT.ALTER", "ia", "SCHEMA", "ADD", "n", "NUMERIC", "g", "TAG").expect.to.equal("+OK\r\n");
    run(*ks, "FT.SEARCH", "ia", "@n:[6 10]", "NOCONTENT").expect.to.equal("*2\r\n:1\r\n$3\r\na:2\r\n");
    run(*ks, "FT.ALTER", "ia", "SKIPINITIALSCAN", "SCHEMA", "ADD", "m", "NUMERIC").expect.to.equal("+OK\r\n");
    run(*ks, "FT.ALTER", "ia", "SCHEMA", "ADD", "t", "TEXT")
        .expect.to.equal("-SEARCH_QUERY_BAD Duplicate field in schema - t\r\n");
    run(*ks, "FT.ALTER", "ia", "FOO", "ADD", "x", "TEXT").expect.to.equal("-ALTER must be followed by SCHEMA\r\n");
    run(*ks, "FT.ALTER", "ia", "SCHEMA", "FOO", "x", "TEXT").expect.to.equal("-Unknown action passed to ALTER SCHEMA\r\n");
    run(*ks, "FT.ALTER", "ia", "SCHEMA", "ADD", "x", "BOGUS")
        .expect.to.equal("-SEARCH_PARSE_ARGS Invalid field type for field `x`\r\n");
    run(*ks, "FT.ALIASADD", "z1", "ia").expect.to.equal("+OK\r\n");
    run(*ks, "FT.ALIASADD", "z2", "ia").expect.to.equal("+OK\r\n");
    run(*ks, "FT.ALIASADD", "z1", "ia").expect.to.equal("-SEARCH_INDEX_EXISTS Alias already exists\r\n");
    run(*ks, "FT.ALIASADD", "ib", "ia")
        .expect.to.equal("-SEARCH_ALIAS_CONFLICT Alias conflicts with an existing index name\r\n");
    run(*ks, "FT.ALIASADD", "z3", "z1")
        .expect.to.equal("-SEARCH_INDEX_NOT_FOUND Unknown index name (or name is an alias itself)\r\n");
    run(*ks, "FT.ALIASLIST", "ia").expect.to.equal("*2\r\n$2\r\nz1\r\n$2\r\nz2\r\n");
    run(*ks, "FT.SEARCH", "z1", "@n:[6 10]", "NOCONTENT").expect.to.equal("*2\r\n:1\r\n$3\r\na:2\r\n");
    run(*ks, "FT.ALIASUPDATE", "z1", "ib").expect.to.equal("+OK\r\n");
    run(*ks, "FT.ALIASLIST", "ib").expect.to.equal("*1\r\n$2\r\nz1\r\n");
    run(*ks, "FT.ALIASDEL", "ia").expect.to.equal("-SEARCH_INDEX_NOT_FOUND Alias does not belong to provided spec\r\n");
    run(*ks, "FT.ALIASDEL", "z2").expect.to.equal("+OK\r\n");
    run(*ks, "FT.ALIASDEL", "z2").expect.to.equal("-Alias does not exist\r\n");
    run(*ks, "FT.DROPINDEX", "z1").expect.to.equal("+OK\r\n"); // (drops ib)
    run(*ks, "FT._LIST").expect.to.equal("*1\r\n+ia\r\n");
}

@("FT.TAGVALS, FT.DICT*, FT.SYN*, FT.SPELLCHECK, FT.SUG* (redis:8 replies)")
unittest
{
    hooks();
    auto ks = &db0();
    scope (exit)
    {
        run(*ks, "FT.DROPINDEX", "it");
        run(*ks, "FT.DICTDEL", "dx", "helo", "hallo");
        run(*ks, "FT.DICTDEL", "dy", "help");
        ks.clear();
    }
    run(*ks, "FT.CREATE", "it", "PREFIX", "1", "d:", "SCHEMA", "t", "TEXT", "u", "TEXT", "g", "TAG")
        .expect.to.equal("+OK\r\n");
    run(*ks, "HSET", "d:1", "t", "hello world", "u", "running", "g", "Foo,bar");
    run(*ks, "HSET", "d:2", "t", "help me hello", "u", "runs", "g", "baz,FOO");
    run(*ks, "HSET", "d:3", "t", "hello there jello", "g", "  spaced  , x");
    run(*ks, "HSET", "d:4", "t", "yellow");
    run(*ks, "FT.TAGVALS", "it", "g").expect.to.equal(
            "*5\r\n$3\r\nbar\r\n$3\r\nbaz\r\n$3\r\nfoo\r\n$6\r\nspaced\r\n$1\r\nx\r\n");
    run(*ks, "FT.TAGVALS", "it", "t").expect.to.equal("-SEARCH_ATTR_BAD Not a tag field\r\n");
    run(*ks, "FT.DICTADD", "dx", "helo", "hallo", "helo").expect.to.equal(":2\r\n");
    run(*ks, "FT.DICTADD", "dy", "help").expect.to.equal(":1\r\n");
    run(*ks, "FT.DICTDUMP", "dx").expect.to.equal("*2\r\n$5\r\nhallo\r\n$4\r\nhelo\r\n");
    run(*ks, "FT.SPELLCHECK", "it", "helo").expect.to.equal(
            "*1\r\n*3\r\n+TERM\r\n$4\r\nhelo\r\n*2\r\n*2\r\n$4\r\n0.75\r\n$5\r\nhello\r\n*2\r\n$4\r\n0.25\r\n$4\r\nhelp\r\n");
    run(*ks, "FT.SPELLCHECK", "it", "helo", "TERMS", "INCLUDE", "dx", "TERMS", "EXCLUDE", "dy").expect.to.equal(
            "*1\r\n*3\r\n+TERM\r\n$4\r\nhelo\r\n*3\r\n*2\r\n$4\r\n0.75\r\n$5\r\nhello\r\n*2\r\n$4\r\n0.25\r\n$4\r\nhelp\r\n"
            ~ "*2\r\n$1\r\n0\r\n$4\r\nhelo\r\n");
    run(*ks, "FT.SPELLCHECK", "it", "helo", "TERMS", "EXCLUDE", "dx").expect.to.equal("*0\r\n");
    run(*ks, "FT.SPELLCHECK", "it", "helo", "DISTANCE", "5")
        .expect.to.equal("-bad distance given, distance must be a natural number between 1 to 4\r\n");
    run(*ks, "FT.SYNUPDATE", "it", "g1", "hello", "hi").expect.to.equal("+OK\r\n");
    run(*ks, "FT.EXPLAIN", "it", "hi").expect.to.equal(
            "$47\r\nUNION {\n  hi\n  ~g1(expanded)\n  +hi(expanded)\n}\n\r\n");
    run(*ks, "FT.SEARCH", "it", "hi", "NOCONTENT").expect.to.contain(":3\r\n");
    run(*ks, "FT.SYNADD", "it", "x", "y").expect.to.equal("-No longer supported, use FT.SYNUPDATE\r\n");
    run(*ks, "FT.SUGADD", "ac", "hello", "1").expect.to.equal(":1\r\n");
    run(*ks, "FT.SUGADD", "ac", "help", "2").expect.to.equal(":2\r\n");
    run(*ks, "FT.SUGADD", "ac", "hello", "3", "INCR").expect.to.equal(":2\r\n");
    run(*ks, "FT.SUGADD", "ac", "hello world", "1", "PAYLOAD", "pl").expect.to.equal(":3\r\n");
    run(*ks, "FT.SUGGET", "ac", "HEL", "WITHSCORES", "WITHPAYLOADS").expect.to.equal(
            "*9\r\n$5\r\nhello\r\n$17\r\n2.309401035308838\r\n$-1\r\n$4\r\nhelp\r\n$18\r\n1.4142135381698608\r\n$-1\r\n"
            ~ "$11\r\nhello world\r\n$18\r\n0.3333333432674408\r\n$2\r\npl\r\n");
    run(*ks, "FT.SUGGET", "ac", "hep", "FUZZY", "WITHSCORES", "MAX", "1")
        .expect.to.equal("*2\r\n$5\r\nhello\r\n$19\r\n0.31254345178604126\r\n");
    run(*ks, "TYPE", "ac").expect.to.equal("+trietype0\r\n");
    run(*ks, "FT.SUGDEL", "ac", "help").expect.to.equal(":1\r\n");
    run(*ks, "FT.SUGLEN", "ac").expect.to.equal(":2\r\n");
    run(*ks, "FT.SUGADD", "ac", "x", "nan?").expect.to.equal("-ERR invalid score\r\n");
}

@("FT.CONFIG, legacy FT.ADD/GET/MGET/DEL/DROP, FT.PROFILE shape (redis:8 replies)")
unittest
{
    hooks();
    auto ks = &db0();
    scope (exit)
    {
        run(*ks, "FT.DROPINDEX", "il");
        run(*ks, "FT.CONFIG", "SET", "TIMEOUT", "500");
        ks.clear();
    }
    run(*ks, "FT.CONFIG", "GET", "TIMEOUT").expect.to.equal("*1\r\n*2\r\n+TIMEOUT\r\n$3\r\n500\r\n");
    run(*ks, "FT.CONFIG", "SET", "TIMEOUT", "600").expect.to.equal("+OK\r\n");
    run(*ks, "FT.CONFIG", "GET", "timeout").expect.to.equal("*1\r\n*2\r\n+TIMEOUT\r\n$3\r\n600\r\n");
    run(*ks, "FT.CONFIG", "SET", "NOPE", "1").expect.to.equal("-SEARCH_OPTION_INVALID Invalid option\r\n");
    run(*ks, "FT.CONFIG", "SET", "EXTLOAD", "x").expect.to.equal("-SEARCH_OPTION_BAD Not modifiable at runtime\r\n");
    run(*ks, "FT.CONFIG", "SET", "MINPREFIX", "x")
        .expect.to.equal("-SEARCH_PARSE_ARGS Could not convert argument to expected type\r\n");
    run(*ks, "FT.CONFIG", "SET", "DEFAULT_DIALECT", "5")
        .expect.to.equal("-SEARCH_VALUE_BAD Default dialect version cannot be higher than 4\r\n");
    run(*ks, "FT.CONFIG", "HELP", "TIMEOUT").expect.to.equal(
            "*1\r\n*5\r\n+TIMEOUT\r\n+Description\r\n+Query (search) timeout\r\n+Value\r\n$3\r\n600\r\n");
    run(*ks, "FT.CREATE", "il", "PREFIX", "1", "d:", "SCHEMA", "t", "TEXT", "n", "NUMERIC").expect.to.equal("+OK\r\n");
    run(*ks, "HSET", "d:1", "t", "hello", "n", "1");
    run(*ks, "FT.ADD", "il", "d:2", "0.5", "PAYLOAD", "pp", "FIELDS", "t", "world").expect.to.equal("+OK\r\n");
    run(*ks, "FT.ADD", "il", "d:1", "1.0", "FIELDS", "t", "x")
        .expect.to.equal("-SEARCH_DOCUMENT_EXISTS Document already exists\r\n");
    run(*ks, "FT.ADD", "il", "d:3", "2", "FIELDS", "t", "x")
        .expect.to.equal("-SEARCH_ADD_ARGS Score must be between 0 and 1\r\n");
    run(*ks, "HGETALL", "d:2").expect.to.equal(
            "*6\r\n$1\r\nt\r\n$5\r\nworld\r\n$7\r\n__score\r\n$3\r\n0.5\r\n$9\r\n__payload\r\n$2\r\npp\r\n");
    run(*ks, "FT.GET", "il", "d:2").expect.to.equal("*2\r\n$1\r\nt\r\n$5\r\nworld\r\n");
    run(*ks, "FT.MGET", "il", "d:1", "d:9").expect.to.equal("*2\r\n*4\r\n$1\r\nt\r\n$5\r\nhello\r\n$1\r\nn\r\n$1\r\n1\r\n$-1\r\n");
    run(*ks, "FT.DEL", "il", "d:1").expect.to.equal(":1\r\n");
    run(*ks, "EXISTS", "d:1").expect.to.equal(":0\r\n");
    auto p = run(*ks, "FT.PROFILE", "il", "SEARCH", "QUERY", "world", "NOCONTENT");
    p.expect.to.startWith("*2\r\n*2\r\n:1\r\n$3\r\nd:2\r\n*4\r\n+Shards\r\n*1\r\n*16\r\n+Total profile time\r\n");
    p.expect.to.contain("+Iterators profile\r\n*10\r\n+Type\r\n+TEXT\r\n+Term\r\n$5\r\nworld\r\n");
    run(*ks, "FT.PROFILE", "il", "FOO", "QUERY", "x").expect.to.equal("-No `SEARCH`, `AGGREGATE`, or `HYBRID` provided\r\n");
    run(*ks, "FT.DROP", "il").expect.to.equal("+OK\r\n");
    run(*ks, "EXISTS", "d:2").expect.to.equal(":0\r\n");
    run(*ks, "FT.CREATE", "il", "SCHEMA", "t", "TEXT").expect.to.equal("+OK\r\n"); // (for the scope exit)
}
