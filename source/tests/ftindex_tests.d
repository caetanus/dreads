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
}
