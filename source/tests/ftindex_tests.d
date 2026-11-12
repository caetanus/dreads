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
        // FLUSHDB empties the index, keeps the definition
        run(*ks, "FLUSHDB");
        run(*ks, "FT.SEARCH", "ut", "*", "NOCONTENT").expect.to.equal("*1\r\n:0\r\n");
        run(*ks, "FT._LIST").expect.to.equal("*1\r\n+ut\r\n"); // simple strings, as on the wire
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
