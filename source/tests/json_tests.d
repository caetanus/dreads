module tests.json_tests;

// RedisJSON (F6: json.d, jpath.d, jsonops.d) and FT.CREATE ON JSON
// (ftjson.d). Every expected reply below is what a stock redis:8 answered to
// the same command (black box); the wire contract at large lives in
// test/conformance/json_diff.py and ft_json_diff.py.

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
        flushPendingNotify();
        return (cast(string) o.data).idup;
    }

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
}

@("JSON: paths, edits, numbers, merge, errors (redis:8 replies)")
unittest
{
    auto ks = &db0();
    scope (exit)
        ks.clear();
    run(*ks, "JSON.SET", "j", "$", `{"a":[1,2.5,"x"],"o":{"k":null,"n":7},"s":"hi"}`).expect.to.equal("+OK\r\n");
    run(*ks, "JSON.GET", "j", "$..n").expect.to.equal("$3\r\n[7]\r\n");
    run(*ks, "JSON.GET", "j", ".o").expect.to.equal("$16\r\n{\"k\":null,\"n\":7}\r\n");
    run(*ks, "JSON.GET", "j", "INDENT", "  ", "NEWLINE", "\\n", "$.o")
        .expect.to.equal("$40\r\n[\\n  {\\n    \"k\":null,\\n    \"n\":7\\n  }\\n]\r\n");
    run(*ks, "JSON.ARRAPPEND", "j", "$.a", "3", `{"z":1}`).expect.to.equal("*1\r\n:5\r\n");
    run(*ks, "JSON.ARRINDEX", "j", "$.a", `"x"`).expect.to.equal("*1\r\n:2\r\n");
    run(*ks, "JSON.ARRPOP", "j", "$.a").expect.to.equal("*1\r\n$7\r\n{\"z\":1}\r\n");
    run(*ks, "JSON.NUMINCRBY", "j", "$..n", "1.5").expect.to.equal("$5\r\n[8.5]\r\n");
    run(*ks, "JSON.NUMMULTBY", "j", "$.o.n", "2").expect.to.equal("$6\r\n[17.0]\r\n");
    run(*ks, "JSON.NUMINCRBY", "j", "$.s", "1").expect.to.equal("$6\r\n[null]\r\n");
    run(*ks, "JSON.STRAPPEND", "j", "$.s", `"!"`).expect.to.equal("*1\r\n:3\r\n");
    run(*ks, "JSON.TYPE", "j", "$.o.k").expect.to.equal("*1\r\n$4\r\nnull\r\n");
    run(*ks, "JSON.OBJKEYS", "j", "$.o").expect.to.equal("*1\r\n*2\r\n$1\r\nk\r\n$1\r\nn\r\n");
    run(*ks, "JSON.TOGGLE", "j", "$.o.k").expect.to.equal("*1\r\n$-1\r\n");
    run(*ks, "JSON.MERGE", "j", "$", `{"o":{"k":true,"n":null},"new":[]}`).expect.to.equal("+OK\r\n");
    run(*ks, "JSON.GET", "j").expect.to.equal(
            "$53\r\n{\"a\":[1,2.5,\"x\",3],\"o\":{\"k\":true},\"s\":\"hi!\",\"new\":[]}\r\n");
    run(*ks, "JSON.DEL", "j", "$.a[0,1]").expect.to.equal(":2\r\n");
    run(*ks, "JSON.GET", "j", "$.a").expect.to.equal("$9\r\n[[\"x\",3]]\r\n");
    run(*ks, "JSON.SET", "j", "$.nope.deep", "1").expect.to.equal("$-1\r\n");
    run(*ks, "JSON.SET", "j", "$[", "1").expect.to.equal("-Error occurred at position 2, Error at position 2: "
            ~ "expected one of the following: '<string>[,<string>,...]', '<number>', ['start:end:steps'], '*'\r\n");
    run(*ks, "JSON.SET", "f", "$", "[1.5,2,3]", "FPHA", "FP16").expect.to.equal("+OK\r\n");
    run(*ks, "JSON.GET", "f").expect.to.equal("$13\r\n[1.5,2.0,3.0]\r\n");
    run(*ks, "JSON.NUMINCRBY", "f", "$[0]", "0.1").expect.to.equal("$13\r\n[1.599609375]\r\n");
    run(*ks, "JSON.SET", "bad", "$", `{"a":1,}`).expect.to.equal("-trailing comma at line 1 column 8\r\n");
    run(*ks, "JSON.MGET", "j", "f", "$.s").expect.to.equal("*2\r\n$7\r\n[\"hi!\"]\r\n$2\r\n[]\r\n");
    run(*ks, "JSON.STRLEN", "j", "$.s").expect.to.equal("*1\r\n:3\r\n");
    run(*ks, "JSON.CLEAR", "j", "$").expect.to.equal(":1\r\n");
    run(*ks, "JSON.GET", "j").expect.to.equal("$2\r\n{}\r\n");
    run(*ks, "TYPE", "j").expect.to.equal("+ReJSON-RL\r\n");
    run(*ks, "JSON.FORGET", "j").expect.to.equal(":1\r\n");
    run(*ks, "EXISTS", "j").expect.to.equal(":0\r\n");
}

@("FT ON JSON: arrays, nulls, SORTABLE values, refused documents, re-indexing")
unittest
{
    hooks();
    auto ks = &db0();
    scope (exit)
    {
        run(*ks, "FT.DROPINDEX", "jx");
        ks.clear();
    }
    run(*ks, "FT.CREATE", "jx", "ON", "JSON", "PREFIX", "1", "d:", "SCHEMA", "$.t", "AS", "t", "TEXT",
            "SORTABLE", "$.p", "AS", "p", "NUMERIC", "SORTABLE", "$.g", "AS", "g", "TAG").expect.to.equal("+OK\r\n");
    run(*ks, "JSON.SET", "d:1", "$", `{"t":"hello world","p":3.0,"g":["a","b"]}`);
    run(*ks, "JSON.SET", "d:2", "$", `{"t":["zed","x"],"p":[5,7],"g":"a"}`);
    run(*ks, "JSON.SET", "d:3", "$", `{"t":"Apple","p":null,"g":"c"}`);
    run(*ks, "JSON.SET", "d:4", "$", `{"t":"bad","p":"nan"}`); // refused: a string for NUMERIC
    // dialect 2: a SORTABLE scalar is its sortable value (3.0 -> 3), an array its text
    run(*ks, "FT.SEARCH", "jx", "@g:{a}", "RETURN", "2", "t", "p", "DIALECT", "2").expect.to.equal(
            "*5\r\n:2\r\n$3\r\nd:1\r\n*4\r\n$1\r\nt\r\n$11\r\nhello world\r\n$1\r\np\r\n$1\r\n3\r\n"
            ~ "$3\r\nd:2\r\n*4\r\n$1\r\nt\r\n$11\r\n[\"zed\",\"x\"]\r\n$1\r\np\r\n$5\r\n[5,7]\r\n");
    // a SORTABLE array orders before plain strings, by its first element (UNF)
    run(*ks, "FT.SEARCH", "jx", "*", "SORTBY", "t", "WITHSORTKEYS", "NOCONTENT").expect.to.equal(
            "*7\r\n:3\r\n$3\r\nd:2\r\n$4\r\n$zed\r\n$3\r\nd:3\r\n$6\r\n$Apple\r\n$3\r\nd:1\r\n$12\r\n$hello world\r\n");
    run(*ks, "FT.SEARCH", "jx", "*", "SORTBY", "p", "WITHSORTKEYS", "RETURN", "1", "p").expect.to.equal(
            "*10\r\n:3\r\n$3\r\nd:1\r\n$2\r\n#3\r\n*2\r\n$1\r\np\r\n$1\r\n3\r\n$3\r\nd:2\r\n$2\r\n#5\r\n"
            ~ "*2\r\n$1\r\np\r\n$1\r\n5\r\n$3\r\nd:3\r\n$-1\r\n*0\r\n");
    run(*ks, "FT.SEARCH", "jx", "*", "RETURN", "2", "p", "g", "DIALECT", "3").expect.to.equal(
            "*7\r\n:3\r\n$3\r\nd:3\r\n*2\r\n$1\r\ng\r\n$5\r\n[\"c\"]\r\n"
            ~ "$3\r\nd:1\r\n*4\r\n$1\r\np\r\n$1\r\n3\r\n$1\r\ng\r\n$11\r\n[[\"a\",\"b\"]]\r\n"
            ~ "$3\r\nd:2\r\n*4\r\n$1\r\np\r\n$7\r\n[[5,7]]\r\n$1\r\ng\r\n$5\r\n[\"a\"]\r\n");
    // LOAD reads the array's text: a string against numbers
    run(*ks, "FT.AGGREGATE", "jx", "*", "LOAD", "1", "@p", "SORTBY", "2", "@p", "ASC")
        .expect.to.equal("-Error converting string\r\n");
    run(*ks, "FT.AGGREGATE", "jx", "*", "SORTBY", "2", "@t", "ASC").expect.to.equal(
            "*4\r\n:3\r\n*2\r\n$1\r\nt\r\n$3\r\nzed\r\n*2\r\n$1\r\nt\r\n$5\r\nApple\r\n"
            ~ "*2\r\n$1\r\nt\r\n$11\r\nhello world\r\n");
    // a JSON write re-indexes the document
    run(*ks, "JSON.SET", "d:2", "$.g", `"z"`).expect.to.equal("+OK\r\n");
    run(*ks, "FT.SEARCH", "jx", "@g:{a}", "NOCONTENT").expect.to.equal("*2\r\n:1\r\n$3\r\nd:1\r\n");
}
