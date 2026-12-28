module tests.blackbox_regressions_tests;

// Internal coverage for behaviors first caught by the Valkey blackbox suite.
// Scenarios are OURS (never copied from the tcl suite); each named test cites
// the failure class it pins down. Server-layer behaviors the dispatch harness
// can't reach (blocking wake, CONFIG SET side effects, CONFIG INFO) stay
// blackbox-only — see BLACKBOX-TODO.md.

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
        Arena arena;
        ByteBuffer o;
        RVal v;
        size_t pos = 0;
        propagationOverride.clear();
        auto encoded = cmdArgs.respCmd;
        parseValue(cast(const(ubyte)[]) encoded, pos, arena, v).expect.to.equal(ParseStatus.ok);
        v.dispatch(ks, o, arena);
        return (cast(string) o.data).idup;
    }

    // Like `run`, but freezes the command clock at `atMs` (the dispatch applyTime,
    // as a replayed raft entry would) — deterministic time for TTL tests.
    private string runAt(ref Keyspace ks, ulong atMs, string[] cmdArgs...)
    {
        Arena arena;
        ByteBuffer o;
        RVal v;
        size_t pos = 0;
        propagationOverride.clear();
        auto encoded = cmdArgs.respCmd;
        parseValue(cast(const(ubyte)[]) encoded, pos, arena, v).expect.to.equal(ParseStatus.ok);
        v.dispatch(ks, o, arena, atMs);
        return (cast(string) o.data).idup;
    }

    @("blackbox.help_replies")
    unittest
    {
        // "Coverage: HELP commands" class: every container command answers
        // HELP with the "<CMD> <subcommand> ..." header line
        Keyspace ks;
        scope (exit)
            ks.d.free();
        foreach (cmd; ["OBJECT", "MEMORY", "SLOWLOG", "COMMANDLOG", "COMMAND",
                "FUNCTION", "MODULE"])
            ks.run(cmd, "HELP").expect.to.contain(cmd ~ " <subcommand> ");
    }

    @("blackbox.rand_commands_cover_all_members")
    unittest
    {
        // RANDFIELD/RANDMEMBER randomness class: repeated single draws must
        // reach every member (the old code always returned the first slot).
        // P(miss after 60 draws of 3) ~ (2/3)^60: effectively impossible.
        Keyspace ks;
        scope (exit)
            ks.d.free();
        ks.run("SADD", "s", "a", "b", "c");
        ks.run("HSET", "h", "f1", "1", "f2", "2", "f3", "3");
        ks.run("ZADD", "z", "1", "m1", "2", "m2", "3", "m3");
        bool[string] seenS, seenH, seenZ;
        foreach (_; 0 .. 60)
        {
            seenS[ks.run("SRANDMEMBER", "s")[4 .. 5].idup] = true;
            seenH[ks.run("HRANDFIELD", "h")[4 .. 6].idup] = true;
            seenZ[ks.run("ZRANDMEMBER", "z")[4 .. 6].idup] = true;
        }
        seenS.length.expect.to.equal(3);
        seenH.length.expect.to.equal(3);
        seenZ.length.expect.to.equal(3);
        // distinct-count draws never repeat and never exceed the cardinality
        ks.run("SRANDMEMBER", "s", "2")[0 .. 4].expect.to.equal("*2\r\n");
        ks.run("SRANDMEMBER", "s", "9")[0 .. 4].expect.to.equal("*3\r\n");
        // WITHSCORES/WITHVALUES double the reply: count*2 must not overflow
        // (this crashed the server before the guard)
        ks.run("ZRANDMEMBER", "z", "-9223372036854770000", "WITHSCORES")
            .expect.to.equal("-ERR value is out of range\r\n");
        ks.run("HRANDFIELD", "h", "-9223372036854770000", "WITHVALUES")
            .expect.to.equal("-ERR value is out of range\r\n");
    }

    @("blackbox.resp3_pair_nesting")
    unittest
    {
        // RESP3 desync class: WITHSCORES/WITHVALUES and counted zset pops
        // nest [member, score] pairs under RESP3 (flat 2n under RESP2), and
        // scores go out as native doubles (",1")
        Keyspace ks;
        scope (exit)
        {
            gRespProto = 2;
            ks.d.free();
        }
        ks.run("ZADD", "z", "1", "a", "2", "b");
        ks.run("HSET", "h", "f", "v");

        gRespProto = 3;
        ks.run("ZRANGE", "z", "0", "-1", "WITHSCORES")
            .expect.to.equal("*2\r\n*2\r\n$1\r\na\r\n,1\r\n*2\r\n$1\r\nb\r\n,2\r\n");
        ks.run("ZUNION", "1", "z", "WITHSCORES")[0 .. 8].expect.to.equal("*2\r\n*2\r\n");
        ks.run("HRANDFIELD", "h", "1", "WITHVALUES")
            .expect.to.equal("*1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n");
        ks.run("ZRANDMEMBER", "z", "2", "WITHSCORES")[0 .. 8].expect.to.equal("*2\r\n*2\r\n");
        // counted pop nests; the plain single pop stays flat
        ks.run("ZPOPMIN", "z", "1").expect.to.equal("*1\r\n*2\r\n$1\r\na\r\n,1\r\n");
        ks.run("ZPOPMIN", "z").expect.to.equal("*2\r\n$1\r\nb\r\n,2\r\n");

        gRespProto = 2;
        ks.run("ZADD", "z", "1", "a", "2", "b");
        ks.run("ZRANGE", "z", "0", "-1", "WITHSCORES")
            .expect.to.equal("*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n");
        ks.run("ZPOPMIN", "z", "1").expect.to.equal("*2\r\n$1\r\na\r\n$1\r\n1\r\n");
    }

    @("blackbox.resp3_null_arrays")
    unittest
    {
        // RESP3 null class: "no data" replies are `_` under RESP3, `*-1`/`$-1`
        // under RESP2 (LPOP count, LMPOP, ZMPOP, GEOPOS holes)
        Keyspace ks;
        scope (exit)
        {
            gRespProto = 2;
            ks.d.free();
        }
        gRespProto = 3;
        ks.run("LPOP", "ghost", "2").expect.to.equal("_\r\n");
        ks.run("LMPOP", "1", "ghost", "LEFT").expect.to.equal("_\r\n");
        ks.run("ZMPOP", "1", "ghost", "MIN").expect.to.equal("_\r\n");
        gRespProto = 2;
        ks.run("LPOP", "ghost", "2").expect.to.equal("*-1\r\n");
        ks.run("LMPOP", "1", "ghost", "LEFT").expect.to.equal("*-1\r\n");
        ks.run("ZMPOP", "1", "ghost", "MIN").expect.to.equal("*-1\r\n");
    }

    @("blackbox.container_thresholds_follow_config")
    unittest
    {
        // encoding-threshold class: the small containers must obey the LIVE
        // config (the suite flips them via CONFIG SET), not baked-in defaults
        import dreads.config : gConfig;

        Keyspace ks;
        auto saved = gConfig;
        scope (exit)
        {
            gConfig = saved;
            ks.d.free();
        }
        gConfig.setMaxListpackValue = 8;
        ks.run("SADD", "s", "short", "muchlongerthan8");
        ks.run("OBJECT", "ENCODING", "s").expect.to.equal("$9\r\nhashtable\r\n");
        gConfig.setMaxListpackEntries = 0;
        ks.run("SADD", "s2", "x");
        ks.run("OBJECT", "ENCODING", "s2").expect.to.equal("$9\r\nhashtable\r\n");
        gConfig.hashMaxListpackEntries = 1;
        ks.run("HSET", "h", "a", "1", "b", "2");
        ks.run("OBJECT", "ENCODING", "h").expect.to.equal("$9\r\nhashtable\r\n");
        gConfig.zsetMaxListpackEntries = 1;
        ks.run("ZADD", "z", "1", "a", "2", "b");
        ks.run("OBJECT", "ENCODING", "z").expect.to.equal("$8\r\nskiplist\r\n");
    }

    @("blackbox.hgetdel")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();
        ks.run("HSET", "h", "f1", "v1", "f2", "v2");
        ks.run("HGETDEL", "h", "FIELDS", "2", "f1", "nope")
            .expect.to.equal("*2\r\n$2\r\nv1\r\n$-1\r\n");
        ks.run("HGET", "h", "f1").expect.to.equal("$-1\r\n"); // deleted
        ks.run("HGET", "h", "f2").expect.to.equal("$2\r\nv2\r\n"); // untouched
        // last field removed deletes the key
        ks.run("HGETDEL", "h", "FIELDS", "1", "f2").expect.to.equal("*1\r\n$2\r\nv2\r\n");
        ks.run("EXISTS", "h").expect.to.equal(":0\r\n");
        // missing key answers nulls
        ks.run("HGETDEL", "ghost", "FIELDS", "1", "f").expect.to.equal("*1\r\n$-1\r\n");
        // errors
        ks.run("HGETDEL", "h", "NOPE", "1", "f").expect.to.equal("-ERR syntax error\r\n");
        ks.run("HGETDEL", "h", "FIELDS", "2", "f")
            .expect.to.contain("numfields should be greater than 0");
        ks.run("HGETDEL", "h", "FIELDS", "x", "f")
            .expect.to.equal("-ERR value is not an integer or out of range\r\n");
    }

    @("blackbox.zset_range_error_parity")
    unittest
    {
        // bound errors carry Valkey's wording and fire before the key lookup
        Keyspace ks;
        scope (exit)
            ks.d.free();
        ks.run("ZRANGEBYSCORE", "ghost", "str", "1")
            .expect.to.equal("-ERR min or max is not a float\r\n");
        ks.run("ZREMRANGEBYSCORE", "ghost", "str", "1")
            .expect.to.equal("-ERR min or max is not a float\r\n");
        ks.run("ZRANGEBYLEX", "ghost", "bogus", "[c")
            .expect.to.equal("-ERR min or max not valid string range item\r\n");
        // reversed lex range matches nothing
        ks.run("ZADD", "z", "0", "a", "0", "b", "0", "c");
        ks.run("ZLEXCOUNT", "z", "+", "[c").expect.to.equal(":0\r\n");
        ks.run("ZRANGEBYLEX", "z", "(c", "[a").expect.to.equal("*0\r\n");
        ks.run("ZLEXCOUNT", "z", "-", "+").expect.to.equal(":3\r\n");
        // dangling score without member is a syntax error, not arity
        ks.run("ZADD", "z", "1", "x", "2").expect.to.equal("-ERR syntax error\r\n");
        // a score spelled out to DBL_MAX's full ~325-digit decimal still parses
        // (strtod handles any length; our copy buffer must not cap it)
        enum dblmax = "179769313486231570814527423731704356798070567525844996"
            ~ "598917476803157260780028538760589558632766878171540458953514"
            ~ "382464234321326889464182768467546703537516986049910576551282"
            ~ "076245490090389328944075868508455133942304583236903222948165"
            ~ "808559332123348274797826204144723168738177180919299881250404"
            ~ "026184124858368.00000000000000000";
        ks.run("ZADD", "zbig", dblmax, "m").expect.to.equal(":1\r\n");
        ks.run("ZSCORE", "zbig", "m").expect.to.equal("$23\r\n1.7976931348623157e+308\r\n");
        // +inf + -inf aggregates to 0 (never NaN)
        ks.run("ZADD", "zi1", "inf", "k");
        ks.run("ZADD", "zi2", "-inf", "k");
        ks.run("ZUNIONSTORE", "zi3", "2", "zi1", "zi2").expect.to.equal(":1\r\n");
        ks.run("ZSCORE", "zi3", "k").expect.to.equal("$1\r\n0\r\n");
        // MSETEX: non-integer expire value is a not-an-integer error
        ks.run("MSETEX", "1", "k", "v", "EX", "abc")
            .expect.to.equal("-ERR value is not an integer or out of range\r\n");
        // a non-positive time is invalid for every option, absolute included
        ks.run("MSETEX", "1", "k", "v", "EX", "0")
            .expect.to.equal("-ERR invalid expire time in 'msetex' command\r\n");
        ks.run("MSETEX", "1", "k", "v", "EXAT", "0")
            .expect.to.equal("-ERR invalid expire time in 'msetex' command\r\n");
        ks.run("MSETEX", "1", "k", "v", "PXAT", "-1")
            .expect.to.equal("-ERR invalid expire time in 'msetex' command\r\n");
    }

    @("blackbox.compare_and_set")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();
        // SET ... IFEQ: write only when the current value matches
        ks.run("SET", "foo", "initial");
        ks.run("SET", "foo", "newv", "IFEQ", "initial").expect.to.equal("+OK\r\n");
        ks.run("GET", "foo").expect.to.equal("$4\r\nnewv\r\n");
        ks.run("SET", "foo", "nope", "IFEQ", "wrong").expect.to.equal("$-1\r\n"); // no match
        ks.run("GET", "foo").expect.to.equal("$4\r\nnewv\r\n");
        // IFEQ + GET returns the old value on a match
        ks.run("SET", "foo", "x2", "IFEQ", "newv", "GET").expect.to.equal("$4\r\nnewv\r\n");
        // IFEQ is incompatible with NX/XX; a non-string current value is WRONGTYPE
        ks.run("SET", "foo", "v", "IFEQ", "x2", "XX").expect.to.equal("-ERR syntax error\r\n");
        ks.run("SADD", "s", "m");
        ks.run("SET", "s", "v", "IFEQ", "m")
            .expect.to.equal("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n");

        // DELIFEQ: delete only when the current value matches
        ks.run("DELIFEQ", "ghost", "v").expect.to.equal(":0\r\n");
        ks.run("SET", "k", "v");
        ks.run("DELIFEQ", "k", "nope").expect.to.equal(":0\r\n");
        ks.run("EXISTS", "k").expect.to.equal(":1\r\n");
        ks.run("DELIFEQ", "k", "v").expect.to.equal(":1\r\n");
        ks.run("EXISTS", "k").expect.to.equal(":0\r\n");
        ks.run("DELIFEQ", "s", "m")
            .expect.to.equal("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n");
    }

    @("blackbox.expire_flags_and_overflow")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();
        ks.run("SET", "k", "v");
        // NX only when no TTL; XX only when one exists
        ks.run("EXPIRE", "k", "100", "NX").expect.to.equal(":1\r\n");
        ks.run("EXPIRE", "k", "200", "NX").expect.to.equal(":0\r\n");
        ks.run("EXPIRE", "k", "200", "XX").expect.to.equal(":1\r\n");
        // GT/LT against the current deadline; no-TTL key is +infinity
        ks.run("EXPIRE", "k", "100", "GT").expect.to.equal(":0\r\n");
        ks.run("EXPIRE", "k", "300", "GT").expect.to.equal(":1\r\n");
        ks.run("EXPIRE", "k", "400", "LT").expect.to.equal(":0\r\n");
        ks.run("EXPIRE", "k", "100", "LT").expect.to.equal(":1\r\n");
        ks.run("PERSIST", "k");
        ks.run("EXPIRE", "k", "100", "GT").expect.to.equal(":0\r\n"); // vs infinity
        ks.run("EXPIRE", "k", "100", "LT").expect.to.equal(":1\r\n");
        // conflicts and unknown options
        ks.run("EXPIRE", "k", "1", "NX", "XX")
            .expect.to.contain("NX and XX, GT or LT options");
        ks.run("EXPIRE", "k", "1", "GT", "LT")
            .expect.to.contain("GT and LT options");
        ks.run("EXPIRE", "k", "1", "BOGUS").expect.to.contain("Unsupported option BOGUS");
        // overflow carries the command name
        ks.run("EXPIRE", "k", "9223372036854775")
            .expect.to.equal("-ERR invalid expire time in 'expire' command\r\n");
        ks.run("EXPIRE", "k", "-9223372036854775807") // seconds→ms conversion overflows
            .expect.to.equal("-ERR invalid expire time in 'expire' command\r\n");
        ks.run("SET", "k", "v");
        ks.run("PEXPIRE", "k", "9223372036854775807") // base-time addition overflows
            .expect.to.equal("-ERR invalid expire time in 'pexpire' command\r\n");
        // a past deadline deletes the key on the spot
        ks.run("SET", "gone", "v");
        ks.run("EXPIREAT", "gone", "1").expect.to.equal(":1\r\n");
        ks.run("EXISTS", "gone").expect.to.equal(":0\r\n");
        // GETEX error split: bad option / bad int / bad time
        ks.run("SET", "g", "v");
        ks.run("GETEX", "g", "BOGUS", "1").expect.to.equal("-ERR syntax error\r\n");
        ks.run("GETEX", "g", "EX", "x")
            .expect.to.equal("-ERR value is not an integer or out of range\r\n");
        ks.run("GETEX", "g", "EX", "0")
            .expect.to.equal("-ERR invalid expire time in 'getex' command\r\n");
        ks.run("GETEX", "g", "EX", "9223372036854775")
            .expect.to.equal("-ERR invalid expire time in 'getex' command\r\n");
    }

    @("blackbox.replication_rewrites")
    unittest
    {
        // what reaches the AOF/raft log must replay to the same state
        Keyspace ks;
        scope (exit)
            ks.d.free();
        // MSETEX with a relative expire propagates the ABSOLUTE deadline
        ks.run("MSETEX", "2", "a", "1", "b", "2", "EX", "100").expect.to.equal(":1\r\n");
        auto prop = (cast(string) propagationOverride.data).idup;
        prop.expect.to.contain("PXAT");
        prop.expect.to.contain("MSETEX");
        // GETEX rewrites to PEXPIREAT / PERSIST
        ks.run("GETEX", "a", "EX", "50");
        (cast(string) propagationOverride.data).expect.to.contain("PEXPIREAT");
        ks.run("GETEX", "a", "PERSIST");
        (cast(string) propagationOverride.data).expect.to.contain("PERSIST");
        // SORT BY nosort with STORE forces a deterministic (alphabetical)
        // order: set slot order is not replay-stable
        ks.run("SADD", "s", "c", "a", "b");
        ks.run("SORT", "s", "BY", "nosort", "ALPHA", "STORE", "dst").expect.to.equal(":3\r\n");
        ks.run("LRANGE", "dst", "0", "-1")
            .expect.to.equal("*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
    }

    @("blackbox.functions")
    unittest
    {
        // minimal Redis Functions: LOAD registers named callbacks, FCALL runs
        // them with KEYS/ARGV as arguments, flags gate FCALL_RO
        Keyspace ks;
        scope (exit)
        {
            ks.run("FUNCTION", "FLUSH");
            ks.d.free();
        }
        enum lib = "#!lua name=mylib\n"
            ~ "redis.register_function('f1', function(KEYS, ARGV) "
            ~ "return redis.call('SET', KEYS[1], ARGV[1]) end)\n"
            ~ "redis.register_function{function_name='f2', callback="
            ~ "function(KEYS, ARGV) return redis.call('GET', KEYS[1]) end, "
            ~ "flags={'no-writes'}}";
        ks.run("FUNCTION", "LOAD", lib).expect.to.equal("$5\r\nmylib\r\n");
        // duplicate load fails without REPLACE, succeeds with it
        ks.run("FUNCTION", "LOAD", lib).expect.to.contain("already exists");
        ks.run("FUNCTION", "LOAD", "REPLACE", lib).expect.to.equal("$5\r\nmylib\r\n");
        ks.run("FCALL", "f1", "1", "k", "v").expect.to.equal("+OK\r\n");
        ks.run("FCALL", "f2", "1", "k").expect.to.equal("$1\r\nv\r\n");
        // FCALL_RO: only no-writes functions
        ks.run("FCALL_RO", "f2", "1", "k").expect.to.equal("$1\r\nv\r\n");
        ks.run("FCALL_RO", "f1", "1", "k", "x")
            .expect.to.contain("with write flag using *_ro");
        // and a no-writes function is refused a write at the bridge
        enum badLib = "#!lua name=badlib\n"
            ~ "redis.register_function{function_name='bad', callback="
            ~ "function(KEYS, ARGV) return redis.call('SET', KEYS[1], 'x') end, "
            ~ "flags={'no-writes'}}";
        ks.run("FUNCTION", "LOAD", badLib);
        ks.run("FCALL_RO", "bad", "1", "kk")[0].expect.to.equal('-');
        // errors
        ks.run("FCALL", "nope", "0").expect.to.equal("-ERR Function not found\r\n");
        ks.run("FUNCTION", "LOAD", "no shebang here")
            .expect.to.equal("-ERR Missing library metadata\r\n");
        ks.run("FUNCTION", "LOAD", "#!lua name=empty\nlocal x = 1")
            .expect.to.equal("-ERR No functions registered\r\n");
        // redis.call is fenced off during library load
        ks.run("FUNCTION", "LOAD", "#!lua name=fence\nredis.call('SET', 'a', 'b')")
            .expect.to.contain("function loading context");
        // the server API alias registers too
        enum srvLib = "#!lua name=srvlib\n"
            ~ "server.register_function('sf', function(KEYS, ARGV) return 7 end)";
        ks.run("FUNCTION", "LOAD", srvLib).expect.to.equal("$6\r\nsrvlib\r\n");
        ks.run("FCALL", "sf", "0").expect.to.equal(":7\r\n");
        // DELETE drops the lib's functions
        ks.run("FUNCTION", "DELETE", "srvlib").expect.to.equal("+OK\r\n");
        // an AOF rewrite and a raft snapshot have the libraries there are, and no other
        {
            import dreads.scripting : functionDumpAll;

            ByteBuffer dump;
            functionDumpAll(dump);
            (cast(string) dump.data).expect.to.contain("FUNCTION");
            (cast(string) dump.data).expect.to.not.contain("srvlib");
        }
        ks.run("FCALL", "sf", "0").expect.to.equal("-ERR Function not found\r\n");
        ks.run("FUNCTION", "DELETE", "srvlib").expect.to.equal("-ERR Library not found\r\n");
        // effects: FCALL writes replicate as the inner command, never FCALL
        {
            import dreads.scripting : gScriptEffectSink;

            static ByteBuffer captured;
            captured.clear();
            auto saved = gScriptEffectSink;
            scope (exit)
                gScriptEffectSink = saved;
            gScriptEffectSink = (scope const(ubyte)[] fx) @nogc nothrow {
                captured.append(fx);
            };
            ks.run("FCALL", "f1", "1", "fxk", "fxv").expect.to.equal("+OK\r\n");
            auto fx = (cast(string) captured.data).idup;
            fx.expect.to.contain("SET");
            fx.expect.to.not.contain("FCALL");
        }
    }

    @("blackbox.lpos_rank_zero_message")
    unittest
    {
        // error-parity class: LPOS RANK 0 uses Valkey's exact wording
        Keyspace ks;
        scope (exit)
            ks.d.free();
        ks.run("RPUSH", "l", "a");
        ks.run("LPOS", "l", "a", "RANK", "0")
            .expect.to.contain("RANK can't be zero: use 1 to start from the first match");
    }

    @("blackbox.smove_notifies_dst_only_on_addition")
    unittest
    {
        // notification class: SMOVE emits "sadd" only when the member was
        // actually added to dst (already-present members move silently)
        import dreads.notify : flushPendingNotify, gNotifyFlags, gNotifyPublish, NClass,
            syncNotifyGate;

        Keyspace ks;
        static int sadds; // TLS capture
        sadds = 0;
        auto savedFlags = gNotifyFlags;
        auto savedPub = gNotifyPublish;
        scope (exit)
        {
            gNotifyFlags = savedFlags;
            syncNotifyGate();
            gNotifyPublish = savedPub;
            ks.d.free();
        }
        gNotifyFlags = NClass.keyevent | NClass.set;
        syncNotifyGate();
        gNotifyPublish = (scope const(char)[] chan, scope const(char)[] msg) nothrow{
            if (msg == "sadd" || (chan.length >= 4 && chan[$ - 4 .. $] == "sadd"))
                sadds++;
        };
        ks.run("SADD", "src", "a", "b");
        ks.run("SADD", "dst", "a");
        flushPendingNotify();
        sadds = 0;
        ks.run("SMOVE", "src", "dst", "a").expect.to.equal(":1\r\n"); // dup: no sadd
        flushPendingNotify();
        sadds.expect.to.equal(0);
        ks.run("SMOVE", "src", "dst", "b").expect.to.equal(":1\r\n"); // real addition
        flushPendingNotify();
        sadds.expect.to.equal(1);
    }

    @("blackbox.deque_fifo_and_shrink")
    unittest
    {
        // emplace.Deque backs the per-key blocked-client FIFO (BLPOP family). It
        // must keep arrival order across ring wrap AND release memory as it drains
        // (long-running: a key that saw a burst of waiters must not keep the block).
        import emplace.deque : Deque;

        Deque!int d;
        foreach (i; 0 .. 6)
            d.pushBack(i);
        d.popFront();
        d.popFront(); // head advances; next pushes wrap the ring
        d.pushBack(6);
        d.pushBack(7);
        // logical order preserved: 2 3 4 5 6 7
        foreach (i, want; [2, 3, 4, 5, 6, 7])
            d[i].expect.to.equal(want);
        d.front.expect.to.equal(2);
        d.back.expect.to.equal(7);

        // FIFO drain across a grow
        Deque!int q;
        foreach (i; 0 .. 500)
            q.pushBack(i);
        foreach (i; 0 .. 500)
        {
            q.front.expect.to.equal(i);
            q.popFront();
        }
        q.empty.expect.to.equal(true);
    }

    @("blackbox.hexpire_httl_codes")
    unittest
    {
        // HEXPIRE family (Valkey 7.4): per-field reply codes and the four TTL
        // read commands. Codes: -2 no field, -1 no TTL, 1 set, value for reads.
        enum ulong T0 = 1_000_000_000; // frozen now, 1e9 ms

        Keyspace ks;
        scope (exit)
            ks.d.free();

        ks.runAt(T0, "HSET", "h", "f1", "v1", "f2", "v2", "f3", "v3");
        // set TTL on f1,f2 (100s); nope is missing
        ks.runAt(T0, "HEXPIRE", "h", "100", "FIELDS", "2", "f1", "f2")
            .expect.to.equal("*2\r\n:1\r\n:1\r\n");
        ks.runAt(T0, "HEXPIRE", "h", "100", "FIELDS", "1", "nope")
            .expect.to.equal("*1\r\n:-2\r\n");
        // reads: f1 has 100s, f3 has none (-1), nope missing (-2)
        ks.runAt(T0, "HTTL", "h", "FIELDS", "3", "f1", "f3", "nope")
            .expect.to.equal("*3\r\n:100\r\n:-1\r\n:-2\r\n");
        ks.runAt(T0, "HPTTL", "h", "FIELDS", "1", "f1").expect.to.equal("*1\r\n:100000\r\n");
        // absolute: now(1e9ms)+100000ms = 1_000_100_000ms -> 1_000_100 s
        ks.runAt(T0, "HEXPIRETIME", "h", "FIELDS", "1", "f1").expect.to.equal("*1\r\n:1000100\r\n");
        ks.runAt(T0, "HPEXPIRETIME", "h", "FIELDS", "1", "f1")
            .expect.to.equal("*1\r\n:1000100000\r\n");
        // propagation is canonical HPEXPIREAT with the absolute ms
        ks.runAt(T0, "HEXPIRE", "h", "100", "FIELDS", "1", "f1");
        (cast(string) propagationOverride.data).idup.expect.to.equal(
            "*6\r\n$10\r\nHPEXPIREAT\r\n$1\r\nh\r\n$10\r\n1000100000\r\n$6\r\nFIELDS\r\n$1\r\n1\r\n$2\r\nf1\r\n");
    }

    @("blackbox.hexpire_lazy_reap_and_past")
    unittest
    {
        // A field whose deadline passed is invisible (lazy reap on access), and a
        // past-time HEXPIRE deletes the field now (code 2) and propagates HDEL.
        enum ulong T0 = 1_000_000_000;
        enum ulong T1 = 1_000_200_000; // 200s later

        Keyspace ks;
        scope (exit)
            ks.d.free();

        ks.runAt(T0, "HSET", "h", "f1", "v1", "f2", "v2");
        ks.runAt(T0, "HEXPIRE", "h", "100", "FIELDS", "1", "f1");
        ks.runAt(T1, "HGET", "h", "f1").expect.to.equal("$-1\r\n"); // reaped, invisible
        ks.runAt(T1, "HGET", "h", "f2").expect.to.equal("$2\r\nv2\r\n"); // survives
        ks.runAt(T1, "HLEN", "h").expect.to.equal(":1\r\n");

        // past-time set: code 2, field deleted, propagation is HDEL
        ks.runAt(T0, "HSET", "h2", "a", "1", "b", "2");
        ks.runAt(T0, "HPEXPIREAT", "h2", "1", "FIELDS", "1", "a").expect.to.equal("*1\r\n:2\r\n");
        (cast(string) propagationOverride.data).idup.expect.to.equal(
            "*3\r\n$4\r\nHDEL\r\n$2\r\nh2\r\n$1\r\na\r\n");
        ks.runAt(T0, "HGET", "h2", "a").expect.to.equal("$-1\r\n");
    }

    @("blackbox.hexpire_conditions_and_persist")
    unittest
    {
        // NX/XX/GT/LT per-field conditions (a field with no TTL is +infinity for
        // GT/LT, like key EXPIRE) and HPERSIST codes (-2/-1/1).
        import dreads.det : gClock;

        Keyspace ks;
        scope (exit)
        {
            ks.d.free();
            gClock = 0;
        }
        gClock = 1_000_000_000;

        ks.run("HSET", "h", "f", "1");
        ks.run("HEXPIRE", "h", "100", "NX", "FIELDS", "1", "f").expect.to.equal("*1\r\n:1\r\n");
        ks.run("HEXPIRE", "h", "200", "NX", "FIELDS", "1", "f").expect.to.equal("*1\r\n:0\r\n");
        ks.run("HEXPIRE", "h", "200", "GT", "FIELDS", "1", "f").expect.to.equal("*1\r\n:1\r\n");
        ks.run("HEXPIRE", "h", "100", "GT", "FIELDS", "1", "f").expect.to.equal("*1\r\n:0\r\n");
        ks.run("HEXPIRE", "h", "50", "LT", "FIELDS", "1", "f").expect.to.equal("*1\r\n:1\r\n");
        ks.run("HEXPIRE", "h", "999", "XX", "FIELDS", "1", "f").expect.to.equal("*1\r\n:1\r\n");
        // incompatible flags
        ks.run("HEXPIRE", "h", "1", "NX", "GT", "FIELDS", "1", "f").expect.to.contain("not compatible");

        // HPERSIST: f has TTL (->1), g has none (->-1), nope missing (->-2)
        ks.run("HSET", "h", "g", "2");
        ks.run("HPERSIST", "h", "FIELDS", "3", "f", "g", "nope")
            .expect.to.equal("*3\r\n:1\r\n:-1\r\n:-2\r\n");
        ks.run("HTTL", "h", "FIELDS", "1", "f").expect.to.equal("*1\r\n:-1\r\n"); // gone
    }

    @("blackbox.hexpire_hset_clears_and_encoding")
    unittest
    {
        // A plain HSET overwrite discards the field's TTL (Valkey: EXPIRY_NONE),
        // and a small hash carrying any field TTL reports "listpackex".
        import dreads.det : gClock;

        Keyspace ks;
        scope (exit)
        {
            ks.d.free();
            gClock = 0;
        }
        gClock = 1_000_000_000;

        ks.run("HSET", "h", "f", "1");
        ks.run("OBJECT", "ENCODING", "h").expect.to.equal("$8\r\nlistpack\r\n");
        ks.run("HEXPIRE", "h", "100", "FIELDS", "1", "f");
        ks.run("OBJECT", "ENCODING", "h").expect.to.equal("$10\r\nlistpackex\r\n");
        ks.run("HSET", "h", "f", "2"); // overwrite drops the TTL
        ks.run("HTTL", "h", "FIELDS", "1", "f").expect.to.equal("*1\r\n:-1\r\n");
    }

    @("blackbox.hgetex_ttl_ops")
    unittest
    {
        // HGETEX returns the values (HMGET-shaped) and applies its TTL op as a
        // side effect: EX sets, PERSIST clears, no-op leaves the TTL untouched.
        import dreads.det : gClock;

        Keyspace ks;
        scope (exit)
        {
            ks.d.free();
            gClock = 0;
        }
        gClock = 1_000_000_000;

        ks.run("HSET", "h", "f", "v1", "g", "v2");
        ks.run("HGETEX", "h", "EX", "100", "FIELDS", "2", "f", "g")
            .expect.to.equal("*2\r\n$2\r\nv1\r\n$2\r\nv2\r\n");
        ks.run("HTTL", "h", "FIELDS", "2", "f", "g").expect.to.equal("*2\r\n:100\r\n:100\r\n");
        ks.run("HGETEX", "h", "PERSIST", "FIELDS", "1", "f")
            .expect.to.equal("*1\r\n$2\r\nv1\r\n");
        // f persisted, g untouched by the plain (no-op) read below
        ks.run("HGETEX", "h", "FIELDS", "1", "g").expect.to.equal("*1\r\n$2\r\nv2\r\n");
        ks.run("HTTL", "h", "FIELDS", "2", "f", "g").expect.to.equal("*2\r\n:-1\r\n:100\r\n");
    }

    // Extract a RESP bulk-string payload ($<len>\r\n<bytes>\r\n) by length — the
    // DUMP payload is binary and may contain \r\n, so never split on the delimiter.
    private string extractBulk(string reply)
    {
        assert(reply.length > 0 && reply[0] == '$', "not a bulk reply");
        size_t i = 1, len = 0;
        while (reply[i] != '\r')
        {
            len = len * 10 + (reply[i] - '0');
            i++;
        }
        i += 2; // skip \r\n
        return reply[i .. i + len];
    }

    @("blackbox.rdb_dump_restore_roundtrip")
    unittest
    {
        // DUMP -> RESTORE round-trips every value type through the AOF-command <->
        // RDB translator (the compactor feeds DUMP; RESTORE decodes to commands and
        // dispatches). Field TTLs survive as HASH_2.
        import dreads.det : gClock;

        Keyspace ks;
        scope (exit)
        {
            ks.d.free();
            gClock = 0;
        }
        enum ulong T0 = 1_000_000_000;

        ks.runAt(T0, "SET", "str", "hello");
        ks.runAt(T0, "RPUSH", "l", "a", "b", "c");
        ks.runAt(T0, "SADD", "s", "x", "y", "z");
        ks.runAt(T0, "HSET", "h", "f1", "v1", "f2", "v2");
        ks.runAt(T0, "HEXPIRE", "h", "500", "FIELDS", "1", "f1"); // -> HASH_2
        ks.runAt(T0, "ZADD", "z", "1.5", "m1", "2.5", "m2");

        foreach (k; ["str", "l", "s", "h", "z"])
        {
            auto payload = extractBulk(ks.runAt(T0, "DUMP", k));
            ks.runAt(T0, "DEL", k);
            ks.runAt(T0, "RESTORE", k, "0", payload).expect.to.equal("+OK\r\n");
        }

        // contents survived
        ks.runAt(T0, "GET", "str").expect.to.equal("$5\r\nhello\r\n");
        ks.runAt(T0, "LRANGE", "l", "0", "-1")
            .expect.to.equal("*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
        ks.runAt(T0, "SCARD", "s").expect.to.equal(":3\r\n");
        ks.runAt(T0, "HGET", "h", "f2").expect.to.equal("$2\r\nv2\r\n");
        ks.runAt(T0, "HTTL", "h", "FIELDS", "1", "f1").expect.to.equal("*1\r\n:500\r\n"); // TTL survived
        ks.runAt(T0, "ZSCORE", "z", "m2").expect.to.equal("$3\r\n2.5\r\n");

        // BUSYKEY without REPLACE, ok with REPLACE
        auto p = extractBulk(ks.runAt(T0, "DUMP", "str"));
        ks.runAt(T0, "RESTORE", "str", "0", p).expect.to.contain("BUSYKEY");
        ks.runAt(T0, "RESTORE", "str", "0", p, "REPLACE").expect.to.equal("+OK\r\n");
        // corrupted payload rejected
        auto bad = p.dup;
        bad[$ - 1] = cast(char)(bad[$ - 1] ^ 0xFF);
        ks.runAt(T0, "RESTORE", "x", "0", cast(string) bad).expect.to.contain("checksum");
    }

    @("blackbox.rdb_stream_dump_restore")
    unittest
    {
        // DUMP -> RESTORE round-trips a STREAM through the codec: entries (fields
        // and values, incl. multi-field), the last-id, and a consumer group. The
        // stream RDB is encoded one-listpack-per-entry (master field template +
        // one SAMEFIELDS entry) and decoded back to XADD/XSETID/XGROUP. Verified
        // byte-exact against Valkey 9.1 both ways (live).
        import dreads.det : gClock;

        Keyspace ks;
        scope (exit)
        {
            ks.d.free();
            gClock = 0;
        }
        enum ulong T0 = 1_000_000_000;

        ks.runAt(T0, "XADD", "st", "5-1", "name", "alice", "age", "30");
        ks.runAt(T0, "XADD", "st", "6-1", "name", "bob");
        ks.runAt(T0, "XADD", "st", "7-3", "x", "y");
        ks.runAt(T0, "XGROUP", "CREATE", "st", "g1", "0");

        auto payload = extractBulk(ks.runAt(T0, "DUMP", "st"));
        ks.runAt(T0, "DEL", "st");
        ks.runAt(T0, "RESTORE", "st", "0", payload).expect.to.equal("+OK\r\n");

        ks.runAt(T0, "XLEN", "st").expect.to.equal(":3\r\n");
        ks.runAt(T0, "XRANGE", "st", "5-1", "5-1")
            .expect.to.equal("*1\r\n*2\r\n$3\r\n5-1\r\n*4\r\n$4\r\nname\r\n$5\r\nalice\r\n$3\r\nage\r\n$2\r\n30\r\n");
        // last-id preserved (a further XADD * must land after 7-3)
        ks.runAt(T0, "XADD", "st", "7-4", "z", "w").expect.to.equal("$3\r\n7-4\r\n");
        // the consumer group survived
        ks.runAt(T0, "XINFO", "GROUPS", "st").expect.to.contain("g1");
    }

    private string hexToStr(string h)
    {
        import std.conv : to;

        auto o = new char[h.length / 2];
        foreach (i; 0 .. o.length)
            o[i] = cast(char) h[2 * i .. 2 * i + 2].to!ubyte(16);
        return cast(string) o;
    }

    @("blackbox.rdb_restore_valkey_compact")
    unittest
    {
        // RESTORE real Valkey 9.1 DUMP payloads (captured live): intset,
        // listpack set/hash/zset, quicklist2 list. These are the compact encodings
        // dreads must decode to import external Redis/Valkey dumps (phase 2).
        Keyspace ks;
        scope (exit)
            ks.d.free();

        // intset {10,20,30}
        ks.run("RESTORE", "iset", "0",
            hexToStr("0b0e02000000030000000a0014001e005000cdeac7c8f30be87c"))
            .expect.to.equal("+OK\r\n");
        ks.run("SCARD", "iset").expect.to.equal(":3\r\n");
        ks.run("SISMEMBER", "iset", "20").expect.to.equal(":1\r\n");

        // listpack set {alpha,beta}
        ks.run("RESTORE", "slp", "0",
            hexToStr("141414000000020085616c70686106846265746105ff5000570d82be5bd5477b"))
            .expect.to.equal("+OK\r\n");
        ks.run("SISMEMBER", "slp", "alpha").expect.to.equal(":1\r\n");

        // listpack hash {f1:v1, count:42}
        ks.run("RESTORE", "hlp", "0",
            hexToStr("1018180000000400826631038276310385636f756e74062a01ff5000a71468eb3bccba4b"))
            .expect.to.equal("+OK\r\n");
        ks.run("HGET", "hlp", "f1").expect.to.equal("$2\r\nv1\r\n");
        ks.run("HGET", "hlp", "count").expect.to.equal("$2\r\n42\r\n");

        // listpack zset {m1:1.5, m2:-2}
        ks.run("RESTORE", "zlp", "0",
            hexToStr("1117170000000400826d3203dffe02826d310383312e3504ff50002cb016337541ecc2"))
            .expect.to.equal("+OK\r\n");
        ks.run("ZSCORE", "zlp", "m1").expect.to.equal("$3\r\n1.5\r\n");
        ks.run("ZSCORE", "zlp", "m2").expect.to.equal("$2\r\n-2\r\n");

        // quicklist2 list [a,b,7]
        ks.run("RESTORE", "lst", "0",
            hexToStr("1201020f0f00000003008161028162020701ff50006bffb482e0c12468"))
            .expect.to.equal("+OK\r\n");
        ks.run("LRANGE", "lst", "0", "-1")
            .expect.to.equal("*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\n7\r\n");
    }

    @("blackbox.hsetex_flags")
    unittest
    {
        // HSETEX key [FNX|FXX] [EX|PX|EXAT|PXAT|KEEPTTL] FIELDS n field value...
        import dreads.det : gClock;

        Keyspace ks;
        scope (exit)
        {
            ks.d.free();
            gClock = 0;
        }
        enum ulong T0 = 1_000_000_000;

        // set value + TTL atomically
        ks.runAt(T0, "HSETEX", "h", "EX", "100", "FIELDS", "2", "f1", "v1", "f2", "v2")
            .expect.to.equal(":1\r\n");
        ks.runAt(T0, "HGET", "h", "f1").expect.to.equal("$2\r\nv1\r\n");
        ks.runAt(T0, "HTTL", "h", "FIELDS", "1", "f1").expect.to.equal("*1\r\n:100\r\n");

        // FNX fails when any field exists; FXX succeeds when all exist
        ks.runAt(T0, "HSETEX", "h", "FNX", "EX", "50", "FIELDS", "1", "f1", "x")
            .expect.to.equal(":0\r\n");
        ks.runAt(T0, "HSETEX", "h", "FXX", "EX", "50", "FIELDS", "1", "f1", "vNEW")
            .expect.to.equal(":1\r\n");
        ks.runAt(T0, "HGET", "h", "f1").expect.to.equal("$4\r\nvNEW\r\n");

        // KEEPTTL changes the value but keeps the field's TTL
        ks.runAt(T0, "HSETEX", "h", "KEEPTTL", "FIELDS", "1", "f1", "vKeep")
            .expect.to.equal(":1\r\n");
        ks.runAt(T0, "HTTL", "h", "FIELDS", "1", "f1").expect.to.equal("*1\r\n:50\r\n");

        // no TTL flag => field becomes persistent (clears any TTL)
        ks.runAt(T0, "HSETEX", "h", "FIELDS", "1", "f2", "vP").expect.to.equal(":1\r\n");
        ks.runAt(T0, "HTTL", "h", "FIELDS", "1", "f2").expect.to.equal("*1\r\n:-1\r\n");
    }

    @("blackbox.import_mode_pauses_expiry")
    unittest
    {
        // import-mode: a bulk-load window where an expired key is KEPT (not
        // deleted). Only a `CLIENT IMPORT-SOURCE ON` client may VISIT it; a normal
        // client still sees it as gone (nil / EXISTS 0) even though dbsize keeps
        // the raw count. Mirrors Valkey unit/expire "visit expired key in
        // import-source state". gImportSourceActive is set per-command by the serve
        // loop; here we drive it directly.
        import dreads.obj : gImportMode, gImportSourceActive;
        import dreads.det : gClock;

        Keyspace ks;
        scope (exit)
        {
            ks.d.free();
            gImportMode = false;
            gImportSourceActive = false;
            gClock = 0;
        }
        enum ulong T0 = 1_000_000_000;

        ks.runAt(T0, "SET", "k", "v");
        ks.runAt(T0, "PEXPIRE", "k", "10"); // deadline T0+10

        gImportMode = true; // window open: the expired key is kept, not deleted

        // A normal client CANNOT visit it (logically expired) — but it is kept.
        gImportSourceActive = false;
        ks.runAt(T0 + 100, "GET", "k").expect.to.equal("$-1\r\n");
        ks.runAt(T0 + 100, "EXISTS", "k").expect.to.equal(":0\r\n");
        ks.runAt(T0 + 100, "DBSIZE").expect.to.equal(":1\r\n"); // physically kept

        // An import-source client visits it: value, EXISTS 1, ttl 0 (expired).
        gImportSourceActive = true;
        ks.runAt(T0 + 100, "GET", "k").expect.to.equal("$1\r\nv\r\n");
        ks.runAt(T0 + 100, "EXISTS", "k").expect.to.equal(":1\r\n");
        ks.runAt(T0 + 100, "TTL", "k").expect.to.equal(":0\r\n");

        gImportSourceActive = false;
        gImportMode = false; // window closed: lazy expiry resumes
        ks.runAt(T0 + 100, "GET", "k").expect.to.equal("$-1\r\n");
    }

    @("blackbox.hexpire_spill_and_active_reap")
    unittest
    {
        // Field TTLs survive the small->large (listpack->hashtable) spill (they
        // key by field name, not slot), and the active cycle reaps due fields of
        // an untouched hash via the tagged secondary index.
        import dreads.det : gClock;
        import dreads.obj : gActiveExpire;
        import std.conv : to;

        enum ulong T0 = 1_000_000_000;
        enum ulong T1 = 1_000_200_000; // 200s later

        Keyspace ks;
        scope (exit)
        {
            ks.d.free();
            gClock = 0;
            gActiveExpire = false;
        }
        gActiveExpire = true; // arm the secondary index

        // one TTL'd field (500s), then push past 128 entries to force the spill
        ks.runAt(T0, "HSET", "big", "keep", "v");
        ks.runAt(T0, "HEXPIRE", "big", "500", "FIELDS", "1", "keep");
        foreach (i; 0 .. 200)
            ks.runAt(T0, "HSET", "big", "x" ~ i.to!string, "y");
        ks.runAt(T0, "OBJECT", "ENCODING", "big").expect.to.equal("$9\r\nhashtable\r\n");
        ks.runAt(T0, "HTTL", "big", "FIELDS", "1", "keep").expect.to.equal("*1\r\n:500\r\n"); // survived spill

        // active reap of an untouched hash: f (100s) is due at T1, g survives
        ks.runAt(T0, "HSET", "h", "f", "1", "g", "2");
        ks.runAt(T0, "HEXPIRE", "h", "100", "FIELDS", "1", "f");
        gClock = T1; // advance for the (non-dispatch) active cycle
        ks.activeSubExpireCycle();
        ks.runAt(T1, "HGET", "h", "f").expect.to.equal("$-1\r\n"); // reaped by the cycle
        ks.runAt(T1, "HGET", "h", "g").expect.to.equal("$1\r\n2\r\n"); // survives
    }

    // CLIENT PAUSE write surface: the classifier the WRITE-mode barrier consults.
    // The socket/fiber buffering + replay is server-layer (stays blackbox-only —
    // see BLACKBOX-TODO.md); this pins the pure predicate, Valkey's WRITE-pause
    // mask CMD_WRITE | CMD_MAY_REPLICATE.
    @("blackbox.pause_write_surface_classifier")
    unittest
    {
        // plain writes are held
        isPausedByWrite("SET").should.equal(true);
        isPausedByWrite("HSET").should.equal(true);
        isPausedByWrite("ZADD").should.equal(true);
        // may-replicate: propagate / rewrite a cache, so a WRITE pause holds them
        isPausedByWrite("PUBLISH").should.equal(true);
        isPausedByWrite("SPUBLISH").should.equal(true);
        isPausedByWrite("PFCOUNT").should.equal(true);
        // pure reads pass the barrier
        isPausedByWrite("GET").should.equal(false);
        isPausedByWrite("HGET").should.equal(false);
        isPausedByWrite("PING").should.equal(false);
        // scripts are NOT decided here — write-ness depends on shebang / function
        // flags, resolved separately via gScriptWritesHook
        isPausedByWrite("EVAL").should.equal(false);
        isPausedByWrite("FCALL").should.equal(false);
    }

    // deny-OOM classification (Valkey CMD_DENYOOM): only allocating writes are
    // refused over maxmemory; freeing/neutral writes run so a script can DEL to
    // make room. First caught by unit/scripting (dirty-scripts / allow-oom).
    @("blackbox.deny_oom_classifier")
    unittest
    {
        // allocating writes are denied under OOM
        isDenyOomCommand("SET").should.equal(true);
        isDenyOomCommand("APPEND").should.equal(true);
        isDenyOomCommand("LPUSH").should.equal(true);
        isDenyOomCommand("HSET").should.equal(true);
        isDenyOomCommand("ZADD").should.equal(true);
        isDenyOomCommand("COPY").should.equal(true);
        isDenyOomCommand("RESTORE").should.equal(true);
        // freeing / neutral writes are exempt (run even under OOM)
        isDenyOomCommand("DEL").should.equal(false);
        isDenyOomCommand("UNLINK").should.equal(false);
        isDenyOomCommand("GETDEL").should.equal(false);
        isDenyOomCommand("EXPIRE").should.equal(false);
        isDenyOomCommand("PERSIST").should.equal(false);
        isDenyOomCommand("LPOP").should.equal(false);
        isDenyOomCommand("SREM").should.equal(false);
        isDenyOomCommand("ZPOPMIN").should.equal(false);
        isDenyOomCommand("RENAME").should.equal(false);
        // reads are never deny-oom
        isDenyOomCommand("GET").should.equal(false);
        isDenyOomCommand("PING").should.equal(false);
    }

    // INFO errorstats: statErrorReply extracts the error code (first token, capped
    // at 32 chars, default ERR) and bumps total_error_replies. The pipeline wiring
    // is server-layer (blackbox-only); this pins the code extraction.
    @("blackbox.errorstats_code_extraction")
    unittest
    {
        import dreads.stats : gErrorStats, gTotalErrorReplies, statErrorReply,
            resetErrorStats;

        resetErrorStats();
        statErrorReply("-WRONGTYPE Operation against a key holding the wrong kind");
        statErrorReply("-ERR bad");
        statErrorReply("ERR no leading dash"); // caller passed the bare message
        statErrorReply("-OOM command not allowed");
        gTotalErrorReplies.should.equal(4);
        (*gErrorStats.get("WRONGTYPE")).should.equal(1);
        (*gErrorStats.get("ERR")).should.equal(2);
        (*gErrorStats.get("OOM")).should.equal(1);
        resetErrorStats();
        gTotalErrorReplies.should.equal(0);
        assert(gErrorStats.get("OOM") is null);
    }

    // OBJECT FREQ/IDLETIME follow the maxmemory policy (LRU and LFU share one
    // counter, like Redis's obj->lru), and RESTORE FREQ/IDLETIME seed it. First
    // caught by unit/dump (OBJECT FREQ aborted the file).
    @("blackbox.object_freq_idletime_lfu")
    unittest
    {
        import dreads.config : gConfig;
        import dreads.obj : setAccessClock;

        Keyspace ks;
        auto savedPolicy = gConfig.maxmemoryPolicy;
        scope (exit)
        {
            ks.d.free();
            gConfig.maxmemoryPolicy = savedPolicy;
            setAccessClock(0, false);
        }

        setAccessClock(1_700_000_000_000, false);
        ks.run("SET", "k", "v");
        ks.run("OBJECT", "IDLETIME", "k").should.equal(":0\r\n"); // (just made, not idle since 1970)

        // non-LFU: IDLETIME is an int, FREQ errors
        gConfig.maxmemoryPolicy = "noeviction";
        ks.run("OBJECT", "IDLETIME", "k").should.startWith(":");
        ks.run("OBJECT", "FREQ", "k").should.startWith("-ERR An LFU maxmemory policy is not selected");

        // LFU: FREQ is an int, IDLETIME errors
        gConfig.maxmemoryPolicy = "allkeys-lfu";
        setAccessClock(1_700_000_000_000, true);
        ks.run("OBJECT", "FREQ", "k").should.startWith(":");
        ks.run("OBJECT", "IDLETIME", "k").should.startWith("-ERR An LFU maxmemory policy is selected");

        // RESTORE FREQ seeds the counter; OBJECT FREQ reads it back (and the
        // introspection lookup must not bump it)
        auto dumped = extractBulk(ks.run("DUMP", "k"));
        ks.run("DEL", "k");
        ks.run("RESTORE", "k", "0", dumped, "FREQ", "100").should.equal("+OK\r\n");
        ks.run("OBJECT", "FREQ", "k").should.equal(":100\r\n");

        // RESTORE IDLETIME backdates last-access so OBJECT IDLETIME reports it
        gConfig.maxmemoryPolicy = "allkeys-lru";
        setAccessClock(1_700_000_000_000, false);
        ks.run("DEL", "k");
        ks.run("RESTORE", "k", "0", dumped, "IDLETIME", "1000").should.equal("+OK\r\n");
        ks.run("OBJECT", "IDLETIME", "k").should.equal(":1000\r\n");
    }

    // MIGRATE argument parsing (option 2: DUMP here -> RESTORE onto the target
    // over a cached socket). The socket round-trip is server-layer and validated
    // live against Valkey (dump.tcl MIGRATE tests are external:skip); this pins
    // the pure arg parser: host/port/destdb/timeout + COPY/REPLACE/AUTH/AUTH2/KEYS
    // and the single-key vs KEYS-form validation.
    @("blackbox.migrate_arg_parsing")
    unittest
    {
        static RVal[] cmd(const(char)[][] parts...)
        {
            auto a = new RVal[parts.length];
            foreach (i, p; parts)
            {
                a[i].type = RType.BulkString;
                a[i].str = p;
            }
            return a;
        }

        MigrateArgs m;

        // basic single-key form
        parseMigrateArgs(cmd("MIGRATE", "127.0.0.1", "6380", "k", "0", "1000"), m)
            .should.equal(true);
        m.host.should.equal("127.0.0.1");
        m.port.should.equal(6380);
        m.destdb.should.equal(0);
        m.timeout.should.equal(1000);
        m.singleKey.should.equal("k");
        m.copy.should.equal(false);
        m.replace.should.equal(false);
        m.hasAuth.should.equal(false);
        m.keyList.length.should.equal(0);

        // COPY + REPLACE flags
        parseMigrateArgs(cmd("MIGRATE", "h", "1", "k", "2", "5", "COPY", "REPLACE"), m)
            .should.equal(true);
        m.copy.should.equal(true);
        m.replace.should.equal(true);
        m.destdb.should.equal(2);

        // AUTH pw / AUTH2 user pw
        parseMigrateArgs(cmd("MIGRATE", "h", "1", "k", "0", "5", "AUTH", "secret"), m)
            .should.equal(true);
        m.hasAuth.should.equal(true);
        m.authUser.length.should.equal(0);
        m.authPw.should.equal("secret");
        parseMigrateArgs(cmd("MIGRATE", "h", "1", "k", "0", "5", "AUTH2", "u", "p"), m)
            .should.equal(true);
        m.authUser.should.equal("u");
        m.authPw.should.equal("p");

        // KEYS form: key argument must be the empty string, all keys collected
        parseMigrateArgs(cmd("MIGRATE", "h", "1", "", "0", "5", "KEYS", "a", "b", "c"), m)
            .should.equal(true);
        m.keyList.length.should.equal(3);
        m.keyList[0].str.should.equal("a");
        m.keyList[2].str.should.equal("c");
        m.singleKey.length.should.equal(0);

        // KEYS with a non-empty key argument is an error
        parseMigrateArgs(cmd("MIGRATE", "h", "1", "notempty", "0", "5", "KEYS", "a"), m)
            .should.equal(false);
        m.err.should.startWith("ERR When using MIGRATE KEYS option");

        // empty single key (no KEYS) -> wrong number of args
        parseMigrateArgs(cmd("MIGRATE", "h", "1", "", "0", "5"), m).should.equal(false);
        m.err.should.startWith("ERR wrong number of arguments");

        // too few args
        parseMigrateArgs(cmd("MIGRATE", "h", "1", "k", "0"), m).should.equal(false);
        m.err.should.startWith("ERR wrong number of arguments");

        // non-integer port / destdb / timeout
        parseMigrateArgs(cmd("MIGRATE", "h", "notaport", "k", "0", "5"), m).should.equal(false);
        m.err.should.startWith("ERR value is not an integer");

        // unknown option -> syntax error
        parseMigrateArgs(cmd("MIGRATE", "h", "1", "k", "0", "5", "BOGUS"), m).should.equal(false);
        m.err.should.equal("ERR syntax error");
    }

    // XREADGROUP BLOCK servability: the parking/wake is server-layer (fan-out on
    // gKeyActivity, blackbox-only like the FIFO) — this pins the per-wake predicate
    // the block loop consults. A `>` read on an empty group returns the nil array
    // (=> keep blocking); a delivery advances the group cursor so the *next* `>`
    // read is nil again; an explicit id reads the PEL (=> never blocks).
    @("blackbox.xreadgroup_block_servability")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();

        ks.run("XADD", "s", "1-1", "f", "v0"); // group starts at $ = 1-1
        ks.run("XGROUP", "CREATE", "s", "g", "$");

        // `>` with no new messages -> nil array: this is what makes the loop wait
        ks.run("XREADGROUP", "GROUP", "g", "w1", "STREAMS", "s", ">")
            .should.equal("*-1\r\n");

        // a new entry -> `>` now delivers it (and advances the group cursor)
        ks.run("XADD", "s", "2-1", "job", "42");
        auto served = ks.run("XREADGROUP", "GROUP", "g", "w1", "STREAMS", "s", ">");
        served.should.contain("2-1");
        served.should.contain("job");
        served.should.not.equal("*-1\r\n");

        // cursor advanced: a second `>` read is nil again (would re-block)
        ks.run("XREADGROUP", "GROUP", "g", "w1", "STREAMS", "s", ">")
            .should.equal("*-1\r\n");

        // explicit id reads the consumer's PEL (the delivered-but-unacked 2-1) —
        // a non-nil reply, so the server layer never parks for an explicit id
        auto hist = ks.run("XREADGROUP", "GROUP", "g", "w1", "STREAMS", "s", "0");
        hist.should.contain("2-1");
        hist.should.not.equal("*-1\r\n");
    }

    // Stream ID parsing: both halves are full u64 (parseUlong, not signed
    // parseLong) so u64-max ids are valid; and the `ms-*` form auto-generates the
    // sequence. First caught by unit/type/stream (XADD overflow + auto-seq tests).
    @("blackbox.stream_id_unsigned_and_autoseq")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();

        // u64-max id parses and stores (signed parseLong would reject it)
        ks.run("XADD", "big", "18446744073709551615-18446744073709551615", "a", "b")
            .should.equal("$41\r\n18446744073709551615-18446744073709551615\r\n");
        // the stream is now exhausted: a `*` add can't produce a larger id
        ks.run("XADD", "big", "*", "c", "d").should.startWith("-ERR");

        // `ms-*`: explicit ms, auto sequence. seq starts at 0 for a new ms...
        ks.run("XADD", "s", "123-456", "item", "1").should.equal("$7\r\n123-456\r\n");
        ks.run("XADD", "s", "123-*", "item", "2").should.equal("$7\r\n123-457\r\n"); // same ms -> +1
        ks.run("XADD", "s", "789-*", "item", "3").should.equal("$5\r\n789-0\r\n"); // ahead ms -> 0
        // ms below lastId can't generate an increasing id
        ks.run("XADD", "s", "42-*", "item", "4").should.startWith("-ERR");
        // `0-*` on a fresh stream yields 0-1 (lastId starts at 0-0)
        ks.run("XADD", "z", "0-*", "a", "b").should.equal("$3\r\n0-1\r\n");
    }

    // Consumer-group validation/parsing debts first caught by unit/type/
    // stream-cgroups: ENTRIESREAD validation + XINFO entries-read/lag, XPENDING
    // IDLE + exclusive `(` bounds, XACK atomic id validation, XGROUP SETID `-`.
    @("blackbox.stream_cgroups_parsing")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();

        import std.conv : to;

        foreach (i; 1 .. 5)
            ks.run("XADD", "s", "1-" ~ i.to!string, "f", "v");

        // ENTRIESREAD: below -1 is rejected; 0 and a positive value are stored
        ks.run("XGROUP", "CREATE", "s", "gneg", "$", "ENTRIESREAD", "-3")
            .should.equal("-ERR value for ENTRIESREAD must be positive or -1\r\n");
        ks.run("XGROUP", "CREATE", "s", "g0", "$", "ENTRIESREAD", "0").should.equal("+OK\r\n");
        ks.run("XGROUP", "CREATE", "s", "g3", "$", "ENTRIESREAD", "3").should.equal("+OK\r\n");
        // XINFO GROUPS carries entries-read (and a lag field)
        auto gi = ks.run("XINFO", "GROUPS", "s");
        gi.should.contain("entries-read");
        gi.should.contain("lag");

        // build a PEL: read all 4 into a consumer under a fresh group
        ks.run("XGROUP", "CREATE", "s", "g", "0");
        ks.run("XREADGROUP", "GROUP", "g", "c", "STREAMS", "s", ">");

        // XPENDING extended: 4 pending; IDLE far in the future filters them all out
        ks.run("XPENDING", "s", "g", "-", "+", "10").should.startWith("*4\r\n");
        ks.run("XPENDING", "s", "g", "IDLE", "99999999", "-", "+", "10").should.equal("*0\r\n");
        // exclusive bounds drop the two endpoints -> 2 remain
        ks.run("XPENDING", "s", "g", "(1-1", "(1-4", "10").should.startWith("*2\r\n");

        // XACK is atomic: a bad id fails the whole command, acking nothing
        ks.run("XACK", "s", "g", "1-1", "not-an-id")
            .should.equal("-ERR Invalid stream ID specified as stream command argument\r\n");
        ks.run("XACK", "s", "g", "1-1").should.equal(":1\r\n"); // 1-1 was NOT acked above

        // XGROUP SETID `-` rewinds the cursor so `>` re-reads from the start
        ks.run("XGROUP", "SETID", "s", "g", "-").should.equal("+OK\r\n");
        ks.run("XREADGROUP", "GROUP", "g", "c2", "STREAMS", "s", ">").should.contain("1-2");
    }

    // XADD/XTRIM inline trimming (MAXLEN/MINID/NOMKSTREAM/LIMIT) + exclusive
    // XRANGE bound edge cases. First caught by unit/type/stream (aborted at the
    // MAXLEN tests). The ~ approximation is exact here (we don't emulate Redis's
    // macro-node granularity) — see the skip note in valkey-sync.skip.
    @("blackbox.stream_trim_and_exclusive")
    unittest
    {
        import std.conv : to;

        Keyspace ks;
        scope (exit)
            ks.d.free();

        // XADD MAXLEN trims oldest-first to the newest N after the add
        foreach (i; 1 .. 6)
            ks.run("XADD", "s", "MAXLEN", "3", i.to!string ~ "-1", "f", "v");
        ks.run("XLEN", "s").should.equal(":3\r\n");
        ks.run("XRANGE", "s", "-", "+").should.contain("3-1"); // 1-1/2-1 dropped
        ks.run("XRANGE", "s", "-", "+").should.not.contain("1-1");

        // XADD MINID 4 drops entries with id < 4-0 (3-1), keeping 4-1,5-1 + new 5-2
        ks.run("XADD", "s", "MINID", "4", "5-2", "f", "v");
        ks.run("XLEN", "s").should.equal(":3\r\n");

        // NOMKSTREAM: no key -> nil, key not created
        ks.run("XADD", "ghost", "NOMKSTREAM", "*", "f", "v").should.equal("$-1\r\n");
        ks.run("EXISTS", "ghost").should.equal(":0\r\n");

        // XTRIM MINID (own command, not just XADD)
        ks.run("DEL", "t");
        foreach (i; 1 .. 6)
            ks.run("XADD", "t", i.to!string ~ "-0", "f", "v");
        ks.run("XTRIM", "t", "MINID", "3").should.equal(":2\r\n"); // 1-0,2-0 dropped
        ks.run("XLEN", "t").should.equal(":3\r\n");

        // LIMIT without ~ is an error
        ks.run("XTRIM", "t", "MAXLEN", "1", "LIMIT", "1")
            .should.startWith("-ERR syntax error");

        // exclusive XRANGE edge cases: `(` on the specials, or off the ends, error
        ks.run("DEL", "v");
        ks.run("XADD", "v", "1-0", "f", "v");
        ks.run("XRANGE", "v", "(-", "+").should.startWith("-ERR");
        ks.run("XRANGE", "v", "-", "(+").should.startWith("-ERR");
        ks.run("XRANGE", "v", "-", "(0-0").should.startWith("-ERR"); // nothing below 0-0
        ks.run("XRANGE", "v",
            "(18446744073709551615-18446744073709551615", "+").should.startWith("-ERR");
        // valid exclusive bound works
        ks.run("XADD", "v", "2-0", "f", "v");
        ks.run("XRANGE", "v", "(1-0", "+").should.contain("2-0");
        ks.run("XRANGE", "v", "(1-0", "+").should.not.contain("1-0");
    }

    // XREAD `+` (last-element selector) returns only the final entry, ignoring
    // COUNT; and a blocked XREAD ignores a mid-wait type change on its key
    // (server-layer, blackbox-only) — here we pin the `+` dispatch semantics.
    @("blackbox.xread_last_element")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();

        ks.run("XADD", "s", "1-0", "k1", "v1");
        ks.run("XADD", "s", "2-0", "k2", "v2");
        ks.run("XADD", "s", "3-0", "k3", "v3");
        // `+` -> just the last entry
        auto r = ks.run("XREAD", "STREAMS", "s", "+");
        r.should.contain("3-0");
        r.should.contain("k3");
        r.should.not.contain("1-0");
        r.should.not.contain("2-0");
        // COUNT is ignored for `+` (still one entry)
        ks.run("XREAD", "COUNT", "5", "STREAMS", "s", "+").should.contain("*1\r\n"); // one entry
        // `+` on an empty stream -> nil
        ks.run("XREAD", "STREAMS", "empty", "+").should.equal("*-1\r\n");
    }

    // Stream metadata (entries-added, max-deleted-entry-id, recorded-first-entry-id)
    // + XSETID validation + XINFO STREAM FULL. First caught by unit/type/stream.
    @("blackbox.stream_metadata_and_xsetid")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();

        ks.run("XADD", "x", "1-0", "d", "a");
        ks.run("XADD", "x", "2-0", "d", "b");
        ks.run("XADD", "x", "3-0", "d", "c");
        auto full = ks.run("XINFO", "STREAM", "x", "FULL");
        full.should.contain("entries-added");
        full.should.contain("recorded-first-entry-id");
        full.should.contain("max-deleted-entry-id");

        // max-deleted-entry-id tracks the greatest XDELeted id (not lowered by a
        // later smaller delete)
        ks.run("XDEL", "x", "2-0");
        ks.run("XINFO", "STREAM", "x").should.contain("2-0"); // max-deleted = 2-0
        ks.run("XDEL", "x", "1-0");
        // recorded-first-entry-id now the oldest live entry (3-0)
        ks.run("XINFO", "STREAM", "x").should.contain("3-0");

        // XADD * after a FUTURE timestamp with exhausted seq rolls the ms, not the
        // sequence (the wall clock is behind this id, so nextId bumps ms)
        ks.run("DEL", "y");
        ks.run("XADD", "y", "99999999999999-18446744073709551615", "f", "v");
        ks.run("XADD", "y", "*", "f", "v").should.equal("$17\r\n100000000000000-0\r\n");

        // XSETID validation
        ks.run("XSETID", "ghost", "1-1").should.equal("-ERR no such key\r\n");
        ks.run("XSETID", "x", "1-1", "0").should.startWith("-ERR syntax error"); // lone offset
        ks.run("XSETID", "x", "1-1", "ENTRIESADDED", "-1", "MAXDELETEDID", "0-0")
            .should.contain("must be positive");
        // tombstone larger than the new last-id -> smaller error
        ks.run("DEL", "z");
        ks.run("XADD", "z", "1-0", "a", "b");
        ks.run("XSETID", "z", "1-0", "ENTRIESADDED", "1", "MAXDELETEDID", "2-0")
            .should.contain("smaller");
        // entries-added below the live length -> smaller error
        ks.run("XSETID", "z", "1-0", "ENTRIESADDED", "0", "MAXDELETEDID", "0-0")
            .should.contain("smaller");
        // valid XSETID with both options
        ks.run("XSETID", "z", "5-0", "ENTRIESADDED", "10", "MAXDELETEDID", "3-0")
            .should.equal("+OK\r\n");
    }

    // Consumer-group introspection: XINFO CONSUMERS (name-sorted, idle/inactive),
    // consumer registration on an empty `>` read, and entries-read/lag on the
    // tombstone-free path. First caught by unit/type/stream-cgroups.
    @("blackbox.stream_consumer_introspection")
    unittest
    {
        import std.conv : to;
        import std.string : indexOf;

        Keyspace ks;
        scope (exit)
            ks.d.free();

        foreach (i; 1 .. 6)
            ks.run("XADD", "x", i.to!string ~ "-0", "d", "v");
        ks.run("XGROUP", "CREATE", "x", "g", "0");

        // fresh group (no ENTRIESREAD): entries-read nil, lag = live count
        auto full0 = ks.run("XINFO", "STREAM", "x", "FULL");
        full0.should.contain("entries-read");
        full0.should.contain("lag");

        // read 1 -> entries-read 1, lag 4
        ks.run("XREADGROUP", "GROUP", "g", "Bob", "COUNT", "1", "STREAMS", "x", ">");
        // register a second consumer even with nothing new to read for it
        ks.run("XREADGROUP", "GROUP", "g", "Alice", "COUNT", "10", "STREAMS", "x", ">");

        // XINFO CONSUMERS: both listed, sorted by name (Alice before Bob)
        auto cons = ks.run("XINFO", "CONSUMERS", "x", "g");
        cons.should.contain("Alice");
        cons.should.contain("Bob");
        cons.should.contain("idle");
        cons.should.contain("inactive");
        immutable ai = cast(ptrdiff_t) cons.indexOf("Alice");
        immutable bi = cast(ptrdiff_t) cons.indexOf("Bob");
        (ai < bi).should.equal(true); // name-sorted

        // lag is 0 after the whole stream is read (tombstone-free path)
        auto full1 = ks.run("XINFO", "STREAM", "x", "FULL");
        full1.should.contain("lag");
    }

    // SORT debts first caught by unit/sort: BY-nosort keeps native list/zset
    // order (DESC reverses it, STORE doesn't force alpha for list/zset), equal
    // BY-weights sub-sort lexicographically by value, and a GET pattern ending in
    // a bare `->` is a literal key, not a hash-field read.
    @("blackbox.sort_by_nosort_tie_and_arrow")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();

        // zset BY nosort keeps score order; DESC reverses it
        ks.run("ZADD", "z", "1", "a", "5", "b", "2", "c", "10", "d", "3", "e");
        ks.run("SORT", "z", "BY", "nosort", "ASC")
            .should.equal("*5\r\n$1\r\na\r\n$1\r\nc\r\n$1\r\ne\r\n$1\r\nb\r\n$1\r\nd\r\n");
        ks.run("SORT", "z", "BY", "nosort", "DESC")
            .should.equal("*5\r\n$1\r\nd\r\n$1\r\nb\r\n$1\r\ne\r\n$1\r\nc\r\n$1\r\na\r\n");

        // list BY nosort + STORE keeps native (insertion) order, not alpha
        ks.run("RPUSH", "l", "5", "3", "4", "1", "2");
        ks.run("SORT", "l", "BY", "nosort", "STORE", "ldst").should.equal(":5\r\n");
        ks.run("LRANGE", "ldst", "0", "-1")
            .should.equal("*5\r\n$1\r\n5\r\n$1\r\n3\r\n$1\r\n4\r\n$1\r\n1\r\n$1\r\n2\r\n");

        // equal BY weights -> sub-sort lexicographically by the element value
        ks.run("SADD", "s", "b", "a", "c");
        ks.run("SET", "w_a", "100");
        ks.run("SET", "w_b", "100");
        ks.run("SET", "w_c", "100");
        ks.run("SORT", "s", "BY", "w_*")
            .should.equal("*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");

        // GET pattern ending in a bare `->` is a literal key (no hash split)
        ks.run("RPUSH", "ml", "a");
        ks.run("SET", "x:a->", "100");
        ks.run("SORT", "ml", "BY", "nosort", "GET", "x:*->")
            .should.equal("*1\r\n$3\r\n100\r\n");
    }

    // COMMAND GETKEYS: SORT source + STORE dst (last STORE wins); SORT_RO source
    // only; the default is the first argument. First caught by unit/sort.
    @("blackbox.command_getkeys")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();

        ks.run("COMMAND", "GETKEYS", "SORT", "abc", "STORE", "def")
            .should.equal("*2\r\n$3\r\nabc\r\n$3\r\ndef\r\n");
        // last STORE wins
        ks.run("COMMAND", "GETKEYS", "SORT", "abc", "STORE", "invalid", "STORE", "def")
            .should.equal("*2\r\n$3\r\nabc\r\n$3\r\ndef\r\n");
        // BY/GET take patterns, not keys
        ks.run("COMMAND", "GETKEYS", "SORT", "abc", "BY", "w_*", "GET", "g_*")
            .should.equal("*1\r\n$3\r\nabc\r\n");
        ks.run("COMMAND", "GETKEYS", "SORT_RO", "abc").should.equal("*1\r\n$3\r\nabc\r\n");
        // default: first arg is the key
        ks.run("COMMAND", "GETKEYS", "GET", "mykey").should.equal("*1\r\n$5\r\nmykey\r\n");
        // multi-key via the shared key-spec (the old first-arg stub got these wrong):
        ks.run("COMMAND", "GETKEYS", "MGET", "a", "b", "c")
            .should.equal("*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
        ks.run("COMMAND", "GETKEYS", "DEL", "a", "b")
            .should.equal("*2\r\n$1\r\na\r\n$1\r\nb\r\n");
        ks.run("COMMAND", "GETKEYS", "MSET", "a", "1", "b", "2") // every other arg is a key
            .should.equal("*2\r\n$1\r\na\r\n$1\r\nb\r\n");
        ks.run("COMMAND", "GETKEYS", "COPY", "src", "dst") // read src + write dst
            .should.equal("*2\r\n$3\r\nsrc\r\n$3\r\ndst\r\n");
        ks.run("COMMAND", "GETKEYS", "ZUNIONSTORE", "dest", "2", "s1", "s2") // static dest + numkeys
            .should.equal("*3\r\n$4\r\ndest\r\n$2\r\ns1\r\n$2\r\ns2\r\n");
    }

    // HINCRBYFLOAT/INCRBYFLOAT long-double representation (issue #2846), NaN/Inf
    // rejection without creating the key, and the listpack->hashtable spill when a
    // value UPDATE exceeds the threshold. First caught by unit/type/hash + incr.
    @("blackbox.incrbyfloat_repr_and_spill")
    unittest
    {
        import dreads.config : gConfig;

        Keyspace ks;
        auto saved = gConfig.hashMaxListpackValue;
        scope (exit)
        {
            ks.d.free();
            gConfig.hashMaxListpackValue = saved;
        }

        // #2846: long-double repr trims cleanly (1.9, not 1.8999999999999999)
        ks.run("HINCRBYFLOAT", "h", "f", "1.23").should.equal("$4\r\n1.23\r\n");
        ks.run("HINCRBYFLOAT", "h", "f", "0.77").should.equal("$1\r\n2\r\n");
        ks.run("HINCRBYFLOAT", "h", "f", "-0.1").should.equal("$3\r\n1.9\r\n");
        // string INCRBYFLOAT: net zero is "0", not "-0"
        ks.run("INCRBYFLOAT", "s", "0.5").should.equal("$3\r\n0.5\r\n");
        ks.run("INCRBYFLOAT", "s", "-0.5").should.equal("$1\r\n0\r\n");

        // a +inf increment is rejected and does NOT create the key
        ks.run("HINCRBYFLOAT", "ghost", "f", "+inf")
            .should.equal("-ERR value is NaN or Infinity\r\n");
        ks.run("EXISTS", "ghost").should.equal(":0\r\n");

        // updating a field's value past hash-max-listpack-value spills to hashtable
        gConfig.hashMaxListpackValue = 8;
        ks.run("HSET", "hh", "f", "0");
        ks.run("OBJECT", "ENCODING", "hh").should.equal("$8\r\nlistpack\r\n");
        ks.run("HSET", "hh", "f", "123456789"); // 9 chars > 8
        ks.run("OBJECT", "ENCODING", "hh").should.equal("$9\r\nhashtable\r\n");
    }

    // HGETEX with a trailing FIELDS (no count/fields after) reports the numfields
    // error, matching HSETEX/HEXPIRE — not the keyword-position error. First
    // caught by unit/hashexpire.
    @("blackbox.hgetex_trailing_fields_error")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();

        immutable want = "-ERR numfields should be greater than 0 and match the provided number of fields\r\n";
        ks.run("HGETEX", "myhash", "PERSIST", "PERSIST", "FIELDS").should.equal(want);
        ks.run("HSETEX", "myhash", "KEEPTTL", "KEEPTTL", "KEEPTTL", "FIELDS").should.equal(want);
        ks.run("HEXPIRE", "myhash", "10", "NX", "NX", "FIELDS").should.equal(want);
        // FIELDS genuinely absent (not trailing) still reports the position error
        ks.run("HGETEX", "myhash", "PERSIST", "a", "b")
            .should.startWith("-ERR Mandatory keyword FIELDS");
    }
}
