module tests.vectorset_tests;

// Vector sets (V0): wire values, update/remove semantics, COPY independence and
// the EXACT AOF-rewrite restore (dumpKey -> DREADS.VINIT / DREADS.VADDRAW).
// The full wire contract lives in test/conformance/vector_conformance.py.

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

    // replay a RESP command stream (what dumpKey emits) into `ks`
    private void replay(ref Keyspace ks, const(ubyte)[] stream)
    {
        Arena arena;
        size_t pos = 0;
        while (pos < stream.length)
        {
            RVal v;
            parseValue(stream, pos, arena, v).expect.to.equal(ParseStatus.ok);
            ByteBuffer o;
            v.dispatch(ks, o, arena);
            (cast(string) o.data).expect.not.to.startWith("-");
        }
    }

    @("vset.basic")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();
        ks.run("VADD", "p", "VALUES", "2", "1", "1", "a").expect.to.equal(":1\r\n");
        ks.run("VADD", "p", "VALUES", "2", "1", "0", "e").expect.to.equal(":1\r\n");
        ks.run("VADD", "p", "VALUES", "2", "1", "0", "e").expect.to.equal(":0\r\n"); // update
        ks.run("TYPE", "p").expect.to.equal("+vectorset\r\n");
        ks.run("VCARD", "p").expect.to.equal(":2\r\n");
        ks.run("VDIM", "p").expect.to.equal(":2\r\n");
        // q8 wire values (redis:8): [1,0] -> raw range 1, norm 1; VEMB 1 / 0
        ks.run("VEMB", "p", "e").expect.to.equal("*2\r\n$1\r\n1\r\n$1\r\n0\r\n");
        // the docs' tutorial score: A~E = (1 + cos 45deg) / 2 in float32
        ks.run("VSIM", "p", "ELE", "a", "WITHSCORES", "COUNT", "2")
            .expect.to.equal("*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\ne\r\n$18\r\n0.8535534143447876\r\n");
        ks.run("VSET", "p").expect.to.startWith("-"); // not a command
        ks.run("GET", "p").expect.to.startWith("-WRONGTYPE");
    }

    @("vset.last_vrem_deletes_key")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();
        ks.run("VADD", "k", "VALUES", "3", "1", "2", "3", "only");
        ks.run("VREM", "k", "only").expect.to.equal(":1\r\n");
        ks.run("EXISTS", "k").expect.to.equal(":0\r\n");
        ks.run("VREM", "k", "only").expect.to.equal(":0\r\n");
    }

    @("vset.validate_before_create")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();
        // a malformed VADD must not materialize the key
        ks.run("VADD", "k", "VALUES", "2", "1", "x", "e").expect.to.startWith("-");
        ks.run("VADD", "k", "VALUES", "2", "1", "2", "e", "M", "2").expect.to.startWith("-");
        ks.run("EXISTS", "k").expect.to.equal(":0\r\n");
    }

    @("vset.copy_is_independent")
    unittest
    {
        Keyspace ks;
        scope (exit)
            ks.d.free();
        foreach (i; 0 .. 20)
        {
            import std.conv : to;

            ks.run("VADD", "a", "VALUES", "2", i.to!string, "1", "e" ~ i.to!string,
                    "SETATTR", `{"i":` ~ i.to!string ~ "}");
        }
        ks.run("COPY", "a", "b").expect.to.equal(":1\r\n");
        ks.run("VREM", "b", "e3").expect.to.equal(":1\r\n");
        ks.run("VSETATTR", "b", "e4", "").expect.to.equal(":1\r\n");
        ks.run("VCARD", "a").expect.to.equal(":20\r\n");
        ks.run("VCARD", "b").expect.to.equal(":19\r\n");
        ks.run("VGETATTR", "a", "e4").expect.to.equal("$7\r\n{\"i\":4}\r\n");
        ks.run("VGETATTR", "b", "e4").expect.to.equal("$-1\r\n");
    }

    @("vset.dumpkey_exact_restore")
    unittest
    {
        import dreads.aof : dumpKey;
        import std.conv : to;

        Keyspace src, dst;
        scope (exit)
        {
            src.d.free();
            dst.d.free();
        }
        string[] keys = ["q8", "f32", "bin", "red"];
        foreach (i; 0 .. 50)
        {
            string[] v;
            foreach (j; 0 .. 16)
                v ~= ((i * 7 + j * 13) % 23 - 11).to!string ~ ".25";
            auto e = "e" ~ i.to!string;
            src.run(["VADD", "q8", "VALUES", "16"] ~ v ~ [e]);
            src.run(["VADD", "f32", "VALUES", "16"] ~ v ~ [e, "NOQUANT"]);
            src.run(["VADD", "bin", "VALUES", "16"] ~ v ~ [e, "BIN", "SETATTR", `{"x":1}`]);
            src.run(["VADD", "red", "REDUCE", "4", "VALUES", "16"] ~ v ~ [e]);
        }
        foreach (i; 0 .. 50)
            if (i % 9 == 0)
                foreach (k; keys)
                    src.run("VREM", k, "e" ~ i.to!string);
        foreach (k; keys)
        {
            ByteBuffer buf;
            dumpKey(buf, k, src.lookup(k), false);
            replay(dst, buf.data);
        }
        foreach (k; keys)
        {
            dst.run("VCARD", k).expect.to.equal(src.run("VCARD", k));
            dst.run("VINFO", k).length.expect.to.be.greaterThan(0);
            foreach (i; 0 .. 50)
            {
                auto e = "e" ~ i.to!string;
                // byte-identical raw rows, norms and ranges; same attributes
                dst.run("VEMB", k, e, "RAW").expect.to.equal(src.run("VEMB", k, e, "RAW"));
                dst.run("VGETATTR", k, e).expect.to.equal(src.run("VGETATTR", k, e));
            }
        }
        // the REDUCE projection survives: a new original-space vector projects the same
        string[] v;
        foreach (j; 0 .. 16)
            v ~= (j - 7).to!string;
        src.run(["VADD", "red", "REDUCE", "4", "VALUES", "16"] ~ v ~ ["late"]);
        dst.run(["VADD", "red", "REDUCE", "4", "VALUES", "16"] ~ v ~ ["late"]);
        dst.run("VEMB", "red", "late", "RAW").expect.to.equal(src.run("VEMB", "red", "late", "RAW"));
    }

    // deterministic pseudo-random vector text for element i of a run
    private string[] vecArgs(uint seed, uint i, uint dim)
    {
        import std.conv : to;

        string[] v;
        ulong s = seed * 0x9E3779B97F4A7C15UL + i * 0xBF58476D1CE4E5B9UL + 1;
        foreach (j; 0 .. dim)
        {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            v ~= ((cast(long)(s % 2001) - 1000) / 1000.0).to!string;
        }
        return v;
    }

    private string graphOf(ref Keyspace ks, string key)
    {
        import dreads.obj : ObjType;

        bool wrong;
        auto o = ks.lookupTyped(key, ObjType.vectorset, wrong);
        return o is null ? null : o.vset.checkGraph(); // a missing key is an empty graph
    }

    @("vset.hnsw_invariants_under_churn")
    unittest
    {
        import std.conv : to;

        foreach (q; ["Q8", "NOQUANT", "BIN"])
        {
            Keyspace ks;
            scope (exit)
                ks.d.free();
            // small M stresses overflow + re-selection + repair paths
            foreach (i; 0 .. 1500)
            {
                auto e = "e" ~ (i % 700).to!string; // ~half are UPDATES of a live element
                ks.run(["VADD", "g", "VALUES", "12"] ~ vecArgs(1, i, 12) ~ [e, q, "M", "4"]);
                if (i % 3 == 0)
                    ks.run("VREM", "g", "e" ~ ((i * 7) % 700).to!string);
                if (i % 100 == 0)
                {
                    auto err = graphOf(ks, "g");
                    (err is null ? "" : err).expect.to.equal("");
                }
            }
            auto err = graphOf(ks, "g");
            (err is null ? "" : err).expect.to.equal("");
            // drain to empty: the key must disappear with a sound graph all the way
            foreach (i; 0 .. 700)
            {
                ks.run("VREM", "g", "e" ~ i.to!string);
                if (i % 50 == 0 && ks.run("EXISTS", "g") == ":1\r\n")
                {
                    auto e2 = graphOf(ks, "g");
                    (e2 is null ? "" : e2).expect.to.equal("");
                }
            }
            ks.run("EXISTS", "g").expect.to.equal(":0\r\n");
        }
    }

    @("vset.hnsw_deterministic")
    unittest
    {
        import std.conv : to;

        // raft re-executes every write on every replica: the same command stream
        // must build the SAME graph (VLINKS byte-identical), churn included
        Keyspace a, b;
        scope (exit)
        {
            a.d.free();
            b.d.free();
        }
        foreach (ks; [&a, &b])
            foreach (i; 0 .. 600)
            {
                (*ks).run(["VADD", "d", "VALUES", "8"] ~ vecArgs(7, i, 8) ~ ["e" ~ (i % 400).to!string]);
                if (i % 5 == 0)
                    (*ks).run("VREM", "d", "e" ~ ((i * 3) % 400).to!string);
            }
        // VINFO minus vset-uid (a per-process creation counter, informational)
        string noUid(string s)
        {
            import std.string : indexOf;

            auto i = s.indexOf("+vset-uid");
            auto j = s.indexOf("+hnsw-max-node-uid");
            return s[0 .. i] ~ s[j .. $];
        }

        noUid(a.run("VINFO", "d")).expect.to.equal(noUid(b.run("VINFO", "d")));
        foreach (i; 0 .. 400)
            a.run("VLINKS", "d", "e" ~ i.to!string, "WITHSCORES")
                .expect.to.equal(b.run("VLINKS", "d", "e" ~ i.to!string, "WITHSCORES"));
    }

    @("vset.hnsw_copy_keeps_graph")
    unittest
    {
        import std.conv : to;

        Keyspace ks;
        scope (exit)
            ks.d.free();
        foreach (i; 0 .. 200)
            ks.run(["VADD", "s", "VALUES", "8"] ~ vecArgs(3, i, 8) ~ ["e" ~ i.to!string]);
        ks.run("COPY", "s", "t").expect.to.equal(":1\r\n");
        foreach (i; 0 .. 200)
            ks.run("VLINKS", "t", "e" ~ i.to!string).expect.to.equal(ks.run("VLINKS", "s", "e" ~ i.to!string));
        foreach (i; 0 .. 100)
            ks.run("VREM", "t", "e" ~ i.to!string);
        auto e1 = graphOf(ks, "s"), e2 = graphOf(ks, "t");
        (e1 is null ? "" : e1).expect.to.equal("");
        (e2 is null ? "" : e2).expect.to.equal("");
        ks.run("VCARD", "s").expect.to.equal(":200\r\n");
    }

    @("vset.filter_compile_eval")
    unittest
    {
        import dreads.vfilter;

        Arena arena;
        bool check(string expr, string json)
        {
            Filter f;
            size_t at;
            if (!compileFilter(expr, arena, f, at))
                assert(false, "compile: " ~ expr);
            auto st = new FVal[f.maxDepth + 1];
            auto fl = new FVal[f.fields.length];
            return evalFilter(f, json, st, fl);
        }

        bool bad(string expr)
        {
            Filter f;
            size_t at;
            return !compileFilter(expr, arena, f, at);
        }

        immutable j = `{"n": 5, "s": "abc", "b": true, "arr": [1, "x"], "z": null, "q": "a\"b"}`;
        assert(check(".n == 5", j));
        assert(check("2 ** 3 ** 2 == 512", j)); // right-assoc
        assert(!check("not .n == 5", j)); // not binds tighter than ==
        assert(check(".n > 1 or .n > 100 and .n < 0", j)); // and before or
        assert(check(".n in [5] == 1", j)); // in / == same level, left-assoc
        assert(!check("5 > 3 > 1", j)); // (5>3)=1 > 1
        assert(check(".b == 1", j)); // JSON booleans are 1/0
        assert(check(`"x" in .arr`, j));
        assert(check(`"ab" in .s`, j)); // substring
        assert(check(".z == null", j));
        assert(!check(".z == 0", j)); // null equals only null
        assert(check(".s < 1", j)); // non-numeric string is 0
        assert(check(`.q == 'a"b'`, j)); // JSON \" decoded
        assert(check("[1,2] == [2,1]", j)); // arrays compare as numbers (0)
        assert(!check(".n or .missing", j)); // a missing field fails the whole expr
        assert(!check("1", "")); // no attributes: never matches
        assert(check("1", "not json")); // constants still evaluate on bad JSON
        assert(!check(".n == 5", "not json"));
        assert(!check(".n == 1", `{"n": {"k": 1}}`)); // object value: skipped
        assert(bad("-.n == -5"));
        assert(bad("!!.n"));
        assert(bad("true"));
        assert(bad(".n in [[1], 2]"));
        assert(bad(".f == 25e-1"));
        assert(bad("(.n > 1"));
        assert(bad(""));
    }

    @("vset.dump_restore_exact")
    unittest
    {
        import std.conv : to;

        Keyspace ks;
        scope (exit)
            ks.d.free();
        foreach (i; 0 .. 60)
            ks.run(["VADD", "src", "REDUCE", "4", "VALUES", "12"] ~ vecArgs(9, i, 12)
                    ~ ["e" ~ i.to!string, "SETATTR", `{"i":` ~ i.to!string ~ "}"]);
        foreach (i; 0 .. 60)
            if (i % 7 == 0)
                ks.run("VREM", "src", "e" ~ i.to!string);
        // DUMP -> RESTORE under a new name: byte-identical rows, same attributes,
        // and the REDUCE projection carried (a new original-space vector projects
        // to the same raw row in both)
        auto dump = ks.run("DUMP", "src");
        dump[0].expect.to.equal('$');
        import std.string : indexOf;

        auto blob = dump[dump.indexOf("\r\n") + 2 .. $ - 2];
        ks.run("RESTORE", "dst", "0", blob).expect.to.equal("+OK\r\n");
        ks.run("VCARD", "dst").expect.to.equal(ks.run("VCARD", "src"));
        foreach (i; 0 .. 60)
        {
            auto e = "e" ~ i.to!string;
            ks.run("VEMB", "dst", e, "RAW").expect.to.equal(ks.run("VEMB", "src", e, "RAW"));
            ks.run("VGETATTR", "dst", e).expect.to.equal(ks.run("VGETATTR", "src", e));
        }
        string[] v = vecArgs(10, 0, 12);
        ks.run(["VADD", "src", "REDUCE", "4", "VALUES", "12"] ~ v ~ ["late"]);
        ks.run(["VADD", "dst", "REDUCE", "4", "VALUES", "12"] ~ v ~ ["late"]);
        ks.run("VEMB", "dst", "late", "RAW").expect.to.equal(ks.run("VEMB", "src", "late", "RAW"));
        ks.run("RESTORE", "dst", "0", blob).expect.to.startWith("-BUSYKEY");
        ks.run("RESTORE", "dst", "0", blob, "REPLACE").expect.to.equal("+OK\r\n");
    }

    @("vset.rdb_payload_cannot_smuggle_commands")
    unittest
    {
        import dreads.rdb : rdbToCommands, RdbWriter, RDB_TYPE_DREADS_VSET;
        import dreads.mem : ByteBuffer;

        // a well-formed private vector-set body whose first command is SET:
        // the decoder must refuse it (only DREADS.VINIT, then DREADS.VADDRAW)
        ByteBuffer body_;
        auto w = RdbWriter(&body_);
        w.u8(RDB_TYPE_DREADS_VSET);
        w.saveLen(1);
        w.saveRawString("SET");
        w.saveLen(1);
        w.saveRawString("pwned");
        ByteBuffer cmds;
        rdbToCommands("k", body_.data, cmds).expect.to.equal(false);
        // and a VADDRAW before any VINIT is refused too
        ByteBuffer b2;
        auto w2 = RdbWriter(&b2);
        w2.u8(RDB_TYPE_DREADS_VSET);
        w2.saveLen(1);
        w2.saveRawString("DREADS.VADDRAW");
        w2.saveLen(0);
        ByteBuffer c2;
        rdbToCommands("k", b2.data, c2).expect.to.equal(false);
    }

    @("vset.vrange_index_under_churn")
    unittest
    {
        import std.algorithm : sort, filter;
        import std.array : array;
        import std.conv : to;
        import std.format : format;

        Keyspace ks;
        scope (exit)
            ks.d.free();
        bool[string] live;
        ulong s = 12345;
        uint rnd(uint n)
        {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            return cast(uint)(s % n);
        }

        // reply "*N\r\n$len\r\nname\r\n..." -> names
        string[] names(string r)
        {
            import std.string : splitLines;

            string[] o;
            auto ls = r.splitLines;
            for (size_t i = 1; i + 1 < ls.length; i += 2)
                o ~= ls[i + 1];
            return o;
        }

        foreach (round; 0 .. 60)
        {
            // a burst of writes: new names, removals (ids get recycled), updates
            foreach (_; 0 .. 40)
            {
                auto nm = format("k%03d", rnd(400));
                if (rnd(3) == 0 && nm in live)
                {
                    ks.run("VREM", "r", nm);
                    live.remove(nm);
                }
                else
                {
                    ks.run("VADD", "r", "VALUES", "2", rnd(9).to!string, "1", nm);
                    live[nm] = true;
                }
            }
            auto want = live.keys.sort.array;
            // full listing
            names(ks.run("VRANGE", "r", "-", "+", "-1")).expect.to.equal(want);
            // paginate with exclusive continuation, page size 7
            string[] got;
            string cur = "-";
            for (;;)
            {
                auto page = names(ks.run("VRANGE", "r", cur, "+", "7"));
                got ~= page;
                if (page.length < 7)
                    break;
                cur = "(" ~ page[$ - 1];
            }
            got.expect.to.equal(want);
            // an inclusive bounded window
            auto lo = format("k%03d", rnd(400)), hi = format("k%03d", rnd(400));
            if (lo > hi)
            {
                auto t2 = lo;
                lo = hi;
                hi = t2;
            }
            names(ks.run("VRANGE", "r", "[" ~ lo, "[" ~ hi))
                .expect.to.equal(want.filter!(x => x >= lo && x <= hi).array);
        }
    }
}
