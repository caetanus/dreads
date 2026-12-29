/// A command that ends before its options do is answered for what it says, never for what an earlier
/// command left behind it, and in its place among others; a float of any size comes back whole.
module checks.cut_short;

import lib, raw, state;
import std.path : buildPath;

/// Each is asked whole and then cut after every one of its arguments.
private immutable FORMS = [
    `SET s v NX GET EX 100`, `SET s v XX PXAT 99999999999999`, `GETEX s EX 100`, `LPOS l a RANK 1 COUNT 1 MAXLEN 9`,
    `LMPOP 1 l0 LEFT COUNT 1`, `LMOVE l0 l1 LEFT RIGHT`, `LINSERT l0 BEFORE a b`, `LCS s s IDX MINMATCHLEN 1 WITHMATCHLEN`,
    `ZRANGE z 0 9 BYSCORE LIMIT 0 1 WITHSCORES`, `ZRANGE z - + BYLEX LIMIT 0 1`, `ZRANGE z 9 0 BYSCORE REV LIMIT 0 1`,
    `ZRANGEBYSCORE z 0 9 WITHSCORES LIMIT 0 1`, `ZREVRANGEBYSCORE z 9 0 LIMIT 0 1`, `ZRANGEBYLEX z - + LIMIT 0 1`,
    `ZREVRANGEBYLEX z + - LIMIT 0 1`, `ZRANGESTORE z1 z 0 9 BYSCORE LIMIT 0 1`, `ZADD z0 XX CH INCR 1 a`,
    `ZADD z0 GT CH 1 a 2 b`, `ZUNION 2 z z WEIGHTS 1 1 AGGREGATE SUM WITHSCORES`, `ZINTER 1 z WEIGHTS 1 AGGREGATE MIN`,
    `ZINTERCARD 1 z LIMIT 1`, `ZUNIONSTORE z1 2 z z WEIGHTS 1 1 AGGREGATE MAX`, `ZMPOP 1 z0 MIN COUNT 1`,
    `ZRANK z a WITHSCORE`, `SINTERCARD 1 t LIMIT 1`, `SCAN 0 MATCH zz* COUNT 1 TYPE string`, `SSCAN t 0 MATCH z COUNT 1`,
    `HSCAN h 0 MATCH z COUNT 1 NOVALUES`, `HEXPIRE h 100 NX FIELDS 1 a`, `HGETEX h EX 100 FIELDS 1 a`,
    `HSETEX h FNX EX 100 FIELDS 1 a 1`, `HTTL h FIELDS 1 a`, `HGETDEL h FIELDS 1 zz`, `EXPIRE s 1000 XX`,
    `BITFIELD b GET u8 0 SET u8 0 1 OVERFLOW SAT INCRBY u8 0 1`, `BITFIELD_RO b GET u8 0`, `BITPOS b 1 0 1 BIT`,
    `BITCOUNT b 0 1 BIT`, `BITOP AND b1 b b`, `BITOP DIFF b1 b s`, `BITOP ONE b1 b s`, `SORT l BY nosort LIMIT 0 1 GET # ALPHA DESC`, `SORT_RO l LIMIT 0 1 ALPHA`,
    `COPY s s2 DB 0 REPLACE`, `RESTORE r 0 x REPLACE IDLETIME 1 FREQ 1`,
    `GEOADD g NX CH 1 1 a 2 2 b`, `GEOSEARCH g FROMLONLAT 1 1 BYRADIUS 9 km ASC COUNT 1 ANY WITHCOORD`,
    `GEOSEARCH g FROMMEMBER a BYBOX 9 9 km DESC COUNT 1 WITHDIST`, `GEORADIUS g 1 1 9 km COUNT 1 ANY STORE g1`,
    `GEORADIUSBYMEMBER g a 9 km WITHDIST COUNT 1`, `GEOSEARCHSTORE g1 g FROMMEMBER a BYRADIUS 9 km COUNT 1 STOREDIST`,
    `XADD x0 NOMKSTREAM MAXLEN = 5 LIMIT 1 7-1 a b`, `XADD x0 MINID ~ 1 LIMIT 1 7-1 a b`, `XTRIM x MAXLEN ~ 9 LIMIT 1`,
    `XRANGE x - + COUNT 1`, `XREVRANGE x + - COUNT 1`, `XREAD COUNT 1 STREAMS x 0`, `XREADGROUP GROUP gr c COUNT 1 NOACK STREAMS x 0`,
    `XPENDING x gr IDLE 1 - + 1 c`, `XCLAIM x gr c 0 1-1 IDLE 1 TIME 1 RETRYCOUNT 1 FORCE JUSTID LASTID 1-1`,
    `XAUTOCLAIM x gr c 0 0 COUNT 1 JUSTID`, `XGROUP CREATE x gz 0 MKSTREAM ENTRIESREAD 1`, `XGROUP SETID x gr 0 ENTRIESREAD 1`,
    `XINFO STREAM x FULL COUNT 1`, `XSETID x 9-9 ENTRIESADDED 9 MAXDELETEDID 1-1`, `OBJECT ENCODING s`, `MEMORY USAGE s SAMPLES 1`,
    `VADD v REDUCE 2 VALUES 3 1 2 3 a CAS Q8 EF 9 SETATTR 1 M 9`, `VADD v0 VALUES 2 1 2 a NOQUANT EF 9 M 9`,
    `VSIM v VALUES 2 1 0 WITHSCORES COUNT 1 EPSILON 1 EF 9 FILTER .a FILTER-EF 9 TRUTH NOTHREAD`, `VSIM v ELE a COUNT 1`,
    `VRANGE v - + 1`, `VLINKS v a WITHSCORES`, `JSON.GET j INDENT 1 NEWLINE 1 SPACE 1 $.a`, `JSON.SET j $.n 1 NX`,
    `JSON.ARRINDEX j $.a 1 0 9`, `JSON.ARRPOP j $.a 0`, `JSON.ARRTRIM j $.a 0 9`, `JSON.ARRINSERT j $.a 0 1`,
    `FT.SEARCH ix * LIMIT 0 1 SORTBY n ASC RETURN 1 a DIALECT 2`, `FT.SEARCH ix * RETURN 3 a AS b PARAMS 2 k 1 DIALECT 2`,
    `FT.SEARCH ix * SUMMARIZE FIELDS 1 a FRAGS 1 LEN 1 SEPARATOR x HIGHLIGHT FIELDS 1 a TAGS x y`,
    `FT.SEARCH ix * FILTER n 0 9 GEOFILTER g 1 1 9 km INKEYS 1 h INFIELDS 1 a SLOP 1 TIMEOUT 9 LANGUAGE english`,
    `FT.AGGREGATE ix * LOAD 1 @n APPLY @n AS m FILTER @m>0 GROUPBY 1 @m REDUCE COUNT 0 AS c SORTBY 2 @c ASC MAX 1 LIMIT 0 1`,
    `FT.CREATE iy ON HASH PREFIX 1 q FILTER @a LANGUAGE english SCORE 1 STOPWORDS 1 a SCHEMA a AS b TEXT WEIGHT 1 PHONETIC dm:en`,
    `FT.CREATE iz SCHEMA v VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2`, `FT.CREATE iw SCHEMA t TAG SEPARATOR , CASESENSITIVE`,
    `FT.PROFILE ix SEARCH LIMITED QUERY *`, `FT.SPELLCHECK ix hello DISTANCE 1 TERMS INCLUDE d`, `FT.SUGADD sg a 1 INCR PAYLOAD p`,
    `FT.SUGGET sg a FUZZY WITHSCORES WITHPAYLOADS MAX 1`, `FT.ALTER ix SCHEMA ADD zz TEXT`, `FT.EXPLAIN ix * DIALECT 2`,
    `CLIENT KILL TYPE pubsub SKIPME yes`, `CLIENT TRACKING off REDIRECT 0`, `COMMAND GETKEYS GET a`,
    `COMMAND LIST FILTERBY PATTERN zz*`, `PFCOUNT p p`, `PFMERGE p1 p`, `MSETEX 1 s v EX 100`,
];

private immutable SEED = [
    `SET s v`, `RPUSH l a b c`, `RPUSH l0 a b c a b c`, `HSET h a 1 b 2`, `SADD t a b c`, `ZADD z 1 a 2 b 3 c`,
    `ZADD z0 1 a 2 b 3 c`, `SET b ab`, `GEOADD g 1 1 a 1.01 1.01 b`, `XADD x 1-1 a b`, `XADD x0 1-1 a b`,
    `XGROUP CREATE x gr 0`, `VADD v VALUES 2 1 0 a`, `JSON.SET j $ {"a":[1,2,3],"n":1}`, `PFADD p a`, `FT.SUGADD sg ab 1`,
    `FT.CREATE ix PREFIX 1 h SCHEMA a TEXT n NUMERIC SORTABLE`,
];

/// What lies behind the command: arguments of an earlier one.
private string[] behind(string what)
{
    return "EXISTS" ~ what.repeat(40).array;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("cut-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port);
    scope (exit) c.close;
    size_t asked;
    auto marks = iota(8).map!(i => "mark" ~ i.to!string).array;
    auto others = marks.map!(m => q("GET", m)).array;

    string answer(string[] cut, string left)
    {
        c.many([q("FLUSHALL")]);
        c.many(SEED.map!(x => x.split(" ")).array);
        c.many(marks.map!(m => q("SET", m, m)).array);
        c.many([behind(left)]);
        if (left != "burst")
            return c.many([cut])[0].toString; // (alone: what is behind it is what was there)
        // among others, of every shard: each has its own answer, in its own place
        auto r = c.many(others ~ [cut] ~ others).map!(x => x.toString).array;
        if (r[0 .. others.length] != marks || r[$ - others.length .. $] != marks)
            rep.fail(cut.join(" ") ~ ": out of order in a burst: " ~ r.to!string);
        return r[others.length];
    }

    foreach (form; FORMS)
    {
        auto w = form.split(" ");
        // (a whole FT.PROFILE tells how long it took)
        foreach (n; 2 .. w.length + (w[0] != "FT.PROFILE"))
        {
            auto cut = w[0 .. n];
            string first;
            foreach (left; ["1", "zz", "*", "burst"])
            {
                asked++;
                try
                {
                    immutable got = answer(cut, left);
                    if (first is null)
                        first = got;
                    else
                        rep.want(cut.join(" ") ~ " (behind it: " ~ left ~ ")", got, first);
                }
                catch (Exception x)
                {
                    rep.fail(cut.join(" ") ~ ": " ~ x.msg);
                    if (!s.running)
                        s.start(true).up;
                    c = new Client(port);
                    break;
                }
            }
        }
    }

    // floats: every digit, and what is stored can be added to
    foreach (cmd; [q("INCRBYFLOAT", "f"), q("HINCRBYFLOAT", "hf", "f")])
        foreach (n; [100, 308, 4000, 4931])
        {
            try
            {
                c.many([q("DEL", cmd[1])]);
                auto r = c.many([cmd ~ ("1e" ~ n.to!string), cmd ~ "0", cmd ~ ("-1e" ~ n.to!string)]).map!(x => x.toString).array;
                rep.want(cmd[0] ~ " 1e" ~ n.to!string ~ ": digits", r[0].count!(x => x >= '0' && x <= '9'), r[0].length);
                rep.want(cmd[0] ~ " 1e" ~ n.to!string ~ ": size", r[0].length == n + 1 || r[0].length == n, true);
                rep.want(cmd[0] ~ " 1e" ~ n.to!string ~ " + 0", r[1], r[0]);
                rep.want(cmd[0] ~ " 1e" ~ n.to!string ~ " - itself", r[2], "0");
            }
            catch (Exception x)
            {
                rep.fail(cmd[0] ~ " 1e" ~ n.to!string ~ ": " ~ x.msg);
                if (!s.running)
                    s.start(true).up;
                c = new Client(port);
            }
        }
    note(asked.to!string ~ " questions");
}

int run(Env e) { return eachMode(e, ["1", "4", "t4"], 1, &one); }
