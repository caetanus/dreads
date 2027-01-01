/// XADD and XTRIM with KEEPREF, DELREF and ACKED, and the ranges of a stream: the answers, what is left in the stream and
/// what its two groups have pending are as in redis 8.10.2, and the same after a kill -9. [MODE,...]
module checks.stream_trims;

import lib, modes;
import core.time : MonoTime;
import std.range : chunks;
import std.regex : regex, replaceAll;

int run(Env e)
{
    return each(e, "stream-trims", ALL, (r, mode, port, srv) {
        auto c = new Client(port, 10.seconds);
        size_t n;
        foreach (l; ANSWERS.splitter('\n'))
        {
            setup(c, l[0] - '0', "x");
            auto p = l[2 .. $].findSplit(" -> ");
            auto got = c(p[0].split(" ")).toString;
            if (p[0].startsWith("XPENDING"))
                got = got.replaceAll(regex(`, :\d+, :`), ", :T, :");
            r.want(l[0 .. 2] ~ p[0], got ~ " # " ~ left(c, "x"), p[2]);
            n++;
        }
        r.want("questions asked", n, 198);

        // one stream named twice: the first time takes everything, and only that is answered
        c("FLUSHALL");
        c("XADD", "x", "1-1", "f", "v");
        c("XGROUP", "CREATE", "x", "g", 0);
        r.want("a stream twice", c("XREADGROUP", "GROUP", "g", "c", "STREAMS", "x", "x", ">", ">").toString, "[[x, [[1-1, [f, v]]]]]");
        sleep(30.msecs);
        auto again = c("XREADGROUP", "GROUP", "g", "d", "CLAIM", 20, "STREAMS", "x", "x", ">", ">");
        r.want("a stream twice, CLAIM", again.a.length, 1);
        r.want("and after it", c("ECHO", "y").toString, "y");

        // of a long stream, the newest without looking at all of it; and ACKED in one that has many held
        enum LONG = 50_000;
        c("FLUSHALL");
        foreach (part; iota(1, LONG + 1).chunks(1000))
            c.many(part.map!(i => ["XADD", "long", format("%d-1", i), "f", "v"]).array);
        c("XGROUP", "CREATE", "long", "g", 0);
        c("XREADGROUP", "GROUP", "g", "c", "COUNT", LONG, "STREAMS", "long", ">");
        foreach (part; iota(1, LONG + 1).filter!(i => i % 10).chunks(1000)) // each tenth stays pending
            c(["XACK", "long", "g"] ~ part.map!(i => format("%d-1", i)).array);
        auto start = MonoTime.currTime;
        foreach (i; 0 .. 2000)
            if (c("XREVRANGE", "long", "+", "-", "COUNT", 1).a.length != 1)
                r.fail("the newest");
        immutable took = (MonoTime.currTime - start).total!"msecs";
        r.want("2000 times the newest of 50000 in less than 2 s", took < 2000, true);
        r.want("trimmed", c("XTRIM", "long", "MAXLEN", 100, "ACKED").num, LONG * 9 / 10);
        r.want("held", c("XLEN", "long").num, LONG / 10);
        r.want("the first of them", c("XRANGE", "long", "-", "+", "COUNT", 2).toString, "[[10-1, [f, v]], [20-1, [f, v]]]");
        r.want("the last", c("XREVRANGE", "long", "+", "-", "COUNT", 1).toString, "[[50000-1, [f, v]]]");
        r.want("trimmed with what is pending", c("XTRIM", "long", "MAXLEN", 100, "DELREF").num, LONG / 10 - 100);
        r.want("pending", c("XPENDING", "long", "g").a[0].num, 100);

        string[] keys;
        foreach (i, how; ["ACKED", "DELREF", "KEEPREF"])
            foreach (m; 1 .. 4)
            {
                keys ~= format("%s%d", how, m);
                setup(c, m, keys[$ - 1]);
                c("XADD", keys[$ - 1], "MAXLEN", 3, how, "*", "f", "v");
                c("XTRIM", keys[$ - 1], how, "MINID", 7);
            }
        auto were = keys.map!(k => left(c, k)).array;
        if (srv is null)
            return;
        srv.stop();
        srv.start(false);
        writable(port);
        c = new Client(port, 10.seconds);
        foreach (i, k; keys)
            r.want(k ~ " after kill -9", left(c, k), were[i]);
        r.want("long after kill -9", c("XLEN", "long").num, 100);
    }, "--appendonly", "yes");
}

/// Eight entries; two groups that read and acknowledged some of them (2), one (1) or none; one deleted (3).
private void setup(Client c, int mode, string key)
{
    c("DEL", key);
    c("SET", "str", 1);
    c("DEL", "none");
    foreach (i; 1 .. 9)
        c("XADD", key, format("%d-1", i), "f", "v");
    if (mode >= 1)
    {
        c("XGROUP", "CREATE", key, "g", 0);
        c("XREADGROUP", "GROUP", "g", "c", "COUNT", 6, "STREAMS", key, ">");
        c("XACK", key, "g", "1-1", "2-1", "4-1");
    }
    if (mode >= 2)
    {
        c("XGROUP", "CREATE", key, "h", 0);
        c("XREADGROUP", "GROUP", "h", "c", "COUNT", 3, "STREAMS", key, ">");
        c("XACK", key, "h", "1-1", "3-1");
    }
    if (mode == 3)
        c("XDEL", key, "5-1");
}

/// The entries / what g has pending / and h.
private string left(Client c, string key)
{
    string ids(R r) { return r.err ? "no" : r.a.map!(e => e.a[0].s).join(" "); }
    return ids(c("XRANGE", key, "-", "+")) ~ " / " ~ ids(c("XPENDING", key, "g", "-", "+", 99)) ~ " / "
        ~ ids(c("XPENDING", key, "h", "-", "+", 99));
}

private immutable string ANSWERS = `0 XTRIM x MAXLEN 0 KEEPREF -> :8 #  / no / no
0 XTRIM x MAXLEN 0 DELREF -> :8 #  / no / no
0 XTRIM x MAXLEN 0 ACKED -> :8 #  / no / no
0 XTRIM x MAXLEN 3 KEEPREF -> :5 # 6-1 7-1 8-1 / no / no
0 XTRIM x MAXLEN 3 DELREF -> :5 # 6-1 7-1 8-1 / no / no
0 XTRIM x MAXLEN 3 ACKED -> :5 # 6-1 7-1 8-1 / no / no
0 XTRIM x MAXLEN 6 ACKED -> :2 # 3-1 4-1 5-1 6-1 7-1 8-1 / no / no
0 XTRIM x MAXLEN 7 ACKED -> :1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / no / no
0 XTRIM x MAXLEN 100 ACKED -> :0 # 1-1 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / no / no
0 XTRIM x MINID 4 ACKED -> :3 # 4-1 5-1 6-1 7-1 8-1 / no / no
0 XTRIM x MINID 5 ACKED -> :4 # 5-1 6-1 7-1 8-1 / no / no
0 XTRIM x MINID 99 ACKED -> :8 #  / no / no
0 XTRIM x MINID 4 DELREF -> :3 # 4-1 5-1 6-1 7-1 8-1 / no / no
0 XTRIM x MINID 99 DELREF -> :8 #  / no / no
0 XTRIM x MAXLEN ~ 3 ACKED -> :5 # 6-1 7-1 8-1 / no / no
0 XTRIM x MAXLEN ~ 3 DELREF -> :5 # 6-1 7-1 8-1 / no / no
0 XADD x MAXLEN 3 ACKED 9-1 f v -> 9-1 # 7-1 8-1 9-1 / no / no
0 XADD x MAXLEN 3 DELREF 9-1 f v -> 9-1 # 7-1 8-1 9-1 / no / no
0 XADD x MAXLEN 0 ACKED 9-1 f v -> 9-1 #  / no / no
0 XADD x MAXLEN 0 DELREF 9-1 f v -> 9-1 #  / no / no
0 XADD x ACKED 9-1 f v -> 9-1 # 1-1 2-1 3-1 4-1 5-1 6-1 7-1 8-1 9-1 / no / no
0 XADD x MINID 99 ACKED 9-1 f v -> 9-1 #  / no / no
0 XADD x MINID 99 DELREF 9-1 f v -> 9-1 #  / no / no
0 XADD x MINID 5 KEEPREF 9-1 f v -> 9-1 # 5-1 6-1 7-1 8-1 9-1 / no / no
0 XTRIM x DELREF MAXLEN 2 -> :6 # 7-1 8-1 / no / no
0 XTRIM x acked MAXLEN 2 -> :6 # 7-1 8-1 / no / no
1 XTRIM x MAXLEN 0 KEEPREF -> :8 #  / 3-1 5-1 6-1 / no
1 XTRIM x MAXLEN 0 DELREF -> :8 #  /  / no
1 XTRIM x MAXLEN 0 ACKED -> :3 # 3-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / no
1 XTRIM x MAXLEN 3 KEEPREF -> :5 # 6-1 7-1 8-1 / 3-1 5-1 6-1 / no
1 XTRIM x MAXLEN 3 DELREF -> :5 # 6-1 7-1 8-1 / 6-1 / no
1 XTRIM x MAXLEN 3 ACKED -> :3 # 3-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / no
1 XTRIM x MAXLEN 6 ACKED -> :2 # 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / no
1 XTRIM x MAXLEN 7 ACKED -> :1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / no
1 XTRIM x MAXLEN 100 ACKED -> :0 # 1-1 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / no
1 XTRIM x MINID 4 ACKED -> :2 # 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / no
1 XTRIM x MINID 5 ACKED -> :3 # 3-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / no
1 XTRIM x MINID 99 ACKED -> :3 # 3-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / no
1 XTRIM x MINID 4 DELREF -> :3 # 4-1 5-1 6-1 7-1 8-1 / 5-1 6-1 / no
1 XTRIM x MINID 99 DELREF -> :8 #  /  / no
1 XTRIM x MAXLEN ~ 3 ACKED -> :3 # 3-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / no
1 XTRIM x MAXLEN ~ 3 DELREF -> :5 # 6-1 7-1 8-1 / 6-1 / no
1 XADD x MAXLEN 3 ACKED 9-1 f v -> 9-1 # 3-1 5-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / no
1 XADD x MAXLEN 3 DELREF 9-1 f v -> 9-1 # 7-1 8-1 9-1 /  / no
1 XADD x MAXLEN 0 ACKED 9-1 f v -> 9-1 # 3-1 5-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / no
1 XADD x MAXLEN 0 DELREF 9-1 f v -> 9-1 #  /  / no
1 XADD x ACKED 9-1 f v -> 9-1 # 1-1 2-1 3-1 4-1 5-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / no
1 XADD x MINID 99 ACKED 9-1 f v -> 9-1 # 3-1 5-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / no
1 XADD x MINID 99 DELREF 9-1 f v -> 9-1 #  /  / no
1 XADD x MINID 5 KEEPREF 9-1 f v -> 9-1 # 5-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / no
1 XTRIM x DELREF MAXLEN 2 -> :6 # 7-1 8-1 /  / no
1 XTRIM x acked MAXLEN 2 -> :3 # 3-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / no
2 XTRIM x MAXLEN 0 KEEPREF -> :8 #  / 3-1 5-1 6-1 / 2-1
2 XTRIM x MAXLEN 0 DELREF -> :8 #  /  / 
2 XTRIM x MAXLEN 0 ACKED -> :1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
2 XTRIM x MAXLEN 3 KEEPREF -> :5 # 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
2 XTRIM x MAXLEN 3 DELREF -> :5 # 6-1 7-1 8-1 / 6-1 / 
2 XTRIM x MAXLEN 3 ACKED -> :1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
2 XTRIM x MAXLEN 6 ACKED -> :1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
2 XTRIM x MAXLEN 7 ACKED -> :1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
2 XTRIM x MAXLEN 100 ACKED -> :0 # 1-1 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
2 XTRIM x MINID 4 ACKED -> :1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
2 XTRIM x MINID 5 ACKED -> :1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
2 XTRIM x MINID 99 ACKED -> :1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
2 XTRIM x MINID 4 DELREF -> :3 # 4-1 5-1 6-1 7-1 8-1 / 5-1 6-1 / 
2 XTRIM x MINID 99 DELREF -> :8 #  /  / 
2 XTRIM x MAXLEN ~ 3 ACKED -> :1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
2 XTRIM x MAXLEN ~ 3 DELREF -> :5 # 6-1 7-1 8-1 / 6-1 / 
2 XADD x MAXLEN 3 ACKED 9-1 f v -> 9-1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / 2-1
2 XADD x MAXLEN 3 DELREF 9-1 f v -> 9-1 # 7-1 8-1 9-1 /  / 
2 XADD x MAXLEN 0 ACKED 9-1 f v -> 9-1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / 2-1
2 XADD x MAXLEN 0 DELREF 9-1 f v -> 9-1 #  /  / 
2 XADD x ACKED 9-1 f v -> 9-1 # 1-1 2-1 3-1 4-1 5-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / 2-1
2 XADD x MINID 99 ACKED 9-1 f v -> 9-1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / 2-1
2 XADD x MINID 99 DELREF 9-1 f v -> 9-1 #  /  / 
2 XADD x MINID 5 KEEPREF 9-1 f v -> 9-1 # 5-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / 2-1
2 XTRIM x DELREF MAXLEN 2 -> :6 # 7-1 8-1 /  / 
2 XTRIM x acked MAXLEN 2 -> :1 # 2-1 3-1 4-1 5-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 0 KEEPREF -> :7 #  / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 0 DELREF -> :7 #  / 5-1 / 
3 XTRIM x MAXLEN 0 ACKED -> :1 # 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 3 KEEPREF -> :4 # 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 3 DELREF -> :4 # 6-1 7-1 8-1 / 5-1 6-1 / 
3 XTRIM x MAXLEN 3 ACKED -> :1 # 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 6 ACKED -> :1 # 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 7 ACKED -> :0 # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 100 ACKED -> :0 # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MINID 4 ACKED -> :1 # 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MINID 5 ACKED -> :1 # 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MINID 99 ACKED -> :1 # 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MINID 4 DELREF -> :3 # 4-1 6-1 7-1 8-1 / 5-1 6-1 / 
3 XTRIM x MINID 99 DELREF -> :7 #  / 5-1 / 
3 XTRIM x MAXLEN ~ 3 ACKED -> :1 # 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN ~ 3 DELREF -> :4 # 6-1 7-1 8-1 / 5-1 6-1 / 
3 XADD x MAXLEN 3 ACKED 9-1 f v -> 9-1 # 2-1 3-1 4-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / 2-1
3 XADD x MAXLEN 3 DELREF 9-1 f v -> 9-1 # 7-1 8-1 9-1 / 5-1 / 
3 XADD x MAXLEN 0 ACKED 9-1 f v -> 9-1 # 2-1 3-1 4-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / 2-1
3 XADD x MAXLEN 0 DELREF 9-1 f v -> 9-1 #  / 5-1 / 
3 XADD x ACKED 9-1 f v -> 9-1 # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / 2-1
3 XADD x MINID 99 ACKED 9-1 f v -> 9-1 # 2-1 3-1 4-1 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / 2-1
3 XADD x MINID 99 DELREF 9-1 f v -> 9-1 #  / 5-1 / 
3 XADD x MINID 5 KEEPREF 9-1 f v -> 9-1 # 6-1 7-1 8-1 9-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x DELREF MAXLEN 2 -> :5 # 7-1 8-1 / 5-1 / 
3 XTRIM x acked MAXLEN 2 -> :1 # 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XPENDING x g zz + abc -> -ERR value is not an integer or out of range # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XPENDING x g - + abc -> -ERR value is not an integer or out of range # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XPENDING x g zz + 1 -> -ERR Invalid stream ID specified as stream command argument # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XPENDING nokey g - + abc -> -ERR value is not an integer or out of range # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XPENDING x nog - zz 1 -> -ERR Invalid stream ID specified as stream command argument # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XPENDING x g IDLE x zz + abc -> -ERR value is not an integer or out of range # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XPENDING x g - + -1 -> [] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XPENDING x g - + 0 -> [] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x - + COUNT x -> -ERR value is not an integer or out of range # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x - + COUNT 1 FOO -> -ERR syntax error # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x zz + FOO -> -ERR Invalid stream ID specified as stream command argument # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x (- + -> -ERR Invalid stream ID specified as stream command argument # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x ( + -> -ERR Invalid stream ID specified as stream command argument # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x (1-1 + -> [[2-1, [f, v]], [3-1, [f, v]], [4-1, [f, v]], [6-1, [f, v]], [7-1, [f, v]], [8-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x - (3-1 -> [[1-1, [f, v]], [2-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x (18446744073709551615-18446744073709551615 + -> -ERR invalid start ID for the interval # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x - (0-0 -> -ERR invalid end ID for the interval # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XREVRANGE x (0-0 - -> -ERR invalid end ID for the interval # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XREVRANGE x + (18446744073709551615-18446744073709551615 -> -ERR invalid start ID for the interval # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x + - -> [] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XREVRANGE x - + -> [] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x 1-1 1-1 -> [[1-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x 2 3 -> [[2-1, [f, v]], [3-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x 2-2 4-0 -> [[3-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XREVRANGE x 4 2 -> [[4-1, [f, v]], [3-1, [f, v]], [2-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XREVRANGE x (4-1 (2-1 -> [[3-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XREVRANGE x 4 2 COUNT 2 -> [[4-1, [f, v]], [3-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x 2 4 COUNT 2 -> [[2-1, [f, v]], [3-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x 8 9 -> [[8-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x 9 + -> [] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XREVRANGE x + 8 -> [[8-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x 0 0 -> [] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x 5 3 -> [] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x - + COUNT 9223372036854775807 -> [[1-1, [f, v]], [2-1, [f, v]], [3-1, [f, v]], [4-1, [f, v]], [6-1, [f, v]], [7-1, [f, v]], [8-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XREVRANGE x + - COUNT 1 -> [[8-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 1 FOO 1 MAXLEN 3 -> -ERR syntax error # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN x MAXLEN 3 -> -ERR value is not an integer or out of range # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN = 1 LIMIT 0 -> -ERR syntax error, LIMIT cannot be used without the special ~ option # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 1 LIMIT 0 -> -ERR syntax error, LIMIT cannot be used without the special ~ option # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x LIMIT 5 -> -ERR syntax error, LIMIT cannot be used without specifying a trimming strategy # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XADD x MAXLEN 1 MINID 1 * f v -> -ERR syntax error, MAXLEN and MINID options at the same time are not compatible # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XADD x MAXLEN 1 LIMIT 1 * f v -> -ERR syntax error, LIMIT cannot be used without the special ~ option # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XADD x LIMIT 5 * f v -> -ERR syntax error, LIMIT cannot be used without specifying a trimming strategy # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x -> -ERR wrong number of arguments for 'xtrim' command # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN -> -ERR wrong number of arguments for 'xtrim' command # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN ~ -> -ERR value is not an integer or out of range # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN = -> -ERR value is not an integer or out of range # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MINID ~ 1-* -> -ERR Invalid stream ID specified as stream command argument # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XADD x NOMKSTREAM MAXLEN 1 -> -ERR wrong number of arguments for 'xadd' command # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 1 KEEPREF -> :6 # 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x KEEPREF MAXLEN 1 -> :6 # 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x KEEPREF DELREF MAXLEN 1 -> -ERR syntax error # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x KEEPREF KEEPREF MAXLEN 1 -> -ERR syntax error # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x DELREF -> -ERR wrong number of arguments for 'xtrim' command # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x DELREF ACKED -> -ERR syntax error # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x DELREF FOO -> -ERR syntax error # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XADD x ACKED 9-9 f v -> 9-9 # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 9-9 / 3-1 5-1 6-1 / 2-1
3 XADD x DELREF ACKED 9-9 f v -> -ERR Invalid stream ID specified as stream command argument # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XADD x ACKED -> -ERR wrong number of arguments for 'xadd' command # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XADD x MAXLEN 2 ACKED -> -ERR wrong number of arguments for 'xadd' command # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XADD x ACKED MAXLEN 2 9-9 f v -> 9-9 # 2-1 3-1 4-1 6-1 7-1 8-1 9-9 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN ACKED 1 -> -ERR value is not an integer or out of range # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x FOO 1 -> -ERR syntax error # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM str MAXLEN 1 -> -WRONGTYPE Operation against a key holding the wrong kind of value # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM none MAXLEN 1 -> :0 # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XADD str MAXLEN 1 9-9 f v -> -WRONGTYPE Operation against a key holding the wrong kind of value # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XADD none NOMKSTREAM MAXLEN 0 ACKED 9-9 f v -> nil # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XCLAIM x g c x 1-1 -> -ERR Invalid min-idle-time argument for XCLAIM # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XAUTOCLAIM x g c x 0 -> -ERR Invalid min-idle-time argument for XAUTOCLAIM # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x - + COUNT 0 -> nil # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x - + COUNT -1 -> nil # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XREVRANGE x + - COUNT 0 -> nil # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XREVRANGE x + - COUNT -5 -> nil # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE none - + COUNT 0 -> [] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE none - + -> [] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x zz + COUNT 0 -> -ERR Invalid stream ID specified as stream command argument # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x - + COUNT -> -ERR syntax error # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x - + FOO 1 -> -ERR syntax error # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x - + COUNT 1 COUNT 0 -> nil # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XREVRANGE x + - COUNT 1 COUNT 0 -> nil # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XRANGE x - + COUNT 0 COUNT 2 -> [[1-1, [f, v]], [2-1, [f, v]]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN -1 -> -ERR The MAXLEN argument must be >= 0. # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN ~ -1 -> -ERR The MAXLEN argument must be >= 0. # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XADD x MAXLEN = -1 9-9 f v -> -ERR The MAXLEN argument must be >= 0. # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN ~ 1 LIMIT -1 -> -ERR The LIMIT argument must be >= 0. # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 1 LIMIT 5 -> -ERR syntax error, LIMIT cannot be used without the special ~ option # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN ~ 1 LIMIT x -> -ERR value is not an integer or out of range # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 1 MAXLEN 2 -> -ERR syntax error, MAXLEN and MINID options at the same time are not compatible # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 1 MINID 2 -> -ERR syntax error, MAXLEN and MINID options at the same time are not compatible # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XTRIM x MAXLEN 1 FOO -> -ERR syntax error # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XCLAIM x g c -5 1-1 -> [] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XAUTOCLAIM x g c -5 0 -> [0-0, [[3-1, [f, v]], [6-1, [f, v]]], [5-1]] # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 6-1 / 2-1
3 XAUTOCLAIM x g c 0 0 COUNT 0 -> -ERR COUNT must be > 0 # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1
3 XAUTOCLAIM x g c 0 0 COUNT -1 -> -ERR COUNT must be > 0 # 1-1 2-1 3-1 4-1 6-1 7-1 8-1 / 3-1 5-1 6-1 / 2-1`;
