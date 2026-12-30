/// MAXCOUNT and MAXSIZE of XREAD and XREADGROUP answer as redis 8.10.2 did, and what a group was given is the same
/// after a kill -9, whatever the protocol of the client. [MODE,...]
module checks.read_limits;

import lib, modes;
import std.regex : regex, replaceAll;

int run(Env e)
{
    return each(e, "read-limits", ALL, (r, mode, port, srv) {
        auto c = new Client(port, 10.seconds);
        size_t n;
        foreach (i, part; ANSWERS)
        {
            setup(c, i > 0);
            foreach (l; part.splitter('\n'))
            {
                auto p = l.findSplit(" -> ");
                auto got = c(p[0].split(" ")).toString;
                r.want(p[0], p[0].startsWith("XPENDING") ? got.replaceAll(regex(`, :\d+, :`), ", :T, :") : got, p[2]);
                n++;
            }
        }
        r.want("questions asked", n, 232);
        // of a group, the size is as in RESP2: who reads the log has no client to know the protocol of
        enum KEYS = 40;
        c("FLUSHALL");
        auto c3 = new Client(port, 10.seconds);
        c3("HELLO", 3);
        string[] all(Client c) { return iota(KEYS).map!(k => c("XPENDING", format("{t}%d", k), "g").toString).array; }
        foreach (k; 0 .. KEYS)
        {
            immutable key = format("{t}%d", k);
            foreach (id; 1 .. 5)
                c("XADD", key, format("%d-1", id), "f", "v");
            c("XGROUP", "CREATE", key, "g", 0);
            (k % 2 ? c : c3)("XREADGROUP", "GROUP", "g", "c", "MAXSIZE", 40 + 2 * (k / 2), "STREAMS", key, ">");
        }
        auto were = all(c);
        foreach (k; 0 .. KEYS / 2)
            r.want(format("MAXSIZE %d in RESP3 and in RESP2", 40 + 2 * k), were[2 * k], were[2 * k + 1]);
        r.want("different sizes give different numbers", were.dup.sort.uniq.count, 3);
        if (srv is null)
            return;
        srv.stop();
        srv.start(false);
        writable(port);
        r.want("pending after kill -9", all(new Client(port, 10.seconds)), were);
    }, "--appendonly", "yes");
}

private void setup(Client c, bool group)
{
    c("FLUSHALL");
    foreach (k; ["{t}a", "{t}b"])
        foreach (i; 1 .. 5)
            c("XADD", k, format("%d-1", i), "f", "v".repeat(10 * i).join);
    if (!group)
        return;
    c("XGROUP", "CREATE", "{t}a", "g", 0);
    c("XGROUP", "CREATE", "{t}b", "g", 0);
    c("XREADGROUP", "GROUP", "g", "c", "COUNT", 2, "STREAMS", "{t}a", "{t}b", ">", ">");
    c("XREADGROUP", "GROUP", "g", "d", "COUNT", 1, "STREAMS", "{t}a", ">");
    c("XDEL", "{t}a", "2-1");
}

private immutable string[] ANSWERS = [
    `XREAD MAXCOUNT 3 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXCOUNT 6 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXCOUNT 0 STREAMS {t}a {t}b 0 0 -> -ERR MAXCOUNT must be a positive integer
XREAD MAXCOUNT -1 STREAMS {t}a {t}b 0 0 -> -ERR MAXCOUNT must be a positive integer
XREAD MAXCOUNT x STREAMS {t}a {t}b 0 0 -> -ERR value is not an integer or out of range
XREAD MAXCOUNT 1.5 STREAMS {t}a {t}b 0 0 -> -ERR value is not an integer or out of range
XREAD MAXSIZE 0 STREAMS {t}a {t}b 0 0 -> -ERR MAXSIZE must be a positive integer
XREAD MAXSIZE x STREAMS {t}a {t}b 0 0 -> -ERR value is not an integer or out of range
XREAD COUNT 2 MAXCOUNT 3 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[1-1, [f, vvvvvvvvvv]]]]]
XREAD COUNT 5 MAXCOUNT 2 STREAMS {t}a {t}b 0 0 -> -ERR MAXCOUNT must be greater than or equal to COUNT
XREAD COUNT 2 MAXCOUNT 2 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXCOUNT 2 MAXCOUNT 4 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXCOUNT STREAMS {t}a {t}b 0 0 -> -ERR value is not an integer or out of range
XREAD MAXSIZE STREAMS {t}a {t}b 0 0 -> -ERR value is not an integer or out of range
XREAD MAXCOUNT 3 BLOCK 10 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXCOUNT 9223372036854775807 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXCOUNT 9223372036854775808 STREAMS {t}a {t}b 0 0 -> -ERR value is not an integer or out of range
XREAD COUNT 0 MAXCOUNT 3 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD COUNT -1 MAXCOUNT 3 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD COUNT -1 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD NOACK STREAMS {t}a {t}b 0 0 -> -ERR The NOACK option is only supported by XREADGROUP. You called XREAD instead.
XREAD GROUP g c STREAMS {t}a {t}b 0 0 -> -ERR The GROUP option is only supported by XREADGROUP. You called XREAD instead.
XREAD CLAIM 5 MAXCOUNT 0 STREAMS {t}a {t}b 0 0 -> -ERR The CLAIM option is only supported by XREADGROUP. You called XREAD instead.
XREAD BLOCK -1 STREAMS {t}a {t}b 0 0 -> -ERR timeout is negative
XREAD BLOCK x STREAMS {t}a {t}b 0 0 -> -ERR timeout is not an integer or out of range
XREAD MAXCOUNT 5 MAXSIZE 100 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 1 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]]]]]
XREAD MAXSIZE 54 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]]]]]
XREAD MAXSIZE 55 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]]]]]
XREAD MAXSIZE 56 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 57 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 106 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 107 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 108 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 167 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 168 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 169 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 170 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 218 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 219 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 220 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 232 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 233 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 234 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 235 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 236 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 237 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 238 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 239 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 240 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 280 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[1-1, [f, vvvvvvvvvv]]]]]
XREAD MAXSIZE 300 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 350 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 400 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 9000 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]], [3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXCOUNT 2 COUNT 5 STREAMS {t}a -> -ERR Unbalanced 'xread' list of streams: for each stream key an ID, '+', or '$' must be specified.
XREAD MAXCOUNT 2 COUNT 5 STREAMS {t}a zz -> -ERR MAXCOUNT must be greater than or equal to COUNT
XREAD MAXCOUNT 3 -> -ERR wrong number of arguments for 'xread' command
XREAD MAXCOUNT 3 STREAMS -> -ERR syntax error
XREAD STREAMS {t}a > -> -ERR The > ID can be specified only when calling XREADGROUP using the GROUP <group> <consumer> option.
XREAD MAXCOUNT 1 STREAMS {t}a {t}b + + -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XREAD MAXSIZE 90 STREAMS {t}a {t}b + + -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, []]]
XREAD maxcount 1 maxsize 5 streams {t}none {t}a 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]]]]]
XREAD MAXCOUNT 1 STREAMS {t}a $ -> nil`,
    `XREADGROUP GROUP g c MAXCOUNT 1 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXCOUNT 1 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXCOUNT 1 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXCOUNT 1 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXCOUNT 2 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXCOUNT 2 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXCOUNT 2 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXCOUNT 2 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1], [4-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXCOUNT 3 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1], [4-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXCOUNT 3 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, [[1-1, [f, vvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXCOUNT 3 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXCOUNT 3 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1], [4-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 1 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 1 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 1 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 1 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 70 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 70 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 70 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 70 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 85 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 85 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, []]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 85 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, []]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 85 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 100 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, []]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 100 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, [[1-1, [f, vvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 100 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 100 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1], [4-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 120 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 120 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, [[1-1, [f, vvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 120 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 120 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1], [4-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 200 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1], [4-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 200 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :2]]`,
    `XREADGROUP GROUP g c MAXSIZE 200 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1], [4-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c MAXSIZE 200 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1], [4-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c COUNT 1 MAXCOUNT 2 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c COUNT 1 MAXCOUNT 2 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]]]], [{t}b, [[1-1, [f, vvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c COUNT 1 MAXCOUNT 2 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c COUNT 1 MAXCOUNT 2 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c COUNT 2 MAXSIZE 160 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c COUNT 2 MAXSIZE 160 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, [[1-1, [f, vvvvvvvvvv]], [2-1, [f, vvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :2]]`,
    `XREADGROUP GROUP g c COUNT 2 MAXSIZE 160 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1], [4-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c COUNT 2 MAXSIZE 160 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1], [4-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c NOACK MAXCOUNT 2 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c NOACK MAXCOUNT 2 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c NOACK MAXCOUNT 2 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c NOACK MAXCOUNT 2 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c BLOCK 5 MAXCOUNT 2 STREAMS {t}a {t}b > > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1], [4-1, c, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c BLOCK 5 MAXCOUNT 2 STREAMS {t}a {t}b 0 0 -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c BLOCK 5 MAXCOUNT 2 STREAMS {t}a {t}b 0 > -> [[{t}a, [[1-1, [f, vvvvvvvvvv]], [2-1, nil]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :2], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c BLOCK 5 MAXCOUNT 2 STREAMS {t}a {t}b 9 > -> [[{t}a, []], [{t}b, [[3-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]], [4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]
XPENDING {t}a g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, d, :T, :1]]
XPENDING {t}b g - + 9 -> [[1-1, c, :T, :1], [2-1, c, :T, :1], [3-1, c, :T, :1], [4-1, c, :T, :1]]`,
    `XREADGROUP GROUP g c COUNT 5 MAXCOUNT 2 STREAMS {t}a > -> -ERR MAXCOUNT must be greater than or equal to COUNT
XREADGROUP GROUP g c MAXCOUNT 0 STREAMS {t}a > -> -ERR MAXCOUNT must be a positive integer
XREADGROUP GROUP g c MAXSIZE 0 STREAMS {t}a > -> -ERR MAXSIZE must be a positive integer
XREADGROUP GROUP g c MAXSIZE x STREAMS {t}a > -> -ERR value is not an integer or out of range
XREADGROUP GROUP g c MAXCOUNT 2 COUNT 5 STREAMS none > -> -ERR MAXCOUNT must be greater than or equal to COUNT
XREADGROUP GROUP g c MAXCOUNT 2 COUNT 5 STREAMS {t}a zz -> -ERR MAXCOUNT must be greater than or equal to COUNT
XREADGROUP GROUP g c MAXCOUNT 3 STREAMS -> -ERR syntax error
XREADGROUP GROUP g c MAXCOUNT 3 X STREAMS {t}a > -> -ERR syntax error
XREADGROUP GROUP g c BLOCK -1 STREAMS {t}a > -> -ERR timeout is negative
XREADGROUP GROUP g c STREAMS {t}a $ -> -ERR The $ ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The $ ID would just return an empty result set.
XREADGROUP GROUP g c STREAMS {t}a + -> -ERR The + ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The + ID would just return an empty result set.
XREADGROUP GROUP g c COUNT -1 STREAMS {t}a > -> [[{t}a, [[4-1, [f, vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv]]]]]`];
