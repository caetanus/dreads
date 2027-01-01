/// Two keys that do not live together: a command on both answers what one shard answers, or that it cannot
/// (CROSSSLOT); never as if one of them were not there. With a {tag} they do, and all is answered. Every command of two keys or more, alone, in a
/// transaction and in a script. [MODE,...]
module checks.cross_keys;

import lib;
import modes;

/// `A` and `B` are the keys, `D` where the result goes; what is before the bar makes them.
private enum string[] CASES = [
        "SET A ohmytext;SET B mynewtext|LCS A B", "SET A ohmytext;SET B mynewtext|LCS A B LEN", "SET A ohmytext;SET B mynewtext|LCS A B IDX",
        "SET A 1;SET B 2|MGET A B", "SET A 1;SET B 2|DEL A B", "SET A 1;SET B 2|UNLINK A B", "SET A 1;SET B 2|EXISTS A B",
        "SET A 1;SET B 2|TOUCH A B", "|MSET A 1 B 2", "SET B 1|MSETNX A 1 B 2", "|MSETNX A 1 B 2", "SET B 1|MSETEX 2 A 1 B 2 NX",
        "SET A 1|RENAME A B", "SET A 1;SET B 2|RENAMENX A B", "SET A 1;SET B 2|COPY A B", "SET A 1|COPY A B REPLACE",
        "SET A abc;SET B abd|BITOP AND D A B", "SET A abc;SET B abd|BITOP OR A B", "PFADD A 1 2;PFADD B 3|PFCOUNT A B",
        "PFADD A 1 2;PFADD B 3|PFMERGE D A B", "PFADD A 1 2;PFADD B 3|PFMERGE A B",
        "RPUSH A 1 2;RPUSH B 3|LMOVE A B LEFT LEFT", "RPUSH A 1 2;RPUSH B 3|RPOPLPUSH A B", "RPUSH A 1 2;RPUSH B 3|BRPOPLPUSH A B 1",
        "RPUSH A 1 2;RPUSH B 3|BLMOVE A B LEFT LEFT 1", "RPUSH B 3|LMPOP 2 A B LEFT", "RPUSH B 3|BLMPOP 1 2 A B LEFT", "RPUSH B 3|BLPOP A B 1",
        "RPUSH B 3|BRPOP A B 1", "SADD A 1 2;SADD B 2|SMOVE A B 1", "SADD A 1 2;SADD B 2|SDIFF A B", "SADD A 1 2;SADD B 2|SINTER A B",
        "SADD A 1;SADD B 1|SUNION A B", "SADD A 1 2;SADD B 2|SINTERCARD 2 A B", "SADD A 1 2;SADD B 2|SDIFFSTORE D A B",
        "SADD A 1 2;SADD B 2|SINTERSTORE D A B", "SADD A 1 2;SADD B 2|SUNIONSTORE D A B", "SADD A 1 2;SADD B 2|SUNIONSTORE A B",
        "ZADD A 1 x 2 y;ZADD B 1 x|ZDIFF 2 A B", "ZADD A 1 x 2 y;ZADD B 1 x|ZINTER 2 A B", "ZADD A 1 x 2 y;ZADD B 1 x|ZUNION 2 A B",
        "ZADD A 1 x 2 y;ZADD B 1 x|ZINTERCARD 2 A B", "ZADD A 1 x 2 y;ZADD B 1 x|ZDIFFSTORE D 2 A B", "ZADD A 1 x;ZADD B 1 x|ZINTERSTORE D 2 A B",
        "ZADD A 1 x;ZADD B 1 x|ZUNIONSTORE D 2 A B", "ZADD A 1 x|ZRANGESTORE B A 0 -1", "ZADD B 1 x|ZMPOP 2 A B MIN",
        "ZADD B 1 x|BZMPOP 1 2 A B MIN", "ZADD B 1 x|BZPOPMIN A B 1", "ZADD B 1 x|BZPOPMAX A B 1",
        "XADD A 1-1 f v;XADD B 1-1 f v|XREAD STREAMS A B 0 0", "RPUSH A 2 1|SORT A STORE B", "GEOADD A 1 1 x|GEORADIUS A 1 1 1 m STORE B",
        "GEOADD A 1 1 x|GEORADIUSBYMEMBER A x 1 m STORE B", "GEOADD A 1 1 x|GEOSEARCHSTORE B A FROMMEMBER x BYRADIUS 1 m",
        "JSON.SET A $ 1;JSON.SET B $ 2|JSON.MGET A B $", "|JSON.MSET A $ 1 B $ 2"
    ];

/// The last turns are of keys with a tag.
private enum APART = 6, TOGETHER = 2;

private string name(string w, int turn)
{
    return turn < APART ? format("%s%d", w, turn) : format("{t%d}%s", turn, w);
}

private string[] command(string s, int turn)
{
    return s.split(" ").map!(w => w == "A" || w == "B" || w == "D" ? name(w, turn) : w).array;
}

int run(Env e)
{
    string[string] alone; // what one shard says
    return each(e, "crosskeys", PLAIN, (Report r, string mode, ushort port, Server srv) {
        auto c = new Client(port);
        int asked, whole;
        foreach (how; ["plain", "transaction", "script"])
            foreach (s; CASES)
            {
                string[] said;
                foreach (turn; 0 .. mode == "1" ? 1 : APART + TOGETHER) // (by chance two without a tag may live together)
                {
                    c("FLUSHALL");
                    auto two = s.findSplit("|");
                    foreach (p; two[0].split(";"))
                        if (c(command(p, turn)).err)
                            r.fail("cannot make " ~ p);
                    auto cmd = command(two[2], turn);
                    string a;
                    if (how == "plain")
                        a = c(cmd).toString;
                    else if (how == "transaction")
                    {
                        auto x = c.atomic(cmd);
                        a = x.err || x.nil ? x.toString : x.a[0].toString;
                    }
                    else
                        a = c("EVAL" ~ ["return redis.call(unpack(ARGV))", "0"] ~ cmd).toString;
                    asked++;
                    if (a.canFind("CROSSSLOT") && turn < APART)
                        continue;
                    whole++;
                    a = a.replace(name("A", turn), "A").replace(name("B", turn), "B");
                    if (mode == "1")
                        alone[how ~ s] = a;
                    else if (!said.canFind(a))
                    {
                        said ~= a;
                        r.want(how ~ ": " ~ two[2], a, alone.get(how ~ s, "(not asked)"));
                    }
                }
            }
        if (asked < CASES.length * 3 || whole < CASES.length * 3 || mode == "1" && whole != asked)
            r.fail(format("%d asked, %d answered", asked, whole));
    });
}
