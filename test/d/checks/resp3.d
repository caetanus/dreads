/// The type of each reply in RESP3 and RESP2, as Redis 8 and Valkey 9 have it. (redis-py speaks
/// RESP3 and expects a map from XREAD.) [MODE,...] (another MODE: the server already at the port)
module checks.resp3;

import lib;
import modes;

private immutable SETUP = ["DEL l1", "DEL st", "DEL h", "DEL z", "DEL x", "DEL geo", "RPUSH l1 a", "SADD st a b c", "HSET h f 1", "ZADD z 1.5 a",
    "XADD x 1-1 a 1", "XADD x 2-1 a 1", "XGROUP CREATE x g 0", "GEOADD geo 13.361389 38.115556 P", "SET s ohmy", "SET {s}2 omy"];

private struct Case
{
    string cmds; /// separated by ;
    string[] three, two; /// how the reply begins in RESP3, and in RESP2 (either: Redis has more fields or digits)

    this(string cmds, string three, string two) { this(cmds, [three], [two]); }
    this(string cmds, string three, string[] two) { this(cmds, [three], two); }
    this(string cmds, string[] three, string[] two)
    {
        this.cmds = cmds;
        this.three = three;
        this.two = two;
    }
}

private enum Case[] CASES = [
    Case("XREAD COUNT 1 STREAMS x 0", "%1|$1|x|*1|*2|$3|1-1", "*1|*2|$1|x|*1|*2|$3|1-1"),
    Case("XREAD BLOCK 9 STREAMS x 0", "%1|$1|x|*2|", "*1|*2|$1|x|*2|"),
    Case("XREAD STREAMS x $", "_|", "*-1|"),
    Case("XREAD BLOCK 5 STREAMS x $", "_|", "*-1|"),
    Case("XREADGROUP GROUP g c COUNT 1 STREAMS x >", "%1|$1|x|*1|", "*1|*2|$1|x|*1|"),
    Case("XREADGROUP GROUP g c BLOCK 9 STREAMS x >", "%1|$1|x|*1|", "*1|*2|$1|x|*1|"),
    Case("XREADGROUP GROUP g c STREAMS x 0", "%1|$1|x|*2|", "*1|*2|$1|x|*2|"),
    Case("XINFO STREAM x", ["%10|$6|length", "%16|$6|length"], ["*20|$6|length", "*32|$6|length"]),
    Case("XINFO STREAM x FULL", ["%9|$6|length", "%15|$6|length"], ["*18|$6|length", "*30|$6|length"]),
    Case("XINFO GROUPS x", "*1|%6|$4|name", "*1|*12|$4|name"),
    Case("XINFO CONSUMERS x g", "*1|%4|$4|name", "*1|*8|$4|name"),
    Case("SPOP st 1", "~1|$1|", "*1|$1|"),
    Case("SPOP none 2", "~0|", "*0|"),
    Case("SMEMBERS st", "~2|", "*2|"),
    Case("HGETALL h", "%1|$1|f|$1|1|", "*2|$1|f|$1|1|"),
    Case("ZSCAN z 0", "*2|$1|0|*2|$1|a|$3|1.5|", "*2|$1|0|*2|$1|a|$3|1.5|"),
    Case("ZSCORE z a", ",1.5|", "$3|1.5|"),
    Case("LCS s {s}2 IDX", "%2|$7|matches|", "*4|$7|matches|"),
    Case("GEOPOS geo P", "*1|*2|,13.36", ["*1|*2|$18|13.36", "*1|*2|$20|13.36"]),
    Case("GEOSEARCH geo FROMMEMBER P BYRADIUS 9 km WITHCOORD", "*1|*2|$1|P|*2|,13.36", ["*1|*2|$1|P|*2|$18|13.36", "*1|*2|$1|P|*2|$20|13.36"]),
    Case("BLMOVE none {none}2 LEFT LEFT 0.01", "_|", "*-1|"),
    Case("BRPOPLPUSH none {none}2 0.01", "_|", "*-1|"),
    Case("LMOVE none {none}2 LEFT LEFT", "_|", "$-1|"),
    Case("MULTI;BLMOVE none {none}2 LEFT LEFT 1;BLPOP none 1;EXEC", "+OK|+QUEUED|+QUEUED|*2|_|_|", "+OK|+QUEUED|+QUEUED|*2|$-1|*-1|"),
    Case("CLIENT GETNAME", "_|", "$-1|"),
    Case("CLIENT LIST", "=", "$"),
    Case("CLIENT INFO", "=", "$"),
    Case("INFO server", "=", "$"),
    Case("COMMAND INFO nosuch get", "*2|_|*10|$3|get|:2|~2|+readonly", "*2|$-1|*10|$3|get|:2|*2|+readonly"),
];
private enum Case[] SCRIPTS = [
    Case("EVAL redis.setresp(3)return(type(redis.call('XREAD','STREAMS',KEYS[1],'0').map)) 1 x", "$5|table", "$5|table"),
    Case("EVAL return(redis.call('XREAD','STREAMS',KEYS[1],'0')[1][1]) 1 x", "$1|x", "$1|x"),
];

/// The replies as they are on the wire, | for the line ends.
private string raw(Client c, string cmds)
{
    enum end = "$5\r\n~end~\r\n"; // (an ECHO, to know where they end)
    c.post(cmds.splitter(';').map!(x => x.split).array ~ q("ECHO", "~end~"));
    return c.until(end)[0 .. $ - end.length].replace("\r\n", "|");
}

int run(Env e)
{
    return each(e, "resp3", PLAIN, (rep, mode, port, srv) {
        auto c = new Client(port);
        foreach (proto; [3, 2])
        {
            c.raw(format("HELLO %d", proto));
            foreach (x; SETUP)
            {
                auto r = c.raw(x);
                if (r.startsWith("-"))
                    rep.fail(x ~ ": " ~ r);
            }
            foreach (x; CASES ~ (mode == "T4" ? [] : SCRIPTS)) // (no scripts there)
            {
                auto r = c.raw(x.cmds), want = proto == 3 ? x.three : x.two;
                if (!want.any!(w => r.startsWith(w)))
                    rep.fail(format("RESP%d, %s: %s, not %-(%s or %)", proto, x.cmds, r[0 .. min($, 90)], want));
            }
        }
    });
}
