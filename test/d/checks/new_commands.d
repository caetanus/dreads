/// The commands redis 8.8 and 8.10 brought: SUNIONCARD, SDIFFCARD, AGGREGATE COUNT, INCREX, LMOVEM and BLMOVEM
/// answer as redis 8.10.2 did; who waits for several elements does not hold up who waits for one. [MODE,...]
module checks.new_commands;

import lib, modes, state;

int run(Env e)
{
    return each(e, "new-commands", ALL, (r, mode, port, srv) {
        auto c = new Client(port, 10.seconds);
        size_t n;
        foreach (part; ANSWERS)
        {
            c("FLUSHALL");
            foreach (l; part.splitter('\n'))
            {
                auto p = l.findSplit(" -> ");
                r.want(p[0], c(p[0].split(" ")).toString, p[2]);
                n++;
            }
        }
        r.want("questions asked", n, 345);
        inLine(r, port);
        told(r, port, c, mode);
    });
}

/// Those who wait for `{l}s`, one after the other, and what each has after each push.
private void inLine(Report r, ushort port)
{
    auto a = new Client(port, 10.seconds);
    foreach (x; LINES)
    {
        a("FLUSHALL");
        Client[] ws;
        foreach (i, w; x.waits)
        {
            ws ~= new Client(port, 10.seconds);
            ws[i].post(w.replace("S ", "{l}s ").replace("D ", "{l}d ").split(" "));
            if (!eventually(() => a.info("clients", "blocked_clients").to!size_t == i + 1))
                return r.fail(w ~ " does not wait");
        }
        foreach (step; x.steps)
        {
            a(("RPUSH {l}s " ~ step.push).split(" "));
            if (step.gets >= 0)
                r.want(format("%s; after RPUSH %s, number %d has", x.waits, step.push, step.gets), ws[step.gets].read.toString, step.what);
            r.want(format("%s; after RPUSH %s, left", x.waits, step.push), a("LRANGE", "{l}s", 0, -1).toString, step.left);
        }
        foreach (w; ws)
            w.close;
        if (!eventually(() => a.info("clients", "blocked_clients") == "0"))
            r.fail("they still wait");
    }
    // who is not there to take it does not keep others from it
    a("FLUSHALL");
    auto w = new Client(port, 10.seconds);
    w.post(q("BLMOVEM", "{l}s", "{l}d", "LEFT", "RIGHT", 0, "EXACTLY", 3, "OBO"));
    eventually(() => a.info("clients", "blocked_clients") == "1");
    a("RPUSH", "{l}s", 1, 2);
    r.want("LPOP beside one who waits for 3", a("LPOP", "{l}s").toString, "1");
    r.want("BLPOP beside one who waits for 3", a("BLPOP", "{l}s", 1).toString, "[{l}s, 2]");
}

private struct Step { string push; int gets; string what, left; }
private struct Line { string[] waits; Step[] steps; }

private immutable Line[] LINES = [
    {["BLMOVEM S D LEFT RIGHT 0 EXACTLY 3 OBO", "BLPOP S 0"],
        [Step("1", 1, "[{l}s, 1]", "[]"), Step("2", -1, null, "[2]"), Step("3 4", 0, "[2, 3, 4]", "[]"), Step("5 6 7", -1, null, "[5, 6, 7]")]},
    {["BLMOVEM S D LEFT RIGHT 0 EXACTLY 3 OBO", "BLMOVEM S D LEFT RIGHT 0 EXACTLY 2 BULK"],
        [Step("1", -1, null, "[1]"), Step("2", 1, "[1, 2]", "[]"), Step("3 4", -1, null, "[3, 4]"), Step("5 6 7 8", 0, "[3, 4, 5]", "[6, 7, 8]")]},
    {["BLMOVEM S D LEFT LEFT 0 EXACTLY 3 OBO", "BLMPOP 0 1 S LEFT COUNT 2"], [Step("1 2", 1, "[{l}s, [1, 2]]", "[]"), Step("3 4 5", 0, "[5, 4, 3]", "[]")]},
    {["BLMOVEM S D RIGHT RIGHT 0 COUNT 9 BULK"], [Step("1 2 3", 0, "[1, 2, 3]", "[]")]},
    {["BLMOVEM S D RIGHT RIGHT 0"], [Step("1 2 3", 0, "[3]", "[1, 2]")]},
];

/// The events each gives, in order.
private void told(Report r, ushort port, Client c, string mode)
{
    c("FLUSHALL");
    c("CONFIG", "SET", "notify-keyspace-events", "KEA");
    auto sub = new Client(port, 10.seconds);
    sub("PSUBSCRIBE", "__keyevent@0__:*");
    foreach (i, l; EVENTS)
    {
        c(l[0].split(" "));
        c("SET", "end", i); // (another shard's may come between: only this one key's count)
        string got;
        for (;;)
        {
            auto m = sub.read;
            if (m.a[3].s == "end")
                break;
            got ~= m.a[2].s["__keyevent@0__:".length .. $] ~ " " ~ m.a[3].s ~ ", ";
        }
        r.want("events of " ~ l[0], (got.length ? got[0 .. $ - 2] : got), l[1]);
    }
    c("CONFIG", "SET", "notify-keyspace-events", "");
}

private immutable string[2][] EVENTS = [
    ["INCREX end2", "incrby end2"], ["INCREX end2 EX 100", "incrby end2, expire end2"], ["INCREX end2 EX 100 ENX", "incrby end2"],
    ["INCREX end2 PERSIST", "incrby end2, persist end2"], ["INCREX end2 PERSIST", "incrby end2"], ["INCREX end2 BYFLOAT 1", "incrbyfloat end2"],
    ["INCREX end2 UBOUND 1", ""], ["INCREX end2 BYINT 5 UBOUND 5 SATURATE", "incrby end2"], ["INCREX end2 EXAT 1", "del end2"],
    ["INCREX end2 EXAT 1", ""], ["RPUSH {t}s 1 2 3 4", "rpush {t}s"], ["LMOVEM {t}s {t}d LEFT RIGHT COUNT 2 OBO", "rpush {t}d, lpop {t}s"],
    ["LMOVEM {t}s {t}d LEFT RIGHT COUNT 2 BULK", "rpush {t}d, lpop {t}s, del {t}s"], ["LMOVEM {t}d {t}d LEFT RIGHT COUNT 9 OBO", "lpop {t}d, rpush {t}d"],
    ["LMOVEM {t}d {t}d LEFT RIGHT EXACTLY 9 OBO", ""],
];

private immutable string[] ANSWERS = [
`SADD {t}a 1 2 3 4 5 -> :5
SADD {t}b 3 4 9 -> :3
SADD {t}c x -> :1
SET {t}str v -> OK
SUNIONCARD 2 {t}a {t}b -> :6
SUNIONCARD 1 {t}a -> :5
SUNIONCARD 3 {t}a {t}b {t}c -> :7
SUNIONCARD 2 {t}a {t}none -> :5
SUNIONCARD 1 {t}none -> :0
SUNIONCARD 2 {t}a {t}b LIMIT 3 -> :3
SUNIONCARD 2 {t}a {t}b LIMIT 0 -> :6
SUNIONCARD 2 {t}a {t}b LIMIT -1 -> -ERR LIMIT can't be negative
SUNIONCARD 2 {t}a {t}b LIMIT x -> -ERR LIMIT can't be negative
SUNIONCARD 2 {t}a {t}b LIMIT -> -ERR syntax error
SUNIONCARD 2 {t}a {t}b APPROX -> :6
SUNIONCARD 2 {t}a {t}b APPROX LIMIT 2 -> :2
SUNIONCARD 2 {t}a {t}b LIMIT 2 APPROX -> :2
SUNIONCARD 2 {t}a {t}b LIMIT 100 APPROX -> :6
SUNIONCARD 2 {t}a {t}b APPROX APPROX -> :6
SUNIONCARD 2 {t}a {t}b LIMIT 1 LIMIT 2 -> :2
SUNIONCARD 0 {t}a -> -ERR numkeys should be greater than 0
SUNIONCARD x {t}a -> -ERR numkeys should be greater than 0
SUNIONCARD -1 {t}a -> -ERR numkeys should be greater than 0
SUNIONCARD 3 {t}a {t}b -> -ERR Number of keys can't be greater than number of args
SUNIONCARD 1 {t}a {t}b -> -ERR syntax error
SUNIONCARD 2 {t}a {t}str -> -WRONGTYPE Operation against a key holding the wrong kind of value
SUNIONCARD 2 {t}str {t}a -> -WRONGTYPE Operation against a key holding the wrong kind of value
SUNIONCARD 2 {t}none {t}str -> -WRONGTYPE Operation against a key holding the wrong kind of value
SUNIONCARD -> -ERR wrong number of arguments for 'sunioncard' command
SUNIONCARD 1 -> -ERR wrong number of arguments for 'sunioncard' command
SUNIONCARD 2 {t}a {t}a -> :5
SDIFFCARD 2 {t}a {t}b -> :3
SDIFFCARD 1 {t}a -> :5
SDIFFCARD 3 {t}a {t}b {t}c -> :3
SDIFFCARD 2 {t}none {t}a -> :0
SDIFFCARD 2 {t}a {t}none -> :5
SDIFFCARD 2 {t}a {t}b LIMIT 1 -> :1
SDIFFCARD 2 {t}a {t}b LIMIT 0 -> :3
SDIFFCARD 2 {t}a {t}b LIMIT -1 -> -ERR LIMIT can't be negative
SDIFFCARD 2 {t}a {t}b LIMIT x -> -ERR LIMIT can't be negative
SDIFFCARD 2 {t}a {t}b LIMIT -> -ERR syntax error
SDIFFCARD 2 {t}a {t}b APPROX -> -ERR syntax error
SDIFFCARD 0 {t}a -> -ERR numkeys should be greater than 0
SDIFFCARD x {t}a -> -ERR numkeys should be greater than 0
SDIFFCARD 3 {t}a {t}b -> -ERR Number of keys can't be greater than number of args
SDIFFCARD 2 {t}a {t}str -> -WRONGTYPE Operation against a key holding the wrong kind of value
SDIFFCARD 2 {t}str {t}a -> -WRONGTYPE Operation against a key holding the wrong kind of value
SDIFFCARD 2 {t}none {t}str -> -WRONGTYPE Operation against a key holding the wrong kind of value
SDIFFCARD 2 {t}a {t}a -> :0
SDIFFCARD 2 {t}a {t}b LIMIT 1 LIMIT 2 -> :2
SINTERCARD 2 {t}a {t}b LIMIT 1 LIMIT 2 -> :2
SINTERCARD 2 {t}a {t}b LIMIT -> -ERR syntax error
SINTERCARD 0 {t}a -> -ERR numkeys should be greater than 0
SINTERCARD 3 {t}a {t}b -> -ERR Number of keys can't be greater than number of args
SINTERCARD 2 {t}a {t}b LIMIT x -> -ERR LIMIT can't be negative
SUNIONCARD 2 {t}b {t}a limit 4 approx -> :4
COMMAND GETKEYS SUNIONCARD 2 {t}a {t}b LIMIT 1 -> [{t}a, {t}b]
COMMAND GETKEYS SDIFFCARD 2 {t}a {t}b -> [{t}a, {t}b]`,
`ZADD {t}z1 1 a 2 b -> :2
ZADD {t}z2 5 b 7 c -> :2
SADD {t}s a z -> :2
ZUNION 2 {t}z1 {t}z2 AGGREGATE COUNT WITHSCORES -> [a, 1, c, 1, b, 2]
ZINTER 2 {t}z1 {t}z2 AGGREGATE COUNT WITHSCORES -> [b, 2]
ZUNION 3 {t}z1 {t}z2 {t}s AGGREGATE COUNT WITHSCORES -> [c, 1, z, 1, a, 2, b, 2]
ZUNION 2 {t}z1 {t}z2 WEIGHTS 2 3 AGGREGATE COUNT WITHSCORES -> [a, 2, c, 3, b, 5]
ZINTER 2 {t}z1 {t}z2 WEIGHTS 2 3 AGGREGATE COUNT WITHSCORES -> [b, 5]
ZUNIONSTORE {t}d 2 {t}z1 {t}z2 AGGREGATE COUNT -> :3
ZRANGE {t}d 0 -1 WITHSCORES -> [a, 1, c, 1, b, 2]
ZINTERSTORE {t}d 2 {t}z1 {t}z2 WEIGHTS 0 1 AGGREGATE COUNT -> :1
ZRANGE {t}d 0 -1 WITHSCORES -> [b, 1]
ZUNION 1 {t}z1 AGGREGATE COUNT WITHSCORES -> [a, 1, b, 1]
ZUNION 2 {t}z1 {t}z1 AGGREGATE count WITHSCORES -> [a, 2, b, 2]
ZUNION 1 {t}z1 WEIGHTS inf AGGREGATE COUNT WITHSCORES -> [a, inf, b, inf]
ZUNION 2 {t}z1 {t}z1 WEIGHTS inf -inf AGGREGATE COUNT WITHSCORES -> [a, 0, b, 0]
ZUNION 1 {t}z1 AGGREGATE FOO -> -ERR syntax error`,
`INCREX n -> [:1, :1]
INCREX n -> [:2, :1]
GET n -> 2
TTL n -> :-1
INCREX n BYINT 5 -> [:7, :5]
INCREX n BYINT -3 -> [:4, :-3]
INCREX n BYINT x -> -ERR Increment is not an integer or out of range
INCREX n BYINT 1.5 -> -ERR Increment is not an integer or out of range
INCREX n BYINT -> -ERR syntax error
INCREX n BYFLOAT 1.5 -> [5.5, 1.5]
GET n -> 5.5
INCREX n BYINT 1 -> -ERR value is not an integer or out of range
INCREX n BYFLOAT x -> -ERR Increment is not a valid float
INCREX n BYFLOAT inf -> -ERR BYFLOAT increment cannot be Infinity
INCREX n BYFLOAT nan -> -ERR Increment is not a valid float
INCREX m BYINT 10 UBOUND 5 -> [:0, :0]
EXISTS m -> :0
INCREX m BYINT 10 UBOUND 5 SATURATE -> [:5, :5]
GET m -> 5
INCREX m BYINT 1 UBOUND 5 -> [:5, :0]
INCREX m BYINT 1 UBOUND 5 SATURATE -> [:5, :0]
INCREX m BYINT -100 LBOUND 0 -> [:5, :0]
INCREX m BYINT -100 LBOUND 0 SATURATE -> [:0, :-5]
INCREX m BYINT 1 LBOUND 5 UBOUND 3 -> -ERR LBOUND can't be greater than UBOUND
INCREX m BYINT 1 LBOUND 5 -> [:0, :0]
INCREX m BYINT 1 LBOUND 5 SATURATE -> [:5, :5]
INCREX m LBOUND x -> -ERR LBOUND is not an integer or out of range
INCREX m UBOUND 1.5 -> -ERR UBOUND is not an integer or out of range
INCREX m UBOUND -> -ERR syntax error
INCREX m BYINT 1 BYINT 2 -> -ERR syntax error
INCREX m BYINT 1 BYFLOAT 2 -> -ERR syntax error
INCREX m SATURATE SATURATE -> -ERR syntax error
INCREX m UBOUND 9 UBOUND 10 -> -ERR syntax error
INCREX m FOO -> -ERR syntax error
INCREX -> -ERR wrong number of arguments for 'increx' command
SET big 9223372036854775807 -> OK
INCREX big -> [:9223372036854775807, :0]
INCREX big SATURATE -> [:9223372036854775807, :0]
INCREX big BYINT 5 SATURATE -> [:9223372036854775807, :0]
SET sm -9223372036854775807 -> OK
INCREX sm BYINT -5 -> [:-9223372036854775807, :0]
INCREX sm BYINT -5 SATURATE -> [:-9223372036854775808, :-1]
INCREX e EX 100 -> [:1, :1]
TTL e -> :100
INCREX e -> [:2, :1]
TTL e -> :100
INCREX e EX 200 -> [:3, :1]
TTL e -> :200
INCREX e EX 300 ENX -> [:4, :1]
TTL e -> :200
INCREX e PERSIST -> [:5, :1]
TTL e -> :-1
INCREX e EX 300 ENX -> [:6, :1]
TTL e -> :300
INCREX e ENX -> -ERR ENX flag requires an expiration
INCREX e PERSIST ENX -> -ERR syntax error
INCREX e EX 1 PX 1 -> -ERR syntax error
INCREX e EX 0 -> -ERR invalid expire time in 'increx' command
INCREX e EX -1 -> -ERR invalid expire time in 'increx' command
INCREX e EX x -> -ERR value is not an integer or out of range
INCREX e EX -> -ERR syntax error
INCREX e PX 9223372036854775807 -> -ERR invalid expire time in 'increx' command
INCREX e EX 9223372036854775807 -> -ERR invalid expire time in 'increx' command
INCREX e EXAT 1 -> [:7, :1]
EXISTS e -> :0
INCREX e EXAT 1 -> [:1, :1]
EXISTS e -> :0
INCREX e PXAT 4000000000000 -> [:1, :1]
PEXPIRETIME e -> :4000000000000
INCREX e UBOUND 1 EX 50 -> [:1, :0]
PEXPIRETIME e -> :4000000000000
INCREX e UBOUND 1 SATURATE EXAT 4100000000 -> [:1, :0]
PEXPIRETIME e -> :4100000000000
INCREX e UBOUND 1 PERSIST -> [:1, :0]
PEXPIRETIME e -> :4100000000000
SET str abc -> OK
INCREX str -> -ERR value is not an integer or out of range
INCREX str BYFLOAT 1 -> -ERR value is not a valid float
LPUSH l 1 -> :1
INCREX l -> -WRONGTYPE Operation against a key holding the wrong kind of value
INCREX f BYFLOAT 1.5 UBOUND 2 -> [1.5, 1.5]
INCREX f BYFLOAT 1.5 UBOUND 2 -> [1.5, 0]
INCREX f BYFLOAT 1.5 UBOUND 2 SATURATE -> [2, 0.5]
INCREX f BYFLOAT -9 LBOUND -1.25 SATURATE -> [-1.25, -3.25]
GET f -> -1.25
INCREX f BYFLOAT 1 LBOUND 3 UBOUND 2 -> -ERR LBOUND can't be greater than UBOUND
INCREX f BYFLOAT 1 UBOUND inf -> [-0.25, 1]
INCREX f BYFLOAT 1 UBOUND nan -> -ERR UBOUND is not a valid float
INCREX f BYFLOAT 1 UBOUND x -> -ERR UBOUND is not a valid float
INCREX fx UBOUND 5 BYFLOAT 1 -> [1, 1]
INCREX fy UBOUND 5.5 BYFLOAT 1 -> [1, 1]
SET hf 1e308 -> OK
INCREX fz BYFLOAT 0.1 -> [0.1, 0.1]
INCREX fz BYFLOAT 0.2 -> [0.3, 0.2]
GET fz -> 0.3
INCREX zz BYINT 0 -> [:0, :0]
GET zz -> 0
COMMAND GETKEYS INCREX k BYINT 1 -> [k]`,
`SET a 9 -> OK
INCREX a UBOUND 5 SATURATE -> [:5, :-4]
SET a 9 -> OK
INCREX a UBOUND 5 -> [:9, :0]
SET a 9 -> OK
INCREX a BYINT -1 UBOUND 5 -> [:9, :0]
SET a 9 -> OK
INCREX a BYINT -1 UBOUND 5 SATURATE -> [:5, :-4]
SET a -9223372036854775808 -> OK
INCREX a LBOUND 9223372036854775807 SATURATE -> -ERR applied increment would overflow
GET a -> -9223372036854775808
SET a -9223372036854775808 -> OK
INCREX a LBOUND 1 SATURATE -> -ERR applied increment would overflow
SET a 9223372036854775807 -> OK
INCREX a BYINT -1 UBOUND -5 SATURATE -> -ERR applied increment would overflow
SET a 5 -> OK
INCREX a BYINT 9223372036854775807 LBOUND 7 -> [:5, :0]
INCREX a BYINT 9223372036854775807 UBOUND 7 SATURATE -> [:7, :2]
SET f 1000000000000000000 -> OK
INCREX f BYFLOAT 0.1 -> [1000000000000000000.125, 0.125]
SET f 1e4931 -> OK
SET f 3 -> OK
INCREX f BYFLOAT 1 UBOUND 2 SATURATE -> [2, -1]
SET f 3 -> OK
INCREX f BYFLOAT 1 LBOUND inf SATURATE -> -ERR LBOUND can't be greater than UBOUND
SET f 3 -> OK
INCREX f BYFLOAT 1 LBOUND inf -> -ERR LBOUND can't be greater than UBOUND
INCREX f BYFLOAT 1 UBOUND -inf SATURATE -> -ERR LBOUND can't be greater than UBOUND
INCREX f BYFLOAT 1 LBOUND -inf UBOUND inf -> [4, 1]
INCREX a BYINT x FOO -> -ERR Increment is not an integer or out of range
INCREX a FOO BYINT x -> -ERR syntax error
INCREX a EX 0 FOO -> -ERR syntax error
INCREX a EX 0 BYINT x -> -ERR Increment is not an integer or out of range
INCREX a BYINT x EX 0 -> -ERR Increment is not an integer or out of range
INCREX a UBOUND x BYINT x -> -ERR Increment is not an integer or out of range
INCREX a BYINT x UBOUND x -> -ERR Increment is not an integer or out of range
INCREX a UBOUND x LBOUND x -> -ERR LBOUND is not an integer or out of range
INCREX a LBOUND x UBOUND x -> -ERR LBOUND is not an integer or out of range
INCREX a LBOUND 5 UBOUND 1 EX 0 -> -ERR LBOUND can't be greater than UBOUND
INCREX a EX x BYINT x -> -ERR Increment is not an integer or out of range
INCREX a EX x ENX -> -ERR value is not an integer or out of range
INCREX a ENX BYINT x -> -ERR Increment is not an integer or out of range
INCREX a ENX EX 0 -> -ERR invalid expire time in 'increx' command
INCREX a ENX LBOUND 5 UBOUND 1 -> -ERR LBOUND can't be greater than UBOUND
INCREX a ENX PERSIST -> -ERR syntax error
INCREX a PERSIST PERSIST -> -ERR syntax error
INCREX a PERSIST EX 5 -> -ERR syntax error
INCREX a EX 5 PERSIST -> -ERR syntax error
INCREX a ENX ENX EX 5 -> -ERR syntax error
INCREX a EX 5 EX 6 -> -ERR syntax error
LPUSH l 1 -> :1
INCREX l BYINT x -> -ERR Increment is not an integer or out of range
INCREX l EX 0 -> -ERR invalid expire time in 'increx' command
INCREX l LBOUND 5 UBOUND 1 -> -ERR LBOUND can't be greater than UBOUND
INCREX l ENX -> -ERR ENX flag requires an expiration
SET s abc -> OK
INCREX s EX 0 -> -ERR invalid expire time in 'increx' command
INCREX s UBOUND x -> -ERR UBOUND is not an integer or out of range
INCREX q PXAT 0 -> -ERR invalid expire time in 'increx' command
INCREX q PXAT -1 -> -ERR invalid expire time in 'increx' command
INCREX q EXAT 0 -> -ERR invalid expire time in 'increx' command
SET v 007 -> OK
INCREX v -> -ERR value is not an integer or out of range
SET v 1.0 -> OK
INCREX v -> -ERR value is not an integer or out of range
INCREX v BYFLOAT 1 -> [2, 1]
INCREX v BYFLOAT 1 -> [3, 1]
INCREX q byint 2 saturate ubound 1 -> [:1, :1]
INCREX q BYFLOAT 1e20 -> [100000000000000000000, 100000000000000000000]
INCREX q BYFLOAT -1e20 -> [0, -100000000000000000000]
INCREX q BYFLOAT -0.0 -> [0, 0]
INCREX w BYFLOAT 0 -> [0, 0]
INCREX w BYFLOAT 0.5 UBOUND 0.3 SATURATE -> [0.3, 0.3]
INCREX w BYFLOAT 0.5 EX 100 -> [0.8, 0.5]
TTL w -> :100
INCREX w BYFLOAT 3 UBOUND 1 EX 500 -> [0.8, 0]
TTL w -> :100
INCREX y UBOUND 0 EX 100 SATURATE -> [:0, :0]
TTL y -> :100
GET y -> 0
INCREX yy UBOUND 0 EX 100 -> [:0, :0]
EXISTS yy -> :0
INCREX a BYINT 1 LBOUND 5 UBOUND 5 SATURATE -> [:5, :-2]
INCREX a BYINT 07 -> -ERR Increment is not an integer or out of range
INCREX a BYINT +7 -> -ERR Increment is not an integer or out of range
INCREX a UBOUND +7 -> -ERR UBOUND is not an integer or out of range
INCREX a EX +7 -> -ERR value is not an integer or out of range
INCREX a UBOUND inf -> -ERR UBOUND is not an integer or out of range
INCREX a BYFLOAT 0x10 -> [21, 16]`,
`RPUSH {t}s 1 2 3 4 5 6 -> :6
LMOVEM {t}s {t}d LEFT RIGHT -> [1]
LRANGE {t}d 0 -1 -> [1]
LMOVEM {t}s {t}d LEFT RIGHT COUNT 2 OBO -> [2, 3]
LRANGE {t}d 0 -1 -> [1, 2, 3]
LMOVEM {t}s {t}d LEFT LEFT COUNT 2 OBO -> [5, 4]
LRANGE {t}d 0 -1 -> [5, 4, 1, 2, 3]
LMOVEM {t}s {t}d LEFT LEFT COUNT 9 OBO -> [6]
EXISTS {t}s -> :0
LRANGE {t}d 0 -1 -> [6, 5, 4, 1, 2, 3]
LMOVEM {t}d {t}s RIGHT LEFT COUNT 3 BULK -> [1, 2, 3]
LRANGE {t}s 0 -1 -> [1, 2, 3]
LMOVEM {t}d {t}s RIGHT RIGHT COUNT 2 BULK -> [5, 4]
LRANGE {t}s 0 -1 -> [1, 2, 3, 5, 4]
LRANGE {t}d 0 -1 -> [6]
LMOVEM {t}d {t}s RIGHT RIGHT COUNT 2 OBO -> [6]
LRANGE {t}s 0 -1 -> [1, 2, 3, 5, 4, 6]
DEL {t}s {t}d -> :1
RPUSH {t}s 1 2 3 4 5 6 -> :6
LMOVEM {t}s {t}d LEFT LEFT COUNT 3 BULK -> [1, 2, 3]
LRANGE {t}d 0 -1 -> [1, 2, 3]
LMOVEM {t}s {t}d LEFT RIGHT COUNT 2 -> -ERR syntax error
LMOVEM {t}s {t}d LEFT RIGHT EXACTLY 9 BULK -> nil
LRANGE {t}s 0 -1 -> [4, 5, 6]
LMOVEM {t}s {t}d LEFT RIGHT EXACTLY 2 BULK -> [4, 5]
LRANGE {t}d 0 -1 -> [1, 2, 3, 4, 5]
LMOVEM {t}s {t}d LEFT RIGHT EXACTLY 2 OBO -> nil
LMOVEM {t}s {t}d LEFT RIGHT COUNT 0 OBO -> -ERR count should be greater than 0
LMOVEM {t}s {t}d LEFT RIGHT COUNT -1 OBO -> -ERR count should be greater than 0
LMOVEM {t}s {t}d LEFT RIGHT COUNT x OBO -> -ERR count should be greater than 0
LMOVEM {t}s {t}d LEFT RIGHT EXACTLY 0 OBO -> -ERR count should be greater than 0
LMOVEM {t}s {t}d LEFT RIGHT EXACTLY x OBO -> -ERR count should be greater than 0
LMOVEM {t}s {t}d LEFT RIGHT COUNT 9999999999999 OBO -> [6]
LMOVEM {t}s {t}d LEFT RIGHT OBO COUNT 1 -> -ERR syntax error
LMOVEM {t}s {t}d LEFT RIGHT OBO -> -ERR syntax error
LMOVEM {t}s {t}d LEFT RIGHT COUNT 1 FOO -> -ERR syntax error
LMOVEM {t}s {t}d LEFT RIGHT COUNT 1 OBO BULK -> -ERR syntax error
LMOVEM {t}s {t}d LEFT FOO COUNT 1 OBO -> -ERR syntax error
LMOVEM {t}s {t}d FOO LEFT COUNT 1 OBO -> -ERR syntax error
LMOVEM {t}s {t}d LEFT -> -ERR wrong number of arguments for 'lmovem' command
LMOVEM {t}none {t}d LEFT RIGHT COUNT 1 OBO -> nil
LMOVEM {t}none {t}d LEFT RIGHT -> nil
LMOVEM {t}none {t}d LEFT RIGHT EXACTLY 1 OBO -> nil
SET {t}str v -> OK
LMOVEM {t}str {t}d LEFT RIGHT COUNT 1 OBO -> -WRONGTYPE Operation against a key holding the wrong kind of value
LMOVEM {t}d {t}str LEFT RIGHT COUNT 1 OBO -> -WRONGTYPE Operation against a key holding the wrong kind of value
LMOVEM {t}none {t}str LEFT RIGHT COUNT 1 OBO -> nil
DEL {t}s {t}d -> :1
RPUSH {t}s 1 2 3 4 5 6 -> :6
LMOVEM {t}s {t}s LEFT RIGHT COUNT 2 OBO -> [1, 2]
LRANGE {t}s 0 -1 -> [3, 4, 5, 6, 1, 2]
LMOVEM {t}s {t}s LEFT LEFT COUNT 3 OBO -> [5, 4, 3]
LRANGE {t}s 0 -1 -> [5, 4, 3, 6, 1, 2]
LMOVEM {t}s {t}s LEFT LEFT COUNT 3 BULK -> [5, 4, 3]
LRANGE {t}s 0 -1 -> [5, 4, 3, 6, 1, 2]
LMOVEM {t}s {t}s RIGHT RIGHT COUNT 3 BULK -> [6, 1, 2]
LRANGE {t}s 0 -1 -> [5, 4, 3, 6, 1, 2]
LMOVEM {t}s {t}s RIGHT RIGHT COUNT 3 OBO -> [2, 1, 6]
LRANGE {t}s 0 -1 -> [5, 4, 3, 2, 1, 6]
LMOVEM {t}s {t}s RIGHT LEFT COUNT 99 BULK -> [5, 4, 3, 2, 1, 6]
LRANGE {t}s 0 -1 -> [5, 4, 3, 2, 1, 6]
LMOVEM {t}s {t}s RIGHT LEFT COUNT 99 OBO -> [5, 4, 3, 2, 1, 6]
LRANGE {t}s 0 -1 -> [5, 4, 3, 2, 1, 6]
LMOVEM {t}s {t}s LEFT RIGHT EXACTLY 99 OBO -> nil
LMOVEM {t}s {t}s LEFT RIGHT -> [5]
LRANGE {t}s 0 -1 -> [4, 3, 2, 1, 6, 5]
BLMOVEM {t}s {t}d LEFT RIGHT 0 -> [4]
BLMOVEM {t}s {t}d LEFT RIGHT 0.05 COUNT 2 OBO -> [3, 2]
BLMOVEM {t}none {t}d LEFT RIGHT 0.05 COUNT 2 OBO -> nil
BLMOVEM {t}none {t}d LEFT RIGHT 0.05 -> nil
BLMOVEM {t}s {t}d LEFT RIGHT 0.05 EXACTLY 50 OBO -> nil
BLMOVEM {t}s {t}d LEFT RIGHT -1 COUNT 1 OBO -> -ERR timeout is negative
BLMOVEM {t}s {t}d LEFT RIGHT x COUNT 1 OBO -> -ERR timeout is not a float or out of range
BLMOVEM {t}s {t}d LEFT RIGHT x COUNT x OBO -> -ERR timeout is not a float or out of range
BLMOVEM {t}s {t}d LEFT RIGHT 0 COUNT x OBO -> -ERR count should be greater than 0
BLMOVEM {t}s {t}d LEFT RIGHT COUNT 1 OBO -> -ERR timeout is not a float or out of range
BLMOVEM {t}s {t}d LEFT RIGHT -> -ERR wrong number of arguments for 'blmovem' command
BLMOVEM {t}str {t}d LEFT RIGHT 0.05 -> -WRONGTYPE Operation against a key holding the wrong kind of value
BLMOVEM {t}none {t}str LEFT RIGHT 0.05 -> nil
BLMOVEM {t}d {t}str LEFT RIGHT 0.05 -> -WRONGTYPE Operation against a key holding the wrong kind of value
MULTI -> OK
BLMOVEM {t}none {t}d LEFT RIGHT 0 COUNT 1 OBO -> QUEUED
EXEC -> [nil]`];
