/// Numbers of any size in every place that takes one: the server lives, and goes on answering the others.
module checks.huge_numbers;

import lib, raw, state;
import std.array : replaceFirst;
import std.path : buildPath;
import std.string : chompPrefix;

private enum HUGE = ["9223372036854775807", "-9223372036854775807", "4611686018427387904", "99999999999999",
        "4294967296", "2147483648", "-1"];

/// `#`: a number, tried with all of them, and with 0 and 1 before or after them. `@`: none below 0 but
/// -1, for which as many answers would be right.
private immutable FORMS = [
    `SCAN 0 COUNT #`,
    `SSCAN t # COUNT #`,
    `HSCAN h # COUNT #`,
    `ZSCAN z # COUNT #`,
    `SCAN #`,
    `LRANGE l # #`,
    `LTRIM l2 # #`,
    `LPOP l2 #`,
    `RPOP l2 #`,
    `LINDEX l #`,
    `LSET l # v`,
    `LPOS l 1 RANK # COUNT # MAXLEN #`,
    `LMPOP # l LEFT COUNT #`,
    `LMPOP 1 l2 LEFT COUNT #`,
    `BLMPOP 0.01 1 l2 LEFT COUNT #`,
    `ZMPOP 1 z2 MIN COUNT #`,
    `ZPOPMIN z2 #`,
    `SPOP t9 #`,
    `SRANDMEMBER t @`,
    `HRANDFIELD h @`,
    `HRANDFIELD h @ WITHVALUES`,
    `ZRANDMEMBER z @`,
    `GETRANGE s # #`,
    `SETRANGE s9 # x`,
    `SETBIT b # 1`,
    `GETBIT b #`,
    `BITCOUNT s # #`,
    `BITCOUNT s # # BIT`,
    `BITPOS s 1 # #`,
    `BITFIELD b GET u8 #`,
    `BITFIELD b GET u8 ##`,
    `BITFIELD b SET u8 # 1`,
    `BITFIELD b INCRBY i64 0 #`,
    `EXPIRE s #`,
    `PEXPIRE s #`,
    `EXPIREAT s #`,
    `PEXPIREAT s #`,
    `SET s abc EX #`,
    `SET s abc PXAT #`,
    `SETEX s # abc`,
    `GETEX s EX #`,
    `HEXPIRE h # FIELDS 1 f`,
    `HPEXPIRE h # FIELDS # f`,
    `HEXPIREAT h # FIELDS 1 f`,
    `HGETEX h EX # FIELDS 1 f`,
    `HSETEX h EX # FIELDS # f 1`,
    `HTTL h FIELDS # f`,
    `XRANGE x - + COUNT #`,
    `XREVRANGE x + - COUNT #`,
    `XREAD COUNT # STREAMS x 0`,
    `XREADGROUP GROUP gr c COUNT # STREAMS x 0`,
    `XPENDING x gr - + #`,
    `XPENDING x gr IDLE # - + 5`,
    `XAUTOCLAIM x gr c 0 0 COUNT #`,
    `XAUTOCLAIM x gr c # 0`,
    `XCLAIM x gr c # 1-1 IDLE # RETRYCOUNT #`,
    `XTRIM x2 MAXLEN #`,
    `XTRIM x2 MAXLEN ~ 1 LIMIT #`,
    `XADD x2 MAXLEN # * f v`,
    `XADD x3 #-# f v`,
    `XSETID x 5-5 ENTRIESADDED # MAXDELETEDID 1-1`,
    `XINFO STREAM x FULL COUNT #`,
    `XGROUP SETID x gr 0 ENTRIESREAD #`,
    `XDELEX x KEEPREF IDS # 1-1`,
    `GEOSEARCH g FROMLONLAT 1 1 BYRADIUS 9999 km COUNT #`,
    `GEORADIUS g 1 1 # km COUNT #`,
    `ZRANGEBYSCORE z -inf +inf LIMIT # #`,
    `ZRANGE z # #`,
    `ZRANGE z -inf +inf BYSCORE LIMIT # #`,
    `ZREMRANGEBYRANK z3 # #`,
    `ZREVRANGE z # #`,
    `ZUNION # z z`,
    `ZUNIONSTORE d # z`,
    `ZINTERCARD # z LIMIT #`,
    `ZINTERCARD 1 z LIMIT #`,
    `SINTERCARD # t LIMIT #`,
    `SINTERCARD 1 t LIMIT #`,
    `ZDIFF # z`,
    `EVAL return(1) # a`,
    `EVAL return(redis.call('time')) #`,
    `FCALL f # a`,
    `OBJECT FREQ s`,
    `SORT l LIMIT # #`,
    `SORT l BY nosort LIMIT # #`,
    `LCS s s MINMATCHLEN #`,
    `COPY s s8 DB #`,
    `MOVE s #`,
    `SELECT #`,
    `SWAPDB # #`,
    `INCRBY n #`,
    `DECRBY n #`,
    `INCRBYFLOAT n2 #`,
    `HINCRBY h f #`,
    `ZADD z4 # a`,
    `ZINCRBY z4 # a`,
    `SLOWLOG GET #`,
    `ACL LOG #`,
    `ACL GENPASS #`,
    `CLIENT KILL ID #`,
    `CLIENT KILL MAXAGE #`,
    `CLIENT UNBLOCK #`,
    `CLIENT LIST ID #`,
    `CLIENT PAUSE 1`,
    `CLUSTER KEYSLOT #`,
    `CLUSTER GETKEYSINSLOT # #`,
    `CLUSTER GETKEYSINSLOT 5 #`,
    `CLUSTER COUNTKEYSINSLOT #`,
    `MEMORY USAGE z SAMPLES #`,
    `MEMORY USAGE h SAMPLES #`,
    `DEBUG OBJECT s`,
    `DEBUG SLEEP 0`,
    `WAIT # 1`,
    `WAITAOF # # 1`,
    `CONFIG SET maxmemory-samples #`,
    `CONFIG SET list-max-listpack-size #`,
    `CONFIG SET set-max-intset-entries #`,
    `CONFIG SET hash-max-listpack-entries #`,
    `CONFIG SET slowlog-max-len #`,
    `CONFIG SET hz #`,
    `CONFIG SET proto-max-bulk-len #`,
    `CONFIG SET maxclients #`,
    `CONFIG SET timeout #`,
    `CONFIG SET lfu-log-factor #`,
    `CONFIG SET acllog-max-len #`,
    `PSETEX s # abc`,
    `RESTORE r # abc`,
    `VSIM v VALUES 2 1 0 COUNT #`,
    `VSIM v VALUES 2 1 0 COUNT 1 EF #`,
    `VSIM v VALUES # 1 0`,
    `VADD v VALUES # 1 0 c`,
    `VADD v9 REDUCE # VALUES 2 1 0 c`,
    `VADD v8 VALUES 2 1 0 c M #`,
    `VADD v7 VALUES 2 1 0 c EF #`,
    `VRANDMEMBER v @`,
    `VLINKS v a`,
    `VRANGE v - + #`,
    `JSON.ARRPOP j $.a #`,
    `JSON.ARRINSERT j $.a # 1`,
    `JSON.ARRTRIM j $.a # #`,
    `JSON.ARRINDEX j $.a 1 # #`,
    `JSON.NUMINCRBY j $.n #`,
    `JSON.STRAPPEND j $.s '"x"'`,
    `JSON.GET j $.a[#]`,
    `JSON.SET j $.a[#] 1`,
    `FT.CREATE i# PREFIX # p SCHEMA t TEXT`,
    `FT.CREATE iv SCHEMA v VECTOR FLAT 6 TYPE FLOAT32 DIM # DISTANCE_METRIC L2`,
    `FT.CREATE iw SCHEMA v VECTOR HNSW 10 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2 M # EF_CONSTRUCTION #`,
    `FT.CREATE ix SCHEMA v VECTOR FLAT 8 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2 INITIAL_CAP #`,
    `FT.CREATE it SCHEMA t TEXT`,
    `FT.SEARCH it * LIMIT # #`,
    `FT.SEARCH it * LIMIT 0 #`,
    `FT.SEARCH it a SLOP #`,
    `FT.SEARCH it a TIMEOUT #`,
    `FT.SEARCH it a RETURN # t`,
    `FT.SEARCH it a PARAMS # a b`,
    `FT.SEARCH it a INKEYS # b`,
    `FT.AGGREGATE it * LIMIT # #`,
    `FT.AGGREGATE it * WITHCURSOR COUNT # MAXIDLE #`,
    `FT.AGGREGATE it * GROUPBY # @t`,
    `FT.AGGREGATE it * SORTBY 1 @t MAX #`,
    `FT.CURSOR READ it # COUNT #`,
    `FT.SPELLCHECK it a DISTANCE #`,
    `FT.SUGADD su a #`,
    `FT.SUGGET su a MAX #`,
    `BF.RESERVE bf 0.01 #`,
    `HELLO #`,
    `AUTH #`,
    `PSYNC # #`,
    `REPLICAOF a #`,
    `SUBSCRIBE`,
    `EXPIRE s # NX`,
    `TOUCH #`,
    `LOLWUT VERSION # # #`,
];

private string[][] seed()
{
    return [q("SET", "s", "abc"), q("RPUSH", "l", 0, 1, 2, 3, 4, 5, 6, 7, 8), q("SADD", "t", "a", "b", "c"),
        q("HSET", "h", "f", 1, "g", 2), q("ZADD", "z", 1, "a", 2, "b", 3, "c"), q("GEOADD", "g", 1, 1, "a", 2, 2, "b"),
        q("XADD", "x", "1-1", "f", "v"), q("XADD", "x", "2-1", "f", "v"), q("XGROUP", "CREATE", "x", "gr", "0"),
        q("XREADGROUP", "GROUP", "gr", "c", "STREAMS", "x", ">"), q("VADD", "v", "VALUES", 2, 1, 0, "a"),
        q("VADD", "v", "VALUES", 2, 0, 1, "b"), q("JSON.SET", "j", "$", `{"a":[1,2,3],"s":"x","n":1}`)];
}

private string[][] numbers(size_t places)
{
    if (places == 0)
        return [[]];
    auto r = HUGE.map!(h => h.repeat(places).array).array;
    if (places > 1)
        foreach (few; ["0", "1"])
            foreach (h; HUGE[0 .. 3])
                r ~= [few ~ h.repeat(places - 1).array, h.repeat(places - 1).array ~ few];
    return r;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("huge-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    foreach (form; FORMS)
        foreach (n; numbers(form.count!(x => x == '#' || x == '@')))
        {
            string cmd;
            size_t at;
            foreach (x; form)
                cmd ~= x == '#' ? n[at++] : x == '@' ? (n[at] == "-1" ? n[at++] : n[at++].chompPrefix("-")) : [x].idup;
            try
            {
                auto c = new Client(port); // (with what SELECT, HELLO and the like leave)
                scope (exit) c.close;
                c.many(seed);
                c.many([cmd.split(" "), q("PING")]);
            }
            catch (Exception x)
                rep.fail(cmd ~ ": " ~ x.msg);
            if (!s.running || ask(port, q("PING"))[0].toString != "PONG")
            {
                rep.fail(cmd ~ ": the server is gone");
                s.start(true).up;
            }
        }
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
