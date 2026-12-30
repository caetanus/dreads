/// XADD IDMP and IDMPAUTO, XCFGSET and XIDMPRECORD answer as redis 8.10.2 did, and what a stream remembers is still
/// there after a kill -9, a BGREWRITEAOF, a DUMP and a RESTORE. [MODE,...]
module checks.idmp;

import lib, modes;
import std.regex : regex, replaceAll;

int run(Env e)
{
    return each(e, "idmp", ALL, (r, mode, port, srv) {
        auto c = new Client(port, 10.seconds);
        size_t n;
        size_t[string] ids; // those the server chose are told by the order in which they came
        string named(string id) { return format("ID%d", ids.require(id, ids.length + 1)); }
        foreach (l; ANSWERS.splitter('\n'))
        {
            if (l == "#")
            {
                c("FLUSHALL");
                c("SET", "str", 1);
                ids = null;
                continue;
            }
            auto p = l.findSplit(" -> ");
            auto got = p[0].startsWith("INFO ") ? memory(c, p[0][5 .. $])
                : c(p[0].split(" ").map!(w => w == "E" ? "" : w).array).toString;
            r.want(p[0], got.replaceAll!(m => named(m.hit))(regex(`\b1\d{12}-\d+`)), p[2]);
            n++;
        }
        r.want("questions asked", n, 184);

        enum KEYS = 8, PRODUCERS = 5, EACH = 90;
        c("FLUSHALL");
        string[3][] sent; // key, producer, name
        foreach (k; 0 .. KEYS)
            foreach (p; 0 .. PRODUCERS)
                foreach (i; 0 .. EACH)
                    sent ~= [format("k%d", k), format("p%d", p), i % 9 == 0 ? i.to!string : format("a longer name %d", i)];
        string add(Client c, string[3] s) { return c("XADD", s[0], "IDMP", s[1], s[2], "*", "f", "v").toString; }
        auto were = sent.map!(s => add(c, s)).array;
        r.want("ids given", were.dup.sort.uniq.count >= PRODUCERS * EACH, true);
        void same(Client c, string when, string to = "")
        {
            size_t wrong;
            foreach (i, s; sent)
                wrong += (to.length == 0 || s[0] == "k0") && add(c, [to.length ? to : s[0], s[1], s[2]]) != were[i];
            r.want("sent again " ~ when ~ ": other ids", wrong, 0);
            r.want("entries " ~ when, c("XLEN", to.length ? to : "k3").num, PRODUCERS * EACH);
            r.want("remembered " ~ when, memory(c, to.length ? to : "k3").split(" ")[2 .. 7],
                    ["100", "100", "5", "450", "450"]);
        }
        same(c, "at once");
        c("COPY", "k0", "{k0}copy");
        same(c, "to a copy", "{k0}copy");
        c("RESTORE", "again", 0, c("DUMP", "k0").s);
        same(c, "after DUMP and RESTORE", "again");
        c("DEL", "again", "{k0}copy");
        if (srv is null)
            return;
        srv.stop();
        srv.start(false);
        writable(port);
        c = new Client(port, 10.seconds);
        same(c, "after kill -9");
        if (mode.startsWith("raft"))
            return;
        c("BGREWRITEAOF");
        r.want("log rewritten", eventually(() => c("INFO", "persistence").s.canFind("aof_rewrite_in_progress:0"), 20.seconds), true);
        srv.stop();
        srv.start(false);
        writable(port);
        same(new Client(port, 10.seconds), "after BGREWRITEAOF and kill -9");
    }, "--appendonly", "yes");
}

/// entries now and ever, seconds, most, producers, names, names ever, duplicates
private string memory(Client c, string key)
{
    auto a = c("XINFO", "STREAM", key).a;
    return ["length", "entries-added", "idmp-duration", "idmp-maxsize", "pids-tracked", "iids-tracked", "iids-added",
        "iids-duplicates"].map!(f => a[a.countUntil!(x => x.s == f) + 1].num.to!string).join(" ");
}

private immutable string ANSWERS = `#
XADD x IDMP p1 i1 * f v -> ID1
XADD x IDMP p1 i1 * f v -> ID1
XADD x IDMP p1 i1 * f other -> ID1
XADD x IDMP p1 i2 * f v -> ID2
XADD x IDMP p2 i1 * f v -> ID3
XLEN x -> :3
XADD x IDMPAUTO p1 * f v -> ID4
XADD x IDMPAUTO p1 * f v -> ID4
XADD x IDMPAUTO p1 * f w -> ID5
XADD x IDMPAUTO p1 * f v g h -> ID6
XADD x IDMPAUTO p1 * g h f v -> ID6
XLEN x -> :6
XADD x IDMP p1 i9 5-5 f v -> -ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs
XADD x IDMP p1 i9 5-* f v -> -ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs
XADD x IDMP p1 * f v -> -ERR Invalid stream ID specified as stream command argument
XADD x IDMP E i1 * f v -> -ERR syntax error, IDMP requires a non-empty producer ID
XADD x IDMP p1 E * f v -> -ERR syntax error, IDMP requires a non-empty idempotent ID
XADD x IDMPAUTO E * f v -> -ERR syntax error, IDMPAUTO requires a non-empty producer ID
XADD x NOMKSTREAM IDMP p1 i1 * f v -> ID1
XADD none NOMKSTREAM IDMP p1 i1 * f v -> nil
XADD x IDMP p1 i5 NOMKSTREAM * f v -> ID7
XADD x IDMP p1 i6 MAXLEN 2 * f v -> ID8
XADD x MAXLEN 2 IDMP p1 i7 * f v -> ID9
XADD x MAXLEN 1 IDMP p1 i7 * f v -> ID9
XLEN x -> :2
XADD x IDMP p1 i8 IDMP p1 i9 * f v -> -ERR syntax error, IDMP/IDMPAUTO specified multiple times
XADD x IDMP p1 i8 IDMPAUTO p1 * f v -> -ERR syntax error, IDMP/IDMPAUTO specified multiple times
XADD str IDMP p i * f v -> -WRONGTYPE Operation against a key holding the wrong kind of value
XCFGSET x -> -ERR At least one parameter must be specified
XCFGSET x IDMP-DURATION 10 -> OK
XCFGSET x IDMP-MAXSIZE 5 -> OK
XCFGSET x IDMP-DURATION 0 -> -ERR IDMP-DURATION must be between 1 and 86400 seconds
XCFGSET x IDMP-DURATION -1 -> -ERR IDMP-DURATION must be between 1 and 86400 seconds
XCFGSET x IDMP-DURATION 86400 -> OK
XCFGSET x IDMP-DURATION 86401 -> -ERR IDMP-DURATION must be between 1 and 86400 seconds
XCFGSET x IDMP-DURATION x -> -ERR value is not an integer or out of range
XCFGSET x IDMP-MAXSIZE 0 -> -ERR IDMP-MAXSIZE must be between 1 and 10000 entries
XCFGSET x IDMP-MAXSIZE 10000 -> OK
XCFGSET x IDMP-MAXSIZE 10001 -> -ERR IDMP-MAXSIZE must be between 1 and 10000 entries
XCFGSET x IDMP-DURATION 7 IDMP-MAXSIZE 9 -> OK
XCFGSET x IDMP-DURATION -> -ERR syntax error
XCFGSET x FOO 1 -> -ERR syntax error
XCFGSET none IDMP-DURATION 7 -> -ERR no such key
XCFGSET str IDMP-DURATION 7 -> -WRONGTYPE Operation against a key holding the wrong kind of value
XIDMPRECORD x -> -ERR wrong number of arguments for 'xidmprecord' command
XIDMPRECORD x p3 a1 1-1 -> -ERR No such message in stream
XIDMPRECORD x p3 a1 zz -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD none p3 a1 1-1 -> -ERR no such key
XIDMPRECORD str p a 1-1 -> -WRONGTYPE Operation against a key holding the wrong kind of value
XADD x MAXLEN 5 IDMP p -> -ERR Invalid stream ID specified as stream command argument
XADD x MAXLEN 5 IDMP p i -> -ERR wrong number of arguments for 'xadd' command
XADD x NOMKSTREAM IDMP p i -> -ERR wrong number of arguments for 'xadd' command
XADD x NOMKSTREAM IDMP p -> -ERR Invalid stream ID specified as stream command argument
XADD x NOMKSTREAM IDMPAUTO p -> -ERR wrong number of arguments for 'xadd' command
XADD x NOMKSTREAM NOMKSTREAM IDMPAUTO -> -ERR Invalid stream ID specified as stream command argument
XADD x NOMKSTREAM NOMKSTREAM IDMP -> -ERR Invalid stream ID specified as stream command argument
XADD x IDMPAUTO p f -> -ERR Invalid stream ID specified as stream command argument
XADD x IDMPAUTO p i j -> -ERR Invalid stream ID specified as stream command argument
XADD x IDMP E E -> -ERR syntax error, IDMP requires a non-empty producer ID
XADD x IDMP E E * -> -ERR syntax error, IDMP requires a non-empty producer ID
XADD x IDMP p i IDMP p -> -ERR Invalid stream ID specified as stream command argument
XADD x MAXLEN 5 -> -ERR wrong number of arguments for 'xadd' command
XADD x NOMKSTREAM MAXLEN 5 -> -ERR wrong number of arguments for 'xadd' command
XADD x NOMKSTREAM NOMKSTREAM NOMKSTREAM -> -ERR wrong number of arguments for 'xadd' command
XADD x NOMKSTREAM NOMKSTREAM * -> -ERR wrong number of arguments for 'xadd' command
XADD x NOMKSTREAM * f -> -ERR wrong number of arguments for 'xadd' command
XADD x E f v -> -ERR Invalid stream ID specified as stream command argument
XADD x -5 f v -> -ERR Invalid stream ID specified as stream command argument
XADD x (5 f v -> -ERR Invalid stream ID specified as stream command argument
XADD x 0-0 f v -> -ERR The ID specified in XADD must be greater than 0-0
XADD x 0 f v -> -ERR The ID specified in XADD must be greater than 0-0
XADD x 0-* f v -> -ERR The ID specified in XADD is equal or smaller than the target stream top item
XADD x 5-*x f v -> -ERR Invalid stream ID specified as stream command argument
XADD x IDMP p i 5 f v -> -ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs
XADD x IDMP p i zz f v -> -ERR Invalid stream ID specified as stream command argument
XADD x IDMP p i zz f -> -ERR Invalid stream ID specified as stream command argument
XADD x IDMP p i 5-5 f -> -ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs
XADD none IDMP p i 5-5 f v -> -ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs
XADD none NOMKSTREAM IDMP p i 5-5 f v -> -ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs
XADD none IDMP p i * f v -> ID10
EXISTS none -> :1
XADD str IDMP p i 5-5 f v -> -ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs
XCFGSET x IDMP-DURATION 1.5 -> -ERR value is not an integer or out of range
XCFGSET x IDMP-DURATION 99999999999999999999 -> -ERR value is not an integer or out of range
XCFGSET x IDMP-DURATION x FOO -> -ERR value is not an integer or out of range
XCFGSET x IDMP-DURATION x IDMP-DURATION 5 -> -ERR value is not an integer or out of range
XCFGSET x IDMP-DURATION 5 FOO -> -ERR syntax error
XCFGSET x IDMP-DURATION 0 FOO -> -ERR IDMP-DURATION must be between 1 and 86400 seconds
XCFGSET x FOO -> -ERR syntax error
XCFGSET x IDMP-MAXSIZE 5 IDMP-MAXSIZE -> -ERR syntax error
XIDMPRECORD x p E 1-1 -> -ERR idempotent ID must be non-empty
XIDMPRECORD x E E 1-1 -> -ERR producer ID must be non-empty
XIDMPRECORD x E i zz -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD x p i 0-0 -> -ERR No such message in stream
XIDMPRECORD x p i * -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD x p i - -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD x p i 1 -> -ERR No such message in stream
XIDMPRECORD none E i 1-1 -> -ERR producer ID must be non-empty
XIDMPRECORD none p i zz -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD str E i zz -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD x p i 3-1 -> -ERR No such message in stream
XIDMPRECORD x p i 1-1 x -> -ERR wrong number of arguments for 'xidmprecord' command
XREADGROUP GROUP g c STREAMS x > -> -NOGROUP No such key 'x' or consumer group 'g' in XREADGROUP with GROUP option
#
XADD x 1-1 f v -> 1-1
XCFGSET x IDMP-MAXSIZE 3 -> OK
XADD x IDMP p 1 * f v -> ID1
XADD x IDMP p 2 * f v -> ID2
XADD x IDMP p 3 * f v -> ID3
XADD x IDMP p 4 * f v -> ID4
INFO x -> 5 5 100 3 1 3 4 0
XADD x IDMP p 2 * f v -> ID2
XADD x IDMP p 4 * f v -> ID4
XADD x IDMP p 1 * f v -> ID5
XADD x IDMP q 1 * f v -> ID6
XADD x IDMP q 1 * f v -> ID6
INFO x -> 7 7 100 3 2 4 6 3
XCFGSET x IDMP-MAXSIZE 3 -> OK
XADD x IDMP p 1 * f v -> ID5
XCFGSET x IDMP-MAXSIZE 4 -> OK
INFO x -> 7 7 100 4 0 0 6 4
XADD x IDMP p 1 * f v -> ID7
XADD x IDMPAUTO p * f v -> ID8
XADD x IDMPAUTO p * f v -> ID8
XADD x IDMPAUTO q * f v -> ID9
XADD x IDMPAUTO p * f v f v -> ID10
XADD x IDMPAUTO p * f v f v -> ID10
XADD x IDMPAUTO p * fv E -> ID11
XADD x IDMPAUTO p * E fv -> ID12
XADD x IDMPAUTO p MAXLEN 1 * E fv -> ID12
INFO x -> 13 13 100 4 2 5 12 7
XADD x MAXLEN 0 IDMP p last * f v -> ID13
XLEN x -> :0
XADD x IDMP p last * f v -> ID13
INFO x -> 0 14 100 4 2 5 13 8
COPY x {x}y -> :1
XADD {x}y IDMP p last * f v -> ID13
INFO {x}y -> 0 14 100 4 2 5 13 9
INFO x -> 0 14 100 4 2 5 13 8
DEL x -> :1
XADD x 1-1 f v -> 1-1
INFO x -> 1 1 100 100 0 0 0 0
#
XADD x 1-1 f v -> 1-1
XADD x 2-1 f v -> 2-1
XCFGSET x -> -ERR At least one parameter must be specified
XCFGSET x IDMP-DURATION 10 -> OK
XCFGSET x IDMP-MAXSIZE 5 -> OK
XCFGSET x IDMP-DURATION 0 -> -ERR IDMP-DURATION must be between 1 and 86400 seconds
XCFGSET x IDMP-DURATION -1 -> -ERR IDMP-DURATION must be between 1 and 86400 seconds
XCFGSET x IDMP-DURATION 86400 -> OK
XCFGSET x IDMP-DURATION 86401 -> -ERR IDMP-DURATION must be between 1 and 86400 seconds
XCFGSET x IDMP-DURATION x -> -ERR value is not an integer or out of range
XCFGSET x IDMP-MAXSIZE 0 -> -ERR IDMP-MAXSIZE must be between 1 and 10000 entries
XCFGSET x IDMP-MAXSIZE 10000 -> OK
XCFGSET x IDMP-MAXSIZE 10001 -> -ERR IDMP-MAXSIZE must be between 1 and 10000 entries
XCFGSET x IDMP-DURATION 7 IDMP-MAXSIZE 9 -> OK
XCFGSET x IDMP-DURATION -> -ERR syntax error
XCFGSET x FOO 1 -> -ERR syntax error
XCFGSET none IDMP-DURATION 7 -> -ERR no such key
XCFGSET str IDMP-DURATION 7 -> -WRONGTYPE Operation against a key holding the wrong kind of value
XIDMPRECORD x -> -ERR wrong number of arguments for 'xidmprecord' command
XIDMPRECORD x p3 a1 1-1 -> OK
XIDMPRECORD x p3 a1 zz -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD none p3 a1 1-1 -> -ERR no such key
XIDMPRECORD str p a 1-1 -> -WRONGTYPE Operation against a key holding the wrong kind of value
XCFGSET x IDMP-DURATION 1.5 -> -ERR value is not an integer or out of range
XCFGSET x IDMP-DURATION 99999999999999999999 -> -ERR value is not an integer or out of range
XCFGSET x IDMP-DURATION x FOO -> -ERR value is not an integer or out of range
XCFGSET x IDMP-DURATION x IDMP-DURATION 5 -> -ERR value is not an integer or out of range
XCFGSET x IDMP-DURATION 5 FOO -> -ERR syntax error
XCFGSET x IDMP-DURATION 0 FOO -> -ERR IDMP-DURATION must be between 1 and 86400 seconds
XCFGSET x FOO -> -ERR syntax error
XCFGSET x IDMP-MAXSIZE 5 IDMP-MAXSIZE -> -ERR syntax error
XIDMPRECORD x p E 1-1 -> -ERR idempotent ID must be non-empty
XIDMPRECORD x E E 1-1 -> -ERR producer ID must be non-empty
XIDMPRECORD x E i zz -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD x p i 0-0 -> -ERR No such message in stream
XIDMPRECORD x p i * -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD x p i - -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD x p i 1 -> -ERR No such message in stream
XIDMPRECORD none E i 1-1 -> -ERR producer ID must be non-empty
XIDMPRECORD none p i zz -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD str E i zz -> -ERR Invalid stream ID specified as stream command argument
XIDMPRECORD x p i 3-1 -> -ERR No such message in stream
XIDMPRECORD x p i 1-1 x -> -ERR wrong number of arguments for 'xidmprecord' command`;
