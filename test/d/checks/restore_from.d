/// What comes from other servers is taken: DUMP and FUNCTION DUMP of Redis 8.10 and Valkey 9.2. [MODE,...]
///
/// With 1 and 4 shards (and 4 threads, without the functions): payloads made by those servers,
/// short, compressed, of every type; FUNCTION RESTORE with its three policies, which does all or
/// nothing; a library that does not load leaves the one it was to replace; damaged payloads are
/// refused; restored functions survive a kill -9. +@read does not allow the _RO scripts.
module checks.restore_from;

import lib, threads;
import std.range : chunks;
import std.random : Mt19937, uniform, unpredictableSeed;

private struct Payload
{
    string from, key, hex;

    string bytes() const { return unhex(hex); }
}

private string unhex(string h) { return h.chunks(2).map!(x => cast(char) x.to!ubyte(16)).array.idup; }

private immutable PAYLOADS = [
    Payload("redis8", "run", "00c30c412c016161e0ff00e017000161610f00509fa76efcea1aeb"),
    Payload("redis8", "text", "00c338421c1f74686520717569636b2062726f776e20666f78206a756d7073206f7665722074201e086c617a7920646f673b600de0ff2ce1d80d013b200f004a5b37c51a72820f"),
    Payload("redis8", "h", "10c3412b42e114e10200003c00866669656c6430078d76616c756520800501300e80160031e005160031a0160032e005160032a0160033e005160033a0160034e005160034a0160035e005160035a0160036e005160036a0160037e005160037a0160038e005160038a0160039e0051602390e8760e5033130088e80e080050231300fa0180031e006180031c0180032e006180032c0180033e006180033c0180034e006180034c0180035e006180035c0180036e006180036c0180037e006180037c0180038e006180038c0180039e006180039a0180032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90332390fff0f004472027f10071ea2"),
    Payload("redis8", "l", "120102c340ad42370b370200001e00906974656d20e00104013011e007110031e008110032e008110033e008110034e008110035e008110036e008110037e008110038e0081102391191e001ae600902313012e008120031e009120032e009120033e009120034e009120035e009120036e009120037e009120038e009120039e008120032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd03323912ff0f0042caf13310e90efe"),
    Payload("redis8", "s", "14c3407a41650d6501000014008f6d656d6265722da006013010e006100031e007100032e007100033e007100034e007100035e007100036e007100037e007100038e0071002391090a0a2a00602313011e007110031e008110032e008110033e008110034e008110035e008110036e008110037e008110038e00811023911ff0f00b79416b35d7f52bb"),
    Payload("redis8", "z", "11c340c24183078301000028008b6de0000006300c83302e3504e0021103310c8331e0051103320c8332e0051103330c8333e0051103340c8334e0051103350c8335e0051103360c8336e0051103370c8337e0051103380c8338e0051103390c83392011008ce000b2056d31300d843120b50005e003130031201320b7e004130032201320b9e004130033201320bbe004130034201320bde004130035201320bfe004130036201320c1e004130037201320c3e004130038201320c5e004130039201320c70105ff0f003b431c783f316b1f"),
    Payload("redis8", "i", "0b1404000000030000000100000002000000e09304000f006fab5644e6c097c1"),
    Payload("redis8", "x", "1b011000000000000000010000000000000001c340bd428c158c0200009b001e0100010101856669656c6406000102200e0800018b76616c7565206005010c0420140001e00b14402be008290003e00b290004e00b140005e00b140006e00b140007e00b140008e00b140009e00b14000ae00b14000be00b14000ce00b14000de00b14000ee00b14000fe00b140010e00b140011e00b140012e00b140013e00b140014e00b140015e00b140016e00b140017e00b140018e00b140019e00b14001ae00b14001be00b14001ce00b14001de0091400ff1e1e01010100001e010167060181ffffffffffffffff0200000000000000050000000000000001ecbf14ada20100000100000000000000060000000000000001ecbf14ada201000001010163ecbf14ada2010000ecbf14ada201000002000000000000000500000000000000010000000000000006000000000000000100406440640000000f00c4f6c20d2310be3a"),
    Payload("redis8", "functions", "f5404923216c7561206e616d653d6c6962620a72656469732e72656769737465725f66756e6374696f6e28276662272c2066756e6374696f6e286b2c61292072657475726e203220656e6429f5c3405c40a81f23216c7561206e616d653d6c6962610a2d2d20736f6d6520776f726473206865017265e044121d72656469732e72656769737465725f66756e6374696f6e28276661272c20e0000e116b2c61292072657475726e203120656e64290f00f03783ac38573e74"),
    Payload("valkey", "run", "00c30c412c016161e0ff00e017000161615100edeeb680318b696e"),
    Payload("valkey", "text", "00c338421c1f74686520717569636b2062726f776e20666f78206a756d7073206f7665722074201e086c617a7920646f673b600de0ff2ce1d80d013b205100f72a262bd713f18a"),
    Payload("valkey", "h", "10c3412b42e114e10200003c00866669656c6430078d76616c756520800501300e80160031e005160031a0160032e005160032a0160033e005160033a0160034e005160034a0160035e005160035a0160036e005160036a0160037e005160037a0160038e005160038a0160039e0051602390e8760e5033130088e80e080050231300fa0180031e006180031c0180032e006180032c0180033e006180033c0180034e006180034c0180035e006180035c0180036e006180036c0180037e006180037c0180038e006180038c0180039e006180039a0180032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90332390fff5100f9031391dd666d27"),
    Payload("valkey", "l", "120102c340ad42370b370200001e00906974656d20e00104013011e007110031e008110032e008110033e008110034e008110035e008110036e008110037e008110038e0081102391191e001ae600902313012e008120031e009120032e009120033e009120034e009120035e009120036e009120037e009120038e009120039e008120032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd03323912ff5100ffbbe0dddd887d7b"),
    Payload("valkey", "s", "14c3407a41650d6501000014008f6d656d6265722da006013010e006100031e007100032e007100033e007100034e007100035e007100036e007100037e007100038e0071002391090a0a2a00602313011e007110031e008110032e008110033e008110034e008110035e008110036e008110037e008110038e00811023911ff51000ae5075d901e213e"),
    Payload("valkey", "z", "11c340c24183078301000028008b6de0000006300c83302e3504e0021103310c8331e0051103320c8332e0051103330c8333e0051103340c8334e0051103350c8335e0051103360c8336e0051103370c8337e0051103380c8338e0051103390c83392011008ce000b2056d31300d843120b50005e003130031201320b7e004130032201320b9e004130033201320bbe004130034201320bde004130035201320bfe004130036201320c1e004130037201320c3e004130038201320c5e004130039201320c70105ff510086320d96f250189a"),
    Payload("valkey", "i", "0b1404000000030000000100000002000000e09304005100d2da47aa2ba1e444"),
    Payload("valkey", "x", "15011000000000000000010000000000000001c340bd428c158c0200009b001e0100010101856669656c6406000102200e0800018b76616c7565206005010c0420140001e00b14402be008290003e00b290004e00b140005e00b140006e00b140007e00b140008e00b140009e00b14000ae00b14000be00b14000ce00b14000de00b14000ee00b14000fe00b140010e00b140011e00b140012e00b140013e00b140014e00b140015e00b140016e00b140017e00b140018e00b140019e00b14001ae00b14001be00b14001ce00b14001de0091400ff1e1e01010100001e010167060181ffffffffffffffff0200000000000000050000000000000001f4bf14ada20100000100000000000000060000000000000001f4bf14ada201000001010163f4bf14ada2010000f4bf14ada20100000200000000000000050000000000000001000000000000000600000000000000015100f24b2c7a0f093159"),
    Payload("valkey", "functions", "f5c3405c40a81f23216c7561206e616d653d6c6962610a2d2d20736f6d6520776f726473206865017265e044121d72656469732e72656769737465725f66756e6374696f6e28276661272c20e0000e116b2c61292072657475726e203120656e6429f5404923216c7561206e616d653d6c6962620a72656469732e72656769737465725f66756e6374696f6e28276662272c2066756e6374696f6e286b2c61292072657475726e203220656e64295100ad2ccae6e245acee"),
];

// streams of before Redis 7 (6 added, the 3rd deleted, groups at 0, g1 read 4, 2 left) and of 7.0,
// and each group's name, entries-read and lag
private immutable OLD = [
    ["0f011000000000000000010000000000000000c3404a405716570000002300020104010101846461746105000103010020010381610204200a0001400a0062600a0002400a0063600a4022018164200a4039200a0065600a0005400a0066200a00ff02060002026731050004000000000000000100000000000000003ef783437a01000001000000000000000200000000000000003ef783437a01000001000000000000000400000000000000003ef783437a01000001000000000000000500000000000000003ef783437a0100000101036331313ef783437a01000004000000000000000100000000000000000000000000000002000000000000000000000000000000040000000000000000000000000000000500000000000000000267320000000009003d52ef6867521dfa",
        "g1 :1 :1, g2 :0 :2"],
    ["130110000000000000000100000000000000011d1d0000000a0001010001010181660200010201000100018176020401ff01010101010000010101670101010100000000000000010000000000000001f55a71c784010000010105416c696365f55a71c78401000001000000000000000100000000000000010b00a7a914a527ff9b9b",
        "g :1 :0"]
];

/// How to look at each key, and what is there (what is a list sorted).
private struct Want
{
    string key;
    string[] cmd;
    string[] value;
}

private Want[] wants()
{
    string[] each(int from, int to, string[] delegate(int) f) { return iota(from, to).map!f.join.sort.array; }
    return [
        Want("run", ["GET"], ["a".repeat(300).join]), Want("text", ["GET"], ["the quick brown fox jumps over the lazy dog; ".repeat(12).join]),
        Want("h", ["HGETALL"], each(0, 30, i => [format("field%d", i), format("value value %d", i)])),
        Want("l", ["LRANGE", "0", "-1"], each(0, 30, i => [format("item item item %d", i)])),
        Want("s", ["SMEMBERS"], each(0, 20, i => [format("member-member-%d", i)])),
        Want("z", ["ZRANGE", "0", "-1", "WITHSCORES"], each(0, 20, i => [format("mmmmmmmmmm%d", i), format("%.1f", i + .5)])),
        Want("i", ["SMEMBERS"], ["1", "2", "300000"]),
        Want("x", ["XRANGE", "-", "+"], each(1, 31, i => [format("[%d-1, [field, value value]]", i)]))
    ];
}

/// Every key of both servers, and damage.
private void keys(Client c, ref Mt19937 rnd, Report rep)
{
    foreach (p; PAYLOADS)
    {
        if (p.key == "functions")
            continue;
        immutable pay = p.bytes;
        auto w = wants.find!(x => x.key == p.key)[0];
        rep.want(format("%s of %s", p.key, p.from), c("RESTORE", p.key, 0, pay, "REPLACE").s, "OK");
        auto r = c(w.cmd[0], p.key, w.cmd[1 .. $]);
        rep.want(format("%s of %s", p.key, p.from), r.type == '*' ? r.a.map!(x => x.toString).array.sort.array : [r.toString], w.value);
        if (p.key == "x")
        {
            rep.want("the group of x, of " ~ p.from, c("XINFO", "GROUPS", "x").a.map!(g => g.a[7].s).array, ["6-1"]);
            rep.want("pending in x, of " ~ p.from, c("XPENDING", "x", "g", "-", "+", 9).a.map!(e => format("%s %s %s", e.a[0], e.a[1], e.a[3])).array,
                    ["5-1 c :1", "6-1 c :1"]);
        }
        foreach (_; 0 .. 60) // no checksum (zeros: not checked), so the decoder meets the damage
        {
            auto d = (pay[0 .. $ - 8] ~ "\0\0\0\0\0\0\0\0").dup;
            foreach (_i; 0 .. uniform(1, 5, rnd))
                d[uniform(1, $ - 10, rnd)] = cast(char) uniform(0, 256, rnd);
            c("RESTORE", "junk", 0, d.idup, "REPLACE");
        }
    }
    foreach (o; OLD)
    {
        rep.want("an old stream", c("RESTORE", "old", 0, unhex(o[0]), "REPLACE").s, "OK");
        rep.want("its groups", c("XINFO", "GROUPS", "old").a.map!(g => format("%s %s %s", g.a[1], g.a[9], g.a[11])).join(", "), o[1]);
    }
}

private string code(string lib, string fn, int n)
{
    return format("#!lua name=%s\nredis.register_function('%s', function(k,a) return %d end)", lib, fn, n);
}

/// `killed` gives a client again after a kill -9.
private void functions(Client c, Client delegate() killed, Report rep)
{
    void eq(string what, string got, string want) // (of an error: how it starts)
    {
        if (want.startsWith("-") ? !got.startsWith(want) : got != want)
            rep.want(what, got, want);
    }

    string restore(string[] a...) { return c("FUNCTION", "RESTORE", a).toString; }
    string call(string f) { return c("FCALL", f, 0).toString; }
    string all() // the libraries and what the two functions say
    {
        return format("%-(%s %) %s %s", c("FUNCTION", "LIST").a.map!(l => l.a[1].s).array.sort, call("fa"), call("fb"));
    }

    enum both = "liba libb :1 :2", none = "-ERR Function not found";
    foreach (p; PAYLOADS)
        if (p.key == "functions")
        {
            eq("from " ~ p.from, restore(p.bytes, "FLUSH"), "OK");
            eq("its functions", all, both);
            eq("again", restore(p.bytes), "-ERR Library lib");
            eq("replace", restore(p.bytes, "REPLACE"), "OK");
        }
    immutable own = c("FUNCTION", "DUMP").s;
    c("FUNCTION", "FLUSH");
    c("FUNCTION", "LOAD", code("other", "fb", 7));
    foreach (policy; ["APPEND", "REPLACE"])
    {
        eq("a function of another library, " ~ policy, restore(own, policy), "-ERR Function fb already exists");
        eq("all or nothing", all, "other " ~ none ~ " :7");
    }
    eq("flush", restore(own, "FLUSH"), "OK");
    eq("after a flush", all, both);
    // fa and fb trade libraries
    c("FUNCTION", "FLUSH");
    c("FUNCTION", "LOAD", code("liba", "fb", 3));
    c("FUNCTION", "LOAD", code("libb", "fa", 4));
    eq("functions that move", restore(own, "REPLACE"), "OK");
    eq("moved", all, both);
    foreach (text; ["syntax error(", "error('boom')", "local x=1",
            "redis.register_function('fa2',function() return 5 end) redis.register_function('fb',function() return 6 end)"])
    {
        eq("a bad library", c("FUNCTION", "LOAD", "REPLACE", "#!lua name=liba\n" ~ text).toString, "-ERR ");
        eq("the one it was to replace, after " ~ text[0 .. min($, 12)], all, both);
        eq("its new function", call("fa2"), none);
    }
    foreach (d; [["bad", "-ERR DUMP payload"], [own[0 .. $ - 3], "-ERR DUMP payload"], [own[0 .. 9] ~ "~" ~ own[10 .. $], "-ERR DUMP payload"],
            [c("DUMP", "run").s, "-ERR given type is not a function"]])
        eq("damaged", restore(d[0]), d[1]);
    eq("policy", restore(own, "FOO"), "-ERR Wrong restore policy given");
    eq("kill", c("FUNCTION", "KILL").toString, "-NOTBUSY");
    eq("list", c("FUNCTION", "LIST", "LIBRARYNAME", "*b", "WITHCODE").a.map!(l => l.a[$ - 1].s).join, code("libb", "fb", 2));
    eq("list without a name", c("FUNCTION", "LIST", "LIBRARYNAME").toString, "-ERR library name argument was not given");
    eq("list of what", c("FUNCTION", "LIST", "FOO").toString, "-ERR Unknown argument FOO");
    c = killed();
    eq("after kill -9", all, both);
    c("ACL", "SETUSER", "u", "on", ">p", "~*", "+@read", "+auth");
    c("AUTH", "u", "p");
    eq("+@read, EVAL_RO", c("EVAL_RO", "return 1", 0).toString, "-NOPERM");
    eq("+@read, FCALL_RO", c("FCALL_RO", "fa", 0).toString, "-NOPERM");
    eq("+@read, GET", c("GET", "run").s, "a".repeat(300).join);
}

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : withThreads(e, "1", "4"))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + i), seed = e.args.length > 1 ? e.args[1].to!uint : unpredictableSeed;
        auto rnd = Mt19937(seed);
        auto s = new Server(e.bin, format("%s/rfrom-%s", e.dir, mode), port, ["--appendonly", "yes"] ~ options(mode));
        scope (exit) s.stop();
        try
        {
            s.start(true).up;
            auto c = new Client(port);
            keys(c, rnd, rep);
            if (mode[0] == 'T')
                rep.want("it is there", c("PING").s, "PONG");
            else
                functions(c, { s.stop(); s.start().up; return new Client(port); }, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        if (!s.running)
            rep.fail("the server died");
        ok &= rep.end(rep.ok ? mode : format("%s (seed %d)", mode, seed)) == 0;
    }
    return !ok;
}
