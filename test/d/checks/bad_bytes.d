/// Requests that are none: told so in Redis' words, the connection closed, the server there for the others;
/// before a login too. And values as deep as they go through scripts.
module checks.bad_bytes;

import lib, raw;
import std.path : buildPath;

private struct Bad
{
    string sent, answer; /// (answer: null if Redis waits for more)
    bool ends = true;
}

private immutable BAD = [
    Bad("*1\r\n\"a\"\r\n", "expected '$', got '\"'"), Bad("*2\r\n$4\r\nPING\r\n'x y'\r\n", "expected '$', got '''"),
    Bad("*1\r\nfoo\r\n", "expected '$', got 'f'"), Bad("*2\r\n$4\r\nPING\r\n\r\n", "expected '$', got ' '"),
    Bad("*x\r\n", "invalid multibulk length"), Bad("*1\r\n$x\r\n", "invalid bulk length"),
    Bad("*1\r\n$536870913\r\n", "invalid bulk length"), Bad("*1\r\n$-5\r\n", "invalid bulk length"),
    Bad("SET a \"b\r\n", "unbalanced quotes in request"),
];

private void one(Env e, string mode, ushort port, Report rep)
{
    foreach (password; [false, true])
    {
        auto s = new Server(e.bin, e.dir.buildPath("bad-bytes-" ~ mode), port);
        s.opts = spread(mode) ~ (password ? ["--requirepass", "pw"] : null);
        scope (exit) s.stop;
        s.start(true);
        rep.want("starts", eventually(() { try return ask(port, q("PING"))[0].toString.length > 0; catch (Exception) return false; }), true);
        immutable pong = password ? "-NOAUTH Authentication required." : "PONG";
        foreach (b; BAD)
            foreach (before; ["", "*1\r\n$4\r\nPING\r\n"])
            {
                immutable what = format("%(%s%)%s", [before ~ b.sent], password ? " before the login" : "");
                try
                {
                    auto c = new Client(port);
                    scope (exit) c.close;
                    c.send(before ~ b.sent);
                    if (before.length)
                        rep.want(what ~ ": the one before", c.read().toString, pong);
                    rep.want(what, c.read().toString, "-ERR Protocol error: " ~ b.answer);
                    bool closed;
                    try
                        c("PING");
                    catch (Exception)
                        closed = true;
                    rep.want(what ~ ": closed", closed, true);
                }
                catch (Exception x)
                    rep.fail(what ~ ": " ~ x.msg);
                if (!s.running)
                {
                    rep.fail(what ~ ": the server is gone");
                    s.start(true);
                    eventually(() { try return ask(port, q("PING"))[0].toString.length > 0; catch (Exception) return false; });
                }
            }
        rep.want("the others are answered", ask(port, q("PING"))[0].toString, pong);
    }
    if (mode.startsWith("t"))
        return; // (no scripts there)

    auto s = new Server(e.bin, e.dir.buildPath("deep-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port);
    enum DEEP = 60;
    immutable lists = "[".repeat(DEEP).join ~ "7" ~ "]".repeat(DEEP).join;
    immutable maps = `{"a":`.repeat(DEEP).join ~ "7" ~ "}".repeat(DEEP).join;
    immutable packed = "\x91".repeat(DEEP / 2).join ~ "\x07";
    foreach (_; 0 .. 40)
    {
        rep.want("lists and back", c("EVAL", "return cjson.encode(cjson.decode(ARGV[1]))", "0", lists).toString, lists);
        rep.want("maps and back", c("EVAL", "return cjson.encode(cjson.decode(ARGV[1]))", "0", maps).toString, maps);
        rep.want("packed", c("EVAL", "local x=cmsgpack.unpack(ARGV[1]) local n=0 while type(x)=='table' do x=x[1] n=n+1 end return n",
                "0", packed).toString, format(":%d", DEEP / 2));
        rep.want("packing", c("EVAL", "local x={k=1} for i=1,14 do x={k=x} end return #cmsgpack.pack(x)", "0").toString, ":46");
        c("JSON.SET", "deep", "$", lists);
        rep.want("a reply", c("EVAL", "local x=redis.call('JSON.RESP',KEYS[1]) local n=0 while type(x)=='table' do x=x[#x] n=n+1 end return n",
                "1", "deep").toString, format(":%d", DEEP));
    }
}

int run(Env e) { return eachMode(e, ["1", "4"], 10, &one); }
