/// What a script may call: not the commands of a connection or of the server, as in Redis. [MODE,...]
///
/// redis.call raises the error, redis.pcall answers it. PUBSUB, LASTSAVE and what looks at no key are answered.
module checks.script_words;

import lib, raw, state, threads;
import std.path : buildPath;

private enum NOT = "ERR This Redis command is not allowed from script";
/// Those that Redis 8 refuses (its COMMAND says "noscript"), and CLUSTER, which we refuse whole.
private enum REFUSED = ["acl whoami", "auth x", "bgrewriteaof", "bgsave", "client id", "client kill x", "client list", "cluster info",
    "config get port", "config set maxmemory 1", "config resetstat", "debug sleep 0", "debug jmap", "DEBUG reload", "discard",
    "eval x 0", "eval_ro x 0", "evalsha x 0", "evalsha_ro x 0", "exec", "failover", "fcall x 0", "fcall_ro x 0", "function flush",
    "hello 3", "hotkeys get", "latency latest", "module list", "monitor", "multi", "psubscribe x", "psync", "punsubscribe", "quit",
    "replconf", "replicaof no one", "reset", "role", "save", "script flush", "shutdown nosave", "slaveof no one", "ssubscribe x",
    "subscribe x", "sunsubscribe", "sync", "unsubscribe", "unwatch", "watch a"];

private void words(ushort port, Report rep)
{
    auto c = new Client(port, 10.seconds);
    c("SET", "stays", 1);
    auto sub = new Client(port, 10.seconds);
    sub("SUBSCRIBE", "here");
    string of(string cmd) { return cmd.split.map!(w => "'" ~ w ~ "'").join(","); }

    foreach (cmd; REFUSED)
    {
        rep.want("pcall " ~ cmd, c("EVAL", format("local r=redis.pcall(%s) return type(r)=='table' and r.err or r", of(cmd)), 0).toString, NOT);
        auto r = c("EVAL", format("return redis.call(%s)", of(cmd)), 0);
        if (!r.err || !r.s.startsWith(NOT))
            rep.fail(format("call %s: %s", cmd, r));
    }
    foreach (a; [["", "ERR Please specify at least one argument for this redis lib call"], ["{}", "ERR Command arguments must be strings or integers"],
            ["'GET',{}", "ERR Command arguments must be strings or integers"], ["'nope'", "ERR Unknown command called from script"],
            ["'get'", "ERR Wrong number of args calling command from script"],
            ["'lastsave','x'", "ERR Wrong number of args calling command from script"]])
        rep.want("pcall " ~ a[0], c("EVAL", format("return redis.pcall(%s).err", a[0]), 0).toString, a[1]);
    rep.want("a function too", c("FUNCTION", "LOAD", "#!lua name=l\nredis.register_function('f', function() return redis.pcall('DEBUG','SLEEP','0').err end)").toString, "l");
    rep.want("a function too", c("FCALL", "f", 0).toString, NOT);

    foreach (a; [["'PUBSUB','NUMSUB','here','no'", "[here, :1, no, :0]"], ["'PUBSUB','CHANNELS'", "[here]"], ["'PUBSUB','CHANNELS','x*'", "[]"],
            ["'PUBSUB','NUMPAT'", ":0"], ["'PUBSUB','SHARDCHANNELS'", "[]"], ["'PUBLISH','here','m'", ":1"], ["'PING'", "PONG"], ["'ECHO','x'", "x"],
            ["'DBSIZE'", ":1"], ["'WAIT','0','0'", ":0"], ["'EXISTS','stays'", ":1"]])
        rep.want(a[0], c("EVAL", format("return redis.call(%s)", a[0]), 0).toString, a[1]);
    rep.want("LASTSAVE", c("EVAL", "return type(redis.call('LASTSAVE'))", 0).toString, "number");
    rep.want("the message", sub.read.toString, "[message, here, m]");
    rep.want("PUBSUB of no such word", c("EVAL", "return type(redis.pcall('PUBSUB','NOPE').err)", 0).toString, "string");
    rep.want("PUBSUB TAP", c("EVAL", "return type(redis.pcall('PUBSUB','TAP').err)", 0).toString, "string");
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("words-" ~ mode), port, mode.options);
    scope (exit) s.stop;
    s.start(true).up;
    words(port, rep);
}

int run(Env e) { return eachMode(e, e.withThreads("1", "4"), 1, &one); }
