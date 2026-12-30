/// Every command and subcommand is of the categories that redis 8.10.2 has it in, and a rule about a category goes for
/// the subcommands that are of it: who has "+@all -@dangerous" does not make himself users nor change the options,
/// at once, in a transaction, from a script, nor after the server was killed. [MODE,...]
module checks.acl_cats;

import lib, modes, state;

/// Categories, and the commands that are in these and no other (:the arguments they need).
private immutable string[2][] CATS = [
    ["slow",
        "acl|cat acl|genpass acl|help acl|whoami cluster|countkeysinslot:1 cluster|getkeysinslot:2 cluster|help "
        ~ "cluster|info cluster|keyslot:1 cluster|links cluster|myid cluster|myshardid cluster|nodes cluster|shards "
        ~ "cluster|slot-stats:2 cluster|slots config|help hotkeys|help latency|help memory|doctor memory|help "
        ~ "memory|malloc-stats memory|purge memory|stats module|help pubsub|help slowlog|help"],
    ["admin dangerous slow",
        "acl|deluser:1 acl|dryrun:2 acl|getuser:1 acl|list acl|load acl|log acl|save acl|setuser:1 acl|users "
        ~ "bgrewriteaof bgsave cluster|addslots:1 cluster|addslotsrange:2 cluster|bumpepoch "
        ~ "cluster|count-failure-reports:1 cluster|delslots:1 cluster|delslotsrange:2 cluster|failover "
        ~ "cluster|flushslots cluster|forget:1 cluster|meet:2 cluster|replicas:1 cluster|replicate:1 cluster|reset "
        ~ "cluster|saveconfig cluster|set-config-epoch:1 cluster|setslot:2 cluster|slaves:1 cluster|syncslots:1 "
        ~ "config|get:1 config|resetstat config|rewrite config|set:2 debug:1 failover hotkeys|get hotkeys|reset "
        ~ "hotkeys|start hotkeys|stop latency|doctor latency|graph:1 latency|histogram latency|history:1 latency|latest "
        ~ "latency|reset module|list module|load:1 module|loadex:1 module|unload:1 monitor psync:2 replconf replicaof:2 "
        ~ "save shutdown slaveof:2 slowlog|get slowlog|len slowlog|reset sync"],
    ["fast string write",
        "append:2 decr:1 decrby:2 delex:1 getdel:1 getex:1 getset:2 incr:1 incrby:2 incrbyfloat:2 increx:1 setnx:2"],
    ["connection fast",
        "asking echo:1 ping readonly readwrite select:1"],
    ["bitmap read slow",
        "bitcount:1 bitpos:2"],
    ["bitmap slow write",
        "bitfield:1 bitop:3 setbit:3"],
    ["bitmap fast read",
        "bitfield_ro:1 getbit:2"],
    ["blocking list slow write",
        "blmove:5 blmovem:5 blmpop:4 blpop:2 brpop:2 brpoplpush:3"],
    ["blocking slow sortedset write",
        "bzmpop:4"],
    ["blocking fast sortedset write",
        "bzpopmax:2 bzpopmin:2"],
    ["connection slow",
        "client|caching:1 client|getname client|getredir client|help client|id client|info client|no-touch:1 "
        ~ "client|reply:1 client|setinfo:2 client|setname:1 client|tracking:1 client|trackinginfo command|count "
        ~ "command|docs command|getkeys:1 command|getkeysandflags:1 command|help command|info command|list"],
    ["admin connection dangerous slow",
        "client|kill:1 client|list client|no-evict:1 client|pause:1 client|unblock:1 client|unpause"],
    ["keyspace slow write",
        "copy:2 del:1 rename:2"],
    ["fast keyspace read",
        "dbsize exists:1 expiretime:1 pexpiretime:1 pttl:1 touch:1 ttl:1 type:1"],
    ["fast read string",
        "digest:1 get:1 mget:1 strlen:1"],
    ["fast transaction",
        "discard multi unwatch watch:1"],
    ["keyspace read slow",
        "dump:1 object|encoding:1 object|freq:1 object|idletime:1 object|refcount:1 randomkey scan:1"],
    ["scripting slow",
        "eval:2 eval_ro:2 evalsha:2 evalsha_ro:2 fcall:2 fcall_ro:2 function|dump function|help function|kill "
        ~ "function|list function|stats script|debug:1 script|exists:1 script|flush script|help script|kill script|load:1"],
    ["slow transaction",
        "exec"],
    ["fast keyspace write",
        "expire:2 expireat:2 move:2 persist:1 pexpire:2 pexpireat:2 renamenx:2 unlink:1"],
    ["dangerous keyspace slow write",
        "flushall flushdb migrate:5 restore:3"],
    ["scripting slow write",
        "function|delete:1 function|flush function|load:1 function|restore:1"],
    ["geo slow write",
        "geoadd:4 georadius:5 georadiusbymember:4 geosearchstore:7"],
    ["geo read slow",
        "geodist:3 geohash:1 geopos:1 georadius_ro:5 georadiusbymember_ro:4 geosearch:6"],
    ["read slow string",
        "getrange:3 lcs:2 substr:3"],
    ["fast hash write",
        "hdel:2 hexpire:5 hexpireat:5 hgetdel:4 hgetex:4 hincrby:3 hincrbyfloat:3 hmset:3 hpersist:4 hpexpire:5 "
        ~ "hpexpireat:5 hset:3 hsetex:5 hsetnx:3"],
    ["fast hash read",
        "hexists:2 hexpiretime:4 hget:2 hlen:1 hmget:2 hpexpiretime:4 hpttl:4 hstrlen:2 httl:4"],
    ["hash read slow",
        "hgetall:1 hkeys:1 hrandfield:1 hscan:2 hvals:1"],
    ["dangerous slow",
        "info"],
    ["json write",
        "json.arrappend:2 json.arrinsert:4 json.arrpop:1 json.arrtrim:4 json.clear:1 json.del:1 json.forget:1 "
        ~ "json.merge:3 json.mset:3 json.numincrby:3 json.nummultby:3 json.numpowby:3 json.set:3 json.strappend:2 "
        ~ "json.toggle:2"],
    ["json read",
        "json.arrindex:3 json.arrlen:1 json.debug:1 json.get:1 json.mget:2 json.objkeys:1 json.objlen:1 json.resp:1 "
        ~ "json.strlen:1 json.type:1"],
    ["dangerous keyspace read slow",
        "keys:1"],
    ["admin dangerous fast",
        "lastsave role"],
    ["list read slow",
        "lindex:2 lpos:2 lrange:3"],
    ["list slow write",
        "linsert:4 lmove:4 lmovem:4 lmpop:3 lrem:3 lset:3 ltrim:3 rpoplpush:2"],
    ["fast list read",
        "llen:1"],
    ["fast read",
        "lolwut"],
    ["fast list write",
        "lpop:1 lpush:2 lpushx:2 rpop:1 rpush:2 rpushx:2"],
    ["read slow",
        "memory|usage:1"],
    ["slow string write",
        "mset:2 msetex:3 msetnx:2 psetex:3 set:2 setex:3 setrange:3"],
    ["keyspace slow",
        "object|help"],
    ["fast hyperloglog write",
        "pfadd:1"],
    ["hyperloglog read slow",
        "pfcount:1"],
    ["hyperloglog slow write",
        "pfmerge:1"],
    ["pubsub slow",
        "psubscribe:1 pubsub|channels pubsub|numpat pubsub|numsub pubsub|shardchannels pubsub|shardnumsub punsubscribe "
        ~ "ssubscribe:1 subscribe:1 sunsubscribe unsubscribe"],
    ["fast pubsub",
        "publish:2 spublish:2"],
    ["fast set write",
        "sadd:2 smove:3 spop:1 srem:2"],
    ["fast read set",
        "scard:1 sismember:2 smismember:2"],
    ["read set slow",
        "sdiff:1 sdiffcard:2 sinter:1 sintercard:2 smembers:1 srandmember:1 sscan:2 sunion:1 sunioncard:2"],
    ["set slow write",
        "sdiffstore:2 sinterstore:2 sunionstore:2"],
    ["dangerous list set slow sortedset write",
        "sort:1"],
    ["dangerous list read set slow sortedset",
        "sort_ro:1"],
    ["dangerous fast keyspace write",
        "swapdb:2"],
    ["fast",
        "time"],
    ["blocking connection slow",
        "wait:2 waitaof:3"],
    ["fast stream write",
        "xack:3 xackdel:5 xadd:4 xautoclaim:5 xcfgset:1 xclaim:5 xdel:2 xdelex:4 xidmprecord:4 xnack:6 xsetid:2"],
    ["slow stream write",
        "xgroup|create:3 xgroup|createconsumer:3 xgroup|delconsumer:3 xgroup|destroy:2 xgroup|setid:3 xtrim:3"],
    ["slow stream",
        "xgroup|help xinfo|help"],
    ["read slow stream",
        "xinfo|consumers:2 xinfo|groups:1 xinfo|stream:1 xpending:2 xrange:3 xrevrange:3"],
    ["fast read stream",
        "xlen:1"],
    ["blocking read slow stream",
        "xread:3"],
    ["blocking slow stream write",
        "xreadgroup:6"],
    ["fast sortedset write",
        "zadd:3 zincrby:3 zpopmax:1 zpopmin:1 zrem:2"],
    ["fast read sortedset",
        "zcard:1 zcount:3 zlexcount:3 zmscore:2 zrank:2 zrevrank:2 zscore:2"],
    ["read slow sortedset",
        "zdiff:2 zinter:2 zintercard:2 zrandmember:1 zrange:3 zrangebylex:3 zrangebyscore:3 zrevrange:3 "
        ~ "zrevrangebylex:3 zrevrangebyscore:3 zscan:2 zunion:2"],
    ["slow sortedset write",
        "zdiffstore:3 zinterstore:3 zmpop:3 zrangestore:4 zremrangebylex:3 zremrangebyrank:3 zremrangebyscore:3 "
        ~ "zunionstore:3"],
];
private enum COMMANDS = 405;
private immutable ALL_CATS = "admin bitmap blocking connection dangerous fast geo hash hyperloglog json keyspace list pubsub read scripting search set slow sortedset stream string transaction write";

int run(Env e)
{
    return each(e, "acl-cats", ALL, (r, mode, port, srv) {
        auto c = new Client(port, 20.seconds);
        string[][] cmds;
        string[] of;
        foreach (l; CATS)
            foreach (w; l[1].split(" "))
            {
                auto p = w.findSplit(":");
                cmds ~= p[0].split("|") ~ "1".repeat(p[2].length ? p[2].to!int : 0).array;
                of ~= " " ~ l[0] ~ " ";
            }
        r.want("commands", cmds.length, COMMANDS);
        size_t asked;
        foreach (cat; ALL_CATS.split(" "))
            foreach (given; [true, false])
            {
                c("ACL", "DELUSER", "w");
                r.want(cat, c(["ACL", "SETUSER", "w", "on", ">p", "~*", "&*"] ~ (given ? ["-@all", "+@" ~ cat] : ["+@all", "-@" ~ cat])).toString, "OK");
                foreach (i, a; c.many(cmds.map!(x => q("ACL", "DRYRUN", "w") ~ x).array))
                {
                    auto s = a.toString;
                    immutable may = s == "OK";
                    if (!may && !s.canFind("no permissions to run"))
                        r.fail(format("%s: %s", cmds[i], s));
                    r.want(format("%s%s: %-(%s %)", given ? "+@" : "-@", cat, cmds[i]), may, of[i].canFind(" " ~ cat ~ " ") == given);
                    asked++;
                }
            }
        r.want("asked", asked, COMMANDS * 2 * ALL_CATS.split(" ").length);

        // for real
        static immutable NO = ["ACL SETUSER me on nopass ~* +@all", "ACL LIST", "ACL GETUSER w", "CONFIG SET maxmemory 1", "CONFIG GET port",
            "CLIENT KILL ID 999999", "CLIENT LIST", "SLOWLOG GET", "SLOWLOG RESET", "LATENCY RESET", "HOTKEYS GET", "FLUSHALL"];
        static immutable YES = ["ACL WHOAMI", "CLIENT ID", "CLIENT SETNAME x", "COMMAND COUNT", "SET {w}k 1", "OBJECT ENCODING {w}k", "XINFO HELP"];
        void tries(string when)
        {
            auto w = new Client(port, 10.seconds);
            r.want(when ~ ": AUTH", w("AUTH", "w", "p").toString, "OK");
            foreach (l; NO)
            {
                r.want(when ~ ": " ~ l, w(l.split(" ")).toString.startsWith("-NOPERM"), true);
                w("MULTI");
                r.want(when ~ ", in MULTI: " ~ l, w(l.split(" ")).toString.startsWith("-NOPERM"), true);
                w("DISCARD");
                if (mode != "T4" && !l.startsWith("ACL")) // (no scripts there; ACL is for none)
                    r.want(when ~ ", from a script: " ~ l, w("EVAL", format("return redis.pcall(%(%s,%))", l.split(" ")), 0).err, true);
            }
            foreach (l; YES)
                r.want(when ~ ": " ~ l, w(l.split(" ")).err, false);
            w.close;
        }
        foreach (rules; [["+@all", "-@dangerous"], ["+@all", "-@admin", "-@dangerous"], ["(~* +@all -@dangerous)"]])
        {
            c("ACL", "DELUSER", "w");
            c(["ACL", "SETUSER", "w", "on", ">p", "~*", "&*"] ~ rules);
            tries(rules.join(" "));
        }
        c("ACL", "SETUSER", "w", "-@all", "+@all", "-@dangerous");
        srv.stop;
        srv.start(false).up;
        writable(port);
        c = new Client(port, 20.seconds);
        tries("after a kill");

        // the last rule wins, of the whole command or of one part of it
        foreach (l; ["+@all -@dangerous +config|get -> yn", "+@all -@dangerous +config -> yy", "+@all +@dangerous -config|set -> yn",
                "+config|set +@all -> yy", "-@all +config -config|get -> ny", "+@all -config -> nn", "-@all +@admin -config|set -> yn",
                "+@all -config|set +@admin -> yy", "+config -@dangerous +@admin -@all -> nn"])
        {
            auto p = l.findSplit(" -> ");
            c("ACL", "DELUSER", "w");
            c(["ACL", "SETUSER", "w", "on", ">p", "~*"] ~ p[0].split(" "));
            r.want(p[0], [q("GET", "port"), q("SET", "maxmemory", 0)].map!(x => c(q("ACL", "DRYRUN", "w", "CONFIG") ~ x).toString == "OK" ? "y" : "n").join, p[2]);
        }
        foreach (l; ["AUTH x", "HELLO", "QUIT", "RESET"]) // for everybody
            r.want(l, c(q("ACL", "DRYRUN", "w") ~ l.split(" ")).toString, "OK");
    }, "--appendonly", "yes", "--appendfsync", "always");
}
