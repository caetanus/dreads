// GENERATED from Valkey src/commands/*.json (acl_categories + group + flags).
// Regenerate: see the generator in git history / AUTH-ACL-PLAN.md. Do not hand-edit.
module dreads.aclcat;

/// One bit per ACL category. `@all` is handled specially (all commands).
enum AclCat : uint
{
    admin = 1u << 0,
    bitmap = 1u << 1,
    blocking = 1u << 2,
    cluster = 1u << 3,
    connection = 1u << 4,
    dangerous = 1u << 5,
    fast = 1u << 6,
    generic = 1u << 7,
    geo = 1u << 8,
    hash = 1u << 9,
    hyperloglog = 1u << 10,
    keyspace = 1u << 11,
    list = 1u << 12,
    pubsub = 1u << 13,
    read = 1u << 14,
    scripting = 1u << 15,
    sentinel = 1u << 16,
    server = 1u << 17,
    set = 1u << 18,
    slow = 1u << 19,
    sortedset = 1u << 20,
    stream = 1u << 21,
    string = 1u << 22,
    transaction = 1u << 23,
    write = 1u << 24,
    search = 1u << 25, // Redis 8 Query Engine (FT.*)
    json = 1u << 26, // RedisJSON (JSON.*)
}

/// A command's canonical name (lowercase) and its category bitmask.
struct CmdCats { string name; uint cats; }

/// CTFE index of a (lowercase) command name in gCmdCats — the compile-time
/// labels for dispatch's integer switch. A typo'd name is a compile error.
template cmdIx(string lower)
{
    enum int cmdIx = {
        foreach (i, c; gCmdCats)
            if (c.name == lower)
                return cast(int) i;
        assert(false, "cmdIx: unknown command " ~ lower);
    }();
}

/// The space for a command's name: no known one is longer. (Where only 16 bytes were kept, GEORADIUSBYMEMBER
/// went around the log, raft and the owner of its key.)
enum size_t CMD_NAME_MAX = 24;

/// All top-level commands with their categories; array index is the
/// command's ACL bit index (see aclCmdIndex).
immutable CmdCats[] gCmdCats = [
    {"acl", AclCat.server | AclCat.slow},
    {"append", AclCat.fast | AclCat.string | AclCat.write},
    {"asking", AclCat.cluster | AclCat.connection | AclCat.fast},
    {"auth", AclCat.connection | AclCat.fast},
    {"bgrewriteaof", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"bgsave", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"bitcount", AclCat.bitmap | AclCat.read | AclCat.slow},
    {"bitfield", AclCat.bitmap | AclCat.slow | AclCat.write},
    {"bitfield_ro", AclCat.bitmap | AclCat.fast | AclCat.read},
    {"bitop", AclCat.bitmap | AclCat.slow | AclCat.write},
    {"bitpos", AclCat.bitmap | AclCat.read | AclCat.slow},
    {"blmove", AclCat.blocking | AclCat.list | AclCat.slow | AclCat.write},
    {"blmovem", AclCat.blocking | AclCat.list | AclCat.slow | AclCat.write},
    {"blmpop", AclCat.blocking | AclCat.list | AclCat.slow | AclCat.write},
    {"blpop", AclCat.blocking | AclCat.list | AclCat.slow | AclCat.write},
    {"brpop", AclCat.blocking | AclCat.list | AclCat.slow | AclCat.write},
    {"brpoplpush", AclCat.blocking | AclCat.list | AclCat.slow | AclCat.write},
    {"bzmpop", AclCat.blocking | AclCat.slow | AclCat.sortedset | AclCat.write},
    {"bzpopmax", AclCat.blocking | AclCat.fast | AclCat.sortedset | AclCat.write},
    {"bzpopmin", AclCat.blocking | AclCat.fast | AclCat.sortedset | AclCat.write},
    {"client", AclCat.connection | AclCat.slow},
    {"cluster", AclCat.cluster | AclCat.slow},
    {"clusterscan", AclCat.cluster | AclCat.keyspace | AclCat.read | AclCat.slow},
    {"command", AclCat.connection | AclCat.server | AclCat.slow},
    {"commandlog", AclCat.server | AclCat.slow},
    {"config", AclCat.server | AclCat.slow},
    {"copy", AclCat.generic | AclCat.keyspace | AclCat.slow | AclCat.write},
    {"dbsize", AclCat.fast | AclCat.keyspace | AclCat.read | AclCat.server},
    {"debug", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"decr", AclCat.fast | AclCat.string | AclCat.write},
    {"decrby", AclCat.fast | AclCat.string | AclCat.write},
    {"del", AclCat.generic | AclCat.keyspace | AclCat.slow | AclCat.write},
    {"delex", AclCat.fast | AclCat.string | AclCat.write},
    {"delifeq", AclCat.fast | AclCat.string | AclCat.write},
    {"digest", AclCat.fast | AclCat.read | AclCat.string},
    {"discard", AclCat.fast | AclCat.transaction},
    {"dreads", AclCat.connection | AclCat.fast},
    {"dump", AclCat.generic | AclCat.keyspace | AclCat.read | AclCat.slow},
    {"echo", AclCat.connection | AclCat.fast},
    {"eval", AclCat.scripting | AclCat.slow},
    {"eval_ro", AclCat.scripting | AclCat.slow},
    {"evalsha", AclCat.scripting | AclCat.slow},
    {"evalsha_ro", AclCat.scripting | AclCat.slow},
    {"exec", AclCat.slow | AclCat.transaction},
    {"exists", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.read},
    {"expire", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.write},
    {"expireat", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.write},
    {"expiretime", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.read},
    {"failover", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"fcall", AclCat.scripting | AclCat.slow},
    {"fcall_ro", AclCat.scripting | AclCat.slow},
    {"flushall", AclCat.dangerous | AclCat.keyspace | AclCat.server | AclCat.slow | AclCat.write},
    {"flushdb", AclCat.dangerous | AclCat.keyspace | AclCat.server | AclCat.slow | AclCat.write},
    {"function", AclCat.scripting | AclCat.slow},
    {"geoadd", AclCat.geo | AclCat.slow | AclCat.write},
    {"geodist", AclCat.geo | AclCat.read | AclCat.slow},
    {"geohash", AclCat.geo | AclCat.read | AclCat.slow},
    {"geopos", AclCat.geo | AclCat.read | AclCat.slow},
    {"georadius", AclCat.geo | AclCat.slow | AclCat.write},
    {"georadius_ro", AclCat.geo | AclCat.read | AclCat.slow},
    {"georadiusbymember", AclCat.geo | AclCat.slow | AclCat.write},
    {"georadiusbymember_ro", AclCat.geo | AclCat.read | AclCat.slow},
    {"geosearch", AclCat.geo | AclCat.read | AclCat.slow},
    {"geosearchstore", AclCat.geo | AclCat.slow | AclCat.write},
    {"get", AclCat.fast | AclCat.read | AclCat.string},
    {"getbit", AclCat.bitmap | AclCat.fast | AclCat.read},
    {"getdel", AclCat.fast | AclCat.string | AclCat.write},
    {"getex", AclCat.fast | AclCat.string | AclCat.write},
    {"getrange", AclCat.read | AclCat.slow | AclCat.string},
    {"getset", AclCat.fast | AclCat.string | AclCat.write},
    {"hdel", AclCat.fast | AclCat.hash | AclCat.write},
    {"hello", AclCat.connection | AclCat.fast},
    {"hexists", AclCat.fast | AclCat.hash | AclCat.read},
    {"hexpire", AclCat.fast | AclCat.hash | AclCat.write},
    {"hexpireat", AclCat.fast | AclCat.hash | AclCat.write},
    {"hexpiretime", AclCat.fast | AclCat.hash | AclCat.read},
    {"hget", AclCat.fast | AclCat.hash | AclCat.read},
    {"hgetall", AclCat.hash | AclCat.read | AclCat.slow},
    {"hgetdel", AclCat.fast | AclCat.hash | AclCat.write},
    {"hgetex", AclCat.fast | AclCat.hash | AclCat.write},
    {"hincrby", AclCat.fast | AclCat.hash | AclCat.write},
    {"hincrbyfloat", AclCat.fast | AclCat.hash | AclCat.write},
    {"hkeys", AclCat.hash | AclCat.read | AclCat.slow},
    {"hlen", AclCat.fast | AclCat.hash | AclCat.read},
    {"hmget", AclCat.fast | AclCat.hash | AclCat.read},
    {"hmset", AclCat.fast | AclCat.hash | AclCat.write},
    {"hpersist", AclCat.fast | AclCat.hash | AclCat.write},
    {"hpexpire", AclCat.fast | AclCat.hash | AclCat.write},
    {"hpexpireat", AclCat.fast | AclCat.hash | AclCat.write},
    {"hpexpiretime", AclCat.fast | AclCat.hash | AclCat.read},
    {"hpttl", AclCat.fast | AclCat.hash | AclCat.read},
    {"hrandfield", AclCat.hash | AclCat.read | AclCat.slow},
    {"hscan", AclCat.hash | AclCat.read | AclCat.slow},
    {"hset", AclCat.fast | AclCat.hash | AclCat.write},
    {"hsetex", AclCat.fast | AclCat.hash | AclCat.write},
    {"hsetnx", AclCat.fast | AclCat.hash | AclCat.write},
    {"hstrlen", AclCat.fast | AclCat.hash | AclCat.read},
    {"httl", AclCat.fast | AclCat.hash | AclCat.read},
    {"hvals", AclCat.hash | AclCat.read | AclCat.slow},
    {"incr", AclCat.fast | AclCat.string | AclCat.write},
    {"incrby", AclCat.fast | AclCat.string | AclCat.write},
    {"incrbyfloat", AclCat.fast | AclCat.string | AclCat.write},
    {"increx", AclCat.fast | AclCat.string | AclCat.write},
    {"info", AclCat.dangerous | AclCat.server | AclCat.slow},
    {"keys", AclCat.dangerous | AclCat.generic | AclCat.keyspace | AclCat.read | AclCat.slow},
    {"lastsave", AclCat.admin | AclCat.dangerous | AclCat.fast | AclCat.server},
    {"latency", AclCat.server | AclCat.slow},
    {"lcs", AclCat.read | AclCat.slow | AclCat.string},
    {"lindex", AclCat.list | AclCat.read | AclCat.slow},
    {"linsert", AclCat.list | AclCat.slow | AclCat.write},
    {"llen", AclCat.fast | AclCat.list | AclCat.read},
    {"lmove", AclCat.list | AclCat.slow | AclCat.write},
    {"lmovem", AclCat.list | AclCat.slow | AclCat.write},
    {"lmpop", AclCat.list | AclCat.slow | AclCat.write},
    {"lolwut", AclCat.fast | AclCat.read | AclCat.server},
    {"lpop", AclCat.fast | AclCat.list | AclCat.write},
    {"lpos", AclCat.list | AclCat.read | AclCat.slow},
    {"lpush", AclCat.fast | AclCat.list | AclCat.write},
    {"lpushx", AclCat.fast | AclCat.list | AclCat.write},
    {"lrange", AclCat.list | AclCat.read | AclCat.slow},
    {"lrem", AclCat.list | AclCat.slow | AclCat.write},
    {"lset", AclCat.list | AclCat.slow | AclCat.write},
    {"ltrim", AclCat.list | AclCat.slow | AclCat.write},
    {"memory", AclCat.server | AclCat.slow},
    {"mget", AclCat.fast | AclCat.read | AclCat.string},
    {"migrate", AclCat.dangerous | AclCat.generic | AclCat.keyspace | AclCat.slow | AclCat.write},
    {"module", AclCat.server | AclCat.slow},
    {"monitor", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"move", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.write},
    {"mset", AclCat.slow | AclCat.string | AclCat.write},
    {"msetex", AclCat.slow | AclCat.string | AclCat.write},
    {"msetnx", AclCat.slow | AclCat.string | AclCat.write},
    {"multi", AclCat.fast | AclCat.transaction},
    {"object", AclCat.generic | AclCat.slow},
    {"persist", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.write},
    {"pexpire", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.write},
    {"pexpireat", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.write},
    {"pexpiretime", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.read},
    {"pfadd", AclCat.fast | AclCat.hyperloglog | AclCat.write},
    {"pfcount", AclCat.hyperloglog | AclCat.read | AclCat.slow},
    {"pfdebug", AclCat.admin | AclCat.dangerous | AclCat.hyperloglog | AclCat.slow | AclCat.write},
    {"pfmerge", AclCat.hyperloglog | AclCat.slow | AclCat.write},
    {"pfselftest", AclCat.admin | AclCat.dangerous | AclCat.hyperloglog | AclCat.slow},
    {"ping", AclCat.connection | AclCat.fast},
    {"psetex", AclCat.slow | AclCat.string | AclCat.write},
    {"psubscribe", AclCat.pubsub | AclCat.slow},
    {"psync", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"pttl", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.read},
    {"publish", AclCat.fast | AclCat.pubsub},
    {"pubsub", AclCat.pubsub | AclCat.slow},
    {"punsubscribe", AclCat.pubsub | AclCat.slow},
    {"quit", AclCat.connection | AclCat.fast},
    {"randomkey", AclCat.generic | AclCat.keyspace | AclCat.read | AclCat.slow},
    {"readonly", AclCat.cluster | AclCat.connection | AclCat.fast},
    {"readwrite", AclCat.cluster | AclCat.connection | AclCat.fast},
    {"rename", AclCat.generic | AclCat.keyspace | AclCat.slow | AclCat.write},
    {"renamenx", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.write},
    {"replconf", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"replicaof", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"reset", AclCat.connection | AclCat.fast},
    {"restore", AclCat.dangerous | AclCat.generic | AclCat.keyspace | AclCat.slow | AclCat.write},
    {"restore-asking", AclCat.dangerous | AclCat.keyspace | AclCat.server | AclCat.slow | AclCat.write},
    {"role", AclCat.admin | AclCat.dangerous | AclCat.fast | AclCat.server},
    {"rpop", AclCat.fast | AclCat.list | AclCat.write},
    {"rpoplpush", AclCat.list | AclCat.slow | AclCat.write},
    {"rpush", AclCat.fast | AclCat.list | AclCat.write},
    {"rpushx", AclCat.fast | AclCat.list | AclCat.write},
    {"sadd", AclCat.fast | AclCat.set | AclCat.write},
    {"save", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"scan", AclCat.generic | AclCat.keyspace | AclCat.read | AclCat.slow},
    {"scard", AclCat.fast | AclCat.read | AclCat.set},
    {"script", AclCat.scripting | AclCat.slow},
    {"sdiff", AclCat.read | AclCat.set | AclCat.slow},
    {"sdiffcard", AclCat.read | AclCat.set | AclCat.slow},
    {"sdiffstore", AclCat.set | AclCat.slow | AclCat.write},
    {"select", AclCat.connection | AclCat.fast},
    {"sentinel", AclCat.admin | AclCat.dangerous | AclCat.sentinel | AclCat.slow},
    {"set", AclCat.slow | AclCat.string | AclCat.write},
    {"setbit", AclCat.bitmap | AclCat.slow | AclCat.write},
    {"setex", AclCat.slow | AclCat.string | AclCat.write},
    {"setnx", AclCat.fast | AclCat.string | AclCat.write},
    {"setrange", AclCat.slow | AclCat.string | AclCat.write},
    {"shutdown", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"sinter", AclCat.read | AclCat.set | AclCat.slow},
    {"sintercard", AclCat.read | AclCat.set | AclCat.slow},
    {"sinterstore", AclCat.set | AclCat.slow | AclCat.write},
    {"sismember", AclCat.fast | AclCat.read | AclCat.set},
    {"slaveof", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"slowlog", AclCat.server | AclCat.slow},
    {"smembers", AclCat.read | AclCat.set | AclCat.slow},
    {"smismember", AclCat.fast | AclCat.read | AclCat.set},
    {"smove", AclCat.fast | AclCat.set | AclCat.write},
    {"sort", AclCat.dangerous | AclCat.generic | AclCat.list | AclCat.set | AclCat.slow | AclCat.sortedset | AclCat.write},
    {"sort_ro", AclCat.dangerous | AclCat.generic | AclCat.list | AclCat.read | AclCat.set | AclCat.slow | AclCat.sortedset},
    {"spop", AclCat.fast | AclCat.set | AclCat.write},
    {"spublish", AclCat.fast | AclCat.pubsub},
    {"srandmember", AclCat.read | AclCat.set | AclCat.slow},
    {"srem", AclCat.fast | AclCat.set | AclCat.write},
    {"sscan", AclCat.read | AclCat.set | AclCat.slow},
    {"ssubscribe", AclCat.pubsub | AclCat.slow},
    {"strlen", AclCat.fast | AclCat.read | AclCat.string},
    {"subscribe", AclCat.pubsub | AclCat.slow},
    {"substr", AclCat.read | AclCat.slow | AclCat.string},
    {"sunion", AclCat.read | AclCat.set | AclCat.slow},
    {"sunioncard", AclCat.read | AclCat.set | AclCat.slow},
    {"sunionstore", AclCat.set | AclCat.slow | AclCat.write},
    {"sunsubscribe", AclCat.pubsub | AclCat.slow},
    {"swapdb", AclCat.dangerous | AclCat.fast | AclCat.keyspace | AclCat.server | AclCat.write},
    {"sync", AclCat.admin | AclCat.dangerous | AclCat.server | AclCat.slow},
    {"time", AclCat.fast | AclCat.server},
    {"touch", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.read},
    {"ttl", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.read},
    {"type", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.read},
    {"unlink", AclCat.fast | AclCat.generic | AclCat.keyspace | AclCat.write},
    {"unsubscribe", AclCat.pubsub | AclCat.slow},
    {"unwatch", AclCat.fast | AclCat.transaction},
    {"wait", AclCat.blocking | AclCat.connection | AclCat.generic | AclCat.slow},
    {"waitaof", AclCat.blocking | AclCat.connection | AclCat.generic | AclCat.slow},
    {"watch", AclCat.fast | AclCat.transaction},
    {"xack", AclCat.fast | AclCat.stream | AclCat.write},
    {"xackdel", AclCat.fast | AclCat.stream | AclCat.write},
    {"xcfgset", AclCat.fast | AclCat.stream | AclCat.write},
    {"xidmprecord", AclCat.fast | AclCat.stream | AclCat.write},
    {"dreads.xidmp", AclCat.admin | AclCat.dangerous | AclCat.slow | AclCat.write}, // of the log and of dumps
    {"xadd", AclCat.fast | AclCat.stream | AclCat.write},
    {"xautoclaim", AclCat.fast | AclCat.stream | AclCat.write},
    {"xclaim", AclCat.fast | AclCat.stream | AclCat.write},
    {"xdel", AclCat.fast | AclCat.stream | AclCat.write},
    {"xdelex", AclCat.fast | AclCat.stream | AclCat.write},
    {"xgroup", AclCat.slow | AclCat.stream},
    {"xinfo", AclCat.slow | AclCat.stream},
    {"xlen", AclCat.fast | AclCat.read | AclCat.stream},
    {"xnack", AclCat.fast | AclCat.stream | AclCat.write},
    {"xpending", AclCat.read | AclCat.slow | AclCat.stream},
    {"xrange", AclCat.read | AclCat.slow | AclCat.stream},
    {"xread", AclCat.blocking | AclCat.read | AclCat.slow | AclCat.stream},
    {"xreadgroup", AclCat.blocking | AclCat.slow | AclCat.stream | AclCat.write},
    {"xrevrange", AclCat.read | AclCat.slow | AclCat.stream},
    {"xsetid", AclCat.fast | AclCat.stream | AclCat.write},
    {"xtrim", AclCat.slow | AclCat.stream | AclCat.write},
    {"zadd", AclCat.fast | AclCat.sortedset | AclCat.write},
    {"zcard", AclCat.fast | AclCat.read | AclCat.sortedset},
    {"zcount", AclCat.fast | AclCat.read | AclCat.sortedset},
    {"zdiff", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zdiffstore", AclCat.slow | AclCat.sortedset | AclCat.write},
    {"zincrby", AclCat.fast | AclCat.sortedset | AclCat.write},
    {"zinter", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zintercard", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zinterstore", AclCat.slow | AclCat.sortedset | AclCat.write},
    {"zlexcount", AclCat.fast | AclCat.read | AclCat.sortedset},
    {"zmpop", AclCat.slow | AclCat.sortedset | AclCat.write},
    {"zmscore", AclCat.fast | AclCat.read | AclCat.sortedset},
    {"zpopmax", AclCat.fast | AclCat.sortedset | AclCat.write},
    {"zpopmin", AclCat.fast | AclCat.sortedset | AclCat.write},
    {"zrandmember", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zrange", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zrangebylex", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zrangebyscore", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zrangestore", AclCat.slow | AclCat.sortedset | AclCat.write},
    {"zrank", AclCat.fast | AclCat.read | AclCat.sortedset},
    {"zrem", AclCat.fast | AclCat.sortedset | AclCat.write},
    {"zremrangebylex", AclCat.slow | AclCat.sortedset | AclCat.write},
    {"zremrangebyrank", AclCat.slow | AclCat.sortedset | AclCat.write},
    {"zremrangebyscore", AclCat.slow | AclCat.sortedset | AclCat.write},
    {"zrevrange", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zrevrangebylex", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zrevrangebyscore", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zrevrank", AclCat.fast | AclCat.read | AclCat.sortedset},
    {"zscan", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zscore", AclCat.fast | AclCat.read | AclCat.sortedset},
    {"zunion", AclCat.read | AclCat.slow | AclCat.sortedset},
    {"zunionstore", AclCat.slow | AclCat.sortedset | AclCat.write},
    {"qstats", AclCat.fast | AclCat.server}, // dreads-internal (appended: indices above must not move)
    {"qbytes", AclCat.fast | AclCat.server}, // dreads-internal (appended)
    // Vector sets (Redis 8 wire; appended). Redis lists no ACL categories for them
    // (module commands) — these follow its COMMAND INFO flags: write/readonly,
    // fast, else slow.
    {"vadd", AclCat.slow | AclCat.write},
    {"vsim", AclCat.read | AclCat.slow},
    {"vrem", AclCat.slow | AclCat.write},
    {"vcard", AclCat.fast | AclCat.read},
    {"vdim", AclCat.fast | AclCat.read},
    {"vemb", AclCat.fast | AclCat.read},
    {"vinfo", AclCat.fast | AclCat.read},
    {"vlinks", AclCat.fast | AclCat.read},
    {"vrandmember", AclCat.read | AclCat.slow},
    {"vrange", AclCat.read | AclCat.slow},
    {"vismember", AclCat.read | AclCat.slow},
    {"vsetattr", AclCat.fast | AclCat.write},
    {"vgetattr", AclCat.fast | AclCat.read},
    {"dreads.vinit", AclCat.admin | AclCat.dangerous | AclCat.slow | AclCat.write}, // dreads-internal exact restore (aof dumpKey)
    {"dreads.vaddraw", AclCat.admin | AclCat.dangerous | AclCat.slow | AclCat.write}, // dreads-internal exact restore (aof dumpKey)
    {"dreads.amqptake", AclCat.admin | AclCat.dangerous | AclCat.slow | AclCat.write}, // amqpkept.d
    {"dreads.amqpdone", AclCat.admin | AclCat.dangerous | AclCat.slow | AclCat.write},
    {"dreads.amqpback", AclCat.admin | AclCat.dangerous | AclCat.slow | AclCat.write},
    {"dreads.vinit2", AclCat.admin | AclCat.dangerous | AclCat.slow | AclCat.write}, // native graph restore (D3)
    {"dreads.vnode", AclCat.admin | AclCat.dangerous | AclCat.slow | AclCat.write},
    {"dreads.vgraph", AclCat.admin | AclCat.dangerous | AclCat.slow | AclCat.write},
    // Query Engine (FT.*; appended). Categories and write/readonly as redis:8's
    // COMMAND INFO lists them.
    {"ft.create", AclCat.search | AclCat.write},
    {"ft.search", AclCat.read | AclCat.search},
    {"ft.dropindex", AclCat.write | AclCat.slow | AclCat.dangerous | AclCat.search},
    {"ft._list", AclCat.admin | AclCat.slow | AclCat.search},
    {"ft.info", AclCat.search},
    // the internal partial forms a scattered FT.SEARCH / FT.INFO hops as
    {"dreads.ftsearchpart", AclCat.admin | AclCat.dangerous | AclCat.read | AclCat.search},
    {"dreads.ftinfopart", AclCat.admin | AclCat.dangerous | AclCat.search},
    {"ft.explain", AclCat.read | AclCat.search},
    {"ft.explaincli", AclCat.read | AclCat.search},
    // phase 1 of a scattered text FT.SEARCH: each shard's corpus statistics
    {"dreads.ftstatspart", AclCat.admin | AclCat.dangerous | AclCat.read | AclCat.search},
    // F4: aggregations and their cursors; a scattered FT.AGGREGATE's part
    {"ft.aggregate", AclCat.read | AclCat.search},
    {"ft.hybrid", AclCat.read | AclCat.search},
    {"ft.alter", AclCat.write | AclCat.search},
    {"ft.aliasadd", AclCat.write | AclCat.search},
    {"ft.aliasupdate", AclCat.write | AclCat.search},
    {"ft.aliasdel", AclCat.write | AclCat.search},
    {"ft.aliaslist", AclCat.read | AclCat.search},
    {"ft.tagvals", AclCat.read | AclCat.search},
    {"ft.dictadd", AclCat.write | AclCat.search},
    {"ft.dictdel", AclCat.write | AclCat.search},
    {"ft.dictdump", AclCat.read | AclCat.search},
    {"ft.synupdate", AclCat.write | AclCat.search},
    {"ft.syndump", AclCat.read | AclCat.search},
    {"ft.synadd", AclCat.write | AclCat.search},
    {"ft.spellcheck", AclCat.read | AclCat.search},
    {"ft.sugadd", AclCat.write | AclCat.search},
    {"ft.sugget", AclCat.read | AclCat.search},
    {"ft.sugdel", AclCat.write | AclCat.search},
    {"ft.suglen", AclCat.read | AclCat.search},
    {"ft.add", AclCat.write | AclCat.search},
    {"ft.safeadd", AclCat.write | AclCat.search},
    {"ft.get", AclCat.read | AclCat.search},
    {"ft.mget", AclCat.read | AclCat.search},
    {"ft.del", AclCat.write | AclCat.search},
    {"ft.drop", AclCat.write | AclCat.search},
    {"ft.config", AclCat.admin | AclCat.dangerous | AclCat.search},
    {"ft.profile", AclCat.read | AclCat.search},
    {"dreads.ftspellpart", AclCat.admin | AclCat.dangerous | AclCat.read | AclCat.search},
    {"dreads.fthybpart", AclCat.admin | AclCat.dangerous | AclCat.read | AclCat.search},
    {"ft.cursor", AclCat.read | AclCat.search},
    {"dreads.ftaggpart", AclCat.admin | AclCat.dangerous | AclCat.read | AclCat.search},

    // F6: RedisJSON (@json)
    {"json.arrappend", AclCat.write | AclCat.json},
    {"json.arrindex", AclCat.read | AclCat.json},
    {"json.arrinsert", AclCat.write | AclCat.json},
    {"json.arrlen", AclCat.read | AclCat.json},
    {"json.arrpop", AclCat.write | AclCat.json},
    {"json.arrtrim", AclCat.write | AclCat.json},
    {"json.clear", AclCat.write | AclCat.json},
    {"json.debug", AclCat.read | AclCat.json},
    {"json.del", AclCat.write | AclCat.json},
    {"json.forget", AclCat.write | AclCat.json},
    {"json.get", AclCat.read | AclCat.json},
    {"json.merge", AclCat.write | AclCat.json},
    {"json.mget", AclCat.read | AclCat.json},
    {"json.mset", AclCat.write | AclCat.json},
    {"json.numincrby", AclCat.write | AclCat.json},
    {"json.nummultby", AclCat.write | AclCat.json},
    {"json.numpowby", AclCat.write | AclCat.json},
    {"json.objkeys", AclCat.read | AclCat.json},
    {"json.objlen", AclCat.read | AclCat.json},
    {"json.resp", AclCat.read | AclCat.json},
    {"json.set", AclCat.write | AclCat.json},
    {"json.strappend", AclCat.write | AclCat.json},
    {"json.strlen", AclCat.read | AclCat.json},
    {"json.toggle", AclCat.write | AclCat.json},
    {"json.type", AclCat.read | AclCat.json},

];

/// Category name (without '@') -> its AclCat bit, or 0 if unknown.
uint aclCatBit(scope const(char)[] name) @safe nothrow @nogc
{
    switch (name)
    {
    case "admin": return AclCat.admin;
    case "bitmap": return AclCat.bitmap;
    case "blocking": return AclCat.blocking;
    case "cluster": return AclCat.cluster;
    case "connection": return AclCat.connection;
    case "dangerous": return AclCat.dangerous;
    case "fast": return AclCat.fast;
    case "generic": return AclCat.generic;
    case "geo": return AclCat.geo;
    case "hash": return AclCat.hash;
    case "hyperloglog": return AclCat.hyperloglog;
    case "keyspace": return AclCat.keyspace;
    case "list": return AclCat.list;
    case "pubsub": return AclCat.pubsub;
    case "read": return AclCat.read;
    case "scripting": return AclCat.scripting;
    case "sentinel": return AclCat.sentinel;
    case "server": return AclCat.server;
    case "set": return AclCat.set;
    case "slow": return AclCat.slow;
    case "sortedset": return AclCat.sortedset;
    case "stream": return AclCat.stream;
    case "string": return AclCat.string;
    case "transaction": return AclCat.transaction;
    case "write": return AclCat.write;
    case "search": return AclCat.search;
    case "json": return AclCat.json;
    default: return 0;
    }
}

static assert(() {
    foreach (ref c; gCmdCats)
        if (c.name.length > CMD_NAME_MAX)
            return false;
    return true;
}());
