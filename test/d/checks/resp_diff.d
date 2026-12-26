/// Every reply of the everyday commands is that of the reference Redis 8, byte for byte: strings, bits, hashes,
/// lists, sets, sorted sets, keys, wrong types, and transactions that failed while being queued. [SHARDS,...]
///
/// Each group runs in order on an empty database.
module checks.resp_diff;

import refdiff;

private enum LONG = 'x'.repeat(100).array.idup;

private enum GROUPS = [
    // strings
    ["SET k v", "GET k", "APPEND k xyz", "STRLEN k", "GETRANGE k 0 2", "SETRANGE k 1 ZZ", "GET k", "GETDEL k", "EXISTS k"],
    ["SET n 10", "INCR n", "INCRBY n 5", "DECR n", "DECRBY n 3", "INCRBYFLOAT n 1.5"],
    ["SET k v EX 100", "TTL k", "PERSIST k", "TTL k", "EXPIRE k 50", "TTL k", "TYPE k"],
    ["MSET a 1 b 2 c 3", "MGET a b c nope", "DEL a b", "EXISTS a b c"],
    ["SET k 5", "SETNX k 9", "GET k", "SETNX k2 9", "GET k2", "SETEX k3 100 hi", "GET k3"],
    ["SET k hello", "SET k world GET", "GET k", "SET k x KEEPTTL"],
    // bits
    ["SETBIT b 7 1", "GET b", "GETBIT b 7", "BITCOUNT b", "BITPOS b 1"],
    // hashes
    ["HSET h f1 v1 f2 v2", "HGET h f1", "HMGET h f1 f2 f3", "HGETALL h", "HLEN h", "HDEL h f1", "HEXISTS h f1",
        "HEXISTS h f2", "HKEYS h", "HVALS h", "HSTRLEN h f2"],
    ["HSET h n 5", "HINCRBY h n 3", "HINCRBYFLOAT h n 1.5", "HSETNX h n 9", "HGET h n"],
    // lists
    ["RPUSH l a b c", "LPUSH l z", "LRANGE l 0 -1", "LLEN l", "LINDEX l 0", "LPOP l", "RPOP l", "LRANGE l 0 -1",
        "LSET l 0 Q", "LRANGE l 0 -1"],
    ["RPUSH l a b c a b", "LREM l 1 a", "LRANGE l 0 -1", "LINSERT l BEFORE b X", "LRANGE l 0 -1"],
    ["RPUSH l 1 2 3 4 5", "LTRIM l 1 3", "LRANGE l 0 -1", "LPOS l 3"],
    // sets
    ["SADD s a b c", "SCARD s", "SISMEMBER s a", "SISMEMBER s z", "SMEMBERS s", "SREM s a", "SCARD s", "SMISMEMBER s b z"],
    ["SADD s1 a b c d", "SADD s2 c d e", "SINTER s1 s2", "SUNION s1 s2", "SDIFF s1 s2", "SINTERCARD 2 s1 s2"],
    // sorted sets
    ["ZADD z 1 a 2 b 3 c", "ZCARD z", "ZSCORE z b", "ZRANK z c", "ZREVRANK z c", "ZRANGE z 0 -1", "ZRANGE z 0 -1 WITHSCORES",
        "ZRANGEBYSCORE z 1 2", "ZINCRBY z 5 a", "ZSCORE z a", "ZCOUNT z 1 3", "ZREM z b", "ZCARD z"],
    ["ZADD z 1 a 2 b 3 c", "ZPOPMIN z", "ZPOPMAX z", "ZRANGEBYLEX z - +", "ZMSCORE z c a"],
    // keys
    ["SET a 1", "SET b 2", "RENAME a c", "GET c", "EXISTS a", "COPY c d", "GET d", "TYPE c", "OBJECT ENCODING c"],
    ["SET a 1", "EXPIRE a 100", "PERSIST a", "TTL a", "PTTL a", "EXPIRETIME a"],
    // wrong types, missing keys
    ["SET k v", "LPUSH k x", "INCR k", "GET k"],
    ["INCR nope", "GET nope", "STRLEN nope", "TYPE nope", "TTL nope", "LLEN nope"],
    ["HSET h f v", "GET h", "SADD h x"],
    // refused while being queued (arity, no such command): EXEC runs nothing
    ["MULTI", "GET", "SET x 1", "EXEC", "GET x"],
    ["MULTI", "NOSUCHCMD a", "SET x 1", "EXEC", "GET x"],
    ["NOSUCHCMD", "NOSUCHCMD a bc", "NOSUCHCMD " ~ LONG ~ " " ~ LONG ~ " z", "NOSUCHCMD " ~ LONG ~ LONG ~ " y", LONG ~ LONG ~ " a"],
    ["MSET x1 1 x2 2 x3 3", "DBSIZE", "KEYS *"],
];

/// What answers a set: its order is not promised.
private enum UNORDERED = ["SMEMBERS", "SINTER", "SUNION", "SDIFF", "KEYS"];

int run(Env e)
{
    return compared(e, "resp_diff", [1], (rep, redis, dreads, shards, seed) {
        auto p = new Pair(rep, redis.port, dreads.port);
        foreach (g; GROUPS)
        {
            p.setup(q("FLUSHDB"));
            // (one by one, as a client that waits does)
            foreach (c; g)
            {
                auto r = p(c.split(' '));
                if (UNORDERED.canFind(c.findSplit(" ")[0]))
                    foreach (ref x; r)
                        x.a.sort!((m, n) => m.s < n.s);
                p.same(format("%s (after %s)", c, g[0]), r);
            }
        }
        note(format("%d replies", p.total));
    });
}
