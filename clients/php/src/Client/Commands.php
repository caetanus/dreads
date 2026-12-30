<?php

declare(strict_types=1);

namespace Dreads\Client;

/** Which commands go straight to a shard. */
final class Commands
{
    /** Those of one key, the first argument, wherever it is in the server. */
    public const ONE_KEY = [
        'APPEND' => 1, 'BITCOUNT' => 1, 'BITFIELD' => 1, 'BITFIELD_RO' => 1, 'BITPOS' => 1, 'DECR' => 1, 'DECRBY'
        => 1, 'DELEX' => 1, 'DELIFEQ' => 1, 'DIGEST' => 1, 'DUMP' => 1, 'EXPIRE' => 1, 'EXPIREAT' => 1, 'EXPIRETIME' => 1, 'GEOADD' => 1,
        'GEODIST' => 1, 'GEOHASH' => 1, 'GEOPOS' => 1, 'GEORADIUSBYMEMBER_RO' => 1, 'GEORADIUS_RO' => 1,
        'GEOSEARCH' => 1, 'GET' => 1, 'GETBIT' => 1, 'GETDEL' => 1, 'GETEX' => 1, 'GETRANGE' => 1, 'GETSET' => 1,
        'HDEL' => 1, 'HEXISTS' => 1, 'HEXPIRE' => 1, 'HEXPIREAT' => 1, 'HEXPIRETIME' => 1, 'HGET' => 1, 'HGETALL'
        => 1, 'HGETDEL' => 1, 'HGETEX' => 1, 'HINCRBY' => 1, 'HINCRBYFLOAT' => 1, 'HKEYS' => 1, 'HLEN' => 1,
        'HMGET' => 1, 'HMSET' => 1, 'HPERSIST' => 1, 'HPEXPIRE' => 1, 'HPEXPIREAT' => 1, 'HPEXPIRETIME' => 1,
        'HPTTL' => 1, 'HRANDFIELD' => 1, 'HSCAN' => 1, 'HSET' => 1, 'HSETEX' => 1, 'HSETNX' => 1, 'HSTRLEN' => 1,
        'HTTL' => 1, 'HVALS' => 1, 'INCR' => 1, 'INCRBY' => 1, 'INCRBYFLOAT' => 1, 'INCREX' => 1, 'JSON.ARRAPPEND' => 1,
        'JSON.ARRINDEX' => 1, 'JSON.ARRINSERT' => 1, 'JSON.ARRLEN' => 1, 'JSON.ARRPOP' => 1, 'JSON.ARRTRIM' => 1,
        'JSON.CLEAR' => 1, 'JSON.DEL' => 1, 'JSON.FORGET' => 1, 'JSON.GET' => 1, 'JSON.MERGE' => 1,
        'JSON.NUMINCRBY' => 1, 'JSON.NUMMULTBY' => 1, 'JSON.OBJKEYS' => 1, 'JSON.OBJLEN' => 1, 'JSON.RESP' => 1,
        'JSON.SET' => 1, 'JSON.STRAPPEND' => 1, 'JSON.STRLEN' => 1, 'JSON.TOGGLE' => 1, 'JSON.TYPE' => 1,
        'LINDEX' => 1, 'LINSERT' => 1, 'LLEN' => 1, 'LPOP' => 1, 'LPOS' => 1, 'LPUSH' => 1, 'LPUSHX' => 1,
        'LRANGE' => 1, 'LREM' => 1, 'LSET' => 1, 'LTRIM' => 1, 'PERSIST' => 1, 'PEXPIRE' => 1, 'PEXPIREAT' => 1,
        'PEXPIRETIME' => 1, 'PFADD' => 1, 'PSETEX' => 1, 'PTTL' => 1, 'RESTORE' => 1, 'RPOP' => 1, 'RPUSH' => 1,
        'RPUSHX' => 1, 'SADD' => 1, 'SCARD' => 1, 'SET' => 1, 'SETBIT' => 1, 'SETEX' => 1, 'SETNX' => 1,
        'SETRANGE' => 1, 'SISMEMBER' => 1, 'SMEMBERS' => 1, 'SMISMEMBER' => 1, 'SPOP' => 1, 'SRANDMEMBER' => 1,
        'SREM' => 1, 'SSCAN' => 1, 'STRLEN' => 1, 'SUBSTR' => 1, 'TTL' => 1, 'TYPE' => 1, 'VADD' => 1, 'VCARD' =>
        1, 'VDIM' => 1, 'VEMB' => 1, 'VGETATTR' => 1, 'VINFO' => 1, 'VISMEMBER' => 1, 'VLINKS' => 1,
        'VRANDMEMBER' => 1, 'VREM' => 1, 'VSETATTR' => 1, 'VSIM' => 1, 'XACK' => 1, 'XNACK' => 1, 'XADD' => 1, 'XCFGSET' => 1, 'XIDMPRECORD' => 1, 'XAUTOCLAIM' =>
        1, 'XCLAIM' => 1, 'XDEL' => 1, 'XLEN' => 1, 'XPENDING' => 1, 'XRANGE' => 1, 'XREVRANGE' => 1, 'XSETID' =>
        1, 'XTRIM' => 1, 'ZADD' => 1, 'ZCARD' => 1, 'ZCOUNT' => 1, 'ZINCRBY' => 1, 'ZLEXCOUNT' => 1, 'ZMSCORE' =>
        1, 'ZPOPMAX' => 1, 'ZPOPMIN' => 1, 'ZRANDMEMBER' => 1, 'ZRANGE' => 1, 'ZRANGEBYLEX' => 1, 'ZRANGEBYSCORE'
        => 1, 'ZRANK' => 1, 'ZREM' => 1, 'ZREMRANGEBYLEX' => 1, 'ZREMRANGEBYRANK' => 1, 'ZREMRANGEBYSCORE' => 1,
        'ZREVRANGE' => 1, 'ZREVRANGEBYLEX' => 1, 'ZREVRANGEBYSCORE' => 1, 'ZREVRANK' => 1, 'ZSCAN' => 1, 'ZSCORE'
        => 1,
    ];

    /** Whether it changes what the connection is: all that comes after it belongs there. */
    public static function state(string $name, mixed $first): bool
    {
        return match (strtoupper($name)) {
            'SELECT', 'MULTI', 'AUTH', 'HELLO', 'RESET' => true,
            'CLIENT' => in_array(strtoupper((string) $first), ['REPLY', 'TRACKING', 'CACHING', 'NO-TOUCH', 'NO-EVICT'], true),
            default => false,
        };
    }
}
