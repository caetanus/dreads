package redis

import "strings"

// Those of one key, the first argument, wherever it is in the server.
var oneKey = func() map[string]bool {
	m := map[string]bool{}
	for _, n := range strings.Fields(`
from . import _topology # those of one key, the first argument, wherever it is in the server (what
command says of dreads). # all others go where redis-py sends them: any connection is right, the server
finds the owner. one_key = frozenset( """ append bitcount bitfield bitfield_ro bitpos decr decrby delifeq
dump expire expireat expiretime geoadd geodist geohash geopos georadius_ro georadiusbymember_ro geosearch
get getbit getdel getex getrange getset hdel hexists hexpire hexpireat hexpiretime hget hgetall hgetdel
hgetex hincrby hincrbyfloat hkeys hlen hmget hmset hpersist hpexpire hpexpireat hpexpiretime hpttl
hrandfield hscan hset hsetex hsetnx hstrlen httl hvals incr incrby incrbyfloat json.arrappend
json.arrindex json.arrinsert json.arrlen json.arrpop json.arrtrim json.clear json.del json.forget
json.get json.merge json.numincrby json.nummultby json.objkeys json.objlen json.resp json.set
json.strappend json.strlen json.toggle json.type lindex linsert llen lpop lpos lpush lpushx lrange lrem
lset ltrim persist pexpire pexpireat pexpiretime pfadd psetex pttl restore rpop rpush rpushx sadd scard
set setbit setex setnx setrange sismember smembers smismember spop srandmember srem sscan strlen substr
ttl type vadd vcard vdim vemb vgetattr vinfo vismember vlinks vrandmember vrem vsetattr vsim xack xadd
xautoclaim xclaim xdel xlen xpending xrange xrevrange xsetid xtrim zadd zcard zcount zincrby zlexcount
zmscore zpopmax zpopmin zrandmember zrange zrangebylex zrangebyscore zrank zrem zremrangebylex
zremrangebyrank zremrangebyscore zrevrange zrevrangebylex zrevrangebyscore zrevrank zscan zscore
`) {
		m[n] = true
	}
	return m
}()
