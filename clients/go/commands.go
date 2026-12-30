package redis

import "strings"

// Those of one key, the first argument, wherever it is in the server.
var oneKey = func() map[string]bool {
	m := map[string]bool{}
	for _, n := range strings.Fields(`
append bitcount bitfield bitfield_ro bitpos decr decrby delex delifeq digest dump expire expireat expiretime geoadd
geodist geohash geopos georadiusbymember_ro georadius_ro geosearch get getbit getdel getex getrange
getset hdel hexists hexpire hexpireat hexpiretime hget hgetall hgetdel hgetex hincrby hincrbyfloat hkeys
hlen hmget hmset hpersist hpexpire hpexpireat hpexpiretime hpttl hrandfield hscan hset hsetex hsetnx
hstrlen httl hvals incr incrby incrbyfloat increx json.arrappend json.arrindex json.arrinsert json.arrlen
json.arrpop json.arrtrim json.clear json.del json.forget json.get json.merge json.numincrby
json.nummultby json.objkeys json.objlen json.resp json.set json.strappend json.strlen json.toggle
json.type lindex linsert llen lpop lpos lpush lpushx lrange lrem lset ltrim persist pexpire pexpireat
pexpiretime pfadd psetex pttl restore rpop rpush rpushx sadd scard set setbit setex setnx setrange
sismember smembers smismember spop srandmember srem sscan strlen substr ttl type vadd vcard vdim vemb
vgetattr vinfo vismember vlinks vrandmember vrem vsetattr vsim xack xadd xautoclaim xcfgset xclaim xidmprecord xdel xlen xnack
xpending xrange xrevrange xsetid xtrim zadd zcard zcount zincrby zlexcount zmscore zpopmax zpopmin
zrandmember zrange zrangebylex zrangebyscore zrank zrem zremrangebylex zremrangebyrank zremrangebyscore
zrevrange zrevrangebylex zrevrangebyscore zrevrank zscan zscore
`) {
		m[n] = true
	}
	return m
}()
