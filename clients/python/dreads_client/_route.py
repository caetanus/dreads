"""Which commands go straight to a shard. Shared by the clients of `redis` and `redis.asyncio`."""

from . import _topology

# Those of one key, the first argument, wherever it is in the server (what COMMAND says of dreads).
# All others go where redis-py sends them: any connection is right, the server finds the owner.
ONE_KEY = frozenset(
    """
APPEND BITCOUNT BITFIELD BITFIELD_RO BITPOS DECR DECRBY DELEX DELIFEQ DIGEST DUMP EXPIRE EXPIREAT EXPIRETIME
GEOADD GEODIST GEOHASH GEOPOS GEORADIUS_RO GEORADIUSBYMEMBER_RO GEOSEARCH GET GETBIT GETDEL GETEX
GETRANGE GETSET HDEL HEXISTS HEXPIRE HEXPIREAT HEXPIRETIME HGET HGETALL HGETDEL HGETEX HINCRBY
HINCRBYFLOAT HKEYS HLEN HMGET HMSET HPERSIST HPEXPIRE HPEXPIREAT HPEXPIRETIME HPTTL HRANDFIELD HSCAN
HSET HSETEX HSETNX HSTRLEN HTTL HVALS INCR INCRBY INCRBYFLOAT INCREX JSON.ARRAPPEND JSON.ARRINDEX
JSON.ARRINSERT JSON.ARRLEN JSON.ARRPOP JSON.ARRTRIM JSON.CLEAR JSON.DEL JSON.FORGET JSON.GET JSON.MERGE
JSON.NUMINCRBY JSON.NUMMULTBY JSON.OBJKEYS JSON.OBJLEN JSON.RESP JSON.SET JSON.STRAPPEND JSON.STRLEN
JSON.TOGGLE JSON.TYPE LINDEX LINSERT LLEN LPOP LPOS LPUSH LPUSHX LRANGE LREM LSET LTRIM PERSIST PEXPIRE
PEXPIREAT PEXPIRETIME PFADD PSETEX PTTL RESTORE RPOP RPUSH RPUSHX SADD SCARD SET SETBIT SETEX SETNX
SETRANGE SISMEMBER SMEMBERS SMISMEMBER SPOP SRANDMEMBER SREM SSCAN STRLEN SUBSTR TTL TYPE VADD VCARD
VDIM VEMB VGETATTR VINFO VISMEMBER VLINKS VRANDMEMBER VREM VSETATTR VSIM XACK XNACK XADD XAUTOCLAIM XCFGSET XIDMPRECORD XCLAIM
XDEL XLEN XPENDING XRANGE XREVRANGE XSETID XTRIM ZADD ZCARD ZCOUNT ZINCRBY ZLEXCOUNT ZMSCORE ZPOPMAX
ZPOPMIN ZRANDMEMBER ZRANGE ZRANGEBYLEX ZRANGEBYSCORE ZRANK ZREM ZREMRANGEBYLEX ZREMRANGEBYRANK
ZREMRANGEBYSCORE ZREVRANGE ZREVRANGEBYLEX ZREVRANGEBYSCORE ZREVRANK ZSCAN ZSCORE
""".split()
)


class Router:
    """The shards as one client sees them: a client of the same kind for each, made when first needed."""

    def __init__(self, owner, plain):
        self._plain = plain  # the class of redis-py for them
        pool = owner.connection_pool
        self.topology = None
        if owner.connection is None and type(pool).__name__ == "ConnectionPool":
            self.topology = _topology.of(pool.connection_kwargs)
        self._version = -1
        self.clients = ()

    def of(self, owner, args):
        """The client for this command; None: as without shards."""
        t = self.topology
        if t is None or len(args) < 2:
            return None
        if not t.shards:
            t.check()
            return None
        if args[0] not in ONE_KEY and str(args[0]).upper() not in ONE_KEY:
            return None
        key = args[1]
        if type(key) is str:
            e = owner.connection_pool.connection_kwargs
            key = key.encode(e.get("encoding", "utf-8"), e.get("encoding_errors", "strict"))
        elif type(key) is not bytes:
            return None
        clients = self.clients
        if self._version != t.version or not clients:
            clients = self._make(owner, t)
            if not clients:
                return None
        n = len(clients)
        return clients[min(_topology.slot(key) // (_topology.SLOTS // n), n - 1)]

    def _make(self, owner, t):
        pool = owner.connection_pool
        version, made = t.version, []
        # (what redis-py itself puts there is about that one pool)
        kwargs = {k: v for k, v in pool.connection_kwargs.items() if not k.startswith(("orig_", "maint_notifications"))}
        for host, port in t.shards:
            p = type(pool)(
                connection_class=pool.connection_class,
                max_connections=pool.max_connections,
                **{**kwargs, "host": host, "port": port},
            )
            c = self._plain(connection_pool=p)
            c.response_callbacks = owner.response_callbacks
            made.append(c)
        old, self.clients, self._version = self.clients, tuple(made), version
        self.retired = old  # (another thread may be using one; its connections close when it is let go)
        return self.clients
