module dreads.config;

// redis.conf-style configuration: one 'directive value...' per line, '#'
// comments. The format is trivial by design — hand parser per project rule
// (pegged only if the grammar ever outgrows lines).

import dreads.obj : AMQP_SLOT, dbNumber, KAFKA_SLOT, MQTT_SLOT, RESP_DBS, SQS_SLOT;
import std.string : strip;

/// dreads build version. The RESP INFO line, HELLO and MODULE LIST advertise
/// Redis compatibility (redisCompatVersion); dreadsVersion is dreads' own
/// version, printed by `--version`. 8.4 is the floor clients gate FT.HYBRID on.
public enum dreadsVersion = "0.13.18";
public enum redisCompatVersion = "8.4.0";
public enum redisCompatNumber = 0x080400; // (the same, as scripts compare it)
/// redisCompatVersion as the integer modules report (major*10000+minor*100+patch).
public enum redisCompatVersionNum = 80400;

public struct Config
{
    ushort port = 6379;
    bool appendonly = false;
    ushort mqttPort = 0; // MQTT skin listener (0 = disabled); e.g. 1883
    ushort mqttWsPort = 0; // MQTT-over-WebSocket listener (0 = disabled); e.g. 8083
    ushort mqttWssPort = 0; // MQTT-over-WebSocket-over-TLS (wss); e.g. 8084
    bool mqttSysBytes = false; // publish $SYS/broker/bytes/* (adds a hot-path atomic)
    ushort amqpPort = 0; // AMQP 0-9-1 skin listener (0 = disabled); e.g. 5672
    ushort kafkaPort = 0; // Kafka skin listener (0 = disabled); e.g. 9092
    ushort sqsPort = 0; // SQS (HTTP/REST) skin listener (0 = disabled); e.g. 9324
    string sqsBind = "127.0.0.1";
    // The database of each skin, as a place in the arrays (dreads.obj.dbNumber has the number it is known
    // by: AMQP 17, MQTT 18, SQS 19, Kafka 20). These are ABOVE the RESP-visible range (SELECT caps at 16),
    // and nothing puts them where RESP gets: no command of it may reach what a broker keeps.
    uint amqpDb = AMQP_SLOT;
    uint mqttDb = MQTT_SLOT;
    uint kafkaDb = KAFKA_SLOT;
    uint sqsDb = SQS_SLOT;
    byte[4] skinWas = -1; // the RESP database an option still names for it: its data are taken from there
    bool skinsInReach = false; // for our own tests, that look at them with RESP: the options do as they say
    string appendfilename = "dreads.aof";
    // TLS (production drop-in M1): a SEPARATE listener port — the plaintext
    // port keeps serving exactly as before (zero-cost rule). Redis' knob names.
    ushort tlsPort = 0;
    string tlsCertFile;
    string tlsKeyFile;
    string tlsCaCertFile;
    string tlsAuthClients = "no"; // no | optional | yes (mTLS)
    // per-skin TLS listeners (same cert set): 8883/5671/SSL:// equivalents
    ushort mqttTlsPort = 0;
    ushort amqpTlsPort = 0;
    /// What a consumer got and has not acknowledged is kept with the queue too, not only
    /// with the connection: it goes back to the queue after a kill -9, a power cut or, in
    /// raft, a change of leader. Off by default: each delivery and ack writes to the log.
    bool amqpDurableUnacked = false;
    /// What waits for a persistent MQTT session that is away, or was not acknowledged by it, is
    /// written with the session a few times a second, not only when the server stops.
    bool mqttDurableQueue = false;
    ushort kafkaTlsPort = 0;
    /// Advertise ONE KAFKA BROKER PER SHARD instead of one for the whole
    /// process. Shard i additionally listens on kafka-port + i, Metadata lists
    /// N brokers, and each partition names the shard that OWNS its log as its
    /// leader. A partition-aware client (the Java producer, librdkafka) then
    /// sends every partition straight to the thread that owns it and the
    /// cross-shard hop disappears — which is the whole reason Kafka clients
    /// route: the broker is not supposed to hide its topology.
    /// Off by default: it changes the topology existing clients see.
    bool kafkaShardPorts = false;
    /// How often what is older than a topic's retention.ms, or more than its retention.bytes, is looked for.
    uint kafkaRetentionCheckMs = 10_000;
    /// RESP: shard `s` also listens, alone, on `shardPortBase + s` (0 = off).
    /// The shared `port` keeps spreading connections over every shard for
    /// clients that cannot route; a slot-aware client dials the owner of its
    /// keys here and none of its commands ever hops. Same idea as
    /// kafkaShardPorts; an explicit base because port + 1 already has users.
    ushort shardPortBase = 0;
    /// The host in the addresses that DREADS SHARDS gives. Empty: the one by which the client came.
    string shardAnnounceIp;
    bool kafkaRequireSasl = false; // every data/admin API needs SASL first
    string kafkaSuperUsers; // "User:admin,User:kafka" — bypass ACL enforcement
    // scripts as durable state: SCRIPT LOAD/FLUSH enter the AOF (or the raft
    // log) and the rewrite/snapshot re-emit the cache — EVALSHA survives a
    // restart AND a master failover. `no` = Redis-faithful volatile cache.
    bool persistScripts = true;
    string dir; // working directory (chdir at boot)
    ulong maxmemory = 0; // bytes; 0 = unlimited
    uint maxmemorySamples = 5; // keys looked at to evict one
    uint lfuLogFactor = 10; // how rarely more uses count
    uint lfuDecayTime = 1; // minutes unused that take one from the count; 0: none
    string maxmemoryPolicy = "noeviction"; // noeviction | allkeys-lru | volatile-lru
    string rdbVersionCheck = "strict"; // strict | relaxed — RESTORE future-RDB-version policy
    long luaTimeLimitMs = 5000; // script execution budget; 0 = unlimited
    ulong luaMemoryLimit = 0; // bytes the Lua state may allocate; 0 = unlimited
    // SQLite-style durability of the Raft log: full = fsync per mutation (Raft-correct),
    // normal = flush per batch + periodic fsync, off = OS-buffered only
    string synchronous = "full";
    string appendfsync = "everysec"; // always | everysec | no: when the append only file is synced
    // Group-commit fsync backend for the Raft log: "threadpool" (a dedicated
    // OS thread running blocking fdatasync — the portable Posix default) or
    // "io_uring" (Linux: submit the fdatasync to a ring on that same thread).
    string fsyncBackend = "threadpool";
    // replication (Raft phase 1)
    uint raftNodeId = 0; // 0 = replication disabled
    string raftPeers; // "2@host:port,3@host:port"
    ushort raftPort = 0; // 0 = port + 10000
    bool raftJoin = false; // start as a passive learner (joining an existing cluster)
    // Raft election timeout in ticks (20ms each): a follower that hears no
    // heartbeat for electionTimeout..2*electionTimeout ticks starts an election.
    // Lower = faster failover. Safe to lower now that raft runs on its own
    // dedicated event-loop thread (no client-load-induced spurious elections).
    uint raftElectionTimeoutTicks = 50; // ~1000-2000ms randomized
    // Optional LZ4 compression of the Raft replication wire (AppendEntries log
    // batches + InstallSnapshot chunks). Off by default: on a loopback/LAN link
    // the bytes are cheap and the codec is pure overhead, but on a constrained
    // or cross-AZ link it cuts replication bandwidth substantially (RESP command
    // batches compress well). A node always DECODES compressed frames; this flag
    // only controls whether it COMPRESSES what it sends.
    bool raftCompress = false;
    // Optional shared secret authenticating the Raft replication wire. Empty =
    // off (default). When set, every raft frame carries a keyed MAC (BLAKE2b-128)
    // and unsigned/forged frames are dropped — this is what stops an
    // unauthenticated peer from disrupting the cluster (term-poisoning, forged
    // snapshots/configs). Must be the SAME on every node (not a rolling change).
    string raftSecret;
    // sharding (phase 2a): static slot-range topology. Each node owns a slot
    // range and MOVED-redirects the rest. cluster-nodes lists the whole map:
    // "lo-hi@host:port,lo-hi@host:port,..."; this node is the entry with its
    // port (of several, the one at an address of ours: see peers.whichIsUs).
    bool clusterEnabled = false;
    string clusterNodes;
    // cluster-proxy: forward a foreign key's command to its owner node and relay
    // the reply (transparent to any client, incl. the skins), instead of the
    // default -MOVED redirect (which needs a cluster-aware client).
    bool clusterProxy = false;
    // thread-per-shard: number of data shards. 1 (default) = the single-thread path,
    // with NO router/shard split and zero added cost. >1 spins N shard-worker threads
    // (each its own keyspace) behind a router; commands route by hash slot.
    uint shards = 1;
    /// The THREADS policy (T4, as opposed to S4): N threads, each with its own
    /// listener and event loop, all serving ONE keyspace split in partitions, each
    /// under its own lock. Any client reaches any key on the thread it came to.
    /// Not together with shards > 1.
    uint threads = 1;
    // pin shard i's thread to the i-th allowed core (respects taskset). On by default
    // when sharded: the SPSC hop is thread-pair traffic, and scheduler migration
    // (especially across L3/CCX domains) costs more than any balance it buys.
    bool shardPin = true;
    // keyspace notifications: flag string like "KEA" ("" = disabled). See notify.d.
    string notifyKeyspaceEvents;
    // active expiration: run the drop-soon timer that proactively reclaims keys
    // past their deadline. Off (default) = lazy-only expiry — a key is dropped
    // when next accessed (and KEYS/SCAN skip it), which keeps the SET-with-TTL
    // hot path free of index maintenance. On = bounded memory for TTL-heavy
    // workloads that never re-touch their keys, at a per-SET-EX cost.
    bool activeExpire = false;
    bool sweepExpired = false; // (yes: both)
    // opt-in background eviction cycle (default off): evict keys over maxmemory on
    // the timer, not only on writes. Off = write-triggered eviction only.
    bool activeEviction = false;
    // Data-structure encoding thresholds. dreads uses a single encoding per
    // type, so these are advisory: they are accepted, stored and echoed so the
    // Redis/Valkey test suite's CONFIG SET/GET round-trips (and encoding
    // fixtures) work. Defaults mirror Redis. `-ziplist-` names alias these.
    long hashMaxListpackEntries = 128;
    long hashMaxListpackValue = 64;
    long listMaxListpackSize = 128;
    long listCompressDepth = 0;
    long setMaxIntsetEntries = 512;
    long setMaxListpackEntries = 128;
    long setMaxListpackValue = 64;
    long zsetMaxListpackEntries = 128;
    long zsetMaxListpackValue = 64;
    long streamNodeMaxEntries = 100;
    long streamIdmpDuration = 100; // seconds XADD IDMP remembers, where XCFGSET says nothing else
    long streamIdmpMaxsize = 100; // and how many of each producer
    long trackingTableMaxKeys = 1_000_000; // CLIENT TRACKING: keys remembered (0: no limit)
    ulong streamNodeMaxBytes = 4096;
    ulong maxclients = 10_000;
    uint timeout = 0; // seconds without a command after which a client is let go (0: never)
    uint tcpKeepalive = 300; // see limits.keepAlive
    OutLimit[3] outLimits = [{}, {256UL << 20, 64UL << 20, 60}, {32UL << 20, 8UL << 20, 60}]; // see OUT_CLASSES
    long slowlogLogSlowerThan = 10_000; // microseconds; 0: every command, -1: none (see dreads.slowlog)
    long slowlogMaxLen = 128, slowlogEntryMaxArgc = 32, slowlogEntryMaxStringLen = 128;
    ulong autoAofRewritePercentage = 100; // the log is rewritten when it grew by this much (0: never)...
    ulong autoAofRewriteMinSize = 64UL * 1024 * 1024; // ...and has at least this
    ulong protoMaxBulkLen = 512UL * 1024 * 1024;
    ulong clientQueryBufferLimit = 1024UL * 1024 * 1024;
    bool lazyfreeLazyServerDel = false;
    // Built-in web dashboard (off by default). Runs on its OWN thread, serves an
    // embedded React UI + a live WebSocket metrics stream over a hand-rolled HTTP
    // layer (no vibe-d, so no GC that could stop-the-world the data plane).
    // Localhost-bound by default; optional password gate.
    bool dashboard = false;
    ushort dashboardPort = 0; // 0 = auto: the RESP port + 1
    string dashboardBind = "127.0.0.1";
    string dashboardPassword = null; // empty/null = no auth (localhost only)
    // The dashboard is read-only (metrics + inspect list/stream/keys) unless these
    // are opted in. Writes (LPUSH/LPOP, XADD/XDEL, PUBLISH, DEL, SPOP, …) need
    // `dashboard-write`; ACL user administration needs the higher-privilege
    // `dashboard-admin`. Both default OFF.
    bool dashboardWrite = false;
    bool dashboardAdmin = false;
    // RabbitMQ management HTTP API (drop-in M4). 0 = off; 15672 is RMQ's port.
    ushort mgmtPort = 0;
    string mgmtBind = "127.0.0.1";
    // Redis `unixsocket`: also accept RESP clients on this AF_UNIX path (no TCP
    // stack in the way for local clients). Empty = off. `unixsocketperm` is
    // the octal mode applied to the socket file (0 = leave the umask's).
    string unixSocket = null;
    /// Ends as on SIGTERM when its standard input does. For a server that belongs to one process, such
    /// as a test: what holds the other end of the pipe is gone however that process ended.
    bool exitWithStdin = false;
    /// The password of the user "default" from the start on; empty: none, or what ACL SETUSER said. What
    /// is here comes before what is in the log.
    string requirePass;
    /// The addresses to listen on, separated by blanks, for every port that has no such option of its own.
    /// Empty: all. One with "-" before it may be missing, "*" is all of IPv4 and "::*" of IPv6, as in Redis.
    string bind;
    uint unixSocketPerm = 0;
    // Live-metrics refresh cadence (ms): how often the main loop snapshots metrics
    // and pushes to connected dashboard clients. Lower = finer resolution while
    // debugging a running test; higher = lighter. Only runs while a client is
    // watching ("no client, no watch"), so a snappy default is cheap. Floored to
    // 50ms to prevent abuse.
    uint dashboardIntervalMs = 500;
}

/// The live configuration (CONFIG GET/SET read and mutate it).
public __gshared Config gConfig;

/// "100mb"-style sizes. Returns false on garbage.
/// `bytes` is `ref`, not `out`: an `out` parameter is zeroed on entry, so a
/// rejected value used to wipe the field it was parsing into — the operator
/// sees "ignoring invalid option" (app.d) while proto-max-bulk-len or
/// client-query-buffer-limit silently becomes 0 instead of keeping its default.
/// On failure the caller's value is left exactly as it was.
public bool parseMemory(string s, ref ulong bytes) nothrow
{
    import std.conv : to;

    if (s.length == 0)
        return false;
    ulong mult = 1;
    auto num = s;
    void suffix(size_t n, ulong m)
    {
        num = s[0 .. s.length - n];
        mult = m;
    }

    if (s.length > 2)
    {
        auto tail = s[$ - 2 .. $];
        if (tail == "kb" || tail == "KB" || tail == "Kb")
            suffix(2, 1024);
        else if (tail == "mb" || tail == "MB" || tail == "Mb")
            suffix(2, 1024UL * 1024);
        else if (tail == "gb" || tail == "GB" || tail == "Gb")
            suffix(2, 1024UL * 1024 * 1024);
    }
    if (mult == 1 && s.length > 1 && (s[$ - 1] == 'k' || s[$ - 1] == 'K'))
        suffix(1, 1000);
    else if (mult == 1 && s.length > 1 && (s[$ - 1] == 'm' || s[$ - 1] == 'M'))
        suffix(1, 1_000_000);
    else if (mult == 1 && s.length > 1 && (s[$ - 1] == 'g' || s[$ - 1] == 'G'))
        suffix(1, 1_000_000_000);
    try
    {
        immutable n = num.to!ulong;
        // `n * mult` wraps silently: "18014398509481984kb" would land as 0 while
        // the directive reports success, so maxmemory / proto-max-bulk-len /
        // client-query-buffer-limit would quietly take a value nobody asked for.
        // Refuse the value instead of storing the wrapped one.
        if (mult > 1 && n > ulong.max / mult)
            return false;
        bytes = n * mult;
    }
    catch (Exception)
        return false;
    return true;
}

private string unquote(string s) nothrow
{
    if (s.length >= 2 && ((s[0] == '"' && s[$ - 1] == '"') || (s[0] == '\'' && s[$ - 1] == '\'')))
        return s[1 .. $ - 1];
    return s;
}

/++
Maps a `DREADS_<DIRECTIVE>` environment variable onto its directive name, or
null when the variable is not ours.

`DREADS_MAXMEMORY_POLICY` -> `maxmemory-policy`: strip the prefix, lower-case,
underscores to dashes — the exact surface the example docker-compose has
documented since the dashboard release, and which nothing implemented until
now: the compose said `DREADS_APPENDONLY: "yes"` turned the AOF on, and against
the published image `CONFIG GET appendonly` answered `no`, silently. A
documented knob that does nothing is worse than a missing one, because the
operator who set it has no reason to look again.
+/
public string envToDirective(string envName) nothrow
{
    import std.algorithm.searching : startsWith;
    import std.uni : toLower;

    enum prefix = "DREADS_";
    if (!envName.startsWith(prefix) || envName.length == prefix.length)
        return null;

    try
    {
        char[] outp;
        foreach (c; envName[prefix.length .. $])
            outp ~= c == '_' ? '-' : c;
        return outp.toLower.idup;
    }
    catch (Exception)
        return null;
}

unittest
{
    assert(envToDirective("DREADS_APPENDONLY") == "appendonly");
    assert(envToDirective("DREADS_MAXMEMORY_POLICY") == "maxmemory-policy");
    assert(envToDirective("DREADS_DASHBOARD_PASSWORD") == "dashboard-password");
    // Not ours, not a directive: nulls, so the caller skips them.
    assert(envToDirective("PATH") is null);
    assert(envToDirective("DREADS_") is null);
    assert(envToDirective("DREADSX") is null);
}

unittest
{
    // unixsocket / unixsocketperm (Redis directives): path kept verbatim, perm
    // parsed as octal and bounded to 0777.
    Config c;
    assert(applyDirective("unixsocket", "/run/dreads.sock", c) && c.unixSocket == "/run/dreads.sock");
    assert(applyDirective("exit-with-stdin", "yes", c) && c.exitWithStdin);
    assert(!applyDirective("exit-with-stdin", "1", c) && c.exitWithStdin);
    assert(applyDirective("unixsocketperm", "700", c) && c.unixSocketPerm == 0x1C0);
    assert(applyDirective("unixsocketperm", "0777", c) && c.unixSocketPerm == 0x1FF);
    assert(!applyDirective("unixsocketperm", "1000", c)); // beyond 0777
    assert(!applyDirective("unixsocketperm", "9", c)); // not octal
}

unittest
{
    // A skin has the database that is its own, out of reach of RESP. One of RESP's is where its data may
    // still be; the number of another skin is refused also because AMQP was 16, MQTT 17 and Kafka 18: who
    // still says so goes on with the default, where those data are.
    import std.conv : to;

    immutable ubyte[4] own = [17, 18, 20, 19];
    static foreach (i, d; ["amqp", "mqtt", "kafka", "sqs"])
        foreach (n; 0 .. 300)
        {
            Config c;
            assert(applyDirective(d ~ "-db", n.to!string, c) == (n < 16 || n == own[i]));
            assert(__traits(getMember, c, d ~ "Db") == 16 + i);
            assert(c.skinWas[i] == (n < 16 ? n : -1));
        }

    // Directive names are matched case-insensitively.
    Config u;
    assert(applyDirective("AMQP-DB", "5", u));
    assert(u.skinWas == [5, -1, -1, -1]);
    assert(applyDirective("test-skins-in-reach", "yes", u) && applyDirective("Mqtt-Db", "6", u) && u.mqttDb == 6);

    // A suffixed size must not wrap: `n * mult` silently overflowed, so a huge
    // value landed as something small (often 0) while the directive said "ok".
    Config m;
    assert(applyDirective("maxmemory", "256mb", m) && m.maxmemory == 256UL * 1024 * 1024);
    assert(!applyDirective("maxmemory", "18014398509481984kb", m)); // would wrap to 0
    assert(!applyDirective("maxmemory", "18446744073709551615gb", m));
    assert(m.maxmemory == 256UL * 1024 * 1024); // rejected values are not stored
}

/// The database of a skin, by its number. It has one of its own, that no RESP client gets to; of an older
/// version that was told to have it among those of RESP, all is taken from there (server.d, freeSkins).
private bool skinDb(const(char)[] value, uint own, ref Config cfg, ref uint db) nothrow
{
    import std.conv : to;

    uint n;
    try
        n = value.to!uint;
    catch (Exception)
        return false;
    if (n >= RESP_DBS && n != dbNumber(own))
        return false;
    if (n < RESP_DBS && cfg.skinsInReach)
    {
        db = n;
        return true;
    }
    db = own;
    cfg.skinWas[own - RESP_DBS] = n < RESP_DBS ? cast(byte) n : -1;
    return true;
}

/// Applies one directive; false = unknown or invalid value.
public bool applyDirective(string name, string value, ref Config cfg) nothrow
{
    import std.conv : to;
    import std.uni : sicmp, toLower;

    string lname;
    try
        lname = name.toLower;
    catch (Exception)
        return false;
    switch (lname)
    {
    case "port":
        try
            cfg.port = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "shard-announce-ip", "cluster-announce-ip":
        cfg.shardAnnounceIp = value;
        return true;
    case "shard-port-base":
        try
            cfg.shardPortBase = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "kafka-port":
        try
            cfg.kafkaPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "amqp-port":
        try
            cfg.amqpPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "mqtt-port":
        try
            cfg.mqttPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "kafka-retention-check-interval-ms":
        try
            cfg.kafkaRetentionCheckMs = value.to!uint;
        catch (Exception)
            return false;
        return cfg.kafkaRetentionCheckMs > 0;
    case "kafka-shard-ports":
        {
            // ASCII fold in place: std.uni.toLower is not nothrow and this
            // function is.
            char[8] lv = void;
            if (value.length == 0 || value.length > lv.length)
                return false;
            foreach (i, ch; value)
                lv[i] = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
            const(char)[] v = lv[0 .. value.length];
            if (v == "yes" || v == "true" || v == "1" || v == "on")
                cfg.kafkaShardPorts = true;
            else if (v == "no" || v == "false" || v == "0" || v == "off")
                cfg.kafkaShardPorts = false;
            else
                return false;
        }
        return true;
    case "test-skins-in-reach":
        cfg.skinsInReach = value == "yes";
        return value == "yes" || value == "no";
    case "amqp-db":
        return skinDb(value, AMQP_SLOT, cfg, cfg.amqpDb);
    case "mqtt-db":
        return skinDb(value, MQTT_SLOT, cfg, cfg.mqttDb);
    case "kafka-db":
        return skinDb(value, KAFKA_SLOT, cfg, cfg.kafkaDb);
    case "sqs-db":
        return skinDb(value, SQS_SLOT, cfg, cfg.sqsDb);
    case "amqp-durable-unacked":
        if (value != "yes" && value != "no")
            return false;
        cfg.amqpDurableUnacked = value == "yes";
        return true;
    case "mqtt-durable-queue":
        if (value != "yes" && value != "no")
            return false;
        cfg.mqttDurableQueue = value == "yes";
        return true;
    case "appendonly":
        if (value == "yes")
            cfg.appendonly = true;
        else if (value == "no")
            cfg.appendonly = false;
        else
            return false;
        return true;
    case "unixsocket":
        cfg.unixSocket = value;
        return true;
    case "requirepass":
        cfg.requirePass = value;
        return true;
    case "bind":
        cfg.bind = value;
        return true;
    case "exit-with-stdin":
        if (value != "yes" && value != "no")
            return false;
        cfg.exitWithStdin = value == "yes";
        return true;
    case "unixsocketperm":
        try
            cfg.unixSocketPerm = value.to!uint(8);
        catch (Exception)
            return false;
        return cfg.unixSocketPerm <= 0x1FF; // 0777
    case "management-port":
        try
            cfg.mgmtPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "management-bind":
        cfg.mgmtBind = value.unquote;
        return true;
    case "appendfilename":
        cfg.appendfilename = value.unquote;
        return true;
    case "tls-port":
        try
            cfg.tlsPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "mqtt-sys-bytes":
        if (value == "yes")
            cfg.mqttSysBytes = true;
        else if (value == "no")
            cfg.mqttSysBytes = false;
        else
            return false;
        return true;
    case "mqtt-ws-port":
        try
            cfg.mqttWsPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "mqtt-wss-port":
        try
            cfg.mqttWssPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "mqtt-tls-port":
        try
            cfg.mqttTlsPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "amqp-tls-port":
        try
            cfg.amqpTlsPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "kafka-super-users":
        cfg.kafkaSuperUsers = value.unquote;
        return true;
    case "sqs-port":
        try
            cfg.sqsPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "sqs-bind":
        cfg.sqsBind = value.unquote;
        return true;
    case "kafka-require-sasl":
        if (value == "yes")
            cfg.kafkaRequireSasl = true;
        else if (value == "no")
            cfg.kafkaRequireSasl = false;
        else
            return false;
        return true;
    case "kafka-tls-port":
        try
            cfg.kafkaTlsPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "tls-cert-file":
        cfg.tlsCertFile = value.unquote;
        return true;
    case "tls-key-file":
        cfg.tlsKeyFile = value.unquote;
        return true;
    case "tls-ca-cert-file":
        cfg.tlsCaCertFile = value.unquote;
        return true;
    case "tls-auth-clients":
        if (value != "yes" && value != "no" && value != "optional")
            return false;
        cfg.tlsAuthClients = value.unquote;
        return true;
    case "persist-scripts":
        if (value == "yes")
            cfg.persistScripts = true;
        else if (value == "no")
            cfg.persistScripts = false;
        else
            return false;
        return true;
    case "active-expire":
        if (value != "yes" && value != "no" && value != "sweep")
            return false;
        cfg.activeExpire = value == "yes";
        cfg.sweepExpired = value != "no";
        return true;
    case "active-eviction":
        if (value == "yes")
            cfg.activeEviction = true;
        else if (value == "no")
            cfg.activeEviction = false;
        else
            return false;
        return true;
    case "dir":
        cfg.dir = value.unquote;
        return true;
    case "maxmemory":
        return parseMemory(value, cfg.maxmemory);
    case "maxmemory-policy":
        foreach (p; ["noeviction", "allkeys-lru", "volatile-lru", "allkeys-random", "allkeys-lfu",
            "volatile-lfu", "volatile-random", "volatile-ttl"])
            if (sicmp(p, value) == 0)
            {
                cfg.maxmemoryPolicy = p;
                return true;
            }
        return false;
    case "maxmemory-samples", "lfu-log-factor", "lfu-decay-time":
        try
        {
            immutable n = value.to!uint;
            if (lname == "maxmemory-samples")
            {
                if (n < 1 || n > 64)
                    return false;
                cfg.maxmemorySamples = n;
            }
            else if (n > int.max)
                return false;
            else
                (lname == "lfu-log-factor" ? cfg.lfuLogFactor : cfg.lfuDecayTime) = n;
        }
        catch (Exception)
            return false;
        return true;
    case "lua-time-limit", "busy-reply-threshold":
        try
            cfg.luaTimeLimitMs = value.to!long;
        catch (Exception)
            return false;
        return cfg.luaTimeLimitMs >= 0;
    case "lua-memory-limit":
        return parseMemory(value, cfg.luaMemoryLimit);
    case "synchronous":
        switch (value)
        {
        case "off", "normal", "full":
            cfg.synchronous = value;
            return true;
        default:
            return false;
        }
    case "fsync-backend":
        switch (value)
        {
        case "threadpool", "io_uring":
            cfg.fsyncBackend = value;
            return true;
        default:
            return false;
        }
    case "raft-node-id":
        try
            cfg.raftNodeId = value.to!uint;
        catch (Exception)
            return false;
        return true;
    case "raft-peers":
        cfg.raftPeers = value.unquote;
        return true;
    case "raft-port":
        try
            cfg.raftPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "raft-join":
        if (value == "yes")
            cfg.raftJoin = true;
        else if (value == "no")
            cfg.raftJoin = false;
        else
            return false;
        return true;
    case "raft-election-timeout":
        try
        {
            immutable t = value.to!uint;
            if (t == 0)
                return false; // 0 would mean instant, self-defeating elections
            cfg.raftElectionTimeoutTicks = t;
        }
        catch (Exception)
            return false;
        return true;
    case "dashboard":
        if (value == "yes")
            cfg.dashboard = true;
        else if (value == "no")
            cfg.dashboard = false;
        else
            return false;
        return true;
    case "dashboard-port":
        try
            cfg.dashboardPort = value.to!ushort;
        catch (Exception)
            return false;
        return true;
    case "dashboard-bind":
        cfg.dashboardBind = value;
        return true;
    case "dashboard-password":
        cfg.dashboardPassword = value;
        return true;
    case "dashboard-write":
        if (value == "yes")
            cfg.dashboardWrite = true;
        else if (value == "no")
            cfg.dashboardWrite = false;
        else
            return false;
        return true;
    case "dashboard-admin":
        if (value == "yes")
            cfg.dashboardAdmin = true;
        else if (value == "no")
            cfg.dashboardAdmin = false;
        else
            return false;
        return true;
    case "dashboard-interval":
        try
        {
            immutable ms = value.to!uint;
            cfg.dashboardIntervalMs = ms < 50 ? 50 : ms; // floor 50ms
        }
        catch (Exception)
            return false;
        return true;
    case "raft-compress":
        if (value == "yes")
            cfg.raftCompress = true;
        else if (value == "no")
            cfg.raftCompress = false;
        else
            return false;
        return true;
    case "raft-secret":
        cfg.raftSecret = value.unquote;
        return true;
    case "cluster-enabled":
        if (value == "yes")
            cfg.clusterEnabled = true;
        else if (value == "no")
            cfg.clusterEnabled = false;
        else
            return false;
        return true;
    case "cluster-proxy":
        if (value == "yes")
            cfg.clusterProxy = true;
        else if (value == "no")
            cfg.clusterProxy = false;
        else
            return false;
        return true;
    case "cluster-nodes":
        cfg.clusterNodes = value.unquote;
        return true;
    case "threads":
        {
            if (value.length == 0 || value.length > 3)
                return false;
            uint n = 0;
            foreach (ch; value)
            {
                if (ch < '0' || ch > '9')
                    return false;
                n = n * 10 + (ch - '0');
            }
            if (n < 1 || n > 60) // each needs an allocator slot (64 + thread, see acl.d)
                return false;
            cfg.threads = n;
            return true;
        }
    case "shards":
        {
            // manual parse: applyDirective is nothrow, std.conv.to!uint is not
            if (value.length == 0)
                return false;
            uint n = 0;
            foreach (ch; value)
            {
                if (ch < '0' || ch > '9' || n > 100_000)
                    return false;
                n = n * 10 + (ch - '0');
            }
            if (n < 1)
                return false;
            cfg.shards = n;
            return true;
        }
    case "shard-pin":
        if (value == "yes")
            cfg.shardPin = true;
        else if (value == "no")
            cfg.shardPin = false;
        else
            return false;
        return true;
    case "notify-keyspace-events":
        cfg.notifyKeyspaceEvents = value.unquote;
        return true;
        // encoding thresholds (advisory; stored for CONFIG round-trips).
    case "hash-max-listpack-entries", "hash-max-ziplist-entries":
        return parseLongCfg(value, cfg.hashMaxListpackEntries);
    case "hash-max-listpack-value", "hash-max-ziplist-value":
        return parseLongCfg(value, cfg.hashMaxListpackValue);
    case "list-max-listpack-size", "list-max-ziplist-size":
        return parseLongCfg(value, cfg.listMaxListpackSize);
    case "list-compress-depth":
        return parseLongCfg(value, cfg.listCompressDepth);
    case "set-max-intset-entries":
        return parseLongCfg(value, cfg.setMaxIntsetEntries);
    case "set-max-listpack-entries":
        return parseLongCfg(value, cfg.setMaxListpackEntries);
    case "set-max-listpack-value":
        return parseLongCfg(value, cfg.setMaxListpackValue);
    case "zset-max-listpack-entries", "zset-max-ziplist-entries":
        return parseLongCfg(value, cfg.zsetMaxListpackEntries);
    case "zset-max-listpack-value", "zset-max-ziplist-value":
        return parseLongCfg(value, cfg.zsetMaxListpackValue);
    case "tracking-table-max-keys":
        return parseLongCfg(value, cfg.trackingTableMaxKeys);
    case "stream-node-max-entries":
        return parseLongCfg(value, cfg.streamNodeMaxEntries);
    case "stream-node-max-bytes":
        return parseMemory(value, cfg.streamNodeMaxBytes);
    case "stream-idmp-duration", "stream-idmp-maxsize":
        {
            import dreads.idmp : MAX_IDS, MAX_SECONDS;

            immutable ofTime = lname == "stream-idmp-duration";
            long n;
            if (!parseLongCfg(value, n) || value != n.to!string || n < 1 || n > (ofTime ? MAX_SECONDS : MAX_IDS))
                return false;
            (ofTime ? cfg.streamIdmpDuration : cfg.streamIdmpMaxsize) = n;
            return true;
        }
    case "maxclients":
        try
        {
            immutable n = value.to!ulong;
            if (n == 0 || n > uint.max)
                return false;
            cfg.maxclients = n;
        }
        catch (Exception)
            return false;
        return true;
    case "timeout", "tcp-keepalive":
        try
        {
            immutable n = value.to!uint;
            if (n > int.max)
                return false;
            (name == "timeout" ? cfg.timeout : cfg.tcpKeepalive) = n;
        }
        catch (Exception)
            return false;
        return true;
    case "client-output-buffer-limit":
        return parseOutLimits(value, cfg.outLimits) == 0;
    case "slowlog-log-slower-than", "slowlog-max-len", "slowlog-entry-max-argc", "slowlog-entry-max-string-len":
        try
        {
            immutable n = value.to!long;
            if (n < (name == "slowlog-log-slower-than" ? -1 : name == "slowlog-entry-max-argc" ? 2 : 0))
                return false;
            (name == "slowlog-log-slower-than" ? cfg.slowlogLogSlowerThan : name == "slowlog-max-len" ? cfg.slowlogMaxLen
                    : name == "slowlog-entry-max-argc" ? cfg.slowlogEntryMaxArgc : cfg.slowlogEntryMaxStringLen) = n;
        }
        catch (Exception)
            return false;
        return true;
    case "auto-aof-rewrite-percentage":
        try
        {
            immutable n = value.to!ulong;
            if (n > int.max)
                return false;
            cfg.autoAofRewritePercentage = n;
        }
        catch (Exception)
            return false;
        return true;
    case "auto-aof-rewrite-min-size":
        return parseMemory(value, cfg.autoAofRewriteMinSize);
    case "proto-max-bulk-len":
        return parseMemory(value, cfg.protoMaxBulkLen);
    case "client-query-buffer-limit":
        return parseMemory(value, cfg.clientQueryBufferLimit);
    case "lazyfree-lazy-server-del":
        if (value == "yes")
            cfg.lazyfreeLazyServerDel = true;
        else if (value == "no")
            cfg.lazyfreeLazyServerDel = false;
        else
            return false;
        return true;
    case "rdb-version-check": // strict rejects a future RDB version; relaxed accepts it
        if (value != "relaxed" && value != "strict")
            return false;
        cfg.rdbVersionCheck = value;
        return true;
    case "hll-sparse-max-bytes": // accepted: HLL sparse->dense threshold (informational)
        {
            long v;
            try
                v = value.to!long;
            catch (Exception)
                return false;
            return v >= 0;
        }
    case "import-mode":
        if (value != "yes" && value != "no")
            return false;
        import dreads.obj : gImportMode;

        gImportMode = value == "yes"; // pauses expiry while a bulk import runs
        return true;
        // accepted no-ops: dreads is never a replica, so replica flags are inert
        // but the test suite flips them in start_server overrides.
    case "replica-read-only", "slave-read-only":
        return value == "yes" || value == "no";
    case "save": // RDB snapshotting is not implemented; accept & ignore
        return true;
    case "aof-use-rdb-preamble": // dreads' AOF is its own format; RDB preamble is inert
        return value == "yes" || value == "no";
    case "hz": // background-task frequency; dreads uses a fixed timer
        try
            return value.to!int >= 0;
        catch (Exception)
            return false;
    case "appendfsync":
        foreach (p; ["always", "everysec", "no"])
            if (sicmp(p, value) == 0)
            {
                cfg.appendfsync = p;
                return true;
            }
        return false;
    case "repl-ping-replica-period", "repl-ping-slave-period":
        try
            return value.to!int >= 0;
        catch (Exception)
            return false;
    default:
        return false;
    }
}

private bool parseLongCfg(string value, ref long dst) nothrow
{
    import std.conv : to;

    try
        dst = value.to!long;
    catch (Exception)
        return false;
    return true;
}

/// Parameters that CONFIG SET may change at runtime. Startup-only settings
/// (port, dir, raft/cluster topology, appendonly) are excluded.
public bool isRuntimeSettable(string lname) nothrow
{
    switch (lname)
    {
    case "maxmemory", "maxmemory-policy", "maxmemory-samples", "lfu-log-factor", "lfu-decay-time", "lua-time-limit", "busy-reply-threshold", "lua-memory-limit",
        "active-expire", "active-eviction", "notify-keyspace-events", "lazyfree-lazy-server-del",
        "appendonly", "import-mode", "replica-read-only", "slave-read-only",
        "save", "hz", "appendfsync",
        "repl-ping-replica-period", "repl-ping-slave-period",
        "hash-max-listpack-entries", "hash-max-ziplist-entries",
        "hash-max-listpack-value", "hash-max-ziplist-value",
        "list-max-listpack-size", "list-max-ziplist-size", "list-compress-depth",
        "set-max-intset-entries", "set-max-listpack-entries", "set-max-listpack-value",
        "zset-max-listpack-entries", "zset-max-ziplist-entries",
        "zset-max-listpack-value", "zset-max-ziplist-value",
        "tracking-table-max-keys", "stream-node-max-entries", "stream-node-max-bytes", "stream-idmp-duration", "stream-idmp-maxsize",
        "proto-max-bulk-len", "client-query-buffer-limit", "auto-aof-rewrite-percentage", "auto-aof-rewrite-min-size",
        "maxclients", "timeout", "tcp-keepalive", "requirepass",
        "client-output-buffer-limit",
        "slowlog-log-slower-than", "slowlog-max-len", "slowlog-entry-max-argc", "slowlog-entry-max-string-len",
        "rdb-version-check", "hll-sparse-max-bytes", "aof-use-rdb-preamble":
        return true;
    default:
        return false;
    }
}

/// What may wait to be sent to a client that does not read: beyond `hard`, or `soft` for `seconds`, it is
/// let go. 0: no limit.
public struct OutLimit
{
    ulong hard, soft;
    uint seconds;
}

/// Whose the three are: of `pubsub` who is subscribed, of `normal` the others. (No client is a replica here.)
public immutable string[3] OUT_CLASSES = ["normal", "slave", "pubsub"];

/// "CLASS HARD SOFT SECONDS ...", all or nothing. 0: right, 1: no such class, 2: how many words, 3: a number.
public int parseOutLimits(string s, ref OutLimit[3] limits) nothrow
{
    import std.algorithm : countUntil;
    import std.conv : to;
    import std.string : split, toLower;

    try
    {
        if (s.length == 0)
            return 0;
        auto w = s.split;
        if (w.length % 4 != 0 || w.length == 0)
            return 2;
        auto l = limits;
        for (; w.length; w = w[4 .. $])
        {
            auto c = w[0].toLower;
            immutable i = c == "replica" ? 1 : OUT_CLASSES[].countUntil(c);
            if (i < 0)
                return 1;
            if (!parseMemory(w[1], l[i].hard) || !parseMemory(w[2], l[i].soft))
                return 3;
            l[i].seconds = w[3].to!uint;
        }
        limits = l;
        return 0;
    }
    catch (Exception)
        return 3;
}

unittest
{
    OutLimit[3] l;
    assert(parseOutLimits("normal 0 0 0 PubSub 32mb 8mb 60", l) == 0 && l[2] == OutLimit(32 << 20, 8 << 20, 60));
    assert(parseOutLimits("replica 1 2 3", l) == 0 && l[1] == OutLimit(1, 2, 3) && l[2].seconds == 60);
    immutable was = l;
    assert(parseOutLimits("pubsub 5 5 5 master 0 0 0", l) == 1);
    assert(parseOutLimits("pubsub 1 2", l) == 2 && parseOutLimits("pubsub x 2 3", l) == 3);
    assert(parseOutLimits("pubsub 1 2 -3", l) == 3 && l == was);
}

/// Directives that say who may do what, and that dreads does not know. To go on without them would
/// leave open what somebody meant to close: with one of these the server does not start.
public bool isRefusedDirective(scope const(char)[] name) pure
{
    import std.algorithm : among;
    import std.uni : toLower;

    return name.toLower.among("aclfile", "user", "rename-command") != 0;
}

/// Directives that make the server what it is among others: where it listens, how it is divided, which nodes
/// are with it. With one that is wrong there would be another server, not this one with a lesser setting.
public bool mustBeRight(scope const(char)[] name, scope const(char)[] value = null) pure
{
    import std.algorithm : among, canFind, startsWith;
    import std.uni : toLower;

    auto n = name.toLower;
    if (n.startsWith("raft-") || n.among("shards", "threads", "cluster-enabled", "cluster-nodes", "tls-port",
            "mqtt-port", "amqp-port", "kafka-port", "sqs-port", "management-port", "shard-port-base"))
        return true;
    return n == "port" && !value.canFind("://"); // (Kubernetes gives this to who is near a service "dreads")
}

unittest
{
    assert(mustBeRight("Raft-peer", "x") && mustBeRight("port", "99999") && !mustBeRight("port", "tcp://10.0.0.1:6379"));
    assert(!mustBeRight("cluster-node-timeout", "x") && !mustBeRight("hz", "x"));
    assert(isRefusedDirective("aclfile") && isRefusedDirective("User") && !isRefusedDirective("save"));
    Config c;
    assert(applyDirective("requirepass", "a b", c) && c.requirePass == "a b");
    assert(applyDirective("bind", "127.0.0.1 -::1", c) && c.bind == "127.0.0.1 -::1");
}

/// COMPAT MODE — known Valkey parameters dreads does not actually model. CONFIG
/// SET on one of these returns OK and does NOTHING; it is an explicit
/// compatibility shim (so clients and the test harness's `start_server
/// {overrides}` don't choke on a config we simply don't have), NOT a claim that
/// the setting takes effect. Truly-unknown names still error. Deliberately EXCLUDED:
/// security-posture knobs (`protected-mode`, `enable-protected-configs`,
/// `enable-debug-command`, `enable-module-command`) — silently OK-ing
/// "protected-mode no" while ignoring it is a lie a security tool would trust
/// (and those only appear in external:skip suite blocks anyway); `bind` and
/// `unixsocket` neither, that are for the start. Kept are operational knobs
/// that are genuinely inert on our engine.
public bool isCompatModeParam(string lname) nothrow
{
    switch (lname)
    {
    case "hash-seed",
        "tcp-backlog",
        "repl-diskless-sync", "repl-diskless-load", "rdb-key-save-delay",
        "propagation-error-behavior", "latency-tracking", "io-threads":
        return true;
    default:
        return false;
    }
}

/// A value that is all in one pair of quotes, as redis.conf may have it, without them.
private const(char)[] unquoted(return scope const(char)[] v) pure nothrow
{
    if (v.length < 2 || (v[0] != '"' && v[0] != '\'') || v[$ - 1] != v[0])
        return v;
    char[] r;
    for (size_t i = 1; i < v.length - 1; i++)
    {
        if (v[i] == v[0])
            return v; // more than one
        if (v[i] == '\\' && v[0] == '"' && i + 2 < v.length && (v[i + 1] == '"' || v[i + 1] == '\\'))
            i++;
        r ~= v[i];
    }
    return r;
}

unittest
{
    assert(unquoted(`"in quotes"`) == "in quotes" && unquoted(`'a"b'`) == `a"b` && unquoted(`"a\"\\b"`) == `a"\b`);
    assert(unquoted(`""`) == "" && unquoted(`"a" "b"`) == `"a" "b"` && unquoted(`a"`) == `a"` && unquoted(`"`) == `"`);
}

public __gshared string gConfigFile; /// what `loadConfig` read, from the root; empty: none

/// `text` of a config file with each of `names` as `values` say: in the place where it was (the last one, that
/// counts), or at the end. The rest stays as it is, comments too. null: one cannot be written in a line.
public string rewrittenConfig(string text, const string[] names, const string[] values) @safe
{
    import std.algorithm : canFind, countUntil, startsWith;
    import std.array : join, replace, split;
    import std.string : stripRight, toLower;

    static string line(string name, string value)
    {
        immutable plain = value.length && value.strip.length == value.length && !value.canFind('"', '\\', '\'');
        return name ~ " " ~ (plain ? value : `"` ~ value.replace(`\`, `\\`).replace(`"`, `\"`) ~ `"`);
    }

    foreach (v; values)
        if (v.canFind('\n', '\r', '\0'))
            return null;
    auto lines = text.stripRight.length ? text.stripRight.split("\n") : [];
    auto done = new bool[names.length];
    string[] kept;
    foreach_reverse (l; lines)
    {
        auto w = l.strip.split;
        immutable i = w.length && !w[0].startsWith("#") ? names.countUntil(w[0].toLower) : -1;
        if (i < 0)
            kept ~= l;
        else if (!done[i])
        {
            kept ~= line(names[i], values[i]);
            done[i] = true;
        }
    }
    string[] all;
    foreach_reverse (l; kept)
        all ~= l;
    enum mark = "# Generated by CONFIG REWRITE";
    foreach (i, d; done)
        if (!d)
        {
            if (!all.canFind(mark))
                all ~= mark;
            all ~= line(names[i], values[i]);
        }
    return all.join("\n") ~ "\n";
}

unittest
{
    immutable was = "# mine\nport 1\nmaxmemory 5\n\ntimeout 3 \n  MaxMemory 7\n";
    assert(rewrittenConfig(was, ["maxmemory", "hz"], ["9", "10"])
            == "# mine\nport 1\n\ntimeout 3 \nmaxmemory 9\n# Generated by CONFIG REWRITE\nhz 10\n");
    assert(rewrittenConfig("", ["requirepass"], [` a"\ `]) == "# Generated by CONFIG REWRITE\nrequirepass \" a\\\"\\\\ \"\n");
    assert(unquoted(`" a\"\\ "`) == ` a"\ `);
    assert(rewrittenConfig("", ["save"], [""]) == "# Generated by CONFIG REWRITE\nsave \"\"\n");
    immutable once = rewrittenConfig("", ["hz"], ["1"]);
    assert(rewrittenConfig(once, ["timeout"], ["2"]) == once ~ "timeout 2\n");
    assert(rewrittenConfig(was, ["requirepass"], ["a\nport 2"]) is null);
}

/// The new text takes the place of the old one at once: whenever the power goes there is a whole file.
public string rewriteConfigFile(const string[] names, const string[] values) nothrow
{
    import std.file : getAttributes, readText, remove, rename, setAttributes;
    import std.stdio : File;

    immutable next = gConfigFile ~ ".rewrite";
    try
    {
        immutable text = rewrittenConfig(gConfigFile.readText, names, values);
        if (text is null)
            return "a value has more than one line";
        {
            auto f = File(next, "w");
            next.setAttributes(gConfigFile.getAttributes); // (it may have passwords)
            f.rawWrite(text);
            f.flush();
            f.sync();
        }
        rename(next, gConfigFile);
        return null;
    }
    catch (Exception e)
    {
        try
            remove(next);
        catch (Exception)
        {
        }
        return e.msg.length ? e.msg : "it cannot be written";
    }
}

/// Loads a config file. Returns false when the file cannot be read or a
/// directive is invalid; unknownOut collects unknown directive names.
public bool loadConfig(string path, ref Config cfg, void delegate(string line) onWarn = null)
{
    import std.algorithm : splitter;
    import std.file : readText;
    import std.string : indexOf;

    string text;
    try
    {
        import std.path : absolutePath;

        text = path.readText;
        gConfigFile = path.absolutePath; // (`dir` changes where we are)
    }
    catch (Exception)
        return false;

    foreach (rawLine; text.splitter('\n'))
    {
        auto line = rawLine.strip;
        if (line.length == 0 || line[0] == '#')
            continue;
        auto sp = line.indexOf(' ');
        auto tab = line.indexOf('\t');
        if (tab >= 0 && (sp < 0 || tab < sp))
            sp = tab;
        string name = sp < 0 ? line : line[0 .. sp];
        string value = sp < 0 ? "" : unquoted(line[sp + 1 .. $].strip).idup;
        if (!applyDirective(name.idup, value, cfg) && onWarn !is null)
            onWarn(line.idup);
    }
    return true;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

version (unittest)
{
    import fluent.asserts;

    @("config.parse_file")
    unittest
    {
        import core.stdc.stdio : remove;
        import std.file : write;

        enum path = "/tmp/dreads_test.conf";
        path.write("# comment\n\nport 6444\nappendonly yes\n"
                ~ "appendfilename \"meu.aof\"\nmaxmemory 100mb\n"
                ~ "maxmemory-policy allkeys-lru\nunknown-thing 42\n");
        scope (exit)
            remove(path);

        Config cfg;
        string[] warned;
        loadConfig(path, cfg, (l) { warned ~= l; }).expect.to.equal(true);
        cfg.port.expect.to.equal(6444);
        cfg.appendonly.expect.to.equal(true);
        cfg.appendfilename.expect.to.equal("meu.aof");
        cfg.maxmemory.expect.to.equal(100UL * 1024 * 1024);
        cfg.maxmemoryPolicy.expect.to.equal("allkeys-lru");
        warned.length.expect.to.equal(1);
        warned[0].expect.to.contain("unknown-thing");

        Config bad;
        loadConfig("/tmp/definitely-missing.conf", bad).expect.to.equal(false);
    }

    @("config.memory_sizes_and_robustness")
    unittest
    {
        ulong b;
        parseMemory("1024", b).expect.to.equal(true);
        b.expect.to.equal(1024);
        parseMemory("1kb", b).expect.to.equal(true);
        b.expect.to.equal(1024);
        parseMemory("2GB", b).expect.to.equal(true);
        b.expect.to.equal(2UL * 1024 * 1024 * 1024);
        parseMemory("1g", b).expect.to.equal(true);
        b.expect.to.equal(1_000_000_000);
        parseMemory("", b).expect.to.equal(false);
        parseMemory("abc", b).expect.to.equal(false);
        parseMemory("12xyz34", b).expect.to.equal(false);

        Config cfg;
        applyDirective("port", "99999", cfg).expect.to.equal(false); // > ushort
        applyDirective("appendonly", "talvez", cfg).expect.to.equal(false);
        applyDirective("maxmemory-policy", "yolo", cfg).expect.to.equal(false);
        applyDirective("nope", "x", cfg).expect.to.equal(false);

        // raft-election-timeout: default 50, tunable, rejects 0 / non-numeric.
        cfg.raftElectionTimeoutTicks.expect.to.equal(50U);
        applyDirective("raft-election-timeout", "15", cfg).expect.to.equal(true);
        cfg.raftElectionTimeoutTicks.expect.to.equal(15U);
        applyDirective("raft-election-timeout", "0", cfg).expect.to.equal(false);
        applyDirective("raft-election-timeout", "abc", cfg).expect.to.equal(false);
        cfg.raftElectionTimeoutTicks.expect.to.equal(15U); // unchanged on error

        // raft-compress: default off, yes/no only.
        cfg.raftCompress.expect.to.equal(false);
        applyDirective("raft-compress", "yes", cfg).expect.to.equal(true);
        cfg.raftCompress.expect.to.equal(true);
        applyDirective("raft-compress", "no", cfg).expect.to.equal(true);
        cfg.raftCompress.expect.to.equal(false);
        applyDirective("raft-compress", "maybe", cfg).expect.to.equal(false);

        // raft-secret: default empty (off), stored as-is (unquoted).
        cfg.raftSecret.length.expect.to.equal(0);
        applyDirective("raft-secret", "\"s3cr3t pass\"", cfg).expect.to.equal(true);
        cfg.raftSecret.expect.to.equal("s3cr3t pass");
    }
}
