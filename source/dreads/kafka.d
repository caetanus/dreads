module dreads.kafka;

// Kafka frontend — the THIRD non-RESP skin over the sharded core, and the one
// whose model maps most naturally onto ours: a Kafka PARTITION is a LIST in
// the keyspace of the shard owning keyToSlot("kafka.t.<topic>.<p>") — so
// partitions spread across shards exactly like Kafka spreads them across
// brokers, offsets are list indices (RPUSH's :length reply assigns the offset
// ATOMICALLY on the owner), Fetch is an LRANGE, the high watermark is LLEN,
// and the log is durable via the per-shard AOF with zero Kafka-specific
// persistence code.
//
// What was thrown away from the front (DeleteRecords, retention.ms, retention.bytes) is counted beside the
// partition, so every message keeps its number. What is supported, and where it is not as Kafka: KAFKA.md.

import vibe.core.net : TCPConnection;
import vibe.core.sync : TaskMutex;

import dreads.acl : aclAnonymous, aclMayChangeRights, aclMayDo, aclMayDoToAll, AclUser, aclDefault, Does;
import dreads.fair : letOthers;
import dreads.mem : ByteBuffer, tByteBufferOom;
import dreads.kafkagroup : KGOP_JOIN, KGOP_JOIN_POLL, KGOP_SYNC, KGOP_HEARTBEAT,
    KGOP_LEAVE, KGOP_DESCRIBE, KGOP_COMMIT_CHECK, KG_NONE, KG_WAIT,
    KG_ILLEGAL_GENERATION, KG_INCONSISTENT_PROTOCOL, KG_UNKNOWN_MEMBER,
    KG_REBALANCE_IN_PROGRESS, KG_MEMBER_ID_REQUIRED, KGOP_DROP, KGOP_SUBSCRIBED,
    newProducerId;
import dreads.kafkaconf;
import dreads.kafkatxn : Bulks, gTxnTerm, txnAdd, txnAddGroup, txnEnd, txnHas, txnInit, txnOffsets, TxnOffset, TxnPart, txnRecover, TX_FENCED, TX_LOAD_FAILED;
import core.atomic : atomicLoad, atomicOp;
import dreads.crc : crc32, crc32c;

/// Data-plane hook installed by server.d: execute a synthesized RESP command
/// (args[1] is the routing key) on the owner shard, reply RESP bytes.
public __gshared void delegate(scope const(char)[][] args, ref ByteBuffer reply) nothrow gKafkaExec;

/// Group-coordinator hook installed by server.d: run ONE FSM op (see
/// dreads.kafkagroup) on the shard owning `key`, reply the op payload.
public __gshared void delegate(scope const(char)[] key, scope const(ubyte)[] req,
        ref ByteBuffer reply) nothrow gKafkaGroupHop;

public enum uint KAFKA_PARTITIONS = 4; // partitions advertised per topic
private enum int KAFKA_MAX_PARTITIONS = 1024; // cap a topic's partition count (DoS)

private enum short API_PRODUCE = 0, API_FETCH = 1, API_LIST_OFFSETS = 2,
        API_METADATA = 3, API_API_VERSIONS = 18;
// consumer-group coordinator APIs (feature build — driving golib Consumer/
// Inspector/Transaction conformance to pass)
private enum short API_OFFSET_COMMIT = 8, API_OFFSET_FETCH = 9,
        API_FIND_COORDINATOR = 10, API_JOIN_GROUP = 11, API_HEARTBEAT = 12,
        API_LEAVE_GROUP = 13, API_SYNC_GROUP = 14, API_DESCRIBE_CONFIGS = 32,
        API_CREATE_TOPICS = 19, API_DESCRIBE_GROUPS = 15;
// Transaction coordinator APIs (single-node = own coordinator).
private enum short API_CREATE_PARTITIONS = 37, API_DELETE_TOPICS = 20,
        API_INCREMENTAL_ALTER_CONFIGS = 44, API_ALTER_CONFIGS = 33,
        API_DESCRIBE_ACLS = 29, API_CREATE_ACLS = 30, API_DELETE_ACLS = 31,
        API_DELETE_RECORDS = 21, API_LIST_GROUPS = 16, API_DELETE_GROUPS = 42,
        API_OFFSET_DELETE = 47;
private enum short API_INIT_PRODUCER_ID = 22, API_ADD_PARTITIONS_TO_TXN = 24,
        API_ADD_OFFSETS_TO_TXN = 25, API_END_TXN = 26, API_TXN_OFFSET_COMMIT = 28;
private enum short API_SASL_HANDSHAKE = 17, API_SASL_AUTHENTICATE = 36;

private enum short E_NONE = 0, E_CORRUPT = 2, E_UNKNOWN_TOPIC = 3,
        E_OFFSET_OUT_OF_RANGE = 1, E_INVALID_TOPIC = 17, E_UNSUPPORTED_VERSION = 35,
        E_INVALID_RECORD = 87, E_OUT_OF_ORDER_SEQ = 45, E_INVALID_PRODUCER_EPOCH = 47,
        E_UNSUPPORTED_SASL_MECHANISM = 33, E_ILLEGAL_SASL_STATE = 34,
        E_SASL_AUTH_FAILED = 58, E_TOPIC_AUTH_FAILED = 29,
        E_GROUP_AUTH_FAILED = 30, E_CLUSTER_AUTH_FAILED = 31,
        E_META_TOO_LARGE = 12, E_INVALID_REQUIRED_ACKS = 21, E_INVALID_GROUP = 24, E_TOPIC_EXISTS = 36,
        E_INVALID_PARTITIONS = 37, E_INVALID_REQUEST = 42, E_TXN_ID_AUTH_FAILED = 53;
private enum size_t KAFKA_MAX_META = 4096; // offset.metadata.max.bytes

/// Hard bound on any wire array count (topics/partitions/records). Kafka
/// counts are SIGNED i32; a hostile 0x7FFFFFFF made the response-building
/// foreach run ~2.1e9 times, each iteration appending to the reply until the
/// allocator aborts the whole broker. A real request names a handful.
private enum int KAFKA_MAX_ARRAY = 65536;
/// Longest accepted topic name (Kafka's own limit is 249).
private enum size_t KAFKA_MAX_TOPIC = 249;
/// Trim response/input buffers back to this after a spike.
private enum size_t KAFKA_BUF_KEEP = 4 << 20;
/// Cap on records in ONE produce partition: bounds the crc32 work + the single
/// variadic RPUSH (a 64MB frame of 18-byte records = ~3.7M crc32 calls with no
/// yield = a cooperative CPU stall of the whole shard thread).
private enum int KAFKA_MAX_RECORDS = 1 << 20;
/// Absolute per-request response ceiling. safeCount bounds each array count,
/// but nparts×ntopics (65536×65536) repeated emission still builds a multi-GB
/// reply that aborts the allocator (broker death). Once the body passes this,
/// remaining partitions emit empty record sets.
private enum size_t KAFKA_MAX_RESP = 128 << 20;

/// Clamp a wire array count to a safe iteration bound (negative or absurd -> 0).
private int safeCount(int n) @nogc nothrow pure
{
    return (n < 0 || n > KAFKA_MAX_ARRAY) ? 0 : n;
}

/// Room for the `n` things a request says it has: never more than the rest of it can hold.
private T[] roomFor(T)(ref const Rd r, int n, T with_ = T.init) nothrow
{
    immutable most = r.p.length > r.i ? (r.p.length - r.i) / 2 + 1 : 1;
    auto a = new T[n < most ? n : most];
    a[] = with_;
    return a;
}

/// Highest request version we actually parse for each api key (must match the
/// ApiVersions table). A higher version has a DIFFERENT wire layout, so parsing
/// it at the pinned dialect shifts every field — that misparse fed the count
/// OOM above. Reject instead.
private short maxApiVer(short apiKey) @nogc nothrow pure
{
    switch (apiKey)
    {
    case API_PRODUCE: return 8; // v9+ flexible (v8 non-flexible; KIP-467)
    case API_FETCH: return 11; // v12+ flexible (v11 non-flexible)
    case API_LIST_OFFSETS: return 5; // v6+ flexible (v5 non-flexible)
    case API_METADATA: return 9; // v9+ flexible (handleMetadataFlex)
    case API_API_VERSIONS: return 0;
    case API_SASL_HANDSHAKE: return 1; // v1 = tokens via SaslAuthenticate(36)
    case API_SASL_AUTHENTICATE: return 1; // v2+ flexible
    case API_OFFSET_COMMIT: return 7; // v8+ flexible
    case API_OFFSET_FETCH: return 7; // v6+ flexible (v7 adds require_stable)
    case API_FIND_COORDINATOR: return 3; // v3 flexible (single key)
    case API_JOIN_GROUP: return 7; // v6+ flexible (v7 adds response protocol_type)
    case API_HEARTBEAT: return 4; // v4 flexible
    case API_LEAVE_GROUP: return 4; // v4 flexible
    case API_SYNC_GROUP: return 5; // v4+ flexible (v5 adds protocol_type)
    case API_DESCRIBE_CONFIGS: return 3; // v4+ flexible
    case API_CREATE_TOPICS: return 4; // v5+ flexible
    case API_CREATE_PARTITIONS: return 1; // v2+ flexible
    case API_DELETE_TOPICS: return 1; // v4+ flexible
    case API_INCREMENTAL_ALTER_CONFIGS: return 0; // v1+ flexible
    case API_ALTER_CONFIGS: return 1; // v2+ flexible
    case API_DESCRIBE_ACLS: return 1; // v2+ flexible
    case API_CREATE_ACLS: return 1; // v2+ flexible
    case API_DELETE_ACLS: return 1; // v2+ flexible
    case API_DELETE_RECORDS: return 1; // v2+ flexible
    case API_LIST_GROUPS: return 4; // v3+ flexible (v4: the states)
    case API_DELETE_GROUPS: return 1; // v2+ flexible
    case API_OFFSET_DELETE: return 0; // v0 only (KIP-496)
    case API_DESCRIBE_GROUPS: return 4; // v5+ flexible
    case API_INIT_PRODUCER_ID: return 3; // v2+ flexible
    case API_ADD_PARTITIONS_TO_TXN: return 2; // v3+ flexible
    case API_ADD_OFFSETS_TO_TXN: return 2; // v3+ flexible
    case API_END_TXN: return 2; // v3+ flexible
    case API_TXN_OFFSET_COMMIT: return 3; // v3 flexible
    default: return 0;
    }
}

/// The apiVersion at which each API switches to the flexible (KIP-482) encoding
/// (compact lengths + tagged fields). A request/response at >= this uses it.
private short flexibleSince(short apiKey) @nogc nothrow pure
{
    switch (apiKey)
    {
    case API_PRODUCE: return 9;
    case API_FETCH: return 12;
    case API_LIST_OFFSETS: return 6;
    case API_METADATA: return 9;
    case API_OFFSET_COMMIT: return 8;
    case API_OFFSET_FETCH: return 6;
    case API_FIND_COORDINATOR: return 3;
    case API_JOIN_GROUP: return 6;
    case API_HEARTBEAT: return 4;
    case API_LEAVE_GROUP: return 4;
    case API_SYNC_GROUP: return 4;
    case API_DESCRIBE_GROUPS: return 5;
    case API_LIST_GROUPS: return 3;
    case API_API_VERSIONS: return 3;
    case API_CREATE_TOPICS: return 5;
    case API_INIT_PRODUCER_ID: return 2;
    case API_ADD_PARTITIONS_TO_TXN: return 3;
    case API_ADD_OFFSETS_TO_TXN: return 3;
    case API_END_TXN: return 3;
    case API_TXN_OFFSET_COMMIT: return 3;
    case API_DESCRIBE_CONFIGS: return 4;
    default: return short.max;
    }
}

private bool isFlexible(short apiKey, short apiVer) @nogc nothrow pure
{
    return apiVer >= flexibleSince(apiKey);
}

// ---------------------------------------------------------------------------
// wire helpers

private void putI16(ref ByteBuffer o, short v) @nogc nothrow
{
    o.appendByte(cast(char)(cast(ushort) v >> 8));
    o.appendByte(cast(char)(v & 0xFF));
}

private void putI32(ref ByteBuffer o, int v) @nogc nothrow
{
    putWord(o, cast(uint) v);
}

/// One number, the high byte first, in one store.
pragma(inline, true)
private void putWord(W)(ref ByteBuffer o, W v) @nogc nothrow @trusted
{
    import core.bitop : bswap;

    auto room = o.freeSpace(W.sizeof);
    if (room.length < W.sizeof)
        return; // (no memory: told by tByteBufferOom)
    *cast(W*) room.ptr = bswap(v);
    o.grow(W.sizeof);
}

// Overwrite a previously-reserved i32 count field in place (big-endian). Used to
// BACKPATCH a count-prefixed array to the ACTUAL number of entries emitted, so an
// early exit (the response ceiling, or a truncated request tripping !r.ok) can't
// advertise more entries than are present — which would underflow the requesting
// client's decoder and desync only that connection.
private void patchI32(ref ByteBuffer o, size_t off, int v) @nogc nothrow
{
    auto d = o.data;
    if (off + 4 > d.length)
        return;
    d[off] = cast(ubyte)(cast(uint) v >> 24);
    d[off + 1] = cast(ubyte)(cast(uint) v >> 16);
    d[off + 2] = cast(ubyte)(cast(uint) v >> 8);
    d[off + 3] = cast(ubyte)(v & 0xFF);
}

private void putI64(ref ByteBuffer o, long v) @nogc nothrow
{
    putWord(o, cast(ulong) v);
}

private void putStr(ref ByteBuffer o, scope const(char)[] s) @nogc nothrow
{
    putI16(o, cast(short) s.length);
    o.append(s);
}

// ---------------------------------------------------------------------------
// Flexible-dialect (KIP-482) wire helpers. Flexible request/response versions
// encode lengths as unsigned varints (compact), strings/arrays/bytes as
// length+1 (0 = null), and append a tagged-fields section (a uvarint count,
// 0 = none) after every struct and after the request/response header. dreads
// emits only EMPTY tagged fields. Non-flexible versions keep the classic i16/
// i32 length prefixes above — the handlers branch on the request version.

/// Unsigned LEB128 varint.
private void putUvarint(ref ByteBuffer o, ulong v) @nogc nothrow
{
    while (v >= 0x80)
    {
        o.appendByte(cast(char)((v & 0x7F) | 0x80));
        v >>= 7;
    }
    o.appendByte(cast(char)(v & 0x7F));
}

/// Compact string: uvarint(length+1) then bytes; length 0 encodes as uvarint 1.
private void putCStr(ref ByteBuffer o, scope const(char)[] s) @nogc nothrow
{
    putUvarint(o, cast(ulong) s.length + 1);
    o.append(s);
}

/// Compact nullable string: null -> uvarint 0.
private void putCStrNull(ref ByteBuffer o, scope const(char)[] s, bool isNull) @nogc nothrow
{
    if (isNull)
    {
        putUvarint(o, 0);
        return;
    }
    putCStr(o, s);
}

/// Compact bytes: uvarint(length+1) then bytes.
private void putCBytes(ref ByteBuffer o, scope const(ubyte)[] b, bool isNull) @nogc nothrow
{
    if (isNull)
    {
        putUvarint(o, 0);
        return;
    }
    putUvarint(o, cast(ulong) b.length + 1);
    o.append(b);
}

/// Compact array length prefix: uvarint(count+1). A null array is count -1 -> 0.
private void putCArrLen(ref ByteBuffer o, int count) @nogc nothrow
{
    putUvarint(o, count < 0 ? 0 : cast(ulong) count + 1);
}

/// Empty tagged-fields section (dreads never emits tagged fields).
private void putTaggedFields(ref ByteBuffer o) @nogc nothrow
{
    putUvarint(o, 0);
}

/// Backpatch a compact array count that was reserved as a FIXED-width 5-byte
/// uvarint placeholder (see reserveCArrLen). Encodes count+1 into the 5 bytes at
/// off using continuation bits, so the width never changes regardless of value.
private void patchCArrLen(ref ByteBuffer o, size_t off, int count) @nogc nothrow
{
    auto d = o.data;
    if (off + 5 > d.length)
        return;
    ulong v = count < 0 ? 0 : cast(ulong) count + 1;
    foreach (k; 0 .. 4)
    {
        d[off + k] = cast(ubyte)((v & 0x7F) | 0x80);
        v >>= 7;
    }
    d[off + 4] = cast(ubyte)(v & 0x7F); // final byte, no continuation
}

/// Reserve a 5-byte fixed-width uvarint slot for a compact array count to be
/// backpatched later (when the count isn't known up front). Returns its offset.
private size_t reserveCArrLen(ref ByteBuffer o) @nogc nothrow
{
    immutable off = o.length;
    foreach (_; 0 .. 5)
        o.appendByte(0x80); // placeholder continuation bytes; patched later
    return off;
}

private struct Rd
{
    const(ubyte)[] p;
    size_t i;
    bool ok = true;

    byte i8() @nogc nothrow
    {
        if (i + 1 > p.length)
        {
            ok = false;
            return 0;
        }
        return cast(byte) p[i++];
    }

    short i16() @nogc nothrow
    {
        if (i + 2 > p.length)
        {
            ok = false;
            return 0;
        }
        const b = p[i .. i + 2];
        auto v = cast(short)((b[0] << 8) | b[1]);
        i += 2;
        return v;
    }

    int i32() @nogc nothrow
    {
        if (i + 4 > p.length)
        {
            ok = false;
            return 0;
        }
        const b = p[i .. i + 4];
        int v = (cast(int) b[0] << 24) | (cast(int) b[1] << 16) | (cast(int) b[2] << 8) | b[3];
        i += 4;
        return v;
    }

    long i64() @nogc nothrow
    {
        long hi = i32();
        return (hi << 32) | (cast(long) i32() & 0xFFFF_FFFF);
    }

    const(char)[] str() @nogc nothrow
    {
        immutable n = i16();
        if (n < 0)
            return null; // nullable string
        if (!ok || i + n > p.length)
        {
            ok = false;
            return null;
        }
        auto s = cast(const(char)[]) p[i .. i + n];
        i += n;
        return s;
    }

    const(ubyte)[] bytesI32() @nogc nothrow
    {
        immutable n = i32();
        if (n < 0)
            return null;
        if (!ok || i + n > p.length)
        {
            ok = false;
            return null;
        }
        auto b = p[i .. i + n];
        i += n;
        return b;
    }

    // --- flexible-dialect readers ---

    /// Unsigned LEB128 varint, capped at 5 bytes (32-bit values on the wire).
    uint uvarint() @nogc nothrow
    {
        uint v = 0;
        int shift = 0;
        foreach (_; 0 .. 5)
        {
            if (i >= p.length)
            {
                ok = false;
                return 0;
            }
            immutable b = p[i++];
            // 5th byte (shift==28) carries only the top 4 bits of a 32-bit
            // value. Anything above 0x0F would shift PAST the uint width and
            // silently WRAP to zero (e.g. 0x10<<28 == 0), turning a malformed
            // varint into an apparently valid length/count. REJECT, never clamp.
            if (shift == 28 && (b & 0x7F) > 0x0F)
            {
                ok = false; // overflows 32 bits: malformed
                return 0;
            }
            v |= (cast(uint)(b & 0x7F)) << shift;
            if ((b & 0x80) == 0)
                return v;
            shift += 7;
        }
        ok = false; // overlong
        return 0;
    }

    /// Compact string: uvarint(length+1); 0 = null.
    const(char)[] cstr() @nogc nothrow
    {
        immutable n = uvarint();
        if (!ok || n == 0)
            return null;
        immutable len = n - 1;
        if (i + len > p.length)
        {
            ok = false;
            return null;
        }
        auto s = cast(const(char)[]) p[i .. i + len];
        i += len;
        return s;
    }

    /// Compact bytes: uvarint(length+1); 0 = null.
    const(ubyte)[] cbytes() @nogc nothrow
    {
        immutable n = uvarint();
        if (!ok || n == 0)
            return null;
        immutable len = n - 1;
        if (i + len > p.length)
        {
            ok = false;
            return null;
        }
        auto b = p[i .. i + len];
        i += len;
        return b;
    }

    /// Compact array length: uvarint(count+1) -> count, or -1 for a null array.
    int carrlen() @nogc nothrow
    {
        immutable n = uvarint();
        if (!ok)
            return 0;
        return n == 0 ? -1 : cast(int)(n - 1);
    }

    /// Skip a tagged-fields section: uvarint count, then each {tag uvarint, size
    /// uvarint, size bytes}. dreads understands no tags, so it skips them all.
    void skipTaggedFields() @nogc nothrow
    {
        immutable cnt = uvarint();
        if (!ok)
            return;
        foreach (_; 0 .. cnt)
        {
            if (!ok)
                return;
            cast(void) uvarint(); // tag
            immutable sz = uvarint();
            if (!ok || i + sz > p.length)
            {
                ok = false;
                return;
            }
            i += sz;
        }
    }
}

/// Valid topic name for the flat keyspace key kafka.t.<topic>.<p>: non-empty,
/// bounded, and no '.'/control bytes that would make (topic="a.5",p=0) and
/// (topic="a",p=5) collide on the same list key.
private bool validTopic(scope const(char)[] t) @nogc nothrow pure
{
    // Kafka's real rule: 1..249 chars from [a-zA-Z0-9._-], and not "." / "..".
    // The old rule rejected legal DOTTED topics (my.topic.name) and accepted
    // illegal specials ($#!) — librdkafka 0057 expects INVALID_TOPIC for those.
    // Dots are safe in the flat key kafka.t.<topic>.<p>: keys are constructed,
    // never split back.
    if (t.length == 0 || t.length > 249 || t.length > KAFKA_MAX_TOPIC)
        return false;
    if (t == "." || t == "..")
        return false;
    foreach (ch; t)
    {
        immutable ok = (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')
            || (ch >= '0' && ch <= '9') || ch == '.' || ch == '_' || ch == '-';
        if (!ok)
            return false;
    }
    return true;
}

/// Topic registry backing all-topics Metadata: topics auto-exist statelessly,
/// but LISTING them needs state — a keyspace set (`kafka.topics`, in the
/// kafka-db) written on the FIRST produce per shard (TLS-deduped, so the hot
/// path pays one AA probe). Keyspace-backed = AOF-persisted + cross-shard via
/// the data plane, no new broadcast op.
// --- which topics there are -------------------------------------------------

private shared ulong gTopicChanges;

private void topicsChanged() nothrow { atomicOp!"+="(gTopicChanges, 1); }

/// Another number: what a thread knew of the topics may be wrong.
private ulong topicsAt() nothrow @trusted
{
    return atomicLoad(gTopicChanges) + (gTxnTerm is null ? 0 : gTxnTerm() << 40);
}

private struct TopicSize
{
    int parts;
    ulong topics;
}

private TopicSize[string] tTopicSizes;

/// Is there this partition? (One of a topic that an old client made is known by what it holds.)
private bool topicHas(scope const(char)[] topic, int part) nothrow @trusted
{
    if (part < 0)
        return false;
    immutable now = topicsAt();
    if (auto k = cast(string) topic in tTopicSizes)
        if (k.topics == now && part < k.parts)
            return true;
    if (!validTopic(topic))
        return false;
    string t = topic.idup; // (what follows waits)
    int n = registeredTopicPartitions(t);
    if (n < 0)
    {
        size_t probes;
        n = topicPartitionCount(t, probes);
        if (n <= 0)
            return false;
        registerTopic(t, n > KAFKA_PARTITIONS ? n : KAFKA_PARTITIONS, true);
        n = n > KAFKA_PARTITIONS ? n : KAFKA_PARTITIONS;
    }
    if (tTopicSizes.length >= 8192)
        tTopicSizes = null;
    tTopicSizes[t] = TopicSize(n, now);
    return part < n;
}

/// <family><topic>.<p>
private void partitionKey(string family, scope const(char)[] topic, int part, ref ByteBuffer o) @nogc nothrow
{
    o.clear();
    o.append(family);
    o.append(topic);
    char[12] nb = void;
    size_t i = nb.length;
    uint n = part < 0 ? -part : part;
    do
        nb[--i] = cast(char)('0' + n % 10);
    while ((n /= 10) != 0);
    if (part < 0)
        nb[--i] = '-';
    nb[--i] = '.';
    o.append(nb[i .. $]);
}

// partition key: kafka.t.<topic>.<p>
private void partKey(scope const(char)[] topic, int part, ref ByteBuffer o) @nogc nothrow
{
    partitionKey("kafka.t.", topic, part, o);
}

// data-plane wrappers -------------------------------------------------------

/// RPUSH a BATCH of stored records in one data-plane call (RPUSH is variadic
/// and atomic on the owner): returns the new length — base offset of the
/// batch = length - count. One exec per produce request instead of one per
/// message (the per-message path measured ~1.8µs each = the whole bottleneck).
private long pushRecords(scope const(char)[] key, scope const(char)[][] blobs) nothrow
{
    static ByteBuffer rb; // TLS
    if (gKafkaExec is null || blobs.length == 0)
        return -1;
    static const(char)[][] argv; // TLS scratch
    if (argv.length < blobs.length + 2)
        argv.length = blobs.length + 2;
    argv[0] = "rpush";
    argv[1] = key;
    foreach (i, ref a; argv[2 .. 2 + blobs.length])
        a = blobs[i];
    gKafkaExec(argv[0 .. blobs.length + 2], rb);
    if (argv.length > 65536)
        argv = null; // don't pin a huge scratch array after one big request
    auto d = rb.data;
    if (d.length < 2 || d[0] != ':')
        return -1;
    long v = 0;
    size_t i = 1;
    while (i < d.length && d[i] >= '0' && d[i] <= '9')
    {
        v = v * 10 + (d[i] - '0');
        i++;
    }
    return v;
}

/// Direct owner-shard fetch fast path (installed by dreads.server): calls
/// `sink(blob)` per stored record, walking the packed list segment in cache
/// order — no synthesized RESP, no LRANGE reply parse. The sink returns non-zero
/// to stop early (budget filled) and does the offset-prefixing + wire encoding
/// (v1 verbatim/down-convert or v2 batch) so the format stays in kafka.d.
/// Returns records visited, or -1 when this thread doesn't own the key (caller
/// falls back to the LRANGE data-plane path).
public __gshared int function(scope const(char)[] key, long from, int maxN,
        scope int delegate(scope const(ubyte)[] blob) @nogc nothrow sink) nothrow gKafkaFetchRaw;
/// Runs `fn` with the partition of `key` held, where gKafkaFetchRaw gives what is in the list itself (threads policy: it may be
/// written by others as soon as it is let go). Nothing in `fn` may wait. False: it is another shard's.
public __gshared bool function(scope const(char)[] key, scope void delegate() nothrow fn) nothrow gKafkaHold;
/// Direct owner-shard list length; -1 = not owner (fall back to LLEN).
public __gshared long function(scope const(char)[] key) nothrow gKafkaLenRaw;

private long partLen(scope const(char)[] key) nothrow
{
    static ByteBuffer rb2; // TLS
    if (gKafkaExec is null)
        return 0;
    const(char)[][2] a = ["llen", key];
    gKafkaExec(a[], rb2);
    auto d = rb2.data;
    if (d.length < 2 || d[0] != ':')
        return 0;
    long v = 0;
    size_t i = 1;
    while (i < d.length && d[i] >= '0' && d[i] <= '9')
    {
        v = v * 10 + (d[i] - '0');
        i++;
    }
    return v;
}

// --- where a partition begins: how many messages were thrown away ----------
// The string `kafka.tb.{<the partition's key>}`: it is where the partition is, and is changed together with it, in one step. While
// nothing was ever thrown away (gKafkaTruncEpoch is 0) nobody looks for it.
public shared ulong gKafkaTruncEpoch;

// Who stores while it is 0 takes it that the partition begins at 0 until that is done: the first time that something is to go
// waits for these. Each thread counts its own, in a cache line of its own.
private struct Storing
{
    align(64) shared int n;
}

private __gshared Storing[64] gStoring;
private shared bool gNoneBegan0; /// there are none any more, and there will be none

private struct FromZero
{
    private Storing* mine;

    @disable this(this);

    /// Is it so? (Until this goes.)
    bool begin() nothrow @nogc @trusted
    {
        static ubyte slot; // TLS
        static shared uint threads;
        if (atomicLoad(gKafkaTruncEpoch))
            return false;
        if (slot == 0)
            slot = cast(ubyte)(1 + (atomicOp!"+="(threads, 1) - 1) % gStoring.length);
        mine = &gStoring[slot - 1];
        atomicOp!"+="(mine.n, 1);
        if (atomicLoad(gKafkaTruncEpoch) == 0) // (again: now who throws away waits for this one, or is seen here)
            return true;
        end();
        return false;
    }

    private void end() nothrow @nogc @trusted
    {
        if (mine !is null)
            atomicOp!"-="(mine.n, 1);
        mine = null;
    }

    ~this() nothrow @nogc { end(); }
}

/// (the epoch is not 0 any more) False: they take too long.
private bool noneFromZero() nothrow @trusted
{
    import vibe.core.core : sleep;
    import core.time : msecs;

    if (atomicLoad(gNoneBegan0))
        return true;
    foreach (ref x; gStoring)
        for (int turns; atomicLoad(x.n) != 0; turns++)
        {
            if (turns == 10_000)
                return false;
            try
                sleep(1.msecs);
            catch (Exception)
                return false;
        }
    atomicStore(gNoneBegan0, true);
    return true;
}

/// (at the partition's home) The number of its first message.
public __gshared long function(scope const(char)[] baseKey) nothrow gKafkaNumberRaw;
/// Throws away the first `drop` messages of `key`, and its first one is the number `base` then; in one step, for the log too.
public __gshared bool function(scope const(char)[] key, scope const(char)[] baseKey, long drop, long base) nothrow gKafkaCut;

/// Runs `fn`, which writes, as one step at the home of the partition `key`, if that is here; false if it is not.
public __gshared bool function(scope const(char)[] key, scope void delegate() nothrow fn) nothrow gKafkaStep;
/// (raft) These commands as one entry of the log; `reply`: an array of their answers. Null without raft.
public __gshared bool function(scope const(char)[][][] commands, ref ByteBuffer reply) nothrow gKafkaUnit;

private void baseKeyOf(scope const(char)[] partition, ref ByteBuffer o) @nogc nothrow
{
    o.clear();
    o.append("kafka.tb.{");
    o.append(partition);
    o.append("}");
}

private void baseKey(scope const(char)[] topic, int part, ref ByteBuffer o) @nogc nothrow
{
    partitionKey("kafka.tb.{kafka.t.", topic, part, o);
    o.append("}");
}

/// (at home, and with it held) How many of its messages were thrown away since it began at the number `base`.
private long goneSince(scope const(char)[] key, long base) nothrow
{
    if (atomicLoad(gKafkaTruncEpoch) == 0)
        return 0; // (who throws something away says so first)
    return baseHere(key) - base;
}

private long baseHere(scope const(char)[] key) nothrow
{
    ByteBuffer b;
    baseKeyOf(key, b);
    return gKafkaNumberRaw(cast(const(char)[]) b.data);
}

/// Where a partition begins, and, the same moment, how many messages it has. `hops`: one more each time another shard was asked.
private long extent(scope const(char)[] key, out long length, ref size_t hops) nothrow
{
    import dreads.kafkagroup : KGOP_EXTENT;

    if (atomicLoad(gKafkaTruncEpoch) == 0)
    {
        length = gKafkaLenRaw(key);
        if (length < 0)
        {
            hops++;
            length = partLen(key);
        }
        if (atomicLoad(gKafkaTruncEpoch) == 0)
            return 0;
    }
    long base;
    if (gKafkaHold(key, () nothrow { base = baseHere(key); length = gKafkaLenRaw(key); }))
        return base;
    hops++;
    ByteBuffer req, rep;
    req.appendByte(cast(char) KGOP_EXTENT);
    putStr(req, key);
    gKafkaGroupHop(key, cast(const(ubyte)[]) req.data, rep);
    Rd r = Rd(cast(const(ubyte)[]) rep.data);
    base = r.i64();
    length = r.i64();
    return base;
}

package void extentApply(scope const(char)[] key, ref ByteBuffer o) nothrow
{
    putI64(o, baseHere(key));
    putI64(o, gKafkaLenRaw(key));
}

/// The number of a partition's first message.
private long partBase(scope const(char)[] topic, int part) nothrow
{
    if (atomicLoad(gKafkaTruncEpoch) == 0)
        return 0;
    ByteBuffer k;
    partKey(topic, part, k);
    long n;
    size_t hops;
    return extent(cast(const(char)[]) k.data, n, hops);
}

/// The messages of a partition wherever it is, from the index `from` on: `most` and `budget` bytes at most, and, if `one`, always
/// that. How many. The index is that of when it began at the number `base` (-1: of now); none if what was there is gone.
private int copiedRecords(scope const(char)[] key, long from, int most, size_t budget, bool one, long base, ref ByteBuffer rep,
        scope void delegate(return scope const(ubyte)[]) nothrow sink) nothrow @trusted
{
    import dreads.kafkagroup : KGOP_READ;

    ByteBuffer req;
    req.appendByte(cast(char) KGOP_READ);
    putStr(req, key);
    putI64(req, from);
    putI32(req, most);
    putI32(req, cast(int) budget);
    req.appendByte(one);
    putI64(req, base);
    gKafkaGroupHop(key, cast(const(ubyte)[]) req.data, rep);
    auto d = cast(const(ubyte)[]) rep.data;
    size_t i = 2;
    int n;
    for (; i + 4 <= d.length && n < most; n++)
    {
        immutable size_t len = d[i] << 24 | d[i + 1] << 16 | d[i + 2] << 8 | d[i + 3];
        if (i + 4 + len > d.length)
            break;
        sink(d[i + 4 .. i + 4 + len]);
        i += 4 + len;
    }
    return n;
}

/// ListOffsets by time. At the partition's home, a piece at a time: from the index `from` on, the first message of the time `at` or
/// later (`at` = long.max: the latest of all). To `o`: where to go on (-1: that was all), which message (-1: none), its time.
package void timesApply(scope const(char)[] key, long from, long at, ref ByteBuffer o) nothrow @trusted
{
    enum PIECE = 8192;
    long found = -1, when = long.min, i = from;
    immutable got = gKafkaFetchRaw(key, from, PIECE, (scope const(ubyte)[] blob) @nogc nothrow {
        immutable here = i++;
        if (blob.length == 11 && blob[0] == 0xFE) // (the end of a transaction)
            return 0;
        auto rec = parseStoredRec(blob);
        if (!rec.ok || (at == long.max ? rec.ts <= when : rec.ts < at))
            return 0;
        found = here;
        when = rec.ts;
        return at != long.max;
    });
    putI16(o, 0);
    putI64(o, got < PIECE || (found >= 0 && at != long.max) ? -1 : from + PIECE);
    putI64(o, found);
    putI64(o, when);
}

/// How many messages `oldApply` looks at, and so how many go at once.
private enum OLD_PIECE = 8192;

/// What may go of a partition, at its home: from the index `from` on, those older than `before` (long.min: that does not matter),
/// and no more than `spare` bytes of them. To `o`: how many, of how many bytes, and whether there may be more.
package void oldApply(scope const(char)[] key, long from, long before, long spare, ref ByteBuffer o) nothrow
{
    long n, size, good, goodSize;
    gKafkaFetchRaw(key, from, OLD_PIECE, (scope const(ubyte)[] blob) @nogc nothrow {
        if (cast(long) blob.length > spare - size)
            return 1;
        bool untimed;
        if (before != long.min && !(blob.length == 11 && blob[0] == 0xFE)) // (the end of a transaction goes with what is before it)
        {
            auto rec = parseStoredRec(blob);
            if (rec.ok && rec.ts >= before)
                return 1;
            untimed = !rec.ok || rec.ts < 0; // (and one without a time with what is after it)
        }
        n++;
        size += blob.length;
        if (!untimed)
        {
            good = n;
            goodSize = size;
        }
        return 0;
    });
    putI16(o, 0);
    putI64(o, good);
    putI64(o, goodSize);
    o.appendByte(good == OLD_PIECE);
}

/// The index of the message (-1: none) and its time.
private long offsetForTime(scope const(char)[] key, long at, out long when) nothrow @trusted
{
    import dreads.kafkagroup : KGOP_TIMES;

    long found = -1, from;
    when = -1;
    ByteBuffer req, rep;
    while (from >= 0)
    {
        req.clear();
        req.appendByte(cast(char) KGOP_TIMES);
        putStr(req, key);
        putI64(req, from);
        putI64(req, at);
        gKafkaGroupHop(key, cast(const(ubyte)[]) req.data, rep);
        Rd r = Rd(cast(const(ubyte)[]) rep.data);
        cast(void) r.i16();
        from = r.i64();
        immutable one = r.i64(), time = r.i64();
        if (!r.ok)
            break;
        if (one >= 0 && (found < 0 || time > when))
        {
            found = one;
            when = time;
        }
        if (from >= 0)
        {
            import vibe.core.core : yield;

            try
                yield(); // (each piece is about 1 ms)
            catch (Exception)
                break;
        }
    }
    return found;
}

// ---------------------------------------------------------------------------
// serve loop

public void serveKafkaClient(TCPConnection tcp, bool tls = false) nothrow
{
    import dreads.tls : TlsLeg, legPump, legDrainInto, legSend;

    try
        tcp.tcpNoDelay = true;
    catch (Exception)
    {
    }
    TlsLeg* leg;
    if (tls)
    {
        leg = TlsLeg.create(true);
        if (leg is null)
            return;
    }
    scope (exit)
        if (leg !is null)
            leg.free();
    auto wlock = new TaskMutex;
    ByteBuffer inb;
    ByteBuffer outb;
    KafkaConnCtx ctx;
    try
    {
        auto at = tcp.remoteAddress.toAddressString();
        if (at.length <= ctx.hostBuf.length)
        {
            ctx.hostBuf[0 .. at.length] = at;
            ctx.hostLen = cast(ubyte) at.length;
        }
    }
    catch (Exception)
    {
    }
    // What was answered so far. False: nobody is there any more.
    bool flush() nothrow
    {
        try
        {
            import dreads.amqp : gAmqpAofFlush;

            if (gAmqpAofFlush !is null)
                gAmqpAofFlush(); // AOF durable before acks=1 reaches the producer
            wlock.lock();
            scope (exit)
                wlock.unlock();
            if (leg !is null)
            {
                if (!legSend(leg, tcp, cast(const(ubyte)[]) outb.data))
                    return false;
            }
            else
                tcp.write(outb.data);
        }
        catch (Exception)
            return false;
        outb.trim(KAFKA_BUF_KEEP); // a 64MB fetch/produce spike must not pin
        return true;
    }

    for (;;)
    {
        if (leg !is null)
        {
            // cipher in -> plaintext lands in inb; the frame loop is unchanged.
            // Single fiber: the handshake flush right after the pump is safe.
            if (!legPump(leg, tcp))
                return;
            legDrainInto(leg, inb);
            if (!legSend(leg, tcp, null))
                return;
        }
        else
        {
        bool alive;
        try
        {
            letOthers(&tcp);
            alive = tcp.waitForData();
        }
        catch (Exception)
            alive = false;
        if (!alive)
            return;
        ulong avail;
        try
            avail = tcp.leastSize;
        catch (Exception)
            return;
        if (avail == 0)
            return;
        auto space = inb.freeSpace(cast(size_t) avail);
        if (space.length < cast(size_t) avail)
            return; // OOM growing the input buffer: drop THIS client, not the broker
        try
            tcp.read(space[0 .. cast(size_t) avail]);
        catch (Exception)
            return;
        inb.grow(cast(size_t) avail);
        }

        size_t pos = 0;
        for (;;)
        {
            auto d = inb.data;
            if (d.length - pos < 4)
                break;
            immutable uint sz = (cast(uint) d[pos] << 24) | (cast(uint) d[pos + 1] << 16)
                | (cast(uint) d[pos + 2] << 8) | d[pos + 3];
            if (sz > 64 * 1024 * 1024)
                return; // insane frame
            if (d.length - pos < 4 + sz)
                break;
            tByteBufferOom = false; // clear any stale flag (leaked from another skin)
            tKafkaAdvPort = leg !is null && gKafkaTlsPort != 0 ? gKafkaTlsPort : gKafkaPort;
            if (ctx.saslRawMode && !ctx.authed)
            {
                // legacy SaslHandshake v0: this frame is a BARE SASL token
                // (no request header). Reply = [i32 len][server token] — the
                // empty frame for PLAIN, server-first/final for SCRAM rounds.
                static ByteBuffer rawTok; // TLS scratch, consumed right below
                rawTok.clear();
                if (!kafkaSaslStep(d[pos + 4 .. pos + 4 + sz], &ctx, rawTok))
                    return;
                putI32(outb, cast(int) rawTok.length);
                if (!rawTok.empty)
                    outb.append(rawTok.data);
                pos += 4 + sz;
                continue;
            }
            immutable before = outb.length;
            handleRequest(d[pos + 4 .. pos + 4 + sz], outb, &ctx);
            if (ctx.patience > 0 && !waitingFetch(d[pos + 4 .. pos + 4 + sz], outb, before, ctx, () nothrow => flush()))
                return;
            if (tByteBufferOom)
                return; // OOM building this reply: drop THIS client, not the broker
            pos += 4 + sz;
        }
        if (!outb.empty && !flush())
            return;
        inb.consume(pos);
        if (ctx.closeConn)
            return; // failed/required SASL: reply already flushed above
        if (inb.empty && inb.capacity > KAFKA_BUF_KEEP)
            inb.trim(KAFKA_BUF_KEEP);
    }
}

/// The fetch `req` found less than the client wants to be woken for, and it said how long it waits for more. Until there is enough,
/// or the time is over: its answer is at the end of `o`, from `at` on. False: the connection is gone.
private bool waitingFetch(scope const(ubyte)[] req, ref ByteBuffer o, size_t at, ref KafkaConnCtx ctx, scope bool delegate() nothrow flush) nothrow
{
    import core.time : MonoTime, msecs, seconds;
    import dreads.amqpdry : Dry;
    import dreads.config : gConfig;

    enum LONGEST = 60_000;
    immutable until = MonoTime.currTime + msecs(ctx.patience < LONGEST ? ctx.patience : LONGEST);
    auto dry = new Dry(ctx.awaited);
    ctx.waits = true;
    scope (exit)
    {
        ctx.waits = false;
        ctx.patience = 0;
        dry.end();
    }
    for (;;)
    {
        o.truncate(at);
        if (at && !flush())
            return false;
        at = o.length;
        dry.ask(gConfig.kafkaDb); // (then looked at again: what comes from here on is told)
        handleRequest(req, o, &ctx);
        immutable now = MonoTime.currTime;
        if (ctx.patience <= 0 || now >= until || ctx.closeConn)
            return true;
        dry.sleep(until - now < 1.seconds ? until - now : 1.seconds); // (a notice may be lost)
        if (ctx.some)
            kSleepMs(1); // (it wants more than one message: not each of them wakes it)
    }
}

private void handleRequest(scope const(ubyte)[] req, ref ByteBuffer o,
        KafkaConnCtx* ctx = null) nothrow @trusted
{
    Rd r = Rd(req);
    immutable apiKey = r.i16();
    immutable apiVer = r.i16();
    immutable corr = r.i32();
    tKafkaClientId = r.str(); // client_id (nullable) — a normal i16 string even in the
    tKafkaCtx = ctx; // enforcement principal (read into stack before any hop)
    // flexible request header v2, which then adds tagged fields:
    immutable flex = isFlexible(apiKey, apiVer);
    if (flex)
        r.skipTaggedFields(); // flexible request-header tagged fields
    if (!r.ok)
        return;

    // response: [i32 size][i32 correlation][payload]; size patched at the end
    immutable sizeAt = o.length;
    putI32(o, 0);
    putI32(o, corr);
    // Flexible response header v1 adds tagged fields after correlation_id — EXCEPT
    // ApiVersions, which always uses response header v0 (no tagged fields) so a
    // client can parse it before it knows the negotiated version.
    if (flex && apiKey != API_API_VERSIONS)
        putTaggedFields(o);
    immutable bodyAt = o.length;

    // A version beyond what we parse has a shifted layout; parsing it at the
    // pinned dialect misreads counts (OOM) — reject with the error shell. (The
    // ApiVersions dance already tells honest clients our max.)
    if (apiKey != API_API_VERSIONS && apiVer > maxApiVer(apiKey))
    {
        putI16(o, E_UNSUPPORTED_VERSION);
        if (o.length >= sizeAt + 4) // skip the raw patch on OOM (see epilogue note)
        {
            auto de = cast(ubyte[]) o.data;
            immutable esz = o.length - sizeAt - 4;
            de[sizeAt] = cast(ubyte)(esz >> 24);
            de[sizeAt + 1] = cast(ubyte)(esz >> 16);
            de[sizeAt + 2] = cast(ubyte)(esz >> 8);
            de[sizeAt + 3] = cast(ubyte)(esz & 0xFF);
        }
        return;
    }

    // kafka-require-sasl: everything but the bootstrap trio must authenticate.
    // The bare error shell is length-bounded (the librdkafka lesson: clients
    // read size-first, a short body underflows without desyncing) and the
    // connection drops right after, like a real SASL listener.
    // (also where `default`, whose rights one that says nothing has, asks for a password)
    if (ctx !is null && !ctx.authed && (gKafkaRequireSasl || !aclAnonymous())
            && apiKey != API_API_VERSIONS && apiKey != API_SASL_HANDSHAKE
            && apiKey != API_SASL_AUTHENTICATE)
    {
        putI16(o, E_ILLEGAL_SASL_STATE);
        ctx.closeConn = true;
        goto epilogue;
    }

    switch (apiKey)
    {
    case API_SASL_HANDSHAKE:
        {
            auto mech = r.str();
            immutable isPlain = mech == "PLAIN";
            immutable isS256 = mech == "SCRAM-SHA-256";
            immutable isS512 = mech == "SCRAM-SHA-512";
            immutable known = r.ok && (isPlain || isS256 || isS512);
            putI16(o, known ? E_NONE : E_UNSUPPORTED_SASL_MECHANISM);
            putI32(o, 3); // enabled_mechanisms
            putStr(o, "PLAIN");
            putStr(o, "SCRAM-SHA-256");
            putStr(o, "SCRAM-SHA-512");
            if (known && ctx !is null)
            {
                ctx.saslHandshook = true;
                ctx.mechScram = isS256 || isS512;
                ctx.scram512 = isS512;
                ctx.scramStage = 0;
                if (apiVer == 0)
                    ctx.saslRawMode = true; // next frame(s) = bare tokens
            }
            break;
        }
    case API_SASL_AUTHENTICATE:
        {
            auto tok = r.bytesI32();
            if (ctx is null || !ctx.saslHandshook || !r.ok)
            {
                putI16(o, E_ILLEGAL_SASL_STATE);
                putI16(o, -1); // error_message null
                putI32(o, 0); // auth_bytes empty
                if (apiVer >= 1)
                    putI64(o, 0);
                if (ctx !is null)
                    ctx.closeConn = true;
                break;
            }
            static ByteBuffer rtok; // TLS scratch: consumed synchronously below
            rtok.clear();
            if (kafkaSaslStep(tok, ctx, rtok))
            {
                putI16(o, E_NONE);
                putI16(o, -1);
                putI32(o, cast(int) rtok.length); // server token (SCRAM rounds)
                if (!rtok.empty)
                    o.append(rtok.data);
                if (apiVer >= 1)
                    putI64(o, 0); // session_lifetime_ms: unlimited
            }
            else
            {
                putI16(o, E_SASL_AUTH_FAILED);
                putStr(o, "SASL authentication failed");
                putI32(o, 0);
                if (apiVer >= 1)
                    putI64(o, 0);
                ctx.closeConn = true; // the broker drops after a failed auth
            }
            break;
        }
    case API_API_VERSIONS:
        // reply v0 regardless; UNSUPPORTED_VERSION + the table lets clients
        // downgrade (the standard dance)
        putI16(o, apiVer == 0 ? E_NONE : E_UNSUPPORTED_VERSION);
        putI32(o, 33); // array count
        static void row(ref ByteBuffer o2, short k, short lo, short hi) @nogc nothrow
        {
            putI16(o2, k);
            putI16(o2, lo);
            putI16(o2, hi);
        }

        row(o, API_PRODUCE, 0, 8);
        row(o, API_FETCH, 0, 11);
        row(o, API_LIST_OFFSETS, 0, 5);
        row(o, API_METADATA, 0, 9);
        row(o, API_API_VERSIONS, 0, 0);
        row(o, API_SASL_HANDSHAKE, 0, 1);
        row(o, API_SASL_AUTHENTICATE, 0, 1);
        row(o, API_OFFSET_COMMIT, 0, 7);
        row(o, API_OFFSET_FETCH, 0, 7);
        row(o, API_FIND_COORDINATOR, 0, 3);
        row(o, API_JOIN_GROUP, 0, 7);
        row(o, API_HEARTBEAT, 0, 4);
        row(o, API_LEAVE_GROUP, 0, 4);
        row(o, API_SYNC_GROUP, 0, 5);
        row(o, API_DESCRIBE_CONFIGS, 0, 3);
        row(o, API_CREATE_TOPICS, 0, 4);
        row(o, API_CREATE_PARTITIONS, 0, 1);
        row(o, API_DELETE_TOPICS, 0, 1);
        row(o, API_INCREMENTAL_ALTER_CONFIGS, 0, 0);
        row(o, API_ALTER_CONFIGS, 0, 1);
        row(o, API_DESCRIBE_ACLS, 0, 1);
        row(o, API_CREATE_ACLS, 0, 1);
        row(o, API_DELETE_ACLS, 0, 1);
        row(o, API_DELETE_RECORDS, 0, 1);
        row(o, API_LIST_GROUPS, 0, 4);
        row(o, API_DELETE_GROUPS, 0, 1);
        row(o, API_OFFSET_DELETE, 0, 0);
        row(o, API_DESCRIBE_GROUPS, 0, 4);
        row(o, API_INIT_PRODUCER_ID, 0, 3);
        row(o, API_ADD_PARTITIONS_TO_TXN, 0, 2);
        row(o, API_ADD_OFFSETS_TO_TXN, 0, 2);
        row(o, API_END_TXN, 0, 2);
        row(o, API_TXN_OFFSET_COMMIT, 0, 3);
        break;

    case API_METADATA:
        handleMetadata(r, apiVer, o);
        break;

    case API_PRODUCE:
        if (handleProduce(r, apiVer, o))
        {
            o.truncate(sizeAt); // acks=0: consume the request, send nothing
            return;
        }
        break;

    case API_FETCH:
        handleFetch(r, apiVer, o);
        break;

    case API_LIST_OFFSETS:
        handleListOffsets(r, apiVer, o);
        break;

    case API_FIND_COORDINATOR:
        handleFindCoordinator(r, apiVer, o);
        break;

    case API_JOIN_GROUP:
        handleJoinGroup(r, apiVer, o);
        break;

    case API_SYNC_GROUP:
        handleSyncGroup(r, apiVer, o);
        break;

    case API_LEAVE_GROUP:
        handleLeaveGroup(r, apiVer, o);
        break;

    case API_OFFSET_FETCH:
        handleOffsetFetch(r, apiVer, o);
        break;

    case API_HEARTBEAT:
        handleHeartbeat(r, apiVer, o);
        break;

    case API_OFFSET_COMMIT:
        handleOffsetCommit(r, apiVer, o);
        break;

    case API_DESCRIBE_CONFIGS:
        handleDescribeConfigs(r, apiVer, o);
        break;

    case API_CREATE_TOPICS:
        handleCreateTopics(r, apiVer, o);
        break;

    case API_CREATE_PARTITIONS:
        handleCreatePartitions(r, apiVer, o);
        break;

    case API_DELETE_TOPICS:
        handleDeleteTopics(r, apiVer, o);
        break;

    case API_INCREMENTAL_ALTER_CONFIGS:
        handleAlterConfigs(r, true, o);
        break;

    case API_ALTER_CONFIGS:
        handleAlterConfigs(r, false, o);
        break;

    case API_DESCRIBE_ACLS:
        handleDescribeAcls(r, apiVer, o);
        break;

    case API_CREATE_ACLS:
        handleCreateAcls(r, apiVer, o);
        break;

    case API_DELETE_ACLS:
        handleDeleteAcls(r, apiVer, o);
        break;

    case API_DELETE_RECORDS:
        handleDeleteRecords(r, apiVer, o);
        break;

    case API_LIST_GROUPS:
        handleListGroups(r, apiVer, o);
        break;

    case API_DELETE_GROUPS:
        handleDeleteGroups(r, apiVer, o);
        break;

    case API_OFFSET_DELETE:
        handleOffsetDelete(r, apiVer, o);
        break;

    case API_DESCRIBE_GROUPS:
        handleDescribeGroups(r, apiVer, o);
        break;

    case API_INIT_PRODUCER_ID:
        handleInitProducerId(r, apiVer, o);
        break;

    case API_ADD_PARTITIONS_TO_TXN:
        handleAddPartitionsToTxn(r, apiVer, o);
        break;

    case API_ADD_OFFSETS_TO_TXN:
        handleAddOffsetsToTxn(r, apiVer, o);
        break;

    case API_END_TXN:
        handleEndTxn(r, apiVer, o);
        break;

    case API_TXN_OFFSET_COMMIT:
        handleTxnOffsetCommit(r, apiVer, o);
        break;

    default:
        // unknown api: minimal error shell (correlation already written).
        // Clients that see our ApiVersions table never send these.
        putI16(o, E_UNSUPPORTED_VERSION);
        break;
    }

epilogue:
    // patch the size — but only if the 4 reserved length bytes were actually
    // written. If the reserving putI32(o,0) above hit OOM (tByteBufferOom: the
    // append no-ops and o.length stays at sizeAt), the buffer may have no space
    // at [sizeAt..sizeAt+4], so this raw patch would be a 4-byte OOB write past
    // the allocation under -release (heap corruption -> broker crash). Skip it;
    // serveKafkaClient sees tByteBufferOom and drops THIS client (F2 semantics).
    if (o.length >= sizeAt + 4)
    {
        auto d2 = cast(ubyte[]) o.data;
        immutable size = o.length - sizeAt - 4;
        d2[sizeAt] = cast(ubyte)(size >> 24);
        d2[sizeAt + 1] = cast(ubyte)(size >> 16);
        d2[sizeAt + 2] = cast(ubyte)(size >> 8);
        d2[sizeAt + 3] = cast(ubyte)(size & 0xFF);
    }
    cast(void) bodyAt;
}

// Advertised identity (set by server.d at listener setup)
public shared ulong gKafkaProduced; // records stored via Produce (dashboard)
public shared ulong gKafkaFetched;  // records served via Fetch (dashboard)
public __gshared const(char)[] gKafkaHost = "127.0.0.1";
public __gshared ushort gKafkaPort = 9092;
/// Advertise one broker per shard (node_id = shard, port = base + shard) and
/// name each partition's OWNING shard as its leader.
///
/// A Kafka client is partition-aware by design: it reads Metadata, learns which
/// broker leads each partition, and sends that partition's data straight there.
/// Advertising a single broker throws that away — every client lands on an
/// arbitrary shard (SO_REUSEPORT round-robin, which is the right answer for a
/// client that cannot route) and the broker then pays a cross-shard hop for
/// every partition it does not own. Measured: Kafka produce is FLAT across
/// shard counts (s1 3.15M, s4 3.03M, s8 3.25M records/sec with three
/// producers), because extra shards only add hops.
///
/// With this on, the routing happens where Kafka intended it — in the client —
/// and a shard only ever touches its own partitions.
///
/// PORTS: the configured kafka-port stays the shared bootstrap listener (every
/// shard accepts on it via SO_REUSEPORT, which is the right behaviour for a
/// client that cannot route). Shard i ALSO gets a dedicated kafka-port + 1 + i,
/// and that is what Metadata advertises for node i. Using base + i instead
/// would put node 0 back on the shared port, where a third of the traffic would
/// land on the wrong thread and hop anyway.
public __gshared bool gKafkaShardPorts = false;

/// The shard that owns a partition's log: the slot owner of its list key, which
/// is what the produce/fetch path would otherwise hop to.
private uint kafkaPartOwner(scope const(char)[] topic, int part) nothrow @trusted
{
    import dreads.shard : shardOfSlot, sharded;
    import dreads.slots : keyToSlot;

    if (!sharded())
        return 0;
    // consumed immediately, no yield between build and use
    static ByteBuffer ownK;
    partKey(topic, part, ownK);
    return shardOfSlot(keyToSlot(cast(const(char)[]) ownK.data));
}

/// Number of brokers to advertise: one per shard when the client can route.
private uint kafkaBrokerCount() @nogc nothrow @trusted
{
    import dreads.shard : gShardCount;

    return gKafkaShardPorts && gShardCount > 1 ? gShardCount : 1;
}
public __gshared ushort gKafkaTlsPort = 0; // the TLS listener (advertised to TLS conns)

// Which port THIS connection should see in Metadata/FindCoordinator broker
// entries: a client that connected over TLS must be pointed back at the TLS
// listener, or its next (re)connect handshakes plaintext and times out. Set
// per REQUEST (before handleRequest) — a fiber switch mid-response cannot
// clobber it because the advertise happens before any yield in the handlers,
// but keep it per-request anyway (cheap, and immune to handler reordering).
private ushort tKafkaAdvPort;

/// Require SASL authentication before any data/admin API (config
/// kafka-require-sasl). Off by default: SASL stays available but optional —
/// the legacy accept-any gate below mirrors every other skin.
public __gshared bool gKafkaRequireSasl = false;

/// Per-connection auth state, owned by the serve loop's frame and threaded
/// into handleRequest (SASL is the only conn-stateful surface in the skin).
public struct KafkaConnCtx
{
    const(void)* user; // AclUser* of the authenticated principal (null = anon)
    char[64] principalBuf = void;
    ubyte principalLen;
    ubyte hostLen;
    char[46] hostBuf = void; // the client's address, for the rules of access
    bool saslHandshook; // mechanism accepted
    bool saslRawMode; // handshake v0: the NEXT frame is a bare SASL token
    bool authed;
    bool closeConn; // fatal auth state: serve loop drops the connection
    // a fetch that found too little: how long it may wait for more (ms), and where (see waitingFetch)
    int patience;
    string[] awaited;
    bool some; // there was something
    bool waits; // (waitingFetch is at it)
    // SCRAM (RFC 5802) server state — verifier keys COPIED out of the AclUser
    // at client-first (the user could be deleted mid-handshake; no dangling)
    bool mechScram, scram512;
    ubyte scramStage; // 0 = await client-first, 1 = await client-final
    ubyte[64] scramStored = void, scramServer = void;
    char[128] nonceBuf = void; // combined client+server nonce
    ubyte nonceLen;
    char[256] cfbBuf = void; // client-first-bare (AuthMessage part 1)
    ushort cfbLen;
    char[192] sfBuf = void; // server-first (AuthMessage part 2)
    ushort sfLen;

    const(char)[] principal() const return scope @nogc nothrow
    {
        return principalLen ? principalBuf[0 .. principalLen] : "ANONYMOUS";
    }

    const(char)[] host() const return scope @nogc nothrow
    {
        return hostBuf[0 .. hostLen];
    }
}

/// SCRAM-SHA-256/512 server flow. Returns false = auth failed (drop). A true
/// return with !ctx.authed means "round accepted, more to come" (server-first
/// went out). Verifiers come from the ACL user (derived at `>password`).
private bool kafkaScramStep(scope const(ubyte)[] tok, KafkaConnCtx* ctx,
        ref ByteBuffer rtok) nothrow @trusted
{
    import dreads.acl : aclScram, aclUser;
    import dreads.tls : b64enc, b64dec, scramHmac, scramSha, tlsRandBytes;

    immutable dl = ctx.scram512 ? 64 : 32;
    auto sr = cast(const(char)[]) tok;
    if (ctx.scramStage == 0)
    {
        // client-first: gs2-header "n,," (or "y,,") + bare "n=user,r=cnonce"
        if (sr.length < 4 || (sr[0] != 'n' && sr[0] != 'y') || sr[1] != ',')
            return false;
        size_t c2 = sr.length;
        foreach (k; 2 .. sr.length)
            if (sr[k] == ',')
            {
                c2 = k;
                break;
            }
        if (c2 >= sr.length)
            return false;
        auto bare = sr[c2 + 1 .. $];
        if (bare.length >= 2 && bare[0] == 'm')
            return false; // mandatory extensions unsupported, per RFC
        const(char)[] user, cnonce;
        size_t st;
        foreach (k; 0 .. bare.length + 1)
        {
            if (k == bare.length || bare[k] == ',')
            {
                auto attr = bare[st .. k];
                if (attr.length >= 2 && attr[0] == 'n' && attr[1] == '=')
                    user = attr[2 .. $];
                else if (attr.length >= 2 && attr[0] == 'r' && attr[1] == '=')
                    cnonce = attr[2 .. $];
                st = k + 1;
            }
        }
        if (user.length == 0 || cnonce.length == 0 || cnonce.length > 96
                || bare.length > ctx.cfbBuf.length)
            return false;
        auto au = aclUser(user);
        const v = au is null || !au.enabled ? null : aclScram(au);
        if (v is null)
            return false; // SCRAM needs a real user with a stored verifier
        if (ctx.scram512)
        {
            ctx.scramStored[0 .. 64] = v.scram512Stored;
            ctx.scramServer[0 .. 64] = v.scram512Server;
        }
        else
        {
            ctx.scramStored[0 .. 32] = v.scram256Stored;
            ctx.scramServer[0 .. 32] = v.scram256Server;
        }
        if (user.length <= ctx.principalBuf.length)
        {
            ctx.principalBuf[0 .. user.length] = user;
            ctx.principalLen = cast(ubyte) user.length;
        }
        // combined nonce = cnonce + 24 chars of ours
        ubyte[18] rnd = void;
        if (!tlsRandBytes(rnd))
            return false;
        char[24] snb = void;
        auto sn = b64enc(rnd, snb);
        ctx.nonceBuf[0 .. cnonce.length] = cnonce;
        ctx.nonceBuf[cnonce.length .. cnonce.length + sn.length] = sn;
        ctx.nonceLen = cast(ubyte)(cnonce.length + sn.length);
        ctx.cfbBuf[0 .. bare.length] = bare;
        ctx.cfbLen = cast(ushort) bare.length;
        // server-first: r=<nonce>,s=<b64 salt>,i=<iter>
        char[32] sb = void;
        auto saltB = b64enc(v.scramSalt, sb);
        char[192] sf = void;
        size_t o;
        sf[o .. o + 2] = "r=";
        o += 2;
        sf[o .. o + ctx.nonceLen] = ctx.nonceBuf[0 .. ctx.nonceLen];
        o += ctx.nonceLen;
        sf[o .. o + 3] = ",s=";
        o += 3;
        sf[o .. o + saltB.length] = saltB;
        o += saltB.length;
        sf[o .. o + 3] = ",i=";
        o += 3;
        uint iv = v.scramIter;
        char[10] itmp = void;
        size_t il;
        do
        {
            itmp[il++] = cast(char)('0' + iv % 10);
            iv /= 10;
        }
        while (iv);
        foreach_reverse (k; 0 .. il)
            sf[o++] = itmp[k];
        ctx.sfBuf[0 .. o] = sf[0 .. o];
        ctx.sfLen = cast(ushort) o;
        rtok.append(sf[0 .. o]);
        ctx.scramStage = 1;
        return true;
    }
    // stage 1 — client-final: c=biws,r=<nonce>,p=<b64 proof>
    size_t pAt = sr.length;
    foreach_reverse (k; 0 .. sr.length >= 3 ? sr.length - 2 : 0)
        if (sr[k] == ',' && sr[k + 1] == 'p' && sr[k + 2] == '=')
        {
            pAt = k;
            break;
        }
    if (pAt >= sr.length)
        return false;
    auto cfwp = sr[0 .. pAt];
    auto proofB = sr[pAt + 3 .. $];
    // channel binding must be "biws" (base64 "n,,") and the nonce must match
    if (cfwp.length < 7 || cfwp[0 .. 7] != "c=biws,")
        return false;
    auto rAttr = cfwp[7 .. $];
    if (rAttr.length < 2 + ctx.nonceLen || rAttr[0 .. 2] != "r="
            || rAttr[2 .. 2 + ctx.nonceLen] != ctx.nonceBuf[0 .. ctx.nonceLen])
        return false;
    ubyte[64] proof = void;
    auto pf = b64dec(proofB, proof);
    if (pf is null || pf.length != dl)
        return false;
    // AuthMessage = client-first-bare , server-first , client-final-no-proof
    ubyte[704] am = void;
    size_t ao;
    am[ao .. ao + ctx.cfbLen] = cast(const(ubyte)[]) ctx.cfbBuf[0 .. ctx.cfbLen];
    ao += ctx.cfbLen;
    am[ao++] = ',';
    am[ao .. ao + ctx.sfLen] = cast(const(ubyte)[]) ctx.sfBuf[0 .. ctx.sfLen];
    ao += ctx.sfLen;
    am[ao++] = ',';
    if (ao + cfwp.length > am.length)
        return false;
    am[ao .. ao + cfwp.length] = cast(const(ubyte)[]) cfwp;
    ao += cfwp.length;
    ubyte[64] csig = void, ckey = void, hck = void;
    scramHmac(ctx.scram512, ctx.scramStored[0 .. dl], am[0 .. ao], csig[0 .. dl]);
    foreach (k; 0 .. dl)
        ckey[k] = pf[k] ^ csig[k];
    scramSha(ctx.scram512, ckey[0 .. dl], hck[0 .. dl]);
    if (hck[0 .. dl] != ctx.scramStored[0 .. dl])
        return false; // wrong password
    ubyte[64] ssig = void;
    scramHmac(ctx.scram512, ctx.scramServer[0 .. dl], am[0 .. ao], ssig[0 .. dl]);
    char[96] vb = void;
    auto v = b64enc(ssig[0 .. dl], vb);
    rtok.append("v=");
    rtok.append(v);
    ctx.authed = true;
    return true;
}

/// One SASL token exchange (any mechanism). True + !authed = more rounds.
private bool kafkaSaslStep(scope const(ubyte)[] tok, KafkaConnCtx* ctx,
        ref ByteBuffer rtok) nothrow @trusted
{
    if (ctx.mechScram)
        return kafkaScramStep(tok, ctx, rtok);
    return kafkaPlainCheck(tok, ctx); // PLAIN: empty reply token
}

/// PLAIN token: [authzid] NUL authcid NUL passwd — validated against the SAME
/// ACL users as RESP/AMQP/MQTT (one-ring auth; a10SaslCheck's exact gate:
/// only the seeded default user => legacy accept-any).
private bool kafkaPlainCheck(scope const(ubyte)[] tok, KafkaConnCtx* ctx) nothrow @trusted
{
    import dreads.acl : aclLogin, aclLoginNeeded, AclUser;

    auto sr = cast(const(char)[]) tok;
    size_t z1 = sr.length, z2 = sr.length;
    foreach (k, ch; sr)
        if (ch == '\0')
        {
            if (z1 == sr.length)
                z1 = k;
            else
            {
                z2 = k;
                break;
            }
        }
    const(char)[] auser, apass;
    if (z1 < sr.length && z2 < sr.length)
    {
        auser = sr[z1 + 1 .. z2];
        apass = sr[z2 + 1 .. $];
    }
    if (!aclLoginNeeded())
    {
        // legacy accept-any (no ACL users): the connection is UNAUTHENTICATED.
        // Do NOT record the client-claimed principal — otherwise an attacker
        // claiming a super-user name would be treated as that principal once
        // Kafka ACLs/super-users are configured (gKafkaAclActive>0).
        ctx.principalLen = 0; // principal() => "ANONYMOUS"
        ctx.authed = true;
        return true;
    }
    AclUser* au;
    if (!aclLogin(auser, apass, au))
        return false;
    ctx.user = au;
    if (auser.length && auser.length <= ctx.principalBuf.length)
    {
        ctx.principalBuf[0 .. auser.length] = auser;
        ctx.principalLen = cast(ubyte) auser.length;
    }
    ctx.authed = true;
    return true;
}
/// When true (default), any named topic auto-exists with KAFKA_PARTITIONS (the
/// stateless model — clients need no CreateTopics). When false, a topic exists
/// only once created (CreateTopics) or produced-into, and Metadata returns
/// UNKNOWN_TOPIC for the rest — which lets an inspector see a missing topic.
public __gshared bool gKafkaAutoCreate = true;
/// The current request's header client_id (slice of the request buffer —
/// valid for the request's lifetime; joins record it per member).
private const(char)[] tKafkaClientId;

/// Emit a JoinGroup ERROR response (classic or flex). MEMBER_ID_REQUIRED
/// carries the broker-assigned id the client must re-join with.
private void emitJoinErr(ref ByteBuffer o, short ver, bool flex, short err,
        scope const(char)[] mid) nothrow @trusted
{
    if (flex)
    {
        putI32(o, 0); // throttle_time_ms
        putI16(o, err);
        putI32(o, -1); // generation
        if (ver >= 7)
            putCStrNull(o, null, true); // protocol_type (v7+)
        if (ver >= 7)
            putCStrNull(o, null, true); // protocol_name nullable at v7
        else
            putCStr(o, ""); // v6: non-nullable compact string
        putCStr(o, ""); // leader
        putCStr(o, mid);
        putCArrLen(o, 0); // members
        putTaggedFields(o);
        return;
    }
    if (ver >= 2)
        putI32(o, 0); // throttle_time_ms
    putI16(o, err);
    putI32(o, -1); // generation
    putStr(o, ""); // protocol_name
    putStr(o, ""); // leader
    putStr(o, mid);
    putI32(o, 0); // members
}

/// Group-name registry backing ListGroups: hash `kafka.groups`, field =
/// group, value = protocol_type. Written on every join (cheap, joins are
/// rebalance-rare), removed by DeleteGroups.
private void registerGroupName(scope const(char)[] group, scope const(char)[] ptype) nothrow @trusted
{
    if (gKafkaExec is null || group.length == 0)
        return;
    static ByteBuffer rb;
    const(char)[][4] a = ["hset", "kafka.groups", group,
        ptype.length ? ptype : "consumer"];
    gKafkaExec(a[], rb);
}

private shared ulong gGroupDrops; // groups that were deleted

/// A group nobody has joined is one, too, once it has an offset: whoever commits outside of a generation
/// makes it known. (Once for each thread, until some group is deleted.)
private void registerSimpleGroup(scope const(char)[] group) nothrow @trusted
{
    static ulong[string] known; // TLS: group -> gGroupDrops then

    immutable drops = atomicLoad(gGroupDrops);
    if (auto at = cast(string) group in known)
        if (*at == drops)
            return;
    if (gKafkaExec is null || group.length == 0)
        return;
    ByteBuffer rb;
    string g = group.idup; // (what follows waits)
    const(char)[][4] a = ["hsetnx", "kafka.groups", g, ""];
    gKafkaExec(a[], rb);
    if (known.length >= 4096)
        known = null;
    known[g] = drops;
}

/// What a group is doing, as the coordinator numbers it.
private string groupState(int st) nothrow @nogc @safe
{
    return st == 1 ? "PreparingRebalance" : st == 2 ? "CompletingRebalance" : st == 3 ? "Stable" : "Empty";
}

private bool sameWord(scope const(char)[] a, scope const(char)[] b) @nogc nothrow pure @safe
{
    if (a.length != b.length)
        return false;
    foreach (i, ch; a)
        if (((ch ^ b[i]) & ~0x20) || (ch != b[i] && (ch | 0x20) - 'a' > 25u))
            return false;
    return true;
}

/// ListGroups (v0-v4; v4: only those in the given states, and the state of each). Who may not see the cluster is told
/// of the groups they may see.
private void handleListGroups(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    immutable flex = isFlexible(API_LIST_GROUPS, ver);
    uint states = 0; // a bit for each; those of names nobody has: bit 31
    if (ver >= 4)
        foreach (_; 0 .. r.carrlen())
        {
            if (!r.ok)
                break;
            const want = r.cstr();
            uint bit = 1u << 31;
            foreach (st; 0 .. 4)
                if (sameWord(want, groupState(st)))
                    bit = 1u << st;
            states |= bit;
        }
    immutable all = authorize(ctx, KRES_CLUSTER, "kafka-cluster", KOP_DESCRIBE);
    // (of this call alone: to ask for a state waits, and others run)
    ByteBuffer known, req, rep, list;
    int ng = 0;
    if (gKafkaExec !is null)
    {
        const(char)[][2] a = ["hgetall", "kafka.groups"];
        gKafkaExec(a[], known);
        size_t i = 0;
        const d = cast(const(char)[]) known.data;
        // the number after a `*` or `$`, and what follows the line
        long number(char kind)
        {
            if (i >= d.length || d[i] != kind)
                return -1;
            long n = 0;
            for (i++; i < d.length && d[i] >= '0' && d[i] <= '9'; i++)
                n = n * 10 + (d[i] - '0');
            i += 2;
            return n;
        }

        const(char)[] text()
        {
            immutable n = number('$');
            if (n < 0 || i + n + 2 > d.length)
            {
                i = d.length;
                return null;
            }
            i += n + 2;
            return d[i - n - 2 .. i - 2];
        }

        immutable cnt = number('*');
        for (long e = 0; e + 1 < cnt && i < d.length; e += 2)
        {
            const g = text(), type = text();
            if (g.length == 0 || !all && !authorize(ctx, KRES_GROUP, g, KOP_DESCRIBE))
                continue;
            int st = 0;
            if (ver >= 4)
            {
                req.clear();
                req.appendByte(cast(char) KGOP_DESCRIBE);
                putStr(req, g);
                if (kgOp(g, cast(const(ubyte)[]) req.data, rep))
                {
                    auto rr = Rd(cast(const(ubyte)[]) rep.data);
                    cast(void) rr.i16(); // (always NONE)
                    st = rr.i8();
                }
                if (states && !(states & 1u << (st & 3)))
                    continue;
            }
            if (flex)
            {
                putCStr(list, g);
                putCStr(list, type);
                if (ver >= 4)
                    putCStr(list, groupState(st));
                putUvarint(list, 0); // tags
            }
            else
            {
                putStr(list, g);
                putStr(list, type);
            }
            ng++;
        }
    }
    if (ver >= 1)
        putI32(o, 0); // throttle_time_ms
    putI16(o, E_NONE); // error_code
    if (flex)
        putUvarint(o, ng + 1);
    else
        putI32(o, ng);
    o.append(list.data);
    if (flex)
        putUvarint(o, 0); // tags
}

/// DeleteGroups (v0-v1): drop empty groups' coordinator state + registry
/// entry. Unknown = 69 (GROUP_ID_NOT_FOUND), live members = 68
/// (NON_EMPTY_GROUP).
private void handleDeleteGroups(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    immutable ngr = safeCount(r.i32());
    auto names = roomFor!(const(char)[])(r, ngr);
    size_t ng;
    foreach (_; 0 .. ngr)
    {
        if (!r.ok)
            break;
        auto g = r.str();
        if (ng < names.length && r.ok)
            names[ng++] = g;
    }
    auto errs = new short[ng];
    errs[] = 69;
    foreach (i; 0 .. ng)
    {
        if (names[i].length == 0)
            continue;
        if (names[i].length > 249) // Kafka group-id max: reject vs. truncating the key
        {
            errs[i] = 24; // INVALID_GROUP_ID
            continue;
        }
        if (!authorize(ctx, KRES_GROUP, names[i], KOP_DELETE))
        {
            errs[i] = E_GROUP_AUTH_FAILED; // per-group ACL denial (echoed below)
            continue;
        }
        atomicOp!"+="(gGroupDrops, 1);
        static ByteBuffer req, rep; // TLS: consumed synchronously per hop
        req.clear();
        req.appendByte(cast(char) KGOP_DROP);
        putStr(req, names[i]);
        if (kgOp(names[i], cast(const(ubyte)[]) req.data, rep))
        {
            Rd rr = Rd(cast(const(ubyte)[]) rep.data);
            errs[i] = rr.i16();
        }
        // dropped (or never had FSM state): a registered name with committed
        // offsets still deletes — clear the registry entry unless non-empty
        if (errs[i] == 69 && gKafkaExec !is null)
        {
            // known in the registry (joined at some point) but FSM-empty on
            // its owner: treat as deletable
            static ByteBuffer rb2;
            const(char)[][3] ha = ["hexists", "kafka.groups", names[i]];
            gKafkaExec(ha[], rb2);
            auto d = rb2.data;
            if (d.length >= 4 && d[0] == ':' && d[1] == '1')
                errs[i] = E_NONE;
        }
        if (errs[i] == E_NONE && gKafkaExec !is null)
        {
            static ByteBuffer rb3;
            const(char)[][3] a = ["hdel", "kafka.groups", names[i]];
            gKafkaExec(a[], rb3);
            // a deleted group loses its committed offsets too
            static ByteBuffer kb6, rb4;
            groupOffKey(names[i], kb6);
            char[9 + 256] gst = void;
            immutable gl = kb6.length <= gst.length ? kb6.length : gst.length;
            gst[0 .. gl] = cast(const(char)[]) kb6.data[0 .. gl];
            const(char)[][2] a2 = ["del", cast(const(char)[]) gst[0 .. gl]];
            gKafkaExec(a2[], rb4);
        }
    }
    putI32(o, 0); // throttle_time_ms
    putI32(o, cast(int) ng); // results
    foreach (i; 0 .. ng)
    {
        putStr(o, names[i]);
        putI16(o, errs[i]);
    }
}

/// OffsetDelete (v0, KIP-496): remove committed offsets for the named
/// partitions. Partitions of a topic the group's LIVE members still subscribe
/// to answer GROUP_SUBSCRIBED_TO_TOPIC(86). Response order is peculiar:
/// top-level error FIRST, then throttle, then topics.
private void handleOffsetDelete(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    import core.stdc.stdio : snprintf;

    auto group = r.str();
    if (!authorize(ctx, KRES_GROUP, group, KOP_DELETE))
    {
        putI16(o, E_GROUP_AUTH_FAILED); // top-level error_code
        putI32(o, 0); // throttle_time_ms
        putI32(o, 0); // zero topics
        return;
    }
    if (group.length > 249) // Kafka group-id max: reject vs. truncating the key
    {
        putI16(o, 24); // INVALID_GROUP_ID (top-level error_code)
        putI32(o, 0); // throttle_time_ms
        putI32(o, 0); // zero topics
        return;
    }
    immutable ntopics = safeCount(r.i32());
    putI16(o, E_NONE); // top-level error_code
    putI32(o, 0); // throttle_time_ms
    immutable tOff = o.length;
    putI32(o, ntopics);
    int et = 0;
    foreach (_; 0 .. ntopics)
    {
        if (!r.ok)
            break;
        auto topic = r.str();
        immutable nparts = safeCount(r.i32());
        if (!r.ok)
            break;
        putStr(o, topic);
        immutable pOff = o.length;
        putI32(o, nparts);
        et++;
        // live subscription check, once per topic (routed FSM op)
        bool subscribed = false;
        {
            static ByteBuffer req, rep; // TLS: consumed synchronously per hop
            req.clear();
            req.appendByte(cast(char) KGOP_SUBSCRIBED);
            putStr(req, group);
            putStr(req, topic);
            if (kgOp(group, cast(const(ubyte)[]) req.data, rep))
            {
                Rd rr = Rd(cast(const(ubyte)[]) rep.data);
                cast(void) rr.i16();
                subscribed = rr.i8() != 0;
            }
        }
        int ep = 0;
        foreach (_2; 0 .. nparts)
        {
            if (!r.ok)
                break;
            immutable part = r.i32();
            short perr = E_NONE;
            if (subscribed)
                perr = 86; // GROUP_SUBSCRIBED_TO_TOPIC
            else if (gKafkaExec !is null && validTopic(topic) && part >= 0)
            {
                static ByteBuffer keyb2, rb;
                groupOffKey(group, keyb2);
                char[9 + 256] gst = void;
                immutable gl = keyb2.length <= gst.length ? keyb2.length : gst.length;
                gst[0 .. gl] = cast(const(char)[]) keyb2.data[0 .. gl];
                auto gkey = cast(const(char)[]) gst[0 .. gl];
                char[KAFKA_MAX_TOPIC + 16] fb = void;
                auto field = partField(topic, part, fb);
                const(char)[][3] a = ["hdel", gkey, field];
                gKafkaExec(a[], rb);
                // the metadata sibling too
                char[KAFKA_MAX_TOPIC + 18] mfb = void;
                immutable fl = field.length + 2 <= mfb.length ? field.length : mfb.length - 2;
                mfb[0 .. fl] = field[0 .. fl];
                mfb[fl] = '#';
                mfb[fl + 1] = 'm';
                const(char)[][3] a2 = ["hdel", gkey,
                    cast(const(char)[]) mfb[0 .. fl + 2]];
                gKafkaExec(a2[], rb);
            }
            putI32(o, part);
            putI16(o, perr);
            ep++;
        }
        patchI32(o, pOff, ep);
    }
    patchI32(o, tOff, et);
}

/// Who waits for the others of its group: told by the group's home when there is something for it.
private struct Turn
{
    import dreads.amqpdry : Dry;

    private Dry dry;

    /// Until then, and 50 ms at most. At once the first time: what is told is told from here on.
    void wait(scope const(char)[] group) nothrow
    {
        import core.time : msecs;
        import dreads.config : gConfig;

        if (dry !is null)
            dry.sleep(50.msecs);
        else
        {
            ByteBuffer k;
            groupOffKey(group, k);
            dry = new Dry([(cast(const(char)[]) k.data).idup]);
        }
        dry.ask(gConfig.kafkaDb);
    }

    @disable this(this);

    ~this() nothrow
    {
        if (dry !is null)
            dry.end();
    }
}

/// Drive the join barrier for a parsed JoinGroup request: send KGOP_JOIN once,
/// then KGOP_JOIN_POLL each time it is told (see Turn) until the coordinator closes the
/// barrier (or the cap passes), then emit the wire response. Holding the
/// connection is spec-faithful: brokers process per-connection in order and a
/// JoinGroup can legitimately take up to the rebalance timeout.
private void joinLoop(ref ByteBuffer o, short ver, bool flex,
        scope const(char)[] group, ref ByteBuffer req, scope const(char)[] asked) nothrow @trusted
{
    static ByteBuffer rep; // TLS: parsed synchronously after each hop
    Turn turn;
    char[256] midBuf = void;
    size_t midLen = asked.length < midBuf.length ? asked.length : midBuf.length;
    midBuf[0 .. midLen] = asked[0 .. midLen];
    immutable deadline = kMonoMs() + 70_000; // rebalance cap + slack
    for (;;)
    {
        if (!kgOp(group, cast(const(ubyte)[]) req.data, rep))
        {
            emitJoinErr(o, ver, flex, KG_REBALANCE_IN_PROGRESS,
                    cast(const(char)[]) midBuf[0 .. midLen]);
            return;
        }
        Rd rr = Rd(cast(const(ubyte)[]) rep.data);
        immutable e = rr.i16();
        if (e == KG_WAIT)
        {
            auto m = rr.str();
            midLen = m.length <= midBuf.length ? m.length : midBuf.length;
            midBuf[0 .. midLen] = m[0 .. midLen];
            if (kMonoMs() >= deadline)
            {
                emitJoinErr(o, ver, flex, KG_REBALANCE_IN_PROGRESS,
                        cast(const(char)[]) midBuf[0 .. midLen]);
                return;
            }
            turn.wait(group);
            req.clear(); // TLS req may have been reused during the sleep: rebuild
            req.appendByte(cast(char) KGOP_JOIN_POLL);
            putStr(req, group);
            putStr(req, cast(const(char)[]) midBuf[0 .. midLen]);
            continue;
        }
        if (e == KG_MEMBER_ID_REQUIRED)
        {
            emitJoinErr(o, ver, flex, KG_MEMBER_ID_REQUIRED, rr.str());
            return;
        }
        if (e != KG_NONE)
        {
            emitJoinErr(o, ver, flex, e, cast(const(char)[]) midBuf[0 .. midLen]);
            return;
        }
        // ok: [str mid][i32 gen][u8 isLeader][str proto][str ptype][str leader]
        //     [i32 n]{[str mid][u8 giiNull][str gii][bytes meta]}*
        auto mid = rr.str();
        immutable gen = rr.i32();
        cast(void) rr.i8(); // isLeader (implied by leader field)
        auto proto = rr.str();
        auto ptype = rr.str();
        auto leader = rr.str();
        immutable nmembRaw = rr.i32();
        immutable nmemb = nmembRaw < 0 ? 0 : nmembRaw;
        if (flex)
        {
            putI32(o, 0); // throttle_time_ms
            putI16(o, E_NONE);
            putI32(o, gen);
            if (ver >= 7)
                putCStrNull(o, ptype, ptype is null); // protocol_type (v7+)
            putCStr(o, proto);
            putCStr(o, leader);
            putCStr(o, mid);
            putCArrLen(o, nmemb);
            foreach (_; 0 .. nmemb)
            {
                auto m2 = rr.str();
                immutable gN = rr.i8() != 0;
                auto g2 = rr.str();
                auto meta = rr.bytesI32();
                putCStr(o, m2);
                putCStrNull(o, g2, gN); // group_instance_id (v5+)
                putCBytes(o, meta, false);
                putTaggedFields(o); // member tagged fields
            }
            putTaggedFields(o); // response tagged fields
            return;
        }
        if (ver >= 2)
            putI32(o, 0); // throttle_time_ms
        putI16(o, E_NONE);
        putI32(o, gen);
        putStr(o, proto);
        putStr(o, leader);
        putStr(o, mid);
        putI32(o, nmemb);
        foreach (_; 0 .. nmemb)
        {
            auto m2 = rr.str();
            immutable gN = rr.i8() != 0;
            auto g2 = rr.str();
            auto meta = rr.bytesI32();
            putStr(o, m2);
            if (ver >= 5)
            {
                if (gN)
                    putI16(o, -1); // group_instance_id = null
                else
                    putStr(o, g2);
            }
            putBytesI32(o, meta, false);
        }
        return;
    }
}

/// Stage the fixed head of a KGOP_JOIN request from parsed fields; the caller
/// appends the [i32 nproto]{name,meta}* tail itself.
private int buildJoinReq(ref ByteBuffer req, scope const(char)[] group,
        scope const(char)[] memberId, scope const(char)[] gii, bool giiNull,
        int sessMs, int rebMs, bool v4plus, scope const(char)[] protocolType,
        scope const(char)[] clientId) nothrow @trusted
{
    req.clear();
    req.appendByte(cast(char) KGOP_JOIN);
    putStr(req, group);
    putStr(req, memberId);
    req.appendByte(giiNull ? 1 : 0);
    putStr(req, giiNull ? "" : gii);
    putI32(req, sessMs);
    putI32(req, rebMs);
    req.appendByte(v4plus ? 1 : 0);
    putStr(req, protocolType);
    putStr(req, clientId is null ? "" : clientId);
    return cast(int) req.length; // caller appends [i32 nproto]{...} itself
}

/// JoinGroup v6/v7 (flexible): real coordinator via dreads.kafkagroup.
private void handleJoinGroupFlex(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    auto clientId = tKafkaClientId; // stack-capture: per-request client-id, immune to sibling clobber
    auto group = r.cstr();
    immutable sessMs = r.i32();
    immutable rebMs = r.i32();
    auto memberId = r.cstr();
    auto gii = r.cstr(); // group_instance_id (nullable, v5+)
    auto protocolType = r.cstr();
    if (!authorize(ctx, KRES_GROUP, group, KOP_READ))
    {
        emitJoinErr(o, ver, true, E_GROUP_AUTH_FAILED, memberId);
        return;
    }
    immutable nprotoRaw = r.carrlen();
    immutable nproto = nprotoRaw < 0 ? 0 : safeCount(nprotoRaw);
    ByteBuffer req; // FIBER-LOCAL: registerGroupName below PARKS; a static req
    // would let a sibling JoinGroup rebuild it during the park, making us submit
    // the sibling's join payload (cross-connection). Owned by this fiber = safe.
    cast(void) buildJoinReq(req, group, memberId, gii, gii is null, sessMs,
            rebMs, true, protocolType is null ? "consumer" : protocolType, clientId);
    immutable npOff = req.length;
    putI32(req, 0);
    int np = 0;
    foreach (_; 0 .. nproto)
    {
        if (!r.ok)
            break;
        auto name = r.cstr();
        auto meta = r.cbytes();
        r.skipTaggedFields(); // per-protocol tagged fields
        if (!r.ok)
            break;
        if (np < 64)
        {
            putStr(req, name);
            putI32(req, cast(int)(meta is null ? 0 : meta.length));
            if (meta !is null)
                req.append(cast(const(char)[]) meta);
            np++;
        }
    }
    patchI32(req, npOff, np);
    if (!r.ok || np == 0 || group is null || group.length == 0)
    {
        emitJoinErr(o, ver, true, group.length ? KG_INCONSISTENT_PROTOCOL : E_INVALID_GROUP, memberId);
        return;
    }
    registerGroupName(group, protocolType is null ? "consumer" : protocolType);
    joinLoop(o, ver, true, group, req, memberId);
}

/// JoinGroup v0-v5 (classic): real coordinator via dreads.kafkagroup. v5 adds
/// group_instance_id to BOTH the request and the response members (the old
/// stub missed it — librdkafka v5 joins misparsed into a retry loop).
private void handleJoinGroup(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    auto clientId = tKafkaClientId; // stack-capture: per-request client-id, immune to sibling clobber
    if (isFlexible(API_JOIN_GROUP, ver)) // v6/v7 flexible
    {
        handleJoinGroupFlex(r, ver, o);
        return;
    }
    auto group = r.str();
    immutable sessMs = r.i32();
    immutable rebMs = ver >= 1 ? r.i32() : 60_000;
    auto memberId = r.str();
    const(char)[] gii = null;
    if (ver >= 5)
        gii = r.str(); // group_instance_id (nullable) — v5 classic
    auto protocolType = r.str();
    immutable nproto = safeCount(r.i32());
    if (!authorize(ctx, KRES_GROUP, group, KOP_READ))
    {
        emitJoinErr(o, ver, false, E_GROUP_AUTH_FAILED, memberId);
        return;
    }
    ByteBuffer req; // FIBER-LOCAL: registerGroupName below PARKS; a static req
    // would let a sibling JoinGroup rebuild it during the park, making us submit
    // the sibling's join payload (cross-connection). Owned by this fiber = safe.
    cast(void) buildJoinReq(req, group, memberId, gii, gii is null, sessMs,
            rebMs, ver >= 4, protocolType, clientId);
    immutable npOff = req.length;
    putI32(req, 0);
    int np = 0;
    foreach (_; 0 .. nproto)
    {
        if (!r.ok)
            break;
        auto name = r.str();
        auto meta = r.bytesI32();
        if (!r.ok)
            break;
        if (np < 64)
        {
            putStr(req, name);
            putI32(req, cast(int)(meta is null ? 0 : meta.length));
            if (meta !is null)
                req.append(cast(const(char)[]) meta);
            np++;
        }
    }
    patchI32(req, npOff, np);
    if (!r.ok || np == 0 || group.length == 0)
    {
        emitJoinErr(o, ver, false, group.length ? KG_INCONSISTENT_PROTOCOL : E_INVALID_GROUP, memberId);
        return;
    }
    registerGroupName(group, protocolType);
    joinLoop(o, ver, false, group, req, memberId);
}

private void kSleepMs(long ms) nothrow @trusted
{
    import vibe.core.core : sleep;
    import core.time : msecs;

    try
        sleep(msecs(ms));
    catch (Exception)
    {
    }
}

private long kMonoMs() @nogc nothrow @trusted
{
    import core.time : MonoTime;

    auto t = MonoTime.currTime;
    return t.ticks / (MonoTime.ticksPerSecond / 1000);
}

/// One group-coordinator op on the owner shard (routing key = the group's
/// offsets hash, so membership and offsets are co-owned). False = transport
/// failure — callers treat it as retryable (REBALANCE_IN_PROGRESS).
private bool kgOp(scope const(char)[] group, scope const(ubyte)[] req,
        ref ByteBuffer rep) nothrow @trusted
{
    if (gKafkaGroupHop is null)
        return false;
    static ByteBuffer keyb; // TLS: consumed before the hop's first yield
    groupOffKey(group, keyb);
    gKafkaGroupHop(cast(const(char)[]) keyb.data, req, rep);
    return rep.length >= 2;
}

// Consumer-group committed offsets live in a per-group hash `kafka.cg.<group>`,
// field `<topic>/<partition>` -> decimal offset, via the RESP executor (routed
// to the owning shard exactly like partition data).
private void groupOffKey(scope const(char)[] group, ref ByteBuffer keyb) nothrow @trusted
{
    keyb.clear();
    keyb.append("kafka.cg.");
    keyb.append(group);
}

private const(char)[] partField(scope const(char)[] topic, int part, ref char[KAFKA_MAX_TOPIC + 16] buf) nothrow @trusted
{
    import core.stdc.stdio : snprintf;

    size_t n = topic.length <= KAFKA_MAX_TOPIC ? topic.length : KAFKA_MAX_TOPIC;
    buf[0 .. n] = topic[0 .. n];
    immutable k = snprintf(buf.ptr + n, buf.length - n, "/%d", part);
    return cast(const(char)[]) buf[0 .. n + (k > 0 ? k : 0)];
}

/// HGET the committed offset for one partition, or -1 if none/unset.
private long fetchGroupOffset(scope const(char)[] group, scope const(char)[] topic, int part) nothrow @trusted
{
    if (gKafkaExec is null)
        return -1;
    static ByteBuffer keyb, rb;
    groupOffKey(group, keyb);
    char[KAFKA_MAX_TOPIC + 16] fb = void;
    auto field = partField(topic, part, fb);
    const(char)[][3] a = ["hget", cast(const(char)[]) keyb.data, field];
    gKafkaExec(a[], rb);
    auto d = rb.data;
    // RESP bulk: `$-1\r\n` (nil) or `$<len>\r\n<digits>\r\n`
    if (d.length < 4 || d[0] != '$')
        return -1;
    size_t i = 1;
    bool neg = d[i] == '-';
    if (neg)
        return -1; // nil
    long blen = 0;
    while (i < d.length && d[i] >= '0' && d[i] <= '9')
        blen = blen * 10 + (d[i++] - '0');
    if (i + 2 > d.length)
        return -1;
    i += 2; // skip \r\n
    long off = 0;
    size_t got = 0;
    while (i < d.length && d[i] >= '0' && d[i] <= '9' && got < blen)
    {
        off = off * 10 + (d[i++] - '0');
        got++;
    }
    return got ? off : -1;
}

/// HSET the committed offset for one partition.
private bool storeGroupOffset(scope const(char)[] group, scope const(char)[] topic, int part, long off) nothrow @trusted
{
    import core.stdc.stdio : snprintf;

    if (gKafkaExec is null)
        return false;
    static ByteBuffer keyb, rb;
    groupOffKey(group, keyb);
    char[KAFKA_MAX_TOPIC + 16] fb = void;
    auto field = partField(topic, part, fb);
    char[24] ob = void;
    immutable k = snprintf(ob.ptr, ob.length, "%lld", off);
    const(char)[][4] a = ["hset", cast(const(char)[]) keyb.data, field,
        cast(const(char)[]) ob[0 .. (k > 0 ? k : 0)]];
    gKafkaExec(a[], rb);
    return rb.length && rb.data[0] == ':';
}

/// Committed-offset METADATA lives beside the offset in the same group hash,
/// field `<topic>/<partition>#m` — a separate field so the existing offset
/// value format stays untouched (extend-only). Empty/absent metadata clears
/// the field; OffsetFetch answers null (-1) when the field is absent.
private void storeGroupMeta(scope const(char)[] group, scope const(char)[] topic,
        int part, scope const(char)[] meta) nothrow @trusted
{
    if (gKafkaExec is null)
        return;
    static ByteBuffer keyb, rb;
    groupOffKey(group, keyb);
    char[KAFKA_MAX_TOPIC + 16] fb = void;
    auto field = partField(topic, part, fb);
    char[KAFKA_MAX_TOPIC + 18] mfb = void;
    immutable fl = field.length + 2 <= mfb.length ? field.length : mfb.length - 2;
    mfb[0 .. fl] = field[0 .. fl];
    mfb[fl] = '#';
    mfb[fl + 1] = 'm';
    auto mfield = cast(const(char)[]) mfb[0 .. fl + 2];
    if (meta.length == 0)
    {
        const(char)[][3] a = ["hdel", cast(const(char)[]) keyb.data, mfield];
        gKafkaExec(a[], rb);
    }
    else
    {
        const(char)[][4] a = ["hset", cast(const(char)[]) keyb.data, mfield, meta];
        gKafkaExec(a[], rb);
    }
}

/// Committed leader epoch lives in sibling field `<topic>/<partition>#e`
/// (stored only when the commit names one; OffsetFetch answers -1 otherwise).
private void storeGroupEpoch(scope const(char)[] group, scope const(char)[] topic,
        int part, int epoch) nothrow @trusted
{
    import core.stdc.stdio : snprintf;

    if (gKafkaExec is null)
        return;
    static ByteBuffer keyb, rb;
    groupOffKey(group, keyb);
    char[KAFKA_MAX_TOPIC + 16] fb = void;
    auto field = partField(topic, part, fb);
    char[KAFKA_MAX_TOPIC + 18] efb = void;
    immutable fl = field.length + 2 <= efb.length ? field.length : efb.length - 2;
    efb[0 .. fl] = field[0 .. fl];
    efb[fl] = '#';
    efb[fl + 1] = 'e';
    auto efield = cast(const(char)[]) efb[0 .. fl + 2];
    if (epoch < 0)
    {
        const(char)[][3] a = ["hdel", cast(const(char)[]) keyb.data, efield];
        gKafkaExec(a[], rb);
        return;
    }
    char[16] eb = void;
    immutable k = snprintf(eb.ptr, eb.length, "%d", epoch);
    const(char)[][4] a = ["hset", cast(const(char)[]) keyb.data, efield,
        cast(const(char)[]) eb[0 .. (k > 0 ? k : 0)]];
    gKafkaExec(a[], rb);
}

/// The committed leader epoch for one partition, or -1 when unset.
private int fetchGroupEpoch(scope const(char)[] group, scope const(char)[] topic,
        int part) nothrow @trusted
{
    if (gKafkaExec is null)
        return -1;
    static ByteBuffer keyb, rb;
    groupOffKey(group, keyb);
    char[KAFKA_MAX_TOPIC + 16] fb = void;
    auto field = partField(topic, part, fb);
    char[KAFKA_MAX_TOPIC + 18] efb = void;
    immutable fl = field.length + 2 <= efb.length ? field.length : efb.length - 2;
    efb[0 .. fl] = field[0 .. fl];
    efb[fl] = '#';
    efb[fl + 1] = 'e';
    const(char)[][3] a = ["hget", cast(const(char)[]) keyb.data,
        cast(const(char)[]) efb[0 .. fl + 2]];
    gKafkaExec(a[], rb);
    auto d = rb.data;
    if (d.length < 4 || d[0] != '$' || d[1] == '-')
        return -1;
    size_t i2 = 1;
    long blen = 0;
    while (i2 < d.length && d[i2] >= '0' && d[i2] <= '9')
        blen = blen * 10 + (d[i2++] - '0');
    if (i2 + 2 > d.length)
        return -1;
    i2 += 2;
    int v = 0;
    long got = 0;
    while (i2 < d.length && d[i2] >= '0' && d[i2] <= '9' && got < blen)
    {
        v = v * 10 + (d[i2++] - '0');
        got++;
    }
    return got ? v : -1;
}

/// HGET the committed metadata for one partition into mb. Returns false when
/// absent (fetch answers a null string).
private bool fetchGroupMeta(scope const(char)[] group, scope const(char)[] topic,
        int part, ref ByteBuffer mb) nothrow @trusted
{
    mb.clear();
    if (gKafkaExec is null)
        return false;
    static ByteBuffer keyb, rb;
    groupOffKey(group, keyb);
    char[KAFKA_MAX_TOPIC + 16] fb = void;
    auto field = partField(topic, part, fb);
    char[KAFKA_MAX_TOPIC + 18] mfb = void;
    immutable fl = field.length + 2 <= mfb.length ? field.length : mfb.length - 2;
    mfb[0 .. fl] = field[0 .. fl];
    mfb[fl] = '#';
    mfb[fl + 1] = 'm';
    auto mfield = cast(const(char)[]) mfb[0 .. fl + 2];
    const(char)[][3] a = ["hget", cast(const(char)[]) keyb.data, mfield];
    gKafkaExec(a[], rb);
    auto d = rb.data;
    if (d.length < 4 || d[0] != '$' || d[1] == '-')
        return false; // nil
    size_t i = 1;
    long blen = 0;
    while (i < d.length && d[i] >= '0' && d[i] <= '9')
        blen = blen * 10 + (d[i++] - '0');
    if (i + 2 > d.length)
        return false;
    i += 2;
    if (i + blen > d.length)
        return false;
    mb.append(cast(const(char)[]) d[i .. i + cast(size_t) blen]);
    return true;
}

/// OffsetCommit (v0-v7): persist the committed offset per partition.
private void handleOffsetCommit(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    auto group = r.str();
    // OffsetCommit has NO top-level error field: the error is per-partition, so
    // a denial must answer every requested partition (an empty topics array
    // would read as a SUCCESSFUL commit of nothing). Reuse the fence-error path,
    // which already stamps a group-level error onto every partition entry.
    immutable denied = !authorize(ctx, KRES_GROUP, group, KOP_READ);
    int genId = -1;
    const(char)[] cMember = null;
    if (ver >= 1)
    {
        genId = r.i32(); // generation_id
        cMember = r.str(); // member_id
    }
    auto gii = ver >= 7 ? r.str() : null; // group_instance_id (nullable)
    if (ver >= 2 && ver <= 4)
        cast(void) r.i64(); // retention_time_ms (v2-v4 only)
    // (who is no member, generation -1, may if the group has none)
    short fenceErr = denied ? E_GROUP_AUTH_FAILED : E_NONE;
    if (!denied && r.ok && group.length)
    {
        static ByteBuffer fq, fr; // TLS: consumed synchronously per hop
        fq.clear();
        fq.appendByte(cast(char) KGOP_COMMIT_CHECK);
        putStr(fq, group);
        putStr(fq, cMember is null ? "" : cMember);
        putI32(fq, genId);
        putStr(fq, gii is null ? "" : gii);
        if (kgOp(group, cast(const(ubyte)[]) fq.data, fr))
        {
            Rd fr2 = Rd(cast(const(ubyte)[]) fr.data);
            fenceErr = fr2.i16();
            if (fenceErr == KG_WAIT)
                fenceErr = KG_REBALANCE_IN_PROGRESS;
        }
    }
    immutable ntopics = safeCount(r.i32());
    immutable respStart = o.length;
    if (ver >= 3)
        putI32(o, 0); // throttle_time_ms
    immutable tOff = o.length;
    putI32(o, ntopics);
    int et = 0;
    foreach (_; 0 .. ntopics)
    {
        if (!r.ok || o.length - respStart > KAFKA_MAX_RESP)
            break; // response ceiling: also bounds the HSET hop count
        auto topic = r.str();
        immutable nparts = safeCount(r.i32());
        if (!r.ok)
            break;
        putStr(o, topic);
        immutable pOff = o.length;
        putI32(o, nparts);
        et++;
        // a commit against a topic nobody created/produced answers 3 per
        // partition (0030); the registry is the existence source of truth
        immutable short topicErr = fenceErr != E_NONE ? fenceErr
            : (topicHas(topic, 0) ? E_NONE : E_UNKNOWN_TOPIC); // (up to v0.13.17 older clients made topics that are not in the registry)
        int ep = 0;
        foreach (_2; 0 .. nparts)
        {
            if (!r.ok || o.length - respStart > KAFKA_MAX_RESP)
                break;
            immutable part = r.i32();
            immutable off = r.i64();
            if (ver == 1)
                cast(void) r.i64(); // commit_timestamp (v1 only)
            int cEpoch = -1;
            if (ver >= 6)
                cEpoch = r.i32(); // committed_leader_epoch
            auto meta = r.str(); // committed_metadata (nullable)
            immutable short err = topicErr ? topicErr : !topicHas(topic, part) ? E_UNKNOWN_TOPIC : meta.length > KAFKA_MAX_META ? E_META_TOO_LARGE : E_NONE;
            if (err == E_NONE && r.ok && off >= 0)
            {
                if (genId < 0)
                    registerSimpleGroup(group);
                storeGroupOffset(group, topic, part, off);
                storeGroupMeta(group, topic, part, meta);
                storeGroupEpoch(group, topic, part, cEpoch);
            }
            putI32(o, part);
            putI16(o, err);
            ep++;
        }
        patchI32(o, pOff, ep);
    }
    patchI32(o, tOff, et);
}

// ---------------------------------------------------------------------------
// Transaction coordinator (single-node = own coordinator). dreads stores every
// record read-uncommitted, so a transaction needs no control markers and no
// client-record buffering: the producer is handed an id, its partitions/offsets
// are accepted, and EndTxn simply acks. Commit AND abort both leave the produced
// records in the log — a read-uncommitted consumer sees them, and read-committed
// clients page by offset (the golib harness reads uncommitted and distinguishes
// the two purely by record count). This delivers the exactly-once PRODUCE path
// the golib Transaction seam exercises; it does NOT implement broker-side
// producer fencing (the seam's "callback fencing" is enforced client-side).

/// Global "a transaction has ever run" gate: 0 keeps every fetch/produce hot
/// path at zero extra cost; set on the first transactional produce/EndTxn.
public shared ubyte gKafkaTxnSeen;

/// InitProducerId (v0-v3, 2 and later flexible): an id for an idempotent producer, or the next epoch of a transactional one.
private void handleInitProducerId(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    immutable flex = isFlexible(API_INIT_PRODUCER_ID, ver);
    auto tid = flex ? r.cstr() : r.str(); // transactional_id (nullable)
    immutable timeout = r.i32();
    immutable oldPid = ver >= 3 ? r.i64() : -1; // (who says it goes on)
    immutable short oldEpoch = ver >= 3 ? r.i16() : -1;
    short err;
    long pid = -1;
    short epoch = -1;
    if (!r.ok || (tid !is null && !tid.length) || (oldPid < 0) != (oldEpoch < 0))
        err = E_INVALID_REQUEST;
    else if (tid is null)
    {
        pid = newProducerId();
        epoch = 0;
    }
    else if (!authorize(ctx, KRES_TXNID, tid, KOP_WRITE))
        err = E_TXN_ID_AUTH_FAILED;
    else
        err = txnInit(tid, timeout, oldPid, oldEpoch, pid, epoch);
    putI32(o, 0); // throttle_time_ms
    putI16(o, err);
    putI64(o, pid);
    putI16(o, epoch);
    if (flex)
        putTaggedFields(o);
}

/// How a producer that another one followed is told so: newer versions have a name for it.
private short fencedAs(short err, short ver) nothrow @nogc pure @safe
{
    return err == TX_FENCED && ver >= 2 ? cast(short) 90 /* PRODUCER_FENCED */  : err;
}

/// AddPartitionsToTxn (v0-v2): what the transaction is going to write to.
private void handleAddPartitionsToTxn(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    auto tid = r.str();
    immutable pid = r.i64();
    immutable epoch = r.i16();
    // No top-level error field: the error is per-partition.
    TxnPart[] parts;
    size_t[] upTo; // where each topic's end
    string[] names;
    foreach (_; 0 .. safeCount(r.i32()))
    {
        auto topic = r.str().idup;
        immutable n = safeCount(r.i32());
        foreach (_2; 0 .. n)
        {
            immutable p = r.i32();
            if (!r.ok)
                break;
            parts ~= TxnPart(topic, p);
        }
        if (!r.ok)
            break;
        names ~= topic;
        upTo ~= parts.length;
    }
    short err;
    auto errs = new short[parts.length];
    if (!tid.length)
        err = E_INVALID_REQUEST;
    else if (!authorize(ctx, KRES_TXNID, tid, KOP_WRITE))
        err = E_TXN_ID_AUTH_FAILED;
    else
    {
        bool bad;
        foreach (i, ref p; parts)
        {
            errs[i] = !authorize(ctx, KRES_TOPIC, p.topic, KOP_WRITE) ? E_TOPIC_AUTH_FAILED : topicHas(p.topic, p.part) ? E_NONE : E_UNKNOWN_TOPIC;
            bad |= errs[i] != E_NONE;
        }
        if (bad) // (all or none)
            foreach (ref e; errs)
                e = e ? e : 55; // OPERATION_NOT_ATTEMPTED
        else
            err = fencedAs(txnAdd(tid, pid, epoch, parts), ver);
    }
    putI32(o, 0); // throttle_time_ms
    putI32(o, cast(int) names.length);
    size_t k;
    foreach (i, t; names)
    {
        putStr(o, t);
        putI32(o, cast(int)(upTo[i] - k));
        for (; k < upTo[i]; k++)
        {
            putI32(o, parts[k].part);
            putI16(o, err ? err : errs[k]);
        }
    }
}

/// AddOffsetsToTxn (v0-v2): a group whose offsets come with the transaction.
private void handleAddOffsetsToTxn(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    auto tid = r.str();
    immutable pid = r.i64();
    immutable epoch = r.i16();
    auto group = r.str();
    immutable short err = !r.ok || !tid.length ? E_INVALID_REQUEST : !authorize(ctx, KRES_TXNID, tid, KOP_WRITE) ? E_TXN_ID_AUTH_FAILED
        : !authorize(ctx, KRES_GROUP, group, KOP_READ) ? E_GROUP_AUTH_FAILED : fencedAs(txnAddGroup(tid, pid, epoch, group), ver);
    putI32(o, 0); // throttle_time_ms
    putI16(o, err);
}

/// EndTxn (v0-v2): the partitions get the mark of the end, and the groups their offsets.
private void handleEndTxn(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    auto tid = r.str();
    immutable pid = r.i64();
    immutable epoch = r.i16();
    immutable commit = r.i8() != 0;
    immutable short err = !r.ok || !tid.length ? E_INVALID_REQUEST : !authorize(ctx, KRES_TXNID, tid, KOP_WRITE) ? E_TXN_ID_AUTH_FAILED
        : fencedAs(txnEnd(tid, pid, epoch, commit), ver);
    putI32(o, 0); // throttle_time_ms
    putI16(o, err);
}

/// TxnOffsetCommit (v0-v3, 3 flexible): offsets that the group gets when the transaction is committed.
private void handleTxnOffsetCommit(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    immutable flex = isFlexible(API_TXN_OFFSET_COMMIT, ver);
    const(char)[] text() { return flex ? r.cstr() : r.str(); }
    int count() { return safeCount(flex ? r.carrlen() : r.i32()); }
    void tags()
    {
        if (flex)
            r.skipTaggedFields();
    }

    auto tid = text();
    auto group = text();
    immutable pid = r.i64();
    immutable epoch = r.i16();
    immutable gen = ver >= 3 ? r.i32() : -1;
    auto member = ver >= 3 ? text() : null;
    if (ver >= 3)
        cast(void) text(); // group_instance_id (nullable)
    TxnOffset[] offs; // all there are
    size_t[] upTo;
    string[] names;
    foreach (_; 0 .. count())
    {
        auto topic = text().idup;
        foreach (_2; 0 .. count())
        {
            TxnOffset x;
            x.of = TxnPart(topic, r.i32());
            x.at = r.i64();
            if (ver >= 2)
                x.epoch = r.i32(); // committed_leader_epoch
            x.meta = text().idup;
            tags();
            if (!r.ok)
                break;
            offs ~= x;
        }
        tags();
        if (!r.ok)
            break;
        names ~= topic;
        upTo ~= offs.length;
    }
    // No top-level error field: the error is per-partition.
    short err;
    auto errs = new short[offs.length];
    if (!tid.length)
        err = E_INVALID_REQUEST;
    else if (!authorize(ctx, KRES_TXNID, tid, KOP_WRITE))
        err = E_TXN_ID_AUTH_FAILED;
    else if (!authorize(ctx, KRES_GROUP, group, KOP_READ))
        err = E_GROUP_AUTH_FAILED;
    else if (!group.length)
        err = E_INVALID_GROUP;
    else
    {
        TxnOffset[] good;
        foreach (i, ref x; offs)
        {
            errs[i] = !topicHas(x.of.topic, x.of.part) ? E_UNKNOWN_TOPIC : x.meta.length > KAFKA_MAX_META ? E_META_TOO_LARGE : E_NONE;
            if (!errs[i])
                good ~= x;
        }
        if (gen >= 0 || member.length)
            err = commitCheck(group, member, gen);
        if (!err && good.length)
            err = txnOffsets(tid, pid, epoch, group, good);
    }
    void len(int n)
    {
        if (flex)
            putCArrLen(o, n);
        else
            putI32(o, n);
    }

    void end()
    {
        if (flex)
            putTaggedFields(o);
    }

    putI32(o, 0); // throttle_time_ms
    len(cast(int) names.length);
    size_t k;
    foreach (i, t; names)
    {
        if (flex)
            putCStr(o, t);
        else
            putStr(o, t);
        len(cast(int)(upTo[i] - k));
        for (; k < upTo[i]; k++)
        {
            putI32(o, offs[k].of.part);
            putI16(o, err ? err : errs[k]);
            end();
        }
        end();
    }
    end();
}

/// May this member of the group commit now?
private short commitCheck(scope const(char)[] group, scope const(char)[] member, int gen) nothrow @trusted
{
    ByteBuffer q, a;
    q.appendByte(cast(char) KGOP_COMMIT_CHECK);
    putStr(q, group);
    putStr(q, member is null ? "" : member);
    putI32(q, gen);
    putStr(q, "");
    if (!kgOp(group, cast(const(ubyte)[]) q.data, a))
        return TX_LOAD_FAILED;
    auto r = Rd(cast(const(ubyte)[]) a.data);
    immutable e = r.i16();
    return e == KG_WAIT ? KG_REBALANCE_IN_PROGRESS : e;
}

/// (for the transactions) The offset of a group that came with one.
public bool storeTxnOffset(ref const TxnOffset x) nothrow @trusted
{
    registerSimpleGroup(x.group);
    if (!storeGroupOffset(x.group, x.of.topic, x.of.part, x.at))
        return false;
    storeGroupMeta(x.group, x.of.topic, x.of.part, x.meta);
    storeGroupEpoch(x.group, x.of.topic, x.of.part, x.epoch);
    return true;
}

/// (for the transactions) The end of one in a partition: the mark, where the aborted messages begin and end, and, if
/// another producer follows (`fenced`), that this one writes no more. Until the last step readers of committed messages
/// do not get past its first. Done twice it is right as well.
public bool completePartition(scope const(char)[] topic, int part, long pid, short epoch, bool commit, bool fenced) nothrow @trusted
{
    import core.stdc.stdio : snprintf;
    import dreads.amqp : settled;

    if (!topicHas(topic, part)) // (deleted in between)
        return true;
    ByteBuffer kb, pb, rb;
    partKey(topic, part, kb);
    pidKey(topic, part, pb);
    auto pkey = cast(const(char)[]) pb.data;
    char[32] fb = void;
    auto open = cast(const(char)[]) fb[0 .. snprintf(fb.ptr, fb.length, "txn:%lld", pid)];
    const(char)[][3] a = ["hget", pkey, open];
    gKafkaExec(a[], rb);
    long first = -1;
    {
        auto one = Bulks(cast(const(ubyte)[]) rb.data);
        const(char)[] s;
        if (one.next(s))
            first = plainNumber(s);
    }
    // control marker record: [0xFE][pid 8B][type i16] (1=commit 0=abort)
    char[11] mark = void;
    mark[0] = cast(char) 0xFE;
    foreach (k; 0 .. 8)
        mark[1 + k] = cast(char)(pid >> ((7 - k) * 8) & 0xFF);
    mark[9] = 0;
    mark[10] = commit;
    const(char)[][1] one = [cast(const(char)[]) mark[]];
    immutable there = storeBatch(cast(const(char)[]) kb.data, -1, 0, 0, 0, one[]);
    if (there.err)
        return false;
    char[96] vb = void;
    if (fenced)
    {
        char[24] id = void;
        const(char)[][4] f = ["hset", pkey, cast(const(char)[]) id[0 .. snprintf(id.ptr, id.length, "%lld", pid)],
            cast(const(char)[]) vb[0 .. snprintf(vb.ptr, vb.length, "%d:0:0:-1", epoch)]];
        gKafkaExec(f[], rb);
        if (!rb.length || rb.data[0] == '-')
            return false;
    }
    if (!commit && first >= 0)
    {
        ByteBuffer ab;
        abortedKey(topic, part, ab);
        const(char)[][3] x = ["rpush", cast(const(char)[]) ab.data,
            cast(const(char)[]) vb[0 .. snprintf(vb.ptr, vb.length, "%lld:%lld:%lld", pid, first, there.at)]];
        gKafkaExec(x[], rb);
        if (!rb.length || rb.data[0] == '-')
            return false;
    }
    settled(); // (the mark before what says that one is missing)
    const(char)[][3] d = ["hdel", pkey, open];
    gKafkaExec(d[], rb);
    return rb.length && rb.data[0] != '-';
}

private void abortedKey(scope const(char)[] topic, int part, ref ByteBuffer o) @nogc nothrow
{
    partitionKey("kafka.txa.", topic, part, o);
}

private long plainNumber(scope const(char)[] s) nothrow @nogc pure @safe
{
    long x;
    foreach (c; s)
        if (c >= '0' && c <= '9')
            x = x * 10 + (c - '0');
    return x;
}

/// An aborted transaction in a partition: the offsets of its first message and of its mark.
private struct AbortedTxn
{
    long pid, first, last;
}

/// What this thread knows of a partition's: they only get more (until the topic is deleted).
private struct AbortedOnes
{
    AbortedTxn[] all;
    ulong topics; /// topicsAt() then
}

private AbortedOnes[string] tAborted;

/// Those that have to do with what is from `from` on. A reader takes all that producer writes from `first` on for
/// aborted until it meets the mark: one that is over must not be in here.
private AbortedTxn[] abortedFrom(scope const(char)[] topic, int part, long from) nothrow @trusted
{
    import core.stdc.stdio : snprintf;

    ByteBuffer kb, rb;
    abortedKey(topic, part, kb);
    auto key = cast(const(char)[]) kb.data;
    immutable n = partLen(key);
    if (n == 0)
        return null;
    immutable now = topicsAt();
    auto at = cast(string) key in tAborted;
    if (at is null || at.topics != now || at.all.length > n)
    {
        if (tAborted.length >= 1024)
            tAborted = null;
        tAborted[key.idup] = AbortedOnes(null, now);
        at = cast(string) key in tAborted;
    }
    auto all = at.all;
    if (all.length < n)
    {
        char[24] fb = void;
        const(char)[][4] a = ["lrange", key, cast(const(char)[]) fb[0 .. snprintf(fb.ptr, fb.length, "%zu", all.length)], "-1"];
        gKafkaExec(a[], rb);
        auto more = Bulks(cast(const(ubyte)[]) rb.data);
        const(char)[] s;
        while (more.next(s))
        {
            AbortedTxn x;
            x.pid = plainNumber(s[0 .. upTo(s, ':')]);
            s = s[min(s.length, upTo(s, ':') + 1) .. $];
            x.first = plainNumber(s[0 .. upTo(s, ':')]);
            s = s[min(s.length, upTo(s, ':') + 1) .. $];
            x.last = s.length ? plainNumber(s) : long.max; // (of an old version, and not looked through yet)
            all ~= x;
        }
        if (auto again = cast(string) key in tAborted) // (it waited)
            if (again.topics == now && again.all.length < all.length)
                again.all = all;
    }
    AbortedTxn[] r;
    foreach (ref x; all)
        if (x.last >= from)
            r ~= x;
    return r;
}

private size_t min(size_t a, size_t b) nothrow @nogc pure @safe { return a < b ? a : b; }

private size_t upTo(scope const(char)[] s, char c) nothrow @nogc pure @safe
{
    foreach (i, x; s)
        if (x == c)
            return i;
    return s.length;
}

// --- at the start ---------------------------------------------------------

private shared ulong gReadyFor; // the term + 1 for which what follows is done

/// What is known without asking the database every time is asked now: once at the start, or when this node begins to
/// lead. Whoever comes in between waits.
public void kafkaReady() nothrow @trusted
{
    import core.atomic : cas;
    import vibe.core.core : sleep;
    import core.time : msecs;

    enum ulong BUSY = ulong.max;
    immutable want = (gTxnTerm is null ? 0 : gTxnTerm()) + 1;
    for (;;)
    {
        immutable is_ = atomicLoad(gReadyFor);
        if (is_ == want)
            return;
        if (is_ != BUSY && cas(&gReadyFor, is_, BUSY))
            break;
        try
            sleep(1.msecs);
        catch (Exception)
            return;
    }
    kafkaAclPrime();
    ByteBuffer rb;
    const(char)[][2] a = ["get", "kafka.cut"];
    gKafkaExec(a[], rb);
    if (rb.length > 1 && rb.data[0] == '$' && rb.data[1] != '-')
        atomicOp!"+="(gKafkaTruncEpoch, 1);
    a = ["get", "kafka.format"];
    gKafkaExec(a[], rb);
    immutable older = rb.length > 1 && rb.data[0] == '$' && rb.data[1] == '-';
    if (older)
        numbersHome();
    txnRecover();
    if (older)
        fromOlder();
    atomicStore(gReadyFor, want);
}

/// Up to v0.13.17 what a partition knows of its producers could be in another shard: to where the partition is.
private void numbersHome() nothrow @trusted
{
    import dreads.amqp : settled;

    ByteBuffer rb, was, is_, out_;
    const(char)[][2] a = ["hgetall", KAFKA_TOPIC_REGISTRY];
    gKafkaExec(a[], rb);
    auto all = Bulks(cast(const(ubyte)[]) rb.data);
    TxnPart[] topics; // (and how many they have)
    const(char)[] t, n;
    while (all.next(t) && all.next(n))
        topics ~= TxnPart(t.idup, cast(int) plainNumber(n));
    foreach (ref x; topics)
        foreach (p; 0 .. x.part)
        {
            partitionKey("kafka.pid.", x.topic, p, was);
            const(char)[][2] g = ["hgetall", cast(const(char)[]) was.data];
            gKafkaExec(g[], rb);
            ByteBuffer there;
            there.append(rb.data);
            auto one = Bulks(cast(const(ubyte)[]) there.data);
            const(char)[] f, v;
            bool some;
            pidKey(x.topic, p, is_);
            auto to = cast(const(char)[]) is_.data;
            while (one.next(f) && one.next(v))
            {
                some = true;
                if (f.length > 4 && f[0 .. 4] == "txn:") // (an open transaction: until it ends)
                {
                    const(char)[][4] h = ["hset", to, f, v];
                    gKafkaExec(h[], out_);
                }
                else
                {
                    const(char)[][8] h = ["hsetex", to, "EX", PID_KEPT_S, "FIELDS", "1", f, v];
                    gKafkaExec(h[], out_);
                }
            }
            if (!some)
                continue;
            settled();
            g[0] = "del";
            gKafkaExec(g[], out_);
        }
}

/// Up to v0.13.17: nobody wrote that there had been transactions, or that messages had been deleted, where the aborted
/// ones ended, and who was in the middle of one; after a start that was forgotten. Looked up once, in the background;
/// until then it is as if there were.
private void fromOlder() nothrow @trusted // (see numbersHome too)
{
    import vibe.core.core : runTask;
    import dreads.amqp : settled;

    ByteBuffer rb;
    const(char)[][2] a = ["hgetall", KAFKA_TOPIC_REGISTRY];
    gKafkaExec(a[], rb);
    auto all = Bulks(cast(const(ubyte)[]) rb.data);
    TxnPart[] topics; // (and how many they have)
    const(char)[] t, n;
    while (all.next(t) && all.next(n))
        topics ~= TxnPart(t.idup, cast(int) plainNumber(n));
    if (!topics.length)
    {
        const(char)[][3] s = ["set", "kafka.format", "2"];
        gKafkaExec(s[], rb);
        return;
    }
    // where a partition begins was in a key that could be in another shard: now before anybody asks
    ByteBuffer was, is_;
    foreach (ref x; topics)
        foreach (p; 0 .. x.part)
        {
            partitionKey("kafka.tb.", x.topic, p, was);
            const(char)[][2] g = ["get", cast(const(char)[]) was.data];
            gKafkaExec(g[], rb);
            auto one = Bulks(cast(const(ubyte)[]) rb.data);
            const(char)[] v;
            if (!one.next(v) || !v.length)
                continue;
            baseKey(x.topic, p, is_);
            ByteBuffer num;
            num.append(v);
            const(char)[][4] c = ["set", cast(const(char)[]) is_.data, cast(const(char)[]) num.data, "nx"];
            gKafkaExec(c[], rb);
            settled();
            g[0] = "del";
            gKafkaExec(g[], rb);
        }
    atomicOp!"+="(gKafkaTruncEpoch, 1);
    atomicStore(gKafkaTxnSeen, cast(ubyte) 1);
    try
        runTask((TxnPart[] x) nothrow { lookThrough(x); }, topics);
    catch (Exception)
    {
    }
}

private void lookThrough(TxnPart[] topics) nothrow @trusted
{
    import vibe.core.core : yield;
    import core.stdc.stdio : snprintf;

    bool cut, marks;
    ByteBuffer kb, rb;
    bool there(scope const(char)[] key)
    {
        const(char)[][2] a = ["exists", key];
        gKafkaExec(a[], rb);
        return rb.length > 1 && rb.data[0] == ':' && rb.data[1] == '1';
    }

    foreach (ref t; topics)
        foreach (p; 0 .. t.part)
        {
            baseKey(t.topic, p, kb);
            cut |= there(cast(const(char)[]) kb.data);
            pidKey(t.topic, p, kb);
            if (!there(cast(const(char)[]) kb.data)) // (no producer with an id)
                continue;
            // those that nobody is going to end
            const(char)[][2] h = ["hkeys", cast(const(char)[]) kb.data];
            gKafkaExec(h[], rb);
            long[] open;
            {
                auto fs = Bulks(cast(const(ubyte)[]) rb.data);
                const(char)[] f;
                while (fs.next(f))
                    if (f.length > 4 && f[0 .. 4] == "txn:")
                        open ~= plainNumber(f[4 .. $]);
            }
            // the marks
            long[][long] aborts; // by producer
            partKey(t.topic, p, kb);
            auto key = (cast(const(char)[]) kb.data).idup;
            immutable base = partBase(t.topic, p);
            ByteBuffer rep;
            for (long at;;)
            {
                immutable got = copiedRecords(key, at, 4096, 4 << 20, true, -1, rep, (return scope const(ubyte)[] b) nothrow {
                    if (b.length == 11 && b[0] == 0xFE)
                    {
                        marks = true;
                        long pid;
                        foreach (x; b[1 .. 9])
                            pid = pid << 8 | x;
                        if (b[10] == 0)
                            aborts[pid] ~= base + at;
                    }
                    at++;
                });
                if (!got)
                    break;
                try
                    yield(); // (long partitions: the others go on)
                catch (Exception)
                    return;
            }
            foreach (pid; open)
            {
                marks = true;
                cast(void) completePartition(t.topic, p, pid, 0, false, false);
            }
            // the list of the aborted ones, each with its end: the last mark of a producer is that of its last one
            abortedKey(t.topic, p, kb);
            key = (cast(const(char)[]) kb.data).idup;
            const(char)[][4] l = ["lrange", key, "0", "-1"];
            gKafkaExec(l[], rb);
            AbortedTxn[] old;
            size_t n;
            string[] news;
            {
                auto fs = Bulks(cast(const(ubyte)[]) rb.data);
                const(char)[] s;
                while (fs.next(s))
                {
                    n++;
                    immutable k = upTo(s, ':');
                    auto rest = s[min(s.length, k + 1) .. $];
                    if (upTo(rest, ':') < rest.length)
                        news ~= s.idup;
                    else
                        old ~= AbortedTxn(plainNumber(s[0 .. k]), plainNumber(rest));
                }
            }
            if (!old.length)
                continue;
            foreach_reverse (ref x; old)
            {
                auto m = x.pid in aborts;
                if (m is null || !m.length || (*m)[$ - 1] < x.first)
                    continue;
                char[96] vb = void;
                news = (cast(const(char)[]) vb[0 .. snprintf(vb.ptr, vb.length, "%lld:%lld:%lld", x.pid, x.first, (*m)[$ - 1])]).idup ~ news;
                *m = (*m)[0 .. $ - 1];
            }
            if (news.length)
            {
                const(char)[][] add = ["rpush", key];
                foreach (s; news)
                    add ~= s;
                gKafkaExec(add, rb);
            }
            char[24] nb = void;
            const(char)[][4] trim = ["ltrim", key, cast(const(char)[]) nb[0 .. snprintf(nb.ptr, nb.length, "%zu", n)], "-1"];
            gKafkaExec(trim[], rb);
        }
    topicsChanged(); // (what threads remember of the lists)
    void note(string key, string what)
    {
        const(char)[][3] a = ["set", key, what];
        gKafkaExec(a[], rb);
    }

    if (cut)
        note("kafka.cut", "1");
    if (marks)
        note("kafka.txseen", "1");
    else
    {
        const(char)[][2] a = ["get", "kafka.txseen"];
        atomicStore(gKafkaTxnSeen, cast(ubyte) 0);
        gKafkaExec(a[], rb); // (somebody may have begun one)
        if (rb.length > 1 && rb.data[1] != '-')
            atomicStore(gKafkaTxnSeen, cast(ubyte) 1);
    }
    if (rb.length && rb.data[0] != '-')
        note("kafka.format", "2");
}


/// Read one RESP bulk string `$<len>\r\n<bytes>\r\n` from d at i; advances i.
/// Returns null on nil (`$-1`) or malformation (and parks i at end).
private const(ubyte)[] respBulk(scope const(ubyte)[] d, ref size_t i) nothrow @trusted
{
    if (i >= d.length || d[i] != '$')
    {
        i = d.length;
        return null;
    }
    i++;
    if (i < d.length && d[i] == '-')
    { // nil: `$-1\r\n`
        while (i < d.length && d[i] != '\n')
            i++;
        if (i < d.length)
            i++;
        return null;
    }
    long len = 0;
    while (i < d.length && d[i] >= '0' && d[i] <= '9')
        len = len * 10 + (d[i++] - '0');
    i += 2; // \r\n
    if (len < 0 || i + cast(size_t) len > d.length)
    {
        i = d.length;
        return null;
    }
    auto s = d[i .. i + cast(size_t) len];
    i += cast(size_t) len + 2; // value + trailing \r\n
    return s;
}

/// OffsetFetch with topics == null: all that the group has committed, by topic (kadm.FetchOffsets(group) asks so).
private void emitAllGroupOffsets(scope const(char)[] group, short ver, bool flex, ref ByteBuffer o) nothrow @trusted
{
    static struct Place
    {
        int part;
        long at;
        long epoch = -1;
        const(char)[] meta;
    }

    ByteBuffer key, rb;
    groupOffKey(group, key);
    const(char)[][2] a = ["hgetall", cast(const(char)[]) key.data];
    gKafkaExec(a[], rb);
    Place[int][const(char)[]] all;
    auto fs = Bulks(cast(const(ubyte)[]) rb.data);
    const(char)[] f, v;
    while (fs.next(f) && fs.next(v)) // topic/partition, and beside it with #m its metadata, with #e its epoch
    {
        immutable kind = f.length > 2 && f[$ - 2] == '#' ? f[$ - 1] : ' ';
        if (kind != ' ')
            f = f[0 .. $ - 2];
        size_t cut = f.length;
        while (cut && f[cut - 1] != '/')
            cut--;
        if (!cut)
            continue;
        immutable part = cast(int) plainNumber(f[cut .. $]);
        auto parts = f[0 .. cut - 1] in all;
        if (parts is null)
        {
            all[f[0 .. cut - 1]] = [part: Place(part, long.min)];
            parts = f[0 .. cut - 1] in all;
        }
        auto of = part in *parts;
        if (of is null)
        {
            (*parts)[part] = Place(part, long.min);
            of = part in *parts;
        }
        if (kind == 'm')
            of.meta = v;
        else if (kind == 'e')
            of.epoch = v.length && v[0] == '-' ? -1 : plainNumber(v);
        else if (kind == ' ')
            of.at = v.length && v[0] == '-' ? -plainNumber(v) : plainNumber(v);
    }
    immutable tOff = o.length;
    if (flex)
        cast(void) reserveCArrLen(o);
    else
        putI32(o, 0);
    int topics;
    foreach (t, ps; all)
    {
        int n;
        foreach (ref x; ps)
            n += x.at != long.min;
        if (!n)
            continue;
        topics++;
        flex ? putCStr(o, t) : putStr(o, t);
        flex ? putCArrLen(o, n) : putI32(o, n);
        foreach (ref x; ps)
        {
            if (x.at == long.min)
                continue;
            putI32(o, x.part);
            putI64(o, x.at);
            if (ver >= 5)
                putI32(o, cast(int) x.epoch); // committed_leader_epoch
            flex ? putCStr(o, x.meta) : putStr(o, x.meta);
            putI16(o, E_NONE);
            if (flex)
                putTaggedFields(o);
        }
        if (flex)
            putTaggedFields(o);
    }
    flex ? patchCArrLen(o, tOff, topics) : patchI32(o, tOff, topics);
}

/// OffsetFetch (v0-v5): committed offsets for the requested partitions, or all
/// (topics == null) via HGETALL.
/// OffsetFetch v6+ (flexible): compact strings/arrays + tagged fields; v7 adds
/// require_stable to the request.
private void handleOffsetFetchFlex(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    auto group = r.cstr();
    if (!authorize(ctx, KRES_GROUP, group, KOP_READ))
    {
        putI32(o, 0); // throttle_time_ms
        putCArrLen(o, 0); // zero topics (compact)
        putI16(o, E_GROUP_AUTH_FAILED); // top-level error_code
        putTaggedFields(o);
        return;
    }
    immutable rawN = r.carrlen(); // -1 = null topics (fetch all)
    immutable respStart = o.length;
    putI32(o, 0); // throttle_time_ms
    if (rawN < 0)
    {
        emitAllGroupOffsets(group, ver, true, o);
    }
    else
    {
        immutable ntopics = safeCount(rawN);
        immutable topicsOff = reserveCArrLen(o);
        int emittedTopics = 0;
        foreach (_; 0 .. ntopics)
        {
            if (!r.ok || o.length - respStart > KAFKA_MAX_RESP)
                break;
            auto topic = r.cstr();
            immutable rawP = r.carrlen();
            immutable nparts = rawP < 0 ? 0 : safeCount(rawP);
            if (!r.ok)
                break;
            putCStr(o, topic);
            immutable partsOff = reserveCArrLen(o);
            int emittedParts = 0;
            foreach (_2; 0 .. nparts)
            {
                if (!r.ok || o.length - respStart > KAFKA_MAX_RESP)
                    break;
                immutable part = r.i32();
                immutable off = (r.ok && validTopic(topic) && part >= 0)
                    ? fetchGroupOffset(group, topic, part) : -1;
                putI32(o, part);
                putI64(o, off); // committed_offset (-1 = none)
                putI32(o, off >= 0 ? fetchGroupEpoch(group, topic, part) : -1);
                // fill meta LAST: no hop between fill and read.
                static ByteBuffer mbf;
                immutable hasMeta = off >= 0 && fetchGroupMeta(group, topic, part, mbf);
                putCStr(o, hasMeta ? cast(const(char)[]) mbf.data : "");
                putI16(o, E_NONE); // error_code
                putTaggedFields(o); // partition tagged fields
                emittedParts++;
            }
            r.skipTaggedFields(); // per-topic request tagged fields
            patchCArrLen(o, partsOff, emittedParts);
            putTaggedFields(o); // topic tagged fields
            emittedTopics++;
        }
        patchCArrLen(o, topicsOff, emittedTopics);
    }
    putI16(o, E_NONE); // top-level error_code (v2+)
    putTaggedFields(o); // response tagged fields
}

private void handleOffsetFetch(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    if (isFlexible(API_OFFSET_FETCH, ver)) // v6/v7 flexible
    {
        handleOffsetFetchFlex(r, ver, o);
        return;
    }
    auto group = r.str();
    // v2+ carries a top-level error_code, but v0/v1 do NOT — there a denial has
    // to be stamped on every requested partition, else the client reads an empty
    // (successful) answer. Parse as usual and stamp instead of short-circuiting.
    immutable denied = !authorize(ctx, KRES_GROUP, group, KOP_READ);
    immutable rawN = r.i32();
    immutable respStart = o.length;
    if (ver >= 3)
        putI32(o, 0); // throttle_time_ms
    if (rawN < 0)
    {
        if (denied)
            putI32(o, 0); // deny the all-offsets enumeration (v2+ error below)
        else
            emitAllGroupOffsets(group, ver, false, o); // null topics = fetch all
    }
    else
    {
        immutable ntopics = safeCount(rawN);
        immutable topicsCountOff = o.length;
        putI32(o, ntopics);
        int emittedTopics = 0;
        foreach (_; 0 .. ntopics)
        {
            if (!r.ok || o.length - respStart > KAFKA_MAX_RESP)
                break; // response ceiling: also bounds the HGET hop count
            auto topic = r.str();
            immutable nparts = safeCount(r.i32());
            if (!r.ok)
                break;
            putStr(o, topic);
            immutable partsOff = o.length;
            putI32(o, nparts);
            emittedTopics++;
            int emittedParts = 0;
            foreach (_2; 0 .. nparts)
            {
                if (!r.ok || o.length - respStart > KAFKA_MAX_RESP)
                    break;
                immutable part = r.i32();
                immutable off = (!denied && r.ok && validTopic(topic) && part >= 0)
                    ? fetchGroupOffset(group, topic, part) : -1;
                putI32(o, part);
                putI64(o, off); // committed_offset (-1 = none)
                if (ver >= 5)
                    putI32(o, off >= 0 ? fetchGroupEpoch(group, topic, part) : -1);
                // fill meta LAST — no hop between the fill and the read, so a
                // sibling OffsetFetch cannot clobber the shared TLS buffer.
                static ByteBuffer mb;
                immutable hasMeta = off >= 0 && fetchGroupMeta(group, topic, part, mb);
                putStr(o, hasMeta ? cast(const(char)[]) mb.data : ""); // (as Kafka: never null)
                putI16(o, denied ? E_GROUP_AUTH_FAILED : E_NONE); // error_code
                emittedParts++;
            }
            patchI32(o, partsOff, emittedParts);
        }
        patchI32(o, topicsCountOff, emittedTopics);
    }
    if (ver >= 2)
        putI16(o, denied ? E_GROUP_AUTH_FAILED : E_NONE); // top-level error_code
}

/// Heartbeat (v0-v4): real coordinator — validates member + generation,
/// answers REBALANCE_IN_PROGRESS while a barrier is open (the client's cue to
/// re-join).
private void handleHeartbeat(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    immutable flex = isFlexible(API_HEARTBEAT, ver); // v4 flexible
    const(char)[] group, mid, gii;
    int gen;
    if (flex)
    {
        group = r.cstr();
        gen = r.i32();
        mid = r.cstr();
        gii = r.cstr(); // group_instance_id (nullable, v3+)
    }
    else
    {
        group = r.str();
        gen = r.i32();
        mid = r.str();
        if (ver >= 3)
            gii = r.str(); // group_instance_id
    }
    if (group.length && !authorize(ctx, KRES_GROUP, group, KOP_READ))
    {
        if (flex)
        {
            putI32(o, 0); // throttle_time_ms
            putI16(o, E_GROUP_AUTH_FAILED); // error_code
            putTaggedFields(o);
        }
        else
        {
            if (ver >= 1)
                putI32(o, 0); // throttle_time_ms
            putI16(o, E_GROUP_AUTH_FAILED); // error_code
        }
        return;
    }
    short err = group.length ? KG_REBALANCE_IN_PROGRESS : E_INVALID_GROUP; // transport failure: safe retryable
    if (r.ok && group.length)
    {
        static ByteBuffer req, rep; // TLS: consumed synchronously per hop
        req.clear();
        req.appendByte(cast(char) KGOP_HEARTBEAT);
        putStr(req, group);
        putStr(req, mid);
        putI32(req, gen);
        putStr(req, gii is null ? "" : gii);
        if (kgOp(group, cast(const(ubyte)[]) req.data, rep))
        {
            Rd rr = Rd(cast(const(ubyte)[]) rep.data);
            err = rr.i16();
        }
    }
    if (flex)
    {
        putI32(o, 0); // throttle_time_ms
        putI16(o, err);
        putTaggedFields(o);
        return;
    }
    if (ver >= 1)
        putI32(o, 0); // throttle_time_ms
    putI16(o, err);
}

/// SyncGroup (v0-v3): the leader shipped the computed assignment; echo this
/// member's assignment back. Single-member group, so we return the (only)
/// assignment the leader provided.
/// Emit a SyncGroup ERROR response (classic or flex).
private void emitSyncErr(ref ByteBuffer o, short ver, bool flex, short err) nothrow @trusted
{
    if (flex)
    {
        putI32(o, 0); // throttle_time_ms
        putI16(o, err);
        if (ver >= 5)
        {
            putCStrNull(o, null, true); // protocol_type
            putCStrNull(o, null, true); // protocol_name
        }
        putCBytes(o, null, false); // assignment: empty
        putTaggedFields(o);
        return;
    }
    if (ver >= 1)
        putI32(o, 0); // throttle_time_ms
    putI16(o, err);
    putBytesI32(o, null, false); // assignment: empty
}

/// Drive SyncGroup against the coordinator: the leader's first op carries the
/// assignments; followers (and the leader once delivered) poll until the
/// group turns Stable, then receive their own assignment.
private void syncLoop(ref ByteBuffer o, short ver, bool flex, scope const(char)[] group,
        scope const(char)[] memberId, int gen, ref ByteBuffer req,
        scope const(char)[] ptype, bool ptypeNull, scope const(char)[] pname,
        bool pnameNull) nothrow @trusted
{
    static ByteBuffer rep; // TLS: parsed synchronously after each hop
    Turn turn;
    immutable deadline = kMonoMs() + 70_000;
    for (;;)
    {
        if (!kgOp(group, cast(const(ubyte)[]) req.data, rep))
        {
            emitSyncErr(o, ver, flex, KG_REBALANCE_IN_PROGRESS);
            return;
        }
        Rd rr = Rd(cast(const(ubyte)[]) rep.data);
        immutable e = rr.i16();
        if (e == KG_WAIT)
        {
            if (kMonoMs() >= deadline)
            {
                emitSyncErr(o, ver, flex, KG_REBALANCE_IN_PROGRESS);
                return;
            }
            turn.wait(group);
            req.clear(); // TLS req may have been reused during the sleep: rebuild
            req.appendByte(cast(char) KGOP_SYNC);
            putStr(req, group);
            putStr(req, memberId);
            putI32(req, gen);
            foreach (_; 0 .. 3)
                putStr(req, ""); // (instance, type and protocol: asked already)
            putI32(req, 0); // polls never re-deliver assignments
            continue;
        }
        if (e != KG_NONE)
        {
            emitSyncErr(o, ver, flex, e);
            return;
        }
        auto assign = rr.bytesI32();
        if (flex)
        {
            putI32(o, 0); // throttle_time_ms
            putI16(o, E_NONE);
            if (ver >= 5)
            {
                putCStrNull(o, ptype, ptypeNull); // echoed (v5+)
                putCStrNull(o, pname, pnameNull);
            }
            putCBytes(o, assign, false);
            putTaggedFields(o);
            return;
        }
        if (ver >= 1)
            putI32(o, 0); // throttle_time_ms
        putI16(o, E_NONE);
        putBytesI32(o, assign, false);
        return;
    }
}

/// SyncGroup v4/v5 (flexible): real coordinator. v5 adds protocol_type/name
/// (the old stub read them at v4 too — a misparse).
private void handleSyncGroupFlex(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    auto group = r.cstr();
    if (group.length && !authorize(ctx, KRES_GROUP, group, KOP_READ))
    {
        emitSyncErr(o, ver, true, E_GROUP_AUTH_FAILED);
        return;
    }
    immutable gen = r.i32();
    auto memberId = r.cstr();
    auto gii = r.cstr(); // group_instance_id (nullable, v3+)
    const(char)[] ptype = null, pname = null;
    if (ver >= 5)
    {
        ptype = r.cstr(); // nullable (v5+)
        pname = r.cstr();
    }
    immutable nassignRaw = r.carrlen();
    immutable nassign = nassignRaw < 0 ? 0 : safeCount(nassignRaw);
    static ByteBuffer req; // TLS: consumed synchronously by the hop copy
    req.clear();
    req.appendByte(cast(char) KGOP_SYNC);
    putStr(req, group);
    putStr(req, memberId);
    putI32(req, gen);
    putStr(req, gii is null ? "" : gii);
    putStr(req, ptype is null ? "" : ptype);
    putStr(req, pname is null ? "" : pname);
    immutable naOff = req.length;
    putI32(req, 0);
    int na = 0;
    foreach (_; 0 .. nassign)
    {
        if (!r.ok)
            break;
        auto mid = r.cstr();
        auto assign = r.cbytes();
        r.skipTaggedFields(); // per-assignment tagged fields
        if (!r.ok)
            break;
        if (na < 512)
        {
            putStr(req, mid);
            putI32(req, cast(int)(assign is null ? 0 : assign.length));
            if (assign !is null)
                req.append(cast(const(char)[]) assign);
            na++;
        }
    }
    patchI32(req, naOff, na);
    if (!r.ok || group is null || group.length == 0)
    {
        emitSyncErr(o, ver, true, E_INVALID_GROUP);
        return;
    }
    syncLoop(o, ver, true, group, memberId, gen, req, ptype, ptype is null,
            pname, pname is null);
}

/// SyncGroup v0-v3 (classic): real coordinator.
private void handleSyncGroup(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    if (isFlexible(API_SYNC_GROUP, ver)) // v4/v5 flexible
    {
        handleSyncGroupFlex(r, ver, o);
        return;
    }
    auto group = r.str();
    if (group.length && !authorize(ctx, KRES_GROUP, group, KOP_READ))
    {
        emitSyncErr(o, ver, false, E_GROUP_AUTH_FAILED);
        return;
    }
    immutable gen = r.i32();
    auto memberId = r.str();
    auto gii = ver >= 3 ? r.str() : null; // group_instance_id (nullable)
    immutable nassign = safeCount(r.i32());
    static ByteBuffer req; // TLS: consumed synchronously by the hop copy
    req.clear();
    req.appendByte(cast(char) KGOP_SYNC);
    putStr(req, group);
    putStr(req, memberId);
    putI32(req, gen);
    putStr(req, gii is null ? "" : gii);
    putStr(req, "");
    putStr(req, "");
    immutable naOff = req.length;
    putI32(req, 0);
    int na = 0;
    foreach (_; 0 .. nassign)
    {
        if (!r.ok)
            break;
        auto mid = r.str();
        auto assign = r.bytesI32();
        if (!r.ok)
            break;
        if (na < 512)
        {
            putStr(req, mid);
            putI32(req, cast(int)(assign is null ? 0 : assign.length));
            if (assign !is null)
                req.append(cast(const(char)[]) assign);
            na++;
        }
    }
    patchI32(req, naOff, na);
    if (!r.ok || group.length == 0)
    {
        emitSyncErr(o, ver, false, E_INVALID_GROUP);
        return;
    }
    syncLoop(o, ver, false, group, memberId, gen, req, null, true, null, true);
}

/// LeaveGroup (v0-v4): real coordinator — removes the member(s) and opens a
/// rebalance for the survivors. v3+ batches members.
private void handleLeaveGroup(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    immutable flex = isFlexible(API_LEAVE_GROUP, ver); // v4 flexible
    const(char)[] group;
    const(char)[][] mids, giis;
    bool[] giiNull;
    void room(int n)
    {
        mids = roomFor!(const(char)[])(r, n);
        giis = new const(char)[][mids.length];
        giiNull = new bool[mids.length];
    }

    size_t nm;
    if (flex)
    {
        group = r.cstr();
        immutable rawc = r.carrlen();
        immutable cnt = rawc < 0 ? 0 : safeCount(rawc);
        room(cnt);
        foreach (i; 0 .. cnt)
        {
            if (!r.ok)
                break;
            auto mid = r.cstr();
            auto gii = r.cstr(); // group_instance_id (nullable compact)
            r.skipTaggedFields(); // member tagged fields
            if (nm < mids.length && r.ok)
            {
                mids[nm] = mid;
                giis[nm] = gii;
                giiNull[nm] = (gii is null);
                nm++;
            }
        }
    }
    else
    {
        group = r.str();
        if (ver >= 3)
        {
            immutable cnt = safeCount(r.i32());
            room(cnt);
            foreach (i; 0 .. cnt)
            {
                if (!r.ok)
                    break;
                auto mid = r.str();
                auto gii = r.str(); // group_instance_id (nullable)
                if (nm < mids.length && r.ok)
                {
                    mids[nm] = mid;
                    giis[nm] = gii;
                    giiNull[nm] = (gii is null);
                    nm++;
                }
            }
        }
        else
        {
            auto mid = r.str();
            if (r.ok)
            {
                room(1);
                mids[0] = mid;
                giiNull[0] = true;
                nm = 1;
            }
        }
    }
    debug (kgroup)
    {
        import core.stdc.stdio : fprintf, stderr;
        fprintf(stderr, "KG WIRE-LEAVE v%d flex=%d group=%.*s nm=%d ok=%d\n",
                cast(int) ver, flex ? 1 : 0, cast(int) group.length, group.ptr,
                cast(int) nm, r.ok ? 1 : 0);
    }
    if (group.length && !authorize(ctx, KRES_GROUP, group, KOP_READ))
    {
        if (flex)
        {
            putI32(o, 0); // throttle_time_ms
            putI16(o, E_GROUP_AUTH_FAILED); // error_code
            putCArrLen(o, 0); // members
            putTaggedFields(o);
        }
        else
        {
            if (ver >= 1)
                putI32(o, 0); // throttle_time_ms
            putI16(o, E_GROUP_AUTH_FAILED); // error_code
            if (ver >= 3)
                putI32(o, 0); // members
        }
        return;
    }
    // one atomic LEAVE op removes every named member and rebalances once
    auto perr = new short[nm];
    perr[] = KG_UNKNOWN_MEMBER;
    if (r.ok && group.length && nm > 0)
    {
        static ByteBuffer req, rep; // TLS: consumed synchronously per hop
        req.clear();
        req.appendByte(cast(char) KGOP_LEAVE);
        putStr(req, group);
        putI32(req, cast(int) nm);
        foreach (i; 0 .. nm)
        {
            putStr(req, mids[i]);
            putStr(req, giis[i] is null ? "" : giis[i]);
        }
        if (kgOp(group, cast(const(ubyte)[]) req.data, rep))
        {
            Rd rr = Rd(cast(const(ubyte)[]) rep.data);
            cast(void) rr.i16(); // top-level (always NONE from the FSM)
            immutable n2 = rr.i32();
            foreach (i; 0 .. (n2 < 0 ? 0 : n2))
            {
                immutable pe = rr.i16();
                if (cast(size_t) i < nm && rr.ok)
                    perr[i] = pe;
            }
        }
    }
    // classic v<3: the single member's error IS the response error
    if (!group.length)
        nm = 0;
    immutable short topErr = !group.length ? E_INVALID_GROUP : (!flex && ver < 3 && nm > 0) ? perr[0] : E_NONE;
    if (flex)
    {
        putI32(o, 0); // throttle_time_ms
        putI16(o, topErr); // error_code
        putCArrLen(o, cast(int) nm); // members
        foreach (i; 0 .. nm)
        {
            putCStr(o, mids[i]); // member_id
            putCStrNull(o, giis[i], giiNull[i]); // group_instance_id
            putI16(o, perr[i]); // member error_code
            putTaggedFields(o); // member tagged fields
        }
        putTaggedFields(o); // response tagged fields
        return;
    }
    if (ver >= 1)
        putI32(o, 0); // throttle_time_ms (LeaveGroup: v1+)
    putI16(o, topErr); // error_code
    if (ver >= 3)
    {
        putI32(o, cast(int) nm); // members
        foreach (i; 0 .. nm)
        {
            putStr(o, mids[i]); // member_id
            if (giiNull[i])
                putI16(o, -1); // group_instance_id = null
            else
                putStr(o, giis[i]);
            putI16(o, perr[i]); // member error_code
        }
    }
}
/// DescribeConfigs (v0-v3): of a topic what it has of its own, else the standard; of a broker nothing.
private void handleDescribeConfigs(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    static struct Of
    {
        byte type;
        const(char)[] name;
        bool every;
        bool[const(char)[]] keys;
    }

    auto ctx = tKafkaCtx; // (taken before anything yields)
    immutable denied = !authorize(ctx, KRES_CLUSTER, "kafka-cluster", KOP_DESCRIBE);
    Of[] all;
    foreach (_; 0 .. safeCount(r.i32()))
    {
        Of x;
        x.type = r.i8();
        x.name = r.str();
        immutable n = r.i32();
        x.every = n < 0;
        foreach (_2; 0 .. n < 0 ? 0 : safeCount(n))
        {
            auto key = r.str();
            if (!r.ok)
                break;
            x.keys[key] = true;
        }
        if (!r.ok)
            break;
        all ~= x;
    }
    immutable others = ver >= 1 && r.ok && r.i8() != 0; // (where else each could come from)
    putI32(o, 0); // throttle_time_ms
    putI32(o, cast(int) all.length);
    foreach (ref x; all)
    {
        short error;
        string why;
        if (denied)
            error = E_CLUSTER_AUTH_FAILED;
        else if (x.type == 2)
        {
            if (!validTopic(x.name))
            {
                error = E_INVALID_TOPIC;
                why = badTopicName(x.name);
            }
            else if (!topicHas(x.name, 0))
                error = E_UNKNOWN_TOPIC;
        }
        else if (x.type == 4 || x.type == 8)
        {
            immutable id = kafkaInt(x.name);
            if (x.name.length && id < 0)
            {
                error = E_INVALID_REQUEST;
                why = "Broker id must be an integer, but it is: " ~ x.name.idup;
            }
        }
        else
        {
            error = E_INVALID_REQUEST;
            why = "Unsupported resource type: " ~ numText(x.type);
        }
        putI16(o, error);
        putStr(o, why); // (never null, as Kafka)
        o.appendByte(cast(char) x.type);
        putStr(o, x.name);
        immutable at = o.length;
        int n;
        putI32(o, 0);
        if (error == E_NONE && x.type == 2)
        {
            auto own = topicConfs(x.name);
            foreach (ref c; CONFS)
                if (x.every || c.name in x.keys)
                {
                    auto v = c.name in own;
                    putConfigEntry(o, ver, c, v is null ? null : *v, v !is null, others);
                    n++;
                }
        }
        patchI32(o, at, n);
    }
}

private long kafkaInt(scope const(char)[] s) nothrow
{
    import std.conv : to;

    try
        return s.to!int;
    catch (Exception)
        return -1;
}

/// What is told of a topic's name that may not be.
private string badTopicName(scope const(char)[] t) nothrow
{
    return "Topic name is invalid: " ~ (!t.length ? "the empty string is not allowed" : t == "." || t == ".." ? "'" ~ t.idup ~ "' is not allowed"
            : t.length > KAFKA_MAX_TOPIC ? "the length of '" ~ t.idup ~ "' is longer than the max allowed length " ~ numText(KAFKA_MAX_TOPIC)
            : "'" ~ t.idup ~ "' contains one or more characters other than ASCII alphanumerics, '.', '_' and '-'");
}

/// One configuration, of its own or the standard.
private void putConfigEntry(ref ByteBuffer o, short ver, const ref Conf c, scope const(char)[] own, bool has, bool others) @nogc nothrow
{
    enum byte OF_TOPIC = 1, STANDARD = 5;
    putStr(o, c.name);
    putStr(o, has ? own : c.standard);
    o.appendByte(0); // read_only
    o.appendByte(ver == 0 ? !has : has ? OF_TOPIC : STANDARD); // is_default (v0), config_source
    o.appendByte(0); // is_sensitive
    if (ver >= 1)
    {
        putI32(o, others ? has + (c.broker !is null) : 0);
        if (others && has)
        {
            putStr(o, c.name);
            putStr(o, own);
            o.appendByte(OF_TOPIC);
        }
        if (others && c.broker !is null)
        {
            putStr(o, c.broker);
            putStr(o, c.standard);
            o.appendByte(STANDARD);
        }
    }
    if (ver >= 3)
    {
        o.appendByte(c.type);
        putI16(o, -1); // documentation
    }
}

/// True if the group has any committed offsets (HLEN kafka.cg.<group> > 0).
private bool groupExists(scope const(char)[] group) nothrow @trusted
{
    if (gKafkaExec is null)
        return false;
    static ByteBuffer keyb, rb;
    groupOffKey(group, keyb);
    const(char)[][2] a = ["hlen", cast(const(char)[]) keyb.data];
    gKafkaExec(a[], rb);
    auto d = rb.data;
    return d.length >= 3 && d[0] == ':' && d[1] != '0'; // :N\r\n with N>0
}

/// DescribeGroups (v0-v4): a group with committed offsets is "Empty" (our group
/// model doesn't persist live membership), an unknown group is "Dead". Members
/// are reported empty; the inspector derives partitions from OffsetFetch.
private void handleDescribeGroups(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    immutable ngroups = safeCount(r.i32());
    // STACK-local: the ops below hop cross-shard and yield; a shared static
    // would be clobbered by another connection during the park.
    auto groups = roomFor!(const(char)[])(r, ngroups);
    size_t ng;
    foreach (_; 0 .. ngroups)
    {
        if (!r.ok)
            break;
        auto g = r.str();
        if (ng < groups.length && r.ok)
            groups[ng++] = g;
    }
    bool wantAuthz = false;
    if (ver >= 3 && r.ok)
    {
        immutable f = r.i8(); // include_authorized_operations (v3+)
        if (r.ok)
            wantAuthz = f != 0;
        else
            r.ok = true;
    }
    if (ver >= 1)
        putI32(o, 0); // throttle_time_ms
    putI32(o, cast(int) ng); // groups count
    foreach (i; 0 .. ng)
    {
        if (!authorize(ctx, KRES_GROUP, groups[i], KOP_DESCRIBE))
        {
            putI16(o, E_GROUP_AUTH_FAILED); // error_code
            putStr(o, groups[i]); // group_id
            putStr(o, ""); // group_state
            putStr(o, ""); // protocol_type
            putStr(o, ""); // protocol_data
            putI32(o, 0); // members
            if (ver >= 3)
                putI32(o, int.min); // authorized_operations (denied/not requested)
            continue;
        }
        static ByteBuffer req, rep; // TLS: consumed synchronously per hop
        req.clear();
        req.appendByte(cast(char) KGOP_DESCRIBE);
        putStr(req, groups[i]);
        bool live = kgOp(groups[i], cast(const(ubyte)[]) req.data, rep);
        Rd rr = Rd(cast(const(ubyte)[]) rep.data);
        if (live)
            cast(void) rr.i16(); // FSM error (always NONE)
        immutable st = live ? rr.i8() : 0;
        immutable gen = live ? rr.i32() : 0;
        auto proto = live ? rr.str() : null;
        auto ptype = live ? rr.str() : null;
        immutable nmRaw = live ? rr.i32() : 0;
        immutable nmemb = nmRaw < 0 ? 0 : nmRaw;
        cast(void) gen;
        // a group with no live members but committed offsets is "Empty";
        // fully unknown is "Dead"
        immutable dead = nmemb == 0 && st == 0 && !groupExists(groups[i]);
        putI16(o, E_NONE); // error_code
        putStr(o, groups[i]); // group_id
        putStr(o, dead ? "Dead" : groupState(st)); // group_state
        putStr(o, nmemb ? ptype : (dead ? "" : "consumer")); // protocol_type
        putStr(o, nmemb ? proto : ""); // protocol_data
        putI32(o, nmemb); // members
        foreach (_; 0 .. nmemb)
        {
            auto mid = rr.str();
            immutable gN = rr.i8() != 0;
            auto gii = rr.str();
            auto cid = rr.str();
            auto meta = rr.bytesI32();
            auto assign = rr.bytesI32();
            putStr(o, mid); // member_id
            if (ver >= 4)
            {
                if (gN)
                    putI16(o, -1); // group_instance_id = null
                else
                    putStr(o, gii);
            }
            putStr(o, cid.length ? cid : mid); // client_id (recorded at join)
            putStr(o, ""); // client_host (not tracked)
            putBytesI32(o, meta, false); // member_metadata
            putBytesI32(o, assign, false); // member_assignment
        }
        if (ver >= 3)
        {
            // INT32_MIN = "not requested" (clients must see NULL); when
            // requested: READ+DELETE+DESCRIBE — the group ops we allow
            enum int GROUP_OPS = (1 << 3) | (1 << 6) | (1 << 8);
            putI32(o, wantAuthz ? GROUP_OPS : int.min);
        }
    }
}

private void handleFindCoordinator(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    // request: [key string] (v0); v1+ adds [key_type i8]. Ignored — the
    // single-node broker is always its own group/txn coordinator.
    if (isFlexible(API_FIND_COORDINATOR, ver)) // v3 (single key; v4+ batches keys)
    {
        cast(void) r.cstr(); // key (compact string)
        cast(void) r.i8(); // key_type
        putI32(o, 0); // throttle_time_ms
        putI16(o, E_NONE); // error_code
        putCStrNull(o, null, true); // error_message = null
        putI32(o, 0); // node_id = us
        putCStr(o, gKafkaHost);
        putI32(o, tKafkaAdvPort);
        putTaggedFields(o);
        return;
    }
    cast(void) r.str();
    if (ver >= 1)
        cast(void) r.i8();
    if (ver >= 1)
        putI32(o, 0); // throttle_time_ms
    putI16(o, E_NONE); // error_code
    if (ver >= 1)
        putI16(o, -1); // error_message = null
    putI32(o, 0); // node_id = us
    putStr(o, gKafkaHost);
    putI32(o, tKafkaAdvPort);
}

// Topic registry: created topics live in the hash `kafka.topics`, field=name,
// value=partition count. This gives topic EXISTENCE (an unregistered topic with
// no data is UNKNOWN — so an inspector sees it missing) plus the exact created
// partition count. Auto-create is OFF: clients CreateTopics before producing.
private enum string KAFKA_TOPIC_REGISTRY = "kafka.topics";

/// `only`: if there is none. True: there was none.
private bool registerTopic(scope const(char)[] topic, int nparts, bool only = false) nothrow @trusted
{
    import core.stdc.stdio : snprintf;

    if (gKafkaExec is null)
        return false;
    static ByteBuffer rb;
    char[16] nb = void;
    immutable k = snprintf(nb.ptr, nb.length, "%d", nparts);
    const(char)[][4] a = [only ? "hsetnx" : "hset", KAFKA_TOPIC_REGISTRY, topic,
        cast(const(char)[]) nb[0 .. (k > 0 ? k : 0)]];
    gKafkaExec(a[], rb);
    return rb.length > 1 && rb.data[0] == ':' && rb.data[1] == '1';
}

/// Registered partition count for a topic, or -1 if not in the registry.
private int registeredTopicPartitions(scope const(char)[] topic) nothrow @trusted
{
    if (gKafkaExec is null || !validTopic(topic))
        return -1;
    static ByteBuffer rb;
    const(char)[][3] a = ["hget", KAFKA_TOPIC_REGISTRY, topic];
    gKafkaExec(a[], rb);
    auto d = rb.data;
    if (d.length < 4 || d[0] != '$' || d[1] == '-')
        return -1; // nil = not registered
    size_t i = 1;
    long blen = 0;
    while (i < d.length && d[i] >= '0' && d[i] <= '9')
        blen = blen * 10 + (d[i++] - '0');
    if (i + 2 > d.length)
        return -1;
    i += 2; // \r\n
    long v = 0;
    size_t got = 0;
    while (i < d.length && d[i] >= '0' && d[i] <= '9' && got < blen)
    {
        v = v * 10 + (d[i++] - '0');
        got++;
    }
    return got ? cast(int) v : -1;
}

/// CreateTopics (v0-v4): register each topic's partition count. Auto-create is
/// off, so this is how a topic comes into existence.
private enum short E_INVALID_CONFIG = 40;

private void handleCreateTopics(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    // A denial must NOT short-circuit: CreateTopics carries ONE RESULT PER
    // REQUESTED TOPIC, so an empty array leaves the client with no topics array
    // at all (librdkafka: "CreateTopics_result_topics returned NULL"). Parse as
    // usual and answer every requested topic with the auth error instead.
    immutable ntopics = safeCount(r.i32());
    // STACK-local (not TLS static): registerTopic below hops cross-shard and
    // yields; a shared static would be clobbered by another connection's
    // handleCreateTopics during the park, registering the wrong topic.
    auto names = roomFor!(const(char)[])(r, ntopics);
    auto nparts = new int[names.length];
    auto errs = new short[names.length];
    auto whys = new string[names.length];
    // per-topic configs, flattened (slices point into the stable request buf)
    auto cfgFrom = new size_t[names.length];
    auto cfgCount = new size_t[names.length];
    const(char)[][] cfgNames, cfgVals;
    size_t ncfgAll;
    size_t nt;
    size_t[const(char)[]] nth;
    foreach (_; 0 .. ntopics)
    {
        if (!r.ok)
            break;
        auto name = r.str();
        immutable np = r.i32(); // num_partitions (-1 = from assignments / default)
        cast(void) r.i16(); // replication_factor
        immutable nassign = safeCount(r.i32());
        foreach (_2; 0 .. nassign)
        {
            if (!r.ok)
                break;
            cast(void) r.i32(); // partition_index
            immutable nb = safeCount(r.i32());
            foreach (_3; 0 .. nb)
                cast(void) r.i32(); // broker id
        }
        // manual replica assignment: num_partitions is -1 on the wire and the
        // partition count is the assignment count (0081 creates 22 this way)
        immutable effNp = np > 0 ? np : (nassign > 0 ? nassign : np);
        short terr = E_NONE;
        string why;
        immutable cfrom = ncfgAll;
        immutable ncfg = safeCount(r.i32());
        foreach (_2; 0 .. ncfg)
        {
            if (!r.ok)
                break;
            auto cname = r.str(); // config name
            auto cval = r.str(); // config value (nullable)
            if (!r.ok || terr)
                continue;
            auto what = confOf(cname);
            string v;
            why = what is null ? "Unknown topic config name: " ~ cname.idup
                : cval is null ? "Null value not supported for topic configs: " ~ what.name : wrongConf(*what, cval, v);
            if (why !is null)
            {
                terr = E_INVALID_CONFIG;
                continue;
            }
            cfgNames ~= what.name;
            cfgVals ~= v;
            ncfgAll++;
        }
        if (nt < names.length && r.ok)
        {
            names[nt] = name;
            whys[nt] = why;
            errs[nt] = !authorizeTopic(ctx, name, KOP_CREATE) ? E_CLUSTER_AUTH_FAILED
                : (validTopic(name) ? terr : E_INVALID_TOPIC);
            if (!errs[nt] && nassign == 0 && (np == 0 || np < -1))
                errs[nt] = E_INVALID_PARTITIONS;
            if (auto k = name in nth) // (neither of them is made)
                errs[*k] = errs[nt] = E_INVALID_REQUEST;
            else
                nth[name] = nt;
            immutable c = effNp > 0 ? effNp : cast(int) KAFKA_PARTITIONS;
            nparts[nt] = c > KAFKA_MAX_PARTITIONS ? KAFKA_MAX_PARTITIONS : c; // cap
            cfgFrom[nt] = cfrom;
            cfgCount[nt] = ncfgAll - cfrom;
            nt++;
        }
    }
    cast(void) r.i32(); // timeout_ms
    immutable validateOnly = ver >= 1 && r.ok && r.i8() != 0;
    foreach (i; 0 .. nt) // (one that is denied has its error)
        if (errs[i] == E_NONE)
        {
            if (topicHas(names[i], 0) || (!validateOnly && !registerTopic(names[i], nparts[i], true)))
                errs[i] = E_TOPIC_EXISTS;
            else if (!validateOnly)
            {
                // persist the topic's declared configs (kafka.tcfg.<topic>)
                foreach (k; cfgFrom[i] .. cfgFrom[i] + cfgCount[i])
                {
                    if (gKafkaExec is null)
                        break;
                    static ByteBuffer ckey, crb;
                    topicCfgKey(names[i], ckey);
                    const(char)[][4] a = ["hset", cast(const(char)[]) ckey.data,
                        cfgNames[k], cfgVals[k]];
                    gKafkaExec(a[], crb);
                }
            }
        }
    if (ver >= 2)
        putI32(o, 0); // throttle_time_ms
    putI32(o, cast(int) nt); // topics count
    foreach (i; 0 .. nt)
    {
        putStr(o, names[i]);
        putI16(o, errs[i]); // error_code
        if (ver >= 1)
        {
            ByteBuffer m;
            if (errs[i] == E_TOPIC_EXISTS)
            {
                m.append("Topic '");
                m.append(names[i]);
                m.append("' already exists.");
            }
            else if (errs[i] == E_INVALID_PARTITIONS)
                m.append("Number of partitions was set to an invalid non-positive value.");
            else if (errs[i] == E_INVALID_REQUEST)
                m.append("Duplicate topic name.");
            else if (errs[i] == E_INVALID_CONFIG)
                m.append(whys[i]);
            else if (errs[i] == E_INVALID_TOPIC)
                m.append(badTopicName(names[i]));
            if (m.length)
                putStr(o, cast(const(char)[]) m.data);
            else
                putI16(o, -1); // error_message = null
        }
    }
}

/// AlterConfigs (v0-v1): the topic has these and no others. IncrementalAlterConfigs (v0): one set (0), taken away (1), added to
/// (2) or taken out of (3) a list. What is wrong with one of a topic changes none of them. Of other than topics nothing is kept.
private void handleAlterConfigs(ref Rd r, bool step, ref ByteBuffer o) nothrow @trusted
{
    static struct Change
    {
        const(char)[] name, value;
        byte op;
        bool none;
    }

    static struct Of
    {
        byte type;
        const(char)[] name;
        Change[] asked;
        short error;
        string why;
    }

    auto ctx = tKafkaCtx; // (taken before anything yields)
    immutable denied = !authorize(ctx, KRES_CLUSTER, "kafka-cluster", KOP_ALTER_CONFIGS);
    Of[] all;
    foreach (_; 0 .. safeCount(r.i32()))
    {
        Of x;
        x.type = r.i8();
        x.name = r.str();
        foreach (_2; 0 .. safeCount(r.i32()))
        {
            Change c;
            c.name = r.str();
            if (step)
                c.op = r.i8();
            c.value = r.str();
            c.none = c.value is null;
            if (!r.ok)
                break;
            x.asked ~= c;
        }
        if (!r.ok)
            break;
        all ~= x;
    }
    immutable look = r.ok && r.i8() != 0;
    static const(char)[] known(ref Of x) => cast(char) x.type ~ x.name;
    size_t[const(char)[]] times;
    foreach (ref x; all)
        if (auto n = known(x) in times)
            ++*n;
        else
            times[known(x)] = 1;
    foreach (ref x; all)
    {
        void no(int e, string why)
        {
            x.error = cast(short) e;
            x.why = why;
        }

        if (denied)
            no(E_CLUSTER_AUTH_FAILED, null);
        else if (times[known(x)] > 1)
            no(E_INVALID_REQUEST, "Each resource must appear at most once.");
        else if (x.type == 4 || x.type == 8) // (of a broker: nothing to keep)
            continue;
        else if (x.type != 2)
            no(E_INVALID_REQUEST, "Unknown resource type " ~ numText(x.type));
        else if (!validTopic(x.name) || !topicHas(x.name, 0))
            no(E_UNKNOWN_TOPIC, "The topic '" ~ x.name.idup ~ "' does not exist.");
        else
        {
            bool[const(char)[]] named;
            foreach (ref c; x.asked)
            {
                if (c.name in named)
                    no(E_INVALID_REQUEST, "Error due to duplicate config keys");
                named[c.name] = true;
            }
            foreach (ref c; x.asked)
                if (!x.error && c.none && c.op != 1)
                    no(E_INVALID_REQUEST, "Null value not supported for : " ~ c.name.idup);
            if (x.error)
                continue;
            auto had = topicConfs(x.name);
            string[string] now;
            if (step)
                foreach (k, v; had)
                    now[k] = v;
            foreach (ref c; x.asked)
            {
                auto what = confOf(c.name);
                if (what is null)
                {
                    no(E_INVALID_CONFIG, "Unknown topic config name: " ~ c.name.idup);
                    break;
                }
                if (c.op == 1)
                {
                    now.remove(what.name);
                    continue;
                }
                if (c.op < 0 || c.op > 3)
                {
                    no(-1, null);
                    break;
                }
                string v;
                const(char)[] to = c.value;
                if (c.op >= 2)
                {
                    if (what.type != ConfType.list)
                    {
                        no(E_INVALID_CONFIG, "Can't " ~ (c.op == 2 ? "APPEND" : "SUBTRACT") ~ " to key " ~ what.name
                                ~ " because its type is not LIST.");
                        break;
                    }
                    auto of = what.name in now;
                    to = changed(of is null ? what.standard : *of, c.value, c.op == 3);
                }
                if (auto why = wrongConf(*what, to, v))
                {
                    no(E_INVALID_CONFIG, why);
                    break;
                }
                now[what.name] = v;
            }
            if (!x.error && !look)
                keepConfs(x.name, had, now);
        }
    }
    putI32(o, 0); // throttle_time_ms
    putI32(o, cast(int) all.length);
    foreach (ref x; all)
    {
        putI16(o, x.error);
        putStrNull(o, x.why);
        o.appendByte(cast(char) x.type);
        putStr(o, x.name);
    }
}

private string numText(long n) nothrow
{
    import std.conv : to;

    try
        return n.to!string;
    catch (Exception)
        return null;
}

private void putStrNull(ref ByteBuffer o, scope const(char)[] s) @nogc nothrow
{
    if (s is null)
        putI16(o, -1);
    else
        putStr(o, s);
}

/// (As wrongValue, and with what this server has not.)
private string wrongConf(const ref Conf c, scope const(char)[] given, out string stored) nothrow
{
    auto why = wrongValue(c, given, stored);
    return why is null && c.name == "remote.storage.enable" && stored == "true"
        ? "Tiered Storage functionality is disabled in the broker. Topic cannot be configured with remote log storage." : why;
}

/// What the topic has of its own.
private string[string] topicConfs(scope const(char)[] topic) nothrow @trusted
{
    string[string] r;
    ByteBuffer key, rb;
    topicCfgKey(topic, key);
    const(char)[][2] a = ["hgetall", cast(const(char)[]) key.data];
    gKafkaExec(a[], rb);
    auto fs = Bulks(cast(const(ubyte)[]) rb.data);
    const(char)[] f, v;
    while (fs.next(f) && fs.next(v))
        r[f.idup] = v.idup;
    return r;
}

private void keepConfs(scope const(char)[] topic, string[string] had, string[string] now) nothrow @trusted
{
    ByteBuffer key, rb;
    topicCfgKey(topic, key);
    auto k = cast(const(char)[]) key.data;
    const(char)[][] away = ["hdel", k], put = ["hset", k];
    foreach (n, v; had)
        if (n !in now)
            away ~= n;
    foreach (n, v; now)
        if (auto was = n in had)
        {
            if (*was != v)
                put ~= [n, v];
        }
        else
            put ~= [n, v];
    if (put.length > 2)
        gKafkaExec(put, rb);
    if (away.length > 2)
        gKafkaExec(away, rb);
}

/// DeleteRecords (v0-v1, KIP-107): advance a partition's log start offset,
/// dropping the truncated head records. offset -1 = truncate to the high
/// watermark; past-the-end/negative = OFFSET_OUT_OF_RANGE(1).
/// The messages of a partition before the number `upTo` go (-1: all there are). The number of its first one then; -1: there is no
/// such number, -2: it could not be done.
private long throwAway(scope const(char)[] topic, int part, long upTo) nothrow @trusted
{
    import dreads.amqp : Names, settled;

    ByteBuffer kb, bb, rb;
    partKey(topic, part, kb);
    baseKey(topic, part, bb);
    auto key = cast(const(char)[]) kb.data;
    auto alone = Names(true, key, null); // (two at a time would both count from where it began before)
    if (atomicLoad(gKafkaTruncEpoch) == 0)
    {
        const(char)[][3] a = ["set", "kafka.cut", "1"]; // (known at the next start)
        gKafkaExec(a[], rb);
        if (!rb.length || rb.data[0] == '-')
            return -2;
        settled(); // (it is in the log before what it tells of)
        atomicOp!"+="(gKafkaTruncEpoch, 1);
    }
    if (!noneFromZero())
        return -2;
    long len;
    size_t hops;
    immutable base = extent(key, len, hops);
    immutable want = upTo == -1 ? base + len : upTo;
    if (want < 0 || want > base + len)
        return -1;
    if (want <= base)
        return base;
    return gKafkaCut(key, cast(const(char)[]) bb.data, want - base, want) ? want : -2;
}

/// (at the partition's home, and with it held) See gKafkaCut. To `o`: done?
package void cutApply(scope const(char)[] key, long drop, long base, ref ByteBuffer o) nothrow
{
    import core.stdc.stdio : snprintf;

    ByteBuffer bb, rb;
    baseKeyOf(key, bb);
    char[24] a = void, b = void;
    const(char)[][4] t = ["ltrim", key, cast(const(char)[]) a[0 .. snprintf(a.ptr, a.length, "%lld", drop)], "-1"];
    const(char)[][3] n = ["set", cast(const(char)[]) bb.data, cast(const(char)[]) b[0 .. snprintf(b.ptr, b.length, "%lld", base)]];
    gKafkaExec(t[], rb);
    gKafkaExec(n[], rb);
    putI16(o, rb.length && rb.data[0] == '+' ? 0 : 1);
}

// --- retention.ms and retention.bytes -------------------------------------

/// How many bytes a partition has: what was counted once is not counted again.
private struct Sized
{
    long begin, end, bytes;
    ulong topics; /// topicsAt() then
}

/// Every now and then, by one fiber of the whole server (with raft: of who leads): of each topic whose cleanup.policy has
/// "delete", what is older than retention.ms or more than retention.bytes goes, from the first message on; one that is to stay
/// keeps those after it. (Kafka does so segment by segment: here each message is one.)
public void kafkaThrowOld() nothrow @trusted
{
    import vibe.core.core : yield;

    static Sized[string] sizes; // (of those with a limit in bytes)
    static ulong seen;
    if (gKafkaExec is null || gKafkaCut is null)
        return;
    kafkaReady();
    immutable term = gTxnTerm is null ? 0 : gTxnTerm();
    ByteBuffer rb;
    const(char)[][2] a = ["hgetall", KAFKA_TOPIC_REGISTRY];
    gKafkaExec(a[], rb);
    TxnPart[] topics; // (and how many they have)
    {
        auto all = Bulks(cast(const(ubyte)[]) rb.data);
        const(char)[] t, n;
        while (all.next(t) && all.next(n))
            topics ~= TxnPart(t.idup, cast(int) plainNumber(n));
    }
    if (seen != topicsAt())
    {
        sizes = null; // (also of those that are no more)
        seen = topicsAt();
    }
    foreach (ref x; topics)
    {
        auto conf = topicConfs(x.topic);
        long of(string name) nothrow
        {
            auto v = name in conf;
            return v is null || !v.length || (*v)[0] == '-' ? -1 : plainNumber(*v);
        }

        immutable age = of("retention.ms"), keep = of("retention.bytes");
        if (age < 0 && keep < 0)
            continue;
        if (auto policy = "cleanup.policy" in conf)
        {
            if (!hasWord(*policy, "delete"))
                continue;
        }
        foreach (p; 0 .. x.part > KAFKA_MAX_PARTITIONS ? KAFKA_MAX_PARTITIONS : x.part)
        {
            if (gTxnTerm !is null && gTxnTerm() != term)
                return; // (another one leads)
            throwOld(x.topic, p, age, keep, sizes);
            try
                yield();
            catch (Exception)
                return;
        }
    }
}

private void throwOld(string topic, int part, long age, long keep, ref Sized[string] sizes) nothrow @trusted
{
    import dreads.amqp : Names;
    import dreads.kafkagroup : KGOP_OLD;
    import vibe.core.core : yield;

    ByteBuffer kb, req, rep;
    partKey(topic, part, kb);
    auto key = cast(const(char)[]) kb.data;
    auto alone = Names(true, key, null); // (what is counted is what goes: the topic is not another one meanwhile)
    long len, bytes;
    size_t hops;
    long base = extent(key, len, hops);

    /// How many may go; false: it is not known.
    bool look(long from, long before, long spare, out long n, out bool more) nothrow
    {
        req.clear();
        req.appendByte(cast(char) KGOP_OLD);
        putStr(req, key);
        putI64(req, from);
        putI64(req, before);
        putI64(req, spare);
        gKafkaGroupHop(key, cast(const(ubyte)[]) req.data, rep);
        Rd r = Rd(cast(const(ubyte)[]) rep.data);
        cast(void) r.i16();
        n = r.i64();
        bytes = r.i64();
        more = r.i8() != 0;
        try
            yield(); // (each piece is about 1 ms)
        catch (Exception)
            return false;
        return r.ok;
    }

    long n;
    bool more = len > 0 && age >= 0;
    while (more)
    {
        if (!look(0, unixNow() - age, long.max, n, more))
            return;
        if (n && throwAway(topic, part, base + n) < base + n)
            return;
        base += n;
        len -= n;
    }
    if (keep < 0)
        return;
    immutable now = topicsAt();
    Sized s = {base, base, 0, now};
    if (auto was = topic ~ "/" ~ numText(part) in sizes)
        if (was.topics == now && was.begin == base && was.end <= base + len)
            s = *was;
    do
    {
        if (!look(s.end - base, long.min, long.max, n, more))
            return;
        s.end += n;
        s.bytes += bytes;
    }
    while (more);
    more = s.bytes > keep;
    while (more)
    {
        if (!look(0, long.min, s.bytes - keep, n, more))
            return;
        if (n && throwAway(topic, part, base + n) < base + n)
            return;
        base += n;
        s.begin = base;
        s.bytes -= bytes;
    }
    sizes[topic ~ "/" ~ numText(part)] = s;
}

private void handleDeleteRecords(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    import core.atomic : atomicOp;
    import core.stdc.stdio : snprintf;

    // Denial answers EVERY requested partition (one result per partition).
    immutable denied = !authorize(ctx, KRES_CLUSTER, "kafka-cluster", KOP_DELETE);
    immutable ntopics = safeCount(r.i32());
    putI32(o, 0); // throttle_time_ms (v0+)
    immutable tOff = o.length;
    putI32(o, ntopics);
    int et = 0;
    foreach (_; 0 .. ntopics)
    {
        if (!r.ok)
            break;
        auto topic = r.str();
        immutable nparts = safeCount(r.i32());
        if (!r.ok)
            break;
        putStr(o, topic);
        immutable pOff = o.length;
        putI32(o, nparts);
        et++;
        int ep = 0;
        foreach (_2; 0 .. nparts)
        {
            if (!r.ok)
                break;
            immutable part = r.i32();
            immutable target = r.i64();
            if (!r.ok)
                break;
            long low = -1;
            short err = E_NONE;
            if (denied)
                err = E_CLUSTER_AUTH_FAILED; // answer the error, delete nothing
            else if (!topicHas(topic, part))
                err = E_UNKNOWN_TOPIC;
            else
            {
                low = throwAway(topic, part, target);
                if (low < 0)
                    err = low == -1 ? E_OFFSET_OUT_OF_RANGE : TX_LOAD_FAILED;
                if (err)
                    low = -1;
            }
            putI32(o, part);
            putI64(o, low); // low_watermark
            putI16(o, err);
            ep++;
        }
        patchI32(o, pOff, ep);
    }
    patchI32(o, tOff, et);
}

/// CreatePartitions (v0-v1): grow a registered topic's partition count. The
/// registry is the source of truth; unknown topic = 3, shrink/same = 37
/// (INVALID_PARTITIONS), growth re-registers the new count (capped).
private void handleCreatePartitions(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    // Denial answers EVERY requested topic (one result per topic is required).
    immutable denied = !authorize(ctx, KRES_CLUSTER, "kafka-cluster", KOP_ALTER);
    immutable ntopics = safeCount(r.i32());
    auto names = roomFor!(const(char)[])(r, ntopics);
    auto counts = new int[names.length];
    auto errs = new short[names.length];
    size_t nt;
    foreach (_; 0 .. ntopics)
    {
        if (!r.ok)
            break;
        auto name = r.str();
        immutable cnt = r.i32(); // new total partition count
        immutable nassign = r.i32(); // assignments: nullable array (-1 = null)
        if (nassign > 0)
            foreach (_2; 0 .. safeCount(nassign))
            {
                if (!r.ok)
                    break;
                immutable nb = safeCount(r.i32()); // broker_ids per new partition
                foreach (_3; 0 .. nb)
                    cast(void) r.i32();
            }
        if (nt < names.length && r.ok)
        {
            names[nt] = name;
            counts[nt] = cnt;
            nt++;
        }
    }
    cast(void) r.i32(); // timeout_ms
    immutable validateOnly = r.ok && r.i8() != 0;
    foreach (i; 0 .. nt)
    {
        if (denied)
        {
            errs[i] = E_CLUSTER_AUTH_FAILED; // answer the error, alter nothing
            continue;
        }
        immutable cur = registeredTopicPartitions(names[i]);
        if (!validTopic(names[i]) || cur < 0)
            errs[i] = E_UNKNOWN_TOPIC;
        else if (counts[i] <= cur)
            errs[i] = 37; // INVALID_PARTITIONS
        else
        {
            errs[i] = E_NONE;
            if (!validateOnly)
            {
                immutable c = counts[i] > KAFKA_MAX_PARTITIONS
                    ? KAFKA_MAX_PARTITIONS : counts[i];
                registerTopic(names[i], c);
            }
        }
    }
    putI32(o, 0); // throttle_time_ms (v0+)
    putI32(o, cast(int) nt); // results
    foreach (i; 0 .. nt)
    {
        putStr(o, names[i]);
        putI16(o, errs[i]);
        putI16(o, -1); // error_message = null
    }
}

// Topic configs (IncrementalAlterConfigs) live in a per-topic hash
// `kafka.tcfg.<topic>`, field = config name, value = config value. Only
// storage + the compaction gate read them; DescribeConfigs keeps its static
// defaults (extend-only).
private void topicCfgKey(scope const(char)[] topic, ref ByteBuffer keyb) nothrow @trusted
{
    keyb.clear();
    keyb.append("kafka.tcfg.");
    keyb.append(topic);
}

/// HGET one topic config into vb; false when unset.
private bool topicCfgGet(scope const(char)[] topic, scope const(char)[] name,
        ref ByteBuffer vb) nothrow @trusted
{
    vb.clear();
    if (gKafkaExec is null)
        return false;
    static ByteBuffer keyb, rb;
    topicCfgKey(topic, keyb);
    const(char)[][3] a = ["hget", cast(const(char)[]) keyb.data, name];
    gKafkaExec(a[], rb);
    auto d = rb.data;
    if (d.length < 4 || d[0] != '$' || d[1] == '-')
        return false;
    size_t i = 1;
    long blen = 0;
    while (i < d.length && d[i] >= '0' && d[i] <= '9')
        blen = blen * 10 + (d[i++] - '0');
    if (i + 2 > d.length || i + 2 + blen > d.length)
        return false;
    i += 2;
    vb.append(cast(const(char)[]) d[i .. i + cast(size_t) blen]);
    return true;
}

/// Per-shard cache of the compaction gate.
///
/// `kafka.tcfg.<topic>` is a process-global key: it hashes to ONE shard, so
/// every other shard reaches across for it. Once partition routing landed that
/// became the ONLY thing still crossing shards — measured over a 1M-record
/// produce run at --shards 4, routing on: 3295 of 3296 remote keyspace
/// executions were this HGET, against ZERO for the partition logs.
///
/// Cached per shard with a short TTL rather than a broadcast invalidation.
/// cleanup.policy changes through an admin call, and a bounded second of
/// staleness on other shards is worth taking a cross-shard hop off every
/// Produce request. (The topic registry next door already caches per shard with
/// no expiry at all; this is the more conservative version of the same trick.)
private enum long KAFKA_TCFG_CACHE_MS = 1000;
private enum size_t KAFKA_TCFG_CACHE_MAX = 4096; // bound the per-shard table
private struct CompactEntry
{
    bool compacted;
    long atMs;
}

private CompactEntry[string] tCompactCache; // TLS: one per shard thread

/// Does cleanup.policy contain "compact"? (comma-separated list semantics)
private bool topicCompacted(scope const(char)[] topic) nothrow @trusted
{
    immutable now = kMonoMs();
    try
    {
        if (auto e = topic in tCompactCache)
        {
            if (now - e.atMs < KAFKA_TCFG_CACHE_MS)
                return e.compacted;
        }
    }
    catch (Exception)
    {
    }
    immutable r = topicCompactedUncached(topic);
    try
    {
        if (tCompactCache.length >= KAFKA_TCFG_CACHE_MAX)
            tCompactCache.clear(); // pathological topic churn: start over
        tCompactCache[topic.idup] = CompactEntry(r, now);
    }
    catch (Exception)
    {
    }
    return r;
}

private bool topicCompactedUncached(scope const(char)[] topic) nothrow @trusted
{
    static ByteBuffer vb;
    if (!topicCfgGet(topic, "cleanup.policy", vb))
        return false;
    auto v = cast(const(char)[]) vb.data;
    return hasWord(v, "compact");
}

/// (of a list whose words were looked at when it was set: none is part of another)
private bool hasWord(scope const(char)[] list, string word) nothrow @nogc pure @safe
{
    for (size_t i; i + word.length <= list.length; i++)
        if (list[i .. i + word.length] == word)
            return true;
    return false;
}

// --- Kafka ACL admin (KIP-140): CreateAcls(30)/DescribeAcls(29)/DeleteAcls(31)
// v0-v1, LITERAL+PREFIXED patterns. Bindings live in the keyspace hash
// `kafka.acls`, field = type\x1f pattern\x1f name\x1f principal\x1f host\x1f
// op\x1f perm — routed like any key, AOF-persisted for free. This is the
// ADMIN surface (store + filter semantics); broker-side enforcement is a
// separate (gated) concern.
private enum string KAFKA_ACL_KEY = "kafka.acls";

private struct KAclBinding
{
    byte rtype;
    byte pattern;
    const(char)[] name;
    const(char)[] principal;
    const(char)[] host;
    byte op;
    byte perm;
}

/// Serialize a binding into the hash-field form.
private void aclField(const ref KAclBinding b, ref ByteBuffer o) nothrow
{
    o.clear();
    o.appendByte(cast(char)('0' + b.rtype));
    o.appendByte('\x1f');
    o.appendByte(cast(char)('0' + b.pattern));
    o.appendByte('\x1f');
    o.append(b.name);
    o.appendByte('\x1f');
    o.append(b.principal);
    o.appendByte('\x1f');
    o.append(b.host);
    o.appendByte('\x1f');
    o.appendByte(cast(char)('0' + b.op));
    o.appendByte('\x1f');
    o.appendByte(cast(char)('0' + b.perm));
}

/// Parse a stored field back; false on malformed.
private bool aclParse(scope const(char)[] f, out KAclBinding b) nothrow @trusted
{
    const(char)[][7] parts;
    size_t np, st;
    foreach (i2, ch; f)
        if (ch == '\x1f')
        {
            if (np < 7)
                parts[np++] = f[st .. i2];
            st = i2 + 1;
        }
    if (np != 6)
        return false;
    parts[np++] = f[st .. $];
    if (parts[0].length != 1 || parts[1].length != 1 || parts[5].length != 1
            || parts[6].length != 1)
        return false;
    b.rtype = cast(byte)(parts[0][0] - '0');
    b.pattern = cast(byte)(parts[1][0] - '0');
    b.name = parts[2];
    b.principal = parts[3];
    b.host = parts[4];
    b.op = cast(byte)(parts[5][0] - '0');
    b.perm = cast(byte)(parts[6][0] - '0');
    return true;
}

/// ACL ENFORCEMENT (drop-in M3c). Zero-cost until a user actually creates
/// ACLs (gKafkaAclActive stays 0 => authorize() returns allow immediately —
/// one relaxed atomic load on the hot path). Once ACLs exist, every data/
/// group/admin API checks the SASL principal against the stored bindings.
/// Semantics = Apache Kafka's SimpleAclAuthorizer: an explicit DENY wins;
/// else an ALLOW grants; else (no matching binding) DENY. The super-user
/// short-circuit: a principal listed in `kafka-super-users` bypasses checks.
import core.atomic : atomicLoad, atomicStore, MemoryOrder;

public shared long gKafkaAclActive; // >0 once any ACL binding exists

/// Per-request auth context for the enforcement checks in the handlers. Set
/// before the dispatch switch; authorize() copies the principal to the stack
/// before its own cross-shard hop, so a fiber switch cannot clobber it.
private KafkaConnCtx* tKafkaCtx;

/// Kafka ResourceType / AclOperation / PermissionType numeric constants.
private enum KRES_TOPIC = 2, KRES_GROUP = 3, KRES_CLUSTER = 4, KRES_TXNID = 5;
private enum KOP_ANY = 1, KOP_ALL = 2, KOP_READ = 3, // (ANY is for filters; it was taken for ALL here once)
        KOP_WRITE = 4, KOP_CREATE = 5,
        KOP_DELETE = 6, KOP_ALTER = 7, KOP_DESCRIBE = 8, KOP_CLUSTER_ACTION = 9,
        KOP_DESCRIBE_CONFIGS = 10, KOP_ALTER_CONFIGS = 11, KOP_IDEMPOTENT_WRITE = 12;
private enum KPERM_DENY = 2, KPERM_ALLOW = 3;
private enum KPAT_LITERAL = 3, KPAT_PREFIXED = 4;

/// Comma-separated super-user list (config kafka-super-users, e.g.
/// "User:admin,User:kafka"); a matching principal skips all checks.
public __gshared string gKafkaSuperUsers;

/// Boot primer: if the ACL store already holds bindings (AOF/keyspace replay),
/// turn enforcement ON — otherwise a restart would silently drop to allow-all
/// until the next CreateAcls. Called once after gKafkaExec is installed.
public void kafkaAclPrime() nothrow @trusted
{
    if (gKafkaExec is null)
        return;
    static ByteBuffer rb;
    const(char)[][2] a = ["hlen", KAFKA_ACL_KEY];
    gKafkaExec(a[], rb);
    // RESP integer ":N\r\n" — any N>0 means bindings exist
    auto d = cast(const(char)[]) rb.data;
    if (d.length >= 3 && d[0] == ':' && !(d.length == 4 && d[1] == '0'))
    {
        bool any = false;
        foreach (ch; d[1 .. $])
        {
            if (ch == '\r')
                break;
            if (ch >= '1' && ch <= '9')
                any = true;
        }
        if (any)
            atomicStore!(MemoryOrder.raw)(gKafkaAclActive, 1);
    }
}

private bool isSuperUser(scope const(char)[] principal) nothrow @trusted
{
    if (gKafkaSuperUsers.length == 0 || principal.length == 0)
        return false;
    auto sr = gKafkaSuperUsers;
    size_t st;
    foreach (i; 0 .. sr.length + 1)
        if (i == sr.length || sr[i] == ',')
        {
            auto entry = sr[st .. i];
            // entries are "User:<name>"; compare against "User:<principal>"
            if (entry.length > 5 && entry[0 .. 5] == "User:"
                    && entry[5 .. $] == principal)
                return true;
            st = i + 1;
        }
    return false;
}

/// Does a rule for `rule` cover `op`? A permission to read, write, delete or alter is one to
/// describe too, and one to alter settings one to describe them; a refusal is only what it says.
private bool aclCovers(byte rule, byte op, bool allow) @nogc nothrow pure @safe
{
    if (rule == op || rule == KOP_ALL || rule == KOP_ANY)
        return true;
    if (!allow)
        return false;
    if (op == KOP_DESCRIBE)
        return rule == KOP_READ || rule == KOP_WRITE || rule == KOP_DELETE || rule == KOP_ALTER;
    return op == KOP_DESCRIBE_CONFIGS && rule == KOP_ALTER_CONFIGS;
}

private const(AclUser)* userOf(KafkaConnCtx* ctx) nothrow @nogc @trusted
{
    // (one that never said who it is has the rights of `default`)
    return ctx !is null && ctx.user !is null ? cast(const(AclUser)*) ctx.user : aclDefault();
}

/// Has the user the right to it? What is of the whole cluster is of everything there is.
private bool mayByRights(KafkaConnCtx* ctx, byte rtype, scope const(char)[] name, byte op) nothrow @nogc @trusted
{
    Does what;
    switch (op)
    {
    case KOP_READ: what = Does.read; break;
    case KOP_WRITE: what = Does.put; break;
    case KOP_DELETE: what = Does.drop; break;
    case KOP_DESCRIBE: case KOP_DESCRIBE_CONFIGS: what = Does.look; break;
    default: what = Does.make; break;
    }
    return rtype == KRES_CLUSTER ? aclMayDoToAll(userOf(ctx), what) : aclMayDo(userOf(ctx), what, name);
}

/// Of a topic by its name, or of all of them.
private bool authorizeTopic(KafkaConnCtx* ctx, scope const(char)[] topic, byte op) nothrow @trusted
{
    return authorize(ctx, KRES_CLUSTER, "kafka-cluster", op) || authorize(ctx, KRES_TOPIC, topic, op);
}

/// True if op is authorized on (rtype,name) for principal. resourceName is the
/// topic/group/txn id; cluster ops pass "kafka-cluster".
private bool authorize(KafkaConnCtx* ctx, byte rtype, scope const(char)[] name,
        byte op) nothrow @trusted
{
    if (!mayByRights(ctx, rtype, name, op))
        return false; // (the lists of Kafka, here below, only take away from what the user has)
    if (atomicLoad!(MemoryOrder.raw)(gKafkaAclActive) == 0)
        return true; // no ACLs configured: allow-all (legacy, zero cost)
    const(char)[] principal = ctx is null ? "ANONYMOUS" : ctx.principal;
    if (isSuperUser(principal))
        return true;
    // build the "User:<principal>" form once
    char[96] pb = void;
    size_t pl = 0;
    immutable pfx = "User:";
    if (5 + principal.length <= pb.length)
    {
        pb[0 .. 5] = pfx;
        pb[5 .. 5 + principal.length] = principal;
        pl = 5 + principal.length;
    }
    auto princForm = cast(const(char)[]) pb[0 .. pl];

    auto host = ctx is null ? null : ctx.host;
    static ByteBuffer rb;
    bool allow = false, deny = false;
    aclEach(rb, (const ref KAclBinding b, const(char)[]) nothrow {
        // principal: exact "User:x" or the wildcard "User:*"; operation: see aclCovers;
        // where the client is: its address, or anywhere
        if (b.rtype != rtype || b.principal != princForm && b.principal != "User:*"
            || !aclCovers(b.op, op, b.perm == KPERM_ALLOW)
            || b.host.length && b.host != "*" && b.host != host)
            return true;
        // resource name: LITERAL exact or "*", PREFIXED prefix, else skip
        if (!(b.pattern == KPAT_LITERAL ? b.name == name || b.name == "*" : b.pattern == KPAT_PREFIXED
            && name.length >= b.name.length && name[0 .. b.name.length] == b.name))
            return true;
        if (b.perm == KPERM_DENY)
            deny = true; // always wins
        else if (b.perm == KPERM_ALLOW)
            allow = true;
        return !deny;
    });
    return allow && !deny;
}

/// KIP-140 filter match. Filter name/principal/host may be null (= any);
/// pattern: ANY(1) = any pattern (name exact when given), MATCH(2) = LITERAL
/// equal OR PREFIXED prefixing the filter name, LITERAL(3)/PREFIXED(4) exact.
private bool aclMatch(const ref KAclBinding f, const ref KAclBinding b) nothrow @trusted
{
    if (f.rtype != 1 && f.rtype != 0 && f.rtype != b.rtype)
        return false;
    if (f.op != 1 && f.op != 0 && f.op != b.op)
        return false;
    if (f.perm != 1 && f.perm != 0 && f.perm != b.perm)
        return false;
    if (f.principal !is null && f.principal.length && f.principal != b.principal)
        return false;
    if (f.host !is null && f.host.length && f.host != b.host)
        return false;
    switch (f.pattern)
    {
    default:
        return false;
    case 0: // UNKNOWN -> treat as ANY
    case 1: // ANY: any pattern type; name exact when given
        return f.name is null || f.name.length == 0 || f.name == b.name;
    case 2: // MATCH: acls affecting the named resource
        if (f.name is null || f.name.length == 0)
            return true;
        if (b.pattern == 3) // LITERAL: equal or the wildcard resource
            return b.name == f.name || b.name == "*";
        if (b.pattern == 4) // PREFIXED: binding name prefixes the filter name
            return b.name.length <= f.name.length && f.name[0 .. b.name.length] == b.name;
        return false;
    case 3: // LITERAL
    case 4: // PREFIXED
        return b.pattern == f.pattern
            && (f.name is null || f.name.length == 0 || f.name == b.name);
    }
}

private bool aclMatchDefault(const ref KAclBinding f, const ref KAclBinding b) nothrow @trusted
{
    if (f.pattern >= 0 && f.pattern <= 4)
        return aclMatch(f, b);
    return false;
}

/// Read one ACL creation/filter from the classic wire (v0 has no pattern
/// field — LITERAL implied).
private KAclBinding aclReadWire(ref Rd r, short ver, bool filter) nothrow @trusted
{
    KAclBinding b;
    b.rtype = r.i8();
    b.name = r.str(); // nullable in filters
    b.pattern = ver >= 1 ? r.i8() : cast(byte)(filter ? 1 : 3);
    b.principal = r.str();
    b.host = r.str();
    b.op = r.i8();
    b.perm = r.i8();
    return b;
}

/// Enumerate every stored binding into bs (parsing the HGETALL reply).
/// Returns the count. The slices point into the TLS reply buffer — consume
/// them before the next hop.
private size_t aclLoadAll(ref ByteBuffer rb, ref KAclBinding[] bs,
        ref const(char)[][] fields) nothrow @trusted
{
    aclEach(rb, (const ref KAclBinding b, const(char)[] field) nothrow {
        bs ~= b;
        fields ~= field;
        return true;
    });
    return bs.length;
}

/// The same one by one, until `take` says enough.
private void aclEach(ref ByteBuffer rb, scope bool delegate(const ref KAclBinding, const(char)[]) nothrow take) nothrow @trusted
{
    if (gKafkaExec is null)
        return;
    const(char)[][2] a = ["hgetall", KAFKA_ACL_KEY];
    gKafkaExec(a[], rb);
    auto d = cast(const(char)[]) rb.data;
    size_t i2;
    if (d.length < 4 || d[0] != '*')
        return;
    i2 = 1;
    long cnt = 0;
    while (i2 < d.length && d[i2] != '\r')
        cnt = cnt * 10 + (d[i2++] - '0');
    i2 += 2;
    for (long e = 0; e + 1 < cnt; e += 2)
    {
        // field bulk
        if (i2 >= d.length || d[i2] != '$')
            break;
        i2++;
        long fl = 0;
        while (i2 < d.length && d[i2] != '\r')
            fl = fl * 10 + (d[i2++] - '0');
        i2 += 2;
        if (i2 + fl + 2 > d.length)
            break;
        auto f = d[i2 .. i2 + cast(size_t) fl];
        i2 += cast(size_t) fl + 2;
        // value bulk (ignored)
        if (i2 >= d.length || d[i2] != '$')
            break;
        i2++;
        long vl = 0;
        while (i2 < d.length && d[i2] != '\r')
            vl = vl * 10 + (d[i2++] - '0');
        i2 += 2;
        if (i2 + vl + 2 > d.length)
            break;
        i2 += cast(size_t) vl + 2;
        KAclBinding b;
        if (aclParse(f, b) && !take(b, f))
            return;
    }
}

private void putStrNullable(ref ByteBuffer o, scope const(char)[] v, bool isNull) nothrow
{
    if (isNull)
        putI16(o, -1);
    else
        putStr(o, v);
}

/// CreateAcls (v0-v1): store each binding. LITERAL/PREFIXED only.
private void handleCreateAcls(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    // ACL administration requires cluster ALTER (super-users pass); otherwise an
    // anonymous client could self-grant a wildcard binding (AOF-persisted).
    // A denial must NOT short-circuit the response: CreateAcls carries ONE
    // RESULT PER REQUESTED BINDING, so an empty array is an unparseable frame
    // (librdkafka: "parse failure for CreateAcls v1 at 8/8"). Parse the request
    // as usual and answer every binding with the auth error instead.
    immutable denied = !aclMayChangeRights(userOf(ctx)) || !authorize(ctx, KRES_CLUSTER, "kafka-cluster", KOP_ALTER);
    immutable n = safeCount(r.i32());
    auto bs = roomFor!KAclBinding(r, n);
    auto errs = new short[bs.length];
    size_t nb;
    foreach (_; 0 .. n)
    {
        if (!r.ok)
            break;
        auto b = aclReadWire(r, ver, false);
        if (nb < bs.length && r.ok)
        {
            errs[nb] = denied ? E_CLUSTER_AUTH_FAILED
                : ((b.pattern == 3 || b.pattern == 4) ? E_NONE
                    : cast(short) 44); // INVALID_REQUEST-ish for filter patterns
            bs[nb] = b;
            nb++;
        }
    }
    foreach (i; 0 .. nb)
    {
        if (denied || errs[i] != E_NONE || gKafkaExec is null)
            continue; // denied: answer the error, store nothing
        static ByteBuffer fb, rb;
        aclField(bs[i], fb);
        const(char)[][4] a = ["hset", KAFKA_ACL_KEY,
            cast(const(char)[]) fb.data, "1"];
        gKafkaExec(a[], rb);
        atomicStore!(MemoryOrder.raw)(gKafkaAclActive, 1); // enforcement ON
    }
    putI32(o, 0); // throttle_time_ms
    putI32(o, cast(int) nb); // results
    foreach (i; 0 .. nb)
    {
        putI16(o, errs[i]);
        putI16(o, -1); // error_message = null
    }
}

/// DescribeAcls (v0-v1): filter the store, grouped by resource.
private void handleDescribeAcls(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    // The ACL store dump (principals/hosts) requires cluster DESCRIBE.
    if (!authorize(ctx, KRES_CLUSTER, "kafka-cluster", KOP_DESCRIBE))
    {
        putI32(o, 0); // throttle_time_ms
        putI16(o, E_CLUSTER_AUTH_FAILED); // error_code
        putI16(o, -1); // error_message = null
        putI32(o, 0); // zero resources
        return;
    }
    auto f = aclReadWire(r, ver, true);
    static ByteBuffer rb;
    KAclBinding[] all;
    const(char)[][] fields;
    immutable n = aclLoadAll(rb, all, fields);
    auto hit = new bool[n];
    auto done = new bool[n];
    size_t nhit;
    foreach (i; 0 .. n)
        if (aclMatchDefault(f, all[i]))
        {
            hit[i] = true;
            nhit++;
        }
    putI32(o, 0); // throttle_time_ms
    putI16(o, E_NONE); // error_code
    putI16(o, -1); // error_message = null
    // group matches by (type, name, pattern)
    immutable resOff = o.length;
    putI32(o, 0);
    int nres = 0;
    foreach (i; 0 .. n)
    {
        if (!hit[i] || done[i])
            continue;
        o.appendByte(cast(char) all[i].rtype);
        putStr(o, all[i].name);
        if (ver >= 1)
            o.appendByte(cast(char) all[i].pattern);
        immutable aOff = o.length;
        putI32(o, 0);
        int na = 0;
        foreach (j; i .. n)
        {
            if (!hit[j] || done[j] || all[j].rtype != all[i].rtype
                    || all[j].pattern != all[i].pattern || all[j].name != all[i].name)
                continue;
            done[j] = true;
            putStr(o, all[j].principal);
            putStr(o, all[j].host);
            o.appendByte(cast(char) all[j].op);
            o.appendByte(cast(char) all[j].perm);
            na++;
        }
        patchI32(o, aOff, na);
        nres++;
    }
    patchI32(o, resOff, nres);
}

/// DeleteAcls (v0-v1): per filter, delete + echo the matching bindings.
private void handleDeleteAcls(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    // ACL administration requires cluster ALTER (super-users pass). Denial
    // answers EVERY requested filter (one filter_result per filter) with the
    // auth error and zero matches — an empty array would be unparseable.
    immutable denied = !aclMayChangeRights(userOf(ctx)) || !authorize(ctx, KRES_CLUSTER, "kafka-cluster", KOP_ALTER);
    immutable nf = safeCount(r.i32());
    auto filters = roomFor!KAclBinding(r, nf);
    size_t nfl;
    foreach (_; 0 .. nf)
    {
        if (!r.ok)
            break;
        auto f = aclReadWire(r, ver, true);
        if (nfl < filters.length && r.ok)
            filters[nfl++] = f;
    }
    putI32(o, 0); // throttle_time_ms
    putI32(o, cast(int) nfl); // filter_results
    foreach (fi; 0 .. nfl)
    {
        if (denied)
        {
            putI16(o, E_CLUSTER_AUTH_FAILED); // filter error_code
            putI16(o, -1); // error_message
            putI32(o, 0); // zero matching_acls (nothing deleted)
            continue;
        }
        static ByteBuffer rb;
        KAclBinding[] all;
        const(char)[][] fields;
        immutable n = aclLoadAll(rb, all, fields);
        putI16(o, E_NONE); // filter error_code
        putI16(o, -1); // error_message
        immutable mOff = o.length;
        putI32(o, 0);
        int nm = 0;
        // emit matches FIRST (slices point into rb — the HDEL hops below
        // would clobber them), collecting the field copies for deletion
        // STACK-local: the HDEL hops below yield; a TLS static would be
        // clobbered by another fiber's DeleteAcls during the park.
        ByteBuffer delArena;
        size_t[] delEnd;
        foreach (i; 0 .. n)
        {
            if (!aclMatchDefault(filters[fi], all[i]))
                continue;
            putI16(o, E_NONE); // matching acl error_code
            putI16(o, -1); // error_message
            o.appendByte(cast(char) all[i].rtype);
            putStr(o, all[i].name);
            if (ver >= 1)
                o.appendByte(cast(char) all[i].pattern);
            putStr(o, all[i].principal);
            putStr(o, all[i].host);
            o.appendByte(cast(char) all[i].op);
            o.appendByte(cast(char) all[i].perm);
            nm++;
            delArena.append(fields[i]);
            delEnd ~= delArena.length;
        }
        patchI32(o, mOff, nm);
        foreach (k, end; delEnd)
        {
            if (gKafkaExec is null)
                break;
            static ByteBuffer rb2;
            auto fslice = cast(const(char)[]) delArena.data[k ? delEnd[k - 1] : 0 .. end];
            const(char)[][3] a = ["hdel", KAFKA_ACL_KEY, fslice];
            gKafkaExec(a[], rb2);
        }
    }
}

/// DeleteTopics (v0-v1): unregister the topic, drop its partition lists and
/// configs. The stateless-metadata compat default still auto-exists names on
/// Metadata, so "deleted" means "registry + data gone".
private void handleDeleteTopics(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    import dreads.amqp : Names;

    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    // Denial answers EVERY requested topic (one result per topic is required);
    // an empty array would leave the client with no results to read.
    immutable ntopics = safeCount(r.i32());
    auto names = roomFor!(const(char)[])(r, ntopics);
    size_t nt;
    foreach (_; 0 .. ntopics)
    {
        if (!r.ok)
            break;
        auto name = r.str();
        if (nt < names.length && r.ok)
            names[nt++] = name;
    }
    cast(void) r.i32(); // timeout_ms
    auto derrs = new short[nt];
    foreach (i; 0 .. nt)
    {
        if (!authorizeTopic(ctx, names[i], KOP_DELETE))
        {
            derrs[i] = E_CLUSTER_AUTH_FAILED; // answer the error, delete nothing
            continue;
        }
        if (gKafkaExec is null || !validTopic(names[i]))
        {
            derrs[i] = E_UNKNOWN_TOPIC;
            continue;
        }
        immutable np = registeredTopicPartitions(names[i]);
        if (np < 0)
        {
            derrs[i] = E_UNKNOWN_TOPIC; // deleting a topic nobody created (0081)
            continue;
        }
        immutable cnt = np > 0 ? (np > KAFKA_MAX_PARTITIONS ? KAFKA_MAX_PARTITIONS : np)
            : cast(int) KAFKA_PARTITIONS;
        ByteBuffer kb, rb;
        void data()
        {
            foreach (p; 0 .. cnt)
            {
                partKey(names[i], p, kb);
                auto alone = Names(true, cast(const(char)[]) kb.data, null); // (see throwOld)
                foreach (key; [&partKey, &pidKey, &abortedKey, &baseKey])
                {
                    key(names[i], p, kb);
                    const(char)[][2] a = ["del", cast(const(char)[]) kb.data];
                    gKafkaExec(a[], rb);
                }
            }
        }

        data();
        topicCfgKey(names[i], kb);
        const(char)[][2] a2 = ["del", cast(const(char)[]) kb.data];
        gKafkaExec(a2[], rb);
        const(char)[][3] a3 = ["hdel", KAFKA_TOPIC_REGISTRY, names[i]];
        gKafkaExec(a3[], rb);
        topicsChanged();
        data(); // (what came in between: by it the topic would be known again)
        atomicOp!"+="(gKafkaTruncEpoch, atomicLoad(gKafkaTruncEpoch) ? 1 : 0);
    }
    if (ver >= 1)
        putI32(o, 0); // throttle_time_ms
    putI32(o, cast(int) nt); // results
    foreach (i; 0 .. nt)
    {
        putStr(o, names[i]);
        putI16(o, derrs[i]);
    }
}

/// Partition count reported in Metadata for a topic: the contiguous run of
/// POPULATED partitions from 0 (probing the keyspace kafka.t.<topic>.<p>), so a
/// topic produced into with N contiguous partitions reports N. Falls back to
/// KAFKA_PARTITIONS for an empty/fresh topic so a producer always has partitions
/// to write to. Derived from the keyspace — no per-topic partition-count state.
/// Per-Metadata-request budget on CROSS-SHARD LLEN probes, so a request naming
/// many topics (each with many populated partitions) can't drive a hop storm.
/// Owner-shard probes (gKafkaLenRaw, no hop) are free and don't count.
private enum size_t KAFKA_META_PROBE_BUDGET = 1024;
// The per-request cross-shard probe budget (Metadata's metaProbes, Fetch/
// ListOffsets' hopProbes) is a HANDLER-LOCAL counter, NOT a TLS global: a shared
// global would be reset/consumed by a sibling request during a park, corrupting
// our budget (under-reported partitions / truncated fetches). Owner-shard reads
// (gKafkaLenRaw, no hop) are free and never counted, so single-shard mode never
// trips it — only sharded mode, where a 64 MB request naming millions of tiny
// partition entries would otherwise drive a partLen hop storm across siblings.

private int topicPartitionCount(scope const(char)[] topic, ref size_t probes) nothrow @trusted
{
    if (!validTopic(topic))
        return cast(int) KAFKA_PARTITIONS;
    static ByteBuffer kb; // TLS scratch (consumed synchronously per probe)
    int count = 0;
    foreach (p; 0 .. 64) // hard cap on partitions per topic
    {
        partKey(topic, p, kb);
        auto key = kb.data.asChars;
        long len = gKafkaLenRaw !is null ? gKafkaLenRaw(key) : -1;
        if (len < 0)
        {
            if (probes >= KAFKA_META_PROBE_BUDGET)
                break; // hop budget exhausted: stop probing cross-shard
            probes++; // per-request counter (handler-local; sibling can't clobber)
            len = partLen(key); // not the owner shard: data-plane LLEN (hops)
        }
        if (len <= 0)
            break; // first empty partition ends the contiguous run
        count++;
    }
    return count; // 0 for an empty topic (caller decides exists-vs-unknown)
}

/// Resolve a topic's advertised partition count and error code (shared by the
/// classic and flexible Metadata responses). reg>=0 = created; else glob-probe;
/// else auto-exist (compat) or UNKNOWN_TOPIC (registry mode).
private void metaTopicParts(scope const(char)[] t, ref int np, ref short terr,
        bool allowAuto, ref size_t probes) nothrow @trusted
{
    immutable reg = registeredTopicPartitions(t);
    terr = E_NONE;
    if (reg >= 0)
        np = reg;
    else
    {
        np = topicPartitionCount(t, probes);
        if (np == 0)
        {
            if (gKafkaAutoCreate && allowAuto)
                np = cast(int) KAFKA_PARTITIONS;
            else
                terr = E_UNKNOWN_TOPIC;
        }
    }
    if (np > KAFKA_MAX_PARTITIONS)
        np = KAFKA_MAX_PARTITIONS;
}

/// Metadata v0-v9, both dialects in one: versions 0 to 8 write lengths of 2 and 4 bytes, 9 compact ones with tagged fields.
private void handleMetadata(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    auto advPort = tKafkaAdvPort; // stack-capture: per-request advertised port (read after hops below)
    immutable flex = isFlexible(API_METADATA, ver);
    void count(int n)
    {
        if (flex)
            putCArrLen(o, n);
        else
            putI32(o, n);
    }

    void text(scope const(char)[] s)
    {
        if (flex)
            putCStr(o, s);
        else
            putStr(o, s);
    }

    void tags()
    {
        if (flex)
            putTaggedFields(o);
    }

    // request: topics array of names; then allow_auto_topic_creation (v4+) + include_*_authorized_operations (v8+) bools.
    immutable rawn = flex ? r.carrlen() : r.i32();
    immutable all = rawn < 0 || (ver == 0 && rawn == 0); // (no list; before v1 that was an empty one)
    immutable ntopics = all ? 0 : safeCount(rawn);
    const(char)[][] topics;
    size_t nt = 0;
    // FIBER-LOCAL (not static): topics[] slices point INTO this buffer and are
    // read across registerTopic's cross-shard park below. A shared TLS buffer
    // would be clobbered by a sibling all-topics Metadata during that park.
    ByteBuffer allBuf; // HKEYS reply for the all-topics form
    if (all && gKafkaExec !is null)
    {
        // all-topics request: list the produce-time registry (kafka.topics).
        const(char)[][2] aq = ["hkeys", KAFKA_TOPIC_REGISTRY];
        gKafkaExec(aq[], allBuf);
        // parse *N\r\n($L\r\n<member>\r\n)* into topics[]
        auto d = cast(const(char)[]) allBuf.data;
        size_t i = 0;
        if (i < d.length && d[i] == '*')
        {
            i++;
            long n2 = 0;
            while (i < d.length && d[i] != '\r')
                n2 = n2 * 10 + (d[i++] - '0');
            i += 2;
            topics = new const(char)[][cast(size_t) n2];
            foreach (_k; 0 .. n2)
            {
                if (i >= d.length || d[i] != '$')
                    break;
                i++;
                long ln = 0;
                while (i < d.length && d[i] != '\r')
                    ln = ln * 10 + (d[i++] - '0');
                i += 2;
                if (ln < 0 || i + ln > d.length)
                    break;
                auto m = d[i .. i + cast(size_t) ln];
                i += cast(size_t) ln + 2;
                if (validTopic(m) && mayByRights(ctx, KRES_TOPIC, m, KOP_DESCRIBE))
                    topics[nt++] = m;
            }
        }
    }
    else if (ntopics)
    {
        topics = roomFor!(const(char)[])(r, ntopics);
        bool[const(char)[]] seen; // a repeated name must not multiply the probes
        foreach (_; 0 .. ntopics)
        {
            if (!r.ok || nt == topics.length)
                break;
            auto t = flex ? r.cstr() : r.str();
            if (flex)
                r.skipTaggedFields(); // per-topic tagged fields
            if (!r.ok || !t.length)
                continue;
            try
            {
                if (ntopics > 1 && t in seen)
                    continue;
                if (ntopics > 1)
                    seen[cast(string) t] = true;
            }
            catch (Exception)
            {
            }
            topics[nt++] = t; // invalid names STAY: emitted with error 17
        }
    }
    size_t metaProbes = 0; // handler-local per-request probe budget (was TLS)
    // v4+ request flag: consumers with allow.auto.create.topics=false ask for
    // metadata WITHOUT creating (KIP-361, test 0109). Default true when the
    // read fails (truncated request) — the historic behavior.
    bool flag(bool otherwise)
    {
        if (!r.ok)
            return otherwise;
        immutable b = r.i8();
        if (r.ok)
            return b != 0;
        r.ok = true; // absent: tolerate (header-only probes)
        return otherwise;
    }

    immutable allowAuto = ver < 4 || flag(true);
    immutable wantClusterAuthz = ver >= 8 && flag(false); // (v8..v10)
    immutable wantTopicAuthz = ver >= 8 && flag(false);
    // Per-topic DESCRIBE authorization for EXPLICIT requests; the list of all has only those one may see.
    // No-op when gKafkaAclActive==0.
    auto tauth = new bool[nt];
    foreach (k, t; topics[0 .. nt])
        tauth[k] = all || authorize(ctx, KRES_TOPIC, t, KOP_DESCRIBE);
    // The explicit-topic Metadata request is Kafka's auto-create moment:
    // register each VALID requested topic so the all-topics form lists it and a
    // commit of offsets knows it — but ONLY when BOTH the broker mode and the
    // request allow it (and the principal is authorized). Registry mode
    // (DREADS_KAFKA_AUTOCREATE=false) must keep a merely-queried topic MISSING
    // (golib Inspector). Safe to yield here — only fiber-local state (o) is staged.
    if (gKafkaAutoCreate && allowAuto && !all)
        foreach (k, t; topics[0 .. nt])
            if (tauth[k] && validTopic(t) && !topicHas(t, 0) && mayByRights(ctx, KRES_TOPIC, t, KOP_CREATE))
                registerTopic(t, KAFKA_PARTITIONS, true);

    if (ver >= 3)
        putI32(o, 0); // throttle_time_ms
    // brokers: one per shard when the client routes, else just us
    immutable nbrk = kafkaBrokerCount();
    count(cast(int) nbrk);
    foreach (b; 0 .. nbrk)
    {
        putI32(o, cast(int) b); // node_id == shard id
        text(gKafkaHost);
        // Single-broker topology keeps the BASE port: the dedicated ports only
        // exist when shard-ports is on, and advertising one that was never
        // bound leaves the client retrying a dead node forever.
        putI32(o, nbrk > 1 ? advPort + 1 + cast(int) b : advPort);
        if (flex)
            putCStrNull(o, null, true); // rack: null
        else if (ver >= 1)
            putI16(o, -1);
        tags(); // broker tagged fields
    }
    if (ver >= 2)
        text("dreads-cluster"); // cluster_id (0063/0121 read it)
    if (ver >= 1)
        putI32(o, 0); // controller_id
    // topics
    count(cast(int) nt);
    // INT32_MIN = "not requested"; else the full topic-op set the
    // DescribeTopics admin test expects (ALTER, ALTER_CONFIGS, CREATE,
    // DELETE, DESCRIBE, DESCRIBE_CONFIGS, READ, WRITE)
    enum int TOPIC_OPS = (1 << 3) | (1 << 4) | (1 << 5) | (1 << 6)
        | (1 << 7) | (1 << 8) | (1 << 10) | (1 << 11);
    foreach (k, t; topics[0 .. nt])
    {
        int np;
        short terr;
        if (!tauth[k])
            terr = E_TOPIC_AUTH_FAILED;
        else if (!validTopic(t)) // filtering it out left producers retrying metadata forever (librdkafka 0057)
            terr = E_INVALID_TOPIC;
        else
            metaTopicParts(t, np, terr, allowAuto, metaProbes);
        putI16(o, terr);
        text(t);
        if (ver >= 1)
            o.appendByte(0); // is_internal = false
        count(np);
        foreach (int p2; 0 .. np)
        {
            // The partition's leader is the shard that OWNS its log, so a
            // routing client sends it straight there and no hop is needed.
            // replica/isr name the same node: there is one copy of a partition.
            immutable lead = nbrk > 1 ? cast(int) kafkaPartOwner(t, p2) : 0;
            putI16(o, E_NONE);
            putI32(o, p2); // partition_index
            putI32(o, lead); // leader_id
            if (ver >= 7)
                putI32(o, 0); // leader_epoch
            count(1); // replica_nodes
            putI32(o, lead);
            count(1); // isr_nodes
            putI32(o, lead);
            if (ver >= 5)
                count(0); // offline_replicas: none
            tags(); // partition tagged fields
        }
        if (ver >= 8)
            putI32(o, !wantTopicAuthz ? int.min : tauth[k] ? (terr == E_NONE ? TOPIC_OPS : int.min) : 0);
        tags(); // topic tagged fields
    }
    // cluster ops when requested: ALTER, ALTER_CONFIGS, CLUSTER_ACTION,
    // CREATE, DESCRIBE, DESCRIBE_CONFIGS, IDEMPOTENT_WRITE (0081)
    enum int CLUSTER_OPS = (1 << 5) | (1 << 7) | (1 << 8) | (1 << 9)
        | (1 << 10) | (1 << 11) | (1 << 12);
    if (ver >= 8)
        putI32(o, wantClusterAuthz ? CLUSTER_OPS : int.min); // (v8..v10)
    tags(); // response-level tagged fields
}

// --- the numbers of the producers that have an id --------------------------
/// What a partition knows of them, by their id: a hash at the partition's own home, so that a batch and its number are
/// written in one step. Producers without an id never touch it.
private void pidKey(scope const(char)[] topic, int part, ref ByteBuffer o) @nogc nothrow
{
    partitionKey("kafka.pid.{kafka.t.", topic, part, o);
    o.append("}");
}

private void pidKeyOf(scope const(char)[] partition, ref ByteBuffer o) @nogc nothrow
{
    o.clear();
    o.append("kafka.pid.{");
    o.append(partition);
    o.append("}");
}

/// What a partition knows of a producer: its last batches, newest first. Field `pid` of the hash (see pidKey):
/// "epoch:sequence:count:offset;day;sequence:count:offset;..." (up to v0.13.17: only the first of it).
private struct PidState
{
    static struct Batch
    {
        int seq, count;
        long at;
    }

    enum KEPT = 5; // as many as a producer sends before it waits for the first answer

    bool known;
    short epoch;
    long day; /// since when it is kept: it goes two days after
    size_t n;
    Batch[KEPT] batches;
}

private enum long PID_RENEW_MS = 24 * 3600 * 1000L;
private enum string PID_KEPT_S = "172800";

private void readPid(scope const(char)[] key, long pid, out PidState st) nothrow @trusted
{
    if (gKafkaExec is null)
        return;
    static ByteBuffer kb7, rb;
    pidKeyOf(key, kb7);
    char[24] fb = void;
    immutable fl = digits(fb[], 0, pid);
    const(char)[][3] a = ["hget", cast(const(char)[]) kb7.data, cast(const(char)[]) fb[0 .. fl]];
    gKafkaExec(a[], rb);
    auto one = Bulks(cast(const(ubyte)[]) rb.data);
    const(char)[] v;
    if (!one.next(v))
        return;
    size_t i;
    long number()
    {
        bool neg = i < v.length && v[i] == '-';
        i += neg;
        long x;
        for (; i < v.length && v[i] >= '0' && v[i] <= '9'; i++)
            x = x * 10 + (v[i] - '0');
        i++; // what is between
        return neg ? -x : x;
    }

    st.known = true;
    st.epoch = cast(short) number();
    st.batches[0].seq = cast(int) number();
    st.batches[0].count = cast(int) number();
    st.batches[0].at = number();
    st.n = 1;
    if (i < v.length)
        st.day = number();
    for (; i < v.length && st.n < PidState.KEPT; st.n++)
    {
        st.batches[st.n].seq = cast(int) number();
        st.batches[st.n].count = cast(int) number();
        st.batches[st.n].at = number();
    }
}

/// Sequence/epoch admission for one idempotent batch. NONE = accept;
/// dupBase >= 0 = one of the last batches again (ack its offset, store nothing); 45/47 otherwise.
private short pidCheck(scope const(char)[] key, long pid, short epoch,
        int seq, int cnt, out long dupBase, out PidState st) nothrow @trusted
{
    dupBase = -1;
    readPid(key, pid, st);
    if (!st.known)
        return E_NONE; // first batch from this pid
    if (epoch < st.epoch)
        return E_INVALID_PRODUCER_EPOCH; // fenced zombie
    if (epoch > st.epoch)
    {
        st.n = 0;
        return E_NONE; // new epoch resets the sequence
    }
    immutable at = st.batches[0].seq + long(st.batches[0].count);
    if (seq == (at > int.max ? cast(int)(at - int.max - 1) : cast(int) at)) // (after the highest comes 0)
        return E_NONE;
    foreach (ref b; st.batches[0 .. st.n])
        if (seq == b.seq && cnt == b.count && b.count)
        {
            dupBase = b.at;
            return E_NONE;
        }
    return E_OUT_OF_ORDER_SEQ;
}

/// Writes `v` at `at`; where it ends.
private size_t digits(scope char[] to, size_t at, long v) nothrow @nogc
{
    import dreads.resp : formatLong;

    char[20] b = void;
    immutable from = formatLong(b, v);
    to[at .. at + 20 - from] = b[from .. 20];
    return at + 20 - from;
}

/// The command that writes down the last batch of a producer.
private struct PidNote
{
    private ByteBuffer key;
    private char[24] id = void;
    private char[320] what = void;
    private const(char)[][8] all;
    private size_t n;

    @disable this(this);

    this(scope const(char)[] partition, long pid, short epoch, int seq, int cnt, long at, ref PidState st) nothrow @trusted
    {
        pidKeyOf(partition, key);
        immutable now = unixNow();
        immutable renew = !st.known || now - st.day >= PID_RENEW_MS || now < st.day;
        immutable fl = digits(id[], 0, pid);
        size_t vl;
        void num(long n, char after)
        {
            vl = digits(what[], vl, n);
            what[vl++] = after;
        }

        num(epoch, ':');
        num(seq, ':');
        num(cnt, ':');
        num(at, ';');
        num(renew ? now : st.day, ';');
        foreach (ref b; st.batches[0 .. st.n < PidState.KEPT ? st.n : PidState.KEPT - 1])
        {
            num(b.seq, ':');
            num(b.count, ':');
            num(b.at, ';');
        }
        vl--; // (the last one's)
        void add(const(char)[] s) { all[n++] = s; }
        add("hsetex");
        add(cast(const(char)[]) key.data);
        if (renew)
        {
            add("EX");
            add(PID_KEPT_S);
        }
        else
            add("KEEPTTL");
        add("FIELDS");
        add("1");
        add(id[0 .. fl]);
        add(what[0 .. vl]);
    }

    const(char)[][] command() return nothrow @nogc { return all[0 .. n]; }
}

/// What became of a batch.
private struct Stored
{
    short err = E_CORRUPT;
    bool again; /// it was there
    long at; /// the number of its first message
}

/// Stores a batch and tells its place. Of a producer with an id (`pid`; -1: none): unless it is there, and its number with it.
/// All is one step: messages may be thrown away the moment before and the moment after.
private Stored storeBatch(scope const(char)[] key, long pid, short epoch, int seq, int cnt, scope const(char)[][] blobs) nothrow @trusted
{
    import dreads.kafkagroup : KGOP_STORE;

    Stored r;
    if (pid < 0)
    {
        FromZero zero;
        if (zero.begin())
        {
            immutable n = pushRecords(key, blobs);
            if (n >= 0)
                r = Stored(E_NONE, false, n - cast(long) blobs.length);
            return r;
        }
    }
    if (gKafkaUnit !is null)
        return storeInLog(key, pid, epoch, seq, cnt, blobs);
    if (gKafkaStep(key, () nothrow { r = storeHere(key, pid, epoch, seq, cnt, blobs); }))
        return r;
    size_t size = key.length + 64;
    foreach (b; blobs)
        size += b.length + 4;
    ByteBuffer req, rep;
    if (req.freeSpace(size).length < size)
        return r;
    req.appendByte(cast(char) KGOP_STORE);
    putStr(req, key);
    putI64(req, pid);
    putI16(req, epoch);
    putI32(req, seq);
    putI32(req, cnt);
    putI32(req, cast(int) blobs.length);
    foreach (b; blobs)
    {
        putI32(req, cast(int) b.length);
        req.append(b);
    }
    gKafkaGroupHop(key, cast(const(ubyte)[]) req.data, rep);
    Rd a = Rd(cast(const(ubyte)[]) rep.data);
    immutable err = a.i16();
    immutable again = a.i8() != 0;
    immutable at = a.i64();
    if (a.ok) // (else it did not get there)
        r = Stored(err, again, at);
    return r;
}

/// (at the partition's home, and with it held)
private Stored storeHere(scope const(char)[] key, long pid, short epoch, int seq, int cnt, scope const(char)[][] blobs) nothrow @trusted
{
    Stored r;
    PidState st = void;
    if (pid >= 0)
    {
        r.err = pidCheck(key, pid, epoch, seq, cnt, r.at, st);
        if (r.err)
            return r;
        if (r.at >= 0)
        {
            r.again = true;
            return r;
        }
    }
    immutable n = pushRecords(key, blobs);
    if (n < 0)
    {
        r.err = E_CORRUPT;
        return r;
    }
    r.err = E_NONE;
    r.at = (atomicLoad(gKafkaTruncEpoch) ? baseHere(key) : 0) + n - cast(long) blobs.length;
    if (pid < 0)
        return r;
    auto note = PidNote(key, pid, epoch, seq, cnt, r.at, st);
    static ByteBuffer rb; // TLS
    gKafkaExec(note.command, rb);
    return r;
}

package void storeApply(scope const(char)[] key, scope const(ubyte)[] rest, ref ByteBuffer o) nothrow @trusted
{
    static const(char)[][] blobs; // TLS
    Rd r = Rd(rest);
    immutable pid = r.i64();
    immutable epoch = r.i16();
    immutable seq = r.i32();
    immutable cnt = r.i32();
    immutable n = r.i32();
    Stored s;
    if (r.ok && n > 0 && n <= rest.length / 4)
    {
        if (blobs.length < n)
            blobs.length = n;
        foreach (ref b; blobs[0 .. n])
            b = cast(const(char)[]) r.bytesI32();
        if (r.ok)
            s = storeHere(key, pid, epoch, seq, cnt, blobs[0 .. n]);
        if (blobs.length > 65536)
            blobs = null;
    }
    putI16(o, s.err);
    o.appendByte(cast(char) s.again);
    putI64(o, s.at);
}

/// (raft) The same as one entry of the log. Where the batch goes is known for sure when it is applied only: what
/// is written down is the place it has if no others are on their way, and it is there or after it (see placeOf).
private Stored storeInLog(scope const(char)[] key, long pid, short epoch, int seq, int cnt, scope const(char)[][] blobs) nothrow @trusted
{
    import dreads.amqp : Names;

    Stored r;
    ByteBuffer name, own, rep;
    name.append("kafka.pid");
    name.append((cast(const(char)*)&pid)[0 .. pid.sizeof]);
    name.append(key);
    // (`blobs` are in what this thread's other connections use as well, and this one waits from here on)
    auto mine = new const(char)[][](blobs.length + 2);
    mine[0] = "rpush";
    mine[1] = key;
    foreach (b; blobs)
        own.append(b);
    size_t at;
    foreach (i, b; blobs)
    {
        mine[i + 2] = cast(const(char)[]) own.data[at .. at + b.length];
        at += b.length;
    }
    auto held = Names(pid >= 0, cast(const(char)[]) name.data, null); // (the same batch at once on another connection)
    PidState st = void;
    if (pid >= 0)
    {
        r.err = pidCheck(key, pid, epoch, seq, cnt, r.at, st);
        if (r.err)
            return r;
        if (r.at >= 0)
        {
            r.again = true;
            r.at = placeOf(key, pid, r.at);
            return r;
        }
    }
    ByteBuffer bb;
    baseKeyOf(key, bb);
    const(char)[][3] begins = ["incrby", cast(const(char)[]) bb.data, "0"]; // (where it begins at that place of the log)
    r.err = E_CORRUPT;
    FromZero zero;
    immutable cut = !zero.begin(); // (else it begins at 0)
    if (pid >= 0)
    {
        long len;
        size_t hops;
        immutable from = extent(key, len, hops);
        auto note = PidNote(key, pid, epoch, seq, cnt, from + len, st);
        const(char)[][][3] all = [mine, note.command, begins[]];
        if (!gKafkaUnit(all[0 .. cut ? 3 : 2], rep))
            return r;
    }
    else
    {
        const(char)[][][2] all = [mine, begins[]];
        if (!gKafkaUnit(all[0 .. cut ? 2 : 1], rep))
            return r;
    }
    auto d = cast(const(char)[]) rep.data;
    bool number(out long x) nothrow
    {
        immutable k = upTo(d, ':');
        if (k >= d.length || upTo(d, '-') < k)
            return false;
        d = d[k + 1 .. $];
        x = plainNumber(d[0 .. upTo(d, '\r')]);
        return true;
    }

    long n, noted, base; // how many there are now, and where it begins
    if (!number(n) || (pid >= 0 && !number(noted)) || (cut && !number(base)))
        return r;
    r.err = E_NONE;
    r.at = base + n - cast(long) blobs.length;
    return r;
}

/// (raft) The batch of a producer that was to be at `guess` is there or after it: its messages are the first ones of this
/// producer from there on. -1: nobody knows any more.
private long placeOf(scope const(char)[] key, long pid, long guess) nothrow @trusted
{
    ByteBuffer rep;
    long found = -1;
    immutable base = gone(key);
    if (guess < base)
        return -1;
    for (long at = guess - base;;)
    {
        immutable got = copiedRecords(key, at, 1024, 1 << 20, true, base, rep, (return scope const(ubyte)[] b) nothrow {
            if (found < 0 && b.length > 9 && b[0] == KREC_TAG_PID)
            {
                long who;
                foreach (x; b[1 .. 9])
                    who = who << 8 | x;
                if (who == pid)
                    found = base + at;
            }
            at++;
        });
        if (found >= 0 || got <= 0)
            return found;
    }
}

/// How many messages of the partition were thrown away.
private long gone(scope const(char)[] key) nothrow
{
    long len;
    size_t hops;
    return extent(key, len, hops);
}

private long unixNow() nothrow @trusted
{
    import dreads.stream : nowMs;

    return nowMs();
}

// MessageSet v1 entry on the wire:
//   [offset i64][size i32][crc u32][magic i8][attrs i8][timestamp i64][key][value]
// We store [size i32][crc..value] (WITHOUT the offset) as the list record;
// Fetch prepends the real offset per record — the CRC covers magic..value, so
// the stored bytes replay verbatim.
/// Returns true when the producer set acks=0 and expects NO response bytes
/// (the caller rolls the response back — emitting one makes the client match a
/// stale correlation id against no in-flight request and disconnect).
private bool handleProduce(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    size_t decompUsed = 0; // handler-local per-request decompression budget (was a shared TLS counter)
    auto txnId = ver >= 3 ? r.str() : null; // transactional_id (nullable)
    immutable mayTxn = txnId is null || authorize(ctx, KRES_TXNID, txnId, KOP_WRITE);
    immutable acks = r.i16();
    cast(void) r.i32(); // timeout
    immutable suppress = acks == 0;
    immutable respStart = o.length;
    immutable ntopics = safeCount(r.i32());
    immutable topicsCountOff = o.length; // backpatched to emittedTopics below
    putI32(o, ntopics);
    int emittedTopics = 0;
    foreach (_; 0 .. ntopics)
    {
        if (!r.ok)
            break;
        auto topic = r.str();
        immutable nparts = safeCount(r.i32());
        if (!r.ok)
            break; // truncated mid-topic: don't emit a phantom (zeroed) topic entry
        putStr(o, topic);
        immutable partsCountOff = o.length; // backpatched to emittedParts below
        putI32(o, nparts);
        emittedTopics++;
        int emittedParts = 0;
        foreach (_2; 0 .. nparts)
        {
            if (!r.ok)
                break;
            immutable part = r.i32();
            auto records = r.bytesI32();
            if (!r.ok)
                break; // truncated mid-partition: don't emit/store a phantom entry
            long baseOffset = -1;
            short err = E_NONE;
            if (!authorize(ctx, KRES_TOPIC, topic, KOP_WRITE))
                err = E_TOPIC_AUTH_FAILED; // ACL: no WRITE on this topic
            else if (acks < -1 || acks > 1)
                err = E_INVALID_REQUIRED_ACKS;
            else if (!mayTxn)
                err = E_TXN_ID_AUTH_FAILED;
            else if (!topicHas(topic, part))
                err = E_UNKNOWN_TOPIC; // (stored, nobody would ever find it)
            else if (records is null)
                err = -1;
            else if (ver >= 3 && !records.length)
                err = E_INVALID_RECORD;
            // Compaction gate (KIP-purgatory parity): a compacted topic
            // rejects keyless records with INVALID_RECORD + record_errors.
            // The config HGET hops cross-shard, so it runs HERE — before any
            // of the TLS statics below are staged (topic/records slice the
            // stable request buffer).
            immutable compacted = err == E_NONE && topicCompacted(topic);
            // log start offset for the reply's baseOffset (epoch-gated: free
            // until a DeleteRecords ever ran) — hops BEFORE the TLS staging
            immutable pbase = err == E_NONE ? partBase(topic, part) : 0;
            // Idempotent producer (KIP-98): the fixed v2 header carries
            // attributes@21, producerId@43, producerEpoch@51, baseSequence@53,
            // recordCount@57. pid -1 (the default) skips ALL of this — and
            // the admission HGET hops HERE, before the TLS staging below.
            long bPid = -1;
            short bEpoch = -1;
            short bAttrs = 0;
            int bSeq = -1, bCount = 0;
            if (records.length >= 61 && records[16] == 2)
            {
                bAttrs = cast(short)((cast(ushort) records[21] << 8) | records[22]);
                bPid = 0;
                foreach (k2; 43 .. 51)
                    bPid = (bPid << 8) | records[k2];
                bEpoch = cast(short)((cast(ushort) records[51] << 8) | records[52]);
                bSeq = (cast(int) records[53] << 24) | (cast(int) records[54] << 16)
                    | (cast(int) records[55] << 8) | records[56];
                bCount = (cast(int) records[57] << 24) | (cast(int) records[58] << 16)
                    | (cast(int) records[59] << 8) | records[60];
            }
            long dupBase = -1;
            bool skipStore = false;
            if (err == E_NONE && bPid >= 0 && bAttrs & 0x10)
            {
                // (the transaction begins here only if the batch is going to be stored)
                PidState pst = void;
                ByteBuffer pk;
                partKey(topic, part, pk);
                err = pidCheck(pk.data.asChars, bPid, bEpoch, bSeq, bCount, dupBase, pst);
                if (err == E_NONE && dupBase >= 0)
                {
                    skipStore = true; // exact retry: ack the original offset
                    if (gKafkaUnit !is null)
                        dupBase = placeOf(pk.data.asChars, bPid, dupBase);
                }
                else if (err == E_NONE)
                    err = txnId.length ? txnBegins(txnId, topic, part, bPid, bEpoch) : E_INVALID_RECORD;
            }
            int[1024] invIdx = void; // batch indices of keyless records
            size_t ninv = 0;
            // topic registration happens in Metadata (the auto-create moment):
            // a gKafkaExec here would YIELD mid-produce with kb/blobArena TLS
            // statics staged — the exact clobber hazard documented above.
            static ByteBuffer kb; // TLS (consumed into `raw` before any hop yield)
            partKey(topic, part, kb);
            // collect the whole message set, ONE atomic variadic RPUSH
            static ByteBuffer blobArena; // TLS: all records back-to-back
            static const(char)[][] slices; // TLS: their slices (offsets fixed later)
            static size_t[] offs; // (start,len) pairs into blobArena
            blobArena.clear();
            size_t nrec = 0;
            // A v2 RecordBatch (magic byte at offset 16 == 2) and a v1 MessageSet
            // both put the magic at offset 16; branch on it. v2 carries headers.
            immutable bool isV2Batch = records.length >= 17 && records[16] == 2;
            if (isV2Batch)
            {
                bool decErr = false;
                immutable dn = decodeV2Batch(cast(const(ubyte)[]) records, (long ts,
                        scope const(ubyte)[] k, bool kn, scope const(ubyte)[] v, bool vn,
                        scope const(ubyte)[] hdr) nothrow{
                    if (nrec >= KAFKA_MAX_RECORDS)
                    {
                        decErr = true;
                        return;
                    }
                    if (compacted && kn && ninv < invIdx.length)
                        invIdx[ninv++] = cast(int) nrec;
                    if (offs.length < (nrec + 1) * 2)
                        offs.length = (nrec + 1) * 2;
                    offs[nrec * 2] = blobArena.length;
                    if (bPid >= 0)
                        putInternalRecPid(blobArena, bPid, (bAttrs & 0x10) != 0,
                                ts, k, kn, v, vn, hdr);
                    else
                        putInternalRec(blobArena, ts, k, kn, v, vn, hdr);
                    offs[nrec * 2 + 1] = blobArena.length - offs[nrec * 2];
                    nrec++;
                }, decompUsed);
                if (dn < 0 || decErr)
                {
                    err = E_CORRUPT;
                    nrec = 0;
                }
            }
            else
            {
            size_t i = 0;
            if (records.length > 17 && (records[16] == 0 || (records[17] & 7))) // (of before times were kept, or packed)
            {
                i = records.length;
                if (!oldMessages(records, decompUsed, 0, (long ts, scope const(ubyte)[] k, bool kn, scope const(ubyte)[] v, bool vn) nothrow {
                        if (compacted && kn && ninv < invIdx.length)
                            invIdx[ninv++] = cast(int) nrec;
                        if (nrec >= KAFKA_MAX_RECORDS)
                        {
                            err = E_CORRUPT;
                            return;
                        }
                        if (offs.length < (nrec + 1) * 2)
                            offs.length = (nrec + 1) * 2;
                        offs[nrec * 2] = blobArena.length;
                        putInternalRec(blobArena, ts, k, kn, v, vn, null);
                        offs[nrec * 2 + 1] = blobArena.length - offs[nrec * 2];
                        nrec++;
                    }))
                    err = E_CORRUPT;
                if (err)
                    nrec = 0;
            }
            while (i + 12 <= records.length)
            {
                if (nrec >= KAFKA_MAX_RECORDS)
                {
                    err = E_CORRUPT; // too many records in one partition set
                    break;
                }
                immutable msz = (cast(uint) records[i + 8] << 24)
                    | (cast(uint) records[i + 9] << 16)
                    | (cast(uint) records[i + 10] << 8) | records[i + 11];
                if (i + 12 + msz > records.length)
                {
                    // a truncated trailing message: reject the whole set. A
                    // silent partial-accept ACKs a baseOffset for records that
                    // were never stored -> the producer's offset accounting
                    // desyncs from the log.
                    err = E_CORRUPT;
                    break;
                }
                auto msg = records[i + 12 .. i + 12 + msz];
                if (msz < 6)
                {
                    err = E_CORRUPT; // too short to hold crc+magic+attrs
                    break;
                }
                if (msg[4] != 1)
                {
                    err = E_CORRUPT; // not MessageSet v1 magic (a v2 RecordBatch
                    break;           // walked as v1 would store garbage)
                }
                if ((msg[5] & 0x07) != 0)
                {
                    err = E_CORRUPT; // compressed sets unsupported in v1
                    break;
                }
                // validate the stored CRC (crc32 over magic..value = msg[4..]);
                // an unchecked bad CRC is a poison pill that aborts every
                // consumer of the partition on replay
                {
                    auto want = (cast(uint) msg[0] << 24) | (cast(uint) msg[1] << 16)
                        | (cast(uint) msg[2] << 8) | msg[3];
                    immutable uint got = crc32(msg[4 .. $]);
                    if (got != want)
                    {
                        err = E_CORRUPT;
                        break;
                    }
                }
                if (compacted && msz >= 18)
                {
                    // v1 message: key length i32 sits after crc+magic+attrs+ts
                    immutable int klen = (cast(int) msg[14] << 24) | (cast(int) msg[15] << 16)
                        | (cast(int) msg[16] << 8) | msg[17];
                    if (klen == -1 && ninv < invIdx.length)
                        invIdx[ninv++] = cast(int) nrec;
                }
                if (offs.length < (nrec + 1) * 2)
                    offs.length = (nrec + 1) * 2;
                offs[nrec * 2] = blobArena.length;
                putI32(blobArena, cast(int) msz);
                blobArena.append(msg);
                offs[nrec * 2 + 1] = blobArena.length - offs[nrec * 2];
                nrec++;
                i += 12 + msz;
            }
            }
            if (ninv > 0 && err == E_NONE)
            {
                err = E_INVALID_RECORD; // whole batch rejected, nothing stored
                nrec = 0;
            }
            if (skipStore)
                nrec = 0; // duplicate: nothing stored, offset answered below
            if (err == E_NONE && nrec > 0)
            {
                if (slices.length < nrec)
                    slices.length = nrec;
                auto base = blobArena.data;
                foreach (k; 0 .. nrec)
                    slices[k] = cast(const(char)[]) base[offs[k * 2] .. offs[k * 2] + offs[k * 2 + 1]];
                char[8 + KAFKA_MAX_TOPIC + 16] mine = void; // (kb is others' too while this one waits)
                immutable kl = kb.length;
                mine[0 .. kl] = kb.data.asChars[];
                immutable stored = storeBatch(mine[0 .. kl], bPid, bEpoch, bSeq, bCount, slices[0 .. nrec]);
                if (blobArena.capacity > KAFKA_BUF_KEEP)
                    blobArena.trim(KAFKA_BUF_KEEP); // a 64MB set must not pin
                if (offs.length > 131072)
                    offs = null; // release the scratch after a large set
                if (slices.length > 65536)
                    slices = null;
                err = stored.err;
                if (err == E_NONE)
                {
                    baseOffset = stored.at;
                    if (!stored.again)
                        atomicOp!"+="(gKafkaProduced, nrec);
                }
            }
            if (skipStore)
                baseOffset = dupBase; // duplicate retry acks the ORIGINAL offset
            if (o.length - respStart > KAFKA_MAX_RESP)
                continue; // response ceiling: skip this entry (count is backpatched)
            putI32(o, part);
            putI16(o, err);
            putI64(o, baseOffset);
            if (ver >= 2)
                putI64(o, -1); // log_append_time (CreateTime in use)
            if (ver >= 5)
                putI64(o, err ? -1 : pbase); // log_start_offset (v5+)
            if (ver >= 8)
            {
                if (err == E_INVALID_RECORD && ninv > 0)
                {
                    // record_errors names the offending batch indices; the
                    // client fails those with INVALID_RECORD and the rest of
                    // the batch with _INVALID_DIFFERENT_RECORD (KIP-467).
                    putI32(o, cast(int) ninv);
                    foreach (k2; 0 .. ninv)
                    {
                        putI32(o, invIdx[k2]);
                        putI16(o, -1); // batch_index_error_message = null
                    }
                    putStr(o, "Compacted topic cannot accept message without key");
                }
                else
                {
                    putI32(o, 0); // record_errors: empty array (v8+, KIP-467)
                    putI16(o, -1); // error_message: null (v8+)
                }
            }
            emittedParts++;
        }
        patchI32(o, partsCountOff, emittedParts); // count == entries actually emitted
    }
    patchI32(o, topicsCountOff, emittedTopics);
    if (ver >= 1)
        putI32(o, 0); // throttle_ms
    return suppress;
}

private void handleFetch(ref Rd r, short ver, ref ByteBuffer o) nothrow @trusted
{
    auto ctx = tKafkaCtx; // stack-capture: authz principal, immune to sibling clobber across hops
    cast(void) r.i32(); // replica_id
    immutable patience = r.i32();
    immutable least = r.i32(); // min_bytes
    long room = ver >= 3 ? r.i32() : long.max; // max_bytes (of the whole answer)
    byte isolation = 0;
    if (ver >= 4)
        isolation = r.i8(); // isolation_level (1 = read_committed)
    if (ver >= 7)
    {
        cast(void) r.i32(); // session_id
        cast(void) r.i32(); // session_epoch
    }
    size_t hopProbes = 0; // handler-local per-request partLen budget (was a shared TLS counter)
    immutable ntopics = safeCount(r.i32());
    if (ver >= 1)
        putI32(o, 0); // throttle
    if (ver >= 7)
    {
        putI16(o, E_NONE); // error_code (v7+)
        putI32(o, 0); // session_id (v7+)
    }
    const asked = r; // (to read again what it waits for)
    size_t total;
    bool failed;
    immutable topicsCountOff = o.length; // backpatched to emittedTopics below
    putI32(o, ntopics);
    int emittedTopics = 0;
    foreach (_; 0 .. ntopics)
    {
        if (!r.ok)
            break;
        if (o.length > KAFKA_MAX_RESP || hopProbes >= KAFKA_META_PROBE_BUDGET)
            break; // capped: stop before misreading the next topic (desync-safe)
        auto topic = r.str();
        immutable nparts = safeCount(r.i32());
        if (!r.ok)
            break; // truncated mid-topic: don't emit a phantom (zeroed) topic entry
        putStr(o, topic);
        immutable partsCountOff = o.length; // backpatched to emittedParts below
        putI32(o, nparts);
        emittedTopics++;
        int emittedParts = 0;
        foreach (_2; 0 .. nparts)
        {
            if (!r.ok)
                break;
            if (o.length > KAFKA_MAX_RESP || hopProbes >= KAFKA_META_PROBE_BUDGET)
                break; // response ceiling / cross-shard hop budget (DoS)
            immutable part = r.i32();
            if (ver >= 9)
                cast(void) r.i32(); // current_leader_epoch (v9+)
            immutable fetchOff = r.i64();
            if (ver >= 5)
                cast(void) r.i64(); // log_start_offset (v5+)
            immutable partMax = r.i32();
            if (!r.ok)
                break; // truncated mid-partition: don't emit a phantom entry
            // Build the key in a reused TLS buffer, then COPY it to a stack
            // array: partLen()'s cross-shard hop YIELDS, and using the TLS
            // buffer after the park would read a key another fetch fiber
            // rewrote during the park (cross-tenant leak). The stack copy
            // survives the yield with zero per-partition heap alloc (the
            // stack-local ByteBuffer that first fixed this churned the
            // allocator on the fetch hot path).
            immutable there = topicHas(topic, part);
            static ByteBuffer kbBuild; // TLS scratch (only used pre-yield)
            partKey(topic, part, kbBuild);
            char[8 + KAFKA_MAX_TOPIC + 16] keyStore = void;
            immutable klen = kbBuild.length <= keyStore.length ? kbBuild.length : keyStore.length;
            keyStore[0 .. klen] = cast(const(char)[]) kbBuild.data[0 .. klen];
            auto key = cast(const(char)[]) keyStore[0 .. klen];
            long llen;
            immutable base = there ? extent(key, llen, hopProbes) : 0;
            immutable hw = base + llen; // absolute high watermark
            immutable overCap = o.length > KAFKA_MAX_RESP; // response ceiling
            immutable noRead = !authorize(ctx, KRES_TOPIC, topic, KOP_READ);
            immutable bad = !there || fetchOff < base || fetchOff > hw || noRead;
            failed |= bad;
            // transactions: zero-cost while gKafkaTxnSeen is 0 (one atomic
            // load); afterwards LSO + aborted ranges hop BEFORE emission
            long lso = hw;
            AbortedTxn[] aborted;
            bool txnActive;
            {
                import core.atomic : atomicLoad;

                txnActive = atomicLoad(gKafkaTxnSeen) != 0;
            }
            if (txnActive && !bad && ver >= 4)
            {
                lso = computeLso(topic, part, hw);
                if (lso < base) // (the first one of a transaction may be gone)
                    lso = base;
                if (isolation == 1)
                    aborted = abortedFrom(topic, part, fetchOff);
            }
            // read_committed: records are served only BELOW the LSO — data of
            // an OPEN transaction stays invisible until its marker lands
            immutable long servEnd = (isolation == 1 && txnActive && lso < hw) ? lso : hw;
            putI32(o, part);
            putI16(o, noRead ? E_TOPIC_AUTH_FAILED
                    : !there ? E_UNKNOWN_TOPIC : bad ? E_OFFSET_OUT_OF_RANGE : E_NONE);
            putI64(o, bad ? -1 : hw); // high watermark
            if (ver >= 4)
            {
                putI64(o, bad ? -1 : lso); // last_stable_offset
                if (ver >= 5)
                    putI64(o, bad ? -1 : base); // log_start_offset (v5+)
                putI32(o, isolation == 1 ? cast(int) aborted.length : -1); // aborted_transactions (null: not asked for)
                foreach (ref x; aborted)
                {
                    putI64(o, x.pid); // producer_id
                    putI64(o, x.first); // first_offset
                }
                if (ver >= 11)
                    putI32(o, -1); // preferred_read_replica (v11+): none
            }
            // records: re-encode stored blobs per fetch version — v0-v3 as a v1
            // MessageSet (down-converting v2-origin blobs, dropping headers),
            // v4+ as ONE RecordBatch v2 (carrying headers).
            immutable recAt = o.length;
            putI32(o, 0); // records byte size, patched below
            if (!bad && !overCap && room > 0 && fetchOff < servEnd)
            {
                int maxN = 16384; // deep batches: fewer walks per fetch
                if (servEnd - fetchOff < maxN)
                    maxN = cast(int)(servEnd - fetchOff); // LSO cap (read_committed)
                // Clamp the client's partition_max_bytes to the response ceiling.
                // An unclamped ~int.max budget both defeats KAFKA_MAX_RESP within a
                // single partition (a large-allocation broker-death vector) and can
                // push a v4 batch body past 2^31 bytes, wrapping the i32 batchLength
                // NEGATIVE and desyncing the client's RecordBatch decoder. Honest
                // clients send tens of MB, so this is a no-op for them.
                size_t budget = partMax > 0 ? cast(size_t) partMax : 65536;
                if (budget > KAFKA_MAX_RESP)
                    budget = KAFKA_MAX_RESP;
                if (budget > room)
                    budget = cast(size_t) room;
                // (of an answer with a limit only the first messages may be more than it)
                readRecords(key, fetchOff, base, maxN, budget, ver < 3 || total == 0, ver >= 4 ? 2 : ver >= 2 ? 1 : 0, txnActive, o);
            }
            // patch records size — bounds-checked via patchI32. If the reserving
            // putI32(o,0) above no-oped under OOM (tByteBufferOom: appendByte
            // drops when len==cap and realloc fails), o.length stays at recAt and
            // a RAW write to [recAt..recAt+4] would be a 4-byte OOB write past the
            // allocation (heap corruption). patchI32 skips when recAt+4>o.length,
            // matching the guarded epilogue size backpatch. The value underflows
            // to a bogus size in that case but is never written (write skipped).
            patchI32(o, recAt, cast(int)(o.length - recAt - 4));
            total += o.length - recAt - 4;
            if (ver >= 3)
                room -= o.length - recAt - 4;
            emittedParts++;
        }
        patchI32(o, partsCountOff, emittedParts); // count == entries actually emitted
    }
    patchI32(o, topicsCountOff, emittedTopics);
    if (ctx is null)
        return;
    ctx.patience = 0;
    if (patience <= 0 || failed || cast(long) total >= least || emittedTopics == 0)
        return;
    ctx.patience = patience;
    ctx.some = total != 0;
    if (ctx.awaited.length && ctx.waits) // (the same one again)
        return;
    ctx.awaited = null;
    Rd a = asked;
    foreach (_; 0 .. ntopics)
    {
        auto topic = a.str();
        foreach (_2; 0 .. safeCount(a.i32()))
        {
            immutable part = a.i32();
            a.i += ver >= 9 ? 4 : 0;
            a.i += ver >= 5 ? 20 : 12;
            if (!a.ok || a.i > a.p.length)
                break;
            ByteBuffer key;
            partKey(topic, part, key);
            ctx.awaited ~= (cast(const(char)[]) key.data).idup;
        }
        if (!a.ok || a.i > a.p.length)
            break;
    }
}

/// A fetch of one partition: the messages from `at` on, `most` and `budget` bytes at most, and always
/// one. They are read and written out with the partition held, or come in a copy from the shard that has them.
private void readRecords(scope const(char)[] key, long at, long base, int most, size_t budget, bool one, int form, bool marks,
        ref ByteBuffer o) nothrow @trusted
{
    static const(ubyte)[][] found; // (this thread's: nothing waits while it is in use)
    if (found.length < most)
        found.length = most;
    size_t n;
    if (!gKafkaHold(key, () nothrow {
            size_t bytes;
            immutable from = at - base - goneSince(key, base);
            if (from < 0)
                return;
            if (form < 2) // (one by one: written out as they are met)
            {
                n = gKafkaFetchRaw(key, from, most, (scope const(ubyte)[] blob) @nogc nothrow {
                    if ((bytes || !one) && bytes + blob.length > budget)
                        return 1;
                    emitV1Record(o, at++, blob, form);
                    bytes += blob.length;
                    return 0;
                });
                return;
            }
            cast(void) gKafkaFetchRaw(key, from, most, (scope const(ubyte)[] blob) @nogc nothrow {
                if ((n || !one) && bytes + blob.length > budget)
                    return 1;
                found[n++] = blob;
                bytes += blob.length;
                return 0;
            });
            writeRecords(o, at, found[0 .. n], form, marks);
        }))
    {
        ByteBuffer rep;
        cast(void) copiedRecords(key, at - base, most, budget, one, base, rep, (return scope const(ubyte)[] blob) nothrow @trusted {
            if (found.length < most) // (another one was here while this one waited)
                found.length = most;
            found[n++] = blob;
        });
        writeRecords(o, at, found[0 .. n], form, marks);
    }
    if (n)
        atomicOp!"+="(gKafkaFetched, cast(ulong) n);
}

/// readRecords at the partition's home.
package void readApply(scope const(char)[] key, long from, int most, int budget, bool one, long base, ref ByteBuffer o) nothrow @trusted
{
    putI16(o, 0);
    if (base >= 0)
        from -= goneSince(key, base);
    if (from < 0)
        return;
    size_t bytes;
    cast(void) gKafkaFetchRaw(key, from, most, (scope const(ubyte)[] blob) @nogc nothrow {
        if ((bytes || !one) && bytes + blob.length > budget)
            return 1;
        putI32(o, cast(int) blob.length);
        o.append(cast(const(char)[]) blob);
        bytes += blob.length;
        return 0;
    });
}

private void writeRecords(ref ByteBuffer o, long at, scope const(ubyte)[][] blobs, int form, bool marks) @nogc nothrow @trusted
{
    static long number(scope const(ubyte)[] b)
    {
        long v;
        foreach (x; b[1 .. 9])
            v = v << 8 | x;
        return v;
    }

    if (form < 2)
    {
        foreach (i, b; blobs)
            emitV1Record(o, at + i, b, form);
        return;
    }
    if (!marks)
    {
        if (blobs.length)
            encodeV2BatchFromInternal(o, at, blobs);
        return;
    }
    // the end of a transaction is a batch of its own, and so is each run of one producer: who reads only what was committed tells
    // by the batch's producer which of them to leave out
    size_t from;
    long whose = long.min;
    void upTo(size_t i)
    {
        if (i > from)
            encodeV2BatchFromInternal(o, at + from, blobs[from .. i]);
        from = i;
        whose = long.min;
    }

    foreach (i, b; blobs)
    {
        if (b.length == 11 && b[0] == 0xFE)
        {
            upTo(i);
            encodeControlBatch(o, at + i, number(b), cast(short)(b[9] << 8 | b[10]));
            from = i + 1;
            continue;
        }
        immutable pid = b.length >= 10 && b[0] == KREC_TAG_PID ? number(b) : -1;
        if (whose != long.min && pid != whose)
            upTo(i);
        whose = pid;
    }
    upTo(blobs.length);
}

private void handleListOffsets(ref Rd r, short ver, ref ByteBuffer o) nothrow
{
    import core.atomic : atomicLoad;

    enum long END = -1, START = -2, LATEST_TIME = -3;
    auto ctx = tKafkaCtx; // (taken before anything yields)
    cast(void) r.i32(); // replica_id
    immutable committed = ver >= 2 && r.i8() == 1; // isolation_level
    immutable ntopics = safeCount(r.i32());
    if (ver >= 2)
        putI32(o, 0); // throttle_time_ms
    immutable topicsAt = o.length;
    putI32(o, 0);
    int topics;
    foreach (_; 0 .. ntopics)
    {
        auto topic = r.str();
        immutable nparts = safeCount(r.i32());
        if (!r.ok || o.length > KAFKA_MAX_RESP)
            break;
        immutable seen = authorize(ctx, KRES_TOPIC, topic, KOP_DESCRIBE);
        putStr(o, topic);
        immutable partsAt = o.length;
        putI32(o, 0);
        topics++;
        int parts;
        foreach (_2; 0 .. nparts)
        {
            immutable part = r.i32();
            if (ver >= 4)
                cast(void) r.i32(); // current_leader_epoch
            immutable ts = r.i64();
            immutable most = ver == 0 ? r.i32() : 1; // max_num_offsets
            if (!r.ok || o.length > KAFKA_MAX_RESP)
                break;
            parts++;
            immutable short error = !seen ? E_TOPIC_AUTH_FAILED : !topicHas(topic, part) ? E_UNKNOWN_TOPIC : E_NONE;
            long start = -1, off = -1, when = -1;
            if (!error)
            {
                ByteBuffer key;
                partKey(topic, part, key);
                auto k = cast(const(char)[]) key.data;
                for (;;)
                {
                    start = partBase(topic, part);
                    if (ts == END || (ver == 0 && ts != START))
                    {
                        long len;
                        size_t hops;
                        start = extent(k, len, hops);
                        off = start + len;
                        if (committed && atomicLoad(gKafkaTxnSeen) != 0) // (the last STABLE one)
                        {
                            off = computeLso(topic, part, off);
                            if (off < start)
                                off = start;
                        }
                        break;
                    }
                    if (ts == START)
                    {
                        off = start;
                        break;
                    }
                    off = offsetForTime(k, ts == LATEST_TIME ? long.max : ts, when);
                    if (off >= 0)
                        off += start;
                    if (partBase(topic, part) == start) // (else messages were thrown away meanwhile: they count anew)
                        break;
                }
            }
            putI32(o, part);
            putI16(o, error);
            if (ver == 0)
            {
                // (the offsets where the pieces of the log begin, the newest first: here it is one piece)
                immutable n = error || most <= 0 || ts < START || ts >= 0 ? 0 : ts == END && off != start && most > 1 ? 2 : 1;
                putI32(o, n);
                if (n)
                    putI64(o, off);
                if (n == 2)
                    putI64(o, start);
                continue;
            }
            putI64(o, when);
            putI64(o, off);
            if (ver >= 4)
                putI32(o, off < 0 ? -1 : 0); // leader_epoch
        }
        patchI32(o, partsAt, parts);
    }
    patchI32(o, topicsAt, topics);
}

private auto asChars(const(ubyte)[] b) @nogc nothrow
{
    return cast(const(char)[]) b;
}

// ---------------------------------------------------------------------------
// Tests

unittest // wire helpers round-trip
{
    ByteBuffer b;
    putI16(b, -1);
    putI32(b, 0x01020304);
    putI64(b, 0x0102030405060708);
    putStr(b, "abc");
    Rd r = Rd(cast(const(ubyte)[]) b.data);
    assert(r.i16() == -1);
    assert(r.i32() == 0x01020304);
    assert(r.i64() == 0x0102030405060708);
    assert(r.str() == "abc");
    assert(r.ok);
}

// ---------------------------------------------------------------------------
// RecordBatch v2 (magic 2) primitives (CRC-32C is in dreads.crc): LEB128 varints, zigzag.
// These underpin record-headers support (Produce v3+/Fetch v4+). They ONLY add
// new code — the v1 MessageSet path is untouched. See the produce/fetch v2
// integration that consumes them.

/// LEB128 unsigned varint append.
private void putUVarint(ref ByteBuffer o, ulong v) @nogc nothrow
{
    while (v >= 0x80)
    {
        o.appendByte(cast(ubyte)(v | 0x80));
        v >>= 7;
    }
    o.appendByte(cast(ubyte) v);
}

/// Zigzag-encoded signed varint append (Kafka v2 uses these for lengths/deltas).
private void putVarlong(ref ByteBuffer o, long v) @nogc nothrow
{
    putUVarint(o, (cast(ulong) v << 1) ^ cast(ulong)(v >> 63));
}

/// Read a LEB128 unsigned varint; sets ok=false on truncation or overlong (>10
/// bytes). Advances i past the varint.
private ulong getUVarint(scope const(ubyte)[] p, ref size_t i, ref bool ok) @nogc nothrow
{
    ulong result = 0;
    int shift = 0;
    foreach (_; 0 .. 10)
    {
        if (i >= p.length)
        {
            ok = false;
            return 0;
        }
        immutable ubyte b = p[i++];
        // 10th byte (shift==63) carries only the single top bit of a 64-bit
        // value. Anything above 0x01 shifts PAST the ulong width and silently
        // wraps/truncates, turning a malformed RecordBatch varint into an
        // apparently valid length/delta. REJECT, never clamp.
        if (shift == 63 && (b & 0x7F) > 0x01)
        {
            ok = false; // overflows 64 bits: malformed
            return 0;
        }
        result |= cast(ulong)(b & 0x7F) << shift;
        if ((b & 0x80) == 0)
            return result;
        shift += 7;
    }
    ok = false; // more than 10 bytes: malformed
    return 0;
}

/// Read a zigzag-encoded signed varint.
private long getVarlong(scope const(ubyte)[] p, ref size_t i, ref bool ok) @nogc nothrow
{
    immutable ulong u = getUVarint(p, i, ok);
    return cast(long)(u >> 1) ^ -cast(long)(u & 1);
}

unittest // CRC-32C against the canonical "123456789" vector
{
    assert(crc32c(cast(const(ubyte)[]) "123456789") == 0xE3069283U);
    assert(crc32c(cast(const(ubyte)[]) "") == 0U);
}

unittest // varint / zigzag round-trip, including boundaries and negatives
{
    foreach (long v; [
            0L, 1L, -1L, 2L, -2L, 63L, 64L, -64L, 127L, 128L, -128L,
            300L, -300L, 2147483647L, -2147483648L, long.max, long.min
        ])
    {
        ByteBuffer b;
        putVarlong(b, v);
        auto p = cast(const(ubyte)[]) b.data;
        size_t i = 0;
        bool ok = true;
        immutable got = getVarlong(p, i, ok);
        assert(ok && got == v && i == b.length);
    }
    // unsigned round-trip + truncation detection
    {
        ByteBuffer b;
        putUVarint(b, 300);
        auto p = cast(const(ubyte)[]) b.data;
        size_t i = 0;
        bool ok = true;
        assert(getUVarint(p, i, ok) == 300 && ok);
        // a lone 0x80 (continuation with no terminator) must fail, not hang
        const(ubyte)[1] trunc = [0x80];
        size_t j = 0;
        ok = true;
        cast(void) getUVarint(trunc[], j, ok);
        assert(!ok);
    }
}

// ---------------------------------------------------------------------------
// Internal stored-record blob: a v2-origin record kept as ONE list element so
// the existing list storage engine is reused unchanged. The leading 0xFF tag
// distinguishes it from a legacy v1 blob `[i32 size][crc..]`, whose size high
// byte is 0x00 for any real (<16MB) message.
//   [u8 0xFF][i64 ts][i32 keyLen(-1=null)][key][i32 valLen(-1=null)][val]
//   [i32 hdrLen][hdrSection] — hdrSection is the record's raw v2 header bytes
//   ([svarint count]([svarint kLen][k][svarint vLen][v])*), verbatim-copyable
//   into a re-encoded batch because header key/value lengths are absolute.
private enum ubyte KREC_TAG = 0xFF;
/// v2 internal record WITH producer provenance: [0xFD][pid i64][u8 txnFlag]
/// then the same tail as KREC_TAG. Only idempotent/transactional producers
/// write it; read_committed clients need the pid on the data batches to match
/// the aborted-transactions list.
private enum ubyte KREC_TAG_PID = 0xFD;

private struct KRec2
{
    long pid = -1; // producer id (KREC_TAG_PID records; -1 otherwise)
    bool txn; // transactional-batch provenance
    long ts;
    const(ubyte)[] key;
    bool keyNull;
    const(ubyte)[] val;
    bool valNull;
    const(ubyte)[] hdrSection; // empty for a v1-origin record
    bool ok = true;
}

private void putBytesI32(ref ByteBuffer o, scope const(ubyte)[] b, bool isNull) @nogc nothrow
{
    if (isNull)
    {
        putI32(o, -1);
        return;
    }
    putI32(o, cast(int) b.length);
    o.append(b);
}

private void putInternalRec(ref ByteBuffer o, long ts, scope const(ubyte)[] key, bool keyNull,
        scope const(ubyte)[] val, bool valNull, scope const(ubyte)[] hdrSection) @nogc nothrow
{
    o.appendByte(cast(char) KREC_TAG);
    putI64(o, ts);
    putBytesI32(o, key, keyNull);
    putBytesI32(o, val, valNull);
    putI32(o, cast(int) hdrSection.length);
    o.append(hdrSection);
}

private void putInternalRecPid(ref ByteBuffer o, long pid, bool txn, long ts,
        scope const(ubyte)[] key, bool keyNull, scope const(ubyte)[] val,
        bool valNull, scope const(ubyte)[] hdrSection) @nogc nothrow
{
    o.appendByte(cast(char) KREC_TAG_PID);
    putI64(o, pid);
    o.appendByte(txn ? 1 : 0);
    putI64(o, ts);
    putBytesI32(o, key, keyNull);
    putBytesI32(o, val, valNull);
    putI32(o, cast(int) hdrSection.length);
    o.append(hdrSection);
}

/// Parse a stored list element into common fields, handling BOTH the internal
/// v2 blob (0xFF tag) and a legacy v1 message blob `[i32 size][crc magic attrs
/// ts key val]`. A partition may hold a mix (v1 produce + v2 produce).
version (DreadsDashboard) /// A stored record, for the dashboard.
package void kafkaRecordJson(scope const(ubyte)[] blob, ref ByteBuffer o) nothrow @trusted
{
    import dreads.skinview : jsonBody, jsonField, jsonFlag;

    auto r = parseStoredRec(blob);
    jsonField(o, "at", r.ts);
    if (!r.keyNull)
        jsonField(o, "key", cast(const(char)[]) r.key);
    if (r.valNull)
        jsonFlag(o, "gone", true); // (a tombstone)
    jsonBody(o, cast(const(char)[]) r.val);
}

private KRec2 parseStoredRec(scope const(ubyte)[] b) @nogc nothrow
{
    KRec2 r;
    if (b.length >= 10 && b[0] == KREC_TAG_PID)
    {
        Rd rd0 = Rd(b);
        rd0.i = 1;
        r.pid = rd0.i64();
        r.txn = rd0.i8() != 0;
        Rd rd = rd0; // continue with the shared tail
        r.ts = rd.i64();
        immutable kl0 = rd.i32();
        if (!rd.ok)
        {
            r.ok = false;
            return r;
        }
        if (kl0 < 0)
            r.keyNull = true;
        else if (rd.i + kl0 <= b.length)
        {
            r.key = b[rd.i .. rd.i + kl0];
            rd.i += kl0;
        }
        else
        {
            r.ok = false;
            return r;
        }
        immutable vl0 = rd.i32();
        if (!rd.ok)
        {
            r.ok = false;
            return r;
        }
        if (vl0 < 0)
            r.valNull = true;
        else if (rd.i + vl0 <= b.length)
        {
            r.val = b[rd.i .. rd.i + vl0];
            rd.i += vl0;
        }
        else
        {
            r.ok = false;
            return r;
        }
        immutable hl0 = rd.i32();
        if (rd.ok && hl0 >= 0 && rd.i + hl0 <= b.length)
            r.hdrSection = b[rd.i .. rd.i + hl0];
        else if (!rd.ok || hl0 > 0)
            r.ok = false;
        return r;
    }
    if (b.length >= 1 && b[0] == KREC_TAG)
    {
        Rd rd = Rd(b);
        rd.i = 1;
        r.ts = rd.i64();
        immutable kl = rd.i32();
        if (!rd.ok)
        {
            r.ok = false;
            return r;
        }
        if (kl < 0)
            r.keyNull = true;
        else if (rd.i + kl <= b.length)
        {
            r.key = b[rd.i .. rd.i + kl];
            rd.i += kl;
        }
        else
        {
            r.ok = false;
            return r;
        }
        immutable vl = rd.i32();
        if (!rd.ok)
        {
            r.ok = false;
            return r;
        }
        if (vl < 0)
            r.valNull = true;
        else if (rd.i + vl <= b.length)
        {
            r.val = b[rd.i .. rd.i + vl];
            rd.i += vl;
        }
        else
        {
            r.ok = false;
            return r;
        }
        immutable hl = rd.i32();
        if (!rd.ok || hl < 0 || rd.i + hl > b.length)
        {
            r.ok = false;
            return r;
        }
        r.hdrSection = b[rd.i .. rd.i + hl];
        return r;
    }
    // legacy v1 message blob: [i32 size][crc i32][magic i8][attrs i8][ts i64][key][val]
    Rd rd = Rd(b);
    cast(void) rd.i32(); // size
    cast(void) rd.i32(); // crc
    if (rd.i + 2 > b.length)
    {
        r.ok = false;
        return r;
    }
    rd.i += 2; // magic + attrs
    r.ts = rd.i64();
    auto k = rd.bytesI32();
    r.keyNull = (k is null);
    r.key = cast(const(ubyte)[]) k;
    auto v = rd.bytesI32();
    r.valNull = (v is null);
    r.val = cast(const(ubyte)[]) v;
    r.ok = rd.ok;
    return r;
}

/// Validate a raw v2 header section so a later verbatim re-emit is safe.
private bool validHeaderSection(scope const(ubyte)[] h) @nogc nothrow
{
    size_t i = 0;
    bool ok = true;
    immutable long n = getVarlong(h, i, ok);
    if (!ok || n < 0)
        return false;
    foreach (_; 0 .. n)
    {
        immutable long kl = getVarlong(h, i, ok);
        if (!ok || kl < 0 || i + cast(size_t) kl > h.length)
            return false;
        i += cast(size_t) kl;
        immutable long vl = getVarlong(h, i, ok);
        if (!ok)
            return false;
        if (vl >= 0)
        {
            if (i + cast(size_t) vl > h.length)
                return false;
            i += cast(size_t) vl;
        }
    }
    return i == h.length;
}

/// Decompression-bomb ceiling: a compressed batch's plaintext must not exceed
/// this, else we reject rather than let a tiny frame expand to gigabytes.
private enum size_t KAFKA_DECOMP_MAX = 128 << 20;

/// Bounded gzip inflate into `dst`. Kafka's v2 gzip payload is a standard gzip
/// stream (magic 1f 8b). Returns false on malformed input OR if the output would
/// exceed capMax (bomb guard). @nogc — streams through a stack chunk.
private bool gunzipInto(scope const(ubyte)[] src, ref ByteBuffer dst, size_t capMax) @nogc nothrow @trusted
{
    import etc.c.zlib : z_stream, inflateInit2_, inflate, inflateEnd, zlibVersion,
        Z_OK, Z_STREAM_END, Z_NO_FLUSH;

    if (src.length == 0 || src.length > uint.max)
        return false;
    z_stream zs;
    // windowBits 15 + 16 selects gzip framing (not raw/zlib).
    if (inflateInit2_(&zs, 15 + 16, zlibVersion(), cast(int) z_stream.sizeof) != Z_OK)
        return false;
    scope (exit)
        inflateEnd(&zs);
    dst.clear();
    zs.next_in = cast(ubyte*) src.ptr;
    zs.avail_in = cast(uint) src.length;
    ubyte[65536] chunk = void;
    for (;;)
    {
        zs.next_out = chunk.ptr;
        zs.avail_out = chunk.length;
        immutable r = inflate(&zs, Z_NO_FLUSH);
        immutable produced = chunk.length - zs.avail_out;
        if (produced)
        {
            if (dst.length + produced > capMax)
                return false; // decompression bomb
            dst.append(chunk[0 .. produced]);
        }
        if (r == Z_STREAM_END)
            return true;
        if (r != Z_OK)
            return false; // Z_BUF_ERROR (truncated), data error, etc.
    }
}

// liblz4 FRAME API (Kafka's v2 lz4 payload is an LZ4 frame: magic 04 22 4d 18),
// distinct from the block API (LZ4_decompress_safe) dreads.lz4 uses for raft.
// Symbols are in the same vendored liblz4.a.
private extern (C) @nogc nothrow @system
{
    struct LZ4F_dctx;
    size_t LZ4F_createDecompressionContext(LZ4F_dctx** ctxPtr, uint ver);
    size_t LZ4F_freeDecompressionContext(LZ4F_dctx* ctx);
    size_t LZ4F_decompress(LZ4F_dctx* ctx, void* dst, size_t* dstSize,
            const(void)* src, size_t* srcSize, const(void)* opt);
    uint LZ4F_isError(size_t code);
}

private enum uint LZ4F_VERSION = 100;

/// Bounded LZ4-frame decompress into `dst`. Returns false on malformed input,
/// codec error, truncation, or if the plaintext would exceed capMax (bomb).
private bool lz4FrameInto(scope const(ubyte)[] src, ref ByteBuffer dst, size_t capMax) @nogc nothrow @trusted
{
    if (src.length == 0)
        return false;
    LZ4F_dctx* ctx;
    if (LZ4F_isError(LZ4F_createDecompressionContext(&ctx, LZ4F_VERSION)))
        return false;
    scope (exit)
        LZ4F_freeDecompressionContext(ctx);
    dst.clear();
    ubyte[65536] chunk = void;
    size_t srcPos = 0;
    for (;;)
    {
        size_t dstSize = chunk.length;
        size_t srcSize = src.length - srcPos;
        immutable hint = LZ4F_decompress(ctx, chunk.ptr, &dstSize,
                src.ptr + srcPos, &srcSize, null);
        if (LZ4F_isError(hint))
            return false;
        srcPos += srcSize;
        if (dstSize)
        {
            if (dst.length + dstSize > capMax)
                return false; // decompression bomb
            dst.append(chunk[0 .. dstSize]);
        }
        if (hint == 0)
            return true; // frame fully decoded
        if (srcSize == 0 && dstSize == 0)
            return false; // no progress: truncated frame
    }
}

// libsnappy C API (vendored static libsnappy.a). Kafka's v2 snappy payload is a
// RAW snappy stream (leading uncompressed-length varint), NOT the v1 xerial
// block framing — so the plain C API decodes it directly.
private extern (C) @nogc nothrow @system
{
    int snappy_uncompressed_length(const(char)* compressed, size_t compressed_length, size_t* result);
    int snappy_uncompress(const(char)* compressed, size_t compressed_length,
            char* uncompressed, size_t* uncompressed_length);
}

/// Bounded raw-snappy decompress into `dst`. Returns false on malformed input or
/// if the plaintext would exceed capMax (bomb — checked BEFORE allocating).
private bool snappyInto(scope const(ubyte)[] src, ref ByteBuffer dst, size_t capMax) @nogc nothrow @trusted
{
    if (src.length == 0)
        return false;
    size_t ulen;
    if (snappy_uncompressed_length(cast(const(char)*) src.ptr, src.length, &ulen) != 0)
        return false;
    if (ulen == 0 || ulen > capMax)
        return false; // empty or decompression bomb
    dst.clear();
    auto space = dst.freeSpace(ulen); // writable region >= ulen bytes
    if (space.length < ulen)
        return false; // allocation failed (OOM)
    size_t outLen = ulen;
    if (snappy_uncompress(cast(const(char)*) src.ptr, src.length,
            cast(char*) space.ptr, &outLen) != 0)
        return false;
    if (outLen != ulen)
        return false;
    dst.grow(outLen); // mark the decompressed bytes as filled
    return true;
}

// libzstd C API (vendored static libzstd.a). Kafka's v2 zstd payload is a raw
// zstd frame; franz-go writes the content size into the frame header, so
// ZSTD_getFrameContentSize gives a bomb-bound before we allocate.
private extern (C) @nogc nothrow @system
{
    ulong ZSTD_getFrameContentSize(const(void)* src, size_t srcSize);
    size_t ZSTD_decompress(void* dst, size_t dstCap, const(void)* src, size_t srcSize);
    uint ZSTD_isError(size_t code);
    void* ZSTD_createDCtx();
    size_t ZSTD_freeDCtx(void* dctx);
    size_t ZSTD_decompressStream(void* zds, ZstdOutBuf* output, ZstdInBuf* input);
}

private struct ZstdInBuf
{
    const(void)* src;
    size_t size;
    size_t pos;
}

private struct ZstdOutBuf
{
    void* dst;
    size_t size;
    size_t pos;
}

/// Bounded zstd decompress into `dst`. Rejects frames with unknown/erroneous
/// content size (can't bomb-bound) or plaintext > capMax.
private bool zstdInto(scope const(ubyte)[] src, ref ByteBuffer dst, size_t capMax) @nogc nothrow @trusted
{
    if (src.length == 0)
        return false;
    immutable ulong content = ZSTD_getFrameContentSize(src.ptr, src.length);
    if (content == ulong.max - 1)
        return false; // ZSTD_CONTENTSIZE_ERROR: not a zstd frame
    if (content == ulong.max)
    {
        // ZSTD_CONTENTSIZE_UNKNOWN: streaming-API writers (librdkafka) omit
        // the size from the frame header. Decompress in bounded chunks —
        // capMax still caps the plaintext (bomb defense), just incrementally.
        auto dctx = ZSTD_createDCtx();
        if (dctx is null)
            return false;
        scope (exit)
            ZSTD_freeDCtx(dctx);
        dst.clear();
        ZstdInBuf inb = ZstdInBuf(src.ptr, src.length, 0);
        enum size_t CHUNK = 64 * 1024;
        for (;;)
        {
            immutable want = dst.length + CHUNK <= capMax ? CHUNK : capMax - dst.length;
            if (want == 0)
                return false; // plaintext exceeds capMax (bomb)
            auto space = dst.freeSpace(want);
            if (space.length < want)
                return false; // allocation failed (OOM)
            ZstdOutBuf outb = ZstdOutBuf(space.ptr, want, 0);
            immutable size_t rc = ZSTD_decompressStream(dctx, &outb, &inb);
            if (ZSTD_isError(rc) != 0)
                return false;
            dst.grow(outb.pos);
            if (rc == 0 && inb.pos >= inb.size)
                return dst.length > 0; // frame complete
            if (outb.pos == 0 && inb.pos >= inb.size)
                return false; // no progress: truncated frame
        }
    }
    if (content == 0 || content > capMax)
        return false; // empty or decompression bomb
    dst.clear();
    auto space = dst.freeSpace(cast(size_t) content);
    if (space.length < cast(size_t) content)
        return false; // allocation failed (OOM)
    immutable size_t n = ZSTD_decompress(space.ptr, cast(size_t) content, src.ptr, src.length);
    if (ZSTD_isError(n) != 0 || n != content)
        return false;
    dst.grow(n);
    return true;
}

/// Request-level ceiling on TOTAL decompressed bytes, tracked per Produce request
/// by handleProduce's local `decompUsed`. The per-partition KAFKA_DECOMP_MAX bounds ONE batch, but a
/// request enumerating many partitions each carrying a ~1000:1 frame could
/// otherwise amplify a 64 MB request into tens of GB of decompress+store work.
// The running total is a HANDLER-LOCAL counter threaded down from handleProduce,
// NOT a TLS global: a Produce request parks in gKafkaExec between partitions, and
// a shared global would be reset/incremented by a sibling Produce fiber during
// that park — so this request would either bypass the budget or reject wrongly.
private enum size_t KAFKA_DECOMP_REQ_MAX = 512 << 20;

/// Decompress a v2 batch's compressed records region (codec = attrs & 0x07)
/// into `dst`. 1=gzip, 2=snappy, 3=lz4, 4=zstd — all Kafka codecs supported;
/// undefined 5/6/7 reject. Bounded by both the per-batch cap and the running
/// per-request budget.
private bool decompressRecords(ubyte codec, scope const(ubyte)[] src, ref ByteBuffer dst,
        ref size_t decompUsed) nothrow @trusted
{
    if (decompUsed >= KAFKA_DECOMP_REQ_MAX)
        return false; // request-level decompression budget exhausted
    immutable size_t remain = KAFKA_DECOMP_REQ_MAX - decompUsed;
    immutable size_t cap = remain < KAFKA_DECOMP_MAX ? remain : KAFKA_DECOMP_MAX;
    bool ok;
    switch (codec)
    {
    case 1:
        ok = gunzipInto(src, dst, cap);
        break;
    case 2:
        ok = snappyInto(src, dst, cap);
        break;
    case 3:
        ok = lz4FrameInto(src, dst, cap);
        break;
    case 4:
        ok = zstdInto(src, dst, cap);
        break;
    default:
        return false; // codecs 5/6/7 are undefined in Kafka
    }
    if (ok)
        decompUsed += dst.length;
    return ok;
}

/// Decode a RecordBatch v2. Calls rec() per record with ABSOLUTE timestamp and
/// the record's raw (verbatim-copyable) header section. Compressed batches
/// (attrs & 0x07 != 0) are decompressed via the supported codecs. Returns the
/// record count, or -1 on any malformation / unsupported-codec / bomb.
private int decodeV2Batch(scope const(ubyte)[] b, scope void delegate(long ts,
        scope const(ubyte)[] key, bool keyNull, scope const(ubyte)[] val, bool valNull,
        scope const(ubyte)[] hdrSection) nothrow rec, ref size_t decompUsed) nothrow
{
    if (b.length < 61)
        return -1; // fixed v2 batch header is 61 bytes
    Rd h = Rd(b);
    cast(void) h.i64(); // baseOffset
    cast(void) h.i32(); // batchLength
    cast(void) h.i32(); // partitionLeaderEpoch
    immutable ubyte magic = b[h.i];
    h.i += 1;
    if (magic != 2)
        return -1;
    immutable uint crcStored = cast(uint) h.i32();
    immutable size_t crcCoverStart = h.i; // attributes onward
    immutable short attrs = h.i16();
    immutable ubyte codec = cast(ubyte)(attrs & 0x07);
    cast(void) h.i32(); // lastOffsetDelta
    immutable long firstTs = h.i64();
    cast(void) h.i64(); // maxTimestamp
    cast(void) h.i64(); // producerId
    cast(void) h.i16(); // producerEpoch
    cast(void) h.i32(); // baseSequence
    immutable int nrec = h.i32();
    if (!h.ok || nrec < 0 || nrec > KAFKA_MAX_RECORDS)
        return -1;
    if (crcCoverStart > b.length || crc32c(b[crcCoverStart .. $]) != crcStored)
        return -1;
    // Records region: b[h.i .. $]. If compressed, decompress into `plain` and
    // parse that; the CRC above already validated the compressed bytes.
    scope const(ubyte)[] rp = b;
    size_t i = h.i;
    static ByteBuffer plain; // TLS: decompressed records (codec != 0)
    if (codec != 0)
    {
        if (!decompressRecords(codec, b[h.i .. $], plain, decompUsed))
            return -1; // unsupported codec / malformed / decompression bomb
        rp = cast(const(ubyte)[]) plain.data;
        i = 0;
    }
    foreach (_; 0 .. nrec)
    {
        bool ok = true;
        immutable long rlen = getVarlong(rp, i, ok);
        if (!ok || rlen < 0 || i + cast(size_t) rlen > rp.length)
            return -1;
        immutable size_t recEnd = i + cast(size_t) rlen;
        if (i >= recEnd)
            return -1;
        i += 1; // per-record attributes (unused)
        immutable long tsDelta = getVarlong(rp, i, ok);
        cast(void) getVarlong(rp, i, ok); // offsetDelta (contiguous — recomputed)
        immutable long kl = getVarlong(rp, i, ok);
        if (!ok)
            return -1;
        const(ubyte)[] key;
        bool keyNull;
        if (kl < 0)
            keyNull = true;
        else
        {
            if (i + cast(size_t) kl > recEnd)
                return -1;
            key = rp[i .. i + cast(size_t) kl];
            i += cast(size_t) kl;
        }
        immutable long vl = getVarlong(rp, i, ok);
        if (!ok)
            return -1;
        const(ubyte)[] val;
        bool valNull;
        if (vl < 0)
            valNull = true;
        else
        {
            if (i + cast(size_t) vl > recEnd)
                return -1;
            val = rp[i .. i + cast(size_t) vl];
            i += cast(size_t) vl;
        }
        if (i > recEnd)
            return -1;
        scope const(ubyte)[] hdrSection = rp[i .. recEnd];
        if (!validHeaderSection(hdrSection))
            return -1;
        rec(firstTs + tsDelta, key, keyNull, val, valNull, hdrSection);
        i = recEnd;
    }
    return nrec;
}

/// Encode stored records (internal or v1 blobs) as ONE RecordBatch v2 at
/// baseOffset — the Fetch v4+ emit path.
/// ZigZag varint writer (the record-level varint encoding).
private void putZig(ref ByteBuffer o, long v) @nogc nothrow
{
    ulong u = (cast(ulong)(v) << 1) ^ cast(ulong)(v >> 63);
    while (u >= 0x80)
    {
        o.appendByte(cast(char)((u & 0x7F) | 0x80));
        u >>= 7;
    }
    o.appendByte(cast(char)(u & 0x7F));
}

/// One CONTROL batch (attrs isControl|isTransactional, count 1) for a stored
/// marker record. Clients skip it and learn the txn outcome from its key.
private void encodeControlBatch(ref ByteBuffer o, long offset, long pid,
        short ctype) @nogc nothrow
{
    static ByteBuffer bodyB, rbuf; // TLS: yield-free build
    rbuf.clear();
    rbuf.appendByte(0); // record attributes
    putZig(rbuf, 0); // timestampDelta
    putZig(rbuf, 0); // offsetDelta
    putZig(rbuf, 4); // key length
    putI16(rbuf, 0); // key: version
    putI16(rbuf, ctype); // key: type (0 abort, 1 commit)
    putZig(rbuf, 6); // value length
    putI16(rbuf, 0); // value: version
    putI32(rbuf, 0); // value: coordinator epoch
    putZig(rbuf, 0); // headers count
    bodyB.clear();
    putI16(bodyB, 0x0030); // attributes: isTransactional | isControl
    putI32(bodyB, 0); // lastOffsetDelta
    putI64(bodyB, 0); // firstTimestamp
    putI64(bodyB, 0); // maxTimestamp
    putI64(bodyB, pid); // producerId
    putI16(bodyB, 0); // producerEpoch
    putI32(bodyB, -1); // baseSequence
    putI32(bodyB, 1); // record count
    putZig(bodyB, cast(long) rbuf.length); // record length prefix
    bodyB.append(cast(const(char)[]) rbuf.data);
    putI64(o, offset); // baseOffset
    putI32(o, cast(int)(4 + 1 + 4 + bodyB.length)); // batchLength after this field
    putI32(o, 0); // partitionLeaderEpoch
    o.appendByte(2); // magic
    putI32(o, cast(int) crc32c(cast(const(ubyte)[]) bodyB.data)); // crc32c
    o.append(cast(const(char)[]) bodyB.data);
}

/// Before a batch of a transaction is stored: readers of committed messages do not get past here (or past where its first
/// one was) until it ends. Written after it, a server that was stopped in between showed the batch as committed.
private short txnBegins(scope const(char)[] tid, scope const(char)[] topic, int part, long pid, short epoch) nothrow @trusted
{
    import core.stdc.stdio : snprintf;
    import dreads.amqp : settled;

    ByteBuffer pb, kb, rb;
    pidKey(topic, part, pb);
    partKey(topic, part, kb);
    char[32] fb = void;
    char[24] vb = void;
    auto pkey = cast(const(char)[]) pb.data;
    auto field = cast(const(char)[]) fb[0 .. snprintf(fb.ptr, fb.length, "txn:%lld", pid)];
    long len;
    size_t hops;
    immutable base = extent(cast(const(char)[]) kb.data, len, hops);
    immutable end = base + len;
    const(char)[][4] a = ["hsetnx", pkey, field, cast(const(char)[]) vb[0 .. snprintf(vb.ptr, vb.length, "%lld", end)]];
    gKafkaExec(a[], rb);
    if (rb.length < 2 || rb.data[0] != ':')
        return TX_LOAD_FAILED;
    if (rb.data[1] == '0')
        return E_NONE;
    // its first one here: is there a transaction at all? (It may have ended while this was on its way; nobody would
    // ever end another.)
    immutable err = txnHas(tid, pid, epoch, TxnPart(topic.idup, part));
    if (err)
    {
        const(char)[][3] d = ["hdel", pkey, field];
        gKafkaExec(d[], rb);
        return err;
    }
    settled();
    return E_NONE;
}


/// Last stable offset: the smallest first-offset among OPEN transactions on
/// the partition (fields `txn:<pid>` of the kafka.pid hash), else hw.
private long computeLso(scope const(char)[] topic, int part, long hw) nothrow @trusted
{
    if (gKafkaExec is null)
        return hw;
    static ByteBuffer kb11, rb;
    pidKey(topic, part, kb11);
    const(char)[][2] a = ["hgetall", cast(const(char)[]) kb11.data];
    gKafkaExec(a[], rb);
    auto d = cast(const(char)[]) rb.data;
    long lso = hw;
    if (d.length < 4 || d[0] != '*')
        return lso;
    size_t i2 = 1;
    long cnt = 0;
    while (i2 < d.length && d[i2] != '\r')
        cnt = cnt * 10 + (d[i2++] - '0');
    i2 += 2;
    for (long e = 0; e + 1 < cnt; e += 2)
    {
        // field bulk
        if (i2 >= d.length || d[i2] != '$')
            break;
        i2++;
        long fl = 0;
        while (i2 < d.length && d[i2] != '\r')
            fl = fl * 10 + (d[i2++] - '0');
        i2 += 2;
        if (i2 + fl + 2 > d.length)
            break;
        auto f = d[i2 .. i2 + cast(size_t) fl];
        i2 += cast(size_t) fl + 2;
        // value bulk
        if (i2 >= d.length || d[i2] != '$')
            break;
        i2++;
        long vl = 0;
        while (i2 < d.length && d[i2] != '\r')
            vl = vl * 10 + (d[i2++] - '0');
        i2 += 2;
        if (i2 + vl + 2 > d.length)
            break;
        auto v = d[i2 .. i2 + cast(size_t) vl];
        i2 += cast(size_t) vl + 2;
        if (f.length > 4 && f[0 .. 4] == "txn:")
        {
            long x = 0;
            foreach (c; v)
                if (c >= '0' && c <= '9')
                    x = x * 10 + (c - '0');
            if (x < lso)
                lso = x;
        }
    }
    return lso;
}

private void encodeV2BatchFromInternal(ref ByteBuffer o, long baseOffset,
        scope const(ubyte)[][] blobs) @nogc nothrow
{
    long firstTs = 0, maxTs = 0;
    bool haveTs = false;
    foreach (bl; blobs)
    {
        auto rr = parseStoredRec(bl);
        if (!rr.ok)
            continue;
        if (!haveTs)
        {
            firstTs = rr.ts;
            maxTs = rr.ts;
            haveTs = true;
        }
        else
        {
            if (rr.ts < firstTs)
                firstTs = rr.ts;
            if (rr.ts > maxTs)
                maxTs = rr.ts;
        }
    }
    immutable int count = cast(int) blobs.length;
    // producer provenance from the first record (the fetch assembler groups
    // runs by pid/txn, so one batch is homogeneous): read_committed clients
    // match batch.producerId against aborted_transactions
    long bpid = -1;
    bool btxn = false;
    if (blobs.length)
    {
        auto r0 = parseStoredRec(blobs[0]);
        if (r0.ok)
        {
            bpid = r0.pid;
            btxn = r0.txn;
        }
    }
    immutable start = o.length;
    putI64(o, baseOffset);
    putI32(o, 0); // batchLength, and the checksum below: when all is there
    putI32(o, -1); // partitionLeaderEpoch
    o.appendByte(2); // magic = 2
    putI32(o, 0);
    immutable from = o.length;
    putI16(o, btxn ? 0x0010 : 0); // attributes (isTransactional)
    putI32(o, count > 0 ? count - 1 : 0); // lastOffsetDelta
    putI64(o, firstTs);
    putI64(o, maxTs);
    putI64(o, bpid); // producerId
    putI16(o, bpid >= 0 ? 0 : -1); // producerEpoch
    putI32(o, -1); // baseSequence
    putI32(o, count); // record count
    foreach (idx, bl; blobs)
    {
        auto rr = parseStoredRec(bl);
        immutable time = rr.ok ? rr.ts - firstTs : 0;
        immutable key = rr.ok && !rr.keyNull, val = rr.ok && !rr.valNull;
        immutable heads = rr.ok && rr.hdrSection.length;
        putVarlong(o, 1 + zigLength(time) + zigLength(idx) + zigLength(key ? rr.key.length : -1) + (key ? rr.key.length : 0)
                + zigLength(val ? rr.val.length : -1) + (val ? rr.val.length : 0) + (heads ? rr.hdrSection.length : 1));
        o.appendByte(0); // record attributes
        putVarlong(o, time);
        putVarlong(o, cast(long) idx); // offsetDelta
        putVarlong(o, key ? cast(long) rr.key.length : -1);
        if (key)
            o.append(rr.key);
        putVarlong(o, val ? cast(long) rr.val.length : -1);
        if (val)
            o.append(rr.val);
        if (heads)
            o.append(rr.hdrSection);
        else
            putVarlong(o, 0); // zero headers
    }
    if (tByteBufferOom)
        return;
    patchI32(o, start + 8, cast(int)(o.length - start - 12));
    patchI32(o, from - 4, cast(int) crc32c(cast(const(ubyte)[]) o.data[from .. $]));
}

/// How many bytes putVarlong writes for it.
private size_t zigLength(long v) @nogc nothrow pure @safe
{
    import core.bitop : bsr;

    immutable z = (cast(ulong) v << 1) ^ cast(ulong)(v >> 63);
    return bsr(z | 1) / 7 + 1;
}

unittest
{
    foreach (v; [0L, -1, 63, 64, -64, -65, 8191, 8192, long.max, long.min, 1L << 41])
    {
        ByteBuffer b;
        putVarlong(b, v);
        assert(b.length == zigLength(v));
    }
}

/// Emit one record as a v1 MessageSet entry `[offset i64][size i32][message]`
/// — the Fetch v0-v3 path. A legacy v1 blob is copied verbatim (the fast, common
/// case); an internal v2 blob is down-converted to v1, DROPPING headers (v1 has
/// no header field — the standard broker down-conversion for old clients).
private void emitV1Record(ref ByteBuffer o, long offset, scope const(ubyte)[] blob, int form = 1) @nogc nothrow
{
    if (blob.length == 11 && blob[0] == 0xFE) // (the end of a transaction: there was no such thing)
        return;
    immutable stored = blob.length && (blob[0] == KREC_TAG || blob[0] == KREC_TAG_PID);
    putI64(o, offset);
    if (!stored && form == 1)
    {
        o.append(blob); // `[size i32][v1 message]` verbatim
        return;
    }
    auto rr = parseStoredRec(blob);
    immutable at = o.length;
    putI32(o, 0); // size, and the checksum: when it is all there
    putI32(o, 0);
    o.appendByte(cast(char) form); // magic
    o.appendByte(0); // attributes
    if (form == 1)
        putI64(o, rr.ok ? rr.ts : -1);
    putBytesI32(o, rr.key, rr.keyNull || !rr.ok);
    putBytesI32(o, rr.val, rr.valNull || !rr.ok);
    if (tByteBufferOom)
        return;
    patchI32(o, at, cast(int)(o.length - at - 4));
    patchI32(o, at + 4, cast(int) crc32(cast(const(ubyte)[]) o.data[at + 8 .. $]));
}

/// The messages of an older form (0, without a time, or 1) in `p`, packed ones too. False: one of them is not right.
private bool oldMessages(scope const(ubyte)[] p, ref size_t unpacked, int depth,
        scope void delegate(long ts, scope const(ubyte)[] key, bool keyNull, scope const(ubyte)[] val, bool valNull) nothrow rec) nothrow
{
    Rd r = Rd(p);
    while (r.i < p.length)
    {
        cast(void) r.i64(); // offset
        immutable size = r.i32();
        if (!r.ok || size < 6 || size > p.length - r.i)
            return false;
        auto m = p[r.i .. r.i + size];
        r.i += size;
        Rd x = Rd(m);
        immutable crc = cast(uint) x.i32();
        immutable form = x.i8();
        immutable codec = cast(ubyte)(x.i8() & 7);
        if (form < 0 || form > 1 || crc32(m[4 .. $]) != crc)
            return false;
        immutable ts = form ? x.i64() : -1;
        auto key = x.bytesI32();
        auto val = x.bytesI32();
        if (!x.ok)
            return false;
        if (codec == 0)
        {
            rec(ts, key, key is null, val, val is null);
            continue;
        }
        ByteBuffer plain;
        if (depth || !decompressRecords(codec, val, plain, unpacked)
                || !oldMessages(cast(const(ubyte)[]) plain.data, unpacked, 1, rec))
            return false;
    }
    return true;
}

unittest // v2 batch codec round-trip: internal blobs -> encode -> decode -> back
{
    // build a v2 header section with two headers (h1=><bytes>, h2=null)
    ByteBuffer hs;
    putVarlong(hs, 2); // header count
    putVarlong(hs, 2);
    hs.append("hk"); // header 0 key
    putVarlong(hs, 3);
    hs.append(cast(const(ubyte)[])[1, 2, 3]); // header 0 value
    putVarlong(hs, 3);
    hs.append("hk2"); // header 1 key
    putVarlong(hs, -1); // header 1 value = null
    assert(validHeaderSection(cast(const(ubyte)[]) hs.data));

    ByteBuffer zeroHdr; // a valid v2 header section with zero headers
    putVarlong(zeroHdr, 0);

    ByteBuffer r0, r1, r2;
    putInternalRec(r0, 1000, cast(const(ubyte)[]) "key0", false,
            cast(const(ubyte)[]) "val0", false, cast(const(ubyte)[]) hs.data);
    putInternalRec(r1, 1005, null, true, cast(const(ubyte)[]) "val1", false,
            cast(const(ubyte)[]) zeroHdr.data); // null key, zero headers
    putInternalRec(r2, 1002, cast(const(ubyte)[]) "k2", false, null, true,
            cast(const(ubyte)[]) zeroHdr.data); // null value, zero headers

    const(ubyte)[][3] blobs = [
        cast(const(ubyte)[]) r0.data, cast(const(ubyte)[]) r1.data, cast(const(ubyte)[]) r2.data
    ];
    ByteBuffer batch;
    encodeV2BatchFromInternal(batch, 42, blobs[]);

    // decode and rebuild internal blobs; must equal the originals
    ByteBuffer[3] out_;
    size_t seen = 0;
    size_t decompUsed = 0;
    immutable n = decodeV2Batch(cast(const(ubyte)[]) batch.data, (long ts, scope const(ubyte)[] key,
            bool keyNull, scope const(ubyte)[] val, bool valNull, scope const(ubyte)[] hdr) nothrow{
        if (seen < 3)
            putInternalRec(out_[seen], ts, key, keyNull, val, valNull, hdr);
        seen++;
    }, decompUsed);
    assert(n == 3 && seen == 3);
    assert(out_[0].data == r0.data);
    assert(out_[1].data == r1.data);
    assert(out_[2].data == r2.data);

    // a corrupted CRC must be rejected
    auto bad = cast(ubyte[]) batch.data.dup;
    bad[17] ^= 0xFF; // flip a byte inside the crc field region
    assert(decodeV2Batch(cast(const(ubyte)[]) bad, (long, scope const(ubyte)[], bool,
            scope const(ubyte)[], bool, scope const(ubyte)[]) nothrow{}, decompUsed) == -1);
}
