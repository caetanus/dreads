module dreads.rdb;

// RDB translator — DUMP/RESTORE's contact surface is the AOF, never the RObj.
//
// The engine's canonical persistence is the command log (AOF/raft). RDB is not a
// first-class serializer of in-memory structures; it is an EXTERNAL translation
// layer that speaks only two languages: RESP write commands (the compactor's
// output — dumpKey/dumpKeyspace in aof.d) and RDB bytes. It never imports
// dreads.obj or a container:
//
//   * DUMP    = dumpKey(valueOnly) -> RESP commands -> commandsToRdb -> + footer.
//   * RESTORE = verify footer -> rdbToCommands(key) -> dispatch (applies + logs).
//
// This file holds the byte-level RDB primitives + CRC64; the command<->RDB
// accumulators live alongside (added incrementally). Format mirrored from Valkey
// src/rdb.h + rdb.c (parity rule): RDB_VERSION 80, reflected CRC64 poly
// 0x95ac9329ac4bc9b5, length varint 6/14/32/64-bit + special int/LZF, ints LE,
// millisecond time 8B LE, binary double 8B LE.

import dreads.mem : ByteBuffer, Arena;
import dreads.dict : fmtLong, HashMap;
import dreads.resp : RVal, RType, ParseStatus, parseCommand, repArrayHeader, repBulk;
import dreads.commands : parseLong, parseDouble, fmtDouble;
import dreads.det : detNow = now;
import dreads.stream : StreamID;
import dreads.idmp : DEFAULT, MAX_IDS, MAX_SECONDS;
import dreads.idmpops : repIdmp;
import dreads.streamops : Ghosts, repClaim, repClaimEnd, repGroupConsumer, repGroupCreate, repNack, repNackEnd,
    repStreamEnd, repStreamId;
import emplace.vector : Vector;

// ---------------------------------------------------------------------------
// Constants (Valkey src/rdb.h)
// ---------------------------------------------------------------------------

enum ushort RDB_VERSION = 80;
/// Of a DUMP: the first version that has the type (those older than 11 are signed as that, of Redis 7.2). Signed with
/// ours, only Valkey 9 took it, and who moves to another server or MIGRATEs to one was refused.
ushort versionOf(ubyte type) @nogc nothrow
{
    return type == RDB_TYPE_STREAM_REDIS_8 ? 15 : type >= RDB_TYPE_HASH_2 ? RDB_VERSION : 11;
}
/// The newest version RESTORE takes: Valkey 9.2 writes 81 (what we know of it is as in 80).
enum ushort RDB_VERSION_READ = 81;
/// Of FUNCTION DUMP: what it has is older than this, which every Redis since 7.2 and
/// every Valkey reads.
enum ushort RDB_VERSION_FUNCTIONS = 11;
enum ubyte RDB_OPCODE_FUNCTION = 245;

// value type bytes (the first byte of a payload)
enum ubyte RDB_TYPE_STRING = 0;
enum ubyte RDB_TYPE_LIST = 1; // plain: len + N strings
enum ubyte RDB_TYPE_SET = 2; // plain: len + N strings
enum ubyte RDB_TYPE_ZSET = 3; // plain: len + N (string, ascii-double)
enum ubyte RDB_TYPE_HASH = 4; // plain: len + N (field, value)
enum ubyte RDB_TYPE_ZSET_2 = 5; // len + N (string, binary-double 8B)
enum ubyte RDB_TYPE_HASH_ZIPMAP = 9;
enum ubyte RDB_TYPE_LIST_ZIPLIST = 10;
enum ubyte RDB_TYPE_SET_INTSET = 11;
enum ubyte RDB_TYPE_ZSET_ZIPLIST = 12;
enum ubyte RDB_TYPE_HASH_ZIPLIST = 13;
enum ubyte RDB_TYPE_LIST_QUICKLIST = 14;
enum ubyte RDB_TYPE_HASH_LISTPACK = 16;
enum ubyte RDB_TYPE_ZSET_LISTPACK = 17;
enum ubyte RDB_TYPE_LIST_QUICKLIST_2 = 18;
enum ubyte RDB_TYPE_SET_LISTPACK = 20;
enum ubyte RDB_TYPE_STREAM_LISTPACKS = 15; // rax(id->listpack) + meta + cgroups
enum ubyte RDB_TYPE_STREAM_LISTPACKS_2 = 19; // + first_id/max_deleted_id/entries_added
enum ubyte RDB_TYPE_STREAM_LISTPACKS_3 = 21; // + consumer active_time
enum ubyte RDB_TYPE_STREAM_REDIS_8 = 27; // + what is nobody's of each group, and at the end what XADD IDMP remembers
enum ubyte RDB_TYPE_HASH_2 = 22; // len + N (field, value, expiry-ms 8B); 0 = no TTL
/// dreads-PRIVATE: a vector set, as its exact-restore command list
/// (DREADS.VINIT + DREADS.VADDRAW, the aof dumpKey form). Redis keeps vector
/// sets as an opaque module type, so DUMP payloads do not cross between the two;
/// 0x40 sits clear of every Redis/Valkey type byte.
enum ubyte RDB_TYPE_DREADS_VSET = 0x40;
/// dreads-PRIVATE: a RedisJSON document, as its JSON text (the aof dumpKey's
/// JSON.SET); Redis keeps it as an opaque module type.
enum ubyte RDB_TYPE_DREADS_JSON = 0x41;
/// dreads-PRIVATE: an FT.SUGADD dictionary ("trietype0"): n, then per entry
/// the term, the score as text, a payload flag and the payload.
enum ubyte RDB_TYPE_DREADS_SUG = 0x42;

// length-encoding prefixes (top 2 bits of the first byte)
private enum ubyte RDB_6BITLEN = 0;
private enum ubyte RDB_14BITLEN = 1;
private enum ubyte RDB_32BITLEN = 0x80;
private enum ubyte RDB_64BITLEN = 0x81;
private enum ubyte RDB_ENCVAL = 3;
private enum ubyte RDB_ENC_INT8 = 0;
private enum ubyte RDB_ENC_INT16 = 1;
private enum ubyte RDB_ENC_INT32 = 2;
private enum ubyte RDB_ENC_LZF = 3;

// ---------------------------------------------------------------------------
// CRC64 (Jones, reflected) — the DUMP footer checksum. Table built once at start.
// ---------------------------------------------------------------------------

// Computed at compile time (CTFE) so this module has no `shared static this` —
// a runtime ctor would create a cyclic module-init dependency with scripting.
private static immutable ulong[256] crcTable = () {
    ulong[256] t;
    enum ulong REV_POLY = 0x95ac9329ac4bc9b5; // reflected Jones poly (Valkey crcspeed.c)
    foreach (i; 0 .. 256)
    {
        ulong crc = i;
        foreach (_; 0 .. 8)
            crc = (crc & 1) ? (crc >> 1) ^ REV_POLY : crc >> 1;
        t[i] = crc;
    }
    return t;
}();

/// Redis/Valkey CRC64 (seed 0), used for the DUMP payload footer.
/// [k][b]: the byte `b` with `k` bytes of 0 behind it.
private immutable ulong[256][8] crcTables = () {
    ulong[256][8] t;
    t[0] = crcTable;
    foreach (k; 1 .. 8)
        foreach (b; 0 .. 256)
            t[k][b] = t[0][t[k - 1][b] & 0xff] ^ (t[k - 1][b] >> 8);
    return t;
}();

ulong crc64(ulong crc, scope const(ubyte)[] s) @nogc nothrow
{
    while (s.length >= 8) // eight bytes at once: what each of them adds is known beforehand
    {
        immutable x = crc ^ (() @trusted => *cast(const(ulong)*) s.ptr)();
        crc = crcTables[7][x & 0xff] ^ crcTables[6][x >> 8 & 0xff] ^ crcTables[5][x >> 16 & 0xff]
            ^ crcTables[4][x >> 24 & 0xff] ^ crcTables[3][x >> 32 & 0xff] ^ crcTables[2][x >> 40 & 0xff]
            ^ crcTables[1][x >> 48 & 0xff] ^ crcTables[0][x >> 56];
        s = s[8 .. $];
    }
    foreach (b; s)
        crc = crcTables[0][(crc ^ b) & 0xff] ^ (crc >> 8);
    return crc;
}

// ---------------------------------------------------------------------------
// Writer primitives — append RDB bytes to a ByteBuffer.
// ---------------------------------------------------------------------------

struct RdbWriter
{
    ByteBuffer* o;

    void u8(ubyte b) @nogc nothrow
    {
        o.appendByte(b);
    }

    void raw(scope const(void)[] bytes) @nogc nothrow
    {
        o.append(bytes);
    }

    /// Length-prefix varint (Valkey rdbSaveLen): 6/14/32/64-bit, big-endian tails.
    void saveLen(ulong n) @nogc nothrow
    {
        if (n < (1 << 6))
            u8(cast(ubyte)((RDB_6BITLEN << 6) | n));
        else if (n < (1 << 14))
        {
            u8(cast(ubyte)((RDB_14BITLEN << 6) | ((n >> 8) & 0x3F)));
            u8(cast(ubyte)(n & 0xFF));
        }
        else if (n <= uint.max)
        {
            u8(RDB_32BITLEN);
            foreach_reverse (i; 0 .. 4)
                u8(cast(ubyte)((n >> (i * 8)) & 0xFF)); // big-endian
        }
        else
        {
            u8(RDB_64BITLEN);
            foreach_reverse (i; 0 .. 8)
                u8(cast(ubyte)((n >> (i * 8)) & 0xFF)); // big-endian
        }
    }

    /// A raw string: length prefix then bytes. We never int-encode or LZF on
    /// write (RESTORE re-derives the int encoding); both are valid RDB.
    void saveRawString(scope const(char)[] s) @nogc nothrow
    {
        saveLen(s.length);
        o.append(s);
    }

    /// Absolute millisecond time — 8 bytes little-endian (rdbSaveMillisecondTime).
    void saveMillis(long t) @nogc nothrow
    {
        foreach (i; 0 .. 8)
            u8(cast(ubyte)((cast(ulong) t >> (i * 8)) & 0xFF));
    }

    /// A binary double — the IEEE-754 bit pattern, 8 bytes little-endian (ZSET_2).
    void saveBinaryDouble(double d) @nogc nothrow @trusted
    {
        immutable ulong bits = *cast(ulong*)&d;
        foreach (i; 0 .. 8)
            u8(cast(ubyte)((bits >> (i * 8)) & 0xFF));
    }
}

// ---------------------------------------------------------------------------
// Minimal listpack ENCODER — just enough to build stream-entry listpacks for
// DUMP: 7-bit-uint / 64-bit-int integers, 6/12/32-bit strings, per-element
// backlen, 6-byte header (total-bytes LE + num-elements LE), 0xFF terminator.
// Byte layout is the external listpack spec (Valkey listpack.c, BSD-3) — a wire
// format, not architecture. Builds into a caller-owned ByteBuffer.
// ---------------------------------------------------------------------------
struct LpBuilder
{
    private ByteBuffer* b;
    private size_t start; // header offset within *b
    private uint count;

    void begin(ByteBuffer* buf) @nogc nothrow
    {
        b = buf;
        start = b.length;
        count = 0;
        foreach (_; 0 .. 6)
            b.appendByte(0); // header placeholder (4B total-bytes + 2B num-elements)
    }

    private void backlen(size_t elemLen) @nogc nothrow
    {
        // element length -> variable backlen, MSB group first, continuation bit set
        // on every byte but the first (so it can be walked backwards)
        ubyte[5] t = void;
        size_t n;
        if (elemLen <= 127)
            t[0] = cast(ubyte) elemLen, n = 1;
        else if (elemLen <= 16_383)
            t[0] = cast(ubyte)(elemLen >> 7),
                t[1] = cast(ubyte)((elemLen & 127) | 128), n = 2;
        else if (elemLen <= 2_097_151)
            t[0] = cast(ubyte)(elemLen >> 14),
                t[1] = cast(ubyte)(((elemLen >> 7) & 127) | 128),
                t[2] = cast(ubyte)((elemLen & 127) | 128), n = 3;
        else
            t[0] = cast(ubyte)(elemLen >> 21),
                t[1] = cast(ubyte)(((elemLen >> 14) & 127) | 128),
                t[2] = cast(ubyte)(((elemLen >> 7) & 127) | 128),
                t[3] = cast(ubyte)((elemLen & 127) | 128), n = 4;
        foreach (i; 0 .. n)
            b.appendByte(t[i]);
    }

    void appendInt(long v) @nogc nothrow
    {
        immutable s = b.length;
        if (v >= 0 && v <= 127)
            b.appendByte(cast(ubyte) v); // LP_ENCODING_7BIT_UINT
        else
        {
            b.appendByte(0xF4); // LP_ENCODING_64BIT_INT
            immutable ulong u = cast(ulong) v;
            foreach (i; 0 .. 8)
                b.appendByte(cast(ubyte)((u >> (i * 8)) & 0xFF));
        }
        backlen(b.length - s);
        count++;
    }

    void appendStr(scope const(char)[] str) @nogc nothrow
    {
        immutable s = b.length;
        if (str.length <= 63)
            b.appendByte(cast(ubyte)(0x80 | str.length)); // 6BIT_STR
        else if (str.length <= 4095)
        {
            b.appendByte(cast(ubyte)(0xE0 | (str.length >> 8))); // 12BIT_STR
            b.appendByte(cast(ubyte)(str.length & 0xFF));
        }
        else
        {
            b.appendByte(0xF0); // 32BIT_STR
            foreach (i; 0 .. 4)
                b.appendByte(cast(ubyte)((str.length >> (i * 8)) & 0xFF));
        }
        b.append(str);
        backlen(b.length - s);
        count++;
    }

    void end() @nogc nothrow
    {
        b.appendByte(0xFF); // LP_EOF
        immutable total = b.length - start;
        auto d = b.data; // fetch after all appends (may have reallocated)
        d[start] = cast(ubyte) total;
        d[start + 1] = cast(ubyte)(total >> 8);
        d[start + 2] = cast(ubyte)(total >> 16);
        d[start + 3] = cast(ubyte)(total >> 24);
        immutable nel = count > 65_535 ? 65_535 : count;
        d[start + 4] = cast(ubyte) nel;
        d[start + 5] = cast(ubyte)(nel >> 8);
    }
}

// ---------------------------------------------------------------------------
// Reader primitives — consume RDB bytes from a slice with a cursor. Every reader
// method returns false on truncation/format error so the caller can reply
// "Bad data format" instead of trusting a partial parse.
// ---------------------------------------------------------------------------

/// LZF: a control byte under 32 is followed by that many literals and one more; any other
/// has in its top 3 bits a length (7: the next byte is added) and, in the rest and the
/// byte after, how far back to copy that and two more from. `to` must come out full.
bool lzfUnpack(scope const(ubyte)[] from, scope ubyte[] to) @nogc nothrow @safe
{
    size_t i, o;
    while (i < from.length)
    {
        immutable c = from[i++];
        if (c < 32)
        {
            immutable n = c + 1;
            if (n > from.length - i || n > to.length - o)
                return false;
            to[o .. o + n] = from[i .. i + n];
            i += n;
            o += n;
            continue;
        }
        size_t n = c >> 5;
        if (n == 7)
        {
            if (i >= from.length)
                return false;
            n += from[i++];
        }
        n += 2;
        if (i >= from.length)
            return false;
        immutable back = ((c & 31) << 8 | from[i++]) + 1;
        if (back > o || n > to.length - o)
            return false;
        foreach (_; 0 .. n) // (they may overlap: a run)
        {
            to[o] = to[o - back];
            o++;
        }
    }
    return o == to.length;
}

struct RdbReader
{
    const(ubyte)[] data;
    size_t pos;
    private char[24] intScratch; // int-encoded strings materialize here
    private Unpacked* unpacked; // compressed ones, for as long as the reader lives

    private struct Unpacked
    {
        Unpacked* next;
    }

    @disable this(this);

    ~this() @nogc nothrow @trusted
    {
        import core.stdc.stdlib : free;

        while (unpacked !is null)
        {
            auto n = unpacked.next;
            free(unpacked);
            unpacked = n;
        }
    }

    /// A compressed string: its length packed, its length, the bytes.
    private bool loadPacked(out const(char)[] s) @nogc nothrow @trusted
    {
        import core.stdc.stdlib : malloc;

        ulong plen, len;
        bool enc;
        if (!loadLen(plen, enc) || enc || !loadLen(len, enc) || enc)
            return false;
        // (three bytes give 264 at most: a length that cannot be is not allocated)
        if (plen > data.length || plen > data.length - pos || len > plen * 88 + 88)
            return false;
        auto u = cast(Unpacked*) malloc(Unpacked.sizeof + cast(size_t) len + 1);
        if (u is null)
            return false;
        u.next = unpacked;
        unpacked = u;
        auto to = (cast(ubyte*)(u + 1))[0 .. cast(size_t) len];
        if (!lzfUnpack(data[pos .. pos + cast(size_t) plen], to))
            return false;
        pos += cast(size_t) plen;
        s = cast(const(char)[]) to;
        return true;
    }

    bool u8(out ubyte b) @nogc nothrow
    {
        if (pos >= data.length)
            return false;
        b = data[pos++];
        return true;
    }

    /// Read a length varint. `encoded` is set when the byte was a special
    /// (11xxxxxx) encoding — the low 6 bits are the sub-type, handled by loadString.
    bool loadLen(out ulong len, out bool encoded) @nogc nothrow
    {
        ubyte b;
        if (!u8(b))
            return false;
        immutable type = (b & 0xC0) >> 6;
        if (type == RDB_6BITLEN)
        {
            len = b & 0x3F;
            return true;
        }
        else if (type == RDB_14BITLEN)
        {
            ubyte b2;
            if (!u8(b2))
                return false;
            len = ((cast(ulong)(b & 0x3F)) << 8) | b2;
            return true;
        }
        else if (type == RDB_ENCVAL)
        {
            len = b & 0x3F;
            encoded = true;
            return true;
        }
        else if (b == RDB_32BITLEN)
        {
            if (pos + 4 > data.length)
                return false;
            len = 0;
            foreach (i; 0 .. 4)
                len = (len << 8) | data[pos++]; // big-endian
            return true;
        }
        else if (b == RDB_64BITLEN)
        {
            if (pos + 8 > data.length)
                return false;
            len = 0;
            foreach (i; 0 .. 8)
                len = (len << 8) | data[pos++]; // big-endian
            return true;
        }
        return false;
    }

    /// Read a string object. Plain strings return a zero-copy slice into `data`;
    /// int-encoded ones materialize into the reader's scratch, compressed ones
    /// in memory of the reader's.
    bool loadString(out const(char)[] s) @nogc nothrow @trusted
    {
        ulong len;
        bool enc;
        if (!loadLen(len, enc))
            return false;
        if (enc)
        {
            if (len == RDB_ENC_INT8)
            {
                ubyte b;
                if (!u8(b))
                    return false;
                s = fmtLong(cast(byte) b, intScratch);
                return true;
            }
            else if (len == RDB_ENC_INT16)
            {
                if (pos + 2 > data.length)
                    return false;
                short v = cast(short)(data[pos] | (data[pos + 1] << 8)); // LE
                pos += 2;
                s = fmtLong(v, intScratch);
                return true;
            }
            else if (len == RDB_ENC_INT32)
            {
                if (pos + 4 > data.length)
                    return false;
                int v = data[pos] | (data[pos + 1] << 8) | (data[pos + 2] << 16) | (
                    data[pos + 3] << 24); // LE
                pos += 4;
                s = fmtLong(v, intScratch);
                return true;
            }
            else if (len == RDB_ENC_LZF)
                return loadPacked(s);
            return false;
        }
        // `len` is an attacker-controlled 64-bit RDB length, so any `pos + len`
        // against the buffer can wrap past the guard (crafted RESTORE -> OOB slice
        // -> crash/RCE). Two guards, robust even if the optimizer rewrites the
        // remaining-space check back into an overflowing `pos + len` (LDC/LLVM does
        // that — visible only in the disassembly): FIRST bound `len` by the whole
        // buffer with a plain comparison (no arithmetic to wrap); a dumped string
        // can't exceed the payload it lives in. That makes the following `pos + len`
        // un-wrappable (len, pos both <= data.length), so the exact remaining-space
        // check is safe regardless of how it compiles.
        if (len > data.length)
            return false;
        if (len > data.length - pos)
            return false;
        s = cast(const(char)[]) data[pos .. pos + cast(size_t) len];
        pos += cast(size_t) len;
        return true;
    }

    /// 8-byte little-endian millisecond time.
    bool loadMillis(out long t) @nogc nothrow
    {
        if (pos + 8 > data.length)
            return false;
        ulong v = 0;
        foreach (i; 0 .. 8)
            v |= (cast(ulong) data[pos + i]) << (i * 8);
        pos += 8;
        t = cast(long) v;
        return true;
    }

    /// 8-byte little-endian binary double (ZSET_2).
    bool loadBinaryDouble(out double d) @nogc nothrow @trusted
    {
        if (pos + 8 > data.length)
            return false;
        ulong bits = 0;
        foreach (i; 0 .. 8)
            bits |= (cast(ulong) data[pos + i]) << (i * 8);
        pos += 8;
        d = *cast(double*)&bits;
        return true;
    }
}

// ---------------------------------------------------------------------------
// Footer: DUMP payload = <type + value> + RDB version (2B LE) + CRC64 (8B LE).
// ---------------------------------------------------------------------------

/// Append the version + CRC64 footer over everything already in `o` (the value).
void appendFooter(ref ByteBuffer o) @nogc nothrow
{
    appendFooter(o, o.length ? versionOf(o.data[0]) : RDB_VERSION);
}

void appendFooter(ref ByteBuffer o, ushort ver) @nogc nothrow
{
    o.appendByte(ver & 0xFF);
    o.appendByte((ver >> 8) & 0xFF);
    immutable crc = crc64(0, cast(const(ubyte)[]) o.data);
    foreach (i; 0 .. 8)
        o.appendByte(cast(ubyte)((crc >> (i * 8)) & 0xFF));
}

/// Validate a RESTORE payload's footer: version accepted and CRC matches. On
/// success `body_` is the value bytes (type + value, footer stripped).
bool verifyFooter(scope const(ubyte)[] payload, out const(ubyte)[] body_,
    bool strictVersion = true) @nogc nothrow
{
    if (payload.length < 10)
        return false;
    immutable n = payload.length - 10;
    immutable ushort ver = cast(ushort)(payload[n] | (payload[n + 1] << 8));
    if (strictVersion && ver > RDB_VERSION_READ) // relaxed: best-effort decode of a future dump
        return false;
    // CRC64 covers the value bytes + the 2 version bytes; 0 means "not checked".
    ulong stored = 0;
    foreach (i; 0 .. 8)
        stored |= (cast(ulong) payload[n + 2 + i]) << (i * 8);
    if (stored != 0)
    {
        immutable calc = crc64(0, payload[0 .. n + 2]);
        if (calc != stored)
            return false;
    }
    body_ = payload[0 .. n];
    return true;
}

// Parse a stream id "ms-seq" into its two parts (seq defaults to 0 if omitted).
private bool parseStreamId(scope const(char)[] s, out ulong ms, out ulong seq) @nogc nothrow
{
    size_t i = 0;
    if (s.length == 0)
        return false;
    while (i < s.length && s[i] != '-')
    {
        if (s[i] < '0' || s[i] > '9')
            return false;
        ms = ms * 10 + (s[i] - '0');
        i++;
    }
    if (i < s.length) // skip '-' and read seq
    {
        i++;
        while (i < s.length)
        {
            if (s[i] < '0' || s[i] > '9')
                return false;
            seq = seq * 10 + (s[i] - '0');
            i++;
        }
    }
    return true;
}

// ---------------------------------------------------------------------------
// Encoder: one key's compactor commands  ->  RDB value (type + serialized).
// The commands come from dumpKey(valueOnly): SET / RPUSH / SADD / HSET (+
// HPEXPIREAT for field TTLs) / ZADD / XADD+XSETID+XGROUP (stream). Never RObj.
// ---------------------------------------------------------------------------

/// Append the RDB value (type byte + body) for the key whose rebuild `commands`
/// are given. Returns false on an unsupported command or malformed input.
bool commandsToRdb(scope const(ubyte)[] commands, ref Arena arena, ref ByteBuffer sink) @nogc nothrow
{
    enum Kind
    {
        none,
        str,
        list,
        set,
        hash,
        zset,
        stream,
        vset,
        json,
        sug
    }

    Kind kind = Kind.none;
    // vector set: the restore commands, flattened (verb, argc, args after the key)
    Vector!(const(char)[]) vVerb;
    Vector!size_t vArgc;
    Vector!(const(char)[]) vArgs;
    const(char)[] strVal;
    Vector!(const(char)[]) members; // list or set elements (in order)
    Vector!(const(char)[]) hf, hv; // hash fields / values (parallel)
    Vector!ulong httl; // parallel field TTLs (0 = none)
    size_t hAt; // where the next field with a TTL is looked for: they come in the fields' order
    Vector!(const(char)[]) zm; // zset members
    Vector!double zs; // parallel zset scores
    // stream: entries in id order (parallel arrays), then groups
    Vector!ulong stMs, stSeq; // per-entry id
    Vector!size_t stNF; // per-entry field count
    Vector!bool stDel; // per-entry deleted (XADD+XDEL history marker)
    Vector!(const(char)[]) stF, stV; // flat field/value pairs across all entries
    ulong stLastMs, stLastSeq, stMaxDelMs, stMaxDelSeq, stAdded;
    Vector!(const(char)[]) stGName; // consumer group names
    Vector!ulong stGMs, stGSeq; // group last-delivered id
    Vector!long stGRead; // entries-read, -1 = unknown
    // consumers and pending entries of all the groups, group after group
    Vector!(const(char)[]) stCName;
    Vector!size_t stCGroup;
    Vector!long stCSeen, stCActive; // active 0 = never
    Vector!StreamID stPId;
    Vector!ulong stPTime, stPCount;
    Vector!size_t stPCons; // index in stCName
    enum NOBODY = size_t.max; // (given back: these come in their line)
    bool givenBack;
    // what XADD IDMP remembers: producer after producer
    bool idmp;
    ulong[4] idmpN; // seconds, most, added, duplicates
    Vector!(const(char)[]) idOf, idName;
    Vector!StreamID idEntry;
    Vector!size_t stPGroup;

    // the consumer of that name in the last group; a new one if there is none
    HashMap!size_t known; // the last group's
    scope (exit)
        known.free();
    size_t knownOf = size_t.max;
    size_t consumerAt(const(char)[] name) @nogc nothrow
    {
        if (knownOf != stGName.length)
        {
            known.free();
            knownOf = stGName.length;
        }
        if (auto c = known.get(name))
            return *c;
        known.set(name, stCName.length);
        stCName.put(name);
        stCGroup.put(stGName.length - 1);
        stCSeen.put(detNow());
        stCActive.put(0);
        return stCName.length - 1;
    }

    size_t pos = 0;
    RVal cmd;
    while (pos < commands.length)
    {
        if (parseCommand(commands, pos, arena, cmd) != ParseStatus.ok
            || cmd.type != RType.Array || cmd.arr.length < 2)
            return false;
        auto verb = cmd.arr[0].str;
        if (verb == "SET")
        {
            if (cmd.arr.length < 3)
                return false;
            kind = Kind.str;
            strVal = cmd.arr[2].str;
        }
        else if (verb == "RPUSH")
        {
            kind = Kind.list;
            foreach (ref a; cmd.arr[2 .. $])
                members.put(a.str);
        }
        else if (verb == "SADD")
        {
            kind = Kind.set;
            foreach (ref a; cmd.arr[2 .. $])
                members.put(a.str);
        }
        else if (verb == "HSET")
        {
            kind = Kind.hash;
            for (size_t i = 2; i + 1 < cmd.arr.length; i += 2)
            {
                hf.put(cmd.arr[i].str);
                hv.put(cmd.arr[i + 1].str);
                httl.put(0);
            }
        }
        else if (verb == "HPEXPIREAT")
        {
            // HPEXPIREAT key ms FIELDS 1 field
            if (cmd.arr.length < 6)
                return false;
            long ms;
            if (!parseLong(cmd.arr[2].str, ms))
                return false;
            auto field = cmd.arr[5].str;
            foreach (_; 0 .. hf.length)
            {
                immutable j = hAt;
                hAt = j + 1 == hf.length ? 0 : j + 1;
                if (hf[j] == field)
                {
                    httl[j] = cast(ulong) ms;
                    break;
                }
            }
        }
        else if (verb == "ZADD")
        {
            kind = Kind.zset;
            for (size_t i = 2; i + 1 < cmd.arr.length; i += 2)
            {
                double sc;
                if (!parseDouble(cmd.arr[i].str, sc))
                    return false;
                zs.put(sc);
                zm.put(cmd.arr[i + 1].str);
            }
        }
        else if (verb == "XADD")
        {
            // XADD key id field value ...
            if (cmd.arr.length < 5 || (cmd.arr.length & 1) == 0)
                return false;
            ulong ms, seq;
            if (!parseStreamId(cmd.arr[2].str, ms, seq))
                return false;
            kind = Kind.stream;
            stMs.put(ms);
            stSeq.put(seq);
            stDel.put(false);
            stNF.put((cmd.arr.length - 3) / 2);
            for (size_t i = 3; i + 1 < cmd.arr.length; i += 2)
            {
                stF.put(cmd.arr[i].str);
                stV.put(cmd.arr[i + 1].str);
            }
            stAdded++;
            if (ms > stLastMs || (ms == stLastMs && seq >= stLastSeq))
                stLastMs = ms, stLastSeq = seq;
        }
        else if (verb == "XDEL")
        {
            // XDEL key id... — entries that were there only to be claimed
            foreach (ref a; cmd.arr[2 .. $])
            {
                StreamID id;
                if (!parseStreamId(a.str, id.ms, id.seq))
                    return false;
                size_t lo = 0, hi = stMs.length;
                while (lo < hi)
                {
                    immutable mid = lo + (hi - lo) / 2;
                    if (StreamID(stMs[mid], stSeq[mid]) < id)
                        lo = mid + 1;
                    else
                        hi = mid;
                }
                if (lo < stMs.length && stMs[lo] == id.ms && stSeq[lo] == id.seq)
                    stDel[lo] = true;
            }
        }
        else if (verb == "XSETID")
        {
            // XSETID key last ENTRIESADDED n MAXDELETEDID id
            long added;
            if (cmd.arr.length != 7 || !parseStreamId(cmd.arr[2].str, stLastMs, stLastSeq)
                    || !parseLong(cmd.arr[4].str, added)
                    || !parseStreamId(cmd.arr[6].str, stMaxDelMs, stMaxDelSeq))
                return false;
            stAdded = added;
            if (kind == Kind.none)
                kind = Kind.stream;
        }
        else if (verb == "XGROUP")
        {
            // XGROUP CREATE key group id [MKSTREAM] [ENTRIESREAD n]
            if (cmd.arr.length >= 5 && cmd.arr[1].str == "CREATE")
            {
                ulong ms, seq;
                if (parseStreamId(cmd.arr[4].str, ms, seq))
                {
                    long read = -1;
                    if (cmd.arr.length > 6)
                        cast(void) parseLong(cmd.arr[$ - 1].str, read);
                    stGName.put(cmd.arr[3].str);
                    stGMs.put(ms);
                    stGSeq.put(seq);
                    stGRead.put(read);
                }
                if (kind == Kind.none)
                    kind = Kind.stream;
            }
            else if ((cmd.arr.length == 5 || cmd.arr.length == 9) && cmd.arr[1].str == "CREATECONSUMER")
            {
                // ... SEENTIME ms ACTIVETIME ms
                immutable c = consumerAt(cmd.arr[4].str);
                if (cmd.arr.length == 9 && (!parseLong(cmd.arr[6].str, stCSeen[c]) || !parseLong(cmd.arr[8].str, stCActive[c])))
                    return false;
            }
            else if (cmd.arr.length == 4 && cmd.arr[1].str == "DESTROY" && stGName.length)
            {
                stGName.popBack(); // (made only to make the stream)
                stGMs.popBack();
                stGSeq.popBack();
                stGRead.popBack();
            }
            else
                return false;
        }
        else if (verb == "XCLAIM")
        {
            // XCLAIM key group consumer 0 id... TIME t RETRYCOUNT n FORCE JUSTID
            long time, count;
            if (cmd.arr.length < 12 || !parseLong(cmd.arr[$ - 5].str, time)
                    || !parseLong(cmd.arr[$ - 3].str, count))
                return false;
            immutable c = consumerAt(cmd.arr[3].str);
            foreach (ref a; cmd.arr[5 .. $ - 6])
            {
                StreamID id;
                if (!parseStreamId(a.str, id.ms, id.seq))
                    return false;
                stPId.put(id);
                stPTime.put(time);
                stPCount.put(count);
                stPCons.put(c);
                stPGroup.put(stGName.length - 1);
            }
        }
        else if (verb == "XNACK")
        {
            // XNACK key group FAIL IDS n id... RETRYCOUNT n FORCE
            long count;
            if (cmd.arr.length < 10 || stGName.length == 0 || !parseLong(cmd.arr[$ - 2].str, count))
                return false;
            givenBack = true;
            foreach (ref a; cmd.arr[6 .. $ - 3])
            {
                StreamID id;
                if (!parseStreamId(a.str, id.ms, id.seq))
                    return false;
                stPId.put(id);
                stPTime.put(0);
                stPCount.put(count);
                stPCons.put(NOBODY);
                stPGroup.put(stGName.length - 1);
            }
        }
        else if (verb == "DREADS.XIDMP")
        {
            // DREADS.XIDMP key seconds most added duplicates [producer name entry ...]
            if (cmd.arr.length < 6 || (cmd.arr.length - 6) % 3)
                return false;
            idmp = true;
            foreach (i, ref n; idmpN)
            {
                long v;
                if (!parseLong(cmd.arr[2 + i].str, v))
                    return false;
                n = v;
            }
            for (size_t i = 6; i < cmd.arr.length; i += 3)
            {
                StreamID id;
                if (!parseStreamId(cmd.arr[i + 2].str, id.ms, id.seq))
                    return false;
                idOf.put(cmd.arr[i].str);
                idName.put(cmd.arr[i + 1].str);
                idEntry.put(id);
            }
        }
        else if (verb == "FT.SUGADD")
        {
            // FT.SUGADD key term score [PAYLOAD p]
            if ((kind != Kind.none && kind != Kind.sug) || (cmd.arr.length != 4 && cmd.arr.length != 6))
                return false;
            kind = Kind.sug;
            vVerb.put(cmd.arr[2].str);
            vArgs.put(cmd.arr[3].str);
            vArgs.put(cmd.arr.length == 6 ? cmd.arr[5].str : null);
        }
        else if (verb == "JSON.SET")
        {
            if (kind != Kind.none || cmd.arr.length != 4)
                return false;
            kind = Kind.json;
            strVal = cmd.arr[3].str;
        }
        else if (verb == "DREADS.VINIT" || verb == "DREADS.VADDRAW" || verb == "DREADS.VINIT2"
                || verb == "DREADS.VNODE" || verb == "DREADS.VGRAPH")
        {
            if (kind != Kind.none && kind != Kind.vset)
                return false;
            kind = Kind.vset;
            vVerb.put(verb);
            vArgc.put(cmd.arr.length - 2);
            foreach (ref a; cmd.arr[2 .. $])
                vArgs.put(a.str);
        }
        else
            return false; // unknown compactor verb
    }

    auto w = RdbWriter(&sink);
    final switch (kind)
    {
    case Kind.none:
        return false;
    case Kind.json:
        w.u8(RDB_TYPE_DREADS_JSON);
        w.saveRawString(strVal);
        break;
    case Kind.sug:
        w.u8(RDB_TYPE_DREADS_SUG);
        w.saveLen(vVerb.length);
        foreach (j; 0 .. vVerb.length)
        {
            w.saveRawString(vVerb[j]);
            w.saveRawString(vArgs[2 * j]);
            immutable hasPl = vArgs[2 * j + 1] !is null;
            w.saveLen(hasPl ? 1 : 0);
            if (hasPl)
                w.saveRawString(vArgs[2 * j + 1]);
        }
        break;
    case Kind.vset:
        {
            w.u8(RDB_TYPE_DREADS_VSET);
            w.saveLen(vVerb.length);
            size_t ai = 0;
            foreach (j; 0 .. vVerb.length)
            {
                w.saveRawString(vVerb[j]);
                w.saveLen(vArgc[j]);
                foreach (_; 0 .. vArgc[j])
                    w.saveRawString(vArgs[ai++]);
            }
            break;
        }
    case Kind.str:
        w.u8(RDB_TYPE_STRING);
        w.saveRawString(strVal);
        break;
    case Kind.list:
        w.u8(RDB_TYPE_LIST);
        w.saveLen(members.length);
        foreach (m; members[])
            w.saveRawString(m);
        break;
    case Kind.set:
        w.u8(RDB_TYPE_SET);
        w.saveLen(members.length);
        foreach (m; members[])
            w.saveRawString(m);
        break;
    case Kind.hash:
        bool anyTTL = false;
        foreach (t; httl[])
            if (t != 0)
            {
                anyTTL = true;
                break;
            }
        w.u8(anyTTL ? RDB_TYPE_HASH_2 : RDB_TYPE_HASH);
        w.saveLen(hf.length);
        foreach (j; 0 .. hf.length)
        {
            w.saveRawString(hf[j]);
            w.saveRawString(hv[j]);
            if (anyTTL)
                w.saveMillis(cast(long) httl[j]);
        }
        break;
    case Kind.zset:
        w.u8(RDB_TYPE_ZSET_2);
        w.saveLen(zm.length);
        foreach (j; 0 .. zm.length)
        {
            w.saveRawString(zm[j]);
            w.saveBinaryDouble(zs[j]);
        }
        break;
    case Kind.stream:
        {
            w.u8(givenBack || idmp ? RDB_TYPE_STREAM_REDIS_8 : RDB_TYPE_STREAM_LISTPACKS_3); // (the first that has them)
            size_t live = 0;
            foreach (j; 0 .. stMs.length)
                if (!stDel[j])
                    live++;
            w.saveLen(live); // number of listpacks — one per live entry
            static ByteBuffer lpbuf; // TLS scratch for a single entry's listpack
            size_t vidx = 0; // cursor into flat stF/stV
            ulong firstMs = 0, firstSeq = 0;
            bool haveFirst = false;
            foreach (j; 0 .. stMs.length)
            {
                immutable nf = stNF[j];
                if (stDel[j])
                {
                    vidx += nf;
                    continue;
                }
                if (!haveFirst)
                    firstMs = stMs[j], firstSeq = stSeq[j], haveFirst = true;
                // rax key = 16-byte big-endian streamID (ms 8B, seq 8B)
                ubyte[16] idkey = void;
                foreach (b2; 0 .. 8)
                    idkey[b2] = cast(ubyte)((stMs[j] >> (56 - b2 * 8)) & 0xFF);
                foreach (b2; 0 .. 8)
                    idkey[8 + b2] = cast(ubyte)((stSeq[j] >> (56 - b2 * 8)) & 0xFF);
                w.saveRawString(cast(const(char)[]) idkey[]);
                // one-entry listpack: master (fields) + one SAMEFIELDS entry
                lpbuf.clear();
                LpBuilder lb;
                lb.begin(&lpbuf);
                lb.appendInt(1); // count
                lb.appendInt(0); // deleted
                lb.appendInt(cast(long) nf); // master field count
                foreach (fi; 0 .. nf)
                    lb.appendStr(stF[vidx + fi]);
                lb.appendInt(0); // master terminator
                lb.appendInt(2); // flags = SAMEFIELDS
                lb.appendInt(0); // ms-diff (this IS the master)
                lb.appendInt(0); // seq-diff
                foreach (fi; 0 .. nf)
                    lb.appendStr(stV[vidx + fi]);
                lb.appendInt(cast(long)(nf + 3)); // lp_count
                lb.end();
                w.saveRawString(cast(const(char)[]) lpbuf.data);
                vidx += nf;
            }
            w.saveLen(live); // length
            w.saveLen(stLastMs);
            w.saveLen(stLastSeq);
            w.saveLen(firstMs);
            w.saveLen(firstSeq);
            w.saveLen(stMaxDelMs);
            w.saveLen(stMaxDelSeq);
            w.saveLen(stAdded);
            w.saveLen(stGName.length); // consumer groups
            void u64(ulong v) @nogc nothrow
            {
                foreach (b; 0 .. 8)
                    w.u8(cast(ubyte)(v >> (8 * b)));
            }

            void rawId(StreamID id) @nogc nothrow
            {
                foreach_reverse (b; 0 .. 8)
                    w.u8(cast(ubyte)(id.ms >> (8 * b)));
                foreach_reverse (b; 0 .. 8)
                    w.u8(cast(ubyte)(id.seq >> (8 * b)));
            }

            size_t p0 = 0, c0 = 0; // where the group's begin
            foreach (g; 0 .. stGName.length)
            {
                w.saveRawString(stGName[g]);
                w.saveLen(stGMs[g]);
                w.saveLen(stGSeq[g]);
                w.saveLen(cast(ulong) stGRead[g]);
                size_t p1 = p0, c1 = c0;
                while (p1 < stPId.length && stPGroup[p1] == g)
                    p1++;
                while (c1 < stCName.length && stCGroup[c1] == g)
                    c1++;
                w.saveLen(p1 - p0);
                auto byId = arena.allocArray!size_t(p1 - p0);
                size_t nobodys;
                foreach (i, ref p; byId)
                {
                    p = p0 + i;
                    nobodys += stPCons[p] == NOBODY;
                }
                if (nobodys)
                {
                    import std.algorithm.sorting : sort;

                    cast(void) sort!((a, b) => stPId[a] < stPId[b])(byId);
                }
                foreach (p; byId)
                {
                    rawId(stPId[p]);
                    u64(stPTime[p]);
                    w.saveLen(stPCount[p]);
                }
                w.saveLen(c1 - c0);
                // the pending ones consumer after consumer; ends[c]: where those of c end
                auto ends = arena.allocArray!size_t(c1 - c0 + 1);
                ends[] = 0;
                foreach (p; p0 .. p1)
                    if (stPCons[p] != NOBODY)
                        ends[stPCons[p] - c0 + 1]++;
                foreach (c; 1 .. ends.length)
                    ends[c] += ends[c - 1];
                auto order = arena.allocArray!size_t(p1 - p0);
                foreach (p; p0 .. p1)
                    if (stPCons[p] != NOBODY)
                        order[ends[stPCons[p] - c0]++] = p;
                size_t from = 0;
                foreach (c; c0 .. c1)
                {
                    immutable to = ends[c - c0];
                    w.saveRawString(stCName[c]);
                    u64(stCSeen[c]);
                    u64(stCActive[c] ? stCActive[c] : ulong.max);
                    w.saveLen(to - from);
                    foreach (p; order[from .. to])
                        rawId(stPId[p]);
                    from = to;
                }
                if (givenBack || idmp)
                {
                    w.saveLen(nobodys);
                    foreach (p; p0 .. p1)
                        if (stPCons[p] == NOBODY)
                            rawId(stPId[p]);
                }
                p0 = p1;
                c0 = c1;
            }
            if (givenBack || idmp)
            {
                if (!idmp)
                    idmpN = [DEFAULT, DEFAULT, 0, 0];
                w.saveLen(idmpN[0]);
                w.saveLen(idmpN[1]);
                size_t producers;
                foreach (i; 0 .. idOf.length)
                    producers += i == 0 || idOf[i] != idOf[i - 1];
                w.saveLen(producers);
                for (size_t i = 0, to; i < idOf.length; i = to)
                {
                    to = i + 1;
                    while (to < idOf.length && idOf[to] == idOf[i])
                        to++;
                    w.saveRawString(idOf[i]);
                    w.saveLen(to - i);
                    foreach (j; i .. to)
                    {
                        w.saveRawString(idName[j]);
                        w.saveLen(idEntry[j].ms);
                        w.saveLen(idEntry[j].seq);
                    }
                }
                w.saveLen(idmpN[2]);
                w.saveLen(idmpN[3]);
            }
            break;
        }
    }
    return true;
}

// ---------------------------------------------------------------------------
// Decoder: RDB value  ->  the RESP commands that rebuild `key`. Dispatch applies
// them (and logs them — the "vice-versa"). On
// `false` the caller must discard `sink` (it may hold a partial command).
// ---------------------------------------------------------------------------

bool rdbToCommands(scope const(char)[] key, scope const(ubyte)[] body_, ref ByteBuffer sink) @nogc nothrow
{
    auto r = RdbReader(body_, 0);
    ubyte type;
    if (!r.u8(type))
        return false;
    switch (type)
    {
    case RDB_TYPE_STRING:
        const(char)[] s;
        if (!r.loadString(s))
            return false;
        repArrayHeader(sink, 3);
        repBulk(sink, "SET");
        repBulk(sink, key);
        repBulk(sink, s);
        return true;
    case RDB_TYPE_LIST:
        return decodeStrings(r, key, "RPUSH", sink);
    case RDB_TYPE_SET:
        return decodeStrings(r, key, "SADD", sink);
    case RDB_TYPE_HASH:
    case RDB_TYPE_HASH_2:
        return decodeHash(r, type, key, sink);
    case RDB_TYPE_ZSET_2:
        return decodeZsetBinary(r, key, sink);
    case RDB_TYPE_SET_INTSET:
        const(char)[] isb;
        return r.loadString(isb) && decodeIntset(cast(const(ubyte)[]) isb, key, sink);
    case RDB_TYPE_HASH_LISTPACK:
        const(char)[] hlp;
        return r.loadString(hlp) && decodeListpackFlat(cast(const(ubyte)[]) hlp, key, "HSET", sink);
    case RDB_TYPE_SET_LISTPACK:
        const(char)[] slp;
        return r.loadString(slp) && decodeListpackFlat(cast(const(ubyte)[]) slp, key, "SADD", sink);
    case RDB_TYPE_ZSET_LISTPACK:
        const(char)[] zlp;
        return r.loadString(zlp) && decodeListpackZset(cast(const(ubyte)[]) zlp, key, sink);
    case RDB_TYPE_LIST_QUICKLIST_2:
        return decodeQuicklist2(r, key, sink);
    case RDB_TYPE_STREAM_LISTPACKS:
    case RDB_TYPE_STREAM_LISTPACKS_2:
    case RDB_TYPE_STREAM_LISTPACKS_3:
    case RDB_TYPE_STREAM_REDIS_8:
        return decodeStream(r, key, type, sink);
    case RDB_TYPE_DREADS_VSET:
        return decodeVset(r, key, sink);
    case RDB_TYPE_DREADS_SUG:
        {
            // only FT.SUGADD comes out, whatever the payload holds
            ulong n;
            bool e;
            if (!r.loadLen(n, e) || e)
                return false;
            foreach (_; 0 .. n)
            {
                const(char)[] t, sc, pl;
                ulong hp;
                if (!r.loadString(t) || !r.loadString(sc) || !r.loadLen(hp, e) || e)
                    return false;
                if (hp && !r.loadString(pl))
                    return false;
                repArrayHeader(sink, hp ? 6 : 4);
                repBulk(sink, "FT.SUGADD");
                repBulk(sink, key);
                repBulk(sink, t);
                repBulk(sink, sc);
                if (hp)
                {
                    repBulk(sink, "PAYLOAD");
                    repBulk(sink, pl);
                }
            }
            return true;
        }
    case RDB_TYPE_DREADS_JSON:
        {
            const(char)[] js;
            if (!r.loadString(js))
                return false;
            repArrayHeader(sink, 4);
            repBulk(sink, "JSON.SET");
            repBulk(sink, key);
            repBulk(sink, "$");
            repBulk(sink, js);
            return true;
        }
    default:
        return false; // ziplist/zipmap/quicklist-v1 / ZSET(3 ascii) / LZF: phase 2b
    }
}

// RDB_TYPE_DREADS_VSET -> its restore commands, re-keyed to `key`. ONLY the two
// internal restore verbs are accepted: a crafted RESTORE payload must not be able
// to smuggle any other command through (the CRC footer is not a security check).
private bool decodeVset(ref RdbReader r, scope const(char)[] key, ref ByteBuffer sink) @nogc nothrow
{
    ulong ncmd;
    bool e;
    bool native;
    if (!r.loadLen(ncmd, e) || e || ncmd == 0)
        return false;
    foreach (j; 0 .. ncmd)
    {
        const(char)[] verb;
        ulong argc;
        if (!r.loadString(verb) || !r.loadLen(argc, e) || e || argc > 16)
            return false;
        // two accepted shapes, nothing else:
        //   VINIT, VADDRAW*                (re-insertion form, V0-V3)
        //   VINIT2, VNODE*, VGRAPH (last)  (native graph form, D3)
        if (j == 0)
        {
            if (verb == "DREADS.VINIT")
                native = false;
            else if (verb == "DREADS.VINIT2")
                native = true;
            else
                return false;
        }
        else if (!native ? verb != "DREADS.VADDRAW"
                : (j + 1 == ncmd ? verb != "DREADS.VGRAPH" : verb != "DREADS.VNODE"))
            return false;
        repArrayHeader(sink, cast(size_t)(2 + argc));
        repBulk(sink, verb);
        repBulk(sink, key);
        foreach (_; 0 .. argc)
        {
            const(char)[] a;
            if (!r.loadString(a))
                return false;
            repBulk(sink, a);
        }
    }
    return true;
}

// A flat "len + N strings" body -> one RPUSH/SADD command.
private bool decodeStrings(ref RdbReader r, scope const(char)[] key,
    scope const(char)[] verb, ref ByteBuffer sink) @nogc nothrow
{
    ulong n;
    bool e;
    if (!r.loadLen(n, e) || e)
        return false;
    if (n == 0)
        return true;
    repArrayHeader(sink, cast(size_t)(2 + n));
    repBulk(sink, verb);
    repBulk(sink, key);
    foreach (_; 0 .. n)
    {
        const(char)[] s;
        if (!r.loadString(s))
            return false;
        repBulk(sink, s);
    }
    return true;
}

// HASH / HASH_2 -> HSET, then one HPEXPIREAT per TTL'd field (HASH_2 only).
private bool decodeHash(ref RdbReader r, ubyte type, scope const(char)[] key,
    ref ByteBuffer sink) @nogc nothrow
{
    ulong n;
    bool e;
    if (!r.loadLen(n, e) || e)
        return false;
    if (n == 0)
        return true;
    Vector!(const(char)[]) ttlFields; // TTL'd fields, stashed for HPEXPIREAT
    Vector!long ttlVals;
    repArrayHeader(sink, cast(size_t)(2 + n * 2));
    repBulk(sink, "HSET");
    repBulk(sink, key);
    foreach (_; 0 .. n)
    {
        const(char)[] f, v;
        if (!r.loadString(f) || !r.loadString(v))
            return false;
        repBulk(sink, f);
        repBulk(sink, v);
        if (type == RDB_TYPE_HASH_2)
        {
            long t;
            if (!r.loadMillis(t))
                return false;
            if (t != 0)
            {
                ttlFields.put(f);
                ttlVals.put(t);
            }
        }
    }
    foreach (j; 0 .. ttlFields.length)
    {
        repArrayHeader(sink, 6);
        repBulk(sink, "HPEXPIREAT");
        repBulk(sink, key);
        char[24] tb = void;
        repBulk(sink, fmtLong(ttlVals[j], tb));
        repBulk(sink, "FIELDS");
        repBulk(sink, "1");
        repBulk(sink, ttlFields[j]);
    }
    return true;
}

// ===========================================================================
// Phase 2: compact-encoding decoders (import of real Valkey/Redis dumps).
// Small collections come as a listpack (types 16/17/20), an intset (11), or a
// quicklist of listpacks (18). We parse the packed blob into elements and emit
// the same RPUSH/SADD/HSET/ZADD commands the plain decoders do.
// ===========================================================================

// --- listpack: <total u32 LE><numele u16 LE><entries...><0xFF> -----------
// Forward cursor. `next` decodes one entry, advancing past its backlen; an int
// entry is formatted into the caller's `scratch` (so the caller can hold two
// live elements at once, needed to swap zset member/score).

private size_t lpBacklenSize(size_t l) @nogc nothrow pure
{
    if (l < 128)
        return 1;
    if (l < 16_384)
        return 2;
    if (l < 2_097_152)
        return 3;
    if (l < 268_435_456)
        return 4;
    return 5;
}

private struct LpCursor
{
    const(ubyte)[] lp;
    size_t pos = 6; // skip the 6-byte header

    bool atEnd() const @nogc nothrow
    {
        return pos >= lp.length || lp[pos] == 0xFF;
    }

    // Decode the entry at `pos` into `elem` (a blob slice for strings, or `scratch`
    // for ints); advance past entry+backlen. Returns false on truncation.
    bool next(ref char[24] scratch, out const(char)[] elem) @nogc nothrow @trusted
    {
        if (pos >= lp.length)
            return false;
        immutable b = lp[pos];
        size_t entryLen; // encoding + data, excluding backlen
        if ((b & 0x80) == 0) // 7-bit uint
        {
            elem = fmtLong(b & 0x7F, scratch);
            entryLen = 1;
        }
        else if ((b & 0xC0) == 0x80) // 6-bit string
        {
            immutable slen = b & 0x3F;
            if (pos + 1 + slen > lp.length)
                return false;
            elem = cast(const(char)[]) lp[pos + 1 .. pos + 1 + slen];
            entryLen = 1 + slen;
        }
        else if ((b & 0xE0) == 0xC0) // 13-bit int
        {
            if (pos + 2 > lp.length)
                return false;
            int v = ((b & 0x1F) << 8) | lp[pos + 1];
            if (v >= (1 << 12))
                v -= (1 << 13);
            elem = fmtLong(v, scratch);
            entryLen = 2;
        }
        else if ((b & 0xF0) == 0xE0) // 12-bit string
        {
            if (pos + 2 > lp.length)
                return false;
            immutable slen = ((b & 0x0F) << 8) | lp[pos + 1];
            if (pos + 2 + slen > lp.length)
                return false;
            elem = cast(const(char)[]) lp[pos + 2 .. pos + 2 + slen];
            entryLen = 2 + slen;
        }
        else if (b == 0xF1) // 16-bit int
        {
            if (pos + 3 > lp.length)
                return false;
            elem = fmtLong(cast(short)(lp[pos + 1] | (lp[pos + 2] << 8)), scratch);
            entryLen = 3;
        }
        else if (b == 0xF2) // 24-bit int
        {
            if (pos + 4 > lp.length)
                return false;
            int v = lp[pos + 1] | (lp[pos + 2] << 8) | (lp[pos + 3] << 16);
            if (v >= (1 << 23))
                v -= (1 << 24);
            elem = fmtLong(v, scratch);
            entryLen = 4;
        }
        else if (b == 0xF3) // 32-bit int
        {
            if (pos + 5 > lp.length)
                return false;
            int v = lp[pos + 1] | (lp[pos + 2] << 8) | (lp[pos + 3] << 16) | (lp[pos + 4] << 24);
            elem = fmtLong(v, scratch);
            entryLen = 5;
        }
        else if (b == 0xF4) // 64-bit int
        {
            if (pos + 9 > lp.length)
                return false;
            long v = 0;
            foreach (i; 0 .. 8)
                v |= (cast(long) lp[pos + 1 + i]) << (i * 8);
            elem = fmtLong(v, scratch);
            entryLen = 9;
        }
        else if (b == 0xF0) // 32-bit string
        {
            if (pos + 5 > lp.length)
                return false;
            immutable slen = lp[pos + 1] | (lp[pos + 2] << 8) | (lp[pos + 3] << 16) | (
                cast(size_t) lp[pos + 4] << 24);
            if (pos + 5 + slen > lp.length)
                return false;
            elem = cast(const(char)[]) lp[pos + 5 .. pos + 5 + slen];
            entryLen = 5 + slen;
        }
        else
            return false;
        pos += entryLen + lpBacklenSize(entryLen);
        return true;
    }
}

// HASH_LISTPACK (16) -> HSET (in-order field,value). SET_LISTPACK (20) -> SADD.
private bool decodeListpackFlat(scope const(ubyte)[] lp, scope const(char)[] key,
    scope const(char)[] verb, ref ByteBuffer sink) @nogc nothrow
{
    if (lp.length < 7)
        return false;
    // count elements by walking (num-ele header can be 0xFFFF = unknown)
    LpCursor c = LpCursor(lp);
    size_t n = 0;
    char[24] sc = void;
    const(char)[] e;
    while (!c.atEnd)
    {
        if (!c.next(sc, e))
            return false;
        n++;
    }
    if (n == 0)
        return true;
    repArrayHeader(sink, 2 + n);
    repBulk(sink, verb);
    repBulk(sink, key);
    c = LpCursor(lp);
    while (!c.atEnd)
    {
        if (!c.next(sc, e))
            return false;
        repBulk(sink, e);
    }
    return true;
}

// ZSET_LISTPACK (17): pairs (member, score) -> ZADD key score member ... (swap).
private bool decodeListpackZset(scope const(ubyte)[] lp, scope const(char)[] key,
    ref ByteBuffer sink) @nogc nothrow
{
    if (lp.length < 7)
        return false;
    LpCursor cnt = LpCursor(lp);
    size_t n = 0;
    char[24] s0 = void;
    const(char)[] tmp;
    while (!cnt.atEnd)
    {
        if (!cnt.next(s0, tmp))
            return false;
        n++;
    }
    if (n == 0)
        return true;
    repArrayHeader(sink, 2 + n); // n = 2*members
    repBulk(sink, "ZADD");
    repBulk(sink, key);
    LpCursor c = LpCursor(lp);
    char[24] mbuf = void, sbuf = void;
    while (!c.atEnd)
    {
        const(char)[] member, score;
        if (!c.next(mbuf, member) || c.atEnd || !c.next(sbuf, score))
            return false;
        repBulk(sink, score); // score first
        repBulk(sink, member);
    }
    return true;
}

// One stream listpack: master entry (field template) + entries -> XADD commands.
// Layout is Valkey's t_stream.c wire format: [count, deleted, num-master-fields,
// field..., 0], then (count+deleted) entries [flags, ms-diff, seq-diff,
// (numfields, field...)?, value..., lp-count]. Field/value may be int-encoded, so
// each is emitted right after it is read (before the next read reuses scratch).
private bool decodeStreamListpack(scope const(ubyte)[] lp, scope const(char)[] key,
    ulong mMs, ulong mSeq, ref Ghosts ghosts, ref ByteBuffer sink) @nogc nothrow
{
    import dreads.commands : parseLong;
    import core.stdc.stdio : snprintf;

    LpCursor c = LpCursor(lp);
    char[24] scr = void;
    const(char)[] e;
    long v;
    if (!c.next(scr, e)) return false;
    parseLong(e, v);
    immutable count = v;
    if (!c.next(scr, e)) return false;
    parseLong(e, v);
    immutable deleted = v;
    if (!c.next(scr, e)) return false;
    parseLong(e, v);
    immutable nmf = v;
    Vector!(const(char)[]) mfields; // slices into `lp` (stable)
    foreach (_; 0 .. nmf)
    {
        if (!c.next(scr, e)) return false;
        mfields.put(e);
    }
    if (!c.next(scr, e)) return false; // master zero terminator
    foreach (_; 0 .. count + deleted)
    {
        if (!c.next(scr, e)) return false;
        parseLong(e, v);
        immutable flags = v;
        if (!c.next(scr, e)) return false;
        parseLong(e, v);
        immutable msd = v;
        if (!c.next(scr, e)) return false;
        parseLong(e, v);
        immutable seqd = v;
        immutable samefields = (flags & 2) != 0;
        immutable delEntry = (flags & 1) != 0;
        long nf = nmf;
        if (!samefields)
        {
            if (!c.next(scr, e)) return false;
            parseLong(e, v);
            nf = v;
        }
        if (!delEntry)
        {
            ghosts.before(sink, key, StreamID(mMs + cast(ulong) msd, mSeq + cast(ulong) seqd));
            repArrayHeader(sink, cast(uint)(3 + nf * 2));
            repBulk(sink, "XADD");
            repBulk(sink, key);
            char[48] ib = void;
            immutable il = snprintf(ib.ptr, ib.length, "%llu-%llu",
                mMs + cast(ulong) msd, mSeq + cast(ulong) seqd);
            repBulk(sink, ib[0 .. il]);
        }
        foreach (fi; 0 .. nf)
        {
            if (samefields)
            {
                if (!delEntry)
                    repBulk(sink, mfields[cast(size_t) fi]);
            }
            else
            {
                if (!c.next(scr, e)) return false;
                if (!delEntry)
                    repBulk(sink, e); // field name (emit before value read)
            }
            if (!c.next(scr, e)) return false;
            if (!delEntry)
                repBulk(sink, e); // value
        }
        if (!c.next(scr, e)) return false; // lp-count (skip)
    }
    return true;
}

// STREAM_LISTPACKS_3 (21) -> XADD... + XGROUP CREATE/CREATECONSUMER + XCLAIM... + XSETID.
private bool decodeStream(ref RdbReader r, scope const(char)[] key, ubyte type,
    ref ByteBuffer sink) @nogc nothrow
{
    immutable v1 = type == RDB_TYPE_STREAM_LISTPACKS, redis8 = type == RDB_TYPE_STREAM_REDIS_8;
    immutable v3 = redis8 || type == RDB_TYPE_STREAM_LISTPACKS_3;
    static bool u64(ref RdbReader r, out ulong v) @nogc nothrow
    {
        foreach (i; 0 .. 8)
        {
            ubyte b;
            if (!r.u8(b))
                return false;
            v |= cast(ulong) b << (8 * i);
        }
        return v <= long.max || v == ulong.max;
    }

    static bool rawId(ref RdbReader r, out StreamID id) @nogc nothrow
    {
        ubyte b;
        foreach (i; 0 .. 16)
        {
            if (!r.u8(b))
                return false;
            if (i < 8)
                id.ms = id.ms << 8 | b;
            else
                id.seq = id.seq << 8 | b;
        }
        return true;
    }

    static struct Pending
    {
        StreamID id;
        ulong time, count;
    }

    bool enc;
    ulong numLp;
    if (!r.loadLen(numLp, enc)) return false;
    Vector!StreamID lpId;
    Vector!(const(char)[]) lp; // (the entries go out after the pending ones are known)
    foreach (_; 0 .. numLp)
    {
        const(char)[] rawkey, rawlp;
        if (!r.loadString(rawkey) || rawkey.length != 16 || !r.loadString(rawlp))
            return false;
        StreamID m;
        foreach (i; 0 .. 8)
            m.ms = (m.ms << 8) | cast(ubyte) rawkey[i];
        foreach (i; 0 .. 8)
            m.seq = (m.seq << 8) | cast(ubyte) rawkey[8 + i];
        lpId.put(m);
        lp.put(rawlp);
    }
    ulong length, added;
    StreamID last, first, maxDel;
    if (!r.loadLen(length, enc) || !r.loadLen(last.ms, enc) || !r.loadLen(last.seq, enc)
        || !v1 && (!r.loadLen(first.ms, enc) || !r.loadLen(first.seq, enc)
        || !r.loadLen(maxDel.ms, enc) || !r.loadLen(maxDel.seq, enc) || !r.loadLen(added, enc)))
        return false;
    if (v1) // (before Redis 7 nobody counted: what is there is all there was)
        added = length;
    Vector!(const(char)[]) gnames; // of v1, whose groups are to be counted
    Vector!StreamID gat;
    ulong ng;
    if (!r.loadLen(ng, enc)) return false;
    ByteBuffer groups; // their commands, which go after the entries
    Ghosts ghosts;
    foreach (gi; 0 .. ng)
    {
        const(char)[] gname;
        if (!r.loadString(gname)) return false;
        StreamID at;
        ulong eread, pelN, consN;
        if (!r.loadLen(at.ms, enc) || !r.loadLen(at.seq, enc) || !v1 && !r.loadLen(eread, enc)
                || !r.loadLen(pelN, enc))
            return false;
        if (v1)
        {
            eread = ulong.max;
            gnames.put(gname);
            gat.put(at);
        }
        repGroupCreate(groups, key, gname, at, cast(long) eread, numLp == 0 && gi == 0);
        Vector!Pending pel; // in order of id
        foreach (_2; 0 .. pelN) // id(16) + delivery-time(8) + count(varint)
        {
            Pending p;
            if (!rawId(r, p.id) || !u64(r, p.time)) return false;
            if (!r.loadLen(p.count, enc) || p.time > long.max || p.count > long.max
                    || pel.length && p.id <= pel[pel.length - 1].id)
                return false;
            pel.put(p);
            ghosts.pending.put(p.id);
        }
        size_t placeOf(StreamID id) @nogc nothrow // pel.length: it is not there
        {
            size_t lo = 0, hi = pel.length;
            while (lo < hi)
            {
                immutable mid = lo + (hi - lo) / 2;
                if (pel[mid].id < id)
                    lo = mid + 1;
                else
                    hi = mid;
            }
            return lo < pel.length && pel[lo].id == id ? lo : pel.length;
        }

        if (!r.loadLen(consN, enc)) return false;
        foreach (_2; 0 .. consN) // consumer: name + seen(8) + active(8) + pel ids(16 each)
        {
            const(char)[] cname;
            ulong left, seen, active;
            if (!r.loadString(cname) || !u64(r, seen) || v3 && !u64(r, active)
                    || !r.loadLen(left, enc))
                return false;
            if (!v3)
                active = seen;
            StreamID[128] run = void; // of the same time and count
            size_t n = 0;
            Pending of;
            void flush() @nogc nothrow
            {
                if (n == 0)
                    return;
                repClaim(groups, key, gname, cname, n);
                foreach (id; run[0 .. n])
                    repStreamId(groups, id);
                repClaimEnd(groups, of.time, of.count);
                n = 0;
            }

            for (; left > 0; left--)
            {
                StreamID id;
                if (!rawId(r, id)) return false;
                immutable lo = placeOf(id);
                if (lo == pel.length)
                    return false;
                if (n == run.length || n && (pel[lo].time != of.time || pel[lo].count != of.count))
                    flush();
                of = pel[lo];
                run[n++] = id;
            }
            flush();
            repGroupConsumer(groups, key, gname, cname, seen && seen <= long.max ? seen : 1,
                    active <= long.max ? active : 0);
        }
        ulong back; // those that are nobody's, in their line
        if (redis8 && (!r.loadLen(back, enc) || back > pel.length)) return false;
        for (; back > 0; back--)
        {
            StreamID id;
            if (!rawId(r, id)) return false;
            immutable place = placeOf(id);
            if (place == pel.length)
                return false;
            repNack(groups, key, gname, 1);
            repStreamId(groups, id);
            repNackEnd(groups, pel[place].count);
        }
    }
    ByteBuffer remembered; // the commands of what XADD IDMP remembers
    if (redis8)
    {
        ulong seconds, most, producers, had, dups;
        if (!r.loadLen(seconds, enc) || !r.loadLen(most, enc) || !r.loadLen(producers, enc) || seconds < 1
                || seconds > MAX_SECONDS || most < 1 || most > MAX_IDS)
            return false;
        ByteBuffer triples, who; // (a small string lives only until the next is read)
        size_t n;
        void flush(ulong added, ulong duplicates) @nogc nothrow
        {
            repIdmp(remembered, key, seconds, most, added, duplicates, n);
            remembered.append(triples.data);
            triples.clear();
            n = 0;
        }

        foreach (_; 0 .. producers)
        {
            const(char)[] s;
            ulong names;
            if (!r.loadString(s) || s.length == 0)
                return false;
            who.clear();
            who.append(s);
            if (!r.loadLen(names, enc))
                return false;
            foreach (_2; 0 .. names)
            {
                StreamID id;
                if (!r.loadString(s) || s.length == 0 || !r.loadLen(id.ms, enc) || !r.loadLen(id.seq, enc))
                    return false;
                repBulk(triples, cast(const(char)[]) who.data);
                repBulk(triples, s);
                repStreamId(triples, id);
                if (++n == 128)
                    flush(0, 0);
            }
        }
        if (!r.loadLen(had, enc) || !r.loadLen(dups, enc) || had > long.max || dups > long.max)
            return false;
        if (n || had || dups || seconds != DEFAULT || most != DEFAULT || remembered.length)
            flush(had, dups);
    }
    ghosts.sort();
    foreach (i; 0 .. lp.length)
        if (!decodeStreamListpack(cast(const(ubyte)[]) lp[i], key, lpId[i].ms, lpId[i].seq, ghosts, sink))
            return false;
    cast(void) ghosts.rest(sink, key);
    sink.append(groups.data);
    foreach (i; 0 .. gnames.length)
    {
        // read up to the first one there, or to the last: the others are not known
        immutable at = gat[i];
        immutable long read = at == last ? length : at < ghosts.firstEntry ? 0 : at == ghosts.firstEntry ? 1 : -1;
        if (read < 0 || length == 0)
            continue;
        char[24] nb = void;
        repArrayHeader(sink, 7);
        repBulk(sink, "XGROUP");
        repBulk(sink, "SETID");
        repBulk(sink, key);
        repBulk(sink, gnames[i]);
        repStreamId(sink, at);
        repBulk(sink, "ENTRIESREAD");
        repBulk(sink, fmtLong(read, nb));
    }
    ghosts.remove(sink, key);
    repStreamEnd(sink, key, numLp == 0 && ng == 0, last, added, maxDel);
    sink.append(remembered.data);
    return true;
}

// SET_INTSET (11): <enc u32 LE><len u32 LE><len ints, `enc` bytes each, LE>.
private bool decodeIntset(scope const(ubyte)[] blob, scope const(char)[] key,
    ref ByteBuffer sink) @nogc nothrow
{
    if (blob.length < 8)
        return false;
    immutable enc = blob[0] | (blob[1] << 8) | (blob[2] << 16) | (cast(size_t) blob[3] << 24);
    immutable len = blob[4] | (blob[5] << 8) | (blob[6] << 16) | (cast(size_t) blob[7] << 24);
    if (enc != 2 && enc != 4 && enc != 8)
        return false;
    if (8 + len * enc > blob.length)
        return false;
    if (len == 0)
        return true;
    repArrayHeader(sink, 2 + len);
    repBulk(sink, "SADD");
    repBulk(sink, key);
    size_t p = 8;
    char[24] sc = void;
    foreach (_; 0 .. len)
    {
        long v = 0;
        foreach (i; 0 .. enc)
            v |= (cast(long) blob[p + i]) << (i * 8);
        if (enc == 2)
            v = cast(short) v;
        else if (enc == 4)
            v = cast(int) v;
        repBulk(sink, fmtLong(v, sc));
        p += enc;
    }
    return true;
}

// LIST_QUICKLIST_2 (18): <numNodes> then per node <container><node-string>.
// container 1 = PLAIN (the string is one element), 2 = PACKED (a listpack).
private bool decodeQuicklist2(ref RdbReader r, scope const(char)[] key, ref ByteBuffer sink) @nogc nothrow
{
    // Two passes over the reader (save/restore pos): pass 1 counts all elements
    // across the nodes for the RPUSH header, pass 2 streams them (repBulk copies,
    // so a reused int scratch is safe — no element buffering needed).
    immutable start = r.pos;
    size_t total;
    if (!qlWalk(r, sink, false, total))
        return false;
    if (total == 0)
        return true;
    r.pos = start;
    repArrayHeader(sink, 2 + total);
    repBulk(sink, "RPUSH");
    repBulk(sink, key);
    size_t ignore;
    return qlWalk(r, sink, true, ignore);
}

// Walk a quicklist2 body: count elements (emit=false) or repBulk each (emit=true).
private bool qlWalk(ref RdbReader r, ref ByteBuffer sink, bool emit, out size_t total) @nogc nothrow
{
    ulong nodes;
    bool e;
    if (!r.loadLen(nodes, e) || e)
        return false;
    foreach (_; 0 .. nodes)
    {
        ulong container;
        bool ce;
        if (!r.loadLen(container, ce) || ce)
            return false;
        const(char)[] node;
        if (!r.loadString(node))
            return false;
        if (container == 1) // PLAIN: the node is one element
        {
            if (emit)
                repBulk(sink, node);
            total++;
        }
        else if (container == 2) // PACKED: a listpack
        {
            LpCursor c = LpCursor(cast(const(ubyte)[]) node);
            char[24] sc = void;
            const(char)[] el;
            while (!c.atEnd)
            {
                if (!c.next(sc, el))
                    return false;
                if (emit)
                    repBulk(sink, el);
                total++;
            }
        }
        else
            return false;
    }
    return true;
}

// ZSET_2 (member, binary-double) -> ZADD key score member ... (score first).
private bool decodeZsetBinary(ref RdbReader r, scope const(char)[] key, ref ByteBuffer sink) @nogc nothrow
{
    ulong n;
    bool e;
    if (!r.loadLen(n, e) || e)
        return false;
    if (n == 0)
        return true;
    repArrayHeader(sink, cast(size_t)(2 + n * 2));
    repBulk(sink, "ZADD");
    repBulk(sink, key);
    foreach (_; 0 .. n)
    {
        const(char)[] m;
        double sc;
        if (!r.loadString(m) || !r.loadBinaryDouble(sc))
            return false;
        char[40] fb = void;
        repBulk(sink, fmtDouble(fb, sc));
        repBulk(sink, m);
    }
    return true;
}

@nogc nothrow unittest // CRC64 matches the canonical Redis/Valkey check vector
{
    assert(crc64(0, cast(const(ubyte)[]) "123456789") == 0xe9c6d914c4b8d9caUL);
    assert(crc64(0, cast(const(ubyte)[]) "") == 0);
    {
        ubyte[100] b;
        foreach (i, ref x; b)
            x = cast(ubyte)(i * 37 + 11);
        foreach (n; 0 .. b.length + 1) // the same in one go as byte by byte
        {
            ulong c;
            foreach (i; 0 .. n)
                c = crc64(c, b[i .. i + 1]);
            assert(crc64(0, b[0 .. n]) == c);
        }
    }
}

@system unittest // length varint + string + double round-trip through the primitives
{
    ByteBuffer o;
    auto w = RdbWriter(&o);
    w.saveLen(5);
    w.saveLen(300); // 14-bit
    w.saveLen(100_000); // 32-bit
    w.saveRawString("hello");
    w.saveBinaryDouble(3.5);
    w.saveMillis(1_000_100_000);

    auto r = RdbReader(cast(const(ubyte)[]) o.data, 0);
    ulong len;
    bool enc;
    assert(r.loadLen(len, enc) && len == 5 && !enc);
    assert(r.loadLen(len, enc) && len == 300);
    assert(r.loadLen(len, enc) && len == 100_000);
    const(char)[] s;
    assert(r.loadString(s) && s == "hello");
    double d;
    assert(r.loadBinaryDouble(d) && d == 3.5);
    long t;
    assert(r.loadMillis(t) && t == 1_000_100_000);
}

version (unittest) private string respArr(string[] args...)
{
    import std.conv : to;

    string r = "*" ~ args.length.to!string ~ "\r\n";
    foreach (a; args)
        r ~= "$" ~ a.length.to!string ~ "\r\n" ~ a ~ "\r\n";
    return r;
}

@system unittest // command <-> RDB round-trip per type (pure codec, no RObj)
{
    static string roundtrip(string cmds, string key)
    {
        Arena arena;
        ByteBuffer rdb;
        assert(commandsToRdb(cast(const(ubyte)[]) cmds, arena, rdb), "encode failed");
        appendFooter(rdb);
        const(ubyte)[] body_;
        assert(verifyFooter(cast(const(ubyte)[]) rdb.data, body_), "footer failed");
        ByteBuffer back;
        assert(rdbToCommands(key, body_, back), "decode failed");
        return (cast(string) back.data).idup;
    }

    assert(roundtrip(respArr("SET", "k", "hello"), "k") == respArr("SET", "k", "hello"));
    assert(roundtrip(respArr("RPUSH", "k", "a", "b", "c"), "k") == respArr("RPUSH", "k", "a", "b", "c"));
    assert(roundtrip(respArr("SADD", "k", "x", "y"), "k") == respArr("SADD", "k", "x", "y"));
    assert(roundtrip(respArr("HSET", "k", "f1", "v1", "f2", "v2"), "k")
            == respArr("HSET", "k", "f1", "v1", "f2", "v2"));
    assert(roundtrip(respArr("ZADD", "k", "1.5", "m1", "2.5", "m2"), "k")
            == respArr("ZADD", "k", "1.5", "m1", "2.5", "m2"));

    // hash with a field TTL: HSET then HPEXPIREAT survives the round-trip (HASH_2)
    auto hcmds = respArr("HSET", "k", "f1", "v1", "f2", "v2")
        ~ respArr("HPEXPIREAT", "k", "5000", "FIELDS", "1", "f1");
    assert(roundtrip(hcmds, "k") == hcmds);
}

@system unittest // a corrupted CRC is rejected
{
    Arena arena;
    ByteBuffer rdb;
    assert(commandsToRdb(cast(const(ubyte)[]) respArr("SET", "k", "v"), arena, rdb));
    appendFooter(rdb);
    auto bytes = (cast(ubyte[]) rdb.data).dup;
    bytes[$ - 1] ^= 0xFF; // flip a CRC byte
    const(ubyte)[] body_;
    assert(!verifyFooter(bytes, body_));
}
