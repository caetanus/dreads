module dreads.ftindex;

// Redis Query Engine (FT.*) — F0, the foundation: the index registry, HASH
// documents, TAG and NUMERIC fields, FT.CREATE / FT.DROPINDEX / FT._LIST /
// FT.INFO / FT.SEARCH (query dialects 1-4 for the TAG/NUMERIC subset).
// F1: VECTOR fields (FLAT / HNSW over vectorset.d's graph, every TYPE, L2 / IP /
// COSINE), KNN and VECTOR_RANGE queries, hybrid pre-filters, yielded distances.
// F2: TEXT fields — an inverted index per shard (TextIx), the query grammar of
// both dialects for text (dialect 1 as a shift-reduce parser with redis:8's
// precedences), stem expansion (fttext.d), phrases / slop / patterns / fuzzy,
// the scorers (BM25STD exact to the last bit), FT.EXPLAIN; a scattered text
// query runs in two phases (global statistics first: ftStats / ftMergeStats).
//
// Clean-room (FT-PLAN.md): semantics from the public redis.io docs; reply
// shapes, option grammar and error texts pinned by comparing against a stock
// redis:8 ON THE WIRE (black box). No RediSearch source was read.
//
// Model. An index is per SHARD: every shard keeps the full DEFINITION (the
// FT.CREATE / FT.DROPINDEX broadcast reaches every shard) and indexes only the
// keys IT owns, exactly like a cluster node. A query runs on every shard
// (scatter) and the router merges the partial answers (gather) — see
// ftSearch's `partial` mode and ftMergeSearch.
//
// Maintenance is extend-only: notify.d queues the key of every keyspace event
// of db 0 (gated: a process without any index pays nothing — the gate is the
// one word the notification points already test, forced inline), and after
// the command flushPendingNotify hands the keys to ftMarkDirty and reindexes
// them (ftFlush).
// A dirty key is simply RE-READ: indexed again if it still matches, dropped if
// not — event-agnostic, so HSET/HDEL/DEL/EXPIRE/expired/RENAME/MOVE/RESTORE all
// work the same way. Index content is DERIVED state: the AOF carries the
// FT.CREATE (re-emitted verbatim by the rewrite) and the documents; after a
// load every index is rebuilt by a scan (ftAfterLoad).
//
// Redis Search indexes database 0 only; so does this.

/// The most that LIMIT can ask for, as offset or as count.
public enum LIMIT_MOST = 1_000_000;

import core.stdc.stdlib : malloc, calloc, realloc, free;
import core.stdc.string : memcpy, memmove, memcmp, memset;
import emplace.hashmap : HashMap;
import dreads.commands : appendSanitized;
import dreads.mem : copyTo, written, Arena, ByteBuffer;
import dreads.obj : Keyspace, ObjType, RObj;
import dreads.resp;
import dreads.commands : eqICKeyword, parseDouble, parseLong;
import dreads.vectorset : VectorSet, VQuant, VQuery, VMetric, Cand, fromHalf;
import dreads.ftjson : JFV;
import dreads.fthl : HlTerms;
import dreads.ftstem : Lang;

// ------------------------------------------------------------------ basics

/// Minimal malloc'd growable array of POD (index internals: no GC, no
/// allocator indirection, explicit free).
struct MVec(T)
{
    T* p;
    size_t n, cap;

    void reserve(size_t need) @nogc nothrow @trusted
    {
        if (need <= cap)
            return;
        // doubling while small, then x1.5: postings are the bulk of an index
        // and doubling leaves ~40% of their capacity unused on average
        size_t nc = cap ? (cap < 64 ? cap * 2 : cap + cap / 2) : 8;
        while (nc < need)
            nc += nc / 2;
        auto np = cast(T*) realloc(p, nc * T.sizeof);
        assert(np !is null, "out of memory");
        p = np;
        cap = nc;
    }

    void put(T x) @nogc nothrow @trusted
    {
        reserve(n + 1);
        p[n++] = x;
    }

    static if (is(T == ubyte))
    void append(scope const(T)[] xs) @nogc nothrow @trusted
    {
        reserve(n + xs.length);
        p[n .. n + xs.length] = xs[];
        n += xs.length;
    }

    void insertAt(size_t i, T x) @nogc nothrow @trusted
    {
        reserve(n + 1);
        if (i < n)
            memmove(p + i + 1, p + i, (n - i) * T.sizeof);
        p[i] = x;
        n++;
    }

    void removeAt(size_t i) @nogc nothrow @trusted
    {
        if (i + 1 < n)
            memmove(p + i, p + i + 1, (n - i - 1) * T.sizeof);
        n--;
    }

    inout(T)[] opSlice() inout @nogc nothrow @trusted
    {
        return p is null ? null : p[0 .. n];
    }

    ref inout(T) opIndex(size_t i) inout @nogc nothrow @trusted
    {
        return p[i];
    }

    @property size_t length() const @nogc nothrow
    {
        return n;
    }

    void free() @nogc nothrow @trusted
    {
        if (p !is null)
            .free(p);
        p = null;
        n = cap = 0;
    }
}

/// key -> document id, with the key bytes held once (in `keyOf`): a slot is
/// `(tag << 32) | (id + 1)`, the tag being the key's 32-bit hash, which also
/// places the slot (linear probing), so growing never re-reads a key. A probe
/// compares the stored key only on a tag match. 8 bytes a slot, against 48 for
/// a string-keyed map holding a second copy of every key.
enum uint NOID = uint.max;

struct KeyIdx
{
    private ulong* s;
    private size_t cap, used, fill; // fill = live + removed
    private enum ulong TOMB = ulong.max;

    private static uint tagOf(scope const(char)[] k) @nogc nothrow @trusted
    {
        ulong h = 0x9E3779B97F4A7C15UL ^ k.length;
        size_t i = 0;
        for (; i + 8 <= k.length; i += 8)
        {
            ulong w = void;
            memcpy(&w, k.ptr + i, 8);
            h = (h ^ w) * 0xBF58476D1CE4E5B9UL;
            h ^= h >> 31;
        }
        ulong w = 0;
        memcpy(&w, k.ptr + i, k.length - i);
        h = (h ^ w) * 0x94D049BB133111EBUL;
        h ^= h >> 29;
        h *= 0xBF58476D1CE4E5B9UL;
        return cast(uint)(h ^ (h >> 32));
    }

    // the slot holding `key`, or the first free one on its path (null: none)
    private ulong* probe(scope const(char)[] key, const(const(char)[])* keys, uint tag, out bool hit) @nogc nothrow @trusted
    {
        hit = false;
        if (cap == 0)
            return null;
        immutable size_t m = cap - 1;
        ulong* free_ = null;
        for (size_t i = tag & m;; i = (i + 1) & m)
        {
            immutable v = s[i];
            if (v == 0)
                return free_ !is null ? free_ : &s[i];
            if (v == TOMB)
            {
                if (free_ is null)
                    free_ = &s[i];
                continue;
            }
            if (cast(uint)(v >> 32) == tag)
            {
                auto k = keys[cast(uint) v - 1];
                if (k.length == key.length && memcmp(k.ptr, key.ptr, key.length) == 0)
                {
                    hit = true;
                    return &s[i];
                }
            }
        }
    }

    uint find(scope const(char)[] key, const(const(char)[])* keys) @nogc nothrow @trusted
    {
        bool hit;
        auto p = probe(key, keys, tagOf(key), hit);
        return hit ? cast(uint) *p - 1 : NOID;
    }

    /// Remove `key`, returning its id (NOID: absent).
    uint take(scope const(char)[] key, const(const(char)[])* keys) @nogc nothrow @trusted
    {
        bool hit;
        auto p = probe(key, keys, tagOf(key), hit);
        if (!hit)
            return NOID;
        immutable id = cast(uint) *p - 1;
        *p = TOMB;
        used--;
        return id;
    }

    /// Map `key` (already stored at `keys[id]`) to `id`.
    void set(scope const(char)[] key, uint id, const(const(char)[])* keys) @nogc nothrow @trusted
    {
        assert(id < uint.max - 1);
        if ((fill + 1) * 4 > cap * 3)
            rehash(used * 2 + 2 > cap ? (cap ? cap * 2 : 16) : cap);
        immutable tag = tagOf(key);
        bool hit;
        auto p = probe(key, keys, tag, hit);
        if (!hit)
        {
            if (*p == 0)
                fill++;
            used++;
        }
        *p = (cast(ulong) tag << 32) | (id + 1);
    }

    private void rehash(size_t nc) @nogc nothrow @trusted
    {
        auto ns = cast(ulong*) calloc(nc, ulong.sizeof);
        assert(ns !is null, "out of memory");
        immutable size_t m = nc - 1;
        foreach (i; 0 .. cap)
        {
            immutable v = s[i];
            if (v == 0 || v == TOMB)
                continue;
            size_t j = cast(uint)(v >> 32) & m;
            while (ns[j] != 0)
                j = (j + 1) & m;
            ns[j] = v;
        }
        .free(s);
        s = ns;
        cap = nc;
        fill = used;
    }

    void free() @nogc nothrow @trusted
    {
        .free(s);
        s = null;
        cap = used = fill = 0;
    }
}

unittest
{
    import core.stdc.stdio : snprintf;

    // keys live in a side table, as keyOf: the map holds only ids
    enum N = 5000;
    auto keys = cast(const(char)[]*) calloc(N + 1, (const(char)[]).sizeof);
    scope (exit)
    {
        foreach (i; 0 .. N + 1)
            if (keys[i].length)
                free(cast(void*) keys[i].ptr);
        free(keys);
    }
    KeyIdx m;
    scope (exit)
        m.free();
    assert(m.find("x", keys) == NOID);
    foreach (uint i; 0 .. N)
    {
        char[32] b = void;
        immutable n = snprintf(b.ptr, b.length, "doc:%u", i);
        keys[i] = sdup(b[0 .. n]);
        m.set(keys[i], i, keys);
    }
    foreach (uint i; 0 .. N)
        assert(m.find(keys[i], keys) == i);
    assert(m.find("doc:", keys) == NOID && m.find("doc:50000", keys) == NOID);
    // remove the even ids, then re-add them under fresh ids (tombstones reused)
    foreach (uint i; 0 .. N)
        if (i % 2 == 0)
            assert(m.take(keys[i], keys) == i);
    foreach (uint i; 0 .. N)
        assert(m.find(keys[i], keys) == (i % 2 ? i : NOID));
    assert(m.take(keys[0], keys) == NOID);
    foreach (round; 0 .. 20) // churn: tombstones must not exhaust the table
        foreach (uint i; 0 .. N)
            if (i % 2 == 0)
            {
                m.set(keys[i], i, keys);
                assert(m.take(keys[i], keys) == i);
            }
    // overwrite maps the same key to a new id, without a second entry
    keys[N] = sdup("doc:1");
    m.set(keys[N], N, keys);
    assert(m.find("doc:1", keys) == N);
    assert(m.take("doc:1", keys) == N && m.find("doc:1", keys) == NOID);
    // the empty key is a key
    sfree(keys[0]);
    keys[0] = "";
    m.set("", 0, keys);
    assert(m.find("", keys) == 0);
}

/// A TAG value's posting list: the doc ids carrying it, ascending.
struct Posting
{
    MVec!uint ids;

    void free() @nogc nothrow
    {
        ids.free();
    }
}

private const(char)[] sdup(scope const(char)[] s) @nogc nothrow @trusted
{
    if (s.length == 0)
        return "";
    auto p = cast(char*) malloc(s.length);
    assert(p !is null, "out of memory");
    memcpy(p, s.ptr, s.length);
    return p[0 .. s.length];
}

private void sfree(ref const(char)[] s) @nogc nothrow @trusted
{
    if (s.length)
        free(cast(void*) s.ptr);
    s = null;
}

private bool isWs(char c) @nogc nothrow pure @safe
{
    return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f';
}

private char lowerA(char c) @nogc nothrow pure @safe
{
    return c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c;
}

/// Shortest decimal that round-trips (integers without a fraction).
const(char)[] ftFmtNum(return ref char[48] buf, double d) @nogc nothrow @trusted
{
    import core.stdc.stdio : snprintf;
    import core.stdc.stdlib : strtod;

    if (d != d)
        return "nan";
    if (d == double.infinity)
        return "inf";
    if (d == -double.infinity)
        return "-inf";
    if (d == 0)
        return "0";
    if (d == cast(long) d && d > -1e17 && d < 1e17)
    {
        immutable n = snprintf(buf.ptr, buf.length, "%lld", cast(long) d);
        return buf[0 .. n];
    }
    int n;
    foreach (p; 15 .. 18)
    {
        n = snprintf(buf.ptr, buf.length, "%.*g", p, d);
        if (strtod(buf.ptr, null) == d)
            break;
    }
    return buf[0 .. n];
}

/// A number the way the wire carries this field: RESP3 double, RESP2 bulk.
private void repNum(ref ByteBuffer o, double d) @nogc nothrow
{
    char[48] b = void;
    auto s = ftFmtNum(b, d);
    if (gRespProto >= 3)
    {
        o.appendByte(',');
        o.append(s);
        o.append("\r\n");
    }
    else
        repBulk(o, s);
}

/// The error a Search command answers: `-<CODE> <text>`.
private void ftErr(ref ByteBuffer o, scope const(char)[] code, scope const(char)[] a,
        scope const(char)[] b = null, scope const(char)[] c = null,
        scope const(char)[] d = null, scope const(char)[] e = null) @nogc nothrow
{
    o.appendByte('-');
    o.append(code);
    o.appendByte(' ');
    const(char)[][5] parts = [a, b, c, d, e];
    foreach (part; parts)
        foreach (ch; part)
            o.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
    o.append("\r\n");
}

private void ftArity(ref ByteBuffer o, scope const(char)[] cmd) @nogc nothrow
{
    o.append("-ERR wrong number of arguments for '");
    o.append(cmd);
    o.append("' command\r\n");
}

// ------------------------------------------------------------------ schema

enum FtType : ubyte
{
    text,
    tag,
    numeric,
    geo,
    vector,
    geoshape,
}

enum : uint
{
    FF_SORTABLE = 1,
    FF_UNF = 2,
    FF_NOINDEX = 4,
    FF_CASESENS = 8,
    FF_SUFFIXTRIE = 16,
    FF_INDEXEMPTY = 32,
    FF_INDEXMISSING = 64,
    FF_NOSTEM = 128,
    FF_PHONETIC = 256,
}

enum : uint
{
    IO_NOOFFSETS = 1,
    IO_NOHL = 2,
    IO_NOFIELDS = 4,
    IO_NOFREQS = 8,
    IO_MAXTEXTFIELDS = 16,
    IO_SKIPSCAN = 32,
    IO_TEMPORARY = 64,
    IO_INDEXALL = 128, // (ours find every document the same way: it is only shown)
}

// ------------------------------------------------------------------ vectors (F1)

enum VAlgo : ubyte
{
    flat,
    hnsw,
}

enum VType : ubyte
{
    float32,
    float64,
    float16,
    bfloat16,
    int8,
    uint8,
}

private static immutable string[6] gVTypeName = [
    "FLOAT32", "FLOAT64", "FLOAT16", "BFLOAT16", "INT8", "UINT8"
];
private static immutable ubyte[6] gVTypeSize = [4, 8, 2, 2, 1, 1];

/// A VECTOR field: its definition and this shard's vectors. Storage and the
/// HNSW graph are the vector-set engine's (vectorset.d), with the metric the
/// field asks for: rows hold float32 (FLOAT16 input: half precision, the same
/// values), COSINE rows are normalized. A node's NAME is its doc id (4 bytes);
/// vidOf / docOf map both ways.
struct VecDef
{
    VAlgo algo;
    VType vtype;
    uint dim;
    VMetric metric;
    uint m = 16, efc = 200, efr = 10;
    // SVS-VAMANA (F7): served by the HNSW graph (M = GRAPH_MAX_DEGREE / 2,
    // EF_CONSTRUCTION = CONSTRUCTION_WINDOW_SIZE, EF_RUNTIME = SEARCH_WINDOW_SIZE);
    // FT.INFO echoes the Vamana parameters. Every compression reports
    // GlobalSQ8, as Redis OSS does.
    bool svs;
    uint gmd = 32, cws = 200;
    bool sq8;
    uint train = 10240;
    double eps = 0.01;
    VectorSet vs;
    MVec!uint vidOf; // doc id -> vector id + 1 (0 = the doc has no vector)
    MVec!uint docOf; // vector id -> doc id
    // FLOAT64 / INT8 / UINT8: the input blobs by vector id — their exact
    // distances need the original values (doubles, integers), not the rows
    MVec!ubyte raw;

    bool keepsRaw() const @nogc nothrow pure @safe
    {
        return vtype == VType.float64 || vtype == VType.int8 || vtype == VType.uint8;
    }

    size_t blobLen() const @nogc nothrow pure @safe
    {
        return cast(size_t) dim * gVTypeSize[vtype];
    }

    void reset() @nogc nothrow @trusted
    {
        vs.free();
        vidOf.free();
        docOf.free();
        raw.free();
        vs.initCore(dim, 0, vtype == VType.float16 ? VQuant.f16 : VQuant.f32,
                cast(ushort) m, 0x9E3779B97F4A7C15UL, 0);
        vs.c.metric = metric;
        vs.c.flat = algo == VAlgo.flat;
    }

    /// The vector of a blob of this field's TYPE, as float32 (`outv`: dim).
    void decodeBlob(scope const(char)[] blob, float[] outv) const @nogc nothrow @trusted
    {
        auto b = cast(const(ubyte)*) blob.ptr;
        final switch (vtype)
        {
        case VType.float32:
            memcpy(outv.ptr, b, 4 * cast(size_t) dim);
            break;
        case VType.float64:
            foreach (i; 0 .. dim)
            {
                double d;
                memcpy(&d, b + 8 * i, 8);
                outv[i] = cast(float) d;
            }
            break;
        case VType.float16:
            foreach (i; 0 .. dim)
            {
                ushort h;
                memcpy(&h, b + 2 * i, 2);
                outv[i] = fromHalf(h);
            }
            break;
        case VType.bfloat16:
            foreach (i; 0 .. dim)
            {
                ushort h;
                memcpy(&h, b + 2 * i, 2);
                uint w = cast(uint) h << 16;
                float f;
                memcpy(&f, &w, 4);
                outv[i] = f;
            }
            break;
        case VType.int8:
            foreach (i; 0 .. dim)
                outv[i] = cast(byte) b[i];
            break;
        case VType.uint8:
            foreach (i; 0 .. dim)
                outv[i] = b[i];
            break;
        }
    }

    /// Bring an input vector to the stored row form. COSINE rows are
    /// normalized the way redis:8 stores them (pinned on the wire): the norm in
    /// double, the division in float, then rounded to the TYPE's precision.
    void prepare(float[] v) const @nogc nothrow @trusted
    {
        if (metric != VMetric.cos)
            return;
        import core.stdc.math : sqrt;

        double ss = 0;
        foreach (x; v[0 .. dim])
            ss += cast(double) x * x;
        immutable float nrm = cast(float) sqrt(ss);
        if (nrm > 0)
            foreach (ref x; v[0 .. dim])
                x = x / nrm;
        if (vtype == VType.float16)
        {
            import dreads.vectorset : toHalf;

            foreach (ref x; v[0 .. dim])
                x = fromHalf(toHalf(x));
        }
        else if (vtype == VType.bfloat16)
            foreach (ref x; v[0 .. dim])
                x = bf16RoundNearest(x);
    }

    /// The exact distance redis:8 reports. Per TYPE: float32 / float16 /
    /// bfloat16 in float arithmetic over the stored rows; float64 entirely in
    /// double; int8 / uint8 over the integers (COSINE = 1 − dot/(|a|·|b|)).
    /// L2 = squared euclidean, IP = 1 − dot, COSINE = 1 − dot of normalized.
    double distTo(ref const VQ q, uint vid, float[] tmp) const @nogc nothrow @trusted
    {
        if (vtype == VType.float64)
        {
            auto r = cast(const(ubyte)*) raw.p + cast(size_t) vid * blobLen;
            double n = 1;
            if (metric == VMetric.cos)
            {
                import core.stdc.math : sqrt;

                double nn = 0;
                foreach (i; 0 .. dim)
                {
                    double x;
                    memcpy(&x, r + 8 * i, 8);
                    nn += x * x;
                }
                n = sqrt(nn);
                if (!(n > 0))
                    n = 1;
            }
            double acc = 0;
            foreach (i; 0 .. dim)
            {
                double x;
                memcpy(&x, r + 8 * i, 8);
                if (metric == VMetric.l2)
                {
                    immutable double d = q.d[i] - x;
                    acc += d * d;
                }
                else
                    acc += q.d[i] * (metric == VMetric.cos ? x / n : x);
            }
            return metric == VMetric.l2 ? acc : 1.0 - acc;
        }
        if (metric == VMetric.cos && (vtype == VType.int8 || vtype == VType.uint8))
        {
            import core.stdc.math : sqrt;

            auto r = cast(const(ubyte)*) raw.p + cast(size_t) vid * blobLen;
            long dot = 0, nn = 0;
            foreach (i; 0 .. dim)
            {
                immutable long x = vtype == VType.int8 ? cast(long) cast(byte) r[i] : cast(long) r[i];
                dot += x * cast(long) q.rawF[i];
                nn += x * x;
            }
            immutable float den = cast(float) sqrt(cast(double) nn) * cast(float) q.qnorm;
            return cast(float)(1.0f - cast(float) dot / den);
        }
        vs.normalizedOf(vid, tmp);
        float acc = 0;
        if (metric == VMetric.l2)
        {
            foreach (i; 0 .. dim)
            {
                immutable float d = q.f[i] - tmp[i];
                acc += d * d;
            }
            return acc;
        }
        foreach (i; 0 .. dim)
            acc += q.f[i] * tmp[i];
        return cast(float)(1.0f - acc);
    }

    size_t memBytes() const @nogc nothrow @trusted
    {
        if (vs.c is null)
            return 0;
        size_t b = cast(size_t) vs.c.rowCap * vs.stride + vs.c.nodes.length * 64
            + vidOf.cap * 4 + docOf.cap * 4 + raw.cap;
        foreach (id; 0 .. vs.c.top)
        {
            auto n = &vs.c.nodes[id];
            if (n.live && n.links !is null)
                b += ((2 * cast(size_t) m + 1) + n.level * (cast(size_t) m + 1)) * 4;
        }
        return b;
    }
}

/// bfloat16 round-to-nearest-even of a float (kept as a float).
private float bf16RoundNearest(float x) @nogc nothrow pure @trusted
{
    uint u;
    memcpy(&u, &x, 4);
    u = (u + 0x7FFF + ((u >> 16) & 1)) & 0xFFFF0000;
    float r;
    memcpy(&r, &u, 4);
    return r;
}

/// A prepared query: the row-form floats (the graph walk, float types), the
/// doubles (FLOAT64), and |q| (integer COSINE).
struct VQ
{
    float[] f; // stored-row form (COSINE: normalized, rounded to the TYPE)
    const(float)[] rawF; // the input as floats (integer COSINE: the integers)
    double[] d; // FLOAT64: the input doubles (COSINE: normalized in double)
    double qnorm;
}

/// Insert doc `id`'s vector (blob already length-checked) into field `v`.
private void vecInsert(VecDef* v, uint id, scope const(char)[] blob) @nogc nothrow @trusted
{
    auto u = vecScratch(v.dim, 0);
    v.decodeBlob(blob, u);
    v.prepare(u);
    char[4] nm = void;
    memcpy(nm.ptr, &id, 4);
    uint vid;
    cast(void) v.vs.upsert(nm[], u, 1.0f, vid, v.efc);
    if (v.metric == VMetric.l2 && v.algo == VAlgo.flat)
        v.vs.setSq(vid); // the scans rank by 2·q·x − |x|²
    while (v.vidOf.n <= id)
        v.vidOf.put(0);
    v.vidOf[id] = vid + 1;
    while (v.docOf.n <= vid)
        v.docOf.put(uint.max);
    v.docOf[vid] = id;
    if (v.keepsRaw)
    {
        immutable bl = v.blobLen;
        while (v.raw.n < (cast(size_t) vid + 1) * bl)
            v.raw.put(0);
        memcpy(v.raw.p + cast(size_t) vid * bl, blob.ptr, bl);
    }
}

private void vecRemove(VecDef* v, uint id) @nogc nothrow @trusted
{
    if (id >= v.vidOf.n || v.vidOf[id] == 0)
        return;
    char[4] nm = void;
    memcpy(nm.ptr, &id, 4);
    cast(void) v.vs.remove(nm[]);
    v.docOf[v.vidOf[id] - 1] = uint.max;
    v.vidOf[id] = 0;
}

/// Per-thread float scratch rows (slot 0: input / query, 1: distance tmp).
private float[] vecScratch(uint dim, size_t slot) @nogc nothrow @trusted
{
    static float*[2] buf;
    static size_t[2] cap;
    if (cap[slot] < dim)
    {
        buf[slot] = cast(float*) realloc(buf[slot], dim * float.sizeof);
        assert(buf[slot] !is null, "out of memory");
        cap[slot] = dim;
    }
    return buf[slot][0 .. dim];
}

struct FtField
{
    const(char)[] ident; // the hash field the value is read from
    const(char)[] attr; // the name queries use (AS), = ident by default
    FtType type;
    uint flags;
    char sep = ',';
    HashMap!(Posting)* tags; // TAG: normalized value -> posting
    MVec!double* nums; // NUMERIC: value by doc id (NaN = no value)
    MVec!double* geo; // GEO: the stored cell center, lon/lat pairs by doc id (NaN = none)
    Posting miss; // INDEXMISSING: the documents without this field
    import dreads.ftgeo : GShape;

    MVec!(GShape*)* shapes; // GEOSHAPE: the parsed shape by doc id (null = none)
    bool flat; // GEOSHAPE FLAT (else SPHERICAL)
    // ON JSON: a document's further values (the first lives in nums / geo):
    // malloc'd arrays by doc id (NUMERIC: values; GEO: lon/lat pairs)
    MVec!(double[])* more;
    VecDef* vec; // VECTOR
    ulong failures;
    const(char)[] lastErr, lastErrKey; // this field's newest failure
    ulong lastErrSeq;
    // TEXT
    double weight = 1;
    const(char)[] weightText; // WEIGHT as given (FT.INFO echoes it)
    uint tbit; // this TEXT field's bit in a term entry's field mask
}

struct FtIndex
{
    const(char)[] name;
    const(char)[] createCmd; // the FT.CREATE as RESP (the AOF rewrite re-emits it)
    bool onJson;
    const(char)[][] prefixes;
    const(char)[] filter, lang, langField, scoreField, payloadField, scoreText;
    import dreads.ftstem : Lang;

    Lang langId; // the default LANGUAGE (F2c)
    uint opts;
    const(char)[][] stopwords;
    bool customStop;
    FtField[] fields;
    TextIx* txt; // the inverted index (null: no TEXT field)
    FtSyn* syn; // FT.SYNUPDATE's groups (null: none)
    uint textMaskAll; // every TEXT field's bit

    // documents (this shard's)
    MVec!(const(char)[]) keyOf; // doc id -> owned key; ptr null = free id
    MVec!(ubyte*) tagsOf; // doc id -> serialized TAG values (removal), or null
    MVec!ulong seqOf; // doc id -> global indexing sequence (tie order, see gFtSeq)
    MVec!ulong expAt; // doc id -> its key's expiry (ms; 0 none): an expired
                      // document leaves the results at once (redis:8)
    ulong withTtl; // documents with an expiry
    MVec!uint freeIds;
    MVec!float docScore; // doc id -> its SCORE_FIELD value (or FT.ADD's score); NaN = none
    HashMap!LegacyMeta legacy; // key -> FT.ADD's score / payload (the document table's)
    long tempSecs; // TEMPORARY: idle seconds before the index goes (0 = never)
    long lastUse; // (monotonic seconds, TEMPORARY)
    KeyIdx byKey; // key -> doc id (through keyOf)
    ulong numDocs, maxDocId, failures, numRecords, uses;
    ulong[4] dialectUse;
    const(char)[] lastErr, lastErrKey;
    ulong lastErrSeq; // gFtSeq at the failure (the newest across shards wins)

    int fieldByAttr(scope const(char)[] a) const @nogc nothrow
    {
        foreach (i, ref f; fields)
            if (f.attr == a)
                return cast(int) i;
        return -1;
    }

    bool matchesKey(scope const(char)[] key) const @nogc nothrow
    {
        foreach (pf; prefixes)
            if (key.length >= pf.length && key[0 .. pf.length] == pf)
                return true;
        return false;
    }
}

// ------------------------------------------------------------------ registry

/// One shard's Search state. Indexed by tShard (not TLS): the boot-time AOF
/// replay runs on the main thread IMPERSONATING each shard, and what it builds
/// must be the state that shard's thread later serves (the gShardKs rule).
/// FT.SYNUPDATE: an index's synonym groups. A document term of a group is
/// also indexed as `~<group>` (same position, frequency 1); a query word of a
/// group expands to those terms.
struct FtSyn
{
    HashMap!uint byTerm; // term -> slot
    MVec!(const(char)[]) terms; // slot -> term (owned), in first-seen order
    MVec!(MVec!(const(char)[])*) groups; // slot -> its groups' `~id` (owned), in join order

    const(char)[][] groupsOf(scope const(char)[] t) @nogc nothrow @trusted
    {
        if (auto p = byTerm.get(t))
        {
            auto g = groups[*p];
            return g.p[0 .. g.n];
        }
        return null;
    }

    void free() @nogc nothrow @trusted
    {
        foreach (i; 0 .. terms.n)
        {
            sfree(terms[i]);
            foreach (j; 0 .. groups[i].n)
                sfree(groups[i].p[j]);
            groups[i].free();
            .free(groups[i]);
        }
        terms.free();
        groups.free();
        byTerm.free();
    }
}

/// What FT.ADD gave a document beyond its fields (redis:8 keeps them in its
/// document table, not in the hash).
struct LegacyMeta
{
    float score = float.nan;
    const(char)[] payload; // malloc'd, null = none
}

/// FT.DICTADD: a named set of terms (global, not per index).
struct FtDict
{
    const(char)[] name; // malloc'd
    HashMap!bool* words;
}

/// FT.ALIASADD: another name of an index.
struct FtAlias
{
    const(char)[] name; // malloc'd
    FtIndex* ix;
}

struct FtShard
{
    FtIndex** list;
    size_t n, cap;
    FtAlias* al; // the aliases, in creation order
    size_t nal, alcap;
    FtDict* dicts; // FT.DICTADD's dictionaries (every shard holds them all)
    size_t ndict, dictcap;
    MVec!ubyte dirty; // u32 len + key, the keys touched since the last flush
                      // (not a ByteBuffer: with --threads any thread may be here)
    size_t lastOff; // offset of the last queued key (cheap repeat dedupe)
    bool overflow; // too many dirty keys: rebuild everything instead
}

import dreads.alloc : MAX_SHARDS;

__gshared FtShard[MAX_SHARDS] gFt;
/// Indexes alive across all shards (each shard counts its own copy). Drives the
/// notification gate: > 0 ⇒ every keyspace event reaches ftMarkDirty.
shared long gFtIndexCount;
/// Every (re)indexed document draws the next number: SORTBY ties are ordered by
/// it, which is what redis:8's ever-growing document ids give — across shards
/// too (doc ids here are per shard and recycled, so they cannot serve).
shared ulong gFtSeq;
/// gFtLoading (notify.d): set while the AOF replays — FT.CREATE skips its scan
/// and dirty keys are not tracked; the load ends with a full rebuild.
public import dreads.notify : gFtLoading;

private enum size_t DIRTY_CAP = 64 << 20;

private ref FtShard me() @nogc nothrow @trusted
{
    import dreads.shard : tShard;

    version (PartWatch)
    {
        import dreads.partwatch : partHeld;

        partHeld("search index");
    }
    return gFt[tShard];
}

private Keyspace* db0() @nogc nothrow @trusted
{
    import dreads.shard : siblingDb;

    return siblingDb(0);
}

/// An index by name, or by one of its aliases (an index name wins).
private FtIndex* findIndex(scope const(char)[] name) @nogc nothrow @trusted
{
    if (auto ix = findIndexExact(name))
        return ix;
    auto sh = &me();
    foreach (i; 0 .. sh.nal)
        if (sh.al[i].name == name)
            return sh.al[i].ix;
    return null;
}

/// Runs what looks at a definition outside the command on the index (see withDefs in dreads.server).
package __gshared void function(scope void delegate() nothrow @nogc look) nothrow @nogc gFtLook;

/// The prefixes of the keys an index (or alias) has; "" for all keys. False: there is no such index.
bool ftPrefixes(scope const(char)[] name, scope void delegate(scope const(char)[]) @nogc nothrow each) @nogc nothrow @trusted
{
    bool found;
    void look() @nogc nothrow
    {
        auto ix = findIndex(name);
        if (ix is null)
            return;
        found = true;
        if (ix.prefixes.length == 0)
            each("");
        foreach (p; ix.prefixes)
            each(p);
    }

    if (gFtLook is null)
        look();
    else
        gFtLook(&look);
    return found;
}

/// The same of an FT.CREATE that has not run (`args` as it gets them). Whatever it will refuse may be told anything.
void ftNewPrefixes(scope const(RVal)[] args, scope void delegate(scope const(char)[]) @nogc nothrow each) @nogc nothrow @trusted
{
    // (every PREFIX before SCHEMA counts, though the last one wins: a word that is another option's value
    // may be taken for one, and then more is asked than need be, never less)
    bool any;
    foreach (i; 1 .. args.length)
    {
        if (eqICKeyword(args[i].str, "SCHEMA"))
            break;
        long n;
        if (!eqICKeyword(args[i].str, "PREFIX") || i + 1 >= args.length || !parseLong(args[i + 1].str, n) || n <= 0
                || n > args.length - i - 2)
            continue;
        any = true;
        foreach (ref a; args[i + 2 .. i + 2 + cast(size_t) n])
            each(a.str);
    }
    if (!any)
        each("");
}

/// An index by its own name only.
private FtIndex* findIndexExact(scope const(char)[] name) @nogc nothrow @trusted
{
    expireTemporary();
    auto sh = &me();
    foreach (i; 0 .. sh.n)
        if (sh.list[i].name == name)
        {
            sh.list[i].lastUse = monoSecs();
            return sh.list[i];
        }
    return null;
}

private long monoSecs() @nogc nothrow @trusted
{
    import core.time : MonoTime;

    return MonoTime.currTime.ticks / MonoTime.ticksPerSecond;
}

/// TEMPORARY indexes idle past their seconds go (with their aliases).
private void expireTemporary() @nogc nothrow @trusted
{
    auto sh = &me();
    immutable now = monoSecs();
    for (size_t i = 0; i < sh.n;)
    {
        auto ix = sh.list[i];
        if (ix.tempSecs > 0 && now - ix.lastUse > ix.tempSecs)
        {
            unregisterIndex(ix);
            dropAliasesOf(ix);
            dropIndexMemory(ix);
            continue; // (the list was compacted into slot i)
        }
        i++;
    }
}

private ptrdiff_t aliasAt(scope const(char)[] name) @nogc nothrow @trusted
{
    auto sh = &me();
    foreach (i; 0 .. sh.nal)
        if (sh.al[i].name == name)
            return cast(ptrdiff_t) i;
    return -1;
}

private void aliasRemoveAt(size_t i) @nogc nothrow @trusted
{
    auto sh = &me();
    sfree(sh.al[i].name);
    foreach (j; i + 1 .. sh.nal)
        sh.al[j - 1] = sh.al[j];
    sh.nal--;
}

/// Drop every alias of `ix` (the index is going away).
private void dropAliasesOf(FtIndex* ix) @nogc nothrow @trusted
{
    auto sh = &me();
    for (size_t i = 0; i < sh.nal;)
    {
        if (sh.al[i].ix is ix)
            aliasRemoveAt(i);
        else
            i++;
    }
}

private void syncGate() @nogc nothrow @trusted
{
    import core.atomic : atomicLoad;
    import dreads.notify : gFtActive, syncNotifyGate;

    long c;
    do
    {
        c = atomicLoad(gFtIndexCount);
        gFtActive = c > 0;
        syncNotifyGate();
    }
    while (atomicLoad(gFtIndexCount) != c);
}

private void registerIndex(FtIndex* ix) @nogc nothrow @trusted
{
    import core.atomic : atomicOp;

    auto sh = &me();
    if (sh.n == sh.cap)
    {
        immutable nc = sh.cap ? sh.cap * 2 : 4;
        auto nl = cast(FtIndex**) realloc(sh.list, nc * (FtIndex*).sizeof);
        assert(nl !is null, "out of memory");
        sh.list = nl;
        sh.cap = nc;
    }
    sh.list[sh.n++] = ix;
    atomicOp!"+="(gFtIndexCount, 1);
    syncGate();
}

private void unregisterIndex(FtIndex* ix) @nogc nothrow @trusted
{
    import core.atomic : atomicOp;

    auto sh = &me();
    foreach (i; 0 .. sh.n)
        if (sh.list[i] is ix)
        {
            sh.list[i] = sh.list[sh.n - 1];
            sh.n--;
            atomicOp!"-="(gFtIndexCount, 1);
            break;
        }
    if (sh.n == 0)
    {
        sh.dirty.n = 0;
        sh.overflow = false;
    }
    syncGate();
}

// ------------------------------------------------------------------ index data

private void clearDocs(FtIndex* ix) @nogc nothrow @trusted
{
    foreach (i; 0 .. ix.keyOf.n)
    {
        if (ix.keyOf[i].ptr !is null)
            sfree(ix.keyOf[i]);
        if (ix.tagsOf[i] !is null)
            free(ix.tagsOf[i]);
    }
    ix.keyOf.free();
    ix.tagsOf.free();
    ix.seqOf.free();
    ix.expAt.free();
    ix.withTtl = 0;
    ix.freeIds.free();
    ix.byKey.free();
    foreach (ref f; ix.fields)
    {
        if (f.tags !is null)
            f.tags.free();
        if (f.nums !is null)
            f.nums.free();
        if (f.geo !is null)
            f.geo.free();
        if (f.shapes !is null)
        {
            foreach (sp; (*f.shapes)[])
                freeShape(sp);
            f.shapes.free();
        }
        if (f.more !is null)
        {
            foreach (m; (*f.more)[])
                if (m.ptr !is null)
                    free(m.ptr);
            f.more.free();
        }
        f.miss.free();
        if (f.vec !is null)
            f.vec.reset();
    }
    if (ix.txt !is null)
        ix.txt.free();
    ix.numDocs = 0;
    ix.numRecords = 0;
}

// ------------------------------------------------------------------ index reaper
// A dropped index is freed OFF the event loop: its memory is plain malloc
// (thread-safe), so a reaper thread runs freeIndex on it. The parts the
// KeyspaceAllocator owns (vector sets: single-thread allocator, this shard's)
// are torn down first, on the loop. Small indexes are freed inline. Drops are
// rare: a mutex-guarded list, one thread for every shard, started on first use.
// (Without pthreads, on Windows, all are freed inline.)

private enum size_t REAP_MIN_DOCS = 1024;

version (Posix) private __gshared
{
    import core.sys.posix.pthread : pthread_mutex_t, pthread_cond_t, pthread_t;

    // zero-filled = the static initializers (glibc)
    pthread_mutex_t gReapMtx;
    pthread_cond_t gReapCond;
    FtIndex*[] gReapQ; // malloc'd; gReapN live
    size_t gReapN;
    bool gReapStarted;
    pthread_t gReapThr;
    ulong gReaped; // indexes the reaper has freed (tests)
}

version (Posix) private extern (C) void* reaperMain(void*) @nogc nothrow @trusted
{
    import core.sys.posix.pthread : pthread_mutex_lock, pthread_mutex_unlock, pthread_cond_wait;

    for (;;)
    {
        pthread_mutex_lock(&gReapMtx);
        while (gReapN == 0)
            pthread_cond_wait(&gReapCond, &gReapMtx);
        auto ix = gReapQ[--gReapN];
        pthread_mutex_unlock(&gReapMtx);
        freeIndex(ix);
        pthread_mutex_lock(&gReapMtx);
        gReaped++;
        pthread_mutex_unlock(&gReapMtx);
    }
}

/// Free a dropped (unregistered) index: off the loop when it is big.
version (Posix) private void dropIndexMemory(FtIndex* ix) @nogc nothrow @trusted
{
    import core.sys.posix.pthread : pthread_mutex_lock, pthread_mutex_unlock, pthread_cond_signal,
        pthread_create;

    if (ix.keyOf.n < REAP_MIN_DOCS)
        return freeIndex(ix);
    // the KeyspaceAllocator's part, here
    foreach (ref f; ix.fields)
        if (f.vec !is null)
        {
            f.vec.vs.free();
            f.vec.vidOf.free();
            f.vec.docOf.free();
            f.vec.raw.free();
            free(f.vec);
            f.vec = null;
        }
    pthread_mutex_lock(&gReapMtx);
    if (!gReapStarted)
    {
        gReapStarted = pthread_create(&gReapThr, null, &reaperMain, null) == 0;
        if (!gReapStarted)
        {
            pthread_mutex_unlock(&gReapMtx);
            return freeIndex(ix);
        }
    }
    if (gReapN == gReapQ.length)
    {
        immutable nc = gReapQ.length ? gReapQ.length * 2 : 8;
        auto np = cast(FtIndex**) realloc(gReapQ.ptr, nc * (FtIndex*).sizeof);
        assert(np !is null, "out of memory");
        gReapQ = np[0 .. nc];
    }
    gReapQ[gReapN++] = ix;
    pthread_cond_signal(&gReapCond);
    pthread_mutex_unlock(&gReapMtx);
}

/// Indexes the reaper thread has freed so far.
version (Posix) ulong ftReapedCount() @nogc nothrow @trusted
{
    import core.sys.posix.pthread : pthread_mutex_lock, pthread_mutex_unlock;

    pthread_mutex_lock(&gReapMtx);
    auto n = gReaped;
    pthread_mutex_unlock(&gReapMtx);
    return n;
}

version (Posix) {} else
{
    private alias dropIndexMemory = freeIndex;

    ulong ftReapedCount() @nogc nothrow
    {
        return 0;
    }
}

private void freeIndex(FtIndex* ix) @nogc nothrow @trusted
{
    clearDocs(ix);
    ix.docScore.free();
    foreach (k, ref lm; ix.legacy)
        sfree(lm.payload);
    ix.legacy.free();
    if (ix.syn !is null)
    {
        ix.syn.free();
        free(ix.syn);
        ix.syn = null;
    }
    foreach (ref f; ix.fields)
    {
        if (f.tags !is null)
            free(f.tags);
        if (f.nums !is null)
            free(f.nums);
        if (f.geo !is null)
            free(f.geo);
        if (f.shapes !is null)
            free(f.shapes);
        if (f.more !is null)
            free(f.more);
        if (f.vec !is null)
        {
            f.vec.vs.free();
            f.vec.vidOf.free();
            f.vec.docOf.free();
            f.vec.raw.free();
            free(f.vec);
        }
        sfree(f.lastErr);
        sfree(f.lastErrKey);
        sfree(f.weightText);
        sfree(f.ident);
        sfree(f.attr);
    }
    if (ix.txt !is null)
        free(ix.txt);
    if (ix.fields.ptr !is null)
        free(ix.fields.ptr);
    foreach (ref pf; ix.prefixes)
        sfree(pf);
    if (ix.prefixes.ptr !is null)
        free(ix.prefixes.ptr);
    foreach (ref w; ix.stopwords)
        sfree(w);
    if (ix.stopwords.ptr !is null)
        free(ix.stopwords.ptr);
    sfree(ix.name);
    sfree(ix.createCmd);
    sfree(ix.filter);
    sfree(ix.lang);
    sfree(ix.langField);
    sfree(ix.scoreField);
    sfree(ix.payloadField);
    sfree(ix.scoreText);
    sfree(ix.lastErr);
    sfree(ix.lastErrKey);
    free(ix);
}

private void postingAdd(ref Posting p, uint id) @nogc nothrow
{
    auto a = p.ids[];
    if (a.length == 0 || a[$ - 1] < id)
    {
        p.ids.put(id);
        return;
    }
    size_t lo = 0, hi = a.length;
    while (lo < hi)
    {
        immutable mid = (lo + hi) / 2;
        if (a[mid] < id)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo < a.length && a[lo] == id)
        return;
    p.ids.insertAt(lo, id);
}

private void postingDel(ref Posting p, uint id) @nogc nothrow
{
    auto a = p.ids[];
    size_t lo = 0, hi = a.length;
    while (lo < hi)
    {
        immutable mid = (lo + hi) / 2;
        if (a[mid] < id)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo < a.length && a[lo] == id)
        p.ids.removeAt(lo);
}

/// A hash field's value as bytes (int-encoded values rendered into `scratch`).
private const(char)[] hashField(RObj* o, scope const(char)[] field, ref char[24] scratch,
        out bool found) @nogc nothrow @trusted
{
    auto v = o.hash.get(field);
    if (v is null)
        return null;
    found = true;
    return v.bytes(scratch[]);
}

private bool parseNumField(scope const(char)[] s, out double v) @nogc nothrow
{
    return parseDouble(s, v);
}

/// Split a TAG value into normalized tags (trimmed, lowercased unless
/// CASESENSITIVE, empties dropped), calling `sink` for each.
private void eachTag(scope const(char)[] raw, char sep, bool caseSens,
        scope void delegate(scope const(char)[]) @nogc nothrow sink) @nogc nothrow
{
    char[256] small = void;
    size_t i = 0;
    while (i <= raw.length)
    {
        size_t j = i;
        while (j < raw.length && raw[j] != sep)
            j++;
        size_t a = i, b = j;
        while (a < b && isWs(raw[a]))
            a++;
        while (b > a && isWs(raw[b - 1]))
            b--;
        if (b > a)
        {
            auto t = raw[a .. b];
            if (caseSens)
                sink(t);
            else if (t.length <= small.length)
            {
                foreach (k, ch; t)
                    small[k] = lowerA(ch);
                sink(small[0 .. t.length]);
            }
            else
            {
                auto big = cast(char*) malloc(t.length);
                assert(big !is null, "out of memory");
                foreach (k, ch; t)
                    big[k] = lowerA(ch);
                sink(big[0 .. t.length]);
                free(big);
            }
        }
        i = j + 1;
    }
}

// ------------------------------------------------------------------ TEXT (F2)

/// One document in a term's posting: its id, the term frequency (weighted by
/// the fields' WEIGHT; a `+stem` entry counts plain occurrences, as redis:8
/// does) and the mask of the TEXT fields holding it — never 0 for a live entry:
/// removing the document zeroes it in place (the doc's forward blob names its
/// terms), and the dead entry stays until the posting is compacted.
struct TEnt
{
    uint doc;
    float freq;
    uint mask;
}

// A term's posting: sealed blocks (up to PB_SEAL entries as they fill, PB_MAX
// after inserts), encoded by column, then a tail of fewer than PB_FLUSH of the
// newest entries kept plain. Always in doc order: a
// recycled (lower) doc id is inserted into its block. A block's bytes:
//   u8 b       bits per doc delta (deltas from the previous doc; entry 0's is 0)
//   u8 mmode   0: every mask equal (u32 follows), 1: u8 per entry, 2: u32 per entry
//   u8 fmode   0: freqs integral < 256 (u8 each), 1: < 65536 (u16), 2: float each
//   the deltas packed LSB-first in b bits, then the masks, then the freqs
// (+8 bytes of slack: unpacking reads 64 bits at a time). A dead entry (mask 0)
// stays until the posting is compacted.
private enum uint PB_SEAL = 128, PB_MAX = 256;
// a tail of PB_FLUSH plain entries is folded into the blocks (see flushTail)
private enum uint PB_FLUSH = PB_SEAL; // (folding small tails in was measured: +0.8k instr/doc indexing for 3 MB)

private void prefetchRead(const(void)* p) @nogc nothrow @trusted
{
    version (LDC)
    {
        import ldc.intrinsics : llvm_prefetch;

        llvm_prefetch(cast(void*) p, 0, 3, 1);
    }
}

/// A sealed block: `n` entries from doc `first` to doc `last`.
struct PBlk
{
    uint first, last, n, len;
    ubyte* data; // malloc'd, `len` bytes
}

struct TPost
{
    MVec!PBlk blk; // ascending; blk[i].last <= blk[i+1].first
    MVec!TEnt tail; // ascending; every doc > the last block's last
    uint n, dead; // entries (live + dead), dead ones
    uint fmask; // every field it was ever indexed in (redis:8 keeps such a mask too)

    uint live() const @nogc nothrow
    {
        return n - dead;
    }

    void free() @nogc nothrow @trusted
    {
        foreach (ref b; blk[])
            .free(b.data);
        blk.free();
        tail.free();
        n = dead = 0;
    }
}

/// Encode `a` (ascending, 1..PB_MAX entries) as a block.
private PBlk pbEncode(scope const(TEnt)[] a) @nogc nothrow @trusted
{
    import core.bitop : bsr;

    uint maxd = 0, mmax = 0;
    bool meq = true, fint = true;
    float fmax = 0;
    immutable mask0 = a[0].mask;
    uint before = a[0].doc;
    foreach (ref e; a)
    {
        immutable d = e.doc - before;
        before = e.doc;
        if (d > maxd)
            maxd = d;
        if (e.mask != mask0)
            meq = false;
        if (e.mask > mmax)
            mmax = e.mask;
        immutable f = e.freq;
        if (!(f >= 0 && f < 65536.0f && cast(float)(cast(uint) f) == f))
            fint = false;
        else if (f > fmax)
            fmax = f;
    }
    immutable ubyte b = maxd == 0 ? 0 : cast(ubyte)(bsr(maxd) + 1);
    immutable ubyte mm = meq ? 0 : (mmax < 256 ? 1 : 2);
    immutable ubyte fm = !fint ? 2 : (fmax < 256 ? 0 : 1);
    immutable n = a.length;
    immutable dbytes = (n * b + 7) / 8;
    immutable mbytes = mm == 0 ? 4 : (mm == 1 ? n : 4 * n);
    immutable fbytes = fm == 0 ? n : (fm == 1 ? 2 * n : 4 * n);
    immutable len = 3 + dbytes + mbytes + fbytes;
    auto d = cast(ubyte*) calloc(len + 8, 1);
    assert(d !is null, "out of memory");
    d[0] = b;
    d[1] = mm;
    d[2] = fm;
    auto q = d + 3;
    if (b) // entry i's delta at bit i*b (entry 0's slot stays 0); b <= 32, so
        // one 64-bit word always holds it
    {
        size_t pos = 0;
        before = a[0].doc;
        foreach (ref e; a[1 .. $])
        {
            immutable ulong v = e.doc - before;
            before = e.doc;
            pos += b;
            ulong cur = void;
            memcpy(&cur, q + (pos >> 3), 8);
            cur |= v << (pos & 7);
            memcpy(q + (pos >> 3), &cur, 8);
        }
    }
    q += dbytes;
    if (mm == 0)
    {
        memcpy(q, &mask0, 4);
        q += 4;
    }
    else
        foreach (ref e; a)
        {
            if (mm == 1)
                *q++ = cast(ubyte) e.mask;
            else
            {
                memcpy(q, &e.mask, 4);
                q += 4;
            }
        }
    foreach (ref e; a)
    {
        if (fm == 0)
            *q++ = cast(ubyte) cast(uint) e.freq;
        else if (fm == 1)
        {
            immutable ushort v = cast(ushort) cast(uint) e.freq;
            memcpy(q, &v, 2);
            q += 2;
        }
        else
        {
            memcpy(q, &e.freq, 4);
            q += 4;
        }
    }
    PBlk r;
    r.first = a[0].doc;
    r.last = a[$ - 1].doc;
    r.n = cast(uint) n;
    r.len = cast(uint) len;
    r.data = d;
    return r;
}

/// The common block shape (one mask, u8 freqs) in one pass, the delta
/// width a constant.
private void pbDecodeU(uint B)(const(ubyte)* q, uint first, uint n, uint m, const(ubyte)* fq, TEnt* o) @nogc nothrow @trusted
{
    uint doc = first;
    foreach (i; 0 .. n)
    {
        static if (B > 0)
        {
            if (i)
            {
                enum ulong MSK = B == 32 ? 0xFFFF_FFFFUL : (1UL << B) - 1;
                immutable pos = i * B;
                ulong w = void;
                memcpy(&w, q + (pos >> 3), 8);
                doc += cast(uint)((w >> (pos & 7)) & MSK);
            }
        }
        o[i].doc = doc;
        o[i].mask = m;
        o[i].freq = fq[i];
    }
}

private void pbDocsU(uint B)(const(ubyte)* q, uint first, uint n, uint* o) @nogc nothrow @trusted
{
    uint doc = first;
    static if (B == 0)
    {
        foreach (i; 0 .. n)
            o[i] = doc;
    }
    else
    {
        // entry i's delta at bit i*B (entry 0's is 0): 8 entries are B bytes,
        // so within a group every offset is a constant
        enum ulong MSK = B == 32 ? 0xFFFF_FFFFUL : (1UL << B) - 1;
        size_t i = 0;
        for (; i + 8 <= n; i += 8)
        {
            auto g = q + (i / 8) * B;
            static foreach (k; 0 .. 8)
            {
                {
                    enum off = k * B;
                    ulong w = void;
                    memcpy(&w, g + off / 8, 8);
                    doc += cast(uint)((w >> (off % 8)) & MSK);
                    o[i + k] = doc;
                }
            }
        }
        for (; i < n; i++)
        {
            immutable pos = i * B;
            ulong w = void;
            memcpy(&w, q + (pos >> 3), 8);
            doc += cast(uint)((w >> (pos & 7)) & MSK);
            o[i] = doc;
        }
    }
}

/// A sealed block's mask / freq columns, for reading one entry by index.
private struct PView
{
    const(ubyte)* mcol, fcol;
    uint m; // the block's one mask (mmode 0)
    ubyte mm, fm;

    uint mask(size_t i) const @nogc nothrow @trusted
    {
        if (mm == 0)
            return m;
        if (mm == 1)
            return mcol[i];
        uint v = void;
        memcpy(&v, mcol + 4 * i, 4);
        return v;
    }

    float freq(size_t i) const @nogc nothrow @trusted
    {
        if (fm == 0)
            return fcol[i];
        if (fm == 1)
        {
            ushort v = void;
            memcpy(&v, fcol + 2 * i, 2);
            return v;
        }
        float f = void;
        memcpy(&f, fcol + 4 * i, 4);
        return f;
    }
}

/// Block `b`'s docs into `docs` (b.n entries).
private void pbDocsAll(ref const PBlk b, uint* docs) @nogc nothrow @trusted
{
    const(ubyte)* d = b.data;
    switch (d[0])
    {
        static foreach (B; 0 .. 33)
        {
    case B:
            pbDocsU!B(d + 3, b.first, b.n, docs);
            return;
        }
    default:
        assert(false, "bad block");
    }
}

/// Block `b`'s mask / freq columns, read in place.
private PView pbCols(ref const PBlk b) @nogc nothrow @trusted
{
    const(ubyte)* d = b.data;
    PView v;
    v.mm = d[1];
    v.fm = d[2];
    auto mq = d + 3 + (b.n * d[0] + 7) / 8;
    if (v.mm == 0)
    {
        memcpy(&v.m, mq, 4);
        v.fcol = mq + 4;
    }
    else
    {
        v.mcol = mq;
        v.fcol = mq + (v.mm == 1 ? b.n : 4 * b.n);
    }
    return v;
}

/// Decode block `b` into `o` (PB_MAX entries); its entry count.
private uint pbDecode(ref const PBlk b, TEnt* o) @nogc nothrow @trusted
{
    const(ubyte)* d = b.data;
    immutable uint bits = d[0], mm = d[1], fm = d[2];
    immutable n = b.n;
    auto q = d + 3;
    if (mm == 0 && fm == 0)
    {
        auto mq = q + (n * bits + 7) / 8;
        uint m1 = void;
        memcpy(&m1, mq, 4);
        switch (bits)
        {
            static foreach (B; 0 .. 33)
            {
        case B:
                pbDecodeU!B(q, b.first, n, m1, mq + 4, o);
                return n;
            }
        default:
            assert(false, "bad block");
        }
    }
    uint doc = b.first;
    o[0].doc = doc;
    if (bits == 0)
        foreach (i; 1 .. n)
            o[i].doc = doc;
    else
    {
        immutable ulong msk = bits == 32 ? 0xFFFF_FFFF : (1UL << bits) - 1;
        size_t pos = bits;
        foreach (i; 1 .. n)
        {
            ulong w = void;
            memcpy(&w, q + (pos >> 3), 8);
            doc += cast(uint)((w >> (pos & 7)) & msk);
            o[i].doc = doc;
            pos += bits;
        }
    }
    q += (n * bits + 7) / 8;
    if (mm == 0)
    {
        uint m = void;
        memcpy(&m, q, 4);
        q += 4;
        foreach (i; 0 .. n)
            o[i].mask = m;
    }
    else if (mm == 1)
    {
        foreach (i; 0 .. n)
            o[i].mask = q[i];
        q += n;
    }
    else
    {
        foreach (i; 0 .. n)
            memcpy(&o[i].mask, q + 4 * i, 4);
        q += 4 * n;
    }
    if (fm == 0)
        foreach (i; 0 .. n)
            o[i].freq = q[i];
    else if (fm == 1)
        foreach (i; 0 .. n)
        {
            ushort v = void;
            memcpy(&v, q + 2 * i, 2);
            o[i].freq = v;
        }
    else
        foreach (i; 0 .. n)
            memcpy(&o[i].freq, q + 4 * i, 4);
    return n;
}

@("ftindex.posting_block_roundtrip")
@nogc nothrow unittest // every column mode, deltas up to 2^32-1, dead entries
{
    uint seed = 12345;
    uint rnd() @nogc nothrow
    {
        seed = seed * 1103515245 + 12345;
        return seed >> 1;
    }

    TEnt[PB_MAX] a = void, o = void;
    foreach (round; 0 .. 400)
    {
        immutable n = 1 + rnd() % PB_MAX;
        uint doc = rnd() % 1000;
        immutable dmode = round % 5, mmode = round % 3, fmode = round % 4;
        foreach (i; 0 .. n)
        {
            if (i)
            {
                immutable room = uint.max - doc;
                uint d = dmode == 0 ? 0 : dmode == 1 ? rnd() % 3 : dmode == 2 ? rnd() % 100000
                    : dmode == 3 ? rnd() : (i == n - 1 ? room : 0);
                if (d > room)
                    d = room;
                doc += d;
            }
            a[i].doc = doc;
            a[i].mask = mmode == 0 ? 1 : mmode == 1 ? rnd() % 256 : rnd();
            a[i].freq = fmode == 0 ? rnd() % 50 : fmode == 1 ? rnd() % 60000 : fmode == 2
                ? (rnd() % 1000) * 0.25f : cast(float)(rnd() % 3) * 1.5e9f;
        }
        auto b = pbEncode(a[0 .. n]);
        assert(pbDecode(b, o.ptr) == n);
        foreach (i; 0 .. n)
            assert(o[i] == a[i]);
        // every entry's doc
        uint[PB_MAX] ed = void;
        pbDocsAll(b, ed.ptr);
        foreach (i; 0 .. n)
            assert(ed[i] == a[i].doc);
        .free(b.data);
    }
}

// Decoded-block cache (this thread's): scoring reads a term's entry per
// document, in doc order, so the block in hand is the one asked for next.
// Direct-mapped by block data pointer; any posting change bumps the epoch.
private struct PCacheEnt
{
    const(ubyte)* data;
    uint epoch, n;
    TEnt[PB_MAX] e;
}

private enum size_t PCACHE = 64;
private uint tlsPostEpoch = 1;
private PCacheEnt* tlsPCache;

private const(TEnt)[] pbCached(ref const PBlk b) @nogc nothrow @trusted
{
    if (tlsPCache is null)
    {
        tlsPCache = cast(PCacheEnt*) calloc(PCACHE, PCacheEnt.sizeof);
        assert(tlsPCache !is null, "out of memory");
    }
    auto c = &tlsPCache[(cast(size_t) b.data >> 4) & (PCACHE - 1)];
    if (c.data !is b.data || c.epoch != tlsPostEpoch)
    {
        c.n = pbDecode(b, c.e.ptr);
        c.data = b.data;
        c.epoch = tlsPostEpoch;
    }
    return c.e[0 .. c.n];
}

/// The first index of `a` whose doc is >= `doc`.
private size_t lowerDoc(scope const(TEnt)[] a, uint doc) @nogc nothrow
{
    size_t lo = 0, hi = a.length;
    while (lo < hi)
    {
        immutable mid = (lo + hi) / 2;
        if (a[mid].doc < doc)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

/// The first block of `p` whose last doc is >= `doc` (blk.n when none).
private size_t blockOf(ref const TPost p, uint doc) @nogc nothrow
{
    size_t lo = 0, hi = p.blk.n;
    while (lo < hi)
    {
        immutable mid = (lo + hi) / 2;
        if (p.blk[mid].last < doc)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

/// Every entry of `p` (dead ones too) in doc order; stops when dg returns
/// non-zero.
private int eachEnt(ref const TPost p, scope int delegate(ref const TEnt) @nogc nothrow dg) @nogc nothrow @trusted
{
    TEnt[PB_MAX] buf = void;
    foreach (ref b; p.blk[])
    {
        immutable k = pbDecode(b, buf.ptr);
        foreach (i; 0 .. k)
            if (auto r = dg(buf[i]))
                return r;
    }
    foreach (ref e; p.tail[])
        if (auto r = dg(e))
            return r;
    return 0;
}

/// The inverted index of one FtIndex (this shard's documents).
struct TextIx
{
    HashMap!uint dict; // term -> term id
    MVec!TPost posts; // term id -> posting
    MVec!(const(char)[]) termOf; // term id -> its bytes (owned); null = free
    MVec!uint freeT;
    // forward index, by doc id: the doc's terms and positions (see fwdFind)
    MVec!(ubyte*) fwd;
    MVec!uint gen; // doc id -> live generation (0 = not indexed)
    MVec!float dlen; // doc id -> length (tokens weighted by WEIGHT)
    MVec!float maxf; // doc id -> its largest term frequency (TFIDF's norm)
    double totalLen = 0;
    uint genNext = 1;
    ulong records, offsets;
    // the live term ids in byte order (prefix expansion), rebuilt on demand
    MVec!uint sortedIds;
    bool sortedDirty = true;

    void free() @nogc nothrow @trusted
    {
        dict.free();
        sortedIds.free();
        foreach (i; 0 .. posts.n)
            posts[i].free();
        posts.free();
        foreach (i; 0 .. termOf.n)
            if (termOf[i].ptr !is null)
                sfree(termOf[i]);
        termOf.free();
        freeT.free();
        foreach (i; 0 .. fwd.n)
            if (fwd[i] !is null)
                .free(fwd[i]);
        fwd.free();
        gen.free();
        dlen.free();
        maxf.free();
        totalLen = 0;
        records = offsets = 0;
    }

    /// The posting of `term`, or null.
    TPost* post(scope const(char)[] term) @nogc nothrow @trusted
    {
        auto id = dict.get(term);
        if (id is null)
            return null;
        return &posts[*id];
    }

    bool isLive(ref const TEnt t) const @nogc nothrow
    {
        return t.mask != 0;
    }

    /// Add entry `x` to posting `tid`, in doc order (after the entries of the
    /// same doc already there).
    void add(uint tid, TEnt x) @nogc nothrow @trusted
    {
        auto p = &posts[tid];
        tlsPostEpoch++;
        p.n++;
        if (p.blk.n == 0 || x.doc > p.blk[p.blk.n - 1].last)
        {
            if (p.tail.n == 0 || p.tail[p.tail.n - 1].doc <= x.doc)
                p.tail.put(x);
            else
            {
                size_t i = lowerDoc(p.tail[], x.doc + 1);
                p.tail.insertAt(i, x);
            }
            // (a posting with a full block seals its tail by PB_SEAL as before;
            // a small one folds it in every PB_FLUSH)
            immutable full = p.blk.n && p.blk[p.blk.n - 1].n >= PB_SEAL;
            if (p.tail.n >= (full ? PB_SEAL : PB_FLUSH))
                flushTail(*p);
            return;
        }
        // a recycled id: into its block
        immutable bi = blockOf(*p, x.doc);
        auto b = &p.blk[bi];
        TEnt[PB_MAX + 1] buf = void;
        immutable k = pbDecode(*b, buf.ptr);
        size_t i = lowerDoc(buf[0 .. k], x.doc + 1);
        foreach_reverse (j; i .. k)
            buf[j + 1] = buf[j];
        buf[i] = x;
        .free(b.data);
        if (k + 1 <= PB_MAX)
        {
            *b = pbEncode(buf[0 .. k + 1]);
            return;
        }
        // split, not between entries of one doc
        size_t m = (k + 1) / 2;
        while (m < k + 1 && buf[m].doc == buf[m - 1].doc)
            m++;
        if (m == k + 1)
        {
            m = (k + 1) / 2;
            while (m > 1 && buf[m].doc == buf[m - 1].doc)
                m--;
        }
        *b = pbEncode(buf[0 .. m]);
        p.blk.insertAt(bi + 1, pbEncode(buf[m .. k + 1]));
    }

    /// The tail into blocks: appended to the last block while it stays within
    /// PB_SEAL entries (re-encoded), else a new block — so a tail never holds
    /// more than PB_FLUSH - 1 plain entries and blocks stay large.
    private void flushTail(ref TPost p) @nogc nothrow @trusted
    {
        if (p.blk.n)
        {
            auto lb = &p.blk[p.blk.n - 1];
            if (lb.n + p.tail.n <= PB_SEAL)
            {
                TEnt[PB_SEAL] buf = void;
                immutable k = pbDecode(*lb, buf.ptr);
                copyTo(buf[k .. $], p.tail[]);
                .free(lb.data);
                *lb = pbEncode(buf[0 .. k + p.tail.n]);
                p.tail.free();
                return;
            }
        }
        p.blk.put(pbEncode(p.tail[]));
        p.tail.free();
    }

    /// Kill doc's live entry in posting `tid`; false if none.
    bool kill(uint tid, uint doc) @nogc nothrow @trusted
    {
        auto p = &posts[tid];
        tlsPostEpoch++;
        if (p.tail.n && doc >= p.tail[0].doc)
        {
            for (size_t i = lowerDoc(p.tail[], doc); i < p.tail.n && p.tail[i].doc == doc; i++)
                if (p.tail[i].mask != 0)
                {
                    p.tail[i].mask = 0;
                    return true;
                }
            return false;
        }
        TEnt[PB_MAX] buf = void;
        for (size_t bi = blockOf(*p, doc); bi < p.blk.n && p.blk[bi].first <= doc; bi++)
        {
            auto b = &p.blk[bi];
            immutable k = pbDecode(*b, buf.ptr);
            for (size_t i = lowerDoc(buf[0 .. k], doc); i < k && buf[i].doc == doc; i++)
                if (buf[i].mask != 0)
                {
                    buf[i].mask = 0;
                    .free(b.data);
                    *b = pbEncode(buf[0 .. k]);
                    return true;
                }
        }
        return false;
    }

    /// The live entry of `doc` in `p`, into `e`; false if none.
    bool find(ref const TPost p, uint doc, out TEnt e) const @nogc nothrow @trusted
    {
        if (p.tail.n && doc >= p.tail[0].doc)
        {
            for (size_t i = lowerDoc(p.tail[], doc); i < p.tail.n && p.tail[i].doc == doc; i++)
                if (p.tail[i].mask != 0)
                {
                    e = p.tail[i];
                    return true;
                }
            return false;
        }
        for (size_t bi = blockOf(p, doc); bi < p.blk.n && p.blk[bi].first <= doc; bi++)
        {
            auto a = pbCached(p.blk[bi]);
            for (size_t i = lowerDoc(a, doc); i < a.length && a[i].doc == doc; i++)
                if (a[i].mask != 0)
                {
                    e = a[i];
                    return true;
                }
        }
        return false;
    }

    uint termId(scope const(char)[] t) @nogc nothrow @trusted
    {
        if (auto id = dict.get(t))
            return *id;
        uint id;
        if (freeT.n)
        {
            id = freeT[freeT.n - 1];
            freeT.n--;
            termOf[id] = sdup(t);
            posts[id] = TPost.init;
        }
        else
        {
            id = cast(uint) termOf.n;
            termOf.put(sdup(t));
            posts.put(TPost.init);
        }
        if (termOf[id].ptr is null)
            termOf[id] = ""; // (never: terms are not empty)
        dict.set(t, id);
        sortedDirty = true;
        return id;
    }

    void compact(uint tid) @nogc nothrow @trusted
    {
        auto p = &posts[tid];
        tlsPostEpoch++;
        MVec!TEnt keep;
        keep.reserve(p.n - p.dead + 1);
        eachEnt(*p, (ref const TEnt e) {
            if (e.mask != 0)
                keep.put(e);
            return 0;
        });
        immutable fm = p.fmask;
        p.free();
        p.fmask = fm;
        immutable w = keep.n;
        size_t i = 0;
        for (; i + PB_SEAL <= w; i += PB_SEAL)
            p.blk.put(pbEncode(keep[][i .. i + PB_SEAL]));
        foreach (j; i .. w)
            p.tail.put(keep[j]);
        keep.free();
        p.n = cast(uint) w;
        if (w == 0)
        {
            dict.remove(termOf[tid]);
            sortedDirty = true;
            sfree(termOf[tid]);
            termOf[tid] = null;
            p.free();
            freeT.put(tid);
        }
    }
}

// forward blob: u32 header (term count in the low 30 bits; bit 31: u32
// offsets, bit 30: u8 offsets, else u16), the term ids (u32, ascending), then
// n + 1 offsets into the position bytes that follow: term k's positions are
// LEB128 deltas from 0 in [off[k], off[k+1]) — their count is the number of
// bytes without bit 7. Each blob takes the narrowest offsets its position
// bytes fit (u16 ids would save more but their lookup compiles branchless:
// +6% instructions on a phrase).
private enum uint FWD_OFF32 = 0x8000_0000, FWD_OFF8 = 0x4000_0000;
private enum uint FWD_NMASK = 0x3FFF_FFFF;

private struct Fwd
{
    const(ubyte)* b;
    uint n;
    ubyte ow; // offset width

    this(const(ubyte)* blob) @nogc nothrow @trusted
    {
        b = blob;
        immutable h = *cast(const(uint)*) blob;
        n = h & FWD_NMASK;
        ow = (h & FWD_OFF32) ? 4 : (h & FWD_OFF8) ? 1 : 2;
    }

    uint tid(size_t k) const @nogc nothrow @trusted
    {
        return (cast(const(uint)*)(b + 4))[k];
    }

    size_t off(size_t k) const @nogc nothrow @trusted
    {
        auto t = b + 4 + 4 * cast(size_t) n;
        return ow == 1 ? t[k] : ow == 2 ? (cast(const(ushort)*) t)[k] : (cast(const(uint)*) t)[k];
    }

    const(ubyte)* pos() const @nogc nothrow @trusted
    {
        return b + 4 + 4 * cast(size_t) n + ow * (cast(size_t) n + 1);
    }

    /// Term k's position count.
    uint npos(size_t k) const @nogc nothrow @trusted
    {
        auto p = pos();
        uint c = 0;
        foreach (i; off(k) .. off(k + 1))
            if (!(p[i] & 0x80))
                c++;
        return c;
    }
}

/// The positions of term `tid` in doc blob `b` (decoded into `outp`; count).
private size_t fwdPositions(const(ubyte)* b, uint tid, ref MVec!uint outp) @nogc nothrow @trusted
{
    outp.n = 0;
    return fwdAppend(b, tid, outp);
}

/// A term node's live entry for `doc` in its posting (evalNode resolved it),
/// through its cursor: documents come in ascending order, so it moves forward
/// (out of order: it starts over).
pragma(inline, true) private bool cursorFind(TextIx* tx, QNode* nd, uint doc, out TEnt e) @nogc nothrow @trusted
{
    auto a = nd.edocs;
    size_t i = nd.tcur;
    if (i > a.length || (i > 0 && a[i - 1] >= doc))
        i = 0;
    if (i < a.length && a[i] < doc)
    {
        // gallop, then binary search the last stretch
        size_t step = 1, j = i;
        while (j + step < a.length && a[j + step] < doc)
        {
            j += step;
            step <<= 1;
        }
        size_t lo = j + 1, hi = j + step < a.length ? j + step : a.length;
        while (lo < hi)
        {
            immutable mid = (lo + hi) / 2;
            if (a[mid] < doc)
                lo = mid + 1;
            else
                hi = mid;
        }
        i = lo;
    }
    nd.tcur = i;
    if (i >= a.length || a[i] != doc)
        return false;
    // the common case: inside the block in hand, one mask, u8 freqs (one
    // entry per doc there: a doc's second entry follows a dead one)
    if (i >= nd.cbeg && i < nd.cend && (nd.cv.mm | nd.cv.fm) == 0)
    {
        if (nd.cv.m == 0)
            return false;
        e = TEnt(doc, nd.cv.fcol[i - nd.cbeg], nd.cv.m);
        return true;
    }
    return cursorEntry(nd, i, doc, e);
}

/// Entry `i` (and the ones after it of the same doc) of a term node's
/// posting: its live one, by its block's columns.
pragma(inline, false) private bool cursorEntry(QNode* nd, size_t i, uint doc, out TEnt e) @nogc nothrow @trusted
{
    auto p = nd.tp;
    auto a = nd.edocs;
    immutable nb = p.blk.n;
    for (; i < a.length && a[i] == doc; i++)
    {
        if (i >= nd.bstart[nb])
        {
            auto t = &p.tail[i - nd.bstart[nb]];
            if (t.mask != 0)
            {
                e = *t;
                return true;
            }
            continue;
        }
        size_t cb = nd.cb;
        if (cb >= nb || i < nd.bstart[cb] || i >= nd.bstart[cb + 1])
        {
            if (cb < nb && i >= nd.bstart[cb + 1] && cb + 1 < nb && i < nd.bstart[cb + 2])
                cb++;
            else
            {
                size_t lo = 0, hi = nb; // the last block starting at or before i
                while (hi - lo > 1)
                {
                    immutable mid = (lo + hi) / 2;
                    if (nd.bstart[mid] <= i)
                        lo = mid;
                    else
                        hi = mid;
                }
                cb = lo;
            }
            nd.cv = pbCols(p.blk[cb]);
            if (cb + 1 < nb)
                prefetchRead(p.blk[cb + 1].data);
            nd.cb = cast(uint) cb;
            nd.cbeg = nd.bstart[cb];
            nd.cend = nd.bstart[cb + 1];
        }
        immutable j = i - nd.bstart[cb];
        immutable m = nd.cv.mask(j);
        if (m != 0)
        {
            e = TEnt(doc, nd.cv.freq(j), m);
            return true;
        }
    }
    return false;
}

/// fwdPositions, appending to `outp`.
private size_t fwdAppend(const(ubyte)* b, uint tid, ref MVec!uint outp) @nogc nothrow @trusted
{
    if (b is null)
        return 0;
    immutable h = *cast(const(uint)*) b;
    immutable n = h & FWD_NMASK;
    // the term's position bytes [i, end): the lookup on constant widths (one
    // test per blob, the common width first), then one shared decode loop
    const(ubyte)* p;
    size_t i, end;
    bool hit;
    if (h & FWD_OFF8)
        hit = fwdFind!(uint, ubyte)(b, n, tid, p, i, end);
    else if (h & FWD_OFF32)
        hit = fwdFind!(uint, uint)(b, n, tid, p, i, end);
    else
        hit = fwdFind!(uint, ushort)(b, n, tid, p, i, end);
    if (!hit)
        return 0;
    uint cur = 0;
    size_t np = 0;
    while (i < end)
    {
        uint v = 0, sh = 0;
        for (;;)
        {
            immutable c = p[i++];
            v |= (c & 0x7F) << sh;
            if (!(c & 0x80))
                break;
            sh += 7;
        }
        cur += v;
        outp.put(cur);
        np++;
    }
    return np;
}

/// Term `tid`'s position bytes in a blob of `n` terms with id type T and
/// offset type O: p[i .. end].
pragma(inline, true) private bool fwdFind(T, O)(const(ubyte)* b, uint n, uint tid, out const(ubyte)* p,
        out size_t i, out size_t end) @nogc nothrow @trusted
{
    auto ids = cast(const(T)*)(b + 4);
    size_t lo = 0, hi = n;
    while (lo < hi)
    {
        immutable mid = (lo + hi) / 2;
        if (ids[mid] < tid)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo >= n || ids[lo] != tid)
        return false;
    auto offs = cast(const(O)*)(b + 4 + T.sizeof * cast(size_t) n);
    p = cast(const(ubyte)*)(offs + n + 1);
    i = offs[lo];
    end = offs[lo + 1];
    return true;
}

/// Per-document accumulation scratch (reused; this shard's thread only).
private struct DocAcc
{
    HashMap!uint idx; // term -> local slot
    MVec!(const(char)[]) term; // slot -> term (points into idx's key? no: arena)
    MVec!float freq;
    MVec!uint mask;
    MVec!uint tid;
    MVec!ulong occ; // (slot << 32) | position
    ByteBuffer bytes; // term bytes (slots point here by offset)
    MVec!uint toff, tlen;
    ByteBuffer pbuf; // forward blob: position bytes
    MVec!uint offs; // forward blob: per-term offsets into pbuf

    void reset() @nogc nothrow
    {
        idx.clear();
        freq.n = mask.n = tid.n = occ.n = toff.n = tlen.n = offs.n = 0;
        bytes.clear();
        pbuf.clear();
    }
}

private DocAcc* tlsAcc() @nogc nothrow @trusted
{
    static DocAcc* a; // TLS
    if (a is null)
    {
        a = cast(DocAcc*) calloc(1, DocAcc.sizeof);
        assert(a !is null, "out of memory");
    }
    return a;
}

private bool isStopword(FtIndex* ix, scope const(char)[] w) @nogc nothrow
{
    import dreads.fttext : isDefaultStopword;

    if (!ix.customStop)
        return isDefaultStopword(w);
    foreach (s; ix.stopwords)
        if (s == w)
            return true;
    return false;
}

/// Index doc `id`'s TEXT fields (the doc is already registered).
private void textAddDoc(FtIndex* ix, uint id, RObj* o, const(JFV)[] jv = null) @nogc nothrow @trusted
{
    import dreads.fttext : eachRawToken, lowerUtf8;
    import dreads.ftstem : stemFor, parseLang, Lang;

    // the document's language: its LANGUAGE_FIELD when that names one
    Lang dlang = ix.langId;
    if (ix.langField.length && jv is null)
    {
        char[24] lsc = void;
        bool lfound;
        auto lv = hashField(o, ix.langField, lsc, lfound);
        Lang l;
        if (lfound && parseLang(lv, l))
            dlang = l;
    }
    auto tx = ix.txt;
    while (tx.gen.n <= id)
    {
        tx.gen.put(0);
        tx.fwd.put(null);
        tx.dlen.put(0);
        tx.maxf.put(0);
    }
    immutable g = tx.genNext++;
    if (tx.genNext == 0)
        tx.genNext = 1;
    tx.gen[id] = g;
    auto acc = tlsAcc();
    acc.reset();
    uint pos = 0;
    double dl = 0;
    char[] scratch;
    char[] lbuf;
    scope (exit)
    {
        if (scratch.ptr)
            free(scratch.ptr);
        if (lbuf.ptr)
            free(lbuf.ptr);
    }

    void add(scope const(char)[] t, float w, uint bit, uint p) @nogc nothrow
    {
        bool existed;
        auto slot = acc.idx.upsert(t, existed);
        if (!existed)
        {
            *slot = cast(uint) acc.freq.n;
            acc.freq.put(0);
            acc.mask.put(0);
            acc.toff.put(cast(uint) acc.bytes.length);
            acc.tlen.put(cast(uint) t.length);
            acc.bytes.append(t);
        }
        immutable s = *slot;
        acc.freq[s] = acc.freq[s] + w;
        acc.mask[s] = acc.mask[s] | bit;
        acc.occ.put((cast(ulong) s << 32) | p);
    }

    foreach (fi, ref f; ix.fields)
    {
        if (f.type != FtType.text || (f.flags & FF_NOINDEX))
            continue;
        // the field's texts: one hash field, or a JSON path's strings
        const(char)[][1] one;
        const(char)[][] texts;
        if (jv !is null)
            texts = (cast(const(char)[][]) jv[fi].strs)[0 .. jv[fi].ns];
        else
        {
            char[24] sc0 = void;
            bool found0;
            one[0] = hashField(o, f.ident, sc0, found0);
            if (!found0 || one[0].length == 0)
                continue;
            texts = one[];
        }
        foreach (raw; texts)
        {
        if (raw.length == 0)
            continue;
        if (scratch.length < raw.length)
        {
            scratch = (cast(char*) realloc(scratch.ptr, raw.length))[0 .. raw.length];
            lbuf = (cast(char*) realloc(lbuf.ptr, raw.length * 2 + 8))[0 .. raw.length * 2 + 8];
        }
        immutable nostem = (f.flags & FF_NOSTEM) != 0;
        immutable phon = (f.flags & FF_PHONETIC) != 0;
        char[16] pcode = void;
        size_t pcodeLen = 0;
        // redis:8 applies WEIGHT as a whole number, at least 1 (0.5 -> 1,
        // 2.5 -> 2) — to the frequencies and to the document length
        immutable double iw = f.weight >= 2 ? cast(double)(cast(long) f.weight) : 1.0;
        immutable float w = cast(float) iw;
        immutable bit = f.tbit;
        void onTok(scope const(char)[] tok) @nogc nothrow
        {
            auto lw = lowerUtf8(tok, lbuf);
            if (isStopword(ix, lw))
                return;
            pos++;
            dl += iw;
            add(lw, w, bit, pos);
            // PHONETIC: the token's Double Metaphone primary code as `<CODE`,
            // from 3 bytes up (MIN_PHONETIC_TERM_LEN), weighted as the token;
            // a shorter token indexes the field's previous code again
            // (redis:8 on the wire)
            if (phon)
            {
                import dreads.ftphon : doubleMetaphone;

                if (lw.length >= 3)
                {
                    auto code = doubleMetaphone(lw, pcode[1 .. $]);
                    pcodeLen = code.length;
                }
                if (pcodeLen)
                {
                    pcode[0] = '<';
                    add(pcode[0 .. pcodeLen + 1], w, bit, pos);
                }
            }
            if (ix.syn !is null)
                foreach (gt; ix.syn.groupsOf(lw))
                    add(gt, w, bit, pos); // (a synonym: the field's weight, no length of its own)
            // (redis:8 stems a document token only from 4 bytes up — the
            // query side always expands)
            if (!nostem && lw.length >= 4)
            {
                char[260] sb = void;
                if (lw.length + 4 <= sb.length - 1)
                {
                    auto st = stemFor(dlang, lw, sb[1 .. $]);
                    if (st != lw)
                    {
                        sb[0] = '+';
                        add(sb[0 .. st.length + 1], 1, bit, pos);
                    }
                }
            }
        }

        eachRawToken(raw, scratch, &onTok);
        }
    }
    tx.dlen[id] = cast(float) dl;
    tx.totalLen += cast(float) dl;
    immutable nt = acc.freq.n;
    {
        float mx = 0;
        foreach (k; 0 .. nt)
            if (acc.freq[k] > mx)
                mx = acc.freq[k];
        tx.maxf[id] = mx;
    }
    if (nt == 0)
        return;
    // term ids, then the postings
    foreach (s; 0 .. nt)
    {
        auto t = cast(const(char)[]) acc.bytes.data[acc.toff[s] .. acc.toff[s] + acc.tlen[s]];
        immutable tid = tx.termId(t);
        acc.tid.put(tid);
        assert(acc.mask[s] != 0); // (0 marks a dead entry)
        tx.add(tid, TEnt(id, acc.freq[s], acc.mask[s]));
        tx.posts[tid].fmask |= acc.mask[s];
    }
    // forward blob: slots ordered by term id, positions grouped by slot
    import std.algorithm.sorting : sort;

    auto order = cast(uint*) malloc(nt * uint.sizeof);
    assert(order !is null, "out of memory");
    scope (exit)
        free(order);
    foreach (s; 0 .. nt)
        order[s] = cast(uint) s;
    auto tids = acc.tid[];
    sort!((a, b) => tids[a] < tids[b])(order[0 .. nt]);
    sort(acc.occ[]); // by slot, then position
    // per slot: start index into occ
    auto start = cast(uint*) calloc(nt + 1, uint.sizeof);
    assert(start !is null, "out of memory");
    scope (exit)
        free(start);
    foreach (o2; acc.occ[])
        start[cast(size_t)(o2 >> 32) + 1]++;
    foreach (s; 0 .. nt)
        start[s + 1] += start[s];
    // the position bytes first (their size picks the offset width)
    auto pb = &acc.pbuf;
    acc.offs.reserve(nt + 1);
    auto offs = acc.offs.p;
    foreach (k; 0 .. nt)
    {
        immutable s = order[k];
        offs[k] = cast(uint) pb.length;
        uint prev = 0;
        foreach (j; start[s] .. start[s + 1])
        {
            immutable ps = cast(uint)(acc.occ[j] & 0xFFFF_FFFF);
            uint d = ps - prev;
            prev = ps;
            ubyte[5] vb = void;
            size_t vn = 0;
            do
            {
                ubyte c = d & 0x7F;
                d >>= 7;
                if (d)
                    c |= 0x80;
                vb[vn++] = c;
            }
            while (d);
            pb.append(vb[0 .. vn]);
        }
    }
    offs[nt] = cast(uint) pb.length;
    enum size_t tw = 4;
    immutable size_t ow = pb.length <= ubyte.max ? 1 : pb.length <= ushort.max ? 2 : 4;
    assert(nt <= FWD_NMASK);
    // the blob written in place: header, ids, offsets, position bytes
    immutable size_t blen = 4 + nt * tw + (nt + 1) * ow + pb.length;
    auto m = cast(ubyte*) malloc(blen);
    assert(m !is null, "out of memory");
    *cast(uint*) m = cast(uint) nt | (ow == 4 ? FWD_OFF32 : ow == 1 ? FWD_OFF8 : 0);
    auto q = m + 4;
    foreach (k; 0 .. nt)
        (cast(uint*) q)[k] = tids[order[k]];
    q += nt * tw;
    if (ow == 1)
        foreach (k; 0 .. nt + 1)
            q[k] = cast(ubyte) offs[k];
    else if (ow == 2)
        foreach (k; 0 .. nt + 1)
            (cast(ushort*) q)[k] = cast(ushort) offs[k];
    else
        foreach (k; 0 .. nt + 1)
            (cast(uint*) q)[k] = offs[k];
    q += (nt + 1) * ow;
    if (pb.length)
        memcpy(q, pb.data.ptr, pb.length);
    tx.fwd[id] = m;
    tx.records += nt;
    tx.offsets += acc.occ.n;
}

/// Forget doc `id` in the inverted index (its entries are marked dead).
private void textRemoveDoc(FtIndex* ix, uint id) @nogc nothrow @trusted
{
    auto tx = ix.txt;
    if (tx is null || id >= tx.gen.n || tx.gen[id] == 0)
        return;
    auto b = tx.fwd[id];
    tx.gen[id] = 0;
    tx.totalLen -= tx.dlen[id];
    tx.dlen[id] = 0;
    if (b !is null)
    {
        auto f = Fwd(b);
        foreach (k; 0 .. f.n)
        {
            immutable tid = f.tid(k);
            auto p = &tx.posts[tid];
            immutable killed = tx.kill(tid, id);
            assert(killed, "posting entry missing");
            p.dead++;
            tx.records--;
            tx.offsets -= f.npos(k);
            if (p.dead * 2 >= p.n)
                tx.compact(tid);
        }
        free(b);
        tx.fwd[id] = null;
    }
}

private void removeDoc(FtIndex* ix, uint id) @nogc nothrow @trusted
{
    auto blob = ix.tagsOf[id];
    if (blob !is null)
    {
        uint total = *cast(uint*) blob;
        size_t p = 4;
        while (p < total)
        {
            immutable fi = *cast(ushort*)(blob + p);
            immutable len = *cast(uint*)(blob + p + 2);
            auto t = cast(const(char)[])(blob + p + 6)[0 .. len];
            p += 6 + len;
            auto f = &ix.fields[fi];
            if (auto ps = f.tags.get(t))
            {
                postingDel(*ps, id);
                if (ps.ids.n == 0)
                    f.tags.remove(t);
            }
            if (ix.numRecords)
                ix.numRecords--;
        }
        free(blob);
        ix.tagsOf[id] = null;
    }
    foreach (ref f; ix.fields)
        if (f.nums !is null && id < f.nums.n)
        {
            if ((*f.nums)[id] == (*f.nums)[id] && ix.numRecords)
                ix.numRecords--;
            (*f.nums)[id] = double.nan;
        }
    foreach (ref f; ix.fields)
        if ((f.flags & FF_INDEXMISSING) && contains(f.miss.ids[], id))
            postingDel(f.miss, id);
    foreach (ref f; ix.fields)
        if (f.shapes !is null && id < f.shapes.n)
        {
            freeShape((*f.shapes)[id]);
            (*f.shapes)[id] = null;
        }
    foreach (ref f; ix.fields)
        if (f.more !is null && id < f.more.n && (*f.more)[id].ptr !is null)
        {
            free((*f.more)[id].ptr);
            (*f.more)[id] = null;
        }
    foreach (ref f; ix.fields)
        if (f.geo !is null && 2 * id + 1 < f.geo.n)
        {
            if ((*f.geo)[2 * id] == (*f.geo)[2 * id] && !(f.flags & FF_NOINDEX) && ix.numRecords)
                ix.numRecords--;
            (*f.geo)[2 * id] = double.nan;
            (*f.geo)[2 * id + 1] = double.nan;
        }
    foreach (ref f; ix.fields)
        if (f.vec !is null)
            vecRemove(f.vec, id);
    if (ix.txt !is null)
        textRemoveDoc(ix, id);
    sfree(ix.keyOf[id]);
    if (id < ix.expAt.n && ix.expAt[id])
    {
        ix.expAt[id] = 0;
        ix.withTtl--;
    }
    ix.freeIds.put(id);
    ix.numDocs--;
}

private void freeShape(void* p) @nogc nothrow @trusted
{
    import dreads.ftgeo : GShape;

    if (p is null)
        return;
    auto g = cast(GShape*) p;
    g.free();
    free(g);
}

private void setLastErr(FtIndex* ix, FtField* f, scope const(char)[] msg, scope const(char)[] key) @nogc nothrow
{
    import core.atomic : atomicOp;

    sfree(ix.lastErr);
    sfree(ix.lastErrKey);
    ix.lastErr = sdup(msg);
    ix.lastErrKey = sdup(key);
    ix.lastErrSeq = atomicOp!"+="(gFtSeq, 1);
    ix.failures++;
    f.failures++;
    sfree(f.lastErr);
    sfree(f.lastErrKey);
    f.lastErr = sdup(msg);
    f.lastErrKey = sdup(key);
    f.lastErrSeq = ix.lastErrSeq;
}

private void addDoc(FtIndex* ix, scope const(char)[] key, RObj* o) @nogc nothrow @trusted
{
    // validate first: a NUMERIC value that does not parse keeps the whole
    // document out of the index (redis:8 counts it in hash_indexing_failures)
    foreach (ref f; ix.fields)
    {
        if (f.type == FtType.vector)
        {
            char[24] sc = void;
            bool found;
            auto raw = hashField(o, f.ident, sc, found);
            if (found && raw.length != f.vec.blobLen)
            {
                // SEARCH_VECTOR_BLOB_SIZE_MISMATCH Could not add vector with blob
                // size N (expected size M): the document stays out
                import core.stdc.stdio : snprintf;

                char[160] eb = void;
                immutable n = snprintf(eb.ptr, eb.length,
                        "SEARCH_VECTOR_BLOB_SIZE_MISMATCH Could not add vector with blob size %llu (expected size %llu)",
                        cast(ulong) raw.length, cast(ulong) f.vec.blobLen);
                setLastErr(ix, &f, eb[0 .. n], key);
                return;
            }
            continue;
        }
        if (f.type == FtType.geo)
        {
            // a GEO value that does not parse (NOINDEX too) keeps the document out
            char[24] sc = void;
            bool found;
            auto raw = hashField(o, f.ident, sc, found);
            if (!found)
                continue;
            import dreads.ftgeo : parseGeoValue;

            double lon, lat;
            char[256] mb = void;
            const(char)[] msg;
            if (!parseGeoValue(raw, lon, lat, mb, msg))
            {
                setLastErr(ix, &f, msg, key);
                return;
            }
            continue;
        }
        if (f.type != FtType.numeric)
            continue;
        char[24] sc = void;
        bool found;
        auto raw = hashField(o, f.ident, sc, found);
        double v;
        if (found && !parseNumField(raw, v))
        {
            char[160] eb = void;
            size_t en = 0;
            enum pre = "SEARCH_NUMERIC_VALUE_INVALID Invalid numeric value: '";
            eb[0 .. pre.length] = pre;
            en = pre.length;
            foreach (ch; raw[0 .. raw.length < 100 ? raw.length : 100])
                eb[en++] = ch;
            eb[en++] = '\'';
            setLastErr(ix, &f, eb[0 .. en], key);
            return;
        }
    }
    // the index's FILTER: a document it rejects is simply not indexed
    if (ix.filter.length)
    {
        import dreads.ftagg : ftDocFilter;

        if (!ftDocFilter(ix, ix.filter, o, key))
            return;
    }
    uint id;
    if (ix.freeIds.n)
    {
        id = ix.freeIds[ix.freeIds.n - 1];
        ix.freeIds.n--;
    }
    else
    {
        id = cast(uint) ix.keyOf.n;
        ix.keyOf.put(null);
        ix.tagsOf.put(null);
        ix.seqOf.put(0);
        ix.expAt.put(0);
    }
    {
        // the document's own score: SCORE_FIELD (default __score)
        while (ix.docScore.n <= id)
            ix.docScore.put(float.nan);
        char[24] ssc = void;
        bool sf;
        double dsv;
        ix.docScore[id] = float.nan;
        if (ix.scoreField.length)
        {
            auto sv = hashField(o, ix.scoreField, ssc, sf);
            if (sf && parseDouble(sv, dsv) && dsv >= 0 && dsv <= 1)
                ix.docScore[id] = cast(float) dsv;
        }
        else if (auto lm = ix.legacy.get(key))
            ix.docScore[id] = lm.score;
    }
    ix.expAt[id] = o.expireAtMs;
    if (o.expireAtMs)
        ix.withTtl++;
    {
        import core.atomic : atomicOp;

        ix.seqOf[id] = atomicOp!"+="(gFtSeq, 1);
    }
    ix.keyOf[id] = sdup(key);
    if (ix.keyOf[id].ptr is null)
        ix.keyOf[id] = ""; // the empty key: a live slot needs a non-null ptr
    ix.byKey.set(key, id, ix.keyOf.p);
    ix.numDocs++;
    ix.maxDocId++;

    ByteBuffer blob;
    blob.append((cast(ubyte*)&id)[0 .. 4]); // placeholder for the total
    foreach (fi, ref f; ix.fields)
    {
        char[24] sc = void;
        bool found;
        auto raw = hashField(o, f.ident, sc, found);
        if (!found && (f.flags & FF_INDEXMISSING))
            postingAdd(f.miss, id);
        if (f.type == FtType.numeric)
        {
            auto col = f.nums;
            while (col.n <= id)
                col.put(double.nan);
            double v = double.nan;
            if (found && !(f.flags & FF_NOINDEX))
            {
                cast(void) parseNumField(raw, v);
                ix.numRecords++;
            }
            else if (found)
                cast(void) parseNumField(raw, v); // NOINDEX: kept for SORTBY
            (*col)[id] = v;
        }
        else if (f.type == FtType.geo)
        {
            import dreads.ftgeo : parseGeoValue, geoCellCenter;

            auto col = f.geo;
            while (col.n <= 2 * id + 1)
                col.put(double.nan);
            double lon, lat, clon = double.nan, clat = double.nan;
            char[256] mb = void;
            const(char)[] msg;
            if (found && parseGeoValue(raw, lon, lat, mb, msg))
            {
                geoCellCenter(lon, lat, clon, clat);
                if (!(f.flags & FF_NOINDEX))
                    ix.numRecords++;
            }
            (*col)[2 * id] = clon;
            (*col)[2 * id + 1] = clat;
        }
        else if (f.type == FtType.geoshape)
        {
            // an invalid shape is a failure, but the document stays indexed
            import dreads.ftgeo : GShape, GErr, parseWkt, validateShape;

            auto col = f.shapes;
            while (col.n <= id)
                col.put(null);
            if (found && !(f.flags & FF_NOINDEX)) // (NOINDEX: not even validated)
            {
                GShape sh;
                GErr ge;
                if (!parseWkt(raw, sh, ge) || !validateShape(sh, !f.flat, ge))
                {
                    sh.free();
                    char[480] eb = void;
                    enum pre = "SEARCH_VALUE_BAD Error indexing geoshape: ";
                    eb[0 .. pre.length] = pre;
                    auto t = ge.text();
                    immutable tl = t.length < eb.length - pre.length ? t.length : eb.length - pre.length;
                    eb[pre.length .. pre.length + tl] = t[0 .. tl];
                    setLastErr(ix, &f, eb[0 .. pre.length + tl], key);
                }
                else
                {
                    auto g = cast(GShape*) malloc(GShape.sizeof);
                    assert(g !is null, "out of memory");
                    *g = sh;
                    (*col)[id] = g;
                }
            }
        }
        else if (f.type == FtType.vector && found)
            vecInsert(f.vec, id, raw);
        else if (f.type == FtType.tag && found && !(f.flags & FF_NOINDEX))
        {
            auto pf = &f;
            immutable fidx = cast(ushort) fi;
            void addTag(scope const(char)[] t) @nogc nothrow
            {
                // dedupe within the document (a value listed twice is one tag)
                auto bd = blob.data;
                size_t p = 4;
                while (p < bd.length)
                {
                    immutable bfi = *cast(ushort*)(bd.ptr + p);
                    immutable bl = *cast(uint*)(bd.ptr + p + 2);
                    if (bfi == fidx && bl == t.length
                            && memcmp(bd.ptr + p + 6, t.ptr, t.length) == 0)
                        return;
                    p += 6 + bl;
                }
                auto ps = pf.tags.get(t);
                if (ps is null)
                {
                    pf.tags.set(t, Posting.init);
                    ps = pf.tags.get(t);
                }
                postingAdd(*ps, id);
                blob.append((cast(ubyte*)&fidx)[0 .. 2]);
                uint l = cast(uint) t.length;
                blob.append((cast(ubyte*)&l)[0 .. 4]);
                blob.append(t);
                ix.numRecords++;
            }

            if (raw.length == 0 && (f.flags & FF_INDEXEMPTY))
                addTag("");
            else
                eachTag(raw, f.sep, (f.flags & FF_CASESENS) != 0, &addTag);
        }
    }
    if (ix.txt !is null)
        textAddDoc(ix, id, o);
    if (blob.length > 4)
    {
        uint total = cast(uint) blob.length;
        auto m = cast(ubyte*) malloc(total);
        assert(m !is null, "out of memory");
        memcpy(m, blob.data.ptr, total);
        *cast(uint*) m = total;
        ix.tagsOf[id] = m;
    }
    blob.release();
}

/// A schema type as ftjson knows it.
package auto jftOf(FtType ty) @nogc nothrow pure @safe
{
    import dreads.ftjson : JFT;

    final switch (ty)
    {
    case FtType.text:
        return JFT.text;
    case FtType.tag:
        return JFT.tag;
    case FtType.numeric:
        return JFT.numeric;
    case FtType.geo:
        return JFT.geo;
    case FtType.vector:
        return JFT.vector;
    case FtType.geoshape:
        return JFT.geoshape;
    }
}

/// Index a RedisJSON document (ON JSON): every field's path values, under
/// redis:8's type rules (a refused value keeps the whole document out).
private void addJsonDoc(FtIndex* ix, scope const(char)[] key, RObj* o) @nogc nothrow @trusted
{
    import dreads.ftjson : JFT, JVec, jsonFieldValues;
    import dreads.ftgeo : parseGeoValue, geoCellCenter;
    import dreads.json : JNode;

    if (o.jdoc is null)
        return;
    Arena ar;
    auto vals = ar.allocArray!JFV(ix.fields.length + 1)[0 .. ix.fields.length];
    foreach (ref v; vals)
        v = JFV.init;
    foreach (fi, ref f; ix.fields)
    {
        immutable t = jftOf(f.type);
        JVec jv;
        if (f.type == FtType.vector)
        {
            jv.dim = f.vec.dim;
            jv.vtype = cast(ubyte) f.vec.vtype;
        }
        char[160] mb = void;
        const(char)[] msg;
        if (!jsonFieldValues(t, f.ident, jv, o.jdoc, ar, vals[fi], mb, msg, (f.flags & FF_SORTABLE) != 0))
        {
            setLastErr(ix, &f, msg, key);
            return;
        }
        if (f.type == FtType.geo)
            foreach (gs; vals[fi].strs[0 .. vals[fi].ns])
            {
                double lon, lat;
                char[256] gb = void;
                const(char)[] gmsg;
                if (!parseGeoValue(gs, lon, lat, gb, gmsg))
                {
                    setLastErr(ix, &f, gmsg, key);
                    return;
                }
            }
    }
    uint id;
    if (ix.freeIds.n)
    {
        id = ix.freeIds[ix.freeIds.n - 1];
        ix.freeIds.n--;
    }
    else
    {
        id = cast(uint) ix.keyOf.n;
        ix.keyOf.put(null);
        ix.tagsOf.put(null);
        ix.seqOf.put(0);
        ix.expAt.put(0);
    }
    ix.expAt[id] = o.expireAtMs;
    if (o.expireAtMs)
        ix.withTtl++;
    {
        import core.atomic : atomicOp;

        ix.seqOf[id] = atomicOp!"+="(gFtSeq, 1);
    }
    ix.keyOf[id] = sdup(key);
    if (ix.keyOf[id].ptr is null)
        ix.keyOf[id] = "";
    ix.byKey.set(key, id, ix.keyOf.p);
    ix.numDocs++;
    ix.maxDocId++;

    ByteBuffer blob;
    blob.append((cast(ubyte*)&id)[0 .. 4]);
    foreach (fi, ref f; ix.fields)
    {
        auto v = &vals[fi];
        if (!v.present && (f.flags & FF_INDEXMISSING))
            postingAdd(f.miss, id);
        void more(const(double)[] extra)
        {
            if (f.more is null)
                f.more = cast(MVec!(double[])*) calloc(1, (MVec!(double[])).sizeof);
            while (f.more.n <= id)
                f.more.put(null);
            auto m = cast(double*) malloc(extra.length * double.sizeof);
            m[0 .. extra.length] = extra[];
            (*f.more)[id] = m[0 .. extra.length];
        }

        final switch (f.type)
        {
        case FtType.numeric:
            {
                auto col = f.nums;
                while (col.n <= id)
                    col.put(double.nan);
                double first = double.nan;
                if (v.nn)
                {
                    first = v.nums[0];
                    if (!(f.flags & FF_NOINDEX))
                        ix.numRecords += v.nn;
                    if (v.nn > 1)
                        more(v.nums[1 .. v.nn]);
                }
                (*col)[id] = first;
                break;
            }
        case FtType.geo:
            {
                auto col = f.geo;
                while (col.n <= 2 * id + 1)
                    col.put(double.nan);
                double clon = double.nan, clat = double.nan;
                double[64] extra = void;
                size_t ne = 0;
                foreach (k, gs; v.strs[0 .. v.ns])
                {
                    double lon, lat, cl, ca;
                    char[256] gb = void;
                    const(char)[] gmsg;
                    if (!parseGeoValue(gs, lon, lat, gb, gmsg))
                        continue;
                    geoCellCenter(lon, lat, cl, ca);
                    if (k == 0)
                    {
                        clon = cl;
                        clat = ca;
                    }
                    else if (ne + 2 <= extra.length)
                    {
                        extra[ne++] = cl;
                        extra[ne++] = ca;
                    }
                    if (!(f.flags & FF_NOINDEX))
                        ix.numRecords++;
                }
                (*col)[2 * id] = clon;
                (*col)[2 * id + 1] = clat;
                if (ne)
                    more(extra[0 .. ne]);
                break;
            }
        case FtType.vector:
            if (v.nb)
                vecInsert(f.vec, id, cast(const(char)[]) v.blobs[0]);
            break;
        case FtType.geoshape:
            {
                import dreads.ftgeo : GShape, GErr, parseWkt, validateShape;

                auto col = f.shapes;
                while (col.n <= id)
                    col.put(null);
                if (v.ns && !(f.flags & FF_NOINDEX))
                {
                    GShape sh;
                    GErr ge;
                    if (parseWkt(v.strs[0], sh, ge) && validateShape(sh, !f.flat, ge))
                    {
                        auto g = cast(GShape*) malloc(GShape.sizeof);
                        *g = sh;
                        (*col)[id] = g;
                    }
                    else
                        sh.free();
                }
                break;
            }
        case FtType.tag:
            {
                if (f.flags & FF_NOINDEX)
                    break;
                auto pf = &f;
                immutable fidx = cast(ushort) fi;
                void addTag(scope const(char)[] t) @nogc nothrow
                {
                    auto bd = blob.data;
                    size_t p = 4;
                    while (p < bd.length)
                    {
                        immutable bfi = *cast(ushort*)(bd.ptr + p);
                        immutable bl = *cast(uint*)(bd.ptr + p + 2);
                        if (bfi == fidx && bl == t.length && memcmp(bd.ptr + p + 6, t.ptr, t.length) == 0)
                            return;
                        p += 6 + bl;
                    }
                    auto ps = pf.tags.get(t);
                    if (ps is null)
                    {
                        pf.tags.set(t, Posting.init);
                        ps = pf.tags.get(t);
                    }
                    postingAdd(*ps, id);
                    blob.append((cast(ubyte*)&fidx)[0 .. 2]);
                    uint l = cast(uint) t.length;
                    blob.append((cast(ubyte*)&l)[0 .. 4]);
                    blob.append(t);
                    ix.numRecords++;
                }

                foreach (ts; v.strs[0 .. v.ns])
                {
                    if (ts.length == 0 && (f.flags & FF_INDEXEMPTY))
                        addTag("");
                    else
                        eachTag(ts, f.sep, (f.flags & FF_CASESENS) != 0, &addTag);
                }
                break;
            }
        case FtType.text:
            break;
        }
    }
    if (ix.txt !is null)
        textAddDoc(ix, id, o, vals);
    if (blob.length > 4)
    {
        uint total = cast(uint) blob.length;
        auto m = cast(ubyte*) malloc(total);
        assert(m !is null, "out of memory");
        memcpy(m, blob.data.ptr, total);
        *cast(uint*) m = total;
        ix.tagsOf[id] = m;
    }
    blob.release();
}

/// Re-read `key` and bring `ix` in line with it (drop, add, or replace).
private void reindexKey(FtIndex* ix, scope const(char)[] key, RObj* o) @nogc nothrow
{
    {
        immutable old = ix.byKey.take(key, ix.keyOf.p);
        if (old != NOID)
            removeDoc(ix, old);
    }
    if (o is null)
    {
        if (auto lm = ix.legacy.get(key))
        {
            sfree(lm.payload);
            ix.legacy.remove(key);
        }
        return;
    }
    if (ix.onJson)
    {
        if (o.type == ObjType.json)
            addJsonDoc(ix, key, o);
        return;
    }
    if (o.type != ObjType.hash)
        return;
    addDoc(ix, key, o);
}

private RObj* liveObj(Keyspace* ks, scope const(char)[] key) @nogc nothrow
{
    auto o = ks.d.get(key);
    if (o is null || o.expired())
        return null;
    return o;
}

/// Full (re)scan of this shard's db 0 into `ix`.
private void rebuild(FtIndex* ix) @nogc nothrow
{
    clearDocs(ix);
    auto ks = db0();
    foreach (k, ref v; *ks)
    {
        if (!ix.matchesKey(k))
            continue;
        if (v.expired())
            continue;
        if (v.type == ObjType.hash && !ix.onJson)
            addDoc(ix, k, &v);
        else if (v.type == ObjType.json && ix.onJson)
            addJsonDoc(ix, k, &v);
    }
}

// ------------------------------------------------------------------ hooks

/// notify.d: a keyspace event touched `key` in `db` (gate already open).
void ftMarkDirty(int db, scope const(char)[] key) @nogc nothrow @trusted
{
    if (db != 0 || gFtLoading)
        return;
    auto sh = &me();
    if (sh.n == 0 || sh.overflow)
        return;
    auto d = sh.dirty[];
    if (d.length >= 4 && sh.lastOff + 4 <= d.length)
    {
        immutable ll = *cast(uint*)(d.ptr + sh.lastOff);
        if (ll == key.length && sh.lastOff + 4 + ll == d.length
                && memcmp(d.ptr + sh.lastOff + 4, key.ptr, ll) == 0)
            return;
    }
    if (d.length > DIRTY_CAP)
    {
        sh.overflow = true;
        sh.dirty.n = 0;
        return;
    }
    sh.lastOff = d.length;
    uint l = cast(uint) key.length;
    sh.dirty.append((cast(ubyte*)&l)[0 .. 4]);
    sh.dirty.append(cast(const(ubyte)[]) key);
}

/// Reindex everything marked dirty on this shard (after a command).
void ftFlush() nothrow @nogc @trusted
{
    auto sh = &me();
    if (sh.n == 0)
        return;
    if (sh.overflow)
    {
        sh.overflow = false;
        sh.dirty.n = 0;
        foreach (i; 0 .. sh.n)
            rebuild(sh.list[i]);
        return;
    }
    if (sh.dirty.length == 0)
        return;
    auto ks = db0();
    auto d = sh.dirty[];
    size_t p = 0;
    while (p + 4 <= d.length)
    {
        immutable l = *cast(uint*)(d.ptr + p);
        auto key = cast(const(char)[]) d[p + 4 .. p + 4 + l];
        p += 4 + l;
        RObj* o = null;
        bool looked = false;
        foreach (i; 0 .. sh.n)
        {
            auto ix = sh.list[i];
            if (!ix.matchesKey(key))
                continue;
            if (!looked)
            {
                o = liveObj(ks, key);
                looked = true;
            }
            reindexKey(ix, key, o);
        }
    }
    sh.dirty.n = 0;
    sh.lastOff = 0;
}

/// FLUSHDB / FLUSHALL emptied this shard's db 0.
void ftOnClear() @nogc nothrow @trusted
{
    auto sh = &me();
    foreach (i; 0 .. sh.n)
        clearDocs(sh.list[i]);
    sh.dirty.n = 0;
    sh.overflow = false;
}

/// The AOF replay of this shard ended: rebuild every index from the data.
void ftAfterLoad() @nogc nothrow @trusted
{
    auto sh = &me();
    sh.dirty.n = 0;
    sh.overflow = false;
    foreach (i; 0 .. sh.n)
        rebuild(sh.list[i]);
}

/// A raft snapshot is about to replace this shard's state: forget every index
/// (the snapshot's own FT.CREATE lines bring the definitions back).
void ftDropAllLocal() @nogc nothrow @trusted
{
    auto sh = &me();
    while (sh.nal)
        aliasRemoveAt(sh.nal - 1);
    foreach (i; 0 .. sh.ndict)
    {
        sfree(sh.dicts[i].name);
        sh.dicts[i].words.free();
        free(sh.dicts[i].words);
    }
    sh.ndict = 0;
    while (sh.n)
    {
        auto ix = sh.list[sh.n - 1];
        unregisterIndex(ix);
        freeIndex(ix);
    }
}

/// AOF rewrite: the FT.CREATE of every index on this shard, verbatim.
void ftDumpDefs(ref ByteBuffer buf) @nogc nothrow @trusted
{
    auto sh = &me();
    foreach (i; 0 .. sh.n)
    {
        auto ix = sh.list[i];
        buf.append(ix.createCmd);
        if (ix.syn is null)
            continue;
        // FT.SYNUPDATE index group SKIPINITIALSCAN term..., group by group
        auto sy = ix.syn;
        MVec!(const(char)[]) gids;
        scope (exit)
            gids.free();
        foreach (k; 0 .. sy.terms.n)
            foreach (g; sy.groups[k].p[0 .. sy.groups[k].n])
            {
                bool seen;
                foreach (x; gids.p[0 .. gids.n])
                    if (x == g)
                        seen = true;
                if (!seen)
                    gids.put(g);
            }
        foreach (g; gids.p[0 .. gids.n])
        {
            size_t nt = 0;
            foreach (k; 0 .. sy.terms.n)
                foreach (x; sy.groups[k].p[0 .. sy.groups[k].n])
                    if (x == g)
                        nt++;
            buf.append("*");
            appendNum(buf, 4 + nt);
            buf.append("\r\n$12\r\nFT.SYNUPDATE\r\n$");
            appendNum(buf, ix.name.length);
            buf.append("\r\n");
            buf.append(ix.name);
            buf.append("\r\n$");
            appendNum(buf, g.length - 1);
            buf.append("\r\n");
            buf.append(g[1 .. $]);
            buf.append("\r\n$15\r\nSKIPINITIALSCAN\r\n");
            foreach (k; 0 .. sy.terms.n)
                foreach (x; sy.groups[k].p[0 .. sy.groups[k].n])
                    if (x == g)
                    {
                        buf.append("$");
                        appendNum(buf, sy.terms[k].length);
                        buf.append("\r\n");
                        buf.append(sy.terms[k]);
                        buf.append("\r\n");
                    }
        }
    }
    foreach (i; 0 .. sh.ndict)
    {
        // FT.DICTADD dict term...
        auto d = &sh.dicts[i];
        if (d.words.length == 0)
            continue;
        buf.append("*");
        appendNum(buf, 2 + d.words.length);
        buf.append("\r\n$10\r\nFT.DICTADD\r\n$");
        appendNum(buf, d.name.length);
        buf.append("\r\n");
        buf.append(d.name);
        buf.append("\r\n");
        foreach (w, ref _; *d.words)
        {
            buf.append("$");
            appendNum(buf, w.length);
            buf.append("\r\n");
            buf.append(w);
            buf.append("\r\n");
        }
    }
    foreach (i; 0 .. sh.nal)
    {
        // FT.ALIASADD alias index
        buf.append("*3\r\n$11\r\nFT.ALIASADD\r\n$");
        appendNum(buf, sh.al[i].name.length);
        buf.append("\r\n");
        buf.append(sh.al[i].name);
        buf.append("\r\n$");
        appendNum(buf, sh.al[i].ix.name.length);
        buf.append("\r\n");
        buf.append(sh.al[i].ix.name);
        buf.append("\r\n");
    }
}

// ------------------------------------------------------------------ FT.CREATE

private const(char)[][] dupList(const(RVal)[] a) @nogc nothrow @trusted
{
    if (a.length == 0)
        return null;
    auto p = cast(const(char)[]*) calloc(a.length, (const(char)[]).sizeof);
    assert(p !is null, "out of memory");
    foreach (i, ref v; a)
        p[i] = sdup(v.str);
    return p[0 .. a.length];
}

/// The LANGUAGE names redis:8 accepts (case-insensitive).
private bool knownLanguage(scope const(char)[] l) @nogc nothrow
{
    static immutable string[29] langs = [
        "ARABIC", "ARMENIAN", "BASQUE", "CATALAN", "DANISH", "DUTCH", "ENGLISH", "FINNISH",
        "FRENCH", "GERMAN", "GREEK", "HINDI", "HUNGARIAN", "INDONESIAN", "IRISH", "ITALIAN",
        "LITHUANIAN", "NEPALI", "NORWEGIAN", "PORTUGUESE", "ROMANIAN", "RUSSIAN", "SERBIAN",
        "SPANISH", "SWEDISH", "TAMIL", "TURKISH", "YIDDISH", "CHINESE"
    ];
    foreach (x; langs)
        if (eqICKeyword(l, x))
            return true;
    return false;
}

/// FT.CREATE index [ON HASH|JSON] [PREFIX n p...] [FILTER f] [LANGUAGE l]
///   [LANGUAGE_FIELD f] [SCORE s] [SCORE_FIELD f] [PAYLOAD_FIELD f]
///   [MAXTEXTFIELDS] [TEMPORARY secs] [NOOFFSETS] [NOHL] [NOFIELDS] [NOFREQS]
///   [STOPWORDS n w...] [SKIPINITIALSCAN] [INDEXALL ENABLE|DISABLE] SCHEMA field [AS a] TYPE [opts]...
void ftCreate(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    ftCreateEx(args, o, false, null);
}

/// FT.CREATE, or FT.ALTER's rebuilt definition (`alter`: the old index of
/// that name is still registered, nothing is scanned). The new index: *made.
private void ftCreateEx(const(RVal)[] args, ref ByteBuffer o, bool alter, FtIndex** made) @nogc nothrow @trusted
{
    if (args.length < 4)
        return ftArity(o, "FT.CREATE");
    auto name = args[0].str;
    if (!alter && findIndexExact(name) !is null)
        return ftErr(o, "SEARCH_INDEX_EXISTS", "Index already exists");

    bool onJson;
    const(RVal)[] prefixes;
    const(RVal)[] stop;
    bool hasStop;
    const(char)[] filter, lang, langField, scoreField, payloadField, scoreText;
    uint opts;
    long tempSecs;
    size_t i = 1;
    for (;;)
    {
        if (i >= args.length)
            return ftErr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument `",
                    args[$ - 1].str, "`"); // never reached SCHEMA
        auto kw = args[i].str;
        if (eqICKeyword(kw, "SCHEMA"))
        {
            i++;
            break;
        }
        bool need(size_t k)
        {
            return i + k < args.length;
        }

        if (eqICKeyword(kw, "ON") && need(1))
        {
            auto t = args[i + 1].str;
            if (eqICKeyword(t, "HASH"))
                onJson = false;
            else if (eqICKeyword(t, "JSON"))
                onJson = true;
            else
                return ftErr(o, "SEARCH_ADD_ARGS", "Invalid rule type: ", t);
            i += 2;
        }
        else if (eqICKeyword(kw, "PREFIX") && need(1))
        {
            long n;
            if (!parseLong(args[i + 1].str, n) || n < 0 || i + 2 + n > args.length)
                return ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for PREFIX");
            prefixes = args[i + 2 .. i + 2 + cast(size_t) n];
            i += 2 + cast(size_t) n;
        }
        else if (eqICKeyword(kw, "FILTER") && need(1))
        {
            filter = args[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(kw, "LANGUAGE") && need(1))
        {
            lang = args[i + 1].str;
            if (!knownLanguage(lang))
                return ftErr(o, "SEARCH_ADD_ARGS", "Invalid language");
            i += 2;
        }
        else if (eqICKeyword(kw, "LANGUAGE_FIELD") && need(1))
        {
            langField = args[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(kw, "SCORE") && need(1))
        {
            double sc;
            if (!parseDouble(args[i + 1].str, sc) || sc < 0 || sc > 1)
                return ftErr(o, "SEARCH_PARSE_ARGS", "Invalid score");
            scoreText = args[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(kw, "SCORE_FIELD") && need(1))
        {
            scoreField = args[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(kw, "PAYLOAD_FIELD") && need(1))
        {
            payloadField = args[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(kw, "MAXTEXTFIELDS"))
        {
            opts |= IO_MAXTEXTFIELDS;
            i++;
        }
        else if (eqICKeyword(kw, "TEMPORARY") && need(1))
        {
            opts |= IO_TEMPORARY;
            if (!parseLong(args[i + 1].str, tempSecs) || tempSecs < 0)
                return ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for TEMPORARY: Could not convert argument to expected type");
            i += 2;
        }
        else if (eqICKeyword(kw, "NOOFFSETS"))
        {
            opts |= IO_NOOFFSETS;
            i++;
        }
        else if (eqICKeyword(kw, "NOHL"))
        {
            opts |= IO_NOHL;
            i++;
        }
        else if (eqICKeyword(kw, "NOFIELDS"))
        {
            opts |= IO_NOFIELDS;
            i++;
        }
        else if (eqICKeyword(kw, "NOFREQS"))
        {
            opts |= IO_NOFREQS;
            i++;
        }
        else if (eqICKeyword(kw, "SKIPINITIALSCAN"))
        {
            opts |= IO_SKIPSCAN;
            i++;
        }
        else if (eqICKeyword(kw, "INDEXALL"))
        {
            if (!need(1))
                return ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for INDEXALL: Expected an argument, but none provided");
            immutable all = eqICKeyword(args[i + 1].str, "ENABLE");
            if (!all && !eqICKeyword(args[i + 1].str, "DISABLE"))
                return ftErr(o, "SEARCH_ADD_ARGS", "Invalid argument for `INDEXALL`, use ENABLE/DISABLE");
            opts = all ? opts | IO_INDEXALL : opts & ~IO_INDEXALL;
            i += 2;
        }
        else if (eqICKeyword(kw, "STOPWORDS") && need(1))
        {
            long n;
            if (!parseLong(args[i + 1].str, n) || n < 0 || i + 2 + n > args.length)
                return ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for STOPWORDS");
            stop = args[i + 2 .. i + 2 + cast(size_t) n];
            hasStop = true;
            i += 2 + cast(size_t) n;
        }
        else
            return ftErr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument `", kw, "`");
    }
    if ((opts & IO_MAXTEXTFIELDS) && (opts & IO_NOFIELDS))
        return ftErr(o, "SEARCH_QUERY_BAD", "MAXTEXTFIELDS cannot be used with NOFIELDS");
    if (i >= args.length)
        return ftArity(o, "FT.CREATE");

    // ---- schema: validate everything before building anything
    FtField[256] tmp = void;
    size_t nf = 0;
    // VECTOR definitions under validation (heap: the stack is a fiber's)
    auto vtmp = cast(VecDef*) calloc(256, VecDef.sizeof);
    assert(vtmp !is null, "out of memory");
    scope (exit)
        free(vtmp);
    while (i < args.length)
    {
        const(char)[] ident = args[i].str;
        const(char)[] attr = ident;
        i++;
        if (i < args.length && eqICKeyword(args[i].str, "AS"))
        {
            if (i + 1 >= args.length)
                return ftErr(o, "SEARCH_PARSE_ARGS", "Field `", ident, "` does not have a type");
            attr = args[i + 1].str;
            i += 2;
        }
        if (i >= args.length)
            return ftErr(o, "SEARCH_PARSE_ARGS", "Field `", ident, "` does not have a type");
        auto ty = args[i].str;
        i++;
        FtField f;
        f.ident = ident;
        f.attr = attr;
        if (eqICKeyword(ty, "TAG"))
            f.type = FtType.tag;
        else if (eqICKeyword(ty, "NUMERIC"))
            f.type = FtType.numeric;
        else if (eqICKeyword(ty, "VECTOR"))
        {
            f.type = FtType.vector;
            if (nf < 256)
            {
                auto vd = &vtmp[nf];
                *vd = VecDef.init;
                if (!parseVectorDef(args, i, *vd, o))
                    return;
                f.vec = vd;
            }
        }
        else if (eqICKeyword(ty, "TEXT"))
            f.type = FtType.text;
        else if (eqICKeyword(ty, "GEO"))
            f.type = FtType.geo;
        else if (eqICKeyword(ty, "GEOSHAPE"))
        {
            f.type = FtType.geoshape;
            if (i < args.length && eqICKeyword(args[i].str, "FLAT"))
            {
                f.flat = true;
                i++;
            }
            else if (i < args.length && eqICKeyword(args[i].str, "SPHERICAL"))
                i++;
        }
        else
            return ftErr(o, "SEARCH_PARSE_ARGS", "Invalid field type for field `", ident, "`");
        if (onJson)
            f.sep = 0;
        // field options, in redis:8's two phases: the type's own options,
        // INDEXEMPTY and INDEXMISSING first (any order), then SORTABLE [UNF]
        // and NOINDEX — once the second phase begins, a first-phase word
        // starts the next field
        bool phaseB, afterSortable;
        while (i < args.length)
        {
            auto op = args[i].str;
            if (f.type == FtType.vector)
            {
                // a VECTOR takes only INDEXMISSING (once); anything else is the next field
                if (!eqICKeyword(op, "INDEXMISSING") || (f.flags & FF_INDEXMISSING))
                    break;
                f.flags |= FF_INDEXMISSING;
                i++;
                continue;
            }
            immutable wasSort = afterSortable;
            afterSortable = false;
            if (eqICKeyword(op, "SORTABLE"))
            {
                f.flags |= FF_SORTABLE;
                if (f.type == FtType.numeric || onJson) // (ON JSON: every sortable is UNF)
                    f.flags |= FF_UNF;
                phaseB = afterSortable = true;
                i++;
                continue;
            }
            if (eqICKeyword(op, "UNF"))
            {
                if (!wasSort)
                    break;
                f.flags |= FF_UNF;
                i++;
                continue;
            }
            if (eqICKeyword(op, "NOINDEX"))
            {
                f.flags |= FF_NOINDEX;
                phaseB = true;
                i++;
                continue;
            }
            if (phaseB)
                break;
            if (eqICKeyword(op, "INDEXEMPTY") && (f.type == FtType.tag || f.type == FtType.text))
            {
                f.flags |= FF_INDEXEMPTY;
                i++;
            }
            else if (eqICKeyword(op, "INDEXMISSING"))
            {
                f.flags |= FF_INDEXMISSING;
                i++;
            }
            else if (f.type == FtType.tag && eqICKeyword(op, "CASESENSITIVE"))
            {
                f.flags |= FF_CASESENS;
                i++;
            }
            else if (f.type == FtType.text && eqICKeyword(op, "WEIGHT"))
            {
                double w;
                if (i + 1 >= args.length)
                    return ftErr(o, "SEARCH_PARSE_ARGS",
                            "Bad arguments for weight: Expected an argument, but none provided");
                if (!parseDouble(args[i + 1].str, w))
                    return ftErr(o, "SEARCH_PARSE_ARGS",
                            "Bad arguments for weight: Could not convert argument to expected type");
                f.weight = w;
                f.weightText = args[i + 1].str;
                i += 2;
            }
            else if (f.type == FtType.text && eqICKeyword(op, "NOSTEM"))
            {
                f.flags |= FF_NOSTEM;
                i++;
            }
            else if (f.type == FtType.text && eqICKeyword(op, "PHONETIC"))
            {
                auto m = i + 1 < args.length ? args[i + 1].str : null;
                if (m.length != 5 || m[2] != ':' || !eqICKeyword(m[0 .. 2], "DM")
                        || !(eqICKeyword(m[3 .. 5], "EN") || eqICKeyword(m[3 .. 5], "FR")
                            || eqICKeyword(m[3 .. 5], "PT") || eqICKeyword(m[3 .. 5], "ES")))
                    return ftErr(o, "SEARCH_QUERY_BAD", "Matcher Format: <2 chars algorithm>:<2 chars language>. Support algorithms: double metaphone (dm). Supported languages: English (en), French (fr), Portuguese (pt) and Spanish (es)");
                f.flags |= FF_PHONETIC;
                i += 2;
            }
            else if ((f.type == FtType.tag || f.type == FtType.text) && eqICKeyword(op, "WITHSUFFIXTRIE"))
            {
                f.flags |= FF_SUFFIXTRIE;
                i++;
            }
            else if (f.type == FtType.tag && eqICKeyword(op, "SEPARATOR"))
            {
                if (i + 1 >= args.length)
                    return ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for SEPARATOR");
                auto sv = args[i + 1].str;
                if (sv.length != 1)
                    return ftErr(o, "SEARCH_PARSE_ARGS",
                            "Tag separator must be a single character. Got `%s`", sv);
                f.sep = sv[0];
                i += 2;
            }
            else
                break; // the next field's name
        }
        if ((f.flags & FF_NOINDEX) && (f.flags & FF_INDEXMISSING))
            return ftErr(o, "SEARCH_PARSE_ARGS", "'Field cannot be defined with both `NOINDEX` and `INDEXMISSING` `",
                    ident, "` '");
        foreach (k; 0 .. nf)
            if (tmp[k].attr == f.attr)
                return ftErr(o, "SEARCH_QUERY_BAD", "Duplicate field in schema - ", f.attr);
        if (nf == tmp.length)
            return ftErr(o, "SEARCH_LIMIT", "Schema is limited to 256 fields");
        tmp[nf++] = f;
    }
    {
        size_t nt = 0;
        foreach (k; 0 .. nf)
            if (tmp[k].type == FtType.text)
                nt++;
        if (nt > 32)
            return ftErr(o, "ERR", "dreads: more than 32 TEXT fields are not supported yet");
    }

    // ---- build
    auto ix = cast(FtIndex*) calloc(1, FtIndex.sizeof);
    assert(ix !is null, "out of memory");
    ix.name = sdup(name);
    ix.onJson = onJson;
    if (prefixes.length)
        ix.prefixes = dupList(prefixes);
    else
    {
        auto p = cast(const(char)[]*) calloc(1, (const(char)[]).sizeof);
        p[0] = "";
        ix.prefixes = p[0 .. 1];
    }
    ix.filter = sdup(filter);
    {
        import dreads.ftstem : parseLang, langNames, Lang;

        Lang l;
        if (lang.length && parseLang(lang, l))
            ix.langId = l;
        // (FT.INFO names it in lowercase, and only when it is not english)
        ix.lang = ix.langId == Lang.english ? null : sdup(langNames[ix.langId]);
    }
    ix.langField = sdup(langField);
    ix.scoreField = sdup(scoreField);
    ix.payloadField = sdup(payloadField);
    ix.scoreText = sdup(scoreText);
    ix.opts = opts;
    ix.tempSecs = tempSecs;
    ix.lastUse = monoSecs();
    ix.customStop = hasStop;
    ix.stopwords = dupList(stop);
    foreach (ref w; ix.stopwords)
    {
        // matched against lowercased words: keep them lowercase
        import dreads.fttext : lowerUtf8;

        auto lb = cast(char*) malloc(w.length * 2 + 4);
        assert(lb !is null, "out of memory");
        auto lw = lowerUtf8(w, lb[0 .. w.length * 2 + 4]);
        auto nw = sdup(lw);
        free(lb);
        sfree(w);
        w = nw;
    }
    auto fl = cast(FtField*) calloc(nf, FtField.sizeof);
    assert(fl !is null, "out of memory");
    uint ntext = 0;
    foreach (k; 0 .. nf)
    {
        fl[k] = tmp[k];
        fl[k].ident = sdup(tmp[k].ident);
        fl[k].attr = sdup(tmp[k].attr);
        if (fl[k].type == FtType.tag)
            fl[k].tags = cast(HashMap!(Posting)*) calloc(1, HashMap!(Posting).sizeof);
        else if (fl[k].type == FtType.numeric)
            fl[k].nums = cast(MVec!double*) calloc(1, MVec!double.sizeof);
        else if (fl[k].type == FtType.geo)
            fl[k].geo = cast(MVec!double*) calloc(1, MVec!double.sizeof);
        else if (fl[k].type == FtType.geoshape)
        {
            import dreads.ftgeo : GShape;

            fl[k].shapes = cast(MVec!(GShape*)*) calloc(1, (MVec!(GShape*)).sizeof);
        }
        else if (fl[k].type == FtType.vector)
        {
            auto vd = cast(VecDef*) calloc(1, VecDef.sizeof);
            assert(vd !is null, "out of memory");
            *vd = *tmp[k].vec;
            vd.reset();
            fl[k].vec = vd;
        }
        fl[k].lastErr = null;
        fl[k].lastErrKey = null;
        fl[k].weightText = sdup(tmp[k].weightText);
        if (fl[k].type == FtType.text)
        {
            if (ix.txt is null)
            {
                ix.txt = cast(TextIx*) calloc(1, TextIx.sizeof);
                assert(ix.txt !is null, "out of memory");
                *ix.txt = TextIx.init;
            }
            fl[k].tbit = 1u << ntext;
            ix.textMaskAll |= fl[k].tbit;
            ntext++;
        }
    }
    ix.fields = fl[0 .. nf];
    {
        // the verbatim command, for the AOF rewrite
        ByteBuffer cb;
        cb.append("*");
        appendNum(cb, args.length + 1);
        cb.append("\r\n$9\r\nFT.CREATE\r\n");
        foreach (ref a; args)
        {
            cb.append("$");
            appendNum(cb, a.str.length);
            cb.append("\r\n");
            cb.append(a.str);
            cb.append("\r\n");
        }
        ix.createCmd = sdup(cast(const(char)[]) cb.data);
        cb.release();
    }
    if (ix.filter.length)
    {
        // the FILTER must parse (redis:8 refuses the FT.CREATE)
        import dreads.ftagg : ftFilterCheck;

        ByteBuffer eb;
        scope (exit)
            eb.release();
        if (!ftFilterCheck(ix, ix.filter, eb))
        {
            freeIndex(ix);
            o.append(eb.data);
            return;
        }
    }
    registerIndex(ix);
    if (made !is null)
        *made = ix;
    if (!alter && !gFtLoading && !(opts & IO_SKIPSCAN))
        rebuild(ix);
    repSimple(o, "OK");
}

// ------------------------------------------------------------------ FT.ALTER / aliases

/// FT.ALTER index [SKIPINITIALSCAN] SCHEMA ADD field options ... — the index
/// is rebuilt from its FT.CREATE plus the new fields (redis:8 rescans every
/// document: new ids); SKIPINITIALSCAN keeps the documents with what they
/// had (the new fields fill as documents change).
void ftAlter(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.resp : parseValue, ParseStatus;

    if (args.length < 5)
        return ftArity(o, "FT.ALTER");
    auto old = findIndex(args[0].str);
    if (old is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    size_t i = 1;
    bool skip;
    if (eqICKeyword(args[i].str, "SKIPINITIALSCAN"))
    {
        skip = true;
        i++;
    }
    if (!eqICKeyword(args[i].str, "SCHEMA"))
    {
        o.append("-ALTER must be followed by SCHEMA\r\n");
        return;
    }
    if (i + 1 >= args.length || !eqICKeyword(args[i + 1].str, "ADD"))
    {
        o.append("-Unknown action passed to ALTER SCHEMA\r\n");
        return;
    }
    auto add = args[i + 2 .. $];
    if (add.length == 0)
        return ftArity(o, "FT.ALTER");
    // the definition as it was, plus the new fields
    Arena ar;
    RVal cv;
    size_t p = 0;
    if (parseValue(cast(const(ubyte)[]) old.createCmd, p, ar, cv) != ParseStatus.ok || cv.type != RType.Array
            || cv.arr.length < 2)
        return ftErr(o, "SEARCH_QUERY_BAD", "Index definition is unreadable");
    auto na = ar.allocArray!RVal(cv.arr.length - 1 + add.length);
    foreach (k, ref x; cv.arr[1 .. $])
        na[k] = x;
    foreach (k, ref x; add)
        na[cv.arr.length - 1 + k] = x;
    FtIndex* nx;
    ByteBuffer eb;
    scope (exit)
        eb.release();
    ftCreateEx(na, eb, true, &nx);
    if (nx is null)
    {
        o.append(eb.data);
        return;
    }
    // the synonyms carry over
    nx.syn = old.syn;
    old.syn = null;
    // the new index takes the old one's place (FT._LIST order, aliases)
    {
        import core.atomic : atomicOp;

        auto sh = &me();
        foreach (k; 0 .. sh.n)
            if (sh.list[k] is old)
                sh.list[k] = nx;
        sh.n--; // (registerIndex appended nx last)
        atomicOp!"-="(gFtIndexCount, 1);
        syncGate();
        foreach (k; 0 .. sh.nal)
            if (sh.al[k].ix is old)
                sh.al[k].ix = nx;
    }
    if (!gFtLoading)
    {
        if (!skip)
            rebuild(nx);
        else
        {
            // the documents the index had, with the fields it had
            auto all = nx.fields;
            nx.fields = all[0 .. old.fields.length];
            auto k0 = db0();
            foreach (id; 0 .. old.keyOf.n)
            {
                auto key = old.keyOf[id];
                if (key.ptr is null)
                    continue;
                if (auto obj = liveObj(k0, key))
                    reindexKey(nx, key, obj);
            }
            nx.fields = all;
        }
    }
    {
        import dreads.ftagg : ftDropCursors;

        ftDropCursors(old.name);
    }
    freeIndex(old);
    repSimple(o, "OK");
}

/// FT.ALIASADD alias index / FT.ALIASUPDATE alias index (`update`: an alias
/// of another index moves).
void ftAliasAdd(const(RVal)[] args, ref ByteBuffer o, bool update) @nogc nothrow @trusted
{
    if (args.length != 2)
        return ftArity(o, update ? "FT.ALIASUPDATE" : "FT.ALIASADD");
    auto ix = findIndexExact(args[1].str);
    if (ix is null)
    {
        if (aliasAt(args[1].str) >= 0)
            return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Unknown index name (or name is an alias itself)");
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[1].str);
    }
    if (findIndexExact(args[0].str) !is null)
        return ftErr(o, "SEARCH_ALIAS_CONFLICT", "Alias conflicts with an existing index name");
    auto sh = &me();
    immutable at = aliasAt(args[0].str);
    if (at >= 0)
    {
        if (!update)
            return ftErr(o, "SEARCH_INDEX_EXISTS", "Alias already exists");
        aliasRemoveAt(cast(size_t) at); // (it moves: listed again last)
    }
    if (sh.nal == sh.alcap)
    {
        immutable nc = sh.alcap ? sh.alcap * 2 : 4;
        auto nl = cast(FtAlias*) realloc(sh.al, nc * FtAlias.sizeof);
        assert(nl !is null, "out of memory");
        sh.al = nl;
        sh.alcap = nc;
    }
    sh.al[sh.nal++] = FtAlias(sdup(args[0].str), ix);
    repSimple(o, "OK");
}

/// FT.TAGVALS index field — a TAG field's distinct values, sorted.
void ftTagVals(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length != 2)
        return ftArity(o, "FT.TAGVALS");
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    immutable fi = ix.fieldByAttr(args[1].str);
    if (fi < 0)
        return ftErr(o, "SEARCH_ATTR_BAD", "No such field");
    auto f = &ix.fields[fi];
    if (f.type != FtType.tag)
        return ftErr(o, "SEARCH_ATTR_BAD", "Not a tag field");
    MVec!(const(char)[]) vals;
    scope (exit)
        vals.free();
    if (f.tags !is null)
        foreach (k, ref p; *f.tags)
            if (p.ids.n)
                vals.put(k);
    sortStrings(vals.p[0 .. vals.n]);
    if (gRespProto >= 3)
        repSetHeader(o, vals.n);
    else
        repArrayHeader(o, vals.n);
    foreach (v; vals.p[0 .. vals.n])
        repBulk(o, v);
}

private void sortStrings(const(char)[][] a) @nogc nothrow @trusted
{
    import std.algorithm.sorting : sort;

    sort!((x, y) {
        immutable m = x.length < y.length ? x.length : y.length;
        immutable c = m ? memcmp(x.ptr, y.ptr, m) : 0;
        return c != 0 ? c < 0 : x.length < y.length;
    })(a);
}

private FtDict* findDict(scope const(char)[] name, bool create) @nogc nothrow @trusted
{
    auto sh = &me();
    foreach (i; 0 .. sh.ndict)
        if (sh.dicts[i].name == name)
            return &sh.dicts[i];
    if (!create)
        return null;
    if (sh.ndict == sh.dictcap)
    {
        immutable nc = sh.dictcap ? sh.dictcap * 2 : 4;
        auto nl = cast(FtDict*) realloc(sh.dicts, nc * FtDict.sizeof);
        assert(nl !is null, "out of memory");
        sh.dicts = nl;
        sh.dictcap = nc;
    }
    auto d = &sh.dicts[sh.ndict++];
    d.name = sdup(name);
    d.words = cast(HashMap!bool*) calloc(1, (HashMap!bool).sizeof);
    assert(d.words !is null, "out of memory");
    return d;
}

/// FT.DICTADD dict term... / FT.DICTDEL dict term... — how many changed.
void ftDictAddDel(const(RVal)[] args, ref ByteBuffer o, bool del) @nogc nothrow @trusted
{
    if (args.length < 2)
        return ftArity(o, del ? "FT.DICTDEL" : "FT.DICTADD");
    auto d = findDict(args[0].str, !del);
    long n = 0;
    if (d !is null)
        foreach (ref t; args[1 .. $])
        {
            if (del)
            {
                if (d.words.get(t.str) !is null)
                {
                    d.words.remove(t.str);
                    n++;
                }
            }
            else
            {
                bool existed;
                *d.words.upsert(t.str, existed) = true;
                if (!existed)
                    n++;
            }
        }
    repInt(o, n);
}

/// FT.DICTDUMP dict — its terms, sorted.
void ftDictDump(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length != 1)
        return ftArity(o, "FT.DICTDUMP");
    MVec!(const(char)[]) vals;
    scope (exit)
        vals.free();
    if (auto d = findDict(args[0].str, false))
        foreach (w, ref _; *d.words)
            vals.put(w);
    sortStrings(vals.p[0 .. vals.n]);
    if (gRespProto >= 3)
        repSetHeader(o, vals.n);
    else
        repArrayHeader(o, vals.n);
    foreach (v; vals.p[0 .. vals.n])
        repBulk(o, v);
}

/// FT.SYNUPDATE index group [SKIPINITIALSCAN] term... — the terms join the
/// group (lowercased); the index is rescanned unless SKIPINITIALSCAN.
void ftSynUpdate(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.fttext : lowerUtf8;

    if (args.length < 3)
        return ftArity(o, "FT.SYNUPDATE");
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    size_t i = 2;
    bool skip;
    if (eqICKeyword(args[i].str, "SKIPINITIALSCAN"))
    {
        skip = true;
        i++;
    }
    if (i >= args.length)
        return ftArity(o, "FT.SYNUPDATE");
    if (ix.syn is null)
    {
        ix.syn = cast(FtSyn*) calloc(1, FtSyn.sizeof);
        assert(ix.syn !is null, "out of memory");
    }
    auto sy = ix.syn;
    char[300] gb = void;
    if (args[1].str.length + 1 > gb.length)
        return ftErr(o, "SEARCH_QUERY_BAD", "Group id too long");
    gb[0] = '~';
    gb[1 .. args[1].str.length + 1] = args[1].str[];
    auto gtok = gb[0 .. args[1].str.length + 1];
    foreach (ref t; args[i .. $])
    {
        auto lb = cast(char*) malloc(t.str.length * 2 + 8);
        assert(lb !is null, "out of memory");
        scope (exit)
            free(lb);
        auto lw = lowerUtf8(t.str, lb[0 .. t.str.length * 2 + 8]);
        bool existed;
        auto slot = sy.byTerm.upsert(lw, existed);
        if (!existed)
        {
            *slot = cast(uint) sy.terms.n;
            sy.terms.put(sdup(lw));
            auto g = cast(MVec!(const(char)[])*) calloc(1, (MVec!(const(char)[])).sizeof);
            assert(g !is null, "out of memory");
            sy.groups.put(g);
        }
        auto g = sy.groups[*slot];
        bool has;
        foreach (x; g.p[0 .. g.n])
            if (x == gtok)
                has = true;
        if (!has)
            g.put(sdup(gtok));
    }
    if (!skip && !gFtLoading)
        rebuild(ix);
    repSimple(o, "OK");
}

/// FT.SYNDUMP index — every term with its groups.
void ftSynDump(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length != 1)
        return ftArity(o, "FT.SYNDUMP");
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    auto sy = ix.syn;
    immutable n = sy is null ? 0 : sy.terms.n;
    if (gRespProto >= 3)
        repMapHeader(o, n);
    else
        repArrayHeader(o, 2 * n);
    foreach (k; 0 .. n)
    {
        repBulk(o, sy.terms[k]);
        auto g = sy.groups[k];
        repArrayHeader(o, g.n);
        foreach (x; g.p[0 .. g.n])
            repBulk(o, x[1 .. $]);
    }
}

/// FT.SPELLCHECK index query [DISTANCE d] [TERMS INCLUDE|EXCLUDE dict]...
/// [DIALECT d] — every query word the index does not hold (and no EXCLUDE
/// dictionary has), with the index terms (and INCLUDE dictionary terms)
/// within d edits: score = the term's document count / the index's (an
/// included-only term 0), best first.
/// `partial`: one shard's part (*(1 + n) :docs then per word *[word, exists,
/// *[term, df]...]) for ftSpellMerge.
void ftSpellCheck(const(RVal)[] args, ref ByteBuffer o, ref Arena ar, bool partial) @nogc nothrow @trusted
{
    import dreads.dtoa : fmtRedisDouble;

    if (args.length < 2)
        return ftArity(o, "FT.SPELLCHECK");
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    {
        import dreads.notify : ftTakePendingKeys;

        ftTakePendingKeys();
        ftFlush();
    }
    int dist = 1;
    SearchOpts so;
    so.dialect = gFtDefaultDialect;
    MVec!(FtDict*) inc, exc;
    scope (exit)
    {
        inc.free();
        exc.free();
    }
    for (size_t i = 2; i < args.length;)
    {
        auto kw = args[i].str;
        if (eqICKeyword(kw, "DISTANCE"))
        {
            long d;
            if (i + 1 >= args.length || !parseLong(args[i + 1].str, d) || d < 1 || d > 4)
            {
                o.append("-bad distance given, distance must be a natural number between 1 to 4\r\n");
                return;
            }
            dist = cast(int) d;
            i += 2;
        }
        else if (eqICKeyword(kw, "TERMS"))
        {
            if (i + 2 >= args.length || !(eqICKeyword(args[i + 1].str, "INCLUDE")
                    || eqICKeyword(args[i + 1].str, "EXCLUDE")))
            {
                o.append("-bad format, exclude/include operation was not given\r\n");
                return;
            }
            auto d = findDict(args[i + 2].str, false);
            if (d is null)
            {
                o.append("-Dict does not exist: ");
                appendSanitized(o, args[i + 2].str);
                o.append("\r\n");
                return;
            }
            (eqICKeyword(args[i + 1].str, "INCLUDE") ? inc : exc).put(d);
            i += 3;
        }
        else if (eqICKeyword(kw, "DIALECT") && i + 1 < args.length)
        {
            long d;
            if (!parseLong(args[i + 1].str, d) || d < 1 || d > 4)
                return ftErr(o, "SEARCH_PARSE_ARGS", "DIALECT requires a non negative integer >=1 and <= 4");
            so.dialect = cast(int) d;
            i += 2;
        }
        else
            return ftErr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument `", kw, "`");
    }
    // the query's words, as written (stopwords too, no expansion)
    so.nostopwords = true;
    so.verbatim = true;
    QParser qp;
    QNode* root;
    KnnSpec knn;
    bool hasKnn;
    buildQuery(ix, so, args[1].str, ar, qp, root, knn, hasKnn, true);
    if (qp.failed)
    {
        o.append("-");
        if (qp.errCode.length)
        {
            o.append(qp.errCode);
            o.append(" ");
        }
        foreach (ch; qp.emsg[0 .. qp.elen])
            o.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
        o.append("\r\n");
        return;
    }
    MVec!(const(char)[]) words;
    scope (exit)
        words.free();
    void walk(QNode* n)
    {
        if (n is null)
            return;
        switch (n.kind)
        {
        case QK.term:
            words.put(n.s);
            return;
        case QK.tag:
            foreach (ref t; n.tags)
                if (t.mode == TagMode.exact)
                    words.put(t.s);
            return;
        case QK.prefix, QK.suffix, QK.infix, QK.fuzzy:
            return;
        default:
            foreach (k; n.kids)
                walk(k);
            walk(n.a);
            walk(n.b);
        }
    }

    walk(root);
    bool inDicts(ref MVec!(FtDict*) ds, scope const(char)[] w)
    {
        foreach (d; ds.p[0 .. ds.n])
            if (d.words.get(w) !is null)
                return true;
        return false;
    }

    auto tx = ix.txt;
    long dfOf(scope const(char)[] t)
    {
        if (tx is null)
            return 0;
        if (auto id = tx.dict.get(t))
            return tx.posts[*id].live;
        return 0;
    }

    struct Sug
    {
        const(char)[] t;
        long df;
    }

    MVec!Sug sugs;
    scope (exit)
        sugs.free();
    // per word: [start, end) in sugs, and whether the index holds it
    MVec!size_t from, to;
    MVec!bool exists, skipped;
    scope (exit)
    {
        from.free();
        to.free();
        exists.free();
        skipped.free();
    }
    foreach (w; words.p[0 .. words.n])
    {
        from.put(sugs.n);
        immutable sk = inDicts(exc, w);
        skipped.put(sk);
        exists.put(dfOf(w) > 0);
        if (!sk && !(dfOf(w) > 0))
        {
            if (tx !is null)
                foreach (t, ref tid; tx.dict)
                {
                    if (t.length == 0 || t[0] == '+' || t[0] == '~' || t == w)
                        continue;
                    immutable df = tx.posts[tid].live;
                    if (df > 0 && levWithin(w, t, dist))
                        sugs.put(Sug(t, df));
                }
            foreach (d; inc.p[0 .. inc.n])
                foreach (t, ref _; *d.words)
                {
                    if (!levWithin(w, t, dist))
                        continue;
                    bool dup;
                    foreach (ref x; sugs.p[from[from.n - 1] .. sugs.n])
                        if (x.t == t)
                            dup = true;
                    if (!dup)
                        sugs.put(Sug(t, dfOf(t)));
                }
        }
        to.put(sugs.n);
    }
    if (partial)
    {
        repArrayHeader(o, 1 + words.n);
        repInt(o, cast(long) ix.numDocs);
        foreach (k, w; words.p[0 .. words.n])
        {
            repArrayHeader(o, 3);
            repBulk(o, w);
            repInt(o, skipped[k] ? 2 : exists[k] ? 1 : 0);
            repArrayHeader(o, 2 * (to[k] - from[k]));
            foreach (ref x; sugs.p[from[k] .. to[k]])
            {
                repBulk(o, x.t);
                repInt(o, x.df);
            }
        }
        return;
    }
    SpellWord[] sw = ar.allocArray!SpellWord(words.n + 1)[0 .. words.n];
    foreach (k, w; words.p[0 .. words.n])
    {
        sw[k].word = w;
        sw[k].state = skipped[k] ? 2 : exists[k] ? 1 : 0;
        auto ss = ar.allocArray!SpellSug(to[k] - from[k] + 1)[0 .. to[k] - from[k]];
        foreach (j, ref x; sugs.p[from[k] .. to[k]])
            ss[j] = SpellSug(x.t, x.df);
        sw[k].sugs = ss;
    }
    spellReply(o, sw, cast(double) ix.numDocs);
}

/// One query word of FT.SPELLCHECK (local or merged across shards).
package struct SpellWord
{
    const(char)[] word;
    int state; // 0 misspelled, 1 the index holds it, 2 excluded
    SpellSug[] sugs;
}

package struct SpellSug
{
    const(char)[] t;
    long df;
}

private void spellReply(ref ByteBuffer o, SpellWord[] sw, double nDocs) @nogc nothrow @trusted
{
    import dreads.dtoa : fmtRedisDouble;
    import std.algorithm.sorting : sort;

    size_t n = 0;
    foreach (ref w; sw)
        if (w.state == 0)
            n++;
    immutable r3 = gRespProto >= 3;
    if (r3)
    {
        repMapHeader(o, 1);
        repSimple(o, "results");
        repMapHeader(o, n);
    }
    else
        repArrayHeader(o, n);
    foreach (ref w; sw)
    {
        if (w.state != 0)
            continue;
        sort!((a, b) {
            if (a.df != b.df)
                return a.df > b.df;
            immutable m = a.t.length < b.t.length ? a.t.length : b.t.length;
            immutable c = m ? memcmp(a.t.ptr, b.t.ptr, m) : 0;
            return c != 0 ? c < 0 : a.t.length < b.t.length;
        })(w.sugs);
        if (r3)
            repBulk(o, w.word);
        else
        {
            repArrayHeader(o, 3);
            repSimple(o, "TERM");
            repBulk(o, w.word);
        }
        repArrayHeader(o, w.sugs.length);
        foreach (ref x; w.sugs)
        {
            char[48] b = void;
            immutable sc = nDocs > 0 ? cast(double) x.df / nDocs : 0.0;
            if (r3)
            {
                repMapHeader(o, 1);
                repBulk(o, x.t);
                o.append(",");
                o.append(fmtRedisDouble(b, sc));
                o.append("\r\n");
            }
            else
            {
                repArrayHeader(o, 2);
                repBulk(o, fmtRedisDouble(b, sc));
                repBulk(o, x.t);
            }
        }
    }
}

/// The router: every shard's FT.SPELLCHECK part — a word the index holds on
/// any shard is not misspelled; counts summed.
void ftSpellMerge(scope const(ubyte)[][] replies, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.resp : parseValue, ParseStatus;

    foreach (r; replies)
        if (r.length && r[0] == '-')
        {
            o.append(r);
            return;
        }
    Arena ar;
    double nDocs = 0;
    SpellWord[] sw;
    foreach (ri, r; replies)
    {
        RVal v;
        size_t p = 0;
        if (parseValue(r, p, ar, v) != ParseStatus.ok || v.type != RType.Array || v.arr.length < 1)
            continue;
        nDocs += v.arr[0].integer;
        auto ws = v.arr[1 .. $];
        if (sw is null)
        {
            sw = ar.allocArray!SpellWord(ws.length + 1)[0 .. ws.length];
            foreach (k, ref w; ws)
            {
                sw[k] = SpellWord.init;
                sw[k].word = w.arr[0].str;
            }
        }
        foreach (k, ref w; ws)
        {
            if (k >= sw.length || w.arr.length < 3)
                continue;
            immutable st = cast(int) w.arr[1].integer;
            if (st > sw[k].state)
                sw[k].state = st;
            auto ps = w.arr[2].arr;
            for (size_t j = 0; j + 1 < ps.length; j += 2)
            {
                bool found;
                foreach (ref x; sw[k].sugs)
                    if (x.t == ps[j].str)
                    {
                        x.df += ps[j + 1].integer;
                        found = true;
                    }
                if (!found)
                {
                    auto ns = ar.allocArray!SpellSug(sw[k].sugs.length + 2)[0 .. sw[k].sugs.length + 1];
                    ns[0 .. $ - 1] = sw[k].sugs[];
                    ns[$ - 1] = SpellSug(ps[j].str, ps[j + 1].integer);
                    sw[k].sugs = ns;
                }
            }
        }
    }
    spellReply(o, sw, nDocs);
}

// ------------------------------------------------------------------ FT.PROFILE

/// FT.PROFILE index SEARCH|AGGREGATE|HYBRID [LIMITED] QUERY query args... —
/// the inner command's reply plus a profile of redis:8's shape: the query's
/// iterator tree (from this shard's index) and the result processors, with
/// dreads' own timings. ftProfileInner checks the arguments and lays out the
/// inner command (args[0] = its name); the caller runs it.
bool ftProfileInner(const(RVal)[] args, ref Arena ar, ref ByteBuffer o, out RVal[] inner) @nogc nothrow @trusted
{
    if (args.length < 4)
    {
        ftArity(o, "FT.PROFILE");
        return false;
    }
    if (findIndex(args[0].str) is null)
    {
        ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
        return false;
    }
    auto kind = args[1].str;
    string cmd;
    if (eqICKeyword(kind, "SEARCH"))
        cmd = "FT.SEARCH";
    else if (eqICKeyword(kind, "AGGREGATE"))
        cmd = "FT.AGGREGATE";
    else if (eqICKeyword(kind, "HYBRID"))
        cmd = "FT.HYBRID";
    else
    {
        o.append("-No `SEARCH`, `AGGREGATE`, or `HYBRID` provided\r\n");
        return false;
    }
    size_t i = 2;
    if (eqICKeyword(args[i].str, "LIMITED"))
        i++;
    if (i >= args.length || !eqICKeyword(args[i].str, "QUERY"))
    {
        o.append("-The QUERY keyword is expected\r\n");
        return false;
    }
    auto rest = args[i + 1 .. $];
    if (rest.length == 0)
    {
        o.append("-SEARCH_PARSE_ARGS No query string provided\r\n");
        return false;
    }
    inner = ar.allocArray!RVal(2 + rest.length);
    inner[0] = RVal.init;
    inner[0].type = RType.BulkString;
    inner[0].str = cmd;
    inner[1] = args[0];
    foreach (k, ref x; rest)
        inner[2 + k] = x;
    return true;
}

/// Wrap the inner reply `res` (run in `ms` milliseconds) with the profile.
void ftProfileWrap(const(RVal)[] args, scope const(ubyte)[] res, double ms, ref ByteBuffer o, ref Arena ar) @nogc nothrow @trusted
{
    import dreads.dtoa : fmtRedisDouble;

    if (res.length && res[0] == '-')
    {
        o.append(res);
        return;
    }
    auto ix = findIndex(args[0].str);
    immutable search = eqICKeyword(args[1].str, "SEARCH");
    size_t qi = 2;
    if (eqICKeyword(args[qi].str, "LIMITED"))
        qi++;
    auto q = args[qi + 1].str;
    immutable r3 = gRespProto >= 3;
    // the result count and the query's options, for the processors
    long total = 0;
    bool nocontent, sorted;
    foreach (ref x; args[qi + 2 .. $])
    {
        if (eqICKeyword(x.str, "NOCONTENT"))
            nocontent = true;
        if (eqICKeyword(x.str, "SORTBY"))
            sorted = true;
    }
    void time(scope const(char)[] k, double v)
    {
        char[48] b = void;
        repSimple(o, k);
        if (r3)
        {
            o.append(",");
            o.append(fmtRedisDouble(b, v));
            o.append("\r\n");
        }
        else
            repBulk(o, fmtRedisDouble(b, v));
    }

    // the iterator tree (this shard's view)
    QNode* root;
    EvalCtx ec;
    scope (exit)
        ec.free();
    if (ix !is null)
    {
        SearchOpts so;
        so.dialect = gFtDefaultDialect;
        foreach (k, ref x; args[qi + 2 .. $])
            if (eqICKeyword(x.str, "DIALECT") && qi + 3 + k < args.length)
            {
                long d;
                if (parseLong(args[qi + 3 + k].str, d) && d >= 1 && d <= 4)
                    so.dialect = cast(int) d;
            }
        QParser qp;
        KnnSpec knn;
        bool hasKnn;
        buildQuery(ix, so, q, ar, qp, root, knn, hasKnn);
        if (qp.failed)
            root = null;
        ec.ix = ix;
        ec.ar = &ar;
        total = root is null ? 0 : cast(long) evalNode(ec, root).length;
    }
    void iter(QNode* n)
    {
        immutable cnt = n is null ? 0 : cast(long) evalNode(ec, n).length;
        void head(scope const(char)[] type, size_t extra)
        {
            if (r3)
                repMapHeader(o, 3 + extra);
            else
                repArrayHeader(o, 2 * (3 + extra));
            repSimple(o, "Type");
            repSimple(o, type);
        }

        void tail(bool est)
        {
            time("Time", ms / 50);
            repSimple(o, "Number of reading operations");
            repInt(o, cnt);
            if (est)
            {
                repSimple(o, "Estimated number of matches");
                repInt(o, cnt);
            }
        }

        if (n is null || cnt == 0 && n.kind != QK.not && n.kind != QK.opt)
        {
            head("EMPTY", 0);
            tail(false);
            return;
        }
        switch (n.kind)
        {
        case QK.all:
            head("WILDCARD", 0);
            tail(false);
            return;
        case QK.term, QK.tunion, QK.prefix, QK.suffix, QK.infix, QK.fuzzy:
            head("TEXT", 2);
            repSimple(o, "Term");
            repBulk(o, n.kind == QK.tunion && n.kids.length ? n.kids[0].s : n.s);
            tail(true);
            return;
        case QK.tag:
            head("TAG", 2);
            repSimple(o, "Term");
            repBulk(o, n.tags.length ? n.tags[0].s : "");
            tail(true);
            return;
        case QK.num:
            {
                head("NUMERIC", 2);
                repSimple(o, "Term");
                char[48] a = void, b = void;
                ByteBuffer t;
                scope (exit)
                    t.release();
                t.append(ftFmtNum(a, n.lo));
                t.append(" - ");
                t.append(ftFmtNum(b, n.hi));
                repBulk(o, cast(const(char)[]) t.data);
                tail(true);
                return;
            }
        case QK.not, QK.opt:
            head(n.kind == QK.not ? "NOT" : "OPTIONAL", 1);
            tail(false);
            repSimple(o, "Child iterator");
            iter(n.a !is null ? n.a : n.kids.length ? n.kids[0] : null);
            return;
        case QK.and, QK.phrase, QK.or:
            {
                immutable isOr = n.kind == QK.or;
                head(isOr ? "UNION" : "INTERSECT", isOr ? 2 : 1);
                if (isOr)
                {
                    repSimple(o, "Query type");
                    repSimple(o, "UNION");
                }
                tail(false);
                repSimple(o, "Child iterators");
                repArrayHeader(o, n.kids.length);
                foreach (k; n.kids)
                    iter(k);
                return;
            }
        case QK.vrange:
            head("VECTOR", 0);
            tail(false);
            return;
        case QK.geo:
            head("GEO", 0);
            tail(false);
            return;
        default:
            head("EMPTY", 0);
            tail(false);
            return;
        }
    }

    // the reply
    if (r3)
    {
        repMapHeader(o, 2);
        repSimple(o, "Results");
        o.append(res);
        repSimple(o, "Profile");
        repMapHeader(o, 2);
    }
    else
    {
        repArrayHeader(o, 2);
        o.append(res);
        repArrayHeader(o, 4);
    }
    repSimple(o, "Shards");
    repArrayHeader(o, 1);
    if (r3)
        repMapHeader(o, 8);
    else
        repArrayHeader(o, 16);
    time("Total profile time", ms);
    time("Parsing time", ms / 10);
    time("Workers queue time", 0);
    time("Pipeline creation time", ms / 20);
    time("Total GIL time", ms);
    repSimple(o, "Warning");
    repArrayHeader(o, 1);
    repSimple(o, "None");
    repSimple(o, "Iterators profile");
    iter(root);
    repSimple(o, "Result processors profile");
    // the processors: Index [Scorer] [Loader] [Sorter] [Loader]
    const(char)[][4] procs;
    size_t np = 0;
    procs[np++] = "Index";
    if (search && !sorted)
        procs[np++] = "Scorer";
    if (!search)
        procs[np++] = "Threadsafe-Loader";
    else
    {
        procs[np++] = "Sorter";
        if (!nocontent)
            procs[np++] = "Threadsafe-Loader";
    }
    repArrayHeader(o, np);
    foreach (pn; procs[0 .. np])
    {
        immutable loader = pn == "Threadsafe-Loader";
        if (r3)
            repMapHeader(o, loader ? 4 : 3);
        else
            repArrayHeader(o, loader ? 8 : 6);
        repSimple(o, "Type");
        repSimple(o, pn);
        if (loader)
            time("GIL-Time", ms / 10);
        time("Time", ms / 10);
        repSimple(o, "Results processed");
        repInt(o, total);
    }
    repSimple(o, "Coordinator");
    if (r3)
        repMapHeader(o, 0);
    else
        repArrayHeader(o, 0);
}

// ------------------------------------------------------------------ legacy FT.ADD & co.

/// FT.ADD / FT.SAFEADD index doc score [REPLACE [PARTIAL]] [LANGUAGE l]
/// [PAYLOAD p] [IF cond] FIELDS f v ... — a hash write (redis:8 keeps the
/// command on top of HSET: the score / language / payload become __score /
/// __language / __payload fields).
void ftLegacyAdd(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.notify : notifyKeyspaceEvent, notifyKeyspaceEventDb, NClass;
    import dreads.dict : StrVal;

    if (args.length < 3)
        return ftArity(o, "FT.ADD");
    if (findIndex(args[0].str) is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    double sc;
    if (!parseDouble(args[2].str, sc))
        return ftErr(o, "SEARCH_ADD_ARGS", "Could not parse document score");
    if (sc < 0 || sc > 1)
        return ftErr(o, "SEARCH_ADD_ARGS", "Score must be between 0 and 1");
    bool replace, partial;
    const(char)[] lang, payload;
    size_t i = 3;
    const(RVal)[] fields;
    bool hasFields;
    while (i < args.length)
    {
        auto kw = args[i].str;
        if (eqICKeyword(kw, "FIELDS"))
        {
            fields = args[i + 1 .. $];
            hasFields = true;
            break;
        }
        if (eqICKeyword(kw, "REPLACE"))
            replace = true;
        else if (eqICKeyword(kw, "PARTIAL"))
            partial = true;
        else if (eqICKeyword(kw, "LANGUAGE") && i + 1 < args.length)
            lang = args[++i].str;
        else if (eqICKeyword(kw, "PAYLOAD") && i + 1 < args.length)
            payload = args[++i].str;
        else if (eqICKeyword(kw, "IF") && i + 1 < args.length)
            i++;
        else
            return ftErr(o, "SEARCH_ADD_ARGS", "Unknown keyword `", kw, "` provided");
        i++;
    }
    if (!hasFields)
        return ftErr(o, "SEARCH_ADD_ARGS", "No field list found");
    if (fields.length == 0 || fields.length % 2)
        return ftErr(o, "SEARCH_ADD_ARGS", "Fields must be specified in FIELD VALUE pairs");
    auto key = args[1].str;
    if (!replace)
    {
        auto ex = ks.d.get(key);
        if (ex !is null && !ex.expired())
            return ftErr(o, "SEARCH_DOCUMENT_EXISTS", "Document already exists");
    }
    if (replace && !partial)
        ks.del(key);
    bool wrong;
    auto obj = ks.getOrCreate(key, ObjType.hash, wrong);
    if (wrong)
    {
        o.append("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n");
        return;
    }
    for (size_t k = 0; k + 1 < fields.length; k += 2)
        obj.hash.set(fields[k].str, StrVal.of(fields[k + 1].str));
    if (partial || sc != 1)
        obj.hash.set("__score", StrVal.of(args[2].str));
    if (lang.length)
        obj.hash.set("__language", StrVal.of(lang));
    if (payload.length)
        obj.hash.set("__payload", StrVal.of(payload));
    {
        // the document table's score / payload (this index's)
        auto ix = findIndex(args[0].str);
        bool existed;
        auto lm = ix.legacy.upsert(key, existed);
        if (!existed)
            *lm = LegacyMeta.init;
        lm.score = cast(float) sc;
        if (payload.length)
        {
            sfree(lm.payload);
            lm.payload = sdup(payload);
        }
    }
    notifyKeyspaceEvent(NClass.hash, "hset", key);
    repSimple(o, "OK");
}

/// A legacy document's fields (FT.GET / FT.MGET): the hash, without the
/// __score / __language / __payload FT.ADD keeps there; nil when the index
/// does not hold the key.
private void legacyDoc(FtIndex* ix, ref Keyspace ks, scope const(char)[] key, ref ByteBuffer o) @nogc nothrow @trusted
{
    auto obj = ks.d.get(key);
    if (obj is null || obj.expired() || obj.type != ObjType.hash || ix.byKey.find(key, ix.keyOf.p) == NOID)
        return repNullBulk(o);
    size_t n = 0;
    foreach (k, ref v; obj.hash)
        if (k != "__score" && k != "__language" && k != "__payload")
            n++;
    repArrayHeader(o, 2 * n);
    foreach (k, ref v; obj.hash)
    {
        if (k == "__score" || k == "__language" || k == "__payload")
            continue;
        char[24] sc = void;
        repBulk(o, k);
        repBulk(o, v.bytes(sc[]));
    }
}

/// FT.GET index doc / FT.MGET index doc...
void ftLegacyGet(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, bool multi) @nogc nothrow @trusted
{
    if (args.length < 2 || (!multi && args.length != 2))
        return ftArity(o, multi ? "FT.MGET" : "FT.GET");
    {
        import dreads.notify : ftTakePendingKeys;

        ftTakePendingKeys();
        ftFlush();
    }
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    if (!multi)
        return legacyDoc(ix, ks, args[1].str, o);
    repArrayHeader(o, args.length - 1);
    foreach (ref a; args[1 .. $])
        legacyDoc(ix, ks, a.str, o);
}

/// FT.DEL index doc [DD] — the key goes (1 when it was there).
void ftLegacyDel(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.notify : notifyKeyspaceEvent, NClass;

    if (args.length < 2 || args.length > 3)
        return ftArity(o, "FT.DEL");
    if (findIndex(args[0].str) is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    immutable ok = ks.del(args[1].str);
    if (ok)
        notifyKeyspaceEvent(NClass.generic, "del", args[1].str);
    repInt(o, ok ? 1 : 0);
}

/// FT.DROP index [KEEPDOCS] — FT.DROPINDEX, deleting the documents unless
/// KEEPDOCS.
void ftLegacyDrop(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length < 1 || args.length > 2)
        return ftArity(o, "FT.DROP");
    immutable keep = args.length == 2 && eqICKeyword(args[1].str, "KEEPDOCS");
    if (args.length == 2 && !keep)
        return ftErr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument");
    RVal[2] a;
    a[0] = args[0];
    a[1] = RVal.init;
    a[1].type = RType.BulkString;
    a[1].str = "DD";
    ftDropIndex(ks, keep ? a[0 .. 1] : a[0 .. 2], o);
}

/// FT.ALIASDEL alias
void ftAliasDel(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length != 1)
        return ftArity(o, "FT.ALIASDEL");
    immutable at = aliasAt(args[0].str);
    if (at < 0)
    {
        if (findIndexExact(args[0].str) !is null)
            return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Alias does not belong to provided spec");
        o.append("-Alias does not exist\r\n");
        return;
    }
    aliasRemoveAt(cast(size_t) at);
    repSimple(o, "OK");
}

/// FT.ALIASLIST index — the index's aliases, in creation order.
void ftAliasList(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length != 1)
        return ftArity(o, "FT.ALIASLIST");
    auto ix = findIndexExact(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    auto sh = &me();
    size_t n = 0;
    foreach (i; 0 .. sh.nal)
        if (sh.al[i].ix is ix)
            n++;
    repArrayHeader(o, n);
    foreach (i; 0 .. sh.nal)
        if (sh.al[i].ix is ix)
            repBulk(o, sh.al[i].name);
}

/// `VECTOR {FLAT|HNSW} count k v ...` (args[i] = the algorithm). Advances i
/// past the attributes. false = error written (texts as redis:8 words them).
private bool parseVectorDef(const(RVal)[] args, ref size_t i, ref VecDef vd, ref ByteBuffer o) @nogc nothrow @trusted
{
    enum pre = "Bad arguments for vector similarity ";
    if (i >= args.length)
    {
        ftErr(o, "SEARCH_PARSE_ARGS", pre, "algorithm: Expected an argument, but none provided");
        return false;
    }
    auto al = args[i].str;
    if (eqICKeyword(al, "HNSW"))
        vd.algo = VAlgo.hnsw;
    else if (eqICKeyword(al, "FLAT"))
        vd.algo = VAlgo.flat;
    else if (eqICKeyword(al, "SVS-VAMANA"))
    {
        vd.algo = VAlgo.hnsw;
        vd.svs = true;
    }
    else
    {
        ftErr(o, "SEARCH_PARSE_ARGS", pre, "algorithm: Unknown argument");
        return false;
    }
    immutable string an = vd.svs ? "SVS-VAMANA" : vd.algo == VAlgo.hnsw ? "HNSW" : "FLAT";
    bool hasTrain, hasReduce, leanVec;
    i++;
    if (i >= args.length)
    {
        ftErr(o, "SEARCH_PARSE_ARGS", pre, "number of parameters: Expected an argument, but none provided");
        return false;
    }
    long cnt;
    if (!parseLong(args[i].str, cnt) || cnt < 0)
    {
        ftErr(o, "SEARCH_PARSE_ARGS", pre, "number of parameters: Could not convert argument to expected type");
        return false;
    }
    i++;
    if (cast(size_t) cnt > args.length - i)
    {
        if (vd.svs)
        {
            char[64] b = void;
            import core.stdc.stdio : snprintf;

            immutable n = snprintf(b.ptr, b.length, "Expected %lld parameters but got %llu", cnt,
                    cast(ulong)(args.length - i));
            ftErr(o, "SEARCH_PARSE_ARGS", b[0 .. n]);
            return false;
        }
        ftErr(o, "SEARCH_PARSE_ARGS", pre[0 .. $ - 1], ": not enough arguments");
        return false;
    }
    immutable end = i + cast(size_t) cnt;
    bool hasType, hasDim, hasMetric;
    void bad(scope const(char)[] key, scope const(char)[] why)
    {
        char[200] b = void;
        size_t n = 0;
        void put(scope const(char)[] x)
        {
            foreach (ch; x)
                if (n < b.length)
                    b[n++] = ch;
        }

        put(an);
        put(" index `");
        put(key);
        put("`: ");
        put(why);
        ftErr(o, "SEARCH_PARSE_ARGS", pre, b[0 .. n]);
    }

    bool num(scope const(char)[] key, scope const(char)[] v, long lo, long hi, out long r)
    {
        if (!parseLong(v, r))
        {
            bad(key, "Could not convert argument to expected type");
            return false;
        }
        if (r < lo || r > hi)
        {
            bad(key, "Value is outside acceptable bounds");
            return false;
        }
        return true;
    }

    while (i < end)
    {
        auto k = args[i].str;
        if (i + 1 >= end)
        {
            ftErr(o, "SEARCH_PARSE_ARGS", pre[0 .. $ - 1], ": not enough arguments");
            return false;
        }
        auto v = args[i + 1].str;
        long r;
        if (eqICKeyword(k, "TYPE"))
        {
            bool ok;
            foreach (t, nm; gVTypeName)
                if (eqICKeyword(v, nm))
                {
                    vd.vtype = cast(VType) t;
                    ok = true;
                }
            if (!ok)
            {
                bad("TYPE", "Unknown argument");
                return false;
            }
            hasType = true;
        }
        else if (eqICKeyword(k, "DIM"))
        {
            if (!num("DIM", v, 1, 32768, r))
                return false;
            vd.dim = cast(uint) r;
            hasDim = true;
        }
        else if (eqICKeyword(k, "DISTANCE_METRIC"))
        {
            if (eqICKeyword(v, "L2"))
                vd.metric = VMetric.l2;
            else if (eqICKeyword(v, "IP"))
                vd.metric = VMetric.ip;
            else if (eqICKeyword(v, "COSINE"))
                vd.metric = VMetric.cos;
            else
            {
                bad("DISTANCE_METRIC", "Unknown argument");
                return false;
            }
            hasMetric = true;
        }
        else if (eqICKeyword(k, "INITIAL_CAP"))
        {
            if (!num("INITIAL_CAP", v, 0, long.max, r))
                return false;
        }
        else if (vd.algo == VAlgo.flat && eqICKeyword(k, "BLOCK_SIZE"))
        {
            if (!num("BLOCK_SIZE", v, 1, long.max, r))
                return false;
        }
        else if (vd.svs && eqICKeyword(k, "GRAPH_MAX_DEGREE"))
        {
            if (!num("GRAPH_MAX_DEGREE", v, 1, 4096, r))
                return false;
            vd.gmd = cast(uint) r;
            vd.m = r >= 4 ? cast(uint)(r / 2) : 2;
        }
        else if (vd.svs && eqICKeyword(k, "CONSTRUCTION_WINDOW_SIZE"))
        {
            if (!num("CONSTRUCTION_WINDOW_SIZE", v, 1, 4096, r))
                return false;
            vd.cws = cast(uint) r;
            vd.efc = cast(uint) r;
        }
        else if (vd.svs && eqICKeyword(k, "SEARCH_WINDOW_SIZE"))
        {
            if (!num("SEARCH_WINDOW_SIZE", v, 1, 4096, r))
                return false;
            vd.efr = cast(uint) r;
        }
        else if (vd.svs && eqICKeyword(k, "COMPRESSION"))
        {
            static immutable string[6] comps = ["LVQ8", "LVQ4", "LVQ4X4", "LVQ4X8", "LEANVEC4X8", "LEANVEC8X8"];
            bool ok;
            foreach (cn; comps)
                if (eqICKeyword(v, cn))
                    ok = true;
            if (!ok)
            {
                bad("COMPRESSION", "Unknown argument");
                return false;
            }
            vd.sq8 = true;
            leanVec = eqICKeyword(v, "LEANVEC4X8") || eqICKeyword(v, "LEANVEC8X8");
        }
        else if (vd.svs && eqICKeyword(k, "TRAINING_THRESHOLD"))
        {
            if (!num("TRAINING_THRESHOLD", v, 0, long.max, r))
                return false;
            hasTrain = true;
            vd.train = cast(uint) r;
        }
        else if (vd.svs && eqICKeyword(k, "REDUCE"))
        {
            if (!num("REDUCE", v, 1, long.max, r))
                return false;
            hasReduce = true;
        }
        else if (vd.svs && eqICKeyword(k, "LEANVEC_DIM"))
        {
            if (!num("LEANVEC_DIM", v, 1, long.max, r))
                return false;
            hasReduce = true;
        }
        else if (vd.algo == VAlgo.hnsw && !vd.svs && eqICKeyword(k, "M"))
        {
            if (!num("M", v, 1, 512, r))
                return false;
            vd.m = cast(uint) r;
        }
        else if (vd.algo == VAlgo.hnsw && !vd.svs && eqICKeyword(k, "EF_CONSTRUCTION"))
        {
            if (!num("EF_CONSTRUCTION", v, 1, 4096, r))
                return false;
            vd.efc = cast(uint) r;
        }
        else if (vd.algo == VAlgo.hnsw && !vd.svs && eqICKeyword(k, "EF_RUNTIME"))
        {
            if (!num("EF_RUNTIME", v, 1, 4096, r))
                return false;
            vd.efr = cast(uint) r;
        }
        else if (vd.algo == VAlgo.hnsw && eqICKeyword(k, "EPSILON"))
        {
            double d;
            if (!parseDouble(v, d))
            {
                bad("EPSILON", "Could not convert argument to expected type");
                return false;
            }
            if (d < 0)
            {
                bad("EPSILON", "Value is outside acceptable bounds");
                return false;
            }
            vd.eps = d;
        }
        else
        {
            ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for algorithm ", an, ": ", k);
            return false;
        }
        i += 2;
    }
    immutable string miss = !hasType ? "TYPE" : !hasDim ? "DIM" : !hasMetric ? "DISTANCE_METRIC" : null;
    if (miss !is null)
    {
        ftErr(o, "SEARCH_PARSE_ARGS", "Missing mandatory parameter: cannot create ", an,
                " index without specifying ", miss, " argument");
        return false;
    }
    if (vd.svs)
    {
        if (vd.vtype != VType.float32 && vd.vtype != VType.float16)
        {
            ftErr(o, "SEARCH_PARSE_ARGS", "Not supported data type is given. Expected: FLOAT16, FLOAT32");
            return false;
        }
        if (hasTrain && !vd.sq8)
        {
            ftErr(o, "SEARCH_PARSE_ARGS", "TRAINING_THRESHOLD is irrelevant when compression was not requested");
            return false;
        }
        if (hasTrain && vd.train < 1024)
        {
            ftErr(o, "SEARCH_PARSE_ARGS", "Invalid TRAINING_THRESHOLD: cannot be lower than DEFAULT_BLOCK_SIZE (1024)");
            return false;
        }
        if (hasReduce && !leanVec)
        {
            ftErr(o, "SEARCH_PARSE_ARGS", "REDUCE is irrelevant when compression is not of type LeanVec");
            return false;
        }
    }
    return true;
}

private void appendNum(ref ByteBuffer b, size_t v) @nogc nothrow
{
    char[24] t = void;
    size_t n = 0;
    do
    {
        t[n++] = cast(char)('0' + v % 10);
        v /= 10;
    }
    while (v);
    while (n)
        b.appendByte(t[--n]);
}

// ------------------------------------------------------------------ DROPINDEX / _LIST

void ftDropIndex(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.notify : notifyKeyspaceEventDb, NClass;

    if (args.length < 1 || args.length > 2)
        return ftArity(o, "FT.DROPINDEX");
    bool dd;
    if (args.length == 2)
    {
        if (!eqICKeyword(args[1].str, "DD"))
            return ftErr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument");
        dd = true;
    }
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    if (dd)
    {
        // the documents to delete are the index's: during an AOF replay the
        // index is not built yet (ftAfterLoad) — build it now, or DD deletes
        // nothing and the documents come back after a restart
        if (gFtLoading)
            rebuild(ix);
        else
        {
            import dreads.notify : ftTakePendingKeys;

            ftTakePendingKeys();
            ftFlush();
        }
    }
    unregisterIndex(ix);
    dropAliasesOf(ix);
    if (dd)
    {
        // delete the documents (this shard's): each DEL notifies, so the other
        // indexes drop them too at the next flush
        auto k0 = db0();
        foreach (id; 0 .. ix.keyOf.n)
        {
            auto key = ix.keyOf[id];
            if (key.ptr is null)
                continue;
            if (k0.del(key))
                notifyKeyspaceEventDb(0, NClass.generic, "del", key);
        }
    }
    {
        import dreads.ftagg : ftDropCursors;

        ftDropCursors(ix.name); // its cursors die with it
    }
    dropIndexMemory(ix);
    repSimple(o, "OK");
}

void ftList(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length != 0)
        return ftArity(o, "FT._LIST");
    expireTemporary();
    auto sh = &me();
    if (gRespProto >= 3)
        repSetHeader(o, sh.n);
    else
        repArrayHeader(o, sh.n);
    foreach (i; 0 .. sh.n)
        kv(o, sh.list[i].name);
}

// ------------------------------------------------------------------ FT.INFO

/// The per-shard counters FT.INFO sums across shards.
struct FtInfoSums
{
    long numDocs, maxDocId, numRecords, failures;
    long numTerms;
    const(char)[] lastErr, lastErrKey; // the most recent failure on any shard
    // per field (schema order): failures, newest error + its key, vector bytes
    long[] ffail;
    const(char)[][] ferr, fkey;
    long[] fseq;
    long[] fmem;
}

private void localSums(FtIndex* ix, ref FtInfoSums s, ref Arena ar) @nogc nothrow @trusted
{
    s = FtInfoSums(ix.numDocs, ix.maxDocId, ix.numRecords, ix.failures);
    s.lastErr = ix.lastErr;
    s.lastErrKey = ix.lastErrKey;
    if (ix.txt !is null)
    {
        s.numTerms = cast(long) ix.txt.dict.length;
        s.numRecords += cast(long) ix.txt.records;
    }
    immutable n = ix.fields.length;
    s.ffail = ar.allocArray!long(n + 1)[0 .. n];
    s.ferr = ar.allocArray!(const(char)[])(n + 1)[0 .. n];
    s.fkey = ar.allocArray!(const(char)[])(n + 1)[0 .. n];
    s.fseq = ar.allocArray!long(n + 1)[0 .. n];
    s.fmem = ar.allocArray!long(n + 1)[0 .. n];
    foreach (k, ref f; ix.fields)
    {
        s.ffail[k] = cast(long) f.failures;
        s.ferr[k] = f.lastErr;
        s.fkey[k] = f.lastErrKey;
        s.fseq[k] = cast(long) f.lastErrSeq;
        s.fmem[k] = f.vec !is null ? cast(long) f.vec.memBytes : 0;
    }
}

void ftInfo(const(RVal)[] args, ref ByteBuffer o, bool partial) @nogc nothrow @trusted
{
    if (args.length != 1)
        return ftArity(o, "FT.INFO");
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    {
        import dreads.notify : ftTakePendingKeys;

        ftTakePendingKeys();
        ftFlush();
    }
    if (partial)
    {
        repArrayHeader(o, 8 + 5 * ix.fields.length);
        repInt(o, cast(long) ix.numDocs);
        repInt(o, cast(long) ix.maxDocId);
        repInt(o, cast(long)(ix.numRecords + (ix.txt !is null ? ix.txt.records : 0)));
        repInt(o, cast(long) ix.failures);
        repInt(o, cast(long) ix.lastErrSeq);
        repBulk(o, ix.lastErr);
        repBulk(o, ix.lastErrKey);
        // (summed by the router: terms shared by shards count once per shard)
        repInt(o, ix.txt !is null ? cast(long) ix.txt.dict.length : 0);
        foreach (ref f; ix.fields)
        {
            repInt(o, cast(long) f.failures);
            repInt(o, cast(long) f.lastErrSeq);
            repBulk(o, f.lastErr);
            repBulk(o, f.lastErrKey);
            repInt(o, f.vec !is null ? cast(long) f.vec.memBytes : 0);
        }
        return;
    }
    Arena ar;
    FtInfoSums s;
    localSums(ix, s, ar);
    renderInfo(ix, s, o);
}

/// Router side of a sharded FT.INFO: sum the shards' counters, render here.
void ftInfoMerge(const(RVal)[] args, scope const(ubyte)[][] replies, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.resp : parseValue, ParseStatus;

    foreach (r; replies)
        if (r.length && r[0] == '-')
        {
            o.append(r);
            return;
        }
    if (args.length != 1)
        return ftArity(o, "FT.INFO");
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    FtInfoSums s;
    Arena ar;
    long errSeq = 0;
    {
        FtInfoSums z;
        localSums(ix, z, ar);
        s.ffail = z.ffail;
        s.ferr = z.ferr;
        s.fkey = z.fkey;
        s.fseq = z.fseq;
        s.fmem = z.fmem;
        s.ffail[] = 0;
        s.ferr[] = null;
        s.fkey[] = null;
        s.fseq[] = 0;
        s.fmem[] = 0;
    }
    immutable nfl = ix.fields.length;
    foreach (r; replies)
    {
        RVal v;
        size_t p = 0;
        if (parseValue(r, p, ar, v) != ParseStatus.ok || v.type != RType.Array
                || v.arr.length != 8 + 5 * nfl)
            continue;
        s.numTerms += v.arr[7].integer;
        foreach (k; 0 .. nfl)
        {
            auto e = v.arr[8 + 5 * k .. 8 + 5 * k + 5];
            s.ffail[k] += e[0].integer;
            if (e[1].integer > s.fseq[k])
            {
                s.fseq[k] = e[1].integer;
                s.ferr[k] = e[2].str;
                s.fkey[k] = e[3].str;
            }
            s.fmem[k] += e[4].integer;
        }
        s.numDocs += v.arr[0].integer;
        s.maxDocId += v.arr[1].integer;
        s.numRecords += v.arr[2].integer;
        s.failures += v.arr[3].integer;
        if (v.arr[4].integer > errSeq)
        {
            errSeq = v.arr[4].integer;
            s.lastErr = v.arr[5].str;
            s.lastErrKey = v.arr[6].str;
        }
    }
    renderInfo(ix, s, o);
}

private void kv(ref ByteBuffer o, scope const(char)[] k) @nogc nothrow
{
    // Search answers its labels and names as SIMPLE strings (both protocols);
    // a value a simple string cannot carry goes out as a bulk string
    foreach (ch; k)
        if (ch == '\r' || ch == '\n')
        {
            repBulk(o, k);
            return;
        }
    repSimple(o, k);
}

private void renderInfo(FtIndex* ix, ref const FtInfoSums s, ref ByteBuffer o) @nogc nothrow @trusted
{
    immutable r3 = gRespProto >= 3;
    void hdr(size_t pairs)
    {
        if (r3)
            repMapHeader(o, pairs);
        else
            repArrayHeader(o, pairs * 2);
    }

    hdr(ix.customStop ? 35 : 34);
    kv(o, "index_name");
    kv(o, ix.name);
    kv(o, "index_options");
    {
        static immutable uint[5] bits = [IO_NOFREQS, IO_NOFIELDS, IO_NOOFFSETS, IO_NOHL,
            IO_MAXTEXTFIELDS];
        size_t n = 0;
        foreach (b; bits)
            if (ix.opts & b)
                n++;
        repArrayHeader(o, n);
        if (ix.opts & IO_NOFREQS)
            kv(o, "NOFREQS");
        if (ix.opts & IO_NOFIELDS)
            kv(o, "NOFIELDS");
        if (ix.opts & IO_NOOFFSETS)
            kv(o, "NOOFFSETS");
        if (ix.opts & IO_NOHL)
            kv(o, "NOHL");
        if (ix.opts & IO_MAXTEXTFIELDS)
            kv(o, "MAXTEXTFIELDS");
    }
    kv(o, "index_definition");
    {
        size_t pairs = 4 + (ix.filter.length ? 1 : 0) + (ix.lang.length ? 1 : 0)
            + (ix.langField.length ? 1 : 0) + (ix.scoreField.length ? 1 : 0)
            + (ix.payloadField.length ? 1 : 0);
        hdr(pairs);
        kv(o, "key_type");
        kv(o, ix.onJson ? "JSON" : "HASH");
        kv(o, "prefixes");
        repArrayHeader(o, ix.prefixes.length);
        foreach (pf; ix.prefixes)
            kv(o, pf);
        if (ix.filter.length)
        {
            kv(o, "filter");
            kv(o, ix.filter);
        }
        if (ix.lang.length)
        {
            kv(o, "default_language");
            kv(o, ix.lang);
        }
        if (ix.langField.length)
        {
            kv(o, "language_field");
            kv(o, ix.langField);
        }
        kv(o, "default_score");
        {
            double sc = 1;
            if (ix.scoreText.length)
                cast(void) parseDouble(ix.scoreText, sc);
            repNum(o, sc);
        }
        if (ix.scoreField.length)
        {
            kv(o, "score_field");
            kv(o, ix.scoreField);
        }
        if (ix.payloadField.length)
        {
            kv(o, "payload_field");
            kv(o, ix.payloadField);
        }
        kv(o, "indexes_all");
        kv(o, ix.opts & IO_INDEXALL ? "true" : "false");
    }
    kv(o, "attributes");
    repArrayHeader(o, ix.fields.length);
    foreach (ref f; ix.fields)
    {
        const(char)[][8] fl;
        size_t nfl = 0;
        if (f.type == FtType.tag)
        {
            if (f.flags & FF_CASESENS)
                fl[nfl++] = "CASESENSITIVE";
            if (f.flags & FF_SORTABLE)
                fl[nfl++] = "SORTABLE";
            if ((f.flags & FF_SORTABLE) && (f.flags & FF_UNF))
                fl[nfl++] = "UNF";
            if (f.flags & FF_SUFFIXTRIE)
                fl[nfl++] = "WITHSUFFIXTRIE";
        }
        else
        {
            if (f.flags & FF_SORTABLE)
                fl[nfl++] = "SORTABLE";
            if ((f.flags & FF_SORTABLE) && (f.flags & FF_UNF))
                fl[nfl++] = "UNF";
            if (f.type == FtType.text && (f.flags & FF_NOSTEM))
                fl[nfl++] = "NOSTEM";
        }
        if (f.flags & FF_NOINDEX)
            fl[nfl++] = "NOINDEX";
        if (f.type == FtType.text && (f.flags & FF_SUFFIXTRIE))
            fl[nfl++] = "WITHSUFFIXTRIE";
        if (f.flags & FF_INDEXEMPTY)
            fl[nfl++] = "INDEXEMPTY";
        if (f.flags & FF_INDEXMISSING)
            fl[nfl++] = "INDEXMISSING";
        immutable isTag = f.type == FtType.tag;
        if (f.type == FtType.vector)
        {
            auto vd = f.vec;
            immutable hn = vd.algo == VAlgo.hnsw && !vd.svs;
            immutable pairs = 7 + (hn ? 3 : 0) + (vd.svs ? 3 + (vd.sq8 ? 1 : 0) : 0);
            if (r3)
                repMapHeader(o, pairs + 1);
            else
                repArrayHeader(o, pairs * 2 + nfl);
            kv(o, "identifier");
            kv(o, f.ident);
            kv(o, "attribute");
            kv(o, f.attr);
            kv(o, "type");
            kv(o, "VECTOR");
            kv(o, "algorithm");
            kv(o, vd.svs ? "SVS-VAMANA" : hn ? "HNSW" : "FLAT");
            kv(o, "data_type");
            kv(o, gVTypeName[vd.vtype]);
            kv(o, "dim");
            repInt(o, vd.dim);
            kv(o, "distance_metric");
            kv(o, vd.metric == VMetric.l2 ? "L2" : vd.metric == VMetric.ip ? "IP" : "COSINE");
            if (hn)
            {
                kv(o, "M");
                repInt(o, vd.m);
                kv(o, "ef_construction");
                repInt(o, vd.efc);
                kv(o, "ef_runtime");
                repInt(o, vd.efr);
            }
            if (vd.svs)
            {
                kv(o, "graph_max_degree");
                repInt(o, vd.gmd);
                kv(o, "construction_window_size");
                repInt(o, vd.cws);
                kv(o, "compression");
                kv(o, vd.sq8 ? "GlobalSQ8" : "NO_COMPRESSION");
                if (vd.sq8)
                {
                    kv(o, "training_threshold");
                    repInt(o, vd.train);
                }
            }
            if (r3)
            {
                kv(o, "flags");
                repArrayHeader(o, nfl);
            }
            foreach (x; fl[0 .. nfl])
                kv(o, x);
            continue;
        }
        immutable isText = f.type == FtType.text;
        immutable isShape = f.type == FtType.geoshape;
        if (r3)
        {
            repMapHeader(o, 3 + (isTag || isText || isShape ? 1 : 0) + 1);
            kv(o, "identifier");
            kv(o, f.ident);
            kv(o, "attribute");
            kv(o, f.attr);
            kv(o, "type");
            kv(o, isTag ? "TAG" : isText ? "TEXT" : f.type == FtType.geo ? "GEO" : isShape ? "GEOSHAPE" : "NUMERIC");
            if (isTag)
            {
                kv(o, "SEPARATOR");
                char[1] sb = [f.sep];
                kv(o, f.sep ? sb[] : "");
            }
            if (isText)
            {
                kv(o, "WEIGHT");
                repNum(o, f.weight);
            }
            if (isShape)
            {
                kv(o, "coord_system");
                kv(o, f.flat ? "FLAT" : "SPHERICAL");
            }
            kv(o, "flags");
            repArrayHeader(o, nfl);
            foreach (x; fl[0 .. nfl])
                kv(o, x);
        }
        else
        {
            repArrayHeader(o, 6 + (isTag || isText || isShape ? 2 : 0) + nfl);
            kv(o, "identifier");
            kv(o, f.ident);
            kv(o, "attribute");
            kv(o, f.attr);
            kv(o, "type");
            kv(o, isTag ? "TAG" : isText ? "TEXT" : f.type == FtType.geo ? "GEO" : isShape ? "GEOSHAPE" : "NUMERIC");
            if (isTag)
            {
                kv(o, "SEPARATOR");
                char[1] sb = [f.sep];
                kv(o, f.sep ? sb[] : "");
            }
            if (isText)
            {
                kv(o, "WEIGHT");
                repNum(o, f.weight);
            }
            if (isShape)
            {
                kv(o, "coord_system");
                kv(o, f.flat ? "FLAT" : "SPHERICAL");
            }
            foreach (x; fl[0 .. nfl])
                kv(o, x);
        }
    }
    kv(o, "num_docs");
    repInt(o, s.numDocs);
    kv(o, "max_doc_id");
    repInt(o, s.maxDocId);
    kv(o, "num_terms");
    repInt(o, s.numTerms);
    kv(o, "num_records");
    repInt(o, s.numRecords);
    // memory figures: derived estimates (the layout is dreads' own)
    immutable mb = 1.0 / (1024.0 * 1024.0);
    immutable double docTable = cast(double)(s.maxDocId) * 16 * mb;
    immutable double inv = cast(double)(s.numRecords) * 4 * mb;
    kv(o, "inverted_sz_mb");
    repNum(o, inv);
    kv(o, "vector_index_sz_mb");
    {
        long vb = 0;
        foreach (m; s.fmem)
            vb += m;
        repNum(o, cast(double) vb * mb);
    }
    kv(o, "total_inverted_index_blocks");
    repInt(o, 0);
    kv(o, "offset_vectors_sz_mb");
    repNum(o, 0);
    kv(o, "doc_table_size_mb");
    repNum(o, docTable);
    kv(o, "sortable_values_size_mb");
    repNum(o, 0);
    kv(o, "key_table_size_mb");
    repNum(o, 0);
    kv(o, "tag_overhead_sz_mb");
    repNum(o, 0);
    kv(o, "text_overhead_sz_mb");
    repNum(o, 0);
    kv(o, "total_index_memory_sz_mb");
    repNum(o, inv + docTable);
    kv(o, "geoshapes_sz_mb");
    repNum(o, 0);
    kv(o, "records_per_doc_avg");
    repNum(o, s.numDocs ? cast(double) s.numRecords / s.numDocs : double.nan);
    kv(o, "bytes_per_record_avg");
    repNum(o, s.numRecords ? 4.0 : double.nan);
    kv(o, "offsets_per_term_avg");
    repNum(o, 0);
    kv(o, "offset_bits_per_record_avg");
    repNum(o, double.nan);
    kv(o, "hash_indexing_failures");
    repInt(o, s.failures);
    kv(o, "total_indexing_time");
    repNum(o, 0);
    kv(o, "indexing");
    repInt(o, 0);
    kv(o, "percent_indexed");
    repNum(o, 1);
    kv(o, "number_of_uses");
    repInt(o, cast(long) ix.uses);
    kv(o, "cleaning");
    repInt(o, 0);
    kv(o, "gc_stats");
    hdr(7);
    static immutable string[3] gc1 = ["bytes_collected", "total_ms_run", "total_cycles"];
    static immutable string[3] gc2 = ["last_run_time_ms", "gc_numeric_trees_missed",
        "gc_blocks_denied"];
    foreach (g; gc1)
    {
        kv(o, g);
        repNum(o, 0);
    }
    kv(o, "average_cycle_time_ms");
    repNum(o, double.nan);
    foreach (g; gc2)
    {
        kv(o, g);
        repNum(o, 0);
    }
    kv(o, "cursor_stats");
    hdr(4);
    kv(o, "global_idle");
    repInt(o, 0);
    kv(o, "global_total");
    repInt(o, 0);
    kv(o, "index_capacity");
    repInt(o, 128);
    kv(o, "index_total");
    repInt(o, 0);
    if (ix.customStop)
    {
        // a custom list (also STOPWORDS 0): lowercased, sorted, once each
        kv(o, "stopwords_list");
        MVec!(const(char)[]) sw;
        scope (exit)
            sw.free();
        foreach (w; ix.stopwords)
        {
            bool dup;
            foreach (x; sw[])
                if (x == w)
                    dup = true;
            if (!dup)
                sw.put(w);
        }
        import std.algorithm.sorting : sort;

        sort!((a, b) => cmpBytes(a, b) < 0)(sw[]);
        repArrayHeader(o, sw.n);
        foreach (w; sw[])
            repBulk(o, w);
    }
    kv(o, "dialect_stats");
    hdr(4);
    foreach (d; 0 .. 4)
    {
        static immutable string[4] dn = ["dialect_1", "dialect_2", "dialect_3", "dialect_4"];
        kv(o, dn[d]);
        repInt(o, ix.dialectUse[d] ? 1 : 0);
    }
    kv(o, "Index Errors");
    indexErrors(o, s.failures, s.lastErr, s.lastErrKey, true);
    kv(o, "field statistics");
    repArrayHeader(o, ix.fields.length);
    foreach (k, ref f; ix.fields)
    {
        immutable isVec = f.type == FtType.vector;
        hdr(isVec ? 7 : 3);
        kv(o, "identifier");
        kv(o, f.ident);
        kv(o, "attribute");
        kv(o, f.attr);
        kv(o, "Index Errors");
        indexErrors(o, s.ffail[k], s.ffail[k] ? s.ferr[k] : null,
                s.ffail[k] ? s.fkey[k] : null, false);
        if (isVec)
        {
            kv(o, "memory");
            repInt(o, s.fmem[k]);
            kv(o, "marked_deleted");
            repInt(o, 0);
            kv(o, "direct_hnsw_insertions");
            repInt(o, 0);
            kv(o, "flat_buffer_size");
            repInt(o, 0);
        }
    }
}

private void indexErrors(ref ByteBuffer o, long fails, scope const(char)[] err,
        scope const(char)[] key, bool withStatus) @nogc nothrow
{
    immutable r3 = gRespProto >= 3;
    immutable pairs = withStatus ? 4 : 3;
    if (r3)
        repMapHeader(o, pairs);
    else
        repArrayHeader(o, pairs * 2);
    kv(o, "indexing failures");
    repInt(o, fails);
    kv(o, "last indexing error");
    kv(o, err.length ? err : "N/A");
    kv(o, "last indexing error key");
    repBulk(o, key.length ? key : "N/A"); // a key: always a bulk string
    if (withStatus)
    {
        kv(o, "background indexing status");
        kv(o, "OK");
    }
}

// ------------------------------------------------------------------ query AST

enum QK : ubyte
{
    none,
    all,
    tag,
    num,
    and,
    or,
    not,
    vrange, // @v:[VECTOR_RANGE r $blob]
    geo, // @g:[lon lat radius unit]: lo = lon, hi = lat, radius as given, s = unit
    missing, // ismissing(@f) (dialect 2+): the documents without the field
    gshape, // @g:[PRED $wkt] (dialect 2+): lev = the predicate, s = the WKT, gs = parsed
    // F2 (TEXT)
    term, // one dictionary term (`s`); `expand` says how it prints
    tunion, // a query word and its stem expansions (prints as UNION)
    phrase, // "..." (EXACT): kids are terms, consecutive positions
    prefix, // s*
    suffix, // *s
    infix, // *s*
    fuzzy, // %s% (lev = 1..3)
    opt, // ~a
    empty, // a stopword: vanishes from its parent
}

enum TagMode : ubyte
{
    exact,
    prefix,
    suffix,
    infix,
}

struct QTag
{
    const(char)[] s;
    TagMode mode;
}

struct QNode
{
    QK kind;
    int field = -1;
    QTag[] tags;
    double lo, hi;
    bool loEx, hiEx;
    QNode* a, b;
    // vrange
    const(char)[] blob;
    double radius;
    VHit[] hits; // filled by evalNode: the matches with their distance, by doc id
    // F2
    QNode*[] kids; // and / or / tunion / phrase
    const(char)[] s; // term / pattern (normalized)
    ubyte expand; // term: 0 the word, 1 `+stem(expanded)`, 2 `stem(expanded)`
    bool word; // a query word still to expand (finalize)
    bool noStem; // never expanded (a number, from dialect 2)
    ubyte phon; // `$phonetic`: 0 unset, 1 true, 2 false
    const(char)[] phonBad; // an invalid `$phonetic` value (refused where the word expands)
    const(char)[] raw; // a pattern as written (FT.EXPLAIN prints it)
    bool paren; // written as ( ... )
    uint emask; // an explicit field modifier's TEXT mask (0 = none)
    bool hasMod; // a field modifier applies here (even one naming no TEXT field)
    uint mask = uint.max; // effective TEXT mask (finalize)
    double weight = 1;
    int slop = -1;
    bool inorder;
    int lev; // fuzzy distance
    IdSet set; // what evalNode matched (scoring reads it)
    double est = 0; // redis:8's size estimate (an intersection sums its kids in that order)
    const(TPost)*[] posts; // term-ish leaves: the postings matched (scoring)
    const(char)[][] terms; // ... and their terms (sharded stats)
    // a pattern's matches, aligned with `set`: the first term (index into
    // `terms`) holding each document, its frequency there and that term's
    // document count — the expansion's score reads these
    uint[] pTerm;
    float[] pFreq, pN;
    // a term: its posting (evalNode), its docs decoded once per query, and a
    // scoring cursor into them — documents are scored in ascending order, so
    // the cursor only moves forward; an entry's mask / freq are read from its
    // block's columns
    TPost* tp;
    const(uint)[] edocs; // every entry's doc, in order (query arena)
    const(uint)* bstart; // block b's first index into edocs (blk.n + 1)
    size_t tcur;
    PView cv; // the masks / freqs of block cb, which spans edocs[cbeg .. cend]
    uint cb = uint.max, cbeg, cend;
    long gexp = -1; // a pattern's expansions across every shard (globalExpansions' cache)
    import dreads.ftgeo : GShape;

    GShape* gs; // gshape: the query shape (arena)
}

/// A vector match: doc id + its distance to the query.
struct VHit
{
    uint doc;
    double dist;
}

/// A distance the query yields as a field (KNN score / $YIELD_DISTANCE_AS).
struct VYield
{
    const(char)[] name;
    QNode* node; // a vrange's yield (its hits), or null: the KNN's
}

/// `=>[KNN k @field $blob ...]` and its attributes, as parsed.
struct KnnSpec
{
    long k;
    int field = -1;
    const(char)[] blob;
    const(char)[] blobName; // the `$param` (FT.EXPLAIN names it)
    const(char)[] asName, yieldName;
    long efr; // 0 = the field's default
    int policy; // 0 auto, 1 ADHOC_BF, 2 BATCHES
    long batch;
    bool star; // the filter is `*`
}

private struct QParser
{
    const(char)[] q;
    size_t p;
    int dialect;
    FtIndex* ix;
    Arena* ar;
    const(RVal)[] params; // name, value, name, value ...
    bool failed;
    const(char)[] errCode;
    char[512] emsg;
    size_t elen;
    // The text of the last token that carried one (word, field name, tag,
    // number): redis:8 names it in "near ..." when the offending token is
    // punctuation, which carries no text of its own.
    const(char)[] lastStr;
    bool lastWasTag; // the unary just parsed was a TAG expression (dialect 1 rule)
    bool nostop; // NOSTOPWORDS: stopwords are searched like any word
    bool lastNumber; // readTerm's token was a number (dialect 2: not stemmed)
    int modDepth; // dialect 2: inside a field modifier's operand
    int textUnion; // dialect 2: inside a text union's member (no field expressions)
    VYield[16] yields;
    size_t ny;

    QNode* mk(QK k) @nogc nothrow @trusted
    {
        auto n = cast(QNode*) ar.alloc(QNode.sizeof, QNode.alignof);
        *n = QNode.init;
        n.kind = k;
        return n;
    }

    QNode* bin(QK k, QNode* a, QNode* b) @nogc nothrow
    {
        auto n = mk(k);
        n.a = a;
        n.b = b;
        return n;
    }

    void fail(scope const(char)[] code, scope const(char)[] a, scope const(char)[] b = null,
            scope const(char)[] c = null, scope const(char)[] d = null,
            scope const(char)[] e = null) @nogc nothrow
    {
        if (failed)
            return;
        failed = true;
        errCode = code;
        elen = 0;
        const(char)[][5] parts = [a, b, c, d, e];
        foreach (part; parts)
            foreach (ch; part)
                if (elen < emsg.length)
                    emsg[elen++] = ch;
    }

    void syntaxAt(size_t off, scope const(char)[] near) @nogc nothrow
    {
        char[24] nb = void;
        import core.stdc.stdio : snprintf;

        immutable n = snprintf(nb.ptr, nb.length, "%d", cast(int) off);
        fail("SEARCH_SYNTAX", "Syntax error at offset ", nb[0 .. n], " near ", near);
    }

    /// What an error at `at` names: the word there, or — for punctuation —
    /// the last token that had text (redis:8's "near").
    const(char)[] nearAt(size_t at) @nogc nothrow
    {
        if (at < q.length && isWordChar(q[at]))
            return tokenAt(at);
        return lastStr;
    }

    /// The token at `at` for an error's "near" (a word, or one char).
    const(char)[] tokenAt(size_t at) @nogc nothrow
    {
        if (at >= q.length)
            return "";
        size_t e = at;
        while (e < q.length && isWordChar(q[e]))
            e++;
        if (e == at)
            e = at + 1;
        return q[at .. e];
    }

    void skipWs() @nogc nothrow
    {
        while (p < q.length && isWs(q[p]))
            p++;
    }

    bool atEnd() const @nogc nothrow
    {
        return p >= q.length;
    }

    const(char)[] param(scope const(char)[] name, size_t at) @nogc nothrow
    {
        for (size_t i = 0; i + 1 < params.length; i += 2)
            if (params[i].str == name)
                return params[i + 1].str;
        fail("SEARCH_PARAM_NOT_FOUND", "Parameter not found `", name, "`");
        return null;
    }

    // ---- grammar
    QNode* parseTop() @nogc nothrow
    {
        return dialect >= 2 ? parseUnion() : parseD1();
    }

    /// Two nodes under one AND / OR. Dialect 2+ folds a same-kind operand on
    /// either side into the other (the right one takes the left one at its
    /// END — as redis:8 prints it); dialect 1 folds only the left one.
    QNode* join(QK k, QNode* a, QNode* b) @nogc nothrow @trusted
    {
        bool foldable(QNode* x)
        {
            return x.kind == k && !x.hasMod;
        }

        // a stopword vanishes right away (it shapes nothing)
        if (a.kind == QK.empty)
            return b;
        if (b.kind == QK.empty)
            return a;

        if (foldable(a))
        {
            a.kids = appendKid(a.kids, b);
            return a;
        }
        if (dialect >= 2 && foldable(b))
        {
            b.kids = appendKid(b.kids, a);
            return b;
        }
        auto n = mk(k);
        n.kids = appendKid(appendKid(null, a), b);
        return n;
    }

    QNode*[] appendKid(QNode*[] ks, QNode* x) @nogc nothrow @trusted
    {
        auto nk = cast(QNode**) ar.alloc((ks.length + 1) * (QNode*).sizeof, (QNode*).alignof);
        nk[0 .. ks.length] = ks[];
        nk[ks.length] = x;
        return nk[0 .. ks.length + 1];
    }

    QNode* wrap(QK k, QNode* x) @nogc nothrow
    {
        auto n = mk(k);
        n.a = x;
        return n;
    }

    /// Skip blanks and the punctuation that separates words in a query (but
    /// not an `=>` arrow, nor `\` before a word character — see readTerm).
    void skipSep() @nogc nothrow
    {
        while (p < q.length)
        {
            immutable c = q[p];
            if (isWs(c))
            {
                p++;
                continue;
            }
            if (c == '=' && p + 1 < q.length && q[p + 1] == '>')
                break;
            if (isQuerySep(c))
            {
                p++;
                continue;
            }
            if (c == '\\' && p + 1 < q.length && isWordChar(q[p + 1]))
            {
                p++; // an escaped word character only splits the words
                continue;
            }
            break;
        }
    }

    // dialect 2+: AND binds tighter than OR; prefixes bind the next unary
    QNode* parseUnion() @nogc nothrow
    {
        skipSep();
        auto a = parseInter();
        bool anyField = hasFieldExpr(a);
        size_t members = 1;
        while (!failed)
        {
            skipSep();
            if (atEnd() || q[p] != '|')
                break;
            p++;
            skipSep();
            size_t at = p;
            while (at < q.length && (q[at] == '-' || q[at] == '~'))
                at++;
            if (members >= 2 && !anyField)
            {
                // (as on the wire) a union of two or more text members takes
                // no field expression as a member: `a | b | @f...` fails, a
                // field expression right after the member's words closes the
                // union instead (`a | b | c @f:{x}` = (a|b|c) @f:{x})
                if (at < q.length && q[at] == '(' && at == p)
                {
                    size_t e = at + 1;
                    while (e < q.length && isWs(q[e]))
                        e++;
                    if (e < q.length && q[e] == '@')
                    {
                        size_t f = e + 1;
                        while (f < q.length && isWordChar(q[f]))
                            f++;
                        syntaxAt(at, q[e + 1 .. f]);
                        break;
                    }
                }
                if (at < q.length && q[at] == '@')
                {
                    size_t f = at + 1;
                    while (f < q.length && isWordChar(q[f]))
                        f++;
                    syntaxAt(at, q[at + 1 .. f]);
                    break;
                }
                textUnion++;
                bool hitField;
                auto b = parseInterText(hitField);
                textUnion--;
                a = join(QK.or, a, b);
                members++;
                if (hitField && !failed)
                {
                    auto rest = parseInter();
                    a = join(QK.and, a, rest);
                }
                continue;
            }
            auto b = parseInter();
            if (hasFieldExpr(b))
                anyField = true;
            a = join(QK.or, a, b);
            members++;
        }
        return a;
    }

    static bool hasFieldExpr(const(QNode)* n) @nogc nothrow
    {
        if (n is null)
            return false;
        if (n.kind == QK.tag || n.kind == QK.num || n.kind == QK.geo || n.kind == QK.missing
                || n.kind == QK.gshape || n.kind == QK.vrange || n.hasMod)
            return true;
        foreach (k; n.kids)
            if (hasFieldExpr(k))
                return true;
        return hasFieldExpr(n.a);
    }

    /// parseInter for a member of a text union: stops (hitField) before a
    /// field expression at its top level.
    QNode* parseInterText(out bool hitField) @nogc nothrow
    {
        auto a = parseUnary();
        while (!failed)
        {
            skipSep();
            if (atEnd() || q[p] == ')' || q[p] == '|')
                break;
            if (q[p] == '@')
            {
                hitField = true;
                break;
            }
            auto b = parseUnary();
            a = join(QK.and, a, b);
        }
        return a;
    }

    bool atEndAt(size_t at) const @nogc nothrow
    {
        return at >= q.length;
    }

    QNode* parseInter() @nogc nothrow
    {
        auto a = parseUnary();
        while (!failed)
        {
            skipSep();
            if (atEnd() || q[p] == ')' || q[p] == '|')
                break;
            auto b = parseUnary();
            a = join(QK.and, a, b);
        }
        return a;
    }

    QNode* parseUnary() @nogc nothrow
    {
        skipSep();
        lastWasTag = false;
        if (atEnd())
        {
            syntaxAt(p, lastStr);
            return mk(QK.none);
        }
        immutable c = q[p];
        if (c == '-' && numberLen(p) == 0)
        {
            p++;
            return wrap(QK.not, parseUnary());
        }
        if (c == '~')
        {
            p++;
            return wrap(QK.opt, parseUnary());
        }
        if (c == '(')
        {
            immutable at = p;
            p++;
            auto n = parseTop();
            skipSep();
            if (atEnd() || q[p] != ')')
            {
                if (!failed)
                    syntaxAt(atEnd() ? at : p, nearAt(atEnd() ? at : p));
                return n;
            }
            p++;
            n.paren = true;
            return attrsAfter(n);
        }
        if (dialect >= 2 && modDepth == 0 && textUnion == 0 && wordIs(p, "ISMISSING"))
            return parseMissing();
        auto n = c == '@' ? parseField() : parseAtom();
        // dialect 2 (as on the wire): numbers, prefixes, suffixes and fuzzy
        // terms right after an atom bind to it before any prefix operator
        // applies (`-aa 3.14` = NOT(aa 3.14)), as one right-nested group:
        // `a 3.14 b*` = a AND (3.14 b*)
        QNode* chain;
        while (!failed && bindsLeft())
        {
            skipSep();
            auto m = parseAtom();
            chain = chain is null ? m : join(QK.and, chain, m);
        }
        if (chain !is null && !failed)
            n = join(QK.and, n, chain);
        return n;
    }

    /// Is the word at `at` (case-insensitively) `upper`?
    bool wordIs(size_t at, scope const(char)[] upper) @nogc nothrow
    {
        size_t e = at;
        while (e < q.length && isWordChar(q[e]))
            e++;
        return eqICKeyword(q[at .. e], upper);
    }

    /// `ismissing(@field)` at p: the field must have INDEXMISSING.
    QNode* parseMissing() @nogc nothrow
    {
        immutable kw = p;
        p += 9;
        lastStr = q[kw .. p];
        skipWs();
        if (atEnd() || q[p] != '(')
        {
            syntaxAt(kw, q[kw .. kw + 9]);
            return mk(QK.none);
        }
        p++;
        skipWs();
        if (atEnd() || q[p] != '@')
        {
            immutable s0 = p;
            while (p < q.length && isWordChar(q[p]))
                p++;
            syntaxAt(s0, p > s0 ? q[s0 .. p] : lastStr);
            return mk(QK.none);
        }
        FieldHead h;
        if (!fieldHead(h))
            return mk(QK.none);
        skipWs();
        if (atEnd())
        {
            syntaxAt(h.at, h.name);
            return mk(QK.none);
        }
        if (q[p] != ')' || h.multi)
        {
            syntaxAt(p, nearAt(p));
            return mk(QK.none);
        }
        p++;
        if (h.fi < 0 || !(ix.fields[h.fi].flags & FF_INDEXMISSING))
        {
            char[24] nb = void;
            import core.stdc.stdio : snprintf;

            immutable k = snprintf(nb.ptr, nb.length, "%d", cast(int) h.at);
            fail("SEARCH_SYNTAX", "'ismissing' requires defining the field with 'INDEXMISSING' at offset ",
                    nb[0 .. k], " near ", h.name);
            return mk(QK.none);
        }
        auto n = mk(QK.missing);
        n.field = h.fi;
        return attrsAfter(n);
    }

    /// Dialect 2: is the next token one that binds to the atom before it?
    bool bindsLeft() @nogc nothrow
    {
        immutable save = p;
        skipSep();
        scope (exit)
            p = save;
        if (atEnd())
            return false;
        immutable c = q[p];
        if (c == '%')
            return true;
        if (c == '*')
            return p + 1 < q.length && (isWordChar(q[p + 1]) || q[p + 1] == '\\' || q[p + 1] == '.');
        immutable nl = numberLen(p), wl = c == '-' ? 0 : wordLen(p);
        if (patternLen(p) > 0)
            return true;
        if (nl > 0 && nl >= wl)
            return true;
        return false;
    }

    /// A prefix pattern at `at` (`[word chars and .]+*`): its length (with
    /// the `*`), or 0.
    size_t patternLen(size_t at) const @nogc nothrow
    {
        size_t e = at;
        while (e < q.length)
        {
            if (isWordChar(q[e]) || (q[e] == '.' && dialect >= 2))
                e++;
            else if (q[e] == '\\' && e + 1 < q.length && !isWordChar(q[e + 1]))
                e += 2;
            else
                break;
        }
        return e > at && e < q.length && q[e] == '*' ? e + 1 - at : 0;
    }

    // ---- dialect 1: shift-reduce over the token stream. The grammar is
    // ambiguous and redis:8 resolves it by precedence; these levels reproduce
    // what it does on the wire (lookahead token -> level; a rule reduces when
    // its level is above the lookahead's, or equal and left-associative):
    //   ~  5  <  phrase "  10  <  -  20  <  word / ( / @ / prefix  40  <  AND
    //   (juxtaposition)  45  <  @f: (text modifier)  50  <  |  60
    // `=>{...}` applies to the operand on top as it is (and ends a term list).
    // and consecutive plain words always group first (a "term list").
    enum : ubyte
    {
        D1_OPND,
        D1_MINUS,
        D1_TILDE,
        D1_MOD,
        D1_OR,
        D1_LP,
        D1_RP,
        D1_END,
        D1_ARROW, // `=>{...}`: attributes for the operand on top
    }

    static struct D1Item
    {
        ubyte k;
        QNode* n;
        size_t at;
        uint mask;
        bool hasMod;
        bool isTerm; // a plain word (term-list member)
        bool isQuote; // a phrase (lowest lookahead level)
        bool rawTag; // a TAG expression (dialect 1 `|` rule)
    }

    static int d1Prec(ref const D1Item it) @nogc nothrow pure @safe
    {
        final switch (it.k)
        {
        case D1_OPND:
            return it.isQuote ? 10 : 40;
        case D1_MINUS:
            return 20;
        case D1_TILDE:
            return 5;
        case D1_MOD, D1_LP:
            return 40;
        case D1_OR:
            return 60;
        case D1_RP, D1_END, D1_ARROW:
            return 0;
        }
    }

    bool d1Next(ref D1Item it) @nogc nothrow
    {
        it = D1Item.init;
        skipSep();
        it.at = p;
        if (atEnd())
        {
            it.k = D1_END;
            return true;
        }
        immutable c = q[p];
        if (c == '-' && numberLen(p) == 0)
        {
            p++;
            it.k = D1_MINUS;
            return true;
        }
        if (c == '~')
        {
            p++;
            it.k = D1_TILDE;
            return true;
        }
        if (c == '|')
        {
            p++;
            it.k = D1_OR;
            return true;
        }
        if (c == '(')
        {
            p++;
            it.k = D1_LP;
            return true;
        }
        if (c == ')')
        {
            p++;
            it.k = D1_RP;
            return true;
        }
        if (c == '=' && p + 1 < q.length && q[p + 1] == '>')
        {
            it.k = D1_ARROW; // (consumed by attrsAfter on the operand)
            return true;
        }
        if (c == '@')
        {
            // `@f:{...}` / `@f:[...]` are operands; `@f:` before text is a modifier
            immutable save = p;
            FieldHead h;
            if (!fieldHead(h))
                return false;
            skipWs();
            if (!atEnd() && q[p] == ':')
            {
                size_t e = p + 1;
                while (e < q.length && isWs(q[e]))
                    e++;
                if (e < q.length && (q[e] == '{' || q[e] == '['))
                {
                    p = save;
                    it.k = D1_OPND;
                    lastWasTag = false;
                    it.n = parseField();
                    it.rawTag = lastWasTag;
                    return !failed;
                }
                if (e >= q.length)
                {
                    syntaxAt(h.at, h.name);
                    return false;
                }
                p = e;
                it.k = D1_MOD;
                it.mask = h.mask;
                it.hasMod = true;
                return true;
            }
            p = save;
            it.k = D1_OPND;
            it.n = parseField();
            return !failed;
        }
        it.k = D1_OPND;
        immutable atomAt = p;
        it.isQuote = c == '"';
        it.n = parseAtom();
        it.isTerm = !failed && it.n.word && it.n.kind != QK.empty && !it.n.paren && it.n.weight == 1
            && atomAt < q.length && q[atomAt] != '$';
        return !failed;
    }

    QNode* parseD1() @nogc nothrow @trusted
    {
        static struct SE
        {
            ubyte k;
            QNode* n;
            size_t at;
            uint mask;
            bool hasMod, termlist, rawTag;
        }

        SE[64] st = void;
        size_t sn = 0;

        bool topRule(out int prec) @nogc nothrow
        {
            if (sn >= 2 && st[sn - 1].k == D1_OPND)
            {
                immutable b = st[sn - 2].k;
                if (b == D1_OPND)
                {
                    prec = 45;
                    return true;
                }
                if (b == D1_OR && sn >= 3 && st[sn - 3].k == D1_OPND)
                {
                    prec = 60;
                    return true;
                }
                if (b == D1_MINUS)
                {
                    prec = 20;
                    return true;
                }
                if (b == D1_TILDE)
                {
                    prec = 5;
                    return true;
                }
                if (b == D1_MOD)
                {
                    prec = 50;
                    return true;
                }
            }
            return false;
        }

        void reduce() @nogc nothrow
        {
            auto top = st[sn - 1];
            immutable b = st[sn - 2].k;
            if (b == D1_OPND)
            {
                st[sn - 2].n = join(QK.and, st[sn - 2].n, top.n);
                st[sn - 2].termlist = false;
                st[sn - 2].rawTag = false;
                sn--;
            }
            else if (b == D1_OR)
            {
                st[sn - 3].n = join(QK.or, st[sn - 3].n, top.n);
                st[sn - 3].termlist = false;
                st[sn - 3].rawTag = false;
                sn -= 2;
            }
            else if (b == D1_MOD)
            {
                applyMod(top.n, st[sn - 2].mask);
                st[sn - 2] = SE(D1_OPND, top.n, st[sn - 2].at);
                sn--;
            }
            else
            {
                st[sn - 2] = SE(D1_OPND, wrap(b == D1_MINUS ? QK.not : QK.opt, top.n), st[sn - 2].at);
                sn--;
            }
        }

        for (;;)
        {
            D1Item it;
            if (!d1Next(it))
                return mk(QK.none);
            if (it.k == D1_ARROW)
            {
                if (sn == 0 || st[sn - 1].k != D1_OPND)
                {
                    syntaxAt(it.at, lastStr);
                    return mk(QK.none);
                }
                immutable before = p;
                st[sn - 1].n = attrsAfter(st[sn - 1].n);
                st[sn - 1].termlist = false;
                if (failed)
                    return mk(QK.none);
                if (p == before)
                {
                    syntaxAt(it.at, lastStr); // `=>` without `{`
                    return mk(QK.none);
                }
                continue;
            }
            // dialect 1 (as on the wire): once a TAG expression is followed by
            // `|`, only a plain word may come next — and it joins the tag list
            if (it.k == D1_OR && sn && st[sn - 1].k == D1_OPND && st[sn - 1].rawTag)
            {
                skipWs();
                if (!atEnd() && !isWordChar(q[p]))
                {
                    if (q[p] == '@')
                    {
                        size_t e = p + 1;
                        while (e < q.length && isWordChar(q[e]))
                            e++;
                        syntaxAt(p, q[p + 1 .. e]);
                    }
                    else
                        syntaxAt(p, lastStr);
                    return mk(QK.none);
                }
                if (!atEnd())
                {
                    auto tg = st[sn - 1].n;
                    auto t = readTerm();
                    lastStr = t;
                    QTag nt;
                    nt.s = lowerArena(t);
                    if (!atEnd() && q[p] == '*')
                    {
                        p++;
                        nt.mode = TagMode.prefix;
                    }
                    auto arr = cast(QTag*) ar.alloc(QTag.sizeof * (tg.tags.length + 1), QTag.alignof);
                    arr[0 .. tg.tags.length] = tg.tags[];
                    arr[tg.tags.length] = nt;
                    tg.tags = arr[0 .. tg.tags.length + 1];
                    continue;
                }
            }
            // consecutive plain words group first
            if (it.k == D1_OPND && it.isTerm && sn && st[sn - 1].k == D1_OPND && st[sn - 1].termlist)
            {
                st[sn - 1].n = join(QK.and, st[sn - 1].n, it.n);
                continue;
            }
            immutable la = d1Prec(it);
            int rp;
            while (topRule(rp) && rp >= la)
                reduce();
            if (it.k == D1_RP)
            {
                if (sn >= 2 && st[sn - 1].k == D1_OPND && st[sn - 2].k == D1_LP)
                {
                    auto n = st[sn - 1].n;
                    n.paren = true;
                    sn -= 2;
                    st[sn++] = SE(D1_OPND, n, it.at);
                    continue;
                }
                syntaxAt(it.at, lastStr);
                return mk(QK.none);
            }
            if (it.k == D1_END)
            {
                if (sn == 1 && st[0].k == D1_OPND)
                    return st[0].n;
                foreach (k; 0 .. sn)
                    if (st[k].k == D1_LP)
                    {
                        syntaxAt(st[k].at, nearAt(st[k].at));
                        return mk(QK.none);
                    }
                syntaxAt(p, lastStr);
                return mk(QK.none);
            }
            if (it.k != D1_OPND && sn && st[sn - 1].k != D1_OPND && it.k == D1_OR)
            {
                syntaxAt(it.at, lastStr);
                return mk(QK.none);
            }
            if (it.k == D1_OR && sn == 0)
            {
                syntaxAt(it.at, lastStr);
                return mk(QK.none);
            }
            if (sn == st.length)
            {
                fail("SEARCH_SYNTAX", "Query is too complex");
                return mk(QK.none);
            }
            st[sn++] = SE(it.k, it.n, it.at, it.mask, it.hasMod, it.isTerm, it.rawTag);
        }
    }

    /// A field modifier over `n` (the effective mask is resolved by finalize).
    void applyMod(QNode* n, uint m) @nogc nothrow
    {
        n.emask = n.hasMod ? (n.emask & m) : m; // nested modifiers intersect
        n.hasMod = true;
    }

    // ---- atoms (both dialects)

    /// Length of a number token at `at` (`-?digits[.digits]` or `-?inf`), 0 if none.
    size_t numberLen(size_t at) const @nogc nothrow
    {
        size_t e = at;
        if (e < q.length && q[e] == '-')
            e++;
        immutable ds = e;
        if (e + 3 <= q.length && eqICKeyword(q[e .. e + 3], "INF")
                && (e + 3 == q.length || !isWordChar(q[e + 3])))
            return e + 3 - at;
        while (e < q.length && q[e] >= '0' && q[e] <= '9')
            e++;
        if (e == ds)
            return 0;
        if (e + 1 < q.length && q[e] == '.' && q[e + 1] >= '0' && q[e + 1] <= '9')
        {
            e++;
            while (e < q.length && q[e] >= '0' && q[e] <= '9')
                e++;
        }
        return e - at;
    }

    /// Length of a word at `at` (word chars and `\`-escaped punctuation).
    size_t wordLen(size_t at) const @nogc nothrow
    {
        size_t e = at;
        while (e < q.length)
        {
            if (isWordChar(q[e]))
                e++;
            else if (q[e] == '\\' && e + 1 < q.length && !isWordChar(q[e + 1]))
                e += 2;
            else
                break;
        }
        return e - at;
    }

    /// The word or number at p (unescaped, raw case), advancing past it.
    const(char)[] readTerm() @nogc nothrow
    {
        immutable nl = numberLen(p), wl = q[p] == '-' ? 0 : wordLen(p);
        immutable len = nl > wl ? nl : wl;
        lastNumber = nl > 0 && nl >= wl; // (a tie lexes as a number)
        auto raw = q[p .. p + len];
        p += len;
        return unescape(raw);
    }

    /// A pattern's text at p (word chars, '.', escapes), advancing past it.
    const(char)[] readPatternText() @nogc nothrow
    {
        immutable s = p;
        while (p < q.length)
        {
            if (isWordChar(q[p]) || q[p] == '.')
                p++;
            else if (q[p] == '\\' && p + 1 < q.length && !isWordChar(q[p + 1]))
                p += 2;
            else
                break;
        }
        return unescape(q[s .. p]);
    }

    bool termAhead() const @nogc nothrow
    {
        if (atEnd())
            return false;
        immutable c = q[p];
        return isWordChar(c) || (c == '\\' && p + 1 < q.length && !isWordChar(q[p + 1]))
            || (c == '-' && numberLen(p) > 0);
    }

    /// A query word: lowercased; a stopword vanishes. Expanded by finalize.
    QNode* wordNode(scope const(char)[] raw) @nogc nothrow @trusted
    {
        import dreads.fttext : lowerUtf8;

        auto buf = cast(char*) ar.alloc(raw.length * 2 + 4, 1);
        auto lw = lowerUtf8(raw, buf[0 .. raw.length * 2 + 4]);
        if (ix.txt !is null && !nostop && isStopword(ix, lw))
        {
            auto e = mk(QK.empty);
            e.word = true; // still a word for dialect 1's term lists
            return e;
        }
        auto n = mk(QK.term);
        n.s = lw;
        n.word = true;
        n.noStem = dialect >= 2 && lastNumber;
        return n;
    }

    const(char)[] lowerArena(scope const(char)[] raw) @nogc nothrow @trusted
    {
        import dreads.fttext : lowerUtf8;

        auto buf = cast(char*) ar.alloc(raw.length * 2 + 4, 1);
        return lowerUtf8(raw, buf[0 .. raw.length * 2 + 4]);
    }

    QNode* parseAtom() @nogc nothrow
    {
        immutable c = q[p];
        if (c == '"')
            return attrsAfter(parsePhrase());
        if (c == '%')
            return attrsAfter(parseFuzzy());
        if (c == '*')
        {
            // *suffix / *infix* (a bare `*` stands alone — the caller takes that)
            immutable at = p;
            p++;
            if (!termAhead() && !(p < q.length && q[p] == '.'))
            {
                syntaxAt(at, lastStr);
                return mk(QK.none);
            }
            auto t = readPatternText();
            lastStr = t;
            auto n = mk(QK.suffix);
            if (!atEnd() && q[p] == '*')
            {
                p++;
                n.kind = QK.infix;
            }
            n.s = lowerArena(t);
            n.raw = t;
            return attrsAfter(n);
        }
        if (c == '$')
        {
            immutable at = p;
            p++;
            auto nm = readWord();
            if (dialect < 2)
            {
                syntaxAt(at, nm);
                return mk(QK.none);
            }
            auto v = param(nm, at);
            lastStr = nm;
            if (failed)
                return mk(QK.none);
            if (!atEnd() && q[p] == '*')
            {
                p++;
                auto n = mk(QK.prefix);
                n.s = lowerArena(v);
                n.raw = v;
                return attrsAfter(n);
            }
            return attrsAfter(wordNode(v));
        }
        if (patternLen(p) > 0)
        {
            // a prefix pattern (its text may hold '.': `3.*`)
            auto t = readPatternText();
            lastStr = t;
            p++; // '*'
            auto n = mk(QK.prefix);
            n.s = lowerArena(t);
            n.raw = t;
            return dialect >= 2 ? attrsAfter(n) : n;
        }
        if (termAhead())
        {
            auto t = readTerm();
            lastStr = t;
            if (!atEnd() && q[p] == '*')
            {
                p++;
                auto n = mk(QK.prefix);
                n.s = lowerArena(t);
                n.raw = t;
                return dialect >= 2 ? attrsAfter(n) : n;
            }
            // (dialect 1 attaches `=>{...}` to the whole term list: see parseD1)
            return dialect >= 2 ? attrsAfter(wordNode(t)) : wordNode(t);
        }
        syntaxAt(p, lastStr);
        return mk(QK.none);
    }

    /// `"w1 w2 ..."`: exact consecutive words (no stemming). A stopword inside
    /// is a syntax error (redis:8); dialect 1 reads the words with the query
    /// grammar's tokens (so `|` or `-` inside fail), dialect 2 skips punctuation.
    QNode* parsePhrase() @nogc nothrow
    {
        immutable open = p;
        p++;
        QNode*[64] tmp = void;
        size_t nt = 0;
        for (;;)
        {
            if (dialect >= 2)
            {
                while (p < q.length && q[p] != '"' && !termAhead())
                    p++;
            }
            else
                skipSep();
            if (atEnd())
            {
                syntaxAt(open, nearAt(open));
                return mk(QK.none);
            }
            if (q[p] == '"')
            {
                p++;
                break;
            }
            if (!termAhead())
            {
                syntaxAt(p, lastStr);
                return mk(QK.none);
            }
            immutable ts = p;
            auto t = readTerm();
            lastStr = t;
            auto lw = lowerArena(t);
            if (dialect < 2 && ix.txt !is null && !nostop && isStopword(ix, lw))
            {
                // dialect 1: a stopword inside quotes is a syntax error unless
                // two words precede it (then it is dropped); dialect 2 keeps
                // any in the phrase
                if (nt >= 2)
                    continue; // (after two words it is dropped)
                syntaxAt(ts, t);
                return mk(QK.none);
            }
            auto n = mk(QK.term);
            n.s = lw;
            if (nt < tmp.length)
                tmp[nt++] = n;
        }
        if (nt == 0)
        {
            syntaxAt(open + 1, "");
            return mk(QK.none);
        }
        if (nt == 1 && dialect < 2)
            return tmp[0]; // dialect 1: a lone quoted word is that word, unexpanded
        auto n = mk(QK.phrase);
        auto arr = cast(QNode**) ar.alloc(nt * (QNode*).sizeof, (QNode*).alignof);
        arr[0 .. nt] = tmp[0 .. nt];
        n.kids = arr[0 .. nt];
        return n;
    }

    /// `%w%` / `%%w%%` / `%%%w%%%`: words within Levenshtein distance 1..3.
    QNode* parseFuzzy() @nogc nothrow
    {
        immutable open = p;
        size_t lev = 0;
        while (p < q.length && q[p] == '%')
        {
            p++;
            lev++;
        }
        if (lev > 3 || !termAhead())
        {
            syntaxAt(open + (lev > 3 ? 3 : lev), lev > 3 ? "" : lastStr);
            return mk(QK.none);
        }
        immutable ts = p;
        auto t = readTerm();
        lastStr = t;
        size_t close = 0;
        while (p < q.length && q[p] == '%' && close < lev)
        {
            p++;
            close++;
        }
        if (close != lev)
        {
            if (close)
            {
                syntaxAt(p - close, t);
                return mk(QK.none);
            }
            skipSep();
            syntaxAt(atEnd() ? ts : p, atEnd() ? t : nearAt(p));
            return mk(QK.none);
        }
        auto n = mk(QK.fuzzy);
        n.s = lowerArena(t);
        n.lev = cast(int) lev;
        return n;
    }

    /// Optional `=>{$weight: w; $slop: s; $inorder: b; ...}` after an atom/group.
    QNode* attrsAfter(QNode* n) @nogc nothrow
    {
        if (failed)
            return n;
        immutable save = p;
        skipWs();
        if (!(p + 1 < q.length && q[p] == '=' && q[p + 1] == '>'))
        {
            p = save;
            return n;
        }
        size_t e = p + 2;
        while (e < q.length && isWs(q[e]))
            e++;
        if (e >= q.length || q[e] != '{')
        {
            p = save;
            return n;
        }
        p = e;
        Attr[8] at8 = void;
        immutable na = parseAttrs(at8);
        if (failed)
            return n;
        foreach (ref a; at8[0 .. na])
        {
            if (eqICKeyword(a.name, "WEIGHT"))
            {
                double w;
                if (!parseDouble(a.value, w) || w < 0)
                {
                    fail("SEARCH_SYNTAX", "Invalid value (", a.value, ") for `weight`");
                    return n;
                }
                n.weight = w;
            }
            else if (eqICKeyword(a.name, "SLOP"))
            {
                long v;
                if (!parseLong(a.value, v) || v < 0)
                {
                    fail("SEARCH_SYNTAX", "Invalid value (", a.value, ") for `slop`");
                    return n;
                }
                n.slop = cast(int) v;
            }
            else if (eqICKeyword(a.name, "INORDER"))
            {
                if (eqICKeyword(a.value, "TRUE") || a.value == "1")
                    n.inorder = true;
                else if (eqICKeyword(a.value, "FALSE") || a.value == "0")
                    n.inorder = false;
                else
                {
                    fail("SEARCH_SYNTAX", "Invalid value (", a.value, ") for `inorder`");
                    return n;
                }
                if (n.slop < 0)
                    n.slop = int.max; // INORDER alone: any distance
            }
            else if (eqICKeyword(a.name, "PHONETIC"))
            {
                if (eqICKeyword(a.value, "TRUE") || a.value == "1")
                    n.phon = 1;
                else if (eqICKeyword(a.value, "FALSE") || a.value == "0")
                    n.phon = 2;
                else
                    n.phonBad = a.value.length ? a.value : " "; // (a word that vanishes never says)
            }
            else
            {
                fail("SEARCH_OPTION_INVALID", "Invalid attribute ", a.name);
                return n;
            }
        }
        return n;
    }

    const(char)[] readWord() @nogc nothrow
    {
        immutable s = p;
        while (p < q.length && isWordChar(q[p]))
            p++;
        return q[s .. p];
    }

    static struct FieldHead
    {
        size_t at; // the '@'
        const(char)[] name; // the first (or only) name
        int fi = -1; // its field (single name)
        uint mask; // TEXT fields named
        bool multi;
    }

    /// `@name` or `@a|b|...` at p (consumed). Dialect 2+ rejects an unknown name.
    bool fieldHead(ref FieldHead h) @nogc nothrow
    {
        h.at = p;
        p++; // '@'
        for (;;)
        {
            immutable ns = p;
            while (p < q.length && (isWordChar(q[p]) || q[p] == '\\'))
            {
                if (q[p] == '\\')
                    p++;
                p++;
            }
            if (p > q.length)
                p = q.length;
            auto name = unescape(q[ns .. p]);
            if (name.length == 0)
            {
                syntaxAt(h.at, lastStr);
                return false;
            }
            lastStr = name;
            immutable fi = ix.fieldByAttr(name);
            if (fi < 0 && dialect >= 2)
            {
                char[24] nb = void;
                import core.stdc.stdio : snprintf;

                immutable n = snprintf(nb.ptr, nb.length, "%d", cast(int)(h.name.length ? ns : h.at));
                fail("SEARCH_SYNTAX", "Unknown field at offset ", nb[0 .. n], " near ", name);
                return false;
            }
            if (h.name.length == 0)
            {
                h.name = name;
                h.fi = fi;
            }
            if (fi >= 0 && ix.fields[fi].type == FtType.text)
                h.mask |= ix.fields[fi].tbit;
            else if (fi >= 0 && dialect >= 2 && (h.multi || (p < q.length && q[p] == '|')))
            {
                char[24] nb = void;
                import core.stdc.stdio : snprintf;

                immutable n = snprintf(nb.ptr, nb.length, "%d", cast(int)(h.multi ? ns : h.at));
                fail("SEARCH_SYNTAX", "Expected a TEXT field at offset ", nb[0 .. n], " near ", name);
                return false;
            }
            if (p < q.length && q[p] == '|')
            {
                p++;
                h.multi = true;
                continue;
            }
            return true;
        }
    }

    QNode* parseField() @nogc nothrow
    {
        if (modDepth > 0 || textUnion > 0)
        {
            // dialect 2: a modifier's operand holds no other field expression
            size_t e = p + 1;
            while (e < q.length && isWordChar(q[e]))
                e++;
            syntaxAt(p, q[p + 1 .. e]);
            return mk(QK.none);
        }
        FieldHead h;
        if (!fieldHead(h))
            return mk(QK.none);
        immutable at = h.at;
        auto name = h.name;
        immutable fi = h.multi ? -1 : h.fi;
        skipWs();
        if (atEnd())
        {
            syntaxAt(at, name);
            return mk(QK.none);
        }
        if (q[p] == ':')
        {
            p++;
            skipWs();
            if (atEnd())
            {
                syntaxAt(at, name);
                return mk(QK.none);
            }
            if (!h.multi && q[p] == '{')
            {
                auto n = parseTags(fi);
                if (!failed)
                    typeCheck(fi, FtType.tag, at, name);
                lastWasTag = true;
                return dialect >= 2 ? attrsAfter(n) : n;
            }
            if (!h.multi && q[p] == '[' && dialect >= 2 && isVectorRange())
                return parseVRange(fi, at, name);
            if (!h.multi && q[p] == '[' && dialect >= 2 && isShapePred())
                return parseShape(fi, at, name);
            if (!h.multi && q[p] == '[')
            {
                auto n = parseRange(fi);
                if (!failed && n.kind == QK.geo)
                {
                    typeCheck(fi, FtType.geo, at, name);
                    if (fi < 0)
                        n.kind = dialect < 2 ? QK.empty : QK.none; // dialect 1: the atom vanishes
                }
                else if (!failed)
                    typeCheck(fi, FtType.numeric, at, name);
                return dialect >= 2 ? attrsAfter(n) : n;
            }
            // `@text:...` — a field modifier over the next unary (dialect 2+)
            if (dialect >= 2 && fi >= 0 && ix.fields[fi].type != FtType.text)
            {
                typeCheck(fi, FtType.text, at, name);
                return mk(QK.none);
            }
            if (dialect >= 2)
                modDepth++;
            auto n = parseUnary();
            if (dialect >= 2)
                modDepth--;
            if (failed)
                return n;
            applyMod(n, h.mask);
            return n;
        }
        if (dialect >= 2)
        {
            // numeric comparison: @f > v, >=, <, <=, ==, !=
            int op = 0;
            if (p + 1 < q.length && q[p] == '>' && q[p + 1] == '=')
            {
                op = 2;
                p += 2;
            }
            else if (p + 1 < q.length && q[p] == '<' && q[p + 1] == '=')
            {
                op = 4;
                p += 2;
            }
            else if (p + 1 < q.length && q[p] == '=' && q[p + 1] == '=')
            {
                op = 5;
                p += 2;
            }
            else if (p + 1 < q.length && q[p] == '!' && q[p + 1] == '=')
            {
                op = 6;
                p += 2;
            }
            else if (q[p] == '>')
            {
                op = 1;
                p++;
            }
            else if (q[p] == '<')
            {
                op = 3;
                p++;
            }
            if (op)
            {
                auto t = readTok(false);
                if (failed)
                    return mk(QK.none);
                if (t.bad)
                {
                    badParam(t);
                    return mk(QK.none);
                }
                if (!t.present || !t.isNum)
                {
                    syntaxAt(t.present ? t.at : p, t.present ? t.text : lastStr);
                    return mk(QK.none);
                }
                immutable v = t.val;
                typeCheck(fi, FtType.numeric, at, name);
                if (failed)
                    return mk(QK.none);
                auto n = mk(QK.num);
                n.field = fi;
                n.lo = -double.infinity;
                n.hi = double.infinity;
                final switch (op)
                {
                case 1:
                    n.lo = v;
                    n.loEx = true;
                    break;
                case 2:
                    n.lo = v;
                    break;
                case 3:
                    n.hi = v;
                    n.hiEx = true;
                    break;
                case 4:
                    n.hi = v;
                    break;
                case 5, 6:
                    n.lo = n.hi = v;
                    break;
                }
                if (fi >= 0 && ix.fields[fi].type != FtType.numeric)
                    n.kind = dialect < 2 ? QK.empty : QK.none; // dialect 1: the atom vanishes
                if (op == 6)
                {
                    auto r = mk(QK.not);
                    r.a = n;
                    return r;
                }
                return n;
            }
        }
        syntaxAt(p, lastStr);
        return mk(QK.none);
    }

    /// From dialect 2 a field used with the wrong kind of expression is an
    /// error (dialect 1 just matches nothing).
    void typeCheck(int fi, FtType want, size_t at, scope const(char)[] name) @nogc nothrow
    {
        if (dialect < 2 || fi < 0 || ix.fields[fi].type == want)
            return;
        char[24] nb = void;
        import core.stdc.stdio : snprintf;

        immutable n = snprintf(nb.ptr, nb.length, "%d", cast(int) at);
        fail("SEARCH_SYNTAX", want == FtType.tag ? "Expected a TAG field at offset "
                : want == FtType.vector ? "Expected a VECTOR field at offset "
                : want == FtType.text ? "Expected a TEXT field at offset "
                : want == FtType.geo ? "Expected a GEO field at offset "
                : want == FtType.geoshape ? "Expected a GEOSHAPE field at offset "
                : "Expected a NUMERIC field at offset ", nb[0 .. n], " near ", name);
    }

    const(char)[] unescape(const(char)[] s) @nogc nothrow @trusted
    {
        bool any;
        foreach (ch; s)
            if (ch == '\\')
                any = true;
        if (!any)
            return s;
        auto buf = cast(char*) ar.alloc(s.length, 1);
        size_t n = 0;
        for (size_t i = 0; i < s.length; i++)
        {
            if (s[i] == '\\' && i + 1 < s.length)
                i++;
            buf[n++] = s[i];
        }
        return buf[0 .. n];
    }

    QNode* parseTags(int fi) @nogc nothrow @trusted
    {
        immutable open = p;
        p++; // '{'
        QTag[64] tmp = void;
        size_t nt = 0;
        for (;;)
        {
            skipWs();
            if (atEnd())
            {
                if (dialect >= 2 || nt == 0)
                {
                    syntaxAt(open, nearAt(open));
                    return mk(QK.none);
                }
                break; // dialect 1 tolerates the missing '}' (not an empty `{`)
            }
            if (q[p] == '}')
            {
                if (nt == 0)
                {
                    syntaxAt(p, nearAt(p));
                    return mk(QK.none);
                }
                p++;
                break;
            }
            QTag t;
            if (dialect >= 2 && q[p] == '"')
            {
                immutable qs = p;
                p++;
                auto buf = cast(char*) ar.alloc(q.length, 1);
                size_t n = 0;
                while (p < q.length && q[p] != '"')
                {
                    if (q[p] == '\\' && p + 1 < q.length)
                        p++;
                    buf[n++] = q[p++];
                }
                if (atEnd())
                {
                    syntaxAt(qs, nearAt(qs));
                    return mk(QK.none);
                }
                p++;
                t.s = buf[0 .. n];
            }
            else if (dialect >= 2 && q[p] == '$')
            {
                immutable at = p;
                p++;
                auto nm = readWord();
                t.s = param(nm, at);
                if (failed)
                    return mk(QK.none);
            }
            else
            {
                auto buf = cast(char*) ar.alloc(q.length + 1, 1);
                size_t n = 0;
                size_t lastLit = 0; // length up to the last escaped char (kept by trim)
                bool lead = false, trail = false;
                if (q[p] == '*')
                {
                    lead = true;
                    p++;
                }
                while (p < q.length && q[p] != '|' && q[p] != '}')
                {
                    if (q[p] == '\\' && p + 1 < q.length)
                    {
                        p++;
                        buf[n++] = q[p++];
                        lastLit = n;
                        continue;
                    }
                    if (q[p] == '$' && dialect >= 2 && n > 0 && p + 1 < q.length && q[p + 1] == '*')
                    {
                        syntaxAt(p + 1, buf[0 .. n]); // (`a$*`, every dialect)
                        return mk(QK.none);
                    }
                    if (q[p] == '$' && dialect < 2)
                    {
                        // (dialect 1: a `$param` in a tag is a syntax error
                        // at its `$`, near its name; a bare `$` opening the
                        // value, at what follows)
                        immutable at = p;
                        size_t e = p + 1;
                        while (e < q.length && !isWs(q[e]) && q[e] != '|' && q[e] != '}' && q[e] != '*')
                            e++;
                        if (lead && n == 0)
                        {
                            syntaxAt(at - 1, lastStr); // (`*$...`: at the `*`)
                            return mk(QK.none);
                        }
                        if (e > p + 1)
                        {
                            syntaxAt(at, q[p + 1 .. e]);
                            return mk(QK.none);
                        }
                        if (n == 0)
                        {
                            syntaxAt(at + 1, lastStr);
                            return mk(QK.none);
                        }
                        if (e < q.length && q[e] == '*')
                        {
                            syntaxAt(e, buf[0 .. n]); // (`a$*`)
                            return mk(QK.none);
                        }
                        p++; // (a `$` closing a value is dropped)
                        continue;
                    }
                    buf[n++] = q[p++];
                }
                // trim trailing blanks (not escaped ones)
                while (n > lastLit && isWs(buf[n - 1]))
                    n--;
                if (n > lastLit && buf[n - 1] == '*')
                {
                    trail = true;
                    n--;
                }
                t.s = buf[0 .. n];
                t.mode = lead && trail ? TagMode.infix : lead ? TagMode.suffix
                    : trail ? TagMode.prefix : TagMode.exact;
                if (n == 0 && !lead && !trail)
                {
                    syntaxAt(p < q.length ? p : open, nearAt(p < q.length ? p : open));
                    return mk(QK.none);
                }
            }
            if (nt < tmp.length)
                tmp[nt++] = t;
            lastStr = t.s;
            skipWs();
            if (!atEnd() && q[p] == '|')
                p++;
        }
        auto n = mk(QK.tag);
        n.field = fi;
        auto arr = cast(QTag*) ar.alloc(QTag.sizeof * (nt ? nt : 1), QTag.alignof);
        arr[0 .. nt] = tmp[0 .. nt];
        n.tags = arr[0 .. nt];
        if (fi < 0)
            n.kind = dialect < 2 ? QK.empty : QK.none; // dialect 1: an unknown field's atom vanishes
        return n;
    }

    /// One value token of a range / comparison: a number, [+-]inf, a `$param`
    /// (dialect 2+), optionally `(`-prefixed (exclusive) inside a range.
    static struct Tok
    {
        bool present; // a token was there at all
        size_t at; // where it starts (the `$` of a param)
        const(char)[] text; // its text (no `(`, no `$`)
        bool isNum, ex, isParam;
        bool bad; // a `$param` whose value is not a number (pval)
        const(char)[] pval;
        double val;
    }

    /// A non-numeric `$param` where a number belongs.
    void badParam(ref const Tok t) @nogc nothrow
    {
        fail("SEARCH_NUMERIC_VALUE_INVALID", "Invalid numeric value (", t.pval,
                ") for parameter `", t.text, "`");
    }

    Tok readTok(bool allowEx) @nogc nothrow
    {
        Tok t;
        skipWs();
        while (!atEnd() && q[p] == ',')
        {
            // a comma separates values like a blank
            p++;
            skipWs();
        }
        if (atEnd() || q[p] == ']')
            return t;
        t.present = true;
        if (allowEx && q[p] == '(')
        {
            t.ex = true;
            p++;
        }
        t.at = p;
        const(char)[] v;
        if (p < q.length && q[p] == '$')
        {
            t.isParam = true;
            p++;
            t.text = readWord();
            if (dialect < 2)
                return t; // not a value in dialect 1
            v = param(t.text, t.at);
            if (failed)
                return t;
            if (allowEx && v.length && v[0] == '(')
            {
                t.ex = true;
                v = v[1 .. $];
            }
        }
        else
        {
            immutable s = p;
            while (p < q.length && !isWs(q[p]) && q[p] != ']' && q[p] != ')'
                    && q[p] != '|' && q[p] != '[' && q[p] != ',')
                p++;
            t.text = v = q[s .. p];
        }
        lastStr = t.text;
        if (t.isParam)
        {
            // a parameter's value: a complete float literal (nan and inf too)
            import dreads.ftgeo : parseFloatStrict, FloatErr;

            t.isNum = parseFloatStrict(v, t.val) == FloatErr.ok;
            if (!t.isNum)
            {
                t.bad = true;
                t.pval = v;
            }
            return t;
        }
        if (v.length == 0)
            return t;
        if (eqICKeyword(v, "INF") || eqICKeyword(v, "+INF"))
        {
            t.val = double.infinity;
            t.isNum = true;
        }
        else if (eqICKeyword(v, "-INF"))
        {
            t.val = -double.infinity;
            t.isNum = true;
        }
        else
            t.isNum = parseDouble(v, t.val);
        return t;
    }

    /// At `[` (dialect 2): `[WORD $param]` / `[WORD]` — a GEOSHAPE predicate?
    bool isShapePred() @nogc nothrow
    {
        size_t e = p + 1;
        while (e < q.length && isWs(q[e]))
            e++;
        if (e >= q.length || !((q[e] >= 'a' && q[e] <= 'z') || (q[e] >= 'A' && q[e] <= 'Z')))
            return false;
        while (e < q.length && isWordChar(q[e]))
            e++;
        while (e < q.length && isWs(q[e]))
            e++;
        return e < q.length && (q[e] == '$' || q[e] == ']' || q[e] == '\'' || q[e] == '"');
    }

    /// `@f:[WITHIN|CONTAINS|INTERSECTS|DISJOINT $wkt]`
    QNode* parseShape(int fi, size_t at, scope const(char)[] name) @nogc nothrow @trusted
    {
        import dreads.ftgeo : GShape, GErr, GPred, parseWkt, validateShape;

        p++; // '['
        skipWs();
        immutable ws = p;
        while (p < q.length && isWordChar(q[p]))
            p++;
        auto pred = q[ws .. p];
        lastStr = pred;
        skipWs();
        if (atEnd() || q[p] == ']')
        {
            syntaxAt(atEnd() ? ws : p, pred);
            return mk(QK.none);
        }
        GPred gp;
        if (eqICKeyword(pred, "WITHIN"))
            gp = GPred.within;
        else if (eqICKeyword(pred, "CONTAINS"))
            gp = GPred.contains;
        else if (eqICKeyword(pred, "INTERSECTS"))
            gp = GPred.intersects;
        else if (eqICKeyword(pred, "DISJOINT"))
            gp = GPred.disjoint;
        else
        {
            char[24] nb = void;
            import core.stdc.stdio : snprintf;

            immutable k = snprintf(nb.ptr, nb.length, "%d", cast(int) p);
            fail("SEARCH_SYNTAX", "Syntax error: Expecting a geoshape predicate at offset ", nb[0 .. k]);
            return mk(QK.none);
        }
        if (q[p] != '$')
        {
            immutable at0 = p;
            const(char)[] near = lastStr;
            if (q[p] == '\'' || q[p] == '"')
            {
                immutable qc = q[p];
                size_t e = p + 1;
                while (e < q.length && q[e] != qc)
                    e++;
                near = q[p + 1 .. e];
            }
            syntaxAt(at0, near);
            return mk(QK.none);
        }
        immutable pat = p;
        p++;
        auto pn = readWord();
        lastStr = pn;
        skipWs();
        if (!atEnd() && q[p] == '$')
        {
            // `[WORD $a $b]` is the vector-range form
            char[24] nb = void;
            import core.stdc.stdio : snprintf;

            immutable k = snprintf(nb.ptr, nb.length, "%d", cast(int) ws);
            fail("SEARCH_SYNTAX", "Syntax error: expecting vector similarity range command at offset ",
                    nb[0 .. k], " near ", pred);
            return mk(QK.none);
        }
        if (atEnd() || q[p] != ']')
        {
            syntaxAt(atEnd() ? pat : p, atEnd() ? pn : nearAt(p));
            return mk(QK.none);
        }
        p++;
        typeCheck(fi, FtType.geoshape, at, name);
        if (failed)
            return mk(QK.none);
        auto v = param(pn, pat);
        if (failed)
            return mk(QK.none);
        immutable sph = !(fi >= 0 && ix.fields[fi].type == FtType.geoshape && ix.fields[fi].flat);
        GShape sh;
        GErr ge;
        if (!parseWkt(v, sh, ge) || !validateShape(sh, sph, ge))
        {
            sh.free();
            fail("SEARCH_VALUE_BAD", "Error querying geoshape index: ", ge.text());
            return mk(QK.none);
        }
        if (sh.empty)
            sh.y = 0; // a query's empty point is the origin itself
        // the query shape lives in the arena
        auto g = cast(GShape*) ar.alloc(GShape.sizeof, GShape.alignof);
        *g = sh;
        if (sh.xs.length)
        {
            auto xs = cast(double*) ar.alloc(sh.xs.length * double.sizeof, double.alignof);
            auto ys = cast(double*) ar.alloc(sh.ys.length * double.sizeof, double.alignof);
            auto re = cast(uint*) ar.alloc(sh.ringEnd.length * uint.sizeof + 4, uint.alignof);
            xs[0 .. sh.xs.length] = sh.xs[];
            ys[0 .. sh.ys.length] = sh.ys[];
            re[0 .. sh.ringEnd.length] = sh.ringEnd[];
            g.xs = xs[0 .. sh.xs.length];
            g.ys = ys[0 .. sh.ys.length];
            g.ringEnd = re[0 .. sh.ringEnd.length];
        }
        sh.free();
        auto n = mk(QK.gshape);
        n.field = fi;
        n.lev = cast(int) gp;
        n.s = v;
        n.gs = g;
        if (fi < 0)
            n.kind = QK.none;
        return attrsAfter(n);
    }

    /// At `[`: is the bracket a `[VECTOR_RANGE ...]`?
    bool isVectorRange() @nogc nothrow
    {
        size_t e = p + 1;
        while (e < q.length && isWs(q[e]))
            e++;
        immutable s = e;
        while (e < q.length && isWordChar(q[e]))
            e++;
        return eqICKeyword(q[s .. e], "VECTOR_RANGE");
    }

    /// `@f:[VECTOR_RANGE radius $blob]` [`=>{$YIELD_DISTANCE_AS: n; $EPSILON: e}`]
    QNode* parseVRange(int fi, size_t at, scope const(char)[] name) @nogc nothrow
    {
        p++; // '['
        skipWs();
        lastStr = readWord();
        typeCheck(fi, FtType.vector, at, name);
        if (failed)
            return mk(QK.none);
        auto t = readTok(false);
        if (failed)
            return mk(QK.none);
        if (!t.present || !t.isNum)
        {
            syntaxAt(t.present ? t.at : p, t.present ? t.text : lastStr);
            return mk(QK.none);
        }
        if (t.val < 0)
        {
            char[48] nb = void;
            fail("SEARCH_QUERY_BAD", "Error parsing vector similarity query: negative radius (",
                    ftFmtNum(nb, t.val), ") given in a range query");
            return mk(QK.none);
        }
        skipWs();
        if (atEnd() || q[p] != '$')
        {
            syntaxAt(atEnd() ? t.at : p, atEnd() ? t.text : nearAt(p));
            return mk(QK.none);
        }
        immutable pat = p;
        p++;
        auto pn = readWord();
        lastStr = pn;
        skipWs();
        if (atEnd() || q[p] != ']')
        {
            syntaxAt(atEnd() ? pat : p, atEnd() ? pn : nearAt(p));
            return mk(QK.none);
        }
        p++;
        auto blob = param(pn, pat);
        if (failed)
            return mk(QK.none);
        auto n = mk(QK.vrange);
        n.field = fi;
        n.radius = t.val;
        n.blob = blob;
        if (!checkBlob(fi, blob))
            return mk(QK.none);
        // optional attributes
        immutable save = p;
        skipWs();
        if (p + 1 < q.length && q[p] == '=' && q[p + 1] == '>')
        {
            size_t e = p + 2;
            while (e < q.length && isWs(q[e]))
                e++;
            if (e < q.length && q[e] == '{')
            {
                p = e;
                Attr[8] at8 = void;
                immutable na = parseAttrs(at8);
                if (failed)
                    return n;
                foreach (ref a; at8[0 .. na])
                {
                    if (eqICKeyword(a.name, "YIELD_DISTANCE_AS"))
                    {
                        if (!yieldName(a.value))
                            return n;
                        if (ny < yields.length)
                            yields[ny++] = VYield(a.value, n);
                    }
                    else if (eqICKeyword(a.name, "EPSILON") && fi >= 0
                            && ix.fields[fi].vec.algo == VAlgo.flat)
                    {
                        vecErr("SEARCH_OPTION_INVALID", "Invalid option");
                        return n;
                    }
                    else if (eqICKeyword(a.name, "EPSILON"))
                    {
                        double d;
                        if (!parseDouble(a.value, d) || !(d > 0))
                            {
                            vecErr("SEARCH_VALUE_BAD", "Invalid value was given");
                            return n;
                        }
                    }
                    else if (isVecAttr(a.name))
                        {
                            vecErr("SEARCH_OPTION_INVALID", "Invalid option");
                            return n;
                        }
                    else
                        {
                            fail("SEARCH_OPTION_INVALID", "Invalid attribute ", a.name);
                            return n;
                        }
                }
                return n;
            }
        }
        p = save;
        return n;
    }

    static struct Attr
    {
        const(char)[] name, value;
    }

    /// `{$name: value; ...}` at `{` (values: `$param`s resolved). Returns count.
    size_t parseAttrs(ref Attr[8] outA) @nogc nothrow
    {
        immutable open = p;
        p++;
        size_t n = 0;
        for (;;)
        {
            skipWs();
            if (atEnd())
            {
                syntaxAt(open, nearAt(open));
                return n;
            }
            if (q[p] == '}')
            {
                p++;
                return n;
            }
            if (q[p] == ';')
            {
                p++;
                continue;
            }
            if (q[p] != '$')
            {
                syntaxAt(p, nearAt(p));
                return n;
            }
            p++;
            auto nm = readWord();
            lastStr = nm;
            skipWs();
            if (atEnd() || q[p] != ':')
            {
                syntaxAt(atEnd() ? open : p, nearAt(p));
                return n;
            }
            p++;
            skipWs();
            immutable vs = p;
            while (p < q.length && q[p] != ';' && q[p] != '}' && !isWs(q[p]))
                p++;
            const(char)[] v = q[vs .. p];
            if (v.length == 0)
            {
                syntaxAt(p < q.length ? p : open, nearAt(p));
                return n;
            }
            if (v[0] == '$')
            {
                v = param(v[1 .. $], vs);
                if (failed)
                    return n;
            }
            lastStr = v;
            if (n < outA.length)
                outA[n++] = Attr(nm, v);
        }
    }

    static bool isVecAttr(scope const(char)[] nm) @nogc nothrow
    {
        return eqICKeyword(nm, "EF_RUNTIME") || eqICKeyword(nm, "EPSILON") || eqICKeyword(nm, "SEARCH_WINDOW_SIZE")
            || eqICKeyword(nm, "HYBRID_POLICY") || eqICKeyword(nm, "BATCH_SIZE")
            || eqICKeyword(nm, "YIELD_DISTANCE_AS");
    }

    void vecErr(scope const(char)[] code, scope const(char)[] what) @nogc nothrow
    {
        fail(code, what, " (Error parsing vector similarity parameters)");
    }

    /// A yielded distance may not shadow a schema attribute.
    bool yieldName(scope const(char)[] nm) @nogc nothrow
    {
        if (ix.fieldByAttr(nm) >= 0)
        {
            fail("SEARCH_INDEX_EXISTS", "Property `", nm, "` already exists in schema");
            return false;
        }
        return true;
    }

    bool checkBlob(int fi, scope const(char)[] blob) @nogc nothrow
    {
        if (fi < 0 || ix.fields[fi].type != FtType.vector)
            return false;
        immutable want = ix.fields[fi].vec.blobLen;
        if (blob.length == want)
            return true;
        import core.stdc.stdio : snprintf;

        char[160] b = void;
        immutable n = snprintf(b.ptr, b.length,
                "Error parsing vector similarity query: query vector blob size (%llu) does not match index's expected size (%llu).",
                cast(ulong) blob.length, cast(ulong) want);
        fail("SEARCH_QUERY_BAD", b[0 .. n]);
        return false;
    }

    /// `[KNN k @field $blob [opts] [AS name]]` [`=>{attrs}`] at `[`, to the end
    /// of the query. `star`: the filter before `=>` was `*`.
    void parseKnn(ref KnnSpec ks) @nogc nothrow
    {
        p++; // '['
        skipWs();
        immutable kwAt = p;
        auto kw = readWord();
        if (!eqICKeyword(kw, "KNN"))
        {
            syntaxAt(kwAt, kw.length ? kw : nearAt(kwAt));
            return;
        }
        lastStr = kw;
        auto t = readTok(false);
        if (failed)
            return;
        if (!t.present)
        {
            syntaxAt(p, lastStr);
            return;
        }
        if (!t.isNum || t.val < 0 || t.val != cast(long) t.val)
        {
            syntaxAt(t.at, t.text);
            return;
        }
        ks.k = cast(long) t.val;
        skipWs();
        if (atEnd() || q[p] != '@')
        {
            syntaxAt(atEnd() ? t.at : p, atEnd() ? t.text : nearAt(p));
            return;
        }
        immutable fat = p;
        p++;
        auto fname = readWord();
        lastStr = fname;
        immutable fi = ix.fieldByAttr(fname);
        {
            char[24] nb = void;
            import core.stdc.stdio : snprintf;

            immutable nn = snprintf(nb.ptr, nb.length, "%d", cast(int) fat);
            if (fi < 0)
                return fail("SEARCH_SYNTAX", "Unknown field at offset ", nb[0 .. nn], " near ", fname);
            if (ix.fields[fi].type != FtType.vector)
                return fail("SEARCH_SYNTAX", "Expected a VECTOR field at offset ", nb[0 .. nn],
                        " near ", fname);
        }
        ks.field = fi;
        skipWs();
        if (atEnd() || q[p] != '$')
        {
            syntaxAt(atEnd() ? fat : p, lastStr);
            return;
        }
        immutable pat = p;
        p++;
        auto pn = readWord();
        lastStr = pn;
        Attr[8] opts = void;
        size_t no = 0;
        for (;;)
        {
            skipWs();
            if (atEnd())
            {
                syntaxAt(pat, pn);
                return;
            }
            if (q[p] == ']')
            {
                p++;
                break;
            }
            immutable wAt = p;
            auto w = readWord();
            if (w.length == 0)
            {
                syntaxAt(wAt, nearAt(wAt));
                return;
            }
            lastStr = w;
            skipWs();
            if (eqICKeyword(w, "AS"))
            {
                if (atEnd() || !isWordChar(q[p]))
                {
                    syntaxAt(p < q.length ? p : wAt, lastStr);
                    return;
                }
                ks.asName = readWord();
                lastStr = ks.asName;
                skipWs();
                if (atEnd() || q[p] != ']')
                {
                    syntaxAt(atEnd() ? wAt : p, atEnd() ? lastStr : tokenAt(p));
                    return;
                }
                continue;
            }
            if (atEnd() || q[p] == ']')
            {
                syntaxAt(atEnd() ? wAt : p, lastStr);
                return;
            }
            immutable vs = p;
            while (p < q.length && !isWs(q[p]) && q[p] != ']')
                p++;
            const(char)[] v = q[vs .. p];
            if (v[0] == '$')
            {
                v = param(v[1 .. $], vs);
                if (failed)
                    return;
            }
            lastStr = q[vs .. p];
            if (no < opts.length)
                opts[no++] = Attr(w, v);
        }
        // optional `=>{attributes}`
        Attr[8] attrs = void;
        size_t na = 0;
        skipWs();
        if (p + 1 < q.length && q[p] == '=' && q[p + 1] == '>')
        {
            size_t e = p + 2;
            while (e < q.length && isWs(q[e]))
                e++;
            if (e < q.length && q[e] == '{')
            {
                p = e;
                na = parseAttrs(attrs);
                if (failed)
                    return;
            }
        }
        skipWs();
        if (!atEnd())
        {
            if (q[p] == '@')
            {
                size_t e = p + 1;
                while (e < q.length && isWordChar(q[e]))
                    e++;
                syntaxAt(p, q[p + 1 .. e]);
            }
            else
                syntaxAt(p, nearAt(p));
            return;
        }
        auto blob = param(pn, pat);
        if (failed)
            return;
        ks.blob = blob;
        ks.blobName = pn;
        // semantics
        bool hasBatch;
        uint given; // EF_RUNTIME, HYBRID_POLICY, BATCH_SIZE: once each
        foreach (pass; 0 .. 2)
            foreach (ref a; pass == 0 ? opts[0 .. no] : attrs[0 .. na])
            {
                if (ix.fields[fi].vec.algo == VAlgo.flat
                        && (eqICKeyword(a.name, "EF_RUNTIME") || eqICKeyword(a.name, "EPSILON")))
                    return vecErr("SEARCH_OPTION_INVALID", "Invalid option");
                immutable bit = eqICKeyword(a.name, "EF_RUNTIME") ? 1 : ks.star ? 0
                    : eqICKeyword(a.name, "HYBRID_POLICY") ? 2 : eqICKeyword(a.name, "BATCH_SIZE") ? 4 : 0;
                if (given & bit)
                    return vecErr("SEARCH_PARAM_DUP", "Parameter was specified twice");
                given |= bit;
                if (eqICKeyword(a.name, "EF_RUNTIME") || eqICKeyword(a.name, "SEARCH_WINDOW_SIZE"))
                {
                    long v;
                    if (!parseLong(a.value, v) || v <= 0)
                        return vecErr("SEARCH_VALUE_BAD", "Invalid value was given");
                    ks.efr = v;
                }
                else if (eqICKeyword(a.name, "EPSILON"))
                    return fail("SEARCH_RANGE_ATTR_NON_RANGE",
                            "range query attributes were sent for a non-range query (Error parsing vector similarity parameters)");
                else if (eqICKeyword(a.name, "HYBRID_POLICY") || eqICKeyword(a.name, "BATCH_SIZE"))
                {
                    if (ks.star)
                        return fail("SEARCH_HYBRID_ATTR_NON_HYBRID",
                                "hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)");
                    if (eqICKeyword(a.name, "HYBRID_POLICY"))
                    {
                        if (eqICKeyword(a.value, "ADHOC_BF"))
                            ks.policy = 1;
                        else if (eqICKeyword(a.value, "BATCHES"))
                            ks.policy = 2;
                        else
                            return vecErr("SEARCH_HYBRID_POLICY_BAD", "invalid hybrid policy was given");
                    }
                    else
                    {
                        long v;
                        if (!parseLong(a.value, v) || v <= 0)
                            return vecErr("SEARCH_VALUE_BAD", "Invalid value was given");
                        ks.batch = v;
                        hasBatch = true;
                    }
                }
                else if (pass == 1 && eqICKeyword(a.name, "YIELD_DISTANCE_AS"))
                    ks.yieldName = a.value;
                else if (pass == 0)
                    return vecErr("SEARCH_OPTION_INVALID", "Invalid option");
                else
                    return fail("SEARCH_OPTION_INVALID", "Invalid attribute ", a.name);
            }
        if (ks.policy == 1 && hasBatch)
            return vecErr("SEARCH_ADHOC_BATCH_SIZE_IRRELEVANT",
                    "'batch size' is irrelevant for the selected policy");
        if (ks.policy == 1 && given & 1)
            return vecErr("SEARCH_ADHOC_EF_RUNTIME_IRRELEVANT",
                    "'EF_RUNTIME' is irrelevant for the selected policy");
        if (ks.asName.length && ks.yieldName.length)
            return fail("SEARCH_FIELD_DUP", "Distance field was specified twice for vector query: ",
                    ks.asName, " and ", ks.yieldName);
        auto nm = ks.asName.length ? ks.asName : ks.yieldName;
        if (nm.length && !yieldName(nm))
            return;
        if (!checkBlob(fi, blob))
            return;
    }

    // `[lo hi]` (and `[v]` from dialect 2). The syntax-error offsets follow
    // where redis:8 reports them: dialect 1 rejects a bad bound at the bound;
    // dialect 2 reads a leading word as a term and fails one token later.
    /// `@f:[lon lat radius` read: the unit and `]`, then the checks (unit,
    /// lat/lon, radius — redis:8's order).
    QNode* parseGeoTail(int fi, ref Tok t1, ref Tok t2, ref Tok t3) @nogc nothrow
    {
        import dreads.ftgeo : geoUnitFactor, geoUnitName;

        skipWs();
        if (atEnd())
        {
            syntaxAt(t3.at, t3.text);
            return mk(QK.none);
        }
        const(char)[] unit;
        size_t uat = p;
        if (q[p] == '$')
        {
            p++;
            auto pn = readWord();
            lastStr = pn;
            if (dialect < 2)
            {
                syntaxAt(uat, pn);
                return mk(QK.none);
            }
            unit = param(pn, uat);
            if (failed)
                return mk(QK.none);
        }
        else if (dialect >= 2 && q[p] == '"')
        {
            // dialect 2: a quoted unit
            immutable s0 = ++p;
            while (p < q.length && q[p] != '"')
                p++;
            unit = q[s0 .. p];
            if (p < q.length)
                p++;
            lastStr = unit;
        }
        else
        {
            immutable s0 = p;
            while (p < q.length && (isWordChar(q[p]) || (dialect >= 2 && (q[p] == '.'
                    || q[p] == '-' || q[p] == '+') && s0 < p && q[s0] >= '0' && q[s0] <= '9')))
                p++;
            unit = q[s0 .. p];
            if (unit.length == 0)
            {
                syntaxAt(p, lastStr);
                return mk(QK.none);
            }
            lastStr = unit;
            double dummy;
            if (dialect < 2 && parseDouble(unit, dummy))
            {
                // dialect 1: a number is no unit (dialect 2: an invalid one)
                syntaxAt(s0, unit);
                return mk(QK.none);
            }
        }
        // after the unit: blanks and punctuation, then `]`
        while (p < q.length && (isWs(q[p]) || (isQuerySep(q[p]) && q[p] != ']')))
            p++;
        if (atEnd())
        {
            syntaxAt(uat, unit);
            return mk(QK.none);
        }
        if (q[p] != ']')
        {
            immutable s0 = p;
            while (p < q.length && !isWs(q[p]) && q[p] != ']')
                p++;
            syntaxAt(s0, q[s0 .. p]);
            return mk(QK.none);
        }
        p++;
        foreach (t; [t1, t2, t3])
            if (t.bad)
            {
                badParam(t);
                return mk(QK.none);
            }
        double f;
        if (!geoUnitFactor(unit, f))
        {
            fail("SEARCH_SYNTAX", "Invalid GeoFilter unit");
            return mk(QK.none);
        }
        if (t1.val < -180 || t1.val > 180 || t2.val < -90 || t2.val > 90)
        {
            fail("SEARCH_SYNTAX", "Invalid GeoFilter lat/lon");
            return mk(QK.none);
        }
        if (t3.val <= 0)
        {
            fail("SEARCH_SYNTAX", "Invalid GeoFilter radius");
            return mk(QK.none);
        }
        auto n = mk(QK.geo);
        n.field = fi;
        n.lo = t1.val;
        n.hi = t2.val;
        n.radius = t3.val;
        n.s = geoUnitName(unit);
        return n;
    }

    QNode* parseRange(int fi) @nogc nothrow
    {
        p++; // '['
        auto t1 = readTok(true);
        if (failed)
            return mk(QK.none);
        if (!t1.present)
        {
            syntaxAt(p < q.length ? p : (p ? p - 1 : 0), lastStr);
            return mk(QK.none);
        }
        if (!t1.isNum && !t1.bad)
        {
            if (dialect < 2 || t1.ex || t1.isParam)
            {
                syntaxAt(t1.at, t1.text);
                return mk(QK.none);
            }
            skipWs();
            if (atEnd() || q[p] == ']')
            {
                syntaxAt(atEnd() ? t1.at : p, t1.text);
                return mk(QK.none);
            }
            auto t2 = readTok(true);
            if (failed)
                return mk(QK.none);
            if (t2.present && t2.isNum)
            {
                skipWs();
                if (!atEnd() && q[p] != ']')
                {
                    // a third token: the error names it
                    auto t3 = readTok(true);
                    if (!failed)
                        syntaxAt(t3.present ? t3.at : p, t3.present ? t3.text : lastStr);
                }
                else
                    syntaxAt(atEnd() ? t2.at : p, t2.text);
            }
            else
                syntaxAt(t2.present ? t2.at : p, t2.present ? t2.text : lastStr);
            return mk(QK.none);
        }
        skipWs();
        if (!atEnd() && q[p] == ']' && dialect >= 2)
        {
            p++;
            if (t1.bad)
            {
                fail("SEARCH_PARSE_ARGS", "Bad lower range: ", t1.pval);
                return mk(QK.none);
            }
            auto n = mk(QK.num);
            n.field = fi;
            n.lo = n.hi = t1.val;
            n.loEx = n.hiEx = t1.ex;
            if (fi < 0)
                n.kind = dialect < 2 ? QK.empty : QK.none; // dialect 1: an unknown field's atom vanishes
            return n;
        }
        auto t2 = readTok(true);
        if (failed)
            return mk(QK.none);
        if (!t2.present)
        {
            // `]` too early, or the query ended
            syntaxAt(atEnd() ? t1.at : p, atEnd() ? t1.text : lastStr);
            return mk(QK.none);
        }
        if (!t2.isNum && !t2.bad)
        {
            syntaxAt(t2.at, t2.text);
            return mk(QK.none);
        }
        skipWs();
        if (atEnd())
        {
            syntaxAt(t2.at, t2.text);
            return mk(QK.none);
        }
        if (q[p] != ']')
        {
            auto t3 = readTok(true);
            if (failed)
                return mk(QK.none);
            if (!t3.present || (!t3.isNum && !t3.bad) || (dialect >= 2 && (t1.ex || t2.ex)))
            {
                // (dialect 2: an exclusive bound makes it a numeric range)
                syntaxAt(t3.present ? t3.at : p, t3.present ? t3.text : lastStr);
                return mk(QK.none);
            }
            return parseGeoTail(fi, t1, t2, t3);
        }
        p++;
        if (t1.bad || t2.bad)
        {
            fail("SEARCH_PARSE_ARGS", t1.bad ? "Bad lower range: " : "Bad upper range: ",
                    t1.bad ? t1.pval : t2.pval);
            return mk(QK.none);
        }
        auto n = mk(QK.num);
        n.field = fi;
        n.lo = t1.val;
        n.hi = t2.val;
        n.loEx = t1.ex;
        n.hiEx = t2.ex;
        if (fi < 0)
            n.kind = dialect < 2 ? QK.empty : QK.none; // dialect 1: an unknown field's atom vanishes
        return n;
    }
}

/// The match-all query: `*` alone, or (dialect 2+) `(*)`.
private bool isStarQuery(scope const(char)[] q, int dialect) @nogc nothrow pure @safe
{
    size_t a = 0, b = q.length;
    while (a < b && isWs(q[a]))
        a++;
    while (b > a && isWs(q[b - 1]))
        b--;
    auto t = q[a .. b];
    if (t == "*")
        return true;
    if (dialect >= 2 && t.length >= 3 && t[0] == '(' && t[$ - 1] == ')')
    {
        size_t i = 1, j = t.length - 1;
        while (i < j && isWs(t[i]))
            i++;
        while (j > i && isWs(t[j - 1]))
            j--;
        return t[i .. j] == "*";
    }
    return false;
}

/// Punctuation a query treats as a word separator (like a blank).
private bool isQuerySep(char c) @nogc nothrow pure @safe
{
    switch (c)
    {
    case '!', '#', '&', '\'', '+', ',', '.', '/', '<', '=', '>', '?', '^', '`':
        return true;
    default:
        return false;
    }
}

private bool isWordChar(char c) @nogc nothrow pure @safe
{
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
        || c == '_' || c >= 0x80;
}

// ------------------------------------------------------------------ evaluation

/// Sorted, unique doc ids (arena-owned).
private alias IdSet = const(uint)[];

/// `ids` without the documents whose key has expired (not yet reaped).
private IdSet dropExpired(FtIndex* ix, IdSet ids, ref Arena ar) @nogc nothrow @trusted
{
    if (ix.withTtl == 0 || ids.length == 0)
        return ids;
    import dreads.det : detNow = now;

    immutable now = detNow();
    size_t bad;
    foreach (id; ids)
        if (id < ix.expAt.n && ix.expAt[id] && ix.expAt[id] <= now)
            bad++;
    if (bad == 0)
        return ids;
    auto o = ar.allocArray!uint(ids.length - bad + 1);
    size_t n = 0;
    foreach (id; ids)
        if (!(id < ix.expAt.n && ix.expAt[id] && ix.expAt[id] <= now))
            o[n++] = id;
    return o[0 .. n];
}

private IdSet allIds(FtIndex* ix, ref Arena ar) @nogc nothrow @trusted
{
    auto out_ = ar.allocArray!uint(ix.numDocs ? cast(size_t) ix.numDocs : 1);
    size_t n = 0;
    foreach (i; 0 .. ix.keyOf.n)
        if (ix.keyOf[i].ptr !is null)
            out_[n++] = cast(uint) i;
    return out_[0 .. n];
}

private IdSet intersect(IdSet a, IdSet b, ref Arena ar) @nogc nothrow @trusted
{
    auto out_ = ar.allocArray!uint((a.length < b.length ? a.length : b.length) + 1);
    size_t i, j, n;
    while (i < a.length && j < b.length)
    {
        if (a[i] < b[j])
            i++;
        else if (a[i] > b[j])
            j++;
        else
        {
            out_[n++] = a[i];
            i++;
            j++;
        }
    }
    return out_[0 .. n];
}

private IdSet unite(IdSet a, IdSet b, ref Arena ar) @nogc nothrow @trusted
{
    if (a.length == 0)
        return b;
    if (b.length == 0)
        return a;
    auto out_ = ar.allocArray!uint(a.length + b.length);
    size_t i, j, n;
    while (i < a.length || j < b.length)
    {
        if (j >= b.length || (i < a.length && a[i] < b[j]))
            out_[n++] = a[i++];
        else if (i >= a.length || b[j] < a[i])
            out_[n++] = b[j++];
        else
        {
            out_[n++] = a[i];
            i++;
            j++;
        }
    }
    return out_[0 .. n];
}

private IdSet minus(IdSet a, IdSet b, ref Arena ar) @nogc nothrow @trusted
{
    auto out_ = ar.allocArray!uint(a.length + 1);
    size_t i, j, n;
    while (i < a.length)
    {
        while (j < b.length && b[j] < a[i])
            j++;
        if (j < b.length && b[j] == a[i])
            i++;
        else
            out_[n++] = a[i++];
    }
    return out_[0 .. n];
}

private bool inRange(double v, double lo, double hi, bool loEx, bool hiEx) @nogc nothrow pure @safe
{
    if (v != v)
        return false;
    if (loEx ? !(v > lo) : !(v >= lo))
        return false;
    if (hiEx ? !(v < hi) : !(v <= hi))
        return false;
    return true;
}

private IdSet numRange(FtIndex* ix, int fi, double lo, double hi, bool loEx, bool hiEx,
        ref Arena ar) @nogc nothrow @trusted
{
    auto f = &ix.fields[fi];
    if (f.nums is null || (f.flags & FF_NOINDEX))
        return null;
    auto col = (*f.nums)[];
    auto out_ = ar.allocArray!uint(col.length + 1);
    size_t n = 0;
    auto more = f.more !is null ? (*f.more)[] : null;
    foreach (i, v; col)
    {
        if (ix.keyOf[i].ptr is null)
            continue;
        bool hit = inRange(v, lo, hi, loEx, hiEx);
        if (!hit && i < more.length)
            foreach (x; more[i])
                if (inRange(x, lo, hi, loEx, hiEx))
                {
                    hit = true;
                    break;
                }
        if (hit)
            out_[n++] = cast(uint) i;
    }
    return out_[0 .. n];
}

/// The documents whose GEO `fi` lies within `radius` `unit` of (lon, lat).
/// A center beyond the geohash latitude band matches nothing (redis:8).
private IdSet geoSet(FtIndex* ix, int fi, double lon, double lat, double radius,
        scope const(char)[] unit, ref Arena ar) @nogc nothrow @trusted
{
    import dreads.ftgeo : geoUnitFactor, geoWithin, GEO_LAT_LIMIT;

    auto f = &ix.fields[fi];
    if (f.geo is null || (f.flags & FF_NOINDEX))
        return null;
    if (!(lat >= -GEO_LAT_LIMIT && lat <= GEO_LAT_LIMIT))
        return null;
    double fac;
    if (!geoUnitFactor(unit, fac))
        return null;
    immutable meters = radius * fac;
    auto col = (*f.geo)[];
    immutable nd = col.length / 2;
    auto out_ = ar.allocArray!uint(nd + 1);
    size_t n = 0;
    auto more = f.more !is null ? (*f.more)[] : null;
    foreach (i; 0 .. nd)
    {
        immutable clon = col[2 * i];
        if (clon != clon || ix.keyOf[i].ptr is null)
            continue;
        bool hit = geoWithin(lon, lat, meters, clon, col[2 * i + 1]);
        if (!hit && i < more.length)
            for (size_t k = 0; k + 1 < more[i].length; k += 2)
                if (geoWithin(lon, lat, meters, more[i][k], more[i][k + 1]))
                {
                    hit = true;
                    break;
                }
        if (hit)
            out_[n++] = cast(uint) i;
    }
    return out_[0 .. n];
}

/// The documents whose GEOSHAPE satisfies the node's predicate.
private IdSet shapeSet(FtIndex* ix, QNode* nd, ref Arena ar) @nogc nothrow @trusted
{
    import dreads.ftgeo : GPred, shapeRelate;

    auto f = &ix.fields[nd.field];
    if (f.shapes is null || (f.flags & FF_NOINDEX) || nd.gs is null)
        return null;
    auto col = (*f.shapes)[];
    auto out_ = ar.allocArray!uint(col.length + 1);
    size_t n = 0;
    foreach (i, sp; col)
        if (sp !is null && ix.keyOf[i].ptr !is null
                && shapeRelate(*sp, *nd.gs, cast(GPred) nd.lev, !f.flat))
            out_[n++] = cast(uint) i;
    return out_[0 .. n];
}

private IdSet tagSet(FtIndex* ix, ref const QNode nd, ref Arena ar) @nogc nothrow @trusted
{
    auto f = &ix.fields[nd.field];
    IdSet acc;
    immutable cs = (f.flags & FF_CASESENS) != 0;
    foreach (ref t; nd.tags)
    {
        // normalize the query value like the indexed ones (trim + case)
        auto s = t.s;
        char[] norm = ar.allocArray!char(s.length + 1);
        foreach (k, ch; s)
            norm[k] = cs ? ch : lowerA(ch);
        auto key = norm[0 .. s.length];
        if (t.mode == TagMode.exact)
        {
            if (auto ps = f.tags.get(key))
                acc = unite(acc, ps.ids[], ar);
            continue;
        }
        if (t.mode == TagMode.prefix && key.length < 2)
            continue; // below the minimum prefix length (MINPREFIX 2)
        // wildcard: walk the field's tag dictionary
        foreach (tk, ref ps; *f.tags)
        {
            bool hit;
            final switch (t.mode)
            {
            case TagMode.exact:
                break;
            case TagMode.prefix:
                hit = tk.length >= key.length && tk[0 .. key.length] == key;
                break;
            case TagMode.suffix:
                hit = tk.length >= key.length && tk[$ - key.length .. $] == key;
                break;
            case TagMode.infix:
                hit = false;
                if (tk.length >= key.length)
                    foreach (st; 0 .. tk.length - key.length + 1)
                        if (tk[st .. st + key.length] == key)
                        {
                            hit = true;
                            break;
                        }
                break;
            }
            if (hit)
                acc = unite(acc, ps.ids[], ar);
        }
    }
    return acc;
}

/// Query-wide evaluation context.
private struct EvalCtx
{
    FtIndex* ix;
    Arena* ar;
    // every live document, built on first use: only `*`, a NOT, an optional
    // clause or an estimate needs it, and building it is O(index) per query
    private IdSet univ_;
    private bool univDone;

    @property IdSet universe() @nogc nothrow @trusted
    {
        if (!univDone)
        {
            univ_ = allIds(ix, *ar);
            univDone = true;
        }
        return univ_;
    }
    int slop = -1; // SLOP (query-wide; -1 = none)
    bool inorder; // INORDER
    MVec!uint pa, pb; // position scratch
    MVec!uint lists; // flattened position lists (window checks)
    MVec!uint starts;

    void free() @nogc nothrow
    {
        pa.free();
        pb.free();
        lists.free();
        starts.free();
    }
}

private bool contains(IdSet s, uint id) @nogc nothrow
{
    size_t lo = 0, hi = s.length;
    while (lo < hi)
    {
        immutable mid = (lo + hi) / 2;
        if (s[mid] < id)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo < s.length && s[lo] == id;
}

/// Posting `p` read for a query: every entry's doc into `edocs` (dead ones
/// too, in order) and each block's first index into `bstart`; returns the
/// live docs whose entry carries a field of `mask` (edocs itself when every
/// entry qualifies — the common case).
private IdSet postingIds(ref const TPost p, uint mask, ref Arena ar, out const(uint)[] edocs,
        out const(uint)* bstart) @nogc nothrow @trusted
{
    auto ed = ar.allocArray!uint(p.n + 1);
    auto bs = ar.allocArray!uint(p.blk.n + 1);
    size_t k = 0;
    bool all = true;
    foreach (bi, ref b; p.blk[])
    {
        bs[bi] = cast(uint) k;
        if (bi + 2 < p.blk.n) // (blocks are separate allocations: hide the next misses)
            prefetchRead(p.blk[bi + 2].data);
        pbDocsAll(b, ed.ptr + k);
        if (all)
        {
            auto v = pbCols(b);
            if (v.mm != 0 || !(v.m & mask))
                all = false;
        }
        k += b.n;
    }
    bs[p.blk.n] = cast(uint) k;
    foreach (ref e; p.tail[])
    {
        ed[k++] = e.doc;
        if (!(e.mask & mask))
            all = false;
    }
    edocs = ed[0 .. k];
    bstart = bs.ptr;
    if (all)
        return ed[0 .. k]; // (a 0 delta only follows a dead entry: none here)
    // filter: the mask of each entry, through its block's columns
    auto out_ = ar.allocArray!uint(k + 1);
    size_t n = 0;
    size_t i = 0;
    foreach (bi, ref b; p.blk[])
    {
        auto v = pbCols(b);
        foreach (j; 0 .. b.n)
        {
            immutable d = ed[i + j];
            if ((v.mask(j) & mask) && (n == 0 || out_[n - 1] != d))
                out_[n++] = d;
        }
        i += b.n;
    }
    foreach (ref e; p.tail[])
        if ((e.mask & mask) && (n == 0 || out_[n - 1] != e.doc))
            out_[n++] = e.doc;
    return out_[0 .. n];
}

/// Dictionary terms matching a pattern node (prefix/suffix/infix/fuzzy),
/// lexicographic; prefix expansion stops at 200 terms (MAXEXPANSIONS).
private const(char)[][] patternTerms(TextIx* tx, QNode* nd, ref Arena ar) @nogc nothrow @trusted
{
    auto key = nd.s;
    MVec!(const(char)[]) hits;
    scope (exit)
        hits.free();
    if (nd.kind == QK.prefix && key.length < 2)
        return null; // MINPREFIX
    if (nd.kind == QK.prefix)
    {
        // the dictionary in byte order: the prefix's terms are one run of it
        import std.algorithm.sorting : sort;

        if (tx.sortedDirty)
        {
            tx.sortedIds.n = 0;
            foreach (t, ref id; tx.dict)
                tx.sortedIds.put(id);
            auto to = tx.termOf[];
            sort!((a, b) => cmpBytes(to[a], to[b]) < 0)(tx.sortedIds[]);
            tx.sortedDirty = false;
        }
        auto ids = tx.sortedIds[];
        size_t lo = 0, hi = ids.length;
        while (lo < hi)
        {
            immutable mid = (lo + hi) / 2;
            if (cmpBytes(tx.termOf[ids[mid]], key) < 0)
                lo = mid + 1;
            else
                hi = mid;
        }
        size_t e = lo;
        while (e < ids.length && e - lo < 200)
        {
            auto t = tx.termOf[ids[e]];
            if (t.length < key.length || t[0 .. key.length] != key)
                break;
            e++;
        }
        auto out_ = ar.allocArray!(const(char)[])(e - lo + 1);
        foreach (k; lo .. e)
            out_[k - lo] = ar.dupString(tx.termOf[ids[k]]);
        return out_[0 .. e - lo];
    }
    foreach (t, ref id; tx.dict)
    {
        // (`+stem` entries are dictionary terms too: a fuzzy or suffix
        // pattern reaches them, and they sort first)
        bool hit;
        switch (nd.kind)
        {
        case QK.prefix:
            hit = t.length >= key.length && t[0 .. key.length] == key;
            break;
        case QK.suffix:
            hit = t.length >= key.length && t[$ - key.length .. $] == key;
            break;
        case QK.infix:
            if (t.length >= key.length)
                foreach (st; 0 .. t.length - key.length + 1)
                    if (t[st .. st + key.length] == key)
                    {
                        hit = true;
                        break;
                    }
            break;
        case QK.fuzzy:
            hit = levWithin(t, key, nd.lev);
            break;
        default:
            break;
        }
        if (hit)
            hits.put(t);
    }
    import std.algorithm.sorting : sort;

    sort!((a, b) => cmpBytes(a, b) < 0)(hits[]);
    auto n = hits.n;
    if (nd.kind == QK.prefix && n > 200)
        n = 200;
    auto out_ = ar.allocArray!(const(char)[])(n + 1);
    foreach (k; 0 .. n)
        out_[k] = ar.dupString(hits[k]);
    return out_[0 .. n];
}

private bool toCodePoints(scope const(char)[] s, ref dchar[256] o, out size_t n) @nogc nothrow @trusted
{
    size_t i = 0;
    while (i < s.length)
    {
        if (n == o.length)
            return false;
        immutable c0 = cast(ubyte) s[i];
        size_t len = c0 < 0x80 ? 1 : (c0 & 0xE0) == 0xC0 ? 2 : (c0 & 0xF0) == 0xE0 ? 3 : (c0 & 0xF8) == 0xF0 ? 4 : 1;
        if (i + len > s.length)
            len = 1;
        dchar cp = len == 1 ? c0 : len == 2 ? (c0 & 0x1F) : len == 3 ? (c0 & 0x0F) : (c0 & 0x07);
        foreach (k; 1 .. len)
            cp = (cp << 6) | (s[i + k] & 0x3F);
        o[n++] = cp;
        i += len;
    }
    return true;
}

private int cmpBytes(scope const(char)[] a, scope const(char)[] b) @nogc nothrow pure @safe
{
    immutable m = a.length < b.length ? a.length : b.length;
    foreach (k; 0 .. m)
        if (a[k] != b[k])
            return cast(ubyte) a[k] < cast(ubyte) b[k] ? -1 : 1;
    return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
}

/// Levenshtein distance of a and b <= d, over code points.
private bool levWithin(scope const(char)[] sa, scope const(char)[] sb, int d) @nogc nothrow @trusted
{
    dchar[256] ab = void, bb = void;
    size_t la, lb;
    if (!toCodePoints(sa, ab, la) || !toCodePoints(sb, bb, lb))
        return false;
    auto a = ab[0 .. la];
    auto b = bb[0 .. lb];
    if ((la > lb ? la - lb : lb - la) > d)
        return false;
    if (lb > 255)
        return false;
    int[256] prev = void, cur = void;
    foreach (j; 0 .. lb + 1)
        prev[j] = cast(int) j;
    foreach (i; 1 .. la + 1)
    {
        cur[0] = cast(int) i;
        int rowMin = cur[0];
        foreach (j; 1 .. lb + 1)
        {
            immutable cost = a[i - 1] == b[j - 1] ? 0 : 1;
            int v = prev[j - 1] + cost;
            if (prev[j] + 1 < v)
                v = prev[j] + 1;
            if (cur[j - 1] + 1 < v)
                v = cur[j - 1] + 1;
            cur[j] = v;
            if (v < rowMin)
                rowMin = v;
        }
        if (rowMin > d)
            return false;
        prev[0 .. lb + 1] = cur[0 .. lb + 1];
    }
    return prev[lb] <= d;
}

/// Positions in `doc` of every term leaf under `nd` (sorted, unique) into pa.
private void positionsOf(ref EvalCtx c, QNode* nd, uint doc, ref MVec!uint outp) @nogc nothrow @trusted
{
    auto tx = c.ix.txt;
    void leaf(const(char)[] term, uint mask)
    {
        auto id = tx.dict.get(term);
        if (id is null)
            return;
        auto p = &tx.posts[*id];
        TEnt e;
        if (!tx.find(*p, doc, e) || !(e.mask & mask))
            return;
        MVec!uint tmp;
        fwdPositions(tx.fwd[doc], *id, tmp);
        foreach (x; tmp[])
            outp.put(x);
        tmp.free();
    }

    void walk(QNode* n)
    {
        switch (n.kind)
        {
        case QK.term:
            if (n.tp !is null)
            {
                // (the posting evalNode resolved, through its cursor)
                TEnt e;
                if (cursorFind(tx, n, doc, e) && (e.mask & n.mask))
                    fwdAppend(tx.fwd[doc], cast(uint)(n.tp - &tx.posts[0]), outp); // (its term id)
                break;
            }
            leaf(n.s, n.mask);
            break;
        case QK.prefix, QK.suffix, QK.infix, QK.fuzzy:
            // (an expansion reads its first term holding the document)
            foreach (t; n.terms)
            {
                immutable before = outp.n;
                leaf(t, n.mask);
                if (outp.n > before)
                    break;
            }
            break;
        case QK.tunion, QK.or, QK.and, QK.phrase:
            // (only what matches the document: a union's other branches
            // hold no part of its record)
            foreach (k; n.kids)
                if (k.kind == QK.term || contains(k.set, doc))
                    walk(k);
            break;
        case QK.opt:
            if (n.a !is null && contains(n.a.set, doc))
                walk(n.a);
            break;
        default:
            break;
        }
    }

    outp.n = 0;
    walk(nd);
    import std.algorithm.sorting : sort;

    sort(outp[]);
    size_t w = 0;
    foreach (i; 0 .. outp.n)
        if (w == 0 || outp[w - 1] != outp[i])
            outp[w++] = outp[i];
    outp.n = w;
}

private bool hasPositions(QNode* n) @nogc nothrow
{
    switch (n.kind)
    {
    case QK.term, QK.tunion, QK.phrase, QK.prefix, QK.suffix, QK.infix, QK.fuzzy:
        return true;
    case QK.and, QK.or:
        foreach (k; n.kids)
            if (hasPositions(k))
                return true;
        return false;
    default:
        return false;
    }
}

/// Do the kids' positions in `doc` fit within `slop` intervening words
/// (in query order when `inorder`)?
private bool windowOk(ref EvalCtx c, QNode*[] kids, uint doc, int slop, bool inorder) @nogc nothrow @trusted
{
    c.lists.n = 0;
    c.starts.n = 0;
    foreach (k; kids)
    {
        // an optional word takes part when the document has it
        if (k.kind == QK.opt)
        {
            if (!contains(k.a.set, doc))
                continue;
            k = k.a;
        }
        // (redis:8 lets a TAG / NUMERIC clause through the window when its
        // iterator is a single one — e.g. a range inside one node of its
        // numeric tree; a range spanning nodes fails. Not emulated: they pass.)
        if (k.kind == QK.not || !hasPositions(k))
            continue;
        positionsOf(c, k, doc, c.pa);
        if (c.pa.n == 0)
            return false;
        c.starts.put(cast(uint) c.lists.n);
        foreach (x; c.pa[])
            c.lists.put(x);
    }
    immutable nk = c.starts.n;
    if (nk <= 1)
        return true;
    c.starts.put(cast(uint) c.lists.n);
    auto L = c.lists[];
    auto S = c.starts[];
    long best = long.max;
    if (inorder)
    {
        foreach (i0; S[0] .. S[1])
        {
            uint prev = L[i0];
            bool ok = true;
            foreach (k; 1 .. nk)
            {
                // smallest position >= prev in list k (a repeated word may
                // reuse one position — redis:8 matches "dog dog" on one dog)
                size_t lo = S[k], hi = S[k + 1];
                while (lo < hi)
                {
                    immutable mid = (lo + hi) / 2;
                    if (L[mid] < prev)
                        lo = mid + 1;
                    else
                        hi = mid;
                }
                if (lo >= S[k + 1])
                {
                    ok = false;
                    break;
                }
                prev = L[lo];
            }
            if (!ok)
                break;
            immutable span = cast(long) prev - L[i0];
            if (span < best)
                best = span;
        }
    }
    else
    {
        // minimal window holding one position of every list
        MVec!ulong ev; // (pos << 8) | list
        scope (exit)
            ev.free();
        foreach (k; 0 .. nk)
            foreach (i; S[k] .. S[k + 1])
                ev.put((cast(ulong) L[i] << 8) | k);
        import std.algorithm.sorting : sort;

        sort(ev[]);
        uint[256] cnt = 0;
        size_t have = 0, lo = 0;
        foreach (hi; 0 .. ev.n)
        {
            immutable kh = cast(size_t)(ev[hi] & 0xFF);
            if (cnt[kh]++ == 0)
                have++;
            while (have == nk)
            {
                immutable span = cast(long)(ev[hi] >> 8) - cast(long)(ev[lo] >> 8);
                if (span < best)
                    best = span;
                immutable kl = cast(size_t)(ev[lo] & 0xFF);
                if (--cnt[kl] == 0)
                    have--;
                lo++;
            }
        }
    }
    if (best == long.max)
        return false;
    return best - cast(long)(nk - 1) <= slop;
}

/// Keep the docs of `s` whose kids' positions satisfy the window.
private IdSet windowFilter(ref EvalCtx c, IdSet s, QNode*[] kids, int slop, bool inorder) @nogc nothrow @trusted
{
    if (c.ix.txt is null)
        return s;
    auto out_ = c.ar.allocArray!uint(s.length + 1);
    size_t n = 0;
    auto tx = c.ix.txt;
    // each candidate reads its forward blob (a separate allocation, ~4 cache
    // lines): fetch the ones a few documents ahead while this one is checked
    enum ahead = 16;
    foreach (i, d; s)
    {
        if (i + ahead < s.length)
        {
            immutable nd = s[i + ahead];
            if (nd < tx.fwd.n)
                if (auto fb = tx.fwd[nd])
                    foreach (l; 0 .. 4)
                        prefetchRead(fb + 64 * l);
        }
        if (windowOk(c, kids, d, slop, inorder))
            out_[n++] = d;
    }
    return out_[0 .. n];
}

private IdSet evalNode(ref EvalCtx c, QNode* nd) @nogc nothrow @trusted
{
    auto ix = c.ix;
    IdSet r;
    final switch (nd.kind)
    {
    case QK.none, QK.empty:
        r = null;
        break;
    case QK.all:
        r = c.universe;
        break;
    case QK.tag:
        // (dialect 1: a field of another type matches nothing)
        if (ix.fields[nd.field].type == FtType.tag)
            r = tagSet(ix, *nd, *c.ar);
        break;
    case QK.num:
        if (ix.fields[nd.field].type == FtType.numeric)
            r = numRange(ix, nd.field, nd.lo, nd.hi, nd.loEx, nd.hiEx, *c.ar);
        break;
    case QK.geo:
        if (ix.fields[nd.field].type == FtType.geo)
            r = geoSet(ix, nd.field, nd.lo, nd.hi, nd.radius, nd.s, *c.ar);
        break;
    case QK.missing:
        r = ix.fields[nd.field].miss.ids[];
        break;
    case QK.gshape:
        r = shapeSet(ix, nd, *c.ar);
        break;
    case QK.and:
        {
            IdSet acc;
            bool first = true;
            foreach (k; nd.kids)
            {
                auto s = evalNode(c, k);
                acc = first ? s : intersect(acc, s, *c.ar);
                first = false;
            }
            // positional constraints: the group's own attributes, else SLOP/INORDER
            immutable sl = nd.slop >= 0 ? nd.slop : c.slop;
            immutable io = nd.slop >= 0 ? nd.inorder : c.inorder;
            if (acc.length && (sl >= 0 || io))
                acc = windowFilter(c, acc, nd.kids, sl >= 0 ? sl : int.max, io);
            r = acc;
            break;
        }
    case QK.or, QK.tunion:
        foreach (k; nd.kids)
            r = unite(r, evalNode(c, k), *c.ar);
        break;
    case QK.not:
        r = minus(c.universe, evalNode(c, nd.a), *c.ar);
        break;
    case QK.opt:
        cast(void) evalNode(c, nd.a);
        r = c.universe;
        break;
    case QK.vrange:
        r = vrangeEval(ix, nd, *c.ar);
        break;
    case QK.term:
        nd.tp = null;
        nd.cb = uint.max;
        if (ix.txt !is null)
            if (auto p = ix.txt.post(nd.s))
            {
                r = postingIds(*p, nd.mask, *c.ar, nd.edocs, nd.bstart);
                nd.tcur = 0;
                nd.cbeg = nd.cend = 0;
                nd.tp = p;
            }
        break;
    case QK.phrase:
        {
            IdSet acc;
            bool first = true;
            foreach (k; nd.kids)
            {
                auto s = evalNode(c, k);
                acc = first ? s : intersect(acc, s, *c.ar);
                first = false;
            }
            immutable sl = nd.slop >= 0 ? nd.slop : 0;
            immutable io = nd.slop >= 0 ? nd.inorder : true;
            if (acc.length)
                acc = windowFilter(c, acc, nd.kids, sl, io);
            r = acc;
            break;
        }
    case QK.prefix, QK.suffix, QK.infix, QK.fuzzy:
        if (ix.txt !is null)
        {
            nd.terms = patternTerms(ix.txt, nd, *c.ar);
            // every (document, first term holding it) at once: the union
            // and what scoring needs, with no per-document lookups later
            static struct PE
            {
                uint doc, ti;
                float f, n;
            }

            size_t total = 0;
            foreach (t; nd.terms)
                if (auto p = ix.txt.post(t))
                    total += p.n;
            auto pe = c.ar.allocArray!PE(total + 1);
            size_t np = 0;
            foreach (ti, t; nd.terms)
                if (auto p = ix.txt.post(t))
                {
                    uint last = uint.max;
                    immutable lv = cast(float) p.live;
                    eachEnt(*p, (ref const TEnt e) {
                        // (the document's first live entry decides, as a lookup would)
                        if (e.doc == last || !ix.txt.isLive(e))
                            return 0;
                        last = e.doc;
                        if (e.mask & nd.mask)
                            pe[np++] = PE(e.doc, cast(uint) ti, e.freq, lv);
                        return 0;
                    });
                }
            import std.algorithm.sorting : sort;

            auto ps = pe[0 .. np];
            sort!((a, b) => a.doc < b.doc || (a.doc == b.doc && a.ti < b.ti))(ps);
            size_t nu = 0;
            foreach (k; 0 .. np)
                if (nu == 0 || ps[nu - 1].doc != ps[k].doc)
                    ps[nu++] = ps[k];
            auto ids = c.ar.allocArray!uint(nu + 1)[0 .. nu];
            nd.pTerm = c.ar.allocArray!uint(nu + 1)[0 .. nu];
            nd.pFreq = c.ar.allocArray!float(nu + 1)[0 .. nu];
            nd.pN = c.ar.allocArray!float(nu + 1)[0 .. nu];
            foreach (k; 0 .. nu)
            {
                ids[k] = ps[k].doc;
                nd.pTerm[k] = ps[k].ti;
                nd.pFreq[k] = ps[k].f;
                nd.pN[k] = ps[k].n;
            }
            r = ids;
        }
        break;
    }
    nd.set = r;
    nd.est = estimate(c, nd);
    return r;
}

/// The size estimate of an evaluated node: a term's document frequency, a
/// union's sum, an intersection's minimum.
private double estimate(ref EvalCtx c, QNode* nd) @nogc nothrow @trusted
{
    switch (nd.kind)
    {
    case QK.term:
        // (a term never indexed in the node's fields has no iterator)
        if (c.ix.txt !is null)
            if (auto id = c.ix.txt.dict.get(nd.s))
                return c.ix.txt.posts[*id].fmask & nd.mask ? c.ix.txt.posts[*id].live : 0;
        return 0;
    case QK.tunion, QK.or:
        {
            double s = 0;
            foreach (k; nd.kids)
                s += k.est;
            return s;
        }
    case QK.and, QK.phrase:
        {
            double m = double.infinity;
            foreach (k; nd.kids)
                if (k.est < m)
                    m = k.est;
            return m == double.infinity ? 0 : m;
        }
    case QK.prefix, QK.suffix, QK.infix, QK.fuzzy:
        {
            double s = 0;
            if (c.ix.txt !is null)
                foreach (t; nd.terms)
                    if (auto id = c.ix.txt.dict.get(t))
                        s += c.ix.txt.posts[*id].live;
            return s;
        }
    case QK.not, QK.opt:
        return cast(double) c.universe.length; // (redis:8: the whole index)
    default:
        return cast(double) nd.set.length;
    }
}

// ------------------------------------------------------------------ scoring

/// Corpus statistics a score reads: this shard's, or (scattered query) the
/// global ones every shard summed (see ftStats / ftMergeStats).
private struct ScoreCtx
{
    FtIndex* ix;
    double numDocs = 0, totalLen = 0;
    const(RVal)[] gstats; // name, df, name, df ... (global; empty = local)
    bool global;
    bool noWeights; // inside an optional clause
    Scorer scorer;
    double docScore = 1; // the index's SCORE (default document score)
    bool tagPlain; // FT.HYBRID: a TAG match scores 0
    bool gordBuilt; // tlsGOrd indexes this query's gstats (dfOf)
}

/// The global stats of the query being scored, their names in byte order
/// (indices into gstats' pairs): dfOf searches them instead of scanning.
private MVec!uint tlsGOrd;

/// k1 is a float in redis:8's BM25STD (1.2f, written out exactly: D may fold
/// a float literal at higher precision); b = 0.75.
private enum double BM25_K1 = 1.2000000476837158203125, BM25_B = 0.75;

/// Evaluated left to right as redis:8 does — `w·idf·F·(k1+1) / den` — the
/// last bit of a score depends on it.
private double bm25std(double w, double idf, double f, double len, double avg) @nogc nothrow pure @safe
{
    return w * idf * f * (BM25_K1 + 1) / (f + BM25_K1 * (1 - BM25_B + BM25_B * len / avg));
}

private double idfStd(double N, double n) @nogc nothrow
{
    import core.stdc.math : log;

    if (N < n)
        N = n;
    return log(1 + (N - n + 0.5) / (n + 0.5));
}

/// The document frequency of a stats key ("t" + term, or "g<field>:" + tag).
private double dfOf(ref ScoreCtx c, scope const(char)[] key, double local) @nogc nothrow @trusted
{
    if (!c.global)
        return local;
    auto g = c.gstats;
    if (!c.gordBuilt)
    {
        import std.algorithm.sorting : sort;

        tlsGOrd.n = 0;
        for (size_t i = 0; i + 1 < g.length; i += 2)
            tlsGOrd.put(cast(uint) i);
        sort!((a, b) => cmpBytes(g[a].str, g[b].str) < 0)(tlsGOrd[]);
        c.gordBuilt = true;
    }
    auto o = tlsGOrd[];
    size_t lo = 0, hi = o.length;
    while (lo < hi)
    {
        immutable mid = (lo + hi) / 2;
        if (cmpBytes(g[o[mid]].str, key) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo < o.length && g[o[lo]].str == key)
    {
        long v;
        cast(void) parseLong(g[o[lo] + 1].str, v);
        return v;
    }
    return local;
}

private double termScore(ref ScoreCtx c, scope const(char)[] term, uint mask, uint doc,
        double weight) @nogc nothrow @trusted
{
    auto tx = c.ix.txt;
    auto id = tx.dict.get(term);
    if (id is null)
        return 0;
    auto p = &tx.posts[*id];
    TEnt e;
    if (!tx.find(*p, doc, e) || !(e.mask & mask))
        return 0;
    char[256] kb = void;
    double n = p.live;
    if (c.global && term.length < kb.length - 1)
    {
        kb[0] = 't';
        copyTo(kb[1 .. $], term[]);
        n = dfOf(c, kb[0 .. term.length + 1], n);
    }
    return leafScore(c, weight, n, e.freq, doc);
}

/// One matched term (or TAG value) under the query's scorer.
private double leafScore(ref ScoreCtx c, double weight, double n, double f, uint doc) @nogc nothrow @trusted
{
    immutable avg = c.totalLen / c.numDocs;
    final switch (c.scorer)
    {
    case Scorer.bm25std, Scorer.bm25stdNorm, Scorer.bm25stdTanh:
        return bm25std(weight, idfStd(c.numDocs, n), f, docLen(c, doc), avg);
    case Scorer.tfidf, Scorer.tfidfDocnorm:
        return weight * f * idfLogb(c.numDocs, n);
    case Scorer.bm25:
        // the old BM25: only the average length takes part, b = 0.5
        return weight * idfLogb(c.numDocs, n) * f / (f + BM25_K1 * (1 - 0.5 + 0.5 * avg));
    case Scorer.dismax:
        return weight * f;
    case Scorer.docscore, Scorer.hamming:
        return 0;
    }
}

/// A document's TEXT length and largest term frequency (0 in an index
/// without TEXT fields: redis:8 still scores, with an average length of 0).
private double docLen(ref ScoreCtx c, uint doc) @nogc nothrow @trusted
{
    return c.ix.txt is null ? 0 : c.ix.txt.dlen[doc];
}

private double docMaxF(ref ScoreCtx c, uint doc) @nogc nothrow @trusted
{
    return c.ix.txt is null ? 0 : c.ix.txt.maxf[doc];
}

/// TFIDF / BM25's IDF: the binary exponent of 1 + (N+1)/n (logb) — the +1
/// is redis:8's (2 docs, 1 holding the term: logb(4) = 2).
private double idfLogb(double N, double n) @nogc nothrow
{
    import core.stdc.math : logb;

    if (n <= 0)
        return 0;
    return logb(1 + (N + 1) / n);
}

private double scoreNode(ref ScoreCtx c, QNode* nd, uint doc) @nogc nothrow @trusted
{
    switch (nd.kind)
    {
    case QK.term:
        if (nd.tp !is null)
        {
            TEnt e;
            if (cursorFind(c.ix.txt, nd, doc, e))
                {
                    if (!(e.mask & nd.mask))
                        return 0;
                    double n = nd.tp.live;
                    char[256] kb = void;
                    if (c.global && nd.s.length < kb.length - 1)
                    {
                        kb[0] = 't';
                        copyTo(kb[1 .. $], nd.s[]);
                        n = dfOf(c, kb[0 .. nd.s.length + 1], n);
                    }
                    return leafScore(c, c.noWeights ? 1.0 : nd.weight, n, e.freq, doc);
                }
            return 0;
        }
        return termScore(c, nd.s, nd.mask, doc, c.noWeights ? 1.0 : nd.weight);
    case QK.tunion, QK.or:
        {
            if (!contains(nd.set, doc))
                return 0;
            double s = 0;
            foreach (k; nd.kids)
            {
                immutable v = scoreNode(c, k, doc);
                s = c.scorer == Scorer.dismax ? (v > s ? v : s) : s + v;
            }
            return (c.noWeights ? 1.0 : nd.weight) * s;
        }
    case QK.and, QK.phrase:
        {
            // summed smallest first (redis:8's intersection orders its kids
            // by their estimated size; the last bit of a score depends on it)
            if (!contains(nd.set, doc))
                return 0;
            QNode*[64] ord = void;
            immutable n = nd.kids.length < ord.length ? nd.kids.length : ord.length;
            ord[0 .. n] = nd.kids[0 .. n];
            foreach (i; 1 .. n) // stable insertion sort by estimate
            {
                auto x = ord[i];
                size_t j = i;
                while (j > 0 && ord[j - 1].est > x.est)
                {
                    ord[j] = ord[j - 1];
                    j--;
                }
                ord[j] = x;
            }
            double s = 0;
            foreach (k; ord[0 .. n])
                s += scoreNode(c, k, doc);
            return (c.noWeights ? 1.0 : nd.weight) * s;
        }
    case QK.opt:
        {
            // redis:8's optional iterator imposes its own weight (1) on its
            // effective child — the clause after unions left with a single
            // non-empty child collapse into that child
            if (!contains(nd.a.set, doc))
                return 0;
            auto ch = nd.a;
            for (;;)
            {
                if (ch.kind != QK.tunion && ch.kind != QK.or)
                    break;
                QNode* only;
                size_t live = 0;
                foreach (k; ch.kids)
                    if (k.set.length || c.global && exEst(c, k) > 0) // (or another shard has some)
                    {
                        live++;
                        only = k;
                    }
                if (live != 1)
                    break;
                ch = only;
            }
            immutable w0 = ch.weight;
            ch.weight = 1;
            immutable v = scoreNode(c, nd.a, doc);
            ch.weight = w0;
            return v;
        }
    case QK.prefix, QK.suffix, QK.infix, QK.fuzzy:
        {
            // an expansion scores its FIRST term (dictionary order) holding
            // the document — not the sum; and an expansion to a single term
            // drops the pattern's weight (both as redis:8 does; a scattered
            // query counts the terms every shard expanded)
            immutable nterms = c.global ? globalExpansions(c, nd) : nd.terms.length;
            immutable w = nterms > 1 && !c.noWeights ? nd.weight : 1.0;
            if (nd.pTerm.length == nd.set.length && nd.set.length)
            {
                // (evalNode noted each document's first term)
                auto st = nd.set;
                size_t lo = 0, hi = st.length;
                while (lo < hi)
                {
                    immutable mid = (lo + hi) / 2;
                    if (st[mid] < doc)
                        lo = mid + 1;
                    else
                        hi = mid;
                }
                if (lo >= st.length || st[lo] != doc)
                    return 0;
                double n = nd.pN[lo];
                auto t = nd.terms[nd.pTerm[lo]];
                char[256] kb = void;
                if (c.global && t.length < kb.length - 1)
                {
                    kb[0] = 't';
                    copyTo(kb[1 .. $], t[]);
                    n = dfOf(c, kb[0 .. t.length + 1], n);
                }
                immutable v = leafScore(c, 1, n, nd.pFreq[lo], doc);
                if (v != 0)
                    return w * v;
                // (a zero score: the lookup would try the next term — rare; fall through)
            }
            foreach (t; nd.terms)
            {
                immutable v = termScore(c, t, nd.mask, doc, 1);
                if (v != 0)
                    return w * v;
            }
            return 0;
        }
    case QK.tag:
        return c.tagPlain ? 0 : tagScore(c, nd, doc);
    case QK.num, QK.geo:
        // under the classic scorers a NUMERIC (or GEO) match counts as a
        // frequency-1 record without IDF (BM25STD: "irrelevant", 0); its
        // $weight does not apply
        return plainScore(c, 1);
    default:
        return 0;
    }
}

/// A record of frequency 1 without IDF (NUMERIC, `*`) under the scorer.
private double plainScore(ref ScoreCtx c, double w) @nogc nothrow @trusted
{
    final switch (c.scorer)
    {
    case Scorer.bm25std, Scorer.bm25stdNorm, Scorer.bm25stdTanh, Scorer.docscore, Scorer.hamming:
        return 0;
    case Scorer.tfidf, Scorer.tfidfDocnorm, Scorer.dismax:
        return w * 1;
    case Scorer.bm25:
        return w * 1 / (1 + BM25_K1 * (1 - 0.5 + 0.5 * (c.totalLen / c.numDocs)));
    }
}

/// How many distinct terms a pattern expanded to across the shards (the
/// global statistics list every expanded term once).
private size_t globalExpansions(ref ScoreCtx c, QNode* nd) @nogc nothrow @trusted
{
    if (nd.gexp >= 0)
        return cast(size_t) nd.gexp; // (counted once per query)
    size_t n = 0;
    for (size_t i = 0; i + 1 < c.gstats.length; i += 2)
    {
        auto k = c.gstats[i].str;
        if (k.length < 1 || k[0] != 't')
            continue;
        if (patternMatches(nd, k[1 .. $]))
            n++;
    }
    nd.gexp = n;
    return n;
}

private bool patternMatches(QNode* nd, scope const(char)[] t) @nogc nothrow
{
    auto key = nd.s;
    switch (nd.kind)
    {
    case QK.prefix:
        return key.length >= 2 && t.length >= key.length && t[0 .. key.length] == key;
    case QK.suffix:
        return t.length >= key.length && t[$ - key.length .. $] == key;
    case QK.infix:
        return infixOf(t, key);
    case QK.fuzzy:
        return levWithin(t, key, nd.lev);
    default:
        return false;
    }
}

/// A TAG match scores like a term of frequency 1 (its IDF from the tag's docs).
private double tagScore(ref ScoreCtx c, QNode* nd, uint doc) @nogc nothrow @trusted
{
    auto ix = c.ix;
    if (nd.field < 0 || ix.fields[nd.field].type != FtType.tag)
        return 0;
    auto f = &ix.fields[nd.field];
    immutable cs = (f.flags & FF_CASESENS) != 0;
    immutable avg = c.totalLen / c.numDocs;
    double s = 0;
    void one(scope const(char)[] key, ref Posting ps)
    {
        if (!contains(ps.ids[], doc))
            return;
        double n = ps.ids.n;
        if (c.global)
        {
            char[300] kb = void;
            import core.stdc.stdio : snprintf;

            immutable h = snprintf(kb.ptr, 16, "g%d:", nd.field);
            if (h + key.length <= kb.length)
            {
                copyTo(kb[h .. $], key[]);
                n = dfOf(c, kb[0 .. h + key.length], n);
            }
        }
        immutable v = leafScore(c, 1, n, 1, doc);
        s = c.scorer == Scorer.dismax ? (v > s ? v : s) : s + v;
    }

    foreach (ref t; nd.tags)
    {
        char[256] nb = void;
        if (t.s.length > nb.length)
            continue;
        foreach (k, ch; t.s)
            nb[k] = cs ? ch : lowerA(ch);
        auto key = nb[0 .. t.s.length];
        if (t.mode == TagMode.exact)
        {
            if (auto ps = f.tags.get(key))
                one(key, *ps);
            continue;
        }
        if (t.mode == TagMode.prefix && key.length < 2)
            continue;
        foreach (tk, ref ps; *f.tags)
        {
            bool hit;
            final switch (t.mode)
            {
            case TagMode.exact:
                break;
            case TagMode.prefix:
                hit = tk.length >= key.length && tk[0 .. key.length] == key;
                break;
            case TagMode.suffix:
                hit = tk.length >= key.length && tk[$ - key.length .. $] == key;
                break;
            case TagMode.infix:
                if (tk.length >= key.length)
                    foreach (st; 0 .. tk.length - key.length + 1)
                        if (tk[st .. st + key.length] == key)
                        {
                            hit = true;
                            break;
                        }
                break;
            }
            if (hit)
                one(tk, ps);
        }
    }
    return (c.noWeights ? 1.0 : nd.weight) * s;
}

/// The score of a match-all (`*`) result: a frequency-1 term of IDF 1.
private double starScore(ref ScoreCtx c, uint doc) @nogc nothrow @trusted
{
    immutable avg = c.totalLen / c.numDocs;
    return bm25std(1, 1, 1, docLen(c, doc), avg);
}

/// A document's final score under the query's scorer (BM25STD.NORM is
/// divided by the best one afterwards).
private double scoreDoc(ref ScoreCtx c, ref EvalCtx ec, QNode* root, uint doc) @nogc nothrow @trusted
{
    double ds = c.docScore;
    if (doc < c.ix.docScore.n && c.ix.docScore[doc] == c.ix.docScore[doc])
        ds = c.ix.docScore[doc];
    switch (c.scorer)
    {
    case Scorer.docscore:
        return ds;
    case Scorer.hamming:
        return 0; // (no payloads: their distance is not defined)
    default:
        break;
    }
    immutable star = root.kind == QK.all;
    double words;
    if (star)
        words = c.scorer == Scorer.bm25std || c.scorer == Scorer.bm25stdNorm
            || c.scorer == Scorer.bm25stdTanh ? starScore(c, doc) : plainScore(c, 1);
    else
        words = scoreNode(c, root, doc);
    final switch (c.scorer)
    {
    case Scorer.bm25std, Scorer.bm25stdNorm:
        return words * ds;
    case Scorer.bm25stdTanh:
        {
            // tanh(score / 4), evaluated the way redis:8's last bit shows:
            // the classic expm1 form (|y| >= 1: 1 - 2/(e^2y - 1 + 2), else
            // -(e^-2y - 1)/(e^-2y - 1 + 2))
            import core.stdc.math : expm1;

            immutable y = 0.25 * (words * ds);
            immutable ay = y < 0 ? -y : y;
            double z;
            if (ay >= 22)
                z = 1;
            else if (ay >= 1)
            {
                immutable t = expm1(2 * ay);
                z = 1 - 2 / (t + 2);
            }
            else
            {
                immutable t = expm1(-2 * ay);
                z = -t / (t + 2);
            }
            return y < 0 ? -z : z;
        }
    case Scorer.tfidf:
        if (docMaxF(c, doc) == 0)
            return 0; // ("Document max frequency is 0")
        return words * ds / docMaxF(c, doc) / querySlop(ec, root, doc);
    case Scorer.tfidfDocnorm:
        if (docLen(c, doc) == 0)
            return 0; // ("Document length is 0")
        return words * ds / docLen(c, doc) / querySlop(ec, root, doc);
    case Scorer.bm25:
        return words * ds / querySlop(ec, root, doc);
    case Scorer.dismax:
        return words;
    case Scorer.docscore, Scorer.hamming:
        return 0;
    }
}

// ------------------------------------------------------------------ EXPLAINSCORE

/// A node of a score's explanation (F2b): a line, and the lines it sums.
private struct ExNode
{
    const(char)[] text;
    ExNode*[] kids; // null: a leaf
}

private ExNode* exNew(ref Arena ar, const(char)[] text, ExNode*[] kids = null) @nogc nothrow @trusted
{
    auto e = cast(ExNode*) ar.alloc(ExNode.sizeof, ExNode.alignof);
    e.text = text;
    e.kids = kids;
    return e;
}

/// printf into the arena.
private const(char)[] exFmt(Args...)(ref Arena ar, const(char)* fmt, Args args) @nogc nothrow @trusted
{
    import core.stdc.stdio : snprintf;

    char[1024] b = void;
    immutable n = snprintf(b.ptr, b.length, fmt, args);
    return ar.dupString(b[0 .. n < b.length ? n : b.length - 1]);
}

private bool isBm25Std(Scorer s) @nogc nothrow pure @safe
{
    return s == Scorer.bm25std || s == Scorer.bm25stdNorm || s == Scorer.bm25stdTanh;
}

/// A matched term's line (`n` documents hold it, frequency `f`).
private ExNode* exLeaf(ref ScoreCtx c, ref Arena ar, scope const(char)[] term, double weight, double n,
        double f, uint doc) @nogc nothrow @trusted
{
    immutable avg = c.totalLen / c.numDocs;
    immutable v = leafScore(c, weight, n, f, doc);
    char[300] tb = void;
    immutable tl = term.length < 290 ? term.length : 290;
    tb[0 .. tl] = term[0 .. tl];
    tb[tl] = 0;
    final switch (c.scorer)
    {
    case Scorer.bm25std, Scorer.bm25stdNorm, Scorer.bm25stdTanh:
        return exNew(ar, exFmt(ar, "%s: (%.2f = Weight %.2f * IDF %.2f * (F %.2f * (k1 1.2 + 1)) / (F %.2f + k1 1.2 * (1 - b 0.75 + b 0.75 * Doc Len %lld / Average Doc Len %.2f)))",
                tb.ptr, v, weight, idfStd(c.numDocs, n), f, f, cast(long) docLen(c, doc), avg));
    case Scorer.tfidf, Scorer.tfidfDocnorm:
        return exNew(ar, exFmt(ar, "(TFIDF %.2f = Weight %.2f * TF %lld * IDF %.2f)", v, weight,
                cast(long) f, idfLogb(c.numDocs, n)));
    case Scorer.bm25:
        return exNew(ar, exFmt(ar, "(%.2f = Weight %.2f * IDF %.2f * F %lld / (F %lld + k1 1.2 * (1 - b 0.5 + b 0.5 * Average Len %.2f)))",
                v, weight, idfLogb(c.numDocs, n), cast(long) f, cast(long) f, avg));
    case Scorer.dismax:
        return exNew(ar, exFmt(ar, "DISMAX %.2f = Weight %.2f * Frequency %lld", v, weight, cast(long) f));
    case Scorer.docscore, Scorer.hamming:
        return exNew(ar, "");
    }
}

/// A NUMERIC / GEO match's line (a record of frequency 1 without IDF).
private ExNode* exPlain(ref ScoreCtx c, ref Arena ar) @nogc nothrow @trusted
{
    immutable avg = c.totalLen / c.numDocs;
    final switch (c.scorer)
    {
    case Scorer.bm25std, Scorer.bm25stdNorm, Scorer.bm25stdTanh:
        return exNew(ar, "Irrelevant token -> score is 0");
    case Scorer.tfidf, Scorer.tfidfDocnorm:
        return exNew(ar, "(TFIDF 1.00 = Weight 1.00 * Frequency 1)");
    case Scorer.bm25:
        return exNew(ar, exFmt(ar, "(%.2f = Weight 1.00 * F 1 / (F 1 + k1 1.2 * (1 - b 0.5 + b 0.5 * Average Len %.2f)))",
                plainScore(c, 1), avg));
    case Scorer.dismax:
        return exNew(ar, "DISMAX 1.00 = Weight 1.00 * Frequency 1");
    case Scorer.docscore, Scorer.hamming:
        return exNew(ar, "");
    }
}

/// A virtual record's line (a negation's, an optional clause that did not
/// match): frequency 0.
private ExNode* exVirtual(ref ScoreCtx c, ref Arena ar) @nogc nothrow @trusted
{
    final switch (c.scorer)
    {
    case Scorer.bm25std, Scorer.bm25stdNorm, Scorer.bm25stdTanh:
        return exNew(ar, "Irrelevant token -> score is 0");
    case Scorer.tfidf, Scorer.tfidfDocnorm:
        return exNew(ar, "(TFIDF 0.00 = Weight 1.00 * Frequency 0)");
    case Scorer.bm25:
        return exNew(ar, "Frequency 0 -> value 0");
    case Scorer.dismax:
        return exNew(ar, "DISMAX 0.00 = Weight 1.00 * Frequency 0");
    case Scorer.docscore, Scorer.hamming:
        return exNew(ar, "");
    }
}

/// An optional clause the document does not match: a virtual record of
/// weight 0 and frequency 1 (redis:8 on the wire).
private ExNode* exOptMiss(ref ScoreCtx c, ref Arena ar) @nogc nothrow @trusted
{
    final switch (c.scorer)
    {
    case Scorer.bm25std, Scorer.bm25stdNorm, Scorer.bm25stdTanh:
        return exNew(ar, "Irrelevant token -> score is 0");
    case Scorer.tfidf, Scorer.tfidfDocnorm:
        return exNew(ar, "(TFIDF 0.00 = Weight 0.00 * Frequency 1)");
    case Scorer.bm25:
        return exNew(ar, exFmt(ar, "(0.00 = Weight 0.00 * F 1 / (F 1 + k1 1.2 * (1 - b 0.5 + b 0.5 * Average Len %.2f)))",
                c.totalLen / c.numDocs));
    case Scorer.dismax:
        return exNew(ar, "DISMAX 0.00 = Weight 0.00 * Frequency 1");
    case Scorer.docscore, Scorer.hamming:
        return exNew(ar, "");
    }
}

/// An inner node's line over its children's sum `s`.
private ExNode* exInner(ref ScoreCtx c, ref Arena ar, double weight, double s, ExNode*[] kids) @nogc nothrow @trusted
{
    if (c.scorer == Scorer.tfidf || c.scorer == Scorer.tfidfDocnorm)
        return exNew(ar, exFmt(ar, "(Weight %.2f * total children TFIDF %.2f)", weight, s), kids);
    if (c.scorer == Scorer.dismax)
        return exNew(ar, exFmt(ar, "%.2f = Weight %.2f * children DISMAX %.2f", weight * s, weight, s), kids);
    return exNew(ar, exFmt(ar, "(Weight %.2f * children BM25 %.2f)", weight, s), kids);
}

/// A node's estimated match count across the whole index (a scattered
/// query's shards agree on it): a term's document frequency, a union's sum;
/// anything else this shard's count.
private double exEst(ref ScoreCtx c, QNode* nd) @nogc nothrow @trusted
{
    switch (nd.kind)
    {
    case QK.term:
        {
            double local = 0;
            if (c.ix.txt !is null)
                if (auto id = c.ix.txt.dict.get(nd.s))
                {
                    // (a term never indexed in the query's fields: no iterator)
                    if (!c.global && !(c.ix.txt.posts[*id].fmask & nd.mask))
                        return 0;
                    local = c.ix.txt.posts[*id].live;
                }
            char[256] kb = void;
            if (!c.global || nd.s.length >= kb.length - 1)
                return local;
            kb[0] = 't';
            copyTo(kb[1 .. $], nd.s[]);
            return dfOf(c, kb[0 .. nd.s.length + 1], 0);
        }
    case QK.tunion, QK.or:
        {
            double t = 0;
            foreach (k; nd.kids)
                t += exEst(c, k);
            return t;
        }
    case QK.and, QK.phrase:
        {
            // (redis:8's estimate of an intersection: its smallest child's)
            double m = double.infinity;
            foreach (k; nd.kids)
                if (k.kind == QK.term || k.kind == QK.tunion || k.kind == QK.or || k.kind == QK.and
                        || k.kind == QK.phrase)
                {
                    immutable e = exEst(c, k);
                    if (e < m)
                        m = e;
                }
            return m == double.infinity ? cast(double) nd.est : m;
        }
    case QK.opt:
        return c.numDocs; // (an optional clause yields every document)
    case QK.tag:
        {
            // (scattered: each exact tag's global document count)
            if (!c.global)
                return cast(double) nd.est;
            double t = 0;
            foreach (ref tg; nd.tags)
            {
                if (tg.mode != TagMode.exact)
                    return cast(double) nd.est;
                char[300] kb = void;
                import core.stdc.stdio : snprintf;

                immutable h = snprintf(kb.ptr, 16, "g%d:", nd.field);
                if (h + tg.s.length > kb.length)
                    return cast(double) nd.est;
                copyTo(kb[h .. $], tg.s[]);
                t += dfOf(c, kb[0 .. h + tg.s.length], 0);
            }
            return t;
        }
    case QK.num:
        {
            // redis:8 estimates a range by its numeric tree's leaves: a field
            // of at most 16 distinct values is one leaf, every entry (deeper
            // trees: this shard's exact count — the explanation's line order
            // may differ, FT-PLAN.md F2b; scattered, the shard's share scaled
            // up — approximate too)
            auto f = &c.ix.fields[nd.field];
            if (f.type != FtType.numeric || f.nums is null)
                return cast(double) nd.est;
            double[16] seen = void;
            size_t ns = 0, entries = 0;
            bool small = true;
            auto col = (*f.nums)[];
            auto more = f.more !is null ? (*f.more)[] : null;
            foreach (i, v; col)
            {
                if (c.ix.keyOf[i].ptr is null)
                    continue;
                bool add(double x)
                {
                    if (x != x)
                        return true; // (NaN: no value)
                    entries++;
                    foreach (y; seen[0 .. ns])
                        if (y == x)
                            return true;
                    if (ns == seen.length)
                        return false;
                    seen[ns++] = x;
                    return true;
                }
                if (!add(v))
                {
                    small = false;
                    break;
                }
                if (i < more.length)
                    foreach (x; more[i])
                        if (!add(x))
                        {
                            small = false;
                            break;
                        }
                if (!small)
                    break;
            }
            if (!small)
                return cast(double) nd.est;
            // (scattered: this shard's share, scaled to the whole index)
            if (c.global && c.ix.numDocs > 0)
                return cast(double) entries * c.numDocs / cast(double) c.ix.numDocs;
            return cast(double) entries;
        }
    case QK.not:
        return c.numDocs; // (a negation estimates the whole index, as an optional clause)
    default:
        return cast(double) nd.est;
    }
}

/// The explanation of `nd`'s part of `doc`'s score (null: no part).
private ExNode* explainNode(ref ScoreCtx c, QNode* nd, uint doc, ref Arena ar) @nogc nothrow @trusted
{
    ExNode*[] kidsOf(QNode*[] ks)
    {
        auto out_ = ar.allocArray!(ExNode*)(ks.length + 1);
        size_t n = 0;
        foreach (k; ks)
            if (auto e = explainNode(c, k, doc, ar))
                out_[n++] = e;
        return out_[0 .. n];
    }

    switch (nd.kind)
    {
    case QK.term:
        {
            auto tx = c.ix.txt;
            if (tx is null)
                return null;
            auto id = tx.dict.get(nd.s);
            if (id is null)
                return null;
            auto p = &tx.posts[*id];
            TEnt e;
            if (!tx.find(*p, doc, e) || !(e.mask & nd.mask))
                return null;
            double n = p.live;
            char[256] kb = void;
            if (c.global && nd.s.length < kb.length - 1)
            {
                kb[0] = 't';
                copyTo(kb[1 .. $], nd.s[]);
                n = dfOf(c, kb[0 .. nd.s.length + 1], n);
            }
            return exLeaf(c, ar, nd.s, c.noWeights ? 1.0 : nd.weight, n, e.freq, doc);
        }
    case QK.tunion, QK.or:
        {
            if (!contains(nd.set, doc))
                return null;
            // (a union over one term the index holds is that term)
            size_t live = 0;
            QNode* only;
            foreach (k; nd.kids)
                if (exEst(c, k) > 0) // (redis:8's estimate: an iterator that can match)
                {
                    live++;
                    only = k;
                }
            if (live == 1)
                return explainNode(c, only, doc, ar);
            auto ks = kidsOf(nd.kids);
            return exInner(c, ar, c.noWeights ? 1.0 : nd.weight, scoreNode(c, nd, doc) / (c.noWeights ? 1.0 : nd.weight), ks);
        }
    case QK.and, QK.phrase:
        {
            if (!contains(nd.set, doc))
                return null;
            QNode*[64] ord = void;
            size_t n = 0;
            foreach (k; nd.kids)
            {
                // (a negation or an optional clause of what the index lacks
                // is no child of the intersection: redis:8 drops it)
                if (nd.kind == QK.and && (k.kind == QK.not || k.kind == QK.opt) && k.a !is null
                        && exEst(c, k.a) == 0)
                    continue;
                if (n < ord.length)
                    ord[n++] = k;
            }
            if (nd.kind == QK.and && n == 1)
                return explainNode(c, ord[0], doc, ar);
            if (nd.kind == QK.and)
            {
                double[64] es = void;
                foreach (i; 0 .. n)
                    es[i] = exEst(c, ord[i]);
                foreach (i; 1 .. n)
                {
                    auto x = ord[i];
                    immutable xe = es[i];
                    size_t j = i;
                    while (j > 0 && es[j - 1] > xe)
                    {
                        ord[j] = ord[j - 1];
                        es[j] = es[j - 1];
                        j--;
                    }
                    ord[j] = x;
                    es[j] = xe;
                }
            }
            auto ks = kidsOf(ord[0 .. n]);
            immutable w = c.noWeights ? 1.0 : nd.weight;
            return exInner(c, ar, w, scoreNode(c, nd, doc) / w, ks);
        }
    case QK.opt:
        if (nd.a is null || !contains(nd.a.set, doc))
            return exOptMiss(c, ar);
        return explainNode(c, nd.a, doc, ar);
    case QK.not:
        return exVirtual(c, ar);
    case QK.prefix, QK.suffix, QK.infix, QK.fuzzy:
        {
            auto tx = c.ix.txt;
            if (tx is null)
                return null;
            immutable nterms = c.global ? globalExpansions(c, nd) : nd.terms.length;
            immutable w = nterms > 1 && !c.noWeights ? nd.weight : 1.0;
            foreach (t; nd.terms)
            {
                auto id = tx.dict.get(t);
                if (id is null)
                    continue;
                auto p = &tx.posts[*id];
                TEnt e;
                if (!tx.find(*p, doc, e) || !(e.mask & nd.mask))
                    continue;
                double n = p.live;
                char[256] kb = void;
                if (c.global && t.length < kb.length - 1)
                {
                    kb[0] = 't';
                    copyTo(kb[1 .. $], t[]);
                    n = dfOf(c, kb[0 .. t.length + 1], n);
                }
                auto leaf = exLeaf(c, ar, t, w, n, e.freq, doc);
                if (nterms < 2)
                    return leaf;
                // (expanded to several terms: the union's node over the
                // first one the document holds)
                auto one = ar.allocArray!(ExNode*)(1);
                one[0] = leaf;
                return exInner(c, ar, 1, scoreNode(c, nd, doc), one);
            }
            return null;
        }
    case QK.tag:
        {
            // (FT.HYBRID's text branch: a TAG leaf of weight 0)
            auto ix = c.ix;
            if (nd.field < 0 || ix.fields[nd.field].type != FtType.tag)
                return null;
            auto f = &ix.fields[nd.field];
            ExNode*[16] got;
            size_t ng = 0;
            void one(scope const(char)[] key, ref Posting ps)
            {
                if (!contains(ps.ids[], doc) || ng >= got.length)
                    return;
                double n = ps.ids.n;
                if (c.global)
                {
                    char[300] kb = void;
                    import core.stdc.stdio : snprintf;

                    immutable h = snprintf(kb.ptr, 16, "g%d:", nd.field);
                    if (h + key.length <= kb.length)
                    {
                        copyTo(kb[h .. $], key[]);
                        n = dfOf(c, kb[0 .. h + key.length], n);
                    }
                }
                got[ng++] = exLeaf(c, ar, key, c.tagPlain ? 0 : 1, n, 1, doc);
            }

            if (f.tags !is null)
                foreach (ref t; nd.tags)
                {
                    if (t.mode != TagMode.exact)
                        continue;
                    if (auto ps = f.tags.get(t.s))
                        one(t.s, *ps);
                }
            if (ng == 0)
                return null;
            if (ng == 1)
                return got[0];
            auto ks = ar.allocArray!(ExNode*)(ng);
            ks[] = got[0 .. ng];
            return exInner(c, ar, 1, scoreNode(c, nd, doc), ks);
        }
    case QK.num, QK.geo:
        return exPlain(c, ar);
    default:
        return null;
    }
}

/// `doc`'s whole explanation as RESP (simple strings); BM25STD.NORM leaves
/// out its top line (the best score is known after every document).
private const(char)[] explainDoc(ref ScoreCtx c, ref EvalCtx ec, QNode* root, uint doc, ref Arena ar) @nogc nothrow @trusted
{
    double ds = c.docScore;
    if (doc < c.ix.docScore.n && c.ix.docScore[doc] == c.ix.docScore[doc])
        ds = c.ix.docScore[doc];
    ExNode* top;
    if (c.scorer == Scorer.docscore)
        top = exNew(ar, exFmt(ar, "Document's score is %.2f", ds));
    else if (c.scorer == Scorer.tfidf && docMaxF(c, doc) == 0)
        top = exNew(ar, "Document max frequency is 0");
    else if (c.scorer == Scorer.tfidfDocnorm && docLen(c, doc) == 0)
        top = exNew(ar, "Document length is 0");
    else if (c.scorer == Scorer.hamming)
        top = exNew(ar, "Payloads provided to scorer vary in length");
    else
    {
        ExNode* inner;
        double words;
        if (root.kind == QK.all)
        {
            if (isBm25Std(c.scorer))
            {
                immutable avg = c.totalLen / c.numDocs;
                words = starScore(c, doc);
                inner = exNew(ar, exFmt(ar, "*: (%.2f = Weight 1.00 * IDF 1.00 * (F 1.00 * (k1 1.2 + 1)) / (F 1.00 + k1 1.2 * (1 - b 0.75 + b 0.75 * Doc Len %lld / Average Doc Len %.2f)))",
                        words, cast(long) docLen(c, doc), avg));
            }
            else
            {
                words = plainScore(c, 1);
                inner = exPlain(c, ar);
            }
        }
        else
        {
            words = scoreNode(c, root, doc);
            inner = explainNode(c, root, doc, ar);
            if (inner is null)
                inner = root.kind == QK.opt ? exOptMiss(c, ar) : exVirtual(c, ar);
        }
        ExNode*[] one = ar.allocArray!(ExNode*)(1);
        one[0] = inner;
        final switch (c.scorer)
        {
        case Scorer.bm25std:
            top = exNew(ar, exFmt(ar, "Final BM25 : words BM25 %.2f * document score %.2f", words, ds), one);
            break;
        case Scorer.bm25stdNorm:
            top = inner;
            break;
        case Scorer.bm25stdTanh:
            {
                auto mid = exNew(ar, exFmt(ar, "Final BM25 : words BM25 %.2f * document score %.2f", words, ds), one);
                auto two = ar.allocArray!(ExNode*)(1);
                two[0] = mid;
                top = exNew(ar, exFmt(ar, "Final Normalized BM25 : tanh(stretch factor 1/4 * Final BM25 %.2f)", words * ds), two);
                break;
            }
        case Scorer.tfidf, Scorer.tfidfDocnorm:
            {
                immutable norm = c.scorer == Scorer.tfidf ? docMaxF(c, doc) : docLen(c, doc);
                top = exNew(ar, exFmt(ar, "Final TFIDF : words TFIDF %.2f * document score %.2f / norm %lld / slop %lld",
                        words, ds, cast(long) norm, cast(long) querySlop(ec, root, doc)), one);
                break;
            }
        case Scorer.bm25:
            top = exNew(ar, exFmt(ar, "Final BM25 : words BM25 %.2f * document score %.2f / slop %lld", words, ds,
                    cast(long) querySlop(ec, root, doc)), one);
            break;
        case Scorer.dismax:
            top = inner;
            break;
        case Scorer.docscore, Scorer.hamming:
            break;
        }
    }
    ByteBuffer b;
    scope (exit)
        b.release();
    void put(ExNode* e)
    {
        if (e.kids is null)
        {
            repSimple(b, e.text);
            return;
        }
        repArrayHeader(b, 2);
        repSimple(b, e.text);
        repArrayHeader(b, e.kids.length);
        foreach (k; e.kids)
            put(k);
    }

    put(top);
    return ar.dupString(cast(const(char)[]) b.data);
}

/// The reply's score entry: the score, or [score, explanation] (BM25STD.NORM
/// gets its top line here, over the best score).
private void repScoreEx(ref ByteBuffer o, ref const SearchOpts so, double score, double raw,
        scope const(char)[] ex, double maxRaw) @nogc nothrow @trusted
{
    char[48] sb = void;
    if (!so.explainscore)
    {
        if (gRespProto >= 3)
        {
            o.append(",");
            o.append(fmtScore(sb, score));
            o.append("\r\n");
        }
        else
            repBulk(o, fmtScore(sb, score));
        return;
    }
    repArrayHeader(o, 2);
    if (gRespProto >= 3)
    {
        o.append(",");
        o.append(fmtScore(sb, score));
        o.append("\r\n");
    }
    else
        repBulk(o, fmtScore(sb, score));
    if (so.scorer == Scorer.bm25stdNorm)
    {
        import core.stdc.stdio : snprintf;

        char[160] t = void;
        immutable n = snprintf(t.ptr, t.length, "Final BM25STD.NORM: %.2f = Original Score: %.2f / Max Score: %.2f",
                score, raw, maxRaw);
        repArrayHeader(o, 2);
        repSimple(o, written(t[], n));
        repArrayHeader(o, 1);
    }
    o.append(ex);
}

/// TFIDF / BM25's "slop": how spread the query's words are in the document
/// (the shortest window holding one of each, less the words beyond the
/// first two; at least 1). Exact for two words; with three or more redis:8's
/// figure follows its own record walk (a known divergence).
private double querySlop(ref EvalCtx c, QNode* root, uint doc) @nogc nothrow @trusted
{
    // redis:8 (black box, 156/156 three-term layouts): consecutive matched
    // children with positions pair up; each pair's minimal distance d adds
    // d*d, and the slop is the integer part of the square root (2 terms: the
    // distance). Children without positions are stepped over. Any
    // aggregate counts: AND, phrase, OR and a word's stem union alike.
    // (an optional root the document matches is its aggregate)
    while (root.kind == QK.opt && root.a !is null && contains(root.a.set, doc))
        root = root.a;
    if (root.kind != QK.and && root.kind != QK.phrase && root.kind != QK.or && root.kind != QK.tunion)
        return 1;
    // (an intersection walks its children in redis:8's order: by size
    // estimate, as its explanation lists them)
    QNode*[64] ord = void;
    immutable nkid = root.kids.length < ord.length ? root.kids.length : ord.length;
    ord[0 .. nkid] = root.kids[0 .. nkid];
    if (root.kind == QK.and)
        foreach (i; 1 .. nkid)
        {
            auto x = ord[i];
            size_t j = i;
            while (j > 0 && ord[j - 1].est > x.est)
            {
                ord[j] = ord[j - 1];
                j--;
            }
            ord[j] = x;
        }
    c.lists.n = 0;
    c.starts.n = 0;
    // the children the document's record holds: an intersection's all (a
    // negation or an unmatched optional as a virtual one), a union's matches
    size_t inRec = 0;
    foreach (k; ord[0 .. nkid])
    {
        // (a negation of what the index lacks leaves no record)
        if (root.kind == QK.and || root.kind == QK.phrase
                ? !((k.kind == QK.not || k.kind == QK.opt) && k.a !is null && k.a.est == 0) : contains(k.set, doc))
            inRec++;
        if (k.kind == QK.opt)
        {
            if (!contains(k.a.set, doc))
                continue;
            k = k.a;
        }
        if (k.kind == QK.not || !hasPositions(k))
            continue;
        // (a child that does not match the document has no part)
        if (k.kind != QK.term && k.set !is null && !contains(k.set, doc))
            continue;
        positionsOf(c, k, doc, c.pa);
        if (c.pa.n == 0)
            continue;
        c.starts.put(cast(uint) c.lists.n);
        foreach (x; c.pa[])
            c.lists.put(x);
    }
    immutable nk = c.starts.n;
    if (nk < 2)
        return inRec > 1 ? cast(double)(inRec - 1) : 1;
    c.starts.put(cast(uint) c.lists.n);
    auto L = c.lists[];
    auto S = c.starts[];
    double sum = 0;
    foreach (k; 1 .. nk)
    {
        // the two sorted position lists: their closest pair
        auto x = L[S[k - 1] .. S[k]];
        auto y = L[S[k] .. S[k + 1]];
        size_t i = 0, j = 0;
        long best = long.max;
        while (i < x.length && j < y.length)
        {
            immutable dd = cast(long) y[j] - cast(long) x[i];
            immutable ad = dd < 0 ? -dd : dd;
            if (ad < best)
                best = ad;
            if (best <= 1)
                break;
            if (y[j] > x[i])
                i++;
            else
                j++;
        }
        sum += cast(double) best * cast(double) best;
    }
    import core.stdc.math : sqrt;

    // (no pair apart — a word, its phonetic code and its stem on one
    // position; a word beside negations — counts one per child of the
    // record past the first: redis:8 on the wire)
    if (sum == 0)
        return cast(double)(inRec > nk ? inRec - 1 : nk - 1);
    immutable sl = cast(long) sqrt(sum);
    return sl < 1 ? 1 : cast(double) sl;
}

// ------------------------------------------------------------------ finalize

/// Resolve field modifiers into each node's mask, expand query words into
/// their stems (unless VERBATIM), drop stopwords.
/// An error finalizeNode found (this thread's query; null: none):
/// SEARCH_QUERY_BAD's text, or with SEARCH_SYNTAX the invalid `$phonetic`.
private const(char)[] tlsQueryErr, tlsQueryErrCode;
/// The language this thread's query stems in (buildQuery sets it).
package Lang tlsQueryLang;

private QNode* finalizeNode(FtIndex* ix, ref Arena ar, QNode* n, uint mask, bool hasMod,
        bool verbatim, ubyte phon = 0) @nogc nothrow @trusted
{
    // (`$phonetic` on a term checks its fields; on a group it only passes down)
    immutable ownPhon = n.kind == QK.term && n.phon != 0;
    if (n.kind == QK.term && n.word && n.phonBad.length)
    {
        tlsQueryErrCode = "SEARCH_SYNTAX";
        tlsQueryErr = n.phonBad;
        return n;
    }
    if (n.phon)
        phon = n.phon;
    if (n.hasMod)
    {
        mask = hasMod ? (mask & n.emask) : n.emask;
        hasMod = true;
    }
    n.mask = hasMod ? mask : uint.max;
    switch (n.kind)
    {
    case QK.term:
        if (!n.word)
            return n;
        n.word = false;
        if (n.noStem)
            return n;
        return expandWord(ix, ar, n, mask, hasMod, verbatim, phon, ownPhon);
    case QK.and, QK.or:
        {
            size_t w = 0;
            foreach (k; n.kids)
            {
                auto x = finalizeNode(ix, ar, k, mask, hasMod, verbatim, phon);
                if (x.kind != QK.empty)
                    n.kids[w++] = x;
            }
            n.kids = n.kids[0 .. w];
            if (w == 0)
            {
                auto e = cast(QNode*) ar.alloc(QNode.sizeof, QNode.alignof);
                *e = QNode.init;
                e.kind = QK.empty;
                return e;
            }
            if (w == 1 && n.weight == 1 && n.slop < 0)
                return n.kids[0];
            return n;
        }
    case QK.not, QK.opt:
        n.a = finalizeNode(ix, ar, n.a, mask, hasMod, verbatim, phon);
        if (n.a.kind == QK.empty)
            return n.a;
        if (n.kind == QK.not && n.a.kind == QK.not)
            return n.a.a; // a double negation cancels
        return n;
    case QK.phrase:
        foreach (k; n.kids)
            k.mask = n.mask;
        return n;
    default:
        return n;
    }
}

private QNode* expandWord(FtIndex* ix, ref Arena ar, QNode* n, uint mask, bool hasMod,
        bool verbatim, ubyte phon = 0, bool ownPhon = false) @nogc nothrow @trusted
{
    import dreads.ftstem : stemFor;
    import dreads.ftphon : doubleMetaphone;

    uint stemMask = 0, phonMask = 0;
    foreach (ref f; ix.fields)
        if (f.type == FtType.text)
        {
            if (!(f.flags & FF_NOSTEM))
                stemMask |= f.tbit;
            if (f.flags & FF_PHONETIC)
                phonMask |= f.tbit;
        }
    immutable sm = hasMod ? (mask & stemMask) : stemMask;
    // (a field that does not stem expands no phonetic code either)
    immutable pm = hasMod ? (mask & phonMask & stemMask) : (phonMask & stemMask);
    // (`$phonetic` where no phonetic field can answer; a modifier naming no
    // TEXT field matches nothing instead)
    if (!(hasMod && mask == 0) && ((ownPhon && (hasMod ? (mask & phonMask) : phonMask) == 0)
            || (phon != 0 && phonMask == 0)))
    {
        if (!verbatim) // (VERBATIM expands nothing: nothing to refuse)
            tlsQueryErr = "field does not support phonetics";
        return n;
    }
    if (verbatim || ix.txt is null)
        return n;
    auto syns = ix.syn !is null ? ix.syn.groupsOf(n.s) : null;
    // PHONETIC: the word's Double Metaphone code as `<CODE` (unless
    // `$phonetic: false`), after the word itself
    const(char)[] pcode;
    if (pm != 0 && phon != 2)
    {
        auto pb = cast(char*) ar.alloc(16, 1);
        auto code = doubleMetaphone(n.s, pb[1 .. 16]);
        if (code.length)
        {
            pb[0] = '<';
            pcode = pb[0 .. code.length + 1];
        }
    }
    if (sm == 0)
        return n; // (no field that stems: no synonym, no phonetic code either)
    auto sb = cast(char*) ar.alloc(n.s.length * 2 + 25, 1);
    auto st = stemFor(tlsQueryLang, n.s, sb[1 .. n.s.length * 2 + 24]);
    sb[0] = '+';
    QNode* mkT(const(char)[] s, ubyte ex, uint m)
    {
        auto t = cast(QNode*) ar.alloc(QNode.sizeof, QNode.alignof);
        *t = QNode.init;
        t.kind = QK.term;
        t.s = s;
        t.expand = ex;
        t.mask = m;
        return t;
    }

    auto u = cast(QNode*) ar.alloc(QNode.sizeof, QNode.alignof);
    *u = QNode.init;
    u.kind = QK.tunion;
    u.mask = n.mask;
    immutable same = st == n.s;
    auto ks = cast(QNode**) ar.alloc((4 + syns.length) * (QNode*).sizeof, (QNode*).alignof);
    size_t nk = 0;
    ks[nk++] = n;
    // the word's synonym groups, its phonetic code, then its stems
    foreach (gt; syns)
        ks[nk++] = mkT(gt, 1, hasMod ? mask : uint.max);
    if (pcode.length)
        ks[nk++] = mkT(pcode, 1, hasMod ? mask : uint.max);
    if (sm != 0)
    {
        ks[nk++] = mkT(sb[0 .. st.length + 1], 1, hasMod ? sm : uint.max);
        if (!same)
            ks[nk++] = mkT(st, 2, hasMod ? sm : uint.max);
    }
    u.kids = ks[0 .. nk];
    return u;
}

// ------------------------------------------------------------------ FT.EXPLAIN

private void explainNode(FtIndex* ix, QNode* n, int depth, ref ByteBuffer o) @nogc nothrow @trusted
{
    void indent(int d)
    {
        foreach (_; 0 .. d)
            o.append("  ");
    }

    void pfx(uint mask)
    {
        if (mask == uint.max)
            return;
        if (mask == 0)
        {
            o.append("@NULL:");
            return;
        }
        o.append("@");
        bool first = true;
        foreach (ref f; ix.fields)
            if (f.type == FtType.text && (f.tbit & mask))
            {
                if (!first)
                    o.append("|");
                o.append(f.attr);
                first = false;
            }
        o.append(":");
    }

    void attrs(QNode* x)
    {
        if (x.weight == 1 && x.slop < 0)
            return;
        o.append(" => {");
        char[48] nb = void;
        if (x.weight != 1)
        {
            o.append(" $weight: ");
            o.append(ftFmtNum(nb, x.weight));
            o.append(";");
        }
        if (x.slop >= 0)
        {
            o.append(" $slop: ");
            o.append(ftFmtNum(nb, x.slop));
            o.append("; $inorder: ");
            o.append(x.inorder ? "true" : "false");
            o.append(";");
        }
        o.append(" }");
    }

    void block(scope const(char)[] head, QNode*[] kids, QNode* x)
    {
        pfx(x.mask);
        o.append(head);
        o.append(" {\n");
        foreach (k; kids)
            explainNode(ix, k, depth + 1, o);
        indent(depth);
        o.append("}");
        attrs(x);
        o.append("\n");
    }

    indent(depth);
    switch (n.kind)
    {
    case QK.term:
        pfx(n.mask);
        o.append(n.s);
        if (n.expand)
            o.append("(expanded)");
        if (n.weight != 1)
        {
            char[48] nb = void;
            o.append(" => {$weight: ");
            o.append(ftFmtNum(nb, n.weight));
            o.append(";}");
        }
        o.append("\n");
        return;
    case QK.tunion, QK.or:
        return block("UNION", n.kids, n);
    case QK.and:
        return block("INTERSECT", n.kids, n);
    case QK.phrase:
        return block("EXACT", n.kids, n);
    case QK.not, QK.opt:
        pfx(n.mask);
        o.append(n.kind == QK.not ? "NOT{\n" : "OPTIONAL{\n");
        explainNode(ix, n.a, depth + 1, o);
        indent(depth);
        o.append("}\n");
        return;
    case QK.prefix, QK.suffix, QK.infix, QK.fuzzy:
        pfx(n.mask);
        o.append(n.kind == QK.prefix ? "PREFIX{" : n.kind == QK.suffix ? "SUFFIX{*"
                : n.kind == QK.infix ? "INFIX{*" : "FUZZY{");
        o.append(n.raw.length ? n.raw : n.s);
        o.append(n.kind == QK.prefix || n.kind == QK.infix ? "*}" : "}");
        attrs(n);
        o.append("\n");
        return;
    case QK.tag:
        pfx(n.mask);
        o.append("TAG:@");
        o.append(n.field >= 0 ? ix.fields[n.field].attr : "");
        o.append(" {\n");
        foreach (ref t; n.tags)
        {
            indent(depth + 1);
            pfx(n.mask);
            final switch (t.mode)
            {
            case TagMode.exact:
                o.append(t.s);
                break;
            case TagMode.prefix:
                o.append("PREFIX{");
                o.append(t.s);
                o.append("*}");
                break;
            case TagMode.suffix:
                o.append("SUFFIX{*");
                o.append(t.s);
                o.append("}");
                break;
            case TagMode.infix:
                o.append("INFIX{*");
                o.append(t.s);
                o.append("*}");
                break;
            }
            o.append("\n");
        }
        indent(depth);
        o.append("}");
        attrs(n);
        o.append("\n");
        return;
    case QK.num:
        {
            import core.stdc.stdio : snprintf;

            char[330] b1 = void, b2 = void; // (%f of 1e308)
            const(char)[] fmt(ref char[330] b, double v)
            {
                if (v == double.infinity)
                    return "inf";
                if (v == -double.infinity)
                    return "-inf";
                return written(b[], snprintf(b.ptr, b.length, "%f", v));
            }

            o.append("NUMERIC {");
            o.append(fmt(b1, n.lo));
            o.append(n.loEx ? " < @" : " <= @");
            o.append(n.field >= 0 ? ix.fields[n.field].attr : "");
            o.append(n.hiEx ? " < " : " <= ");
            o.append(fmt(b2, n.hi));
            o.append("}");
            attrs(n);
            o.append("\n");
            return;
        }
    case QK.gshape:
        {
            char[16] pb = void;
            import core.stdc.stdio : snprintf;

            immutable k = snprintf(pb.ptr, pb.length, "%d ", n.lev);
            o.append("GEOSHAPE{");
            o.append(pb[0 .. k]);
            o.append(n.s);
            o.append("}");
            attrs(n);
            o.append("\n");
            return;
        }
    case QK.missing:
        o.append("ISMISSING{");
        o.append(ix.fields[n.field].attr);
        o.append("}");
        attrs(n);
        o.append("\n");
        return;
    case QK.geo:
        {
            import core.stdc.stdio : snprintf;

            char[200] gb = void;
            immutable k = snprintf(gb.ptr, gb.length, "GEO %.*s:{%f,%f --> %f %.*s}",
                    cast(int)(n.field >= 0 ? ix.fields[n.field].attr.length : 0),
                    n.field >= 0 ? ix.fields[n.field].attr.ptr : "".ptr, n.lo, n.hi,
                    n.radius, cast(int) n.s.length, n.s.ptr);
            o.append(gb[0 .. k < gb.length ? k : gb.length - 1]);
            attrs(n);
            o.append("\n");
            return;
        }
    case QK.all:
        o.append("<WILDCARD>\n");
        return;
    default:
        o.append("<empty>\n");
        return;
    }
}

/// The query of `blob` for field `vd` (arena copies): see VQ.
private VQ queryVec(VecDef* vd, scope const(char)[] blob, ref Arena ar) @nogc nothrow @trusted
{
    import core.stdc.math : sqrt;

    VQ q;
    auto rf = ar.allocArray!float(vd.dim + 1)[0 .. vd.dim];
    vd.decodeBlob(blob, rf);
    q.rawF = rf;
    q.f = ar.allocArray!float(vd.dim + 1)[0 .. vd.dim];
    q.f[] = rf[];
    vd.prepare(q.f);
    double nn = 0;
    foreach (x; rf)
        nn += cast(double) x * x;
    q.qnorm = sqrt(nn);
    if (vd.vtype == VType.float64)
    {
        q.d = ar.allocArray!double(vd.dim + 1)[0 .. vd.dim];
        foreach (i; 0 .. vd.dim)
            memcpy(&q.d[i], blob.ptr + 8 * i, 8);
        if (vd.metric == VMetric.cos)
        {
            double qq = 0;
            foreach (x; q.d)
                qq += x * x;
            immutable double n = sqrt(qq);
            if (n > 0)
                foreach (ref x; q.d)
                    x = x / n;
        }
    }
    return q;
}

/// The SIMD distance of the stored row `vid` (the engine's own dot products):
/// what scans RANK by. Close to distTo but not its exact digits — candidates
/// are re-scored with distTo before anything is reported.
private double fastDist(VecDef* vd, ref const VQuery qy, double qsq, uint vid) @nogc nothrow @trusted
{
    immutable double sim = vd.vs.cosine(qy, vid);
    return vd.metric == VMetric.l2 ? qsq - sim : 1.0 - sim;
}

/// |q|² of the query's row form (l2: fastDist's constant).
private double rowSq(ref const VQ q) @nogc nothrow
{
    double s = 0;
    foreach (x; q.f)
        s += cast(double) x * x;
    return s;
}

/// VECTOR_RANGE: every vector within `radius` (an exact scan). Leaves the
/// matches + distances in nd.hits (by doc id) for a $YIELD_DISTANCE_AS.
private IdSet vrangeEval(FtIndex* ix, QNode* nd, ref Arena ar) @nogc nothrow @trusted
{
    auto vd = ix.fields[nd.field].vec;
    if (vd.vs.c is null || vd.vs.length == 0)
        return null;
    auto qv = queryVec(vd, nd.blob, ar);
    auto tmp = vecScratch(vd.dim, 1);
    auto hs = ar.allocArray!VHit(vd.vs.length + 1);
    size_t n = 0;
    VQuery qy;
    qy.u = qv.f;
    immutable qsq = rowSq(qv);
    // the SIMD distance discards the clearly-outside; the exact one decides
    immutable double slack = 1e-6 * vd.dim * (1.0 + qsq);
    foreach (vid; 0 .. vd.vs.c.top)
    {
        if (!vd.vs.c.nodes[vid].live)
            continue;
        import core.stdc.math : fabs;

        immutable fd = fastDist(vd, qy, qsq, vid);
        if (fd > nd.radius + 1e-3 * (1.0 + fabs(nd.radius) + fabs(fd)) + slack)
            continue;
        immutable d = vd.distTo(qv, vid, tmp);
        if (d <= nd.radius)
            hs[n++] = VHit(vd.docOf[vid], d);
    }
    import std.algorithm.sorting : sort;

    sort!((a, b) => a.doc < b.doc)(hs[0 .. n]);
    nd.hits = hs[0 .. n];
    auto ids = ar.allocArray!uint(n + 1);
    foreach (k; 0 .. n)
        ids[k] = hs[k].doc;
    return ids[0 .. n];
}

/// Max-heap of the k best (dist, seq) — the worst on top.
private struct TopK
{
    VHit[] h;
    size_t n;
    const(ulong)* seq;

    bool worse(VHit a, VHit b) const @nogc nothrow @trusted
    {
        return a.dist > b.dist || (a.dist == b.dist && seq[a.doc] > seq[b.doc]);
    }

    void push(VHit x) @nogc nothrow @trusted
    {
        if (n < h.length)
        {
            size_t i = n++;
            h[i] = x;
            while (i > 0)
            {
                immutable pa = (i - 1) / 2;
                if (!worse(h[i], h[pa]))
                    break;
                auto t = h[i];
                h[i] = h[pa];
                h[pa] = t;
                i = pa;
            }
            return;
        }
        if (n == 0 || !worse(h[0], x))
            return;
        h[0] = x;
        size_t i = 0;
        for (;;)
        {
            size_t l = 2 * i + 1, r = l + 1, m = i;
            if (l < n && worse(h[l], h[m]))
                m = l;
            if (r < n && worse(h[r], h[m]))
                m = r;
            if (m == i)
                break;
            auto t = h[i];
            h[i] = h[m];
            h[m] = t;
            i = m;
        }
    }
}

private struct VidFilter
{
    const(ubyte)[] ok;

    bool pass(uint vid) const @nogc nothrow
    {
        return vid < ok.length && ok[vid] != 0;
    }
}

/// KNN: the k nearest documents of `filter` (all when ks.star), best first
/// (distance, then indexing order). FLAT, ADHOC_BF and small filters scan
/// exactly; otherwise the HNSW graph is walked (filtered: the filter only
/// gates the results, never the walk). Reported distances are exact.
private VHit[] knnEval(FtIndex* ix, ref const KnnSpec ks, IdSet filter, ref Arena ar) @nogc nothrow @trusted
{
    auto vd = ix.fields[ks.field].vec;
    if (ks.k == 0 || vd.vs.c is null || vd.vs.length == 0)
        return null;
    auto qv = queryVec(vd, ks.blob, ar);
    auto tmp = vecScratch(vd.dim, 1);
    immutable size_t k = cast(size_t)(ks.k < cast(long) vd.vs.length ? ks.k : vd.vs.length);
    immutable size_t efr = ks.efr > 0 ? cast(size_t) ks.efr : vd.efr;
    immutable size_t ef = efr > k ? efr : k;
    bool brute = vd.algo == VAlgo.flat || ks.policy == 1;
    if (!brute && !ks.star && ks.policy == 0)
    {
        // a selective filter: scanning it beats walking the graph past the
        // rejected majority. Measured (100k x 384, ftbench.py): a scan costs
        // ~0.2us per document of the filter, the filtered walk ~1.2us per
        // ef/selectivity (+ a fixed ~0.25ms) — i.e. scan while
        // |F|² <= 6·ef·N·(M/16) + 1200·|F|
        immutable double F = filter.length, N = vd.vs.length;
        brute = F * F <= 6.0 * ef * N * (vd.m / 16.0) + 1200.0 * F;
    }
    auto top = TopK(ar.allocArray!VHit(k + 1)[0 .. k], 0, ix.seqOf.p);
    if (brute)
    {
        // rank by the SIMD distance, keeping a margin past k, then re-score the
        // finalists exactly: the k reported are the exact k nearest
        immutable size_t kk = k * 2 + 8;
        auto pre = TopK(ar.allocArray!VHit(kk + 1)[0 .. kk], 0, ix.seqOf.p);
        VQuery qy;
        qy.u = qv.f;
        immutable qsq = rowSq(qv);
        // (VHit.doc is a DOC id in both heaps: TopK breaks ties by its seq)
        if (ks.star)
        {
            foreach (vid; 0 .. vd.vs.c.top)
                if (vd.vs.c.nodes[vid].live)
                    pre.push(VHit(vd.docOf[vid], fastDist(vd, qy, qsq, vid)));
        }
        else
        {
            // the filter's rows are scattered: fetch a few ahead of the scoring
            enum size_t AHEAD = 6;
            foreach (i, doc; filter)
            {
                if (i + AHEAD < filter.length)
                {
                    immutable nd = filter[i + AHEAD];
                    if (nd < vd.vidOf.n && vd.vidOf[nd])
                        vd.vs.prefetch(vd.vidOf[nd] - 1);
                }
                if (doc < vd.vidOf.n && vd.vidOf[doc])
                    pre.push(VHit(doc, fastDist(vd, qy, qsq, vd.vidOf[doc] - 1)));
            }
        }
        foreach (ref h; pre.h[0 .. pre.n])
            top.push(VHit(h.doc, vd.distTo(qv, vd.vidOf[h.doc] - 1, tmp)));
    }
    else
    {
        VQuery qy;
        qy.u = qv.f;
        size_t n;
        if (ks.star)
            n = vd.vs.annSearch(qy, ef);
        else
        {
            auto ok = ar.allocArray!ubyte(vd.vs.c.top + 1);
            ok[] = 0;
            foreach (doc; filter)
                if (doc < vd.vidOf.n && vd.vidOf[doc])
                    ok[vd.vidOf[doc] - 1] = 1;
            auto pred = VidFilter(ok);
            n = vd.vs.annSearchFiltered(qy, ef, 0, pred);
        }
        foreach (c; VectorSet.lastResults(n))
            top.push(VHit(vd.docOf[c.id], vd.distTo(qv, c.id, tmp)));
    }
    auto res = top.h[0 .. top.n];
    import std.algorithm.sorting : sort;

    auto sq = ix.seqOf.p;
    sort!((a, b) => a.dist < b.dist || (a.dist == b.dist && sq[a.doc] < sq[b.doc]))(res);
    return res;
}

/// The distance yielded for doc `id` by `y` (false: none).
private bool yieldOf(ref const VYield y, const(VHit)[] knn, uint id, out double d) @nogc nothrow
{
    const(VHit)[] hs = y.node !is null ? y.node.hits : knn;
    if (y.node is null)
    {
        foreach (ref h; hs) // a KNN holds k hits (unsorted by doc id)
            if (h.doc == id)
            {
                d = h.dist;
                return true;
            }
        return false;
    }
    size_t lo = 0, hi = hs.length;
    while (lo < hi)
    {
        immutable mid = (lo + hi) / 2;
        if (hs[mid].doc < id)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo < hs.length && hs[lo].doc == id)
    {
        d = hs[lo].dist;
        return true;
    }
    return false;
}

/// A distance as redis:8 prints it (%.12g of the float).
private const(char)[] fmtDist(return ref char[48] b, double d) @nogc nothrow @trusted
{
    import core.stdc.stdio : snprintf;

    immutable n = snprintf(b.ptr, b.length, "%.12g", d);
    return b[0 .. n];
}

// ------------------------------------------------------------------ FT.SEARCH

struct SearchOpts
{
    bool nocontent, withscores, withsortkeys, withpayloads, explainscore;
    // HIGHLIGHT / SUMMARIZE (F2b)
    bool hl, sum;
    const(RVal)[] hlFields, sumFields; // empty: every TEXT field
    const(char)[] hlOpen = "<b>", hlClose = "</b>";
    long sumFrags = 3, sumLen = 20;
    const(char)[] sumSep = "... ";
    HlTerms hlq; // the query's terms (set by the search)
    double maxRaw = 0; // EXPLAINSCORE under BM25STD.NORM: the best score (set by the search)
    void* hlRoot; // the query (QNode*), for each document's matched terms
    bool verbatim, nostopwords, inorder;
    bool tagPlain; // FT.HYBRID's text branch: a TAG match scores 0
    int slop = -1;
    Scorer scorer;
    const(RVal)[] infields;
    bool hasInfields;
    long offset = 0, num = 10;
    int dialect = 1;
    const(char)[] sortName;
    bool sortSet, sortDesc;
    import dreads.ftstem : Lang;

    Lang lang; // LANGUAGE (when langSet)
    bool langSet;
    const(RVal)[] ret; // RETURN specs (name [AS alias])...
    bool hasReturn;
    const(RVal)[] params;
    const(RVal)[] inkeys;
    bool hasInkeys;
    struct Filter
    {
        const(char)[] field;
        double lo, hi;
        bool loEx, hiEx;
    }

    Filter[16] filters;
    size_t nfilters;
    struct GeoF
    {
        const(char)[] field, unit;
        double lon, lat, radius;
    }

    GeoF[16] geos; // GEOFILTER field lon lat radius unit
    size_t ngeos;
}

/// A GEOFILTER number: strtod over the whole argument (blanks before it,
/// hex, nan and "" = 0 pass), but never an infinity.
private bool geoArgDouble(scope const(char)[] s, out double v) @nogc nothrow @trusted
{
    import core.stdc.stdlib : strtod;

    char[128] b = void;
    if (s.length >= b.length)
        return false;
    b[0 .. s.length] = s[];
    b[s.length] = 0;
    char* end;
    v = strtod(b.ptr, &end);
    if (end != b.ptr + s.length)
        return false;
    return !(v == double.infinity || v == -double.infinity);
}

/// FT.SEARCH SCORER.
enum Scorer : ubyte
{
    bm25std,
    tfidf,
    tfidfDocnorm,
    bm25,
    bm25stdNorm,
    bm25stdTanh,
    dismax,
    docscore,
    hamming,
}

/// Marks the global statistics appended to a scattered FT.SEARCH's partial form.
enum FT_STATS_MARK = "\x00dreads:ftstats";

/// Default DIALECT (FT.CONFIG SET DEFAULT_DIALECT): 1, as on the wire.
__gshared int gFtDefaultDialect = 1;

private bool parseBound(scope const(char)[] s, out double v, out bool ex) @nogc nothrow
{
    if (s.length && s[0] == '(')
    {
        ex = true;
        s = s[1 .. $];
    }
    if (eqICKeyword(s, "INF") || eqICKeyword(s, "+INF"))
    {
        v = double.infinity;
        return true;
    }
    if (eqICKeyword(s, "-INF"))
    {
        v = -double.infinity;
        return true;
    }
    return parseDouble(s, v);
}

/// Parse the FT.SEARCH options after the query. false = error written to `o`.
bool parseSearchOpts(const(RVal)[] a, ref SearchOpts so, ref ByteBuffer o) @nogc nothrow
{
    so.dialect = gFtDefaultDialect;
    size_t i = 0;
    void unknown(size_t at)
    {
        char[24] nb = void;
        import core.stdc.stdio : snprintf;

        immutable n = snprintf(nb.ptr, nb.length, "%d", cast(int)(at + 1));
        o.append("-SEARCH_ARG_UNRECOGNIZED Unknown argument `");
        appendSanitized(o, a[at].str);
        o.append("` at position ");
        o.append(nb[0 .. n]);
        o.append(" for <main>\r\n");
    }

    bool countList(size_t at, out const(RVal)[] list, scope const(char)[] what)
    {
        long n;
        if (at + 1 >= a.length || !parseLong(a[at + 1].str, n) || n < 0
                || at + 2 + n > a.length)
        {
            ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", what);
            return false;
        }
        list = a[at + 2 .. at + 2 + cast(size_t) n];
        return true;
    }

    while (i < a.length)
    {
        auto kw = a[i].str;
        if (eqICKeyword(kw, "NOCONTENT"))
        {
            so.nocontent = true;
            i++;
        }
        else if (eqICKeyword(kw, "VERBATIM"))
        {
            so.verbatim = true;
            i++;
        }
        else if (eqICKeyword(kw, "NOSTOPWORDS"))
        {
            so.nostopwords = true;
            i++;
        }
        else if (eqICKeyword(kw, "INORDER"))
        {
            so.inorder = true;
            i++;
        }
        else if (eqICKeyword(kw, "WITHSCORES"))
        {
            so.withscores = true;
            i++;
        }
        else if (eqICKeyword(kw, "WITHPAYLOADS"))
        {
            so.withpayloads = true;
            i++;
        }
        else if (eqICKeyword(kw, "WITHSORTKEYS"))
        {
            so.withsortkeys = true;
            i++;
        }
        else if (eqICKeyword(kw, "EXPLAINSCORE"))
        {
            so.explainscore = true;
            i++;
        }
        else if (eqICKeyword(kw, "FILTER"))
        {
            if (i + 3 >= a.length)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for FILTER");
                return false;
            }
            SearchOpts.Filter f;
            f.field = a[i + 1].str;
            if (!parseBound(a[i + 2].str, f.lo, f.loEx) || !parseBound(a[i + 3].str, f.hi, f.hiEx))
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Bad upper range: ", a[i + 3].str);
                return false;
            }
            if (so.nfilters < so.filters.length)
                so.filters[so.nfilters++] = f;
            i += 4;
        }
        else if (eqICKeyword(kw, "GEOFILTER"))
        {
            import dreads.ftgeo : geoUnitFactor;

            if (i + 5 >= a.length)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "GEOFILTER requires 5 arguments");
                return false;
            }
            SearchOpts.GeoF g;
            g.field = a[i + 1].str;
            if (!geoArgDouble(a[i + 2].str, g.lon))
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for <lon>: Could not convert argument to expected type");
                return false;
            }
            if (!geoArgDouble(a[i + 3].str, g.lat))
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for <lat>: Could not convert argument to expected type");
                return false;
            }
            if (!geoArgDouble(a[i + 4].str, g.radius))
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for <radius>: Could not convert argument to expected type");
                return false;
            }
            double fac;
            if (!geoUnitFactor(a[i + 5].str, fac))
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Unknown distance unit ", a[i + 5].str);
                return false;
            }
            g.unit = a[i + 5].str;
            if (so.ngeos < so.geos.length)
                so.geos[so.ngeos++] = g;
            i += 6;
        }
        else if (eqICKeyword(kw, "INKEYS"))
        {
            if (!countList(i, so.inkeys, "INKEYS"))
                return false;
            so.hasInkeys = true;
            i += 2 + so.inkeys.length;
        }
        else if (eqICKeyword(kw, "INFIELDS"))
        {
            if (!countList(i, so.infields, "INFIELDS"))
                return false;
            so.hasInfields = true;
            i += 2 + so.infields.length;
        }
        else if (eqICKeyword(kw, "RETURN"))
        {
            if (!countList(i, so.ret, "RETURN"))
                return false;
            for (size_t j = 0; j < so.ret.length; j++)
                if (j + 1 < so.ret.length && eqICKeyword(so.ret[j + 1].str, "AS"))
                {
                    if (j + 2 >= so.ret.length)
                    {
                        o.append("-SEARCH_PARSE_ARGS RETURN path AS name - must be accompanied with NAME\r\n");
                        return false;
                    }
                    j += 2;
                }
            so.hasReturn = so.ret.length > 0;
            if (so.ret.length == 0)
                so.nocontent = true; // RETURN 0: ids only
            i += 2 + so.ret.length;
        }
        else if (eqICKeyword(kw, "SUMMARIZE") || eqICKeyword(kw, "HIGHLIGHT"))
        {
            immutable isHl = eqICKeyword(kw, "HIGHLIGHT");
            immutable string what = isHl ? "HIGHLIGHT" : "SUMMARIZE";
            if (isHl)
                so.hl = true;
            else
                so.sum = true;
            i++;
            while (i < a.length)
            {
                auto s = a[i].str;
                if (eqICKeyword(s, "FIELDS"))
                {
                    long n;
                    if (i + 1 >= a.length || !parseLong(a[i + 1].str, n) || n < 0 || i + 2 + n > a.length)
                    {
                        ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", what);
                        return false;
                    }
                    (isHl ? so.hlFields : so.sumFields) = a[i + 2 .. i + 2 + cast(size_t) n];
                    i += 2 + cast(size_t) n;
                }
                else if (!isHl && (eqICKeyword(s, "FRAGS") || eqICKeyword(s, "LEN")))
                {
                    long n;
                    if (i + 1 >= a.length || !parseLong(a[i + 1].str, n) || n < 0)
                    {
                        ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", what);
                        return false;
                    }
                    if (eqICKeyword(s, "FRAGS"))
                        so.sumFrags = n;
                    else
                        so.sumLen = n;
                    i += 2;
                }
                else if (!isHl && eqICKeyword(s, "SEPARATOR"))
                {
                    if (i + 1 >= a.length)
                    {
                        ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", what);
                        return false;
                    }
                    so.sumSep = a[i + 1].str;
                    i += 2;
                }
                else if (isHl && eqICKeyword(s, "TAGS"))
                {
                    if (i + 2 >= a.length)
                    {
                        ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", what);
                        return false;
                    }
                    so.hlOpen = a[i + 1].str;
                    so.hlClose = a[i + 2].str;
                    i += 3;
                }
                else
                    break;
            }
        }
        else if (eqICKeyword(kw, "SLOP"))
        {
            long v;
            if (i + 1 >= a.length || !parseLong(a[i + 1].str, v) || v < 0)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for SLOP");
                return false;
            }
            so.slop = v > int.max ? int.max : cast(int) v;
            i += 2;
        }
        else if (eqICKeyword(kw, "SCORER"))
        {
            if (i + 1 >= a.length)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for SCORER");
                return false;
            }
            auto sc = a[i + 1].str;
            static immutable string[9] names = ["BM25STD", "TFIDF", "TFIDF.DOCNORM", "BM25",
                "BM25STD.NORM", "BM25STD.TANH", "DISMAX", "DOCSCORE", "HAMMING"];
            bool known;
            foreach (k, nm; names)
                if (eqICKeyword(sc, nm))
                {
                    so.scorer = cast(Scorer) k;
                    known = true;
                }
            if (!known)
            {
                ftErr(o, "SEARCH_QUERY_BAD", "No such scorer ", sc);
                return false;
            }
            i += 2;
        }
        else if (eqICKeyword(kw, "TIMEOUT")
                || eqICKeyword(kw, "LANGUAGE") || eqICKeyword(kw, "EXPANDER")
                || eqICKeyword(kw, "PAYLOAD"))
        {
            if (i + 1 >= a.length)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", kw);
                return false;
            }
            if (eqICKeyword(kw, "LANGUAGE"))
            {
                import dreads.ftstem : parseLang;

                if (!parseLang(a[i + 1].str, so.lang))
                {
                    ftErr(o, "SEARCH_QUERY_BAD", "No such language");
                    return false;
                }
                so.langSet = true;
            }
            i += 2;
        }
        else if (eqICKeyword(kw, "SORTBY"))
        {
            if (so.sortSet)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Multiple SORTBY steps are not allowed");
                return false;
            }
            if (i + 1 >= a.length)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "SORTBY requires a field");
                return false;
            }
            so.sortSet = true;
            so.sortName = a[i + 1].str;
            if (so.sortName.length && so.sortName[0] == '@')
                so.sortName = so.sortName[1 .. $];
            i += 2;
            if (i < a.length && (eqICKeyword(a[i].str, "ASC") || eqICKeyword(a[i].str, "DESC")))
            {
                so.sortDesc = eqICKeyword(a[i].str, "DESC");
                i++;
            }
            if (i < a.length && eqICKeyword(a[i].str, "WITHCOUNT"))
                i++;
        }
        else if (eqICKeyword(kw, "LIMIT"))
        {
            if (i + 2 >= a.length)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "LIMIT requires two arguments");
                return false;
            }
            long off, num;
            if (!parseLong(a[i + 1].str, off) || !parseLong(a[i + 2].str, num) || off < 0 || num < 0)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "LIMIT needs two numeric arguments");
                return false;
            }
            if (num == 0 && off != 0)
            {
                ftErr(o, "SEARCH_LIMIT_OVER", "The `offset` of the LIMIT must be 0 when `num` is 0");
                return false;
            }
            if (off > LIMIT_MOST || num > LIMIT_MOST)
            {
                ftErr(o, "SEARCH_LIMIT_OVER", off > LIMIT_MOST ? "OFFSET exceeds maximum of 1000000"
                        : "LIMIT exceeds maximum of 1000000");
                return false;
            }
            so.offset = off;
            so.num = num;
            i += 3;
        }
        else if (eqICKeyword(kw, "PARAMS"))
        {
            if (!countList(i, so.params, "PARAMS"))
                return false;
            if (so.params.length % 2)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Parameters must be name value pairs");
                return false;
            }
            i += 2 + so.params.length;
        }
        else if (eqICKeyword(kw, "DIALECT"))
        {
            long d;
            if (i + 1 >= a.length || !parseLong(a[i + 1].str, d) || d < 1 || d > 4)
            {
                ftErr(o, "SEARCH_PARSE_ARGS",
                        "DIALECT requires a non negative integer >=1 and <= 4");
                return false;
            }
            so.dialect = cast(int) d;
            i += 2;
        }
        else
        {
            unknown(i);
            return false;
        }
    }
    if (so.explainscore && !so.withscores)
    {
        ftErr(o, "SEARCH_PARSE_ARGS", "EXPLAINSCORE must be accompanied with WITHSCORES");
        return false;
    }
    return true;
}

/// One result: its doc id, and the sort key (when SORTBY).
private struct Hit
{
    uint id;
    ulong seq; // tie order
    ubyte kind; // 0 missing, 1 number, 2 string, 3 JSON array led by `str`, 4 JSON array led by a null
    double num;
    const(char)[] str; // kind 1 with str set: ordered by number, shown as `$str`
    double kd = double.nan; // KNN distance (KNN queries)
    double score = double.nan; // the scorer's (no TEXT field: nan)
    const(char)[] ex; // EXPLAINSCORE: the explanation (RESP; BM25STD.NORM: its inner part)
    double raw = double.nan; // (BM25STD.NORM: the score before the division)
}

/// BM25STD.NORM: every score over the best one.
private void normalizeScores(Hit[] hits) @nogc nothrow
{
    double mx = 0;
    foreach (ref h; hits)
        if (h.score > mx)
            mx = h.score;
    if (mx > 0)
        foreach (ref h; hits)
            h.score = h.score / mx;
}

/// Default order: higher score first; equal (or nan) scores by indexing order.
private bool scoreBefore(ref const Hit a, ref const Hit b) @nogc nothrow pure @safe
{
    return scoreBefore2(a.score, a.seq, b.score, b.seq);
}

private bool scoreBefore2(double as, ulong aq, double bs, ulong bq) @nogc nothrow pure @safe
{
    immutable an = as != as, bn = bs != bs;
    if (!an && !bn && as != bs)
        return as > bs;
    if (an != bn)
        return bn; // a number before a nan
    return aq < bq;
}

/// A score as redis:8 prints it (Grisu2 digits, its notation rules).
const(char)[] fmtScore(return ref char[48] buf, double d) @nogc nothrow @trusted
{
    import dreads.dtoa : fmtRedisDouble;

    return fmtRedisDouble(buf, d);
}

private int cmpHit(ref const Hit x, ref const Hit y, bool desc) @nogc nothrow pure @safe
{
    // missing values go last in both directions
    if (x.kind == 0 || y.kind == 0)
        return (x.kind == 0) - (y.kind == 0);
    int c;
    // (ON JSON an array's value orders before every plain one: one led by a
    // null first, the others by their first string)
    immutable rx = x.kind == 4 ? 0 : x.kind == 3 ? 1 : 2, ry = y.kind == 4 ? 0 : y.kind == 3 ? 1 : 2;
    if (x.kind == 1 && y.kind == 1)
        c = x.num < y.num ? -1 : x.num > y.num ? 1 : 0;
    else if (rx != ry)
        c = rx < ry ? -1 : 1;
    else if (rx == 0)
        c = 0;
    else
    {
        auto a = x.str, b = y.str;
        immutable m = a.length < b.length ? a.length : b.length;
        c = 0;
        foreach (k; 0 .. m)
            if (a[k] != b[k])
            {
                c = cast(ubyte) a[k] < cast(ubyte) b[k] ? -1 : 1;
                break;
            }
        if (c == 0)
            c = a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
    }
    return desc ? -c : c;
}

private void sortHits(Hit[] h, bool desc) @nogc nothrow
{
    import std.algorithm.sorting : sort;

    // ties by doc id — reversed with the direction, as redis:8 orders them
    sort!((a, b) {
        immutable c = cmpHit(a, b, desc);
        return c != 0 ? c < 0 : (desc ? a.seq > b.seq : a.seq < b.seq);
    })(h);
}

/// Sort-key bytes for the wire (WITHSORTKEYS): `#<num>` / `$<str>`.
private void repSortKey(ref ByteBuffer o, ref const Hit h) @nogc nothrow
{
    if (h.kind == 0 || h.kind == 4)
    {
        repNullBulk(o);
        return;
    }
    char[48] b = void;
    if (h.kind == 1 && h.str is null)
    {
        // (redis:8 shows a numeric sort key "%.17g")
        import core.stdc.stdio : snprintf;

        auto s = b[0 .. snprintf(b.ptr, b.length, "%.17g", h.num)];
        o.append("$");
        appendNum(o, s.length + 1);
        o.append("\r\n#");
        o.append(s);
        o.append("\r\n");
    }
    else
    {
        o.append("$");
        appendNum(o, h.str.length + 1);
        o.append("\r\n$");
        o.append(h.str);
        o.append("\r\n");
    }
}

/// The order redis:8 lists a reply's document fields in: one lookup shared by
/// the whole reply, each field placed where it was first seen (going through
/// the documents in reply order, each in its hash's own order).
private struct FieldOrder
{
    MVec!(const(char)[]) names;

    void note(RObj* obj) @nogc nothrow @trusted
    {
        foreach (fk, ref fv; obj.hash)
            if (!has(fk))
                names.put(fk);
    }

    bool has(scope const(char)[] k) @nogc nothrow
    {
        foreach (x; names[])
            if (x == k)
                return true;
        return false;
    }

    void free() @nogc nothrow
    {
        names.free();
    }
}

/// HIGHLIGHT / SUMMARIZE of one field's value (unchanged when neither asks
/// for this field). A clause with FIELDS applies to those; one without, to the
/// fields the query names explicitly (RETURN's and both FIELDS lists), or to
/// every returned field (any type, in the schema or not) when it names none.
private const(char)[] hlValue(FtIndex* ix, ref const SearchOpts so, scope const(char)[] field,
        const(char)[] v, ref Arena ar, ref const HlTerms q) @nogc nothrow @trusted
{
    import dreads.fthl : highlightText, summarizeText;

    if (!so.hl && !so.sum)
        return v;
    int fi = -1;
    foreach (i, ref f; ix.fields)
        if (f.ident == field || f.attr == field)
            fi = cast(int) i;
    bool listed(const(RVal)[] fs)
    {
        foreach (ref x; fs)
            if (fi >= 0 ? (x.str == ix.fields[fi].attr || x.str == ix.fields[fi].ident) : x.str == field)
                return true;
        return false;
    }

    bool returned()
    {
        for (size_t j = 0; j < so.ret.length; j++)
        {
            if (fi >= 0 ? (so.ret[j].str == ix.fields[fi].attr || so.ret[j].str == ix.fields[fi].ident)
                    : so.ret[j].str == field)
                return true;
            if (j + 2 < so.ret.length && eqICKeyword(so.ret[j + 1].str, "AS"))
                j += 2;
        }
        return false;
    }

    immutable named = so.ret.length || so.hlFields.length || so.sumFields.length;
    bool inNamed()
    {
        return !named || returned() || listed(so.hlFields) || listed(so.sumFields);
    }

    immutable doHl = so.hl && (so.hlFields.length ? listed(so.hlFields) : inNamed());
    immutable doSum = so.sum && (so.sumFields.length ? listed(so.sumFields) : inNamed());
    if (doSum)
        return summarizeText(v, q, so.sumFrags, so.sumLen, so.sumSep, doHl, so.hlOpen, so.hlClose, ar);
    // (HIGHLIGHT alone marks TEXT fields only)
    if (doHl && fi >= 0 && ix.fields[fi].type == FtType.text)
        return highlightText(v, q, so.hlOpen, so.hlClose, ar);
    return v;
}

/// The terms a document matched the query with (what HIGHLIGHT marks, as
/// redis:8 does: a term holding the document in the node's fields; of a
/// pattern, its first expansion holding it).
private HlTerms docMatchedTerms(FtIndex* ix, QNode* root, uint doc, ref Arena ar) @nogc nothrow @trusted
{
    MVec!(const(char)[]) got;
    scope (exit)
        got.free();
    auto tx = ix.txt;
    bool has(scope const(char)[] t, uint mask)
    {
        auto id = tx.dict.get(t);
        if (id is null)
            return false;
        TEnt e;
        return tx.find(tx.posts[*id], doc, e) && (e.mask & mask) != 0;
    }

    void walk(QNode* n)
    {
        if (n is null || n.kind == QK.not)
            return;
        if (n.kind == QK.term)
        {
            if (has(n.s, n.mask))
                got.put(n.s);
        }
        else if (n.kind == QK.prefix || n.kind == QK.suffix || n.kind == QK.infix || n.kind == QK.fuzzy)
        {
            foreach (t; patternTerms(tx, n, ar))
                if (has(t, n.mask))
                {
                    got.put(t);
                    break;
                }
        }
        foreach (k; n.kids)
            walk(k);
        walk(n.a);
        walk(n.b);
    }

    HlTerms r;
    if (tx is null)
        return r;
    walk(root);
    auto t = ar.allocArray!(const(char)[])(got.n + 1)[0 .. got.n];
    t[] = got.p[0 .. got.n];
    r.terms = t;
    r.lang = tlsQueryLang;
    r.stopwords = ix.stopwords;
    r.customStop = ix.customStop;
    return r;
}

/// The query's terms for HIGHLIGHT / SUMMARIZE (negated parts left out).
private void collectHlTerms(QNode* n, ref Arena ar, ref MVec!(const(char)[]) terms,
        ref MVec!(const(char)[]) prefixes) @nogc nothrow @trusted
{
    if (n is null || n.kind == QK.not)
        return;
    if (n.kind == QK.term)
        terms.put(n.s);
    else if (n.kind == QK.prefix)
        prefixes.put(n.s);
    foreach (k; n.kids)
        collectHlTerms(k, ar, terms, prefixes);
    collectHlTerms(n.a, ar, terms, prefixes);
    collectHlTerms(n.b, ar, terms, prefixes);
}

/// Render one document's reply part (key included) in the client protocol.
private void renderDoc(FtIndex* ix, ref const SearchOpts so, ref const Hit h, int sortField,
        Keyspace* ks, ref ByteBuffer o, const(VYield)[] ys = null, const(VHit)[] knn = null,
        bool vecQ = false, FieldOrder* fo = null, ByteBuffer* fieldsOut = null) @nogc nothrow @trusted
{
    // (a scattered query's shard leaves the key and the score to the router:
    // fieldsOut set ⇒ the head starts after them)
    immutable routerHead = fieldsOut !is null;
    auto key = ix.keyOf[h.id];
    // the distances this document yields (KNN score, $YIELD_DISTANCE_AS): they
    // come first, before any hash field
    const(char)[][16] yn;
    char[48][16] yb = void;
    const(char)[][16] yv;
    size_t nyv = 0;
    foreach (ref y; ys)
    {
        double d;
        if (nyv < yn.length && yieldOf(y, knn, h.id, d))
        {
            yn[nyv] = y.name;
            yv[nyv] = fmtDist(yb[nyv], d);
            nyv++;
        }
    }
    bool inReturn(scope const(char)[] nm)
    {
        for (size_t i = 0; i < so.ret.length; i++)
        {
            if (so.ret[i].str == nm)
                return true;
            if (i + 2 < so.ret.length && eqICKeyword(so.ret[i + 1].str, "AS"))
                i += 2;
        }
        return false;
    }

    bool isYield(scope const(char)[] nm)
    {
        foreach (ref y; ys)
            if (y.name == nm)
                return true;
        return false;
    }

    auto obj = liveObj(ks, key);
    immutable r3 = gRespProto >= 3;
    Arena hlar; // (HIGHLIGHT / SUMMARIZE's texts)
    HlTerms hlTerms;
    if ((so.hl || so.sum) && so.hlRoot !is null)
        hlTerms = docMatchedTerms(ix, cast(QNode*) so.hlRoot, h.id, hlar);
    // the content fields: collected as (name, value) pairs — the first
    // `fixed` stay where they are (yields, the sort field, a RETURN list), the
    // others follow the reply's field lookup (FieldOrder): here, or at the
    // router of a scattered query (`fieldsOut`: *(1 + 2n) :fixed pairs...)
    void emitFields()
    {
        ByteBuffer pb;
        scope (exit)
            pb.release();
        size_t pairs = 0, fixed = 0;
        void pair(scope const(char)[] k, scope const(char)[] v)
        {
            repBulk(pb, k);
            repBulk(pb, v);
            pairs++;
        }

        void pairNil(scope const(char)[] k)
        {
            repBulk(pb, k);
            if (fieldsOut !is null)
                pb.append("$-1\r\n"); // (to the router: RESP2 whatever the client)
            else
                repNullBulk(pb);
            pairs++;
        }

        if (obj !is null && obj.type == ObjType.hash && so.hasReturn)
        {
            // RETURN name [AS alias] ... (a schema attribute reads its field)
            foreach (k; 0 .. nyv)
                if (inReturn(yn[k]))
                    pair(yn[k], yv[k]);
            for (size_t i = 0; i < so.ret.length; i++)
            {
                const(char)[] nm = so.ret[i].str;
                const(char)[] outName = nm;
                if (i + 2 < so.ret.length && eqICKeyword(so.ret[i + 1].str, "AS"))
                {
                    outName = so.ret[i + 2].str;
                    i += 2;
                }
                if (isYield(nm))
                    continue;
                const(char)[] src = nm;
                immutable fi = ix.fieldByAttr(nm);
                if (fi >= 0)
                    src = ix.fields[fi].ident;
                char[24] sc = void;
                bool found;
                auto v = hashField(obj, src, sc, found);
                if (!found)
                    continue;
                if (so.hl || so.sum)
                    v = hlValue(ix, so, src, v, hlar, hlTerms);
                char[48] nb = void;
                if (fi >= 0 && ix.fields[fi].type == FtType.numeric
                        && (ix.fields[fi].flags & FF_SORTABLE))
                {
                    // a SORTABLE number comes back normalized (`1e3` -> 1000)
                    double dv;
                    if (parseNumField(v, dv))
                    {
                        import dreads.ftagg : fmtAgg;

                        v = fmtAgg(nb, dv);
                    }
                }
                pair(outName, v);
            }
            fixed = pairs;
        }
        else if (obj !is null && obj.type == ObjType.json)
        {
            // a RedisJSON document: RETURN names read their paths (an
            // attribute its identifier); without RETURN, "$" is the document
            import dreads.ftjson : jsonReturnText, jsonDocText, jsonSortVal;
            import dreads.ftagg : fmtAgg;

            Arena jar;
            // one value as redis:8 shows it (black box): a SORTABLE
            // attribute's scalar is its sortable value (a number formatted;
            // a null nil in dialect 2 — absent in 3 and as the SORTBY field),
            // an array its first element
            // only as the dialect-2 SORTBY field; the rest is the path's text
            // (dialect 2: the first match, a null nil; 3: a JSON array of all)
            void jsonPair(scope const(char)[] outName, scope const(char)[] src, int fi)
            {
                if (fi >= 0 && (ix.fields[fi].flags & FF_SORTABLE))
                {
                    auto sv = jsonSortVal(jftOf(ix.fields[fi].type), src, obj.jdoc, jar);
                    if (!sv.arr || (so.dialect < 3 && fi == sortField))
                    {
                        char[48] nb = void;
                        if (sv.kind == 1)
                            pair(outName, fmtAgg(nb, sv.num));
                        else if (sv.kind == 2 || sv.kind == 3)
                            pair(outName, sv.s);
                        else if (sv.kind != 0 || (sv.nul && so.dialect < 3 && fi != sortField))
                        {
                            pairNil(outName);
                        }
                        return;
                    }
                }
                bool found, isNull;
                auto v = jsonReturnText(src, obj.jdoc, so.dialect, jar, found, isNull);
                if (!found)
                    return;
                if (isNull)
                    pairNil(outName);
                else
                    pair(outName, v);
            }

            foreach (k; 0 .. nyv)
                if (!so.hasReturn || inReturn(yn[k]))
                    pair(yn[k], yv[k]);
            if (so.hasReturn)
            {
                for (size_t i = 0; i < so.ret.length; i++)
                {
                    const(char)[] nm = so.ret[i].str;
                    const(char)[] outName = nm;
                    if (i + 2 < so.ret.length && eqICKeyword(so.ret[i + 1].str, "AS"))
                    {
                        outName = so.ret[i + 2].str;
                        i += 2;
                    }
                    if (isYield(nm))
                        continue;
                    immutable fi = ix.fieldByAttr(nm);
                    jsonPair(outName, fi >= 0 ? ix.fields[fi].ident : nm, fi);
                }
            }
            else
            {
                if (sortField >= 0)
                    jsonPair(ix.fields[sortField].attr, ix.fields[sortField].ident, sortField);
                pair("$", jsonDocText(obj.jdoc, so.dialect, jar));
            }
            fixed = pairs;
        }
        else if (obj !is null && obj.type == ObjType.hash)
        {
            // every field; the yields and (under SORTBY) the sort field first
            const(char)[] first;
            if (sortField >= 0)
            {
                char[24] sc = void;
                bool found;
                cast(void) hashField(obj, ix.fields[sortField].ident, sc, found);
                if (found)
                    first = ix.fields[sortField].ident;
            }
            foreach (k; 0 .. nyv)
                pair(yn[k], yv[k]);
            if (first.length)
            {
                char[24] sc = void;
                bool found;
                pair(ix.fields[sortField].attr, hlValue(ix, so, first, hashField(obj, first, sc, found), hlar,
                        hlTerms));
            }
            fixed = pairs;
            // HIGHLIGHT / SUMMARIZE FIELDS come first (as redis:8 lists them)
            const(char)[][16] lead;
            size_t nlead = 0;
            foreach (fl; [so.hlFields, so.sumFields])
                foreach (ref x; fl)
                {
                    bool dup = first.length && x.str == first;
                    foreach (y; lead[0 .. nlead])
                        if (y == x.str)
                            dup = true;
                    if (!dup && nlead < lead.length)
                    {
                        char[24] sc = void;
                        bool found;
                        cast(void) hashField(obj, x.str, sc, found);
                        if (found)
                            lead[nlead++] = x.str;
                    }
                }
            bool isLead(scope const(char)[] k)
            {
                foreach (y; lead[0 .. nlead])
                    if (y == k)
                        return true;
                return false;
            }

            foreach (fk; lead[0 .. nlead])
            {
                char[24] sc = void;
                bool found;
                pair(fk, hlValue(ix, so, fk, hashField(obj, fk, sc, found), hlar, hlTerms));
            }
            if (fo !is null)
            {
                fo.note(obj);
                foreach (fk; fo.names[])
                {
                    if ((first.length && fk == first) || isLead(fk))
                        continue;
                    char[24] sc = void;
                    bool found;
                    auto v = hashField(obj, fk, sc, found);
                    if (found)
                        pair(fk, hlValue(ix, so, fk, v, hlar, hlTerms));
                }
            }
            else
                foreach (fk, ref fv; obj.hash)
                {
                    if ((first.length && fk == first) || isLead(fk))
                        continue;
                    char[24] sc = void;
                    pair(fk, hlValue(ix, so, fk, fv.bytes(sc[]), hlar, hlTerms));
                }
        }
        if (fieldsOut !is null)
        {
            repArrayHeader(*fieldsOut, 1 + 2 * pairs);
            repInt(*fieldsOut, cast(long) fixed);
            fieldsOut.append(pb.data);
            return;
        }
        if (r3)
            repMapHeader(o, pairs);
        else
            repArrayHeader(o, pairs * 2);
        o.append(pb.data);
    }

    if (r3)
    {
        if (!routerHead)
        {
            repMapHeader(o, docMapPairs(so));
            repSimple(o, "id");
            repBulk(o, key);
            if (so.withscores)
            {
                repSimple(o, "score");
                repScoreEx(o, so, h.score, h.raw, h.ex, so.maxRaw);
            }
        }
        if (so.withpayloads)
        {
            repSimple(o, "payload");
            repPayload(o, ix, obj, key);
        }
        if (so.withsortkeys)
        {
            repSimple(o, "sortkey");
            repSortKey(o, h);
        }
        if (!so.nocontent)
        {
            repSimple(o, "extra_attributes");
            emitFields();
            if (fieldsOut !is null)
                return; // (the router appends the fields, then "values")
        }
        repSimple(o, "values");
        repArrayHeader(o, 0);
        return;
    }
    if (!routerHead)
    {
        repBulk(o, key);
        if (so.withscores)
            repScoreEx(o, so, h.score, h.raw, h.ex, so.maxRaw);
    }
    if (so.withpayloads)
        repPayload(o, ix, obj, key);
    if (so.withsortkeys)
        repSortKey(o, h);
    if (!so.nocontent)
        emitFields();
}

/// WITHPAYLOADS: the document's PAYLOAD_FIELD (default __payload), or nil.
private void repPayload(ref ByteBuffer o, FtIndex* ix, RObj* obj, scope const(char)[] key) @nogc nothrow @trusted
{
    if (obj is null || obj.type != ObjType.hash)
        return repNullBulk(o);
    if (!ix.payloadField.length)
    {
        // (no PAYLOAD_FIELD: FT.ADD's PAYLOAD, if any)
        auto lm = ix.legacy.get(key);
        if (lm is null || lm.payload is null)
            return repNullBulk(o);
        return repBulk(o, lm.payload);
    }
    char[24] sc = void;
    bool found;
    auto v = hashField(obj, ix.payloadField, sc, found);
    if (!found)
        return repNullBulk(o);
    repBulk(o, v);
}

/// A RESP3 document map's entry count.
private size_t docMapPairs(ref const SearchOpts so) @nogc nothrow pure @safe
{
    return 2 + (so.withscores ? 1 : 0) + (so.withsortkeys ? 1 : 0) + (so.withpayloads ? 1 : 0)
        + (so.nocontent ? 0 : 1);
}

private size_t itemsPerDoc(ref const SearchOpts so) @nogc nothrow pure @safe
{
    return 1 + (so.withscores ? 1 : 0) + (so.withpayloads ? 1 : 0)
        + (so.withsortkeys ? 1 : 0) + (so.nocontent ? 0 : 1);
}

private void searchHeader(ref ByteBuffer o, ref const SearchOpts so, long total, size_t n) @nogc nothrow
{
    if (gRespProto >= 3)
    {
        repMapHeader(o, 5);
        repSimple(o, "attributes");
        repArrayHeader(o, 0);
        repSimple(o, "format");
        repSimple(o, "STRING");
        repSimple(o, "results");
        repArrayHeader(o, n);
    }
    else
    {
        repArrayHeader(o, 1 + n * itemsPerDoc(so));
        repInt(o, total);
    }
}

private void searchTrailer(ref ByteBuffer o, long total) @nogc nothrow
{
    if (gRespProto >= 3)
    {
        repSimple(o, "total_results");
        repInt(o, total);
        repSimple(o, "warning");
        repArrayHeader(o, 0);
    }
}

/// The top-level `=>[` of a KNN query (dialect 2+): its `=` offset, or size_t.max.
private size_t knnArrow(scope const(char)[] q) @nogc nothrow pure @safe
{
    int depth = 0, inner = 0;
    bool inQ = false;
    for (size_t i = 0; i < q.length; i++)
    {
        immutable c = q[i];
        if (c == '\\')
        {
            i++;
            continue;
        }
        if (inQ)
        {
            if (c == '"')
                inQ = false;
            continue;
        }
        if (c == '"')
            inQ = true;
        else if (c == '[' || c == '{')
            inner++; // a range / tag list: its `(` is an exclusive bound, not a group
        else if (c == ']' || c == '}')
            inner--;
        else if (inner > 0)
            continue;
        else if (c == '(')
            depth++;
        else if (c == ')')
            depth--;
        else if (depth == 0 && c == '=' && i + 1 < q.length && q[i + 1] == '>')
        {
            size_t j = i + 2;
            while (j < q.length && isWs(q[j]))
                j++;
            if (j < q.length && q[j] == '[')
                return i;
        }
    }
    return size_t.max;
}

/// FT.SEARCH index query [options]. `partial`: this is one shard's share of a
/// scattered query — answer the internal partial form (see ftMergeSearch).
/// Parse FT.SEARCH's query `q` (KNN split off) and finalize it: field
/// modifiers resolved, words expanded, stopwords dropped. qp.failed = error.
private void buildQuery(FtIndex* ix, ref SearchOpts so, const(char)[] q, ref Arena ar,
        ref QParser qp, ref QNode* root, ref KnnSpec knn, ref bool hasKnn,
        bool forExplain = false) @nogc nothrow @trusted
{
    qp.q = q;
    qp.nostop = so.nostopwords;
    qp.dialect = so.dialect;
    qp.ix = ix;
    qp.ar = &ar;
    qp.params = so.params;
    immutable arrow = knnArrow(qp.q);
    qp.skipWs();
    if (arrow != size_t.max && so.dialect < 2)
        qp.syntaxAt(arrow, ">[");
    else if (arrow != size_t.max)
    {
        // `<filter>=>[KNN ...]`: the filter is `*`, one atom, or a group
        hasKnn = true;
        auto full = qp.q;
        auto pre = full[0 .. arrow];
        if (isStarQuery(pre, so.dialect))
        {
            root = qp.mk(QK.all);
            knn.star = true;
        }
        else
        {
            qp.q = pre;
            if (!qp.atEnd() && (qp.q[qp.p] == '-' || qp.q[qp.p] == '~'))
                qp.syntaxAt(arrow + 2, ">[");
            else
                root = qp.parseUnary();
            qp.skipWs();
            if (!qp.failed && !qp.atEnd())
                qp.syntaxAt(arrow + 2, ">[");
            qp.q = full;
        }
        if (!qp.failed)
        {
            qp.p = arrow + 2;
            qp.skipWs();
            qp.parseKnn(knn);
        }
    }
    else if (qp.atEnd())
        root = qp.mk(QK.none);
    else if (isStarQuery(qp.q, so.dialect))
        root = qp.mk(QK.all);
    else if (qp.q[qp.p] == '*' && !(qp.p + 1 < qp.q.length && (isWordChar(qp.q[qp.p + 1])
            || qp.q[qp.p + 1] == '\\')))
    {
        // `*` followed by more: the error names the next token
        qp.p++;
        qp.skipWs();
        size_t e = qp.p;
        if (e < qp.q.length && qp.q[e] == '@')
            e++;
        immutable ns = e;
        while (e < qp.q.length && isWordChar(qp.q[e]))
            e++;
        qp.syntaxAt(qp.p, qp.q[ns .. e]);
    }
    else
    {
        root = qp.parseTop();
        qp.skipWs();
        if (!qp.failed && !qp.atEnd())
            qp.syntaxAt(qp.p, qp.nearAt(qp.p));
    }
    if (qp.failed || root is null)
        return;
    tlsQueryErr = null;
    tlsQueryErrCode = null;
    tlsQueryLang = so.langSet ? so.lang : ix.langId;
    root = finalizeNode(ix, ar, root, uint.max, false, so.verbatim);
    if (tlsQueryErr !is null)
    {
        if (tlsQueryErrCode !is null)
            qp.fail(tlsQueryErrCode, "Invalid value (", tlsQueryErr == " " ? "" : tlsQueryErr, ") for `phonetic`");
        else
            qp.fail("SEARCH_QUERY_BAD", tlsQueryErr);
        return;
    }
    if (so.hasInfields && ix.txt !is null && !forExplain)
    {
        uint m = 0;
        foreach (ref f; so.infields)
        {
            immutable fi = ix.fieldByAttr(f.str);
            if (fi >= 0 && ix.fields[fi].type == FtType.text)
                m |= ix.fields[fi].tbit;
        }
        restrictMask(root, m);
    }
}

/// INFIELDS: every text leaf is limited to these fields too.
private void restrictMask(QNode* n, uint m) @nogc nothrow
{
    if (n is null)
        return;
    n.mask &= m;
    foreach (k; n.kids)
        restrictMask(k, m);
    restrictMask(n.a, m);
}

/// FILTER / GEOFILTER join the query as children of its intersection
/// (redis:8 scores them like their query forms; a `*` query drops out).
private QNode* withFilters(ref QParser qp, FtIndex* ix, ref const SearchOpts so, QNode* root) @nogc nothrow @trusted
{
    import dreads.ftgeo : geoUnitName;

    if (so.nfilters + so.ngeos == 0 || root is null)
        return root;
    QNode*[] kids;
    if (root.kind == QK.and && !root.paren)
        kids = root.kids;
    else if (root.kind != QK.all)
        kids = qp.appendKid(null, root);
    foreach (ref f; so.filters[0 .. so.nfilters])
    {
        auto n = qp.mk(QK.num);
        immutable fi = ix.fieldByAttr(f.field);
        if (fi < 0 || ix.fields[fi].type != FtType.numeric)
            n.kind = QK.none; // matches nothing
        n.field = fi;
        n.lo = f.lo;
        n.hi = f.hi;
        n.loEx = f.loEx;
        n.hiEx = f.hiEx;
        kids = qp.appendKid(kids, n);
    }
    foreach (ref g; so.geos[0 .. so.ngeos])
    {
        auto n = qp.mk(QK.geo);
        immutable fi = ix.fieldByAttr(g.field);
        if (fi < 0 || ix.fields[fi].type != FtType.geo)
            n.kind = QK.none;
        n.field = fi;
        n.lo = g.lon;
        n.hi = g.lat;
        n.radius = g.radius;
        n.s = geoUnitName(g.unit);
        kids = qp.appendKid(kids, n);
    }
    if (kids.length == 1)
        return kids[0];
    if (root.kind == QK.and && !root.paren)
    {
        root.kids = kids;
        return root;
    }
    auto a = qp.mk(QK.and);
    a.kids = kids;
    return a;
}

void ftSearch(const(RVal)[] args, ref ByteBuffer o, ref Arena ar, bool partial) @nogc nothrow @trusted
{
    if (args.length < 2)
        return ftArity(o, "FT.SEARCH");
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    // a scattered query's partial form may carry the global corpus statistics
    // after a marker argument (see ftMergeStats)
    const(RVal)[] gstats;
    if (partial)
        foreach (j; 2 .. args.length)
            if (args[j].str == FT_STATS_MARK)
            {
                gstats = args[j + 1 .. $];
                args = args[0 .. j];
                break;
            }
    SearchOpts so;
    if (!parseSearchOpts(args[2 .. $], so, o))
        return;
    int sortField = -1;
    if (so.sortSet)
        sortField = ix.fieldByAttr(so.sortName);
    {
        // writes of this very command batch (MULTI, scripts) first
        import dreads.notify : ftTakePendingKeys;

        ftTakePendingKeys();
        ftFlush();
    }

    QParser qp;
    QNode* root;
    KnnSpec knn;
    bool hasKnn;
    buildQuery(ix, so, args[1].str, ar, qp, root, knn, hasKnn);
    if (qp.failed)
        return ftErr(o, qp.errCode, qp.emsg[0 .. qp.elen]);
    if (so.hl || so.sum)
    {
        // what HIGHLIGHT / SUMMARIZE mark: the query's terms and prefixes
        MVec!(const(char)[]) ht, hp;
        scope (exit)
        {
            ht.free();
            hp.free();
        }
        collectHlTerms(root, ar, ht, hp);
        auto t = ar.allocArray!(const(char)[])(ht.n + 1)[0 .. ht.n];
        t[] = ht.p[0 .. ht.n];
        auto pf = ar.allocArray!(const(char)[])(hp.n + 1)[0 .. hp.n];
        pf[] = hp.p[0 .. hp.n];
        so.hlq.terms = t;
        so.hlq.prefixes = pf;
        so.hlq.stopwords = ix.stopwords;
        so.hlq.customStop = ix.customStop;
        so.hlRoot = cast(void*) root;
    }
    foreach (ref g; so.geos[0 .. so.ngeos])
    {
        if (g.lon < -180 || g.lon > 180 || g.lat < -90 || g.lat > 90)
            return ftErr(o, "SEARCH_SYNTAX", "Invalid GeoFilter lat/lon");
        if (g.radius <= 0)
            return ftErr(o, "SEARCH_SYNTAX", "Invalid GeoFilter radius");
    }
    immutable starOnly = root !is null && root.kind == QK.all;
    root = withFilters(qp, ix, so, root);

    // the distances the query yields as fields
    VYield[17] yl;
    size_t nyl = 0;
    foreach (ref y; qp.yields[0 .. qp.ny])
        yl[nyl++] = y;
    const(char)[] knnName;
    if (hasKnn)
    {
        knnName = knn.asName.length ? knn.asName : knn.yieldName;
        if (knnName.length == 0)
        {
            auto attr = ix.fields[knn.field].attr;
            auto b = ar.allocArray!char(attr.length + 8);
            b[0 .. 2] = "__";
            b[2 .. 2 + attr.length] = attr;
            b[2 + attr.length .. 8 + attr.length] = "_score";
            knnName = b[0 .. attr.length + 8];
        }
        yl[nyl++] = VYield(knnName, null);
    }
    immutable vecQ = hasKnn || qp.ny > 0 || hasVRange(root);
    int sortYield = -1;
    if (so.sortSet && sortField < 0)
    {
        foreach (k, ref y; yl[0 .. nyl])
            if (y.name == so.sortName)
                sortYield = cast(int) k;
        if (sortYield < 0)
            return ftErr(o, "SEARCH_PROP_NOT_FOUND", "Property `", so.sortName,
                    "` not loaded nor in schema");
    }
    ix.uses++;
    ix.dialectUse[so.dialect - 1]++;

    EvalCtx ec;
    ec.ix = ix;
    ec.ar = &ar;
    ec.slop = so.slop;
    ec.inorder = so.inorder;
    scope (exit)
        ec.free();
    IdSet ids = root is null ? null : evalNode(ec, root);
    ids = dropExpired(ix, ids, ar);
    if (so.hasInkeys)
    {
        auto ks = ar.allocArray!uint(so.inkeys.length + 1);
        size_t n = 0;
        foreach (ref k; so.inkeys)
        {
            immutable id = ix.byKey.find(k.str, ix.keyOf.p);
            if (id != NOID)
                ks[n++] = id;
        }
        import std.algorithm.sorting : sort;

        sort(ks[0 .. n]);
        ids = intersect(ids, ks[0 .. n], ar);
    }
    const(VHit)[] knnHits;
    if (hasKnn)
    {
        knn.star = knn.star && so.nfilters == 0 && so.ngeos == 0 && !so.hasInkeys;
        auto kh = knnEval(ix, knn, ids, ar);
        knnHits = kh;
        auto kids = ar.allocArray!uint(kh.length + 1);
        foreach (k, ref h; kh)
            kids[k] = h.doc;
        import std.algorithm.sorting : sort;

        sort(kids[0 .. kh.length]);
        ids = kids[0 .. kh.length];
    }

    auto ks0 = db0();
    long total = cast(long) ids.length;
    immutable want = so.offset + so.num; // what this shard must contribute
    // hits: sort keys when SORTBY
    Hit[] hits = ar.allocArray!Hit(ids.length + 1)[0 .. ids.length];
    bool jsonBadNum, anyNum; // (ON JSON: a non-number met numbers)
    foreach (k, id; ids)
    {
        hits[k] = Hit(id, ix.seqOf[id], 0, 0, null);
        if (hasKnn)
        {
            double d;
            if (yieldOf(yl[nyl - 1], knnHits, id, d))
                hits[k].kd = d;
        }
        if (sortYield >= 0)
        {
            double d;
            if (yieldOf(yl[sortYield], knnHits, id, d))
            {
                hits[k].kind = 1;
                hits[k].num = d;
            }
            continue;
        }
        if (sortField < 0)
            continue;
        auto f = &ix.fields[sortField];
        if (ix.onJson)
        {
            // a RedisJSON document: the sortable value redis:8 keeps (see
            // JSortV), or the first match as loaded
            import dreads.ftjson : jsonSortVal, jsonReturnText;

            auto obj = liveObj(ks0, ix.keyOf[id]);
            if (obj is null || obj.type != ObjType.json)
                continue;
            if (f.flags & FF_SORTABLE)
            {
                auto sv = jsonSortVal(jftOf(f.type), f.ident, obj.jdoc, ar);
                hits[k].kind = sv.kind == 5 ? 4 : sv.kind;
                hits[k].num = sv.num;
                hits[k].str = sv.s;
                if (sv.kind == 5)
                    jsonBadNum = true;
                else if (sv.kind == 1)
                    anyNum = true;
                continue;
            }
            bool found, isNull;
            auto t = jsonReturnText(f.ident, obj.jdoc, 2, ar, found, isNull);
            if (!found || isNull)
                continue;
            double d;
            if (f.type == FtType.numeric && parseNumField(t, d))
            {
                hits[k].kind = 1;
                hits[k].num = d;
                hits[k].str = t;
                anyNum = true;
            }
            else
            {
                hits[k].kind = 2;
                hits[k].str = t;
                if (f.type == FtType.numeric)
                    jsonBadNum = true;
            }
            continue;
        }
        if (f.type == FtType.numeric)
        {
            // ordered by value; a non-SORTABLE field shows its raw text
            immutable v = (*f.nums)[id];
            if (v == v)
            {
                hits[k].kind = 1;
                hits[k].num = v;
                if (!(f.flags & FF_SORTABLE))
                {
                    auto obj = liveObj(ks0, ix.keyOf[id]);
                    char[24] sc = void;
                    bool found;
                    if (obj !is null && obj.type == ObjType.hash)
                        hits[k].str = ar.dupString(hashField(obj, f.ident, sc, found));
                    if (hits[k].str is null)
                        hits[k].str = "";
                }
            }
            continue;
        }
        auto obj = liveObj(ks0, ix.keyOf[id]);
        if (obj is null || (obj.type != ObjType.hash && obj.type != ObjType.json))
            continue;
        char[24] sc = void;
        bool found;
        const(char)[] raw;
        raw = hashField(obj, f.ident, sc, found);
        if (!found)
            continue;
        hits[k].kind = 2;
        if (f.type == FtType.text && (f.flags & FF_SORTABLE) && !(f.flags & FF_UNF))
        {
            // a SORTABLE TEXT value sorts (and shows) normalized: lowercased
            import dreads.fttext : lowerUtf8;

            auto lw = ar.allocArray!char(raw.length * 2 + 4);
            hits[k].str = lowerUtf8(raw, lw);
        }
        else if ((f.type == FtType.tag || f.type == FtType.geo) && (f.flags & FF_SORTABLE)
                && !(f.flags & FF_UNF))
        {
            auto lw = ar.allocArray!char(raw.length + 1);
            foreach (q, ch; raw)
                lw[q] = lowerA(ch);
            hits[k].str = lw[0 .. raw.length];
        }
        else
            hits[k].str = ar.dupString(raw);
    }
    if (jsonBadNum && anyNum)
    {
        // what redis:8 answers when SORTBY compares a document's
        // non-number (an array) with a number
        o.append("-Error converting string\r\n");
        return;
    }
    // scores (the default scorer, BM25STD): with no TEXT field redis:8's
    // average document length is 0 and every score is nan; a KNN scores 0,
    // unless its filter is a query of its own (then that query's score)
    if ((hasKnn && (root is null || root.kind == QK.all || starOnly)) || (vecQ && ix.txt is null))
        foreach (ref h; hits)
            h.score = 0;
    else if (root !is null)
    {
        ScoreCtx sc;
        sc.ix = ix;
        sc.numDocs = cast(double) ix.numDocs;
        sc.totalLen = ix.txt !is null ? ix.txt.totalLen : 0;
        if (gstats.length >= 2)
        {
            sc.global = true;
            double v;
            if (parseDouble(gstats[0].str, v))
                sc.numDocs = v;
            if (parseDouble(gstats[1].str, v))
                sc.totalLen = v;
            sc.gstats = gstats[2 .. $];
        }
        sc.scorer = so.scorer;
        sc.tagPlain = so.tagPlain;
        if (ix.scoreText.length)
            cast(void) parseDouble(ix.scoreText, sc.docScore);
        foreach (ref h; hits)
            h.score = scoreDoc(sc, ec, root, h.id);
        if (so.explainscore)
            foreach (ref h; hits)
            {
                h.raw = h.score;
                h.ex = explainDoc(sc, ec, root, h.id, ar);
                if (h.score > so.maxRaw)
                    so.maxRaw = h.score;
            }
        if (so.scorer == Scorer.bm25stdNorm && !partial)
            normalizeScores(hits);
    }
    if (so.sortSet)
        sortHits(hits, so.sortDesc);
    else
    {
        // best score first, ties (and nan) in indexing order; KNN results
        // score 0 — the k nearest come back in indexing order, not nearest first
        import std.algorithm.sorting : sort, partialSort;

        alias byScore = (a, b) => scoreBefore(a, b);
        if (!hasKnn && want <= 0)
        {
            // LIMIT 0 0: the count only
        }
        else if (!hasKnn && want < cast(long) hits.length)
            partialSort!byScore(hits, cast(size_t) want);
        else
            sort!byScore(hits);
    }

    auto ysl = yl[0 .. nyl];
    if (partial)
    {
        // *(3 + 4m) :total :m :k  then per hit: sortkey-encoding, :seq,
        // knn distance (8 raw bytes of the double, or empty), rendered doc.
        // A KNN shard sends ALL its k hits: the router picks the global k.
        immutable size_t m = hasKnn ? hits.length
            : cast(size_t)(want < cast(long) hits.length ? want : hits.length);
        repArrayHeader(o, 3 + 8 * m);
        repInt(o, total);
        repInt(o, cast(long) m);
        repInt(o, hasKnn ? knn.k : -1);
        ByteBuffer one, flds;
        scope (exit)
            flds.release();
        foreach (k; 0 .. m)
        {
            auto h = &hits[k];
            // order key: 'n' + 8 raw bytes of the double | 's' + bytes | '-'
            // | ON JSON: 'a' + an array's first string | 'A' (led by a null)
            if (h.kind == 1)
            {
                o.append("$9\r\nn");
                o.append((cast(ubyte*)&h.num)[0 .. 8]);
                o.append("\r\n");
            }
            else if (h.kind == 2 || h.kind == 3)
            {
                o.append("$");
                appendNum(o, h.str.length + 1);
                o.append(h.kind == 2 ? "\r\ns" : "\r\na");
                o.append(h.str);
                o.append("\r\n");
            }
            else if (h.kind == 4)
                o.append("$1\r\nA\r\n");
            else
                o.append("$1\r\n-\r\n");
            repInt(o, cast(long) h.seq);
            if (h.kd == h.kd)
            {
                double dd = h.kd;
                o.append("$8\r\n");
                o.append((cast(ubyte*)&dd)[0 .. 8]);
                o.append("\r\n");
            }
            else
                o.append("$0\r\n\r\n");
            {
                double sv = h.score;
                o.append("$8\r\n");
                o.append((cast(ubyte*)&sv)[0 .. 8]);
                o.append("\r\n");
            }
            one.clear();
            flds.clear();
            repBulk(o, ix.keyOf[h.id]);
            renderDoc(ix, so, *h, sortField, ks0, one, ysl, knnHits, vecQ, null, &flds);
            repBulk(o, cast(const(char)[]) one.data);
            if (flds.length)
                o.append(flds.data);
            else
                o.append("*1\r\n:0\r\n");
            repBulk(o, h.ex); // EXPLAINSCORE's explanation (RESP), or empty
        }
        one.release();
        return;
    }

    size_t from = cast(size_t)(so.offset < cast(long) hits.length ? so.offset : hits.length);
    size_t to = cast(size_t)(want < cast(long) hits.length ? want : hits.length);
    searchHeader(o, so, total, to - from);
    FieldOrder fo;
    scope (exit)
        fo.free();
    if (sortField >= 0)
        fo.names.put(ix.fields[sortField].ident);
    foreach (k; from .. to)
        renderDoc(ix, so, hits[k], sortField, ks0, o, ysl, knnHits, vecQ, &fo);
    searchTrailer(o, total);
}

private bool hasVRange(const(QNode)* n) @nogc nothrow
{
    if (n is null)
        return false;
    if (n.kind == QK.vrange)
        return true;
    foreach (k; n.kids)
        if (hasVRange(k))
            return true;
    return hasVRange(n.a) || hasVRange(n.b);
}

/// Router side of a scattered FT.SEARCH: merge the shards' partial answers.
void ftMergeSearch(const(RVal)[] args, scope const(ubyte)[][] replies, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.resp : parseValue, ParseStatus;

    foreach (r; replies)
        if (r.length && r[0] == '-')
        {
            o.append(r);
            return;
        }
    SearchOpts so;
    {
        ByteBuffer eb;
        if (args.length < 2 || !parseSearchOpts(args[2 .. $], so, eb))
        {
            o.append(eb.data);
            eb.release();
            return;
        }
        eb.release();
    }
    static struct MHit
    {
        ubyte kind;
        double num;
        const(char)[] str;
        const(char)[] doc;
        ulong seq;
        double kd;
        double score;
        const(RVal)[] fields; // :fixed, then name, value pairs
        const(char)[] key;
        const(char)[] ex; // EXPLAINSCORE (RESP)
        double raw; // the score before BM25STD.NORM's division
    }

    Arena ar;
    long total = 0;
    size_t cnt = 0;
    long knnK = -1;
    RVal[64] parsed;
    foreach (si, r; replies)
    {
        size_t p = 0;
        if (parseValue(r, p, ar, parsed[si]) != ParseStatus.ok || parsed[si].type != RType.Array
                || parsed[si].arr.length < 3)
        {
            parsed[si] = RVal.init;
            continue;
        }
        total += parsed[si].arr[0].integer;
        cnt += cast(size_t) parsed[si].arr[1].integer;
        knnK = parsed[si].arr[2].integer;
    }
    auto hs = ar.allocArray!MHit(cnt + 1);
    size_t n = 0;
    foreach (si; 0 .. replies.length)
    {
        auto v = &parsed[si];
        if (v.type != RType.Array || v.arr.length < 3)
            continue;
        immutable m = cast(size_t) v.arr[1].integer;
        foreach (k; 0 .. m)
        {
            immutable b = 3 + 8 * k;
            if (b + 7 >= v.arr.length)
                break;
            auto sk = v.arr[b].str;
            MHit h;
            if (sk.length == 9 && sk[0] == 'n')
            {
                h.kind = 1;
                memcpy(&h.num, sk.ptr + 1, 8);
            }
            else if (sk.length >= 1 && (sk[0] == 's' || sk[0] == 'a'))
            {
                h.kind = sk[0] == 's' ? 2 : 3;
                h.str = sk[1 .. $];
            }
            else if (sk == "A")
                h.kind = 4;
            h.seq = cast(ulong) v.arr[b + 1].integer;
            auto kb = v.arr[b + 2].str;
            h.kd = double.nan;
            if (kb.length == 8)
                memcpy(&h.kd, kb.ptr, 8);
            auto sb8 = v.arr[b + 3].str;
            h.score = double.nan;
            if (sb8.length == 8)
                memcpy(&h.score, sb8.ptr, 8);
            h.key = v.arr[b + 4].str;
            h.doc = v.arr[b + 5].str;
            h.fields = v.arr[b + 6].arr;
            h.ex = v.arr[b + 7].str;
            h.raw = h.score;
            hs[n++] = h;
        }
    }
    auto hits = hs[0 .. n];
    if (knnK >= 0)
    {
        // every shard sent its k nearest: the global k nearest of those
        import std.algorithm.sorting : sort;

        sort!((a, b) => a.kd < b.kd || (a.kd == b.kd && a.seq < b.seq))(hits);
        if (hits.length > cast(size_t) knnK)
            hits = hits[0 .. cast(size_t) knnK];
        n = hits.length;
        total = cast(long) n;
    }
    if (!so.sortSet)
    {
        import std.algorithm.sorting : sort;

        sort!((a, b) => scoreBefore2(a.score, a.seq, b.score, b.seq))(hits);
    }
    else
    {
        import std.algorithm.sorting : sort;

        immutable desc = so.sortDesc;
        sort!((a, b) {
            Hit x = Hit(0, a.seq, a.kind, a.num, a.str), y = Hit(0, b.seq, b.kind, b.num, b.str);
            immutable c = cmpHit(x, y, desc);
            if (c != 0)
                return c < 0;
            return desc ? a.seq > b.seq : a.seq < b.seq;
        })(hits);
    }
    immutable want = so.offset + so.num;
    size_t from = cast(size_t)(so.offset < cast(long) n ? so.offset : n);
    size_t to = cast(size_t)(want < cast(long) n ? want : n);
    searchHeader(o, so, total, to - from);
    // the documents' fields follow one lookup across the whole reply (as
    // redis:8 lists them): the router orders what the shards sent
    MVec!(const(char)[]) look;
    scope (exit)
        look.free();
    immutable r3 = gRespProto >= 3;
    double mx = 0;
    if (so.scorer == Scorer.bm25stdNorm)
    {
        // the best score of the whole result (every shard's)
        foreach (ref h; hits)
            if (h.score > mx)
                mx = h.score;
        if (mx > 0)
            foreach (ref h; hits)
                h.score = h.score / mx;
    }
    foreach (k; from .. to)
    {
        char[48] sb = void;
        if (r3)
        {
            repMapHeader(o, docMapPairs(so));
            repSimple(o, "id");
            repBulk(o, hits[k].key);
            if (so.withscores)
            {
                repSimple(o, "score");
                repScoreEx(o, so, hits[k].score, hits[k].raw, hits[k].ex, mx);
            }
        }
        else
        {
            repBulk(o, hits[k].key);
            if (so.withscores)
                repScoreEx(o, so, hits[k].score, hits[k].raw, hits[k].ex, mx);
        }
        o.append(hits[k].doc);
        if (so.nocontent)
            continue;
        auto f = hits[k].fields;
        immutable fixed = f.length ? cast(size_t) f[0].integer : 0;
        immutable np = f.length ? (f.length - 1) / 2 : 0;
        bool hasLook(scope const(char)[] nm)
        {
            foreach (x; look[])
                if (x == nm)
                    return true;
            return false;
        }

        foreach (i; fixed .. np)
            if (!hasLook(f[1 + 2 * i].str))
                look.put(f[1 + 2 * i].str);
        if (r3)
            repMapHeader(o, np);
        else
            repArrayHeader(o, np * 2);
        void val(ref const RVal x)
        {
            if (x.type == RType.Null)
                repNullBulk(o); // (ON JSON: a null shows as a nil)
            else
                repBulk(o, x.str);
        }

        foreach (i; 0 .. fixed)
        {
            repBulk(o, f[1 + 2 * i].str);
            val(f[2 + 2 * i]);
        }
        foreach (nm; look[])
            foreach (i; fixed .. np)
                if (f[1 + 2 * i].str == nm)
                {
                    repBulk(o, nm);
                    val(f[2 + 2 * i]);
                    break;
                }
        if (r3)
        {
            repSimple(o, "values");
            repArrayHeader(o, 0);
        }
    }
    searchTrailer(o, total);
}

// ------------------------------------------------------------------ FT.EXPLAIN

/// FT.EXPLAIN / FT.EXPLAINCLI index query [DIALECT n] [PARAMS ...] [VERBATIM]...
void ftExplain(const(RVal)[] args, ref ByteBuffer o, ref Arena ar, bool cli) @nogc nothrow @trusted
{
    if (args.length < 2)
        return ftArity(o, cli ? "FT.EXPLAINCLI" : "FT.EXPLAIN");
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    SearchOpts so;
    if (!parseSearchOpts(args[2 .. $], so, o))
        return;
    QParser qp;
    QNode* root;
    KnnSpec knn;
    bool hasKnn;
    buildQuery(ix, so, args[1].str, ar, qp, root, knn, hasKnn, true);
    if (qp.failed)
        return ftErr(o, qp.errCode, qp.emsg[0 .. qp.elen]);
    ByteBuffer eb;
    scope (exit)
        eb.release();
    if (hasKnn)
    {
        auto f = &ix.fields[knn.field];
        auto nm = knn.asName.length ? knn.asName : knn.yieldName;
        eb.append("VECTOR {K=");
        char[24] nb = void;
        import core.stdc.stdio : snprintf;

        immutable k = snprintf(nb.ptr, nb.length, "%lld", knn.k);
        eb.append(nb[0 .. k]);
        eb.append(" nearest vectors to `$");
        eb.append(knn.blobName);
        eb.append("` in vector index associated with field @");
        eb.append(f.attr);
        eb.append(", yields distance as `");
        if (nm.length)
            eb.append(nm);
        else
        {
            eb.append("__");
            eb.append(f.attr);
            eb.append("_score");
        }
        eb.append("`}\n");
        if (root !is null && root.kind != QK.all)
            explainNode(ix, root, 0, eb);
    }
    else if (root is null)
        eb.append("<empty>\n");
    else
        explainNode(ix, root, 0, eb);
    auto txt = cast(const(char)[]) eb.data;
    if (!cli)
        return repBulk(o, txt);
    // one array element per line
    size_t n = 0;
    foreach (ch; txt)
        if (ch == '\n')
            n++;
    repArrayHeader(o, n + 1);
    size_t st = 0;
    foreach (i, ch; txt)
        if (ch == '\n')
        {
            repSimple(o, txt[st .. i]);
            st = i + 1;
        }
    repSimple(o, txt[st .. $]); // (the text ends in a newline: a last empty line)
}

// ------------------------------------------------------------------ scattered scoring

/// Router: does this FT.SEARCH need the global corpus statistics first
/// (a text index — its scores read every shard's documents)?
bool ftNeedsStats(const(RVal)[] args) @nogc nothrow @trusted
{
    if (args.length < 2)
        return false;
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return false;
    // a KNN scores its filter query (a `*` filter scores 0)
    immutable arrow = knnArrow(args[1].str);
    if (arrow == size_t.max)
        return true;
    auto pre = args[1].str[0 .. arrow];
    while (pre.length && isWs(pre[0]))
        pre = pre[1 .. $];
    while (pre.length && isWs(pre[$ - 1]))
        pre = pre[0 .. $ - 1];
    return !isStarQuery(pre, 2);
}

/// Phase 1 on one shard (dreads.ftstatspart index query [opts]): this shard's
/// document count, total length, and the document frequency of every term
/// (and TAG value) the query scores: *(2 + 2k) :docs $len (key :df)...
void ftStats(const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow @trusted
{
    auto ix = args.length >= 2 ? findIndex(args[0].str) : null;
    if (ix is null)
        return repArrayHeader(o, 0);
    {
        import dreads.notify : ftTakePendingKeys;

        ftTakePendingKeys();
        ftFlush();
    }
    SearchOpts so;
    ByteBuffer eb;
    scope (exit)
        eb.release();
    {
        import dreads.ftagg : FT_AGG_STATS, ftAggSearchOpts;

        // an aggregation's phase 1 carries its own options after a marker
        if (args.length > 2 && args[2].str == FT_AGG_STATS)
        {
            if (!ftAggSearchOpts(ix, args[3 .. $], so, ar))
                return repArrayHeader(o, 0);
        }
        else if (!parseSearchOpts(args[2 .. $], so, eb))
            return repArrayHeader(o, 0);
    }
    QParser qp;
    QNode* root;
    KnnSpec knn;
    bool hasKnn;
    buildQuery(ix, so, args[1].str, ar, qp, root, knn, hasKnn);
    if (qp.failed)
        return repArrayHeader(o, 0);
    auto tx = ix.txt;
    HashMap!long keys;
    scope (exit)
        keys.free();
    void term(scope const(char)[] t)
    {
        char[260] kb = void;
        if (t.length + 1 > kb.length)
            return;
        kb[0] = 't';
        copyTo(kb[1 .. $], t[]);
        long df = 0;
        if (tx !is null)
            if (auto id = tx.dict.get(t))
                df = tx.posts[*id].live;
        keys.set(kb[0 .. t.length + 1], df);
    }

    void tagKey(int fi, scope const(char)[] v, long df)
    {
        char[300] kb = void;
        import core.stdc.stdio : snprintf;

        immutable h = snprintf(kb.ptr, 16, "g%d:", fi);
        if (h + v.length > kb.length)
            return;
        copyTo(kb[h .. $], v[]);
        keys.set(kb[0 .. h + v.length], df);
    }

    void walk(QNode* n)
    {
        if (n is null)
            return;
        switch (n.kind)
        {
        case QK.term:
            term(n.s);
            break;
        case QK.prefix, QK.suffix, QK.infix, QK.fuzzy:
            if (tx !is null)
                foreach (t; patternTerms(tx, n, ar))
                    term(t);
            break;
        case QK.tag:
            if (n.field >= 0 && ix.fields[n.field].type == FtType.tag)
            {
                auto f = &ix.fields[n.field];
                immutable cs = (f.flags & FF_CASESENS) != 0;
                foreach (ref t; n.tags)
                {
                    char[256] nb = void;
                    if (t.s.length > nb.length)
                        continue;
                    foreach (k, ch; t.s)
                        nb[k] = cs ? ch : lowerA(ch);
                    auto key = nb[0 .. t.s.length];
                    if (t.mode == TagMode.exact)
                    {
                        auto ps = f.tags.get(key);
                        tagKey(n.field, key, ps is null ? 0 : cast(long) ps.ids.n);
                        continue;
                    }
                    foreach (tk, ref ps; *f.tags)
                    {
                        bool hit = t.mode == TagMode.prefix
                            ? tk.length >= key.length && tk[0 .. key.length] == key
                            : t.mode == TagMode.suffix ? tk.length >= key.length
                            && tk[$ - key.length .. $] == key : infixOf(tk, key);
                        if (hit)
                            tagKey(n.field, tk, cast(long) ps.ids.n);
                    }
                }
            }
            break;
        default:
            break;
        }
        foreach (k; n.kids)
            walk(k);
        walk(n.a);
    }

    walk(root);
    repArrayHeader(o, 2 + 2 * keys.length);
    repInt(o, cast(long) ix.numDocs);
    {
        import core.stdc.stdio : snprintf;

        char[40] lb = void;
        immutable k = snprintf(lb.ptr, lb.length, "%.17g", tx !is null ? tx.totalLen : 0.0);
        repBulk(o, lb[0 .. k]);
    }
    foreach (k, ref v; keys)
    {
        repBulk(o, k);
        repInt(o, v);
    }
}

private bool infixOf(scope const(char)[] t, scope const(char)[] key) @nogc nothrow
{
    if (t.length < key.length)
        return false;
    foreach (st; 0 .. t.length - key.length + 1)
        if (t[st .. st + key.length] == key)
            return true;
    return false;
}

/// Router, between the phases: sum the shards' statistics and build the
/// phase-2 command — the original arguments, the marker, then docs, length
/// and the (key, df) pairs — into `raw` (the hop carries args as slices of it).
void ftMergeStats(ref const RVal cmd, scope const(ubyte)[][] replies, ref ByteBuffer raw,
        ref Arena ar, out RVal cmd2) @nogc nothrow @trusted
{
    import dreads.resp : parseValue, ParseStatus;
    import core.stdc.stdio : snprintf;

    double docs = 0, len = 0;
    HashMap!long sums;
    scope (exit)
        sums.free();
    foreach (r; replies)
    {
        RVal v;
        size_t p = 0;
        if (parseValue(r, p, ar, v) != ParseStatus.ok || v.type != RType.Array || v.arr.length < 2)
            continue;
        docs += v.arr[0].integer;
        double l;
        if (parseDouble(v.arr[1].str, l))
            len += l;
        for (size_t i = 2; i + 1 < v.arr.length; i += 2)
        {
            bool existed;
            auto slot = sums.upsert(v.arr[i].str, existed);
            if (!existed)
                *slot = 0;
            *slot += v.arr[i + 1].integer;
        }
    }
    // lay out every argument in `raw`, then slice
    immutable nOrig = cmd.arr.length;
    immutable nArgs = nOrig + 3 + 2 * sums.length;
    auto offs = ar.allocArray!size_t(nArgs + 1);
    auto lens = ar.allocArray!size_t(nArgs + 1);
    size_t na = 0;
    void put(scope const(char)[] a)
    {
        offs[na] = raw.length;
        lens[na] = a.length;
        raw.append(a);
        na++;
    }

    foreach (ref a; cmd.arr)
        put(a.str);
    put(FT_STATS_MARK);
    char[40] nb = void;
    put(nb[0 .. snprintf(nb.ptr, nb.length, "%.17g", docs)]);
    put(nb[0 .. snprintf(nb.ptr, nb.length, "%.17g", len)]);
    foreach (k, ref v; sums)
    {
        put(k);
        put(nb[0 .. snprintf(nb.ptr, nb.length, "%lld", v)]);
    }
    auto arr = ar.allocArray!RVal(na + 1);
    auto base = cast(const(char)*) raw.data.ptr;
    foreach (i; 0 .. na)
    {
        arr[i] = RVal.init;
        arr[i].type = RType.BulkString;
        arr[i].str = base[offs[i] .. offs[i] + lens[i]];
    }
    cmd2 = RVal.init;
    cmd2.type = RType.Array;
    cmd2.arr = arr[0 .. na];
}

// ------------------------------------------------------------------ FT.AGGREGATE (F4)
// The query stage of an aggregation (ftagg.d runs the pipeline): the matching
// documents of this shard in redis:8's root order — indexing order, or nearest
// first when the query's root is a vector query (KNN, VECTOR_RANGE) — with
// their scores (ADDSCORES) and yielded distances.

package struct AggMatch
{
    uint[] ids; // root order
    ulong[] seq; // the indexing sequence of each (merge order across shards)
    double[] dist; // the vector root's distance (merge order), nan when none
    double[] score; // the scorer's (only when asked)
    const(char)[][] yNames; // yielded distance names, in redis:8's row order
    double[][] yVals; // yVals[y][row]; nan = not yielded for that row
    bool byDist; // root ordered by distance
    long knnK = -1; // KNN's k (the router keeps the global k nearest)
    bool explain; // (in) EXPLAINSCORE: each scored document's explanation
    const(char)[][] ex; // its tree (RESP), with `score`
}

/// Run `q` against `ix` for FT.AGGREGATE. false = error written to `o`.
package bool ftAggMatch(FtIndex* ix, ref SearchOpts so, const(char)[] q, const(RVal)[] gstats,
        bool scores, bool partial, ref Arena ar, ref AggMatch m, ref ByteBuffer o) @nogc nothrow @trusted
{
    {
        import dreads.notify : ftTakePendingKeys;

        ftTakePendingKeys();
        ftFlush();
    }
    QParser qp;
    QNode* root;
    KnnSpec knn;
    bool hasKnn;
    buildQuery(ix, so, q, ar, qp, root, knn, hasKnn);
    if (qp.failed)
    {
        ftErr(o, qp.errCode, qp.emsg[0 .. qp.elen]);
        return false;
    }
    VYield[17] yl;
    size_t nyl = 0;
    const(char)[] knnName;
    if (hasKnn)
    {
        knnName = knn.asName.length ? knn.asName : knn.yieldName;
        if (knnName.length == 0)
        {
            auto attr = ix.fields[knn.field].attr;
            auto b = ar.allocArray!char(attr.length + 8);
            b[0 .. 2] = "__";
            b[2 .. 2 + attr.length] = attr;
            b[2 + attr.length .. 8 + attr.length] = "_score";
            knnName = b[0 .. attr.length + 8];
        }
        yl[nyl++] = VYield(knnName, null);
    }
    foreach (ref y; qp.yields[0 .. qp.ny])
        yl[nyl++] = y;
    ix.uses++;
    ix.dialectUse[so.dialect - 1]++;

    EvalCtx ec;
    ec.ix = ix;
    ec.ar = &ar;
    ec.slop = so.slop;
    ec.inorder = so.inorder;
    scope (exit)
        ec.free();
    IdSet ids = root is null ? null : evalNode(ec, root);
    ids = dropExpired(ix, ids, ar);
    const(VHit)[] knnHits;
    if (hasKnn)
    {
        auto kh = knnEval(ix, knn, ids, ar);
        knnHits = kh;
        m.knnK = knn.k;
        auto kids = ar.allocArray!uint(kh.length + 1);
        foreach (k, ref h; kh)
            kids[k] = h.doc;
        ids = kids[0 .. kh.length]; // nearest first
    }
    immutable n = ids.length;
    m.ids = ar.allocArray!uint(n + 1)[0 .. n];
    m.seq = ar.allocArray!ulong(n + 1)[0 .. n];
    m.dist = ar.allocArray!double(n + 1)[0 .. n];
    foreach (k, id; ids)
    {
        m.ids[k] = id;
        m.seq[k] = ix.seqOf[id];
        m.dist[k] = double.nan;
    }
    m.yNames = ar.allocArray!(const(char)[])(nyl + 1)[0 .. nyl];
    m.yVals = ar.allocArray!(double[])(nyl + 1)[0 .. nyl];
    foreach (y; 0 .. nyl)
    {
        m.yNames[y] = yl[y].name;
        auto vs = ar.allocArray!double(n + 1)[0 .. n];
        foreach (k, id; m.ids)
        {
            double d;
            vs[k] = yieldOf(yl[y], knnHits, id, d) ? d : double.nan;
        }
        m.yVals[y] = vs;
    }
    // root order: KNN nearest first; anything else (VECTOR_RANGE too) by
    // indexing order
    if (hasKnn)
    {
        m.byDist = true;
        foreach (k; 0 .. n)
            m.dist[k] = m.yVals[0][k];
    }
    {
        import std.algorithm.sorting : sort;

        auto perm = ar.allocArray!size_t(n + 1)[0 .. n];
        foreach (k; 0 .. n)
            perm[k] = k;
        if (m.byDist)
            sort!((a, b) => m.dist[a] < m.dist[b] || (m.dist[a] == m.dist[b]
                    && m.seq[a] < m.seq[b]))(perm);
        else
            sort!((a, b) => m.seq[a] < m.seq[b])(perm);
        aggPermute(m.ids, perm, ar);
        aggPermute(m.seq, perm, ar);
        aggPermute(m.dist, perm, ar);
        foreach (ref vs; m.yVals)
            aggPermute(vs, perm, ar);
    }
    if (scores)
    {
        m.score = ar.allocArray!double(n + 1)[0 .. n];
        if (root is null || (hasKnn && root.kind == QK.all))
            m.score[] = 0;
        else
        {
            ScoreCtx sc;
            sc.ix = ix;
            sc.numDocs = cast(double) ix.numDocs;
            sc.totalLen = ix.txt !is null ? ix.txt.totalLen : 0;
            if (gstats.length >= 2)
            {
                sc.global = true;
                double v;
                if (parseDouble(gstats[0].str, v))
                    sc.numDocs = v;
                if (parseDouble(gstats[1].str, v))
                    sc.totalLen = v;
                sc.gstats = gstats[2 .. $];
            }
            sc.scorer = so.scorer;
            sc.tagPlain = so.tagPlain;
            if (ix.scoreText.length)
                cast(void) parseDouble(ix.scoreText, sc.docScore);
            foreach (k, id; m.ids)
                m.score[k] = scoreDoc(sc, ec, root, id);
            if (m.explain)
            {
                m.ex = ar.allocArray!(const(char)[])(n + 1)[0 .. n];
                foreach (k, id; m.ids)
                    m.ex[k] = explainDoc(sc, ec, root, id, ar);
            }
        }
    }
    return true;
}

private void aggPermute(T)(ref T[] arr, const(size_t)[] perm, ref Arena ar) @nogc nothrow
{
    auto t = ar.allocArray!T(perm.length + 1)[0 .. perm.length];
    foreach (k, p; perm)
        t[k] = arr[p];
    arr = t;
}

/// A document's live object (null: gone or not of the index's kind).
package RObj* ftDocObj(FtIndex* ix, uint id) @nogc nothrow @trusted
{
    auto o = liveObj(db0(), ix.keyOf[id]);
    if (o is null)
        return null;
    return o.type == (ix.onJson ? ObjType.json : ObjType.hash) ? o : null;
}

package const(char)[] ftDocKey(FtIndex* ix, uint id) @nogc nothrow @trusted
{
    return ix.keyOf[id];
}

/// A hash field's bytes copied into `ar` (false: absent).
package bool ftHashGet(RObj* o, scope const(char)[] name, ref Arena ar, out const(char)[] v) @nogc nothrow @trusted
{
    if (o is null)
        return false;
    if (o.type == ObjType.json)
    {
        // a JSON document: `name` is a path (an attribute passes its
        // identifier); the first match's text
        import dreads.ftjson : jsonReturnText;

        bool found;
        v = jsonReturnText(name, o.jdoc, 2, ar, found);
        return found;
    }
    char[24] sc = void;
    bool found;
    auto raw = hashField(o, name, sc, found);
    if (!found)
        return false;
    v = raw.length ? ar.dupString(raw) : "";
    return true;
}

/// Every field of a hash, in its iteration order (LOAD *).
package void ftHashEach(RObj* o, ref Arena ar,
        scope void delegate(const(char)[] k, const(char)[] v) @nogc nothrow sink) @nogc nothrow @trusted
{
    if (o is null)
        return;
    if (o.type == ObjType.json)
    {
        import dreads.ftjson : jsonDocText;

        sink("$", jsonDocText(o.jdoc, 2, ar));
        return;
    }
    foreach (k, ref v; o.hash)
    {
        char[24] sc = void;
        auto raw = v.bytes(sc[]);
        sink(ar.dupString(k), raw.length ? ar.dupString(raw) : "");
    }
}

/// A NUMERIC field's indexed value (nan: none).
package double ftNumOf(FtIndex* ix, int fi, uint id) @nogc nothrow @trusted
{
    auto f = &ix.fields[fi];
    if (f.nums is null || id >= f.nums.length)
        return double.nan;
    return (*f.nums)[id];
}

package FtIndex* ftFindIndex(scope const(char)[] name) @nogc nothrow @trusted
{
    return findIndex(name);
}

package void ftError(ref ByteBuffer o, scope const(char)[] code, scope const(char)[] a,
        scope const(char)[] b = null, scope const(char)[] c = null,
        scope const(char)[] d = null, scope const(char)[] e = null) @nogc nothrow
{
    ftErr(o, code, a, b, c, d, e);
}

private static immutable string[9] scorerNames = ["BM25STD", "TFIDF", "TFIDF.DOCNORM", "BM25",
    "BM25STD.NORM", "BM25STD.TANH", "DISMAX", "DOCSCORE", "HAMMING"];

/// FT.HYBRID EXPLAINSCORE: the text branch's node for a document — the
/// scorer, (LINEAR) the normalized score, then its explanation tree `ex`
/// (BM25STD.NORM: under its top line, over the best raw score).
package void ftHybTextExplain(ref ByteBuffer o, Scorer sc, scope const(char)[] ex, double ts, double raw,
        double maxRaw, bool linear) @nogc nothrow @trusted
{
    import core.stdc.stdio : snprintf;

    char[200] t = void;
    repArrayHeader(o, 2);
    repSimple(o, written(t[], snprintf(t.ptr, t.length, "Text scorer: %s", scorerNames[sc].ptr)));
    repArrayHeader(o, linear ? 2 : 1);
    if (linear)
        repSimple(o, written(t[], snprintf(t.ptr, t.length, "normalized text score = %.4f", ts)));
    if (sc == Scorer.bm25stdNorm)
    {
        repArrayHeader(o, 2);
        repSimple(o, written(t[], snprintf(t.ptr, t.length,
                "Final BM25STD.NORM: %.2f = Original Score: %.2f / Max Score: %.2f", ts, raw, maxRaw)));
        repArrayHeader(o, 1);
    }
    o.append(ex);
}

package bool ftKnownScorer(scope const(char)[] s, out Scorer sc) @nogc nothrow
{
    alias names = scorerNames;
    foreach (i, nm; names)
        if (eqICKeyword(s, nm))
        {
            sc = cast(Scorer) i;
            return true;
        }
    return false;
}
