module dreads.vectorset;

// Vector set container (the Redis 8 `vectorset` type, VECTOR-PLAN.md). In-house,
// clean-room: built from the public command docs and the HNSW paper only.
//
// Layout. The RObj payload is ONE pointer (`VectorSet.c`) so the union does not
// grow; null = the empty set (a zeroed union is a valid empty container). The
// core owns, all through KeyspaceAllocator (counted in used_memory / maxmemory):
//   * nodes[]  — per-element metadata, indexed by a u32 id (ids are recycled);
//   * chunks   — the quantized vectors, one fixed-size row per id, in a
//                SEGMENTED array: geometric chunks (16, 32, 64.. rows) up to ~1MB,
//                then fixed ~1MB chunks. Growth never copies a row, a small set
//                stays small, and a big one wastes at most ~1MB (plain doubling
//                held 131k rows for 100k f32 vectors and copied all on each step);
//   * byName   — element name -> id;
//   * proj     — the REDUCE random-projection matrix (dim x inDim), if any.
//
// Vectors are L2-NORMALIZED on insert (cosine == dot product); the pre-
// normalization norm is kept so VEMB can de-normalize. Quantization is fixed per
// set at creation: q8 (default; int8 scaled by the vector's max |u_i|), f32
// (NOQUANT), bin (one bit per dim, sign; LSB-first, padded to 64-bit words).
//
// Determinism (raft re-executes every write on every replica): nothing here
// draws randomness — the projection matrix comes from a caller-supplied seed.

import core.stdc.string : memcmp, memcpy, memset;
import dreads.alloc : KeyspaceAllocator;
import emplace.hashmap : HashMap;

enum VQuant : ubyte
{
    q8,
    f32,
    bin,
    /// dreads extension (D4): IEEE half precision, 2 bytes/dim — near-NOQUANT
    /// recall at half its memory (the "q8 + full-vector re-rank" idea would have
    /// cost MORE than NOQUANT). Not a Redis 8 option: VADD ... F16.
    f16
}

/// Wire name of a quantization (VINFO quant-type / VEMB RAW type).
const(char)[] quantName(VQuant q) @nogc nothrow pure @safe
{
    final switch (q)
    {
    case VQuant.q8:
        return "int8";
    case VQuant.f32:
        return "f32";
    case VQuant.bin:
        return "bin";
    case VQuant.f16:
        return "f16";
    }
}

/// Similarity the graph is built on. `cos` is the vector-set metric (rows
/// hold NORMALIZED vectors); `ip` and `l2` serve Search VECTOR fields (FT.*),
/// whose rows hold the raw vector (norm 1): ip ranks by the dot product, l2 by
/// 2·q·x − |x|² (= −|q−x|² up to the query's constant |q|²).
enum VMetric : ubyte
{
    cos,
    ip,
    l2
}

struct VNode
{
    const(char)[] name; // owned (KeyspaceAllocator)
    const(char)[] attr; // owned JSON text, null = no attributes
    float norm; // L2 norm of the (projected) input before normalization
    float range; // q8: max |u_i| of the normalized vector (0 for others)
    uint* links; // HNSW adjacency, one block: per layer [count][ids..] (see linkOff)
    ubyte level; // top HNSW layer of this node
    bool live;
    bool inOrder; // present in VSetCore.order (the lexicographic VRANGE index)
    float sq; // VMetric.l2: |x|² of the stored row (fits VNode's padding)
}

/// A prepared query: the normalized vector, and (bin sets) its sign bits.
struct VQuery
{
    const(float)[] u;
    const(ulong)[] bits;
}

private T[] kaAlloc(T)(size_t n) @nogc nothrow @trusted
{
    if (n == 0)
        return null;
    auto b = KeyspaceAllocator.instance.allocate(n * T.sizeof);
    assert(b.ptr !is null, "vectorset: out of memory");
    memset(b.ptr, 0, b.length);
    return (cast(T*) b.ptr)[0 .. n];
}

private void kaFree(T)(ref T[] a) @nogc nothrow @trusted
{
    if (a.ptr !is null)
        KeyspaceAllocator.instance.deallocate((cast(void*) a.ptr)[0 .. a.length * T.sizeof]);
    a = null;
}

private const(char)[] kaDup(scope const(char)[] s) @nogc nothrow @trusted
{
    if (s.length == 0)
        return null;
    auto d = kaAlloc!char(s.length);
    memcpy(d.ptr, s.ptr, s.length);
    return d;
}

private void kaFreeStr(ref const(char)[] s) @nogc nothrow @trusted
{
    auto m = cast(char[]) s;
    kaFree(m);
    s = null;
}

/// Grow `a` to at least `need` elements (doubling), preserving contents.
private void kaGrow(T)(ref T[] a, size_t need) @nogc nothrow @trusted
{
    if (need <= a.length)
        return;
    size_t ncap = a.length ? a.length : 16;
    while (ncap < need)
        ncap *= 2;
    auto b = kaAlloc!T(ncap);
    if (a.length)
        memcpy(b.ptr, a.ptr, a.length * T.sizeof);
    kaFree(a);
    a = b;
}

struct VSetCore
{
    uint dim; // stored dimension (after REDUCE)
    uint inDim; // REDUCE input dimension (0 = no projection)
    VQuant quant;
    ushort m; // HNSW M (graph fan-out; reported by VINFO)
    ulong uid; // vset-uid
    ulong projSeed; // seed of the REDUCE matrix (persisted: rewrite restores it)
    ulong nodeUid; // monotonic per insert (hnsw-max-node-uid)
    float[] proj; // dim * inDim, row-major
    VNode[] nodes; // capacity; [0 .. top) are ids ever handed out
    ubyte*[] chunks; // segmented row storage (see rowPtr)
    uint nchunks;
    uint rowCap; // rows available across the allocated chunks
    ubyte rmaxLog; // log2 of the fixed chunk's row count (>= 4)
    uint[] freeIds; // recycled ids (stack)
    uint nfree;
    uint top; // high-water id
    uint count; // live elements
    uint nattrs; // elements carrying attributes
    HashMap!(uint, KeyspaceAllocator) byName;
    // HNSW graph (V1)
    bool hasEp; // the graph has an entry point (count > 0)
    uint ep; // entry point: a node at maxLevel
    uint maxLevel; // top layer of the graph
    uint[MAX_LEVEL + 1] levelCount; // live nodes per TOP level (entry-point upkeep)
    // VRANGE index, maintained LAZILY so writes pay nothing: `order` holds ids
    // sorted by name; inserts append to `pend`, removals only count `orderDead`.
    // A VRANGE folds them in — O(n + k log k) — and is then O(log n + M) until
    // the next write (pagination over a stable set no longer re-sorts it).
    uint[] order;
    uint nOrder;
    uint[] pend;
    uint nPend;
    uint orderDead;
    // Native restore (DREADS.VINIT2 / VNODE / VGRAPH) in progress: nodes carry
    // UNVALIDATED raw link blocks until finishRestore checks (or rebuilds) them.
    bool restoring;
    VMetric metric; // cos for vector sets (see VMetric)
    bool flat; // no graph at all (Search FLAT: exact scans only)
}

/// Highest HNSW layer a node may get (geometric levels: P(level >= L) = M^-L,
/// so 32 is unreachable in practice; the cap only bounds the per-node block).
enum uint MAX_LEVEL = 32;

// Dot products — the whole cost of a build or a search. Under LDC they are
// @fastmath LEAF functions: that lets LLVM reassociate the float reduction into
// full-width AVX2 FMA lanes (a plain `acc += a*b` chain is a strict dependency it
// may not reorder, so it stays scalar; hand-split accumulators came out as
// 128-bit shuffles). The reassociation is fixed at compile time, so every replica
// running this binary computes bit-identical sums — raft determinism needs that,
// not any particular order. fastmath assumes no NaN/inf: VADD/VSIM reject them.
version (LDC)
    import ldc.attributes : fastmath;
else
    private enum fastmath = 0; // DMD (unit-test builds): plain loops, same results class

@fastmath float dotF32(const(float)* a, const(float)* b, size_t n) @nogc nothrow pure @system
{
    float acc = 0;
    foreach (i; 0 .. n)
        acc += a[i] * b[i];
    return acc;
}

/// float query x int8 row (asymmetric q8 search: the query keeps full precision).
@fastmath float dotF32I8(const(float)* a, const(byte)* b, size_t n) @nogc nothrow pure @system
{
    float acc = 0;
    foreach (i; 0 .. n)
        acc += a[i] * cast(float) b[i];
    return acc;
}

/// int8 x int8 (graph build: both sides quantized). Integer sums are exact and
/// associative, so this vectorizes as written.
int dotI8(const(byte)* a, const(byte)* b, size_t n) @nogc nothrow pure @system
{
    int acc = 0;
    foreach (i; 0 .. n)
        acc += a[i] * b[i];
    return acc;
}

/// float -> IEEE half, round-to-nearest-even (software: the store path is not
/// hot, and one exact algorithm keeps every build bit-identical).
ushort toHalf(float f) @nogc nothrow pure @trusted
{
    immutable uint x = *cast(uint*)&f;
    immutable uint sign = (x >> 16) & 0x8000;
    immutable int e = cast(int)((x >> 23) & 0xFF) - 127 + 15;
    uint m = x & 0x7F_FFFF;
    if (((x >> 23) & 0xFF) == 0xFF) // inf / nan (VADD rejects them; keep total)
        return cast(ushort)(sign | 0x7C00 | (m ? 0x200 : 0));
    if (e >= 31)
        return cast(ushort)(sign | 0x7C00); // overflow -> inf (|u| <= 1: unreachable)
    if (e <= 0)
    {
        if (e < -10)
            return cast(ushort) sign; // underflow -> signed zero
        m |= 0x80_0000; // subnormal: shift in the implicit bit, round to nearest even
        immutable uint shift = cast(uint)(14 - e);
        uint hm = m >> shift;
        immutable uint rem = m & ((1u << shift) - 1), half = 1u << (shift - 1);
        if (rem > half || (rem == half && (hm & 1)))
            hm++;
        return cast(ushort)(sign | hm);
    }
    uint h = sign | (cast(uint) e << 10) | (m >> 13);
    immutable uint rem = m & 0x1FFF;
    if (rem > 0x1000 || (rem == 0x1000 && (h & 1)))
        h++; // may carry into the exponent: correct (rounds up to the next binade)
    return cast(ushort) h;
}

/// IEEE half -> float (exact).
float fromHalf(ushort h) @nogc nothrow pure @trusted
{
    immutable uint sign = (cast(uint) h & 0x8000) << 16;
    uint e = (h >> 10) & 0x1F, m = h & 0x3FF;
    uint x;
    if (e == 0)
    {
        if (m == 0)
            x = sign;
        else
        {
            // subnormal: normalize
            int ee = -1;
            do
            {
                ee++;
                m <<= 1;
            }
            while ((m & 0x400) == 0);
            x = sign | ((127 - 15 - ee) << 23) | ((m & 0x3FF) << 13);
        }
    }
    else if (e == 31)
        x = sign | 0x7F80_0000 | (m << 13);
    else
        x = sign | ((e + 127 - 15) << 23) | (m << 13);
    return *cast(float*)&x;
}

version (LDC)
{
    private alias f8v = __vector(float[8]);
    private alias s8v = __vector(short[8]);

    /// 8 halves -> 8 floats in hardware (F16C vcvtph2ps under -mcpu=x86-64-v3).
    pragma(inline, true) private f8v halves8(const(ushort)* p) @nogc nothrow @trusted
    {
        import ldc.llvmasm : __ir;
        import ldc.simd : loadUnaligned;

        immutable s8v v = loadUnaligned!s8v(cast(const(short)*) p);
        return __ir!(`%a = bitcast <8 x i16> %0 to <8 x half>
                      %r = fpext <8 x half> %a to <8 x float>
                      ret <8 x float> %r`, f8v)(v);
    }
}

/// float query x f16 row. Under LDC: explicit 8-lane fpext + multiply-add with a
/// FIXED lane/reduction order (deterministic per binary, like the other dots).
float dotF32F16(const(float)* a, const(ushort)* b, size_t n) @nogc nothrow @system
{
    size_t i = 0;
    float s = 0;
    version (LDC)
    {
        import ldc.simd : loadUnaligned;

        f8v acc = 0;
        for (; i + 8 <= n; i += 8)
            acc += loadUnaligned!f8v(a + i) * halves8(b + i);
        s = ((acc[0] + acc[4]) + (acc[1] + acc[5])) + ((acc[2] + acc[6]) + (acc[3] + acc[7]));
    }
    for (; i < n; i++)
        s += a[i] * fromHalf(b[i]);
    return s;
}

/// f16 x f16 (graph build).
float dotF16(const(ushort)* a, const(ushort)* b, size_t n) @nogc nothrow @system
{
    size_t i = 0;
    float s = 0;
    version (LDC)
    {
        f8v acc = 0;
        for (; i + 8 <= n; i += 8)
            acc += halves8(a + i) * halves8(b + i);
        s = ((acc[0] + acc[4]) + (acc[1] + acc[5])) + ((acc[2] + acc[6]) + (acc[3] + acc[7]));
    }
    for (; i < n; i++)
        s += fromHalf(a[i]) * fromHalf(b[i]);
    return s;
}

/// Hint the row at `p` into cache (the HNSW walk jumps between random rows: a
/// miss per row dominated the build profile).
pragma(inline, true) void prefetchRow(const(void)* p) @nogc nothrow @trusted
{
    version (LDC)
    {
        import ldc.intrinsics : llvm_prefetch;

        llvm_prefetch(cast(void*) p, 0, 3, 1);
        llvm_prefetch(cast(void*)(p + 64), 0, 3, 1);
    }
}

/// Byte-wise (memcmp) order of element names — VRANGE's total order.
int cmpName(scope const(char)[] a, scope const(char)[] b) @nogc nothrow pure @trusted
{
    immutable n = a.length < b.length ? a.length : b.length;
    immutable r = n ? memcmp(a.ptr, b.ptr, n) : 0;
    if (r != 0)
        return r;
    return a.length < b.length ? -1 : (a.length > b.length ? 1 : 0);
}

/// Bytes of one stored vector row.
size_t strideOf(VQuant q, uint dim) @nogc nothrow pure @safe
{
    final switch (q)
    {
    case VQuant.q8:
        return dim;
    case VQuant.f32:
        return 4 * cast(size_t) dim;
    case VQuant.bin:
        return ((dim + 63) / 64) * 8;
    case VQuant.f16:
        return 2 * cast(size_t) dim;
    }
}

private ulong splitmix(ref ulong s) @nogc nothrow pure @safe
{
    ulong z = (s += 0x9E3779B97F4A7C15UL);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
    return z ^ (z >> 31);
}

// ---------------------------------------------------------------------------
// HNSW search scratch (THREAD-LOCAL, reused across searches; Mallocator-backed so
// it is NOT counted as keyspace memory and costs no per-command allocation).
// Visited marks use an epoch per search, so the array is never cleared.
// ---------------------------------------------------------------------------
struct Cand
{
    float s; // similarity to the query (higher = closer)
    uint id;
}

/// Total order on candidates: higher similarity first, ties by LOWER id — so the
/// graph built on every raft replica is identical (no address/iteration order).
bool better(Cand a, Cand b) @nogc nothrow pure @safe
{
    return a.s > b.s || (a.s == b.s && a.id < b.id);
}

private struct Scratch
{
    uint[] visit;
    uint epoch;
    Cand[] cands; // max-heap (best on top)
    Cand[] res; // min-heap (worst on top), capacity ef
    Cand[] tmp; // selection / repair work
    Cand[] tmp2;
    uint[] ids; // graphInsert: the chosen neighbours / graphDelete: x's neighbours
    uint[] fresh; // the neighbours of one node not visited yet
    uint[] ids2; // connect: b's candidate ids BEFORE selection (to find the dropped)
}

private Scratch tScratch;

private void growTo(T)(ref T[] a, size_t n) @nogc nothrow @trusted
{
    import core.stdc.stdlib : realloc;

    if (a.length >= n)
        return;
    size_t cap = a.length ? a.length : 64;
    while (cap < n)
        cap *= 2;
    auto p = cast(T*) realloc(a.ptr, cap * T.sizeof);
    assert(p !is null, "vectorset: scratch OOM");
    // zero the new tail: visit[] relies on it (a garbage word could equal the
    // current epoch and mark an unseen node as visited)
    memset(cast(void*)(p + a.length), 0, (cap - a.length) * T.sizeof);
    a = p[0 .. cap];
}

/// Binary heap over a scratch slice: `top` is the best (`maxHeap`) or the worst
/// (min-heap) element under `better`.
private struct Heap(bool maxHeap)
{
    Cand[]* buf;
    size_t n;

    private static bool above(Cand a, Cand b) @nogc nothrow pure @safe
    {
        static if (maxHeap)
            return better(a, b);
        else
            return better(b, a);
    }

    void push(Cand x) @nogc nothrow @trusted
    {
        growTo(*buf, n + 1);
        auto a = (*buf).ptr;
        size_t i = n++;
        while (i > 0)
        {
            immutable p = (i - 1) / 2;
            if (!above(x, a[p]))
                break;
            a[i] = a[p];
            i = p;
        }
        a[i] = x;
    }

    Cand top() const @nogc nothrow @trusted
    {
        return (*buf).ptr[0];
    }

    Cand pop() @nogc nothrow @trusted
    {
        auto a = (*buf).ptr;
        auto r = a[0];
        auto x = a[--n];
        size_t i = 0;
        for (;;)
        {
            size_t l = 2 * i + 1;
            if (l >= n)
                break;
            size_t b = l;
            if (l + 1 < n && above(a[l + 1], a[l]))
                b = l + 1;
            if (!above(a[b], x))
                break;
            a[i] = a[b];
            i = b;
        }
        if (n)
            a[i] = x;
        return r;
    }
}

/// Similarity functors (plain structs, not closures: @nogc, no allocation).
private struct NodeSim(VMetric M)
{
    const(VectorSet)* vs;
    uint q;
    const(ubyte)* row; // q's, looked up once (rows never move)

    this(const(VectorSet)* vs, uint q) @nogc nothrow @trusted
    {
        this.vs = vs;
        this.q = q;
        row = vs.row(q).ptr;
    }

    float at(uint x) const @nogc nothrow
    {
        static if (M == VMetric.l2)
            return 2.0f * vs.cosOfRow(row, q, x) - vs.c.nodes[q].sq - vs.c.nodes[x].sq;
        else
            return vs.cosOfRow(row, q, x);
    }
}

private struct QuerySim(VMetric M)
{
    const(VectorSet)* vs;
    const(VQuery)* q;
    float at(uint x) const @nogc nothrow
    {
        return vs.simQ!M(*q, x);
    }
}

struct VectorSet
{
    VSetCore* c;

    @property size_t length() const @nogc nothrow
    {
        return c is null ? 0 : c.count;
    }

    @property uint dim() const @nogc nothrow
    {
        return c is null ? 0 : c.dim;
    }

    @property uint inDim() const @nogc nothrow
    {
        return c is null ? 0 : c.inDim;
    }

    @property VQuant quant() const @nogc nothrow
    {
        return c is null ? VQuant.q8 : c.quant;
    }

    @property size_t stride() const @nogc nothrow
    {
        return strideOf(c.quant, c.dim);
    }

    /// Create the core (first VADD). `projSeed` seeds the REDUCE matrix when
    /// inDim != 0 — it must be a pure function of the command (determinism).
    void initCore(uint dim, uint inDim, VQuant q, ushort m, ulong projSeed, ulong uid) @nogc nothrow @trusted
    {
        assert(c is null);
        auto b = KeyspaceAllocator.instance.allocate(VSetCore.sizeof);
        assert(b.ptr !is null, "vectorset: out of memory");
        memset(b.ptr, 0, b.length);
        c = cast(VSetCore*) b.ptr;
        c.dim = dim;
        c.inDim = inDim;
        c.quant = q;
        c.m = m;
        c.uid = uid;
        c.projSeed = projSeed;
        {
            // fixed chunk = the largest power-of-two row count within ~1MB (>= 16)
            immutable st = strideOf(q, dim);
            size_t r = 16;
            while (r * 2 * st <= (1 << 20))
                r *= 2;
            ubyte lg = 0;
            while ((size_t(1) << lg) < r)
                lg++;
            c.rmaxLog = lg;
        }
        if (inDim != 0)
        {
            // Random projection (Johnson–Lindenstrauss): Rademacher ±1/sqrt(dim).
            import core.stdc.math : sqrtf;

            c.proj = kaAlloc!float(cast(size_t) dim * inDim);
            immutable float sc = 1.0f / sqrtf(cast(float) dim);
            ulong s = projSeed;
            foreach (ref x; c.proj)
                x = (splitmix(s) & 1) ? sc : -sc;
        }
    }

    void free() @nogc nothrow @trusted
    {
        if (c is null)
            return;
        foreach (ref n; c.nodes[0 .. c.top])
            if (n.live)
            {
                kaFreeStr(n.name);
                kaFreeStr(n.attr);
                freeLinks(n);
            }
        kaFree(c.nodes);
        foreach (k; 0 .. c.nchunks)
            KeyspaceAllocator.instance.deallocate(c.chunks[k][0 .. chunkRows(k) * stride]);
        kaFree(c.chunks);
        kaFree(c.freeIds);
        kaFree(c.proj);
        kaFree(c.order);
        kaFree(c.pend);
        c.byName.free();
        KeyspaceAllocator.instance.deallocate((cast(void*) c)[0 .. VSetCore.sizeof]);
        c = null;
    }

    private void pendOrder(uint id) @nogc nothrow
    {
        kaGrow(c.pend, c.nPend + 1);
        c.pend[c.nPend++] = id;
    }

    /// The live ids in name (memcmp) order — folds pending inserts / removals
    /// into the index first (see VSetCore.order).
    const(uint)[] sortedIds() @nogc nothrow @trusted
    {
        import std.algorithm.sorting : sort;

        if (c.orderDead)
        {
            uint w = 0;
            foreach (k; 0 .. c.nOrder)
            {
                immutable id = c.order[k];
                if (c.nodes[id].live && c.nodes[id].inOrder)
                    c.order[w++] = id;
            }
            c.nOrder = w;
            c.orderDead = 0;
        }
        if (c.nPend)
        {
            // pend may hold ids that died before ever being folded, and a
            // recycled id twice (removed, then reused): keep each LIVE, not yet
            // indexed id once (marking inOrder as we go dedups it)
            auto nd = c.nodes;
            uint w0 = 0;
            foreach (k; 0 .. c.nPend)
            {
                immutable id = c.pend[k];
                if (nd[id].live && !nd[id].inOrder)
                {
                    nd[id].inOrder = true;
                    c.pend[w0++] = id;
                }
            }
            auto p = c.pend[0 .. w0];
            sort!((a, b) => cmpName(nd[a].name, nd[b].name) < 0)(p);
            // merge order[0 .. nOrder] and p into a fresh array
            auto merged = kaAlloc!uint(c.nOrder + w0 > 0 ? c.nOrder + w0 : 1);
            size_t i = 0, j = 0, w = 0;
            while (i < c.nOrder || j < p.length)
            {
                if (j >= p.length || (i < c.nOrder && cmpName(nd[c.order[i]].name, nd[p[j]].name) <= 0))
                    merged[w++] = c.order[i++];
                else
                    merged[w++] = p[j++];
            }
            kaFree(c.order);
            c.order = merged;
            c.nOrder = cast(uint) w;
            c.nPend = 0;
        }
        return c.order[0 .. c.nOrder];
    }

    // =======================================================================
    // Native restore (decision D3): the AOF rewrite, the raft snapshot and DUMP
    // carry the graph ITSELF — ids, the free-id stack in order, every node's raw
    // link block, the entry point — so a restored replica is byte-identical to
    // its source, and so are all its future writes (re-insertion built a
    // different graph and made a snapshot-installed follower drift). The input
    // can be a crafted RESTORE payload: nothing in it is trusted until
    // finishRestore validates the whole graph; any inconsistency discards the
    // links and rebuilds them by insertion (correct data, never unsafe memory).
    // =======================================================================

    /// Restore step 1 (after initCore): the id space and the free-id stack.
    bool beginRestore(uint top, ulong nodeUid, scope const(ubyte)[] freeBlob) @nogc nothrow @trusted
    {
        if (freeBlob.length % 4 != 0 || top > 1_000_000_000)
            return false;
        c.restoring = true;
        c.nodeUid = nodeUid;
        if (top)
        {
            kaGrow(c.nodes, top);
            ensureRow(top - 1);
        }
        c.top = top;
        immutable nf = freeBlob.length / 4;
        if (nf)
        {
            kaGrow(c.freeIds, nf);
            foreach (k; 0 .. nf)
            {
                immutable uint id = freeBlob[4 * k] | (cast(uint) freeBlob[4 * k + 1] << 8)
                    | (cast(uint) freeBlob[4 * k + 2] << 16) | (cast(uint) freeBlob[4 * k + 3] << 24);
                if (id >= top)
                    return false;
                c.freeIds[k] = id;
            }
        }
        c.nfree = cast(uint) nf;
        return true;
    }

    /// Restore step 2: one node at its exact id, with its raw link block.
    bool restoreNode(uint id, uint level, scope const(char)[] name, scope const(ubyte)[] row_,
            float nrm, float rng, scope const(char)[] attr, scope const(ubyte)[] linkBlob) @nogc nothrow @trusted
    {
        if (!c.restoring || id >= c.top || c.nodes[id].live || level > MAX_LEVEL
                || row_.length != stride || linkBlob.length != linkWords(level) * uint.sizeof
                || idOf(name) >= 0)
            return false;
        auto n = &c.nodes[id];
        *n = VNode.init;
        n.name = kaDup(name);
        n.level = cast(ubyte) level;
        n.norm = nrm;
        n.range = c.quant == VQuant.q8 ? rng : 0;
        n.live = true;
        memcpy(rowPtr(id), row_.ptr, stride);
        n.links = kaAlloc!uint(linkWords(level)).ptr;
        memcpy(n.links, linkBlob.ptr, linkBlob.length);
        if (attr.length)
        {
            n.attr = kaDup(attr);
            c.nattrs++;
        }
        c.byName.set(name, id);
        c.count++;
        pendOrder(id);
        return true;
    }

    /// Restore step 3: validate everything; on any inconsistency rebuild the
    /// graph by insertion. `haveGraph` false = no native graph was given.
    void finishRestore(bool haveGraph, uint ep, uint maxLevel) @nogc nothrow @trusted
    {
        if (c is null || !c.restoring)
            return;
        c.restoring = false;
        sanitizeFreeIds();
        if (haveGraph && validRestoredGraph(ep, maxLevel))
            return;
        // rebuild: drop every (untrusted) link block, re-insert in id order
        foreach (id; 0 .. c.top)
        {
            auto n = &c.nodes[id];
            if (n.links !is null)
            {
                // the block was allocated for n.level by restoreNode
                KeyspaceAllocator.instance.deallocate((cast(void*) n.links)[0 .. linkWords(n.level) * uint.sizeof]);
                n.links = null;
            }
        }
        c.hasEp = false;
        c.maxLevel = 0;
        c.levelCount[] = 0;
        foreach (id; 0 .. c.top)
            if (c.nodes[id].live)
                graphInsert(cast(uint) id, 200);
    }

    /// Finish a restore that never got its DREADS.VGRAPH (rebuilds the graph).
    void ensureReady() @nogc nothrow
    {
        if (c !is null && c.restoring)
            finishRestore(false, 0, 0);
    }

    /// The free-id stack may only hold DEAD, distinct, in-range ids (a live id
    /// there would be handed out again and overwrite a node). Rebuild it from the
    /// holes if the given one is not exactly that.
    private void sanitizeFreeIds() @nogc nothrow @trusted
    {
        bool ok = true;
        foreach (k; 0 .. c.nfree)
        {
            immutable id = c.freeIds[k];
            if (id >= c.top || c.nodes[id].live || c.nodes[id].inOrder)
            {
                ok = false;
                break;
            }
            c.nodes[id].inOrder = true; // temporary "seen" mark on a dead node
        }
        foreach (k; 0 .. c.nfree)
            if (c.freeIds[k] < c.top && !c.nodes[c.freeIds[k]].live)
                c.nodes[c.freeIds[k]].inOrder = false;
        size_t holes = 0;
        foreach (id; 0 .. c.top)
            if (!c.nodes[id].live)
                holes++;
        if (ok && holes == c.nfree)
            return;
        c.nfree = 0;
        foreach_reverse (id; 0 .. c.top)
            if (!c.nodes[id].live)
            {
                kaGrow(c.freeIds, c.nfree + 1);
                c.freeIds[c.nfree++] = cast(uint) id;
            }
    }

    /// Every invariant checkGraph() asserts, checked defensively on raw input
    /// (bounds BEFORE any dereference). Sets ep / maxLevel / levelCount if sound.
    private bool validRestoredGraph(uint ep, uint maxLevel) @nogc nothrow @trusted
    {
        uint[MAX_LEVEL + 1] lc;
        if (maxLevel > MAX_LEVEL)
            return false;
        foreach (id; 0 .. c.top)
        {
            auto n = &c.nodes[id];
            if (!n.live)
                continue;
            if (n.links is null)
                return false;
            lc[n.level]++;
            foreach (l; 0 .. n.level + 1)
            {
                auto p = n.links + linkOff(l);
                if (p[0] > mmax(l))
                    return false;
                foreach (k; 0 .. p[0])
                {
                    immutable x = p[1 + k];
                    if (x >= c.top || x == id || !c.nodes[x].live || c.nodes[x].level < l
                            || c.nodes[x].links is null)
                        return false;
                    foreach (k2; 0 .. k)
                        if (p[1 + k2] == x)
                            return false;
                    if (!hasLink(x, l, cast(uint) id))
                        return false; // asymmetric
                }
            }
        }
        if (c.count == 0)
        {
            c.hasEp = false;
            c.maxLevel = 0;
            c.levelCount = lc;
            return true;
        }
        if (ep >= c.top || !c.nodes[ep].live || c.nodes[ep].level != maxLevel)
            return false;
        foreach (l; maxLevel + 1 .. MAX_LEVEL + 1)
            if (lc[l] != 0)
                return false;
        c.levelCount = lc;
        c.hasEp = true;
        c.ep = ep;
        c.maxLevel = maxLevel;
        return true;
    }

    /// The free-id stack, bottom to top (dumpKey).
    const(uint)[] freeStack() const @nogc nothrow
    {
        return c.freeIds[0 .. c.nfree];
    }

    /// A node's raw link block (dumpKey).
    const(ubyte)[] linkBlock(uint id) const @nogc nothrow @trusted
    {
        const n = &c.nodes[id];
        return (cast(const(ubyte)*) n.links)[0 .. linkWords(n.level) * uint.sizeof];
    }

    /// Lazyfree (off-loop free): record every backing block via `add`, freeing
    /// NOTHING — mirrors free() exactly (a miss leaks, a double-add double-frees).
    /// Runs on the free-thread over a DETACHED set: touches only this core.
    void gatherBlocks(scope void delegate(void*, size_t) @nogc nothrow add) @nogc nothrow @trusted
    {
        if (c is null)
            return;
        foreach (ref n; c.nodes[0 .. c.top])
            if (n.live)
            {
                if (n.name.length)
                    add(cast(void*) n.name.ptr, n.name.length);
                if (n.attr.length)
                    add(cast(void*) n.attr.ptr, n.attr.length);
                if (n.links !is null)
                    add(cast(void*) n.links, linkWords(n.level) * uint.sizeof);
            }
        if (c.nodes.length)
            add(cast(void*) c.nodes.ptr, c.nodes.length * VNode.sizeof);
        foreach (k; 0 .. c.nchunks)
            add(cast(void*) c.chunks[k], chunkRows(k) * stride);
        if (c.chunks.length)
            add(cast(void*) c.chunks.ptr, c.chunks.length * (ubyte*).sizeof);
        if (c.freeIds.length)
            add(cast(void*) c.freeIds.ptr, c.freeIds.length * uint.sizeof);
        if (c.proj.length)
            add(cast(void*) c.proj.ptr, c.proj.length * float.sizeof);
        if (c.order.length)
            add(cast(void*) c.order.ptr, c.order.length * uint.sizeof);
        if (c.pend.length)
            add(cast(void*) c.pend.ptr, c.pend.length * uint.sizeof);
        c.byName.gatherBlocks(add);
        add(cast(void*) c, VSetCore.sizeof);
    }

    /// Project (REDUCE, when `project`) + L2-normalize `input` into `u` (length
    /// dim); returns the norm before normalization. `input` length is inDim when
    /// projecting, else dim (a vector already in the reduced space).
    float prepare(scope const(float)[] input, float[] u, bool project) const @nogc nothrow @trusted
    {
        import core.stdc.math : sqrtf;

        if (project && c.inDim != 0)
        {
            foreach (j; 0 .. c.dim)
            {
                u[j] = dotF32(c.proj.ptr + cast(size_t) j * c.inDim, input.ptr, c.inDim);
            }
        }
        else
            u[0 .. c.dim] = input[0 .. c.dim];
        immutable float nrm = sqrtf(dotF32(u.ptr, u.ptr, c.dim));
        if (nrm > 0)
        {
            immutable float inv = 1.0f / nrm;
            foreach (ref x; u[0 .. c.dim])
                x *= inv;
        }
        return nrm;
    }

    /// Sign bits of a normalized vector (bin queries), into `bits` (stride/8 words).
    void binarize(scope const(float)[] u, ulong[] bits) const @nogc nothrow
    {
        bits[] = 0;
        foreach (i; 0 .. c.dim)
            if (u[i] > 0)
                bits[i >> 6] |= 1UL << (i & 63);
    }

    int idOf(scope const(char)[] name) const @nogc nothrow
    {
        if (c is null)
            return -1;
        auto p = c.byName.get(name);
        return p is null ? -1 : cast(int)*p;
    }

    bool contains(scope const(char)[] name) const @nogc nothrow
    {
        return idOf(name) >= 0;
    }

    ref inout(VNode) node(uint id) inout @nogc nothrow
    {
        return c.nodes[id];
    }

    /// Rows in chunk k: geometric 16 << k until the fixed size, then fixed.
    private size_t chunkRows(size_t k) const @nogc nothrow
    {
        immutable geoK = c.rmaxLog - 4u;
        return k < geoK ? (size_t(16) << k) : (size_t(1) << c.rmaxLog);
    }

    /// Address of id's row: chunk + offset from the id alone (bsr in the
    /// geometric prefix, a shift after it) — no per-row table.
    private inout(ubyte)* rowPtr(uint id) inout @nogc nothrow @trusted
    {
        import core.bitop : bsr;

        immutable size_t geoCap = (size_t(1) << c.rmaxLog) - 16; // rows of the prefix
        size_t k, off;
        if (id < geoCap)
        {
            immutable size_t x = cast(size_t) id + 16;
            k = bsr(x) - 4;
            off = x - (size_t(16) << k);
        }
        else
        {
            immutable size_t y = id - geoCap;
            k = (c.rmaxLog - 4u) + (y >> c.rmaxLog);
            off = y & ((size_t(1) << c.rmaxLog) - 1);
        }
        return c.chunks[k] + off * stride;
    }

    /// Make row `id` addressable (append chunks; never moves existing rows).
    private void ensureRow(uint id) @nogc nothrow @trusted
    {
        while (id >= c.rowCap)
        {
            immutable rows = chunkRows(c.nchunks);
            auto blk = KeyspaceAllocator.instance.allocate(rows * stride);
            assert(blk.ptr !is null, "vectorset: out of memory");
            memset(blk.ptr, 0, blk.length);
            kaGrow(c.chunks, c.nchunks + 1);
            c.chunks[c.nchunks++] = cast(ubyte*) blk.ptr;
            c.rowCap += cast(uint) rows;
        }
    }

    /// Raw stored row of `id`.
    pragma(inline, true) const(ubyte)[] row(uint id) const @nogc nothrow @trusted
    {
        return rowPtr(id)[0 .. stride];
    }

    private void store(uint id, scope const(float)[] u, float nrm) @nogc nothrow @trusted
    {
        import core.stdc.math : fabsf, roundf;

        immutable st = stride;
        ubyte* dst = rowPtr(id);
        auto n = &c.nodes[id];
        n.norm = nrm;
        n.range = 0;
        final switch (c.quant)
        {
        case VQuant.f32:
            memcpy(dst, u.ptr, 4 * cast(size_t) c.dim);
            break;
        case VQuant.q8:
            float mx = 0;
            foreach (x; u[0 .. c.dim])
                if (fabsf(x) > mx)
                    mx = fabsf(x);
            n.range = mx;
            auto q = cast(byte*) dst;
            if (mx == 0)
                memset(dst, 0, c.dim);
            else
            {
                immutable float sc = 127.0f / mx;
                foreach (i; 0 .. c.dim)
                {
                    float v = roundf(u[i] * sc);
                    v = v > 127 ? 127 : (v < -127 ? -127 : v);
                    q[i] = cast(byte) v;
                }
            }
            break;
        case VQuant.bin:
            binarize(u, (cast(ulong*) dst)[0 .. st / 8]);
            break;
        case VQuant.f16:
            auto hw = cast(ushort*) dst;
            foreach (i; 0 .. c.dim)
                hw[i] = toHalf(u[i]);
            break;
        }
    }

    /// A fresh id: a recycled one, else the next high-water id (growing nodes[]
    /// and making its row addressable).
    private uint allocId() @nogc nothrow @trusted
    {
        if (c.nfree > 0)
            return c.freeIds[--c.nfree];
        immutable uint id = c.top++;
        if (c.top > c.nodes.length)
            kaGrow(c.nodes, c.top);
        ensureRow(id);
        return id;
    }

    /// Insert or update `name` with the PREPARED (normalized) vector. Returns true
    /// for a new element. `idOut` receives its id.
    bool upsert(scope const(char)[] name, scope const(float)[] u, float nrm, out uint idOut,
            size_t efc = 200) @nogc nothrow @trusted
    {
        int ex = idOf(name);
        if (ex >= 0)
        {
            // a new vector for an existing element: unlink, re-store, re-insert
            // (same id, same deterministic level)
            idOut = cast(uint) ex;
            graphDelete(idOut);
            store(idOut, u, nrm);
            graphInsert(idOut, efc);
            return false;
        }
        immutable uint id = allocId();
        auto n = &c.nodes[id];
        *n = VNode.init;
        n.name = kaDup(name);
        n.level = levelFor(name);
        n.live = true;
        store(id, u, nrm);
        c.byName.set(name, id);
        c.count++;
        c.nodeUid++;
        pendOrder(id);
        graphInsert(id, efc);
        idOut = id;
        return true;
    }

    /// Exact restore (AOF rewrite / raft snapshot): insert `name` with an already
    /// quantized row + its norm/range, bypassing re-quantization (which is not
    /// idempotent for q8). False if `blob` has the wrong length or name exists.
    bool insertRaw(scope const(char)[] name, scope const(ubyte)[] blob, float nrm, float rng) @nogc nothrow @trusted
    {
        if (blob.length != stride || idOf(name) >= 0)
            return false;
        immutable uint id = allocId();
        auto n = &c.nodes[id];
        *n = VNode.init;
        n.name = kaDup(name);
        n.live = true;
        n.norm = nrm;
        n.range = c.quant == VQuant.q8 ? rng : 0;
        n.level = levelFor(name);
        memcpy(rowPtr(id), blob.ptr, stride);
        c.byName.set(name, id);
        c.count++;
        c.nodeUid++;
        pendOrder(id);
        graphInsert(id, 200);
        return true;
    }

    /// Remove `name`; true if it existed. The id goes back to the free stack.
    bool remove(scope const(char)[] name) @nogc nothrow @trusted
    {
        int ex = idOf(name);
        if (ex < 0)
            return false;
        immutable uint id = cast(uint) ex;
        graphDelete(id); // exact unlink (symmetric graph) before the row goes
        auto n = &c.nodes[id];
        if (n.inOrder)
        {
            n.inOrder = false; // its order[] slot is dropped at the next fold
            c.orderDead++;
        }
        if (n.attr.length)
            c.nattrs--;
        kaFreeStr(n.name);
        kaFreeStr(n.attr);
        n.live = false;
        c.byName.remove(name);
        kaGrow(c.freeIds, c.nfree + 1);
        c.freeIds[c.nfree++] = id;
        c.count--;
        return true;
    }

    /// Set (non-empty) or clear (empty) the attributes of `id`.
    void setAttr(uint id, scope const(char)[] json) @nogc nothrow @trusted
    {
        auto n = &c.nodes[id];
        immutable had = n.attr.length != 0;
        kaFreeStr(n.attr);
        n.attr = kaDup(json);
        immutable has = n.attr.length != 0;
        if (had && !has)
            c.nattrs--;
        else if (!had && has)
            c.nattrs++;
    }

    /// De-quantized, de-normalized vector of `id` (VEMB) into `outv` (dim).
    void decode(uint id, float[] outv) const @nogc nothrow @trusted
    {
        auto r = row(id);
        const n = &c.nodes[id];
        final switch (c.quant)
        {
        case VQuant.f32:
            auto f = (cast(const(float)*) r.ptr)[0 .. c.dim];
            foreach (i; 0 .. c.dim)
                outv[i] = f[i] * n.norm;
            break;
        case VQuant.q8:
            auto q = cast(const(byte)*) r.ptr;
            immutable float sc = n.range / 127.0f;
            foreach (i; 0 .. c.dim)
                outv[i] = q[i] * sc * n.norm;
            break;
        case VQuant.bin:
            // a bit vector keeps only the sign: VEMB reports ±1 (no norm)
            auto w = cast(const(ulong)*) r.ptr;
            foreach (i; 0 .. c.dim)
                outv[i] = (w[i >> 6] >> (i & 63)) & 1 ? 1.0f : -1.0f;
            break;
        case VQuant.f16:
            auto hw = cast(const(ushort)*) r.ptr;
            foreach (i; 0 .. c.dim)
                outv[i] = fromHalf(hw[i]) * n.norm;
            break;
        }
    }

    /// The normalized vector of `id` as a query (ELE): de-quantized, NOT scaled
    /// by the norm, into `u` (dim).
    void normalizedOf(uint id, float[] u) const @nogc nothrow @trusted
    {
        auto r = row(id);
        const n = &c.nodes[id];
        final switch (c.quant)
        {
        case VQuant.f32:
            u[0 .. c.dim] = (cast(const(float)*) r.ptr)[0 .. c.dim];
            break;
        case VQuant.q8:
            auto q = cast(const(byte)*) r.ptr;
            immutable float sc = n.range / 127.0f;
            foreach (i; 0 .. c.dim)
                u[i] = q[i] * sc;
            break;
        case VQuant.bin:
            import core.stdc.math : sqrtf;

            auto w = cast(const(ulong)*) r.ptr;
            immutable float v = 1.0f / sqrtf(cast(float) c.dim);
            foreach (i; 0 .. c.dim)
                u[i] = (w[i >> 6] >> (i & 63)) & 1 ? v : -v;
            break;
        case VQuant.f16:
            auto hw = cast(const(ushort)*) r.ptr;
            foreach (i; 0 .. c.dim)
                u[i] = fromHalf(hw[i]);
            break;
        }
    }

    /// Cosine similarity in [-1, 1] between a prepared query and stored `id`.
    float cosine(ref const VQuery q, uint id) const @nogc nothrow @trusted
    {
        if (c.metric == VMetric.l2)
            return simQ!(VMetric.l2)(q, id);
        return cosRaw(q, id);
    }

    /// Query/node similarity under metric M, chosen at COMPILE time: the hot
    /// loops (search, build) are instantiated per metric, so the vector-set
    /// (cos) path carries no metric test at all.
    float simQ(VMetric M)(ref const VQuery q, uint id) const @nogc nothrow @trusted
    {
        static if (M == VMetric.l2)
            return 2.0f * cosRaw(q, id) - c.nodes[id].sq;
        else
            return cosRaw(q, id);
    }

    float simN(VMetric M)(uint a, uint b) const @nogc nothrow @trusted
    {
        static if (M == VMetric.l2)
            return 2.0f * nodeCosRaw(a, b) - c.nodes[a].sq - c.nodes[b].sq;
        else
            return nodeCosRaw(a, b);
    }

    private float cosRaw(ref const VQuery q, uint id) const @nogc nothrow @trusted
    {
        auto r = row(id);
        final switch (c.quant)
        {
        case VQuant.f32:
            return dotF32(q.u.ptr, cast(const(float)*) r.ptr, c.dim);
        case VQuant.q8:
            return dotF32I8(q.u.ptr, cast(const(byte)*) r.ptr, c.dim) * (c.nodes[id].range / 127.0f);
        case VQuant.bin:
            import core.bitop : popcnt;

            auto w = cast(const(ulong)*) r.ptr;
            size_t ham = 0;
            foreach (k; 0 .. q.bits.length)
                ham += popcnt(q.bits[k] ^ w[k]);
            return 1.0f - 2.0f * cast(float) ham / cast(float) c.dim;
        case VQuant.f16:
            return dotF32F16(q.u.ptr, cast(const(ushort)*) r.ptr, c.dim);
        }
    }

    // =======================================================================
    // HNSW graph (V1) — in-house, from the paper (Malkov & Yashunin 2016).
    // The graph is kept SYMMETRIC: every edge exists in both endpoints' lists
    // (a shrink that drops a neighbour also drops the reverse edge). So a node's
    // in-edges are exactly its out-edges, and VREM can unlink a node exactly —
    // no tombstones, memory back at once, as the Redis docs promise.
    // =======================================================================

    private uint mmax(uint l) const @nogc nothrow
    {
        return l == 0 ? 2u * c.m : c.m;
    }

    /// Word offset of layer `l`'s [count][ids..] run inside a node's block.
    private size_t linkOff(uint l) const @nogc nothrow
    {
        return l == 0 ? 0 : (2 * cast(size_t) c.m + 1) + (l - 1) * (cast(size_t) c.m + 1);
    }

    private size_t linkWords(uint level) const @nogc nothrow
    {
        return (2 * cast(size_t) c.m + 1) + level * (cast(size_t) c.m + 1);
    }

    /// Neighbour ids of `id` at layer `l` (empty above its level).
    const(uint)[] links(uint id, uint l) const @nogc nothrow @trusted
    {
        const n = &c.nodes[id];
        if (n.links is null || l > n.level)
            return null;
        auto p = n.links + linkOff(l);
        return (p + 1)[0 .. p[0]];
    }

    private void freeLinks(ref VNode n) @nogc nothrow @trusted
    {
        if (n.links is null)
            return;
        KeyspaceAllocator.instance.deallocate((cast(void*) n.links)[0 .. linkWords(n.level) * uint.sizeof]);
        n.links = null;
    }

    /// Deterministic level: a geometric draw from hash(set salt, element name).
    private ubyte levelFor(scope const(char)[] name) const @nogc nothrow
    {
        import core.stdc.math : log;

        ulong h = c.projSeed ^ 0xA0761D6478BD642FUL;
        foreach (ch; name)
            h = (h ^ cast(ubyte) ch) * 0x100000001B3UL;
        h = splitmix(h);
        immutable double u = ((h >> 11) + 1) * (1.0 / 9007199254740992.0); // (0, 1]
        immutable double lv = -log(u) / log(cast(double) c.m);
        return cast(ubyte)(lv >= MAX_LEVEL ? MAX_LEVEL : cast(uint) lv);
    }

    /// Cosine between two STORED nodes (graph construction / repair / VLINKS).
    /// Hint the row of `id` into cache (scans over a filter's documents).
    void prefetch(uint id) const @nogc nothrow @trusted
    {
        prefetchRow(rowPtr(id));
    }

    /// VMetric.l2 rows with no graph (FLAT): their |x|² (graphInsertT!l2 sets
    /// it for the others).
    void setSq(uint id) @nogc nothrow @trusted
    {
        c.nodes[id].sq = nodeCosRaw(id, id);
    }

    float nodeCos(uint a, uint b) const @nogc nothrow @trusted
    {
        if (c.metric == VMetric.l2)
            return simN!(VMetric.l2)(a, b);
        return nodeCosRaw(a, b);
    }

    private float nodeCosRaw(uint a, uint b) const @nogc nothrow @trusted
    {
        return cosOfRow(row(a).ptr, a, b);
    }

    /// The same with a's row at hand: one node against many.
    private float cosOfRow(const(ubyte)* ra, uint a, uint b) const @nogc nothrow @trusted
    {
        auto rb = rowPtr(b);
        final switch (c.quant)
        {
        case VQuant.f32:
            return dotF32(cast(const(float)*) ra, cast(const(float)*) rb, c.dim);
        case VQuant.q8:
            return dotI8(cast(const(byte)*) ra, cast(const(byte)*) rb, c.dim)
                * (c.nodes[a].range / 127.0f) * (c.nodes[b].range / 127.0f);
        case VQuant.bin:
            import core.bitop : popcnt;

            auto wa = cast(const(ulong)*) ra, wb = cast(const(ulong)*) rb;
            size_t ham = 0;
            foreach (k; 0 .. stride / 8)
                ham += popcnt(wa[k] ^ wb[k]);
            return 1.0f - 2.0f * cast(float) ham / cast(float) c.dim;
        case VQuant.f16:
            return dotF16(cast(const(ushort)*) ra, cast(const(ushort)*) rb, c.dim);
        }
    }

    private bool hasLink(uint a, uint l, uint b) const @nogc nothrow
    {
        foreach (x; links(a, l))
            if (x == b)
                return true;
        return false;
    }

    private void addLink(uint a, uint l, uint b) @nogc nothrow @trusted
    {
        auto p = c.nodes[a].links + linkOff(l);
        assert(p[0] < mmax(l));
        p[1 + p[0]] = b;
        p[0]++;
    }

    private void delLink(uint a, uint l, uint b) @nogc nothrow @trusted
    {
        auto p = c.nodes[a].links + linkOff(l);
        foreach (k; 0 .. p[0])
            if (p[1 + k] == b)
            {
                p[1 + k] = p[p[0]]; // order is irrelevant: selection re-sorts
                p[0]--;
                return;
            }
    }

    private uint linkCount(uint a, uint l) const @nogc nothrow @trusted
    {
        return c.nodes[a].links[linkOff(l)];
    }

    /// Best-first search of layer `l` from `entry` (Alg. 2). `sim(id)` scores a
    /// node against the query; `skip` (or uint.max) is never returned. Leaves the
    /// best `ef` in tScratch.res, returns how many (unsorted min-heap order).
    private size_t searchLayer(S)(ref const S sim, uint entry, size_t ef, uint l, uint skip) @nogc nothrow @trusted
    {
        auto sc = &tScratch;
        growTo(sc.visit, c.top);
        if (++sc.epoch == 0)
        {
            sc.visit[] = 0; // wrapped: clear once every 2^32 searches
            sc.epoch = 1;
        }
        immutable ep = sc.epoch;
        Heap!true C = Heap!true(&sc.cands, 0);
        Heap!false W = Heap!false(&sc.res, 0);
        auto visit = sc.visit;
        visit[entry] = ep;
        if (skip != uint.max)
            visit[skip] = ep;
        if (entry != skip)
        {
            immutable s0 = Cand(sim.at(entry), entry);
            C.push(s0);
            W.push(s0);
        }
        while (C.n)
        {
            immutable cur = C.pop();
            if (W.n >= ef && better(W.top(), cur))
                break; // the closest unexpanded candidate can't improve the result
            auto nbs = links(cur.id, l);
            // issue every unvisited neighbour's row fetch BEFORE scoring any of
            // them, so the cache misses overlap instead of serializing
            foreach (nb; unseen(sc, visit, ep, nbs))
            {
                immutable x = Cand(sim.at(nb), nb);
                if (W.n < ef || better(x, W.top()))
                {
                    C.push(x);
                    W.push(x);
                    if (W.n > ef)
                        cast(void) W.pop();
                }
            }
        }
        return W.n;
    }

    /// Those of `nbs` that this search had not visited: marked now (a node's
    /// neighbours have no repeats), their rows on the way.
    private const(uint)[] unseen(Scratch* sc, uint[] visit, uint ep, scope const(uint)[] nbs) const @nogc nothrow @trusted
    {
        growTo(sc.fresh, nbs.length);
        auto to = sc.fresh.ptr; // (at most nbs.length are written)
        size_t n = 0;
        foreach (nb; nbs)
        {
            auto mark = &visit[nb];
            if (*mark == ep)
                continue;
            *mark = ep;
            prefetchRow(rowPtr(nb));
            to[n++] = nb;
        }
        return to[0 .. n];
    }

    /// Greedy descent on layer `l` (ef = 1): the local best from `cur`.
    private uint greedy(S)(ref const S sim, uint cur, uint l) const @nogc nothrow
    {
        Cand best = Cand(sim.at(cur), cur);
        for (bool moved = true; moved;)
        {
            moved = false;
            foreach (nb; links(best.id, l))
            {
                immutable x = Cand(sim.at(nb), nb);
                if (better(x, best))
                {
                    best = x;
                    moved = true;
                }
            }
        }
        return best.id;
    }

    /// Neighbour-selection heuristic (Alg. 4) with keepPrunedConnections: from
    /// `cands` (sims to `base`), keep a candidate if it is closer to `base` than
    /// to every already-kept one — spreading links across directions — then top
    /// up with the best pruned ones. Result: cands[0 .. return], best first.
    private size_t selectNeighbors(VMetric M)(uint base, Cand[] cands, size_t m) @nogc nothrow @trusted
    {
        import std.algorithm.sorting : sort;

        sort!((a, b) => better(a, b))(cands);
        auto sc = &tScratch;
        growTo(sc.tmp2, cands.length);
        auto pruned = sc.tmp2;
        size_t kept = 0, np = 0;
        foreach (i; 0 .. cands.length)
        {
            if (kept >= m)
                break;
            auto x = cands[i];
            bool good = true;
            const simX = NodeSim!M(&this, x.id);
            foreach (ref const other; cands[0 .. kept])
                if (simX.at(other.id) > x.s)
                {
                    good = false;
                    break;
                }
            if (good)
                cands[kept++] = x;
            else
                pruned[np++] = x;
        }
        foreach (k; 0 .. np)
        {
            if (kept >= m)
                break;
            cands[kept++] = pruned[k];
        }
        return kept;
    }

    /// Symmetric link a<->b at layer l; if b overflows, re-select b's list and
    /// drop the reverse edge of every neighbour b lets go (symmetry invariant).
    private void connect(VMetric M)(uint a, uint b, uint l) @nogc nothrow @trusted
    {
        if (hasLink(a, l, b))
            return;
        addLink(a, l, b);
        if (linkCount(b, l) < mmax(l))
        {
            addLink(b, l, a);
            return;
        }
        auto sc = &tScratch;
        auto cur = links(b, l);
        growTo(sc.tmp, cur.length + 1);
        auto cs = sc.tmp[0 .. cur.length + 1];
        immutable Cand na = Cand(simN!M(b, a), a);
        bool aBeatsOne = false;
        foreach (k, x; cur)
        {
            cs[k] = Cand(simN!M(b, x), x);
            if (better(na, cs[k]))
                aBeatsOne = true;
        }
        if (!aBeatsOne)
        {
            // a is farther from b than every current neighbour: b keeps its list
            // and refuses a — skips the O(mmax^2) re-selection, the dominant cost
            // of a build (most overflows end here)
            delLink(a, l, b);
            return;
        }
        cs[cur.length] = na;
        // remember the candidate set: selectNeighbors rewrites cs IN PLACE, so its
        // tail past `kept` is NOT the dropped set (it holds duplicates and misses
        // some) — reading it there left asymmetric edges behind
        growTo(sc.ids2, cs.length);
        auto orig = sc.ids2[0 .. cs.length];
        foreach (k; 0 .. cs.length)
            orig[k] = cs[k].id;
        immutable kept = selectNeighbors!M(b, cs, mmax(l));
        auto p = c.nodes[b].links + linkOff(l);
        p[0] = cast(uint) kept;
        foreach (k; 0 .. kept)
            p[1 + k] = cs[k].id;
        // every candidate b did not keep loses its edge to b (symmetry)
        foreach (x; orig)
        {
            bool keep = false;
            foreach (k; 0 .. kept)
                if (cs[k].id == x)
                {
                    keep = true;
                    break;
                }
            if (!keep)
                delLink(x, l, b); // x == a: b refused the new node, undo a->b
        }
    }

    /// Insert the already-stored node `q` into the graph (Alg. 1).
    private void graphInsert(uint q, size_t efc) @nogc nothrow @trusted
    {
        if (c.flat)
            return;
        if (c.metric == VMetric.l2)
            return graphInsertT!(VMetric.l2)(q, efc);
        graphInsertT!(VMetric.cos)(q, efc); // cos and ip: the plain dot product
    }

    private void graphInsertT(VMetric M)(uint q, size_t efc) @nogc nothrow @trusted
    {
        auto nq = &c.nodes[q];
        static if (M == VMetric.l2)
            nq.sq = nodeCosRaw(q, q); // |x|² of the stored row (its own precision)
        immutable uint lvl = nq.level;
        auto blk = KeyspaceAllocator.instance.allocate(linkWords(lvl) * uint.sizeof);
        assert(blk.ptr !is null, "vectorset: out of memory");
        memset(blk.ptr, 0, blk.length);
        nq.links = cast(uint*) blk.ptr;
        c.levelCount[lvl]++;
        if (!c.hasEp)
        {
            c.hasEp = true;
            c.ep = q;
            c.maxLevel = lvl;
            return;
        }
        const simQ = NodeSim!M(&this, q);
        uint cur = c.ep;
        for (uint l = c.maxLevel; l > lvl; l--)
            cur = greedy(simQ, cur, l);
        immutable uint top = lvl < c.maxLevel ? lvl : c.maxLevel;
        for (int li = cast(int) top; li >= 0; li--)
        {
            immutable uint l = cast(uint) li;
            immutable n = searchLayer(simQ, cur, efc, l, q);
            auto sc = &tScratch;
            growTo(sc.tmp, n);
            auto cs = sc.tmp[0 .. n];
            cs[] = sc.res[0 .. n];
            // next layer starts from the best found here
            Cand best = cs.length ? cs[0] : Cand(-float.max, cur);
            foreach (x; cs)
                if (better(x, best))
                    best = x;
            // select into a private copy: connect() reuses tmp for b's re-selection
            immutable kept = selectNeighbors!M(q, cs, c.m);
            growTo(sc.ids, kept);
            foreach (k; 0 .. kept)
                sc.ids[k] = cs[k].id;
            foreach (k; 0 .. kept)
                connect!M(q, sc.ids[k], l);
            cur = best.id;
        }
        if (lvl > c.maxLevel)
        {
            c.maxLevel = lvl;
            c.ep = q;
        }
    }

    /// Unlink `x` from the graph exactly (symmetric edges), re-wiring each former
    /// neighbour to the best of x's other neighbours that still has room, so the
    /// layer stays connected. Fixes the entry point.
    private void graphDelete(uint x) @nogc nothrow @trusted
    {
        if (c.metric == VMetric.l2)
            return graphDeleteT!(VMetric.l2)(x);
        graphDeleteT!(VMetric.cos)(x); // cos and ip: the plain dot product
    }

    private void graphDeleteT(VMetric M)(uint x) @nogc nothrow @trusted
    {
        auto nx = &c.nodes[x];
        if (nx.links is null)
            return;
        immutable uint lvl = nx.level;
        foreach (l; 0 .. lvl + 1)
        {
            auto own = links(x, l);
            auto sc = &tScratch;
            immutable nn = own.length;
            growTo(sc.ids, nn);
            auto nbs = sc.ids[0 .. nn];
            nbs[] = own[];
            foreach (k; 0 .. nn)
                delLink(nbs[k], l, x);
            // repair: each former neighbour gains one edge back if it can
            growTo(sc.tmp, nn);
            foreach (k; 0 .. nn)
            {
                immutable n = nbs[k];
                if (linkCount(n, l) >= mmax(l))
                    continue;
                size_t m = 0;
                foreach (j; 0 .. nn)
                {
                    immutable cand = nbs[j];
                    if (cand == n || hasLink(n, l, cand) || linkCount(cand, l) >= mmax(l))
                        continue;
                    sc.tmp[m++] = Cand(simN!M(n, cand), cand);
                }
                if (m == 0)
                    continue;
                Cand best = sc.tmp[0];
                foreach (j; 1 .. m)
                    if (better(sc.tmp[j], best))
                        best = sc.tmp[j];
                addLink(n, l, best.id);
                addLink(best.id, l, n);
            }
        }
        freeLinks(*nx);
        c.levelCount[lvl]--;
        if (c.ep != x)
            return;
        // the entry point left: another node at its level, else the next level down
        if (c.levelCount[c.maxLevel] == 0)
        {
            while (c.maxLevel > 0 && c.levelCount[c.maxLevel] == 0)
                c.maxLevel--;
            if (c.levelCount[c.maxLevel] == 0)
            {
                c.hasEp = false; // graph empty
                c.maxLevel = 0;
                return;
            }
        }
        foreach (id; 0 .. c.top)
        {
            auto n = &c.nodes[id];
            if (n.live && id != x && n.links !is null && n.level == c.maxLevel)
            {
                c.ep = cast(uint) id;
                return;
            }
        }
    }

    /// Approximate k-NN (Alg. 5): greedy descent to layer 0, then a best-first
    /// search with `ef`. Leaves the `ef` best in tScratch.res; returns how many.
    size_t annSearch(ref const VQuery q, size_t ef) const @nogc nothrow @trusted
    {
        if (c !is null && c.metric == VMetric.l2)
            return annSearchT!(VMetric.l2)(q, ef);
        return annSearchT!(VMetric.cos)(q, ef); // cos and ip: the plain dot product
    }

    private size_t annSearchT(VMetric M)(ref const VQuery q, size_t ef) const @nogc nothrow @trusted
    {
        if (!c.hasEp)
            return 0;
        auto self = cast(VectorSet*)&this; // the search mutates only TLS scratch
        const simV = QuerySim!M(&this, &q);
        uint cur = c.ep;
        for (uint l = c.maxLevel; l > 0; l--)
            cur = greedy(simV, cur, l);
        return self.searchLayer(simV, cur, ef, 0, uint.max);
    }

    /// FILTERED approximate search. The filter must NOT steer the walk — a
    /// rejected node is still a bridge to its neighbours — so every visited node
    /// is expanded by similarity, and only nodes `pred.pass(id)` accepts enter the
    /// result heap. Stops on the usual HNSW bound once `ef` results are held, or
    /// after `maxExpand` candidate nodes were EXPANDED (FILTER-EF, "how many
    /// candidate nodes the engine inspects"; 0 = unbounded). Counting filter
    /// evaluations instead stopped a 1%-selective search after ~10 hits
    /// (recall 0.62 where redis:8 gets 0.95).
    size_t annSearchFiltered(P)(ref const VQuery q, size_t ef, size_t maxExpand, ref P pred) const @nogc nothrow @trusted
    {
        if (c !is null && c.metric == VMetric.l2)
            return annSearchFilteredT!(VMetric.l2, P)(q, ef, maxExpand, pred);
        return annSearchFilteredT!(VMetric.cos, P)(q, ef, maxExpand, pred);
    }

    private size_t annSearchFilteredT(VMetric M, P)(ref const VQuery q, size_t ef,
            size_t maxExpand, ref P pred) const @nogc nothrow @trusted
    {
        if (!c.hasEp)
            return 0;
        auto self = cast(VectorSet*)&this;
        const simV = QuerySim!M(&this, &q);
        uint cur = c.ep;
        for (uint l = c.maxLevel; l > 0; l--)
            cur = greedy(simV, cur, l);
        auto sc = &tScratch;
        growTo(sc.visit, c.top);
        if (++sc.epoch == 0)
        {
            sc.visit[] = 0;
            sc.epoch = 1;
        }
        immutable ep = sc.epoch;
        Heap!true C = Heap!true(&sc.cands, 0);
        Heap!false W = Heap!false(&sc.res, 0);
        size_t expanded = 0;
        auto visit = sc.visit;
        visit[cur] = ep;
        {
            immutable x = Cand(simV.at(cur), cur);
            C.push(x);
            if (pred.pass(cur))
                W.push(x);
        }
        while (C.n)
        {
            immutable cn = C.pop();
            if (W.n >= ef && better(W.top(), cn))
                break;
            if (maxExpand != 0 && expanded++ >= maxExpand)
                break;
            auto nbs = self.links(cn.id, 0);
            foreach (nb; unseen(sc, visit, ep, nbs))
            {
                immutable x = Cand(simV.at(nb), nb);
                if (W.n < ef || better(x, W.top()))
                {
                    C.push(x);
                    if (pred.pass(nb))
                    {
                        W.push(x);
                        if (W.n > ef)
                            cast(void) W.pop();
                    }
                }
            }
        }
        return W.n;
    }

    /// The candidates left by annSearch (unsorted).
    static const(Cand)[] lastResults(size_t n) @nogc nothrow @trusted
    {
        return tScratch.res[0 .. n];
    }

    /// Graph invariants (tests): null if sound, else what broke. Checks symmetry,
    /// degree <= mmax, no self-loop / duplicate / dead / out-of-level neighbour,
    /// levelCount, and that the entry point is a live node at maxLevel.
    string checkGraph() const nothrow @trusted
    {
        if (c is null)
            return null;
        uint[MAX_LEVEL + 1] lc;
        foreach (id; 0 .. c.top)
        {
            const n = &c.nodes[id];
            if (!n.live)
            {
                if (n.links !is null)
                    return "dead node keeps links";
                continue;
            }
            if (n.links is null)
                return "live node without links";
            lc[n.level]++;
            foreach (l; 0 .. n.level + 1)
            {
                auto ls = links(cast(uint) id, l);
                if (ls.length > mmax(l))
                    return "degree above mmax";
                foreach (k, x; ls)
                {
                    if (x == id)
                        return "self-loop";
                    if (x >= c.top || !c.nodes[x].live)
                        return "link to a dead node";
                    if (c.nodes[x].level < l)
                        return "link above the neighbour's level";
                    if (!hasLink(x, l, cast(uint) id))
                        return "asymmetric edge";
                    foreach (k2; 0 .. k)
                        if (ls[k2] == x)
                            return "duplicate edge";
                }
            }
        }
        if (lc != c.levelCount)
            return "levelCount drift";
        if (c.count == 0)
            return c.hasEp ? "entry point on an empty graph" : null;
        if (!c.hasEp)
            return "no entry point";
        if (!c.nodes[c.ep].live || c.nodes[c.ep].level != c.maxLevel)
            return "entry point not a live node at maxLevel";
        foreach (l; c.maxLevel + 1 .. MAX_LEVEL + 1)
            if (c.levelCount[l] != 0)
                return "node above maxLevel";
        return null;
    }

    @property uint graphMaxLevel() const @nogc nothrow
    {
        return c is null || !c.hasEp ? 0 : c.maxLevel;
    }

    /// Deep copy (COPY / deepDup): fresh allocations for everything.
    VectorSet dup() const @nogc nothrow @trusted
    {
        VectorSet d;
        if (c is null)
            return d;
        d.initCore(c.dim, 0, c.quant, c.m, c.projSeed, c.uid);
        d.c.inDim = c.inDim;
        if (c.proj.length)
        {
            d.c.proj = kaAlloc!float(c.proj.length);
            d.c.proj[] = c.proj[];
        }
        d.c.nodes = kaAlloc!VNode(c.nodes.length);
        d.c.rmaxLog = c.rmaxLog;
        if (c.top)
            d.ensureRow(c.top - 1);
        foreach (k; 0 .. c.nchunks)
            memcpy(d.c.chunks[k], c.chunks[k], chunkRows(k) * stride);
        foreach (id; 0 .. c.top)
        {
            const n = &c.nodes[id];
            auto dn = &d.c.nodes[id];
            *dn = VNode.init;
            if (!n.live)
                continue;
            dn.name = kaDup(n.name);
            dn.attr = kaDup(n.attr);
            dn.norm = n.norm;
            dn.range = n.range;
            dn.sq = n.sq;
            dn.level = n.level;
            dn.inOrder = n.inOrder;
            dn.live = true;
            if (n.links !is null)
            {
                immutable w = linkWords(n.level);
                dn.links = kaAlloc!uint(w).ptr;
                memcpy(dn.links, n.links, w * uint.sizeof);
            }
            d.c.byName.set(n.name, cast(uint) id);
        }
        if (c.nfree)
        {
            d.c.freeIds = kaAlloc!uint(c.nfree);
            d.c.freeIds[] = c.freeIds[0 .. c.nfree];
        }
        d.c.nfree = c.nfree;
        d.c.top = c.top;
        d.c.count = c.count;
        d.c.nattrs = c.nattrs;
        d.c.nodeUid = c.nodeUid;
        d.c.hasEp = c.hasEp;
        d.c.ep = c.ep;
        d.c.maxLevel = c.maxLevel;
        d.c.levelCount = c.levelCount;
        if (c.nOrder)
        {
            d.c.order = kaAlloc!uint(c.nOrder);
            d.c.order[] = c.order[0 .. c.nOrder];
        }
        d.c.nOrder = c.nOrder;
        if (c.nPend)
        {
            d.c.pend = kaAlloc!uint(c.nPend);
            d.c.pend[] = c.pend[0 .. c.nPend];
        }
        d.c.nPend = c.nPend;
        d.c.orderDead = c.orderDead;
        d.c.restoring = c.restoring;
        d.c.metric = c.metric;
        d.c.flat = c.flat;
        return d;
    }
}
