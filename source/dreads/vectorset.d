module dreads.vectorset;

// Vector set container (the Redis 8 `vectorset` type, VECTOR-PLAN.md). In-house,
// clean-room: built from the public command docs and the HNSW paper only.
//
// Layout. The RObj payload is ONE pointer (`VectorSet.c`) so the union does not
// grow; null = the empty set (a zeroed union is a valid empty container). The
// core owns, all through KeyspaceAllocator (counted in used_memory / maxmemory):
//   * nodes[]  — per-element metadata, indexed by a u32 id (ids are recycled);
//   * vecs     — the quantized vectors, one fixed-size row per id (contiguous:
//                a scan is a linear walk, and HNSW (V1) will index by id);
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

import core.stdc.string : memcpy, memset;
import dreads.alloc : KeyspaceAllocator;
import emplace.hashmap : HashMap;

enum VQuant : ubyte
{
    q8,
    f32,
    bin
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
    }
}

struct VNode
{
    const(char)[] name; // owned (KeyspaceAllocator)
    const(char)[] attr; // owned JSON text, null = no attributes
    float norm; // L2 norm of the (projected) input before normalization
    float range; // q8: max |u_i| of the normalized vector (0 for others)
    bool live;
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
    ubyte[] vecs; // nodes.length * stride
    uint[] freeIds; // recycled ids (stack)
    uint nfree;
    uint top; // high-water id
    uint count; // live elements
    uint nattrs; // elements carrying attributes
    HashMap!(uint, KeyspaceAllocator) byName;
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
    }
}

private ulong splitmix(ref ulong s) @nogc nothrow pure @safe
{
    ulong z = (s += 0x9E3779B97F4A7C15UL);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
    return z ^ (z >> 31);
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
            }
        kaFree(c.nodes);
        kaFree(c.vecs);
        kaFree(c.freeIds);
        kaFree(c.proj);
        c.byName.free();
        KeyspaceAllocator.instance.deallocate((cast(void*) c)[0 .. VSetCore.sizeof]);
        c = null;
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
                const(float)* row = c.proj.ptr + cast(size_t) j * c.inDim;
                float acc = 0;
                foreach (i; 0 .. c.inDim)
                    acc += row[i] * input[i];
                u[j] = acc;
            }
        }
        else
            u[0 .. c.dim] = input[0 .. c.dim];
        float ss = 0;
        foreach (x; u[0 .. c.dim])
            ss += x * x;
        immutable float nrm = sqrtf(ss);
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

    /// Raw stored row of `id`.
    const(ubyte)[] row(uint id) const @nogc nothrow @trusted
    {
        immutable st = stride;
        return c.vecs[cast(size_t) id * st .. cast(size_t) id * st + st];
    }

    private void store(uint id, scope const(float)[] u, float nrm) @nogc nothrow @trusted
    {
        import core.stdc.math : fabsf, roundf;

        immutable st = stride;
        ubyte* dst = c.vecs.ptr + cast(size_t) id * st;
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
        }
    }

    /// A fresh id: a recycled one, else the next high-water id (growing nodes[]
    /// and the vector rows together — vecs always follows nodes' capacity).
    private uint allocId() @nogc nothrow @trusted
    {
        if (c.nfree > 0)
            return c.freeIds[--c.nfree];
        immutable uint id = c.top++;
        if (c.top > c.nodes.length)
        {
            immutable oldCap = c.nodes.length;
            kaGrow(c.nodes, c.top);
            auto nv = kaAlloc!ubyte(c.nodes.length * stride);
            if (oldCap)
                memcpy(nv.ptr, c.vecs.ptr, oldCap * stride);
            kaFree(c.vecs);
            c.vecs = nv;
        }
        return id;
    }

    /// Insert or update `name` with the PREPARED (normalized) vector. Returns true
    /// for a new element. `idOut` receives its id.
    bool upsert(scope const(char)[] name, scope const(float)[] u, float nrm, out uint idOut) @nogc nothrow @trusted
    {
        int ex = idOf(name);
        if (ex >= 0)
        {
            idOut = cast(uint) ex;
            store(idOut, u, nrm);
            return false;
        }
        immutable uint id = allocId();
        auto n = &c.nodes[id];
        *n = VNode.init;
        n.name = kaDup(name);
        n.live = true;
        store(id, u, nrm);
        c.byName.set(name, id);
        c.count++;
        c.nodeUid++;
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
        memcpy(c.vecs.ptr + cast(size_t) id * stride, blob.ptr, stride);
        c.byName.set(name, id);
        c.count++;
        c.nodeUid++;
        return true;
    }

    /// Remove `name`; true if it existed. The id goes back to the free stack.
    bool remove(scope const(char)[] name) @nogc nothrow @trusted
    {
        int ex = idOf(name);
        if (ex < 0)
            return false;
        immutable uint id = cast(uint) ex;
        auto n = &c.nodes[id];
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
        }
    }

    /// Cosine similarity in [-1, 1] between a prepared query and stored `id`.
    float cosine(ref const VQuery q, uint id) const @nogc nothrow @trusted
    {
        auto r = row(id);
        final switch (c.quant)
        {
        case VQuant.f32:
            auto f = cast(const(float)*) r.ptr;
            float acc = 0;
            foreach (i; 0 .. c.dim)
                acc += q.u[i] * f[i];
            return acc;
        case VQuant.q8:
            auto b = cast(const(byte)*) r.ptr;
            float acc = 0;
            foreach (i; 0 .. c.dim)
                acc += q.u[i] * b[i];
            return acc * (c.nodes[id].range / 127.0f);
        case VQuant.bin:
            import core.bitop : popcnt;

            auto w = cast(const(ulong)*) r.ptr;
            size_t ham = 0;
            foreach (k; 0 .. q.bits.length)
                ham += popcnt(q.bits[k] ^ w[k]);
            return 1.0f - 2.0f * cast(float) ham / cast(float) c.dim;
        }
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
        d.c.vecs = kaAlloc!ubyte(c.vecs.length);
        if (c.vecs.length)
            memcpy(d.c.vecs.ptr, c.vecs.ptr, c.vecs.length);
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
            dn.live = true;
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
        return d;
    }
}
