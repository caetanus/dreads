module dreads.vectorsetops;

// Vector set commands (the Redis 8 wire: VADD VSIM VREM VCARD VDIM VEMB VINFO
// VLINKS VRANDMEMBER VRANGE VISMEMBER VSETATTR VGETATTR). Clean-room: replies,
// options and error texts follow the public redis.io docs and what a stock
// redis:8 answers on the wire (black box); no Redis source was read.
//
// VSIM searches the HNSW graph (vectorset.d); TRUTH forces the exact linear
// scan. FILTER expressions compile once per call (vfilter.d).

import dreads.commands : eqICKeyword, parseDouble, parseLong;
import dreads.mem : Arena, ByteBuffer;
import dreads.obj : Keyspace, ObjType, RObj;
import dreads.notify : notifyKeyspaceEvent, NClass;
import dreads.resp;
import dreads.vectorset;

private void repWrongTypeV(ref ByteBuffer o) @nogc nothrow
{
    repError(o, "WRONGTYPE Operation against a key holding the wrong kind of value");
}

/// Shortest decimal that round-trips the double (Redis prints vector values and
/// scores this way: a float32 widened to double, e.g. 0.9999999403953552).
private const(char)[] fmtShort(return ref char[40] buf, double d) @nogc nothrow @trusted
{
    import core.stdc.stdio : snprintf;
    import core.stdc.stdlib : strtod;

    if (d == 0)
        return "0"; // also folds -0
    if (d == cast(long) d && d > -1e15 && d < 1e15)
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

/// A double reply: RESP3 native `,`, RESP2 bulk string.
private void repVDouble(ref ByteBuffer o, double d) @nogc nothrow
{
    char[40] b = void;
    auto s = fmtShort(b, d);
    if (gRespProto >= 3)
    {
        o.appendByte(',');
        o.append(s);
        o.append("\r\n");
    }
    else
        repBulk(o, s);
}

/// A double that RESP2 sends as a SIMPLE string (VEMB RAW norm/range).
private void repVDoubleSimple(ref ByteBuffer o, double d) @nogc nothrow
{
    char[40] b = void;
    auto s = fmtShort(b, d);
    if (gRespProto >= 3)
    {
        o.appendByte(',');
        o.append(s);
        o.append("\r\n");
    }
    else
        repSimple(o, s);
}

/// Wire similarity score in [0, 1] from a cosine in [-1, 1].
private float scoreOf(float cosv) @nogc nothrow pure @safe
{
    float s = (1.0f + cosv) * 0.5f;
    return s < 0 ? 0 : (s > 1 ? 1 : s);
}

private ulong fnv64(scope const(char)[] s) @nogc nothrow pure @safe
{
    ulong h = 1469598103934665603UL;
    foreach (ch; s)
        h = (h ^ cast(ubyte) ch) * 1099511628211UL;
    return h;
}

private ulong tVsetUid; // vset-uid source (per shard; informational only)

private bool isFiniteF(float x) @nogc nothrow pure @trusted
{
    return (*cast(uint*)&x & 0x7F80_0000) != 0x7F80_0000;
}

/// Parse `FP32 blob` / `VALUES n v1..vn` at args[i]; advances i past it. Returns
/// the vector in arena memory, or null on a malformed spec.
private float[] parseVector(const(RVal)[] args, ref size_t i, ref Arena arena) @nogc nothrow @trusted
{
    if (i >= args.length)
        return null;
    auto kw = args[i].str;
    if (eqICKeyword(kw, "FP32"))
    {
        if (i + 1 >= args.length)
            return null;
        auto blob = args[i + 1].str;
        if (blob.length == 0 || blob.length % 4 != 0)
            return null;
        auto v = arena.allocArray!float(blob.length / 4);
        // the wire format is little-endian float32 — the host order on x86-64
        foreach (k; 0 .. v.length)
        {
            uint w = cast(ubyte) blob[4 * k] | (cast(uint) cast(ubyte) blob[4 * k + 1] << 8)
                | (cast(uint) cast(ubyte) blob[4 * k + 2] << 16) | (cast(uint) cast(ubyte) blob[4 * k + 3] << 24);
            v[k] = *cast(float*)&w;
            if (!isFiniteF(v[k]))
                return null; // NaN/inf: undefined for cosine (and the @fastmath dots)
        }
        i += 2;
        return v;
    }
    if (eqICKeyword(kw, "VALUES"))
    {
        long n;
        if (i + 1 >= args.length || !parseLong(args[i + 1].str, n) || n <= 0
                || i + 2 + n > args.length)
            return null;
        auto v = arena.allocArray!float(cast(size_t) n);
        foreach (k; 0 .. cast(size_t) n)
        {
            double d;
            if (!parseDouble(args[i + 2 + k].str, d))
                return null;
            v[k] = cast(float) d;
            if (!isFiniteF(v[k]))
                return null; // NaN/inf (or a double past float range)
        }
        i += 2 + cast(size_t) n;
        return v;
    }
    return null;
}

private void repDimMismatch(ref ByteBuffer o, size_t got, size_t has) @nogc nothrow
{
    import core.stdc.stdio : snprintf;

    char[96] b = void;
    immutable n = snprintf(b.ptr, b.length,
            "ERR Vector dimension mismatch - got %llu but set has %llu",
            cast(ulong) got, cast(ulong) has);
    repError(o, b[0 .. n]);
}

// ---------------------------------------------------------------------------
// VADD key [REDUCE dim] (FP32 blob | VALUES n v..) element [CAS]
//      [NOQUANT | Q8 | BIN] [EF n] [SETATTR json] [M n]
// ---------------------------------------------------------------------------
public void vadd(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    // args[0] = key (name stripped by dispatch)
    if (args.length < 4)
    {
        repError(o, "ERR wrong number of arguments for 'VADD' command");
        return;
    }
    auto key = args[0].str;
    size_t i = 1;
    long reduce = 0;
    if (eqICKeyword(args[i].str, "REDUCE"))
    {
        if (i + 1 >= args.length || !parseLong(args[i + 1].str, reduce) || reduce <= 0)
        {
            repError(o, "ERR invalid vector specification");
            return;
        }
        i += 2;
    }
    auto vec = parseVector(args, i, arena);
    if (vec is null || i >= args.length)
    {
        repError(o, "ERR invalid vector specification");
        return;
    }
    auto elem = args[i++].str;
    bool haveQuant = false;
    VQuant q = VQuant.q8;
    long ef = 200, m = 16;
    bool haveAttr = false;
    const(char)[] attr;
    while (i < args.length)
    {
        auto opt = args[i].str;
        if (eqICKeyword(opt, "CAS"))
            i++; // background candidate search: same result run synchronously
        else if (eqICKeyword(opt, "NOQUANT"))
        {
            q = VQuant.f32;
            haveQuant = true;
            i++;
        }
        else if (eqICKeyword(opt, "Q8"))
        {
            q = VQuant.q8;
            haveQuant = true;
            i++;
        }
        else if (eqICKeyword(opt, "BIN"))
        {
            q = VQuant.bin;
            haveQuant = true;
            i++;
        }
        else if (eqICKeyword(opt, "F16"))
        {
            q = VQuant.f16; // dreads extension (D4): half precision rows
            haveQuant = true;
            i++;
        }
        else if (eqICKeyword(opt, "EF") && i + 1 < args.length)
        {
            if (!parseLong(args[i + 1].str, ef) || ef < 1 || ef > 1_000_000)
            {
                repError(o, "ERR invalid EF");
                return;
            }
            i += 2;
        }
        else if (eqICKeyword(opt, "M") && i + 1 < args.length)
        {
            if (!parseLong(args[i + 1].str, m) || m < 4 || m > 4096)
            {
                repError(o, "ERR invalid M");
                return;
            }
            i += 2;
        }
        else if (eqICKeyword(opt, "SETATTR") && i + 1 < args.length)
        {
            attr = args[i + 1].str;
            haveAttr = true;
            i += 2;
        }
        else
        {
            repError(o, "ERR invalid option after element");
            return;
        }
    }

    // Validate EVERYTHING against an existing set before touching the keyspace
    // (getOrCreate would materialize the key).
    bool wrong;
    auto obj = ks.lookupTyped(key, ObjType.vectorset, wrong);
    if (wrong)
    {
        repWrongTypeV(o);
        return;
    }
    if (obj !is null && obj.vset.c !is null)
    {
        auto vs = &obj.vset;
        if (reduce != 0 && vs.inDim == 0)
        {
            repError(o, "ERR cannot add projection to existing set without projection");
            return;
        }
        // REDUCE => the input is in the ORIGINAL space (projected here); without
        // it the vector is taken as already reduced (Redis: "set has <dim>")
        immutable expect = reduce != 0 ? vs.inDim : vs.dim;
        if (vec.length != expect || (reduce != 0 && reduce != vs.dim))
        {
            repDimMismatch(o, vec.length, expect);
            return;
        }
        if (haveQuant && q != vs.quant)
        {
            repError(o, "ERR asked quantization mismatch with existing vector set");
            return;
        }
    }
    else if (reduce != 0 && reduce >= cast(long) vec.length)
    {
        repError(o, "ERR invalid vector specification");
        return;
    }

    obj = ks.getOrCreate(key, ObjType.vectorset, wrong);
    auto vs = &obj.vset;
    vs.ensureReady(); // a restore that never got its VGRAPH: rebuild first
    if (vs.c is null)
    {
        immutable uint d = reduce != 0 ? cast(uint) reduce : cast(uint) vec.length;
        immutable uint inD = reduce != 0 ? cast(uint) vec.length : 0;
        // the projection seed is a pure function of the key (raft determinism)
        vs.initCore(d, inD, q, cast(ushort) m, fnv64(key), ++tVsetUid);
    }
    auto u = arena.allocArray!float(vs.dim);
    immutable nrm = vs.prepare(vec, u, reduce != 0);
    uint id;
    immutable added = vs.upsert(elem, u, nrm, id, cast(size_t) ef);
    if (haveAttr)
        vs.setAttr(id, attr);
    notifyKeyspaceEvent(NClass.generic, "vadd", key);
    repBool(o, added);
}

// ---------------------------------------------------------------------------
// VSIM key (ELE e | FP32 blob | VALUES n v..) [WITHSCORES] [WITHATTRIBS]
//      [COUNT n] [EPSILON d] [EF n] [FILTER expr] [FILTER-EF n] [TRUTH] [NOTHREAD]
// ---------------------------------------------------------------------------
/// VSIM search effort when EF is not given (the result count raises it).
private enum size_t VSIM_DEFAULT_EF = 100;

private struct Hit
{
    float score;
    uint id;
}

public void vsim(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena) @nogc nothrow @trusted
{
    if (args.length < 3)
    {
        repError(o, "ERR wrong number of arguments for 'VSIM' command");
        return;
    }
    auto key = args[0].str;
    size_t i = 1;
    const(char)[] ele;
    bool byEle = false;
    float[] vec;
    if (eqICKeyword(args[i].str, "ELE"))
    {
        ele = args[i + 1].str;
        byEle = true;
        i += 2;
    }
    else
    {
        vec = parseVector(args, i, arena);
        if (vec is null)
        {
            repError(o, "ERR invalid vector specification");
            return;
        }
    }
    bool withScores, withAttribs, truth;
    long count = 10;
    long efSearch = 0; // 0 = default
    long filterEf = 0; // 0 = default (COUNT * 100)
    double epsilon = -1;
    const(char)[] filter;
    bool haveFilter;
    while (i < args.length)
    {
        auto opt = args[i].str;
        if (eqICKeyword(opt, "WITHSCORES"))
        {
            withScores = true;
            i++;
        }
        else if (eqICKeyword(opt, "WITHATTRIBS"))
        {
            withAttribs = true;
            i++;
        }
        else if (eqICKeyword(opt, "TRUTH"))
        {
            truth = true; // exact linear scan, bypassing the graph
            i++;
        }
        else if (eqICKeyword(opt, "NOTHREAD"))
            i++; // searches run on the shard thread anyway
        else if (eqICKeyword(opt, "COUNT") && i + 1 < args.length)
        {
            if (!parseLong(args[i + 1].str, count) || count <= 0)
            {
                repError(o, "ERR invalid COUNT");
                return;
            }
            i += 2;
        }
        else if (eqICKeyword(opt, "EPSILON") && i + 1 < args.length)
        {
            if (!parseDouble(args[i + 1].str, epsilon) || epsilon < 0)
            {
                repError(o, "ERR invalid EPSILON");
                return;
            }
            i += 2;
        }
        else if (eqICKeyword(opt, "EF") && i + 1 < args.length)
        {
            if (!parseLong(args[i + 1].str, efSearch) || efSearch < 1 || efSearch > 1_000_000)
            {
                repError(o, "ERR invalid EF");
                return;
            }
            i += 2;
        }
        else if (eqICKeyword(opt, "FILTER-EF") && i + 1 < args.length)
        {
            // redis:8 refuses 0 (the docs say "0 = unlimited": wire wins, D1)
            if (!parseLong(args[i + 1].str, filterEf) || filterEf <= 0)
            {
                repError(o, "ERR invalid FILTER-EF");
                return;
            }
            i += 2;
        }
        else if (eqICKeyword(opt, "FILTER") && i + 1 < args.length)
        {
            filter = args[i + 1].str;
            haveFilter = true;
            i += 2;
        }
        else
        {
            repError(o, "ERR syntax error in VSIM command");
            return;
        }
    }
    bool wrong;
    auto obj = ks.lookupTyped(key, ObjType.vectorset, wrong);
    if (wrong)
    {
        repWrongTypeV(o);
        return;
    }
    if (obj is null || obj.vset.c is null)
    {
        repArrayHeader(o, 0);
        return;
    }
    auto vs = &obj.vset;
    vs.ensureReady();
    import dreads.vfilter : Filter, FVal, compileFilter, evalFilter;

    Filter flt;
    if (haveFilter)
    {
        size_t errAt;
        if (!compileFilter(filter, arena, flt, errAt))
        {
            import core.stdc.stdio : snprintf;

            ByteBuffer msg;
            msg.append("ERR syntax error in FILTER expression near: ");
            msg.append(filter[errAt <= filter.length ? errAt : filter.length .. $]);
            repError(o, cast(const(char)[]) msg.data);
            return;
        }
    }
    // the per-element filter test (scratch from the arena, sized by the compiler)
    struct Pred
    {
        const(Filter)* f;
        const(VectorSet)* vs;
        FVal[] stack, fields;
        bool pass(uint id) @nogc nothrow
        {
            return evalFilter(*f, vs.c.nodes[id].attr, stack, fields);
        }
    }

    Pred pred = Pred(&flt, vs, arena.allocArray!FVal(flt.maxDepth + 1),
            arena.allocArray!FVal(flt.fields.length));
    auto u = arena.allocArray!float(vs.dim);
    if (byEle)
    {
        immutable id = vs.idOf(ele);
        if (id < 0)
        {
            repError(o, "ERR element not found in set");
            return;
        }
        vs.normalizedOf(cast(uint) id, u);
    }
    else
    {
        // a reduced set accepts a query in the original space (projected) or
        // already in the reduced one
        immutable project = vs.inDim != 0 && vec.length == vs.inDim;
        if (!project && vec.length != vs.dim)
        {
            repDimMismatch(o, vec.length, vs.dim);
            return;
        }
        cast(void) vs.prepare(vec, u, project);
    }
    VQuery qy;
    qy.u = u;
    if (vs.quant == VQuant.bin)
    {
        auto bits = arena.allocArray!ulong(vs.stride / 8);
        vs.binarize(u, bits);
        qy.bits = bits;
    }

    Hit[] hits;
    size_t nh = 0;
    if (truth)
    {
        // exact scan: score every live element
        hits = arena.allocArray!Hit(vs.length);
        foreach (id; 0 .. vs.c.top)
        {
            if (!vs.c.nodes[id].live || (haveFilter && !pred.pass(cast(uint) id)))
                continue;
            immutable sc = scoreOf(vs.simQ!(VMetric.cos)(qy, cast(uint) id));
            if (epsilon >= 0 && (1.0 - sc) > epsilon)
                continue;
            hits[nh++] = Hit(sc, cast(uint) id);
        }
    }
    else
    {
        // HNSW: ef >= count (an ef below the result size could not fill it)
        size_t ef = efSearch > 0 ? cast(size_t) efSearch : VSIM_DEFAULT_EF;
        if (ef < cast(size_t) count)
            ef = cast(size_t) count;
        immutable got = haveFilter
            ? vs.annSearchFiltered(qy, ef, filterEf > 0 ? cast(size_t) filterEf
                    : cast(size_t) count * 100, pred)
            : vs.annSearch(qy, ef);
        auto cands = VectorSet.lastResults(got);
        hits = arena.allocArray!Hit(got);
        foreach (cnd; cands)
        {
            immutable sc = scoreOf(cnd.s);
            if (epsilon >= 0 && (1.0 - sc) > epsilon)
                continue;
            hits[nh++] = Hit(sc, cnd.id);
        }
    }
    import std.algorithm.sorting : sort;

    sort!((a, b) => a.score > b.score || (a.score == b.score && a.id < b.id))(hits[0 .. nh]);
    immutable size_t n = nh < count ? nh : cast(size_t) count;

    if (!withScores && !withAttribs)
    {
        repArrayHeader(o, n);
        foreach (h; hits[0 .. n])
            repBulk(o, vs.c.nodes[h.id].name);
        return;
    }
    if (gRespProto >= 3)
        repMapHeader(o, n);
    else
        repArrayHeader(o, n * (1 + (withScores ? 1 : 0) + (withAttribs ? 1 : 0)));
    foreach (h; hits[0 .. n])
    {
        const nd = &vs.c.nodes[h.id];
        repBulk(o, nd.name);
        if (gRespProto >= 3 && withScores && withAttribs)
            repArrayHeader(o, 2);
        if (withScores)
            repVDouble(o, cast(double) h.score);
        if (withAttribs)
        {
            if (nd.attr.length)
                repBulk(o, nd.attr);
            else
                repNullBulk(o);
        }
    }
}

// ---------------------------------------------------------------------------
// small readers / writers
// ---------------------------------------------------------------------------
private VectorSet* openRO(ref Keyspace ks, scope const(char)[] key, ref ByteBuffer o, out bool done) @nogc nothrow
{
    bool wrong;
    auto obj = ks.lookupTyped(key, ObjType.vectorset, wrong);
    if (wrong)
    {
        repWrongTypeV(o);
        done = true;
        return null;
    }
    if (obj is null || obj.vset.c is null)
        return null;
    obj.vset.ensureReady();
    return &obj.vset;
}

public void vrem(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    bool wrong;
    auto key = args[0].str;
    auto obj = ks.lookupTyped(key, ObjType.vectorset, wrong);
    if (wrong)
    {
        repWrongTypeV(o);
        return;
    }
    if (obj !is null)
        obj.vset.ensureReady();
    if (obj is null || obj.vset.c is null || !obj.vset.remove(args[1].str))
    {
        repBool(o, false);
        return;
    }
    notifyKeyspaceEvent(NClass.generic, "vrem", key);
    ks.delIfEmpty(key, obj); // the last VREM deletes the key (Redis does)
    repBool(o, true);
}

public void vcard(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    bool done;
    auto vs = openRO(ks, args[0].str, o, done);
    if (done)
        return;
    repInt(o, vs is null ? 0 : cast(long) vs.length);
}

public void vdim(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    bool done;
    auto vs = openRO(ks, args[0].str, o, done);
    if (done)
        return;
    if (vs is null)
    {
        repError(o, "ERR key does not exist");
        return;
    }
    repInt(o, vs.dim);
}

public void vismember(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    bool done;
    auto vs = openRO(ks, args[0].str, o, done);
    if (done)
        return;
    repBool(o, vs !is null && vs.contains(args[1].str));
}

public void vemb(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena) @nogc nothrow @trusted
{
    immutable raw = args.length == 3 && eqICKeyword(args[2].str, "RAW");
    if (args.length > 3 || (args.length == 3 && !raw))
    {
        repError(o, "ERR syntax error");
        return;
    }
    bool done;
    auto vs = openRO(ks, args[0].str, o, done);
    if (done)
        return;
    immutable id = vs is null ? -1 : vs.idOf(args[1].str);
    if (id < 0)
    {
        repNullArray(o);
        return;
    }
    const nd = &vs.node(cast(uint) id);
    if (raw)
    {
        immutable q8 = vs.quant == VQuant.q8;
        repArrayHeader(o, q8 ? 4 : 3);
        repSimple(o, quantName(vs.quant));
        repBulk(o, cast(const(char)[]) vs.row(cast(uint) id));
        repVDoubleSimple(o, nd.norm);
        if (q8)
            repVDoubleSimple(o, nd.range);
        return;
    }
    auto v = arena.allocArray!float(vs.dim);
    vs.decode(cast(uint) id, v);
    repArrayHeader(o, vs.dim);
    foreach (x; v)
        repVDouble(o, cast(double) x);
}

public void vinfo(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    bool done;
    auto vs = openRO(ks, args[0].str, o, done);
    if (done)
        return;
    if (vs is null)
    {
        repNullArray(o);
        return;
    }
    repMapHeader(o, 9);
    repSimple(o, "quant-type");
    repSimple(o, quantName(vs.quant));
    repSimple(o, "hnsw-m");
    repInt(o, vs.c.m);
    repSimple(o, "vector-dim");
    repInt(o, vs.dim);
    repSimple(o, "projection-input-dim");
    repInt(o, vs.inDim);
    repSimple(o, "size");
    repInt(o, cast(long) vs.length);
    repSimple(o, "max-level");
    repInt(o, vs.graphMaxLevel);
    repSimple(o, "attributes-count");
    repInt(o, vs.c.nattrs);
    repSimple(o, "vset-uid");
    repInt(o, cast(long) vs.c.uid);
    repSimple(o, "hnsw-max-node-uid");
    repInt(o, cast(long) vs.c.nodeUid);
}

public void vlinks(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    if (args.length > 3 || (args.length == 3 && !eqICKeyword(args[2].str, "WITHSCORES")))
    {
        repError(o, "ERR syntax error");
        return;
    }
    bool done;
    auto vs = openRO(ks, args[0].str, o, done);
    if (done)
        return;
    immutable id = vs is null ? -1 : vs.idOf(args[1].str);
    if (id < 0)
    {
        repNullBulk(o);
        return;
    }
    immutable withScores = args.length == 3;
    immutable uint lvl = vs.node(cast(uint) id).level;
    // layers TOP-DOWN (redis:8 lists the highest layer first)
    repArrayHeader(o, lvl + 1);
    for (int l = cast(int) lvl; l >= 0; l--)
    {
        auto nbs = vs.links(cast(uint) id, cast(uint) l);
        if (withScores && gRespProto >= 3)
            repMapHeader(o, nbs.length);
        else
            repArrayHeader(o, withScores ? nbs.length * 2 : nbs.length);
        foreach (nb; nbs)
        {
            repBulk(o, vs.node(nb).name);
            if (withScores)
                repVDouble(o, cast(double) scoreOf(vs.simN!(VMetric.cos)(cast(uint) id, nb)));
        }
    }
}

public void vrandmember(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    import dreads.rand : randBelow;

    if (args.length > 2)
    {
        repError(o, "ERR syntax error");
        return;
    }
    long cnt = 0;
    immutable withCount = args.length == 2;
    if (withCount && !parseLong(args[1].str, cnt))
    {
        repError(o, "ERR value is not an integer or out of range");
        return;
    }
    bool done;
    auto vs = openRO(ks, args[0].str, o, done);
    if (done)
        return;
    if (vs is null)
    {
        if (withCount)
            repArrayHeader(o, 0);
        else
            repNullBulk(o);
        return;
    }
    // a random LIVE id: rejection-sample the [0, top) range (live density is
    // high — ids are recycled), with a linear fallback so it always terminates
    uint pick() @nogc nothrow
    {
        foreach (_; 0 .. 64)
        {
            immutable id = cast(uint) randBelow(vs.c.top);
            if (vs.c.nodes[id].live)
                return id;
        }
        immutable start = cast(uint) randBelow(vs.c.top);
        foreach (k; 0 .. vs.c.top)
        {
            immutable id = (start + k) % vs.c.top;
            if (vs.c.nodes[id].live)
                return id;
        }
        return 0;
    }

    if (!withCount)
    {
        repBulk(o, vs.c.nodes[pick()].name);
        return;
    }
    if (cnt < 0)
    {
        // negative count: that many, duplicates allowed
        immutable n = cast(size_t)(-cnt);
        repArrayHeader(o, n);
        foreach (_; 0 .. n)
            repBulk(o, vs.c.nodes[pick()].name);
        return;
    }
    immutable size_t want = cast(size_t) cnt;
    if (want >= vs.length)
    {
        // the whole set
        repArrayHeader(o, vs.length);
        foreach (id; 0 .. vs.c.top)
            if (vs.c.nodes[id].live)
                repBulk(o, vs.c.nodes[id].name);
        return;
    }
    // distinct sample without replacement: partial Fisher–Yates over live ids
    import core.stdc.stdlib : malloc, free;

    auto ids = cast(uint*) malloc(vs.length * uint.sizeof);
    if (ids is null)
    {
        repError(o, "ERR out of memory");
        return;
    }
    scope (exit)
        free(ids);
    size_t k = 0;
    foreach (id; 0 .. vs.c.top)
        if (vs.c.nodes[id].live)
            ids[k++] = cast(uint) id;
    repArrayHeader(o, want);
    foreach (j; 0 .. want)
    {
        immutable r = j + randBelow(k - j);
        immutable t = ids[j];
        ids[j] = ids[r];
        ids[r] = t;
        repBulk(o, vs.c.nodes[ids[j]].name);
    }
}

private struct LexB
{
    bool inf; // '-' (start) / '+' (end)
    bool excl;
    const(char)[] v;
}

private bool parseLexB(scope const(char)[] s, bool isStart, out LexB b) @nogc nothrow
{
    if ((isStart && s == "-") || (!isStart && s == "+"))
    {
        b.inf = true;
        return true;
    }
    if (s.length >= 1 && (s[0] == '[' || s[0] == '('))
    {
        b.excl = s[0] == '(';
        b.v = s[1 .. $];
        return true;
    }
    return false;
}

private int cmpBytes(scope const(char)[] a, scope const(char)[] b) @nogc nothrow pure @trusted
{
    import core.stdc.string : memcmp;

    immutable n = a.length < b.length ? a.length : b.length;
    immutable r = n ? memcmp(a.ptr, b.ptr, n) : 0;
    if (r != 0)
        return r;
    return a.length < b.length ? -1 : (a.length > b.length ? 1 : 0);
}

public void vrange(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena) @nogc nothrow @trusted
{
    if (args.length > 4)
    {
        repError(o, "ERR syntax error");
        return;
    }
    LexB lo, hi;
    if (!parseLexB(args[1].str, true, lo))
    {
        repError(o, "ERR invalid start range format");
        return;
    }
    if (!parseLexB(args[2].str, false, hi))
    {
        repError(o, "ERR invalid end range format");
        return;
    }
    long cnt = -1;
    if (args.length == 4 && !parseLong(args[3].str, cnt))
    {
        repError(o, "ERR value is not an integer or out of range");
        return;
    }
    bool done;
    auto vs = openRO(ks, args[0].str, o, done);
    if (done)
        return;
    if (vs is null || cnt == 0)
    {
        repArrayHeader(o, 0);
        return;
    }
    // the lazily-maintained name index: binary-search the start, walk M
    auto ids = vs.sortedIds();
    const nodes = vs.c.nodes;
    size_t lo_ = 0, hi_ = ids.length;
    if (!lo.inf)
        while (lo_ < hi_)
        {
            immutable mid = (lo_ + hi_) / 2;
            immutable r = cmpBytes(nodes[ids[mid]].name, lo.v);
            if (lo.excl ? r <= 0 : r < 0)
                lo_ = mid + 1;
            else
                hi_ = mid;
        }
    immutable size_t from = lo_;
    size_t to = from;
    while (to < ids.length && (hi.inf || (hi.excl ? cmpBytes(nodes[ids[to]].name, hi.v) < 0
            : cmpBytes(nodes[ids[to]].name, hi.v) <= 0)))
    {
        if (cnt > 0 && to - from >= cast(size_t) cnt)
            break;
        to++;
    }
    repArrayHeader(o, to - from);
    foreach (id; ids[from .. to])
        repBulk(o, nodes[id].name);
}

public void vsetattr(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    bool wrong;
    auto key = args[0].str;
    auto obj = ks.lookupTyped(key, ObjType.vectorset, wrong);
    if (wrong)
    {
        repWrongTypeV(o);
        return;
    }
    immutable id = (obj is null || obj.vset.c is null) ? -1 : obj.vset.idOf(args[1].str);
    if (id < 0)
    {
        repBool(o, false);
        return;
    }
    // stored as given, without validation (docs); "" clears
    obj.vset.setAttr(cast(uint) id, args[2].str);
    notifyKeyspaceEvent(NClass.generic, "vsetattr", key);
    repBool(o, true);
}

public void vgetattr(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    bool done;
    auto vs = openRO(ks, args[0].str, o, done);
    if (done)
        return;
    immutable id = vs is null ? -1 : vs.idOf(args[1].str);
    if (id < 0 || vs.node(cast(uint) id).attr.length == 0)
    {
        repNullBulk(o);
        return;
    }
    repBulk(o, vs.node(cast(uint) id).attr);
}

// ---------------------------------------------------------------------------
// dreads-internal EXACT restore, emitted by the AOF rewrite / raft snapshot
// (aof.d dumpKey) — re-running VADD is not exact (q8 re-quantization shifts the
// range/norm; a REDUCE matrix is seeded per set). Not part of the Redis wire.
//
//   DREADS.VINIT key <int8|f32|bin> dim inDim m projSeed
//   DREADS.VADDRAW key element <raw row> norm range [attributes]
// ---------------------------------------------------------------------------
private bool parseQuantName(scope const(char)[] s, out VQuant q) @nogc nothrow
{
    if (s == "int8")
        q = VQuant.q8;
    else if (s == "f32")
        q = VQuant.f32;
    else if (s == "bin")
        q = VQuant.bin;
    else if (s == "f16")
        q = VQuant.f16;
    else
        return false;
    return true;
}

public void vinitRaw(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    VQuant q;
    long dim, inDim, m, seed;
    if (args.length != 6 || !parseQuantName(args[1].str, q) || !parseLong(args[2].str, dim)
            || !parseLong(args[3].str, inDim) || !parseLong(args[4].str, m)
            || !parseLong(args[5].str, seed) || dim <= 0 || inDim < 0 || m < 4 || m > 4096)
    {
        repError(o, "ERR syntax error");
        return;
    }
    if (ks.lookup(args[0].str) !is null)
    {
        repError(o, "ERR target key exists");
        return;
    }
    bool wrong;
    auto obj = ks.getOrCreate(args[0].str, ObjType.vectorset, wrong);
    obj.vset.initCore(cast(uint) dim, cast(uint) inDim, q, cast(ushort) m, cast(ulong) seed, ++tVsetUid);
    repSimple(o, "OK");
}

public void vaddRaw(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    double nrm, rng;
    if ((args.length != 5 && args.length != 6) || !parseDouble(args[3].str, nrm)
            || !parseDouble(args[4].str, rng))
    {
        repError(o, "ERR syntax error");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.vectorset, wrong);
    if (wrong)
    {
        repWrongTypeV(o);
        return;
    }
    if (obj is null || obj.vset.c is null
            || !obj.vset.insertRaw(args[1].str, cast(const(ubyte)[]) args[2].str,
                cast(float) nrm, cast(float) rng))
    {
        repError(o, "ERR invalid raw vector");
        return;
    }
    if (args.length == 6)
        obj.vset.setAttr(cast(uint) obj.vset.idOf(args[1].str), args[5].str);
    repSimple(o, "OK");
}

// ---------------------------------------------------------------------------
// dreads-internal NATIVE restore (D3): the graph itself, not a re-insertion.
//   DREADS.VINIT2 key <int8|f32|bin> dim inDim m projSeed top nodeUid <free ids>
//   DREADS.VNODE  key id level element <raw row> norm range <attrs|""> <links>
//   DREADS.VGRAPH key ep maxLevel hasEp
// Untrusted until VGRAPH validates (vectorset.d finishRestore).
// ---------------------------------------------------------------------------
public void vinit2Raw(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    VQuant q;
    long dim, inDim, m, seed, top, nodeUid;
    if (args.length != 9 || !parseQuantName(args[1].str, q) || !parseLong(args[2].str, dim)
            || !parseLong(args[3].str, inDim) || !parseLong(args[4].str, m)
            || !parseLong(args[5].str, seed) || !parseLong(args[6].str, top)
            || !parseLong(args[7].str, nodeUid) || dim <= 0 || dim > 1_000_000 || inDim < 0
            || inDim > 1_000_000 || m < 4 || m > 4096 || top < 0)
    {
        repError(o, "ERR syntax error");
        return;
    }
    if (ks.lookup(args[0].str) !is null)
    {
        repError(o, "ERR target key exists");
        return;
    }
    bool wrong;
    auto obj = ks.getOrCreate(args[0].str, ObjType.vectorset, wrong);
    obj.vset.initCore(cast(uint) dim, cast(uint) inDim, q, cast(ushort) m, cast(ulong) seed, ++tVsetUid);
    if (!obj.vset.beginRestore(cast(uint) top, cast(ulong) nodeUid, cast(const(ubyte)[]) args[8].str))
    {
        ks.del(args[0].str);
        repError(o, "ERR invalid vector set restore header");
        return;
    }
    repSimple(o, "OK");
}

public void vnodeRaw(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    long id, level;
    double nrm, rng;
    if (args.length != 9 || !parseLong(args[1].str, id) || !parseLong(args[2].str, level)
            || !parseDouble(args[5].str, nrm) || !parseDouble(args[6].str, rng) || id < 0
            || level < 0 || id > uint.max)
    {
        repError(o, "ERR syntax error");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.vectorset, wrong);
    if (wrong)
    {
        repWrongTypeV(o);
        return;
    }
    if (obj is null || obj.vset.c is null || !obj.vset.restoreNode(cast(uint) id,
            cast(uint) level, args[3].str, cast(const(ubyte)[]) args[4].str, cast(float) nrm,
            cast(float) rng, args[7].str, cast(const(ubyte)[]) args[8].str))
    {
        repError(o, "ERR invalid raw vector node");
        return;
    }
    repSimple(o, "OK");
}

public void vgraphRaw(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    long ep, maxLevel, hasEp;
    if (args.length != 4 || !parseLong(args[1].str, ep) || !parseLong(args[2].str, maxLevel)
            || !parseLong(args[3].str, hasEp) || ep < 0 || ep > uint.max || maxLevel < 0
            || maxLevel > uint.max)
    {
        repError(o, "ERR syntax error");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.vectorset, wrong);
    if (wrong)
    {
        repWrongTypeV(o);
        return;
    }
    if (obj is null || obj.vset.c is null || !obj.vset.c.restoring)
    {
        repError(o, "ERR no vector set restore in progress");
        return;
    }
    // hasEp=0 with live nodes (or any inconsistency) => rebuilt, never trusted
    obj.vset.finishRestore(hasEp != 0, cast(uint) ep, cast(uint) maxLevel);
    if (obj.vset.length == 0)
        ks.delIfEmpty(args[0].str, obj);
    repSimple(o, "OK");
}
