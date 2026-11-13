module dreads.ftjson;

// FT.CREATE ON JSON (F6): a schema field's values in a RedisJSON document.
// Every field identifier is a JSONPath; its matches become the field's values
// under redis:8's rules (black box, FT-PLAN.md "F6"):
//
// - TEXT / TAG / GEO: strings (an array of strings / nulls flattens; TAG also
//   takes booleans as "true"/"false"); null skips;
// - NUMERIC: numbers (an array of numbers / nulls flattens); null skips;
// - VECTOR: an array of numbers of the field's dimension (`$.v[*]` = several);
// - anything else fails the whole document with redis:8's message.

import core.stdc.stdio : snprintf;
import dreads.json;
import dreads.jpath;
import dreads.mem : Arena, ByteBuffer;

/// The values of one field in one document.
struct JFV
{
    const(char)[][] strs;
    double[] nums;
    const(ubyte)[][] blobs; // vectors, already in the field's binary type
    size_t ns, nn, nb;
    bool present; // the path matched something (not only nulls)

    void putS(const(char)[] s, ref Arena ar) @nogc nothrow @trusted
    {
        if (ns == strs.length)
        {
            immutable nc = strs.length ? strs.length * 2 : 4;
            auto nv = (cast(const(char)[]*) ar.alloc((const(char)[]).sizeof * nc, (const(char)[]).alignof))[0 .. nc];
            nv[0 .. ns] = strs[0 .. ns];
            strs = nv;
        }
        strs[ns++] = s;
    }

    void putN(double d, ref Arena ar) @nogc nothrow @trusted
    {
        if (nn == nums.length)
        {
            immutable nc = nums.length ? nums.length * 2 : 4;
            auto nv = (cast(double*) ar.alloc(double.sizeof * nc, double.alignof))[0 .. nc];
            nv[0 .. nn] = nums[0 .. nn];
            nums = nv;
        }
        nums[nn++] = d;
    }

    void putB(const(ubyte)[] b, ref Arena ar) @nogc nothrow @trusted
    {
        if (nb == blobs.length)
        {
            immutable nc = blobs.length ? blobs.length * 2 : 2;
            auto nv = (cast(const(ubyte)[]*) ar.alloc((const(ubyte)[]).sizeof * nc, (const(ubyte)[]).alignof))[0 .. nc];
            nv[0 .. nb] = blobs[0 .. nb];
            blobs = nv;
        }
        blobs[nb++] = b;
    }
}

enum JFT : ubyte
{
    text,
    tag,
    numeric,
    geo,
    vector,
    geoshape,
}

private enum E_NUMTYPE = "SEARCH_JSON_TYPE_INVALID Invalid JSON type: Numeric type can represent only NUMERIC field";
private enum E_OBJTYPE = "SEARCH_JSON_TYPE_INVALID Invalid JSON type: Object type can represent only GEOMETRY fields";
private enum E_STRTYPE = "SEARCH_JSON_TYPE_INVALID Invalid JSON type: String type can represent only TEXT, TAG, GEO or GEOMETRY field";
private enum E_BOOLTYPE = "SEARCH_JSON_TYPE_INVALID Invalid JSON type: Boolean type can be represent only TAG field";
private enum E_ARRTYPE = "SEARCH_JSON_TYPE_INVALID Invalid JSON type: Array type can represent only TEXT, TAG, NUMERIC, VECTOR or GEOMETRY fields";
private enum E_TEXTARR = "SEARCH_VALUE_BAD TEXT/TAG fields can only contain strings or nulls";
private enum E_NUMARR = "SEARCH_VALUE_BAD NUMERIC fields can only contain numeric or nulls";

/// Vector layout of a VECTOR field (the caller's VecDef, flattened).
struct JVec
{
    uint dim;
    ubyte vtype; // 0 FLOAT32, 1 FLOAT64, 2 FLOAT16, 3 BFLOAT16, 4 INT8, 5 UINT8 (ftindex.VType order)
}

/// Gather `path`'s values for a field of type `t` in `root`. false + msg on a
/// value redis:8 refuses (the document stays out of the index).
bool jsonFieldValues(JFT t, scope const(char)[] path, JVec vec, JNode* root, ref Arena ar,
        ref JFV o, ref char[160] mb, out const(char)[] msg, bool sortable = false) @nogc nothrow @trusted
{
    JPath jp;
    PErr pe;
    PathLits lits;
    if (!parsePath(path, ar, jp, pe, lits))
        return true; // (an unusable path matches nothing)
    scope (exit)
        freeLits(lits);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    evalPath(jp, root, rs);
    if (sortable && rs.n && rs.v[0].node.k == JK.arr && rs.v[0].node.n == 0)
    {
        // a SORTABLE field keeps its first value: an empty array has none
        msg = "SEARCH_GENERIC Failed to get value from iterator";
        return false;
    }
    foreach (ref r; rs.list)
    {
        auto v = r.node;
        final switch (t)
        {
        case JFT.text, JFT.tag, JFT.geo, JFT.geoshape:
            final switch (v.k)
            {
            case JK.nul:
                break;
            case JK.str:
                o.putS(v.s, ar);
                o.present = true;
                break;
            case JK.boolean:
                if (t != JFT.tag)
                {
                    msg = E_BOOLTYPE;
                    return false;
                }
                o.putS(v.b ? "true" : "false", ar);
                o.present = true;
                break;
            case JK.i64, JK.u64, JK.f64:
                msg = E_NUMTYPE;
                return false;
            case JK.obj:
                msg = E_OBJTYPE;
                return false;
            case JK.arr:
                foreach (c; v.list)
                {
                    if (c.k == JK.nul)
                        continue;
                    if (c.k != JK.str)
                    {
                        msg = E_TEXTARR;
                        return false;
                    }
                    o.putS(c.s, ar);
                    o.present = true;
                }
                break;
            }
            break;
        case JFT.numeric:
            final switch (v.k)
            {
            case JK.nul:
                break;
            case JK.i64, JK.u64, JK.f64:
                o.putN(v.num, ar);
                o.present = true;
                break;
            case JK.str:
                msg = E_STRTYPE;
                return false;
            case JK.boolean:
                msg = E_BOOLTYPE;
                return false;
            case JK.obj:
                msg = E_OBJTYPE;
                return false;
            case JK.arr:
                foreach (c; v.list)
                {
                    if (c.k == JK.nul)
                        continue;
                    if (!c.isNum)
                    {
                        msg = E_NUMARR;
                        return false;
                    }
                    o.putN(c.num, ar);
                    o.present = true;
                }
                break;
            }
            break;
        case JFT.vector:
            final switch (v.k)
            {
            case JK.nul:
                break;
            case JK.str:
                msg = E_STRTYPE;
                return false;
            case JK.boolean:
                msg = E_BOOLTYPE;
                return false;
            case JK.i64, JK.u64, JK.f64:
                msg = E_NUMTYPE;
                return false;
            case JK.obj:
                msg = E_OBJTYPE;
                return false;
            case JK.arr:
                {
                    foreach (j, c; v.list)
                        if (!c.isNum)
                        {
                            if (c.k == JK.arr)
                            {
                                msg = "Success (not an error)"; // (redis:8's text, verbatim)
                                return false;
                            }
                            immutable k = snprintf(mb.ptr, mb.length,
                                    "SEARCH_GENERIC Invalid vector element at index %zu", j);
                            msg = mb[0 .. k];
                            return false;
                        }
                    if (v.n != vec.dim)
                    {
                        immutable k = snprintf(mb.ptr, mb.length,
                                "SEARCH_VECTOR_LEN_BAD Invalid vector length. Expected %u, got %u",
                                vec.dim, v.n);
                        msg = mb[0 .. k];
                        return false;
                    }
                    o.putB(vecBlob(v, vec, ar), ar);
                    o.present = true;
                    break;
                }
            }
            break;
        }
    }
    return true;
}

/// The array of numbers `v` in the field's binary vector type.
private const(ubyte)[] vecBlob(const(JNode)* v, JVec vec, ref Arena ar) @nogc nothrow @trusted
{
    static immutable size_t[6] esz = [4, 8, 2, 2, 1, 1];
    immutable sz = esz[vec.vtype];
    auto b = cast(ubyte*) ar.alloc(sz * v.n + 1, 8);
    foreach (j, c; v.list)
    {
        immutable d = c.num;
        final switch (vec.vtype)
        {
        case 0:
            *cast(float*)(b + 4 * j) = cast(float) d;
            break;
        case 1:
            *cast(double*)(b + 8 * j) = d;
            break;
        case 2:
            *cast(ushort*)(b + 2 * j) = toHalf(cast(float) d);
            break;
        case 3:
            {
                // bfloat16: the float's top half, rounded to nearest even
                immutable f = cast(float) d;
                uint u = *cast(uint*)&f;
                u += 0x7FFF + ((u >> 16) & 1);
                *cast(ushort*)(b + 2 * j) = cast(ushort)(u >> 16);
                break;
            }
        case 4:
            *cast(byte*)(b + j) = cast(byte) cast(long) d;
            break;
        case 5:
            *cast(ubyte*)(b + j) = cast(ubyte) cast(long) d;
            break;
        }
    }
    return b[0 .. sz * v.n];
}

private ushort toHalf(float f) @nogc nothrow @trusted
{
    immutable d = halfRound(f);
    if (d == 0)
        return f < 0 || (f == 0 && 1 / f < 0) ? 0x8000 : 0;
    import core.stdc.math : frexp, ldexp, fabs;

    immutable a = fabs(d);
    ushort sign = d < 0 ? 0x8000 : 0;
    if (a >= 65520)
        return cast(ushort)(sign | 0x7C00);
    int e;
    immutable m = frexp(a, &e); // a = m 2^e, m in [0.5,1)
    if (e - 1 < -14)
    {
        // subnormal: a / 2^-24
        return cast(ushort)(sign | cast(ushort)(a / ldexp(1.0, -24)));
    }
    immutable exp = cast(uint)(e - 1 + 15);
    immutable frac = cast(uint)((m * 2 - 1) * 1024 + 0.5);
    return cast(ushort)(sign | (exp << 10) | (frac & 0x3FF));
}

/// The text redis:8 shows for one JSON value in a reply (a string raw, the
/// rest as JSON).
const(char)[] valueText(const(JNode)* v, ref Arena ar) @nogc nothrow @trusted
{
    if (v.k == JK.str)
        return v.s;
    ByteBuffer b;
    serializePlain(b, v);
    auto t = ar.dupString(cast(const(char)[]) b.data);
    b.release();
    return t;
}

/// RETURN / LOAD of `path` in `root`: dialect 3 = a JSON array of every
/// match; else the first match's text (isNull: that match is null, which
/// redis:8 shows as a nil). found=false: no match.
const(char)[] jsonReturnText(scope const(char)[] path, JNode* root, int dialect, ref Arena ar,
        out bool found) @nogc nothrow @trusted
{
    bool isNull;
    return jsonReturnText(path, root, dialect, ar, found, isNull);
}

/// ditto
const(char)[] jsonReturnText(scope const(char)[] path, JNode* root, int dialect, ref Arena ar,
        out bool found, out bool isNull) @nogc nothrow @trusted
{
    JPath jp;
    PErr pe;
    PathLits lits;
    if (!parsePath(path, ar, jp, pe, lits))
        return null;
    scope (exit)
        freeLits(lits);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    evalPath(jp, root, rs);
    if (rs.n == 0)
        return null;
    found = true;
    if (dialect >= 3)
    {
        ByteBuffer b;
        b.appendByte('[');
        foreach (j, ref r; rs.list)
        {
            if (j)
                b.appendByte(',');
            serializePlain(b, r.node);
        }
        b.appendByte(']');
        auto t = ar.dupString(cast(const(char)[]) b.data);
        b.release();
        return t;
    }
    if (rs.v[0].node.k == JK.nul)
    {
        isNull = true;
        return null;
    }
    return valueText(rs.v[0].node, ar);
}

/// The whole document as FT.SEARCH returns it under "$" (dialect 3: wrapped
/// in an array).
const(char)[] jsonDocText(JNode* root, int dialect, ref Arena ar) @nogc nothrow @trusted
{
    ByteBuffer b;
    if (dialect >= 3)
        b.appendByte('[');
    serializePlain(b, root);
    if (dialect >= 3)
        b.appendByte(']');
    auto t = ar.dupString(cast(const(char)[]) b.data);
    b.release();
    return t;
}

/// A JSON document's sortable value of a field, as redis:8 keeps it (black
/// box): the first match; an array keeps its first element and orders apart
/// (before every plain string, by that element).
struct JSortV
{
    /// 0 none (no match / null), 1 number, 2 string, 3 array led by the
    /// string `s`, 4 array led by a null (a nil that orders first), 5 NUMERIC
    /// array not led by a number (a nil that a number cannot be compared to)
    ubyte kind;
    bool arr; // the value is an array's first element
    bool nul; // kind 0: the match is a null (not missing)
    double num = 0;
    const(char)[] s;
}

/// ditto
JSortV jsonSortVal(JFT t, scope const(char)[] path, JNode* root, ref Arena ar) @nogc nothrow @trusted
{
    JSortV r;
    JPath jp;
    PErr pe;
    PathLits lits;
    if (!parsePath(path, ar, jp, pe, lits))
        return r;
    scope (exit)
        freeLits(lits);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    evalPath(jp, root, rs);
    if (rs.n == 0)
        return r;
    auto v = rs.v[0].node;
    if (v.k == JK.nul)
    {
        r.nul = true;
        return r;
    }
    if (v.k == JK.arr)
    {
        if (v.n == 0)
            return r;
        r.arr = true;
        auto c = v.list[0];
        if (t == JFT.numeric)
        {
            if (c.isNum)
            {
                r.kind = 1;
                r.num = c.num;
            }
            else
                r.kind = 5;
            return r;
        }
        if (c.k == JK.nul)
        {
            r.kind = 4;
            return r;
        }
        r.kind = 3;
        r.s = valueText(c, ar);
        return r;
    }
    if (t == JFT.numeric && v.isNum)
    {
        r.kind = 1;
        r.num = v.num;
        return r;
    }
    r.kind = 2;
    r.s = valueText(v, ar);
    return r;
}

/// The first value of `path` (an array match: its first element) as text —
/// what SORTBY orders an ON JSON document by.
const(char)[] jsonFirstText(scope const(char)[] path, JNode* root, ref Arena ar, out bool found) @nogc nothrow @trusted
{
    JPath jp;
    PErr pe;
    PathLits lits;
    if (!parsePath(path, ar, jp, pe, lits))
        return null;
    scope (exit)
        freeLits(lits);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    evalPath(jp, root, rs);
    foreach (ref r; rs.list)
    {
        auto v = r.node;
        if (v.k == JK.nul)
            continue;
        if (v.k == JK.arr)
        {
            foreach (c; v.list)
                if (c.k != JK.nul)
                {
                    found = true;
                    return valueText(c, ar);
                }
            continue;
        }
        found = true;
        return valueText(v, ar);
    }
    return null;
}
