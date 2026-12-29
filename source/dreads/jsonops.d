module dreads.jsonops;

// RedisJSON commands (F6): the 25 JSON.* verbs over dreads.json values and
// dreads.jpath paths. Replies, error texts and their codes follow redis:8 as
// a black box (FT-PLAN.md "F6"). A JSONPath (`$...`) answers per match (an
// array, nil where the match has the wrong type); a legacy path answers for
// its first match (writes apply to every match and answer with the last).

import core.stdc.stdio : snprintf;
import dreads.commands : eqICKeyword, parseLong, parseDouble;
import dreads.json;
import dreads.jpath;
import dreads.mem : written, Arena, ByteBuffer;
import dreads.notify : notifyKeyspaceEvent, NClass;
import dreads.obj : Keyspace, ObjType, RObj;
import dreads.resp;

private bool r3() @nogc nothrow @trusted
{
    return gRespProto >= 3;
}

private void arity(ref ByteBuffer o, string cmd) @nogc nothrow
{
    o.append("-ERR wrong number of arguments for '");
    o.append(cmd);
    o.append("' command\r\n");
}

/// A double reply (RESP3 double, RESP2 bulk), redis:8's double format.
private void repDbl(ref ByteBuffer o, double d) @nogc nothrow
{
    import dreads.dtoa : fmtRedisDouble;

    char[48] b = void;
    auto t = fmtRedisDouble(b, d);
    if (r3())
    {
        o.appendByte(',');
        o.append(t);
        o.append("\r\n");
    }
    else
        repBulk(o, t);
}

private void repText(ref ByteBuffer o, const(JNode)* v, ref const JFmt f, FP fp = FP.none) @nogc nothrow
{
    ByteBuffer b;
    scope (exit)
        b.release();
    serialize(b, v, f, 0, fp);
    repBulk(o, cast(const(char)[]) b.data);
}

private enum E_NOKEY = "ERR could not perform this operation on a key that doesn't exist";
private enum E_NOPATH = "ERR Path does not exist";
private enum E_WRONGREDIS = "Existing key has wrong Redis type";
private enum E_ROOT = "ERR new objects must be created at the root";

/// The document at `key` (null: missing). err: a wrong type was replied.
private RObj* docObj(ref Keyspace ks, scope const(char)[] key, ref ByteBuffer o, out bool err) @nogc nothrow
{
    bool wrong;
    auto obj = ks.lookupTyped(key, ObjType.json, wrong);
    if (wrong)
    {
        repError(o, E_WRONGREDIS);
        err = true;
        return null;
    }
    return obj;
}

/// A parsed path for one command (its literals freed at scope exit).
private struct PathArg
{
    JPath jp;
    PathLits lits;

    ~this() @nogc nothrow
    {
        freeLits(lits);
    }
}

private bool parseArg(scope const(char)[] text, ref Arena ar, ref ByteBuffer o, ref PathArg pa,
        bool computedOk = false) @nogc nothrow
{
    PErr e;
    if (!parsePath(text, ar, pa.jp, e, pa.lits))
    {
        repError(o, e.text());
        return false;
    }
    if (pa.jp.computed && !computedOk)
    {
        repError(o, "ERR computed/projection expressions are only supported by JSON.GET/JSON.MGET/JSON.RESP");
        return false;
    }
    return true;
}

private bool isRootPath(ref const JPath jp) @nogc nothrow
{
    return jp.sels.length == 0;
}

/// Nodes detached by a write, freed when the command is done (a later match
/// may still point into them).
private struct Garbage
{
    JNode*[64] small;
    JNode** extra;
    size_t n, cap;

    void put(JNode* v) @nogc nothrow @trusted
    {
        import core.stdc.stdlib : realloc;

        if (n < small.length)
        {
            small[n++] = v;
            return;
        }
        immutable k = n - small.length;
        if (k == cap)
        {
            cap = cap ? cap * 2 : 64;
            extra = cast(JNode**) realloc(extra, cap * (JNode*).sizeof);
        }
        extra[k] = v;
        n++;
    }

    ~this() @nogc nothrow @trusted
    {
        import core.stdc.stdlib : free;

        foreach (j; 0 .. n)
            jfree(j < small.length ? small[j] : extra[j - small.length]);
        free(extra);
    }
}

/// redis:8 keeps an array of numbers all of one kind (integers, or doubles)
/// in a compact form: its elements cannot be cleared or merged into.
private bool compactArray(const(JNode)* a) @nogc nothrow
{
    return a !is null && a.k == JK.arr && a.compact;
}

/// One step of a concrete path: an object key or an array index.
private struct Step
{
    bool isIdx;
    size_t idx;
    const(char)[] key;
}

/// The concrete path of every match (redis:8 re-walks them from the root when
/// it applies a write, so an earlier write can redirect a later one).
private Step[][] pathsOf(JNode* root, ref JRefs rs, ref Arena ar) @nogc nothrow @trusted
{
    auto out_ = ar.allocArray!(Step[])(rs.n + 1)[0 .. rs.n];
    foreach (ref p; out_)
        p = null;
    Step[256] stack;
    size_t depth;
    void visit(JNode* nd)
    {
        foreach (j, ref r; rs.list)
            if (r.node is nd && out_[j] is null)
            {
                auto cp = ar.allocArray!Step(depth + 1)[0 .. depth];
                cp[] = stack[0 .. depth];
                out_[j] = cp.length ? cp : ar.allocArray!Step(1)[0 .. 0];
            }
        if (depth >= stack.length)
            return;
        if (nd.k == JK.obj)
            foreach (j; 0 .. nd.n)
            {
                stack[depth++] = Step(false, 0, nd.keys[j]);
                visit(nd.items[j]);
                depth--;
            }
        else if (nd.k == JK.arr)
            foreach (j; 0 .. nd.n)
            {
                stack[depth++] = Step(true, j, null);
                visit(nd.items[j]);
                depth--;
            }
    }

    visit(root);
    return out_;
}

/// Walk `path` from the root: the slot it names now (parent + index), or false.
private bool walkPath(JNode* root, const(Step)[] path, out JRef r) @nogc nothrow @trusted
{
    JNode* cur = root, parent = null;
    size_t slot;
    foreach (ref st; path)
    {
        if (st.isIdx)
        {
            if (cur.k != JK.arr || st.idx >= cur.n)
                return false;
            parent = cur;
            slot = st.idx;
            cur = cur.items[st.idx];
        }
        else
        {
            if (cur.k != JK.obj)
                return false;
            immutable at = objFind(cur, st.key);
            if (at < 0)
                return false;
            parent = cur;
            slot = at;
            cur = cur.items[at];
        }
    }
    r = JRef(cur, parent, slot);
    return true;
}

/// Matches of `pa` in `root` (reads).
private void matches(ref PathArg pa, JNode* root, ref JRefs rs) @nogc nothrow
{
    evalPath(pa.jp, root, rs);
}

/// Replace a matched node by `nv` (the old one goes to `g`).
private void replaceAt(RObj* obj, ref JRef r, JNode* nv, ref Garbage g) @nogc nothrow @trusted
{
    if (r.parent is null)
    {
        g.put(obj.jdoc);
        obj.jdoc = nv;
        return;
    }
    g.put(r.parent.items[r.slot]);
    r.parent.items[r.slot] = nv;
    if (r.parent.k == JK.arr)
    {
        r.parent.fp = FP.none; // (an FPHA / compact array widens on a replaced element)
        r.parent.compact = false;
    }
}

// ---------------------------------------------------------------- JSON.SET / MSET / MERGE

private enum SetCond : ubyte
{
    none,
    nx,
    xx,
}

private bool parseFpha(scope const(char)[] t, out FP fp) @nogc nothrow
{
    if (eqICKeyword(t, "BF16"))
        fp = FP.bf16;
    else if (eqICKeyword(t, "FP16"))
        fp = FP.fp16;
    else if (eqICKeyword(t, "FP32"))
        fp = FP.fp32;
    else if (eqICKeyword(t, "FP64"))
        fp = FP.fp64;
    else
        return false;
    return true;
}

/// One JSON.SET (also a JSON.MSET triple). Returns: 0 nil, 1 OK, -1 error
/// replied. `dry` only validates (MSET's first pass).
private int setOne(ref Keyspace ks, scope const(char)[] key, scope const(char)[] path,
        scope const(char)[] text, SetCond cond, FP fp, ref Arena ar, ref ByteBuffer o, bool dry) @nogc nothrow @trusted
{
    PathArg pa;
    if (!parseArg(path, ar, o, pa))
        return -1;
    bool err;
    auto obj = docObj(ks, key, o, err);
    if (err)
        return -1;
    if (obj is null && !isRootPath(pa.jp))
    {
        repError(o, E_ROOT);
        return -1;
    }
    JErr je;
    auto v = jparse(text, je, fp);
    if (v is null)
    {
        repError(o, je.text());
        return -1;
    }
    scope (exit)
        jfree(v);
    if (obj is null)
    {
        if (cond == SetCond.xx)
            return 0;
        if (dry)
            return 1;
        bool wrong;
        auto nobj = ks.getOrCreate(key, ObjType.json, wrong);
        nobj.jdoc = jcopy(v);
        return 1;
    }
    if (isRootPath(pa.jp))
    {
        if (cond == SetCond.nx)
            return 0;
        if (dry)
            return 1;
        Garbage g;
        g.put(obj.jdoc);
        obj.jdoc = jcopy(v);
        return 1;
    }
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    if (cond == SetCond.nx && !isStaticPath(pa.jp))
    {
        repError(o, "Err wrong static path");
        return -1;
    }
    if (rs.n)
    {
        if (cond == SetCond.nx)
            return 0;
        if (dry)
            return 1;
        Garbage g;
        if (rs.n == 1)
        {
            replaceAt(obj, rs.v[0], jcopy(v), g);
            return 1;
        }
        auto ps = pathsOf(obj.jdoc, rs, ar);
        foreach (p; ps)
        {
            JRef r;
            if (p !is null && walkPath(obj.jdoc, p, r))
                replaceAt(obj, r, jcopy(v), g);
        }
        return 1;
    }
    if (cond == SetCond.xx)
        return 0;
    // nothing there: only a static path creates its last step
    if (!isStaticPath(pa.jp))
    {
        repError(o, "Err wrong static path");
        return -1;
    }
    auto last = &pa.jp.sels[$ - 1];
    JRefs parent;
    parent.ar = &ar;
    scope (exit)
        parent.free();
    evalSels(pa.jp.sels[0 .. $ - 1], JRef(obj.jdoc, null, 0), parent, obj.jdoc);
    if (last.k == SelK.indices)
    {
        if (parent.n == 0)
            return 0;
        repError(o, "ERR array index out of range");
        return -1;
    }
    if (parent.n == 0 || parent.v[0].node.k != JK.obj)
        return 0;
    if (dry)
        return 1;
    objSet(parent.v[0].node, last.names[0], jcopy(v));
    return 1;
}

void jsonSet(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 3)
        return arity(o, "json.set");
    SetCond cond;
    FP fp;
    for (size_t i = 3; i < args.length; i++)
    {
        auto t = args[i].str;
        if (eqICKeyword(t, "NX") || eqICKeyword(t, "XX"))
        {
            immutable c = eqICKeyword(t, "NX") ? SetCond.nx : SetCond.xx;
            if (cond != SetCond.none && cond != c)
            {
                repError(o, "ERR syntax error");
                return;
            }
            cond = c;
        }
        else if (eqICKeyword(t, "FPHA") && i + 1 < args.length)
        {
            if (!parseFpha(args[i + 1].str, fp))
            {
                repError(o, "ERR invalid FPHA type");
                return;
            }
            i++;
        }
        else if (eqICKeyword(t, "FORMAT") && i + 1 < args.length)
        {
            auto f = args[i + 1].str;
            if (eqICKeyword(f, "BSON"))
            {
                repError(o, "malformed value: \"document length incorrect\"");
                return;
            }
            if (!eqICKeyword(f, "JSON") && !eqICKeyword(f, "STRING"))
            {
                repError(o, "ERR syntax error");
                return;
            }
            i++;
        }
        else
        {
            repError(o, "ERR syntax error");
            return;
        }
    }
    immutable r = setOne(ks, args[0].str, args[1].str, args[2].str, cond, fp, ar, o, false);
    if (r < 0)
        return;
    if (r == 0)
        return repNullBulk(o);
    notifyKeyspaceEvent(NClass.modevt, "json.set", args[0].str);
    repSimple(o, "OK");
}

void jsonMset(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 3 || args.length % 3 != 0)
        return arity(o, "json.mset");
    // validate every triple first: an error applies nothing
    for (size_t i = 0; i < args.length; i += 3)
    {
        immutable r = setOne(ks, args[i].str, args[i + 1].str, args[i + 2].str, SetCond.none,
                FP.none, ar, o, true);
        if (r < 0)
            return;
    }
    bool anyNil;
    for (size_t i = 0; i < args.length; i += 3)
    {
        ByteBuffer scratch;
        immutable r = setOne(ks, args[i].str, args[i + 1].str, args[i + 2].str, SetCond.none,
                FP.none, ar, scratch, false);
        scratch.release();
        if (r == 0)
            anyNil = true;
        else
            notifyKeyspaceEvent(NClass.modevt, "json.mset", args[i].str);
    }
    if (anyNil)
        return repNullBulk(o);
    repSimple(o, "OK");
}

/// A patch applied to nothing: a copy without its null members (RFC 7396).
private JNode* patchValue(const(JNode)* patch) @nogc nothrow @trusted
{
    if (patch.k != JK.obj)
        return jcopy(patch);
    auto o = jnew(JK.obj);
    foreach (j; 0 .. patch.n)
        if (patch.items[j].k != JK.nul)
            objSet(o, patch.keys[j], patchValue(patch.items[j]));
    return o;
}

/// RFC 7396 merge of `patch` into `*dst` (null members delete; objects merge).
private void mergeInto(JNode** dst, const(JNode)* patch, ref Garbage g) @nogc nothrow @trusted
{
    if (patch.k != JK.obj)
    {
        g.put(*dst);
        *dst = jcopy(patch);
        return;
    }
    if ((*dst).k != JK.obj)
    {
        g.put(*dst);
        *dst = jnew(JK.obj);
    }
    auto d = *dst;
    foreach (j; 0 .. patch.n)
    {
        auto k = patch.keys[j];
        auto pv = patch.items[j];
        if (pv.k == JK.nul)
        {
            cast(void) objDel(d, k);
            continue;
        }
        immutable at = objFind(d, k);
        if (at < 0)
            objSet(d, k, patchValue(pv));
        else
            mergeInto(&d.items[at], pv, g);
    }
}

void jsonMerge(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow @trusted
{
    if (args.length < 3)
        return arity(o, "json.merge");
    if (args.length > 3)
    {
        if (args.length != 5 || !eqICKeyword(args[3].str, "FORMAT"))
        {
            repError(o, "ERR syntax error");
            return;
        }
    }
    auto key = args[0].str;
    PathArg pa;
    if (!parseArg(args[1].str, ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, key, o, err);
    if (err)
        return;
    if (obj is null && !isRootPath(pa.jp))
        return repError(o, E_ROOT);
    JErr je;
    auto v = jparse(args[2].str, je);
    if (v is null)
        return repError(o, je.text());
    scope (exit)
        jfree(v);
    Garbage g;
    if (obj is null)
    {
        bool wrong;
        auto nobj = ks.getOrCreate(key, ObjType.json, wrong);
        // a merge into nothing: the patch with its nulls dropped
        nobj.jdoc = patchValue(v);
        notifyKeyspaceEvent(NClass.modevt, "json.merge", key);
        return repSimple(o, "OK");
    }
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    if (rs.n)
    {
        foreach (ref r; rs.list)
            if (compactArray(r.parent))
                return repError(o, "ERR bad object type");
        auto ps = pathsOf(obj.jdoc, rs, ar);
        foreach (p; ps)
        {
            JRef r;
            if (p is null || !walkPath(obj.jdoc, p, r))
                continue;
            JNode** slot = r.parent is null ? &obj.jdoc : &r.parent.items[r.slot];
            mergeInto(slot, v, g);
        }
        notifyKeyspaceEvent(NClass.modevt, "json.merge", key);
        return repSimple(o, "OK");
    }
    if (!isStaticPath(pa.jp))
        return repError(o, "Err wrong static path");
    auto last = &pa.jp.sels[$ - 1];
    JRefs parent;
    parent.ar = &ar;
    scope (exit)
        parent.free();
    evalSels(pa.jp.sels[0 .. $ - 1], JRef(obj.jdoc, null, 0), parent, obj.jdoc);
    if (last.k == SelK.indices)
    {
        if (parent.n == 0)
            return repNullBulk(o);
        return repError(o, "ERR array index out of range");
    }
    if (parent.n && compactArray(parent.v[0].parent))
        return repError(o, "ERR bad object type");
    if (parent.n == 0 || parent.v[0].node.k != JK.obj)
        return repNullBulk(o);
    objSet(parent.v[0].node, last.names[0], patchValue(v));
    notifyKeyspaceEvent(NClass.modevt, "json.merge", key);
    repSimple(o, "OK");
}

// ---------------------------------------------------------------- JSON.GET / MGET / RESP / TYPE

private void expand(ref ByteBuffer o, const(JNode)* v, bool one, int depth = 0) @nogc nothrow @trusted
{
    final switch (v.k)
    {
    case JK.nul:
        repNullBulk(o);
        break;
    case JK.boolean:
        repBool(o, v.b);
        break;
    case JK.i64:
        repInt(o, v.i);
        break;
    case JK.u64:
        repDbl(o, cast(double) v.u);
        break;
    case JK.f64:
        repDbl(o, v.d);
        break;
    case JK.str:
        if (one && depth == 0)
        {
            ByteBuffer b;
            putJsonString(b, v.s);
            repBulk(o, cast(const(char)[]) b.data);
            b.release();
        }
        else
            repBulk(o, v.s);
        break;
    case JK.arr:
        if (one)
        {
            JFmt f;
            repText(o, v, f);
            break;
        }
        repArrayHeader(o, v.n);
        foreach (c; v.list)
            expand(o, c, false, depth + 1);
        break;
    case JK.obj:
        if (one)
        {
            JFmt f;
            repText(o, v, f);
            break;
        }
        repMapHeader(o, v.n);
        foreach (j; 0 .. v.n)
        {
            repBulk(o, v.keys[j]);
            expand(o, v.items[j], false, depth + 1);
        }
        break;
    }
}

/// A JSONPath's matches as one JSON array value (serialized).
private void serializeMatches(ref ByteBuffer b, ref JRefs rs, ref const JFmt f, int depth = 0) @nogc nothrow
{
    // the matches as an array node (borrowed children)
    JNode arr;
    arr.k = JK.arr;
    JNode*[256] small;
    JNode** items = small.ptr;
    import core.stdc.stdlib : malloc, free;

    if (rs.n > small.length)
        items = cast(JNode**) malloc(rs.n * (JNode*).sizeof);
    foreach (j, ref r; rs.list)
        items[j] = r.node;
    arr.items = items;
    arr.n = cast(uint) rs.n;
    serialize(b, &arr, f, depth);
    if (items !is small.ptr)
        free(items);
}

/// The FP type of the array a match lives in (FPHA printing).
private FP parentFp(ref const JRef r) @nogc nothrow
{
    return r.parent !is null && r.parent.k == JK.arr ? r.parent.fp : FP.none;
}

void jsonGet(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow @trusted
{
    if (args.length < 1)
        return arity(o, "json.get");
    JFmt f;
    int format; // 0 string, 1 expand1, 2 expand
    bool haveFormat;
    size_t i = 1;
    const(char)[][64] paths;
    size_t np = 0;
    for (; i < args.length; i++)
    {
        auto t = args[i].str;
        if (eqICKeyword(t, "INDENT") || eqICKeyword(t, "NEWLINE") || eqICKeyword(t, "SPACE")
                || eqICKeyword(t, "FORMAT"))
        {
            if (i + 1 >= args.length)
                return arity(o, "json.get");
            auto v = args[i + 1].str;
            if (eqICKeyword(t, "INDENT"))
                f.indent = v;
            else if (eqICKeyword(t, "NEWLINE"))
                f.newline = v;
            else if (eqICKeyword(t, "SPACE"))
                f.space = v;
            else
            {
                haveFormat = true;
                if (eqICKeyword(v, "STRING"))
                    format = 0;
                else if (eqICKeyword(v, "EXPAND1"))
                    format = 1;
                else if (eqICKeyword(v, "EXPAND"))
                    format = 2;
                else
                    format = -1;
            }
            i++;
            continue;
        }
        if (np < paths.length)
            paths[np++] = t;
    }
    if (haveFormat && !r3())
        return repError(o, "ERR FORMAT argument is not supported on RESP2");
    if (format < 0)
        return repError(o, "ERR syntax error");
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    // parse every path first
    PathArg[64] pas;
    bool anyJsonPath;
    foreach (k; 0 .. np)
    {
        if (!parseArg(paths[k], ar, o, pas[k], true))
            return;
        if (!pas[k].jp.legacySyntax)
            anyJsonPath = true;
    }
    if (obj is null)
        return repNullBulk(o);
    auto root = obj.jdoc;
    if (np == 0)
    {
        if (format > 0)
        {
            repArrayHeader(o, 1);
            repArrayHeader(o, 1);
            expand(o, root, format == 1);
            return;
        }
        return repText(o, root, f);
    }
    if (format > 0)
    {
        repArrayHeader(o, np);
        foreach (k; 0 .. np)
        {
            JRefs rs;
            rs.ar = &ar;
            matches(pas[k], root, rs);
            if (pas[k].jp.legacy && !anyJsonPath)
            {
                if (rs.n == 0)
                {
                    rs.free();
                    o.clear();
                    return repError(o, E_NOPATH);
                }
                repArrayHeader(o, 1);
                expand(o, rs.v[0].node, format == 1);
            }
            else
            {
                repArrayHeader(o, rs.n);
                foreach (ref r; rs.list)
                    expand(o, r.node, format == 1);
            }
            rs.free();
        }
        return;
    }
    if (np == 1)
    {
        JRefs rs;
        rs.ar = &ar;
        scope (exit)
            rs.free();
        matches(pas[0], root, rs);
        if (pas[0].jp.legacy)
        {
            if (rs.n == 0)
                return repError(o, E_NOPATH);
            return repText(o, rs.v[0].node, f, parentFp(rs.v[0]));
        }
        ByteBuffer b;
        scope (exit)
            b.release();
        serializeMatches(b, rs, f);
        return repBulk(o, cast(const(char)[]) b.data);
    }
    // several paths: an object {path: value}
    ByteBuffer b;
    scope (exit)
        b.release();
    b.appendByte('{');
    foreach (k; 0 .. np)
    {
        JRefs rs;
        rs.ar = &ar;
        matches(pas[k], root, rs);
        if (k)
            b.appendByte(',');
        b.append(f.newline);
        b.append(f.indent);
        putJsonString(b, paths[k]);
        b.appendByte(':');
        b.append(f.space);
        if (!anyJsonPath && pas[k].jp.legacy)
        {
            if (rs.n == 0)
            {
                rs.free();
                return repError(o, E_NOPATH);
            }
            serialize(b, rs.v[0].node, f, 1, parentFp(rs.v[0]));
        }
        else
            serializeMatches(b, rs, f, 1);
        rs.free();
    }
    if (np)
        b.append(f.newline);
    b.appendByte('}');
    repBulk(o, cast(const(char)[]) b.data);
}

void jsonMget(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 2)
        return arity(o, "json.mget");
    PathArg pa;
    {
        // a bad path answers nil for every key
        ByteBuffer eb;
        scope (exit)
            eb.release();
        if (!parseArg(args[$ - 1].str, ar, eb, pa, true))
        {
            repArrayHeader(o, args.length - 1);
            foreach (_; 1 .. args.length)
                repNullBulk(o);
            return;
        }
    }
    repArrayHeader(o, args.length - 1);
    JFmt f;
    foreach (ref a; args[0 .. $ - 1])
    {
        bool wrong;
        auto obj = ks.lookupTyped(a.str, ObjType.json, wrong);
        if (obj is null)
        {
            repNullBulk(o);
            continue;
        }
        JRefs rs;
        rs.ar = &ar;
        matches(pa, obj.jdoc, rs);
        if (pa.jp.legacy)
        {
            if (rs.n == 0)
                repNullBulk(o);
            else
                repText(o, rs.v[0].node, f, parentFp(rs.v[0]));
        }
        else
        {
            ByteBuffer b;
            serializeMatches(b, rs, f);
            repBulk(o, cast(const(char)[]) b.data);
            b.release();
        }
        rs.free();
    }
}

private void respValue(ref ByteBuffer o, const(JNode)* v) @nogc nothrow
{
    final switch (v.k)
    {
    case JK.nul:
        repNullBulk(o);
        break;
    case JK.boolean:
        repSimple(o, v.b ? "true" : "false");
        break;
    case JK.i64:
        repInt(o, v.i);
        break;
    case JK.u64:
        repDbl(o, cast(double) v.u);
        break;
    case JK.f64:
        repDbl(o, v.d);
        break;
    case JK.str:
        repBulk(o, v.s);
        break;
    case JK.arr:
        repArrayHeader(o, v.n + 1);
        repSimple(o, "[");
        foreach (c; v.list)
            respValue(o, c);
        break;
    case JK.obj:
        repArrayHeader(o, 2 * v.n + 1);
        repSimple(o, "{");
        foreach (j; 0 .. v.n)
        {
            repBulk(o, v.keys[j]);
            respValue(o, v.items[j]);
        }
        break;
    }
}

void jsonResp(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 1)
        return arity(o, "json.resp");
    PathArg pa;
    if (!parseArg(args.length > 1 ? args[1].str : ".", ar, o, pa, true))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repNullBulk(o);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    if (pa.jp.legacy)
    {
        if (rs.n == 0)
            return repError(o, E_NOPATH);
        return respValue(o, rs.v[0].node);
    }
    repArrayHeader(o, rs.n);
    foreach (ref r; rs.list)
        respValue(o, r.node);
}

void jsonType(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 1)
        return arity(o, "json.type");
    PathArg pa;
    if (!parseArg(args.length > 1 ? args[1].str : ".", ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repNullBulk(o);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    if (pa.jp.legacy)
    {
        if (r3())
            repArrayHeader(o, 1);
        if (rs.n == 0)
            return repNullBulk(o);
        return repBulk(o, jtypeName(rs.v[0].node));
    }
    if (r3())
        repArrayHeader(o, 1);
    repArrayHeader(o, rs.n);
    foreach (ref r; rs.list)
        repBulk(o, jtypeName(r.node));
}

// ---------------------------------------------------------------- DEL / FORGET / CLEAR / TOGGLE

/// The refs whose node lies strictly inside another matched node.
private bool[] shadowed(ref JRefs rs, JNode* root, ref Arena ar) @nogc nothrow @trusted
{
    auto sh = ar.allocArray!bool(rs.n + 1)[0 .. rs.n];
    sh[] = false; // (arena memory is reused, not zeroed)
    if (rs.n < 2)
        return sh;
    // matched node -> its ref indices (small n: linear scans are fine)
    void visit(JNode* nd, bool inside)
    {
        bool hit;
        foreach (j, ref r; rs.list)
            if (r.node is nd)
            {
                if (inside)
                    sh[j] = true;
                hit = true;
            }
        if (nd.k == JK.arr || nd.k == JK.obj)
            foreach (c; nd.list)
                visit(c, inside || hit);
    }

    visit(root, false);
    return sh;
}

void jsonDel(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar, bool forget) @nogc nothrow @trusted
{
    if (args.length < 1)
        return arity(o, forget ? "json.forget" : "json.del");
    PathArg pa;
    if (!parseArg(args.length > 1 ? args[1].str : ".", ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repInt(o, 0);
    if (isRootPath(pa.jp))
    {
        ks.del(args[0].str);
        notifyKeyspaceEvent(NClass.modevt, "json.del", args[0].str);
        return repInt(o, 1);
    }
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    auto sh = shadowed(rs, obj.jdoc, ar);
    // array elements: highest slot first per array; object members by name
    struct Del
    {
        JNode* parent;
        size_t slot;
        const(char)[] key;
    }

    auto ds = ar.allocArray!Del(rs.n + 1)[0 .. 0];
    size_t nd = 0;
    auto buf = ar.allocArray!Del(rs.n + 1);
    foreach (j, ref r; rs.list)
    {
        if (sh[j] || r.parent is null)
            continue;
        buf[nd++] = Del(r.parent, r.slot, r.parent.k == JK.obj ? ar.dupString(r.parent.keys[r.slot]) : null);
    }
    ds = buf[0 .. nd];
    import std.algorithm.sorting : sort;

    // arrays: by parent, slot descending (stable for duplicates)
    sort!((a, b) => a.parent.k == JK.arr && b.parent.k == JK.arr && (a.parent < b.parent
            || (a.parent is b.parent && a.slot > b.slot)))(ds);
    Garbage g;
    long count = 0;
    foreach (ref d; ds)
    {
        if (d.parent.k == JK.arr)
        {
            if (d.slot < d.parent.n)
            {
                g.put(arrRemove(d.parent, d.slot));
                count++;
            }
        }
        else if (d.parent.k == JK.obj)
        {
            immutable at = objFind(d.parent, d.key);
            if (at >= 0)
            {
                // keep the value alive (a later match may point into it)
                g.put(d.parent.items[at]);
                d.parent.items[at] = jnew(JK.nul);
                objDelAt(d.parent, at);
                count++;
            }
        }
    }
    if (count)
    {
        notifyKeyspaceEvent(NClass.modevt, "json.del", args[0].str);
        // a document left empty (object or array) goes with its key
        auto root = obj.jdoc;
        if ((root.k == JK.obj || root.k == JK.arr) && root.n == 0)
            ks.del(args[0].str);
    }
    repInt(o, count);
}

void jsonClear(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 1)
        return arity(o, "json.clear");
    PathArg pa;
    if (!parseArg(args.length > 1 ? args[1].str : ".", ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repError(o, E_NOKEY);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    foreach (ref r; rs.list)
        if (r.node.isNum && r.node.num != 0 && compactArray(r.parent))
            return repError(o, "ERR bad object type");
    long n = 0;
    Garbage g;
    foreach (ref r; rs.list)
    {
        auto v = r.node;
        if ((v.k == JK.arr || v.k == JK.obj) && v.n)
        {
            foreach (c; v.list)
                g.put(c);
            if (v.k == JK.obj)
            {
                import core.stdc.stdlib : free;

                foreach (j; 0 .. v.n)
                    free(cast(void*) v.keys[j].ptr);
            }
            v.n = 0;
            n++;
        }
        else if (v.isNum && v.num != 0)
        {
            v.k = JK.i64;
            v.i = 0;
            n++;
        }
    }
    if (n)
        notifyKeyspaceEvent(NClass.modevt, "json.clear", args[0].str);
    repInt(o, n);
}

void jsonToggle(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length != 2)
        return arity(o, "json.toggle");
    PathArg pa;
    if (!parseArg(args[1].str, ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repError(o, E_NOKEY);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    if (pa.jp.legacy)
    {
        JNode* last;
        foreach (ref r; rs.list)
            if (r.node.k == JK.boolean)
            {
                r.node.b = !r.node.b;
                last = r.node;
            }
        if (last is null)
            return repError(o, "ERR Path does not exist or not a bool");
        notifyKeyspaceEvent(NClass.modevt, "json.toggle", args[0].str);
        return repBulk(o, last.b ? "true" : "false");
    }
    repArrayHeader(o, rs.n);
    bool any;
    foreach (ref r; rs.list)
    {
        if (r.node.k != JK.boolean)
        {
            repNullBulk(o);
            continue;
        }
        r.node.b = !r.node.b;
        any = true;
        repInt(o, r.node.b ? 1 : 0);
    }
    if (any)
        notifyKeyspaceEvent(NClass.modevt, "json.toggle", args[0].str);
}

// ---------------------------------------------------------------- strings

void jsonStrlen(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 1)
        return arity(o, "json.strlen");
    PathArg pa;
    if (!parseArg(args.length > 1 ? args[1].str : ".", ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return pa.jp.legacy ? repNullBulk(o) : repError(o, E_NOKEY);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    if (pa.jp.legacy)
    {
        if (rs.n == 0)
            return repError(o, E_NOPATH);
        if (rs.v[0].node.k != JK.str)
            return repError(o, "WRONGTYPE wrong type of path value - expected string");
        return repInt(o, rs.v[0].node.s.length);
    }
    repArrayHeader(o, rs.n);
    foreach (ref r; rs.list)
        if (r.node.k == JK.str)
            repInt(o, r.node.s.length);
        else
            repNullBulk(o);
}

void jsonStrappend(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow @trusted
{
    if (args.length < 2 || args.length > 3)
        return arity(o, "json.strappend");
    auto path = args.length == 3 ? args[1].str : ".";
    auto text = args[$ - 1].str;
    PathArg pa;
    if (!parseArg(path, ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repError(o, E_NOKEY);
    JErr je;
    auto v = jparse(text, je);
    if (v is null)
    {
        char[200] eb = void;
        immutable k = snprintf(eb.ptr, eb.length, "ERR %.*s", cast(int) je.text.length, je.text.ptr);
        return repError(o, written(eb[], k));
    }
    scope (exit)
        jfree(v);
    if (v.k != JK.str)
        return repError(o, "ERR wrong type of value - expected string");
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    void app(JNode* n)
    {
        import core.stdc.stdlib : realloc;

        auto b = cast(char*) realloc(cast(void*) n.s.ptr, n.s.length + v.s.length + 1);
        b[n.s.length .. n.s.length + v.s.length] = v.s[];
        n.s = b[0 .. n.s.length + v.s.length];
    }

    if (pa.jp.legacy)
    {
        JNode* last;
        foreach (ref r; rs.list)
            if (r.node.k == JK.str)
            {
                app(r.node);
                last = r.node;
            }
        if (last is null)
            return repError(o, "ERR Path does not exist or not a string");
        notifyKeyspaceEvent(NClass.modevt, "json.strappend", args[0].str);
        return repInt(o, last.s.length);
    }
    repArrayHeader(o, rs.n);
    bool any;
    foreach (ref r; rs.list)
        if (r.node.k == JK.str)
        {
            app(r.node);
            any = true;
            repInt(o, r.node.s.length);
        }
        else
            repNullBulk(o);
    if (any)
        notifyKeyspaceEvent(NClass.modevt, "json.strappend", args[0].str);
}

// ---------------------------------------------------------------- numbers

private enum NumOp : ubyte
{
    incr,
    mult,
    pow,
}

/// Apply the op to n by operand `by`. false + msg on failure.
private bool numApply(JNode* n, const(JNode)* by, NumOp op, FP fp, out string msg, bool inCompact = false) @nogc nothrow @trusted
{
    import core.stdc.math : pow;

    immutable intPath = (n.k == JK.i64) && by.k == JK.i64 && op != NumOp.pow;
    if (intPath)
    {
        long r;
        bool ovf;
        if (op == NumOp.incr)
        {
            import core.checkedint : adds;

            r = adds(n.i, by.i, ovf);
        }
        else
        {
            import core.checkedint : muls;

            r = muls(n.i, by.i, ovf);
        }
        if (ovf)
        {
            msg = "ERR numeric overflow";
            return false;
        }
        n.i = r;
        return true;
    }
    if (op == NumOp.pow && n.k == JK.i64 && by.k == JK.i64)
    {
        // an integer power is exact (a negative exponent or an overflow: the
        // overflow error, as redis:8)
        if (by.i < 0)
        {
            msg = "ERR numeric overflow";
            return false;
        }
        long acc = 1;
        foreach (_; 0 .. by.i)
        {
            import core.checkedint : muls;

            bool ovf;
            acc = muls(acc, n.i, ovf);
            if (ovf)
            {
                msg = "ERR numeric overflow";
                return false;
            }
            if (acc == 0 || acc == 1 && n.i == 1)
                break;
        }
        n.i = acc;
        return true;
    }
    immutable a = n.num, b = by.num;
    double r = op == NumOp.incr ? a + b : op == NumOp.mult ? a * b : pow(a, b);
    if (r != r && inCompact)
    {
        msg = "ERR numeric overflow";
        return false;
    }
    if (r != r || r == double.infinity || r == -double.infinity)
    {
        msg = "ERR result is not a number";
        return false;
    }
    n.k = JK.f64;
    n.d = fp != FP.none ? narrow(r, fp) : r;
    return true;
}

private void numCmd(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar, NumOp op,
        string cmd, string evt) @nogc nothrow @trusted
{
    if (args.length != 3)
        return arity(o, cmd);
    PathArg pa;
    if (!parseArg(args[1].str, ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repError(o, E_NOKEY);
    JErr je;
    auto by = jparse(args[2].str, je);
    if (by is null)
    {
        char[200] eb = void;
        immutable k = snprintf(eb.ptr, eb.length, "ERR %.*s", cast(int) je.text.length, je.text.ptr);
        return repError(o, written(eb[], k));
    }
    scope (exit)
        jfree(by);
    if (!by.isNum)
        return repError(o, "bad input number");
    if (r3())
        pa.jp.legacy = false; // (RESP3: one answer per match, legacy or not)
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    // (applied in order: an error stops there, the earlier ones stay —
    // redis:8 replies the error; probe first so a reply is never half-built)
    foreach (ref r; rs.list)
        if (r.node.isNum)
        {
            JNode probe = *r.node;
            string msg;
            if (!numApply(&probe, by, op, parentFp(r), msg, compactArray(r.parent)))
            {
                foreach (ref q; rs.list)
                {
                    if (&q is &r)
                        break;
                    if (q.node.isNum)
                    {
                        string m2;
                        cast(void) numApply(q.node, by, op, parentFp(q), m2, compactArray(q.parent));
                    }
                }
                return repError(o, msg);
            }
        }
    JNode* last;
    FP lastFp;
    ByteBuffer arr;
    scope (exit)
        arr.release();
    if (!pa.jp.legacy && !r3())
        arr.appendByte('[');
    if (!pa.jp.legacy && r3())
        repArrayHeader(o, rs.n);
    bool any;
    foreach (j, ref r; rs.list)
    {
        if (!pa.jp.legacy && !r3() && j)
            arr.appendByte(',');
        if (!r.node.isNum)
        {
            if (!pa.jp.legacy)
            {
                if (r3())
                    repNullBulk(o);
                else
                    arr.append("null");
            }
            continue;
        }
        string msg;
        cast(void) numApply(r.node, by, op, parentFp(r), msg, compactArray(r.parent));
        if (r.parent !is null && r.parent.k == JK.arr && r.parent.compact && r.parent.fp == FP.none
                && r.node.k != r.parent.ck)
            r.parent.compact = false;
        // a u64 operand path: the result is a double
        any = true;
        last = r.node;
        lastFp = parentFp(r);
        if (!pa.jp.legacy)
        {
            if (r3())
            {
                if (r.node.k == JK.i64)
                    repInt(o, r.node.i);
                else
                    repDbl(o, r.node.num);
            }
            else
            {
                char[64] nb = void;
                arr.append(fmtJsonNum(nb, r.node));
            }
        }
    }
    if (pa.jp.legacy)
    {
        if (last is null)
            return repError(o, "ERR Path does not exist or does not contains a number");
        notifyKeyspaceEvent(NClass.modevt, evt, args[0].str);
        if (r3())
        {
            repArrayHeader(o, 1);
            if (last.k == JK.i64)
                return repInt(o, last.i);
            return repDbl(o, last.num);
        }
        char[64] nb = void;
        return repBulk(o, fmtJsonNum(nb, last));
    }
    if (!r3())
    {
        arr.appendByte(']');
        repBulk(o, cast(const(char)[]) arr.data);
    }
    if (any)
        notifyKeyspaceEvent(NClass.modevt, evt, args[0].str);
}

void jsonNumincrby(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    numCmd(ks, args, o, ar, NumOp.incr, "json.numincrby", "json.numincrby");
}

void jsonNummultby(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    numCmd(ks, args, o, ar, NumOp.mult, "json.nummultby", "json.nummultby");
}

void jsonNumpowby(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    numCmd(ks, args, o, ar, NumOp.pow, "json.numpowby", "json.numpowby");
}

// ---------------------------------------------------------------- objects

void jsonObjkeys(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 1)
        return arity(o, "json.objkeys");
    PathArg pa;
    if (!parseArg(args.length > 1 ? args[1].str : ".", ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return pa.jp.legacy ? repNullBulk(o) : repError(o, E_NOKEY);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    void keys(const(JNode)* n)
    {
        repArrayHeader(o, n.n);
        foreach (j; 0 .. n.n)
            repBulk(o, n.keys[j]);
    }

    if (pa.jp.legacy)
    {
        if (rs.n == 0)
            return repNullBulk(o);
        if (rs.v[0].node.k != JK.obj)
            return repError(o, "ERR Path does not exist or not an object");
        return keys(rs.v[0].node);
    }
    repArrayHeader(o, rs.n);
    foreach (ref r; rs.list)
        if (r.node.k == JK.obj)
            keys(r.node);
        else
            repNullBulk(o);
}

void jsonObjlen(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 1)
        return arity(o, "json.objlen");
    PathArg pa;
    if (!parseArg(args.length > 1 ? args[1].str : ".", ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return pa.jp.legacy ? repNullBulk(o) : repError(o, "ERR Path does not exist or not an object");
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    if (pa.jp.legacy)
    {
        if (rs.n == 0)
            return repNullBulk(o);
        if (rs.v[0].node.k != JK.obj)
            return repError(o, "WRONGTYPE wrong type of path value - expected object");
        return repInt(o, rs.v[0].node.n);
    }
    repArrayHeader(o, rs.n);
    foreach (ref r; rs.list)
        if (r.node.k == JK.obj)
            repInt(o, r.node.n);
        else
            repNullBulk(o);
}

// ---------------------------------------------------------------- arrays

private enum E_NOTARR = "ERR Path does not exist or not an array";

void jsonArrlen(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 1)
        return arity(o, "json.arrlen");
    PathArg pa;
    if (!parseArg(args.length > 1 ? args[1].str : ".", ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return pa.jp.legacy ? repNullBulk(o) : repError(o, E_NOKEY);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    if (pa.jp.legacy)
    {
        if (rs.n == 0)
            return repError(o, E_NOPATH);
        if (rs.v[0].node.k != JK.arr)
            return repError(o, E_NOTARR);
        return repInt(o, rs.v[0].node.n);
    }
    repArrayHeader(o, rs.n);
    foreach (ref r; rs.list)
        if (r.node.k == JK.arr)
            repInt(o, r.node.n);
        else
            repNullBulk(o);
}

/// Parse JSON values args[from..]; null + error replied on failure.
private JNode*[] parseValues(const(RVal)[] vals, ref Arena ar, ref ByteBuffer o) @nogc nothrow @trusted
{
    auto vs = ar.allocArray!(JNode*)(vals.length + 1)[0 .. vals.length];
    foreach (j, ref a; vals)
    {
        JErr je;
        vs[j] = jparse(a.str, je);
        if (vs[j] is null)
        {
            foreach (k; 0 .. j)
                jfree(vs[k]);
            repError(o, je.text());
            return null;
        }
    }
    return vs;
}

/// A compact (or FPHA) array keeps its form for a value of its kind (an FPHA
/// one narrows it); anything else makes it a plain array.
private void insertInto(JNode* arr, size_t at, JNode* v) @nogc nothrow
{
    if (arr.compact && (arr.fp != FP.none || v.k != arr.ck))
    {
        // (an FPHA array widens on any insert: the new number stays a double)
        arr.fp = FP.none;
        arr.compact = false;
    }
    arrInsert(arr, at, v);
}

void jsonArrappend(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 3)
        return arity(o, "json.arrappend");
    PathArg pa;
    if (!parseArg(args[1].str, ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repError(o, E_NOKEY);
    auto vs = parseValues(args[2 .. $], ar, o);
    if (vs is null)
        return;
    scope (exit)
        foreach (v; vs)
            jfree(v);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    if (pa.jp.legacy)
    {
        JNode* last;
        foreach (ref r; rs.list)
            if (r.node.k == JK.arr)
            {
                foreach (v; vs)
                    insertInto(r.node, r.node.n, jcopy(v));
                last = r.node;
            }
        if (last is null)
            return repError(o, E_NOTARR);
        notifyKeyspaceEvent(NClass.modevt, "json.arrappend", args[0].str);
        return repInt(o, last.n);
    }
    repArrayHeader(o, rs.n);
    bool any;
    foreach (ref r; rs.list)
        if (r.node.k == JK.arr)
        {
            foreach (v; vs)
                insertInto(r.node, r.node.n, jcopy(v));
            any = true;
            repInt(o, r.node.n);
        }
        else
            repNullBulk(o);
    if (any)
        notifyKeyspaceEvent(NClass.modevt, "json.arrappend", args[0].str);
}

private bool parseIdx(scope const(char)[] t, out long v, ref ByteBuffer o) @nogc nothrow
{
    if (!parseLong(t, v))
    {
        repError(o, "Couldn't parse as integer");
        return false;
    }
    return true;
}

/// ARRINDEX's equality: like JSON (an integer is not a double).
private bool strictEq(const(JNode)* a, const(JNode)* b) @nogc nothrow
{
    if (a.isNum && b.isNum)
    {
        immutable af = a.k == JK.f64, bf = b.k == JK.f64;
        if (af != bf)
            return false;
    }
    return jequal(a, b);
}

void jsonArrindex(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 3 || args.length > 5)
        return arity(o, "json.arrindex");
    PathArg pa;
    if (!parseArg(args[1].str, ar, o, pa))
        return;
    long start = 0, stop = 0;
    if (args.length > 3 && !parseIdx(args[3].str, start, o))
        return;
    if (args.length > 4 && !parseIdx(args[4].str, stop, o))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repError(o, E_NOPATH);
    JErr je;
    auto v = jparse(args[2].str, je);
    if (v is null)
        return repError(o, je.text());
    scope (exit)
        jfree(v);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    long find(const(JNode)* arr)
    {
        immutable len = cast(long) arr.n;
        if (len == 0)
            return -1;
        long a = start, b = stop;
        if (a < 0)
            a += len;
        if (a < 0)
            a = 0;
        if (a > len - 1)
            a = len - 1; // (redis:8 clamps the start inside the array)
        if (b <= 0)
            b += len;
        if (b > len)
            b = len;
        if (stop == 0)
            b = len;
        for (long j = a; j < b; j++)
            if (strictEq(arr.items[cast(size_t) j], v))
                return j;
        return -1;
    }

    if (pa.jp.legacy)
    {
        if (rs.n == 0)
            return repError(o, E_NOPATH);
        if (rs.v[0].node.k != JK.arr)
            return repError(o, "WRONGTYPE wrong type of path value - expected array");
        return repInt(o, find(rs.v[0].node));
    }
    repArrayHeader(o, rs.n);
    foreach (ref r; rs.list)
        if (r.node.k == JK.arr)
            repInt(o, find(r.node));
        else
            repNullBulk(o);
}

void jsonArrinsert(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 4)
        return arity(o, "json.arrinsert");
    PathArg pa;
    if (!parseArg(args[1].str, ar, o, pa))
        return;
    long idx;
    if (!parseIdx(args[2].str, idx, o))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repError(o, E_NOKEY);
    auto vs = parseValues(args[3 .. $], ar, o);
    if (vs is null)
        return;
    scope (exit)
        foreach (v; vs)
            jfree(v);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    // every target's index must be in bounds first
    foreach (ref r; rs.list)
        if (r.node.k == JK.arr)
        {
            immutable len = cast(long) r.node.n;
            immutable at = idx < 0 ? len + idx : idx;
            if (at < 0 || at > len)
                return repError(o, "ERR index out of bounds");
        }
    JNode* last;
    if (!pa.jp.legacy)
        repArrayHeader(o, rs.n);
    foreach (ref r; rs.list)
    {
        if (r.node.k != JK.arr)
        {
            if (!pa.jp.legacy)
                repNullBulk(o);
            continue;
        }
        immutable len = cast(long) r.node.n;
        size_t at = cast(size_t)(idx < 0 ? len + idx : idx);
        foreach (v; vs)
            insertInto(r.node, at++, jcopy(v));
        last = r.node;
        if (!pa.jp.legacy)
            repInt(o, r.node.n);
    }
    if (pa.jp.legacy)
    {
        if (last is null)
            return repError(o, E_NOTARR);
        repInt(o, last.n);
    }
    if (last !is null)
        notifyKeyspaceEvent(NClass.modevt, "json.arrinsert", args[0].str);
}

void jsonArrpop(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 1)
        return arity(o, "json.arrpop");
    size_t i = 1;
    int format; // 0 strings, 1 expand1, 2 expand
    if (i + 1 < args.length + 1 && i < args.length && eqICKeyword(args[i].str, "FORMAT"))
    {
        if (i + 1 >= args.length)
            return arity(o, "json.arrpop");
        auto f = args[i + 1].str;
        if (!r3())
            return repError(o, "ERR FORMAT argument is not supported on RESP2");
        if (eqICKeyword(f, "STRINGS"))
            format = 0;
        else if (eqICKeyword(f, "EXPAND1"))
            format = 1;
        else if (eqICKeyword(f, "EXPAND"))
            format = 2;
        else
            return repError(o, "ERR syntax error");
        i += 2;
    }
    PathArg pa;
    if (!parseArg(i < args.length ? args[i].str : ".", ar, o, pa))
        return;
    long idx = -1;
    if (i + 1 < args.length)
    {
        long v;
        if (parseLong(args[i + 1].str, v))
            idx = v; // (redis:8: an unparsable index pops the last element)
    }
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repError(o, E_NOKEY);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    Garbage g;
    JNode* pop(JNode* arr)
    {
        if (arr.n == 0)
            return null;
        immutable len = cast(long) arr.n;
        long at = idx < 0 ? len + idx : idx;
        if (at < 0)
            at = 0;
        if (at >= len)
            at = len - 1;
        auto v = arrRemove(arr, cast(size_t) at);
        g.put(v);
        return v;
    }

    void reply(const(JNode)* v, FP fp)
    {
        if (v is null)
            return repNullBulk(o);
        if (format == 0)
        {
            JFmt f;
            return repText(o, v, f, fp);
        }
        expand(o, v, format == 1);
    }

    if (pa.jp.legacy)
    {
        JNode* last;
        bool found;
        FP lfp;
        bool first = true;
        foreach (ref r; rs.list)
            if (r.node.k == JK.arr)
            {
                found = true;
                auto v = pop(r.node);
                if (first)
                {
                    lfp = r.node.fp;
                    last = v;
                    first = false;
                }
            }
        if (!found)
            return repError(o, E_NOTARR);
        if (last !is null)
            notifyKeyspaceEvent(NClass.modevt, "json.arrpop", args[0].str);
        return reply(last, lfp);
    }
    repArrayHeader(o, rs.n);
    bool any;
    foreach (ref r; rs.list)
    {
        if (r.node.k != JK.arr)
        {
            repNullBulk(o);
            continue;
        }
        immutable fp = r.node.fp;
        auto v = pop(r.node);
        if (v !is null)
            any = true;
        reply(v, fp);
    }
    if (any)
        notifyKeyspaceEvent(NClass.modevt, "json.arrpop", args[0].str);
}

void jsonArrtrim(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length != 4)
        return arity(o, "json.arrtrim");
    PathArg pa;
    if (!parseArg(args[1].str, ar, o, pa))
        return;
    long start, stop;
    if (!parseIdx(args[2].str, start, o) || !parseIdx(args[3].str, stop, o))
        return;
    bool err;
    auto obj = docObj(ks, args[0].str, o, err);
    if (err)
        return;
    if (obj is null)
        return repError(o, E_NOKEY);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    Garbage g;
    void trim(JNode* arr)
    {
        immutable len = cast(long) arr.n;
        long a = start < 0 ? len + start : start, b = stop < 0 ? len + stop : stop;
        if (a < 0)
            a = 0;
        if (b < 0)
            b = 0;
        if (b >= len)
            b = len - 1;
        if (a > b || a >= len)
        {
            foreach (c; arr.list)
                g.put(c);
            arr.n = 0;
            return;
        }
        // keep [a, b]
        foreach (j; 0 .. cast(size_t) a)
            g.put(arr.items[j]);
        foreach (j; cast(size_t)(b + 1) .. arr.n)
            g.put(arr.items[j]);
        foreach (j; 0 .. cast(size_t)(b - a + 1))
            arr.items[j] = arr.items[cast(size_t) a + j];
        arr.n = cast(uint)(b - a + 1);
    }

    if (pa.jp.legacy)
    {
        JNode* last;
        foreach (ref r; rs.list)
            if (r.node.k == JK.arr)
            {
                trim(r.node);
                last = r.node;
            }
        if (last is null)
            return repError(o, E_NOTARR);
        notifyKeyspaceEvent(NClass.modevt, "json.arrtrim", args[0].str);
        return repInt(o, last.n);
    }
    repArrayHeader(o, rs.n);
    bool any;
    foreach (ref r; rs.list)
        if (r.node.k == JK.arr)
        {
            trim(r.node);
            any = true;
            repInt(o, r.node.n);
        }
        else
            repNullBulk(o);
    if (any)
        notifyKeyspaceEvent(NClass.modevt, "json.arrtrim", args[0].str);
}

// ---------------------------------------------------------------- DEBUG

void jsonDebug(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow
{
    if (args.length < 1)
        return arity(o, "json.debug");
    if (eqICKeyword(args[0].str, "HELP"))
    {
        repArrayHeader(o, 2);
        repBulk(o, "MEMORY <key> [path] - reports memory usage");
        repBulk(o, "HELP                - this message");
        return;
    }
    if (!eqICKeyword(args[0].str, "MEMORY"))
        return repError(o, "ERR unknown subcommand - try `JSON.DEBUG HELP`");
    if (args.length < 2)
        return arity(o, "json.debug");
    PathArg pa;
    if (!parseArg(args.length > 2 ? args[2].str : ".", ar, o, pa))
        return;
    bool err;
    auto obj = docObj(ks, args[1].str, o, err);
    if (err)
        return;
    if (obj is null)
        return pa.jp.legacy ? repInt(o, 0) : repArrayHeader(o, 0);
    JRefs rs;
    rs.ar = &ar;
    scope (exit)
        rs.free();
    matches(pa, obj.jdoc, rs);
    if (pa.jp.legacy)
    {
        if (rs.n == 0)
            return repError(o, E_NOPATH);
        return repInt(o, jmemory(rs.v[0].node));
    }
    repArrayHeader(o, rs.n);
    foreach (ref r; rs.list)
        repInt(o, jmemory(r.node));
}
