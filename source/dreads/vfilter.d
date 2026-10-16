module dreads.vfilter;

// VSIM FILTER expressions (V2, VECTOR-PLAN.md). In-house, clean-room: the
// grammar and semantics below follow the public filtered-search docs and what a
// stock redis:8 answers on the wire (black-box probes) — no Redis source.
//
//   expr    := and ( ("or" | "||") and )*
//   and     := cmp ( ("and" | "&&") cmp )*
//   cmp     := add ( ("==" | "!=" | "<" | ">" | "<=" | ">=" | "in") add )*  (left-assoc)
//   add     := mul ( ("+" | "-") mul )*
//   mul     := pow ( ("*" | "/" | "%") pow )*
//   pow     := unary ( "**" pow )?                                   (right-assoc)
//   unary   := ("not" | "!")? primary                                (once)
//   primary := number | string | "null" | array | .field | "(" expr ")"
//   number  := "-"? digits ("." digits*)? (("e"|"E") digits)?        (no exponent sign)
//   string  := '"' .. '"' | "'" .. "'"   (backslash escapes)
//   array   := "[" (literal ("," literal)*)? "]"
//
// Semantics (observed on the wire):
//   * an element WITHOUT attributes never matches; attributes that are not valid
//     JSON still evaluate (a constant expression can match), but any field
//     access on them fails;
//   * every field the expression names must resolve — a missing field, or one
//     holding a JSON object, makes the whole expression false for that element
//     (no short-circuit: `.n or .missing` is false);
//   * JSON booleans are 1 / 0; numbers are doubles with IEEE results (x/0 = inf,
//     0/0 and x%0 = NaN, % is C fmod);
//   * == : null equals only null; string vs string compares bytes; otherwise
//     both sides as numbers (string "5" == 5; an array counts as 0, so
//     [1,2] == [2,1] holds — there is no deep comparison);
//   * < > <= >= and arithmetic are numeric: a string converts only if strtod
//     consumes ALL of it (leading spaces / hex ok, "5abc" and "5 " are 0); null
//     and arrays are 0;
//   * strings: attribute (JSON) strings are fully decoded; a backslash in an
//     EXPRESSION literal only keeps the quote from closing it — it stays verbatim
//     ("a\b" in an expression equals the JSON string "a\\b");
//   * array literals hold scalars only (a nested literal is a syntax error);
//   * a in b : b an array -> any element == a; both strings -> substring;
//   * truthiness: number != 0, non-empty string, any array; null is false.

import dreads.mem : Arena;

enum Op : ubyte
{
    num, // push consts[arg] (number)
    str, // push consts[arg] (string)
    nul,
    arr, // push consts[arg] (array literal)
    field, // push resolved field arg
    not,
    add,
    sub,
    mul,
    div,
    mod,
    pow,
    eq,
    ne,
    lt,
    gt,
    le,
    ge,
    in_,
    and,
    or
}

struct Ins
{
    Op op;
    uint arg;
}

enum VKind : ubyte
{
    num,
    str,
    nul,
    arr, // JSON array text (attribute) or literal array (consts)
}

struct FVal
{
    VKind kind;
    double num = 0;
    const(char)[] s; // str: RAW contents (escapes not decoded); arr: raw JSON "[..]"
    const(FVal)[] items; // literal arrays: their elements
    bool escaped; // str contains backslashes (decode before comparing)
}

/// A compiled filter.
struct Filter
{
    const(Ins)[] code;
    const(FVal)[] consts;
    const(const(char)[])[] fields; // distinct field names, by index
    uint maxDepth;
}

// ---------------------------------------------------------------------------
// compiler
// ---------------------------------------------------------------------------
private struct Parser
{
    const(char)[] src;
    size_t p;
    Arena* arena;
    Ins[] code;
    size_t ncode;
    FVal[] consts;
    size_t nconsts;
    const(char)[][] fields;
    size_t nfields;
    size_t errAt = size_t.max;
    int depth, maxDepth;

    void fail(size_t at) @nogc nothrow
    {
        if (errAt == size_t.max)
            errAt = at;
    }

    bool failed() const @nogc nothrow
    {
        return errAt != size_t.max;
    }

    void ws() @nogc nothrow
    {
        while (p < src.length && (src[p] == ' ' || src[p] == '\t' || src[p] == '\n' || src[p] == '\r'))
            p++;
    }

    static bool isIdent(char c) @nogc nothrow pure
    {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
    }

    /// Next token is keyword `kw` (not followed by an identifier char).
    bool kw(string k) @nogc nothrow
    {
        ws();
        if (p + k.length > src.length || src[p .. p + k.length] != k)
            return false;
        if (p + k.length < src.length && isIdent(src[p + k.length]))
            return false;
        p += k.length;
        return true;
    }

    bool sym(string k) @nogc nothrow
    {
        ws();
        if (p + k.length > src.length || src[p .. p + k.length] != k)
            return false;
        p += k.length;
        return true;
    }

    void emit(Op op, uint arg = 0) @nogc nothrow
    {
        if (ncode >= code.length)
        {
            auto n = arena.allocArray!Ins(code.length ? code.length * 2 : 32);
            n[0 .. ncode] = code[0 .. ncode];
            code = n;
        }
        code[ncode++] = Ins(op, arg);
        // stack depth tracking: binary ops pop 2 push 1, pushes +1, not keeps
        final switch (op)
        {
        case Op.num, Op.str, Op.nul, Op.arr, Op.field:
            depth++;
            if (depth > maxDepth)
                maxDepth = depth;
            break;
        case Op.not:
            break;
        case Op.add, Op.sub, Op.mul, Op.div, Op.mod, Op.pow, Op.eq, Op.ne, Op.lt,
                Op.gt, Op.le, Op.ge, Op.in_, Op.and, Op.or:
                depth--;
            break;
        }
    }

    uint addConst(FVal v) @nogc nothrow
    {
        if (nconsts >= consts.length)
        {
            auto n = arena.allocArray!FVal(consts.length ? consts.length * 2 : 16);
            n[0 .. nconsts] = consts[0 .. nconsts];
            consts = n;
        }
        consts[nconsts] = v;
        return cast(uint) nconsts++;
    }

    uint addField(const(char)[] name) @nogc nothrow
    {
        foreach (i; 0 .. nfields)
            if (fields[i] == name)
                return cast(uint) i;
        if (nfields >= fields.length)
        {
            auto n = arena.allocArray!(const(char)[])(fields.length ? fields.length * 2 : 8);
            n[0 .. nfields] = fields[0 .. nfields];
            fields = n;
        }
        fields[nfields] = name;
        return cast(uint) nfields++;
    }

    void expr() @nogc nothrow
    {
        andE();
        while (!failed())
        {
            if (kw("or") || sym("||"))
            {
                andE();
                emit(Op.or);
            }
            else
                break;
        }
    }

    void andE() @nogc nothrow
    {
        cmp();
        while (!failed())
        {
            if (kw("and") || sym("&&"))
            {
                cmp();
                emit(Op.and);
            }
            else
                break;
        }
    }

    void cmp() @nogc nothrow
    {
        add();
        while (!failed())
        {
            ws();
            Op op;
            if (sym("=="))
                op = Op.eq;
            else if (sym("!="))
                op = Op.ne;
            else if (sym("<="))
                op = Op.le;
            else if (sym(">="))
                op = Op.ge;
            else if (sym("<"))
                op = Op.lt;
            else if (sym(">"))
                op = Op.gt;
            else if (kw("in"))
                op = Op.in_;
            else
                break;
            add();
            emit(op);
        }
    }

    void add() @nogc nothrow
    {
        mul();
        while (!failed())
        {
            ws();
            if (sym("+"))
            {
                mul();
                emit(Op.add);
            }
            else if (p < src.length && src[p] == '-')
            {
                p++;
                mul();
                emit(Op.sub);
            }
            else
                break;
        }
    }

    void mul() @nogc nothrow
    {
        pow();
        while (!failed())
        {
            ws();
            if (p + 1 < src.length && src[p] == '*' && src[p + 1] == '*')
                break; // power, handled below
            if (sym("*"))
            {
                pow();
                emit(Op.mul);
            }
            else if (sym("/"))
            {
                pow();
                emit(Op.div);
            }
            else if (sym("%"))
            {
                pow();
                emit(Op.mod);
            }
            else
                break;
        }
    }

    void pow() @nogc nothrow
    {
        unary();
        if (!failed() && sym("**"))
        {
            pow(); // right-associative
            emit(Op.pow);
        }
    }

    void unary() @nogc nothrow
    {
        ws();
        immutable at = p;
        bool neg = false;
        if (sym("!") || kw("not"))
            neg = true;
        if (neg)
        {
            ws();
            // a single not: a second one is a syntax error (as on the wire)
            if ((p < src.length && src[p] == '!' && !(p + 1 < src.length && src[p + 1] == '='))
                    || (p + 3 <= src.length && src[p .. p + 3] == "not"
                        && (p + 3 == src.length || !isIdent(src[p + 3]))))
            {
                fail(at);
                return;
            }
        }
        primary();
        if (neg)
            emit(Op.not);
    }

    bool number(out double v) @nogc nothrow @trusted
    {
        import core.stdc.stdlib : strtod;

        immutable st = p;
        size_t q = p;
        if (q < src.length && src[q] == '-')
            q++;
        immutable ds = q;
        while (q < src.length && src[q] >= '0' && src[q] <= '9')
            q++;
        if (q == ds)
            return false;
        if (q < src.length && src[q] == '.')
        {
            q++;
            while (q < src.length && src[q] >= '0' && src[q] <= '9')
                q++;
        }
        if (q < src.length && (src[q] == 'e' || src[q] == 'E'))
        {
            immutable es = q + 1;
            size_t r = es;
            while (r < src.length && src[r] >= '0' && src[r] <= '9')
                r++;
            if (r == es)
            {
                // "25e-1": no signed exponent — error AT the sign (the wire
                // reports "near: -1")
                p = es;
                fail(es);
                return true;
            }
            q = r;
        }
        char[64] b = void;
        immutable len = q - st;
        if (len >= b.length)
        {
            fail(st);
            return true;
        }
        b[0 .. len] = src[st .. q];
        b[len] = 0;
        v = strtod(b.ptr, null);
        p = q;
        return true;
    }

    bool str(out FVal v) @nogc nothrow
    {
        if (p >= src.length || (src[p] != '"' && src[p] != '\''))
            return false;
        immutable qch = src[p];
        immutable st = ++p;
        bool esc = false;
        while (p < src.length && src[p] != qch)
        {
            if (src[p] == '\\')
            {
                esc = true;
                p++;
            }
            p++;
        }
        if (p >= src.length)
        {
            fail(st - 1);
            return true;
        }
        v.kind = VKind.str;
        v.s = src[st .. p];
        v.escaped = false; // verbatim: the wire does not decode literal escapes
        p++;
        return true;
    }

    /// A literal (number / string / null) inside an array literal.
    bool literal(out FVal v) @nogc nothrow
    {
        ws();
        double d;
        FVal sv;
        if (str(sv))
        {
            v = sv;
            return !failed();
        }
        if (kw("null"))
        {
            v.kind = VKind.nul;
            return true;
        }
        if (p < src.length && src[p] == '[')
        {
            fail(p); // nested array literals are a syntax error on the wire
            return false;
        }
        if (number(d))
        {
            v.kind = VKind.num;
            v.num = d;
            return !failed();
        }
        fail(p);
        return false;
    }

    bool arrLit(out FVal v) @nogc nothrow
    {
        immutable st = p;
        p++; // '['
        FVal[] items;
        size_t n = 0;
        ws();
        if (p < src.length && src[p] == ']')
            p++;
        else
            for (;;)
            {
                FVal it;
                if (!literal(it))
                    return false;
                if (n >= items.length)
                {
                    auto nn = arena.allocArray!FVal(items.length ? items.length * 2 : 8);
                    nn[0 .. n] = items[0 .. n];
                    items = nn;
                }
                items[n++] = it;
                ws();
                if (sym(","))
                    continue;
                if (sym("]"))
                    break;
                fail(p);
                return false;
            }
        v.kind = VKind.arr;
        v.items = items[0 .. n];
        v.s = src[st .. p];
        return true;
    }

    void primary() @nogc nothrow
    {
        ws();
        if (p >= src.length)
        {
            fail(p);
            return;
        }
        immutable c = src[p];
        if (c == '(')
        {
            p++;
            expr();
            if (!failed() && !sym(")"))
                fail(p);
            return;
        }
        if (c == '.')
        {
            immutable st = p++;
            immutable ns = p;
            while (p < src.length && isIdent(src[p]))
                p++;
            if (p == ns)
            {
                fail(st);
                return;
            }
            emit(Op.field, addField(src[ns .. p]));
            return;
        }
        FVal v;
        if (str(v))
        {
            if (!failed())
                emit(Op.str, addConst(v));
            return;
        }
        if (c == '[')
        {
            if (arrLit(v))
                emit(Op.arr, addConst(v));
            return;
        }
        if (kw("null"))
        {
            emit(Op.nul);
            return;
        }
        double d;
        if (number(d))
        {
            if (!failed())
            {
                FVal nv;
                nv.kind = VKind.num;
                nv.num = d;
                emit(Op.num, addConst(nv));
            }
            return;
        }
        fail(p);
    }
}

/// Compile `src`. On a syntax error returns false and sets `errAt` (byte offset
/// the wire's "near:" text starts from).
bool compileFilter(scope const(char)[] src, ref Arena arena, out Filter f, out size_t errAt) @nogc nothrow
{
    Parser ps;
    ps.src = src;
    ps.arena = &arena;
    ps.expr();
    ps.ws();
    if (!ps.failed() && ps.p != src.length)
        ps.fail(ps.p);
    if (!ps.failed() && ps.ncode == 0)
        ps.fail(0);
    if (ps.failed())
    {
        // the wire reports from the start of the offending expression when the
        // failure is a malformed leading term; otherwise from the error point
        errAt = ps.errAt;
        return false;
    }
    f.code = ps.code[0 .. ps.ncode];
    f.consts = ps.consts[0 .. ps.nconsts];
    f.fields = ps.fields[0 .. ps.nfields];
    f.maxDepth = cast(uint) ps.maxDepth;
    return true;
}

// ---------------------------------------------------------------------------
// JSON: top-level field extraction (one pass over the attribute text)
// ---------------------------------------------------------------------------
private void jws(scope const(char)[] s, ref size_t p) @nogc nothrow pure
{
    while (p < s.length && (s[p] == ' ' || s[p] == '\t' || s[p] == '\n' || s[p] == '\r'))
        p++;
}

/// Skip one JSON string at s[p] == '"'; false if malformed.
private bool jskipStr(scope const(char)[] s, ref size_t p, out bool esc) @nogc nothrow pure
{
    p++;
    while (p < s.length)
    {
        immutable c = s[p];
        if (c == '"')
        {
            p++;
            return true;
        }
        if (c == '\\')
        {
            esc = true;
            p += 2;
            continue;
        }
        if (cast(ubyte) c < 0x20)
            return false;
        p++;
    }
    return false;
}

/// Skip one JSON value; false if malformed. Depth-bounded.
private bool jskip(scope const(char)[] s, ref size_t p, int depth = 0) @nogc nothrow pure
{
    if (depth > 64)
        return false;
    jws(s, p);
    if (p >= s.length)
        return false;
    immutable c = s[p];
    if (c == '"')
    {
        bool e;
        return jskipStr(s, p, e);
    }
    if (c == '{' || c == '[')
    {
        immutable close = c == '{' ? '}' : ']';
        p++;
        jws(s, p);
        if (p < s.length && s[p] == close)
        {
            p++;
            return true;
        }
        for (;;)
        {
            if (c == '{')
            {
                jws(s, p);
                bool e;
                if (p >= s.length || s[p] != '"' || !jskipStr(s, p, e))
                    return false;
                jws(s, p);
                if (p >= s.length || s[p] != ':')
                    return false;
                p++;
            }
            if (!jskip(s, p, depth + 1))
                return false;
            jws(s, p);
            if (p < s.length && s[p] == ',')
            {
                p++;
                continue;
            }
            if (p < s.length && s[p] == close)
            {
                p++;
                return true;
            }
            return false;
        }
    }
    if (s.length - p >= 4 && (s[p .. p + 4] == "true" || s[p .. p + 4] == "null"))
    {
        p += 4;
        return true;
    }
    if (s.length - p >= 5 && s[p .. p + 5] == "false")
    {
        p += 5;
        return true;
    }
    // number
    immutable st = p;
    if (p < s.length && s[p] == '-')
        p++;
    while (p < s.length && ((s[p] >= '0' && s[p] <= '9') || s[p] == '.' || s[p] == 'e'
            || s[p] == 'E' || s[p] == '+' || s[p] == '-'))
        p++;
    return p > st;
}

/// Decode the JSON scalar / array at s[p] into `v` (objects -> false: invalid).
private bool jvalue(scope const(char)[] s, ref size_t p, out FVal v) @nogc nothrow @trusted
{
    import core.stdc.stdlib : strtod;

    jws(s, p);
    if (p >= s.length)
        return false;
    immutable c = s[p];
    if (c == '"')
    {
        immutable st = p + 1;
        bool esc;
        if (!jskipStr(s, p, esc))
            return false;
        v.kind = VKind.str;
        v.s = s[st .. p - 1];
        v.escaped = esc;
        return true;
    }
    if (c == '[')
    {
        immutable st = p;
        if (!jskip(s, p))
            return false;
        v.kind = VKind.arr;
        v.s = s[st .. p];
        return true;
    }
    if (c == '{')
        return false; // an object value is "invalid": the element is skipped
    if (s.length - p >= 4 && s[p .. p + 4] == "true")
    {
        p += 4;
        v.kind = VKind.num;
        v.num = 1;
        return true;
    }
    if (s.length - p >= 5 && s[p .. p + 5] == "false")
    {
        p += 5;
        v.kind = VKind.num;
        v.num = 0;
        return true;
    }
    if (s.length - p >= 4 && s[p .. p + 4] == "null")
    {
        p += 4;
        v.kind = VKind.nul;
        return true;
    }
    immutable st = p;
    if (!jskip(s, p))
        return false;
    char[64] b = void;
    immutable len = p - st;
    if (len == 0 || len >= b.length)
        return false;
    b[0 .. len] = s[st .. p];
    b[len] = 0;
    char* end;
    v.kind = VKind.num;
    v.num = strtod(b.ptr, &end);
    return end == b.ptr + len;
}

/// Raw JSON string contents equal to `name` (handles escapes conservatively:
/// an escaped key is decoded before comparing).
private bool keyEquals(scope const(char)[] raw, bool esc, scope const(char)[] name) @nogc nothrow
{
    if (!esc)
        return raw == name;
    char[256] b = void;
    size_t n;
    if (!unescape(raw, b[], n))
        return false;
    return b[0 .. n] == name;
}

/// Resolve every field of `f` from the JSON object `json` into `out_` (indexed
/// like f.fields). False if the text is not an object, or a field is missing or
/// holds an object — "the element is skipped".
bool resolveFields(ref const Filter f, scope const(char)[] json, FVal[] out_) @nogc nothrow
{
    if (f.fields.length == 0)
        return true;
    ubyte[64] found = 0;
    if (f.fields.length > found.length)
        return false;
    size_t p = 0, nfound = 0;
    jws(json, p);
    if (p >= json.length || json[p] != '{')
        return false;
    p++;
    jws(json, p);
    if (p < json.length && json[p] == '}')
        return false; // empty object: every named field is missing
    for (;;)
    {
        jws(json, p);
        if (p >= json.length || json[p] != '"')
            return false;
        immutable ks = p + 1;
        bool kesc;
        if (!jskipStr(json, p, kesc))
            return false;
        auto key = json[ks .. p - 1];
        jws(json, p);
        if (p >= json.length || json[p] != ':')
            return false;
        p++;
        bool wanted = false;
        foreach (i, fname; f.fields)
            if (!found[i] && keyEquals(key, kesc, fname))
            {
                if (!jvalue(json, p, out_[i]))
                    return false;
                found[i] = 1;
                nfound++;
                wanted = true;
                break;
            }
        if (!wanted && !jskip(json, p))
            return false;
        if (nfound == f.fields.length)
            return true;
        jws(json, p);
        if (p < json.length && json[p] == ',')
        {
            p++;
            continue;
        }
        return false; // '}' (or garbage) with some field still missing
    }
}

// ---------------------------------------------------------------------------
// evaluation
// ---------------------------------------------------------------------------
/// Attribute (JSON) string decoding AS THE WIRE DOES IT: a backslash makes the
/// next character literal — for every character. redis:8 decodes "a\"b" to a"b
/// but "\u0041" to "u0041" and "\n" to "n" (no \u / control-escape handling);
/// dreads matches that rather than full JSON (decision D1: the wire wins).
private bool unescape(scope const(char)[] raw, char[] dst, out size_t n) @nogc nothrow
{
    n = 0;
    for (size_t i = 0; i < raw.length; i++)
    {
        char c = raw[i];
        if (c == '\\' && i + 1 < raw.length)
        {
            c = raw[++i];
            // only \n \t \r are control escapes; \b \f \u and the rest are the
            // character itself (probed on redis:8)
            if (c == 'n')
                c = '\n';
            else if (c == 't')
                c = '\t';
            else if (c == 'r')
                c = '\r';
        }
        if (n >= dst.length)
            return false;
        dst[n++] = c;
    }
    return true;
}

/// Decoded bytes of a string value (into `buf` when it has escapes).
private const(char)[] strBytes(ref const FVal v, char[] buf) @nogc nothrow
{
    if (!v.escaped)
        return v.s;
    size_t n;
    if (!unescape(v.s, buf, n))
        return v.s;
    return buf[0 .. n];
}

private double toNum(ref const FVal v) @nogc nothrow @trusted
{
    final switch (v.kind)
    {
    case VKind.num:
        return v.num;
    case VKind.nul, VKind.arr:
        return 0;
    case VKind.str:
        import core.stdc.stdlib : strtod;

        char[256] b = void;
        auto s = strBytes(v, b[]);
        if (s.length == 0 || s.length >= 255)
            return 0;
        char[256] z = void;
        z[0 .. s.length] = s[];
        z[s.length] = 0;
        char* end;
        immutable d = strtod(z.ptr, &end);
        return end == z.ptr + s.length ? d : 0; // only a FULLY numeric string converts
    }
}

private bool truthy(ref const FVal v) @nogc nothrow
{
    final switch (v.kind)
    {
    case VKind.num:
        return v.num != 0;
    case VKind.str:
        return v.s.length != 0;
    case VKind.arr:
        return true;
    case VKind.nul:
        return false;
    }
}

/// Iterate the elements of an array value (literal items or JSON text).
private bool forEachItem(ref const FVal arr, scope bool delegate(ref const FVal) @nogc nothrow fn) @nogc nothrow
{
    if (arr.items.length || arr.s.length == 0 || arr.s[0] != '[')
    {
        foreach (ref it; arr.items)
            if (fn(it))
                return true;
        return false;
    }
    auto s = arr.s;
    size_t p = 1;
    jws(s, p);
    if (p < s.length && s[p] == ']')
        return false;
    for (;;)
    {
        FVal it;
        if (!jvalue(s, p, it))
        {
            // an object element can't equal anything: skip it
            if (!jskip(s, p))
                return false;
        }
        else if (fn(it))
            return true;
        jws(s, p);
        if (p < s.length && s[p] == ',')
        {
            p++;
            continue;
        }
        return false;
    }
}

private bool equalVals(ref const FVal a, ref const FVal b) @nogc nothrow
{
    if (a.kind == VKind.nul || b.kind == VKind.nul)
        return a.kind == b.kind;
    if (a.kind == VKind.str && b.kind == VKind.str)
    {
        char[256] ba = void, bb = void;
        return strBytes(a, ba[]) == strBytes(b, bb[]);
    }
    return toNum(a) == toNum(b); // arrays count as 0 (no deep comparison)
}

private bool inVals(ref const FVal a, ref const FVal b) @nogc nothrow
{
    if (b.kind == VKind.arr)
        return forEachItem(b, (ref const FVal x) @nogc nothrow => equalVals(a, x));
    if (a.kind == VKind.str && b.kind == VKind.str)
    {
        import std.algorithm.searching : canFind;

        char[256] ba = void, bb = void;
        auto needle = strBytes(a, ba[]);
        auto hay = strBytes(b, bb[]);
        return needle.length == 0 || hay.canFind(needle);
    }
    return false;
}

private FVal numV(double d) @nogc nothrow pure
{
    FVal v;
    v.kind = VKind.num;
    v.num = d;
    return v;
}

/// Evaluate a compiled filter against one element's attribute JSON. `stack` must
/// have f.maxDepth slots, `fields` f.fields.length.
bool evalFilter(ref const Filter f, scope const(char)[] attr, FVal[] stack, FVal[] fields) @nogc nothrow @trusted
{
    import core.stdc.math : fmod, powf = pow;

    if (attr.length == 0)
        return false; // no attributes: never matches
    if (!resolveFields(f, attr, fields))
        return false;
    size_t sp = 0;
    foreach (ref ins; f.code)
    {
        final switch (ins.op)
        {
        case Op.num, Op.str, Op.arr:
            stack[sp++] = f.consts[ins.arg];
            break;
        case Op.nul:
            stack[sp].kind = VKind.nul;
            sp++;
            break;
        case Op.field:
            stack[sp++] = fields[ins.arg];
            break;
        case Op.not:
            stack[sp - 1] = numV(truthy(stack[sp - 1]) ? 0 : 1);
            break;
        case Op.add, Op.sub, Op.mul, Op.div, Op.mod, Op.pow, Op.lt, Op.gt, Op.le, Op.ge:
            {
                immutable b = toNum(stack[--sp]);
                immutable a = toNum(stack[sp - 1]);
                double r;
                switch (ins.op)
                {
                case Op.add:
                    r = a + b;
                    break;
                case Op.sub:
                    r = a - b;
                    break;
                case Op.mul:
                    r = a * b;
                    break;
                case Op.div:
                    r = a / b;
                    break;
                case Op.mod:
                    r = fmod(a, b);
                    break;
                case Op.pow:
                    r = powf(a, b);
                    break;
                case Op.lt:
                    r = a < b ? 1 : 0;
                    break;
                case Op.gt:
                    r = a > b ? 1 : 0;
                    break;
                case Op.le:
                    r = a <= b ? 1 : 0;
                    break;
                default: // ge
                    r = a >= b ? 1 : 0;
                    break;
                }
                stack[sp - 1] = numV(r);
                break;
            }
        case Op.eq, Op.ne:
            {
                immutable e = equalVals(stack[sp - 2], stack[sp - 1]);
                sp--;
                stack[sp - 1] = numV((ins.op == Op.eq) == e ? 1 : 0);
                break;
            }
        case Op.in_:
            {
                immutable r = inVals(stack[sp - 2], stack[sp - 1]);
                sp--;
                stack[sp - 1] = numV(r ? 1 : 0);
                break;
            }
        case Op.and, Op.or:
            {
                immutable b = truthy(stack[sp - 1]);
                immutable a = truthy(stack[sp - 2]);
                sp--;
                stack[sp - 1] = numV((ins.op == Op.and ? (a && b) : (a || b)) ? 1 : 0);
                break;
            }
        }
    }
    return sp == 1 && truthy(stack[0]);
}
