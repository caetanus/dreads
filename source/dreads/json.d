module dreads.json;

// RedisJSON values (F6): the in-memory tree, the parser and the serializer.
// In-house; the observable behaviour (number formats, error texts and their
// line/column, key order after a deletion, escapes) follows redis:8 as a black
// box (FT-PLAN.md "F6"):
//
// - numbers: integers that fit i64 (or u64) stay integers; anything with a
//   fraction or an exponent is a double, printed as the SHORTEST decimal that
//   round-trips — "1.0", "100000.0", "1e16", "1e-7", "2.5e20", "-0.0";
// - an object keeps insertion order; deleting a key moves the LAST key into its
//   slot (redis:8 reorders that way);
// - strings: \" \\ \b \f \n \r \t, other controls as \u00XX, the rest raw;
// - FPHA arrays (BF16/FP16/FP32/FP64): numbers narrowed to the type, printed
//   with the shortest decimal for that precision.

import core.stdc.stdlib : malloc, calloc, realloc, free, strtod;
import core.stdc.string : memcpy, memcmp;
import core.stdc.stdio : snprintf;
import dreads.mem : ByteBuffer;

enum JK : ubyte
{
    nul,
    boolean,
    i64,
    u64,
    f64,
    str,
    arr,
    obj,
}

/// FPHA element type of a homogeneous float array (none = a plain array).
enum FP : ubyte
{
    none,
    bf16,
    fp16,
    fp32,
    fp64,
}

struct JNode
{
    JK k;
    FP fp; // arr: FPHA type (its numbers are narrowed to it)
    bool b;
    // arr: redis:8's compact form — an array parsed as numbers all of one
    // kind (or FPHA-typed) keeps it until a different value goes in
    bool compact;
    JK ck; // the compact kind (i64 / f64)
    union
    {
        long i;
        ulong u;
        double d;
    }

    const(char)[] s; // str (malloc'd)
    JNode** items; // arr / obj values
    const(char)[]* keys; // obj keys (malloc'd), parallel to items
    uint n, cap;

    JNode*[] list() const @nogc nothrow pure @trusted
    {
        return (cast(JNode**) items)[0 .. n];
    }

    bool isNum() const @nogc nothrow pure @safe
    {
        return k == JK.i64 || k == JK.u64 || k == JK.f64;
    }

    double num() const @nogc nothrow pure @safe
    {
        return k == JK.i64 ? cast(double) i : k == JK.u64 ? cast(double) u : d;
    }
}

// ---------------------------------------------------------------- construction

JNode* jnew(JK k) @nogc nothrow @trusted
{
    auto n = cast(JNode*) calloc(1, JNode.sizeof);
    assert(n !is null, "out of memory");
    n.k = k;
    return n;
}

JNode* jnull() @nogc nothrow
{
    return jnew(JK.nul);
}

JNode* jbool(bool v) @nogc nothrow
{
    auto n = jnew(JK.boolean);
    n.b = v;
    return n;
}

JNode* jint(long v) @nogc nothrow
{
    auto n = jnew(JK.i64);
    n.i = v;
    return n;
}

JNode* jdouble(double v) @nogc nothrow
{
    auto n = jnew(JK.f64);
    n.d = v;
    return n;
}

const(char)[] jdup(scope const(char)[] s) @nogc nothrow @trusted
{
    auto p = cast(char*) malloc(s.length ? s.length : 1);
    assert(p !is null, "out of memory");
    memcpy(p, s.ptr, s.length);
    return p[0 .. s.length];
}

JNode* jstr(scope const(char)[] s) @nogc nothrow
{
    auto n = jnew(JK.str);
    n.s = jdup(s);
    return n;
}

private void grow(JNode* c, uint want) @nogc nothrow @trusted
{
    if (want <= c.cap)
        return;
    uint nc = c.cap ? c.cap * 2 : 4;
    while (nc < want)
        nc *= 2;
    c.items = cast(JNode**) realloc(c.items, nc * (JNode*).sizeof);
    assert(c.items !is null, "out of memory");
    if (c.k == JK.obj)
    {
        c.keys = cast(const(char)[]*) realloc(c.keys, nc * (const(char)[]).sizeof);
        assert(c.keys !is null, "out of memory");
    }
    c.cap = nc;
}

void arrPush(JNode* a, JNode* v) @nogc nothrow @trusted
{
    grow(a, a.n + 1);
    a.items[a.n++] = v;
}

void arrInsert(JNode* a, size_t at, JNode* v) @nogc nothrow @trusted
{
    grow(a, a.n + 1);
    foreach_reverse (j; at .. a.n)
        a.items[j + 1] = a.items[j];
    a.items[at] = v;
    a.n++;
}

/// Remove item `at` (order kept); returns it (the caller owns it).
JNode* arrRemove(JNode* a, size_t at) @nogc nothrow @trusted
{
    auto v = a.items[at];
    foreach (j; at .. a.n - 1)
        a.items[j] = a.items[j + 1];
    a.n--;
    return v;
}

int objFind(const(JNode)* o, scope const(char)[] key) @nogc nothrow @trusted
{
    foreach (j; 0 .. o.n)
        if (o.keys[j] == key)
            return cast(int) j;
    return -1;
}

/// Set o[key] = v (replacing in place, else appended). Frees a replaced value.
void objSet(JNode* o, scope const(char)[] key, JNode* v) @nogc nothrow @trusted
{
    immutable at = objFind(o, key);
    if (at >= 0)
    {
        jfree(o.items[at]);
        o.items[at] = v;
        return;
    }
    grow(o, o.n + 1);
    o.keys[o.n] = jdup(key);
    o.items[o.n] = v;
    o.n++;
}

/// Delete o[key]: the last entry moves into its slot (redis:8's order).
bool objDel(JNode* o, scope const(char)[] key) @nogc nothrow @trusted
{
    immutable at = objFind(o, key);
    if (at < 0)
        return false;
    objDelAt(o, at);
    return true;
}

void objDelAt(JNode* o, size_t at) @nogc nothrow @trusted
{
    jfree(o.items[at]);
    free(cast(void*) o.keys[at].ptr);
    immutable last = o.n - 1;
    if (at != last)
    {
        o.items[at] = o.items[last];
        o.keys[at] = o.keys[last];
    }
    o.n--;
}

void jfree(JNode* n) @nogc nothrow @trusted
{
    if (n is null)
        return;
    final switch (n.k)
    {
    case JK.nul, JK.boolean, JK.i64, JK.u64, JK.f64:
        break;
    case JK.str:
        free(cast(void*) n.s.ptr);
        break;
    case JK.arr:
        foreach (c; n.list)
            jfree(c);
        free(n.items);
        break;
    case JK.obj:
        foreach (j; 0 .. n.n)
        {
            jfree(n.items[j]);
            free(cast(void*) n.keys[j].ptr);
        }
        free(n.items);
        free(n.keys);
        break;
    }
    free(n);
}

/// Release a node's children but keep the node (CLEAR / replacement in place).
void jclearChildren(JNode* n) @nogc nothrow @trusted
{
    if (n.k == JK.arr)
    {
        foreach (c; n.list)
            jfree(c);
        n.n = 0;
    }
    else if (n.k == JK.obj)
    {
        foreach (j; 0 .. n.n)
        {
            jfree(n.items[j]);
            free(cast(void*) n.keys[j].ptr);
        }
        n.n = 0;
    }
}

JNode* jcopy(const(JNode)* n) @nogc nothrow @trusted
{
    auto c = jnew(n.k);
    c.fp = n.fp;
    c.b = n.b;
    c.compact = n.compact;
    c.ck = n.ck;
    c.u = n.u;
    final switch (n.k)
    {
    case JK.nul, JK.boolean, JK.i64, JK.u64, JK.f64:
        break;
    case JK.str:
        c.s = jdup(n.s);
        break;
    case JK.arr:
        grow(c, n.n);
        foreach (j; 0 .. n.n)
            c.items[j] = jcopy(n.items[j]);
        c.n = n.n;
        break;
    case JK.obj:
        grow(c, n.n);
        foreach (j; 0 .. n.n)
        {
            c.items[j] = jcopy(n.items[j]);
            c.keys[j] = jdup(n.keys[j]);
        }
        c.n = n.n;
        break;
    }
    return c;
}

/// Move `src`'s content into `dst` (dst's old content freed; src's shell freed).
void jreplace(JNode* dst, JNode* src) @nogc nothrow @trusted
{
    // free dst's payload
    final switch (dst.k)
    {
    case JK.nul, JK.boolean, JK.i64, JK.u64, JK.f64:
        break;
    case JK.str:
        free(cast(void*) dst.s.ptr);
        break;
    case JK.arr:
        foreach (c; dst.list)
            jfree(c);
        free(dst.items);
        break;
    case JK.obj:
        foreach (j; 0 .. dst.n)
        {
            jfree(dst.items[j]);
            free(cast(void*) dst.keys[j].ptr);
        }
        free(dst.items);
        free(dst.keys);
        break;
    }
    *dst = *src;
    free(src);
}

/// Deep equality (ARRINDEX): numbers compare by value across int/float.
bool jequal(const(JNode)* a, const(JNode)* b) @nogc nothrow @trusted
{
    if (a.isNum && b.isNum)
    {
        if (a.k == JK.f64 || b.k == JK.f64)
            return a.num == b.num;
        if (a.k == b.k)
            return a.u == b.u;
        return a.k == JK.i64 ? (a.i >= 0 && cast(ulong) a.i == b.u) : (b.i >= 0 && cast(ulong) b.i == a.u);
    }
    if (a.k != b.k)
        return false;
    final switch (a.k)
    {
    case JK.nul:
        return true;
    case JK.boolean:
        return a.b == b.b;
    case JK.i64, JK.u64, JK.f64:
        return false;
    case JK.str:
        return a.s == b.s;
    case JK.arr:
        if (a.n != b.n)
            return false;
        foreach (j; 0 .. a.n)
            if (!jequal(a.items[j], b.items[j]))
                return false;
        return true;
    case JK.obj:
        if (a.n != b.n)
            return false;
        foreach (j; 0 .. a.n)
        {
            immutable at = objFind(b, a.keys[j]);
            if (at < 0 || !jequal(a.items[j], b.items[at]))
                return false;
        }
        return true;
    }
}

// ---------------------------------------------------------------- parser

/// A parse failure: redis:8's message, "at line L column C" appended.
struct JErr
{
    char[160] b;
    size_t n;

    void set(scope const(char)[] msg, size_t line, size_t col) @nogc nothrow @trusted
    {
        immutable k = snprintf(b.ptr, b.length, "%.*s at line %zu column %zu",
                cast(int) msg.length, msg.ptr, line, col);
        n = k < b.length ? k : b.length - 1;
    }

    void raw(scope const(char)[] msg) @nogc nothrow @trusted
    {
        n = msg.length < b.length ? msg.length : b.length;
        b[0 .. n] = msg[0 .. n];
    }

    const(char)[] text() const @nogc nothrow @safe return
    {
        return b[0 .. n];
    }
}

enum JSON_MAX_DEPTH = 128;

private struct JParser
{
    const(char)[] s;
    size_t p;
    JErr* e;
    bool failed;
    FP fpha;

    /// The error at byte index `at` (1-based column within its line).
    void failAt(scope const(char)[] msg, size_t at) @nogc nothrow
    {
        if (failed)
            return;
        failed = true;
        size_t line = 1, ls = 0;
        immutable lim = at < s.length ? at : s.length;
        foreach (k; 0 .. lim)
            if (s[k] == '\n')
            {
                line++;
                ls = k + 1;
            }
        // EOF: the column of the last byte (redis:8: "column <len>")
        immutable col = at >= s.length ? (s.length - ls) : (at - ls + 1);
        e.set(msg, line, col);
    }

    void failEof(scope const(char)[] msg) @nogc nothrow
    {
        failAt(msg, s.length);
    }

    void ws() @nogc nothrow
    {
        while (p < s.length && (s[p] == ' ' || s[p] == '\t' || s[p] == '\n' || s[p] == '\r'))
            p++;
    }

    JNode* value(int depth) @nogc nothrow
    {
        ws();
        if (p >= s.length)
        {
            failEof("EOF while parsing a value");
            return null;
        }
        immutable c = s[p];
        switch (c)
        {
        case '{':
            return object(depth);
        case '[':
            return array(depth);
        case '"':
            {
                char[] buf;
                if (!str(buf))
                    return null;
                auto n = jnew(JK.str);
                n.s = buf;
                return n;
            }
        case 't':
            return ident("true", jbool(true));
        case 'f':
            return ident("false", jbool(false));
        case 'n':
            return ident("null", jnull());
        case '-':
        case '0': .. case '9':
            return number();
        default:
            failAt("expected value", p);
            return null;
        }
    }

    JNode* ident(string word, JNode* v) @nogc nothrow
    {
        foreach (k, ch; word)
        {
            if (p + k >= s.length)
            {
                jfree(v);
                failEof("EOF while parsing a value");
                return null;
            }
            if (s[p + k] != ch)
            {
                jfree(v);
                failAt("expected ident", p + k);
                return null;
            }
        }
        p += word.length;
        return v;
    }

    JNode* number() @nogc nothrow @trusted
    {
        immutable st = p;
        bool neg;
        if (s[p] == '-')
        {
            neg = true;
            p++;
        }
        if (p >= s.length)
        {
            failEof("EOF while parsing a value");
            return null;
        }
        if (!(s[p] >= '0' && s[p] <= '9'))
        {
            failAt("invalid number", p);
            return null;
        }
        bool isFloat;
        if (s[p] == '0')
        {
            p++;
            if (p < s.length && s[p] >= '0' && s[p] <= '9')
            {
                failAt("invalid number", p);
                return null;
            }
        }
        else
            while (p < s.length && s[p] >= '0' && s[p] <= '9')
                p++;
        if (p < s.length && s[p] == '.')
        {
            isFloat = true;
            p++;
            if (p >= s.length)
            {
                failEof("EOF while parsing a value");
                return null;
            }
            if (!(s[p] >= '0' && s[p] <= '9'))
            {
                failAt("invalid number", p);
                return null;
            }
            while (p < s.length && s[p] >= '0' && s[p] <= '9')
                p++;
        }
        if (p < s.length && (s[p] == 'e' || s[p] == 'E'))
        {
            isFloat = true;
            p++;
            if (p < s.length && (s[p] == '+' || s[p] == '-'))
                p++;
            if (p >= s.length)
            {
                failEof("EOF while parsing a value");
                return null;
            }
            if (!(s[p] >= '0' && s[p] <= '9'))
            {
                failAt("invalid number", p);
                return null;
            }
            while (p < s.length && s[p] >= '0' && s[p] <= '9')
                p++;
        }
        auto t = s[st .. p];
        if (!isFloat)
        {
            // an integer: i64, else u64 (positive), else a double
            ulong acc = 0;
            bool over;
            foreach (ch; t[neg ? 1 : 0 .. $])
            {
                immutable dgt = ch - '0';
                if (acc > (ulong.max - dgt) / 10)
                {
                    over = true;
                    break;
                }
                acc = acc * 10 + dgt;
            }
            if (!over)
            {
                if (!neg)
                {
                    if (acc <= long.max)
                        return jint(cast(long) acc);
                    auto n = jnew(JK.u64);
                    n.u = acc;
                    return n;
                }
                if (acc <= cast(ulong) long.max + 1)
                {
                    if (acc == 0)
                        return jdouble(-0.0); // "-0" is a double
                    return jint(acc == cast(ulong) long.max + 1 ? long.min : -cast(long) acc);
                }
            }
        }
        char[400] nb = void;
        if (t.length >= nb.length)
        {
            failAt("number out of range", p - 1);
            return null;
        }
        nb[0 .. t.length] = t[];
        nb[t.length] = 0;
        immutable d = strtod(nb.ptr, null);
        if (d == double.infinity || d == -double.infinity)
        {
            failAt("number out of range", p - 1);
            return null;
        }
        return jdouble(d);
    }

    static int hexv(char c) @nogc nothrow pure @safe
    {
        return c >= '0' && c <= '9' ? c - '0' : c >= 'a' && c <= 'f' ? c - 'a' + 10
            : c >= 'A' && c <= 'F' ? c - 'A' + 10 : -1;
    }

    bool hex4(out uint v) @nogc nothrow
    {
        v = 0;
        foreach (k; 0 .. 4)
        {
            if (p >= s.length)
            {
                failEof("EOF while parsing a string");
                return false;
            }
            immutable h = hexv(s[p]);
            if (h < 0)
            {
                failAt("invalid escape", p);
                return false;
            }
            v = v * 16 + h;
            p++;
        }
        return true;
    }

    /// A string at '"' (unescaped into a malloc'd buffer).
    bool str(out char[] o) @nogc nothrow @trusted
    {
        p++; // '"'
        size_t cap = 16, n = 0;
        auto b = cast(char*) malloc(cap);
        void put(char c)
        {
            if (n == cap)
            {
                cap *= 2;
                b = cast(char*) realloc(b, cap);
            }
            b[n++] = c;
        }

        void putCp(uint cp)
        {
            if (cp < 0x80)
                put(cast(char) cp);
            else if (cp < 0x800)
            {
                put(cast(char)(0xC0 | (cp >> 6)));
                put(cast(char)(0x80 | (cp & 0x3F)));
            }
            else if (cp < 0x10000)
            {
                put(cast(char)(0xE0 | (cp >> 12)));
                put(cast(char)(0x80 | ((cp >> 6) & 0x3F)));
                put(cast(char)(0x80 | (cp & 0x3F)));
            }
            else
            {
                put(cast(char)(0xF0 | (cp >> 18)));
                put(cast(char)(0x80 | ((cp >> 12) & 0x3F)));
                put(cast(char)(0x80 | ((cp >> 6) & 0x3F)));
                put(cast(char)(0x80 | (cp & 0x3F)));
            }
        }

        for (;;)
        {
            if (p >= s.length)
            {
                free(b);
                failEof("EOF while parsing a string");
                return false;
            }
            immutable c = s[p];
            if (c == '"')
            {
                p++;
                o = b[0 .. n];
                return true;
            }
            if (cast(ubyte) c < 0x20)
            {
                free(b);
                failAt("control character (\\u0000-\\u001F) found while parsing a string", p);
                return false;
            }
            if (c != '\\')
            {
                put(c);
                p++;
                continue;
            }
            p++;
            if (p >= s.length)
            {
                free(b);
                failEof("EOF while parsing a string");
                return false;
            }
            immutable esc = s[p++];
            switch (esc)
            {
            case '"':
                put('"');
                break;
            case '\\':
                put('\\');
                break;
            case '/':
                put('/');
                break;
            case 'b':
                put('\b');
                break;
            case 'f':
                put('\f');
                break;
            case 'n':
                put('\n');
                break;
            case 'r':
                put('\r');
                break;
            case 't':
                put('\t');
                break;
            case 'u':
                {
                    uint cp;
                    if (!hex4(cp))
                    {
                        free(b);
                        return false;
                    }
                    if (cp >= 0xD800 && cp <= 0xDBFF)
                    {
                        // a high surrogate wants \uDC00..\uDFFF next
                        if (p >= s.length)
                        {
                            free(b);
                            failEof("EOF while parsing a string");
                            return false;
                        }
                        if (s[p] != '\\')
                        {
                            free(b);
                            failAt("unexpected end of hex escape", p);
                            return false;
                        }
                        p++;
                        if (p >= s.length)
                        {
                            free(b);
                            failEof("EOF while parsing a string");
                            return false;
                        }
                        if (s[p] != 'u')
                        {
                            free(b);
                            failAt("unexpected end of hex escape", p);
                            return false;
                        }
                        p++;
                        uint lo;
                        if (!hex4(lo))
                        {
                            free(b);
                            return false;
                        }
                        if (lo < 0xDC00 || lo > 0xDFFF)
                        {
                            free(b);
                            failAt("lone leading surrogate in hex escape", p - 1);
                            return false;
                        }
                        cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                    }
                    else if (cp >= 0xDC00 && cp <= 0xDFFF)
                    {
                        free(b);
                        failAt("lone leading surrogate in hex escape", p - 1);
                        return false;
                    }
                    putCp(cp);
                    break;
                }
            default:
                free(b);
                failAt("invalid escape", p - 1);
                return false;
            }
        }
    }

    JNode* array(int depth) @nogc nothrow
    {
        if (depth >= JSON_MAX_DEPTH)
        {
            failAt("recursion limit exceeded", p);
            return null;
        }
        p++; // '['
        auto a = jnew(JK.arr);
        ws();
        if (p >= s.length)
        {
            jfree(a);
            failEof("EOF while parsing a list");
            return null;
        }
        if (s[p] == ']')
        {
            p++;
            if (fpha != FP.none)
                a.fp = fpha;
            return a;
        }
        bool typed = fpha != FP.none; // FPHA: numbers narrow while only numbers came
        for (;;)
        {
            auto v = value(depth + 1);
            if (v is null)
            {
                jfree(a);
                return null;
            }
            if (typed)
            {
                if (v.isNum)
                {
                    if (fphaOutOfRange(v.num, fpha))
                    {
                        jfree(v);
                        jfree(a);
                        static immutable string[5] nm = ["", "BF16", "F16", "F32", "F64"];
                        char[48] mb = void;
                        immutable k = snprintf(mb.ptr, mb.length, "value out of range for %s",
                                nm[fpha].ptr);
                        failAt(mb[0 .. k], p);
                        return null;
                    }
                    immutable d = narrow(v.num, fpha);
                    v.k = JK.f64;
                    v.d = d;
                }
                else
                    typed = false;
            }
            arrPush(a, v);
            ws();
            if (p >= s.length)
            {
                jfree(a);
                failEof("EOF while parsing a list");
                return null;
            }
            if (s[p] == ',')
            {
                p++;
                ws();
                if (p < s.length && s[p] == ']')
                {
                    jfree(a);
                    failAt("trailing comma", p);
                    return null;
                }
                continue;
            }
            if (s[p] == ']')
            {
                p++;
                if (typed)
                {
                    a.fp = fpha;
                    a.compact = true;
                    a.ck = JK.f64;
                }
                else if (fpha == FP.none)
                {
                    immutable k0 = a.items[0].k;
                    bool same = k0 == JK.i64 || k0 == JK.f64;
                    foreach (c; a.list)
                        if (c.k != k0)
                            same = false;
                    if (same)
                    {
                        a.compact = true;
                        a.ck = k0;
                    }
                }
                return a;
            }
            jfree(a);
            failAt("expected `,` or `]`", p);
            return null;
        }
    }

    JNode* object(int depth) @nogc nothrow @trusted
    {
        if (depth >= JSON_MAX_DEPTH)
        {
            failAt("recursion limit exceeded", p);
            return null;
        }
        p++; // '{'
        auto o = jnew(JK.obj);
        ws();
        if (p >= s.length)
        {
            jfree(o);
            failEof("EOF while parsing an object");
            return null;
        }
        if (s[p] == '}')
        {
            p++;
            return o;
        }
        for (;;)
        {
            ws();
            if (p >= s.length)
            {
                jfree(o);
                failEof("EOF while parsing an object");
                return null;
            }
            if (s[p] != '"')
            {
                jfree(o);
                failAt(s[p] == '}' ? "trailing comma" : "key must be a string", p);
                return null;
            }
            char[] key;
            if (!str(key))
            {
                jfree(o);
                return null;
            }
            ws();
            if (p >= s.length)
            {
                free(key.ptr);
                jfree(o);
                failEof("EOF while parsing an object");
                return null;
            }
            if (s[p] != ':')
            {
                free(key.ptr);
                jfree(o);
                failAt("expected `:`", p);
                return null;
            }
            p++;
            auto v = value(depth + 1);
            if (v is null)
            {
                free(key.ptr);
                jfree(o);
                return null;
            }
            objSet(o, key, v);
            free(key.ptr);
            ws();
            if (p >= s.length)
            {
                jfree(o);
                failEof("EOF while parsing an object");
                return null;
            }
            if (s[p] == ',')
            {
                p++;
                continue;
            }
            if (s[p] == '}')
            {
                p++;
                return o;
            }
            jfree(o);
            failAt("expected `,` or `}`", p);
            return null;
        }
    }
}

/// Parse a whole JSON text (trailing blanks allowed). null + `e` on failure.
JNode* jparse(scope const(char)[] text, ref JErr e, FP fpha = FP.none) @nogc nothrow
{
    JParser ps;
    ps.s = text;
    ps.e = &e;
    ps.fpha = fpha;
    auto v = ps.value(0);
    if (v is null)
        return null;
    ps.ws();
    if (ps.p < text.length)
    {
        jfree(v);
        ps.failAt("trailing characters", ps.p);
        return null;
    }
    return v;
}

// ---------------------------------------------------------------- FPHA

/// Narrow a homogeneous numeric array to `fp` (a mixed one stays plain). Out
/// of range values fail the parse in redis:8 — handled by the caller's check.
void applyFpha(JNode* a, FP fp) @nogc nothrow
{
    if (a.n == 0)
    {
        a.fp = fp;
        return;
    }
    bool allNum = true;
    foreach (c; a.list)
        if (!c.isNum)
            allNum = false;
    if (!allNum)
    {
        // a mixed array stays plain, its integers become doubles
        foreach (c; a.list)
            if (c.k == JK.i64 || c.k == JK.u64)
            {
                immutable d = c.num;
                c.k = JK.f64;
                c.d = d;
            }
        return;
    }
    foreach (c; a.list)
    {
        immutable d = narrow(c.num, fp);
        c.k = JK.f64;
        c.d = d;
    }
    a.fp = fp;
}

/// The value as the FPHA type holds it.
double narrow(double d, FP fp) @nogc nothrow
{
    final switch (fp)
    {
    case FP.none, FP.fp64:
        return d;
    case FP.fp32:
        return cast(double) cast(float) d;
    case FP.bf16:
        return roundBits(d, 8, -133);
    case FP.fp16:
        return halfRound(d);
    }
}

/// Is `d` beyond the type's range (redis:8: "value out of range for F32")?
bool fphaOutOfRange(double d, FP fp) @nogc nothrow
{
    final switch (fp)
    {
    case FP.none, FP.fp64:
        return false;
    case FP.fp32:
        return d > float.max || d < -float.max;
    case FP.bf16:
        return false;
    case FP.fp16:
        return d > 65504.0 || d < -65504.0;
    }
}

/// Round to `prec` significant bits (ties to even), the ulp never below
/// 2^minUlp (subnormals), as a double.
double roundBits(double d, int prec, int minUlp) @nogc nothrow @trusted
{
    import core.stdc.math : frexp, ldexp, nearbyint, fabs;

    if (d != d || d == 0)
        return d;
    immutable a = fabs(d);
    int ex;
    frexp(a, &ex); // a = m * 2^ex, m in [0.5, 1)
    int q = ex - prec;
    if (q < minUlp)
        q = minUlp;
    immutable r = ldexp(nearbyint(ldexp(a, -q)), q);
    return d < 0 ? -r : r;
}

/// Round to the nearest IEEE half (11 significant bits, ulp >= 2^-24).
double halfRound(double d) @nogc nothrow
{
    return roundBits(d, 11, -24);
}

// ---------------------------------------------------------------- serializer

/// Shortest decimal digits of `d` that round-trip at `prec` (64, 32, 16-bit
/// half, 16-bit bfloat): digits in `dig`, decimal exponent `e10` so that the
/// value is 0.DIGITS x 10^e10. Returns the digit count.
private size_t shortestDigits(double d, FP fp, ref char[32] dig, out int e10) @nogc nothrow @trusted
{
    import core.stdc.stdlib : atoi;

    char[48] buf = void;
    foreach (prec; 1 .. 18)
    {
        immutable k = snprintf(buf.ptr, buf.length, "%.*e", prec - 1, d);
        immutable back = strtod(buf.ptr, null);
        bool ok;
        final switch (fp)
        {
        case FP.none, FP.fp64:
            ok = back == d;
            break;
        case FP.fp32:
            ok = cast(float) back == cast(float) d;
            break;
        case FP.fp16:
            ok = halfRound(back) == d;
            break;
        case FP.bf16:
            ok = roundBits(back, 8, -133) == d;
            break;
        }
        if (!ok && prec < 17)
            continue;
        // "d.ddde±x"
        size_t n = 0;
        size_t q = 0;
        if (buf[q] == '-')
            q++;
        while (q < k && buf[q] != 'e')
        {
            if (buf[q] != '.')
                dig[n++] = buf[q];
            q++;
        }
        immutable ex = atoi(buf.ptr + q + 1);
        // trim trailing zeros
        while (n > 1 && dig[n - 1] == '0')
            n--;
        e10 = ex + 1;
        return n;
    }
    assert(0);
}

/// redis:8's double text (Rust's shortest form): see the module comment.
const(char)[] fmtJsonDouble(return ref char[64] o, double d, FP fp = FP.none) @nogc nothrow @trusted
{
    import core.stdc.math : signbit;

    size_t n = 0;
    if (d != d)
    {
        o[0 .. 3] = "NaN";
        return o[0 .. 3];
    }
    if (d == double.infinity || d == -double.infinity)
    {
        auto t = d > 0 ? "inf" : "-inf";
        o[0 .. t.length] = t;
        return o[0 .. t.length];
    }
    if (signbit(d))
        o[n++] = '-';
    if (d == 0)
    {
        o[n .. n + 3] = "0.0";
        return o[0 .. n + 3];
    }
    char[32] dig = void;
    int e10;
    immutable nd = shortestDigits(d < 0 ? -d : d, fp, dig, e10);
    // value = 0.D x 10^e10 ; kk = e10 (position of the decimal point)
    immutable kk = e10;
    if (kk >= cast(int) nd && kk <= 16)
    {
        // integer: digits, zeros, ".0"
        o[n .. n + nd] = dig[0 .. nd];
        n += nd;
        foreach (_; nd .. kk)
            o[n++] = '0';
        o[n .. n + 2] = ".0";
        n += 2;
    }
    else if (kk > 0 && kk <= 16)
    {
        o[n .. n + kk] = dig[0 .. kk];
        n += kk;
        o[n++] = '.';
        o[n .. n + (nd - kk)] = dig[kk .. nd];
        n += nd - kk;
    }
    else if (kk > -5 && kk <= 0)
    {
        o[n .. n + 2] = "0.";
        n += 2;
        foreach (_; 0 .. -kk)
            o[n++] = '0';
        o[n .. n + nd] = dig[0 .. nd];
        n += nd;
    }
    else
    {
        o[n++] = dig[0];
        if (nd > 1)
        {
            o[n++] = '.';
            o[n .. n + nd - 1] = dig[1 .. nd];
            n += nd - 1;
        }
        o[n++] = 'e';
        immutable k = snprintf(o.ptr + n, o.length - n, "%d", kk - 1);
        n += k;
    }
    return o[0 .. n];
}

/// A number's JSON text.
const(char)[] fmtJsonNum(return ref char[64] o, const(JNode)* v, FP fp = FP.none) @nogc nothrow @trusted
{
    if (v.k == JK.i64)
    {
        immutable k = snprintf(o.ptr, o.length, "%lld", v.i);
        return o[0 .. k];
    }
    if (v.k == JK.u64)
    {
        immutable k = snprintf(o.ptr, o.length, "%llu", v.u);
        return o[0 .. k];
    }
    return fmtJsonDouble(o, v.d, fp);
}

void putJsonString(ref ByteBuffer o, scope const(char)[] s) @nogc nothrow
{
    static immutable char[16] hx = "0123456789abcdef";
    o.appendByte('"');
    size_t run = 0;
    foreach (k, ch; s)
    {
        immutable c = cast(ubyte) ch;
        const(char)[] esc;
        char[6] ub = void;
        if (c == '"')
            esc = "\\\"";
        else if (c == '\\')
            esc = "\\\\";
        else if (c < 0x20)
        {
            switch (c)
            {
            case '\b':
                esc = "\\b";
                break;
            case '\f':
                esc = "\\f";
                break;
            case '\n':
                esc = "\\n";
                break;
            case '\r':
                esc = "\\r";
                break;
            case '\t':
                esc = "\\t";
                break;
            default:
                ub = ['\\', 'u', '0', '0', hx[c >> 4], hx[c & 15]];
                esc = ub[];
                break;
            }
        }
        else
            continue;
        if (k > run)
            o.append(s[run .. k]);
        o.append(esc);
        run = k + 1;
    }
    if (run < s.length)
        o.append(s[run .. $]);
    o.appendByte('"');
}

/// JSON.GET's formatting options.
struct JFmt
{
    const(char)[] indent, newline, space;

    bool plain() const @nogc nothrow pure @safe
    {
        return indent.length == 0 && newline.length == 0 && space.length == 0;
    }
}

void serialize(ref ByteBuffer o, const(JNode)* v, ref const JFmt f, int depth = 0, FP fp = FP.none) @nogc nothrow @trusted
{
    void nl(int d)
    {
        o.append(f.newline);
        foreach (_; 0 .. d)
            o.append(f.indent);
    }

    final switch (v.k)
    {
    case JK.nul:
        o.append("null");
        break;
    case JK.boolean:
        o.append(v.b ? "true" : "false");
        break;
    case JK.i64, JK.u64, JK.f64:
        {
            char[64] nb = void;
            o.append(fmtJsonNum(nb, v, fp));
            break;
        }
    case JK.str:
        putJsonString(o, v.s);
        break;
    case JK.arr:
        o.appendByte('[');
        foreach (j; 0 .. v.n)
        {
            if (j)
                o.appendByte(',');
            nl(depth + 1);
            serialize(o, v.items[j], f, depth + 1, v.fp);
        }
        if (v.n)
            nl(depth);
        o.appendByte(']');
        break;
    case JK.obj:
        o.appendByte('{');
        foreach (j; 0 .. v.n)
        {
            if (j)
                o.appendByte(',');
            nl(depth + 1);
            putJsonString(o, v.keys[j]);
            o.appendByte(':');
            o.append(f.space);
            serialize(o, v.items[j], f, depth + 1);
        }
        if (v.n)
            nl(depth);
        o.appendByte('}');
        break;
    }
}

void serializePlain(ref ByteBuffer o, const(JNode)* v, FP fp = FP.none) @nogc nothrow
{
    JFmt f;
    serialize(o, v, f, 0, fp);
}

/// RedisJSON's type names (JSON.TYPE).
string jtypeName(const(JNode)* v) @nogc nothrow pure @safe
{
    final switch (v.k)
    {
    case JK.nul:
        return "null";
    case JK.boolean:
        return "boolean";
    case JK.i64, JK.u64:
        return "integer";
    case JK.f64:
        return "number";
    case JK.str:
        return "string";
    case JK.arr:
        return "array";
    case JK.obj:
        return "object";
    }
}

/// A rough heap footprint (JSON.DEBUG MEMORY, MEMORY USAGE).
size_t jmemory(const(JNode)* v) @nogc nothrow @trusted
{
    size_t m = JNode.sizeof;
    final switch (v.k)
    {
    case JK.nul, JK.boolean, JK.i64, JK.u64, JK.f64:
        break;
    case JK.str:
        m += v.s.length;
        break;
    case JK.arr:
        m += v.cap * (JNode*).sizeof;
        foreach (c; v.list)
            m += jmemory(c);
        break;
    case JK.obj:
        m += v.cap * ((JNode*).sizeof + (const(char)[]).sizeof);
        foreach (j; 0 .. v.n)
            m += jmemory(v.items[j]) + v.keys[j].length;
        break;
    }
    return m;
}
