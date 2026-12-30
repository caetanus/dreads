module dreads.ftagg;

// Redis Query Engine — F4: FT.AGGREGATE, FT.CURSOR.
//
// Clean-room (FT-PLAN.md): semantics from the public redis.io docs; option
// grammar, expression precedences, value formats, error texts and the reply
// `total` pinned by comparing against a stock redis:8 ON THE WIRE (black box).
// No RediSearch source was read.
//
// Model. The query stage (ftindex.ftAggMatch) yields the matching documents in
// redis:8's root order; every value the pipeline will ever read from a document
// (sortable values, LOAD, implicit loads of GROUPBY/SORTBY/REDUCE, the key,
// the score, yielded distances) is extracted into a row up front. The pipeline
// is then a chain of pull processors — exactly redis:8's shape, because the
// reply's `total` and the rows an evaluation error lets through both depend on
// it: the root counts every row it yields, a FILTER un-counts what it drops, a
// GROUPBY resets the count to its number of groups, LOAD / SORTBY / GROUPBY
// buffer, LIMIT stops pulling. RESP2's total is the count when the first row
// reaches the reply (the count at the end when none does); an evaluation error
// ends the rows, and is the reply only when no row was produced.
//
// Sharded: the router parses the same plan, every shard extracts its rows
// (dreads.ftaggpart), the router merges them in root order (indexing sequence,
// or distance for a KNN, which keeps the global k nearest) and runs the
// pipeline once — the reply is the one a single shard would give.

import core.stdc.stdio : snprintf;
import core.stdc.stdlib : malloc, realloc, free, strtod;
import core.stdc.string : memcpy, memcmp;
import core.stdc.math : fabs, floor, ceil, log, log2, exp, sqrt, pow, fmod;
import emplace.hashmap : HashMap;
import dreads.commands : appendSanitized;
import dreads.mem : Arena, ByteBuffer, written;
import dreads.resp;
import dreads.commands : eqICKeyword, parseDouble, parseLong;
import dreads.ftindex;
import dreads.obj : RObj;

// ------------------------------------------------------------------ values

enum VK : ubyte
{
    none, // absent from the row
    nul,
    num,
    str,
    arr,
}

struct AVal
{
    VK k;
    bool raw; // a document's bytes as loaded (not a sortable value)
    bool jarr; // ON JSON: a sortable array's first string (orders before plain strings)
    bool jbad; // ON JSON: a NUMERIC array not led by a number (nil; no number compares to it)
    double n = 0;
    const(char)[] s;
    const(AVal)[] a;
}

private AVal mkRaw(const(char)[] s) @nogc nothrow pure @safe
{
    AVal v;
    v.k = VK.str;
    v.raw = true;
    v.s = s;
    return v;
}

private AVal mkNum(double d) @nogc nothrow pure @safe
{
    AVal v;
    v.k = VK.num;
    v.n = d;
    return v;
}

private AVal mkStr(const(char)[] s) @nogc nothrow pure @safe
{
    AVal v;
    v.k = VK.str;
    v.s = s;
    return v;
}

private AVal mkNul() @nogc nothrow pure @safe
{
    AVal v;
    v.k = VK.nul;
    return v;
}

/// A number as the aggregation prints it: integers (that fit a long) whole,
/// everything else %.12g; nan keeps its sign ("-nan" from 0/0).
const(char)[] fmtAgg(return ref char[48] b, double d) @nogc nothrow @trusted
{
    if (d != d)
    {
        immutable neg = ((*cast(ulong*)&d) >> 63) != 0;
        return neg ? "-nan" : "nan";
    }
    if (d == double.infinity)
        return "inf";
    if (d == -double.infinity)
        return "-inf";
    if (d == floor(d) && fabs(d) < 9.2233720368547758e18)
    {
        immutable n = snprintf(b.ptr, b.length, "%lld", cast(long) d);
        return b[0 .. n];
    }
    immutable n = snprintf(b.ptr, b.length, "%.12g", d);
    return b[0 .. n];
}

/// A string as a number, strictly (no blanks, no hex): false = not one.
private bool strToNum(scope const(char)[] s, out double d) @nogc nothrow @trusted
{
    if (s.length == 0 || s.length > 300)
        return false;
    immutable c0 = s[0];
    if (c0 == ' ' || c0 == '\t' || c0 == '\n' || c0 == '\r' || c0 == '\v' || c0 == '\f')
        return false;
    foreach (ch; s)
        if (ch == 'x' || ch == 'X' || ch == 'p' || ch == 'P' || ch == 0)
            return false;
    char[304] buf = void;
    buf[0 .. s.length] = s[];
    buf[s.length] = 0;
    char* end;
    d = strtod(buf.ptr, &end);
    return end == buf.ptr + s.length;
}

private bool truthy(ref const AVal v) @nogc nothrow pure @safe
{
    final switch (v.k)
    {
    case VK.none, VK.nul:
        return false;
    case VK.num:
        return v.n != 0;
    case VK.str:
        return v.s.length != 0;
    case VK.arr:
        return v.a.length != 0;
    }
}

/// A value's text (format's %s, to_str): numbers formatted, NULL "(null)".
private const(char)[] valText(ref const AVal v, ref Arena ar, bool nullEmpty = false) @nogc nothrow @trusted
{
    final switch (v.k)
    {
    case VK.none, VK.nul:
        return nullEmpty ? "" : "(null)";
    case VK.num:
        char[48] b = void;
        return ar.dupString(fmtAgg(b, v.n));
    case VK.str:
        return v.s;
    case VK.arr:
        return "";
    }
}

/// Type code in redis:8's type errors.
private int typeCode(ref const AVal v) @nogc nothrow pure @safe
{
    final switch (v.k)
    {
    case VK.num:
        return 1;
    case VK.str:
        return 2;
    case VK.none, VK.nul:
        return 3;
    case VK.arr:
        return 5;
    }
}

// ------------------------------------------------------------------ growable arena arrays

private struct AList(T)
{
    T[] d;
    size_t n;

    void put(ref Arena ar, T x) @nogc nothrow @trusted
    {
        if (n == d.length)
        {
            auto nd = ar.allocArray!T(d.length ? d.length * 2 : 8);
            if (n)
                memcpy(nd.ptr, d.ptr, n * T.sizeof);
            d = nd;
        }
        d[n++] = x;
    }

    inout(T)[] opSlice() inout @nogc nothrow
    {
        return d[0 .. n];
    }

    ref inout(T) opIndex(size_t i) inout @nogc nothrow
    {
        return d[i];
    }

    @property size_t length() const @nogc nothrow
    {
        return n;
    }
}

// ------------------------------------------------------------------ expressions

private enum T : ubyte
{
    eof,
    num,
    str,
    prop,
    sym,
    lp,
    rp,
    comma,
    plus,
    minus,
    mul,
    div,
    mod,
    pow,
    eq,
    ne,
    lt,
    le,
    gt,
    ge,
    and,
    or,
    not,
}

private struct Tok
{
    T t;
    size_t off;
    const(char)[] text; // what a syntax error shows (literal tokens only)
    double n;
    const(char)[] sv; // string / name value
}

enum EK : ubyte
{
    lit,
    prop,
    bin,
    not,
    fn,
    and,
    or,
}

struct ENode
{
    EK k;
    T op;
    AVal v; // literal
    const(char)[] name; // property / function
    int key = -1; // property: its lookup slot
    int fn = -1;
    bool nullName; // (see AKey.nullName)
    ENode*[] args; // operands / arguments
}

private bool isNameByte(char c) @nogc nothrow pure @safe
{
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
        || c == '_' || cast(ubyte) c >= 0x80;
}

private bool isPunct(char c) @nogc nothrow pure @safe
{
    return (c >= 33 && c <= 47) || (c >= 58 && c <= 64) || (c >= 91 && c <= 96) || (c >= 123 && c <= 126);
}

/// The functions of the expression language: name, min and max arity.
private struct FnDef
{
    string name;
    int lo, hi;
}

private immutable FnDef[] gFns = [
    FnDef("exists", 1, 1), FnDef("case", 3, 3), FnDef("log", 1, 1), FnDef("abs", 1, 1),
    FnDef("ceil", 1, 1), FnDef("floor", 1, 1), FnDef("log2", 1, 1), FnDef("exp", 1, 1),
    FnDef("sqrt", 1, 1), FnDef("upper", 1, 1), FnDef("lower", 1, 1),
    FnDef("startswith", 2, 2), FnDef("contains", 2, 2), FnDef("strlen", 1, 1),
    FnDef("substr", 3, 3), FnDef("format", 1, 65535), FnDef("matched_terms", 0, 1),
    FnDef("split", 1, 3), FnDef("timefmt", 1, 2), FnDef("parsetime", 2, 2),
    FnDef("day", 1, 1), FnDef("hour", 1, 1), FnDef("minute", 1, 1), FnDef("month", 1, 1),
    FnDef("dayofweek", 1, 1), FnDef("dayofmonth", 1, 1), FnDef("dayofyear", 1, 1),
    FnDef("year", 1, 1), FnDef("monthofyear", 1, 1), FnDef("geodistance", 2, 4),
    FnDef("to_number", 1, 1), FnDef("to_str", 1, 1),
];

private enum F : int
{
    exists,
    case_,
    log,
    abs,
    ceil,
    floor,
    log2,
    exp,
    sqrt,
    upper,
    lower,
    startswith,
    contains,
    strlen,
    substr,
    format,
    matchedTerms,
    split,
    timefmt,
    parsetime,
    day,
    hour,
    minute,
    month,
    dayofweek,
    dayofmonth,
    dayofyear,
    year,
    monthofyear,
    geodistance,
    toNumber,
    toStr,
}

/// Parser of the APPLY / FILTER language (redis:8's precedences: || < && < !
/// < comparisons (non-associative) < + - < * / % < ^ (right); signed number
/// literals win over binary + and -; unknown characters are skipped).
private struct EParser
{
    const(char)[] s;
    size_t p;
    Arena* ar;
    Tok cur;
    bool have;
    Tok last; // the newest token
    bool anyTok;
    const(char)[] near; // the newest token carrying text
    bool failed;
    char[256] emsg;
    size_t elen;

    void fail(scope const(char)[] a, scope const(char)[] b = null, scope const(char)[] c = null,
            scope const(char)[] d = null) @nogc nothrow
    {
        if (failed)
            return;
        failed = true;
        elen = 0;
        const(char)[][4] parts = [a, b, c, d];
        foreach (part; parts)
            foreach (ch; part)
                if (elen < emsg.length)
                    emsg[elen++] = ch;
    }

    void syntax(ref const Tok t) @nogc nothrow
    {
        char[24] nb = void;
        immutable off = t.t == T.eof ? (anyTok ? last.off : 0) : t.off;
        immutable n = snprintf(nb.ptr, nb.length, "%d", cast(int) off);
        fail("Syntax error at offset ", nb[0 .. n], " near '", near);
        if (elen < emsg.length)
            emsg[elen++] = '\'';
    }

    Tok lex() @nogc nothrow @trusted
    {
        Tok t;
        for (;;)
        {
            while (p < s.length && (s[p] == ' ' || s[p] == '\t' || s[p] == '\n'
                    || s[p] == '\r' || s[p] == '\v' || s[p] == '\f'))
                p++;
            if (p >= s.length)
            {
                t.t = T.eof;
                t.off = s.length;
                return t;
            }
            immutable st = p;
            immutable c = s[p];
            t.off = st;
            bool digitAt(size_t q)
            {
                return q < s.length && s[q] >= '0' && s[q] <= '9';
            }

            bool infAt(size_t q)
            {
                return q + 3 <= s.length && s[q .. q + 3] == "inf";
            }

            if ((c >= '0' && c <= '9') || ((c == '+' || c == '-') && (digitAt(p + 1) || infAt(p + 1))))
            {
                size_t q = p;
                bool neg;
                if (c == '+' || c == '-')
                {
                    neg = c == '-';
                    q++;
                }
                if (infAt(q))
                {
                    q += 3;
                    t.n = neg ? -double.infinity : double.infinity;
                }
                else
                {
                    while (digitAt(q))
                        q++;
                    if (q < s.length && s[q] == '.')
                    {
                        q++;
                        while (digitAt(q))
                            q++;
                    }
                    if (q < s.length && (s[q] == 'e' || s[q] == 'E'))
                    {
                        size_t r = q + 1;
                        if (r < s.length && (s[r] == '+' || s[r] == '-'))
                            r++;
                        if (digitAt(r))
                        {
                            while (digitAt(r))
                                r++;
                            q = r;
                        }
                    }
                    char[340] nb = void;
                    immutable len = q - st;
                    if (len < nb.length)
                    {
                        nb[0 .. len] = s[st .. q];
                        nb[len] = 0;
                        t.n = strtod(nb.ptr, null);
                    }
                    else
                        t.n = double.infinity;
                }
                p = q;
                t.t = T.num;
                t.text = s[st .. q];
                return t;
            }
            if (c == '\'' || c == '"')
            {
                // find the closing quote (a backslash escapes the next byte)
                size_t q = p + 1;
                bool closed;
                while (q < s.length)
                {
                    if (s[q] == '\\' && q + 1 < s.length)
                    {
                        q += 2;
                        continue;
                    }
                    if (s[q] == c)
                    {
                        closed = true;
                        break;
                    }
                    q++;
                }
                if (!closed)
                {
                    p++; // an unmatched quote is skipped
                    continue;
                }
                auto raw = s[p + 1 .. q];
                auto buf = ar.allocArray!char(raw.length + 1);
                size_t n = 0;
                for (size_t k = 0; k < raw.length; k++)
                {
                    if (raw[k] == '\\' && k + 1 < raw.length && isPunct(raw[k + 1]))
                    {
                        buf[n++] = raw[k + 1];
                        k++;
                        continue;
                    }
                    buf[n++] = raw[k];
                }
                p = q + 1;
                t.t = T.str;
                t.sv = buf[0 .. n];
                t.text = s[st .. p];
                return t;
            }
            if (c == '@')
            {
                size_t q = p + 1;
                while (q < s.length && isNameByte(s[q]))
                    q++;
                if (q == p + 1)
                {
                    p++;
                    continue;
                }
                p = q;
                t.t = T.prop;
                t.sv = s[st + 1 .. q];
                t.text = t.sv;
                return t;
            }
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || cast(ubyte) c >= 0x80)
            {
                size_t q = p;
                while (q < s.length && isNameByte(s[q]))
                    q++;
                p = q;
                t.t = T.sym;
                t.sv = s[st .. q];
                t.text = t.sv;
                return t;
            }
            immutable c2 = p + 1 < s.length ? s[p + 1] : '\0';
            p++;
            switch (c)
            {
            case '(':
                t.t = T.lp;
                return t;
            case ')':
                t.t = T.rp;
                return t;
            case ',':
                t.t = T.comma;
                return t;
            case '+':
                t.t = T.plus;
                return t;
            case '-':
                t.t = T.minus;
                return t;
            case '*':
                t.t = T.mul;
                return t;
            case '/':
                t.t = T.div;
                return t;
            case '%':
                t.t = T.mod;
                return t;
            case '^':
                t.t = T.pow;
                return t;
            case '=':
                if (c2 == '=')
                {
                    p++;
                    t.t = T.eq;
                    return t;
                }
                continue;
            case '!':
                if (c2 == '=')
                {
                    p++;
                    t.t = T.ne;
                    return t;
                }
                t.t = T.not;
                return t;
            case '<':
                if (c2 == '=')
                {
                    p++;
                    t.t = T.le;
                    return t;
                }
                t.t = T.lt;
                return t;
            case '>':
                if (c2 == '=')
                {
                    p++;
                    t.t = T.ge;
                    return t;
                }
                t.t = T.gt;
                return t;
            case '&':
                if (c2 == '&')
                {
                    p++;
                    t.t = T.and;
                    return t;
                }
                continue;
            case '|':
                if (c2 == '|')
                {
                    p++;
                    t.t = T.or;
                    return t;
                }
                continue;
            default:
                continue; // skipped
            }
        }
    }

    ref Tok peek() @nogc nothrow return
    {
        if (!have)
        {
            cur = lex();
            have = true;
        }
        return cur;
    }

    Tok next() @nogc nothrow
    {
        auto t = peek();
        have = false;
        if (t.t != T.eof)
        {
            last = t;
            anyTok = true;
            if (t.text.length)
                near = t.text;
        }
        return t;
    }

    /// Mark the peeked token as the offending one (its text counts as "near").
    void failAtPeek() @nogc nothrow
    {
        auto t = peek();
        if (t.t != T.eof && t.text.length)
            near = t.text;
        syntax(t);
    }

    ENode* mk(EK k) @nogc nothrow @trusted
    {
        auto n = cast(ENode*) ar.alloc(ENode.sizeof, ENode.alignof);
        *n = ENode.init;
        n.k = k;
        return n;
    }

    static int prec(T t) @nogc nothrow pure @safe
    {
        switch (t)
        {
        case T.or:
            return 1;
        case T.and:
            return 2;
        case T.eq, T.ne, T.lt, T.le, T.gt, T.ge:
            return 4;
        case T.plus, T.minus:
            return 5;
        case T.mul, T.div, T.mod:
            return 6;
        case T.pow:
            return 7;
        default:
            return 0;
        }
    }

    ENode* parseExpr(int minPrec, bool rightOperand = false) @nogc nothrow
    {
        auto left = parsePrefix(rightOperand);
        while (!failed)
        {
            immutable op = peek().t;
            immutable pr = prec(op);
            if (pr == 0 || pr < minPrec)
                break;
            next();
            auto right = parseExpr(op == T.pow ? pr : pr + 1, true);
            if (failed)
                return null;
            ENode* n;
            if (op == T.and)
                n = mk(EK.and);
            else if (op == T.or)
                n = mk(EK.or);
            else
            {
                n = mk(EK.bin);
                n.op = op;
            }
            n.args = ar.allocArray!(ENode*)(2);
            n.args[0] = left;
            n.args[1] = right;
            left = n;
            if (pr == 4 && prec(peek().t) == 4)
            {
                failAtPeek();
                return null;
            }
        }
        return failed ? null : left;
    }

    ENode* parsePrefix(bool rightOperand) @nogc nothrow
    {
        if (failed)
            return null;
        auto t = peek();
        switch (t.t)
        {
        case T.num:
            next();
            auto n = mk(EK.lit);
            n.v = mkNum(t.n);
            return n;
        case T.str:
            next();
            auto n = mk(EK.lit);
            n.v = mkStr(t.sv);
            return n;
        case T.prop:
            next();
            auto n = mk(EK.prop);
            n.name = t.sv;
            return n;
        case T.lp:
            next();
            auto e = parseExpr(1);
            if (failed)
                return null;
            if (peek().t != T.rp)
            {
                failAtPeek();
                return null;
            }
            next();
            return e;
        case T.not:
            next();
            auto e = parseExpr(4);
            if (failed)
                return null;
            if (e.k == EK.not)
                return e.args[0]; // !!x is x itself
            auto n = mk(EK.not);
            n.args = ar.allocArray!(ENode*)(1);
            n.args[0] = e;
            return n;
        case T.sym:
            next();
            if (peek().t == T.lp)
            {
                next();
                AList!(ENode*) args;
                if (peek().t != T.rp)
                {
                    for (;;)
                    {
                        auto a = parseExpr(1);
                        if (failed)
                            return null;
                        args.put(*ar, a);
                        if (peek().t == T.comma)
                        {
                            next();
                            continue;
                        }
                        break;
                    }
                }
                if (peek().t != T.rp)
                {
                    failAtPeek();
                    return null;
                }
                next();
                int fi = -1;
                foreach (k, ref fd; gFns)
                    if (eqICLower(t.sv, fd.name))
                        fi = cast(int) k;
                if (fi < 0)
                {
                    fail("Unknown function name '", t.sv, "'");
                    return null;
                }
                immutable na = cast(int) args.length;
                auto fd = gFns[fi];
                if (na < fd.lo || na > fd.hi)
                {
                    char[16] a1 = void, a2 = void, a3 = void;
                    immutable l1 = snprintf(a1.ptr, a1.length, "%d", fd.lo);
                    immutable l3 = snprintf(a3.ptr, a3.length, "%d", na);
                    if (fd.lo == fd.hi)
                        fail("Function '", fd.name, "' expects ", a1[0 .. l1]);
                    else
                    {
                        immutable l2 = snprintf(a2.ptr, a2.length, "%d", fd.hi);
                        fail("Function '", fd.name, "' expects between ", a1[0 .. l1]);
                        app(" and ");
                        app(a2[0 .. l2]);
                    }
                    app(" arguments, but got ");
                    app(a3[0 .. l3]);
                    return null;
                }
                auto n = mk(EK.fn);
                n.fn = fi;
                n.name = gFns[fi].name;
                n.args = args[].dup2(*ar);
                return n;
            }
            if (t.sv == "NULL")
            {
                auto n = mk(EK.lit);
                n.v = mkNul();
                return n;
            }
            if (rightOperand)
                fail("Missing (or badly formatted) value for expr->op.right");
            else
                fail("Unknown symbol '", t.sv, "'");
            return null;
        default:
            if (t.t != T.eof && t.text.length)
                near = t.text;
            syntax(t);
            return null;
        }
    }

    void app(scope const(char)[] x) @nogc nothrow
    {
        foreach (ch; x)
            if (elen < emsg.length)
                emsg[elen++] = ch;
    }
}

/// Case-insensitive equality against a lowercase name.
private bool eqICLower(scope const(char)[] s, scope const(char)[] lower) @nogc nothrow pure @safe
{
    if (s.length != lower.length)
        return false;
    foreach (i, c; s)
        if ((c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c) != lower[i])
            return false;
    return true;
}

private T[] dup2(T)(T[] a, ref Arena ar) @nogc nothrow @trusted
{
    if (a.length == 0)
        return null;
    auto d = ar.allocArray!T(a.length);
    d[] = a[];
    return d;
}

// ------------------------------------------------------------------ the plan

/// Where a row slot's value comes from (rows of the first segment only).
enum Src : ubyte
{
    none, // computed by the pipeline (APPLY, REDUCE)
    sortv, // a SORTABLE schema field's normalized value / a NUMERIC's number
    field, // a schema field loaded: NUMERIC as its number, the rest raw
    hash, // a raw hash field (LOAD of a name outside the schema, LOAD *)
    key, // @__key
    score, // @__score (ADDSCORES)
    yield, // a yielded distance
}

struct AKey
{
    const(char)[] name;
    Src src;
    int field = -1; // schema field (sortv / field)
    const(char)[] hname; // hash field name (hash)
    int yi = -1; // yield index
    int born = -1; // the step that creates it (APPLY); -1 = the root's
    int loadedAt = -1; // the step of the first LOAD reading it from the document
    int firstUse = int.max; // the plan step that first uses it (redis:8 creates slots in plan order)
    long firstSeq; // (ties: the order the uses were parsed)
    bool doc; // a document field (LOAD * replaces its value)
    bool rawLoaded; // read from the document already (a later LOAD of it is no stage)
}

struct Lookup
{
    AList!AKey keys;

    int find(scope const(char)[] name) const @nogc nothrow
    {
        foreach (i, ref k; keys[])
            if (k.name == name)
                return cast(int) i;
        return -1;
    }

    int add(ref Arena ar, AKey k) @nogc nothrow
    {
        keys.put(ar, k);
        return cast(int)(keys.length - 1);
    }
}

struct SortKey
{
    int key;
    bool desc;
}

enum RK : ubyte
{
    count,
    countDistinct,
    countDistinctish,
    sum,
    min,
    max,
    avg,
    stddev,
    quantile,
    tolist,
    firstValue,
    randomSample,
    collect,
}

struct Red
{
    RK k;
    int arg = -1; // input slot
    double q = 0; // QUANTILE
    int by = -1; // FIRST_VALUE BY
    bool byDesc;
    long sample; // RANDOM_SAMPLE
    int outKey; // output slot (next segment)
    int seg; // the segment it reads
    // COLLECT
    int[] fields; // input slots (FIELDS n ...), or null with fieldsAll
    bool fieldsAll, distinct;
    SortKey[] sort; // over `fields` positions (indexes into fields[])
    long off = 0, cnt = -1;
}

enum SK : ubyte
{
    load,
    filter,
    apply,
    arrange,
    group,
}

struct Step
{
    SK k;
    int seg; // the segment it reads
    ENode* e; // APPLY / FILTER
    int dst = -1; // APPLY target slot
    // arrange
    SortKey[] sort;
    long max = 0;
    bool maxSet, limSet;
    bool zeroLimit; // an explicit LIMIT 0 0: count only, whatever MAX says
    long off = 0, num = 0;
    // group
    int[] gk; // input slots
    Red[] reds;
    int oseg; // output segment
    // load
    bool all; // LOAD *
    long batch; // rows buffered per fill (0 = all)
    int ent0, ent1; // its document reads (Plan.lents)
}

/// One value a LOAD stage reads from the document into a slot.
struct LoadEnt
{
    int step;
    int key;
    Src src; // field / sortv (a NUMERIC's number) / hash / key
    int field = -1;
    const(char)[] hname;
}

struct Plan
{
    FtIndex* ix;
    SearchOpts so;
    const(char)[] query;
    bool addScores, withScores, withCursor;
    long cursorCount = 1000, maxIdle = 300000;
    AList!Lookup segs;
    AList!Step steps;
    bool loadAll; // LOAD * (first segment)
    int scoreKey = -1;
    int[] yieldKeys; // slot of each yield (by yield index)
    int curArrange = -1; // the arrange step of the current segment
    bool sawSort; // (SORTBY in the current segment)
    bool grouped;
    int curStep; // the plan step being parsed (slot creation order)
    long touchSeq;
    AList!LoadEnt lents; // every LOAD's document reads
    bool hybrid; // FT.HYBRID: no implicit sortable values in expressions
    bool hideKey, hideScore; // FT.HYBRID with LOAD: __key / __score not shown unless loaded
    bool expand; // FT.HYBRID FORMAT EXPAND: numbers typed (an integer, a double)
    bool rawDoc; // an index FILTER: every field LOADs raw from the document
}

/// A slot is used by the step being parsed.
private int touch(ref Plan pl, int k) @nogc nothrow
{
    if (k >= 0)
    {
        auto key = &pl.segs[pl.segs.length - 1].keys.d[k];
        if (pl.curStep < key.firstUse)
        {
            key.firstUse = pl.curStep;
            key.firstSeq = ++pl.touchSeq;
        }
    }
    return k;
}

private void perr(ref ByteBuffer o, scope const(char)[] code, scope const(char)[] a,
        scope const(char)[] b = null, scope const(char)[] c = null, scope const(char)[] d = null) @nogc nothrow
{
    ftError(o, code, a, b, c, d);
}

private const(char)[] lowerDup(scope const(char)[] s, ref Arena ar) @nogc nothrow @trusted
{
    auto b = ar.allocArray!char(s.length + 1);
    foreach (i, ch; s)
        b[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    return b[0 .. s.length];
}

private const(char)[] propName(return scope const(char)[] a) @nogc nothrow pure @safe
{
    return a.length && a[0] == '@' ? a[1 .. $] : a;
}

/// Resolve `name` in the current segment, implicitly loading a schema field
/// (GROUPBY / SORTBY / REDUCE may): -1 = unknown.
private int resolveImplicit(ref Plan pl, ref Arena ar, scope const(char)[] name, bool keyOk = false) @nogc nothrow
{
    return touch(pl, resolveImplicit0(pl, ar, name, keyOk));
}

private int resolveImplicit0(ref Plan pl, ref Arena ar, scope const(char)[] name, bool keyOk) @nogc nothrow
{
    auto lk = &pl.segs[pl.segs.length - 1];
    immutable k = lk.find(name);
    if (k >= 0)
        return k;
    if (pl.grouped)
        return -1;
    if (name == "__key" && keyOk && !pl.hybrid)
    {
        AKey nk;
        nk.name = "__key";
        nk.src = Src.key;
        return lk.add(ar, nk);
    }
    immutable fi = pl.ix.fieldByAttr(name);
    if (fi >= 0 && pl.hybrid && (pl.ix.fields[fi].flags & FF_SORTABLE))
    {
        // FT.HYBRID's rows carry no sortable values: the field is missing
        // (a LOAD * fills it)
        AKey nk;
        nk.name = ar.dupString(name);
        nk.src = Src.none;
        nk.doc = true;
        return lk.add(ar, nk);
    }
    if (fi >= 0)
    {
        AKey nk;
        nk.name = ar.dupString(name);
        nk.field = fi;
        nk.src = (pl.ix.fields[fi].flags & FF_SORTABLE) || pl.ix.fields[fi].type == FtType.numeric
            ? Src.sortv : Src.field;
        // (a non-sortable field is read from the document by the stage
        // that needs it: a later LOAD of it reads nothing more)
        nk.rawLoaded = !(pl.ix.fields[fi].flags & FF_SORTABLE);
        return lk.add(ar, nk);
    }
    return -1;
}

/// Resolve a property an expression reads: what is in the segment already,
/// or a SORTABLE schema field (the root carries those).
private int resolveExpr(ref Plan pl, ref Arena ar, scope const(char)[] name) @nogc nothrow
{
    return touch(pl, resolveExpr0(pl, ar, name));
}

private int resolveExpr0(ref Plan pl, ref Arena ar, scope const(char)[] name) @nogc nothrow
{
    auto lk = &pl.segs[pl.segs.length - 1];
    immutable k = lk.find(name);
    if (k >= 0)
        return k;
    if (pl.grouped)
        return -1;
    immutable fi = pl.ix.fieldByAttr(name);
    if (fi >= 0 && pl.hybrid)
    {
        // FT.HYBRID: a schema field not loaded is missing (a run-time error)
        AKey nk;
        nk.name = ar.dupString(name);
        nk.src = Src.none;
        nk.doc = true;
        return lk.add(ar, nk);
    }
    if (fi >= 0 && (pl.ix.fields[fi].flags & FF_SORTABLE))
    {
        AKey nk;
        nk.name = ar.dupString(name);
        nk.field = fi;
        nk.src = Src.sortv;
        return lk.add(ar, nk);
    }
    if (fi >= 0 && pl.loadAll)
    {
        // LOAD * makes every schema field readable (names outside it are not)
        AKey nk;
        nk.name = ar.dupString(name);
        nk.field = fi;
        nk.src = pl.ix.fields[fi].type == FtType.numeric ? Src.sortv : Src.field;
        return lk.add(ar, nk);
    }
    return -1;
}

/// Bind every property of `e` to its slot. false = error written.
private bool bindExpr(ref Plan pl, ref Arena ar, ENode* e, ref ByteBuffer o) @nogc nothrow
{
    if (e is null)
        return true;
    if (e.k == EK.prop)
    {
        immutable k = resolveExpr(pl, ar, e.name);
        if (k < 0)
        {
            perr(o, "SEARCH_PROP_NOT_FOUND", "Property not loaded nor in pipeline: `", e.name, "`");
            return false;
        }
        e.key = k;
        return true;
    }
    foreach (a; e.args)
        if (!bindExpr(pl, ar, a, o))
            return false;
    return true;
}

private bool parseExprArg(ref Plan pl, ref Arena ar, const(char)[] src, out ENode* e, ref ByteBuffer o) @nogc nothrow
{
    EParser ep;
    ep.s = src;
    ep.ar = &ar;
    auto root = ep.parseExpr(1);
    if (!ep.failed && ep.peek().t != T.eof)
        ep.failAtPeek();
    if (ep.failed || root is null)
    {
        if (!ep.failed)
            ep.syntax(ep.peek());
        perr(o, "SEARCH_EXPR", ep.emsg[0 .. ep.elen]);
        return false;
    }
    if (!bindExpr(pl, ar, root, o))
        return false;
    e = root;
    return true;
}

private void unknownArg(ref ByteBuffer o, scope const(char)[] a, size_t pos) @nogc nothrow
{
    char[24] nb = void;
    immutable n = snprintf(nb.ptr, nb.length, "%d", cast(int)(pos + 1));
    perr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument `", a, "` at position ", nb[0 .. n]);
    // (ftError appends the text verbatim: finish the sentence)
    o.truncate(o.length - 2);
    o.append(" for <main>\r\n");
}

private bool parseNArgs(scope const(char)[] s, out long n) @nogc nothrow
{
    return parseLong(s, n) && n >= 0;
}

/// Parse FT.AGGREGATE's arguments after the query into `pl`. false = error.
bool parsePlan(FtIndex* ix, const(RVal)[] a, ref Plan pl, ref Arena ar, ref ByteBuffer o) @nogc nothrow @trusted
{
    // (segment 0 exists already: initPlan made it, with the yields first)
    size_t i = 0;
    while (i < a.length)
    {
        auto kw = a[i].str;
        if (eqICKeyword(kw, "VERBATIM"))
        {
            pl.so.verbatim = true;
            i++;
        }
        else if (eqICKeyword(kw, "NOSTOPWORDS"))
        {
            pl.so.nostopwords = true;
            i++;
        }
        else if (eqICKeyword(kw, "ADDSCORES"))
        {
            pl.addScores = true;
            i++;
        }
        else if (eqICKeyword(kw, "WITHSCORES"))
        {
            pl.withScores = true;
            i++;
        }
        else if (eqICKeyword(kw, "SCORER"))
        {
            if (i + 1 >= a.length)
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for SCORER: Expected an argument, but none provided");
                return false;
            }
            Scorer sc;
            if (!ftKnownScorer(a[i + 1].str, sc))
            {
                perr(o, "SEARCH_QUERY_BAD", "No such scorer ", a[i + 1].str);
                return false;
            }
            pl.so.scorer = sc;
            i += 2;
        }
        else if (eqICKeyword(kw, "DIALECT"))
        {
            long d;
            if (i + 1 >= a.length || !parseLong(a[i + 1].str, d) || d < 1 || d > 4)
            {
                perr(o, "SEARCH_PARSE_ARGS", "DIALECT requires a non negative integer >=1 and <= 4");
                return false;
            }
            pl.so.dialect = cast(int) d;
            i += 2;
        }
        else if (eqICKeyword(kw, "TIMEOUT"))
        {
            long d;
            if (i + 1 >= a.length || !parseLong(a[i + 1].str, d) || d < 0)
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for TIMEOUT: Could not convert argument to expected type");
                return false;
            }
            i += 2;
        }
        else if (eqICKeyword(kw, "PARAMS"))
        {
            long n;
            if (i + 1 >= a.length || !parseNArgs(a[i + 1].str, n) || n % 2 || i + 2 + n > a.length)
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for PARAMS: Expected an argument, but none provided");
                return false;
            }
            pl.so.params = a[i + 2 .. i + 2 + cast(size_t) n];
            i += 2 + cast(size_t) n;
        }
        else if (eqICKeyword(kw, "INFIELDS"))
        {
            long n;
            if (i + 1 >= a.length || !parseNArgs(a[i + 1].str, n) || i + 2 + n > a.length)
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for INFIELDS: Expected an argument, but none provided");
                return false;
            }
            pl.so.infields = a[i + 2 .. i + 2 + cast(size_t) n];
            pl.so.hasInfields = true;
            i += 2 + cast(size_t) n;
        }
        else if (eqICKeyword(kw, "WITHCURSOR"))
        {
            pl.withCursor = true;
            i++;
            while (i < a.length)
            {
                if (eqICKeyword(a[i].str, "COUNT"))
                {
                    long c;
                    if (i + 1 >= a.length)
                    {
                        perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for COUNT: Expected an argument, but none provided");
                        return false;
                    }
                    if (!parseLong(a[i + 1].str, c))
                    {
                        perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for COUNT: Could not convert argument to expected type");
                        return false;
                    }
                    if (c < 1)
                    {
                        perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for COUNT: Value is outside acceptable bounds");
                        return false;
                    }
                    pl.cursorCount = c;
                    i += 2;
                }
                else if (eqICKeyword(a[i].str, "MAXIDLE"))
                {
                    long c;
                    if (i + 1 >= a.length)
                    {
                        perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for MAXIDLE: Expected an argument, but none provided");
                        return false;
                    }
                    if (!parseLong(a[i + 1].str, c))
                    {
                        perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for MAXIDLE: Could not convert argument to expected type");
                        return false;
                    }
                    if (c < 1)
                    {
                        perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for MAXIDLE: Value is outside acceptable bounds");
                        return false;
                    }
                    pl.maxIdle = c > 300000 ? 300000 : c;
                    i += 2;
                }
                else
                    break;
            }
        }
        else if (eqICKeyword(kw, "LOAD"))
        {
            pl.curStep = cast(int) pl.steps.length;
            if (pl.grouped)
            {
                perr(o, "SEARCH_QUERY_BAD", "LOAD cannot be applied after projectors or reducers");
                return false;
            }
            if (i + 1 >= a.length)
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for LOAD: Expected an argument, but none provided");
                return false;
            }
            Step st;
            st.k = SK.load;
            st.seg = 0;
            if (a[i + 1].str == "*")
            {
                pl.loadAll = true;
                st.all = true;
                pl.steps.put(ar, st);
                i += 2;
                continue;
            }
            long n;
            if (!parseNArgs(a[i + 1].str, n))
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for LOAD: Expected number of fields or `*`");
                return false;
            }
            if (i + 2 + n > a.length)
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for LOAD: Expected an argument, but none provided");
                return false;
            }
            if (n == 0)
            {
                i += 2; // LOAD 0: nothing to load, no stage
                continue;
            }
            auto lk = &pl.segs[0];
            size_t j = i + 2;
            immutable end = i + 2 + cast(size_t) n;
            // (a LOAD of sortable values alone reads no document — unless a
            // LOAD * came first: then every LOAD is a stage)
            bool needsHash = pl.loadAll;
            immutable entFrom = cast(int) pl.lents.length;
            while (j < end)
            {
                auto nm = propName(a[j].str);
                const(char)[] as = nm;
                if (j + 1 < end && eqICKeyword(a[j + 1].str, "AS"))
                {
                    if (j + 2 >= end)
                    {
                        perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for LOAD: Expected an argument, but none provided");
                        return false;
                    }
                    as = a[j + 2].str;
                    j += 3;
                }
                else
                    j++;
                if (nm == "__score")
                {
                    if (pl.hybrid && lk.find("__score") < 0)
                    {
                        // FT.HYBRID: the fused score's slot, where it is loaded
                        AKey nk;
                        nk.name = "__score";
                        nk.src = Src.none;
                        touch(pl, lk.add(ar, nk));
                        lk.keys.d[lk.keys.length - 1].firstUse = -2;
                    }
                    continue;
                }
                bool hashed;
                LoadEnt le;
                le.step = cast(int) pl.steps.length;
                int fi = -1;
                if (nm == "__key")
                {
                    le.src = Src.key;
                    hashed = true;
                }
                else
                {
                    fi = ix.fieldByAttr(nm);
                    if (fi >= 0)
                    {
                        le.src = ix.fields[fi].type == FtType.numeric ? Src.sortv : Src.field;
                        le.field = fi;
                        immutable fl = ix.fields[fi].flags;
                        hashed = ix.onJson || pl.hybrid || pl.rawDoc || !((fl & FF_SORTABLE) && (ix.fields[fi].type == FtType.numeric
                                || (fl & FF_UNF)));
                    }
                    else
                    {
                        le.src = Src.hash;
                        le.hname = ar.dupString(nm);
                        hashed = true;
                    }
                }
                int k = lk.find(as);
                if (k >= 0 && lk.keys[k].rawLoaded && !pl.loadAll)
                {
                    touch(pl, k); // already read from the document
                    continue;
                }
                if (k < 0)
                {
                    AKey nk;
                    nk.name = ar.dupString(as);
                    if (fi >= 0 && (as == nm || !hashed))
                    {
                        // a schema field: readable from the root too (an
                        // implicit load, or the sortable value itself)
                        nk.field = fi;
                        nk.src = (ix.fields[fi].flags & FF_SORTABLE) || ix.fields[fi].type == FtType.numeric
                            ? Src.sortv : Src.field;
                    }
                    else
                        nk.born = le.step; // exists from its LOAD on
                    k = lk.add(ar, nk);
                }
                touch(pl, k);
                auto ek = &lk.keys.d[k];
                ek.doc = true;
                if (pl.hybrid)
                    ek.firstUse = -2; // (FT.HYBRID: the loads lead, in their order)
                if (hashed)
                {
                    needsHash = true;
                    ek.rawLoaded = true;
                    if (ek.loadedAt < 0)
                        ek.loadedAt = le.step;
                    le.key = k;
                    pl.lents.put(ar, le);
                }
                else if (ek.src == Src.none)
                {
                    ek.src = le.src; // (a sortable value: no document read)
                    ek.field = le.field;
                }
            }
            if (needsHash)
            {
                st.ent0 = entFrom;
                st.ent1 = cast(int) pl.lents.length;
                pl.steps.put(ar, st);
            }
            i = end;
        }
        else if (eqICKeyword(kw, "APPLY") || eqICKeyword(kw, "FILTER"))
        {
            immutable isApply = eqICKeyword(kw, "APPLY");
            if (i + 1 >= a.length)
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for APPLY/FILTER: Expected an argument, but none provided");
                return false;
            }
            auto src = a[i + 1].str;
            i += 2;
            const(char)[] as = src;
            if (isApply && i < a.length && eqICKeyword(a[i].str, "AS"))
            {
                if (i + 1 >= a.length)
                {
                    perr(o, "SEARCH_PARSE_ARGS", "AS needs argument");
                    return false;
                }
                as = a[i + 1].str;
                i += 2;
            }
            ENode* e;
            pl.curStep = cast(int) pl.steps.length;
            if (!parseExprArg(pl, ar, src, e, o))
                return false;
            Step st;
            st.k = isApply ? SK.apply : SK.filter;
            st.seg = cast(int) pl.segs.length - 1;
            st.e = e;
            if (isApply)
            {
                auto lk = &pl.segs[pl.segs.length - 1];
                immutable ex = lk.find(as);
                if (ex >= 0)
                    st.dst = ex;
                else
                {
                    AKey nk;
                    nk.name = ar.dupString(as);
                    nk.born = cast(int) pl.steps.length;
                    st.dst = lk.add(ar, nk);
                }
                touch(pl, st.dst);
            }
            pl.steps.put(ar, st);
        }
        else if (eqICKeyword(kw, "LIMIT"))
        {
            if (i + 2 >= a.length)
            {
                perr(o, "SEARCH_PARSE_ARGS", "LIMIT requires two arguments");
                return false;
            }
            long off, num;
            if (!parseLong(a[i + 1].str, off) || !parseLong(a[i + 2].str, num) || off < 0 || num < 0)
            {
                perr(o, "SEARCH_PARSE_ARGS", "LIMIT needs two numeric arguments");
                return false;
            }
            if (num == 0 && off != 0)
            {
                perr(o, "SEARCH_LIMIT_OVER", "The `offset` of the LIMIT must be 0 when `num` is 0");
                return false;
            }
            if (off > LIMIT_MOST)
            {
                perr(o, "SEARCH_LIMIT_OVER", "OFFSET exceeds maximum of 1000000");
                return false;
            }
            if (num > 2_147_483_648)
            {
                perr(o, "SEARCH_LIMIT_OVER", "LIMIT exceeds maximum of 2147483648");
                return false;
            }
            auto st = arrangeStep(pl, ar);
            st.limSet = true;
            st.off = off;
            st.num = num;
            st.zeroLimit = num == 0;
            i += 3;
        }
        else if (eqICKeyword(kw, "SORTBY"))
        {
            long n;
            if (i + 1 >= a.length || !parseNArgs(a[i + 1].str, n))
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for SORTBY: Could not convert argument to expected type");
                return false;
            }
            if (i + 2 + n > a.length)
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for SORTBY: Expected an argument, but none provided");
                return false;
            }
            if (pl.curArrange >= 0 && pl.steps[pl.curArrange].sort.length)
            {
                perr(o, "SEARCH_PARSE_ARGS", "Multiple SORTBY steps are not allowed. Sort multiple fields in a single step");
                return false;
            }
            if (pl.curArrange >= 0 && pl.steps[pl.curArrange].zeroLimit)
            {
                // folded into a LIMIT 0 0 (count only): nothing is sorted, so
                // redis:8 never resolves the keys
                i += 2 + cast(size_t) n;
                if (i < a.length && eqICKeyword(a[i].str, "MAX"))
                    i += 2;
                continue;
            }
            immutable end = i + 2 + cast(size_t) n;
            AList!SortKey keys;
            immutable stepAt = pl.curArrange >= 0 ? pl.curArrange : cast(int) pl.steps.length;
            pl.curStep = stepAt;
            for (size_t j = i + 2; j < end; j++)
            {
                auto t = a[j].str;
                if (t.length == 0 || t[0] != '@')
                {
                    perr(o, "SEARCH_PARSE_ARGS", "MISSING ASC or DESC after sort field (", t, ")");
                    return false;
                }
                auto nm = t[1 .. $];
                immutable k = resolveImplicit(pl, ar, nm);
                if (k < 0 || pl.segs[pl.segs.length - 1].keys[k].born >= stepAt)
                {
                    perr(o, "SEARCH_PROP_NOT_FOUND", "Property `", nm, "` not loaded nor in schema");
                    return false;
                }
                bool desc;
                if (j + 1 < end && (eqICKeyword(a[j + 1].str, "ASC") || eqICKeyword(a[j + 1].str, "DESC")))
                {
                    desc = eqICKeyword(a[j + 1].str, "DESC");
                    j++;
                }
                keys.put(ar, SortKey(k, desc));
            }
            i = end;
            long mx = 0;
            bool mxSet;
            if (i < a.length && eqICKeyword(a[i].str, "MAX"))
            {
                if (i + 1 >= a.length || !parseLong(a[i + 1].str, mx) || mx < 0)
                {
                    perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for MAX: Could not convert argument to expected type");
                    return false;
                }
                mxSet = true;
                i += 2;
            }
            if (keys.length == 0 && !mxSet)
                continue; // SORTBY 0: nothing
            auto st = arrangeStep(pl, ar);
            st.sort = keys[].dup2(ar);
            if (mxSet)
            {
                if (st.limSet && !st.zeroLimit)
                    st.num = mx ? mx : st.off ? 0 : 10; // a later MAX replaces the LIMIT's count
                else if (mx > 0)
                {
                    st.maxSet = true; // (MAX 0 alone: the default)
                    st.max = mx;
                }
            }
        }
        else if (eqICKeyword(kw, "GROUPBY"))
        {
            long n;
            if (i + 1 >= a.length || !parseNArgs(a[i + 1].str, n))
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for GROUPBY: Could not convert argument to expected type");
                return false;
            }
            if (i + 2 + n > a.length)
            {
                perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for GROUPBY: Expected an argument, but none provided");
                return false;
            }
            immutable end = i + 2 + cast(size_t) n;
            pl.curStep = cast(int) pl.steps.length;
            Step st;
            st.k = SK.group;
            st.seg = cast(int) pl.segs.length - 1;
            auto gk = ar.allocArray!int(cast(size_t) n + 1)[0 .. cast(size_t) n];
            Lookup nl;
            foreach (j; i + 2 .. end)
            {
                auto t = a[j].str;
                if (t.length == 0 || t[0] != '@')
                {
                    perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for GROUPBY: Unknown property `", t,
                            "`. Did you mean `@");
                    o.truncate(o.length - 2);
                    appendSanitized(o, t);
                    o.append("`?\r\n");
                    return false;
                }
                immutable k = resolveImplicit(pl, ar, t[1 .. $]);
                if (k < 0)
                {
                    perr(o, "SEARCH_PROP_NOT_FOUND", "No such property `", t[1 .. $], "`");
                    return false;
                }
                gk[j - i - 2] = k;
                if (nl.find(t[1 .. $]) < 0)
                {
                    AKey nk;
                    nk.name = ar.dupString(t[1 .. $]);
                    nk.firstUse = pl.curStep;
                    nl.add(ar, nk);
                }
            }
            st.gk = gk;
            i = end;
            AList!Red reds;
            while (i < a.length && eqICKeyword(a[i].str, "REDUCE"))
            {
                Red rd;
                rd.seg = st.seg;
                if (!parseReducer(pl, ar, a, i, rd, nl, o))
                    return false;
                reds.put(ar, rd);
            }
            st.reds = reds[].dup2(ar);
            pl.segs.put(ar, nl);
            st.oseg = cast(int) pl.segs.length - 1;
            pl.steps.put(ar, st);
            pl.grouped = true;
            pl.curArrange = -1;
        }
        else
        {
            unknownArg(o, kw, i);
            return false;
        }
    }
    foreach (si; 0 .. pl.segs.length)
        reorderSlots(pl, ar, cast(int) si);
    // a field read before the LOAD that reads it from the document is
    // reported as "(null)" when missing (redis:8's wording)
    void markNull(ENode* e, const(Lookup)* lk, int at)
    {
        if (e is null)
            return;
        if (e.k == EK.prop && e.key >= 0 && e.key < lk.keys.length)
            e.nullName = lk.keys[e.key].loadedAt > at;
        foreach (c; e.args)
            markNull(c, lk, at);
    }

    foreach (si, ref st; pl.steps[])
        markNull(st.e, &pl.segs[st.seg], cast(int) si);
    // a loader's first batch is as large as a later LIMIT with an offset
    // needs (any later batch: everything left); otherwise everything at once
    foreach (si, ref st; pl.steps[])
    {
        if (st.k != SK.load)
            continue;
        foreach (ref nx; pl.steps[][si + 1 .. $])
        {
            if (nx.k == SK.group)
                break;
            if (nx.k == SK.arrange)
            {
                if (nx.sort.length == 0 && nx.limSet && nx.off > 0)
                    st.batch = nx.off + nx.num;
                break;
            }
        }
    }
    return true;
}

/// Order a segment's slots by the plan step that first uses them (stable):
/// redis:8 creates them while building its processors in plan order, and the
/// reply lists a row's fields in slot order.
private void reorderSlots(ref Plan pl, ref Arena ar, int seg) @nogc nothrow @trusted
{
    import std.algorithm.sorting : sort;

    auto lk = &pl.segs.d[seg];
    immutable n = lk.keys.length;
    if (n < 2)
        return;
    auto ord = ar.allocArray!size_t(n + 1)[0 .. n];
    foreach (i; 0 .. n)
        ord[i] = i;
    auto ks = lk.keys[];
    sort!((a, b) => ks[a].firstUse < ks[b].firstUse || (ks[a].firstUse == ks[b].firstUse
            && (ks[a].firstSeq < ks[b].firstSeq || (ks[a].firstSeq == ks[b].firstSeq && a < b))))(ord);
    auto remap = ar.allocArray!int(n + 1);
    AList!AKey nk;
    foreach (newi, oldi; ord)
    {
        remap[oldi] = cast(int) newi;
        nk.put(ar, ks[oldi]);
    }
    lk.keys = nk;
    void fixE(ENode* e)
    {
        if (e is null)
            return;
        if (e.k == EK.prop && e.key >= 0)
            e.key = remap[e.key];
        foreach (x; e.args)
            fixE(x);
    }

    foreach (ref st; pl.steps[])
    {
        if (st.seg == seg)
        {
            fixE(st.e);
            if (st.dst >= 0)
                st.dst = remap[st.dst];
            foreach (ref sk; st.sort)
                sk.key = remap[sk.key];
            foreach (ref g; st.gk)
                g = remap[g];
            foreach (ref r; st.reds)
            {
                if (r.arg >= 0)
                    r.arg = remap[r.arg];
                if (r.by >= 0)
                    r.by = remap[r.by];
                foreach (ref f; r.fields)
                    f = remap[f];
                foreach (ref sk; r.sort)
                    sk.key = remap[sk.key];
            }
        }
        if (st.k == SK.group && st.oseg == seg)
            foreach (ref r; st.reds)
                r.outKey = remap[r.outKey];
    }
    if (seg == 0)
    {
        if (pl.scoreKey >= 0)
            pl.scoreKey = remap[pl.scoreKey];
        foreach (ref le; pl.lents[])
            le.key = remap[le.key];
    }
}

/// The arrange step (SORTBY / LIMIT) of the current segment, created at this
/// position if there is none yet: redis:8 folds a segment's SORTBY and LIMIT
/// into the first of them.
private Step* arrangeStep(ref Plan pl, ref Arena ar) @nogc nothrow
{
    if (pl.curArrange < 0)
    {
        Step st;
        st.k = SK.arrange;
        st.seg = cast(int) pl.segs.length - 1;
        pl.steps.put(ar, st);
        pl.curArrange = cast(int) pl.steps.length - 1;
    }
    return &pl.steps[pl.curArrange];
}

/// Default reducer alias: `__generated_alias<name><args>` lowercased, `@`s
/// dropped, the arguments joined by commas.
private const(char)[] genAlias(scope const(char)[] fn, const(RVal)[] args, ref Arena ar) @nogc nothrow @trusted
{
    size_t len = 17 + fn.length;
    foreach (ref x; args)
        len += x.str.length + 1;
    auto b = ar.allocArray!char(len + 1);
    size_t n = 0;
    void put(scope const(char)[] s, bool lower)
    {
        foreach (ch; s)
            b[n++] = lower && ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    }

    put("__generated_alias", false);
    put(fn, true);
    foreach (k, ref x; args)
    {
        if (k)
            put(",", false);
        put(propName(x.str), true);
    }
    return b[0 .. n];
}

private bool parseReducer(ref Plan pl, ref Arena ar, const(RVal)[] a, ref size_t i, ref Red rd,
        ref Lookup nl, ref ByteBuffer o) @nogc nothrow @trusted
{
    // REDUCE <fn> <nargs> <args...> [AS name]
    if (i + 1 >= a.length)
    {
        perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for REDUCE: SUCCESS");
        return false;
    }
    auto fn = a[i + 1].str;
    static immutable string[13] names = ["COUNT", "COUNT_DISTINCT", "COUNT_DISTINCTISH", "SUM",
        "MIN", "MAX", "AVG", "STDDEV", "QUANTILE", "TOLIST", "FIRST_VALUE", "RANDOM_SAMPLE",
        "COLLECT"];
    int ki = -1;
    foreach (k, nm; names)
        if (eqICKeyword(fn, nm))
            ki = cast(int) k;
    if (ki < 0)
    {
        perr(o, "SEARCH_REDUCER_NOT_FOUND", "No such reducer: ", fn);
        return false;
    }
    rd.k = cast(RK) ki;
    long n;
    if (i + 2 >= a.length || !parseNArgs(a[i + 2].str, n))
    {
        perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", fn, ": Could not convert argument to expected type");
        return false;
    }
    if (i + 3 + n > a.length)
    {
        perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", fn, ": Expected an argument, but none provided");
        return false;
    }
    auto args = a[i + 3 .. i + 3 + cast(size_t) n];
    i += 3 + cast(size_t) n;

    int need(size_t idx, bool keyOk = false)
    {
        if (idx >= args.length)
            return -2;
        auto nm = propName(args[idx].str);
        immutable k = resolveImplicit(pl, ar, nm, keyOk);
        if (k < 0)
        {
            perr(o, "SEARCH_PROP_NOT_FOUND", "Property not loaded nor in pipeline: `", nm, "`");
            return -1;
        }
        return k;
    }

    void missing()
    {
        perr(o, "SEARCH_PARSE_ARGS", "Missing arguments for ", names[ki]);
    }

    final switch (rd.k)
    {
    case RK.count:
        if (args.length)
        {
            perr(o, "SEARCH_ATTR_BAD", "Count accepts 0 values only");
            return false;
        }
        break;
    case RK.countDistinct, RK.countDistinctish, RK.sum, RK.min, RK.max, RK.avg,
            RK.stddev, RK.tolist:
            if (args.length < 1)
            {
                missing();
                return false;
            }
        rd.arg = need(0);
        if (rd.arg < 0)
            return false;
        break;
    case RK.quantile:
        if (args.length < 2)
        {
            missing();
            return false;
        }
        rd.arg = need(0);
        if (rd.arg < 0)
            return false;
        if (!parseDouble(args[1].str, rd.q))
        {
            perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for QUANTILE: Could not convert argument to expected type");
            return false;
        }
        if (!(rd.q >= 0 && rd.q <= 1))
        {
            perr(o, "SEARCH_PARSE_ARGS", "Percentage must be between 0.0 and 1.0");
            return false;
        }
        break;
    case RK.firstValue:
        if (args.length < 1)
        {
            missing();
            return false;
        }
        rd.arg = need(0);
        if (rd.arg < 0)
            return false;
        if (args.length >= 3 && eqICKeyword(args[1].str, "BY"))
        {
            rd.by = need(2);
            if (rd.by < 0)
                return false;
            if (args.length >= 4)
                rd.byDesc = eqICKeyword(args[3].str, "DESC");
        }
        break;
    case RK.randomSample:
        if (args.length < 2)
        {
            missing();
            return false;
        }
        rd.arg = need(0);
        if (rd.arg < 0)
            return false;
        if (!parseLong(args[1].str, rd.sample) || rd.sample < 0)
        {
            perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for RANDOM_SAMPLE: Could not convert argument to expected type");
            return false;
        }
        break;
    case RK.collect:
        {
            size_t j = 0;
            if (j >= args.length || !eqICKeyword(args[j].str, "FIELDS"))
            {
                missing();
                return false;
            }
            j++;
            if (j < args.length && args[j].str == "*")
            {
                rd.fieldsAll = true;
                j++;
            }
            else
            {
                long nf;
                if (j >= args.length || !parseNArgs(args[j].str, nf) || j + 1 + nf > args.length)
                {
                    missing();
                    return false;
                }
                auto fs = ar.allocArray!int(cast(size_t) nf + 1)[0 .. cast(size_t) nf];
                foreach (q; 0 .. cast(size_t) nf)
                {
                    immutable k = need(j + 1 + q, true);
                    if (k < 0)
                        return false;
                    fs[q] = k;
                }
                rd.fields = fs;
                j += 1 + cast(size_t) nf;
            }
            while (j < args.length)
            {
                if (eqICKeyword(args[j].str, "DISTINCT"))
                {
                    rd.distinct = true;
                    j++;
                }
                else if (eqICKeyword(args[j].str, "SORTBY"))
                {
                    long ns;
                    if (j + 1 >= args.length || !parseNArgs(args[j + 1].str, ns) || j + 2 + ns > args.length)
                    {
                        missing();
                        return false;
                    }
                    AList!SortKey sk;
                    immutable se = j + 2 + cast(size_t) ns;
                    for (size_t q = j + 2; q < se; q++)
                    {
                        immutable k = need(q);
                        if (k < 0)
                            return false;
                        bool desc;
                        if (q + 1 < se && (eqICKeyword(args[q + 1].str, "ASC")
                                || eqICKeyword(args[q + 1].str, "DESC")))
                        {
                            desc = eqICKeyword(args[q + 1].str, "DESC");
                            q++;
                        }
                        sk.put(ar, SortKey(k, desc));
                    }
                    rd.sort = sk[].dup2(ar);
                    j = se;
                }
                else if (eqICKeyword(args[j].str, "LIMIT"))
                {
                    if (j + 2 >= args.length || !parseLong(args[j + 1].str, rd.off)
                            || !parseLong(args[j + 2].str, rd.cnt) || rd.off < 0 || rd.cnt < 0)
                    {
                        perr(o, "SEARCH_PARSE_ARGS", "LIMIT needs two numeric arguments");
                        return false;
                    }
                    import std.algorithm.comparison : min;

                    rd.off = min(rd.off, int.max); // (they are added)
                    rd.cnt = min(rd.cnt, int.max);
                    j += 3;
                }
                else
                {
                    unknownArg(o, args[j].str, i - args.length + j - 1);
                    return false;
                }
            }
        }
        break;
    }
    const(char)[] as;
    if (i < a.length && eqICKeyword(a[i].str, "AS"))
    {
        if (i + 1 >= a.length)
        {
            perr(o, "SEARCH_PARSE_ARGS", "Bad arguments for AS: Expected an argument, but none provided");
            return false;
        }
        as = a[i + 1].str;
        i += 2;
    }
    else
        as = genAlias(names[ki], args, ar);
    if (nl.find(as) >= 0)
    {
        perr(o, "SEARCH_FIELD_DUP", "Property `", as, "` specified more than once");
        return false;
    }
    AKey nk;
    nk.name = ar.dupString(as);
    nk.firstUse = pl.curStep;
    rd.outKey = nl.add(ar, nk);
    return true;
}

// ------------------------------------------------------------------ rows

struct Row
{
    AVal[] v;
    ulong seq;
    double dist;
    const(AVal)[] dyn; // LOAD *: the document's fields (name, value)... applied at the LOAD step
    const(AVal)[] lv; // the LOAD stages' document reads (Plan.lents), applied at each stage
}

private AVal getv(ref const Row r, int k) @nogc nothrow
{
    return k >= 0 && k < r.v.length ? r.v[k] : AVal.init;
}

/// Before the query is known, the yields a query names must be resolvable by
/// the pipeline: pre-register the names the query text declares (KNN AS,
/// $YIELD_DISTANCE_AS, the default __<field>_score) — found by a light scan.
private void preRegisterYields(ref Plan pl, ref Arena ar, const(char)[] q) @nogc nothrow @trusted
{
    auto lk = &pl.segs[0];
    void reg(scope const(char)[] nm)
    {
        if (nm.length == 0 || lk.find(nm) >= 0)
            return;
        AKey k;
        k.name = ar.dupString(nm);
        k.src = Src.yield;
        k.firstUse = -2;
        lk.add(ar, k);
    }

    // "AS <name>" after KNN, "$YIELD_DISTANCE_AS: <name>", "__<vecfield>_score"
    for (size_t i = 0; i + 1 < q.length; i++)
    {
        if (i + 3 <= q.length && eqICKeyword(q[i .. i + 3], "KNN"))
        {
            // KNN k @field $vec [AS name]
            size_t j = i + 3;
            auto close = j;
            while (close < q.length && q[close] != ']')
                close++;
            auto inner = q[j .. close];
            // the vector field
            size_t at = 0;
            while (at < inner.length && inner[at] != '@')
                at++;
            if (at < inner.length)
            {
                size_t e = at + 1;
                while (e < inner.length && isNameByte(inner[e]))
                    e++;
                auto fname = inner[at + 1 .. e];
                char[300] b = void;
                if (fname.length + 8 <= b.length)
                {
                    b[0 .. 2] = "__";
                    b[2 .. 2 + fname.length] = fname;
                    b[2 + fname.length .. 8 + fname.length] = "_score";
                    bool hasAs;
                    for (size_t w = 0; w + 2 <= inner.length; w++)
                        if (eqICKeyword(inner[w .. w + 2], "AS") && (w == 0 || inner[w - 1] == ' ')
                                && (w + 2 == inner.length || inner[w + 2] == ' '))
                        {
                            size_t s = w + 2;
                            while (s < inner.length && inner[s] == ' ')
                                s++;
                            size_t e2 = s;
                            while (e2 < inner.length && inner[e2] != ' ')
                                e2++;
                            reg(inner[s .. e2]);
                            hasAs = true;
                        }
                    if (!hasAs)
                        reg(b[0 .. fname.length + 8]);
                }
            }
            i = close;
        }
        else if (q[i] == '$' && i + 18 <= q.length && eqICKeyword(q[i + 1 .. i + 18], "YIELD_DISTANCE_AS"))
        {
            size_t s = i + 18;
            while (s < q.length && (q[s] == ':' || q[s] == ' '))
                s++;
            size_t e = s;
            while (e < q.length && isNameByte(q[e]))
                e++;
            reg(q[s .. e]);
            i = e;
        }
    }
    if (pl.addScores)
        reg("__score");
}

// ------------------------------------------------------------------ evaluation

enum EErr : ubyte
{
    none,
    notFound, // a property the row lacks
    numeric, // a value arithmetic cannot read as a number
    convert, // ordering a string against a number
    custom, // msg
}

struct Exec
{
    Plan* pl;
    Arena* ar;
    long counter;
    EErr err;
    const(char)[] errName;
    char[300] emsg;
    size_t elen;
    const(char)[] ecode;
    // per-step state
    StepState[] ss;
    Row[] rows; // the root's
    size_t rootPos;
    bool cursorMode;
    long batch; // loader batch in cursor mode
    ulong rng = 0x9E3779B97F4A7C15;

    void custom(scope const(char)[] code, scope const(char)[] a, scope const(char)[] b = null,
            scope const(char)[] c = null, scope const(char)[] d = null, scope const(char)[] e = null) @nogc nothrow
    {
        err = EErr.custom;
        ecode = code;
        elen = 0;
        const(char)[][5] parts = [a, b, c, d, e];
        foreach (part; parts)
            foreach (ch; part)
                if (elen < emsg.length)
                    emsg[elen++] = ch;
    }
}

struct StepState
{
    AList!Row buf;
    size_t pos;
    bool filled, eof;
    long skipped, yielded;
}

private bool toNumArith(ref const AVal v, out double d) @nogc nothrow
{
    if (v.k == VK.num)
    {
        d = v.n;
        return true;
    }
    if (v.k == VK.str)
        return strToNum(v.s, d);
    return false;
}

/// Compare for ordering: <0 / 0 / >0; false = a string that is no number met a number.
private bool cmpVals(ref const AVal a, ref const AVal b, out int c) @nogc nothrow @trusted
{
    c = 0;
    if ((a.jbad && b.k == VK.num) || (b.jbad && a.k == VK.num))
        return false;
    immutable an = a.k == VK.nul || a.k == VK.none, bn = b.k == VK.nul || b.k == VK.none;
    if (an || bn)
    {
        c = an && bn ? 0 : an ? -1 : 1;
        return true;
    }
    if (a.jarr != b.jarr && a.k == VK.str && b.k == VK.str)
    {
        c = a.jarr ? -1 : 1;
        return true;
    }
    if (a.k == VK.num && b.k == VK.num)
    {
        c = a.n < b.n ? -1 : a.n > b.n ? 1 : 0;
        return true;
    }
    if (a.k == VK.str && b.k == VK.str)
    {
        immutable m = a.s.length < b.s.length ? a.s.length : b.s.length;
        immutable r = m ? memcmp(a.s.ptr, b.s.ptr, m) : 0;
        c = r != 0 ? (r < 0 ? -1 : 1) : (a.s.length < b.s.length ? -1 : a.s.length > b.s.length ? 1 : 0);
        return true;
    }
    if (a.k == VK.arr && b.k == VK.arr)
    {
        foreach (i; 0 .. (a.a.length < b.a.length ? a.a.length : b.a.length))
        {
            if (!cmpVals(a.a[i], b.a[i], c))
                return false;
            if (c)
                return true;
        }
        c = a.a.length < b.a.length ? -1 : a.a.length > b.a.length ? 1 : 0;
        return true;
    }
    if (a.k == VK.arr || b.k == VK.arr)
    {
        c = a.k == VK.arr ? 1 : -1;
        return true;
    }
    // number against string: the string read as a number
    double x, y;
    if (a.k == VK.num)
    {
        x = a.n;
        if (!strToNum(b.s, y))
            return false;
    }
    else
    {
        y = b.n;
        if (!strToNum(a.s, x))
            return false;
    }
    c = x < y ? -1 : x > y ? 1 : 0;
    return true;
}

private bool eqVals(ref const AVal a, ref const AVal b) @nogc nothrow
{
    immutable an = a.k == VK.nul || a.k == VK.none, bn = b.k == VK.nul || b.k == VK.none;
    if (an || bn)
        return an && bn;
    if (a.k == VK.arr || b.k == VK.arr)
    {
        if (a.k != b.k || a.a.length != b.a.length)
            return false;
        foreach (i; 0 .. a.a.length)
            if (!eqVals(a.a[i], b.a[i]))
                return false;
        return true;
    }
    int c;
    if (!cmpVals(a, b, c))
        return false;
    return c == 0;
}

private bool typeErr(ref Exec x, scope const(char)[] fn, int argi, ref const AVal v, bool str) @nogc nothrow
{
    char[16] t = void, n = void;
    immutable lt = snprintf(t.ptr, t.length, "%d", typeCode(v));
    immutable ln = snprintf(n.ptr, n.length, "%d", argi);
    if (str)
    {
        x.custom("SEARCH_PARSE_ARGS", "Invalid type (", t[0 .. lt], ") for argument ", n[0 .. ln],
                " in function '");
        app(x, fn);
        app(x, "'. VALIDATE_ARG__STRING(v, ");
        app(x, n[0 .. ln]);
        app(x, ") was false.");
    }
    else
    {
        x.custom("SEARCH_PARSE_ARGS", "Invalid type (", t[0 .. lt], ") for argument ", n[0 .. ln],
                " in function '");
        app(x, fn);
        app(x, "'. VALIDATE_ARG__TYPE(v, RSValueType_Number) was false.");
    }
    return false;
}

private void app(ref Exec x, scope const(char)[] s) @nogc nothrow
{
    foreach (ch; s)
        if (x.elen < x.emsg.length)
            x.emsg[x.elen++] = ch;
}

private bool evalE(ref Exec x, ENode* e, ref Row r, out AVal res) @nogc nothrow @trusted
{
    final switch (e.k)
    {
    case EK.lit:
        res = e.v;
        return true;
    case EK.prop:
        res = getv(r, e.key);
        if (res.k == VK.none)
        {
            x.err = EErr.notFound;
            x.errName = e.nullName ? "(null)" : e.name;
            return false;
        }
        return true;
    case EK.not:
        {
            AVal v;
            if (!evalE(x, e.args[0], r, v))
                return false;
            res = mkNum(truthy(v) ? 0 : 1);
            return true;
        }
    case EK.and, EK.or:
        {
            AVal v;
            if (!evalE(x, e.args[0], r, v))
                return false;
            immutable t = truthy(v);
            if (e.k == EK.and && !t)
            {
                res = mkNum(0);
                return true;
            }
            if (e.k == EK.or && t)
            {
                res = mkNum(1);
                return true;
            }
            if (!evalE(x, e.args[1], r, v))
                return false;
            res = mkNum(truthy(v) ? 1 : 0);
            return true;
        }
    case EK.bin:
        {
            AVal a, b;
            if (!evalE(x, e.args[0], r, a) || !evalE(x, e.args[1], r, b))
                return false;
            switch (e.op)
            {
            case T.eq:
                res = mkNum(eqVals(a, b) ? 1 : 0);
                return true;
            case T.ne:
                res = mkNum(eqVals(a, b) ? 0 : 1);
                return true;
            case T.lt, T.le, T.gt, T.ge:
                {
                    int c;
                    if (!cmpVals(a, b, c))
                    {
                        x.err = EErr.convert;
                        return false;
                    }
                    bool t = e.op == T.lt ? c < 0 : e.op == T.le ? c <= 0 : e.op == T.gt ? c > 0 : c >= 0;
                    res = mkNum(t ? 1 : 0);
                    return true;
                }
            default:
                break;
            }
            double p, q;
            if (!toNumArith(a, p) || !toNumArith(b, q))
            {
                x.err = EErr.numeric;
                return false;
            }
            double v;
            switch (e.op)
            {
            case T.plus:
                v = p + q;
                break;
            case T.minus:
                v = p - q;
                break;
            case T.mul:
                v = p * q;
                break;
            case T.div:
                v = p / q;
                break;
            case T.mod:
                v = fmod(p, q);
                break;
            case T.pow:
                v = pow(p, q);
                break;
            default:
                v = double.nan;
            }
            res = mkNum(v);
            return true;
        }
    case EK.fn:
        return evalFn(x, e, r, res);
    }
}

private double mathNum(ref const AVal v) @nogc nothrow
{
    double d;
    if (v.k == VK.num)
        return v.n;
    if (v.k == VK.str && strToNum(v.s, d))
        return d;
    return double.nan;
}

private bool timeNum(ref const AVal v, out long t) @nogc nothrow
{
    double d;
    if (v.k == VK.num)
        d = v.n;
    else if (!(v.k == VK.str && strToNum(v.s, d)))
        return false;
    if (d != d || d > 9.2e18 || d < -9.2e18)
        return false;
    t = cast(long) d;
    return true;
}

private bool evalFn(ref Exec x, ENode* e, ref Row r, out AVal res) @nogc nothrow @trusted
{
    return evalFn2(x, e, r, res);
}

private bool evalFn2(ref Exec x, ENode* e, ref Row r, out AVal res) @nogc nothrow @trusted
{
    import core.stdc.time : tm, time_t, strftime;
    version (Posix)
        import core.sys.posix.time : gmtime_r;
    else
        static tm* gmtime_r(const time_t* t, tm* to) @nogc nothrow
        {
            import core.stdc.time : gmtime;

            auto g = gmtime(t); // (Windows: a buffer for each thread; null = out of range)
            return g is null ? null : &(*to = *g);
        }

    auto fn = cast(F) e.fn;
    if (fn == F.exists)
    {
        auto a0 = e.args[0];
        if (a0.k == EK.prop)
            res = mkNum(getv(r, a0.key).k != VK.none ? 1 : 0);
        else
        {
            AVal v;
            if (!evalE(x, a0, r, v))
                return false;
            res = mkNum(1);
        }
        return true;
    }
    if (fn == F.case_)
    {
        AVal c;
        if (!evalE(x, e.args[0], r, c))
            return false;
        return evalE(x, e.args[truthy(c) ? 1 : 2], r, res);
    }
    AVal[8] small;
    AVal[] av = e.args.length <= small.length ? small[0 .. e.args.length]
        : x.ar.allocArray!AVal(e.args.length);
    foreach (i, a; e.args)
        if (!evalE(x, a, r, av[i]))
            return false;
    auto ar = x.ar;
    switch (fn)
    {
    case F.log:
        res = mkNum(log(mathNum(av[0])));
        return true;
    case F.abs:
        res = mkNum(fabs(mathNum(av[0])));
        return true;
    case F.ceil:
        res = mkNum(ceil(mathNum(av[0])));
        return true;
    case F.floor:
        res = mkNum(floor(mathNum(av[0])));
        return true;
    case F.log2:
        res = mkNum(log2(mathNum(av[0])));
        return true;
    case F.exp:
        res = mkNum(exp(mathNum(av[0])));
        return true;
    case F.sqrt:
        res = mkNum(sqrt(mathNum(av[0])));
        return true;
    case F.upper, F.lower:
        {
            if (av[0].k != VK.str)
            {
                res = mkNul();
                return true;
            }
            auto s = av[0].s;
            auto b = ar.allocArray!char(s.length + 1);
            foreach (i, ch; s)
                b[i] = fn == F.upper ? (ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch)
                    : (ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch);
            res = mkStr(b[0 .. s.length]);
            return true;
        }
    case F.strlen:
        if (av[0].k != VK.str)
            return typeErr(x, "strlen", 0, av[0], true);
        res = mkNum(cast(double) av[0].s.length);
        return true;
    case F.startswith:
        if (av[0].k != VK.str)
            return typeErr(x, "startswith", 0, av[0], true);
        if (av[1].k != VK.str)
            return typeErr(x, "startswith", 1, av[1], true);
        res = mkNum(av[0].s.length >= av[1].s.length && av[0].s[0 .. av[1].s.length] == av[1].s ? 1 : 0);
        return true;
    case F.contains:
        {
            if (av[0].k != VK.str)
                return typeErr(x, "contains", 0, av[0], true);
            if (av[1].k != VK.str)
                return typeErr(x, "contains", 1, av[1], true);
            auto h = av[0].s, nd = av[1].s;
            if (nd.length == 0)
            {
                res = mkNum(cast(double) h.length + 1);
                return true;
            }
            size_t c = 0;
            if (h.length >= nd.length)
                foreach (i; 0 .. h.length - nd.length + 1)
                    if (h[i .. i + nd.length] == nd)
                        c++;
            res = mkNum(cast(double) c);
            return true;
        }
    case F.substr:
        {
            if (av[0].k != VK.str)
            {
                x.custom("SEARCH_PARSE_ARGS", "Invalid type for substr. Expected string");
                return false;
            }
            if (av[1].k != VK.num)
                return typeErr(x, "substr", 1, av[1], false);
            if (av[2].k != VK.num)
                return typeErr(x, "substr", 2, av[2], false);
            auto s = av[0].s;
            immutable len = cast(long) s.length;
            long off = cast(long) av[1].n, cnt = cast(long) av[2].n;
            if (off < 0)
                off += len;
            if (off < 0 || off > len)
            {
                res = mkStr("");
                return true;
            }
            if (cnt < 0)
                cnt = len - off + cnt;
            if (cnt > len - off)
                cnt = len - off;
            if (cnt <= 0)
            {
                res = mkStr("");
                return true;
            }
            res = mkStr(s[cast(size_t) off .. cast(size_t)(off + cnt)]);
            return true;
        }
    case F.format:
        {
            if (av[0].k != VK.str)
                return typeErr(x, "format", 0, av[0], true);
            auto f = av[0].s;
            AList!char b;
            size_t argi = 1;
            for (size_t i = 0; i < f.length; i++)
            {
                if (f[i] != '%')
                {
                    b.put(*ar, f[i]);
                    continue;
                }
                if (i + 1 >= f.length)
                {
                    x.custom("SEARCH_PARSE_ARGS", "Bad format string!");
                    return false;
                }
                immutable sp = f[++i];
                if (sp == '%')
                {
                    b.put(*ar, '%');
                    continue;
                }
                if (sp != 's')
                {
                    x.custom("SEARCH_PARSE_ARGS", "Unknown format specifier passed");
                    return false;
                }
                if (argi >= av.length)
                {
                    x.custom("SEARCH_PARSE_ARGS", "Not enough arguments for format");
                    return false;
                }
                foreach (ch; valText(av[argi++], *ar))
                    b.put(*ar, ch);
            }
            res = mkStr(b[]);
            return true;
        }
    case F.matchedTerms:
        res = mkNul();
        return true;
    case F.split:
        {
            if (av[0].k != VK.str)
                return typeErr(x, "split", 0, av[0], true);
            const(char)[] sep = ",", strip = " ";
            if (av.length >= 2)
            {
                if (av[1].k != VK.str)
                    return typeErr(x, "split", 1, av[1], true);
                sep = av[1].s;
            }
            if (av.length >= 3)
            {
                if (av[2].k != VK.str)
                    return typeErr(x, "split", 2, av[2], true);
                strip = av[2].s;
            }
            bool inSet(char ch, scope const(char)[] set)
            {
                foreach (c; set)
                    if (c == ch)
                        return true;
                return false;
            }

            AList!AVal parts;
            auto s = av[0].s;
            size_t st = 0;
            foreach (i; 0 .. s.length + 1)
            {
                if (i < s.length && !inSet(s[i], sep))
                    continue;
                auto piece = s[st .. i];
                while (piece.length && inSet(piece[0], strip))
                    piece = piece[1 .. $];
                while (piece.length && inSet(piece[$ - 1], strip))
                    piece = piece[0 .. $ - 1];
                if (piece.length)
                    parts.put(*ar, mkStr(piece));
                st = i + 1;
            }
            res.k = VK.arr;
            res.a = parts[].dup2(*ar);
            return true;
        }
    case F.timefmt:
        {
            long t;
            if (!timeNum(av[0], t))
            {
                res = mkNul();
                return true;
            }
            const(char)[] fmt = "%FT%TZ";
            if (av.length >= 2)
            {
                if (av[1].k != VK.str)
                {
                    res = mkNul();
                    return true;
                }
                fmt = av[1].s;
            }
            char[256] fz = void;
            if (fmt.length >= fz.length)
            {
                res = mkNul();
                return true;
            }
            fz[0 .. fmt.length] = fmt[];
            fz[fmt.length] = 0;
            tm tmv;
            time_t tt = cast(time_t) t;
            if (gmtime_r(&tt, &tmv) is null)
            {
                res = mkNul();
                return true;
            }
            char[512] ob = void;
            immutable n = strftime(ob.ptr, ob.length, fz.ptr, &tmv);
            res = mkStr(ar.dupString(ob[0 .. n]));
            return true;
        }
    case F.parsetime:
        {
            if (av[0].k != VK.str)
                return typeErr(x, "parsetime", 0, av[0], true);
            if (av[1].k != VK.str)
                return typeErr(x, "parsetime", 1, av[1], true);
            char[512] sb = void, fb = void;
            if (av[0].s.length >= sb.length || av[1].s.length >= fb.length)
            {
                res = mkNul();
                return true;
            }
            sb[0 .. av[0].s.length] = av[0].s[];
            sb[av[0].s.length] = 0;
            fb[0 .. av[1].s.length] = av[1].s[];
            fb[av[1].s.length] = 0;
            tm tmv;
            version (Posix)
                immutable ok = strptime(sb.ptr, fb.ptr, &tmv) !is null;
            else
            {
                size_t end;
                immutable ok = parseTime(av[0].s, av[1].s, tmv, end);
            }
            if (!ok)
            {
                res = mkNul();
                return true;
            }
            res = mkNum(cast(double) toSeconds(tmv));
            return true;
        }
    case F.day, F.hour, F.minute, F.month, F.dayofweek, F.dayofmonth, F.dayofyear,
            F.year, F.monthofyear:
            {
                long t;
                if (!timeNum(av[0], t) || t < 0)
                {
                    res = mkNul();
                    return true;
                }
                tm tmv;
                time_t tt = cast(time_t) t;
                if (gmtime_r(&tt, &tmv) is null)
                {
                    res = mkNul();
                    return true;
                }
                double v;
                switch (fn)
                {
                case F.day:
                    v = cast(double)(t - t % 86400);
                    break;
                case F.hour:
                    v = cast(double)(t - t % 3600);
                    break;
                case F.minute:
                    v = cast(double)(t - t % 60);
                    break;
                case F.month:
                    tmv.tm_mday = 1;
                    tmv.tm_hour = tmv.tm_min = tmv.tm_sec = 0;
                    v = cast(double) toSeconds(tmv);
                    break;
                case F.dayofweek:
                    v = tmv.tm_wday;
                    break;
                case F.dayofmonth:
                    v = tmv.tm_mday;
                    break;
                case F.dayofyear:
                    v = tmv.tm_yday;
                    break;
                case F.year:
                    v = tmv.tm_year + 1900;
                    break;
                default:
                    v = tmv.tm_mon;
                    break;
                }
                res = mkNum(v);
                return true;
            }
    case F.geodistance:
        {
            double[4] c;
            size_t nc = 0;
            foreach (ref v; av)
            {
                if (v.k == VK.str)
                {
                    double lo, la;
                    if (!geoPair(v.s, lo, la, x))
                        return false;
                    if (nc + 2 > 4)
                        break;
                    c[nc++] = lo;
                    c[nc++] = la;
                }
                else if (v.k == VK.num)
                {
                    if (nc + 1 > 4)
                        break;
                    c[nc++] = v.n;
                }
                else
                {
                    res = mkNul();
                    return true;
                }
            }
            if (nc != 4)
            {
                res = mkNul();
                return true;
            }
            immutable d = geoDist(c[0], c[1], c[2], c[3]);
            res = mkNum(floor(d * 100 + 0.5) / 100);
            return true;
        }
    case F.toNumber:
        {
            double d;
            if (av[0].k == VK.num)
            {
                res = av[0];
                return true;
            }
            if (av[0].k == VK.str && strToNum(av[0].s, d))
            {
                res = mkNum(d);
                return true;
            }
            x.custom("SEARCH_PARSE_ARGS", "to_number: cannot convert string '", valText(av[0], *ar), "'");
            return false;
        }
    case F.toStr:
        res = mkStr(valText(av[0], *ar, true));
        return true;
    default:
        res = mkNul();
        return true;
    }
}

version (Posix)
{
    extern (C) private char* strptime(const(char)* s, const(char)* fmt, void* tm) @nogc nothrow;
    extern (C) private long timegm(void* tm) @nogc nothrow;

    private long toSeconds(ref typeof(imported!"core.stdc.time".tm.init) t) @nogc nothrow
    {
        return timegm(&t);
    }
}
else
{
    import dreads.timeparse : parseTime, toSeconds = utcSeconds;
}

private bool geoPair(scope const(char)[] s, out double lon, out double lat, ref Exec x) @nogc nothrow
{
    import dreads.ftgeo : parseGeoPair;

    char[256] mb = void;
    const(char)[] msg;
    if (parseGeoPair(s, lon, lat, mb, msg, false))
        return true;
    // msg = "SEARCH_PARSE_ARGS text" (the only code without the range check);
    // custom() copies the text, the code must outlive this frame
    enum code = "SEARCH_PARSE_ARGS";
    x.custom(code, msg.length > code.length + 1 ? msg[code.length + 1 .. $] : msg);
    return false;
}

/// Haversine over redis's GEO earth radius (meters).
private double geoDist(double lon1, double lat1, double lon2, double lat2) @nogc nothrow
{
    import core.stdc.math : sin, cos, asin;

    enum R = 6372797.560856;
    enum D2R = 3.14159265358979323846 / 180.0;
    immutable la1 = lat1 * D2R, la2 = lat2 * D2R;
    immutable u = sin((la2 - la1) / 2), v = sin((lon2 * D2R - lon1 * D2R) / 2);
    return 2.0 * R * asin(sqrt(u * u + cos(la1) * cos(la2) * v * v));
}

// ------------------------------------------------------------------ the pull chain

enum : int
{
    P_ERR = -1,
    P_EOF = 0,
    P_ROW = 1,
}

/// Pull the next row out of the first `upto` steps (0 = the root).
private int pull(ref Exec x, size_t upto, ref Row out_) @nogc nothrow @trusted
{
    if (upto == 0)
    {
        if (x.rootPos >= x.rows.length)
            return P_EOF;
        out_ = x.rows[x.rootPos++];
        x.counter++;
        return P_ROW;
    }
    auto st = &x.pl.steps[upto - 1];
    auto ss = &x.ss[upto - 1];
    final switch (st.k)
    {
    case SK.load:
        {
            // a buffering stage (redis:8 loads documents in batches)
            for (;;)
            {
                if (ss.pos < ss.buf.length)
                {
                    out_ = ss.buf[ss.pos++];
                    return P_ROW;
                }
                if (ss.eof)
                    return P_EOF;
                ss.buf.n = 0;
                ss.pos = 0;
                immutable long bsz = x.cursorMode ? x.batch : ss.yielded++ == 0 ? st.batch : 0;
                for (;;)
                {
                    if (bsz > 0 && cast(long) ss.buf.length >= bsz)
                        break;
                    Row r;
                    immutable rc = pull(x, upto - 1, r);
                    if (rc == P_ROW)
                    {
                        if (st.all)
                            applyDyn(x, r);
                        foreach (q; st.ent0 .. st.ent1)
                        {
                            immutable k = x.pl.lents[q].key;
                            if (q < r.lv.length && r.lv[q].k != VK.none)
                                setSlot(x, r, k, r.lv[q]);
                        }
                        ss.buf.put(*x.ar, r);
                        continue;
                    }
                    if (rc == P_ERR)
                        return P_ERR; // the batch is lost with it
                    ss.eof = true;
                    break;
                }
            }
        }
    case SK.filter:
        for (;;)
        {
            immutable rc = pull(x, upto - 1, out_);
            if (rc != P_ROW)
                return rc;
            AVal v;
            if (!evalE(x, st.e, out_, v))
                return P_ERR;
            if (truthy(v))
                return P_ROW;
            x.counter--;
        }
    case SK.apply:
        {
            immutable rc = pull(x, upto - 1, out_);
            if (rc != P_ROW)
                return rc;
            AVal v;
            if (!evalE(x, st.e, out_, v))
                return P_ERR;
            if (st.dst >= out_.v.length)
            {
                auto nv = x.ar.allocArray!AVal(st.dst + 1);
                nv[0 .. out_.v.length] = out_.v[];
                foreach (q; out_.v.length .. st.dst + 1)
                    nv[q] = AVal.init;
                out_.v = nv;
            }
            out_.v[st.dst] = v;
            return P_ROW;
        }
    case SK.arrange:
        return pullArrange(x, upto, *st, *ss, out_);
    case SK.group:
        if (!ss.filled)
        {
            ss.filled = true;
            if (!runGroup(x, upto, *st, *ss))
                return P_ERR;
        }
        if (ss.pos < ss.buf.length)
        {
            out_ = ss.buf[ss.pos++];
            return P_ROW;
        }
        return P_EOF;
    }
}

private int pullArrange(ref Exec x, size_t upto, ref Step st, ref StepState ss, ref Row out_) @nogc nothrow @trusted
{
    // the sorted source (or the upstream itself)
    int src(ref Row r)
    {
        if (st.sort.length == 0)
            return pull(x, upto - 1, r);
        if (!ss.filled)
        {
            ss.filled = true;
            for (;;)
            {
                Row q;
                immutable rc = pull(x, upto - 1, q);
                if (rc == P_ERR)
                    return P_ERR;
                if (rc == P_EOF)
                    break;
                ss.buf.put(*x.ar, q);
            }
            if (!sortRows(x, ss.buf[], st.sort))
                return P_ERR;
            long mx = 10;
            if (st.limSet)
                mx = st.num == 0 ? 0 : st.off + st.num;
            else if (st.maxSet)
                mx = st.max;
            if (mx > 0 && mx < cast(long) ss.buf.length)
                ss.buf.n = cast(size_t) mx;
        }
        if (ss.pos < ss.buf.length)
        {
            r = ss.buf[ss.pos++];
            return P_ROW;
        }
        return P_EOF;
    }

    if (!st.limSet)
        return src(out_);
    if (st.num == 0)
    {
        // LIMIT x 0: count only — everything is pulled, nothing is returned
        for (;;)
        {
            Row r;
            immutable rc = src(r);
            if (rc != P_ROW)
                return rc;
        }
    }
    while (ss.skipped < st.off)
    {
        Row r;
        immutable rc = src(r);
        if (rc != P_ROW)
            return rc;
        ss.skipped++;
    }
    if (ss.yielded >= st.num)
        return P_EOF;
    immutable rc = src(out_);
    if (rc == P_ROW)
        ss.yielded++;
    return rc;
}

/// Stable sort by the keys; ties in arrival order (reversed when the first key
/// is descending). A missing value sorts last either way; NULL lowest.
private bool sortRows(ref Exec x, Row[] rows, const(SortKey)[] keys) @nogc nothrow @trusted
{
    import std.algorithm.sorting : sort;

    immutable n = rows.length;
    auto idx = x.ar.allocArray!size_t(n + 1)[0 .. n];
    foreach (i; 0 .. n)
        idx[i] = i;
    bool bad;
    immutable tieDesc = keys.length && keys[$ - 1].desc;
    bool less(size_t ia, size_t ib)
    {
        foreach (ref k; keys)
        {
            auto va = getv(rows[ia], k.key), vb = getv(rows[ib], k.key);
            immutable ma = va.k == VK.none, mb = vb.k == VK.none;
            if (ma || mb)
            {
                if (ma && mb)
                    continue;
                return mb; // the present one first
            }
            int c;
            if (!cmpVals(va, vb, c))
            {
                bad = true;
                return false;
            }
            if (k.desc)
                c = -c;
            if (c)
                return c < 0;
        }
        if (x.pl.hybrid)
        {
            // FT.HYBRID: ties in document order
            immutable sa = rows[ia].seq, sb = rows[ib].seq;
            if (sa != sb)
                return tieDesc ? sa > sb : sa < sb;
        }
        return tieDesc ? ia > ib : ia < ib;
    }

    sort!((a, b) => less(a, b))(idx);
    if (bad)
    {
        x.err = EErr.convert;
        return false;
    }
    auto tmp = x.ar.allocArray!Row(n + 1)[0 .. n];
    foreach (i; 0 .. n)
        tmp[i] = rows[idx[i]];
    rows[] = tmp[];
    return true;
}

// ------------------------------------------------------------------ GROUPBY

private struct RState
{
    double sum = 0, sumsq = 0, cnt = 0;
    double mn = double.infinity, mx = -double.infinity;
    AVal best; // MIN/MAX of strings, FIRST_VALUE
    AVal byv;
    bool have;
    AList!AVal vals; // QUANTILE numbers (as nums), TOLIST / RANDOM_SAMPLE values
    HashMap!bool* seen; // distinct sets
    AList!(AVal[]) coll; // COLLECT entries (projected values)
    long nseen; // RANDOM_SAMPLE
    bool strMin; // MIN/MAX saw a string
}

private struct Group
{
    AVal[] keys;
    RState[] rs;
}

/// A value's identity bytes (group keys, distinct sets).
private void encVal(ref const AVal v, ref AList!char b, ref Arena ar) @nogc nothrow @trusted
{
    final switch (v.k)
    {
    case VK.none, VK.nul:
        b.put(ar, 'z');
        break;
    case VK.num:
        b.put(ar, 'n');
        double d = v.n == 0 ? 0.0 : v.n;
        foreach (c; (cast(const(char)*)&d)[0 .. 8])
            b.put(ar, c);
        break;
    case VK.str:
        b.put(ar, 's');
        size_t sl = v.s.length;
        foreach (c; (cast(const(char)*)&sl)[0 .. size_t.sizeof])
            b.put(ar, c);
        foreach (c; v.s)
            b.put(ar, c);
        break;
    case VK.arr:
        b.put(ar, 'a');
        size_t al = v.a.length;
        foreach (c; (cast(const(char)*)&al)[0 .. size_t.sizeof])
            b.put(ar, c);
        foreach (ref e; v.a)
            encVal(e, b, ar);
        break;
    }
}

/// A malloc'd empty set (emplaced: assigning .init would run the destructor
/// on the garbage first).
private HashMap!bool* newSet() @nogc nothrow @trusted
{
    import core.lifetime : emplace;

    auto p = cast(HashMap!bool*) malloc(HashMap!bool.sizeof);
    emplace(p);
    return p;
}

private bool runGroup(ref Exec x, size_t upto, ref Step st, ref StepState ss) @nogc nothrow @trusted
{
    auto ar = x.ar;
    HashMap!uint idx;
    scope (exit)
        idx.free();
    AList!Group groups;
    scope (exit)
        foreach (ref g; groups[])
            foreach (ref s; g.rs)
                if (s.seen !is null)
                {
                    s.seen.free();
                    free(s.seen);
                }
    immutable ng = st.gk.length;
    auto cur = ar.allocArray!AVal(ng + 1);
    AList!char kb;
    for (;;)
    {
        Row r;
        immutable rc = pull(x, upto - 1, r);
        if (rc == P_ERR)
            return false;
        if (rc == P_EOF)
            break;
        // expand array values: one group per element (cartesian)
        void rec(size_t gi)
        {
            if (gi == ng)
            {
                kb.n = 0;
                foreach (q; 0 .. ng)
                    encVal(cur[q], kb, *ar);
                auto gp = idx.get(kb[]);
                uint g;
                if (gp is null)
                {
                    g = cast(uint) groups.length;
                    Group ngr;
                    ngr.keys = ar.allocArray!AVal(ng + 1)[0 .. ng];
                    ngr.keys[] = cur[0 .. ng];
                    ngr.rs = ar.allocArray!RState(st.reds.length + 1)[0 .. st.reds.length];
                    foreach (ref s; ngr.rs)
                        s = RState.init;
                    groups.put(*ar, ngr);
                    idx.set(kb[].dup2(*ar), g);
                }
                else
                    g = *gp;
                foreach (ri, ref rd; st.reds)
                    accumulate(x, rd, groups[g].rs[ri], r);
                return;
            }
            auto v = getv(r, st.gk[gi]);
            if (v.k == VK.arr)
            {
                foreach (ref e; v.a)
                {
                    cur[gi] = e;
                    rec(gi + 1);
                }
                return;
            }
            cur[gi] = v.k == VK.none ? mkNul() : v;
            rec(gi + 1);
        }

        rec(0);
    }
    // the output rows
    auto lk = &x.pl.segs[st.oseg];
    immutable nk = lk.keys.length;
    foreach (ref g; groups[])
    {
        Row r;
        r.v = ar.allocArray!AVal(nk + 1)[0 .. nk];
        foreach (ref v; r.v)
            v = AVal.init;
        foreach (q; 0 .. ng)
        {
            // group key q lands on the slot of its name (duplicates merge)
            auto nm = x.pl.segs[st.seg].keys[st.gk[q]].name;
            immutable slot = lk.find(nm);
            if (slot >= 0)
                r.v[slot] = g.keys[q];
        }
        foreach (ri, ref rd; st.reds)
            r.v[rd.outKey] = finish(x, rd, g.rs[ri]);
        ss.buf.put(*ar, r);
    }
    x.counter = cast(long) groups.length;
    return true;
}

private void accumulate(ref Exec x, ref Red rd, ref RState s, ref Row r) @nogc nothrow @trusted
{
    auto ar = x.ar;
    final switch (rd.k)
    {
    case RK.count:
        s.cnt++;
        break;
    case RK.countDistinct, RK.countDistinctish:
        {
            auto v = getv(r, rd.arg);
            if (v.k == VK.none || v.k == VK.nul)
                break;
            if (s.seen is null)
            {
                s.seen = newSet();
            }
            AList!char kb;
            encVal(v, kb, *ar);
            bool ex;
            s.seen.upsert(kb[], ex);
            if (!ex)
                s.cnt++;
            break;
        }
    case RK.sum, RK.avg:
        {
            auto v = getv(r, rd.arg);
            double d;
            if (v.k == VK.num)
                d = v.n;
            else if (v.k == VK.str)
            {
                if (!strToNum(v.s, d))
                    d = double.nan;
            }
            else
                break; // a missing value is skipped
            s.sum += d;
            s.cnt++;
            break;
        }
    case RK.stddev:
        {
            auto v = getv(r, rd.arg);
            double d;
            if (v.k == VK.num)
                d = v.n;
            else if (!(v.k == VK.str && strToNum(v.s, d)))
                break;
            s.sum += d;
            s.sumsq += d * d;
            s.cnt++;
            break;
        }
    case RK.min, RK.max:
        {
            auto v = getv(r, rd.arg);
            double d;
            if (v.k == VK.num)
                d = v.n;
            else if (v.k == VK.str && strToNum(v.s, d))
            {
            }
            else
                break;
            if (!s.have)
            {
                s.have = true; // the first value starts it (a nan sticks)
                s.mn = s.mx = d;
            }
            else if (rd.k == RK.min ? d < s.mn : d > s.mx)
            {
                if (rd.k == RK.min)
                    s.mn = d;
                else
                    s.mx = d;
            }
            break;
        }
    case RK.quantile:
        {
            auto v = getv(r, rd.arg);
            double d;
            if (v.k == VK.num)
                d = v.n;
            else if (!(v.k == VK.str && strToNum(v.s, d)))
                break;
            if (d == d)
                s.vals.put(*ar, mkNum(d));
            break;
        }
    case RK.tolist:
        {
            auto v = getv(r, rd.arg);
            if (v.k == VK.none)
                break; // (a NULL is listed; a missing value is not)
            if (s.seen is null)
            {
                s.seen = newSet();
            }
            AList!char kb;
            encVal(v, kb, *ar);
            bool ex;
            s.seen.upsert(kb[], ex);
            if (!ex)
                s.vals.put(*ar, v);
            break;
        }
    case RK.firstValue:
        {
            auto v = getv(r, rd.arg);
            if (rd.by < 0)
            {
                if (!s.have)
                {
                    s.have = true;
                    s.best = v;
                }
                break;
            }
            // the first row gives the value; the first BY value met only sets
            // the reference; later a row replaces the value when its BY value
            // beats the reference (rows without one are ignored)
            auto b = getv(r, rd.by);
            if (!s.have)
            {
                s.have = true;
                s.best = v;
            }
            if (b.k == VK.none || b.k == VK.nul)
                break;
            if (s.byv.k == VK.none)
            {
                s.byv = b;
                break;
            }
            int c;
            if (cmpVals(b, s.byv, c) && (rd.byDesc ? c > 0 : c < 0))
            {
                s.best = v;
                s.byv = b;
            }
            break;
        }
    case RK.randomSample:
        {
            auto v = getv(r, rd.arg);
            if (v.k == VK.none)
                break;
            s.nseen++;
            if (cast(long) s.vals.length < rd.sample)
                s.vals.put(*ar, v);
            else if (rd.sample > 0)
            {
                x.rng ^= x.rng << 13;
                x.rng ^= x.rng >> 7;
                x.rng ^= x.rng << 17;
                immutable j = x.rng % cast(ulong) s.nseen;
                if (j < cast(ulong) rd.sample)
                    s.vals.d[cast(size_t) j] = v;
            }
            break;
        }
    case RK.collect:
        {
            AVal[] e;
            if (rd.fieldsAll)
            {
                auto lk = &x.pl.segs[rd.seg];
                // every slot with a value (pairs: name as str, value)
                AList!AVal kv;
                foreach (q, ref v; r.v)
                    if (v.k != VK.none && q < lk.keys.length)
                    {
                        kv.put(*ar, mkStr(lk.keys[q].name));
                        kv.put(*ar, v);
                    }
                e = kv[].dup2(*ar);
            }
            else
            {
                e = ar.allocArray!AVal(rd.fields.length + 1)[0 .. rd.fields.length];
                foreach (q, f; rd.fields)
                    e[q] = getv(r, f);
            }
            s.coll.put(*ar, e);
            break;
        }
    }
}

private AVal finish(ref Exec x, ref Red rd, ref RState s) @nogc nothrow @trusted
{
    auto ar = x.ar;
    final switch (rd.k)
    {
    case RK.count, RK.countDistinct, RK.countDistinctish:
        return mkNum(s.cnt);
    case RK.sum:
        return mkNum(s.cnt ? s.sum : double.nan);
    case RK.avg:
        return mkNum(s.cnt ? s.sum / s.cnt : double.nan);
    case RK.stddev:
        {
            if (s.cnt < 2)
                return mkNum(0);
            immutable mean = s.sum / s.cnt;
            immutable var = (s.sumsq - mean * s.sum) / (s.cnt - 1);
            return mkNum(sqrt(var));
        }
    case RK.min:
        return mkNum(s.mn);
    case RK.max:
        return mkNum(s.mx);
    case RK.quantile:
        {
            import std.algorithm.sorting : sort;

            auto vs = s.vals[];
            if (vs.length == 0)
                return mkNum(double.nan);
            sort!((a, b) => a.n < b.n)(vs);
            long rank = cast(long) ceil(rd.q * vs.length) - 1;
            if (rank < 0)
                rank = 0;
            if (rank >= cast(long) vs.length)
                rank = cast(long) vs.length - 1;
            return mkNum(vs[cast(size_t) rank].n);
        }
    case RK.tolist, RK.randomSample:
        {
            AVal v;
            v.k = VK.arr;
            v.a = s.vals[].dup2(*ar);
            return v;
        }
    case RK.firstValue:
        return s.have ? (s.best.k == VK.none ? mkNul() : s.best) : mkNul();
    case RK.collect:
        {
            auto es = s.coll[];
            if (rd.distinct)
            {
                HashMap!bool seen;
                scope (exit)
                    seen.free();
                AList!(AVal[]) u;
                foreach (e; es)
                {
                    AList!char kb;
                    foreach (ref v; e)
                        encVal(v, kb, *ar);
                    bool ex;
                    seen.upsert(kb[], ex);
                    if (!ex)
                        u.put(*ar, e);
                }
                es = u[];
            }
            if (rd.sort.length)
            {
                import std.algorithm.sorting : sort;

                // collect's sort keys address input slots: map to positions
                auto pos = ar.allocArray!int(rd.sort.length + 1);
                foreach (q, ref k; rd.sort)
                {
                    pos[q] = -1;
                    foreach (fi, f; rd.fields)
                        if (f == k.key)
                            pos[q] = cast(int) fi;
                }
                auto idx = ar.allocArray!size_t(es.length + 1)[0 .. es.length];
                foreach (q; 0 .. es.length)
                    idx[q] = q;
                bool less(size_t ia, size_t ib)
                {
                    foreach (q, ref k; rd.sort)
                    {
                        if (pos[q] < 0)
                            continue;
                        auto va = es[ia][pos[q]], vb = es[ib][pos[q]];
                        immutable ma = va.k == VK.none, mb = vb.k == VK.none;
                        if (ma || mb)
                        {
                            if (ma && mb)
                                continue;
                            return mb;
                        }
                        int c;
                        if (!cmpVals(va, vb, c))
                            return false;
                        if (k.desc)
                            c = -c;
                        if (c)
                            return c < 0;
                    }
                    return ia < ib;
                }

                sort!((a, b) => less(a, b))(idx);
                auto t2 = ar.allocArray!(AVal[])(es.length + 1)[0 .. es.length];
                foreach (q; 0 .. es.length)
                    t2[q] = es[idx[q]];
                es = t2;
            }
            size_t from = cast(size_t)(rd.off < cast(long) es.length ? rd.off : es.length);
            size_t to = es.length;
            if (rd.cnt >= 0 && from + rd.cnt < to)
                to = from + cast(size_t) rd.cnt;
            es = es[from .. to];
            // each entry as an array of name/value pairs (missing omitted)
            auto outv = ar.allocArray!AVal(es.length + 1)[0 .. es.length];
            auto lk = &x.pl.segs[rd.seg];
            foreach (q, e; es)
            {
                AList!AVal kv;
                if (rd.fieldsAll)
                    foreach (ref v; e)
                        kv.put(*ar, v);
                else
                    foreach (fi, f; rd.fields)
                        if (e[fi].k != VK.none)
                        {
                            kv.put(*ar, mkStr(lk.keys[f].name));
                            kv.put(*ar, e[fi]);
                        }
                AVal m;
                m.k = VK.arr;
                m.a = kv[].dup2(*ar);
                m.s = "map"; // rendered as a map in RESP3
                outv[q] = m;
            }
            AVal v;
            v.k = VK.arr;
            v.a = outv;
            return v;
        }
    }
}

// ------------------------------------------------------------------ rendering

private void repVal(ref ByteBuffer o, ref const AVal v) @nogc nothrow
{
    final switch (v.k)
    {
    case VK.none, VK.nul:
        repNullBulk(o);
        break;
    case VK.num:
        char[48] b = void;
        repBulk(o, fmtAgg(b, v.n));
        break;
    case VK.str:
        repBulk(o, v.s);
        break;
    case VK.arr:
        if (v.s == "map" && gRespProto >= 3)
        {
            repMapHeader(o, v.a.length / 2);
            foreach (ref e; v.a)
                repVal(o, e);
        }
        else
        {
            repArrayHeader(o, v.a.length);
            foreach (ref e; v.a)
                repVal(o, e);
        }
        break;
    }
}

/// One row: RESP2 a flat name/value array, RESP3 {extra_attributes, values}.
private void repRow(ref ByteBuffer o, ref const Row r, const(Lookup)* lk, bool hybrid = false,
        bool hideKey = false, bool hideScore = false, bool expand = false) @nogc nothrow
{
    size_t n = 0;
    bool shown(size_t q, ref const AVal v)
    {
        if (v.k == VK.none || q >= lk.keys.length)
            return false;
        auto nm = lk.keys[q].name;
        if (nm.length && nm[0] == 0)
            return false;
        return !((hideKey && nm == "__key") || (hideScore && nm == "__score"));
    }

    foreach (q, ref v; r.v)
        if (shown(q, v))
            n++;
    if (gRespProto >= 3 && !hybrid)
    {
        repMapHeader(o, 2);
        repSimple(o, "extra_attributes");
        repMapHeader(o, n);
    }
    else if (gRespProto >= 3)
        repMapHeader(o, n); // (FT.HYBRID: the row is the map)
    else
        repArrayHeader(o, 2 * n);
    foreach (q, ref v; r.v)
        if (shown(q, v))
        {
            repBulk(o, lk.keys[q].name);
            if (expand && v.k == VK.num)
            {
                // FORMAT EXPAND: an integral number an integer, else its
                // shortest digits (a RESP3 double)
                import dreads.dtoa : fmtRedisDouble;

                char[48] b = void;
                if (v.n == floor(v.n) && fabs(v.n) < 9007199254740992.0)
                    repInt(o, cast(long) v.n);
                else if (gRespProto >= 3)
                {
                    o.append(",");
                    o.append(fmtRedisDouble(b, v.n));
                    o.append("\r\n");
                }
                else
                    repBulk(o, fmtRedisDouble(b, v.n));
            }
            else
                repVal(o, v);
        }
    if (gRespProto >= 3 && !hybrid)
    {
        repSimple(o, "values");
        repArrayHeader(o, 0);
    }
}

private void repExecErr(ref ByteBuffer o, ref Exec x) @nogc nothrow
{
    final switch (x.err)
    {
    case EErr.none:
        perr(o, "SEARCH_QUERY_BAD", "unknown error");
        break;
    case EErr.notFound:
        perr(o, "SEARCH_VALUE_NOT_FOUND",
                "Could not find the value for a parameter name, consider using EXISTS if applicable for ",
                x.errName);
        break;
    case EErr.numeric:
        perr(o, "SEARCH_NUMERIC_VALUE_INVALID", "Invalid numeric value");
        break;
    case EErr.convert:
        o.append("-Error converting string\r\n");
        break;
    case EErr.custom:
        perr(o, x.ecode, x.emsg[0 .. x.elen]);
        break;
    }
}

/// The run's error as text (`CODE message`, what RESP3 lists as a warning).
private const(char)[] execErrText(ref Exec x, ref Arena ar) @nogc nothrow @trusted
{
    if (x.err == EErr.none)
        return null;
    ByteBuffer b;
    scope (exit)
        b.release();
    repExecErr(b, x);
    auto t = cast(const(char)[]) b.data;
    if (t.length >= 3)
        t = t[1 .. $ - 2];
    return ar.dupString(t);
}

/// The output of a run: the rows produced (each RESP-encoded) and the count
/// at the first row of every chunk.
struct OutRow
{
    size_t off, len; // in the encoded buffer
    long counter; // the count when this row reached the reply
    double score;
    ulong seq; // its document's indexing sequence
}

// ------------------------------------------------------------------ root rows

/// A RedisJSON document's value of schema field `fi` in a row (redis:8, black
/// box): `sortv` = the sortable value an expression or SORTBY reads (see
/// JSortV: an array is its first element); else what LOAD reads — a SORTABLE
/// scalar its sortable value (a NUMERIC scalar a number), anything else the
/// first match's text, a null a nil.
private AVal jsonVal(FtIndex* ix, int fi, RObj* obj, ref Arena ar, bool sortv) @nogc nothrow @trusted
{
    import dreads.ftjson : jsonSortVal, jsonReturnText;
    import dreads.obj : ObjType;

    AVal v;
    if (obj is null || obj.type != ObjType.json)
        return v;
    auto f = &ix.fields[fi];
    auto sv = jsonSortVal(jftOf(f.type), f.ident, obj.jdoc, ar);
    // (a NUMERIC field's scalar number loads as a number, SORTABLE or not)
    if (((f.flags & FF_SORTABLE) && (sortv || !sv.arr)) || (sv.kind == 1 && !sv.arr))
    {
        switch (sv.kind)
        {
        case 1:
            return mkNum(sv.num);
        case 2:
            return mkStr(sv.s);
        case 3:
            v = mkStr(sv.s);
            v.jarr = true;
            return v;
        case 4:
            return mkNul();
        case 5:
            v = mkNul();
            v.jbad = true;
            return v;
        default:
            return sv.nul && !sortv ? mkNul() : v;
        }
    }
    bool found, isNull;
    auto t = jsonReturnText(f.ident, obj.jdoc, 2, ar, found, isNull);
    if (!found)
        return v;
    return isNull ? mkNul() : mkRaw(t);
}

/// Fill the first segment's source slots of a document's row.
private void extractRow(ref Plan pl, ref Arena ar, uint id, size_t mi, ref const AggMatch m,
        ref Row r) @nogc nothrow @trusted
{
    extractRowOf(pl, ar, id, ftDocObj(pl.ix, id), mi, m, r);
}

/// extractRow for a document already looked up (`obj`, or null).
private void extractRowOf(ref Plan pl, ref Arena ar, uint id, RObj* obj, size_t mi,
        ref const AggMatch m, ref Row r) @nogc nothrow @trusted
{
    import dreads.fttext : lowerUtf8;

    auto ix = pl.ix;
    auto lk = &pl.segs[0];
    immutable nk = lk.keys.length;
    r.v = ar.allocArray!AVal(nk + 1)[0 .. nk];
    foreach (q, ref k; lk.keys[])
    {
        AVal v;
        final switch (k.src)
        {
        case Src.none:
            break;
        case Src.yield:
            if (k.yi >= 0 && k.yi < m.yVals.length)
            {
                immutable d = m.yVals[k.yi][mi];
                if (d == d)
                    v = mkNum(d);
            }
            break;
        case Src.score:
            if (m.score.length)
                v = mkNum(m.score[mi]);
            break;
        case Src.key:
            v = mkRaw(ar.dupString(ftDocKey(ix, id)));
            break;
        case Src.hash:
            {
                const(char)[] s;
                if (ftHashGet(obj, k.hname, ar, s))
                    v = mkRaw(s);
                break;
            }
        case Src.sortv, Src.field:
            {
                auto f = &ix.fields[k.field];
                if (ix.onJson && ((f.flags & FF_SORTABLE) || f.type != FtType.numeric))
                {
                    v = jsonVal(ix, k.field, obj, ar, k.src == Src.sortv && (f.flags & FF_SORTABLE));
                    break;
                }
                if (f.type == FtType.numeric)
                {
                    immutable d = ftNumOf(ix, k.field, id);
                    if (d == d)
                        v = mkNum(d);
                    break;
                }
                const(char)[] s;
                if (!ftHashGet(obj, f.ident, ar, s))
                    break;
                immutable rawv = !(f.flags & FF_SORTABLE);
                if (k.src == Src.sortv && (f.flags & FF_SORTABLE) && !(f.flags & FF_UNF))
                {
                    if (f.type == FtType.text)
                    {
                        auto lw = ar.allocArray!char(s.length * 2 + 4);
                        s = lowerUtf8(s, lw);
                    }
                    else if (f.type == FtType.tag || f.type == FtType.geo)
                        s = lowerDup(s, ar);
                }
                v = rawv ? mkRaw(s) : mkStr(s);
                break;
            }
        }
        r.v[q] = v;
    }
    if (pl.lents.length)
    {
        auto lv = ar.allocArray!AVal(pl.lents.length + 1)[0 .. pl.lents.length];
        foreach (q, ref le; pl.lents[])
        {
            AVal v;
            final switch (le.src)
            {
            case Src.none, Src.yield, Src.score:
                break;
            case Src.key:
                v = mkRaw(ar.dupString(ftDocKey(ix, id)));
                break;
            case Src.hash:
                {
                    const(char)[] s;
                    if (ftHashGet(obj, le.hname, ar, s))
                        v = mkRaw(s);
                    break;
                }
            case Src.sortv, Src.field:
                {
                    auto f = &ix.fields[le.field];
                    if (ix.onJson)
                    {
                        lv[q] = jsonVal(ix, le.field, obj, ar, false);
                        continue;
                    }
                    if (f.type == FtType.numeric)
                    {
                        immutable d = ftNumOf(ix, le.field, id);
                        if (d == d)
                            v = mkNum(d);
                        break;
                    }
                    const(char)[] s;
                    if (ftHashGet(obj, f.ident, ar, s))
                        v = mkRaw(s);
                    break;
                }
            }
            lv[q] = v;
        }
        r.lv = lv;
    }
    if (pl.loadAll && obj !is null)
    {
        // LOAD *: every field of the document, applied when the row reaches
        // the LOAD step (new names become slots in the order rows arrive)
        AList!AVal kv;
        ftHashEach(obj, ar, (const(char)[] fk, const(char)[] fv) {
            kv.put(ar, mkStr(fk));
            kv.put(ar, mkRaw(fv));
        });
        r.dyn = kv[];
    }
}

private void setSlot(ref Exec x, ref Row r, int k, AVal v) @nogc nothrow @trusted
{
    if (k >= r.v.length)
    {
        auto nv = x.ar.allocArray!AVal(k + 1);
        nv[0 .. r.v.length] = r.v[];
        foreach (q; r.v.length .. k + 1)
            nv[q] = AVal.init;
        r.v = nv;
    }
    r.v[k] = v;
}

/// LOAD *: the row's document fields into the first segment's slots.
private void applyDyn(ref Exec x, ref Row r) @nogc nothrow @trusted
{
    auto lk = &x.pl.segs[0];
    for (size_t q = 0; q + 1 < r.dyn.length; q += 2)
    {
        auto nm = r.dyn[q].s;
        int at = lk.find(nm);
        if (at < 0)
            at = lk.add(*x.ar, AKey(nm, Src.hash, -1, nm));
        if (at >= r.v.length)
        {
            auto nv = x.ar.allocArray!AVal(lk.keys.length + 1)[0 .. lk.keys.length];
            foreach (k; 0 .. nv.length)
                nv[k] = k < r.v.length ? r.v[k] : AVal.init;
            r.v = nv;
        }
        if (lk.keys[at].src != Src.none || lk.keys[at].doc)
            r.v[at] = r.dyn[q + 1]; // (raw: LOAD * replaces a sortable value too)
    }
    r.dyn = null;
}

// ------------------------------------------------------------------ running

/// Run the pipeline over `rows` (the root, in order); render up to `limit`
/// rows (all when < 0) into `enc` — one OutRow each. Returns false when the
/// run ended on an error before any row (written to `o`).
private bool runPipeline(ref Plan pl, ref Arena ar, Row[] rows, bool cursorMode, long batch,
        ref AList!OutRow outs, ref ByteBuffer enc, ref long endCounter, ref Exec x) @nogc nothrow @trusted
{
    x.pl = &pl;
    x.ar = &ar;
    x.rows = rows;
    x.cursorMode = cursorMode;
    x.batch = batch;
    x.ss = ar.allocArray!StepState(pl.steps.length + 1)[0 .. pl.steps.length];
    foreach (ref s; x.ss)
        s = StepState.init;
    immutable lastSeg = pl.segs.length - 1;
    const(Lookup)* lk = &pl.segs[lastSeg];
    for (;;)
    {
        Row r;
        immutable rc = pull(x, pl.steps.length, r);
        if (rc == P_ROW)
        {
            OutRow orow;
            orow.counter = x.counter;
            orow.seq = r.seq;
            orow.off = enc.length;
            orow.score = pl.scoreKey >= 0 && lastSeg == 0 ? getv(r, pl.scoreKey).n : double.nan;
            repRow(enc, r, lk, pl.hybrid, pl.hideKey && lastSeg == 0, pl.hideScore && lastSeg == 0, pl.expand);
            orow.len = enc.length - orow.off;
            outs.put(ar, orow);
            continue;
        }
        endCounter = x.counter;
        if (rc == P_ERR && outs.length == 0)
            return false;
        return true;
    }
}

/// Write a reply page: `rows` (slices of `enc`) with the total.
private void writePage(ref ByteBuffer o, const(OutRow)[] rows, ref const ByteBuffer enc,
        long total, bool withScores, scope const(char)[] warn = null) @nogc nothrow
{
    // redis:8 keeps the counter in 32 unsigned bits: a page whose FILTER drops
    // more rows than the page read reports 4294967295 for -1 (RESP2 and RESP3)
    if (total < 0)
        total = cast(uint) total;
    if (gRespProto >= 3)
    {
        repMapHeader(o, 5);
        repSimple(o, "attributes");
        repArrayHeader(o, 0);
        repSimple(o, "format");
        repSimple(o, "STRING");
        repSimple(o, "results");
        repArrayHeader(o, rows.length);
        foreach (ref r; rows)
            o.append(enc.data[r.off .. r.off + r.len]);
        repSimple(o, "total_results");
        repInt(o, total);
        repSimple(o, "warning");
        if (warn.length)
        {
            repArrayHeader(o, 1);
            repSimple(o, warn);
        }
        else
            repArrayHeader(o, 0);
        return;
    }
    repArrayHeader(o, 1 + rows.length * (withScores ? 2 : 1));
    repInt(o, total);
    foreach (ref r; rows)
    {
        if (withScores)
        {
            char[48] b = void;
            repBulk(o, fmtAgg(b, r.score == r.score ? r.score : 0));
        }
        o.append(enc.data[r.off .. r.off + r.len]);
    }
}

// ------------------------------------------------------------------ cursors

private struct Cursor
{
    ulong id;
    const(char)[] index; // malloc'd
    ubyte* enc;
    size_t encLen;
    OutRow* rows;
    size_t nrows, pos;
    long endCounter, count, maxIdle;
    long lastUse; // ms
    int proto;
    bool withScores;
    char* err; // the error that ended the rows (served once they are read)
    size_t errLen;
}

private __gshared Cursor*[] gCursors;
private __gshared size_t gNCursors;
private shared int gCursorLock;

private void lockCursors() @nogc nothrow @trusted
{
    import core.atomic : cas, atomicStore;

    while (!cas(&gCursorLock, 0, 1))
    {
    }
}

private void unlockCursors() @nogc nothrow @trusted
{
    import core.atomic : atomicStore;

    atomicStore(gCursorLock, 0);
}

private long nowMs() @nogc nothrow @trusted
{
    import core.time : MonoTime;

    return (MonoTime.currTime - MonoTime.zero).total!"msecs";
}

private void freeCursor(Cursor* c) @nogc nothrow @trusted
{
    free(c.err);
    free(cast(void*) c.index.ptr);
    free(c.enc);
    free(c.rows);
    free(c);
}

/// Drop idle cursors (caller holds the lock). Returns how many.
private size_t gcCursors(long now, bool all) @nogc nothrow @trusted
{
    size_t k = 0, dropped = 0;
    foreach (i; 0 .. gNCursors)
    {
        auto c = gCursors[i];
        if (all || now - c.lastUse > c.maxIdle)
        {
            freeCursor(c);
            dropped++;
            continue;
        }
        gCursors[k++] = c;
    }
    gNCursors = k;
    return dropped;
}

private ulong newCursorId() @nogc nothrow @trusted
{
    import dreads.rand : randBelow;

    for (;;)
    {
        immutable id = 1 + cast(ulong) randBelow(0x7FFFFFFE);
        bool used;
        foreach (i; 0 .. gNCursors)
            if (gCursors[i].id == id)
                used = true;
        if (!used)
            return id;
    }
}

/// Serve the next page of `c` (removing it when exhausted). Lock held.
/// Each read counts from zero (redis:8 resets the count per read).
private void cursorPage(ref ByteBuffer o, Cursor* c, long count, size_t at) @nogc nothrow @trusted
{
    immutable rem = c.nrows - c.pos;
    void drop()
    {
        freeCursor(c);
        foreach (i; at .. gNCursors - 1)
            gCursors[i] = gCursors[i + 1];
        gNCursors--;
    }

    if (rem == 0 && c.errLen)
    {
        repError(o, c.err[0 .. c.errLen]);
        drop();
        return;
    }
    immutable n = count < cast(long) rem ? cast(size_t) count : rem;
    immutable done = cast(long) rem < count; // the chain met its end in this page
    immutable base = c.pos ? c.rows[c.pos - 1].counter : 0;
    long total = (n ? c.rows[c.pos].counter : c.endCounter) - base;
    ByteBuffer enc;
    enc.append(c.enc[0 .. c.encLen]);
    repArrayHeader(o, 2);
    writePage(o, c.rows[c.pos .. c.pos + n], enc, total, c.withScores);
    enc.release();
    c.pos += n;
    c.lastUse = nowMs();
    if (done)
    {
        repInt(o, 0);
        drop();
    }
    else
        repInt(o, cast(long) c.id);
}

/// A cursor over `rows` (slices of `enc`), registered; its id (no page yet).
private ulong registerCursor(scope const(char)[] index, const(OutRow)[] rows, ref const ByteBuffer enc,
        long endCounter, long count, long maxIdle, bool withScores) @nogc nothrow @trusted
{
    auto c = cast(Cursor*) malloc(Cursor.sizeof);
    *c = Cursor.init;
    auto ib = cast(char*) malloc(index.length + 1);
    memcpy(ib, index.ptr, index.length);
    c.index = ib[0 .. index.length];
    c.encLen = enc.length;
    c.enc = cast(ubyte*) malloc(enc.length + 1);
    if (enc.length)
        memcpy(c.enc, enc.data.ptr, enc.length);
    c.nrows = rows.length;
    c.rows = cast(OutRow*) malloc(OutRow.sizeof * (rows.length + 1));
    if (rows.length)
        memcpy(c.rows, rows.ptr, OutRow.sizeof * rows.length);
    c.endCounter = endCounter;
    c.count = count;
    c.maxIdle = maxIdle;
    c.proto = gRespProto;
    c.withScores = withScores;
    lockCursors();
    scope (exit)
        unlockCursors();
    immutable now = nowMs();
    gcCursors(now, false);
    c.id = newCursorId();
    c.lastUse = now;
    if (gNCursors == gCursors.length)
    {
        immutable nc = gCursors.length ? gCursors.length * 2 : 16;
        auto np = cast(Cursor**) realloc(gCursors.ptr, nc * (Cursor*).sizeof);
        gCursors = np[0 .. nc];
    }
    gCursors[gNCursors++] = c;
    return c.id;
}

private void storeCursor(ref ByteBuffer o, ref Plan pl, const(char)[] index, const(OutRow)[] rows,
        ref const ByteBuffer enc, long endCounter, scope const(char)[] warn) @nogc nothrow @trusted
{
    auto c = cast(Cursor*) malloc(Cursor.sizeof);
    *c = Cursor.init;
    if (warn.length)
    {
        c.err = cast(char*) malloc(warn.length);
        memcpy(c.err, warn.ptr, warn.length);
        c.errLen = warn.length;
    }
    auto ib = cast(char*) malloc(index.length + 1);
    memcpy(ib, index.ptr, index.length);
    c.index = ib[0 .. index.length];
    c.encLen = enc.length;
    c.enc = cast(ubyte*) malloc(enc.length + 1);
    if (enc.length)
        memcpy(c.enc, enc.data.ptr, enc.length);
    c.nrows = rows.length;
    c.rows = cast(OutRow*) malloc(OutRow.sizeof * (rows.length + 1));
    if (rows.length)
        memcpy(c.rows, rows.ptr, OutRow.sizeof * rows.length);
    c.endCounter = endCounter;
    c.count = pl.cursorCount;
    c.maxIdle = pl.maxIdle;
    c.proto = gRespProto;
    c.withScores = pl.withScores;
    lockCursors();
    scope (exit)
        unlockCursors();
    immutable now = nowMs();
    gcCursors(now, false);
    c.id = newCursorId();
    c.lastUse = now;
    if (gNCursors == gCursors.length)
    {
        immutable nc = gCursors.length ? gCursors.length * 2 : 16;
        auto np = cast(Cursor**) realloc(gCursors.ptr, nc * (Cursor*).sizeof);
        gCursors = np[0 .. nc];
    }
    gCursors[gNCursors++] = c;
    cursorPage(o, c, c.count, gNCursors - 1);
}

/// FT.CURSOR READ <index> <id> [COUNT n] | DEL <index> <id> | GC <index> <x>
void ftCursor(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length < 1)
    {
        o.append("-ERR wrong number of arguments for 'FT.CURSOR' command\r\n");
        return;
    }
    auto sub = args[0].str;
    immutable isRead = eqICKeyword(sub, "READ"), isDel = eqICKeyword(sub, "DEL"),
        isGc = eqICKeyword(sub, "GC");
    if (!isRead && !isDel && !isGc)
    {
        o.append("-ERR unknown subcommand '");
        appendSanitized(o, sub);
        o.append("'. Try FT.CURSOR HELP.\r\n");
        return;
    }
    if (args.length < 3)
    {
        o.append("-ERR wrong number of arguments for 'FT.CURSOR|");
        foreach (ch; sub)
            o.appendByte(ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch);
        o.append("' command\r\n");
        return;
    }
    auto ix = ftFindIndex(args[1].str);
    if (ix is null)
    {
        perr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[1].str);
        return;
    }
    lockCursors();
    scope (exit)
        unlockCursors();
    immutable now = nowMs();
    if (isGc)
    {
        repInt(o, cast(long) gcCursors(now, false));
        return;
    }
    long id;
    if (!parseLong(args[2].str, id))
    {
        o.append("-Bad cursor ID\r\n");
        return;
    }
    gcCursors(now, false);
    foreach (i; 0 .. gNCursors)
    {
        auto c = gCursors[i];
        if (c.id != cast(ulong) id || c.index != args[1].str)
            continue;
        if (isDel)
        {
            freeCursor(c);
            foreach (j; i .. gNCursors - 1)
                gCursors[j] = gCursors[j + 1];
            gNCursors--;
            repSimple(o, "OK");
            return;
        }
        long count = c.count;
        if (args.length >= 5 && eqICKeyword(args[3].str, "COUNT"))
        {
            long cc;
            if (parseLong(args[4].str, cc) && cc > 0)
                count = cc;
        }
        immutable saved = gRespProto;
        gRespProto = c.proto;
        cursorPage(o, c, count, i);
        gRespProto = saved;
        return;
    }
    if (isDel)
    {
        o.append("-Cursor does not exist\r\n");
        return;
    }
    o.append("-Cursor not found, id: ");
    appendSanitized(o, args[2].str);
    o.append("\r\n");
}

/// FT.DROPINDEX / FLUSH: the index's cursors die with it.
void ftDropCursors(scope const(char)[] index) @nogc nothrow @trusted
{
    lockCursors();
    scope (exit)
        unlockCursors();
    size_t k = 0;
    foreach (i; 0 .. gNCursors)
    {
        auto c = gCursors[i];
        if (c.index == index)
        {
            freeCursor(c);
            continue;
        }
        gCursors[k++] = c;
    }
    gNCursors = k;
}

// ------------------------------------------------------------------ entry points

enum FT_AGG_STATS = "\x00dreads:aggstats";

/// The search options an aggregation's query stage uses (phase 1 of a
/// scattered scoring aggregation runs ftStats with these).
package bool ftAggSearchOpts(FtIndex* ix, const(RVal)[] a, ref SearchOpts so, ref Arena ar) @nogc nothrow
{
    Plan pl;
    ByteBuffer eb;
    scope (exit)
        eb.release();
    initPlan(pl, ix, "", a, ar);
    if (!parsePlan(ix, a, pl, ar, eb))
        return false;
    so = pl.so;
    return true;
}

/// Phase 1 of a scoring scattered aggregation: `dreads.ftstatspart <index>
/// <query> <marker> <the aggregation's options>` laid out in `raw`.
void ftAggStatsCmd(ref const RVal cmd, ref ByteBuffer raw, ref Arena ar, out RVal cmd1) @nogc nothrow @trusted
{
    immutable n = cmd.arr.length + 1;
    auto offs = ar.allocArray!size_t(n + 1);
    auto lens = ar.allocArray!size_t(n + 1);
    size_t na = 0;
    void put(scope const(char)[] a)
    {
        offs[na] = raw.length;
        lens[na] = a.length;
        raw.append(a);
        na++;
    }

    foreach (i, ref a; cmd.arr)
    {
        if (i == 3)
            put(FT_AGG_STATS);
        put(a.str);
    }
    if (cmd.arr.length <= 3)
        put(FT_AGG_STATS);
    auto arr = ar.allocArray!RVal(na + 1);
    auto base = cast(const(char)*) raw.data.ptr;
    foreach (i; 0 .. na)
    {
        arr[i] = RVal.init;
        arr[i].type = RType.BulkString;
        arr[i].str = base[offs[i] .. offs[i] + lens[i]];
    }
    cmd1 = RVal.init;
    cmd1.type = RType.Array;
    cmd1.arr = arr[0 .. na];
}

/// Whether a scattered FT.AGGREGATE needs the global statistics first.
bool ftAggNeedsStats(const(RVal)[] args) @nogc nothrow @trusted
{
    if (args.length < 2)
        return false;
    auto ix = ftFindIndex(args[0].str);
    if (ix is null)
        return false;
    foreach (ref x; args[2 .. $])
        if (eqICKeyword(x.str, "ADDSCORES") || eqICKeyword(x.str, "WITHSCORES"))
            return true;
    return false;
}

/// A fresh plan for `ix` / query `q`: segment 0 seeded with the names the
/// query yields (they lead every row), then the score.
private void initPlan(ref Plan pl, FtIndex* ix, const(char)[] q, const(RVal)[] rest, ref Arena ar) @nogc nothrow
{
    pl.ix = ix;
    pl.query = q;
    pl.so.dialect = gFtDefaultDialect;
    pl.so.num = 10;
    foreach (ref x; rest)
        if (eqICKeyword(x.str, "ADDSCORES"))
            pl.addScores = true;
    Lookup l0;
    pl.segs.put(ar, l0);
    preRegisterYields(pl, ar, q);
}

private bool prepare(const(RVal)[] args, ref Plan pl, ref Arena ar, ref ByteBuffer o,
        out const(RVal)[] gstats) @nogc nothrow @trusted
{
    if (args.length < 2)
    {
        o.append("-ERR wrong number of arguments for 'FT.AGGREGATE' command\r\n");
        return false;
    }
    auto ix = ftFindIndex(args[0].str);
    if (ix is null)
    {
        perr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
        return false;
    }
    foreach (j; 2 .. args.length)
        if (args[j].str == FT_STATS_MARK)
        {
            gstats = args[j + 1 .. $];
            args = args[0 .. j];
            break;
        }
    initPlan(pl, ix, args[1].str, args[2 .. $], ar);
    return parsePlan(ix, args[2 .. $], pl, ar, o);
}

/// Bind the seeded yield slots to the query's actual yields (by name).
private void bindYields(ref Plan pl, ref const AggMatch m) @nogc nothrow
{
    auto lk = &pl.segs[0];
    foreach (ref k; lk.keys[])
    {
        if (k.src == Src.yield)
        {
            k.yi = -1;
            if (k.name == "__score")
            {
                k.src = Src.score;
                continue;
            }
            foreach (y, nm; m.yNames)
                if (nm == k.name)
                    k.yi = cast(int) y;
        }
    }
    foreach (q, ref k; lk.keys[])
        if (k.src == Src.score)
            pl.scoreKey = cast(int) q;
}

/// FT.AGGREGATE (local, or one shard's part when `partial`).
void ftAggregate(const(RVal)[] args, ref ByteBuffer o, ref Arena ar, bool partial) @nogc nothrow @trusted
{
    Plan pl;
    const(RVal)[] gstats;
    if (!prepare(args, pl, ar, o, gstats))
        return;
    AggMatch m;
    if (!ftAggMatch(pl.ix, pl.so, pl.query, gstats, pl.addScores || pl.withScores, partial, ar, m, o))
        return;
    bindYields(pl, m);
    if (pl.withScores && pl.scoreKey < 0)
    {
        // WITHSCORES without ADDSCORES: a hidden score slot
        AKey k;
        k.name = "\x00score";
        k.src = Src.score;
        pl.scoreKey = pl.segs[0].add(ar, k);
    }
    immutable n = m.ids.length;
    auto rows = ar.allocArray!Row(n + 1)[0 .. n];
    // the documents first, each container's box prefetched: the table and box
    // misses of many rows overlap instead of coming one after the other
    auto objs = ar.allocArray!(RObj*)(n + 1);
    foreach (k; 0 .. n)
    {
        objs[k] = ftDocObj(pl.ix, m.ids[k]);
        if (objs[k] !is null)
            objs[k].prefetchBox();
    }
    foreach (k; 0 .. n)
    {
        rows[k] = Row.init; // (arena memory is not zeroed)
        extractRowOf(pl, ar, m.ids[k], objs[k], k, m, rows[k]);
        rows[k].seq = m.seq[k];
        rows[k].dist = m.dist[k];
    }
    if (pl.so.scorer == Scorer.bm25stdNorm && m.score.length && !partial)
        normScores(pl, rows);
    if (partial)
        return encodePart(o, pl, rows, m);
    finishRun(o, pl, ar, rows, args[0].str);
}

private void normScores(ref Plan pl, Row[] rows) @nogc nothrow
{
    if (pl.scoreKey < 0)
        return;
    double mx = 0;
    foreach (ref r; rows)
    {
        auto v = getv(r, pl.scoreKey);
        if (v.k == VK.num && v.n > mx)
            mx = v.n;
    }
    if (mx > 0)
        foreach (ref r; rows)
            if (pl.scoreKey < r.v.length && r.v[pl.scoreKey].k == VK.num)
                r.v[pl.scoreKey].n /= mx;
}

private void finishRun(ref ByteBuffer o, ref Plan pl, ref Arena ar, Row[] rows, const(char)[] index) @nogc nothrow @trusted
{
    // hide the WITHSCORES-only slot
    AList!OutRow outs;
    ByteBuffer enc;
    scope (exit)
        enc.release();
    long endCounter;
    Exec x;
    if (!runPipeline(pl, ar, rows, pl.withCursor, pl.cursorCount, outs, enc, endCounter, x))
        return repExecErr(o, x);
    auto warn = execErrText(x, ar);
    if (pl.withCursor)
        return storeCursor(o, pl, index, outs[], enc, endCounter, warn);
    // RESP2 reports the count when the first row reached the reply, RESP3
    // the count at the end (with the error that ended the rows as a warning)
    immutable total = gRespProto >= 3 ? endCounter : outs.length ? outs[0].counter : endCounter;
    writePage(o, outs[], enc, total, pl.withScores, warn);
}

// ------------------------------------------------------------------ sharded

/// A shard's part: *(2 + n) :knnK :nslots then per row *(4 + 2·nv):
/// :seq $dist8 then the values as (slot, value) pairs; dynamic LOAD * slots
/// travel by name (slot -1 then the name).
private void encodePart(ref ByteBuffer o, ref Plan pl, Row[] rows, ref const AggMatch m) @nogc nothrow @trusted
{
    auto lk = &pl.segs[0];
    repArrayHeader(o, 2 + rows.length);
    repInt(o, m.knnK);
    repInt(o, m.byDist ? 1 : 0);
    foreach (ref r; rows)
    {
        size_t nv = 0;
        foreach (ref v; r.v)
            if (v.k != VK.none)
                nv++;
        immutable ndyn = r.dyn.length / 2;
        immutable nlv = r.lv.length;
        repArrayHeader(o, 2 + 2 * nv + (ndyn ? 2 + 2 * ndyn : 0) + (nlv ? 2 + nlv : 0));
        repInt(o, cast(long) r.seq);
        {
            double d = r.dist;
            o.append("$8\r\n");
            o.append((cast(ubyte*)&d)[0 .. 8]);
            o.append("\r\n");
        }
        foreach (q, ref v; r.v)
        {
            if (v.k == VK.none)
                continue;
            repBulk(o, lk.keys[q].name);
            encWire(o, v);
        }
        if (nlv)
        {
            // the LOAD stages' document reads, applied by the router's stages
            repBulk(o, "\x00lv");
            repInt(o, cast(long) nlv);
            foreach (ref v; r.lv)
                encWire(o, v);
        }
        if (ndyn)
        {
            // LOAD *: the document's own fields, applied by the router's LOAD
            repBulk(o, "\x00dyn");
            repInt(o, cast(long) ndyn);
            foreach (ref v; r.dyn[0 .. 2 * ndyn])
                repBulk(o, v.s);
        }
    }
}

private void encWire(ref ByteBuffer o, ref const AVal v) @nogc nothrow @trusted
{
    final switch (v.k)
    {
    case VK.none:
        o.append("$1\r\n-\r\n");
        break;
    case VK.nul:
        o.append("$1\r\nz\r\n");
        break;
    case VK.num:
        {
            double d = v.n;
            o.append("$9\r\nn");
            o.append((cast(ubyte*)&d)[0 .. 8]);
            o.append("\r\n");
            break;
        }
    case VK.str:
        {
            char[24] nb = void;
            immutable n = snprintf(nb.ptr, nb.length, "$%zu\r\ns", v.s.length + 1);
            o.append(nb[0 .. n]);
            o.append(v.s);
            o.append("\r\n");
            break;
        }
    case VK.arr:
        repArrayHeader(o, v.a.length);
        foreach (ref e; v.a)
            encWire(o, e);
        break;
    }
}

private AVal decWire(ref const RVal r, ref Arena ar) @nogc nothrow @trusted
{
    if (r.type == RType.Array)
    {
        auto a = ar.allocArray!AVal(r.arr.length + 1)[0 .. r.arr.length];
        foreach (i, ref e; r.arr)
            a[i] = decWire(e, ar);
        AVal v;
        v.k = VK.arr;
        v.a = a;
        return v;
    }
    auto s = r.str;
    if (s.length == 9 && s[0] == 'n')
    {
        double d;
        memcpy(&d, s.ptr + 1, 8);
        return mkNum(d);
    }
    if (s.length >= 1 && s[0] == 's')
        return mkStr(s[1 .. $]);
    if (s == "-")
        return AVal.init;
    return mkNul();
}

/// Router: merge the shards' rows in root order and run the pipeline.
void ftAggMerge(const(RVal)[] args, scope const(ubyte)[][] replies, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.resp : parseValue, ParseStatus;

    Arena ar;
    Plan pl;
    const(RVal)[] gstats;
    // an error from any shard (bad query...) is the reply
    foreach (r; replies)
        if (r.length && r[0] == '-')
        {
            o.append(r);
            return;
        }
    if (!prepare(args, pl, ar, o, gstats))
        return;
    long knnK = -1;
    bool byDist;
    AList!Row rows;
    foreach (rep; replies)
    {
        RVal v;
        size_t p = 0;
        if (parseValue(rep, p, ar, v) != ParseStatus.ok || v.type != RType.Array || v.arr.length < 2)
            continue;
        knnK = v.arr[0].integer;
        byDist = v.arr[1].integer != 0;
        foreach (ref rr; v.arr[2 .. $])
        {
            if (rr.type != RType.Array || rr.arr.length < 2)
                continue;
            Row r;
            r.seq = cast(ulong) rr.arr[0].integer;
            double d = double.nan;
            if (rr.arr[1].str.length == 8)
                memcpy(&d, rr.arr[1].str.ptr, 8);
            r.dist = d;
            auto lk = &pl.segs[0];
            // slots by name (dynamic ones are created on first sight)
            AList!AVal vals;
            AList!int slots;
            for (size_t q = 2; q + 1 < rr.arr.length; q += 2)
            {
                auto nm = rr.arr[q].str;
                if (nm == "\x00lv")
                {
                    immutable cnt = cast(size_t) rr.arr[q + 1].integer;
                    auto lv = ar.allocArray!AVal(cnt + 1)[0 .. cnt];
                    foreach (z; 0 .. cnt)
                        lv[z] = q + 2 + z < rr.arr.length ? decWire(rr.arr[q + 2 + z], ar) : AVal.init;
                    r.lv = lv;
                    q += cnt; // (the loop adds the 2 of the marker)
                    continue;
                }
                if (nm == "\x00dyn")
                {
                    AList!AVal kv;
                    foreach (ref e; rr.arr[q + 2 .. $])
                        kv.put(ar, mkStr(e.str));
                    r.dyn = kv[];
                    break;
                }
                int at = lk.find(nm);
                if (at < 0)
                {
                    auto dn = ar.dupString(nm);
                    at = lk.add(ar, AKey(dn, Src.hash, -1, dn));
                }
                slots.put(ar, at);
                vals.put(ar, decWire(rr.arr[q + 1], ar));
            }
            immutable nk = lk.keys.length;
            r.v = ar.allocArray!AVal(nk + 1)[0 .. nk];
            foreach (ref x; r.v)
                x = AVal.init;
            foreach (q; 0 .. slots.length)
                r.v[slots[q]] = vals[q];
            rows.put(ar, r);
        }
    }
    auto all = rows[];
    {
        import std.algorithm.sorting : sort;

        if (byDist)
            sort!((a, b) => a.dist < b.dist || (a.dist == b.dist && a.seq < b.seq))(all);
        else
            sort!((a, b) => a.seq < b.seq)(all);
    }
    if (knnK >= 0 && cast(long) all.length > knnK)
        all = all[0 .. cast(size_t) knnK];
    // (a dynamic slot created after some rows: rows are short, getv covers it)
    if (pl.so.scorer == Scorer.bm25stdNorm)
    {
        foreach (q, ref k; pl.segs[0].keys[])
            if (k.name == "__score")
                pl.scoreKey = cast(int) q;
        normScores(pl, all);
    }
    foreach (q, ref k; pl.segs[0].keys[])
        if ((k.name == "__score" && pl.addScores) || k.name == "\x00score")
            pl.scoreKey = cast(int) q;
    finishRun(o, pl, ar, all, args[0].str);
}

// ------------------------------------------------------------------ FT.HYBRID

/// The yield the vector branch's query names its distance with.
private enum HYB_D = "__dreads_hyb_d";

/// FT.HYBRID's own clauses (redis:8, black box — FT-PLAN.md "F5"); what
/// follows them is an aggregation tail run over the fused rows.
private struct Hyb
{
    const(char)[] query, tYield, vYield, cYield;
    int vfield = -1;
    const(char)[] vparam; // the PARAMS name of the query vector
    bool range;
    long k = 10;
    const(char)[] ef, radius, eps;
    const(char)[] vfilter, policy, batch; // (batch: a number, or "0" where it was none)
    bool nosort;
    bool linear;
    double C = 60, alpha = 0.3, beta = 0.7;
    long window = 20;
    long off = 0, num = 10;
    bool explain, grouped, loadAny, loadKey, loadScore, expand;
    Scorer scorer = Scorer.bm25std;
    AList!RVal tail;
    int tSlot = -1, vSlot = -1, sSlot = -1, cSlot = -1;
    bool cosine; // the vector field's metric
    // WITHCURSOR: each branch's rows behind its own cursor (no fusion)
    bool cursor;
    long ccount = 1000, cmaxIdle = 300000;
}

private bool hybErr(ref ByteBuffer o, scope const(char)[] code, scope const(char)[] a,
        scope const(char)[] b = null, scope const(char)[] c = null) @nogc nothrow
{
    perr(o, code, a, b, c);
    return false;
}

/// A count of key/value tokens (KNN / RANGE / COMBINE): a non-negative integer.
private bool hybCount(scope const(char)[] s, out long n) @nogc nothrow
{
    return parseLong(s, n) && n >= 0;
}

/// Parse FT.HYBRID's arguments (after the command name) into `h`.
private bool parseHybrid(const(RVal)[] a, ref Hyb h, ref Arena ar, ref ByteBuffer o, out FtIndex* ix) @nogc nothrow @trusted
{
    if (a.length < 6)
        return hybErr(o, "ERR", "wrong number of arguments for 'FT.HYBRID' command");
    ix = ftFindIndex(a[0].str);
    if (ix is null)
        return hybErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", a[0].str);
    if (!eqICKeyword(a[1].str, "SEARCH"))
        return hybErr(o, "SEARCH_SYNTAX", "Invalid subqueries count: expected an unsigned integer");
    h.query = a[2].str;
    size_t i = 3;
    const(char)[] scorerName;
    // SEARCH's options
    while (i < a.length && !eqICKeyword(a[i].str, "VSIM"))
    {
        if (eqICKeyword(a[i].str, "SCORER") && i + 1 < a.length)
        {
            scorerName = a[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(a[i].str, "YIELD_SCORE_AS") && i + 1 < a.length)
        {
            h.tYield = a[i + 1].str;
            i += 2;
        }
        else
            return hybErr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument `", a[i].str, "` in SEARCH");
    }
    if (scorerName !is null && !ftKnownScorer(scorerName, h.scorer))
        return hybErr(o, "SEARCH_QUERY_BAD", "No such scorer ", scorerName);
    if (i + 2 >= a.length)
        return hybErr(o, "ERR", "wrong number of arguments for 'FT.HYBRID' command");
    // VSIM @field $vector
    auto fname = a[i + 1].str;
    if (fname.length == 0 || fname[0] != '@')
        return hybErr(o, "SEARCH_SYNTAX", "Missing @ prefix for vector field name");
    h.vfield = ix.fieldByAttr(fname[1 .. $]);
    if (h.vfield < 0 || ix.fields[h.vfield].type != FtType.vector)
        return hybErr(o, "SEARCH_SYNTAX", "Expected a VECTOR field `", fname[1 .. $], "`");
    auto vp = a[i + 2].str;
    if (vp.length < 2 || vp[0] != '$')
        return hybErr(o, "SEARCH_SYNTAX", "Invalid vector argument, expected a parameter name starting with $");
    h.vparam = vp[1 .. $];
    {
        import dreads.vectorset : VMetric;

        h.cosine = ix.fields[h.vfield].vec.metric == VMetric.cos;
    }
    i += 3;
    const(char)[] ratio;
    // KNN count K k [EF_RUNTIME e] [SHARD_K_RATIO r] | RANGE count RADIUS r [EPSILON e]
    if (i < a.length && (eqICKeyword(a[i].str, "KNN") || eqICKeyword(a[i].str, "RANGE")))
    {
        h.range = eqICKeyword(a[i].str, "RANGE");
        long n;
        if (i + 1 >= a.length || !hybCount(a[i + 1].str, n) || n == 0 || n % 2 || i + 2 + n > a.length)
        {
            auto c = i + 1 < a.length ? a[i + 1].str : "";
            return hybErr(o, "SEARCH_SYNTAX", "Invalid argument count: ", c,
                    " (must be a positive even number for key/value pairs)");
        }
        bool sawK, sawR;
        foreach (j; 0 .. cast(size_t) n / 2)
        {
            auto kw = a[i + 2 + 2 * j].str, v = a[i + 3 + 2 * j].str;
            static foreach (known; ["K", "EF_RUNTIME", "SHARD_K_RATIO", "RADIUS", "EPSILON"])
                if (eqICKeyword(kw, known))
                    foreach (before; 0 .. j)
                        if (eqICKeyword(a[i + 2 + 2 * before].str, known))
                            return hybErr(o, "SEARCH_PARAM_DUP", "Duplicate " ~ known ~ " argument");
            if (!h.range && eqICKeyword(kw, "K"))
            {
                if (!parseLong(v, h.k) || h.k <= 0)
                    return hybErr(o, "SEARCH_SYNTAX", "Invalid K value");
                sawK = true;
            }
            else if (!h.range && eqICKeyword(kw, "EF_RUNTIME"))
            {
                long e;
                if (!parseLong(v, e) || e <= 0)
                    return hybErr(o, "SEARCH_SYNTAX", "Invalid EF_RUNTIME value");
                h.ef = v;
            }
            else if (!h.range && eqICKeyword(kw, "SHARD_K_RATIO")) // (ours give all there are)
                ratio = v;
            else if (h.range && eqICKeyword(kw, "RADIUS"))
            {
                double r;
                if (!parseDouble(v, r) || r < 0 || r != r)
                    return hybErr(o, "SEARCH_SYNTAX", "Invalid RADIUS value");
                h.radius = v;
                sawR = true;
            }
            else if (h.range && eqICKeyword(kw, "EPSILON"))
            {
                double e;
                if (!parseDouble(v, e) || !(e > 0))
                    return hybErr(o, "SEARCH_SYNTAX", "Invalid EPSILON value");
                h.eps = v;
            }
            else
                return hybErr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument `", kw,
                        h.range ? "` in RANGE" : "` in KNN");
        }
        if (ratio.length && !sawK)
            return hybErr(o, "SEARCH_PARSE_ARGS", "Missing required argument K");
        if (h.range && !sawR)
            return hybErr(o, "SEARCH_SYNTAX", "Missing required argument RADIUS");
        i += 2 + cast(size_t) n;
    }
    // VSIM's own options: FILTER (+ POLICY / BATCH_SIZE), then YIELD_SCORE_AS
    // (a FILTER after it is the tail's)
    if (i + 1 < a.length && eqICKeyword(a[i].str, "FILTER"))
    {
        long fc;
        if (parseLong(a[i + 1].str, fc) && fc >= 0 && a[i + 1].str[0] != '-')
        {
            // FILTER count expression [POLICY ADHOC|BATCHES [BATCH_SIZE n]]
            if (fc == 0)
                return hybErr(o, "SEARCH_PARSE_ARGS", "Missing filter-expression for FILTER");
            if (i + 2 + fc > a.length)
            {
                char[48] nb = void;
                return hybErr(o, "SEARCH_SYNTAX", "Not enough arguments in FILTER, specified ", a[i + 1].str,
                        written(nb[], snprintf(nb.ptr, nb.length, " but provided only %zu", a.length - i - 2)));
            }
            h.vfilter = a[i + 2].str;
            auto opts = a[i + 3 .. i + 2 + cast(size_t) fc];
            for (size_t j = 0; j < opts.length; j += 2)
            {
                immutable policy = eqICKeyword(opts[j].str, "POLICY");
                auto what = policy ? "POLICY" : "BATCH_SIZE";
                if (!policy && !eqICKeyword(opts[j].str, "BATCH_SIZE"))
                    return hybErr(o, "SEARCH_PARSE_ARGS", opts[j].str, ": Unknown argument");
                if (policy ? h.policy.length : h.batch.length)
                    return hybErr(o, "SEARCH_PARSE_ARGS", what, ": Argument specified multiple times");
                if (j + 1 == opts.length)
                    return hybErr(o, "SEARCH_PARSE_ARGS", what, ": Expected an argument, but none provided");
                auto v = opts[j + 1].str;
                long size;
                if (!policy)
                    h.batch = parseLong(v, size) && size > 0 ? v : "0"; // (what it is not is told later)
                else if (eqICKeyword(v, "ADHOC"))
                    h.policy = "ADHOC_BF";
                else if (eqICKeyword(v, "BATCHES"))
                    h.policy = "BATCHES";
                else
                    return hybErr(o, "SEARCH_PARSE_ARGS", "POLICY: Invalid value for argument");
            }
            i += 2 + cast(size_t) fc;
        }
        else
        {
            h.vfilter = a[i + 1].str;
            i += 2;
        }
        // (a filter policy is a KNN's: a VECTOR_RANGE refuses it)
        if ((h.policy.length || h.batch.length) && h.range)
            return hybErr(o, "SEARCH_HYBRID_ATTR_NON_HYBRID", "hybrid query attributes were sent for a non-hybrid query ",
                    "(Error parsing vector similarity parameters)");
    }
    if (i + 1 < a.length && eqICKeyword(a[i].str, "YIELD_SCORE_AS"))
    {
        h.vYield = a[i + 1].str;
        i += 2;
    }
    // COMBINE RRF count [CONSTANT c] [WINDOW w] | LINEAR count [ALPHA a BETA b] [WINDOW w]
    // (right after VSIM, or anywhere in the tail)
    bool sawCombine;
    bool combine()
    {
        sawCombine = true;
        if (i + 2 >= a.length)
            return hybErr(o, "SEARCH_SYNTAX", "Missing COMBINE method");
        h.linear = eqICKeyword(a[i + 1].str, "LINEAR");
        if (!h.linear && !eqICKeyword(a[i + 1].str, "RRF"))
            return hybErr(o, "SEARCH_PARSE_ARGS", "COMBINE: Invalid value for argument");
        long n;
        if (!hybCount(a[i + 2].str, n) || i + 3 + n > a.length)
            return hybErr(o, "SEARCH_PARSE_ARGS", h.linear ? "LINEAR" : "RRF",
                    ": Could not convert argument to expected type");
        if (n % 2)
            return hybErr(o, "SEARCH_PARSE_ARGS", h.linear ? "LINEAR" : "RRF",
                    " expects pairs of key value arguments, argument count must be an even number");
        bool sawA, sawB;
        foreach (j; 0 .. cast(size_t) n / 2)
        {
            auto kw = a[i + 3 + 2 * j].str, v = a[i + 4 + 2 * j].str;
            double d;
            long w;
            if (eqICKeyword(kw, "WINDOW"))
            {
                if (!parseLong(v, w))
                    return hybErr(o, "SEARCH_PARSE_ARGS", "WINDOW: Could not convert argument to expected type");
                if (w <= 0)
                    return hybErr(o, "SEARCH_PARSE_ARGS", "WINDOW: Value below minimum");
                h.window = w;
            }
            else if (!h.linear && eqICKeyword(kw, "CONSTANT"))
            {
                if (!parseDouble(v, d))
                    return hybErr(o, "SEARCH_PARSE_ARGS", "CONSTANT: Could not convert argument to expected type");
                h.C = d;
            }
            else if (h.linear && eqICKeyword(kw, "ALPHA"))
            {
                if (!parseDouble(v, d))
                    return hybErr(o, "SEARCH_PARSE_ARGS", "ALPHA: Could not convert argument to expected type");
                h.alpha = d;
                sawA = true;
            }
            else if (h.linear && eqICKeyword(kw, "BETA"))
            {
                if (!parseDouble(v, d))
                    return hybErr(o, "SEARCH_PARSE_ARGS", "BETA: Could not convert argument to expected type");
                h.beta = d;
                sawB = true;
            }
            else if (eqICKeyword(kw, "YIELD_SCORE_AS"))
                h.cYield = v;
            else
                return hybErr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument `", kw,
                        h.linear ? "` in LINEAR" : "` in RRF");
        }
        if (sawA && !sawB)
            return hybErr(o, "SEARCH_SYNTAX", "Missing value for BETA");
        if (sawB && !sawA)
            return hybErr(o, "SEARCH_SYNTAX", "Missing value for ALPHA");
        i += 3 + cast(size_t) n;
        if (i + 1 < a.length && eqICKeyword(a[i].str, "YIELD_SCORE_AS"))
        {
            h.cYield = a[i + 1].str;
            i += 2;
        }
        return true;
    }

    if (i < a.length && eqICKeyword(a[i].str, "COMBINE") && !combine())
        return false;
    // the aggregation tail: LIMIT / NOSORT / EXPLAINSCORE / FORMAT are FT.HYBRID's
    AList!RVal loads, rest;
    uint seen; // (FILTER / LOAD / SORTBY: once each)
    bool limited;
    while (i < a.length)
    {
        auto kw = a[i].str;
        size_t take = 0;
        if (eqICKeyword(kw, "LIMIT"))
        {
            if (i + 2 >= a.length || !parseLong(a[i + 1].str, h.off) || !parseLong(a[i + 2].str, h.num)
                    || h.off < 0 || h.num < 0)
                return hybErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for LIMIT: Could not convert argument to expected type");
            import std.algorithm.comparison : min;

            h.off = min(h.off, int.max); // (they are added)
            h.num = min(h.num, int.max);
            limited = true;
            i += 3;
            continue;
        }
        if (eqICKeyword(kw, "NOSORT"))
        {
            if (h.nosort)
                return hybErr(o, "SEARCH_PARSE_ARGS", "NOSORT: Argument specified multiple times");
            h.nosort = true;
            i++;
            continue;
        }
        if (eqICKeyword(kw, "COMBINE") && !sawCombine)
        {
            if (!combine())
                return false;
            continue;
        }
        if (eqICKeyword(kw, "EXPLAINSCORE"))
        {
            h.explain = true;
            i++;
            continue;
        }
        if (eqICKeyword(kw, "FORMAT"))
        {
            if (i + 1 >= a.length || !(eqICKeyword(a[i + 1].str, "STRING") || eqICKeyword(a[i + 1].str, "EXPAND")))
                return hybErr(o, "SEARCH_PARSE_ARGS", "FORMAT: Invalid value for argument");
            h.expand = eqICKeyword(a[i + 1].str, "EXPAND");
            i += 2;
            continue;
        }
        if (eqICKeyword(kw, "DIALECT"))
            return hybErr(o, "SEARCH_PARSE_ARGS", "DIALECT is not supported in FT.HYBRID or any of its subqueries. ",
                    "Please check the documentation on search-default-dialect configuration.");
        if (eqICKeyword(kw, "WITHCURSOR"))
        {
            h.cursor = true;
            i++;
            while (i < a.length && (eqICKeyword(a[i].str, "COUNT") || eqICKeyword(a[i].str, "MAXIDLE")))
            {
                immutable isCount = eqICKeyword(a[i].str, "COUNT");
                auto what = isCount ? "COUNT" : "MAXIDLE";
                long c;
                if (i + 1 >= a.length)
                    return hybErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", what,
                            ": Expected an argument, but none provided");
                if (!parseLong(a[i + 1].str, c))
                    return hybErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", what,
                            ": Could not convert argument to expected type");
                if (c < 1)
                    return hybErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", what,
                            ": Value is outside acceptable bounds");
                if (isCount)
                    h.ccount = c;
                else
                    h.cmaxIdle = c > 300000 ? 300000 : c;
                i += 2;
            }
            continue;
        }
        long n;
        foreach (q, once; ["FILTER", "LOAD", "SORTBY"])
            if (eqICKeyword(kw, once))
            {
                if (seen & (1 << q))
                    return hybErr(o, "SEARCH_PARSE_ARGS", once, ": Argument specified multiple times");
                seen |= 1 << q;
            }
        if (eqICKeyword(kw, "LOAD"))
        {
            h.loadAny = true;
            if (i + 1 < a.length && a[i + 1].str == "*")
                take = 2;
            else if (i + 1 < a.length && parseNArgs(a[i + 1].str, n) && i + 2 + n <= a.length)
            {
                take = 2 + cast(size_t) n;
                foreach (ref x; a[i + 2 .. i + take])
                {
                    if (propName(x.str) == "__key")
                        h.loadKey = true;
                    if (propName(x.str) == "__score")
                        h.loadScore = true;
                }
            }
            else
                take = a.length - i; // (the aggregation parser reports it)
        }
        else if (eqICKeyword(kw, "SORTBY"))
        {
            if (i + 1 < a.length && parseNArgs(a[i + 1].str, n) && i + 2 + n <= a.length)
            {
                take = 2 + cast(size_t) n;
                foreach (ref x; a[i + 2 .. i + take])
                    if (!eqICKeyword(x.str, "ASC") && !eqICKeyword(x.str, "DESC")
                            && !(x.str.length && (x.str[0] == '@' || x.str[0] == '$')))
                        return hybErr(o, "SEARCH_PARSE_ARGS",
                                "Missing prefix: name requires '@' prefix, JSON path require '$' prefix, got: ",
                                x.str, " in SORTBY");
            }
            else
                take = a.length - i;
        }
        else if (eqICKeyword(kw, "GROUPBY") || eqICKeyword(kw, "PARAMS"))
        {
            if (eqICKeyword(kw, "GROUPBY"))
                h.grouped = true;
            take = i + 1 < a.length && parseNArgs(a[i + 1].str, n) && i + 2 + n <= a.length
                ? 2 + cast(size_t) n : a.length - i;
        }
        else if (eqICKeyword(kw, "REDUCE"))
        {
            take = i + 2 < a.length && parseNArgs(a[i + 2].str, n) && i + 3 + n <= a.length
                ? 3 + cast(size_t) n : a.length - i;
            if (i + take + 1 < a.length && eqICKeyword(a[i + take].str, "AS"))
                take += 2;
        }
        else if (eqICKeyword(kw, "APPLY"))
            take = i + 3 < a.length && eqICKeyword(a[i + 2].str, "AS") ? 4 : 2;
        else if (eqICKeyword(kw, "FILTER") || eqICKeyword(kw, "TIMEOUT"))
            take = 2;
        else
            return hybErr(o, "SEARCH_PARSE_ARGS", kw, ": Unknown argument");
        if (i + take > a.length)
            take = a.length - i;
        // (the LOADs run in the branches, before everything else)
        foreach (ref x; a[i .. i + take])
            (eqICKeyword(kw, "LOAD") ? loads : rest).put(ar, x);
        i += take;
    }
    foreach (ref x; loads[])
        h.tail.put(ar, x);
    foreach (ref x; rest[])
        h.tail.put(ar, x);
    if (h.nosort && seen & 4)
        return hybErr(o, "SEARCH_PARSE_ARGS", "NOSORT is not allowed with SORTBY");
    if (h.nosort && !limited)
        h.num = int.max;
    if (ratio.length)
    {
        double r;
        if (!parseDouble(ratio, r) || r != r)
            return hybErr(o, "SEARCH_QUERY_BAD", "Invalid shard k ratio value '", ratio, "'");
        if (!(r > 0 && r <= 1))
            return hybErr(o, "SEARCH_QUERY_BAD", "Invalid shard k ratio value: Shard k ratio must be greater than 0 and at most 1 (got ",
                    ratio, ")");
    }
    if (h.explain && h.grouped)
        return hybErr(o, "SEARCH_PARSE_ARGS", "EXPLAINSCORE is not supported with GROUPBY");
    return true;
}

/// The plan of the aggregation tail, its first segment seeded with the
/// fused rows' slots in redis:8's order: the text yield, __key, the vector
/// yield, then the combined score (`__score` or its YIELD_SCORE_AS).
private bool hybPlan(FtIndex* ix, ref Hyb h, ref Plan pl, ref Arena ar, ref ByteBuffer o) @nogc nothrow @trusted
{
    pl.ix = ix;
    pl.so.dialect = 2;
    pl.so.num = 10;
    pl.hybrid = true;
    Lookup l0;
    pl.segs.put(ar, l0);
    auto lk = &pl.segs[0];
    int reg(scope const(char)[] nm, Src src)
    {
        AKey k;
        k.name = ar.dupString(nm);
        k.src = src;
        k.firstUse = -2;
        return lk.add(ar, k);
    }

    // redis:8's slot order: the text yield, the LOADed fields (no LOAD:
    // __key and __score), the vector yield, the combined score's name
    if (h.tYield.length)
        reg(h.tYield, Src.none);
    if (!h.loadAny)
    {
        reg("__key", Src.key);
        reg("__score", Src.none);
    }
    if (!parsePlan(ix, h.tail[], pl, ar, o))
        return false;
    {
        foreach (nm; [h.vYield, h.cYield])
        {
            if (nm.length == 0 || pl.segs[0].find(nm) >= 0)
                continue;
            AKey k;
            k.name = ar.dupString(nm);
            k.src = Src.none;
            k.firstUse = -1; // (after the text yield and the loads)
            pl.segs.d[0].add(ar, k);
        }
        reorderSlots(pl, ar, 0);
        auto s0 = &pl.segs.d[0];
        h.tSlot = h.tYield.length ? s0.find(h.tYield) : -1;
        h.vSlot = h.vYield.length ? s0.find(h.vYield) : -1;
        h.sSlot = s0.find("__score");
        h.cSlot = h.cYield.length ? s0.find(h.cYield) : -1;
    }
    // WITHCURSOR's rows carry LOAD @__key: the slot reads the key
    if (h.cursor && h.loadKey)
    {
        immutable ki = pl.segs[0].find("__key");
        if (ki >= 0)
            pl.segs.d[0].keys[ki].src = Src.key;
    }
    pl.so.dialect = 2;
    pl.so.scorer = h.scorer;
    pl.expand = h.expand;
    pl.hideKey = h.loadAny && !h.loadKey;
    pl.hideScore = h.loadAny && !h.loadScore;
    // (no implicit cap on a SORTBY: FT.HYBRID's LIMIT is applied at the end)
    foreach (ref st; pl.steps.d[0 .. pl.steps.length])
        if (st.k == SK.arrange && !st.limSet)
        {
            st.maxSet = true;
            st.max = long.max / 4;
        }
    return true;
}

/// One fusion candidate: a document met by either branch.
private struct HCand
{
    uint id; // (this shard's)
    ulong seq;
    bool inT, inV;
    double ts = 0, vd = 0;
    long tr, vr; // 1-based ranks (0: outside the window)
    double score = 0;
    Row row;
    const(char)[] tex; // EXPLAINSCORE: the text branch's explanation tree
    double traw = 0; // the text score before BM25STD.NORM
}

/// The vector branch's query: KNN k (capped by the window) or VECTOR_RANGE,
/// under VSIM's FILTER; the distance yielded as HYB_D.
private const(char)[] hybVecQuery(ref const Hyb h, FtIndex* ix, ref Arena ar) @nogc nothrow @trusted
{
    ByteBuffer b;
    scope (exit)
        b.release();
    auto fld = ix.fields[h.vfield].attr;
    if (!h.range)
    {
        if (h.vfilter.length)
        {
            b.append("(");
            b.append(h.vfilter);
            b.append(")");
        }
        else
            b.append("*");
        char[24] nb = void;
        b.append("=>[KNN ");
        b.append(nb[0 .. snprintf(nb.ptr, nb.length, "%lld", h.k < h.window ? h.k : h.window)]);
        b.append(" @");
        b.append(fld);
        b.append(" $");
        b.append(h.vparam);
        if (h.ef.length)
        {
            b.append(" EF_RUNTIME ");
            b.append(h.ef);
        }
        if (h.policy.length)
        {
            b.append(" HYBRID_POLICY ");
            b.append(h.policy);
        }
        if (h.batch.length)
        {
            b.append(" BATCH_SIZE ");
            b.append(h.batch);
        }
        b.append(" AS " ~ HYB_D ~ "]");
    }
    else
    {
        if (h.vfilter.length)
        {
            b.append("(");
            b.append(h.vfilter);
            b.append(") ");
        }
        b.append("@");
        b.append(fld);
        b.append(":[VECTOR_RANGE ");
        b.append(h.radius);
        b.append(" $");
        b.append(h.vparam);
        b.append("]=>{$YIELD_DISTANCE_AS: " ~ HYB_D);
        if (h.eps.length)
        {
            b.append("; $EPSILON: ");
            b.append(h.eps);
        }
        b.append("}");
    }
    return ar.dupString(cast(const(char)[]) b.data);
}

/// Run both branches on this shard: every candidate with its row.
private bool hybBranches(FtIndex* ix, ref Hyb h, ref Plan pl, const(RVal)[] gstats, bool partial,
        ref Arena ar, ref ByteBuffer o, ref AList!HCand cands, out long tTotal) @nogc nothrow @trusted
{
    import std.algorithm.sorting : sort;

    // the text branch: its matches by score (ties: indexing order), the window
    AggMatch mt;
    mt.explain = h.explain;
    auto so = pl.so;
    so.tagPlain = true;
    if (!ftAggMatch(ix, so, h.query, gstats, true, partial, ar, mt, o))
        return false;
    tTotal = cast(long) mt.ids.length;
    // the vector branch
    AggMatch mv;
    auto so2 = pl.so;
    so2.scorer = Scorer.bm25std;
    auto vq = hybVecQuery(h, ix, ar);
    if (!ftAggMatch(ix, so2, vq, null, false, partial, ar, mv, o))
        return false;
    int dy = -1;
    foreach (y, nm; mv.yNames)
        if (nm == HYB_D)
            dy = cast(int) y;
    // candidates by document
    HashMap!size_t byId;
    scope (exit)
        byId.free();
    size_t at(uint id, ulong seq)
    {
        char[4] kb = void;
        *cast(uint*) kb.ptr = id;
        bool existed;
        auto slot = byId.upsert(kb[], existed);
        if (!existed)
        {
            HCand c;
            c.id = id;
            c.seq = seq;
            *slot = cands.length;
            cands.put(ar, c);
        }
        return *slot;
    }

    {
        immutable n = mt.ids.length;
        auto ord = ar.allocArray!size_t(n + 1)[0 .. n];
        foreach (q; 0 .. n)
            ord[q] = q;
        sort!((x, y) => hybScoreBefore(mt.score[x], mt.seq[x], mt.score[y], mt.seq[y]))(ord);
        if (ord.length > cast(size_t) h.window)
            ord = ord[0 .. cast(size_t) h.window];
        foreach (q; ord)
        {
            auto c = &cands.d[at(mt.ids[q], mt.seq[q])];
            c.inT = true;
            c.ts = mt.score[q];
            if (mt.ex.length)
                c.tex = mt.ex[q];
        }
    }
    {
        immutable n = mv.ids.length;
        auto ord = ar.allocArray!size_t(n + 1)[0 .. n];
        foreach (q; 0 .. n)
            ord[q] = q;
        double dOf(size_t q)
        {
            return dy >= 0 ? mv.yVals[dy][q] : mv.dist[q];
        }

        // (a filtered VECTOR_RANGE comes in document order, unsorted)
        immutable bySeq = h.range && h.vfilter.length;
        sort!((x, y) => bySeq ? mv.seq[x] < mv.seq[y]
                : dOf(x) < dOf(y) || (dOf(x) == dOf(y) && mv.seq[x] < mv.seq[y]))(ord);
        // (WITHCURSOR streams a RANGE whole: the window caps KNN only)
        if (ord.length > cast(size_t) h.window && !(h.cursor && h.range))
            ord = ord[0 .. cast(size_t) h.window];
        foreach (q; ord)
        {
            auto c = &cands.d[at(mv.ids[q], mv.seq[q])];
            c.inV = true;
            c.vd = dOf(q);
        }
    }
    // their rows (the document reads of the tail's LOAD stages)
    AggMatch m;
    foreach (ref c; cands.d[0 .. cands.length])
    {
        c.row = Row.init;
        extractRow(pl, ar, c.id, 0, m, c.row);
        c.row.seq = c.seq;
        c.row.dist = double.nan;
    }
    return true;
}

/// The vector branch's score of a distance: COSINE 1 - d/2, else 1/(1 + d).
private double hybVecScore(ref const Hyb h, double d) @nogc nothrow pure @safe
{
    return h.cosine ? 1 - d / 2 : 1 / (1 + d);
}

/// Higher score first; equal (or nan) scores in indexing order.
private bool hybScoreBefore(double a, ulong sa, double b, ulong sb) @nogc nothrow pure @safe
{
    immutable an = a != a, bn = b != b;
    if (an != bn)
        return bn;
    if (!an && a != b)
        return a > b;
    return sa < sb;
}

/// Fuse the candidates (ranks over every shard's), run the tail, reply.
private void hybFinish(ref ByteBuffer o, ref Hyb h, ref Plan pl, ref Arena ar, HCand[] cands, long t0) @nogc nothrow @trusted
{
    import std.algorithm.sorting : sort;

    // BM25STD.NORM: the text scores over the best one (every shard's)
    double maxRaw = 0;
    foreach (ref c; cands)
    {
        c.traw = c.ts;
        if (c.inT && c.ts > maxRaw)
            maxRaw = c.ts;
    }
    if (h.scorer == Scorer.bm25stdNorm)
        foreach (ref c; cands)
            if (c.inT)
                c.ts = maxRaw > 0 ? c.ts / maxRaw : 0;
    // ranks: the text branch by score, the vector one by distance, each
    // within the window (KNN: its k)
    {
        auto ord = ar.allocArray!size_t(cands.length + 1)[0 .. cands.length];
        size_t n = 0;
        foreach (q, ref c; cands)
            if (c.inT)
                ord[n++] = q;
        sort!((x, y) => hybScoreBefore(cands[x].ts, cands[x].seq, cands[y].ts, cands[y].seq))(ord[0 .. n]);
        foreach (r, q; ord[0 .. n])
            if (r < cast(size_t) h.window)
                cands[q].tr = cast(long) r + 1;
        n = 0;
        foreach (q, ref c; cands)
            if (c.inV)
                ord[n++] = q;
        immutable bySeq = h.range && h.vfilter.length;
        sort!((x, y) => bySeq ? cands[x].seq < cands[y].seq : cands[x].vd < cands[y].vd
                || (cands[x].vd == cands[y].vd && cands[x].seq < cands[y].seq))(ord[0 .. n]);
        immutable vmax = h.range ? h.window : (h.k < h.window ? h.k : h.window);
        foreach (r, q; ord[0 .. n])
            if (r < cast(size_t) vmax)
                cands[q].vr = cast(long) r + 1;
    }
    AList!Row rows;
    {
        size_t n = 0;
        foreach (ref c; cands)
            if (c.tr || c.vr)
                n++;
        auto keep = ar.allocArray!size_t(n + 1)[0 .. n];
        n = 0;
        foreach (q, ref c; cands)
        {
            if (!(c.tr || c.vr))
                continue;
            if (h.linear)
                c.score = (c.tr ? h.alpha * c.ts : 0) + (c.vr ? h.beta * hybVecScore(h, c.vd) : 0);
            else
                c.score = (c.tr ? 1 / (h.C + c.tr) : 0) + (c.vr ? 1 / (h.C + c.vr) : 0);
            keep[n++] = q;
        }
        sort!((x, y) => hybScoreBefore(cands[x].score, cands[x].seq, cands[y].score, cands[y].seq))(keep);
        immutable nk = pl.segs[0].keys.length;
        foreach (q; keep)
        {
            auto c = &cands[q];
            Row r = c.row;
            if (r.v.length < nk)
            {
                auto nv = ar.allocArray!AVal(nk + 1)[0 .. nk];
                foreach (z, ref x; nv)
                    x = z < r.v.length ? r.v[z] : AVal.init;
                r.v = nv;
            }
            if (h.tSlot >= 0)
                r.v[h.tSlot] = c.tr ? mkNum(c.ts) : AVal.init;
            if (h.vSlot >= 0)
                r.v[h.vSlot] = c.vr ? mkNum(hybVecScore(h, c.vd)) : AVal.init;
            if (h.cSlot >= 0)
                r.v[h.cSlot] = mkNum(c.score);
            else if (h.sSlot >= 0)
                r.v[h.sSlot] = mkNum(c.score);
            rows.put(ar, r);
        }
    }
    AList!OutRow outs;
    ByteBuffer enc;
    scope (exit)
        enc.release();
    long endCounter;
    Exec x;
    const(char)[] warn;
    if (!runPipeline(pl, ar, rows[], false, 0, outs, enc, endCounter, x) || x.err != EErr.none)
    {
        // an expression's error: a warning, and no rows
        warn = execErrText(x, ar);
        outs = AList!OutRow.init;
    }
    immutable total = x.err != EErr.none ? cast(long) rows.length : cast(long) outs.length;
    size_t from = cast(size_t)(h.off < cast(long) outs.length ? h.off : outs.length);
    size_t to = cast(size_t)(h.off + h.num < cast(long) outs.length ? h.off + h.num : outs.length);
    immutable r3 = gRespProto >= 3;
    if (r3)
        repMapHeader(o, 4);
    else
        repArrayHeader(o, 8);
    repSimple(o, "total_results");
    repInt(o, total);
    repSimple(o, "results");
    repArrayHeader(o, to - from);
    foreach (ref r; outs[][from .. to])
    {
        auto row = cast(const(char)[]) enc.data[r.off .. r.off + r.len];
        const(HCand)* c;
        if (h.explain)
            foreach (ref cx; cands)
                if (cx.seq == r.seq && (cx.tr || cx.vr))
                {
                    c = &cx;
                    break;
                }
        if (c is null || row.length < 4)
        {
            o.append(row);
            continue;
        }
        // EXPLAINSCORE: the row opens with "score" [score, explanation]
        size_t p = 1;
        long cnt = 0;
        while (p < row.length && row[p] >= '0' && row[p] <= '9')
            cnt = cnt * 10 + (row[p++] - '0');
        p += 2;
        if (row[0] == '%')
            repMapHeader(o, cnt + 1);
        else
            repArrayHeader(o, cnt + 2);
        repSimple(o, "score");
        hybExplain(o, h, *c, maxRaw);
        o.append(row[p .. $]);
    }
    repSimple(o, "warnings");
    if (warn.length)
    {
        repArrayHeader(o, 1);
        ByteBuffer wb;
        scope (exit)
            wb.release();
        wb.append(warn);
        wb.append(" (POST PROCESSING)");
        repSimple(o, cast(const(char)[]) wb.data);
    }
    else
        repArrayHeader(o, 0);
    repSimple(o, "execution_time");
    char[48] tb = void;
    immutable ms = cast(double)(hybNowUs() - t0) / 1000.0;
    auto ts = tb[0 .. snprintf(tb.ptr, tb.length, "%g", ms)];
    if (r3)
    {
        o.append(",");
        o.append(ts);
        o.append("\r\n");
    }
    else
        repBulk(o, ts);
}

/// FT.HYBRID EXPLAINSCORE: [score, explanation] of a fused candidate
/// (redis:8 on the wire, black box).
private void hybExplain(ref ByteBuffer o, ref const Hyb h, ref const HCand c, double maxRaw) @nogc nothrow @trusted
{
    import dreads.dtoa : fmtRedisDouble;

    char[48] sb = void;
    repArrayHeader(o, 2);
    auto sc = fmtRedisDouble(sb, c.score);
    if (gRespProto >= 3)
    {
        o.append(",");
        o.append(sc);
        o.append("\r\n");
    }
    else
        repBulk(o, sc);
    char[200] b = void;
    const(char)[] line(A...)(const(char)* f, A a)
    {
        immutable n = snprintf(b.ptr, b.length, f, a);
        return b[0 .. n < b.length ? n : b.length - 1];
    }

    ByteBuffer t;
    scope (exit)
        t.release();
    immutable vs = c.vr ? hybVecScore(h, c.vd) : 0.0;
    // the final line
    t.append("final score: ");
    if (c.tr)
        t.append(h.linear ? line("%.4f * %.4f", h.alpha, c.ts) : line("1 / (constant %.2f + rank %lld)", h.C, c.tr));
    else
        t.append("0 [text: no match]");
    t.append(" + ");
    if (c.vr)
        t.append(h.linear ? line("%.4f * %.4f", h.beta, vs) : line("1 / (constant %.2f + rank %lld)", h.C, c.vr));
    else
        t.append("0 [vector: no match]");
    t.append(line(" = %.17g", c.score));
    repArrayHeader(o, 2);
    repSimple(o, cast(const(char)[]) t.data);
    repArrayHeader(o, 1);
    repArrayHeader(o, 2);
    if (h.linear)
        repSimple(o, line("Hybrid score (LINEAR: alpha=%.4f, beta=%.4f, window=%lld)", h.alpha, h.beta, h.window));
    else
        repSimple(o, line("Hybrid score (RRF: window=%lld, constant=%.2f)", h.window, h.C));
    repArrayHeader(o, 2);
    // the text branch
    if (!c.tr)
        repSimple(o, h.linear ? "text contribution = <no match>" : "text rank = <no match>");
    else
    {
        repArrayHeader(o, 2);
        if (h.linear)
            repSimple(o, line("text contribution = %.4f * %.4f = %.4f", h.alpha, c.ts, h.alpha * c.ts));
        else
            repSimple(o, line("text rank = %lld", c.tr));
        repArrayHeader(o, 1);
        if (c.tex.length)
            ftHybTextExplain(o, h.scorer, c.tex, c.ts, c.traw, maxRaw, h.linear);
        else
            repSimple(o, "");
    }
    // the vector branch
    repArrayHeader(o, 2);
    if (h.range)
    {
        double rad = 0;
        cast(void) parseDouble(h.radius, rad);
        repSimple(o, line("vector branch (RANGE: radius=%.4f)", rad));
    }
    else
        repSimple(o, "vector branch (KNN)");
    repArrayHeader(o, (h.range ? 1 : 0) + (h.linear && c.vr ? 2 : 1));
    if (h.range)
        repSimple(o, c.vr ? "matched within radius = true" : "matched within radius = false");
    if (h.linear)
    {
        if (c.vr)
        {
            repSimple(o, line("vector contribution = %.4f * %.4f = %.4f", h.beta, vs, h.beta * vs));
            repSimple(o, line("normalized vector score = %.4f", vs));
        }
        else
            repSimple(o, "vector contribution = <no match>");
    }
    else if (c.vr)
        repSimple(o, line("vector rank = %lld", c.vr));
    else
        repSimple(o, "vector rank = <no match>");
}

private long hybNowUs() @nogc nothrow @trusted
{
    import core.time : MonoTime;

    return MonoTime.currTime.ticks / (MonoTime.ticksPerSecond / 1_000_000);
}

/// FT.HYBRID (local, or one shard's candidates when `partial`).
void ftHybrid(const(RVal)[] args, ref ByteBuffer o, ref Arena ar, bool partial) @nogc nothrow @trusted
{
    immutable t0 = hybNowUs();
    const(RVal)[] gstats;
    foreach (j; 0 .. args.length)
        if (args[j].str == FT_STATS_MARK)
        {
            gstats = args[j + 1 .. $];
            args = args[0 .. j];
            break;
        }
    Hyb h;
    FtIndex* ix;
    if (!parseHybrid(args, h, ar, o, ix))
        return;
    Plan pl;
    if (!hybPlan(ix, h, pl, ar, o))
        return;
    AList!HCand cands;
    long tTotal;
    if (!hybBranches(ix, h, pl, gstats, partial, ar, o, cands, tTotal))
        return;
    if (partial)
        return hybEncodePart(o, pl, cands[], tTotal);
    if (h.cursor)
        return hybCursors(o, h, pl, ar, cands[], tTotal, args[0].str);
    hybFinish(o, h, pl, ar, cands[], t0);
}

/// WITHCURSOR: no fusion — the text branch (its window by score, total its
/// matches) and the vector branch (by distance) each behind a cursor of
/// FT.AGGREGATE pages; a row is the branch's YIELD_SCORE_AS, then the LOADed
/// fields (no LOAD: __key). Replies {SEARCH: id, VSIM: id, warnings: []}.
private void hybCursors(ref ByteBuffer o, ref Hyb h, ref Plan pl, ref Arena ar, HCand[] cands, long tTotal,
        scope const(char)[] index) @nogc nothrow @trusted
{
    import std.algorithm.sorting : sort;

    auto lk = &pl.segs[0];
    ulong[2] ids;
    foreach (br; 0 .. 2)
    {
        immutable text = br == 0;
        auto ord = ar.allocArray!size_t(cands.length + 1)[0 .. cands.length];
        size_t n = 0;
        foreach (q, ref c; cands)
            if (text ? c.inT : c.inV)
                ord[n++] = q;
        if (text)
            sort!((x, y) => hybScoreBefore(cands[x].ts, cands[x].seq, cands[y].ts, cands[y].seq))(ord[0 .. n]);
        else
            sort!((x, y) => cands[x].vd < cands[y].vd || (cands[x].vd == cands[y].vd
                    && cands[x].seq < cands[y].seq))(ord[0 .. n]);
        if (n > cast(size_t) h.window && (text || !h.range))
            n = cast(size_t) h.window;
        // (KNN: its k — each shard sends its own k)
        if (!text && !h.range && n > cast(size_t) h.k)
            n = cast(size_t) h.k;
        immutable long total = text ? tTotal : cast(long) n;
        ByteBuffer enc;
        scope (exit)
            enc.release();
        auto rows = ar.allocArray!OutRow(n + 1)[0 .. n];
        auto yName = text ? h.tYield : h.vYield;
        foreach (r, q; ord[0 .. n])
        {
            auto c = &cands[q];
            rows[r].off = enc.length;
            // the fields: the yield, then the loads (or __key)
            size_t nf = yName.length ? 1 : 0;
            bool show(size_t k)
            {
                if (k >= c.row.v.length || c.row.v[k].k == VK.none)
                    return false;
                if (cast(int) k == h.tSlot || cast(int) k == h.vSlot || cast(int) k == h.cSlot
                        || cast(int) k == h.sSlot)
                    return false;
                auto nm = lk.keys[k].name;
                if (nm.length && nm[0] == 0)
                    return false;
                return h.loadAny ? (nm != "__key" || h.loadKey) : nm == "__key";
            }

            foreach (k; 0 .. lk.keys.length)
                if (show(k))
                    nf++;
            immutable ndyn = h.loadAny ? c.row.dyn.length / 2 : 0;
            nf += ndyn;
            if (gRespProto >= 3)
            {
                repMapHeader(enc, 2);
                repSimple(enc, "extra_attributes");
                repMapHeader(enc, nf);
            }
            else
                repArrayHeader(enc, 2 * nf);
            if (yName.length)
            {
                repBulk(enc, yName);
                auto sv = mkNum(text ? c.ts : hybVecScore(h, c.vd));
                repVal(enc, sv);
            }
            foreach (k; 0 .. lk.keys.length)
                if (show(k))
                {
                    repBulk(enc, lk.keys[k].name);
                    repVal(enc, c.row.v[k]);
                }
            foreach (z; 0 .. ndyn)
            {
                repVal(enc, c.row.dyn[2 * z]);
                repVal(enc, c.row.dyn[2 * z + 1]);
            }
            if (gRespProto >= 3)
            {
                repSimple(enc, "values");
                repArrayHeader(enc, 0);
            }
            rows[r].len = enc.length - rows[r].off;
            rows[r].counter = total; // (the first page reports the total)
        }
        ids[br] = registerCursor(index, rows, enc, total, h.ccount, h.cmaxIdle, false);
    }
    if (gRespProto >= 3)
        repMapHeader(o, 3);
    else
        repArrayHeader(o, 6);
    repSimple(o, "SEARCH");
    repInt(o, cast(long) ids[0]);
    repSimple(o, "VSIM");
    repInt(o, cast(long) ids[1]);
    repSimple(o, "warnings");
    repArrayHeader(o, 0);
}

/// A shard's candidates: *n of *(4 + 2·nv) :seq $flags $ts8 $vd8 then
/// (EXPLAINSCORE) "\0ex" and the text explanation, then the row's values by
/// slot name (as FT.AGGREGATE's parts).
private void hybEncodePart(ref ByteBuffer o, ref Plan pl, HCand[] cands, long tTotal) @nogc nothrow @trusted
{
    auto lk = &pl.segs[0];
    repArrayHeader(o, cands.length + 1);
    // the text branch's match count (WITHCURSOR's total)
    repArrayHeader(o, 2);
    repBulk(o, "\x00tt");
    repInt(o, tTotal);
    foreach (ref c; cands)
    {
        size_t nv = 0;
        foreach (ref v; c.row.v)
            if (v.k != VK.none)
                nv++;
        immutable nlv = c.row.lv.length;
        immutable ndyn = c.row.dyn.length / 2;
        immutable hasEx = c.tex.length != 0;
        repArrayHeader(o, 4 + (hasEx ? 2 : 0) + 2 * nv + (nlv ? 2 + nlv : 0) + (ndyn ? 2 + 2 * ndyn : 0));
        repInt(o, cast(long) c.seq);
        repInt(o, (c.inT ? 1 : 0) | (c.inV ? 2 : 0));
        foreach (d; [c.ts, c.vd])
        {
            o.append("$8\r\n");
            o.append((cast(ubyte*)&d)[0 .. 8]);
            o.append("\r\n");
        }
        if (hasEx)
        {
            repBulk(o, "\x00ex");
            repBulk(o, c.tex);
        }
        foreach (q, ref v; c.row.v)
        {
            if (v.k == VK.none)
                continue;
            repBulk(o, lk.keys[q].name);
            encWire(o, v);
        }
        if (nlv)
        {
            repBulk(o, "\x00lv");
            repInt(o, cast(long) nlv);
            foreach (ref v; c.row.lv)
                encWire(o, v);
        }
        if (ndyn)
        {
            repBulk(o, "\x00dyn");
            repInt(o, cast(long) ndyn);
            foreach (ref v; c.row.dyn[0 .. 2 * ndyn])
                repBulk(o, v.s);
        }
    }
}

/// The router: every shard's candidates, fused and run as one.
void ftHybridMerge(const(RVal)[] args, scope const(ubyte)[][] replies, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.resp : parseValue, ParseStatus;

    immutable t0 = hybNowUs();
    foreach (r; replies)
        if (r.length && r[0] == '-')
        {
            o.append(r);
            return;
        }
    Arena ar;
    foreach (j; 0 .. args.length)
        if (args[j].str == FT_STATS_MARK)
        {
            args = args[0 .. j];
            break;
        }
    Hyb h;
    FtIndex* ix;
    if (!parseHybrid(args, h, ar, o, ix))
        return;
    Plan pl;
    if (!hybPlan(ix, h, pl, ar, o))
        return;
    AList!HCand cands;
    long tTotal = 0;
    foreach (rep; replies)
    {
        RVal v;
        size_t p = 0;
        if (parseValue(rep, p, ar, v) != ParseStatus.ok || v.type != RType.Array)
            continue;
        foreach (ref rr; v.arr)
        {
            if (rr.type == RType.Array && rr.arr.length == 2 && rr.arr[0].str == "\x00tt")
            {
                tTotal += rr.arr[1].integer;
                continue;
            }
            if (rr.type != RType.Array || rr.arr.length < 4)
                continue;
            HCand c;
            c.seq = cast(ulong) rr.arr[0].integer;
            immutable fl = rr.arr[1].integer;
            c.inT = (fl & 1) != 0;
            c.inV = (fl & 2) != 0;
            if (rr.arr[2].str.length == 8)
                memcpy(&c.ts, rr.arr[2].str.ptr, 8);
            if (rr.arr[3].str.length == 8)
                memcpy(&c.vd, rr.arr[3].str.ptr, 8);
            auto lk = &pl.segs[0];
            AList!AVal vals;
            AList!int slots;
            for (size_t q = 4; q + 1 < rr.arr.length; q += 2)
            {
                auto nm = rr.arr[q].str;
                if (nm == "\x00ex")
                {
                    c.tex = ar.dupString(rr.arr[q + 1].str);
                    continue;
                }
                if (nm == "\x00lv")
                {
                    immutable cnt = cast(size_t) rr.arr[q + 1].integer;
                    auto lv = ar.allocArray!AVal(cnt + 1)[0 .. cnt];
                    foreach (z; 0 .. cnt)
                        lv[z] = q + 2 + z < rr.arr.length ? decWire(rr.arr[q + 2 + z], ar) : AVal.init;
                    c.row.lv = lv;
                    q += cnt;
                    continue;
                }
                if (nm == "\x00dyn")
                {
                    AList!AVal kv;
                    foreach (ref e; rr.arr[q + 2 .. $])
                        kv.put(ar, mkStr(e.str));
                    c.row.dyn = kv[];
                    break;
                }
                int at = lk.find(nm);
                if (at < 0)
                {
                    auto dn = ar.dupString(nm);
                    at = lk.add(ar, AKey(dn, Src.hash, -1, dn));
                }
                slots.put(ar, at);
                vals.put(ar, decWire(rr.arr[q + 1], ar));
            }
            immutable nk = lk.keys.length;
            c.row.v = ar.allocArray!AVal(nk + 1)[0 .. nk];
            foreach (ref x; c.row.v)
                x = AVal.init;
            foreach (q; 0 .. slots.length)
                c.row.v[slots[q]] = vals[q];
            c.row.seq = c.seq;
            c.row.dist = double.nan;
            cands.put(ar, c);
        }
    }
    if (h.cursor)
        return hybCursors(o, h, pl, ar, cands[], tTotal, args[0].str);
    hybFinish(o, h, pl, ar, cands[], t0);
}

/// Phase 1 of a scattered FT.HYBRID: `dreads.ftstatspart <index> <SEARCH
/// query> <marker> [PARAMS ...]` laid out in `raw` (false: not a hybrid
/// command this can read — the shards report the error).
bool ftHybStatsCmd(ref const RVal cmd, ref ByteBuffer raw, ref Arena ar, out RVal cmd1) @nogc nothrow @trusted
{
    auto a = cmd.arr;
    if (a.length < 4 || !eqICKeyword(a[2].str, "SEARCH"))
        return false;
    const(RVal)[] params;
    foreach (j; 4 .. a.length)
        if (eqICKeyword(a[j].str, "PARAMS") && j + 1 < a.length)
        {
            long n;
            if (parseNArgs(a[j + 1].str, n) && j + 2 + n <= a.length)
                params = a[j .. j + 2 + cast(size_t) n];
        }
    immutable na0 = 6 + params.length;
    auto offs = ar.allocArray!size_t(na0 + 1);
    auto lens = ar.allocArray!size_t(na0 + 1);
    size_t na = 0;
    void put(scope const(char)[] s)
    {
        offs[na] = raw.length;
        lens[na] = s.length;
        raw.append(s);
        na++;
    }

    put("dreads.ftstatspart");
    put(a[1].str);
    put(a[3].str);
    put(FT_AGG_STATS);
    put("DIALECT"); // (FT.HYBRID's SEARCH is dialect 2: `$name` parameters)
    put("2");
    foreach (ref p; params)
        put(p.str);
    auto arr = ar.allocArray!RVal(na + 1);
    auto base = cast(const(char)*) raw.data.ptr;
    foreach (i; 0 .. na)
    {
        arr[i] = RVal.init;
        arr[i].type = RType.BulkString;
        arr[i].str = base[offs[i] .. offs[i] + lens[i]];
    }
    cmd1 = RVal.init;
    cmd1.type = RType.Array;
    cmd1.arr = arr[0 .. na];
    return true;
}

// ------------------------------------------------------------------ an index's FILTER

/// FT.CREATE ... FILTER expr: whether hash `o` (key `key`) passes the
/// expression — redis:8's aggregation expression language over the
/// document's raw fields (`@__key` is its key). An expression that does not
/// parse, or fails on the document, keeps it out.
/// The plan of an index FILTER: LOADs of the names it reads, then the FILTER.
private bool filterPlan(FtIndex* ix, scope const(char)[] expr, ref Arena ar, ref Plan pl, ref ByteBuffer eb) @nogc nothrow @trusted
{
    AList!RVal args;
    AList!(const(char)[]) names;
    for (size_t i = 0; i < expr.length; i++)
    {
        if (expr[i] != '@')
            continue;
        size_t e = i + 1;
        while (e < expr.length && isNameByte(expr[e]))
            e++;
        if (e > i + 1)
        {
            auto nm = expr[i .. e];
            bool dup;
            foreach (x; names[])
                if (x == nm)
                    dup = true;
            if (!dup)
                names.put(ar, nm);
        }
        i = e - 1;
    }
    char[24] nb = void;
    void put(scope const(char)[] s)
    {
        RVal v;
        v.type = RType.BulkString;
        v.str = ar.dupString(s);
        args.put(ar, v);
    }

    if (names.length)
    {
        put("LOAD");
        put(nb[0 .. snprintf(nb.ptr, nb.length, "%zu", names.length)]);
        foreach (x; names[])
            put(x);
    }
    put("FILTER");
    put(expr);
    initPlan(pl, ix, "", null, ar);
    pl.rawDoc = true;
    return parsePlan(ix, args[], pl, ar, eb);
}

/// FT.CREATE's check of its FILTER (false: the error is in `o`).
package bool ftFilterCheck(FtIndex* ix, scope const(char)[] expr, ref ByteBuffer o) @nogc nothrow @trusted
{
    Arena ar;
    Plan pl;
    return filterPlan(ix, expr, ar, pl, o);
}

package bool ftDocFilter(FtIndex* ix, scope const(char)[] expr, RObj* o, scope const(char)[] key) @nogc nothrow @trusted
{
    Arena ar;
    Plan pl;
    ByteBuffer eb;
    scope (exit)
        eb.release();
    if (!filterPlan(ix, expr, ar, pl, eb))
        return false;
    // the one row: every slot and load read raw from the document
    auto lk = &pl.segs[0];
    immutable nk = lk.keys.length;
    Row r;
    r.v = ar.allocArray!AVal(nk + 1)[0 .. nk];
    AVal readRaw(Src src, int field, scope const(char)[] hname)
    {
        AVal v;
        if (src == Src.key)
            return mkRaw(ar.dupString(key));
        const(char)[] nm = field >= 0 ? ix.fields[field].ident : hname;
        if (nm == "__key")
            return mkRaw(ar.dupString(key));
        const(char)[] s;
        if (nm.length && ftHashGet(o, nm, ar, s))
            v = mkRaw(s);
        return v;
    }

    foreach (q, ref k; lk.keys[])
        r.v[q] = k.src == Src.none || k.src == Src.yield || k.src == Src.score ? AVal.init
            : readRaw(k.src, k.field, k.hname.length ? k.hname : k.name);
    if (pl.lents.length)
    {
        auto lv = ar.allocArray!AVal(pl.lents.length + 1)[0 .. pl.lents.length];
        foreach (q, ref le; pl.lents[])
            lv[q] = readRaw(le.src, le.field, le.hname);
        r.lv = lv;
    }
    Row[1] rows = [r];
    AList!OutRow outs;
    ByteBuffer enc;
    scope (exit)
        enc.release();
    long endCounter;
    Exec x;
    if (!runPipeline(pl, ar, rows[], false, 0, outs, enc, endCounter, x) || x.err != EErr.none)
        return false;
    return outs.length == 1;
}
