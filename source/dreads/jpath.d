module dreads.jpath;

// RedisJSON paths (F6): JSONPath (`$...`) and the legacy syntax (`.a.b`, `a`,
// `[0]` — evaluated as JSONPath after a `$` / `$.` prefix, answering with the
// first match). In-house; the grammar and the error texts follow redis:8 as a
// black box (FT-PLAN.md "F6"):
//
//   $ . name | .* | ..name | ..* | [ 'n' , "n" ... ] | [ i , j ... ] | [a:b:c]
//   | [*] | [?( filter )] | .length() .keys() .min() .max() .avg() .sum()
//   | .stddev() | ~ (keys)      — blanks allowed between tokens
//
// A recursive step `..X` applies X to every node in pre-order (the node's own
// children first). Filters: || && ! ( ), comparisons == != < <= > >= =~ in nin
// subsetof anyof noneof size empty, arithmetic + - * / %, operands @path,
// $path, literals (numbers, strings, true/false/null, [..], {..}).

import core.stdc.stdio : snprintf;
import dreads.mem : Arena;
import dreads.json;
import dreads.jregex : Regex, compileRegex, regexSearch;

enum SelK : ubyte
{
    names, // .a / ['a','b']
    wildcard, // .* / [*]
    indices, // [0,-1]
    slice, // [a:b:c]
    filter, // [?(...)]
    keys, // ~ / .keys()
    fn, // .length() .min() ...
}

enum JFn : ubyte
{
    length,
    keys,
    min,
    max,
    avg,
    sum,
    stddev,
}

struct Sel
{
    SelK k;
    bool recursive;
    const(char)[][] names;
    long[] idx;
    long a, b, step = 1;
    bool hasA, hasB;
    Expr* f;
    JFn fn;
}

struct JPath
{
    Sel[] sels;
    bool legacy; // answers as a legacy path (one value)
    bool legacySyntax; // written without `$` (a computed one still answers as JSONPath)
    bool computed; // a function / keys step: read-only results
    const(char)[] text; // as given
}

enum EK : ubyte
{
    or,
    and,
    not,
    cmp,
    arith,
    path,
    lit,
}

enum Cmp : ubyte
{
    eq,
    ne,
    lt,
    le,
    gt,
    ge,
    re,
    in_,
    nin,
    subsetof,
    anyof,
    noneof,
    size,
    empty,
    exists,
}

struct Expr
{
    EK k;
    Cmp cmp;
    char op; // arith: + - * / %
    Expr* a, b;
    bool fromRoot;
    Sel[] sels; // path
    JNode* lit;
    Regex* re;
}

/// A parse failure: redis:8's text.
struct PErr
{
    char[400] b;
    size_t n;
    bool set;

    const(char)[] text() const @nogc nothrow @safe return
    {
        return b[0 .. n];
    }
}

private enum EXP_NAME = "<string>, function_name, '*'";
private enum EXP_DESC = "<string>, '*'";
private enum EXP_BRACKET = "'<string>[,<string>,...]', '<number>', ['start:end:steps'], '*'";
private enum EXP_AFTER = "EOI, add, sub, mul, div, rem, postfix_method, get_keys_op, '..'";
private enum EXP_FILTER_OP = "ge, gt, le, lt, eq, ne, re, in_op, nin_op, subsetof_op, anyof_op, noneof_op, size_op, empty_op, add, sub, mul, div, rem, postfix_method, get_keys_op, and, or, '..'";
private enum EXP_FILTER_END = "add, sub, mul, div, rem, postfix_method, get_keys_op, and, or";
private enum EXP_POS = "pos_number";
private enum EXP_SLICE = "['start:end:steps']";

private struct PParser
{
    const(char)[] s;
    size_t p;
    Arena* ar;
    PErr* e;
    bool failed;
    bool computed;

    void fail(size_t at, scope const(char)[] expected) @nogc nothrow @trusted
    {
        if (failed)
            return;
        failed = true;
        e.set = true;
        immutable k = snprintf(e.b.ptr, e.b.length,
                "Error occurred at position %zu, Error at position %zu: expected one of the following: %.*s",
                at, at, cast(int) expected.length, expected.ptr);
        e.n = k < e.b.length ? k : e.b.length - 1;
    }

    void ws() @nogc nothrow
    {
        while (p < s.length && (s[p] == ' ' || s[p] == '\t' || s[p] == '\n' || s[p] == '\r'))
            p++;
    }

    bool atEnd() @nogc nothrow
    {
        return p >= s.length;
    }

    static bool nameChar(char c) @nogc nothrow pure @safe
    {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
            || c == '-' || c == '$';
    }

    T[] dup(T)(scope T[] src) @nogc nothrow @trusted
    {
        auto o = (cast(T*) ar.alloc(T.sizeof * (src.length ? src.length : 1), T.alignof))[0 .. src.length];
        o[] = src[];
        return o;
    }

    Sel[] path() @nogc nothrow
    {
        Sel[64] tmp;
        size_t n = 0;
        for (;;)
        {
            ws();
            if (atEnd())
                break;
            Sel sl;
            immutable c = s[p];
            if (c == '.')
            {
                p++;
                if (p < s.length && s[p] == '.')
                {
                    p++;
                    sl.recursive = true;
                    ws();
                    if (atEnd())
                    {
                        fail(p, EXP_DESC);
                        return null;
                    }
                    if (s[p] == '[')
                    {
                        if (!bracket(sl))
                            return null;
                    }
                    else if (s[p] == '*')
                    {
                        p++;
                        sl.k = SelK.wildcard;
                    }
                    else if (nameChar(s[p]))
                    {
                        sl.k = SelK.names;
                        const(char)[][1] one = [name()];
                        sl.names = dup(one[]);
                    }
                    else
                    {
                        fail(p, EXP_DESC);
                        return null;
                    }
                }
                else
                {
                    ws();
                    if (atEnd())
                    {
                        fail(p, EXP_NAME);
                        return null;
                    }
                    if (s[p] == '[')
                    {
                        // `.[0]` reads like `[0]`
                        if (!bracket(sl))
                            return null;
                    }
                    else if (s[p] == '*')
                    {
                        p++;
                        sl.k = SelK.wildcard;
                    }
                    else if (nameChar(s[p]))
                    {
                        auto nm = name();
                        // a postfix method?
                        immutable save = p;
                        ws();
                        if (p + 1 < s.length && s[p] == '(' )
                        {
                            p++;
                            ws();
                            if (p < s.length && s[p] == ')')
                            {
                                p++;
                                JFn fn;
                                if (!fnByName(nm, fn))
                                {
                                    fail(save - nm.length, EXP_NAME);
                                    return null;
                                }
                                sl.k = fn == JFn.keys ? SelK.keys : SelK.fn;
                                sl.fn = fn;
                                computed = true;
                            }
                            else
                            {
                                fail(p, EXP_NAME);
                                return null;
                            }
                        }
                        else
                        {
                            p = save;
                            sl.k = SelK.names;
                            const(char)[][1] one = [nm];
                            sl.names = dup(one[]);
                        }
                    }
                    else
                    {
                        fail(p, EXP_NAME);
                        return null;
                    }
                }
            }
            else if (c == '[')
            {
                if (!bracket(sl))
                    return null;
            }
            else if (c == '~')
            {
                p++;
                sl.k = SelK.keys;
                computed = true;
            }
            else
                break;
            if (n == tmp.length)
            {
                fail(p, EXP_AFTER);
                return null;
            }
            tmp[n++] = sl;
        }
        return dup(tmp[0 .. n]);
    }

    static bool fnByName(scope const(char)[] nm, out JFn fn) @nogc nothrow pure @safe
    {
        switch (nm)
        {
        case "length":
            fn = JFn.length;
            return true;
        case "keys":
            fn = JFn.keys;
            return true;
        case "min":
            fn = JFn.min;
            return true;
        case "max":
            fn = JFn.max;
            return true;
        case "avg":
            fn = JFn.avg;
            return true;
        case "sum":
            fn = JFn.sum;
            return true;
        case "stddev":
            fn = JFn.stddev;
            return true;
        default:
            return false;
        }
    }

    const(char)[] name() @nogc nothrow
    {
        immutable st = p;
        while (p < s.length && nameChar(s[p]))
            p++;
        return s[st .. p];
    }

    /// A quoted string at p ('...' or "..."); unescapes simple escapes.
    bool quoted(out const(char)[] o) @nogc nothrow @trusted
    {
        immutable q = s[p];
        p++;
        immutable st = p;
        bool esc;
        while (p < s.length && s[p] != q)
        {
            if (s[p] == '\\')
            {
                esc = true;
                p++;
            }
            p++;
        }
        if (p >= s.length)
            return false;
        auto raw = s[st .. p];
        p++;
        if (!esc)
        {
            o = raw;
            return true;
        }
        auto b = cast(char*) ar.alloc(raw.length + 1, 1);
        size_t n = 0;
        for (size_t k = 0; k < raw.length; k++)
        {
            if (raw[k] == '\\' && k + 1 < raw.length)
            {
                k++;
                immutable c = raw[k];
                b[n++] = c == 'n' ? '\n' : c == 't' ? '\t' : c == 'r' ? '\r' : c;
            }
            else
                b[n++] = raw[k];
        }
        o = b[0 .. n];
        return true;
    }

    /// An integer at p (optional sign). Returns false if none.
    bool integer(out long v) @nogc nothrow
    {
        immutable st = p;
        bool neg;
        if (p < s.length && (s[p] == '-' || s[p] == '+'))
        {
            neg = s[p] == '-';
            p++;
        }
        if (p >= s.length || !(s[p] >= '0' && s[p] <= '9'))
        {
            p = st;
            return false;
        }
        long acc = 0;
        while (p < s.length && s[p] >= '0' && s[p] <= '9')
        {
            if (acc < long.max / 10)
                acc = acc * 10 + (s[p] - '0');
            p++;
        }
        v = neg ? -acc : acc;
        return true;
    }

    bool bracket(ref Sel sl) @nogc nothrow
    {
        p++; // '['
        ws();
        if (atEnd())
        {
            fail(p, EXP_BRACKET);
            return false;
        }
        immutable c = s[p];
        if (c == '*')
        {
            p++;
            ws();
            if (atEnd() || s[p] != ']')
            {
                fail(p, EXP_BRACKET);
                return false;
            }
            p++;
            sl.k = SelK.wildcard;
            return true;
        }
        if (c == '?')
        {
            p++;
            ws();
            if (atEnd() || s[p] != '(')
            {
                fail(p, EXP_BRACKET);
                return false;
            }
            p++;
            auto f = orExpr();
            if (failed)
                return false;
            ws();
            if (atEnd() || s[p] != ')')
            {
                fail(p, EXP_FILTER_END);
                return false;
            }
            p++;
            ws();
            if (atEnd() || s[p] != ']')
            {
                fail(p, EXP_FILTER_END);
                return false;
            }
            p++;
            sl.k = SelK.filter;
            sl.f = f;
            return true;
        }
        if (c == '\'' || c == '"')
        {
            const(char)[][32] nm;
            size_t nn = 0;
            for (;;)
            {
                ws();
                if (atEnd() || (s[p] != '\'' && s[p] != '"'))
                {
                    fail(p, EXP_BRACKET);
                    return false;
                }
                const(char)[] v;
                if (!quoted(v))
                {
                    fail(s.length, EXP_BRACKET);
                    return false;
                }
                if (nn < nm.length)
                    nm[nn++] = v;
                ws();
                if (!atEnd() && s[p] == ',')
                {
                    p++;
                    continue;
                }
                break;
            }
            if (atEnd() || s[p] != ']')
            {
                fail(p, EXP_BRACKET);
                return false;
            }
            p++;
            sl.k = SelK.names;
            sl.names = dup(nm[0 .. nn]);
            return true;
        }
        // numbers: an index list or a slice
        long a;
        immutable hasA = integer(a);
        ws();
        if (!atEnd() && s[p] == ':')
            return slice(sl, hasA, a);
        if (!hasA)
        {
            fail(p, EXP_BRACKET);
            return false;
        }
        long[32] ix;
        size_t ni = 0;
        ix[ni++] = a;
        for (;;)
        {
            ws();
            if (atEnd())
            {
                fail(p, EXP_BRACKET);
                return false;
            }
            if (s[p] == ']')
            {
                p++;
                break;
            }
            if (s[p] == ',')
            {
                p++;
                ws();
                long v;
                if (!integer(v))
                {
                    fail(p, EXP_BRACKET);
                    return false;
                }
                if (ni < ix.length)
                    ix[ni++] = v;
                continue;
            }
            fail(p, ni == 1 ? EXP_SLICE : EXP_BRACKET);
            return false;
        }
        sl.k = SelK.indices;
        sl.idx = dup(ix[0 .. ni]);
        return true;
    }

    bool slice(ref Sel sl, bool hasA, long a) @nogc nothrow
    {
        sl.k = SelK.slice;
        sl.hasA = hasA;
        sl.a = a;
        p++; // ':'
        ws();
        long b;
        if (integer(b))
        {
            sl.hasB = true;
            sl.b = b;
        }
        ws();
        if (!atEnd() && s[p] == ':')
        {
            p++;
            ws();
            immutable st = p;
            long c;
            if (!atEnd() && s[p] != ']')
            {
                if (!integer(c) || c <= 0)
                {
                    fail(st, EXP_POS);
                    return false;
                }
                sl.step = c;
            }
        }
        ws();
        if (atEnd() || s[p] != ']')
        {
            fail(p, EXP_BRACKET);
            return false;
        }
        p++;
        return true;
    }

    // ---- filter expressions

    Expr* mk(EK k) @nogc nothrow @trusted
    {
        auto e = cast(Expr*) ar.alloc(Expr.sizeof, Expr.alignof);
        *e = Expr.init;
        e.k = k;
        return e;
    }

    Expr* orExpr() @nogc nothrow
    {
        auto a = andExpr();
        while (!failed)
        {
            ws();
            if (p + 1 < s.length && s[p] == '|' && s[p + 1] == '|')
            {
                p += 2;
                auto e = mk(EK.or);
                e.a = a;
                e.b = andExpr();
                a = e;
                continue;
            }
            break;
        }
        return a;
    }

    Expr* andExpr() @nogc nothrow
    {
        auto a = unary();
        while (!failed)
        {
            ws();
            if (p + 1 < s.length && s[p] == '&' && s[p + 1] == '&')
            {
                p += 2;
                auto e = mk(EK.and);
                e.a = a;
                e.b = unary();
                a = e;
                continue;
            }
            break;
        }
        return a;
    }

    Expr* unary() @nogc nothrow
    {
        ws();
        if (atEnd())
        {
            fail(p, EXP_FILTER_END);
            return mk(EK.lit);
        }
        if (s[p] == '!')
        {
            p++;
            auto e = mk(EK.not);
            e.a = unary();
            return e;
        }
        if (s[p] == '(')
        {
            // a parenthesized boolean (or arithmetic) expression
            immutable save = p;
            p++;
            auto inner = orExpr();
            ws();
            if (!failed && !atEnd() && s[p] == ')')
            {
                p++;
                return comparisonTail(inner);
            }
            failed = false;
            p = save;
        }
        auto lhs = sum();
        return comparisonTail(lhs);
    }

    Expr* comparisonTail(Expr* lhs) @nogc nothrow
    {
        if (failed)
            return lhs;
        ws();
        Cmp op;
        bool have = true;
        if (startsWith("=="))
        {
            op = Cmp.eq;
            p += 2;
        }
        else if (startsWith("!="))
        {
            op = Cmp.ne;
            p += 2;
        }
        else if (startsWith("<="))
        {
            op = Cmp.le;
            p += 2;
        }
        else if (startsWith(">="))
        {
            op = Cmp.ge;
            p += 2;
        }
        else if (startsWith("=~"))
        {
            op = Cmp.re;
            p += 2;
        }
        else if (startsWith("<"))
        {
            op = Cmp.lt;
            p++;
        }
        else if (startsWith(">"))
        {
            op = Cmp.gt;
            p++;
        }
        else if (word("nin"))
            op = Cmp.nin;
        else if (word("in"))
            op = Cmp.in_;
        else if (word("subsetof"))
            op = Cmp.subsetof;
        else if (word("anyof"))
            op = Cmp.anyof;
        else if (word("noneof"))
            op = Cmp.noneof;
        else if (word("size"))
            op = Cmp.size;
        else if (word("empty"))
            op = Cmp.empty;
        else
            have = false;
        if (!have)
        {
            // a lone operand: an existence (path) or truthiness test
            if (lhs.k == EK.path || lhs.k == EK.lit || lhs.k == EK.arith)
            {
                if (!atEnd() && s[p] != ')' && s[p] != '&' && s[p] != '|')
                {
                    fail(p, EXP_FILTER_OP);
                    return lhs;
                }
                auto e = mk(EK.cmp);
                e.cmp = Cmp.exists;
                e.a = lhs;
                return e;
            }
            return lhs;
        }
        auto e = mk(EK.cmp);
        e.cmp = op;
        e.a = lhs;
        e.b = sum();
        if (op == Cmp.re && !failed && e.b.k == EK.lit && e.b.lit !is null && e.b.lit.k == JK.str)
        {
            auto rx = cast(Regex*) ar.alloc(Regex.sizeof, Regex.alignof);
            *rx = compileRegex(e.b.lit.s, *ar);
            e.re = rx;
        }
        return e;
    }

    bool startsWith(string t) @nogc nothrow
    {
        return s.length - p >= t.length && s[p .. p + t.length] == t;
    }

    bool word(string t) @nogc nothrow
    {
        if (!startsWith(t))
            return false;
        immutable e = p + t.length;
        if (e < s.length && nameChar(s[e]))
            return false;
        p = e;
        return true;
    }

    Expr* sum() @nogc nothrow
    {
        auto a = term();
        while (!failed)
        {
            ws();
            if (!atEnd() && (s[p] == '+' || (s[p] == '-' && !(p + 1 < s.length && s[p + 1] >= '0'
                    && s[p + 1] <= '9' && a is null))))
            {
                immutable op = s[p];
                p++;
                auto e = mk(EK.arith);
                e.op = op;
                e.a = a;
                e.b = term();
                a = e;
                continue;
            }
            break;
        }
        return a;
    }

    Expr* term() @nogc nothrow
    {
        auto a = operand();
        while (!failed)
        {
            ws();
            if (!atEnd() && (s[p] == '*' || s[p] == '/' || s[p] == '%'))
            {
                immutable op = s[p];
                p++;
                auto e = mk(EK.arith);
                e.op = op;
                e.a = a;
                e.b = operand();
                a = e;
                continue;
            }
            break;
        }
        return a;
    }

    Expr* operand() @nogc nothrow @trusted
    {
        ws();
        if (atEnd())
        {
            fail(p, EXP_FILTER_END);
            return mk(EK.lit);
        }
        immutable c = s[p];
        if (c == '@' || c == '$')
        {
            p++;
            auto e = mk(EK.path);
            e.fromRoot = c == '$';
            immutable saveComputed = computed;
            e.sels = path();
            computed = saveComputed;
            return e;
        }
        if (c == '(')
        {
            p++;
            auto inner = sum();
            ws();
            if (atEnd() || s[p] != ')')
            {
                fail(p, EXP_FILTER_END);
                return inner;
            }
            p++;
            return inner;
        }
        // a JSON literal (or a quoted string in single quotes)
        auto e = mk(EK.lit);
        if (c == '\'')
        {
            const(char)[] v;
            if (!quoted(v))
            {
                fail(s.length, EXP_FILTER_END);
                return e;
            }
            e.lit = jstrArena(v);
            return e;
        }
        immutable st = p;
        size_t end = literalEnd(p);
        if (end == st)
        {
            fail(p, EXP_FILTER_OP);
            return e;
        }
        JErr je;
        auto v = jparse(s[st .. end], je);
        if (v is null)
        {
            fail(st, EXP_FILTER_OP);
            return e;
        }
        p = end;
        e.lit = v; // (freed with the arena's owner: see freeLits)
        litCount++;
        if (nlits < lits.length)
            lits[nlits++] = v;
        return e;
    }

    JNode*[64] lits;
    size_t nlits, litCount;

    JNode* jstrArena(const(char)[] v) @nogc nothrow
    {
        auto n = jstr(v);
        if (nlits < lits.length)
            lits[nlits++] = n;
        return n;
    }

    /// The end of a JSON literal starting at i (balanced brackets, strings).
    size_t literalEnd(size_t i) @nogc nothrow
    {
        if (i >= s.length)
            return i;
        immutable c = s[i];
        if (c == '"')
        {
            i++;
            while (i < s.length && s[i] != '"')
            {
                if (s[i] == '\\')
                    i++;
                i++;
            }
            return i < s.length ? i + 1 : i;
        }
        if (c == '[' || c == '{')
        {
            int depth = 0;
            bool inStr;
            while (i < s.length)
            {
                immutable ch = s[i];
                if (inStr)
                {
                    if (ch == '\\')
                        i++;
                    else if (ch == '"')
                        inStr = false;
                }
                else if (ch == '"')
                    inStr = true;
                else if (ch == '[' || ch == '{')
                    depth++;
                else if (ch == ']' || ch == '}')
                {
                    depth--;
                    if (depth == 0)
                        return i + 1;
                }
                i++;
            }
            return i;
        }
        // number / true / false / null
        while (i < s.length && ((s[i] >= '0' && s[i] <= '9') || s[i] == '-' || s[i] == '+'
                || s[i] == '.' || s[i] == 'e' || s[i] == 'E' || (s[i] >= 'a' && s[i] <= 'z')))
            i++;
        return i;
    }
}

/// Literal JSON values a parsed path owns (filters); freed by freePath.
struct PathLits
{
    JNode*[64] v;
    size_t n;
}

/// Parse `text` (JSONPath or legacy). On failure `e.set`. Literals owned by
/// the path go to `lits` (free with freeLits).
bool parsePath(scope const(char)[] text, ref Arena ar, out JPath jp, ref PErr e, ref PathLits lits) @nogc nothrow @trusted
{
    jp.text = text;
    const(char)[] s;
    // JSONPath iff "$" alone or "$." / "$[" — anything else is a legacy path,
    // read as "$" + path (from "." or "[") or "$." + path
    if (text.length >= 1 && text[0] == '$' && (text.length == 1 || text[1] == '.' || text[1] == '['
            || text[1] == '~'))
        s = text;
    else
    {
        jp.legacy = true;
        jp.legacySyntax = true;
        if (text == ".")
            s = "$";
        else
        {
            immutable pre = text.length && (text[0] == '.' || text[0] == '[') ? "$" : "$.";
            auto b = cast(char*) ar.alloc(text.length + 2, 1);
            b[0 .. pre.length] = pre;
            b[pre.length .. pre.length + text.length] = text[];
            s = b[0 .. pre.length + text.length];
        }
    }
    PParser ps;
    ps.s = s;
    ps.ar = &ar;
    ps.e = &e;
    ps.p = 1; // past '$'
    jp.sels = ps.path();
    lits.n = ps.nlits;
    lits.v[0 .. ps.nlits] = ps.lits[0 .. ps.nlits];
    if (!ps.failed)
    {
        ps.ws();
        if (ps.p < s.length)
            ps.fail(ps.p, EXP_AFTER);
    }
    if (ps.failed)
    {
        freeLits(lits);
        return false;
    }
    jp.computed = ps.computed;
    if (jp.computed)
        jp.legacy = false; // a computed path always answers as JSONPath
    if (jp.legacySyntax && text.length && text[0] != '.' && jp.sels.length && jp.sels[0].k == SelK.fn)
        jp.sels[0].k = SelK.names; // (a legacy `length()` on the root: no match)
    return true;
}

void freeLits(ref PathLits l) @nogc nothrow
{
    foreach (v; l.v[0 .. l.n])
        jfree(v);
    l.n = 0;
}

/// A static path: only single names / single indices, no recursion.
bool isStaticPath(ref const JPath jp) @nogc nothrow
{
    foreach (ref sl; jp.sels)
    {
        if (sl.recursive)
            return false;
        if (sl.k == SelK.names && sl.names.length == 1)
            continue;
        if (sl.k == SelK.indices && sl.idx.length == 1)
            continue;
        return false;
    }
    return true;
}

// ---------------------------------------------------------------- evaluation

/// One match: the node, and where it lives (parent + slot) for writes.
struct JRef
{
    JNode* node;
    JNode* parent; // null: the root
    size_t slot; // index in parent.items
    bool synthetic; // a computed value (owned by the result list)
}

struct JRefs
{
    JRef[] v;
    size_t n;
    Arena* ar;
    JNode*[] owned;
    size_t nOwned;

    void put(JRef r) @nogc nothrow @trusted
    {
        if (n == v.length)
            widen();
        v.ptr[n++] = r; // (n < v.length: just looked)
    }

    pragma(inline, false) private void widen() @nogc nothrow @trusted
    {
        immutable nc = v.length ? v.length * 2 : 16;
        auto nv = (cast(JRef*) ar.alloc(JRef.sizeof * nc, JRef.alignof))[0 .. nc];
        nv[0 .. n] = v[0 .. n];
        v = nv;
    }

    JNode* own(JNode* x) @nogc nothrow @trusted
    {
        if (nOwned == owned.length)
        {
            immutable nc = owned.length ? owned.length * 2 : 8;
            auto nv = (cast(JNode**) ar.alloc((JNode*).sizeof * nc, (JNode*).alignof))[0 .. nc];
            nv[0 .. nOwned] = owned[0 .. nOwned];
            owned = nv;
        }
        owned[nOwned++] = x;
        return x;
    }

    JRef[] list() @nogc nothrow
    {
        return v[0 .. n];
    }

    void free() @nogc nothrow
    {
        foreach (x; owned[0 .. nOwned])
            jfree(x);
        nOwned = 0;
        n = 0;
    }
}

private void applySel(ref const Sel sl, JRef cur, ref JRefs o, JNode* root) @nogc nothrow
{
    auto nd = cur.node;
    final switch (sl.k)
    {
    case SelK.names:
        if (nd.k == JK.obj)
            foreach (nm; sl.names)
            {
                immutable at = objFind(nd, nm);
                if (at >= 0)
                    o.put(JRef(nd.items[at], nd, at));
            }
        break;
    case SelK.wildcard:
        if (nd.k == JK.obj || nd.k == JK.arr)
            foreach (j; 0 .. nd.n)
                o.put(JRef(nd.items[j], nd, j));
        break;
    case SelK.indices:
        if (nd.k == JK.arr)
            foreach (ix; sl.idx)
            {
                long at = ix < 0 ? cast(long) nd.n + ix : ix;
                if (at < 0)
                    at = 0; // (redis:8 clamps a negative index at the front)
                if (at < nd.n)
                    o.put(JRef(nd.items[cast(size_t) at], nd, cast(size_t) at));
            }
        break;
    case SelK.slice:
        if (nd.k == JK.arr)
        {
            immutable len = cast(long) nd.n;
            long a = sl.hasA ? sl.a : 0, b = sl.hasB ? sl.b : len;
            if (a < 0)
                a += len;
            if (b < 0)
                b += len;
            if (a < 0)
                a = 0;
            if (b > len)
                b = len;
            for (long j = a; j < b; j += sl.step)
                o.put(JRef(nd.items[cast(size_t) j], nd, cast(size_t) j));
        }
        break;
    case SelK.filter:
        if (nd.k == JK.obj || nd.k == JK.arr)
            foreach (j; 0 .. nd.n)
                if (truthy(sl.f, nd.items[j], root, *o.ar))
                    o.put(JRef(nd.items[j], nd, j));
        break;
    case SelK.keys:
        if (nd.k == JK.obj)
            foreach (j; 0 .. nd.n)
                o.put(JRef(o.own(jstr(nd.keys[j])), null, 0, true));
        break;
    case SelK.fn:
        if (auto v = applyFn(sl.fn, nd))
            o.put(JRef(o.own(v), null, 0, true));
        break;
    }
}

private JNode* applyFn(JFn fn, const(JNode)* nd) @nogc nothrow
{
    import core.stdc.math : sqrt;

    final switch (fn)
    {
    case JFn.length:
        if (nd.k == JK.arr || nd.k == JK.obj)
            return jint(nd.n);
        if (nd.k == JK.str)
        {
            // characters (UTF-8 code points)
            long n = 0;
            foreach (ch; nd.s)
                if ((cast(ubyte) ch & 0xC0) != 0x80)
                    n++;
            return jint(n);
        }
        return null;
    case JFn.keys:
        return null;
    case JFn.min, JFn.max, JFn.avg, JFn.sum, JFn.stddev:
        {
            if (nd.k != JK.arr)
                return null;
            double acc = 0, mn = double.infinity, mx = -double.infinity, sq = 0;
            size_t n = 0;
            foreach (c; nd.list)
            {
                if (!c.isNum)
                    continue;
                immutable v = c.num;
                acc += v;
                sq += v * v;
                if (v < mn)
                    mn = v;
                if (v > mx)
                    mx = v;
                n++;
            }
            if (n == 0)
                return null;
            final switch (fn)
            {
            case JFn.length, JFn.keys:
                return null;
            case JFn.min:
                return jdouble(mn);
            case JFn.max:
                return jdouble(mx);
            case JFn.sum:
                return jdouble(acc);
            case JFn.avg:
                return jdouble(acc / n);
            case JFn.stddev:
                {
                    immutable mean = acc / n;
                    double var_ = 0;
                    foreach (c; nd.list)
                        if (c.isNum)
                            var_ += (c.num - mean) * (c.num - mean);
                    return jdouble(sqrt(var_ / n));
                }
            }
        }
    }
}

/// Every node under `nd` in pre-order (nd itself first).
private void preorder(JRef r, scope void delegate(JRef) @nogc nothrow f) @nogc nothrow
{
    f(r);
    auto nd = r.node;
    if (nd.k == JK.obj || nd.k == JK.arr)
        foreach (j; 0 .. nd.n)
            preorder(JRef(nd.items[j], nd, j), f);
}

/// Evaluate `sels` from `start`.
void evalSels(const(Sel)[] sels, JRef start, ref JRefs o, JNode* root) @nogc nothrow @trusted
{
    JRefs cur;
    cur.ar = o.ar;
    cur.put(start);
    foreach (k, ref sl; sels)
    {
        JRefs nxt;
        nxt.ar = o.ar;
        nxt.owned = cur.owned;
        nxt.nOwned = cur.nOwned;
        foreach (r; cur.list)
        {
            if (r.synthetic && sl.k != SelK.fn && sl.k != SelK.keys)
            {
                // a computed value has no children worth walking (except a
                // function / keys over it)
            }
            if (sl.k == SelK.fn && cur.n != 1)
                break; // (a postfix method answers only for a single value)
            if (sl.recursive)
                preorder(r, (JRef x) { applySel(sl, x, nxt, root); });
            else
                applySel(sl, r, nxt, root);
        }
        cur = nxt;
    }
    foreach (r; cur.list)
        o.put(r);
    foreach (x; cur.owned[0 .. cur.nOwned])
        o.own(x);
}

/// All matches of `jp` in the document.
void evalPath(ref const JPath jp, JNode* root, ref JRefs o) @nogc nothrow
{
    evalSels(jp.sels, JRef(root, null, 0), o, root);
}

// ---------------------------------------------------------------- filters

private struct EV
{
    bool missing = true;
    const(JNode)* v; // a node
    bool isNum;
    double num;
}

private EV evalOperand(const(Expr)* e, JNode* cur, JNode* root, ref Arena ar) @nogc nothrow
{
    EV r;
    if (e is null)
        return r;
    final switch (e.k)
    {
    case EK.lit:
        if (e.lit !is null)
        {
            r.missing = false;
            r.v = e.lit;
            if (e.lit.isNum)
            {
                r.isNum = true;
                r.num = e.lit.num;
            }
        }
        return r;
    case EK.path:
        {
            JRefs rs;
            rs.ar = &ar;
            evalSels(e.sels, JRef(e.fromRoot ? root : cur, null, 0), rs, root);
            if (rs.n)
            {
                r.missing = false;
                r.v = rs.v[0].node;
                if (r.v.isNum)
                {
                    r.isNum = true;
                    r.num = r.v.num;
                }
                else if (r.v.k == JK.str && e.sels.length && e.sels[$ - 1].k == SelK.fn)
                {
                    // (not reached: functions yield numbers)
                }
            }
            // a function over a string inside a filter: its length
            if (rs.n == 0 && e.sels.length && e.sels[$ - 1].k == SelK.fn
                    && e.sels[$ - 1].fn == JFn.length)
            {
                JRefs base;
                base.ar = &ar;
                evalSels(e.sels[0 .. $ - 1], JRef(e.fromRoot ? root : cur, null, 0), base, root);
                if (base.n && base.v[0].node.k == JK.str)
                {
                    r.missing = false;
                    r.isNum = true;
                    r.num = base.v[0].node.s.length;
                }
                base.free();
            }
            // (synthetic values stay valid: rs owns them until here)
            if (!r.missing && r.isNum)
                r.v = null;
            else if (!r.missing && rs.nOwned && rs.v[0].synthetic)
            {
                // keep a copy alive in the arena? use number/str only
                r.v = null;
                r.missing = true;
            }
            rs.free();
            return r;
        }
    case EK.arith:
        {
            auto a = evalOperand(e.a, cur, root, ar), b = evalOperand(e.b, cur, root, ar);
            if (a.missing || b.missing || !a.isNum || !b.isNum)
                return r;
            import core.stdc.math : fmod;

            double v;
            switch (e.op)
            {
            case '+':
                v = a.num + b.num;
                break;
            case '-':
                v = a.num - b.num;
                break;
            case '*':
                v = a.num * b.num;
                break;
            case '/':
                v = a.num / b.num;
                break;
            default:
                v = fmod(a.num, b.num);
                break;
            }
            r.missing = false;
            r.isNum = true;
            r.num = v;
            return r;
        }
    case EK.or, EK.and, EK.not, EK.cmp:
        r.missing = false;
        r.isNum = false;
        return r;
    }
}

private bool inArray(ref const EV x, const(JNode)* arr) @nogc nothrow
{
    if (arr is null || arr.k != JK.arr)
        return false;
    foreach (c; arr.list)
        if (evEq(x, c))
            return true;
    return false;
}

private bool evEq(ref const EV x, const(JNode)* c) @nogc nothrow
{
    if (x.missing)
        return false;
    if (x.isNum)
        return c.isNum && c.num == x.num;
    return x.v !is null && jequal(x.v, c);
}

private bool truthy(const(Expr)* e, JNode* cur, JNode* root, ref Arena ar) @nogc nothrow
{
    if (e is null)
        return false;
    switch (e.k)
    {
    case EK.or:
        return truthy(e.a, cur, root, ar) || truthy(e.b, cur, root, ar);
    case EK.and:
        return truthy(e.a, cur, root, ar) && truthy(e.b, cur, root, ar);
    case EK.not:
        return !truthy(e.a, cur, root, ar);
    case EK.cmp:
        break;
    default:
        {
            auto v = evalOperand(e, cur, root, ar);
            return !v.missing;
        }
    }
    auto a = evalOperand(e.a, cur, root, ar);
    if (e.cmp == Cmp.exists)
    {
        if (e.a.k == EK.lit)
            return !a.missing && !(a.v !is null && a.v.k == JK.boolean && !a.v.b) && !(a.v !is null && a.v.k == JK.nul);
        return !a.missing;
    }
    auto b = evalOperand(e.b, cur, root, ar);
    final switch (e.cmp)
    {
    case Cmp.exists:
        return !a.missing;
    case Cmp.eq:
        if (a.missing || b.missing)
            return false;
        if (a.isNum || b.isNum)
            return a.isNum && b.isNum && a.num == b.num;
        return jequal(a.v, b.v);
    case Cmp.ne:
        if (a.missing || b.missing)
            return true;
        if (a.isNum || b.isNum)
            return !(a.isNum && b.isNum && a.num == b.num);
        return !jequal(a.v, b.v);
    case Cmp.lt, Cmp.le, Cmp.gt, Cmp.ge:
        {
            if (a.missing || b.missing)
                return false;
            int c;
            if (a.isNum && b.isNum)
                c = a.num < b.num ? -1 : a.num > b.num ? 1 : 0;
            else if (a.v !is null && b.v !is null && a.v.k == JK.str && b.v.k == JK.str)
            {
                import core.stdc.string : memcmp;

                immutable m = a.v.s.length < b.v.s.length ? a.v.s.length : b.v.s.length;
                c = memcmp(a.v.s.ptr, b.v.s.ptr, m);
                if (c == 0)
                    c = a.v.s.length < b.v.s.length ? -1 : a.v.s.length > b.v.s.length ? 1 : 0;
            }
            else
                return false;
            final switch (e.cmp)
            {
            case Cmp.lt:
                return c < 0;
            case Cmp.le:
                return c <= 0;
            case Cmp.gt:
                return c > 0;
            case Cmp.ge:
                return c >= 0;
            case Cmp.eq, Cmp.ne, Cmp.re, Cmp.in_, Cmp.nin, Cmp.subsetof, Cmp.anyof,
                    Cmp.noneof, Cmp.size, Cmp.empty, Cmp.exists:
                return false;
            }
        }
    case Cmp.re:
        if (a.missing || a.v is null || a.v.k != JK.str || e.re is null)
            return false;
        return regexSearch(*e.re, a.v.s);
    case Cmp.in_:
        return !a.missing && inArray(a, b.v);
    case Cmp.nin:
        return a.missing || !inArray(a, b.v);
    case Cmp.subsetof, Cmp.anyof, Cmp.noneof:
        {
            if (a.missing || a.v is null || a.v.k != JK.arr)
                return e.cmp == Cmp.noneof;
            if (b.v is null || b.v.k != JK.arr)
                return false;
            size_t hits;
            foreach (c; a.v.list)
            {
                EV x;
                x.missing = false;
                x.v = c;
                if (c.isNum)
                {
                    x.isNum = true;
                    x.num = c.num;
                }
                if (inArray(x, b.v))
                    hits++;
            }
            return e.cmp == Cmp.subsetof ? hits == a.v.n : e.cmp == Cmp.anyof ? hits > 0 : hits == 0;
        }
    case Cmp.size:
        {
            if (a.missing || a.v is null || !b.isNum)
                return false;
            size_t len;
            if (a.v.k == JK.arr || a.v.k == JK.obj)
                len = a.v.n;
            else if (a.v.k == JK.str)
                len = a.v.s.length;
            else
                return false;
            return len == b.num;
        }
    case Cmp.empty:
        {
            if (a.missing || a.v is null || b.v is null || b.v.k != JK.boolean)
                return false;
            size_t len;
            if (a.v.k == JK.arr || a.v.k == JK.obj)
                len = a.v.n;
            else if (a.v.k == JK.str)
                len = a.v.s.length;
            else
                return false;
            return (len == 0) == b.v.b;
        }
    }
}
