module dreads.jregex;

// A small backtracking regular-expression engine for JSONPath's `=~` (F6).
// In-house; the syntax is the common subset the public regex docs describe:
// literals and escapes, `.`, classes `[a-z]` / `[^...]` with \d \w \s inside,
// \d \w \s \D \W \S \b \B, anchors ^ $, groups ( ) and (?: ), alternation |,
// quantifiers * + ? {n} {n,} {n,m} (greedy or lazy with a trailing ?), and the
// flags (?i) (?s) (?m) (also scoped: (?i:...)). Matching is an unanchored
// search over bytes (ASCII case folding). Patterns are compiled into a node
// list in an arena; the match walks it with an explicit backtracking budget.

import dreads.mem : Arena;

private enum RK : ubyte
{
    lit, // one byte
    any, // .
    cls, // class (256-bit set)
    bol, // ^
    eol, // $
    wordb, // \b
    nwordb, // \B
    group, // alternatives: alts
    empty,
}

private struct RNode
{
    RK k;
    char c;
    bool icase, dotall, multi, neg;
    ulong[4] set;
    RAlt[] alts; // group
    uint min = 1, max = 1; // repetition of this node
    bool lazy_;
}

private struct RAlt
{
    RNode[] seq;
}

struct Regex
{
    RAlt[] top;
    bool ok;
}

private struct RParser
{
    const(char)[] s;
    size_t p;
    Arena* ar;
    bool icase, dotall, multi;
    bool bad;

    RNode[] buf(size_t n) @nogc nothrow @trusted
    {
        return (cast(RNode*) ar.alloc(RNode.sizeof * (n ? n : 1), RNode.alignof))[0 .. n];
    }

    RAlt[] parseAlts() @nogc nothrow @trusted
    {
        RAlt[16] tmp;
        size_t na = 0;
        for (;;)
        {
            auto seq = parseSeq();
            if (bad)
                return null;
            if (na < tmp.length)
                tmp[na++] = RAlt(seq);
            if (p < s.length && s[p] == '|')
            {
                p++;
                continue;
            }
            break;
        }
        auto o = (cast(RAlt*) ar.alloc(RAlt.sizeof * na, RAlt.alignof))[0 .. na];
        o[] = tmp[0 .. na];
        return o;
    }

    RNode[] parseSeq() @nogc nothrow @trusted
    {
        RNode[64] tmp;
        size_t n = 0;
        while (p < s.length && s[p] != '|' && s[p] != ')')
        {
            RNode nd;
            if (!atom(nd))
                return null;
            if (nd.k == RK.empty)
                continue;
            quant(nd);
            if (bad)
                return null;
            if (n < tmp.length)
                tmp[n++] = nd;
            else
            {
                bad = true;
                return null;
            }
        }
        auto o = buf(n);
        o[] = tmp[0 .. n];
        return o;
    }

    static void setBit(ref ulong[4] st, uint c) @nogc nothrow pure @safe
    {
        st[c >> 6] |= 1UL << (c & 63);
    }

    static void addClass(ref ulong[4] st, char k) @nogc nothrow pure @safe
    {
        foreach (c; 0 .. 256)
        {
            bool hit;
            switch (k)
            {
            case 'd':
                hit = c >= '0' && c <= '9';
                break;
            case 'w':
                hit = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
                break;
            case 's':
                hit = c == ' ' || (c >= 9 && c <= 13);
                break;
            default:
                break;
            }
            if (hit)
                setBit(st, c);
        }
    }

    static void negate(ref ulong[4] st) @nogc nothrow pure @safe
    {
        foreach (ref w; st)
            w = ~w;
    }

    char escChar(char c) @nogc nothrow
    {
        switch (c)
        {
        case 'n':
            return '\n';
        case 't':
            return '\t';
        case 'r':
            return '\r';
        case 'f':
            return '\f';
        case 'v':
            return '\v';
        case '0':
            return '\0';
        default:
            return c;
        }
    }

    bool atom(ref RNode nd) @nogc nothrow
    {
        nd.icase = icase;
        nd.dotall = dotall;
        nd.multi = multi;
        immutable c = s[p];
        switch (c)
        {
        case '.':
            p++;
            nd.k = RK.any;
            return true;
        case '^':
            p++;
            nd.k = RK.bol;
            return true;
        case '$':
            p++;
            nd.k = RK.eol;
            return true;
        case '(':
            {
                p++;
                bool saveI = icase, saveS = dotall, saveM = multi;
                if (p + 1 < s.length && s[p] == '?')
                {
                    // flags: (?i) (?is) (?i:...) (?:...)
                    p++;
                    bool on = true;
                    while (p < s.length && s[p] != ')' && s[p] != ':')
                    {
                        switch (s[p])
                        {
                        case 'i':
                            icase = on;
                            break;
                        case 's':
                            dotall = on;
                            break;
                        case 'm':
                            multi = on;
                            break;
                        case '-':
                            on = false;
                            break;
                        case 'x', 'U', 'u':
                            break;
                        default:
                            bad = true;
                            return false;
                        }
                        p++;
                    }
                    if (p >= s.length)
                    {
                        bad = true;
                        return false;
                    }
                    if (s[p] == ')')
                    {
                        // flags for the rest of the enclosing group
                        p++;
                        nd.k = RK.empty;
                        return true;
                    }
                    p++; // ':'
                }
                auto alts = parseAlts();
                if (bad || p >= s.length || s[p] != ')')
                {
                    bad = true;
                    return false;
                }
                p++;
                icase = saveI;
                dotall = saveS;
                multi = saveM;
                nd.k = RK.group;
                nd.alts = alts;
                return true;
            }
        case '[':
            return parseClass(nd);
        case '\\':
            {
                p++;
                if (p >= s.length)
                {
                    bad = true;
                    return false;
                }
                immutable e = s[p++];
                switch (e)
                {
                case 'd', 'w', 's':
                    nd.k = RK.cls;
                    addClass(nd.set, e);
                    return true;
                case 'D', 'W', 'S':
                    nd.k = RK.cls;
                    addClass(nd.set, cast(char)(e + 32));
                    negate(nd.set);
                    return true;
                case 'b':
                    nd.k = RK.wordb;
                    return true;
                case 'B':
                    nd.k = RK.nwordb;
                    return true;
                case 'A':
                    nd.k = RK.bol;
                    nd.multi = false;
                    return true;
                case 'z':
                    nd.k = RK.eol;
                    nd.multi = false;
                    return true;
                default:
                    nd.k = RK.lit;
                    nd.c = escChar(e);
                    return true;
                }
            }
        case '*', '+', '?', '{':
            if (c == '{' && !looksQuant())
            {
                p++;
                nd.k = RK.lit;
                nd.c = c;
                return true;
            }
            bad = true;
            return false;
        default:
            p++;
            nd.k = RK.lit;
            nd.c = c;
            return true;
        }
    }

    bool looksQuant() @nogc nothrow
    {
        size_t e = p + 1;
        bool dig;
        while (e < s.length && s[e] >= '0' && s[e] <= '9')
        {
            e++;
            dig = true;
        }
        if (!dig)
            return false;
        if (e < s.length && s[e] == ',')
        {
            e++;
            while (e < s.length && s[e] >= '0' && s[e] <= '9')
                e++;
        }
        return e < s.length && s[e] == '}';
    }

    bool parseClass(ref RNode nd) @nogc nothrow
    {
        p++; // '['
        bool neg;
        if (p < s.length && s[p] == '^')
        {
            neg = true;
            p++;
        }
        nd.k = RK.cls;
        bool first = true;
        while (p < s.length && (s[p] != ']' || first))
        {
            first = false;
            uint lo;
            if (s[p] == '\\' && p + 1 < s.length)
            {
                immutable e = s[p + 1];
                p += 2;
                if (e == 'd' || e == 'w' || e == 's')
                {
                    addClass(nd.set, e);
                    continue;
                }
                if (e == 'D' || e == 'W' || e == 'S')
                {
                    ulong[4] t;
                    addClass(t, cast(char)(e + 32));
                    negate(t);
                    foreach (k; 0 .. 4)
                        nd.set[k] |= t[k];
                    continue;
                }
                lo = cast(ubyte) escChar(e);
            }
            else
                lo = cast(ubyte) s[p++];
            uint hi = lo;
            if (p + 1 < s.length && s[p] == '-' && s[p + 1] != ']')
            {
                p++;
                if (s[p] == '\\' && p + 1 < s.length)
                {
                    hi = cast(ubyte) escChar(s[p + 1]);
                    p += 2;
                }
                else
                    hi = cast(ubyte) s[p++];
            }
            if (hi < lo)
            {
                bad = true;
                return false;
            }
            foreach (x; lo .. hi + 1)
                setBit(nd.set, x);
        }
        if (p >= s.length)
        {
            bad = true;
            return false;
        }
        p++; // ']'
        if (icase)
            foreach (x; 0 .. 26)
            {
                immutable up = 'A' + x, lw = 'a' + x;
                if ((nd.set[up >> 6] >> (up & 63)) & 1)
                    setBit(nd.set, lw);
                if ((nd.set[lw >> 6] >> (lw & 63)) & 1)
                    setBit(nd.set, up);
            }
        if (neg)
            negate(nd.set);
        return true;
    }

    void quant(ref RNode nd) @nogc nothrow
    {
        if (p >= s.length)
            return;
        immutable c = s[p];
        if (c == '*')
        {
            nd.min = 0;
            nd.max = uint.max;
            p++;
        }
        else if (c == '+')
        {
            nd.min = 1;
            nd.max = uint.max;
            p++;
        }
        else if (c == '?')
        {
            nd.min = 0;
            nd.max = 1;
            p++;
        }
        else if (c == '{' && looksQuant())
        {
            p++;
            uint a = 0;
            while (s[p] >= '0' && s[p] <= '9')
                a = a * 10 + (s[p++] - '0');
            uint b = a;
            if (s[p] == ',')
            {
                p++;
                if (s[p] == '}')
                    b = uint.max;
                else
                {
                    b = 0;
                    while (s[p] >= '0' && s[p] <= '9')
                        b = b * 10 + (s[p++] - '0');
                }
            }
            p++; // '}'
            if (b < a)
            {
                bad = true;
                return;
            }
            nd.min = a;
            nd.max = b;
        }
        else
            return;
        if (nd.k == RK.bol || nd.k == RK.eol || nd.k == RK.wordb || nd.k == RK.nwordb)
        {
            // a repeated assertion: harmless
        }
        if (p < s.length && s[p] == '?')
        {
            nd.lazy_ = true;
            p++;
        }
        if (p < s.length && (s[p] == '*' || s[p] == '+' || (s[p] == '?' && false)))
            bad = true; // a nested quantifier
    }
}

/// Compile `pat` (arena-allocated). Regex.ok false on a syntax error.
Regex compileRegex(scope const(char)[] pat, ref Arena ar) @nogc nothrow
{
    RParser rp;
    rp.s = pat;
    rp.ar = &ar;
    Regex r;
    r.top = rp.parseAlts();
    r.ok = !rp.bad && rp.p == pat.length;
    return r;
}

private struct RMatch
{
    const(char)[] t;
    long budget;

    static bool isWord(char c) @nogc nothrow pure @safe
    {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
    }

    static char fold(char c) @nogc nothrow pure @safe
    {
        return c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c;
    }

    /// Does node `nd` (one repetition) match at i? Returns the end or -1.
    long one(ref const RNode nd, size_t i, scope bool delegate(size_t) @nogc nothrow k) @nogc nothrow
    {
        final switch (nd.k)
        {
        case RK.lit:
            if (i < t.length && (t[i] == nd.c || (nd.icase && fold(t[i]) == fold(nd.c))))
                return i + 1;
            return -1;
        case RK.any:
            if (i < t.length && (nd.dotall || t[i] != '\n'))
                return i + 1;
            return -1;
        case RK.cls:
            if (i < t.length)
            {
                immutable c = cast(ubyte) t[i];
                bool hit = ((nd.set[c >> 6] >> (c & 63)) & 1) != 0;
                if (!hit && nd.icase)
                {
                    immutable f = cast(ubyte) fold(t[i]);
                    immutable u = cast(ubyte)(t[i] >= 'a' && t[i] <= 'z' ? t[i] - 32 : t[i]);
                    hit = ((nd.set[f >> 6] >> (f & 63)) & 1) != 0 || ((nd.set[u >> 6] >> (u & 63)) & 1) != 0;
                }
                if (hit)
                    return i + 1;
            }
            return -1;
        case RK.bol:
            return i == 0 || (nd.multi && t[i - 1] == '\n') ? i : -1;
        case RK.eol:
            return i == t.length || (nd.multi && t[i] == '\n') ? i : -1;
        case RK.wordb, RK.nwordb:
            {
                immutable a = i > 0 && isWord(t[i - 1]);
                immutable b = i < t.length && isWord(t[i]);
                immutable at = a != b;
                return (nd.k == RK.wordb) == at ? i : -1;
            }
        case RK.group, RK.empty:
            return -1; // (handled by seq)
        }
    }

    /// Match seq[j..] at i, then continuation k.
    bool seq(const(RNode)[] sq, size_t j, size_t i, scope bool delegate(size_t) @nogc nothrow k) @nogc nothrow
    {
        if (--budget < 0)
            return false;
        if (j == sq.length)
            return k(i);
        return rep(sq, j, i, 0, k);
    }

    /// Repetition `count` of sq[j] done, at position i.
    bool rep(const(RNode)[] sq, size_t j, size_t i, uint count, scope bool delegate(size_t) @nogc nothrow k) @nogc nothrow
    {
        if (--budget < 0)
            return false;
        auto nd = &sq[j];
        bool more(size_t ni)
        {
            if (ni == i && count >= nd.min)
                return false; // an empty repetition: no progress
            return rep(sq, j, ni, count + 1, k);
        }

        bool next()
        {
            return seq(sq, j + 1, i, k);
        }

        bool tryOne()
        {
            if (count >= nd.max)
                return false;
            if (nd.k == RK.group)
            {
                foreach (ref alt; nd.alts)
                    if (seq(alt.seq, 0, i, &more))
                        return true;
                return false;
            }
            immutable e = one(*nd, i, k);
            return e >= 0 && more(cast(size_t) e);
        }

        if (count < nd.min)
            return tryOne();
        if (nd.lazy_)
            return next() || tryOne();
        return tryOne() || next();
    }
}

/// Unanchored search: does `re` match somewhere in `t`?
bool regexSearch(ref const Regex re, scope const(char)[] t) @nogc nothrow
{
    if (!re.ok)
        return false;
    RMatch m;
    m.t = t;
    m.budget = 2_000_000;
    bool done(size_t)
    {
        return true;
    }

    foreach (st; 0 .. t.length + 1)
        foreach (ref alt; re.top)
            if (m.seq(alt.seq, 0, st, &done))
                return true;
    return false;
}
