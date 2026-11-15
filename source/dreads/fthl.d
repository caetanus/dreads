module dreads.fthl;

// FT.SEARCH HIGHLIGHT / SUMMARIZE (F2b): a field's text with the query's
// matching tokens wrapped in tags, and fragments of it around them.
// Clean-room, from the redis.io docs and redis:8 on the wire (black box):
//
// - a token matches when the query holds it (lowercased), its stem as
//   `+stem`, or a prefix pattern it starts with; the text keeps its own bytes
//   and case, only matching tokens get wrapped;
// - SUMMARIZE: matches at most 7 tokens apart (stopwords not counted) share
//   a fragment. Its context is a byte budget: with g the non-stopword tokens
//   between its matches and E = (LEN − g) rounded down to even, 3E − 1 bytes
//   before its first match and 3E after its last (none when E < 2). The
//   window snaps to separators: it starts after the first separator at or
//   past (first match − before − 1) and ends with the last token whose
//   following separator is at or before (last match's end + after) — so the
//   field's first and last tokens are never context — ending at a token; a
//   fragment ending at its match keeps the byte after it (when LEN > g). The
//   FRAGS fragments with the most distinct matched tokens (lowercase; ties:
//   the earlier) are kept, in text order, each followed by the separator; a
//   kept fragment stops short of its kept neighbours' matches. A field
//   without matches is its text up to a budget of 6·LEN·FRAGS + 5 bytes (to
//   the last token ending within it, with what follows up to the next token,
//   at most one byte past the budget, trailing blanks dropped), never the
//   field's last token unless punctuation follows it.

import core.stdc.string : memcpy;
import dreads.mem : Arena, ByteBuffer;
import dreads.fttext : isTextSep, lowerUtf8;
import dreads.ftstem : stemFor;

/// What the query matches, flattened: whole terms (`word`, `+stem`) and
/// prefix patterns.
struct HlTerms
{
    import dreads.ftstem : Lang;

    const(char)[][] terms;
    const(char)[][] prefixes;
    Lang lang; // the stems' language
    // the index's stopwords (SUMMARIZE does not count them between matches)
    const(char)[][] stopwords;
    bool customStop;
}

private struct Span
{
    size_t s, e; // [s, e) in the text
}

/// The tokens of `text` with their byte spans (escapes stay inside a token).
private Span[] tokens(scope const(char)[] text, ref Arena ar) @nogc nothrow @trusted
{
    size_t n = 0;
    {
        size_t i = 0;
        while (i < text.length)
        {
            while (i < text.length && isTextSep(text[i]))
                i++;
            if (i >= text.length)
                break;
            while (i < text.length && !isTextSep(text[i]))
                i += text[i] == '\\' && i + 1 < text.length ? 2 : 1;
            n++;
        }
    }
    auto sp = ar.allocArray!Span(n + 1)[0 .. n];
    size_t i = 0, k = 0;
    while (i < text.length && k < n)
    {
        while (i < text.length && isTextSep(text[i]))
            i++;
        immutable s = i;
        while (i < text.length && !isTextSep(text[i]))
            i += text[i] == '\\' && i + 1 < text.length ? 2 : 1;
        sp[k++] = Span(s, i > text.length ? text.length : i);
    }
    return sp;
}

/// Whether the token (as written) matches the query.
private bool matches(scope const(char)[] tok, ref const HlTerms q) @nogc nothrow @trusted
{
    char[512] lb = void;
    if (tok.length * 2 + 8 > lb.length)
        return false;
    // (an escaped token compares without its backslashes)
    char[256] ub = void;
    size_t un = 0;
    foreach (k, ch; tok)
    {
        if (ch == '\\' && k + 1 < tok.length && (k == 0 || tok[k - 1] != '\\'))
            continue;
        if (un < ub.length)
            ub[un++] = ch;
    }
    auto lw = lowerUtf8(ub[0 .. un], lb[]);
    foreach (t; q.terms)
        if (t == lw)
            return true;
    // (the terms the token was indexed under: itself, and `+stem` when the
    // stem differs — from 4 bytes up, as the indexer does)
    char[300] sb = void;
    if (lw.length >= 4 && lw.length + 5 < sb.length)
    {
        auto st = stemFor(q.lang, lw, sb[1 .. $]);
        if (st != lw)
        {
            sb[0] = '+';
            auto pst = sb[0 .. st.length + 1];
            foreach (t; q.terms)
                if (t == pst)
                    return true;
        }
    }
    foreach (p; q.prefixes)
        if (lw.length >= p.length && lw[0 .. p.length] == p)
            return true;
    return false;
}

/// `text[from .. to]` with every matching token wrapped (when `hl`).
private void emitRange(ref ByteBuffer b, scope const(char)[] text, const(Span)[] sp, const(bool)[] hit,
        size_t from, size_t to, bool hl, scope const(char)[] open, scope const(char)[] close,
        bool stick = true, size_t hlFrom = 0, size_t hlTo = size_t.max) @nogc nothrow
{
    // tokens [from, to] inclusive, with the text between them as it is;
    // matches in [hlFrom, hlTo] get the tags
    foreach (k; from .. to + 1)
    {
        if (k > from)
            b.append(text[sp[k - 1].e .. sp[k].s]);
        if (hl && hit[k] && k >= hlFrom && k <= hlTo)
        {
            b.append(open);
            b.append(text[sp[k].s .. sp[k].e]);
            b.append(close);
        }
        else
            b.append(text[sp[k].s .. sp[k].e]);
    }
    // the punctuation stuck to the last token goes with it (not in a
    // fragment: that ends at its last token)
    if (!stick)
        return;
    size_t e = sp[to].e;
    while (e < text.length && isTextSep(text[e]) && text[e] != ' ' && text[e] != '\t')
        e++;
    if (e < text.length)
        b.append(text[sp[to].e .. e]); // (not the text's own closing punctuation)
}

/// HIGHLIGHT alone: the whole text, matching tokens wrapped.
const(char)[] highlightText(scope const(char)[] text, ref const HlTerms q, scope const(char)[] open,
        scope const(char)[] close, ref Arena ar) @nogc nothrow @trusted
{
    auto sp = tokens(text, ar);
    ByteBuffer b;
    scope (exit)
        b.release();
    size_t at = 0;
    foreach (ref t; sp)
    {
        b.append(text[at .. t.s]);
        if (matches(text[t.s .. t.e], q))
        {
            b.append(open);
            b.append(text[t.s .. t.e]);
            b.append(close);
        }
        else
            b.append(text[t.s .. t.e]);
        at = t.e;
    }
    b.append(text[at .. $]);
    return ar.dupString(cast(const(char)[]) b.data);
}

private bool isStop(scope const(char)[] tok, ref const HlTerms q) @nogc nothrow @trusted
{
    import dreads.fttext : isDefaultStopword;

    char[128] lb = void;
    if (tok.length * 2 > lb.length)
        return false;
    auto lw = lowerUtf8(tok, lb[]);
    if (!q.customStop)
        return isDefaultStopword(lw);
    foreach (w; q.stopwords)
        if (w == lw)
            return true;
    return false;
}

/// SUMMARIZE (and HIGHLIGHT inside the fragments when `hl`).
const(char)[] summarizeText(scope const(char)[] text, ref const HlTerms q, long frags, long len,
        scope const(char)[] sep, bool hl, scope const(char)[] open, scope const(char)[] close,
        ref Arena ar) @nogc nothrow @trusted
{
    auto sp = tokens(text, ar);
    immutable n = sp.length;
    if (n == 0)
        return "";
    auto hit = ar.allocArray!bool(n + 1)[0 .. n];
    auto stop = ar.allocArray!bool(n + 1)[0 .. n];
    size_t nm = 0;
    foreach (k, ref t; sp)
    {
        hit[k] = matches(text[t.s .. t.e], q);
        stop[k] = !hit[k] && isStop(text[t.s .. t.e], q);
        if (hit[k])
            nm++;
    }
    ByteBuffer b;
    scope (exit)
        b.release();
    if (nm == 0 && hl)
        return ar.dupString(text); // (SUMMARIZE with HIGHLIGHT: a field without matches stays whole)
    if (nm == 0)
        return ar.dupString(text[0 .. noMatchLen(text, sp, len, frags)]);
    // the fragments: [from, to] tokens, their first / last match, the
    // non-stopword tokens between their matches, their distinct matches
    struct Frag
    {
        size_t from, to, first, last;
        long gaps;
        size_t distinct;
    }

    auto fr = ar.allocArray!Frag(nm + 1);
    size_t nf = 0;
    size_t k = 0;
    while (k < n)
    {
        if (!hit[k])
        {
            k++;
            continue;
        }
        size_t first = k, last = k;
        long gaps = 0;
        for (size_t j = k + 1; j < n; j++)
        {
            if (!hit[j])
                continue;
            long between = 0;
            foreach (t; last + 1 .. j)
                if (!stop[t])
                    between++;
            if (between > 7)
                break;
            gaps += between;
            last = j;
        }
        immutable long e = (len - gaps) & ~1L;
        immutable long bb = e >= 2 ? 3 * e - 1 : 0, ab = e >= 2 ? 3 * e : 0;
        // start: the first token past the first separator at or after
        // (first.s - bb - 1)
        size_t from = first;
        {
            immutable long ws = cast(long) sp[first].s - bb - 1;
            immutable size_t w = ws < 0 ? 0 : cast(size_t) ws;
            while (from > 0 && sp[from - 1].s > w)
                from--;
        }
        // end: the tokens whose following separator is at or before we
        size_t to = last;
        {
            immutable long we = cast(long) sp[last].e + ab;
            immutable size_t w = we >= cast(long) text.length ? text.length - 1 : cast(size_t) we;
            while (to + 1 < n && sp[to + 1].e <= w && sp[to + 1].e < text.length)
                to++;
        }
        // its distinct matched tokens (lowercase)
        size_t distinct = 0;
        {
            char[128] la = void, lc = void;
            foreach (x; first .. last + 1)
            {
                if (!hit[x])
                    continue;
                auto tx = text[sp[x].s .. sp[x].e];
                bool seen = false;
                if (tx.length * 2 <= la.length)
                {
                    auto lx = lowerUtf8(tx, la[]);
                    foreach (y; first .. x)
                        if (hit[y])
                        {
                            auto ty = text[sp[y].s .. sp[y].e];
                            if (ty.length * 2 <= lc.length && lowerUtf8(ty, lc[]) == lx)
                            {
                                seen = true;
                                break;
                            }
                        }
                }
                if (!seen)
                    distinct++;
            }
        }
        fr[nf++] = Frag(from, to, first, last, gaps, distinct);
        k = last + 1;
    }
    // the FRAGS best (most distinct matches; ties: the earlier)
    auto chosen = ar.allocArray!bool(nf + 1)[0 .. nf];
    foreach (ref c; chosen)
        c = false;
    foreach (_; 0 .. frags < cast(long) nf ? cast(size_t) frags : nf)
    {
        ptrdiff_t best = -1;
        foreach (j; 0 .. nf)
            if (!chosen[j] && (best < 0 || fr[j].distinct > fr[best].distinct))
                best = j;
        chosen[best] = true;
    }
    // kept fragments stop short of their kept neighbours' matches
    ptrdiff_t prevK = -1;
    foreach (j; 0 .. nf)
    {
        if (!chosen[j])
            continue;
        if (prevK >= 0)
        {
            if (fr[j].from <= fr[prevK].last)
                fr[j].from = fr[prevK].last + 1;
            if (fr[prevK].to >= fr[j].first)
                fr[prevK].to = fr[j].first - 1;
        }
        prevK = j;
    }
    foreach (j; 0 .. nf)
        if (chosen[j])
        {
            // (only the fragment's own matches get the tags: a match it
            // reaches as context does not)
            emitRange(b, text, sp, hit, fr[j].from, fr[j].to, hl, open, close, false, fr[j].first,
                    fr[j].last);
            // a fragment ending at its match keeps the byte that follows it
            if (fr[j].to == fr[j].last && len - fr[j].gaps >= 1 && sp[fr[j].to].e < text.length)
                b.append(text[sp[fr[j].to].e .. sp[fr[j].to].e + 1]);
            b.append(sep);
        }
    return ar.dupString(cast(const(char)[]) b.data);
}

/// SUMMARIZE of a field without matches: the length of its text kept (up to
/// a byte budget).
private size_t noMatchLen(scope const(char)[] text, const(Span)[] sp, long len, long frags) @nogc nothrow
{
    immutable n = sp.length;
    immutable long budget = 6 * len * frags + 5;
    // the last token ending within the budget; the field's last token only
    // when punctuation follows it
    ptrdiff_t t = -1;
    foreach (k; 0 .. n)
    {
        if (cast(long) sp[k].e > budget)
            break;
        if (k == n - 1 && sp[k].e == text.length)
            break;
        t = k;
    }
    if (t < 0)
        return n == 1 && sp[0].s > 1 ? sp[0].s : 1;
    if (t + 1 >= n)
        return text.length;
    long end = cast(long) sp[t + 1].s - 1;
    if (end > budget + 1)
        end = budget + 1;
    if (end < 1)
        end = 1;
    size_t e2 = cast(size_t) end;
    while (e2 > 1 && (text[e2 - 1] == ' ' || text[e2 - 1] == '\t'))
        e2--;
    return e2;
}
