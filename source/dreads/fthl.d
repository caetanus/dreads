module dreads.fthl;

// FT.SEARCH HIGHLIGHT / SUMMARIZE (F2b): a field's text with the query's
// matching tokens wrapped in tags, and fragments of it around them.
// Clean-room, from the redis.io docs and redis:8 on the wire (black box):
//
// - a token matches when the query holds it (lowercased), its stem as
//   `+stem`, or a prefix pattern it starts with; the text keeps its own bytes
//   and case, only matching tokens get wrapped;
// - a fragment around one match spans up to T = 3·⌊LEN/2⌋ − 1 tokens of
//   context, ⌊T/2⌋ before and ⌈T/2⌉ after — never the field's first or last
//   token as context (redis:8 does not reach them) — each fragment followed
//   by the separator; matches close together share a fragment; a field
//   without matches keeps its first tokens, up to the last one.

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
        size_t from, size_t to, bool hl, scope const(char)[] open, scope const(char)[] close) @nogc nothrow
{
    // tokens [from, to] inclusive, with the text between them as it is
    foreach (k; from .. to + 1)
    {
        if (k > from)
            b.append(text[sp[k - 1].e .. sp[k].s]);
        if (hl && hit[k])
        {
            b.append(open);
            b.append(text[sp[k].s .. sp[k].e]);
            b.append(close);
        }
        else
            b.append(text[sp[k].s .. sp[k].e]);
    }
    // the punctuation stuck to the last token goes with it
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
    size_t nm = 0;
    foreach (k, ref t; sp)
    {
        hit[k] = matches(text[t.s .. t.e], q);
        if (hit[k])
            nm++;
    }
    immutable long even = len & ~1L;
    immutable long total = even >= 2 ? 3 * even / 2 - 1 : 0;
    ByteBuffer b;
    scope (exit)
        b.release();
    if (nm == 0 && hl)
        return ar.dupString(text); // (SUMMARIZE with HIGHLIGHT: a field without matches stays whole)
    if (nm == 0)
    {
        // no match: the text, without a last word that ends it
        if (sp[n - 1].e < text.length)
            return ar.dupString(text);
        if (n < 2)
            return "";
        emitRange(b, text, sp, hit, 0, n - 2, false, open, close);
        return ar.dupString(cast(const(char)[]) b.data);
    }
    // every fragment first (bounds, and its count of matches), then the
    // best FRAGS of them, in text order
    struct Frag
    {
        size_t from, to, matches;
    }

    auto fr = ar.allocArray!Frag(n + 1);
    size_t nf = 0;
    long prev = -1;
    // (redis:8 never reaches a token at the very start or the very end of
    // the text as context)
    immutable long lo = sp[0].s == 0 ? 1 : 0;
    immutable long hi = cast(long) n - 1 - (sp[n - 1].e == text.length ? 1 : 0);
    size_t k = 0;
    while (k < n)
    {
        if (!hit[k])
        {
            k++;
            continue;
        }
        // the fragment's matches: one at most 8 tokens on joins it; every
        // 2 tokens between them cost 3 of the context
        size_t first = k, last = k, cnt = 1;
        long next = -1, gaps = 0;
        for (size_t j = k + 1; j < n; j++)
        {
            if (!hit[j])
                continue;
            if (j - last - 1 > 8)
            {
                next = cast(long) j;
                break;
            }
            gaps += cast(long)(j - last - 1);
            last = j;
            cnt++;
        }
        long ctx = total - 3 * ((gaps + 1) / 2);
        if (ctx < 0)
            ctx = 0;
        long before = ctx / 2, after = ctx - ctx / 2;
        if (before > cast(long) first - lo)
            before = cast(long) first - lo;
        if (prev >= 0 && before > cast(long) first - prev - 1)
            before = cast(long) first - prev - 1; // (not past the previous match)
        if (before < 0)
            before = 0;
        if (after > hi - cast(long) last)
            after = hi - cast(long) last;
        if (next >= 0 && after > next - cast(long) last - 1)
            after = next - cast(long) last - 1; // (nor up to the next one)
        if (after < 0)
            after = 0;
        prev = cast(long) last;
        fr[nf++] = Frag(first - cast(size_t) before, last + cast(size_t) after, cnt);
        k = last + 1;
    }
    auto chosen = ar.allocArray!bool(nf + 1)[0 .. nf];
    foreach (ref c; chosen)
        c = false;
    foreach (_; 0 .. frags < cast(long) nf ? cast(size_t) frags : nf)
    {
        ptrdiff_t best = -1;
        foreach (j; 0 .. nf)
            if (!chosen[j] && (best < 0 || fr[j].matches > fr[best].matches))
                best = j;
        chosen[best] = true;
    }
    foreach (j; 0 .. nf)
        if (chosen[j])
        {
            emitRange(b, text, sp, hit, fr[j].from, fr[j].to, hl, open, close);
            b.append(sep);
        }
    return ar.dupString(cast(const(char)[]) b.data);
}
