/// A word of a command, whatever its case, as two numbers: telling apart ten options costs ten comparisons of
/// numbers and not of letters.
module dreads.words;

@safe @nogc nothrow pure:

struct Word
{
    ulong a, b; /// the first eight letters; the others and the length
}

/// Words of up to 15 letters; a longer one is like no word of letters. Only for words made of letters alone:
/// case is taken away by dropping the bit 0x20, that puts other signs in the place of others.
pragma(inline, true)
Word wordOf(scope const(char)[] s) @trusted
{
    enum FOLD = 0xDFDF_DFDF_DFDF_DFDFUL;
    immutable n = s.length;
    auto p = s.ptr;
    if (n < 8)
        return Word(few(p, n) & FOLD, cast(ulong) n << 56);
    if (n > 15)
        return Word(0, 0);
    ulong a = void;
    () @trusted { import core.stdc.string : memcpy; memcpy(&a, p, 8); }();
    return Word(a & FOLD, few(p + 8, n - 8) & FOLD | cast(ulong) n << 56);
}

/// Up to seven bytes from `p`, the first the lowest.
pragma(inline, true)
private ulong few(scope const(char)* p, size_t n) @system
{
    import core.stdc.string : memcpy;

    if (n >= 4)
    {
        uint lo = void, hi = void;
        memcpy(&lo, p, 4);
        memcpy(&hi, p + n - 4, 4);
        return lo | cast(ulong) hi << 8 * (n - 4);
    }
    if (n == 0)
        return 0;
    // 1: the same byte three times; 2: the second twice; 3: each once
    return p[0] | cast(ulong) p[n >> 1] << 8 * (n >> 1) | cast(ulong) p[n - 1] << 8 * (n - 1);
}

private Word made(string s)
{
    Word w;
    foreach (i, c; s)
    {
        assert(c >= 'A' && c <= 'Z', "only words of letters");
        (i < 8 ? w.a : w.b) |= cast(ulong) c << 8 * (i % 8);
    }
    assert(s.length > 0 && s.length < 16);
    w.b |= cast(ulong) s.length << 56;
    return w;
}

/// Whether it is `s` (in capitals).
pragma(inline, true)
bool is_(string s)(const Word w)
{
    enum k = made(s);
    static if (s.length < 8)
        return w.a == k.a && w.b == k.b;
    else
        return w.b == k.b && w.a == k.a;
}

@safe unittest
{
    static immutable string[] words = ["M", "KM", "EX", "PX", "FNX", "ANY", "EXAT", "BYBOX", "STORE", "FIELDS",
        "PERSIST", "BYRADIUS", "WITHHASH", "WITHCOORD", "STOREDIST", "FROMLONLAT", "FROMMEMBER", "ABCDEFGHIJKLMNO"];
    size_t same;
    static foreach (k; words)
        foreach (w; words)
        {
            char[16] low = 0;
            foreach (i, c; w)
                low[i] = i % 2 ? c : cast(char)(c + 32);
            assert(is_!k(wordOf(w)) == (w == k));
            assert(is_!k(wordOf(low[0 .. w.length])) == (w == k));
            same += w == k;
            // one byte off, at each place and by each value: never the word
            foreach (i; 0 .. w.length)
                foreach (v; 0 .. 256)
                {
                    char[16] x = low;
                    x[i] = cast(char) v;
                    immutable letter = v == w[i] || v == w[i] + 32;
                    assert(!(w == k) || is_!k(wordOf(x[0 .. w.length])) == letter);
                }
            assert(!is_!k(wordOf(low[0 .. w.length + 1 > 15 ? 15 : w.length + 1])) || w.length == 15 && w == k);
        }
    assert(same == words.length);
    assert(!is_!"M"(wordOf("")) && !is_!"EX"(wordOf("this is longer than any word")));
}
