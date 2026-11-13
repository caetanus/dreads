module dreads.stem.norwegian;

// The Norwegian Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/norwegian/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// This is the algorithm as it stood before Snowball 3.0.0 (the form redis:8
// ships): vowels without ê/ò/ó/ô, `ers` deleted unconditionally, r always a valid
// s-ending, and no apostrophe handling.

size_t stemNorwegian(dchar[] b, size_t n) @nogc nothrow @safe
{
    const p1 = markR1(b[0 .. n]);
    n = mainSuffix(b, n, p1);
    n = consonantPair(b, n, p1);
    n = otherSuffix(b, n, p1);
    return n;
}

private:

bool isVowel(dchar c) @nogc nothrow pure @safe
{
    switch (c)
    {
    case 'a', 'e', 'i', 'o', 'u', 'y', 'æ', 'å', 'ø':
        return true;
    default:
        return false;
    }
}

/// Valid s-ending: one of bcdfghjlmnoprtvyz, or k not after a vowel.
bool isSEnding(const(dchar)[] w, size_t e) @nogc nothrow pure @safe
{
    if (e == 0)
        return false;
    switch (w[e - 1])
    {
    case 'b', 'c', 'd', 'f', 'g', 'h', 'j', 'l', 'm', 'n', 'o', 'p', 'r',
         't', 'v', 'y', 'z':
        return true;
    case 'k':
        return e >= 2 && !isVowel(w[e - 2]);
    default:
        return false;
    }
}

/// R1: after the first non-vowel that follows a vowel, but with at least
/// 3 letters before it.
size_t markR1(const(dchar)[] w) @nogc nothrow pure @safe
{
    if (w.length < 3)
        return w.length;
    size_t i = 0;
    while (i < w.length && !isVowel(w[i]))
        i++;
    while (i < w.length && isVowel(w[i]))
        i++;
    if (i >= w.length)
        return w.length;
    const p1 = i + 1;
    return p1 < 3 ? 3 : p1;
}

bool endsWith(const(dchar)[] w, size_t n, dstring s) @nogc nothrow pure @safe
{
    return n >= s.length && w[n - s.length .. n] == s;
}

/// The longest of `list` that ends `w[0 .. n]` and lies in R1 (start ≥ p1).
dstring longestInR1(const(dchar)[] w, size_t n, size_t p1,
    const dstring[] list) @nogc nothrow pure @safe
{
    dstring best;
    foreach (s; list)
        if (s.length > best.length && endsWith(w, n, s) && n - s.length >= p1)
            best = s;
    return best;
}

static immutable dstring[] step1Suffixes = [
    "a", "e", "ede", "ande", "ende", "ane", "ene", "hetene", "en", "heten",
    "ar", "er", "heter", "as", "es", "edes", "endes", "enes", "hetenes",
    "ens", "hetens", "ers", "ets", "et", "het", "ast",
    "s",           // (deleted only after a valid s-ending)
    "erte", "ert", // (replaced by er)
];

/// Step 1: main noun/adjective/verb endings.
size_t mainSuffix(dchar[] b, size_t n, size_t p1) @nogc nothrow @safe
{
    const s = longestInR1(b, n, p1, step1Suffixes);
    if (s.length == 0)
        return n;
    const e = n - s.length;
    if (s == "s")
        return isSEnding(b, e) ? e : n;
    if (s == "erte" || s == "ert")
    {
        b[e] = 'e';
        b[e + 1] = 'r';
        return e + 2;
    }
    return e;
}

/// Step 2: dt/vt in R1 → drop the t.
size_t consonantPair(dchar[] b, size_t n, size_t p1) @nogc nothrow @safe
{
    static immutable dstring[] pairs = ["dt", "vt"];
    return longestInR1(b, n, p1, pairs).length ? n - 1 : n;
}

/// Step 3: derivational endings in R1.
size_t otherSuffix(dchar[] b, size_t n, size_t p1) @nogc nothrow @safe
{
    static immutable dstring[] list = [
        "leg", "eleg", "ig", "eig", "lig", "elig", "els", "lov", "elov",
        "slov", "hetslov",
    ];
    return n - longestInR1(b, n, p1, list).length;
}
