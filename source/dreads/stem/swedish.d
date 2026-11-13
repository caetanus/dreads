module dreads.stem.swedish;

// The Swedish Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/swedish/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// This is the algorithm as it stood before Snowball 3.0.0 (the form redis:8
// ships): no et/ets removal, and only `löst` → `lös` in step 3.

size_t stemSwedish(dchar[] b, size_t n) @nogc nothrow @safe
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
    case 'a', 'e', 'i', 'o', 'u', 'y', 'ä', 'å', 'ö':
        return true;
    default:
        return false;
    }
}

bool isSEnding(dchar c) @nogc nothrow pure @safe
{
    switch (c)
    {
    case 'b', 'c', 'd', 'f', 'g', 'h', 'j', 'k', 'l', 'm', 'n', 'o', 'p',
         'r', 't', 'v', 'y':
        return true;
    default:
        return false;
    }
}

/// R1 as in German: after the first non-vowel that follows a vowel, but
/// with at least 3 letters before it.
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
    size_t p1 = i + 1;
    if (p1 < 3)
        p1 = 3;
    return p1;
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

static immutable dstring[] step1Delete = [
    "a", "arna", "erna", "heterna", "orna", "ad", "e", "ade", "ande", "arne",
    "are", "aste", "en", "anden", "aren", "heten", "ern", "ar", "er", "heter",
    "or", "as", "arnas", "ernas", "ornas", "es", "ades", "andes", "ens",
    "arens", "hetens", "erns", "at", "andet", "het", "ast",
    "s", // (deleted only after a valid s-ending)
];

/// Step 1: main noun/adjective/verb endings.
size_t mainSuffix(dchar[] b, size_t n, size_t p1) @nogc nothrow @safe
{
    const s = longestInR1(b, n, p1, step1Delete);
    if (s.length == 0)
        return n;
    const e = n - s.length;
    if (s == "s") // delete if preceded by a valid s-ending
        return (e >= 1 && isSEnding(b[e - 1])) ? e : n;
    return e;
}

/// Step 2: undouble a final consonant pair in R1.
size_t consonantPair(dchar[] b, size_t n, size_t p1) @nogc nothrow @safe
{
    static immutable dstring[] pairs = ["dd", "gd", "nn", "dt", "gt", "kt", "tt"];
    return longestInR1(b, n, p1, pairs).length ? n - 1 : n;
}

/// Step 3: lig/ig/els, löst → lös, fullt → full.
size_t otherSuffix(dchar[] b, size_t n, size_t p1) @nogc nothrow @safe
{
    static immutable dstring[] list = ["lig", "ig", "els", "löst", "fullt"];
    const s = longestInR1(b, n, p1, list);
    if (s.length == 0)
        return n;
    const e = n - s.length;
    if (s == "löst" || s == "fullt")
        return n - 1;
    return e;
}
