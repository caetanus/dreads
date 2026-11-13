module dreads.stem.finnish;

// The Finnish Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/finnish/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// This follows the form redis:8 ships, which predates the current page in a
// few points (checked against it as a black box): no apostrophe or ø
// handling; the illatives han/hen/hin/hon/hän/hön are deleted only after
// their own vowel and otherwise end step 3 (no fall-back to a shorter
// ending); and there is no hun illative (such words fall back to plain n).

size_t stemFinnish(dchar[] b, size_t n) @nogc nothrow @safe
{
    size_t p1, p2;
    markRegions(b[0 .. n], p1, p2);
    n = particleEtc(b, n, p1, p2);         // step 1
    n = possessive(b, n, p1);              // step 2
    bool removed;
    n = caseEnding(b, n, p1, removed);     // step 3
    n = otherEndings(b, n, p2);            // step 4
    n = removed ? iPlural(b, n, p1)        // step 5
                : tPlural(b, n, p1, p2);
    return tidy(b, n, p1);                 // step 6
}

private:

/// v: the vowels.
bool isV(dchar c) @nogc nothrow pure @safe
{
    switch (c)
    {
    case 'a', 'e', 'i', 'o', 'u', 'y', 'ä', 'ö':
        return true;
    default:
        return false;
    }
}

/// c: an ASCII consonant.
bool isC(dchar c) @nogc nothrow pure @safe
{
    return c >= 'a' && c <= 'z' && !isV(c);
}

/// R1 and R2 in the usual way.
void markRegions(const(dchar)[] w, out size_t p1, out size_t p2) @nogc nothrow pure @safe
{
    size_t next(size_t i)
    {
        while (i < w.length && !isV(w[i]))
            i++;
        while (i < w.length && isV(w[i]))
            i++;
        return i < w.length ? i + 1 : w.length;
    }
    p1 = next(0);
    p2 = next(p1);
}

bool endsWith(const(dchar)[] w, size_t n, dstring s) @nogc nothrow pure @safe
{
    return n >= s.length && w[n - s.length .. n] == s;
}

/// The longest of `list` that ends `w[0 .. n]` and starts at or after `p`.
dstring longestFrom(const(dchar)[] w, size_t n, size_t p,
    const dstring[] list) @nogc nothrow pure @safe
{
    dstring best;
    foreach (s; list)
        if (s.length > best.length && endsWith(w, n, s) && n - s.length >= p)
            best = s;
    return best;
}

/// LV: a long vowel ends `w[0 .. e]`.
bool isLV(const(dchar)[] w, size_t e) @nogc nothrow pure @safe
{
    if (e < 2 || w[e - 1] != w[e - 2])
        return false;
    switch (w[e - 1])
    {
    case 'a', 'e', 'i', 'o', 'u', 'ä', 'ö':
        return true;
    default:
        return false;
    }
}

/// Step 1: particles (kin, kaan, ko, han, pa …) after n, t or a vowel;
/// sti in R2.
size_t particleEtc(dchar[] b, size_t n, size_t p1, size_t p2) @nogc nothrow @safe
{
    static immutable dstring[] list = [
        "kin", "kaan", "kään", "ko", "kö", "han", "hän", "pa", "pä", "sti",
    ];
    const s = longestFrom(b, n, p1, list);
    if (s.length == 0)
        return n;
    const e = n - s.length;
    if (s == "sti")
        return e >= p2 ? e : n;
    if (e >= 1 && (isV(b[e - 1]) || b[e - 1] == 'n' || b[e - 1] == 't'))
        return e;
    return n;
}

/// Step 2: possessive suffixes.
size_t possessive(dchar[] b, size_t n, size_t p1) @nogc nothrow @safe
{
    static immutable dstring[] list = [
        "si", "ni", "nsa", "nsä", "mme", "nne", "an", "än", "en",
    ];
    const s = longestFrom(b, n, p1, list);
    if (s.length == 0)
        return n;
    const e = n - s.length;
    static immutable dstring[] anPre = ["ta", "ssa", "sta", "lla", "lta", "na"];
    static immutable dstring[] aenPre = ["tä", "ssä", "stä", "llä", "ltä", "nä"];
    static immutable dstring[] enPre = ["lle", "ine"];
    bool after(const dstring[] pre)
    {
        foreach (p; pre)
            if (endsWith(b, e, p))
                return true;
        return false;
    }
    switch (s)
    {
    case "si": // ksi is the comitative case, not a possessive
        return (e >= 1 && b[e - 1] == 'k') ? n : e;
    case "ni": // kseni = ksi + ni
        if (endsWith(b, e, "kse"))
            b[e - 1] = 'i';
        return e;
    case "an":
        return after(anPre) ? e : n;
    case "än":
        return after(aenPre) ? e : n;
    case "en":
        return after(enPre) ? e : n;
    default: // nsa nsä mme nne
        return e;
    }
}

/// VI (in R1, which starts at p1): a restricted vowel + i ends `w[0 .. e]`.
bool isVI(const(dchar)[] w, size_t e, size_t p1) @nogc nothrow pure @safe
{
    if (e < p1 + 2 || w[e - 1] != 'i')
        return false;
    const c = w[e - 2];
    return c != 'y' && isV(c);
}

static immutable dstring[] caseList = [
    "hän", "hön", "han", "hen", "hin", "hon", "siin", "seen", "den",
    "tten", "n", "a", "ä", "tta", "ttä", "ta", "tä", "ssa", "ssä", "sta",
    "stä", "lla", "llä", "lta", "ltä", "lle", "na", "nä", "ksi", "ine",
];

/// The "preceded by" condition of a case ending found at `e` (tested in R1).
bool caseCondition(const(dchar)[] w, dstring s, size_t e, size_t p1) @nogc nothrow pure @safe
{
    if (s == "siin" || s == "den" || s == "tten")
        return isVI(w, e, p1);
    if (s == "seen")
        return e >= p1 + 2 && isLV(w, e);
    return true;
}

/// Step 3: case endings. `removed` tells whether one was deleted.
size_t caseEnding(dchar[] b, size_t n, size_t p1, out bool removed) @nogc nothrow @safe
{
    // The longest ending in R1 whose condition holds.
    dstring s;
    foreach (c; caseList)
        if (c.length > s.length && endsWith(b, n, c) && n - c.length >= p1
                && caseCondition(b, c, n - c.length, p1))
            s = c;
    if (s.length == 0)
        return n;
    size_t e = n - s.length;
    switch (s)
    {
    case "hän", "hön", "han", "hen", "hin", "hon": // illative hXn, only after X
        if (!(e >= 1 && b[e - 1] == s[1]))
            return n;
        break;
    case "n": // genitive or illative: after LV or ie, drop the last vowel too
        if (isLV(b, e) || endsWith(b, e, "ie"))
            e--;
        break;
    case "a", "ä": // partitive after cv
        if (!(e >= 2 && isV(b[e - 1]) && isC(b[e - 2])))
            return n;
        break;
    case "tta", "ttä":
        if (!(e >= 1 && b[e - 1] == 'e'))
            return n;
        break;
    default:
        break;
    }
    removed = true;
    return e;
}

/// Step 4: comparative/superlative and agent endings in R2.
size_t otherEndings(dchar[] b, size_t n, size_t p2) @nogc nothrow @safe
{
    static immutable dstring[] list = [
        "mpi", "mpa", "mpä", "mmi", "mma", "mmä",
        "impi", "impa", "impä", "immi", "imma", "immä", "eja", "ejä",
    ];
    const s = longestFrom(b, n, p2, list);
    if (s.length == 0)
        return n;
    const e = n - s.length;
    if (s.length == 3 && s[0] == 'm' && endsWith(b, e, "po"))
        return n;
    return e;
}

/// Step 5, after a case ending: a final i or j in R1.
size_t iPlural(dchar[] b, size_t n, size_t p1) @nogc nothrow @safe
{
    if (n >= p1 + 1 && (b[n - 1] == 'i' || b[n - 1] == 'j'))
        return n - 1;
    return n;
}

/// Step 5, otherwise: a final t after a vowel (both in R1), then mma (not
/// after po) or imma in R2.
size_t tPlural(dchar[] b, size_t n, size_t p1, size_t p2) @nogc nothrow @safe
{
    if (!(n >= p1 + 2 && b[n - 1] == 't' && isV(b[n - 2])))
        return n;
    n--;
    static immutable dstring[] list = ["mma", "imma"];
    const s = longestFrom(b, n, p2, list);
    if (s.length == 0)
        return n;
    const e = n - s.length;
    if (s == "mma" && endsWith(b, e, "po"))
        return n;
    return e;
}

/// Step 6: tidying up.
size_t tidy(dchar[] b, size_t n, size_t p1) @nogc nothrow @safe
{
    // a) undouble a long vowel in R1
    if (n >= p1 + 2 && isLV(b, n))
        n--;
    // b) a final a/ä/e/i after a consonant, both in R1
    if (n >= p1 + 2 && isC(b[n - 2]))
    {
        const c = b[n - 1];
        if (c == 'a' || c == 'ä' || c == 'e' || c == 'i')
            n--;
    }
    // c) oj/uj in R1 → o/u
    if (n >= p1 + 2 && b[n - 1] == 'j' && (b[n - 2] == 'o' || b[n - 2] == 'u'))
        n--;
    // d) jo in R1 → j
    if (n >= p1 + 2 && b[n - 1] == 'o' && b[n - 2] == 'j')
        n--;
    // e) undouble a consonant followed by trailing vowels (whole word)
    size_t i = n;
    while (i > 0 && isV(b[i - 1]))
        i--;
    if (i >= 2 && isC(b[i - 1]) && b[i - 2] == b[i - 1])
    {
        foreach (k; i .. n)
            b[k - 1] = b[k];
        n--;
    }
    return n;
}
