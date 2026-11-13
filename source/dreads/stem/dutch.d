module dreads.stem.dutch;

// The Dutch Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/dutch/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length. This is the original Snowball Dutch
// stemmer (the one redis:8 uses), not the later Kraaij-Pohlmann variant.

size_t stemDutch(dchar[] b, size_t n) @nogc nothrow @safe
{
    // Prelude: drop the accents ä ë ï ö ü á é í ó ú.
    foreach (ref c; b[0 .. n])
    {
        switch (c)
        {
        case 'ä', 'á': c = 'a'; break;
        case 'ë', 'é': c = 'e'; break;
        case 'ï', 'í': c = 'i'; break;
        case 'ö', 'ó': c = 'o'; break;
        case 'ü', 'ú': c = 'u'; break;
        default: break;
        }
    }
    // Prelude: initial y, y after a vowel, and i between vowels become the
    // non-vowels Y and I.
    if (n > 0 && b[0] == 'y')
        b[0] = 'Y';
    foreach (i; 1 .. n)
    {
        if (!isVowel(b[i - 1]))
            continue;
        if (b[i] == 'y')
            b[i] = 'Y';
        else if (b[i] == 'i' && i + 1 < n && isVowel(b[i + 1]))
            b[i] = 'I';
    }

    // Regions: R1 after the first non-vowel following a vowel (at least 3
    // letters before it), R2 the same applied again inside R1.
    size_t p1 = regionAfter(b, n, 0);
    immutable p2 = regionAfter(b, n, p1);
    if (p1 < 3)
        p1 = 3;

    // Step 1: heden -> heid | en ene after an en-ending | s se after an
    // s-ending; all in R1.
    {
        size_t s;
        if (ends(b, n, "heden", s))
        {
            if (s >= p1)
            {
                b[s + 2] = 'i';
                b[s + 3] = 'd';
                n = s + 4;
            }
        }
        else if (ends(b, n, "ene", s) || ends(b, n, "en", s))
            n = enEnding(b, n, s, p1);
        else if (ends(b, n, "se", s) || ends(b, n, "s", s))
        {
            if (s >= p1 && s > 0 && !isVowel(b[s - 1]) && b[s - 1] != 'j')
                n = s;
        }
    }

    // Step 2: e in R1 after a non-vowel is deleted (remember it), undouble.
    bool eFound;
    n = eEnding(b, n, p1, eFound);

    // Step 3a: heid in R2 not after c is deleted, then en as in step 1.
    {
        size_t s, t;
        if (ends(b, n, "heid", s) && s >= p2 && !(s > 0 && b[s - 1] == 'c'))
        {
            n = s;
            if (ends(b, n, "en", t))
                n = enEnding(b, n, t, p1);
        }
    }

    // Step 3b: d-suffixes, in R2.
    {
        size_t s, t;
        if (ends(b, n, "end", s) || ends(b, n, "ing", s))
        {
            if (s >= p2)
            {
                n = s;
                if (ends(b, n, "ig", t) && t >= p2 && !(t > 0 && b[t - 1] == 'e'))
                    n = t;
                else
                    n = undouble(b, n);
            }
        }
        else if (ends(b, n, "ig", s))
        {
            if (s >= p2 && !(s > 0 && b[s - 1] == 'e'))
                n = s;
        }
        else if (ends(b, n, "lijk", s))
        {
            if (s >= p2)
            {
                bool unused;
                n = eEnding(b, s, p1, unused);
            }
        }
        else if (ends(b, n, "baar", s))
        {
            if (s >= p2)
                n = s;
        }
        else if (ends(b, n, "bar", s))
        {
            if (s >= p2 && eFound)
                n = s;
        }
    }

    // Step 4: CVD with V a double aa ee oo uu (D not I) loses one vowel.
    if (n >= 4)
    {
        immutable d = b[n - 1], v = b[n - 2];
        if (!isVowel(d) && d != 'I' && v == b[n - 3]
            && (v == 'a' || v == 'e' || v == 'o' || v == 'u') && !isVowel(b[n - 4]))
        {
            b[n - 2] = d;
            n--;
        }
    }

    // Postlude: I and Y back to lower case.
    foreach (ref c; b[0 .. n])
    {
        if (c == 'I')
            c = 'i';
        else if (c == 'Y')
            c = 'y';
    }
    return n;
}

private bool isVowel(dchar c) @nogc nothrow @safe pure
{
    switch (c)
    {
    case 'a', 'e', 'i', 'o', 'u', 'y', 'è':
        return true;
    default:
        return false;
    }
}

// kk dd tt at the end lose their last letter.
private size_t undouble(const(dchar)[] b, size_t n) @nogc nothrow @safe pure
{
    if (n >= 2 && b[n - 1] == b[n - 2] && (b[n - 1] == 'k' || b[n - 1] == 'd' || b[n - 1] == 't'))
        return n - 1;
    return n;
}

// en/ene starting at `s`: deleted if in R1 and after a non-vowel that does
// not end "gem", then undouble.
private size_t enEnding(const(dchar)[] b, size_t n, size_t s, size_t p1) @nogc nothrow @safe pure
{
    if (s < p1 || s == 0 || isVowel(b[s - 1]))
        return n;
    if (s >= 3 && b[s - 3] == 'g' && b[s - 2] == 'e' && b[s - 1] == 'm')
        return n;
    return undouble(b, s);
}

// A final e in R1 after a non-vowel is deleted, then undouble.
private size_t eEnding(const(dchar)[] b, size_t n, size_t p1, out bool removed) @nogc nothrow @safe pure
{
    removed = false;
    if (n < 2 || b[n - 1] != 'e' || n - 1 < p1 || isVowel(b[n - 2]))
        return n;
    removed = true;
    return undouble(b, n - 1);
}

// The position just after the first non-vowel that follows a vowel, at or
// after `from`; `n` if there is none.
private size_t regionAfter(const(dchar)[] b, size_t n, size_t from) @nogc nothrow @safe pure
{
    for (size_t i = from + 1; i < n; i++)
        if (isVowel(b[i - 1]) && !isVowel(b[i]))
            return i + 1;
    return n;
}

// Whether b[0 .. n] ends with `suf`; if so, `start` is where it begins.
private bool ends(const(dchar)[] b, size_t n, dstring suf, out size_t start) @nogc nothrow @safe pure
{
    if (suf.length > n || b[n - suf.length .. n] != suf)
        return false;
    start = n - suf.length;
    return true;
}
