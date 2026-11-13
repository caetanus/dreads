module dreads.stem.german;

// The German Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/german/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemGerman(dchar[] b, size_t n) @nogc nothrow @safe
{
    // Prelude: ß -> ss (as long as there is room to grow).
    for (size_t i = 0; i < n; i++)
    {
        if (b[i] != 'ß' || n >= b.length)
            continue;
        for (size_t j = n; j > i + 1; j--)
            b[j] = b[j - 1];
        b[i] = 's';
        b[i + 1] = 's';
        n++;
        i++;
    }
    // Prelude: u and y between vowels become the non-vowels U and Y.
    foreach (i; 1 .. n > 1 ? n - 1 : 1)
        if (isVowel(b[i - 1]) && isVowel(b[i + 1]))
        {
            if (b[i] == 'u')
                b[i] = 'U';
            else if (b[i] == 'y')
                b[i] = 'Y';
        }

    // Regions: R1 after the first non-vowel following a vowel (at least 3
    // letters before it), R2 the same applied again inside R1.
    size_t p1 = regionAfter(b, n, 0);
    size_t p2 = regionAfter(b, n, p1);
    if (p1 < 3)
        p1 = 3;

    // Step 1: em ern er | e en es (then nis+s -> nis) | s after an s-ending.
    {
        size_t s;
        if (ends(b, n, "ern", s) || ends(b, n, "em", s) || ends(b, n, "er", s))
        {
            if (s >= p1)
                n = s;
        }
        else if (ends(b, n, "es", s) || ends(b, n, "en", s) || ends(b, n, "e", s))
        {
            if (s >= p1)
            {
                n = s;
                size_t t;
                if (ends(b, n, "niss", t))
                    n--;
            }
        }
        else if (ends(b, n, "s", s))
        {
            if (s >= p1 && s > 0 && isSEnding(b[s - 1]))
                n = s;
        }
    }

    // Step 2: en er est | st after an st-ending with 3 letters before it.
    {
        size_t s;
        if (ends(b, n, "est", s) || ends(b, n, "en", s) || ends(b, n, "er", s))
        {
            if (s >= p1)
                n = s;
        }
        else if (ends(b, n, "st", s))
        {
            if (s >= p1 && s >= 4 && isStEnding(b[s - 1]))
                n = s;
        }
    }

    // Step 3: d-suffixes, in R2.
    {
        size_t s, t;
        if (ends(b, n, "end", s) || ends(b, n, "ung", s))
        {
            if (s >= p2)
            {
                n = s;
                if (ends(b, n, "ig", t) && t >= p2 && !(t > 0 && b[t - 1] == 'e'))
                    n = t;
            }
        }
        else if (ends(b, n, "isch", s) || ends(b, n, "ig", s) || ends(b, n, "ik", s))
        {
            if (s >= p2 && !(s > 0 && b[s - 1] == 'e'))
                n = s;
        }
        else if (ends(b, n, "lich", s) || ends(b, n, "heit", s))
        {
            if (s >= p2)
            {
                n = s;
                if ((ends(b, n, "er", t) || ends(b, n, "en", t)) && t >= p1)
                    n = t;
            }
        }
        else if (ends(b, n, "keit", s))
        {
            if (s >= p2)
            {
                n = s;
                if ((ends(b, n, "lich", t) || ends(b, n, "ig", t)) && t >= p2)
                    n = t;
            }
        }
    }

    // Postlude: U, Y back to lower case; umlauts lose their dots.
    foreach (ref c; b[0 .. n])
    {
        switch (c)
        {
        case 'U': c = 'u'; break;
        case 'Y': c = 'y'; break;
        case 'ä': c = 'a'; break;
        case 'ö': c = 'o'; break;
        case 'ü': c = 'u'; break;
        default: break;
        }
    }
    return n;
}

private bool isVowel(dchar c) @nogc nothrow @safe pure
{
    switch (c)
    {
    case 'a', 'e', 'i', 'o', 'u', 'y', 'ä', 'ö', 'ü':
        return true;
    default:
        return false;
    }
}

private bool isSEnding(dchar c) @nogc nothrow @safe pure
{
    switch (c)
    {
    case 'b', 'd', 'f', 'g', 'h', 'k', 'l', 'm', 'n', 'r', 't':
        return true;
    default:
        return false;
    }
}

private bool isStEnding(dchar c) @nogc nothrow @safe pure
{
    return c != 'r' && isSEnding(c);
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
