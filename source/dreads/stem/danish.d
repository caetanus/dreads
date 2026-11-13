module dreads.stem.danish;

// The Danish Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/danish/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemDanish(dchar[] b, size_t n) @nogc nothrow @safe
{
    // R1: after the first non-vowel following a vowel, with at least 3
    // letters before it. Every suffix below must lie wholly inside R1.
    size_t p1 = n;
    for (size_t i = 1; i < n; i++)
        if (isVowel(b[i - 1]) && !isVowel(b[i]))
        {
            p1 = i + 1;
            break;
        }
    if (p1 < 3)
        p1 = 3;
    if (p1 > n)
        p1 = n;

    // Step 1: the longest main suffix in R1 is deleted; a final s only
    // after a valid s-ending.
    {
        size_t s = longestIn(b, n, p1, mainSuffixes);
        if (s != size_t.max)
            n = s;
        else if (n > p1 && b[n - 1] == 's' && n >= 2 && isSEnding(b[n - 2]))
            n--;
    }

    // Step 2: a consonant pair gd dt gt kt in R1 loses its last letter.
    n = consonantPair(b, n, p1);

    // Step 3: igst -> ig; then ig lig elig els (deleted, then step 2
    // again) or løst -> løs, in R1.
    {
        size_t t;
        if (ends(b, n, "igst", t))
            n -= 2;
        size_t s = longestIn(b, n, p1, otherSuffixes);
        if (s != size_t.max)
        {
            if (b[s] == 'l' && n - s == 4 && b[s + 1] == 'ø')
                n--; // løst -> løs
            else
                n = consonantPair(b, s, p1);
        }
    }

    // Step 4: a double consonant ending in R1 is undoubled.
    if (n >= 2 && n - 1 >= p1 && !isVowel(b[n - 1]) && b[n - 1] == b[n - 2])
        n--;
    return n;
}

private static immutable dstring[] mainSuffixes = [
    "hed", "ethed", "ered", "e", "erede", "ende", "erende", "ene", "erne",
    "ere", "en", "heden", "eren", "er", "heder", "erer", "heds", "es",
    "endes", "erendes", "enes", "ernes", "eres", "ens", "hedens", "erens",
    "ers", "ets", "erets", "et", "eret",
];

private static immutable dstring[] otherSuffixes = ["ig", "lig", "elig", "els", "løst"];

private bool isVowel(dchar c) @nogc nothrow @safe pure
{
    switch (c)
    {
    case 'a', 'e', 'i', 'o', 'u', 'y', 'æ', 'å', 'ø':
        return true;
    default:
        return false;
    }
}

private bool isSEnding(dchar c) @nogc nothrow @safe pure
{
    switch (c)
    {
    case 'a', 'b', 'c', 'd', 'f', 'g', 'h', 'j', 'k', 'l', 'm', 'n', 'o',
         'p', 'r', 't', 'v', 'y', 'z', 'å':
        return true;
    default:
        return false;
    }
}

// Step 2's rule: gd dt gt kt inside R1 drop their last letter.
private size_t consonantPair(const(dchar)[] b, size_t n, size_t p1) @nogc nothrow @safe pure
{
    if (n < 2 || n - 2 < p1)
        return n;
    immutable a = b[n - 2], z = b[n - 1];
    if ((a == 'g' && (z == 'd' || z == 't')) || (z == 't' && (a == 'd' || a == 'k')))
        return n - 1;
    return n;
}

// The start of the longest suffix in `list` lying inside b[p1 .. n], or
// size_t.max if none.
private size_t longestIn(const(dchar)[] b, size_t n, size_t p1, scope const dstring[] list) @nogc nothrow @safe pure
{
    size_t best = size_t.max;
    if (p1 > n)
        return best;
    foreach (suf; list)
    {
        if (suf.length > n - p1)
            continue;
        immutable s = n - suf.length;
        if (b[s .. n] == suf && (best == size_t.max || s < best))
            best = s;
    }
    return best;
}

// Whether b[0 .. n] ends with `suf`; if so, `start` is where it begins.
private bool ends(const(dchar)[] b, size_t n, dstring suf, out size_t start) @nogc nothrow @safe pure
{
    if (suf.length > n || b[n - suf.length .. n] != suf)
        return false;
    start = n - suf.length;
    return true;
}
