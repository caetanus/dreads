module dreads.stem.russian;

// The Russian Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/russian/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemRussian(dchar[] b, size_t n) @nogc nothrow @safe
{
    // ё is folded to е before anything else.
    foreach (ref c; b[0 .. n])
        if (c == 'ё')
            c = 'е';

    // Regions: RV after the first vowel; R2 after the first non-vowel
    // following a vowel, twice over.
    size_t pV = n, p2 = n;
    {
        size_t i = 0;
        while (i < n && !isVowel(b[i]))
            i++;
        if (i < n)
        {
            pV = i + 1;
            i = pV;
            while (i < n && isVowel(b[i])) // gopast non-v (R1)
                i++;
            if (i < n)
            {
                i++;
                while (i < n && !isVowel(b[i]))
                    i++;
                if (i < n)
                {
                    i++;
                    while (i < n && isVowel(b[i]))
                        i++;
                    if (i < n)
                        p2 = i + 1;
                }
            }
        }
    }

    // Step 1: perfective gerund, or (reflexive, then adjectival / verb / noun).
    if (!gerund(b, pV, n))
    {
        removeLongest(b, pV, n, reflexives);
        if (!adjectival(b, pV, n) && !verb(b, pV, n))
            removeLongest(b, pV, n, nouns);
    }

    // Step 2: a final и goes.
    if (n > pV && b[n - 1] == 'и')
        n--;

    // Step 3: a derivational ending lying wholly in R2.
    {
        immutable k = longest(b, pV, n, derivationals);
        if (k > 0 && n - k >= p2)
            n -= k;
    }

    // Step 4: superlative (then undouble н), undouble н, or a final ь.
    {
        immutable k = longest(b, pV, n, superlatives);
        if (k > 0)
        {
            n -= k;
            if (n >= pV + 2 && b[n - 1] == 'н' && b[n - 2] == 'н')
                n--;
        }
        else if (n >= pV + 2 && b[n - 1] == 'н' && b[n - 2] == 'н')
            n--;
        else if (n > pV && b[n - 1] == 'ь')
            n--;
    }
    return n;
}

private:

bool isVowel(dchar c) @nogc nothrow pure @safe
{
    switch (c)
    {
    case 'а', 'е', 'и', 'о', 'у', 'ы', 'э', 'ю', 'я':
        return true;
    default:
        return false;
    }
}

// Length of the longest suffix in `list` ending b[0 .. n] at or after `lo`,
// 0 if none.
size_t longest(const dchar[] b, size_t lo, size_t n, scope const dstring[] list) @nogc nothrow pure @safe
{
    size_t best = 0;
    foreach (s; list)
        if (s.length > best && n >= lo + s.length && b[n - s.length .. n] == s)
            best = s.length;
    return best;
}

bool removeLongest(const dchar[] b, size_t lo, ref size_t n, scope const dstring[] list) @nogc nothrow pure @safe
{
    immutable k = longest(b, lo, n, list);
    n -= k;
    return k > 0;
}

// Longest match over a "group 1" list (must follow а/я in RV) and a
// "group 2" list (unconditional): the longest wins; a group-1 winner without
// its а/я fails the whole search.
bool removeGrouped(const dchar[] b, size_t lo, ref size_t n, scope const dstring[] g1, scope const dstring[] g2) @nogc nothrow pure @safe
{
    immutable k1 = longest(b, lo, n, g1), k2 = longest(b, lo, n, g2);
    if (k2 >= k1)
    {
        n -= k2;
        return k2 > 0;
    }
    if (n - k1 > lo && (b[n - k1 - 1] == 'а' || b[n - k1 - 1] == 'я'))
    {
        n -= k1;
        return true;
    }
    return false;
}

static immutable dstring[] gerund1 = ["в", "вши", "вшись"];
static immutable dstring[] gerund2 = ["ив", "ивши", "ившись", "ыв", "ывши", "ывшись"];

bool gerund(const dchar[] b, size_t lo, ref size_t n) @nogc nothrow pure @safe
{
    return removeGrouped(b, lo, n, gerund1, gerund2);
}

static immutable dstring[] adjectives = [
    "ее", "ие", "ые", "ое", "ими", "ыми", "ей", "ий", "ый", "ой", "ем", "им",
    "ым", "ом", "его", "ого", "ему", "ому", "их", "ых", "ую", "юю", "ая", "яя",
    "ою", "ею",
];
static immutable dstring[] participle1 = ["ем", "нн", "вш", "ющ", "щ"];
static immutable dstring[] participle2 = ["ивш", "ывш", "ующ"];

// ADJECTIVAL: an adjective ending, optionally preceded by a participle one.
bool adjectival(const dchar[] b, size_t lo, ref size_t n) @nogc nothrow pure @safe
{
    if (!removeLongest(b, lo, n, adjectives))
        return false;
    removeGrouped(b, lo, n, participle1, participle2);
    return true;
}

static immutable dstring[] verb1 = [
    "ла", "на", "ете", "йте", "ли", "й", "л", "ем", "н", "ло", "но", "ет",
    "ют", "ны", "ть", "ешь", "нно",
];
static immutable dstring[] verb2 = [
    "ила", "ыла", "ена", "ейте", "уйте", "ите", "или", "ыли", "ей", "уй", "ил",
    "ыл", "им", "ым", "ен", "ило", "ыло", "ено", "ят", "ует", "уют", "ит", "ыт",
    "ены", "ить", "ыть", "ишь", "ую", "ю",
];

bool verb(const dchar[] b, size_t lo, ref size_t n) @nogc nothrow pure @safe
{
    return removeGrouped(b, lo, n, verb1, verb2);
}

static immutable dstring[] nouns = [
    "а", "ев", "ов", "ие", "ье", "е", "иями", "ями", "ами", "еи", "ии", "и",
    "ией", "ей", "ой", "ий", "й", "иям", "ям", "ием", "ем", "ам", "ом", "о",
    "у", "ах", "иях", "ях", "ы", "ь", "ию", "ью", "ю", "ия", "ья", "я",
];
static immutable dstring[] reflexives = ["ся", "сь"];
static immutable dstring[] derivationals = ["ост", "ость"];
static immutable dstring[] superlatives = ["ейш", "ейше"];
