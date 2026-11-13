module dreads.stem.romanian;

// The Romanian Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/romanian/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// Marked letters (u/i between vowels) are kept as 'U' / 'I' while stemming,
// so they are not vowels; the postlude lowers them again.

size_t stemRomanian(dchar[] b, size_t n) @nogc nothrow @safe
{
    static if (normalize)
        foreach (ref c; b[0 .. n])
        {
            if (c == 'ş') c = 'ș';
            else if (c == 'ţ') c = 'ț';
        }
    prelude(b, n);

    size_t pV, p1, p2;
    markRegions(b, n, pV, p1, p2);

    // Step 0: plurals; step 1 (combining) + 2 (standard) suffixes.
    step0(b, n, p1);
    const removed = standardSuffix(b, n, p1, p2);
    // Step 3: verb suffixes, only if steps 1 and 2 removed nothing.
    if (!removed)
        verbSuffix(b, n, pV);
    // Step 4: final vowel.
    vowelSuffix(b, n, pV);

    // Postlude: I, U back to lower case.
    foreach (ref c; b[0 .. n])
    {
        if (c == 'I')
            c = 'i';
        else if (c == 'U')
            c = 'u';
    }
    return n;
}

private:

// The revision the oracle (redis:8) embeds: `false` = the original algorithm,
// which knows only the cedilla letters ş ţ (the comma-below ș ț are plain
// consonants to it); `true` = the current one, which folds ş ţ into ș ț first.
enum bool normalize = false;

// The suffix tables are written with ș ț; `ro` turns them into the letters
// the chosen revision matches (at compile time).
dstring[] ro(dstring[] l)
{
    static if (normalize)
        return l;
    else
    {
        dstring[] o;
        foreach (s; l)
        {
            dchar[] t = s.dup;
            foreach (ref c; t)
            {
                if (c == 'ș') c = 'ş';
                else if (c == 'ț') c = 'ţ';
            }
            o ~= t.idup;
        }
        return o;
    }
}

enum dchar tComma = normalize ? 'ț' : 'ţ';

bool isV(dchar c) @nogc nothrow pure @safe
{
    switch (c)
    {
    case 'a', 'e', 'i', 'o', 'u', 'â', 'î', 'ă':
        return true;
    default:
        return false;
    }
}

bool endsWith(const dchar[] b, size_t n, dstring s) @nogc nothrow pure @safe
{
    return s.length <= n && b[n - s.length .. n] == s;
}

// The longest of `list` that ends `b[0 .. n]` without reaching before `lo`
// (Snowball `substring` + `among`), as an index into `list`, or -1.
ptrdiff_t longest(const dchar[] b, size_t lo, size_t n, const dstring[] list) @nogc nothrow pure @safe
{
    ptrdiff_t best = -1;
    foreach (i, s; list)
        if (s.length <= n - lo && endsWith(b, n, s)
            && (best < 0 || s.length > list[best].length))
            best = i;
    return best;
}

// Replace the last `k` letters of `b[0 .. n]` by `s`.
void replaceEnd(dchar[] b, ref size_t n, size_t k, dstring s) @nogc nothrow @safe
{
    n -= k;
    b[n .. n + s.length] = s[];
    n += s.length;
}

// Prelude: u / i between vowels → U / I, left to right (a marked letter is
// no longer a vowel).
void prelude(dchar[] b, size_t n) @nogc nothrow @safe
{
    foreach (c; 1 .. n >= 1 ? n - 1 : 0)
        if (isV(b[c - 1]) && (b[c] == 'u' || b[c] == 'i') && isV(b[c + 1]))
            b[c] = b[c] == 'u' ? 'U' : 'I';
}

// Position just past the first vowel at or after `i` (n + 1 if none).
size_t pastV(const dchar[] b, size_t n, size_t i) @nogc nothrow pure @safe
{
    while (i < n && !isV(b[i]))
        ++i;
    return i < n ? i + 1 : n + 1;
}

// Position just past the first non-vowel at or after `i` (n + 1 if none).
size_t pastNonV(const dchar[] b, size_t n, size_t i) @nogc nothrow pure @safe
{
    while (i < n && isV(b[i]))
        ++i;
    return i < n ? i + 1 : n + 1;
}

// RV as in Spanish; R1 / R2 the usual way.
void markRegions(const dchar[] b, size_t n, out size_t pV, out size_t p1, out size_t p2) @nogc nothrow pure @safe
{
    pV = n;
    if (n >= 2)
    {
        size_t p;
        if (isV(b[0]))
            p = !isV(b[1]) ? pastV(b, n, 2) : pastNonV(b, n, 2);
        else
            p = !isV(b[1]) ? pastV(b, n, 2) : 3;
        if (p <= n)
            pV = p;
    }
    p1 = n;
    p2 = n;
    size_t p = pastNonV(b, n, pastV(b, n, 0));
    if (p <= n)
    {
        p1 = p;
        p = pastNonV(b, n, pastV(b, n, p));
        if (p <= n)
            p2 = p;
    }
}

// Step 0: removal of plurals (and other simplifications), in R1.
void step0(dchar[] b, ref size_t n, size_t p1) @nogc nothrow @safe
{
    static immutable dstring[] list = ro([
        "ul", "ului",                                   // 0, 1: delete
        "aua",                                          // 2: → a
        "ea", "ele", "elor",                            // 3 .. 5: → e
        "ii", "iua", "iei", "iile", "iilor", "ilor",    // 6 .. 11: → i
        "ile",                                          // 12: → i unless ab
        "atei",                                         // 13: → at
        "ație", "ația",                                 // 14, 15: → ați
    ]);
    static immutable dstring ati = ro(["ați"])[0];
    const i = longest(b, 0, n, list);
    if (i < 0)
        return;
    const k = list[i].length;
    if (n - k < p1)
        return;
    if (i <= 1)
        n -= k;
    else if (i == 2)
        replaceEnd(b, n, k, "a");
    else if (i <= 5)
        replaceEnd(b, n, k, "e");
    else if (i <= 11)
        replaceEnd(b, n, k, "i");
    else if (i == 12)
    {
        if (!endsWith(b, n - k, "ab"))
            replaceEnd(b, n, k, "i");
    }
    else if (i == 13)
        replaceEnd(b, n, k, "at");
    else
        replaceEnd(b, n, k, ati);
}

// Step 1: one reduction of a combining suffix in R1; true if done.
bool comboSuffix(dchar[] b, ref size_t n, size_t p1) @nogc nothrow @safe
{
    static immutable dstring[] list = ro([
        // 0 .. 3: → abil
        "abilitate", "abilitati", "abilităi", "abilități",
        // 4: → ibil
        "ibilitate",
        // 5 .. 8: → iv
        "ivitate", "ivitati", "ivităi", "ivități",
        // 9 .. 24: → ic
        "icitate", "icitati", "icităi", "icități",
        "icator", "icatori",
        "iciv", "iciva", "icive", "icivi", "icivă",
        "ical", "icala", "icale", "icali", "icală",
        // 25 .. 36: → at
        "ativ", "ativa", "ative", "ativi", "ativă", "ațiune",
        "atoare", "ator", "atori",
        "ătoare", "ător", "ători",
        // 37 .. 45: → it
        "itiv", "itiva", "itive", "itivi", "itivă", "ițiune",
        "itoare", "itor", "itori",
    ]);
    const i = longest(b, 0, n, list);
    if (i < 0)
        return false;
    const k = list[i].length;
    if (n - k < p1)
        return false;
    dstring r = i <= 3 ? "abil" : i == 4 ? "ibil" : i <= 8 ? "iv"
        : i <= 24 ? "ic" : i <= 36 ? "at" : "it";
    replaceEnd(b, n, k, r);
    return true;
}

// Steps 1 and 2; true if either removed a suffix.
bool standardSuffix(dchar[] b, ref size_t n, size_t p1, size_t p2) @nogc nothrow @safe
{
    bool removed = false;
    // Step 1: repeat while a combining suffix is reduced.
    while (comboSuffix(b, n, p1))
        removed = true;

    // Step 2: 'standard' suffixes in R2.
    static immutable dstring[] list = ro([
        // 0 .. 51: delete
        "at", "ata", "ată", "ati", "ate",
        "ut", "uta", "ută", "uti", "ute",
        "it", "ita", "ită", "iti", "ite",
        "ic", "ica", "ice", "ici", "ică",
        "abil", "abila", "abile", "abili", "abilă",
        "ibil", "ibila", "ibile", "ibili", "ibilă",
        "oasa", "oasă", "oase", "os", "osi", "oși",
        "ant", "anta", "ante", "anti", "antă",
        "ator", "atori",
        "itate", "itati", "ităi", "ități",
        "iv", "iva", "ive", "ivi", "ivă",
        // 52, 53: țiune → t
        "iune", "iuni",
        // 54 .. 61: → ist
        "ism", "isme",
        "ist", "ista", "iste", "isti", "istă", "iști",
    ]);
    const i = longest(b, 0, n, list);
    if (i < 0)
        return removed;
    const k = list[i].length;
    if (n - k < p2)
        return removed;
    if (i <= 51)
        n -= k;
    else if (i <= 53)
    {
        if (n - k < 1 || b[n - k - 1] != tComma)
            return removed;
        replaceEnd(b, n, k + 1, "t");
    }
    else
        replaceEnd(b, n, k, "ist");
    return true;
}

// Step 3: verb suffixes in RV.
void verbSuffix(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    static immutable dstring[] list = ro([
        // 0 .. 73: delete if preceded (in RV) by a non-vowel or u
        "are", "ere", "ire", "âre",
        "ind", "ând",
        "indu", "ându",
        "eze",
        "ească",
        "ez", "ezi", "ează", "esc", "ești",
        "ește",
        "ăsc", "ăști",
        "ăște",
        "am", "ai", "au",
        "eam", "eai", "ea", "eați", "eau",
        "iam", "iai", "ia", "iați", "iau",
        "ui",
        "ași", "arăm", "arăți", "ară",
        "uși", "urăm", "urăți", "ură",
        "iși", "irăm", "irăți", "iră",
        "âi", "âși", "ârăm", "ârăți", "âră",
        "asem", "aseși", "ase", "aserăm", "aserăți", "aseră",
        "isem", "iseși", "ise", "iserăm", "iserăți", "iseră",
        "âsem", "âseși", "âse", "âserăm", "âserăți", "âseră",
        "usem", "useși", "use", "userăm", "userăți", "useră",
        // 74 ..: delete
        "ăm", "ați",
        "em", "eți",
        "im", "iți",
        "âm", "âți",
        "seși", "serăm", "serăți", "seră",
        "sei", "se",
        "sesem", "seseși", "sese", "seserăm", "seserăți", "seseră",
    ]);
    const i = longest(b, pV, n, list);
    if (i < 0)
        return;
    const s = n - list[i].length;
    if (i <= 73)
    {
        if (s <= pV)
            return;
        const c = b[s - 1];
        if (isV(c) && c != 'u')
            return;
    }
    n = s;
}

// Step 4: a final a / e / i / ie / ă in RV is deleted.
void vowelSuffix(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    static immutable dstring[] list = ["a", "e", "i", "ie", "ă"];
    const i = longest(b, 0, n, list);
    if (i >= 0 && n - list[i].length >= pV)
        n -= list[i].length;
}
