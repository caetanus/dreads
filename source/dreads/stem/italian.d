module dreads.stem.italian;

// The Italian Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/italian/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// This is the revision redis:8 embeds (the oracle): without the Snowball
// 3.0 "divan" RV exception and the 3.1 elision step.
//
// Marked letters (u/i between vowels, the u of qu) are kept as 'U' / 'I'
// while stemming, so they are not vowels; the postlude lowers them again.

size_t stemItalian(dchar[] b, size_t n) @nogc nothrow @safe
{
    prelude(b, n);

    // Regions: RV (pV), R1 (p1), R2 (p2).
    size_t pV, p1, p2;
    markRegions(b, n, pV, p1, p2);

    // Step 0: attached pronoun.
    attachedPronoun(b, n, pV);
    // Step 1 (standard suffix), else step 2 (verb suffix).
    if (!standardSuffix(b, n, pV, p1, p2))
        verbSuffix(b, n, pV);
    // Step 3a / 3b: vowel suffix.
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

bool isV(dchar c) @nogc nothrow pure @safe
{
    switch (c)
    {
    case 'a', 'e', 'i', 'o', 'u', 'à', 'è', 'ì', 'ò', 'ù':
        return true;
    default:
        return false;
    }
}

bool endsWith(const dchar[] b, size_t n, dstring s) @nogc nothrow pure @safe
{
    return s.length <= n && b[n - s.length .. n] == s;
}

// The longest of `list` that ends `b[0 .. n]` (Snowball `substring` + `among`),
// as an index into `list`, or -1.
ptrdiff_t longest(const dchar[] b, size_t n, const dstring[] list) @nogc nothrow pure @safe
{
    ptrdiff_t best = -1;
    foreach (i, s; list)
        if (endsWith(b, n, s) && (best < 0 || s.length > list[best].length))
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

// Prelude: acute → grave accents, qu → qU, u / i between vowels → U / I.
void prelude(dchar[] b, size_t n) @nogc nothrow @safe
{
    foreach (i; 0 .. n)
    {
        switch (b[i])
        {
        case 'á': b[i] = 'à'; break;
        case 'é': b[i] = 'è'; break;
        case 'í': b[i] = 'ì'; break;
        case 'ó': b[i] = 'ò'; break;
        case 'ú': b[i] = 'ù'; break;
        case 'q':
            if (i + 1 < n && b[i + 1] == 'u')
                b[i + 1] = 'U';
            break;
        default:
            break;
        }
    }
    // Left to right: u / i between vowels (a marked one is no longer a vowel).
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

void markRegions(const dchar[] b, size_t n, out size_t pV, out size_t p1, out size_t p2) @nogc nothrow pure @safe
{
    // RV: vowel-consonant → past the next vowel; vowel-vowel → past the next
    // consonant; consonant-consonant → past the next
    // vowel; consonant-vowel → after the third letter.
    pV = n;
    if (n >= 2)
    {
        size_t p = n + 1;
        if (isV(b[0]))
            p = !isV(b[1]) ? pastV(b, n, 2) : pastNonV(b, n, 2);
        else
            p = !isV(b[1]) ? pastV(b, n, 2) : 3;
        if (p <= n)
            pV = p;
    }
    // R1 / R2: past vowel then non-vowel, twice.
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

// Step 0: a pronoun after ando/endo (deleted) or ar/er/ir (→ e), in RV.
void attachedPronoun(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    static immutable dstring[] pron = [
        "ci", "gli", "la", "le", "li", "lo", "mi", "ne", "si", "ti", "vi",
        "sene", "gliela", "gliele", "glieli", "glielo", "gliene",
        "mela", "mele", "meli", "melo", "mene",
        "tela", "tele", "teli", "telo", "tene",
        "cela", "cele", "celi", "celo", "cene",
        "vela", "vele", "veli", "velo", "vene",
    ];
    static immutable dstring[] verb = ["ando", "endo", "ar", "er", "ir"];
    const i = longest(b, n, pron);
    if (i < 0)
        return;
    const m = n - pron[i].length;
    const j = longest(b, m, verb);
    if (j < 0 || m - verb[j].length < pV)
        return;
    if (j < 2)
        n = m;
    else
        replaceEnd(b, n, pron[i].length, "e");
}

// Step 1: standard suffix removal; true if it removed (or replaced) one.
bool standardSuffix(dchar[] b, ref size_t n, size_t pV, size_t p1, size_t p2) @nogc nothrow @safe
{
    static immutable dstring[] list = [
        // 0 .. 30: delete in R2
        "anza", "anze", "ico", "ici", "ica", "ice", "iche", "ichi", "ismo",
        "ismi", "abile", "abili", "ibile", "ibili", "ista", "iste", "isti",
        "istà", "istè", "istì", "oso", "osi", "osa", "ose", "mente",
        "atrice", "atrici", "ante", "anti",
        // 29 .. 32: delete in R2, then ic in R2
        "azione", "azioni", "atore", "atori",
        // 33, 34: → log in R2
        "logia", "logie",
        // 35 .. 38: → u in R2
        "uzione", "uzioni", "usione", "usioni",
        // 39, 40: → ente in R2
        "enza", "enze",
        // 41 .. 44: delete in RV
        "amento", "amenti", "imento", "imenti",
        // 45: amente
        "amente",
        // 46: ità
        "ità",
        // 47 .. 50: ivo …
        "ivo", "ivi", "iva", "ive",
    ];
    const i = longest(b, n, list);
    if (i < 0)
        return false;
    const k = list[i].length;
    const s = n - k; // start of the suffix
    if (i <= 28)
    {
        if (s < p2) return false;
        n = s;
    }
    else if (i <= 32)
    {
        if (s < p2) return false;
        n = s;
        if (endsWith(b, n, "ic") && n - 2 >= p2)
            n -= 2;
    }
    else if (i <= 34)
    {
        if (s < p2) return false;
        replaceEnd(b, n, k, "log");
    }
    else if (i <= 38)
    {
        if (s < p2) return false;
        replaceEnd(b, n, k, "u");
    }
    else if (i <= 40)
    {
        if (s < p2) return false;
        replaceEnd(b, n, k, "ente");
    }
    else if (i <= 44)
    {
        if (s < pV) return false;
        n = s;
    }
    else if (i == 45)
    {
        if (s < p1) return false;
        n = s;
        static immutable dstring[] pre = ["iv", "os", "ic", "abil"];
        const j = longest(b, n, pre);
        if (j >= 0 && n - pre[j].length >= p2)
        {
            n -= pre[j].length;
            if (j == 0 && endsWith(b, n, "at") && n - 2 >= p2)
                n -= 2;
        }
    }
    else if (i == 46)
    {
        if (s < p2) return false;
        n = s;
        static immutable dstring[] pre = ["abil", "ic", "iv"];
        const j = longest(b, n, pre);
        if (j >= 0 && n - pre[j].length >= p2)
            n -= pre[j].length;
    }
    else
    {
        if (s < p2) return false;
        n = s;
        if (endsWith(b, n, "at") && n - 2 >= p2)
        {
            n -= 2;
            if (endsWith(b, n, "ic") && n - 2 >= p2)
                n -= 2;
        }
    }
    return true;
}

// Step 2: verb suffixes in RV, deleted.
void verbSuffix(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    static immutable dstring[] list = [
        "ammo", "ando", "ano", "are", "arono", "asse", "assero", "assi",
        "assimo", "ata", "ate", "ati", "ato", "ava", "avamo", "avano", "avate",
        "avi", "avo", "emmo", "enda", "ende", "endi", "endo", "erà", "erai",
        "eranno", "ere", "erebbe", "erebbero", "erei", "eremmo", "eremo",
        "ereste", "eresti", "erete", "erò", "erono", "essero", "ete",
        "eva", "evamo", "evano", "evate", "evi", "evo", "Yamo", "iamo", "immo",
        "irà", "irai", "iranno", "ire", "irebbe", "irebbero", "irei",
        "iremmo", "iremo", "ireste", "iresti", "irete", "irò", "irono",
        "isca", "iscano", "isce", "isci", "isco", "iscono", "issero", "ita",
        "ite", "iti", "ito", "iva", "ivamo", "ivano", "ivate", "ivi", "ivo",
        "ono", "uta", "ute", "uti", "uto", "ar", "ir",
    ];
    // The match must lie wholly inside RV.
    if (n < pV)
        return;
    const i = longestFrom(b, pV, n, list);
    if (i >= 0)
        n -= list[i].length;
}

// `longest`, but the suffix may not reach before `lo`.
ptrdiff_t longestFrom(const dchar[] b, size_t lo, size_t n, const dstring[] list) @nogc nothrow pure @safe
{
    ptrdiff_t best = -1;
    foreach (i, s; list)
        if (s.length <= n - lo && endsWith(b, n, s)
            && (best < 0 || s.length > list[best].length))
            best = i;
    return best;
}

// Step 3a: final a/e/i/o/à/è/ì/ò in RV, then a preceding i in RV.
// Step 3b: final ch / gh → c / g in RV.
void vowelSuffix(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    if (n > 0 && n - 1 >= pV)
    {
        switch (b[n - 1])
        {
        case 'a', 'e', 'i', 'o', 'à', 'è', 'ì', 'ò':
            --n;
            if (n > 0 && b[n - 1] == 'i' && n - 1 >= pV)
                --n;
            break;
        default:
            break;
        }
    }
    if (n >= 2 && b[n - 1] == 'h' && (b[n - 2] == 'c' || b[n - 2] == 'g') && n - 2 >= pV)
        --n;
}
