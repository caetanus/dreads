module dreads.stem.turkish;

// The Turkish Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/turkish/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// The algorithm is a set of right-to-left suffix FSMs; the code below follows
// its definition step for step over a small cursor/slice machine (`Z`): the
// cursor moves leftwards, `[`/`]` set the slice's right/left ends, and each
// alternative restores the cursor (measured from the end) when it fails.

size_t stemTurkish(dchar[] b, size_t n) @nogc nothrow @safe
{
    Z z;
    z.b = b;
    z.l = n;
    removeProperNounSuffix(z);
    // One-syllable words (fewer than two vowels) are left alone.
    if (!moreThanOneSyllable(z))
        return z.l;
    z.lb = 0;
    z.c = z.l;
    nominalVerbSuffixes(z);
    // A -lAr nominal-verb ending stops the stemming here (no postlude).
    if (!z.cont)
        return z.l;
    z.c = z.l;
    nounSuffixes(z);
    // Postlude: skip the reserved words "ad"/"soyad"; append a U to stems
    // ending in d/g; then b/c/d/ğ at the end become p/ç/t/k.
    z.c = z.l;
    if (isReservedWord(z))
        return z.l;
    z.c = z.l;
    appendU(z);
    z.c = z.l;
    lastConsonant(z);
    return z.l;
}

private:

alias M = bool function(ref Z) @nogc nothrow @safe;

// The working string: cursor `c`, end `l`, backward limit `lb`, slice
// [bra, ket), and the "continue stemming noun suffixes" flag.
struct Z
{
    dchar[] b;
    size_t l, lb, c, bra, ket;
    bool cont;
}

immutable dstring vowel = "aeıioöuü"d;
immutable dstring U = "ıiuü"d;
// vowel harmony: the vowels an earlier syllable may hold for a suffix vowel
immutable dstring vowel1 = "aıou"d; // for 'a'
immutable dstring vowel2 = "eiöü"d; // for 'e'
immutable dstring vowel3 = "aı"d;   // for 'ı'
immutable dstring vowel4 = "ei"d;   // for 'i'
immutable dstring vowel5 = "ou"d;   // for 'o', 'u'
immutable dstring vowel6 = "öü"d;   // for 'ö', 'ü'

bool inG(dstring g, dchar ch) @nogc nothrow @safe pure
{
    foreach (x; g)
        if (x == ch)
            return true;
    return false;
}

// --- the cursor machine (backward unless noted) ---

size_t save(ref Z z) @nogc nothrow @safe { return z.l - z.c; }
void restore(ref Z z, size_t m) @nogc nothrow @safe { z.c = z.l - m; }

// The letter before the cursor is in `g`: step over it.
bool gB(ref Z z, dstring g) @nogc nothrow @safe
{
    if (z.c <= z.lb || !inG(g, z.b[z.c - 1]))
        return false;
    z.c--;
    return true;
}

// The letter before the cursor is NOT in `g`: step over it.
bool ngB(ref Z z, dstring g) @nogc nothrow @safe
{
    if (z.c <= z.lb || inG(g, z.b[z.c - 1]))
        return false;
    z.c--;
    return true;
}

bool chB(ref Z z, dchar ch) @nogc nothrow @safe
{
    if (z.c <= z.lb || z.b[z.c - 1] != ch)
        return false;
    z.c--;
    return true;
}

bool eqB(ref Z z, dstring s) @nogc nothrow @safe
{
    if (z.c < z.lb + s.length || z.b[z.c - s.length .. z.c] != s)
        return false;
    z.c -= s.length;
    return true;
}

// Move left until the letter before the cursor is in `g` (not over it).
bool gotoB(ref Z z, dstring g) @nogc nothrow @safe
{
    for (;;)
    {
        if (z.c > z.lb && inG(g, z.b[z.c - 1]))
            return true;
        if (z.c <= z.lb)
            return false;
        z.c--;
    }
}

// Longest entry of `list` ending at the cursor (moved before it).
bool amongB(ref Z z, scope const dstring[] list) @nogc nothrow @safe
{
    size_t bl = 0;
    bool found;
    foreach (s; list)
    {
        if (found && s.length <= bl)
            continue;
        if (z.c >= z.lb + s.length && z.b[z.c - s.length .. z.c] == s)
        {
            found = true;
            bl = s.length;
        }
    }
    if (found)
        z.c -= bl;
    return found;
}

// Replace [bra, ket) with `s`.
void sliceFrom(ref Z z, dstring s) @nogc nothrow @safe
{
    immutable cb = z.bra, ck = z.ket, old = ck - cb, len = s.length;
    immutable tail = z.l - ck;
    if (cb > ck || ck > z.l || cb + len + tail > z.b.length)
        return;
    if (len > old)
        foreach_reverse (i; 0 .. tail)
            z.b[cb + len + i] = z.b[ck + i];
    else if (len < old)
        foreach (i; 0 .. tail)
            z.b[cb + len + i] = z.b[ck + i];
    z.b[cb .. cb + len] = s[];
    z.l = z.l + len - old;
    if (z.c >= ck)
        z.c = z.c + len - old;
    else if (z.c > cb)
        z.c = cb;
    z.ket = cb + len;
}

void del(ref Z z) @nogc nothrow @safe { sliceFrom(z, ""d); }
void openK(ref Z z) @nogc nothrow @safe { z.ket = z.c; }  // [
void closeB(ref Z z) @nogc nothrow @safe { z.bra = z.c; } // ]
bool delHere(ref Z z) @nogc nothrow @safe { z.bra = z.c; del(z); return true; } // ] delete

// The first of `fs` that succeeds (the cursor restored before each try).
bool anyOf(ref Z z, scope const M[] fs...) @nogc nothrow @safe
{
    immutable m = save(z);
    foreach (f; fs)
    {
        if (f(z))
            return true;
        restore(z, m);
    }
    return false;
}

// `try f`: run f, restoring the cursor if it fails.
void tryIt(ref Z z, M f) @nogc nothrow @safe
{
    immutable m = save(z);
    if (!f(z))
        restore(z, m);
}

// --- conditions ---

// The suffix's vowel (the last one before the cursor) agrees with an earlier
// vowel of the word. Cursor unchanged.
bool checkVowelHarmony(ref Z z) @nogc nothrow @safe
{
    immutable m = save(z);
    scope (exit) restore(z, m);
    if (!gotoB(z, vowel))
        return false;
    immutable ch = z.b[z.c - 1];
    z.c--;
    switch (ch)
    {
    case 'a': return gotoB(z, vowel1);
    case 'e': return gotoB(z, vowel2);
    case 'ı': return gotoB(z, vowel3);
    case 'i': return gotoB(z, vowel4);
    case 'o', 'u': return gotoB(z, vowel5);
    case 'ö', 'ü': return gotoB(z, vowel6);
    default: return false;
    }
}

// Optional buffer consonant x before the suffix: either x preceded by a
// vowel (x is taken), or not x and the letter before that one is a vowel.
bool optConsonant(ref Z z, dchar x) @nogc nothrow @safe
{
    immutable m = save(z);
    if (chB(z, x) && z.c > z.lb && inG(vowel, z.b[z.c - 1]))
        return true;
    restore(z, m);
    if (z.c > z.lb && z.b[z.c - 1] == x)
        return false;
    return z.c >= z.lb + 2 && inG(vowel, z.b[z.c - 2]);
}

// Optional U vowel: either a U preceded by a consonant (U is taken), or not
// U and the letter before that one is a consonant.
bool optU(ref Z z) @nogc nothrow @safe
{
    immutable m = save(z);
    if (gB(z, U) && z.c > z.lb && !inG(vowel, z.b[z.c - 1]))
        return true;
    restore(z, m);
    if (z.c > z.lb && inG(U, z.b[z.c - 1]))
        return false;
    return z.c >= z.lb + 2 && !inG(vowel, z.b[z.c - 2]);
}

// --- suffix recognisers ---

bool possessives(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["mız", "miz", "muz", "müz",
        "nız", "niz", "nuz", "nüz", "m", "n"];
    return amongB(z, l) && optU(z);
}

bool sU(ref Z z) @nogc nothrow @safe
{
    return checkVowelHarmony(z) && gB(z, U) && optConsonant(z, 's');
}

bool lArI(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["leri", "ları"];
    return amongB(z, l);
}

bool yU(ref Z z) @nogc nothrow @safe
{
    return checkVowelHarmony(z) && gB(z, U) && optConsonant(z, 'y');
}

bool nU(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["nı", "ni", "nu", "nü"];
    return checkVowelHarmony(z) && amongB(z, l);
}

bool nUn(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["ın", "in", "un", "ün"];
    return checkVowelHarmony(z) && amongB(z, l) && optConsonant(z, 'n');
}

bool yA(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["a", "e"];
    return checkVowelHarmony(z) && amongB(z, l) && optConsonant(z, 'y');
}

bool nA(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["na", "ne"];
    return checkVowelHarmony(z) && amongB(z, l);
}

bool DA(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["da", "de", "ta", "te"];
    return checkVowelHarmony(z) && amongB(z, l);
}

bool ndA(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["nda", "nde"];
    return checkVowelHarmony(z) && amongB(z, l);
}

bool DAn(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["dan", "den", "tan", "ten"];
    return checkVowelHarmony(z) && amongB(z, l);
}

bool ndAn(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["ndan", "nden"];
    return checkVowelHarmony(z) && amongB(z, l);
}

bool ylA(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["la", "le"];
    return checkVowelHarmony(z) && amongB(z, l) && optConsonant(z, 'y');
}

bool ki(ref Z z) @nogc nothrow @safe { return eqB(z, "ki"d); }

bool ncA(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["ca", "ce"];
    return checkVowelHarmony(z) && amongB(z, l) && optConsonant(z, 'n');
}

bool yUm(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["ım", "im", "um", "üm"];
    return checkVowelHarmony(z) && amongB(z, l) && optConsonant(z, 'y');
}

bool sUn(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["sın", "sin", "sun", "sün"];
    return checkVowelHarmony(z) && amongB(z, l);
}

bool yUz(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["ız", "iz", "uz", "üz"];
    return checkVowelHarmony(z) && amongB(z, l) && optConsonant(z, 'y');
}

bool sUnUz(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["sınız", "siniz", "sunuz", "sünüz"];
    return amongB(z, l);
}

bool lAr(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["ler", "lar"];
    return checkVowelHarmony(z) && amongB(z, l);
}

bool nUz(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["nız", "niz", "nuz", "nüz"];
    return checkVowelHarmony(z) && amongB(z, l);
}

bool DUr(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["tır", "tir", "tur", "tür",
        "dır", "dir", "dur", "dür"];
    return checkVowelHarmony(z) && amongB(z, l);
}

bool cAsInA(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["casına", "cesine"];
    return amongB(z, l);
}

bool yDU(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = [
        "tım", "tim", "tum", "tüm", "dım", "dim", "dum", "düm",
        "tın", "tin", "tun", "tün", "dın", "din", "dun", "dün",
        "tık", "tik", "tuk", "tük", "dık", "dik", "duk", "dük",
        "tı", "ti", "tu", "tü", "dı", "di", "du", "dü"];
    return checkVowelHarmony(z) && amongB(z, l) && optConsonant(z, 'y');
}

// (does not fully obey vowel harmony)
bool ysA(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["sam", "san", "sak", "sem", "sen", "sek", "sa", "se"];
    return amongB(z, l) && optConsonant(z, 'y');
}

bool ymUs(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["mış", "miş", "muş", "müş"];
    return checkVowelHarmony(z) && amongB(z, l) && optConsonant(z, 'y');
}

bool yken(ref Z z) @nogc nothrow @safe
{
    return eqB(z, "ken"d) && optConsonant(z, 'y');
}

// --- nominal verb suffixes ---

bool sUnUzLArYUmSUnYUz(ref Z z) @nogc nothrow @safe
{
    return anyOf(z, &sUnUz, &lAr, &yUm, &sUn, &yUz);
}

// (sUnUz or lAr or yUm or sUn or yUz or true) ymUs
bool optPersonYmUs(ref Z z) @nogc nothrow @safe
{
    sUnUzLArYUmSUnYUz(z); // anyOf restores the cursor when none matches
    return ymUs(z);
}

bool nvAlt1(ref Z z) @nogc nothrow @safe
{
    return anyOf(z, &ymUs, &yDU, &ysA, &yken);
}

bool nvAlt2(ref Z z) @nogc nothrow @safe
{
    return cAsInA(z) && optPersonYmUs(z);
}

bool openDUrYDUYsAYmUs(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return anyOf(z, &DUr, &yDU, &ysA, &ymUs);
}

bool nvAlt3(ref Z z) @nogc nothrow @safe
{
    if (!lAr(z))
        return false;
    delHere(z);
    tryIt(z, &openDUrYDUYsAYmUs);
    z.cont = false;
    return true;
}

bool nvAlt4(ref Z z) @nogc nothrow @safe
{
    return nUz(z) && anyOf(z, &yDU, &ysA);
}

bool openYmUs(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return ymUs(z);
}

bool nvAlt5(ref Z z) @nogc nothrow @safe
{
    if (!anyOf(z, &sUnUz, &yUz, &sUn, &yUm))
        return false;
    delHere(z);
    tryIt(z, &openYmUs);
    return true;
}

bool openOptPersonYmUs(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return optPersonYmUs(z);
}

bool nvAlt6(ref Z z) @nogc nothrow @safe
{
    if (!DUr(z))
        return false;
    delHere(z);
    tryIt(z, &openOptPersonYmUs);
    return true;
}

bool nominalVerbSuffixes(ref Z z) @nogc nothrow @safe
{
    openK(z);
    z.cont = true;
    if (!anyOf(z, &nvAlt1, &nvAlt2, &nvAlt3, &nvAlt4, &nvAlt5, &nvAlt6))
        return false;
    delHere(z);
    return true;
}

// --- noun suffix chains ending in -ki ---

// [lAr] delete chainBeforeKi   (the chain's outcome is the result)
bool openLArDelChain(ref Z z) @nogc nothrow @safe
{
    openK(z);
    if (!lAr(z))
        return false;
    delHere(z);
    return chainBeforeKi(z);
}

bool lArDelTryChain(ref Z z) @nogc nothrow @safe
{
    if (!lAr(z))
        return false;
    delHere(z);
    tryIt(z, &chainBeforeKi);
    return true;
}

bool possDelTryLArChain(ref Z z) @nogc nothrow @safe
{
    if (!possessives(z))
        return false;
    delHere(z);
    tryIt(z, &openLArDelChain);
    return true;
}

// [ (lAr ] delete try(chain)) or (possessives ] delete try([lAr] delete chain))
bool kiAfterDA(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return anyOf(z, &lArDelTryChain, &possDelTryLArChain);
}

bool lArIDel(ref Z z) @nogc nothrow @safe
{
    if (!lArI(z))
        return false;
    delHere(z);
    return true;
}

bool openLArIDel(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return lArIDel(z);
}

// [possessives or sU] delete try([lAr] delete chain)
bool openPossSUDelTryLArChain(ref Z z) @nogc nothrow @safe
{
    openK(z);
    if (!anyOf(z, &possessives, &sU))
        return false;
    delHere(z);
    tryIt(z, &openLArDelChain);
    return true;
}

// [ (lArI ] delete) or ([possessives or sU] delete ...) or chain
bool kiAfterNUn(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return anyOf(z, &lArIDel, &openPossSUDelTryLArChain, &chainBeforeKi);
}

bool sUDelTryLArChain(ref Z z) @nogc nothrow @safe
{
    if (!sU(z))
        return false;
    delHere(z);
    tryIt(z, &openLArDelChain);
    return true;
}

bool kiDA(ref Z z) @nogc nothrow @safe
{
    if (!DA(z))
        return false;
    delHere(z);
    tryIt(z, &kiAfterDA);
    return true;
}

bool kiNUn(ref Z z) @nogc nothrow @safe
{
    if (!nUn(z))
        return false;
    delHere(z);
    tryIt(z, &kiAfterNUn);
    return true;
}

bool kiNdA(ref Z z) @nogc nothrow @safe
{
    return ndA(z) && anyOf(z, &lArIDel, &sUDelTryLArChain, &chainBeforeKi);
}

bool chainBeforeKi(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return ki(z) && anyOf(z, &kiDA, &kiNUn, &kiNdA);
}

// --- noun suffixes ---

bool openLAr(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return lAr(z);
}

// 1: [lAr] delete try(chain)
bool nsLAr(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return lArDelTryChain(z);
}

// 2: [ncA] delete try(...)
bool nsNcA(ref Z z) @nogc nothrow @safe
{
    openK(z);
    if (!ncA(z))
        return false;
    delHere(z);
    immutable m = save(z);
    if (!anyOf(z, &openLArIDel, &openPossSUDelTryLArChain, &openLArDelChain))
        restore(z, m);
    return true;
}

// 3: [ (ndA or nA) ((lArI ] delete) or (sU ] delete try(...)) or chain)
bool nsNdANA(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return anyOf(z, &ndA, &nA) && anyOf(z, &lArIDel, &sUDelTryLArChain, &chainBeforeKi);
}

// 4: [ (ndAn or nU) ((sU ] delete try(...)) or lArI)
bool nsNdAnNU(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return anyOf(z, &ndAn, &nU) && anyOf(z, &sUDelTryLArChain, &lArI);
}

// 5: [DAn] delete try([ (possessives ...) or (lAr ...) or chain)
bool afterDAn(ref Z z) @nogc nothrow @safe
{
    openK(z);
    return anyOf(z, &possDelTryLArChain, &lArDelTryChain, &chainBeforeKi);
}

bool nsDAn(ref Z z) @nogc nothrow @safe
{
    openK(z);
    if (!DAn(z))
        return false;
    delHere(z);
    tryIt(z, &afterDAn);
    return true;
}

// 6: [nUn or ylA] delete try(...)
bool nsNUnYlA(ref Z z) @nogc nothrow @safe
{
    openK(z);
    if (!anyOf(z, &nUn, &ylA))
        return false;
    delHere(z);
    immutable m = save(z);
    if (!anyOf(z, &openLArDelChain, &openPossSUDelTryLArChain, &chainBeforeKi))
        restore(z, m);
    return true;
}

// 7: [lArI] delete
bool nsLArI(ref Z z) @nogc nothrow @safe
{
    return openLArIDel(z);
}

// (possessives ] delete try([lAr)) or lAr
bool possTryOpenLArOrLAr(ref Z z) @nogc nothrow @safe
{
    immutable m = save(z);
    if (possessives(z))
    {
        delHere(z);
        tryIt(z, &openLAr);
        return true;
    }
    restore(z, m);
    return lAr(z);
}

// try([ (...) ] delete [ chain)
bool afterDAYUYA(ref Z z) @nogc nothrow @safe
{
    openK(z);
    if (!possTryOpenLArOrLAr(z))
        return false;
    delHere(z);
    return chainBeforeKi(z); // chain opens its own slice
}

// 9: [DA or yU or yA] delete try(...)
bool nsDAYUYA(ref Z z) @nogc nothrow @safe
{
    openK(z);
    if (!anyOf(z, &DA, &yU, &yA))
        return false;
    delHere(z);
    tryIt(z, &afterDAYUYA);
    return true;
}

// 10: [possessives or sU] delete try([lAr] delete chain)
bool nsPossSU(ref Z z) @nogc nothrow @safe
{
    return openPossSUDelTryLArChain(z);
}

bool nounSuffixes(ref Z z) @nogc nothrow @safe
{
    return anyOf(z, &nsLAr, &nsNcA, &nsNdANA, &nsNdAnNU, &nsDAn, &nsNUnYlA,
        &nsLArI, &chainBeforeKi, &nsDAYUYA, &nsPossSU);
}

// --- forward parts and postlude ---

// Drop leading apostrophes; truncate at the first apostrophe that has at
// least two letters before it (proper-noun suffixes: "türkiye'dir").
void removeProperNounSuffix(ref Z z) @nogc nothrow @safe
{
    size_t i = 0;
    while (i < z.l && z.b[i] == '\'')
        i++;
    if (i > 0)
    {
        foreach (j; i .. z.l)
            z.b[j - i] = z.b[j];
        z.l -= i;
    }
    foreach (j; 2 .. z.l)
        if (z.b[j] == '\'')
        {
            z.l = j;
            break;
        }
}

// At least two vowels.
bool moreThanOneSyllable(ref Z z) @nogc nothrow @safe
{
    size_t v = 0;
    foreach (ch; z.b[0 .. z.l])
        if (inG(vowel, ch) && ++v >= 2)
            return true;
    return false;
}

// "ad" or "soyad".
bool isReservedWord(ref Z z) @nogc nothrow @safe
{
    if (!eqB(z, "ad"d))
        return false;
    eqB(z, "soy"d);
    return z.c == z.lb;
}

// A stem ending in d or g most likely lost its U ("kedim" -> "ked"): append
// the U that harmonises with the stem's last vowel.
void appendU(ref Z z) @nogc nothrow @safe
{
    z.ket = z.bra = z.c;
    if (!chB(z, 'd') && !chB(z, 'g'))
        return;
    if (!gotoB(z, vowel))
        return;
    dstring u;
    switch (z.b[z.c - 1])
    {
    case 'a', 'ı': u = "ı"d; break;
    case 'e', 'i': u = "i"d; break;
    case 'o', 'u': u = "u"d; break;
    case 'ö', 'ü': u = "ü"d; break;
    default: return;
    }
    z.c--;
    sliceFrom(z, u);
}

// Final b/c/d/ğ -> p/ç/t/k.
void lastConsonant(ref Z z) @nogc nothrow @safe
{
    if (z.c <= z.lb)
        return;
    dstring r;
    switch (z.b[z.c - 1])
    {
    case 'b': r = "p"d; break;
    case 'c': r = "ç"d; break;
    case 'd': r = "t"d; break;
    case 'ğ': r = "k"d; break;
    default: return;
    }
    z.ket = z.c;
    z.bra = z.c - 1;
    sliceFrom(z, r);
}
