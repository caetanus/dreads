module dreads.stem.hungarian;

// The Hungarian Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/hungarian/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// R1 follows the variant that keeps R1 from starting inside a digraph (the
// one stock redis:8 ships): after "vowel ... first consonant", a following
// cs/gy/ly/ny/sz/ty/zs/dzs is skipped whole.

size_t stemHungarian(dchar[] b, size_t n) @nogc nothrow @safe
{
    Z z;
    z.b = b;
    z.l = n;
    markRegions(z);
    // Steps 1 .. 9, each tried once from the end of the word.
    z.lb = 0;
    static immutable Step[9] steps = [&instrum, &cases, &caseSpecial,
        &caseOther, &factive, &owned, &singOwner, &plurOwner, &plural];
    foreach (st; steps)
    {
        z.c = z.l;
        st(z);
    }
    return z.l;
}

private:

alias Step = bool function(ref Z) @nogc nothrow @safe;

// The working string: cursor `c`, end `l`, backward limit `lb`, slice
// [bra, ket), and R1's start `p1`.
struct Z
{
    dchar[] b;
    size_t l, lb, c, bra, ket, p1;
}

immutable dstring vowels = "aeiouáéíóöőúüű"d;

bool isV(dchar ch) @nogc nothrow @safe pure
{
    foreach (x; vowels)
        if (x == ch)
            return true;
    return false;
}

// Longest entry of `list` ending at the cursor (moved before it), or -1.
ptrdiff_t amongB(ref Z z, scope const dstring[] list) @nogc nothrow @safe
{
    ptrdiff_t best = -1;
    size_t bl = 0;
    foreach (i, s; list)
    {
        if (s.length <= bl && best >= 0)
            continue;
        if (z.c < z.lb + s.length)
            continue;
        if (z.b[z.c - s.length .. z.c] == s)
        {
            best = cast(ptrdiff_t) i;
            bl = s.length;
        }
    }
    if (best >= 0)
        z.c -= bl;
    return best;
}

// Longest entry of `list` starting at the cursor (moved past it), or -1.
ptrdiff_t amongF(ref Z z, scope const dstring[] list) @nogc nothrow @safe
{
    ptrdiff_t best = -1;
    size_t bl = 0;
    foreach (i, s; list)
    {
        if (s.length <= bl && best >= 0)
            continue;
        if (z.c + s.length > z.l)
            continue;
        if (z.b[z.c .. z.c + s.length] == s)
        {
            best = cast(ptrdiff_t) i;
            bl = s.length;
        }
    }
    if (best >= 0)
        z.c += bl;
    return best;
}

// Replace [bra, ket) with `s`.
void sliceFrom(ref Z z, dstring s) @nogc nothrow @safe
{
    immutable cb = z.bra, ck = z.ket, old = ck - cb, len = s.length;
    immutable tail = z.l - ck;
    if (cb + len + tail > z.b.length)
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

// R1: after the first consonant when the word starts with a vowel (a digraph
// there counts whole), else after the first vowel; empty if neither.
void markRegions(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] digraphs = ["cs", "gy", "ly", "ny", "sz", "ty", "zs", "dzs"];
    z.p1 = z.l;
    z.c = 0;
    if (z.l > 0 && isV(z.b[0]))
    {
        size_t i = 1;
        while (i < z.l && isV(z.b[i]))
            i++;
        if (i < z.l)
        {
            z.c = i;
            if (amongF(z, digraphs) < 0)
                z.c++;
            z.p1 = z.c;
            return;
        }
    }
    foreach (i; 0 .. z.l)
        if (isV(z.b[i]))
        {
            z.p1 = i + 1;
            return;
        }
}

// Find the longest suffix of `list`, set the slice over it; true if found
// and inside R1.
ptrdiff_t suffixR1(ref Z z, scope const dstring[] list) @nogc nothrow @safe
{
    z.ket = z.c;
    immutable i = amongB(z, list);
    if (i < 0)
        return -1;
    z.bra = z.c;
    if (z.c < z.p1)
        return -1;
    return i;
}

// Ends (at the cursor) with a double consonant?
bool isDouble(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] dbl = ["bb", "cc", "ccs", "dd", "ff", "gg", "ggy",
        "jj", "kk", "ll", "lly", "mm", "nn", "nny", "pp", "rr", "ss", "ssz",
        "tt", "tty", "vv", "zz", "zzs"];
    immutable c = z.c;
    immutable ok = amongB(z, dbl) >= 0;
    z.c = c;
    return ok;
}

// Drop the first letter of the double consonant before the cursor.
void undouble(ref Z z) @nogc nothrow @safe
{
    if (z.c < z.lb + 2)
        return;
    z.ket = z.c - 1;
    z.bra = z.c - 2;
    z.c = z.bra;
    sliceFrom(z, ""d);
}

// Step 1: instrumental -al/-el after a double consonant.
bool instrum(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["al", "el"];
    if (suffixR1(z, l) < 0 || !isDouble(z))
        return false;
    sliceFrom(z, ""d);
    undouble(z);
    return true;
}

// Step 2: frequent cases; then a final á/é becomes a/e (in R1).
bool cases(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["ban", "ben", "ba", "be", "ra", "re",
        "nak", "nek", "val", "vel", "tól", "től", "ról", "ről", "ból", "ből",
        "hoz", "hez", "höz", "nál", "nél", "ig", "at", "et", "ot", "öt", "ért",
        "képp", "képpen", "kor", "ul", "ül", "vá", "vé", "onként", "enként",
        "anként", "ként", "en", "on", "an", "ön", "n", "t"];
    if (suffixR1(z, l) < 0)
        return false;
    sliceFrom(z, ""d);
    // v_ending
    static immutable dstring[] v = ["á", "é"];
    immutable i = suffixR1(z, v);
    if (i < 0)
        return true;
    sliceFrom(z, i == 0 ? "a"d : "e"d);
    return true;
}

// Step 3: -án/-ánként -> a, -én -> e.
bool caseSpecial(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["én", "án", "ánként"];
    immutable i = suffixR1(z, l);
    if (i < 0)
        return false;
    sliceFrom(z, i == 0 ? "e"d : "a"d);
    return true;
}

// Step 4: -astul/-estül/-stul/-stül deleted, -ástul -> a, -éstül -> e.
bool caseOther(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["astul", "estül", "stul", "stül", "ástul", "éstül"];
    immutable i = suffixR1(z, l);
    if (i < 0)
        return false;
    sliceFrom(z, i < 4 ? ""d : i == 4 ? "a"d : "e"d);
    return true;
}

// Step 5: factive -á/-é after a double consonant.
bool factive(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["á", "é"];
    if (suffixR1(z, l) < 0 || !isDouble(z))
        return false;
    sliceFrom(z, ""d);
    undouble(z);
    return true;
}

// Step 6: owned.
bool owned(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["oké", "öké", "aké", "eké", "ké", "éi", "é",
        "áké", "áéi", "éké", "ééi", "éé"];
    static immutable dstring[] r = ["", "", "", "", "", "", "",
        "a", "a", "e", "e", "e"];
    immutable i = suffixR1(z, l);
    if (i < 0)
        return false;
    sliceFrom(z, r[i]);
    return true;
}

// Step 7: singular owner.
bool singOwner(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["ünk", "unk", "nk", "juk", "jük", "uk", "ük",
        "em", "om", "am", "m", "od", "ed", "ad", "öd", "d", "ja", "je", "a", "e", "o",
        "ánk", "ájuk", "ám", "ád", "á",
        "énk", "éjük", "ém", "éd", "é"];
    immutable i = suffixR1(z, l);
    if (i < 0)
        return false;
    sliceFrom(z, i < 21 ? ""d : i < 26 ? "a"d : "e"d);
    return true;
}

// Step 8: plural owner.
bool plurOwner(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["jaim", "jeim", "aim", "eim", "im",
        "jaid", "jeid", "aid", "eid", "id", "jai", "jei", "ai", "ei", "i",
        "jaink", "jeink", "eink", "aink", "ink", "jaitok", "jeitek", "aitok",
        "eitek", "itek", "jeik", "jaik", "aik", "eik", "ik",
        "áim", "áid", "ái", "áink", "áitok", "áik",
        "éim", "éid", "éi", "éink", "éitek", "éik"];
    immutable i = suffixR1(z, l);
    if (i < 0)
        return false;
    sliceFrom(z, i < 30 ? ""d : i < 36 ? "a"d : "e"d);
    return true;
}

// Step 9: plural.
bool plural(ref Z z) @nogc nothrow @safe
{
    static immutable dstring[] l = ["ák", "ék", "ök", "ok", "ek", "ak", "k"];
    immutable i = suffixR1(z, l);
    if (i < 0)
        return false;
    sliceFrom(z, i == 0 ? "a"d : i == 1 ? "e"d : ""d);
    return true;
}
