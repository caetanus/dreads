module dreads.stem.lithuanian;

// The Lithuanian Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/lithuanian/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemLithuanian(dchar[] b, size_t n) @nogc nothrow @safe
{
    Z z;
    z.b = b;
    z.l = n;
    markRegion(z);
    // fix_conflicts, step 1, fix_chdz, step 2 (repeated), fix_chdz, fix_gd.
    // (Snowball 3.1.0's final trailing-apostrophe removal is not in the
    // definition redis:8 ships, so it is left out.)
    z.c = z.l;
    replaceSuffix(z, conflicts, conflictsTo);
    z.c = z.l;
    deleteInR1(z, step1);
    z.c = z.l;
    replaceSuffix(z, chdz, chdzTo);
    z.c = z.l;
    while (deleteInR1(z, step2))
        z.c = z.l;
    z.c = z.l;
    replaceSuffix(z, chdz, chdzTo);
    z.c = z.l;
    replaceSuffix(z, gd, gdTo);
    return z.l;
}

private:

// The working string: cursor `c`, end `l`, slice [bra, ket), R1's start `p1`.
struct Z
{
    dchar[] b;
    size_t l, c, bra, ket, p1;
}

immutable dstring vowels = "aeiyouąęįųėū"d;

bool isV(dchar ch) @nogc nothrow @safe pure
{
    foreach (x; vowels)
        if (x == ch)
            return true;
    return false;
}

// R1 (p1): after the first non-vowel that follows a vowel. A leading 'a'
// prefix of words longer than 6 letters is skipped first ("a-liejus").
void markRegion(ref Z z) @nogc nothrow @safe
{
    z.p1 = z.l;
    size_t i = (z.l > 6 && z.b[0] == 'a') ? 1 : 0;
    while (i < z.l && !isV(z.b[i]))
        i++;
    if (i >= z.l)
        return;
    i++;
    while (i < z.l && isV(z.b[i]))
        i++;
    if (i >= z.l)
        return;
    z.p1 = i + 1;
}

// Longest entry of `list` ending at the cursor and not reaching before `lb`
// (cursor moved before it), or -1.
ptrdiff_t amongB(ref Z z, scope const dstring[] list, size_t lb) @nogc nothrow @safe
{
    ptrdiff_t best = -1;
    size_t bl = 0;
    foreach (i, s; list)
    {
        if (best >= 0 && s.length <= bl)
            continue;
        if (z.c >= lb + s.length && z.b[z.c - s.length .. z.c] == s)
        {
            best = cast(ptrdiff_t) i;
            bl = s.length;
        }
    }
    if (best >= 0)
        z.c -= bl;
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

// Delete the longest suffix of `list` lying wholly inside R1.
bool deleteInR1(ref Z z, scope const dstring[] list) @nogc nothrow @safe
{
    if (z.c < z.p1)
        return false;
    z.ket = z.c;
    if (amongB(z, list, z.p1) < 0)
        return false;
    z.bra = z.c;
    sliceFrom(z, ""d);
    return true;
}

// Replace the longest suffix of `from` (anywhere) with its `to` entry.
bool replaceSuffix(ref Z z, scope const dstring[] from, scope const dstring[] to) @nogc nothrow @safe
{
    z.ket = z.c;
    immutable i = amongB(z, from, 0);
    if (i < 0)
        return false;
    z.bra = z.c;
    sliceFrom(z, to[i]);
    return true;
}

// fix_conflicts: endings that look like verb forms but belong to nouns.
immutable dstring[] conflicts = ["aite", "aitės", "uotės", "uote", "ėjime",
    "esiu", "asius", "avime", "ojime", "okatės", "okate"];
immutable dstring[] conflictsTo = ["aitė", "aitė", "uotė", "uotė", "ėjimas",
    "esys", "asys", "avimas", "ojimas", "okatė", "okatė"];

// fix_chdz: č -> t, dž -> d.
immutable dstring[] chdz = ["č", "dž"];
immutable dstring[] chdzTo = ["t", "d"];

// fix_gd: gd -> g.
immutable dstring[] gd = ["gd"];
immutable dstring[] gdTo = ["g"];

// Step 1: noun, adjective and verb endings.
immutable dstring[] step1 = [
    "as", "ias", "is", "ys", "o", "io", "ui", "iui", "ą", "ią", "į", "u", "iu", "e", "yje",
    "y", "au", "i", "an", "ai", "iai", "ų", "ių", "ams", "am", "iams", "iam", "us", "ius",
    "ais", "iais", "uose", "iuose", "uos", "iuos", "uosna", "iuosna", "ysna", "asis", "aisi",
    "osi", "ųsi", "uisi", "ąsi", "usi", "esi", "uo", "a", "ia", "os", "ios", "oj", "oje",
    "ioje", "osna", "iosna", "om", "oms", "ioms", "omis", "iomis", "ose", "iose", "on", "ion",
    "ė", "ės", "ei", "ę", "ėj", "ėje", "ėms", "es", "ėmis", "ėse", "ėsna", "ėn", "aus", "iaus",
    "umi", "iumi", "uje", "iuje", "iau", "ūs", "ums", "umis", "un", "iun", "ies", "ens",
    "enio", "eniui", "enį", "imi", "eniu", "enyje", "ie", "enie", "enys", "ims", "enims",
    "enis", "imis", "enimis", "yse", "enyse", "iem", "iems", "ame", "iame", "uosi", "iuosi",
    "iesi", "asi", "iasi", "amės", "iamės", "at", "ate", "iat", "iate", "atės", "iatės", "isi",
    "im", "imės", "it", "ite", "ome", "ot", "ote", "ėjo", "ėjosi", "otės", "eisi", "ėsi", "ėm",
    "ėme", "ėmės", "ėt", "ėte", "ėtės", "ausi", "omės", "siu", "siuosi", "si", "siesi", "s",
    "ysis", "sim", "sime", "sit", "site", "čiau", "čiausi", "tum", "tumei", "tumeis",
    "tumeisi", "tųsi", "tumėm", "tumėme", "tumėmės", "tute", "tumėt", "tumėte", "tumėtės", "k",
    "ki", "kimės", "uoti", "iuoti", "auti", "iauti", "oti", "ioti", "ėti", "yti", "inti",
    "inėti", "enti", "telėti", "terėti", "ti", "ąs", "iąs", "įs", "tųs", "simės", "sitės",
    "kite",
    // -er- endings of the older definition that redis:8 ships ("sesers",
    // "seserį", ...; dropped from the published algorithm in Snowball 3.1.0)
    "ers", "eriai", "erį", "erimi", "eria", "eryje", "erie", "erys", "erų",
    "erims", "eryse"];

// Step 2: derivational suffixes (removed repeatedly).
immutable dstring[] step2 = [
    "ing", "išk", "ėt", "ot", "uot", "iuot", "yt", "iuk", "iul", "ėl", "yl", "učiuk", "uliuk",
    "utėait", "ok", "iok", "sv", "šv", "zgan", "op", "iop", "ain", "ykšt", "ykšč", "esn", "aus",
    "iaus", "ias", "oj", "ioj", "aj", "iaj", "ąj", "iąj", "uoj", "iuoj", "iej", "ųj", "iųj", "ies",
    "uos", "iuos", "ais", "iais", "os", "ios", "ąs", "iąs", "dav", "ant", "iant", "int", "ėj", "ę",
    "ėję", "ęs", "siant", "dam", "auj", "jam", "iau", "am"];
