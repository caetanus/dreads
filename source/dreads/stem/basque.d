module dreads.stem.basque;

// The Basque Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/basque/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemBasque(dchar[] b, size_t n) @nogc nothrow @safe
{
    auto z = M(b, n);
    size_t pV = n, p1 = n, p2 = n;
    markRegions(z, pV, p1, p2);

    // Backwards: repeatedly strip verbal suffixes (aditzak), then nominal
    // ones (izenak), then one adjectival suffix (adjetiboak). A rule that
    // keeps its suffix still moves the cursor before it.
    z.c = z.l;
    for (;;) // aditzak
    {
        immutable save = z.l - z.c;
        bool ok = true;
        switch (z.amongB(aditzakRV, aditzakR2, aditzakKeep))
        {
        case 0:
            ok = pV <= z.c;
            if (ok)
                z.del();
            break;
        case 1:
            ok = p2 <= z.c;
            if (ok)
                z.del();
            break;
        case 2:
            break;
        default:
            ok = false;
        }
        if (!ok)
        {
            z.c = z.l - save;
            break;
        }
    }
    for (;;) // izenak
    {
        immutable save = z.l - z.c;
        bool ok = true;
        switch (z.amongB(izenakRV, izenakR2, izenakR1, izenakKeep,
                joka, trako, minutuko))
        {
        case 0:
            ok = pV <= z.c;
            if (ok)
                z.del();
            break;
        case 1:
            ok = p2 <= z.c;
            if (ok)
                z.del();
            break;
        case 2:
            ok = p1 <= z.c;
            if (ok)
                z.del();
            break;
        case 3:
            break;
        case 4:
            z.slice("jok");
            break;
        case 5:
            z.slice("tra");
            break;
        case 6:
            z.slice("minutu");
            break;
        default:
            ok = false;
        }
        if (!ok)
        {
            z.c = z.l - save;
            break;
        }
    }
    switch (z.amongB(adjetiboakRV, zlea)) // adjetiboak
    {
    case 0:
        if (pV <= z.c)
            z.del();
        break;
    case 1:
        z.slice("z");
        break;
    default:
        break;
    }
    return z.l;
}

private:

immutable dstring vowels = "aeiou";
immutable dstring[] joka = ["joka"], trako = ["trako"], minutuko = ["minutuko"], zlea = ["zlea"];

// pV as in the Spanish stemmer; p1, p2 the usual R1, R2.
void markRegions(ref M z, ref size_t pV, ref size_t p1, ref size_t p2) @nogc nothrow @safe
{
    bool ok = false;
    if (z.inF(vowels)) // vowel first: after the next vowel / consonant
    {
        immutable s = z.c;
        ok = z.inF(vowels, false) && z.gopastF(vowels);
        if (!ok)
        {
            z.c = s;
            ok = z.inF(vowels) && z.gopastF(vowels, false);
        }
    }
    if (!ok)
    {
        z.c = 0;
        if (z.inF(vowels, false)) // consonant first
        {
            immutable s = z.c;
            ok = z.inF(vowels, false) && z.gopastF(vowels);
            if (!ok)
            {
                z.c = s;
                ok = z.inF(vowels) && z.c < z.l;
                if (ok)
                    z.c++;
            }
        }
    }
    if (ok)
        pV = z.c;
    z.c = 0;
    if (z.gopastF(vowels) && z.gopastF(vowels, false))
    {
        p1 = z.c;
        if (z.gopastF(vowels) && z.gopastF(vowels, false))
            p2 = z.c;
    }
}

immutable dstring[] aditzakRV = [
    "le", "la", "tzaile", "aldatu", "atu", "tzailea", "taile", "tailea", "pera", "gale",
    "galea", "gura", "kura", "kor", "korra", "or", "orra", "tun", "tuna", "gaitz",
    "gaitza", "kaitz", "kaitza", "ezin", "ezina", "tezin", "tezina", "errez", "erreza",
    "karri", "karria", "tzaga", "tzaka", "tzake", "tzeke", "ez", "eza", "tzez", "keta",
    "eta", "etan", "pen", "pena", "tze", "atze", "kuntza", "kunde", "kundea", "kune",
    "kunea", "kuna", "kera", "era", "kizun", "kizuna", "dura", "tura", "men", "mena",
    "go", "ago", "tio", "taldi", "taldia", "aldi", "aldia", "gune", "gunea", "bide",
    "bidea", "pide", "pidea", "gai", "gaia", "ki", "kin", "rekin", "kina", "kari",
    "karia", "ari", "tari", "etari", "gailu", "gailua", "kide", "kidea", "ide", "idea",
    "du", "ka", "kan", "an", "ean", "tu", "lari", "tatu", "rean", "tarazi", "arazi",
    "tzat", "bera", "dako",
];

immutable dstring[] aditzakR2 = [
    "garri", "garria", "tza",
];

immutable dstring[] aditzakKeep = [
    "atseden", "arabera", "baditu",
];

immutable dstring[] izenakRV = [
    "ari", "aria", "bizia", "kari", "karia", "lari", "laria", "tari", "taria", "zain",
    "zaina", "tzain", "tzaina", "zale", "zalea", "tzale", "tzalea", "aizun", "orde",
    "ordea", "burua", "ohi", "ohia", "kintza", "gintzo", "gintzu", "tzu", "tzua", "tzo",
    "tzoa", "kuntza", "talde", "taldea", "eria", "keria", "teria", "di", "za", "ada",
    "tara", "etara", "tra", "ta", "tegi", "tegia", "keta", "z", "zko", "zkoa", "ti",
    "tia", "tsu", "tsua", "zu", "zua", "bera", "pera", "zto", "ztoa", "asi", "asia",
    "gile", "gilea", "estu", "estua", "larri", "larria", "nahi", "nahia", "koi", "koia",
    "oi", "oia", "goi", "min", "mina", "dun", "duna", "duru", "durua", "duri", "duria",
    "os", "osa", "oso", "osoa", "ar", "ara", "tar", "dar", "dara", "tiar", "tiara",
    "liar", "liara", "gabe", "gabea", "kabe", "kabea", "ga", "ge", "kada", "tasun",
    "tasuna", "asun", "asuna", "go", "mendu", "mendua", "mentu", "mentua", "mendi",
    "mendia", "zio", "zioa", "zino", "zinoa", "zione", "zionea", "ezia", "degi", "degia",
    "egi", "egia", "toki", "tokia", "leku", "lekua", "gintza", "alde", "aldea", "kalde",
    "kaldea", "gune", "gunea", "une", "unea", "una", "pe", "pea", "gibel", "gibela",
    "ondo", "ondoa", "arte", "artea", "aurre", "aurrea", "etxe", "etxea", "ola", "ontzi",
    "ontzia", "gela", "denda", "taldi", "taldia", "aldi", "aldia", "te", "tea", "zaro",
    "zaroa", "taro", "taroa", "oro", "oroa", "aro", "aroa", "ero", "eroa", "eroz",
    "eroza", "ka", "kan", "kana", "tako", "etako", "takoa", "kote", "kotea", "tzar",
    "tzarra", "handi", "handia", "kondo", "kondoa", "skila", "no", "noa", "ño", "ñoa",
    "ska", "xka", "zka", "tila", "to", "toa", "tto", "ttoa", "txo", "txoa", "txu",
    "txua", "anda", "anga", "urren", "urrena", "gai", "gaia", "gei", "geia", "eme",
    "emea", "kume", "kumea", "sa", "ko", "eko", "koa", "ena", "enea", "ne", "nea", "kor",
    "korra", "ez", "eza", "eta", "etan", "ki", "kia", "kin", "kina", "tu", "tua", "du",
    "dua", "ek", "tarik", "tariko", "tan", "ordu", "ordua", "oste", "ostea", "tzara",
    "ra", "antza", "behar", "ro", "giro", "ak", "zp", "ket", "kail", "kaila", "ail",
    "kirri", "kirria", "ngo", "ngoa", "ñi", "sko", "sta", "koitz", "koitza", "na",
    "garren", "garrena", "kera", "gerren", "gerrena", "garna", "kide", "tz", "tuko",
];

immutable dstring[] izenakR2 = [
    "ora", "garri", "garria", "or", "buru", "ren", "tza",
];

immutable dstring[] izenakR1 = [
    "tzen", "ten", "en", "tatu",
];

immutable dstring[] izenakKeep = [
    "zehar", "geldi", "igaro", "aurka",
];

immutable dstring[] adjetiboakRV = [
    "era", "ero", "go", "tate", "tade", "date", "dade", "keria", "ki", "to", "ro", "la",
    "gi", "larik", "lanik", "ik", "ztik", "rik",
];

// --- A tiny Snowball-style machine over code points: the word is
// `b[0 .. l]`, the cursor `c` moves within `lb .. l`, `bra .. ket` is the
// slice an edit replaces.
struct M
{
    dchar[] b;
    size_t l, c, lb, bra, ket;
    size_t hit; // index, within its group, of the literal `among` matched

nothrow @nogc @safe:

    // A literal right after (forward) / right before (backward) the cursor.
    bool eqF(dstring s)
    {
        if (l - c < s.length || b[c .. c + s.length] != s)
            return false;
        c += s.length;
        return true;
    }

    bool eqB(dstring s)
    {
        if (c - lb < s.length || b[c - s.length .. c] != s)
            return false;
        c -= s.length;
        return true;
    }

    // One code point in (`want`) / out of (`!want`) grouping `g`.
    bool inF(dstring g, bool want = true)
    {
        if (c >= l || has(g, b[c]) != want)
            return false;
        c++;
        return true;
    }

    bool inB(dstring g, bool want = true)
    {
        if (c <= lb || has(g, b[c - 1]) != want)
            return false;
        c--;
        return true;
    }

    // gopast: move just past the next code point in / out of `g`.
    bool gopastF(dstring g, bool want = true)
    {
        foreach (i; c .. l)
            if (has(g, b[i]) == want)
            {
                c = i + 1;
                return true;
            }
        return false;
    }

    // [substring] among(...): the longest literal of all `groups` at the
    // cursor; sets the slice and `hit`, returns the group's index (-1: none).
    int amongF(scope const(dstring[])[] groups...)
    {
        int gi = -1;
        size_t best = 0;
        foreach (i, grp; groups)
            foreach (j, s; grp)
                if ((gi < 0 || s.length > best) && l - c >= s.length && b[c .. c + s.length] == s)
                {
                    gi = cast(int) i;
                    best = s.length;
                    hit = j;
                }
        if (gi >= 0)
        {
            bra = c;
            c += best;
            ket = c;
        }
        return gi;
    }

    int amongB(scope const(dstring[])[] groups...)
    {
        int gi = -1;
        size_t best = 0;
        foreach (i, grp; groups)
            foreach (j, s; grp)
                if ((gi < 0 || s.length > best) && c - lb >= s.length && b[c - s.length .. c] == s)
                {
                    gi = cast(int) i;
                    best = s.length;
                    hit = j;
                }
        if (gi >= 0)
        {
            ket = c;
            c -= best;
            bra = c;
        }
        return gi;
    }

    // <- s: replace the slice, shifting the tail; the cursor follows.
    void slice(dstring s)
    {
        immutable old = ket - bra;
        if (l - old + s.length > b.length)
            return; // (no room: left alone)
        immutable after = c >= ket, inside = !after && c > bra;
        if (s.length > old)
            foreach_reverse (i; ket .. l)
                b[i + s.length - old] = b[i];
        else if (s.length < old)
            foreach (i; ket .. l)
                b[i - (old - s.length)] = b[i];
        b[bra .. bra + s.length] = s[];
        l = l - old + s.length;
        if (after)
            c = c - old + s.length;
        else if (inside)
            c = bra;
        ket = bra + s.length;
    }

    void del()
    {
        slice(""d);
    }
}

bool has(dstring g, dchar ch) @nogc nothrow @safe pure
{
    foreach (x; g)
        if (x == ch)
            return true;
    return false;
}
