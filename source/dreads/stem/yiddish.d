module dreads.stem.yiddish;

// The Yiddish Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/yiddish/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemYiddish(dchar[] b, size_t n) @nogc nothrow @safe
{
    auto z = M(b, n);
    prelude(z);
    size_t p1 = z.l;
    markRegions(z, p1);
    z.c = z.l;
    standardSuffix(z, p1);
    return z.l;
}

private:

// Pre-processing: ligatures (װ ױ ײ), final forms to normal ones, no niked.
void prelude(ref M z) @nogc nothrow @safe
{
    size_t pos = 0;
    while (pos < z.l)
    {
        z.c = pos;
        immutable g = z.amongF(digraphs, finals);
        bool ok = g == 1;
        if (g == 0) // not before a melupm (וּ) / khirik (יִ)
            ok = !(z.c < z.l && z.b[z.c] == (z.hit == 0 ? 'ּ' : 'ִ'));
        if (!ok)
        {
            pos++;
            continue;
        }
        z.slice(g == 0 ? ligatures[z.hit] : normals[z.hit]);
        pos = z.c;
    }
    size_t k = 0;
    foreach (i; 0 .. z.l)
        if (!has(niked, z.b[i]))
            z.b[k++] = z.b[i];
    z.l = k;
}

// P1: past a leading ge- (→ "GE") or a verbal prefix followed by ge-/tsu-
// (→ "GE"/"TSU"), then after three consonants, or after the first vowel up to
// the next non-vowel; at least 3 letters past the prefixes.
void markRegions(ref M z, ref size_t p1) @nogc nothrow @safe
{
    z.c = 0;
    if (z.eqF("גע"))
    {
        z.bra = 0;
        z.ket = z.c;
        immutable t = z.c;
        // (Not gelt-/gebn-. Snowball 3.0 also keeps a bare "גע"; redis:8's
        // older revision does not, stemming it to "".)
        immutable keep = z.eqF("לט") || z.eqF("בנ");
        z.c = t;
        if (keep)
            z.c = 0;
        else
            z.slice("GE");
    }
    immutable s = z.c;
    if (z.amongF(prefixes) >= 0)
    {
        immutable t = z.c;
        bool ok = false;
        foreach (e; tsuVerbs)
            if (z.eqF(e))
            {
                ok = z.c == z.l; // "oys-tsugn": no TSU
                break;
            }
        z.c = t;
        if (!ok)
            ok = z.eqF("געבנ"); // "avek-gebn": no GE
        z.c = t;
        if (!ok && z.eqF("גע"))
        {
            z.bra = t;
            z.ket = z.c;
            z.slice("GE");
            ok = true;
        }
        if (!ok && z.eqF("צו"))
        {
            z.bra = t;
            z.ket = z.c;
            z.slice("TSU");
            ok = true;
        }
        if (!ok)
            z.c = s;
    }
    if (z.l - z.c < 3)
        return;
    immutable x = z.c + 3;
    z.amongF(cons3); // (non-Hebraic three-consonant clusters skipped)
    immutable t = z.c;
    if (z.inF(consonants) && z.inF(consonants) && z.inF(consonants))
    {
        p1 = z.c;
        return;
    }
    z.c = t;
    if (!z.gopastF(vowels))
        return;
    while (z.c < z.l && has(vowels, z.b[z.c]))
        z.c++;
    if (z.c >= z.l)
        return;
    p1 = z.c;
    if (p1 < x)
        p1 = x;
}

void standardSuffix(ref M z, size_t p1) @nogc nothrow @safe
{
    // First pass: inflections, participles (irregular ones to their stem),
    // noun endings, superlatives.
    switch (z.amongB(g0, ie, ies, eneEnds, t, tEnds, etEnds, irregularFrom, nounEnds, os, ist))
    {
    case 0, 4, 6, 8: // plain endings in R1
        if (p1 <= z.c)
            z.del();
        break;
    case 1: // -ie stays
        break;
    case 2: // -ies -> -ie
        if (p1 <= z.c)
            z.slice("יע");
        break;
    case 3: // -ene etc.; an irregular participle stem before it is restored
        if (p1 <= z.c)
        {
            z.del();
            if (z.amongB(participleFrom) >= 0)
                z.slice(participleTo[z.hit]);
        }
        break;
    case 5: // -tn, -te, ...: as if -t; -(ge)brakht -> -breng
        if (p1 <= z.c)
            z.del();
        else
            z.slice("ט");
        z.ket = z.c;
        if (z.eqB("בראכ"))
        {
            z.eqB("גע");
            z.bra = z.c;
            z.slice("ברענג");
        }
        break;
    case 7: // irregular past participles
        z.slice(irregularTo[z.hit]);
        break;
    case 9: // Hebraic plural -os -> -h
        if (p1 <= z.c)
            z.slice("ה");
        break;
    case 10: // -ist, but -gist/-shist keep their -is
        immutable s = z.c;
        if (z.eqB("ג") || z.eqB("ש"))
        {
            if (p1 <= z.c + 3)
                z.slice("יס");
        }
        else if (p1 <= s)
        {
            z.c = s;
            z.del();
        }
        break;
    default:
        break;
    }

    // Second pass: noun endings again; diminutive -l after a consonant.
    z.c = z.l;
    switch (z.amongB(noun2, lamed))
    {
    case 0:
        if (p1 <= z.c)
            z.del();
        break;
    case 1:
        if (p1 <= z.c && z.inB(consonants))
            z.del();
        break;
    default:
        break;
    }

    // Third pass: adjective endings and the present participle -(e)ndik.
    z.c = z.l;
    if (z.amongB(adjEnds, adjKeep) == 0 && p1 <= z.c)
        z.del();

    // Finally drop every GE / TSU marker.
    z.c = z.l;
    while (z.c > 0)
    {
        z.ket = z.c;
        if (z.eqB("GE") || z.eqB("TSU"))
        {
            z.bra = z.c;
            z.del();
        }
        else
            z.c--;
    }
}

immutable dstring niked = "ְֱֲֳִֵֶַָֹֻּֿׁׂ";
immutable dstring vowels = "אויעױײ";
immutable dstring consonants = "בגדהזחטכלמנסףפצקרשתךםןץװ";

immutable dstring[] digraphs = ["וו", "וי", "יי"], ligatures = ["װ", "ױ", "ײ"];
immutable dstring[] finals = ["ך", "ם", "ן", "ף", "ץ"], normals = ["כ", "מ", "נ", "פ", "צ"];
immutable dstring[] ie = ["יע"], ies = ["יעס"], t = ["ט"], os = ["ות"], ist = ["יסט"];
immutable dstring[] lamed = ["ל"];

immutable dstring[] prefixes = [
    "אדורכ", "דורכ", "אהינ", "אהער", "אװעק", "מיט", "אנטקעגנ", "אקעגנ", "אנידער", "אראפ",
    "ארױס", "ארױפ", "ארומ", "ארײנ", "ארונטער", "אריבער", "נאכ", "פארבײ", "אהײמ", "אפיר",
    "פארױס", "פונאנדער", "צוזאמענ", "צונױפ", "צוריק", "אױס", "אױפ", "אומ", "אונטער",
    "איבער", "אײנ", "אנ", "אפ", "בײ", "פאר", "צו", "אנט", "בא", "דער", "צע",
];
immutable dstring[] cons3 = [
    "שפר", "שטר", "שטש", "דזש",
];
immutable dstring[] tsuVerbs = [
    "צוגנ", "צוקט", "צוקנ",
];
immutable dstring[] g0 = [
    "ערס", "ענ", "נס", "ענערס", "עס", "ע", "נ", "ס", "עמ", "ער",
];
immutable dstring[] eneEnds = [
    "ענע", "ענעמ", "ענער", "ענס",
];
immutable dstring[] tEnds = [
    "טנ", "טע", "טער", "טס", "טנס", "טענע", "טענעמ", "טענער",
];
immutable dstring[] etEnds = [
    "עט", "עטנ", "עטס", "עטע", "עטער",
];
immutable dstring[] nounEnds = [
    "ונג", "הײט", "קײט", "יקײט", "שאפט", "יזמ", "יזמענ", "ימ", "עלעכ", "עלע", "לעכ",
    "עלעס", "עלענ", "יסטנ", "סטו", "סטער", "סטע", "סטנ", "סט",
];
immutable dstring[] noun2 = [
    "ונג", "הײט", "קײט", "יקײט", "שאפט",
];
immutable dstring[] adjEnds = [
    "יג", "יק", "יש", "ניק", "דיק", "נדיק", "ענדיק",
];
immutable dstring[] adjKeep = [
    "בליק", "גליק",
];
immutable dstring[] participleFrom = [
    "גאנג", "נומ", "מיט", "ביט", "ביס", "װיז", "טריב", "ליט", "קליב", "ריב", "ריס",
    "שװיג", "שמיס", "שניט", "שריב", "בונד", "װוטש", "זונג", "טרונק", "צװונג", "שלונג",
    "בױג", "הױב", "פארלױר", "שטאנ", "שװױר",
];
immutable dstring[] participleTo = [
    "גײ", "נעמ", "מײד", "בײט", "בײס", "װײז", "טרײב", "לײט", "קלײב", "רײב", "רײס", "שװײג",
    "שמײס", "שנײד", "שרײב", "בינד", "װיטש", "זינג", "טרינק", "צװינג", "שלינג", "בײג",
    "הײב", "פארליר", "שטײ", "שװער",
];
immutable dstring[] irregularFrom = [
    "גײנ", "גאנגענ", "נומענ", "שריבנ", "GEמיטנ", "GEביטנ", "GEביסנ", "װיזנ", "טריבנ",
    "GEליטנ", "קליבנ", "ריבנ", "GEריסנ", "שװיגנ", "שמיסנ", "שניטנ", "בונדנ", "װוטשנ",
    "זונגנ", "טרונקנ", "צװונגנ", "שלונגנ", "בױגנ", "הױבנ", "פארלױרנ", "שטאנענ", "שװױרנ",
    "בראכט",
];
immutable dstring[] irregularTo = [
    "גײ", "גײ", "נעמ", "שרײב", "מײד", "בײט", "בײס", "װײז", "טרײב", "לײט", "קלײב", "רײב",
    "רײס", "שװײג", "שמײס", "שנײד", "בינד", "װיטש", "זינג", "טרינק", "צװינג", "שלינג",
    "בײג", "הײב", "פארליר", "שטײ", "שװער", "ברענג",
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
