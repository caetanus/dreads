module dreads.stem.irish;

// The Irish Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/irish/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemIrish(dchar[] b, size_t n) @nogc nothrow @safe
{
    auto z = M(b, n);

    // Initial mutation: undo eclipsis, h-prothesis, lenition, contractions.
    switch (z.amongF(morphDel, morphFrom))
    {
    case 0:
        z.del();
        break;
    case 1:
        z.slice(morphTo[z.hit]);
        break;
    default:
        break;
    }

    // Regions (on the unmutated word): RV after the first vowel, then R1, R2.
    size_t pV = z.l, p1 = z.l, p2 = z.l;
    z.c = 0;
    if (z.gopastF(vowels))
    {
        pV = z.c;
        if (z.gopastF(vowels, false))
        {
            p1 = z.c;
            if (z.gopastF(vowels) && z.gopastF(vowels, false))
                p2 = z.c;
        }
    }

    // Backwards: a noun suffix, a derivational suffix, a verb suffix.
    z.c = z.l;
    switch (z.amongB(nounR1, nounR2))
    {
    case 0:
        if (p1 <= z.c)
            z.del();
        break;
    case 1:
        if (p2 <= z.c)
            z.del();
        break;
    default:
        break;
    }
    z.c = z.l;
    switch (z.amongB(derivR2, derivArc, derivGin, derivGraf, derivPaite, derivOid))
    {
    case 0:
        if (p2 <= z.c)
            z.del();
        break;
    case 1:
        z.slice("arc");
        break;
    case 2:
        z.slice("gin");
        break;
    case 3:
        z.slice("graf");
        break;
    case 4:
        z.slice("paite");
        break;
    case 5:
        z.slice("óid");
        break;
    default:
        break;
    }
    z.c = z.l;
    switch (z.amongB(verbRV, verbR1))
    {
    case 0:
        if (pV <= z.c)
            z.del();
        break;
    case 1:
        if (p1 <= z.c)
            z.del();
        break;
    default:
        break;
    }
    return z.l;
}

private:

immutable dstring vowels = "aeiouáéíóú";

// Initial mutations: deleted outright, or replaced (morphFrom[i] -> morphTo[i]).
immutable dstring[] morphDel = ["h-", "n-", "t-", "d'", "m'", "b'"];
immutable dstring[] morphFrom = [
    "d'fh", "sh", "mb", "gc", "nd", "bhf", "ng", "bp", "ts", "dt",
    "bh", "ch", "dh", "fh", "gh", "mh", "ph", "th",
];
immutable dstring[] morphTo = [
    "f", "s", "b", "c", "d", "f", "g", "p", "s", "t",
    "b", "c", "d", "f", "g", "m", "p", "t",
];

immutable dstring[] nounR1 = [
    "amh", "eamh", "abh", "eabh", "aibh", "ibh", "aimh", "imh",
    "aíocht", "íocht", "aíochta", "íochta",
];
immutable dstring[] nounR2 = ["ire", "irí", "aire", "airí"];

immutable dstring[] derivR2 = [
    "acht", "eacht", "ach", "each", "eachtúil", "eachta", "achtúil", "achta",
];
immutable dstring[] derivArc = ["arcacht", "arcachtaí", "arcachta"];
immutable dstring[] derivGin = ["gineach", "gineas", "ginis"];
immutable dstring[] derivGraf = ["grafaíoch", "grafaíocht", "grafaíochta", "grafaíochtaí"];
immutable dstring[] derivPaite = ["paite", "patach", "pataigh", "patacha"];
immutable dstring[] derivOid = ["óideach", "óideacha", "óidigh"];

immutable dstring[] verbRV = ["imid", "aimid", "ímid", "aímid", "faidh", "fidh"];
immutable dstring[] verbR1 = ["ain", "eadh", "adh", "áil", "tear", "tar"];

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
