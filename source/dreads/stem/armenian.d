module dreads.stem.armenian;

// The Armenian Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/armenian/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemArmenian(dchar[] b, size_t n) @nogc nothrow @safe
{
    auto z = M(b, n);
    // Regions: RV after the first vowel; R2 the usual (R1 of R1).
    size_t pV = n, p2 = n;
    if (z.gopastF(vowels))
    {
        pV = z.c;
        if (z.gopastF(vowels, false) && z.gopastF(vowels) && z.gopastF(vowels, false))
            p2 = z.c;
    }
    // Backwards, never reaching before RV: four suffix classes in turn.
    z.lb = pV;
    z.c = z.l;
    if (z.amongB(endings) >= 0 && p2 <= z.c) // an ending, in R2
        z.del();
    z.c = z.l;
    if (z.amongB(verbs) >= 0) // a verb suffix
        z.del();
    z.c = z.l;
    if (z.amongB(adjectives) >= 0) // an adjective suffix
        z.del();
    z.c = z.l;
    if (z.amongB(nouns) >= 0) // a noun suffix
        z.del();
    return z.l;
}

private:

immutable dstring vowels = "աէիօւեոը";

immutable dstring[] endings = [
    "ները", "ներն", "ների", "ներդ", "երից", "ներից", "երի", "երդ", "երն", "երը", "ներին",
    "ությանն", "ությանը", "ությանս", "ությանդ", "ության", "երին", "ին", "սա", "ոջ", "ից",
    "երով", "ներով", "երում", "ներում", "ուն", "ուդ", "վանս", "վանը", "վանդ", "անը",
    "անդ", "վան", "ոջը", "ոջս", "ոջդ", "ոց", "ուց", "ոջից", "ցից", "վից", "վի", "վով",
    "ով", "անով", "անում", "վանից", "ամբ", "ան", "ներ", "եր", "վա", "ը", "ն", "դ", "ց",
    "ի",
];

immutable dstring[] verbs = [
    "ում", "վում", "ալու", "ելու", "վել", "անալ", "ելուց", "ալուց", "ըալ", "ըել", "ալով",
    "ելով", "ալիս", "ելիս", "ենալ", "ացնալ", "եցնել", "ցնել", "նել", "ատել", "ոտել",
    "կոտել", "տել", "ված", "եցվել", "ացվել", "եցիր", "ացիր", "եցինք", "ացինք", "վեցիր",
    "վեցինք", "վեցիք", "վեցին", "ացրիր", "ացրեց", "ացրինք", "ացրիք", "ացրին", "եցիք",
    "ացիք", "եցին", "ացին", "ացար", "ացավ", "ացանք", "ացաք", "ացան", "վեցի", "ացրի",
    "եցար", "եցավ", "ցանք", "ցաք", "ցան", "ացա", "ացի", "եցա", "չել", "եցի", "ար", "ավ",
    "անք", "աք", "ան", "ալ", "ել", "եց", "աց", "վե", "ա",
];

immutable dstring[] adjectives = [
    "բար", "պես", "որէն", "ովին", "ակի", "լայն", "րորդ", "երորդ", "ական", "ալի", "կոտ",
    "եկեն", "որակ", "եղ", "վուն", "երեն", "արան", "են", "ավետ", "գին", "իվ", "ատ", "ին",
];

immutable dstring[] nouns = [
    "ածո", "անակ", "անօց", "արան", "արք", "պան", "ստան", "եղէն", "ենք", "իկ", "իչ", "իք",
    "մունք", "յակ", "յուն", "ոնք", "որդ", "ոց", "չեք", "վածք", "վոր", "ավոր", "ություն",
    "ուկ", "ուհի", "ույթ", "ույք", "ուստ", "ուս", "ցի", "ալիք", "անիք", "իլ", "իչք",
    "ունք", "գար", "ու", "ակ", "ան", "ք",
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
