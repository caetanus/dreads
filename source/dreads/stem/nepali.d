module dreads.stem.nepali;

// The Nepali Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/nepali/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// Three suffix categories, all removed from the word's end: category 1 once,
// then repeatedly (category 2 optionally, category 3 required) until
// category 3 finds nothing.

size_t stemNepali(dchar[] b, size_t n) @nogc nothrow @safe
{
    n = removeCategory1(b, n);
    // repeat ( do remove_category_2  remove_category_3 )
    for (;;)
    {
        n = removeCategory2(b, n);
        immutable k = longest(b, n, CAT3);
        if (k == NONE)
            break;
        n -= CAT3[k].length; // delete
    }
    return n;
}

private:

enum size_t NONE = size_t.max;

bool endsWith(const dchar[] b, size_t n, dstring s) @nogc nothrow pure @safe
{
    return s.length <= n && b[n - s.length .. n] == s;
}

// The index of the longest entry of `list` that ends b[0 .. n], or NONE.
size_t longest(const dchar[] b, size_t n, const dstring[] list) @nogc nothrow pure @safe
{
    size_t best = NONE;
    foreach (i, s; list)
        if (endsWith(b, n, s) && (best == NONE || s.length > list[best].length))
            best = i;
    return best;
}

// Category 1: case markers and postpositions. The "ko/kaa/ki/kii/kai" group
// is kept when an "e" (letter or vowel sign) precedes it.
size_t removeCategory1(const dchar[] b, size_t n) @nogc nothrow @safe
{
    size_t k1 = longest(b, n, CAT1_DELETE), k2 = longest(b, n, CAT1_KA);
    immutable l1 = k1 == NONE ? 0 : CAT1_DELETE[k1].length;
    immutable l2 = k2 == NONE ? 0 : CAT1_KA[k2].length;
    if (l1 == 0 && l2 == 0)
        return n;
    if (l1 > l2)
        return n - l1;
    immutable at = n - l2; // the among's longest match is in the ka group
    if (at > 0 && (b[at - 1] == dle || b[at - 1] == dvse))
        return n;
    return at;
}

// Category 2: a final candrabindu/anusvara after "yau/cau/nau/the", or a
// final "ai" sign after "tra" — only the final mark goes.
size_t removeCategory2(const dchar[] b, size_t n) @nogc nothrow @safe
{
    if (n == 0)
        return n;
    immutable last = b[n - 1];
    if (last == dsc || last == dsa)
    {
        foreach (s; CAT2_NASAL_AFTER)
            if (endsWith(b, n - 1, s))
                return n - 1;
    }
    else if (last == dvsai && endsWith(b, n - 1, CAT2_AI_AFTER))
        return n - 1;
    return n;
}

struct Def
{
    string name;
    dchar cp;
}

immutable Def[] DEFS = [
    Def("dsc", 0x0901), Def("dsa", 0x0902), Def("dli", 0x0907), Def("dlii", 0x0908),
    Def("dle", 0x090F), Def("dlka", 0x0915), Def("dlkha", 0x0916), Def("dlg", 0x0917),
    Def("dlc", 0x091B), Def("dlta", 0x0924), Def("dltha", 0x0925), Def("dld", 0x0926),
    Def("dln", 0x0928), Def("dlpa", 0x092A), Def("dlpha", 0x092B), Def("dlb", 0x092D),
    Def("dlm", 0x092E), Def("dly", 0x092F), Def("dlr", 0x0930), Def("dll", 0x0932),
    Def("dlv", 0x0935), Def("dls", 0x0938), Def("dlh", 0x0939), Def("dvsaa", 0x093E),
    Def("dvsi", 0x093F), Def("dvsii", 0x0940), Def("dvsu", 0x0941), Def("dvsuu", 0x0942),
    Def("dvse", 0x0947), Def("dvsai", 0x0948), Def("dvso", 0x094B), Def("dvsau", 0x094C),
    Def("dsv", 0x094D),
];

enum dchar dsc = 0x0901, dsa = 0x0902, dle = 0x090F, dvse = 0x0947, dvsai = 0x0948;

// Names separated by spaces -> code points (CTFE only).
dstring tr(string spec) pure @safe
{
    dstring r;
    size_t i = 0;
    while (i < spec.length)
    {
        while (i < spec.length && spec[i] == ' ')
            i++;
        size_t j = i;
        while (j < spec.length && spec[j] != ' ')
            j++;
        if (j > i)
        {
            bool found = false;
            foreach (d; DEFS)
                if (d.name == spec[i .. j])
                {
                    r ~= d.cp;
                    found = true;
                }
            assert(found, spec[i .. j]);
        }
        i = j;
    }
    return r;
}

dstring[] trs(string[] specs) pure @safe
{
    dstring[] r;
    foreach (s; specs)
        r ~= tr(s);
    return r;
}

static immutable dstring[] CAT1_DELETE = trs([
    "dlm dvsaa dlr dsv dlpha dlta", "dld dsv dlv dvsaa dlr dvsaa", "dls dsc dlg dvsai",
    "dls dsa dlg", "dls dsc dlg", "dll dvsaa dli", "dll dvsaa dlii", "dlpa dlc dvsi",
    "dll dvse", "dlr dlta", "dlm dvsai", "dlm dvsaa",
]);

static immutable dstring[] CAT1_KA = trs([
    "dlka dvso", "dlka dvsaa", "dlka dvsi", "dlka dvsii", "dlka dvsai",
]);

static immutable dstring[] CAT2_NASAL_AFTER = trs([
    "dly dvsau", "dlc dvsau", "dln dvsau", "dltha dvse",
]);

static immutable dstring CAT2_AI_AFTER = tr("dlta dsv dlr");

static immutable dstring[] CAT3 = trs([
    "dltha dvsi dli dls dsv", "dlh dvsu dln dvse dlc", "dlh dvsu dln dsv dlc",
    "dln dvse dlc dls dsv", "dln dvse dlc dln dsv", "dli dle dlka dvsii",
    "dli dle dlka dvsaa", "dli dle dlka dvso", "dvsi dle dlka dvsii",
    "dvsi dle dlka dvsaa", "dvsi dle dlka dvso", "dli dlc dln dsv",
    "dvsi dlc dln dsv", "dli dlc dls dsv", "dvsi dlc dls dsv", "dle dlc dln dsv",
    "dvse dlc dln dsv", "dle dlc dls dsv", "dvse dlc dls dsv", "dlc dvsi dln dsv",
    "dlc dvse dls dsv", "dlc dsv dly dvsau", "dltha dvsi dln dsv",
    "dltha dvsi dly dvso", "dltha dvsi dly dvsau", "dltha dvsi dls dsv",
    "dltha dsv dly dvso", "dltha dsv dly dvsau", "dld dvsi dly dvso",
    "dld dvse dlkha dvsi", "dld dvse dlkha dvsii", "dll dvsaa dln dsv",
    "dlm dvsaa dltha dvsi", "dln dvse dlka dvsai", "dln dvse dlka dvsaa",
    "dln dvse dlka dvso", "dln dvse dlc dvsau", "dlh dvso dls dsv",
    "dli dln dsv dlc", "dvsi dln dsv dlc", "dln dvse dlc dvsu", "dli dlc dvsau",
    "dvsi dlc dvsau", "dli dls dsv", "dvsi dls dsv", "dvsi dly dvso", "dli dly dvso",
    "dle dlka dvsaa", "dvse dlka dvsaa", "dle dlka dvsii", "dvse dlka dvsii",
    "dle dlka dvsai", "dvse dlka dvsai", "dle dlka dvso", "dvse dlka dvso",
    "dle dlc dvsu", "dvse dlc dvsu", "dle dlc dvsau", "dvse dlc dvsau",
    "dlc dln dsv", "dlc dls dsv", "dltha dvsi dle", "dlpa dlr dsv", "dlb dly dvso",
    "dlh dlr dvsu", "dlh dlr dvsuu", "dvsi dld dvsaa", "dli dld dvsaa",
    "dvsi dld dvso", "dli dld dvso", "dvsi dld dvsai", "dli dld dvsai",
    "dln dvse dlc", "dli dlc", "dvsi dlc", "dle dlc", "dvse dlc", "dlc dvsu",
    "dlc dvse", "dlc dvsau", "dltha dvsii", "dltha dvse", "dld dvsaa", "dld dvsii",
    "dld dvsai", "dld dvso", "dln dvsu", "dln dvse", "dly dvso", "dly dvsau", "dlc",
]);
