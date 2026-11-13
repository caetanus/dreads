module dreads.stem.hindi;

// The Hindi Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/hindi/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// The algorithm ("A Lightweight Stemmer for Hindi", Ramanathan & Rao 2003, in
// Devanagari): remove the LONGEST suffix of the list that leaves at least one
// character. Suffixes marked "after a consonant" stand for a suffix whose
// leading implicit "a" lives in the preceding consonant: they only match when
// a consonant (itself not the first character) precedes them.

size_t stemHindi(dchar[] b, size_t n) @nogc nothrow @safe
{
    if (n < 1)
        return n;
    size_t best = 0;
    foreach (ref s; SUFFIXES)
    {
        immutable k = s.s.length;
        if (k <= best || k + 1 > n || b[n - k .. n] != s.s)
            continue;
        // The "after a consonant" form: the consonant must also lie past
        // the first character (the stem keeps at least one).
        if (s.afterConsonant && (n - k < 2 || !isConsonant(b[n - k - 1])))
            continue;
        best = k;
    }
    return n - best;
}

private:

// The consonant grouping: the letters, the nukta, and the precomposed
// letter+nukta characters.
bool isConsonant(dchar c) @nogc nothrow pure @safe
{
    return (c >= 0x0915 && c <= 0x0939)   // k .. h, incl. the nukta forms
        || c == 0x093C                    // nukta
        || (c >= 0x0958 && c <= 0x095F);  // precomposed letter + nukta
}

struct Suffix
{
    dstring s;
    bool afterConsonant;
}

// Transliteration used by the published definition (WX-like): names separated
// by spaces; a leading "_" marks the dependent vowel sign.
struct Def
{
    string name;
    dchar cp;
}

immutable Def[] DEFS = [
    Def("a", 0x0905), Def("A", 0x0906), Def("i", 0x0907), Def("I", 0x0908),
    Def("u", 0x0909), Def("U", 0x090A), Def("e", 0x090F), Def("o", 0x0913),
    Def("_A", 0x093E), Def("_i", 0x093F), Def("_I", 0x0940), Def("_u", 0x0941),
    Def("_U", 0x0942), Def("_e", 0x0947), Def("_o", 0x094B),
    Def("M", 0x0902), Def("Mh", 0x0901), Def("virama", 0x094D),
    Def("k", 0x0915), Def("g", 0x0917), Def("w", 0x0924), Def("n", 0x0928),
    Def("y", 0x092F), Def("r", 0x0930),
];

dstring tr(string spec) pure @safe // CTFE only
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

Suffix S(string spec) pure @safe { return Suffix(tr(spec), false); }
Suffix C(string spec) pure @safe { return Suffix(tr(spec), true); }

// Figure 3 of the paper, in Devanagari: each suffix with its leading vowel
// independent, then dependent, then the implicit-"a" forms.
static immutable Suffix[] SUFFIXES = [
    S("virama"), S("a"), S("A"), S("i"), S("I"), S("u"), S("U"), S("e"), S("o"),
    S("e M"), S("o M"), S("A M"), S("u A M"), S("u e M"), S("u o M"),
    S("A e M"), S("A o M"), S("i y _A M"), S("i y _o M"),
    S("A i y _A M"), S("A i y _o M"), S("A Mh"), S("i y _A Mh"),
    S("A i y _A Mh"), S("a w _A e M"), S("a w _A o M"), S("a n _A e M"),
    S("a n _A o M"), S("a w _A"), S("a w _I"), S("I M"), S("a w _I M"),
    S("a w _e"), S("A w _A"), S("A w _I"), S("A w _I M"), S("A w _e"),
    S("a n _A"), S("a n _I"), S("a n _e"), S("A n _A"), S("A n _e"),
    S("U M g _A"), S("U M g _I"), S("A U M g _A"), S("A U M g _I"),
    S("e M g _e"), S("e M g _I"), S("A e M g _e"), S("A e M g _I"),
    S("o g _e"), S("o g _I"), S("A o g _e"), S("A o g _I"),
    S("e g _A"), S("e g _I"), S("A e g _A"), S("A e g _I"),
    S("A y _A"), S("A e"), S("A I"), S("A I M"), S("i e"), S("A o"),
    S("A i e"), S("a k r"), S("A k r"),
    // dependent-vowel forms
    S("_A"), S("_i"), S("_I"), S("_u"), S("_U"), S("_e"), S("_o"),
    S("_e M"), S("_o M"), S("_A M"), S("_u A M"), S("_u e M"), S("_u o M"),
    S("_A e M"), S("_A o M"), S("_i y _A M"), S("_i y _o M"),
    S("_A i y _A M"), S("_A i y _o M"), S("_A Mh"), S("_i y _A Mh"),
    S("_A i y _A Mh"), S("_I M"), S("_A w _A"), S("_A w _I"), S("_A w _I M"),
    S("_A w _e"), S("_A n _A"), S("_A n _e"), S("_U M g _A"), S("_U M g _I"),
    S("_A U M g _A"), S("_A U M g _I"), S("_e M g _e"), S("_e M g _I"),
    S("_A e M g _e"), S("_A e M g _I"), S("_o g _e"), S("_o g _I"),
    S("_A o g _e"), S("_A o g _I"), S("_e g _A"), S("_e g _I"),
    S("_A e g _A"), S("_A e g _I"), S("_A y _A"), S("_A e"), S("_A I"),
    S("_A I M"), S("_i e"), S("_A o"), S("_A i e"), S("_A k r"),
    // suffixes with a leading implicit "a" (after a consonant)
    C("w _A e M"), C("w _A o M"), C("n _A e M"), C("n _A o M"),
    C("w _A"), C("w _I"), C("w _I M"), C("w _e"),
    C("n _A"), C("n _I"), C("n _e"), C("k r"),
];
