module dreads.stem.arabic;

// The Arabic Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/arabic/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// Steps: guess noun/verb/definite from the prefix (Checks1); normalize
// (strip diacritics and kasheeda, map digits, unshape presentation forms);
// strip suffixes (verb, else noun, else alef maqsura); strip prefixes;
// normalize hamza forms.

size_t stemArabic(dchar[] b, size_t n) @nogc nothrow @safe
{
    Z z;
    z.b = b;
    z.l = n;
    bool isNoun = true, isVerb = true, isDefined = false;

    // do Checks1
    checks1(z, isNoun, isVerb, isDefined);
    z.c = 0;
    // do Normalize_pre
    normalizePre(z);
    z.c = 0;

    // backwards ( do ( verb suffixes or noun suffixes or alef maqsura ) )
    z.lb = z.c;
    z.c = z.l;
    {
        immutable m = z.l - z.c;
        if (!(isVerb && verbSuffixes(z)))
        {
            z.c = z.l - m;
            if (!(isNoun && nounSuffixes(z, isDefined)))
            {
                z.c = z.l - m;
                suffixAllAlefMaqsura(z);
            }
        }
    }
    z.c = z.lb;

    // do ( try Prefix_Step1  try Prefix_Step2  ( 3a or 3b(noun) or 3/4(verb) ) )
    {
        size_t m = z.c;
        if (!prefixStep1(z))
            z.c = m;
        m = z.c;
        if (!prefixStep2(z))
            z.c = m;
        m = z.c;
        if (!prefixStep3aNoun(z))
        {
            z.c = m;
            if (!(isNoun && prefixStep3bNoun(z)))
            {
                z.c = m;
                if (isVerb)
                {
                    immutable m2 = z.c;
                    if (!prefixStep3Verb(z))
                        z.c = m2;
                    prefixStep4Verb(z, isNoun, isVerb);
                }
            }
        }
    }
    z.c = 0;

    // do Normalize_post
    normalizePost(z);
    return z.l;
}

private:

// ---------------------------------------------------------------------------
// A minimal Snowball-style string machine: cursor c, limits lb .. l, slice
// bra .. ket. Backward-mode positions are saved relative to the end (l - c).

struct E
{
    dstring s;
    int tag; // > 0
}

struct Z
{
    dchar[] b;
    size_t l, c, lb, bra, ket;

@nogc nothrow @safe:

    bool eqF(dstring s)
    {
        if (l - c < s.length || b[c .. c + s.length] != s)
            return false;
        c += s.length;
        return true;
    }

    // Longest entry matching at c (forward); its tag, or 0.
    int amongF(const(E)[] a)
    {
        size_t best;
        int tag = 0;
        foreach (ref e; a)
        {
            immutable k = e.s.length;
            if (k <= l - c && (tag == 0 || k > best) && b[c .. c + k] == e.s)
            {
                best = k;
                tag = e.tag;
            }
        }
        if (tag)
            c += best;
        return tag;
    }

    // Longest entry ending at c (backward); its tag, or 0.
    int amongB(const(E)[] a)
    {
        size_t best;
        int tag = 0;
        foreach (ref e; a)
        {
            immutable k = e.s.length;
            if (k <= c - lb && (tag == 0 || k > best) && b[c - k .. c] == e.s)
            {
                best = k;
                tag = e.tag;
            }
        }
        if (tag)
            c -= best;
        return tag;
    }

    // Replace the slice bra .. ket with s (<-); the cursor follows.
    bool replace(scope const(dchar)[] s)
    {
        immutable old = ket - bra;
        immutable nl = l - old + s.length;
        if (nl > b.length)
            return false;
        if (s.length > old)
        {
            immutable d = s.length - old;
            for (size_t i = l; i > ket; i--)
                b[i - 1 + d] = b[i - 1];
        }
        else if (s.length < old)
        {
            immutable d = old - s.length;
            for (size_t i = ket; i < l; i++)
                b[i - d] = b[i];
        }
        foreach (i, ch; s)
            b[bra + i] = ch;
        if (c >= ket)
            c = c + s.length - old;
        else if (c > bra)
            c = bra;
        l = nl;
        ket = bra + s.length;
        return true;
    }

    bool del() { return replace(""d); }
}

// ---------------------------------------------------------------------------
// Letters (the published stringdefs).

enum : dchar
{
    o = 0x0621, ao = 0x0623, ao_ = 0x0625, aM = 0x0622, wo = 0x0624, yo = 0x0626,
    a = 0x0627, a_ = 0x0649, b_ = 0x0628, t_ = 0x0629, t = 0x062A,
    k = 0x0643, l_ = 0x0644, m_ = 0x0645, n_ = 0x0646, e = 0x0647, w = 0x0648,
    y = 0x064A, s_ = 0x0633, f = 0x0641,
}

// ---------------------------------------------------------------------------
// Checks: a definite-article-like prefix marks a defined noun.

static immutable E[] CHECKS1 = [
    E([b_, a, l_], 1), E([k, a, l_], 1), E([l_, l_], 2), E([a, l_], 2),
];

void checks1(ref Z z, ref bool isNoun, ref bool isVerb, ref bool isDefined) @nogc nothrow @safe
{
    z.bra = z.c;
    immutable tag = z.amongF(CHECKS1);
    z.ket = z.c;
    if ((tag == 1 && z.l > 4) || (tag == 2 && z.l > 3))
    {
        isNoun = true;
        isVerb = false;
        isDefined = true;
    }
}

// ---------------------------------------------------------------------------
// Normalize_pre: strip vocalization and kasheeda, map Arabic-Indic digits,
// and map presentation (shaped) forms and lam-alef ligatures to letters.

// The letter a shaped form FE80 .. FEF4 stands for; 0 if none.
dchar unshape(dchar c) @nogc nothrow pure @safe
{
    static immutable ushort[] RUNS = [
        // first shaped form, count, letter
        0xFE80, 1, 0x0621, 0xFE81, 2, 0x0622, 0xFE83, 2, 0x0623,
        0xFE85, 2, 0x0624, 0xFE87, 2, 0x0625, 0xFE89, 4, 0x0626,
        0xFE8D, 2, 0x0627, 0xFE8F, 4, 0x0628, 0xFE93, 2, 0x0629,
        0xFE95, 4, 0x062A, 0xFE99, 4, 0x062B, 0xFE9D, 4, 0x062C,
        0xFEA1, 4, 0x062D, 0xFEA5, 4, 0x062E, 0xFEA9, 2, 0x062F,
        0xFEAB, 2, 0x0630, 0xFEAD, 2, 0x0631, 0xFEAF, 2, 0x0632,
        0xFEB1, 4, 0x0633, 0xFEB5, 4, 0x0634, 0xFEB9, 4, 0x0635,
        0xFEBD, 4, 0x0636, 0xFEC1, 4, 0x0637, 0xFEC5, 4, 0x0638,
        0xFEC9, 4, 0x0639, 0xFECD, 4, 0x063A, 0xFED1, 4, 0x0641,
        0xFED5, 4, 0x0642, 0xFED9, 4, 0x0643, 0xFEDD, 4, 0x0644,
        0xFEE1, 4, 0x0645, 0xFEE5, 4, 0x0646, 0xFEE9, 4, 0x0647,
        0xFEED, 2, 0x0648, 0xFEEF, 2, 0x0649, 0xFEF1, 4, 0x064A,
    ];
    for (size_t i = 0; i < RUNS.length; i += 3)
        if (c >= RUNS[i] && c < RUNS[i] + RUNS[i + 1])
            return RUNS[i + 2];
    return 0;
}

void normalizePre(ref Z z) @nogc nothrow @safe
{
    // do repeat ( [substring] among (...) or next )
    while (z.c < z.l)
    {
        immutable ch = z.b[z.c];
        z.bra = z.c;
        z.ket = z.c + 1;
        dchar[2] rep;
        size_t rn = 1;
        if ((ch >= 0x064B && ch <= 0x0652) || ch == 0x0640)
            rn = 0; // vocalization, kasheeda: delete
        else if (ch >= 0x0660 && ch <= 0x0669)
            rep[0] = '0' + (ch - 0x0660);
        else if (ch >= 0xFEF5 && ch <= 0xFEFC)
        {
            // lam-alef ligatures: madda, hamza above, hamza below, plain
            static immutable dchar[4] SECOND = [aM, ao, ao_, a];
            rep[0] = l_;
            rep[1] = SECOND[(ch - 0xFEF5) / 2];
            rn = 2;
        }
        else if (auto u = unshape(ch))
            rep[0] = u;
        else
        {
            z.c++; // next
            continue;
        }
        z.c = z.ket;
        if (!z.replace(rep[0 .. rn]))
            z.c = z.ket; // no room to grow: leave the character
    }
}

// Normalize_post: the last hamza carrier becomes a bare hamza; the others
// become their carrier letter.
void normalizePost(ref Z z) @nogc nothrow @safe
{
    // do ( backwards ( [substring] among (...) ) )
    z.lb = z.c;
    z.c = z.l;
    z.ket = z.c;
    if (z.c > z.lb)
    {
        immutable ch = z.b[z.c - 1];
        if (ch == ao || ch == ao_ || ch == aM || ch == wo || ch == yo)
        {
            z.c--;
            z.bra = z.c;
            static immutable dstring HAMZA = [o];
            z.replace(HAMZA);
        }
    }
    z.c = z.lb;
    // do repeat ( [substring] among (...) or next )
    for (; z.c < z.l; z.c++)
    {
        dchar ch = z.b[z.c];
        if (ch == ao || ch == ao_ || ch == aM)
            z.b[z.c] = a;
        else if (ch == wo)
            z.b[z.c] = w;
        else if (ch == yo)
            z.b[z.c] = y;
    }
}

// ---------------------------------------------------------------------------
// Prefixes (forward mode, at the cursor).

static immutable E[] PREFIX1 = [
    E([ao, ao], 1), E([ao, aM], 2), E([ao, wo], 3), E([ao, a], 4), E([ao, ao_], 5),
];

bool prefixStep1(ref Z z) @nogc nothrow @safe
{
    z.bra = z.c;
    immutable tag = z.amongF(PREFIX1);
    if (!tag)
        return false;
    z.ket = z.c;
    if (!(z.l > 3))
        return false;
    static immutable dstring[6] TO = ["", [ao], [aM], [ao], [a], [ao_]];
    return z.replace(TO[tag]);
}

static immutable E[] PREFIX2 = [E([f], 1), E([w], 1)];

bool prefixStep2(ref Z z) @nogc nothrow @safe
{
    z.bra = z.c;
    if (!z.amongF(PREFIX2))
        return false;
    z.ket = z.c;
    if (!(z.l > 3))
        return false;
    if (z.c < z.l && z.b[z.c] == a) // not '{a}'
        return false;
    return z.del();
}

bool prefixStep3aNoun(ref Z z) @nogc nothrow @safe
{
    z.bra = z.c;
    immutable tag = z.amongF(CHECKS1);
    if (!tag)
        return false;
    z.ket = z.c;
    if (!(tag == 1 ? z.l > 5 : z.l > 4))
        return false;
    return z.del();
}

static immutable E[] PREFIX3B = [E([b_, a], 1), E([b_], 2), E([b_, b_], 3), E([k, k], 4)];

bool prefixStep3bNoun(ref Z z) @nogc nothrow @safe
{
    z.bra = z.c;
    immutable tag = z.amongF(PREFIX3B);
    if (!tag)
        return false;
    z.ket = z.c;
    final switch (tag)
    {
    case 1:
        return true; // "ba": not a valid verb prefix, just succeed
    case 2:
        return z.l > 3 && z.del();
    case 3:
        static immutable dstring B = [b_];
        return z.l > 3 && z.replace(B);
    case 4:
        static immutable dstring K = [k];
        return z.l > 3 && z.replace(K);
    }
}

static immutable E[] PREFIX3V = [E([s_, y], 1), E([s_, t], 2), E([s_, n_], 3), E([s_, ao], 4)];

bool prefixStep3Verb(ref Z z) @nogc nothrow @safe
{
    z.bra = z.c;
    immutable tag = z.amongF(PREFIX3V);
    if (!tag)
        return false;
    z.ket = z.c;
    if (!(z.l > 4))
        return false;
    static immutable dstring[5] TO = ["", [y], [t], [n_], [ao]];
    return z.replace(TO[tag]);
}

static immutable E[] PREFIX4V = [E([y, s_, t], 1), E([n_, s_, t], 1), E([t, s_, t], 1)];

bool prefixStep4Verb(ref Z z, ref bool isNoun, ref bool isVerb) @nogc nothrow @safe
{
    z.bra = z.c;
    if (!z.amongF(PREFIX4V))
        return false;
    z.ket = z.c;
    if (!(z.l > 4))
        return false;
    isVerb = true;
    isNoun = false;
    static immutable dstring AST = [a, s_, t];
    return z.replace(AST);
}

// ---------------------------------------------------------------------------
// Suffixes (backward mode). Each is "[substring] among ( ... ($(len ..) delete) )":
// the tag of the longest match is its minimum word length.

bool suffix(ref Z z, const(E)[] list) @nogc nothrow @safe
{
    z.ket = z.c;
    immutable minLen = z.amongB(list);
    if (!minLen)
        return false;
    z.bra = z.c;
    if (z.l < minLen)
        return false;
    return z.del();
}

// (len > N is written as minimum N + 1.)
static immutable E[] NOUN1A = [
    E([y], 4), E([k], 4), E([e], 4),
    E([n_, a], 5), E([k, m_], 5), E([e, a], 5), E([e, n_], 5), E([e, m_], 5),
    E([k, m_, a], 6), E([e, m_, a], 6),
];
static immutable E[] NOUN1B = [E([n_], 6)];
static immutable E[] NOUN2A = [E([a], 5), E([y], 5), E([w], 5)];
static immutable E[] NOUN2B = [E([a, t], 5)];
static immutable E[] NOUN2C1 = [E([t], 4)];
static immutable E[] NOUN2C2 = [E([t_], 4)];
static immutable E[] NOUN3 = [E([y], 3)];
static immutable E[] VERB1 = [
    E([e], 4), E([k], 4),
    E([n_, y], 5), E([n_, a], 5), E([e, a], 5), E([e, m_], 5), E([e, n_], 5),
    E([k, m_], 5), E([k, n_], 5),
    E([e, m_, a], 6), E([k, m_, a], 6), E([k, m_, w], 6),
];
static immutable E[] VERB2A = [
    E([t], 4), E([a], 4), E([n_], 4), E([y], 4),
    E([n_, a], 5), E([t, a], 5), E([t, n_], 5),
    E([a, n_], 6), E([w, n_], 6), E([y, n_], 6),
    E([t, m_, a], 6),
];
static immutable E[] VERB2B = [E([w, a], 5), E([t, m_], 5)];
static immutable E[] VERB2C = [E([w], 4), E([t, m_, w], 6)];

bool next(ref Z z) @nogc nothrow @safe
{
    if (z.c <= z.lb)
        return false;
    z.c--;
    return true;
}

// ( (atleast 1 Verb_Step1) (Verb_Step2a or Verb_Step2c or next) )
//   or Verb_Step2b or Verb_Step2a
bool verbSuffixes(ref Z z) @nogc nothrow @safe
{
    immutable m = z.l - z.c;
    if (suffix(z, VERB1))
    {
        for (;;)
        {
            immutable m2 = z.l - z.c;
            if (!suffix(z, VERB1))
            {
                z.c = z.l - m2;
                break;
            }
        }
        immutable m3 = z.l - z.c;
        if (suffix(z, VERB2A))
            return true;
        z.c = z.l - m3;
        if (suffix(z, VERB2C))
            return true;
        z.c = z.l - m3;
        if (next(z))
            return true;
    }
    z.c = z.l - m;
    if (suffix(z, VERB2B))
        return true;
    z.c = z.l - m;
    if (suffix(z, VERB2A))
        return true;
    z.c = z.l - m;
    return false;
}

// try ( Step2c2
//       or (not is_defined Step1a (Step2a or Step2b or Step2c1 or next))
//       or (Step1b (Step2a or Step2b or Step2c1))
//       or (not is_defined Step2a)
//       or Step2b )
// Noun_Step3
bool nounSuffixes(ref Z z, bool isDefined) @nogc nothrow @safe
{
    immutable m = z.l - z.c;
    if (!nounTry(z, isDefined, m))
        z.c = z.l - m;
    return suffix(z, NOUN3);
}

bool nounTry(ref Z z, bool isDefined, size_t m) @nogc nothrow @safe
{
    if (suffix(z, NOUN2C2))
        return true;
    z.c = z.l - m;
    if (!isDefined && suffix(z, NOUN1A))
    {
        immutable m2 = z.l - z.c;
        if (suffix(z, NOUN2A))
            return true;
        z.c = z.l - m2;
        if (suffix(z, NOUN2B))
            return true;
        z.c = z.l - m2;
        if (suffix(z, NOUN2C1))
            return true;
        z.c = z.l - m2;
        if (next(z))
            return true;
    }
    z.c = z.l - m;
    if (suffix(z, NOUN1B))
    {
        immutable m2 = z.l - z.c;
        if (suffix(z, NOUN2A))
            return true;
        z.c = z.l - m2;
        if (suffix(z, NOUN2B))
            return true;
        z.c = z.l - m2;
        if (suffix(z, NOUN2C1))
            return true;
    }
    z.c = z.l - m;
    if (!isDefined && suffix(z, NOUN2A))
        return true;
    z.c = z.l - m;
    return suffix(z, NOUN2B);
}

// A final alef maqsura is read as a yeh (spelling error).
bool suffixAllAlefMaqsura(ref Z z) @nogc nothrow @safe
{
    z.ket = z.c;
    if (z.c <= z.lb || z.b[z.c - 1] != a_)
        return false;
    z.c--;
    z.bra = z.c;
    static immutable dstring Y = [y];
    return z.replace(Y);
}
