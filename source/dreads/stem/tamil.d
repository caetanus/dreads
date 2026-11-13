module dreads.stem.tamil;

// The Tamil Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/tamil/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// Steps: fix the ending; then (words longer than 4) remove question and
// pronoun prefixes, question suffixes, "um", common word endings, case
// markers (vetrumai urupukal), plural, command suffixes, and tense suffixes
// (repeatedly) — most followed by fixing the ending again.

size_t stemTamil(dchar[] b, size_t n) @nogc nothrow @safe
{
    T t;
    t.z.b = b;
    t.z.l = n;
    t.foundVetrumaiUrupu = false;
    t.fixEnding();
    t.z.c = 0;
    if (!t.hasMinLength())
        return t.z.l;
    t.removeQuestionPrefixes();
    t.z.c = 0;
    t.removePronounPrefixes();
    t.z.c = 0;
    t.removeQuestionSuffixes();
    t.z.c = 0;
    t.removeUm();
    t.z.c = 0;
    t.removeCommonWordEndings();
    t.z.c = 0;
    t.removeVetrumaiUrupukal();
    t.z.c = 0;
    t.removePluralSuffix();
    t.z.c = 0;
    t.removeCommandSuffixes();
    t.z.c = 0;
    // remove_tense_suffixes: repeat remove_tense_suffix
    foreach (_; 0 .. LOOP_CAP)
    {
        t.z.c = 0;
        if (!t.removeTenseSuffix())
            break;
    }
    return t.z.l;
}

private:

enum LOOP_CAP = 1000; // a bound on Snowball's `repeat` (never reached)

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

    bool eqB(dstring s)
    {
        if (c - lb < s.length || b[c - s.length .. c] != s)
            return false;
        c -= s.length;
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

    // Enter backward mode over lb = c .. l; leave it restoring c = lb.
    void enterB() { lb = c; c = l; }
    void leaveB() { c = lb; }
}

// ---------------------------------------------------------------------------
// Letters (the published stringdefs) and the among lists.

struct Def
{
    string name;
    dchar cp;
}

immutable Def[] DEFS = [
    Def("aytham", 0x0B83),
    Def("a", 0x0B85), Def("aa", 0x0B86), Def("i", 0x0B87), Def("ii", 0x0B88),
    Def("u", 0x0B89), Def("uu", 0x0B8A), Def("e", 0x0B8E), Def("ee", 0x0B8F),
    Def("ai", 0x0B90), Def("o", 0x0B92), Def("oo", 0x0B93), Def("au", 0x0B94),
    Def("ka", 0x0B95), Def("nga", 0x0B99), Def("ca", 0x0B9A), Def("ja", 0x0B9C),
    Def("nya", 0x0B9E), Def("tta", 0x0B9F), Def("nna", 0x0BA3), Def("ta", 0x0BA4),
    Def("tha", 0x0BA4), Def("na", 0x0BA8), Def("nnna", 0x0BA9), Def("pa", 0x0BAA),
    Def("ma", 0x0BAE), Def("ya", 0x0BAF), Def("ra", 0x0BB0), Def("rra", 0x0BB1),
    Def("la", 0x0BB2), Def("lla", 0x0BB3), Def("llla", 0x0BB4), Def("zha", 0x0BB4),
    Def("va", 0x0BB5), Def("sha", 0x0BB6), Def("ssa", 0x0BB7), Def("sa", 0x0BB8),
    Def("ha", 0x0BB9),
    Def("vs_aa", 0x0BBE), Def("vs_i", 0x0BBF), Def("vs_ii", 0x0BC0),
    Def("vs_u", 0x0BC1), Def("vs_uu", 0x0BC2), Def("vs_e", 0x0BC6),
    Def("vs_ee", 0x0BC7), Def("vs_ai", 0x0BC8), Def("vs_o", 0x0BCA),
    Def("vs_oo", 0x0BCB), Def("vs_au", 0x0BCC), Def("pulli", 0x0BCD),
    Def("au_lmark", 0x0BD7),
];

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
                if (!found && d.name == spec[i .. j])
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

// An among list: entries "name name ..." sharing a tag (CTFE only).
E[] L(int tag, string[] specs...) pure @safe
{
    E[] r;
    foreach (s; specs)
        r ~= E(tr(s), tag);
    return r;
}

static immutable dstring PULLI = tr("pulli");
static immutable dstring MA_PULLI = tr("ma pulli");
static immutable dstring LLA_PULLI = tr("lla pulli");
static immutable dstring LA_PULLI = tr("la pulli");
static immutable dstring TTA_U = tr("tta vs_u");
static immutable dstring U_NGA_PULLI = tr("vs_u nga pulli");
static immutable dstring VS_I = tr("vs_i");
static immutable dstring VS_AI = tr("vs_ai");
static immutable dstring MA = tr("ma");
static immutable dstring CA = tr("ca");
static immutable dstring E_ = tr("e");
static immutable dstring U_MA_PULLI = tr("vs_u ma pulli");
static immutable dstring I_NNNA_PULLI = tr("vs_i nnna pulli");

// The vowel signs used by the "not preceded by a vowel sign" tests.
static immutable E[] VOWEL_SIGNS = L(1, "vs_aa", "vs_i", "vs_ii", "vs_e", "vs_ee",
    "vs_u", "vs_uu", "vs_ai");
static immutable E[] VOWEL_SIGNS_PULLI = VOWEL_SIGNS ~ L(1, "pulli");
static immutable E[] HARD = L(1, "ka", "ca", "tta", "tha", "pa", "rra");
static immutable E[] SOFT_MEDIAL = L(1, "ya", "ra", "la", "va", "zha", "lla",
    "nya", "nna", "na", "ma", "nnna");
static immutable E[] PREFIX_CONS = L(1, "ka", "ca", "tha", "va", "na", "pa", "ma",
    "ya", "nga", "nya");
static immutable E[] VOWELS = L(1, "a", "aa", "i", "ii", "u", "uu", "e", "ee", "ai",
    "o", "oo", "au");

// ---------------------------------------------------------------------------

struct T
{
    Z z;
    bool foundVetrumaiUrupu, foundAMatch;

@nogc nothrow @safe:

    bool hasMinLength() { return z.l > 4; }

    // fix_va_start: a word-initial "vo/voo/vu/vuu" becomes the vowel.
    static immutable E[] VA_START = L(1, "va vs_oo") ~ L(2, "va vs_o")
        ~ L(3, "va vs_u") ~ L(4, "va vs_uu");

    bool fixVaStart()
    {
        z.bra = z.c;
        immutable tag = z.amongF(VA_START);
        if (!tag)
            return false;
        z.ket = z.c;
        static immutable dstring[5] TO = ["", tr("oo"), tr("o"), tr("u"), tr("uu")];
        return z.replace(TO[tag]);
    }

    // fix_ending: one repair of the word's ending (signal: was one fixed?).
    static immutable E[] FIX = L(1, "na pulli", "na pulli ta", "na pulli ta pulli")
        ~ L(2, "ya pulli")
        ~ L(3, "tta pulli pa pulli", "tta pulli ka pulli")
        ~ L(4, "nnna pulli rra pulli", "rra pulli ka pulli")
        ~ L(5, "tta pulli tta pulli")
        ~ L(6, "ta pulli ta pulli")
        ~ L(7, "vs_u ka pulli", "vs_u ka pulli ka pulli")
        ~ L(8, "va", "ya", "va pulli")
        ~ L(9, "nnna vs_u")
        ~ L(10, "nga pulli");
    static immutable E[] FIX_I = L(1, "vs_ai", "vs_i", "vs_ii");
    static immutable E[] FIX_NGA = L(1, "vs_ai") ~ L(2, "pulli") ~ [E(""d, 3)];

    bool fixEnding()
    {
        if (!(z.l > 3))
            return false;
        z.enterB();
        immutable m = z.l - z.c;
        bool r = fixEndingA();
        if (!r)
        {
            z.c = z.l - m;
            r = fixEndingB();
        }
        z.leaveB();
        return r;
    }

    bool fixEndingA()
    {
        z.ket = z.c;
        immutable tag = z.amongB(FIX);
        if (!tag)
            return false;
        z.bra = z.c;
        final switch (tag)
        {
        case 1, 8:
            return z.del();
        case 2: // test among (ai, i, ii)
        {
            immutable m = z.l - z.c;
            if (!z.amongB(FIX_I))
                return false;
            z.c = z.l - m;
            return z.del();
        }
        case 3:
            return z.replace(LLA_PULLI);
        case 4:
            return z.replace(LA_PULLI);
        case 5:
            return z.replace(TTA_U);
        case 6:
            if (!foundVetrumaiUrupu || notAfter(VS_AI[0]) == false)
                return false;
            return z.replace(MA_PULLI);
        case 7:
            return z.replace(PULLI);
        case 9:
            if (!notAfterAny(VOWEL_SIGNS))
                return false;
            return z.del();
        case 10:
            switch (z.amongB(FIX_NGA))
            {
            case 1, 2:
                return z.del();
            case 3:
                return z.replace(MA_PULLI);
            default:
                return false;
            }
        }
    }

    // [ pulli ( hard (pulli hard)? ] delete
    //         or soft ] pulli delete
    //         or test (vowel sign or pulli) ] delete )
    bool fixEndingB()
    {
        z.ket = z.c;
        if (!z.eqB(PULLI))
            return false;
        immutable m = z.l - z.c;
        if (z.amongB(HARD))
        {
            immutable m2 = z.l - z.c;
            if (!(z.eqB(PULLI) && z.amongB(HARD)))
                z.c = z.l - m2;
            z.bra = z.c;
            return z.del();
        }
        z.c = z.l - m;
        if (z.amongB(SOFT_MEDIAL))
        {
            z.bra = z.c;
            if (z.eqB(PULLI))
                return z.del();
        }
        z.c = z.l - m;
        if (z.amongB(VOWEL_SIGNS_PULLI))
        {
            z.c = z.l - m;
            z.bra = z.c;
            return z.del();
        }
        return false;
    }

    // `not among(list)` before the cursor (cursor unchanged).
    bool notAfterAny(const(E)[] list)
    {
        immutable m = z.l - z.c;
        immutable hit = z.amongB(list) != 0;
        z.c = z.l - m;
        return !hit;
    }

    // `not 'x'` before the cursor (cursor unchanged).
    bool notAfter(dchar x)
    {
        return !(z.c > z.lb && z.b[z.c - 1] == x);
    }

    // fix_endings: do repeat fix_ending
    void fixEndings()
    {
        immutable c0 = z.c;
        foreach (_; 0 .. LOOP_CAP)
        {
            z.c = c0;
            if (!fixEnding())
                break;
        }
        z.c = c0;
    }

    // remove_question_prefixes: [ e (consonant) pulli ] delete, do fix_va_start
    bool removeQuestionPrefixes()
    {
        z.bra = z.c;
        if (!(z.eqF(E_) && z.amongF(PREFIX_CONS) && z.eqF(PULLI)))
            return false;
        z.ket = z.c;
        z.del();
        immutable c0 = z.c;
        fixVaStart();
        z.c = c0;
        return true;
    }

    // remove_pronoun_prefixes: [ (a|i|u) (consonant) pulli ] delete, do fix_va_start
    static immutable E[] PRONOUN_VOWEL = L(1, "a", "i", "u");

    bool removePronounPrefixes()
    {
        z.bra = z.c;
        if (!(z.amongF(PRONOUN_VOWEL) && z.amongF(PREFIX_CONS) && z.eqF(PULLI)))
            return false;
        z.ket = z.c;
        z.del();
        immutable c0 = z.c;
        fixVaStart();
        z.c = c0;
        return true;
    }

    // remove_plural_suffix
    static immutable E[] PLURAL = L(1, "vs_u nga pulli ka lla pulli")
        ~ L(2, "rra pulli ka lla pulli") ~ L(3, "tta pulli ka lla pulli")
        ~ L(4, "ka lla pulli");

    bool removePluralSuffix()
    {
        z.enterB();
        scope (exit) z.leaveB();
        z.ket = z.c;
        immutable tag = z.amongB(PLURAL);
        if (!tag)
            return false;
        z.bra = z.c;
        final switch (tag)
        {
        case 1:
        {
            immutable m = z.l - z.c;
            if (z.amongB(HARD))
                return z.replace(U_NGA_PULLI);
            z.c = z.l - m;
            return z.replace(PULLI);
        }
        case 2:
            return z.replace(LA_PULLI);
        case 3:
            return z.replace(LLA_PULLI);
        case 4:
            return z.del();
        }
    }

    // remove_question_suffixes: final oo/ee/aa sign -> pulli; fix endings
    static immutable E[] QUESTION = L(1, "vs_oo", "vs_ee", "vs_aa");

    bool removeQuestionSuffixes()
    {
        if (!hasMinLength())
            return false;
        z.enterB();
        z.ket = z.c;
        if (z.amongB(QUESTION))
        {
            z.bra = z.c;
            z.replace(PULLI);
        }
        z.leaveB();
        fixEndings();
        return true;
    }

    // remove_command_suffixes: final "pi/vi" goes
    static immutable E[] COMMAND = L(1, "pa vs_i", "va vs_i");

    bool removeCommandSuffixes()
    {
        if (!hasMinLength())
            return false;
        z.enterB();
        scope (exit) z.leaveB();
        z.ket = z.c;
        if (!z.amongB(COMMAND))
            return false;
        z.bra = z.c;
        return z.del();
    }

    // remove_um: final "um" -> pulli; do fix_ending
    bool removeUm()
    {
        if (!hasMinLength())
            return false;
        z.enterB();
        z.ket = z.c;
        if (!z.eqB(U_MA_PULLI))
        {
            z.leaveB();
            return false;
        }
        z.bra = z.c;
        z.replace(PULLI);
        z.leaveB();
        immutable c0 = z.c;
        fixEnding();
        z.c = c0;
        return true;
    }

    // remove_common_word_endings: words attached to other words
    static immutable E[] COMMON = L(1, "vs_u tta nnna pulli", "vs_i la pulli la vs_ai",
            "vs_i tta ma pulli", "vs_i nnna pulli rra vs_i", "vs_aa ka vs_i",
            "vs_aa ka vs_i ya", "vs_e nnna pulli rra vs_u", "vs_u lla pulli lla",
            "vs_u tta vs_ai ya", "vs_u tta vs_ai", "vs_e nnna vs_u ma pulli", "vs_e nnna")
        ~ L(2, "la pulli la")
        ~ L(3, "pa tta vs_u", "pa tta pulli tta", "pa tta pulli tta vs_u",
            "pa tta pulli tta ta vs_u", "pa tta pulli tta nna", "ka vs_u ra vs_i ya",
            "pa rra pulli rra vs_i", "va vs_i tta vs_u", "va vs_i tta pulli tta vs_u",
            "pa tta vs_i ta vs_aa nnna", "pa tta vs_i", "ta vs_aa nnna",
            "vs_e la pulli la vs_aa ma pulli");

    bool removeCommonWordEndings()
    {
        if (!hasMinLength())
            return false;
        z.enterB();
        z.ket = z.c;
        immutable tag = z.amongB(COMMON);
        bool ok = false;
        if (tag)
        {
            z.bra = z.c;
            if (tag == 1)
                ok = z.replace(PULLI);
            else if (tag == 2)
                ok = notAfterAny(VOWEL_SIGNS) && z.replace(PULLI);
            else
                ok = z.del();
        }
        z.leaveB();
        if (!ok)
            return false;
        fixEndings();
        return true;
    }

    // remove_vetrumai_urupukal: case markers
    static immutable E[] VETRUMAI = L(1, "nnna vs_ai")
        ~ L(2, "vs_o tta vs_u", "vs_oo tta vs_u", "vs_i la pulli", "vs_i rra pulli",
            "vs_i nnna pulli rra vs_u", "vs_i ra vs_u na pulli ta vs_u", "va vs_i tta",
            "vs_aa la pulli", "vs_u tta vs_ai", "vs_aa ma la pulli", "vs_u lla pulli")
        ~ L(3, "vs_i nnna pulli")
        ~ L(4, "vs_i tta ma pulli")
        ~ L(5, "la pulli")
        ~ L(6, "ka nna pulli", "ma vs_u nnna pulli", "ma vs_ee la pulli",
            "ma vs_ee rra pulli", "ka vs_ii llla pulli")
        ~ L(7, "ta vs_u")
        ~ L(8, "vs_ii");

    bool vetrumaiA()
    {
        z.ket = z.c;
        immutable tag = z.amongB(VETRUMAI);
        if (!tag)
            return false;
        z.bra = z.c;
        final switch (tag)
        {
        case 1, 6:
            return z.del();
        case 2:
            return z.replace(PULLI);
        case 3:
            return notAfter(MA[0]) && z.replace(PULLI);
        case 4:
            return z.l >= 7 && z.replace(PULLI);
        case 5:
            return notAfterAny(VOWEL_SIGNS) && z.replace(PULLI);
        case 7:
            return notAfterAny(VOWEL_SIGNS) && z.del();
        case 8:
            return z.replace(VS_I);
        }
    }

    // [ ai ( not hard or test (hard pulli) ) ] <- pulli
    bool vetrumaiB()
    {
        z.ket = z.c;
        if (!z.eqB(VS_AI))
            return false;
        immutable m = z.l - z.c;
        bool ok = notAfterAny(HARD);
        if (!ok)
        {
            z.c = z.l - m;
            ok = z.amongB(HARD) && z.eqB(PULLI);
            z.c = z.l - m;
        }
        if (!ok)
            return false;
        z.bra = z.c;
        return z.replace(PULLI);
    }

    bool removeVetrumaiUrupukal()
    {
        foundVetrumaiUrupu = false;
        if (!hasMinLength())
            return false;
        z.enterB();
        immutable m = z.l - z.c;
        bool ok = vetrumaiA(); // test ( ... )
        z.c = z.l - m;
        if (!ok)
        {
            ok = vetrumaiB();
            z.c = z.l - m;
        }
        if (!ok)
        {
            z.leaveB();
            return false;
        }
        foundVetrumaiUrupu = true;
        // do ( [ i nnna pulli ] <- pulli )
        z.ket = z.c;
        if (z.eqB(I_NNNA_PULLI))
        {
            z.bra = z.c;
            z.replace(PULLI);
        }
        z.leaveB();
        fixEndings();
        return true;
    }

    // remove_tense_suffix (signal: was a tense suffix removed?)
    static immutable E[] TENSE = L(1, "ka vs_o nna pulli tta vs_i ra pulli", "pa tta vs_u",
            "ma vs_aa ra pulli", "ma vs_i nnna pulli", "nnna nnna pulli",
            "nnna vs_aa nnna pulli", "nnna vs_aa lla pulli", "nnna vs_aa ra pulli",
            "nnna lla pulli", "va lla pulli", "nnna ra pulli", "va ra pulli", "nnna",
            "pa", "ka", "ta", "ya", "pa nnna pulli", "pa lla pulli", "pa ra pulli",
            "vs_i rra pulli rra vs_u", "pa ma pulli", "nnna ma pulli", "ta vs_u ma pulli",
            "rra vs_u ma pulli", "ka vs_u ma pulli", "nnna vs_e nnna pulli", "nnna vs_ai",
            "va vs_ai")
        ~ L(2, "va nnna pulli")
        ~ L(3, "ta vs_u")
        ~ L(4, "vs_aa nnna pulli")
        ~ L(5, "vs_aa lla pulli", "vs_aa ra pulli", "vs_ee nnna pulli", "vs_aa",
            "vs_aa ma pulli", "vs_e ma pulli", "vs_ee ma pulli", "vs_oo ma pulli",
            "tta vs_u ma pulli", "vs_aa ya pulli", "nnna vs_i ra pulli", "vs_ii ra pulli",
            "vs_ii ya ra pulli")
        ~ L(6, "ka vs_u");
    static immutable E[] TENSE2 = L(1, "vs_aa na vs_i nnna pulli rra",
        "vs_aa na vs_i nnna pulli rra pulli", "ka vs_i nnna pulli rra",
        "ka vs_i nnna pulli rra pulli", "ka vs_i rra", "ka vs_i rra pulli");

    bool tenseA()
    {
        z.ket = z.c;
        immutable tag = z.amongB(TENSE);
        if (!tag)
            return false;
        z.bra = z.c;
        final switch (tag)
        {
        case 1:
            return z.del();
        case 2:
            return notAfterAny(VOWELS) && z.del();
        case 3:
            return notAfterAny(VOWEL_SIGNS) && z.del();
        case 4:
            return notAfter(CA[0]) && z.replace(PULLI);
        case 5:
            return z.replace(PULLI);
        case 6: // test pulli
            return z.c > z.lb && z.b[z.c - 1] == PULLI[0] && z.del();
        }
    }

    bool removeTenseSuffix()
    {
        foundAMatch = false;
        if (!hasMinLength())
            return false;
        z.enterB();
        immutable m = z.l - z.c;
        // do ( test ( [substring] among (...) set found_a_match ) )
        if (tenseA())
            foundAMatch = true;
        z.c = z.l - m;
        // do ( [among (...)] delete set found_a_match )
        z.ket = z.c;
        if (z.amongB(TENSE2))
        {
            z.bra = z.c;
            z.del();
            foundAMatch = true;
        }
        z.leaveB();
        fixEndings();
        return foundAMatch;
    }
}
