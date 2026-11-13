module dreads.stem.spanish;

// The Spanish Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/spanish/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemSpanish(dchar[] b, size_t n) @nogc nothrow @safe
{
    size_t pV, p1, p2;
    markRegions(b[0 .. n], pV, p1, p2);

    n = attachedPronoun(b, n, pV);
    // Step 1, else step 2a, else step 2b.
    if (!standardSuffix(b, n, pV, p1, p2))
        if (!yVerbSuffix(b, n, pV))
            verbSuffix(b, n, pV);
    residualSuffix(b, n, pV);

    // Postlude: remove acute accents.
    foreach (ref c; b[0 .. n])
        switch (c)
        {
        case 'á': c = 'a'; break;
        case 'é': c = 'e'; break;
        case 'í': c = 'i'; break;
        case 'ó': c = 'o'; break;
        case 'ú': c = 'u'; break;
        default: break;
        }
    return n;
}

private:

bool isV(dchar c) @nogc nothrow @safe pure
{
    switch (c)
    {
    case 'a', 'e', 'i', 'o', 'u', 'á', 'é', 'í', 'ó', 'ú', 'ü':
        return true;
    default:
        return false;
    }
}

// An `among` entry: a suffix and the action it selects.
struct E
{
    dstring s;
    ubyte a;
}

// Does b[0 .. e] end with `s`, the match starting at or after `lo`?
bool has(const dchar[] b, size_t e, size_t lo, dstring s) @nogc nothrow @safe pure
{
    return s.length <= e && e - s.length >= lo && b[e - s.length .. e] == s;
}

// The longest entry of `t` ending b[0 .. e] and starting at or after `lo`
// (Snowball's `substring ... among`); -1 when none matches.
ptrdiff_t among(const dchar[] b, size_t e, size_t lo, const E[] t) @nogc nothrow @safe pure
{
    ptrdiff_t best = -1;
    size_t bl;
    foreach (i, ref x; t)
        if ((best < 0 || x.s.length > bl) && has(b, e, lo, x.s))
        {
            best = i;
            bl = x.s.length;
        }
    return best;
}

// Overwrite the last `len` letters with `r`.
void put(dchar[] b, ref size_t n, size_t len, dstring r) @nogc nothrow @safe pure
{
    n -= len;
    b[n .. n + r.length] = r[];
    n += r.length;
}

// RV, R1 and R2 (RV: the Spanish definition, shared with Portuguese).
void markRegions(const dchar[] w, out size_t pV, out size_t p1, out size_t p2) @nogc nothrow @safe pure
{
    immutable n = w.length;
    pV = n;
    // gopast a vowel / a non-vowel from i; n when not found.
    size_t pastV(size_t i)
    {
        while (i < n && !isV(w[i]))
            i++;
        return i < n ? i + 1 : n + 1;
    }
    size_t pastC(size_t i)
    {
        while (i < n && isV(w[i]))
            i++;
        return i < n ? i + 1 : n + 1;
    }
    if (n >= 2)
    {
        size_t r = n + 1;
        if (isV(w[0]))
            r = !isV(w[1]) ? pastV(2) : pastC(2);
        else
            r = !isV(w[1]) ? pastV(2) : (n >= 3 ? 3 : n + 1);
        if (r <= n)
            pV = r;
    }
    p1 = p2 = n;
    auto a = pastV(0);
    if (a <= n)
    {
        a = pastC(a);
        if (a <= n)
        {
            p1 = a;
            a = pastV(a);
            if (a <= n)
            {
                a = pastC(a);
                if (a <= n)
                    p2 = a;
            }
        }
    }
}

// Step 0: attached pronoun.
static immutable E[] pronouns = [
    E("me"), E("se"), E("sela"), E("selo"), E("selas"), E("selos"), E("la"),
    E("le"), E("lo"), E("las"), E("les"), E("los"), E("nos"),
];
static immutable E[] pronounHosts = [
    E("iéndo", 1), E("ándo", 2), E("ár", 3), E("ér", 4), E("ír", 5),
    E("ando", 6), E("iendo", 6), E("ar", 6), E("er", 6), E("ir", 6),
    E("yendo", 7),
];

size_t attachedPronoun(dchar[] b, size_t n, size_t pV) @nogc nothrow @safe
{
    auto i = among(b, n, 0, pronouns);
    if (i < 0)
        return n;
    immutable s = n - pronouns[i].s.length;
    auto j = among(b, s, 0, pronounHosts);
    if (j < 0)
        return n;
    immutable h = s - pronounHosts[j].s.length;
    if (h < pV)
        return n;
    final switch (pronounHosts[j].a)
    {
    case 1: n = s; put(b, n, 5, "iendo"); return n;
    case 2: n = s; put(b, n, 4, "ando"); return n;
    case 3: n = s; put(b, n, 2, "ar"); return n;
    case 4: n = s; put(b, n, 2, "er"); return n;
    case 5: n = s; put(b, n, 2, "ir"); return n;
    case 6: return s;
    case 7: return h >= 1 && b[h - 1] == 'u' ? s : n;
    }
}

// Step 1: standard suffix removal.
static immutable E[] standard = [
    E("anza", 1), E("anzas", 1), E("ico", 1), E("ica", 1), E("icos", 1),
    E("icas", 1), E("ismo", 1), E("ismos", 1), E("able", 1), E("ables", 1),
    E("ible", 1), E("ibles", 1), E("ista", 1), E("istas", 1), E("oso", 1),
    E("osa", 1), E("osos", 1), E("osas", 1), E("amiento", 1),
    E("amientos", 1), E("imiento", 1), E("imientos", 1),
    E("adora", 2), E("ador", 2), E("ación", 2), E("adoras", 2),
    E("adores", 2), E("aciones", 2), E("ante", 2), E("antes", 2),
    E("ancia", 2), E("ancias", 2),
    E("logía", 3), E("logías", 3),
    E("ución", 4), E("uciones", 4),
    E("encia", 5), E("encias", 5),
    E("amente", 6),
    E("mente", 7),
    E("idad", 8), E("idades", 8),
    E("iva", 9), E("ivo", 9), E("ivas", 9), E("ivos", 9),
];
static immutable E[] amenteTail = [E("iv", 1), E("os"), E("ic"), E("ad")];
static immutable E[] menteTail = [E("ante"), E("able"), E("ible")];
static immutable E[] idadTail = [E("abil"), E("ic"), E("iv")];

bool standardSuffix(dchar[] b, ref size_t n, size_t pV, size_t p1, size_t p2) @nogc nothrow @safe
{
    auto i = among(b, n, 0, standard);
    if (i < 0)
        return false;
    immutable s = n - standard[i].s.length;
    // Delete a further `tail` entry when it lies in R2.
    void dropTail(const E[] tail)
    {
        auto k = among(b, n, 0, tail);
        if (k >= 0 && n - tail[k].s.length >= p2)
        {
            n -= tail[k].s.length;
            if (tail[k].a == 1 && has(b, n, p2, "at"))
                n -= 2;
        }
    }
    switch (standard[i].a)
    {
    case 1:
        if (s < p2) return false;
        n = s;
        return true;
    case 2:
        if (s < p2) return false;
        n = s;
        if (has(b, n, p2, "ic"))
            n -= 2;
        return true;
    case 3:
        if (s < p2) return false;
        put(b, n, n - s, "log");
        return true;
    case 4:
        if (s < p2) return false;
        put(b, n, n - s, "u");
        return true;
    case 5:
        if (s < p2) return false;
        put(b, n, n - s, "ente");
        return true;
    case 6:
        if (s < p1) return false;
        n = s;
        dropTail(amenteTail);
        return true;
    case 7:
        if (s < p2) return false;
        n = s;
        dropTail(menteTail);
        return true;
    case 8:
        if (s < p2) return false;
        n = s;
        dropTail(idadTail);
        return true;
    default: // 9
        if (s < p2) return false;
        n = s;
        if (has(b, n, p2, "at"))
            n -= 2;
        return true;
    }
}

// Step 2a: verb suffixes beginning y (in RV, after a u that need not be).
static immutable E[] yVerbs = [
    E("ya"), E("ye"), E("yan"), E("yen"), E("yeron"), E("yendo"), E("yo"),
    E("yó"), E("yas"), E("yes"), E("yais"), E("yamos"),
];

bool yVerbSuffix(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    if (pV > n)
        return false;
    auto i = among(b, n, pV, yVerbs);
    if (i < 0)
        return false;
    immutable s = n - yVerbs[i].s.length;
    if (s < 1 || b[s - 1] != 'u')
        return false;
    n = s;
    return true;
}

// Step 2b: other verb suffixes (in RV).
static immutable E[] verbs = [
    E("en", 1), E("es", 1), E("éis", 1), E("emos", 1),
    E("arían"), E("arías"), E("arán"), E("arás"), E("aríais"), E("aría"),
    E("aréis"), E("aríamos"), E("aremos"), E("ará"), E("aré"),
    E("erían"), E("erías"), E("erán"), E("erás"), E("eríais"), E("ería"),
    E("eréis"), E("eríamos"), E("eremos"), E("erá"), E("eré"),
    E("irían"), E("irías"), E("irán"), E("irás"), E("iríais"), E("iría"),
    E("iréis"), E("iríamos"), E("iremos"), E("irá"), E("iré"),
    E("aba"), E("ada"), E("ida"), E("ía"), E("ara"), E("iera"), E("ad"),
    E("ed"), E("id"), E("ase"), E("iese"), E("aste"), E("iste"), E("an"),
    E("aban"), E("ían"), E("aran"), E("ieran"), E("asen"), E("iesen"),
    E("aron"), E("ieron"), E("ado"), E("ido"), E("ando"), E("iendo"),
    E("ió"), E("ar"), E("er"), E("ir"), E("as"), E("abas"), E("adas"),
    E("idas"), E("ías"), E("aras"), E("ieras"), E("ases"), E("ieses"),
    E("ís"), E("áis"), E("abais"), E("íais"), E("arais"), E("ierais"),
    E("aseis"), E("ieseis"), E("asteis"), E("isteis"), E("ados"), E("idos"),
    E("amos"), E("ábamos"), E("íamos"), E("imos"), E("áramos"),
    E("iéramos"), E("iésemos"), E("ásemos"),
];

void verbSuffix(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    if (pV > n)
        return;
    auto i = among(b, n, pV, verbs);
    if (i < 0)
        return;
    auto s = n - verbs[i].s.length;
    // -en -es -éis -emos: also drop the u of a preceding gu.
    if (verbs[i].a == 1 && s >= 2 && b[s - 1] == 'u' && b[s - 2] == 'g')
        s--;
    n = s;
}

// Step 3: residual suffix.
static immutable E[] residual = [
    E("os"), E("a"), E("o"), E("á"), E("í"), E("ó"), E("e", 1), E("é", 1),
];

void residualSuffix(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    auto i = among(b, n, 0, residual);
    if (i < 0)
        return;
    immutable s = n - residual[i].s.length;
    if (s < pV)
        return;
    n = s;
    if (residual[i].a == 1 && n >= 2 && b[n - 1] == 'u' && b[n - 2] == 'g' && n - 1 >= pV)
        n--;
}
