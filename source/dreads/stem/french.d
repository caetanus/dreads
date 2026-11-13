module dreads.stem.french;

// The French Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/french/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// The rules follow the Snowball 2.x revision of the algorithm (what redis:8
// ships): ë/ï marked as He/Hi, but none of the 3.0.0 additions (elisions,
// -oux, the ni- RV exception, the restricted -ais).

size_t stemFrench(dchar[] b, size_t n) @nogc nothrow @safe
{
    prelude(b, n);
    size_t pV, p1, p2;
    markRegions(b[0 .. n], pV, p1, p2);

    // Step 1, else 2a, else 2b; if one succeeded, step 3, else step 4.
    if (standardSuffix(b, n, pV, p1, p2) || iVerbSuffix(b, n, pV) || verbSuffix(b, n, pV, p2))
    {
        if (n > 0 && b[n - 1] == 'Y')
            b[n - 1] = 'i';
        else if (n > 0 && b[n - 1] == 'ç')
            b[n - 1] = 'c';
    }
    else
        residualSuffix(b, n, pV, p2);

    // Step 5: undouble.
    if (has(b, n, 0, "enn") || has(b, n, 0, "onn") || has(b, n, 0, "ett")
            || has(b, n, 0, "ell") || has(b, n, 0, "eill"))
        n--;

    // Step 6: un-accent é/è followed by at least one non-vowel.
    size_t k = n;
    while (k > 0 && !isV(b[k - 1]))
        k--;
    if (k < n && k > 0 && (b[k - 1] == 'é' || b[k - 1] == 'è'))
        b[k - 1] = 'e';

    // Postlude: I U Y back to lower case, He Hi back to ë ï, drop other H.
    size_t w;
    for (size_t r = 0; r < n; r++)
    {
        dchar c = b[r];
        switch (c)
        {
        case 'I': c = 'i'; break;
        case 'U': c = 'u'; break;
        case 'Y': c = 'y'; break;
        case 'H':
            if (r + 1 < n && (b[r + 1] == 'e' || b[r + 1] == 'i'))
                c = b[++r] == 'e' ? 'ë' : 'ï';
            else
                continue;
            break;
        default: break;
        }
        b[w++] = c;
    }
    return w;
}

private:

bool isV(dchar c) @nogc nothrow @safe pure
{
    switch (c)
    {
    case 'a', 'e', 'i', 'o', 'u', 'y', 'â', 'à', 'ë', 'é', 'ê', 'è', 'ï', 'î', 'ô', 'û', 'ù':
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

// Prelude: mark u/i between vowels, y next to a vowel and u after q as
// consonants (upper case); ë ï become He Hi.
void prelude(dchar[] b, ref size_t n) @nogc nothrow @safe
{
    size_t i = 0;
    while (i < n)
    {
        immutable c = b[i];
        if (isV(c) && i + 1 < n)
        {
            immutable d = b[i + 1];
            if ((d == 'u' || d == 'i') && i + 2 < n && isV(b[i + 2]))
            {
                b[i + 1] = d == 'u' ? 'U' : 'I';
                continue;
            }
            if (d == 'y')
            {
                b[i + 1] = 'Y';
                continue;
            }
        }
        if ((c == 'ë' || c == 'ï') && n < b.length)
        {
            foreach_reverse (j; i + 1 .. n)
                b[j + 1] = b[j];
            b[i] = 'H';
            b[i + 1] = c == 'ë' ? 'e' : 'i';
            n++;
            continue;
        }
        if (c == 'y' && i + 1 < n && isV(b[i + 1]))
        {
            b[i] = 'Y';
            continue;
        }
        if (c == 'q' && i + 1 < n && b[i + 1] == 'u')
        {
            b[i + 1] = 'U';
            continue;
        }
        i++;
    }
}

// RV (French definition), R1 and R2.
void markRegions(const dchar[] w, out size_t pV, out size_t p1, out size_t p2) @nogc nothrow @safe pure
{
    immutable n = w.length;
    if (n >= 3 && isV(w[0]) && isV(w[1]))
        pV = 3;
    else if (n >= 3 && (w[0 .. 3] == "par" || w[0 .. 3] == "col" || w[0 .. 3] == "tap"))
        pV = 3;
    else
    {
        pV = n;
        foreach (i; 1 .. n)
            if (isV(w[i]))
            {
                pV = i + 1;
                break;
            }
    }
    // gopast a vowel then a non-vowel from i; n + 1 when not found.
    size_t past(size_t i)
    {
        while (i < n && !isV(w[i]))
            i++;
        if (i >= n)
            return n + 1;
        while (i < n && isV(w[i]))
            i++;
        return i < n ? i + 1 : n + 1;
    }
    p1 = p2 = n;
    auto a = past(0);
    if (a <= n)
    {
        p1 = a;
        a = past(a);
        if (a <= n)
            p2 = a;
    }
}

// Step 1: standard suffix removal. Returns whether it succeeded (amment,
// emment and ment(s) may alter the word yet "fail", passing on to step 2).
static immutable E[] standard = [
    E("ance", 1), E("iqUe", 1), E("isme", 1), E("able", 1), E("iste", 1),
    E("eux", 1), E("ances", 1), E("iqUes", 1), E("ismes", 1), E("ables", 1),
    E("istes", 1),
    E("atrice", 2), E("ateur", 2), E("ation", 2), E("atrices", 2),
    E("ateurs", 2), E("ations", 2),
    E("logie", 3), E("logies", 3),
    E("usion", 4), E("ution", 4), E("usions", 4), E("utions", 4),
    E("ence", 5), E("ences", 5),
    E("ement", 6), E("ements", 6),
    E("ité", 7), E("ités", 7),
    E("if", 8), E("ive", 8), E("ifs", 8), E("ives", 8),
    E("eaux", 9),
    E("aux", 10),
    E("euse", 11), E("euses", 11),
    E("issement", 12), E("issements", 12),
    E("amment", 13),
    E("emment", 14),
    E("ment", 15), E("ments", 15),
];
static immutable E[] ementTail = [
    E("iv", 1), E("eus", 2), E("abl", 3), E("iqU", 3), E("ièr", 4), E("Ièr", 4),
];
static immutable E[] iteTail = [E("abil", 1), E("ic", 2), E("iv", 3)];

bool standardSuffix(dchar[] b, ref size_t n, size_t pV, size_t p1, size_t p2) @nogc nothrow @safe
{
    auto i = among(b, n, 0, standard);
    if (i < 0)
        return false;
    immutable s = n - standard[i].s.length;
    // A trailing `ic`: deleted in R2, else replaced by iqU.
    void icTail()
    {
        if (has(b, n, 0, "ic"))
        {
            if (n - 2 >= p2)
                n -= 2;
            else
                put(b, n, 2, "iqU");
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
        icTail();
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
        put(b, n, n - s, "ent");
        return true;
    case 6: // -ement(s)
        if (s < pV) return false;
        n = s;
        auto k = among(b, n, 0, ementTail);
        if (k < 0)
            return true;
        immutable t = n - ementTail[k].s.length;
        switch (ementTail[k].a)
        {
        case 1:
            if (t >= p2)
            {
                n = t;
                if (has(b, n, p2, "at"))
                    n -= 2;
            }
            break;
        case 2:
            if (t >= p2)
                n = t;
            else if (t >= p1)
                put(b, n, 3, "eux");
            break;
        case 3:
            if (t >= p2)
                n = t;
            break;
        default:
            if (t >= pV)
                put(b, n, 3, "i");
            break;
        }
        return true;
    case 7: // -ité(s)
        if (s < p2) return false;
        n = s;
        auto k = among(b, n, 0, iteTail);
        if (k < 0)
            return true;
        immutable t = n - iteTail[k].s.length;
        if (t >= p2)
            n = t;
        else if (iteTail[k].a == 1)
            put(b, n, 4, "abl");
        else if (iteTail[k].a == 2)
            put(b, n, 2, "iqU");
        return true;
    case 8: // -if -ive -ifs -ives
        if (s < p2) return false;
        n = s;
        if (has(b, n, p2, "at"))
        {
            n -= 2;
            icTail();
        }
        return true;
    case 9:
        put(b, n, 4, "eau");
        return true;
    case 10:
        if (s < p1) return false;
        put(b, n, 3, "al");
        return true;
    case 11: // -euse(s)
        if (s >= p2)
            n = s;
        else if (s >= p1)
            put(b, n, n - s, "eux");
        else
            return false;
        return true;
    case 12: // -issement(s)
        if (s < p1 || s < 1 || isV(b[s - 1])) return false;
        n = s;
        return true;
    case 13:
        if (s >= pV)
            put(b, n, 6, "ant");
        return false;
    case 14:
        if (s >= pV)
            put(b, n, 6, "ent");
        return false;
    default: // -ment(s) after a vowel in RV
        if (s >= 1 && isV(b[s - 1]) && s - 1 >= pV)
            n = s;
        return false;
    }
}

// Step 2a: verb suffixes beginning i (in RV, after a non-vowel in RV).
static immutable E[] iVerbs = [
    E("îmes"), E("ît"), E("îtes"), E("i"), E("ie"), E("ies"), E("ir"),
    E("ira"), E("irai"), E("iraIent"), E("irais"), E("irait"), E("iras"),
    E("irent"), E("irez"), E("iriez"), E("irions"), E("irons"), E("iront"),
    E("is"), E("issaIent"), E("issais"), E("issait"), E("issant"),
    E("issante"), E("issantes"), E("issants"), E("isse"), E("issent"),
    E("isses"), E("issez"), E("issiez"), E("issions"), E("issons"), E("it"),
];

bool iVerbSuffix(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    if (pV > n)
        return false;
    auto i = among(b, n, pV, iVerbs);
    if (i < 0)
        return false;
    immutable s = n - iVerbs[i].s.length;
    if (s < 1 || s - 1 < pV || b[s - 1] == 'H' || isV(b[s - 1]))
        return false;
    n = s;
    return true;
}

// Step 2b: other verb suffixes (in RV).
static immutable E[] verbs = [
    E("ions", 1),
    E("é", 2), E("ée", 2), E("ées", 2), E("és", 2), E("èrent", 2), E("er", 2),
    E("era", 2), E("erai", 2), E("eraIent", 2), E("erais", 2), E("erait", 2),
    E("eras", 2), E("erez", 2), E("eriez", 2), E("erions", 2), E("erons", 2),
    E("eront", 2), E("ez", 2), E("iez", 2),
    E("âmes", 3), E("ât", 3), E("âtes", 3), E("a", 3), E("ai", 3),
    E("aIent", 3), E("ais", 3), E("ait", 3), E("ant", 3), E("ante", 3),
    E("antes", 3), E("ants", 3), E("as", 3), E("asse", 3), E("assent", 3),
    E("asses", 3), E("assiez", 3), E("assions", 3),
];

bool verbSuffix(dchar[] b, ref size_t n, size_t pV, size_t p2) @nogc nothrow @safe
{
    if (pV > n)
        return false;
    auto i = among(b, n, pV, verbs);
    if (i < 0)
        return false;
    auto s = n - verbs[i].s.length;
    switch (verbs[i].a)
    {
    case 1:
        if (s < p2) return false;
        break;
    case 3: // also a preceding e in RV
        if (s >= 1 && b[s - 1] == 'e' && s - 1 >= pV)
            s--;
        break;
    default:
        break;
    }
    n = s;
    return true;
}

// Step 4: residual suffix.
static immutable E[] residual = [
    E("ion", 1), E("ier", 2), E("ière", 2), E("Ier", 2), E("Ière", 2), E("e", 3),
];

void residualSuffix(dchar[] b, ref size_t n, size_t pV, size_t p2) @nogc nothrow @safe
{
    // A final s goes, unless after a i o u è s (an i of Hi does not keep it).
    if (n >= 2 && b[n - 1] == 's')
    {
        immutable c = b[n - 2];
        immutable hi = n >= 3 && c == 'i' && b[n - 3] == 'H';
        if (hi || (c != 'a' && c != 'i' && c != 'o' && c != 'u' && c != 'è' && c != 's'))
            n--;
    }
    if (pV > n)
        return;
    auto i = among(b, n, pV, residual);
    if (i < 0)
        return;
    immutable s = n - residual[i].s.length;
    switch (residual[i].a)
    {
    case 1:
        if (s >= p2 && s >= 1 && s - 1 >= pV && (b[s - 1] == 's' || b[s - 1] == 't'))
            n = s;
        break;
    case 2:
        put(b, n, n - s, "i");
        break;
    default:
        n = s;
        break;
    }
}
