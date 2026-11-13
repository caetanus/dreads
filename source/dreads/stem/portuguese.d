module dreads.stem.portuguese;

// The Portuguese Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/portuguese/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemPortuguese(dchar[] b, size_t n) @nogc nothrow @safe
{
    // Prelude: ã õ become a~ o~ (the ~ counting as a consonant).
    for (size_t i = 0; i < n; i++)
        if ((b[i] == 'ã' || b[i] == 'õ') && n < b.length)
        {
            foreach_reverse (j; i + 1 .. n)
                b[j + 1] = b[j];
            b[i] = b[i] == 'ã' ? 'a' : 'o';
            b[++i] = '~';
            n++;
        }

    size_t pV, p1, p2;
    markRegions(b[0 .. n], pV, p1, p2);

    // Step 1, else step 2; if either altered the word, step 3, else step 4.
    if (standardSuffix(b, n, pV, p1, p2) || verbSuffix(b, n, pV))
    {
        if (n >= 2 && b[n - 1] == 'i' && b[n - 2] == 'c' && n - 1 >= pV)
            n--;
    }
    else
        residualSuffix(b, n, pV);
    residualForm(b, n, pV);

    // Postlude: a~ o~ back to ã õ.
    size_t w;
    for (size_t r = 0; r < n; r++)
    {
        if (r + 1 < n && b[r + 1] == '~' && (b[r] == 'a' || b[r] == 'o'))
        {
            b[w++] = b[r] == 'a' ? 'ã' : 'õ';
            r++;
        }
        else
            b[w++] = b[r];
    }
    return w;
}

private:

bool isV(dchar c) @nogc nothrow @safe pure
{
    switch (c)
    {
    case 'a', 'e', 'i', 'o', 'u', 'á', 'é', 'í', 'ó', 'ú', 'â', 'ê', 'ô':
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

// Step 1: standard suffix removal.
static immutable E[] standard = [
    E("eza", 1), E("ezas", 1), E("ico", 1), E("ica", 1), E("icos", 1),
    E("icas", 1), E("ismo", 1), E("ismos", 1), E("ável", 1), E("ível", 1),
    E("ista", 1), E("istas", 1), E("oso", 1), E("osa", 1), E("osos", 1),
    E("osas", 1), E("amento", 1), E("amentos", 1), E("imento", 1),
    E("imentos", 1), E("adora", 1), E("ador", 1), E("aça~o", 1),
    E("adoras", 1), E("adores", 1), E("aço~es", 1), E("ante", 1),
    E("antes", 1), E("ância", 1),
    E("logia", 2), E("logias", 2),
    E("uça~o", 3), E("uço~es", 3),
    E("ência", 4), E("ências", 4),
    E("amente", 5),
    E("mente", 6),
    E("idade", 7), E("idades", 7),
    E("iva", 8), E("ivo", 8), E("ivas", 8), E("ivos", 8),
    E("ira", 9), E("iras", 9),
];
static immutable E[] amenteTail = [E("iv", 1), E("os"), E("ic"), E("ad")];
static immutable E[] menteTail = [E("ante"), E("avel"), E("ível")];
static immutable E[] idadeTail = [E("abil"), E("ic"), E("iv")];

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
        put(b, n, n - s, "log");
        return true;
    case 3:
        if (s < p2) return false;
        put(b, n, n - s, "u");
        return true;
    case 4:
        if (s < p2) return false;
        put(b, n, n - s, "ente");
        return true;
    case 5:
        if (s < p1) return false;
        n = s;
        dropTail(amenteTail);
        return true;
    case 6:
        if (s < p2) return false;
        n = s;
        dropTail(menteTail);
        return true;
    case 7:
        if (s < p2) return false;
        n = s;
        dropTail(idadeTail);
        return true;
    case 8:
        if (s < p2) return false;
        n = s;
        if (has(b, n, p2, "at"))
            n -= 2;
        return true;
    default: // 9: -ira(s) after e, in RV, becomes -ir
        if (s < pV || s < 1 || b[s - 1] != 'e') return false;
        put(b, n, n - s, "ir");
        return true;
    }
}

// Step 2: verb suffixes (in RV).
static immutable E[] verbs = [
    E("ada"), E("ida"), E("ia"), E("aria"), E("eria"), E("iria"), E("ará"),
    E("ara"), E("erá"), E("era"), E("irá"), E("ava"), E("asse"), E("esse"),
    E("isse"), E("aste"), E("este"), E("iste"), E("ei"), E("arei"),
    E("erei"), E("irei"), E("am"), E("iam"), E("ariam"), E("eriam"),
    E("iriam"), E("aram"), E("eram"), E("iram"), E("avam"), E("em"),
    E("arem"), E("erem"), E("irem"), E("assem"), E("essem"), E("issem"),
    E("ado"), E("ido"), E("ando"), E("endo"), E("indo"), E("ara~o"),
    E("era~o"), E("ira~o"), E("ar"), E("er"), E("ir"), E("as"), E("adas"),
    E("idas"), E("ias"), E("arias"), E("erias"), E("irias"), E("arás"),
    E("aras"), E("erás"), E("eras"), E("irás"), E("avas"), E("es"),
    E("ardes"), E("erdes"), E("irdes"), E("ares"), E("eres"), E("ires"),
    E("asses"), E("esses"), E("isses"), E("astes"), E("estes"), E("istes"),
    E("is"), E("ais"), E("eis"), E("íeis"), E("aríeis"), E("eríeis"),
    E("iríeis"), E("áreis"), E("areis"), E("éreis"), E("ereis"), E("íreis"),
    E("ireis"), E("ásseis"), E("ésseis"), E("ísseis"), E("áveis"), E("ados"),
    E("idos"), E("ámos"), E("amos"), E("íamos"), E("aríamos"), E("eríamos"),
    E("iríamos"), E("áramos"), E("éramos"), E("íramos"), E("ávamos"),
    E("emos"), E("aremos"), E("eremos"), E("iremos"), E("ássemos"),
    E("êssemos"), E("íssemos"), E("imos"), E("armos"), E("ermos"),
    E("irmos"), E("eu"), E("iu"), E("ou"), E("ira"), E("iras"),
];

bool verbSuffix(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    if (pV > n)
        return false;
    auto i = among(b, n, pV, verbs);
    if (i < 0)
        return false;
    n -= verbs[i].s.length;
    return true;
}

// Step 4: residual suffix (in RV).
static immutable E[] residual = [
    E("os"), E("a"), E("i"), E("o"), E("á"), E("í"), E("ó"),
];

void residualSuffix(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    auto i = among(b, n, 0, residual);
    if (i >= 0 && n - residual[i].s.length >= pV)
        n -= residual[i].s.length;
}

// Step 5: final e é ê in RV (and the u of gu / i of ci); ç becomes c.
void residualForm(dchar[] b, ref size_t n, size_t pV) @nogc nothrow @safe
{
    if (n == 0)
        return;
    immutable c = b[n - 1];
    if (c == 'ç')
        b[n - 1] = 'c';
    else if ((c == 'e' || c == 'é' || c == 'ê') && n - 1 >= pV)
    {
        n--;
        if (n >= 2 && n - 1 >= pV
                && ((b[n - 1] == 'u' && b[n - 2] == 'g') || (b[n - 1] == 'i' && b[n - 2] == 'c')))
            n--;
    }
}
