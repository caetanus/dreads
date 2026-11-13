module dreads.stem.catalan;

// The Catalan Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/catalan/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemCatalan(dchar[] b, size_t n) @nogc nothrow @safe
{
    // Regions R1 (p1), R2 (p2) — the usual definition.
    size_t p1 = n, p2 = n;
    size_t p = pastNonV(b, n, pastV(b, n, 0));
    if (p <= n)
    {
        p1 = p;
        p = pastNonV(b, n, pastV(b, n, p));
        if (p <= n)
            p2 = p;
    }

    // Attached pronoun, in R1.
    attachedPronoun(b, n, p1);
    // Standard suffix, else verb suffix.
    if (!standardSuffix(b, n, p1, p2))
        verbSuffix(b, n, p1, p2);
    // Residual suffix.
    residualSuffix(b, n, p1);

    // Cleaning: drop the accents (and the middle dot of l·l becomes '.').
    foreach (ref c; b[0 .. n])
    {
        switch (c)
        {
        case 'á', 'à': c = 'a'; break;
        case 'é', 'è': c = 'e'; break;
        case 'í', 'ì', 'ï': c = 'i'; break;
        case 'ó', 'ò': c = 'o'; break;
        case 'ú', 'ü': c = 'u'; break;
        case '·': c = '.'; break;
        default: break;
        }
    }
    return n;
}

private:

bool isV(dchar c) @nogc nothrow pure @safe
{
    switch (c)
    {
    case 'a', 'e', 'i', 'o', 'u', 'á', 'à', 'é', 'è', 'í', 'ï', 'ó', 'ò', 'ú', 'ü':
        return true;
    default:
        return false;
    }
}

// Position just past the first vowel at or after `i` (n + 1 if none).
size_t pastV(const dchar[] b, size_t n, size_t i) @nogc nothrow pure @safe
{
    while (i < n && !isV(b[i]))
        ++i;
    return i < n ? i + 1 : n + 1;
}

// Position just past the first non-vowel at or after `i` (n + 1 if none).
size_t pastNonV(const dchar[] b, size_t n, size_t i) @nogc nothrow pure @safe
{
    while (i < n && isV(b[i]))
        ++i;
    return i < n ? i + 1 : n + 1;
}

bool endsWith(const dchar[] b, size_t n, dstring s) @nogc nothrow pure @safe
{
    return s.length <= n && b[n - s.length .. n] == s;
}

// Snowball `substring` + `among` over several action groups: the longest
// suffix of `b[0 .. n]` in any of `groups`; sets `g` to its group, returns
// its length (0 if none).
size_t longest(const dchar[] b, size_t n, const dstring[][] groups, out size_t g) @nogc nothrow pure @safe
{
    size_t best = 0;
    foreach (gi, list; groups)
        foreach (s; list)
            if (s.length > best && endsWith(b, n, s))
            {
                best = s.length;
                g = gi;
            }
    return best;
}

// Replace the last `k` letters of `b[0 .. n]` by `s`.
void replaceEnd(dchar[] b, ref size_t n, size_t k, dstring s) @nogc nothrow @safe
{
    n -= k;
    b[n .. n + s.length] = s[];
    n += s.length;
}

// Clitic pronouns ('s, -la, nos, …): deleted in R1.
void attachedPronoun(dchar[] b, ref size_t n, size_t p1) @nogc nothrow @safe
{
    static immutable dstring[][] groups = [[
        "'s", "'hi", "'ho", "'l", "'ls", "-ls", "-la", "-les", "-li",
        "vos", "se", "nos", "-nos", "-us", "us", "'n", "'ns", "-n", "-ns",
        "'m", "-me", "-m", "-te", "'t", "li", "lo", "los", "me", "sela",
        "selo", "selas", "selos", "le", "la", "las", "les", "ens", "ho",
        "hi",
    ]];
    size_t g;
    const k = longest(b, n, groups, g);
    if (k && n - k >= p1)
        n -= k;
}

// Standard (derivational) suffixes; true if one was removed or replaced.
bool standardSuffix(dchar[] b, ref size_t n, size_t p1, size_t p2) @nogc nothrow @safe
{
    static immutable dstring[][] groups = [
        // 0: delete in R1
        [
            "ar", "atge", "formes", "icte", "ictes", "ell", "ells", "ella",
            "és", "ès", "esc", "essa", "et", "ets", "eta", "eres", "eries",
            "ers", "ina", "ines", "able", "ls", "ió", "itat", "itats", "itzar",
            "iva", "ives", "ivisme", "ius", "fer", "ment", "amen", "ament",
            "aments", "ments", "ot", "sfera", "al", "als", "era", "ana", "iste",
            "aire", "eria", "esa", "eses", "esos", "or", "ícia", "ícies",
            "icis", "ici", "íci", "ícis", "ària", "àries", "alla", "ció",
            "cions", "nça", "nces", "ó", "dor", "all", "il", "ístic", "enc",
            "enca", "ís", "issa", "issos", "íssem", "íssiu", "issem", "isseu",
            "ísseu", "ós", "osa", "dora", "dores", "dors", "adura", "ble",
            "bles", "ívol", "ívola", "dís", "egar", "ejar", "ificar", "itar",
            "ables", "adors", "idores", "idors", "adora", "ació", "doras",
            "dur", "dures", "allengües", "ant", "ants", "ancia", "ancies",
            "atòria", "atòries", "tori", "toris", "ats", "ions", "ota", "isam",
            "ors", "ora", "ores", "isament", "bilitat", "bilitats", "ivitat",
            "ivitats", "ari", "aris", "ionisme", "ionista", "ionistes",
            "ialista", "ialistes", "ialisme", "ialismes", "ud", "uts", "uds",
            "encia", "encies", "ència", "ències", "ïtat", "ïtats", "atiu",
            "atius", "atives", "ativa", "ativitat", "ativitats", "ible",
            "ibles", "assa", "asses", "assos", "ent", "ents", "íssim", "íssima",
            "íssims", "íssimes", "ìssem", "ìsseu", "ìssin", "ims", "ima",
            "imes", "isme", "ista", "ismes", "istes", "inia", "inies", "íinia",
            "ínies", "ita", "ites", "triu", "trius", "oses", "osos", "ient",
            "otes", "ots",
        ],
        // 1: delete in R2
        [
            "acions", "ada", "ades",
        ],
        // 2: → log in R2
        [
            "logía", "logíes", "logia", "logies", "logi", "logis", "lógica",
            "lógics", "lógiques",
        ],
        // 3: → ic in R2
        [
            "ic", "ica", "ics", "iques",
        ],
        // 4: → c in R1
        [
            "quíssim", "quíssims", "quíssimes", "quíssima",
        ],
    ];
    size_t g;
    const k = longest(b, n, groups, g);
    if (!k)
        return false;
    const s = n - k;
    if (s < (g == 0 || g == 4 ? p1 : p2))
        return false;
    final switch (g)
    {
    case 0, 1: n = s; break;
    case 2: replaceEnd(b, n, k, "log"); break;
    case 3: replaceEnd(b, n, k, "ic"); break;
    case 4: replaceEnd(b, n, k, "c"); break;
    }
    return true;
}

// Verb suffixes: deleted in R1 (ando: in R2).
void verbSuffix(dchar[] b, ref size_t n, size_t p1, size_t p2) @nogc nothrow @safe
{
    static immutable dstring[][] groups = [
        // 0: delete in R1
        [
            "ador", "adora", "adors", "adores", "re", "ie", "ent", "ents",
            "udes", "arà", "eren", "ará", "arían", "arías", "arán", "arás",
            "aríais", "aria", "arian", "arien", "aries", "aràs", "aría",
            "aréis", "aríamos", "aremos", "ara", "aré", "arés", "erían",
            "erías", "erán", "erás", "eríais", "ería", "eréis", "eríamos",
            "eremos", "erá", "eré", "er", "erau", "erass", "irían", "irías",
            "irán", "irás", "iríais", "iría", "iréis", "iríamos", "iremos",
            "irá", "iré", "írem", "íreu", "íeu", "ia", "ies", "íem", "ìeu",
            "ien", "at", "ut", "uda", "ava", "aves", "avem", "ávem", "àvem",
            "àveu", "áveu", "aven", "au", "ats", "asseu", "esseu", "eresseu",
            "àsseu", "àssem", "àssim", "àssiu", "essen", "esses", "assen",
            "asses", "assim", "assiu", "éssen", "ésseu", "éssim", "éssiu",
            "éssem", "í", "ares", "àrem", "àreu", "àren", "aríem", "aríeu",
            "areu", "aren", "ant", "ïm", "ïu", "és", "ïen", "en", "es", "em",
            "am", "ams", "ïa", "ïes", "dre", "eix", "eixer", "tzar", "eixes",
            "ides", "ïdes", "it", "ït", "ïda", "aba", "ada", "ades", "ida",
            "ía", "iera", "ad", "ed", "its", "id", "ids", "ase", "iese", "aste",
            "iste", "an", "aban", "ían", "aran", "ieran", "asen", "iesen",
            "aron", "ieron", "ado", "ido", "iendo", "ió", "ar", "ir", "as",
            "ieu", "ii", "io", "ià", "ess", "essin", "essis", "ass", "assin",
            "assis", "essim", "èssim", "èssiu", "abas", "adas", "idas", "ías",
            "aras", "ieras", "ases", "ieses", "ís", "áis", "abais", "íais",
            "arais", "ierais", "aseis", "ieseis", "asteis", "isteis", "ados",
            "idos", "amos", "ábamos", "íamos", "imos", "ques", "áramos",
            "iéramos", "iésemos", "ásemos", "ira", "iran", "irem", "iren",
            "ires", "ireu", "iria", "irien", "iries", "irà", "iràs", "irè",
            "irìem", "irìeu", "isquen", "iguem", "igueu", "esqui", "esquin",
            "esquis", "eixi", "eixin", "eixis", "eixen", "eixo", "isin", "isis",
            "esques", "sis", "sin", "int", "iríem", "iríeu", "isc", "atges",
            "esca", "esquen", "issen", "isses", "issin", "issis", "isca",
            "issiu", "issim", "ïsc", "ïsca", "ïssin", "íssiu", "íssim", "ïssis",
            "ïguem", "ïgueu", "ïra", "ïren", "ïres", "ïsquen", "ïsques",
            "ïssen", "ïsses", "ïxo", "ïxen", "ïxes", "ïx", "ixo", "ixen",
            "ixes", "ix", "ixa", "inin", "inis", "ini", "ineu", "itza", "itzi",
            "itzeu", "itzis", "itzo", "itz", "itzà", "arem", "in", "às", "iï",
            "iïn", "iïs",
        ],
        // 1: delete in R2
        [
            "ando",
        ],
    ];
    size_t g;
    const k = longest(b, n, groups, g);
    if (k && n - k >= (g == 0 ? p1 : p2))
        n -= k;
}

// Residual suffixes: deleted in R1 (iqu → ic in R1).
void residualSuffix(dchar[] b, ref size_t n, size_t p1) @nogc nothrow @safe
{
    static immutable dstring[][] groups = [
        // 0: delete in R1
        [
            "os", "a", "o", "á", "à", "í", "ó", "e", "é", "eu", "iu", "is", "i",
            "ir", "s", "ì", "itz", "ï", "ïn", "ïs", "it",
        ],
        // 1: → ic in R1
        [
            "iqu",
        ],
    ];
    size_t g;
    const k = longest(b, n, groups, g);
    if (!k || n - k < p1)
        return;
    if (g == 0)
        n -= k;
    else
        replaceEnd(b, n, k, "ic");
}
