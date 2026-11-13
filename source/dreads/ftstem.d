module dreads.ftstem;

// The stemmers by LANGUAGE (F2c): the Snowball family of algorithms, each
// written here from its published description (snowballstem.org — the
// algorithms, never generated code; FT-PLAN.md D-FT1). redis:8 accepts 29
// languages; `chinese` does not stem (it segments words instead).
//
// Every stemmer works in place on the word's code points: `b[0 .. n]` with
// room for a few more, returning the stem's length.

import dreads.fttext : encodeUtf8;

enum Lang : ubyte
{
    english,
    arabic,
    armenian,
    basque,
    catalan,
    danish,
    dutch,
    finnish,
    french,
    german,
    greek,
    hindi,
    hungarian,
    indonesian,
    irish,
    italian,
    lithuanian,
    nepali,
    norwegian,
    portuguese,
    romanian,
    russian,
    serbian,
    spanish,
    swedish,
    tamil,
    turkish,
    yiddish,
    chinese,
}

/// The names, as FT.INFO prints them.
static immutable string[Lang.max + 1] langNames = [
    "english", "arabic", "armenian", "basque", "catalan", "danish", "dutch", "finnish", "french",
    "german", "greek", "hindi", "hungarian", "indonesian", "irish", "italian", "lithuanian", "nepali",
    "norwegian", "portuguese", "romanian", "russian", "serbian", "spanish", "swedish", "tamil",
    "turkish", "yiddish", "chinese",
];

/// A LANGUAGE name (case-insensitive).
bool parseLang(scope const(char)[] s, out Lang l) @nogc nothrow pure @safe
{
    foreach (i, nm; langNames)
    {
        if (nm.length != s.length)
            continue;
        bool eq = true;
        foreach (k, ch; s)
        {
            immutable c = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
            if (c != nm[k])
            {
                eq = false;
                break;
            }
        }
        if (eq)
        {
            l = cast(Lang) i;
            return true;
        }
    }
    return false;
}

/// A language's in-place stemmer over code points (null: no stemming).
alias StemFn = size_t function(dchar[] b, size_t n) @nogc nothrow @safe;

private StemFn stemmerOf(Lang l) @nogc nothrow @safe
{
    import dreads.stem.arabic : stemArabic;
    import dreads.stem.armenian : stemArmenian;
    import dreads.stem.basque : stemBasque;
    import dreads.stem.catalan : stemCatalan;
    import dreads.stem.danish : stemDanish;
    import dreads.stem.dutch : stemDutch;
    import dreads.stem.finnish : stemFinnish;
    import dreads.stem.french : stemFrench;
    import dreads.stem.german : stemGerman;
    import dreads.stem.greek : stemGreek;
    import dreads.stem.hindi : stemHindi;
    import dreads.stem.hungarian : stemHungarian;
    import dreads.stem.indonesian : stemIndonesian;
    import dreads.stem.irish : stemIrish;
    import dreads.stem.italian : stemItalian;
    import dreads.stem.lithuanian : stemLithuanian;
    import dreads.stem.nepali : stemNepali;
    import dreads.stem.norwegian : stemNorwegian;
    import dreads.stem.portuguese : stemPortuguese;
    import dreads.stem.romanian : stemRomanian;
    import dreads.stem.russian : stemRussian;
    import dreads.stem.serbian : stemSerbian;
    import dreads.stem.spanish : stemSpanish;
    import dreads.stem.swedish : stemSwedish;
    import dreads.stem.tamil : stemTamil;
    import dreads.stem.turkish : stemTurkish;
    import dreads.stem.yiddish : stemYiddish;

    switch (l)
    {
    case Lang.arabic:
        return &stemArabic;
    case Lang.armenian:
        return &stemArmenian;
    case Lang.basque:
        return &stemBasque;
    case Lang.catalan:
        return &stemCatalan;
    case Lang.danish:
        return &stemDanish;
    case Lang.dutch:
        return &stemDutch;
    case Lang.finnish:
        return &stemFinnish;
    case Lang.french:
        return &stemFrench;
    case Lang.german:
        return &stemGerman;
    case Lang.greek:
        return &stemGreek;
    case Lang.hindi:
        return &stemHindi;
    case Lang.hungarian:
        return &stemHungarian;
    case Lang.indonesian:
        return &stemIndonesian;
    case Lang.irish:
        return &stemIrish;
    case Lang.italian:
        return &stemItalian;
    case Lang.lithuanian:
        return &stemLithuanian;
    case Lang.nepali:
        return &stemNepali;
    case Lang.norwegian:
        return &stemNorwegian;
    case Lang.portuguese:
        return &stemPortuguese;
    case Lang.romanian:
        return &stemRomanian;
    case Lang.russian:
        return &stemRussian;
    case Lang.serbian:
        return &stemSerbian;
    case Lang.spanish:
        return &stemSpanish;
    case Lang.swedish:
        return &stemSwedish;
    case Lang.tamil:
        return &stemTamil;
    case Lang.turkish:
        return &stemTurkish;
    case Lang.yiddish:
        return &stemYiddish;
    default:
        return null; // (english: stemEnglish; chinese: no stemming)
    }
}

/// Stem `w` (lowercase UTF-8) in language `l` into `outb` (>= w.length + 8
/// bytes); returns the stem (`w`'s bytes copied when it does not change).
const(char)[] stemFor(Lang l, scope const(char)[] w, return char[] outb) @nogc nothrow @trusted
{
    import dreads.fttext : stemEnglish;

    if (l == Lang.english)
        return stemEnglish(w, outb);
    auto fn = stemmerOf(l);
    if (fn is null || w.length + 8 > outb.length)
        return copyOut(w, outb);
    // decode to code points
    dchar[160] b = void;
    size_t n = 0, i = 0;
    while (i < w.length)
    {
        if (n + 16 >= b.length)
            return copyOut(w, outb); // (absurdly long: left alone)
        immutable c0 = cast(ubyte) w[i];
        if (c0 < 0x80)
        {
            b[n++] = c0;
            i++;
            continue;
        }
        size_t len = (c0 & 0xE0) == 0xC0 ? 2 : (c0 & 0xF0) == 0xE0 ? 3 : (c0 & 0xF8) == 0xF0 ? 4 : 1;
        if (i + len > w.length)
            len = 1;
        dchar cp = len == 1 ? c0 : len == 2 ? (c0 & 0x1F) : len == 3 ? (c0 & 0x0F) : (c0 & 0x07);
        foreach (k; 1 .. len)
            cp = (cp << 6) | (w[i + k] & 0x3F);
        b[n++] = cp;
        i += len;
    }
    immutable m = fn(b[], n);
    size_t o = 0;
    foreach (c; b[0 .. m])
    {
        if (o + 4 > outb.length)
            return copyOut(w, outb);
        o += encodeUtf8(c, outb[o .. $]);
    }
    return outb[0 .. o];
}

private const(char)[] copyOut(scope const(char)[] w, return char[] outb) @nogc nothrow @safe
{
    outb[0 .. w.length] = w[];
    return outb[0 .. w.length];
}
