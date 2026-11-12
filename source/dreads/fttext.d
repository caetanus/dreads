module dreads.fttext;

// Full-text building blocks for the Query Engine's TEXT fields (F2): Unicode
// lowercasing, the document tokenizer, the default stopword list, and the
// English stemmer (Porter2 — the Snowball "english" algorithm, written here
// from its public description; no Snowball/RediSearch code was used).
//
// Wire facts these follow (redis 8.10.2, black box):
// - Separators: TAB, SPACE and !"#$%&'()*+,-./:;<=>?@[]^`{|}~ — nothing else
//   (not \n, not `_`, not bytes >= 0x80). A backslash makes the next byte
//   part of the token.
// - Tokens are lowercased per code point (full lowercase: `İ` -> `i̇`; `ß`
//   stays — lowercasing, not case folding).
// - Stopwords are dropped and take no position.
// - A token whose stem differs is indexed twice: as itself and as `+<stem>`.

import core.stdc.string : memcpy;

// ------------------------------------------------------------------ separators

private static immutable bool[256] gSep = () {
    bool[256] t;
    foreach (c; "\t !\"#$%&'()*+,-./:;<=>?@[]^`{|}~")
        t[c] = true;
    return t;
}();

bool isTextSep(char c) @nogc nothrow pure @safe
{
    return gSep[cast(ubyte) c];
}

// ------------------------------------------------------------------ lowercase

/// Lowercase UTF-8 `s` into `buf` (needs 2 * s.length bytes); returns the
/// written slice. Invalid UTF-8 bytes are copied as they are.
char[] lowerUtf8(scope const(char)[] s, return char[] buf) @nogc nothrow @trusted
{
    import std.uni : toLower;

    size_t o = 0;
    size_t i = 0;
    while (i < s.length)
    {
        immutable c0 = cast(ubyte) s[i];
        if (c0 < 0x80)
        {
            buf[o++] = c0 >= 'A' && c0 <= 'Z' ? cast(char)(c0 + 32) : cast(char) c0;
            i++;
            continue;
        }
        dchar cp;
        size_t len;
        if ((c0 & 0xE0) == 0xC0 && i + 1 < s.length && (s[i + 1] & 0xC0) == 0x80)
        {
            cp = ((c0 & 0x1F) << 6) | (s[i + 1] & 0x3F);
            len = 2;
        }
        else if ((c0 & 0xF0) == 0xE0 && i + 2 < s.length && (s[i + 1] & 0xC0) == 0x80
                && (s[i + 2] & 0xC0) == 0x80)
        {
            cp = ((c0 & 0x0F) << 12) | ((s[i + 1] & 0x3F) << 6) | (s[i + 2] & 0x3F);
            len = 3;
        }
        else if ((c0 & 0xF8) == 0xF0 && i + 3 < s.length && (s[i + 1] & 0xC0) == 0x80
                && (s[i + 2] & 0xC0) == 0x80 && (s[i + 3] & 0xC0) == 0x80)
        {
            cp = ((c0 & 0x07) << 18) | ((s[i + 1] & 0x3F) << 12) | ((s[i + 2] & 0x3F) << 6)
                | (s[i + 3] & 0x3F);
            len = 4;
        }
        else
        {
            buf[o++] = cast(char) c0;
            i++;
            continue;
        }
        if (cp == 0x130)
        {
            // the one unconditional multi-code-point lowercase: İ -> i + U+0307
            buf[o++] = 'i';
            buf[o++] = cast(char) 0xCC;
            buf[o++] = cast(char) 0x87;
            i += len;
            continue;
        }
        immutable lc = toLower(cp);
        if (lc == cp)
        {
            buf[o .. o + len] = s[i .. i + len];
            o += len;
        }
        else
            o += encodeUtf8(lc, buf[o .. $]);
        i += len;
    }
    return buf[0 .. o];
}

size_t encodeUtf8(dchar c, char[] b) @nogc nothrow pure @safe
{
    if (c < 0x80)
    {
        b[0] = cast(char) c;
        return 1;
    }
    if (c < 0x800)
    {
        b[0] = cast(char)(0xC0 | (c >> 6));
        b[1] = cast(char)(0x80 | (c & 0x3F));
        return 2;
    }
    if (c < 0x10000)
    {
        b[0] = cast(char)(0xE0 | (c >> 12));
        b[1] = cast(char)(0x80 | ((c >> 6) & 0x3F));
        b[2] = cast(char)(0x80 | (c & 0x3F));
        return 3;
    }
    b[0] = cast(char)(0xF0 | (c >> 18));
    b[1] = cast(char)(0x80 | ((c >> 12) & 0x3F));
    b[2] = cast(char)(0x80 | ((c >> 6) & 0x3F));
    b[3] = cast(char)(0x80 | (c & 0x3F));
    return 4;
}

// ------------------------------------------------------------------ stopwords

/// The default stopword list (as the docs list it; confirmed on the wire).
static immutable string[33] gDefaultStopwords = [
    "a", "is", "the", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if",
    "in", "into", "it", "no", "not", "of", "on", "or", "such", "that", "their", "then",
    "there", "these", "they", "this", "to", "was", "will", "with"
];

bool isDefaultStopword(scope const(char)[] w) @nogc nothrow pure @safe
{
    if (w.length < 1 || w.length > 5)
        return false;
    foreach (s; gDefaultStopwords)
        if (s == w)
            return true;
    return false;
}

// ------------------------------------------------------------------ tokenizer

/// Split a document value into raw tokens (escapes resolved, NOT lowercased):
/// `sink(token)` for each. `scratch` holds escaped tokens (>= text.length).
void eachRawToken(scope const(char)[] text, char[] scratch,
        scope void delegate(scope const(char)[]) @nogc nothrow sink) @nogc nothrow
{
    size_t i = 0;
    while (i < text.length)
    {
        while (i < text.length && isTextSep(text[i]))
            i++;
        if (i >= text.length)
            break;
        immutable s = i;
        bool esc = false;
        while (i < text.length && !isTextSep(text[i]))
        {
            if (text[i] == '\\' && i + 1 < text.length)
            {
                esc = true;
                i += 2;
                continue;
            }
            i++;
        }
        if (!esc)
        {
            sink(text[s .. i]);
            continue;
        }
        size_t n = 0;
        for (size_t k = s; k < i; k++)
        {
            if (text[k] == '\\' && k + 1 < i)
                k++;
            scratch[n++] = text[k];
        }
        sink(scratch[0 .. n]);
    }
}

// ------------------------------------------------------------------ Porter2

/// Stem `w` (lowercase UTF-8) with the English Snowball algorithm into `outb`
/// (>= w.length + 4 bytes); returns the stem (may be `w`'s bytes copied).
const(char)[] stemEnglish(scope const(char)[] w, return char[] outb) @nogc nothrow @trusted
{
    // work on code points: the algorithm's "letters"
    dchar[128] b = void;
    size_t n = 0;
    {
        size_t i = 0;
        while (i < w.length)
        {
            if (n == b.length)
                return copyOut(w, outb); // absurdly long: left alone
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
    }
    auto P = Porter2(b[0 .. n]);
    auto r = P.run();
    size_t o = 0;
    foreach (c; r)
        o += encodeUtf8(c, outb[o .. $]);
    return outb[0 .. o];
}

private const(char)[] copyOut(scope const(char)[] w, return char[] outb) @nogc nothrow @safe
{
    outb[0 .. w.length] = w[];
    return outb[0 .. w.length];
}

private struct Porter2
{
    dchar[] w; // the word; its length shrinks/grows within the caller's buffer
    size_t n;
    size_t p1, p2;

    this(dchar[] word) @nogc nothrow @safe
    {
        w = word;
        n = word.length;
    }

    static bool isV(dchar c) @nogc nothrow pure @safe
    {
        return c == 'a' || c == 'e' || c == 'i' || c == 'o' || c == 'u' || c == 'y';
    }

    bool endsWith(scope const(char)[] s) const @nogc nothrow @safe
    {
        if (s.length > n)
            return false;
        foreach (k, ch; s)
            if (w[n - s.length + k] != ch)
                return false;
        return true;
    }

    bool eqWord(scope const(char)[] s) const @nogc nothrow @safe
    {
        return s.length == n && endsWith(s);
    }

    void setEnd(size_t cut, scope const(char)[] repl) @nogc nothrow @safe
    {
        // replace w[cut .. n] by repl
        foreach (k, ch; repl)
            w[cut + k] = ch;
        n = cut + repl.length;
    }

    /// The word ends in a short syllable (at position `e` = its end).
    bool shortV(size_t e) const @nogc nothrow @safe
    {
        // non-v_WXY v non-v   |   (start) v non-v
        if (e >= 3)
        {
            immutable c = w[e - 1], v = w[e - 2], pre = w[e - 3];
            if (!isV(c) && c != 'w' && c != 'x' && c != 'Y' && isV(v) && !isV(pre))
                return true;
        }
        if (e == 2)
            return isV(w[0]) && !isV(w[1]);
        return false;
    }

    bool hasVowelBefore(size_t e) const @nogc nothrow @safe
    {
        foreach (k; 0 .. e)
            if (isV(w[k]))
                return true;
        return false;
    }

    dchar[] run() @nogc nothrow @safe
    {
        // exception1
        static immutable string[2][11] ex1 = [
            ["skis", "ski"], ["skies", "sky"], ["dying", "die"], ["lying", "lie"],
            ["tying", "tie"], ["idly", "idl"], ["gently", "gentl"], ["ugly", "ugli"],
            ["early", "earli"], ["only", "onli"], ["singly", "singl"]
        ];
        foreach (ref e; ex1)
            if (eqWord(e[0]))
            {
                setEnd(0, e[1]);
                return w[0 .. n];
            }
        foreach (s; ["sky", "news", "howe", "atlas", "cosmos", "bias", "andes"])
            if (eqWord(s))
                return w[0 .. n];
        if (n < 3)
            return w[0 .. n];
        // prelude: initial apostrophe; y -> Y at the start or after a vowel
        if (w[0] == '\'')
        {
            foreach (k; 1 .. n)
                w[k - 1] = w[k];
            n--;
        }
        if (n && w[0] == 'y')
            w[0] = 'Y';
        foreach (k; 1 .. n)
            if (w[k] == 'y' && isV(w[k - 1]))
                w[k] = 'Y';
        markRegions();
        step1a();
        static immutable string[8] ex2 = [
            "inning", "outing", "canning", "herring", "earring", "proceed", "exceed",
            "succeed"
        ];
        bool stop = false;
        foreach (s; ex2)
            if (eqWord(s))
                stop = true;
        if (!stop)
        {
            step1b();
            step1c();
            step2();
            step3();
            step4();
            step5();
        }
        foreach (k; 0 .. n)
            if (w[k] == 'Y')
                w[k] = 'y';
        return w[0 .. n];
    }

    void markRegions() @nogc nothrow @safe
    {
        p1 = n;
        p2 = n;
        size_t i = 0;
        bool pref = false;
        foreach (s; ["gener", "commun", "arsen"])
            if (n >= s.length)
            {
                bool m = true;
                foreach (k, ch; s)
                    if (w[k] != ch)
                    {
                        m = false;
                        break;
                    }
                if (m)
                {
                    p1 = s.length;
                    pref = true;
                    break;
                }
            }
        if (!pref)
            p1 = afterVnv(0);
        p2 = afterVnv(p1);
    }

    /// Position after the first non-vowel following a vowel, from `s` (or n).
    size_t afterVnv(size_t s) const @nogc nothrow @safe
    {
        size_t i = s;
        while (i < n && !isV(w[i]))
            i++;
        while (i < n && isV(w[i]))
            i++;
        if (i >= n)
            return n;
        return i + 1;
    }

    void step1a() @nogc nothrow @safe
    {
        // step 0: ' 's 's'
        if (endsWith("'s'"))
            n -= 3;
        else if (endsWith("'s"))
            n -= 2;
        else if (endsWith("'"))
            n -= 1;
        if (endsWith("sses"))
            setEnd(n - 4, "ss");
        else if (endsWith("ied") || endsWith("ies"))
        {
            immutable cut = n - 3;
            setEnd(cut, cut > 1 ? "i" : "ie");
        }
        else if (endsWith("us") || endsWith("ss"))
        {
        }
        else if (endsWith("s"))
        {
            // delete if the part before the letter preceding the s has a vowel
            immutable cut = n - 1;
            if (cut >= 1 && hasVowelBefore(cut - 1))
                n = cut;
        }
    }

    void step1b() @nogc nothrow @safe
    {
        size_t sl = 0;
        bool eed = false;
        if (endsWith("eedly"))
        {
            sl = 5;
            eed = true;
        }
        else if (endsWith("ingly"))
            sl = 5;
        else if (endsWith("edly"))
            sl = 4;
        else if (endsWith("eed"))
        {
            sl = 3;
            eed = true;
        }
        else if (endsWith("ing"))
            sl = 3;
        else if (endsWith("ed"))
            sl = 2;
        if (sl == 0)
            return;
        immutable cut = n - sl;
        if (eed)
        {
            if (cut >= p1)
                setEnd(cut, "ee");
            return;
        }
        if (!hasVowelBefore(cut))
            return;
        n = cut;
        if (endsWith("at") || endsWith("bl") || endsWith("iz"))
        {
            setEnd(n, "e");
            return;
        }
        foreach (d; ["bb", "dd", "ff", "gg", "mm", "nn", "pp", "rr", "tt"])
            if (endsWith(d))
            {
                n--;
                return;
            }
        if (n == p1 && shortV(n))
            setEnd(n, "e");
    }

    void step1c() @nogc nothrow @safe
    {
        if (n >= 3 && (w[n - 1] == 'y' || w[n - 1] == 'Y') && !isV(w[n - 2]))
            w[n - 1] = 'i';
    }

    /// The longest of `list` (suffix, replacement) that ends the word: its index or -1.
    int longest(scope const(string[2])[] list) const @nogc nothrow @safe
    {
        int best = -1;
        size_t bl = 0;
        foreach (k, ref e; list)
            if (e[0].length > bl && endsWith(e[0]))
            {
                best = cast(int) k;
                bl = e[0].length;
            }
        return best;
    }

    void step2() @nogc nothrow @safe
    {
        static immutable string[2][24] t = [
            ["tional", "tion"], ["enci", "ence"], ["anci", "ance"], ["abli", "able"],
            ["entli", "ent"], ["izer", "ize"], ["ization", "ize"], ["ational", "ate"],
            ["ation", "ate"], ["ator", "ate"], ["alism", "al"], ["aliti", "al"],
            ["alli", "al"], ["fulness", "ful"], ["ousli", "ous"], ["ousness", "ous"],
            ["iveness", "ive"], ["iviti", "ive"], ["biliti", "ble"], ["bli", "ble"],
            ["ogi", "og"], ["fulli", "ful"], ["lessli", "less"], ["li", ""]
        ];
        immutable k = longest(t[]);
        if (k < 0)
            return;
        immutable cut = n - t[k][0].length;
        if (cut < p1)
            return;
        if (t[k][0] == "ogi")
        {
            if (cut >= 1 && w[cut - 1] == 'l')
                setEnd(cut, "og");
            return;
        }
        if (t[k][0] == "li")
        {
            if (cut >= 1 && isLiEnding(w[cut - 1]))
                n = cut;
            return;
        }
        setEnd(cut, t[k][1]);
    }

    static bool isLiEnding(dchar c) @nogc nothrow pure @safe
    {
        foreach (x; "cdeghkmnrt")
            if (c == x)
                return true;
        return false;
    }

    void step3() @nogc nothrow @safe
    {
        static immutable string[2][9] t = [
            ["tional", "tion"], ["ational", "ate"], ["alize", "al"], ["icate", "ic"],
            ["iciti", "ic"], ["ical", "ic"], ["ful", ""], ["ness", ""], ["ative", ""]
        ];
        immutable k = longest(t[]);
        if (k < 0)
            return;
        immutable cut = n - t[k][0].length;
        if (cut < p1)
            return;
        if (t[k][0] == "ative")
        {
            if (cut >= p2)
                n = cut;
            return;
        }
        setEnd(cut, t[k][1]);
    }

    void step4() @nogc nothrow @safe
    {
        static immutable string[2][18] t = [
            ["al", ""], ["ance", ""], ["ence", ""], ["er", ""], ["ic", ""], ["able", ""],
            ["ible", ""], ["ant", ""], ["ement", ""], ["ment", ""], ["ent", ""], ["ism", ""],
            ["ate", ""], ["iti", ""], ["ous", ""], ["ive", ""], ["ize", ""], ["ion", ""]
        ];
        immutable k = longest(t[]);
        if (k < 0)
            return;
        immutable cut = n - t[k][0].length;
        if (cut < p2)
            return;
        if (t[k][0] == "ion")
        {
            if (cut >= 1 && (w[cut - 1] == 's' || w[cut - 1] == 't'))
                n = cut;
            return;
        }
        n = cut;
    }

    void step5() @nogc nothrow @safe
    {
        if (n == 0)
            return;
        if (w[n - 1] == 'e')
        {
            immutable cut = n - 1;
            if (cut >= p2 || (cut >= p1 && !shortV(cut)))
                n = cut;
        }
        else if (w[n - 1] == 'l')
        {
            immutable cut = n - 1;
            if (cut >= p2 && cut >= 1 && w[cut - 1] == 'l')
                n = cut;
        }
    }
}

// ------------------------------------------------------------------ tests

unittest
{
    char[64] ob;
    static immutable string[2][] cases = [
        ["generously", "generous"], ["dying", "die"], ["skies", "sky"], ["news", "news"],
        ["communication", "communic"], ["running", "run"], ["worlds", "world"],
        ["hopping", "hop"], ["hoped", "hope"], ["luxuriating", "luxuri"],
        ["caresses", "caress"], ["ponies", "poni"], ["ties", "tie"], ["cats", "cat"],
        ["gas", "gas"], ["this", "this"], ["agreed", "agre"], ["cry", "cri"], ["by", "by"],
        ["say", "say"], ["consign", "consign"], ["consigned", "consign"],
        ["knightly", "knight"], ["kneeling", "kneel"], ["hello", "hello"]
    ];
    foreach (ref c; cases)
    {
        auto s = stemEnglish(c[0], ob[]);
        assert(s == c[1], c[0]);
    }
    char[64] lb;
    assert(lowerUtf8("ÉCOLE Straße ΑΒΓ", lb[]) == "école straße αβγ");
    assert(lowerUtf8("İx", lb[]) == "i̇x");
    assert(isTextSep(',') && !isTextSep('_') && !isTextSep('\n'));
}
