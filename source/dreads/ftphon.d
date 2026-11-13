module dreads.ftphon;

// PHONETIC dm:xx (F2b): the Double Metaphone primary code of a word — the
// public algorithm (Lawrence Philips, 2000), written here from its rules.
// redis:8 (black box) indexes and expands only the PRIMARY code, at most 4
// characters, under the term `<CODE`; every language (en/fr/pt/es) runs the
// same algorithm.

/// The primary Double Metaphone code of `word` (any case) into `out_`
/// (at least 8 bytes); empty when the word yields none.
const(char)[] doubleMetaphone(scope const(char)[] word, return scope char[] out_) @nogc nothrow pure @safe
{
    enum MAXW = 64;
    char[MAXW + 8] w = 0;
    immutable len = word.length < MAXW ? word.length : MAXW;
    foreach (k; 0 .. len)
    {
        immutable c = word[k];
        w[k] = c >= 'a' && c <= 'z' ? cast(char)(c - 32) : c;
    }
    immutable long length = cast(long) len;
    immutable long last = length - 1;
    size_t np = 0;

    // (past the end the word reads as blanks — "JOSE " — before it, nothing)
    char at(long i)
    {
        return i < 0 ? '\0' : i < length ? w[cast(size_t) i] : ' ';
    }

    bool isVowel(long i)
    {
        immutable c = at(i);
        return c == 'A' || c == 'E' || c == 'I' || c == 'O' || c == 'U' || c == 'Y';
    }

    // the substring of `n` chars at `start` is one of `opts`
    bool sa(long start, size_t n, scope const(string)[] opts...)
    {
        if (start < 0 || start + cast(long) n > length)
        {
            // (a pattern ending in a blank matches the end of the word)
            if (start < 0 || start + cast(long) n != length + 1)
                return false;
            foreach (o; opts)
                if (o.length == n && o[n - 1] == ' ' && w[cast(size_t) start .. cast(size_t) length] == o[0 .. n - 1])
                    return true;
            return false;
        }
        auto s = w[cast(size_t) start .. cast(size_t) start + n];
        foreach (o; opts)
            if (o.length == n && s == o)
                return true;
        return false;
    }

    void add(scope const(char)[] p)
    {
        foreach (c; p)
            if (np < out_.length)
                out_[np++] = c;
    }

    bool slavo = false;
    foreach (k; 0 .. len)
        if (w[k] == 'W' || w[k] == 'K')
            slavo = true;
    if (!slavo)
        foreach (k; 0 .. len)
            if ((w[k] == 'C' && k + 1 < len && w[k + 1] == 'Z')
                    || (w[k] == 'W' && k + 3 < len && w[k + 1 .. k + 4] == "ITZ"))
                slavo = true;

    long cur = 0;
    if (sa(0, 2, "GN", "KN", "PN", "WR", "PS"))
        cur += 1;
    if (at(0) == 'X')
    {
        add("S");
        cur += 1;
    }
    while (np < 4 && cur < length)
    {
        immutable c = at(cur);
        switch (c)
        {
        case 'A', 'E', 'I', 'O', 'U', 'Y':
            if (cur == 0)
                add("A");
            cur += 1;
            break;
        case 'B':
            add("P");
            cur += at(cur + 1) == 'B' ? 2 : 1;
            break;
        case 'C':
            if (cur > 1 && !isVowel(cur - 2) && sa(cur - 1, 3, "ACH") && at(cur + 2) != 'I'
                    && (at(cur + 2) != 'E' || sa(cur - 2, 6, "BACHER", "MACHER")))
            {
                add("K");
                cur += 2;
                break;
            }
            if (cur == 0 && sa(cur, 6, "CAESAR"))
            {
                add("S");
                cur += 2;
                break;
            }
            if (sa(cur, 4, "CHIA"))
            {
                add("K");
                cur += 2;
                break;
            }
            if (sa(cur, 2, "CH"))
            {
                if (cur > 0 && sa(cur, 4, "CHAE"))
                {
                    add("K");
                    cur += 2;
                    break;
                }
                if (cur == 0 && (sa(cur + 1, 5, "HARAC", "HARIS") || sa(cur + 1, 3, "HOR", "HYM", "HIA", "HEM"))
                        && !sa(0, 5, "CHORE"))
                {
                    add("K");
                    cur += 2;
                    break;
                }
                if (sa(0, 4, "VAN ", "VON ") || sa(0, 3, "SCH") || sa(cur - 2, 6, "ORCHES", "ARCHIT", "ORCHID")
                        || sa(cur + 2, 1, "T", "S") || ((sa(cur - 1, 1, "A", "O", "U", "E") || cur == 0)
                            && sa(cur + 2, 1, "L", "R", "N", "M", "B", "H", "F", "V", "W", " ")))
                    add("K");
                else if (cur > 0)
                    add(sa(0, 2, "MC") ? "K" : "X");
                else
                    add("X");
                cur += 2;
                break;
            }
            if (sa(cur, 2, "CZ") && !sa(cur - 2, 4, "WICZ"))
            {
                add("S");
                cur += 2;
                break;
            }
            if (sa(cur + 1, 3, "CIA"))
            {
                add("X");
                cur += 3;
                break;
            }
            if (sa(cur, 2, "CC") && !(cur == 1 && at(0) == 'M'))
            {
                if (sa(cur + 2, 1, "I", "E", "H") && !sa(cur + 2, 2, "HU"))
                {
                    if ((cur == 1 && at(cur - 1) == 'A') || sa(cur - 1, 5, "UCCEE", "UCCES"))
                        add("KS");
                    else
                        add("X");
                    cur += 3;
                    break;
                }
                add("K");
                cur += 2;
                break;
            }
            if (sa(cur, 2, "CK", "CG", "CQ"))
            {
                add("K");
                cur += 2;
                break;
            }
            if (sa(cur, 2, "CI", "CE", "CY"))
            {
                add("S");
                cur += 2;
                break;
            }
            add("K");
            if (sa(cur + 1, 2, " C", " Q", " G"))
                cur += 3;
            else if (sa(cur + 1, 1, "C", "K", "Q") && !sa(cur + 1, 2, "CE", "CI"))
                cur += 2;
            else
                cur += 1;
            break;
        case 'D':
            if (sa(cur, 2, "DG"))
            {
                if (sa(cur + 2, 1, "I", "E", "Y"))
                {
                    add("J");
                    cur += 3;
                }
                else
                {
                    add("TK");
                    cur += 2;
                }
                break;
            }
            add("T");
            cur += sa(cur, 2, "DT", "DD") ? 2 : 1;
            break;
        case 'F':
            cur += at(cur + 1) == 'F' ? 2 : 1;
            add("F");
            break;
        case 'G':
            if (at(cur + 1) == 'H')
            {
                if (cur > 0 && !isVowel(cur - 1))
                {
                    add("K");
                    cur += 2;
                    break;
                }
                if (cur == 0)
                {
                    add(at(cur + 2) == 'I' ? "J" : "K");
                    cur += 2;
                    break;
                }
                if ((cur > 1 && sa(cur - 2, 1, "B", "H", "D")) || (cur > 2 && sa(cur - 3, 1, "B", "H", "D"))
                        || (cur > 3 && sa(cur - 4, 1, "B", "H")))
                {
                    cur += 2;
                    break;
                }
                if (cur > 2 && at(cur - 1) == 'U' && sa(cur - 3, 1, "C", "G", "L", "R", "T"))
                    add("F");
                else if (cur > 0 && at(cur - 1) != 'I')
                    add("K");
                cur += 2;
                break;
            }
            if (at(cur + 1) == 'N')
            {
                if (cur == 1 && isVowel(0) && !slavo)
                    add("KN");
                else if (!sa(cur + 2, 2, "EY") && at(cur + 1) != 'Y' && !slavo)
                    add("N");
                else
                    add("KN");
                cur += 2;
                break;
            }
            if (sa(cur + 1, 2, "LI") && !slavo)
            {
                add("KL");
                cur += 2;
                break;
            }
            if (cur == 0 && (at(cur + 1) == 'Y' || sa(cur + 1, 2, "ES", "EP", "EB", "EL", "EY", "IB", "IL",
                    "IN", "IE", "EI", "ER")))
            {
                add("K");
                cur += 2;
                break;
            }
            if ((sa(cur + 1, 2, "ER") || at(cur + 1) == 'Y') && !sa(0, 6, "DANGER", "RANGER", "MANGER")
                    && !sa(cur - 1, 1, "E", "I") && !sa(cur - 1, 3, "RGY", "OGY"))
            {
                add("K");
                cur += 2;
                break;
            }
            if (sa(cur + 1, 1, "E", "I", "Y") || sa(cur - 1, 4, "AGGI", "OGGI"))
            {
                if (sa(0, 4, "VAN ", "VON ") || sa(0, 3, "SCH") || sa(cur + 1, 2, "ET"))
                    add("K");
                else
                    add("J");
                cur += 2;
                break;
            }
            cur += at(cur + 1) == 'G' ? 2 : 1;
            add("K");
            break;
        case 'H':
            if ((cur == 0 || isVowel(cur - 1)) && isVowel(cur + 1))
            {
                add("H");
                cur += 2;
            }
            else
                cur += 1;
            break;
        case 'J':
            if (sa(cur, 4, "JOSE") || sa(0, 4, "SAN "))
            {
                if ((cur == 0 && at(cur + 4) == ' ') || sa(0, 4, "SAN "))
                    add("H");
                else
                    add("J");
                cur += 1;
                break;
            }
            if (cur == 0 && !sa(cur, 4, "JOSE"))
                add("J");
            else if (isVowel(cur - 1) && !slavo && (at(cur + 1) == 'A' || at(cur + 1) == 'O'))
                add("J");
            else if (cur == last)
                add("J");
            else if (!sa(cur + 1, 1, "L", "T", "K", "S", "N", "M", "B", "Z") && !sa(cur - 1, 1, "S", "K", "L"))
                add("J");
            cur += at(cur + 1) == 'J' ? 2 : 1;
            break;
        case 'K':
            cur += at(cur + 1) == 'K' ? 2 : 1;
            add("K");
            break;
        case 'L':
            if (at(cur + 1) == 'L')
            {
                if ((cur == length - 3 && sa(cur - 1, 4, "ILLO", "ILLA", "ALLE"))
                        || ((sa(last - 1, 2, "AS", "OS") || sa(last, 1, "A", "O")) && sa(cur - 1, 4, "ALLE")))
                {
                    add("L");
                    cur += 2;
                    break;
                }
                cur += 2;
            }
            else
                cur += 1;
            add("L");
            break;
        case 'M':
            if ((sa(cur - 1, 3, "UMB") && (cur + 1 == last || sa(cur + 2, 2, "ER"))) || at(cur + 1) == 'M')
                cur += 2;
            else
                cur += 1;
            add("M");
            break;
        case 'N':
            cur += at(cur + 1) == 'N' ? 2 : 1;
            add("N");
            break;
        case 'P':
            if (at(cur + 1) == 'H')
            {
                add("F");
                cur += 2;
                break;
            }
            cur += sa(cur + 1, 1, "P", "B") ? 2 : 1;
            add("P");
            break;
        case 'Q':
            cur += at(cur + 1) == 'Q' ? 2 : 1;
            add("K");
            break;
        case 'R':
            // (a French final -IER: no R in the primary code)
            if (!(cur == last && !slavo && sa(cur - 2, 2, "IE") && !sa(cur - 4, 2, "ME", "MA")))
                add("R");
            cur += at(cur + 1) == 'R' ? 2 : 1;
            break;
        case 'S':
            if (sa(cur - 1, 3, "ISL", "YSL"))
            {
                cur += 1;
                break;
            }
            if (cur == 0 && sa(cur, 5, "SUGAR"))
            {
                add("X");
                cur += 1;
                break;
            }
            if (sa(cur, 2, "SH"))
            {
                add(sa(cur + 1, 4, "HEIM", "HOEK", "HOLM", "HOLZ") ? "S" : "X");
                cur += 2;
                break;
            }
            if (sa(cur, 3, "SIO", "SIA") || sa(cur, 4, "SIAN"))
            {
                add("S");
                cur += 3;
                break;
            }
            if ((cur == 0 && sa(cur + 1, 1, "M", "N", "L", "W")) || sa(cur + 1, 1, "Z"))
            {
                add("S");
                cur += sa(cur + 1, 1, "Z") ? 2 : 1;
                break;
            }
            if (sa(cur, 2, "SC"))
            {
                if (at(cur + 2) == 'H')
                {
                    if (sa(cur + 3, 2, "OO", "ER", "EN", "UY", "ED", "EM"))
                        add(sa(cur + 3, 2, "ER", "EN") ? "X" : "SK");
                    else
                        add("X");
                    cur += 3;
                    break;
                }
                add(sa(cur + 2, 1, "I", "E", "Y") ? "S" : "SK");
                cur += 3;
                break;
            }
            // (a French final -AIS / -OIS: no S in the primary code)
            if (!(cur == last && sa(cur - 2, 2, "AI", "OI")))
                add("S");
            cur += sa(cur + 1, 1, "S", "Z") ? 2 : 1;
            break;
        case 'T':
            if (sa(cur, 4, "TION") || sa(cur, 3, "TIA", "TCH"))
            {
                add("X");
                cur += 3;
                break;
            }
            if (sa(cur, 2, "TH") || sa(cur, 3, "TTH"))
            {
                if (sa(cur + 2, 2, "OM", "AM") || sa(0, 4, "VAN ", "VON ") || sa(0, 3, "SCH"))
                    add("T");
                else
                    add("0");
                cur += 2;
                break;
            }
            cur += sa(cur + 1, 1, "T", "D") ? 2 : 1;
            add("T");
            break;
        case 'V':
            cur += at(cur + 1) == 'V' ? 2 : 1;
            add("F");
            break;
        case 'W':
            if (sa(cur, 2, "WR"))
            {
                add("R");
                cur += 2;
                break;
            }
            if (cur == 0 && (isVowel(cur + 1) || sa(cur, 2, "WH")))
                add("A");
            if ((cur == last && isVowel(cur - 1)) || sa(cur - 1, 5, "EWSKI", "EWSKY", "OWSKI", "OWSKY")
                    || sa(0, 3, "SCH"))
            {
                cur += 1;
                break;
            }
            if (sa(cur, 4, "WICZ", "WITZ"))
            {
                add("TS");
                cur += 4;
                break;
            }
            cur += 1;
            break;
        case 'X':
            if (!(cur == last && (sa(cur - 3, 3, "IAU", "EAU") || sa(cur - 2, 2, "AU", "OU"))))
                add("KS");
            cur += sa(cur + 1, 1, "C", "X") ? 2 : 1;
            break;
        case 'Z':
            if (at(cur + 1) == 'H')
            {
                add("J");
                cur += 2;
                break;
            }
            add("S");
            cur += at(cur + 1) == 'Z' ? 2 : 1;
            break;
        default:
            cur += 1;
            break;
        }
    }
    return out_[0 .. np < 4 ? np : 4];
}

unittest
{
    char[16] b;
    assert(doubleMetaphone("smith", b) == "SM0");
    assert(doubleMetaphone("running", b) == "RNNK");
    assert(doubleMetaphone("Thompson", b) == "TMPS");
    assert(doubleMetaphone("knight", b) == "NT");
    assert(doubleMetaphone("phone", b) == "FN");
}
