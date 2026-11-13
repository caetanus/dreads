module dreads.stem.indonesian;

// The Indonesian Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/indonesian/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.

size_t stemIndonesian(dchar[] b, size_t n) @nogc nothrow @safe
{
    auto z = M(b, n);
    // The measure is the number of vowels; every removal takes one away.
    int measure = 0;
    foreach (ch; b[0 .. n])
        if (has(vowels, ch))
            measure++;
    if (measure <= 2)
        return n;
    int prefix = 0; // 1 di/meng/ter, 2 per, 3 ke/peng, 4 ber, 0 none

    // Inflectional suffixes: a particle, then a possessive pronoun.
    z.c = z.l;
    if (z.amongB(particles) >= 0)
    {
        z.del();
        measure--;
    }
    if (measure <= 2)
        return z.l;
    z.c = z.l;
    if (z.amongB(possessives) >= 0)
    {
        z.del();
        measure--;
    }
    if (measure <= 2)
        return z.l;

    // Derivational affixes: a first-order prefix, then the suffix and (only
    // if a suffix went) a second-order prefix; without a first-order prefix,
    // a second-order prefix, then the suffix.
    z.c = 0;
    if (firstOrderPrefix(z, measure, prefix))
    {
        immutable c = z.c;
        if (measure > 2 && removeSuffix(z, c, measure, prefix))
        {
            z.c = c;
            if (measure > 2)
                secondOrderPrefix(z, measure, prefix);
        }
    }
    else
    {
        z.c = 0;
        secondOrderPrefix(z, measure, prefix);
        if (measure > 2)
            removeSuffix(z, 0, measure, prefix);
    }
    return z.l;
}

private:

immutable dstring vowels = "aeiou";

immutable dstring[] particles = ["kah", "lah", "pun"];
immutable dstring[] possessives = ["ku", "mu", "nya"];
immutable dstring[] an = ["an"], i = ["i"];
immutable dstring[] fo1 = ["di", "meng", "me", "ter"], foMen = ["men"];
immutable dstring[] fo3 = ["ke", "peng"], foPen = ["pen"];
immutable dstring[] foMem = ["mem"], foPem = ["pem"];
immutable dstring[] pe = ["pe"], be = ["be"];

// The derivational suffix -kan / -an / -i (backwards, not before `lb`),
// as the prefix removed allows.
bool removeSuffix(ref M z, size_t lb, ref int measure, int prefix) @nogc nothrow @safe
{
    z.lb = lb;
    z.c = z.l;
    bool ok = false;
    switch (z.amongB(an, i))
    {
    case 0: // -kan unless after ke/peng/per; -an unless after di/meng/ter
        immutable s = z.c;
        if (prefix != 3 && prefix != 2 && z.eqB("k"))
        {
            z.bra = z.c;
            ok = true;
        }
        else
        {
            z.c = s;
            ok = prefix != 1;
        }
        break;
    case 1: // -i unless after ke/peng/ber, or the word ends -si
        ok = prefix <= 2 && !(z.c > z.lb && z.b[z.c - 1] == 's');
        break;
    default:
        break;
    }
    if (ok)
    {
        z.del();
        measure--;
    }
    z.lb = 0;
    return ok;
}

// di-, meng-, me-, ter-, ke-, peng- and their variants (meny- -> s-, mem-
// before a vowel -> p-).
bool firstOrderPrefix(ref M z, ref int measure, ref int prefix) @nogc nothrow @safe
{
    immutable g = z.amongF(fo1, foMen, fo3, foPen, foMem, foPem);
    if (g < 0)
        return false;
    measure--;
    switch (g)
    {
    case 0:
    case 2:
        prefix = g == 0 ? 1 : 3;
        z.del();
        break;
    case 1:
    case 3:
        prefix = g == 1 ? 1 : 3;
        immutable s = z.c;
        if (z.eqF("y") && z.c < z.l && has(vowels, z.b[z.c]))
        {
            z.ket = z.c;
            z.slice("s");
        }
        else
        {
            z.c = s;
            z.del();
        }
        break;
    default: // mem-, pem-
        prefix = g == 4 ? 1 : 3;
        if (z.c < z.l && has(vowels, z.b[z.c]))
            z.slice("p");
        else
            z.del();
        break;
    }
    return true;
}

// per-/pe-/pel(ajar), ber-/be-/bel(ajar).
bool secondOrderPrefix(ref M z, ref int measure, ref int prefix) @nogc nothrow @safe
{
    immutable g = z.amongF(pe, be);
    if (g < 0)
        return false;
    immutable s = z.c;
    if (z.eqF("r")) // per-, ber-
    {
        z.ket = z.c;
        if (g == 0)
            prefix = 2;
    }
    else if (z.eqF("l") && z.eqF("ajar")) // pel-, bel- before -ajar
        z.ket = s + 1;
    else // pe-; be- before consonant + -er
    {
        z.c = s;
        z.ket = s;
        if (g == 0)
            prefix = 2;
        else if (!(z.inF(vowels, false) && z.eqF("er")))
            return false;
    }
    if (g == 1)
        prefix = 4;
    measure--;
    z.del();
    return true;
}

// --- A tiny Snowball-style machine over code points: the word is
// `b[0 .. l]`, the cursor `c` moves within `lb .. l`, `bra .. ket` is the
// slice an edit replaces.
struct M
{
    dchar[] b;
    size_t l, c, lb, bra, ket;
    size_t hit; // index, within its group, of the literal `among` matched

nothrow @nogc @safe:

    // A literal right after (forward) / right before (backward) the cursor.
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

    // One code point in (`want`) / out of (`!want`) grouping `g`.
    bool inF(dstring g, bool want = true)
    {
        if (c >= l || has(g, b[c]) != want)
            return false;
        c++;
        return true;
    }

    bool inB(dstring g, bool want = true)
    {
        if (c <= lb || has(g, b[c - 1]) != want)
            return false;
        c--;
        return true;
    }

    // gopast: move just past the next code point in / out of `g`.
    bool gopastF(dstring g, bool want = true)
    {
        foreach (i; c .. l)
            if (has(g, b[i]) == want)
            {
                c = i + 1;
                return true;
            }
        return false;
    }

    // [substring] among(...): the longest literal of all `groups` at the
    // cursor; sets the slice and `hit`, returns the group's index (-1: none).
    int amongF(scope const(dstring[])[] groups...)
    {
        int gi = -1;
        size_t best = 0;
        foreach (i, grp; groups)
            foreach (j, s; grp)
                if ((gi < 0 || s.length > best) && l - c >= s.length && b[c .. c + s.length] == s)
                {
                    gi = cast(int) i;
                    best = s.length;
                    hit = j;
                }
        if (gi >= 0)
        {
            bra = c;
            c += best;
            ket = c;
        }
        return gi;
    }

    int amongB(scope const(dstring[])[] groups...)
    {
        int gi = -1;
        size_t best = 0;
        foreach (i, grp; groups)
            foreach (j, s; grp)
                if ((gi < 0 || s.length > best) && c - lb >= s.length && b[c - s.length .. c] == s)
                {
                    gi = cast(int) i;
                    best = s.length;
                    hit = j;
                }
        if (gi >= 0)
        {
            ket = c;
            c -= best;
            bra = c;
        }
        return gi;
    }

    // <- s: replace the slice, shifting the tail; the cursor follows.
    void slice(dstring s)
    {
        immutable old = ket - bra;
        if (l - old + s.length > b.length)
            return; // (no room: left alone)
        immutable after = c >= ket, inside = !after && c > bra;
        if (s.length > old)
            foreach_reverse (i; ket .. l)
                b[i + s.length - old] = b[i];
        else if (s.length < old)
            foreach (i; ket .. l)
                b[i - (old - s.length)] = b[i];
        b[bra .. bra + s.length] = s[];
        l = l - old + s.length;
        if (after)
            c = c - old + s.length;
        else if (inside)
            c = bra;
        ket = bra + s.length;
    }

    void del()
    {
        slice(""d);
    }
}

bool has(dstring g, dchar ch) @nogc nothrow @safe pure
{
    foreach (x; g)
        if (x == ch)
            return true;
    return false;
}
