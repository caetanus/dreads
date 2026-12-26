/// FT.SEARCH ... HIGHLIGHT and SUMMARIZE give the text that redis:8 gives.
///
/// Random texts (words, stems, punctuation) and queries (terms, stems, prefixes, phrases,
/// negation, field modifiers) with random FIELDS, TAGS, FRAGS, LEN and SEPARATOR, RESP2 and RESP3.
/// Options: see ftdiff.d.
module checks.ft_hl_diff;

import ftdiff;
import std.string : capitalize;

private enum WORDS = [
        "fox", "foxes", "quick", "brown", "jumping", "jumps", "lazy", "dog", "dogs", "run", "running", "the", "a", "of", "clever",
        "animal", "animals", "forest", "river", "hello", "world"
    ];

private string text(ref Rnd r, int lo, int hi)
{
    string s;
    foreach (i; 0 .. r.between(lo, hi))
    {
        immutable w = r.one(WORDS);
        s ~= (i ? r.one(" ", " ", " ", " ", ", ", ". ", "; ", " - ", "! ") : "") ~ (r.chance(0.1) ? w.capitalize : w);
    }
    return s ~ (r.chance(0.4) ? r.one(".", "!", "?") : "");
}

private string query(ref Rnd r)
{
    string w() { return r.one(WORDS); }
    immutable p = r.part;
    return p < 0.4 ? w : p < 0.6 ? w ~ " " ~ w : p < 0.7 ? w ~ "|" ~ w : p < 0.78 ? w()[0 .. min(3, $)] ~ "*"
        : p < 0.86 ? format(`"%s %s"`, w, w) : p < 0.93 ? "@t:" ~ w : w ~ " -" ~ w;
}

private string[] options(ref Rnd r)
{
    string[] a;
    void fields(string[] of)
    {
        if (!r.chance(0.3))
            return;
        auto f = r.some(of, r.between(1, 2));
        a ~= q("FIELDS", f.length, f);
    }

    immutable hl = r.chance(0.6);
    if (hl)
    {
        a ~= "HIGHLIGHT";
        fields(["t", "u", "n"]);
        if (r.chance(0.3))
            a ~= ["TAGS", "[", "]"];
    }
    if (r.chance(0.6) || !hl)
    {
        a ~= "SUMMARIZE";
        fields(["t", "u"]);
        if (r.chance(0.5))
            a ~= q("FRAGS", r.between(1, 5));
        if (r.chance(0.6))
            a ~= q("LEN", r.between(1, 30));
        if (r.chance(0.3))
            a ~= q("SEPARATOR", r.one(" | ", "...", ""));
    }
    if (r.chance(0.2))
        a ~= q("RETURN", 1, r.one("t", "u"));
    return a;
}

int run(Env e)
{
    return differ(e, "ft_hl_diff", 600, (d) {
        d.index(q("hh", "PREFIX", 1, "h:", "SCHEMA", "t", "TEXT", "u", "TEXT", "n", "NUMERIC"));
        foreach (i; 0 .. 40)
            d.put([q("HSET", format("h:%d", i), "t", text(d.rnd, 5, 60), "u", text(d.rnd, 1, 12), "n", i)]);
        auto c = iota(d.n).map!(_ => q("FT.SEARCH", "hh", query(d.rnd), options(d.rnd), "LIMIT", 0, 100, "SORTBY", "n")).array;
        foreach (p; [2, 3])
        {
            d.proto = p;
            d.same(c);
        }
    });
}
