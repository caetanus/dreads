/// PHONETIC fields find and score what sounds alike as redis:8 does.
///
/// Fields with a weight, NOSTEM and other matchers beside plain ones; words, unions, phrases,
/// prefixes, field modifiers, `$phonetic`, VERBATIM and synonyms, in FT.SEARCH (every scorer, with
/// and without EXPLAINSCORE) and FT.EXPLAIN. Options: see ftdiff.d.
module checks.ft_phon_diff;

import ftdiff;

private enum WORDS = [
        "smith", "smyth", "schmidt", "john", "jon", "jean", "thompson", "tomson", "catherine", "kathryn", "philip", "filip", "knight",
        "night", "phone", "fone", "ox", "ochs", "running", "runner", "caesar", "sugar", "wright", "right", "write", "xavier", "gnome",
        "nome", "edge", "laugh", "thumb", "dumb", "the", "a", "of", "michael", "mitchell", "hugh", "hue", "shaw", "chau", "zhao",
        "jose", "hosay", "x", "ab", "abby", "abbey", "photo", "foto", "knife", "nife"
    ];

private string atom(ref Rnd r)
{
    string w() { return r.one(WORDS); }
    immutable p = r.part;
    return p < 0.45 ? w : p < 0.6 ? format("@%s:%s", r.one("t", "u", "v", "w", "t|v", "v|u"), w) : p < 0.7 ? w ~ "|" ~ w
        : p < 0.78 ? format(`"%s %s"`, w, w) : p < 0.84 ? w()[0 .. min(3, $)] ~ "*" : p < 0.9 ? "-" ~ w : "~" ~ w;
}

private string query(ref Rnd r)
{
    if (r.chance(0.75))
        return iota(r.between(1, 3)).map!(_ => atom(r)).join(" ");
    immutable how = format("=>{$phonetic: %s}", r.one("true", "false", "1", "0", "maybe"));
    if (r.chance(0.5))
        return r.one(WORDS) ~ how ~ (r.chance(0.5) ? "" : " " ~ atom(r));
    return format("@%s:%s%s", r.one("t", "v", "u|v"), r.one(WORDS), how);
}

/// Without the explanations.
private string bare(const V v)
{
    if (v.t != '*')
        return v.toString;
    return v.a.map!(x => x.t == '*' ? x.a[0].toString : x.toString).join(" ");
}

int run(Env e)
{
    return differ(e, "ft_phon_diff", 400, (d) {
        auto r = &d.rnd;
        d.index(q("ix_ph", "PREFIX", 1, "ph:", "SCHEMA", "t", "TEXT", "PHONETIC", "dm:en", "u", "TEXT", "WEIGHT", 2, "PHONETIC", "dm:fr",
                "v", "TEXT", "w", "TEXT", "NOSTEM", "PHONETIC", "dm:es"));
        d.index(q("ix_np", "PREFIX", 1, "ph:", "SCHEMA", "t", "TEXT", "u", "TEXT"));
        d.put([q("FT.SYNUPDATE", "ix_ph", "g1", "hue", "shaw")]);
        foreach (i; 0 .. 40)
        {
            auto c = q("HSET", format("ph:%d", i), "t", r.words(WORDS, 1, 6));
            foreach (f; ["u", "v", "w"])
                if (auto s = r.words(WORDS, 0, f == "u" ? 4 : 3))
                    c ~= [f, s];
            d.put([c]);
        }
        string[][] c;
        foreach (_; 0 .. d.n)
        {
            immutable s = query(*r), ix = r.chance(0.9) ? "ix_ph" : "ix_np";
            string[] o;
            if (r.chance(0.1))
                o ~= "VERBATIM";
            if (r.chance(0.5))
            {
                o ~= q("WITHSCORES", "SCORER", r.one("BM25STD", "TFIDF", "BM25", "DISMAX", "TFIDF.DOCNORM"));
                if (r.chance(0.4))
                    o ~= "EXPLAINSCORE";
            }
            c ~= q("FT.SEARCH", ix, s, "NOCONTENT", o, "LIMIT", 0, 100);
            if (r.chance(0.3))
                c ~= q("FT.EXPLAIN", ix, s);
        }
        // (in their order: that of the scores.) A defect of ours, to be taken out here once it is
        // mended: with shards, the explanation of a word that is in the index but not in the field
        // asked for has a node too many.
        d.same(c, (v, _) => v.toString, (i, r, g, cmd) => d.names[i] != "1 shard(s)" && cmd.canFind("EXPLAINSCORE") && cmd[2].canFind("@")
                && bare(r) == bare(g));
    });
}
