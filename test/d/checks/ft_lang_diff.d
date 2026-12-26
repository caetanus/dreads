/// An index in each LANGUAGE finds what redis:8 finds, whatever language its documents say.
///
/// LANGUAGE_FIELD with this one, another, one that does not exist, or nothing, in any case;
/// FT.SEARCH and FT.EXPLAIN with and without LANGUAGE (one that does not exist too), and what
/// FT.INFO says of both. The words are those of ftwords.d. Options: see ftdiff.d.
module checks.ft_lang_diff;

import ftdiff, ftwords;
import std.string : toUpper;

/// The definition's language and its field.
private string defined(const V v)
{
    return v.t == '-' ? v.toString : informed(*("index_definition" in v), ["default_language", "language_field"]);
}

int run(Env e)
{
    return differ(e, "ft_lang_diff", 25, (d) {
        auto r = &d.rnd;
        foreach (li, lang; languages)
        {
            immutable ix = "lx_" ~ lang, other = r.one(languages.filter!(l => l != lang).array);
            auto words = vocabulary(*r, lang, 300);
            d.index(q(ix, "LANGUAGE", r.one(lang, lang.toUpper), "LANGUAGE_FIELD", "lg", "PREFIX", 1, format("lx%d:", li), "SCHEMA", "t", "TEXT"));
            string[][] c;
            foreach (i; 0 .. 60)
            {
                c ~= q("HSET", format("lx%d:%d", li, i), "t", r.words(words, 1, 5));
                if (r.chance(0.7))
                    c[$ - 1] ~= ["lg", r.one(lang, other, other.toUpper, "klingon", "")];
            }
            d.put(c);
            d.same([q("FT.INFO", ix)], (v, _) => defined(v));
            c = null;
            foreach (_; 0 .. d.n)
            {
                immutable s = r.words(words, 1, r.chance(0.3) ? 2 : 1, "|"), p = r.part;
                auto o = p < 0.3 ? ["LANGUAGE", other] : p < 0.35 ? ["LANGUAGE", "klingon"] : null;
                c ~= q("FT.SEARCH", ix, s, "NOCONTENT", "SORTBY", "t", "LIMIT", 0, 100, o);
                if (r.chance(0.3))
                    c ~= q("FT.EXPLAIN", ix, s, o);
            }
            d.same(c);
            if (!d.both(q("FT.INFO", ix))[0].informed(["num_docs"]).canFind("60"))
                d.rep.fail(lang ~ ": the documents are not in the index");
            d.both(q("FT.DROPINDEX", ix, "DD"));
        }
    });
}
