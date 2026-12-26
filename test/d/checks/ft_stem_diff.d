/// Our stemmer of every LANGUAGE finds the stems that redis:8 finds.
///
/// FT.EXPLAIN of a word shows its stem (`+stem(expanded)`). The words are those of ftwords.d,
/// n of them in each language. Options: see ftdiff.d.
module checks.ft_stem_diff;

import ftdiff, ftwords;

int run(Env e)
{
    return differ(e, "ft_stem_diff", 1500, (d) {
        foreach (lang; languages)
        {
            immutable ix = "stem_" ~ lang;
            d.index(q(ix, "LANGUAGE", lang, "PREFIX", 1, "nodoc:", "SCHEMA", "t", "TEXT"));
            auto words = vocabulary(d.rnd, lang, d.n);
            auto stems = d.all(words.map!(w => q("FT.EXPLAIN", ix, w)).array);
            size_t changed;
            foreach (j, r; stems)
            {
                changed += r[0].s.canFind("(expanded)") && !r[0].s.canFind("+" ~ words[j] ~ "(expanded)");
                // (a defect of ours, to be taken out here once it is mended: a word of which nothing
                // is left as a stem is written `""` there, and as nothing here)
                foreach (i; 1 .. r.length)
                    if (r[0].s != r[i].s && r[0].s.replace(`""(expanded)`, "(expanded)") == r[i].s)
                        d.known++;
                    else
                        d.want(lang ~ " " ~ words[j], i, r[0].toString, r[i].toString);
            }
            if (changed * 10 < words.length)
                d.rep.fail(format("%s: only %d of %d words have a stem of their own", lang, changed, words.length));
        }
    });
}
