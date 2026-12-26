/// FT.SEARCH ... WITHSCORES EXPLAINSCORE explains a score as redis:8 does, line for line.
///
/// Every scorer over terms, stems, unions, intersections, phrases, prefixes, optional terms, TAG
/// and NUMERIC filters and `*`, with weights, in RESP2 and RESP3. Options: see ftdiff.d.
module checks.ft_explain_diff;

import ftdiff;

private enum WORDS = ["hello", "world", "running", "run", "runs", "fox", "foxes", "peace", "there", "quick", "brown"];
private enum SCORERS = ["BM25STD", "TFIDF", "BM25", "DISMAX", "TFIDF.DOCNORM", "BM25STD.NORM", "BM25STD.TANH", "DOCSCORE", "HAMMING"];
private enum QUERIES = [
        "hello", "hello world", "hello|world", "run", "running", `"hello world"`, "@g:{a}", "@n:[1 5]", "hel*", "~hello world",
        "hello @g:{a}", "*", "@t:fox", "fox|@g:{b}", "(hello|fox) world", "hello -world", "@u:(quick|brown)", "foxes",
        "hello ~world", "~(hello world)", "~@n:[1 3] hello", "@n:[0 0] hello", "-fox ~world hello", "~hello|fox"
    ];

int run(Env e)
{
    return differ(e, "ft_explain_diff", 0, (d) {
        d.index(q("ix", "PREFIX", 1, "x:", "SCHEMA", "t", "TEXT", "WEIGHT", 2, "u", "TEXT", "g", "TAG", "n", "NUMERIC"));
        foreach (i; 0 .. 25)
        {
            immutable u = d.rnd.words(WORDS, 0, 4);
            d.put([q("HSET", format("x:%d", i), "t", d.rnd.words(WORDS, 1, 6), u.length ? ["u", u] : [], "g", d.rnd.one("a", "b", "c"),
                    "n", d.rnd.between(0, 9))]);
        }
        foreach (p; [2, 3])
        {
            d.proto = p;
            // (in their order: that of the scores)
            d.same(cartesianProduct(SCORERS, QUERIES).map!(x => q("FT.SEARCH", "ix", x[1], "WITHSCORES", "EXPLAINSCORE",
                    "NOCONTENT", "SCORER", x[0], "LIMIT", 0, 50)).array ~ q("FT.SEARCH", "ix", "hello", "EXPLAINSCORE"), (v, _) => v.toString);
        }
    });
}
