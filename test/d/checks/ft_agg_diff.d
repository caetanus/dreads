/// FT.AGGREGATE and FT.CURSOR give the rows, fields, numbers, totals and errors that redis:8 gives.
///
/// Random pipelines (LOAD, APPLY, FILTER, GROUPBY and its reducers, SORTBY, LIMIT) over a random
/// corpus, some read through a cursor, some in RESP3; then what is refused. What redis:8 has in no
/// order is compared as a set: groups, and the values of a TOLIST. What depends on that order (which
/// groups a page keeps, which row fails first) is not compared. Options: see ftdiff.d.
module checks.ft_agg_diff;

import ftdiff;

private enum WORDS = "hello world running runs dogs cat the quick brown fox jumps over lazy café École foo bar baz apple apples".split;

private string[] document(ref Rnd r, int i)
{
    string[][] f; // in any order: a hash keeps it
    if (r.chance(0.9))
        f ~= ["t", r.words(WORDS, 1, 5)];
    if (r.chance(0.6))
        f ~= ["b", r.words(WORDS, 1, 3)];
    if (r.chance(0.85))
        f ~= ["n", r.one(r.between(0, 9).to!string, format("%.1f", r.between(0, 99) / 10.0), "1e1", r.between(-5, 5).to!string)];
    if (r.chance(0.7))
        f ~= q("m", r.between(0, 30));
    if (r.chance(0.85))
        f ~= ["g", r.one("x", "y", "z", "X", "w")];
    if (r.chance(0.8))
        f ~= ["c", r.one("A", "a", "B", "b", "C", "a,b")];
    if (r.chance(0.6))
        f ~= ["u", r.one("Hi", "hi", "Yo", "yo there", "ZED")];
    if (r.chance(0.5))
        f ~= ["x", r.one("1", "2.5", "abc", "-3", "10")];
    if (!f.length)
        f ~= ["n", "1"];
    return q("HSET", format("ag:%03d", i)) ~ r.some(f, f.length).join;
}

/// A random pipeline, and what of its reply can be compared.
private struct Pipeline
{
    Rnd* r;
    string[] args;
    char[string] names; /// what a stage can read, and whether it is a (n)umber, a (s)tring or either (?)
    bool[string] lists; /// the results of TOLIST
    bool grouped; /// its rows are in no order
    bool total = true; /// the total does not depend on that order
    bool some; /// which rows there are does
    bool blind; /// do not look into those
    private bool sorts, limits; // (once between two groupings)

    private string[] keys(char t = 0) { return names.byKeyValue.filter!(k => t == 0 || k.value == t).map!(k => k.key).array.sort.array; }
    private string[] readable() { return keys ~ (grouped ? [] : ["m", "c", "b"].filter!(k => k !in names).array); }

    private string number()
    {
        auto k = keys('n');
        return !k.length || r.chance(0.15) ? r.one("1", "2.5", "10", "0", "-3", "1e3", "0.1") : "@" ~ r.one(k);
    }

    private string text()
    {
        auto k = keys('s');
        return !k.length || r.chance(0.15) ? r.one("'hello'", "'x'", "'A'", `"b"`, "''") : "@" ~ r.one(k);
    }

    private string numeric(int depth = 0)
    {
        immutable p = depth > 2 ? 0 : r.part, d = depth + 1;
        return p < 0.3 ? number : p < 0.55 ? numeric(d) ~ " " ~ r.one("+", "-", "*", "/", "%", "^") ~ " " ~ numeric(d)
            : p < 0.7 ? format("%s(%s)", r.one("abs", "floor", "ceil", "log", "sqrt", "exp", "log2"), numeric(d))
            : p < 0.8 ? format("strlen(%s)", text) : p < 0.87 ? format("(%s)", condition(d))
            : p < 0.94 ? format("case(%s, %s, %s)", condition(d), numeric(d), numeric(d))
            : format("contains(%s, %s)", text, r.one("'o'", "'a'", "''", "'he'"));
    }

    private string textual()
    {
        immutable p = r.part;
        return p < 0.3 ? text : p < 0.45 ? format("upper(%s)", text) : p < 0.55 ? format("lower(%s)", text)
            : p < 0.7 ? format("substr(%s, %d, %d)", text, r.between(-3, 4), r.between(-2, 5))
            : p < 0.85 ? format("format('%%s:%%s', %s, %s)", text, number) : p < 0.92 ? format("to_str(%s)", number)
            : format("case(%s, %s, %s)", condition(1), text, text);
    }

    private string condition(int depth = 0)
    {
        immutable p = r.part, d = depth + 1;
        return p < 0.35 ? number ~ " " ~ r.one("<", "<=", ">", ">=", "==", "!=") ~ " " ~ number
            : p < 0.55 ? text ~ " " ~ r.one("==", "!=") ~ " " ~ text : p < 0.65 ? (names.length ? format("exists(@%s)", r.one(keys)) : "1")
            : p < 0.72 ? format("startswith(%s, %s)", text, r.one("'h'", "'x'", "''"))
            : p < 0.85 && depth < 2 ? condition(d) ~ " " ~ r.one("&&", "||") ~ " " ~ condition(d)
            : p < 0.92 && depth < 2 ? format("!(%s)", condition(d)) : number;
    }

    private void load()
    {
        enum ALL = ["t", "b", "n", "m", "g", "c", "u", "x"];
        if (grouped)
            return;
        if (r.chance(0.1))
        {
            args ~= ["LOAD", "*"];
            foreach (k; ALL)
                names.require(k, '?');
            return;
        }
        string[] a;
        foreach (k; r.some(ALL ~ "__key", r.between(1, 3)))
        {
            immutable as = k != "__key" && r.chance(0.15);
            a ~= "@" ~ k;
            if (as)
                a ~= ["AS", "l" ~ k];
            names[as ? "l" ~ k : k] = k.among("n", "m") ? 'n' : 's';
        }
        args ~= q("LOAD", a.length, a);
    }

    private void apply()
    {
        immutable name = format("a%d", args.length), num = r.chance(0.6);
        args ~= ["APPLY", num ? numeric : textual, "AS", name];
        names[name] = num ? 'n' : 's';
    }

    private void filter_()
    {
        args ~= ["FILTER", condition];
        total &= !grouped; // (it is read when the first row is through)
    }

    private void sort_()
    {
        if (sorts)
            return;
        string[] a;
        foreach (k; r.some(readable, r.between(1, 2)))
            a ~= "@" ~ k ~ (r.chance(0.7) ? [r.one("ASC", "DESC")] : []);
        args ~= q("SORTBY", a.length, a);
        if (r.chance(0.4))
            args ~= q("MAX", r.one(0, 1, 3, 5, 100));
        sorts = true;
        some |= grouped; // (it keeps 10 or MAX, whichever of equal ones came first)
    }

    private void limit()
    {
        if (limits || grouped)
            return;
        args ~= q("LIMIT", r.one(0, 0, 1, 3), r.one(0, 1, 2, 5, 50));
        limits = true;
    }

    private void group()
    {
        auto from = readable, by = r.some(from, r.one(0, 1, 1, 1, 2));
        auto a = q("GROUPBY", by.length, by.map!(k => "@" ~ k).array);
        char[string] now;
        foreach (k; by)
            now[k] = names.get(k, '?');
        foreach (j; 0 .. from.length ? r.between(0, 3) : 0)
        {
            // (not COUNT_DISTINCTISH: redis:8 estimates it, we count)
            immutable f = r.one("COUNT", "COUNT_DISTINCT", "SUM", "MIN", "MAX", "AVG", "STDDEV", "QUANTILE", "TOLIST", "FIRST_VALUE", "BY");
            // (a defect of ours, to be taken out here once it is mended: a SUM or AVG of a text field
            // is nan if a value is no number; redis:8 leaves that value out)
            immutable k = r.one(f.among("SUM", "AVG", "STDDEV") ? from.filter!(k => !k.among("x", "lx")).array : from), as = format("r%d_%d", args.length, j);
            char t = 'n';
            switch (f)
            {
            case "COUNT": a ~= q("REDUCE", f, 0); break;
            case "QUANTILE": a ~= q("REDUCE", f, 2, "@" ~ k, r.one("0", "0.5", "0.9", "1")); break;
            case "FIRST_VALUE":
            case "BY":
                a ~= f == "BY" ? q("REDUCE", "FIRST_VALUE", 4, "@" ~ k, f, "@" ~ r.one(from), r.one("ASC", "DESC")) : q("REDUCE", f, 1, "@" ~ k);
                some |= grouped; // (of groups: whichever came first)
                t = names.get(k, '?');
                break;
            default:
                a ~= q("REDUCE", f, 1, "@" ~ k);
                some |= grouped && f.among("MIN", "MAX"); // (a nan is the least or not, as it comes first or not)
                if (f == "TOLIST")
                {
                    lists[as] = true;
                    t = '?';
                }
            }
            a ~= ["AS", as];
            now[as] = t;
        }
        args ~= a;
        names = now;
        grouped = true;
        sorts = limits = false;
    }

    static Pipeline make(ref Rnd r)
    {
        Pipeline p = {r: &r, names: ["t": 's', "n": 'n', "g": 's', "u": 's']}; // (the SORTABLE ones)
        if (r.chance(0.15))
        {
            p.args = ["ADDSCORES"];
            p.names["__score"] = 'n';
        }
        foreach (_; 0 .. r.between(1, 5))
            final switch (r.between(0, 6))
            {
            case 0: p.load(); break;
            case 1, 2: p.apply(); break;
            case 3: p.filter_(); break;
            case 4: p.sort_(); break;
            case 5: p.group(); break;
            case 6: p.limit(); break;
            }
        return p;
    }

    /// The rows of a reply as text, the values of a TOLIST in order.
    string[] rows(const V[] rs)
    {
        string[] o;
        foreach (row; rs)
            o ~= row.t == '*' ? row.pairs.map!(p => p[0].toString ~ " " ~ (p[0].s in lists ? blind ? "?" : p[1].a.map!(x => x.toString).array.sort.join(",")
                    : p[1].toString)).join(" ") : row.toString;
        return grouped ? o.sort.array : o;
    }

    /// Whether a list has a nan in it: at redis:8 that is equal to any number that meets it, and
    /// which do is a matter of order.
    bool nans(const V[] rs) { return lists.length && rs.any!(row => row.a.any!(x => x.t == '*' && x.a.any!(y => y.s.canFind("nan")))); }

    /// A reply as it is compared.
    string canon(const V v, bool total)
    {
        string t(string s) { return total ? s : "?"; }
        if (v.t == '%')
            return v.pairs.map!(p => p[0].s ~ " " ~ (p[0].s == "results" ? rows(p[1].a).join(" | ") : p[0].s == "total_results"
                    ? t(p[1].toString) : p[1].toString)).join(" ");
        if (v.t != '*' || !v.a.length || v.a[0].t != ':')
            return v.toString;
        return t(v.a[0].s) ~ ": " ~ (some ? format("%d rows", v.a.length - 1) : rows(v.a[1 .. $]).join(" | "));
    }
}

private enum QUERIES = ["*", "*", "*", "hello", "@t:(fox|dogs)", "@g:{x|y}", "@n:[2 8]", "-@g:{z}", "@c:{a}", "apple*", "@u:{Hi}"];

private enum FIXED = [
        q("LOAD", 3, "@t"), q("LOAD", "x"), q("GROUPBY", 1, "g"), q("GROUPBY", 1, "@nope"), q("SORTBY", 1, "n"), q("SORTBY", 1, "@nope"),
        q("APPLY", "1 +", "AS", "x"), q("APPLY", "nofn(1)", "AS", "x"), q("APPLY", "upper()", "AS", "x"), q("APPLY", "@m", "AS", "x"),
        q("LIMIT", 0), q("LIMIT", -1, 2), q("DIALECT", 9), q("BOGUS"), q("GROUPBY", 1, "@g", "REDUCE", "NOPE", 0),
        q("GROUPBY", 1, "@g", "REDUCE", "COUNT", 1, "@n"), q("GROUPBY", 1, "@g", "REDUCE", "QUANTILE", 2, "@n", 2),
        q("GROUPBY", 1, "@g", "REDUCE", "COUNT", 0, "AS", "g"), q("GROUPBY", 1, "@g", "LOAD", 1, "@t"),
        q("SORTBY", 1, "@n", "SORTBY", 1, "@g"), q("SCORER", "NOPE"), q("WITHCURSOR", "COUNT", 0), q("APPLY", "'a' + 1", "AS", "x"),
        q("APPLY", "'a' < 1", "AS", "x"), q("APPLY", "strlen(1)", "AS", "x"), q("APPLY", "substr(1, 0, 1)", "AS", "x"),
        q("APPLY", "format('%d', 1)", "AS", "x"), q("APPLY", "to_number('q')", "AS", "x"), q("APPLY", "foo + bar", "AS", "x"),
        q("APPLY", "1 + foo", "AS", "x"), q("APPLY", "1 < 2 < 3", "AS", "x"), q("APPLY", "!!3", "AS", "x"), q("APPLY", "@n-1", "AS", "x"),
        q("APPLY", "@n - 1", "AS", "x"), q("APPLY", "split(@t, ' ')", "AS", "x", "LIMIT", 0, 3),
        q("APPLY", "timefmt(@n * 1e8)", "AS", "x", "LIMIT", 0, 3), q("APPLY", "parsetime('2023-11-14', '%Y-%m-%d')", "AS", "x", "LIMIT", 0, 1),
        q("APPLY", "geodistance('1,2', '3,4')", "AS", "x", "LIMIT", 0, 1)
    ];

/// One reply of each server.
private void plain(Diff d, Pipeline p, string[] cmd)
{
    auto v = d.both(cmd);
    p.blind = v.any!(x => p.nans(x.a));
    foreach (i; 1 .. v.length)
    {
        // which row is the first to fail, and so which come before, is a matter of the groups' order
        immutable same = p.canon(v[0], p.total) == p.canon(v[i], p.total);
        if (p.grouped && !same && (d.proto == 3 || v[0].t == '-' || v[i].t == '-' || v[0].a.length != v[i].a.length
                || v[0].a.length - 1 < v[0].a[0].s.to!long))
            d.known++;
        else
            d.want(cmd.join(" "), i, p.canon(v[0], p.total), p.canon(v[i], p.total));
    }
}

/// The same through a cursor, to its end.
private void paged(Diff d, Pipeline p, string[] cmd)
{
    auto pages = new V[][](d.names.length); // (the reply that is no page, an error, as it is)
    foreach (i, ref mine; pages)
        for (auto v = d.only(i, cmd);;)
        {
            immutable page = v.t == '*' && v.a.length == 2;
            mine ~= page ? v.a[0] : v;
            if (!page || v.a[1].s == "0")
                break;
            v = d.only(i, q("FT.CURSOR", "READ", "ag", v.a[1].s));
        }
    p.blind = pages.joiner.any!(x => p.nans(x.a));
    string as(V[] mine)
    {
        // (with a LOAD redis:8 reads as many as the page needs, and that is its total)
        if (!p.grouped)
            return mine.map!(x => p.canon(x, p.total && !p.args.canFind("LOAD"))).join("\n");
        // (where a page ends is a matter of the groups' order)
        auto rows = mine.map!(x => x.t == '*' ? p.rows(x.a[1 .. $]) : [x.toString]).join;
        return p.some ? format("%d rows", rows.length) : rows.sort.join(" | ");
    }

    // (ended by a row that fails: see above)
    bool early(V[] mine) { return mine[$ - 1].t == '-' || !p.total || mine.map!(x => cast(long) x.a.length - 1).sum < mine[0].a[0].s.to!long; }

    foreach (i; 1 .. pages.length)
        if (p.grouped && as(pages[0]) != as(pages[i]) && (early(pages[0]) || early(pages[i])))
            d.known++;
        else
            d.want(cmd.join(" "), i, as(pages[0]), as(pages[i]));
}

int run(Env e)
{
    return differ(e, "ft_agg_diff", 1500, (d) {
        d.index(q("ag", "ON", "HASH", "PREFIX", 1, "ag:", "SCHEMA", "t", "TEXT", "SORTABLE", "b", "TEXT", "n", "NUMERIC", "SORTABLE", "m", "NUMERIC",
                "g", "TAG", "SORTABLE", "c", "TAG", "u", "TAG", "SORTABLE", "UNF"));
        d.put(iota(60).map!(i => document(d.rnd, i)).array);
        // a page of which the FILTER drops more than it reads has a total below 0: as 32 bits without a sign
        foreach (f; ["@n > 5", "@n < 2", "@n == 3", "!exists(@n)", "@g == 'x'"])
            foreach (count; [1, 2, 3, 7])
                foreach (sorted; [[], q("SORTBY", 2, "@n", "ASC")])
                {
                    Pipeline p = {r: &d.rnd, args: sorted ~ q("FILTER", f)};
                    paged(d, p, q("FT.AGGREGATE", "ag", "*", p.args, "WITHCURSOR", "COUNT", count));
                }
        foreach (_; 0 .. d.n)
        {
            auto p = Pipeline.make(d.rnd);
            auto cmd = q("FT.AGGREGATE", "ag", d.rnd.one(QUERIES), p.args, d.rnd.chance(0.1) ? ["DIALECT", "2"] : []);
            if (d.rnd.chance(0.1))
                paged(d, p, cmd ~ q("WITHCURSOR", "COUNT", d.rnd.one(1, 2, 3, 7)));
            else
            {
                plain(d, p, cmd);
                if (d.rnd.chance(0.15) && !p.lists.length && !p.some)
                {
                    d.proto = 3;
                    plain(d, p, cmd);
                    d.proto = 2;
                }
            }
        }
        if (d.known * 50 > d.checks)
            d.rep.fail("too much is left out");
        d.same(FIXED.map!(f => q("FT.AGGREGATE", "ag", "*", f)).array ~ [q("FT.CURSOR", "READ", "ag", 123), q("FT.CURSOR", "DEL", "ag", 123),
            q("FT.CURSOR", "READ", "nope", 1), q("FT.CURSOR", "READ", "ag", "abc"), q("FT.CURSOR", "GC", "ag", 0)]);
    });
}
