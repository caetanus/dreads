/// The replies of FT.* in a form that can be compared: the order that is not promised is taken away.
module searchdiff;

import refdiff;

/// A reply of FT.SEARCH.
struct Found
{
    string kind; /// "error", "page" (a cut of a longer list: any page of it is right), "all"
    string total; /// the number of results, and in RESP3 all else beside the results
    string[] docs; /// sorted unless the query sorts
    string[] names; /// of the documents, as they came

    string toString() const { return kind == "page" ? format("%s, a page of %d", total, docs.length) : (total ~ docs).join(" "); }
}

private bool has(string[] cmd, string word) { return cmd.canFind!(x => alike(x, word)); }

/// (bytes: an argument may be a vector)
private bool alike(string a, string word)
{
    import std.ascii : toUpper;
    import std.utf : byCodeUnit;

    return a.length == word.length && a.byCodeUnit.map!toUpper.equal(word.byCodeUnit);
}

/// The argument `n` after a word.
string after(string[] cmd, string word, size_t n = 1)
{
    immutable i = cmd.countUntil!(x => alike(x, word));
    return i >= 0 && i + n < cmd.length ? cmd[i + n] : null;
}

/// The fields of a document under SORTBY: the sort field stays first, the rest have no fixed order (in the reference
/// it differs between ASC and DESC).
private R fields(R r)
{
    if ((r.type != '*' && r.type != '%') || r.a.length % 2 || r.a.length < 4)
        return r;
    return R(r.type, null, r.a[0 .. 2] ~ r.a[2 .. $].chunks(2).array.sort!((x, y) => typed(R('*', null, x)) < typed(R('*', null, y))).join);
}

/// `r` with the value of `key` replaced by `f` of it.
private R withField(R r, string key, scope R delegate(R) f)
{
    auto o = R(r.type, r.s, r.a.dup);
    for (size_t i = 0; i + 1 < o.a.length; i += 2)
        if (o.a[i].s == key)
            o.a[i + 1] = f(o.a[i + 1]);
    return o;
}

/// `pages`: in RESP3 too a page of an unsorted list may be any page (else it must be the reference's own).
Found found(R r, string[] cmd, bool pages = false)
{
    immutable sorted = cmd.has("SORTBY");
    immutable from = cmd.after("LIMIT") is null ? 0 : cmd.after("LIMIT").to!long;
    string[] docs, names;
    if (r.type == '*' && r.a.length)
    {
        foreach (d; r.a[1 .. $].chunks(perDocument(cmd)))
        {
            docs ~= d.map!(x => typed(sorted ? fields(x) : x)).join(" ");
            names ~= d[0].s;
        }
        if (!sorted && (from > 0 || r.a[0].num > cast(long) docs.length + from))
            return Found("page", typed(r.a[0]), docs, names);
    }
    else if (r.type == '%')
    {
        foreach (d; r.field("results").a)
        {
            docs ~= typed(sorted ? d.withField("extra_attributes", (x) => fields(x)) : d);
            names ~= d.field("id").s;
        }
        immutable all = r.field("total_results").s;
        r = r.withField("results", (x) => R('_'));
        if (pages && !sorted && all.to!long > cast(long) docs.length + from)
            return Found("page", typed(r), docs, names);
    }
    else
        return Found("error", typed(r));
    if (!sorted)
        docs.sort;
    return Found("all", r.type == '*' ? typed(r.a[0]) : typed(r), docs, names);
}

/// A search on both. `tied`: documents with the same sort key, and those of a list that is not sorted, may come in any
/// order. `known`: whether this difference is right.
void search(Pair p, string[] cmd, string note = null, bool tied = false, bool delegate(Found, Found) known = null)
{
    auto r = p.many("FT.SEARCH" ~ cmd);
    auto a = found(r[0][0], cmd, tied), b = found(r[1][0], cmd, tied);
    if (known && known(a, b))
    {
        p.total++;
        return;
    }
    if (tied && cmd.has("SORTBY"))
    {
        a = found(untie(r[0][0], cmd), cmd, tied);
        b = found(untie(r[1][0], cmd), cmd, tied);
    }
    p.same(note ~ "FT.SEARCH " ~ shown(cmd), a.kind ~ " " ~ a.toString, b.kind ~ " " ~ b.toString);
}

/// Each run of documents with the same sort key put in the order of their names.
private R untie(R r, string[] cmd)
{
    immutable by = cmd.after("SORTBY");
    R[][] docs;
    string delegate(R[]) value;
    if (r.type == '*' && r.a.length)
    {
        docs = r.a[1 .. $].chunks(perDocument(cmd)).array;
        value = d => cmd.has("WITHSORTKEYS") ? typed(d[1 + cmd.has("WITHSCORES")]) : typed(d[$ - 1].field(by));
    }
    else if (r.type == '%')
    {
        docs = r.field("results").a.chunks(1).array;
        value = d => cmd.has("WITHSORTKEYS") ? typed(d[0].field("sortkey")) : typed(d[0].field("extra_attributes").field(by));
    }
    else
        return r;
    R[] o;
    foreach (run; docs.chunkBy!((x, y) => value(x) == value(y)))
        o ~= run.array.sort!((x, y) => typed(x[0]) < typed(y[0])).join;
    return r.type == '*' ? R('*', null, r.a[0] ~ o) : r.withField("results", (x) => R(x.type, null, o));
}

/// How many elements a document takes in a RESP2 reply.
private size_t perDocument(string[] cmd)
{
    return 1 + cmd.has("WITHSCORES") + cmd.has("WITHSORTKEYS") + cmd.has("WITHPAYLOADS")
        + (!cmd.has("NOCONTENT") && cmd.after("RETURN") != "0");
}

/// These parts of FT.INFO, without what each engine lays out in its own way.
string info(R r, const string[] parts)
{
    static R strip(R r)
    {
        auto o = R(r.type, r.s);
        for (size_t i = 0; i < r.a.length; i++)
            if (i + 1 < r.a.length && (r.a[i].type == '+' || r.a[i].type == '$') && (r.a[i].s == "memory" || r.a[i].s == "marked_deleted"))
                i++;
            else
                o.a ~= strip(r.a[i]);
        return o;
    }

    if (r.err)
        return typed(r);
    return r.a.chunks(2).filter!(x => parts.canFind(x[0].s)).map!(x => x[0].s ~ "=" ~ typed(strip(x[1]))).join(" ");
}

/// Vectors that the reference has yet to put into the graph, which it does later, whatever "indexing" says.
private bool buffers(R r)
{
    foreach (i, x; r.a)
        if (x.buffers || i && r.a[i - 1].s == "flat_buffer_size" && x.s != "0")
            return true;
    return false;
}

/// FT.INFO of both, once the scan that a new index starts with is over.
R[2] settled(Pair p, string index)
{
    R[2] r;
    foreach (i, c; [p.theirs, p.ours])
        eventually({
            r[i] = c("FT.INFO", index);
            return r[i].err || (r[i].field("indexing").s == "0" && r[i].field("percent_indexed").s.startsWith("1") && !r[i].buffers);
        });
    return r;
}
