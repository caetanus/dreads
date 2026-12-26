/// Every JSON.* command answers as in the reference Redis 8 and leaves the same document. [SHARDS,... [SEED [OPS]]]
///
/// Random documents and random operations: JSONPaths made from the live document (wildcards, recursion, slices, unions,
/// filters) and the old kind of path, NX and XX, FPHA, the options of JSON.GET, RESP2 and RESP3.
module checks.json_diff;

import refdiff;
import std.exception : enforce;
import std.json : JSONOptions, JSONType, JSONValue, parseJSON;

private struct Cases
{
    Random rnd;
    string[] keys;
    JSONValue[string] docs; /// as they are now (none for a key: no document)

    string key() { return rnd.pick(keys); }
    string name() { return rnd.pick("a", "b", "c", "x", "y", "name", "price", "tags", "n", "s", "arr", "obj", "k-1", "z9"); }

    string number()
    {
        immutable r = rnd.real_(0, 1);
        if (r < 0.4)
            return rnd.among(-5, 20).to!string;
        if (r < 0.6)
            return rnd.pick("0.5", "1.5", "-2.25", "3.0", "0.1", "1e-07", "2.5e+20", "100000.0", "1e+16");
        if (r < 0.7)
            return rnd.pick("9223372036854775807", "-9223372036854775808", "18446744073709551615");
        return format("%.*f", rnd.among(1, 4), rnd.real_(-100, 100));
    }

    string text()
    {
        return rnd.pick(`""`, `"x"`, `"abc"`, `"Hello"`, `"é"`, `"a\"b"`, `"tab\tnew\nline"`, `"\u0001"`, `"😀"`, `"price"`, `"zz"`, `"yes"`);
    }

    string scalar()
    {
        final switch (rnd.among(0, 2))
        {
        case 0: return number();
        case 1: return text();
        case 2: return rnd.pick("true", "false", "null");
        }
    }

    string value(int depth = 0)
    {
        immutable r = rnd.real_(0, 1);
        if (depth > 3 || r < 0.45)
            return scalar();
        if (r < 0.72)
            return "[" ~ iota(rnd.among(0, 5)).map!(_ => value(depth + 1)).join(",") ~ "]";
        auto names = iota(rnd.among(0, 5)).map!(_ => name()).array.sort.uniq.array;
        return "{" ~ rnd.sample(names, names.length).map!(n => `"` ~ n ~ `":` ~ value(depth + 1)).join(",") ~ "}";
    }

    /// The path of any node of the document, after the root.
    string node(const JSONValue doc)
    {
        string[] all;
        void walk(const JSONValue v, string path)
        {
            all ~= path;
            if (v.type == JSONType.object)
                foreach (n; v.objectNoRef.keys.sort)
                    walk(v[n], path ~ "." ~ n);
            else if (v.type == JSONType.array)
                foreach (i, x; v.arrayNoRef)
                    walk(x, format("%s[%d]", path, i));
        }

        walk(doc, "");
        return rnd.pick(all);
    }

    string path(const JSONValue doc)
    {
        enum FILTERS = ["@.price > 5", "@.a == 1", `@.name == "Hello"`, "@ > 3", "@.n", "!@.n", `@.s =~ "^a"`,
                "@.x < 0 || @.y > 2", "@.tags size 2", "@.tags empty true", "@.a in [1,2,3]", `@.b nin ["x"]`,
                "@.price >= 1.5 && @.price <= 20", `@ == "x"`, "@.c != null", "@.arr anyof [1,2]", "@.price * 2 > 10", "@.a == $.a"];
        immutable old = rnd.chance(0.3);
        // without the root's `.`, sometimes
        string legacy(string s) { return s == "" ? "." : s[0] == '.' && s.length > 1 && !".[*".canFind(s[1]) && rnd.chance(0.3) ? s[1 .. $] : s; }

        auto s = node(doc);
        if (rnd.chance(0.55))
        {
            if (rnd.chance(0.1))
                s ~= "." ~ name(); // (likely not there)
            return old ? legacy(s) : "$" ~ s;
        }
        immutable tail = rnd.pick(".." ~ name(), "..*", ".*", "[*]", "[0]", "[-1]", "[0,1]", "[1:3]", "[:2]", "[-2:]", "[::2]",
                "[?(" ~ rnd.pick(FILTERS) ~ ")]", "['a','b']", ".length()", "~");
        // (an old path with "~" means nothing clear in the reference)
        return old && tail != "~" ? legacy(s ~ tail) : "$" ~ s ~ tail;
    }

    string[] next()
    {
        immutable k = key();
        if (k !in docs)
            return set(k, rnd.pick("$", "$", "$", "$", "."), value());
        const doc = docs[k];
        if (rnd.chance(0.12))
            return rnd.chance(0.85) ? set(k, rnd.pick("$", "$", "$", "$", "."), value()) : set(k, path(doc), value(2));
        immutable p = path(doc);
        // (the reference 8.10.2 crashes when an old path with an index is set to an object with a null in it: scalars only)
        immutable v = p[0] == '$' ? value(2) : scalar();
        string[] some(int lo, int hi, string delegate() f) { return iota(rnd.among(lo, hi)).map!(_ => f()).array; }
        string near() { return rnd.among(-3, 4).to!string; }

        final switch (rnd.among(0, 26))
        {
        case 0: return q("JSON.SET", k, p, v) ~ (rnd.chance(0.3) ? [rnd.pick("NX", "XX")] : null);
        case 1: return q("JSON.GET", k) ~ (rnd.chance(0.9) ? [p] : null);
        case 2: return q("JSON.GET", k, p, path(doc));
        case 3: return q("JSON.GET", k, "INDENT", "\t", "NEWLINE", "\n", "SPACE", " ", p);
        case 4: return q("JSON.MGET", key(), key(), p);
        case 5: return q("JSON.TYPE", k, p);
        case 6: return q("JSON.DEL", k, p);
        case 7: return q("JSON.FORGET", k, p);
        case 8: return q("JSON.CLEAR", k, p);
        case 9: return q("JSON.TOGGLE", k, p);
        case 10: return q("JSON.STRLEN", k, p);
        case 11: return q("JSON.STRAPPEND", k, p, text());
        case 12: return q("JSON.NUMINCRBY", k, p, number());
        case 13: return q("JSON.NUMMULTBY", k, p, rnd.pick("2", "-1", "0.5", "3", "1.5"));
        case 14: return q("JSON.NUMPOWBY", k, p, rnd.pick("2", "0.5", "3"));
        case 15: return q("JSON.OBJKEYS", k, p);
        case 16: return q("JSON.OBJLEN", k, p);
        case 17: return q("JSON.ARRLEN", k, p);
        case 18: return q("JSON.ARRAPPEND", k, p, some(1, 3, () => value(3)));
        case 19: return q("JSON.ARRINDEX", k, p, value(3), some(0, 2, &near));
        case 20: return q("JSON.ARRINSERT", k, p, rnd.among(-3, 3), some(1, 2, () => value(3)));
        case 21: return q("JSON.ARRPOP", k, p) ~ (rnd.chance(0.5) ? [rnd.among(-3, 3).to!string] : null);
        case 22: return q("JSON.ARRTRIM", k, p, rnd.among(-3, 3), rnd.among(-3, 5));
        case 23: return q("JSON.MERGE", k, p, p[0] == '$' ? value(1) : v);
        case 24: return q("JSON.RESP", k, p);
        case 25: return q("JSON.DEBUG", "MEMORY", k, p);
        case 26: return q("JSON.MSET", k, p, v, key(), "$", value(1));
        }
    }

    private string[] set(string k, string p, string v)
    {
        auto c = q("JSON.SET", k, p, v);
        if (rnd.chance(0.15))
            c ~= rnd.pick("NX", "XX");
        if (rnd.chance(0.05))
            c ~= ["FPHA", rnd.pick("FP32", "FP64", "BF16", "FP16")];
        return c;
    }
}

/// A reply as it is compared.
private string canonical(string[] cmd, R r)
{
    // how much memory: each engine's own
    if (cmd[0] == "JSON.DEBUG")
        return r.type == ':' ? "a number" : r.type == '*' ? r.a.map!(x => x.type).to!string : typed(r);
    // several paths: an object whose keys have no fixed order
    if (cmd[0] == "JSON.GET" && cmd.length == 4 && r.type == '$')
        try
            return sorted(parseJSON(r.s, -1, JSONOptions.preserveObjectOrder));
        catch (Exception)
        {
        }
    return typed(r);
}

/// The first level's names in order; all below as it came.
private string sorted(JSONValue v)
{
    return v.type != JSONType.object ? v.toString : v.objectNoRef.byPair.map!(x => visible(x.key ~ ": " ~ x.value.toString)).array.sort.join(", ");
}

int run(Env e)
{
    immutable ops = e.args.length > 2 ? e.args[2].to!int : 3000;
    return compared(e, "json_diff", [1, 4], (rep, redis, dreads, shards, seed) {
        auto cases = Cases(Random(seed));
        // one slot when sharded: a command for several does not cross them
        cases.keys = iota(6).map!(i => format(shards == 1 ? "j:%d" : "{j}:%d", i)).array;
        auto state = cases.keys.map!(k => q("JSON.GET", k)).array;
        int total, crashes;
        foreach (proto; [2, 3])
        {
            auto p = new Pair(rep, redis.port, dreads.port, proto);
            p.setup(q("FLUSHDB"));
            cases.docs = null;
            foreach (_; 0 .. ops / 2)
            {
                auto cmd = cases.next();
                R[][2] r;
                try
                    r[0] = p.theirs.many([cmd] ~ state);
                catch (Exception x)
                {
                    enforce(redis.gone, "the reference: " ~ x.msg);
                    // the reference itself crashes on a few commands: another one, from nothing
                    note("the reference crashed on " ~ shown(cmd));
                    if (++crashes > 20)
                        throw new Exception("the reference crashes all the time");
                    redis.start();
                    p.theirs = new Wire(redis.port, proto);
                    p.ours.many(cmd, q("FLUSHDB"));
                    cases.docs = null;
                    continue;
                }
                r[1] = p.ours.many([cmd] ~ state);
                bool alike = p.same(format("RESP%d %s", proto, shown(cmd)), canonical(cmd, r[0][0]), canonical(cmd, r[1][0]));
                foreach (i, k; cases.keys)
                {
                    const a = r[0][i + 1], b = r[1][i + 1];
                    if (typed(a) != typed(b))
                    {
                        if (alike)
                            alike = p.same(format("RESP%d %s after %s", proto, k, shown(cmd)), typed(a), typed(b));
                        // go on from the same documents
                        p.ours.many(a.nil ? q("DEL", k) : q("JSON.SET", k, "$", a.s));
                    }
                    if (a.nil)
                        cases.docs.remove(k);
                    else
                        cases.docs[k] = parseJSON(a.s);
                }
            }
            total += p.total;
        }
        note(format("%d operations, the reference crashed on %d", total, crashes));
    }, true);
}
