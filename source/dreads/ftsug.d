module dreads.ftsug;

// FT.SUGADD / FT.SUGGET / FT.SUGDEL / FT.SUGLEN (F7): an auto-complete
// dictionary is a KEY of its own type ("trietype0", as redis:8 names it).
// Clean-room, from the redis.io docs and redis:8 on the wire (black box):
//
// - entries are distinct per exact string ("Abc" and "abc" are two); a prefix
//   matches case-insensitively, the entry keeps its case;
// - FT.SUGADD replaces the score (INCR adds to it) and the payload when given;
//   the reply is the dictionary's size;
// - FT.SUGGET's score (float, as redis:8 keeps it): score / sqrt(len(entry) -
//   len(prefix) + 1); FUZZY also matches a prefix one edit away, times
//   e^(-2 * edits); best first, ties in insertion order; MAX 5 by default.

import core.stdc.stdlib : malloc, calloc, realloc, free;
import core.stdc.string : memcpy;
import core.stdc.math : sqrtf, expf;
import emplace.hashmap : HashMap;
import dreads.commands : appendSanitized;
import dreads.mem : Arena, ByteBuffer;
import dreads.obj : Keyspace, ObjType, RObj;
import dreads.resp;
import dreads.commands : eqICKeyword, parseDouble, parseLong;

public import dreads.sugdict : SugEnt, SugDict;

private void wrongType(ref ByteBuffer o) @nogc nothrow
{
    o.append("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n");
}

/// The key's dictionary (null: none). wrong = another type is there.
private SugDict* lookup(ref Keyspace ks, scope const(char)[] key, out bool wrong) @nogc nothrow @trusted
{
    auto o = ks.d.get(key);
    if (o is null || o.expired())
        return null;
    if (o.type != ObjType.sug)
    {
        wrong = true;
        return null;
    }
    return o.sug;
}

/// FT.SUGADD key string score [INCR] [PAYLOAD payload]
void ftSugAdd(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.notify : notifyKeyspaceEvent, NClass;

    if (args.length < 3)
    {
        o.append("-ERR wrong number of arguments for 'FT.SUGADD' command\r\n");
        return;
    }
    double sc;
    if (!parseDouble(args[2].str, sc))
    {
        o.append("-ERR invalid score\r\n");
        return;
    }
    bool incr;
    const(char)[] pl;
    for (size_t i = 3; i < args.length; i++)
    {
        if (eqICKeyword(args[i].str, "INCR"))
            incr = true;
        else if (eqICKeyword(args[i].str, "PAYLOAD") && i + 1 < args.length)
        {
            pl = args[i + 1].str;
            if (pl is null)
                pl = "";
            i++;
        }
        else
        {
            o.append("-Unknown argument `");
            appendSanitized(o, args[i].str);
            o.append("`\r\n");
            return;
        }
    }
    bool wrong;
    auto d = lookup(ks, args[0].str, wrong);
    if (wrong)
        return wrongType(o);
    if (d is null)
    {
        bool w2;
        auto obj = ks.getOrCreate(args[0].str, ObjType.sug, w2);
        if (w2 || obj is null)
            return wrongType(o);
        if (obj.sug is null)
        {
            obj.sug = cast(SugDict*) calloc(1, SugDict.sizeof);
            assert(obj.sug !is null, "out of memory");
        }
        d = obj.sug;
    }
    d.put(args[1].str, cast(float) sc, pl, 0, incr);
    notifyKeyspaceEvent(NClass.generic, "ft.sugadd", args[0].str);
    repInt(o, cast(long) d.n);
}

/// FT.SUGDEL key string — 1 when it was there.
void ftSugDel(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.notify : notifyKeyspaceEvent, NClass;

    if (args.length != 2)
    {
        o.append("-ERR wrong number of arguments for 'FT.SUGDEL' command\r\n");
        return;
    }
    bool wrong;
    auto d = lookup(ks, args[0].str, wrong);
    if (wrong)
        return wrongType(o);
    immutable ok = d !is null && d.del(args[1].str);
    if (ok)
        notifyKeyspaceEvent(NClass.generic, "ft.sugdel", args[0].str);
    repInt(o, ok ? 1 : 0);
}

/// FT.SUGLEN key
void ftSugLen(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length != 1)
    {
        o.append("-ERR wrong number of arguments for 'FT.SUGLEN' command\r\n");
        return;
    }
    bool wrong;
    auto d = lookup(ks, args[0].str, wrong);
    if (wrong)
        return wrongType(o);
    repInt(o, d is null ? 0 : cast(long) d.n);
}

/// UTF-8 characters in `s` (continuation bytes not counted).
private size_t runes(scope const(char)[] s) @nogc nothrow pure @safe
{
    size_t n = 0;
    foreach (ch; s)
        if ((ch & 0xC0) != 0x80)
            n++;
    return n;
}

/// Case-folded ASCII copy (the prefix test is case-insensitive).
private char fold(char c) @nogc nothrow pure @safe
{
    return c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c;
}

/// Edit distance of `p` to the closest prefix of `t` (folded), and the
/// length of that prefix; d > 1 = too far (FUZZY allows one edit).
private int prefixDistance(scope const(char)[] p, scope const(char)[] t, out size_t plen) @nogc nothrow @trusted
{
    // one DP row per char of t: row[j] = distance(p[0..j], t[0..i])
    enum MAXP = 256;
    if (p.length >= MAXP)
        return 99;
    int[MAXP + 1] row = void;
    foreach (j; 0 .. p.length + 1)
        row[j] = cast(int) j;
    int best = row[p.length];
    plen = 0;
    foreach (i; 0 .. t.length)
    {
        int diag = row[0];
        row[0] = cast(int)(i + 1);
        foreach (j; 1 .. p.length + 1)
        {
            immutable up = row[j];
            immutable cost = fold(p[j - 1]) == fold(t[i]) ? 0 : 1;
            int v = diag + cost;
            if (row[j - 1] + 1 < v)
                v = row[j - 1] + 1;
            if (up + 1 < v)
                v = up + 1;
            row[j] = v;
            diag = up;
        }
        if (row[p.length] < best || (row[p.length] == best && i + 1 == p.length))
        {
            best = row[p.length];
            plen = i + 1;
        }
        if (i + 1 > p.length + 1)
            break;
    }
    return best;
}

/// FT.SUGGET key prefix [FUZZY] [WITHSCORES] [WITHPAYLOADS] [MAX n]
void ftSugGet(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena ar) @nogc nothrow @trusted
{
    import dreads.dtoa : fmtRedisDouble;
    import std.algorithm.sorting : sort;

    if (args.length < 2)
    {
        o.append("-ERR wrong number of arguments for 'FT.SUGGET' command\r\n");
        return;
    }
    bool fuzzy, wsc, wpl;
    long max = 5;
    for (size_t i = 2; i < args.length; i++)
    {
        auto kw = args[i].str;
        if (eqICKeyword(kw, "FUZZY"))
            fuzzy = true;
        else if (eqICKeyword(kw, "WITHSCORES"))
            wsc = true;
        else if (eqICKeyword(kw, "WITHPAYLOADS"))
            wpl = true;
        else if (eqICKeyword(kw, "MAX"))
        {
            if (i + 1 >= args.length || !parseLong(args[i + 1].str, max))
            {
                o.append("-SEARCH_PARSE_ARGS MAX: Could not convert argument to expected type\r\n");
                return;
            }
            if (max <= 0)
            {
                o.append("-SEARCH_PARSE_ARGS MAX: Value is outside acceptable bounds\r\n");
                return;
            }
            i++;
        }
        else
        {
            o.append("-SEARCH_PARSE_ARGS Unrecognized argument: ");
            appendSanitized(o, kw);
            o.append("\r\n");
            return;
        }
    }
    bool wrong;
    auto d = lookup(ks, args[0].str, wrong);
    if (wrong)
        return wrongType(o);
    struct Hit
    {
        size_t i;
        float s;
        ulong seq;
    }

    auto p = args[1].str;
    immutable n = d is null ? 0 : d.n;
    auto hits = ar.allocArray!Hit(n + 1);
    size_t nh = 0;
    foreach (i; 0 .. n)
    {
        auto t = d.e[i].term;
        int dist;
        if (fuzzy)
        {
            size_t pl;
            dist = prefixDistance(p, t, pl);
            if (dist > 1)
                continue;
        }
        else
        {
            if (t.length < p.length)
                continue;
            bool ok = true;
            foreach (k, ch; p)
                if (fold(ch) != fold(t[k]))
                {
                    ok = false;
                    break;
                }
            if (!ok)
                continue;
        }
        // (lengths in characters: "café" is 4)
        long span = cast(long) runes(t) - cast(long) runes(p) + 1;
        if (span < 1)
            span = 1;
        float s = d.e[i].score / sqrtf(cast(float) span);
        if (dist)
            s *= expf(-2.0f * dist);
        hits[nh++] = Hit(i, s, d.e[i].seq);
    }
    auto hs = hits[0 .. nh];
    sort!((a, b) => a.s > b.s || (a.s == b.s && a.seq < b.seq))(hs);
    if (hs.length > cast(size_t) max)
        hs = hs[0 .. cast(size_t) max];
    repArrayHeader(o, hs.length * (1 + (wsc ? 1 : 0) + (wpl ? 1 : 0)));
    foreach (ref h; hs)
    {
        repBulk(o, d.e[h.i].term);
        if (wsc)
        {
            char[48] b = void;
            auto t = fmtRedisDouble(b, cast(double) h.s);
            if (gRespProto >= 3)
            {
                o.append(",");
                o.append(t);
                o.append("\r\n");
            }
            else
                repBulk(o, t);
        }
        if (wpl)
        {
            if (d.e[h.i].payload is null)
                repNullBulk(o);
            else
                repBulk(o, d.e[h.i].payload);
        }
    }
}

/// AOF rewrite / DUMP: the dictionary as FT.SUGADD commands (insertion order).
void sugDumpCmds(ref ByteBuffer buf, scope const(char)[] key, const(SugDict)* d) @nogc nothrow @trusted
{
    import core.stdc.stdio : snprintf;

    if (d is null)
        return;
    auto ord = cast(size_t*) malloc((d.n + 1) * size_t.sizeof);
    assert(ord !is null, "out of memory");
    scope (exit)
        free(ord);
    foreach (i; 0 .. d.n)
        ord[i] = i;
    import std.algorithm.sorting : sort;

    sort!((a, b) => d.e[a].seq < d.e[b].seq)(ord[0 .. d.n]);
    foreach (k; 0 .. d.n)
    {
        auto x = &d.e[ord[k]];
        char[48] sb = void;
        immutable sn = snprintf(sb.ptr, sb.length, "%.9g", cast(double) x.score);
        repArrayHeader(buf, x.payload is null ? 4 : 6);
        repBulk(buf, "FT.SUGADD");
        repBulk(buf, key);
        repBulk(buf, x.term);
        repBulk(buf, sb[0 .. sn]);
        if (x.payload !is null)
        {
            repBulk(buf, "PAYLOAD");
            repBulk(buf, x.payload);
        }
    }
}
