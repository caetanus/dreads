module dreads.zsetops;

// Sorted-set algebra and the full range-command family: one collection core
// serves ZRANGE (unified BYSCORE/BYLEX/REV/LIMIT), the legacy BY* variants,
// ZRANGESTORE, ZLEXCOUNT/ZREMRANGEBYLEX, ZRANDMEMBER, ZMPOP and the
// store/non-store union/inter/diff commands (which also accept plain sets,
// scored as 1, like Redis).

import dreads.commands : gWriteNoOp, eqICKeyword, normalizeRange, parseDouble, parseLong,
    parseScoreBound, repDouble;
import dreads.mem : Arena, ByteBuffer;
import dreads.obj : Keyspace, ObjType, RObj;
import dreads.notify : notifyKeyspaceEvent, NClass;
import dreads.resp;
import dreads.smallzset : SmallZSet;

private struct MS
{
    const(char)[] m;
    double s;
}

private struct LexBound
{
    bool negInf, posInf, excl;
    const(char)[] v;
}

private bool parseLexBound(scope const(char)[] s, out LexBound b) @nogc nothrow
{
    if (s == "-")
    {
        b.negInf = true;
        return true;
    }
    if (s == "+")
    {
        b.posInf = true;
        return true;
    }
    if (s.length >= 1 && (s[0] == '[' || s[0] == '('))
    {
        b.excl = s[0] == '(';
        b.v = s[1 .. $];
        return true;
    }
    return false;
}

private void repWrongTypeZ(ref ByteBuffer o) @nogc nothrow
{
    repError(o, "WRONGTYPE Operation against a key holding the wrong kind of value");
}

// ---------------------------------------------------------------------------
// Range core
// ---------------------------------------------------------------------------

private enum RangeMode
{
    index,
    score,
    lex
}

private struct RangeSpec
{
    RangeMode mode;
    bool rev;
    long start, stop; // index mode
    double smin, smax; // score mode
    bool sminX, smaxX;
    LexBound lmin, lmax; // lex mode
    long limitOff = 0;
    long limitCnt = -1; // -1 = unlimited
}

/// The ranks [lo, hi) of a range.
public struct Ranks
{
    size_t lo, hi;

    @property size_t length() const @nogc nothrow
    {
        return hi > lo ? hi - lo : 0;
    }
}

public Ranks scoreRanks(ref const SmallZSet z, double min, bool minX, double max, bool maxX) @nogc nothrow
{
    return Ranks(z.below((m, s) => minX ? s <= min : s < min), z.below((m, s) => maxX ? s < max : s <= max));
}

private Ranks lexRanks(ref const SmallZSet z, ref const LexBound min, ref const LexBound max) @nogc nothrow
{
    if (lexRangeEmpty(min, max))
        return Ranks.init;
    return Ranks(min.negInf ? 0 : z.below((m, s) => min.excl ? m <= min.v : m < min.v),
            max.posInf ? z.length : z.below((m, s) => max.excl ? m < max.v : m <= max.v));
}

/// Collects the matching (member, score) pairs in reply order.
private MS[] collectRange(RObj* obj, const ref RangeSpec sp, ref Arena arena) @nogc nothrow
{
    if (obj is null)
        return null;
    immutable len = obj.zset.length;
    size_t start, count; // in the order of the reply
    if (sp.mode == RangeMode.index)
    {
        long from = sp.start, to = sp.stop;
        normalizeRange(from, to, cast(long) len);
        if (from > to)
            return null;
        start = from;
        count = to - from + 1;
    }
    else
    {
        immutable r = sp.mode == RangeMode.score ? scoreRanks(obj.zset, sp.smin, sp.sminX, sp.smax, sp.smaxX)
            : lexRanks(obj.zset, sp.lmin, sp.lmax);
        // LIMIT offset count
        if (sp.limitOff < 0 || sp.limitOff >= r.length)
            return null;
        immutable off = cast(size_t) sp.limitOff;
        start = (sp.rev ? len - r.hi : r.lo) + off;
        count = r.length - off;
        if (sp.limitCnt >= 0 && count > cast(size_t) sp.limitCnt)
            count = cast(size_t) sp.limitCnt;
    }
    auto buf = arena.allocArray!MS(count);
    size_t n = 0;
    obj.zset.walkRange(start, count, sp.rev, (m, s) {
        buf[n++] = MS(m, s);
        return 0;
    });
    return buf[0 .. n];
}

private enum RangeErr
{
    none,
    syntax,
    notFloat, // score bound didn't parse
    notLex, // lex bound didn't parse
    notInt // index bound or LIMIT didn't parse
}

private void repRangeErr(ref ByteBuffer o, RangeErr e) @nogc nothrow
{
    static immutable string[RangeErr.max + 1] SAID = ["ERR syntax error", "ERR syntax error", "ERR min or max is not a float",
        "ERR min or max not valid string range item", "ERR value is not an integer or out of range"];
    repError(o, SAID[e]);
}

/// Parses [BYSCORE|BYLEX] [REV] [LIMIT o c] [WITHSCORES] plus the bounds.
/// boundsRev: bounds arrive as (max, min) — the legacy ZREV* forms.
private bool parseRangeArgs(const(RVal)[] bounds, const(RVal)[] opts, bool boundsRev,
        ref RangeSpec sp, ref bool withScores, ref bool limitUsed, out RangeErr err,
        int form = 0) @nogc nothrow
{
    // `form` selects which options the command accepts (an invalid combination
    // is a syntax error, independent of the bounds — hence checked before they
    // are parsed): 0 ZRANGE / 6 ZRANGESTORE take BY*/REV; the legacy *BYSCORE/
    // *BYLEX/REVRANGE forms (1..5) fix mode+direction, so those keywords aren't
    // theirs. WITHSCORES is meaningless in lex/store forms; LIMIT needs a BY.
    err = RangeErr.syntax;
    immutable bool takesBy = form == 0 || form == 6;
    immutable bool takesWithScores = form == 0 || form == 1 || form == 2 || form == 3;
    size_t i = 0;
    while (i < opts.length)
    {
        auto w = opts[i].str;
        if (takesBy && eqICKeyword(w, "BYSCORE"))
        {
            sp.mode = RangeMode.score;
            i++;
        }
        else if (takesBy && eqICKeyword(w, "BYLEX"))
        {
            sp.mode = RangeMode.lex;
            i++;
        }
        else if (takesBy && eqICKeyword(w, "REV"))
        {
            sp.rev = true;
            i++;
        }
        else if (takesWithScores && eqICKeyword(w, "WITHSCORES"))
        {
            withScores = true;
            i++;
        }
        else if (eqICKeyword(w, "LIMIT") && i + 2 < opts.length)
        {
            if (!parseLong(opts[i + 1].str, sp.limitOff)
                    || !parseLong(opts[i + 2].str, sp.limitCnt))
            {
                err = RangeErr.notInt;
                return false;
            }
            limitUsed = true;
            i += 3;
        }
        else
            return false;
    }
    // WITHSCORES is invalid with BYLEX — a syntax error regardless of the
    // bounds (err is still RangeErr.syntax here, so the caller frames it before
    // trying to parse "0"/"-1" as a lex bound). LIMIT-without-BY carries a more
    // specific message and is left to the callers to report.
    if (withScores && sp.mode == RangeMode.lex)
        return false;
    // resolve bounds: when the command form is reversed, (first, second) is (max, min)
    auto first = bounds[0].str;
    auto second = bounds[1].str;
    auto minTok = (boundsRev || sp.rev) && sp.mode != RangeMode.index ? second : first;
    auto maxTok = (boundsRev || sp.rev) && sp.mode != RangeMode.index ? first : second;
    final switch (sp.mode)
    {
    case RangeMode.index:
        err = RangeErr.notInt;
        return parseLong(first, sp.start) && parseLong(second, sp.stop);
    case RangeMode.score:
        err = RangeErr.notFloat;
        return parseScoreBound(minTok, sp.smin, sp.sminX)
            && parseScoreBound(maxTok, sp.smax, sp.smaxX);
    case RangeMode.lex:
        err = RangeErr.notLex;
        return parseLexBound(minTok, sp.lmin) && parseLexBound(maxTok, sp.lmax);
    }
}

/// form: 0 ZRANGE (unified), 1 ZREVRANGE, 2 ZRANGEBYSCORE, 3 ZREVRANGEBYSCORE,
/// 4 ZRANGEBYLEX, 5 ZREVRANGEBYLEX
public void zrangeGeneric(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o,
        ref Arena arena, int form) @nogc nothrow
{
    if (args.length < 3)
    {
        import dreads.commands : arityErr;

        static immutable string[6] names = ["zrange", "zrevrange", "zrangebyscore", "zrevrangebyscore", "zrangebylex",
            "zrevrangebylex"];
        arityErr(o, names[form]);
        return;
    }
    RangeSpec sp;
    bool withScores, limitUsed;
    bool boundsRev;
    switch (form)
    {
    case 1:
        sp.rev = true;
        break;
    case 2:
        sp.mode = RangeMode.score;
        break;
    case 3:
        sp.mode = RangeMode.score;
        sp.rev = true;
        boundsRev = true;
        break;
    case 4:
        sp.mode = RangeMode.lex;
        break;
    case 5:
        sp.mode = RangeMode.lex;
        sp.rev = true;
        boundsRev = true;
        break;
    default:
        break;
    }
    RangeErr rerr;
    if (!parseRangeArgs(args[1 .. 3], args[3 .. $], boundsRev, sp, withScores,
            limitUsed, rerr, form))
    {
        repRangeErr(o, rerr);
        return;
    }
    if (limitUsed && sp.mode == RangeMode.index)
    {
        repError(o,
                "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX");
        return;
    }
    if (withScores && sp.mode == RangeMode.lex)
    {
        repError(o, "ERR syntax error");
        return;
    }
    bool wrong;
    auto obj = ks.lookTyped(args[0].str, ObjType.zset, wrong);
    if (wrong)
    {
        repWrongTypeZ(o);
        return;
    }
    auto hits = collectRange(obj, sp, arena);
    // RESP3 WITHSCORES nests [member, score] pairs; RESP2 flattens to 2n
    bool pairs = withScores && gRespProto >= 3;
    repArrayHeader(o, pairs ? hits.length : hits.length * (withScores ? 2 : 1));
    foreach (ref h; hits)
    {
        if (pairs)
            repArrayHeader(o, 2);
        repBulk(o, h.m);
        if (withScores)
            repDouble(o, h.s);
    }
}

/// ZRANGESTORE dst src min max [BYSCORE|BYLEX] [REV] [LIMIT o c]
public void zrangestore(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length < 4)
    {
        repError(o, "ERR wrong number of arguments for 'zrangestore' command");
        return;
    }
    RangeSpec sp;
    bool withScores, limitUsed;
    RangeErr rerr;
    if (!parseRangeArgs(args[2 .. 4], args[4 .. $], false, sp, withScores, limitUsed, rerr, 6)
            || withScores)
    {
        repRangeErr(o, withScores ? RangeErr.syntax : rerr);
        return;
    }
    if (limitUsed && sp.mode == RangeMode.index)
    {
        repError(o,
                "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX");
        return;
    }
    bool wrong;
    auto src = ks.lookTyped(args[1].str, ObjType.zset, wrong);
    if (wrong)
    {
        repWrongTypeZ(o);
        return;
    }
    auto hits = collectRange(src, sp, arena);
    // dst may equal src: copy members before the keyspace mutates
    foreach (ref h; hits)
        h.m = arena.dupString(h.m);
    if (hits.length == 0)
    {
        if (!ks.del(args[0].str))
            gWriteNoOp = true;
        else
            notifyKeyspaceEvent(NClass.generic, "del", args[0].str);
        repInt(o, 0);
        return;
    }
    RObj obj = RObj.empty(ObjType.zset);
    foreach (ref h; hits)
        obj.zset.add(h.s, h.m);
    ks.put(args[0].str, obj);
    notifyKeyspaceEvent(NClass.zset, "zrangestore", args[0].str);
    repInt(o, cast(long) hits.length);
}

/// True when a lex range can't match anything (min sorts after max).
private bool lexRangeEmpty(ref const LexBound lmin, ref const LexBound lmax) @nogc nothrow
{
    if (lmin.posInf || lmax.negInf)
        return true;
    if (lmin.negInf || lmax.posInf)
        return false;
    if (lmin.v > lmax.v)
        return true;
    return lmin.v == lmax.v && (lmin.excl || lmax.excl);
}

/// ZLEXCOUNT key min max / ZREMRANGEBYLEX key min max
public void zlexRange(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o,
        ref Arena arena, bool remove) @nogc nothrow
{
    if (args.length != 3)
    {
        repError(o, remove ? "ERR wrong number of arguments for 'zremrangebylex' command"
                : "ERR wrong number of arguments for 'zlexcount' command");
        return;
    }
    LexBound lmin, lmax;
    if (!parseLexBound(args[1].str, lmin) || !parseLexBound(args[2].str, lmax))
    {
        repError(o, "ERR min or max not valid string range item");
        return;
    }
    bool wrong;
    auto obj = ks.lookTyped(args[0].str, ObjType.zset, wrong);
    if (wrong)
    {
        repWrongTypeZ(o);
        return;
    }
    if (obj is null)
    {
        repInt(o, 0);
        return;
    }
    immutable r = lexRanks(obj.zset, lmin, lmax);
    immutable n = r.length;
    if (remove)
    {
        auto victims = arena.allocArray!(const(char)[])(n);
        size_t got = 0;
        obj.zset.walkRange(r.lo, n, false, (m, s) {
            victims[got++] = arena.dupString(m);
            return 0;
        });
        foreach (m; victims[0 .. got])
            obj.zset.remove(m);
        if (n > 0)
            notifyKeyspaceEvent(NClass.zset, "zremrangebylex", args[0].str);
        ks.delIfEmpty(args[0].str, obj);
    }
    repInt(o, cast(long) n);
}

/// ZRANDMEMBER key [count [WITHSCORES]] — uniform draws.
public void zrandmember(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length < 1 || args.length > 3)
    {
        repError(o, "ERR wrong number of arguments for 'zrandmember' command");
        return;
    }
    bool withScores = args.length == 3 && eqICKeyword(args[2].str, "WITHSCORES");
    if (args.length == 3 && !withScores)
    {
        repError(o, "ERR syntax error");
        return;
    }
    long count = 1;
    bool withCount = args.length >= 2;
    if (withCount && !parseLong(args[1].str, count))
    {
        repError(o, "ERR value is not an integer or out of range");
        return;
    }
    // Redis range: rejects LLONG_MIN; WITHSCORES halves it since every member
    // yields two elements (count*2 must not overflow)
    if (count == long.min || (withScores && (count < -(long.max / 2) || count > long.max / 2)))
    {
        repError(o, "ERR value is out of range");
        return;
    }
    bool wrong;
    auto obj = ks.lookTyped(args[0].str, ObjType.zset, wrong);
    if (wrong)
    {
        repWrongTypeZ(o);
        return;
    }
    if (obj is null || obj.zset.length == 0)
    {
        if (withCount)
            repArrayHeader(o, 0);
        else
            repNullBulk(o);
        return;
    }
    import dreads.rand : FEW, randBelow, sample;
    import dreads.resp : gRespProto;

    if (!withCount)
    {
        obj.zset.walkRange(randBelow(obj.zset.length), 1, false, (m, s) {
            repBulk(o, m);
            return 0;
        });
        return;
    }
    bool repeat = count < 0;
    auto want = cast(size_t)(repeat ? -count : count);
    auto n = repeat ? want : (want < obj.zset.length ? want : obj.zset.length);
    // RESP3 WITHSCORES nests [member, score] pairs; RESP2 flattens to 2n
    bool pairs = withScores && gRespProto >= 3;
    repArrayHeader(o, pairs ? n : n * (withScores ? 2 : 1));
    void emit(const(char)[] m, double s) @nogc nothrow
    {
        if (pairs)
            repArrayHeader(o, 2);
        repBulk(o, m);
        if (withScores)
            repDouble(o, s);
    }

    if (repeat) // independent rank draws, repeats allowed
    {
        foreach (_; 0 .. n)
            obj.zset.walkRange(randBelow(obj.zset.length), 1, false, (m, s) {
                emit(m, s);
                return 0;
            });
        return;
    }
    if (n <= obj.zset.length / FEW)
    {
        foreach (rank; sample(n, obj.zset.length, obj.zset.length, (i) => true, arena))
            obj.zset.walkRange(rank, 1, false, (m, s) {
                emit(m, s);
                return 0;
            });
        return;
    }
    // distinct: selection sampling over ranks (uniform, streaming, no memory)
    size_t needed = n;
    size_t remaining = obj.zset.length;
    {
        obj.zset.walkRange(0, obj.zset.length, false, (m, s) {
            if (randBelow(remaining) < needed)
            {
                emit(m, s);
                needed--;
            }
            remaining--;
            return needed == 0 ? 1 : 0;
        });
    }
}

/// ZMPOP numkeys key [key ...] MIN|MAX [COUNT count]
public void zmpop(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length < 3)
    {
        repError(o, "ERR wrong number of arguments for 'zmpop' command");
        return;
    }
    long numkeys;
    if (!parseLong(args[0].str, numkeys) || numkeys < 1)
    {
        repError(o, "ERR numkeys should be greater than 0");
        return;
    }
    if (args.length < 1 + cast(size_t) numkeys + 1) // no room for MIN|MAX
    {
        repError(o, "ERR syntax error");
        return;
    }
    auto keys = args[1 .. 1 + cast(size_t) numkeys];
    auto rest = args[1 + cast(size_t) numkeys .. $];
    bool popMax;
    if (eqICKeyword(rest[0].str, "MAX"))
        popMax = true;
    else if (!eqICKeyword(rest[0].str, "MIN"))
    {
        repError(o, "ERR syntax error");
        return;
    }
    long count = 1;
    if (rest.length == 3 && eqICKeyword(rest[1].str, "COUNT"))
    {
        if (!parseLong(rest[2].str, count) || count < 1)
        {
            repError(o, "ERR count should be greater than 0");
            return;
        }
    }
    else if (rest.length != 1)
    {
        repError(o, "ERR syntax error");
        return;
    }
    foreach (ref k; keys)
    {
        bool wrong;
        auto obj = ks.lookupTyped(k.str, ObjType.zset, wrong);
        if (wrong)
        {
            repWrongTypeZ(o);
            return;
        }
        if (obj is null || obj.zset.length == 0)
            continue;
        auto n = cast(size_t)(count < cast(long) obj.zset.length ? count
                : cast(long) obj.zset.length);
        repArrayHeader(o, 2);
        repBulk(o, k.str);
        repArrayHeader(o, n);
        foreach (_; 0 .. n)
        {
            const(char)[] victim;
            obj.zset.walkRange(0, 1, popMax, (m, s) {
                repArrayHeader(o, 2);
                repBulk(o, m);
                repDouble(o, s);
                victim = arena.dupString(m);
                return 0;
            });
            obj.zset.remove(victim);
        }
        notifyKeyspaceEvent(NClass.zset, popMax ? "zpopmax" : "zpopmin", k.str);
        ks.delIfEmpty(k.str, obj);
        return;
    }
    repNullArray(o);
}

// ---------------------------------------------------------------------------
// Union / inter / diff (accepting both sets and zsets as sources)
// ---------------------------------------------------------------------------

private enum Agg
{
    sum,
    min,
    max,
    count // in how many (by weight); a score counts as 1
}

/// Iterates (member, weighted score) of a zset or plain set (score 1).
private int eachMemberScore(RObj* obj, double weight,
        scope int delegate(const(char)[] m, double s) @nogc nothrow dg) @nogc nothrow
{
    import std.math : isNaN;

    if (obj is null)
        return 0;
    if (obj.type == ObjType.zset)
        return obj.zset.walkRange(0, obj.zset.length, false, (m, s) {
            auto w = s * weight;
            return dg(m, isNaN(w) ? 0 : w); // Redis: 0 × inf weighs 0, not NaN
        });
    foreach (i; 0 .. obj.set.capacity)
    {
        if (!obj.set.slotLive(i))
            continue;
        auto r = dg(obj.set.keyAt(i), weight);
        if (r)
            return r;
    }
    return 0;
}

private bool memberScore(RObj* obj, scope const(char)[] m, out double s) @nogc nothrow
{
    if (obj is null)
        return false;
    if (obj.type == ObjType.zset)
        return obj.zset.score(m, s);
    if (obj.set.exists(m))
    {
        s = 1;
        return true;
    }
    return false;
}

private double aggregate(Agg agg, double a, double b) @nogc nothrow
{
    import std.math : isNaN;

    final switch (agg)
    {
    case Agg.sum, Agg.count:
        auto r = a + b;
        return isNaN(r) ? 0 : r; // Redis: +inf + -inf aggregates to 0
    case Agg.min:
        return b < a ? b : a; // (what is no number loses)
    case Agg.max:
        return b > a ? b : a;
    }
}

/// ZUNION/ZINTER/ZDIFF [STORE] and ZINTERCARD.
/// op: 'U', 'I', 'D'; mode: 0 = reply members, 1 = store to dst, 2 = card only.
public void zsetCombine(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o,
        ref Arena arena, char op, int mode) @nogc nothrow
{
    size_t at = 0;
    const(char)[] dst;
    if (mode == 1)
    {
        if (args.length < 3)
        {
            repError(o, "ERR wrong number of arguments");
            return;
        }
        dst = args[0].str;
        at = 1;
    }
    long numkeys;
    if (args.length > at && !parseLong(args[at].str, numkeys))
    {
        repError(o, "ERR value is not an integer or out of range");
        return;
    }
    if (numkeys > 0 && numkeys > args.length - at - 1)
        return repError(o, "ERR syntax error");
    if (args.length < at + 2 || numkeys < 1)
    {
        // Redis names the offending command in this error (canonical lowercase)
        string cmd;
        if (op == 'U')
            cmd = mode == 1 ? "zunionstore" : "zunion";
        else if (op == 'I')
            cmd = mode == 2 ? "zintercard" : (mode == 1 ? "zinterstore" : "zinter");
        else
            cmd = mode == 1 ? "zdiffstore" : "zdiff";
        static ByteBuffer eb; // TLS scratch
        eb.clear();
        eb.append("ERR at least 1 input key is needed for '");
        eb.append(cmd);
        eb.append("' command");
        repError(o, cast(const(char)[]) eb.data);
        return;
    }
    auto keys = args[at + 1 .. at + 1 + cast(size_t) numkeys];
    auto opts = args[at + 1 + cast(size_t) numkeys .. $];

    auto weights = arena.allocArray!double(keys.length);
    weights[] = 1;
    Agg agg = Agg.sum;
    bool withScores;
    long cardLimit = 0;
    size_t i = 0;
    while (i < opts.length)
    {
        if (op != 'D' && mode != 2 && eqICKeyword(opts[i].str, "WEIGHTS"))
        {
            if (i + 1 + keys.length > opts.length)
            {
                repError(o, "ERR syntax error");
                return;
            }
            foreach (w; 0 .. keys.length)
            {
                if (!parseDouble(opts[i + 1 + w].str, weights[w]))
                {
                    repError(o, "ERR weight value is not a float");
                    return;
                }
            }
            i += 1 + keys.length;
        }
        else if (op != 'D' && mode != 2 && eqICKeyword(opts[i].str, "AGGREGATE")
                && i + 1 < opts.length)
        {
            if (eqICKeyword(opts[i + 1].str, "SUM"))
                agg = Agg.sum;
            else if (eqICKeyword(opts[i + 1].str, "MIN"))
                agg = Agg.min;
            else if (eqICKeyword(opts[i + 1].str, "MAX"))
                agg = Agg.max;
            else if (eqICKeyword(opts[i + 1].str, "COUNT"))
                agg = Agg.count;
            else
            {
                repError(o, "ERR syntax error");
                return;
            }
            i += 2;
        }
        else if (mode == 0 && eqICKeyword(opts[i].str, "WITHSCORES"))
        {
            withScores = true;
            i++;
        }
        else if (mode == 2 && eqICKeyword(opts[i].str, "LIMIT") && i + 1 < opts.length)
        {
            if (!parseLong(opts[i + 1].str, cardLimit) || cardLimit < 0)
            {
                repError(o, "ERR LIMIT can't be negative");
                return;
            }
            i += 2;
        }
        else
        {
            repError(o, "ERR syntax error");
            return;
        }
    }

    // resolve sources (set or zset both fine; anything else is WRONGTYPE)
    auto srcs = arena.allocArray!(RObj*)(keys.length);
    foreach (k; 0 .. keys.length)
    {
        auto obj = ks.look(keys[k].str);
        if (obj !is null && obj.type != ObjType.zset && obj.type != ObjType.set)
        {
            repWrongTypeZ(o);
            return;
        }
        srcs[k] = obj;
    }

    // accumulate into a temporary zset (result order = score order, as Redis)
    RObj acc = RObj.empty(ObjType.zset);
    scope (exit)
    {
        if (mode != 1)
            acc.free();
    }
    if (op == 'U')
    {
        foreach (k; 0 .. srcs.length)
        {
            cast(void) eachMemberScore(srcs[k], weights[k], (m, s) {
                double cur;
                if (agg == Agg.count)
                    s = weights[k];
                if (acc.zset.score(m, cur))
                    acc.zset.add(aggregate(agg, cur, s), m);
                else
                    acc.zset.add(s, m);
                return 0;
            });
        }
    }
    else if (op == 'I')
    {
        long found = 0;
        cast(void) eachMemberScore(srcs[0], weights[0], (m, s) {
            double total = agg == Agg.count ? weights[0] : s;
            foreach (k; 1 .. srcs.length)
            {
                double other;
                if (!memberScore(srcs[k], m, other))
                    return 0;
                total = aggregate(agg, total, agg == Agg.count ? weights[k] : other * weights[k]);
            }
            if (mode == 2)
            {
                found++;
                if (cardLimit && found == cardLimit)
                    return 1;
                return 0;
            }
            acc.zset.add(total, m);
            return 0;
        });
        if (mode == 2)
        {
            repInt(o, found);
            return;
        }
    }
    else // 'D'
    {
        cast(void) eachMemberScore(srcs[0], 1, (m, s) {
            foreach (k; 1 .. srcs.length)
            {
                double other;
                if (memberScore(srcs[k], m, other))
                    return 0;
            }
            acc.zset.add(s, m);
            return 0;
        });
    }

    if (mode == 2) // ZINTERCARD handled above; union/diff card never reaches here
    {
        repInt(o, cast(long) acc.zset.length);
        return;
    }
    if (mode == 1)
    {
        auto card = acc.zset.length;
        if (card == 0)
        {
            acc.free();
            if (!ks.del(dst))
                gWriteNoOp = true;
            else
                notifyKeyspaceEvent(NClass.generic, "del", dst);
        }
        else
        {
            ks.put(dst, acc); // ownership moves
            notifyKeyspaceEvent(NClass.zset,
                    op == 'U' ? "zunionstore" : (op == 'I' ? "zinterstore" : "zdiffstore"), dst);
        }
        repInt(o, cast(long) card);
        return;
    }
    // RESP3 WITHSCORES nests [member, score] pairs; RESP2 flattens to 2n
    bool pairs = withScores && gRespProto >= 3;
    repArrayHeader(o, pairs ? acc.zset.length : acc.zset.length * (withScores ? 2 : 1));
    acc.zset.walkRange(0, acc.zset.length, false, (m, s) {
        if (pairs)
            repArrayHeader(o, 2);
        repBulk(o, m);
        if (withScores)
            repDouble(o, s);
        return 0;
    });
}

unittest // the ranks of a range are those that a look at each member gives, big or small
{
    import std.conv : to;
    import std.random : Random, uniform;

    auto rnd = Random(3);
    foreach (size; [0, 1, 5, 100, 700])
    {
        SmallZSet z, same;
        scope (exit)
        {
            z.free();
            same.free();
        }
        foreach (i; 0 .. size)
        {
            z.add(uniform(0, 40, rnd), "m" ~ i.to!string);
            same.add(0, "m" ~ i.to!string);
        }
        foreach (_; 0 .. 300)
        {
            immutable a = uniform(-1, 42, rnd), b = uniform(-1, 42, rnd);
            immutable ax = uniform(0, 2, rnd) == 0, bx = uniform(0, 2, rnd) == 0;
            size_t before, inside;
            z.walkRange(0, z.length, false, (m, s) {
                immutable from = ax ? s > a : s >= a;
                before += !from;
                inside += from && (bx ? s < b : s <= b);
                return 0;
            });
            immutable r = scoreRanks(z, a, ax, b, bx);
            assert(r.lo == before && r.length == inside);

            auto lo = LexBound(uniform(0, 9, rnd) == 0, false, ax, "m" ~ uniform(0, 800, rnd).to!string);
            auto hi = LexBound(false, uniform(0, 9, rnd) == 0, bx, "m" ~ uniform(0, 800, rnd).to!string);
            before = inside = 0;
            same.walkRange(0, same.length, false, (m, s) {
                immutable from = lo.negInf || (ax ? m > lo.v : m >= lo.v);
                before += !from;
                inside += from && (hi.posInf || (bx ? m < hi.v : m <= hi.v));
                return 0;
            });
            immutable x = lexRanks(same, lo, hi);
            assert(x.length == inside && (inside == 0 || x.lo == before));
        }
    }
}
