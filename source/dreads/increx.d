/// INCREX: an increment, whole or not, within bounds and with a time to live, as redis 8.8.
module dreads.increx;

import core.checkedint : adds, subs;
import dreads.commands : fmtReal, gWriteNoOp, parseReal, propagateSet, propagationOverride, RealText,
    resolveExpireMs;
import dreads.det : detNow = now;
import dreads.dict : canonicalInt, fmtLong;
import dreads.mem : ByteBuffer;
import dreads.notify : NClass, notifyKeyspaceEvent;
import dreads.obj : gExpiredKeys, gImportMode, tLogLoads, Keyspace, ObjType, RObj;
import dreads.resp : gRespProto, repArrayHeader, repBulk, repError, repInt, RVal;
import dreads.words : is_, wordOf;

nothrow @nogc:

private struct Asked
{
    const(char)[] by, low, high, time; /// as they came; null: not given
    bool real_, saturate, persist, enx, sec, rel;
    long absMs; /// 0: no time to live is asked for
    long byWhole = 1;
    real byReal = 1;
}

private bool no(ref ByteBuffer o, string why)
{
    repError(o, why);
    return false;
}

private bool words(const(RVal)[] w, ref Asked a, ref ByteBuffer o)
{
    enum BAD = "ERR syntax error";
    for (size_t i = 0; i < w.length; i++)
    {
        immutable word = wordOf(w[i].str);
        const(char)[]* into;
        if (word.is_!"SATURATE" && !a.saturate)
            a.saturate = true;
        else if (word.is_!"PERSIST" && !a.persist && a.time is null)
            a.persist = true;
        else if (word.is_!"ENX" && !a.enx)
            a.enx = true;
        else if (word.is_!"BYINT")
            into = &a.by;
        else if (word.is_!"BYFLOAT")
        {
            into = &a.by;
            a.real_ = true;
        }
        else if (word.is_!"LBOUND")
            into = &a.low;
        else if (word.is_!"UBOUND")
            into = &a.high;
        else if (!a.persist && (word.is_!"EX" || word.is_!"PX" || word.is_!"EXAT" || word.is_!"PXAT"))
        {
            into = &a.time;
            a.sec = word.is_!"EX" || word.is_!"EXAT";
            a.rel = word.is_!"EX" || word.is_!"PX";
        }
        else
            return no(o, BAD);
        if (into is null)
            continue;
        if (*into !is null || ++i >= w.length)
            return no(o, BAD);
        *into = w[i].str.ptr is null ? "" : w[i].str;
        if (into is &a.by && !(a.real_ ? step!Broken(*into, a.byReal, o) : step!Whole(*into, a.byWhole, o)))
            return false;
    }
    return !(a.persist && a.enx) || no(o, BAD);
}

/// By how much: found wrong as soon as it is read.
private bool step(K)(scope const(char)[] s, out K.T by, ref ByteBuffer o)
{
    if (!K.parse(s, by))
        return no(o, "ERR Increment is not " ~ K.KIND);
    static if (is(K == Broken))
        if (by == real.infinity || by == -real.infinity)
            return no(o, "ERR BYFLOAT increment cannot be Infinity");
    return true;
}

/// The time to live, after the numbers were found right.
private bool until(ref Asked a, ref ByteBuffer o)
{
    long v;
    if (a.time !is null)
    {
        if (!canonicalInt(a.time, v))
            return no(o, "ERR value is not an integer or out of range");
        if (v <= 0 || !resolveExpireMs(v, a.sec, a.rel, a.absMs))
            return no(o, "ERR invalid expire time in 'increx' command");
    }
    else if (a.enx)
        return no(o, "ERR ENX flag requires an expiration");
    return true;
}

private struct Whole
{
nothrow @nogc:
    alias T = long;
    enum min = long.min, max = long.max;
    static bool parse(scope const(char)[] s, out long v) { return canonicalInt(s, v); }
    static bool of(RObj* obj, out long v)
    {
        char[24] b = void;
        return obj.str.asInt(v) || canonicalInt(obj.str.bytes(b), v);
    }
    enum KIND = "an integer or out of range", EVENT = "incrby";
}

private struct Broken
{
nothrow @nogc:
    alias T = real;
    enum min = -real.max, max = real.max;
    static bool parse(scope const(char)[] s, out real v) { return parseReal(s, v) && v == v; }
    static bool of(RObj* obj, out real v)
    {
        char[24] b = void;
        return parse(obj.str.bytes(b), v);
    }
    enum KIND = "a valid float", EVENT = "incrbyfloat";
}

void increx(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o)
{
    if (args.length == 0)
        return repError(o, "ERR wrong number of arguments for 'increx' command");
    Asked a;
    if (!words(args[1 .. $], a, o))
        gWriteNoOp = true;
    else if (a.real_)
        run!Broken(ks, args[0].str, a, o);
    else
        run!Whole(ks, args[0].str, a, o);
}

private void run(K)(ref Keyspace ks, scope const(char)[] key, ref Asked a, ref ByteBuffer o)
{
    enum whole = is(K == Whole);
    K.T low = K.min, high = K.max;
    static if (whole)
        immutable by = a.byWhole;
    else
        immutable by = a.byReal;
    gWriteNoOp = true; // (until it is not)
    if (a.low !is null && !K.parse(a.low, low))
        return repError(o, "ERR LBOUND is not " ~ K.KIND);
    if (a.high !is null && !K.parse(a.high, high))
        return repError(o, "ERR UBOUND is not " ~ K.KIND);
    if (low > high)
        return repError(o, "ERR LBOUND can't be greater than UBOUND");
    if (!until(a, o))
        return;
    bool wrong;
    auto obj = ks.lookupTyped(key, ObjType.str, wrong);
    if (wrong)
        return repError(o, "WRONGTYPE Operation against a key holding the wrong kind of value");
    K.T cur = 0;
    if (obj !is null && !K.of(obj, cur))
        return repError(o, "ERR value is not " ~ K.KIND);

    K.T now, moved;
    bool ovf;
    static if (whole)
        now = adds(cur, by, ovf);
    else
    {
        now = cur + by;
        if (low < K.min)
            low = K.min;
        if (high > K.max)
            high = K.max;
    }
    if (ovf || now < low || now > high)
    {
        if (!a.saturate)
        {
            repArrayHeader(o, 2);
            say(o, cur);
            return say(o, cast(K.T) 0);
        }
        now = (ovf ? by > 0 : now > high) ? high : low;
    }
    static if (whole)
    {
        ovf = false;
        moved = subs(now, cur, ovf);
        if (ovf)
            return repError(o, "ERR applied increment would overflow");
    }
    else
        moved = now - cur;
    repArrayHeader(o, 2);
    say(o, now);
    say(o, moved);

    // a time that is over: the key goes, or does not come to be
    if (a.absMs != 0 && a.absMs <= cast(long) detNow() && !gImportMode && !tLogLoads && !(a.enx && obj !is null && obj.expireAtMs != 0))
    {
        if (obj is null)
            return;
        gWriteNoOp = false;
        ks.del(key);
        gExpiredKeys++;
        notifyKeyspaceEvent(NClass.generic, "del", key);
        propagationOverride.clear();
        repArrayHeader(propagationOverride, 2);
        repBulk(propagationOverride, "DEL");
        return repBulk(propagationOverride, key);
    }
    gWriteNoOp = false;
    static if (whole)
    {
        if (obj !is null)
            obj.str.assignInt(now);
        else
            ks.setInt(key, now);
        char[24] text = void;
        const(char)[] res;
    }
    else
    {
        RealText text = void;
        auto res = fmtReal(text, now);
        if (obj !is null)
            obj.str.assign(res);
        else
            ks.setStr(key, res);
    }
    notifyKeyspaceEvent(NClass.str, K.EVENT, key);
    if (obj is null)
        obj = ks.lookup(key);
    immutable had = obj.expireAtMs, want = a.persist ? 0 : a.absMs != 0 && !(a.enx && had != 0) ? cast(ulong) a.absMs : had;
    if (want != had)
    {
        ks.retimeExpire(key, had, want);
        obj.expireAtMs = want;
    }
    if (a.persist ? had != 0 : a.absMs != 0 && !(a.enx && had != 0))
        notifyKeyspaceEvent(NClass.generic, a.persist ? "persist" : "expire", key);
    static if (whole)
    {
        if (a.absMs == 0)
            return; // (the command itself gives the same anywhere)
        res = fmtLong(now, text[]);
    }
    propagateSet(key, res, want);
}

private void say(ref ByteBuffer o, long v)
{
    repInt(o, v);
}

private void say(ref ByteBuffer o, real v)
{
    RealText b = void;
    auto s = fmtReal(b, v);
    if (gRespProto < 3)
        return repBulk(o, s);
    o.appendByte(',');
    o.append(s);
    o.append("\r\n");
}
