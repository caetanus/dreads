module dreads.streamops;

// Stream tail commands: XREVRANGE, XSETID, XINFO, and consumer groups
// (XGROUP, XREADGROUP, XACK, XPENDING, XCLAIM, XAUTOCLAIM).

import core.stdc.stdio : snprintf;

import dreads.commands : appendSanitized;
import dreads.commands : gWriteNoOp, eqICKeyword, parseLong, parseUlong;
import dreads.mem : Arena, ByteBuffer;
import dreads.notify : notifyKeyspaceEvent, NClass;
import dreads.obj : Keyspace, ObjType, RObj;
import dreads.resp;
import dreads.det : nowMs = now; // (the time of the log entry, in raft)
import dreads.stream : ConsumerInfo, FieldPair, Group, PelEntry, Refs, Stream, StreamID;

private void repGroupLag(ref ByteBuffer o, ref const Stream st, ref const Group g) @nogc nothrow
{
    long lag;
    if (st.lagOf(g.lastDelivered, g.entriesRead, lag))
        repInt(o, lag);
    else
        repNullBulk(o);
}

private void repWrongTypeS(ref ByteBuffer o) @nogc nothrow
{
    repError(o, "WRONGTYPE Operation against a key holding the wrong kind of value");
}

public void repStreamId(ref ByteBuffer o, StreamID id) @nogc nothrow
{
    char[41] b = void; // 20 digits each
    size_t i = b.length;
    void put(ulong v) @nogc nothrow
    {
        do
        {
            b.ptr[--i] = cast(char)('0' + v % 10);
            v /= 10;
        }
        while (v);
    }

    put(id.seq);
    b.ptr[--i] = '-';
    put(id.ms);
    repBulk(o, b[i .. $]);
}

unittest
{
    ByteBuffer o;
    repStreamId(o, StreamID(0, 0));
    repStreamId(o, StreamID(1_798_664_400_123, 10));
    repStreamId(o, StreamID(ulong.max, ulong.max));
    assert(cast(const(char)[]) o.data == "$3\r\n0-0\r\n$16\r\n1798664400123-10\r\n$41\r\n18446744073709551615-18446744073709551615\r\n");
}

/// XCLAIM key group consumer 0 <n ids>... : the ids follow, then repClaimEnd. Puts them
/// in the pending list as they were, whatever is there and at whatever time it runs.
public void repClaim(ref ByteBuffer o, scope const(char)[] key, scope const(char)[] group,
        scope const(char)[] consumer, size_t n) @nogc nothrow
{
    repArrayHeader(o, 5 + n + 6);
    repBulk(o, "XCLAIM");
    repBulk(o, key);
    repBulk(o, group);
    repBulk(o, consumer);
    repBulk(o, "0");
}

public void repClaimEnd(ref ByteBuffer o, ulong timeMs, ulong count) @nogc nothrow
{
    repBulk(o, "TIME");
    repNumber(o, timeMs);
    repBulk(o, "RETRYCOUNT");
    repNumber(o, count);
    repBulk(o, "FORCE");
    repBulk(o, "JUSTID");
}

/// Gives entries back, as they are: their `n` ids go between this and repNackEnd.
public void repNack(ref ByteBuffer o, scope const(char)[] key, scope const(char)[] group, size_t n) @nogc nothrow
{
    repArrayHeader(o, 6 + n + 3);
    repBulk(o, "XNACK");
    repBulk(o, key);
    repBulk(o, group);
    repBulk(o, "FAIL");
    repBulk(o, "IDS");
    repNumber(o, n);
}

public void repNackEnd(ref ByteBuffer o, ulong count) @nogc nothrow
{
    repBulk(o, "RETRYCOUNT");
    repNumber(o, count);
    repBulk(o, "FORCE");
}

public void repNumber(ref ByteBuffer o, long n) @nogc nothrow
{
    if (n >= 0)
        return repBulkNum(o, n);
    char[24] b = void;
    repBulk(o, b[0 .. snprintf(b.ptr, b.length, "%lld", n)]);
}

public void repGroupCreate(ref ByteBuffer o, scope const(char)[] key, scope const(char)[] group,
        StreamID at, long entriesRead, bool mkstream) @nogc nothrow
{
    repArrayHeader(o, 5 + (entriesRead >= 0 ? 2 : 0) + (mkstream ? 1 : 0));
    repBulk(o, "XGROUP");
    repBulk(o, "CREATE");
    repBulk(o, key);
    repBulk(o, group);
    repStreamId(o, at);
    if (mkstream)
        repBulk(o, "MKSTREAM");
    if (entriesRead >= 0)
    {
        repBulk(o, "ENTRIESREAD");
        repNumber(o, entriesRead);
    }
}

public void repGroupConsumer(ref ByteBuffer o, scope const(char)[] key, scope const(char)[] group,
        scope const(char)[] consumer, ulong seen = 0, ulong active = 0) @nogc nothrow
{
    repArrayHeader(o, seen ? 9 : 5);
    repBulk(o, "XGROUP");
    repBulk(o, "CREATECONSUMER");
    repBulk(o, key);
    repBulk(o, group);
    repBulk(o, consumer);
    if (seen)
    {
        repBulk(o, "SEENTIME");
        repNumber(o, seen);
        repBulk(o, "ACTIVETIME");
        repNumber(o, active);
    }
}

/// What ends the commands that rebuild a stream: its counters. `bare` is one with neither
/// entries nor groups, which has to be made first.
public void repStreamEnd(ref ByteBuffer o, scope const(char)[] key, bool bare, StreamID last,
        ulong added, StreamID maxDeleted) @nogc nothrow
{
    if (bare)
    {
        repGroupCreate(o, key, "g", StreamID(0, 0), -1, true);
        repArrayHeader(o, 4);
        repBulk(o, "XGROUP");
        repBulk(o, "DESTROY");
        repBulk(o, key);
        repBulk(o, "g");
    }
    repArrayHeader(o, 7);
    repBulk(o, "XSETID");
    repBulk(o, key);
    repStreamId(o, last);
    repBulk(o, "ENTRIESADDED");
    repNumber(o, added);
    repBulk(o, "MAXDELETEDID");
    repStreamId(o, maxDeleted);
}

/// Entries deleted from the stream and still pending in a group. XCLAIM takes only what the
/// stream has: they are added in their place among the others, claimed, and deleted again.
public struct Ghosts
{
    import emplace.vector : Vector;

    Vector!StreamID pending; // of every group; in order after sort()
    StreamID firstEntry; // the first that did go out
    private Vector!StreamID gone; // the ones that were not among the entries
    private size_t at;

    void sort() @nogc nothrow @trusted
    {
        import std.algorithm.sorting : sort;

        cast(void) sort(pending[]);
    }

    /// Before the entry `id` goes out.
    void before(ref ByteBuffer o, scope const(char)[] key, StreamID id) @nogc nothrow
    {
        if (firstEntry == StreamID(0, 0))
            firstEntry = id;
        for (; at < pending.length && pending[at] <= id; at++)
        {
            if (pending[at] == id || gone.length && gone[gone.length - 1] == pending[at])
                continue;
            gone.put(pending[at]);
            repArrayHeader(o, 5);
            repBulk(o, "XADD");
            repBulk(o, key);
            repStreamId(o, pending[at]);
            repBulk(o, "f");
            repBulk(o, "v");
        }
    }

    /// After the last entry; says whether there were any.
    bool rest(ref ByteBuffer o, scope const(char)[] key) @nogc nothrow
    {
        before(o, key, StreamID.maxId);
        return gone.length != 0;
    }

    /// Once they are claimed.
    void remove(ref ByteBuffer o, scope const(char)[] key) @nogc nothrow
    {
        for (size_t i = 0; i < gone.length;)
        {
            immutable n = gone.length - i > 128 ? 128 : gone.length - i;
            repArrayHeader(o, 2 + n);
            repBulk(o, "XDEL");
            repBulk(o, key);
            foreach (_; 0 .. n)
                repStreamId(o, gone[i++]);
        }
    }
}

/// The commands that rebuild a stream: entries, groups, what is pending and the consumers
/// (last, since a claim marks them seen now).
public void streamDumpCmds(ref ByteBuffer o, scope const(char)[] key, ref Stream st) @nogc nothrow
{
    Ghosts ghosts;
    size_t ngroups;
    foreach (gi; 0 .. st.groups.capacity)
        if (st.groups.slotLive(gi))
        {
            ngroups++;
            foreach (ref pe; st.groups.valAt(gi).pending)
                ghosts.pending.put(pe.id);
        }
    if (ngroups > 1)
        ghosts.sort();
    st.walkRange(StreamID.minId, StreamID.maxId, 0, (id, pairs) {
        ghosts.before(o, key, id);
        repArrayHeader(o, 3 + pairs.length * 2);
        repBulk(o, "XADD");
        repBulk(o, key);
        repStreamId(o, id);
        foreach (ref p; pairs)
        {
            repBulk(o, p.field);
            repBulk(o, p.value);
        }
        return 0;
    });
    bool make = !ghosts.rest(o, key) && st.length == 0;
    foreach (gi; 0 .. st.groups.capacity)
    {
        if (!st.groups.slotLive(gi))
            continue;
        auto g = st.groups.valAt(gi);
        auto gname = st.groups.keyAt(gi);
        repGroupCreate(o, key, gname, g.lastDelivered, g.entriesRead, make);
        make = false;
        auto left = g.pending;
        while (left.length)
        {
            if (left[0].nobodys)
            {
                left = left[1 .. $];
                continue;
            }
            // together, the ones delivered together
            size_t n = 1;
            while (n < left.length && n < 128 && left[n].of(left[0].consumer)
                    && left[n].deliveryTimeMs == left[0].deliveryTimeMs
                    && left[n].deliveryCount == left[0].deliveryCount)
                n++;
            repClaim(o, key, gname, left[0].consumer, n);
            foreach (ref pe; left[0 .. n])
                repStreamId(o, pe.id);
            repClaimEnd(o, left[0].deliveryTimeMs, left[0].deliveryCount);
            left = left[n .. $];
        }
        dumpGivenBack(o, key, gname, *g);
        foreach (ci; 0 .. g.consumers.capacity)
            if (g.consumers.slotLive(ci))
                repGroupConsumer(o, key, gname, g.consumers.keyAt(ci),
                        g.consumers.valAt(ci).seenTime, g.consumers.valAt(ci).activeTime);
    }
    ghosts.remove(o, key);
    repStreamEnd(o, key, make, st.lastId,
            st.entriesAdded > st.length ? st.entriesAdded : st.length, st.maxDeletedId);
    if (st.idmp !is null)
    {
        import dreads.idmpops : dumpIdmp;

        dumpIdmp(o, key, *st.idmp);
    }
}

/// Those that are nobody's, in their line.
private void dumpGivenBack(ref ByteBuffer o, scope const(char)[] key, scope const(char)[] gname, ref Group g) @nogc nothrow @trusted
{
    import emplace.vector : Vector;
    import std.algorithm.sorting : sort;

    Vector!PelEntry line;
    foreach (ref pe; g.pending)
        if (pe.nobodys)
            line.put(PelEntry(pe.id, null, pe.deliveryTimeMs, pe.deliveryCount));
    if (line.length == 0)
        return;
    cast(void) sort!((ref a, ref b) => a.deliveryTimeMs < b.deliveryTimeMs)(line[]);
    for (size_t at = 0, n; at < line.length; at += n)
    {
        n = 1;
        while (at + n < line.length && n < 128 && line[at + n].deliveryCount == line[at].deliveryCount)
            n++;
        repNack(o, key, gname, n);
        foreach (i; at .. at + n)
            repStreamId(o, line[i].id);
        repNackEnd(o, line[at].deliveryCount);
    }
}

/// XNACK key group SILENT|FAIL|FATAL IDS n id [id ...] [RETRYCOUNT count] [FORCE]
///
/// Who has them pending gives entries back: they are nobody's, and the first that XREADGROUP CLAIM delivers.
/// SILENT: the delivery does not count; FATAL: it counts as if there had been too many.
public void xnack(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    enum BAD_ID = "ERR Invalid stream ID specified as stream command argument";
    if (args.length < 6)
    {
        repError(o, "ERR wrong number of arguments for 'xnack' command");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.stream, wrong);
    if (wrong)
    {
        repWrongTypeS(o);
        return;
    }
    auto g = obj is null ? null : obj.stream.groups.get(args[1].str);
    if (g is null)
    {
        repNoKeyGroup(o, args[0].str, args[1].str);
        return;
    }
    immutable silent = eqICKeyword(args[2].str, "SILENT"), fatal = eqICKeyword(args[2].str, "FATAL");
    if (!silent && !fatal && !eqICKeyword(args[2].str, "FAIL"))
    {
        repError(o, "ERR mode must be SILENT, FAIL, or FATAL");
        return;
    }
    static void unknown(ref ByteBuffer o, scope const(char)[] word)
    {
        import dreads.commands : appendSanitized;

        o.append("-ERR Unrecognized XNACK option '");
        appendSanitized(o, word);
        o.append("'\r\n");
    }

    if (!eqICKeyword(args[3].str, "IDS"))
        return unknown(o, args[3].str);
    long n, retry = -1;
    if (!parseLong(args[4].str, n) || n < 1 || n > int.max)
    {
        repError(o, "ERR numids must be a positive integer");
        return;
    }
    if (n > args.length - 5)
    {
        repError(o, "ERR number of IDs doesn't match numids");
        return;
    }
    auto ids = args[5 .. 5 + cast(size_t) n], rest = args[5 + cast(size_t) n .. $];
    bool force;
    for (size_t i = 0; i < rest.length; i++)
    {
        if (eqICKeyword(rest[i].str, "FORCE"))
            force = true;
        else if (eqICKeyword(rest[i].str, "RETRYCOUNT") && i + 1 < rest.length)
        {
            if (!parseLong(rest[++i].str, retry))
            {
                repError(o, "ERR value is not an integer or out of range");
                return;
            }
            if (retry < 0)
            {
                repError(o, "ERR Invalid RETRYCOUNT value, must be >= 0");
                return;
            }
        }
        else
            return unknown(o, rest[i].str);
    }
    StreamID id;
    foreach (ref a; ids)
        if (!parseId(a.str, 0, id))
        {
            repError(o, BAD_ID);
            return;
        }
    long done = 0;
    foreach (ref a; ids)
    {
        cast(void) parseId(a.str, 0, id);
        immutable at = g.pelFind(id);
        if (at < 0 && (!force || obj.stream.getEntry(id, (pairs) => 0) < 0))
            continue;
        immutable was = at < 0 ? 0 : g.pending[at].deliveryCount;
        g.giveBack(id, retry >= 0 ? retry : fatal ? long.max : silent && was ? was - 1 : was);
        done++;
    }
    repInt(o, done);
}

/// What a claim did, for the log: run again it would find other times.
private struct ClaimLog
{
    const(char)[] key, group, consumer;
    private ByteBuffer ids; // of the ones not written yet, which have the same count
    private size_t n;
    private ulong time, count;

    @disable this(this);

    private static ref ByteBuffer log() @nogc nothrow
    {
        import dreads.commands : propagationOverride;

        return propagationOverride;
    }

    void start(bool madeConsumer) @nogc nothrow
    {
        log().clear();
        if (madeConsumer)
            repGroupConsumer(log(), key, group, consumer);
    }

    void claimed(StreamID id, ulong timeMs, ulong cnt) @nogc nothrow
    {
        if (n && (cnt != count || n == 128))
            flush();
        time = timeMs;
        count = cnt;
        n++;
        repStreamId(ids, id);
    }

    void evicted(StreamID id) @nogc nothrow
    {
        repArrayHeader(log(), 4);
        repBulk(log(), "XACK");
        repBulk(log(), key);
        repBulk(log(), group);
        repStreamId(log(), id);
    }

    void cursor(StreamID id, long entriesRead) @nogc nothrow
    {
        repArrayHeader(log(), 7);
        repBulk(log(), "XGROUP");
        repBulk(log(), "SETID");
        repBulk(log(), key);
        repBulk(log(), group);
        repStreamId(log(), id);
        repBulk(log(), "ENTRIESREAD");
        repNumber(log(), entriesRead);
    }

    private void flush() @nogc nothrow
    {
        repClaim(log(), key, group, consumer, n);
        log().append(ids.data);
        repClaimEnd(log(), time, count);
        ids.clear();
        n = 0;
    }

    void end() @nogc nothrow
    {
        import dreads.commands : gWriteNoOp;

        if (n)
            flush();
        gWriteNoOp = log().empty;
    }
}

private void repEntry(ref ByteBuffer o, StreamID id, const(FieldPair)[] pairs, size_t parts = 2) @nogc nothrow
{
    repArrayHeader(o, parts); // (the caller adds those after the fields)
    repStreamId(o, id);
    repArrayHeader(o, pairs.length * 2);
    foreach (ref p; pairs)
    {
        repBulk(o, p.field);
        repBulk(o, p.value);
    }
}

/// "ms" / "ms-seq" / "-" / "+" / "$" is handled by callers where relevant.
public bool parseId(scope const(char)[] s, ulong seqDefault, out StreamID id) @nogc nothrow
{
    size_t dash = size_t.max;
    foreach (i, c; s)
    {
        if (c == '-' && i > 0)
        {
            dash = i;
            break;
        }
    }
    ulong ms, seq;
    if (dash == size_t.max)
    {
        if (!parseUlong(s, ms))
            return false;
        id = StreamID(ms, seqDefault);
        return true;
    }
    if (!parseUlong(s[0 .. dash], ms))
        return false;
    if (!parseUlong(s[dash + 1 .. $], seq))
        return false;
    id = StreamID(ms, seq);
    return true;
}

private bool parseRangeId(scope const(char)[] s, bool isStart, out StreamID id) @nogc nothrow
{
    if (s == "-")
    {
        id = StreamID.minId;
        return true;
    }
    if (s == "+")
    {
        id = StreamID.maxId;
        return true;
    }
    return parseId(s, isStart ? 0 : ulong.max, id);
}

/// Smallest id strictly greater than x (saturating at max) — for an exclusive
/// start bound `(A`.
private StreamID incrId(StreamID x) @nogc nothrow
{
    if (x.seq != ulong.max)
        return StreamID(x.ms, x.seq + 1);
    if (x.ms != ulong.max)
        return StreamID(x.ms + 1, 0);
    return StreamID(ulong.max, ulong.max); // already the maximum
}

/// Largest id strictly less than x (saturating at min) — for an exclusive end
/// bound `(B`.
private StreamID decrId(StreamID x) @nogc nothrow
{
    if (x.seq != 0)
        return StreamID(x.ms, x.seq - 1);
    if (x.ms != 0)
        return StreamID(x.ms - 1, ulong.max);
    return StreamID(0, 0); // already the minimum
}

/// Resolve a group-cursor id (XGROUP CREATE/SETID): `$` = the stream's last id,
/// `-` = 0-0 (rewind to the start), `+` = the maximum, else an explicit id.
private bool parseGroupCursor(scope const(char)[] s, StreamID lastId, out StreamID id) @nogc nothrow
{
    if (s == "$")
    {
        id = lastId;
        return true;
    }
    if (s == "-")
    {
        id = StreamID.minId;
        return true;
    }
    if (s == "+")
    {
        id = StreamID.maxId;
        return true;
    }
    return parseId(s, 0, id);
}

/// parseRangeId plus the exclusive `(id` form: `(A` on a start bound becomes the
/// smallest id > A; `(B` on an end bound becomes the largest id < B. Used by
/// XRANGE/XREVRANGE and XPENDING.
private bool parseRangeIdExcl(scope const(char)[] s, bool isStart, out StreamID id) @nogc nothrow
{
    if (s.length > 0 && s[0] == '(')
    {
        auto inner = s[1 .. $];
        if (inner == "-" || inner == "+") // the specials can't be made exclusive
            return false;
        StreamID base;
        if (!parseId(inner, isStart ? 0 : ulong.max, base))
            return false;
        if (isStart && base == StreamID(ulong.max, ulong.max))
            return false; // nothing above the maximum id
        if (!isStart && base == StreamID(0, 0))
            return false; // nothing below 0-0
        id = isStart ? incrId(base) : decrId(base);
        return true;
    }
    return parseRangeId(s, isStart, id);
}

/// XRANGE key start end [COUNT n] | XREVRANGE key end start [COUNT n]
public void xrange(ref Keyspace ks, const(RVal)[] args, bool newestFirst, ref ByteBuffer o) @nogc nothrow
{
    StreamID start, end;
    foreach (i; 0 .. 2)
    {
        immutable isStart = (i == 0) != newestFirst;
        auto w = args[1 + i].str;
        if (parseRangeIdExcl(w, isStart, isStart ? start : end))
            continue;
        StreamID all; // "(" and the last or the first there may be
        immutable none = w.length > 1 && w[0] == '(' && parseId(w[1 .. $], isStart ? 0 : ulong.max, all);
        return repError(o, !none ? "ERR Invalid stream ID specified as stream command argument"
                : isStart ? "ERR invalid start ID for the interval" : "ERR invalid end ID for the interval");
    }
    long count = long.max;
    for (size_t i = 3; i < args.length; i += 2)
    {
        if (i + 1 == args.length || !eqICKeyword(args[i].str, "COUNT"))
            return repError(o, "ERR syntax error");
        if (!parseLong(args[i + 1].str, count))
            return repError(o, "ERR value is not an integer or out of range");
    }
    bool wrong;
    auto obj = ks.lookTyped(args[0].str, ObjType.stream, wrong);
    if (wrong)
        return repWrongTypeS(o);
    if (obj is null)
        return repArrayHeader(o, 0);
    if (count <= 0)
        return repNullArray(o);
    auto all = obj.stream.entriesIn(start, end);
    immutable n = count < all.length ? cast(size_t) count : all.length;
    repArrayHeader(o, n);
    if (newestFirst)
        foreach_reverse (ref e; all[$ - n .. $])
            repEntry(o, e.id, e.pairs[0 .. e.npairs]);
    else
        foreach (ref e; all[0 .. n])
            repEntry(o, e.id, e.pairs[0 .. e.npairs]);
}

/// XSETID key id [ENTRIESADDED entries-added MAXDELETEDID max-deleted-id]
public void xsetid(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    if (args.length < 2)
    {
        repError(o, "ERR wrong number of arguments for 'xsetid' command");
        return;
    }
    StreamID id;
    if (!parseId(args[1].str, 0, id))
    {
        repError(o, "ERR Invalid stream ID specified as stream command argument");
        return;
    }
    long entriesAdded;
    bool hasAdded, hasMaxDel;
    StreamID maxDel;
    for (size_t i = 2; i < args.length; i += 2)
    {
        immutable ofAdded = eqICKeyword(args[i].str, "ENTRIESADDED");
        if (!ofAdded && !eqICKeyword(args[i].str, "MAXDELETEDID") || i + 1 == args.length)
        {
            repError(o, "ERR syntax error");
            return;
        }
        if (!ofAdded)
        {
            hasMaxDel = true;
            if (parseId(args[i + 1].str, 0, maxDel))
                continue;
            repError(o, "ERR Invalid stream ID specified as stream command argument");
            return;
        }
        hasAdded = parseLong(args[i + 1].str, entriesAdded);
        if (hasAdded && entriesAdded >= 0)
            continue;
        repError(o, hasAdded ? "ERR entries_added must be positive" : "ERR value is not an integer or out of range");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.stream, wrong);
    if (wrong)
    {
        repWrongTypeS(o);
        return;
    }
    if (obj is null)
    {
        repError(o, "ERR no such key");
        return;
    }
    // the new last-id must not be below the current top entry
    immutable bad = obj.stream.getLast((eid, pairs) => eid > id ? 1 : 0) == 1;
    if (bad)
    {
        repError(o,
                "ERR The ID specified in XSETID is smaller than the target stream top item");
        return;
    }
    // ...nor below a tombstone: the existing max-deleted (2-arg form) or the new
    // one being set (opts form must satisfy max-deleted <= last-id)
    immutable effMaxDel = hasMaxDel ? maxDel : obj.stream.maxDeletedId;
    if (id < effMaxDel)
    {
        repError(o, "ERR The ID specified in XSETID is smaller than the provided"
                ~ " max_deleted_entry_id");
        return;
    }
    if (hasAdded && entriesAdded < cast(long) obj.stream.length)
    {
        repError(o, "ERR The entries_added specified in XSETID is smaller than "
                ~ "the target stream length");
        return;
    }
    if (hasAdded)
        obj.stream.entriesAdded = cast(ulong) entriesAdded;
    if (hasMaxDel)
        obj.stream.maxDeletedId = maxDel;
    obj.stream.lastId = id;
    notifyKeyspaceEvent(NClass.stream, "xsetid", args[0].str);
    repSimple(o, "OK");
}

/// Of XINFO: what XADD IDMP remembers.
private void repRemembered(ref ByteBuffer o, ref Stream st) @nogc nothrow
{
    import dreads.idmpops : defaults;

    uint seconds, most;
    size_t ids, producers;
    if (st.idmp is null)
        defaults(seconds, most);
    else
    {
        seconds = st.idmp.seconds;
        most = st.idmp.most;
        st.idmp.count(nowMs(), ids, producers);
    }
    repBulk(o, "idmp-duration");
    repInt(o, seconds);
    repBulk(o, "idmp-maxsize");
    repInt(o, most);
    repBulk(o, "pids-tracked");
    repInt(o, cast(long) producers);
    repBulk(o, "iids-tracked");
    repInt(o, cast(long) ids);
    repBulk(o, "iids-added");
    repInt(o, st.idmp is null ? 0 : cast(long) st.idmp.added);
    repBulk(o, "iids-duplicates");
    repInt(o, st.idmp is null ? 0 : cast(long) st.idmp.duplicates);
}

/// XINFO STREAM key | XINFO GROUPS key
public void xinfo(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length >= 1 && eqICKeyword(args[0].str, "HELP"))
    {
        if (args.length > 1) // HELP takes no arguments
        {
            repError(o, "ERR wrong number of arguments for 'xinfo|help' command");
            return;
        }
        repArrayHeader(o, 1);
        repBulk(o, "XINFO <subcommand> [<arg> [value] [opt] ...]. Subcommands are:");
        return;
    }
    if (args.length < 2)
    {
        repError(o, "ERR syntax error");
        return;
    }
    bool wrong;
    auto obj = ks.lookTyped(args[1].str, ObjType.stream, wrong);
    if (wrong)
    {
        repWrongTypeS(o);
        return;
    }
    if (obj is null)
    {
        repError(o, "ERR no such key");
        return;
    }
    if (eqICKeyword(args[0].str, "STREAM"))
    {
        // XINFO STREAM key [FULL [COUNT n]]
        immutable full = args.length >= 3 && eqICKeyword(args[2].str, "FULL");
        if (!full && args.length != 2)
        {
            repError(o, "ERR syntax error");
            return;
        }
        // rax metrics: we don't use a radix tree, so report the analogous
        // macro-node count (~stream-node-max-entries per node) so introspection
        // and fuzz loops that watch radix-tree-keys behave.
        immutable len = obj.stream.length;
        immutable long rtKeys = len == 0 ? 0 : cast(long)((len + 99) / 100);
        immutable long rtNodes = rtKeys + 1;
        if (full)
        {
            long count = 10; // default; 0 = all
            if (args.length >= 5 && eqICKeyword(args[3].str, "COUNT"))
                parseLong(args[4].str, count);
            repMapHeader(o, 15);
            repBulk(o, "length");
            repInt(o, cast(long) len);
            repBulk(o, "radix-tree-keys");
            repInt(o, rtKeys);
            repBulk(o, "radix-tree-nodes");
            repInt(o, rtNodes);
            repBulk(o, "last-generated-id");
            repStreamId(o, obj.stream.lastId);
            repBulk(o, "max-deleted-entry-id");
            repStreamId(o, obj.stream.maxDeletedId);
            repBulk(o, "entries-added");
            repInt(o, cast(long) obj.stream.entriesAdded);
            repBulk(o, "recorded-first-entry-id");
            repStreamId(o, obj.stream.recordedFirstId);
            repRemembered(o, obj.stream);
            repBulk(o, "entries");
            size_t ne = 0;
            immutable lim = count <= 0 ? 0 : cast(size_t) count;
            obj.stream.walkRange(StreamID.minId, StreamID.maxId, lim, (id, pairs) {
                ne++;
                return 0;
            });
            repArrayHeader(o, ne);
            obj.stream.walkRange(StreamID.minId, StreamID.maxId, lim, (id, pairs) {
                repEntry(o, id, pairs);
                return 0;
            });
            repBulk(o, "groups");
            repArrayHeader(o, obj.stream.groups.length);
            foreach (i; sortSlotsInto(obj.stream.groups, arena.allocArray!size_t(obj.stream.groups.length)))
            {
                auto g = obj.stream.groups.valAt(i);
                repMapHeader(o, 8);
                repBulk(o, "name");
                repBulk(o, obj.stream.groups.keyAt(i));
                repBulk(o, "last-delivered-id");
                repStreamId(o, g.lastDelivered);
                repBulk(o, "entries-read");
                if (g.entriesRead < 0)
                    repNullBulk(o);
                else
                    repInt(o, g.entriesRead);
                repBulk(o, "lag");
                repGroupLag(o, obj.stream, *g);
                repBulk(o, "pel-count");
                repInt(o, cast(long) g.pending.length);
                repBulk(o, "nacked-count");
                size_t nobodys;
                foreach (ref pe; g.pending)
                    nobodys += pe.nobodys;
                repInt(o, cast(long) nobodys);
                // the group PEL: [id, consumer, delivery-time, delivery-count] per entry
                repBulk(o, "pending");
                immutable most = lim && lim < g.pending.length ? lim : g.pending.length;
                repArrayHeader(o, most);
                foreach (ref pe; g.pending[0 .. most])
                {
                    repArrayHeader(o, 4);
                    repStreamId(o, pe.id);
                    repBulk(o, pe.consumer);
                    repInt(o, pe.nobodys ? 0 : cast(long) pe.deliveryTimeMs);
                    repInt(o, cast(long) pe.deliveryCount);
                }
                // per-consumer detail (name-sorted), each with its PEL slice
                repBulk(o, "consumers");
                g.countPending();
                auto order = sortedConsumers(*g, arena);
                repArrayHeader(o, order.length);
                foreach (ci; order)
                {
                    auto cn = g.consumers.keyAt(ci);
                    auto info = g.consumers.valAt(ci);
                    size_t cpel = cast(size_t) info.pending;
                    repMapHeader(o, 5);
                    repBulk(o, "name");
                    repBulk(o, cn);
                    repBulk(o, "seen-time");
                    repInt(o, cast(long) info.seenTime);
                    repBulk(o, "active-time");
                    repInt(o, info.activeTime == 0 ? -1 : cast(long) info.activeTime);
                    repBulk(o, "pel-count");
                    repInt(o, cast(long) cpel);
                    repBulk(o, "pending");
                    auto left = lim && lim < cpel ? lim : cpel;
                    repArrayHeader(o, left);
                    foreach (ref pe; g.pending)
                    {
                        if (left == 0)
                            break;
                        if (!pe.of(cn))
                            continue;
                        left--;
                        repArrayHeader(o, 3);
                        repStreamId(o, pe.id);
                        repInt(o, cast(long) pe.deliveryTimeMs);
                        repInt(o, cast(long) pe.deliveryCount);
                    }
                }
            }
            return;
        }
        repMapHeader(o, 16);
        repBulk(o, "length");
        repInt(o, cast(long) len);
        repBulk(o, "radix-tree-keys");
        repInt(o, rtKeys);
        repBulk(o, "radix-tree-nodes");
        repInt(o, rtNodes);
        repBulk(o, "last-generated-id");
        repStreamId(o, obj.stream.lastId);
        repBulk(o, "max-deleted-entry-id");
        repStreamId(o, obj.stream.maxDeletedId);
        repBulk(o, "entries-added");
        repInt(o, cast(long) obj.stream.entriesAdded);
        repBulk(o, "recorded-first-entry-id");
        repStreamId(o, obj.stream.recordedFirstId);
        repRemembered(o, obj.stream);
        repBulk(o, "groups");
        repInt(o, cast(long) obj.stream.groups.length);
        repBulk(o, "first-entry");
        bool emittedFirst = false;
        obj.stream.walkRange(StreamID.minId, StreamID.maxId, 1, (id, pairs) {
            repEntry(o, id, pairs);
            emittedFirst = true;
            return 0;
        });
        if (!emittedFirst)
            repNullBulk(o);
        repBulk(o, "last-entry");
        if (obj.stream.getLast((id, pairs) { repEntry(o, id, pairs); return 0; }) < 0)
            repNullBulk(o);
        return;
    }
    if (eqICKeyword(args[0].str, "GROUPS"))
    {
        repArrayHeader(o, obj.stream.groups.length);
        foreach (i; sortSlotsInto(obj.stream.groups, arena.allocArray!size_t(obj.stream.groups.length)))
        {
            auto g = obj.stream.groups.valAt(i);
            repMapHeader(o, 6);
            repBulk(o, "name");
            repBulk(o, obj.stream.groups.keyAt(i));
            repBulk(o, "consumers");
            repInt(o, cast(long) g.consumers.length);
            repBulk(o, "pending");
            repInt(o, cast(long) g.pending.length);
            repBulk(o, "last-delivered-id");
            repStreamId(o, g.lastDelivered);
            repBulk(o, "entries-read");
            if (g.entriesRead < 0)
                repNullBulk(o); // unknown (never set via ENTRIESREAD)
            else
                repInt(o, g.entriesRead);
            repBulk(o, "lag");
            repGroupLag(o, obj.stream, *g);
        }
        return;
    }
    if (eqICKeyword(args[0].str, "CONSUMERS"))
    {
        // XINFO CONSUMERS key group — consumers sorted by name (Redis rax order)
        if (args.length != 3)
        {
            repError(o, "ERR syntax error");
            return;
        }
        auto g = obj.stream.groups.get(args[2].str);
        if (g is null)
        {
            repNoGroup(o, args[2].str, args[1].str);
            return;
        }
        auto order = sortedConsumers(*g, arena);
        immutable now = nowMs();
        g.countPending();
        repArrayHeader(o, order.length);
        foreach (ci; order)
        {
            auto cn = g.consumers.keyAt(ci);
            auto info = g.consumers.valAt(ci);
            repMapHeader(o, 4); // name, pending, idle, inactive
            repBulk(o, "name");
            repBulk(o, cn);
            repBulk(o, "pending");
            repInt(o, info.pending);
            repBulk(o, "idle");
            repInt(o, cast(long)(now > info.seenTime ? now - info.seenTime : 0));
            repBulk(o, "inactive");
            repInt(o, info.activeTime == 0 ? -1
                    : cast(long)(now > info.activeTime ? now - info.activeTime : 0));
        }
        return;
    }
    repUnknownSubcommand(o, "XINFO", args.length ? args[0].str : "");
}

/// Live consumer slot indices of a group, sorted lexicographically by name —
/// Redis stores consumers in a rax, so XINFO iterates them in name order.
private size_t[] sortedConsumers(ref Group g, ref Arena arena) @nogc nothrow
{
    return sortConsumersInto(g, arena.allocArray!size_t(g.consumers.length));
}

/// sortedConsumers into a caller buffer of g.consumers.length slots.
private size_t[] sortConsumersInto(ref Group g, size_t[] idx) @nogc nothrow
{
    return sortSlotsInto(g.consumers, idx);
}

/// The live slot indices of hash map `m`, sorted by key, into `idx` (m.length
/// slots) — Redis keeps consumers and groups in a rax (name order).
private size_t[] sortSlotsInto(M)(ref M m, size_t[] idx) @nogc nothrow
{
    size_t n = 0;
    foreach (i; 0 .. m.capacity)
        if (m.slotLive(i))
            idx[n++] = i;
    foreach (a; 1 .. n) // insertion sort by name (consumer counts are small)
    {
        auto v = idx[a];
        auto vn = m.keyAt(v);
        size_t b = a;
        while (b > 0 && m.keyAt(idx[b - 1]) > vn)
        {
            idx[b] = idx[b - 1];
            b--;
        }
        idx[b] = v;
    }
    return idx[0 .. n];
}

// ---------------------------------------------------------------------------
// Consumer groups
// ---------------------------------------------------------------------------

private void repNoGroup(ref ByteBuffer o, scope const(char)[] group,
        scope const(char)[] key) @nogc nothrow
{
    o.append("-NOGROUP No such consumer group '");
    appendSanitized(o, group);
    o.append("' for key name '");
    appendSanitized(o, key);
    o.append("'\r\n");
}

// The same of the commands that take the two together.
private void repNoKeyGroup(ref ByteBuffer o, scope const(char)[] key, scope const(char)[] group,
        string where = "") @nogc nothrow
{
    o.append("-NOGROUP No such key '");
    appendSanitized(o, key);
    o.append("' or consumer group '");
    appendSanitized(o, group);
    o.append("'");
    appendSanitized(o, where);
    o.append("\r\n");
}

private enum XGROUP_NO_KEY = "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.";

/// XGROUP CREATE key g id|$ [MKSTREAM] | DESTROY key g |
/// CREATECONSUMER key g c | DELCONSUMER key g c
public void xgroup(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    if (args.length >= 1 && eqICKeyword(args[0].str, "HELP"))
    {
        if (args.length > 1) // HELP takes no arguments
        {
            repError(o, "ERR wrong number of arguments for 'xgroup|help' command");
            return;
        }
        repArrayHeader(o, 1);
        repBulk(o, "XGROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:");
        return;
    }
    if (args.length < 3)
    {
        repError(o, "ERR wrong number of arguments for 'xgroup' command");
        return;
    }
    auto sub = args[0].str;
    auto key = args[1].str;
    auto gname = args[2].str;
    bool wrong;
    auto obj = ks.lookupTyped(key, ObjType.stream, wrong);
    if (wrong)
    {
        repWrongTypeS(o);
        return;
    }

    if (eqICKeyword(sub, "CREATE"))
    {
        if (args.length < 4)
        {
            repError(o, "ERR wrong number of arguments for 'xgroup' command");
            return;
        }
        // [MKSTREAM] [ENTRIESREAD n] in any order after the id
        bool mkstream = false;
        long entriesRead = -1; // -1 = not provided
        for (size_t i = 4; i < args.length;)
        {
            if (eqICKeyword(args[i].str, "MKSTREAM"))
            {
                mkstream = true;
                i++;
            }
            else if (eqICKeyword(args[i].str, "ENTRIESREAD") && i + 1 < args.length)
            {
                if (!parseLong(args[i + 1].str, entriesRead) || entriesRead < -1)
                {
                    repError(o, "ERR value for ENTRIESREAD must be positive or -1");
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
        if (obj is null && !mkstream)
        {
            repError(o,
                    XGROUP_NO_KEY);
            return;
        }
        if (obj is null)
        {
            obj = ks.getOrCreate(key, ObjType.stream, wrong);
        }
        if (obj.stream.groups.exists(gname))
        {
            repError(o, "BUSYGROUP Consumer Group name already exists");
            return;
        }
        StreamID at;
        if (!parseGroupCursor(args[3].str, obj.stream.lastId, at))
        {
            repError(o, "ERR Invalid stream ID specified as stream command argument");
            return;
        }
        Group g;
        g.lastDelivered = at;
        g.entriesRead = entriesRead;
        obj.stream.groups.set(gname, g);
        repSimple(o, "OK");
        notifyKeyspaceEvent(NClass.stream, "xgroup-create", key);
        return;
    }
    if (eqICKeyword(sub, "DESTROY"))
    {
        if (obj is null)
        {
            repError(o, XGROUP_NO_KEY);
            return;
        }
        immutable destroyed = obj.stream.groups.del(gname);
        gWriteNoOp = !destroyed;
        repInt(o, destroyed ? 1 : 0);
        if (destroyed)
            notifyKeyspaceEvent(NClass.stream, "xgroup-destroy", key);
        return;
    }
    if (eqICKeyword(sub, "SETID"))
    {
        // XGROUP SETID key group id|$ [ENTRIESREAD n]: without it, not known
        if (args.length != 4 && !(args.length == 6 && eqICKeyword(args[4].str, "ENTRIESREAD")))
        {
            repError(o, "ERR wrong number of arguments for 'xgroup' command");
            return;
        }
        long entriesRead = -1;
        if (args.length == 6 && (!parseLong(args[5].str, entriesRead) || entriesRead < -1))
        {
            repError(o, "ERR value for ENTRIESREAD must be positive or -1");
            return;
        }
        auto g = obj is null ? null : obj.stream.groups.get(gname);
        if (g is null)
        {
            if (obj is null)
                repError(o, XGROUP_NO_KEY);
            else
                repNoGroup(o, gname, key);
            return;
        }
        StreamID at;
        if (!parseGroupCursor(args[3].str, obj.stream.lastId, at))
        {
            repError(o, "ERR Invalid stream ID specified as stream command argument");
            return;
        }
        g.lastDelivered = at;
        g.entriesRead = entriesRead;
        repSimple(o, "OK");
        notifyKeyspaceEvent(NClass.stream, "xgroup-setid", key);
        return;
    }
    if (eqICKeyword(sub, "CREATECONSUMER") || eqICKeyword(sub, "DELCONSUMER"))
    {
        // (ours: CREATECONSUMER ... SEENTIME ms ACTIVETIME ms, of the log and RESTORE)
        long seen, active;
        immutable timed = args.length == 8 && eqICKeyword(sub, "CREATECONSUMER")
            && eqICKeyword(args[4].str, "SEENTIME") && eqICKeyword(args[6].str, "ACTIVETIME")
            && parseLong(args[5].str, seen) && parseLong(args[7].str, active) && seen > 0 && active >= 0;
        if (args.length != 4 && !timed)
        {
            repError(o, "ERR wrong number of arguments for 'xgroup' command");
            return;
        }
        auto g = obj is null ? null : obj.stream.groups.get(gname);
        if (g is null)
        {
            if (obj is null)
                repError(o, XGROUP_NO_KEY);
            else
                repNoGroup(o, gname, key);
            return;
        }
        auto cname = args[3].str;
        if (eqICKeyword(sub, "CREATECONSUMER"))
        {
            immutable existed = g.consumers.exists(cname);
            repInt(o, existed ? 0 : 1);
            g.ensureConsumer(cname, timed ? seen : nowMs());
            if (timed)
                g.markActive(cname, active);
            if (!existed)
                notifyKeyspaceEvent(NClass.stream, "xgroup-createconsumer", key);
            return;
        }
        // DELCONSUMER: drop its pending entries, reply how many
        immutable existed = g.consumers.exists(cname);
        immutable removed = cast(long) g.pelRemoveOf(cname);
        g.consumers.del(cname);
        repInt(o, removed);
        if (existed) // no event when the consumer never existed (Redis parity)
            notifyKeyspaceEvent(NClass.stream, "xgroup-delconsumer", key);
        return;
    }
    repUnknownSubcommand(o, "XGROUP", sub);
}

/// What the log has of a XREADGROUP: with the time at which it was, as BLOCK. Nobody waits when a log is
/// read, so that says nothing else there, and an older server that reads it takes no notice.
private void logReadAt(ref ByteBuffer o, const(RVal)[] args, long count, ref const ReadLimits lim, bool noack, long minIdle,
        const(RVal)[] streams, ulong now) @nogc nothrow
{
    repArrayHeader(o, 4 + (lim.count != ulong.max ? 2 : 0) + (lim.size != ulong.max ? 2 : 0) + (minIdle >= 0 ? 2 : 0) + (count ? 2 : 0) + (noack ? 1 : 0) + 2 + 1 + streams.length);
    repBulk(o, "XREADGROUP");
    repBulk(o, "GROUP");
    repBulk(o, args[1].str);
    repBulk(o, args[2].str);
    if (count)
    {
        repBulk(o, "COUNT");
        repNumber(o, count);
    }
    if (lim.count != ulong.max)
    {
        repBulk(o, "MAXCOUNT");
        repNumber(o, lim.count);
    }
    if (lim.size != ulong.max)
    {
        repBulk(o, "MAXSIZE");
        repNumber(o, lim.size);
    }
    if (noack)
        repBulk(o, "NOACK");
    if (minIdle >= 0)
    {
        repBulk(o, "CLAIM");
        repNumber(o, minIdle);
    }
    repBulk(o, "BLOCK");
    repNumber(o, now);
    repBulk(o, "STREAMS");
    foreach (ref a; streams)
        repBulk(o, a.str);
}

/// Whether something pending there was delivered `minIdle` ms ago, or more.
private bool claims(ref Group g, ref Stream st, ulong now, long minIdle) @nogc nothrow
{
    auto e = now >= minIdle ? g.oldest(st) : null;
    return e !is null && e.deliveryTimeMs <= now - minIdle;
}

private enum long READ_AT_MIN = 1_000_000_000_000; // (as a time to wait: 31 years)

/// How long until something pending in one of these streams was delivered `minIdle` ms ago: 0 if it was.
public ulong untilClaimed(ref Keyspace ks, const(RVal)[] keys, scope const(char)[] group, ulong minIdle) @nogc nothrow
{
    ulong least = ulong.max;
    immutable now = nowMs();
    foreach (ref k; keys)
    {
        bool wrong;
        auto obj = ks.lookupTyped(k.str, ObjType.stream, wrong);
        auto g = obj is null ? null : obj.stream.groups.get(group);
        auto e = g is null ? null : g.oldest(obj.stream);
        if (e is null)
            continue;
        immutable idle = now > e.deliveryTimeMs ? now - e.deliveryTimeMs : 0;
        if (idle >= minIdle)
            return 0;
        if (minIdle - idle < least)
            least = minIdle - idle;
    }
    return least;
}

/// MAXCOUNT and MAXSIZE of XREAD and XREADGROUP: how much a reply has at most, of all its streams together. The size
/// is of the reply itself, in bytes; what goes over it is the last entry, and there is always one.
public struct ReadLimits
{
nothrow @nogc:
    ulong count = ulong.max, size = ulong.max;
    bool resp3; // the size is as in RESP3; of what goes to the log always as in RESP2: all are to read the same from it
    private ulong given, used;

    bool on() const pure @safe
    {
        return count != ulong.max || size != ulong.max;
    }

    /// `MAXCOUNT n` or `MAXSIZE n`; false: said what is wrong.
    bool parse(const(RVal)[] a, ref ByteBuffer o)
    {
        immutable ofCount = eqICKeyword(a[0].str, "MAXCOUNT");
        long n;
        if (a.length < 2 || !parseLong(a[1].str, n))
            repError(o, "ERR value is not an integer or out of range");
        else if (n <= 0)
            repError(o, ofCount ? "ERR MAXCOUNT must be a positive integer" : "ERR MAXSIZE must be a positive integer");
        else
        {
            (ofCount ? count : size) = n;
            return true;
        }
        return false;
    }

    /// Does it go with this COUNT? Else said so.
    bool fits(long perStream, ref ByteBuffer o)
    {
        if (perStream <= 0 || count >= perStream)
            return true;
        repError(o, "ERR MAXCOUNT must be greater than or equal to COUNT");
        return false;
    }

    /// Is there room for one more?
    bool room() const pure @safe
    {
        return given == 0 || given < count && used < size;
    }

    void open(scope const(char)[] stream) pure @safe
    {
        used += (resp3 ? 0 : 4) + bulk(stream.length);
    }

    void took(StreamID id, scope const(FieldPair)[] pairs) pure @safe
    {
        ulong n = 4 + bulk(digits(id.ms) + 1 + digits(id.seq)) + 3 + digits(pairs.length * 2);
        foreach (ref p; pairs)
            n += bulk(p.field.length) + bulk(p.value.length);
        given++;
        used += n;
    }

    /// One that is no longer there.
    void tookGone(StreamID id) pure @safe
    {
        given++;
        used += 4 + bulk(digits(id.ms) + 1 + digits(id.seq)) + (resp3 ? 3 : 5);
    }

    /// A number after the fields.
    void also(ulong n) pure @safe
    {
        used += 3 + digits(n);
    }

    /// The stream is done, with `n` entries.
    void close(size_t n) pure @safe
    {
        used += 3 + digits(n);
    }

    private static ulong bulk(ulong len) pure @safe
    {
        return 5 + digits(len) + len;
    }

    private static uint digits(ulong n) pure @safe
    {
        uint d = 1;
        while (n >= 10)
        {
            n /= 10;
            d++;
        }
        return d;
    }
}

unittest // MAXSIZE counts what is written
{
    ByteBuffer o;
    ReadLimits l;
    auto st = StreamID(1234, 56);
    FieldPair[2] p = [FieldPair("f", "value ten!"), FieldPair("", "x")];
    repArrayHeader(o, 2);
    repBulk(o, "name");
    l.open("name");
    repEntry(o, st, p[], 4);
    repInt(o, 1000);
    repInt(o, 0);
    l.took(st, p[]);
    l.also(1000);
    l.also(0);
    assert(l.used == o.length);
}

/// XREADGROUP GROUP g c [COUNT n] [MAXCOUNT n] [MAXSIZE bytes] [NOACK] [CLAIM min-idle] STREAMS key [key...] id [id...]
public void xreadgroup(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length < 6 || !eqICKeyword(args[0].str, "GROUP"))
    {
        repError(o, "ERR syntax error");
        return;
    }
    auto gname = args[1].str;
    auto cname = args[2].str;
    long count = 0;
    bool noack = false;
    long minIdle = -1; // of CLAIM: what was delivered that long ago is given too, before the new
    ReadLimits lim;
    ulong now = nowMs();
    size_t i = 3;
    while (i < args.length && !eqICKeyword(args[i].str, "STREAMS"))
    {
        if (eqICKeyword(args[i].str, "COUNT") && i + 1 < args.length)
        {
            if (!parseLong(args[i + 1].str, count))
            {
                repError(o, "ERR value is not an integer or out of range");
                return;
            }
            if (count < 0) // (all)
                count = 0;
            i += 2;
        }
        else if (eqICKeyword(args[i].str, "MAXCOUNT") || eqICKeyword(args[i].str, "MAXSIZE"))
        {
            if (!lim.parse(args[i .. $], o))
                return;
            i += 2;
        }
        else if (eqICKeyword(args[i].str, "NOACK"))
        {
            noack = true;
            i++;
        }
        else if (eqICKeyword(args[i].str, "CLAIM") && i + 1 < args.length)
        {
            if (!parseLong(args[i + 1].str, minIdle) || minIdle < 0)
            {
                repError(o, minIdle < 0 && parseLong(args[i + 1].str, minIdle) ? "ERR min-idle-time must be a positive integer"
                        : "ERR min-idle-time is not an integer or out of range");
                return;
            }
            i += 2;
        }
        else if (eqICKeyword(args[i].str, "BLOCK") && i + 1 < args.length)
        {
            // scripts/replay can never wait: validate, then one immediate
            // attempt (live connections park at the server layer instead)
            long ms;
            if (!parseLong(args[i + 1].str, ms) || ms < 0)
            {
                repError(o, ms < 0 ? "ERR timeout is negative" : "ERR timeout is not an integer or out of range");
                return;
            }
            if (ms >= READ_AT_MIN && ms <= now) // from the log: see logReadAt
                now = ms;
            i += 2;
        }
        else
        {
            repError(o, "ERR syntax error");
            return;
        }
    }
    if (i + 1 >= args.length)
    {
        repError(o, "ERR syntax error");
        return;
    }
    auto rest = args[i + 1 .. $];
    if (rest.length % 2 != 0)
    {
        repError(o,
                "ERR Unbalanced 'xreadgroup' list of streams: for each stream key an ID or '>' must be specified.");
        return;
    }
    auto half = rest.length / 2;
    if (!lim.fits(count, o))
        return;

    // validate everything upfront
    foreach (k; 0 .. half)
    {
        bool wrong;
        auto obj = ks.lookupTyped(rest[k].str, ObjType.stream, wrong);
        if (wrong)
        {
            repWrongTypeS(o);
            return;
        }
        if (obj is null || !obj.stream.groups.exists(gname))
        {
            repNoKeyGroup(o, rest[k].str, gname, " in XREADGROUP with GROUP option");
            return;
        }
        StreamID ignored;
        if (rest[half + k].str == "$" || rest[half + k].str == "+")
        {
            repError(o, rest[half + k].str == "$" ? "ERR The $ ID" ~ NO_SUCH_ID ~ "$" ~ NO_SUCH_ID_END
                    : "ERR The + ID" ~ NO_SUCH_ID ~ "+" ~ NO_SUCH_ID_END);
            return;
        }
        if (rest[half + k].str != ">" && !parseId(rest[half + k].str, 0, ignored))
        {
            repError(o, "ERR Invalid stream ID specified as stream command argument");
            return;
        }
    }

    // first pass: which streams produce data? XREADGROUP `>` also registers the
    // consumer on the group even when there is nothing to deliver (so XINFO
    // CONSUMERS lists it), bumping its seen-time.
    import dreads.commands : gWriteNoOp, propagationOverride;

    size_t withData = 0;
    propagationOverride.clear();
    foreach (k; 0 .. half)
    {
        auto obj = ks.lookup(rest[k].str);
        auto g = obj.stream.groups.get(gname);
        if (rest[half + k].str == ">")
        {
            bool madeConsumer;
            g.ensureConsumer(cname, now, madeConsumer);
            if (madeConsumer) // XREADGROUP `>` auto-registers a new consumer
            {
                notifyKeyspaceEvent(NClass.stream, "xgroup-createconsumer", rest[k].str);
                repGroupConsumer(propagationOverride, rest[k].str, gname, cname);
            }
            bool ok;
            obj.stream.nextAfter(g.lastDelivered, ok);
            if (ok || minIdle >= 0 && claims(*g, obj.stream, now, minIdle))
                withData++;
        }
        else
        {
            // pending re-delivery always answers (possibly an empty list)
            withData++;
        }
    }
    if (withData == 0)
    {
        gWriteNoOp = propagationOverride.empty; // the consumers it made are all it did
        repNullArray(o);
        return;
    }
    propagationOverride.clear();
    logReadAt(propagationOverride, args, count, lim, noack, minIdle, rest, now);
    if (!lim.on)
    {
        immutable at = o.length;
        repStreamsHeader(o, withData);
        immutable from = o.length;
        immutable had = readGroups(ks, rest, gname, cname, count, lim, noack, minIdle, now, o, arena);
        if (had != withData) // (a stream named twice: the first time took everything)
        {
            ByteBuffer own;
            own.append(o.data[from .. $]);
            o.truncate(at);
            repStreamsHeader(o, had);
            o.append(own.data);
        }
        return;
    }
    ByteBuffer streams; // (how many there are is known after)
    withData = readGroups(ks, rest, gname, cname, count, lim, noack, minIdle, now, streams, arena);
    repStreamsHeader(o, withData);
    o.append(streams.data);
}

private enum NO_SUCH_ID = " is meaningless in the context of XREADGROUP: you want to read the history of this consumer by "
    ~ "specifying a proper ID, or use the > ID to get new messages. The ";
private enum NO_SUCH_ID_END = " ID would just return an empty result set.";

/// What XREADGROUP has to say of each stream; of how many it did.
private size_t readGroups(ref Keyspace ks, const(RVal)[] rest, scope const(char)[] gname, scope const(char)[] cname,
        long count, ref ReadLimits lim, bool noack, long minIdle, ulong now, ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    immutable half = rest.length / 2, limited = lim.on;
    size_t streams;
    foreach (k; 0 .. half)
    {
        if (limited && !lim.room)
            break;
        auto obj = ks.lookup(rest[k].str);
        auto g = obj.stream.groups.get(gname);
        auto spec = rest[half + k].str;
        if (spec == ">")
        {
            bool ok;
            obj.stream.nextAfter(g.lastDelivered, ok);
            StreamID[] again;
            immutable claimed = minIdle >= 0 && claims(*g, obj.stream, now, minIdle);
            if (!ok && !claimed)
                continue;
            if (limited)
                lim.open(rest[k].str);
            if (claimed)
            {
                again = arena.allocArray!StreamID(count && count < g.pending.length ? cast(size_t) count : g.pending.length);
                if (!limited)
                    again = again[0 .. g.takeOldest(obj.stream, now - minIdle, again)];
                else
                {
                    size_t n; // one by one: those taken are to be delivered
                    while (n < again.length && lim.room && g.takeOldest(obj.stream, now - minIdle, again[n .. n + 1]))
                    {
                        immutable id = again[n++];
                        obj.stream.getEntry(id, (pairs) { lim.took(id, pairs); return 0; });
                        auto e = g.pending[g.pelFind(id)];
                        lim.also(idleOf(e, now));
                        lim.also(e.deliveryCount);
                    }
                    again = again[0 .. n];
                }
            }
            auto consumer = g.ensureConsumer(cname, now);
            // count deliverable first
            size_t n = 0;
            auto cur = g.lastDelivered;
            for (;;)
            {
                bool more;
                auto id = obj.stream.nextAfter(cur, more);
                if (!more || (count && again.length + n == cast(size_t) count))
                    break;
                if (limited)
                {
                    if (!lim.room)
                        break;
                    obj.stream.getEntry(id, (pairs) { lim.took(id, pairs); return 0; });
                    if (minIdle >= 0)
                    {
                        lim.also(0);
                        lim.also(0);
                    }
                }
                n++;
                cur = id;
            }
            if (again.length + n > 0)
                g.markActive(cname, now); // read real data
            if (limited)
                lim.close(again.length + n);
            streams++;
            repStreamHead(o, rest[k].str, again.length + n);
            foreach (id; again)
            {
                auto e = g.pending[g.pelFind(id)];
                obj.stream.getEntry(id, (pairs) { repEntry(o, id, pairs, 4); return 0; });
                repInt(o, cast(long) idleOf(e, now));
                repInt(o, cast(long) e.deliveryCount);
                g.pelSet(id, consumer, now, e.deliveryCount + 1);
            }
            foreach (_; 0 .. n)
            {
                bool more;
                auto id = obj.stream.nextAfter(g.lastDelivered, more);
                obj.stream.getEntry(id, (pairs) { repEntry(o, id, pairs, minIdle >= 0 ? 4 : 2); return 0; });
                if (minIdle >= 0)
                {
                    repInt(o, 0); // new: idle for no time, never delivered
                    repInt(o, 0);
                }
                g.entriesRead = obj.stream.readNext(g.lastDelivered, g.entriesRead, id);
                g.lastDelivered = id;
                if (!noack)
                    g.pelSet(id, consumer, now, 1);
            }
        }
        else
        {
            StreamID after;
            cast(void) parseId(spec, 0, after);
            g.ensureConsumer(cname, now);
            // history: this consumer's pending entries with id > after. Entries
            // deleted from the stream (XDEL/trim) still appear — with a nil field
            // list — so the client can see which pending ids are now gone (#5570).
            size_t n = 0;
            if (limited)
                lim.open(rest[k].str);
            foreach (ref pe; g.pendingFrom(after))
            {
                if (pe.id > after && pe.of(cname))
                {
                    if (limited)
                    {
                        if (!lim.room)
                            break;
                        immutable id = pe.id;
                        if (obj.stream.getEntry(id, (pairs) { lim.took(id, pairs); return 0; }) < 0)
                            lim.tookGone(id);
                    }
                    n++;
                    if (count && n == cast(size_t) count)
                        break;
                }
            }
            if (limited)
                lim.close(n);
            streams++;
            repStreamHead(o, rest[k].str, n);
            size_t emitted = 0;
            foreach (ref pe; g.pendingFrom(after))
            {
                if (emitted == n)
                    break;
                if (pe.id > after && pe.of(cname))
                {
                    auto id = pe.id;
                    if (obj.stream.getEntry(id, (pairs) { repEntry(o, id, pairs); return 0; }) >= 0)
                        g.pelAgain(pe, now);
                    else
                    {
                        repArrayHeader(o, 2); // gone from the stream: [id, nil]
                        repStreamId(o, id);
                        repNullArray(o);
                    }
                    emitted++;
                }
            }
        }
    }
    return streams;
}

/// For how long it is with who has it, as CLAIM says it: of what nobody has, since ever.
private ulong idleOf(ref const PelEntry e, ulong now) @nogc nothrow
{
    return e.nobodys ? now : now > e.deliveryTimeMs ? now - e.deliveryTimeMs : 0;
}

/// XACK key group id [id ...]
public void xack(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    if (args.length < 3)
    {
        repError(o, "ERR wrong number of arguments for 'xack' command");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.stream, wrong);
    if (wrong)
    {
        repWrongTypeS(o);
        return;
    }
    auto g = obj is null ? null : obj.stream.groups.get(args[1].str);
    if (g is null)
    {
        repInt(o, 0);
        return;
    }
    // validate ALL ids first — a single bad id must fail the whole command
    // without acking the ones before it (atomicity).
    foreach (ref a; args[2 .. $])
    {
        StreamID id;
        if (!parseId(a.str, 0, id))
        {
            repError(o, "ERR Invalid stream ID specified as stream command argument");
            return;
        }
    }
    long n = 0;
    foreach (ref a; args[2 .. $])
    {
        StreamID id;
        cast(void) parseId(a.str, 0, id);
        n += g.pelRemove(id) ? 1 : 0;
    }
    repInt(o, n);
}

/// XACKDEL key group [KEEPREF|DELREF|ACKED] IDS n id [id ...], XDELEX the same with no group.
///
/// Deletes entries minding what the groups have pending: it stays (KEEPREF), goes too
/// (DELREF), or keeps the entry until nobody has it pending or to be read (ACKED). For each id:
/// 1 = deleted, 2 = it stays for some group, -1 = no such entry (XACKDEL: not pending in its).
public void xdelRefs(ref Keyspace ks, const(RVal)[] args, bool acks, ref ByteBuffer o) @nogc nothrow
{
    import dreads.commands : gWriteNoOp;

    immutable size_t at = acks ? 2 : 1;
    if (args.length < at + 3)
    {
        repError(o, acks ? "ERR wrong number of arguments for 'xackdel' command"
                : "ERR wrong number of arguments for 'xdelex' command");
        return;
    }
    auto rest = args[at .. $];
    auto refs = Refs.keep;
    if (!eqICKeyword(rest[0].str, "IDS"))
    {
        if (eqICKeyword(rest[0].str, "DELREF"))
            refs = Refs.drop;
        else if (eqICKeyword(rest[0].str, "ACKED"))
            refs = Refs.acked;
        else if (!eqICKeyword(rest[0].str, "KEEPREF"))
            return repError(o, "ERR syntax error");
        rest = rest[1 .. $];
    }
    if (rest.length < 3 || !eqICKeyword(rest[0].str, "IDS"))
        return repError(o, "ERR syntax error");
    long n;
    if (!parseLong(rest[1].str, n) || n <= 0)
        return repError(o, "ERR Number of IDs must be a positive integer");
    auto ids = rest[2 .. $];
    if (n != ids.length)
        return repError(o, "ERR syntax error");
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.stream, wrong);
    if (wrong)
        return repWrongTypeS(o);
    gWriteNoOp = true; // until something changes
    auto g = obj is null || !acks ? null : obj.stream.groups.get(args[1].str);
    if (obj is null || acks && g is null)
    {
        repArrayHeader(o, ids.length);
        foreach (_; ids)
            repInt(o, -1);
        return;
    }
    StreamID id;
    foreach (ref a; ids) // all, before the first is removed
        if (!parseId(a.str, 0, id))
            return repError(o, "ERR Invalid stream ID specified as stream command argument");
    auto st = &obj.stream();
    bool deleted;
    repArrayHeader(o, ids.length);
    foreach (ref a; ids)
    {
        cast(void) parseId(a.str, 0, id);
        if (acks)
        {
            if (!g.pelRemove(id))
            {
                repInt(o, -1);
                continue;
            }
            gWriteNoOp = false;
        }
        if (refs != Refs.keep)
        {
            immutable there = refs == Refs.acked && st.getEntry(id, (_) => 0) == 0;
            bool held;
            foreach (i; 0 .. st.groups.capacity)
            {
                if (!st.groups.slotLive(i))
                    continue;
                auto other = st.groups.valAt(i);
                if (other is g) // (it has just acknowledged it)
                    continue;
                if (refs == Refs.acked)
                    held |= other.pelFind(id) >= 0 || there && other.lastDelivered < id;
                else if (other.pelRemove(id))
                    gWriteNoOp = false;
            }
            if (held)
            {
                repInt(o, 2);
                continue;
            }
        }
        immutable gone = st.removeId(id);
        deleted |= gone;
        repInt(o, gone || acks ? 1 : -1);
    }
    if (deleted)
    {
        gWriteNoOp = false;
        notifyKeyspaceEvent(NClass.stream, "xdel", args[0].str);
    }
}

/// XPENDING key group  (summary)  |  XPENDING key group start end count [consumer]
public void xpending(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    if (args.length < 2)
    {
        repError(o, "ERR wrong number of arguments for 'xpending' command");
        return;
    }
    // extended form: [IDLE min-idle-time] start end count [consumer]
    size_t base = 2;
    long minIdleFilter = 0, count;
    StreamID start, end;
    if (args.length > 2)
    {
        if (args.length >= 4 && eqICKeyword(args[2].str, "IDLE"))
        {
            if (!parseLong(args[3].str, minIdleFilter))
            {
                repError(o, "ERR value is not an integer or out of range");
                return;
            }
            base = 4;
        }
        // what remains must be start end count [consumer]
        if (args.length != base + 3 && args.length != base + 4)
        {
            repError(o, "ERR syntax error");
            return;
        }
        if (!parseLong(args[base + 2].str, count))
            return repError(o, "ERR value is not an integer or out of range");
        if (count < 0)
            count = 0;
        if (!parseRangeIdExcl(args[base].str, true, start) || !parseRangeIdExcl(args[base + 1].str, false, end))
            return repError(o, "ERR Invalid stream ID specified as stream command argument");
    }
    bool wrong;
    auto obj = ks.lookTyped(args[0].str, ObjType.stream, wrong);
    if (wrong)
    {
        repWrongTypeS(o);
        return;
    }
    auto g = obj is null ? null : obj.stream.groups.get(args[1].str);
    if (g is null)
    {
        repNoKeyGroup(o, args[0].str, args[1].str);
        return;
    }
    if (args.length == 2) // summary form
    {
        repArrayHeader(o, 4);
        repInt(o, cast(long) g.pending.length);
        if (g.pending.length == 0)
        {
            repNullBulk(o);
            repNullBulk(o);
            repNullArray(o);
            return;
        }
        repStreamId(o, g.pending[0].id);
        repStreamId(o, g.pending[$ - 1].id);
        // per-consumer counts, consumers in name order (Redis keeps them in a rax)
        import core.stdc.stdlib : malloc, free;

        auto mem = cast(size_t*) malloc((g.consumers.length + 1) * size_t.sizeof);
        assert(mem !is null, "out of memory");
        scope (exit)
            free(mem);
        auto order = sortConsumersInto(*g, mem[0 .. g.consumers.length]);
        size_t nconsumers = 0;
        g.countPending();
        foreach (ci; order)
            nconsumers += g.consumers.valAt(ci).pending != 0;
        repArrayHeader(o, nconsumers);
        foreach (ci; order)
        {
            immutable cnt = g.consumers.valAt(ci).pending;
            if (cnt == 0)
                continue;
            repArrayHeader(o, 2);
            repBulk(o, g.consumers.keyAt(ci));
            repNumber(o, cnt);
        }
        return;
    }
    const(char)[] onlyConsumer = args.length == base + 4 ? args[base + 3].str : null;
    auto now = nowMs();
    // a pending entry passes the filters: in [start,end], the right consumer, and
    // idle at least min-idle-time (IDLE).
    bool passes(ref const PelEntry pe) @nogc nothrow
    {
        if (pe.id < start || pe.id > end)
            return false;
        if (onlyConsumer !is null && !pe.of(onlyConsumer))
            return false;
        immutable idle = now > pe.deliveryTimeMs ? now - pe.deliveryTimeMs : 0;
        if (minIdleFilter > 0 && idle < cast(ulong) minIdleFilter)
            return false;
        return true;
    }

    size_t n = 0;
    auto from = g.pendingFrom(start);
    foreach (ref pe; from)
    {
        if (n == cast(size_t) count || pe.id > end)
            break;
        n += passes(pe);
    }
    repArrayHeader(o, n);
    size_t emitted = 0;
    foreach (ref pe; from)
    {
        if (emitted == n)
            break;
        if (!passes(pe))
            continue;
        repArrayHeader(o, 4);
        repStreamId(o, pe.id);
        repBulk(o, pe.consumer);
        repInt(o, pe.nobodys ? -1 : cast(long)(now > pe.deliveryTimeMs ? now - pe.deliveryTimeMs : 0));
        repInt(o, cast(long) pe.deliveryCount);
        emitted++;
    }
}

/// XAUTOCLAIM key group consumer min-idle-time start [COUNT n] [JUSTID]
public void xautoclaim(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length < 5)
    {
        repError(o, "ERR wrong number of arguments for 'xautoclaim' command");
        return;
    }
    long minIdle, count = 100;
    StreamID start;
    if (!parseLong(args[3].str, minIdle))
        return repError(o, "ERR Invalid min-idle-time argument for XAUTOCLAIM");
    if (minIdle < 0)
        minIdle = 0;
    if (!parseRangeId(args[4].str, true, start))
    {
        repError(o, "ERR Invalid stream ID specified as stream command argument");
        return;
    }
    bool justId;
    size_t i = 5;
    while (i < args.length)
    {
        if (eqICKeyword(args[i].str, "COUNT") && i + 1 < args.length)
        {
            // Redis scans up to count*10 pending entries, so a count near LONG_MAX
            // would overflow — reject it (test: "out of range count").
            if (!parseLong(args[i + 1].str, count) || count < 1 || count > long.max / 10)
            {
                repError(o, "ERR COUNT must be > 0");
                return;
            }
            i += 2;
        }
        else if (eqICKeyword(args[i].str, "JUSTID"))
        {
            justId = true;
            i++;
        }
        else
        {
            repError(o, "ERR syntax error");
            return;
        }
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.stream, wrong);
    if (wrong)
    {
        repWrongTypeS(o);
        return;
    }
    auto g = obj is null ? null : obj.stream.groups.get(args[1].str);
    if (g is null)
    {
        repNoKeyGroup(o, args[0].str, args[1].str);
        return;
    }
    auto now = nowMs();
    bool madeConsumer;
    auto consumer = g.ensureConsumer(args[2].str, now, madeConsumer);
    if (madeConsumer) // XAUTOCLAIM auto-creates the target consumer
        notifyKeyspaceEvent(NClass.stream, "xgroup-createconsumer", args[0].str);
    // scan the PEL from `start`, examining up to `count` entries. Live ones are
    // claimed; ones deleted from the stream go to the deleted-ids list and are
    // evicted from the PEL. (arena copies: pelSet/pelRemove mutate the list.)
    auto left = g.pendingFrom(start);
    immutable most = left.length < count ? left.length : cast(size_t) count;
    auto claimable = arena.allocArray!StreamID(most);
    auto deleted = arena.allocArray!StreamID(most);
    size_t n = 0, nd = 0, attempts = 0;
    StreamID nextCursor = StreamID(0, 0);
    foreach (ref pe; left)
    {
        if (attempts >= cast(size_t) count)
        {
            nextCursor = pe.id; // more to scan next round
            break;
        }
        auto idle = now > pe.deliveryTimeMs ? now - pe.deliveryTimeMs : 0;
        if (idle < cast(ulong) minIdle)
            continue;
        attempts++;
        if (obj.stream.getEntry(pe.id, (pairs) => 0) < 0)
            deleted[nd++] = pe.id; // gone from the stream
        else
            claimable[n++] = pe.id;
    }
    repArrayHeader(o, 3);
    repStreamId(o, nextCursor);
    repArrayHeader(o, n);
    auto done = ClaimLog(args[0].str, args[1].str, consumer);
    done.start(madeConsumer);
    if (n)
        g.markActive(consumer, now);
    foreach (id; claimable[0 .. n])
    {
        auto pi = g.pelFind(id);
        auto dc = g.pending[pi].deliveryCount + (justId ? 0 : 1);
        g.pelSet(id, consumer, now, dc);
        done.claimed(id, now, dc);
        if (justId)
            repStreamId(o, id);
        else
            obj.stream.getEntry(id, (pairs) { repEntry(o, id, pairs); return 0; });
    }
    repArrayHeader(o, nd); // ids that were deleted from the stream
    foreach (id; deleted[0 .. nd])
    {
        repStreamId(o, id);
        g.pelRemove(id); // evict the tombstone from the PEL
        done.evicted(id);
    }
    done.end();
}

/// XCLAIM key group consumer min-idle-time id [id ...] [JUSTID]
public void xclaim(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    if (args.length < 5)
    {
        repError(o, "ERR wrong number of arguments for 'xclaim' command");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.stream, wrong);
    if (wrong)
    {
        repWrongTypeS(o);
        return;
    }
    auto g = obj is null ? null : obj.stream.groups.get(args[1].str);
    if (g is null)
    {
        repNoKeyGroup(o, args[0].str, args[1].str);
        return;
    }
    long minIdle;
    if (!parseLong(args[3].str, minIdle))
        return repError(o, "ERR Invalid min-idle-time argument for XCLAIM");
    if (minIdle < 0)
        minIdle = 0;
    // The id list runs until the first option keyword; options follow in any order:
    // [IDLE ms] [TIME unix-ms] [RETRYCOUNT n] [FORCE] [JUSTID] [LASTID id].
    size_t k = 4;
    while (k < args.length && !isXclaimOpt(args[k].str))
        k++;
    auto ids = args[4 .. k];
    if (ids.length == 0)
    {
        repError(o, "ERR wrong number of arguments for 'xclaim' command");
        return;
    }
    bool force, justId;
    long idleMs = -1, timeMs = -1, retry = -1;
    StreamID lastId;
    for (size_t oi = k; oi < args.length;)
    {
        auto opt = args[oi].str;
        if (eqICKeyword(opt, "FORCE"))
        {
            force = true;
            oi++;
        }
        else if (eqICKeyword(opt, "JUSTID"))
        {
            justId = true;
            oi++;
        }
        else if (eqICKeyword(opt, "IDLE") && oi + 1 < args.length)
        {
            if (!parseLong(args[oi + 1].str, idleMs) || idleMs < 0)
            {
                repError(o, "ERR Invalid IDLE option argument for XCLAIM");
                return;
            }
            oi += 2;
        }
        else if (eqICKeyword(opt, "TIME") && oi + 1 < args.length)
        {
            if (!parseLong(args[oi + 1].str, timeMs) || timeMs < 0)
            {
                repError(o, "ERR Invalid TIME option argument for XCLAIM");
                return;
            }
            oi += 2;
        }
        else if (eqICKeyword(opt, "RETRYCOUNT") && oi + 1 < args.length)
        {
            if (!parseLong(args[oi + 1].str, retry) || retry < 0)
            {
                repError(o, "ERR Invalid RETRYCOUNT option argument for XCLAIM");
                return;
            }
            oi += 2;
        }
        else if (eqICKeyword(opt, "LASTID") && oi + 1 < args.length)
        {
            if (!parseId(args[oi + 1].str, 0, lastId))
            {
                repError(o, "ERR Invalid stream ID specified as stream command argument");
                return;
            }
            oi += 2;
        }
        else
        {
            repError(o, "ERR syntax error");
            return;
        }
    }
    // validate every id up front (Redis rejects the whole command on a bad id)
    foreach (ref a; ids)
    {
        StreamID id;
        if (!parseId(a.str, 0, id))
        {
            repError(o, "ERR Invalid stream ID specified as stream command argument");
            return;
        }
    }
    auto now = nowMs();
    bool madeConsumer;
    auto consumer = g.ensureConsumer(args[2].str, now, madeConsumer);
    if (madeConsumer) // XCLAIM auto-creates the target consumer
        notifyKeyspaceEvent(NClass.stream, "xgroup-createconsumer", args[0].str);
    auto done = ClaimLog(args[0].str, args[1].str, consumer);
    done.start(madeConsumer);
    if (lastId > g.lastDelivered) // LASTID only advances the group cursor
    {
        g.lastDelivered = lastId;
        done.cursor(lastId, g.entriesRead);
    }
    // (counted as they are claimed: an id said twice may be claimed once)
    ByteBuffer claimed;
    size_t n = 0;
    // delivery time: TIME wins, else now-IDLE, else now.
    immutable dtime = timeMs >= 0 ? cast(ulong) timeMs
        : (idleMs >= 0 ? (now > cast(ulong) idleMs ? now - cast(ulong) idleMs : 0) : now);
    foreach (ref a; ids)
    {
        StreamID id;
        cast(void) parseId(a.str, 0, id);
        auto pi = g.pelFind(id);
        if (pi < 0 && !force)
            continue;
        if (obj.stream.getEntry(id, (pairs) => 0) < 0)
        {
            if (pi >= 0)
            {
                done.evicted(id);
                g.pelRemove(id);
            } // deleted from the stream: evict from the PEL, don't claim
            continue; // FORCE on a non-existent message is ignored
        }
        if (pi >= 0)
        {
            auto idle = now > g.pending[pi].deliveryTimeMs ? now - g.pending[pi].deliveryTimeMs : 0;
            if (idle < cast(ulong) minIdle)
                continue;
        }
        immutable baseCount = pi >= 0 ? g.pending[pi].deliveryCount : 1;
        immutable dc = retry >= 0 ? cast(ulong) retry : (justId ? baseCount : baseCount + 1);
        g.pelSet(id, consumer, dtime, dc);
        g.markActive(consumer, now);
        done.claimed(id, dtime, dc);
        n++;
        if (justId)
            repStreamId(claimed, id);
        else
            obj.stream.getEntry(id, (pairs) { repEntry(claimed, id, pairs); return 0; });
    }
    done.end();
    repArrayHeader(o, n);
    o.append(claimed.data);
    // NB: XCLAIM/XAUTOCLAIM emit NO standalone keyspace event — only the consumer
    // auto-creation below fires `xgroup-createconsumer` (verified against the suite).
}

// XCLAIM id-list terminator keywords.
private bool isXclaimOpt(scope const(char)[] s) @nogc nothrow
{
    return eqICKeyword(s, "IDLE") || eqICKeyword(s, "TIME") || eqICKeyword(s, "RETRYCOUNT")
        || eqICKeyword(s, "FORCE") || eqICKeyword(s, "JUSTID") || eqICKeyword(s, "LASTID");
}
