module dreads.stream;

// Redis STREAM type, phase 1 (no consumer groups). Entries are kept in a
// sorted malloc'd array — IDs are monotonically increasing, so appends keep
// order and range queries binary-search the lower bound. Fully @nogc.

import core.stdc.string : memmove;

import dreads.dict : Dict, Unit;
import dreads.alloc : KeyspaceAllocator;
import dreads.idmp : Idmp;
import emplace.hashmap : HashMap;
import dreads.alloc : regrow;
import dreads.mem : memFreeSlice = freeSlice, memMallocDup = mallocDup;

// Stream payload is keyspace data — its field/value byte copies route through the
// swappable KeyspaceAllocator, like StrVal. Binding once keeps call sites clean.
private alias mallocDup = memMallocDup!KeyspaceAllocator;
private alias freeSlice = memFreeSlice!KeyspaceAllocator;

public struct StreamID
{
    ulong ms;
    ulong seq;

    int opCmp(const StreamID o) const @nogc nothrow
    {
        if (ms != o.ms)
            return ms < o.ms ? -1 : 1;
        if (seq != o.seq)
            return seq < o.seq ? -1 : 1;
        return 0;
    }

    static StreamID minId() @nogc nothrow
    {
        return StreamID(0, 0);
    }

    static StreamID maxId() @nogc nothrow
    {
        return StreamID(ulong.max, ulong.max);
    }
}

/// Wall-clock milliseconds for auto-generated IDs. Only XADD * consumes this;
/// the AOF/replication log always records the resolved ID, so replay stays
/// deterministic.
public ulong nowMs() @nogc nothrow
{
    return nowUs() / 1000;
}

/// ditto, microseconds
public ulong nowUs() @nogc nothrow
{
    version (Posix)
    {
        // gettimeofday (µs) is declared by druntime for every POSIX incl. Darwin,
        // unlike core.sys.posix.time.clock_gettime (Linux-only in druntime).
        import core.sys.posix.sys.time : gettimeofday, timeval;

        timeval tv;
        gettimeofday(&tv, null);
        return cast(ulong) tv.tv_sec * 1_000_000 + cast(ulong) tv.tv_usec;
    }
    else
    {
        import core.sys.windows.winbase : FILETIME, GetSystemTimeAsFileTime;

        FILETIME t; // 0.1 us since 1601
        GetSystemTimeAsFileTime(&t);
        return ((cast(ulong) t.dwHighDateTime << 32 | t.dwLowDateTime) - 116_444_736_000_000_000) / 10;
    }
}

public struct FieldPair
{
    const(char)[] field;
    const(char)[] value;
}

public struct SEntry
{
    StreamID id;
    FieldPair* pairs; // malloc'd; field/value strings are malloc'd copies
    size_t npairs;
}

/// One pending (delivered, unacknowledged) entry of a consumer group.
public struct PelEntry
{
    StreamID id;
    const(char)[] consumer; // the ConsumerInfo's name; null (not empty): nobody's, it was given back (XNACK)
    ulong deliveryTimeMs; // of nobody's, its place among them: 1 is the first given back
    ulong deliveryCount; // to long.max

nothrow @nogc:
    bool nobodys() const { return consumer.ptr is null; }
    bool of(scope const(char)[] name) const { return !nobodys && consumer == name; }
}

/// Per-consumer activity clocks (XINFO CONSUMERS idle/inactive).
public struct ConsumerInfo
{
    ulong seenTime; // last attempted interaction (any XREADGROUP/XCLAIM)
    ulong activeTime; // last successful read/claim of real data; 0 = never
    // What the pending entries point to. (Not to the table's key: a short one lives in the
    // slot, which moves when the table grows and is reused when a consumer goes.)
    const(char)[] name;
    long pending; // see countPending

    /// A copy of a name, to be its own. (That of an empty one is empty, not null.)
    static const(char)[] own(scope const(char)[] name) @nogc nothrow
    {
        return name.length ? mallocDup(name) : "";
    }

    void free() @nogc nothrow
    {
        if (name.length)
            freeSlice(name);
        name = null;
    }
}

/// A pending entry by its age. (See Group.oldest.)
private struct Aged
{
    ulong time;
    StreamID id;

    bool before(const Aged o) const @nogc nothrow
    {
        return time < o.time || time == o.time && id < o.id;
    }
}

/// Consumer group: last-delivered cursor + pending entries list (sorted).
public struct Group
{
    StreamID lastDelivered;
    long entriesRead; // XGROUP CREATE ENTRIESREAD; -1 = unknown, feeds XINFO lag
    private PelEntry* pel; // the first; before it are `pskip` places that are free: what is acknowledged is
    private size_t plen; // mostly the oldest
    private size_t pskip;
    private size_t pcap; // with those
    // The pending entries as a heap, the one delivered the longest ago on top: only for a group that has been
    // read with CLAIM. What it has of an entry since acknowledged, delivered again or gone from the stream is
    // thrown away on reaching the top.
    private Aged* age;
    private size_t alen, acap;
    private ulong given; // how many were given back so far
    HashMap!(ConsumerInfo, KeyspaceAllocator) consumers;

    void free() @nogc nothrow @trusted
    {
        if (pel !is null)
            KeyspaceAllocator.instance.deallocate((cast(void*)(pel - pskip))[0 .. pcap * PelEntry.sizeof]);
        pel = null;
        plen = pcap = pskip = 0;
        dropAges();
        consumers.free();
    }

    /// Independent deep copy — cursor, entries-read, consumers, and the PEL, with
    /// every copied PEL entry's `consumer` re-pointed to the COPY's own
    /// consumers. The result owns nothing of `this`,
    /// so it outlives the source group (COPY/MOVE then DEL of the source key).
    Group dup() const @nogc nothrow @trusted
    {
        auto src = cast(Group*)&this;
        Group g;
        g.lastDelivered = lastDelivered;
        g.entriesRead = entriesRead;
        g.given = given;
        foreach (ci; 0 .. src.consumers.capacity) // consumers first
            if (src.consumers.slotLive(ci))
            {
                auto info = *src.consumers.valAt(ci);
                info.name = ConsumerInfo.own(info.name);
                g.consumers.set(info.name, info);
            }
        foreach (pe; src.pending) // then the PEL, pointing into the copy's dict
        {
            g.pelSet(pe.id, pe.nobodys ? null : g.consumers.get(pe.consumer).name, pe.deliveryTimeMs, pe.deliveryCount);
        }
        return g;
    }

    @property const(PelEntry)[] pending() const @nogc nothrow
    {
        return pel[0 .. plen];
    }

    /// Registers the consumer (if new) and bumps its seen-time; returns the
    /// name its pending entries point to.
    const(char)[] ensureConsumer(scope const(char)[] name, ulong now) @nogc nothrow
    {
        bool created;
        return ensureConsumer(name, now, created);
    }

    /// As above, reporting via `created` whether a new consumer was registered
    /// (so the caller can fire the `xgroup-createconsumer` keyspace event).
    const(char)[] ensureConsumer(scope const(char)[] name, ulong now, out bool created) @nogc nothrow
    {
        if (auto ci = consumers.get(name))
        {
            ci.seenTime = now;
            return ci.name;
        }
        created = true;
        auto own = ConsumerInfo.own(name);
        consumers.set(own, ConsumerInfo(now, 0, own));
        return own;
    }

    /// Marks a consumer as having read/claimed real data (active-time).
    void markActive(scope const(char)[] name, ulong now) @nogc nothrow
    {
        if (auto ci = consumers.get(name))
            ci.activeTime = now;
    }

    private size_t pelLowerBound(StreamID id) const @nogc nothrow
    {
        size_t lo = 0, hi = plen;
        while (lo < hi)
        {
            auto mid = lo + (hi - lo) / 2;
            if (pel[mid].id < id)
                lo = mid + 1;
            else
                hi = mid;
        }
        return lo;
    }

    /// Makes a pending entry nobody's, the last in the line of those.
    void giveBack(StreamID id, ulong deliveryCount) @nogc nothrow
    {
        pelSet(id, null, ++given, deliveryCount);
    }

    /// Adds or reassigns a pending entry.
    void pelSet(StreamID id, scope const(char)[] consumer, ulong nowMillis,
            ulong deliveryCount) @nogc nothrow
    {
        if (deliveryCount > long.max)
            deliveryCount = long.max;
        if (age !is null)
            addAge(Aged(nowMillis, id));
        auto i = pelLowerBound(id);
        if (i < plen && pel[i].id == id)
        {
            pel[i].consumer = consumer;
            pel[i].deliveryTimeMs = nowMillis;
            pel[i].deliveryCount = deliveryCount;
            return;
        }
        if (pskip && i <= plen / 2) // towards the free places
        {
            pel--;
            pskip--;
            plen++;
            memmove(pel, pel + 1, i * PelEntry.sizeof);
            pel[i] = PelEntry(id, consumer, nowMillis, deliveryCount);
            return;
        }
        if (pskip && pskip + plen == pcap)
        {
            memmove(pel - pskip, pel, plen * PelEntry.sizeof);
            pel -= pskip;
            // (with few of them free it would soon be so again: room is made below)
            immutable few = pskip < pcap / 4;
            pskip = 0;
            if (few)
                morePending();
        }
        if (plen == pcap)
            morePending();
        if (i < plen)
            memmove(&pel[i + 1], &pel[i], (plen - i) * PelEntry.sizeof);
        pel[i] = PelEntry(id, consumer, nowMillis, deliveryCount);
        plen++;
    }

    /// `e`, of `pendingFrom`, was delivered again to who has it.
    void pelAgain(ref const PelEntry e, ulong nowMillis) @nogc nothrow
    {
        if (age !is null)
            addAge(Aged(nowMillis, e.id));
        auto own = &pel[&e - pel];
        own.deliveryTimeMs = nowMillis;
        if (own.deliveryCount < long.max)
            own.deliveryCount++;
    }

    private void morePending() @nogc nothrow
    {
        assert(pskip == 0);
        immutable ncap = pcap ? pcap * 2 : 8;
        void[] blk = pel is null ? null : (cast(void*) pel)[0 .. pcap * PelEntry.sizeof];
        immutable ok = regrow(KeyspaceAllocator.instance, blk, ncap * PelEntry.sizeof);
        assert(ok, "out of memory");
        pel = cast(PelEntry*) blk.ptr;
        pcap = ncap;
    }

    private void dropAges() @nogc nothrow @trusted
    {
        if (age !is null)
            KeyspaceAllocator.instance.deallocate((cast(void*) age)[0 .. acap * Aged.sizeof]);
        age = null;
        alen = acap = 0;
    }

    private void addAge(const Aged a) @nogc nothrow
    {
        if (alen >= 64 && alen > 2 * plen) // mostly what is no more
        {
            dropAges();
            return; // (made again when asked for: this one is not in the list yet)
        }
        if (alen == acap)
        {
            immutable ncap = acap ? acap * 2 : 8;
            void[] blk = age is null ? null : (cast(void*) age)[0 .. acap * Aged.sizeof];
            immutable ok = regrow(KeyspaceAllocator.instance, blk, ncap * Aged.sizeof);
            assert(ok, "out of memory");
            age = cast(Aged*) blk.ptr;
            acap = ncap;
        }
        auto h = age[0 .. alen + 1];
        size_t i = alen++;
        while (i > 0 && a.before(h[(i - 1) / 2]))
        {
            h[i] = h[(i - 1) / 2];
            i = (i - 1) / 2;
        }
        h[i] = a;
    }

    /// Takes out the one on top.
    private void nextAge() @nogc nothrow
    {
        immutable last = age[--alen];
        auto h = age[0 .. alen];
        if (alen == 0)
            return;
        size_t i;
        for (;;)
        {
            size_t k = 2 * i + 1;
            if (k >= h.length)
                break;
            if (k + 1 < h.length && h[k + 1].before(h[k]))
                k++;
            if (!h[k].before(last))
                break;
            h[i] = h[k];
            i = k;
        }
        h[i] = last;
    }

    /// The pending entry, still in `st`, that was delivered the longest ago. Null if there is none.
    const(PelEntry)* oldest(ref Stream st) @nogc nothrow
    {
        if (plen == 0)
            return null;
        if (age is null)
            foreach (ref e; pending)
                addAge(Aged(e.deliveryTimeMs, e.id));
        while (alen)
        {
            immutable i = pelFind(age[0].id);
            if (i >= 0 && pel[i].deliveryTimeMs == age[0].time && st.getEntry(pel[i].id, (pairs) => 0) >= 0)
                return &pel[i];
            nextAge(); // (an entry gone from the stream does not come back)
        }
        return null;
    }

    /// The ids of those delivered at `until` or before, the longest ago first, as many as there is room for.
    /// The caller delivers them again.
    size_t takeOldest(ref Stream st, ulong until, StreamID[] ids) @nogc nothrow
    {
        size_t n;
        while (n < ids.length)
        {
            auto e = oldest(st);
            if (e is null || e.deliveryTimeMs > until)
                break;
            ids[n++] = e.id;
            immutable at = age[0];
            while (alen && age[0] == at) // (there twice if delivered twice in the same ms)
                nextAge();
        }
        return n;
    }

    /// The pending entries from this id on.
    const(PelEntry)[] pendingFrom(StreamID id) const @nogc nothrow
    {
        return pending[pelLowerBound(id) .. $];
    }

    /// How many each consumer has pending, to its `pending`.
    void countPending() @nogc nothrow
    {
        foreach (i; 0 .. consumers.capacity)
            if (consumers.slotLive(i))
                consumers.valAt(i).pending = 0;
        foreach (ref e; pending)
            if (auto c = e.nobodys ? null : consumers.get(e.consumer))
                c.pending++;
    }

    /// Takes out all of the consumer `name`; how many there were.
    size_t pelRemoveOf(scope const(char)[] name) @nogc nothrow
    {
        size_t keep;
        foreach (i; 0 .. plen)
            if (!pel[i].of(name))
            {
                if (keep != i)
                    pel[keep] = pel[i];
                keep++;
            }
        immutable gone = plen - keep;
        plen = keep;
        return gone;
    }

    ptrdiff_t pelFind(StreamID id) const @nogc nothrow
    {
        auto i = pelLowerBound(id);
        return i < plen && pel[i].id == id ? cast(ptrdiff_t) i : -1;
    }

    bool pelRemove(StreamID id) @nogc nothrow
    {
        auto i = pelFind(id);
        if (i < 0)
            return false;
        plen--;
        if (cast(size_t) i < plen / 2)
        {
            memmove(pel + 1, pel, i * PelEntry.sizeof);
            pel++;
            pskip++;
        }
        else
            memmove(&pel[i], &pel[i + 1], (plen - i) * PelEntry.sizeof);
        if (plen == 0)
        {
            pel -= pskip;
            pskip = 0;
        }
        return true;
    }
}

/// What the groups have pending of an entry that is deleted: it stays, goes too, or keeps the entry (which also stays
/// while some group has not read it).
public enum Refs : ubyte { keep, drop, acked }

public struct Stream
{
    private SEntry* entries; // the first there is
    private size_t len;
    private size_t cap; // of the block: the free places before the first, the entries, those after
    private size_t skip; // free places before the first: the oldest go without the others moving
    StreamID lastId; // survives even when all entries are gone
    ulong entriesAdded; // total ever XADDed (monotonic; XINFO entries-added)
    StreamID maxDeletedId; // greatest id ever XDELeted (XINFO max-deleted-entry-id)
    HashMap!(Group, KeyspaceAllocator) groups; // consumer groups by name
    Idmp* idmp; // what XADD IDMP remembers; null: it was never used here

    /// XINFO recorded-first-entry-id: the id of the oldest live entry, or 0-0.
    @property StreamID recordedFirstId() const @nogc nothrow
    {
        return len ? entries[0].id : StreamID(0, 0);
    }

    @property size_t length() const @nogc nothrow
    {
        return len;
    }

    void free() @nogc nothrow @trusted
    {
        foreach (i; 0 .. len)
            freeEntry(i);
        if (entries !is null)
            KeyspaceAllocator.instance.deallocate((cast(void*)(entries - skip))[0 .. cap * SEntry.sizeof]);
        entries = null;
        len = cap = skip = 0;
        lastId = StreamID(0, 0);
        entriesAdded = 0;
        maxDeletedId = StreamID(0, 0);
        groups.free();
        Idmp.drop(idmp);
    }

    /// Independent deep copy — entries, id/counter metadata, and every consumer
    /// group (each via `Group.dup`). Used by `RObj.deepDup` for COPY/MOVE. The
    /// result shares no memory with `this`.
    Stream dup() const @nogc nothrow @trusted
    {
        auto src = cast(Stream*)&this;
        Stream s;
        src.walkRange(StreamID.minId, StreamID.maxId, 0, (id, pairs) {
            s.add(id, pairs);
            return 0;
        });
        s.lastId = lastId; // survives an empty stream
        s.entriesAdded = entriesAdded;
        s.maxDeletedId = maxDeletedId;
        foreach (gi; 0 .. src.groups.capacity)
            if (src.groups.slotLive(gi))
                s.groups.set(src.groups.keyAt(gi), src.groups.valAt(gi).dup());
        if (idmp !is null)
            s.idmp = idmp.dup();
        return s;
    }

    /// Fetches one entry's fields; returns dg's result, or -1 when absent.
    int getEntry(StreamID id,
            scope int delegate(const(FieldPair)[] pairs) @nogc nothrow dg) const @nogc nothrow
    {
        auto i = lowerBound(id);
        if (i >= len || entries[i].id != id)
            return -1;
        return dg(entries[i].pairs[0 .. entries[i].npairs]);
    }

    /// Newest live entry (XINFO last-entry); returns dg's result, or -1 if empty.
    int getLast(scope int delegate(StreamID id, const(FieldPair)[] pairs) @nogc nothrow dg) const @nogc nothrow
    {
        if (len == 0)
            return -1;
        auto e = &entries[len - 1];
        return dg(e.id, e.pairs[0 .. e.npairs]);
    }

    /// First existing entry id strictly greater than after; ok=false at end.
    StreamID nextAfter(StreamID after, out bool ok) const @nogc nothrow
    {
        auto start = after.seq == ulong.max ? StreamID(after.ms + 1, 0) : StreamID(after.ms,
                after.seq + 1);
        auto i = lowerBound(start);
        if (i >= len)
            return StreamID(0, 0);
        ok = true;
        return entries[i].id;
    }

    /// May an entry have been deleted from the middle of what there is to read from
    /// `cur` on? (What the trims take is not in the middle.)
    private bool holesFrom(StreamID cur) const @nogc nothrow
    {
        immutable none = StreamID(0, 0);
        if (len == 0 || maxDeletedId == none)
            return false;
        if (cur == none)
            return maxDeletedId > entries[0].id;
        return maxDeletedId > cur || maxDeletedId == cur && cur >= entries[0].id;
    }

    /// How many entries had been added when `id` was, -1 = there is no saying.
    long addedUpTo(StreamID id) const @nogc nothrow
    {
        if (entriesAdded == 0 || id > lastId)
            return -1;
        if (len == 0 || id == lastId)
            return entriesAdded;
        if (id < entries[0].id)
            return holesFrom(id) ? -1 : entriesAdded - len;
        return id == entries[0].id && maxDeletedId < id ? entriesAdded - len + 1 : -1;
    }

    /// The entries-read of a group that stood at `cur` with `had`, once it reads `id`.
    long readNext(StreamID cur, long had, StreamID id) const @nogc nothrow
    {
        return had >= 0 && len && cur >= entries[0].id && !holesFrom(cur) ? had + 1 : addedUpTo(id);
    }

    /// XINFO lag of a group: how many entries it has not read; false = there is no saying.
    /// (Which cases have an answer is as in Valkey, tried against it.)
    bool lagOf(StreamID cur, long read, out long lag) const @nogc nothrow
    {
        if (entriesAdded == 0)
            return true;
        if (len == 0)
            return read >= 0 || cur <= lastId;
        if (read >= 0 && cur >= entries[0].id)
        {
            if (holesFrom(cur))
                return cur == lastId;
            lag = entriesAdded - read;
            return true;
        }
        immutable n = addedUpTo(cur);
        lag = entriesAdded - n;
        return n >= 0;
    }

    /// Count of live entries with id strictly greater than `after` — a consumer
    /// group's lag (how many entries it has not yet been delivered). Sorted array
    /// ⇒ one binary search.
    size_t countAfter(StreamID after) const @nogc nothrow
    {
        auto start = after.seq == ulong.max ? StreamID(after.ms + 1, 0) : StreamID(after.ms,
                after.seq + 1);
        return len - lowerBound(start);
    }

    /// ID for XADD *: current ms, or lastId.ms with a bumped sequence when the
    /// clock has not advanced (or went backwards). When the sequence is exhausted
    /// at lastId.ms (e.g. a future timestamp with seq=u64max), roll over into the
    /// next millisecond rather than overflowing the sequence.
    StreamID nextId(ulong wallMs) const @nogc nothrow
    {
        if (wallMs > lastId.ms)
            return StreamID(wallMs, 0);
        if (lastId.seq == ulong.max)
            return StreamID(lastId.ms + 1, 0);
        return StreamID(lastId.ms, lastId.seq + 1);
    }

    /// ID for XADD `ms-*` (explicit ms, auto sequence). seq=0 when ms is ahead of
    /// lastId.ms; the next sequence when equal (fails on u64 exhaustion); fails
    /// when ms < lastId.ms (can't produce an increasing id). Empty stream keeps
    /// lastId=0-0, so `0-*` on a fresh stream yields 0-1.
    bool nextSeqForMs(ulong ms, out StreamID id) @nogc nothrow
    {
        if (ms > lastId.ms)
        {
            id = StreamID(ms, 0);
            return true;
        }
        if (ms == lastId.ms)
        {
            if (lastId.seq == ulong.max)
                return false; // sequence exhausted for this ms
            id = StreamID(ms, lastId.seq + 1);
            return true;
        }
        return false; // ms < lastId.ms
    }

    private void grow() @nogc nothrow // (`skip` is 0)
    {
        immutable ncap = cap ? cap * 2 : 8;
        void[] blk = entries is null ? null : (cast(void*) entries)[0 .. cap * SEntry.sizeof];
        immutable ok = regrow(KeyspaceAllocator.instance, blk, ncap * SEntry.sizeof);
        assert(ok, "out of memory");
        entries = cast(SEntry*) blk.ptr;
        cap = ncap;
    }

    /// Appends one entry, copying the pairs. Fails unless id > lastId.
    bool add(StreamID id, scope const(FieldPair)[] src) @nogc nothrow
    {
        if (id <= lastId)
            return false;
        if (skip + len == cap && skip)
        {
            import core.stdc.string : memmove;

            // back to the start of the block. With few places won it grows below, or each
            // of the next ones would move them all again.
            immutable few = skip < cap / 4;
            memmove(entries - skip, entries, len * SEntry.sizeof);
            entries -= skip;
            skip = 0;
            if (few)
                grow();
        }
        else if (len == cap)
            grow();
        auto e = &entries[len];
        e.id = id;
        e.npairs = src.length;
        e.pairs = cast(FieldPair*) KeyspaceAllocator.instance.allocate(src.length * FieldPair.sizeof).ptr;
        assert(e.pairs !is null, "out of memory");
        foreach (i, ref p; src)
        {
            e.pairs[i].field = mallocDup(p.field);
            e.pairs[i].value = mallocDup(p.value);
        }
        len++;
        lastId = id;
        entriesAdded++;
        return true;
    }

    /// XDEL: removes one exact id. lastId is untouched.
    bool removeId(StreamID id) @nogc nothrow
    {
        import core.stdc.string : memmove;

        auto i = lowerBound(id);
        if (i >= len || entries[i].id != id)
            return false;
        freeEntry(i);
        len--;
        if (i < len / 2)
        {
            memmove(entries + 1, entries, i * SEntry.sizeof);
            entries++;
            skip++;
        }
        else
            memmove(&entries[i], &entries[i + 1], (len - i) * SEntry.sizeof);
        if (id > maxDeletedId) // XINFO max-deleted-entry-id (XDEL only, not trim)
            maxDeletedId = id;
        return true;
    }

    /// XTRIM MAXLEN: keeps only the newest maxlen entries. `limit` (0 = unlimited)
    /// caps how many are dropped in one call (the ~ ... LIMIT form). Returns the
    /// dropped count.
    size_t trimMaxLen(size_t maxlen, size_t limit = 0, Refs refs = Refs.keep) @nogc nothrow
    {
        if (len <= maxlen)
            return 0;
        auto drop = len - maxlen;
        if (refs == Refs.acked)
            return dropAcked(limit && drop > limit ? limit : drop, StreamID.maxId);
        if (limit && drop > limit)
            drop = limit;
        return dropOldest(drop, refs);
    }

    /// XTRIM MINID: drops entries with id < minid (oldest first). `limit`
    /// (0 = unlimited) caps how many are dropped. Returns the dropped count.
    size_t trimMinId(StreamID minid, size_t limit = 0, Refs refs = Refs.keep) @nogc nothrow
    {
        if (refs == Refs.acked)
            return dropAcked(limit ? limit : size_t.max, minid);
        auto drop = lowerBound(minid); // entries with id strictly below minid
        if (limit && drop > limit)
            drop = limit;
        return dropOldest(drop, refs);
    }

    /// Drop the `drop` oldest entries. Shared by the trims.
    private size_t dropOldest(size_t drop, Refs refs) @nogc nothrow
    {
        if (refs == Refs.drop)
            foreach (g; 0 .. groups.capacity)
                if (groups.slotLive(g))
                    foreach (i; 0 .. drop)
                        if (!groups.valAt(g).pelRemove(entries[i].id) && groups.valAt(g).pendingFrom(entries[i].id).length == 0)
                            break; // nor any of those after
        foreach (i; 0 .. drop)
            freeEntry(i);
        return moveOn(drop);
    }

    /// Drop the `want` oldest, of those before `below`, that no group has pending nor has still to read.
    private size_t dropAcked(size_t want, StreamID below) @nogc nothrow @trusted
    {
        import core.stdc.string : memmove;

        auto read = StreamID.maxId; // by all the groups
        foreach (g; 0 .. groups.capacity)
            if (groups.slotLive(g) && groups.valAt(g).lastDelivered < read)
                read = groups.valAt(g).lastDelivered;
        size_t n, kept;
        for (size_t i = 0; i < len && n < want && entries[i].id < below && entries[i].id <= read; i++)
        {
            bool held;
            foreach (g; 0 .. groups.capacity)
                if (groups.slotLive(g) && groups.valAt(g).pelFind(entries[i].id) >= 0)
                {
                    held = true;
                    break;
                }
            if (!held)
            {
                freeEntry(i);
                n++;
            }
            else
            {
                if (n)
                    entries[kept] = entries[i];
                kept++;
            }
        }
        if (n && kept) // those kept go beside the others
            memmove(entries + n, entries, kept * SEntry.sizeof);
        return moveOn(n);
    }

    /// The first `drop` places are free.
    private size_t moveOn(size_t drop) @nogc nothrow
    {
        entries += drop;
        skip += drop;
        len -= drop;
        if (len == 0)
        {
            entries -= skip;
            skip = 0;
        }
        return drop;
    }

    private void freeEntry(size_t i) @nogc nothrow @trusted
    {
        foreach (j; 0 .. entries[i].npairs)
        {
            entries[i].pairs[j].field.freeSlice;
            entries[i].pairs[j].value.freeSlice;
        }
        KeyspaceAllocator.instance.deallocate(
            (cast(void*) entries[i].pairs)[0 .. entries[i].npairs * FieldPair.sizeof]);
    }

    /// First index with id >= target.
    private size_t lowerBound(StreamID target) const @nogc nothrow
    {
        size_t lo = 0, hi = len;
        while (lo < hi)
        {
            auto mid = lo + (hi - lo) / 2;
            if (entries[mid].id < target)
                lo = mid + 1;
            else
                hi = mid;
        }
        return lo;
    }

    /// The entries from `start` on, at most `count` (0: all), good until the stream changes.
    inout(SEntry)[] entriesFrom(StreamID start, size_t count) inout @nogc nothrow
    {
        immutable i = lowerBound(start);
        return entries[i .. count && count < len - i ? i + count : len];
    }

    /// Those with start <= id <= end, good until the stream changes.
    inout(SEntry)[] entriesIn(StreamID start, StreamID end) inout @nogc nothrow
    {
        immutable lo = lowerBound(start);
        size_t hi = end < lastId ? lowerBound(end) : len;
        if (hi < len && entries[hi].id == end)
            hi++;
        return lo < hi ? entries[lo .. hi] : null;
    }

    /// Iterates entries with start <= id <= end, at most count (0 = no limit).
    int walkRange(StreamID start, StreamID end, size_t count,
            scope int delegate(StreamID id, const(FieldPair)[] pairs) @nogc nothrow dg) const @nogc nothrow
    {
        size_t emitted = 0;
        for (auto i = lowerBound(start); i < len; i++)
        {
            if (entries[i].id > end)
                break;
            if (count && emitted == count)
                break;
            auto r = dg(entries[i].id, entries[i].pairs[0 .. entries[i].npairs]);
            if (r)
                return r;
            emitted++;
        }
        return 0;
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

unittest // ordering, lastId, rejection of non-increasing IDs
{
    Stream s;
    scope (exit)
        s.free();
    FieldPair[1] p = [FieldPair("k", "v")];
    assert(s.add(StreamID(5, 0), p[]));
    assert(s.add(StreamID(5, 1), p[]));
    assert(s.add(StreamID(9, 0), p[]));
    assert(!s.add(StreamID(9, 0), p[])); // equal
    assert(!s.add(StreamID(5, 2), p[])); // smaller ms
    assert(s.length == 3);
    assert(s.lastId == StreamID(9, 0));
}

unittest // nextId semantics
{
    Stream s;
    scope (exit)
        s.free();
    assert(s.nextId(100) == StreamID(100, 0));
    FieldPair[1] p = [FieldPair("a", "b")];
    s.add(StreamID(100, 0), p[]);
    assert(s.nextId(100) == StreamID(100, 1)); // same ms bumps seq
    assert(s.nextId(50) == StreamID(100, 1)); // clock went backwards
    assert(s.nextId(101) == StreamID(101, 0));
}

unittest // range queries
{
    Stream s;
    scope (exit)
        s.free();
    foreach (i; 1 .. 6) // ids 1-0 .. 5-0
    {
        FieldPair[1] p = [FieldPair("n", "x")];
        s.add(StreamID(i, 0), p[]);
    }
    size_t n;
    ulong firstMs, lastMs;
    s.walkRange(StreamID(2, 0), StreamID(4, ulong.max), 0, (id, pairs) {
        if (n == 0)
            firstMs = id.ms;
        lastMs = id.ms;
        n++;
        return 0;
    });
    assert(n == 3 && firstMs == 2 && lastMs == 4);

    n = 0;
    s.walkRange(StreamID.minId, StreamID.maxId, 2, (id, pairs) { n++; return 0; });
    assert(n == 2); // COUNT honored

    n = 0;
    s.walkRange(StreamID(5, 1), StreamID.maxId, 0, (id, pairs) { n++; return 0; });
    assert(n == 0); // past the end

    // exclusive read pattern used by XREAD: everything > (3,0)
    n = 0;
    s.walkRange(StreamID(3, 1), StreamID.maxId, 0, (id, pairs) { n++; return 0; });
    assert(n == 2);
}

unittest // multiple field pairs are copied and retrievable
{
    Stream s;
    scope (exit)
        s.free();
    FieldPair[2] p = [FieldPair("name", "alice"), FieldPair("age", "30")];
    s.add(StreamID(1, 0), p[]);
    bool checked;
    s.walkRange(StreamID.minId, StreamID.maxId, 0, (id, pairs) {
        assert(pairs.length == 2);
        assert(pairs[0].field == "name" && pairs[0].value == "alice");
        assert(pairs[1].field == "age" && pairs[1].value == "30");
        checked = true;
        return 0;
    });
    assert(checked);
}

unittest // the pending entries do what an array does, from whichever side they go
{
    import std.random : Random, uniform;
    import std.algorithm : canFind, countUntil, filter, sort;
    import std.array : array;

    auto rnd = Random(3);
    static immutable names = ["a", "b", "c"];
    foreach (round; 0 .. 40)
    {
        Group g;
        scope (exit)
            g.free();
        PelEntry[] a;
        ulong next = 1000;
        foreach (step; 0 .. 1500)
        {
            immutable k = uniform(0, 100, rnd);
            if (k < 50 || a.length == 0)
            {
                immutable id = StreamID(k < 45 ? next++ : uniform(0, next, rnd), 1);
                immutable who = names[uniform(0, 3, rnd)];
                immutable at = a.countUntil!(x => x.id == id);
                if (at >= 0)
                    a[at].consumer = who;
                else
                    a ~= PelEntry(id, who, 1, 1);
                g.pelSet(id, who, 1, 1);
                a.sort!((x, y) => x.id < y.id);
            }
            else if (k < 99)
            {
                immutable i = k < 85 ? uniform(0, a.length < 4 ? a.length : 4, rnd) : uniform(0, a.length, rnd);
                assert(g.pelRemove(a[i].id));
                assert(!g.pelRemove(a[i].id));
                a = a[0 .. i] ~ a[i + 1 .. $];
            }
            else
            {
                immutable who = names[uniform(0, 3, rnd)], n = a.length;
                a = a.filter!(x => x.consumer != who).array;
                assert(g.pelRemoveOf(who) == n - a.length);
            }
            assert(g.pending == a);
            assert(g.pskip + g.plen <= g.pcap);
        }
    }
}

unittest // entries that go at the start, in the middle and at the end, while others come
{
    import std.random : Random, uniform;

    static bool same(ref Stream st, const ulong[] model)
    {
        size_t n;
        bool ok = st.length == model.length;
        st.walkRange(StreamID.minId, StreamID.maxId, 0, (id, pairs) {
            ok = ok && n < model.length && id.ms == model[n] && pairs.length == 1 && pairs[0].value.length == 1 + id.ms % 7;
            n++;
            return 0;
        });
        return ok && n == model.length && st.skip + st.len <= st.cap;
    }

    auto rnd = Random(5);
    foreach (most; [1, 3, 20, 300])
    {
        Stream st;
        ulong[] model;
        foreach (ulong i; 1 .. 3000)
        {
            FieldPair[1] p = [FieldPair("f", "1234567"[0 .. 1 + i % 7])];
            assert(st.add(StreamID(i, 0), p[]));
            model ~= i;
            switch (uniform(0, 12, rnd))
            {
            case 0:
                immutable at = uniform(0, model.length, rnd);
                assert(st.removeId(StreamID(model[at], 0)) && !st.removeId(StreamID(model[at], 0)));
                model = model[0 .. at] ~ model[at + 1 .. $];
                break;
            case 1:
                assert(st.removeId(StreamID(model[0], 0)));
                model = model[1 .. $];
                break;
            case 2: .. case 9:
                immutable drop = model.length > most ? model.length - most : 0;
                assert(st.trimMaxLen(most) == drop);
                model = model[drop .. $];
                break;
            default:
            }
            if (i % 16 == 0 || i < 100)
                assert(same(st, model));
        }
        assert(st.trimMaxLen(0) == model.length && st.length == 0 && st.skip == 0);
        st.free();
    }
}
