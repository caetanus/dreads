module dreads.list;

// Redis LIST backed by a listpack-lite packed Segment (dreads.packedlist): the
// element BYTES live INLINE in one contiguous block — no per-element node/malloc and
// no pointer-to-heap per value. This is the Phase-2 win the cache-miss A/B pinned
// (see list-deque-refactor-plan): the old linked list and the Deque!StrVal both paid
// one value-cache-miss per element because the value sat OUTSIDE the container;
// packing it inline makes LRANGE stream in cache-line order and drops the per-element
// allocation. Push/pop stay O(1) amortized at both ends (a head byte-cursor makes
// popFront allocation-free; a front gap feeds pushFront). LINSERT/LREM/LSET move the
// bytes of the shorter side, once. free()/gatherBlocks touch ONE block, not N.
//
// PHASE 2a: a single Segment is the whole list (small/medium — the 90% case). PHASE
// 2b (follow-up) promotes huge lists to a Deque!Segment quicklist so a giant list
// isn't one giant contiguous block; the Segment is reused as the node there.

import dreads.packedlist : Segment;

public struct DList
{
    private Segment seg;
    // Lifetime queue counters (native queue metrics; free — DList still fits the
    // RObj union's SmallZSet-sized slack). `seg.length` is the live depth.
    private ulong enq_;
    // Which list this is, for a ListSeekHint; 0: nobody holds one, or none holds any more.
    private ulong mark_;

    this(this) @nogc nothrow
    {
        mark_ = 0; // another list
    }

    @property size_t length() const @nogc nothrow @trusted
    {
        return seg.length;
    }

    /// Live bytes held by this list: payload plus the per-entry length fields.
    /// O(1) — the segment tracks it because the quicklist caps a node by it —
    /// which is what makes a byte-bounded queue affordable at all (summing the
    /// elements would be O(n) on every publish).
    @property ulong usedBytes() const @nogc nothrow
    {
        return seg.usedBytes;
    }

    /// What a value of `n` bytes takes of them.
    static size_t entryCost(size_t n) @nogc nothrow { return Segment.entryCost(n); }

    @property ulong enqueued() const @nogc nothrow
    {
        return enq_;
    }

    @property ulong dequeued() const @nogc nothrow
    {
        return enq_ - seg.length; // (each in and not out is there)
    }

    /// Release the packed block. The RObj union free() dispatch calls this (the
    /// Segment's ~this is never auto-run for a union member). Leaves seg empty +
    /// reusable (the next push re-allocates).
    void free() @nogc nothrow @trusted
    {
        seg.free();
        mark_ = 0;
    }

    /// Off-loop lazyfree: record the one backing block, freeing NOTHING. The RObj
    /// shell is discarded by the caller, so ~this never runs.
    void gatherBlocks(scope void delegate(void*, size_t) @nogc nothrow add) @nogc nothrow @trusted
    {
        seg.gatherBlocks(add);
    }

    void pushFront(scope const(char)[] v) @nogc nothrow @trusted
    {
        seg.pushFront(v);
        enq_++;
        mark_ = 0;
    }

    void pushBack(scope const(char)[] v) @nogc nothrow @trusted
    {
        seg.pushBack(v);
        enq_++;
    }

    /// Valid only while the element stays in the list (until the next mutation).
    const(char)[] front() const @nogc nothrow @trusted
    {
        assert(seg.length > 0);
        return seg.front;
    }

    const(char)[] back() const @nogc nothrow @trusted
    {
        assert(seg.length > 0);
        return seg.back;
    }

    void popFront() @nogc nothrow @trusted
    {
        assert(seg.length > 0);
        seg.popFront();
    }

    void popBack() @nogc nothrow @trusted
    {
        assert(seg.length > 0);
        seg.popBack();
    }

    // Redis index (negative counts from the tail) -> logical [0, len); -1 if OOB.
    private long logical(long idx) const @nogc nothrow @trusted
    {
        immutable n = cast(long) seg.length;
        if (idx < 0)
            idx += n;
        return (idx < 0 || idx >= n) ? -1 : idx;
    }

    const(char)[] at(long idx, out bool ok) const @nogc nothrow @trusted
    {
        immutable i = logical(idx);
        if (i < 0)
            return null;
        ok = true;
        return seg[cast(size_t) i];
    }

    // A ListSeekHint is stale after these three: the first counts as in and out.

    /// LSET
    bool setAt(long idx, scope const(char)[] v) @nogc nothrow @trusted
    {
        immutable i = logical(idx);
        if (i < 0)
            return false;
        seg.replace(cast(size_t) i, v);
        enq_++;
        return true;
    }

    /// LINSERT: insert v before/after the first element equal to pivot. Returns the new length, or -1.
    long insertAround(scope const(char)[] pivot, scope const(char)[] v, bool before) @nogc nothrow @trusted
    {
        if (!seg.insertAround(pivot, v, before))
            return -1;
        enq_++;
        mark_ = 0;
        return cast(long) seg.length;
    }

    /// LREM: rcount > 0 removes from head, < 0 from tail, 0 all.
    long remove(long rcount, scope const(char)[] v) @nogc nothrow @trusted
    {
        // (-(rcount + 1) + 1: there is no -long.min)
        immutable most = rcount == 0 ? size_t.max : rcount > 0 ? cast(size_t) rcount : cast(size_t)(-(rcount + 1)) + 1;
        return cast(long) seg.remove(v, most, rcount < 0);
    }

    /// From the last to the first.
    int walkBack(scope int delegate(const(char)[] v) @nogc nothrow dg) const @nogc nothrow @trusted
    {
        return seg.walkBack(dg);
    }

    /// Iterates elements [start .. start+cnt) (start may be negative, Redis-style).
    int walkRange(long start, size_t cnt,
            scope int delegate(const(char)[] v) @nogc nothrow dg) const @nogc nothrow @trusted
    {
        immutable n = cast(long) seg.length;
        long s = start < 0 ? start + n : start;
        if (s < 0 || s >= n)
            return 0;
        return seg.walkRange(cast(size_t) s, cnt, dg);
    }

    int opApply(scope int delegate(const(char)[] v) @nogc nothrow dg) const @nogc nothrow @trusted
    {
        return seg.opApply(dg);
    }

    /// walkRange that goes on where one before it ended (Kafka's fetch): O(cnt), not
    /// O(start + cnt). The hint holds while the list is the same one and only got more at
    /// its back: what is before an entry is then as it was, wherever the block has gone.
    /// Otherwise it is not used.
    int walkRangeHinted(ref ListSeekHint h, long start, size_t cnt,
            scope int delegate(const(char)[] v) @nogc nothrow dg) @nogc nothrow @trusted
    {
        import core.atomic : atomicOp;

        static shared ulong marks;

        immutable n = cast(long) seg.length;
        immutable s = start < 0 ? start + n : start;
        if (s < 0 || s >= n)
            return 0;
        if (mark_ == 0)
            mark_ = atomicOp!"+="(marks, 1);
        if (h.mark != mark_ || h.gone != dequeued)
            h = ListSeekHint(mark_, dequeued, 0, size_t.max);
        return seg.walkCursor(h.off, h.idx, cast(size_t) s, cnt, dg);
    }
}

/// For DList.walkRangeHinted: where entry `idx` of the list `mark` begins, after `gone`
/// entries had left it. Plain data; zero-init: none.
public struct ListSeekHint
{
    ulong mark;
    ulong gone;
    size_t off;
    size_t idx;
}

static assert(DList.sizeof == 48); // (the allocator's next size is 64)

unittest // a hint holds while the list only got more at its back, and is told from another list's
{
    DList l;
    scope (exit)
        l.free();
    void fill(int from, int to, int size)
    {
        char[64] b;
        foreach (i; from .. to)
        {
            b[] = cast(char)('a' + i % 26);
            l.pushBack(b[0 .. size + i % 7]);
        }
    }

    // reads `n` from `at` with the hint, and wants what there is; true: it went on from there
    bool same(ref ListSeekHint h, size_t at, size_t n)
    {
        immutable held = h.mark != 0 && h.mark == l.mark_ && h.gone == l.dequeued && h.idx == at;
        size_t i = at;
        l.walkRangeHinted(h, at, n, (const(char)[] v) @nogc nothrow {
            bool ok;
            assert(l.at(i++, ok) == v && ok);
            return 0;
        });
        assert(i == (at + n < l.length ? at + n : l.length));
        return held;
    }

    ListSeekHint h;
    fill(0, 100, 10);
    assert(!same(h, 0, 30));
    assert(same(h, 30, 30));
    fill(100, 400, 20); // (the block grows)
    assert(same(h, 60, 200));
    l.popFront();
    assert(!same(h, 260, 10));
    fill(400, 500, 20);
    assert(same(h, 270, 10));
    l.popBack();
    l.pushBack("another one");
    assert(!same(h, 280, 10));
    l.pushFront("before all");
    assert(!same(h, 290, 10));
    assert(l.setAt(3, "set to something longer"));
    assert(!same(h, 300, 10));
    assert(l.insertAround("before all", "after the first", false) > 0);
    assert(!same(h, 310, 10));
    // the same place, the same numbers, other values
    l.free();
    l = DList.init;
    fill(0, 100, 10);
    h = ListSeekHint.init;
    same(h, 0, 50);
    l.free();
    l = DList.init;
    fill(0, 100, 11);
    assert(!same(h, 50, 30));
}

unittest // push/pop both ends
{
    DList l;
    scope (exit)
        l.free();
    l.pushBack("b");
    l.pushFront("a");
    l.pushBack("c");
    assert(l.length == 3);
    assert(l.front == "a" && l.back == "c");
    l.popFront();
    assert(l.front == "b");
    l.popBack();
    assert(l.back == "b" && l.length == 1);
    l.popBack();
    assert(l.length == 0);
}

unittest // indexing, negative indexes, setAt
{
    DList l;
    scope (exit)
        l.free();
    foreach (v; ["zero", "one", "two", "three"])
        l.pushBack(v);
    bool ok;
    assert(l.at(0, ok) == "zero" && ok);
    assert(l.at(3, ok) == "three");
    assert(l.at(-1, ok) == "three");
    assert(l.at(-4, ok) == "zero");
    ok = false;
    l.at(4, ok);
    assert(!ok);
    l.at(-5, ok);
    assert(!ok);
    assert(l.setAt(1, "ONE"));
    assert(l.at(1, ok) == "ONE");
    assert(l.setAt(-1, "THREE"));
    assert(l.back == "THREE");
    assert(!l.setAt(10, "nope"));
}

unittest // LSET resize (new value a different length) keeps order + bytes
{
    DList l;
    scope (exit)
        l.free();
    foreach (v; ["a", "bb", "ccc"])
        l.pushBack(v);
    assert(l.setAt(1, "LONGER-VALUE"));
    bool ok;
    assert(l.at(0, ok) == "a");
    assert(l.at(1, ok) == "LONGER-VALUE");
    assert(l.at(2, ok) == "ccc");
    assert(l.length == 3);
}

unittest // LREM semantics
{
    DList l;
    scope (exit)
        l.free();
    foreach (v; ["x", "a", "x", "b", "x", "c"])
        l.pushBack(v);
    assert(l.remove(1, "x") == 1); // first from head
    bool ok;
    assert(l.at(0, ok) == "a");
    assert(l.remove(-1, "x") == 1); // first from tail
    assert(l.length == 4);
    assert(l.remove(0, "x") == 1); // all remaining
    assert(l.length == 3);
    char[8] all;
    size_t n;
    foreach (v; l)
        all[n++] = v[0];
    assert(all[0 .. n] == "abc");
}

unittest // LINSERT
{
    DList l;
    scope (exit)
        l.free();
    foreach (v; ["a", "b", "d"])
        l.pushBack(v);
    assert(l.insertAround("b", "c", false) == 4); // after b
    assert(l.insertAround("a", "A", true) == 5); // before a
    char[8] got;
    size_t n;
    foreach (v; l)
        got[n++] = v[0];
    assert(got[0 .. n] == "Aabcd");
    assert(l.insertAround("zz", "x", true) == -1); // pivot absent
}

unittest // walkRange
{
    DList l;
    scope (exit)
        l.free();
    foreach (v; ["0", "1", "2", "3", "4"])
        l.pushBack(v);
    char[8] got;
    size_t n;
    l.walkRange(1, 3, (v) { got[n++] = v[0]; return 0; });
    assert(got[0 .. n] == "123");
    // negative start + over-long count clamps
    n = 0;
    l.walkRange(-2, 10, (v) { got[n++] = v[0]; return 0; });
    assert(got[0 .. n] == "34");
}

unittest // queue counters + reuse after free
{
    DList l;
    scope (exit)
        l.free();
    l.pushBack("a");
    l.pushBack("b");
    l.pushFront("c");
    l.popFront();
    assert(l.enqueued == 3 && l.dequeued == 1 && l.length == 2);
}

unittest // large round-trip preserves order and drains clean
{
    DList l;
    scope (exit)
        l.free();
    foreach (i; 0 .. 1000)
    {
        char[8] b;
        import core.stdc.stdio : snprintf;

        auto n = snprintf(b.ptr, b.length, "%d", i);
        l.pushBack(cast(const(char)[]) b[0 .. n]);
    }
    assert(l.length == 1000);
    size_t k;
    foreach (v; l)
    {
        char[8] b;
        import core.stdc.stdio : snprintf;

        auto n = snprintf(b.ptr, b.length, "%d", cast(int) k);
        assert(v == cast(const(char)[]) b[0 .. n]);
        k++;
    }
    foreach (i; 0 .. 1000)
        l.popFront();
    assert(l.length == 0);
}
