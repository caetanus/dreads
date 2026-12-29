module dreads.packedlist;

// Listpack-lite packed segment for the Redis LIST type. The whole point (proven
// by the Phase-1 cache-miss A/B — see list-deque-refactor-plan): store the element
// BYTES INLINE in one contiguous block, NOT a container of pointers-to-heap. Then
// LRANGE streams values in cache-line order (≈0 value-miss) and there is NO
// per-element malloc — one block per segment. A Segment is the whole list while it
// is small; PackedList (below, Phase 2b) chains Segments into a quicklist so both
// ends stay O(1) for arbitrarily large lists.
//
// Entry layout, packed back-to-back between [head, tail):
//     [len : u32] [bytes : len] [len : u32]
// The length is stored at BOTH ends (prefix + trailer) so a forward walk reads the
// prefix and a reverse walk (popBack/back) reads the trailer — O(1) at both ends.
// `head` is a byte cursor: popFront just advances it (no memmove); the dead front
// gap is reclaimed by compaction when it grows past half the block.

import core.stdc.string : memmove, memcpy;
import dreads.alloc : KeyspaceAllocator;

private enum uint HDR = 4; // one u32 length field (there are two per entry)
private enum uint OVH = 2 * HDR; // per-entry overhead (prefix + trailer)

private uint rd32(scope const(ubyte)* p) @nogc nothrow @trusted
{
    return *cast(const(uint)*) p; // amd64 + arm64 (our only targets) allow unaligned loads
}

private void wr32(scope ubyte* p, uint v) @nogc nothrow @trusted
{
    *cast(uint*) p = v;
}

struct Segment
{
    private ubyte* buf;
    private uint cap; // bytes allocated
    private uint head; // byte offset of the first entry
    private uint tail; // one past the last entry's trailer (== used end)
    private uint cnt; // number of entries

    // Copyable like emplace.Deque (so DList/RObj stay copyable — the RObj union is
    // never actually copied, only moved, but the type must remain copyable). A copy
    // DEEP-copies the block, so even an accidental copy can't double-free.
    this(this) @nogc nothrow @trusted
    {
        if (buf)
        {
            auto nblk = KeyspaceAllocator.instance.allocate(cap);
            assert(nblk.ptr !is null, "packed segment copy failed");
            memcpy(nblk.ptr, buf, cap);
            buf = cast(ubyte*) nblk.ptr;
        }
    }

    @property size_t length() const @nogc nothrow { return cnt; }
    @property bool empty() const @nogc nothrow { return cnt == 0; }
    /// Live payload+overhead bytes (what the quicklist caps a node by).
    @property uint usedBytes() const @nogc nothrow { return tail - head; }

    /// Bytes a value of length `n` will occupy (payload + the two length fields).
    static uint entryCost(size_t n) @nogc nothrow { return cast(uint)(OVH + n); }

    pragma(inline, true) private void ensureTail(uint need) @nogc nothrow @trusted
    {
        if (tail + need > cap)
            makeTail(need);
    }

    pragma(inline, false) private void makeTail(uint need) @nogc nothrow @trusted
    {
        // Reclaiming the dead front gap may be enough — cheaper than growing.
        immutable live = tail - head;
        if (head > 0 && live + need <= cap)
        {
            if (live)
                memmove(buf, buf + head, live); // overlapping: shift live bytes to front
            tail = live;
            head = 0;
            return;
        }
        // Grow via allocate + copy + deallocate — NOT the allocator's reallocate:
        // on the composed KeyspaceAllocator, reallocate of a large region-tier block
        // crashes in its internal deallocate (region reclaim is not realloc-safe).
        // allocate/deallocate are the paths every other large value uses. Copying to
        // the front of the fresh block also closes any dead front gap for free.
        uint nc = cap ? cap * 2 : 64;
        while (nc < live + need)
            nc *= 2;
        auto nblk = KeyspaceAllocator.instance.allocate(nc);
        assert(nblk.ptr !is null, "packed segment grow failed");
        auto nb = cast(ubyte*) nblk.ptr;
        if (live)
            memcpy(nb, buf + head, live); // disjoint fresh block
        if (buf)
            KeyspaceAllocator.instance.deallocate((cast(void*) buf)[0 .. cap]);
        buf = nb;
        cap = nc;
        tail = live;
        head = 0;
    }

    void pushBack(scope const(char)[] v) @nogc nothrow @trusted
    {
        immutable len = cast(uint) v.length;
        ensureTail(OVH + len);
        wr32(buf + tail, len);
        if (len)
            memcpy(buf + tail + HDR, v.ptr, len); // (room: ensureTail)
        wr32(buf + tail + HDR + len, len);
        tail += OVH + len;
        cnt++;
    }

    void pushFront(scope const(char)[] v) @nogc nothrow @trusted
    {
        immutable len = cast(uint) v.length;
        immutable need = OVH + len;
        if (head < need)
        {
            // No front slack. Make room: compact toward the far end if the block is
            // big enough, else grow (the new block gets front headroom == need).
            immutable live = tail - head;
            if (cap >= live + need)
            {
                // slide live bytes to the top of the block, opening a front gap
                immutable ntail = cap;
                immutable nhead = cap - live;
                if (live)
                    memmove(buf + nhead, buf + head, live); // overlapping: slide to top
                head = nhead;
                tail = ntail;
            }
            else
            {
                uint nc = cap ? cap * 2 : 64;
                while (nc < live + need)
                    nc *= 2;
                auto nblk = KeyspaceAllocator.instance.allocate(nc);
                assert(nblk.ptr !is null, "packed segment alloc failed");
                auto nb = cast(ubyte*) nblk.ptr;
                immutable nhead = nc - live;
                if (live)
                    memcpy(nb + nhead, buf + head, live); // disjoint fresh block
                if (buf)
                    KeyspaceAllocator.instance.deallocate((cast(void*) buf)[0 .. cap]);
                buf = nb;
                cap = nc;
                head = nhead;
                tail = nc;
            }
        }
        head -= need;
        wr32(buf + head, len);
        if (len)
            memcpy(buf + head + HDR, v.ptr, len);
        wr32(buf + head + HDR + len, len);
        cnt++;
    }

    /// Valid only until the next mutation.
    const(char)[] front() const @nogc nothrow @trusted
    {
        assert(cnt > 0);
        immutable len = rd32(buf + head);
        return (cast(const(char)*) buf + head + HDR)[0 .. len];
    }

    const(char)[] back() const @nogc nothrow @trusted
    {
        assert(cnt > 0);
        immutable len = rd32(buf + tail - HDR);
        return cast(const(char)[]) buf[tail - HDR - len .. tail - HDR];
    }

    void popFront() @nogc nothrow @trusted
    {
        assert(cnt > 0);
        immutable len = rd32(buf + head);
        head += OVH + len;
        cnt--;
        if (cnt == 0)
            head = tail = 0; // fully drained: reset cursors so the block is reused clean
    }

    void popBack() @nogc nothrow @trusted
    {
        assert(cnt > 0);
        immutable len = rd32(buf + tail - HDR);
        tail -= OVH + len;
        cnt--;
        if (cnt == 0)
            head = tail = 0;
    }

    /// Sequential forward walk — O(1) per step (read prefix, advance). This is the
    /// cache-streaming path LRANGE/opApply use; do NOT random-index in a loop.
    int opApply(scope int delegate(const(char)[] v) @nogc nothrow dg) const @nogc nothrow @trusted
    {
        uint off = head;
        foreach (_; 0 .. cnt)
        {
            immutable len = rd32(buf + off);
            auto r = dg((cast(const(char)*) buf + off + HDR)[0 .. len]);
            if (r)
                return r;
            off += OVH + len;
        }
        return 0;
    }

    /// The same from the last to the first.
    int walkBack(scope int delegate(const(char)[] v) @nogc nothrow dg) const @nogc nothrow @trusted
    {
        uint off = tail;
        foreach (_; 0 .. cnt)
        {
            immutable len = rd32(buf + off - HDR);
            if (auto r = dg(cast(const(char)[]) buf[off - HDR - len .. off - HDR]))
                return r;
            off -= OVH + len;
        }
        return 0;
    }

    /// Where entry `i` begins (`i` == length: the end), from the end that is nearer.
    private uint offOf(size_t i) const @nogc nothrow @trusted
    {
        uint off;
        if (i <= cnt / 2)
        {
            off = head;
            foreach (_; 0 .. i)
                off += OVH + rd32(buf + off);
        }
        else
        {
            off = tail;
            foreach (_; i .. cnt)
                off -= OVH + rd32(buf + off - HDR);
        }
        return off;
    }

    /// Makes the `was` bytes at `at` be `now` bytes; what is in them is then to be written. The shorter side
    /// moves. Returns where they are.
    private uint splice(uint at, uint was, uint now) @nogc nothrow @trusted
    {
        immutable before = at - head, behind = tail - at - was;
        if (now <= was)
        {
            immutable d = was - now;
            if (before < behind)
            {
                memmove(buf + head + d, buf + head, before);
                head += d;
                return at + d;
            }
            memmove(buf + at + now, buf + at + was, behind);
            tail -= d;
            return at;
        }
        immutable d = now - was;
        immutable left = head >= d, right = cap - tail >= d;
        if (left && (before < behind || !right))
        {
            memmove(buf + head - d, buf + head, before);
            head -= d;
            return at - d;
        }
        if (right)
        {
            memmove(buf + at + now, buf + at + was, behind);
            tail += d;
            return at;
        }
        immutable live = tail - head + d;
        uint nc = cap ? cap : 64;
        while (nc < live)
            nc *= 2;
        auto nblk = KeyspaceAllocator.instance.allocate(nc);
        assert(nblk.ptr !is null, "packed segment grow failed");
        auto nb = cast(ubyte*) nblk.ptr;
        memcpy(nb, buf + head, before);
        memcpy(nb + before + now, buf + at + was, behind);
        KeyspaceAllocator.instance.deallocate((cast(void*) buf)[0 .. cap]);
        buf = nb;
        cap = nc;
        head = 0;
        tail = live;
        return before;
    }

    private void write(uint at, scope const(char)[] v) @nogc nothrow @trusted
    {
        immutable len = cast(uint) v.length;
        wr32(buf + at, len);
        if (len)
            memcpy(buf + at + HDR, v.ptr, len);
        wr32(buf + at + HDR + len, len);
    }

    /// Entry `i` is `v` from now on. (`v` is not of this list; nor below.)
    void replace(size_t i, scope const(char)[] v) @nogc nothrow @trusted
    {
        assert(i < cnt);
        immutable at = offOf(i);
        write(splice(at, OVH + rd32(buf + at), entryCost(v.length)), v);
    }

    /// Puts `v` before or behind the first entry that is `pivot`; whether there is one.
    bool insertAround(scope const(char)[] pivot, scope const(char)[] v, bool before) @nogc nothrow @trusted
    {
        uint off = head;
        foreach (_; 0 .. cnt)
        {
            immutable len = rd32(buf + off);
            if ((cast(const(char)*) buf + off + HDR)[0 .. len] == pivot)
            {
                write(splice(before ? off : off + OVH + len, 0, entryCost(v.length)), v);
                cnt++;
                return true;
            }
            off += OVH + len;
        }
        return false;
    }

    /// Takes out the first `most` entries that are `v`, or with `back` the last ones; how many there were.
    size_t remove(scope const(char)[] v, size_t most, bool back) @nogc nothrow @trusted
    {
        immutable n = cnt;
        size_t gone;
        // What stays goes together in runs: [run, off) forwards, [off, run) backwards; `to`: where the next goes.
        uint off = back ? tail : head, run = off, to = off;
        foreach (_; 0 .. n)
        {
            immutable len = rd32(buf + (back ? off - HDR : off)), size = OVH + len;
            immutable at = back ? off - size : off;
            if ((cast(const(char)*) buf + at + HDR)[0 .. len] == v)
            {
                gone++;
                cnt--;
                if (most == 1)
                {
                    splice(at, size, 0);
                    break;
                }
                immutable keep = back ? run - off : off - run;
                if (back)
                    memmove(buf + to - keep, buf + off, keep);
                else
                    memmove(buf + to, buf + run, keep);
                to = back ? to - keep : to + keep;
                run = back ? at : at + size;
                if (gone == most)
                    break;
            }
            off = back ? at : at + size;
        }
        if (gone && most != 1)
        {
            immutable keep = back ? run - head : tail - run;
            if (back)
            {
                memmove(buf + to - keep, buf + head, keep);
                head = to - keep;
            }
            else
            {
                memmove(buf + to, buf + run, keep);
                tail = to + keep;
            }
        }
        if (cnt == 0)
            head = tail = 0;
        else if (gone && cap > 1024 && tail - head < cap / 8)
            fit();
        return gone;
    }

    /// Gives back what a much longer list had taken.
    private void fit() @nogc nothrow @trusted
    {
        immutable live = tail - head;
        uint nc = 64;
        while (nc < live)
            nc *= 2;
        auto nblk = KeyspaceAllocator.instance.allocate(nc);
        if (nblk.ptr is null)
            return;
        memcpy(nblk.ptr, buf + head, live);
        KeyspaceAllocator.instance.deallocate((cast(void*) buf)[0 .. cap]);
        buf = cast(ubyte*) nblk.ptr;
        cap = nc;
        head = 0;
        tail = live;
    }

    /// Sequential walk of [start .. start+cnt) in ONE forward pass, from the nearer
    /// end to `start`. Backs LRANGE. `start` is a validated logical index.
    int walkRange(size_t start, size_t cnt,
            scope int delegate(const(char)[] v) @nogc nothrow dg) const @nogc nothrow @trusted
    {
        uint off = offOf(start);
        immutable end = start + cnt <= this.cnt ? start + cnt : this.cnt;
        foreach (_; start .. end)
        {
            immutable len = rd32(buf + off);
            auto r = dg((cast(const(char)*) buf + off + HDR)[0 .. len]);
            if (r)
                return r;
            off += OVH + len;
        }
        return 0;
    }

    /// The backing block's address — an epoch token for cursor-resumable walks
    /// (any grow/slide/rebuild changes it or `head`). Never dereference.
    @property const(void)* bufPtr() const @nogc nothrow @trusted
    {
        return cast(const(void)*) buf;
    }

    /// Cursor-resumable walkRange (the Kafka-fetch seek killer): (off, idx) is
    /// an in/out byte-cursor hint — `off` MUST be the byte offset of entry
    /// `idx`, as returned by a previous call whose epoch the CALLER validated
    /// (DList.walkRangeHinted does). An unusable hint (idx > start, or off
    /// outside [head, tail)) falls back to a head seek. On return the hint
    /// points one past the last entry REACHED, so a sequential reader pays
    /// O(cnt) per call instead of O(start + cnt). Early stop by dg (nonzero)
    /// leaves the hint AT the undelivered entry — the natural resume point.
    int walkCursor(ref uint off, ref size_t idx, size_t start, size_t cnt2,
            scope int delegate(const(char)[] v) @nogc nothrow dg) const @nogc nothrow @trusted
    {
        if (idx > start || off < head || off >= tail)
        {
            off = head;
            idx = 0;
        }
        while (idx < start && off < tail)
        {
            off += OVH + rd32(buf + off);
            idx++;
        }
        immutable end = start + cnt2 <= this.cnt ? start + cnt2 : this.cnt;
        while (idx < end)
        {
            immutable len = rd32(buf + off);
            auto r = dg((cast(const(char)*) buf + off + HDR)[0 .. len]);
            if (r)
                return r;
            off += OVH + len;
            idx++;
        }
        return 0;
    }

    /// Random access (LINDEX) — a walk from the nearer end. Not for a loop over all.
    const(char)[] opIndex(size_t i) const @nogc nothrow @trusted
    {
        assert(i < cnt);
        immutable off = offOf(i);
        immutable len = rd32(buf + off);
        return (cast(const(char)*) buf + off + HDR)[0 .. len];
    }

    void free() @nogc nothrow @trusted
    {
        if (buf)
            KeyspaceAllocator.instance.deallocate((cast(void*) buf)[0 .. cap]);
        buf = null;
        cap = head = tail = cnt = 0;
    }

    ~this() @nogc nothrow @trusted { free(); }

    /// Off-loop lazyfree: report the single backing block, freeing nothing.
    void gatherBlocks(scope void delegate(void*, size_t) @nogc nothrow add) const @nogc nothrow @trusted
    {
        if (buf)
            add(cast(void*) buf, cap);
    }
}

// --- tests ----------------------------------------------------------------------

unittest // replace, insertAround, remove and the walks do what an array does
{
    import std.algorithm : countUntil;
    import std.conv : to;
    import std.random : Random, uniform;

    auto rnd = Random(7);
    foreach (round; 0 .. 60)
    {
        Segment s;
        string[] a;
        foreach (step; 0 .. 400)
        {
            immutable v = uniform(0, 12, rnd).to!string ~ "abcdefghijklmnopqrstuvwxyz"[0 .. uniform(0, 3, rnd) * (step % 13)];
            immutable w = a.length ? a[uniform(0, $, rnd)] : "none";
            final switch (uniform(0, 9, rnd))
            {
            case 0, 1:
                s.pushBack(v), a ~= v;
                break;
            case 2, 3:
                s.pushFront(v), a = v ~ a;
                break;
            case 4:
                if (a.length)
                {
                    immutable i = uniform(0, a.length, rnd);
                    s.replace(i, v), a[i] = v;
                }
                break;
            case 5, 6:
                immutable before = uniform(0, 2, rnd) == 0;
                immutable i = a.countUntil(w);
                assert(s.insertAround(w, v, before) == (i >= 0));
                if (i >= 0)
                    a = a[0 .. i + !before] ~ v ~ a[i + !before .. $];
                break;
            case 7:
                immutable most = uniform(1, 5, rnd) % 4, back = uniform(0, 2, rnd) == 0;
                size_t gone;
                string[] left;
                foreach (i; 0 .. a.length)
                {
                    immutable x = back ? a[$ - 1 - i] : a[i];
                    if (x == w && (most == 0 || gone < most))
                        gone++;
                    else
                        left = back ? x ~ left : left ~ x;
                }
                a = left;
                assert(s.remove(w, most == 0 ? size_t.max : most, back) == gone);
                break;
            case 8:
                if (a.length && step % 2)
                    s.popFront(), a = a[1 .. $];
                else if (a.length)
                    s.popBack(), a = a[0 .. $ - 1];
            }
            assert(s.length == a.length);
            size_t n;
            foreach (x; s)
                assert(x == a[n++]);
            n = a.length;
            s.walkBack((x) { assert(x == a[--n]); return 0; });
            assert(n == 0);
            if (a.length)
            {
                immutable i = uniform(0, a.length, rnd);
                assert(s[i] == a[i]);
                n = i;
                s.walkRange(i, 5, (x) { assert(x == a[n++]); return 0; });
                assert(n == (i + 5 < a.length ? i + 5 : a.length));
            }
        }
    }
}

unittest // a list that was long gives its memory back
{
    Segment s;
    foreach (_; 0 .. 5000)
        s.pushBack("gone");
    s.pushBack("stays");
    assert(s.remove("gone", size_t.max, false) == 5000);
    assert(s.length == 1 && s.front == "stays" && s.cap <= 64);
}

unittest // push/pop both ends, ordering
{
    Segment s;
    s.pushBack("b");
    s.pushFront("a");
    s.pushBack("c"); // a b c
    assert(s.length == 3);
    assert(s.front == "a" && s.back == "c");
    s.popFront();
    assert(s.front == "b"); // b c
    s.popBack();
    assert(s.back == "b" && s.length == 1);
    s.popFront();
    assert(s.empty && s.length == 0);
}

unittest // index + opApply order after mixed ends
{
    Segment s;
    foreach (v; ["3", "2", "1"])
        s.pushFront(v); // 1 2 3
    foreach (v; ["4", "5"])
        s.pushBack(v); // 1 2 3 4 5
    assert(s.length == 5);
    foreach (i, exp; ["1", "2", "3", "4", "5"])
        assert(s[i] == exp);
    char[8] got;
    size_t n;
    foreach (v; s)
        got[n++] = v[0];
    assert(got[0 .. n] == "12345");
}

unittest // empty values and varied lengths
{
    Segment s;
    s.pushBack("");
    s.pushBack("hello world this is a longer value");
    s.pushFront("");
    assert(s.length == 3);
    assert(s[0] == "" && s[2] == "hello world this is a longer value");
    assert(s.front == "" && s.back == "hello world this is a longer value");
}

unittest // drain-to-empty resets and the block is reusable
{
    Segment s;
    foreach (i; 0 .. 100)
        s.pushBack("xxxxxxxx");
    foreach (i; 0 .. 100)
        s.popFront();
    assert(s.empty);
    // reuse after drain (head/tail reset to 0)
    s.pushBack("y");
    assert(s.front == "y" && s.length == 1);
}

unittest // heavy front-cursor churn (popFront advances head, compaction reclaims)
{
    Segment s;
    // queue pattern: push many, pop from front, keep pushing — exercises the head
    // cursor + compaction path without unbounded growth
    foreach (round; 0 .. 50)
    {
        foreach (i; 0 .. 20)
            s.pushBack("payload16bytes!!");
        foreach (i; 0 .. 20)
            s.popFront();
    }
    assert(s.empty);
    s.pushBack("z");
    assert(s.back == "z");
}

unittest // pushFront-heavy (LPUSH) grows the front gap correctly
{
    Segment s;
    foreach (i; 0 .. 200)
        s.pushFront("abc"); // all "abc", reverse insertion => still all "abc"
    assert(s.length == 200);
    foreach (i; 0 .. 200)
        assert(s[i] == "abc");
    // and reverse via popBack
    foreach (i; 0 .. 200)
    {
        assert(s.back == "abc");
        s.popBack();
    }
    assert(s.empty);
}

unittest // gatherBlocks reports exactly the one live block
{
    Segment s;
    foreach (i; 0 .. 10)
        s.pushBack("data");
    size_t blocks;
    s.gatherBlocks((p, n) { blocks++; });
    assert(blocks == 1);
}
