module dreads.smallset;

// A byte-string set with an LLVM-SmallSet / Redis-listpack-style small-size
// optimization: below a cache-fitting threshold ALL member bytes live packed in
// one contiguous blob (with a parallel offset index for O(1) keyAt), so a
// membership scan walks a single cache-resident buffer instead of chasing a
// pointer to a separately-malloc'd member per element — that pointer-chase is
// what perf showed dominates; O(n) inside the cache beats O(n) wandering RAM.
// Past the threshold it spills one-way to a Dict. API mirrors `Dict!Unit` so
// RObj call sites are unchanged.
//
// Design notes: see `small-collections-llvm` memory. Starts in dreads; may move
// to emplace. RObj holds this by value in its union, so it uses free()/RAII-by-
// convention, NOT a destructor (a union field may not have one).

import dreads.dict : canonicalInt, Dict, Unit;
import dreads.mem : Arena;
import dreads.alloc : KeyspaceAllocator;
import emplace.hashmap : HashMap;
import std.experimental.allocator : reallocate;

struct SmallSet
{
    // Redis thresholds. An all-integer set stays compact (intset) up to
    // MAX_INTSET; any non-int member drops it to the listpack limits
    // (MAX_ENTRIES / MAX_MEMBER). Either way the blob fits L1. Then it spills.
    enum size_t MAX_ENTRIES = 128; // set-max-listpack-entries
    enum size_t MAX_MEMBER = 64; // set-max-listpack-value
    enum size_t MAX_INTSET = 512; // set-max-intset-entries

    private struct Ent
    {
        uint pos, len;
    } // member = blob[pos .. pos+len]

    private bool big; // false = packed blob, true = Dict
    private bool hasNonInt; // a non-int member was added (intset -> listpack).
    // NOTE: inverted (not `allInt`) on purpose — RObj holds this in a zero-init
    // union, so a field's `= true` default would NOT apply; zero must mean intset.
    private ubyte* blob; // packed member bytes, back to back
    private size_t blen, bcap;
    private Ent* ents; // one entry per member, into the blob
    private size_t count, ecap;
    private HashMap!(Unit, KeyspaceAllocator) large; // large mode

    /// The Redis-equivalent encoding, backed by the real small/large state.
    const(char)[] encoding() const @nogc nothrow
    {
        if (big)
            return "hashtable";
        return hasNonInt ? "listpack" : "intset";
    }

    private const(char)[] at(size_t i) const @nogc nothrow @trusted
    {
        return cast(const(char)[]) blob[ents[i].pos .. ents[i].pos + ents[i].len];
    }

    // ----- queries -----

    @property size_t length() const @nogc nothrow
    {
        return big ? large.length : count;
    }

    bool contains(scope const(char)[] m) const @nogc nothrow
    {
        if (big)
            return large.contains(m);
        // scan the contiguous blob — cache-resident, no per-member pointer chase
        foreach (i; 0 .. count)
            if (at(i) == m)
                return true;
        return false;
    }

    alias exists = contains;

    // ----- slot view (SCAN / SRANDMEMBER / SPOP cursor); keyAt is O(1) -----

    @property size_t capacity() const @nogc nothrow
    {
        return big ? large.capacity : count;
    }

    bool slotLive(size_t i) const @nogc nothrow
    {
        return big ? large.slotLive(i) : i < count;
    }

    const(char)[] keyAt(size_t i) const @nogc nothrow
    {
        return big ? large.keyAt(i) : at(i);
    }

    /// Calls `visit` with the slots a scan comes to with `cursor`, and returns its next one (0:
    /// it is over). A small one is gone through at once: its slots move when a member goes.
    ulong scan(ulong cursor, scope void delegate(size_t slot) @nogc nothrow visit) const @nogc nothrow
    {
        if (big)
            return large.scan(cursor, visit);
        foreach (i; 0 .. count)
            visit(i);
        return 0;
    }

    // ----- a choice that every replica makes alike -----

    /// `n` (<= length) members, chosen by `seed` and the CONTENT alone: neither the
    /// encoding nor the order in which they came in matters, and those differ on a node
    /// that was rebuilt from a snapshot. The members are the set's own bytes.
    ///
    /// They are taken in the order of the low bits of their hashes, from where `seed`
    /// says, with about one member for each value of those bits. In the table those of
    /// one value are found without going through the rest.
    const(char)[][] pick(ulong seed, size_t n, ref Arena arena) const @nogc nothrow @trusted
    {
        import core.bitop : bsr;
        import std.algorithm.sorting : sort;

        static struct Cand
        {
            uint group, hash;
            const(char)[] m;
            int opCmp(ref const Cand o) const @nogc nothrow
            {
                if (group != o.group)
                    return group < o.group ? -1 : 1;
                if (hash != o.hash)
                    return hash < o.hash ? -1 : 1;
                return m < o.m ? -1 : m > o.m;
            }
        }

        if (n > length)
            n = length;
        auto res = arena.allocArray!(const(char)[])(n);
        if (n == 0)
            return res;
        immutable groups = size_t(1) << bsr(length); // <= length < the table's capacity
        immutable mask = cast(uint)(groups - 1);
        seed ^= length * 0x9E37_79B9_7F4A_7C15;
        immutable first = cast(uint)((seed ^ seed >> 32) * 0xBF58_476D_1CE4_E5B9 >> 32);
        if (!big)
        {
            auto c = arena.allocArray!Cand(count);
            size_t least = 0;
            foreach (i; 0 .. count)
            {
                immutable h = cast(uint) typeof(large).hashOf(at(i));
                c[i] = Cand((h - first) & mask, h, at(i));
                if (c[i].opCmp(c[least]) < 0)
                    least = i;
            }
            if (n == 1)
                res[0] = c[least].m;
            else
            {
                sort(c);
                foreach (i; 0 .. n)
                    res[i] = c[i].m;
            }
            return res;
        }
        size_t got = 0;
        Cand[32] few = void;
        foreach (g; 0 .. groups)
        {
            immutable low = (first + g) & mask;
            Cand[] c = few[];
            size_t k = 0;
            for (size_t home = low; home < large.capacity; home += groups)
                large.eachHomedAt(home, (size_t slot) @nogc nothrow {
                    if (k == c.length)
                    {
                        auto more = arena.allocArray!Cand(2 * k);
                        more[0 .. k] = c[];
                        c = more;
                    }
                    auto m = large.keyAt(slot);
                    c[k++] = Cand(0, cast(uint) typeof(large).hashOf(m), m);
                });
            if (k > 1)
                sort(c[0 .. k]);
            foreach (ref e; c[0 .. k])
            {
                res[got++] = e.m;
                if (got == n)
                    return res;
            }
        }
        assert(false, "a member without a home");
    }

    // ----- mutations -----

    /// Mirrors `Dict!Unit.set`: the Unit value is ignored. Returns true when the
    /// member was newly added.
    bool set(scope const(char)[] m, Unit) @nogc nothrow
    {
        if (big)
            return large.set(m, Unit());
        foreach (i; 0 .. count)
            if (at(i) == m)
                return false;
        import dreads.config : gConfig;

        long iv;
        immutable mIsInt = canonicalInt(m, iv);
        immutable staysInt = !hasNonInt && mIsInt;
        // live thresholds — the suite flips them via CONFIG SET (enums above
        // document the Redis defaults)
        immutable cfgLimit = staysInt ? gConfig.setMaxIntsetEntries : gConfig.setMaxListpackEntries;
        immutable limit = cfgLimit < 0 ? 0 : cast(size_t) cfgLimit;
        immutable maxMember = gConfig.setMaxListpackValue < 0 ? 0
            : cast(size_t) gConfig.setMaxListpackValue;
        if (count >= limit || (!mIsInt && m.length > maxMember))
        {
            spill();
            return large.set(m, Unit());
        }
        append(m);
        if (!mIsInt)
            hasNonInt = true;
        return true;
    }

    bool remove(scope const(char)[] m) @nogc nothrow @trusted
    {
        if (big)
            return large.remove(m);
        import core.stdc.string : memmove;

        foreach (i; 0 .. count)
            if (at(i) == m)
            {
                immutable pos = ents[i].pos, mlen = ents[i].len;
                // close the blob hole, then fix up every offset past it
                memmove(blob + pos, blob + pos + mlen, blen - pos - mlen);
                blen -= mlen;
                foreach (j; 0 .. count)
                    if (ents[j].pos > pos)
                        ents[j].pos -= mlen;
                foreach (j; i .. count - 1) // drop entry i, keep order
                    ents[j] = ents[j + 1];
                count--;
                return true;
            }
        return false;
    }

    alias del = remove;

    // ----- iteration -----

    int opApply(scope int delegate(const(char)[]) @nogc nothrow dg) @nogc nothrow
    {
        if (big)
            return large.opApply((const(char)[] k, ref Unit) => dg(k));
        foreach (i; 0 .. count)
            if (auto r = dg(at(i)))
                return r;
        return 0;
    }

    int opApply(scope int delegate(const(char)[], ref Unit) @nogc nothrow dg) @nogc nothrow
    {
        if (big)
            return large.opApply(dg);
        Unit u;
        foreach (i; 0 .. count)
            if (auto r = dg(at(i), u))
                return r;
        return 0;
    }

    // ----- lifecycle -----

    /// Independent deep copy. Used by RObj.deepDup / COPY.
    SmallSet dup() const @nogc nothrow @trusted
    {
        SmallSet c;
        if (big)
        {
            foreach (i; 0 .. large.capacity)
                if (large.slotLive(i))
                    c.set(large.keyAt(i), Unit());
            return c;
        }
        // fast path: one blob copy + one entry-array copy
        if (count)
        {
            c.blob = cast(ubyte*) KeyspaceAllocator.instance.allocate(blen).ptr;
            c.blob[0 .. blen] = blob[0 .. blen]; // slice copy
            c.bcap = c.blen = blen;
            c.ents = cast(Ent*) KeyspaceAllocator.instance.allocate(count * Ent.sizeof).ptr;
            c.ents[0 .. count] = ents[0 .. count];
            c.ecap = c.count = count;
        }
        c.hasNonInt = hasNonInt;
        return c;
    }

    void clear() @nogc nothrow
    {
        if (big)
            large.free();
        count = blen = 0;
        big = false;
        hasNonInt = false;
    }

    void free() @nogc nothrow @trusted
    {
        clear();
        if (blob !is null)
        {
            KeyspaceAllocator.instance.deallocate((cast(void*) blob)[0 .. bcap]);
            blob = null;
            bcap = 0;
        }
        if (ents !is null)
        {
            KeyspaceAllocator.instance.deallocate((cast(void*) ents)[0 .. ecap * Ent.sizeof]);
            ents = null;
            ecap = 0;
        }
    }

    // one-way small -> large: hand every member to the Dict (which dups the key)
    private void spill() @nogc nothrow
    {
        foreach (i; 0 .. count)
            large.set(at(i), Unit());
        count = blen = 0;
        big = true;
    }

    // append member bytes to the blob + an entry, growing both 2x as needed
    private void append(scope const(char)[] m) @nogc nothrow @trusted
    {
        if (blen + m.length > bcap)
        {
            auto nc = bcap ? bcap * 2 : 16; // small first cap: tiny sets stay tiny
            while (nc < blen + m.length)
                nc *= 2;
            void[] blk = blob is null ? null : (cast(void*) blob)[0 .. bcap];
            immutable ok = reallocate(KeyspaceAllocator.instance, blk, nc);
            assert(ok, "out of memory");
            blob = cast(ubyte*) blk.ptr;
            bcap = nc;
        }
        if (count == ecap)
        {
            immutable nc = ecap ? ecap * 2 : 4;
            void[] blk = ents is null ? null : (cast(void*) ents)[0 .. ecap * Ent.sizeof];
            immutable ok = reallocate(KeyspaceAllocator.instance, blk, nc * Ent.sizeof);
            assert(ok, "out of memory");
            ents = cast(Ent*) blk.ptr;
            ecap = nc;
        }
        blob[blen .. blen + m.length] = cast(const(ubyte)[]) m[]; // slice copy
        ents[count++] = Ent(cast(uint) blen, cast(uint) m.length);
        blen += m.length;
    }
}


@nogc nothrow unittest // pick: the same whatever the history of the set
{
    import core.stdc.stdio : snprintf;

    foreach (total; [1, 5, 100, 700, 5000])
    {
        SmallSet a, b, c;
        scope (exit)
        {
            a.free();
            b.free();
            c.free();
        }
        char[24] buf = void;
        const(char)[] name(int i)
        {
            return buf[0 .. snprintf(buf.ptr, buf.length, "member:%d", i)];
        }

        foreach (i; 0 .. total * 3) // a: grew three times as large, then shrank
            a.set(name(i), Unit());
        foreach (i; total .. total * 3)
            a.del(name(i));
        foreach_reverse (i; 0 .. total)
            b.set(name(i), Unit());
        Arena ar;
        for (ulong seed = 1; a.length; seed += 7)
        {
            ar.reset();
            immutable n = seed % 3 == 0 ? 1 : seed % 40;
            auto x = a.pick(seed, n, ar), y = b.pick(seed, n, ar);
            assert(x.length == (n < a.length ? n : a.length) && x.length == y.length);
            foreach (i; 0 .. x.length)
                assert(x[i] == y[i]);
            foreach (ref m; x) // (their bytes go with the members)
                m = ar.dupString(m);
            foreach (m; x)
                assert(a.del(m) && b.del(m)); // and none twice
        }
    }
}
