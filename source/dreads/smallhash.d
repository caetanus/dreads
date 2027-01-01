module dreads.smallhash;

// A field->value hash with the same small-size optimization as SmallSet: below
// the Redis hash-max-listpack thresholds everything lives in ONE block: a
// record per field (its place in the packed field bytes + its StrVal value),
// then the field bytes — so `valAt` still returns a `StrVal*` and the H*
// command sites are unchanged. Past the threshold it spills one-way to a Dict.
// API mirrors `Dict!StrVal`. See [[small-collections-llvm]]; free()/RAII, no
// ~this (union field).

import core.stdc.string : memcpy;
import dreads.dict : Dict, StrVal;
import dreads.alloc : KeyspaceAllocator;
import emplace.vector : Vector;
import emplace.hashmap : HashMap;
import dreads.alloc : regrow;

// Field-TTL side-map, keyed by field name -> absolute deadline (ms). Keyspace
// data, so it routes through KeyspaceAllocator like the rest of the hash.
private alias FieldTTLMap = HashMap!(ulong, KeyspaceAllocator);

struct SmallHash
{
    enum size_t MAX_ENTRIES = 128; // hash-max-listpack-entries
    enum size_t MAX_VALUE = 64; // hash-max-listpack-value (applies to field AND value)

    // The small tier is ONE block: `cap` records (the field's place in the
    // byte area + its value), then `bcap` bytes of packed field names.
    private static struct Rec
    {
        uint pos, len; // field = blk[pos .. pos+len] (pos counts from the block's start)
        StrVal v;
    }

    static assert(Rec.sizeof == 24);

    private bool big;
    // A field or value past hash-max-listpack-value makes the hash a
    // "hashtable" (OBJECT ENCODING, as redis), but a few fields stay in the
    // block: the long bytes are separate StrVal allocations either way, and
    // the table costs 4+ 64-byte slots. Past WIDE_MAX fields it spills.
    private bool wide;
    enum size_t WIDE_MAX = 16;
    // The small tier's block and the large tier's table share the space: a hash
    // is one or the other (`big`), so the box is 48 bytes, not 80. The union
    // runs no destructor or copy hook for `large` — free()/clear()/spill() own
    // its lifecycle (a SmallHash is never copied by value: see contains()).
    private union
    {
        struct
        {
            uint count, cap, blen, bcap;
            ubyte* blk;
        }

        HashMap!(StrVal, KeyspaceAllocator) large;
    }

    // Per-field TTL side-map (HEXPIRE family). NULL until the first field TTL is
    // set — a hash without field expiry pays nothing (one null pointer). Keyed by
    // field name -> absolute deadline (ms); the Dict owns its own copies of the
    // field names, so it survives blob realloc / small->large spill (which key by
    // name too). See [[keyspace]] field-TTL design: this is the per-hash analog of
    // RObj.expireAtMs; the *active* reap is driven by a separate tagged index.
    private FieldTTLMap* fieldTTL;
    // A cached LOWER BOUND on the field deadlines — the O(1) fast path for lazy
    // reap: when `minDeadline > now` nothing can be due, so a hot read skips the
    // O(n) scan entirely. Kept exact by `setFieldTTL`; a `clearFieldTTL` that drops
    // the current min leaves it stale-small (still a valid lower bound), and the
    // next scan self-heals it via `minFieldTTL`. 0 = no field TTLs.
    // (it lives in the side-map's allocation, after the map: a hash with no
    // field TTL carries neither)
    private static struct TTLSide
    {
        FieldTTLMap m;
        ulong minDeadline;
        // What hide() left: fields that are here for the log of a raft group and for nobody else.
        ulong hiddenTo; // those with a deadline up to this one (0: none is hidden)
        ulong nextDue; // the first deadline after it (0: there is none)
        size_t hidden; // how many they are
    }

    private inout(TTLSide)* side() inout @nogc nothrow @trusted
    {
        return cast(inout(TTLSide)*) fieldTTL;
    }

    private bool isHidden(scope const(char)[] field) const @nogc nothrow @trusted
    {
        if (side.hiddenTo == 0)
            return false;
        immutable at = getFieldTTL(field);
        return at != 0 && at <= side.hiddenTo;
    }

    /// In a raft group a field whose time is up goes when the log says so, at the same point of it on every
    /// node. Until then it is not seen by any of what reads here (`length`, `get`, `slotLive`, `scan`, foreach).
    void hide(ulong nowMs) @nogc nothrow @trusted
    {
        auto t = side;
        if (t.hiddenTo != 0 && t.hiddenTo <= nowMs && (t.nextDue == 0 || t.nextDue > nowMs))
            return; // no other has run out since
        t.hiddenTo = nowMs;
        t.nextDue = t.hidden = 0;
        fieldTTL.opApply((const(char)[], ref ulong at) @nogc nothrow {
            if (at <= nowMs)
                t.hidden++;
            else if (t.nextDue == 0 || at < t.nextDue)
                t.nextDue = at;
            return 0;
        });
    }

    /// All there is is seen again.
    void show() @nogc nothrow @trusted
    {
        if (fieldTTL !is null)
            side.hiddenTo = side.hidden = side.nextDue = 0;
    }

    /// The first deadline of those that are seen, after hide() (0: none has one).
    ulong nextSeenDue() const @nogc nothrow @trusted
    {
        return fieldTTL is null ? 0 : side.nextDue;
    }

    private ref ulong minDeadline() @nogc nothrow @trusted
    {
        assert(fieldTTL !is null);
        return side.minDeadline;
    }

    private inout(Rec)* recs() inout @nogc nothrow @trusted
    {
        return cast(inout(Rec)*) blk;
    }

    private size_t blkSize() const @nogc nothrow
    {
        return cast(size_t) cap * Rec.sizeof + bcap;
    }

    /// hash has no intset tier: small = listpack, large = hashtable. A small hash
    /// that carries any field TTL reports "listpackex" (Valkey's listpack-with-
    /// expiry encoding), matching OBJECT ENCODING after HEXPIRE.
    const(char)[] encoding() const @nogc nothrow
    {
        if (big || wide)
            return "hashtable";
        return hasFieldTTL ? "listpackex" : "listpack";
    }

    private const(char)[] fieldAt(size_t i) const @nogc nothrow @trusted
    {
        auto r = &recs[i];
        return (cast(const(char)*) blk + r.pos)[0 .. r.len];
    }

    // ----- queries -----

    @property size_t length() const @nogc nothrow
    {
        immutable n = big ? large.length : count;
        return fieldTTL is null ? n : n - side.hidden;
    }

    inout(StrVal)* get(scope const(char)[] k) inout @nogc nothrow @trusted
    {
        if (fieldTTL !is null && isHidden(k))
            return null;
        if (big)
            return large.get(k);
        foreach (i; 0 .. count)
            if (fieldAt(i) == k)
                return &recs[i].v;
        return null;
    }

    bool contains(scope const(char)[] k) const @nogc nothrow @trusted
    {
        // cast the POINTER to mutable (get is non-const), NOT `(cast() this)` —
        // copying `this` would deep-copy `large` via HashMap's postblit (an alloc
        // on a read path) and then free it, dangling get's returned pointer.
        return (cast(SmallHash*)&this).get(k) !is null;
    }

    alias exists = contains;

    // ----- slot view (HSCAN / HRANDFIELD cursor); O(1) -----

    @property size_t capacity() const @nogc nothrow
    {
        return big ? large.capacity : count;
    }

    bool slotLive(size_t i) const @nogc nothrow
    {
        return (big ? large.slotLive(i) : i < count) && (fieldTTL is null || !isHidden(keyAt(i)));
    }

    const(char)[] keyAt(size_t i) const @nogc nothrow
    {
        return big ? large.keyAt(i) : fieldAt(i);
    }

    inout(StrVal)* valAt(size_t i) inout @nogc nothrow @trusted
    {
        return big ? large.valAt(i) : &recs[i].v;
    }

    /// Calls `visit` with the slots a scan comes to with `cursor`, and returns its next one (0:
    /// it is over). A small one is gone through at once: its slots move when a member goes.
    ulong scan(ulong cursor, scope void delegate(size_t slot) @nogc nothrow visit) const @nogc nothrow
    {
        if (fieldTTL !is null && side.hiddenTo != 0)
        {
            scope seen = (size_t i) @nogc nothrow { if (slotLive(i)) visit(i); };
            if (big)
                return large.scan(cursor, seen);
            foreach (i; 0 .. count)
                seen(i);
            return 0;
        }
        if (big)
            return large.scan(cursor, visit);
        foreach (i; 0 .. count)
            visit(i);
        return 0;
    }

    // ----- mutations -----

    /// Set field k to value v (ownership of v transfers here). Returns true when
    /// the field is new. Mirrors `Dict!StrVal.set`.
    bool set(scope const(char)[] k, StrVal v) @nogc nothrow
    {
        // HSET-family write drops any TTL the field had (Valkey: entryUpdate with
        // EXPIRY_NONE). No-op for a new field or a hash with no field TTLs.
        if (fieldTTL !is null)
        {
            show();
            fieldTTL.remove(k);
        }
        if (big)
            return large.set(k, v);
        import dreads.config : gConfig;

        // live thresholds — the suite flips them via CONFIG SET
        immutable limit = gConfig.hashMaxListpackEntries < 0 ? 0
            : cast(size_t) gConfig.hashMaxListpackEntries;
        immutable maxVal = gConfig.hashMaxListpackValue < 0 ? 0
            : cast(size_t) gConfig.hashMaxListpackValue;
        foreach (i; 0 .. count)
            if (fieldAt(i) == k)
            {
                // an update whose new value exceeds the listpack limit: a
                // "hashtable" from now on (the block keeps it, see `wide`)
                if (v.len() > maxVal)
                    wide = true;
                recs[i].v.free(); // overwrite frees the old value
                recs[i].v = v;
                return false;
            }
        if (count >= limit || (wide && count >= WIDE_MAX))
        {
            spill();
            return large.set(k, v);
        }
        if (k.length > maxVal || v.len() > maxVal)
        {
            if (count >= WIDE_MAX)
            {
                spill();
                return large.set(k, v);
            }
            wide = true;
        }
        append(k, v);
        return true;
    }

    bool remove(scope const(char)[] k) @nogc nothrow @trusted
    {
        // Remove the field FIRST (this reads `k`), then clear its TTL entry — the
        // reap path passes `k` as a slice INTO the fieldTTL key memory, and
        // `fieldTTL.remove` frees that memory. Clearing the TTL first would dangle
        // `k` before the field lookup below (a UAF the composed allocator turns
        // into a missed removal; malloc merely left the freed bytes readable).
        bool found;
        show();
        if (big)
            found = large.remove(k);
        else
        {
            import core.stdc.string : memmove;

            foreach (i; 0 .. count)
                if (fieldAt(i) == k)
                {
                    auto r = recs;
                    r[i].v.free();
                    immutable pos = r[i].pos, flen = r[i].len;
                    immutable end = cast(size_t) cap * Rec.sizeof + blen;
                    memmove(blk + pos, blk + pos + flen, end - pos - flen);
                    blen -= flen;
                    foreach (j; 0 .. count)
                        if (r[j].pos > pos)
                            r[j].pos -= flen;
                    foreach (j; i .. count - 1) // keep the records in order
                        r[j] = r[j + 1];
                    count--;
                    found = true;
                    break;
                }
        }
        if (fieldTTL !is null)
            fieldTTL.remove(k); // drop the field's TTL entry, if any
        return found;
    }

    alias del = remove;

    // ----- field TTL (HEXPIRE family) -----

    /// Does any field carry a TTL? Cheap guard for the lazy-reap fast path.
    bool hasFieldTTL() const @nogc nothrow
    {
        return fieldTTL !is null && fieldTTL.length > 0;
    }

    /// Set (or update) `field`'s absolute deadline (ms). The caller guarantees the
    /// field exists. Lazily allocates the side-map on first use.
    void setFieldTTL(scope const(char)[] field, ulong at) @nogc nothrow @trusted
    {
        if (fieldTTL is null)
        {
            import dreads.mem : allocZeroed;

            fieldTTL = cast(FieldTTLMap*) allocZeroed!KeyspaceAllocator(TTLSide.sizeof).ptr;
            assert(fieldTTL !is null, "out of memory");
        }
        fieldTTL.set(field, at); // Dict owns a stable copy of the field name
        show();
        if (minDeadline == 0 || at < minDeadline)
            minDeadline = at; // keep the fast-path bound exact on set
    }

    /// `field`'s absolute deadline (ms), or 0 when it has no TTL.
    ulong getFieldTTL(scope const(char)[] field) const @nogc nothrow @trusted
    {
        if (fieldTTL is null)
            return 0;
        // deref a mutable-cast pointer (lvalue ref, no copy). `(cast() *fieldTTL)`
        // would copy the map via postblit and free it at end of statement — then
        // `*p` below reads freed memory (a UAF the composed allocator exposes).
        auto p = (cast(FieldTTLMap*) fieldTTL).get(field);
        return p is null ? 0 : *p;
    }

    /// Drop `field`'s TTL (HPERSIST). Returns true when a TTL was actually removed.
    bool clearFieldTTL(scope const(char)[] field) @nogc nothrow
    {
        if (fieldTTL is null)
            return false;
        show();
        return fieldTTL.remove(field);
    }

    /// The smallest field deadline in the hash (0 = no field TTLs). Drives the
    /// active index: a hash registers itself at its *nearest* field deadline.
    ulong minFieldTTL() const @nogc nothrow @trusted
    {
        if (fieldTTL is null)
            return 0;
        ulong m = 0;
        (cast(FieldTTLMap*) fieldTTL).opApply((const(char)[], ref ulong at) @nogc nothrow {
            if (m == 0 || at < m)
                m = at;
            return 0;
        });
        return m;
    }

    /// Lazy reap: remove every field whose deadline is <= `nowMs` (field and value
    /// gone, TTL entry gone). Returns how many fields were reaped. The @nogc analog
    /// of key-level lazy expiry in `Keyspace.lookup`.
    bool anyDue(ulong nowMs) @nogc nothrow @trusted
    {
        return fieldTTL !is null && fieldTTL.length != 0 && minDeadline <= nowMs;
    }

    /// Each field that reapExpired would take out.
    void eachDue(ulong nowMs, scope void delegate(scope const(char)[]) @nogc nothrow dg) @nogc nothrow @trusted
    {
        fieldTTL.opApply((const(char)[] f, ref ulong at) @nogc nothrow {
            if (at <= nowMs)
                dg(f);
            return 0;
        });
    }

    /// ditto: they go
    size_t reapExpired(ulong nowMs) @nogc nothrow @trusted
    {
        if (fieldTTL is null || fieldTTL.length == 0 || minDeadline > nowMs)
            return 0; // O(1) fast path: nothing can be due yet
        show();
        // Collect the due field names first (slices into the side-map's own stable
        // key memory), then mutate — never delete while iterating the Dict.
        Vector!(const(char)[]) due;
        fieldTTL.opApply((const(char)[] f, ref ulong at) @nogc nothrow {
            if (at <= nowMs)
                due.put(f);
            return 0;
        });
        foreach (f; due[])
            cast(void) remove(f); // removes field+value AND its TTL entry (remove() clears it)
        minDeadline = minFieldTTL(); // refresh the bound (self-heals a stale-small min)
        return due.length;
    }

    // ----- iteration -----

    int opApply(scope int delegate(const(char)[] key, ref StrVal val) @nogc nothrow dg) @nogc nothrow
    {
        if (fieldTTL !is null && side.hiddenTo != 0)
        {
            foreach (i; 0 .. capacity)
                if (slotLive(i))
                    if (auto r = dg(keyAt(i), *valAt(i)))
                        return r;
            return 0;
        }
        if (big)
            return large.opApply(dg);
        foreach (i; 0 .. count)
            if (auto r = dg(fieldAt(i), recs[i].v))
                return r;
        return 0;
    }

    // ----- lifecycle -----

    /// Deep copy (dups fields + each value). Used by RObj.deepDup / COPY.
    SmallHash dup() const @nogc nothrow @trusted
    {
        SmallHash c;
        if (big)
        {
            foreach (i; 0 .. large.capacity)
                if (large.slotLive(i))
                    c.set(large.keyAt(i), large.valAt(i).dup());
        }
        else
        {
            foreach (i; 0 .. count)
                c.append(fieldAt(i), recs[i].v.dup());
            c.wide = wide;
        }
        // clone the field-TTL side-map (keyed by name, independent of tier)
        if (fieldTTL !is null)
            (cast(FieldTTLMap*) fieldTTL).opApply((const(char)[] f, ref ulong at) @nogc nothrow {
                c.setFieldTTL(f, at);
                return 0;
            });
        return c;
    }

    void clear() @nogc nothrow
    {
        if (big)
            large.free();
        else
            foreach (i; 0 .. count)
                recs[i].v.free();
        if (fieldTTL !is null)
        {
            show();
            fieldTTL.clear(); // drop every field TTL; keep the map alloc for reuse
            minDeadline = 0;
        }
        if (big)
        {
            // the union now reads as the small tier: start it empty
            count = cap = blen = bcap = 0;
            blk = null;
        }
        else
            count = blen = 0;
        big = wide = false;
    }

    void free() @nogc nothrow @trusted
    {
        clear();
        if (fieldTTL !is null)
        {
            fieldTTL.free();
            KeyspaceAllocator.instance.deallocate((cast(void*) fieldTTL)[0 .. TTLSide.sizeof]);
            fieldTTL = null;
        }
        if (blk !is null)
        {
            KeyspaceAllocator.instance.deallocate((cast(void*) blk)[0 .. blkSize]);
            blk = null;
            cap = bcap = 0;
        }
    }

    // one-way small -> large: move every field/value into the Dict
    pragma(inline, false) private void spill() @nogc nothrow @trusted
    {
        import core.lifetime : emplace;

        // the table takes the block's place in the union: keep the block aside
        auto ob = blk;
        immutable n = count, osize = blkSize;
        auto orecs = cast(Rec*) ob;
        emplace(&large);
        big = true;
        wide = false;
        foreach (i; 0 .. n) // value ownership transfers to the Dict
            large.set(cast(const(char)[]) ob[orecs[i].pos .. orecs[i].pos + orecs[i].len], orecs[i].v);
        if (ob !is null)
            KeyspaceAllocator.instance.deallocate((cast(void*) ob)[0 .. osize]);
    }

    private void append(scope const(char)[] k, StrVal v) @nogc nothrow @trusted
    {
        immutable needB = blen + k.length;
        if (count == cap || needB > bcap)
            grow(needB);
        auto r = &recs[count];
        immutable at = cast(uint)(cast(size_t) cap * Rec.sizeof + blen);
        memcpy(blk + at, k.ptr, k.length);
        r.pos = at;
        r.len = cast(uint) k.length;
        r.v = v;
        count++;
        blen = cast(uint) needB;
    }

    // room for one more record and `needB` field bytes: one realloc of the
    // block, the byte area moved up when the record array grows
    pragma(inline, false) private void grow(size_t needB) @nogc nothrow @trusted
    {
        import core.stdc.string : memmove;

        immutable uint ncap = count == cap ? (cap ? cap * 2 : 2) : cap;
        uint nbc = bcap;
        if (needB > bcap)
        {
            nbc = bcap ? bcap * 2 : 16;
            while (nbc < needB)
                nbc *= 2;
        }
        void[] b = blk is null ? null : (cast(void*) blk)[0 .. blkSize];
        immutable ok = regrow(KeyspaceAllocator.instance, b, cast(size_t) ncap * Rec.sizeof + nbc);
        assert(ok, "out of memory");
        blk = cast(ubyte*) b.ptr;
        if (ncap != cap)
        {
            // the byte area moves up past the larger record array
            immutable uint shift = (ncap - cap) * cast(uint) Rec.sizeof;
            if (blen)
                memmove(blk + cast(size_t) ncap * Rec.sizeof, blk + cast(size_t) cap * Rec.sizeof, blen);
            foreach (i; 0 .. count)
                recs[i].pos += shift;
        }
        cap = ncap;
        bcap = nbc;
    }
}

static assert(SmallHash.sizeof == 48);

@nogc nothrow unittest // reapExpired regression: it collects due field names as
{                       // slices INTO the fieldTTL key memory, then remove()s each.
    // remove() must drop the field BEFORE clearing the TTL (which frees that key
    // slice) — else `k` dangles and the composed allocator (freelist next-ptr
    // overwrite) leaves the field un-removed. malloc hid this; this test catches it.
    SmallHash h;
    scope (exit)
        h.free();
    h.set("f1", StrVal.of("v1"));
    h.set("f2", StrVal.of("v2"));
    h.setFieldTTL("f1", 100); // deadline 100, reap at now=200
    assert(h.getFieldTTL("f1") == 100);
    immutable reaped = h.reapExpired(200);
    assert(reaped == 1, "expired field not reaped");
    assert(h.get("f1") is null, "reaped field still present (remove UAF)");
    assert(h.get("f2") !is null, "live field wrongly dropped");
    assert(h.length == 1);
}

@("smallhash.hidden_fields")
unittest // what is hidden is for no reader, and is all there once shown; both tiers
{
    foreach (n; [6, 300])
    {
        char[8] kb = void;
        const(char)[] key(int i)
        {
            import core.stdc.stdio : snprintf;

            return kb[0 .. snprintf(kb.ptr, kb.length, "f%d", i)];
        }

        SmallHash h;
        scope (exit)
            h.free();
        foreach (i; 0 .. n)
            h.set(key(i), StrVal.of("v"));
        foreach (i; 0 .. 4)
            h.setFieldTTL(key(i), 100 + i);

        void sees(size_t gone)
        {
            size_t a, b, c;
            foreach (i; 0 .. n)
                a += h.get(key(i)) !is null;
            foreach (i; 0 .. h.capacity)
                b += h.slotLive(i);
            foreach (k, ref v; h)
                c++;
            size_t d;
            ulong at;
            do
                at = h.scan(at, (size_t i) @nogc nothrow { d++; });
            while (at);
            assert(h.length == n - gone && a == h.length && b == a && c == a && d == a);
        }

        sees(0);
        h.hide(101);
        sees(2);
        assert(h.nextSeenDue == 102);
        h.hide(101);
        sees(2);
        h.hide(103);
        sees(4);
        assert(h.nextSeenDue == 0);
        h.show();
        sees(0);
        h.hide(103);
        auto c = h.dup();
        assert(c.length == n && c.getFieldTTL("f0") == 100 && c.getFieldTTL("f3") == 103);
        c.free();
        assert(h.reapExpired(100) == 1);
        sees(1);
    }
}
