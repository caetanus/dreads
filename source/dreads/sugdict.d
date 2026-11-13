module dreads.sugdict;

// The value of an FT.SUGADD key (dreads.ftsug): its own module, free of
// command-layer imports, so obj.d can hold it without an import cycle.

import core.stdc.stdlib : malloc, calloc, realloc, free;
import core.stdc.string : memcpy;
import emplace.hashmap : HashMap;

struct SugEnt
{
    const(char)[] term; // malloc'd
    float score;
    const(char)[] payload; // malloc'd, null = none
    ulong seq; // insertion order (ties)
}

struct SugDict
{
    SugEnt* e;
    size_t n, cap;
    HashMap!uint byTerm; // exact term -> slot
    ulong nextSeq;

    void free() @nogc nothrow @trusted
    {
        foreach (i; 0 .. n)
        {
            sfree(e[i].term);
            sfree(e[i].payload);
        }
        .free(e);
        e = null;
        n = cap = 0;
        byTerm.free();
    }

    SugDict* dup() const @nogc nothrow @trusted
    {
        auto d = cast(SugDict*) calloc(1, SugDict.sizeof);
        assert(d !is null, "out of memory");
        foreach (i; 0 .. n)
            d.put(e[i].term, e[i].score, e[i].payload, e[i].seq);
        d.nextSeq = nextSeq;
        return d;
    }

    size_t memory() const @nogc nothrow
    {
        size_t b = SugDict.sizeof + cap * SugEnt.sizeof;
        foreach (i; 0 .. n)
            b += e[i].term.length + e[i].payload.length + 32;
        return b;
    }

    /// Insert or update (`incr`: add to the score; payload replaced when given).
    void put(scope const(char)[] t, float s, scope const(char)[] pl, ulong seq = 0, bool incr = false) @nogc nothrow @trusted
    {
        if (auto p = byTerm.get(t))
        {
            auto x = &e[*p];
            x.score = incr ? x.score + s : s;
            if (pl !is null)
            {
                sfree(x.payload);
                x.payload = sdup(pl);
            }
            return;
        }
        if (n == cap)
        {
            immutable nc = cap ? cap * 2 : 8;
            auto ne = cast(SugEnt*) realloc(e, nc * SugEnt.sizeof);
            assert(ne !is null, "out of memory");
            e = ne;
            cap = nc;
        }
        e[n] = SugEnt(sdup(t), s, pl is null ? null : sdup(pl), seq ? seq : ++nextSeq);
        if (seq > nextSeq)
            nextSeq = seq;
        bool existed;
        *byTerm.upsert(e[n].term, existed) = cast(uint) n;
        n++;
    }

    bool del(scope const(char)[] t) @nogc nothrow @trusted
    {
        auto p = byTerm.get(t);
        if (p is null)
            return false;
        immutable i = *p;
        byTerm.remove(t);
        sfree(e[i].term);
        sfree(e[i].payload);
        if (i != n - 1)
        {
            e[i] = e[n - 1];
            *byTerm.get(e[i].term) = i;
        }
        n--;
        return true;
    }
}

package const(char)[] sdup(scope const(char)[] s) @nogc nothrow @trusted
{
    if (s is null)
        return null;
    auto p = cast(char*) malloc(s.length + 1);
    assert(p !is null, "out of memory");
    memcpy(p, s.ptr, s.length);
    return p[0 .. s.length];
}

package void sfree(ref const(char)[] s) @nogc nothrow @trusted
{
    if (s.ptr !is null)
        free(cast(void*) s.ptr);
    s = null;
}

