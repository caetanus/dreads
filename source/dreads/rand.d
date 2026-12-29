module dreads.rand;

// Tiny non-cryptographic PRNG (xorshift64*) for the random-pick commands
// (RANDOMKEY, SRANDMEMBER, HRANDFIELD, ZRANDMEMBER, SPOP sampling). @nogc,
// one mul per draw. NOT for anything security-sensitive.

import dreads.mem : Arena;

// THREAD-LOCAL (share-nothing rule): a __gshared xorshift raced under
// thread-per-shard — two threads reading the same state draw the SAME value and
// one update is lost. Each thread owns a stream; shard workers re-seed with
// their id mixed in (shardThreadEntry) so streams differ across shards.
private ulong gRandState = 0x9E37_79B9_7F4A_7C15;

/// Mix boot-time entropy in (the wall clock is plenty for shuffling replies).
public void seedRand(ulong seed) @nogc nothrow
{
    gRandState = seed | 1; // state must never be zero
}

/// Next 64 random bits.
public ulong nextRand() @nogc nothrow
{
    auto x = gRandState;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    gRandState = x;
    return x * 0x2545_F491_4F6C_DD1D;
}

/// `n` different places of the `cap` of a table, any `n` of its `len` live ones with the same
/// chance; `n` < `len`. A few of many are drawn, else all are looked at.
public size_t[] sample(size_t n, size_t cap, size_t len, scope bool delegate(size_t) @nogc nothrow live,
        ref Arena arena) @nogc nothrow
{
    auto res = arena.allocArray!size_t(n);
    if (n <= len / FEW)
    {
        size_t size = 4;
        while (size < 2 * n)
            size *= 2;
        auto drawn = arena.allocArray!size_t(size); // place + 1, at its hash or after it
        drawn[] = 0;
        size_t got = 0;
        while (got < n)
        {
            immutable i = randBelow(cap);
            if (!live(i))
                continue;
            auto h = (i * 0x9E37_79B9_7F4A_7C15 >> 32) & (size - 1);
            while (drawn[h] != 0 && drawn[h] != i + 1)
                h = (h + 1) & (size - 1);
            if (drawn[h] != 0)
                continue;
            drawn[h] = i + 1;
            res[got++] = i;
        }
        return res;
    }
    size_t seen = 0;
    foreach (i; 0 .. cap)
    {
        if (!live(i))
            continue;
        if (seen < n)
            res[seen] = i;
        else
        {
            immutable j = randBelow(seen + 1);
            if (j < n)
                res[j] = i;
        }
        seen++;
    }
    return res;
}

public enum FEW = 8; /// of so many, one may be drawn

unittest // different, live, and each as often as the others
{
    Arena arena;
    foreach (n; [1, 7, 12, 60])
    {
        uint[256] times;
        foreach (_; 0 .. 4000)
        {
            arena.reset();
            bool[256] here;
            foreach (i; sample(n, 256, 128, (i) => i % 2 == 1, arena))
            {
                assert(i % 2 == 1 && !here[i]);
                here[i] = true;
                times[i]++;
            }
        }
        foreach (i, t; times)
            assert(i % 2 == 0 ? t == 0 : t > 4000 * n / 128 * 1 / 2 - 15 && t < 4000 * n / 128 * 3 / 2 + 30);
    }
}

/// Uniform-ish draw in [0, n). n must be > 0 (modulo bias is fine here).
public size_t randBelow(size_t n) @nogc nothrow
{
    return cast(size_t)(nextRand() % n);
}
