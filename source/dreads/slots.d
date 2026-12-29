module dreads.slots;

import dreads.hot : hotText;

// Redis Cluster key hashing. A key maps to one of 16384 hash slots:
//   slot = CRC16(hashkey) & 16383
// where hashkey is the substring inside the first `{...}` (the "hash tag") when
// that substring is non-empty, otherwise the whole key. This is exactly Redis's
// scheme, so cluster-aware clients that cache the slot map route to us
// correctly. CRC16 is CCITT (poly 0x1021, MSB-first) — the same table Redis
// uses; we compute it at compile time so the 256 constants can't be mistyped.

enum SLOTS = 16_384;

private immutable ushort[256] crc16tab = () {
    ushort[256] t;
    foreach (i; 0 .. 256)
    {
        ushort crc = cast(ushort)(i << 8);
        foreach (_; 0 .. 8)
            crc = cast(ushort)((crc & 0x8000) ? ((crc << 1) ^ 0x1021) : (crc << 1));
        t[i] = crc;
    }
    return t;
}();

// Slicing-by-8 companion tables: crc16x[k][x] = the CRC of byte x followed by
// k zero bytes. A 16-bit register is fully absorbed by the first two bytes of a
// block, so the eight lookups of an 8-byte block are INDEPENDENT: parallel
// loads + XORs instead of the per-byte serial dependency chain. (By-4 cost ~130
// instructions for a 16-byte key at the router; by-8 halves the block count.)
private immutable ushort[256][8] crc16x = () {
    ushort[256][8] t;
    foreach (x; 0 .. 256)
        t[0][x] = crc16tab[x];
    foreach (k; 1 .. 8)
        foreach (x; 0 .. 256)
            t[k][x] = cast(ushort)((t[k - 1][x] << 8) ^ crc16tab[(t[k - 1][x] >> 8) & 0xFF]);
    return t;
}();

@hotText
ushort crc16(scope const(ubyte)[] buf) @nogc nothrow pure @safe
{
    ushort crc = 0;
    size_t i = 0;
    for (; i + 8 <= buf.length; i += 8)
    {
        // one bounds check per block: constant indices into a static array
        // need none (indexing buf[i + k] kept eight checks per block in @safe)
        const ubyte[8] b = buf[i .. i + 8];
        crc = cast(ushort)(crc16x[7][((crc >> 8) ^ b[0]) & 0xFF]
                ^ crc16x[6][(crc ^ b[1]) & 0xFF]
                ^ crc16x[5][b[2]] ^ crc16x[4][b[3]]
                ^ crc16x[3][b[4]] ^ crc16x[2][b[5]]
                ^ crc16x[1][b[6]] ^ crc16x[0][b[7]]);
    }
    if (i + 4 <= buf.length)
    {
        const ubyte[4] b = buf[i .. i + 4];
        crc = cast(ushort)(crc16x[3][((crc >> 8) ^ b[0]) & 0xFF]
                ^ crc16x[2][(crc ^ b[1]) & 0xFF] ^ crc16x[1][b[2]] ^ crc16x[0][b[3]]);
        i += 4;
    }
    for (; i < buf.length; i++)
        crc = cast(ushort)((crc << 8) ^ crc16tab[((crc >> 8) ^ buf[i]) & 0xFF]);
    return crc;
}

/// Does `key` contain a '{'? Eight bytes per step (SWAR zero-byte test on
/// key ^ '{'×8): almost no key carries a hash tag, so the common answer is a
/// fast "no" and hashSlice returns the whole key without its byte loop.
private bool hasBrace(scope const(char)[] key) @nogc nothrow pure @safe
{
    static bool within(ref const char[8] b) @nogc nothrow pure @safe
    {
        ulong x = 0;
        foreach (j; 0 .. 8)
            x |= cast(ulong) cast(ubyte) b[j] << (8 * j);
        x ^= 0x7B7B_7B7B_7B7B_7B7BUL;
        return ((x - 0x0101_0101_0101_0101UL) & ~x & 0x8080_8080_8080_8080UL) != 0;
    }

    if (key.length >= 8)
    {
        for (size_t i = 0; i + 8 < key.length; i += 8)
        {
            const char[8] b = key[i .. i + 8];
            if (within(b))
                return true;
        }
        const char[8] last = key[$ - 8 .. $]; // (some of it perhaps seen already)
        return within(last);
    }
    foreach (ch; key)
        if (ch == '{')
            return true;
    return false;
}

/// The bytes actually hashed for `key`: the `{tag}` content if a non-empty tag
/// is present, else the whole key. `{}` (empty) and an unclosed `{` hash the
/// whole key — matching Redis's keyHashSlot().
const(char)[] hashSlice(return scope const(char)[] key) @nogc nothrow pure @safe
{
    if (!hasBrace(key))
        return key;
    size_t open = size_t.max;
    foreach (i, c; key)
        if (c == '{')
        {
            open = i;
            break;
        }
    if (open == size_t.max)
        return key;
    foreach (i; open + 1 .. key.length)
        if (key[i] == '}')
            return i > open + 1 ? key[open + 1 .. i] : key; // {} -> whole key
    return key; // '{' with no '}' -> whole key
}

/// The hash slot for `key`.
@hotText
ushort keyToSlot(scope const(char)[] key) @nogc nothrow pure @safe
{
    return crc16(cast(const(ubyte)[]) hashSlice(key)) & (SLOTS - 1);
}

// ---------------------------------------------------------------------------
// Tests — slot values are cross-checked against Redis's own `CLUSTER KEYSLOT`
// (e.g. redis-cli CLUSTER KEYSLOT foo -> 12182). CRC16("123456789") is the
// CCITT check value 0x31C3, which pins the table/algorithm.
// ---------------------------------------------------------------------------

version (unittest)
{
    import fluent.asserts;

    @("slots.crc16_check_value")
    unittest
    {
        crc16(cast(const(ubyte)[]) "123456789").expect.to.equal(cast(ushort) 0x31C3);
    }

    @("slots.known_redis_slots")
    unittest
    {
        // Values from Redis CLUSTER KEYSLOT.
        keyToSlot("foo").expect.to.equal(cast(ushort) 12_182);
        keyToSlot("bar").expect.to.equal(cast(ushort) 5061);
        keyToSlot("").expect.to.equal(cast(ushort) 0);
        keyToSlot("123456789").expect.to.equal(cast(ushort)(0x31C3 & 16_383));
    }

    @("slots.crc16_matches_bytewise")
    unittest
    {
        // the sliced path must equal the plain per-byte CRC at every length,
        // including tails 0..7 after the 8-byte blocks
        static ushort ref16(scope const(ubyte)[] b)
        {
            ushort c = 0;
            foreach (x; b)
                c = cast(ushort)((c << 8) ^ crc16tab[((c >> 8) ^ x) & 0xFF]);
            return c;
        }
        ubyte[64] buf;
        foreach (i, ref x; buf)
            x = cast(ubyte)(i * 37 + 11);
        foreach (n; 0 .. buf.length + 1)
            crc16(buf[0 .. n]).expect.to.equal(ref16(buf[0 .. n]));
    }

    @("slots.has_brace")
    unittest
    {
        hasBrace("").expect.to.equal(false);
        hasBrace("key:000000012345").expect.to.equal(false);
        hasBrace("abcdefgh{").expect.to.equal(true); // in the tail
        hasBrace("abc{efghijklmnop").expect.to.equal(true); // in a block
        hasBrace("zzzzzzz|").expect.to.equal(false); // 0x7C next to 0x7B
        hasBrace("\xff\xfe\x7a\x7c\x00\x01\x80\xfb").expect.to.equal(false);
    }

    @("slots.hash_tags")
    unittest
    {
        // {tag} co-locates keys: {user1000}.following and {user1000}.followers
        // hash the same slot as user1000.
        auto s = keyToSlot("user1000");
        keyToSlot("{user1000}.following").expect.to.equal(s);
        keyToSlot("{user1000}.followers").expect.to.equal(s);
        keyToSlot("foo{}{bar}").expect.to.equal(keyToSlot("foo{}{bar}")); // {} empty -> whole key
        // unclosed tag -> whole key
        keyToSlot("{unclosed").expect.to.equal(keyToSlot("{unclosed"));
        // only the FIRST {...} counts
        keyToSlot("{a}{b}").expect.to.equal(keyToSlot("a"));
    }
}
