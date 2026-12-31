/// The two checksums of Kafka: CRC-32C (batches, magic 2) and the CRC-32 of zlib (messages, magic 1). Both take the
/// bits of a byte from the lowest on. Where the processor has an instruction for it, it is used: x86-64 (our builds
/// ask for x86-64-v3, which has that of CRC-32C; the carry-less multiplication is asked for when running).
module dreads.crc;

@nogc nothrow:

private enum uint CASTAGNOLI = 0x82F63B78, IEEE = 0xEDB88320;

/// T[k][b]: what the byte `b` does to the checksum when `k` more bytes follow.
private uint[256][8] tables(uint poly) pure @safe
{
    uint[256][8] t;
    foreach (i; 0 .. 256)
    {
        uint c = cast(uint) i;
        foreach (_; 0 .. 8)
            c = c & 1 ? poly ^ (c >> 1) : c >> 1;
        t[0][i] = c;
    }
    foreach (k; 1 .. 8)
        foreach (i; 0 .. 256)
            t[k][i] = t[0][t[k - 1][i] & 0xFF] ^ (t[k - 1][i] >> 8);
    return t;
}

private immutable uint[256][8] C_TABLES = tables(CASTAGNOLI);
private immutable uint[256][8] I_TABLES = tables(IEEE);

/// 8 bytes, the first of them the lowest.
pragma(inline, true)
private ulong eight(scope const(ubyte)* p) pure @trusted
{
    version (LittleEndian)
    {
        import core.stdc.string : memcpy;

        ulong v = void;
        memcpy(&v, p, 8);
        return v;
    }
    else
    {
        ulong v;
        foreach_reverse (i; 0 .. 8)
            v = v << 8 | p[i];
        return v;
    }
}

private uint byTables(ref immutable uint[256][8] t, uint crc, scope const(ubyte)[] data) pure @trusted
{
    auto p = data.ptr;
    size_t n = data.length;
    for (; n >= 8; p += 8, n -= 8)
    {
        immutable v = eight(p) ^ crc;
        crc = t[7][v & 0xFF] ^ t[6][v >> 8 & 0xFF] ^ t[5][v >> 16 & 0xFF] ^ t[4][v >> 24 & 0xFF]
            ^ t[3][v >> 32 & 0xFF] ^ t[2][v >> 40 & 0xFF] ^ t[1][v >> 48 & 0xFF] ^ t[0][v >> 56];
    }
    foreach (b; p[0 .. n])
        crc = t[0][(crc ^ b) & 0xFF] ^ (crc >> 8);
    return crc;
}

version (LDC) version (X86_64)
{
    static if (__traits(targetHasFeature, "sse4.2"))
        version = CrcInstruction;
    version = Folding;
}

/// CRC-32C.
uint crc32c(scope const(ubyte)[] data) pure @trusted
{
    version (CrcInstruction)
    {
        import ldc.gccbuiltins_x86 : __builtin_ia32_crc32di, __builtin_ia32_crc32qi;

        ulong crc = uint.max;
        auto p = data.ptr;
        size_t n = data.length;
        for (; n >= 8; p += 8, n -= 8)
            crc = __builtin_ia32_crc32di(crc, eight(p));
        uint c = cast(uint) crc;
        foreach (b; p[0 .. n])
            c = __builtin_ia32_crc32qi(c, b);
        return ~c;
    }
    else
        return ~byTables(C_TABLES, uint.max, data);
}

/// CRC-32 as zlib and Ethernet have it.
uint crc32(scope const(ubyte)[] data) @trusted
{
    version (Folding)
    {
        import core.cpuid : hasPclmulqdq;

        if (data.length >= 32 && hasPclmulqdq)
            return ~folded(data);
    }
    return ~byTables(I_TABLES, uint.max, data);
}

version (Folding)
{
    import core.simd : long2;
    import ldc.attributes : target;

    /// x^n modulo the polynomial, lowest power in the highest bit, as the checksum itself.
    private uint power(int n) pure @safe
    {
        uint r = 0x8000_0000; // 1
        foreach (_; 0 .. n)
            r = r & 1 ? IEEE ^ (r >> 1) : r >> 1;
        return r;
    }

    // 16 bytes stand 128 bits before the next 16: their two halves (the first is the higher power) are multiplied by
    // what 128 more bits do to each. (A product of two such reversed numbers comes out one bit short: hence the << 1;
    // and 32 of the bits are those the remainder has more than the 64 that are multiplied.)
    private enum long FIRST = cast(long) power(128 + 32) << 1, SECOND = cast(long) power(128 - 32) << 1;

    /// The checksum's register after `data`, of at least 16 bytes.
    @target("pclmul") private uint folded(scope const(ubyte)[] data) @trusted
    {
        import ldc.gccbuiltins_x86 : __builtin_ia32_pclmulqdq128;

        static long2 load(scope const(ubyte)* p)
        {
            long2 v = void;
            v.array[0] = eight(p);
            v.array[1] = eight(p + 8);
            return v;
        }

        long2 by = [FIRST, SECOND];
        auto p = data.ptr;
        size_t n = data.length;
        long2 x = load(p);
        long2 begin = [cast(long) uint.max, 0];
        x ^= begin;
        for (p += 16, n -= 16; n >= 16; p += 16, n -= 16)
            x = __builtin_ia32_pclmulqdq128(x, by, 0x00) ^ __builtin_ia32_pclmulqdq128(x, by, 0x11) ^ load(p);
        // what is left is a message of 16 bytes with the same remainder, and the rest of the data after it
        ubyte[16] last = void;
        (cast(long*) last.ptr)[0] = x.array[0];
        (cast(long*) last.ptr)[1] = x.array[1];
        return byTables(I_TABLES, byTables(I_TABLES, 0, last[]), p[0 .. n]);
    }
}

unittest
{
    static uint slow(uint poly, const(ubyte)[] d)
    {
        uint c = uint.max;
        foreach (b; d)
        {
            c ^= b;
            foreach (_; 0 .. 8)
                c = c & 1 ? poly ^ (c >> 1) : c >> 1;
        }
        return ~c;
    }

    const nine = cast(const(ubyte)[]) "123456789";
    assert(crc32c(nine) == 0xE3069283 && crc32(nine) == 0xCBF43926);
    ubyte[700] b;
    uint r = 1;
    foreach (ref x; b)
        x = cast(ubyte)((r = r * 1_103_515_245 + 12_345) >> 16);
    foreach (from; 0 .. 9)
        foreach (n; 0 .. b.length - from)
        {
            const d = b[from .. from + n];
            immutable c = slow(CASTAGNOLI, d), i = slow(IEEE, d);
            assert(crc32c(d) == c && ~byTables(C_TABLES, uint.max, d) == c);
            assert(crc32(d) == i && ~byTables(I_TABLES, uint.max, d) == i);
        }
}
