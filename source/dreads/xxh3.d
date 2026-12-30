/// XXH3, 64 bits, without a seed: what DIGEST answers. Written after the published specification
/// (xxHash, Yann Collet); compared with the answers of redis 8.
module dreads.xxh3;

@safe pure nothrow @nogc:

private enum ulong P32_1 = 0x9E37_79B1, P32_2 = 0x85EB_CA77, P32_3 = 0xC2B2_AE3D;
private enum ulong P64_1 = 0x9E37_79B1_85EB_CA87, P64_2 = 0xC2B2_AE3D_27D4_EB4F, P64_3 = 0x1656_67B1_9E37_79F9,
        P64_4 = 0x85EB_CA77_C2B2_AE63, P64_5 = 0x27D4_EB2F_1656_67C5;
private enum ulong MIX_1 = 0x1656_6791_9E37_79F9, MIX_2 = 0x9FB2_1C65_1E98_DF25;

private immutable ubyte[192] SECRET = cast(immutable(ubyte)[192]) x"
    b8fe6c3923a44bbe7c01812cf721ad1cded46de9839097db7240a4a4b7b3671fcb79e64eccc0e578825ad07dccff7221
    b8084674f743248ee03590e6813a264c3c2852bb91c300cb88d0658b1b532ea371644897a20df94e3819ef46a9deacd8
    a8fa763fe39c343ff9dcbbc7c70b4f1d8a51e04bcdb45931c89f7ec9d9787364eac5ac8334d3ebc3c581a0fffa1363eb
    170ddd51b7f0da49d316552629d4689e2b16be587d47a1fc8ff8b8d17ad031ce45cb3a8f95160428afd7fbcabb4b407e";

private enum STRIPE = 64, STEP = 8, PER_BLOCK = (SECRET.length - STRIPE) / STEP, BLOCK = STRIPE * PER_BLOCK;

/// The number that lies at `at`, lowest byte first.
private T read(T)(scope const(ubyte)[] b, size_t at)
{
    import core.bitop : bswap;

    assert(at + T.sizeof <= b.length);
    const p = b[at .. at + T.sizeof]; // (looks at the bounds once)
    immutable v = (() @trusted { align(1) static struct U { align(1) T v; } return (cast(const(U)*) p.ptr).v; })();
    version (BigEndian)
        return bswap(v);
    else
        return v;
}

private ulong key(size_t at) { return read!ulong(SECRET[], at); }

/// Both halves of the product.
private ulong fold(ulong a, ulong b)
{
    import core.int128 : Cent, mul;

    immutable p = mul(Cent(a), Cent(b));
    return p.lo ^ p.hi;
}

private ulong last(ulong h)
{
    h ^= h >> 37;
    h *= MIX_1;
    return h ^ h >> 32;
}

private ulong last64(ulong h)
{
    h ^= h >> 33;
    h *= P64_2;
    h ^= h >> 29;
    h *= P64_3;
    return h ^ h >> 32;
}

private ulong mix(scope const(ubyte)[] b, size_t at, size_t k)
{
    return fold(read!ulong(b, at) ^ key(k), read!ulong(b, at + 8) ^ key(k + 8));
}

private void stripe(ref ulong[8] acc, scope const(ubyte)[] b, size_t at, size_t k)
{
    const s = b[at .. at + STRIPE], ks = SECRET[k .. k + STRIPE];
    static foreach (i; 0 .. 8)
    {{
        immutable v = read!ulong(s, 8 * i), x = v ^ read!ulong(ks, 8 * i);
        acc[i ^ 1] += v;
        acc[i] += (x & uint.max) * (x >> 32);
    }}
}

private ulong large(scope const(ubyte)[] b)
{
    ulong[8] acc = [P32_3, P64_1, P64_2, P64_3, P64_4, P32_2, P64_5, P32_1];
    immutable blocks = (b.length - 1) / BLOCK;
    foreach (n; 0 .. blocks)
    {
        foreach (i; 0 .. PER_BLOCK)
            stripe(acc, b, n * BLOCK + i * STRIPE, i * STEP);
        foreach (i, ref a; acc)
            a = (a ^ a >> 47 ^ key(SECRET.length - STRIPE + 8 * i)) * P32_1;
    }
    foreach (i; 0 .. (b.length - 1 - blocks * BLOCK) / STRIPE)
        stripe(acc, b, blocks * BLOCK + i * STRIPE, i * STEP);
    stripe(acc, b, b.length - STRIPE, SECRET.length - STRIPE - 7);
    ulong h = b.length * P64_1;
    static foreach (i; 0 .. 4)
        h += fold(acc[2 * i] ^ key(11 + 16 * i), acc[2 * i + 1] ^ key(19 + 16 * i));
    return last(h);
}

ulong xxh3(scope const(ubyte)[] b)
{
    import core.bitop : bswap, rol;

    immutable n = b.length;
    if (n == 0)
        return last64(key(56) ^ key(64));
    if (n <= 3)
        return last64((uint(b[0]) << 16 | uint(b[n >> 1]) << 24 | b[n - 1] | cast(uint) n << 8)
                ^ ulong(read!uint(SECRET[], 0) ^ read!uint(SECRET[], 4)));
    if (n <= 8)
    {
        ulong h = (read!uint(b, n - 4) + (ulong(read!uint(b, 0)) << 32)) ^ key(8) ^ key(16);
        h ^= rol(h, 49) ^ rol(h, 24);
        h *= MIX_2;
        h ^= (h >> 35) + n;
        h *= MIX_2;
        return h ^ h >> 28;
    }
    if (n <= 16)
    {
        immutable lo = read!ulong(b, 0) ^ key(24) ^ key(32), hi = read!ulong(b, n - 8) ^ key(40) ^ key(48);
        return last(n + bswap(lo) + hi + fold(lo, hi));
    }
    if (n > 240)
        return large(b);
    ulong h = n * P64_1;
    if (n <= 128)
    {
        foreach (i; 0 .. (n - 1) / 32 + 1) // from both ends
            h += mix(b, 16 * i, 32 * i) + mix(b, n - 16 * (i + 1), 32 * i + 16);
        return last(h);
    }
    foreach (i; 0 .. 8)
        h += mix(b, 16 * i, 16 * i);
    h = last(h);
    foreach (i; 8 .. n / 16)
        h += mix(b, 16 * i, 16 * (i - 8) + 3);
    return last(h + mix(b, n - 16, 136 - 17));
}

unittest // (redis 8's answers)
{
    assert(xxh3(cast(const(ubyte)[]) "hello") == 0x9555_e855_5c62_dcfd);
    assert(xxh3(cast(const(ubyte)[]) "12345") == 0xf340_99ed_e96b_5581);
}
