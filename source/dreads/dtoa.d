module dreads.dtoa;

// Double -> shortest-ish decimal text, the way redis:8 prints doubles in its
// replies (ZSCORE, Search scores): Grisu2 digit generation (Florian Loitsch,
// "Printing Floating-Point Numbers Quickly and Accurately with Integers",
// PLDI 2010 — implemented here from the paper) followed by redis:8's choice
// between plain and exponent notation (pinned on the wire, black box).
// Grisu2 is not always the shortest: 2.544740616845379 prints as
// 2.5447406168453792, exactly as on the wire.

private struct DiyFp
{
    ulong f;
    int e;
}

private struct PowCache
{
    ulong f;
    int e;
    int k; // the decimal exponent this entry approximates (10^k)
}

// 10^k for k = -348 .. 340 step 8, 64-bit significands rounded to nearest
// (computed with exact integers)
private static immutable PowCache[87] gPow10 = [
    PowCache(0xFA8FD5A0081C0288, -1220, -348),
    PowCache(0xBAAEE17FA23EBF76, -1193, -340),
    PowCache(0x8B16FB203055AC76, -1166, -332),
    PowCache(0xCF42894A5DCE35EA, -1140, -324),
    PowCache(0x9A6BB0AA55653B2D, -1113, -316),
    PowCache(0xE61ACF033D1A45DF, -1087, -308),
    PowCache(0xAB70FE17C79AC6CA, -1060, -300),
    PowCache(0xFF77B1FCBEBCDC4F, -1034, -292),
    PowCache(0xBE5691EF416BD60C, -1007, -284),
    PowCache(0x8DD01FAD907FFC3C, -980, -276),
    PowCache(0xD3515C2831559A83, -954, -268),
    PowCache(0x9D71AC8FADA6C9B5, -927, -260),
    PowCache(0xEA9C227723EE8BCB, -901, -252),
    PowCache(0xAECC49914078536D, -874, -244),
    PowCache(0x823C12795DB6CE57, -847, -236),
    PowCache(0xC21094364DFB5637, -821, -228),
    PowCache(0x9096EA6F3848984F, -794, -220),
    PowCache(0xD77485CB25823AC7, -768, -212),
    PowCache(0xA086CFCD97BF97F4, -741, -204),
    PowCache(0xEF340A98172AACE5, -715, -196),
    PowCache(0xB23867FB2A35B28E, -688, -188),
    PowCache(0x84C8D4DFD2C63F3B, -661, -180),
    PowCache(0xC5DD44271AD3CDBA, -635, -172),
    PowCache(0x936B9FCEBB25C996, -608, -164),
    PowCache(0xDBAC6C247D62A584, -582, -156),
    PowCache(0xA3AB66580D5FDAF6, -555, -148),
    PowCache(0xF3E2F893DEC3F126, -529, -140),
    PowCache(0xB5B5ADA8AAFF80B8, -502, -132),
    PowCache(0x87625F056C7C4A8B, -475, -124),
    PowCache(0xC9BCFF6034C13053, -449, -116),
    PowCache(0x964E858C91BA2655, -422, -108),
    PowCache(0xDFF9772470297EBD, -396, -100),
    PowCache(0xA6DFBD9FB8E5B88F, -369, -92),
    PowCache(0xF8A95FCF88747D94, -343, -84),
    PowCache(0xB94470938FA89BCF, -316, -76),
    PowCache(0x8A08F0F8BF0F156B, -289, -68),
    PowCache(0xCDB02555653131B6, -263, -60),
    PowCache(0x993FE2C6D07B7FAC, -236, -52),
    PowCache(0xE45C10C42A2B3B06, -210, -44),
    PowCache(0xAA242499697392D3, -183, -36),
    PowCache(0xFD87B5F28300CA0E, -157, -28),
    PowCache(0xBCE5086492111AEB, -130, -20),
    PowCache(0x8CBCCC096F5088CC, -103, -12),
    PowCache(0xD1B71758E219652C, -77, -4),
    PowCache(0x9C40000000000000, -50, 4),
    PowCache(0xE8D4A51000000000, -24, 12),
    PowCache(0xAD78EBC5AC620000, 3, 20),
    PowCache(0x813F3978F8940984, 30, 28),
    PowCache(0xC097CE7BC90715B3, 56, 36),
    PowCache(0x8F7E32CE7BEA5C70, 83, 44),
    PowCache(0xD5D238A4ABE98068, 109, 52),
    PowCache(0x9F4F2726179A2245, 136, 60),
    PowCache(0xED63A231D4C4FB27, 162, 68),
    PowCache(0xB0DE65388CC8ADA8, 189, 76),
    PowCache(0x83C7088E1AAB65DB, 216, 84),
    PowCache(0xC45D1DF942711D9A, 242, 92),
    PowCache(0x924D692CA61BE758, 269, 100),
    PowCache(0xDA01EE641A708DEA, 295, 108),
    PowCache(0xA26DA3999AEF774A, 322, 116),
    PowCache(0xF209787BB47D6B85, 348, 124),
    PowCache(0xB454E4A179DD1877, 375, 132),
    PowCache(0x865B86925B9BC5C2, 402, 140),
    PowCache(0xC83553C5C8965D3D, 428, 148),
    PowCache(0x952AB45CFA97A0B3, 455, 156),
    PowCache(0xDE469FBD99A05FE3, 481, 164),
    PowCache(0xA59BC234DB398C25, 508, 172),
    PowCache(0xF6C69A72A3989F5C, 534, 180),
    PowCache(0xB7DCBF5354E9BECE, 561, 188),
    PowCache(0x88FCF317F22241E2, 588, 196),
    PowCache(0xCC20CE9BD35C78A5, 614, 204),
    PowCache(0x98165AF37B2153DF, 641, 212),
    PowCache(0xE2A0B5DC971F303A, 667, 220),
    PowCache(0xA8D9D1535CE3B396, 694, 228),
    PowCache(0xFB9B7CD9A4A7443C, 720, 236),
    PowCache(0xBB764C4CA7A44410, 747, 244),
    PowCache(0x8BAB8EEFB6409C1A, 774, 252),
    PowCache(0xD01FEF10A657842C, 800, 260),
    PowCache(0x9B10A4E5E9913129, 827, 268),
    PowCache(0xE7109BFBA19C0C9D, 853, 276),
    PowCache(0xAC2820D9623BF429, 880, 284),
    PowCache(0x80444B5E7AA7CF85, 907, 292),
    PowCache(0xBF21E44003ACDD2D, 933, 300),
    PowCache(0x8E679C2F5E44FF8F, 960, 308),
    PowCache(0xD433179D9C8CB841, 986, 316),
    PowCache(0x9E19DB92B4E31BA9, 1013, 324),
    PowCache(0xEB96BF6EBADF77D9, 1039, 332),
    PowCache(0xAF87023B9BF0EE6B, 1066, 340),
];

private DiyFp mul(DiyFp a, DiyFp b) @nogc nothrow pure @safe
{
    // the upper 64 bits of the 128-bit product, rounded
    immutable ulong M32 = 0xFFFF_FFFF;
    immutable ulong a1 = a.f >> 32, a0 = a.f & M32, b1 = b.f >> 32, b0 = b.f & M32;
    immutable ulong hh = a1 * b1, hl = a1 * b0, lh = a0 * b1, ll = a0 * b0;
    ulong mid = (ll >> 32) + (hl & M32) + (lh & M32);
    mid += 1UL << 31; // round
    return DiyFp(hh + (hl >> 32) + (lh >> 32) + (mid >> 32), a.e + b.e + 64);
}

private DiyFp normalize(DiyFp x) @nogc nothrow pure @safe
{
    while (!(x.f & (1UL << 63)))
    {
        x.f <<= 1;
        x.e--;
    }
    return x;
}

/// Grisu2: the digits of `v` (> 0, finite) into `buf` and the decimal
/// exponent K such that v ~ digits * 10^K. Returns the digit count.
size_t grisu2(double v, ref char[24] buf, out int K) @nogc nothrow @trusted
{
    immutable ulong bits = *cast(const(ulong)*)&v;
    immutable ulong frac = bits & ((1UL << 52) - 1);
    immutable int bexp = cast(int)((bits >> 52) & 0x7FF);
    DiyFp w = bexp ? DiyFp(frac | (1UL << 52), bexp - 1075) : DiyFp(frac, -1074);
    // boundaries: m+ = (2f + 1) / 2, m- = (2f - 1) / 2, or (4f - 1) / 4 when
    // the lower neighbour is closer (f is a power of two, not subnormal)
    DiyFp mp = normalize(DiyFp((w.f << 1) + 1, w.e - 1));
    DiyFp mm = (frac == 0 && bexp > 1) ? DiyFp((w.f << 2) - 1, w.e - 2) : DiyFp((w.f << 1) - 1, w.e - 1);
    mm.f <<= mm.e - mp.e;
    mm.e = mp.e;
    w = normalize(w);
    // a cached power c = 10^-k bringing the product's exponent into [-60, -32]
    enum int ALPHA = -60;
    // (the smallest table entry that reaches the window)
    size_t idx = 0;
    while (idx + 1 < gPow10.length && mp.e + gPow10[idx].e + 64 < ALPHA)
        idx++;
    immutable c = DiyFp(gPow10[idx].f, gPow10[idx].e);
    K = -gPow10[idx].k;
    immutable W = mul(w, c);
    auto Wp = mul(mp, c), Wm = mul(mm, c);
    Wm.f++;
    Wp.f--;
    ulong delta = Wp.f - Wm.f;
    // digit generation from W+ (integer part p1, fraction p2)
    immutable int sh = -Wp.e;
    immutable ulong one = 1UL << sh;
    immutable ulong wpw = Wp.f - W.f;
    uint p1 = cast(uint)(Wp.f >> sh);
    ulong p2 = Wp.f & (one - 1);
    static immutable uint[10] pow10 = [1, 10, 100, 1000, 10000, 100000, 1000000, 10000000,
        100000000, 1000000000];
    int kappa = 10;
    while (kappa > 0 && pow10[kappa - 1] > p1)
        kappa--;
    size_t n = 0;
    while (kappa > 0)
    {
        immutable uint div = pow10[kappa - 1];
        immutable uint d = p1 / div;
        p1 %= div;
        if (d || n)
            buf[n++] = cast(char)('0' + d);
        kappa--;
        immutable ulong rest = (cast(ulong) p1 << sh) + p2;
        if (rest <= delta)
        {
            K += kappa;
            round(buf, n, delta, rest, cast(ulong) pow10[kappa] << sh, wpw);
            return n;
        }
    }
    for (;;)
    {
        p2 *= 10;
        delta *= 10;
        immutable d = cast(uint)(p2 >> sh);
        if (d || n)
            buf[n++] = cast(char)('0' + d);
        p2 &= one - 1;
        kappa--;
        if (p2 < delta)
        {
            K += kappa;
            // (the distance to w scales with the digits produced; 64-bit
            // arithmetic, wrapping like the reference implementation's)
            static immutable ulong[20] p10 = () {
                ulong[20] t;
                t[0] = 1;
                foreach (j; 1 .. 20)
                    t[j] = t[j - 1] * 10;
                return t;
            }();
            immutable int i = -kappa;
            round(buf, n, delta, p2, one, i < 20 ? wpw * p10[i] : 0);
            return n;
        }
    }
}

/// Move the last digit towards w while the result stays inside the interval
/// and gets closer to w.
private void round(ref char[24] buf, size_t n, ulong delta, ulong rest, ulong tenKappa, ulong wpw) @nogc nothrow pure @safe
{
    while (rest < wpw && delta - rest >= tenKappa
            && (rest + tenKappa < wpw || wpw - rest > rest + tenKappa - wpw))
    {
        buf[n - 1]--;
        rest += tenKappa;
    }
}

/// `d` as redis:8 prints a double reply: an integral value up to 2^62 as
/// an integer, else Grisu2's digits in plain or exponent notation.
const(char)[] fmtRedisDouble(return ref char[48] out_, double d) @nogc nothrow @trusted
{
    import core.stdc.stdio : snprintf;

    if (d != d)
        return "nan";
    if (d == double.infinity)
        return "inf";
    if (d == -double.infinity)
        return "-inf";
    if (d == 0)
        return "0";
    enum double LIM = 4611686018427387904.0; // 2^62
    if (d >= -LIM && d <= LIM && d == cast(double) cast(long) d)
    {
        immutable n = snprintf(out_.ptr, out_.length, "%lld", cast(long) d);
        return out_[0 .. n];
    }
    size_t o = 0;
    if (d < 0)
    {
        out_[o++] = '-';
        d = -d;
    }
    char[24] dg = void;
    int K;
    immutable nd = cast(int) grisu2(d, dg, K);
    immutable int e10 = K + nd - 1; // the first digit's power of ten
    immutable int ae = e10 < 0 ? -e10 : e10;
    if (K >= 0 && ae < nd + 7)
    {
        // plain integer: the digits, then K zeros
        out_[o .. o + nd] = dg[0 .. nd];
        o += nd;
        foreach (_; 0 .. K)
            out_[o++] = '0';
        return out_[0 .. o];
    }
    if (K < 0 && (K > -7 || ae < 4))
    {
        immutable int ip = nd + K; // digits before the point
        if (ip <= 0)
        {
            out_[o++] = '0';
            out_[o++] = '.';
            foreach (_; 0 .. -ip)
                out_[o++] = '0';
            out_[o .. o + nd] = dg[0 .. nd];
            o += nd;
        }
        else
        {
            out_[o .. o + ip] = dg[0 .. ip];
            o += ip;
            out_[o++] = '.';
            out_[o .. o + nd - ip] = dg[ip .. nd];
            o += nd - ip;
        }
        return out_[0 .. o];
    }
    out_[o++] = dg[0];
    if (nd > 1)
    {
        out_[o++] = '.';
        out_[o .. o + nd - 1] = dg[1 .. nd];
        o += nd - 1;
    }
    out_[o++] = 'e';
    out_[o++] = e10 < 0 ? '-' : '+';
    char[8] eb = void;
    size_t en = 0;
    int x = ae;
    do
    {
        eb[en++] = cast(char)('0' + x % 10);
        x /= 10;
    }
    while (x);
    foreach_reverse (k; 0 .. en)
        out_[o++] = eb[k];
    return out_[0 .. o];
}
