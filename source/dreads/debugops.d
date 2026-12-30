/// DEBUG's words that look at or rebuild the data: the digest of the keys, POPULATE's keys, and joining the
/// shards' answers.
module dreads.debugops;

import dreads.aof : dumpKey;
import dreads.mem : ByteBuffer;
import dreads.obj : Keyspace, ObjType, RESP_DBS, RObj;
import dreads.resp : repArrayHeader, repBulk;
import dreads.xxh3 : xxh3;

@safe nothrow @nogc:

/// 160 bits. Joined by xor, so that neither the order of the keys nor the shard they live on counts.
struct Digest
{
@safe nothrow @nogc:
    ulong[3] w;

    void add(ulong h) pure
    {
        w[0] ^= spread(h ^ 0x9E37_79B9_7F4A_7C15);
        w[1] ^= spread(h ^ 0xC2B2_AE3D_27D4_EB4F);
        w[2] ^= spread(h ^ 0x1656_67B1_9E37_79F9) & uint.max;
    }

    char[40] hex() const pure
    {
        char[40] o;
        foreach (i, ref c; o)
            c = "0123456789abcdef"[w[i / 16] >> 4 * (i % 16) & 15];
        return o;
    }

    /// The xor with one written by `hex`.
    void join(scope const(char)[] h) pure
    {
        if (h.length != 40)
            return;
        foreach (i, c; h)
            w[i / 16] ^= ulong(c <= '9' ? c - '0' : c - 'a' + 10) << 4 * (i % 16);
    }

    private static ulong spread(ulong h) pure
    {
        h = (h ^ h >> 30) * 0xBF58_476D_1CE4_E5B9;
        h = (h ^ h >> 27) * 0x94D0_49BB_1331_11EB;
        return h ^ h >> 31;
    }
}

/// Of what `obj` holds, without its name. When it expires does not count, only that it does.
Digest digestOf(RObj* obj) @trusted
{
    Digest d;
    ByteBuffer b;
    scope (exit)
        b.release();
    b.appendByte(cast(char) obj.type);
    switch (obj.type)
    {
    case ObjType.hash:
        d.add(xxh3(b.data));
        foreach (i; 0 .. obj.hash.capacity)
        {
            if (!obj.hash.slotLive(i))
                continue;
            char[24] sb = void;
            b.clear();
            repBulk(b, obj.hash.keyAt(i));
            repBulk(b, obj.hash.valAt(i).bytes(sb));
            if (obj.hash.hasFieldTTL && obj.hash.getFieldTTL(obj.hash.keyAt(i)) != 0)
                b.append("expires");
            d.add(xxh3(b.data));
        }
        break;
    case ObjType.set:
        d.add(xxh3(b.data));
        foreach (i; 0 .. obj.set.capacity)
        {
            if (!obj.set.slotLive(i))
                continue;
            b.clear();
            repBulk(b, obj.set.keyAt(i));
            d.add(xxh3(b.data));
        }
        break;
    default:
        dumpKey(b, "", obj, true);
        d.add(xxh3(b.data));
    }
    if (obj.expireAtMs != 0)
        d.add(1);
    return d;
}

/// Of all the keys a client can reach in `dbs` (the skins' own spaces are not among them).
Digest digestOf(Keyspace[] dbs, ulong now) @trusted
{
    Digest all;
    ByteBuffer b;
    scope (exit)
        b.release();
    foreach (ref ks; dbs)
    {
        if (ks.db >= RESP_DBS)
            continue;
        foreach (i; 0 .. ks.d.capacity)
        {
            if (!ks.d.slotLive(i))
                continue;
            auto obj = ks.d.valAt(i);
            if (obj.expireAtMs != 0 && now >= obj.expireAtMs)
                continue;
            auto v = digestOf(obj);
            b.clear();
            b.appendByte(cast(char) ks.db);
            b.append(cast(const(ubyte)[]) v.w[]);
            b.append(ks.d.keyAt(i));
            all.add(xxh3(b.data));
        }
    }
    return all;
}

/// SET `prefix`:`i` value:`i`, cut or filled with zeros to `size` bytes (0: as it is).
void populateCmd(ref ByteBuffer o, scope const(char)[] key, long i, size_t size) @trusted
{
    import core.stdc.stdio : snprintf;

    char[32] v = 0;
    immutable n = snprintf(v.ptr, v.length, "value:%lld", i);
    repArrayHeader(o, 3);
    repBulk(o, "SET");
    repBulk(o, key);
    if (size == 0 || size <= n)
    {
        repBulk(o, v[0 .. size ? size : n]);
        return;
    }
    char[24] h = void;
    o.append(h[0 .. snprintf(h.ptr, h.length, "$%zu\r\n", size)]);
    o.append(v[0 .. n]);
    static immutable char[256] zeros = 0;
    for (size_t left = size - n; left;)
    {
        immutable part = left < zeros.length ? left : zeros.length;
        o.append(zeros[0 .. part]);
        left -= part;
    }
    o.append("\r\n");
}

/// The shards' answers to DIGEST (one digest) or DIGEST-VALUE (an array of them) as one. They all have the
/// same form.
void joinDigests(scope const(ubyte)[][] parts, ref ByteBuffer o) @trusted
{
    if (parts.length == 0)
        return;
    auto first = cast(const(char)[]) parts[0];
    size_t at = 0;
    while (at < first.length)
    {
        size_t end = at;
        while (end < first.length && first[end] != '\n')
            end++;
        if (first[at] == '+' && end == at + 42)
        {
            Digest d;
            foreach (p; parts)
                if (p.length >= end)
                    d.join(cast(const(char)[]) p[at + 1 .. at + 41]);
            auto h = d.hex;
            o.append("+");
            o.append(h[]);
            o.append("\r\n");
        }
        else
            o.append(first[at .. end < first.length ? end + 1 : end]);
        at = end + 1;
    }
}

unittest
{
    Digest a, b, c;
    a.add(1);
    a.add(2);
    b.add(2);
    b.add(1);
    assert(a == b && a != c);
    auto h = a.hex;
    c.join(h[]);
    assert(c == a);
    c.join(h[]);
    assert(c == Digest.init);
}
