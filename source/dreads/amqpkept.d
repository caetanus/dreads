module dreads.amqpkept;

// What AMQP consumers got and have not acknowledged, kept in the keyspace
// (`amqp-durable-unacked yes`): a hash beside each queue's list, on the queue's own
// shard. So the AOF, its rewrite and the raft log and snapshot have it with nothing of
// their own, and the bodies are not logged again: a delivery logs what it moved, by
// count. The fields are the 8 bytes of a number that grows with each delivery; "n" is
// the next one.
//
//   DREADS.AMQPTAKE queue kept count [first]    head of the queue -> kept; [first, record...]
//   DREADS.AMQPDONE queue kept first n [...]    those n are settled
//   DREADS.AMQPBACK queue kept [id record ...]  back to the queue's front; with none, all

import dreads.dict : fmtLong, StrVal;
import dreads.mem : ByteBuffer;
import dreads.obj : Keyspace, ObjType;
import dreads.resp;

public enum KEPT_PREFIX = "amq.unacked:{";

/// The hash of a queue's list: same slot, whatever braces the name has, by a tag of its own.
public void keptKey(scope const(char)[] queueKey, ref ByteBuffer o) nothrow @nogc @trusted
{
    import dreads.slots : keyToSlot;

    static uint[] tags; // TLS: by slot, the least number that falls there (+1)
    if (tags.length == 0)
    {
        import core.stdc.stdlib : calloc;

        auto p = cast(uint*) calloc(16_384, uint.sizeof);
        assert(p !is null, "out of memory");
        tags = p[0 .. 16_384];
        char[12] nb = void;
        uint left = 16_384;
        for (uint i = 0; left; i++)
        {
            immutable s = keyToSlot(digits(i, nb));
            if (tags[s] == 0)
            {
                tags[s] = i + 1;
                left--;
            }
        }
    }
    char[12] nb = void;
    o.clear();
    o.append(KEPT_PREFIX);
    o.append(digits(tags[keyToSlot(queueKey)] - 1, nb));
    o.append("}");
    o.append(queueKey);
}

/// The queue's list a kept hash belongs to; null = the key is not one.
public const(char)[] keptQueue(return scope const(char)[] key) nothrow @nogc
{
    if (key.length <= KEPT_PREFIX.length || key[0 .. KEPT_PREFIX.length] != KEPT_PREFIX)
        return null;
    foreach (i; KEPT_PREFIX.length .. key.length)
        if (key[i] == '}')
            return key[i + 1 .. $];
    return null;
}

private const(char)[] digits(ulong v, return ref char[12] b) nothrow @nogc
{
    size_t at = b.length;
    do
    {
        b[--at] = cast(char)('0' + v % 10);
        v /= 10;
    }
    while (v);
    return b[at .. $];
}

private char[8] field(ulong id) nothrow @nogc
{
    char[8] b = void;
    foreach (i; 0 .. 8)
        b[i] = cast(char)(id >> (56 - 8 * i));
    return b;
}

private bool number(scope const(char)[] s, out ulong v) nothrow @nogc
{
    import dreads.commands : parseLong;

    long l;
    if (!parseLong(s, l) || l < 0)
        return false;
    v = l;
    return true;
}

private void wrongType(ref ByteBuffer o) nothrow @nogc
{
    o.append("-WRONGTYPE Operation against a key holding the wrong kind of value\r\n");
}

/// DREADS.AMQPTAKE
public void amqpTake(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) nothrow @nogc
{
    import dreads.commands : gWriteNoOp, propagationOverride;
    import dreads.det : detNow = now;
    import dreads.notify : NClass, notifyKeyspaceEvent;

    ulong count, first;
    if (args.length < 3 || args.length > 4 || !number(args[2].str, count) || count == 0
            || args.length == 4 && !number(args[3].str, first))
        return repError(o, "ERR syntax error");
    bool wrong, wrongKept;
    auto q = ks.lookupTyped(args[0].str, ObjType.list, wrong);
    if (wrong)
        return wrongType(o);
    if (q is null || q.list.length == 0)
    {
        gWriteNoOp = true;
        return repNullArray(o);
    }
    auto kept = ks.getOrCreate(args[1].str, ObjType.hash, wrongKept);
    if (wrongKept)
        return wrongType(o);
    q = ks.lookupTyped(args[0].str, ObjType.list, wrong); // (the table may have grown)
    immutable n = count < q.list.length ? cast(size_t) count : q.list.length;
    if (args.length == 3)
    {
        // never one of before, though the hash went and came: whoever still holds one of
        // those would settle another message
        long next;
        if (auto f = kept.hash.get("n"))
            cast(void) f.asInt(next);
        immutable least = detNow() << 20;
        first = next < least ? least : next;
    }
    repArrayHeader(o, n + 1);
    repInt(o, first);
    foreach (i; 0 .. n)
    {
        auto f = field(first + i);
        kept.hash.set(f[], StrVal.ofRaw(q.list.front));
        repBulk(o, q.list.front);
        q.list.popFront();
    }
    kept.hash.set("n", StrVal.ofInt(first + n));
    notifyKeyspaceEvent(NClass.list, "lpop", args[0].str);
    ks.delIfEmpty(args[0].str, q);
    char[24] nb = void;
    propagationOverride.clear();
    repArrayHeader(propagationOverride, 5);
    repBulk(propagationOverride, "DREADS.AMQPTAKE");
    repBulk(propagationOverride, args[0].str);
    repBulk(propagationOverride, args[1].str);
    repBulk(propagationOverride, fmtLong(n, nb));
    repBulk(propagationOverride, fmtLong(first, nb));
}

/// DREADS.AMQPDONE
public void amqpDone(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) nothrow @nogc
{
    import dreads.commands : gWriteNoOp;

    if (args.length < 4 || args.length % 2)
        return repError(o, "ERR syntax error");
    bool wrong;
    auto kept = ks.lookupTyped(args[1].str, ObjType.hash, wrong);
    if (wrong)
        return wrongType(o);
    long gone;
    if (kept !is null)
        for (size_t i = 2; i < args.length; i += 2)
        {
            ulong first, n;
            if (!number(args[i].str, first) || !number(args[i + 1].str, n))
                return repError(o, "ERR syntax error");
            foreach (id; first .. first + n)
            {
                auto f = field(id);
                gone += kept.hash.del(f[]);
            }
        }
    if (gone)
        dropIfNone(ks, args[1].str);
    gWriteNoOp = gone == 0;
    repInt(o, gone);
}

/// DREADS.AMQPBACK
public void amqpBack(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) nothrow @nogc @trusted
{
    import dreads.amqp : markRedelivered;
    import dreads.commands : gWriteNoOp;
    import dreads.notify : NClass, notifyKeyspaceEvent;
    import emplace.vector : Vector;
    import std.algorithm.sorting : sort;

    if (args.length < 2 || args.length % 2)
        return repError(o, "ERR syntax error");
    bool wrong, wrongKept;
    auto kept = ks.lookupTyped(args[1].str, ObjType.hash, wrongKept);
    auto q = ks.lookupTyped(args[0].str, ObjType.list, wrong);
    if (wrong || wrongKept)
        return wrongType(o);
    if (kept is null)
    {
        gWriteNoOp = true;
        return repInt(o, 0);
    }
    if (q is null)
    {
        q = ks.getOrCreate(args[0].str, ObjType.list, wrong);
        kept = ks.lookupTyped(args[1].str, ObjType.hash, wrongKept); // (the table may have grown)
    }
    long n;
    if (args.length > 2)
    {
        for (size_t i = 2; i < args.length; i += 2)
        {
            ulong id;
            if (!number(args[i].str, id))
                continue;
            auto f = field(id);
            if (!kept.hash.del(f[])) // settled, or already back
                continue;
            q.list.pushFront(args[i + 1].str);
            n++;
        }
    }
    else
    {
        Vector!ulong ids;
        foreach (i; 0 .. kept.hash.capacity)
            if (kept.hash.slotLive(i) && kept.hash.keyAt(i).length == 8)
            {
                ulong id;
                foreach (c; kept.hash.keyAt(i))
                    id = id << 8 | c;
                ids.put(id);
            }
        sort!"a > b"(ids[]); // each goes to the front: the last one first
        ByteBuffer rec;
        char[24] sb = void;
        foreach (id; ids[])
        {
            auto f = field(id);
            markRedelivered(rec, cast(const(ubyte)[]) kept.hash.get(f[]).bytes(sb));
            kept.hash.del(f[]);
            q.list.pushFront(cast(const(char)[]) rec.data);
            n++;
        }
    }
    if (n)
    {
        import dreads.amqpdry : listGrew;

        notifyKeyspaceEvent(NClass.list, "lpush", args[0].str);
        listGrew(args[0].str);
    }
    gWriteNoOp = n == 0 && kept.hash.length > 1;
    ks.delIfEmpty(args[0].str, q);
    dropIfNone(ks, args[1].str);
    repInt(o, n);
}

// With nothing but the counter left, the hash goes.
private void dropIfNone(ref Keyspace ks, scope const(char)[] key) nothrow @nogc
{
    bool wrong;
    auto kept = ks.lookupTyped(key, ObjType.hash, wrong);
    if (kept !is null && (kept.hash.length == 0 || kept.hash.length == 1 && kept.hash.get("n") !is null))
        cast(void) ks.del(key);
}
