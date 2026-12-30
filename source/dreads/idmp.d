module dreads.idmp;

// XADD key IDMP producer id ...: a message that comes again is not added again (Redis 8.6). A stream
// remembers, of each producer, the last ids it had and the entries they became: as many and for as long
// as XCFGSET says. The time is that of the entry's id, so that all who read the log forget alike.
// The commands are in dreads.idmpops.

import dreads.alloc : KeyspaceAllocator;
import dreads.mem : memFreeSlice = freeSlice, memMallocDup = mallocDup;
import dreads.stream : FieldPair, StreamID;
import emplace.deque : Deque;
import emplace.hashmap : HashMap;

@nogc nothrow:

enum uint MAX_SECONDS = 86_400, MAX_IDS = 10_000, DEFAULT = 100;

/// What a stream remembers. Not there (null) in one that never had an IDMP.
struct Idmp
{
nothrow @nogc:
    uint seconds = DEFAULT; /// for how long
    uint most = DEFAULT; /// ids of each producer
    ulong added, duplicates; /// since ever
    HashMap!(Producer, KeyspaceAllocator) producers;
    private size_t swept; // the slot of `producers` where forgetting goes on

    static Idmp* make(uint seconds, uint most) @trusted
    {
        import core.lifetime : emplace;

        auto m = cast(Idmp*) KeyspaceAllocator.instance.allocate(Idmp.sizeof).ptr;
        assert(m !is null, "out of memory");
        emplace(m);
        m.seconds = seconds;
        m.most = most;
        return m;
    }

    static void drop(ref Idmp* m) @trusted
    {
        if (m is null)
            return;
        m.producers.free();
        KeyspaceAllocator.instance.deallocate((cast(void*) m)[0 .. Idmp.sizeof]);
        m = null;
    }

    Idmp* dup() const @trusted
    {
        auto src = cast(Idmp*)&this;
        auto m = make(seconds, most);
        foreach (i; 0 .. src.producers.capacity)
            if (src.producers.slotLive(i))
                foreach (ref r; src.producers.valAt(i).line[])
                    m.put(src.producers.keyAt(i), r.name, r.id);
        m.added = added;
        m.duplicates = duplicates;
        return m;
    }

    /// The entry this one became, if it came before.
    bool find(scope const(char)[] producer, scope const(char)[] name, ulong now, out StreamID id)
    {
        auto p = producers.get(producer);
        auto got = p is null ? null : p.ids.get(name);
        if (got is null || old(*got, now))
            return false;
        id = *got;
        return true;
    }

    /// Remember it, and forget what is too old or too much. (Not of one it has.)
    void put(scope const(char)[] producer, scope const(char)[] name, StreamID id) @trusted
    {
        bool had;
        auto p = producers.upsert(producer, had);
        if (p.ids.contains(name))
            p.remove(name); // too old: else it would have been found
        while (p.line.length >= most)
            p.popFront();
        p.ids.set(name, id);
        p.line.pushBack(Remembered(memMallocDup!KeyspaceAllocator(name), id));
        added++;
    }

    /// Forget what is too old, of this producer and of some others.
    void forget(scope const(char)[] producer, ulong now)
    {
        if (auto p = producers.get(producer))
            forget(*p, now);
        enum STEP = 4; // slots
        foreach (_; 0 .. STEP)
        {
            if (swept >= producers.capacity)
            {
                swept = 0;
                break;
            }
            immutable i = swept++;
            if (!producers.slotLive(i))
                continue;
            auto p = producers.valAt(i);
            forget(*p, now);
            if (p.line.empty && producers.keyAt(i) != producer)
                producers.remove(producers.keyAt(i));
        }
    }

    /// How many are remembered at this time, of how many producers.
    void count(ulong now, out size_t ids, out size_t of)
    {
        foreach (i; 0 .. producers.capacity)
        {
            if (!producers.slotLive(i))
                continue;
            size_t n;
            foreach (ref r; producers.valAt(i).line[])
                n += !old(r.id, now);
            ids += n;
            of += n != 0;
        }
    }

    /// Other limits: what was remembered under the old ones is forgotten. False: they are these.
    bool limit(uint seconds, uint most)
    {
        if (seconds == this.seconds && most == this.most)
            return false;
        this.seconds = seconds;
        this.most = most;
        producers.free();
        swept = 0;
        return true;
    }

    private void forget(ref Producer p, ulong now)
    {
        while (!p.line.empty && old(p.line.front.id, now))
            p.popFront();
    }

    private bool old(StreamID id, ulong now) const
    {
        return id.ms < now && now - id.ms >= seconds * 1000UL;
    }
}

private struct Remembered
{
    const(char)[] name;
    StreamID id;

    void free() nothrow @nogc
    {
        memFreeSlice!KeyspaceAllocator(name);
    }
}

struct Producer
{
nothrow @nogc:
    Deque!(Remembered, KeyspaceAllocator) line; // as they came
    HashMap!(StreamID, KeyspaceAllocator) ids;

    void popFront()
    {
        ids.remove(line.front.name);
        line.popFront();
    }

    void remove(scope const(char)[] name) @trusted
    {
        foreach (_; 0 .. line.length) // (all go round, that one out: rare)
        {
            auto r = line.front;
            immutable it = r.name == name;
            auto own = memMallocDup!KeyspaceAllocator(r.name);
            line.popFront();
            if (it)
                memFreeSlice!KeyspaceAllocator(own);
            else
                line.pushBack(Remembered(own, r.id));
        }
        ids.remove(name);
    }

    void free() @trusted
    {
        destroy!false(line);
        ids.free();
    }
}

/// The name IDMPAUTO gives to a message: the same fields and values, in whatever order, have the same.
void nameOf(scope const(FieldPair)[] pairs, ref ubyte[16] name) @trusted
{
    import std.digest.sha : SHA256;

    ulong[2] sum;
    foreach (ref p; pairs)
    {
        SHA256 h;
        h.start();
        ulong[2] sizes = [p.field.length, p.value.length];
        h.put(cast(const(ubyte)[]) sizes[]);
        h.put(cast(const(ubyte)[]) p.field);
        h.put(cast(const(ubyte)[]) p.value);
        auto d = h.finish();
        immutable w = cast(ulong[4]) d;
        immutable low = sum[0] + w[0];
        sum[1] += w[1] + (low < sum[0]);
        sum[0] = low;
    }
    name = cast(ubyte[16]) sum;
}

unittest // as many and for as long as it is told
{
    auto m = Idmp.make(10, 3);
    scope (exit)
        Idmp.drop(m);
    StreamID id;
    foreach (i; 0 .. 5)
        m.put("p", "abcde"[i .. i + 1], StreamID(1000 + i, 0));
    m.put("q", "a", StreamID(1000, 7));
    assert(!m.find("p", "a", 1000, id) && !m.find("p", "b", 1000, id));
    assert(m.find("p", "c", 1000, id) && id == StreamID(1002, 0));
    assert(m.find("q", "a", 1000, id) && id == StreamID(1000, 7));
    assert(m.find("p", "c", 11_001, id) && !m.find("p", "c", 11_002, id));
    size_t ids, of;
    m.count(11_002, ids, of);
    assert(ids == 2 && of == 1);
    auto d = m.dup();
    m.put("p", "d", StreamID(20_000, 0)); // again, being too old
    m.forget("p", 20_000);
    m.count(20_000, ids, of);
    assert(ids == 1 && of == 1 && m.find("p", "d", 20_000, id) && id == StreamID(20_000, 0));
    d.count(1000, ids, of);
    assert(ids == 4 && of == 2 && d.added == 6);
    assert(d.limit(10, 4) && !d.limit(10, 4));
    d.count(1000, ids, of);
    assert(ids == 0 && d.added == 6);
    Idmp.drop(d);
}

unittest // a name says what is in the message, not in which order
{
    ubyte[16] a, b;
    nameOf([FieldPair("f", "v"), FieldPair("g", "h")], a);
    nameOf([FieldPair("g", "h"), FieldPair("f", "v")], b);
    assert(a == b);
    nameOf([FieldPair("f", "vg"), FieldPair("", "h")], b);
    assert(a != b);
    nameOf([FieldPair("f", "v"), FieldPair("f", "v")], a);
    nameOf([FieldPair("f", "v")], b);
    assert(a != b);
}
