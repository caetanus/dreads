/// AMQP consumers of an empty queue sleep until something comes into it.
///
/// Each shard keeps, for the queues it owns, which shards have a consumer that found the queue
/// empty; the write that puts something in tells them, once. A shard keeps, for its own consumers,
/// what it has asked for. Between shards all of it goes by message (ShardMsg.amqpDry): nothing here
/// is read by another thread. A notice that is lost costs one TICK, no more.
module dreads.amqpdry;

import core.time : Duration, msecs;
import dreads.alloc : gAllocShard, gThreadsPolicy, MAX_SHARDS;
import dreads.obj : gDbs, Keyspace, ObjType;
import dreads.shard : myKeyspace, sharded, shardEnqueue, ShardMsg, shardOfSlot, shardTryEnqueue, shardWake, tShard;
import vibe.core.sync : createManualEvent, LocalManualEvent;

private enum TICK = 100.msecs;
private enum MAX_KEYS = 4096; // of queues nobody waits for any more; then they are thrown out

// the owner's side
private struct Wants
{
    ulong[string] want; // queue key -> shards (or threads) to tell
    int dry; // how many of them have any
}

private Wants tOwn;
private int tDry; // all that RESP's own commands look at: tOwn.dry, or see dryInParts
/// With the threads policy the owner is a partition: this is read and written under its lock
/// (tShard names it), by whichever thread is there. Consumers are of threads.
private __gshared Wants[MAX_SHARDS] gOwn;
/// (set then) Runs `fn` in the key's partition; tells thread `dst`, or answers that its lane is full.
public __gshared void function(scope const(char)[] key, scope void delegate() nothrow fn) nothrow gDryAsk;
public __gshared bool function(uint dst, scope const(char)[] key, ulong meta) nothrow gDryTell; /// ditto

/// Threads policy, with an AMQP port: this thread's writes look at what their partition has.
void dryInParts() @nogc nothrow { tDry = 1; }

private void count(int d) nothrow
{
    own().dry += d;
    if (!gThreadsPolicy)
        tDry += d;
}

pragma(inline, true)
private ref Wants own() @nogc nothrow @trusted
{
    return gThreadsPolicy ? gOwn[tShard] : tOwn;
}

// This shard or thread (which in a partition tShard does not name).
pragma(inline, true)
private uint me() @nogc nothrow @trusted
{
    return gThreadsPolicy ? gAllocShard : tShard;
}

// the consumers' side
private Dry[][string] tHere; // queue key -> this shard's consumers
private bool[string] tAsked; // the owner knows of us, and has not told us yet

/// One consumer.
final class Dry
{
    private LocalManualEvent evt;
    private string[] keys; // the queue's, or one for each of its priorities
    private bool told; // something came in
    private bool look; // see wake
    bool poked; // the last `wait` ended, or did not begin, because of a `wake`

    this(string[] keys) nothrow
    {
        this.keys = keys;
        evt = createManualEvent();
        try
            foreach (key; keys)
                tHere[key] ~= this;
        catch (Exception)
        {
        }
    }

    /// It consumes no more.
    void end() nothrow
    {
        foreach (key; keys)
        {
            auto all = key in tHere;
            if (all is null)
                continue;
            foreach (i, d; *all)
                if (d is this)
                {
                    (*all)[i] = (*all)[$ - 1];
                    *all = (*all)[0 .. $ - 1];
                    break;
                }
            if (all.length == 0)
                tHere.remove(key);
        }
    }

    /// Something else to look at: the connection, the channel or the queue may be gone.
    void wake() nothrow
    {
        look = true;
        evt.emit();
    }

    private void tell() nothrow
    {
        told = true;
        evt.emit();
    }

    /// It could not take anything: until `wake`, or a TICK.
    void idle()
    {
        immutable seen = evt.emitCount;
        if (!look)
            cast(void) evt.wait(TICK, seen);
        look = false;
    }

    /// From when this was done on, whatever comes into one of them ends the next `sleep`. (The owners take this and what
    /// this thread asks of them afterwards in that order.)
    void ask(uint db) nothrow
    {
        told = look = false;
        seen_ = evt.emitCount;
        foreach (key; keys)
            .ask(key, db, true);
    }

    /// See `ask`; `most`: no longer.
    void sleep(Duration most) nothrow
    {
        try
            if (!told && !look)
                cast(void) evt.wait(most, seen_);
        catch (Exception)
        {
        }
    }

    private int seen_;

    /// The queue was empty: until something comes into it, or a TICK. True: it was told.
    /// `more`: there is something, but nothing for us; until more comes (also since the last time).
    bool wait(uint db, bool more = false)
    {
        if (!more) // (the owner looks whether there is something)
            told = false;
        auto seen = evt.emitCount;
        foreach (key; keys) // (only of those that told us since)
            .ask(key, db, more);
        if (!told && !look)
            cast(void) evt.wait(TICK, seen);
        immutable came = told;
        poked = look;
        told = look = false;
        return came;
    }
}

private void ask(string key, uint db, bool more) nothrow
{
    import dreads.mem : ByteBuffer;
    import dreads.slots : keyToSlot;

    if (key in tAsked)
        return;
    try
        tAsked[key] = true;
    catch (Exception)
        return;
    if (gThreadsPolicy)
        return gDryAsk(key, () nothrow { want(key, me, db, more); });
    immutable owner = sharded() ? cast(uint) shardOfSlot(keyToSlot(key)) : tShard;
    if (owner == tShard)
        return want(key, tShard, db, more);
    ByteBuffer m; // (not static: a full lane makes this fiber wait)
    m.appendByte(cast(char)(db | (more ? MORE : 0)));
    m.append(key);
    shardEnqueue(owner, m.data, null, tShard, ShardMsg.amqpDry);
    shardWake(owner);
}

private enum ubyte MORE = 0x80; // (with the database, in a message)

// (owner) `shard` has a consumer that found the queue empty, or (`more`) nothing for it in there.
private void want(scope const(char)[] key, uint shard, uint db, bool more) nothrow @trusted
{
    auto o = more ? null : (sharded() ? myKeyspace(db) : &gDbs[db]).lookup(key);
    if (o !is null && o.type == ObjType.list && o.list.length != 0) // it came meanwhile
    {
        if (tell(key, shard))
            return;
    }
    try
    {
        auto w = &own();
        auto p = cast(string) key in w.want;
        if (p is null)
        {
            if (w.want.length >= MAX_KEYS + w.dry)
                foreach (k; w.want.keys)
                    if (w.want[k] == 0)
                        w.want.remove(k);
            w.want[key.idup] = 0;
            p = cast(string) key in w.want;
        }
        if (*p == 0)
            count(1);
        *p |= 1UL << shard;
    }
    catch (Exception)
    {
    }
}

/// (owner) A list has grown; called by the commands that do it, so it never waits.
pragma(inline, true)
void listGrew(scope const(char)[] key) @nogc nothrow @trusted
{
    // (an emit is not declared @nogc, but it only puts fibers in a queue)
    if (tDry != 0)
        (cast(void function(scope const(char)[]) @nogc nothrow)&grew)(key);
}

/// (at the key's home) The same for what is not a list: whoever asked to be told of `key` is.
void nudge(scope const(char)[] key) nothrow
{
    if (gThreadsPolicy)
        gDryAsk(key, () nothrow { grew(key); });
    else
        grew(key);
}

pragma(inline, false)
private void grew(scope const(char)[] key) nothrow @trusted
{
    import core.bitop : bsf;

    if (own().dry == 0)
        return;
    auto p = cast(string) key in own().want;
    if (p is null || *p == 0)
        return;
    ulong left;
    for (auto m = *p; m != 0; m &= m - 1)
    {
        immutable s = cast(uint) bsf(m);
        if (!tell(key, s))
            left |= 1UL << s; // (with the next one)
    }
    *p = left;
    if (left == 0)
        count(-1);
}

// (owner) False: its lane is full.
private bool tell(scope const(char)[] key, uint shard) nothrow
{
    if (shard == me)
    {
        cameIn(key);
        return true;
    }
    if (gThreadsPolicy)
        return gDryTell(shard, key, TOLD);
    if (!shardTryEnqueue(shard, cast(const(ubyte)[]) key, null, tShard | TOLD, ShardMsg.amqpDry))
        return false;
    shardWake(shard);
    return true;
}

private enum ulong TOLD = 1UL << 32; // (in `meta`) from the owner

// This shard's consumers of the queue may look again.
private void cameIn(scope const(char)[] key) nothrow @trusted
{
    tAsked.remove(cast(string) key);
    if (auto all = cast(string) key in tHere)
        foreach (d; *all)
            d.tell();
}

/// The queue is no more.
void wakeAll(scope const(char)[] key) nothrow @trusted
{
    if (auto all = cast(string) key in tHere)
        foreach (d; *all)
            d.wake();
}

/// A ShardMsg.amqpDry.
void dryMsg(scope const(ubyte)[] p, ulong meta) nothrow @trusted
{
    if (meta & TOLD)
        cameIn(cast(const(char)[]) p);
    else if (p.length > 1)
        want(cast(const(char)[]) p[1 .. $], cast(uint) meta, p[0] & ~MORE, (p[0] & MORE) != 0);
}
