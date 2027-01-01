module dreads.obj;

import dreads.hot : hotText;

// Typed value objects and the keyspace. RObj is a tagged union over the five
// Redis data structures; all payloads are plain @nogc data freed via free().

import dreads.dict : Dict, StrVal, Unit;
import dreads.list : DList;
import dreads.stream : Stream, StreamID, nowMs;
import dreads.det : detNow = now;
import core.time : MonoTime;
import dreads.notify : notifyKeyspaceEvent, NClass;
import dreads.zset : ZSet;
import dreads.smallset : SmallSet;
import dreads.smallhash : SmallHash;
import dreads.smallzset : SmallZSet;
import dreads.vectorset : VectorSet;
import dreads.json : JNode, jfree, jcopy;
import dreads.sugdict : SugDict;
import emplace.map : Map;
import emplace.hashmap : HashMap;

version (KeyWatch)
    import dreads.notify : keyTouched;
version (PartWatch)
    import dreads.partwatch : partTouched;
import dreads.alloc : KeyspaceAllocator;
import dreads.lazyfree : BatchSink, LazyFree;
import emplace.vector : Vector;
import std.experimental.allocator.mallocator : Mallocator;

public enum ObjType : ubyte
{
    str,
    list,
    hash,
    set,
    zset,
    stream,
    vectorset, // Redis 8 vector set (dreads.vectorset); appended — tags above don't move
    json, // RedisJSON document (dreads.json); appended
    sug, // FT.SUGADD's auto-complete dictionary (dreads.ftsug, "trietype0"); appended
}

/// Coarse LRU clock in seconds, refreshed by the server's 1s timer — keeps
/// per-lookup touching to a single store instead of a clock_gettime call.
/// JUSTIFIED __gshared exception (share-nothing rule): word-size, and every
/// writer stores the SAME wall-clock value — a torn/raced read is impossible
/// (single store) and a stale-by-a-tick read is exactly what a coarse clock is.
/// 0 while a policy that counts uses (LFU) is on: `lruSecs` then holds a count, see lfuTouch.
public __gshared uint lruClock;

/// What a key just made has in `lruSecs`. (Without it, it would be the first to be evicted.)
public __gshared uint gFreshStamp;

/// How LFU counts (lfu-log-factor, lfu-decay-time) and how many keys are looked at to evict one.
public __gshared uint gLfuLogFactor = 10, gLfuDecayTime = 1;

/// Under LFU `lruSecs` is the minute of the last use (16 bits) and, in the low byte, the count: it
/// grows ever more rarely (1M uses fill it) and loses one for each lfu-decay-time minutes unused.
/// What is above these is a time in seconds, from before the policy was changed.
public enum uint LFU_STAMPS = 1 << 24;
private enum LFU_NEW = 5; // so that a new key is not the first to go

/// The clock of `lruSecs`, set each second and when the policy changes.
public void setAccessClock(ulong ms, bool lfu) @nogc nothrow
{
    immutable secs = cast(uint)(ms / 1000);
    gFreshStamp = lfu ? (secs / 60 & 0xFFFF) << 8 | LFU_NEW : secs;
    lruClock = lfu ? 0 : secs;
}

/// The count in `stamp`, less what it lost since.
public uint lfuCount(uint stamp) @nogc nothrow
{
    if (stamp >= LFU_STAMPS)
        return LFU_NEW;
    immutable idle = (gFreshStamp >> 8) - (stamp >> 8) & 0xFFFF;
    immutable lost = gLfuDecayTime ? idle / gLfuDecayTime : 0, n = stamp & 0xFF;
    return n > lost ? n - lost : 0;
}

/// `lruSecs` of a key with `stamp` after one more use.
pragma(inline, false) public uint lfuTouched(uint stamp) @nogc nothrow
{
    static uint seed = 2_463_534_242; // (of each thread)
    uint n = lfuCount(stamp);
    if (n < 255)
    {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        immutable above = n > LFU_NEW ? n - LFU_NEW : 0;
        if (seed % (cast(ulong) above * gLfuLogFactor + 1) == 0)
            n++;
    }
    return gFreshStamp & 0xFFFF00 | n;
}

unittest
{
    immutable clock = lruClock, fresh = gFreshStamp;
    scope (exit)
    {
        lruClock = clock;
        gFreshStamp = fresh;
    }
    setAccessClock(60_000UL * 70_000, true);
    uint s = gFreshStamp;
    assert(lruClock == 0 && s < LFU_STAMPS && lfuCount(s) == LFU_NEW);
    foreach (_; 0 .. 100)
        s = lfuTouched(s);
    immutable some = lfuCount(s);
    assert(some >= 7 && some <= 20);
    foreach (_; 0 .. 100_000)
        s = lfuTouched(s);
    immutable many = lfuCount(s);
    assert(many > 100 && many < 200);
    setAccessClock(60_000UL * 70_010, true); // ten minutes later
    assert(lfuCount(s) == many - 10);
    assert(lfuCount(1_700_000_000) == LFU_NEW); // from before the policy
    setAccessClock(1_700_000_000_000, false);
    assert(lruClock == 1_700_000_000 && gFreshStamp == lruClock);
}

/// Whether the drop-soon active-expiration timer runs (mirrors
/// Config.activeExpire). Off = lazy-only expiry — the fast default. Gates every
/// index-maintenance path, so SET-with-TTL pays nothing when active expiry is off.
public __gshared bool gActiveExpire;

/// Whether a thread walks its tables, a little at a time, for keys whose time has run out
/// (`active-expire sweep`, and `yes`). Costs a write with a TTL one byte; a table that never
/// had one is not walked.
public __gshared bool gSweepExpired;

/// INFO stats: lifetime count of keys dropped by lazy or active expiration.
/// TLS (share-nothing): each shard reaps its own keyspace; INFO reports the
/// serving shard's tally (v1 gap: no cross-shard sum — SHARDING.md).
public ulong gExpiredKeys;

/// INFO stats: keys that commands which only read looked for, and found or not (see `look`).
public ulong gKeysFound, gKeysMissed;

/// Background (timer) eviction: opt-in like gActiveExpire (default off — the
/// write path already frees on demand; the cycle only matters for the Redis
/// contract that a key can be evicted without a subsequent write). INFO stats
/// `evicted_keys` counts keys dropped by maxmemory pressure (write path + cycle).
/// JUSTIFIED __gshared exception: config mirror, word-size bool, written by
/// CONFIG SET (rare) and only read as a gate — a stale read delays one cycle.
public __gshared bool gActiveEviction;
public ulong gEvictedKeys; // TLS: per-shard eviction tally (INFO: serving shard's)

/// INFO stats `expired_fields`: hash fields dropped by TTL (lazy/active reap or a
/// past-deadline HEXPIRE/HGETEX/HSETEX). The per-field analog of gExpiredKeys.
public ulong gExpiredFields; // TLS: per-shard tally (see gExpiredKeys)

/// Import mode (`CONFIG SET import-mode yes` + `CLIENT IMPORT-SOURCE ON`): a
/// bulk-load window for migration tools. While on, expiration is PAUSED so a
/// stream of RESTOREs with absolute TTLs (some already past) loads consistently
/// instead of racing the expiry cycle. Turned off, normal expiry resumes.
/// JUSTIFIED __gshared exception: CONFIG-SET mirror, word-size bool gate.
public __gshared bool gImportMode;

/// A log or a snapshot is being read: no key runs out by itself. What ran out back then is in there as a DEL, and
/// a deadline that is over by now may have been put off, or taken back, further down. TLS: of the thread that reads.
public bool tLogLoads;
/// The same for the fields of a hash: only from where the log says so on (see LOG_TELLS_FIELDS), for
/// before v0.13.16 nothing was written when a field ran out.
public bool tLogTellsFields;

/// The CURRENT command's client is in `CLIENT IMPORT-SOURCE ON` — set per command
/// by the serve loop (mirrors gRespProto/gCmdConn). Only such a client may VISIT
/// an expired-but-kept key while import-mode is on; normal clients see it as gone.
public bool gImportSourceActive; // TLS: per-command flag, inherently per-thread (like gCmdConn)

/// INFO clients: clients currently parked in a blocking wait (B*POP etc.).
/// Also counts clients parked by a CLIENT PAUSE barrier (Valkey counts postponed
/// clients as blocked), so `wait_for_blocked_clients_count` sees a paused client.
// SHARED (unlike the other TLS stats): a client blocked via a cross-shard hop
// (phase 2.5b) parks its fiber on ONE router while the test/monitor connection
// asking INFO may sit on ANOTHER — blocked_clients must be globally visible.
// Rare-path counter: atomic add on block entry/exit only, plain load to read.
public shared long gBlockedClients;

/// Of these, the ones whose command is still on its way to the shard of its key. INFO leaves them out:
/// who sees that somebody waits, and then comes, must come after them.
public shared long gBlockedOnWay;

/// For INFO: how many wait, each in its place in the line.
public long blockedInLine() @nogc nothrow @safe
{
    import core.atomic : atomicLoad;

    immutable all = atomicLoad(gBlockedClients); // (first: they are counted after they are on their way)
    immutable n = all - atomicLoad(gBlockedOnWay);
    return n < 0 ? 0 : n;
}

/// INFO clients: number of live client connections. TLS (not __gshared) on
/// purpose — with the coming per-thread sharding each shard accepts and serves
/// its own connections, so this is a per-thread tally that INFO aggregates;
/// a shared counter would both race and need migrating. See register/unregister.
public long gConnectedClients;

/// CLIENT TRACKING invalidation hook: when a key is physically removed by an
/// expiry (active or lazy), the server layer queues a tracking invalidation for
/// it. Null until the server installs it (so obj.d stays independent of tracking).
public __gshared void function(scope const(char)[] key) nothrow @nogc gTrackInvalidateHook;

/// Master-authoritative expiry (avoids the ontological fork: two nodes with
/// conflicting truth about whether a key is alive). A key's DELETION is a side
/// effect that ONLY the master produces — the data layer never reaps a key on
/// its own initiative under replication. When `lookup`/`activeExpireCycle` find
/// `key` (in db `db`) past its deadline, they ask this hook how its removal
/// propagates and whether to delete it locally NOW:
///   true  = delete locally now (standalone; OR deterministic apply re-execution
///           where every node reaps identically under the injected clock)
///   false = do NOT delete — the leader put a check of the key in the log, which
///           deletes it on every node, or this is a follower that must never
///           self-expire. The key reads as nil meanwhile (the view), but
///           its physical death waits for the committed DEL.
/// Null (unit tests / pre-install) = behave as before: delete locally.
public alias ExpireReapHook = bool function(scope const(char)[] key, ubyte db) @nogc nothrow;
public __gshared ExpireReapHook gExpireReapHook;

/// Fields of the hash `key` have run out at `now` and are about to go: the server puts it in the log.
public __gshared bool function(scope const(char)[] key, ref SmallHash h, ulong now, ubyte db) @nogc nothrow gFieldsGoHook;

/// Set by the replicator around apply of a committed entry. When true, a lazy
/// expiry is happening during DETERMINISTIC re-execution (the injected clock is
/// frozen to the entry's stamp), so every node reaps identically and the delete
/// is local with no new DEL to propagate — reading it lets the reap hook tell a
/// deterministic apply apart from a live, node-local read.
/// Per thread: each shard applies its own keys while the others serve clients.
public bool gApplying;

/// CLIENT PAUSE state (server layer owns the barrier/replay; kept here so INFO in
/// the data plane can read it without a module cycle). `gPauseUntilMs` is the
/// absolute deadline (0 = not paused); `gPauseAll` true = pause ALL, false = WRITE
/// only. Stacking keeps the higher end-time and the most restrictive action.
/// THREAD-LOCAL: CLIENT PAUSE is v1 shard-local (it barriers the issuer's
/// shard only — SHARDING.md gap; whole-server pause = 2b hop broadcast).
public ulong gPauseUntilMs;
public bool gPauseAll = true;
public ulong gPauseIssuer; // conn id that set the pause (exempt from it)

/// The logical databases (Redis SELECT 0..15). The *current* db is per-client
/// (`Conn.db`); the connection dispatches against `gDbs[conn.db]`, SELECT just
/// moves that per-connection index, and the replay/apply path takes the db from
/// the log. Default db 0, so single-DB workloads are unchanged.
public enum RESP_DBS = 16; // SELECT/MOVE/COPY/SWAPDB/FLUSH* cap: the Redis 0-15
/// Three extra keyspaces sit ABOVE the RESP-visible range for the protocol
/// skins (known as AMQP=17, MQTT=18, SQS=19, Kafka=20, see dbNumber): invisible to
/// SELECT and spared by FLUSHALL, so a client's KEYS*/FLUSH can neither see
/// nor nuke broker state. A skin db may be pointed back at 0-15 to share with
/// RESP deliberately. The AOF's SELECT framing carries any db index, so they
/// persist and reload unchanged.
public enum NUM_DBS = 20; // total per-shard keyspaces (RESP 0-15 + 4 skin slots:
// AMQP, MQTT, Kafka, SQS). MUST cover every skin's db, or that skin's
// keyspace access indexes out of bounds (SQS at 19 crashed under NUM_DBS=19).

/// The databases of the skins, as places in these arrays, in the AOF and in the log of raft. These stay
/// as they were first written; the numbers people know them by are those of `dbNumber`.
public enum uint AMQP_SLOT = 16, MQTT_SLOT = 17, KAFKA_SLOT = 18, SQS_SLOT = 19;

/// The number by which a database is known, in options and in all that is shown: 0 to 15 are those of
/// RESP, 17 is AMQP's, 18 MQTT's, 19 SQS's and 20 Kafka's. (There is no 16.)
public uint dbNumber(size_t slot) @nogc nothrow pure @safe
{
    static immutable ubyte[4] skins = [17, 18, 20, 19];
    return slot < RESP_DBS || slot >= NUM_DBS ? cast(uint) slot : skins[slot - RESP_DBS];
}

@nogc nothrow pure @safe unittest
{
    assert(dbNumber(0) == 0 && dbNumber(15) == 15);
    assert(dbNumber(AMQP_SLOT) == 17 && dbNumber(MQTT_SLOT) == 18 && dbNumber(SQS_SLOT) == 19 && dbNumber(KAFKA_SLOT) == 20);
}

public __gshared Keyspace[NUM_DBS] gDbs;

/// Stamp each slot with its identity at startup, so `gDbs[i].db == i`.
shared static this()
{
    foreach (int i, ref d; gDbs)
        d.db = i;
}

/// THIS shard's off-loop free worker (UNLINK / lazyfree-lazy-server-del). Null
/// unless the server enabled it at startup; when null, deletes free inline.
/// THREAD-LOCAL, one per shard: its rings are SPSC (this shard is the only
/// producer and the only reclaim consumer) and the gathered blocks must go back
/// to THIS shard's KeyspaceAllocator. A single __gshared instance let shards 1..N
/// push into shard 0's ring and had shard 0 deallocate their blocks into its own
/// allocator — an AllocatorList ownership assert under --shards>1.
LazyFree gLazyFree;

/// Only offload a value this big or bigger — below it the scattered chase fits in
/// cache and the thread-handoff fixed cost isn't worth it (bench: the win grows with
/// size, 1.5x at 100k nodes to 7.6x at 1M). Tunable; validated by the UNLINK bench.
enum size_t LAZYFREE_MIN_ELEMS = 512;

/// GatherFn (runs on the free-thread) for a DETACHED RObj wrapper (Mallocator-
/// allocated by `Keyspace.unlink`). Gathers the value's backing blocks — the
/// scattered chase — into `sink` for the loop to deallocate, then frees the wrapper
/// STRUCT itself (Mallocator is thread-safe; the element blocks belong to the loop).
void gatherRObjLazy(void* ctx, ref BatchSink sink) @nogc nothrow @trusted
{
    auto ro = cast(RObj*) ctx;
    ro.gatherBlocks((void* p, size_t s) @nogc nothrow => sink.add(p, s));
    Mallocator.instance.deallocate((cast(void*) ro)[0 .. RObj.sizeof]);
}

/// A container's out-of-line home (KeyspaceAllocator, zero-filled: a zeroed
/// container is a valid empty one).
private T* boxNew(T)() @nogc nothrow @trusted
{
    import core.stdc.string : memset;

    auto b = KeyspaceAllocator.instance.allocate(T.sizeof);
    assert(b.ptr !is null, "out of memory");
    memset(b.ptr, 0, T.sizeof);
    return cast(T*) b.ptr;
}

private void boxFree(T)(ref T* p) @nogc nothrow @trusted
{
    KeyspaceAllocator.instance.deallocate((cast(void*) p)[0 .. T.sizeof]);
    p = null;
}

/// `ref T name()`: the container in its box. A container RObj is boxed when
/// it is made (`RObj.empty`), so the accessor is a plain load.
private mixin template Boxed(T, string name)
{
    mixin("ref T " ~ name ~ "() return @nogc nothrow @trusted { assert(" ~ name
            ~ "_ !is null, \"unboxed container\"); return *" ~ name ~ "_; }");
    mixin("ref const(T) " ~ name ~ "() const return @nogc nothrow @trusted { assert(" ~ name
            ~ "_ !is null, \"unboxed container\"); return *" ~ name ~ "_; }");
}

public struct RObj
{
    // Layout: the keyspace table holds an RObj inline in every slot (capacity
    // a power of two, so up to 2.6 slots per key), hence 32 bytes — with the
    // table's 8-byte slot header and 24-byte inline key, a slot is exactly one
    // 64-byte line. Strings live inline in the union (SET/GET/INCR touch no other
    // line); the containers (24..128 bytes each) live in a box the union points
    // to (`list`, `hash`, `set`, `zset`, `stream` are ref accessors); make one
    // with RObj.empty. A container's sub-expiry registration (hash field TTLs)
    // lives in the Keyspace's side map, not here: few keys carry one.
    ObjType type;
    private ubyte[3] expSlot_; // active expiry: index in the deadline bucket (24 bits, see expireSlot)
    uint lruSecs; // last access, in lruClock units
    ulong expireAtMs; // 0 = no expiry; absolute epoch ms otherwise
    union
    {
        StrVal str;
        DList* list_;
        SmallHash* hash_;
        SmallSet* set_;
        SmallZSet* zset_;
        Stream* stream_;
        VectorSet vset; // one pointer: the union does not grow
        JNode* jdoc; // RedisJSON: the document's root
        SugDict* sug; // FT.SUG*: the dictionary
    }

    /// This key's index in its deadline bucket, for an O(1) removal. 24 bits: a
    /// bucket holds the keys expiring at one same millisecond, and past 16M of
    /// them the index saturates at EXP_SLOT_SCAN (the removal then scans).
    enum uint EXP_SLOT_SCAN = 0xFF_FFFF;

    @property uint expireSlot() const @nogc nothrow
    {
        return expSlot_[0] | (expSlot_[1] << 8) | (expSlot_[2] << 16);
    }

    @property void expireSlot(size_t v) @nogc nothrow
    {
        immutable uint x = v < EXP_SLOT_SCAN ? cast(uint) v : EXP_SLOT_SCAN;
        expSlot_[0] = cast(ubyte) x;
        expSlot_[1] = cast(ubyte)(x >> 8);
        expSlot_[2] = cast(ubyte)(x >> 16);
    }

    /// Hint the CPU to fetch this container's box (a batch loop issues it
    /// for the objects ahead, so their second cache line overlaps).
    void prefetchBox() const @nogc nothrow @trusted
    {
        version (LDC)
        {
            import ldc.intrinsics : llvm_prefetch;

            if (type >= ObjType.list && type <= ObjType.stream && list_ !is null)
                llvm_prefetch(cast(void*) list_, 0, 3, 1);
        }
    }

    mixin Boxed!(DList, "list");
    mixin Boxed!(SmallHash, "hash");
    mixin Boxed!(SmallSet, "set");
    mixin Boxed!(SmallZSet, "zset");
    mixin Boxed!(Stream, "stream");

    void free() @nogc nothrow
    {
        final switch (type)
        {
        case ObjType.str:
            str.free();
            break;
        case ObjType.list:
            if (list_ !is null)
            {
                list_.free();
                boxFree(list_);
            }
            break;
        case ObjType.hash:
            if (hash_ !is null)
            {
                hash_.free();
                boxFree(hash_);
            }
            break;
        case ObjType.set:
            if (set_ !is null)
            {
                set_.free();
                boxFree(set_);
            }
            break;
        case ObjType.zset:
            if (zset_ !is null)
            {
                zset_.free();
                boxFree(zset_);
            }
            break;
        case ObjType.stream:
            if (stream_ !is null)
            {
                stream_.free();
                boxFree(stream_);
            }
            break;
        case ObjType.vectorset:
            vset.free();
            break;
        case ObjType.json:
            jfree(jdoc);
            jdoc = null;
            break;
        case ObjType.sug:
            if (sug !is null)
            {
                import core.stdc.stdlib : cfree = free;

                sug.free();
                cfree(sug);
                sug = null;
            }
            break;
        }
    }

    static RObj ofStr(scope const(char)[] v) @nogc nothrow
    {
        RObj o;
        o.type = ObjType.str;
        o.lruSecs = gFreshStamp;
        o.str = StrVal.of(v);
        return o;
    }

    static RObj ofInt(long v) @nogc nothrow
    {
        RObj o;
        o.type = ObjType.str;
        o.lruSecs = gFreshStamp;
        o.str = StrVal.ofInt(v);
        return o;
    }

    /// Empty object of any type (a container gets its zero-filled box: a valid
    /// empty container).
    static RObj empty(ObjType t) @nogc nothrow
    {
        RObj o;
        o.type = t;
        o.lruSecs = gFreshStamp;
        switch (t)
        {
        case ObjType.list:
            o.list_ = boxNew!DList();
            break;
        case ObjType.hash:
            o.hash_ = boxNew!SmallHash();
            break;
        case ObjType.set:
            o.set_ = boxNew!SmallSet();
            break;
        case ObjType.zset:
            o.zset_ = boxNew!SmallZSet();
            break;
        case ObjType.stream:
            o.stream_ = boxNew!Stream();
            break;
        default:
            break;
        }
        return o;
    }

    /// Logically expired right now (deadline set and reached). Read-only — the
    /// caller decides whether to drop it.
    bool expired() const @nogc nothrow
    {
        return expireAtMs != 0 && detNow() >= expireAtMs;
    }

    /// Element count of container types (0 for strings).
    size_t containerLen() const @nogc nothrow
    {
        final switch (type)
        {
        case ObjType.str:
            return 0;
        case ObjType.list:
            return list.length;
        case ObjType.hash:
            return hash.length;
        case ObjType.set:
            return set.length;
        case ObjType.zset:
            return zset.length;
        case ObjType.stream:
            return stream.length;
        case ObjType.vectorset:
            return vset.length;
        case ObjType.json:
            return 0;
        case ObjType.sug:
            return sug is null ? 0 : sug.n;
        }
    }

    /// Off-loop free (lazyfree) HEURISTIC: offload pays ONLY for a value whose
    /// teardown is a DEPENDENT-POINTER CHASE — list next-ptr, zset skiplist
    /// forward-ptr — a serial scattered traversal the free-thread absorbs off the
    /// loop. Hash / set / stream traverse a CONTIGUOUS index (slots / entry array);
    /// their scattered cost is in the per-leaf deallocate, which can't leave the
    /// single-writer loop, so offloading them LOSES (bench/lazyfree_bench.d: CHAIN
    /// ~7.4x vs INDEX ~0.9x). Those free inline. The size gate (caller) then ensures
    /// the chase is long enough to beat the thread-handoff fixed cost.
    bool lazyFreeable() const @nogc nothrow
    {
        // a vector set is per-node blocks (names, HNSW link lists): a chase too
        return type == ObjType.list || type == ObjType.zset || type == ObjType.vectorset;
    }

    /// Record every backing block of this value via `add`, freeing NOTHING (mirrors
    /// each type's free() exactly — a miss leaks, a double-add double-frees). Only
    /// lazyFreeable() types are handled; the caller MUST gate on lazyFreeable().
    void gatherBlocks(scope void delegate(void*, size_t) @nogc nothrow add) @nogc nothrow
    {
        switch (type)
        {
        case ObjType.list:
            if (list_ !is null)
            {
                list_.gatherBlocks(add);
                add(list_, DList.sizeof); // the box
            }
            break;
        case ObjType.zset:
            if (zset_ !is null)
            {
                zset_.gatherBlocks(add); // skiplist nodes (the chase) + scores dict
                add(zset_, SmallZSet.sizeof); // the box
            }
            break;
        case ObjType.vectorset:
            vset.gatherBlocks(add); // node names / attrs / link blocks + rows
            break;
        default:
            break; // not offloaded; gated out in the caller (lazyFreeable())
        }
    }

    /// Deep copy for COPY: fresh allocations for every element; keeps TTL.
    RObj deepDup() const @nogc nothrow
    {
        RObj c = RObj.empty(type);
        c.expireAtMs = expireAtMs;
        final switch (type)
        {
        case ObjType.str:
            c.str = str.dup();
            break;
        case ObjType.list:
            foreach (v; list)
                c.list.pushBack(v);
            break;
        case ObjType.hash:
            foreach (i; 0 .. hash.capacity)
            {
                if (!hash.slotLive(i))
                    continue;
                auto f = hash.keyAt(i);
                c.hash.set(f, hash.valAt(i).dup());
                immutable ttl = hash.getFieldTTL(f); // set() cleared it; restore (getFieldTTL is const)
                if (ttl != 0)
                    c.hash.setFieldTTL(f, ttl);
            }
            break;
        case ObjType.set:
            foreach (i; 0 .. set.capacity)
            {
                if (set.slotLive(i))
                    c.set.set(set.keyAt(i), Unit());
            }
            break;
        case ObjType.zset:
            zset.walkRange(0, zset.length, false, (m, s) {
                c.zset.add(s, m);
                return 0;
            });
            break;
        case ObjType.stream:
            c.stream = stream.dup(); // deep copy: entries + metadata + groups/PEL
            break;
        case ObjType.vectorset:
            c.vset = vset.dup(); // fresh nodes / rows / names / attributes
            break;
        case ObjType.json:
            c.jdoc = jdoc is null ? null : jcopy(jdoc);
            break;
        case ObjType.sug:
            c.sug = sug is null ? null : sug.dup();
            break;
        }
        return c;
    }

    const(char)[] typeName() const @nogc nothrow
    {
        final switch (type)
        {
        case ObjType.str:
            return "string";
        case ObjType.list:
            return "list";
        case ObjType.hash:
            return "hash";
        case ObjType.set:
            return "set";
        case ObjType.zset:
            return "zset";
        case ObjType.stream:
            return "stream";
        case ObjType.vectorset:
            return "vectorset";
        case ObjType.json:
            return "ReJSON-RL";
        case ObjType.sug:
            return "trietype0";
        }
    }
}

static assert(RObj.sizeof == 32);

public struct Keyspace
{
    // The keyspace's key->value table routes through KeyspaceAllocator (the
    // swappable region/freelist composition), not the default Mallocator, so the
    // data plane's backing is a build-time choice. (Dict = HashMap; we spell the
    // allocator here rather than change the global Dict alias, which also serves
    // non-keyspace maps — the conn registry, scripts.)
    HashMap!(RObj, KeyspaceAllocator) d;

    /// This keyspace's logical database index — its SLOT identity in `gDbs`, set
    /// once at startup. It is the transparent way to get the db number (e.g. for a
    /// `__keyspace@<db>__` channel) without recovering it by pointer arithmetic
    /// (`&ks - &gDbs[0]`). SWAPDB swaps slot *contents*, not identities, so it
    /// restores `db` afterwards. A standalone Keyspace (unit tests) keeps db 0.
    int db;

    /// The "drop-soon" index for active expiration: absolute deadline (ms) ->
    /// the keys that expire at exactly that instant. Ordered by deadline, so a
    /// sweep visits only the buckets that have come due (`bisect_right(now)` =
    /// `foreachRange(0, now)`), never the whole keyspace. It owns its own copies
    /// of the key strings. Purely local reclamation: the deadline is already
    /// replicated as an absolute PEXPIREAT, so every node/replay expires
    /// deterministically off its own copy — no DEL is propagated.
    private alias ExpBucket = Vector!(const(char)[], KeyspaceAllocator);
    private Map!(ulong, ExpBucket, KeyspaceAllocator) expires;

    // Bucket entries OWN their key bytes (dup'd on arm, freed on every removal
    // path). They used to borrow the Dict's stored-key slices, but with SSO the
    // table keeps short keys INLINE in the slot — there is no stable heap slice
    // to borrow (a rehash moves the bytes). Owning also fixes the FLUSHDB hole:
    // clear() used to free the Dict keys while the index kept borrowed slices.
    private static const(char)[] dupKeyBytes(scope const(char)[] k) @nogc nothrow @trusted
    {
        if (k.length == 0)
            return "";
        auto b = KeyspaceAllocator.instance.allocate(k.length);
        assert(b.ptr !is null, "out of memory");
        import dreads.mem : copyTo;

        copyTo((cast(char*) b.ptr)[0 .. k.length], k);
        return cast(const(char)[]) b;
    }

    private static void freeKeyBytes(scope const(char)[] s) @nogc nothrow @trusted
    {
        if (s.length)
            KeyspaceAllocator.instance.deallocate(cast(void[])(cast(char[]) s));
    }

    /// The secondary "sub-expiry" index: container-INTERNAL TTLs (hash fields
    /// today, zset members later). Distinct from `expires`, which keys a whole
    /// key. An entry is tagged by TYPE and names the container by key, registered
    /// at its *nearest* internal deadline; firing it hands the container back to
    /// itself to reap its own expired members (one entry per container, not per
    /// field — the per-field deadlines live inside the container). This keeps the
    /// hot common case (plain key TTL) on the fast `expires` path untouched.
    private struct SubEnt
    {
        ObjType type;
        const(char)[] key; // bucket-owned copy (dupKeyBytes; freed on removal)
    }

    private alias SubBucket = Vector!(SubEnt, KeyspaceAllocator);
    private Map!(ulong, SubBucket, KeyspaceAllocator) subExpires;

    /// key -> its live sub-expiry registration (the bucket deadline and its slot
    /// there). Only containers with internal TTLs have one, so it sits beside the
    /// table, not in every RObj.
    private static struct SubReg
    {
        ulong at;
        uint slot;
    }

    private HashMap!(SubReg, KeyspaceAllocator) subReg;

    @disable this(this);

    ~this() @nogc nothrow
    {
        freeExpiresIndex();
    }

    @property size_t length() const @nogc nothrow
    {
        return d.length;
    }

    /// Record that `k` expires at absolute `at` (ms); no-op for at == 0. Stashes
    /// the key's slot in its bucket on the object, so removing it from the bucket
    /// is O(1) (disarm is then just the O(log n) tree lookup, not O(bucket)).
    void armExpire(scope const(char)[] k, ulong at) @nogc nothrow
    {
        if (at != 0)
        {
            timed = 2;
            withTime++;
        }
        indexExpire(k, at);
    }

    private void indexExpire(scope const(char)[] k, ulong at) @nogc nothrow
    {
        if (!gActiveExpire || at == 0)
            return;
        auto o = d.get(k);
        if (o is null)
            return; // not in the keyspace, nothing to expire
        auto sk = dupKeyBytes(k); // bucket-owned copy (see dupKeyBytes)
        auto bucket = expires.emplace(at); // one descent, bucket built in place
        o.expireSlot = bucket.length; // its position, for O(1) removal
        bucket.put(sk);
    }

    /// Remove `k`'s entry from its deadline bucket. O(log n) to find the bucket
    /// (the RB-tree lookup), then O(1) to remove within it: swap the tail into the
    /// key's stored slot (fixing up the moved key's slot) and pop — no O(bucket)
    /// scan. Drops the bucket node when it empties. No-op if the entry isn't there
    /// (e.g. armed while active expiry was off, then toggled on) — byte-compare guards it.
    void disarmExpire(scope const(char)[] k, ulong at) @nogc nothrow
    {
        withTime -= at != 0;
        unindexExpire(k, at);
    }

    private void unindexExpire(scope const(char)[] k, ulong at) @nogc nothrow
    {
        if (!gActiveExpire || at == 0)
            return;
        auto o = d.get(k);
        if (o is null)
            return; // key already gone; a stale bucket entry self-heals in the sweep
        auto bucket = expires.get(at);
        if (bucket is null)
            return;
        size_t slot = o.expireSlot;
        if (slot == RObj.EXP_SLOT_SCAN) // saturated index: find the entry
        {
            slot = bucket.length;
            foreach (i; RObj.EXP_SLOT_SCAN .. bucket.length)
                if ((*bucket)[i] == k)
                {
                    slot = i;
                    break;
                }
        }
        if (slot >= bucket.length || (*bucket)[slot] != k)
            return; // not actually indexed here
        auto victim = (*bucket)[slot]; // bucket-owned bytes of the entry leaving
        immutable last = bucket.length - 1;
        if (slot != last)
        {
            auto moved = (*bucket)[last];
            (*bucket)[slot] = moved;
            if (auto mo = d.get(moved)) // the relocated key learns its new slot
                mo.expireSlot = slot;
        }
        bucket.popBack();
        freeKeyBytes(victim);
        if (bucket.length == 0)
            expires.remove(at); // the empty Vector's array is freed by its dtor
    }

    /// Move `k` from deadline `oldAt` to `newAt` in the index (0 = none). Used
    /// on re-EXPIRE / PERSIST so the map never keeps a stale deadline for a key.
    void retimeExpire(scope const(char)[] k, ulong oldAt, ulong newAt) @nogc nothrow
    {
        if (newAt != 0)
            timed = 2;
        withTime += (newAt != 0) - (oldAt != 0);
        if (!gActiveExpire || oldAt == newAt)
            return;
        unindexExpire(k, oldAt);
        indexExpire(k, newAt);
    }

    /// 2: something here got a deadline since the walk began, or the walk met one;
    /// 1: a whole walk to go, to be sure that there is none; 0: none.
    private ubyte timed;
    private bool fieldTimes; // a hash here had fields with a deadline
    /// Keys here that have a deadline (INFO). Who takes out, replaces or gives one says so.
    size_t withTime;

    /// Hashes here with fields that have a deadline.
    size_t withFieldTime() @nogc nothrow
    {
        size_t n;
        if (fieldTimes)
            foreach (_, ref v; this)
                n += v.type == ObjType.hash && v.hash.hasFieldTTL;
        fieldTimes = n != 0;
        return n;
    }

    /// What is under `k` is about to be replaced as a whole.
    private void leaves(scope const(char)[] k) @nogc nothrow
    {
        if (withTime)
            if (auto old = d.get(k))
                disarmExpire(k, old.expireAtMs);
    }
    private size_t sweepAt; // the slot the walk is at

    /// Goes on with the walk through the table until `until`, its end, or `most` keys
    /// gone, and takes out what has run out as a read of it would. Whether there is likely
    /// much more: one in ten of those with a deadline was past it.
    bool sweepExpired(MonoTime until, size_t most) @nogc nothrow @trusted
    {
        version (PartWatch)
            partTouched(&this, null);
        enum STEP = 256; // slots between two looks at the clock

        if (timed == 0 || gImportMode)
            return false;
        immutable now = detNow();
        size_t gone, met;
        for (;;)
        {
            foreach (_; 0 .. STEP)
            {
                if (sweepAt >= d.capacity)
                {
                    sweepAt = 0;
                    timed--;
                    return gone * 10 > met;
                }
                immutable i = sweepAt++;
                if (!d.slotLive(i))
                    continue;
                auto o = d.valAt(i);
                immutable inside = o.type == ObjType.hash && o.hash.hasFieldTTL;
                if (o.expireAtMs == 0 && !inside)
                    continue;
                timed = 2;
                met++;
                if (o.expireAtMs != 0 ? o.expireAtMs > now && !inside : false)
                    continue;
                // (a read, which takes the key or the fields out, must not be given bytes of the slot)
                import dreads.mem : ByteBuffer;

                static ByteBuffer k; // TLS
                k.clear();
                k.append(d.keyAt(i));
                if (lookup(cast(const(char)[]) k.data, false) is null)
                    gone++;
            }
            if (gone >= most || MonoTime.currTime >= until)
                return gone * 10 > met;
        }
    }

    /// Active expiration: drop every key whose deadline has passed. Returns how
    /// many were dropped. A bucket entry only fires when the key's *live*
    /// deadline still equals it — so any residual entry (an overwrite/DEL that
    /// bypassed disarm) self-heals here instead of resurrecting a key.
    /// Max keys reaped per cycle. Bounds the loop-blocking cost so a big backlog
    /// (e.g. an import-mode window closing on a million past-deadline keys) drains
    /// over several 200ms ticks instead of stalling the event loop in one pass —
    /// lazy expiry still hides the not-yet-reaped ones on access. Redis budgets the
    /// same way (a per-cycle sample cap). The tree op is already O(1)-amortised;
    /// the irreducible cost is the per-key d.del + "expired" notify, so we cap that.
    enum size_t ACTIVE_EXPIRE_BUDGET = 20_000;

    size_t activeExpireCycle() @nogc nothrow
    {
        if (!gActiveExpire || gImportMode || expires.empty)
            return 0; // import mode pauses active expiry (bulk-load window)
        immutable now = detNow();
        size_t dropped = 0;
        // removeRight is a consuming range: it drains every deadline <= now in one
        // pass, yielding each bucket live just before its node is dropped. The
        // budget check sits at the top of each bucket, so a bucket is never left
        // half-drained — processed buckets are gone, the rest wait for the next tick.
        foreach (e; expires.removeRight(now))
        {
            if (dropped >= ACTIVE_EXPIRE_BUDGET)
                break;
            foreach (j; 0 .. e.value.length)
            {
                auto key = e.value[j];
                auto obj = d.get(key);
                if (obj !is null && obj.expireAtMs == e.key) // still the live TTL
                {
                    // Master-authoritative: standalone reaps locally; a raft
                    // leader proposes a DEL (the hook) and lets the commit remove
                    // it on every node. (This cycle only runs on the leader/
                    // standalone — the server gates the call — so a follower never
                    // self-expires.) `dropped` counts it either way: the work
                    // (delete or propose) is done and the index entry consumed.
                    immutable reapNow = gExpireReapHook is null ? true
                        : gExpireReapHook(key, cast(ubyte) db);
                    if (reapNow)
                    {
                        notifyKeyspaceEvent(NClass.expired, "expired", key); // copies before d.del frees it
                        if (gTrackInvalidateHook !is null)
                            gTrackInvalidateHook(key); // invalidate client-side caches
                        d.del(key);
                        withTime--;
                        gExpiredKeys++;
                    }
                    dropped++;
                }
                freeKeyBytes(key); // bucket-owned copy, consumed with the bucket
            }
        }
        return dropped;
    }

    // ----- secondary index: container-internal (hash-field) active expiry -----

    /// Register container `k` (of type `t`) at its nearest internal deadline `at`.
    /// One entry per container; the object remembers its bucket slot for O(1)
    /// removal (mirrors `armExpire`). No-op when active expiry is off.
    void armSubExpire(scope const(char)[] k, ObjType t, ulong at) @nogc nothrow
    {
        if (at != 0)
        {
            timed = 2;
            fieldTimes = true;
        }
        if (!gActiveExpire || at == 0)
            return;
        auto o = d.get(k);
        if (o is null)
            return;
        auto sk = dupKeyBytes(k); // bucket-owned copy (see dupKeyBytes)
        auto bucket = subExpires.emplace(at); // bucket built in place
        subReg.set(k, SubReg(at, cast(uint) bucket.length));
        bucket.put(SubEnt(t, sk));
    }

    /// Remove `k`'s entry from the sub-expiry index (uses its remembered deadline
    /// and slot; O(log n) tree lookup + O(1) swap-pop). No-op if not indexed.
    void disarmSubExpire(scope const(char)[] k) @nogc nothrow
    {
        if (!gActiveExpire || subReg.length == 0)
            return;
        auto r = subReg.get(k);
        if (r is null)
            return;
        immutable at = r.at, slot = r.slot;
        subReg.del(k);
        auto bucket = subExpires.get(at);
        if (bucket is null)
            return;
        if (slot >= bucket.length || (*bucket)[slot].key != k)
            return;
        auto victim = (*bucket)[slot].key; // bucket-owned bytes of the entry leaving
        immutable last = bucket.length - 1;
        if (slot != last)
        {
            auto moved = (*bucket)[last];
            (*bucket)[slot] = moved;
            if (auto mr = subReg.get(moved.key)) // relocated container learns its new slot
                if (mr.at == at) // (an entry left behind is not the one it goes by)
                    mr.slot = slot;
        }
        bucket.popBack();
        freeKeyBytes(victim);
        if (bucket.length == 0)
            subExpires.remove(at);
    }

    /// Re-register `k` at a new nearest internal deadline `newAt` (0 = none left).
    /// Used after a HEXPIRE/HPERSIST changes a hash's minimum field deadline.
    void retimeSubExpire(scope const(char)[] k, ObjType t, ulong newAt) @nogc nothrow
    {
        if (newAt != 0)
        {
            timed = 2;
            fieldTimes = true;
        }
        if (!gActiveExpire)
            return;
        if (d.get(k) is null)
            return;
        auto r = subReg.get(k);
        if ((r is null ? 0 : r.at) == newAt)
            return;
        disarmSubExpire(k);
        armSubExpire(k, t, newAt);
    }

    /// Active sub-expiry: for every container whose nearest internal deadline has
    /// passed, hand it back to itself to reap its own expired members, then
    /// re-register at its new nearest deadline (or drop the key if it emptied).
    /// Same self-heal rule as `activeExpireCycle`: a bucket entry only fires when
    /// the container's *live* registration still equals it.
    size_t activeSubExpireCycle() @nogc nothrow
    {
        if (!gActiveExpire || gImportMode || subExpires.empty)
            return 0; // import mode pauses active expiry
        immutable now = detNow();
        size_t reaped = 0;
        foreach (e; subExpires.removeRight(now))
        {
            foreach (j; 0 .. e.value.length)
            {
                auto ent = e.value[j];
                auto r = subReg.get(ent.key);
                if (r is null || r.at != e.key)
                    continue; // stale/relocated entry self-heals
                subReg.del(ent.key); // this registration is now consumed
                auto o = d.get(ent.key);
                // (what replaces a value, SET or SUNIONSTORE, does not look in here: the name may be of another
                // value by now, and of another type)
                if (o is null || o.type != ent.type)
                    continue;
                final switch (ent.type)
                {
                case ObjType.hash:
                    immutable n = fieldsGo(ent.key, o.hash, now);
                    if (n > 0)
                    {
                        reaped += n;
                        gExpiredFields += n;
                        notifyKeyspaceEvent(NClass.hash, "hexpired", ent.key);
                        if (gTrackInvalidateHook !is null)
                            gTrackInvalidateHook(ent.key); // the key changed: WATCH, client-side caches
                    }
                    if (n == 0 && o.hash.anyDue(now)) // hidden: the log takes them out
                    {
                        armSubExpire(ent.key, ObjType.hash, o.hash.nextSeenDue);
                        break;
                    }
                    if (o.hash.length == 0)
                    {
                        disarmExpire(ent.key, o.expireAtMs);
                        d.del(ent.key);
                        notifyKeyspaceEvent(NClass.generic, "del", ent.key);
                    }
                    else if (immutable nextAt = o.hash.minFieldTTL()) // re-register at the new nearest
                        armSubExpire(ent.key, ObjType.hash, nextAt);
                    break;
                case ObjType.str:
                case ObjType.list:
                case ObjType.set:
                case ObjType.zset:
                case ObjType.stream:
                case ObjType.vectorset:
                case ObjType.json:
                case ObjType.sug:
                    break; // only hashes carry internal TTLs today
                }
            }
            foreach (j; 0 .. e.value.length)
                freeKeyBytes(e.value[j].key); // bucket-owned copies, consumed with the bucket
        }
        return reaped;
    }

    /// Takes out the fields that have run out, and says how many. In a raft group it is for the log to say that
    /// they go: a read before that only hides them (see SmallHash.hide), and what it hid is 0 here.
    private size_t fieldsGo(scope const(char)[] key, ref SmallHash h, ulong now) @nogc nothrow
    {
        if (!h.anyDue(now))
        {
            h.show(); // (an entry of the log has its own clock, maybe one before that of the last read)
            return 0;
        }
        if (gFieldsGoHook !is null && !gFieldsGoHook(key, h, now, cast(ubyte) db))
        {
            h.hide(now);
            return 0;
        }
        return h.reapExpired(now);
    }

    /// After a log was read: all that has run out by now goes, as if it had been read.
    void dropOverdue() @nogc nothrow
    {
        if (timed == 0)
            return;
        sweepAt = 0;
        cast(void) sweepExpired(MonoTime.max, size_t.max);
    }

    private void freeExpiresIndex() @nogc nothrow
    {
        // bucket entries own their key bytes — release them before the trees
        cast(void) expires.opApply((ref ulong at, ref ExpBucket b) @nogc nothrow {
            foreach (j; 0 .. b.length)
                freeKeyBytes(b[j]);
            return 0;
        });
        cast(void) subExpires.opApply((ref ulong at, ref SubBucket b) @nogc nothrow {
            foreach (j; 0 .. b.length)
                freeKeyBytes(b[j].key);
            return 0;
        });
        expires.clear();
        subExpires.clear();
        subReg.clear();
    }

    /// Live object or null — lazily drops the key when its TTL has passed.
    // touch=false skips the LRU/LFU bump — OBJECT ENCODING/FREQ/IDLETIME must not
    // count as an access (Redis's LOOKUP_NOTOUCH).
    @hotText
    RObj* lookup(scope const(char)[] k, bool touch = true) @nogc nothrow
    {
        version (KeyWatch)
            keyTouched(k, false);
        version (PartWatch)
            partTouched(&this, k);
        auto o = d.get(k);
        if (o is null)
            return null;
        if (o.expired() && !tLogLoads)
        {
            if (!gImportMode)
            {
                // A CLIENT PAUSE holds the expiry DEL (a replicated write): the key
                // reads as logically expired (null) but is NOT deleted/counted until
                // the window lifts and a later access reaps it. gPauseUntilMs is
                // runtime-only (never logged), so raft replay is unaffected.
                if (gPauseUntilMs != 0 && detNow() < gPauseUntilMs)
                    return null;
                // Master-authoritative: only the master produces the DELETE side
                // effect. On a raft follower — or on a leader's live read — the
                // key reads as nil now but its physical removal waits for the
                // committed DEL, so no node forks the truth about its life.
                immutable reapNow = gExpireReapHook is null ? true
                    : gExpireReapHook(k, cast(ubyte) db);
                if (reapNow)
                {
                    // (told before it goes: SCAN and the eviction ask with the key's own bytes)
                    notifyKeyspaceEvent(NClass.expired, "expired", k);
                    if (gTrackInvalidateHook !is null)
                        gTrackInvalidateHook(k); // invalidate client-side caches
                    disarmExpire(k, o.expireAtMs);
                    disarmSubExpire(k);
                    d.del(k);
                    gExpiredKeys++;
                }
                return null;
            }
            // Import window: the expired key is physically KEPT (bulk-load
            // consistency), but only a client in `CLIENT IMPORT-SOURCE ON` may
            // VISIT it — a normal client still sees it as gone (nil / ttl -2).
            if (!gImportSourceActive)
                return null;
        }
        // Lazy field expiry: reap any expired hash fields before the key is used
        // (the per-field analog of the key-level check above). The absolute field
        // deadlines are replicated via HPEXPIREAT; in a raft group the fields go with an entry
        // of the log, and are hidden before; without raft the log is told, by an HDEL.
        if (o.type == ObjType.hash && o.hash.hasFieldTTL && !gImportMode && !tLogTellsFields)
        {
            immutable reaped = fieldsGo(k, o.hash, detNow());
            if (reaped > 0)
            {
                gExpiredFields += reaped;
                notifyKeyspaceEvent(NClass.hash, "hexpired", k);
                if (gTrackInvalidateHook !is null)
                    gTrackInvalidateHook(k); // the key changed: WATCH, client-side caches
                if (o.hash.length == 0)
                {
                    notifyKeyspaceEvent(NClass.generic, "del", k); // (before it goes, as above)
                    disarmExpire(k, o.expireAtMs);
                    disarmSubExpire(k);
                    d.del(k);
                    return null;
                }
            }
            else if (o.hash.length == 0)
                return null; // (all hidden)
        }
        if (touch)
        {
            immutable at = lruClock;
            o.lruSecs = at != 0 ? at : lfuTouched(o.lruSecs);
        }
        return o;
    }

    /// lookup and lookupTyped for a command that only reads: counted for INFO.
    pragma(inline, true) RObj* look(scope const(char)[] k, bool touch = true) @nogc nothrow
    {
        auto o = lookup(k, touch);
        if (o is null)
            gKeysMissed++;
        else
            gKeysFound++;
        return o;
    }

    /// `exists`, counted: 1 or 0.
    uint seen(scope const(char)[] k) @nogc nothrow
    {
        immutable there = exists(k);
        gKeysFound += there;
        gKeysMissed += !there;
        return there;
    }

    /// ditto
    pragma(inline, true) RObj* lookTyped(scope const(char)[] k, ObjType t, out bool wrong) @nogc nothrow
    {
        auto o = look(k);
        if (o !is null && o.type != t)
        {
            wrong = true;
            return null;
        }
        return o;
    }

    /// Typed lookup: null when missing; wrong=true when another type holds k.
    RObj* lookupTyped(scope const(char)[] k, ObjType t, out bool wrong) @nogc nothrow
    {
        auto o = lookup(k);
        if (o is null)
            return null;
        if (o.type != t)
        {
            wrong = true;
            return null;
        }
        return o;
    }

    /// Fire the `new` keyevent for a key that just came into existence (Redis's
    /// dbAdd hook). `d.set` returns true only on a genuine insert, so this is free
    /// on overwrites and — since the class bit is off by default — on the hot path.
    private void dbAdd(scope const(char)[] k) @nogc nothrow
    {
        notifyKeyspaceEvent(NClass.newkey, "new", k);
    }

    /// Existing typed object, or a fresh empty one bound to k.
    RObj* getOrCreate(scope const(char)[] k, ObjType t, out bool wrong) @nogc nothrow
    {
        auto o = lookup(k);
        if (o !is null)
        {
            if (o.type != t)
            {
                wrong = true;
                return null;
            }
            return o;
        }
        return create(k, t);
    }

    // getOrCreate's miss path, out of line: RObj.empty's boxing switch inlined
    // into the hit path shifted its code (A/B: HSET/LPUSH +2..+4 instr/op)
    pragma(inline, false) private RObj* create(scope const(char)[] k, ObjType t) @nogc nothrow
    {
        version (KeyWatch)
            keyTouched(k, true);
        version (PartWatch)
            partTouched(&this, k);
        if (d.set(k, RObj.empty(t)))
            dbAdd(k);
        return d.get(k);
    }

    /// `v` under `k`, whatever was there; `v` is the keyspace's from here on.
    void put(scope const(char)[] k, ref RObj v) @nogc nothrow
    {
        version (KeyWatch)
            keyTouched(k, true);
        version (PartWatch)
            partTouched(&this, k);
        leaves(k);
        immutable fieldAt = v.type == ObjType.hash && v.hash.hasFieldTTL ? v.hash.minFieldTTL : 0;
        if (d.set(k, v))
            dbAdd(k);
        if (fieldAt != 0)
            retimeSubExpire(k, ObjType.hash, fieldAt);
    }

    /// SET semantics: overwrites whatever type currently holds k.
    void setStr(scope const(char)[] k, scope const(char)[] v) @nogc nothrow
    {
        version (KeyWatch)
            keyTouched(k, true);
        version (PartWatch)
            partTouched(&this, k);
        auto o = RObj.ofStr(v);
        if (lruClock == 0) // (LFU: how often the key is used is not of the value)
            if (auto old = d.get(k))
                o.lruSecs = old.lruSecs;
        leaves(k);
        if (d.set(k, o))
            dbAdd(k);
    }

    /// SET's store with ONE hash+probe (hashtable campaign): insert-or-overwrite
    /// and hand back the stored slot — the old path was set() + a fresh lookup()
    /// (a third full hash of the same key just to write expireAtMs). `oldTtl`
    /// reports the overwritten value's expire (0 when new/none) so the caller
    /// can retime the expiry index without having looked the key up itself.
    @hotText
    ///
    /// `seen`: the caller has just looked the key up. If not, a key that may have run
    /// out (or have fields that did) is looked up here first, for what that does to it.
    RObj* setStrGet(bool seen = true)(scope const(char)[] k, scope const(char)[] v,
            out ulong oldTtl, out bool isNew) @nogc nothrow @trusted
    {
        version (KeyWatch)
            keyTouched(k, true);
        version (PartWatch)
            partTouched(&this, k);
        import core.lifetime : moveEmplace;

        bool existed;
        auto p = d.upsert(k, existed);
        static if (!seen)
            if (existed && (p.expireAtMs != 0 || p.type != ObjType.str))
            {
                lookup(k);
                return setStrGet!true(k, v, oldTtl, isNew);
            }
        uint stamp = gFreshStamp;
        if (existed)
        {
            if (lruClock == 0)
                stamp = seen ? p.lruSecs : lfuTouched(p.lruSecs);
            oldTtl = p.expireAtMs;
            if (p.type == ObjType.str && p.str.overwriteSameLen(v))
            {
                // same-length string over string: the bytes were rewritten in
                // the block the slot already owns; the slot itself is rebuilt
                // as a fresh object around it (expiry and the rest reset, as
                // the free + construct below would leave them)
                RObj kept;
                kept.type = ObjType.str;
                kept.lruSecs = stamp;
                kept.str = p.str;
                moveEmplace(kept, *p);
                isNew = false;
                return p;
            }
            p.free(); // dispose the overwritten value (same as HashMap.set does)
        }
        else
            dbAdd(k);
        auto nv = RObj.ofStr(v);
        nv.lruSecs = stamp;
        moveEmplace(nv, *p);
        isNew = !existed;
        return p;
    }

    /// SET of an int-encoded value (INCR on a missing key).
    void setInt(scope const(char)[] k, long v) @nogc nothrow
    {
        version (KeyWatch)
            keyTouched(k, true);
        version (PartWatch)
            partTouched(&this, k);
        if (d.set(k, RObj.ofInt(v)))
            dbAdd(k);
    }

    bool del(scope const(char)[] k) @nogc nothrow
    {
        version (KeyWatch)
            keyTouched(k, true);
        version (PartWatch)
            partTouched(&this, k);
        // an already-expired key must read as missing, not as deleted-now
        auto o = lookup(k);
        if (o is null)
            return false;
        disarmExpire(k, o.expireAtMs); // drop its pending drop-soon entry
        disarmSubExpire(k); // and any sub-expiry (hash field) registration
        return d.del(k);
    }

    /// Delete `k`, freeing a big SCATTERED value OFF the event loop (UNLINK) when
    /// lazyfree is enabled and the value is large + offloadable; otherwise a plain
    /// synchronous del. The value is moved out of the table into a stable
    /// Mallocator wrapper (so it survives the table slot's reuse), then handed to
    /// the free-thread which chases + gathers its blocks for the loop to deallocate.
    bool unlink(scope const(char)[] k) @nogc nothrow
    {
        version (KeyWatch)
            keyTouched(k, true);
        version (PartWatch)
            partTouched(&this, k);
        auto o = lookup(k);
        if (o is null)
            return false;
        disarmExpire(k, o.expireAtMs);
        disarmSubExpire(k);
        if (gLazyFree !is null && o.lazyFreeable() && o.containerLen() >= LAZYFREE_MIN_ELEMS)
        {
            // move the value into a stable heap home, remove the table entry WITHOUT
            // freeing it (steal), then offload the teardown. enqueue() falls back to
            // an inline free (on the loop) if its ring is momentarily full.
            auto w = cast(RObj*) Mallocator.instance.allocate(RObj.sizeof).ptr;
            d.steal(k, *w);
            gLazyFree.enqueue(&gatherRObjLazy, w);
            return true;
        }
        return d.del(k);
    }

    bool exists(scope const(char)[] k) @nogc nothrow
    {
        return lookup(k) !is null;
    }

    /// Moves the object (with its TTL) to a new name, overwriting any
    /// destination. False when the source is missing.
    bool rename(scope const(char)[] from, scope const(char)[] to) @nogc nothrow
    {
        auto src = lookup(from); // also drops it if expired
        if (src is null)
            return false;
        if (from == to)
            return true;
        immutable ttl = src.expireAtMs;
        // a hash's field-TTL registration must move with it (its bucket entry
        // points at `from`'s key bytes, which d.steal frees)
        immutable bool subHash = src.type == ObjType.hash && src.hash.hasFieldTTL;
        immutable subAt = subHash ? src.hash.minFieldTTL() : 0;
        disarmExpire(from, ttl);
        disarmSubExpire(from);
        if (auto dst = lookup(to)) // overwriting a live destination drops its TTL entries
        {
            disarmExpire(to, dst.expireAtMs);
            disarmSubExpire(to);
        }
        RObj obj;
        d.steal(from, obj);
        d.set(to, obj);
        armExpire(to, ttl);
        if (subAt != 0)
            armSubExpire(to, ObjType.hash, subAt);
        return true;
    }

    /// Containers left empty by removals disappear, like in Redis.
    /// Streams are the exception: an empty stream keeps existing (lastId lives on).
    void delIfEmpty(scope const(char)[] k, const(RObj)* o) @nogc nothrow
    {
        if (o.type != ObjType.str && o.type != ObjType.stream && o.containerLen == 0)
        {
            disarmExpire(k, o.expireAtMs);
            disarmSubExpire(k);
            d.del(k);
            notifyKeyspaceEvent(NClass.generic, "del", k); // emptied container is removed
        }
    }

    void clear() @nogc nothrow
    {
        // the TTL indexes must go with the data: their entries name keys that no
        // longer exist (and previously borrowed now-freed Dict slices — a FLUSHDB
        // use-after-free with active expiry on, fixed by the owned-copy design)
        freeExpiresIndex();
        d.clear();
        withTime = 0;
        fieldTimes = false;
        // Search indexes (db 0 only) drop this shard's documents with the data
        import dreads.notify : gFtActive, gFtClearHook;

        if (db == 0 && gFtActive && gFtClearHook !is null)
            gFtClearHook();
    }

    int opApply(scope int delegate(const(char)[] key, ref RObj val) @nogc nothrow dg) @nogc nothrow
    {
        version (PartWatch)
            partTouched(&this, null);
        return d.opApply(dg);
    }
}

unittest // typed keyspace flow and WRONGTYPE detection
{
    Keyspace ks;
    scope (exit)
        ks.d.free();

    ks.setStr("s", "hello");
    auto o = ks.lookup("s");
    char[24] sb = void;
    assert(o !is null && o.type == ObjType.str && o.str.bytes(sb) == "hello");
    assert(o.typeName == "string");

    bool wrong;
    assert(ks.lookupTyped("s", ObjType.list, wrong) is null && wrong);
    wrong = false;
    assert(ks.getOrCreate("s", ObjType.hash, wrong) is null && wrong);

    wrong = false;
    auto l = ks.getOrCreate("mylist", ObjType.list, wrong);
    assert(l !is null && !wrong);
    l.list.pushBack("x");
    assert(ks.lookup("mylist").containerLen == 1);

    // SET overwrites the list, freeing it
    ks.setStr("mylist", "now-a-string");
    assert(ks.lookup("mylist").type == ObjType.str);

    // empty containers vanish
    wrong = false;
    auto st = ks.getOrCreate("myset", ObjType.set, wrong);
    st.set.set("m", Unit());
    st.set.del("m");
    ks.delIfEmpty("myset", st);
    assert(!ks.exists("myset"));

    assert(ks.del("s"));
    assert(ks.length == 1); // only mylist (as string) remains
}

unittest // every type frees through the union without leaking valgrind-wise
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    bool wrong;
    ks.setStr("a", "1");
    ks.getOrCreate("b", ObjType.list, wrong).list.pushBack("x");
    ks.getOrCreate("c", ObjType.hash, wrong).hash.set("f", StrVal.of("v"));
    ks.getOrCreate("d", ObjType.set, wrong).set.set("m", Unit());
    ks.getOrCreate("e", ObjType.zset, wrong).zset.add(1.5, "m");
    assert(ks.length == 5);
    ks.clear();
    assert(ks.length == 0);
}

@nogc nothrow unittest // drop-soon index: active expiration, self-heal, disarm
{
    import dreads.det : gClock;

    Keyspace ks;
    scope (exit)
    {
        ks.d.free();
        gClock = 0;
        gActiveExpire = false;
    }
    gActiveExpire = true; // this test exercises the active path
    gClock = 1_000_000; // freeze "now" at t = 1e6 ms

    ks.setStr("due", "1");
    ks.lookup("due").expireAtMs = 900_000; // already past now
    ks.armExpire("due", 900_000);
    ks.setStr("later", "2");
    ks.lookup("later").expireAtMs = 1_500_000; // future
    ks.armExpire("later", 1_500_000);
    ks.setStr("forever", "3"); // no TTL

    assert(ks.length == 3); // raw count still includes the expired-but-unswept key
    assert(ks.activeExpireCycle() == 1); // only "due" has come due
    assert(ks.length == 2 && !ks.exists("due") && ks.exists("later"));

    gClock = 2_000_000; // "later" now comes due
    assert(ks.activeExpireCycle() == 1);
    assert(!ks.exists("later") && ks.length == 1);

    // PERSIST/retime disarms: no stale entry ever fires
    ks.lookup("forever").expireAtMs = 2_500_000;
    ks.armExpire("forever", 2_500_000);
    ks.retimeExpire("forever", 2_500_000, 0); // PERSIST
    ks.lookup("forever").expireAtMs = 0;
    gClock = 3_000_000;
    assert(ks.activeExpireCycle() == 0); // disarmed, nothing dropped
    assert(ks.exists("forever") && ks.length == 1);

    // re-EXPIRE moves the key to a new deadline without leaving the old one
    ks.lookup("forever").expireAtMs = 3_500_000;
    ks.armExpire("forever", 3_500_000);
    ks.retimeExpire("forever", 3_500_000, 5_000_000); // pushed further out
    ks.lookup("forever").expireAtMs = 5_000_000;
    gClock = 4_000_000; // past the OLD deadline but not the new one
    assert(ks.activeExpireCycle() == 0); // old entry was disarmed
    assert(ks.exists("forever"));
}

@nogc nothrow unittest // master-authoritative expiry: a follower NEVER self-reaps
{
    import dreads.det : gClock;

    Keyspace ks;
    scope (exit)
    {
        ks.d.free();
        gClock = 0;
        gExpireReapHook = null;
    }
    gClock = 1_000_000;
    ks.setStr("k", "v");
    ks.lookup("k").expireAtMs = 900_000; // already past "now"
    ks.armExpire("k", 900_000);

    // FOLLOWER: the reap hook says "do not delete" — the key reads as nil (the
    // view) but stays PHYSICALLY present, waiting for the leader's committed DEL.
    // No node forks the truth about whether the key is alive. (Old behaviour, and
    // a broken fix, would reap it here — this is the regression guard.)
    static bool followerHook(scope const(char)[] key, ubyte db) @nogc nothrow
    {
        return false;
    }

    gExpireReapHook = &followerHook;
    assert(ks.lookup("k") is null); // logically expired -> nil
    assert(ks.d.get("k") !is null); // but NOT reaped locally (the follower rule)

    // LEADER / standalone: the hook says "delete" — lookup reaps it in place.
    static bool leaderHook(scope const(char)[] key, ubyte db) @nogc nothrow
    {
        return true;
    }

    gExpireReapHook = &leaderHook;
    assert(ks.lookup("k") is null); // nil view
    assert(ks.d.get("k") is null); // and now physically gone

    // active cycle honours the same rule: a follower's cycle drops nothing.
    gActiveExpire = true; // must be on for armExpire to register the deadline
    scope (exit)
        gActiveExpire = false;
    ks.setStr("k2", "v");
    ks.lookup("k2").expireAtMs = 900_000;
    ks.armExpire("k2", 900_000);
    gExpireReapHook = &followerHook;
    assert(ks.activeExpireCycle() == 1); // processed (index consumed)...
    assert(ks.d.get("k2") !is null); // ...but NOT physically reaped (follower)
}

@nogc nothrow unittest // active-expire budget: a big backlog drains over cycles, not one stall
{
    import core.stdc.stdio : snprintf;
    import dreads.det : gClock;

    Keyspace ks;
    scope (exit)
    {
        ks.d.free();
        gClock = 0;
        gActiveExpire = false;
    }
    gActiveExpire = true;
    gClock = 10_000_000;
    enum size_t N = Keyspace.ACTIVE_EXPIRE_BUDGET + 5000; // a backlog past the cap
    foreach (i; 0 .. N)
    {
        char[16] kb = void;
        immutable n = snprintf(kb.ptr, kb.length, "k%zu", i);
        auto k = kb[0 .. n];
        ks.setStr(k, "v");
        immutable ulong dl = 1000 + i; // distinct deadlines, all already past
        ks.lookup(k).expireAtMs = dl;
        ks.armExpire(k, dl);
    }
    assert(ks.length == N);
    // one cycle reaps exactly the budget; the rest stay (lazy expiry hides them)
    assert(ks.activeExpireCycle() == Keyspace.ACTIVE_EXPIRE_BUDGET);
    assert(ks.length == 5000);
    // the next cycle drains the remainder
    assert(ks.activeExpireCycle() == 5000);
    assert(ks.length == 0);
}

@("obj.unlink_offloads_big_list_to_lazyfree")
unittest // UNLINK hands a big list to the free-thread; small ones free inline
{
    import dreads.lazyfree : LazyFree;
    import core.thread : Thread;
    import core.time : msecs;

    gLazyFree = new LazyFree();
    scope (exit)
    {
        gLazyFree.stop();
        gLazyFree = null;
    }

    Keyspace ks;
    scope (exit)
        ks.d.free();
    bool wrong;

    // a small list is BELOW the threshold → freed inline (never offloaded)
    foreach (i; 0 .. 8)
        ks.getOrCreate("small", ObjType.list, wrong).list.pushBack("x");
    assert(ks.unlink("small"));
    assert(ks.length == 0);
    assert(gLazyFree.statSubmitted == 0); // inline, not queued

    // a big list is offloaded: removed from the table at once, torn down off-loop
    enum size_t NEL = LAZYFREE_MIN_ELEMS + 100;
    foreach (i; 0 .. NEL)
        ks.getOrCreate("big", ObjType.list, wrong).list.pushBack("payload-bytes");
    assert(ks.length == 1);
    assert(ks.unlink("big"));
    assert(ks.length == 0); // gone from the keyspace immediately
    assert(ks.lookup("big") is null);
    assert(gLazyFree.statSubmitted == 1); // went off-loop

    // the packed-Segment list stores every element INLINE in ONE block, so the
    // whole list is that block plus the list's box (RObj keeps containers out of
    // line), regardless of element count.
    enum size_t NBLK = 2;
    // drain what the free-thread gathered, as the server tick would
    foreach (_; 0 .. 3000)
    {
        if (gLazyFree.reclaimPending)
            gLazyFree.drainReclaimed();
        if (gLazyFree.statReclaimedBlocks >= NBLK)
            break;
        Thread.sleep(1.msecs);
    }
    assert(gLazyFree.statReclaimedBlocks == NBLK); // packed block + box, freed on the loop
}

@("obj.unlink_offloads_big_zset_no_leak")
unittest // UNLINK offloads a big sorted set (skiplist chase); every block reclaimed
{
    import dreads.lazyfree : LazyFree;
    import dreads.alloc : keyspaceBytesUsed;
    import core.thread : Thread;
    import core.time : msecs;
    import core.stdc.stdio : snprintf;

    gLazyFree = new LazyFree();
    scope (exit)
    {
        gLazyFree.stop();
        gLazyFree = null;
    }

    Keyspace ks;
    scope (exit)
        ks.d.free();
    bool wrong;
    ks.setStr("dummy", "x");
    ks.del("dummy"); // force the keyspace table to allocate so `base` is stable
    immutable base = keyspaceBytesUsed();

    // > LAZYFREE_MIN_ELEMS and past the listpack spill threshold → skiplist-backed
    enum size_t NEL = 600;
    foreach (i; 0 .. NEL)
    {
        char[16] mb = void;
        immutable m = snprintf(mb.ptr, mb.length, "m%zu", i);
        ks.getOrCreate("z", ObjType.zset, wrong).zset.add(cast(double) i, mb[0 .. m]);
    }
    assert(ks.getOrCreate("z", ObjType.zset, wrong).zset.length == NEL);
    assert(keyspaceBytesUsed() > base);

    assert(ks.unlink("z"));
    assert(ks.length == 0);
    assert(gLazyFree.statSubmitted == 1); // a zset is a dependent chase → offloaded

    // drain until every block is back; exact return to base proves gatherBlocks
    // mirrors free() with no missed block (leak) and no double-add (double-free).
    foreach (_; 0 .. 4000)
    {
        if (gLazyFree.reclaimPending)
            gLazyFree.drainReclaimed();
        if (keyspaceBytesUsed() == base)
            break;
        Thread.sleep(1.msecs);
    }
    assert(keyspaceBytesUsed() == base);
}

