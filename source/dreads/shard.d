module dreads.shard;

import dreads.hot : hotText;

// Thread-per-shard runtime. The DAY-1 architecture (single-thread was the interim to
// get a functional Redis first). Each shard is a full main-loop node: its own event
// loop, Keyspace, listener, and (phase 2b) Raft group — shared-nothing, one core each.
//
// HARD RULE: shards == 1 (the default) must NOT cost the single-thread path a thing.
// Everything here is gated on `gShardCount > 1`; when it is 1, the hot path never
// hashes a key, never consults a shard map, never hops. The gate is a single branch
// on a constant global — measured against the pre-sharding baseline to prove it.
//
// The routing model is dictated by the CLIENT protocol (req→resp same-conn in-order):
//   - a multi-server / cluster-aware client keeps one conn per shard and routes itself
//     → main-loop-per-shard, no router, no hop (Amdahl-optimal);
//   - a dumb single-conn client forces a central router: a foreign-key command is
//     hopped to the owner shard internally and answered on the same conn, in order.
// See memory/sharding-design.md + SHARDING.md.

import dreads.slots : keyToSlot, SLOTS;
import dreads.obj : Keyspace, NUM_DBS, gDbs;
import dreads.raftq : RingCore;
import dreads.mem : ByteBuffer;

/// Number of data shards. 1 = single-thread (default), no router/shard split. Set once
/// at boot from `gConfig.shards`; read on the hot path as `gShardCount > 1`.
public __gshared uint gShardCount = 1;

/// What ONE shard may hold: an even share of `maxmemory` (0 = no limit). Each shard
/// compares its own memory with its own share and evicts its own keys, so nobody
/// has to read another shard's counters and the sum never passes the limit.
public ulong memLimit() nothrow @nogc @trusted
{
    import dreads.config : gConfig;

    immutable share = gConfig.maxmemory / gShardCount;
    return share == 0 && gConfig.maxmemory != 0 ? 1 : share;
}

/// Raft: what each shard's keys take, for the thread that is about to put a write in
/// the log (there it can no longer be refused). Written by the shard itself, after
/// each entry it applies.
align(64) public struct ShardRoom
{
    shared ulong used;
    shared bool nothingLeft; /// over the limit, and no key to evict
}

public __gshared ShardRoom[64] gShardRoom;

/// Raft: no more data for this shard.
public bool shardIsFull(uint shard) nothrow @nogc @trusted
{
    import core.atomic : atomicLoad, MemoryOrder;
    import dreads.alloc : gThreadsPolicy;
    import dreads.config : gConfig;

    if (gThreadsPolicy) // one limit over all the partitions
        return gConfig.maxmemory != 0 && atomicLoad!(MemoryOrder.raw)(gShardRoom[0].used) > gConfig.maxmemory
            && (gConfig.maxmemoryPolicy == "noeviction" || atomicLoad!(MemoryOrder.raw)(gShardRoom[0].nothingLeft));
    return gConfig.maxmemory != 0
        && atomicLoad!(MemoryOrder.raw)(gShardRoom[shard].used) > memLimit()
        && (gConfig.maxmemoryPolicy == "noeviction"
            || atomicLoad!(MemoryOrder.raw)(gShardRoom[shard].nothingLeft));
}

/// True iff sharding is active. The ONE hot-path check — a load of a constant global,
/// so a shards=1 build predicts it not-taken and pays ~nothing.
public bool sharded() @nogc nothrow @trusted
{
    return gShardCount > 1;
}

/// Contiguous slot ranges per shard. shardOf(slot) is the owner. Built at boot when
/// sharded(); untouched (and unread) when shards == 1.
private __gshared uint[] gSlotBase; // gSlotBase[shard] = first slot owned by that shard

/// Owner shard of a slot (contiguous partition of the 16384 slots). O(log N) or O(1)
/// via the base table. Only called when sharded().
public uint shardOfSlot(ushort slot) @nogc nothrow @trusted
{
    // even split: slot / (SLOTS / gShardCount), clamped. Contiguous ranges keep this
    // a single divide; a base table lets us do arbitrary ranges later for rebalancing.
    immutable per = SLOTS / gShardCount;
    immutable s = slot / (per == 0 ? 1 : per);
    return s >= gShardCount ? gShardCount - 1 : s;
}

/// Owner shard of a key (hash the tag, map slot→shard). Only called when sharded().
public uint shardOfKey(scope const(char)[] key) @nogc nothrow @trusted
{
    return shardOfSlot(keyToSlot(key));
}

// --- per-shard state (shared-NOTHING) ------------------------------------------
// Each shard owns exactly ONE Keyspace (cluster/shard mode is DB-0-only, like Redis
// Cluster). A shard thread touches ONLY gShardKs[its own id] directly; another
// shard's keyspace is reached only by HOPPING the command to that shard's thread
// (never a cross-thread keyspace deref — that is what keeps it lock-free).
// PER-SHARD 16 DBs (share-nothing multi-DB): flat [shard*NUM_DBS + db], length
// gShardCount*NUM_DBS. Each shard owns its OWN 16 databases — SELECT picks the db
// WITHIN this shard's partition, so a shard thread never touches another thread's
// keyspace (the gDbs cross-allocator crash) AND the 16-DB feature is preserved.
// A key's slot picks the shard; the connection's SELECT picks the db.
public __gshared Keyspace[] gShardKs;

/// Which shard THIS thread serves. Thread-local: set once when the shard loop starts;
/// stays 0 on the main thread and in the unsharded build, so `gShardKs[tShard]` and
/// the routing are never even consulted unless sharded().
public uint tShard = 0;

/// This thread's keyspace for logical database `db` (0..NUM_DBS-1). Its own shard's.
public Keyspace* myKeyspace(uint db = 0) @nogc nothrow @trusted
{
    return &gShardKs[tShard * NUM_DBS + db];
}

/// The keyspace for `db` in the SAME partition the caller is operating in — this
/// shard's own db under sharding, else the classic gDbs[db]. Lets intra-partition
/// multi-db commands (MOVE, COPY DB) reach a sibling db WITHOUT touching another
/// shard's state (tShard is this thread's shard).
public Keyspace* siblingDb(uint db) @nogc nothrow @trusted
{
    return sharded() ? &gShardKs[tShard * NUM_DBS + db] : &gDbs[db];
}

// --- the cross-shard hop: SHARE-NOTHING, per-pair SPSC -------------------------
// The data path uses NO thread synchronization — that is the whole point of SPSC.
// Each shard's inbound is a BUNDLE of N single-producer/single-consumer ring lanes,
// one per peer: only thread `src` ever writes gInbound[dst].lanes[src], only thread
// `dst` ever reads it. So a producer never contends with another producer (each owns
// its own lane's tail) and never with the consumer (SPSC ring: producer owns tail,
// consumer owns head) — no mutex, no CAS on a shared cursor, nothing shared on the
// hot path. A shard writing to itself uses lanes[self] like any other (the caller's
// self-queue fast-path avoids even that).
//
// The ONLY cross-thread signal is a single per-shard wake event: a producer emits it
// (batched — once per pipeline batch, and only if the consumer is actually parked) so
// an idle consumer's event loop comes back to poll its lanes. Under load the consumer
// is never parked, so even that is skipped — the hop is pure lock-free ring traffic.
// A CLASS (not a struct), mirroring raftq.CrossQueue: its ManualEvent is reached
// through a class reference, which is the shape DMD's @safe/scope inference accepts
// for `waitUninterruptible` (a struct-in-__gshared-array reached by pointer trips a
// latent vibe-core 2.14.0 dip1000 inference bug in the unittest build).
final class ShardInbound
{
    import dreads.raftq : RingCore;
    import vibe.core.sync : ManualEvent, createSharedManualEvent;

    RingCore[] lanes; // lanes[src] = the SPSC ring from shard src to THIS shard
    shared bool stopped; // see shardStop
    shared(ManualEvent) hasData; // consumer parks here when all lanes are empty
    shared bool parked; // consumer published it is parked (so producers know to wake)

    this(uint peers) nothrow
    {
        lanes.length = peers;
        foreach (ref lane; lanes)
            lane.setup(INBOUND_CAP);
        try
            hasData = createSharedManualEvent();
        catch (Exception)
            assert(false, "shard inbound event alloc failed");
    }

    private ulong turnAt; // consumer: the wall clock when it last came back from waitData

    /// Any lane non-empty?
    bool anyReady() nothrow
    {
        foreach (ref lane; lanes)
            if (!lane.empty)
                return true;
        return false;
    }

    /// Consumer: block until a lane has data, or the server ends. Parks on the shard's single event only
    /// when genuinely idle. `waitUninterruptible` is called on `this.hasData` (a class
    /// method, like CrossQueue) — the shape DMD's dip1000 scope inference accepts.
    /// The others are never without data for long when they are busy: then it is this thread's own
    /// clients and timers that get a turn here, once a millisecond.
    void waitData() nothrow
    {
        import core.atomic : atomicStore, atomicFence;
        import core.builtins : expect;
        import dreads.det : gWallCache;
        import vibe.core.core : yield;

        scope (exit)
            turnAt = gWallCache;
        if (anyReady())
        {
            if (expect(gWallCache != turnAt, false))
                try
                    yield();
                catch (Exception)
                {
                }
            return;
        }
        for (;;)
        {
            const ec = hasData.emitCount;
            atomicStore(parked, true);
            atomicFence(); // publish parked before rechecking the lanes
            if (anyReady() || atomicLoad(gHalt))
            {
                atomicStore(parked, false);
                return;
            }
            hasData.waitUninterruptible(ec);
            atomicStore(parked, false);
            if (anyReady() || atomicLoad(gHalt))
                return;
        }
    }

    /// Producer: wake the consumer iff it is parked (no-op while it is actively
    /// draining — the common case under load, so no syscall).
    void wake() nothrow
    {
        import core.atomic : atomicLoad, atomicFence;

        import core.atomic : cas;

        atomicFence(); // order our lane publish before the parked load
        // Only the producer that flips parked true->false emits: the others
        // would each pay an eventfd write that the kernel refuses (EAGAIN) while
        // the consumer is still waking. Dekker with the consumer's
        // park-fence-recheck: a producer that sees parked=false published its
        // lane before the consumer's recheck can miss it.
        if (atomicLoad(parked) && cas(&parked, true, false))
            hasData.emit();
    }
}

/// So many messages of one lane in a pass: who sends without a pause is not the only one to be served.
/// (Shorter turns cost: 512 or 2048 took some 10% of what 40 MQTT subscribers get.)
public enum uint LANE_TURN = 8192;

public __gshared ShardInbound[] gInbound; // gInbound[dst] — inbound bundle for a shard

// A `cmd` goes
// router→owner (meta = the requester's shard, so the owner knows where to reply); a
// `reply` goes owner→router (tag = the requester's Pending, filled + woken there).
public enum ShardMsg : uint
{
    cmd = 0,
    reply = 1,
    // A requester cancelled a remote BLOCKING hop (phase 2.5b): the owner's
    // drain emits its gKeyActivity so parked XREAD/XREADGROUP fibers re-check
    // their pending's cancel flag NOW instead of on a poll tick. (The pop
    // family polls at the block tick and needs no kick.)
    blockKick = 2,
    // Cross-shard pub/sub delivery (phase 2.5c): a fire-and-forget keyspace
    // notification / script publish fanned out from the shard that generated
    // it. Payload: [u32 chanLen][chan][msg]; the receiving drain delivers to
    // ITS thread's local gPubSub subscribers. (Client PUBLISH itself travels
    // as a broadcast `cmd` instead — it needs the summed receiver-count reply.)
    pub = 3,
    // MQTT publish fan-out (the MQTT skin, see dreads.mqtt): fire-and-forget
    // [u8 retain][u16 topicLen][topic][payload]; the receiving drain delivers
    // to ITS thread's local topic trie (and retained map when retain is set).
    mqttPub = 5,
    // AMQP skin control-plane replication (exchange declares / queue binds):
    // fire-and-forget, applied to every thread's local registry (dreads.amqp
    // amqpApplyCtl). Queue DATA travels the normal keyed data plane instead.
    amqpCtl = 6,

    /// MQTT client-id takeover ([MQTT-3.1.4-2]): a CONNECT with a non-empty
    /// clientId broadcasts (clientId, connGen) so every other shard closes its
    /// older session for that id. Payload: [u64 gen][clientId].
    mqttConnect = 7,
    // A same-slot MULTI/EXEC shipped as ONE unit (phase 2.5d): the coalesced
    // sections are the queued commands; the owner's drain executes them
    // back-to-back WITHOUT yielding (the transaction is atomic on its shard)
    // and fires the wakes/notifications once at the end. One reply, holding
    // the concatenated per-command replies, answers the batch's single pending.
    execBatch = 4,
    /// MQTT cross-shard reconnect handshake (dreads.mqtt): a reconnect that
    /// SO_REUSEPORT hashed onto a DIFFERENT shard than the client's parked
    /// session asks the OWNER shard to FREEZE that session (drop its subs so its
    /// offline queue stops growing) + become a short-lived redirect, so the
    /// reconnecting shard can safely adopt the now-frozen state. Payload:
    /// [clientId]; the owner's drain calls dreads.mqtt mqttResumeSignal.
    mqttResume = 8,

    /// Kafka consumer-group coordinator op (dreads.kafkagroup): the group's
    /// OWNER shard executes one atomic FSM transition in its drain. Payload:
    /// [u64 pend][op bytes]; meta = requester shard; the reply travels back as
    /// ShardMsg.reply with tag = pend (the unbatched-single path).
    kafkaGroup = 9,

    /// Raft commit applied to a sharded keyspace (dreads.replicator): the apply
    /// loop (on shard 0) FIRES each committed command to the shard owning its key,
    /// applied THERE with the injected HLC clock — reusing the same slot routing
    /// the AOF replay (aofLoadSharded) uses, so raft over N local shards is the
    /// AOF's per-shard routing, not new machinery. The owning shard then delivers
    /// the RESP reply straight to the client's ShardPending (ShardMsg.reply), so
    /// the apply loop never waits. Payload: [u64 clock][u16 db][raw RESP]; meta =
    /// the client's shard; tag = its ShardPending (null on a follower → no reply).
    raftApply = 10,

    /// A client (any shard) funnels a write to shard 0, where the one raft group
    /// per node lives. Shard 0 FIRES the propose into the log fire-and-forget
    /// (proposeForClient) and the OWNING shard delivers the reply straight to the
    /// client's ShardPending — so the apply loop never blocks and no fiber ever
    /// parks on a raft slot (the under-load waiter-list crash). Payload: [u16 db]
    /// [raw RESP]; meta = the client's shard; tag = its ShardPending (carried back
    /// to the client via the owning shard's ShardMsg.reply).
    raftPropose = 11,

    /// AMQP live-publish DIRECT hop: carries [u16 db][u16 keyLen][key][record] raw
    /// — NO synthesized RESP command, NO RVal encode. The owner builds the RPUSH
    /// RVal straight from the key/record slices and applies it (dispatch + AOF +
    /// consumer wake), skipping the RESP synthesize-on-producer / parse-on-owner /
    /// hop-encode / hop-decode that the generic ShardMsg.cmd path pays. This is the
    /// bulk of the cross-shard publish hop cost, so hopped publishes get cheap.
    /// tag = the requester's ShardPending (durability ack), meta = requester shard.
    amqpPush = 12,

    /// Raft snapshot, sharded: shard 0 asks every shard to DUMP its own keyspace
    /// partition on its own thread (a cross-thread read would race the owner).
    /// The rings are FIFO, so the dump reflects every apply fired before it.
    /// Payload: empty; tag = the requester's ShardPending; meta = requester shard.
    /// The dump can be far larger than a ring slot, so it travels by POINTER:
    /// the reply is 16 bytes [u64 malloc'd ptr][u64 len]; the requester frees it.
    snapDump = 13,

    /// Raft snapshot install, sharded: [u64 malloc'd ptr][u64 len] of this
    /// shard's share of the snapshot (SELECT-framed RESP). The owner clears ALL
    /// its dbs (a snapshot is authoritative), replays the share, frees it.
    /// FIFO-ordered before any later raftApply from the same lane.
    snapLoad = 14,

    /// Self-sent, empty: wakes this shard's drain to replay the hops it put
    /// aside while a script held the shard.
    nop = 15,

    /// A change to server-wide state (users, scripts) for shard 0's AOF: all of
    /// them go to that one file, so a replay meets them in the order they were
    /// made. Payload: the RESP command; an empty reply once it is written.
    aofGlobal = 16,

    /// WATCH, and EXEC for the watched keys of shards that do not run the
    /// transaction: [u8 verify][records] (see WatchedKey in server.d), or 2, a
    /// place in the raft log and the records. The reply is [count][place] for each
    /// key, or one byte: still the same.
    watch = 17,

    /// An execBatch behind the watched keys of its shard: [u32 bytes][records]
    /// [sections]. An empty reply: one of them had changed, nothing ran.
    execWatch = 18,

    /// ACL SETUSER / DELUSER / LOG for the main thread, which makes every change to
    /// the users and keeps the log: [u8 RESP version][command]. An ordinary reply.
    aclRun = 19,

    /// The main thread's result, for this shard's own registry: [u64 user id]
    /// [canonical command]. Empty: only answer (everything before it is applied).
    aclSet = 20,

    /// A refused command for the main thread's ACL LOG (see aclLogSend).
    aclLog = 21,

    /// A write no client waits for (an eviction, a key whose time is up) for the
    /// raft log, which only the main thread feeds: [u16 db][command].
    raftServer = 22,

    /// WATCH under raft: [u8 owner][records] for shard 0, which passes it on to the
    /// owner as a `watch` with its place in the log. In the lane behind every write
    /// up to that place, so the owner has applied them when it answers.
    raftWatch = 23,

    /// RAFT COMPACT / ADDNODE / REMOVENODE for the main thread: the raw command. An
    /// ordinary reply.
    raftAdmin = 24,

    /// CLIENT TRACKING: to the shard of a connection that is to be told of a change
    /// (see TrackMsg in server.d). Answered when it carries a tag.
    track = 25,

    /// AMQP: a consumer here found that shard's queue empty, and the answer once
    /// something is in it (see dreads.amqpdry).
    amqpDry = 26,

    /// Keys of this shard go to shard 0, where a command of the raft log runs that has
    /// keys of several (see raftApplyTogether), and come back: [u8 0][keys], answered
    /// like snapDump; or [u8 1][u64 malloc'd ptr][u64 len], the keys and what they are
    /// now. FIFO among the raftApply of the same lane.
    raftKeys = 27,
}

// A reply slot owned by the REQUESTER thread. Passed by pointer to the owner (which
// never derefs it — just carries it back in the reply), then the requester's drain
// fiber fills `reply` and emits `done`; the connection fiber (same thread) reaps. Same
// LocalManualEvent-is-same-thread rule the raft Pending uses.
public struct ShardPending
{
    import dreads.mem : ByteBuffer;
    import vibe.core.sync : LocalManualEvent;

    // A big reply arrives as a block of its own (plain malloc) that now belongs
    // to this slot; `buf` is unused then. Private: read either through `data`.
    private ByteBuffer buf;
    private ubyte* big;
    private size_t bigLen;
    private bool special_; // a block, or muted: not the plain append
    private bool muted_;
    LocalManualEvent done;
    bool ready;
    // Cross-thread CANCEL of a remote BLOCKING hop (phase 2.5b, see server.d
    // shardFireBlocking / remoteBlockServe): written by the REQUESTER thread
    // (atomicStore), polled by the owner's parked fiber (atomicLoad) at its
    // block tick. 0 = none, 1 = peer disconnected, 2 = CLIENT UNBLOCK (TIMEOUT
    // reply), 3 = CLIENT UNBLOCK ERROR (-UNBLOCKED). The owner ALWAYS replies
    // after observing a cancel (within one tick), so the handshake completes and
    // the requester never releases a slot the owner may still touch.
    shared ubyte cancel;
    bool onWay; /// of a blocking hop: counted in gBlockedOnWay until it is in the line (the owner clears it)
    ulong user; /// of a blocking hop: the id of who waits (0: nobody), whose rights the owner looks at
    // Acquire generation: bumped every acquireShardPending. Lets a same-thread
    // WATCHER of an in-flight slot (drainClientUnblock's deferred :1 reply)
    // detect that the slot was reaped and reused — "ready OR gen moved" both
    // mean the wait it was watching has completed.
    uint genq;
    ShardPending* next; // thread-local free-list link (no per-op alloc)

    /// The reply (valid until the slot is released).
    const(ubyte)[] data() const @nogc nothrow @trusted
    {
        return big is null ? buf.data : big[0 .. bigLen];
    }

    /// The empty buffer of a fresh slot, for a reply made on this very thread.
    ref ByteBuffer local() return @nogc nothrow
    {
        return buf;
    }

    /// Deliver a reply: copied.
    pragma(inline, true)
    void fill(scope const(ubyte)[] r) @nogc nothrow
    {
        buf.clear();
        buf.append(r);
    }

    /// Deliver a reply: `r` holds the [address][length] of a malloc block, which
    /// is this slot's to free from here on.
    pragma(inline, false)
    void adopt(scope const(ubyte)[] r) @nogc nothrow
    {
        import core.stdc.stdlib : free;

        assert(r.length == 16);
        free(big); // (null, short of a second delivery)
        big = cast(ubyte*) cast(size_t)*cast(const(ulong)*) r.ptr;
        bigLen = cast(size_t)*cast(const(ulong)*)(r.ptr + 8);
        special_ = true;
    }

    /// The client does not want this reply (CLIENT REPLY OFF / SKIP).
    void mute() @nogc nothrow
    {
        muted_ = special_ = true;
    }

    bool muted() const @nogc nothrow
    {
        return muted_;
    }

    /// False = `local` holds the reply, to be appended as it is.
    bool special() const @nogc nothrow
    {
        return special_;
    }

    pragma(inline, false)
    private void dropBig() @nogc nothrow @trusted
    {
        import core.stdc.stdlib : free;

        free(big); // (null when only muted)
        big = null;
        bigLen = 0;
        muted_ = special_ = false;
    }
}

// Per-router-thread free-list of reply slots. new only as the pool grows (raft rule);
// reused after — no GC on the routing hot path once warm. Thread-local: each router
// owns its slots (a slot's `done` is same-thread with the connection fiber waiting).
private ShardPending* tPendFree;

// GC ROOT for every pending this thread ever created. An IN-FLIGHT pending is
// otherwise referenced only from malloc'd memory (Conn.shardPends inside a
// Shared!Conn) and the calloc'd ring slots — none of which the GC scans — so
// without this a collection mid-hop frees the very slot the owner will reply
// into. TLS is scanned, the pool never shrinks, so appending each `new` here
// (pool growth only, never per-op) keeps every slot alive for the thread's life.
private ShardPending*[] tPendAll;

/// Take a reply slot for one hop (reset + ready=false). Only called on a router fiber.
@hotText
public ShardPending* acquireShardPending() nothrow @trusted
{
    import vibe.core.sync : createManualEvent;

    auto p = tPendFree;
    if (p !is null)
    {
        import core.atomic : atomicStore, MemoryOrder;

        tPendFree = p.next;
        p.ready = false;
        p.buf.clear();
        // relaxed: the slot is not shared while free — a seq-cst store here is
        // an implicit XCHG on x86 (~20+ cyc) on the PER-HOP hot path (measured
        // +1.3pt in the shards=2 profile)
        atomicStore!(MemoryOrder.raw)(p.cancel, cast(ubyte) 0);
        p.genq++;
        return p;
    }
    p = new ShardPending;
    tPendAll ~= p; // root it: see tPendAll — in-flight pendings are GC-invisible without this
    try
        p.done = createManualEvent();
    catch (Exception)
        assert(false, "shard pending event alloc failed");
    return p;
}

/// Return a slot to this thread's free-list.
public void releaseShardPending(ShardPending* p) nothrow @trusted
{
    import dreads.raftq : SLOT_KEEP;

    if (p.buf.capacity > SLOT_KEEP)
        p.buf.release(); // the pool holds as many slots as were ever in flight
    if (p.special_)
        p.dropBig();
    p.next = tPendFree;
    tPendFree = p;
}

import core.atomic : atomicLoad, atomicStore, atomicFence, MemoryOrder;

/// The server is on its way out. A shard that sees it stops, its thread and all (see
/// shardStop): from then on the main thread reads its lanes, and a lane has ONE reader.
/// It sees it where it would read its lanes, or wait for room in one, which nobody will
/// make.
public shared bool gHalt;
private bool tHalting; // (TLS) the main thread, doing the above

// False on the main thread: nothing to wait for, give the message up.
pragma(inline, false)
private bool haltPark() nothrow
{
    if (tHalting)
        return false;
    shardStop();
    return true;
}

/// This thread runs no more. (They were ended one after the other: one still at work
/// woke one that was gone, and the server crashed at its end.) It is between two turns
/// of a fiber here, so it holds no lock; what it had not answered was not acknowledged.
pragma(inline, false)
private void shardStop() nothrow @trusted
{
    stopHere(gInbound[tShard]);
}

/// The same for the owner of any inbox (the threads policy has its own ones).
public void stopHere(ShardInbound inb) nothrow @trusted
{
    import core.thread : Thread;
    import core.time : hours;

    atomicStore!(MemoryOrder.rel)(inb.stopped, true);
    for (;;)
        Thread.sleep(1.hours);
}

/// The fiber that reads this shard's lanes asks before each pass. False: it must not
/// (main thread; another one does not come back).
public bool shardMayRead() nothrow
{
    if (!atomicLoad!(MemoryOrder.acq)(gHalt))
        return true;
    if (!tHalting && tShard != 0)
        shardStop();
    return false;
}

/// (main thread) Stop every shard. Bit s of the result: shard s's lanes may be read
/// from here now.
public ulong shardHaltAll() nothrow @trusted
{
    return haltAll(gInbound, tShard);
}

/// The same for the owners of `all`, of which this thread is number `me`.
public ulong haltAll(ShardInbound[] all, uint me) nothrow @trusted
{
    import core.thread : Thread;
    import core.time : msecs;

    tHalting = true;
    atomicStore(gHalt, true);
    ulong stopped = 0;
    foreach (_; 0 .. 2000)
    {
        stopped = 0;
        foreach (i, inb; all)
            if (i == me || atomicLoad!(MemoryOrder.acq)(inb.stopped))
                stopped |= 1UL << i;
        if (stopped == (all.length >= 64 ? ulong.max : (1UL << all.length) - 1))
            break;
        foreach (inb; all)
            inb.wake();
        Thread.sleep(1.msecs);
    }
    return stopped;
}

/// Enqueue a message from THIS shard (tShard) onto shard `dst`'s inbound, WITHOUT
/// waking the consumer. Pure SPSC: writes only lanes[tShard], which only this thread
/// produces and only `dst` consumes — no lock, no shared cursor. On a full ring it
/// wakes the consumer (else the batched-wake scheme could deadlock waiting on a
/// consumer we never signalled) and yields, then retries.
///
/// The wake is DEFERRED (`shardWake`) and BATCHED: a pipeline batch fires several
/// commands at the same owner, so ONE wake per (batch, owner) replaces one per command.
/// Threads policy: there are no shard threads and no rings — a message for
/// partition `dst` is executed at once, by the calling thread, under that
/// partition's lock (set by the server at boot; null otherwise).
public __gshared void function(uint, scope const(ubyte)[], void*, ulong, ShardMsg) nothrow gInlineEnqueue;
/// ditto: the reply for a client of another thread.
public __gshared void function(uint, scope const(ubyte)[], void*) nothrow gInlineReply;

/// Partition `p`'s keyspace for `db` (threads policy: any thread, lock held).
public Keyspace* partKeyspace(uint p, uint db) @nogc nothrow @trusted
{
    return &gShardKs[p * NUM_DBS + db];
}
@hotText
public void shardEnqueue(uint dst, scope const(ubyte)[] payload, void* tag, ulong meta, ShardMsg k) nothrow
{
    import vibe.core.core : yield;

    if (gInlineEnqueue !is null)
    {
        gInlineEnqueue(dst, payload, tag, meta, k);
        return;
    }

    auto lane = &gInbound[dst].lanes[tShard]; // my SPSC lane to dst
    for (;;)
    {
        if (lane.push(payload, tag, meta, cast(uint) k))
            return;
        shardWake(dst); // full: let the consumer drain (never yield without a wake)
        try
            yield();
        catch (Exception)
        {
        }
        if (atomicLoad!(MemoryOrder.raw)(gHalt) && !haltPark())
            return;
    }
}

/// Two-segment shardEnqueue: the message is `hdr ~ payload`, appended straight into
/// the ring slot (RingCore.push2) — no scratch-buffer concatenation, ONE copy of
/// `payload`. Same SPSC/backpressure discipline as shardEnqueue.
public void shardEnqueue2(uint dst, scope const(ubyte)[] hdr, scope const(ubyte)[] payload,
        void* tag, ulong meta, ShardMsg k) nothrow
{
    import vibe.core.core : yield;

    auto lane = &gInbound[dst].lanes[tShard]; // my SPSC lane to dst
    for (;;)
    {
        if (lane.push2(hdr, payload, tag, meta, cast(uint) k))
            return;
        shardWake(dst); // full: let the consumer drain (never yield without a wake)
        try
            yield();
        catch (Exception)
        {
        }
        if (atomicLoad!(MemoryOrder.raw)(gHalt) && !haltPark())
            return;
    }
}

/// Wake shard `dst`'s drain if it is parked (a no-op if it is actively draining — the
/// common case under load, so no syscall). Called ONCE per batch per touched shard.
/// shardEnqueue for code that must not yield: false when the lane is full. Does not
/// wake the consumer either.
public bool shardTryEnqueue(uint dst, scope const(ubyte)[] payload, void* tag, ulong meta, ShardMsg k) @nogc nothrow
{
    return gInbound[dst].lanes[tShard].push(payload, tag, meta, cast(uint) k);
}

/// The answer for the ShardPending `pend` of shard (or thread) `to`. May wait for room, but not in its drain.
public void shardReply(uint to, scope const(ubyte)[] data, void* pend) nothrow
{
    if (gInlineReply !is null)
        return gInlineReply(to, data, pend);
    shardEnqueue(to, data, pend, 0, ShardMsg.reply);
    shardWake(to);
}

public void shardWake(uint dst) nothrow
{
    if (gInlineEnqueue !is null)
        return; // threads policy: nothing is ever parked on a ring
    gInbound[dst].wake();
}

/// Enqueue + wake in one call (single-message path, e.g. a lone reply). Prefer the
/// split shardEnqueue/shardWake when firing a batch.
public void shardPush(uint dst, scope const(ubyte)[] payload, void* tag, ulong meta, ShardMsg k) nothrow
{
    shardEnqueue(dst, payload, tag, meta, k);
    shardWake(dst);
}

/// Consumer side (called on shard tShard's own thread): pop the next message from any
/// of my inbound lanes into `sink`, scanning lanes in order. Returns false if all empty.
/// Pure SPSC read: only this thread touches any lane's head.
/// ZERO-COPY consumer drain: for every message queued across my inbound lanes, call
/// `fn(payload, tag, meta, kind)` with a slice pointing straight into the ring (valid
/// until `fn` returns), then pop it. No intermediate buffer — the owner parses/dispatches
/// the command, or copies the reply into the requester's pending, directly from the ring.
/// Returns the NUMBER of messages processed (0 = none), so a caller can tell a
/// real batch from a trickle — the drain loop spends its spin budget on that.
/// Non-zero is still just "something happened", so `while (shardDrainOnce!f())`
/// keeps reading the way it always did. SPSC: only this thread pops.
public size_t shardDrainOnce(alias fn)() nothrow
{
    size_t n = 0;
    foreach (ref lane; gInbound[tShard].lanes)
    {
        const(ubyte)[] p;
        void* tag;
        ulong meta;
        uint kind;
        for (uint k; k < LANE_TURN && lane.front(p, tag, meta, kind); k++)
        {
            n++;
            fn(p, tag, meta, kind); // p is a live slice into the slot; valid until pop
            lane.pop();
        }
    }
    return n;
}

/// Yield until this shard's drain has processed everything shard `from` had sent
/// it when this was called.
public void shardLaneBarrier(uint from) nothrow
{
    import vibe.core.core : yield;

    auto lane = &gInbound[tShard].lanes[from];
    immutable upTo = lane.pushed;
    while (cast(ptrdiff_t)(upTo - lane.popped) > 0)
        try
            yield();
        catch (Exception)
        {
        }
}

/// Consumer side: block until at least one inbound lane has data (delegates to the
/// ShardInbound method so the vibe `waitUninterruptible` is instantiated on `this`).
public void shardWaitInbound() nothrow
{
    gInbound[tShard].waitData();
}

// --- thread affinity: pin shard i's thread to the i-th ALLOWED core ------------
// The hop is SPSC ring traffic between specific thread PAIRS; letting the scheduler
// migrate shard threads (worse: across L3/CCX domains) turns every lane and every
// keyspace access into cold cache lines. Pinning respects the process mask, so
// `taskset -c 0-3 dreads --shards 4` puts shard i on the i-th core of THAT set —
// placement stays the operator's knob, we just stop the migration.
private __gshared int[] gShardCpus; // allowed CPUs at boot, in enumeration order

/// Capture the boot-time affinity mask (main thread, before workers exist).
private void shardCaptureCpus() @trusted nothrow
{
    version (linux)
    {
        import core.sys.linux.sched : cpu_set_t, sched_getaffinity, CPU_ISSET;

        cpu_set_t mask;
        if (sched_getaffinity(0, mask.sizeof, &mask) != 0)
            return; // no mask, no pinning — pinShardThread stays a no-op
        foreach (cpu; 0 .. cpu_set_t.sizeof * 8)
            if (CPU_ISSET(cpu, &mask))
                gShardCpus ~= cast(int) cpu;
    }
}

/// Pin the CALLING thread (serving shard `sid`) to the sid-th allowed CPU. More shards
/// than cores wraps (two pinned shards sharing a core still beats migration). No-op if
/// the mask was unreadable or pinning is off. @trusted: the syscall writes a local
/// fixed-size cpu_set_t; nothing escapes.
public void pinShardThread(uint sid) @trusted nothrow @nogc
{
    version (linux)
    {
        import core.sys.linux.sched : cpu_set_t, sched_setaffinity, CPU_SET;

        if (gShardCpus.length == 0)
            return;
        immutable cpu = gShardCpus[sid % gShardCpus.length];
        cpu_set_t one; // zero-init = empty set
        CPU_SET(cast(size_t) cpu, &one);
        cast(void) sched_setaffinity(0, one.sizeof, &one); // pid 0 = calling THREAD
    }
}

/// The calling thread may run on every CPU the process was given (again).
public void unpinThread() @trusted nothrow @nogc
{
    version (linux)
    {
        import core.sys.linux.sched : cpu_set_t, sched_setaffinity, CPU_SET;

        if (gShardCpus.length == 0)
            return;
        cpu_set_t all;
        foreach (cpu; gShardCpus)
            CPU_SET(cast(size_t) cpu, &all);
        cast(void) sched_setaffinity(0, all.sizeof, &all);
    }
}

/// Initialize the shard runtime from config. Called once at boot. When count <= 1 this
/// is a no-op and the single-thread path stays exactly as it was.
public void shardInit(uint count, bool rings = true) @trusted nothrow
{
    // Sharding is a POSIX feature BY DEFINITION. The model is the MULTI-ROUTER: N
    // listeners on the same port via SO_REUSEPORT, the kernel spreading accepts so each
    // thread is its own router (the Amdahl serial fraction distributed). Windows has no
    // SO_REUSEPORT → no multi-router (you'd be stuck with a single router = the exact
    // bottleneck we avoid), so sharding is OFF there — single-thread, and say so.
    version (Windows)
    {
        import core.stdc.stdio : printf;

        if (count > 1)
            printf("dreads: sharding needs the SO_REUSEPORT multi-router (not on Windows) — single-thread\n");
        gShardCount = 1;
        return;
    }
    else
    {
    if (count <= 1)
    {
        gShardCount = 1;
        return;
    }
    // the per-shard allocator slots are a fixed array (never resized so live freelist
    // state is never moved) — clamp to its capacity. The TOP slots are
    // reserved for the raft, Lua and dashboard threads (see dreads.alloc), so data
    // shards stop short of them: no two threads ever share an allocator freelist.
    import dreads.alloc : MAX_DATA_SHARDS;
    import core.stdc.stdio : printf;

    if (count > MAX_DATA_SHARDS)
    {
        printf("dreads: shards clamped to %u (max)\n", MAX_DATA_SHARDS);
        count = MAX_DATA_SHARDS;
    }
    gShardCount = count;
    shardCaptureCpus(); // main thread, before any worker exists
    // slot→shard base table (contiguous even split); phase 2b makes ranges movable.
    gSlotBase.length = count;
    immutable per = SLOTS / count;
    foreach (i; 0 .. count)
        gSlotBase[i] = cast(uint)(i * per);

    // per-shard 16 DBs + inbound SPSC lane bundle. gShardKs[shard*NUM_DBS + db].
    gShardKs.length = count * NUM_DBS;
    foreach (i, ref ks; gShardKs)
        ks.db = cast(int)(i % NUM_DBS);
    if (!rings)
        return; // threads policy: partitions without shard threads or rings
    gInbound.length = count;
    try
    {
        // one inbound bundle per shard: N SPSC ring lanes (lanes[src] → shard i, its
        // producer thread src, its consumer thread i — no lock) + one wake event.
        foreach (i; 0 .. count)
            gInbound[i] = new ShardInbound(count);
    }
    catch (Exception e)
        assert(false, "shard runtime alloc failed at boot");
    } // version(Windows) else
}

// 1024 in-flight cross-shard messages per lane (a lane per peer shard). Every
// slot keeps the buffer of the largest message it carried, and the ring index
// sweeps all of them: at 16384, s4 held ~190 MB and s8 ~540 MB of slot buffers;
// saturated SET/GET throughput is the same at 1024 (backpressure: the producer
// yields until the owner drains).
private enum size_t INBOUND_CAP = 1 << 10;

unittest // slot partition math (no threads, pure mapping)
{
    shardInit(1);
    assert(!sharded());

    shardInit(4);
    assert(sharded() && gShardCount == 4);
    // 16_384 / 4 = 4096 slots each: slot 0 -> shard 0, 4096 -> 1, 8192 -> 2, 16_383 -> 3
    assert(shardOfSlot(0) == 0);
    assert(shardOfSlot(4095) == 0);
    assert(shardOfSlot(4096) == 1);
    assert(shardOfSlot(8192) == 2);
    assert(shardOfSlot(16_383) == 3);

    shardInit(3); // uneven: 16_384 / 3 = 5461 per, last shard soaks the remainder
    assert(shardOfSlot(0) == 0);
    assert(shardOfSlot(5_461) == 1);
    assert(shardOfSlot(10_922) == 2);
    assert(shardOfSlot(16_383) == 2); // clamped, never overflows gShardCount

    shardInit(1); // restore the default for other tests
}
