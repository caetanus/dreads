module dreads.replicator;

// Raft replication for dreads — instantiated ONLY when raft-node-id != 0.
// Standalone dreads never constructs this (gReplicator stays null) and pays
// nothing: the write path is byte-identical to before.
//
// The log entry is [u64 clock][raw RESP command]. The leader stamps the frozen
// clock and appends the RAW command WITHOUT executing it (Raft only mutates
// state on commit). On commit every replica applies raw+clock through the same
// @nogc dispatch with the injected clock, so time/state-dependent commands
// (EXPIRE, XADD *, SPOP) resolve identically.
//
// ── Dedicated raft event loop (producer/consumer) ──────────────────────────
// Consensus runs on its OWN event-loop thread so a client flood on the main
// loop can never starve raft ack-processing or delay heartbeats (which caused
// spurious elections and wild throughput swings). The two threads share NO
// mutable state except three lock-guarded FIFOs and a few atomics:
//
//   main loop (Replicator)                 raft loop (RaftWorker)
//   ──────────────────────                 ──────────────────────
//   proposeWrite: push [clock][cmd] ─propQ─► drain, batch proposeLocal + flush,
//     + slot, block on slot                  replicate; owns node/transport/log
//   changeMembership / compaction ──ctlQ──►  membership + log compaction
//   applyLoop: dispatch → gKeys      ◄commitQ─ ship committed entries + snapshots
//     fill slot.reply, wake client
//
// The keyspace (gKeys) stays single-threaded on the main loop — the raft loop
// never touches it, it only reaches consensus and ships committed payloads
// back for the main loop to apply in log order. Status the hot path needs
// (isLeader/leaderId) is published as atomics; the rare members list behind a
// short mutex. The whole design is deadlock-free: the main applier never pushes
// back into propQ, so it always drains commitQ and the raft loop never blocks
// for long on backpressure.

import core.atomic : atomicLoad, atomicStore;
import core.sync.mutex : Mutex;
import core.time : MonoTime, msecs, seconds;

import vibe.core.core : runTask, setTimer, sleep;
import vibe.core.sync : createManualEvent, LocalManualEvent, TaskMutex;
import vibe.core.taskpool : TaskPool;

import emplace.vector : Vector;
import raft.node : Config, NOOP_PAYLOAD, RaftNode;
import raft.types;
import raft.vibetransport : FRAME_ROOM, MAX_FRAME, PeerAddress, VibeTransport;
import raft.wire;

import dreads.mem : Arena, ByteBuffer;
import dreads.obj : Keyspace, gApplying, gDbs, NUM_DBS;
import dreads.raftlog : RaftLog;
import dreads.raftq : CrossQueue;
import dreads.resp;

/// Installed by the server when replication is configured; null = standalone.
public __gshared Replicator gReplicator;

/// Sharded-apply hook (installed by the server when shards>1). Routes a committed
/// command to the shard owning its key and applies it there with the injected
/// clock — reusing the AOF's per-shard slot routing. The apply loop NEVER blocks
/// here: a remote key is FIRED to its owner shard and the owner delivers the RESP
/// reply straight to the client's ShardPending — so no wait ever nests inside a
/// client-ack wait (the source of the under-load waiter-list crash). `clientPend`
/// is the awaiting ShardPending on shard `reqShard` (null on a follower / server
/// write → apply only, no reply). Returns 1 when handled (sharded), 0 when not
/// (shards==1 → caller falls back to the single-thread gDbs[db] dispatch).
public __gshared int function(scope const(ubyte)[] raw, ushort db, ulong clock,
        uint reqShard, void* clientPend, ref ByteBuffer reply) nothrow gShardedApply;

/// Every entry, in log order, on the main thread, before it is applied. False: a
/// transaction whose watched keys changed, which must not run.
public __gshared bool function(const ref RVal cmd, ulong idx) nothrow gLogOrderHook;
/// The state behind those answers, for a snapshot; and what to start from when one
/// is loaded (it may bring a record of its own).
public __gshared void function(ref ByteBuffer) nothrow gLogOrderDump;
public __gshared void function(ulong idx) nothrow gLogOrderReset; /// ditto
/// Apply one entry on this thread's keyspace and do what follows a write.
public __gshared void function(const ref RVal cmd, uint db, ref ByteBuffer reply,
        ref Arena arena, ulong clock) nothrow gApplyHook;
/// A transaction that must not run: the entry without its commands.
private immutable VOID_UNIT = cast(immutable(ubyte)[]) "*1\r\n$5\r\nMULTI\r\n";

/// Sharded snapshot dump / install (server.d): under --shards the keyspace lives
/// in the per-shard partitions, which only their own threads may touch — gDbs is
/// not it. Null when shards == 1 (the gDbs path below is then exact).
/// Around the loading of a snapshot: users it does not have are deleted at the end.
public __gshared void function(bool ended) nothrow gSnapshotUsers;
public __gshared void function(ref ByteBuffer outBuf) nothrow gShardedSnapshotDump;
public __gshared void function(scope const(ubyte)[] data) nothrow gShardedSnapshotLoad;
/// Unsharded: a snapshot has replaced every key.
public __gshared void function() nothrow gKeysReplaced;

/// Who waits for each entry of the log (raft thread only). As big as what is under
/// way needs: clients decide that, and an entry whose place were taken by a later one
/// would never be answered.
private struct WaitTable
{
    import core.stdc.stdlib : calloc, free;

    private Pending** at; // place = index % size; Pending.idx tells whose it is
    private size_t mask;

    @disable this(this);

    private static Pending** make(size_t n) nothrow @nogc @trusted
    {
        auto p = cast(Pending**) calloc(n, (Pending*).sizeof);
        assert(p !is null, "out of memory");
        return p;
    }

    void put(Index idx, Pending* slot) nothrow @nogc @trusted
    {
        slot.idx = idx;
        if (at is null)
        {
            at = make(1 << 10);
            mask = (1 << 10) - 1;
        }
        while (at[idx & mask] !is null)
            grow();
        at[idx & mask] = slot;
    }

    // Twice the size: two entries apart in the old table are apart in this one too.
    private void grow() nothrow @nogc @trusted
    {
        auto n = make((mask + 1) * 2);
        immutable m = mask * 2 + 1;
        foreach (p; at[0 .. mask + 1])
            if (p !is null)
                n[p.idx & m] = p;
        free(at);
        at = n;
        mask = m;
    }

    /// The one waiting for this entry (null: none), who leaves the table.
    Pending* take(Index idx) nothrow @nogc @trusted
    {
        if (at is null)
            return null;
        auto p = at[idx & mask];
        if (p is null || p.idx != idx)
            return null;
        at[idx & mask] = null;
        return p;
    }

    /// Each one waiting for an entry in from..upto leaves, and goes to `dg`.
    void takeRange(Index from, Index upto, scope void delegate(Pending*) nothrow dg) nothrow @trusted
    {
        for (size_t i = 0; at !is null && i <= mask; i++)
        {
            auto p = at[i];
            if (p !is null && p.idx >= from && p.idx <= upto)
            {
                at[i] = null;
                dg(p);
            }
        }
    }
}

unittest
{
    WaitTable t;
    auto ps = new Pending[5000];
    foreach (i; 0 .. 5000)
        t.put(1000 + 3 * i, &ps[i]); // some entries have nobody waiting
    assert(t.take(1001) is null);
    foreach (i; 0 .. 2000)
        assert(t.take(1000 + 3 * i) is &ps[i]);
    assert(t.take(1000) is null);
    size_t n;
    t.takeRange(1000 + 3 * 4000, Index.max, (Pending* p) { n++; assert(p.idx >= 13_000); });
    assert(n == 1000);
    foreach (i; 2000 .. 4000)
        assert(t.take(1000 + 3 * i) is &ps[i]);
    assert(t.take(1000 + 3 * 4000) is null);
    foreach (i; 0 .. 10)
        t.put(1 + i, &ps[i]);
    n = 0;
    t.takeRange(0, 4, (Pending* p) { n++; assert(p.idx <= 4); });
    assert(n == 4 && t.take(4) is null && t.take(5) is &ps[4]);
}

private immutable LOST_LEAD = "-READONLY You can't write against a read only replica.\r\n";

// Max messages drained from one Ready cycle onto the stack (broadcast to a tiny
// cluster + a reply); any excess is simply re-sent next heartbeat.
private enum MSG_CAP = 64;

// Queue capacities (power of two). Sized far above realistic in-flight depth so
// backpressure is essentially never hit under normal load.
private enum PROP_CAP = 1 << 16;
private enum COMMIT_CAP = 1 << 16;
private enum CTL_CAP = 1 << 8;

// commitQ item discriminator (raft loop -> main loop).
private enum CommitKind : uint
{
    apply = 0, // payload = [clock][rawCmd], meta = index, tag = slot|null
    snapshot = 1, // payload = keyspace snapshot, meta = snapshot index
    fail = 2, // tag = slot; proposal rejected (not leader) — wake with error
    membershipAck = 3, // tag = slot, meta = 1/0 result of a membership change
    replay = 4, // like snapshot: this node's own, and all entries after it follow again
}

// ctlQ item discriminator (main loop -> raft loop).
private enum CtlKind : uint
{
    membership = 0, // payload = encoded(members + peers), tag = ack slot
    compact = 1, // payload = keyspace snapshot, meta = applied index to compact to
    replay = 2, // send the snapshot (CommitKind.replay) and the entries once more
}

/// While a write is applied: the connection it came from, if that one tracks (CLIENT
/// TRACKING), else 0.
public ulong gApplyWriter;

// A pending client write. Lives entirely on the main loop: proposeWrite fills
// reqBuf and blocks on `done`; applyLoop fills reply and emits. The raft loop
// only carries the opaque pointer, never dereferencing it.
private struct Pending
{
    ByteBuffer reqBuf; // [clock][rawCmd], stable across the propQ backpressure wait
    ByteBuffer reply;
    LocalManualEvent done;
    Index idx; // log index this proposal was appended at (0 = not yet / control)
    bool ready;
    bool failed; // proposal rejected (leadership lost)
    bool ackResult; // membership-change outcome
    // SHARDED raft only (proposeForClient): the awaiter is NOT this slot but a
    // ShardPending on the client's shard. clientPend != null marks a fire-and-
    // forget propose — applyOne routes the reply to (reqShard, clientPend) via the
    // cross-shard hop and releases the slot; NOBODY blocks on `done`. This is why
    // a sharded write never parks a spawned fiber on a raft slot (the crash).
    uint reqShard;
    void* clientPend;
    ulong writer; // see gApplyWriter
    bool resp3; // the client's protocol: the apply frames the reply in it
    bool write; // a client write not applied (or failed) yet, see unapplied
    bool here; // a script's writes, applied here before they were proposed
    bool orphan; // the one who waited gave up
}

// ---------------------------------------------------------------------------
// Main-loop façade
// ---------------------------------------------------------------------------

/// Hybrid-logical-clock step: the next stamp is the physical clock, floored at
/// the last stamp so it never regresses. NOT `last+1` — that would inflate the
/// clock past real time under load and break the real-time meaning of TTLs and
/// stream IDs. (Raft's log index supplies total order, so no logical counter.)
ulong hlcNext(ulong last, ulong physicalNow) @nogc nothrow pure
{
    return physicalNow < last ? last : physicalNow;
}

final class Replicator
{
    // Boot parameters — set in the ctor, read by the raft thread after start().
    // Stable for the process lifetime (publication happens-before via thread
    // creation), so no synchronization is needed to read them.
    package Config bootCfg;
    package PeerAddress[] bootPeers;
    package ushort raftPort;
    package string logBase;
    package Keyspace* keys;
    // Compress outbound raft frames (LZ4). Set from `raft-compress` before
    // start(); read once by the raft thread when it wires the transport codec.
    package bool compress;
    // Authenticate raft frames (keyed MAC). Set from `raft-secret` before
    // start() (the key is derived on the main thread first); read once by the
    // raft thread when it wires the transport.
    package bool auth;

    // Cross-thread FIFOs.
    package CrossQueue propQ; // main -> raft: proposals
    package CrossQueue ctlQ; // main -> raft: membership / compaction
    package CrossQueue commitQ; // raft -> main: committed entries / snapshots

    // Published status: the raft thread writes, the main loop reads on the hot
    // path (isLeader is checked on every write).
    package shared bool leaderFlag;
    package shared uint leaderIdVal;
    package shared uint answeringPub;
    package shared ulong snapIndexVal;
    // Compaction handshake: raft raises this when the log is safe+worthwhile to
    // compact; the main loop (which owns the keyspace) supplies the snapshot.
    package shared bool compactWanted;
    // Highest index the main loop has applied to the keyspace. Published for the
    // raft loop's compaction policy: it decides how much log is reclaimable (a
    // snapshot can only cover up to what the keyspace has actually applied).
    package shared ulong appliedIndexPub;

    // Members snapshot: rare (RAFT STATUS / membership ops), guarded by a short
    // mutex. membersView is filled and returned on the main loop only.
    private Mutex metaMtx;
    package NodeId[64] membersBuf;
    package size_t membersLen;
    private NodeId[64] membersView;

    // Slot pool (main loop only): slots and their events are allocated on demand
    // as the pool grows, then reused forever — never per write (malloc-backed
    // Vec keeps the free list zero-GC).
    private Vec!(Pending*) freeSlots;
    // Every slot there is. One under way is known only to the queues and the raft
    // thread's malloc'd memory, where the GC does not look: it would take it away.
    private Pending*[] allSlots;

    /// Client writes proposed here and neither applied nor failed yet (main loop
    /// only). A script waits for zero before its first call.
    uint unapplied;
    /// How many were ever proposed here. They are settled in this order, so the last
    /// `unapplied` of them are the ones under way. Main thread only.
    package ulong proposed;
    private LocalManualEvent settledEvt; // one of them was; emitted while somebody waits
    private uint settleWaiters;

    // Applier bookkeeping (main loop only).
    package ulong appliedIndex;
    private ulong lastCompactApplied;

    // Hybrid-logical-clock state (main loop only): the highest timestamp seen so
    // far in the log. Every proposed entry is stamped max(lastClock, wallNow) and
    // apply advances it, so the injected clock is NON-DECREASING in log order even
    // if the leader's wall clock jumps backward (NTP) or a freshly-elected leader
    // has a slightly-behind clock. `max`, not `+1`: it holds flat while real time
    // catches up instead of inflating under throughput, so TTLs / stream IDs keep
    // their real-time meaning. Raft's log index already gives total order, so no
    // logical counter is needed — only this physical monotonic floor.
    private ulong lastClock;

    private shared TaskPool raftPool;
    private __gshared RaftLog openLog; // the raft thread's

    this(Config cfg, PeerAddress[] peers, ushort raftPort, string logBase, Keyspace* keys)
    {
        this.bootCfg = cfg;
        this.bootPeers = peers;
        this.raftPort = raftPort;
        this.logBase = logBase;
        this.keys = keys;
        metaMtx = new Mutex;
        propQ = new CrossQueue(PROP_CAP);
        ctlQ = new CrossQueue(CTL_CAP);
        commitQ = new CrossQueue(COMMIT_CAP);
    }

    void start()
    {
        // Main-loop applier: drains committed entries into the keyspace.
        runTask(() nothrow { applyLoop(); });
        // Dedicated single-thread event loop for consensus. Its task reads the
        // __gshared gReplicator (this) for the queues and boot params.
        raftPool = new shared TaskPool(1, "raft");
        raftPool.runTaskH(&raftEntry);
    }

    /// Stop and join the raft worker thread. Like the Lua pool, this is a
    /// NON-daemon thread running an infinite event loop, so without terminating
    /// it druntime blocks on it when main() returns (slow/hung SIGTERM). Call
    /// once at shutdown, after the main event loop has returned.
    void stop() nothrow
    {
        if (raftPool is null)
            return;
        if (openLog !is null)
            openLog.stopSync(); // its thread would wake a loop that is gone
        try
            (cast(TaskPool) raftPool).terminate();
        catch (Exception)
        {
        }
    }

    // --- status (main loop reads) ---

    @property bool isLeader() @nogc nothrow
    {
        return atomicLoad(leaderFlag);
    }

    /// Of a leader: how many of the others answer it.
    @property uint answering() @nogc nothrow
    {
        return atomicLoad(answeringPub);
    }

    /// Whether there is a leader, and where, if it was named at the start.
    void leaderHost(out const(char)[] host, out bool known) @nogc nothrow
    {
        immutable id = atomicLoad(leaderIdVal);
        known = id != 0;
        foreach (ref p; bootPeers)
            if (known && p.id == id)
                host = p.host;
    }

    @property ulong currentTerm() @nogc nothrow
    {
        return atomicLoad(termPub);
    }

    @property NodeId leaderId() nothrow
    {
        return cast(NodeId) atomicLoad(leaderIdVal);
    }

    @property Index snapshotIndex() nothrow
    {
        return cast(Index) atomicLoad(snapIndexVal);
    }

    /// Current voting members (for RAFT STATUS / membership ops). Copies the
    /// published snapshot into a main-loop-owned view and returns a slice of it.
    const(NodeId)[] members() nothrow
    {
        size_t n;
        {
            metaMtx.lock_nothrow();
            scope (exit)
                metaMtx.unlock_nothrow();
            n = membersLen;
            foreach (i; 0 .. n)
                membersView[i] = membersBuf[i];
        }
        return membersView[0 .. n];
    }

    // --- pending-slot pool (main loop only) ---

    private Pending* acquireSlot() nothrow
    {
        Pending* p;
        if (freeSlots.length)
        {
            auto s = freeSlots[];
            p = s[s.length - 1];
            freeSlots.popBack();
        }
        else
        {
            p = new Pending; // GC: one-time as the pool grows, then reused
            allSlots ~= p;
            p.done = createManualEvent();
        }
        p.ready = false;
        p.failed = false;
        p.ackResult = false;
        p.here = false;
        p.orphan = false;
        p.idx = 0; // set when proposed; a reused slot must not carry a stale index
        p.reqShard = 0;
        p.writer = 0;
        p.resp3 = false;
        p.clientPend = null; // default: an awaited slot (proposeAsync), not fire-and-forget
        p.reply.clear();
        return p;
    }

    private void releaseSlot(Pending* p) nothrow
    {
        freeSlots.put(p);
    }

    // --- client write: propose [clock][rawCmd], await commit+apply ---

    /// The longest command the log takes: its entry travels to the followers in one frame.
    enum size_t MAX_COMMAND = MAX_FRAME - FRAME_ROOM;
    enum TOO_BIG = "ERR command too large for the replication log (64 MB at most)";

    /// Fire a write WITHOUT waiting; returns an opaque handle, or null if this
    /// node is not the leader (caller redirects). Lets a connection pipeline its
    /// consecutive writes: proposeAsync them all, then awaitWrite each in order.
    /// The handle MUST be passed to awaitWrite exactly once (to reap the reply
    /// and release the slot).
    void* proposeAsync(scope const(ubyte)[] rawCmd, ulong clock, ushort db, ulong writer = 0) nothrow
    {
        if (!atomicLoad(leaderFlag))
            return null;
        if (rawCmd.length > MAX_COMMAND)
        {
            auto refused = acquireSlot();
            repError(refused.reply, TOO_BIG);
            refused.ready = true;
            return cast(void*) refused;
        }
        // HLC: floor the entry timestamp at the highest we've stamped/applied so
        // the injected clock never regresses in log order (NTP skew / new leader).
        clock = hlcNext(lastClock, clock);
        lastClock = clock;
        auto slot = acquireSlot();
        // entry payload = 8-byte clock header + 2-byte db index + raw command
        // bytes, built into the slot's own buffer so it stays valid across a
        // backpressure wait. The db index routes the apply to gDbs[db] (multi-db).
        slot.resp3 = gRespProto >= 3;
        slot.writer = writer;
        slot.reqBuf.clear();
        ubyte[10] hdr = void;
        foreach (i; 0 .. 8)
            hdr[i] = cast(ubyte)(clock >> (8 * i));
        hdr[8] = cast(ubyte) db;
        hdr[9] = cast(ubyte)(db >> 8);
        slot.reqBuf.append(hdr[]);
        slot.reqBuf.append(rawCmd);
        slot.write = true;
        unapplied++;
        proposed++;
        propQ.put(slot.reqBuf.data, cast(void*) slot, 0, CommitKind.apply);
        sent++;
        return cast(void*) slot;
    }

    /// Wait for a proposeAsync handle to commit+apply, append its reply, release
    /// the slot. Returns false when the proposal was rejected (leadership lost in
    /// flight) — the caller redirects.
    bool awaitWrite(void* handle, ref ByteBuffer o)
    {
        auto slot = cast(Pending*) handle;
        while (!slot.ready)
        {
            auto ec = slot.done.emitCount;
            if (slot.ready)
                break;
            slot.done.wait(ec);
        }
        auto failed = slot.failed;
        if (!failed)
            o.append(slot.reply.data);
        releaseSlot(slot);
        return !failed;
    }

    /// Synchronous write (used inside MULTI/EXEC and by non-pipelined callers).
    /// Returns false when this node is not the leader or the proposal is rejected
    /// because leadership was lost in flight.
    bool proposeWrite(scope const(ubyte)[] rawCmd, ulong clock, ushort db, ref ByteBuffer o, ulong writer = 0)
    {
        auto h = proposeAsync(rawCmd, clock, db, writer);
        if (h is null)
            return false;
        return awaitWrite(h, o);
    }

    /// SHARDED raft client write — FIRE and forget the raft slot. The awaiter is a
    /// ShardPending on shard `reqShard` (the client's shard); on apply, gShardedApply
    /// routes the reply straight there and releases this slot. NOTHING blocks on the
    /// slot's `done`, so no per-write fiber ever parks on a raft slot (which corrupts
    /// vibe's thread-local waiter list under load). On a non-leader the caller must
    /// reply READONLY itself (this returns false without proposing). `clientPend` is
    /// carried opaquely to the apply and back to the client's drain.
    bool proposeForClient(scope const(ubyte)[] rawCmd, ulong clock, ushort db,
            uint reqShard, void* clientPend, bool resp3, ulong writer = 0) nothrow
    {
        if (!atomicLoad(leaderFlag))
            return false;
        clock = hlcNext(lastClock, clock);
        lastClock = clock;
        auto slot = acquireSlot();
        slot.reqShard = reqShard;
        slot.clientPend = clientPend;
        slot.resp3 = resp3;
        slot.writer = writer;
        slot.reqBuf.clear();
        ubyte[10] hdr = void;
        foreach (i; 0 .. 8)
            hdr[i] = cast(ubyte)(clock >> (8 * i));
        hdr[8] = cast(ubyte) db;
        hdr[9] = cast(ubyte)(db >> 8);
        slot.reqBuf.append(hdr[]);
        slot.reqBuf.append(rawCmd);
        slot.write = true;
        unapplied++;
        proposed++;
        // Never wait here: this is the fiber that takes the other shards' messages, and
        // the raft thread may be waiting for what they answer to.
        if (!backlogRuns && propQ.tryPut(slot.reqBuf.data, cast(void*) slot, 0, CommitKind.apply))
        {
            sent++;
            propQ.nudge();
        }
        else
        {
            backlog.put(slot);
            if (!backlogRuns)
            {
                backlogRuns = true;
                try
                    runTask(&sendBacklog); // (a closure would be allocated on every call)
                catch (Exception)
                    assert(false, "raft: no fiber for the backlog");
            }
        }
        return true;
    }

    // Proposals the queue had no room for, in order. While there are any, a fiber
    // sends them, and new ones line up behind.
    private Vec!(Pending*) backlog;
    private bool backlogRuns;

    private void sendBacklog() nothrow
    {
        import std.algorithm.mutation : swap;

        Vec!(Pending*) now;
        while (backlog.length)
        {
            now.clear();
            swap(now, backlog);
            foreach (slot; now[])
            {
                propQ.put(slot.reqBuf.data, cast(void*) slot, 0, CommitKind.apply);
                sent++;
            }
        }
        backlogRuns = false;
    }

    /// Fire-and-forget propose of a SERVER-originated write — an expiry or
    /// eviction DEL that no client awaits. Only the LEADER proposes; the commit
    /// applies it on every node, so the deletion is ONE agreed truth in the log
    /// instead of a per-node decision (no ontological fork). The cross-queue
    /// copies the payload, so no per-proposal slot is needed (tag=null => the
    /// apply path just runs it, no reply). No-op on a follower. HLC-stamped like
    /// proposeAsync so the injected clock stays monotonic.
    /// Returns true iff the DEL was ENQUEUED (leader + room in the queue). The
    /// caller (expiry reap) must delete the key locally ONLY when this is true —
    /// if the propose was dropped, deleting locally without propagating would
    /// leave followers holding a key the leader removed (a fork). A dropped DEL
    /// means the key stays (reads nil) and is re-proposed on the next access.
    bool proposeServerWrite(scope const(ubyte)[] rawCmd, ushort db) @nogc nothrow
    {
        if (!atomicLoad(leaderFlag))
            return false;
        if (ahead) // after the script's own (see scriptBegin)
        {
            immutable uint n = cast(uint) rawCmd.length;
            later.append((&n)[0 .. 1]);
            later.append((&db)[0 .. 1]);
            later.append(rawCmd);
            return true;
        }
        import dreads.stream : nowMs;

        static ByteBuffer sbuf; // main-loop-only scratch; the queue copies it out
        sbuf.clear();
        immutable clock = hlcNext(lastClock, nowMs());
        lastClock = clock;
        ubyte[10] hdr = void;
        foreach (i; 0 .. 8)
            hdr[i] = cast(ubyte)(clock >> (8 * i));
        hdr[8] = cast(ubyte) db;
        hdr[9] = cast(ubyte)(db >> 8);
        sbuf.append(hdr[]);
        sbuf.append(rawCmd);
        // Non-blocking + no consumer wake (both forbidden on the @nogc data path:
        // yielding would suspend a command mid-lookup; the event emit isn't @nogc).
        // A full queue drops the DEL (returns false) — the caller then keeps the
        // key (reads nil) and re-proposes next access. The parked consumer is
        // woken by nudgeProposals() on the timer. tag=null => no reply slot.
        if (!propQ.tryPut(sbuf.data, null, 0, CommitKind.apply))
            return false;
        sent++;
        return true;
    }

    // SCRIPTS. A script on the leader runs on the keyspace itself, ahead of the log, and
    // its writes go into the log as one transaction when it ends. For the other nodes to
    // get the same result, what runs here must stand at the same place as in the log: it
    // begins once everything in the log is applied, and nothing else goes in before its
    // own entry. If that entry is lost (another leader), this node takes its snapshot and
    // its log again.

    private ulong sent; // proposals handed to the raft thread...
    private shared ulong takenPub; // ...and those it has put in its log or refused
    private shared ulong lastIndexPub;
    private shared ulong termPub;
    private bool ahead; // from scriptBegin to scriptEnd
    private bool settling; // a script's entry is on its way
    private ulong aheadTerm;
    private ByteBuffer later; // [u32 length][u16 db][command] of the server's own writes

    /// Everything that was proposed or was in the log is applied: a script may begin.
    /// False: not yet, ask again (after waiting: the main thread does it).
    bool scriptBegin() nothrow
    {
        immutable term = atomicLoad(termPub);
        if (backlogRuns || backlog.length || atomicLoad(takenPub) != sent || compacting
                || appliedIndex < atomicLoad(lastIndexPub))
            return false;
        aheadTerm = term;
        ahead = true;
        return true;
    }

    // A script gave up waiting for the log, which stood here (0: none did). As long as it
    // does not move there is no majority, and those behind it need not wait as long, one
    // after the other.
    private ulong stuckAt;

    long scriptPatience(long maxMs) const nothrow @nogc
    {
        return stuckAt != 0 && stuckAt == appliedIndex && maxMs > 100 ? 100 : maxMs;
    }

    void scriptGaveUp() nothrow @nogc
    {
        stuckAt = appliedIndex;
    }

    void scriptEnd() nothrow
    {
        endAsked = settling;
        if (!ahead || settling)
            return;
        ahead = false;
        if (later.length == 0)
            return;
        import std.algorithm.mutation : swap;

        static ByteBuffer now;
        now.clear();
        swap(now, later);
        auto d = now.data;
        while (d.length > 6)
        {
            immutable n = *cast(const(uint)*) d.ptr;
            cast(void) proposeServerWrite(d[6 .. 6 + n], *cast(const(ushort)*)(d.ptr + 4));
            d = d[6 + n .. $];
        }
        propQ.nudge();
    }

    /// The writes of a script, which this node has already done with this clock: put them
    /// in the log and wait until they are committed. False: they are not, after `maxMs` or
    /// for good, and the keyspace is again what the log says. (After `maxMs` they may
    /// still be committed later, like any write whose client gave up.)
    bool scriptCommit(scope const(ubyte)[] rawCmd, ulong clock, ushort db, long maxMs) nothrow
    {
        bool gaveUp;
        settling = true;
        scope (exit)
        {
            settling = false;
            if (endAsked)
                scriptEnd();
        }
        try
        {
            if (ahead)
            {
                auto slot = acquireSlot();
                slot.here = true;
                slot.reqBuf.clear();
                ubyte[10] hdr = void;
                foreach (i; 0 .. 8)
                    hdr[i] = cast(ubyte)(clock >> (8 * i));
                hdr[8] = cast(ubyte) db;
                hdr[9] = cast(ubyte)(db >> 8);
                slot.reqBuf.append(hdr[]);
                slot.reqBuf.append(rawCmd);
                slot.write = true;
                unapplied++;
                proposed++;
                propQ.put(slot.reqBuf.data, cast(void*) slot, aheadTerm, CommitKind.apply);
                sent++;
                immutable t0 = MonoTime.currTime;
                while (!slot.ready)
                {
                    immutable ec = slot.done.emitCount;
                    immutable left = maxMs.msecs - (MonoTime.currTime - t0);
                    if (slot.ready || left <= 0.msecs)
                        break;
                    slot.done.wait(left, ec);
                }
                if (slot.ready)
                {
                    immutable lost = slot.failed;
                    releaseSlot(slot);
                    if (!lost)
                        return true;
                }
                else
                {
                    gaveUp = true;
                    slot.here = false; // should it still come, it is a write like others
                    slot.orphan = true;
                }
            }
            if (!undoing)
                undoFrom();
            auto slot = acquireSlot();
            redone = slot;
            ctlQ.put(null, null, 0, CtlKind.replay);
            static ByteBuffer none;
            cast(void) awaitWrite(cast(void*) slot, none);
            if (gaveUp)
                scriptGaveUp();
        }
        catch (Exception)
            assert(false, "raft: a script's writes can neither be logged nor undone");
        return false;
    }

    // UNDO. From the loss on, what comes from the raft thread is thrown away, up to the
    // snapshot that `replay` sends: all of it comes again behind that one. What a script
    // cannot have changed (scripts, functions, users) is not done twice, and must not be:
    // the thread that loads scripts is the one that waits here.
    private bool undoing;
    private ulong redoUpto; // where the keyspace stood
    private Pending* redone; // woken when it is there again
    private bool endAsked;

    private void undoFrom() nothrow
    {
        undoing = true;
        redoUpto = appliedIndex;
    }

    private void redoneAt(ulong idx) nothrow
    {
        if (redone is null || undoing || idx < redoUpto)
            return;
        auto slot = redone;
        redone = null;
        wakeSlot(slot, false, false);
    }

    private static bool notKeys(const ref RVal cmd) nothrow
    {
        import dreads.commands : eqIC = eqICKeyword;

        if (cmd.type != RType.Array || cmd.arr.length == 0)
            return false;
        auto n = cmd.arr[0].str;
        return eqIC(n, "SCRIPT") || eqIC(n, "FUNCTION") || eqIC(n, "ACL");
    }

    /// The snapshot of this node's own past, without what is still in place.
    private const(ubyte)[] onlyKeys(return scope const(ubyte)[] data, ref Arena arena) nothrow
    {
        static ByteBuffer kept;
        kept.clear();
        size_t pos = 0;
        while (pos < data.length)
        {
            immutable at = pos;
            RVal cmd;
            arena.reset();
            if (parseCommand(data, pos, arena, cmd) != ParseStatus.ok)
                break;
            if (!notKeys(cmd))
                kept.append(data[at .. pos]);
        }
        arena.reset();
        return kept.data;
    }

    /// Wake the proposal consumer to drain expiry/eviction DELs enqueued via the
    /// @nogc tryPut path (which skips the wake). Called from the periodic timer.
    void nudgeProposals() nothrow
    {
        propQ.nudge();
    }

    /// Leader-only membership change: adds the peer addresses so we can reach
    /// them, then proposes a joint config to the target member set. Blocks for
    /// the raft loop's result.
    bool changeMembership(scope const(NodeId)[] newMembers, scope const(PeerAddress)[] newPeers)
    {
        auto slot = acquireSlot();
        slot.reqBuf.clear();
        encodeMembership(slot.reqBuf, newMembers, newPeers);
        ctlQ.put(slot.reqBuf.data, cast(void*) slot, 0, CtlKind.membership);
        while (!slot.ready)
        {
            auto ec = slot.done.emitCount;
            if (slot.ready)
                break;
            slot.done.wait(ec);
        }
        auto ok = slot.ackResult;
        releaseSlot(slot);
        return ok;
    }

    /// Forces log compaction now (RAFT COMPACT / ops): dumps the keyspace at the
    /// current applied index and hands it to the raft loop to discard the
    /// covered entries. Main thread only.
    void forceCompact()
    {
        if (appliedIndex == 0)
            return;
        while (applying || compacting || ahead)
            sleep(1.msecs);
        sendCompaction();
    }

    // Main thread. A dump of several shards takes a while, and says it is the state at
    // appliedIndex: nothing may be applied meanwhile, or a restart would miss those
    // entries or run them twice.
    private bool applying;
    private bool compacting;

    // --- main-loop applier ---

    // Drains committed entries from the raft loop and applies them to the
    // keyspace in log order (single consumer => sequential apply, as Raft
    // requires). Reused thread-locals keep it allocation-free per entry.
    private void applyLoop() nothrow
    {
        import dreads.hold : scriptHoldWait, tHoldApply;

        static Arena arena;
        static ByteBuffer reply;
        static ByteBuffer payload;
        while (true)
        {
            try
            {
                commitQ.waitData();
                void* tag;
                ulong meta;
                uint kind;
                while (commitQ.take(payload, tag, meta, kind))
                {
                    // a script reading on a follower: the log waits for its end
                    while (tHoldApply)
                        scriptHoldWait();
                    while (compacting)
                        sleep(1.msecs);
                    applying = true;
                    scope (exit)
                        applying = false;
                    final switch (cast(CommitKind) kind)
                    {
                    case CommitKind.apply:
                        if (undoing)
                        {
                            if (tag !is null) // scriptCommit's, and it gave up
                                wakeSlot(cast(Pending*) tag, true, false);
                            break;
                        }
                        applyOne(payload.data, tag, meta, arena, reply);
                        appliedIndex = meta;
                        redoneAt(meta);
                        break;
                    case CommitKind.snapshot:
                    case CommitKind.replay:
                        if (undoing && kind == CommitKind.snapshot)
                            break; // the replay brings it
                        undoing = false;
                        immutable past = redone !is null && meta <= redoUpto;
                        if (!past)
                            redoneAt(meta); // first: this one may bring scripts to load
                        if (gLogOrderReset !is null)
                            gLogOrderReset(meta);
                        loadSnapshot(past ? onlyKeys(payload.data, arena) : payload.data, arena, reply);
                        appliedIndex = meta;
                        redoneAt(meta);
                        break;
                    case CommitKind.fail:
                        if (tag !is null && (cast(Pending*) tag).here)
                            undoFrom();
                        if (tag !is null)
                            wakeSlot(cast(Pending*) tag, true, false);
                        break;
                    case CommitKind.membershipAck:
                        if (tag !is null)
                            wakeSlot(cast(Pending*) tag, false, meta != 0);
                        break;
                    }
                }
                atomicStore(appliedIndexPub, appliedIndex); // for the compaction policy
                maybeCompact();
            }
            catch (Exception)
            {
            }
        }
    }

    private void settled(Pending* slot) nothrow
    {
        if (slot.write)
        {
            slot.write = false;
            unapplied--;
            if (settleWaiters)
                settledEvt.emit();
        }
    }

    /// (main thread) Until the first `upTo` proposals of this node are settled, or a
    /// second has gone: without a majority they are not.
    package void awaitSettled(ulong upTo) nothrow
    {
        if (!settledEvt)
            settledEvt = createManualEvent();
        settleWaiters++;
        scope (exit)
            settleWaiters--;
        immutable end = MonoTime.currTime + 1.seconds;
        for (;;)
        {
            immutable ec = settledEvt.emitCount;
            if (proposed - unapplied >= upTo)
                return;
            immutable left = end - MonoTime.currTime;
            if (left <= 0.seconds)
                return;
            cast(void) settledEvt.waitUninterruptible(left, ec);
        }
    }

    private void wakeSlot(Pending* slot, bool failed, bool ackResult) nothrow
    {
        settled(slot);
        if (slot.clientPend !is null) // the one who waits is on another shard
        {
            import dreads.shard : shardReply;

            shardReply(slot.reqShard, cast(const(ubyte)[]) LOST_LEAD, slot.clientPend);
            releaseSlot(slot);
            return;
        }
        if (slot.orphan)
            return releaseSlot(slot);
        slot.failed = failed;
        slot.ackResult = ackResult;
        slot.ready = true;
        slot.done.emit();
    }

    // Apply one committed [clock:8][db:2][rawCmd] entry to the keyspace,
    // resolving it against its logged clock and routing to its logged db;
    // fill the reply slot for a locally-proposed one.
    private void applyOne(scope const(ubyte)[] p, void* tag, ulong idx, ref Arena arena, ref ByteBuffer reply) nothrow
    {
        if (p == NOOP_PAYLOAD || p.length < 10)
        {
            if (tag !is null) // a NOOP with a slot shouldn't happen, but never hang
                wakeSlot(cast(Pending*) tag, false, false);
            return;
        }
        ulong clock = 0;
        foreach (i; 0 .. 8)
            clock |= cast(ulong) p[i] << (8 * i);
        // HLC: track the highest applied timestamp so a node promoted to leader
        // keeps stamping monotonically from where the committed log left off.
        lastClock = hlcNext(lastClock, clock);
        size_t db = cast(size_t)(p[8] | (cast(uint) p[9] << 8));
        if (db >= NUM_DBS)
            db = 0; // corrupt index — never index out of bounds
        auto raw = cast(const(ubyte)[]) p[10 .. $];

        arena.reset();
        reply.clear();
        RVal cmd;
        size_t pos = 0;
        if (parseCommand(raw, pos, arena, cmd) != ParseStatus.ok)
        {
            if (tag !is null)
                wakeSlot(cast(Pending*) tag, false, false);
            return;
        }
        if (gLogOrderHook !is null && !gLogOrderHook(cmd, idx))
        {
            raw = VOID_UNIT;
            pos = 0;
            cast(void) parseCommand(raw, pos, arena, cmd);
        }
        if (tag !is null && (cast(Pending*) tag).here) // done already
        {
            (cast(Pending*) tag).reply.clear();
            return wakeSlot(cast(Pending*) tag, false, false);
        }
        if (redone !is null && idx <= redoUpto && notKeys(cmd))
            return; // (nobody waits for it: it was answered the first time)
        if (forLua(cmd))
        {
            if (tag !is null)
                settled(cast(Pending*) tag);
            return luaLater(raw, cast(Pending*) tag);
        }
        import dreads.commands : dispatch;

        // Mark the deterministic re-execution window: a lazy expiry fired here
        // reaps locally on EVERY node (same injected clock), so it must delete
        // in place and NOT propose a fresh DEL (which would be ordered after this
        // very command). Live reads run with gApplying=false → the reap hook
        // routes their expiry through the leader instead.
        auto slot = cast(Pending*) tag;
        immutable uint reqShard = slot ? slot.reqShard : 0;
        void* clientPend = slot ? slot.clientPend : null;

        // the reply goes to the client that sent this, not to the last one served
        immutable savedProto = gRespProto;
        gRespProto = slot !is null && slot.resp3 ? 3 : 2;
        gApplyWriter = slot !is null ? slot.writer : 0;
        scope (exit)
        {
            gRespProto = savedProto;
            gApplyWriter = 0;
        }

        // Sharded: route the committed command to the shard owning its key and
        // apply it THERE with this injected clock (the AOF's per-shard routing).
        // The apply loop NEVER blocks — a remote key is fired to its owner, which
        // delivers the reply straight to the client's ShardPending (reqShard,
        // clientPend). Standalone / shards==1: the single-thread gDbs[db] dispatch.
        immutable r = (gShardedApply is null) ? 0
            : gShardedApply(raw, cast(ushort) db, clock, reqShard, clientPend, reply);
        if (r == 0 && gApplyHook !is null)
            gApplyHook(cmd, cast(uint) db, reply, arena, clock);
        else if (r == 0)
        {
            gApplying = true;
            dispatch(cmd, gDbs[db], reply, arena, clock); // injected clock, routed db
            gApplying = false;
        }
        if (slot is null)
            return; // follower / server write: nobody to ack
        if (clientPend !is null)
        {
            // sharded client write: the reply was routed to the client's
            // ShardPending by the hook; the raft slot has no awaiter — free it.
            settled(slot);
            releaseSlot(slot);
            return;
        }
        // shards==1 client write (proposeAsync): the connection fiber awaits here.
        slot.reply.clear();
        slot.reply.append(reply.data);
        wakeSlot(slot, false, false);
    }

    // SCRIPT and FUNCTION are the Lua thread's work, and what runs there may be a script
    // that waits for the log: the apply loop must not wait for it. A fiber hands them
    // over in their order, and answers.
    private static struct ForLua
    {
        ubyte[] raw; // malloc
        Pending* slot;
    }

    private Vector!ForLua luaWork;
    private size_t luaNext;
    private bool luaRuns;

    /// SCRIPT or FUNCTION?
    static bool forLua(const ref RVal cmd) nothrow
    {
        import dreads.commands : eqIC = eqICKeyword;

        return notKeys(cmd) && !eqIC(cmd.arr[0].str, "ACL");
    }

    /// Have the Lua thread run this, after those before it; `slot` (or null) is answered.
    void luaLater(scope const(ubyte)[] raw, Pending* slot = null) nothrow
    {
        import core.stdc.stdlib : malloc;

        auto m = cast(ubyte*) malloc(raw.length);
        assert(m !is null, "out of memory");
        m[0 .. raw.length] = raw[];
        luaWork.put(ForLua(m[0 .. raw.length], slot));
        if (luaRuns)
            return;
        luaRuns = true;
        try
            runTask(&luaLoop);
        catch (Exception)
            assert(false, "raft: no fiber for the scripts");
    }

    private void luaLoop() nothrow
    {
        import core.stdc.stdlib : free;
        import dreads.commands : dispatch;
        import dreads.shard : shardReply;

        Arena arena;
        ByteBuffer reply;
        while (luaNext < luaWork.length)
        {
            auto w = luaWork[luaNext++];
            RVal cmd;
            size_t pos = 0;
            arena.reset();
            reply.clear();
            gRespProto = w.slot !is null && w.slot.resp3 ? 3 : 2;
            if (parseCommand(w.raw, pos, arena, cmd) == ParseStatus.ok)
                dispatch(cmd, gDbs[0], reply, arena, 0);
            free(w.raw.ptr);
            if (w.slot is null)
                continue;
            if (w.slot.clientPend !is null)
            {
                shardReply(w.slot.reqShard, reply.data, w.slot.clientPend);
                releaseSlot(w.slot);
                continue;
            }
            w.slot.reply.clear();
            w.slot.reply.append(reply.data);
            wakeSlot(w.slot, false, false);
        }
        luaWork.clear();
        luaNext = 0;
        luaRuns = false;
    }

    /// Replaces the keyspace with a snapshot (a canonical command dump).
    private void loadSnapshot(scope const(ubyte)[] data, ref Arena arena, ref ByteBuffer sink) nothrow
    {
        if (gSnapshotUsers !is null)
            gSnapshotUsers(false);
        loadCommands(data, arena, sink);
        if (gSnapshotUsers !is null)
            gSnapshotUsers(true);
    }

    private void loadCommands(scope const(ubyte)[] data, ref Arena arena, ref ByteBuffer sink) nothrow
    {
        if (gShardedSnapshotLoad !is null)
        {
            gShardedSnapshotLoad(data);
            return;
        }
        scope (exit)
            if (gKeysReplaced !is null)
                gKeysReplaced();
        try
        {
            foreach (ref d; gDbs) // a snapshot is authoritative for EVERY db
                d.clear();
            {
                import dreads.ftindex : ftDropAllLocal;

                ftDropAllLocal(); // the snapshot carries the Search definitions
            }
            import dreads.commands : dispatch;
            import dreads.aof : aofIsSelect;

            import dreads.aof : LogLoad;

            auto loads = LogLoad(true);
            auto curKs = keys; // a `SELECT <n>` re-points into gDbs
            size_t pos = 0;
            while (pos < data.length)
            {
                immutable at = pos;
                RVal cmd;
                if (parseCommand(data, pos, arena, cmd) != ParseStatus.ok)
                    break;
                if (forLua(cmd))
                {
                    luaLater(data[at .. pos]);
                    arena.reset();
                    continue;
                }
                int selDb;
                if (aofIsSelect(cmd, selDb))
                {
                    curKs = &gDbs[selDb];
                    continue;
                }
                sink.clear();
                dispatch(cmd, *curKs, sink, arena);
                arena.reset();
            }
        }
        catch (Exception)
        {
        }
    }

    // If the raft loop signalled it wants a compaction and we have applied new
    // entries since the last one, dump the keyspace at the applied index and
    // hand it over. The keyspace is ours (main loop), so only we can snapshot.
    private void maybeCompact() nothrow
    {
        if (!atomicLoad(compactWanted))
            return;
        // (ahead: not the state at appliedIndex; luaRuns: nor are the scripts and functions)
        if (appliedIndex <= lastCompactApplied || compacting || ahead || luaRuns)
            return;
        try
            sendCompaction();
        catch (Exception)
        {
        }
        atomicStore(compactWanted, false); // raft re-raises if still oversized
    }

    private void sendCompaction()
    {
        import dreads.aof : dumpAllKeyspaces;

        import dreads.acl : aclDumpUsers;

        compacting = true;
        scope (exit)
            compacting = false;

        static ByteBuffer dump;
        dump.clear();
        if (gShardedSnapshotDump !is null)
            gShardedSnapshotDump(dump); // every shard's partition, dumped on its own thread
        else
        {
            import dreads.ftindex : ftDumpDefs;

            dumpAllKeyspaces(dump); // every non-empty db, SELECT-framed
            ftDumpDefs(dump); // Search definitions, after the data they index
        }
        aclDumpUsers(dump); // global ACL registry rides in the snapshot too
        {
            // script cache too (persist-scripts): a learner catching up from a
            // snapshot must answer EVALSHA — the failover story end to end
            import dreads.scripting : functionDumpAll, gScriptPersist, scriptDumpAll;

            if (gScriptPersist)
                scriptDumpAll(dump);
            repArrayHeader(dump, 2); // who loads this may have others
            repBulk(dump, "FUNCTION");
            repBulk(dump, "FLUSH");
            functionDumpAll(dump);
        }
        if (gLogOrderDump !is null)
            gLogOrderDump(dump);
        ctlQ.put(dump.data, null, appliedIndex, CtlKind.compact);
        lastCompactApplied = appliedIndex;
    }

    // Entry point on the dedicated raft thread. Constructs the worker (whose
    // node/transport/log are thus affine to this thread) and runs it forever.
    private static void raftEntry() nothrow
    {
        // Route THIS thread's allocations to the reserved raft slot: the raft
        // worker allocates ConnAllocator buffers off every shard thread, and slot
        // 0 (the main thread / shard 0) has no lock — sharing it corrupts the
        // freelist under commit load. shardInit keeps this slot clear of shards.
        import dreads.alloc : gAllocShard, setAllocShard, RAFT_ALLOC_SLOT;

        setAllocShard(RAFT_ALLOC_SLOT);
        try
        {
            auto w = new RaftWorker(gReplicator);
            w.run();
        }
        catch (Exception e)
        {
            // Without this thread no write would ever be answered.
            import dreads.listen : cannotListen;

            cannotListen("any address, raft", gReplicator.raftPort, e);
        }
    }
}

// ---------------------------------------------------------------------------
// Raft-thread worker — owns the node, transport and log; never touches gKeys.
// ---------------------------------------------------------------------------

private final class RaftWorker
{
    private Replicator rep;
    private RaftLog log;
    private RaftNode* node;
    private VibeTransport transport;
    private TaskMutex nodeMtx; // serialises node access across this thread's fibers
    private WaitTable waiting;

    this(Replicator rep)
    {
        this.rep = rep;
    }

    void run()
    {
        log = RaftLog.open(rep.logBase);
        assert(log !is null, "cannot open raft log");
        log.enableAsyncDurability();
        rep.openLog = log;
        // A stored snapshot is "committed and applied state" to the raft node
        // (lastApplied = snapshotIndex) — but the KEYSPACE starts empty: hand it
        // to the applier first, before any later entry, or everything it covered
        // was lost on restart (only post-compaction entries were re-applied).
        if (log.snapshotData.length)
            rep.commitQ.put(log.snapshotData, null, cast(ulong) log.snapshotIndex,
                    CommitKind.snapshot);
        node = new RaftNode(rep.bootCfg, log);
        transport = new VibeTransport(rep.bootCfg.self, rep.bootPeers);
        transport.setHandler(&onWire);
        // Optional LZ4 wire compression. Always install the decompressor so we
        // understand a compressing peer even when our own outbound is plaintext
        // (rolling config change); the compressor is installed only when the
        // `raft-compress` flag is on. dreads owns liblz4 — draft stays codec-free.
        {
            import dreads.lz4 : lz4Compress, lz4Decompress;

            transport.setCompression(rep.compress ? &lz4Compress : null, &lz4Decompress);
        }
        // Optional keyed-MAC authentication of the wire (raft-secret). The key
        // was derived on the main thread before start(); here we just install
        // the sign/verify hooks. dreads owns libsodium — draft stays crypto-free.
        if (rep.auth)
        {
            import dreads.mac : raftSign, raftVerify;

            transport.setAuth(&raftSign, &raftVerify);
        }
        nodeMtx = new TaskMutex;
        transport.start(rep.raftPort);
        cast(void) setTimer(20.msecs, () @trusted nothrow { onTick(); }, true);
        persistEvt = createManualEvent();
        runTask(() nothrow { persistLoop(); });
        runTask(() nothrow { ctlLoop(); });
        proposalLoop(); // never returns: this fiber IS the group-commit drainer
    }

    // Group-commit: drain every queued proposal, append them all, then flush +
    // replicate in one cycle. Turns N concurrent per-write round-trips into one
    // batched broadcast (throughput), and the dedicated loop keeps ack-handling
    // punctual regardless of client load (stability).
    private void proposalLoop() nothrow
    {
        static ByteBuffer buf;
        Vec!(Pending*) failed;
        while (true)
        {
            try
            {
                rep.propQ.waitData();
                // One batch at a time on its way to the disk: what comes meanwhile makes
                // the next one, and the followers sync once for all of it.
                while (persisting)
                {
                    immutable ec = persistEvt.emitCount;
                    if (persisting)
                        persistEvt.waitUninterruptible(ec);
                }
                failed.clear();
                {
                    nodeMtx.lock();
                    scope (exit)
                        nodeMtx.unlock();
                    void* tag;
                    ulong meta;
                    uint kind;
                    ulong n = 0;
                    log.hold(); // (all of them: one sync)
                    scope (failure)
                        log.release();
                    // (no more than so many: who fills the queue as fast as this empties it would keep
                    // the batch from its end, and the leader from being heard)
                    while (n < PROP_CAP / 4 && rep.propQ.take(buf, tag, meta, kind))
                    {
                        n++;
                        // (meta: a script's writes, good for that term only)
                        auto idx = meta != 0 && meta != log.currentTerm ? 0 : node.proposeLocal(buf.data);
                        // tag == null is a SERVER-originated fire-and-forget write
                        // (an expiry/eviction DEL, proposeServerWrite): no client
                        // slot to track, reply, or fail — just replicate it.
                        if (idx == 0)
                        {
                            if (tag !is null)
                                failed.put(cast(Pending*) tag);
                        }
                        else if (tag !is null)
                            waiting.put(idx, cast(Pending*) tag);
                    }
                    log.release();
                    node.flush();
                    auto rd = node.takeReady();
                    processReadyLocked(rd); // (publishes lastIndex, before this:)
                    atomicStore(rep.takenPub, atomicLoad(rep.takenPub) + n);
                }
                // Reject lost-leadership proposals after releasing the lock.
                foreach (p; failed[])
                    rep.commitQ.put(null, cast(void*) p, 0, CommitKind.fail);
            }
            catch (Exception)
            {
            }
        }
    }

    // Membership + compaction commands from the main loop (off the hot path).
    private void ctlLoop() nothrow
    {
        static ByteBuffer buf;
        while (true)
        {
            try
            {
                rep.ctlQ.waitData();
                void* tag;
                ulong meta;
                uint kind;
                while (rep.ctlQ.take(buf, tag, meta, kind))
                {
                    final switch (cast(CtlKind) kind)
                    {
                    case CtlKind.membership:
                        applyMembership(buf.data, tag);
                        break;
                    case CtlKind.replay:
                        {
                            nodeMtx.lock();
                            scope (exit)
                                nodeMtx.unlock();
                            node.replay();
                            rep.commitQ.put(log.snapshotData, null, cast(ulong) log.snapshotIndex,
                                    CommitKind.replay);
                        }
                        break;
                    case CtlKind.compact:
                        {
                            log.awaitSnapshot(); // not under the lock: heartbeats go on
                            nodeMtx.lock();
                            scope (exit)
                                nodeMtx.unlock();
                            node.compact(cast(Index) meta, buf.data);
                            publishStatus();
                        }
                        break;
                    }
                }
            }
            catch (Exception)
            {
            }
        }
    }

    private void applyMembership(scope const(ubyte)[] data, void* tag) nothrow
    {
        NodeId[64] members = void;
        size_t nMembers;
        PeerAddress[16] peers = void;
        size_t nPeers;
        auto ok = decodeMembership(data, members, nMembers, peers, nPeers);
        bool result = false;
        if (ok)
        {
            try
            {
                nodeMtx.lock();
                scope (exit)
                    nodeMtx.unlock();
                foreach (i; 0 .. nPeers)
                    transport.addPeer(peers[i]); // may throw (connect setup)
                result = node.changeMembership(members[0 .. nMembers]);
                auto rd = node.takeReady();
                processReadyLocked(rd);
            }
            catch (Exception)
            {
                result = false;
            }
        }
        // Always ack so the caller never hangs, even on a decode/connect failure.
        rep.commitQ.put(null, tag, result ? 1 : 0, CommitKind.membershipAck);
    }

    // The Ready cycle, run ENTIRELY under nodeMtx (the caller holds it). Sending
    // under the same fiber-lock that guards compaction makes the two mutually
    // exclusive: a compaction can never run mid-send and pull the snapshot/log
    // slices out from under an outgoing message. transport.send only enqueues,
    // and awaitDurable / commitQ.put merely yield the fiber — the fiber-lock is
    // safe to hold across a yield (other raft fibers wait; new proposals still
    // queue in propQ on the main loop, so group-commit batching is unaffected).
    private void processReadyLocked(ref Ready rd) nothrow
    {
        log.syncMeta(); // the vote and the term, before anybody hears of them
        // A conflicting append just truncated our uncommitted tail: those entries
        // will never commit, so redirect their waiting clients (and clear the
        // ring slots before the replacement entries reuse them).
        if (rd.truncatedFrom > 0)
            failWaiting(rd.truncatedFrom, Index.max);
        // A leader's snapshot must reach the keyspace before its later entries:
        // ship it before them, in order, through the same commit stream.
        if (rd.applySnapshot !is null)
        {
            // Entries of ours that it covers are not applied one by one any more: what
            // became of them is not known here, and nobody else will answer for them.
            failWaiting(0, rd.applySnapshot.lastIncludedIndex);
            // (After that: a script's writes must be known to be lost, see undoFrom.)
            rep.commitQ.put(rd.applySnapshot.data, null,
                    cast(ulong) rd.applySnapshot.lastIncludedIndex, CommitKind.snapshot);
        }
        // A follower's answer says that it has the entries: they must be on disk first.
        // A leader says nothing about its own, and counts itself for them only once they
        // are (persistLoop): the others write them meanwhile, and its heartbeats do not
        // stop when its disk does.
        if (node.currentRole == Role.leader && !log.allDurable)
        {
            if (!persisting)
            {
                persisting = true;
                persistSince = MonoTime.currTime;
                persistEvt.emit();
            }
        }
        else
        {
            if (rd.persistUpto > 0)
                log.awaitDurable(rd.persistUpto); // yields under the fiber-lock
            node.onPersisted(rd.persistUpto);
        }
        // Only what fits: a wait for room here would hold nodeMtx, and with it the tick
        // and its heartbeats. (A leader just elected may have its whole log to apply:
        // it was deposed for its silence, and so was the next one.) The next tick, 20 ms
        // later, goes on; the queue holds much more than is applied in that time. Half
        // of it stays free for the replies below.
        immutable room = rep.commitQ.room;
        if (room > COMMIT_CAP / 2)
            shipCommitted(node.takeCommitted(room - COMMIT_CAP / 2));
        // rd.messages is node-owned (takeReady snapshot); safe to send here
        // because no other cycle can run takeReady while we hold the lock.
        foreach (ref m; rd.messages)
            transport.send(m);
        maybeCompactSignal();
        publishStatus();
    }

    // The leader's own copy of the log (see processReadyLocked).
    private bool persisting; // there is something not on disk yet
    private MonoTime persistSince; // how long the disk has been at it
    private LocalManualEvent persistEvt; // `persisting` changed

    // A leader whose disk is stuck serves nobody: after this long it falls silent, for
    // another node to take over.
    private enum DISK_PATIENCE = 5.seconds;

    private void persistLoop() nothrow
    {
        while (true)
        {
            while (!persisting)
            {
                immutable ec = persistEvt.emitCount;
                if (!persisting)
                    persistEvt.waitUninterruptible(ec);
            }
            persistSince = MonoTime.currTime;
            immutable seq = log.writeSeq, upto = log.lastIndex, cuts = log.truncations;
            log.awaitWritten(seq);
            try
            {
                nodeMtx.lock();
                scope (exit)
                    nodeMtx.unlock();
                if (cuts == log.truncations)
                    node.onPersisted(upto);
                persisting = !log.allDurable;
                persistSince = MonoTime.currTime;
                auto rd = node.takeReady();
                processReadyLocked(rd);
            }
            catch (Exception)
            {
            }
            persistEvt.emit();
        }
    }

    // Ship committed entries to the main loop, pairing each with its pending
    // client slot (consumed once, so a re-applied index never double-fires).
    private void shipCommitted(const(LogEntry)[] committed) nothrow
    {
        foreach (ref e; committed)
        {
            auto slot = waiting.take(e.index);
            rep.commitQ.put(e.payload, cast(void*) slot, cast(ulong) e.index, CommitKind.apply);
        }
    }

    // Compaction policy (all raft-thread state). Compaction rewrites the log
    // file while holding nodeMtx, stalling every proposal — so it must be RARE
    // and only when it actually reclaims something. Gate on the retained log's
    // BYTE size, not entry count: a hot single-key workload has a tiny snapshot
    // but a huge op count, and compacting its small, recent log every few
    // thousand ops is pure churn. Below the floor we never compact.
    //
    // We do NOT defer for lagging followers. Shipping a snapshot (a few MB,
    // lz4-compressible) is cheap on any modern link, so stranding a laggard on
    // a snapshot-install is fine — far better than letting the log grow
    // unbounded just to keep feeding it entries. The main loop (keyspace owner)
    // supplies the snapshot when we signal.
    private enum COMPACT_MIN_BYTES = 64 * 1024 * 1024; // worth a rewrite
    private void maybeCompactSignal() nothrow
    {
        // Gate on RECLAIMABLE bytes (entries the keyspace has already applied and
        // could drop), not total retained size — otherwise a large un-applied
        // tail keeps us above the threshold and we compact on every write. This
        // resets to ~0 right after each compaction, so we compact once per 64MB
        // of newly-applied log, never per write.
        auto applied = cast(Index) atomicLoad(rep.appliedIndexPub);
        if (log.reclaimableBytes(applied) >= COMPACT_MIN_BYTES)
            atomicStore(rep.compactWanted, true);
    }

    // Fail every client write waiting for an entry in from..upto: a new leader
    // overwrote it (it will never commit) or sent a snapshot in its place. The client
    // must be redirected, not left hanging, and the place in the table freed before a
    // new entry takes the same index. Step-down alone is NOT enough to fail them,
    // since an uncommitted entry may still commit via a follower that had it.
    private void failWaiting(Index from, Index upto) nothrow
    {
        waiting.takeRange(from, upto, (Pending* p) nothrow {
            rep.commitQ.put(null, cast(void*) p, 0, CommitKind.fail);
        });
    }

    private void publishStatus() nothrow
    {
        atomicStore(rep.lastIndexPub, cast(ulong) log.lastIndex);
        atomicStore(rep.termPub, cast(ulong) log.currentTerm);
        atomicStore(rep.leaderFlag, node.currentRole == Role.leader);
        atomicStore(rep.leaderIdVal, cast(uint) node.currentLeader);
        atomicStore(rep.snapIndexVal, cast(ulong) log.snapshotIndex);
        auto ms = node.members;
        auto n = ms.length > rep.membersBuf.length ? rep.membersBuf.length : ms.length;
        rep.metaMtx.lock_nothrow();
        foreach (i; 0 .. n)
            rep.membersBuf[i] = ms[i];
        rep.membersLen = n;
        rep.metaMtx.unlock_nothrow();
    }

    private void onTick() nothrow
    {
        try
        {
            nodeMtx.lock();
            scope (exit)
                nodeMtx.unlock();
            if (persisting && node.currentRole == Role.leader
                    && MonoTime.currTime - persistSince > DISK_PATIENCE)
                return;
            node.tick();
            atomicStore(rep.answeringPub, node.answering);
            auto rd = node.takeReady();
            processReadyLocked(rd);
        }
        catch (Exception)
        {
        }
    }

    private void onWire(NodeId from, MsgKind kind, scope const(ubyte)[] body_) nothrow
    {
        try
        {
            nodeMtx.lock();
            scope (exit)
                nodeMtx.unlock();
            final switch (kind)
            {
            case MsgKind.requestVote:
                RequestVote m;
                if (decodeRequestVote(body_, m))
                    node.onRequestVote(from, m);
                break;
            case MsgKind.requestVoteReply:
                RequestVoteReply m;
                if (decodeRequestVoteReply(body_, m))
                    node.onRequestVoteReply(from, m);
                break;
            case MsgKind.appendEntries:
                AppendEntries m;
                if (decodeAppendEntries(body_, m))
                    node.onAppendEntries(from, m);
                break;
            case MsgKind.appendEntriesReply:
                AppendEntriesReply m;
                if (decodeAppendEntriesReply(body_, m))
                    node.onAppendEntriesReply(from, m);
                break;
            case MsgKind.installSnapshot:
                InstallSnapshot m;
                if (decodeInstallSnapshot(body_, m))
                    node.onInstallSnapshot(from, m);
                break;
            case MsgKind.installSnapshotReply:
                InstallSnapshotReply m;
                if (decodeInstallSnapshotReply(body_, m))
                    node.onInstallSnapshotReply(from, m);
                break;
            }
            auto rd = node.takeReady();
            processReadyLocked(rd);
        }
        catch (Exception)
        {
        }
    }
}

// ---------------------------------------------------------------------------
// Membership (de)serialization for the ctlQ hand-off.
//   [u32 nMembers] nMembers x u32 id
//   [u32 nPeers]   nPeers x (u32 id, u32 hostLen, host bytes, u16 port)
// ---------------------------------------------------------------------------

private void putU32(ref ByteBuffer b, uint v) nothrow
{
    ubyte[4] x = void;
    foreach (i; 0 .. 4)
        x[i] = cast(ubyte)(v >> (8 * i));
    b.append(x[]);
}

private void encodeMembership(ref ByteBuffer b, scope const(NodeId)[] members,
        scope const(PeerAddress)[] peers) nothrow
{
    b.clear();
    putU32(b, cast(uint) members.length);
    foreach (m; members)
        putU32(b, cast(uint) m);
    putU32(b, cast(uint) peers.length);
    foreach (ref p; peers)
    {
        putU32(b, cast(uint) p.id);
        putU32(b, cast(uint) p.host.length);
        b.append(cast(const(ubyte)[]) p.host);
        ubyte[2] port = [cast(ubyte)(p.port & 0xff), cast(ubyte)(p.port >> 8)];
        b.append(port[]);
    }
}

private uint getU32(scope const(ubyte)[] d, ref size_t pos, ref bool ok) nothrow
{
    if (pos + 4 > d.length)
    {
        ok = false;
        return 0;
    }
    uint v = d[pos] | (cast(uint) d[pos + 1] << 8) | (cast(uint) d[pos + 2] << 16) | (
            cast(uint) d[pos + 3] << 24);
    pos += 4;
    return v;
}

private bool decodeMembership(scope const(ubyte)[] d, ref NodeId[64] members, out size_t nMembers,
        ref PeerAddress[16] peers, out size_t nPeers) nothrow
{
    bool ok = true;
    size_t pos = 0;
    auto nm = getU32(d, pos, ok);
    if (!ok || nm > members.length)
        return false;
    foreach (i; 0 .. nm)
        members[i] = cast(NodeId) getU32(d, pos, ok);
    if (!ok)
        return false;
    nMembers = nm;
    auto np = getU32(d, pos, ok);
    if (!ok || np > peers.length)
        return false;
    foreach (i; 0 .. np)
    {
        auto id = getU32(d, pos, ok);
        auto hlen = getU32(d, pos, ok);
        if (!ok || pos + hlen + 2 > d.length)
            return false;
        auto host = cast(string) d[pos .. pos + hlen].idup;
        pos += hlen;
        ushort port = cast(ushort)(d[pos] | (cast(ushort) d[pos + 1] << 8));
        pos += 2;
        peers[i] = PeerAddress(cast(NodeId) id, host, port);
    }
    nPeers = np;
    return true;
}

version (unittest)
{
    import fluent.asserts;

    // HLC monotonic floor: never regresses, never inflates past real time.
    @("replicator.hlc_is_monotonic_floor")
    unittest
    {
        // normal advance: takes the physical clock when it moves forward
        hlcNext(1000, 1001).expect.to.equal(1001UL);
        // regression (NTP backward / behind leader): holds flat at `last`
        hlcNext(1000, 999).expect.to.equal(1000UL);
        // equal: stays put (no +1 inflation — same ms is disambiguated by the
        // raft log index / per-stream seq, not by bumping the physical clock)
        hlcNext(1000, 1000).expect.to.equal(1000UL);
        // a long backward jump still only holds flat, never rewinds
        hlcNext(5_000_000, 4_000_000).expect.to.equal(5_000_000UL);

        // a sequence with a mid-run backward jump stays non-decreasing
        ulong last = 0;
        immutable ulong[] wall = [100, 101, 102, 99, 100, 103];
        immutable ulong[] want = [100, 101, 102, 102, 102, 103];
        foreach (i, w; wall)
        {
            last = hlcNext(last, w);
            last.expect.to.equal(want[i]);
        }
    }
}
