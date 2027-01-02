module dreads.mqtt;

import dreads.fair : letOthers;
import dreads.tls;
import dreads.ws;
import vibe.core.stream : IOMode;

// MQTT 3.1.1 frontend — the FIRST non-RESP skin over the sharded core (the
// "one ring" thesis made concrete: same process, same threads, same
// share-nothing fabric; RESP is just one protocol face among several).
//
// Architecture mirrors the RESP side exactly:
//   - every shard thread opens an SO_REUSEPORT listener on the MQTT port; a
//     connection is served by a fiber on the thread that accepted it;
//   - subscriptions live in a THREAD-LOCAL topic trie (share-nothing — the
//     same rule as gPubSub);
//   - a PUBLISH delivers to the local trie and fans out to the other shards
//     over the SPSC fabric (ShardMsg.mqttPub), gated by a global atomic
//     subscriber count so an idle skin costs nothing;
//   - retained messages are broadcast-replicated to every thread's local map
//     (rare writes, local reads at SUBSCRIBE time).
//
// Scope: QoS 0/1/2 delivery (outbound PUBLISH at min(publishQoS, subGrant): QoS1
// tracks an unacked id, QoS2 runs the PUBLISH/PUBREC/PUBREL/PUBCOMP handshake, a
// bounded per-conn in-flight window degrades to QoS0), QoS 1 receive (PUBACK on
// receipt), QoS 2 receive (full PUBREC/PUBREL/PUBCOMP handshake with
// packet-id dedup), clean sessions only (CONNACK session-present=0), retained
// messages, keepalive enforced at 1.5x [MQTT-3.1.2-24] (0 = none; TCP death is
// also detected by the read loop), overlapping subscriptions may deliver
// duplicates (the 3.1.1 spec permits this).
//
// Delivery writes: each connection owns a WRITER FIBER draining a
// double-buffered outbox. Deliverers (local publisher fibers and the shard
// drain's fan-in) only append + signal — they NEVER touch the socket, so a
// slow subscriber blocks nothing but itself, and no fiber yields while
// holding a slice of a buffer another fiber can grow (the classic
// append-during-write use-after-free).

import core.atomic : atomicLoad, atomicStore, atomicOp, cas, MemoryOrder;

import core.time : Duration, msecs, seconds, MonoTime, dur;

import vibe.core.core : runTask, sleep, Task;
import vibe.core.net : TCPConnection;
import vibe.core.sync : LocalManualEvent, TaskMutex, createManualEvent;

import dreads.mem : ByteBuffer;
import dreads.acl : AclUser, aclUser, aclCheckPassword, aclMayDo, Does;
import dreads.shard : tShard, ShardMsg;
import dreads.alloc : MAX_SHARDS;

// ---------------------------------------------------------------------------
// Global gate: total MQTT subscriptions across every thread's trie. A publish
// with zero subscribers anywhere skips both matching and the cross-shard
// fan-out (same trick as pubsub.gSubTotal).
public shared long gMqttSubTotal;

/// Monotonic per-CONNECT stamp: the newest session with a given clientId wins
/// the takeover race across shards (convergence, like gMqttRetainSeq).
public shared ulong gMqttConnGen;
/// THIS shard's live clientId -> conn map (share-nothing).
private MqttConn[string] gLocalClients; // TLS
/// Cross-shard parked-session pool. A persistent session parked offline on its
/// shard is ALSO registered here (keyed by clientId) so a reconnect that
/// SO_REUSEPORT hashed onto a DIFFERENT shard can still find and resume it. The
/// per-shard gLocalClients stays the fast same-shard path; this global is the
/// only shared-mutable MQTT state, guarded by a SPINLOCK (not a mutex, which would
/// sleep a thread and break the thread-per-core no-blocking model). The critical
/// section is a single AA op — a reconnect grabs the lock only to CLAIM the parked
/// session (microseconds), never during the state copy, so contention is nil.
private __gshared MqttConn[string] gParkedPool;
private shared bool gParkedLock;

private void cpuPause() @trusted nothrow @nogc
{
    version (D_InlineAsm_X86_64)
        asm nothrow @nogc { rep; nop; } // PAUSE — spin-wait hint
    else version (D_InlineAsm_X86)
        asm nothrow @nogc { rep; nop; }
}

private void parkedLock() @trusted nothrow @nogc
{
    import core.atomic : cas;

    while (!cas(&gParkedLock, false, true))
        cpuPause();
}

private void parkedUnlock() @trusted nothrow @nogc
{
    import core.atomic : atomicStore;

    atomicStore!(MemoryOrder.rel)(gParkedLock, false);
}

/// Register a parked session in the cross-shard pool (so a reconnect on another
/// shard can find it). Locks gParkedMutex briefly; the key is the idup'd clientId.
private void parkedPoolPut(MqttConn c) nothrow @trusted
{
    if (c.clientId.length == 0)
        return;
    parkedLock();
    scope (exit)
        parkedUnlock();
    try
    {
        if (auto p = c.clientId in gParkedPool)
            if ((*p).connGen > c.connGen)
                return; // its client is back already
        gParkedPool[c.clientId] = c;
    }
    catch (Exception)
    {
    }
}

/// `c` takes over from `old`, of the same thread. False: one on another shard is at it already.
private bool parkedPoolTake(MqttConn old, MqttConn c) nothrow @trusted
{
    parkedLock();
    scope (exit)
        parkedUnlock();
    try
    {
        if (auto p = c.clientId in gParkedPool)
            if (*p !is old)
                return false;
        gParkedPool[c.clientId] = c;
    }
    catch (Exception)
    {
    }
    return true;
}

/// Remove a parked session from the cross-shard pool — but only if this exact conn
/// is still the registered one (a newer session for the same id may have replaced
/// it). Called when the parked session ends or is resumed.
private void parkedPoolDel(MqttConn c) nothrow @trusted
{
    if (c.clientId.length == 0)
        return;
    parkedLock();
    scope (exit)
        parkedUnlock();
    try
        if (auto pc = c.clientId in gParkedPool)
            if (*pc is c)
                gParkedPool.remove(c.clientId);
    catch (Exception)
    {
    }
}
/// Broadcast a (clientId, connGen) takeover to every OTHER shard (installed by
/// server.d). Null when unsharded.
public __gshared void delegate(scope const(char)[] clientId, ulong gen) nothrow gMqttConnBcast;
/// Ask shard `dstShard` to FREEZE the parked session for `clientId` (cross-shard
/// reconnect handshake). Installed by server.d as a ShardMsg.mqttResume enqueue;
/// null when unsharded. See mqttResumeSignal (the receiving side). `gen`: that connection's.
public __gshared void delegate(uint dstShard, scope const(char)[] clientId, ulong gen) nothrow gMqttResume;

/// Owner-shard side of the cross-shard reconnect handshake: the drain calls this
/// when a ShardMsg.mqttResume arrives. If we hold the parked session for this id,
/// flag it to freeze and wake its parked fiber (same thread => LocalManualEvent
/// works). The fiber then sets `redirect`+`frozen` so the reconnecting shard can
/// adopt the now-stable state.
public void mqttResumeSignal(scope const(char)[] clientId, int to, ulong gen) nothrow @trusted
{
    try
    {
        // (any other than the one that was asked for is newer: who asks sees that one end, and looks again)
        if (auto p = clientId in tMoving) // it waits for the session itself, and hands it on once it has it
            if ((*p).connGen == gen)
                return freezeFor(*p, to);
        if (auto p = clientId in gLocalClients)
            if ((*p).connGen == gen)
                freezeFor(*p, to);
    }
    catch (Exception)
    {
    }
}

private void freezeFor(MqttConn s, int to) nothrow @trusted
{
    s.freezeReq = true;
    s.movedTo = to;
    if (!s.parkedNow) // still connected: it parks as if the client had gone, and freezes
    {
        if (s.protoVer == 5 && !s.offline && s.wlock.tryLock()) // (as in takeoverLocal)
        {
            s.wlock.unlock();
            ByteBuffer b;
            mqttServerDisconnect(b, 0x8E); // Session taken over
            sendTo(s, b.data);
        }
        closeTcp(s);
    }
    try
        s.reconnectEvt.emit();
    catch (Exception)
    {
    }
}

/// Deadline for a freshly-accepted socket to complete CONNECT. Without it a
/// client that opens TCP and never speaks pins a serve fiber + writer fiber +
/// MqttConn forever (unauthenticated pre-handshake slowloris).
private enum Duration MQTT_CONNECT_TIMEOUT = 30.seconds;

/// One MQTT connection (fiber-owned). The write mutex serializes deliveries
/// from publisher fibers on the same thread with the conn's own replies.
/// Full subscription record kept per-connection (parallel to MqttConn.filters)
/// so a persistent-session resume can restore the exact subscriptions.
private struct SubInfo
{
    ubyte qos;
    ubyte opts;
    string shareGroup;
    uint subId;
}

public final class MqttConn
{
    dreads.tls.TlsLeg* tlsLeg; // null = plaintext (every existing path untouched)
    dreads.ws.WsCodec* wsCodec; // null = raw TCP; non-null = MQTT-over-WebSocket
    ByteBuffer wsOut; // per-conn WS write frame: tcp.write can yield on backpressure
    // while holding a slice of it, so it MUST NOT be a TLS static shared across
    // connections' sendTo (that would leak one client's bytes to another).
    TCPConnection tcp;
    TaskMutex wlock;
    bool connected; // CONNECT seen and CONNACKed
    uint gen; // bumped on disconnect: stale trie entries self-invalidate
    // ACL: the authenticated user (CONNECT username -> ACL user, `default` when
    // absent). SUBSCRIBE/PUBLISH topics are authorized as ACL CHANNELS against it
    // (a denied topic -> SUBACK failure / dropped publish) so MQTT clients obey
    // the same channel ACL as Redis pub/sub — including `&!pattern` topic denies.
    const(AclUser)* aclUser;
    // Delivery outbox pair: deliverers append to `obox` and signal `flushEvt`;
    // the conn's writer fiber swaps obox<->wbox (no yield in between) and
    // writes wbox. All deliverers run on this conn's own shard thread, so the
    // buffers need no lock — and because the writer only ever writes from
    // wbox, an append during a blocked write grows a DIFFERENT buffer.
    // A write syscall per DELIVERY throttled E2E to ~135k msg/s; batching
    // happens naturally here (everything accumulated during one write goes
    // out in the next).
    ByteBuffer obox;
    ByteBuffer wbox;
    LocalManualEvent flushEvt;
    bool dirty;
    bool closed; // serve fiber sets on exit; writer fiber then drains + stops
    // Persistent-session offline-hold: on a persistent client's disconnect the
    // MqttConn is NOT torn down — it stays in gLocalClients + the trie, marked
    // offline, its writer stopped, and deliveries accumulate in obox (capped) as
    // a fixed offline queue. A same-thread reconnect migrates the session; the
    // maintenance sweep reaps it at offlineDeadline. (SO_REUSEPORT cross-thread
    // reconnect is the deliberately-unhandled ostrich case.)
    bool offline; // wrapper state: socket dead/disconnected, session held ALIVE
    MonoTime offlineDeadline; // (legacy; park computes its own deadlines)
    // Transparent-strategy: on socket death the serve fiber does NOT return — it
    // parks (mqttParkOrEnd), holding the whole session ALIVE (subs in the trie,
    // obox as the offline queue), and vibe never learns the socket died. A
    // same-shard reconnect MIGRATES this session onto the new connection and wakes
    // reconnectEvt to end the parked fiber (the socket is never moved between
    // conns — vibe forbids that under a pending read). Expiry is a timed wait (no
    // separate Timer); will-delay is orchestrated in the same wait loop.
    LocalManualEvent reconnectEvt;
    bool discard; // set to make a parked session END now (migrated away / clean_start)
    bool taken; // a newer connection (another shard's) has the client id, and so the session's record
    // Cross-shard reconnect handshake: a reconnect on ANOTHER shard asks this
    // session's owner shard (shardId) to FREEZE it (drop subs so obox stops
    // growing) + become a redirect, then adopts the frozen state. `redirect` is
    // the atomic hot-path flag (a delivery to a redirect conn is re-published so
    // it reaches the session's new shard, instead of piling in a dead obox).
    uint shardId; // the shard that owns this conn (set at accept)
    shared uint wanted; // 1 + the shard that asks for it: before its word gets here
    bool freezeReq; // owner-shard fiber: a cross-shard reconnect asked us to freeze
    shared bool frozen; // set by the owner once frozen — the reconnecting shard waits on it
    shared Adopt adopt; // see there: whether that shard reads it still
    shared bool redirect; // this parked conn is now a short-lived redirect
    shared bool letGo; // a redirect: it is over, and sends nothing on any more
    bool parkedNow; // its fiber waits in mqttParkOrEnd
    ulong[] adoptedAt; // a redirect: `Moving.at` of who has it now
    ubyte apart; // hot-path flag: 1 = a redirect, 2 = `moving` counts
    int movedTo = -1; // a redirect: to that shard
    ulong[] had; // a redirect: tLastPub when it let go
    Moving moving; // it has come from another shard just now
    ubyte discReason = 0x82; // v5 reason (DISCONNECT, or CONNACK) on a protocol-error close
    bool bye; // it said DISCONNECT, and well
    // (default 0x82 Protocol Error; a handler may set e.g. 0x93 Receive Maximum)
    uint willDelay; // v5 will-delay-interval (seconds): 0 = fire will immediately on drop
    // Publication-expiry: while offline, a queued PUBLISH carrying a message-
    // expiry-interval records {its start offset in obox, absolute deadline}. On
    // reconnect the flush drops the expired ones and rewrites the survivors'
    // interval to the time remaining [MQTT-3.3.2-5].
    OExpiry[] oExprQ;
    // Outbound flow control: QoS1/2 deliveries that don't fit the send window
    // (receive-maximum) are HELD here in FIFO order instead of degrading to QoS0,
    // and released as PUBACK/PUBCOMP free window slots. Bounded by MQTT_OBOX_CAP
    // (heldBytes) so a stalled consumer can't grow memory without limit.
    HeldPub[] heldQ;
    size_t heldAt; // the first that still waits (the ones before it have gone)
    size_t heldBytes;
    ubyte protoVer = 4; // MQTT protocol level: 4 = 3.1.1, 5 = 5.0 (v5 packets
    // carry a property block; v5 CONNACK/SUBACK use reason codes)
    // v5 inbound topic aliases: a client maps a small int -> topic to save bytes;
    // first PUBLISH with an alias carries the topic + alias (registers it), later
    // ones carry an empty topic + the alias (resolved here). Bounded by the
    // topic-alias-maximum we advertise in CONNACK.
    string[ushort] inAlias;
    size_t inAliasBytes; // running size of the aliased topics (byte cap)
    // v5 OUTBOUND topic aliases (broker -> client): if the client advertised a
    // topic-alias-maximum, we map a topic to a short alias so repeat deliveries
    // ship an empty topic + the alias. outAliasMax = how many we may use (capped);
    // outAliasNext = the next alias to hand out (1-based); outAlias = topic->alias
    // registered ON THE CLIENT; outAliasBytes = byte cap on the table. An alias is
    // recorded ONLY after the registering PUBLISH is actually queued, so a dropped
    // registration never leaves the client unable to resolve a later reuse.
    ushort outAliasMax;
    ushort outAliasNext = 1;
    ushort[string] outAlias;
    size_t outAliasBytes;
    uint maxPktSize; // v5 maximum-packet-size the CLIENT advertised: we MUST NOT
    // send a PUBLISH larger than this to it [MQTT-3.1.2-24 area]. 0 = no limit.
    ushort sendMax = 0xFFFF; // v5 receive-maximum the CLIENT advertised: the max
    // QoS1/2 messages we may have in flight toward it (flow control). Default =
    // no limit beyond our own window.
    // Read deadline: a BOUNDED default until CONNECT arrives (a client that
    // opens TCP and never sends CONNECT must be reaped — pre-handshake
    // slowloris), then re-armed to 1.5x the CONNECT keepalive (0 kA = max).
    Duration readDeadline = MQTT_CONNECT_TIMEOUT;
    // QoS2 receive state: packet ids between PUBLISH(qos2) and PUBREL. Dedup:
    // a retransmitted qos2 PUBLISH with an id already here is PUBRECed but
    // NOT redelivered (exactly-once toward the subscriber side).
    ushort[] q2pids;
    // Filters this conn subscribed (idup'd): torn down on disconnect so trie
    // entries and gMqttSubTotal don't leak under connect/subscribe churn.
    const(char)[][] filters;
    SubInfo[] subInfo; // parallel to `filters`: the granted qos/opts/share/subId,
    // so a persistent-session resume can re-subscribe them on the new connection
    // Client identity for [MQTT-3.1.4-2] takeover: a new CONNECT with the same
    // (non-empty) clientId must disconnect the existing session. connGen is a
    // global monotonic stamp so the NEWEST connection wins regardless of the
    // order the cross-shard takeover broadcasts arrive (the retained-seq lesson).
    string clientId;
    ulong connGen;
    bool cleanStart; // CONNECT clean-start/clean-session flag (flags & 0x02)
    uint sessionExpiry; // v5 session-expiry-interval (seconds; uint.max = never)
    ulong recorded; // 1 + the sessionExpiry its record says, 0 = it wrote none
    // Last Will and Testament ([MQTT-3.1.2-8]): published if the connection
    // drops abnormally (TCP death, takeover, protocol error) but NOT on a clean
    // DISCONNECT, which clears it. willTopic empty = no will.
    string willTopic;
    const(ubyte)[] willPayload;
    bool willRetain;
    const(char)[] willProps; // v5 forwardable will properties (will-delay-interval
    // stripped): emitted on the will PUBLISH so content-type/user-props survive.
    // QoS1/2 OUTBOUND delivery: a per-conn packet-id (1..65535, wraps), the set
    // of QoS1 ids delivered but not yet PUBACKed, and the QoS2 ids mid-handshake
    // (outQos2[pid]: 1 = awaiting PUBREC, 2 = PUBREL sent, awaiting PUBCOMP). One
    // shared pid space; the combined window bounds RAM -> a slow consumer degrades
    // the delivery to QoS0 rather than growing memory. In-session only: no
    // cross-reconnect retransmit (needs persistent sessions).
    ushort nextPid = 1;
    bool[ushort] inflight;
    ubyte[ushort] outQos2;
    // Persistent sessions (session-expiry > 0) keep the full unacked QoS1/2
    // PUBLISH bytes per packet-id, so a reconnect redelivers them with DUP=1
    // [MQTT-4.4.0-1]. Cleared on PUBACK/PUBCOMP; empty for clean sessions.
    Flight[ushort] flights;
    ulong flightSeq;
    // The session's record (see journalWrite):
    bool kept; // there may be something there
    ulong[] gone; // what is there and is over
    ulong[ushort] was; // by packet id, what it was there before: waiting; or a PUBLISH, now a PUBREL
    bool inJournal; // there is something to write
    shared bool writing; // it is being written
    MqttConn before; // the connection that had the session, while that one may still be writing

    this(TCPConnection c) nothrow
    {
        tcp = c;
        try
        {
            wlock = new TaskMutex;
            flushEvt = createManualEvent();
            reconnectEvt = createManualEvent();
        }
        catch (Exception)
            assert(false, "mqtt: conn alloc failed");
    }
}

/// Per-subscriber outbox cap: past this, further QoS-0 deliveries to the slow
/// subscriber are DROPPED (spec-legal for QoS 0) instead of growing memory
/// without bound. Counted in gMqttDropped. Sized to absorb a real burst
/// (mosquitto's answer to the same burst is dropping the whole subscriber);
/// a persistently slow reader still converges to bounded memory.
private enum size_t MQTT_OBOX_CAP = 64 << 20;
/// Largest accepted remaining-length. The varint allows 256MB; accepting that
/// from an unauthenticated socket is an invitation. Oversized frame = close.
private enum uint MQTT_MAX_PACKET = 16 << 20;
/// Pre-CONNECT cap: a CONNECT is small, so refuse to buffer megabytes for an
/// unauthenticated peer (16MB/conn held for CONNECT_TIMEOUT with no aggregate
/// budget is a cheap amplification). Raised to MQTT_MAX_PACKET once connected.
private enum uint MQTT_PRECONNECT_MAX = 256 << 10;
/// Bound on distinct $share group names tracked in the TLS delivery maps
/// (groupIdx / gShareRR). Attacker-chosen, churned group names would otherwise
/// accumulate map keys without bound (a slow memory leak / DoS).
private enum size_t MQTT_MAX_SHARE_GROUPS = 4096;
/// Per-connection outbound in-flight window (QoS1 inflight + QoS2 handshakes,
/// combined): past this, a QoS1/2 delivery is sent as QoS0 (graceful
/// degradation, no unbounded in-flight growth for a slow acker).
private enum size_t MQTT_QOS1_WINDOW = 1024;
public shared ulong gMqttDropped; // deliveries dropped at full outboxes
public shared ulong gMqttRetainedDropped; // retained stores refused at the caps
/// Retained-store caps, PER THREAD (the store is broadcast-replicated): an
/// unauthenticated publisher must not be able to grow every shard's heap
/// without bound. Refusals count in gMqttRetainedDropped.
private enum size_t MQTT_MAX_RETAINED_TOPICS = 65536;
// A retained TOMBSTONE (empty-payload) exists only to gate a concurrent stale SET
// that a reordered SPSC lane delivers AFTER the delete — a sub-second window. It
// gets a generous TTL so mqttExpireRetained reaps it: without one, an empty-retain
// flood to distinct never-set topics permanently fills the topic-count cap and the
// broker refuses all future retained SETs, never self-healing. 60s >> lane latency.
private enum long MQTT_TOMBSTONE_TTL_S = 60;
private enum size_t MQTT_MAX_RETAINED_BYTES = 256 << 20;
private size_t tRetainedBytes; // TLS: payload bytes currently in gRetained
/// Per-connection subscription cap: past this SUBSCRIBE gets SUBACK 0x80
/// (unlimited re-subscribe was a memory + delivery-amplification DoS).
private enum size_t MQTT_MAX_SUBS = 4096;
/// v5 topic-alias-maximum we advertise: the largest alias a client may use when
/// publishing to us (also bounds the per-conn inbound alias table by COUNT).
private enum ushort MQTT_TOPIC_ALIAS_MAX = 1024;
private enum ushort MQTT_SERVER_KEEPALIVE = 60; // cap the client's keep-alive at
// 60s and tell it via CONNACK ServerKeepAlive (0x13) so idle clients keep pinging
/// v5 receive-maximum WE advertise (CONNACK 0x21): the max concurrent unacked
/// QoS2 the client may have in flight TOWARD us. Exceeding it is a Receive
/// Maximum exceeded protocol error -> DISCONNECT 0x93 [MQTT-4.9]. 20 matches the
/// common broker default (mosquitto), keeping legitimate bursts comfortable.
private enum ushort MQTT_SERVER_RECEIVE_MAX = 20;
/// ...and by BYTES: an aliased topic is idup'd (up to ~64KB), so the count cap
/// alone would let one conn pin MAX*64KB; this bounds the whole table.
private enum size_t MQTT_MAX_ALIAS_BYTES = 1 << 20; // 1MB of aliased topics/conn

// ---------------------------------------------------------------------------
// Topic trie (THREAD-LOCAL). Segment-split on '/'; `+` matches exactly one
// segment, `#` matches the rest (including zero segments). Standard MQTT
// matching semantics, one trie per shard thread.

private struct SubEntry
{
    MqttConn c;
    uint gen; // conn's gen at subscribe time; != c.gen ⇒ stale (lazily skipped)
    ubyte qos; // granted qos (v1: always 0 on delivery)
    ubyte opts; // v5 subscription options: bit2 no-local, bit3 retain-as-published,
    // bits4-5 retain-handling (v3 subs: 0 = deliver-all, clear-retain, send-retained)
    ShareSlot slot; // v5 shared subscription ($share/<group>/...): one member
    // of the group gets each message. null = a normal subscription. (A ref, not
    // the group string: keeps the entry — and Match — no bigger than before.)
    uint subId; // v5 subscription-identifier (0x0B): echoed on every PUBLISH this
    // subscription delivers, so the client can correlate. 0 = none.
}

private final class TrieNode
{
    TrieNode[string] kids; // segment -> child (GC AA: control plane, not hot path)
    TrieNode plus; // the `+` child
    SubEntry[] subs; // subscribers terminating at THIS node
    SubEntry[] hash; // `#` subscribers rooted at this node
}

private TrieNode gTrieRoot; // TLS: this thread's subscription trie
/// A retained entry carries a global monotonic SEQUENCE so cross-shard
/// replication converges: shards apply an incoming retained op only when its
/// seq beats the stored one. An empty payload is a TOMBSTONE (a retained
/// DELETE) that still holds a seq, so a late lower-seq SET can't resurrect it.
private struct Retained
{
    const(char)[] payload;
    ulong seq;
    const(char)[] props; // v5 forwardable props with message-expiry (0x02) STRIPPED
    // out (re-emitted decremented on replay per [MQTT-3.3.2-5]); null for v3/no-props
    MonoTime deadline; // when this retained message expires; valid iff hasExpiry
    bool hasExpiry; // v5 message-expiry-interval was present: evict + decrement
    ubyte qos; // original publish QoS: retained-on-subscribe delivers at
    // min(this, the subscription's granted QoS) [MQTT-3.3.1-9 / 3.8.4]
}

private Retained[string] gRetained; // TLS: topic -> retained value (replicated)

/// Global monotonic sequence stamped on every retained publish (origin-agnostic
/// total order). Only retained publishes touch it — off the delivery hot path.
public shared ulong gMqttRetainSeq;

private TrieNode trieRoot() nothrow @trusted
{
    if (gTrieRoot is null)
    {
        try
            gTrieRoot = new TrieNode;
        catch (Exception)
            assert(false);
    }
    return gTrieRoot;
}

// ---------------------------------------------------------------------------
// Shared subscriptions across shards. Each shard has its own trie and delivers
// only to its own conns, and every PUBLISH reaches every shard — so a per-shard
// round-robin delivered ONE COPY PER SHARD holding a member (a group split over
// two shards got every message twice). So there is a GLOBAL registry counting each
// shared subscription's (group, filter) members PER SHARD, and the shard of the PUBLISHER
// picks, by those counts and once, the shard that delivers the message for each group
// it matches (sharePicks). The picks travel with it in the cross-shard mqttPub frame, and
// the shard picked chooses among its members (round-robin + fall-through). One whose
// members have left meanwhile hands it to a shard that still has some (shareHandOver).
// (Each shard used to work the pick out by itself, from the counts as they were when the
// message got to it: with a member leaving, two delivered it, or none.)

private final class ShareSlot
{
    string key; // group ~ '\0' ~ filter (local mode: just the group)
    string group; // the $share group name (subscription identity)
    string filter;
    uint id; // its name in the picks
    bool local; // registry was full: not registered, per-shard round-robin
    ulong h; // hash of key, mixed with the message id for the pick
    shared uint[MAX_SHARDS] n; // live member entries per shard
    uint total; // sum of n — written under gShareLock only
}

private __gshared ShareSlot[string] gShareSlots; // guarded by gShareLock
private shared bool gShareLock;
private shared uint gShareGen; // counts the changes of gShareSlots (not of the members)
private __gshared uint gShareIds;
/// Global bound on distinct (group, filter) slots. Past it a new shared sub is
/// served in LOCAL mode (per-shard round-robin, the old behaviour) rather than
/// refused — attacker-churned names can't grow the registry without bound.
private enum size_t MQTT_MAX_SHARE_SLOTS = 16384;

private void shareLock() @trusted nothrow @nogc
{
    import core.atomic : cas;

    while (!cas(&gShareLock, false, true))
        cpuPause();
}

private void shareUnlock() @trusted nothrow @nogc
{
    atomicStore!(MemoryOrder.rel)(gShareLock, false);
}

private ulong mix64(ulong x) @safe pure nothrow @nogc
{
    x += 0x9E3779B97F4A7C15UL;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9UL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBUL;
    return x ^ (x >> 31);
}

/// Count one new member entry of (group, filter) on THIS shard; returns its slot
/// (a private LOCAL-mode slot when the registry is full; null only on OOM).
/// Lookup + increment happen in ONE critical section, so a registered slot
/// reachable from an entry always has n >= 1.
private ShareSlot shareAcquire(string group, scope const(char)[] filter) @trusted nothrow
{
    import dreads.shard : tShard;

    ShareSlot s;
    try
    {
        auto key = group ~ "\0" ~ filter.idup;
        shareLock();
        scope (exit)
            shareUnlock();
        if (auto p = key in gShareSlots)
            s = *p;
        else if (gShareSlots.length < MQTT_MAX_SHARE_SLOTS)
        {
            s = new ShareSlot;
            s.key = key;
            s.group = group;
            s.filter = filter.idup;
            s.id = ++gShareIds;
            ulong h = 1469598103934665603UL; // FNV-1a
            foreach (ch; key)
                h = (h ^ cast(ubyte) ch) * 1099511628211UL;
            s.h = h;
            gShareSlots[key] = s;
        }
        else
        {
            s = new ShareSlot; // full: local mode, per-shard round-robin
            s.key = group;
            s.group = group;
            s.local = true;
            return s;
        }
        atomicOp!"+="(s.n[tShard], 1);
        if (s.total++ == 0)
            atomicOp!"+="(gShareGen, 1); // (it has its member by now)
    }
    catch (Exception)
        return null;
    return s;
}

/// Uncount one member entry on THIS shard; the slot leaves the registry when no
/// shard has members left (no entry references it any more).
private void shareRelease(ShareSlot s) @trusted nothrow
{
    import dreads.shard : tShard;

    if (s is null || s.local)
        return;
    shareLock();
    scope (exit)
        shareUnlock();
    atomicOp!"-="(s.n[tShard], 1);
    if (--s.total == 0)
        try
        {
            gShareSlots.remove(s.key);
            atomicOp!"+="(gShareGen, 1);
        }
        catch (Exception)
        {
        }
}

/// A shard for message `msgId`, by the number of members of `s` on each, but for `not`. -1: none.
private int sharePick(ShareSlot s, ulong msgId, int not = -1) @trusted nothrow @nogc
{

    ulong total = 0;
    uint[MAX_SHARDS] snap = void;
    foreach (i; 0 .. serving)
    {
        snap[i] = i == not ? 0 : atomicLoad!(MemoryOrder.acq)(s.n[i]);
        total += snap[i];
    }
    if (total == 0)
        return -1;
    ulong pick = mix64(msgId ^ s.h) % total;
    foreach (i; 0 .. serving)
    {
        if (pick < snap[i])
            return i;
        pick -= snap[i];
    }
    return -1;
}

// This thread's copy of the registry, by filter: exact ones apart from those with wildcards.
private uint tShareGen; // of when it is
private ShareSlot[][string] tShareExact;
private ShareSlot[] tShareWild;

private void shareCopy() @trusted nothrow
{
    import std.algorithm.searching : canFind;

    shareLock();
    scope (exit)
        shareUnlock();
    tShareGen = atomicLoad!(MemoryOrder.acq)(gShareGen);
    tShareExact = null;
    tShareWild = null;
    try
        foreach (s; gShareSlots.byValue)
            if (s.filter.canFind('+') || s.filter.canFind('#'))
                tShareWild ~= s;
            else
                tShareExact.require(s.filter, null) ~= s;
    catch (Exception)
    {
    }
}

private enum PICK = 5; // slot id u32, shard u8

/// Who delivers message `msgId` to each shared subscription that `topic` matches.
private void sharePicks(scope const(char)[] topic, ulong msgId, ref ByteBuffer picks) @trusted nothrow
{

    if (msgId == 0 || serving <= 1 || atomicLoad!(MemoryOrder.acq)(gShareGen) == 0)
        return;
    if (atomicLoad!(MemoryOrder.acq)(gShareGen) != tShareGen)
        shareCopy();
    void add(ShareSlot s) nothrow
    {
        immutable to = sharePick(s, msgId);
        if (to >= 0 && picks.length < MQTT_MAX_SHARE_GROUPS * PICK)
            pickAdd(picks, s.id, to);
    }

    try
        if (auto l = cast(string) topic in tShareExact)
            foreach (s; *l)
                add(s);
    catch (Exception)
    {
    }
    foreach (s; tShareWild)
        if (mqttFilterMatches(s.filter, topic))
            add(s);
}

private void pickAdd(ref ByteBuffer picks, uint id, int to) @trusted nothrow
{
    foreach (k; 0 .. 4)
        picks.appendByte(cast(char)(id >> (8 * k)));
    picks.appendByte(cast(char) to);
}

private uint pickId(scope const(ubyte)[] p) @safe pure nothrow @nogc
{
    return p[0] | p[1] << 8 | p[2] << 16 | p[3] << 24;
}

/// Is THIS shard the one that delivers message `msgId` to shared slot `s`? One not among the
/// picks was made after the message. (msgId 0, shard-local publishes such as $SYS, or a single
/// shard: yes.)
private bool shareOwnsDelivery(ShareSlot s, ulong msgId, scope const(ubyte)[] picks) @trusted nothrow @nogc
{
    import dreads.shard : tShard;

    if (s is null || s.local || msgId == 0 || serving <= 1)
        return true;
    for (; picks.length >= PICK; picks = picks[PICK .. $])
        if (pickId(picks) == s.id)
            return picks[4] == tShard;
    return false;
}

/// This shard was picked for a group that has nobody here any more: a shard that has gets it.
private void shareHandOver(scope const(ubyte)[] picks, scope const(char)[] topic, scope const(char)[] payload,
        bool retain, ulong seq, ubyte pubQos, scope const(char)[] props, ubyte hops) @trusted nothrow
{
    import dreads.shard : tShard;

    if (gMqttFanout is null || hops >= 8)
        return;
    for (; picks.length >= PICK; picks = picks[PICK .. $])
    {
        int to = -1;
        {
            shareLock();
            scope (exit)
                shareUnlock();
            try
                foreach (s; gShareSlots.byValue)
                    if (s.id == pickId(picks))
                    {
                        to = sharePick(s, seq, tShard);
                        break;
                    }
            catch (Exception)
            {
            }
        }
        if (to < 0)
            continue; // nobody is left in the group
        ByteBuffer one;
        pickAdd(one, pickId(picks), to);
        gMqttFanout(topic, payload, retain, seq, pubQos, props, one.data, cast(ubyte)(hops + 1), to);
    }
}

/// Per-shard publish id (never 0, unique across shards: shard in the top bits).
private ulong tPubCtr;
private ulong nextPubId() @trusted nothrow @nogc
{
    import dreads.shard : tShard;

    return (cast(ulong)(tShard + 1) << 52) | (++tPubCtr & ((1UL << 52) - 1));
}

// [MQTT-3.8.4-3] an identical re-subscribe REPLACES the existing entry (same
// conn, same terminal): update qos in place, no second entry, no recount —
// appending instead was both a spec violation (duplicate deliveries) and an
// amplification DoS. Returns true when a NEW entry was created.
private bool upsertEntry(ref SubEntry[] a, MqttConn c, ubyte qos, ubyte opts,
        string shareGroup = null, uint subId = 0, scope const(char)[] filter = null) @trusted nothrow
{
    // identity is (conn, gen, shareGroup): a normal sub and a shared sub (or two
    // different groups) to the same filter are DISTINCT subscriptions.
    foreach (ref e; a)
        if (e.c is c && e.gen == c.gen
                && (e.slot is null ? shareGroup.length == 0 : e.slot.group == shareGroup))
        {
            e.qos = qos;
            e.opts = opts;
            e.subId = subId; // a re-subscribe updates the identifier
            return false;
        }
    ShareSlot slot = null;
    if (shareGroup.length != 0)
    {
        slot = shareAcquire(shareGroup, filter);
        if (slot is null)
            return false; // OOM: refuse rather than silently make it a normal sub
    }
    try
        a ~= SubEntry(c, c.gen, qos, opts, slot, subId);
    catch (Exception)
    {
        shareRelease(slot);
        return false;
    }
    atomicOp!"+="(gMqttSubTotal, 1);
    return true;
}

// Split-walk `filter` creating nodes, then upsert the entry at the terminal.
// Returns true when a NEW subscription was created (false = replaced/failed).
private bool trieSubscribe(scope const(char)[] filter, MqttConn c, ubyte qos,
        ubyte opts = 0, string shareGroup = null, uint subId = 0) @trusted nothrow
{
    try
    {
        auto n = trieRoot();
        size_t i = 0;
        while (i <= filter.length)
        {
            // next segment [i .. e)
            size_t e = i;
            while (e < filter.length && filter[e] != '/')
                e++;
            auto seg = filter[i .. e];
            if (seg == "#")
                return upsertEntry(n.hash, c, qos, opts, shareGroup, subId, filter);
            TrieNode next;
            if (seg == "+")
            {
                if (n.plus is null)
                    n.plus = new TrieNode;
                next = n.plus;
            }
            else
            {
                auto k = cast(string) seg.idup;
                if (auto p = k in n.kids)
                    next = *p;
                else
                {
                    next = new TrieNode;
                    n.kids[k] = next;
                }
            }
            if (e >= filter.length)
                return upsertEntry(next.subs, c, qos, opts, shareGroup, subId, filter);
            n = next;
            i = e + 1;
        }
    }
    catch (Exception)
    {
    }
    return false;
}

// Remove entries of `c` under `filter`. matchGroup=false removes ALL of the
// conn's entries there (disconnect teardown); matchGroup=true removes only the
// one whose shareGroup == group (an explicit UNSUBSCRIBE of one subscription).
private void trieUnsubscribe(scope const(char)[] filter, MqttConn c,
        bool matchGroup = false, string group = null) @trusted nothrow
{
    try
    {
        auto n = trieRoot();
        size_t i = 0;
        while (i <= filter.length)
        {
            size_t e = i;
            while (e < filter.length && filter[e] != '/')
                e++;
            auto seg = filter[i .. e];
            if (seg == "#")
            {
                dropConn(n.hash, c, matchGroup, group);
                return;
            }
            TrieNode next;
            if (seg == "+")
                next = n.plus;
            else if (auto p = (cast(string) seg) in n.kids)
                next = *p;
            if (next is null)
                return;
            if (e >= filter.length)
            {
                dropConn(next.subs, c, matchGroup, group);
                return;
            }
            n = next;
            i = e + 1;
        }
    }
    catch (Exception)
    {
    }
}

private void dropConn(ref SubEntry[] a, MqttConn c, bool matchGroup = false,
        string group = null) @trusted nothrow
{
    size_t w = 0;
    foreach (ref e; a)
        if (e.c !is c || (matchGroup
                && !(e.slot is null ? group.length == 0 : e.slot.group == group)))
            a[w++] = e; // keep
        else
            shareRelease(e.slot); // dropped: uncount it from the global registry
    if (w != a.length)
    {
        atomicOp!"-="(gMqttSubTotal, cast(long)(a.length - w));
        a.length = w;
    }
}

// TLS match scratch: grows to the largest fan-out seen on this thread. A
// fixed [64] here silently starved every subscriber past the 64th — forever,
// per publish, with no counter.
private struct Match // one matched subscriber + its granted qos (fused so the
{                    // conn and its qos can never desync — no parallel arrays)
    MqttConn c;
    ubyte qos;
    bool noLocal; // v5 no-local: don't echo the publisher's own message back
    bool rap; // v5 retain-as-published: keep the publisher's retain flag
    ShareSlot slot; // v5 shared sub (null = normal, deliver to all)
    uint subId; // v5 subscription-identifier to echo on delivery (0 = none)
}

private struct OExpiry // a queued offline PUBLISH with a message-expiry-interval
{
    size_t start; // byte offset of the PUBLISH within the conn's obox
    MonoTime deadline; // absolute time the message expires (queue time + interval)
}

/// A session on its way from another shard, and for a moment after. A message goes to both by lanes of
/// their own: this shard may have had it before the session came, and the other after it had gone; or both
/// while they had it. So the other sends on what still gets there, and says how far it was; here each
/// goes in once.
private final class Moving
{
    static struct Early // it is not here yet
    {
        char[] topic, payload, props;
        ubyte[] who;
        ulong seq;
        ubyte pubQos;
        bool retain;
    }

    bool here;
    MonoTime until; // it is looked at again then
    bool last; // ...and that is the end of it
    MqttConn from; // the redirect
    ulong[] had; // it has all from each shard up to this one: the other shard says so
    ulong[] at; // the last that had got to this shard when it came
    bool[ulong][2] seen; // what it has had since, by the message's id: of now, and of a while ago
    MonoTime turned; // when `seen` was
    Early[] early;
}

/// What was on its way to a session that has come to this shard may still get here, or come twice.
private bool stillMoving(MqttConn c) nothrow
{
    return c.apart == 2 && !(c.moving.last && MonoTime.currTime > c.moving.until);
}

/// All that had got to the other shard by `upTo` has got to this one.
private bool caughtUp(scope const(ulong)[] upTo) nothrow @nogc
{
    foreach (i, x; upTo)
        if (tLastPub[i] < x)
            return false;
    return true;
}

/// Up to where a session that leaves this shard has all from each shard. What got here before it did
/// may still be on its way to it from the shard it came from: that does not count yet.
private ulong[] movedHad(MqttConn c) nothrow
{
    try
    {
        auto r = tLastPub[0 .. serving].dup;
        if (stillMoving(c))
            foreach (i, ref x; r)
                if (i >= c.moving.had.length || c.moving.at[i] > c.moving.had[i])
                    x = i < c.moving.had.length ? c.moving.had[i] : 0;
        return r;
    }
    catch (Exception)
        return null;
}

private ulong[MAX_SHARDS] tLastPub; // the last id (nextPubId) that got here from each shard

private MqttConn[string] tMoving; // those that are not here yet, by client id
private enum ubyte HOPS_MOVED = 127; // the `hops` of a message sent on to one session; `picks` says which

/// For whom a message is sent on: QoS, retain-as-published and (from bit 1) how often it was sent on,
/// its subscription ids, the client id.
private ubyte[] movedWho(ref Match m, scope const(uint)[] subIds, int hops) nothrow
{
    try
    {
        ubyte[] r = [m.qos, cast(ubyte)(m.rap | hops << 1), 0];
        void one(uint id)
        {
            if (id == 0 || r[2] == 255)
                return;
            foreach (k; 0 .. 4)
                r ~= cast(ubyte)(id >> (8 * k));
            r[2]++;
        }

        foreach (id; subIds)
            one(id);
        if (subIds.length == 0)
            one(m.subId);
        return r ~ cast(const(ubyte)[]) m.c.clientId;
    }
    catch (Exception)
        return null;
}

private struct HeldPub // a QoS1/2 delivery that waits: for room in the send window, or for its client
{
    char[] data; // topic, payload and the forwarded v5 property block (no alias), one after the other
    uint topicLen, payloadLen;
    ubyte qos;
    bool retain;
    bool expires;
    bool saved; // in the session's record (see journalWrite)
    MonoTime deadline; // the message-expiry-interval's end
    ulong seq; // its name there

nothrow @nogc:
    const(char)[] topic() const return
    {
        return data[0 .. topicLen];
    }

    const(char)[] payload() const return
    {
        return data[topicLen .. topicLen + payloadLen];
    }

    const(char)[] props() const return
    {
        return data[topicLen + payloadLen .. $];
    }
}

private struct Flight // of a persistent session: a QoS1/2 packet sent and not acknowledged
{
    ulong at; // they are sent again in the order they went out (and so are the PUBRELs);
    // the top bit: it is in the session's record (see journalWrite)
    const(char)[] pkt; // the whole topic in it, never an alias: those end with the connection;
    // null = received (PUBREC), the PUBREL is not acknowledged

    enum SAVED = 1UL << 63;

nothrow @nogc:
    ulong seq() const
    {
        return at & ~SAVED;
    }

    bool saved() const
    {
        return (at & SAVED) != 0;
    }
}

/// Remember a packet that has just been queued for a persistent session's client.
private void flew(MqttConn s, ushort pid, scope const(char)[] pkt, ulong was = 0) nothrow
{
    if (s.sessionExpiry > 0)
        try
        {
            s.flights[pid] = Flight(++s.flightSeq, pkt.idup);
            if (was)
                s.was[pid] = was;
            if (gMqttDurable)
                journal(s);
        }
        catch (Exception)
        {
        }
}

/// It is acknowledged. What it was called in the session's record, 0 if it is not there.
private ulong landed(MqttConn s, ushort pid) nothrow
{
    ulong name;
    try
    {
        if (s.kept)
        {
            if (auto f = pid in s.flights)
                if (f.saved)
                {
                    name = f.seq;
                    forget(s, name);
                }
            s.was.remove(pid);
        }
        s.flights.remove(pid);
    }
    catch (Exception)
    {
    }
    return name;
}

/// Let a delivery wait. False when too much does already.
private bool hold(MqttConn s, scope const(char)[] topic, scope const(char)[] payload,
        scope const(char)[] props, ubyte qos, bool retain) nothrow @trusted
{
    immutable n = topic.length + payload.length + props.length;
    if (s.heldBytes + n > MQTT_OBOX_CAP)
        return false;
    try
    {
        HeldPub h;
        h.data = new char[n];
        h.data[0 .. topic.length] = topic;
        h.data[topic.length .. topic.length + payload.length] = payload;
        h.data[topic.length + payload.length .. $] = props;
        h.topicLen = cast(uint) topic.length;
        h.payloadLen = cast(uint) payload.length;
        h.qos = qos;
        h.retain = retain;
        if (s.protoVer == 5)
            if (immutable e = msgExpiryFromProps(props))
            {
                h.expires = true;
                h.deadline = MonoTime.currTime + dur!"seconds"(e);
            }
        h.seq = ++s.flightSeq;
        s.heldQ ~= h;
        s.heldBytes += n;
        if (gMqttDurable && s.sessionExpiry > 0)
            journal(s);
        return true;
    }
    catch (Exception)
        return false;
}

private Match[] tMatchBuf;
private size_t tMatchLen;
// TLS scratch: the subscription-identifiers of ALL overlapping subscriptions a
// single client has for one delivery, coalesced into ONE PUBLISH [MQTT-3.3.4-4].
private uint[] tCoSubIds;

/// Collect the live subscribers matching `topic` into tMatchBuf[0..tMatchLen].
/// The walk branches on the exact segment AND the `+` child at every level;
/// `#` piles entries from any level. Stale entries are skipped lazily.
private void trieMatch(TrieNode n, scope const(char)[] topic, size_t i) @trusted nothrow
{
    if (n is null)
        return;
    // [MQTT-4.7.2-1] a topic starting with '$' must not match a wildcard at
    // the FIRST level: at the root, skip both the '#' pile and the '+' child.
    immutable dollarRoot = i == 0 && topic.length != 0 && topic[0] == '$';
    if (!dollarRoot)
        foreach (ref e; n.hash)
            addLive(e);
    if (i > topic.length)
    {
        foreach (ref e; n.subs)
            addLive(e);
        return;
    }
    size_t e2 = i;
    while (e2 < topic.length && topic[e2] != '/')
        e2++;
    auto seg = topic[i .. e2];
    immutable size_t next = e2 >= topic.length ? topic.length + 1 : e2 + 1;
    try
        if (auto p = (cast(string) seg) in n.kids)
            trieMatch(*p, topic, next);
    catch (Exception)
    {
    }
    if (!dollarRoot)
        trieMatch(n.plus, topic, next);
}

private void addLive(ref SubEntry e) @trusted nothrow
{
    if (e.c is null || e.gen != e.c.gen)
        return; // stale (unsubscribed/disconnected)
    // An OFFLINE persistent session has a closed socket but a live obox queue: include it
    // (deliver into the queue). So it is for one whose socket has just died and whose fiber
    // has not come to it yet: what it gets waits in the obox too. Only an ended one is out.
    if (e.c.closed && !e.c.offline)
        return;
    if (tMatchLen >= tMatchBuf.length)
    {
        try
            tMatchBuf.length = tMatchBuf.length ? tMatchBuf.length * 2 : 64;
        catch (Exception)
            return;
    }
    tMatchBuf[tMatchLen++] = Match(e.c, e.qos, (e.opts & 0x04) != 0,
            (e.opts & 0x08) != 0, e.slot, e.subId);
}

/// Does `filter` match `topic`? (retained-message delivery at SUBSCRIBE time.)
package bool mqttFilterMatches(scope const(char)[] filter, scope const(char)[] topic) @nogc nothrow
{
    // [MQTT-4.7.2-1]: wildcards never match the first level of a '$' topic
    if (topic.length != 0 && topic[0] == '$')
    {
        size_t fe0 = 0;
        while (fe0 < filter.length && filter[fe0] != '/')
            fe0++;
        auto f0 = filter[0 .. fe0];
        if (f0 == "#" || f0 == "+")
            return false;
    }
    size_t fi = 0, ti = 0;
    for (;;)
    {
        size_t fe = fi;
        while (fe < filter.length && filter[fe] != '/')
            fe++;
        auto fseg = filter[fi .. fe];
        if (fseg == "#")
            return true;
        size_t te = ti;
        while (te < topic.length && topic[te] != '/')
            te++;
        auto tseg = topic[ti .. te];
        if (fseg != "+" && fseg != tseg)
            return false;
        immutable fDone = fe >= filter.length;
        immutable tDone = te >= topic.length;
        if (fDone || tDone)
        {
            // "a/#" matches "a": a trailing "/#" covers ZERO remaining levels
            if (tDone && !fDone && filter[fe + 1 .. $] == "#")
                return true;
            return fDone && tDone;
        }
        fi = fe + 1;
        ti = te + 1;
    }
}

/// [MQTT-1.5.4-1/2] what MQTT calls a string: UTF-8 (no surrogates, nothing longer than it need
/// be), without NUL. Who sends another is hung up on: passed on, it would be the others who are.
package bool mqttText(scope const(char)[] s) @nogc nothrow pure @safe
{
    size_t i = 0;
    while (i < s.length)
    {
        immutable uint b = s[i++];
        if (b < 0x80)
        {
            if (b == 0)
                return false;
            continue;
        }
        immutable more = b >= 0xF0 ? 3 : b >= 0xE0 ? 2 : 1;
        if (b < 0xC2 || b > 0xF4 || s.length - i < more)
            return false;
        uint x = b & (0x3F >> more);
        foreach (k; 0 .. more)
        {
            immutable uint t = s[i++];
            if ((t & 0xC0) != 0x80)
                return false;
            x = x << 6 | (t & 0x3F);
        }
        if (more == 2 && (x < 0x800 || (x >= 0xD800 && x < 0xE000)) || more == 3 && (x < 0x10000 || x > 0x10FFFF))
            return false;
    }
    return true;
}

unittest
{
    foreach (t; ["", "a", "a/b/ção/日本/😀", "\x7f", "\u0080", "\u07ff", "\u0800", "\ud7ff", "\ue000", "\U00010000", "\U0010ffff"])
        assert(mqttText(t));
    static immutable ubyte[][] bad = [[0], [0x80], [0xC0, 0x80], [0xC1, 0xBF], [0xC3], [0xC3, 0x41], [0xE0, 0x9F, 0xBF],
        [0xED, 0xA0, 0x80], [0xE2, 0x82], [0xF0, 0x8F, 0xBF, 0xBF], [0xF4, 0x90, 0x80, 0x80], [0xF5, 0x80, 0x80, 0x80], [0xFF]];
    foreach (t; bad)
        assert(!mqttText(cast(const(char)[]) t) && !mqttText("ab" ~ cast(const(char)[]) t ~ "c"));
}

/// [MQTT-3.3.2-2] a PUBLISH topic NAME: non-empty, no wildcards, no NUL, UTF-8.
package bool mqttValidTopicName(scope const(char)[] t) @nogc nothrow
{
    if (t.length == 0)
        return false;
    uint all = 0;
    foreach (ch; t)
    {
        if (ch == '+' || ch == '#' || ch == '\0')
            return false;
        all |= ch;
    }
    return all < 0x80 || mqttText(t);
}

/// [MQTT-4.7.1] a topic FILTER: non-empty, no NUL; '+' and '#' only as whole
/// segments; '#' only as the last segment. ("a//b" — empty levels — is legal.)
/// True if the topic filter contains an MQTT wildcard ('+' or '#'). Used to pick
/// the ACL channel-match mode: a wildcard filter matches an ACL pattern exactly,
/// a literal one is glob-matched (so `&!literal` topic denies apply).
private bool mqttHasWildcard(scope const(char)[] f) @nogc nothrow @safe
{
    foreach (ch; f)
        if (ch == '+' || ch == '#')
            return true;
    return false;
}

package bool mqttValidFilter(scope const(char)[] f) @nogc nothrow
{
    if (f.length == 0)
        return false;
    size_t i = 0;
    for (;;)
    {
        size_t e = i;
        while (e < f.length && f[e] != '/')
            e++;
        auto seg = f[i .. e];
        foreach (ch; seg)
        {
            if (ch == '\0')
                return false;
            if ((ch == '+' || ch == '#') && seg.length != 1)
                return false;
        }
        if (seg == "#" && e < f.length)
            return false;
        if (e >= f.length)
            return true;
        i = e + 1;
    }
}

// ---------------------------------------------------------------------------
// Wire codec (3.1.1)

private enum ubyte PT_CONNECT = 1, PT_CONNACK = 2, PT_PUBLISH = 3, PT_PUBACK = 4,
        PT_PUBREC = 5, PT_PUBREL = 6, PT_PUBCOMP = 7,
        PT_SUBSCRIBE = 8, PT_SUBACK = 9, PT_UNSUBSCRIBE = 10, PT_UNSUBACK = 11,
        PT_PINGREQ = 12, PT_PINGRESP = 13, PT_DISCONNECT = 14;

/// Decode the remaining-length varint at buf[pos..]; false when incomplete.
package bool decodeVarint(scope const(ubyte)[] buf, ref size_t pos, out uint val) @nogc nothrow
{
    uint mul = 1;
    val = 0;
    foreach (k; 0 .. 4)
    {
        if (pos >= buf.length)
            return false;
        immutable b = buf[pos++];
        val += (b & 0x7F) * mul;
        if ((b & 0x80) == 0)
            return true;
        mul *= 128;
    }
    return false; // malformed (>4 bytes)
}

package void encodeVarint(ref ByteBuffer o, uint v) @nogc nothrow
{
    do
    {
        ubyte b = v & 0x7F;
        v >>= 7;
        if (v)
            b |= 0x80;
        o.appendByte(cast(char) b);
    }
    while (v);
}

private bool rdStr(scope const(ubyte)[] p, ref size_t i, out const(char)[] s) @nogc nothrow
{
    if (i + 2 > p.length)
        return false;
    const b = p[i .. i + 2];
    immutable n = (cast(size_t) b[0] << 8) | b[1];
    i += 2;
    if (i + n > p.length)
        return false;
    s = cast(const(char)[]) p[i .. i + n];
    i += n;
    return true;
}

// ---------------------------------------------------------------------------
// Delivery + cross-shard fan-out

// Hooks installed by server.d (avoids a server import cycle): fan a publish
// out to the other shards / count stats.
public __gshared void delegate(scope const(char)[] topic, scope const(char)[] payload,
        bool retain, ulong seq, ubyte pubQos, scope const(char)[] props,
        scope const(ubyte)[] picks, ubyte hops, int only) nothrow gMqttFanout;

/// Generic RESP-over-data-plane exec (installed by server.d = amqpDataExec):
/// hops to the owning shard, so persistent-session state survives in the Redis
/// keyspace and is reachable from whichever thread a client reconnects on
/// (SO_REUSEPORT spreads reconnects across shards). Cross-shard hops YIELD.
public __gshared void delegate(scope const(char)[][] args, ref ByteBuffer reply) nothrow gMqttExec;
/// What this thread wrote with it is to go to the log's file now, not at the next turn of the clock.
public __gshared void function() nothrow gMqttFlush;
private bool tToFile; // a session was written since the last answer to a client

/// Answer a client: its session is in the log's file by then, and outlives a `kill -9`. (Not so what
/// is retained, which goes there within a second: 10 to 15% fewer messages a second if it did.)
private bool answer(MqttConn c, scope const(ubyte)[] bytes) nothrow
{
    if (tToFile)
    {
        tToFile = false;
        if (gMqttFlush !is null)
            gMqttFlush();
    }
    return sendTo(c, bytes);
}

// A persistent MQTT session lives in the key `mqtt.sess.<clientId>` with a Redis
// TTL = session-expiry-interval, so expiry is handled by the keyspace itself. A
// clean_start=1 connect discards it; a clean_start=0 connect that finds it live
// resumes (CONNACK session-present=1). [MQTT-3.1.2-4..6 / 3.1.2-23]
private enum string MQTT_SESS_PREFIX = "mqtt.sess.";

private void sessKey(scope const(char)[] clientId, ref ByteBuffer kb) nothrow @trusted
{
    kb.clear();
    kb.append(MQTT_SESS_PREFIX);
    kb.append(clientId);
}

/// Does a live persistent session exist for this client id? (EXISTS -> :1/:0)
private bool mqttSessionExists(scope const(char)[] clientId) nothrow @trusted
{
    if (gMqttExec is null || clientId.length == 0)
        return false;
    static ByteBuffer kb, rb;
    sessKey(clientId, kb);
    const(char)[][2] a = ["exists", cast(const(char)[]) kb.data];
    gMqttExec(a[], rb);
    auto d = rb.data;
    return d.length >= 2 && d[0] == ':' && d[1] == '1';
}

// The record is a hash: its field "" says the protocol level and the session-expiry-interval,
// and there is a field for each subscription, "<share group>\0<filter>": qos, options and
// subscription identifier. While the client is connected it has no TTL: a server that dies
// then owes the session its whole interval.
private char[5] sessMeta(MqttConn c) @nogc nothrow
{
    immutable e = c.sessionExpiry;
    char[5] m = [cast(char) c.protoVer, cast(char)(e >> 24), cast(char)(e >> 16), cast(char)(e >> 8), cast(char) e];
    return m;
}

private uint be32(scope const(char)[] b) @nogc nothrow pure @safe
{
    return b[0] << 24 | b[1] << 16 | b[2] << 8 | b[3];
}

pragma(inline, false) private void sessionWrite(MqttConn c, scope const(char)[][] fields) nothrow @trusted
{
    if (gMqttExec is null || c.clientId.length == 0)
        return;
    ByteBuffer kb, rb;
    sessKey(c.clientId, kb);
    immutable meta = sessMeta(c);
    auto a = ["hset", cast(const(char)[]) kb.data, "", meta[]] ~ fields;
    c.recorded = 1UL + c.sessionExpiry;
    gMqttExec(a, rb);
    if (rb.length > 6 && rb.data[0 .. 6] == "-WRONG") // a record of before there were fields
    {
        const(char)[][2] d = ["del", cast(const(char)[]) kb.data];
        gMqttExec(d[], rb);
        gMqttExec(a, rb);
    }
    tToFile = true;
}

private string subField(scope const(char)[] group, scope const(char)[] filter)
{
    return cast(string)(group ~ '\0' ~ filter);
}

private string subValue(ref const SubInfo s)
{
    char[6] v = [cast(char) s.qos, cast(char) s.opts, cast(char)(s.subId >> 24),
        cast(char)(s.subId >> 16), cast(char)(s.subId >> 8), cast(char) s.subId];
    return v.idup;
}

// (Out of line, all of them: the function that handles every packet is no place for their buffers.)
pragma(inline, false) private void keepSub(ref const(char)[][] fields, scope const(char)[] group,
        scope const(char)[] filter, SubInfo s) nothrow
{
    try
    {
        fields ~= subField(group, filter);
        fields ~= subValue(s);
    }
    catch (Exception)
    {
    }
}

pragma(inline, false) private void dropSub(ref const(char)[][] fields, scope const(char)[] group,
        scope const(char)[] filter) nothrow
{
    try
        fields ~= subField(group, filter);
    catch (Exception)
    {
    }
}

pragma(inline, false) private void sessionDrop(MqttConn c, scope const(char)[][] fields) nothrow @trusted
{
    if (gMqttExec is null || c.clientId.length == 0)
        return;
    ByteBuffer kb, rb;
    sessKey(c.clientId, kb);
    gMqttExec(["hdel", cast(const(char)[]) kb.data] ~ fields, rb);
    tToFile = true;
}

pragma(inline, false) private void mqttSessionRead(MqttConn c) nothrow @trusted
{
    ByteBuffer kb, rb;
    sessKey(c.clientId, kb);
    const(char)[][2] a = ["hgetall", cast(const(char)[]) kb.data];
    gMqttExec(a[], rb);
    auto fields = mqttReplyFields(rb.data);
    mqttSessionSubs(c, fields);
    queueRead(c, fields);
}

/// The client left: the session has its interval to live, uint.max means for ever.
private void mqttSessionPut(MqttConn c) nothrow @trusted
{
    import core.stdc.stdio : snprintf;

    if (gMqttExec is null || c.clientId.length == 0)
        return;
    immutable expiry = c.sessionExpiry;
    // (Not again: a client that is back through another shard, and starts clean, may have removed it.)
    if (c.recorded != 1UL + expiry)
        sessionWrite(c, null);
    ByteBuffer kb, rb;
    sessKey(c.clientId, kb);
    char[16] eb = void;
    immutable n = snprintf(eb.ptr, eb.length, "%u", expiry);
    const(char)[][3] a = [expiry == uint.max ? "persist" : "expire", cast(const(char)[]) kb.data, eb[0 .. n]];
    gMqttExec(a[0 .. expiry == uint.max ? 2 : 3], rb);
    tToFile = true;
}

/// The client is back: the record stays for as long as it is connected.
pragma(inline, false) private void mqttSessionHold(MqttConn c) nothrow @trusted
{
    if (gMqttExec is null)
        return;
    sessionWrite(c, null);
    ByteBuffer kb, rb;
    sessKey(c.clientId, kb);
    const(char)[][2] a = ["persist", cast(const(char)[]) kb.data];
    gMqttExec(a[], rb);
}

/// Subscribe `c` to what its record says.
private void mqttSessionSubs(MqttConn c, scope const(char)[][] fields) nothrow @trusted
{
    try
        for (size_t i = 0; i + 1 < fields.length; i += 2)
        {
            auto f = fields[i], v = fields[i + 1];
            if (f.length < 2 || v.length < 6 || isName(f))
                continue;
            size_t z = 0;
            while (z < f.length && f[z] != '\0')
                z++;
            if (z + 1 >= f.length || !mqttValidFilter(f[z + 1 .. $]) || c.filters.length >= MQTT_MAX_SUBS)
                continue;
            auto s = SubInfo(v[0] & 3, v[1], z ? f[0 .. z].idup : null, be32(v[2 .. 6]));
            auto filter = f[z + 1 .. $].idup;
            if (trieSubscribe(filter, c, s.qos, s.opts, s.shareGroup, s.subId))
            {
                c.filters ~= filter;
                c.subInfo ~= s;
            }
        }
    catch (Exception)
    {
    }
}

/// The fields and values of an array reply.
public const(char)[][] mqttReplyFields(return scope const(ubyte)[] d) nothrow @trusted
{
    const(char)[][] r;
    size_t at = 0;
    long num()
    {
        long x = 0;
        for (at++; at < d.length && d[at] >= '0' && d[at] <= '9'; at++)
            x = x * 10 + (d[at] - '0');
        at += 2;
        return x;
    }

    if (d.length < 4 || d[0] != '*')
        return null;
    cast(void) num();
    while (at < d.length && d[at] == '$')
    {
        immutable n = cast(size_t) num();
        if (at + n + 2 > d.length)
            break;
        r ~= cast(const(char)[]) d[at .. at + n];
        at += n + 2;
    }
    return r;
}

/// At start, or on taking the lead: the session of a client that is not here, held as if it
/// had just left, so that what is published before it returns waits for it. `ttl` is what
/// is left of its interval in ms, negative when the client was connected.
public void mqttSessionRestore(scope const(char)[] clientId, long ttl, scope const(char)[][] fields) nothrow @trusted
{
    import core.atomic : atomicOp;
    import dreads.shard : tShard;

    const(char)[] meta;
    for (size_t i = 0; i + 1 < fields.length; i += 2)
        if (fields[i].length == 0)
            meta = fields[i + 1];
    if (meta.length < 5 || fields.length < 4 || clientId.length == 0)
        return; // (with no subscriptions there is nothing to wait for)
    try
    {
        if (clientId in gLocalClients)
            return;
        auto c = new MqttConn(TCPConnection.init);
        c.clientId = clientId.idup;
        c.protoVer = meta[0];
        c.sessionExpiry = be32(meta[1 .. 5]);
        if (ttl >= 0)
            c.sessionExpiry = cast(uint)((ttl + 999) / 1000);
        if (c.sessionExpiry == 0)
            return;
        c.shardId = tShard;
        c.connGen = atomicOp!"+="(gMqttConnGen, 1);
        c.connected = true;
        c.offline = true;
        atomicOp!"+="(gMqttClientsConnected, 1); // (as one that has just left: teardown takes it back)
        mqttSessionSubs(c, fields);
        queueRead(c, fields);
        gLocalClients[c.clientId] = c;
        auto writer = runTask(&mqttWriter, c);
        cast(void) runTask(function (MqttConn c, Task w) nothrow {
            cast(void) mqttParkOrEnd(c, true);
            mqttTeardown(c, w);
        }, c, writer);
    }
    catch (Exception)
    {
    }
}

// ---------------------------------------------------------------------------
// Retained messages: every thread has them all in memory, and the keyspace has each in the
// key "mqtt.retained.<topic>" of the skin's database: a version, the qos, when it expires (ms
// of the wall clock, 0 = never), its properties after their length, the payload.

public enum MQTT_RETAINED_PREFIX = "mqtt.retained.";
public enum MQTT_SESSION_PREFIX = MQTT_SESS_PREFIX;
/// Bits of the QoS a retained message is spread with at start: only to be kept, not delivered;
/// and no message at all, but the end of what one thread had, with the load it belongs to as seq.
private enum ubyte RETAIN_LOAD = 0x80, RETAIN_END = 0x40;

/// Write what is retained for `topic` now, or that nothing is, before it is acknowledged.
pragma(inline, false) private void retainedKeep(scope const(char)[] topic) nothrow @trusted
{
    import core.stdc.stdio : snprintf;
    import dreads.stream : nowMs;

    if (gMqttExec is null)
        return;
    static struct Bufs
    {
        ByteBuffer key, val, rb;
        bool busy;
    }

    static Bufs mine; // TLS; whoever comes while it waits for another shard has its own
    Bufs own;
    auto u = mine.busy ? &own : &mine;
    u.busy = true;
    scope (exit)
        u.busy = false;
    ref ByteBuffer key() => u.key;
    ref ByteBuffer val() => u.val;
    key.clear();
    key.append(MQTT_RETAINED_PREFIX);
    key.append(topic);
    auto name = cast(const(char)[]) key.data[MQTT_RETAINED_PREFIX.length .. $];
    foreach (_; 0 .. 100) // (the write yields, and another client may have replaced it meanwhile)
    {
        ulong seq = 0;
        long at = 0;
        val.clear();
        try
            if (auto r = name in gRetained)
            {
                seq = r.seq;
                if (r.payload.length)
                {
                    if (r.hasExpiry)
                        at = cast(long) nowMs() + (r.deadline - MonoTime.currTime).total!"msecs";
                    char[14] h = void;
                    h[0] = 1;
                    h[1] = r.qos;
                    foreach (k; 0 .. 8)
                        h[2 + k] = cast(char)(at >> ((7 - k) * 8));
                    foreach (k; 0 .. 4)
                        h[10 + k] = cast(char)(r.props.length >> ((3 - k) * 8));
                    val.append(h[]);
                    val.append(r.props);
                    val.append(r.payload);
                }
            }
        catch (Exception)
        {
        }
        char[24] tb = void;
        immutable n = at ? snprintf(tb.ptr, tb.length, "%lld", at) : 0;
        const(char)[][5] a = [val.length ? "set" : "del", cast(const(char)[]) key.data,
            cast(const(char)[]) val.data, "PXAT", tb[0 .. n]];
        gMqttExec(a[0 .. val.length == 0 ? 2 : at ? 5 : 3], u.rb);
        try
        {
            auto r = name in gRetained;
            if (r is null || r.seq == seq)
                return;
        }
        catch (Exception)
            return;
    }
}

/// One of them, read at start: to every thread's map.
public void mqttRetainedLoad(scope const(char)[] topic, scope const(char)[] v) nothrow @trusted
{
    import core.atomic : atomicOp;
    import dreads.stream : nowMs;

    if (v.length < 14 || v[0] != 1)
        return;
    immutable long at = cast(long)(cast(ulong) be32(v[2 .. 6]) << 32 | be32(v[6 .. 10]));
    immutable size_t pl = be32(v[10 .. 14]);
    if (14 + pl > v.length)
        return;
    ByteBuffer props;
    if (at)
    {
        immutable left = at - cast(long) nowMs();
        if (left <= 0)
            return;
        immutable s = cast(uint)((left + 999) / 1000);
        props.appendByte(2); // message-expiry-interval
        foreach (k; 0 .. 4)
            props.appendByte(cast(char)(s >> ((3 - k) * 8)));
    }
    props.append(v[14 .. 14 + pl]);
    immutable seq = atomicOp!"+="(gMqttRetainSeq, 1);
    immutable q = cast(ubyte)(v[1] | RETAIN_LOAD);
    mqttDeliverLocal(topic, v[14 + pl .. $], true, seq, q, null, cast(const(char)[]) props.data);
    if (gMqttFanout !is null)
        gMqttFanout(topic, v[14 + pl .. $], true, seq, q, cast(const(char)[]) props.data, null, 0, -1);
}

private ulong tLoad; // the load this thread's memory is of
private uint tLoadsEnded; // how many threads have spread theirs

/// A load begins: what this thread knew of an earlier one (it led before, and another has
/// led since) is forgotten.
public void mqttLoadBegin(ulong load) nothrow @trusted
{
    if (load <= tLoad)
        return;
    tLoad = load;
    tLoadsEnded = 0;
    if (load == 1)
        return;
    gRetained = null;
    tRetainedBytes = 0;
    try
        foreach (id; gLocalClients.keys)
        {
            auto c = gLocalClients[id];
            if (!c.offline)
                continue;
            gLocalClients.remove(id); // (so that its end does not delete the record)
            c.willTopic = null;
            mqttDiscardParked(c);
        }
    catch (Exception)
    {
    }
}

public void mqttLoadEnd(ulong load) nothrow @trusted
{
    mqttDeliverLocal("", "", true, load, RETAIN_END);
    if (gMqttFanout !is null)
        gMqttFanout("", "", true, load, RETAIN_END, null, null, 0, -1);
}

public bool mqttLoaded(ulong load, uint threads) nothrow @nogc
{
    return load != 0 && tLoad == load && tLoadsEnded >= threads;
}

/// Discard the persistent session (clean_start, or session-expiry-interval 0).
private void mqttSessionDel(scope const(char)[] clientId) nothrow @trusted
{
    if (gMqttExec is null || clientId.length == 0)
        return;
    static ByteBuffer kb, rb;
    sessKey(clientId, kb);
    const(char)[][2] a = ["del", cast(const(char)[]) kb.data];
    gMqttExec(a[], rb);
    tToFile = true;
}
public shared ulong gMqttMessages; // total publishes routed (INFO/debug)
public shared long gMqttClientsConnected; // currently-connected clients ($SYS)
public shared ulong gMqttSent; // messages delivered to subscribers ($SYS)
public shared ulong gMqttBytesRx; // MQTT bytes received ($SYS, opt-in)
public shared ulong gMqttBytesTx; // MQTT bytes sent ($SYS, opt-in)
// Byte accounting is OFF by default: it adds an atomic per packet in/out on the
// hot path. Enable with `mqtt-sys-bytes yes` to get $SYS/broker/bytes/*.
public __gshared bool gMqttSysBytes;
/// Broker start time (ms) for $SYS/broker/uptime; stamped on the first $SYS tick.
private shared ulong gMqttStartMs;

/// Seed the broker start clock at boot so $SYS uptime is accurate from the
/// first tick (else the first publish shows 0). Idempotent.
public void mqttSeedStart() nothrow @trusted
{
    import core.atomic : atomicLoad, atomicStore, MemoryOrder;
    import dreads.stream : nowMs;

    if (atomicLoad!(MemoryOrder.raw)(gMqttStartMs) == 0)
        atomicStore!(MemoryOrder.raw)(gMqttStartMs, nowMs());
}

/// Publish the $SYS/broker/* broker-monitoring topics to THIS shard's local
/// subscribers (a de-facto MQTT standard; mosquitto-compatible). Called ~every
/// 10s from the maintenance tick. Values are the GLOBAL atomic counters, so a
/// client subscribed to $SYS on any shard sees broker-wide stats. Non-retained
/// (a fresh subscriber gets the next tick); the $-guard already lets an explicit
/// `$SYS/#` match while keeping `#`/`+` from matching $-topics.
public void mqttPublishSys() nothrow @trusted
{
    import core.atomic : atomicLoad, atomicStore, MemoryOrder;
    import dreads.stream : nowMs;
    import core.stdc.stdio : snprintf;

    if (atomicLoad!(MemoryOrder.raw)(gMqttSubTotal) == 0)
        return; // nobody subscribed to anything -> skip (idle-skin cost = 0)
    immutable now = nowMs();
    if (atomicLoad!(MemoryOrder.raw)(gMqttStartMs) == 0)
        atomicStore!(MemoryOrder.raw)(gMqttStartMs, now);
    static char[32] nb = void;
    void pub(scope const(char)[] topic, scope const(char)[] payload) nothrow
    {
        mqttDeliverLocal(topic, payload, false, 0);
    }
    static void num(ref char[32] b, ulong v, ref const(char)[] outp) nothrow
    {
        immutable n = snprintf(b.ptr, b.length, "%llu", v);
        outp = n > 0 ? cast(const(char)[]) b[0 .. n] : "0";
    }

    const(char)[] v;
    pub("$SYS/broker/version", "dreads MQTT 3.1.1");
    immutable up = (now - atomicLoad!(MemoryOrder.raw)(gMqttStartMs)) / 1000;
    static char[40] ub2 = void;
    immutable un = snprintf(ub2.ptr, ub2.length, "%llu seconds", up);
    pub("$SYS/broker/uptime", un > 0 ? cast(const(char)[]) ub2[0 .. un] : "0 seconds");
    immutable cc = atomicLoad!(MemoryOrder.raw)(gMqttClientsConnected);
    num(nb, cc < 0 ? 0 : cast(ulong) cc, v);
    pub("$SYS/broker/clients/connected", v);
    pub("$SYS/broker/clients/total", v); // no offline-session registry: == connected
    num(nb, cast(ulong) atomicLoad!(MemoryOrder.raw)(gMqttMessages), v);
    pub("$SYS/broker/messages/received", v);
    num(nb, cast(ulong) atomicLoad!(MemoryOrder.raw)(gMqttSent), v);
    pub("$SYS/broker/messages/sent", v);
    immutable st = atomicLoad!(MemoryOrder.raw)(gMqttSubTotal);
    num(nb, st < 0 ? 0 : cast(ulong) st, v);
    pub("$SYS/broker/subscriptions/count", v);
    num(nb, cast(ulong) atomicLoad!(MemoryOrder.raw)(gMqttDropped), v);
    pub("$SYS/broker/messages/dropped", v);
    if (gMqttSysBytes)
    {
        num(nb, cast(ulong) atomicLoad!(MemoryOrder.raw)(gMqttBytesRx), v);
        pub("$SYS/broker/bytes/received", v);
        num(nb, cast(ulong) atomicLoad!(MemoryOrder.raw)(gMqttBytesTx), v);
        pub("$SYS/broker/bytes/sent", v);
    }
    // deliver the $SYS batch (mqttDeliverLocal queued into subscriber outboxes)
    mqttFlushDirty();
}

/// Maintenance sweep (per-shard tick): drop every retained message past its v5
/// message-expiry deadline, so expired-but-unscanned entries can't pin the
/// retained byte/topic caps between SUBSCRIBEs (the SUBSCRIBE-time eviction is
/// opportunistic and capped; this is the hard bound). gRetained is TLS, so each
/// shard reaps its own replica. Allocates only when something is actually
/// expired (the `expired` list stays null on the common no-op path).
public void mqttExpireRetained() @trusted nothrow
{
    if (gRetained.length == 0)
        return;
    immutable now = MonoTime.currTime;
    const(char)[][] expired; // local: no static buffer to pin idup'd keys
    try
    {
        foreach (topic, ref r; gRetained)
            if (r.hasExpiry && now >= r.deadline)
                expired ~= topic; // collect; never mutate the AA mid-foreach
        foreach (t; expired)
            if (auto rr = t in gRetained)
            {
                tRetainedBytes -= rr.payload.length + rr.props.length;
                gRetained.remove(cast(string) t);
            }
    }
    catch (Exception)
    {
    }
}

/// Close a local session a NEWER CONNECT (gen) superseded. Same-thread, so the
/// map access is unlocked. Setting closed + waking the socket makes the victim's
/// serve fiber observe the close on its next read and run its normal teardown.
/// `fromDrain` = we are running on the SHARD DRAIN fiber (mqttTakeover), where
/// parking is forbidden: the drain must keep draining gInbound or every lane
/// fills and all cross-shard producers spin forever.
private void takeoverLocal(scope const(char)[] clientId, ulong gen,
        bool fromDrain = false) nothrow @trusted
{
    try
    {
        if (auto p = clientId in tMoving) // it has not got its session yet, and does not get one
            if ((*p).connGen < gen)
            {
                (*p).taken = true;
                closeTcp(*p);
            }
        if (auto pc = clientId in gLocalClients)
        {
            auto victim = *pc;
            if (victim !is null && victim.connGen < gen)
            {
                victim.taken = true;
                if (victim.offline && victim.connected)
                {
                    mqttDiscardParked(victim); // (nobody else would end it before its interval does)
                    return;
                }
                // v5: tell the displaced client WHY (Session taken over, 0x8E)
                // before we close its socket, instead of a bare TCP reset. Only for
                // an ONLINE v5 session (an offline/parked one has no live socket).
                if (victim.connected && victim.protoVer == 5 && !victim.offline)
                {
                    // This courtesy DISCONNECT is BEST-EFFORT and must never park the
                    // SHARD DRAIN fiber: sendTo takes victim.wlock, and the victim's
                    // writer holds that lock across a stalled tcp.write (slow/zero-
                    // window reader). Parking the drain there stops this shard
                    // draining gInbound entirely -> every lane fills and every
                    // shardEnqueue producer spins in its yield-retry forever, hanging
                    // all cross-shard traffic for this shard's keys (remote DoS from
                    // one slow reader + one cross-shard CONNECT for the same id).
                    // From the drain we therefore send ONLY when the lock is free; a
                    // held lock means the write is already stalled, so the DISCONNECT
                    // could not reach the peer before the tcp.close() below anyway.
                    // The takeover itself (close + wake) proceeds either way, and the
                    // serve-fiber path (fromDrain=false) keeps the blocking send.
                    bool maySend = true;
                    if (fromDrain)
                    {
                        maySend = victim.wlock.tryLock();
                        if (maySend)
                            victim.wlock.unlock(); // sendTo re-locks below; there is NO
                        // yield between this unlock and that lock, so under cooperative
                        // scheduling no other fiber can take it in between (and
                        // TaskMutex is non-recursive, so we must not hold it here)
                    }
                    if (maySend)
                    {
                        // PER-CALL (NOT static): sendTo's raw-TCP path hands db.data
                        // straight to tcp.write, which yields on backpressure while
                        // referencing it. A TLS static shared across connections'
                        // takeover would be db.clear()'d + refilled by a sibling
                        // during that park -> the victim gets another client's bytes.
                        ByteBuffer db;
                        db.clear();
                        mqttServerDisconnect(db, 0x8E); // Session taken over
                        sendTo(victim, db.data);
                    }
                }
                victim.closed = true;
                try
                    victim.flushEvt.emit();
                catch (Exception)
                {
                }
                try
                    victim.tcp.close(); // wakes its serve fiber -> teardown
                catch (Exception)
                {
                }
            }
        }
    }
    catch (Exception)
    {
    }
}

/// A CONNECT on another shard took over `clientId` (drain's mqttConnect fan-in).
/// Runs ON THE DRAIN FIBER -> fromDrain=true: never park on a victim's write lock.
public void mqttTakeover(scope const(char)[] clientId, ulong gen) nothrow @trusted
{
    takeoverLocal(clientId, gen, true);
}

/// A delivery to a session whose client is away: QoS 1 and 2 wait in `heldQ`, QoS 0 in the obox.
pragma(inline, false) private bool deliverAway(MqttConn s, ref Match m, scope const(char)[] topic,
        scope const(char)[] payload, scope const(char)[] props, scope const(uint)[] subIds,
        ubyte pubQos, bool retain) nothrow @trusted
{
    immutable v5 = s.protoVer == 5;
    immutable keeps = m.rap && retain;
    immutable qos = pubQos < m.qos ? pubQos : m.qos;
    static ByteBuffer pre, pkt; // TLS, no yield here
    auto all = props;
    if (v5 && (subIds.length != 0 || m.subId != 0))
    {
        pre.clear();
        void one(uint id)
        {
            if (id == 0)
                return;
            pre.appendByte(cast(char) 0x0B); // subscription-identifier
            encodeVarint(pre, id);
        }

        foreach (id; subIds)
            one(id);
        if (subIds.length == 0)
            one(m.subId);
        pre.append(props);
        all = cast(const(char)[]) pre.data;
    }
    if (qos >= 1)
    {
        if (hold(s, topic, payload, all, qos, keeps))
            return true;
        atomicOp!"+="(gMqttDropped, 1);
        return false;
    }
    pkt.clear();
    buildPublish(pkt, topic, payload, keeps, v5, all);
    if ((s.maxPktSize != 0 && pkt.length > s.maxPktSize) || s.obox.length + pkt.length > MQTT_OBOX_CAP)
    {
        atomicOp!"+="(gMqttDropped, 1);
        return false;
    }
    if (v5)
        if (immutable e = msgExpiryFromProps(props)) // for mqttExpireOfflineQueue
            try
                s.oExprQ ~= OExpiry(s.obox.length, MonoTime.currTime + dur!"seconds"(e));
            catch (Exception)
            {
            }
    s.obox.append(pkt.data);
    return true;
}

/// Keep a retained message in this thread's map. False when it is not to be delivered: one
/// that is read at start, or the mark that ends those.
pragma(inline, false) private bool retainedStore(scope const(char)[] topic, scope const(char)[] payload,
        ulong seq, ubyte pubQos, scope const(char)[] props) nothrow @trusted
{
    if (pubQos & RETAIN_END)
    {
        mqttLoadBegin(seq);
        if (seq == tLoad)
            tLoadsEnded++;
        return false;
    }
    immutable loading = (pubQos & RETAIN_LOAD) != 0;
    pubQos &= 3;
    try
    {
        auto old = topic in gRetained;
        // seq-gated: apply only a strictly newer op (converges every shard
        // regardless of the order the SPSC lanes deliver same-topic writes
        // from different origins). A tombstone (empty payload) keeps its seq
        // so a late lower-seq SET is rejected, not resurrected.
        if (old !is null && seq <= old.seq)
        {
            // stale replica write: ignore
        }
        else if (old !is null)
        {
            // both payload AND stored props count against the byte cap (the
            // byte-cap lesson: a topic-count cap over variable props is no RAM
            // bound); the old entry's props are discounted on replace.
            immutable oldLen = old.payload.length + old.props.length;
            if (payload.length == 0)
            {
                // tombstone (delete): TTL'd so the sweep reaps it (see above)
                gRetained[cast(string) topic] = Retained(null, seq, null,
                        MonoTime.currTime + dur!"seconds"(MQTT_TOMBSTONE_TTL_S), true);
                tRetainedBytes -= oldLen;
            }
            else
            {
                Retained r = makeRetained(payload, seq, props, pubQos);
                immutable newLen = r.payload.length + r.props.length;
                if (tRetainedBytes - oldLen + newLen <= MQTT_MAX_RETAINED_BYTES)
                {
                    gRetained[cast(string) topic] = r;
                    tRetainedBytes += newLen - oldLen;
                }
                else
                    atomicOp!"+="(gMqttRetainedDropped, 1);
            }
        }
        else // new topic
        {
            if (payload.length == 0)
            {
                // tombstone on an absent topic: seq-stamped, topic-count-capped,
                // and TTL'd so an empty-retain flood to distinct topics can't
                // permanently pin the cap (the sweep reaps it after the TTL)
                if (gRetained.length < MQTT_MAX_RETAINED_TOPICS)
                    gRetained[topic.idup] = Retained(null, seq, null,
                            MonoTime.currTime + dur!"seconds"(MQTT_TOMBSTONE_TTL_S), true);
                else
                    atomicOp!"+="(gMqttRetainedDropped, 1);
            }
            else
            {
                Retained r = makeRetained(payload, seq, props, pubQos);
                immutable newLen = r.payload.length + r.props.length;
                if (gRetained.length < MQTT_MAX_RETAINED_TOPICS
                        && tRetainedBytes + newLen <= MQTT_MAX_RETAINED_BYTES)
                {
                    gRetained[topic.idup] = r;
                    tRetainedBytes += newLen;
                }
                else
                    atomicOp!"+="(gMqttRetainedDropped, 1);
            }
        }
    }
    catch (Exception)
    {
    }
    return !loading;
}

/// Deliver a message that was published on THIS thread, on every shard.
pragma(inline, true)
private void mqttDeliver(scope const(char)[] topic, scope const(char)[] payload, bool retain, ulong seq,
        ubyte pubQos, MqttConn publisher, scope const(char)[] props) nothrow @trusted
{
    immutable alone = serving <= 1;
    if (!alone && atomicLoad!(MemoryOrder.acq)(gShareGen) != 0)
        return deliverPicked(topic, payload, retain, seq, pubQos, publisher, props);
    mqttDeliverLocal(topic, payload, retain, seq, pubQos, publisher, props);
    if (!alone && gMqttFanout !is null)
        gMqttFanout(topic, payload, retain, seq, pubQos, props, null, 0, -1);
}

pragma(inline, false) private void deliverPicked(scope const(char)[] topic, scope const(char)[] payload, bool retain,
        ulong seq, ubyte pubQos, MqttConn publisher, scope const(char)[] props) nothrow @trusted
{
    ByteBuffer picks; // (on the stack: the fan-out may yield)
    sharePicks(topic, seq, picks);
    mqttDeliverLocal(topic, payload, retain, seq, pubQos, publisher, props, picks.data);
    if (gMqttFanout !is null)
        gMqttFanout(topic, payload, retain, seq, pubQos, props, picks.data, 0, -1);
}

/// For whom a message was sent on (HOPS_MOVED, see movedWho). False: nobody here, or it waits for the session.
pragma(inline, false) private bool movedFind(scope const(char)[] topic, scope const(char)[] payload, bool retain,
        ulong seq, ubyte pubQos, scope const(char)[] props, scope const(ubyte)[] picks,
        ref Match m, ref uint[] ids, ref int hops) nothrow @trusted
{
    if (picks.length < 3 || picks.length < 3 + 4 * picks[2])
        return false;
    auto id = cast(const(char)[]) picks[3 + 4 * picks[2] .. $];
    try
    {
        if (auto p = id in tMoving)
        {
            if (!(*p).moving.here)
            {
                (*p).moving.early ~= Moving.Early(topic.dup, payload.dup, props.dup, picks.dup, seq, pubQos, retain);
                return false;
            }
            m.c = *p;
        }
        else if (auto p = id in gLocalClients)
            m.c = *p;
        foreach (k; 0 .. picks[2])
            ids ~= pickId(picks[3 + 4 * k .. $]);
    }
    catch (Exception)
    {
    }
    m.qos = picks[0];
    m.rap = (picks[1] & 1) != 0;
    hops = picks[1] >> 1;
    return m.c !is null;
}

/// The groups this shard was picked for and has nobody of (among the matches): others get them. True: it may have yielded.
pragma(inline, false) private bool picksGone(scope const(ubyte)[] picks, scope const(char)[] topic,
        scope const(char)[] payload, bool retain, ulong seq, ubyte pubQos, scope const(char)[] props, ubyte hops) nothrow @trusted
{
    import dreads.shard : tShard;

    ByteBuffer gone;
    for (auto p = picks; p.length >= PICK; p = p[PICK .. $])
        if (p[4] == tShard)
        {
            bool here;
            foreach (ref m; tMatchBuf[0 .. tMatchLen])
                if (m.slot !is null && m.slot.id == pickId(p))
                {
                    here = true;
                    break;
                }
            if (!here)
                gone.append(p[0 .. PICK]);
        }
    if (gone.length == 0)
        return false;
    shareHandOver(gone.data, topic, payload, retain, seq, pubQos, props, hops);
    return true;
}

private struct On // a message to be sent on to where a session has moved
{
    ubyte[] who;
    int to;
}

private On[] tOn; // once all is delivered here: that may yield

pragma(inline, false) private void sendOn(scope const(char)[] topic, scope const(char)[] payload, bool retain,
        ulong seq, ubyte pubQos, scope const(char)[] props) nothrow @trusted
{
    auto on = tOn;
    tOn = null;
    foreach (ref x; on)
        if (x.to == tShard)
            mqttDeliverLocal(topic, payload, retain, seq, pubQos, null, props, x.who, HOPS_MOVED);
        else
            gMqttFanout(topic, payload, retain, seq, pubQos, props, x.who, HOPS_MOVED, x.to);
}

/// `s` moves between shards (see Moving). True: this message is not for it here, or it has had it.
pragma(inline, false) private bool apartTakes(MqttConn s, ref Match m, ulong seq, ubyte pubQos, MqttConn publisher,
        bool sentOn, int hops, scope const(uint)[] subIds) nothrow @trusted
{
    immutable counts = seq != 0 && pubQos != 0 && m.qos != 0;
    if (s.apart == 1)
    {
        // (only the last one of its client here: an earlier one's messages it has too)
        if (counts && s.movedTo >= 0 && gMqttFanout !is null && !(m.noLocal && s is publisher) && hops < 16)
            try
            {
                if (auto p = s.clientId in gLocalClients)
                    if (*p is s)
                        tOn ~= On(movedWho(m, subIds, hops + 1), s.movedTo);
            }
            catch (Exception)
            {
            }
        return true;
    }
    if (MonoTime.currTime > s.moving.until)
    {
        if (!s.moving.last) // (either of the two threads may have been slow)
        {
            s.moving.last = atomicLoad!(MemoryOrder.acq)(s.moving.from.letGo) && caughtUp(s.moving.had);
            s.moving.until = MonoTime.currTime + dur!"msecs"(1500);
        }
        else
        {
            s.apart = 0;
            s.moving = null;
        }
    }
    if (s.apart != 0 && counts)
        try
        {
            immutable from = cast(size_t)(seq >> 52) - 1; // (a retained message's is from no shard)
            if (!sentOn && from < s.moving.had.length && seq <= s.moving.had[from])
                return true; // the other shard had it, or sends it on
            if (seq in s.moving.seen[0] || seq in s.moving.seen[1])
                return true;
            s.moving.seen[0][seq] = true;
        }
        catch (Exception)
        {
        }
    return false;
}

/// Deliver `topic`/`payload` to THIS thread's matching subscribers, and update
/// this thread's retained map when asked. Called for local publishes AND for
/// fan-in from other shards (the drain's mqttPub case).
/// `seq` is the message's cross-shard id: the retained sequence for a retained
/// publish, else a per-shard publish id (nextPubId).
/// 0 = shard-local publish (no fan-out): shared subs use local round-robin.
/// `picks`: see sharePicks. `hops` > 0: handed over to this shard for those alone.
public void mqttDeliverLocal(scope const(char)[] topic, scope const(char)[] payload,
        bool retain, ulong seq, ubyte pubQos = 0, MqttConn publisher = null,
        scope const(char)[] props = null, scope const(ubyte)[] picks = null, ubyte hops = 0) nothrow @trusted
{
    if (retain && !hops)
    {
        if (!retainedStore(topic, payload, seq, pubQos, props))
            return;
    }
    if (atomicLoad!(MemoryOrder.raw)(gMqttSubTotal) == 0)
        return;
    tMatchLen = 0;
    Match moved = void; // sent on to one session
    uint[] movedIds;
    int movedHops;
    if (hops == HOPS_MOVED)
    {
        moved = Match.init;
        if (!movedFind(topic, payload, retain, seq, pubQos, props, picks, moved, movedIds, movedHops))
            return;
        tMatchLen = 1; // (only for the count below)
    }
    else
    {
        if (immutable from = hops ? 0 : seq >> 52) // (what was handed over comes by another lane, late)
            tLastPub[from - 1] = seq;
        trieMatch(gTrieRoot, topic, 0);
        if (picks.length && picksGone(picks, topic, payload, retain, seq, pubQos, props, hops))
        {
            tMatchLen = 0;
            trieMatch(gTrieRoot, topic, 0);
        }
    }
    if (tMatchLen == 0)
        return;
    {
        import core.atomic : atomicOp;

        atomicOp!"+="(gMqttSent, cast(ulong) tMatchLen); // $SYS messages/sent
    }
    // QoS0 packet built ONCE and shared (the hot path); QoS1 subscribers get a
    // per-conn packet with their own packet-id (a separate, slower branch that
    // does NOT touch the QoS0 fast path).
    static ByteBuffer pkt; // TLS: the shared QoS0 publish (v3)
    static ByteBuffer pktV5; // TLS: the shared QoS0 publish (v5, empty props)
    static ByteBuffer q1; // TLS: a per-subscriber QoS1 publish
    pkt.clear();
    buildPublish(pkt, topic, payload, false);
    bool pktV5built = false; // build the v5 variant lazily (only if a v5 sub matches)
    // The coalesced subscription-identifiers for the CURRENT delivery: when a
    // client has several overlapping subscriptions matching this topic, all of
    // their ids ride ONE PUBLISH (deliverTo reads this; empty => use m.subId).
    const(uint)[] coSubIds = null;
    scope (exit)
        if (tOn.length)
            sendOn(topic, payload, retain, seq, pubQos, props);
    // Deliver one message to one matched subscriber (QoS/no-local/RAP-aware).
    // Returns TRUE iff the message was actually queued to the subscriber — a
    // shared-subscription round-robin uses this to FALL THROUGH to the next group
    // member when the chosen one is ineligible (no-local-publisher, obox full, or
    // over maxPktSize), so a message is never lost for the whole group.
    bool deliverTo(ref Match m) @trusted nothrow
    {
        import core.builtins : expect;

        auto s = m.c;
        if (s.closed)
            return false;
        // Cross-shard resume: a session FROZEN for a reconnect on another shard
        // is a short-lived redirect — its obox is being adopted there, so don't
        // pile into it, but send it on (see Moving). `expect(..., false)`: never true on
        // the delivery hot path except for a second about a rare cross-shard reconnect.
        if (expect(s.apart != 0, false) && apartTakes(s, m, seq, pubQos, publisher, hops == HOPS_MOVED, movedHops, coSubIds))
            return true;
        if (m.noLocal && s is publisher)
            return false; // v5 no-local: don't echo the publisher's own message back
        immutable v5 = s.protoVer == 5;
        if (expect(s.offline, false))
            return deliverAway(s, m, topic, payload, props, coSubIds, pubQos, retain);
        // v5 outbound topic alias: map this topic to a short alias for a client
        // that advertised topic-alias-maximum. First delivery of a topic REGISTERS
        // it (full topic + alias); later ones REUSE (empty topic + alias). The
        // mapping is recorded only after a successful queue (recordAlias), so a
        // dropped registration never strands the client on an unknown alias.
        const(char)[] outTopic = topic;
        ushort aliasVal = 0;
        bool aliasRegister = false;
        if (v5 && s.outAliasMax != 0)
        {
            try
            {
                if (auto pa = topic in s.outAlias)
                {
                    aliasVal = *pa;
                    outTopic = null; // reuse: the alias resolves the empty topic
                }
                else if (s.outAliasNext <= s.outAliasMax
                        && s.outAliasBytes + topic.length <= MQTT_MAX_ALIAS_BYTES)
                {
                    aliasVal = s.outAliasNext; // register a new alias for this topic
                    aliasRegister = true;
                }
            }
            catch (Exception)
            {
            }
        }
        void recordAlias()
        {
            if (!aliasRegister)
                return;
            try
            {
                s.outAlias[topic.idup] = aliasVal;
                s.outAliasBytes += topic.length;
            }
            catch (Exception)
            {
            }
            if (s.outAliasNext < ushort.max)
                s.outAliasNext++;
        }
        // v5 property prefix for THIS subscriber: topic-alias (0x23) then
        // subscription-identifier (0x0B), ahead of the forwarded props. Any prefix
        // forces a per-conn one-off packet (can't reuse the pooled v5 packet). The
        // common no-alias/no-subId case leaves `props` untouched — zero extra work.
        static ByteBuffer sidBuf;
        const(char)[] dprops = props;
        // emit the coalesced overlapping-subscription ids, or this match's single
        // id when there was no coalescing (shared subs / non-overlapping)
        immutable bool anySid = coSubIds.length != 0 || m.subId != 0;
        if (v5 && (aliasVal != 0 || anySid))
        {
            sidBuf.clear();
            if (aliasVal != 0)
            {
                sidBuf.appendByte(cast(char) 0x23);
                sidBuf.appendByte(cast(char)(aliasVal >> 8));
                sidBuf.appendByte(cast(char)(aliasVal & 0xFF));
            }
            if (coSubIds.length != 0)
            {
                foreach (sid; coSubIds)
                    if (sid != 0)
                    {
                        sidBuf.appendByte(cast(char) 0x0B); // subscription-identifier
                        encodeVarint(sidBuf, sid);
                    }
            }
            else if (m.subId != 0)
            {
                sidBuf.appendByte(cast(char) 0x0B);
                encodeVarint(sidBuf, m.subId);
            }
            sidBuf.append(props);
            dprops = cast(const(char)[]) sidBuf.data;
        }
        auto plainProps = aliasVal != 0 ? dprops[3 .. $] : dprops; // for a later connection
        // v5 retain-as-published keeps the publisher's retain flag; otherwise a
        // forwarded delivery clears retain [MQTT-3.3.1-9].
        immutable delRetain = m.rap && retain;
        immutable effQos = pubQos < m.qos ? pubQos : m.qos;
        if (effQos >= 1)
        {
            // QoS1/2: assign a packet-id and track it in flight (a saturated
            // window degrades this delivery to QoS0). The window is our own cap
            // tightened by the client's v5 receive-maximum (flow control): we must
            // not hold more unacked QoS1/2 toward it than it advertised.
            immutable size_t win = s.sendMax < MQTT_QOS1_WINDOW ? s.sendMax : MQTT_QOS1_WINDOW;
            // Flow control: deliver immediately only if the client is here, the window has
            // room and nothing waits already (FIFO); otherwise it waits (`hold`) and goes as
            // PUBACK/PUBCOMP free slots, or when the client returns.
            ushort pid = 0;
            if (s.heldQ.length == 0
                && s.inflight.length + s.outQos2.length < win)
                pid = nextDeliveryPid(s);
            if (pid != 0)
            {
                q1.clear();
                if (effQos == 2)
                    buildPublishQos2(q1, outTopic, payload, delRetain, pid, v5, dprops);
                else
                    buildPublishQos1(q1, outTopic, payload, delRetain, pid, v5, dprops);
                if ((s.maxPktSize != 0 && q1.length > s.maxPktSize)
                    || s.obox.length + q1.length > MQTT_OBOX_CAP)
                {
                    atomicOp!"+="(gMqttDropped, 1);
                    return false;
                }
                s.obox.append(q1.data);
                recordAlias(); // registration is now queued: safe to remember it
                try
                {
                    if (effQos == 2)
                        s.outQos2[pid] = 1; // awaiting PUBREC
                    else
                        s.inflight[pid] = true;
                    if (s.sessionExpiry > 0)
                    {
                        if (aliasVal != 0) // (an alias is of this connection only)
                        {
                            q1.clear();
                            if (effQos == 2)
                                buildPublishQos2(q1, topic, payload, delRetain, pid, v5, plainProps);
                            else
                                buildPublishQos1(q1, topic, payload, delRetain, pid, v5, plainProps);
                        }
                        flew(s, pid, cast(const(char)[]) q1.data);
                    }
                }
                catch (Exception)
                {
                }
                if (!s.dirty)
                {
                    s.dirty = true;
                    try
                        tDirty ~= s;
                    catch (Exception)
                    {
                    }
                }
                return true;
            }
            if (hold(s, topic, payload, plainProps, cast(ubyte) effQos, delRetain))
                return true;
            // (too much waits: it goes as QoS 0)
        }
        if (delRetain)
        {
            // rare (retain-as-published, QoS0): the shared packet has retain=0,
            // so build a one-off with the retain bit set
            q1.clear();
            buildPublish(q1, outTopic, payload, true, v5, dprops);
            if ((s.maxPktSize != 0 && q1.length > s.maxPktSize)
                    || s.obox.length + q1.length > MQTT_OBOX_CAP)
            {
                atomicOp!"+="(gMqttDropped, 1);
                return false;
            }
            s.obox.append(q1.data);
            recordAlias();
        }
        else if (v5 && (anySid || aliasVal != 0))
        {
            // per-sub property prefix (subscription-identifier and/or topic-alias):
            // distinct packet, so build a one-off instead of the pooled v5 packet
            q1.clear();
            buildPublish(q1, outTopic, payload, false, true, dprops);
            if ((s.maxPktSize != 0 && q1.length > s.maxPktSize)
                    || s.obox.length + q1.length > MQTT_OBOX_CAP)
            {
                atomicOp!"+="(gMqttDropped, 1);
                return false;
            }
            s.obox.append(q1.data);
            recordAlias();
        }
        else
        {
            if (v5 && !pktV5built)
            {
                pktV5.clear();
                buildPublish(pktV5, topic, payload, false, true, props);
                pktV5built = true;
            }
            immutable plen = v5 ? pktV5.length : pkt.length;
            if ((s.maxPktSize != 0 && plen > s.maxPktSize)
                    || s.obox.length + plen > MQTT_OBOX_CAP)
            {
                atomicOp!"+="(gMqttDropped, 1); // QoS0 drop at a full outbox is spec-legal
                return false;
            }
            s.obox.append(v5 ? pktV5.data : pkt.data);
        }
        if (!s.dirty)
        {
            s.dirty = true;
            try
                tDirty ~= s;
            catch (Exception)
            {
            }
        }
        return true; // queued to the subscriber
    }

    if (hops == HOPS_MOVED)
    {
        coSubIds = movedIds;
        cast(void) deliverTo(moved);
        return;
    }

    // Pass 1: deliver to every NORMAL subscriber; collect shared members per group
    // (their indices into tMatchBuf, in match order) for the round-robin below.
    static size_t[][string] groupIdx; // TLS, reused: group -> member indices
    static string[] groupDead; // TLS scratch: keys to drop (empty last delivery)
    bool anyShared = false;
    try
    {
        // Reset member lists AND drop keys that had no members last delivery, so
        // churned/attacker-chosen $share names can't grow the map without bound.
        groupDead.length = 0;
        foreach (g, ref lst; groupIdx)
        {
            if (lst.length == 0)
                groupDead ~= g;
            else
                lst.length = 0; // active last time: keep capacity, reset length
        }
        foreach (g; groupDead)
            groupIdx.remove(g);
    }
    catch (Exception)
    {
    }
    foreach (i, ref m; tMatchBuf[0 .. tMatchLen])
    {
        if (m.slot !is null)
        {
            anyShared = true;
            try
                // cap distinct groups: a known group keeps working; a NEW group
                // past the cap is skipped for this delivery (bounded map growth)
                // keyed by the (group, filter) slot — a shared subscription is
                // identified by BOTH [MQTT-4.8.2]; a local-mode slot by group
            {
                immutable gk = m.slot.key;
                if (gk in groupIdx || groupIdx.length < MQTT_MAX_SHARE_GROUPS)
                    groupIdx.require(gk, null) ~= i;
            }
            catch (Exception)
            {
            }
            continue;
        }
        if (hops)
            continue; // (they have had it)
        // Non-shared: COALESCE a client's overlapping subscriptions into ONE
        // PUBLISH carrying ALL their subscription-identifiers [MQTT-3.3.4-4] at
        // the HIGHEST matching QoS [MQTT-3.3.4-2]. Deliver once, on the FIRST
        // match for this client; later matches for it are skipped.
        bool firstForClient = true;
        foreach (j; 0 .. i)
            if (tMatchBuf[j].slot is null && tMatchBuf[j].c is m.c)
            {
                firstForClient = false;
                break;
            }
        if (!firstForClient)
            continue;
        tCoSubIds.length = 0;
        ubyte maxQos = 0;
        bool rp = false, anyDeliverable = false;
        foreach (j; i .. tMatchLen)
        {
            auto pm = tMatchBuf[j];
            if (pm.slot !is null || pm.c !is m.c)
                continue;
            if (pm.noLocal && pm.c is publisher)
                continue; // this subscription is no-local-suppressed for its owner
            anyDeliverable = true;
            if (pm.qos > maxQos)
                maxQos = pm.qos;
            rp = rp || pm.rap;
            if (pm.subId != 0)
                try
                    tCoSubIds ~= pm.subId;
                catch (Exception)
                {
                }
        }
        if (!anyDeliverable)
            continue; // every matching subscription was no-local-suppressed
        // noLocal already applied above => agg.noLocal = false (don't re-suppress)
        auto agg = Match(m.c, maxQos, false, rp, null, 0);
        coSubIds = tCoSubIds; // read by deliverTo (multiple 0x0B properties)
        cast(void) deliverTo(agg);
        coSubIds = null;
    }
    // Pass 2: shared subscriptions — ONE member of each group receives the message,
    // chosen round-robin. FALL THROUGH to the next member (in RR order, wrapping)
    // when the chosen one is ineligible (no-local-publisher / obox full / over
    // maxPktSize) so a message is never lost for the whole group.
    if (anyShared)
    {
        // gShareRR keys (RR cursors) are never removed individually; if churned
        // group names have grown it past the cap, drop the lot (RR position loss
        // is a harmless fairness blip) so it can't leak unbounded memory.
        if (gShareRR.length > MQTT_MAX_SHARE_GROUPS)
            try
                gShareRR.clear();
            catch (Exception)
            {
            }
        try
            foreach (g, ref idxs; groupIdx)
            {
                immutable cnt = idxs.length;
                if (cnt == 0)
                    continue;
                // cross-shard: only the shard picked for this message delivers
                if (!shareOwnsDelivery(tMatchBuf[idxs[0]].slot, seq, picks))
                    continue;
                immutable rr = gShareRR.get(g, 0);
                foreach (k; 0 .. cnt)
                    if (deliverTo(tMatchBuf[idxs[(rr + k) % cnt]]))
                        break; // delivered to an eligible member — stop
                gShareRR[g] = rr + 1; // rotate the start for the next message
            }
        catch (Exception)
        {
        }
    }
}

// Round-robin cursor per shared-subscription group (TLS; persists across
// deliveries so successive messages rotate through the group's members).
private size_t[string] gShareRR;

private MqttConn[] tDirty; // TLS: conns with pending deliveries this batch

/// Wake the writer fiber of every conn touched this batch — called once per
/// publish batch (the publisher's serve loop after its parse pass, and the
/// drain after a fan-in pass). CONTAINS NO YIELD: emit only schedules, so
/// tDirty cannot be mutated under this loop and the drain fiber can never be
/// parked on a subscriber's socket (one slow MQTT client used to stall the
/// whole shard's cross-shard traffic from here).
public void mqttFlushDirty() nothrow @trusted
{
    if (tDirty.length == 0)
        return;
    foreach (c; tDirty)
    {
        c.dirty = false;
        try
            c.flushEvt.emit();
        catch (Exception)
        {
        }
    }
    tDirty.length = 0;
    try
        (cast(MqttConn[]) tDirty).assumeSafeAppend;
    catch (Exception)
    {
    }
}

/// Bitwise buffer swap: ByteBuffer disables copying; a raw byte swap is
/// correct here (no interior self-pointers) and guaranteed yield-free.
private void swapBufs(ref ByteBuffer a, ref ByteBuffer b) @nogc nothrow @trusted
{
    import core.stdc.string : memcpy;

    ubyte[ByteBuffer.sizeof] t = void;
    memcpy(t.ptr, &a, ByteBuffer.sizeof);
    memcpy(&a, &b, ByteBuffer.sizeof);
    memcpy(&b, t.ptr, ByteBuffer.sizeof);
}

/// Idle outboxes shrink back to this; a one-time fan-out burst must not pin
/// ~64MB per connection for the life of an otherwise-idle subscriber. Sized
/// ABOVE the steady-state working set (a windowed consumer accumulates a few
/// hundred KB between writes) so the hot path never churns the allocator —
/// only a genuine multi-MB spike gets released.
private enum size_t MQTT_OBOX_KEEP = 4 << 20;

/// The per-connection writer fiber: drains the outbox for as long as the conn
/// lives. Only THIS fiber writes deliveries, so a blocked write blocks only
/// this subscriber; deliverers append to `obox` while a write is in flight on
/// `wbox`. It releases both buffers deterministically on the owning thread at
/// exit — GC finalization would free these malloc-plane blocks from whatever
/// thread ran the collection, poisoning another shard's freelist. The SERVE
/// fiber owns the socket close (and joins this fiber), so a writer parked in a
/// stalled tcp.write is unblocked when the serve side closes the fd — the
/// stuck-writer-can-never-be-reaped hole the previous design left.
private void mqttWriter(MqttConn c) nothrow
{
    // Release only wbox here; obox is released by mqttTeardown, so a session held
    // offline (model A) keeps its queued obox while the writer is parked.
    scope (exit)
        c.wbox.release();
    for (;;)
    {
        // Park while there's nothing to send OR while offline — a dead socket
        // must NOT be written (model A: the serve fiber owns the offline/expiry;
        // deliveries accumulate in obox as the offline queue meanwhile).
        while (!c.closed && (c.obox.empty || c.offline))
        {
            immutable ec = () @trusted {
                try
                    return c.flushEvt.emitCount;
                catch (Exception)
                    return 0;
            }();
            if (c.closed || (!c.obox.empty && !c.offline))
                break;
            try
                c.flushEvt.wait(ec);
            catch (Exception)
            {
            }
        }
        if (c.closed)
            return;
        if (c.obox.empty || c.offline)
            continue;
        swapBufs(c.obox, c.wbox); // no yield between check and swap
        if (!sendTo(c, c.wbox.data))
        {
            // Socket died mid-write: do NOT kill the writer (a reconnect needs
            // it). Mark offline and park; the serve fiber drives the will/expiry
            // and wakes us on rebind. The in-flight wbox is dropped — QoS0 loss
            // is spec-legal, QoS1/2 are redelivered (`flights`) on reconnect.
            c.offline = true;
            continue;
        }
        c.wbox.trim(MQTT_OBOX_KEEP); // release a burst-grown block back down
    }
}

/// After emitting a server DISCONNECT: keep the READ side open for a short window,
/// draining (and discarding) whatever the peer still sends, so the peer can READ
/// the DISCONNECT before we close. A full close() while the peer is mid-write
/// makes its next send RST (BrokenPipe) — the peer would never see the reason.
/// Returns as soon as the peer closes (waitForData false) or the window elapses.
private void mqttLingerClose(MqttConn c) nothrow @trusted
{
    ubyte[512] scratch = void;
    immutable deadline = MonoTime.currTime + dur!"msecs"(500);
    for (;;)
    {
        immutable left = deadline - MonoTime.currTime;
        if (left <= Duration.zero)
            break;
        bool alive;
        try
            alive = c.tcp.waitForData(left);
        catch (Exception)
            alive = false;
        if (!alive)
            break; // peer closed, or the linger window elapsed
        immutable avail = () @trusted {
            try
                return c.tcp.leastSize;
            catch (Exception)
                return cast(ulong) 0;
        }();
        if (avail == 0)
            break;
        immutable n = avail > scratch.length ? scratch.length : cast(size_t) avail;
        try
            c.tcp.read(scratch[0 .. n]); // drain + discard
        catch (Exception)
            break;
    }
}

/// May its user have all it is subscribed to?
private bool mayHold(MqttConn c) nothrow
{
    foreach (f; c.filters)
        if (!aclMayDo(c.aclUser, Does.subscribe, f, mqttHasWildcard(f)))
            return false;
    return true;
}

/// Rights have changed: whoever is subscribed to what they may not have any more is disconnected (as with RESP).
/// The sessions of those who are away are looked at when they come back.
public void mqttRightsChanged() nothrow
{
    MqttConn[] all;
    try
        all = gLocalClients.values;
    catch (Exception)
        return;
    foreach (c; all)
        if (!c.offline && !mayHold(c))
            closeTcp(c);
}

/// For INFO: how much waits for the clients of this thread's sessions, sent and not acknowledged
/// or not sent yet. (Counted when it is asked for: the deliveries do not pay for it.)
public ulong mqttWaitingBytes() nothrow @trusted
{
    ulong n;
    try
        foreach (c; gLocalClients)
        {
            if (atomicLoad(c.redirect) || c.taken)
                continue; // (another thread has it)
            n += c.obox.length + c.wbox.length + c.heldBytes;
            foreach (ref f; c.flights)
                n += f.pkt.length;
        }
    catch (Exception)
    {
    }
    return n;
}

version (DreadsDashboard)
{
    /// For the dashboard: this thread's sessions, with their client or waiting for it.
    package void mqttLive(ref ByteBuffer o) nothrow @trusted
    {
        import dreads.skinview : jsonField, jsonFlag, jsonName, jsonNext, jsonText, MOST;

        size_t n;
        o.append(`{"sessions":[`);
        try
            foreach (c; gLocalClients)
            {
                if (atomicLoad(c.redirect) || c.taken || ++n > MOST)
                    continue;
                jsonNext(o);
                o.append("{");
                jsonField(o, "name", c.clientId);
                jsonField(o, "user", c.aclUser is null ? "" : c.aclUser.name);
                jsonField(o, "version", c.protoVer);
                jsonFlag(o, "away", c.offline);
                jsonField(o, "waiting", c.obox.length + c.wbox.length + c.heldBytes);
                jsonField(o, "filterCount", c.filters.length);
                jsonName(o, "filters");
                o.append("[");
                foreach (f; c.filters[0 .. $ > 20 ? 20 : $])
                {
                    jsonNext(o);
                    jsonText(o, f);
                }
                o.append("]}");
            }
        catch (Exception)
        {
        }
        o.append("]");
        jsonField(o, "count", n);
        o.append("}");
    }

    /// ditto, what every thread knows: what is retained.
    package void mqttKnown(ref ByteBuffer o) nothrow @trusted
    {
        import dreads.skinview : jsonBody, jsonField, jsonNext, MOST;

        size_t n;
        o.append(`{"retained":[`);
        foreach (t, ref r; gRetained)
        {
            if (r.payload.length == 0 || r.hasExpiry && r.deadline <= MonoTime.currTime || ++n > MOST)
                continue;
            jsonNext(o);
            o.append("{");
            jsonField(o, "topic", t);
            jsonField(o, "qos", r.qos);
            jsonBody(o, r.payload, 200);
            o.append("}");
        }
        o.append("]");
        jsonField(o, "count", n);
        o.append("}");
    }
}

private void closeTcp(MqttConn c) nothrow
{
    try
        c.tcp.close();
    catch (Exception)
    {
    }
}

/// Byte length of `v` encoded as a remaining-length varint (1-4 bytes).
private uint varintSize(uint v) @nogc nothrow pure
{
    if (v < 128)
        return 1;
    if (v < 16384)
        return 2;
    if (v < 2097152)
        return 3;
    return 4;
}

private void buildPublish(ref ByteBuffer o, scope const(char)[] topic,
        scope const(char)[] payload, bool retain, bool v5 = false,
        scope const(char)[] props = null) @nogc nothrow
{
    o.appendByte(cast(char)((PT_PUBLISH << 4) | (retain ? 1 : 0))); // QoS 0 out
    encodeVarint(o, cast(uint)(2 + topic.length
            + (v5 ? varintSize(cast(uint) props.length) + props.length : 0)
            + payload.length));
    o.appendByte(cast(char)(topic.length >> 8));
    o.appendByte(cast(char)(topic.length & 0xFF));
    o.append(topic);
    if (v5) // v5 property block: length varint + the forwarded properties
    {
        encodeVarint(o, cast(uint) props.length);
        o.append(props);
    }
    o.append(payload);
}

/// QoS1 PUBLISH (DUP=0): fixed header 0x32|retain, then topic, packet-id, payload.
private void buildPublishQos1(ref ByteBuffer o, scope const(char)[] topic,
        scope const(char)[] payload, bool retain, ushort pid, bool v5 = false,
        scope const(char)[] props = null) @nogc nothrow
{
    o.appendByte(cast(char)((PT_PUBLISH << 4) | 0x02 | (retain ? 1 : 0)));
    encodeVarint(o, cast(uint)(2 + topic.length + 2
            + (v5 ? varintSize(cast(uint) props.length) + props.length : 0)
            + payload.length));
    o.appendByte(cast(char)(topic.length >> 8));
    o.appendByte(cast(char)(topic.length & 0xFF));
    o.append(topic);
    o.appendByte(cast(char)(pid >> 8));
    o.appendByte(cast(char)(pid & 0xFF));
    if (v5)
    {
        encodeVarint(o, cast(uint) props.length);
        o.append(props);
    }
    o.append(payload);
}

/// QoS2 PUBLISH (DUP=0): fixed header 0x34|retain, then topic, packet-id, payload.
private void buildPublishQos2(ref ByteBuffer o, scope const(char)[] topic,
        scope const(char)[] payload, bool retain, ushort pid, bool v5 = false,
        scope const(char)[] props = null) @nogc nothrow
{
    o.appendByte(cast(char)((PT_PUBLISH << 4) | 0x04 | (retain ? 1 : 0)));
    encodeVarint(o, cast(uint)(2 + topic.length + 2
            + (v5 ? varintSize(cast(uint) props.length) + props.length : 0)
            + payload.length));
    o.appendByte(cast(char)(topic.length >> 8));
    o.appendByte(cast(char)(topic.length & 0xFF));
    o.append(topic);
    o.appendByte(cast(char)(pid >> 8));
    o.appendByte(cast(char)(pid & 0xFF));
    if (v5)
    {
        encodeVarint(o, cast(uint) props.length);
        o.append(props);
    }
    o.append(payload);
}

/// Next outbound packet-id for `c` not already in flight on EITHER the QoS1 or
/// the QoS2 handshake (one shared id space; skips 0).
private ushort nextDeliveryPid(MqttConn c) @trusted nothrow
{
    foreach (_; 0 .. 65535)
    {
        immutable pid = c.nextPid;
        c.nextPid = c.nextPid == 0xFFFF ? 1 : cast(ushort)(c.nextPid + 1);
        bool used = false;
        try
            used = (pid in c.inflight) !is null || (pid in c.outQos2) !is null;
        catch (Exception)
        {
        }
        if (pid != 0 && !used)
            return pid;
    }
    return 0; // window saturated (all ids in flight)
}

/// Release held QoS1/2 deliveries (flow control) into freed send-window slots, in
/// FIFO order, until the window is full again or the hold-queue drains. Called
/// after a PUBACK/PUBCOMP frees a slot, and after a reconnect resumes the window.
/// Each released message is assigned a fresh packet-id, queued to obox, and
/// tracked in flight exactly like an immediate QoS1/2 delivery.
private void mqttReleaseHeld(MqttConn s) nothrow @trusted
{
    if (s.heldQ.length == 0 || s.offline || s.apart == 1) // (1: they are another connection's now, this very array)
        return;
    immutable v5 = s.protoVer == 5;
    immutable size_t win = s.sendMax < MQTT_QOS1_WINDOW ? s.sendMax : MQTT_QOS1_WINDOW;
    static ByteBuffer q1; // TLS
    while (s.heldAt < s.heldQ.length && s.inflight.length + s.outQos2.length < win)
    {
        auto h = s.heldQ[s.heldAt];
        long left = 0;
        if (h.expires)
            left = (h.deadline - MonoTime.currTime).total!"msecs";
        if (!h.expires || left > 0)
        {
            immutable pid = nextDeliveryPid(s);
            if (pid == 0)
                break; // no free id despite window room (defensive)
            q1.clear();
            if (h.qos == 2)
                buildPublishQos2(q1, h.topic, h.payload, h.retain, pid, v5, h.props);
            else
                buildPublishQos1(q1, h.topic, h.payload, h.retain, pid, v5, h.props);
            if (h.expires) // what is left of it [MQTT-3.3.2-6]
            {
                immutable at = expiryValueOffsetInPacket(q1.data);
                immutable secs = cast(uint)((left + 999) / 1000);
                if (at >= 0)
                    foreach (k; 0 .. 4)
                        q1.data[cast(size_t) at + k] = cast(ubyte)(secs >> ((3 - k) * 8));
            }
            if (s.maxPktSize != 0 && q1.length > s.maxPktSize)
                atomicOp!"+="(gMqttDropped, 1); // the client does not take it
            else if (s.obox.length + q1.length > MQTT_OBOX_CAP)
                break; // (it does not read: later)
            else
            {
                s.obox.append(q1.data);
                try
                {
                    if (h.qos == 2)
                        s.outQos2[pid] = 1; // awaiting PUBREC
                    else
                        s.inflight[pid] = true;
                }
                catch (Exception)
                {
                }
                flew(s, pid, cast(const(char)[]) q1.data, h.saved ? h.seq : 0);
                if (!s.dirty)
                {
                    s.dirty = true;
                    try
                        tDirty ~= s;
                    catch (Exception)
                    {
                    }
                }
            }
        }
        s.heldBytes -= h.data.length;
        if (h.saved)
            forget(s, h.seq);
        s.heldQ[s.heldAt++] = HeldPub.init;
    }
    if (s.heldAt == s.heldQ.length)
    {
        s.heldQ = null;
        s.heldAt = 0;
    }
    else if (s.heldAt >= 1024 && s.heldAt * 2 > s.heldQ.length)
        try
        {
            s.heldQ = s.heldQ[s.heldAt .. $].dup;
            s.heldAt = 0;
        }
        catch (Exception)
        {
        }
}

/// The client is back: what it had not acknowledged goes again, in order [MQTT-4.4.0-1,
/// 4.6.0-1], and then what waited for it.
private void mqttRedeliver(MqttConn c) nothrow @trusted
{
    import std.algorithm.sorting : sort;

    try
    {
        ByteBuffer late; // QoS 0 of while it was away
        late.append(c.obox.data);
        c.obox.clear();
        auto pids = c.flights.keys;
        pids.sort!((a, b) => c.flights[a].seq < c.flights[b].seq);
        foreach (pid; pids)
        {
            auto pkt = c.flights[pid].pkt;
            if (pkt.length)
            {
                c.obox.appendByte(cast(char)(pkt[0] | 0x08)); // DUP
                c.obox.append(pkt[1 .. $]);
            }
            else
            {
                char[4] rel = [cast(char)((PT_PUBREL << 4) | 0x02), 2, cast(char)(pid >> 8), cast(char)(pid & 0xFF)];
                c.obox.append(rel[]);
            }
        }
        c.obox.append(late.data);
    }
    catch (Exception)
    {
    }
    mqttReleaseHeld(c);
}

// What a session is owed is in its record too: what is not acknowledged ('F') and what waits
// ('H'), each in a field "\0\0" and its number of 8 bytes. (No subscription is called so.) It is
// written when the server stops and, with `mqtt-durable-queue yes`, some times a second, by one
// fiber for all sessions of the shard: what is acknowledged before that never gets there.

/// `mqtt-durable-queue`
public __gshared bool gMqttDurable;
/// How many threads serve clients (shards, or those of --threads).
public __gshared uint serving = 1;

private enum JOURNAL_EVERY = 100.msecs;
private MqttConn[] tJournal; // sessions with something to write
private LocalManualEvent tJournalEvt;
private bool tJournaling; // the fiber runs

private bool isName(scope const(char)[] field) nothrow
{
    return field.length == 10 && field[0] == '\0' && field[1] == '\0';
}

private void journal(MqttConn c) nothrow @trusted
{
    if (c.inJournal)
        return;
    c.inJournal = true;
    try
    {
        tJournal ~= c;
        if (!tJournaling)
        {
            tJournaling = true;
            tJournalEvt = createManualEvent();
            cast(void) runTask(&journalRun);
        }
        else if (tJournal.length == 1)
            tJournalEvt.emit();
    }
    catch (Exception)
    {
    }
}

private void journalRun() nothrow
{
    import vibe.core.core : sleep;

    for (;;)
        try
        {
            for (;;)
            {
                immutable ec = tJournalEvt.emitCount;
                if (tJournal.length)
                    break;
                tJournalEvt.waitUninterruptible(ec);
            }
            sleep(JOURNAL_EVERY);
            auto now = tJournal;
            tJournal = null;
            foreach (c; now)
            {
                c.inJournal = false;
                journalWrite(c, gMqttDurable);
            }
            if (gMqttFlush !is null)
                gMqttFlush(); // (another shard's log is written before it answers)
        }
        catch (Exception)
        {
        }
}

/// Something in the record is over.
private void forget(MqttConn c, ulong seq) nothrow
{
    try
        c.gone ~= seq;
    catch (Exception)
    {
    }
    journal(c);
}

/// Wait until `c` writes no more.
private void written(MqttConn c) nothrow
{
    import vibe.core.core : sleep;

    while (atomicLoad(c.writing))
        try
            sleep(1.msecs);
        catch (Exception)
        {
        }
}

private ulong num(ref const(char)[] v, int bytes) nothrow
{
    ulong x = 0;
    if (v.length < bytes)
        v = null;
    else
    {
        foreach (c; v[0 .. bytes])
            x = x << 8 | c;
        v = v[bytes .. $];
    }
    return x;
}

/// Bring the record of `c` up to date; with what is new only if `all`.
private void journalWrite(MqttConn c, bool all) nothrow @trusted
{
    import dreads.stream : nowMs;

    // (is it still this connection's session?)
    bool mine() nothrow
    {
        return !c.taken && !c.discard && c.sessionExpiry != 0 && !atomicLoad(c.redirect);
    }

    if (c.before !is null)
    {
        written(c.before);
        c.before = null;
    }
    if (gMqttExec is null || c.clientId.length == 0 || !mine)
        return;
    written(c);
    atomicStore(c.writing, true);
    scope (exit)
        atomicStore(c.writing, false);
    ByteBuffer kb, rb, b;
    sessKey(c.clientId, kb);
    enum MOST = 1024; // names and values in one command
    size_t[] ends; // of each in b
    const(char)[][] a; // the command
    size_t n;
    static void be(char[] to, ulong x) nothrow @nogc
    {
        foreach_reverse (ref ch; to)
        {
            ch = cast(char) x;
            x >>= 8;
        }
    }

    void name(ulong seq)
    {
        if (ends is null)
        {
            ends = new size_t[MOST];
            a = new const(char)[][MOST + 2];
        }
        char[10] f = 0;
        be(f[2 .. 10], seq);
        b.append(f[]);
        ends[n++] = b.length;
    }

    void send(string cmd)
    {
        if (n == 0)
            return;
        a[0] = cmd;
        a[1] = cast(const(char)[]) kb.data;
        size_t at;
        foreach (i, e; ends[0 .. n])
        {
            a[2 + i] = cast(const(char)[]) b.data[at .. e];
            at = e;
        }
        gMqttExec(a[0 .. 2 + n], rb); // (yields)
        b.clear();
        n = 0;
    }

    bool full() nothrow
    {
        return n == MOST || b.length >= 1 << 20;
    }

    try
    {
        if (all)
        {
            c.kept = true;
            foreach (pid; c.flights.keys)
            {
                auto x = pid in c.flights;
                if (x is null || x.saved)
                    continue;
                x.at |= Flight.SAVED; // (now: what is acknowledged meanwhile has to be taken out again)
                name(x.seq);
                char[12] f = 'F';
                f[1] = (pid in c.outQos2) !is null ? 2 : 1;
                be(f[2 .. 4], pid);
                be(f[4 .. 12], c.was.get(pid, 0));
                b.append(f[]);
                b.append(x.pkt);
                ends[n++] = b.length;
                if (full)
                {
                    send("hset");
                    if (!mine)
                        return;
                }
            }
            // those not there yet are the last ones
            size_t from = c.heldQ.length;
            while (from > c.heldAt && !c.heldQ[from - 1].saved)
                from--;
            for (ulong next = from < c.heldQ.length ? c.heldQ[from].seq : 0; next;)
            {
                // (the queue may have moved while it was written)
                size_t k = c.heldAt, end = c.heldQ.length;
                while (k < end)
                {
                    immutable mid = (k + end) / 2;
                    if (c.heldQ[mid].seq < next)
                        k = mid + 1;
                    else
                        end = mid;
                }
                next = 0;
                for (; k < c.heldQ.length; k++)
                {
                    auto h = &c.heldQ[k];
                    if (full)
                    {
                        next = h.seq;
                        break;
                    }
                    h.saved = true;
                    name(h.seq);
                    char[19] f = 'H';
                    f[1] = h.qos;
                    f[2] = h.retain;
                    be(f[3 .. 11], h.expires ? nowMs() + (h.deadline - MonoTime.currTime).total!"msecs" : 0);
                    be(f[11 .. 15], h.topicLen);
                    be(f[15 .. 19], h.payloadLen);
                    b.append(f[]);
                    b.append(h.data);
                    ends[n++] = b.length;
                }
                if (next)
                {
                    send("hset");
                    if (!mine)
                        return;
                }
            }
            send("hset");
            if (!mine)
                return;
        }
        while (c.gone.length)
        {
            auto g = c.gone;
            c.gone = null;
            foreach (i, seq; g)
            {
                name(seq);
                if (n == MOST || i + 1 == g.length)
                    send("hdel");
            }
        }
    }
    catch (Exception)
    {
    }
}

private void queueRead(MqttConn c, scope const(char)[][] fields) nothrow @trusted
{
    import dreads.stream : nowMs;
    import std.algorithm.sorting : sort;

    static struct Kept
    {
        ulong seq;
        const(char)[] v;
    }

    try
    {
        Kept[] all;
        bool[ulong] over; // what has become something else, and was not taken out in time
        for (size_t i = 0; i + 1 < fields.length; i += 2)
            if (isName(fields[i]) && fields[i + 1].length)
            {
                auto n = fields[i][2 .. $];
                auto k = Kept(n.num(8), fields[i + 1]);
                all ~= k;
                if (k.v.length >= 12 && k.v[0] == 'F')
                {
                    auto w = k.v[4 .. $];
                    if (immutable was = w.num(8))
                        over[was] = true;
                }
            }
        all.sort!((a, b) => a.seq < b.seq);
        c.kept = all.length != 0;
        foreach (ref k; all)
        {
            c.flightSeq = k.seq;
            if (k.seq in over)
            {
                forget(c, k.seq);
                continue;
            }
            auto v = k.v;
            if (v.num(1) == 'F')
            {
                immutable qos = v.num(1);
                immutable pid = cast(ushort) v.num(2);
                immutable was = v.num(8);
                if (pid == 0)
                    continue;
                if (qos == 2)
                    c.outQos2[pid] = v.length ? 1 : 2;
                else
                    c.inflight[pid] = true;
                c.flights[pid] = Flight(k.seq | Flight.SAVED, v.idup);
                if (was)
                    c.was[pid] = was;
                c.nextPid = pid == 0xFFFF ? 1 : cast(ushort)(pid + 1);
            }
            else
            {
                HeldPub h;
                h.seq = k.seq;
                h.saved = true;
                h.qos = cast(ubyte) v.num(1);
                h.retain = v.num(1) != 0;
                immutable at = v.num(8);
                h.topicLen = cast(uint) v.num(4);
                h.payloadLen = cast(uint) v.num(4);
                h.data = v.dup;
                if (h.data.length < cast(size_t) h.topicLen + h.payloadLen || h.topicLen == 0)
                    continue;
                if (at)
                {
                    h.expires = true;
                    h.deadline = MonoTime.currTime + dur!"msecs"(cast(long) at - cast(long) nowMs());
                }
                c.heldQ ~= h;
                c.heldBytes += h.data.length;
            }
        }
    }
    catch (Exception)
    {
    }
}

/// The server stops. First on every shard: clients out (no will: nobody has gone wrong), so
/// that no publish is under way.
public void mqttStop() nothrow @trusted
{
    try
        foreach (c; gLocalClients.values)
        {
            c.willTopic = null;
            if (!c.offline)
                closeTcp(c);
        }
    catch (Exception)
    {
    }
}

/// Whether all have left. Then what waits for those that will return is written.
public bool mqttStopped() nothrow @trusted
{
    try
        foreach (c; gLocalClients.values)
            if (!c.offline)
                return false;
    catch (Exception)
    {
    }
    return true;
}

public void mqttStopWrite() nothrow @trusted
{
    try
        foreach (c; gLocalClients.values)
            if (!c.taken && !atomicLoad(c.redirect))
                journalWrite(c, true);
    catch (Exception)
    {
    }
}

private bool sendTo(MqttConn c, scope const(ubyte)[] bytes) nothrow
{
    import dreads.tls : legSend;

    if (gMqttSysBytes && bytes.length)
    {
        import core.atomic : atomicOp;

        atomicOp!"+="(gMqttBytesTx, cast(ulong) bytes.length);
    }
    try
    {
        c.wlock.lock();
        scope (exit)
            c.wlock.unlock();
        if (c.wsCodec !is null)
        {
            // flush any control frames (pong/close) the decoder queued, then
            // the MQTT payload as a binary frame — all under the wlock so
            // frames keep order on the wire. The frame buffer is PER-CONNECTION
            // (c.wsOut): tcp.write/legSend below can yield on write backpressure
            // while referencing it, so a TLS static shared across connections'
            // sendTo would be clobbered mid-write -> cross-client disclosure.
            auto wb = &c.wsOut;
            wb.clear();
            if (!c.wsCodec.ctlOut.empty)
            {
                wb.append(c.wsCodec.ctlOut.data);
                c.wsCodec.ctlOut.clear();
            }
            if (bytes.length)
                wsEncodeBinary(*wb, bytes);
            if (!wb.empty)
            {
                if (c.tlsLeg !is null)
                    return legSend(c.tlsLeg, c.tcp, cast(const(ubyte)[]) wb.data);
                c.tcp.write(wb.data);
            }
            return true;
        }
        if (c.tlsLeg !is null)
            return legSend(c.tlsLeg, c.tcp, bytes);
        c.tcp.write(bytes);
        return true;
    }
    catch (Exception)
        return false;
}

// ---------------------------------------------------------------------------
// The per-connection serve loop (a fiber per accepted MQTT connection).

// Connection teardown (a named nothrow helper: scope(exit) may not hold a
// try/catch). Order matters: real subscription teardown, wake+close so a
// stalled writer unblocks, then join so buffer release runs on THIS thread.
// Remove an offline placeholder from the per-shard list (swap-remove).
/// Publish the Last Will now (local delivery + cross-shard fan-out + retained if
/// the will-retain flag is set), then clear willTopic so it fires exactly once.
private void fireWill(MqttConn c) nothrow @trusted
{
    if (c.willTopic.length == 0)
        return;
    // defensive: never publish a will the authenticated user can't access (the
    // CONNECT path already drops it; this guards any other fire site). No-op
    // without ACL (c.aclUser is null).
    if (!aclMayDo(c.aclUser, Does.publish, c.willTopic))
    {
        c.willTopic = null;
        return;
    }
    immutable rseq = c.willRetain ? atomicOp!"+="(gMqttRetainSeq, 1)
        : (serving > 1 ? nextPubId() : 0);
    mqttDeliver(c.willTopic, cast(const(char)[]) c.willPayload, c.willRetain,
            rseq, 0, null, c.willProps);
    if (c.willRetain)
        retainedKeep(c.willTopic);
    c.willTopic = null;
}

/// The message-expiry-interval (0x02) value in a v5 PUBLISH property block, or 0
/// if absent. Walks the (broker-built, well-formed) block; bounded by its length.
private uint msgExpiryFromProps(scope const(char)[] props) @nogc nothrow @trusted
{
    auto p = cast(const(ubyte)[]) props;
    size_t i = 0;
    while (i < p.length)
    {
        immutable id = p[i++];
        switch (id)
        {
        case 0x01: // payload-format-indicator
            i += 1;
            break;
        case 0x02: // message-expiry-interval: u32
            if (i + 4 > p.length)
                return 0;
            return (cast(uint) p[i] << 24) | (cast(uint) p[i + 1] << 16)
                | (cast(uint) p[i + 2] << 8) | p[i + 3];
        case 0x23: // topic-alias: u16
            i += 2;
            break;
        case 0x03, 0x08, 0x09: // content-type / response-topic / correlation-data
            if (i + 2 > p.length)
                return 0;
            i += 2 + ((cast(size_t) p[i] << 8) | p[i + 1]);
            break;
        case 0x0B: // subscription-identifier: varint
            uint sv;
            if (!decodeVarint(p, i, sv))
                return 0;
            break;
        case 0x26: // user-property: two length-prefixed strings
            foreach (_; 0 .. 2)
            {
                if (i + 2 > p.length)
                    return 0;
                i += 2 + ((cast(size_t) p[i] << 8) | p[i + 1]);
            }
            break;
        default:
            return 0; // unknown id in our own block: stop
        }
        if (i > p.length)
            return 0;
    }
    return 0;
}

/// Offset of the 4 message-expiry-interval value bytes within a v5 PUBLISH packet
/// (`[hdr][remlen][topic]([pid])[proplen][props][payload]`), or -1 if absent.
private long expiryValueOffsetInPacket(scope const(ubyte)[] pkt) @nogc nothrow @trusted
{
    if (pkt.length < 2)
        return -1;
    immutable qos = (pkt[0] >> 1) & 3;
    size_t i = 1;
    uint rem;
    if (!decodeVarint(pkt, i, rem))
        return -1;
    if (i + 2 > pkt.length)
        return -1;
    i += 2 + ((cast(size_t) pkt[i] << 8) | pkt[i + 1]); // skip topic
    if (qos >= 1)
        i += 2; // skip packet-id
    if (i > pkt.length)
        return -1;
    uint plen;
    if (!decodeVarint(pkt, i, plen))
        return -1;
    immutable propsEnd = i + plen;
    if (propsEnd > pkt.length)
        return -1;
    size_t j = i;
    while (j < propsEnd)
    {
        immutable id = pkt[j++];
        switch (id)
        {
        case 0x01:
            j += 1;
            break;
        case 0x02:
            return (j + 4 <= propsEnd) ? cast(long) j : -1;
        case 0x23:
            j += 2;
            break;
        case 0x03, 0x08, 0x09:
            if (j + 2 > propsEnd)
                return -1;
            j += 2 + ((cast(size_t) pkt[j] << 8) | pkt[j + 1]);
            break;
        case 0x0B:
            uint sv;
            if (!decodeVarint(pkt, j, sv))
                return -1;
            break;
        case 0x26:
            foreach (_; 0 .. 2)
            {
                if (j + 2 > propsEnd)
                    return -1;
                j += 2 + ((cast(size_t) pkt[j] << 8) | pkt[j + 1]);
            }
            break;
        default:
            return -1;
        }
        if (j > propsEnd)
            return -1;
    }
    return -1;
}

/// Process a resuming session's offline queue for message-expiry [MQTT-3.3.2-5]:
/// DROP the PUBLISHes whose deadline has passed, and rewrite the survivors'
/// message-expiry-interval to the seconds remaining. Rebuilds obox in place;
/// untracked packets (no expiry / redelivered PUBREL) are copied verbatim.
private void mqttExpireOfflineQueue(MqttConn c) nothrow @trusted
{
    if (c.oExprQ.length == 0)
        return;
    immutable now = MonoTime.currTime;
    auto d = c.obox.data;
    static ByteBuffer filtered; // TLS: the surviving, decremented queue
    filtered.clear();
    size_t pos = 0;
    while (pos < d.length)
    {
        immutable ubyte hdr = d[pos];
        size_t p = pos + 1;
        uint rem;
        if (!decodeVarint(d, p, rem) || p + rem > d.length)
        {
            filtered.append(d[pos .. $]); // malformed tail: copy verbatim, stop
            pos = d.length;
            break;
        }
        immutable pktEnd = p + rem;
        long di = -1;
        foreach (k, ref e; c.oExprQ)
            if (e.start == pos)
            {
                di = k;
                break;
            }
        if (di >= 0 && (hdr >> 4) == PT_PUBLISH)
        {
            if (now >= c.oExprQ[di].deadline)
            {
                pos = pktEnd; // expired: drop the whole packet
                continue;
            }
            immutable uint remain = cast(uint)((c.oExprQ[di].deadline - now).total!"seconds");
            immutable fStart = filtered.length;
            filtered.append(d[pos .. pktEnd]);
            immutable eoff = expiryValueOffsetInPacket(d[pos .. pktEnd]);
            if (eoff >= 0)
            {
                auto fb = filtered.data;
                immutable o2 = fStart + cast(size_t) eoff;
                if (o2 + 4 <= fb.length)
                {
                    fb[o2] = cast(ubyte)(remain >> 24);
                    fb[o2 + 1] = cast(ubyte)(remain >> 16);
                    fb[o2 + 2] = cast(ubyte)(remain >> 8);
                    fb[o2 + 3] = cast(ubyte)(remain & 0xFF);
                }
            }
        }
        else
            filtered.append(d[pos .. pktEnd]);
        pos = pktEnd;
    }
    c.obox.clear();
    c.obox.append(filtered.data);
    c.oExprQ = null;
}

/// A clean_start=0 CONNECT: MIGRATE the parked session `parked` (same shard) onto
/// the reconnecting connection `newc`, which keeps serving on its OWN socket. We
/// do NOT move the TCPConnection between conns — vibe forbids reassigning a
/// socket while a read is in-flight (`assert(sock == m_socket)`, net.d) and doing
/// so crashes under multiple shards. Instead newc adopts the parked session's
/// subscriptions (re-pointed in the trie), offline queue, in-flight QoS1/2,
/// publication-expiry tracking and flow-control hold-queue; then the parked fiber
/// is signalled to end. Same-thread cooperative scheduling: every mutation here
/// completes before this fiber yields, and the parked fiber is suspended.
/// Returns true (a session was resumed).
/// Adopt a parked session's state onto the reconnecting connection `newc`:
/// re-point its subscriptions to newc's trie, take its offline queue + in-flight
/// QoS1/2 + publication-expiry + flow-control-hold state, run the expiry sweep,
/// and redeliver the unacked (DUP) + PUBRELs. Reads only from `parked` (a frozen
/// or same-thread session — no concurrent writer). Does NOT end `parked`.
private void mqttAdoptState(MqttConn parked, MqttConn newc) nothrow @trusted
{
    foreach (i, f; parked.filters)
    {
        if (i >= parked.subInfo.length)
            break;
        auto si = parked.subInfo[i];
        cast(void) trieSubscribe(f, newc, si.qos, si.opts, si.shareGroup, si.subId);
        try
        {
            newc.filters ~= f;
            newc.subInfo ~= si;
        }
        catch (Exception)
        {
        }
    }
    try
        if (!parked.obox.empty)
            newc.obox.append(parked.obox.data);
    catch (Exception)
    {
    }
    newc.inflight = parked.inflight;
    newc.outQos2 = parked.outQos2;
    newc.flights = parked.flights;
    newc.flightSeq = parked.flightSeq;
    newc.nextPid = parked.nextPid;
    newc.gone = parked.gone;
    newc.kept = parked.kept;
    newc.was = parked.was;
    newc.before = parked;
    if (newc.gone.length || gMqttDurable)
        journal(newc);
    newc.oExprQ = parked.oExprQ;
    newc.heldQ = parked.heldQ;
    newc.heldAt = parked.heldAt;
    newc.heldBytes = parked.heldBytes;
    mqttExpireOfflineQueue(newc); // drop expired, decrement survivors
    // (mqttRedeliver sends it, once the CONNACK can go)
}

/// SAME-shard reconnect: adopt the parked session onto newc, then signal the
/// parked fiber to discard + tear down (it no longer owns the id, and its will
/// must not fire). Synchronous — same thread, no freeze handshake needed.
private bool mqttMigrateParked(MqttConn parked, MqttConn newc) nothrow @trusted
{
    mqttAdoptState(parked, newc);
    if (parked.apart == 2)
    {
        newc.moving = parked.moving;
        newc.apart = 2;
        parked.moving = null;
    }
    // Its subscriptions are there until its fiber has ended it: what still gets to it is not its own.
    parked.apart = 1;
    parked.movedTo = -1;
    parked.freezeReq = false; // (who asked sees it end, and looks for it with us)
    if (!parked.offline)
        return true; // (takeoverLocal closes it next)
    parked.willTopic = null;
    parked.discard = true;
    try
        parked.reconnectEvt.emit();
    catch (Exception)
    {
    }
    return true;
}

private enum Adopt : ubyte
{
    none, // nobody has come yet for the frozen session
    reading, // the other shard is at it: it must stay
    done,
    over // it has ended, and nobody may any more
}

/// CROSS-shard reconnect: the session lives on ANOTHER shard (parked, or still connected). Take its
/// place in the shared pool, ask its owner to FREEZE it (ShardMsg.mqttResume), wait for that, then
/// adopt its now-stable state. The owner's fiber ends `parked` itself once nothing can get to it that
/// we have not had, so we never write to it. There is no time limit on either side: a thread may be
/// slow, and a session that is given up is lost. False: nobody has it (any more).
private bool mqttResumeXShard(MqttConn newc) nothrow @trusted
{
    import vibe.core.core : sleep;

    if (gMqttResume is null || newc.clientId.length == 0)
        return false;
    // (what gets to the other shard from now on is sent on to us, and may be here before the session is)
    try
    {
        newc.moving = new Moving;
        tMoving[newc.clientId] = newc;
    }
    catch (Exception)
        return false;
    void settled() nothrow
    {
        try
            if (auto p = newc.clientId in tMoving)
                if (*p is newc)
                    tMoving.remove(newc.clientId);
        catch (Exception)
        {
        }
        if (!newc.moving.here)
            newc.moving = null;
    }

    scope (exit)
        settled();
    MqttConn parked;
    for (;;)
    {
        parked = null;
        parkedLock();
        try
        {
            if (auto pc = newc.clientId in gParkedPool)
                parked = *pc;
            // who comes after us finds us there, and waits for us as we do for this one
            if (parked !is null && parked.connGen < newc.connGen)
                gParkedPool[newc.clientId] = newc;
        }
        catch (Exception)
        {
        }
        parkedUnlock();
        if (parked is null || parked is newc)
            return false;
        if (parked.connGen > newc.connGen)
        {
            newc.taken = true; // its client has come back once more, and that one has the session
            return false;
        }
        atomicStore!(MemoryOrder.rel)(parked.wanted, 1 + tShard);
        if (parked.shardId == tShard)
            freezeFor(parked, tShard);
        else
            gMqttResume(parked.shardId, newc.clientId, parked.connGen);
        while (!atomicLoad!(MemoryOrder.acq)(parked.frozen)
                && atomicLoad!(MemoryOrder.acq)(parked.adopt) == Adopt.none)
            try
                sleep(2.msecs);
            catch (Exception)
                return false;
        if (cas(&parked.adopt, Adopt.none, Adopt.reading))
            break;
        // it had ended, or another one has it: that one may be in the pool now
    }
    mqttAdoptState(parked, newc); // parked is frozen (redirect: it sends on) -> safe to read
    auto mv = newc.moving;
    mv.here = true;
    mv.had = parked.had;
    mv.turned = MonoTime.currTime;
    try
        mv.at = tLastPub[0 .. serving].dup;
    catch (Exception)
    {
    }
    if (auto was = parked.moving) // (it does not touch it any more)
    {
        mv.seen = was.seen;
        mv.turned = was.turned;
        if (MonoTime.currTime - was.turned > dur!"seconds"(5))
        {
            mv.seen[1] = mv.seen[0];
            mv.seen[0] = null;
            mv.turned = MonoTime.currTime;
        }
    }
    mv.from = parked;
    parked.adoptedAt = mv.at;
    atomicStore!(MemoryOrder.rel)(parked.adopt, Adopt.done); // (only `letGo` is read from here on)
    mv.until = MonoTime.currTime + dur!"msecs"(1500);
    newc.apart = 2;
    foreach (ref e; mv.early)
        mqttDeliverLocal(e.topic, e.payload, e.retain, e.seq, e.pubQos, null, e.props, e.who, HOPS_MOVED);
    mv.early = null;
    return true;
}

/// clean_start=1 CONNECT for a client id whose session is parked offline on this
/// shard: signal that parked session to END now (its fiber unsubscribes + drops
/// its keyspace record), so the fresh session takes over cleanly.
private void mqttDiscardParked(MqttConn old) nothrow @trusted
{
    old.discard = true;
    try
        old.reconnectEvt.emit();
    catch (Exception)
    {
    }
}

/// The transparent-strategy park (model A). Called by the serve fiber when the
/// socket dies / a keepalive lapses / a clean DISCONNECT arrives. If the session
/// is persistent it is held ALIVE here — the fiber parks on reconnectEvt with a
/// timed wait that also drives will-delay and session-expiry — and vibe never
/// learns the socket died. Returns true when a reconnect rebound a new socket
/// (the serve loop resumes reading c.tcp); false when the session ended (expiry,
/// or non-persistent) and the caller must fall through to a real teardown.
/// `cleanDisc` = a clean DISCONNECT (no will fires); otherwise an abnormal drop.
private bool mqttParkOrEnd(MqttConn c, bool cleanDisc) nothrow @trusted
{
    immutable expirySecs0 = c.sessionExpiry == uint.max ? 0x7FFF_FFFF : c.sessionExpiry;
    immutable wdEff = c.willDelay > expirySecs0 ? expirySecs0 : c.willDelay;
    // Park when EITHER: (a) a persistent session (expiry > 0) with live subs must
    // hold its offline queue for a reconnect, OR (b) an abnormal drop must DELAY
    // the will by will-delay-interval (capped by session-expiry) [MQTT-3.1.3-9] —
    // this holds even for a subscriber-less publisher. Must still be the
    // registered owner of its client id.
    immutable queueHold = c.sessionExpiry > 0 && c.filters.length > 0;
    immutable willDelayHold = !cleanDisc && c.willTopic.length != 0 && wdEff > 0;
    bool eligible = c.connected && !c.taken && c.clientId.length != 0
        && (queueHold || willDelayHold);
    if (eligible)
        try
            eligible = (c.clientId in gLocalClients) !is null
                && *(c.clientId in gLocalClients) is c;
        catch (Exception)
            eligible = false;
    if (!eligible)
        return false; // real teardown (fires the will there if one is set)

    closeTcp(c); // release the dead/disconnected fd; the SESSION lives on in us
    c.parkedNow = true;
    c.offline = true;
    // What had not left was for that connection (with its aliases): QoS 1 and 2 are in
    // `flights` and go again, QoS 0 is lost with it.
    c.obox.clear();
    c.oExprQ = null;
    mqttFlushDirty();
    if (queueHold)
    {
        // resumable from ANY shard (first of all: the next one yields, and its client may be back)
        parkedPoolPut(c);
        mqttSessionPut(c); // advertise session-present
    }

    immutable now = MonoTime.currTime;
    immutable expirySecs = expirySecs0;
    immutable expiryAt = now + dur!"seconds"(expirySecs);
    // will-delay is capped by session-expiry [MQTT-3.1.3-9]; cleanDisc => no will
    bool willPending = !cleanDisc && c.willTopic.length != 0;
    MonoTime willAt = now + dur!"seconds"(wdEff);

    for (;;)
    {
        immutable t = MonoTime.currTime;
        // next deadline = the sooner of an unfired will and the session expiry
        MonoTime next = expiryAt;
        if (willPending && willAt < next)
            next = willAt;
        Duration timeout = next > t ? (next - t) : Duration.zero;

        immutable ec = () @trusted {
            try
                return c.reconnectEvt.emitCount;
            catch (Exception)
                return 0;
        }();
        immutable newEc = c.freezeReq || c.discard ? ec + 1 : () @trusted { // (asked for before it parked)
            try
                return c.reconnectEvt.waitUninterruptible(timeout, ec);
            catch (Exception)
                return ec;
        }();
        if (newEc != ec) // woken: freeze-for-cross-shard-resume, migration, or discard
        {
            if (c.freezeReq)
            {
                // A reconnect on ANOTHER shard is adopting this session. FREEZE:
                // set `redirect` (deliverTo now drops into us — obox stops growing)
                // then publish `frozen` (release) so the reconnecting shard reads a
                // stable obox+state. Same-thread cooperative scheduling => no other
                // fiber runs between these stores, so no delivery races the freeze.
                c.freezeReq = false;
                if (willPending && willAt <= MonoTime.currTime)
                {
                    fireWill(c); // it was connected, and its will had no delay
                    mqttFlushDirty();
                }
                c.willTopic = null; // session lives on the new shard: our will must NOT fire
                c.had = movedHad(c);
                auto before = stillMoving(c) ? c.moving.from : null;
                if (before is null)
                    c.moving = null;
                c.apart = 1;
                atomicStore!(MemoryOrder.rel)(c.redirect, true);
                atomicStore!(MemoryOrder.rel)(c.frozen, true);
                parkedPoolDel(c); // claimed by the reconnecting shard; leave the pool
                // A redirect for a second at least, and until: the other shard has it; all it had had
                // by then has got here too (the rest gets to it by its own lane); and the one this
                // session came from, which may still send on to us, has gone.
                immutable least = MonoTime.currTime + dur!"msecs"(1000);
                MonoTime gone = before is null ? MonoTime.zero : MonoTime.max; // when that one had
                for (;;)
                {
                    immutable t3 = MonoTime.currTime;
                    if (gone == MonoTime.max && atomicLoad!(MemoryOrder.acq)(before.letGo))
                        gone = t3 + dur!"msecs"(300);
                    if (t3 >= least && atomicLoad!(MemoryOrder.acq)(c.adopt) == Adopt.done
                            && (t3 >= gone && caughtUp(c.adoptedAt) || t3 > least + dur!"seconds"(60)))
                        break;
                    try
                        sleep(t3 < least ? least - t3 : dur!"msecs"(5));
                    catch (Exception)
                    {
                    }
                }
                atomicStore!(MemoryOrder.rel)(c.letGo, true);
                c.moving = null; // (or each would keep the one before it)
                c.sessionExpiry = 0; // teardown discards the record
                return false;
            }
            // migration (same-shard) or clean_start discard -> end
            c.discard = false;
            c.sessionExpiry = 0; // teardown discards the record; the new conn owns it
            return false;
        }
        // timed out: fire a due will, end at expiry
        immutable t2 = MonoTime.currTime;
        if (willPending && t2 >= willAt)
        {
            fireWill(c);
            mqttFlushDirty(); // wake the will subscribers' writers to send it NOW
            willPending = false;
        }
        if (t2 >= expiryAt)
        {
            if (willPending)
                fireWill(c);
            c.sessionExpiry = 0; // tell teardown to DISCARD the session record
            return false;
        }
    }
}

/// Maintenance sweep hook (retained for server.d wiring). Model A holds offline
/// sessions in their own parked serve fibers with per-session timed-wait expiry,
/// so there is no placeholder list to reap here.
public void mqttReapOfflineConns() nothrow @trusted
{
}

private void mqttTeardown(MqttConn c, Task writer) nothrow
{
    immutable wasConnected = c.connected;
    cast(void) cas(&c.adopt, Adopt.none, Adopt.over); // who waits for it may stop
    if (c.connected)
    {
        import core.atomic : atomicOp;

        atomicOp!"-="(gMqttClientsConnected, 1); // $SYS clients/connected
        c.connected = false;
    }
    scope (exit)
    {
        if (c.tlsLeg !is null)
        {
            c.tlsLeg.free(); // owning thread; after the writer joined
            c.tlsLeg = null;
        }
        if (c.wsCodec !is null)
        {
            c.wsCodec.free();
            c.wsCodec = null;
        }
    }
    // Model A: a persistent session that dropped its socket is held ALIVE by its
    // parked serve fiber (mqttParkOrEnd), NOT here. Teardown is the REAL end —
    // reached only when the session ended (expiry, park set sessionExpiry=0) or
    // was never persistent (protocol error / clean session / bad CONNECT).
    parkedPoolDel(c); // drop the cross-shard pool entry if this conn owned it
    // tear down subscriptions for real (not just lazily): under connect/
    // subscribe churn the lazy-gen scheme leaked trie entries and pinned
    // gMqttSubTotal above zero forever, keeping the idle-skin gate open.
    foreach (f; c.filters)
        trieUnsubscribe(f, c);
    c.filters = null;
    // drop our clientId registration, but only if a NEWER session hasn't
    // already replaced us in the map (identity check)
    bool stillMine = false;
    if (c.clientId.length != 0)
        try
        {
            if (auto pc = c.clientId in gLocalClients)
                if (*pc is c)
                {
                    stillMine = true;
                    gLocalClients.remove(c.clientId);
                }
        }
        catch (Exception)
        {
        }
    // Persistent session: on our own close (not a takeover), keep the session
    // record for session-expiry-interval seconds (Redis TTL) so a later
    // clean_start=0 reconnect resumes it; expiry 0 discards it. A takeover skips
    // this — the newer connection already owns the client id's session.
    if (stillMine && !c.taken && !atomicLoad(c.redirect))
    {
        if (c.sessionExpiry == 0)
            mqttSessionDel(c.clientId);
        else
            mqttSessionPut(c);
    }
    c.gen++; // invalidate any remaining trie entries (lazily skipped)
    // Last Will: an abnormal disconnect (TCP death / takeover / protocol error)
    // left willTopic set (a clean DISCONNECT cleared it) -> publish it now, the
    // same path a live PUBLISH takes (local delivery + cross-shard fan-out +
    // retained if the will-retain flag was set).
    if (wasConnected)
        fireWill(c); // no-op if a clean DISCONNECT or the park already fired it
    // wake OTHER subscribers whose outboxes this connection's last batch filled
    // (PUBLISH+DISCONNECT coalesced in one read batch is the standard
    // fire-and-forget pattern; their writers are alive and deliver). This
    // connection's OWN obox is best-effort dropped — closeTcp below runs before
    // the join, so its writer's final send finds a closed socket (spec-legal
    // QoS-0 drop on disconnect).
    mqttFlushDirty();
    c.closed = true;
    try
        c.flushEvt.emit(); // wake the writer to drain and exit
    catch (Exception)
    {
    }
    // The SERVE fiber closes the socket — this unblocks a writer parked in a
    // stalled tcp.write (its write throws, sendTo returns false). Then join so
    // buffer release runs (this thread) before the MqttConn is dropped — no
    // reliance on the GC finalizer.
    closeTcp(c);
    try
        writer.join();
    catch (Exception)
    {
    }
    c.obox.release(); // the writer no longer releases obox (offline-hold keeps it)
    c.wsOut.release();
}

public void serveMqttClient(TCPConnection tcp, bool tls = false, bool ws = false) nothrow
{
    try
        tcp.tcpNoDelay = true; // PUBACK/deliveries are tiny — Nagle throttles
    catch (Exception)          // the QoS1 window to ~6k msg/s (measured)
    {
    }
    auto c = new MqttConn(tcp);
    if (tls)
    {
        c.tlsLeg = TlsLeg.create(true);
        if (c.tlsLeg is null)
        {
            closeTcp(c);
            return;
        }
    }
    if (ws)
    {
        // Gather the HTTP upgrade request (decrypted through the TLS leg for
        // wss), do the RFC 6455 handshake, then run the normal MQTT loop with a
        // WS codec framing every read/write. The response is routed over the
        // same transport (raw, or TLS-encrypted).
        // PER-CONNECTION (NOT static): the read loop below yields for up to 30s
        // (waitForData/read/legPump) before the headers are complete, and the 101
        // response write yields on backpressure. A TLS static shared across
        // connections' handshakes would be reqbuf.clear()'d + refilled by a sibling
        // during those parks -> A's Sec-WebSocket-Accept computed over B's headers,
        // and B's pipelined CONNECT bytes fed into A's wsCodec (identity injection).
        ByteBuffer reqbuf, respbuf;
        reqbuf.clear();
        bool gotHeaders = false;
        foreach (_; 0 .. 64) // bounded: handshake completes in a few round-trips
        {
            if (c.tlsLeg !is null)
            {
                if (!legPump(c.tlsLeg, tcp))
                    break;
                legDrainInto(c.tlsLeg, reqbuf);
                cast(void) legSend(c.tlsLeg, tcp, null); // flush TLS handshake cipher
            }
            else
            {
                ubyte[8192] hb = void;
                size_t hn;
                try
                {
                    if (!tcp.waitForData(30.seconds))
                        break;
                    hn = tcp.read(hb[], IOMode.once);
                }
                catch (Exception)
                {
                    break;
                }
                if (hn == 0)
                    break;
                reqbuf.append(hb[0 .. hn]);
            }
            if (wsHeadersComplete(cast(const(ubyte)[]) reqbuf.data))
            {
                gotHeaders = true;
                break;
            }
        }
        if (!gotHeaders)
        {
            closeTcp(c);
            return;
        }
        immutable agreed = wsHandshakeResponse(cast(const(char)[]) reqbuf.data, respbuf);
        c.wsCodec = WsCodec.create();
        if (c.wsCodec is null)
        {
            closeTcp(c);
            return;
        }
        // write the 101 response over the right transport
        bool sent;
        if (c.tlsLeg !is null)
            sent = legSend(c.tlsLeg, tcp, cast(const(ubyte)[]) respbuf.data);
        else
        {
            try
            {
                tcp.write(cast(const(ubyte)[]) respbuf.data);
                sent = true;
            }
            catch (Exception)
            {
            }
        }
        if (!sent || !agreed)
        {
            closeTcp(c);
            return;
        }
        // a client that pipelined its CONNECT right after the upgrade
        auto tail = wsBodyAfterHandshake(cast(const(ubyte)[]) reqbuf.data);
        if (tail.length)
            cast(void) c.wsCodec.feed(tail);
    }
    c.shardId = tShard; // the shard that accepted this socket (for cross-shard resume)
    Task writer;
    try
        writer = runTask(&mqttWriter, c);
    catch (Exception)
    {
        closeTcp(c); // no writer fiber exists: close here or the fd leaks
        c.obox.release();
        c.wbox.release();
        return;
    }

    scope (exit)
        mqttTeardown(c, writer);
    ByteBuffer inb;
    ByteBuffer outb;
    // A session may be kept for long: not with the room its last packets took.
    bool parkOrEnd(bool cleanDisc) nothrow
    {
        inb.release();
        outb.release();
        return mqttParkOrEnd(c, cleanDisc);
    }

    readloop: for (;;)
    {
        // MQTT-over-WS: decoded bytes from a prior read (or the handshake tail)
        // may already hold a full packet — process them WITHOUT blocking on the
        // socket, or a client awaiting CONNACK after a pipelined CONNECT hangs.
        immutable bool wsHavePre = c.wsCodec !is null && !c.wsCodec.pin.empty;
        if (wsHavePre)
            c.wsCodec.drainInto(inb);
        else if (c.wsCodec !is null && c.wsCodec.closed)
        {
            // What came before the close frame has been done. It left without a DISCONNECT, as when
            // TCP ends: its session is kept and its will is said.
            immutable linger = c.wsCodec.bye();
            sendTo(c, null);
            if (linger)
                mqttLingerClose(c);
            cast(void) parkOrEnd(false);
            return;
        }
        else
        {
        // read at least one byte; a keepalive-exceeded silence closes the conn
        // (waitForData returns false on BOTH the deadline and a real close —
        // both mean "drop it", exactly the MQTT keepalive contract). c.tcp (not
        // the captured `tcp`) is read each time so a reconnect's rebind is picked
        // up transparently.
        bool alive;
        try
        {
            letOthers(&c.tcp);
            alive = c.tcp.waitForData(c.readDeadline);
        }
        catch (Exception)
            alive = false;
        if (!alive)
        {
            // socket death / keepalive lapse: park the session (model A). A
            // reconnect rebinds a fresh socket and we resume; expiry ends us.
            if (parkOrEnd(false))
            {
                inb.clear();
                outb.clear();
                continue readloop;
            }
            return;
        }
        auto avail = () @trusted {
            try
                return c.tcp.leastSize;
            catch (Exception)
                return cast(ulong) 0;
        }();
        if (avail == 0)
        {
            if (parkOrEnd(false))
            {
                inb.clear();
                outb.clear();
                continue readloop;
            }
            return;
        }
        if (c.wsCodec !is null)
        {
            // read raw socket bytes (optionally through TLS for wss), decode WS
            // frames into MQTT bytes. A pong/close the decoder queued goes out
            // via sendTo(null). Any already-buffered decoded bytes (from the
            // handshake tail) also drain here.
            static ubyte[65536] wsread = void;
            long rn;
            if (c.tlsLeg !is null)
            {
                if (!legPump(c.tlsLeg, c.tcp))
                {
                    if (parkOrEnd(false)) { inb.clear(); outb.clear(); continue readloop; }
                    return;
                }
                static ByteBuffer plain;
                plain.clear();
                legDrainInto(c.tlsLeg, plain);
                c.wsCodec.feed(cast(const(ubyte)[]) plain.data);
            }
            else
            {
                try
                    rn = c.tcp.read(wsread[0 .. (avail < wsread.length ? cast(size_t) avail : wsread.length)], IOMode.once);
                catch (Exception)
                {
                    if (parkOrEnd(false)) { inb.clear(); outb.clear(); continue readloop; }
                    return;
                }
                if (rn <= 0)
                    return;
                c.wsCodec.feed(wsread[0 .. cast(size_t) rn]);
            }
            if (!c.wsCodec.ctlOut.empty)
                sendTo(c, null); // flush pong(s)
            c.wsCodec.drainInto(inb);
        }
        else if (c.tlsLeg !is null)
        {
            // cipher -> engine -> plaintext into inb; packet loop unchanged.
            // sendTo(null) flushes handshake cipher under the wlock.
            if (!legPump(c.tlsLeg, c.tcp) || !sendTo(c, null))
            {
                if (parkOrEnd(false))
                {
                    inb.clear();
                    outb.clear();
                    continue readloop;
                }
                return;
            }
            legDrainInto(c.tlsLeg, inb);
        }
        else
        {
        auto space = inb.freeSpace(cast(size_t) avail);
        if (space.length < cast(size_t) avail)
            return; // OOM growing the input buffer: drop THIS client, not the broker
        try
            c.tcp.read(space[0 .. cast(size_t) avail]);
        catch (Exception)
        {
            if (parkOrEnd(false))
            {
                inb.clear();
                outb.clear();
                continue readloop;
            }
            return;
        }
        inb.grow(cast(size_t) avail);
        }
        } // end: else (blocking read when no pre-buffered WS bytes)

        // parse complete packets off the front
        size_t pos = 0;
        for (;;)
        {
            auto d = inb.data;
            if (pos >= d.length)
                break;
            size_t hp = pos + 1;
            uint rem;
            if (!decodeVarint(d, hp, rem))
            {
                // 4 continuation bytes present = malformed varint, not merely
                // an incomplete one: close instead of waiting forever
                if (d.length - (pos + 1) >= 4)
                    return;
                break; // incomplete header
            }
            immutable pktCap = c.connected ? MQTT_MAX_PACKET : MQTT_PRECONNECT_MAX;
            if (rem > pktCap)
            {
                // oversized frame: refuse to buffer it. Tell a connected v5
                // client why (Packet Too Large) before dropping the socket.
                if (c.connected && c.protoVer == 5)
                    mqttServerDisconnect(outb, 0x95);
                if (!outb.empty)
                    sendTo(c, outb.data);
                return;
            }
            if (hp + rem > d.length)
                break; // incomplete body
            immutable ubyte h = d[pos];
            auto body_ = d[hp .. hp + rem];
            if (gMqttSysBytes)
            {
                import core.atomic : atomicOp;

                atomicOp!"+="(gMqttBytesRx, cast(ulong)(hp + rem - pos));
            }
            if (!handlePacket(c, h, body_, outb))
            {
                // v5: on a protocol-error close of an ESTABLISHED session, send a
                // server DISCONNECT with a reason so the client isn't left to
                // infer a bare TCP reset. A clean client DISCONNECT (which also
                // returns false) needs none; a failed/absent CONNECT is answered
                // by CONNACK (c.connected is still false there), not DISCONNECT.
                immutable cleanDisc = c.bye;
                c.bye = false;
                immutable sentDisc = c.connected && c.protoVer == 5 && !cleanDisc;
                if (sentDisc)
                    mqttServerDisconnect(outb, c.discReason); // 0x82, or a handler's reason
                else if (!c.connected && c.protoVer == 5 && outb.empty)
                    mqttConnack(outb, 5, false, c.discReason); // [MQTT-4.13.1-1]
                c.discReason = PROTOCOL;
                if (!outb.empty) // flush any acks built before the close
                    answer(c, outb.data);
                if (c.wsCodec !is null)
                {
                    cast(void) c.wsCodec.bye();
                    sendTo(c, null);
                }
                // After a server DISCONNECT, LINGER: keep the read side open briefly
                // so the peer can read the DISCONNECT (and its in-flight writes are
                // drained, not RST) before we close [flow_control2 / Receive Maximum].
                if (sentDisc)
                    mqttLingerClose(c);
                // Park the session (model A): a persistent session is held ALIVE
                // for a reconnect; a clean DISCONNECT fires no will, an abnormal
                // one fires it after will-delay. Non-persistent => real teardown.
                if (parkOrEnd(cleanDisc))
                {
                    inb.clear();
                    outb.clear();
                    continue readloop;
                }
                return; // session ended (expiry / non-persistent)
            }
            pos = hp + rem;
        }
        // ONE write per read batch (RESP-style pipelining): a windowed QoS1
        // publisher's acks coalesce instead of paying a syscall per packet —
        // and this batch's DELIVERIES flush once per subscriber, not per msg
        mqttFlushDirty();
        if (!outb.empty)
        {
            answer(c, outb.data);
            outb.trim(MQTT_OBOX_KEEP); // a retained-# replay can spike outb
        }
        inb.consume(pos);
        if (inb.empty && inb.capacity > MQTT_OBOX_KEEP)
            inb.trim(MQTT_OBOX_KEEP); // drop a max-packet reservation once drained
    }
}

/// Refuses what came: the connection ends, and in v5 its client is told why.
private bool bad(MqttConn c, ubyte reason) @nogc nothrow
{
    c.discReason = reason;
    return false;
}

private enum ubyte MALFORMED = 0x81, PROTOCOL = 0x82, NOT_ALLOWED = 0x87, BAD_AUTH = 0x8C, BAD_FILTER = 0x8F, BAD_ALIAS = 0x94, QUOTA = 0x97;

/// The answer to a PUBLISH, in one go; `refused` (v5 only): it was not allowed.
private void acked(ref ByteBuffer o, ubyte type, ushort pid, bool refused) @nogc nothrow
{
    immutable char[5] b = [cast(char)(type << 4), refused ? 3 : 2, cast(char)(pid >> 8), cast(char) pid, NOT_ALLOWED];
    if (refused)
        o.append(b[]);
    else
        o.append(b[0 .. 4]);
}

/// Most properties may come only once.
private bool again(ref ulong seen, ubyte id) @nogc nothrow pure @safe
{
    immutable bit = id < 64 ? 1UL << id : 0;
    immutable was = (seen & bit) != 0;
    seen |= bit;
    return was;
}

// Skip an MQTT 5 property block at p[i]: a varint length then that many bytes.
// Used where we don't (yet) consume any property (CONNECT/will/SUBSCRIBE/
// UNSUBSCRIBE). Returns false on a malformed/truncated block.
private bool mqttSkipProps(scope const(ubyte)[] p, ref size_t i) @nogc nothrow
{
    uint plen;
    if (!decodeVarint(p, i, plen))
        return false;
    if (i + plen > p.length)
        return false;
    i += plen;
    return true;
}

// Extract the session-expiry-interval (0x11, u32) from a v5 DISCONNECT payload,
// which may OVERRIDE the CONNECT value [MQTT-3.1.2-23]. p = [reason?][proplen]
// [props]. Returns false on malformation; hasSei=true when 0x11 was present.
private ubyte mqttDisconnectSEI(scope const(ubyte)[] p, out uint sei, out bool hasSei) @nogc nothrow
{
    hasSei = false;
    if (p.length <= 1)
        return 0; // no reason+props (or reason only): SEI unchanged
    size_t i = 1; // skip reason code
    uint plen;
    if (!decodeVarint(p, i, plen))
        return MALFORMED;
    immutable end = i + plen;
    if (end > p.length)
        return MALFORMED;
    ulong seen;
    while (i < end)
    {
        immutable id = p[i++];
        if (id != 0x26 && again(seen, id))
            return PROTOCOL;
        switch (id)
        {
        case 0x11: // session-expiry-interval u32
            if (i + 4 > end)
                return MALFORMED;
            sei = (cast(uint) p[i] << 24) | (cast(uint) p[i + 1] << 16)
                | (cast(uint) p[i + 2] << 8) | p[i + 3];
            hasSei = true;
            i += 4;
            break;
        case 0x1F, 0x1C: // reason-string / server-reference: utf8 string
            if (i + 2 > end)
                return MALFORMED;
            immutable n = (cast(size_t) p[i] << 8) | p[i + 1];
            i += 2;
            if (i + n > end)
                return MALFORMED;
            i += n;
            break;
        case 0x26: // user-property: two utf8 strings
            foreach (_; 0 .. 2)
            {
                if (i + 2 > end)
                    return MALFORMED;
                immutable n = (cast(size_t) p[i] << 8) | p[i + 1];
                i += 2;
                if (i + n > end)
                    return MALFORMED;
                if (!mqttText(cast(const(char)[]) p[i .. i + n]))
                    return MALFORMED;
                i += n;
            }
            break;
        default:
            return MALFORMED; // unknown DISCONNECT property
        }
    }
    return 0;
}

// Parse a v5 CONNECT property block at p[i], extracting receive-maximum (0x21)
// and correctly skipping every other CONNECT property by type. Advances i to the
// end; every read is bounded by `end` (<= p.length) so a malformed block can't
// read OOB. recvMax stays 0 if absent (caller treats 0 as "no client limit").
private ubyte mqttParseConnectProps(scope const(ubyte)[] p, ref size_t i,
        out ushort recvMax, out uint maxPkt, out ushort aliasMax,
        out uint sessionExpiry) @nogc nothrow
{
    uint plen;
    if (!decodeVarint(p, i, plen))
        return MALFORMED;
    immutable end = i + plen;
    if (end > p.length)
        return MALFORMED;
    ulong seen;
    while (i < end)
    {
        immutable id = p[i++];
        if (id != 0x26 && again(seen, id))
            return PROTOCOL;
        switch (id)
        {
        case 0x11, 0x27: // session-expiry-interval u32, maximum-packet-size u32
            if (i + 4 > end)
                return MALFORMED;
            immutable u32 = (cast(uint) p[i] << 24) | (cast(uint) p[i + 1] << 16)
                | (cast(uint) p[i + 2] << 8) | p[i + 3];
            if (id == 0x27 && u32 == 0)
                return PROTOCOL;
            if (id == 0x27) // maximum-packet-size: cap our outbound to this client
                maxPkt = u32;
            else // 0x11 session-expiry-interval (0xFFFFFFFF = never expire)
                sessionExpiry = u32;
            i += 4;
            break;
        case 0x21, 0x22: // receive-maximum u16, topic-alias-maximum u16
            if (i + 2 > end)
                return MALFORMED;
            if (id == 0x21)
                recvMax = cast(ushort)((p[i] << 8) | p[i + 1]);
            else // 0x22: how many outbound aliases this client will accept
                aliasMax = cast(ushort)((p[i] << 8) | p[i + 1]);
            if (id == 0x21 && recvMax == 0)
                return PROTOCOL;
            i += 2;
            break;
        case 0x17, 0x19: // request-problem-info, request-response-info: 1 byte
            if (i + 1 > end)
                return MALFORMED;
            if (p[i] > 1)
                return PROTOCOL;
            i += 1;
            break;
        case 0x15, 0x16: // authentication-method string, authentication-data binary
            if (i + 2 > end)
                return MALFORMED;
            immutable n = (cast(size_t) p[i] << 8) | p[i + 1];
            i += 2;
            if (i + n > end)
                return MALFORMED;
            i += n;
            break;
        case 0x26: // user-property: two length-prefixed strings
            foreach (_; 0 .. 2)
            {
                if (i + 2 > end)
                    return MALFORMED;
                immutable n = (cast(size_t) p[i] << 8) | p[i + 1];
                i += 2;
                if (i + n > end)
                    return MALFORMED;
                if (!mqttText(cast(const(char)[]) p[i .. i + n]))
                    return MALFORMED;
                i += n;
            }
            break;
        default:
            return MALFORMED; // unknown CONNECT property id: malformed
        }
    }
    if (seen & (1UL << 0x15 | 1UL << 0x16)) // there is no method we know; data alone are of none
        return seen & 1UL << 0x15 ? BAD_AUTH : PROTOCOL;
    i = end;
    return 0;
}

// Parse a v5 SUBSCRIBE property block at p[i], extracting the subscription-
// identifier (0x0B) and skipping user-property (0x26) — the only two properties
// valid on SUBSCRIBE. A subscription-identifier of 0 is a protocol error
// [MQTT-3.8.2.1-2]; any other property id is malformed. Bounded by `end`.
private ubyte mqttParseSubProps(scope const(ubyte)[] p, ref size_t i, out uint subId) @nogc nothrow
{
    subId = 0;
    uint plen;
    if (!decodeVarint(p, i, plen))
        return MALFORMED;
    immutable end = i + plen;
    if (end > p.length)
        return MALFORMED;
    while (i < end)
    {
        immutable id = p[i++];
        switch (id)
        {
        case 0x0B: // subscription-identifier: varint 1..268435455
            if (subId != 0)
                return PROTOCOL; // [MQTT-3.8.2.1-2] more than one is a protocol error
            uint v;
            if (!decodeVarint(p, i, v) || i > end)
                return MALFORMED;
            if (v == 0)
                return PROTOCOL; // [MQTT-3.8.2.1-2] a 0 identifier is a protocol error
            subId = v;
            break;
        case 0x26: // user-property: two length-prefixed strings
            foreach (_; 0 .. 2)
            {
                if (i + 2 > end)
                    return MALFORMED;
                immutable n = (cast(size_t) p[i] << 8) | p[i + 1];
                i += 2;
                if (i + n > end)
                    return MALFORMED;
                if (!mqttText(cast(const(char)[]) p[i .. i + n]))
                    return MALFORMED;
                i += n;
            }
            break;
        default:
            return MALFORMED; // only subscription-identifier + user-property are legal
        }
    }
    i = end;
    return 0;
}

// The v5 PUBLISH properties we consume (the rest are correctly skipped by type).
private struct PubProps
{
    bool hasAlias;
    ushort topicAlias;
    bool hasExpiry;
    uint msgExpiry; // seconds
}

// Parse an MQTT 5 PUBLISH property block at p[i], extracting topic-alias and
// message-expiry, and building into `fwd` the FORWARDABLE properties (everything
// EXCEPT topic-alias, which is per-hop, and subscription-identifier, which the
// broker assigns) so a delivery can replay content-type / response-topic /
// correlation-data / user-property / payload-format to the subscriber. Advances
// i to the end of the block; every read is bounded by `end` (itself <= p.length)
// so a malformed block can't read OOB.
private ubyte mqttParsePubProps(scope const(ubyte)[] p, ref size_t i, out PubProps pp,
        ref ByteBuffer fwd) @nogc nothrow
{
    fwd.clear();
    uint plen;
    if (!decodeVarint(p, i, plen))
        return MALFORMED;
    immutable end = i + plen;
    if (end > p.length)
        return MALFORMED;
    ulong seen;
    while (i < end)
    {
        immutable propStart = i; // the id byte, for a verbatim forward copy
        immutable id = p[i++];
        if (id != 0x26 && again(seen, id))
            return PROTOCOL;
        bool forward = true;
        switch (id)
        {
        case 0x01: // payload-format-indicator: 1 byte
            if (i + 1 > end)
                return MALFORMED;
            if (p[i] > 1)
                return PROTOCOL;
            i += 1;
            break;
        case 0x02: // message-expiry-interval: u32 seconds
            if (i + 4 > end)
                return MALFORMED;
            pp.msgExpiry = (cast(uint) p[i] << 24) | (cast(uint) p[i + 1] << 16)
                | (cast(uint) p[i + 2] << 8) | p[i + 3];
            pp.hasExpiry = true;
            i += 4;
            break;
        case 0x23: // topic-alias: u16 — per-hop, NOT forwarded
            if (i + 2 > end)
                return MALFORMED;
            pp.topicAlias = cast(ushort)((p[i] << 8) | p[i + 1]);
            pp.hasAlias = true;
            i += 2;
            forward = false;
            break;
        case 0x03, 0x08, 0x09: // content-type / response-topic / correlation-data:
            // a 2-byte length prefix then that many bytes
            if (i + 2 > end)
                return MALFORMED;
            immutable n = (cast(size_t) p[i] << 8) | p[i + 1];
            i += 2;
            if (i + n > end)
                return MALFORMED;
            auto v = cast(const(char)[]) p[i .. i + n];
            if (id != 0x09 && !mqttText(v))
                return MALFORMED;
            if (id == 0x08 && mqttHasWildcard(v))
                return PROTOCOL; // [MQTT-3.3.2-14]
            i += n;
            break;
        case 0x0B: // subscription-identifier: only the server sends it [MQTT-3.3.4-6]
            return PROTOCOL;
        case 0x26: // user-property: two length-prefixed strings
            foreach (_; 0 .. 2)
            {
                if (i + 2 > end)
                    return MALFORMED;
                immutable n = (cast(size_t) p[i] << 8) | p[i + 1];
                i += 2;
                if (i + n > end)
                    return MALFORMED;
                if (!mqttText(cast(const(char)[]) p[i .. i + n]))
                    return MALFORMED;
                i += n;
            }
            break;
        default:
            return MALFORMED; // unknown property id in a PUBLISH: malformed
        }
        if (forward)
            fwd.append(cast(const(char)[]) p[propStart .. i]);
    }
    i = end;
    return 0;
}

// Parse a v5 will property block at p[i], building `fwd` = the FORWARDABLE will
// properties (everything EXCEPT will-delay-interval 0x18, which is will-specific
// and never delivered) so the will PUBLISH carries content-type / user-property /
// response-topic / correlation-data / payload-format / message-expiry to
// subscribers. Advances i to the block end; every read is bounded by `end`
// (<= p.length), so a malformed CONNECT can't read OOB.
private ubyte mqttParseWillProps(scope const(ubyte)[] p, ref size_t i,
        ref ByteBuffer fwd, out uint willDelay) @nogc nothrow
{
    fwd.clear();
    willDelay = 0;
    uint plen;
    if (!decodeVarint(p, i, plen))
        return MALFORMED;
    immutable end = i + plen;
    if (end > p.length)
        return MALFORMED;
    ulong seen;
    while (i < end)
    {
        immutable propStart = i;
        immutable id = p[i++];
        if (id != 0x26 && again(seen, id))
            return PROTOCOL;
        bool forward = true;
        switch (id)
        {
        case 0x01: // payload-format-indicator: 1 byte
            if (i + 1 > end)
                return MALFORMED;
            if (p[i] > 1)
                return PROTOCOL;
            i += 1;
            break;
        case 0x02, 0x18: // message-expiry-interval (fwd) / will-delay-interval (not): u32
            if (i + 4 > end)
                return MALFORMED;
            if (id == 0x18)
            {
                forward = false; // will-delay is consumed by the broker, not sent
                willDelay = (cast(uint) p[i] << 24) | (cast(uint) p[i + 1] << 16)
                    | (cast(uint) p[i + 2] << 8) | p[i + 3];
            }
            i += 4;
            break;
        case 0x03, 0x08, 0x09: // content-type / response-topic / correlation-data
            if (i + 2 > end)
                return MALFORMED;
            immutable n = (cast(size_t) p[i] << 8) | p[i + 1];
            i += 2;
            if (i + n > end)
                return MALFORMED;
            auto v = cast(const(char)[]) p[i .. i + n];
            if (id != 0x09 && !mqttText(v))
                return MALFORMED;
            if (id == 0x08 && mqttHasWildcard(v))
                return PROTOCOL; // [MQTT-3.3.2-14]
            i += n;
            break;
        case 0x26: // user-property: two length-prefixed strings
            foreach (_; 0 .. 2)
            {
                if (i + 2 > end)
                    return MALFORMED;
                immutable n = (cast(size_t) p[i] << 8) | p[i + 1];
                i += 2;
                if (i + n > end)
                    return MALFORMED;
                if (!mqttText(cast(const(char)[]) p[i .. i + n]))
                    return MALFORMED;
                i += n;
            }
            break;
        default:
            return MALFORMED; // unknown will property id: malformed
        }
        if (forward)
            fwd.append(cast(const(char)[]) p[propStart .. i]);
    }
    i = end;
    return 0;
}

// Copy a (broker-built, well-formed) PUBLISH property block into `out_` omitting
// any message-expiry-interval (0x02), and return the expiry seconds via `expiry`
// (0 = none). Retained storage keeps the expiry as an absolute deadline instead,
// re-emitting a DECREMENTED 0x02 on replay per [MQTT-3.3.2-5]. Bounded like the
// parser (defensive: this block is our own, but never read past its end).
private void stripExpiryProp(scope const(char)[] props, ref ByteBuffer out_,
        out uint expiry) @nogc nothrow @trusted
{
    out_.clear();
    expiry = 0;
    auto p = cast(const(ubyte)[]) props;
    size_t i = 0;
    immutable end = p.length;
    while (i < end)
    {
        immutable propStart = i;
        immutable id = p[i++];
        switch (id)
        {
        case 0x01: // payload-format-indicator: 1 byte
            if (i + 1 > end)
                return;
            i += 1;
            break;
        case 0x02: // message-expiry-interval: u32 — extracted, NOT copied
            if (i + 4 > end)
                return;
            expiry = (cast(uint) p[i] << 24) | (cast(uint) p[i + 1] << 16)
                | (cast(uint) p[i + 2] << 8) | p[i + 3];
            i += 4;
            continue; // skip the append below: 0x02 is stored as a deadline
        case 0x23: // topic-alias: u16 (should not appear in a forwardable block)
            if (i + 2 > end)
                return;
            i += 2;
            break;
        case 0x03, 0x08, 0x09: // content-type / response-topic / correlation-data
            if (i + 2 > end)
                return;
            immutable n = (cast(size_t) p[i] << 8) | p[i + 1];
            i += 2;
            if (i + n > end)
                return;
            i += n;
            break;
        case 0x0B: // subscription-identifier: varint
            uint sv;
            if (!decodeVarint(p, i, sv) || i > end)
                return;
            break;
        case 0x26: // user-property: two length-prefixed strings
            foreach (_; 0 .. 2)
            {
                if (i + 2 > end)
                    return;
                immutable n = (cast(size_t) p[i] << 8) | p[i + 1];
                i += 2;
                if (i + n > end)
                    return;
                i += n;
            }
            break;
        default:
            return; // unknown id (shouldn't happen — we built this block)
        }
        out_.append(props[propStart .. i]);
    }
}

// Build a Retained value for a SET: idup the payload, strip+store the forwardable
// props (message-expiry becomes an absolute deadline). Called only on the cold
// retained-publish path, inside the caller's try/catch.
private Retained makeRetained(scope const(char)[] payload, ulong seq,
        scope const(char)[] props, ubyte qos = 0) @trusted
{
    Retained r;
    r.payload = payload.length ? payload.idup : null;
    r.seq = seq;
    r.qos = qos;
    if (props.length)
    {
        static ByteBuffer sb;
        uint exp;
        stripExpiryProp(props, sb, exp);
        if (sb.length)
            r.props = (cast(const(char)[]) sb.data).idup;
        if (exp != 0)
        {
            r.deadline = MonoTime.currTime + dur!"seconds"(exp);
            r.hasExpiry = true;
        }
    }
    return r;
}

// CONNACK for either protocol version. v5 adds a reason code (0x00 = Success,
// 0x80+ = failure) and an (empty, for now) property block; v3 uses the legacy
// return code. `code` is already in the caller's version's encoding.
private void mqttConnack(ref ByteBuffer o, ubyte protoVer, bool sessionPresent,
        ubyte code, scope const(char)[] assignedId = null, ushort serverKeepAlive = 0) @nogc nothrow
{
    o.appendByte(cast(char)(PT_CONNACK << 4));
    if (protoVer == 5)
    {
        // properties: topic-alias-maximum (0x22, u16) always; assigned-client-
        // identifier (0x12, utf8) when the server assigned an id to an empty
        // ClientId; server-keep-alive (0x13, u16) when the server capped it.
        // assignedId is broker-generated and short (<32), so every length here
        // stays in one varint byte.
        immutable size_t idLen = assignedId.length;
        // topic-alias-maximum (0x22) + receive-maximum (0x21), each 3 bytes, always
        immutable size_t propLen = 3 + 3 + (idLen ? 3 + idLen : 0) + (serverKeepAlive ? 3 : 0);
        o.appendByte(cast(char)(2 + 1 + propLen)); // remaining length (< 127)
        o.appendByte(cast(char)(sessionPresent ? 1 : 0));
        o.appendByte(cast(char) code);
        o.appendByte(cast(char) propLen); // property length (< 127)
        o.appendByte(cast(char) 0x22); // topic-alias-maximum
        o.appendByte(cast(char)(MQTT_TOPIC_ALIAS_MAX >> 8));
        o.appendByte(cast(char)(MQTT_TOPIC_ALIAS_MAX & 0xFF));
        o.appendByte(cast(char) 0x21); // receive-maximum
        o.appendByte(cast(char)(MQTT_SERVER_RECEIVE_MAX >> 8));
        o.appendByte(cast(char)(MQTT_SERVER_RECEIVE_MAX & 0xFF));
        if (serverKeepAlive)
        {
            o.appendByte(cast(char) 0x13); // server-keep-alive
            o.appendByte(cast(char)(serverKeepAlive >> 8));
            o.appendByte(cast(char)(serverKeepAlive & 0xFF));
        }
        if (idLen)
        {
            o.appendByte(cast(char) 0x12); // assigned-client-identifier
            o.appendByte(cast(char)(idLen >> 8));
            o.appendByte(cast(char)(idLen & 0xFF));
            o.append(assignedId[0 .. idLen]);
        }
    }
    else
    {
        o.appendByte(cast(char) 2);
        o.appendByte(cast(char)(sessionPresent ? 1 : 0));
        o.appendByte(cast(char) code);
    }
}

// A v5 server-initiated DISCONNECT (type 14): tell the client WHY we are closing
// before we drop the socket, instead of a bare TCP reset. Fixed header 0xE0,
// remaining length 2 = [reason-code][property-length 0]. v3.1.1 has no server
// DISCONNECT, so callers must gate this on protoVer == 5. Common reasons:
// 0x82 Protocol Error, 0x81 Malformed Packet, 0x95 Packet Too Large.
private void mqttServerDisconnect(ref ByteBuffer o, ubyte reason) @nogc nothrow
{
    o.appendByte(cast(char)(PT_DISCONNECT << 4));
    o.appendByte(cast(char) 2); // remaining length
    o.appendByte(cast(char) reason);
    o.appendByte(cast(char) 0); // property length 0
}

// Parse a v5 shared-subscription filter "$share/<group>/<filter>". Returns true
// if the filter has the $share/ prefix (fills group+actual, or sets malformed on
// an empty/wildcard group or empty actual filter); false if it's a normal filter.
private bool mqttParseShare(scope const(char)[] f, out const(char)[] group,
        out const(char)[] actual, out bool malformed) @nogc nothrow
{
    malformed = false;
    enum string pfx = "$share/";
    if (f.length < pfx.length || f[0 .. pfx.length] != pfx)
        return false; // not a shared subscription
    auto rest = f[pfx.length .. $];
    size_t s = 0;
    while (s < rest.length && rest[s] != '/')
        s++;
    if (s == 0 || s >= rest.length)
    {
        malformed = true; // empty group, or no "/<filter>" after the group
        return true;
    }
    group = rest[0 .. s];
    actual = rest[s + 1 .. $];
    foreach (ch; group)
        if (ch == '+' || ch == '#')
        {
            malformed = true; // [MQTT-4.8.2] a share group has no wildcards
            return true;
        }
    if (actual.length == 0)
        malformed = true;
    return true;
}

// Returns false to close the connection. Validation posture: anything the
// 3.1.1 spec marks "MUST close the Network Connection" closes; malformed
// SUBSCRIBE filters that are merely unusable get SUBACK failure 0x80.
private bool handlePacket(MqttConn c, ubyte h, scope const(ubyte)[] p,
        ref ByteBuffer o) nothrow @trusted
{
    immutable type = h >> 4;
    immutable fl = h & 0x0F;
    // [MQTT-3.1.0-1] the first packet MUST be CONNECT
    if (!c.connected && type != PT_CONNECT)
        return false;
    switch (type)
    {
    case PT_CONNECT:
        {
            if (c.connected)
                return false; // [MQTT-3.1.0-2] second CONNECT: protocol error
            if (fl != 0)
                return false;
            size_t i = 0;
            const(char)[] proto;
            if (!rdStr(p, i, proto) || i >= p.length)
                return false;
            immutable level = p[i++];
            // [MQTT-3.1.2-1] unknown protocol name: close WITHOUT a CONNACK;
            // known name with wrong level: CONNACK rc=1, then close
            if (proto != "MQTT" && proto != "MQIsdp")
                return false;
            immutable okPair = (proto == "MQTT" && (level == 4 || level == 5))
                || (proto == "MQIsdp" && level == 3);
            if (okPair && level == 5)
                c.protoVer = 5;
            if (i >= p.length)
                return bad(c, MALFORMED);
            immutable flags = p[i++];
            if (flags & 0x01)
                return bad(c, MALFORMED); // [MQTT-3.1.2-3] reserved flag MUST be 0
            immutable willQos = (flags >> 3) & 0x3;
            if (willQos == 3)
                return bad(c, MALFORMED); // [MQTT-3.1.2-14]
            if (!(flags & 0x04) && (flags & 0x38))
                return bad(c, MALFORMED); // [MQTT-3.1.2-11/13/15] will qos/retain w/o will
            if (c.protoVer < 5 && (flags & 0x40) && !(flags & 0x80))
                return false; // [MQTT-3.1.2-22] v3.1.1 only: password requires username (v5 removed this)
            // keepalive seconds: enforce 1.5x as the read deadline [MQTT-3.1.2-24]
            if (i + 2 > p.length)
                return bad(c, MALFORMED); // truncated CONNECT: no keepalive field (a body
            // ending at/after the flags byte would otherwise read 1-2 bytes
            // past the packet — an unchecked OOB in a -release build, i.e. a
            // shard crash from one unauthenticated malformed CONNECT)
            immutable ka = cast(ushort)((p[i] << 8) | p[i + 1]);
            i += 2;
            // Cap the keep-alive at 60s; a client asking for more is told the
            // server's value via CONNACK ServerKeepAlive (0x13) [MQTT-3.1.2-21].
            ushort serverKa = 0;
            ushort effKa = ka;
            if (ka > MQTT_SERVER_KEEPALIVE)
            {
                effKa = MQTT_SERVER_KEEPALIVE;
                serverKa = MQTT_SERVER_KEEPALIVE;
            }
            c.readDeadline = effKa == 0 ? Duration.max : (effKa * 1500).msecs;
            // clean-start/clean-session (flags bit 1) + session-expiry govern the
            // persistent session. v3 has no expiry property: clean_session=1 means
            // discard-on-disconnect (SEI 0), clean_session=0 means never-expire.
            c.cleanStart = (flags & 0x02) != 0;
            c.sessionExpiry = c.cleanStart ? 0 : uint.max; // v3 default; v5 overrides
            // v5 CONNECT properties (session-expiry, receive-max, ...) follow the
            // keepalive. We extract receive-maximum (flow control on how many
            // QoS1/2 we may hold in flight toward this client) and correctly skip
            // the rest by type.
            if (c.protoVer == 5)
            {
                ushort recvMax, aliasMax;
                uint maxPkt, sessExp;
                if (immutable why = mqttParseConnectProps(p, i, recvMax, maxPkt, aliasMax, sessExp))
                    return bad(c, why);
                c.sessionExpiry = sessExp; // v5: 0 = discard on disconnect
                if (recvMax != 0)
                    c.sendMax = recvMax;
                c.maxPktSize = maxPkt; // 0 = no limit
                // cap our outbound-alias usage at what the client accepts AND our
                // own table bound (the client may advertise up to 65535)
                c.outAliasMax = aliasMax < MQTT_TOPIC_ALIAS_MAX
                    ? aliasMax : MQTT_TOPIC_ALIAS_MAX;
            }
            const(char)[] clientId;
            if (!rdStr(p, i, clientId))
                return bad(c, MALFORMED);
            if (!mqttText(clientId))
                return bad(c, 0x85);
            // [MQTT-3.1.3-4/-9] the server MAY reject an unacceptable ClientId
            // with CONNACK 0x02. Cap the length (spec suggests 1-23): a huge
            // ClientId would otherwise be idup'd AND broadcast to every shard on
            // the takeover path — a per-CONNECT cross-shard amplification DoS.
            if (clientId.length > 256)
            {
                // v3 rc=2 identifier-rejected; v5 reason 0x85 client-id-not-valid
                mqttConnack(o, c.protoVer, false, c.protoVer == 5 ? 0x85 : 2);
                return false;
            }
            // [MQTT-3.1.3-8] v3: an empty ClientId REQUIRES CleanSession=1. In v5 it is given
            // one [MQTT-3.1.3-6], and of that one there can be no session.
            if (clientId.length == 0 && !c.cleanStart)
            {
                if (c.protoVer < 5)
                {
                    mqttConnack(o, c.protoVer, false, 2);
                    return false;
                }
                c.cleanStart = true;
            }
            // will topic/message, then username/password per flags
            if (flags & 0x04)
            {
                // v5: will properties precede the will topic in the payload.
                // Round-trip the forwardable ones (will-delay-interval stripped)
                // so the will PUBLISH carries content-type/user-props/etc.
                static ByteBuffer wpBuf;
                uint wDelay = 0;
                if (c.protoVer == 5)
                    if (immutable why = mqttParseWillProps(p, i, wpBuf, wDelay))
                        return bad(c, why);
                c.willDelay = wDelay;
                const(char)[] wt, wm;
                if (!rdStr(p, i, wt) || !rdStr(p, i, wm))
                    return bad(c, MALFORMED);
                if (!mqttValidTopicName(wt))
                    return bad(c, 0x90); // topic name invalid
                if (wt.length != 0 && wt[0] == '$')
                    return bad(c, 0x90); // [MQTT reserved] a client will can't target $SYS/*
                // stored for publish on abnormal disconnect; will-QoS (bits
                // 3-4) is delivered at QoS 0 like every other delivery, will
                // -retain (bit 5) is honored
                try
                {
                    c.willTopic = wt.idup;
                    c.willPayload = cast(const(ubyte)[]) wm.idup;
                    c.willProps = (c.protoVer == 5 && wpBuf.length)
                        ? (cast(const(char)[]) wpBuf.data).idup : null;
                }
                catch (Exception)
                {
                    c.willTopic = null;
                }
                c.willRetain = (flags & 0x20) != 0;
            }
            const(char)[] username;
            if (flags & 0x80)
            {
                if (!rdStr(p, i, username) || !mqttText(username))
                    return bad(c, MALFORMED);
            }
            const(char)[] password;
            if (flags & 0x40)
            {
                if (!rdStr(p, i, password))
                    return bad(c, MALFORMED);
            }
            if (okPair && i != p.length)
                return bad(c, MALFORMED); // more than was told
            // ACL authentication: resolve the user (the `default` user when the
            // CONNECT carries no username) and verify the password. On failure,
            // CONNACK bad-user-name-or-password (v5 0x86 / v3 0x04) and drop —
            // no session is set up. A null default user means the ACL subsystem
            // isn't initialised: fall back to legacy unauthenticated behaviour.
            if (okPair)
            {
                immutable hasUser = (flags & 0x80) != 0;
                auto au = aclUser(hasUser ? username : "default");
                if (au is null && !hasUser)
                    c.aclUser = null; // ACL not initialised -> allow (legacy)
                else if (au is null || !au.enabled
                        || !aclCheckPassword(au, (flags & 0x40) ? password : ""))
                {
                    mqttConnack(o, c.protoVer, false, c.protoVer == 5 ? 0x86 : 4);
                    return false; // bad user name or password
                }
                else
                    c.aclUser = au;
            }
            // Last Will topic ACL: the will PUBLISHes on the client's behalf on an
            // abnormal disconnect, so it must clear the SAME channel ACL a live
            // PT_PUBLISH does. An unauthorized will topic is dropped (no-op when no
            // ACL is configured: c.aclUser is null -> allowed).
            if (c.willTopic.length != 0 && !aclMayDo(c.aclUser, Does.publish, c.willTopic))
            {
                c.willTopic = null; // never fire an unauthorized will
                c.willPayload = null;
                c.willProps = null;
            }
            c.connected = okPair;
            if (okPair)
            {
                import core.atomic : atomicOp;

                atomicOp!"+="(gMqttClientsConnected, 1);
            }
            // [MQTT-3.1.3-6] empty ClientId on v5: the server assigns a unique one
            // and MUST return it (Assigned Client Identifier in the CONNACK). Random,
            // so that it is not that of a session kept from before a restart, nor to be
            // guessed; registered locally for INFO/teardown, with NO takeover broadcast.
            const(char)[] assignedId;
            if (c.protoVer == 5 && okPair && clientId.length == 0)
            {
                import std.random : unpredictableSeed;

                immutable g = atomicOp!"+="(gMqttConnGen, 1);
                c.connGen = g;
                immutable id = unpredictableSeed!ulong;
                char[21] buf = void;
                static immutable string hexd = "0123456789abcdef";
                buf[0 .. 5] = "auto-";
                foreach (k; 0 .. 16)
                    buf[5 + k] = hexd[(id >> ((15 - k) * 4)) & 0xF];
                try
                    c.clientId = buf[0 .. 21].idup;
                catch (Exception)
                    c.clientId = null;
                if (c.clientId.length)
                {
                    assignedId = c.clientId;
                    try
                        gLocalClients[c.clientId] = c;
                    catch (Exception)
                    {
                    }
                }
            }
            // [MQTT-3.1.4-2] takeover: a non-empty clientId displaces any
            // existing session with the same id — locally now, and on the other
            // shards via a broadcast. connGen (global monotonic) makes the
            // newest win regardless of broadcast arrival order.
            bool resumedOffline = false;
            c.offline = true; // what comes for it meanwhile (these yield) waits for the CONNACK
            if (okPair && clientId.length != 0)
            {
                immutable g = atomicOp!"+="(gMqttConnGen, 1);
                c.connGen = g;
                try
                    c.clientId = clientId.idup;
                catch (Exception)
                    c.clientId = null;
                if (c.clientId.length != 0)
                {
                    // Reconnect: a parked OFFLINE session for this id. Same shard =
                    // MIGRATE synchronously (no socket move — see mqttMigrateParked).
                    // clean_start=1 discards it. A parked session on ANOTHER shard is
                    // resumed via the freeze handshake (mqttResumeXShard).
                    MqttConn parked;
                    try
                        if (auto pc = c.clientId in gLocalClients)
                            // (not one that another shard has already taken over: what
                            // is left of it here is old, and ends within a second)
                            if (*pc !is c && !(*pc).taken && !atomicLoad((*pc).redirect))
                                parked = *pc;
                    catch (Exception)
                    {
                    }
                    if (parked !is null && !c.cleanStart && parked.sessionExpiry != 0
                            && !parkedPoolTake(parked, c))
                        resumedOffline = mqttResumeXShard(c); // (from who got in between, or that one from us)
                    else if (parked !is null && !c.cleanStart && parked.sessionExpiry != 0)
                        // (one that is still connected too: a client that lost its network
                        // is back before its old connection is known to be dead)
                        resumedOffline = mqttMigrateParked(parked, c);
                    else if (parked !is null && !parked.offline)
                    {
                    } // takeoverLocal sees to it
                    else if (parked !is null && c.cleanStart)
                    {
                        c.before = parked;
                        mqttDiscardParked(parked); // fresh session takes over
                    }
                    else if (parked is null && !c.cleanStart)
                        resumedOffline = mqttResumeXShard(c); // cross-shard resume
                    if (c.taken)
                        return false; // (a newer one came meanwhile)
                    takeoverLocal(c.clientId, g);
                    try
                        gLocalClients[c.clientId] = c;
                    catch (Exception)
                    {
                    }
                    if (immutable w = atomicLoad!(MemoryOrder.acq)(c.wanted)) // (the word may have come before it was here)
                        freezeFor(c, w - 1);
                    if (c.sessionExpiry != 0)
                        parkedPoolPut(c); // where the session is, for whoever comes through another shard
                    if (gMqttConnBcast !is null)
                        gMqttConnBcast(c.clientId, g);
                }
            }
            // Persistent session: a same-shard offline session was MIGRATED above
            // (resumedOffline). Otherwise the keyspace record (mqtt.sess.<id>, Redis
            // TTL) gives cross-shard session-present. These ops hop cross-shard and
            // YIELD; o/clientId are fiber-local.
            bool sessPresent = resumedOffline;
            if (okPair && c.clientId.length != 0 && !resumedOffline)
            {
                if (c.cleanStart)
                {
                    if (c.before !is null)
                        written(c.before);
                    mqttSessionDel(c.clientId);
                }
                else if (mqttSessionExists(c.clientId))
                {
                    sessPresent = true;
                    mqttSessionRead(c); // nobody held it: what the record says is the session
                }
            }
            // The rights are those of who has come, not of who left the session here: with a subscription in it that
            // they may not make, nothing of it is theirs. It ends, and the next CONNECT begins a new one.
            if (sessPresent && !mayHold(c))
            {
                c.willTopic = null;
                c.sessionExpiry = 0; // (it is not left behind once more)
                mqttSessionDel(c.clientId);
                mqttConnack(o, c.protoVer, false, c.protoVer == 5 ? NOT_ALLOWED : 5);
                return false;
            }
            if (sessPresent && c.sessionExpiry != 0)
                mqttSessionHold(c);
            if (c.taken) // (its client came once more while we waited, and that one has the session: no answer, and it ends)
            {
                c.willTopic = null;
                return false;
            }
            c.offline = false;
            if (sessPresent)
                mqttRedeliver(c);
            // CONNACK: reason/rc 0 on success, else unacceptable-protocol-version.
            // assignedId is non-empty only for an empty-ClientId v5 client.
            mqttConnack(o, c.protoVer, sessPresent, okPair ? 0 : 1, assignedId, serverKa);
            // a migrated session's queued messages go out right after the CONNACK,
            // in the same response buffer (ordering guaranteed, no writer race)
            if (!c.obox.empty)
            {
                o.append(c.obox.data);
                c.obox.clear();
            }
            return okPair;
        }
    case PT_PUBLISH:
        {
            immutable qos = (h >> 1) & 0x3;
            if (qos == 3)
                return bad(c, MALFORMED); // [MQTT-3.3.1-4] both QoS bits set: close
            if (qos == 0 && (h & 8))
                return bad(c, MALFORMED); // [MQTT-3.3.1-2] nothing to be a duplicate of
            immutable retain = (h & 1) != 0;
            immutable v5 = c.protoVer == 5;
            size_t i = 0;
            const(char)[] topic;
            if (!rdStr(p, i, topic))
                return bad(c, MALFORMED);
            // v3 validates the topic now; v5 defers — an aliased PUBLISH may
            // carry an EMPTY topic (resolved from the alias below).
            if (!v5 && !mqttValidTopicName(topic))
                return false; // [MQTT-3.3.2-2] wildcard/empty/NUL topic: close
            ushort pid = 0;
            if (qos > 0)
            {
                if (i + 2 > p.length)
                    return bad(c, MALFORMED);
                pid = cast(ushort)((p[i] << 8) | p[i + 1]);
                i += 2;
                if (pid == 0)
                    return false; // [MQTT-2.3.1-1]
            }
            const(char)[] props; // v5 forwardable properties (round-tripped to subs)
            if (v5)
            {
                PubProps pp;
                static ByteBuffer fwdProps; // TLS: consumed by deliver+fanout (no yield)
                if (immutable why = mqttParsePubProps(p, i, pp, fwdProps))
                    return bad(c, why);
                props = cast(const(char)[]) fwdProps.data;
                if (pp.hasAlias)
                {
                    if (pp.topicAlias == 0 || pp.topicAlias > MQTT_TOPIC_ALIAS_MAX)
                        return bad(c, BAD_ALIAS); // [MQTT-3.3.2-8/9] out of range
                    if (topic.length != 0)
                    {
                        // first use: register alias -> topic (validate the topic).
                        // Byte-capped: an idup'd topic is up to ~64KB; without a
                        // byte bound a client could pin MAX*64KB with distinct
                        // aliases (a per-conn RAM DoS). On overwrite, discount the
                        // old topic's bytes first.
                        if (!mqttValidTopicName(topic))
                            return bad(c, MALFORMED);
                        try
                        {
                            size_t oldLen = 0;
                            if (auto oa = pp.topicAlias in c.inAlias)
                                oldLen = (*oa).length;
                            if (c.inAliasBytes + topic.length - oldLen <= MQTT_MAX_ALIAS_BYTES)
                            {
                                c.inAlias[pp.topicAlias] = topic.idup;
                                c.inAliasBytes = c.inAliasBytes + topic.length - oldLen;
                            }
                            // else over budget: skip the mapping (a later resolve
                            // of this alias then closes the connection)
                        }
                        catch (Exception)
                        {
                        }
                    }
                    else
                    {
                        // later use: empty topic, resolve from the alias table
                        bool found = false;
                        try
                            if (auto t = pp.topicAlias in c.inAlias)
                            {
                                topic = *t;
                                found = true;
                            }
                        catch (Exception)
                        {
                        }
                        if (!found)
                            return false; // unknown alias with an empty topic
                    }
                }
                if (!mqttValidTopicName(topic))
                    return bad(c, topic.length ? MALFORMED : PROTOCOL); // the (resolved) topic must be valid
            }
            auto payload = cast(const(char)[]) p[i .. $];
            // [MQTT reserved] $-topics belong to the broker: a CLIENT publish to
            // one (e.g. spoofing $SYS/broker/messages) is dropped — not delivered,
            // fanned, or retained — but still acked; v5 says in the ack that it was not allowed.
            // ACL: a publish to a channel the user can't access is dropped the same
            // way (drop-but-ack) so an unauthorized device can't inject messages.
            immutable clientReserved = (topic.length != 0 && topic[0] == '$')
                || !aclMayDo(c.aclUser, Does.publish, topic);
            if (qos == 2)
            {
                // dedup: a retransmit of an in-flight qos2 id is acked again
                // but NOT redelivered
                bool dup = false;
                foreach (q; c.q2pids)
                    if (q == pid)
                    {
                        dup = true;
                        break;
                    }
                immutable refused = v5 && clientReserved && !dup;
                if (!dup && !refused)
                {
                    // Receive Maximum [MQTT-4.9]: at most MQTT_SERVER_RECEIVE_MAX
                    // concurrent unacked inbound QoS2. The (max+1)th is a protocol
                    // error -> server DISCONNECT 0x93 (set the reason; the serve
                    // loop emits it + lingers on the false return).
                    if (c.q2pids.length >= MQTT_SERVER_RECEIVE_MAX)
                    {
                        c.discReason = 0x93; // Receive Maximum exceeded
                        return false;
                    }
                    if (!clientReserved)
                    {
                        atomicOp!"+="(gMqttMessages, 1);
                        immutable rseq = retain ? atomicOp!"+="(gMqttRetainSeq, 1)
                    : (serving > 1 ? nextPubId() : 0); // id only matters with a fan-out
                        mqttDeliver(topic, payload, retain, rseq, qos, c, props);
                        if (retain)
                            retainedKeep(topic);
                    }
                    try
                        c.q2pids ~= pid;
                    catch (Exception)
                        return false;
                }
                acked(o, PT_PUBREC, pid, refused);
                return true;
            }
            if (!clientReserved)
            {
                atomicOp!"+="(gMqttMessages, 1);
                immutable rseq = retain ? atomicOp!"+="(gMqttRetainSeq, 1)
                    : (serving > 1 ? nextPubId() : 0); // id only matters with a fan-out
                mqttDeliver(topic, payload, retain, rseq, qos, c, props);
                if (retain)
                    retainedKeep(topic);
            }
            if (qos == 1)
            {
                acked(o, PT_PUBACK, pid, clientReserved && v5);
            }
            return true;
        }
    case PT_PUBACK:
        // the subscriber acking one of OUR QoS1 deliveries -> release the id
        if (fl != 0 || p.length < 2)
            return bad(c, MALFORMED); // [MQTT-2.1.3-1]
        {
            immutable pid = cast(ushort)((p[0] << 8) | p[1]);
            try
            {
                c.inflight.remove(pid);
                landed(c, pid);
            }
            catch (Exception)
            {
            }
            mqttReleaseHeld(c); // a QoS1 slot freed -> release a held delivery
        }
        return true;
    case PT_PUBREC:
        // phase 1 ack of one of OUR QoS2 deliveries -> advance the handshake and
        // send PUBREL [MQTT-4.3.3]. Lenient on an unknown pid (still PUBREL, so a
        // lost outQos2 entry can't strand the peer) but never close.
        if (fl != 0 || p.length < 2)
            return bad(c, MALFORMED); // [MQTT-2.1.3-1]
        {
            immutable pid = cast(ushort)((p[0] << 8) | p[1]);
            if (p.length > 2 && p[2] >= 0x80 && c.protoVer == 5)
            {
                // [MQTT-4.3.3-4] it will not have it: that was all, and the id is free
                try
                {
                    c.outQos2.remove(pid);
                    landed(c, pid);
                }
                catch (Exception)
                {
                }
                mqttReleaseHeld(c);
                return true;
            }
            try
            {
                if ((pid in c.outQos2) !is null)
                    c.outQos2[pid] = 2; // PUBREL sent, awaiting PUBCOMP
                if (pid in c.flights)
                    flew(c, pid, null, landed(c, pid)); // PUBLISH done; redeliver PUBREL instead
            }
            catch (Exception)
            {
            }
            o.appendByte(cast(char)((PT_PUBREL << 4) | 0x02));
            o.appendByte(cast(char) 2);
            o.appendByte(cast(char)(pid >> 8));
            o.appendByte(cast(char)(pid & 0xFF));
        }
        return true;
    case PT_PUBCOMP:
        // the subscriber completing one of OUR QoS2 deliveries -> release the id
        if (fl != 0 || p.length < 2)
            return bad(c, MALFORMED); // [MQTT-2.1.3-1]
        {
            immutable pid = cast(ushort)((p[0] << 8) | p[1]);
            try
            {
                c.outQos2.remove(pid);
                landed(c, pid);
            }
            catch (Exception)
            {
            }
            mqttReleaseHeld(c); // a QoS2 slot freed -> release a held delivery
        }
        return true;
    case PT_PUBREL:
        {
            // completes the qos2 receive handshake
            if (fl != 0x02 || p.length < 2)
                return bad(c, MALFORMED); // [MQTT-3.6.1-1]
            immutable pid = cast(ushort)((p[0] << 8) | p[1]);
            size_t w = 0;
            foreach (q; c.q2pids)
                if (q != pid)
                    c.q2pids[w++] = q;
            c.q2pids.length = w;
            o.appendByte(cast(char)(PT_PUBCOMP << 4));
            o.appendByte(cast(char) 2);
            o.appendByte(cast(char)(pid >> 8));
            o.appendByte(cast(char)(pid & 0xFF));
            return true;
        }
    case PT_SUBSCRIBE:
        {
            if (fl != 0x02)
                return bad(c, MALFORMED); // [MQTT-3.8.1-1]
            if (p.length < 2)
                return bad(c, MALFORMED);
            immutable pid = cast(ushort)((p[0] << 8) | p[1]);
            if (pid == 0)
                return false; // [MQTT-2.3.1-1]
            size_t i = 2;
            immutable v5 = c.protoVer == 5;
            // v5 SUBSCRIBE properties (subscription-identifier, user-props) sit
            // after the packet-id. The subscription-identifier is echoed on every
            // PUBLISH this SUBSCRIBE's filters deliver, so the client can tell
            // which subscription matched.
            uint subId = 0;
            if (v5)
                if (immutable why = mqttParseSubProps(p, i, subId))
                    return bad(c, why);
            // NO-YIELD window: these TLS scratch arrays are filled and
            // consumed without any suspension point in between
            static ubyte[64] granted = void;
            size_t ng = 0;
            static const(char)[][64] filters;
            static bool[64] retainOk; // per-filter: send retained on subscribe?
            const(char)[][] kept; // for the session's record
            while (i < p.length)
            {
                if (ng >= granted.length)
                    return false; // >64 filters in one packet: refuse
                const(char)[] filter;
                if (!rdStr(p, i, filter) || i >= p.length || !mqttText(filter))
                    return bad(c, MALFORMED);
                immutable optByte = p[i++];
                // v5 subscription options: bits 0-1 QoS, 2 no-local, 3 retain-as-
                // published, 4-5 retain-handling, 6-7 reserved (MUST be 0). v3:
                // the whole byte is the requested QoS. (no-local/RAP/retain-
                // handling honored incrementally.)
                if (v5 && (optByte & 0xC0))
                    return bad(c, MALFORMED); // [MQTT-3.8.3-5] reserved bits set
                if (v5 && (optByte & 0x30) == 0x30)
                    return false; // there is no such retain handling
                immutable reqQos = cast(ubyte)(v5 ? (optByte & 0x03) : optByte);
                if (reqQos > 2)
                    return false; // [MQTT-3.8.3-4]
                // shared subscription (in v3 too, as other brokers have it): $share/<group>/<actual-filter> — the
                // trie stores the ACTUAL filter, the entry carries the group.
                const(char)[] actualFilter = filter;
                const(char)[] shareGroup;
                {
                    const(char)[] g, a;
                    bool malformed;
                    if (mqttParseShare(filter, g, a, malformed))
                    {
                        if (malformed)
                        {
                            granted[ng] = v5 ? BAD_FILTER : 0x80;
                            retainOk[ng] = false;
                            filters[ng++] = null;
                            continue;
                        }
                        actualFilter = a;
                        shareGroup = g;
                        if (optByte & 0x04)
                            return false; // [MQTT-3.8.3-4] no-local on a SHARED subscription
                    }
                }
                if (!mqttValidFilter(actualFilter) || c.filters.length >= MQTT_MAX_SUBS)
                {
                    // unusable filter / sub-cap: failure
                    granted[ng] = !v5 ? 0x80 : c.filters.length >= MQTT_MAX_SUBS ? QUOTA : BAD_FILTER;
                    retainOk[ng] = false;
                    filters[ng++] = null;
                    continue;
                }
                // ACL: authorize the filter as a CHANNEL. A denied filter gets a
                // SUBACK failure (0x80) and is NOT subscribed — the reason code the
                // MQTT conformance suite expects for an unauthorized subscription
                // in both v3.1.1 and v5. A wildcard filter matches ACL patterns
                // exactly; a literal one is glob-matched (so `&!pattern` applies).
                if (!aclMayDo(c.aclUser, Does.subscribe, actualFilter, mqttHasWildcard(actualFilter)))
                {
                    granted[ng] = 0x80;
                    retainOk[ng] = false;
                    filters[ng++] = null;
                    continue;
                }
                // teardown-list entry FIRST (the ACTUAL filter, so disconnect
                // walks the right trie path): if this alloc fails we refuse the
                // filter rather than leak gMqttSubTotal on a trie-only entry
                const(char)[] fcopy;
                try
                {
                    fcopy = actualFilter.idup;
                    c.filters ~= fcopy;
                }
                catch (Exception)
                {
                    granted[ng] = 0x80;
                    retainOk[ng] = false;
                    filters[ng++] = null;
                    continue;
                }
                immutable grant = cast(ubyte) reqQos; // QoS0/1/2 out (reqQos already <=2)
                string sg;
                if (shareGroup.length)
                    try
                        sg = shareGroup.idup;
                    catch (Exception)
                    {
                    }
                immutable isNew = trieSubscribe(actualFilter, c, grant,
                        cast(ubyte)(v5 ? optByte : 0), sg, subId);
                if (!isNew)
                {
                    c.filters.length = c.filters.length - 1; // replaced: no new entry
                    foreach (idx, f; c.filters)
                        if (f == actualFilter && idx < c.subInfo.length && c.subInfo[idx].shareGroup == sg)
                            c.subInfo[idx] = SubInfo(grant, cast(ubyte)(v5 ? optByte : 0), sg, subId);
                }
                else // keep subInfo index-aligned with filters (for session resume)
                    try
                        c.subInfo ~= SubInfo(grant, cast(ubyte)(v5 ? optByte : 0), sg, subId);
                    catch (Exception)
                        c.filters.length = c.filters.length - 1; // drop to stay aligned
                // retain-handling (opts bits 4-5): 0 = always send retained on
                // subscribe, 1 = only if new, 2 = never. A SHARED subscription
                // never gets retained-on-subscribe [MQTT-4.8.2].
                immutable rh = v5 ? ((optByte >> 4) & 0x03) : 0;
                retainOk[ng] = shareGroup.length == 0 && (rh == 0 || (rh == 1 && isNew));
                filters[ng] = actualFilter;
                granted[ng++] = grant;
                if (c.sessionExpiry != 0)
                    keepSub(kept, sg, actualFilter, SubInfo(grant, cast(ubyte)(v5 ? optByte : 0), sg, subId));
            }
            if (ng == 0)
                return false; // [MQTT-3.8.3-3] at least one filter required
            o.appendByte(cast(char)(PT_SUBACK << 4));
            encodeVarint(o, cast(uint)(2 + (v5 ? 1 : 0) + ng));
            o.appendByte(cast(char)(pid >> 8));
            o.appendByte(cast(char)(pid & 0xFF));
            if (v5)
                o.appendByte(0); // v5 property length 0 (before the reason codes)
            foreach (g; granted[0 .. ng])
                o.appendByte(cast(char) g); // grant/reason: QoS 0/1/2 or 0x80 failure
            // retained messages matching the new filters, delivered after SUBACK
            immutable nowRt = MonoTime.currTime; // one clock read for the scan
            const(char)[][32] expiredBuf; // expired topics to evict after the loop
            size_t nExpired = 0;
            try
                foreach (topic, r; gRetained)
                {
                    if (r.payload.length == 0)
                        continue; // tombstone (deleted retained): never delivered
                    // v5 message-expiry: a retained message past its deadline is
                    // dropped, not delivered [MQTT-3.3.2-5], and evicted below.
                    if (r.hasExpiry && nowRt >= r.deadline)
                    {
                        if (nExpired < expiredBuf.length)
                            expiredBuf[nExpired++] = topic;
                        continue;
                    }
                    if (o.length > MQTT_OBOX_CAP)
                        break; // bounded replay burst (retained is QoS0/best-effort)
                    foreach (fi, f; filters[0 .. ng])
                        if (f !is null && retainOk[fi] && mqttFilterMatches(f, topic))
                        {
                            // v5 outgoing props: the subscription-identifier
                            // (retained delivered at SUBSCRIBE time also carries
                            // it) then a DECREMENTED message-expiry, ahead of the
                            // stored (expiry-stripped) props.
                            const(char)[] outProps = r.props;
                            if (v5 && (subId != 0 || r.hasExpiry))
                            {
                                static ByteBuffer pb;
                                pb.clear();
                                if (subId != 0)
                                {
                                    pb.appendByte(cast(char) 0x0B);
                                    encodeVarint(pb, subId);
                                }
                                if (r.hasExpiry)
                                {
                                    immutable long remS = (r.deadline - nowRt).total!"seconds";
                                    immutable uint rem = remS <= 0 ? 0
                                        : (remS > uint.max ? uint.max : cast(uint) remS);
                                    pb.appendByte(cast(char) 0x02);
                                    pb.appendByte(cast(char)(rem >> 24));
                                    pb.appendByte(cast(char)(rem >> 16));
                                    pb.appendByte(cast(char)(rem >> 8));
                                    pb.appendByte(cast(char) rem);
                                }
                                pb.append(r.props);
                                outProps = cast(const(char)[]) pb.data;
                            }
                            // retained delivered at min(msg QoS, granted QoS)
                            // [MQTT-3.8.4]. QoS1/2 needs a packet-id tracked in
                            // flight (PUBACK/PUBREC clears it); a saturated
                            // receive-maximum window degrades to QoS0.
                            immutable ubyte effQos = r.qos < granted[fi] ? r.qos : granted[fi];
                            ushort rpid = 0;
                            immutable rAt = o.length;
                            if (effQos >= 1)
                            {
                                immutable size_t win = c.sendMax < MQTT_QOS1_WINDOW
                                    ? c.sendMax : MQTT_QOS1_WINDOW;
                                if (c.inflight.length + c.outQos2.length < win)
                                    rpid = nextDeliveryPid(c);
                            }
                            if (rpid == 0)
                                buildPublish(o, topic, r.payload, true, v5, outProps);
                            else if (effQos == 2)
                            {
                                buildPublishQos2(o, topic, r.payload, true, rpid, v5, outProps);
                                try
                                    c.outQos2[rpid] = 1; // awaiting PUBREC
                                catch (Exception)
                                {
                                }
                            }
                            else
                            {
                                buildPublishQos1(o, topic, r.payload, true, rpid, v5, outProps);
                                try
                                    c.inflight[rpid] = true;
                                catch (Exception)
                                {
                                }
                            }
                            if (rpid != 0)
                                flew(c, rpid, cast(const(char)[]) o.data[rAt .. $]);
                            break;
                        }
                }
            catch (Exception)
            {
            }
            // evict the expired retained topics discovered during the scan (done
            // after iterating so we don't mutate the AA mid-foreach)
            foreach (t; expiredBuf[0 .. nExpired])
            {
                try
                {
                    if (auto rr = t in gRetained)
                    {
                        tRetainedBytes -= rr.payload.length + rr.props.length;
                        gRetained.remove(cast(string) t);
                    }
                }
                catch (Exception)
                {
                }
            }
            if (kept.length)
                sessionWrite(c, kept); // (yields; the SUBACK goes out after)
            return true;
        }
    case PT_UNSUBSCRIBE:
        {
            if (fl != 0x02)
                return bad(c, MALFORMED); // [MQTT-3.10.1-1]
            if (p.length < 2)
                return bad(c, MALFORMED);
            immutable pid = cast(ushort)((p[0] << 8) | p[1]);
            if (pid == 0)
                return false;
            size_t i = 2;
            immutable v5 = c.protoVer == 5;
            if (v5 && !mqttSkipProps(p, i)) // v5 UNSUBSCRIBE properties (user-props)
                return bad(c, MALFORMED);
            size_t nf = 0;
            static ByteBuffer codes; // TLS: no yield until they are out
            codes.clear();
            const(char)[][] gone; // from the session's record
            while (i < p.length)
            {
                const(char)[] filter;
                if (!rdStr(p, i, filter) || !mqttText(filter))
                    return bad(c, MALFORMED);
                nf++;
                ubyte code = 0x11; // no such subscription
                scope (exit)
                    codes.appendByte(cast(char) code);
                // a $share/<group>/<filter> unsubscribe removes only THAT shared
                // subscription; a normal filter removes only the normal one
                // (group ""). Both are group-specific (matchGroup=true).
                const(char)[] actualFilter = filter;
                string group;
                {
                    const(char)[] g, a;
                    bool malformed;
                    if (mqttParseShare(filter, g, a, malformed))
                    {
                        if (malformed)
                        {
                            code = BAD_FILTER;
                            continue;
                        }
                        actualFilter = a;
                        group = cast(string) g;
                    }
                }
                if (!mqttValidFilter(actualFilter))
                {
                    code = BAD_FILTER;
                    continue; // ack it, but never trie-walk a malformed filter
                }
                trieUnsubscribe(actualFilter, c, true, group);
                if (c.sessionExpiry != 0)
                    dropSub(gone, group, actualFilter);
                // remove ONE matching teardown record (the conn may still hold
                // other subscriptions — different group — at the same filter)
                foreach (idx, f; c.filters)
                    if (f == actualFilter && (idx >= c.subInfo.length || c.subInfo[idx].shareGroup == group))
                    {
                        code = 0;
                        c.filters[idx] = c.filters[$ - 1];
                        c.filters.length = c.filters.length - 1;
                        if (idx < c.subInfo.length) // keep subInfo index-aligned
                        {
                            c.subInfo[idx] = c.subInfo[$ - 1];
                            c.subInfo.length = c.subInfo.length - 1;
                        }
                        break;
                    }
            }
            if (nf == 0)
                return false; // [MQTT-3.10.3-2]
            o.appendByte(cast(char)(PT_UNSUBACK << 4));
            if (v5)
            {
                // v5 UNSUBACK: property block + one reason code per filter
                encodeVarint(o, cast(uint)(2 + 1 + nf));
                o.appendByte(cast(char)(pid >> 8));
                o.appendByte(cast(char)(pid & 0xFF));
                o.appendByte(0); // property length 0
                o.append(codes.data);
            }
            else
            {
                o.appendByte(cast(char) 2);
                o.appendByte(cast(char)(pid >> 8));
                o.appendByte(cast(char)(pid & 0xFF));
            }
            if (gone.length)
                sessionDrop(c, gone);
            return true;
        }
    case PT_PINGREQ:
        if (fl != 0 || p.length)
            return bad(c, MALFORMED);
        o.appendByte(cast(char)(PT_PINGRESP << 4));
        o.appendByte(cast(char) 0);
        return true;
    case PT_DISCONNECT:
        if (fl != 0)
            return bad(c, MALFORMED); // [MQTT-3.14.1-1] (and the will goes out)
        // A v5 DISCONNECT may override the session-expiry-interval, changing how
        // long the persistent session is kept [MQTT-3.1.2-23]. The cleanup path
        // reads c.sessionExpiry to persist/discard the session record.
        if (c.protoVer == 5)
        {
            uint sei;
            bool hasSei;
            if (immutable why = mqttDisconnectSEI(p, sei, hasSei))
                return bad(c, why);
            if (hasSei && sei != 0 && c.sessionExpiry == 0)
                return false; // [MQTT-3.14.2-2] there was to be no session
            if (hasSei)
                c.sessionExpiry = sei;
        }
        // [MQTT-3.14.4-3] a clean DISCONNECT drops the will. v5 adds a reason
        // code: 0x04 = "disconnect with will message" KEEPS it (teardown fires
        // it); any other reason (and all of v3) clears it.
        if (!(c.protoVer == 5 && p.length >= 1 && p[0] == 0x04))
        {
            c.willTopic = null;
            c.willPayload = null;
        }
        c.bye = true;
        return false;
    default:
        // types 0 and 15 are reserved; CONNACK/SUBACK/UNSUBACK/PINGRESP are
        // server->client only and never legitimate inbound. PUBACK/PUBREC/
        // PUBCOMP ARE legitimate now that we deliver QoS1/2 out (own cases
        // above). This default also replaces a final-switch that turned any of
        // them into a runtime SwitchError — one PUBREL used to crash the server.
        return false;
    }
}

// ---------------------------------------------------------------------------
// Tests

unittest // varint round-trip
{
    ByteBuffer b;
    foreach (v; [0u, 1, 127, 128, 16383, 16384, 268435455])
    {
        b.clear();
        encodeVarint(b, v);
        size_t pos = 0;
        uint back;
        assert(decodeVarint(b.data, pos, back));
        assert(back == v);
    }
}

unittest // filter matching semantics
{
    assert(mqttFilterMatches("a/b/c", "a/b/c"));
    assert(!mqttFilterMatches("a/b/c", "a/b"));
    assert(mqttFilterMatches("a/+/c", "a/b/c"));
    assert(!mqttFilterMatches("a/+/c", "a/b/d"));
    assert(!mqttFilterMatches("a/+", "a/b/c"));
    assert(mqttFilterMatches("a/#", "a/b/c"));
    assert(mqttFilterMatches("a/#", "a"));
    assert(mqttFilterMatches("#", "anything/at/all"));
    assert(mqttFilterMatches("+/b", "a/b"));
    assert(!mqttFilterMatches("+/b", "a/c"));
    assert(!mqttFilterMatches("b/+", "a/b"));
}

unittest // [MQTT-4.7.2-1] '$' topics never match root-level wildcards
{
    assert(!mqttFilterMatches("#", "$SYS/broker/load"));
    assert(!mqttFilterMatches("+/broker/load", "$SYS/broker/load"));
    assert(mqttFilterMatches("$SYS/#", "$SYS/broker/load"));
    assert(mqttFilterMatches("$SYS/+/load", "$SYS/broker/load"));
}

unittest // topic-name and filter validation
{
    assert(mqttValidTopicName("a/b/c"));
    assert(mqttValidTopicName("/"));
    assert(!mqttValidTopicName(""));
    assert(!mqttValidTopicName("a/+/c"));
    assert(!mqttValidTopicName("a/#"));
    assert(!mqttValidTopicName("a\0b"));
    assert(mqttValidTopicName("ção") && !mqttValidTopicName("a\xff"));
    assert(mqttValidFilter("a/+/c"));
    assert(mqttValidFilter("a/#"));
    assert(mqttValidFilter("#"));
    assert(mqttValidFilter("a//b"));
    assert(!mqttValidFilter(""));
    assert(!mqttValidFilter("a/#/b"));
    assert(!mqttValidFilter("a+"));
    assert(!mqttValidFilter("+a"));
    assert(!mqttValidFilter("a/b#"));
}
