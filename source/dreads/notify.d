module dreads.notify;

// Redis keyspace notifications. A keyspace-mutating command fires an event that,
// gated by the `notify-keyspace-events` flags, publishes to:
//   __keyspace@<db>__:<key>    with message = <event>   (K flag)
//   __keyevent@<db>__:<event>  with message = <key>     (E flag)
// The <db> is the index of the database the command touched (gNotifyDb, set by
// the dispatch and the active-expire/eviction cycles). The command layer (commands.d)
// calls notifyKeyspaceEvent without depending on the server/pubsub module: the
// server installs `gNotifyPublish` pointing at gPubSub.publish.

import dreads.mem : ByteBuffer;
import dreads.resp : RVal;

/// Event-class bits. K/E select WHERE to publish; the rest are command classes.
enum NClass : uint
{
    keyspace = 1 << 0, // K
    keyevent = 1 << 1, // E
    generic = 1 << 2, // g
    str = 1 << 3, // $
    list = 1 << 4, // l
    set = 1 << 5, // s
    hash = 1 << 6, // h
    zset = 1 << 7, // z
    expired = 1 << 8, // x
    evicted = 1 << 9, // e
    stream = 1 << 10, // t
    keymiss = 1 << 11, // m
    newkey = 1 << 12, // n
    modevt = 1 << 13, // d
    // "A" alias = "g$lshzxet[d]" — every class except keymiss/newkey.
    all = generic | str | list | set | hash | zset | expired | evicted | stream | modevt,
}

// JUSTIFIED __gshared exception: word-size flag mirror of CONFIG
// notify-keyspace-events — written by CONFIG SET (rare), read as a gate.
__gshared uint gNotifyFlags = 0;
// The word every notification point actually TESTS: gNotifyFlags, or all ones
// while a Search index (FT.*) exists anywhere — then every keyspace event must
// also reach the index maintenance (ftMarkDirty), whatever the client-visible
// flags are. Folding the gate into the one word keeps the no-index cost at
// exactly what it was (one load + test). Kept in sync by syncNotifyGate().
__gshared uint gNotifyGate = 0;
// JUSTIFIED __gshared exception: word-size flag, written by FT.CREATE/DROPINDEX.
__gshared bool gFtActive = false;
// Set while the AOF replays (the load ends with a full index rebuild, so the
// replayed writes need no per-key tracking).
__gshared bool gFtLoading = false;
// Installed once at boot (before shard threads), read-only afterwards.
__gshared void function(int db, scope const(char)[] key) @nogc nothrow gFtDirtyHook;
__gshared void function() @nogc nothrow gFtFlushHook;
__gshared void function() @nogc nothrow gFtClearHook;

/// Gate bit: a Search index exists (the gate then passes every event class).
enum uint NOTIFY_FT = 1u << 31;

/// Recompute the gate after gNotifyFlags or gFtActive changed. The K/E
/// (where-to-publish) bits always come from gNotifyFlags alone.
void syncNotifyGate() @nogc nothrow
{
    // Nobody listens while the AOF replays; and one thread stands for each shard in turn then, whose
    // buffer of events would be of one shard's allocator and grow by another's.
    gNotifyGate = gFtLoading ? 0 : gFtActive
        ? (gNotifyFlags | NClass.all | NClass.keymiss | NClass.newkey | NOTIFY_FT)
        : gNotifyFlags;
}

/// The Search side of a keyspace event (out of line: the event path's own
/// code — and so its callers' — stays what it was without an index).
pragma(inline, false) private void notifyFtKey(int db, uint klass, scope const(char)[] key) @nogc nothrow
{
    // db 0 only; a read miss changes nothing; the AOF replay ends in a rebuild
    if (db != 0 || gFtLoading || (klass & NClass.keymiss))
        return;
    appU32(pending, FT_REC | cast(uint) key.length);
    pending.append(key);
}
// JUSTIFIED __gshared exception: installed once at boot, before shard threads
// exist; read-only afterwards (same for gPublishHook below).
__gshared void delegate(scope const(char)[] chan, scope const(char)[] msg) nothrow gNotifyPublish;
/// After the events: waits, where it may, until they are not too many. (gNotifyPublish never waits.)
__gshared void delegate() nothrow gNotifyRoom;
// PUBLISH/SPUBLISH from the data plane (a redis.call inside a script reaches the
// pub/sub layer through this, since dispatch can't touch the server module). The
// server installs it pointing at gPubSub/gShardPubSub.publish; returns the number
// of clients the message reached. `shard` selects the sharded channel space.
__gshared long delegate(scope const(char)[] chan, scope const(char)[] msg, bool shard) nothrow gPublishHook;
/// PUBSUB, or LASTSAVE, from a script.
__gshared void delegate(bool lastSave, scope const(RVal)[] args, ref ByteBuffer o) nothrow gServerHook;
// Events are QUEUED here (length-prefixed chan,msg pairs) by notifyKeyspaceEvent,
// which runs inside the @nogc command dispatch and so cannot publish directly.
// The server drains this via flushPendingNotify() after the command, on the
// non-@nogc side. THREAD-LOCAL (share-nothing): each shard queues and drains the
// events of the commands IT executed; the publish itself is that shard's local
// pub/sub registry (shard-local v1, see server.d gPubSub).
private ByteBuffer pending;
// A record whose length word has this bit is a Search key (see
// notifyKeyspaceEventDb), not a (chan, msg) event pair.
private enum uint FT_REC = 0x8000_0000;

private void appU32(ref ByteBuffer b, uint v) @nogc nothrow
{
    b.appendByte(cast(char)(v & 0xFF));
    b.appendByte(cast(char)((v >> 8) & 0xFF));
    b.appendByte(cast(char)((v >> 16) & 0xFF));
    b.appendByte(cast(char)((v >> 24) & 0xFF));
}

/// Run `f` with no event told to anybody.
void quietly(scope void delegate() nothrow f) nothrow
{
    immutable n = pending.length;
    f();
    pending.truncate(n);
}

/// The indexes are to read `key` again.
void indexAgain(int db, scope const(char)[] key) nothrow @nogc
{
    if (gFtActive)
        notifyFtKey(db, 0, key);
}

// Queue one (chanA ~ chanB, msg) pair.
private void queuePair(scope const(char)[] chanA, scope const(char)[] chanB,
        scope const(char)[] msg) @nogc nothrow
{
    appU32(pending, cast(uint)(chanA.length + chanB.length));
    pending.append(chanA);
    pending.append(chanB);
    appU32(pending, cast(uint) msg.length);
    pending.append(msg);
}

/// Render a flag bitmask back to its CANONICAL string (Redis's
/// keyspaceEventsFlagsToString order), so CONFIG GET round-trips normalized:
/// class flags (or `A` when all present) g$lshzxetd, then m, n, then K, E.
/// `A` collapses the class group only — m/n stay explicit (they're not in A).
const(char)[] notifyFlagsToString(uint flags, return scope char[] buf) @nogc nothrow
{
    size_t n = 0;
    if ((flags & NClass.all) == NClass.all)
        buf[n++] = 'A';
    else
    {
        if (flags & NClass.generic) buf[n++] = 'g';
        if (flags & NClass.str) buf[n++] = '$';
        if (flags & NClass.list) buf[n++] = 'l';
        if (flags & NClass.set) buf[n++] = 's';
        if (flags & NClass.hash) buf[n++] = 'h';
        if (flags & NClass.zset) buf[n++] = 'z';
        if (flags & NClass.expired) buf[n++] = 'x';
        if (flags & NClass.evicted) buf[n++] = 'e';
        if (flags & NClass.stream) buf[n++] = 't';
        if (flags & NClass.modevt) buf[n++] = 'd';
    }
    if (flags & NClass.keymiss) buf[n++] = 'm';
    if (flags & NClass.newkey) buf[n++] = 'n';
    if (flags & NClass.keyspace) buf[n++] = 'K';
    if (flags & NClass.keyevent) buf[n++] = 'E';
    return buf[0 .. n];
}

/// Parse the flag string ("KEA", "Kxge", ...) into a bitmask. false on a bad char.
bool parseNotifyFlags(scope const(char)[] s, out uint flags) @nogc nothrow
{
    foreach (c; s)
    {
        switch (c)
        {
        case 'K': flags |= NClass.keyspace; break;
        case 'E': flags |= NClass.keyevent; break;
        case 'g': flags |= NClass.generic; break;
        case '$': flags |= NClass.str; break;
        case 'l': flags |= NClass.list; break;
        case 's': flags |= NClass.set; break;
        case 'h': flags |= NClass.hash; break;
        case 'z': flags |= NClass.zset; break;
        case 'x': flags |= NClass.expired; break;
        case 'e': flags |= NClass.evicted; break;
        case 't': flags |= NClass.stream; break;
        case 'm': flags |= NClass.keymiss; break;
        case 'n': flags |= NClass.newkey; break;
        case 'd': flags |= NClass.modevt; break;
        case 'A': flags |= NClass.all; break;
        default: return false;
        }
    }
    return true;
}

/// Queue an event of `klass` (published after the command). No-op unless the
/// class is enabled and at least one of K/E is set. @nogc: safe to call from the
/// command dispatch. Cheap in the common (disabled) case: one bit test.
/// The db index the notification channels are shaped for — set by the command
/// dispatch (and the active-expire/eviction loops) to the keyspace being touched,
/// so `__keyspace@<db>__` / `__keyevent@<db>__` name the RIGHT database, not 0.
/// THREAD-LOCAL (phase 2.5c): each shard thread dispatches / sweeps its own
/// keyspaces concurrently — a __gshared here let one shard's db index leak into
/// another shard's channel names (`pending` right below is TLS for the same
/// reason).
public int gNotifyDb;
/// The keys being deleted are evicted ones: the caller tells of it ("evicted"), not DEL.
public bool tEvicting;

version (KeyWatch) // see dreads.keywatch
{
    void function(scope const(char)[] key, bool write) @nogc nothrow tKeyTouched; // TLS

    void keyTouched(scope const(char)[] key, bool write) @nogc nothrow
    {
        if (tKeyTouched !is null)
            tKeyTouched(key, write);
    }
}

pragma(inline, true) void notifyKeyspaceEvent(uint klass, scope const(char)[] event,
        scope const(char)[] key) @nogc nothrow
{
    version (KeyWatch)
    {
        if (!(klass & (NClass.keymiss | NClass.expired | NClass.evicted)))
            keyTouched(key, true);
    }
    // Delegate to the db-aware formatter with the current command's db — the
    // channel is `__keyspace@<gNotifyDb>__`, not a hardcoded @0.
    if (gNotifyGate & klass)
        notifyKeyspaceEventSlow(gNotifyDb, klass, event, key);
}

/// Like notifyKeyspaceEvent but targets a SPECIFIC db's channels — needed by the
/// cross-db commands (MOVE fires `move_from` on the source db and `move_to` on the
/// destination db). Formats `__keyspace@<db>__:` / `__keyevent@<db>__:` @nogc.
///
/// The gate test is FORCED inline at every call site and everything else lives
/// out of line: a disabled event costs its caller one load + test + branch, by
/// construction — not by whatever the inliner decides about this body (which
/// is what it used to depend on, and why growing the body cost INCR instr/op).
pragma(inline, true) void notifyKeyspaceEventDb(int db, uint klass, scope const(char)[] event,
        scope const(char)[] key) @nogc nothrow
{
    if (gNotifyGate & klass)
        notifyKeyspaceEventSlow(db, klass, event, key);
}

pragma(inline, false) private void notifyKeyspaceEventSlow(int db, uint klass,
        scope const(char)[] event, scope const(char)[] key) @nogc nothrow
{
    import core.stdc.stdio : snprintf;
    import dreads.obj : RESP_DBS;

    if (db >= RESP_DBS)
        return; // what a broker does with its data is not for RESP clients
    immutable f = gNotifyGate;
    if (f & NOTIFY_FT)
    {
        // a Search index exists: queue the key for it (into the same TLS
        // buffer as the events, drained after the command), then apply the
        // client-visible class filter the gate let through
        notifyFtKey(db, klass, key);
        if (!(gNotifyFlags & klass))
            return;
    }
    if (tEvicting && klass != NClass.evicted)
        return;
    char[32] ksbuf = void, kebuf = void;
    immutable kn = snprintf(ksbuf.ptr, ksbuf.length, "__keyspace@%d__:", db);
    immutable en = snprintf(kebuf.ptr, kebuf.length, "__keyevent@%d__:", db);
    // snprintf returns the would-be length; guard against a truncating (too-large)
    // db so the slice can never run past the buffer.
    if (kn <= 0 || kn > ksbuf.length || en <= 0 || en > kebuf.length)
        return;
    // `new` (and `keymiss`) are keyevent-only in Redis — there is no
    // __keyspace__:new channel — so they never take the keyspace branch.
    immutable eventOnly = (klass & (NClass.newkey | NClass.keymiss)) != 0;
    if ((f & NClass.keyspace) && !eventOnly)
        queuePair(ksbuf[0 .. kn], key, event);
    if (f & NClass.keyevent)
        queuePair(kebuf[0 .. en], event, key);
}

/// Publish and clear everything queued since the last flush. Called by the server
/// after each command, on the non-@nogc side (gNotifyPublish -> gPubSub.publish).
void flushPendingNotify() nothrow
{
    if (pending.length == 0)
    {
        if (gFtActive && gFtFlushHook !is null)
            gFtFlushHook();
        return;
    }
    if (gNotifyPublish !is null || gFtActive)
    {
        auto d = pending.data;
        size_t p = 0;
        while (p + 4 <= d.length)
        {
            uint cl = d[p] | (d[p + 1] << 8) | (d[p + 2] << 16) | (d[p + 3] << 24);
            p += 4;
            if (cl & FT_REC) // a key a Search index must re-read
            {
                cl &= ~FT_REC;
                if (p + cl > d.length)
                    break;
                if (gFtDirtyHook !is null)
                    gFtDirtyHook(0, cast(const(char)[]) d[p .. p + cl]);
                p += cl;
                continue;
            }
            if (p + cl + 4 > d.length) // truncated/corrupt frame: stop, don't over-slice
                break;
            auto chan = cast(const(char)[]) d[p .. p + cl];
            p += cl;
            immutable ml = d[p] | (d[p + 1] << 8) | (d[p + 2] << 16) | (d[p + 3] << 24);
            p += 4;
            if (p + ml > d.length)
                break;
            auto msg = cast(const(char)[]) d[p .. p + ml];
            p += ml;
            if (gNotifyPublish !is null)
                gNotifyPublish(chan, msg);
        }
    }
    pending.clear();
    if (gFtActive && gFtFlushHook !is null)
        gFtFlushHook(); // reindex the keys this command touched
    if (gNotifyRoom !is null)
        gNotifyRoom();
}

/// Hand the queued Search keys to the index NOW (a search inside MULTI or a
/// script must see the writes before it), keeping the events for the regular
/// flush. @nogc: the search runs inside the command dispatch.
void ftTakePendingKeys() @nogc nothrow @trusted
{
    if (pending.length == 0 || gFtDirtyHook is null)
        return;
    auto d = pending.data;
    bool any;
    size_t p = 0;
    while (p + 4 <= d.length)
    {
        uint cl = d[p] | (d[p + 1] << 8) | (d[p + 2] << 16) | (d[p + 3] << 24);
        p += 4;
        if (cl & FT_REC)
        {
            any = true;
            cl &= ~FT_REC;
            if (p + cl > d.length)
                break;
            gFtDirtyHook(0, cast(const(char)[]) d[p .. p + cl]);
            p += cl;
            continue;
        }
        if (p + cl + 4 > d.length)
            break;
        p += cl;
        immutable ml = d[p] | (d[p + 1] << 8) | (d[p + 2] << 16) | (d[p + 3] << 24);
        p += 4 + ml;
    }
    if (!any)
        return;
    // keep only the event records
    ByteBuffer keep;
    p = 0;
    while (p + 4 <= d.length)
    {
        uint cl = d[p] | (d[p + 1] << 8) | (d[p + 2] << 16) | (d[p + 3] << 24);
        immutable st = p;
        p += 4;
        if (cl & FT_REC)
        {
            p += cl & ~FT_REC;
            continue;
        }
        if (p + cl + 4 > d.length)
            break;
        p += cl;
        immutable ml = d[p] | (d[p + 1] << 8) | (d[p + 2] << 16) | (d[p + 3] << 24);
        p += 4 + ml;
        if (p > d.length)
            break;
        keep.append(d[st .. p]);
    }
    pending.clear();
    pending.append(keep.data);
    keep.release();
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

version (unittest)
{
    import fluent.asserts;
}

unittest // flag parsing
{
    uint f;
    assert(parseNotifyFlags("", f) && f == 0);
    assert(parseNotifyFlags("KEA", f));
    assert((f & NClass.keyspace) && (f & NClass.keyevent) && (f & NClass.str) && (f & NClass.generic));
    assert(!(f & NClass.keymiss)); // A excludes m/n
    f = 0;
    assert(parseNotifyFlags("Kx", f) && (f & NClass.keyspace) && (f & NClass.expired) && !(f & NClass.keyevent));
    assert(!parseNotifyFlags("KZ", f)); // 'Z' is not a valid flag
}

unittest // event routing to keyspace / keyevent channels
{
    static struct Cap
    {
        __gshared const(char)[] chan, msg;
        __gshared int n;
    }
    gNotifyPublish = (scope const(char)[] c, scope const(char)[] m) nothrow{
        Cap.chan = c.idup;
        Cap.msg = m.idup;
        Cap.n++;
    };
    scope (exit)
    {
        gNotifyPublish = null;
        gNotifyFlags = 0;
        syncNotifyGate();
    }

    // class disabled -> nothing
    gNotifyFlags = NClass.keyspace | NClass.keyevent; // no class bits
    syncNotifyGate();
    Cap.n = 0;
    notifyKeyspaceEvent(NClass.str, "set", "foo");
    flushPendingNotify();
    assert(Cap.n == 0);

    // K only
    gNotifyFlags = NClass.keyspace | NClass.str;
    syncNotifyGate();
    Cap.n = 0;
    notifyKeyspaceEvent(NClass.str, "set", "foo");
    flushPendingNotify();
    assert(Cap.n == 1 && Cap.chan == "__keyspace@0__:foo" && Cap.msg == "set");

    // E only
    gNotifyFlags = NClass.keyevent | NClass.generic;
    syncNotifyGate();
    Cap.n = 0;
    notifyKeyspaceEvent(NClass.generic, "del", "bar");
    flushPendingNotify();
    assert(Cap.n == 1 && Cap.chan == "__keyevent@0__:del" && Cap.msg == "bar");

    // both K and E -> two publishes
    gNotifyFlags = NClass.keyspace | NClass.keyevent | NClass.generic;
    syncNotifyGate();
    Cap.n = 0;
    notifyKeyspaceEvent(NClass.generic, "expire", "k");
    flushPendingNotify();
    assert(Cap.n == 2);
}
