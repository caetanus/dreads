module dreads.server;

import dreads.hot : hotText;

// TCP front-end on vibe-core (fiber per connection, single-threaded event
// loop) feeding the @nogc data plane: ByteBuffer I/O staging, zero-copy RESP
// parsing with a per-connection Arena, and command dispatch against the typed
// keyspace. Non-subscriber connections write replies synchronously (the hot
// path). Once a connection subscribes it flips to an async output queue drained
// by a dedicated writer fiber: the publisher never blocks on a slow subscriber's
// socket, output stays ordered (replies and messages share the one queue), and
// nothing is left out (who does not read is let go: client-output-buffer-limit). See PUBSUB.md.
// vibe-core owns only the socket lifecycle; nothing here allocates on the GC
// heap per request (the mutex and TCPConnection are one-time per connection).

import core.builtins : expect;
import core.stdc.stdio : printf;

import core.time : seconds, msecs;

import vibe.core.core : runEventLoop, runTask, setTimer, yield;
import dreads.listen : listenTCP, listenTogether, readyToListen, tryListenTCP;
import vibe.core.net : TCPConnection, connectTCP, TCPListenOptions;
import vibe.core.stream : IOMode;
import vibe.core.sync : LocalManualEvent, ManualEvent, TaskMutex, createManualEvent, createSharedManualEvent;
import vibe.core.task : Task;

import dreads.acl : AclUser, aclUser, aclInit, aclCheckPassword, aclGetOrCreate,
    aclApplyRule, aclApplyRules, aclRefusal, aclDescribePerm, aclDelUser, aclEachUser, aclCatNames, aclCmdIndex, aclCanRunCmd,
    aclUnrestricted, aclDescribeCommands, aclDescribeKeys, aclDescribeChannels,
    aclEncodeCanonicalSetuser, aclApplyCanonical, aclCanAccessChannel, aclDbToken, aclSubExists, aclCmdDeniedChannel, aclEveryChannel,
    aclDeniedKey, aclCanRunCmdSub, aclCmdHasSubRule, aclIsContainer, aclLogAdd,
    aclLogReset, gAclLogSend, aclNewUser, aclFreeUser, aclLogCount, aclLogAt, gAclLogMaxLen, gAclActive, aclDeniedDb,
    aclCanAccessDb, aclCanAccessKey, forEachCommandKey, streamsWord;
import dreads.aclcat : CMD_NAME_MAX, cmdIx, gCmdCats;
import dreads.cluster : isForeign;
import dreads.cmdform : gFormChecked, isWord, refusedForm;
import dreads.authpw : initAuthPw;
import dreads.aof : Aof, aofLoad, aofRewrite, aofShardFile;
import dreads.monitor : monitored;
import dreads.commands : ofOp, upperName, dispatch, dispatchPlain, globMatch, globMatchAny, isWriteCommand, isPausedByWrite,
    cmdWriteByIdx, cmdDenyOomByIdx, raftLogsByIdx, gScriptWritesHook, propagationOverride, parseLong, parseUlong, gWriteNoOp, dispatchWrite, markNothing, plainIncr;
import dreads.shard : sharded, myKeyspace, ShardPending;
import vibe.core.taskpool : TaskPool;
import dreads.stats : gTotalErrorReplies, statErrorReply, resetErrorStats,
    gCmdStats, CmdStat, statCall, statRejected, resetCmdStats;

// A command held by a WRITE-mode CLIENT PAUSE: the may-replicate write set, plus
// EVAL/EVALSHA/FCALL only when the script actually may write (the scripting hook
// reads the shebang / function flags; read-only scripts pass the barrier).
private bool heldByWritePause(scope const(char)[] uname, const ref RVal cmd) @nogc nothrow
{
    if (uname == "EVAL" || uname == "EVALSHA" || uname == "FCALL")
        return gScriptWritesHook !is null && gScriptWritesHook(uname, cmd);
    return isPausedByWrite(uname);
}
import dreads.config : applyDirective, gConfig, isRuntimeSettable, isCompatModeParam, parseMemory;
import dreads.tls : SSL_CTX, TlsClientAuth, TlsConn, tlsServerCtx, gTlsCtx;
import dreads.mem : Arena, ByteBuffer, copyTo;
import dreads.hotkeys : gHotKeys, hotkeysCommand, hotkeysNote, hotkeysStart, hotkeysTick;
import dreads.slowlog : gSlowEvery, gSlowTicks, slowlogNote, slowlogSettle, slowlogStart, ticks;
import dreads.alloc : ConnAllocator, gThreadsPolicy;
import emplace.vector : Vector;
import emplace.smartptr : Shared, Weak;
import dreads.info : Role;
import dreads.notify : flushPendingNotify, gNotifyFlags, gNotifyGate, gNotifyDb, indexAgain, NClass, notifyKeyspaceEvent,
    quietly, tEvicting;
import dreads.stream : nowMs;
import dreads.smallhash : SmallHash;
import dreads.obj : Keyspace, gDbs, NUM_DBS, RESP_DBS,
    ObjType, gBlockedClients, gConnectedClients,
    gImportSourceActive;
import dreads.dict : Dict, Unit;
import dreads.fair : letOthers;
import dreads.pubsub : PubSub, Subscriber, RcMsg, rcFromBytes, rcData, rcRetain, rcRelease, rcAsPush,
    pubsubTapArm, pubsubTapDrain, pubsubTapExpire, pubsubTapPending;
import dreads.replicator : gApplyWriter, gReplicator;
import dreads.alloc : MAX_SHARDS;
import dreads.resp;
import dreads.scripting : evalCommand, scriptCommand, scriptSetPendingUser;

private enum READ_CHUNK = 16 * 1024;
private enum READ_MOST = 4 * READ_CHUNK;

/// RESP reads bypass vibe's per-connection read buffer (DREADS_DIRECT_READ=0
/// restores it, for A/B). Read once, lazily: server.d sits in a module-ctor
/// cycle, so no static constructor here. Benign race: every thread computes
/// the same value.
private __gshared byte gDirectReadState; // 0 unknown, 1 on, 2 off

private @property bool gDirectRead() @trusted nothrow @nogc
{
    if (gDirectReadState == 0)
    {
        import core.stdc.stdlib : getenv;

        auto v = getenv("DREADS_DIRECT_READ");
        gDirectReadState = (v !is null && v[0] == '0') ? 2 : 1;
    }
    return gDirectReadState == 1;
}

/// See Config.exitWithStdin.
private void endWithStdin() @trusted nothrow
{
    version (Posix)
    {
        static void watch() nothrow
        {
            import core.stdc.errno : EINTR, errno;
            import core.sys.posix.signal : kill, SIGTERM;
            import core.sys.posix.unistd : getpid, read;

            ubyte[256] b = void;
            for (;;)
            {
                immutable n = read(0, b.ptr, b.length);
                if (n == 0 || (n < 0 && errno != EINTR))
                    break;
            }
            kill(getpid(), SIGTERM);
        }

        try
        {
            import core.thread : Thread;

            auto t = new Thread(&watch);
            t.isDaemon = true;
            t.start();
        }
        catch (Exception)
            assert(false, "the thread that watches the standard input did not start");
    }
}

version (Posix)
{
/// Redis `unixsocket`: serve RESP on an AF_UNIX path as well. AF_UNIX has no
/// SO_REUSEPORT fan-out, so one accept thread takes every connection and deals
/// the fds round-robin to the shards; each shard adopts its fds on its OWN event
/// driver (no fd ever touches a foreign driver, so no bytes can be read by the
/// wrong thread). A stale socket file is removed first, as Redis does; `perm`
/// (octal, 0 = keep the umask's) is applied after bind.
private final class UnixAdoptQ
{
    import vibe.core.sync : ManualEvent, createSharedManualEvent;

    enum CAP = 1024; // a power of two
    int[CAP] fds;
    shared uint head; // consumer (the shard) advances
    shared uint tail; // producer (the accept thread) advances
    shared(ManualEvent) evt;

    this() nothrow
    {
        try
            evt = createSharedManualEvent();
        catch (Exception)
            assert(false, "unix adopt event alloc failed");
    }

    /// Accept thread: hand `fd` to this shard; false = full (caller closes).
    bool push(int fd) nothrow @nogc
    {
        import core.atomic : atomicLoad, atomicStore, MemoryOrder;

        immutable t = atomicLoad!(MemoryOrder.raw)(tail);
        if (t - atomicLoad!(MemoryOrder.acq)(head) >= CAP)
            return false;
        fds[t & (CAP - 1)] = fd;
        atomicStore!(MemoryOrder.rel)(tail, t + 1);
        return true;
    }
}

private __gshared UnixAdoptQ[] gUnixAdopt; // [serving thread]; empty = no unixsocket
private __gshared int gUnixListenFd = -1;

private void listenUnixSocket(string path, uint perm) @trusted nothrow
{
    import core.stdc.errno : errno;
    import core.stdc.stdio : fprintf, stderr;
    import core.stdc.string : strerror;
    import core.sys.posix.sys.socket : AF_UNIX, SOCK_STREAM, bind, listen, sockaddr, socket;
    import core.sys.posix.sys.stat : chmod;
    import core.sys.posix.sys.un : sockaddr_un;
    import core.sys.posix.unistd : close, unlink;
    import core.thread : Thread;
    import dreads.shard : gShardCount;
    import std.string : toStringz;

    sockaddr_un un;
    if (path.length >= un.sun_path.length)
    {
        fprintf(stderr, "dreads: unixsocket path too long: %.*s\n", cast(int) path.length, path.ptr);
        return;
    }
    un.sun_family = AF_UNIX;
    foreach (i, ch; path)
        un.sun_path[i] = cast(byte) ch;
    immutable cpath = path.toStringz;
    if (gShardCount == 1)
    {
        // One shard: nothing to deal. vibe's own listener is measurably faster
        // here than accept-thread + adopt (A/B: GET P16 s1 2.30M vs 2.08M, same
        // instr/op), so it gets the address instead.
        unlink(cpath);
        listenUnixVibe(path, un, perm);
        return;
    }
    version (linux)
    {
        enum SOCK_CLOEXEC_ = 0x80000;
        immutable fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC_, 0);
        if (fd < 0)
            return;
    }
    else
    {
        // No SOCK_CLOEXEC in socket()'s type outside Linux: set FD_CLOEXEC after.
        import core.sys.posix.fcntl : fcntl, F_SETFD, FD_CLOEXEC;
        immutable fd = socket(AF_UNIX, SOCK_STREAM, 0);
        if (fd < 0)
            return;
        fcntl(fd, F_SETFD, FD_CLOEXEC);
    }
    unlink(cpath);
    if (bind(fd, cast(sockaddr*)&un, un.sizeof) != 0 || listen(fd, 511) != 0)
    {
        fprintf(stderr, "dreads: cannot listen on unix socket %.*s: %s\n",
                cast(int) path.length, path.ptr, strerror(errno));
        close(fd);
        return;
    }
    if (perm)
        chmod(cpath, cast(mode_t) perm);
    gUnixListenFd = fd;
    // (threads policy: gShardCount counts partitions; the event loops are fewer)
    gUnixAdopt.length = gThreadsPolicy ? gConfig.threads : gShardCount;
    foreach (ref q; gUnixAdopt)
        q = new UnixAdoptQ();
    runTask(() nothrow { unixAdoptLoop(); }); // shard 0 = this (main) thread
    try
    {
        auto t = new Thread(&unixAcceptThread);
        t.isDaemon = true;
        t.start();
    }
    catch (Exception)
    {
        fprintf(stderr, "dreads: unix socket accept thread failed to start\n");
        return;
    }
    printf("dreads listening on unix socket %.*s\n", cast(int) path.length, path.ptr);
}

import core.sys.posix.sys.types : mode_t;
import core.sys.posix.sys.un : sockaddr_un;

/// shards == 1: vibe's listenTCP straight on the AF_UNIX address.
private void listenUnixVibe(string path, ref const sockaddr_un un, uint perm) @trusted nothrow
{
    import core.stdc.stdio : fprintf, stderr;
    import core.sys.posix.sys.stat : chmod;
    import std.socket : AddressFamily;
    import std.string : toStringz;
    import vibe.core.net : NetworkAddress;

    NetworkAddress na;
    na.family = AddressFamily.UNIX;
    *na.sockAddrUnix = un;
    try
    {
        cast(void) tryListenTCP(delegate(TCPConnection conn) @trusted nothrow {
            serveClient(conn);
        }, na, TCPListenOptions.defaults);
        if (perm)
            chmod(path.toStringz, cast(mode_t) perm);
        printf("dreads listening on unix socket %.*s\n", cast(int) path.length, path.ptr);
    }
    catch (Exception e)
        fprintf(stderr, "dreads: cannot listen on unix socket %.*s: %.*s\n",
                cast(int) path.length, path.ptr, cast(int) e.msg.length, e.msg.ptr);
}

version (linux)
    private extern (C) int accept4(int, void*, void*, int) nothrow @nogc; // glibc, Linux
else
{
    /// accept4 for systems without it (macOS): accept, then the same two flags by fcntl.
    private int accept4(int fd, void* addr, void* len, int flags) nothrow @nogc
    {
        import core.sys.posix.fcntl : fcntl, F_GETFL, F_SETFL, F_SETFD, FD_CLOEXEC, O_NONBLOCK;
        import core.sys.posix.sys.socket : accept, sockaddr, socklen_t;

        immutable cfd = accept(fd, cast(sockaddr*) addr, cast(socklen_t*) len);
        if (cfd < 0)
            return cfd;
        fcntl(cfd, F_SETFD, FD_CLOEXEC);
        fcntl(cfd, F_SETFL, fcntl(cfd, F_GETFL) | O_NONBLOCK);
        return cfd;
    }
}

/// The unix socket's accept loop (its own thread: a blocking accept4 costs
/// no event loop anything). Deals fds round-robin over the shards.
private void unixAcceptThread() nothrow
{
    import core.stdc.errno : errno, EINTR;
    import core.sys.posix.unistd : close;
    import dreads.posix : usleep;

    enum SOCK_NONBLOCK_ = 0x800, SOCK_CLOEXEC_ = 0x80000;
    uint rr = 0;
    for (;;)
    {
        immutable cfd = accept4(gUnixListenFd, null, null, SOCK_NONBLOCK_ | SOCK_CLOEXEC_);
        if (cfd < 0)
        {
            if (errno != EINTR)
                usleep(10_000); // EMFILE/ENOBUFS/...: back off, don't spin
            continue;
        }
        auto q = gUnixAdopt[rr++ % gUnixAdopt.length];
        if (!q.push(cfd))
        {
            close(cfd); // that shard has CAP connections still waiting: shed
            continue;
        }
        q.evt.emit();
    }
}

/// Per shard: adopt the fds the accept thread dealt us, one serveClient task each.
private void unixAdoptLoop() nothrow
{
    import core.atomic : atomicLoad, atomicStore, MemoryOrder;
    import dreads.shard : tShard;

    auto q = gUnixAdopt[tShard];
    for (;;)
    {
        immutable ec = q.evt.emitCount;
        uint h = atomicLoad!(MemoryOrder.raw)(q.head);
        while (h != atomicLoad!(MemoryOrder.acq)(q.tail))
        {
            immutable fd = q.fds[h & (UnixAdoptQ.CAP - 1)];
            atomicStore!(MemoryOrder.rel)(q.head, ++h);
            runTask(function (int f) nothrow { serveAdopted(f); }, fd);
        }
        q.evt.waitUninterruptible(ec);
    }
}

/// Wrap an accepted fd as a TCPConnection on THIS thread's driver (what vibe's
/// listenTCP does internally; its constructor is private) and serve it.
private void serveAdopted(int fd) @trusted nothrow
{
    import core.sys.posix.unistd : close;
    import eventcore.core : eventDriver;
    import eventcore.driver : StreamSocketFD;

    auto sock = eventDriver.sockets.adoptStream(fd);
    if (sock == StreamSocketFD.invalid)
    {
        close(fd);
        return;
    }
    {
        import eventcore.drivers.posix.dreadsadopt : markAdoptedConnected;

        markAdoptedConnected(cast(Object) eventDriver, sock);
    }
    TCPConnection conn;
    auto ctx = &eventDriver.sockets.userData!(TCPConnection.Context)(sock);
    ctx.readBuffer.capacity = 4096;
    ctx.driver = cast(shared) eventDriver;
    __traits(getMember, conn, "m_socket") = sock;
    __traits(getMember, conn, "m_context") = ctx;
    serveClient(conn);
}
}
else
    private void listenUnixSocket(string path, uint perm) @trusted nothrow
    {
        import core.stdc.stdio : fprintf, stderr;

        fprintf(stderr, "dreads: no unix sockets on this system: %.*s is not listened on\n",
                cast(int) path.length, path.ptr);
    }

/// Experiment (DREADS_BATCH_PREFETCH=0 disables): before a read chunk's
/// commands run, prefetch the keyspace slot of each one's first argument, so a
/// pipeline's DRAM misses overlap instead of stalling one by one. Read lazily
/// (server.d sits in a module-ctor cycle).
private enum size_t BATCH_PREFETCH_MIN = 1024;
private enum size_t PF_MAX = 64; // commands walked per chunk
private enum size_t PF_AHEAD = 8; // stage-2 distance: value bytes this many commands ahead
// TLS: the walk's per-command key hash, read by stage 2. Another fiber's walk
// may overwrite it while a command yields; stage 2 only prefetches, so a stale
// entry costs a useless prefetch, never a wrong result.
private ulong[PF_MAX] tPfHash;
private __gshared byte gBatchPrefetchState; // 0 unknown, 1 on, 2 off

private @property bool gBatchPrefetch() @trusted nothrow @nogc
{
    if (gBatchPrefetchState == 0)
    {
        import core.stdc.stdlib : getenv;

        auto v = getenv("DREADS_BATCH_PREFETCH");
        gBatchPrefetchState = (v !is null && v[0] == '0') ? 2 : 1;
    }
    return gBatchPrefetchState == 1;
}

/// A minimal RESP multibulk walk over `b` (the chunk AFTER the command being
/// run): for each complete command, the slot of argument 1 (the first key of
/// nearly every keyed command) is prefetched and its hash kept for stage 2.
/// Stops at the first incomplete or non-multibulk command; a non-key argument
/// only costs a useless prefetch. Raw pointers: this runs per queued command,
/// so no bounds checks (every read is guarded by `p < e` / `p + l + 2 <= e`).
@hotText
private size_t prefetchChunkKeys(scope const(ubyte)[] b, ref Keyspace ks) @system nothrow @nogc
{
    const(ubyte)* p = b.ptr;
    const(ubyte)* e = b.ptr + b.length;
    size_t n = 0;
    while (n < PF_MAX)
    {
        // "*<argc>\r\n" with a one-digit argc (anything else ends the walk:
        // the prefetch is optional, a missed one only costs its overlap)
        if (e - p < 4 || p[0] != '*' || p[2] != '\r')
            return n;
        immutable argc = cast(uint)(p[1] - '0');
        if (argc > 9)
            return n;
        p += 4;
        const(ubyte)* key = null;
        size_t klen = 0;
        foreach (a; 0 .. argc)
        {
            // "$<len>\r\n": a one-digit length inline, longer ones in a loop
            if (e - p < 4 || p[0] != '$')
                return n;
            size_t l = cast(uint)(p[1] - '0');
            if (l > 9)
                return n;
            if (p[2] == '\r')
                p += 4;
            else
            {
                const(ubyte)* q = p + 2;
                while (q < e && cast(uint)(*q - '0') <= 9)
                    l = l * 10 + (*q++ - '0');
                p = q + 2;
            }
            if (p > e || l + 2 > cast(size_t)(e - p))
                return n;
            if (a == 1)
            {
                key = p;
                klen = l;
            }
            p += l + 2;
        }
        ulong h = 0;
        if (klen)
        {
            h = ks.d.hashOf((cast(const(char)*) key)[0 .. klen]);
            ks.d.prefetchHashed(h);
        }
        tPfHash[n++] = h;
    }
    return n;
}

/// The hop-side twin of prefetchChunkKeys: walk the sections of a coalesced
/// hop message (see appendHopCmd) and prefetch, on THIS shard's keyspace, the
/// slot of each command's argument 1. Fills `hs`/`dbs` (hash 0 = no key) and
/// returns the number of sections walked. Reads are bounds-guarded; a
/// malformed section just ends the walk (decodeHopSection is the validator).
private enum size_t HOP_PREFETCH_MIN = 150; // bytes: about three GET sections

private size_t prefetchHopKeys(scope const(ubyte)[] b, ref ulong[PF_MAX] hs,
        ref ubyte[PF_MAX] dbs) @system nothrow @nogc
{
    import dreads.shard : myKeyspace;
    import dreads.obj : NUM_DBS;

    size_t pos = 0, n = 0;
    while (n < PF_MAX && b.length - pos >= 20)
    {
        immutable uint sect = *cast(const(uint)*)(b.ptr + pos);
        if (sect < 16 || b.length - pos - 4 < sect)
            break;
        const(ubyte)* sec = b.ptr + pos + 4;
        pos += 4 + sect;
        immutable uint argc = *cast(const(uint)*)(sec + 8);
        immutable uint db = *cast(const(uint)*)(sec + 12) >> 16;
        ulong h = 0;
        if (argc >= 2 && db < NUM_DBS)
        {
            immutable size_t hdr = 16 + cast(size_t) argc * 8;
            immutable uint off = *cast(const(uint)*)(sec + 24);
            immutable uint len = *cast(const(uint)*)(sec + 28);
            if (hdr <= sect && len != 0 && cast(size_t) off + len <= sect - hdr)
            {
                auto ks = myKeyspace(db);
                h = ks.d.hashOf((cast(const(char)*) sec + hdr + off)[0 .. len]);
                ks.d.prefetchHashed(h);
            }
        }
        hs[n] = h;
        dbs[n] = cast(ubyte) db;
        n++;
    }
    return n;
}

/// Wait for and read whatever has arrived (at least one byte) straight into
/// `dst` through the event driver, skipping vibe's per-connection read buffer:
/// one copy (kernel or io_uring pool → dst) instead of two, and no 4 KiB
/// staging buffer per connection competing for cache. Bytes vibe already
/// buffered (a previous waitForData(0) probe) are drained first so order
/// holds. Returns 0 on EOF, error or interruption.
private size_t readDirect(ref TCPConnection tcp, ubyte[] dst) @trusted nothrow
{
    import eventcore.core : eventDriver;
    import eventcore.driver : IOCallback, IOStatus;
    import vibe.internal.async : asyncAwait;

    try
    {
        if (tcp.peek().length)
            return tcp.read(dst, IOMode.once);
        auto sock = __traits(getMember, tcp, "m_socket");
        auto res = asyncAwait!(IOCallback,
                cb => eventDriver.sockets.read(sock, dst, IOMode.once, cb),
                cb => eventDriver.sockets.cancelRead(sock));
        return res[1] == IOStatus.ok ? res[2] : 0;
    }
    catch (Exception)
        return 0;
}

// The event loop is single-threaded, so shared state needs no locking.
// The logical databases live in `gDbs` (dreads.obj); client commands dispatch
// against the *connection's* selected db (`Conn.dbp`). `gKeys` is just an alias
// for db 0 (`gDbs[0]`), used where db 0 is genuinely the starting point (the AOF
// replay begins there and follows `SELECT` markers into the other dbs). The
// persistence (AOF live/rewrite/replay + raft snapshot), eviction, blocking, and
// keyspace-notification paths are ALL multi-db now.
private ref Keyspace gKeys() @property @nogc nothrow @trusted
{
    return gDbs[0];
}

// THREAD-LOCAL (share-nothing rule): a subscriber's sink writes into its Conn's
// buffers, which only that conn's thread may touch — a __gshared registry would
// make every cross-shard PUBLISH a cross-thread buffer write (UB) on top of the
// unsynchronized table itself. v1 semantics: pub/sub is SHARD-LOCAL — subscriber
// and publisher must land on the same shard thread (SHARDING.md gap; the 2b fix
// is PUBLISH fan-out through the SPSC hop, delivering same-thread on each shard).
// Unsharded (shards=1) every conn lives on the main thread — identical to before.
private PubSub gPubSub;
private PubSub gShardPubSub; // single node: shard = plain, own namespace
// AOF-per-shard (phase 2.6): one file per shard, owned and appended by that
// shard's thread ONLY (share-nothing — a hopped write logs on its OWNER's file,
// which is also what makes per-key ordering correct by construction: a key has
// exactly one owner). Shard 0 keeps the plain configured filename, shards 1..
// N-1 use `<name>.<i>`; a `<name>.shards` sidecar records the layout so a boot
// under a DIFFERENT shard count re-routes every command through the live
// router (aofLoadSharded) and compacts fresh per-shard files.
private __gshared Aof[] gAofs;
private __gshared Aof gAofFallback; // pre-boot / unit tests: a disabled sink
private __gshared const(char)[] gAofPath;

// GRACEFUL SHUTDOWN. On SIGTERM we keep the fire-and-forget promise: deny new
// requests, drain every shard's inbound ring (apply confirmed-but-not-yet-applied
// publishes), flush every AOF, THEN exit. gShutdownPhase: 0 = running, 1 = shutting
// down. SIGTERM freezes every event loop, so gracefulDrain() drains the rings from
// the main thread (impersonating each shard) — see shutdownDrainShard.
import core.atomic : atomicLoad, atomicStore, MemoryOrder;

public shared int gShutdownPhase = 0;

/// True once SIGTERM started the graceful drain: serve fibers that still run must
/// refuse new work so no fresh ring entry outlives the drain.
public bool shuttingDown() @trusted nothrow @nogc
{
    return atomicLoad!(MemoryOrder.acq)(gShutdownPhase) != 0;
}

/// What the skins have among the databases of RESP goes to their own, where no RESP client gets: the queues
/// of AMQP and the partitions of Kafka that v0.9.0 kept in database 0, and all of a skin that an option had
/// put there. For the databases `dbs` of the shard this thread now stands for. Returns how many keys went.
private uint freeSkins(Keyspace[] dbs) nothrow @trusted
{
    import dreads.obj : ObjType, RObj;
    import std.algorithm : startsWith;

    static immutable string[4] prefix = ["amq.", "mqtt.", "kafka.", "sqs."];
    if (gConfig.skinsInReach)
        return 0;
    uint went, stayed;
    foreach (uint k; 0 .. 4)
    {
        immutable was = gConfig.skinWas[k];
        // unasked only what is a broker's beyond doubt, and that broker is on
        immutable old = was < 0 && (k == 0 ? gConfig.amqpPort != 0 : k == 2 ? gConfig.kafkaPort != 0 : false);
        if (was < 0 && !old)
            continue;
        auto from = &dbs[was < 0 ? 0 : was], to = &dbs[RESP_DBS + k];
        ByteBuffer names; // each behind its length
        foreach (name, ref v; *from)
        {
            bool its = name.startsWith(prefix[k]);
            if (its && old)
            {
                bool ok;
                its = v.type == ObjType.list && (k == 0 ? name.startsWith("amq.q.") && v.list.at(0, ok).startsWith("\x01AMQ")
                        : name.startsWith("kafka.t."));
            }
            if (its)
            {
                immutable uint len = cast(uint) name.length;
                names.append((cast(const(ubyte)*)&len)[0 .. 4]);
                names.append(name);
            }
        }
        for (size_t at = 0; at < names.length;)
        {
            immutable len = *cast(const(uint)*)(names.data.ptr + at); // (x86-64 and arm64 read it anywhere)
            auto name = cast(const(char)[]) names.data[at + 4 .. at + 4 + len];
            at += 4 + len;
            auto src = from.lookup(name);
            if (src is null)
                continue;
            auto there = to.lookup(name);
            if (there !is null)
            {
                // messages came to the queue of the same name since: they are behind the older ones
                if (k != 0 || src.type != ObjType.list || there.type != ObjType.list || !name.startsWith("amq.q."))
                {
                    stayed++;
                    continue;
                }
                foreach (m; there.list)
                    src.list.pushBack(m);
                cast(void) to.del(name);
            }
            immutable ttl = src.expireAtMs;
            from.disarmExpire(name, ttl);
            RObj obj;
            from.d.steal(name, obj);
            to.d.set(name, obj);
            to.armExpire(name, ttl);
            went++;
        }
    }
    if (went)
        printf("dreads: %u key(s) of AMQP, MQTT, Kafka or SQS left the databases of RESP for their own\n", went);
    if (stayed)
        printf("dreads: %u key(s) of MQTT, Kafka or SQS stay among those of RESP: they have others of that name\n", stayed);
    return went;
}

/// Before the answers to a batch of a connection's commands go out: what they wrote is with the system. With
/// appendfsync always on the disk, and there the connections whose commands have come too get to run them
/// first: one sync is for all of them.
pragma(inline, true)
private void logBeforeReply() nothrow
{
    import dreads.aof : AofSync, gAofSync;

    if (expect(gAofSync == AofSync.always, false) && syncedByOther())
        return;
    myAof().flush();
}

pragma(inline, false)
private bool syncedByOther() nothrow
{
    auto a = &myAof();
    if (!a.hasPending)
        return true;
    immutable before = a.syncs;
    try
        yield();
    catch (Exception)
    {
    }
    return a.syncs != before;
}

// Boot-time AOF setup (phase 2.6): discover the per-shard files, replay them
// into the per-shard keyspaces, open the writers, and — when the shard count
// CHANGED since the files were written (the `<path>.shards` sidecar) — re-route
// every command through the live router and compact fresh per-shard files.
//
// ALLOCATOR CONTRACT: runs on the main thread BEFORE any shard thread exists.
// Each replay pass sets gAllocShard to the target shard so every stored value
// comes from the allocator its future owner thread will free into (a foreign
// block is the cross-allocator SIGSEGV class). Scratch lives inside each
// aofLoadSharded call, under the same slot.
private bool setupAof(const(char)[] path) nothrow
{
    import dreads.alloc : gAllocShard, setAllocShard;
    import dreads.aof : aofLayout, aofLoadSharded, aofRewrite, aofSetLayout, aofSwitch,
        gAofDamaged, gAofStrayGlobals;
    import dreads.shard : gShardCount, gShardKs, tShard;

    import core.stdc.stdio : remove;

    immutable uint n = gShardCount > 1 ? gShardCount : 1;
    Keyspace[] slice(uint i) @trusted nothrow
    {
        return sharded() ? gShardKs[i * NUM_DBS .. (i + 1) * NUM_DBS] : gDbs[];
    }
    // the layout the existing files were written under (absent sidecar = 1)
    uint storedN;
    char[16] tag;
    if (!aofLayout(path, storedN, tag))
        return false;
    immutable bool relayout = storedN != n;
    gAofStrayGlobals = false;
    // Search indexes are derived state: during the replay FT.CREATE registers
    // the definition only, and every index is rebuilt once the data is in.
    import dreads.ftindex : gFtLoading, ftAfterLoad;
    import dreads.notify : syncNotifyGate;

    gFtLoading = true;
    syncNotifyGate();
    scope (exit)
    {
        gFtLoading = false;
        syncNotifyGate();
    }
    auto damaged = new bool[](n); // files to rewrite before they are appended to
    char[520] nb = void;
    long total = 0;
    if (relayout)
        foreach (uint j; 0 .. storedN)
            if (!aofCanonical(aofFileFor(path, j, nb[])))
            {
                printf("dreads: AOF re-shard: cannot rewrite the old file %u\n", j);
                return false;
            }
    foreach (uint i; 0 .. n)
    {
        // IMPERSONATE shard i for this pass (the gracefulDrain pattern): its
        // values belong to shard i's allocator, AND shard-relative commands
        // replayed here must act on shard i. FLUSHALL clears siblingDb(), i.e.
        // the tShard's dbs — with tShard left at 0, replaying shard i's FLUSHALL
        // wiped the keys shard 0 had already loaded (data loss on restart).
        setAllocShard(i);
        tShard = i;
        scope (exit)
        {
            setAllocShard(0);
            tShard = 0;
        }
        if (!relayout)
        {
            // layout matches: file i holds exactly shard i's commands
            gAofDamaged = false;
            immutable r = aofLoadSharded(aofFileFor(path, i, nb[]), slice(i), i, n, true);
            damaged[i] = gAofDamaged;
            if (r < 0)
            {
                printf("dreads: cannot read AOF (shard %u)\n", i);
                return false;
            }
            total += r;
        }
        else
        {
            // shard count changed: every old file (its canonical form) may hold
            // keys now owned by ANY shard — route every command through the
            // live router.
            foreach (uint fsrc; 0 .. storedN)
            {
                immutable r = aofLoadSharded(aofShardFile(path, fsrc, nb[], ".canon"), slice(i),
                        i, n, false);
                if (r < 0)
                {
                    printf("dreads: cannot read AOF (%u)\n", fsrc);
                    return false;
                }
                total += r;
            }
        }
    }
    gFtLoading = false;
    syncNotifyGate();
    bool freed;
    foreach (uint i; 0 .. n)
    {
        setAllocShard(i);
        tShard = i;
        scope (exit)
        {
            setAllocShard(0);
            tShard = 0;
        }
        freed |= freeSkins(slice(i)) > 0;
        ftAfterLoad();
    }
    printf("dreads: AOF replayed %lld commands across %u shard(s)%s\n", total, n,
            relayout ? " (re-sharded)".ptr : "".ptr);
    gAofPath = path;
    // (stray users: gather them in shard 0's file, once, with the same switch; and what has changed its
    // database has to be there in the files before anything is logged behind it)
    immutable bool rewriteAll = relayout || gAofStrayGlobals || freed;
    if (rewriteAll)
    {
        // each shard's own keys, in files beside the old ones; then all at once
        foreach (uint i; 0 .. n)
        {
            setAllocShard(i);
            tShard = i; // the rewrite re-emits THIS shard's Search definitions
            scope (exit)
            {
                setAllocShard(0);
                tShard = 0;
            }
            Aof tmp;
            immutable ok = aofRewrite(tmp, aofShardFile(path, i, nb[], ".new"), slice(i), i == 0);
            tmp.close();
            if (!ok)
            {
                printf("dreads: AOF re-shard rewrite failed (shard %u)\n", i);
                return false;
            }
        }
        if (!aofSwitch(path, n, storedN))
        {
            printf("dreads: AOF re-shard: cannot switch to the new files\n");
            return false;
        }
        if (relayout)
            foreach (uint j; 0 .. storedN)
                cast(void) remove(aofShardFile(path, j, nb[], ".canon").ptr);
    }
    else if (tag[0] != 0) // another policy's mark on the same layout
    {
        import core.stdc.stdio : snprintf;

        char[16] t = void;
        if (!aofSetLayout(path, t[0 .. snprintf(t.ptr, t.length, "%u", n)]))
            return false;
    }
    foreach (uint i; 0 .. n)
        if (!gAofs[i].open(aofFileFor(path, i, nb[])))
        {
            printf("dreads: cannot open AOF for append (shard %u)\n", i);
            return false;
        }
    foreach (uint i; 0 .. n)
    {
        if (rewriteAll || !damaged[i])
            continue;
        setAllocShard(i);
        tShard = i;
        scope (exit)
        {
            setAllocShard(0);
            tShard = 0;
        }
        if (!aofRewrite(gAofs[i], aofFileFor(path, i, nb[]), slice(i), i == 0))
        {
            printf("dreads: AOF rewrite failed (shard %u)\n", i);
            return false;
        }
    }
    foreach (uint i; 0 .. n)
    {
        setAllocShard(i);
        tShard = i;
        dropOverdue(slice(i), gAofs[i]);
    }
    setAllocShard(0);
    tShard = 0;
    startAofSyncer();
    return true;
}

// Boot under the threads policy: ONE file for the whole keyspace, in the exact
// form a single-shard server writes (its sidecar says 1), so the same data opens
// with any policy. "1 threads" marks a file whose every command names keys of one
// slot: it is replayed in one pass, each command on its partition. Any other
// layout is brought to that form first.
private bool setupAofThreads(const(char)[] path) nothrow
{
    import dreads.aof : aofLayout, aofLoadSharded, aofRewrite, aofSetLayout, aofSwitch,
        AOF_ALL_OWNERS, gAofDamaged;
    import dreads.alloc : gDataSlot;
    import dreads.shard : gShardKs, tShard;

    uint storedN;
    char[16] tag;
    char[540] nb = void;
    if (!aofLayout(path, storedN, tag))
        return false;
    immutable pure1 = storedN == 1 && tag[0 .. 8] == "threads\0";
    long total = 0;
    gAofDamaged = false;
    import dreads.ftindex : ftAfterLoad, gFtLoading;
    import dreads.notify : syncNotifyGate;

    gFtLoading = true; // (the indexes are built once the keys are here)
    syncNotifyGate();
    scope (exit)
    {
        gFtLoading = false;
        syncNotifyGate();
    }
    foreach (uint i; 0 .. storedN)
    {
        if (!pure1 && !aofCanonical(aofFileFor(path, i, nb[])))
        {
            printf("dreads: cannot rewrite the old AOF (file %u)\n", i);
            return false;
        }
        immutable r = aofLoadSharded(aofShardFile(path, i, nb[], pure1 ? "" : ".canon"), gShardKs, AOF_ALL_OWNERS, T_PARTS);
        if (r < 0)
        {
            printf("dreads: cannot read AOF (file %u)\n", i);
            return false;
        }
        total += r;
    }
    printf("dreads: AOF replayed %lld commands across %u partitions%s\n", total, T_PARTS,
            pure1 ? "".ptr : " (converted)".ptr);
    gFtLoading = false;
    syncNotifyGate();
    bool freed;
    foreach (uint p; 0 .. T_PARTS)
    {
        tShard = p;
        gDataSlot = p;
        freed |= freeSkins(gShardKs[p * NUM_DBS .. (p + 1) * NUM_DBS]) > 0;
        ftAfterLoad();
    }
    tShard = 0;
    gDataSlot = 0;
    gAofPath = path;
    if (!pure1)
    {
        import core.stdc.stdio : remove;

        Aof tmp;
        immutable ok = aofRewrite(tmp, aofShardFile(path, 0, nb[], ".new"), gShardKs);
        tmp.close();
        if (!ok || !aofSwitch(path, 1, storedN) || !aofSetLayout(path, "1 threads"))
        {
            printf("dreads: AOF rewrite failed\n");
            return false;
        }
        foreach (uint i; 0 .. storedN)
            cast(void) remove(aofShardFile(path, i, nb[], ".canon").ptr);
    }
    if (!gAofLog.open(path))
    {
        printf("dreads: cannot open AOF for append\n");
        return false;
    }
    if ((gAofDamaged || freed) && pure1 && !aofRewrite(gAofLog, path, gShardKs))
    {
        printf("dreads: AOF rewrite failed\n");
        return false;
    }
    foreach (ref st; gScriptStages)
        st.a.openStage();
    foreach (ref st; gAofStages)
        st.a.openStage();
    foreach (uint p; 0 .. T_PARTS) // (by the stages: the log's own buffer grows in one allocator only, see take)
    {
        tShard = p;
        gDataSlot = p;
        dropOverdue(gShardKs[p * NUM_DBS .. (p + 1) * NUM_DBS], gAofStages[p].a);
        gAofLog.take(gAofStages[p].a);
    }
    tShard = 0;
    gDataSlot = 0;
    gAofLog.flush();
    gAofGroup = true;
    startAofSyncer();
    return true;
}

// "everysec": the fsync has a thread of its own. On a disk that cannot keep up
// one call takes many seconds, and no client's thread may be the one waiting. A
// low-level thread, because the GC stops and waits for every thread it knows. It
// touches no ByteBuffer, so it needs no allocator slot.
private void startAofSyncer() nothrow
{
    import core.thread : createLowLevelThread;

    static __gshared bool started; // (CONFIG SET turns the log on more than once)
    if (started)
        return;
    started = true;

    cast(void) createLowLevelThread(() nothrow { aofSyncLoop(); }, 64 * 1024);
}

/// CONFIG SET appendonly has just changed gConfig.appendonly: the logs of all shards go on or off. Behind an
/// answer of OK stands a log that takes every write from now on; all that was there before is in it once the
/// rewrite it starts is over. What an earlier log had is kept beside as <file>.before: the keys of this
/// process take its place. On failure all is as before, and `o` has the error instead of what follows `at`.
private void switchAof(ref Conn c, size_t at, ref ByteBuffer o) nothrow
{
    import dreads.aof : aofLayout, aofSetLayout, aofShardFile;
    import dreads.shard : gShardCount;

    if (gConfig.raftNodeId != 0)
        return; // (raft has its own log, always on)
    immutable on = gConfig.appendonly;
    bool ask(bool on) nothrow
    {
        if (gThreadsPolicy)
            return aofSwitchThreads(on);
        if (!sharded())
            return aofSwitchHere(on);
        // to every shard; no client can send this one, CONFIG has no such subcommand
        ByteBuffer raw, got;
        repArrayHeader(raw, 2);
        repBulk(raw, "CONFIG");
        repBulk(raw, on ? "AOF-ON" : "AOF-OFF");
        auto text = cast(const(char)[]) raw.data;
        RVal[2] a;
        a[0].type = a[1].type = RType.BulkString;
        a[0].str = text[8 .. 14];
        a[1].str = text[$ - 2 - (on ? 6 : 7) .. $ - 2];
        RVal cmd;
        cmd.type = RType.Array;
        cmd.arr = a[];
        broadcastCommand(c, cmdIx!"config", 0, cmd, raw.data, BroadcastKind.gateOk, got);
        return got.length && got.data[0] == '+';
    }

    string why;
    if (on && aofRewriting())
        why = "a rewrite of the append only file is still in progress"; // (of the log that was just turned off)
    else if (on)
    {
        import core.stdc.errno : ENOENT, errno;
        import core.stdc.stdio : rename, snprintf;

        if (gAofPath is null)
            gAofPath = gConfig.appendfilename;
        immutable uint n = gShardCount > 1 && !gThreadsPolicy ? gShardCount : 1;
        uint before;
        char[16] t = void;
        char[540] from = void, to = void;
        if (!aofLayout(gAofPath, before, t))
            why = "the files of the last append only file are not in order";
        else
            foreach (uint i; 0 .. before > n ? before : n)
            {
                cast(void) aofShardFile(gAofPath, i, from[]);
                cast(void) aofShardFile(gAofPath, i, to[], ".before");
                if (rename(from.ptr, to.ptr) != 0 && errno != ENOENT)
                    why = "cannot put the last append only file aside";
            }
        if (why is null && !aofSetLayout(gAofPath, t[0 .. snprintf(t.ptr, t.length, gThreadsPolicy ? "%u threads" : "%u", n)]))
            why = "cannot write beside the append only file";
        if (why is null && !ask(true))
        {
            cast(void) ask(false);
            why = "cannot open or rewrite the append only file";
        }
        if (why is null)
            startAofSyncer();
    }
    else if (!ask(false))
        why = "cannot close the append only file";
    if (why is null)
        return;
    gConfig.appendonly = !on;
    o.truncate(at);
    o.append("-ERR CONFIG SET failed (possibly related to argument 'appendonly') - ");
    o.append(why);
    o.append("\r\n");
}

/// The part of this shard. Nothing runs between the opening and the picture that the rewrite takes.
private bool aofSwitchHere(bool on) nothrow
{
    import dreads.shard : tShard;

    if (!on)
    {
        myAof().close();
        return true;
    }
    char[520] nb = void;
    if (myAof().enabled)
        return true;
    if (!myAof().open(aofFileFor(gAofPath, tShard, nb[])))
        return false;
    if (startRewrite())
        return true;
    myAof().close();
    return false;
}

/// The same with threads, whose log is one. All partitions are held while gAofGroup changes, so a command has its
/// record or is in the picture; who needs several looks at it again once it has them (partOuterLock).
private bool aofSwitchThreads(bool on) nothrow
{
    if (on == gAofGroup)
        return true;
    if (!on)
    {
        aofExclusive(() nothrow {
            gAofLog.flush();
            gAofLog.close();
            gAofGroup = false;
        });
        return true;
    }
    if (!gAofLog.open(gAofPath))
        return false;
    foreach (ref st; gScriptStages)
        st.a.openStage();
    foreach (ref st; gAofStages)
        st.a.openStage();
    if (startRewrite(true))
        return true;
    gAofLog.close();
    return false;
}

private void aofSyncPolicy() nothrow
{
    import dreads.aof : AofSync, gAofSync;

    gAofSync = gConfig.appendfsync == "always" ? AofSync.always
        : gConfig.appendfsync == "no" ? AofSync.no : AofSync.everysec;
}

// BGREWRITEAOF of the log of this shard: returns once a child process has the picture;
// a fiber then waits for the new file, to put it in the old one's place.
private bool startRewrite(bool begins = false) nothrow
{
    import dreads.shard : gShardKs, tShard;

    bool ok;
    char[520] nb = void;
    if (gThreadsPolicy) // (the one log, with everybody out)
        aofExclusive(() nothrow {
            if (begins)
                gAofGroup = true; // (before the picture: a change to the users is in it or finds the log on)
            ok = gAofGroup && gAofLog.rewriteStart(gAofPath, gShardKs, true);
            if (begins && !ok)
                gAofGroup = false;
        });
    else
        ok = myAof().rewriteStart(aofFileFor(gAofPath, tShard, nb[]), myDbSlice(), tShard == 0);
    if (ok && rewriteLog().rewriting)
        runTask(() nothrow {
            import core.time : msecs;
            import vibe.core.core : sleep;

            while (!rewriteLog().rewriteDone)
                try
                    sleep(5.msecs);
                catch (Exception)
                {
                }
            char[520] b = void;
            if (gThreadsPolicy)
                aofExclusive(() nothrow { cast(void) gAofLog.rewriteFinish(gAofPath); });
            else
                cast(void) myAof().rewriteFinish(aofFileFor(gAofPath, tShard, b[]));
        });
    return ok;
}

private ref Aof rewriteLog() nothrow @nogc @trusted
{
    return gThreadsPolicy ? gAofLog : myAof();
}

private bool aofOn() nothrow @nogc @trusted
{
    return gAofGroup || myAof().enabled;
}

/// Once a second: a log that has grown enough is rewritten (auto-aof-rewrite-*), one at a time. Without it the
/// disk fills up, however little the data is.
private void autoRewriteTick() nothrow @trusted
{
    static long next, wait = 60; // after one that failed
    immutable percent = gConfig.autoAofRewritePercentage;
    if (percent == 0 || tDeferHops || !rewriteLog().enabled || aofRewriting()) // (a script half done: later)
        return;
    immutable long size = rewriteLog().fileSize;
    if (rewriteLog().baseSize < 0)
    {
        // It was there when we started: what it would have without what was overwritten is not known. Not
        // more than itself, nor much more than the data in memory; if that is too little, one rewrite tells.
        immutable long data = keyspaceSize();
        rewriteLog().baseSize = size < data ? size : data;
    }
    immutable long base = rewriteLog().baseSize > 0 ? rewriteLog().baseSize : 1;
    if (size < gConfig.autoAofRewriteMinSize / (gAofGroup ? 1 : gAofs.length) || (size - base) / (base / 100.0) < percent)
        return;
    immutable now = nowMs() / 1000;
    if (rewriteLog().lastRewriteOk)
        wait = 60;
    else if (now < next)
        return;
    next = now + wait;
    wait = wait < 1800 ? wait * 2 : 3600;
    printf("dreads: the append only file has %lld MB and had %lld: rewriting it\n", size >> 20, base >> 20);
    if (!startRewrite())
        printf("dreads: AOF rewrite failed\n");
}

/// Bytes of the data whose log this thread keeps.
private ulong keyspaceSize() nothrow @nogc @trusted
{
    import dreads.mem : usedMemory;

    if (!gAofGroup)
        return usedMemory();
    import dreads.alloc : keyspaceBytesUsedBy;

    ulong all;
    foreach (uint p; 0 .. T_PARTS)
        all += keyspaceBytesUsedBy(p);
    return all;
}

private bool aofRewriting() nothrow @nogc @trusted
{
    if (gThreadsPolicy)
        return gAofLog.rewriting;
    foreach (ref a; gAofs)
        if (a.rewriting)
            return true;
    return false;
}

/// INFO persistence.
public void aofInfo(out bool enabled, out bool rewriting, out bool lastOk, out long size, out long base) nothrow @nogc @trusted
{
    size = rewriteLog().fileSize;
    base = rewriteLog().baseSize < 0 ? 0 : rewriteLog().baseSize;
    enabled = gAofGroup || (gAofs.length && gAofs[0].enabled);
    rewriting = aofRewriting();
    lastOk = !gThreadsPolicy || gAofLog.lastRewriteOk || rewriting;
    foreach (ref a; gAofs)
        if (!a.lastRewriteOk && !a.rewriting)
            lastOk = false;
}

private void aofSyncLoop() nothrow @trusted
{
    import dreads.aof : AofSync, gAofSync;
    import core.thread : Thread;
    import core.time : seconds;

    for (;;)
    {
        Thread.sleep(1.seconds);
        if (gAofSync == AofSync.no)
            continue;
        foreach (ref a; gAofs)
            a.syncAside();
        gAofLog.syncAside(); // (threads policy)
    }
}

// A log's history only makes sense to the instance that wrote it: an MSET or a
// SINTERSTORE names keys that belong to different shards under the new count, a
// FLUSHALL covers the keys of its own file. Before a re-shard each old file is
// therefore replayed whole, by a server that is a single instance for the time it
// takes, and what rebuilds it — one key per command, so that they can be routed —
// goes to <file>.canon. The file itself is left alone until the switch. Users and
// scripts stay in this process: the new shard 0's file gets them from here.
private bool aofCanonical(scope const(char)[] file) nothrow @trusted
{
    import core.stdc.stdio : fclose, fopen;

    import dreads.aof : aofLoadSharded, aofRewrite;
    import dreads.shard : gShardCount;

    char[520] zb = void;
    if (file.length >= zb.length)
        return false;
    zb[0 .. file.length] = file;
    zb[file.length] = 0;
    auto f = fopen(zb.ptr, "rb");
    if (f is null)
        return true; // nothing there, and no .canon: an empty replay
    fclose(f);
    immutable count = gShardCount;
    gShardCount = 1;
    scope (exit)
    {
        foreach (ref ks; gDbs)
            ks.clear();
        gShardCount = count;
    }
    if (aofLoadSharded(file, gDbs[], 0, 1) < 0)
        return false;
    Aof tmp;
    scope (exit)
        tmp.close();
    cast(void) aofShardFile(file, 0, zb[], ".canon");
    return aofRewrite(tmp, zb[0 .. file.length + 6], gDbs[], false);
}

// THIS thread's AOF (its shard's own file; slot 0 when unsharded). The slot
// is resolved ONCE per thread and cached in TLS — this sits on the per-write
// tail, where the array indexing measured +14 instr/op.
private Aof* tAof;

private ref Aof myAof() @nogc nothrow @trusted
{
    import dreads.shard : tShard;

    auto a = tAof;
    if (a is null)
    {
        auto arr = gAofs;
        a = arr.length ? &arr[tShard < arr.length ? tShard : 0] : &gAofFallback;
        tAof = a;
    }
    return *a;
}

// The per-shard AOF filename: shard 0 = the configured path (shards=1 compat).
private const(char)[] aofFileFor(return scope const(char)[] base, uint i, return scope char[] buf) @nogc nothrow
{
    return i == 0 ? base : aofShardFile(base, i, buf);
}
// THREAD-LOCAL (share-nothing rule): WATCH is v1 same-shard, and every write to a
// key executes on its owner's thread (local or hopped) — so the epoch a WATCHer
// compares moves on exactly the thread whose keyspace it watches. As __gshared,
// N threads' unsynchronized `++` lost increments (a lost bump = a missed WATCH
// invalidation = EXEC on stale data).
public ulong gWriteEpoch; // bumped on every effective write (WATCH + INFO changes)

// --- WATCH ---------------------------------------------------------------------
// Each thread counts the changes to ITS keys, in buckets by key hash. WATCH asks
// the key's owner for the count, EXEC brings it back, and the owner compares: a
// message each way, no shared memory. A change to another key of the same bucket
// aborts an EXEC for nothing (1 in WATCH_BUCKETS), never the reverse.
// Counting costs a hash per write, so it runs only while somebody watches: after
// some seconds without, a write pays one flag test. A watch older than that sees
// the gap (tWatchAll moves when counting resumes after a write).
private enum WATCH_BUCKETS = 4096;
private enum WATCH_IDLE_TICKS = 5; // seconds
private bool tWatchOn;
private bool tWatchMissed; // a key ran out while nobody counted
private ubyte tWatchIdle;
private ulong tWatchAll; // changes to every key, or to nobody knows which
private ulong tWatchFlush; // the times a whole database went or changed places
private ulong tWatchOffEpoch; // gWriteEpoch when the counting stopped
private ulong* tWatchCount; // [WATCH_BUCKETS], allocated by the first WATCH

/// A write changed something: `cmd` says which keys. Counts it for WATCH and wakes
/// who waits for any activity; one test when there is neither.
pragma(inline, true)
/// Whether the command just run (gWriteNoOp and propagationOverride are its own) wrote.
/// GETEX is not in the write table, but leaves its effect in the override when it does.
private bool didWrite(int op, scope const(ubyte)[] reply) nothrow
{
    return !gWriteNoOp && reply.length && reply[0] != '-'
        && (cmdWriteByIdx(op) || !propagationOverride.empty);
}

private void noteWrite(const ref RVal cmd) nothrow
{
    gWriteEpoch++;
    if (expect(tKeyWaiters != 0, false))
        noteWriteSlow(cmd);
}

/// The same inside a script or a transaction: who waits is woken at its end.
private void noteWriteInside(const ref RVal cmd) nothrow
{
    gWriteEpoch++;
    if (tWatchOn)
        watchTouchCmd(cmd.arr);
    if (tTrackOn)
        trackTouchCmd(cmd.arr);
}

pragma(inline, false)
private void noteWriteSlow(const ref RVal cmd) nothrow
{
    if (tWatchOn)
        watchTouchCmd(cmd.arr);
    if (tTrackOn)
        trackTouchCmd(cmd.arr);
    wakeKeyActivity();
}

private void noteWriteKey(scope const(char)[] key) @nogc nothrow
{
    gWriteEpoch++;
    if (tWatchOn)
        watchTouch(key);
    if (tTrackOn)
        trackInvalidateKey(key);
}

private void noteWriteAll() @nogc nothrow
{
    gWriteEpoch++;
    tWatchAll++;
    if (tTrackOn)
        tTrackAll = tTrackPend = true;
}

private void noteExpired(scope const(char)[] key) @nogc nothrow
{
    if (gThreadsPolicy)
    {
        gWriteEpoch++; // the section's end counts it for the partition (partEnd)
        if (tTrackOn)
            trackServerChange(key);
        return;
    }
    if (tWatchOn)
        watchTouch(key);
    else
        tWatchMissed = true;
    if (tTrackOn)
        trackServerChange(key);
}

private size_t watchBucket(scope const(char)[] key) @nogc nothrow pure @safe
{
    immutable h = plainHash(key);
    return cast(size_t)((h ^ (h >> 32)) % WATCH_BUCKETS);
}

// FNV-1a: the same on every thread and in every run (off the hot path only).
private ulong plainHash(scope const(char)[] key) @nogc nothrow pure @safe
{
    ulong h = 0xcbf29ce484222325;
    foreach (ch; key)
        h = (h ^ ch) * 0x100000001b3;
    return h;
}

private void watchTouch(scope const(char)[] key) @nogc nothrow @trusted
{
    tWatchCount[watchBucket(key)]++;
}

pragma(inline, false)
private void watchTouchCmd(scope const(RVal)[] arr) nothrow @trusted
{
    keysWritten!(watchTouch, () {
        auto op = arr.length ? arr[0].str : null;
        if (eqICDebug(op, "FLUSHALL") || eqICDebug(op, "FLUSHDB") || eqICDebug(op, "SWAPDB"))
            tWatchFlush++;
        else
            tWatchAll++;
    })(arr);
}

/// Call `key` for each key the command may have changed, or `all` (FLUSHALL...).
private void keysWritten(alias key, alias all)(scope const(RVal)[] arr) nothrow @trusted
{
    import dreads.acl : forEachCommandKey;

    char[32] lc = void;
    if (arr.length == 0 || arr[0].str.length > lc.length)
        return all();
    foreach (i, ch; arr[0].str)
        lc[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    auto lname = cast(const(char)[]) lc[0 .. arr[0].str.length];
    size_t written, seen;
    forEachCommandKey!((scope const(char)[] k, bool, bool nw) @nogc nothrow @trusted {
        seen++;
        if (nw)
        {
            key(k);
            written++;
        }
        return true;
    })(lname, arr);
    if (written)
        return;
    if (seen == 0)
        all(); // FLUSHALL, SWAPDB...
    else // a group read moves the group: its keys count as read in the table
        forEachCommandKey!((scope const(char)[] k, bool, bool) @nogc nothrow @trusted {
            key(k);
            return true;
        })(lname, arr);
}

/// The count for a key of this thread. Looking it up first settles an expiry.
private ulong watchVersion(ushort db, scope const(char)[] key) nothrow @trusted
{
    import core.stdc.stdlib : calloc;

    if (tWatchCount is null)
    {
        tWatchCount = cast(ulong*) calloc(WATCH_BUCKETS, ulong.sizeof);
        assert(tWatchCount !is null, "out of memory");
    }
    if (!tWatchOn)
    {
        if (tWatchMissed || gWriteEpoch != tWatchOffEpoch)
            tWatchAll++;
        tWatchMissed = false;
        tWatchOn = true;
        tKeyWaiters |= WATCH_BIT;
    }
    tWatchIdle = 0;
    refreshDetClock();
    gNotifyDb = db;
    immutable there = (sharded() ? myKeyspace2(db) : &gDbs[db]).lookup(key) !is null;
    // a flush is no change for a key that was not there; that it is there now, by SWAPDB, is one
    return (tWatchAll + tWatchCount[watchBucket(key)] + (there ? tWatchFlush : 0)) << 1 | there;
}

/// Once a second on every thread.
private void watchTick() @nogc nothrow
{
    if (tWatchOn && ++tWatchIdle > WATCH_IDLE_TICKS)
    {
        tWatchOn = false;
        tKeyWaiters &= ~WATCH_BIT;
        tWatchOffEpoch = gWriteEpoch;
    }
}

// A watched key, as the connection keeps it and as the owner receives it:
//   [u32 owner][u32 db][u64 count][u64 place in the raft log][u32 length][key]
private enum WATCH_HEAD = 28;

private struct WatchedKey
{
    uint owner;
    ushort db;
    ulong count;
    ulong place;
    const(char)[] key;
}

/// The one place that writes a record; nextWatched is the one that reads it.
private void putWatched(ref ByteBuffer b, uint owner, ushort db, scope const(char)[] key,
        ulong count = 0, ulong place = 0) nothrow @trusted
{
    uint[2] head = [owner, db];
    ulong[2] at = [count, place];
    immutable uint n = cast(uint) key.length;
    b.append(head[]);
    b.append(at[]);
    b.append((&n)[0 .. 1]);
    b.append(key);
}

private bool nextWatched(scope const(ubyte)[] d, ref size_t pos, out WatchedKey w) @nogc nothrow @trusted
{
    if (d.length - pos < WATCH_HEAD)
        return false;
    auto p = d.ptr + pos;
    immutable n = *cast(const(uint)*)(p + 24);
    if (n > d.length - pos - WATCH_HEAD)
        return false;
    w.owner = *cast(const(uint)*) p;
    w.db = cast(ushort) *cast(const(uint)*)(p + 4);
    w.count = *cast(const(ulong)*)(p + 8);
    w.place = *cast(const(ulong)*)(p + 16);
    w.key = cast(const(char)[]) p[WATCH_HEAD .. WATCH_HEAD + n];
    pos += WATCH_HEAD + n;
    return true;
}

/// Owner side: are these keys (all of this thread) as they were?
private bool watchedIntact(scope const(ubyte)[] recs) nothrow
{
    size_t pos = 0;
    WatchedKey w;
    while (nextWatched(recs, pos, w))
        if (watchVersion(w.db, w.key) != w.count)
            return false;
    return true;
}

private void appendWatched(ref ByteBuffer b, uint owner, const(ByteBuffer)* from) nothrow @trusted
{
    size_t pos = 0, at = 0;
    WatchedKey w;
    while (nextWatched(from.data, pos, w))
    {
        if (w.owner == owner)
            b.append(from.data[at .. pos]);
        at = pos;
    }
}

private void awaitShardPending(ShardPending* p) nothrow
{
    while (!p.ready)
    {
        immutable ec = p.done.emitCount;
        if (p.ready)
            break;
        try
            p.done.wait(ec);
        catch (Exception)
        {
        }
    }
}

/// Send each owner in `owners` its keys of `recs` ([u8 verify][records]) and hand
/// its answer to `dg`.
private void askOwners(ulong owners, bool verify, const(ByteBuffer)* recs,
        scope void delegate(uint, scope const(ubyte)[]) nothrow dg) nothrow
{
    import core.bitop : bsf;
    import dreads.shard : tShard, acquireShardPending, releaseShardPending, shardEnqueue, shardWake;

    ShardPending*[64] pend;
    for (ulong m = owners; m; m &= m - 1)
    {
        immutable s = cast(uint) bsf(m);
        ByteBuffer b; // on the stack: an enqueue may yield
        immutable byLog = !verify && gReplicator !is null;
        b.appendByte(byLog ? cast(ubyte) s : verify);
        appendWatched(b, s, recs);
        pend[s] = acquireShardPending();
        immutable to = byLog ? 0 : s;
        shardEnqueue(to, b.data, cast(void*) pend[s], tShard, byLog ? ShardMsg.raftWatch : ShardMsg.watch);
        shardWake(to);
    }
    for (ulong m = owners; m; m &= m - 1)
    {
        immutable s = cast(uint) bsf(m);
        awaitShardPending(pend[s]);
        dg(s, pend[s].data);
        releaseShardPending(pend[s]);
    }
}

/// What the log's shard sends on to the owner of some keys to watch: with how far the
/// log is applied.
private void watchPlaced(ref ByteBuffer b, scope const(ubyte)[] recs) nothrow @trusted
{
    immutable ulong place = gReplicator.appliedIndex;
    b.appendByte(2);
    b.append((&place)[0 .. 1]);
    b.append(recs);
}

/// WATCH key [key ...]
private void watchKeys(ref Conn c, scope const(RVal)[] keys) nothrow @trusted
{
    import dreads.shard : tShard, shardOfSlot;
    import dreads.slots : keyToSlot;

    immutable db = cast(ushort) c.dbp.db;
    if (!sharded() && gReplicator !is null)
    {
        ulong last = 0;
        foreach (ref k; keys)
            last = larger(last, unitUnderWay(cast(uint) watchBucket(k.str)));
        if (last)
            gReplicator.awaitSettled(last);
    }
    immutable first = c.watched.length;
    ulong remote = 0;
    next: foreach (ref k; keys)
    {
        size_t pos = 0;
        WatchedKey w;
        while (nextWatched(c.watched.data, pos, w))
            if (w.db == db && w.key == k.str)
                continue next; // the first WATCH of a key is the one that counts
        immutable owner = sharded() ? cast(uint) shardOfSlot(keyToSlot(k.str)) : 0;
        // (raft: this shard's too are asked for through the log's shard)
        immutable local = !sharded() || (owner == tShard && gReplicator is null);
        immutable count = local ? watchVersion(db, k.str) : 0;
        putWatched(c.watched, owner, db, k.str, count,
                local && gReplicator !is null ? gReplicator.appliedIndex : 0);
        c.watchedCount++;
        if (!local)
            remote |= 1UL << owner;
    }
    if (remote == 0)
        return;
    ByteBuffer added;
    added.append(c.watched.data[first .. $]);
    askOwners(remote, false, &added, (uint s, scope const(ubyte)[] r) nothrow @trusted {
        size_t pos = first, at = first, i = 0;
        WatchedKey w;
        while (nextWatched(c.watched.data, pos, w))
        {
            if (w.owner == s && i + 16 <= r.length)
            {
                (cast(ulong*)(c.watched.data.ptr + at + 8))[0 .. 2] = (cast(const(ulong)*)(r.ptr + i))[0 .. 2];
                i += 16;
            }
            at = pos;
        }
    });
}

/// EXEC: are the watched keys untouched? Those of shard `later` (-1: none) are left
/// to it. This thread's come last: from there to the transaction nothing else runs.
private bool watchHolds(ref Conn c, int later) nothrow
{
    import dreads.shard : tShard;

    if (!sharded())
        return watchedIntact(c.watched.data);
    ulong remote = 0;
    size_t pos = 0;
    WatchedKey w;
    while (nextWatched(c.watched.data, pos, w))
        if (w.owner != tShard && w.owner != later)
            remote |= 1UL << w.owner;
    bool ok = true;
    if (remote)
        askOwners(remote, true, &c.watched, (uint, scope const(ubyte)[] r) nothrow {
            if (r.length != 1 || r[0] != 1)
                ok = false;
        });
    if (!ok)
        return false;
    if (tScriptHold)
        scriptHoldWait();
    ByteBuffer mine;
    appendWatched(mine, tShard, &c.watched);
    return watchedIntact(mine.data);
}

// Monotonic client-id source. `shared` + atomic increment: under thread-per-shard
// every listener thread mints ids, and a plain `++` would hand two conns the same
// id (breaking the no-ABA guarantee CLIENT KILL/UNBLOCK rely on). Connect-time
// only — never on the command path.
private shared ulong gClientIds;
// The connection whose command is executing right NOW (single-thread, set by the
// serve loop around handleCommand). A pub/sub message published to THIS connection
// (publish-to-self) must trail the running command's reply, not interleave before
// it — connSink defers such a message to pendingInval (drained after outb). Null
// between commands so an ordinary cross-client delivery goes straight to the queue.
// THREAD-LOCAL (share-nothing rule): "the conn running THIS thread's current
// command" is inherently per-thread state — as __gshared, shard threads scribbled
// each other's publish-to-self detection every command.
private Conn* gCmdConn;
// MONITOR feed: the SET of monitor conn ids (not raw Conn*), resolved to a strong
// lock via connById at feed time — so a monitor freed cross-fiber can never dangle.
// Mirrors the CLIENT TRACKING id-set registries (gBcastConns), the Phase-C model.
// THREAD-LOCAL, as tConnById: what they see comes from all threads (dreads.monitor).
private Dict!Unit gMonitors;

// blocked clients (BLPOP & co.) wake on any write and re-check their keys.
// THREAD-LOCAL: LocalManualEvent is same-thread-only BY CONTRACT — as __gshared
// under shards>1 a cross-thread emit/wait is UB. Blocking is v1 same-shard
// (SHARDING.md): each shard wakes its own blocked conns on its own writes.
private LocalManualEvent gKeyActivity;

// CLIENT PAUSE barrier: while `gPauseUntilMs` is in the future, commands that match
// the mode (ALL, or WRITE-only) are NOT executed — each connection's fiber buffers
// their raw bytes in `Conn.pausedBuf` (barriered) and REPLAYS them once the window
// lifts (timeout or CLIENT UNPAUSE). Transient connection state: never AOF-logged,
// never replicated (raft handles failover; this is for online migration windows).
// gPauseUntilMs / gPauseAll / gPauseIssuer live in dreads.obj (so INFO can read
// them without a module cycle); imported publicly here for the rest of server.d.
public import dreads.obj : gPauseUntilMs, gPauseAll, gPauseIssuer;
import dreads.hold : scriptHoldWait, setPauseUntil, tExecRunning,
    tHoldApply, tScriptHold, tSlowGate;
// THREAD-LOCAL (with the whole pause-state group below): LocalManualEvent is
// same-thread-only, and CLIENT PAUSE is v1 SHARD-LOCAL — it barriers only the
// conns of the shard the issuer landed on (SHARDING.md gap; whole-server pause
// needs a cross-shard hop broadcast, phase 2b).
private LocalManualEvent gPauseEvt; // parked fibers wake on UNPAUSE / timeout
// Replay re-entrancy guard (the CLIENT PAUSE heisenbug). replayPaused() drains a
// connection's held commands through the normal pipeline, and that path does IO
// (flushOut / myAof().flush) which yields — another connection's fiber can land a
// fresh CLIENT PAUSE mid-drain. If that pause took effect while we're still
// replaying, the remaining held commands would re-barrier against a window that
// only exists because of the yield, and the emit/park ordering can strand a fiber.
// Fix: clear the (already-lifted) window BEFORE the drain, and while `gReplaying`
// is set DEFER any incoming CLIENT PAUSE into gPausePending* — applied AFTER the
// drain finishes, so it never interleaves with the very commands it must follow.
private bool gReplaying;         // a replayPaused() drain is in progress (TLS: per-shard pause)
private bool gPausePending;      // a CLIENT PAUSE arrived mid-replay
private ulong gPausePendingEnd;  // its (already absolute) deadline
private bool gPausePendingAll;   // its ALL(true)/WRITE(false) mode
private ulong gPausePendingIssuer; // its issuer conn id (exempt)
// Backstop re-check interval for a quiet barriered fiber: CLIENT UNPAUSE wakes it
// via gPauseEvt at once, but this caps the wait so a client that resumes flooding
// after going idle is drained into pausedBuf (and trips the overflow guard) within
// this bound rather than sitting in the kernel until the window's own timeout.
private enum ulong PAUSE_POLL_MS = 100;

private extern (C) int flock(int fd, int operation) nothrow @nogc;
private __gshared int gPortLockFd = -1;

/// Until nobody listens on `port`, for at most a second. The kernel takes some milliseconds to
/// close what a killed process had in an io_uring, its listeners too: with SO_REUSEPORT some of
/// our first clients would be given to them, and cut off.
private void awaitPort(ushort port) @trusted nothrow
{
    version (linux)
    {
        import core.sys.posix.arpa.inet : htons;
        import core.sys.posix.netinet.in_ : sockaddr_in, AF_INET;
        import core.sys.posix.sys.socket : bind, setsockopt, sockaddr, socket, SOCK_STREAM, SOL_SOCKET, SO_REUSEADDR;
        import core.sys.posix.unistd : close;
        import dreads.posix : usleep;
        import core.stdc.errno : errno, EADDRINUSE;

        if (port == 0)
            return;
        foreach (_; 0 .. 1000)
        {
            immutable s = socket(AF_INET, SOCK_STREAM, 0);
            if (s < 0)
                return;
            int one = 1;
            cast(void) setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &one, one.sizeof); // (but for one that listens)
            sockaddr_in a;
            a.sin_family = AF_INET;
            a.sin_port = htons(port);
            immutable taken = bind(s, cast(sockaddr*)&a, a.sizeof) != 0 && errno == EADDRINUSE;
            close(s);
            if (!taken)
                return;
            usleep(1000);
        }
    }
}

/// Refuse to start if a LIVE dreads already holds this port. SO_REUSEPORT would
/// otherwise let a second instance silently co-bind and split client traffic —
/// a whole class of "phantom" benchmark/test bugs (a subscribe lands on one, the
/// publish on another; a stale old binary answers a command). flock is advisory
/// AND auto-released when the holder dies, so a crashed/killed instance frees it
/// instantly — which is exactly why we keep reusePort for fast restarts. Path is
/// `$XDG_RUNTIME_DIR/dreadlock-<port>.lck` (= /var/run/user/<uid>, per-user, no
/// root) by default, overridable with `--lockfile=`. Always kill servers by PORT.
private bool acquirePortLock(ushort port, scope const(char)[] lockPath) @trusted nothrow
{
    version (Posix)
    {
    import core.sys.posix.fcntl : open, O_CREAT, O_RDWR;
    import core.sys.posix.unistd : close;
    import core.stdc.stdio : snprintf;

    char[512] path = void;
    if (lockPath.length && lockPath.length < path.length)
    {
        path[0 .. lockPath.length] = lockPath;
        path[lockPath.length] = 0;
    }
    else
    {
        // per-user runtime dir (systemd's $XDG_RUNTIME_DIR = /run/user/<uid> =
        // /var/run/user/<uid>) — writable without root, tmpfs, auto-cleaned on
        // logout. Falls back to /var/run (needs root) when it isn't set.
        import core.stdc.stdlib : getenv;

        auto xdg = getenv("XDG_RUNTIME_DIR");
        if (xdg !is null && *xdg != '\0')
            snprintf(path.ptr, path.length, "%s/dreadlock-%u.lck", xdg, cast(uint) port);
        else
            snprintf(path.ptr, path.length, "/var/run/dreadlock-%u.lck", cast(uint) port);
    }
    int fd = open(path.ptr, O_CREAT | O_RDWR, 420); // 0644
    if (fd < 0) // (no place for the file, as in a container that is not of root)
    {
        version (linux)
            if (!acquirePortName(port))
                return false;
        awaitPort(port);
        return true;
    }
    enum LOCK_EX = 2, LOCK_NB = 4;
    if (flock(fd, LOCK_EX | LOCK_NB) != 0)
    {
        close(fd);
        return false; // another live instance holds this port
    }
    gPortLockFd = fd; // held for the process lifetime (auto-unlocks on exit)
    awaitPort(port);
    return true;
    }
    else
        return true; // Windows: best-effort standalone, no advisory port lock
}

/// The same lock without a file: a socket name that only the kernel knows, of the same network as the port,
/// and gone with who has it. False if another has it.
version (linux) private bool acquirePortName(ushort port) @trusted nothrow @nogc
{
    import core.stdc.errno : EADDRINUSE, errno;
    import core.stdc.stdio : snprintf;
    import core.sys.posix.sys.socket : AF_UNIX, bind, sockaddr, socket, SOCK_STREAM;
    import core.sys.posix.sys.un : sockaddr_un;
    import core.sys.posix.unistd : close;

    enum SOCK_CLOEXEC = 0x80000;
    immutable fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0)
        return true;
    sockaddr_un a;
    a.sun_family = AF_UNIX;
    immutable n = snprintf(cast(char*) a.sun_path.ptr + 1, a.sun_path.length - 1, "dreadlock-%u", cast(uint) port);
    if (bind(fd, cast(sockaddr*)&a, cast(uint)(sockaddr_un.sun_path.offsetof + 1 + n)) == 0)
    {
        gPortLockFd = fd;
        return true;
    }
    immutable taken = errno == EADDRINUSE;
    close(fd);
    return !taken;
}

public int runServer(ushort port, const(char)[] aofPath = null, const(char)[] lockPath = null)
{
    // One live dreads per port: reusePort makes a silent co-bind possible, so
    // gate on an flock before doing any work (see acquirePortLock).
    if ((port != 0 || lockPath.length) && !acquirePortLock(port, lockPath)) // (many may have no port)
    {
        printf("dreads: port %u is already held by a live dreads instance\n", cast(uint) port);
        return 1;
    }
    // (the log of raft is what all its nodes have applied: nothing changes its place in there at a start)
    if (gConfig.raftNodeId != 0)
        foreach (was; gConfig.skinWas)
            if (was >= 0)
            {
                printf("dreads: with raft, the data of a skin cannot be taken from database %d: leave its -db option out, or go on with v0.13.0\n", was);
                return 1;
            }
    // ACL must be live BEFORE any AOF replay / raft catch-up: replayed
    // "ACL SETUSER … reset …" entries apply through gAclApplyHook.
    {
        import dreads.limits : filesFor;

        immutable fit = filesFor(gConfig.maxclients);
        if (fit < gConfig.maxclients)
        {
            printf("dreads: the system lets us have files for %llu clients, not for %llu: maxclients is that (see ulimit -n)\n",
                    fit, gConfig.maxclients);
            gConfig.maxclients = fit;
        }
    }
    initAuthPw(); // libsodium (Argon2 builds); no-op otherwise
    aclInit(); // seed the default ACL user (on nopass +@all ~* &*)
    {
        import dreads.commands : gAclApplyHook, gBlockingKeysHook, gScriptApplyHook;
        import dreads.scripting : gScriptPersist;

        gBlockingKeysHook = &blockingKeys;
        {
            import dreads.commands : gMqttWaitingHook;
            import dreads.mqtt : mqttWaitingBytes;

            // (to go over a table allocates nothing)
            gMqttWaitingHook = cast(typeof(gMqttWaitingHook)) &mqttWaitingBytes;
        }
        gAclApplyHook = &aclApplyLogged; // apply-path (replay/commit) ACL
        gAclLogSend = &aclLogSend;
        tAclHome = true;
        gScriptApplyHook = &scriptCommand; // apply-path SCRIPT (raft/snapshot)
        gScriptPersist = gConfig.persistScripts;
    }
    // AOF replay is DEFERRED until after shardInit (phase 2.6): the keyspaces
    // it loads into are per-shard, and each shard's values must come from that
    // shard's allocator (see setupAof).
    gKeyActivity = createManualEvent();
    gPauseEvt = createManualEvent();
    tAclFree = createManualEvent();
    {
        import dreads.notify : gNotifyPublish, gNotifyRoom, gPublishHook, gServerHook, notifyFlagsToString, parseNotifyFlags;

        if (parseNotifyFlags(gConfig.notifyKeyspaceEvents, gNotifyFlags))
        {
            char[24] fb = void; // (as CONFIG SET leaves it)
            gConfig.notifyKeyspaceEvents = notifyFlagsToString(gNotifyFlags, fb[]).idup;
        }
        {
            import dreads.notify : syncNotifyGate, gFtDirtyHook, gFtFlushHook, gFtClearHook;
            import dreads.ftindex : ftMarkDirty, ftFlush, ftOnClear, gFtLook;

            // With the threads policy an index belongs to who holds its partition; events are told by whoever
            // ran a command, also with none in hand: tShard is the thread then, a partition of somebody else's.
            gFtDirtyHook = (int db, scope const(char)[] key) @nogc nothrow {
                if (!gThreadsPolicy || tInPart)
                    ftMarkDirty(db, key);
            };
            gFtFlushHook = () @nogc nothrow {
                if (!gThreadsPolicy || tInPart)
                    ftFlush();
            };
            gFtClearHook = &ftOnClear;
            gFtLook = (scope void delegate() nothrow @nogc look) @trusted nothrow @nogc {
                (cast(void function(scope void delegate() nothrow) nothrow @nogc)&withDefs)(look);
            };
            syncNotifyGate();
        }
        gNotifyPublish = (scope const(char)[] chan, scope const(char)[] msg) nothrow{
            gPubSub.publish(chan, msg);
            // phase 2.5c: a notification fires on the shard that ran the write —
            // subscribers may sit on any router, so fan it out (gated: no
            // subscriber anywhere ⇒ nothing to deliver, skip the lanes)
            if (sharded())
            {
                import core.atomic : atomicLoad, MemoryOrder;
                import dreads.pubsub : gSubTotal;

                if (atomicLoad!(MemoryOrder.raw)(gSubTotal) != 0)
                    shardPubFanout(chan, msg);
            }
        };
        gNotifyRoom = () nothrow {
            if (!tInPart && tOuter == 0) // (else what is for the others has not been sent yet)
                laterRoom();
        };
        // lets a script's redis.call('publish'/'spublish') reach the pub/sub layer.
        // Under sharding a script's PUBLISH is broadcast before it gets here (see
        // installScriptShardHooks); other callers get the local receiver count,
        // and delivery still fans out.
        gPublishHook = (scope const(char)[] chan, scope const(char)[] msg, bool shard) nothrow{
            if (!shard && sharded())
            {
                import core.atomic : atomicLoad, MemoryOrder;
                import dreads.pubsub : gSubTotal;

                if (atomicLoad!(MemoryOrder.raw)(gSubTotal) != 0)
                    shardPubFanout(chan, msg);
            }
            return shard ? gShardPubSub.publish(chan, msg, "smessage")
                : gPubSub.publish(chan, msg);
        };
        {
            import dreads.scripting : gScriptMakeRoom;

            gScriptMakeRoom = &roomNow;
        }
        gServerHook = (bool lastSave, scope const(RVal)[] args, ref ByteBuffer o) nothrow {
            if (!lastSave && args.length == 1 && eqICDebug(args[0].str, "TAP"))
                repUnknownSubcommand(o, "PUBSUB", args[0].str); // (it empties the dashboard's)
            else if (!lastSave)
                pubsubIntrospect(args, o);
            else if (args.length)
                repError(o, "ERR wrong number of arguments for 'lastsave' command");
            else
                repInt(o, myAof().lastFsyncUnix);
        };
    }
    if (gConfig.tlsPort != 0 || gConfig.mqttTlsPort != 0 || gConfig.amqpTlsPort != 0
            || gConfig.kafkaTlsPort != 0 || gConfig.mqttWssPort != 0)
    {
        // built BEFORE any listener/shard thread exists; a bad cert aborts boot
        // (a TLS port that silently fell back to plaintext would be worse)
        const(char)[] terr;
        immutable ta = gConfig.tlsAuthClients == "yes" ? TlsClientAuth.yes
            : gConfig.tlsAuthClients == "optional" ? TlsClientAuth.optional : TlsClientAuth.no;
        gTlsCtx = tlsServerCtx(gConfig.tlsCertFile, gConfig.tlsKeyFile,
                gConfig.tlsCaCertFile, ta, terr);
        if (gTlsCtx is null)
        {
            printf("dreads: TLS setup failed: %.*s\n", cast(int) terr.length, terr.ptr);
            return 1;
        }
    }
    {
        import dreads.cluster : initCluster;
        import dreads.shard : shardInit, gShardCount;

        // thread-per-shard: no-op when shards<=1 (single-thread path untouched).
        if (gConfig.threads > 1)
        {
            // threads policy: slot partitions without shard threads or rings
            if (auto what = notWithThreads())
            {
                import core.stdc.stdio : fprintf, stderr;

                fprintf(stderr, "dreads: threads > 1 does not work with %.*s. Not starting.\n",
                        cast(int) what.length, what.ptr);
                return 1;
            }
            gThreadsPolicy = true;
            shardInit(T_PARTS, false);
        }
        else
            shardInit(gConfig.shards);
        {
            import dreads.replicator : gShardedApply, gKeysReplaced;
            import dreads.shard : gShardCount;

            gKeysReplaced = &keysReplaced;

            if (gShardCount > 1)
                gShardedApply = &raftShardedApply; // raft apply routes to shards
            {
                import dreads.replicator : gApplyHook, gLogOrderHook, gLogOrderDump, gLogOrderReset;
                import dreads.commands : gWatchLoadHook;

                {
                    import dreads.replicator : gSnapshotUsers;

                    gSnapshotUsers = &snapshotUsers;
                }
                gApplyHook = &raftDispatch;
                gLogOrderHook = &logOrder;
                gLogOrderDump = &logOrderDump;
                gLogOrderReset = &logOrderReset;
                gWatchLoadHook = &logOrderLoad;
            }
                {
                    import dreads.replicator : gShardedSnapshotDump, gShardedSnapshotLoad;

                    import dreads.shard : sharded;

                    // snapshots must see/feed every shard's partition, not gDbs
                    // (with one shard gDbs IS the keyspace: keep that path)
                    if (sharded())
                    {
                        gShardedSnapshotDump = &shardedSnapshotDump;
                        gShardedSnapshotLoad = &shardedSnapshotLoad;
                    }
                }
        }
        if (gShardCount > 1)
            printf("dreads: %u shards\n", gShardCount);
        gAofs = new Aof[](gShardCount > 1 ? gShardCount : 1);
        aofSyncPolicy();
        if (aofPath !is null && !(gThreadsPolicy ? setupAofThreads(aofPath) : setupAof(aofPath)))
            return 1;
        aclRequirePass(); // before the first client, and before the shards copy the users
        {
            import dreads.commands : gSlowHook;

            gSlowHook = &slowHere;
            hotkeysStart();
            slowlogStart(); // (what the log had is not looked at)
            laneSettle();
            outLimitsSettle();
        }

        if (gConfig.clusterEnabled)
        {
            initCluster();
            printf("dreads: cluster mode\n");
        }
    }
    {
        import dreads.obj : gActiveExpire, gActiveEviction, gSweepExpired, gTrackInvalidateHook,
            gExpireReapHook, gFieldsGoHook;
        import dreads.rand : seedRand;
        import dreads.stream : nowMs;

        gActiveExpire = gConfig.activeExpire; // drop-soon timer only runs when enabled
        gSweepExpired = gConfig.sweepExpired;
        gActiveEviction = gConfig.activeEviction; // background maxmemory eviction
        if (gConfig.lazyfreeLazyServerDel)
        {
            import dreads.lazyfree : LazyFree;
            import dreads.obj : gLazyFree;

            gLazyFree = new LazyFree(); // shard 0's off-loop free-thread (UNLINK);
            // shards 1..N create their own in shardThreadEntry
        }
        accessClock();
        seedRand(nowMs()); // shuffle the random-pick commands per boot
        {
            // effects replication: script writes reach the AOF one by one
            import dreads.scripting : gScriptEffectSink, startLuaScriptPool;

            gScriptEffectSink = (scope const(ubyte)[] fx) @nogc nothrow {
                if (myAof().enabled)
                    myAof().append(fx);
            };
            // scripts run on a dedicated thread (off the event loop): SCRIPT
            // KILL can reach a busy one, which holds its shards, not the loop
            if (gThreadsPolicy)
                installScriptPartHooks();
            else if (sharded())
                installScriptShardHooks();
            installScriptHoldHooks();
            startLuaScriptPool();
        }
        // built-in web dashboard — opt-in (`dashboard yes`), its own isolated
        // event-loop thread; a no-op when disabled (no thread, no port bound).
        // Defaults to the RESP port + 1. A main-loop timer publishes a metrics
        // snapshot every dashboard-interval, but only while a client is watching.
        // Compile-time optional: `version(DreadsDashboard)` (on by default; the
        // `no-dashboard` dub config drops the module + the embedded UI entirely).
        version (DreadsDashboard)
        {
            import dreads.dashboard : startDashboard, dashboardPort, snapshotMetrics,
                startDashCmdBridge;

            startDashboard(port);
            // the management API (M4) shares the dashboard's command bridge;
            // start the bridge when EITHER surface is enabled
            if (gConfig.dashboard || gConfig.mgmtPort != 0)
                startDashCmdBridge();
            if (gConfig.mgmtPort != 0)
            {
                import dreads.mgmt : startManagement;

                startManagement();
                {
                    import dreads.amqp : amqpSampleRates;

                    // instantaneous message-rate sampler for message_stats
                    setTimer(5.seconds, () nothrow { amqpSampleRates(); }, true);
                }
            }
            if (gConfig.dashboard || gConfig.mgmtPort != 0)
            {
                dashShardTimer();
                setTimer(gConfig.dashboardIntervalMs.msecs, () nothrow { snapshotMetrics(); }, true);
                if (auto dp = dashboardPort())
                    printf("dreads dashboard on http://%.*s:%u\n",
                        cast(int) gConfig.dashboardBind.length, gConfig.dashboardBind.ptr,
                        cast(uint) dp);
            }
        }
        // Wire the expiry->tracking-invalidation hook (a key removed by expiry
        // queues a CLIENT TRACKING invalidation, gated by tTrackOn).
        gTrackInvalidateHook = (scope const(char)[] key) @nogc nothrow {
            noteExpired(key);
        };
        // Master-authoritative expiry: the data layer asks this hook how a
        // key's DELETE side effect propagates (see expireReap / obj.gExpireReapHook).
        gExpireReapHook = &expireReap;
        gFieldsGoHook = &fieldsGo;
        // Active expiry runs on its OWN fast 200ms timer (Valkey sweeps ~10x/s;
        // a 1s cadence left keys logically-expired-but-present far too long). Kept
        // separate from the 1s cron below so the fsync/eviction/lru work does NOT
        // also run 5x more often.
        cast(void) setTimer(200.msecs, delegate() @trusted nothrow {
            import dreads.obj : gLazyFree;

            // Reclaim blocks the free-thread gathered from off-loop UNLINKs. Bounded
            // per tick so a giant value's deallocate spreads over ticks instead of
            // stalling the loop in one burst. Runs regardless of active expiry.
            if (gLazyFree !is null)
                gLazyFree.drainReclaimed(100_000);

            // Wake the raft proposal consumer for any expiry/eviction DELs that a
            // @nogc lazy expiry tryPut without waking it. Runs regardless of active
            // expiry (lazy expiry fires on plain reads). One emit, only when pending.
            wakeReaps();
            expireTick(); // sweep the databases this thread owns (T mode: all)
        }, true);
        cast(void) setTimer(1.seconds, delegate() @trusted nothrow {
            if (gThreadsPolicy)
            {
                forEachPartition(() nothrow { maintEvictionTick(); });
                runEvictionCycle();
                mqttSecond();
                aofWriteAll();
            }
            else
                maintEvictionTick(); // clock pin + LRU clock + eviction + AOF fsync
            autoRewriteTick();
            idleTick();
            hotkeysOver();
            releaseIdleMigrateConns(); // close MIGRATE sockets idle > 10s
        }, true);
        if (gConfig.amqpPort != 0)
            cast(void) setTimer(50.msecs, () @trusted nothrow { amqpTtlTick(); }, true);
        if (gConfig.mqttPort != 0)
            cast(void) setTimer(50.msecs, () @trusted nothrow { mqttLoadTick(); }, true);
        if (gConfig.kafkaPort != 0)
            cast(void) setTimer(50.msecs, () @trusted nothrow {
                import dreads.kafkagroup : kgroupSweep;

                kgroupSweep(); // group barriers/evictions on THIS shard
            }, true);
    }
    initReplication();
    {
        import dreads.info : gRoleHook, infoStart;

        infoStart(nowMs());
        gRoleHook = &raftRole;
    }
    {
        import dreads.amqp : gAmqpAofFlush, gManyLogs;

        // (raft has one log for all the shards)
        gManyLogs = () => sharded() && gReplicator is null && aofOn(); // (threads have one log, but what each partition did is written one partition after the other)
        // what a skin confirms is in the log; not only with AMQP on: Kafka and SQS call it too
        gAmqpAofFlush = () nothrow {
            if (gReplicator !is null)
                skinFlush();
            else if (gThreadsPolicy)
                aofBeforeReply();
            else
                myAof().flush();
        };
    }
    // SO_REUSEADDR + SO_REUSEPORT: without reusePort a restarted server can
    // find the port stuck in TIME_WAIT for a long while (vibe's default only
    // sets reuseAddress). Both let a fresh instance rebind immediately.
    // Windows has no SO_REUSEPORT (SO_REUSEADDR there already permits rebind),
    // so drop the flag rather than rely on vibe's Windows handling of it.
    version (Windows)
        enum listenOpts = TCPListenOptions.reuseAddress;
    else
        enum listenOpts = TCPListenOptions.reuseAddress | TCPListenOptions.reusePort;
    setRunId();
    listenTogether(sharded() ? servingThreads() : 1);
    if (port != 0) // (0 = no TCP, as in Redis)
    {
        listenTCP(port, delegate(TCPConnection conn) @trusted nothrow { serveClient(conn); }, listenOpts);
        printf("dreads listening on port %u\n", cast(uint) port);
    }
    if (gConfig.exitWithStdin)
        endWithStdin();
    if (gConfig.shardPortBase != 0)
    {
        // shard 0's own port (see Config.shardPortBase); the workers open
        // theirs in shardThreadEntry
        import dreads.shard : gShardCount;

        listenTCP(gConfig.shardPortBase, delegate(TCPConnection conn) @trusted nothrow {
            serveClient(conn);
        }, TCPListenOptions.reuseAddress);
        printf("dreads shard ports %u..%u (one per shard)\n", cast(uint) gConfig.shardPortBase,
                cast(uint)(gConfig.shardPortBase + gShardCount - 1));
    }
    if (gConfig.unixSocket.length)
        listenUnixSocket(gConfig.unixSocket, gConfig.unixSocketPerm);
    if (gConfig.tlsPort != 0)
    {
        listenTCP(gConfig.tlsPort, delegate(TCPConnection conn) @trusted nothrow {
            serveClient(conn, true);
        }, listenOpts);
        printf("dreads TLS listening on port %u\n", cast(uint) gConfig.tlsPort);
    }
    if (gConfig.mqttPort != 0)
    {
        // the MQTT skin (dreads.mqtt): same SO_REUSEPORT share-nothing model,
        // one listener per shard thread (shard 0 = here; the rest in
        // shardThreadEntry), fibers per connection on the accepting thread
        import dreads.mqtt : serveMqttClient, gMqttFanout, mqttDeliverLocal, mqttSeedStart;

        mqttSeedStart(); // $SYS uptime clock (accurate from the first tick)
        {
            import dreads.mqtt : gMqttSysBytes;

            gMqttSysBytes = gConfig.mqttSysBytes; // opt-in $SYS/broker/bytes/*
        }
        import dreads.mqtt : gMqttSubTotal, gMqttConnBcast, gMqttDurable, gMqttExec, gMqttFlush, gMqttResume, serving;

        gMqttDurable = gConfig.mqttDurableQueue;
        serving = sharded() ? servingThreads() : 1;
        gMqttFlush = () nothrow {
            if (gThreadsPolicy)
                aofBeforeReply();
            else if (gReplicator is null)
                myAof().flush();
        };
        gMqttExec = (scope const(char)[][] args, ref ByteBuffer reply) nothrow {
            amqpDataExec(args, reply, cast(int) gConfig.mqttDb); // persistent-session state, MQTT's db
        };
        listenTCP(gConfig.mqttPort, delegate(TCPConnection conn) @trusted nothrow {
            skinServe(conn, () nothrow { if (mqttLoadWait()) serveMqttClient(conn); });
        }, listenOpts);
        if (gConfig.mqttTlsPort != 0)
            listenTCP(gConfig.mqttTlsPort, delegate(TCPConnection conn) @trusted nothrow {
                skinServe(conn, () nothrow { if (mqttLoadWait()) serveMqttClient(conn, true); });
            }, listenOpts);
        if (gConfig.mqttWsPort != 0)
            listenTCP(gConfig.mqttWsPort, delegate(TCPConnection conn) @trusted nothrow {
                skinServe(conn, () nothrow { if (mqttLoadWait()) serveMqttClient(conn, false, true); }); // MQTT over WebSocket
            }, listenOpts);
        if (gConfig.mqttWssPort != 0)
            listenTCP(gConfig.mqttWssPort, delegate(TCPConnection conn) @trusted nothrow {
                skinServe(conn, () nothrow { if (mqttLoadWait()) serveMqttClient(conn, true, true); }); // MQTT over WebSocket over TLS
            }, listenOpts);
        gMqttFanout = (scope const(char)[] topic, scope const(char)[] payload,
                bool retain, ulong seq, ubyte pubQos, scope const(char)[] props,
                scope const(ubyte)[] picks, ubyte hops, int only) nothrow {
            shardMqttFanout(topic, payload, retain, seq, pubQos, props, picks, hops, only);
        };
        gMqttConnBcast = (scope const(char)[] clientId, ulong gen) nothrow {
            shardMqttConnBcast(clientId, gen);
        };
        gMqttResume = (uint dstShard, scope const(char)[] clientId, ulong gen) nothrow {
            shardMqttResume(dstShard, clientId, gen);
        };
        printf("dreads MQTT skin on port %u\n", cast(uint) gConfig.mqttPort);
    }
    if (gConfig.amqpPort != 0)
    {
        import dreads.amqp : serveAmqpClient;

        amqpInstallHooks();
        listenTCP(gConfig.amqpPort, delegate(TCPConnection conn) @trusted nothrow {
            skinServe(conn, () nothrow { if (amqpBackWait()) serveAmqpClient(conn); });
        }, listenOpts);
        if (gConfig.amqpTlsPort != 0)
            listenTCP(gConfig.amqpTlsPort, delegate(TCPConnection conn) @trusted nothrow {
                skinServe(conn, () nothrow { if (amqpBackWait()) serveAmqpClient(conn, true); });
            }, listenOpts);
        printf("dreads AMQP skin on port %u\n", cast(uint) gConfig.amqpPort);
    }
    if (gConfig.sqsPort != 0)
    {
        import dreads.sqs : startSqs, gSqsExec, gSqsTerm, sqsBegin, sqsVisibilitySweep;

        if (gThreadsPolicy)
            dryHooks();
        gSqsExec = (scope const(char)[][] args, ref ByteBuffer reply) nothrow {
            amqpDataExec(args, reply, cast(int) gConfig.sqsDb); // SQS's db
        };
        if (gReplicator !is null)
            gSqsTerm = () nothrow => gReplicator.isLeader ? gReplicator.currentTerm : 0;
        // (with raft whoever leads does it, each time)
        setTimer(1.msecs, () nothrow { sqsBegin(gReplicator is null); });
        startSqs((TCPConnection conn, scope void delegate() nothrow serve) nothrow {
            skinServe(conn, serve);
        });
        setTimer(1.seconds, () nothrow {
            if (gReplicator is null || gReplicator.isLeader)
                sqsVisibilitySweep();
        }, true);
    }
    if (gConfig.kafkaPort != 0)
    {
        import dreads.kafka : serveKafkaClient, gKafkaExec, gKafkaPort, gKafkaTlsPort, gKafkaRequireSasl, gKafkaSuperUsers,
            gKafkaCut, gKafkaFetchRaw, gKafkaStep, gKafkaUnit, gKafkaHold, gKafkaLenRaw, gKafkaNumberRaw;

        gKafkaExec = (scope const(char)[][] args, ref ByteBuffer reply) nothrow {
            amqpDataExec(args, reply, cast(int) gConfig.kafkaDb); // generic exec, Kafka's db
        };
        {
            import dreads.kafka : gKafkaGroupHop;

            gKafkaGroupHop = (scope const(char)[] key, scope const(ubyte)[] req,
                    ref ByteBuffer reply) nothrow {
                kafkaGroupHopImpl(key, req, reply);
            };
        }
        if (gThreadsPolicy)
            dryHooks(); // (who waits for messages is told by the partition)
        gKafkaFetchRaw = &kafkaFetchDirect;
        gKafkaHold = &kafkaHold;
        gKafkaLenRaw = &kafkaLenDirect;
        gKafkaNumberRaw = &kafkaNumberDirect;
        gKafkaCut = &kafkaCut;
        gKafkaStep = &kafkaStep;
        if (gReplicator !is null)
            gKafkaUnit = &kafkaUnit;
        {
            import dreads.amqp : gAmqpMayWait;

            gAmqpMayWait = () nothrow => Task.getThis() != tDrainer; // (see Names; AMQP may be off)
        }
        gKafkaPort = gConfig.kafkaPort;
        gKafkaTlsPort = gConfig.kafkaTlsPort;
        gKafkaRequireSasl = gConfig.kafkaRequireSasl;
        gKafkaSuperUsers = gConfig.kafkaSuperUsers;
        {
            import dreads.kafka : kafkaReady;
            import dreads.kafkatxn : gTxnTerm;

            // enforcement ON if the replayed store has bindings. DEFER it: priming
            // reads the ACL key through the data plane, which under sharding may
            // HOP to a worker shard and BLOCK on the reply — but that worker's
            // drain (and the event loop) aren't up yet during setup, so a direct
            // call here would DEADLOCK the whole boot (every skin, not just Kafka).
            // runTask runs it once the loop starts and startShards has spawned the
            // shards, when the hop can complete.
            if (gReplicator !is null)
                gTxnTerm = () nothrow @trusted => gReplicator.isLeader ? gReplicator.currentTerm : 0;
            else
                runTask(() nothrow { kafkaReady(); });
            runTask(() nothrow {
                import dreads.kafka : kafkaThrowOld;
                import vibe.core.core : sleep;

                for (;;)
                {
                    try
                        sleep(gConfig.kafkaRetentionCheckMs.msecs);
                    catch (Exception)
                        return;
                    if (gTxnTerm is null || gTxnTerm() != 0)
                        kafkaThrowOld();
                }
            });
        }
        {
            import core.stdc.stdlib : getenv;
            import core.stdc.string : strcmp;
            import dreads.kafka : gKafkaAutoCreate;

            auto ac = getenv("DREADS_KAFKA_AUTOCREATE");
            if (ac !is null && (strcmp(ac, "0") == 0 || strcmp(ac, "false") == 0
                    || strcmp(ac, "off") == 0))
                gKafkaAutoCreate = false; // registry mode (Inspector: sees missing topics)
        }
        listenTCP(gConfig.kafkaPort, delegate(TCPConnection conn) @trusted nothrow {
            skinServe(conn, () nothrow { serveKafkaClient(conn); }, true);
        }, listenOpts);
        if (gConfig.kafkaTlsPort != 0)
            listenTCP(gConfig.kafkaTlsPort, delegate(TCPConnection conn) @trusted nothrow {
                skinServe(conn, () nothrow { serveKafkaClient(conn, true); }, true);
            }, listenOpts);
        printf("dreads Kafka skin on port %u\n", cast(uint) gConfig.kafkaPort);
        {
            // Shard 0's DEDICATED port. The base port above stays shared across
            // all shards (SO_REUSEPORT) for bootstrap and for clients that
            // cannot route; this one is what Metadata advertises as node 0, so
            // a partition-aware client reaches this thread directly.
            import dreads.kafka : gKafkaShardPorts;
            import dreads.shard : gShardCount;

            gKafkaShardPorts = gConfig.kafkaShardPorts && !gThreadsPolicy; // (each thread reaches every partition)
            if (gKafkaShardPorts && gShardCount > 1 && !gThreadsPolicy)
            {
                immutable ushort p0 = cast(ushort)(gConfig.kafkaPort + 1);
                listenTCP(p0, delegate(TCPConnection conn) @trusted nothrow {
                    skinServe(conn, () nothrow { serveKafkaClient(conn); }, true);
                }, TCPListenOptions.reuseAddress);
                printf("dreads Kafka shard 0 on port %u\n", cast(uint) p0);
            }
        }
    }
    // sharded: main thread becomes shard 0 (this listener is its router); spawn the
    // other N-1 shard threads, each its own SO_REUSEPORT listener + drain. No-op when
    // shards==1. The listenTCP above already opened shard 0's listener on `port`.
    if (gThreadsPolicy)
    {
        startPolicyThreads(port);
        printf("dreads threads policy: %u threads, %u partitions (experimental)\n",
                gConfig.threads, T_PARTS);
    }
    else if (sharded())
        startShards(port);
    auto rc = runEventLoop();
    // GRACEFUL SHUTDOWN (keep the fire-and-forget promise): SIGTERM stopped the
    // main loop. Now deny new work and drain every shard's inbound ring — applying
    // confirmed-but-not-yet-applied publishes — and flush every AOF, so a clean
    // SIGTERM loses nothing that was acked. Standalone (shards==1) has no rings; a
    // final AOF flush covers its last in-line writes.
    gracefulDrain();
    // Clean shutdown: stop the non-daemon worker-pool threads (Lua, raft) so
    // druntime doesn't block joining their infinite loops when main() returns —
    // otherwise SIGTERM appears to hang for seconds. Daemon threads (lazyfree,
    // syncer) don't need this.
    import dreads.scripting : shutdownLuaScriptPool;

    shutdownLuaScriptPool();
    version (DreadsDashboard)
    {
        import dreads.dashboard : shutdownDashboard;

        shutdownDashboard();
    }
    if (gReplicator !is null)
        gReplicator.stop();
    // Leave from here. Returning would have the runtime free the heap while threads
    // nobody joins (the AOF's and the raft log's fsync, lazyfree) still use it: under
    // load the last thing the server did was to crash. All it owed is written.
    import core.stdc.stdlib : exit;

    exit(rc);
    return rc;
}

// SIGTERM/SIGINT with AMQP or MQTT clients: their connections end first, while the event loops
// still run (see amqpStop); then the signal goes to the handler that stops the loops.
private shared bool gAmqpStop;
private shared uint gAmqpStopped; // threads that are done
private shared uint gMqttOut, gMqttStopped; // and MQTT's: its clients are out, their queues written
version (Posix)
{
    import core.sys.posix.signal : sigaction_t;

    private __gshared sigaction_t[2] gOldStop; // SIGTERM, SIGINT
}
else
    private __gshared typeof(imported!"core.stdc.signal".signal(0, null))[2] gOldStop; // SIGTERM, SIGINT

/// The handler that was there before ours gets `sig`, and what comes after it.
private void raiseOldStop(int sig) nothrow @nogc @trusted
{
    import core.stdc.signal : SIGTERM, raise;

    auto was = &gOldStop[sig == SIGTERM ? 0 : 1];
    version (Posix)
    {
        import core.sys.posix.signal : sigaction;

        sigaction(sig, was, null);
    }
    else
    {
        import core.stdc.signal : signal;

        signal(sig, *was);
    }
    raise(sig);
}

private extern (C) void onStopSignal(int sig) nothrow @nogc
{
    if (atomicLoad(gAmqpStop))
        return raiseOldStop(sig); // asked twice: now
    atomicStore(gAmqpStop, true);
    version (Windows) // (there a handler serves once)
    {
        import core.stdc.signal : signal;

        signal(sig, &onStopSignal);
    }
}

private void stopAmqpFirst() nothrow @trusted
{
    import core.stdc.signal : SIGINT, SIGTERM;

    version (Posix)
    {
        import core.sys.posix.signal : SA_RESTART, sigaction, sigemptyset;

        sigaction_t sa;
        sa.sa_handler = &onStopSignal;
        sa.sa_flags = SA_RESTART;
        sigemptyset(&sa.sa_mask);
        sigaction(SIGTERM, &sa, &gOldStop[0]);
        sigaction(SIGINT, &sa, &gOldStop[1]);
    }
    else
    {
        import core.stdc.signal : signal;

        gOldStop[0] = signal(SIGTERM, &onStopSignal);
        gOldStop[1] = signal(SIGINT, &onStopSignal);
    }
}

/// Every thread, every 50 ms once the signal came.
private void amqpStopTick() nothrow @trusted
{
    import core.atomic : atomicOp;
    import core.stdc.signal : SIGTERM;

    import dreads.amqp : amqpStop, amqpStopped;
    import dreads.mqtt : mqttStop, mqttStopped, mqttStopWrite;
    import dreads.shard : gShardCount, tShard;

    static uint ticks;
    static bool done;
    static ubyte mqtt; // how far: its clients are being sent away, are out, were a tick ago, all written
    immutable all = sharded() ? trackSides() : 1;
    if (ticks++ == 0)
    {
        if (gConfig.amqpPort != 0)
            amqpStop();
        if (gConfig.mqttPort != 0)
            mqttStop();
    }
    if (!done && (gConfig.amqpPort == 0 || amqpStopped()))
    {
        done = true;
        atomicOp!"+="(gAmqpStopped, 1);
    }
    if (gConfig.mqttPort == 0 && mqtt < 3)
    {
        mqtt = 3;
        atomicOp!"+="(gMqttStopped, 1);
    }
    else if (mqtt == 0 && mqttStopped())
    {
        mqtt = 1;
        atomicOp!"+="(gMqttOut, 1);
    }
    else if (mqtt == 1 && atomicLoad(gMqttOut) >= all)
        mqtt = 2; // (what they published last is on its way between the shards)
    else if (mqtt == 2)
    {
        mqtt = 3;
        try
            runTask(() nothrow { mqttStopWrite(); atomicOp!"+="(gMqttStopped, 1); });
        catch (Exception)
        {
        }
    }
    // (5 s: without a majority a raft node cannot give anything back)
    if (tShard == 0 && (atomicLoad(gAmqpStopped) >= all && atomicLoad(gMqttStopped) >= all || ticks > 100))
    {
        raiseOldStop(SIGTERM);
    }
}

/// Each tick of the skins begins here. True once the server is stopping.
private bool skinsStop() nothrow @trusted
{
    import dreads.shard : tShard;

    static bool ready;
    if (atomicLoad!(MemoryOrder.raw)(gAmqpStop))
    {
        amqpStopTick();
        return true;
    }
    if (!ready)
    {
        ready = true;
        if (tShard == 0)
            stopAmqpFirst(); // (here: vibe sets its own handler when the loop starts)
    }
    return false;
}

// Drain every shard's inbound ring + flush every AOF on SIGTERM, so a confirmed
// fire-and-forget publish (enqueued but maybe not yet applied) is never lost on a
// clean shutdown. Standalone (shards==1) has no rings — just flush the last writes.
private void gracefulDrain() nothrow @trusted
{
    import dreads.shard : gShardCount, haltAll, shardHaltAll;

    // Publish the shutdown phase so any serve fiber that still runs before its loop
    // fully unwinds refuses new work.
    atomicStore!(MemoryOrder.rel)(gShutdownPhase, 1);
    if (!sharded())
    {
        myAof().flush(); // single-thread: no rings, just the last in-line writes
        return;
    }
    if (gThreadsPolicy)
    {
        // no shard rings to drain: only the threads to stop, where they are (to end them
        // waited for loops that under load are never idle), then the log
        // and no final collection: it would finalize, on this thread, reply
        // buffers that belong to the workers' freelists (see ByteBuffer.release)
        {
            import core.gc.config : config;

            config.cleanup = "none";
        }
        immutable stopped = haltAll(gThreadIn, tThread);
        foreach (i; 0 .. gThreadIn.length)
            if (!(stopped >> i & 1))
                printf("dreads: thread %u did not stop in 2 s\n", cast(uint) i);
        aofSyncAll();
        return;
    }
    // Drain each ring here on the main thread by impersonating the shard — safe only
    // because shardHaltAll stopped its thread — applying in-ring fire-and-forget
    // publishes and flushing each AOF. The threads stay as they are, and the process
    // leaves from under them (exit, see runServer).
    immutable stopped = shardHaltAll();
    foreach (i; 0 .. gShardCount)
        if (stopped >> i & 1)
            shutdownDrainShard(cast(uint) i);
        else
            printf("dreads: shard %u did not stop in 2 s: its queue was not read\n", cast(uint) i);
    // Every AOF is on its way to disk; no final collection after this. It would
    // finalize, on this thread, reply buffers that belong to the shard
    // threads' allocators: a crash on exit, seen after load.
    {
        import core.gc.config : config;

        config.cleanup = "none";
    }
}

/// Builds the Replicator from config when raft-node-id is set. Peers list:
/// "2@host:port,3@host:port". Standalone (id 0) leaves gReplicator null.
private void initReplication()
{
    import core.stdc.stdio : fprintf, stderr;
    import std.algorithm : any;
    import std.array : split;
    import std.conv : to;

    import raft.node : Config;
    import raft.vibetransport : PeerAddress;

    import dreads.replicator : gReplicator, Replicator;

    if (gConfig.raftNodeId == 0)
        return;
    PeerAddress[] peers;
    {
        import dreads.peers : cannotStart, Peer, readPeers;

        Peer[] all;
        string wrong;
        if (!readPeers(gConfig.raftPeers, gConfig.raftNodeId, all, wrong))
            cannotStart("raft-peers: not ID@host:port with an ID of its own", wrong);
        foreach (ref p; all)
            peers ~= PeerAddress(p.id, p.host, p.port);
    }
    Config cfg;
    cfg.self = gConfig.raftNodeId;
    foreach (ref p; peers)
        cfg.peers ~= p.id;
    cfg.seed = gConfig.raftNodeId * 2_654_435_761UL;
    // Election timeout must dwarf the heartbeat. Raft runs on its own dedicated
    // event-loop thread, so client write load no longer starves the tick timer
    // (that was the reason for the conservative 50-tick default: heartbeat gaps
    // of 120-370ms during a 5000-command burst would trip a tight timeout into
    // spurious elections). Default 50 ticks -> ~1-2s randomized; tunable down via
    // raft-election-timeout for faster failover now that the thread is isolated.
    cfg.electionTimeoutTicks = gConfig.raftElectionTimeoutTicks; // config: raft-election-timeout (default 50)
    cfg.heartbeatTicks = 2; // ~40ms
    cfg.preVote = true; // who was cut off and comes back does not depose the leader
    cfg.joinMode = gConfig.raftJoin; // passive learner until a config adds us
    // Cap an accepted InstallSnapshot's declared size. A follower stages the
    // whole snapshot in RAM before installing, so an unbounded declared totalLen
    // is a remote-OOM lever on the (unauthenticated) raft transport. Bound it to
    // maxmemory when set (a valid snapshot can't exceed the dataset it captures);
    // 0 (unlimited memory) keeps 0 = no cap, matching the operator's own choice.
    cfg.maxSnapshotBytes = gConfig.maxmemory;
    auto raftPort = gConfig.raftPort != 0 ? gConfig.raftPort : cast(ushort)(gConfig.port + 10_000);
    string base = gConfig.appendfilename.length ? gConfig.appendfilename : "dreads";
    gReplicator = new Replicator(cfg, peers, raftPort, base ~ ".raft", &gDbs[0]);
    gReplicator.compress = gConfig.raftCompress; // LZ4 outbound (raft-compress)
    if (gConfig.raftSecret.length)
    {
        // Derive the frame key here on the main thread, before the raft thread
        // starts (publication happens-before via thread creation).
        import dreads.mac : raftAuthInit;

        if (raftAuthInit(gConfig.raftSecret))
            gReplicator.auth = true;
        else
        {
            import dreads.peers : cannotStart;

            cannotStart("raft-secret: libsodium does not start, so messages cannot be signed");
        }
    }
    else if (peers.any!(p => p.id != gConfig.raftNodeId))
        fprintf(stderr, "dreads: raft without raft-secret: whoever reaches port %u can write to this server, whatever passwords there are\n",
                cast(uint) raftPort);
    gReplicator.start();
    printf("dreads: raft node %u active on port %u (%zu peers)\n",
            cast(uint) gConfig.raftNodeId, cast(uint) raftPort, peers.length);
}

// Max raft writes a single connection can hold in flight before we reap them.
// Bounds per-connection state (8 bytes each) and the group-commit batch depth.
private enum PIPELINE_CAP = 256;

private struct Conn
{
    TCPConnection tcp;
    // cluster-proxy: this client's dedicated upstream sockets to peer nodes
    // (lazily created; a per-client stream needs no lock). Freed at teardown.
    Object clusterProxy;
    // TLS leg (null on plaintext conns — every existing path is untouched).
    // Created and freed by the serve fiber ON ITS OWN THREAD (allocator rule);
    // the cipher buffers are per-conn so nothing static crosses a yield.
    TlsConn* tls;
    ByteBuffer tlsCipherIn;
    ByteBuffer tlsCipherOut;
    TaskMutex wlock;
    Subscriber sub;
    Subscriber shardSub;
    ulong id;
    Keyspace* dbp; // current db (SELECT); a direct pointer avoids re-indexing gDbs per command
    Vector!char clientName; // owned (RAII); freed with the Conn, never manually
Vector!char addr; // "ip:port" of the peer, captured at connect (CLIENT LIST addr=)
Vector!char laddr; // "ip:port" of the local end the peer connected to (laddr=)
long connMs; // wall time at connect (CLIENT LIST age=)
long lastActiveMs; // wall time of the last command (CLIENT LIST idle=)
long busyMs; // ...and when it was last seen busy with one (only with a `timeout`)
Vector!char libName, libVer; // CLIENT SETINFO lib-name / lib-ver
// CLIENT LIST/INFO byte + command statistics. netIn counts raw request bytes
// consumed off the socket (per parsed command), netOut counts reply bytes
// written, cmds counts every command executed (incl. redis.call sub-commands).
ulong totNetIn, totNetOut, totCmds;
bool capaRedirect; // CLIENT CAPA redirect: advertises the `r` capability (capa=r)
bool readonlyFlag; // READONLY issued (cluster read-only mode); surfaces as flags=r
// CLIENT REPLY: replyOff silences every reply until CLIENT REPLY ON; replySkipNext
// silences the single next command's reply (CLIENT REPLY SKIP). replyCmdExempt is
// a per-command latch so the CLIENT REPLY command itself is never suppressed.
bool replyOff, replySkipNext, replyCmdExempt;
    bool resp3; // negotiated RESP3 via HELLO 3 (default RESP2)
    // ACL: the connection's user (default at connect) and whether it has cleared
    // authentication (nopass default => true immediately; requirepass => set at
    // AUTH). Enforcement is `command in c.user's cap_set` (see dreads.acl).
    AclUser* user;
    bool authed;
    bool deletesItself; // its ACL DELUSER names its own user: reply, then close
    bool noEvict, noTouch; // CLIENT NO-EVICT, NO-TOUCH: shown, without effect (clients are not evicted here)
    bool importSource; // CLIENT IMPORT-SOURCE ON: a migration/sync feeder (flags=I)
    bool raftStaged; // the last shardPends are writes on their way through the raft log
    // CLIENT PAUSE: raw bytes of commands barriered during a pause window, replayed
    // in order once it lifts. Owned by this fiber, so a disconnect frees it cleanly.
    ByteBuffer pausedBuf;
    ByteBuffer pauseReplayBuf; // scratch: the batch being re-injected on unbarrier
    bool pauseBlocked; // parked on the pause barrier => counted in gBlockedClients
    // MULTI state: queued raw commands, back to back
    bool inMulti;
    bool multiHasWrite; // a queued command writes => EXEC is held by a WRITE pause
    bool multiDirty; // a queue-time error occurred => EXEC must EXECABORT
    size_t multiCount;
    ByteBuffer multiQueue;
    // WATCH under the threads policy: the partitions of the keys (bitmap) and the
    // sum of their write epochs at WATCH time
    bool watching;
    ulong watchParts;
    ulong watchSum;
    // WATCH: the keys, their owners and the owners' counts (see WatchedKey)
    uint watchedCount;
    ByteBuffer watched;

    void unwatch() nothrow
    {
        watching = false;
        watchedCount = 0;
        if (watched.length > 4096)
            watched.release();
        else
            watched.clear();
    }

    // Write pipelining (raft): consecutive writes are fired without blocking and
    // reaped in order at the next flush point (before any non-write, or at the
    // end of the read chunk). inExec forces the synchronous path so EXEC keeps
    // its transaction reply shape.
    void*[PIPELINE_CAP] pendingWrites;
    size_t pendingCount;
    bool inExec;
    bool timing; // handleTimed is at it
    bool inner; // the server's own (InnerConn): MONITOR does not show it

    bool multiHasScript; // the queued transaction calls scripts
    bool scriptCaller; // synthetic conn of a broadcast redis.call (HOP_SCRIPT)
    // Sharding pipeline (independent of raft): a keyed command whose owner is any
    // shard is fired to that shard WITHOUT blocking, its ShardPending recorded here
    // in command order, and its reply reaped in order at the next flush point (a
    // keyless/inline-reply command, PIPELINE_CAP, or the end of the read chunk).
    // This is what lets all shards run their slice concurrently instead of the
    // connection fiber round-tripping one command at a time. Same discipline as the
    // raft write pipeline above, but a separate array (raft is future/its own thread).
    void*[PIPELINE_CAP] shardPends; // ShardPending* handles, in command order
    size_t shardPendCount;
    // Bitmask of shards this pipeline batch has enqueued commands to but not yet woken
    // (bit s => shard s touched). Wakes are BATCHED: fire many commands, then one wake
    // per touched shard at the flush point — cuts cross-thread futex wakeups ~Nx. Only
    // tracks shards < 64; a rare higher shard id wakes immediately (see shardFire).
    ulong shardTouch;
    // HOP COALESCING: per-owner staging buffers. A pipeline batch's commands to
    // the SAME owner accumulate here and travel as ONE ring slot at the flush
    // point (one contiguous copy, one cross-core line handoff, one wake) instead
    // of one slot each — the per-hop cycle cost is cache-line TRANSFER latency
    // (measured growing 1030→2840 cyc/hop from 2 to 8 shards while instructions
    // stayed flat), and it amortizes exactly like syscalls under pipelining.
    // Indexed by owner shard; 64 mirrors the shardTouch wake bitmap (an owner
    // >= 64 is fired unbatched, same as its wake). Per-conn, not a shared
    // static: staging must survive a backpressure yield inside the flush.
    ByteBuffer[64] hopBatch;
    // scratch for the rare unbatched fire (owner >= 64, outside the bitmaps)
    ByteBuffer shardBc;
    // Async output, engaged on first (P)SUBSCRIBE (see PUBSUB.md fan-out): once
    // `subMode` is set, all output (replies and pub/sub messages) is enqueued on
    // `oq` and drained by the `oqWriter` fiber, so the publisher never blocks.
    bool subMode;
    OutQueue oq;
    LocalManualEvent oqEvt, oqRoom; // there is something to write; replies have been written
    bool outCut; // let go: see outOver
    Task oqWriter;
    bool oqClosing;
    // Blocked-client wait (BLPOP family — see the `event-driven` skill). One
    // single-shot event per connection (reused each block) + a per-block
    // generation so a returned/re-blocking fiber's stale deque entries
    // self-invalidate (they carry the gen they were registered with); who is woken looks again.
    LocalManualEvent blockEvt;
    ObjType waitsFor; // a list or a sorted set: what else comes to the key is not for it
    size_t waitsMany; // it is served when there are so many (BLMOVEM ... EXACTLY): until then the next in line is
    bool popSent; // under raft: what it waits for is asked for
    bool popAwaited; // another waits for that, to ask after it
    bool blockEvtInit;
    uint bwGen;
    // Last command name (lowercase) for CLIENT LIST's `cmd=` field. Fixed buffer:
    // every command token fits in 32 (longest is GEORADIUSBYMEMBER_RO = 20).
    char[32] lastCmdBuf = void;
    ubyte lastCmdLen;
    // The previous command's name as the client sent it (packed, names of 1-8
    // bytes) and its opcode: a repeat of the same token skips the lowercase copy
    // and the index resolution. lastRawLen 0 = nothing cached.
    ubyte lastRawLen;
    int lastOpcode;
    ulong lastRawW;
    // Raw arg[1] (subcommand token) of the last command, for CLIENT INFO's
    // `cmd=container|sub` form. Stored cheaply here (a bounded copy) and joined
    // LAZILY in appendConnInfo — the container test (aclIsContainer scans ~80
    // entries) must NOT run on the command hot path.
    char[32] lastArgBuf = void;
    ubyte lastArgLen;
    // Cross-shard hops fired by the read chunk being served, and whether the
    // PREVIOUS chunk fired none. A slot-aware client (one that dials the shard
    // that owns its keys) never hops, and only such a connection is worth the
    // pipeline prefetch walk on a sharded server: for any other, three keys in
    // four belong to another shard's table.
    uint chunkHops;
    bool lastChunkLocal;
    // CLIENT UNBLOCK: `blocked` is true while parked in a blocking command;
    // `unblockReq` is set by another client (1 = TIMEOUT reply, 2 = -UNBLOCKED), or by
    // streamWatch (3 = it is gone).
    bool blocked;
    bool streamWait; // parked on gKeyActivity, not on blockEvt
    ubyte unblockReq;
    // REMOTE BLOCKING (phase 2.5b): this Conn is a synthetic, fiber-local
    // stand-in for a client parked from ANOTHER shard's router (see
    // remoteBlockServe). It has no socket; the requester's liveness travels
    // through remotePend.cancel, which connAlive/peerGone/blockWait map onto
    // the normal block-loop exits.
    bool remoteBlock;
    ShardPending* remotePend;
    const(RVal)* blockCmd; /// what serveBlockingSwitch serves now
    // CLIENT TRACKING (client-side caching invalidation). `tracking` gates it all
    // Default mode: keys the client READS are recorded in the gInvalTable of the
    // key's shard; a later
    // write to such a key sends an `invalidate` message. BCAST mode: no per-key
    // table — any write whose key matches one of `trackPrefixes` is invalidated.
    // Delivery is a RESP3 push on this conn (redir==0) or a pub/sub message to
    // `__redis__:invalidate` on the conn whose id is `trackRedir`.
    bool tracking;
    bool trackBcast; // BCAST: invalidate by key-prefix, not by recorded key
    bool trackOptin; // OPTIN: record a read only right after CLIENT CACHING YES
    bool trackOptout; // OPTOUT: record every read unless CLIENT CACHING NO
    bool trackNoloop; // NOLOOP: don't invalidate keys THIS conn just modified
    bool trackCachingYes; // one-shot: OPTIN armed / OPTOUT disarmed for next cmd
    bool trackRedirBroken; // redirect target gone -> one tracking-redir-broken push
    ulong trackRedir; // REDIRECT target conn id (0 = RESP3 push to self)
    uint trackRedirShard; // where it is
    bool inChunk; // commands are being served: invalidations go behind their replies
    Dict!Unit trackPrefixes; // BCAST prefixes (owned keys); "" = whole keyspace
    // Self-invalidations (this conn wrote a key IT cached, RESP3 no-redirect) are
    // staged here and flushed AFTER the command reply, so the push trails the
    // reply. Cross-conn and redirect invalidations go straight out (other fiber).
    ByteBuffer pendingInval;

    @property size_t totalSubs() const @nogc nothrow
    {
        return sub.subCount + shardSub.subCount;
    }
}

// Registry of THIS THREAD's live connections: an id→Weak!Conn index. It is the
// single source of truth for both O(1) lookup (CLIENT UNBLOCK, tracking redirect)
// and iteration (CLIENT LIST / KILL, ACL revoke) — the old intrusive list is gone.
// Each connection lives in a Shared!Conn owned by its serveClient fiber; the
// registry holds a WEAK observer, so a cross-fiber user resolves it via lock()
// and keeps the Conn (and its RAII resources) alive for the duration of the
// access — the UAF that killed tracking is impossible by construction.
//
// THREAD-LOCAL, not __gshared: under thread-per-shard every listener thread
// registers its own conns, and an unsynchronized shared HashMap means concurrent
// rehash → double-free (caught by ASan; as `__gshared` this was the shards>1
// crash). Share-nothing like everything else on the serve path: a shard resolves
// only its OWN clients — a cross-shard id is simply not found, the same v1
// same-shard scope MULTI/blocking/tracking already have (SHARDING.md).
private Dict!(Weak!Conn) tConnById; // keyed by the id's raw 8 bytes

// The 8 raw bytes of a client id, used as the tConnById key (HashMap.set dups it).
private const(char)[] connIdKey(ref const ulong id) @nogc nothrow @trusted
{
    return (cast(const(char)*)&id)[0 .. ulong.sizeof];
}

/// O(1) live-connection lookup by id. Returns a STRONG lock (empty if the id is
/// unknown or its connection has died) — hold it while touching the Conn so it
/// cannot be freed under a yield.
private Shared!Conn connById(ulong id) nothrow @trusted
{
    if (auto w = tConnById.get(connIdKey(id)))
        return w.lock();
    return Shared!Conn.init;
}

private void registerConn(ref Shared!Conn sc) @nogc nothrow
{
    tConnById.set(connIdKey(sc.get().id), sc.weaken());
    gConnectedClients++;
}

private void unregisterConn(ulong id) @nogc nothrow
{
    if (tConnById.remove(connIdKey(id)))
        gConnectedClients--;
}

/// Once a second: lets go of the clients of this thread that gave no command for `timeout` seconds. Not of
/// one that waits for something: an answer, messages, the commands of others.
private void idleTick() nothrow @trusted
{
    import dreads.info : infoTick;

    infoTick();
    immutable limit = gConfig.timeout * 1000L, soft = tSoftOver;
    if (limit == 0 && !soft)
        return;
    tSoftOver = false;
    immutable now = nowMs();
    Vector!ulong ids;
    snapshotConnIds(ids);
    foreach (id; ids[])
    {
        auto s = connById(id);
        if (s.isNull)
            continue;
        auto c = &s.get();
        if (soft && c.oq.softSince != 0 && outOver(c, c.oq.bytes) || limit == 0)
            continue;
        if (c.inChunk || c.blocked || c.pauseBlocked || c.subMode
                || (gMonitors.length && gMonitors.get(connIdKey(id)) !is null))
            c.busyMs = now;
        else if (now - (c.busyMs > c.lastActiveMs ? c.busyMs : c.lastActiveMs) > limit)
            killConn(c);
    }
}

/// Snapshot every live connection's id into `outv`. Iterating the registry
/// directly while killing/closing conns is unsafe (tcp.close may yield and let a
/// target fiber unregister mid-iteration, mutating tConnById). Callers walk the
/// id snapshot and re-resolve each via connById() (which returns a strong lock),
/// so a conn that died in the meantime is simply skipped and the one being acted
/// on is kept alive by its lock. ids are monotonic, so there is no ABA reuse.
private void snapshotConnIds(ref Vector!ulong outv) nothrow @trusted
{
    foreach (key, ref w; tConnById)
        if (key.length == ulong.sizeof)
            outv.put(*cast(const(ulong)*) key.ptr);
}

// --- CLIENT TRACKING (client-side caching invalidation) ---------------------
// Whoever OWNS a key knows who read it, and tells them when it changes:
//   * gInvalTable, on the key's shard: key -> {connections that read it}. A read
//     records there (a hopped one brings the connection's id, see HOP_TRACK); a
//     change tells each of them and drops the entry, as in Redis.
//   * BCAST connections read nothing first: the shards that have some are known to
//     every shard (tBcastShards), which sends them the keys it changes. Prefixes
//     are matched there.
// Every change goes through noteWrite and its kin, the same as for WATCH, and while
// nobody tracks it costs nothing: tTrackOn shares their one test (TRACK_BIT).
// A connection of another shard is told by a message (ShardMsg.track, TrackMsg); no
// memory is shared, and no sender waits. The message may overtake the reply that
// carried the old value: a connection in the middle of a chunk gets it behind the
// replies of that chunk (pendingInval), so it never keeps a value it was told of.
private Dict!Readers gInvalTable; // default mode: key -> who read it
private size_t tReadersTotal; // over all its keys
private size_t tPrefixesTotal; // of the BCAST connections of this shard

/// Who read one key: nearly always one connection, which takes no block of its own.
private struct Readers
{
    import emplace.smartptr : Uniq;

    private ulong first; // a tag, never 0
    private Uniq!(Dict!Unit) more;

    /// False: it was there.
    bool add(ulong tag) @nogc nothrow @trusted
    {
        if (first == tag)
            return false;
        if (first == 0)
        {
            first = tag;
            return true;
        }
        if (more.isNull)
            more = Uniq!(Dict!Unit).make();
        return more.get.set((cast(const(char)*)&tag)[0 .. ulong.sizeof], Unit());
    }

    size_t length() @nogc nothrow
    {
        return (first != 0) + (more.isNull ? 0 : more.get.length);
    }

    int opApply(scope int delegate(ulong tag) @nogc nothrow dg) @nogc nothrow @trusted
    {
        if (first != 0)
            if (auto r = dg(first))
                return r;
        if (!more.isNull)
            foreach (t, ref _; more.get)
                if (auto r = dg(*cast(const(ulong)*) t.ptr))
                    return r;
        return 0;
    }
}

unittest
{
    Readers r;
    assert(r.length == 0 && r.add(7) && !r.add(7) && r.length == 1);
    assert(r.add(9) && !r.add(9) && r.add(11) && r.length == 3);
    ulong sum;
    foreach (ulong t; r)
        sum += t;
    assert(sum == 27);
}
private Dict!Unit gBcastConns; // bcast mode: conn-id set of THIS shard
private bool tTrackOn; // changes are noted here for somebody
private bool tTrackPend; // something was noted: flushTracking has work
private bool tTrackAll; // ... every key (FLUSHALL)
private bool tBcastAny; // some shard (or this one) has BCAST connections
private bool[MAX_SHARDS] tBcastShards; // which
private shared int gTrackers, gBcasters; // of the whole server: when to stop

/// A connection as the shards know it: its id and its shard (the top byte).
private enum TRACK_SHARD = 56;
private enum ulong TRACK_ID = (1UL << TRACK_SHARD) - 1;
private enum ulong TRACK_READS = 1UL << 63; // in a hop only: record what it reads
static assert(MAX_SHARDS <= 128);

private enum TrackMsg : ubyte // [u8 this][u64 a][u64 writer]{[u32 length | EXPIRED][key]}
{
    keys, // to connection `a`: these changed
    all, // to connection `a`: everything did
    bcast, // to the BCAST connections of the shard
    relay, // from a tracker (tag `writer`) to its REDIRECT target `a`
    relayAll,
    lost, // tracker `a`: the REDIRECT target is gone
    find, // is connection `a` here? (answered)
    listen, // the sender has BCAST connections (answered)
    read, // the connection with the tag `a`, of the thread asked, read these
}

private enum uint EXPIRED = 1u << 31;

/// This side of the messages: the shard, or with the threads policy the thread.
private uint trackHere() @nogc nothrow
{
    import dreads.shard : tShard;

    return gThreadsPolicy ? tThread : tShard;
}

/// How many there are.
private uint trackSides() @nogc nothrow
{
    import dreads.shard : gShardCount;

    return gThreadsPolicy ? gConfig.threads : gShardCount;
}

// WITH THE THREADS POLICY any thread changes any key, so none owns the table: each has
// that of its own connections, and a change goes to every thread that has some that
// track (tBcastShards then says so for all of them, not BCAST ones only).
private bool tTrackHold; // one command for every partition is under way: told at its end
private ulong tTrackWriter; // who changed what was noted while a partition was held

private void trackStart() @nogc nothrow
{
    tTrackOn = true;
    tKeyWaiters |= TRACK_BIT;
}

/// Once a second: nobody tracks any more, on any shard.
private void trackTick() nothrow
{
    import core.atomic : atomicLoad;

    if (!tTrackOn)
        return;
    if (tBcastAny && atomicLoad(gThreadsPolicy ? gTrackers : gBcasters) == 0)
    {
        tBcastShards[] = false;
        tBcastAny = false;
    }
    if (atomicLoad(gTrackers) != 0)
        return trackTrim(100_000); // (a limit that was lowered)
    trackTableClear();
    tTrackOn = false;
    tKeyWaiters &= ~TRACK_BIT;
}

/// What a hop of this connection carries (0: nothing). Spends a CLIENT CACHING.
pragma(inline, false)
private ulong trackTag(ref Conn c) nothrow
{
    immutable t = c.id | (!c.trackBcast && trackShouldRecord(c) ? TRACK_READS : 0);
    c.trackCachingYes = false;
    return t;
}

/// Puts it behind the last section of `b`.
pragma(inline, false)
private void hopTrack(ref ByteBuffer b, ulong track, const ref RVal cmd, size_t raw) nothrow @trusted
{
    immutable size = 20 + cmd.arr.length * 8 + raw; // of the section, see appendHopCmd
    if (b.length < size || *cast(const(uint)*)(b.data.ptr + b.length - size) != size - 4)
        return; // (no memory for the section: it is not there)
    immutable at = b.length - size;
    b.append((cast(const(ubyte)*)&track)[0 .. 8]);
    auto sec = cast(uint*)(b.data.ptr + at);
    sec[0] += 8;
    sec[4] |= HOP_TRACK; // the packed word, see appendHopCmd
}

private ulong tHopTrack; // of the hopped command being served, if it carried one

private ulong takeHopTrack() @nogc nothrow
{
    immutable t = tHopTrack;
    tHopTrack = 0;
    return t;
}

/// `c` runs a script now: its permissions, its reads and writes, its count of commands. Nothing may wait
/// between this and the script.
private void scriptIsOf(ref Conn c) nothrow
{
    import dreads.acl : gAclActive;
    import dreads.scripting : gLuaPoolUp, gScriptCallerTrack, SCRIPT_NOBODY, scriptSetCallerCmds;
    import dreads.shard : tShard;

    scriptSetPendingUser(!gAclActive ? 0 : c.user is null ? SCRIPT_NOBODY : c.user.id);
    scriptSetCallerCmds(gLuaPoolUp ? &c.totCmds : null);
    gScriptCallerTrack = c.tracking ? trackTag(c) | cast(ulong) tShard << TRACK_SHARD : 0;
}

// What the AMQP skin tells the other shards (or threads) of queues and exchanges: how much this one told
// each, and how much of what each told it has been done, [from][to].
private ulong[MAX_SHARDS] tCtlTold;
private bool tCtlOpen; // told, and not yet seen to be done
private shared ulong[MAX_SHARDS][MAX_SHARDS] gCtlDone;

private void ctlDone(size_t from, size_t to) @trusted @nogc nothrow
{
    atomicStore!(MemoryOrder.rel)(gCtlDone[from][to], atomicLoad!(MemoryOrder.raw)(gCtlDone[from][to]) + 1); // (only `to` writes it)
}

private void ctlKnown() @trusted nothrow
{
    import core.time : MonoTime, msecs, seconds, usecs;
    import vibe.core.core : sleep;
    import dreads.shard : tShard;

    if (!tCtlOpen || Task.getThis() == tDrainer) // (who empties the lanes waits for nobody)
        return;
    immutable me = gThreadsPolicy ? tThread : tShard;
    immutable told = tCtlTold;
    immutable until = MonoTime.currTime + 5.seconds;
    uint turns;
    foreach (to, n; told)
        while (atomicLoad!(MemoryOrder.acq)(gCtlDone[me][to]) < n && MonoTime.currTime < until)
            try
            {
                if (++turns < 200)
                    yield();
                else
                    sleep(turns < 1000 ? 50.usecs : 1.msecs);
            }
            catch (Exception)
            {
            }
    if (told == tCtlTold) // (more may have been told while we waited)
        tCtlOpen = false;
}

private Task tDrainer; // the fiber that empties this shard's lanes
private bool tInDrain; // the fiber that empties this shard's lanes is at it
private ByteBuffer tLater; // {[Later][message]} a full lane refused
private bool tLaterRuns;

private struct Later
{
    uint length, dst, kind; // kind: ShardMsg, or TMsg between threads
    ulong meta;
    void* tag;
}

/// Never waits: the caller may be the one fiber that makes room for the others.
private void sendNoWait(uint dst, scope const(ubyte)[] m, uint kind, void* tag, ulong meta) nothrow @trusted
{
    import dreads.shard : shardTryEnqueue, shardWake;

    if (tLater.empty && !tLaterRuns)
    {
        if (gThreadsPolicy)
        {
            if (gThreadIn[dst].lanes[tThread].push(m, tag, meta, kind))
                return gThreadIn[dst].wake();
        }
        else if (shardTryEnqueue(dst, m, tag, meta, cast(ShardMsg) kind))
            return shardWake(dst);
    }
    const h = Later(cast(uint) m.length, dst, kind, meta, tag);
    tLater.append((cast(const(ubyte)*)&h)[0 .. h.sizeof]);
    tLater.append(m);
    if (tLaterRuns)
        return;
    tLaterRuns = true;
    try
        runTask(&sendLater);
    catch (Exception)
        assert(false, "no fiber for what a full lane refused");
}

private void sendLater() nothrow @trusted
{
    import core.stdc.string : memcpy;
    import dreads.shard : shardEnqueue, shardWake;

    while (!tLater.empty)
    {
        ByteBuffer now;
        now.append(tLater.data);
        tLater.clear();
        auto d = now.data;
        while (d.length)
        {
            Later h = void;
            memcpy(&h, d.ptr, h.sizeof);
            auto m = d[h.sizeof .. h.sizeof + h.length];
            if (gThreadsPolicy)
                threadPush(h.dst, m, h.tag, h.meta, cast(TMsg) h.kind);
            else
            {
                shardEnqueue(h.dst, m, h.tag, h.meta, cast(ShardMsg) h.kind);
                shardWake(h.dst);
            }
            d = d[h.sizeof + h.length .. $];
        }
    }
    tLaterRuns = false;
}

/// Who fills tLater faster than the others read waits here, unless others wait for it.
private void laterRoom() nothrow
{
    import core.time : msecs;
    import vibe.core.core : sleepUninterruptible;

    enum ENOUGH = 1 << 20;
    while (tLater.length > ENOUGH && !gThreadsPolicy /* threadSend waits by itself */ && !tInDrain && !tScriptHold && !tPropHold)
        sleepUninterruptible(1.msecs);
}

private void trackSend(uint dst, scope const(ubyte)[] m) nothrow @trusted
{
    import dreads.shard : tShard;

    if (gThreadsPolicy)
        sendNoWait(dst, m, TMsg.track, null, tThread);
    else
        sendNoWait(dst, m, ShardMsg.track, null, tShard);
}

private void trackHead(ref ByteBuffer m, TrackMsg kind, ulong a, ulong b) nothrow @trusted
{
    m.clear();
    m.appendByte(cast(char) kind);
    m.append((cast(const(ubyte)*)&a)[0 .. 8]);
    m.append((cast(const(ubyte)*)&b)[0 .. 8]);
}

private void trackKeys(ref ByteBuffer m, ref Dict!Unit keys) nothrow @trusted
{
    foreach (k, ref _; keys)
    {
        immutable uint n = cast(uint) k.length | (gExpireKeys.exists(k) ? EXPIRED : 0);
        m.append((cast(const(ubyte)*)&n)[0 .. 4]);
        m.append(k);
    }
}

/// A message from the tracking of another shard (`from`). Does not wait. True: `yes`
/// answers it.
private bool trackReceive(scope const(ubyte)[] p, uint from, out bool yes) nothrow @trusted
{
    if (p.length < 17)
        return false;
    immutable kind = cast(TrackMsg) p[0];
    immutable a = *cast(const(ulong)*)(p.ptr + 1), b = *cast(const(ulong)*)(p.ptr + 9);
    static Dict!Unit keys;
    keys.clear();
    for (auto d = p[17 .. $]; d.length >= 4;)
    {
        immutable n = *cast(const(uint)*) d.ptr;
        immutable size_t len = n & ~EXPIRED;
        if (len > d.length - 4)
            break;
        auto k = cast(const(char)[]) d[4 .. 4 + len];
        keys.set(k, Unit());
        if (n & EXPIRED)
            gExpireKeys.set(k, Unit());
        d = d[4 + len .. $];
    }
    scope (exit)
        gExpireKeys.clear();
    final switch (kind)
    {
    case TrackMsg.keys:
        deliverGroup(a, b, &keys, false);
        break;
    case TrackMsg.all:
        if (gThreadsPolicy)
            trackAllHere(b);
        else
            deliverGroup(a, b, null, false);
        break;
    case TrackMsg.bcast:
        if (gThreadsPolicy)
            trackKeysHere(b, keys);
        deliverBcast(b, keys);
        break;
    case TrackMsg.relay:
    case TrackMsg.relayAll:
        if (!trackPush(a, kind == TrackMsg.relay ? &keys : null))
        {
            ByteBuffer m;
            trackHead(m, TrackMsg.lost, b, 0);
            trackSend(from, m.data);
        }
        break;
    case TrackMsg.lost:
        {
            auto s = connById(a);
            if (!s.isNull)
                s.get().trackRedirBroken = true;
            break;
        }
    case TrackMsg.find:
        yes = !connById(a).isNull;
        return true;
    case TrackMsg.listen:
        tBcastShards[from] = tBcastAny = yes = true;
        trackStart();
        return true;
    case TrackMsg.read:
        trackStart();
        foreach (k, ref _; keys)
            trackReadKey(a, k);
        trackTrim(100);
        flushTracking(0);
        break;
    }
    return false;
}

/// Asks every other shard, and waits. The shard that said yes (-1: none).
private int trackAsk(TrackMsg kind, ulong a) nothrow
{
    import dreads.shard : tShard, ShardPending, acquireShardPending,
        releaseShardPending, shardEnqueue, shardWake, ShardMsg;

    if (!sharded())
        return -1;
    int found = -1;
    ByteBuffer m;
    trackHead(m, kind, a, 0);
    ShardPending*[MAX_SHARDS] pend;
    foreach (uint s; 0 .. trackSides())
    {
        if (s == trackHere())
            continue;
        pend[s] = acquireShardPending();
        if (gThreadsPolicy)
        {
            threadSend(s, m.data, cast(void*) pend[s], tThread, TMsg.track);
            continue;
        }
        shardEnqueue(s, m.data, cast(void*) pend[s], tShard, ShardMsg.track);
        shardWake(s);
    }
    foreach (uint s; 0 .. trackSides())
    {
        if (pend[s] is null)
            continue;
        awaitShardPending(pend[s]);
        if (pend[s].data.length && pend[s].data[0])
            found = cast(int) s;
        releaseShardPending(pend[s]);
    }
    return found;
}

// Pending invalidations of ONE command (so a client gets one message for it, one per
// prefix with BCAST), delivered by flushTracking at its end.
// NOBODY may wait between a change and its flushTracking: another connection's flush
// would take the change for its own (NOLOOP).
private Dict!(Dict!Unit) gPend; // tracker tag -> keys
private Dict!Unit gBcastPendingKeys;
// Keys changed by the SERVER (expiry, eviction): NOLOOP does not hold these back, even
// when the client wrote the key in the same command.
private Dict!Unit gExpireKeys;

private void trackTableClear() @nogc nothrow
{
    gInvalTable.clearShrink();
    tReadersTotal = 0;
}

/// Its readers' copies are stale now: they are noted for flushTracking, and forgotten.
private void trackForget(scope const(char)[] key) @nogc nothrow @trusted
{
    if (auto set = gInvalTable.get(key))
    {
        foreach (ulong t; *set)
        {
            auto tag = (cast(const(char)*)&t)[0 .. ulong.sizeof];
            auto keys = gPend.get(tag);
            if (keys is null)
            {
                gPend.set(tag, Dict!Unit.init);
                keys = gPend.get(tag);
            }
            keys.set(key, Unit()); // the table owns its copy
        }
        tReadersTotal -= set.length;
        gInvalTable.remove(key);
        tTrackPend = true;
    }
}

/// How many keys this side's table may hold (tracking-table-max-keys is for all).
private size_t trackLimit() @nogc nothrow
{
    import dreads.shard : gShardCount;

    immutable max = gConfig.trackingTableMaxKeys;
    if (max <= 0)
        return size_t.max;
    immutable n = gThreadsPolicy ? gConfig.threads : sharded() ? gShardCount : 1;
    return max < n ? 1 : cast(size_t) max / n;
}

/// The table is over its limit: forget keys at random, at most `most`, telling who read
/// them as if they had changed. The caller flushes.
pragma(inline, false)
private void trackTrim(size_t most) @nogc nothrow @trusted
{
    import dreads.rand : randBelow;

    immutable limit = trackLimit();
    if (gInvalTable.length <= limit)
        return;
    for (; most != 0 && gInvalTable.length > limit; --most)
    {
        auto i = randBelow(gInvalTable.capacity);
        while (!gInvalTable.slotLive(i))
            if (++i == gInvalTable.capacity)
                i = 0;
        trackForgetTold(gInvalTable.keyAt(i));
    }
    // all but empty after the limit was lowered: the search above would walk forever
    if (gInvalTable.capacity > 1024 && gInvalTable.length < gInvalTable.capacity / 32)
    {
        import core.lifetime : move;

        Dict!Readers small;
        foreach (k, ref r; gInvalTable)
            small.set(k, move(r));
        gInvalTable = move(small);
    }
}

/// Forget a key nobody wrote: NOLOOP does not hold this back.
private void trackForgetTold(scope const(char)[] key) @nogc nothrow
{
    gExpireKeys.set(key, Unit());
    trackForget(key);
}

/// `key` changed: who is to be told. Only notes it.
private void trackInvalidateKey(scope const(char)[] key) @nogc nothrow @trusted
{
    if (!gThreadsPolicy) // (there any thread's table may have it: see trackKeysHere)
        trackForget(key);
    if (gThreadsPolicy || tBcastAny)
    {
        gBcastPendingKeys.set(key, Unit());
        tTrackPend = true;
    }
}

private void trackServerChange(scope const(char)[] key) @nogc nothrow
{
    trackInvalidateKey(key);
    if (tTrackPend)
        gExpireKeys.set(key, Unit());
}

/// The keys a command that ran may have changed.
pragma(inline, false)
private void trackTouchCmd(scope const(RVal)[] arr) nothrow @trusted
{
    if (arr.length == 0)
        return;
    auto op = arr[0].str;
    if (op.length >= 4 && (eqICDebug(op[0 .. 4], "EVAL") || eqICDebug(op[0 .. 4], "FCAL")))
        return; // each write of a script was noted by itself
    immutable every = eqICDebug(op, "FLUSHALL") || eqICDebug(op, "FLUSHDB") || eqICDebug(op, "SWAPDB");
    keysWritten!(trackInvalidateKey, () {
        if (every)
            tTrackAll = tTrackPend = true;
    })(arr);
}

/// The invalidation of `keys` (null: of everything), as the target's protocol has it: a
/// push, or for a RESP2 redirection connection a message on __redis__:invalidate.
private void buildInvalFrame(ref ByteBuffer o, bool resp3, Dict!Unit* keys) nothrow @trusted
{
    if (resp3)
    {
        o.append(">2\r\n");
        repBulk(o, "invalidate");
    }
    else
    {
        o.append("*3\r\n");
        repBulk(o, "message");
        repBulk(o, "__redis__:invalidate");
    }
    if (keys is null)
    {
        o.append(resp3 ? "_\r\n" : "*-1\r\n");
        return;
    }
    repArrayHeader(o, keys.length);
    foreach (k, ref _; *keys)
        repBulk(o, k);
}

/// To connection `id` of this shard, behind the replies it waits for. False: gone.
private bool trackPush(ulong id, Dict!Unit* keys, bool own = false) nothrow @trusted
{
    auto s = connById(id);
    if (s.isNull)
        return false;
    auto t = &s.get();
    if (!t.subMode) // (a redirect target that has not subscribed; RESP2 without one)
        return true;
    // (it may have been RESP3, or subscribed, before)
    if (!t.resp3 && (t.trackRedir == 0 && t.tracking || t.sub.subCount + t.shardSub.subCount == 0))
        return true;
    // (a blocked one has only the reply of its own command to come; but in EXEC that is part of a reply)
    if (t.inChunk && (own || !t.blocked || t.inExec))
    {
        buildInvalFrame(t.pendingInval, t.resp3, keys);
        if (expect(t.pendingInval.length >= gOutFloor, false))
            cast(void) outOver(t, t.pendingInval.length);
        return true;
    }
    static ByteBuffer fb;
    fb.clear();
    buildInvalFrame(fb, t.resp3, keys);
    auto m = rcFromBytes(fb.data);
    outPush(t, m);
    rcRelease(m);
    return true;
}

/// Tell tracker `id` of this shard about `keys` (null: everything), changed by `writer`.
/// `bcast`: how they were found; a connection that changed its mode since is not told.
private void deliverGroup(ulong id, ulong writer, Dict!Unit* keys, bool bcast) nothrow @trusted
{
    auto s = connById(id);
    if (s.isNull)
        return;
    auto tc = &s.get();
    if (!tc.tracking || (keys !is null && tc.trackBcast != bcast))
        return;
    if (tc.trackNoloop && id == writer)
    {
        if (keys is null)
            return;
        static Dict!Unit kept;
        kept.clear();
        foreach (k, ref _; *keys)
            if (gExpireKeys.exists(k))
                kept.set(k, Unit());
        if (kept.length == 0)
            return;
        keys = &kept;
    }
    if (tc.trackRedir == 0)
    {
        cast(void) trackPush(id, keys, id == writer);
        return;
    }
    if (tc.trackRedirShard == trackHere())
    {
        if (!trackPush(tc.trackRedir, keys))
            tc.trackRedirBroken = true;
        return;
    }
    ByteBuffer m;
    trackHead(m, keys is null ? TrackMsg.relayAll : TrackMsg.relay, tc.trackRedir, id);
    if (keys !is null)
        trackKeys(m, *keys);
    trackSend(tc.trackRedirShard, m.data);
}

/// The keys of `d`, good until it changes. (Its own walk takes @nogc code only.)
private void keysOf(D)(ref D d, ref Vector!(const(char)[]) o) @nogc nothrow @trusted
{
    o.clear();
    foreach (k, ref _; d)
        o.put(k);
}

/// The BCAST connections of this shard: one message for each prefix that matched.
private void deliverBcast(ulong writer, ref Dict!Unit keys) nothrow @trusted
{
    if (gBcastConns.length == 0)
        return;
    static Dict!(Dict!Unit) groups;
    static Vector!(const(char)[]) conns, names;
    keysOf(gBcastConns, conns);
    foreach (idk; conns[])
    {
        if (idk.length != ulong.sizeof)
            continue;
        immutable id = *cast(const(ulong)*) idk.ptr;
        auto s = connById(id);
        if (s.isNull || !s.get().tracking || !s.get().trackBcast)
            continue;
        groups.clear();
        foreach (pfx, ref _; s.get().trackPrefixes)
            foreach (k, ref _2; keys)
            {
                if (k.length < pfx.length || k[0 .. pfx.length] != pfx)
                    continue;
                auto g = groups.get(pfx);
                if (g is null)
                {
                    groups.set(pfx, Dict!Unit.init);
                    g = groups.get(pfx);
                }
                g.set(k, Unit());
            }
        keysOf(groups, names);
        foreach (gn; names[])
            deliverGroup(id, writer, groups.get(gn), true);
    }
    groups.clear();
}

/// Tell whoever is to be told of the changes noted, made by connection `writer` (0: by
/// none that tracks). Where a command that changed something ends. Never waits.
pragma(inline, true)
private void flushTracking(ulong writer) nothrow
{
    if (expect(tTrackPend, false))
    {
        if (gThreadsPolicy && (tInPart || tOuter != 0))
            tTrackWriter = writer; // sending may wait: not with a partition held
        else
            flushTrackingSlow(writer);
    }
}

/// Threads policy: the partitions were let go.
pragma(inline, true)
private void trackAfterPart() nothrow
{
    if (expect(tTrackPend, false) && !tTrackHold && tOuter == 0)
        flushTrackingSlow(tTrackWriter);
}

/// Every key is gone: this side's connections that track are told.
private void trackAllHere(ulong writer) nothrow
{
    Vector!ulong ids;
    snapshotConnIds(ids);
    foreach (id; ids[])
        deliverGroup(id, writer, null, false);
    trackTableClear();
}

/// Threads policy: `keys` changed; those of this thread's connections that read them.
private void trackKeysHere(ulong writer, ref Dict!Unit keys) nothrow
{
    foreach (k, ref _; keys)
        trackForget(k);
    trackPendHere(writer);
}

/// Threads policy: what trackForget noted; all of it is for this thread's connections.
private void trackPendHere(ulong writer) nothrow @trusted
{
    static Vector!(const(char)[]) tags;
    if (gPend.length == 0)
        return;
    keysOf(gPend, tags);
    foreach (tag; tags[])
        deliverGroup(*cast(const(ulong)*) tag.ptr & TRACK_ID, writer, gPend.get(tag), false);
    gPend.clear();
}

/// flushTracking with the threads policy: to every thread with connections that track.
private void flushTrackingThreads(ulong writer) nothrow @trusted
{
    import core.atomic : atomicLoad;

    ByteBuffer m;
    immutable all = tTrackAll;
    tTrackAll = false;
    if (atomicLoad(gTrackers) == 0)
        trackTick(); // nobody left
    else
    {
        if (all)
        {
            trackHead(m, TrackMsg.all, 0, writer);
            foreach (uint d; 0 .. trackSides())
                if (d != tThread && tBcastShards[d])
                    trackSend(d, m.data);
            trackAllHere(writer);
        }
        if (gBcastPendingKeys.length)
        {
            trackHead(m, TrackMsg.bcast, 0, writer);
            trackKeys(m, gBcastPendingKeys);
            foreach (uint d; 0 .. trackSides())
                if (d != tThread && tBcastShards[d])
                    trackSend(d, m.data);
            trackKeysHere(writer, gBcastPendingKeys);
            deliverBcast(writer, gBcastPendingKeys);
        }
    }
    trackPendHere(writer); // forgotten for the table's limit
    gBcastPendingKeys.clear();
    gExpireKeys.clear();
}

pragma(inline, false)
private void flushTrackingSlow(ulong writer) nothrow @trusted
{
    import dreads.shard : gShardCount, tShard;

    static ByteBuffer m;
    static Vector!(const(char)[]) tags;
    tTrackPend = false;
    tTrackWriter = 0;
    if (gThreadsPolicy)
        return flushTrackingThreads(writer);
    if (tTrackAll)
    {
        // each shard does this: its own connections, and those that read here
        tTrackAll = false;
        Vector!ulong ids;
        snapshotConnIds(ids);
        foreach (id; ids[])
            deliverGroup(id, writer, null, false);
        if (sharded())
        {
            Dict!Unit far;
            foreach (_, ref set; gInvalTable)
                foreach (ulong t; set)
                    if (t >> TRACK_SHARD != tShard)
                        far.set((cast(const(char)*)&t)[0 .. ulong.sizeof], Unit());
            keysOf(far, tags);
            foreach (tag; tags[])
            {
                immutable t = *cast(const(ulong)*) tag.ptr;
                trackHead(m, TrackMsg.all, t & TRACK_ID, writer);
                trackSend(cast(uint)(t >> TRACK_SHARD), m.data);
            }
        }
        trackTableClear();
    }
    if (gPend.length)
    {
        keysOf(gPend, tags);
        foreach (tag; tags[])
        {
            immutable t = *cast(const(ulong)*) tag.ptr;
            auto keys = gPend.get(tag);
            if (t >> TRACK_SHARD == tShard)
            {
                deliverGroup(t & TRACK_ID, writer, keys, false);
                continue;
            }
            trackHead(m, TrackMsg.keys, t & TRACK_ID, writer);
            trackKeys(m, *keys);
            trackSend(cast(uint)(t >> TRACK_SHARD), m.data);
        }
        gPend.clear();
    }
    if (gBcastPendingKeys.length)
    {
        deliverBcast(writer, gBcastPendingKeys);
        if (sharded())
        {
            trackHead(m, TrackMsg.bcast, 0, writer);
            trackKeys(m, gBcastPendingKeys);
            foreach (uint d; 0 .. gShardCount)
                if (d != tShard && tBcastShards[d])
                    trackSend(d, m.data);
        }
        gBcastPendingKeys.clear();
    }
    gExpireKeys.clear();
}

// Turn tracking OFF for `c`, releasing its registry membership and prefixes.
private void trackDisable(ref Conn c) nothrow
{
    import core.atomic : atomicOp;

    if (!c.tracking)
        return;
    c.tracking = false;
    atomicOp!"-="(gTrackers, 1);
    if (c.trackBcast)
        atomicOp!"-="(gBcasters, 1);
    gBcastConns.remove(connIdKey(c.id));
    c.trackBcast = c.trackOptin = c.trackOptout = c.trackNoloop = false;
    c.trackCachingYes = false;
    c.trackRedir = 0;
    c.trackRedirBroken = false;
    tPrefixesTotal -= c.trackPrefixes.length;
    c.trackPrefixes.clearShrink(); // the conn lives on (tracking off) — reset, not delete
    // Stale ids may linger in gInvalTable key-sets; they resolve to no/again-non-
    // tracking conns on delivery and are dropped when the key is next written, so
    // a full O(table) sweep here is unnecessary (delivery re-checks .tracking).
}

// Whether a read by `c` should record its keys (OPTIN/OPTOUT gate the default).
private bool trackShouldRecord(ref Conn c) nothrow
{
    if (c.trackOptin)
        return c.trackCachingYes; // OPTIN: only right after CLIENT CACHING YES
    if (c.trackOptout)
        return !c.trackCachingYes; // OPTOUT: always, unless CLIENT CACHING NO
    return true; // default mode records every read
}

/// This shard's keys a read of the connection `tag` (its shard on top) was about:
/// told when they change.
pragma(inline, false)
private void trackRead(ulong tag, scope const(RVal)[] arr) nothrow @trusted
{
    import core.atomic : atomicLoad, MemoryOrder;

    char[32] lc = void;
    if (arr.length == 0 || arr[0].str.length > lc.length)
        return;
    foreach (i, ch; arr[0].str)
        lc[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    trackStart();
    forEachCommandKey!((scope const(char)[] key, bool nr, bool) @nogc nothrow @trusted {
        if (nr)
            trackReadKey(tag, key);
        return true;
    })(cast(const(char)[]) lc[0 .. arr[0].str.length], arr);
    trackTrim(100);
}

private void trackReadKey(ulong tag, scope const(char)[] key) @nogc nothrow @trusted
{
    auto readers = gInvalTable.emplace(key);
    if (!readers.add(tag))
        return;
    ++tReadersTotal;
    // most of them left since: forget all, who is still here reads it again
    if (readers.length > 64 && readers.length > 2 * atomicLoad!(MemoryOrder.raw)(gTrackers))
        trackForgetTold(key);
}

/// Threads policy: a script read for the connection `tag`. With raft the main thread serves every script,
/// but the table with what a connection read is that of its own thread, which is told. Whoever changes
/// the key later is the main thread too: that message comes behind this one.
private void trackScriptRead(ulong tag, scope const(RVal)[] arr) nothrow @trusted
{
    immutable side = cast(uint)(tag >> TRACK_SHARD);
    if (side == tThread)
        return trackRead(tag, arr);
    char[32] lc = void;
    if (arr.length == 0 || arr[0].str.length > lc.length)
        return;
    foreach (i, ch; arr[0].str)
        lc[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    static ByteBuffer m; // TLS: nothing yields before it is copied
    trackHead(m, TrackMsg.read, tag, 0);
    forEachCommandKey!((scope const(char)[] key, bool nr, bool) @nogc nothrow @trusted {
        immutable uint n = cast(uint) key.length;
        if (nr)
        {
            m.append((cast(const(ubyte)*)&n)[0 .. 4]);
            m.append(key);
        }
        return true;
    })(cast(const(char)[]) lc[0 .. arr[0].str.length], arr);
    if (m.length > 17) // the head alone: it has no keys
        trackSend(side, m.data);
}

/// INFO: this side's share.
package void trackInfo(out long clients, out size_t keys, out size_t readers, out size_t prefixes) @nogc nothrow @trusted
{
    import core.atomic : atomicLoad;

    clients = atomicLoad(gTrackers);
    keys = gInvalTable.length;
    readers = tReadersTotal;
    prefixes = tPrefixesTotal;
}

// --- blocked-client FIFO registry (BLPOP family) ----------------------------
// Per-(db,key) FIFO deque of waiting connections. A blocked call registers ONE
// entry per key it waits on (wait-on-any: its single event joins N keys); a
// producer wakes ONLY the live front of a touched key (FIFO for free — no race,
// no gating). Single event-loop thread ⇒ no locking. Entries carry the
// connection's per-block generation; a returned/re-blocking/dead connection's
// entries mismatch and are trimmed lazily from the deque front. See the
// `event-driven` skill. XREAD BLOCK is deliberately NOT here (fan-out).
private struct BWEntry
{
    Conn* c;
    uint gen; // the c.bwGen at register time; != c.bwGen ⇒ stale, trim
}

private struct WaiterQ
{
    import emplace.deque : Deque;

    Deque!BWEntry q;

    void push(Conn* c, uint gen) nothrow @trusted
    {
        q.pushBack(BWEntry(c, gen));
    }

    // Trim stale/dead entries off the front; is a live one left?
    bool empty() nothrow @trusted
    {
        while (!q.empty)
        {
            auto e = q.front;
            if (e.c !is null && e.c.bwGen == e.gen && connAlive(e.c))
                return false;
            q.popFront();
        }
        return true;
    }

    // The first live one that waits for a `kind` and is content with `items`, or null.
    Conn* front(ObjType kind, size_t items) nothrow @trusted
    {
        Conn* got;
        if (!empty)
            first(1, items, kind, (Conn* w) nothrow { got = w; return false; });
        return got;
    }

    // Visit the first `n` live waiters for a `kind`, content with `items`, in order, until `dg` says stop.
    void first(size_t n, size_t items, ObjType kind, scope bool delegate(Conn*) nothrow dg) nothrow @trusted
    {
        foreach (i; 0 .. q.length)
        {
            auto e = q[i];
            if (e.c is null || e.c.bwGen != e.gen || e.c.waitsFor != kind || e.c.waitsMany > items || !connAlive(e.c))
                continue;
            if (n-- == 0 || !dg(e.c))
                return;
        }
    }

    // Drop every entry for `c` (order-preserving rotate). O(len), on conn death.
    void removeConn(Conn* c) nothrow @trusted
    {
        immutable n = q.length;
        foreach (_; 0 .. n)
        {
            auto e = q.front;
            q.popFront();
            if (e.c !is c)
                q.pushBack(e);
        }
    }
}

// THREAD-LOCAL (share-nothing rule): blocking is v1 same-shard — each shard
// parks/wakes its own conns against its own keyspace writes (a __gshared Dict
// here is the same rehash double-free class as the conn registry was).
private Dict!WaiterQ[NUM_DBS] gWaiters;

// Fibers of THIS thread parked on gKeyActivity (the XREAD fan-out wait).
// waitForActivity brackets it; the write-tails consult it so a write emits the
// broadcast event ONLY when someone is actually parked — vibe's emit is not
// free and this runs per WRITE (event-driven rule: only wake live waiters).
// Safe on the cooperative loop: a waiter increments BEFORE its wait with no
// yield in between, so a same-thread write can never miss a registered waiter.
private int tKeyWaiters; // | WATCH_BIT, TRACK_BIT while changes are noted for WATCH, CLIENT TRACKING
private enum int WATCH_BIT = 1 << 30;
private enum int TRACK_BIT = 1 << 29;

// The gated XREAD fan-out wake (see tKeyWaiters).
private void wakeKeyActivity() nothrow
{
    if (tKeyWaiters & ~(WATCH_BIT | TRACK_BIT))
        wakeStreams();
}

private int tStreamParked, tStreamWoken; // of the first, those told to look that have not yet

private void wakeStreams() nothrow
{
    tStreamWoken = tStreamParked;
    cast(void) gKeyActivity.emit();
}

/// Who is told goes to its place in the line again when its fiber runs. One who comes in between
/// would be ahead of them all: it goes after them.
private void afterTheWoken(ref Conn c) nothrow
{
    import vibe.core.core : yield;

    if (tStreamWoken == 0)
        return;
    immutable parked = partPark(); // threads policy: never wait with the partition held
    try
        while (tStreamWoken != 0)
            yield();
    catch (Exception)
    {
    }
    partUnpark(parked);
    gRespProto = c.resp3 ? 3 : 2;
}

// The 16 logical databases THIS thread owns: its shard's partition under
// sharding, the classic gDbs otherwise. The maintenance sweeps (active expire,
// eviction) iterate this — sweeping gDbs under sharding touches keyspaces that
// hold no data (and another shard's keys would never be reaped/evicted).
private Keyspace[] myDbSlice() nothrow @trusted
{
    import dreads.shard : gShardKs, tShard;

    return sharded() ? gShardKs[tShard * NUM_DBS .. (tShard + 1) * NUM_DBS] : gDbs[];
}

// Is the connection still usable to receive a wakeup? (peer may have vanished
// while its fiber was parked — never fire at a dead conn.)
private bool connAlive(Conn* c) nothrow
{
    if (c is null)
        return false;
    if (c.remoteBlock) // synthetic (no socket): alive until the requester cancels
    {
        import core.atomic : atomicLoad;

        return atomicLoad(c.remotePend.cancel) == 0;
    }
    try
        return c.tcp.connected;
    catch (Exception)
        return false;
}

// Non-consuming EOF probe for a parked blocked fiber. `tcp.connected` stays true
// after the peer's FIN until we actually read the EOF, so it can't tell a live
// idle client from a vanished one. waitForDataEx with a zero timeout returns the
// socket's current read state WITHOUT consuming: noMoreData ⇒ the peer closed
// (the event loop already processed the FD's EOF while we yielded); timeout ⇒
// alive but idle; dataAvailable ⇒ alive with buffered input (a pipelined command
// left for the serve loop to handle after the block ends — NOT consumed here).
private bool peerGone(Conn* c) nothrow
{
    import core.time : Duration;
    import vibe.core.net : WaitForDataStatus;

    if (c is null)
        return true;
    if (c.remoteBlock) // synthetic: "peer gone" = the requester flagged a disconnect
    {
        import core.atomic : atomicLoad;

        return atomicLoad(c.remotePend.cancel) == 1;
    }
    try
    {
        if (!c.tcp.connected)
            return true;
        return c.tcp.waitForDataEx(Duration.zero) == WaitForDataStatus.noMoreData;
    }
    catch (Exception)
        return true;
}

/// One who waits for a stream, on its own stack: INFO counts the keys.
private struct StreamWait
{
    StreamWait* prev, next;
    const(RVal)[] keys;
    int db;
    bool group; // told when the key goes too
    ulong id; // of the connection, 0: not one of this thread
}

private StreamWait* tStreamWaits;
private bool tStreamWatch; // it runs

/// Who waits for a stream does not read its socket, and looking each on its own tick would change their
/// order: one for all of the thread sees who is gone, as long as somebody waits.
private void streamWatch() nothrow
{
    import core.time : msecs;
    import vibe.core.core : sleepUninterruptible;

    enum AT_ONCE = 500;
    Vector!ulong ids;
    size_t from;
    while (tStreamWaits !is null)
    {
        sleepUninterruptible(msecs(BLOCK_POLL_MS));
        ids.clear();
        for (auto w = tStreamWaits; w !is null; w = w.next)
            if (w.id != 0)
                ids.put(w.id);
        bool any;
        foreach (i; 0 .. ids.length < AT_ONCE ? ids.length : AT_ONCE)
        {
            auto s = connById(ids[(from + i) % ids.length]);
            if (s.isNull)
                continue;
            auto c = &s.get();
            if (c.streamWait && c.unblockReq == 0 && peerGone(c))
            {
                c.unblockReq = 3;
                any = true;
            }
        }
        from += AT_ONCE;
        if (any)
            wakeStreams();
    }
    tStreamWatch = false;
}

/// How many keys the blocked clients of this thread wait for, and how many of them
/// would wake somebody by going away.
private void blockingKeys(out long total, out long onNoKey) nothrow @nogc @trusted
{
    import emplace.hashmap : HashSet;

    HashSet all, groups;
    ByteBuffer k;
    const(char)[] named(int db, scope const(char)[] key) nothrow @nogc
    {
        k.clear();
        k.appendByte(cast(ubyte) db);
        k.append(key);
        return cast(const(char)[]) k.data;
    }

    foreach (db; 0 .. NUM_DBS)
        foreach (i; 0 .. gWaiters[db].capacity)
            if (gWaiters[db].slotLive(i))
                foreach (j; 0 .. gWaiters[db].valAt(i).q.length)
                {
                    auto e = gWaiters[db].valAt(i).q[j];
                    if (e.c !is null && e.c.bwGen == e.gen)
                    {
                        all.add(named(db, gWaiters[db].keyAt(i)));
                        break;
                    }
                }
    for (auto w = tStreamWaits; w !is null; w = w.next)
        foreach (ref a; w.keys)
        {
            all.add(named(w.db, a.str));
            if (w.group)
                groups.add(named(w.db, a.str));
        }
    total = all.length;
    onNoKey = groups.length;
}

private WaiterQ* waitQ(int db, scope const(char)[] key, bool create) nothrow @trusted
{
    auto p = gWaiters[db].get(key);
    if (p is null && create)
    {
        gWaiters[db].set(key, WaiterQ.init);
        p = gWaiters[db].get(key);
    }
    return p;
}

// Register `c` as a waiter on each key (dedup) for a fresh block. Bumps the
// connection's generation so any lingering entries from a previous block become
// stale (trimmed lazily). Call once, at the start of blocking.
private void waitRegister(int db, scope const(RVal)[] keys, ObjType kind, Conn* c, size_t many = 1) nothrow @trusted
{
    c.waitsFor = kind;
    c.waitsMany = many;
    c.bwGen++;
    foreach (i, ref k; keys)
    {
        bool dup = false;
        foreach (j; 0 .. i)
            if (keys[j].str == k.str)
            {
                dup = true;
                break;
            }
        if (dup)
            continue;
        waitQ(db, k.str, true).push(c, c.bwGen);
    }
}

// End of a block: invalidate this block's entries (stale gen ⇒ front-trimmed).
private void waitFinish(Conn* c) nothrow
{
    c.bwGen++;
}

// Remove a dying connection from every waiter deque (no dangling Conn* after the
// serveClient stack frame is freed). Called from connection teardown.
private void waitPurgeConn(Conn* c) nothrow @trusted
{
    if (c.bwGen == 0)
        return; // it never waited
    c.bwGen++;
    foreach (db; 0 .. NUM_DBS)
        if (gWaiters[db].length)
            foreach (i; 0 .. gWaiters[db].capacity)
                if (gWaiters[db].slotLive(i))
                    gWaiters[db].valAt(i).removeConn(c);
}

// Wake EVERY live block-waiter on this shard (blockKick: a cancel must be
// observed now, not at the next poll tick). Rotates each deque in place, so
// FIFO order is untouched; spurious wakes are safe (see the kick handler).
private void wakeAllBlockWaiters() nothrow @trusted
{
    foreach (db; 0 .. NUM_DBS)
    {
        if (gWaiters[db].length == 0)
            continue;
        foreach (i; 0 .. gWaiters[db].capacity)
        {
            if (!gWaiters[db].slotLive(i))
                continue;
            auto wq = gWaiters[db].valAt(i);
            foreach (_; 0 .. wq.q.length)
            {
                auto e = wq.q.front;
                wq.q.popFront();
                if (e.c !is null && e.c.bwGen == e.gen && e.c.blockEvtInit)
                    e.c.blockEvt.emit();
                wq.q.pushBack(e);
            }
        }
    }
}

// Wake the live front waiter of `key` (posts the wake; the fiber resumes in loop
// context and re-verifies via lookup). Front-trims stale/dead first.
private void signalKey(int db, scope const(char)[] key, ObjType kind, size_t items) nothrow @trusted
{
    auto p = gWaiters[db].get(key);
    if (p is null)
        return;
    auto c = p.front(kind, items);
    if (c is null)
        return;
    if (c.blockEvtInit)
        c.blockEvt.emit();
}

// FIFO fairness gate. True when `key` already has a live blocked waiter ahead of
// `c` — so `c` must NOT serve the key inline, but queue behind. This is what makes
// a pipelined `LPUSH k v` + `BLPOP k 0` on one connection hand the value to the
// client that blocked FIRST: fibers are cooperative, so the earlier waiter's fiber
// hasn't resumed between the two pipelined commands, and without this gate the
// second command would steal the value it just pushed. The woken front waiter, by
// contrast, IS the front (or the deque is empty), so it serves normally.
private bool keyHeldByOther(ref Keyspace ks, scope const(char)[] key, ObjType kind, Conn* c) nothrow @trusted
{
    auto p = gWaiters[ks.db].get(key);
    if (p is null)
        return false;
    auto o = ks.lookup(key);
    if (o is null || o.type != kind)
        return false; // (there is nothing to take before one's turn)
    auto f = p.front(kind, o.containerLen);
    return f !is null && f !is c;
}

// Under raft a pop takes a trip through the log, so one at a time would make a
// queue as slow as the trip. As many waiters as there are items go at once; the
// log keeps their order, and one that finds nothing waits again. This tells
// whether `c` is among the first `items` waiters of `key` and those before it
// have asked (one of them may come late: it was looking whether its peer is there).
private bool mayAsk(int db, scope const(char)[] key, Conn* c, size_t items) nothrow @trusted
{
    auto p = gWaiters[db].get(key);
    if (p is null)
        return true;
    bool mine = false;
    p.first(items, items, c.waitsFor, (Conn* w) nothrow {
        mine = w is c;
        if (!mine && !w.popSent)
        {
            w.popAwaited = true;
            return false;
        }
        return !mine;
    });
    return mine;
}

// After a write, wake the front of the waited keys that now hold data. Guarded
// by the blocked-client count so the no-blocker common path is free.
@hotText
private void signalReadyKeys(int db, ref Keyspace ks) nothrow @trusted
{
    if (somebodyWaits && gWaiters[db].length)
        wakeAnyKey(db, ks);
}

/// The same after `cmd` alone: only who waits for a key it wrote.
pragma(inline, true)
private void signalWritten(int db, ref Keyspace ks, const ref RVal cmd) nothrow @trusted
{
    if (somebodyWaits)
        wakeAfter(db, ks, cmd);
}

pragma(inline, false)
private void wakeAfter(int db, ref Keyspace ks, const ref RVal cmd) nothrow @trusted
{
    if (gWaiters[db].length)
        wakeWritten(db, ks, cmd);
    signalElsewhere(db, cmd);
}

/// And in the other databases, for the commands that write there: MOVE, COPY ... DB, SWAPDB.
pragma(inline, true)
private void signalElsewhere(int db, const ref RVal cmd) nothrow @trusted
{
    auto name = cmd.arr[0].str;
    if (name.length == 4 && ((name[0] | 0x20) == 'm' || (name[0] | 0x20) == 'c') || name.length == 6 && (name[0] | 0x20) == 's')
        wakeElsewhere(db, cmd.arr);
}

pragma(inline, false)
private void wakeElsewhere(int from, scope const(RVal)[] arr) nothrow @trusted
{
    immutable all = eqICDebug(arr[0].str, "SWAPDB");
    const(char)[] key;
    if (eqICDebug(arr[0].str, "MOVE") && arr.length > 1)
        key = arr[1].str;
    else if (eqICDebug(arr[0].str, "COPY") && arr.length > 2)
        key = arr[2].str;
    else if (!all)
        return;
    foreach (db; 0 .. NUM_DBS)
        if (db != from && gWaiters[db].length)
            wakeIn(db, all ? null : key, all);
}

/// Who waits for `key`, or for any, in a database that need not be the one being served.
private void wakeIn(int db, scope const(char)[] key, bool any) nothrow @trusted
{
    import dreads.notify : gNotifyDb;

    immutable was = gNotifyDb;
    scope (exit)
        gNotifyDb = was;
    gNotifyDb = cast(typeof(gNotifyDb)) db; // (looking a key up may find it expired)
    auto ks = sharded() ? myKeyspace2(db) : &gDbs[db];
    if (any)
        wakeAnyKey(db, *ks);
    else
        wakeKey(db, *ks, key);
}

/// After a script or a transaction, which may have written to any database.
private void signalAllDbs() nothrow @trusted
{
    if (somebodyWaits)
        foreach (db; 0 .. NUM_DBS)
            if (gWaiters[db].length)
                wakeIn(db, null, true);
}

pragma(inline, true)
private bool somebodyWaits() nothrow @trusted
{
    import core.atomic : atomicLoad, MemoryOrder;
    import dreads.obj : gBlockedClients;

    return atomicLoad!(MemoryOrder.raw)(gBlockedClients) != 0;
}

pragma(inline, false)
private void wakeAnyKey(int db, ref Keyspace ks) nothrow @trusted
{
    foreach (i; 0 .. gWaiters[db].capacity) // (nothing is added meanwhile, and what is removed leaves its slot)
        if (gWaiters[db].slotLive(i))
            wakeKey(db, ks, gWaiters[db].keyAt(i));
}

pragma(inline, false)
private void wakeWritten(int db, ref Keyspace ks, const ref RVal cmd) nothrow @trusted
{
    if (gWaiters[db].length <= 4) // (less than to find out what it wrote)
        return wakeAnyKey(db, ks);
    static const(char)[][64] keys;
    static size_t n;
    n = 0;
    keysWritten!((scope const(char)[] key) @nogc nothrow @trusted {
        if (n < keys.length)
            keys[n] = key;
        n++;
    }, () @nogc nothrow @trusted { n = size_t.max; })(cmd.arr);
    if (n > keys.length)
        return wakeAnyKey(db, ks);
    foreach (key; keys[0 .. n])
        wakeKey(db, ks, key);
}

/// `key` holds something: who waits for it first is woken. An entry nobody waits in goes.
private void wakeKey(int db, ref Keyspace ks, scope const(char)[] key) nothrow @trusted
{
    import dreads.obj : ObjType;

    auto p = gWaiters[db].get(key);
    if (p is null)
        return;
    auto o = ks.lookup(key);
    if (o !is null && o.type != ObjType.str && o.containerLen > 0)
    {
        if (gReplicator is null)
            signalKey(db, key, o.type, o.containerLen);
        else
            p.first(o.containerLen, o.containerLen, o.type, (Conn* w) nothrow {
                if (w.blockEvtInit)
                    w.blockEvt.emit();
                return true;
            });
    }
    else if (p.empty)
        gWaiters[db].remove(key);
}

/// `c` waits no more for `keys`: who is next in each is told of what is left there. `moved`: a
/// key it moved something to.
private void waitOver(Conn* c, scope const(RVal)[] keys, scope const(char)[] moved = null) nothrow @trusted
{
    c.popAwaited = false;
    immutable db = c.dbp.db;
    waitFinish(c);
    foreach (ref k; keys)
        wakeKey(db, *c.dbp, k.str);
    if (moved.length)
        wakeKey(db, *c.dbp, moved);
}

// Force-close another connection: its serveClient fiber unblocks from
// waitForData with an error and runs its own scope(exit) cleanup (which
// unregisters it). Safe to call from a different fiber on the one event loop.
private void killConn(Conn* c) nothrow
{
    unregisterConn(c.id); // from now on it is not there, whenever its fiber gets to know
    try
        c.tcp.close();
    catch (Exception)
    {
    }
}

// After an ACL SETUSER changes a user's channel permissions, disconnect any of
// that user's connections whose active (P)subscriptions include a channel the
// user may no longer access — Valkey's kill-on-revoke. A connection that retains
// permission for ALL of its subscriptions (or the user gaining allchannels) is
// pardoned.
private void aclKillRevokedSubscribers(const(AclUser)* u) nothrow
{
    if (u is null || aclEveryChannel(u))
        return; // gaining allchannels can never revoke an existing subscription
    Vector!ulong ids;
    snapshotConnIds(ids);
    foreach (id; ids[])
    {
        auto s = connById(id);
        if (s.isNull)
            continue;
        auto p = &s.get();
        if (p.user is u && p.totalSubs > 0)
        {
            bool revoked = false;
            foreach (ch, ref _u1; p.sub.channels)
                if (!aclCanAccessChannel(u, ch))
                {
                    revoked = true;
                    break;
                }
            if (!revoked)
                foreach (pat, ref _u2; p.sub.patterns)
                    if (!aclCanAccessChannel(u, pat, true)) // literal match for patterns
                    {
                        revoked = true;
                        break;
                    }
            if (!revoked)
                foreach (ch, ref _u3; p.shardSub.channels)
                    if (!aclCanAccessChannel(u, ch))
                    {
                        revoked = true;
                        break;
                    }
            if (revoked)
                killConn(p);
        }
    }
}

// What is to be written to a connection with async output, in order: refcounted frames.
// Single event-loop thread, so no locking: the request/publisher fibers push, the
// writer fiber pops; neither yields between the index updates. The ring holds a
// reference per slot (push retains, pop's consumer releases), so the shared
// frame outlives every subscriber's queue without a per-subscriber copy.
// Nothing is ever left out: a client that does not read is let go (see outOver).
private struct OutQueue
{
    private RcMsg** ring; // a reply to its own command has bit 0 set
    private size_t cap, head;
    size_t count;
    size_t bytes; // of what others sent it, until written
    size_t own; // of replies to its own commands, ditto: who makes them waits (see OWN_MOST)
    ulong softSince; // when `bytes` went beyond the soft limit, ms (0: it is not)

    /// True: it was empty, whoever writes may be asleep.
    pragma(inline, true) bool push(bool reply = false)(RcMsg* m) @nogc nothrow @trusted
    {
        if (expect(count == cap, false))
            resize(cap ? cap * 2 : 16);
        rcRetain(m);
        ring[(head + count) & (cap - 1)] = cast(RcMsg*)(cast(size_t) m | reply);
        static if (reply)
            own += m.len;
        else
            bytes += m.len;
        return count++ == 0;
    }

    bool pop(out RcMsg* m, out bool reply) @nogc nothrow @trusted
    {
        if (count == 0)
        {
            if (cap > 1024)
                resize(16); // (a burst is over)
            return false;
        }
        immutable v = cast(size_t) ring[head];
        m = cast(RcMsg*)(v & ~1UL);
        reply = v & 1;
        head = (head + 1) & (cap - 1);
        count--;
        return true;
    }

    private void resize(size_t to) @nogc nothrow @trusted
    {
        auto n = cast(RcMsg**) ConnAllocator.instance.allocate(to * (RcMsg*).sizeof).ptr;
        assert(n !is null, "out of memory");
        foreach (i; 0 .. count)
            n[i] = ring[(head + i) & (cap - 1)];
        if (ring !is null)
            ConnAllocator.instance.deallocate((cast(void*) ring)[0 .. cap * (RcMsg*).sizeof]);
        ring = n;
        cap = to;
        head = 0;
    }

    void free() @nogc nothrow
    {
        RcMsg* m;
        bool reply;
        while (pop(m, reply))
            rcRelease(m);
        if (ring !is null)
            ConnAllocator.instance.deallocate((cast(void*) ring)[0 .. cap * (RcMsg*).sizeof]);
        ring = null;
        cap = head = count = bytes = own = 0;
    }

    // RAII: the ring (and the refs it still holds) is released when the owning
    // Conn is destroyed — no manual free() in the teardown path. Idempotent
    // (free() nulls ring). A raw-pointer resource ⇒ move-only, never copied.
    ~this() @nogc nothrow { free(); }
    @disable this(this);
}

unittest
{
    OutQueue q;
    RcMsg* m;
    bool reply;
    uint put, got;
    foreach (round; [5, 40, 3000, 7, 2000, 1])
    {
        foreach (_; 0 .. round) // (more come in than go out, at first)
        {
            uint[1] v = put++;
            auto f = rcFromBytes(cast(ubyte[]) v[]);
            if (v[0] & 1)
                q.push!true(f);
            else
                q.push(f);
            rcRelease(f);
        }
        foreach (_; 0 .. round / 2)
        {
            assert(q.pop(m, reply) && *cast(const(uint)*) rcData(m).ptr == got && reply == ((got & 1) == 1));
            got++;
            rcRelease(m);
        }
        assert(q.count == put - got);
    }
    while (q.pop(m, reply))
    {
        assert(*cast(const(uint)*) rcData(m).ptr == got++);
        rcRelease(m);
    }
    assert(got == put && q.cap == 16);
}

private __gshared ulong gOutFloor = 8UL << 20; // the lowest of client-output-buffer-limit: below it nobody is looked at
private bool tSoftOver; // TLS: somebody is beyond a soft limit
private enum OWN_MOST = 1 << 20; // replies that wait for a client to read: then its next commands wait as well
private enum WRITE_MOST = 1 << 20; // written at once to a connection with async output

/// `client-output-buffer-limit` may have changed.
private void outLimitsSettle() @trusted nothrow @nogc
{
    ulong least = ulong.max;
    foreach (i; [0, 2])
        foreach (v; [gConfig.outLimits[i].hard, gConfig.outLimits[i].soft])
            if (v != 0 && v < least)
                least = v;
    gOutFloor = least;
}

/// `waits` bytes are to be sent to `c`, gOutFloor or more. True: too many, or for too long; it is let go.
pragma(inline, false)
private bool outOver(Conn* c, size_t waits) nothrow @trusted
{
    import core.atomic : atomicOp;
    import dreads.limits : cutSocket, gOutputKills;

    if (c.outCut)
        return true;
    auto l = &gConfig.outLimits[c.totalSubs != 0 ? 2 : 0];
    bool over = l.hard != 0 && waits >= l.hard;
    if (!over && l.soft != 0 && waits >= l.soft)
    {
        immutable now = nowMs();
        if (c.oq.softSince == 0)
            c.oq.softSince = now;
        over = now - c.oq.softSince > l.seconds * 1000UL;
        tSoftOver = true;
    }
    if (!over)
        return false;
    c.outCut = true;
    atomicOp!"+="(gOutputKills, 1);
    unregisterConn(c.id);
    cutSocket(cast(int) __traits(getMember, c.tcp, "m_socket").value); // its fibers do the rest
    return true;
}

/// A message for `c` from somebody else.
private void outPush(Conn* c, RcMsg* m) nothrow
{
    immutable first = c.oq.push(m);
    if (expect(c.oq.bytes >= gOutFloor, false))
        cast(void) outOver(c, c.oq.bytes);
    if (first) // (else it goes on by itself: it sleeps only when there is nothing)
        c.oqEvt.emit();
}

// Drains a subscriber connection's output queue to its socket. The only writer
// of that socket once subMode is on, so writes stay ordered without a lock.
// Encrypt-and-send one plaintext burst. wlock serializes the SSL engine AND
// keeps the produced records in SSL's output order on the wire (the drain and
// the socket write happen under the same hold — a second writer that overtook
// the socket write would interleave records and corrupt the stream).
// Best-effort close_notify, then free the engine ON THE OWNING THREAD (the
// allocator rule; also a helper because scope(exit) bodies cannot hold catch).
private void tlsTeardown(Conn* c, TCPConnection tcp) nothrow
{
    if (c.tls is null)
        return;
    c.tls.shutdown();
    c.tlsCipherOut.clear();
    c.tls.drainCipher(c.tlsCipherOut);
    if (!c.tlsCipherOut.empty)
    {
        try
            tcp.write(c.tlsCipherOut.data);
        catch (Exception)
        {
        }
    }
    c.tls.free();
    c.tls = null;
    c.tlsCipherIn.release();
    c.tlsCipherOut.release();
}

private void tlsSend(Conn* c, scope const(ubyte)[] plain) nothrow
{
    try
    {
        c.wlock.lock();
        scope (exit)
            c.wlock.unlock();
        cast(void) c.tls.writePlain(plain);
        c.tlsCipherOut.clear();
        c.tls.drainCipher(c.tlsCipherOut);
        if (!c.tlsCipherOut.empty && c.tcp.connected)
            c.tcp.write(c.tlsCipherOut.data);
        c.tlsCipherOut.clear();
    }
    catch (Exception)
    {
    }
}

private void oqWriterLoop(Conn* c) nothrow
{
    ByteBuffer batch; // coalesce every queued message into one write per wakeup
    try
    {
        while (true)
        {
            immutable ec = c.oqEvt.emitCount;
            RcMsg* m;
            bool reply;
            size_t own;
            batch.trim(WRITE_MOST * 2);
            while (batch.length < WRITE_MOST && c.oq.pop(m, reply)) // staging into one buffer
            {
                batch.append(rcData(m));
                if (expect(reply, false))
                    own += m.len;
                rcRelease(m);
            }
            // One syscall for the batch instead of one per message — the fan-out
            // fix: under N subscribers a publish storm was N writes per message.
            if (batch.length && !c.outCut && c.tcp.connected)
            {
                if (c.tls !is null)
                    tlsSend(c, cast(const(ubyte)[]) batch.data);
                else
                {
                    try
                        c.tcp.write(batch.data);
                    catch (Exception)
                    {
                    }
                }
            }
            c.oq.bytes -= batch.length - own;
            if (c.oq.softSince != 0 && c.oq.bytes < gConfig.outLimits[c.totalSubs != 0 ? 2 : 0].soft)
                c.oq.softSince = 0;
            if (own != 0)
            {
                c.oq.own -= own;
                c.oqRoom.emit();
            }
            if (c.oq.count != 0)
                continue;
            if (c.oqClosing)
                break;
            c.oqEvt.wait(ec); // returns immediately if an emit raced the drain
        }
    }
    catch (Exception)
    {
    }
}

// Flip a connection to async output on its first subscription.
private void enterSubMode(ref Conn c) nothrow
{
    if (c.subMode)
        return;
    c.subMode = true;
    c.oqEvt = createManualEvent();
    c.oqRoom = createManualEvent();
    c.oqWriter = runTask(&oqWriterLoop, &c);
}

// Close a socket, swallowing the throw — scope(exit) can't contain a `catch`.
private void closeQuiet(ref TCPConnection tcp) nothrow
{
    try
        tcp.close();
    catch (Exception)
    {
    }
}

// Stop the writer fiber and free the queue at connection teardown. A plain
// nothrow function because scope(exit) may not contain a catch.
private void shutdownOutput(ref Conn c) nothrow
{
    if (!c.subMode)
        return;
    c.oqClosing = true;
    c.oqEvt.emit();
    try
        c.oqWriter.join();
    catch (Exception)
    {
    }
    // The ring itself is freed by OutQueue.~this (via Conn.~this) — not here,
    // so a cross-fiber connSink racing this teardown can't hit a freed ring.
}

/// Pub/sub delivery sink: runs on the *publisher's* fiber. It only enqueues on
/// the target's output queue (never touches the socket), so a slow subscriber
/// can never stall the publisher; the subscriber's writer fiber does the write.
/// A subscribed connection is always in subMode, so its queue is live here.
private void connSink(void* ctx, RcMsg* msg) nothrow
{
    auto c = cast(Conn*) ctx;
    if (!c.subMode)
        return;
    // Publish-to-self: a message to the connection whose command is running now
    // must trail that command's own reply (RESP3 publish-to-self inside MULTI/EVAL).
    // Stash the frame in pendingInval, which flushOut drains AFTER outb.
    if (c is gCmdConn)
    {
        if (c.resp3)
        {
            auto pm = rcAsPush(msg);
            c.pendingInval.append(rcData(pm));
            rcRelease(pm);
        }
        else
            c.pendingInval.append(rcData(msg));
        return;
    }
    if (c.resp3)
    {
        // RESP3 wants Push framing; hand the queue our own reframed copy.
        auto pm = rcAsPush(msg);
        outPush(c, pm); // push retains -> queue holds a ref
        rcRelease(pm); // drop our ref: queue owns it, or it's freed if unqueued
        return;
    }
    outPush(c, msg); // push retains; publisher owns the release
}

// Per-shard drain fiber (runs on each shard thread). Consumes THIS shard's one inbound
// queue, which carries both directions (CrossQueue `kind`):
//   - cmd  (a routed command from some router): execute it on MY keyspace and ship the
//     reply back to the requester shard (meta) — the raft router→worker apply pattern.
//   - reply (a hop result for one of MY connections): fill the requester's Pending and
//     wake it (same-thread; the connection fiber is parked on it).
// v1 is dumb: it re-parses the raw command (RVal has arena pointers, not thread-portable)
// and dispatches directly (no per-shard raft yet — that's 2b). SELF-QUEUE (owner==self)
// still round-trips here; local fast-path is the marked next optimization.
private void shardDrainLoop() nothrow
{
    // (tDeferHops: see deferForScript)
    import dreads.raftq : SLOT_KEEP;
    import dreads.shard : myKeyspace, ShardMsg, ShardPending, shardWaitInbound,
        shardDrainOnce, shardEnqueue, shardMayRead, shardTryEnqueue, shardWake, tShard;
    import dreads.det : refreshWall;
    import core.bitop : bsf;

    static ByteBuffer reply; // execute scratch (owner side)
    static Arena arena;
    // COALESCED replies: per-requester staging (TLS — one set per shard thread).
    // A drain pass executes K commands from many batches; the replies for each
    // requester accumulate here and ship as ONE ring slot per requester at the
    // end of the pass (with its single wake) — the return path amortizes its
    // cross-core line handoffs exactly like the command path does. Section form:
    //   [u32 bytes][u64 pending][reply bytes]
    static ByteBuffer[64] replyBatch;
    // Process one message straight from the ring slice `p` (zero-copy):
    //   cmd   → walk the coalesced batch, dispatch each section on MY keyspace,
    //           stage its reply for the requester shard (meta).
    //   reply → walk the coalesced reply batch, fill each pending, same-thread.
    // (static, as all that `handle` uses: its address is taken at the end, and with a frame to keep the
    // compiler would take that of every message from the GC)
    static ulong replyTouch;
    tDrainFiberUp = true;
    // A reply for the ShardPending `pend` of shard `to`, sent at the end of the pass.
    // NOTHING in `handle` may wait for room in another shard's lane: that shard could
    // be waiting for room in ours, which only this fiber makes.
    // (Inline where every hopped command passes; `answer` is the same, called.)
    pragma(inline, true)
    static void answerHere(ulong to, void* pend, scope const(ubyte)[] r) nothrow
    {
        if (expect(to >= 64, false)) // rare wide shard id: unbatched
        {
            myAof().flush(); // durable before this confirm ships
            shardEnqueue(cast(uint) to, r, pend, 0, ShardMsg.reply);
            shardWake(cast(uint) to);
            return;
        }
        // [bytes][pending][reply]; a big one goes as a block, only its address here
        auto rb = &replyBatch[cast(size_t) to];
        replyTouch |= 1UL << to;
        if (expect(r.length > SLOT_KEEP, false) && stageBlock(*rb, pend, r))
            return;
        immutable size_t sect = 12 + r.length;
        auto raw = rb.freeSpace(sect);
        if (raw.length < sect) // OOM-safe: skip staging if it can't grow
            return;
        auto space = raw[0 .. sect];
        *cast(uint*) space.ptr = cast(uint)(8 + r.length);
        *cast(ulong*)(space.ptr + 4) = cast(ulong) pend;
        copyTo(space[12 .. $], r);
        rb.grow(sect);
    }

    pragma(inline, false)
    static void answer(ulong to, void* pend, scope const(ubyte)[] r) nothrow
    {
        answerHere(to, pend, r);
    }

    // (with threads what is staged is for this thread)
    static void raftAnswer(uint to, void* pend, scope const(ubyte)[] r) nothrow
    {
        import dreads.shard : shardReply;

        if (gThreadsPolicy)
            shardReply(to, r, pend);
        else
            answer(to, pend, r);
    }

    static void handle(scope const(ubyte)[] p, void* tag, ulong meta, uint kind) nothrow
    {
        if (expect(tDeferHops, false))
        {
            if (deferForScript(p, tag, meta, cast(ShardMsg) kind))
                return;
        }
        if (cast(ShardMsg) kind == ShardMsg.cmd)
        {
            // owner: K commands in ONE slot; each section rebuilds by slicing
            // and jumps by opcode (no re-parse, no name re-resolution)
            size_t pos = 0;
            // The hopped batch's keys are prefetched a window ahead, like the
            // serve loop's pipeline walk does for local commands: without it
            // every hopped lookup stalls on its own DRAM miss, one by one.
            ulong[PF_MAX] pfHash = void;
            ubyte[PF_MAX] pfDb = void;
            size_t pfN = 0, secNo = 0;
            immutable pfOn = p.length >= HOP_PREFETCH_MIN && gBatchPrefetch;
            while (pos < p.length)
            {
                if (pfOn)
                {
                    if (secNo == pfN)
                    {
                        pfN = (() @trusted => prefetchHopKeys(p[pos .. $], pfHash, pfDb))();
                        secNo = 0;
                    }
                    if (secNo + PF_AHEAD - 1 < pfN && pfHash[secNo + PF_AHEAD - 1] != 0)
                        if (auto v = myKeyspace(pfDb[secNo + PF_AHEAD - 1])
                                .d.peekHome(pfHash[secNo + PF_AHEAD - 1]))
                            if (v.type == ObjType.str)
                                v.str.prefetchBytes();
                    secNo++;
                }
                arena.reset();
                reply.clear();
                RVal cmd;
                int opcode;
                uint db;
                bool blocking, resp3, noblock;
                void* pend;
                const(ubyte)[] rawSect;
                if (decodeHopSection(p, pos, arena, cmd, opcode, db, blocking, resp3,
                        noblock, pend, rawSect))
                {
                    if (blocking)
                    {
                        // BLOCKING serve (phase 2.5b): never park the drain —
                        // a fiber parks instead and replies on its own later.
                        spawnRemoteBlock(cmd, cast(uint) meta,
                                cast(ShardPending*) pend, db, resp3, noblock, takeHopTrack());
                        continue;
                    }
                    import dreads.aclcat : cmdIx;
                    import dreads.commands : cmdWriteByIdx;

                    gRespProto = resp3 ? 3 : 2; // encode in the REQUESTER's protocol
                    gWriteNoOp = false;
                    switch (opcode)
                    {
                    case cmdIx!"client":
                    {
                        // server-layer hop: UNBLOCK, LIST and KILL are broadcast (see
                        // executeCommand); serve it on THIS shard's registry.
                        tHopTrack = 0;
                        immutable part = clientPart(cmd.arr[1 .. $], reply);
                        auto wp = part ? null : drainClientUnblock(cmd, reply);
                        if (wp !is null)
                        {
                            // cancelled a REMOTE park: defer the :1 until the
                            // park's round-trip completes (Redis contract — see
                            // watchUnblockDone), then reply from that fiber
                            immutable wgen = wp.genq;
                            try
                            {
                                cast(void) runTask(function (ShardPending* w, uint g,
                                        uint rq, void* pd) nothrow {
                                    watchUnblockDone(w, g, rq, pd);
                                }, wp, wgen, cast(uint) meta, pend);
                                continue; // no staged reply for this section
                            }
                            catch (Exception)
                                repInt(reply, 1); // spawn failed: reply now
                        }
                        // a LOCALLY-parked fiber this woke must run (and count
                        // its stats) BEFORE any later message — YIELD to it
                        try
                            yield();
                        catch (Exception)
                        {
                        }
                        if (tDeferHops && pos < p.length) // a script came in
                        {
                            ByteBuffer left; // `p` may be what this returned before
                            left.append(p[pos .. $]);
                            p = left.data;
                            pos = deferForScript(p, tag, meta, ShardMsg.cmd) ? p.length : 0;
                        }
                    }
                        break;
                    case cmdIx!"config":
                        if (cmd.arr[1].str != "AOF-ON" && cmd.arr[1].str != "AOF-OFF")
                            configCmd(cmd.arr[1 .. $], reply); // only RESETSTAT is broadcast
                        else if (aofSwitchHere(cmd.arr[1].str == "AOF-ON")) // (switchAof)
                            repSimple(reply, "OK");
                        else
                            repError(reply, "ERR the append only file");
                        break;
                    case cmdIx!"bgrewriteaof":
                        // rewrite THIS shard's file from THIS shard's keyspaces
                        if (!myAof().enabled || startRewrite())
                            repSimple(reply, "OK");
                        else
                            repError(reply, "ERR AOF rewrite failed");
                        break;
                    case cmdIx!"debug":
                        {
                            Conn cx; // synthetic: carries the database
                            cx.authed = true;
                            cx.dbp = myKeyspace(db);
                            debugCmd(cx, cmd.arr[1 .. $], reply);
                        }
                        break;
                    case cmdIx!"publish":
                        repInt(reply, gPubSub.publish(cmd.arr[1].str, cmd.arr[2].str));
                        break;
                    case cmdIx!"spublish":
                        repInt(reply, gShardPubSub.publish(cmd.arr[1].str,
                                cmd.arr[2].str, "smessage"));
                        break;
                    case cmdIx!"pubsub":
                        // NUMPAT answers this shard's distinct pattern NAMES —
                        // internal wire for the unionCount merge (a :count per
                        // shard cannot be deduped); the rest introspect locally.
                        if (cmd.arr.length >= 2 && eqICDebug(cmd.arr[1].str, "NUMPAT"))
                        {
                            size_t np = 0;
                            gPubSub.eachPattern((pat) { np++; return 0; });
                            repArrayHeader(reply, np);
                            gPubSub.eachPattern((pat) { repBulk(reply, pat); return 0; });
                        }
                        else
                            pubsubIntrospect(cmd.arr[1 .. $], reply);
                        break;
                    default:
                        if (gConfig.maxmemory && refusedByMaxmemory(opcode, reply))
                            break;
                        immutable errPrev = gTotalErrorReplies;
                        if (!(opcode == cmdIx!"get" ? dispatchPlain!true(cmd, *myKeyspace(db), reply)
                                : opcode == cmdIx!"set" && dispatchPlain!false(cmd, *myKeyspace(db), reply)))
                            cast(void) dispatchWrite(cmd, *myKeyspace(db), reply, arena, 0, opcode);
                        // commandstats/errorstats on the OWNER (phase 2.5c): the
                        // requester's executeCommand returns at the hop, before
                        // its stats tail, so a hopped command was counted
                        // NOWHERE. Count where it executed — INFO merges the sum.
                        immutable errored = reply.length && reply.data[0] == '-';
                        if (errored && gTotalErrorReplies == errPrev)
                            statErrorReply(cast(const(char)[]) reply.data);
                        statCall(opcode, errored);
                    }
                    // The write-tail the LOCAL path runs after dispatch (see
                    // executeCommand): wake THIS shard's parked blockers. The
                    // wake must fire where the keyspace changed — without this a
                    // blocked BLPOP/XREAD whose data arrives by hop never wakes.
                    if (didWrite(opcode, reply.data))
                    {
                        noteWrite(cmd);
                        signalWritten(cast(int) db, *myKeyspace(db), cmd);
                        // AOF-per-shard (phase 2.6): the OWNER logs the hopped
                        // write — same tail contract as the local path (an
                        // effects override wins over the verbatim command).
                        if (myAof().enabled)
                        {
                            if (!propagationOverride.empty)
                                myAof().append(propagationOverride.data);
                            else
                                myAof().appendIR(cmd, opcode, rawSect);
                        }
                    }
                    // A hopped command's propagation override must NEVER leak
                    // into the next command this THREAD logs (serve loop and
                    // drain share the TLS override).
                    propagationOverride.clear();
                    // keyspace notifications the dispatch QUEUED (it is @nogc and
                    // cannot publish) — the serve loop flushes after each local
                    // command; the drain must do the same or a hopped write's
                    // events sit in this shard's TLS buffer until some unrelated
                    // local command flushes a stale backlog (phase 2.5c).
                    if (gNotifyGate)
                        flushPendingNotify();
                    if (expect(tTrackOn, false))
                    {
                        immutable track = takeHopTrack();
                        if (track & TRACK_READS && !cmdWriteByIdx(opcode)
                                && reply.length && reply.data[0] != '-')
                            trackRead(track & TRACK_ID | (gThreadsPolicy ? tThread : meta) << TRACK_SHARD, cmd.arr);
                        flushTracking(track & TRACK_ID);
                    }
                }
                else
                {
                    repError(reply, "ERR shard: malformed bytecode hop");
                    pos = p.length; // poisoned batch: stop walking
                }
                if (pend is null)
                {
                    // framing-level decode failure recovered no pending pointer
                    // (only reachable on a corrupt SPSC ring). There is nobody
                    // to route the reply to; drop the section rather than stage
                    // a null the requester's drain would dereference (crash).
                }
                else
                    answerHere(meta, pend, reply.data);
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.track)
        {
            bool yes;
            if (trackReceive(p, cast(uint) meta, yes) && tag !is null)
            {
                immutable ubyte[1] r = [yes];
                answer(meta, tag, r[]);
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.blockKick)
        {
            // a requester cancelled a remote block (phase 2.5b): wake the parked
            // XREAD/XREADGROUP fibers so they observe the cancel flag NOW —
            // and the pop-family fibers too (spurious wakes are safe: the block
            // loops re-check and re-wait WITHOUT re-registering, so the FIFO
            // order is preserved). Cancels are rare; this is off the hot path.
            wakeStreams();
            wakeAllBlockWaiters();
            // YIELD so the woken fibers observe the cancel and finish (reply +
            // stats) before this drain processes any later message (e.g. the
            // INFO that a test issues immediately after CLIENT UNBLOCK).
            try
                yield();
            catch (Exception)
            {
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.watch)
        {
            // [u8 verify][records] -> one byte, or [count][place] of each key
            reply.clear();
            if (p.length && p[0] == 1)
                reply.appendByte(watchedIntact(p[1 .. $]));
            else
            {
                immutable placed = p.length >= 9 && p[0] == 2;
                size_t wpos = placed ? 9 : 1;
                WatchedKey w;
                while (nextWatched(p, wpos, w))
                {
                    ulong[2] n = [watchVersion(w.db, w.key), placed ? *cast(const(ulong)*)(p.ptr + 1) : 0];
                    reply.append(n[]);
                }
            }
            if (gNotifyGate) // a key that ran out
                flushPendingNotify();
            flushTracking(0);
            answer(meta, tag, reply.data);
        }
        else if (cast(ShardMsg) kind == ShardMsg.execBatch || cast(ShardMsg) kind == ShardMsg.execWatch)
        {
            // Same-slot transaction (phase 2.5d): execute ALL sections
            // back-to-back — this loop never yields, so the transaction is
            // ATOMIC on this shard — then fire wakes/notifications ONCE at the
            // end (a parked blocker must not wake mid-transaction). One reply
            // (the concatenated per-command replies) answers the single pending.
            import dreads.aclcat : cmdIx;
            import dreads.commands : cmdWriteByIdx;

            reply.clear();
            void* pend0 = null;
            bool anyWrite = false;
            uint db0 = 0;
            size_t pos = 0;
            bool aborted = false;
            ulong track;
            immutable outer = tUnit;
            unitRoom();
            scope (exit)
                tUnit = outer;
            if (cast(ShardMsg) kind == ShardMsg.execWatch)
            {
                immutable n = *cast(const(uint)*) p.ptr;
                pos = 4 + n;
                aborted = !watchedIntact(p[4 .. pos]);
            }
            Conn cx; // synthetic: serves blocking sections' one-shot form
            cx.remoteBlock = true;
            cx.inExec = true;
            cx.authed = true;
            while (pos < p.length)
            {
                arena.reset();
                RVal cmd;
                int opcode;
                uint db;
                bool blocking, resp3, noblock;
                void* pend;
                const(ubyte)[] rawSect;
                if (!decodeHopSection(p, pos, arena, cmd, opcode, db, blocking,
                        resp3, noblock, pend, rawSect))
                {
                    repError(reply, "ERR shard: malformed exec batch");
                    break;
                }
                if (pend0 is null)
                    pend0 = pend;
                track = takeHopTrack();
                if (aborted)
                    break; // the empty reply says so
                db0 = db;
                cx.dbp = myKeyspace(db);
                cx.resp3 = resp3;
                cx.remotePend = cast(ShardPending*) pend0;
                gRespProto = resp3 ? 3 : 2;
                gWriteNoOp = false;
                immutable errPrev = gTotalErrorReplies;
                immutable ob = reply.length;
                if (blocking)
                {
                    // one-shot serve on OUR keyspace (cx.inExec ⇒ never parks);
                    // stats come from statBlockingReply inside the switch
                    auto name = cmd.arr[0].str;
                    char[CMD_NAME_MAX] nbuf = void;
                    bool served = false;
                    if (name.length <= nbuf.length)
                    {
                        foreach (i2, ch; name)
                            nbuf[i2] = ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch;
                        served = serveBlockingSwitch(cx,
                                cast(const(char)[]) nbuf[0 .. name.length], cmd,
                                reply, arena);
                    }
                    if (served)
                        propagationOverride.clear(); // it logged what it did itself
                    else
                        cast(void) dispatch(cmd, *myKeyspace(db), reply, arena);
                }
                else if (opcode == cmdIx!"debug")
                {
                    immutable from = ticks();
                    debugCmd(cx, cmd.arr[1 .. $], reply); // SLEEP only (see router)
                    if (ticks() - from > gSlowTicks)
                        slowHere(cmd.arr, ticks() - from, 0);
                }
                else if (gConfig.maxmemory && refusedByMaxmemory(opcode, reply))
                {
                }
                else
                {
                    cast(void) dispatchWrite(cmd, *myKeyspace(db), reply, arena, 0, opcode);
                    immutable errored = reply.length > ob && reply.data[ob] == '-';
                    if (errored && gTotalErrorReplies == errPrev)
                        statErrorReply(cast(const(char)[]) reply.data[ob .. $]);
                    statCall(opcode, errored);
                }
                if (didWrite(opcode, reply.data[ob .. $]))
                {
                    noteWriteInside(cmd);
                    anyWrite = true;
                    if (somebodyWaits)
                        signalElsewhere(cast(int) db, cmd);
                    if (myAof().enabled) // per-section: replay-equivalent (v1
                    {                    // doesn't wrap the txn in MULTI/EXEC)
                        if (!propagationOverride.empty)
                            myAof().append(propagationOverride.data);
                        else
                            myAof().appendIR(cmd, opcode, rawSect);
                    }
                }
                else if (track & TRACK_READS && !cmdWriteByIdx(opcode)
                        && !(reply.length > ob && reply.data[ob] == '-'))
                    trackRead(track & TRACK_ID | (gThreadsPolicy ? tThread : meta) << TRACK_SHARD, cmd.arr);
                propagationOverride.clear();
            }
            if (anyWrite)
            {
                wakeKeyActivity();
                signalReadyKeys(cast(int) db0, *myKeyspace(db0));
            }
            if (gNotifyGate)
                flushPendingNotify();
            flushTracking(track & TRACK_ID);
            if (pend0 !is null)
            {
                myAof().flush(); // durable before the EXEC reply ships
                answer(meta, pend0, reply.data);
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.kafkaGroup)
        {
            // Kafka group-coordinator op: one atomic FSM transition on THIS
            // (owner) shard, reply routed back by pending pointer. The drain
            // never yields inside kgroupApply, so the transition is atomic.
            import dreads.kafkagroup : kgroupApply;

            if (p.length >= 8)
            {
                auto pend = cast(void*)*cast(const(ulong)*) p.ptr;
                // STACK-local: shardEnqueue below yields under ring
                // backpressure; a TLS static would be clobbered by the next
                // drained kafkaGroup message during that yield.
                ByteBuffer kgReply;
                kgroupApply(p[8 .. $], kgReply);
                if (pend !is null)
                {
                    answer(meta, pend, kgReply.data);
                }
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.snapDump)
        {
            // dump THIS shard's partition, hand it back by pointer (see shard.d)
            import dreads.aof : dumpKeyspaces;

            ByteBuffer d;
            dumpKeyspaces(d, mySlice());
            auto r = asBlock(d.data);
            answer(meta, tag, (cast(ubyte*) r.ptr)[0 .. 16]);
        }
        else if (cast(ShardMsg) kind == ShardMsg.raftKeys)
        {
            import core.stdc.stdlib : free;

            if (p.length && p[0] == 0)
            {
                ByteBuffer d;
                keysPack(p[1 .. $], d);
                auto r = asBlock(d.data);
                answer(meta, tag, (cast(ubyte*) r.ptr)[0 .. 16]);
            }
            else if (p.length == 17)
            {
                ulong[2] r = void;
                (cast(ubyte*) r.ptr)[0 .. 16] = p[1 .. 17];
                auto mem = cast(ubyte*) cast(size_t) r[0];
                keysBack(mem[0 .. cast(size_t) r[1]]);
                free(mem);
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.snapLoad)
        {
            import core.stdc.stdlib : free;

            if (p.length >= 16)
            {
                auto mem = cast(ubyte*) cast(size_t)*cast(const(ulong)*) p.ptr;
                immutable len = cast(size_t)*cast(const(ulong)*)(p.ptr + 8);
                snapshotApplyLocal(mem is null ? null : mem[0 .. len]);
                if (mem !is null)
                    free(mem);
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.raftApply)
        {
            // Owner: apply a raft-committed command on THIS shard's keyspace with
            // the injected HLC clock (deterministic replay across nodes). Payload
            // [u64 clock][u16 db][raw]; tag = the client's ShardPending (opaque),
            // meta = its shard. The reply hops STRAIGHT to that ShardPending — the
            // same cross-shard reply path a command hop uses — so the apply loop
            // never waits. tag is null on a follower → apply only, no reply.
            import dreads.obj : NUM_DBS;

            if (p.length >= 10)
            {
                ulong clk = 0;
                foreach (k; 0 .. 8)
                    clk = (clk << 8) | p[k];
                size_t adb = ((p[8] & 0x3F) << 8) | p[9];
                if (adb >= NUM_DBS)
                    adb = 0;
                RVal acmd;
                size_t apos = 0;
                arena.reset();
                ByteBuffer arReply;
                if (parseCommand(p[10 .. $], apos, arena, acmd) == ParseStatus.ok)
                {
                    gRespProto = p[8] & HOP_DB_RESP3 ? 3 : 2;
                    gApplyWriter = meta >> 8;
                    scope (exit)
                        gApplyWriter = 0;
                    raftDispatch(acmd, cast(uint) adb, arReply, arena, clk);
                }
                if (tag !is null)
                {
                    answer(meta & 0xFF, tag, arReply.data);
                }
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.raftPropose)
        {
            // Shard 0: a client (any shard) funneled a write to the node's raft
            // group. FIRE it into the log fire-and-forget — proposeForClient does
            // NOT block; on apply the owning shard delivers the reply straight to
            // the client's ShardPending (meta=reqShard, tag=pend). No fiber ever
            // parks on a raft slot (the under-load waiter-list crash). Payload
            // [u16 db][raw]. A non-leader replies READONLY here.
            import dreads.stream : nowMs;

            immutable rq = cast(uint) meta & 0xFF;
            auto pend = cast(ShardPending*) tag;
            bool ok = false, tooBig = false;
            if (p.length >= 2 && gReplicator !is null && gReplicator.isLeader && !unitMayRun(p[2 .. $]))
            {
                gRespProto = p[0] & HOP_DB_RESP3 ? 3 : 2;
                reply.clear();
                repNullArray(reply);
                if (pend !is null)
                    raftAnswer(rq, pend, reply.data);
                return;
            }
            if (p.length >= 2)
            {
                immutable ushort adb = cast(ushort)(((p[0] & 0x3F) << 8) | p[1]);
                tooBig = p.length - 2 > gReplicator.MAX_COMMAND;
                if (gReplicator !is null && !tooBig)
                    ok = gReplicator.proposeForClient(p[2 .. $], nowMs(), adb, rq,
                            cast(void*) pend, (p[0] & HOP_DB_RESP3) != 0, meta >> 8);
            }
            if (!ok && pend !is null)
            {
                // not the leader (or malformed): the client never gets an apply
                // reply, so answer here so its fiber never hangs.
                static ByteBuffer eb; // TLS, drain fiber only
                eb.clear();
                repError(eb, tooBig && gReplicator.isLeader ? gReplicator.TOO_BIG
                        : "READONLY You can't write against a read only replica.");
                raftAnswer(rq, pend, eb.data);
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.amqpPush)
        {
            // Owner: a DEDICATED AMQP live-publish hop, FIRE-AND-FORGET (tag=null,
            // no ack — the producer already promised the confirm on enqueue; see
            // amqpPushStage). Payload [u16 db][u16 keyLen][key][record]. Apply the
            // RPUSH straight from the slices — no RESP synth/parse, no reply.
            if (p.length >= 4)
            {
                immutable adb = (p[0] << 8) | p[1];
                immutable klen = (p[2] << 8) | p[3];
                if (4 + klen <= p.length)
                    amqpApplyRpush(cast(int) adb, cast(const(char)[]) p[4 .. 4 + klen],
                            cast(const(char)[]) p[4 + klen .. $]);
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.amqpDry)
        {
            import dreads.amqpdry : dryMsg;

            dryMsg(p, meta);
        }
        else if (cast(ShardMsg) kind == ShardMsg.amqpCtl)
        {
            // AMQP skin control plane: replicate the declare/bind locally
            import dreads.amqp : amqpApplyCtl;
            import dreads.shard : tShard;

            amqpApplyCtl(p);
            ctlDone(cast(size_t) meta, tShard);
        }
        else if (cast(ShardMsg) kind == ShardMsg.mqttPub || cast(ShardMsg) kind == ShardMsg.mqttConnect
                || cast(ShardMsg) kind == ShardMsg.mqttResume)
            skinMsg(cast(ShardMsg) kind, p, meta);
        else if (cast(ShardMsg) kind == ShardMsg.pub)
        {
            // cross-shard keyspace notification / script publish (phase 2.5c):
            // deliver to THIS shard's local subscribers, fire-and-forget
            if (p.length >= 4)
            {
                immutable uint cl = *cast(const(uint)*) p.ptr;
                if (4 + cast(size_t) cl <= p.length)
                    cast(void) gPubSub.publish(cast(const(char)[]) p[4 .. 4 + cl],
                            cast(const(char)[]) p[4 + cl .. $]);
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.raftWatch)
        {
            if (gThreadsPolicy)
            {
                ulong last = 0; // [u32 bucket] of each key
                for (size_t i = 0; i + 4 <= p.length; i += 4)
                    last = larger(last, unitUnderWay(*cast(const(uint)*)(p.ptr + i)));
                static void tell(uint to, void* t) nothrow
                {
                    immutable ulong at = gReplicator.appliedIndex;
                    raftAnswer(to, t, (cast(const(ubyte)*)&at)[0 .. 8]);
                }
                if (last)
                    runTask(function (ulong last, uint to, size_t t) nothrow {
                        gReplicator.awaitSettled(last);
                        tell(to, cast(void*) t);
                    }, last, cast(uint) meta, cast(size_t) tag);
                else
                    tell(cast(uint) meta, tag);
            }
            else if (p.length > 1)
            {
                ulong last = 0;
                size_t at = 1;
                WatchedKey k;
                while (nextWatched(p, at, k))
                    last = larger(last, unitUnderWay(cast(uint) watchBucket(k.key)));
                ByteBuffer b; // on the stack: an enqueue may yield
                watchPlaced(b, p[1 .. $]);
                if (last || !shardTryEnqueue(p[0], b.data, tag, meta, ShardMsg.watch))
                    runTask(function (immutable(ubyte)[] recs, ulong last, uint to, size_t t, ulong rq) nothrow {
                        if (last)
                            gReplicator.awaitSettled(last);
                        ByteBuffer m;
                        watchPlaced(m, recs);
                        shardEnqueue(to, m.data, cast(void*) t, rq, ShardMsg.watch);
                        shardWake(to);
                    }, p[1 .. $].idup, last, cast(uint) p[0], cast(size_t) tag, meta);
                shardWake(p[0]);
            }
        }
        else if (cast(ShardMsg) kind == ShardMsg.raftServer)
        {
            if (p.length > 2 && gReplicator.proposeServerWrite(p[2 .. $], *cast(const(ushort)*) p.ptr))
                gReplicator.nudgeProposals();
        }
        else if (cast(ShardMsg) kind == ShardMsg.raftAdmin)
            runTask(&raftAdminTask, p.idup, cast(uint) meta, cast(size_t) tag);
        else if (cast(ShardMsg) kind == ShardMsg.aclRun || cast(ShardMsg) kind == ShardMsg.aclSet
                || cast(ShardMsg) kind == ShardMsg.aclLog)
        {
            immutable ack = cast(ShardMsg) kind == ShardMsg.aclSet && tag !is null;
            aclMsg(cast(ShardMsg) kind, p, ack ? null : tag, meta);
            if (ack) // from here, not from aclMsg: that one may wait for room
                answer(meta, tag, null);
        }
        else if (cast(ShardMsg) kind == ShardMsg.aofGlobal)
        {
            // (shard 0) see logGlobal
            myAof().append(p);
            myAof().flush();
            answer(meta, tag, null);
        }
        else if (cast(ShardMsg) kind == ShardMsg.nop)
        {
        }
        else // ShardMsg.reply — walk the coalesced batch, fill each pending
        {
            if (tag !is null) // unbatched single (wide shard id): tag is the pending
            {
                auto pend = cast(ShardPending*) tag;
                if (pend is null)
                    return; // defensive: corrupt frame, nothing to fill
                pend.fill(p);
                pend.ready = true;
                pend.done.emit();
                return;
            }
            size_t pos = 0;
            while (pos + 12 <= p.length)
            {
                uint sect = *cast(const(uint)*)(p.ptr + pos);
                immutable block = (sect & REPLY_BLOCK) != 0;
                if (expect(block, false))
                    sect &= ~REPLY_BLOCK;
                if (sect < 8 || p.length - pos - 4 < sect)
                    break; // malformed tail: drop (a pending never filled is a bug loud in tests)
                auto pend = cast(ShardPending*)*cast(const(ulong)*)(p.ptr + pos + 4);
                if (pend is null)
                {
                    pos += 4 + sect; // corrupt frame staged no route: skip it
                    continue;
                }
                if (expect(block, false)) // [address][length]: ours from here on
                    pend.adopt(p[pos + 12 .. pos + 28]);
                else
                    pend.fill(p[pos + 12 .. pos + 4 + sect]);
                pend.ready = true;
                pend.done.emit();
                pos += 4 + sect;
            }
        }
    }

    if (gThreadsPolicy)
    {
        // no drain fiber under the threads policy: hand this thread's handler
        // (a closure over the statics above) to inlineEnqueue and leave
        tDrainHandle = &handle;
        tDrainReplies = &replyBatch[0];
        return;
    }
    // ADAPTIVE SPIN before parking (CCX campaign): at high N a shard runs well
    // under capacity and parks constantly (measured 34.5k voluntary switches/s
    // at shards=8 vs 3.8k at shards=4) — and EVERY park makes the next
    // producer pay a futex syscall plus this consumer a scheduler wakeup, on
    // top of the cross-CCX line transfers. Yield-polling keeps this fiber
    // runnable: the event loop polls epoll with zero timeout (serve fibers
    // keep running between yields — no starvation), `parked` is never
    // published, and producers skip the wake entirely. The budget bounds the
    // idle burn on a dedicated pinned core; an idle server still sleeps.
    enum DRAIN_SPIN_BUDGET = 4096;
    // Spin ONLY while the shard is earning the core it burns.
    //
    // A fixed budget assumes "idle means no traffic at all", which is false for
    // the skins: an AMQP consumer polls its queue every 1ms, and when the queue
    // lives on another shard each poll is a hop. Sixteen idle consumers make a
    // lane ready every ~60us, so the budget never ran out, the thread never
    // parked, and every shard thread past the first burned a FULL CORE
    // delivering nothing — measured 7.96 cores at --shards 8 with 16 consumers
    // and ZERO messages.
    //
    // The useful signal is not how soon the next message arrives but how much
    // work the last pass actually found: spinning to save a park/wake pair is
    // worth it when a pass drains a batch, and never worth it when it drains
    // one hop every few hundred microseconds. (Timing how long we spun instead
    // flaps — the budget then hunts the point where spin time equals the
    // arrival gap, and burns a core at the top of every cycle.)
    enum DRAIN_SPIN_MIN_BATCH = 8;
    size_t lastDrained = DRAIN_SPIN_MIN_BATCH; // start hot; the first pass decides
    while (true)
    {
        try
        {
            {
                import dreads.shard : gInbound;

                auto inb = gInbound.length > tShard ? gInbound[tShard] : null;
                immutable budget = lastDrained >= DRAIN_SPIN_MIN_BATCH ? DRAIN_SPIN_BUDGET : 0;
                int spins = 0;
                while (inb !is null && !replyTouch && !inb.anyReady() && spins++ < budget)
                    yield();
            }
            if (replyTouch) // a full lane kept some replies here
                yield();
            else if (!(tDeferHops && !tScriptHold && !tPropHold)) // a backlog to replay
                shardWaitInbound(); // park on the per-shard event ONLY when all lanes idle
            if (!shardMayRead())
                return; // the server is ending
            refreshWall(); // one clock read per drain pass (owner dispatches hopped cmds)
            tDrainer = Task.getThis();
            tInDrain = true;
            if (tDeferHops && !tScriptHold && !tPropHold)
                replayDeferred(&handle);
            lastDrained = shardDrainOnce!handle();
            tInDrain = false;
            {
                // MQTT fan-in deliveries accumulated this pass flush here
                import dreads.mqtt : mqttFlushDirty;

                mqttFlushDirty();
            }
            // Durability before the reply: a hopped write (a cross-shard skin
            // publish — the COMMON case at shards>1, since a skin client's queue
            // owner is any shard by key hash) was applied to THIS owner's AOF
            // pending during shardDrainOnce. Flush it to the OS now, before the
            // reply (which carries the basic.ack / acks=1 confirm) ships back —
            // otherwise the confirm reaches the client while the write lives
            // only in the owner's un-flushed buffer, lost on the owner's kill-9.
            // No-op when nothing was written (pending.empty).
            myAof().flush();
            // ship each requester's coalesced reply batch, then its ONE wake
            for (ulong t = replyTouch; t; t &= t - 1)
            {
                immutable s = cast(uint) bsf(t);
                if (replyBatch[s].length == 0 || shardTryEnqueue(s, replyBatch[s].data, null, 0, ShardMsg.reply))
                {
                    replyBatch[s].clear();
                    replyTouch &= ~(1UL << s);
                }
                shardWake(s); // no room: more may join the batch, and the next pass tries again
            }
        }
        catch (Exception)
        {
        }
    }
}

// In a coalesced reply section's length word: the reply is not inline, the
// section holds its [u64 address][u64 length] (a malloc block, handed over).
private enum uint REPLY_BLOCK = 1u << 31;

// Stage a big reply: copied once, into the block that goes to the client's shard.
// False = no memory for it: stage it inline.
pragma(inline, false)
private bool stageBlock(ref ByteBuffer rb, void* pend, scope const(ubyte)[] reply) @nogc nothrow @trusted
{
    import core.stdc.stdlib : free, malloc;
    import core.stdc.string : memcpy;

    auto raw = rb.freeSpace(28);
    if (raw.length < 28)
        return false;
    auto m = cast(ubyte*) malloc(reply.length);
    if (m is null)
        return false;
    memcpy(m, reply.ptr, reply.length);
    *cast(uint*) raw.ptr = 24 | REPLY_BLOCK;
    *cast(ulong*)(raw.ptr + 4) = cast(ulong) pend;
    *cast(ulong*)(raw.ptr + 12) = cast(ulong) m;
    *cast(ulong*)(raw.ptr + 20) = reply.length;
    rb.grow(28);
    return true;
}

// From here on a hopped reply is written to the socket from its own block. Below,
// one copy into the output buffer costs less than the extra send (measured: even
// at 100-150 KB, 12-30 KB replies lose 10-30% when sent one by one).
private enum size_t REPLY_DIRECT = 128 * 1024;

// SHUTDOWN drain — runs on the MAIN thread, after shardHaltAll.
// Shard `sid`'s consumer fiber has stopped, so the main thread safely BECOMES its
// consumer: impersonate the shard (tShard/gAllocShard → slot sid so keyspace +
// allocator + AOF route there) and apply every FIRE-AND-FORGET publish still in
// its ring, then flush its AOF. Only amqpPush matters: a RESP cross-shard write
// (ShardMsg.cmd) is un-confirmed until its reply ships (which is AFTER apply+flush),
// so an un-applied one was never acked — dropping it is correct, not a loss.
private void shutdownDrainShard(uint sid) nothrow @trusted
{
    import dreads.shard : tShard, shardDrainOnce, ShardMsg;
    import dreads.alloc : gAllocShard, setAllocShard;
    import dreads.obj : NUM_DBS;

    immutable saveShard = tShard;
    immutable saveAlloc = gAllocShard;
    tShard = sid;
    setAllocShard(sid);
    tAof = null; // myAof() keeps the file it found first: this thread's own
    static void applyPush(scope const(ubyte)[] p, void* tag, ulong meta, uint kind) nothrow
    {
        if (cast(ShardMsg) kind != ShardMsg.amqpPush || p.length < 4)
            return; // only fire-and-forget publishes carry un-acked durable writes
        immutable adb = (p[0] << 8) | p[1];
        immutable klen = (p[2] << 8) | p[3];
        if (4 + klen <= p.length && adb < NUM_DBS)
            amqpApplyRpush(cast(int) adb, cast(const(char)[]) p[4 .. 4 + klen],
                    cast(const(char)[]) p[4 + klen .. $]);
    }

    while (shardDrainOnce!applyPush())
    {
    }
    myAof().flush(); // myAof() == gAofs[sid] now (tShard impersonated)
    tAof = null;
    tShard = saveShard;
    setAllocShard(saveAlloc);
}

// Serve a broadcast CLIENT UNBLOCK section on THIS shard (phase 2.5b): look the
// target id up in this thread's own conn registry and wake it if parked. The
// requester already validated the form (see executeCommand); each shard replies
// :1 (found + unblocked) or :0 and the sumInt merge yields the client's answer.
// A locally-parked conn wakes via its blockEvt; a conn parked as a REQUESTER of
// a remote block (shardFireBlocking) picks its unblockReq up at the next block
// tick and cancels its remote park through the pending.
private ShardPending* drainClientUnblock(const ref RVal cmd, ref ByteBuffer reply) nothrow
{
    import dreads.commands : parseLong;
    import dreads.stream : nowMs;

    long id = 0;
    cast(void) parseLong(cmd.arr[2].str, id);
    immutable ubyte mode = cmd.arr.length == 4
        && eqICDebug(cmd.arr[3].str, "ERROR") ? 2 : 1;
    // CLIENT PAUSE holds blocked clients in place (see clientCmd's UNBLOCK)
    immutable paused = gPauseUntilMs != 0 && nowMs() < gPauseUntilMs;
    long unblocked = 0;
    if (!paused && id >= 0)
    {
        auto s = connById(cast(ulong) id);
        auto p = s.isNull ? null : &s.get();
        if (p !is null && p.blocked)
        {
            p.unblockReq = mode;
            if (p.blockEvtInit)
                p.blockEvt.emit(); // wake it; the block loop honours unblockReq
            if (p.streamWait)
                wakeStreams();
            if (!p.remoteBlock && p.remotePend !is null)
            {
                // Parked as the REQUESTER of a remote block (shardFireBlocking,
                // on this very thread): write the cancel NOW and kick every
                // shard so the owner's parked fiber observes it immediately.
                // The :1 reply is DEFERRED (see the drain's watcher): Redis's
                // contract is that when CLIENT UNBLOCK returns, the unblock has
                // HAPPENED — a test reads INFO commandstats right after, and
                // the owner's stats must already be written.
                import core.atomic : atomicStore;
                import dreads.shard : gShardCount, shardEnqueue, shardWake,
                    ShardMsg, tShard;

                atomicStore(p.remotePend.cancel, cast(ubyte)(mode == 2 ? 3 : 2));
                static immutable ubyte[1] kb = [0];
                if (gThreadsPolicy)
                    foreach (uint t; 0 .. gConfig.threads)
                        threadSend(t, kb[], null, 0, TMsg.kick);
                else
                foreach (uint s2; 0 .. gShardCount)
                    if (s2 != tShard)
                    {
                        shardEnqueue(s2, kb[], null, tShard, ShardMsg.blockKick);
                        shardWake(s2);
                    }
                return p.remotePend; // caller defers the :1 until this completes
            }
            unblocked = 1;
        }
    }
    repInt(reply, unblocked);
    return null;
}

// Deferred CLIENT UNBLOCK reply (phase 2.5c): wait until the cancelled remote
// park completes — its pending goes ready, or the slot's acquire-generation
// moves (the conn already reaped and reused it) — then send the :1 to the
// broadcast's requester. Runs in its own fiber on the conn's router thread.
private void watchUnblockDone(ShardPending* wp, uint gen, uint reqShard, void* pend) nothrow
{
    import core.time : msecs;
    import dreads.shard : shardEnqueue, shardWake, ShardMsg;

    for (;;)
    {
        if (wp.ready || wp.genq != gen)
            break;
        immutable ec = wp.done.emitCount;
        if (wp.ready || wp.genq != gen)
            break;
        try
            cast(void) wp.done.waitUninterruptible(msecs(BLOCK_POLL_MS), ec);
        catch (Exception)
        {
        }
    }
    ByteBuffer rb;
    repInt(rb, 1);
    if (gThreadsPolicy)
    {
        threadSend(reqShard, rb.data, pend, 0, TMsg.reply);
        return;
    }
    shardEnqueue(reqShard, rb.data, pend, 0, ShardMsg.reply);
    shardWake(reqShard);
}

// Fan a fire-and-forget publish (keyspace notification / script publish) out
// to every OTHER shard's local subscriber registry (phase 2.5c). Callers gate
// on gSubTotal — with no subscriber anywhere this is never reached. Runs on
// whichever shard thread generated the event (the enqueue writes only this
// thread's own SPSC lanes).
private void shardPubFanout(scope const(char)[] chan, scope const(char)[] msg) nothrow
{
    import dreads.shard : gShardCount, tShard, ShardMsg;

    if (gThreadsPolicy)
    {
        threadPubFanout(chan, msg);
        return;
    }
    // (none of it waits: the drain may be the caller, and others use the same buffers)
    static ByteBuffer pb; // TLS: one staging per shard thread
    pb.clear();
    immutable size_t len = 4 + chan.length + msg.length;
    auto raw = pb.freeSpace(len);
    if (raw.length < len)
        return; // OOM: drop the cross-shard fanout, keep the broker up
    auto space = raw[0 .. len];
    *cast(uint*) space.ptr = cast(uint) chan.length;
    space[4 .. 4 + chan.length] = cast(const(ubyte)[]) chan[];
    space[4 + chan.length .. $] = cast(const(ubyte)[]) msg[];
    pb.grow(len);
    foreach (uint s2; 0 .. gShardCount)
        if (s2 != tShard)
        {
            sendNoWait(s2, pb.data, ShardMsg.pub, null, tShard);
        }
}

// --- AMQP skin plumbing -----------------------------------------------------
// The AMQP skin's queues ARE lists in the keyspace: these helpers execute a
// synthesized RESP command through the SAME data plane every client write uses
// — self-shard direct dispatch (with the full write tail: epoch, wakes, AOF)
// or a synchronous cross-shard hop. Runs on AMQP connection fibers.
// UNDER RAFT the other protocols are served by the leader alone, like a RESP write: what
// they write goes through the log, and what they confirm is committed.

private struct SkinConn
{
    TCPConnection tcp;
    ulong id;
}

private SkinConn[] tSkinConns; // (raft) this thread's connections of the other protocols
private ulong tSkinConnSeq;

private shared ulong gLedInFull; // the term in which that was so

/// A node leads from its election on, and may still have to apply what the last leader confirmed, or what it had itself
/// before a stop: until then nobody reads here (a partition with an older end, or beginning, was told). False: it does not
/// lead any more.
private bool leadsInFull() nothrow @trusted
{
    import dreads.shard : gShardCount, shardOfSlot;
    import dreads.slots : keyToSlot;
    import std.conv : to;

    immutable term = gReplicator.currentTerm;
    if (atomicLoad(gLedInFull) == term)
        return true;
    try
    {
        // (whatever is applied in a shard before its mark was in the log before it)
        ulong told;
        immutable all = sharded() && !gThreadsPolicy ? gShardCount : 1;
        for (int i, n; n < all; i++)
        {
            immutable key = i.to!string;
            immutable at = all == 1 ? 0 : cast(uint) shardOfSlot(keyToSlot(key));
            if (told >> at & 1)
                continue;
            told |= 1UL << at;
            n++;
            ByteBuffer mark;
            repArrayHeader(mark, 5);
            foreach (w; ["dreads.amqpdone", key, "{" ~ key ~ "}", "0", "0"])
                repBulk(mark, w);
            skinStage(mark.data, gConfig.amqpDb);
        }
        skinFlush();
    }
    catch (Exception)
        return false;
    if (!gReplicator.isLeader || gReplicator.currentTerm != term)
        return false;
    atomicStore(gLedInFull, term);
    return true;
}

/// Every connection of another protocol runs in here.
private void skinServe(TCPConnection conn, scope void delegate() nothrow serve, bool kafka = false) nothrow @trusted
{
    import dreads.kafka : kafkaReady;

    if (gReplicator is null)
    {
        if (kafka)
            kafkaReady();
        return serve();
    }
    if (!gReplicator.isLeader)
    {
        conn.close(); // clients try the next node of their list
        return;
    }
    if (!leadsInFull())
    {
        conn.close();
        return;
    }
    if (kafka)
    {
        import dreads.kafka : kafkaAclPrime;

        kafkaReady();
        kafkaAclPrime(); // the bindings may have come through the log
    }
    immutable id = ++tSkinConnSeq;
    tSkinConns ~= SkinConn(conn, id);
    scope (exit)
        foreach (i, ref k; tSkinConns)
            if (k.id == id)
            {
                k = tSkinConns[$ - 1];
                tSkinConns[$ - 1] = SkinConn.init;
                tSkinConns = tSkinConns[0 .. $ - 1];
                (() @trusted => tSkinConns.assumeSafeAppend())();
                break;
            }
    serve();
}

/// No longer the leader: end them before one confirms what was not written.
private void skinsDrop() nothrow @trusted
{
    foreach (ref k; tSkinConns)
    {
        auto tcp = k.tcp;
        k.tcp = TCPConnection.init;
        tcp.close(); // (shuts the socket down: who serves it reads its end)
    }
}

private bool isLost(scope const(ubyte)[] reply) nothrow @nogc
{
    return reply.length > 9 && cast(const(char)[]) reply[0 .. 9] == "-READONLY";
}

/// A write of another protocol through the log. False: not written, connections closed.
private bool skinWrite(scope const(ubyte)[] raw, uint db, ref ByteBuffer reply) nothrow
{
    import dreads.stream : nowMs;

    ByteBuffer got; // (`reply` may be a static that others use while this one waits)
    if (sharded())
        raftWriteViaHop(raw, cast(ushort) db, got);
    else
    {
        bool ok = false;
        if (tScriptHold) // its writes come first in the log
        {
            ByteBuffer own;
            own.append(raw);
            scriptHoldWait();
            return skinWrite(own.data, db, reply);
        }
        try
            ok = gReplicator.proposeWrite(raw, nowMs(), cast(ushort) db, got);
        catch (Exception)
        {
        }
        if (!ok)
            repError(got, "READONLY You can't write against a read only replica.");
    }
    immutable lost = isLost(got.data);
    if (lost)
        skinsDrop();
    reply.clear();
    reply.append(got.data);
    return !lost;
}

// Writes on their way to the log, in order; whoever has something to confirm waits for
// those there were (skinFlush).
private void*[] tSkinOut;
private size_t tSkinNext;
private ulong tSkinSent, tSkinDone;
private bool tSkinReaps;
private enum SKIN_OUT_MAX = 1024;

private void skinStage(scope const(ubyte)[] raw, uint db) nothrow @trusted
{
    import dreads.stream : nowMs;

    if (tSkinSent - tSkinDone >= SKIN_OUT_MAX)
    {
        ByteBuffer own;
        own.append(raw);
        skinFlush();
        return skinStage(own.data, db);
    }
    void* h;
    if (sharded())
    {
        h = raftWriteSend(raw, cast(ushort) db, false);
    }
    else
    {
        if (tScriptHold)
        {
            ByteBuffer own;
            own.append(raw);
            scriptHoldWait();
            return skinStage(own.data, db);
        }
        h = gReplicator.proposeAsync(raw, nowMs(), cast(ushort) db);
        if (h is null)
            return skinsDrop();
    }
    tSkinOut ~= h;
    tSkinSent++;
}

/// Wait until what this thread's connections wrote is committed and applied.
private void skinFlush() nothrow @trusted
{
    import dreads.shard : releaseShardPending, ShardPending, shardWake;
    import core.time : usecs;
    import vibe.core.core : sleep;

    immutable upTo = tSkinSent;
    if (tSkinDone >= upTo)
        return;
    if (sharded())
        shardWake(0);
    while (tSkinDone < upTo)
    {
        if (tSkinReaps) // another fiber does it
        {
            try
                sleep(50.usecs);
            catch (Exception)
            {
            }
            continue;
        }
        tSkinReaps = true;
        auto h = tSkinOut[tSkinNext++];
        bool lost;
        if (sharded())
        {
            auto p = cast(ShardPending*) h;
            awaitShardPending(p);
            lost = isLost(p.data);
            releaseShardPending(p);
        }
        else
        {
            ByteBuffer got;
            try
                lost = !gReplicator.awaitWrite(h, got);
            catch (Exception)
                lost = true;
        }
        if (lost)
            skinsDrop();
        if (tSkinNext == tSkinOut.length)
        {
            tSkinOut = tSkinOut[0 .. 0];
            tSkinOut.assumeSafeAppend();
            tSkinNext = 0;
        }
        tSkinDone++;
        tSkinReaps = false;
    }
}

private void amqpDataExec(scope const(char)[][] args, ref ByteBuffer reply,
        int db = -1) nothrow @trusted
{
    import dreads.acl : aclCmdIndex;
    import dreads.commands : cmdWriteByIdx;
    import dreads.shard : tShard, acquireShardPending, releaseShardPending,
        shardEnqueue, shardWake, ShardMsg, shardOfSlot;
    import dreads.slots : keyToSlot;

    if (db < 0)
        db = cast(int) gConfig.amqpDb; // default: the AMQP skin's configured db
    static ByteBuffer raw; // TLS: the synthesized RESP bytes
    raw.clear();
    repArrayHeader(raw, args.length);
    foreach (a; args)
        repBulk(raw, a);
    static Arena arena; // TLS scratch
    arena.reset();
    RVal cmd;
    size_t pp = 0;
    if (parseValue(raw.data, pp, arena, cmd) != ParseStatus.ok)
        return;
    immutable opcode = aclCmdIndex(args[0]);
    if (gReplicator !is null)
    {
        import dreads.aclcat : cmdIx;

        if (!gReplicator.isLeader)
            skinsDrop();
        if (raftLogsByIdx(opcode))
        {
            if (opcode == cmdIx!"lpop")
            {
                // consumers ask an empty queue all the time: that is not for the log
                ByteBuffer len;
                const(char)[][2] q = ["llen", args[1]];
                const(char)[] key = args[1];
                immutable counted = args.length > 2;
                ByteBuffer own;
                own.append(raw.data);
                amqpDataExec(q[], len, db);
                if (len.length < 2 || len.data[1] == '0')
                {
                    reply.clear();
                    reply.append(counted ? "*-1\r\n" : "$-1\r\n");
                    return;
                }
                cast(void) skinWrite(own.data, cast(uint) db, reply);
                return;
            }
            cast(void) skinWrite(raw.data, cast(uint) db, reply);
            return;
        }
        if (tSkinDone < tSkinSent) // a read sees what was written before it
        {
            ByteBuffer own;
            own.append(raw.data);
            skinFlush();
            raw.clear();
            raw.append(own.data);
            arena.reset();
            pp = 0;
            cast(void) parseValue(raw.data, pp, arena, cmd);
        }
    }
    immutable owner = sharded() ? cast(int) shardOfSlot(keyToSlot(cmd.arr[1].str)) : cast(int) tShard;
    reply.clear();
    if (gThreadsPolicy) // (every partition is here)
        partBegin(owner);
    scope (exit)
        if (gThreadsPolicy)
            partEndKeep(owner, reply);
    if (!sharded() || cast(uint) owner == tShard)
    {
        gRespProto = 2;
        gWriteNoOp = false;
        {
            // ambient db: the AOF prefixes a `SELECT <gNotifyDb>` frame on
            // change and notifications name their channel by it. Without this,
            // a skin write after a RESP client's SELECT n was framed under n —
            // replaying broker state into a USER db (latent AOF corruption).
            import dreads.notify : gNotifyDb;

            gNotifyDb = db;
        }
        cast(void) dispatchWrite(cmd, *(sharded() ? myKeyspace2(cast(uint) db) : &gDbs[db]), reply, arena, 0, opcode);
        if (didWrite(opcode, reply.data))
        {
            noteWrite(cmd);
            signalWritten(db, *(sharded() ? myKeyspace2(cast(uint) db) : &gDbs[db]), cmd);
            if (myAof().enabled)
            {
                import dreads.commands : propagationOverride;

                if (!propagationOverride.empty)
                    myAof().append(propagationOverride.data);
                else
                    myAof().appendIR(cmd, opcode, raw.data);
            }
        }
        {
            import dreads.commands : propagationOverride;

            propagationOverride.clear();
        }
        if (gNotifyGate)
            flushPendingNotify();
        flushTracking(0);
        return;
    }
    // cross-shard: synchronous hop (AMQP fibers may block; the drain delivers).
    // hb is a STACK-local, not a TLS static: shardEnqueue yields under ring
    // backpressure, and a shared static would be clobbered by another AMQP
    // fiber's hop during that yield (its hop bytes would then replay ours).
    auto p = acquireShardPending();
    ByteBuffer hb;
    appendHopCmd(hb, cmd, raw.data, opcode, cast(uint) db, cast(void*) p);
    if (hb.length == 0)
    {
        // OOM: appendHopCmd staged nothing. Don't enqueue an empty hop and then
        // block forever on a reply that never comes — release the pending and
        // return an empty reply (surfaced to the client as a failed command).
        releaseShardPending(p);
        reply.clear();
        return;
    }
    shardEnqueue(cast(uint) owner, hb.data, null, tShard, ShardMsg.cmd);
    shardWake(cast(uint) owner);
    while (!p.ready)
    {
        immutable ec = p.done.emitCount;
        if (p.ready)
            break;
        try
            p.done.wait(ec);
        catch (Exception)
        {
        }
    }
    // Re-clear AFTER the park: `reply` is a caller-shared TLS static (gAmqpPop's
    // rb2 etc). Another AMQP fiber that ran its own amqpDataExec while we were
    // parked left its bytes in this same buffer; without this re-clear we would
    // parse the leading reply = the other consumer's message (misdelivery).
    // Everything from here to the caller's parse is yield-free.
    reply.clear();
    reply.append(p.data);
    releaseShardPending(p);
}

/// STAGING variant of amqpDataExec for the LIVE publish RPUSH: a local key is
/// applied inline (identical to amqpDataExec's local path); a REMOTE key has its
/// hop FIRED without waiting and the pending returned. The caller (the AMQP serve
/// loop) collects the pendings across a network batch and reaps them all at the
/// flush boundary — so a pipelined publisher's cross-shard hops OVERLAP instead
/// of each paying a full round-trip (the s4 hop tax). The reply is discarded (an
/// RPUSH's :length is unused by the publish path). Returns the pending, or null
/// when it applied locally / had nothing to stage (OOM). MIRRORS the RESP shard
/// hop staging (c.shardPends) but stays entirely off the RESP path.
// Apply an AMQP live-publish RPUSH on THIS shard's keyspace, building the command
// RVal STRAIGHT from the key/record slices — no RESP text synthesize + re-parse.
// Used by BOTH the local publish path AND the ShardMsg.amqpPush owner handler, so
// a hopped publish costs the same as a local one minus the SPSC transfer (the
// generic hop's synthesize-on-producer / parse-on-owner / hop-encode / hop-decode
// are all gone). AOF, when enabled, still needs the RESP bytes for its record, so
// that (cold) branch synthesizes them and keeps the IR-compressed encoding.
private void amqpApplyRpush(int db, scope const(char)[] key, scope const(char)[] record) nothrow @trusted
{
    import dreads.acl : aclCmdIndex;
    import dreads.commands : propagationOverride;

    static int rpushOp = -2; // resolved once
    if (rpushOp == -2)
        rpushOp = aclCmdIndex("rpush");
    static Arena arena;
    arena.reset();
    static ByteBuffer reply, raw;
    reply.clear();
    gRespProto = 2;
    gWriteNoOp = false;
    {
        import dreads.notify : gNotifyDb;

        gNotifyDb = db;
    }
    immutable aofOn = myAof().enabled;
    auto ks = sharded() ? myKeyspace2(cast(uint) db) : &gDbs[db];
    RVal cmd;
    RVal[3] argv = void;
    if (aofOn)
    {
        // AOF's record is the RESP bytes: synthesize + parse so the args are
        // slices INTO raw and the IR encoding still applies.
        raw.clear();
        repArrayHeader(raw, 3);
        repBulk(raw, "rpush");
        repBulk(raw, key);
        repBulk(raw, record);
        size_t pp = 0;
        if (parseValue(raw.data, pp, arena, cmd) != ParseStatus.ok)
            return;
    }
    else
    {
        // no AOF: build the RVal in place, ZERO synthesis.
        argv[0].type = RType.BulkString;
        argv[0].str = "rpush";
        argv[1].type = RType.BulkString;
        argv[1].str = key;
        argv[2].type = RType.BulkString;
        argv[2].str = record;
        cmd.type = RType.Array;
        cmd.arr = argv[]; // stack-local; dispatch below is yield-free so it stays valid
    }
    cast(void) dispatch(cmd, *ks, reply, arena, 0, rpushOp);
    if (!gWriteNoOp && reply.length && reply.data[0] != '-')
    {
        noteWrite(cmd);
        signalWritten(db, *ks, cmd);
        if (aofOn)
        {
            if (!propagationOverride.empty)
                myAof().append(propagationOverride.data);
            else
                myAof().appendIR(cmd, rpushOp, raw.data);
        }
    }
    propagationOverride.clear();
    if (gNotifyGate)
        flushPendingNotify();
    flushTracking(0);
}

private void amqpPushStage(scope const(char)[][] args, int db = -1) nothrow @trusted
{
    import dreads.shard : tShard, shardEnqueue, shardWake, ShardMsg, shardOfSlot;
    import dreads.slots : keyToSlot;

    if (db < 0)
        db = cast(int) gConfig.amqpDb;
    // args = ["rpush", key, record] (installed by amqpInstallHooks).
    auto key = args[1];
    auto record = args[2];
    if (gReplicator !is null)
    {
        static ByteBuffer cmd; // (copied before anything waits)
        cmd.clear();
        repArrayHeader(cmd, args.length);
        foreach (a; args)
            repBulk(cmd, a);
        gRespProto = 2;
        return skinStage(cmd.data, cast(uint) db);
    }
    immutable owner = sharded() ? cast(int) shardOfSlot(keyToSlot(key)) : cast(int) tShard;
    if (gThreadsPolicy)
    {
        partBegin(owner);
        amqpApplyRpush(db, key, record);
        partEnd(owner);
        aofAnnounce();
        return;
    }
    if (!sharded() || cast(uint) owner == tShard)
    {
        amqpApplyRpush(db, key, record); // local: direct RVal apply, no synthesis
        return;
    }
    // remote shard: FIRE-AND-FORGET a DEDICATED amqpPush hop carrying [u16 db]
    // [u16 keyLen][key][record] RAW — no RESP synthesis, no RVal hop-encode. We do
    // NOT wait for an ack: shardEnqueue only returns once the bytes are COPIED into
    // the owner's SPSC ring, and the owner drains its ring in FIFO order in THIS
    // process — so "in the ring" is a PROMISE the work will be applied, as binding
    // as "applied". The only loss window (in-ring, not-yet-drained) is microseconds
    // and strictly INSIDE the everysec-AOF window the confirm already accepts (a
    // process crash there loses in-memory data whether it was applied or merely
    // enqueued). Dropping the ack removes the whole return trip: no reply hop, no
    // reap, no pending, one cross-thread wake instead of two. tag=null.
    if (key.length > 0xFFFF)
        return; // absurd key: drop (never happens for amq.q.* names)
    ByteBuffer hb; // STACK-local (shardEnqueue copies it into the ring before returning)
    hb.appendByte(cast(char)(db >> 8));
    hb.appendByte(cast(char)(db & 0xFF));
    hb.appendByte(cast(char)(key.length >> 8));
    hb.appendByte(cast(char)(key.length & 0xFF));
    hb.append(key);
    hb.append(record);
    shardEnqueue(cast(uint) owner, hb.data, null, tShard, ShardMsg.amqpPush);
    shardWake(cast(uint) owner);
}

/// Kafka group-coordinator hop: run ONE FSM op on the shard owning
/// `routingKey` ("kafka.cg.<group>" — same slot as the group's offsets hash).
/// Same shard = direct call; cross-shard = ShardMsg.kafkaGroup + pending wait
/// (the amqpDataExec pattern). An empty reply means the hop failed (OOM) —
/// callers treat it as a retryable error.
private void kafkaGroupHopImpl(scope const(char)[] routingKey,
        scope const(ubyte)[] req, ref ByteBuffer reply) nothrow @trusted
{
    import dreads.kafkagroup : kgroupApply;
    import dreads.shard : tShard, acquireShardPending, releaseShardPending, ShardMsg, shardOfSlot;
    import dreads.slots : keyToSlot;

    immutable owner = sharded() ? cast(int) shardOfSlot(keyToSlot(routingKey))
        : cast(int) tShard;
    immutable at = gThreadsPolicy ? partHome(owner) : cast(uint) owner; // (which thread has the group)
    if (!sharded() || at == tShard)
    {
        kgroupApply(req, reply);
        return;
    }
    auto pnd = acquireShardPending();
    // hb is STACK-local: shardEnqueue yields under ring backpressure and a TLS
    // static would be clobbered by another fiber's hop during that yield.
    ByteBuffer hb;
    auto space = hb.freeSpace(8 + req.length);
    if (space.length < 8 + req.length)
    {
        releaseShardPending(pnd);
        reply.clear(); // empty reply = failed hop (caller retries)
        return;
    }
    *cast(ulong*) space.ptr = cast(ulong) cast(void*) pnd;
    space[8 .. 8 + req.length] = req[];
    hb.grow(8 + req.length);
    skinSend(at, hb.data, tShard, ShardMsg.kafkaGroup);
    while (!pnd.ready)
    {
        immutable ec = pnd.done.emitCount;
        if (pnd.ready)
            break;
        try
            pnd.done.wait(ec);
        catch (Exception)
        {
        }
    }
    // re-clear AFTER the park: `reply` may be a caller-shared TLS static that
    // another fiber wrote to while we were parked (see amqpDataExec).
    reply.clear();
    reply.append(pnd.data);
    releaseShardPending(pnd);
}

// Kafka fetch fast path: when THIS thread owns the key, walk the packed list
// segment and append [offset i64][stored blob] per record straight into the
// response buffer — no synthesized RESP, no LRANGE reply, no re-copy. The
// stored blob is already verbatim wire bytes ([size i32][MessageSet v1
// message]); the offset is implicit (= list index), stamped here on the fly.
private int kafkaFetchDirect(scope const(char)[] key, long from, int maxN,
        scope int delegate(scope const(ubyte)[] blob) @nogc nothrow sink) nothrow @trusted
{
    import dreads.shard : tShard, shardOfSlot;
    import dreads.slots : keyToSlot;
    import dreads.obj : ObjType;
    import dreads.list : ListSeekHint;

    immutable owner = sharded() ? cast(uint) shardOfSlot(keyToSlot(key)) : tShard;
    if (owner != tShard && !gThreadsPolicy)
        return -1; // not the owner: caller takes the data-plane hop
    immutable take = gThreadsPolicy && !tKafkaHeld; // (every partition is here)
    if (take)
        partBegin(owner);
    scope (exit)
        if (take)
            partEnd(owner);
    bool wrong;
    auto ks = sharded() ? myKeyspace2(gConfig.kafkaDb) : &gDbs[gConfig.kafkaDb];
    auto obj = ks.lookupTyped(key, ObjType.list, wrong);
    if (wrong || obj is null || maxN <= 0 || from < 0)
        return 0;
    // Where each reader goes on: one that reads on and on would otherwise pay O(from) for
    // each fetch, quadratic over the partition. It is found by the partition and the offset
    // where the last fetch ended, so any number of readers have theirs; what is found holds
    // or is not used (walkRangeHinted).
    static ListSeekHint[256] tFetchCur; // TLS
    ulong kh = 1469598103934665603UL;
    foreach (ch; key)
    {
        kh ^= ch;
        kh *= 1099511628211UL;
    }
    static ref ListSeekHint place(ulong kh, size_t at) @nogc nothrow
    {
        immutable x = (kh ^ at) * 0x9E37_79B9_7F4A_7C15UL;
        return tFetchCur[cast(size_t)(x >> 56)];
    }

    auto h = place(kh, cast(size_t) from);
    int cnt = 0;
    cast(void) obj.list.walkRangeHinted(h, from, cast(size_t) maxN,
            (const(char)[] v) @nogc nothrow {
        if (sink(cast(const(ubyte)[]) v) != 0)
            return 1; // sink asked to stop (budget filled)
        cnt++;
        return 0;
    });
    if (cnt)
        place(kh, h.idx) = h;
    return cnt;
}

private bool tKafkaHeld; // kafkaHold has the partition

private bool kafkaHold(scope const(char)[] key, scope void delegate() nothrow fn) nothrow @trusted
{
    import dreads.shard : tShard, shardOfSlot;
    import dreads.slots : keyToSlot;

    immutable owner = sharded() ? cast(uint) shardOfSlot(keyToSlot(key)) : tShard;
    if (!gThreadsPolicy)
    {
        if (owner != tShard)
            return false;
        fn();
        return true;
    }
    partBegin(owner);
    tKafkaHeld = true;
    fn();
    tKafkaHeld = false;
    partEnd(owner);
    return true;
}

/// The number in the string `key`, which is of this thread's shard (threads: of any partition), or 0.
private long kafkaNumberDirect(scope const(char)[] key) nothrow @trusted
{
    import dreads.obj : ObjType;
    import dreads.shard : shardOfSlot;
    import dreads.slots : keyToSlot;

    immutable take = gThreadsPolicy && !tKafkaHeld; // (also in a kafkaStep: what is looked at is the partition entered, not those held)
    immutable owner = take ? cast(uint) shardOfSlot(keyToSlot(key)) : 0;
    if (take)
        partBegin(owner);
    scope (exit)
        if (take)
            partEnd(owner);
    bool wrong;
    auto ks = sharded() ? myKeyspace2(gConfig.kafkaDb) : &gDbs[gConfig.kafkaDb];
    auto o = ks.lookupTyped(key, ObjType.str, wrong);
    if (wrong || o is null)
        return 0;
    char[24] room = void;
    long n;
    foreach (c; o.str.bytes(room))
        if (c >= '0' && c <= '9')
            n = n * 10 + (c - '0');
    return n;
}

/// See gKafkaUnit.
private bool kafkaUnit(scope const(char)[][][] commands, ref ByteBuffer o) nothrow @trusted
{
    ByteBuffer unit, one;
    size_t size = 64;
    foreach (c; commands)
        foreach (x; c)
            size += x.length + 16;
    cast(void) unit.freeSpace(size);
    repArrayHeader(unit, 2 + commands.length);
    repBulk(unit, "MULTI");
    repBulk(unit, "");
    foreach (c; commands)
    {
        one.clear();
        repArrayHeader(one, c.length);
        foreach (x; c)
            repBulk(one, x);
        repBulk(unit, cast(const(char)[]) one.data);
    }
    return skinWrite(unit.data, gConfig.kafkaDb, o) && o.length && o.data[0] == '*';
}

/// See gKafkaStep.
private bool kafkaStep(scope const(char)[] key, scope void delegate() nothrow fn) nothrow @trusted
{
    import dreads.shard : tShard, shardOfSlot;
    import dreads.slots : keyToSlot;

    if (gThreadsPolicy)
    {
        immutable all = 1UL << cast(uint) shardOfSlot(keyToSlot(key));
        partOuterLock(all);
        fn();
        partOuterUnlock();
        return true;
    }
    if (sharded() && cast(uint) shardOfSlot(keyToSlot(key)) != tShard)
        return false;
    fn();
    return true;
}

/// See gKafkaCut.
private bool kafkaCut(scope const(char)[] key, scope const(char)[] baseKey, long drop, long base) nothrow @trusted
{
    import core.stdc.stdio : snprintf;
    import dreads.kafka : cutApply;
    import dreads.kafkagroup : KGOP_CUT;
    import dreads.shard : shardOfSlot;
    import dreads.slots : keyToSlot;

    ByteBuffer o;
    if (gReplicator !is null)
    {
        char[24] a = void, b = void;
        const(char)[][4] trim = ["ltrim", key, cast(const(char)[]) a[0 .. snprintf(a.ptr, a.length, "%lld", drop)], "-1"];
        const(char)[][3] set = ["set", baseKey, cast(const(char)[]) b[0 .. snprintf(b.ptr, b.length, "%lld", base)]];
        const(char)[][][2] both = [trim[], set[]];
        return kafkaUnit(both[], o);
    }
    if (gThreadsPolicy)
    {
        immutable all = 1UL << cast(uint) shardOfSlot(keyToSlot(key));
        partOuterLock(all);
        cutApply(key, drop, base, o);
        partOuterUnlock();
    }
    else
    {
        ByteBuffer req;
        req.appendByte(cast(char) KGOP_CUT);
        immutable char[2] len = [cast(char)(key.length >> 8), cast(char) key.length];
        req.append(len[]);
        req.append(key);
        foreach (v; [drop, base])
            foreach_reverse (b; 0 .. 8)
                req.appendByte(cast(char)(v >> b * 8));
        kafkaGroupHopImpl(key, req.data, o);
    }
    return o.length >= 2 && o.data[0] == 0 && o.data[1] == 0;
}

private long kafkaLenDirect(scope const(char)[] key) nothrow @trusted
{
    import dreads.shard : tShard, shardOfSlot;
    import dreads.slots : keyToSlot;
    import dreads.obj : ObjType;

    immutable owner = sharded() ? cast(uint) shardOfSlot(keyToSlot(key)) : tShard;
    if (owner != tShard && !gThreadsPolicy)
        return -1;
    immutable take = gThreadsPolicy && !tKafkaHeld;
    if (take)
        partBegin(owner);
    scope (exit)
        if (take)
            partEnd(owner);
    bool wrong;
    auto ks = sharded() ? myKeyspace2(gConfig.kafkaDb) : &gDbs[gConfig.kafkaDb];
    auto obj = ks.lookupTyped(key, ObjType.list, wrong);
    if (wrong || obj is null)
        return 0;
    return cast(long) obj.list.length;
}

// myKeyspace under a different name to dodge the local import shadowing above
private Keyspace* myKeyspace2(uint db) nothrow @trusted
{
    import dreads.shard : myKeyspace;

    return myKeyspace(db);
}

/// Threads policy: consumers of an empty queue, and who waits for SQS messages, are told by the partition.
private void dryHooks() nothrow
{
    import dreads.amqpdry : dryInParts, gDryAsk, gDryTell;

    dryInParts(); // (the main thread; for the others see amqpListenHere)
    gDryAsk = (scope const(char)[] key, scope void delegate() nothrow fn) nothrow {
        import dreads.shard : shardOfSlot;
        import dreads.slots : keyToSlot;

        immutable p = cast(uint) shardOfSlot(keyToSlot(key));
        partBegin(p);
        fn();
        partEnd(p);
    };
    gDryTell = (uint dst, scope const(char)[] key, ulong meta) nothrow {
        auto inb = gThreadIn[dst];
        if (!inb.lanes[tThread].push(cast(const(ubyte)[]) key, null, meta, TMsg.amqpDry))
            return false;
        inb.wake();
        return true;
    };
}

private void amqpInstallHooks() nothrow
{
    import dreads.amqp : gAmqpPush, gAmqpPushStage, gAmqpPushFront, gAmqpPop, gAmqpPopN, gAmqpLen, gAmqpBytes, gAmqpDelKey, gAmqpPeekHead, gAmqpPeekAt, gAmqpOwns, gAmqpCtlFanout, gAmqpCtlKnown, gAmqpMayWait;

    gAmqpPush = (scope const(char)[] key, scope const(char)[] payload) nothrow {
        static ByteBuffer rb; // TLS
        const(char)[][3] a = ["rpush", key, payload];
        amqpDataExec(a[], rb);
    };
    gAmqpPushStage = (scope const(char)[] key, scope const(char)[] payload) nothrow {
        const(char)[][3] a = ["rpush", key, payload];
        amqpPushStage(a[]); // fire the RPUSH (local inline / remote fire-and-forget)
    };
    gAmqpPushFront = (scope const(char)[] key, scope const(char)[] payload) nothrow {
        static ByteBuffer rbf; // TLS
        const(char)[][3] a = ["lpush", key, payload]; // requeue goes to the FRONT
        amqpDataExec(a[], rbf);
    };
    // BATCHED pop — one exec (one cross-shard hop) for up to `count` messages.
    // The reply is copied into the CALLER's buffer: the consumer holds it across
    // yields, so it must not stay in a shared TLS static.
    gAmqpPopN = (scope const(char)[] key, uint count, ref ByteBuffer outRaw) nothrow {
        static ByteBuffer rbN; // TLS: consumed into outRaw before any yield
        char[12] cb = void;
        size_t cl = 0;
        {
            uint v = count == 0 ? 1 : count;
            char[12] tmp = void;
            size_t t = 0;
            while (v > 0) { tmp[t++] = cast(char)('0' + (v % 10)); v /= 10; }
            while (t > 0) cb[cl++] = tmp[--t];
        }
        const(char)[][3] a = ["lpop", key, cast(const(char)[]) cb[0 .. cl]];
        amqpDataExec(a[], rbN);
        outRaw.clear();
        auto d = rbN.data;
        // `*N\r\n...` = N elements; `*-1` / `$-1` / anything else = empty
        if (d.length < 4 || d[0] != '*' || d[1] == '-')
            return 0;
        size_t i = 1;
        int n = 0;
        while (i < d.length && d[i] != '\r')
        {
            if (d[i] < '0' || d[i] > '9')
                return 0;
            n = n * 10 + (d[i] - '0');
            i++;
        }
        if (n <= 0)
            return 0;
        outRaw.append(d[i + 2 .. $]); // the element stream, header stripped
        return n;
    };
    gAmqpPop = (scope const(char)[] key, ref ByteBuffer outPayload) nothrow {
        static ByteBuffer rb2; // TLS
        const(char)[][2] a = ["lpop", key];
        amqpDataExec(a[], rb2);
        // parse $N\r\n<payload>\r\n (nil = $-1)
        auto d = rb2.data;
        if (d.length < 4 || d[0] != '$' || d[1] == '-')
            return false;
        size_t i = 1;
        size_t n = 0;
        while (i < d.length && d[i] != '\r')
        {
            n = n * 10 + (d[i] - '0');
            i++;
        }
        i += 2;
        if (i + n > d.length)
            return false;
        outPayload.clear(); // (the hop yielded: others may have filled it meanwhile)
        outPayload.append(d[i .. i + n]);
        return true;
    };
    {
        import dreads.amqp : gAmqpBack, gAmqpDone, gAmqpForget, gAmqpKeep, gAmqpTake, gAmqpTopo, TOPO_KEY;
        import dreads.amqpkept : keptKey;
        import dreads.dict : fmtLong;

        gAmqpKeep = gConfig.amqpDurableUnacked;
        gAmqpTopo = (scope const(char)[] field, scope const(char)[] value) nothrow {
            ByteBuffer rt;
            const(char)[][4] a = [value.length ? "hset" : "hdel", TOPO_KEY, field, value];
            amqpDataExec(a[0 .. value.length ? 4 : 3], rt);
        };
        gAmqpTake = (scope const(char)[] key, uint count, ref ByteBuffer outRaw, out ulong first) nothrow {
            static ByteBuffer rt, kk; // TLS: consumed before any yield
            char[24] nb = void;
            keptKey(key, kk);
            const(char)[][4] a = ["dreads.amqptake", key, cast(const(char)[]) kk.data, fmtLong(count, nb)];
            amqpDataExec(a[], rt);
            outRaw.clear();
            auto d = rt.data; // *N :first $record...
            size_t at = 0;
            const(char)[] h;
            if (!respLine(d, at, h) || h.length < 2 || h[0] != '*' || h[1] == '-')
                return 0;
            long n, id;
            if (!parseLong(h[1 .. $], n) || !respLine(d, at, h) || !parseLong(h[1 .. $], id))
                return 0;
            first = id;
            outRaw.append(d[at .. $]);
            return cast(int) n - 1;
        };
        gAmqpDone = (scope const(char)[] key, scope const(ulong[2])[] ids) nothrow {
            static ByteBuffer rd, kk; // TLS
            const(char)[][3 + 128] a = void;
            char[24][128] nb = void;
            keptKey(key, kk);
            a[0 .. 3] = ["dreads.amqpdone", key, cast(const(char)[]) kk.data];
            foreach (i, ref p; ids)
                foreach (j; 0 .. 2)
                    a[3 + 2 * i + j] = fmtLong(p[j], nb[2 * i + j]);
            amqpDataExec(a[0 .. 3 + 2 * ids.length], rd);
        };
        gAmqpBack = (scope const(char)[] key, ulong id, scope const(char)[] record) nothrow {
            static ByteBuffer rk, kk; // TLS
            char[24] nb = void;
            keptKey(key, kk);
            const(char)[][5] a = ["dreads.amqpback", key, cast(const(char)[]) kk.data, fmtLong(id, nb), record];
            amqpDataExec(a[], rk);
        };
        gAmqpForget = (scope const(char)[] key) nothrow {
            static ByteBuffer rf, kk; // TLS
            keptKey(key, kk);
            const(char)[][2] a = ["del", cast(const(char)[]) kk.data];
            amqpDataExec(a[], rf);
        };
    }
    gAmqpBytes = (scope const(char)[] key, long enough) nothrow {
        import dreads.dict : fmtLong;

        static ByteBuffer rbB; // TLS
        char[24] nb = void;
        const(char)[][3] a = ["qbytes", key, fmtLong(enough, nb)];
        amqpDataExec(a[], rbB);
        auto d = rbB.data;
        if (d.length < 2 || d[0] != ':')
            return 0L;
        long v = 0;
        size_t i = 1;
        while (i < d.length && d[i] >= '0' && d[i] <= '9')
        {
            v = v * 10 + (d[i] - '0');
            i++;
        }
        return v;
    };
    gAmqpLen = (scope const(char)[] key) nothrow {
        static ByteBuffer rb3; // TLS
        const(char)[][2] a = ["llen", key];
        amqpDataExec(a[], rb3);
        auto d = rb3.data;
        if (d.length < 2 || d[0] != ':')
            return 0L;
        long v = 0;
        size_t i = 1;
        while (i < d.length && d[i] >= '0' && d[i] <= '9')
        {
            v = v * 10 + (d[i] - '0');
            i++;
        }
        return v;
    };
    gAmqpDelKey = (scope const(char)[] key) nothrow {
        static ByteBuffer rbd; // TLS
        const(char)[][2] a = ["del", key];
        amqpDataExec(a[], rbd);
    };
    gAmqpPeekHead = (scope const(char)[] key, ref ByteBuffer outHead) nothrow {
        static ByteBuffer rbk; // TLS
        const(char)[][3] a = ["lindex", key, "0"];
        amqpDataExec(a[], rbk);
        auto d = rbk.data; // $N\r\n<blob>\r\n or $-1 (empty/nil)
        if (d.length < 4 || d[0] != '$' || d[1] == '-')
            return false;
        size_t i = 1, n = 0;
        while (i < d.length && d[i] != '\r')
        {
            n = n * 10 + (d[i] - '0');
            i++;
        }
        i += 2;
        if (i + n > d.length)
            return false;
        outHead.clear(); // (as above)
        outHead.append(d[i .. i + n]);
        return true;
    };
    gAmqpPeekAt = (scope const(char)[] key, long index, ref ByteBuffer outPayload) nothrow {
        import core.stdc.stdio : snprintf;

        static ByteBuffer rbk2; // TLS
        char[24] ib = void;
        immutable n2 = snprintf(ib.ptr, ib.length, "%lld", index);
        const(char)[][3] a = ["lindex", key, cast(const(char)[]) ib[0 .. (n2 > 0 ? n2 : 0)]];
        amqpDataExec(a[], rbk2);
        auto d = rbk2.data;
        if (d.length < 4 || d[0] != '$' || d[1] == '-')
            return false;
        size_t i = 1, n = 0;
        while (i < d.length && d[i] != '\r')
        {
            n = n * 10 + (d[i] - '0');
            i++;
        }
        i += 2;
        if (i + n > d.length)
            return false;
        outPayload.clear(); // (the hop yielded: others may have filled it meanwhile)
        outPayload.append(d[i .. i + n]);
        return true;
    };
    gAmqpOwns = (scope const(char)[] key) nothrow {
        import dreads.shard : tShard, shardOfSlot, sharded;
        import dreads.slots : keyToSlot;

        if (gThreadsPolicy)
            return partHome(cast(uint) shardOfSlot(keyToSlot(key))) == tThread;
        return !sharded() || cast(uint) shardOfSlot(keyToSlot(key)) == tShard;
    };
    if (gThreadsPolicy)
    {
        import dreads.amqp : gAmqpAlone;

        if (gConfig.raftNodeId == 0) // (else what is taken goes by the log, which needs the partition)
            gAmqpAlone = (scope const(char)[] key, bool on) nothrow {
                import dreads.shard : shardOfSlot;
                import dreads.slots : keyToSlot;

                if (on)
                    partOuterLock(1UL << cast(uint) shardOfSlot(keyToSlot(key)));
                else
                    partOuterUnlock();
            };
        dryHooks();
    }
    gAmqpCtlFanout = (scope const(ubyte)[] ctl) nothrow {
        import dreads.shard : gShardCount, tShard, shardEnqueue, shardWake,
            ShardMsg, sharded;

        if (!sharded())
            return;
        if (gThreadsPolicy)
        {
            foreach (uint t; 0 .. gConfig.threads)
                if (t != tThread)
                {
                    tCtlTold[t]++;
                    threadSend(t, ctl, null, tThread, TMsg.amqpCtl);
                }
            tCtlOpen = true;
            return;
        }
        foreach (uint s2; 0 .. gShardCount)
            if (s2 != tShard)
            {
                tCtlTold[s2]++;
                shardEnqueue(s2, ctl, null, tShard, ShardMsg.amqpCtl);
                shardWake(s2);
            }
        tCtlOpen = true;
    };
    gAmqpCtlKnown = &ctlKnown;
    gAmqpMayWait = () nothrow => Task.getThis() != tDrainer;
}

/// What the threads that serve a skin's clients tell each other, on any of them (shards or threads).
private void skinMsg(ShardMsg kind, scope const(ubyte)[] p, ulong meta) nothrow @trusted
{
    switch (kind)
    {
    case ShardMsg.mqttConnect:
        {
            // MQTT client-id takeover fan-in: close our older session for the id
            import dreads.mqtt : mqttTakeover;

            if (p.length >= 8)
            {
                ulong gen = 0;
                foreach (k; 0 .. 8)
                    gen = (gen << 8) | p[k];
                mqttTakeover(cast(const(char)[]) p[8 .. $], gen);
            }
            return;
        }
    case ShardMsg.mqttResume:
        {
            // cross-shard reconnect handshake: freeze our parked session for this id
            import dreads.mqtt : mqttResumeSignal;

            if (p.length > 9)
            {
                ulong gen = void;
                (cast(ubyte*)&gen)[0 .. 8] = p[1 .. 9];
                mqttResumeSignal(cast(const(char)[]) p[9 .. $], p[0], gen);
            }
            return;
        }
    case ShardMsg.mqttPub:
        {
            // MQTT skin fan-in: deliver to THIS thread's topic trie / retained map
            import dreads.mqtt : mqttDeliverLocal;

            if (p.length >= 12)
            {
                immutable ubyte pubQos = p[1];
                ulong seq = 0;
                foreach (k; 0 .. 8)
                    seq = (seq << 8) | p[2 + k];
                immutable size_t tl = (cast(size_t) p[10] << 8) | p[11];
                // [topic][propsLen u32][props][picksLen u16][picks][payload]
                if (12 + tl + 4 <= p.length)
                {
                    size_t po = 12 + tl;
                    immutable size_t pl = (cast(size_t) p[po] << 24) | (cast(size_t) p[po + 1] << 16)
                        | (cast(size_t) p[po + 2] << 8) | p[po + 3];
                    po += 4;
                    immutable size_t ks = po + pl + 2; // the picks
                    if (ks <= p.length)
                    {
                        immutable size_t kl = (cast(size_t) p[ks - 2] << 8) | p[ks - 1];
                        if (ks + kl <= p.length)
                            mqttDeliverLocal(cast(const(char)[]) p[12 .. 12 + tl],
                                    cast(const(char)[]) p[ks + kl .. $], (p[0] & 1) != 0, seq,
                                    pubQos, null, cast(const(char)[]) p[po .. po + pl], p[ks .. ks + kl], p[0] >> 1);
                    }
                }
            }
            return;
        }
    default:
    }
}

/// How many threads serve clients; between commands `tShard` is this one's number.
private uint servingThreads() nothrow @nogc
{
    import dreads.shard : gShardCount;

    return gThreadsPolicy ? gConfig.threads : gShardCount;
}

/// To another of them. May wait for room, but for a message sent while messages are handled.
private void skinSend(uint to, scope const(ubyte)[] p, ulong meta, ShardMsg k) nothrow
{
    import dreads.shard : shardEnqueue, shardWake;

    if (!gThreadsPolicy)
    {
        if (tInDrain)
            return sendNoWait(to, p, k, null, meta);
        shardEnqueue(to, p, null, meta, k);
        shardWake(to);
        return;
    }
    switch (k)
    {
    case ShardMsg.mqttPub:
        return threadSend(to, p, null, meta, TMsg.mqttPub);
    case ShardMsg.mqttConnect:
        return threadSend(to, p, null, meta, TMsg.mqttConnect);
    case ShardMsg.mqttResume:
        return threadSend(to, p, null, meta, TMsg.mqttResume);
    case ShardMsg.kafkaGroup:
        return threadSend(to, p, null, meta, TMsg.kafkaGroup);
    default:
        assert(false);
    }
}

// Fan an MQTT publish out to every OTHER shard's local topic trie (the MQTT
// skin — same fabric and gating pattern as shardPubFanout). Wire:
// [u8 retain][u16 topicLen][topic][payload]. Retained messages fan out even
// with zero subscribers (every thread's retained map must converge).
// Broadcast an MQTT client-id takeover to every OTHER shard ([MQTT-3.1.4-2]).
// Wire: [u64 gen BE][clientId]. Each shard closes its own older session for id.
private void shardMqttConnBcast(scope const(char)[] clientId, ulong gen) nothrow
{
    import dreads.shard : sharded, tShard;

    if (!sharded())
        return;
    ByteBuffer mb;
    immutable size_t len = 8 + clientId.length;
    auto raw = mb.freeSpace(len);
    if (raw.length < len)
        return; // OOM: drop the broadcast, keep the broker up
    auto space = raw[0 .. len];
    foreach (k; 0 .. 8)
        space[k] = cast(ubyte)(gen >> ((7 - k) * 8));
    space[8 .. $] = cast(const(ubyte)[]) clientId[];
    mb.grow(len);
    foreach (uint s2; 0 .. servingThreads())
        if (s2 != tShard)
            skinSend(s2, mb.data, tShard, ShardMsg.mqttConnect);
}

/// Cross-shard reconnect handshake (dreads.mqtt): ask `dstShard` to freeze the
/// parked session for `clientId`. Payload is just the client id; the receiving
/// drain calls mqttResumeSignal. Fire-and-forget (the reconnecting shard then
/// waits on the session's `frozen` flag).
private void shardMqttResume(uint dstShard, scope const(char)[] clientId, ulong gen) nothrow
{
    import dreads.shard : sharded, tShard;

    if (!sharded())
        return;
    ByteBuffer mb;
    mb.appendByte(cast(char) tShard); // where it goes
    mb.append((cast(const(ubyte)*)&gen)[0 .. gen.sizeof]);
    mb.append(clientId);
    skinSend(dstShard, mb.data, tShard, ShardMsg.mqttResume);
}

private void shardMqttFanout(scope const(char)[] topic, scope const(char)[] msg,
        bool retain, ulong seq, ubyte pubQos, scope const(char)[] props,
        scope const(ubyte)[] picks, ubyte hops, int only) nothrow
{
    import core.atomic : atomicLoad, MemoryOrder;

    import dreads.mqtt : gMqttSubTotal;
    import dreads.shard : sharded, tShard;

    if (!sharded())
        return;
    if (!retain && atomicLoad!(MemoryOrder.raw)(gMqttSubTotal) == 0)
        return;
    // shardEnqueue YIELDS under lane backpressure; if another publisher fiber
    // on this thread enters meanwhile, a single static staging buffer would
    // be cleared/reallocated under the parked fiber's feet (its lane slices
    // would then replay foreign or freed bytes). Fast path keeps the reused
    // TLS buffer; reentrant callers pay a fresh local one.
    static ByteBuffer mb; // TLS staging
    static bool mbBusy;
    ByteBuffer local;
    ByteBuffer* buf = &local;
    if (!mbBusy)
    {
        mbBusy = true;
        buf = &mb;
    }
    scope (exit)
        if (buf is &mb)
            mbBusy = false;
    buf.clear();
    // wire: [retain u8][pubQos u8][seq u64 BE][topicLen u16][topic]
    //       [propsLen u32][props (v5 forwarded properties)]
    //       [picksLen u16][picks (see mqtt.d, sharePicks)][payload]
    // (the first byte also has `hops`, from bit 1)
    // propsLen is u32 (not u16): v5 PUBLISH properties (many/large user-props) can
    // exceed 64KB — bounded only by MQTT_MAX_PACKET. A u16 here silently TRUNCATED
    // >64KB props mid-property, so cross-shard subscribers got a corrupt PUBLISH
    // (dropped) while same-shard subscribers got the full block — inconsistent,
    // silent loss. u32 carries the whole block, matching local delivery.
    immutable size_t plen = props.length;
    immutable size_t len = 12 + topic.length + 4 + plen + 2 + picks.length + msg.length;
    auto raw = buf.freeSpace(len);
    if (raw.length < len)
        return; // OOM: drop the fanout, keep the broker up
    auto space = raw[0 .. len];
    space[0] = cast(ubyte)((retain ? 1 : 0) | hops << 1);
    space[1] = pubQos;
    foreach (k; 0 .. 8)
        space[2 + k] = cast(ubyte)(seq >> ((7 - k) * 8));
    space[10] = cast(ubyte)(topic.length >> 8);
    space[11] = cast(ubyte)(topic.length & 0xFF);
    space[12 .. 12 + topic.length] = cast(const(ubyte)[]) topic[];
    size_t w = 12 + topic.length;
    space[w] = cast(ubyte)(plen >> 24);
    space[w + 1] = cast(ubyte)(plen >> 16);
    space[w + 2] = cast(ubyte)(plen >> 8);
    space[w + 3] = cast(ubyte)(plen & 0xFF);
    w += 4;
    space[w .. w + plen] = (cast(const(ubyte)[]) props)[0 .. plen];
    w += plen;
    space[w] = cast(ubyte)(picks.length >> 8);
    space[w + 1] = cast(ubyte)(picks.length & 0xFF);
    w += 2;
    space[w .. w + picks.length] = picks[];
    w += picks.length;
    space[w .. $] = cast(const(ubyte)[]) msg[];
    buf.grow(len);
    foreach (uint s2; 0 .. servingThreads())
        if (s2 != tShard && (only < 0 || only == s2)) // (from the drain: a session or a shared subscription that moved)
            skinSend(s2, buf.data, tShard, ShardMsg.mqttPub);
}

// Copy a hopped BLOCKING command out of the transient ring slice and park a
// fiber that serves it as a LOCAL blocking command on this owner shard (phase
// 2.5b, see remoteBlockServe). Rare path: the GC alloc for the copy + task is
// fine here (same class as acquireShardPending's pool growth).
private void spawnRemoteBlock(const ref RVal cmd, uint reqShard, ShardPending* pend,
        uint db, bool resp3, bool noBlock, ulong track, int part = -1) nothrow
{
    import dreads.shard : shardEnqueue, shardWake, ShardMsg;

    // re-encode: the RVal's slices die when the drain pops the ring slot; the
    // fiber owns a GC copy (also what roots it for the fiber's lifetime)
    static ByteBuffer enc; // TLS: only the drain fiber runs here, no yield before dup
    enc.clear();
    repArrayHeader(enc, cmd.arr.length);
    foreach (ref a; cmd.arr)
        repBulk(enc, a.str);
    auto bytes = enc.data.dup;
    try
        cast(void) runTask(function (ubyte[] by, uint rq, ShardPending* pd, uint dbx, bool r3,
                bool nb, ulong tr, int pt) nothrow {
            remoteBlockServe(by, rq, pd, dbx, r3, nb, tr, pt);
        }, bytes, reqShard, pend, db, resp3, noBlock, track, part);
    catch (Exception)
    {
        // spawn failed: reply an error so the requester never hangs
        inLine(pend);
        static ByteBuffer eb; // TLS, drain fiber only
        eb.clear();
        repError(eb, "ERR shard: blocking task spawn failed");
        if (gThreadsPolicy)
        {
            threadSend(reqShard, eb.data, cast(void*) pend, 0, TMsg.reply);
            return;
        }
        shardEnqueue(reqShard, eb.data, cast(void*) pend, 0, ShardMsg.reply);
        shardWake(reqShard);
    }
}

/// Who waits from another shard has its place in the line here, or is through: INFO may count it.
private void inLine(ShardPending* pend) nothrow @nogc
{
    import core.atomic : atomicOp;
    import dreads.obj : gBlockedOnWay;

    if (!pend.onWay)
        return;
    pend.onWay = false;
    atomicOp!"-="(gBlockedOnWay, 1);
}

// Serve a hopped BLOCKING command on its key-owner shard, in its own fiber
// (phase 2.5b). A synthetic Conn (remoteBlock=true) stands in for the remote
// client, so the existing block machinery — gWaiters FIFO hand-off, the
// gKeyActivity fan-out, blockWait's tick — runs UNCHANGED against this shard's
// keyspace: the waiter and the wake are finally on the same thread. The
// requester's liveness (peer gone / CLIENT UNBLOCK) travels through
// pend.cancel; we ALWAYS reply — possibly empty on a disconnect — so the
// pending handshake completes and the requester's fiber never leaks.
private void remoteBlockServe(ubyte[] cmdBytes, uint reqShard, ShardPending* pend,
        uint db, bool resp3, bool noBlock, ulong track, int part = -1) nothrow
{
    import dreads.shard : myKeyspace, shardEnqueue, shardWake, ShardMsg;

    ByteBuffer reply;
    Arena arena;
    if (part >= 0)
    {
        // threads policy: this is the partition's home thread. The serve runs
        // under the partition's lock; its waits let go of it (partPark). The
        // count goes up before the first look at the key, so a writer that
        // comes after that look always sees a waiter to report.
        cast(void) partsWaitScript(1UL << part);
        partBegin(cast(uint) part);
        gPartLocks[part].waiters++;
    }
    Conn c; // fiber-local stand-in; NEVER in the conn registry, has no socket
    c.remoteBlock = true;
    c.remotePend = pend;
    c.dbp = myKeyspace(db);
    c.resp3 = resp3;
    c.inExec = noBlock; // MULTI/EXEC: the block loops bail after the first pass
    if (tScriptHold)
        scriptHoldWait();
    gRespProto = resp3 ? 3 : 2; // entry-time forms (nil hoists) in the requester's proto
    c.authed = true; // ACL ran on the requester before the hop (v1 hop contract)
    // gWaiters entries hold Conn* into THIS stack frame — purge before it dies
    scope (exit)
        waitPurgeConn(&c);
    RVal cmd;
    size_t pos = 0;
    bool served = false;
    if (parseCommand(cmdBytes, pos, arena, cmd) == ParseStatus.ok
            && cmd.type == RType.Array && cmd.arr.length > 0)
    {
        auto name = cmd.arr[0].str;
        char[CMD_NAME_MAX] nbuf = void;
        if (name.length <= nbuf.length)
        {
            foreach (i, ch; name)
                nbuf[i] = ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch;
            auto uname = cast(const(char)[]) nbuf[0 .. name.length];
            served = serveBlockingSwitch(c, uname, cmd, reply, arena);
            if (!served)
            {
                // predicate drift (e.g. XREAD with a malformed BLOCK form):
                // plain one-shot dispatch on this owner's keyspace is correct
                cast(void) dispatch(cmd, *c.dbp, reply, arena);
                served = true;
            }
        }
    }
    if (!served)
        repError(reply, "ERR shard: malformed blocking hop");
    if (gNotifyGate) // events queued by the blocking serve (nobody else flushes here)
        flushPendingNotify();
    flushTracking(track & TRACK_ID);
    inLine(pend); // (one that did not have to wait)
    if (part >= 0)
    {
        gPartLocks[part].waiters--;
        partEnd(cast(uint) part);
        aofBeforeReply();
        threadSend(reqShard, reply.data, cast(void*) pend, 0, TMsg.reply);
        return;
    }
    shardEnqueue(reqShard, reply.data, cast(void*) pend, 0, ShardMsg.reply);
    shardWake(reqShard);
}

// Owner shard of a command's first key, or -1 if it is keyless (runs locally on this
// router's own keyspace). `uname` is UPPERCASE (dispatch switch) but getCommandKeys
// matches the LOWERCASE gCmdKeySpecs, so lowercase it back — else every lookup misses
// and the command wrongly runs local (no hop). v1 routes by the FIRST key only.
// Owner shard of a command, or -1 (keyless → local) / SHARD_CROSSSLOT (a multi-key
// command whose keys span slots). `uname` is UPPERCASE; lowercase it for the spec
// tables. Single-key = O(1) first-key; multi-key = all-keys same-slot check.
enum int SHARD_CROSSSLOT = -2;

// Bit 15 of the packed opcode half of a hop section marks a BLOCKING serve
// (phase 2.5b): the owner must NOT dispatch it inline on the drain (a parked
// drain would stall the whole shard) but spawn a fiber that parks against the
// owner's own gWaiters/gKeyActivity (see remoteBlockServe). Command indexes are
// far below 0x8000, so the bit is free inside the 16-bit opcode field.
enum uint HOP_BLOCKING = 0x8000;

// Bit 14: the requester connection negotiated RESP3 (HELLO 3). The owner must
// encode the reply — nil forms, double scores, map/push frames — in the
// REQUESTER's protocol, not whatever its own last local command left in the
// thread-global gRespProto. Carried per hop section; the drain (and a blocking
// fiber) sets gRespProto from it around the dispatch.
enum uint HOP_RESP3 = 0x4000;

// Bit 13: serve the blocking command's NON-blocking form (MULTI/EXEC: Redis
// runs the one-shot equivalent and replies nil when there is nothing to serve).
// The owner fiber sets its synthetic conn's inExec, so the existing block loops
// bail after the first pass — against the OWNER's keyspace, which is the point
// (the local path read the ROUTER's keyspace and saw the wrong data).
enum uint HOP_NOBLOCK = 0x2000;

// Bit 12: sent by the running script (a broadcast redis.call): it must pass where
// a script hold puts every other hop aside.
enum uint HOP_SCRIPT = 0x1000;
/// Of a connection that tracks: its id follows the command (see trackTag).
enum uint HOP_TRACK = 0x0800;
static assert(gCmdCats.length < HOP_TRACK);

// IR-1: the caller resolved the opcode (one lowercase+hash per command, at the
// top of executeCommand) — this only maps it to a slot and a shard.
// A client (any shard) funnels its raft write to shard 0 — where the one raft
// group per node lives — and blocks on a ShardPending for the reply. Shard 0
// FIRES the propose into the log (proposeForClient, fire-and-forget); the OWNING
// shard applies it and delivers the reply straight to this ShardPending. Nothing
// ever parks on a raft slot, so the client-ack LocalManualEvent lives only on the
// client's own shard (never emitted cross-thread). tShard==0 is a self-hop — the
// same uniform path, keeping the client-ack the proven cross-shard hop everywhere.
// Payload [u16 db][raw]; tag = this ShardPending, carried back verbatim.
private void raftWriteViaHop(scope const(ubyte)[] rawCmd, ushort db, ref ByteBuffer o,
        bool fromScript = false, ulong writer = 0) nothrow
{
    import dreads.shard : ShardPending, releaseShardPending, shardWake;

    auto p = cast(ShardPending*) raftWriteSend(rawCmd, db, fromScript, writer);
    shardWake(0);
    awaitShardPending(p);
    o.append(p.data);
    releaseShardPending(p);
}

/// The connection a write comes from, for its own CLIENT TRACKING (NOLOOP). Goes with
/// the write to where it is applied, as gApplyWriter there; 0: it does not track.
private ulong raftWriter(const ref Conn c) nothrow
{
    return c.tracking ? c.id : 0;
}

/// Hand a write to the raft log's shard, without waking it. The reply comes to the
/// ShardPending returned.
private void* raftWriteSend(scope const(ubyte)[] rawCmd, ushort db, bool fromScript, ulong writer = 0) nothrow
{
    import dreads.shard : tShard, acquireShardPending, shardEnqueue, ShardMsg;

    auto p = acquireShardPending();
    ByteBuffer hb; // STACK-local (shardEnqueue may yield under backpressure)
    hb.appendByte(cast(char)(db >> 8 | (fromScript ? 0x80 : 0) | (gRespProto >= 3 ? HOP_DB_RESP3 : 0)));
    hb.appendByte(cast(char)(db & 0xFF));
    hb.append(rawCmd);
    shardEnqueue(0, hb.data, cast(void*) p, tShard | writer << 8, ShardMsg.raftPropose);
    return cast(void*) p;
}

// command is routed to the shard owning its key and applied THERE with the
// injected HLC `clock`. Runs on the apply loop (shard 0). A local key is applied
// here; a remote key is FIRED to its owner (never awaited — the apply loop must
// not block). Either way the RESP reply is delivered straight to the client's
// awaiting ShardPending (reqShard, clientPend); clientPend is null on a follower
// / server write → apply only, no reply. Keyless/crossslot apply on shard 0.
// This IS the AOF's per-shard routing (aofLoadSharded) at runtime.
// Raft-replicated writes that act on EVERY shard (keyless, keyspace-wide):
// the sharded apply fires them to all shards rather than to one owner.
private bool raftFansOut(int opcode) @nogc nothrow pure @safe
{
    import dreads.aclcat : cmdIx;

    return opcode == cmdIx!"flushall" || opcode == cmdIx!"flushdb" || opcode == cmdIx!"swapdb"
        || opcode == cmdIx!"ft.create" || opcode == cmdIx!"ft.dropindex" || opcode == cmdIx!"ft.alter"
        || opcode == cmdIx!"ft.aliasadd" || opcode == cmdIx!"ft.aliasupdate" || opcode == cmdIx!"ft.aliasdel"
        || opcode == cmdIx!"ft.dictadd" || opcode == cmdIx!"ft.dictdel" || opcode == cmdIx!"ft.synupdate"
        || opcode == cmdIx!"ft.drop";
}

/// The db field of a raft hop: the client speaks RESP3 (bit 15 is taken, see
/// raftWriteViaHop; a db index needs far fewer).
private enum ubyte HOP_DB_RESP3 = 0x40;

/// After a write from the raft log reached THIS thread's keyspace: what the
/// normal write path does for those who wait for data here.
/// A command of the log was refused, or had nothing to change (see didWrite).
private bool appliedNothing(const ref RVal cmd, scope const(ubyte)[] reply) nothrow
{
    return gWriteNoOp || reply.length && reply[0] == '-'
        || !cmdWriteByIdx(opcodeOf(cmd)) && propagationOverride.empty;
}

private void raftDispatch(const ref RVal cmd, uint db, ref ByteBuffer reply, ref Arena arena,
        ulong clock) nothrow
{
    import dreads.obj : gApplying;

    auto ks = sharded() ? myKeyspace2(db) : &gDbs[db];
    immutable part = isUnitPart(cmd);
    scope (exit)
        if (gConfig.maxmemory && !gThreadsPolicy) // (with threads once the partition is let go)
            raftMakeRoom();
    if (!part && !isRaftUnit(cmd))
    {
        import dreads.aclcat : cmdIx;

        immutable opcode = opcodeOf(cmd);
        gApplying = true;
        cast(void) dispatchWrite(cmd, *ks, reply, arena, clock, opcode);
        gApplying = false;
        if (opcode == cmdIx!"exists" && cmd.arr.length == 2) // see expireReap
            reapAnswered(cmd.arr[1].str, cast(ubyte) db);
        if (appliedNothing(cmd, reply.data))
            propagationOverride.clear();
        else
            appliedWrite(db, cmd);
        return;
    }
    if (!part && cmd.arr.length <= 2) // a watched key had changed (see logOrder)
        return repNullArray(reply);
    if (!part)
        repArrayHeader(reply, cmd.arr.length - 2);
    immutable evicting = !part && evictionArrived(cmd);
    gApplying = true;
    foreach (ref raw; cmd.arr[part ? 1 : 2 .. $])
    {
        RVal q;
        size_t pos = 0;
        if (parseCommand(cast(const(ubyte)[]) raw.str, pos, arena, q) != ParseStatus.ok)
            break; // impossible: parsed by the leader, and by logOrder
        immutable at = reply.length;
        if (unitSelects(q, db)) // (nobody waits for the replies of such a one)
        {
            ks = sharded() ? myKeyspace2(db) : &gDbs[db];
            continue;
        }
        if (part)
            reply.append("\0\0\0\0"); // the length of the reply, for raftGather
        tEvicting = evicting;
        immutable body0 = reply.length;
        cast(void) dispatchWrite(q, *ks, reply, arena, clock, opcodeOf(q));
        tEvicting = false;
        if (evicting && reply.data[at .. $] == ":1\r\n")
            noteEvicted(q.arr[1].str);
        if (part)
            (() @trusted => *cast(uint*)(reply.data.ptr + at) = cast(uint)(reply.length - at - 4))();
        if (!appliedNothing(q, reply.data[body0 .. $]))
            noteWriteInside(q);
        propagationOverride.clear();
    }
    gApplying = false;
    // whoever waits is woken at the end
    wakeKeyActivity();
    signalAllDbs();
    if (gNotifyGate)
        flushPendingNotify();
    flushTracking(gApplyWriter);
}

private int opcodeOf(const ref RVal cmd) nothrow
{
    char[32] lc = void;
    if (cmd.type != RType.Array || cmd.arr.length == 0 || cmd.arr[0].str.length > lc.length)
        return -1;
    foreach (i, ch; cmd.arr[0].str)
        lc[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    return aclCmdIndex(cast(const(char)[]) lc[0 .. cmd.arr[0].str.length]);
}

// A TRANSACTION IS ONE ENTRY of the raft log: MULTI <watched> <command>..., each
// command as the client sent it. (A client's own MULTI never gets to the log.)
// <watched> is [u32 bucket][u64 place] for each watched key: how far this node had
// applied the log when the client began to watch.
// A script's (see scriptBegin) may have SELECT <db> between its commands.
private bool isRaftUnit(const ref RVal cmd) @nogc nothrow
{
    return cmd.type == RType.Array && cmd.arr.length && cmd.arr[0].str == "MULTI";
}

// A transaction with keys of several shards: PART <command>... has one shard's
// commands, in their order. Made when the entry is applied, for that shard alone: no
// two shards' commands depend on each other. The reply is [u32 length][reply] for
// each command (see raftGather). Never in the log.
private bool isUnitPart(const ref RVal cmd) @nogc nothrow
{
    return cmd.type == RType.Array && cmd.arr.length && cmd.arr[0].str == "PART";
}

private bool unitSelects(const ref RVal cmd, ref uint db) nothrow
{
    long n;
    if (cmd.type != RType.Array || cmd.arr.length != 2 || cmd.arr[0].str != "SELECT"
            || !parseLong(cmd.arr[1].str, n) || n < 0 || n >= NUM_DBS)
        return false;
    db = cast(uint) n;
    return true;
}

// A command of the log whose keys are of several shards here. A leader with shards refuses it, but the log may
// be that of a node with one (a group that is given more shards, one node after the other or all at once). Its
// keys come to one shard, as they would be written to a file, it runs there, and they go back as they are then.
// (SORT's BY and GET patterns name keys that nobody knows before: those are looked for where it runs.)

/// `f` for each key of `cmd`, a command or a transaction, and its database.
private void keysWhere(const ref RVal cmd, uint db, scope void delegate(uint, scope const(char)[]) nothrow @nogc f) nothrow
{
    import dreads.aclcat : cmdIx;
    import dreads.cmdinfo : eachKey;
    import dreads.commands : eqICKeyword;

    void one(const ref RVal q) nothrow
    {
        immutable op = opcodeOf(q);
        if (op >= 0)
            eachKey(gCmdCats[op].name, q.arr, (scope const(char)[] key, bool r, bool w) { f(db, key); });
        if (op == cmdIx!"copy") // to another database
        {
            long n;
            foreach (i; 3 .. q.arr.length)
                if (i + 1 < q.arr.length && eqICKeyword(q.arr[i].str, "DB") && parseLong(q.arr[i + 1].str, n)
                        && n >= 0 && n < NUM_DBS)
                    f(cast(uint) n, q.arr[2].str);
        }
    }

    if (!isRaftUnit(cmd))
        return one(cmd);
    Arena a;
    foreach (ref x; cmd.arr[2 .. $])
    {
        RVal q;
        size_t pos = 0;
        if (parseCommand(cast(const(ubyte)[]) x.str, pos, a, q) == ParseStatus.ok && !unitSelects(q, db))
            one(q);
    }
}

private bool unitHasAcross(const ref RVal unit) nothrow
{
    Arena a;
    foreach (ref x; unit.arr[2 .. $])
    {
        RVal q;
        size_t pos = 0;
        if (parseCommand(cast(const(ubyte)[]) x.str, pos, a, q) != ParseStatus.ok)
            continue;
        immutable op = opcodeOf(q);
        if (op >= 0 && shardOwnerOf(q, op, gCmdCats[op].name) == SHARD_CROSSSLOT)
            return true;
    }
    return false;
}

/// [u32 database][u32 length][key]
private void keyRecord(ref ByteBuffer b, uint db, scope const(char)[] key) nothrow @nogc @trusted
{
    uint[2] h = [db, cast(uint) key.length];
    b.append((cast(const(ubyte)*) h.ptr)[0 .. 8]);
    b.append(key);
}

private void eachRecord(scope const(ubyte)[] keys, scope void delegate(uint, scope const(char)[]) nothrow f) nothrow @trusted
{
    while (keys.length >= 8)
    {
        uint[2] h = void;
        (cast(ubyte*) h.ptr)[0 .. 8] = keys[0 .. 8];
        f(h[0], cast(const(char)[]) keys[8 .. 8 + h[1]]);
        keys = keys[8 + h[1] .. $];
    }
}

/// What these keys are on this shard: [u32 length][the keys][commands that make them so], added to `o`.
private void keysPack(scope const(ubyte)[] keys, ref ByteBuffer o) nothrow @trusted
{
    import dreads.aof : dumpKey;

    immutable uint n = cast(uint) keys.length;
    ByteBuffer cmds;
    eachRecord(keys, (uint db, scope const(char)[] key) {
        char[4] d = void;
        repArrayHeader(cmds, 2);
        repBulk(cmds, "SELECT");
        d[0] = cast(char)('0' + db / 10);
        d[1] = cast(char)('0' + db % 10);
        repBulk(cmds, db < 10 ? d[1 .. 2] : d[0 .. 2]);
        repArrayHeader(cmds, 2); // (first: a key may be named twice)
        repBulk(cmds, "DEL");
        repBulk(cmds, key);
        // (whether its time is up is for the log to say, not for the clock)
        if (auto obj = myDbSlice()[db].d.get(key))
            dumpKey(cmds, key, obj, false);
    });
    immutable ulong m = cmds.length;
    o.append((cast(const(ubyte)*)&n)[0 .. 4]);
    o.append((cast(const(ubyte)*)&m)[0 .. 8]);
    o.append(keys);
    o.append(cmds.data);
}

/// `packs` of keysPack, here. `f` for each key after.
private void keysUnpack(scope const(ubyte)[] packs, scope void delegate(uint, scope const(char)[]) nothrow f) nothrow @trusted
{
    while (packs.length >= 12)
    {
        uint n = void;
        ulong m = void;
        (cast(ubyte*)&n)[0 .. 4] = packs[0 .. 4];
        (cast(ubyte*)&m)[0 .. 8] = packs[4 .. 12];
        auto keys = packs[12 .. 12 + n], cmds = packs[12 + n .. 12 + n + cast(size_t) m];
        quietly(() { cast(void) applyHere(cmds); });
        eachRecord(keys, f);
        packs = packs[12 + n + cast(size_t) m .. $];
    }
}

/// The keys of other shards, for the command that runs here.
private void keysHere(scope const(ubyte)[] packs) nothrow
{
    keysUnpack(packs, (uint db, scope const(char)[] key) {});
}

/// ...and they are gone again.
private void keysDrop(scope const(ubyte)[] keys) nothrow
{
    import dreads.aof : LogLoad;
    import dreads.obj : gApplying;

    auto loads = LogLoad(true);
    immutable was = gApplying;
    gApplying = true;
    quietly(() { eachRecord(keys, (uint db, scope const(char)[] key) { cast(void) myDbSlice()[db].del(key); }); });
    gApplying = was;
    eachRecord(keys, (uint db, scope const(char)[] key) { indexAgain(cast(int) db, key); });
}

/// This shard's own keys as the command left them.
private void keysBack(scope const(ubyte)[] packs) nothrow
{
    keysUnpack(packs, (uint db, scope const(char)[] key) { noteWriteKey(key); indexAgain(cast(int) db, key); });
    wakeKeyActivity();
    signalAllDbs();
    if (gNotifyGate)
        flushPendingNotify();
    flushTracking(0);
}

/// `d` in a block of its own, that another thread frees: [address][length].
private ulong[2] asBlock(scope const(ubyte)[] d) nothrow @trusted @nogc
{
    import core.stdc.stdlib : malloc;
    import core.stdc.string : memcpy;

    auto mem = d.length ? cast(ubyte*) malloc(d.length) : null;
    if (mem !is null)
        memcpy(mem, d.ptr, d.length);
    return [cast(ulong) cast(size_t) mem, mem is null ? 0 : d.length];
}

/// (main thread, applying) The log stands still meanwhile: no shard gets a later entry before its keys are back.
private int raftApplyTogether(const ref RVal cmd, ushort db, ulong clock, uint reqShard, void* clientPend,
        ref ByteBuffer reply, ref Arena arena) nothrow @trusted
{
    import core.stdc.stdlib : free;
    import dreads.shard : acquireShardPending, releaseShardPending, shardEnqueue, shardOfKey, ShardPending, shardReply,
        shardWake, tShard;

    immutable proto = gRespProto, writer = gApplyWriter;
    ByteBuffer[64] keys; // [u8 0][records] for each shard
    keysWhere(cmd, db, (uint d, scope const(char)[] key) {
        immutable s = shardOfKey(key);
        if (s == tShard)
            return;
        if (keys[s].empty)
            keys[s].appendByte(0);
        keyRecord(keys[s], d, key);
    });
    ShardPending*[64] pend;
    foreach (uint s, ref k; keys)
        if (k.length)
        {
            pend[s] = acquireShardPending();
            shardEnqueue(s, k.data, cast(void*) pend[s], tShard, ShardMsg.raftKeys);
            shardWake(s);
        }
    foreach (p; pend)
        if (p !is null)
            awaitShardPending(p);
    while (tHoldApply) // a script began to read here
        scriptHoldWait();
    foreach (p; pend)
        if (p !is null)
        {
            ulong[2] r = void;
            (cast(ubyte*) r.ptr)[0 .. 16] = p.data[0 .. 16];
            releaseShardPending(p);
            auto mem = cast(ubyte*) cast(size_t) r[0];
            keysHere(mem[0 .. cast(size_t) r[1]]);
            free(mem);
        }
    reply.clear();
    gRespProto = proto;
    gApplyWriter = writer;
    raftDispatch(cmd, db, reply, arena, clock);
    foreach (uint s, ref k; keys)
        if (k.length)
        {
            ByteBuffer o;
            keysPack(k.data[1 .. $], o);
            keysDrop(k.data[1 .. $]);
            immutable r = asBlock(o.data);
            o.clear();
            o.appendByte(1);
            o.append((cast(const(ubyte)*) r.ptr)[0 .. 16]);
            k.clear(); // (its turn is over: what follows may wait)
            k.append(o.data);
        }
    if (gNotifyGate)
        flushPendingNotify();
    foreach (uint s, ref k; keys)
        if (k.length)
        {
            shardEnqueue(s, k.data, null, tShard, ShardMsg.raftKeys);
            shardWake(s);
        }
    if (clientPend !is null)
        shardReply(reqShard, reply.data, clientPend);
    return 1;
}

/// (main thread, applying) Pass a transaction on to the shards of its keys.
private void raftApplyParts(const ref RVal unit, ushort db, ulong clock, uint reqShard,
        void* clientPend, int proto) nothrow
{
    import dreads.shard : tShard, acquireShardPending, shardEnqueue, shardWake, ShardMsg;

    immutable writer = gApplyWriter;
    enum ubyte ALL = 255; // SELECT
    auto cmds = unit.arr[2 .. $];
    ByteBuffer owners; // of each command
    ulong mask = 0;
    {
        Arena a;
        uint last = tShard; // a command without keys goes with the one before
        foreach (ref raw; cmds)
        {
            RVal q;
            size_t pos = 0;
            int so = -1;
            if (parseCommand(cast(const(ubyte)[]) raw.str, pos, a, q) == ParseStatus.ok)
            {
                uint sel;
                if (unitSelects(q, sel))
                {
                    owners.appendByte(cast(char) ALL);
                    continue;
                }
                immutable op = opcodeOf(q);
                if (op >= 0)
                    so = shardOwnerOf(q, op, gCmdCats[op].name);
            }
            if (so >= 0)
                last = cast(uint) so;
            owners.appendByte(cast(char) last);
            mask |= 1UL << last;
        }
    }
    size_t[64] pends;
    ByteBuffer mine;
    foreach (uint s; 0 .. 64)
    {
        if (!(mask >> s & 1))
            continue;
        ByteBuffer b; // on the stack: an enqueue may yield
        if (s != tShard)
        {
            foreach_reverse (k; 0 .. 8)
                b.appendByte(cast(char)(clock >> (8 * k)));
            b.appendByte(cast(char)(db >> 8 | (proto >= 3 ? HOP_DB_RESP3 : 0)));
            b.appendByte(cast(char)(db & 0xFF));
        }
        size_t n = 0;
        foreach (o; owners.data)
            n += o == s || o == ALL;
        repArrayHeader(b, 1 + n);
        repBulk(b, "PART");
        foreach (i, o; owners.data)
            if (o == s || o == ALL)
                repBulk(b, cmds[i].str);
        if (s != tShard)
        {
            if (clientPend !is null)
                pends[s] = cast(size_t) acquireShardPending();
            shardEnqueue(s, b.data, cast(void*) pends[s], tShard | writer << 8, ShardMsg.raftApply);
            shardWake(s);
            continue;
        }
        Arena a;
        RVal part;
        size_t pos = 0;
        cast(void) parseCommand(b.data, pos, a, part);
        gRespProto = proto;
        gApplyWriter = writer;
        raftDispatch(part, db, mine, a, clock);
    }
    if (clientPend is null)
        return;
    try
        runTask(&raftGather, pends[].idup, owners.data.idup, mine.data.idup, reqShard,
                cast(size_t) clientPend);
    catch (Exception)
        assert(false, "raft: no fiber for a transaction's reply");
}

/// (main thread) The parts' replies, in the order of the transaction, to its client.
private void raftGather(immutable(size_t)[] pends, immutable(ubyte)[] owners,
        immutable(ubyte)[] mine, uint to, size_t clientPend) nothrow @trusted
{
    import dreads.shard : ShardPending, releaseShardPending, shardReply;

    const(ubyte)[][64] left;
    foreach (s, p; pends)
        if (p != 0)
        {
            awaitShardPending(cast(ShardPending*) p);
            left[s] = (cast(ShardPending*) p).data;
        }
        else
            left[s] = mine;
    ByteBuffer o;
    repArrayHeader(o, owners.length);
    foreach (s; owners)
    {
        auto d = left[s];
        if (d.length < 4) // impossible: one for each command
        {
            repError(o, "ERR no reply");
            continue;
        }
        immutable size_t end = 4 + *cast(const(uint)*) d.ptr;
        o.append(d[4 .. end]);
        left[s] = d[end .. $];
    }
    foreach (p; pends)
        if (p != 0)
            releaseShardPending(cast(ShardPending*) p);
    shardReply(to, o.data, cast(void*) clientPend);
}

/// `cmd`, a command of the log or a transaction, as a transaction in which no command has keys of two shards.
/// False: it is that already.
private bool unitByKeys(const ref RVal cmd, ref ByteBuffer o) nothrow
{
    ByteBuffer cmds;
    size_t n;
    bool any;
    void add(const ref RVal q, scope const(ubyte)[] raw) nothrow
    {
        immutable op = opcodeOf(q);
        immutable step = op >= 0 && shardOwnerOf(q, op, gCmdCats[op].name) == SHARD_CROSSSLOT ? keyStep(op) : 0;
        if (step == 0 || (q.arr.length - 1) % step != 0)
        {
            n++;
            repBulk(cmds, cast(const(char)[]) raw);
            return;
        }
        any = true;
        ByteBuffer b;
        for (size_t i = 1; i < q.arr.length; i += step)
        {
            b.clear();
            repArrayHeader(b, 1 + step);
            repBulk(b, q.arr[0].str);
            foreach (ref a; q.arr[i .. i + step])
                repBulk(b, a.str);
            n++;
            repBulk(cmds, cast(const(char)[]) b.data);
        }
    }

    if (!isRaftUnit(cmd))
        add(cmd, null);
    else if (cmd.arr.length > 2)
    {
        Arena a;
        foreach (ref x; cmd.arr[2 .. $])
        {
            RVal q;
            size_t pos = 0;
            if (parseCommand(cast(const(ubyte)[]) x.str, pos, a, q) != ParseStatus.ok)
                return false;
            add(q, cast(const(ubyte)[]) x.str);
        }
    }
    if (!any)
        return false;
    repArrayHeader(o, 2 + n);
    repBulk(o, "MULTI");
    repBulk(o, ""); // (the watched keys were looked at)
    o.append(cmds.data);
    return true;
}

// The shard with all of its keys (commands without keys go along), or -1.
private int raftUnitOwner(const ref RVal unit) nothrow
{
    int owner = -1;
    Arena a;
    foreach (ref raw; unit.arr[2 .. $])
    {
        RVal q;
        size_t pos = 0;
        if (parseCommand(cast(const(ubyte)[]) raw.str, pos, a, q) != ParseStatus.ok)
            return -1;
        immutable op = opcodeOf(q);
        if (op < 0)
            return -1;
        immutable so = shardOwnerOf(q, op, gCmdCats[op].name);
        if (so == SHARD_CROSSSLOT || (so >= 0 && owner >= 0 && so != owner))
            return -1;
        if (so >= 0)
            owner = so;
    }
    return owner;
}

// Where in the log each group of keys was last written: the same on every node,
// because it is made of the log alone. Main thread only.
private ulong* tLogPlace; // [WATCH_BUCKETS]
private ulong tLogPlaceAll; // FLUSHALL...

private bool logOrder(const ref RVal cmd, ulong idx) nothrow @trusted
{
    logOrderInit();
    static ulong at; // TLS, for the two below
    at = idx;
    alias touch = keysWritten!((scope const(char)[] k) @nogc nothrow { tLogPlace[watchBucket(k)] = at; },
            () { tLogPlaceAll = at; });
    if (!isRaftUnit(cmd))
    {
        if (cmd.type == RType.Array && cmd.arr.length && !eqICDebug(cmd.arr[0].str, "ACL")
                && !eqICDebug(cmd.arr[0].str, "SCRIPT"))
            touch(cmd.arr);
        return true;
    }
    if (cmd.arr.length < 2)
        return true;
    auto w = cast(const(ubyte)[]) cmd.arr[1].str;
    for (; w.length >= 12; w = w[12 .. $])
    {
        immutable place = *cast(const(ulong)*)(w.ptr + 4);
        if (tLogPlaceAll > place || tLogPlace[*cast(const(uint)*) w.ptr % WATCH_BUCKETS] > place)
            return false;
    }
    Arena a;
    foreach (ref raw; cmd.arr[2 .. $])
    {
        RVal q;
        size_t pos = 0;
        if (parseCommand(cast(const(ubyte)[]) raw.str, pos, a, q) == ParseStatus.ok && raftLogsByIdx(opcodeOf(q)))
            touch(q.arr);
    }
    return true;
}

private void logOrderInit() nothrow @nogc @trusted
{
    import core.stdc.stdlib : calloc;

    if (tLogPlace is null)
    {
        tLogPlace = cast(ulong*) calloc(WATCH_BUCKETS, ulong.sizeof);
        tUnitWrites = cast(ulong*) calloc(WATCH_BUCKETS, ulong.sizeof);
    }
    assert(tLogPlace !is null && tUnitWrites !is null, "out of memory");
}

// (leader) The last transaction proposed that writes to each group of keys, by its
// number among this node's proposals.
private ulong* tUnitWrites; // [WATCH_BUCKETS]

/// Before a transaction is proposed: false if it is known to fail, because a key it
/// watched was written, or is by a transaction under way. That saves an entry; and
/// of two clients after one key, always in step, the same one would lose each time:
/// now the one refused is back first.
private bool unitMayRun(scope const(ubyte)[] raw) nothrow @trusted
{
    // "*N\r\n$5\r\nMULTI\r\n": other writes are not parsed here
    size_t nl = 0;
    while (nl < raw.length && nl < 24 && raw[nl] != '\n')
        nl++;
    if (raw.length < nl + 10 || cast(const(char)[]) raw[nl + 1 .. nl + 10] != "$5\r\nMULTI")
        return true;
    Arena a;
    RVal u;
    size_t pos = 0;
    if (parseCommand(raw, pos, a, u) != ParseStatus.ok || !isRaftUnit(u) || u.arr.length < 2)
        return true;
    logOrderInit();
    immutable settled = gReplicator.proposed - gReplicator.unapplied;
    auto w = cast(const(ubyte)[]) u.arr[1].str;
    for (; w.length >= 12; w = w[12 .. $])
    {
        immutable place = *cast(const(ulong)*)(w.ptr + 4);
        immutable b = *cast(const(uint)*) w.ptr % WATCH_BUCKETS;
        if (tLogPlaceAll > place || tLogPlace[b] > place || tUnitWrites[b] > settled)
            return false;
    }
    foreach (ref r; u.arr[2 .. $])
    {
        RVal q;
        pos = 0;
        if (parseCommand(cast(const(ubyte)[]) r.str, pos, a, q) == ParseStatus.ok && raftLogsByIdx(opcodeOf(q)))
            keysWritten!((scope const(char)[] k) @nogc nothrow @trusted {
                tUnitWrites[watchBucket(k)] = gReplicator.proposed + 1;
            }, () {})(q.arr);
    }
    return true;
}

private ulong larger(ulong a, ulong b) @nogc nothrow pure @safe
{
    return a > b ? a : b;
}

/// (leader, main thread) The last transaction under way that writes to a key of this
/// group, by its number (0: none). A client that begins to watch such a key now would
/// be refused for sure: it waits for that one first (awaitSettled). So it reads what
/// that one wrote, and begins no later than whoever sent it, who would otherwise always
/// be back first and win again.
private ulong unitUnderWay(uint bucket) nothrow @nogc @trusted
{
    if (tUnitWrites is null || !gReplicator.isLeader)
        return 0;
    immutable n = tUnitWrites[bucket % WATCH_BUCKETS];
    return n > gReplicator.proposed - gReplicator.unapplied ? n : 0;
}

// In a snapshot: WATCH <all> <each bucket>, in binary.
private void logOrderDump(ref ByteBuffer o) nothrow @trusted
{
    logOrderInit();
    repArrayHeader(o, 3);
    repBulk(o, "WATCH");
    repBulk(o, (cast(const(char)*)&tLogPlaceAll)[0 .. 8]);
    repBulk(o, (cast(const(char)*) tLogPlace)[0 .. WATCH_BUCKETS * 8]);
}

private void logOrderReset(ulong idx) nothrow
{
    logOrderInit();
    tLogPlace[0 .. WATCH_BUCKETS] = 0;
    tLogPlaceAll = idx; // a snapshot without the record: anything may have changed
    tLogLoading = true;
}

private bool tLogLoading;

private void logOrderLoad(const(RVal)[] args) nothrow @trusted
{
    if (!tLogLoading || args.length != 2 || args[0].str.length != 8 || args[1].str.length != WATCH_BUCKETS * 8)
        return;
    tLogLoading = false;
    tLogPlaceAll = *cast(const(ulong)*) args[0].str.ptr;
    (cast(ubyte*) tLogPlace)[0 .. WATCH_BUCKETS * 8] = cast(const(ubyte)[]) args[1].str;
}

// What a transaction's entry in the raft log may hold: commands dispatch serves alone,
// on the shard of their keys. (Vector sets, search and scripts do more than that.)
private immutable bool[gCmdCats.length] gUnitCmd = () {
    bool[gCmdCats.length] t;
    foreach (i, pure_; gPureDispatch)
        t[i] = pure_;
    foreach (i, c; gCmdCats)
    {
        foreach (name; ["bitfield", "bitfield_ro", "bitop", "copy", "delex", "delifeq", "digest", "dump", "geoadd",
                "geodist", "geohash", "geopos", "georadius", "georadius_ro", "georadiusbymember",
                "georadiusbymember_ro", "geosearch", "geosearchstore", "hexpire", "hexpireat",
                "hexpiretime", "hgetdel", "hgetex", "hpersist", "hpexpire", "hpexpireat",
                "hpexpiretime", "hpttl", "hsetex", "httl", "lcs", "move", "msetex", "object",
                "pfmerge", "rename", "renamenx", "restore", "sort", "sort_ro", "substr",
                "xackdel", "xautoclaim", "xclaim", "xdelex", "xgroup", "xinfo", "xpending", "xsetid", "xtrim",
                "zdiff", "zdiffstore", "zinter", "zintercard", "zinterstore", "zlexcount",
                "zrangestore", "zremrangebylex", "zremrangebyrank", "zremrangebyscore",
                "zunion", "zunionstore"])
            if (c.name == name)
                t[i] = true;
        if (c.name.length > 5 && c.name[0 .. 5] == "json.")
            t[i] = true;
    }
    return t;
}();

unittest
{
    foreach (i, cc; gCmdCats)
        if (gUnitCmd[i])
            assert(broadcastKindOf(cast(int) i) == BroadcastKind.none && !gCmdBlockingHop[i], cc.name);
}

/// The end of the RESP reply that begins at `pos`.
private size_t replyEnd(scope const(ubyte)[] d, size_t pos) @safe @nogc nothrow pure
{
    for (size_t left = 1; left != 0 && pos < d.length; left--)
    {
        immutable type = d[pos++];
        long n = 0;
        bool neg;
        for (; pos < d.length && d[pos] != '\n'; pos++)
            if (d[pos] == '-')
                neg = true;
            else if (d[pos] >= '0' && d[pos] <= '9')
                n = n * 10 + (d[pos] - '0');
        pos++;
        if (neg)
            continue;
        switch (type)
        {
        case '$', '=', '!':
            pos += cast(size_t) n + 2;
            break;
        case '*', '~', '>':
            left += cast(size_t) n;
            break;
        case '%':
            left += 2 * cast(size_t) n;
            break;
        case '|':
            left += 2 * cast(size_t) n + 1;
            break;
        default:
        }
    }
    return pos;
}

@safe @nogc nothrow pure unittest
{
    static size_t end(string s, size_t at = 0)
    {
        import std.string : representation;

        return replyEnd(s.representation, at);
    }

    assert(end("+OK\r\n:1\r\n") == 5 && end("+OK\r\n:1\r\n", 5) == 9);
    assert(end("$-1\r\n+OK\r\n") == 5 && end("*-1\r\n+OK\r\n") == 5 && end("_\r\n+OK\r\n") == 3);
    assert(end("$2\r\n\r\n\r\n:1\r\n") == 8 && end("$0\r\n\r\n:1\r\n") == 6);
    assert(end("*2\r\n*1\r\n:1\r\n$1\r\na\r\n:7\r\n") == 19);
    assert(end("%1\r\n+a\r\n*0\r\n:7\r\n") == 12 && end(",-1.5e10\r\n:7\r\n") == 10);
}

/// EXEC of a raft leader. False: not one that can be an entry (nothing to log, a
/// command dispatch does not serve alone): run it one by one.
/// PUBLISH changes no data: it runs here, once the entry is applied. A subscriber
/// finds what the transaction wrote, and hears nothing of one that did not run.
private bool raftExecAsUnit(ref Conn c, ref ByteBuffer o, ref Arena arena) nothrow
{
    import dreads.aclcat : cmdIx;

    static bool isLater(int op) @nogc nothrow
    {
        return op == cmdIx!"publish" || op == cmdIx!"spublish";
    }

    if (c.multiCount == 0 || c.tracking)
        return false;
    immutable restricted = gAclActive && c.user !is null && !aclUnrestricted(c.user);
    ByteBuffer cmds;
    ByteBuffer refused; // which commands, 1: no memory
    size_t later = 0;
    bool logs = false;
    size_t qpos = 0;
    foreach (_; 0 .. c.multiCount)
    {
        RVal q;
        immutable at = qpos;
        if (parseValue(c.multiQueue.data, qpos, arena, q) != ParseStatus.ok)
            return false;
        immutable op = opcodeOf(q);
        refused.appendByte(0);
        if (isLater(op) && !restricted)
        {
            later++;
            continue;
        }
        if (op < 0 || !gUnitCmd[op])
            return false;
        if (restricted && !aclAllowsKeyed(c, q, op, gCmdCats[op].name))
            return false;
        immutable owner = sharded() ? shardOwnerOf(q, op, gCmdCats[op].name) : 0;
        if (owner == SHARD_CROSSSLOT && !(gThreadsPolicy && keyStep(op)))
            return false;
        if (gConfig.maxmemory && raftRefuses(op, owner))
        {
            *(() @trusted => cast(ubyte*) &refused.data[$ - 1])() = 1;
            later++;
            continue;
        }
        logs |= raftLogsByIdx(op);
        repBulk(cmds, cast(const(char)[]) c.multiQueue.data[at .. qpos]);
    }
    if (!logs)
        return false;
    ByteBuffer b;
    repArrayHeader(b, 2 + c.multiCount - later);
    repBulk(b, "MULTI");
    {
        ByteBuffer w;
        size_t pos = 0;
        WatchedKey k;
        while (nextWatched(c.watched.data, pos, k))
        {
            immutable uint bucket = cast(uint) watchBucket(k.key);
            w.append((&bucket)[0 .. 1]);
            w.append((&k.place)[0 .. 1]);
        }
        repBulk(b, cast(const(char)[]) w.data);
    }
    b.append(cmds.data);
    if (later == 0)
    {
        raftRunUnit(c, b.data, o);
        return true;
    }
    ByteBuffer r;
    raftRunUnit(c, b.data, r);
    afterWait(c);
    if (r.length < 3 || r.data[0] != '*' || r.data[1] == '-') // refused, or a watched key had changed
    {
        o.append(r.data);
        return true;
    }
    repArrayHeader(o, c.multiCount);
    c.inExec = true;
    scope (exit)
        c.inExec = false;
    size_t rpos = 0;
    while (r.data[rpos] != '\n')
        rpos++;
    rpos++;
    qpos = 0;
    foreach (i; 0 .. c.multiCount)
    {
        RVal q;
        immutable at = qpos;
        cast(void) parseValue(c.multiQueue.data, qpos, arena, q);
        if (refused.data[i])
        {
            repOom(opcodeOf(q), o);
            continue;
        }
        if (!isLater(opcodeOf(q)))
        {
            immutable end = replyEnd(r.data, rpos);
            o.append(r.data[rpos .. end]);
            rpos = end;
            continue;
        }
        cast(void) executeCommand(c, q, c.multiQueue.data[at .. qpos], o, arena);
        if (c.shardPendCount > 0)
            flushShardPending(c, o);
        afterWait(c);
    }
    return true;
}

private shared bool gFunctionBusy;

/// FUNCTION LOAD, DELETE, FLUSH: into the AOF or the raft log, in the order they ran.
private bool functionChange(ref Conn c, const ref RVal cmd, scope const(ubyte)[] rawCmd,
        ref ByteBuffer o, ref Arena arena) nothrow
{
    import core.atomic : atomicStore, cas;
    import core.time : msecs;
    import dreads.aclcat : cmdIx;
    import dreads.stream : nowMs;
    import vibe.core.core : sleep;

    if (gReplicator !is null)
    {
        bool ok = false;
        if (gReplicator.isLeader)
        {
            if (sharded())
            {
                raftWriteViaHop(rawCmd, 0, o);
                return true;
            }
            try
                ok = gReplicator.proposeWrite(rawCmd, nowMs(), 0, o);
            catch (Exception)
            {
            }
        }
        if (!ok)
            repError(o, "READONLY You can't write against a read only replica.");
        return true;
    }
    while (!cas(&gFunctionBusy, false, true))
        try
            sleep(1.msecs);
        catch (Exception)
        {
        }
    scope (exit)
        atomicStore(gFunctionBusy, false);
    immutable before = o.length;
    immutable keep = runDataCommand(c, cmd, rawCmd, o, arena, cmdIx!"function");
    if (o.length > before && o.data[before] != '-')
        logGlobal(rawCmd);
    return keep;
}

private void raftRunUnit(ref Conn c, scope const(ubyte)[] unit, ref ByteBuffer o) nothrow
{
    import dreads.stream : nowMs;

    immutable db = cast(ushort) c.dbp.db;
    if (sharded())
        return raftWriteViaHop(unit, db, o, false, raftWriter(c));
    if (!unitMayRun(unit))
        return repNullArray(o);
    bool ok = false;
    try
        ok = gReplicator.proposeWrite(unit, nowMs(), db, o, raftWriter(c));
    catch (Exception)
    {
    }
    if (!ok)
        repError(o, "READONLY You can't write against a read only replica.");
}

private void appliedWrite(uint db, const ref RVal cmd) nothrow
{
    // the log is the record: an effect left here would pass for the next read's
    propagationOverride.clear();
    noteWrite(cmd);
    signalWritten(cast(int) db, *(sharded() ? myKeyspace2(db) : &gDbs[db]), cmd);
    if (gNotifyGate)
        flushPendingNotify();
    flushTracking(gApplyWriter);
}

private int raftShardedApply(scope const(ubyte)[] raw, ushort db, ulong clock,
        uint reqShard, void* clientPend, ref ByteBuffer reply) nothrow @trusted
{
    import dreads.shard : tShard, sharded, shardOfSlot, myKeyspace,
        shardEnqueue, shardWake, ShardMsg;
    import dreads.acl : aclCmdIndex, commandRouteSlot, ROUTE_CROSSSLOT;

    if (!sharded())
        return 0; // shards==1: caller uses gDbs[db]
    if (gThreadsPolicy)
        return raftApplyInParts(raw, db, clock, reqShard, clientPend, reply);
    immutable proto = gRespProto; // the client's (see applyOne); an enqueue below may yield
    immutable writer = gApplyWriter; // ditto
    static Arena aarena;
    aarena.reset();
    RVal cmd;
    size_t pos = 0;
    if (parseCommand(raw, pos, aarena, cmd) != ParseStatus.ok
            || cmd.type != RType.Array || cmd.arr.length == 0)
        return 0; // malformed → let the fallback try gDbs

    // resolve opcode + owning slot (first-key routing, like the command path)
    auto name = cmd.arr[0].str;
    char[32] lb = void;
    if (name.length > lb.length)
        return 0;
    foreach (i, ch; name)
        lb[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    auto lname = cast(const(char)[]) lb[0 .. name.length];
    immutable opcode = aclCmdIndex(lname);
    immutable rslot = commandRouteSlot(opcode, cast(string) lname, cmd.arr);
    // From a node that divides the keys differently (one shard, or threads): keys of several of our shards.
    // Nobody waits here for what it says: a node with shards takes no such command itself.
    ByteBuffer apart;
    if (rslot == ROUTE_CROSSSLOT && clientPend is null && unitByKeys(cmd, apart))
        return raftShardedApply(apart.data, db, clock, reqShard, null, reply);
    if (rslot == ROUTE_CROSSSLOT)
        return raftApplyTogether(cmd, db, clock, reqShard, clientPend, reply, aarena);
    // keyless → apply on shard 0 (this thread) directly
    int owner = rslot < 0
        ? cast(int) tShard : cast(int) shardOfSlot(cast(ushort) rslot);
    if (isRaftUnit(cmd) && cmd.arr.length > 2)
    {
        owner = raftUnitOwner(cmd);
        if (owner < 0)
        {
            if (clientPend is null && unitByKeys(cmd, apart))
                return raftShardedApply(apart.data, db, clock, reqShard, null, reply);
            if (unitHasAcross(cmd))
                return raftApplyTogether(cmd, db, clock, reqShard, clientPend, reply, aarena);
            raftApplyParts(cmd, db, clock, reqShard, clientPend, proto);
            return 1;
        }
    }

    // Search definitions live on EVERY shard: fire the apply to the others
    // (no reply — shard 0's own apply below answers the client). Each ring is
    // FIFO, so a later write to that shard applies after the definition.
    {
        import dreads.aclcat : cmdIx;
        import dreads.shard : gShardCount;

        if (raftFansOut(opcode))
            foreach (uint s2; 0 .. gShardCount)
            {
                if (s2 == tShard)
                    continue;
                ByteBuffer fb; // STACK-local (shardEnqueue may yield)
                foreach_reverse (b; 0 .. 8)
                    fb.appendByte(cast(char)((clock >> (8 * b)) & 0xFF));
                fb.appendByte(cast(char)(db >> 8));
                fb.appendByte(cast(char)(db & 0xFF));
                fb.append(raw);
                shardEnqueue(s2, fb.data, null, reqShard | writer << 8, ShardMsg.raftApply);
                shardWake(s2);
                fb.release();
            }
    }

    if (cast(uint) owner == tShard)
    {
        // local shard (shard 0): apply here with the injected clock, then deliver
        // the reply to the client's ShardPending (a self-hop when reqShard==0).
        reply.clear();
        gRespProto = proto;
        gApplyWriter = writer;
        raftDispatch(cmd, db, reply, aarena, clock);
        if (clientPend !is null)
        {
            shardEnqueue(reqShard, reply.data, clientPend, 0, ShardMsg.reply);
            shardWake(reqShard);
        }
        return 1;
    }

    // remote shard: FIRE the apply to the owner and RETURN — the apply loop never
    // waits (a wait here nested inside a client-ack wait corrupts vibe's waiter
    // list under load). The owner applies, then hops the reply STRAIGHT to the
    // client's ShardPending (meta=reqShard, tag=clientPend). clientPend null on a
    // follower → the owner applies and skips the reply.
    ByteBuffer hb; // STACK-local (shardEnqueue may yield under backpressure)
    hb.appendByte(cast(char)(clock >> 56));
    hb.appendByte(cast(char)(clock >> 48));
    hb.appendByte(cast(char)(clock >> 40));
    hb.appendByte(cast(char)(clock >> 32));
    hb.appendByte(cast(char)(clock >> 24));
    hb.appendByte(cast(char)(clock >> 16));
    hb.appendByte(cast(char)(clock >> 8));
    hb.appendByte(cast(char)(clock & 0xFF));
    hb.appendByte(cast(char)(db >> 8 | (proto >= 3 ? HOP_DB_RESP3 : 0)));
    hb.appendByte(cast(char)(db & 0xFF));
    hb.append(raw);
    // pack the reply target into meta: high bit marks "client reply" so the owner
    // knows to hop the reply to reqShard; without a client (follower) we still
    // pass reqShard but tag=null suppresses the reply.
    shardEnqueue(cast(uint) owner, hb.data, clientPend, reqShard | writer << 8, ShardMsg.raftApply);
    shardWake(cast(uint) owner);
    return 1; // handled (reply, if any, is delivered by the owner)
}

// RAFT WITH THREADS. One log, fed and applied by the main thread, which takes the partitions of each entry
// while it is applied. A client's write goes to the main thread and its reply comes back (raftWriteViaHop); reads
// go where they always go.

/// (main thread) Before partitions are taken for the log: nobody else's script has them. A script of the leader
/// whose own entry was lost waits with its partitions held, and is undone in them: true, they are lent.
private bool raftBorrow(ulong mask) nothrow
{
    if (tPropHold && tScriptParts != 0)
    {
        tOuter = tScriptParts;
        tScriptIn = true;
        return true;
    }
    cast(void) partsWaitScript(mask);
    return false;
}

private void raftGiveBack(bool lent) nothrow
{
    if (!lent)
        return;
    tScriptParts = tOuter;
    tOuter = 0;
    tScriptIn = false;
}

private enum ulong ALL_PARTS = ulong.max;
static assert(T_PARTS == 64);

/// How many arguments each key takes, for the commands that are a loop over their keys. 0: it is not one.
private int keyStep(int op) @nogc nothrow pure @safe
{
    import dreads.aclcat : cmdIx;

    return op == cmdIx!"del" || op == cmdIx!"unlink" || op == cmdIx!"exists" || op == cmdIx!"touch"
        || op == cmdIx!"mget" ? 1 : op == cmdIx!"mset" ? 2 : 0;
}

/// The partitions of a command of the log; -1: of none. `mask`: added to.
private int partsOf(const ref RVal cmd, int op, ref ulong mask) nothrow
{
    import dreads.shard : shardOfKey;

    immutable owner = op < 0 ? -1 : shardOwnerOf(cmd, op, gCmdCats[op].name);
    if (owner >= 0)
        mask |= 1UL << owner;
    else if (owner == SHARD_CROSSSLOT)
    {
        immutable step = keyStep(op);
        if (step == 0) // (see runTogether)
            keysWhere(cmd, 0, (uint db, scope const(char)[] key) { mask |= 1UL << shardOfKey(key); });
        else
            for (size_t i = 1; i < cmd.arr.length; i += step)
                mask |= 1UL << shardOfKey(cmd.arr[i].str);
    }
    return owner;
}

/// Run a command of the log (or a script's) whose partitions this thread has, or may take. `p`: where one without
/// keys runs.
private void runInParts(const ref RVal cmd, int op, uint db, uint p, ref ByteBuffer reply, ref Arena arena,
        ulong clock) nothrow @trusted
{
    import dreads.shard : partKeyspace, shardOfKey;

    void one(const ref RVal q, uint part) nothrow
    {
        import dreads.notify : gNotifyDb;

        partBegin(part);
        gNotifyDb = cast(int) db;
        immutable at = reply.length;
        cast(void) dispatchWrite(q, *partKeyspace(part, db), reply, arena, clock, op);
        if (!appliedNothing(q, reply.data[at .. $]))
            noteWriteInside(q);
        propagationOverride.clear();
        partEnd(part);
    }

    immutable owner = op < 0 ? -1 : shardOwnerOf(cmd, op, gCmdCats[op].name);
    immutable step = owner == SHARD_CROSSSLOT ? keyStep(op) : 0;
    if (step == 0 && owner == SHARD_CROSSSLOT)
    {
        ByteBuffer[] keys; // by partition
        uint at = T_PARTS;
        try
            keys = new ByteBuffer[T_PARTS];
        catch (Exception)
            assert(false, "out of memory");
        keysWhere(cmd, db, (uint d, scope const(char)[] key) {
            immutable w = shardOfKey(key);
            keyRecord(keys[w], d, key);
            at = w < at ? w : at;
        });
        ByteBuffer all;
        foreach (uint w; at + 1 .. T_PARTS)
            if (keys[w].length)
            {
                partBegin(w);
                keysPack(keys[w].data, all);
                partEnd(w);
            }
        partBegin(at);
        keysHere(all.data);
        partEnd(at);
        one(cmd, at);
        foreach (uint w; at + 1 .. T_PARTS)
            if (keys[w].length)
            {
                all.clear();
                partBegin(at);
                keysPack(keys[w].data, all);
                keysDrop(keys[w].data);
                partEnd(at);
                partBegin(w);
                keysBack(all.data);
                partEnd(w);
            }
        return;
    }
    if (step == 0)
        return one(cmd, owner >= 0 ? cast(uint) owner : p);
    if ((cmd.arr.length - 1) % step != 0)
        return one(cmd, shardOfKey(cmd.arr[1].str)); // (its error)
    import dreads.aclcat : cmdIx;

    immutable isMget = op == cmdIx!"mget", isMset = op == cmdIx!"mset";
    ByteBuffer all;
    long n = 0;
    immutable at = reply.length;
    RVal[3] a;
    RVal q;
    q.type = RType.Array;
    a[0] = cast(RVal) cmd.arr[0];
    for (size_t i = 1; i < cmd.arr.length; i += step)
    {
        foreach (j; 0 .. step)
            a[1 + j] = cast(RVal) cmd.arr[i + j];
        q.arr = a[0 .. 1 + step];
        one(q, shardOfKey(cmd.arr[i].str));
        auto got = reply.data[at .. $]; // ":1", or "*1" and the value
        if (isMget)
            all.append(got[4 .. $]);
        n += got.length > 1 && got[1] == '1';
        reply.truncate(at);
    }
    if (isMset)
        return repSimple(reply, "OK");
    if (!isMget)
        return repInt(reply, n);
    repArrayHeader(reply, cmd.arr.length - 1);
    reply.append(all.data);
}

/// (main thread) An entry of the log.
private int raftApplyInParts(scope const(ubyte)[] raw, ushort db, ulong clock, uint reqShard, void* clientPend,
        ref ByteBuffer reply) nothrow @trusted
{
    import core.bitop : bsf;
    import dreads.obj : gApplying;
    import dreads.shard : shardReply;

    static Arena arena, inner;
    immutable proto = gRespProto, writer = gApplyWriter;
    arena.reset();
    inner.reset();
    reply.clear();
    RVal cmd;
    size_t pos = 0;
    if (parseCommand(raw, pos, arena, cmd) != ParseStatus.ok || cmd.type != RType.Array || cmd.arr.length == 0)
        return 0;

    void context() nothrow // (others ran)
    {
        gRespProto = proto;
        gApplyWriter = writer;
    }

    immutable op = opcodeOf(cmd);
    ulong mask;
    if (isRaftUnit(cmd))
    {
        if (cmd.arr.length <= 2) // a watched key had changed (see logOrder)
            repNullArray(reply);
        else
        {
            auto cmds = cmd.arr[2 .. $];
            {
                Arena a;
                foreach (ref x; cmds)
                {
                    RVal q;
                    pos = 0;
                    uint sel;
                    if (parseCommand(cast(const(ubyte)[]) x.str, pos, a, q) == ParseStatus.ok && !unitSelects(q, sel))
                        cast(void) partsOf(q, opcodeOf(q), mask);
                }
            }
            if (mask == 0)
                mask = 1;
            immutable evicting = evictionArrived(cmd);
            immutable lent = raftBorrow(mask);
            partOuterLock(mask);
            context();
            uint last = cast(uint) bsf(mask), at = db; // (without keys: with the one before)
            repArrayHeader(reply, cmds.length);
            gApplying = true;
            foreach (ref x; cmds)
            {
                RVal q;
                pos = 0;
                if (parseCommand(cast(const(ubyte)[]) x.str, pos, inner, q) != ParseStatus.ok)
                    break; // impossible: parsed by the leader, and by logOrder
                if (unitSelects(q, at))
                    continue; // (nobody waits for the replies of such a one)
                immutable qop = opcodeOf(q);
                ulong of;
                if (partsOf(q, qop, of) >= 0)
                    last = cast(uint) bsf(of);
                tEvicting = evicting;
                immutable body0 = reply.length;
                runInParts(q, qop, at, last, reply, inner, clock);
                tEvicting = false;
                if (evicting && reply.data[body0 .. $] == ":1\r\n")
                    noteEvicted(q.arr[1].str);
            }
            gApplying = false;
            for (auto m = mask; m != 0; m &= m - 1) // whoever waits is woken at the end
                wakeInPart(cast(uint) bsf(m));
            flushTracking(writer);
            partOuterUnlock();
            raftGiveBack(lent);
        }
    }
    else if (raftFansOut(op))
    {
        immutable lent = raftBorrow(ALL_PARTS);
        partOuterLock(ALL_PARTS);
        ByteBuffer other;
        foreach (uint p; 0 .. T_PARTS)
        {
            context();
            other.clear();
            partBegin(p);
            raftDispatch(cmd, db, p == 0 ? reply : other, inner, clock);
            partEnd(p);
        }
        partOuterUnlock();
        raftGiveBack(lent);
    }
    else
    {
        immutable owner = partsOf(cmd, op, mask);
        if (mask == 0) // users: every thread's, nobody's partition
            raftDispatch(cmd, db, reply, inner, clock);
        else
        {
            immutable lent = raftBorrow(mask);
            context();
            if (owner >= 0)
            {
                partBegin(cast(uint) owner);
                raftDispatch(cmd, db, reply, inner, clock);
                partEnd(cast(uint) owner);
            }
            else
            {
                partOuterLock(mask);
                gApplying = true;
                runInParts(cmd, op, db, cast(uint) bsf(mask), reply, inner, clock);
                gApplying = false;
                for (auto m = mask; m != 0; m &= m - 1)
                    wakeInPart(cast(uint) bsf(m));
                flushTracking(writer);
                partOuterUnlock();
            }
            raftGiveBack(lent);
        }
    }
    if (gConfig.maxmemory && !(tPropHold && tScriptParts != 0))
        raftRoomInParts();
    if (clientPend !is null)
        shardReply(reqShard, reply.data, clientPend);
    return 1;
}

/// How far this node has applied the log, when no transaction on these keys is under way
/// any more (see unitUnderWay).
private ulong raftPlace(scope const(RVal)[] keys) nothrow @trusted
{
    import dreads.shard : acquireShardPending, releaseShardPending, shardEnqueue, tShard;

    auto p = acquireShardPending();
    ByteBuffer b;
    foreach (ref k; keys)
    {
        immutable uint bucket = cast(uint) watchBucket(k.str);
        b.append((&bucket)[0 .. 1]);
    }
    shardEnqueue(0, b.data, cast(void*) p, tShard, ShardMsg.raftWatch);
    awaitShardPending(p);
    immutable at = p.data.length == 8 ? *cast(const(ulong)*) p.data.ptr : 0;
    releaseShardPending(p);
    return at;
}

/// (main thread, no partition held) raftMakeRoom for one limit over all the partitions. Nobody else changes the
/// keyspace, so how many keys there are is read as it stands.
private void raftRoomInParts() nothrow
{
    import core.atomic : atomicStore, MemoryOrder;
    import dreads.shard : gShardRoom, partKeyspace;

    enum BATCH = 64, FEW = 8;
    static size_t keys; // TLS
    static uint counted;
    immutable limit = gConfig.maxmemory;
    immutable has = atomicLoad!(MemoryOrder.raw)(gDataUsed);
    immutable used = has < 0 ? 0 : cast(ulong) has;
    auto room = &gShardRoom[0];
    atomicStore!(MemoryOrder.raw)(room.used, used);
    if (used <= limit)
        atomicStore!(MemoryOrder.raw)(room.nothingLeft, false);
    immutable goal = limit - limit / 32;
    if (limit == 0 || used <= goal || gConfig.maxmemoryPolicy == "noeviction" || !gReplicator.isLeader || tPropHold)
        return;
    immutable now = nowMs();
    size_t asked = 0;
    foreach (ref a; tEvictAsks)
    {
        if (a.at != 0 && now - a.at > 2000)
            a.at = 0; // lost (no room in a queue, another leader)
        if (a.at != 0)
            asked += a.keys;
    }
    if (keys == 0 || ++counted % 256 == 0)
    {
        keys = 0;
        foreach (uint p; 0 .. T_PARTS)
            foreach (uint d; 0 .. NUM_DBS)
                keys += partKeyspace(p, d).length;
    }
    if (keys == 0)
        return atomicStore!(MemoryOrder.raw)(room.nothingLeft, used > limit);
    immutable size_t need = cast(size_t)((used - goal) / (used / keys + 1)) + 1;
    if (need <= asked || (asked != 0 && need - asked < BATCH / 4))
        return;
    size_t left = need - asked;
    if (left < BATCH / 4)
        left = keys / 64 < left ? left : keys / 64 < BATCH / 4 ? keys / 64 : BATCH / 4;
    bool volatileOnly;
    EvictBy by;
    evictionMode(volatileOnly, by);
    accessClock();
    bool any = asked != 0;
    foreach (uint d; 0 .. NUM_DBS)
    {
        size_t here = 0;
        foreach (uint p; 0 .. T_PARTS)
            here += partKeyspace(p, d).length;
        if (here == 0)
            continue;
        foreach (ref a; tEvictAsks)
        {
            if (left == 0)
                break;
            if (a.at != 0)
                continue;
            ByteBuffer dels;
            uint n = 0;
            ulong first;
            foreach (_; 0 .. T_PARTS)
            {
                if (n >= BATCH || n >= left || dels.length >= 3000)
                    break;
                immutable p = tEvictPart++ % T_PARTS;
                if (partKeyspace(p, d).length == 0 || (atomicLoad!(MemoryOrder.raw)(gScriptHolds) & (1UL << p)))
                    continue;
                partBegin(p);
                foreach (_2; 0 .. FEW)
                {
                    if (n >= BATCH || n >= left)
                        break;
                    bool reaped;
                    auto victim = pickVictim(*partKeyspace(p, d), volatileOnly, by, reaped);
                    any |= reaped || victim !is null;
                    if (victim is null)
                        break; // (reaped: it asked the log by itself)
                    ByteBuffer del;
                    repArrayHeader(del, 2);
                    repBulk(del, "DEL");
                    repBulk(del, victim);
                    if (n++ == 0)
                        first = plainHash(cast(const(char)[]) del.data);
                    repBulk(dels, cast(const(char)[]) del.data);
                }
                partEnd(p);
            }
            if (n == 0)
                break; // the next database
            ByteBuffer unit;
            repArrayHeader(unit, 2 + n);
            repBulk(unit, "MULTI");
            repBulk(unit, ""); // no watched keys
            unit.append(dels.data);
            if (!raftServerWrite(unit.data, cast(ushort) d))
                return; // no room in the queue: after the next entry
            a = EvictAsk(first, now, n);
            left -= n;
        }
    }
    atomicStore!(MemoryOrder.raw)(room.nothingLeft, !any && used > limit);
    gReplicator.nudgeProposals();
}

/// Who waits for data in `p`, which is held from outside, or for its events.
private void wakeInPart(uint p) nothrow
{
    partBegin(p);
    wakeKeyActivity();
    signalAllDbs();
    if (gNotifyGate)
        flushPendingNotify();
    partEnd(p);
}

/// THIS shard's 16-db keyspace partition (sharded mode).
private Keyspace[] mySlice() nothrow @trusted
{
    import dreads.shard : gShardKs, tShard;
    import dreads.obj : NUM_DBS;

    return gShardKs[tShard * NUM_DBS .. (tShard + 1) * NUM_DBS];
}

/// This thread's keyspace was replaced (a raft snapshot): whoever watches or keeps
/// copies has to know.
private void keysReplaced() nothrow
{
    noteWriteAll();
    flushTracking(0);
}

/// Clear ALL of this shard's dbs and replay a SELECT-framed RESP command stream
/// into them (raft snapshot install, sharded). Runs on the owning shard.
private void snapshotApplyLocal(scope const(ubyte)[] data) nothrow
{
    foreach (ref k; mySlice())
        k.clear(); // a snapshot is authoritative for every db
    scope (exit)
        keysReplaced();
    {
        import dreads.ftindex : ftDropAllLocal;

        ftDropAllLocal(); // and for the Search definitions (it carries them)
    }
    cast(void) applyHere(data);
}

/// Runs the commands of `data` (SELECT-framed) on this shard, unlogged. How many were refused.
private size_t applyHere(scope const(ubyte)[] data) nothrow
{
    import dreads.obj : gApplying;
    import dreads.aof : aofIsSelect, LogLoad;

    Arena ar;
    ByteBuffer sink;
    size_t pos = 0, db = 0, refused = 0;
    auto loads = LogLoad(true);
    immutable was = gApplying;
    gApplying = true;
    scope (exit)
        gApplying = was;
    while (pos < data.length)
    {
        RVal cmd;
        if (parseCommand(data, pos, ar, cmd) != ParseStatus.ok)
            return refused + 1;
        int sel;
        if (aofIsSelect(cmd, sel))
        {
            db = cast(size_t) sel;
            continue;
        }
        sink.clear();
        if (db < myDbSlice().length)
            cast(void) dispatch(cmd, myDbSlice()[db], sink, ar);
        refused += sink.length && sink.data[0] == '-';
        ar.reset();
    }
    return refused;
}

/// DEBUG RELOAD: this shard's keys and Search definitions through the form they have on disk and back.
private bool debugReload() nothrow
{
    import core.stdc.stdio : fprintf, stderr;
    import dreads.aof : dumpKeyspaces;
    import dreads.ftindex : ftDumpDefs;

    ByteBuffer b;
    dumpKeyspaces(b, myDbSlice());
    ftDumpDefs(b);
    dropAllHere();
    immutable refused = applyHere(b.data);
    keysReplaced();
    if (refused)
        fprintf(stderr, "dreads: DEBUG RELOAD: %zu commands refused\n", refused);
    return refused == 0;
}

/// DEBUG LOADAOF: this shard's keys and Search definitions as its log has them. False: there is no log, or it
/// cannot be read whole; nothing changed.
private bool debugLoadAof() nothrow
{
    import dreads.aof : aofLoadSharded, dumpKeyspaces, gAofDamaged;
    import dreads.ftindex : ftDumpDefs;
    import dreads.obj : gApplying;
    import dreads.shard : gShardCount, tShard;

    if (gReplicator !is null || !myAof().enabled || myAof().rewriting)
        return false;
    static if (is(typeof(gThreadsPolicy))) // (with --threads one log has the keys of all the partitions)
        if (gThreadsPolicy)
            return false;
    myAof().flush();
    ByteBuffer before;
    dumpKeyspaces(before, myDbSlice());
    ftDumpDefs(before);
    dropAllHere();
    char[512] nb = void;
    gApplying = true;
    gAofDamaged = false;
    immutable n = aofLoadSharded(aofFileFor(gAofPath, tShard, nb[]), myDbSlice(), tShard, gShardCount, false);
    gApplying = false;
    immutable ok = n >= 0 && !gAofDamaged;
    if (!ok)
    {
        dropAllHere();
        cast(void) applyHere(before.data);
    }
    keysReplaced();
    return ok;
}

private void dropAllHere() nothrow
{
    import dreads.ftindex : ftDropAllLocal;

    foreach (ref k; myDbSlice())
        k.clear();
    ftDropAllLocal();
}

/// DEBUG POPULATE: those of the `count` keys that live here and are not there yet. Unlogged, as redis.
private void debugPopulate(ref Conn c, long count, scope const(char)[] prefix, size_t size) nothrow
{
    import core.stdc.stdio : snprintf;
    import dreads.debugops : populateCmd;
    import dreads.shard : gShardCount, shardOfSlot, tShard;
    import dreads.slots : keyToSlot;

    ByteBuffer b, key;
    char[24] num = void;
    void run() nothrow
    {
        cast(void) applyHere(b.data);
        b.clear();
        repArrayHeader(b, 2);
        repBulk(b, "SELECT");
        repBulk(b, num[0 .. snprintf(num.ptr, num.length, "%u", cast(uint) c.dbp.db)]);
    }

    run();
    foreach (i; 0 .. count)
    {
        key.clear();
        key.append(prefix);
        key.append(num[0 .. snprintf(num.ptr, num.length, ":%lld", i)]);
        auto k = cast(const(char)[]) key.data;
        if ((gShardCount > 1 && shardOfSlot(keyToSlot(k)) != tShard) || c.dbp.lookup(k) !is null)
            continue;
        populateCmd(b, k, i, size);
        if (b.length > 1 << 20)
            run();
    }
    run();
}

/// Raft snapshot, sharded (replicator.gShardedSnapshotDump): every shard dumps
/// its own partition on its own thread; shard 0 concatenates. Must run in a
/// fiber on shard 0 (it waits for the N replies, like broadcastCommand).
private void shardedSnapshotDump(ref ByteBuffer outBuf) nothrow
{
    import core.stdc.stdlib : free;
    import dreads.aof : dumpKeyspaces;
    import dreads.shard : tShard, gShardCount, shardEnqueue, shardWake, ShardMsg,
        ShardPending, acquireShardPending, releaseShardPending;

    if (gThreadsPolicy)
    {
        import dreads.ftindex : ftDumpDefs;

        // (the log stands still meanwhile, so nothing changes from one to the next)
        foreach (uint p; 0 .. T_PARTS)
        {
            cast(void) partsWaitScript(1UL << p);
            partBegin(p);
            dumpKeyspaces(outBuf, mySlice());
            if (p == T_PARTS - 1)
                ftDumpDefs(outBuf);
            partEnd(p);
            try
                yield();
            catch (Exception)
            {
            }
        }
        return;
    }
    immutable n = gShardCount;
    ShardPending*[64] pend = void;
    assert(n <= pend.length);
    foreach (uint s; 0 .. n)
    {
        pend[s] = null;
        if (s == tShard)
            continue;
        pend[s] = acquireShardPending();
        shardEnqueue(s, null, cast(void*) pend[s], tShard, ShardMsg.snapDump);
        shardWake(s);
    }
    dumpKeyspaces(outBuf, mySlice()); // our own partition, inline
    foreach (uint s; 0 .. n)
    {
        auto p = pend[s];
        if (p is null)
            continue;
        while (!p.ready)
        {
            auto ec = p.done.emitCount;
            if (p.ready)
                break;
            try
                p.done.wait(ec);
            catch (Exception)
            {
            }
        }
        auto r = p.data;
        if (r.length == 16)
        {
            auto mem = cast(ubyte*) cast(size_t)*cast(const(ulong)*) r.ptr;
            immutable len = cast(size_t)*cast(const(ulong)*)(r.ptr + 8);
            if (mem !is null)
            {
                outBuf.append(mem[0 .. len]);
                free(mem);
            }
        }
        releaseShardPending(p);
    }
    // Search index definitions (identical on every shard), after all the data
    import dreads.ftindex : ftDumpDefs;

    ftDumpDefs(outBuf);
}

/// Raft snapshot install, sharded (replicator.gShardedSnapshotLoad): route each
/// command to its owning shard's share (SELECT-framed), apply shard 0's share
/// inline, ship the others by pointer (ShardMsg.snapLoad — every shard gets one,
/// even an empty share, so every shard clears). Keyless commands (ACL users,
/// script cache) are global state: applied here. Runs on shard 0.
private void shardedSnapshotLoad(scope const(ubyte)[] data) nothrow
{
    import core.stdc.stdlib : malloc;
    import core.stdc.string : memcpy;
    import dreads.aof : aofIsSelect;
    import dreads.acl : aclCmdIndex, commandRouteSlot, ROUTE_CROSSSLOT;
    import dreads.shard : tShard, gShardCount, shardOfSlot, shardEnqueue, shardWake, ShardMsg;
    import dreads.obj : gApplying;

    immutable n = gShardCount;
    ByteBuffer[64] share;
    long[64] shareDb;
    ByteBuffer globals;
    shareDb[] = -1;
    Arena ar;
    size_t pos = 0;
    long db = 0;
    while (pos < data.length)
    {
        immutable st = pos;
        RVal cmd;
        if (parseCommand(data, pos, ar, cmd) != ParseStatus.ok || cmd.type != RType.Array
                || cmd.arr.length == 0)
            break;
        int sel;
        if (aofIsSelect(cmd, sel))
        {
            db = sel;
            ar.reset();
            continue;
        }
        auto name = cmd.arr[0].str;
        char[32] lb = void;
        int owner = -1;
        if (name.length <= lb.length)
        {
            foreach (i, ch; name)
                lb[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
            auto lname = cast(const(char)[]) lb[0 .. name.length];
            immutable op = aclCmdIndex(lname);
            immutable slot = commandRouteSlot(op, cast(string) lname, cmd.arr);
            // (WATCH: logOrderDump's record, for this thread; it holds no keys)
            if (slot >= 0 && slot != ROUTE_CROSSSLOT && lname != "watch")
                owner = cast(int) shardOfSlot(cast(ushort) slot);
        }
        if (owner < 0 && name.length == 9 && (name[0] == 'F' || name[0] == 'f')
                && eqICDebug(name, "FT.CREATE"))
        {
            // a Search definition lives on every shard
            foreach (uint s; 0 .. n)
                share[s].append(data[st .. pos]);
        }
        else if (owner < 0)
        {
            globals.append(data[st .. pos]); // keyless: global state, applied here
        }
        else
        {
            if (shareDb[owner] != db)
            {
                char[24] b = void;
                import core.stdc.stdio : snprintf;

                immutable m = snprintf(b.ptr, b.length, "%lld", db);
                repArrayHeader(share[owner], 2);
                repBulk(share[owner], "SELECT");
                repBulk(share[owner], b[0 .. m]);
                shareDb[owner] = db;
            }
            share[owner].append(data[st .. pos]);
        }
        ar.reset();
    }
    if (gThreadsPolicy)
    {
        immutable lent = raftBorrow(ALL_PARTS);
        partOuterLock(ALL_PARTS);
        foreach (uint p; 0 .. T_PARTS)
        {
            partBegin(p);
            snapshotApplyLocal(share[p].data);
            partEnd(p);
            share[p].release();
        }
        partOuterUnlock();
        raftGiveBack(lent);
    }
    else
    foreach (uint s; 0 .. n)
    {
        if (s == tShard)
            continue;
        ubyte* mem = null;
        immutable len = share[s].data.length;
        if (len)
        {
            mem = cast(ubyte*) malloc(len);
            if (mem !is null)
                memcpy(mem, share[s].data.ptr, len);
        }
        ulong[2] r = [cast(ulong) cast(size_t) mem, mem is null ? 0 : len];
        shardEnqueue(s, (cast(ubyte*) r.ptr)[0 .. 16], null, tShard, ShardMsg.snapLoad);
        shardWake(s);
    }
    if (!gThreadsPolicy)
        snapshotApplyLocal(share[tShard].data);
    // global commands (ACL SETUSER, SCRIPT LOAD, ...) once, on shard 0
    pos = 0;
    gApplying = true;
    scope (exit)
        gApplying = false;
    ByteBuffer sink;
    while (pos < globals.data.length)
    {
        immutable at = pos;
        RVal cmd;
        if (parseCommand(globals.data, pos, ar, cmd) != ParseStatus.ok)
            break;
        sink.clear();
        if (gReplicator.forLua(cmd))
            gReplicator.luaLater(globals.data[at .. pos]);
        else
            cast(void) dispatch(cmd, *myKeyspace(0), sink, ar); // (it touches no keys)
        ar.reset();
    }
}

@hotText
private int shardOwnerOf(const ref RVal cmd, int opcode, scope const(char)[] lname) nothrow
{
    import dreads.shard : shardOfSlot;
    import dreads.acl : commandRouteSlot, ROUTE_CROSSSLOT;

    immutable slot = commandRouteSlot(opcode, cast(string) lname, cmd.arr);
    if (slot == ROUTE_CROSSSLOT)
        return SHARD_CROSSSLOT;
    if (slot < 0)
        return -1; // keyless → run locally on this router's own keyspace
    return cast(int) shardOfSlot(cast(ushort) slot);
}

// FIRE a keyed command at its owning shard WITHOUT blocking (the raw RESP bytes are
// copied into the owner's inbound ring; the owner's drain fiber runs it on its own
// keyspace and ships the reply back). The ShardPending is recorded on the connection
// in command order; its reply is reaped later by flushShardPending. This is the async
// hop: many commands (to many shards) are in flight at once, all shards busy in
// parallel — instead of one blocking round-trip per command. The connection only ever
// blocks at a flush point, in order. Reaping-when-full keeps per-conn state bounded.
// --- RESP→bytecode cross-shard hop -------------------------------------------------
// The owner used to RE-PARSE the raw RESP bytes on every hop (perf: ~505 ins/op).
// The requester ALREADY parsed the command in the serve loop, so instead of shipping
// raw RESP for the owner to re-scan+validate, ship a tiny descriptor it computed for
// free — the arg offsets into the raw bytes — and the owner rebuilds the RVal by
// slicing, no parseValue. Wire form (all args are bulk strings, as every client
// command is):  [u32 argc][ (u32 off, u32 len) × argc ][ raw command bytes ]
// `off` is relative to the start of the raw bytes (== the requester's rawCmd).
// Append ONE command as a SECTION of an owner's coalesced hop message:
//   [u32 sectionBytes][u64 pending][u32 argc][i32 opcode][(u32 off,u32 len)×argc][raw]
// `off` is relative to the section's own raw bytes. The pending pointer rides in
// the section (the slot carries K commands, so the slot-level tag can't).
@hotText
private void appendHopCmd(ref ByteBuffer bc, const ref RVal cmd, scope const(ubyte)[] rawCmd,
        int opcode, uint db, void* pend) @trusted nothrow
{
    immutable uint argc = cast(uint) cmd.arr.length;
    immutable size_t hdrBytes = 4 + 8 + 8 + cast(size_t) argc * 8;
    immutable size_t sect = hdrBytes + rawCmd.length;
    // one reserve for the whole section, then indexed stores through typed
    // slices (bounds carried by the slice)
    auto raw = bc.freeSpace(sect);
    if (raw.length < sect)
        return; // OOM: can't stage the hop command; drop it rather than crash
    auto space = raw[0 .. sect];
    auto w = cast(uint[]) space[0 .. 4];
    w[0] = cast(uint)(sect - 4); // bytes after this length field
    *cast(ulong*)(space.ptr + 4) = cast(ulong) pend;
    auto h = cast(uint[]) space[12 .. hdrBytes];
    h[0] = argc;
    // opcode in the low 16 bits, the requester's current db in the high 16 — the
    // owner runs the command on ITS OWN gShardKs[owner][db] (per-shard 16 DBs)
    h[1] = (cast(uint) opcode & 0xFFFF) | (db << 16);
    auto base = cast(const(char)*) rawCmd.ptr;
    auto each = h.ptr + 2; // (two for each argument: hdrBytes)
    foreach (ref a; cmd.arr)
    {
        *each++ = cast(uint)(a.str.ptr - base); // offset into rawCmd
        *each++ = cast(uint) a.str.length;
    }
    copyTo(space[hdrBytes .. $], rawCmd);
    bc.grow(sect);
}

// Owner side: rebuild the RVal from the descriptor + raw bytes (which live in the
// ring slice `payload`, valid until the drain pops it — same lifetime parseValue's
// zero-copy slices had). No framing scan, no validation loop.
// Decode the section at `pos` of a coalesced hop message (see appendHopCmd),
// advancing `pos` past it. The rebuilt slices point into the ring slice — valid
// until the drain pops, exactly like the single-command descriptor was.
@hotText
private bool decodeHopSection(scope const(ubyte)[] payload, ref size_t pos, ref Arena arena,
        out RVal cmd, out int opcode, out uint db, out bool blocking, out bool resp3,
        out bool noblock, out void* pend, out const(ubyte)[] rawOut) @trusted nothrow
{
    if (payload.length - pos < 4)
        return false;
    immutable uint sect = *cast(const(uint)*)(payload.ptr + pos);
    if (sect < 16 || payload.length - pos - 4 < sect)
        return false;
    auto sec = payload[pos + 4 .. pos + 4 + sect];
    pos += 4 + sect;
    pend = cast(void*)*cast(const(ulong)*) sec.ptr;
    immutable uint argc = *cast(const(uint)*)(sec.ptr + 8);
    immutable uint packed = *cast(const(uint)*)(sec.ptr + 12);
    opcode = cast(int)(packed & (HOP_TRACK - 1));
    blocking = (packed & HOP_BLOCKING) != 0;
    resp3 = (packed & HOP_RESP3) != 0;
    noblock = (packed & HOP_NOBLOCK) != 0;
    db = packed >> 16;
    immutable size_t hdr = 16 + cast(size_t) argc * 8;
    if (argc == 0 || sec.length < hdr)
        return false;
    auto raw = sec[hdr .. $];
    if (expect((packed & HOP_TRACK) != 0, false))
    {
        if (raw.length < 8)
            return false;
        tHopTrack = *cast(const(ulong)*)(raw.ptr + raw.length - 8);
        trackStart(); // (so its end looks at tHopTrack)
        raw = raw[0 .. $ - 8];
    }
    rawOut = raw; // the original RESP bytes (the owner's AOF logs these verbatim)
    auto arr = arena.allocArray!RVal(argc);
    auto offs = sec.ptr + 16;
    foreach (i; 0 .. argc)
    {
        immutable uint off = *cast(const(uint)*)(offs + i * 8);
        immutable uint len = *cast(const(uint)*)(offs + i * 8 + 4);
        if (cast(size_t) off + len > raw.length)
            return false;
        arr[i].type = RType.BulkString;
        arr[i].str = (cast(const(char)*) raw.ptr + off)[0 .. len];
    }
    cmd.type = RType.Array;
    cmd.arr = arr;
    return true;
}

// --- BROADCAST primitive (keyless keyspace-wide commands) ------------------------
// A keyless command whose answer spans ALL shards (KEYS/DBSIZE/SCAN/FLUSH*/…) is
// fired to every shard over the SAME hop transport; each shard runs it on its own
// gShardKs[shard][db] (the drain's dispatch already does this — the partial reply),
// and the router MERGES the N replies. This is Redis-cluster-shaped, but it is also
// the fan-out core of the broker engine (pub/sub delivery, per-topic aggregation).

enum BroadcastKind : ubyte
{
    none = 0, // not a broadcast command
    sumInt, // DBSIZE / PUBLISH / *numsub — Σ of the :N replies
    gateOk, // FLUSHALL / FLUSHDB — +OK iff every shard replied +OK
    concatArr, // KEYS — one flat array = concat of the N arrays
    randomNonNil, // RANDOMKEY — a RANDOM non-$-1 reply (uniform across shards)
    unionArr, // PUBSUB (SHARD)CHANNELS — union of the N bulk arrays, deduped
    sumPairs, // PUBSUB (SHARD)NUMSUB — [ch,:n]* pairs, counts summed pairwise
    unionCount, // PUBSUB NUMPAT — :|union| of per-shard pattern-name arrays
    infoMerge, // INFO — per-field numeric aggregation of the N section texts
    ftSearch, // FT.SEARCH — merge the shards' partial result lists (ftindex)
    ftInfo, // FT.INFO — sum the shards' document counters (ftindex)
    ftAggregate, // FT.AGGREGATE — merge the shards' rows, run the pipeline (ftagg)
    ftHybrid, // FT.HYBRID — fuse the shards' candidates, run the tail (ftagg)
    firstReply, // every shard answers the same: the first reply (an error first)
    sortedUnion, // FT.TAGVALS — the union of the bulk arrays, sorted, deduped
    ftSpell, // FT.SPELLCHECK — the shards' words and counts merged (ftindex)
    clientLines, // CLIENT LIST — the shards' lines as they are, by id
    digests, // DEBUG DIGEST, DIGEST-VALUE — their xor (debugops)
    whoHasIt, // DEBUG OBJECT — the first reply that is no error, else the error
}

// CTFE opcode → BroadcastKind (indexed by aclCmdIndex, like gRouteFirstKey).
private immutable BroadcastKind[gCmdCats.length] gBroadcastKind = () {
    import dreads.aclcat : cmdIx;

    BroadcastKind[gCmdCats.length] t;
    t[cmdIx!"dbsize"] = BroadcastKind.sumInt;
    t[cmdIx!"flushdb"] = BroadcastKind.gateOk; // clears each shard's current db
    t[cmdIx!"flushall"] = BroadcastKind.gateOk; // each shard clears its own 16 dbs
    t[cmdIx!"keys"] = BroadcastKind.concatArr;
    t[cmdIx!"randomkey"] = BroadcastKind.randomNonNil;
    // Query Engine: definitions live on every shard, documents on their owner
    t[cmdIx!"ft.create"] = BroadcastKind.gateOk;
    t[cmdIx!"ft.dropindex"] = BroadcastKind.gateOk;
    t[cmdIx!"ft.alter"] = BroadcastKind.gateOk;
    t[cmdIx!"ft.aliasadd"] = BroadcastKind.gateOk;
    t[cmdIx!"ft.aliasupdate"] = BroadcastKind.gateOk;
    t[cmdIx!"ft.aliasdel"] = BroadcastKind.gateOk;
    t[cmdIx!"ft.dictadd"] = BroadcastKind.firstReply; // (every shard holds them all)
    t[cmdIx!"ft.dictdel"] = BroadcastKind.firstReply;
    t[cmdIx!"ft.tagvals"] = BroadcastKind.sortedUnion;
    t[cmdIx!"ft.synupdate"] = BroadcastKind.gateOk;
    t[cmdIx!"ft.drop"] = BroadcastKind.gateOk;
    t[cmdIx!"ft.spellcheck"] = BroadcastKind.ftSpell;
    t[cmdIx!"ft.search"] = BroadcastKind.ftSearch;
    t[cmdIx!"ft.info"] = BroadcastKind.ftInfo;
    t[cmdIx!"ft.aggregate"] = BroadcastKind.ftAggregate;
    t[cmdIx!"ft.hybrid"] = BroadcastKind.ftHybrid;
    // deferred: publish (dual pub/sub delivery path) — see the pub/sub phase.
    return t;
}();

BroadcastKind broadcastKindOf(int opcode) @nogc nothrow
{
    return (opcode >= 0 && opcode < cast(int) gBroadcastKind.length)
        ? gBroadcastKind[opcode] : BroadcastKind.none;
}

// SCAN across shards: NOT a broadcast — a COMPOSITE cursor walks one shard at a
// time. cursor = (shardIdx << 56) | innerCursor. Each call routes SCAN (with the
// inner cursor) to the current shard; when that shard is exhausted (inner→0) the
// next call advances to shard+1; cursor 0 when all shards are done. Keys are
// returned as they come — the same weak SCAN guarantee Redis gives.
private enum int SCAN_SHARD_SHIFT = 56;
private enum ulong SCAN_INNER_MASK = (1UL << SCAN_SHARD_SHIFT) - 1;

private void scanSharded(ref Conn c, int opcode, uint db, const ref RVal cmd,
        ref ByteBuffer o, ref Arena arena) nothrow
{
    import dreads.shard : tShard, gShardCount, shardEnqueue, shardWake, ShardMsg,
        ShardPending, acquireShardPending, releaseShardPending;
    import dreads.resp : parseValue, ParseStatus;

    if (c.shardPendCount > 0)
        flushShardPending(c, o);

    // decode the composite cursor
    ulong ucur;
    if (cmd.arr.length < 2 || !parseUlong(cmd.arr[1].str, ucur))
    {
        repError(o, "ERR invalid cursor");
        return;
    }
    uint shard = cast(uint)(ucur >> SCAN_SHARD_SHIFT);
    immutable ulong inner = ucur & SCAN_INNER_MASK;
    if (shard >= gShardCount)
    {
        scanEmit(o, 0, null); // out of range → done
        return;
    }

    // re-serialize SCAN with the INNER cursor (arg[1]), keeping the rest verbatim
    static ByteBuffer mbuf;
    mbuf.clear();
    char[24] nb = void;
    immutable nn = snprintfLong(nb[], cast(long) inner);
    mbuf.append("*");
    appendLongAscii(mbuf, cast(long) cmd.arr.length);
    mbuf.append("\r\n");
    foreach (i, ref a; cmd.arr)
    {
        auto part = (i == 1) ? cast(const(char)[]) nb[0 .. nn] : a.str;
        mbuf.append("$");
        appendLongAscii(mbuf, cast(long) part.length);
        mbuf.append("\r\n");
        mbuf.append(part);
        mbuf.append("\r\n");
    }

    // parse it back into an RVal so the hop descriptor's arg offsets are valid
    RVal mcmd;
    size_t pp = 0;
    if (parseValue(mbuf.data, pp, arena, mcmd) != ParseStatus.ok)
    {
        repError(o, "ERR scan: internal");
        return;
    }

    // fire the modified SCAN to `shard`, collect its reply
    auto pend = acquireShardPending();
    c.shardBc.clear();
    appendHopCmd(c.shardBc, mcmd, mbuf.data,
            cast(int)(cast(uint) opcode | (c.resp3 ? HOP_RESP3 : 0)
                | (c.scriptCaller ? HOP_SCRIPT : 0)), db, cast(void*) pend);
    shardEnqueue(shard, c.shardBc.data, null, tShard, ShardMsg.cmd);
    shardWake(shard);
    while (!pend.ready)
    {
        auto ec = pend.done.emitCount;
        if (pend.ready)
            break;
        try
            pend.done.wait(ec);
        catch (Exception)
        {
        }
    }
    // reply is *2\r\n$<L>\r\n<innerNext>\r\n<keys-array-bytes>, or an error
    auto r = pend.data;
    if (r.length && r[0] == '-') // the shard rejected it (bad TYPE, etc.) — propagate
    {
        o.append(r);
        releaseShardPending(pend);
        return;
    }
    ulong innerNext;
    size_t keysAt;
    immutable okParse = scanReplyParse(r, innerNext, keysAt);
    // compute the next composite cursor
    ulong nextCur;
    if (!okParse)
        nextCur = 0;
    else if (innerNext != 0)
        nextCur = (cast(ulong) shard << SCAN_SHARD_SHIFT) | (innerNext & SCAN_INNER_MASK);
    else if (shard + 1 < gShardCount)
        nextCur = cast(ulong)(shard + 1) << SCAN_SHARD_SHIFT; // next shard, inner 0
    else
        nextCur = 0; // all shards done
    // emit: [nextCur, <keys array bytes verbatim from the shard reply>]
    o.append("*2\r\n$");
    char[24] cb = void;
    immutable cn = snprintfLong(cb[], cast(long) nextCur);
    appendLongAscii(o, cast(long) cn);
    o.append("\r\n");
    o.append(cb[0 .. cn]);
    o.append("\r\n");
    if (okParse && keysAt <= r.length)
        o.append(r[keysAt .. $]);
    else
        o.append("*0\r\n");
    releaseShardPending(pend);
}

// Parse a SCAN reply `*2\r\n$L\r\n<cursor>\r\n<keys...>` → the cursor value and
// the offset where the keys array begins. false on a malformed reply.
private bool scanReplyParse(scope const(ubyte)[] r, out ulong cursor, out size_t keysAt) @nogc nothrow
{
    // skip "*2\r\n"
    if (r.length < 4 || r[0] != '*')
        return false;
    size_t i = 0;
    while (i < r.length && r[i] != '\n')
        i++;
    i++; // past *2\r\n
    if (i >= r.length || r[i] != '$')
        return false;
    // bulk length of the cursor
    size_t j = i + 1;
    long blen = 0;
    while (j < r.length && r[j] >= '0' && r[j] <= '9')
        blen = blen * 10 + (r[j++] - '0');
    j += 2; // past \r\n
    // the cursor digits
    cursor = 0;
    foreach (k; 0 .. cast(size_t) blen)
    {
        if (j + k >= r.length)
            return false;
        immutable d = r[j + k];
        if (d >= '0' && d <= '9')
            cursor = cursor * 10 + (d - '0');
    }
    keysAt = j + cast(size_t) blen + 2; // past the cursor + \r\n
    return keysAt <= r.length;
}

// SCAN reply with an explicit cursor + a key list (used for the empty/out-of-range case).
private void scanEmit(ref ByteBuffer o, ulong cursor, const(char)[][] keys) nothrow
{
    o.append("*2\r\n$");
    char[24] cb = void;
    immutable cn = snprintfLong(cb[], cast(long) cursor);
    appendLongAscii(o, cast(long) cn);
    o.append("\r\n");
    o.append(cb[0 .. cn]);
    o.append("\r\n");
    appendLongAscii2Array(o, keys);
}

// helpers: decimal ascii of a long into a buffer (returns length)
private size_t snprintfLong(char[] buf, long v) @nogc nothrow
{
    import core.stdc.stdio : snprintf;

    return cast(size_t) snprintf(buf.ptr, buf.length, "%lld", v);
}

private void appendLongAscii(ref ByteBuffer o, long v) nothrow
{
    char[24] b = void;
    immutable n = snprintfLong(b[], v);
    o.append(b[0 .. n]);
}

private void appendLongAscii2Array(ref ByteBuffer o, const(char)[][] keys) nothrow
{
    o.append("*");
    appendLongAscii(o, cast(long) keys.length);
    o.append("\r\n");
    foreach (k; keys)
    {
        o.append("$");
        appendLongAscii(o, cast(long) k.length);
        o.append("\r\n");
        o.append(k);
        o.append("\r\n");
    }
}

// Fire `cmd` to EVERY shard (each runs it locally), collect the N replies, merge
// them into `o` per `kind`. Blocks at the collect point like flushShardPending.
private void broadcastCommand(ref Conn c, int opcode, uint db, const ref RVal cmd,
        scope const(ubyte)[] rawCmd, BroadcastKind kind, ref ByteBuffer o) nothrow
{
    import dreads.shard : tShard, gShardCount, shardEnqueue, shardWake, ShardMsg,
        ShardPending, acquireShardPending, releaseShardPending;

    // any in-flight keyed hops must be reaped first — this reply comes after them
    if (c.shardPendCount > 0)
        flushShardPending(c, o);

    // threads policy: per-thread state is asked of the threads, not the partitions
    immutable byThread = gThreadsPolicy && threadScoped(opcode);
    immutable n = byThread ? gConfig.threads : gShardCount;
    ShardPending*[64] pend = void; // gShardCount <= MAX_SHARDS; 64 covers the wake bitmap
    if (n > pend.length)
    {
        repError(o, "ERR broadcast: too many shards");
        return;
    }
    // fire one single-section batch to each shard, carrying its own pending,
    // and collect (block per pending; the drain fiber delivers while we wait)
    // (or one shard after the other: `inTurn`)
    void await(ShardPending* p) nothrow
    {
        while (!p.ready)
        {
            auto ec = p.done.emitCount;
            if (p.ready)
                break;
            try
                p.done.wait(ec);
            catch (Exception)
            {
            }
        }
    }

    void scatter(int op, const ref RVal hc, scope const(ubyte)[] hraw, bool inTurn = false) nothrow
    {
        immutable track = c.tracking ? trackTag(c) : 0;
        tTrackHold = gThreadsPolicy;
        scope (exit)
            if (gThreadsPolicy)
            {
                tTrackHold = false;
                trackAfterPart();
            }
        foreach (uint sIdx; 0 .. n)
        {
            auto p = acquireShardPending();
            pend[sIdx] = p;
            c.shardBc.clear();
            appendHopCmd(c.shardBc, hc, hraw,
                    cast(int)(cast(uint) op | (c.resp3 ? HOP_RESP3 : 0)
                        | (c.scriptCaller ? HOP_SCRIPT : 0)), db, cast(void*) p);
            if (track)
                hopTrack(c.shardBc, track, hc, hraw.length);
            if (byThread)
                threadSend(sIdx, c.shardBc.data, null, tThread, TMsg.cmd);
            else
                shardEnqueue(sIdx, c.shardBc.data, null, tShard, ShardMsg.cmd);
            if (inTurn)
            {
                if (!byThread)
                    shardWake(sIdx);
                await(p);
            }
        }
        if (!inTurn && !byThread)
            foreach (uint sIdx; 0 .. n)
                shardWake(sIdx);
        foreach (uint sIdx; 0 .. n)
            await(pend[sIdx]);
        gRespProto = c.resp3 ? 3 : 2; // other connections ran meanwhile; the merge frames in it
    }

    // a text FT.SEARCH scores against the whole corpus: phase 1 gathers every
    // shard's statistics (document count, length, term frequencies), phase 2
    // hands their sums to the shards with the query
    if (kind == BroadcastKind.ftSearch)
    {
        import dreads.aclcat : cmdIx;
        import dreads.ftindex : ftNeedsStats, ftMergeStats;
        import dreads.mem : Arena;

        bool stats;
        withDefs(() { stats = ftNeedsStats(cmd.arr[1 .. $]); });
        if (stats)
        {
            scatter(cmdIx!"dreads.ftstatspart", cmd, rawCmd);
            const(ubyte)[][64] sreps;
            foreach (uint sIdx; 0 .. n)
                sreps[sIdx] = pend[sIdx].data;
            ByteBuffer raw2;
            Arena sar;
            RVal cmd2;
            withDefs(() { ftMergeStats(cmd, sreps[0 .. n], raw2, sar, cmd2); });
            foreach (uint sIdx; 0 .. n)
                releaseShardPending(pend[sIdx]);
            scatter(opcode, cmd2, raw2.data);
            raw2.release();
            goto merge;
        }
    }
    // FT.HYBRID's text branch always scores: phase 1 on its SEARCH query
    if (kind == BroadcastKind.ftHybrid)
    {
        import dreads.aclcat : cmdIx;
        import dreads.ftagg : ftHybStatsCmd;
        import dreads.ftindex : ftMergeStats;
        import dreads.mem : Arena;

        ByteBuffer raw1, raw2;
        Arena sar;
        RVal cmd1, cmd2;
        bool stats;
        withDefs(() { stats = ftHybStatsCmd(cmd, raw1, sar, cmd1); });
        if (stats)
        {
            scatter(cmdIx!"dreads.ftstatspart", cmd1, raw1.data);
            const(ubyte)[][64] sreps;
            foreach (uint sIdx; 0 .. n)
                sreps[sIdx] = pend[sIdx].data;
            withDefs(() { ftMergeStats(cmd, sreps[0 .. n], raw2, sar, cmd2); });
            foreach (uint sIdx; 0 .. n)
                releaseShardPending(pend[sIdx]);
            scatter(opcode, cmd2, raw2.data);
            raw1.release();
            raw2.release();
            goto merge;
        }
        raw1.release();
    }
    // a scoring FT.AGGREGATE (ADDSCORES) needs the same global statistics
    if (kind == BroadcastKind.ftAggregate)
    {
        import dreads.aclcat : cmdIx;
        import dreads.ftagg : ftAggNeedsStats, ftAggStatsCmd;
        import dreads.ftindex : ftMergeStats;
        import dreads.mem : Arena;

        bool stats;
        withDefs(() { stats = ftAggNeedsStats(cmd.arr[1 .. $]); });
        if (stats)
        {
            ByteBuffer raw1, raw2;
            Arena sar;
            RVal cmd1, cmd2;
            ftAggStatsCmd(cmd, raw1, sar, cmd1);
            scatter(cmdIx!"dreads.ftstatspart", cmd1, raw1.data);
            const(ubyte)[][64] sreps;
            foreach (uint sIdx; 0 .. n)
                sreps[sIdx] = pend[sIdx].data;
            withDefs(() { ftMergeStats(cmd, sreps[0 .. n], raw2, sar, cmd2); });
            foreach (uint sIdx; 0 .. n)
                releaseShardPending(pend[sIdx]);
            scatter(opcode, cmd2, raw2.data);
            raw1.release();
            raw2.release();
            goto merge;
        }
    }
    // A copy of the log stops the whole process while the system copies its page tables: the shards one
    // after the other, or who comes meanwhile waits for all of them.
    scatter(opcode, cmd, rawCmd, opcode == cmdIx!"bgrewriteaof");
merge:
    // merge
    if (kind == BroadcastKind.ftSpell)
    {
        import dreads.ftindex : ftSpellMerge;

        const(ubyte)[][64] sreps;
        foreach (uint sIdx; 0 .. n)
            sreps[sIdx] = pend[sIdx].data;
        ftSpellMerge(sreps[0 .. n], o);
    }
    else if (kind == BroadcastKind.ftSearch || kind == BroadcastKind.ftInfo
            || kind == BroadcastKind.ftAggregate || kind == BroadcastKind.ftHybrid)
    {
        import dreads.ftindex : ftMergeSearch, ftInfoMerge;
        import dreads.ftagg : ftAggMerge, ftHybridMerge;

        const(ubyte)[][64] reps;
        foreach (uint sIdx; 0 .. n)
            reps[sIdx] = pend[sIdx].data;
        withDefs(() {
            if (kind == BroadcastKind.ftSearch)
                ftMergeSearch(cmd.arr[1 .. $], reps[0 .. n], o);
            else if (kind == BroadcastKind.ftAggregate)
                ftAggMerge(cmd.arr[1 .. $], reps[0 .. n], o);
            else if (kind == BroadcastKind.ftHybrid)
                ftHybridMerge(cmd.arr[1 .. $], reps[0 .. n], o);
            else
                ftInfoMerge(cmd.arr[1 .. $], reps[0 .. n], o);
        });
    }
    else
        mergeBroadcast(kind, pend[0 .. n], o);
    foreach (uint sIdx; 0 .. n)
        releaseShardPending(pend[sIdx]);
}

/// The definition of a search index is about to be looked at outside the command that runs on it: to put the
/// answers together, to see what a user may. With the threads policy every partition has one, and another thread
/// may drop it meanwhile, so one is held: any that this thread has already, or else one of its own. (A script's
/// are changed by the thread that serves it alone: that one does not wait for them, with raft it never could.)
/// `look` must not yield.
private void withDefs(scope void delegate() nothrow look) nothrow
{
    import core.bitop : bsf;
    import dreads.alloc : gDataSlot;
    import dreads.shard : tShard;

    if (!gThreadsPolicy || tInPart)
        return look();
    immutable shard = tShard, slot = gDataSlot, ours = tOuter | tScriptParts;
    immutable p = ours != 0 ? cast(uint) bsf(ours) : tThread;
    if (ours == 0)
        partLock(p);
    tShard = p;
    gDataSlot = p;
    look();
    tShard = shard;
    gDataSlot = slot;
    if (ours == 0)
        partUnlock(p);
}

/// FT.PROFILE on a sharded server: the inner command runs scattered like any
/// FT.SEARCH / FT.AGGREGATE / FT.HYBRID, then the profile wraps its reply.
private void ftProfileSharded(ref Conn c, const ref RVal cmd, ref ByteBuffer o, ref Arena arena) nothrow
{
    import dreads.aclcat : cmdIx;
    import dreads.ftindex : ftProfileInner, ftProfileWrap;
    import core.time : MonoTime;

    if (c.shardPendCount > 0)
        flushShardPending(c, o); // (or what was asked before is answered inside the profile)
    RVal[] inner;
    bool good;
    withDefs(() { good = ftProfileInner(cmd.arr[1 .. $], arena, o, inner); });
    if (!good)
        return;
    // the inner command as a request (raw RESP + its value)
    ByteBuffer raw;
    scope (exit)
        raw.release();
    repArrayHeader(raw, inner.length);
    foreach (ref x; inner)
        repBulk(raw, x.str);
    // (a hop's arguments must point into its raw bytes: parse them back)
    import dreads.resp : parseValue, ParseStatus;

    RVal ic;
    size_t ppos = 0;
    if (parseValue(raw.data, ppos, arena, ic) != ParseStatus.ok || ic.type != RType.Array)
    {
        repError(o, "ERR FT.PROFILE: cannot lay out the inner command");
        return;
    }
    immutable op = inner[0].str == "FT.SEARCH" ? cmdIx!"ft.search"
        : inner[0].str == "FT.AGGREGATE" ? cmdIx!"ft.aggregate" : cmdIx!"ft.hybrid";
    immutable bk = broadcastKindOf(op);
    immutable hop = op == cmdIx!"ft.search" ? cmdIx!"dreads.ftsearchpart"
        : op == cmdIx!"ft.aggregate" ? cmdIx!"dreads.ftaggpart" : cmdIx!"dreads.fthybpart";
    ByteBuffer res;
    scope (exit)
        res.release();
    immutable t0 = MonoTime.currTime;
    broadcastCommand(c, hop, cast(uint) c.dbp.db, ic, raw.data, bk, res);
    immutable ms = cast(double)(MonoTime.currTime - t0).total!"usecs" / 1000.0;
    withDefs(() { ftProfileWrap(cmd.arr[1 .. $], res.data, ms, o, arena); });
}

/// FT.TAGVALS across shards: every array's bulks, sorted and deduped (an
/// error reply wins). A RESP3 set comes back a set.
private void mergeSortedUnion(ShardPending*[] pend, ref ByteBuffer o) nothrow
{
    import dreads.resp : parseValue, ParseStatus;
    import dreads.mem : Arena;
    import std.algorithm.sorting : sort;
    import core.stdc.string : memcmp;

    foreach (p; pend)
        if (p.data.length && p.data[0] == '-')
        {
            o.append(p.data);
            return;
        }
    Arena ar;
    size_t total = 0;
    RVal[64] vs;
    bool set3;
    foreach (i, p; pend)
    {
        size_t pos = 0;
        auto d = p.data;
        if (d.length && d[0] == '~')
        {
            // (a RESP3 set: read as an array)
            set3 = true;
            auto c = ar.allocArray!ubyte(d.length);
            c[] = d[];
            c[0] = '*';
            d = c;
        }
        if (parseValue(d, pos, ar, vs[i]) != ParseStatus.ok)
            continue;
        total += vs[i].arr.length;
    }
    auto all = ar.allocArray!(const(char)[])(total + 1)[0 .. total];
    size_t n = 0;
    foreach (i; 0 .. pend.length)
        foreach (ref e; vs[i].arr)
            all[n++] = e.str;
    sort!((x, y) {
        immutable m = x.length < y.length ? x.length : y.length;
        immutable c = m ? memcmp(x.ptr, y.ptr, m) : 0;
        return c != 0 ? c < 0 : x.length < y.length;
    })(all);
    size_t u = 0;
    foreach (k; 0 .. n)
        if (u == 0 || all[k] != all[u - 1])
            all[u++] = all[k];
    if (set3)
        repSetHeader(o, u);
    else
        repArrayHeader(o, u);
    foreach (v; all[0 .. u])
        repBulk(o, v);
}

// Merge the N partial RESP replies into `o` according to `kind`.
private void mergeBroadcast(BroadcastKind kind, ShardPending*[] pend, ref ByteBuffer o) nothrow
{

    final switch (kind)
    {
    case BroadcastKind.none:
        break;
    case BroadcastKind.sumInt:
        long total = 0;
        foreach (p; pend)
            total += parseRespInt(p.data);
        repInt(o, total);
        break;
    case BroadcastKind.clientLines:
        mergeClientLines(pend, o);
        break;
    case BroadcastKind.gateOk:
        // propagate the first error, else +OK
        foreach (p; pend)
            if (p.data.length && p.data[0] == '-')
            {
                o.append(p.data);
                return;
            }
        repSimple(o, "OK");
        break;
    case BroadcastKind.concatArr:
        // each reply is *M\r\n<M bulk strings>; emit *ΣM then all the bodies
        long total = 0;
        foreach (p; pend)
            total += parseRespArrayLen(p.data);
        repArrayHeader(o, total < 0 ? 0 : total);
        foreach (p; pend)
        {
            auto d = p.data;
            immutable body_ = respArrayBody(d);
            if (body_ > 0 && body_ <= d.length)
                o.append(d[body_ .. $]);
        }
        break;
    case BroadcastKind.randomNonNil:
        // RANDOMKEY: each shard replied with one of its own keys at random (or
        // nil if empty). Pick uniformly among the non-nil shard replies so the
        // draw isn't biased toward the lowest-indexed shard. Not weighted by a
        // shard's key count — same approximation Redis Cluster makes (it samples
        // one node), good enough for a random-key probe.
        import dreads.rand : randBelow;

        static bool isNil(scope const(ubyte)[] d) @nogc nothrow
        {
            return !(d.length >= 3 && !(d[0] == '$' && d[1] == '-'));
        }

        size_t live = 0;
        foreach (p; pend)
            if (!isNil(p.data))
                live++;
        if (live == 0)
        {
            o.append("$-1\r\n");
            break;
        }
        size_t pick = randBelow(live);
        foreach (p; pend)
        {
            auto d = p.data;
            if (isNil(d))
                continue;
            if (pick == 0)
            {
                o.append(d);
                break;
            }
            pick--;
        }
        break;
    case BroadcastKind.unionArr:
        // PUBSUB (SHARD)CHANNELS: a channel can have subscribers on several
        // routers — union the per-shard arrays and dedup (reply order is
        // unspecified, like Redis).
        static const(char)[][1024] uniqA; // TLS; slices point into pend replies
        immutable n = collectUnionBulks(pend, uniqA[]);
        repArrayHeader(o, n);
        foreach (u; uniqA[0 .. n])
            repBulk(o, u);
        break;
    case BroadcastKind.unionCount:
        // PUBSUB NUMPAT: each shard replied its distinct pattern NAMES (see the
        // drain's pubsub special-case) — the answer is the size of the union
        // (a sum would overcount a pattern subscribed on two routers).
        static const(char)[][1024] uniqC; // TLS
        repInt(o, cast(long) collectUnionBulks(pend, uniqC[]));
        break;
    case BroadcastKind.infoMerge:
        mergeInfoTexts(pend, o);
        break;
    case BroadcastKind.ftSearch, BroadcastKind.ftInfo, BroadcastKind.ftAggregate, BroadcastKind.ftHybrid,
            BroadcastKind.ftSpell:
        break;
    case BroadcastKind.firstReply:
        foreach (p; pend)
            if (p.data.length && p.data[0] == '-')
            {
                o.append(p.data);
                return;
            }
        if (pend.length)
            o.append(pend[0].data);
        break;
    case BroadcastKind.digests:
        import dreads.debugops : joinDigests;

        const(ubyte)[][64] parts;
        foreach (i, p; pend)
            parts[i] = p.data;
        joinDigests(parts[0 .. pend.length], o);
        break;
    case BroadcastKind.whoHasIt:
        foreach (p; pend)
            if (p.data.length && p.data[0] != '-')
            {
                o.append(p.data);
                return;
            }
        if (pend.length)
            o.append(pend[0].data);
        break;
    case BroadcastKind.sortedUnion:
        mergeSortedUnion(pend, o);
        break; // merged by broadcastCommand (needs the command's arguments)
    case BroadcastKind.sumPairs:
        // PUBSUB (SHARD)NUMSUB: every shard answers the SAME requested channels
        // in the SAME order — walk the replies in lockstep and sum the counts.
        import dreads.commands : parseLong;

        static const(char)[][512] chNames; // TLS; slices into the first reply
        static long[512] chSums;
        size_t k = 0;
        bool first = true;
        foreach (p; pend)
        {
            auto d = p.data;
            size_t pos = 0;
            const(char)[] hdr;
            if (!respLine(d, pos, hdr) || hdr.length < 2 || hdr[0] != '*')
                continue;
            size_t i = 0;
            while (pos < d.length && d[pos] == '$')
            {
                const(char)[] lenLine;
                if (!respLine(d, pos, lenLine))
                    break;
                long bl;
                if (lenLine.length < 2 || !parseLong(lenLine[1 .. $], bl) || bl < 0
                        || pos + cast(size_t) bl + 2 > d.length)
                    break;
                auto ch = cast(const(char)[]) d[pos .. pos + cast(size_t) bl];
                pos += cast(size_t) bl + 2;
                if (pos >= d.length || d[pos] != ':')
                    break;
                const(char)[] numLine;
                if (!respLine(d, pos, numLine))
                    break;
                long cnt = 0;
                cast(void) parseLong(numLine[1 .. $], cnt);
                if (first)
                {
                    if (i < chNames.length)
                    {
                        chNames[i] = ch;
                        chSums[i] = cnt;
                        k = i + 1;
                    }
                }
                else if (i < k)
                    chSums[i] += cnt;
                i++;
            }
            first = false;
        }
        repArrayHeader(o, k * 2);
        foreach (i; 0 .. k)
        {
            repBulk(o, chNames[i]);
            repInt(o, chSums[i]);
        }
        break;
    }
}

// --- INFO cross-shard aggregation (phase 2.5c, workstream (d)) -----------------
// Each shard rendered its own full INFO text (the drain's plain dispatch — its
// keyspace section iterates that shard's own db slice). The merge takes THIS
// shard's text as the base and rewrites the per-shard numeric fields:
//   - scalar counters that are TLS per shard (connected_clients, used_memory,
//     expired/evicted, total_error_replies, rdb_changes_since_last_save, ACL
//     denies, migrate sockets) are SUMMED across the N texts;
//   - blocked_clients is already a shared global (every text agrees) — kept;
//   - cmdstat_/errorstat_/dbN lines are UNIONED (a command counted only on the
//     key-owner shard must still appear) with their numeric fields summed.
// Everything else (versions, config mirrors, paused state) keeps the base value.
private immutable string[] INFO_SUM_FIELDS = [
    "aof_current_size", "aof_base_size",
    "connected_clients", "mem_clients_normal", "mem_mqtt_waiting", "expired_keys",
    "total_commands_processed", "instantaneous_ops_per_sec", "keyspace_hits", "keyspace_misses",
    "expired_fields", "evicted_keys", "total_error_replies",
    "migrate_cached_sockets", "acl_access_denied_auth", "acl_access_denied_cmd",
    "acl_access_denied_key", "acl_access_denied_channel",
    "rdb_changes_since_last_save", "tracking_total_keys", "tracking_total_items",
    "tracking_total_prefixes", // (a prefix counts once for each client)
    "total_blocking_keys", "total_blocking_keys_on_nokey",
];

// Extract the text payload of a bulk ($) or verbatim (=) INFO reply.
private const(char)[] infoReplyText(return scope const(ubyte)[] d) @nogc nothrow @trusted
{
    if (d.length < 4 || (d[0] != '$' && d[0] != '='))
        return null;
    size_t pos = 0;
    const(char)[] hdr;
    if (!respLine(d, pos, hdr))
        return null;
    auto t = cast(const(char)[]) d[pos .. d.length >= pos + 2 ? d.length - 2 : pos];
    if (d[0] == '=' && t.length >= 4 && t[0 .. 4] == "txt:")
        t = t[4 .. $]; // verbatim carries a format prefix
    return t;
}

// Find `name` as a line key in `text` ("name:..." at a line start), returning
// the value slice up to the line end (null if absent).
private const(char)[] infoFindLine(return scope const(char)[] text, scope const(char)[] name) @nogc nothrow @trusted
{
    size_t i = 0;
    while (i < text.length)
    {
        if (i + name.length < text.length && text[i .. i + name.length] == name
                && text[i + name.length] == ':')
        {
            size_t v = i + name.length + 1, e = v;
            while (e < text.length && text[e] != '\r' && text[e] != '\n')
                e++;
            return text[v .. e];
        }
        while (i < text.length && text[i] != '\n')
            i++;
        i++;
    }
    return null;
}

// Parse the leading unsigned integer of `v` (0 if none/null).
private ulong infoNum(scope const(char)[] v) @nogc nothrow
{
    ulong n = 0;
    foreach (ch; v)
    {
        if (ch < '0' || ch > '9')
            break;
        n = n * 10 + (ch - '0');
    }
    return n;
}

// Extract `field=` inside a comma-separated value like "calls=3,usec=0,...".
private ulong infoField(scope const(char)[] v, scope const(char)[] field) @nogc nothrow
{
    size_t i = 0;
    while (i < v.length)
    {
        if (i + field.length + 1 <= v.length && v[i .. i + field.length] == field
                && v[i + field.length] == '=')
            return infoNum(v[i + field.length + 1 .. $]);
        while (i < v.length && v[i] != ',')
            i++;
        i++;
    }
    return 0;
}

private bool infoIsSumField(scope const(char)[] name) @nogc nothrow
{
    foreach (f; INFO_SUM_FIELDS)
        if (name == f)
            return true;
    return false;
}

// Advance past a family's lines (prefix-keyed) following a section header.
private size_t infoSkipFamily(scope const(char)[] t, size_t i, scope const(char)[] prefix) @nogc nothrow
{
    while (i < t.length)
    {
        if (!(i + prefix.length < t.length && t[i .. i + prefix.length] == prefix))
            break;
        while (i < t.length && t[i] != '\n')
            i++;
        i++;
    }
    return i;
}

// Collect the distinct `prefix`-keyed line keys across all texts into `keys`.
private size_t infoCollectKeys(scope const(char)[][] texts, scope const(char)[] prefix,
        const(char)[][] keys, bool dbNumeric) @nogc nothrow
{
    size_t nk = 0;
    foreach (t; texts)
    {
        size_t i = 0;
        while (i < t.length)
        {
            if (i + prefix.length < t.length && t[i .. i + prefix.length] == prefix)
            {
                size_t e = i;
                while (e < t.length && t[e] != ':' && t[e] != '\n')
                    e++;
                if (e < t.length && t[e] == ':')
                {
                    auto key = t[i .. e];
                    bool ok = true;
                    if (dbNumeric) // require db<digits> exactly (not "dbsize")
                    {
                        ok = key.length > prefix.length;
                        foreach (ch; key[prefix.length .. $])
                            if (ch < '0' || ch > '9')
                            {
                                ok = false;
                                break;
                            }
                    }
                    if (ok)
                    {
                        bool dup = false;
                        foreach (k2; keys[0 .. nk])
                            if (k2 == key)
                            {
                                dup = true;
                                break;
                            }
                        if (!dup && nk < keys.length)
                            keys[nk++] = key;
                    }
                }
            }
            while (i < t.length && t[i] != '\n')
                i++;
            i++;
        }
    }
    return nk;
}

// cmdstat lines: calls/usec summed, the literal usec_per_call kept, rejected/
// failed summed — rendered exactly like the local emit so `cmdrstat` matches.
private void infoEmitCmdstats(ref ByteBuffer ob, scope const(char)[][] texts) nothrow
{
    import core.stdc.stdio : snprintf;

    static const(char)[][1024] keys; // TLS
    immutable nk = infoCollectKeys(texts, "cmdstat_", keys[], false);
    char[256] lb = void;
    foreach (key; keys[0 .. nk])
    {
        ulong calls = 0, usec = 0, rej = 0, fail = 0;
        foreach (t; texts)
        {
            auto v = infoFindLine(t, key);
            if (v is null)
                continue;
            calls += infoField(v, "calls");
            usec += infoField(v, "usec");
            rej += infoField(v, "rejected_calls");
            fail += infoField(v, "failed_calls");
        }
        auto n = snprintf(lb.ptr, lb.length,
                "%.*s:calls=%llu,usec=%llu,usec_per_call=0.00,rejected_calls=%llu,failed_calls=%llu\r\n",
                cast(int) key.length, key.ptr, calls, usec, rej, fail);
        ob.append(lb[0 .. n]);
    }
}

private void infoEmitErrorstats(ref ByteBuffer ob, scope const(char)[][] texts) nothrow
{
    import core.stdc.stdio : snprintf;

    static const(char)[][512] keys; // TLS
    immutable nk = infoCollectKeys(texts, "errorstat_", keys[], false);
    char[256] lb = void;
    foreach (key; keys[0 .. nk])
    {
        ulong count = 0;
        foreach (t; texts)
        {
            auto v = infoFindLine(t, key);
            if (v !is null)
                count += infoField(v, "count");
        }
        auto n = snprintf(lb.ptr, lb.length, "%.*s:count=%llu\r\n",
                cast(int) key.length, key.ptr, count);
        ob.append(lb[0 .. n]);
    }
}

// db lines: keys/expires/volatile-items summed, avg_ttl kept 0.
private void infoEmitKeyspace(ref ByteBuffer ob, scope const(char)[][] texts) nothrow
{
    import core.stdc.stdio : snprintf;

    static const(char)[][32] keys; // TLS
    immutable nk = infoCollectKeys(texts, "db", keys[], true);
    char[256] lb = void;
    foreach (key; keys[0 .. nk])
    {
        ulong keysN = 0, expires = 0, vol = 0;
        foreach (t; texts)
        {
            auto v = infoFindLine(t, key);
            if (v is null)
                continue;
            keysN += infoField(v, "keys");
            expires += infoField(v, "expires");
            vol += infoField(v, "keys_with_volatile_items");
        }
        auto n = snprintf(lb.ptr, lb.length,
                "%.*s:keys=%llu,expires=%llu,avg_ttl=0,keys_with_volatile_items=%llu\r\n",
                cast(int) key.length, key.ptr, keysN, expires, vol);
        ob.append(lb[0 .. n]);
    }
}

// The infoMerge body: base = this shard's own text, fields rewritten per policy.
private void mergeInfoTexts(ShardPending*[] pend, ref ByteBuffer o) nothrow
{
    import core.stdc.stdio : snprintf;
    import dreads.resp : repVerbatim;
    import dreads.shard : tShard;

    static const(char)[][64] textsBuf; // TLS
    size_t nt = 0;
    foreach (p; pend)
    {
        auto t = infoReplyText(p.data);
        if (t !is null && nt < textsBuf.length)
            textsBuf[nt++] = t;
    }
    auto texts = textsBuf[0 .. nt];
    if (texts.length == 0)
    {
        repVerbatim(o, "txt", "");
        return;
    }
    auto base = tShard < texts.length ? texts[tShard] : texts[0];
    static ByteBuffer mb; // TLS: the merged text
    mb.clear();
    char[256] lb = void;
    size_t i = 0;
    while (i < base.length)
    {
        size_t le = i;
        while (le < base.length && base[le] != '\r' && base[le] != '\n')
            le++;
        auto line = base[i .. le];
        size_t next = le;
        while (next < base.length && (base[next] == '\r' || base[next] == '\n'))
        {
            if (base[next] == '\n')
            {
                next++;
                break;
            }
            next++;
        }
        size_t c = 0;
        while (c < line.length && line[c] != ':')
            c++;
        auto key = line[0 .. c];
        if (key == "used_memory") // the first of what putMemory writes
        {
            import dreads.info : putMemory;

            ulong used, most;
            foreach (t; texts)
            {
                used += infoNum(infoFindLine(t, key));
                most += infoNum(infoFindLine(t, "used_memory_peak"));
            }
            putMemory(mb, used, most);
            enum AFTER = "mem_clients_normal:";
            while (next + AFTER.length < base.length && base[next .. next + AFTER.length] != AFTER)
                next++;
        }
        else if (c < line.length && infoIsSumField(key))
        {
            ulong sum = 0;
            foreach (t; texts)
                sum += infoNum(infoFindLine(t, key));
            auto n = snprintf(lb.ptr, lb.length, "%.*s:%llu\r\n",
                    cast(int) key.length, key.ptr, sum);
            mb.append(lb[0 .. n]);
        }
        else if (line == "# Commandstats")
        {
            mb.append("# Commandstats\r\n");
            infoEmitCmdstats(mb, texts);
            i = infoSkipFamily(base, next, "cmdstat_");
            continue;
        }
        else if (line == "# Errorstats")
        {
            mb.append("# Errorstats\r\n");
            infoEmitErrorstats(mb, texts);
            i = infoSkipFamily(base, next, "errorstat_");
            continue;
        }
        else if (line == "# Keyspace")
        {
            mb.append("# Keyspace\r\n");
            infoEmitKeyspace(mb, texts);
            i = infoSkipFamily(base, next, "db");
            continue;
        }
        else
        {
            mb.append(line);
            mb.append("\r\n");
        }
        i = next;
    }
    repVerbatim(o, "txt", cast(const(char)[]) mb.data);
}

// Collect the union of the bulk strings of N array replies into `uniq`
// (deduped, order of first appearance). Bounded: past uniq.length the tail is
// dropped (introspection scale, not data). Returns the union size.
private size_t collectUnionBulks(ShardPending*[] pend, const(char)[][] uniq) nothrow
{
    import dreads.commands : parseLong;

    size_t n = 0;
    foreach (p; pend)
    {
        auto d = p.data;
        size_t pos = 0;
        const(char)[] hdr;
        if (!respLine(d, pos, hdr) || hdr.length < 2 || hdr[0] != '*')
            continue;
        while (pos < d.length && d[pos] == '$')
        {
            const(char)[] lenLine;
            if (!respLine(d, pos, lenLine))
                break;
            long bl;
            if (lenLine.length < 2 || !parseLong(lenLine[1 .. $], bl) || bl < 0
                    || pos + cast(size_t) bl + 2 > d.length)
                break;
            auto ch = cast(const(char)[]) d[pos .. pos + cast(size_t) bl];
            pos += cast(size_t) bl + 2;
            bool dup = false;
            foreach (u; uniq[0 .. n])
                if (u == ch)
                {
                    dup = true;
                    break;
                }
            if (!dup && n < uniq.length)
                uniq[n++] = ch;
        }
    }
    return n;
}

// Advance `pos` past one CRLF-terminated line of `d`, yielding its body.
private bool respLine(scope const(ubyte)[] d, ref size_t pos, out const(char)[] line) @nogc nothrow
{
    size_t e = pos;
    while (e + 1 < d.length && !(d[e] == '\r' && d[e + 1] == '\n'))
        e++;
    if (e + 1 >= d.length)
        return false;
    line = cast(const(char)[]) d[pos .. e];
    pos = e + 2;
    return true;
}

// Parse a leading RESP integer reply `:N\r\n` → N (0 on anything else).
private long parseRespInt(scope const(ubyte)[] d) @nogc nothrow
{
    if (d.length < 3 || d[0] != ':')
        return 0;
    long v = 0;
    bool neg = false;
    size_t i = 1;
    if (i < d.length && d[i] == '-')
    {
        neg = true;
        i++;
    }
    for (; i < d.length && d[i] >= '0' && d[i] <= '9'; i++)
        v = v * 10 + (d[i] - '0');
    return neg ? -v : v;
}

// Parse a RESP array header `*M\r\n` → M (0 on anything else / empty).
private long parseRespArrayLen(scope const(ubyte)[] d) @nogc nothrow
{
    if (d.length < 4 || d[0] != '*')
        return 0;
    long v = 0;
    for (size_t i = 1; i < d.length && d[i] >= '0' && d[i] <= '9'; i++)
        v = v * 10 + (d[i] - '0');
    return v;
}

// Offset of the array BODY (past `*M\r\n`), or -1.
private size_t respArrayBody(scope const(ubyte)[] d) @nogc nothrow
{
    foreach (i; 0 .. d.length - 1)
        if (d[i] == '\r' && d[i + 1] == '\n')
            return i + 2;
    return 0;
}

@hotText
private void shardFire(ref Conn c, int owner, int opcode, uint db, const ref RVal cmd,
        scope const(ubyte)[] rawCmd, ref ByteBuffer o) nothrow
{
    import dreads.shard : tShard, shardEnqueue, shardEnqueue2, shardWake,
        acquireShardPending, ShardMsg;

    c.chunkHops++;
    auto p = acquireShardPending();
    if (owner < 64)
    {
        // COALESCED: stage the command in this owner's batch buffer; the whole
        // batch travels as ONE ring slot at the flush point (with the wakes).
        appendHopCmd(c.hopBatch[owner], cmd, rawCmd,
                cast(int)(cast(uint) opcode | (c.resp3 ? HOP_RESP3 : 0)), db, cast(void*) p);
        if (expect(c.tracking, false))
            hopTrack(c.hopBatch[owner], trackTag(c), cmd, rawCmd.length);
        c.shardTouch |= 1UL << owner;
    }
    else
    {
        // rare high shard id (beyond the touch/batch bitmaps): fire a batch of
        // one immediately, and wake now
        c.shardBc.clear();
        appendHopCmd(c.shardBc, cmd, rawCmd,
                cast(int)(cast(uint) opcode | (c.resp3 ? HOP_RESP3 : 0)), db, cast(void*) p);
        if (c.tracking)
            hopTrack(c.shardBc, trackTag(c), cmd, rawCmd.length);
        shardEnqueue(cast(uint) owner, c.shardBc.data, null, tShard, ShardMsg.cmd);
        shardWake(cast(uint) owner);
    }
    if (c.shardPendCount == PIPELINE_CAP)
        flushShardPending(c, o); // buffer full: flush batches + reap in order, then continue
    c.shardPends[c.shardPendCount++] = cast(void*) p;
}

// Reap every in-flight shard hop, appending each reply in command order (so the output
// stays in pipeline order and a following inline command observes them). The ONLY place
// the connection fiber blocks on a hop — at the batch boundary, not per command; while
// it waits the event loop runs this thread's drain fiber (which delivers the replies)
// and the other connections.
// `direct`, if given, takes a big reply's bytes itself (sending `o` first).
@hotText
private void flushShardPending(ref Conn c, ref ByteBuffer o,
        scope bool delegate(scope const(ubyte)[]) nothrow direct = null) nothrow
{
    import dreads.shard : ShardMsg, ShardPending, releaseShardPending, shardEnqueue,
        shardWake, tShard;
    import core.bitop : bsf;

    immutable inCommand = gCmdConn is (() @trusted => &c)();
    bool waited;
    // Ship every owner's staged batch as ONE ring slot, then wake — once each.
    // The push must come first (a wake with an empty ring is a lost signal for
    // commands still sitting in staging), and the whole batch travels in one
    // cross-core cache-line handoff instead of one per command.
    if (gThreadsPolicy && (!c.inExec || gReplicator !is null) && partsWaitScript(c.shardTouch))
    {
        afterWait(c);
        if (!inCommand) // (the end of a batch: nobody would take it back, and the connection may end)
            gCmdConn = null;
    }
    auto t = c.shardTouch;
    c.shardTouch = 0;
    while (t)
    {
        immutable s = cast(uint) bsf(t);
        if (c.hopBatch[s].length)
        {
            if (gThreadsPolicy)
                tSending = &c; // (they run in there, now)
            shardEnqueue(s, c.hopBatch[s].data, null, tShard, ShardMsg.cmd);
            tSending = null;
            c.hopBatch[s].clear();
        }
        shardWake(s);
        t &= t - 1;
    }

    foreach (i; 0 .. c.shardPendCount)
    {
        auto p = cast(ShardPending*) (() @trusted => c.shardPends.ptr[i])(); // (never more than PIPELINE_CAP: shardFire)
        while (!p.ready) // same-thread wake: my drain fiber emits done on delivery
        {
            auto ec = p.done.emitCount;
            if (p.ready)
                break;
            waited = true;
            try
                p.done.wait(ec);
            catch (Exception)
            {
            }
        }
        if (expect(!p.special, true))
            o.append(p.local.data);
        else if (p.muted)
        {
        }
        else if (p.data.length < REPLY_DIRECT || direct is null || !direct(p.data))
            o.append(p.data);
        releaseShardPending(p);
    }
    c.shardPendCount = 0;
    c.raftStaged = false;
    if (waited && inCommand) // (others had their turn meanwhile)
        afterWait(c);
}

// Ship a same-slot transaction to its key-owner shard as ONE unit (phase
// 2.5d): the drain executes the queued sections back-to-back with no yield —
// ATOMIC on the owner — and fires wakes/notifications once, at the end (a
// blocked client must not wake mid-transaction; its key may expire before the
// transaction finishes — the "reprocessing" contract). Returns false when the
// transaction cannot ship: keys span owners or slots, a keyless/server-layer
// command is queued (only DEBUG SLEEP is allowed through — it sleeps the
// owner's thread exactly like Redis's whole-server stall), a restricted user
// needs the per-slot ACL re-check, or the owner is this very shard.
private int execUnitOwner(ref Conn c, ref Arena arena) nothrow
{
    import dreads.acl : aclCmdIndex;
    import dreads.shard : tShard;

    if (c.multiCount == 0)
        return -1;
    // the replay checks each command against the user's rights again (they may have
    // changed since it was queued); a unit is checked here, and only if all pass
    immutable restricted = gAclActive && c.user !is null && !aclUnrestricted(c.user);
    int owner = -1;
    {
        // classify every queued command and find the single owner
        size_t qpos = 0;
        foreach (_; 0 .. c.multiCount)
        {
            RVal qcmd;
            if (parseValue(c.multiQueue.data, qpos, arena, qcmd) != ParseStatus.ok)
                return -1;
            if (qcmd.type != RType.Array || qcmd.arr.length == 0)
                return -1;
            auto name = qcmd.arr[0].str;
            char[CMD_NAME_MAX] nbuf = void;
            if (name.length > nbuf.length)
                return -1;
            foreach (i, ch; name)
                nbuf[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
            auto qlname = cast(const(char)[]) nbuf[0 .. name.length];
            switch (qlname)
            {
            case "debug":
                if (qcmd.arr.length < 2 || !eqICDebug(qcmd.arr[1].str, "SLEEP"))
                    return -1;
                continue; // keyless but shippable (see the drain's exec handler)
            case "migrate", "eval", "evalsha", "eval_ro", "evalsha_ro",
                 "fcall", "fcall_ro":
                return -1; // keyed but server-layer — cannot run on the drain
            default:
                break;
            }
            immutable int opc = aclCmdIndex(qlname);
            // Under raft a write goes through the log. Run by the owner's drain it
            // would be acknowledged and never reach the other nodes.
            if (gReplicator !is null && raftLogsByIdx(opc))
                return -1;
            if (restricted && !aclAllowsKeyed(c, qcmd, opc, qlname))
                return -1;
            immutable so = shardOwnerOf(qcmd, opc, qlname);
            if (so == SHARD_CROSSSLOT || so < 0)
                return -1; // cross-slot, or keyless/server-layer
            if (owner < 0)
                owner = so;
            else if (owner != so)
                return -1;
        }
    }
    if (owner < 0 || (cast(uint) owner == tShard && !gThreadsPolicy))
        return -1;
    return owner;
}

/// May the connection's user run this keyed data command? Silent: whoever refuses
/// it for real says so (aclDenies).
private bool aclAllowsKeyed(ref Conn c, const ref RVal cmd, int opc, scope const(char)[] lname) nothrow
{
    return opc >= 0 && c.authed && aclRefusal(c.user, opc, lname, cmd.arr, c.dbp.db).kind is null;
}

/// Second half: ship it to `owner`, with the watched keys that live there.
private void shardExecAsUnit(ref Conn c, ref ByteBuffer o, ref Arena arena, int owner) nothrow
{
    import dreads.acl : aclCmdIndex;
    import dreads.shard : tShard, acquireShardPending, releaseShardPending,
        shardEnqueue, shardWake, ShardMsg;

    // encode the whole transaction as one coalesced batch
    immutable track = c.tracking ? trackTag(c) : 0;
    auto p = acquireShardPending();
    c.shardBc.clear();
    if (c.watchedCount) // [u32 bytes][records] first
    {
        uint n = 0;
        c.shardBc.append((&n)[0 .. 1]);
        appendWatched(c.shardBc, owner, &c.watched);
        *(() @trusted => cast(uint*) c.shardBc.data.ptr)() = cast(uint)(c.shardBc.length - 4);
    }
    {
        size_t qpos = 0;
        foreach (_; 0 .. c.multiCount)
        {
            RVal qcmd;
            immutable size_t qs = qpos;
            cast(void) parseValue(c.multiQueue.data, qpos, arena, qcmd);
            auto name = qcmd.arr[0].str;
            char[CMD_NAME_MAX] nbuf = void;
            foreach (i, ch; name)
                nbuf[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
            auto qlname = cast(const(char)[]) nbuf[0 .. name.length];
            uint flags = c.resp3 ? HOP_RESP3 : 0;
            immutable int opc = aclCmdIndex(qlname);
            if (qlname != "debug" && opc >= 0 && gCmdBlockingHop.ofOp(opc)
                    && isBlockingHopForm(opc, qcmd.arr[1 .. $]))
                flags |= HOP_BLOCKING | HOP_NOBLOCK; // one-shot form on the owner
            appendHopCmd(c.shardBc, qcmd, c.multiQueue.data[qs .. qpos],
                    cast(int)(cast(uint) opc | flags), cast(uint) c.dbp.db, cast(void*) p);
            if (track)
                hopTrack(c.shardBc, track, qcmd, qpos - qs);
        }
    }
    immutable watched = gThreadsPolicy && c.watching;
    if (gThreadsPolicy && gConfig.maxmemory != 0)
        cast(void) partsMakeRoom();
    if (gThreadsPolicy)
        cast(void) partsWaitScript(c.watchParts | (1UL << owner));
    if (watched)
    {
        // the WATCH verdict and the transaction are ONE step: hold every
        // watched partition across both
        partOuterLock(c.watchParts | (1UL << owner));
        if (partWatchChanged(c))
        {
            partOuterUnlock();
            releaseShardPending(p);
            repNullArray(o);
            return;
        }
    }
    shardEnqueue(cast(uint) owner, c.shardBc.data, null, tShard,
            c.watchedCount ? ShardMsg.execWatch : ShardMsg.execBatch);
    shardWake(cast(uint) owner);
    if (watched)
        partOuterUnlock();
    // synchronous wait: every section is one-shot (HOP_NOBLOCK), so the batch
    // completes in bounded time (DEBUG SLEEP included — it bounds itself)
    awaitShardPending(p);
    gRespProto = c.resp3 ? 3 : 2;
    if (p.data.length == 0) // a watched key had changed: nothing ran
        repNullArray(o);
    else
    {
        repArrayHeader(o, c.multiCount);
        o.append(p.data);
    }
    releaseShardPending(p);
}

// IR-1: opcode → pure data command, served ENTIRELY by dispatch() — no case in
// executeCommand's (or handleCommand's) server-layer string switch touches it.
// The hot path skips the uppercase conversion and the string switch for these.
// CONSERVATIVE whitelist: a data command missing here merely stays on the slow
// path; NEVER add a command that has a `case` in either switch.
private immutable bool[gCmdCats.length] gPureDispatch = () {
    bool[gCmdCats.length] t;
    foreach (i, c; gCmdCats)
        foreach (name; ["set", "get", "incr", "decr", "incrby", "decrby",
                "incrbyfloat", "append", "strlen", "getset", "getdel", "getex",
                "setex", "psetex", "setnx", "setrange", "getrange", "mget",
                "mset", "msetnx", "del", "unlink", "exists", "type", "touch",
                "expire", "pexpire", "expireat", "pexpireat", "ttl", "pttl",
                "persist", "expiretime", "pexpiretime", "lpush", "rpush",
                "lpushx", "rpushx", "lpop", "rpop", "llen", "lrange", "lindex",
                "lset", "linsert", "lrem", "ltrim", "lpos", "lmove", "lmovem",
                "rpoplpush", "lmpop", "hset", "hget", "hdel", "hlen", "hmget",
                "hmset", "hgetall", "hkeys", "hvals", "hexists", "hincrby",
                "hincrbyfloat", "hsetnx", "hstrlen", "hrandfield", "sadd",
                "srem", "sismember", "smismember", "scard", "smembers", "spop",
                "srandmember", "smove", "sinter", "sunion", "sdiff",
                "sinterstore", "sunionstore", "sdiffstore", "sintercard", "sunioncard", "sdiffcard", "increx",
                "zadd", "zrem", "zscore", "zmscore", "zcard", "zcount",
                "zincrby", "zrange", "zrevrange", "zrangebyscore",
                "zrevrangebyscore", "zrangebylex", "zrevrangebylex", "zrank",
                "zrevrank", "zpopmin", "zpopmax", "zmpop", "zrandmember",
                "xadd", "xcfgset", "xidmprecord", "xlen", "xrange", "xrevrange", "xdel", "xack", "xnack",
                "setbit", "getbit", "bitcount", "bitpos", "pfadd", "pfcount",
                "hscan", "sscan", "zscan", "ping", "echo",
                "bitfield", "bitfield_ro", "bitop", "delex", "delifeq", "digest", "lcs", "msetex", "pfmerge",
                "geoadd", "geodist", "geohash", "geopos", "geosearch", "geosearchstore",
                "georadius", "georadius_ro", "georadiusbymember", "georadiusbymember_ro",
                "hexpire", "hexpireat", "hexpiretime", "hpexpire", "hpexpireat", "hpexpiretime",
                "httl", "hpttl", "hpersist", "hgetdel", "hgetex", "hsetex",
                "xackdel", "xautoclaim", "xclaim", "xdelex", "xpending", "xsetid", "xtrim",
                "zdiff", "zdiffstore", "zinter", "zintercard", "zinterstore", "zlexcount", "zrangestore",
                "zremrangebylex", "zremrangebyrank", "zremrangebyscore", "zunion", "zunionstore",
                "json.arrappend", "json.arrindex", "json.arrinsert", "json.arrlen", "json.arrpop", "json.arrtrim",
                "json.clear", "json.del", "json.get", "json.merge", "json.numincrby", "json.objkeys", "json.objlen",
                "json.set", "json.strappend", "json.strlen", "json.toggle", "json.type"])
            if (c.name == name)
                t[i] = true;
    return t;
}();

// CTFE: opcode → is a blocking-hop candidate (phase 2.5b). Pop family true
// unconditionally; XREAD/XREADGROUP marked but need the BLOCK-keyword check
// (isBlockingHopForm); WAIT/WAITAOF are AclCat.blocking but keyless — never
// routed here. Indexed by shardOpcode: the hot path pays ONE array load per
// keyed command instead of a string switch (measured 0.5% in shards=2 profile).
private immutable bool[gCmdCats.length] gCmdBlockingHop = () {
    bool[gCmdCats.length] t;
    foreach (i, c; gCmdCats)
        foreach (name; ["blpop", "brpop", "bzpopmin", "bzpopmax", "blmove", "blmovem",
                "brpoplpush", "blmpop", "bzmpop", "xread", "xreadgroup"])
            if (c.name == name)
                t[i] = true;
    return t;
}();

// opcode -> "has subcommands": aclIsContainer by index, for handleCommand's
// arg[1] stash (one array load on the hot path instead of a name scan).
private immutable bool[gCmdCats.length] gCmdIsContainer = () {
    import dreads.aclsub : gSubCmds;

    bool[gCmdCats.length] t;
    foreach (i, c; gCmdCats)
        foreach (ref sc; gSubCmds)
            if (sc.container == c.name)
                t[i] = true;
    return t;
}();

unittest
{
    import dreads.acl : aclIsContainer;

    foreach (i, c; gCmdCats)
        assert(gCmdIsContainer[i] == aclIsContainer(c.name), c.name);
}

// The slow half of the gate, reached ONLY for marked opcodes: XREAD/XREADGROUP
// block only when a BLOCK keyword is present (the pop family always does).
// Over-marking is harmless: the owner's serveBlockingSwitch falls back to a
// plain dispatch when the form turns out not to block.
private bool isBlockingHopForm(int opcode, const(RVal)[] args) nothrow
{
    import dreads.aclcat : cmdIx;

    if (opcode != cmdIx!"xread" && opcode != cmdIx!"xreadgroup")
        return true; // pop family: always a blocking form
    foreach (ref a; args)
        if (eqICDebug(a.str, "BLOCK"))
            return true;
    return false;
}

// Fire a BLOCKING command at its key-owner shard and wait SYNCHRONOUSLY for the
// reply (phase 2.5b). The owner parks a fiber (see remoteBlockServe); this conn
// fiber polls at the block tick so a vanished peer or a CLIENT UNBLOCK still
// reaches the remote park (through the pending's cancel flag). The owner ALWAYS
// replies after observing a cancel — never release a slot it may still write.
private void shardFireBlocking(ref Conn c, int owner, int opcode, uint db,
        const ref RVal cmd, scope const(ubyte)[] rawCmd, ref ByteBuffer o,
        bool noBlock = false) nothrow
{
    import core.atomic : atomicLoad, atomicStore;
    import core.time : msecs;

    import dreads.obj : gBlockedClients;
    import dreads.shard : acquireShardPending, releaseShardPending, shardEnqueue,
        shardWake, ShardMsg, tShard;

    // pipeline order: everything in flight replies BEFORE the block's reply,
    // and replies already staged reach the client before we park
    if (c.shardPendCount > 0)
        flushShardPending(c, o);
    flushBeforeBlock(c, o);
    auto p = acquireShardPending();
    p.user = c.user is null ? 0 : c.user.id;
    if (!noBlock)
    {
        import core.atomic : atomicOp;
        import dreads.obj : gBlockedOnWay;

        p.onWay = true;
        atomicOp!"+="(gBlockedOnWay, 1);
    }
    c.shardBc.clear();
    appendHopCmd(c.shardBc, cmd, rawCmd,
            cast(int)(cast(uint) opcode | HOP_BLOCKING | (c.resp3 ? HOP_RESP3 : 0)
                | (noBlock ? HOP_NOBLOCK : 0)),
            db, cast(void*) p);
    if (c.tracking)
        hopTrack(c.shardBc, trackTag(c), cmd, rawCmd.length);
    import core.atomic : atomicOp;

    // counted BEFORE the command leaves: signalReadyKeys skips its work while
    // the count is zero, so a push racing this block would be lost otherwise
    atomicOp!"+="(gBlockedClients, 1); // INFO clients: this router's client is parked (remotely)
    if (gThreadsPolicy)
        threadSend(partHome(cast(uint) owner), c.shardBc.data,
                cast(void*) cast(size_t) owner, tThread, TMsg.block);
    else
    {
        shardEnqueue(cast(uint) owner, c.shardBc.data, null, tShard, ShardMsg.cmd);
        shardWake(cast(uint) owner);
    }
    c.blocked = true; // eligible for CLIENT UNBLOCK while parked here
    c.remotePend = p; // lets drainClientUnblock cancel the remote park DIRECTLY
    scope (exit)
    {
        atomicOp!"-="(gBlockedClients, 1);
        c.blocked = false;
        c.unblockReq = 0;
        c.remotePend = null;
    }
    while (!p.ready)
    {
        immutable ec = p.done.emitCount;
        if (p.ready)
            break;
        try
            cast(void) p.done.waitUninterruptible(msecs(BLOCK_POLL_MS), ec);
        catch (Exception)
        {
        }
        if (p.ready)
            break;
        if (atomicLoad(p.cancel) == 0)
        {
            ubyte k = 0;
            if (c.unblockReq != 0)
                k = c.unblockReq == 2 ? 3 : 2;
            else if (peerGone(&c))
                k = 1;
            if (k != 0)
            {
                atomicStore(p.cancel, k);
                // kick the owner so a parked XREAD fiber re-checks NOW (the pop
                // family polls at its own block tick and needs no kick)
                static immutable ubyte[1] kickByte = [0];
                if (gThreadsPolicy)
                    threadSend(partHome(cast(uint) owner), kickByte[], null, 0, TMsg.kick);
                else
                {
                    shardEnqueue(cast(uint) owner, kickByte[], null, tShard, ShardMsg.blockKick);
                    shardWake(cast(uint) owner);
                }
            }
        }
    }
    o.append(p.data);
    releaseShardPending(p);
}

private __gshared shared(TaskPool)[] gShardPools; // keep the worker pools alive

// A shard worker thread's entry (shards 1..N-1; shard 0 is the main thread). Sets this
// thread's shard id, opens its OWN listener on the shared port (SO_REUSEPORT → the
// kernel spreads connections across the N listeners, so EACH thread is a router — no
// central accept, Amdahl distributed), and starts this shard's drain fiber. Returns;
// the TaskPool worker's event loop then serves its connections + drains.
private void shardThreadEntry(uint sid, ushort port) nothrow
{
    import dreads.shard : tShard, pinShardThread;
    import dreads.alloc : gAllocShard, setAllocShard;

    tShard = sid;
    setAllocShard(sid); // route this thread's allocations to its own share-nothing slot
    if (gConfig.shardPin)
        pinShardThread(sid);
    {
        // this thread's PRNG stream (TLS): distinct from every other shard's
        import dreads.rand : seedRand;
        import dreads.stream : nowMs;

        seedRand(nowMs() ^ (ulong(sid) * 0x9E37_79B9_7F4A_7C15UL));
    }
    // this thread's wake events (TLS: LocalManualEvent is same-thread-only; the
    // main thread's pair is created at boot — see runServer)
    try
    {
        gKeyActivity = createManualEvent();
        gPauseEvt = createManualEvent();
    }
    catch (Exception)
        assert(false, "shard thread event alloc failed");
    aclBootLoad(); // before the first client
    version (Windows)
        enum sopts = TCPListenOptions.reuseAddress;
    else
        enum sopts = TCPListenOptions.reuseAddress | TCPListenOptions.reusePort;
    try
    {
        if (port != 0)
            listenTCP(port, delegate(TCPConnection conn) @trusted nothrow {
                serveClient(conn);
            }, sopts);
        // THIS shard's own port: a slot-aware client reaches the owner of
        // its keys directly (see Config.shardPortBase)
        if (gConfig.shardPortBase != 0)
            listenTCP(cast(ushort)(gConfig.shardPortBase + sid),
                    delegate(TCPConnection conn) @trusted nothrow { serveClient(conn); },
                    TCPListenOptions.reuseAddress);
        if (gConfig.tlsPort != 0)
            listenTCP(gConfig.tlsPort, delegate(TCPConnection conn) @trusted nothrow {
                serveClient(conn, true);
            }, sopts);
    }
    catch (Exception)
    {
    }
    skinsListenHere(sopts, sid);
    version (DreadsDashboard)
        dashShardTimer();
    // per-shard maintenance (phase 2.5c): each shard reaps its OWN expired keys
    // and evicts from its OWN partition, on its own event loop
    try
    {
        if (gConfig.lazyfreeLazyServerDel)
        {
            import dreads.lazyfree : LazyFree;
            import dreads.obj : gLazyFree;

            gLazyFree = new LazyFree(); // THIS shard's free-thread (TLS, see obj.d)
        }
        cast(void) setTimer(200.msecs, () @trusted nothrow {
            import dreads.obj : gLazyFree;

            // reclaim THIS shard's off-loop UNLINK blocks into ITS allocator
            if (gLazyFree !is null)
                gLazyFree.drainReclaimed(100_000);
            wakeReaps();
            expireTick();
        }, true);
        cast(void) setTimer(1.seconds, () @trusted nothrow { maintEvictionTick(); autoRewriteTick(); idleTick(); }, true);
        if (gConfig.amqpPort != 0)
            cast(void) setTimer(50.msecs, () @trusted nothrow { amqpTtlTick(); }, true);
        if (gConfig.mqttPort != 0)
            cast(void) setTimer(50.msecs, () @trusted nothrow { mqttLoadTick(); }, true);
        if (gConfig.kafkaPort != 0)
            cast(void) setTimer(50.msecs, () @trusted nothrow {
                import dreads.kafkagroup : kgroupSweep;

                kgroupSweep(); // group barriers/evictions on THIS shard
            }, true);
    }
    catch (Exception)
    {
    }
    runTask(() nothrow { shardDrainLoop(); });
    runTask(() nothrow {
        import dreads.scripting : scriptCmdDrain;

        scriptCmdDrain(tShard); // redis.call on this shard's keys
    });
    version (Posix) if (gUnixAdopt.length > tShard)
        runTask(() nothrow { unixAdoptLoop(); }); // unix-socket fds dealt to this shard
    readyToListen();
}

// --- EXPERIMENT: the THREADS policy (see Config.threads) ---------------------
// The keyspace is split into T_PARTS partitions by slot, exactly as shards
// split it — but no partition has a thread of its own. ANY thread executes a
// command where the key lives, holding that partition's spinlock for the one
// command: no hop, no ring, no wait. What sharding would send to another
// thread (broadcasts, EXEC units, non-express hops) is delivered INLINE: the
// calling thread takes the partition lock and runs the drain's own handler.
private enum uint T_PARTS = 64;
import dreads.shard : ShardMsgT = ShardMsg;

private struct PartLock
{
    align(64) shared int w;
    int waiters; // blocked clients parked on this partition (under the lock)
    shared ulong epoch; // effective writes (WATCH); written under the lock
    ulong aofSeq; // the AOF collection that took this partition's last records
    ulong told; // the bytes of its keys that gDataUsed counts (under the lock)
}

private __gshared PartLock[T_PARTS] gPartLocks;

// --- AOF under the threads policy: one file, group commit --------------------
// A command appends its record to its partition's stage, under the partition's
// lock: per key, the log has the order of execution. Before a chunk's replies
// leave, its records must be with the kernel, as in every other mode: the first
// thread to get there (the leader) collects the stages of ALL threads and issues
// one write; the others find their records written, or lead the next round.
private struct AofStage
{
    align(64) Aof a;
}

private __gshared AofStage[T_PARTS] gAofStages;
private __gshared AofStage[T_PARTS] gScriptStages; // what the running script did, until it ends
private __gshared Aof gAofLog; // the file; under gAofBusy
private __gshared bool gAofGroup; // threads policy with appendonly; changes with every partition held
private align(64) shared ulong gAofDirty; // partitions with records to collect
private align(64) shared int gAofBusy; // the leader's lock
private shared ulong gAofStarted; // collections begun / written out
private shared ulong gAofDone;
private align(64) shared int gAofGate; // sections over several partitions, vs. the collection
private enum int AOF_GATE_SHUT = 1 << 30;

private bool tAofGate; // TLS: entered the gate
private ulong tAofMask; // TLS: partitions this thread saw with records not collected
private ulong tAofSeen; // TLS: newest collection whose records this thread saw

// Spin, then let go of the core, then of the CPU: the holder may be in a write()
// that waits for the disk.
private void aofBackoff(ref uint spins) nothrow @nogc @trusted
{
    import core.atomic : pause;
    import core.thread : Thread;
    import core.time : usecs;

    if (++spins < 4096)
        pause();
    else if (spins < 4096 + 256)
        Thread.yield();
    else
        Thread.sleep(50.usecs);
}

private void aofLockInt(ref shared int w) nothrow @nogc @trusted
{
    import core.atomic : cas;

    uint spins;
    while (atomicLoad!(MemoryOrder.raw)(w) != 0 || !cas(&w, 0, 1))
        aofBackoff(spins);
}

// (under p's lock) What this thread did or READ here must be written before it
// replies: a value nobody could recover after a crash is not shown to anybody.
pragma(inline, true) private void aofNote(uint p) nothrow @nogc @trusted
{
    if (gAofStages[p].a.hasPending)
        tAofMask |= 1UL << p;
    else if (gPartLocks[p].aofSeq > tAofSeen)
        tAofSeen = gPartLocks[p].aofSeq;
}

// (under gAofBusy) Everything staged in `mask`, or announced, moves to the log.
// The gate keeps out sections over several partitions, so an MSET is in one
// write or in the next, never split.
private void aofCollect(ulong mask) nothrow @nogc @trusted
{
    import core.atomic : atomicExchange, atomicOp, pause;
    import core.bitop : bsf;

    immutable n = atomicLoad!(MemoryOrder.raw)(gAofStarted) + 1;
    atomicStore(gAofStarted, n); // before the exchange, see aofCommit
    aofShutGate();
    for (auto m = atomicExchange(&gAofDirty, 0UL) | mask; m != 0; m &= m - 1)
    {
        immutable p = cast(uint) bsf(m);
        // (a script lets its partitions go with the gate open only, and does not touch
        // their stages before: what it holds is as good as ours)
        immutable ours = partLockUnlessScript(p);
        if (gAofStages[p].a.hasPending)
        {
            gAofLog.take(gAofStages[p].a);
            gPartLocks[p].aofSeq = n;
        }
        if (ours)
            partUnlock(p);
    }
    cast(void) atomicOp!"-="(gAofGate, AOF_GATE_SHUT);
}

private void aofShutGate() nothrow @nogc @trusted
{
    import core.atomic : atomicOp, pause;

    cast(void) atomicOp!"+="(gAofGate, AOF_GATE_SHUT);
    while (atomicLoad!(MemoryOrder.acq)(gAofGate) != AOF_GATE_SHUT)
        pause();
}

private void aofGateEnter() nothrow @nogc @trusted
{
    import core.atomic : atomicOp, pause;

    while (atomicOp!"+="(gAofGate, 1) >= AOF_GATE_SHUT)
    {
        cast(void) atomicOp!"-="(gAofGate, 1);
        while (atomicLoad!(MemoryOrder.raw)(gAofGate) >= AOF_GATE_SHUT)
            pause();
    }
}

private void aofGateLeave() nothrow @nogc @trusted
{
    import core.atomic : atomicOp;

    if (tAofMask) // announced inside: the next collection takes all the parts
        cast(void) atomicOp!"|="(gAofDirty, tAofMask);
    cast(void) atomicOp!"-="(gAofGate, 1);
}

// Returns once everything this thread noted is with the kernel. No partition may
// be held. Never yields the fiber.
pragma(inline, false) private void aofCommit() nothrow @nogc @trusted
{
    import core.atomic : atomicOp, cas;

    assert(!tInPart && tOuter == 0, "an AOF commit waits: no partition may be held");
    ulong need = tAofSeen;
    if (tAofMask)
    {
        // announce first, look second: a collection numbered higher than what is
        // seen here has not taken the announcements yet
        cast(void) atomicOp!"|="(gAofDirty, tAofMask);
        tAofMask = 0;
        need = atomicLoad(gAofStarted) + 1;
    }
    uint spins;
    while (atomicLoad!(MemoryOrder.acq)(gAofDone) < need)
    {
        if (atomicLoad!(MemoryOrder.raw)(gAofBusy) == 0 && cas(&gAofBusy, 0, 1))
        {
            if (atomicLoad!(MemoryOrder.acq)(gAofDone) < need)
            {
                aofCollect(0);
                gAofLog.flush();
                atomicStore!(MemoryOrder.rel)(gAofDone, atomicLoad!(MemoryOrder.raw)(gAofStarted));
            }
            atomicStore!(MemoryOrder.rel)(gAofBusy, 0);
        }
        else
            aofBackoff(spins);
    }
}

pragma(inline, true) private void aofBeforeReply() nothrow @nogc @trusted
{
    if (gAofGroup && (tAofMask != 0 || tAofSeen > atomicLoad!(MemoryOrder.acq)(gAofDone)))
        aofCommit();
}

// What this thread did is in the next collection, whoever makes it. For a skin, whose clients are
// not answered each time: a message that moves (to the dead letters...) would else be missed where it
// went, and gone from where it was, if the server is killed between.
pragma(inline, true) private void aofAnnounce() nothrow @nogc @trusted
{
    import core.atomic : atomicOp;

    if (gAofGroup && (tAofMask & ~atomicLoad!(MemoryOrder.raw)(gAofDirty)) != 0)
        cast(void) atomicOp!"|="(gAofDirty, tAofMask);
}

// The 1s tick: records nobody replied for (an expired key's DEL) get written.
private void aofWriteAll() nothrow @nogc @trusted
{
    if (!gAofGroup)
        return;
    tAofMask = ulong.max;
    aofCommit();
}

// Everything staged by anybody, written and on disk (SAVE, exit).
private void aofSyncAll() nothrow @nogc @trusted
{
    if (!gAofGroup)
        return;
    aofWriteAll();
    gAofLog.syncAside(true);
}

// Run `fn` with every partition held and every staged record in the log ahead of
// what `fn` logs there.
private void aofExclusive(scope void delegate() nothrow fn) nothrow @trusted
{
    import core.atomic : atomicOp;

    assert(!tInPart && (tOuter == 0 || tScriptIn));
    if (tScriptIn) // (whoever has the log does not wait for a script)
    {
        foreach (uint p; 0 .. T_PARTS)
            partTake(p);
        aofLockInt(gAofBusy);
        aofShutGate();
    }
    else
        for (;;)
        {
            partsWaitScript(ulong.max);
            aofLockInt(gAofBusy);
            aofShutGate();
            uint got;
            while (got < T_PARTS && partLockUnlessScript(got))
                got++;
            if (got == T_PARTS)
                break;
            while (got > 0) // the script needs the gate to end
                partUnlock(--got);
            cast(void) atomicOp!"-="(gAofGate, AOF_GATE_SHUT);
            atomicStore!(MemoryOrder.rel)(gAofBusy, 0);
        }
    immutable n = atomicLoad!(MemoryOrder.raw)(gAofStarted) + 1;
    atomicStore(gAofStarted, n);
    foreach (uint p; 0 .. T_PARTS)
        if (gAofStages[p].a.hasPending)
        {
            gAofLog.take(gAofStages[p].a);
            gPartLocks[p].aofSeq = n;
        }
    if (tScriptIn)
        foreach (ref st; gScriptStages)
            if (st.a.hasPending)
                gAofLog.take(st.a);
    tOuter = ulong.max; // (partBegin finds its partition held)
    fn();
    if (!tScriptIn)
    {
        tOuter = 0;
        foreach (uint p; 0 .. T_PARTS)
            partUnlock(p);
    }
    cast(void) atomicOp!"-="(gAofGate, AOF_GATE_SHUT);
    gAofLog.flush();
    atomicStore!(MemoryOrder.rel)(gAofDone, n);
    atomicStore!(MemoryOrder.rel)(gAofBusy, 0);
    if (tScriptIn)
        return;
    trackAfterPart();
    if (tKickMask != 0 || tPubStage.length != 0)
        partDeferred();
}

// FLUSHALL / FLUSHDB, or a definition of the search, with a log: ONE record, in a place where everything staged
// before it is ahead and everything after it behind, whatever the partition.
private void partFlush(ref Conn c, const ref RVal cmd, int op, scope const(ubyte)[] raw,
        ref ByteBuffer o, ref Arena arena) nothrow @trusted
{
    import dreads.aclcat : cmdIx;
    import dreads.notify : gNotifyDb;
    import dreads.shard : partKeyspace;

    static ByteBuffer one; // TLS: nothing yields in here
    immutable db = cast(uint) c.dbp.db;
    tTrackWriter = c.id;
    aofExclusive(() nothrow {
        foreach (uint p; 0 .. T_PARTS)
        {
            partBegin(p);
            one.clear();
            cast(void) dispatch(cmd, *partKeyspace(p, db), one, arena, 0, op);
            immutable bad = one.length == 0 || one.data[0] == '-';
            if (!bad)
            {
                if (op == cmdIx!"flushall" || op == cmdIx!"flushdb" || op == cmdIx!"ft.dropindex" || op == cmdIx!"ft.drop")
                {
                    noteWriteAll();
                    wakeKeyActivity();
                }
                if (p == 0)
                {
                    gNotifyDb = cast(int) db;
                    gAofLog.append(raw);
                }
            }
            partEnd(p);
            if (bad)
                break; // refused by the first partition: a wrong argument
        }
    });
    propagationOverride.clear();
    o.append(one.data);
    statCall(op, one.length && one.data[0] == '-');
}

private uint tThread; // TLS: this thread's id (tShard names a PARTITION while one is held)
private bool tInPart; // TLS: a partition is being executed on right now
private ulong tOuter; // TLS: partitions locked around several executions (multi-key, EXEC)
private ulong tPartEpoch0; // TLS: gWriteEpoch when the current partition was entered
private ulong tKickMask; // TLS: partitions whose home thread must re-check its waiters
private ByteBuffer tPubStage; // TLS: publishes made while a partition was held

// A partition's HOME thread: every client blocked on its keys parks there, so
// the per-thread waiter queues keep their FIFO order.
private uint partHome(uint p) @nogc nothrow @trusted
{
    return p % gConfig.threads;
}

@hotText
private void partLock(uint p) @trusted nothrow @nogc
{
    import core.atomic : cas, atomicLoad, MemoryOrder, pause;
    import core.thread : Thread;

    auto w = &gPartLocks[p].w;
    for (uint spins = 0;; ++spins)
    {
        immutable v = atomicLoad!(MemoryOrder.raw)(*w);
        if (v == 0 && cas(w, 0, 1))
            return partMine(p);
        if (v == PART_SCRIPT)
            partHelpScript();
        if ((spins & 0xFFF) == 0xFFF)
        {
            if (v == PART_SCRIPT)
                atomicStore!(MemoryOrder.raw)(gPartSpun, true);
            Thread.yield(); // more threads than cores: let the holder run
        }
        else
            pause();
    }
}

// --- scripts under the threads policy ---------------------------------------
// The Lua thread has each call of a script served by the thread of the client that sent it
// (see dreads.scripting), which takes the partition of the call's key and keeps it until the
// script ends: nobody sees half of what a script does. One script runs at a time.
//
// The order in which a script takes partitions is its own, so whoever holds others lets them
// go before waiting for one of a script (partOuterLock, aofExclusive), and the collection of
// the log does not wait for it at all. Who waits without the event loop serves the script
// meanwhile (partHelpScript); a client's fiber sleeps (partsWaitScript), or SCRIPT KILL
// would never be read.
private enum int PART_SCRIPT = 2; // PartLock.w: a script has it, for as long as it runs

private align(64) shared ulong gScriptHolds; // the partitions it has
private ulong tScriptParts; // TLS: ditto, on the script's thread, between two of its calls
private bool tScriptIn; // TLS: a call of it is being served

// Between two scripts the partitions are free for an instant only, and with an endless queue of scripts a client
// that looks now and then may miss it for seconds. So who has waited for a while says so, is woken when a script
// ends, and the next script lets it go first (partsTurn).
private align(64) shared int gPartWaiters; // the fibers that are waiting so
private shared uint gPartWaited; // how many have got through since the start
private shared bool gPartSpun; // somebody without its event loop is waiting, too
private __gshared shared(ManualEvent) gPartsFree;

private void partsTurn() nothrow
{
    import core.atomic : atomicExchange;
    import core.time : MonoTime, msecs, usecs;
    import vibe.core.core : sleep;

    immutable n = atomicLoad(gPartWaiters);
    immutable spun = atomicLoad!(MemoryOrder.raw)(gPartSpun) && atomicExchange(&gPartSpun, false);
    if ((n <= 0 && !spun) || tOuter != 0 || tInPart)
        return;
    immutable had = atomicLoad(gPartWaited);
    immutable until = MonoTime.currTime + 5.msecs; // (one that does not come is not waited for)
    do
    {
        try
            sleep(50.usecs);
        catch (Exception)
        {
        }
        if (atomicLoad(gPartWaiters) <= 0 || cast(int)(atomicLoad(gPartWaited) - had) >= n)
            return;
    }
    while (MonoTime.currTime < until);
}

/// Sleep until a script ends, as one of gPartWaiters.
private void partsSleep() nothrow
{
    immutable ec = gPartsFree.emitCount;
    if (atomicLoad(gScriptHolds) == 0)
        return;
    cast(void) gPartsFree.waitUninterruptible(5.msecs, ec);
}

/// False: a script has it.
private bool partLockUnlessScript(uint p) @trusted nothrow @nogc
{
    import core.atomic : cas, pause;
    import core.thread : Thread;

    auto w = &gPartLocks[p].w;
    for (uint spins = 0;; ++spins)
    {
        immutable v = atomicLoad!(MemoryOrder.raw)(*w);
        if (v == PART_SCRIPT)
            return false;
        if (v == 0 && cas(w, 0, 1))
        {
            partMine(p);
            return true;
        }
        if ((spins & 0xFFF) == 0xFFF)
            Thread.yield();
        else
            pause();
    }
}

/// For the script being served: its own from now on.
private void partTake(uint p) @trusted nothrow @nogc
{
    import core.atomic : cas, pause;
    import core.thread : Thread;

    if (tOuter & (1UL << p))
        return;
    auto w = &gPartLocks[p].w;
    for (uint spins = 0; atomicLoad!(MemoryOrder.raw)(*w) != 0 || !cas(w, 0, PART_SCRIPT); ++spins)
        if ((spins & 0xFFF) == 0xFFF)
            Thread.yield();
        else
            pause();
    partMine(p);
    tOuter |= 1UL << p;
    atomicStore!(MemoryOrder.raw)(gScriptHolds, tOuter);
}

private void partSleep() nothrow
{
    import core.time : usecs;
    import vibe.core.core : sleep;

    try
        sleep(200.usecs);
    catch (Exception)
    {
    }
}

/// This thread needs a partition that a script has, and cannot go back to its event loop.
/// The script may need this thread.
/// (With raft the script may need the event loop of the main thread, to have its writes in the log: there the
/// fiber sleeps instead, and the others run.)
pragma(inline, false) private void partHelpScript() @trusted nothrow @nogc
{
    import dreads.alloc : gDataSlot;
    import dreads.commands : propagationOverride;
    import dreads.det : gClock;
    import dreads.notify : gNotifyDb;
    import dreads.scripting : scriptServeWaiting;
    import dreads.shard : tShard;

    assert(tOuter == 0 && !tScriptIn, "a partition is held: the script may be waiting for it");
    immutable shard = tShard, slot = gDataSlot, proto = gRespProto, ndb = gNotifyDb, nothing = gWriteNoOp;
    immutable inPart = tInPart, hold = tTrackHold, clock = gClock;
    auto aof = tAof;
    auto conn = gCmdConn, sending = tSending;
    tSending = null;
    tShard = tThread;
    immutable sleeps = gReplicator !is null && tThread == 0;
    immutable imported = gImportSourceActive;
    bool served = true;
    if (sleeps)
    {
        alias Sleep = void function() nothrow @nogc;
        (cast(Sleep)&partSleep)();
    }
    else
    {
        alias Serve = bool function(uint) nothrow @nogc;
        served = (cast(Serve)&scriptServeWaiting)(tThread);
    }
    tShard = shard;
    tSending = sending;
    gImportSourceActive = imported;
    if (!served)
        return;
    gDataSlot = slot;
    gRespProto = proto;
    gNotifyDb = ndb;
    gWriteNoOp = nothing;
    tInPart = inPart;
    tTrackHold = hold;
    gClock = clock;
    tAof = aof;
    gCmdConn = conn;
    propagationOverride.clear();
}

/// A client's fiber, with nothing held, is about to need the partitions of `mask`: wait until no
/// script has them. True: it waited, other fibers may have run.
pragma(inline, true) private bool partsWaitScript(ulong mask) nothrow
{
    if (expect((atomicLoad!(MemoryOrder.raw)(gScriptHolds) & mask) == 0, true) || tScriptIn)
        return false;
    return partsWaitSlow(mask);
}

pragma(inline, false) private bool partsWaitSlow(ulong mask) nothrow
{
    import core.atomic : atomicOp, pause;
    import core.time : MonoTime, msecs, usecs;
    import vibe.core.core : sleep;

    assert(tOuter == 0 && !tInPart);
    bool slept, waits; // `waits`: it is one of gPartWaiters
    scope (exit)
        if (waits)
        {
            cast(void) atomicOp!"+="(gPartWaited, 1);
            cast(void) atomicOp!"-="(gPartWaiters, 1);
        }
    while (gReplicator !is null && tThread == 0) // (which serves the script, but not from here)
    {
        if (waits)
            partsSleep();
        else
        {
            try
                sleep(200.usecs);
            catch (Exception)
            {
            }
            waits = slept;
            slept = true;
            if (waits)
                cast(void) atomicOp!"+="(gPartWaiters, 1);
        }
        if ((atomicLoad!(MemoryOrder.raw)(gScriptHolds) & mask) == 0)
        {
            refreshDetClock();
            return true;
        }
    }
    for (;;)
    {
        // most scripts end sooner than a fiber could sleep
        immutable until = MonoTime.currTime + 100.usecs;
        do
            foreach (_; 0 .. 32)
            {
                if ((atomicLoad!(MemoryOrder.raw)(gScriptHolds) & mask) == 0)
                {
                    if (slept)
                        refreshDetClock();
                    return slept;
                }
                partHelpScript();
                pause();
            }
        while (MonoTime.currTime < until);
        if (waits)
            partsSleep();
        else if (slept)
        {
            waits = true;
            cast(void) atomicOp!"+="(gPartWaiters, 1);
            partsSleep();
        }
        else
            try
                sleep(1.msecs);
            catch (Exception)
            {
            }
        slept = true;
    }
}

/// One call of a script (see gScriptInParts).
private int scriptCallInParts(const ref RVal cmd, bool isWrite, ushort db, ulong clock, ulong userId, int resp,
        ref Arena arena, ref ByteBuffer reply, ref ByteBuffer eff) nothrow @trusted
{
    import dreads.notify : gNotifyDb;
    import dreads.scripting : executeScriptCommand, SCRIPT_ASK_ALL, scriptCallerTrack, scriptCallWrote, scriptRunsAhead, tScriptInPart;
    import dreads.shard : partKeyspace;

    immutable op = opcodeOf(cmd);
    immutable owner = op < 0 ? -1 : shardOwnerOf(cmd, op, gCmdCats[op].name);
    immutable track = scriptCallerTrack();
    if (gReplicator !is null && (isWrite || raftLogsByIdx(op)))
    {
        if (owner == SHARD_CROSSSLOT && !keyStep(op))
        {
            repError(reply, "CROSSSLOT Keys in request don't hash to the same slot");
            return 0;
        }
        if (!scriptRunsAhead()) // it waits for the log, which needs what the script has (see raftBorrow)
            return executeScriptCommand(*partKeyspace(tThread, db), cmd, cmd.arr, isWrite, clock, userId, resp,
                    arena, reply, eff);
    }
    tOuter = tScriptParts;
    tScriptIn = true;
    tTrackWriter = track & TRACK_ID;
    scope (exit)
    {
        tScriptParts = tOuter;
        tOuter = 0;
        tScriptIn = false;
    }
    gNotifyDb = db;
    if (owner < 0) // (gScriptEveryShard sees to those of many partitions)
    {
        immutable many = executeScriptCommand(*partKeyspace(tThread, db), cmd, cmd.arr, isWrite, clock, userId, resp,
                arena, reply, eff);
        if ((track & TRACK_READS) && !isWrite && many != SCRIPT_ASK_ALL && reply.length && reply.data[0] != '-')
            trackScriptRead(track & ~TRACK_READS, cmd.arr); // the script holds them till its end
        return many;
    }
    partBegin(cast(uint) owner);
    tScriptInPart = true;
    auto ks = partKeyspace(cast(uint) owner, db);
    immutable epoch0 = gWriteEpoch;
    immutable st = executeScriptCommand(*ks, cmd, cmd.arr, isWrite, clock, userId, resp, arena, reply, eff);
    if (scriptCallWrote())
    {
        noteWrite(cmd);
        signalWritten(db, *ks, cmd);
    }
    else if (gWriteEpoch != epoch0) // (ahead of the log: noted already)
        signalWritten(db, *ks, cmd);
    else if ((track & TRACK_READS) && !isWrite && reply.length && reply.data[0] != '-')
        trackScriptRead(track & ~TRACK_READS, cmd.arr);
    tScriptInPart = false;
    partEnd(cast(uint) owner);
    return st;
}

/// The script ended.
private void scriptPartsDone() nothrow @trusted
{
    import core.bitop : bsf;

    if (tScriptParts == 0)
        return;
    tOuter = tScriptParts;
    tScriptIn = true;
    if (gNotifyGate)
        flushPendingNotify();
    if (gAofGroup)
    {
        aofGateEnter();
        for (auto m = tOuter; m != 0; m &= m - 1)
        {
            immutable p = cast(uint) bsf(m);
            if (gScriptStages[p].a.hasPending)
                gAofStages[p].a.take(gScriptStages[p].a);
            aofNote(p);
        }
    }
    auto m = tOuter;
    tScriptIn = false;
    tOuter = tScriptParts = 0;
    atomicStore!(MemoryOrder.raw)(gScriptHolds, 0UL);
    for (; m != 0; m &= m - 1)
        partUnlock(cast(uint) bsf(m));
    if (gAofGroup)
        aofGateLeave();
    if (atomicLoad(gPartWaiters) > 0)
        gPartsFree.emit();
}

/// Scripts under the threads policy: what dreads.scripting asks of the server.
private void installScriptPartHooks() nothrow
{
    import dreads.aclcat : cmdIx;
    import dreads.scripting;

    // how the threads' answers to `cmd` are put together; none: this thread's own is the answer
    static BroadcastKind asked(int op, const ref RVal cmd) nothrow
    {
        auto args = cmd.arr[1 .. $];
        if (op == cmdIx!"info")
            return BroadcastKind.infoMerge;
        if ((op == cmdIx!"publish" || op == cmdIx!"spublish") && args.length == 2)
            return BroadcastKind.sumInt;
        if (op == cmdIx!"config" && args.length == 1 && eqICDebug(args[0].str, "RESETSTAT"))
            return BroadcastKind.gateOk;
        if (op == cmdIx!"pubsub")
            return pubsubKind(args);
        return BroadcastKind.none;
    }

    {
        import dreads.hold : gPartsTurn;

        gPartsFree = createSharedManualEvent();
        gPartsTurn = &partsTurn;
    }
    gScriptInParts = &scriptCallInParts;
    if (gConfig.raftNodeId != 0)
        gScriptShardPropose = (scope const(ubyte)[] raw, ushort db, ref ByteBuffer reply) nothrow {
            raftWriteViaHop(raw, db, reply, true);
        };
    gScriptPartsDone = &scriptPartsDone;
    gScriptPartsAfter = () nothrow {
        trackAfterPart();
        if (tKickMask != 0 || tPubStage.length != 0)
            partDeferred();
    };
    gScriptAskAll = (int op, const ref RVal cmd) nothrow {
        import dreads.pubsub : gPubMessages, gSubTotal;

        if (asked(op, cmd) == BroadcastKind.none)
            return false;
        if (op == cmdIx!"publish" || op == cmdIx!"spublish")
        {
            if (atomicLoad!(MemoryOrder.raw)(gSubTotal) == 0)
                return false;
            gPubMessages++;
        }
        return true;
    };
    gScriptShare = (const ref RVal cmd, ushort db, ref ByteBuffer reply, ref Arena arena) nothrow {
        cast(void) threadServe(cmd, opcodeOf(cmd), db, tThread, null, reply, arena);
    };
    gScriptJoin = (const ref RVal cmd, scope ByteBuffer[] shares, ref ByteBuffer reply) nothrow {
        import dreads.shard : acquireShardPending, releaseShardPending, ShardPending;

        ShardPending*[64] pend;
        foreach (i, ref b; shares)
        {
            pend[i] = acquireShardPending();
            pend[i].fill(b.data);
        }
        mergeBroadcast(asked(opcodeOf(cmd), cmd), pend[0 .. shares.length], reply);
        foreach (p; pend[0 .. shares.length])
            releaseShardPending(p);
    };
    gScriptEveryShard = (const ref RVal cmd, scope const(ubyte)[] raw, ushort db,
            int respLevel, ref ByteBuffer reply, ref Arena arena) nothrow {
        import dreads.shard : partKeyspace;

        immutable op = opcodeOf(cmd);
        if (op < 0)
            return false;
        immutable many = shardOwnerOf(cmd, op, gCmdCats[op].name) == SHARD_CROSSSLOT;
        if (!many && broadcastKindOf(op) == BroadcastKind.none && op != cmdIx!"scan"
                && op != cmdIx!"publish" && op != cmdIx!"spublish")
            return false;
        Conn cx; // synthetic: carries the database and the RESP level
        cx.authed = true;
        cx.scriptCaller = true;
        cx.dbp = partKeyspace(tThread, db);
        cx.resp3 = respLevel >= 3;
        // the arguments must live in `raw`, see scatter
        RVal rc;
        size_t pos = 0;
        if (parseCommand(raw, pos, arena, rc) != ParseStatus.ok)
            return false;
        cast(void) executeCommand(cx, rc, raw, reply, arena, op, gCmdCats[op].name);
        gRespProto = respLevel;
        return true;
    };
}

@hotText
private bool partTryLock(uint p) @trusted nothrow @nogc
{
    import core.atomic : cas, atomicLoad, MemoryOrder;

    auto w = &gPartLocks[p].w;
    immutable got = atomicLoad!(MemoryOrder.raw)(*w) == 0 && cas(w, 0, 1);
    version (PartWatch)
        if (got)
            partMine(p);
    return got;
}

/// The tests' watch over who holds what (see dreads.partwatch); nothing otherwise.
pragma(inline, true) private void partMine(uint p) @nogc nothrow
{
    version (PartWatch)
    {
        import dreads.partwatch : tHeld;

        tHeld |= 1UL << p;
    }
}

@hotText
private void partUnlock(uint p) @trusted nothrow @nogc
{
    import core.atomic : atomicStore, MemoryOrder;

    version (PartWatch)
    {
        import dreads.partwatch : partGone;

        partGone(p);
    }
    atomicStore!(MemoryOrder.rel)(gPartLocks[p].w, 0);
}

// Become partition `p`: take its lock (unless an outer section holds it) and
// point the thread's keyspace and data allocator at it. RULE: a fiber must not
// yield between partBegin and partEnd — another fiber of this thread could spin
// on the same lock forever. The blocking waits step out with partPark.
private void partBegin(uint p) @trusted nothrow @nogc
{
    import dreads.shard : tShard;
    import dreads.alloc : gDataSlot;

    if (!(tOuter & (1UL << p)))
    {
        if (expect(tScriptIn, false))
            partTake(p);
        else
            partLock(p);
    }
    tShard = p;
    gDataSlot = p;
    tInPart = true;
    tPartEpoch0 = gWriteEpoch;
    if (gAofGroup)
        tAof = expect(tScriptIn, false) ? &gScriptStages[p].a : &gAofStages[p].a;
}

// Set by the first WATCH and never cleared. Dirtying the epoch costs every
// write ~2.4% (measured, T8 SET: the lock's line is contended), so a server
// where nobody ever WATCHed does not pay it. No write can slip through: WATCH
// raises the flag and THEN samples each epoch under the partition's lock, so a
// writer that missed the flag had finished before the sample.
private align(64) shared bool gWatchUsed;

// (under p's lock: a plain read-modify-write, atomic only for the readers)
pragma(inline, true) private void partBumpEpoch(uint p) @trusted nothrow @nogc
{
    import core.atomic : atomicLoad, atomicStore, MemoryOrder;

    if (!atomicLoad!(MemoryOrder.raw)(gWatchUsed))
        return;
    auto e = &gPartLocks[p].epoch;
    atomicStore!(MemoryOrder.raw)(*e, atomicLoad!(MemoryOrder.raw)(*e) + 1);
}

private void partEnd(uint p) @trusted nothrow
{
    partClose(p);
    if (tOuter == 0)
        trackAfterPart();
    if ((tKickMask != 0 || tPubStage.length != 0) && tOuter == 0)
        partDeferred();
}

/// partEnd for who holds an answer in a buffer that this thread's other fibers use as well:
/// what is sent now may wait, and then they run.
private void partEndKeep(uint p, ref ByteBuffer answer) @trusted nothrow
{
    partClose(p);
    aofAnnounce();
    if (tOuter != 0 || !(tTrackPend || tKickMask != 0 || tPubStage.length != 0))
        return;
    ByteBuffer own;
    own.append(answer.data);
    trackAfterPart();
    if (tKickMask != 0 || tPubStage.length != 0)
        partDeferred();
    answer.clear();
    answer.append(own.data);
}

pragma(inline, true) private void partClose(uint p) @trusted nothrow
{
    import dreads.notify : gFtActive;
    import dreads.shard : tShard;

    if (expect(gFtActive, false))
        flushPendingNotify(); // the indexes of this partition, while it is held
    if (gWriteEpoch != tPartEpoch0) // this section wrote
    {
        partBumpEpoch(p);
        // the command's own tail woke THIS thread's waiters; the partition's
        // waiters live on its home thread
        if (gPartLocks[p].waiters != 0 && partHome(p) != tThread)
            tKickMask |= 1UL << p;
    }
    if (gAofGroup)
    {
        if (!tScriptIn) // (else when it ends)
            aofNote(p);
        tAof = &gAofFallback;
    }
    if (expect(gConfig.maxmemory != 0, false))
        partTell(p);
    tShard = tThread;
    tInPart = false;
    if (!(tOuter & (1UL << p)))
        partUnlock(p);
}

// Lock several partitions, lowest first (the one order everybody uses).
private void partOuterLock(ulong mask) @trusted nothrow @nogc
{
    import core.bitop : bsf;

    if (expect(tScriptIn, false)) // it keeps them until it ends
    {
        for (auto m = mask; m != 0; m &= m - 1)
            partTake(cast(uint) bsf(m));
        return;
    }
    for (;;)
    {
        tAofGate = gAofGroup;
        if (tAofGate)
            aofGateEnter();
        auto m = mask;
        while (m != 0 && partLockUnlessScript(cast(uint) bsf(m)))
            m &= m - 1;
        if (m == 0)
        {
            if (expect(tAofGate || !gAofGroup, true))
                break;
            for (auto got = mask; got != 0; got &= got - 1) // the log was turned on meanwhile
                partUnlock(cast(uint) bsf(got));
            continue;
        }
        // a script has that one, and may want those that are held here
        for (auto got = mask & ((1UL << bsf(m)) - 1); got != 0; got &= got - 1)
            partUnlock(cast(uint) bsf(got));
        if (tAofGate)
            aofGateLeave();
        while (atomicLoad!(MemoryOrder.raw)(gPartLocks[bsf(m)].w) == PART_SCRIPT)
            partHelpScript();
    }
    tOuter = mask;
}

private void partOuterUnlock() @trusted nothrow
{
    import core.bitop : bsf;

    if (expect(tScriptIn, false))
        return;
    auto m = tOuter;
    tOuter = 0;
    for (; m != 0; m &= m - 1)
        partUnlock(cast(uint) bsf(m));
    if (tAofGate)
        aofGateLeave();
    trackAfterPart();
    if (tKickMask != 0 || tPubStage.length != 0)
        partDeferred();
}

// A blocking serve is about to park its fiber: step out of the partition.
// Returns what partUnpark needs to step back in (-1: nothing was held).
private int partPark() @trusted nothrow
{
    import dreads.shard : tShard;

    if (!gThreadsPolicy || !tInPart)
        return -1;
    immutable p = tShard;
    partEnd(p);
    aofBeforeReply(); // the replies ahead of the blocking command go out now
    return cast(int) p;
}

private void partUnpark(int p) @trusted nothrow
{
    if (p >= 0)
    {
        cast(void) partsWaitScript(1UL << p);
        partBegin(cast(uint) p);
    }
}

// --- thread-to-thread messages: one SPSC ring per pair of threads -----------
// Only what MUST run on another thread travels here: a blocking serve (to the
// partition's home), its reply, a wake, a publish, a per-thread command.
private enum TMsg : uint
{
    reply, // tag = the pending; payload = the reply
    cmd, // a command every thread answers for itself (PUBLISH, INFO...); meta = requester
    block, // a blocking command for this home thread; meta = requester, tag = partition
    kick, // a parked client was cancelled: every waiter re-checks
    ready, // payload[0] = a partition written to while clients wait on it
    pub, // [u32 chanLen][chan][msg] for this thread's subscribers
    aclRun, // as in ShardMsg
    track, // ditto (see trackReceive)
    aclSet,
    aclLog,
    amqpCtl, // ditto
    amqpDry, // a queue has something again (amqpdry.d)
    mqttPub, // as in ShardMsg, these four
    mqttConnect,
    mqttResume,
    kafkaGroup,
    raftPropose, // as in ShardMsg, for the main thread, these four
    raftServer,
    raftWatch, // (it says how far the log is applied)
    raftAdmin
}

private __gshared ShardInboundT[] gThreadIn;
import dreads.shard : ShardInboundT = ShardInbound;

private void threadSend(uint dst, scope const(ubyte)[] payload, void* tag, ulong meta, TMsg k) nothrow
{
    assert(!tInPart && tOuter == 0, "threadSend may yield: no partition may be held");
    // the fiber that empties this thread's lanes: were it to wait for room in another's, that one
    // could be waiting for room in ours
    if (expect(tInDrain, false))
        return sendNoWait(dst, payload, k, tag, meta);
    while (expect(tLaterRuns, false)) // what was kept goes first
        try
            yield();
        catch (Exception)
        {
        }
    threadPush(dst, payload, tag, meta, k);
}

/// Waits for room.
private void threadPush(uint dst, scope const(ubyte)[] payload, void* tag, ulong meta, TMsg k) nothrow
{
    auto inb = gThreadIn[dst];
    while (!inb.lanes[tThread].push(payload, tag, meta, k))
    {
        inb.wake(); // full: let the consumer drain
        try
            yield();
        catch (Exception)
        {
        }
    }
    inb.wake();
}

// Ship what was held back while partitions were locked (see partEnd).
pragma(inline, false) private void partDeferred() nothrow
{
    import core.bitop : bsf;

    auto m = tKickMask;
    tKickMask = 0;
    for (; m != 0; m &= m - 1)
    {
        immutable ubyte[1] pb = [cast(ubyte) bsf(m)];
        threadSend(partHome(pb[0]), pb[], null, 0, TMsg.ready);
    }
    if (tPubStage.length == 0)
        return;
    // own the staged publishes first: a send may yield to a fiber that stages more
    ByteBuffer mine;
    scope (exit)
        mine.release();
    mine.append(tPubStage.data);
    tPubStage.clear();
    auto d = mine.data;
    while (d.length >= 4)
    {
        immutable n = *cast(const(uint)*) d.ptr;
        foreach (uint t; 0 .. gConfig.threads)
            if (t != tThread)
                threadSend(t, d[4 .. 4 + n], null, 0, TMsg.pub);
        d = d[4 + n .. $];
    }
}

// shardPubFanout's transport: to every OTHER thread's subscribers, after the
// partition (if one is held) is let go.
private void threadPubFanout(scope const(char)[] chan, scope const(char)[] msg) nothrow @trusted
{
    immutable uint n = cast(uint)(4 + chan.length + msg.length);
    immutable uint cl = cast(uint) chan.length;
    tPubStage.append((cast(const(ubyte)*)&n)[0 .. 4]);
    tPubStage.append((cast(const(ubyte)*)&cl)[0 .. 4]);
    tPubStage.append(chan);
    tPubStage.append(msg);
    if (!tInPart && tOuter == 0)
        partDeferred();
}

private void threadMsgLoop() nothrow
{
    import dreads.det : refreshWall;
    import dreads.shard : gHalt, LANE_TURN, stopHere;

    tDrainer = Task.getThis();
    for (;;)
    {
        gThreadIn[tThread].waitData();
        // (between two turns of a fiber no thread holds a partition, nor the log)
        if (atomicLoad(gHalt) && tThread != 0)
            stopHere(gThreadIn[tThread]);
        refreshWall();
        foreach (ref lane; gThreadIn[tThread].lanes)
        {
            const(ubyte)[] p;
            void* tag;
            ulong meta;
            uint kind;
            for (uint k; k < LANE_TURN && lane.front(p, tag, meta, kind); k++)
            {
                tInDrain = true;
                threadMsg(p, tag, meta, cast(TMsg) kind);
                tInDrain = false;
                lane.pop();
            }
        }
        {
            import dreads.mqtt : mqttFlushDirty;

            mqttFlushDirty(); // what was delivered in this pass goes out
        }
    }
}

private void threadMsg(scope const(ubyte)[] p, void* tag, ulong meta, TMsg k) nothrow @trusted
{
    import dreads.shard : ShardPending, partKeyspace;

    static ByteBuffer reply; // TLS: only this thread's message fiber runs here
    static Arena arena;

    final switch (k)
    {
    case TMsg.reply:
        {
            auto pend = cast(ShardPending*) tag;
            pend.fill(p);
            pend.ready = true;
            pend.done.emit();
            return;
        }
    case TMsg.kick:
        wakeStreams();
        wakeAllBlockWaiters();
        try
            yield(); // the woken fibers finish before any later message
        catch (Exception)
        {
        }
        return;
    case TMsg.ready:
        {
            static void ready(uint part) nothrow
            {
                partBegin(part);
                wakeKeyActivity();
                foreach (uint db; 0 .. NUM_DBS)
                    signalReadyKeys(cast(int) db, *partKeyspace(part, db));
                partEnd(part);
            }

            immutable uint part = p[0];
            if (atomicLoad!(MemoryOrder.raw)(gScriptHolds) & (1UL << part)) // not here: this fiber serves them all
                try
                {
                    cast(void) runTask((uint q) nothrow { cast(void) partsWaitScript(1UL << q); ready(q); }, part);
                    return;
                }
                catch (Exception)
                {
                }
            ready(part);
            return;
        }
    case TMsg.pub:
        {
            immutable uint cl = *cast(const(uint)*) p.ptr;
            cast(void) gPubSub.publish(cast(const(char)[]) p[4 .. 4 + cl],
                    cast(const(char)[]) p[4 + cl .. $]);
            return;
        }
    case TMsg.track:
        {
            bool yes;
            if (trackReceive(p, cast(uint) meta, yes) && tag !is null)
            {
                immutable ubyte[1] r = [yes];
                threadSend(cast(uint) meta, r[], tag, 0, TMsg.reply);
            }
            return;
        }
    case TMsg.aclRun:
        return aclMsg(ShardMsg.aclRun, p, tag, meta);
    case TMsg.aclSet:
        return aclMsg(ShardMsg.aclSet, p, tag, meta);
    case TMsg.aclLog:
        return aclMsg(ShardMsg.aclLog, p, tag, meta);
    case TMsg.amqpCtl:
        {
            import dreads.amqp : amqpApplyCtl;

            amqpApplyCtl(p);
            return ctlDone(cast(size_t) meta, tThread);
        }
    case TMsg.amqpDry:
        {
            import dreads.amqpdry : dryMsg;

            return dryMsg(p, meta);
        }
    case TMsg.mqttPub:
        return skinMsg(ShardMsg.mqttPub, p, meta);
    case TMsg.mqttConnect:
        return skinMsg(ShardMsg.mqttConnect, p, meta);
    case TMsg.mqttResume:
        return skinMsg(ShardMsg.mqttResume, p, meta);
    case TMsg.kafkaGroup:
        {
            import dreads.kafkagroup : kgroupApply;

            ByteBuffer said; // (on the stack: the send may wait)
            kgroupApply(p[8 .. $], said); // (one step of the group: nothing in it waits)
            return threadSend(cast(uint) meta, said.data, cast(void*)*cast(const(ulong)*) p.ptr, 0, TMsg.reply);
        }
    case TMsg.raftPropose:
        return tDrainHandle(p, tag, meta, ShardMsg.raftPropose);
    case TMsg.raftServer:
        return tDrainHandle(p, tag, meta, ShardMsg.raftServer);
    case TMsg.raftWatch:
        return tDrainHandle(p, tag, meta, ShardMsg.raftWatch);
    case TMsg.raftAdmin:
        return tDrainHandle(p, tag, meta, ShardMsg.raftAdmin);
    case TMsg.block:
    case TMsg.cmd:
        break;
    }
    arena.reset();
    reply.clear();
    RVal cmd;
    int opcode;
    uint db;
    bool blocking, resp3, noblock;
    void* pend;
    const(ubyte)[] rawSect;
    size_t pos = 0;
    if (!decodeHopSection(p, pos, arena, cmd, opcode, db, blocking, resp3, noblock, pend, rawSect))
        return; // cannot happen: the section was built by this process
    if (k == TMsg.block)
    {
        spawnRemoteBlock(cmd, cast(uint) meta, cast(ShardPending*) pend, db, resp3,
                noblock, takeHopTrack(), cast(int) cast(size_t) tag);
        return;
    }
    tHopTrack = 0;
    gRespProto = resp3 ? 3 : 2;
    if (threadServe(cmd, opcode, db, cast(uint) meta, pend, reply, arena))
        threadSend(cast(uint) meta, reply.data, pend, 0, TMsg.reply);
}

// Commands answered by every THREAD (their state is per connection or per
// thread), as opposed to every partition.
private bool threadScoped(int op) @nogc nothrow
{
    import dreads.aclcat : cmdIx;

    return op == cmdIx!"publish" || op == cmdIx!"spublish" || op == cmdIx!"pubsub"
        || op == cmdIx!"client" || op == cmdIx!"config" || op == cmdIx!"info";
}

// This thread's share of a thread-scoped command. False: the reply will be sent
// later (a CLIENT UNBLOCK waiting for the block it cancelled).
private bool threadServe(const ref RVal cmd, int op, uint db, uint requester, void* pend,
        ref ByteBuffer reply, ref Arena arena) nothrow
{
    import dreads.aclcat : cmdIx;
    import dreads.shard : ShardPending, partKeyspace;

    if (op == cmdIx!"publish")
        repInt(reply, gPubSub.publish(cmd.arr[1].str, cmd.arr[2].str));
    else if (op == cmdIx!"spublish")
        repInt(reply, gShardPubSub.publish(cmd.arr[1].str, cmd.arr[2].str, "smessage"));
    else if (op == cmdIx!"config")
        configCmd(cmd.arr[1 .. $], reply); // only RESETSTAT is broadcast
    else if (op == cmdIx!"info")
        cast(void) dispatch(cmd, *partKeyspace(tThread, db), reply, arena, 0, op);
    else if (op == cmdIx!"client" && clientPart(cmd.arr[1 .. $], reply))
        return true;
    else if (op == cmdIx!"client")
    {
        auto wp = drainClientUnblock(cmd, reply);
        if (wp !is null)
        {
            immutable wgen = wp.genq;
            try
            {
                cast(void) runTask((ShardPending* w, uint g, uint rq, void* pd) nothrow {
                    watchUnblockDone(w, g, rq, pd);
                }, wp, wgen, requester, pend);
                return false;
            }
            catch (Exception)
                repInt(reply, 1);
        }
        try
            yield(); // a fiber this woke must run before any later message
        catch (Exception)
        {
        }
    }
    else if (cmd.arr.length >= 2 && eqICDebug(cmd.arr[1].str, "NUMPAT"))
    {
        size_t np = 0;
        gPubSub.eachPattern((pat) { np++; return 0; });
        repArrayHeader(reply, np);
        gPubSub.eachPattern((pat) { repBulk(reply, pat); return 0; });
    }
    else
        pubsubIntrospect(cmd.arr[1 .. $], reply);
    return true;
}

// INFO's keyspace section: the partitions this thread reports on (p mod
// threads), each counted under its lock.
private void threadInfoKeyspace(ref ByteBuffer ib) @trusted @nogc nothrow
{
    import core.stdc.stdio : snprintf;
    import dreads.obj : dbNumber;
    import dreads.shard : partKeyspace;

    foreach (uint db; 0 .. NUM_DBS)
    {
        size_t live, vol, volItems;
        for (uint p = tThread; p < T_PARTS; p += gConfig.threads)
        {
            // (what a script has is only looked at: these are three numbers)
            immutable ours = partLockUnlessScript(p);
            auto ks = partKeyspace(p, db);
            live += ks.length;
            vol += ks.withTime;
            volItems += ks.withFieldTime;
            if (ours)
                partUnlock(p);
        }
        if (live == 0)
            continue;
        char[192] b = void;
        immutable n = snprintf(b.ptr, b.length,
                "db%u:keys=%zu,expires=%zu,avg_ttl=0,keys_with_volatile_items=%zu\r\n",
                dbNumber(db), live, vol, volItems);
        ib.append(b[0 .. n]);
    }
}

// Has any partition this connection WATCHes been written since?
private bool partWatchChanged(ref Conn c) @trusted nothrow
{
    size_t pos = 0;
    WatchedKey w;
    while (nextWatched(c.watched.data, pos, w))
        partReap(w.owner, w.db, w.key);
    return partEpochSum(c.watchParts) != c.watchSum;
}

// If the key's time is up, remove it now: a change like any other.
private void partReap(uint p, ushort db, scope const(char)[] key) nothrow
{
    import dreads.notify : gNotifyDb;
    import dreads.shard : partKeyspace;

    cast(void) partsWaitScript(1UL << p);
    refreshDetClock();
    partBegin(p);
    gNotifyDb = db;
    cast(void) partKeyspace(p, db).lookup(key);
    partEnd(p);
}

private ulong partEpochSum(ulong mask) @trusted nothrow @nogc
{
    import core.atomic : atomicLoad;
    import core.bitop : bsf;

    ulong sum = 0; // epochs only grow: an equal sum means none of them moved
    for (; mask != 0; mask &= mask - 1)
        sum += atomicLoad(gPartLocks[cast(uint) bsf(mask)].epoch);
    return sum;
}

// A multi-key command whose keys live in several partitions. Under the threads
// policy that is no error: every partition involved is locked (lowest first),
// the command runs one key at a time, and the replies are merged — atomic, as
// on one keyspace. Only commands that ARE a per-key loop qualify; the others
// (SINTERSTORE, RENAME, LMOVE...) still answer CROSSSLOT.
private bool partMultiKey(ref Conn c, const ref RVal cmd, int op, ref ByteBuffer o,
        ref Arena arena) nothrow @trusted
{
    import dreads.aclcat : cmdIx;
    import dreads.commands : cmdWriteByIdx;
    import dreads.shard : shardOfKey, partKeyspace;

    import dreads.notify : gNotifyDb;

    immutable isMget = op == cmdIx!"mget", isMset = op == cmdIx!"mset";
    if (!isMget && !isMset && op != cmdIx!"del" && op != cmdIx!"unlink"
            && op != cmdIx!"exists" && op != cmdIx!"touch")
        return false;
    auto args = cmd.arr[1 .. $];
    immutable step = isMset ? 2 : 1;
    if (args.length % step != 0)
        return false;
    if (c.shardPendCount > 0)
        flushShardPending(c, o);
    if (gConfig.maxmemory != 0 && !partsMakeRoom() && isMset)
    {
        repOom(op, o);
        return true;
    }
    ulong mask = 0;
    for (size_t i = 0; i < args.length; i += step)
        mask |= 1UL << shardOfKey(args[i].str);

    static ByteBuffer one; // TLS: no yield while the partitions are held
    long total = 0;
    immutable db = cast(uint) c.dbp.db;
    immutable isW = cmdWriteByIdx(op);
    if (isMget)
        repArrayHeader(o, args.length);
    RVal sub;
    RVal[3] sa;
    sub.type = RType.Array;
    sa[0] = cast(RVal) cmd.arr[0];
    if (partsWaitScript(mask))
        afterWait(c);
    partOuterLock(mask);
    for (size_t i = 0; i < args.length; i += step)
    {
        foreach (j; 0 .. step)
            sa[1 + j] = cast(RVal) args[i + j];
        sub.arr = sa[0 .. 1 + step];
        immutable part = shardOfKey(args[i].str);
        partBegin(part);
        one.clear();
        gWriteNoOp = false;
        cast(void) dispatch(sub, *partKeyspace(part, db), one, arena, 0, op);
        auto r = cast(const(char)[]) one.data;
        long n = 0;
        if (isMget)
            o.append(r[4 .. $]); // "*1\r\n" + the element
        else if (!isMset)
        {
            foreach (ch; r[1 .. $]) // ":N\r\n", N is 0 or 1
                if (ch >= '0' && ch <= '9')
                    n = n * 10 + (ch - '0');
            total += n;
        }
        if (isW && !gWriteNoOp && (isMset || n != 0))
        {
            gWriteEpoch++;
            if (tTrackOn)
                trackTouchCmd(sub.arr);
            wakeKeyActivity();
            signalReadyKeys(cast(int) db, *partKeyspace(part, db));
            if (gAofGroup) // one record per key: each on its own partition
            {
                static ByteBuffer rec; // TLS
                rec.clear();
                repArrayHeader(rec, sub.arr.length);
                foreach (ref a; sub.arr)
                    repBulk(rec, a.str);
                gNotifyDb = cast(int) db;
                myAof().append(rec.data);
            }
        }
        partEnd(part);
    }
    propagationOverride.clear();
    if (expect(tTrackOn, false))
    {
        if (!isW && c.tracking && !c.trackBcast && trackShouldRecord(c))
            trackRead(c.id | cast(ulong) tThread << TRACK_SHARD, cmd.arr);
        tTrackWriter = c.id;
    }
    partOuterUnlock();
    if (isMset)
        repSimple(o, "OK");
    else if (!isMget)
        repInt(o, total);
    statCall(op, false);
    return true;
}

/// What it was told that cannot be with `threads`; null: nothing.
private string notWithThreads() nothrow @nogc
{
    with (gConfig)
        return shards > 1 ? "shards > 1 (one or the other)" : null;
}

// Somebody has `p`: returns with it locked. (If it is a script that takes its time, the fiber
// sleeps, and what partExec set for the command has to be set again.)
pragma(inline, false) private void partExecWait(uint p, ref Conn c) nothrow
{
    import dreads.alloc : gDataSlot;
    import dreads.shard : tShard;

    if (atomicLoad!(MemoryOrder.raw)(gPartLocks[p].w) == PART_SCRIPT && (!c.inExec || gReplicator !is null))
    {
        tShard = tThread;
        if (partsWaitScript(1UL << p))
            afterWait(c);
        tShard = p;
        gDataSlot = p;
    }
    partLock(p);
}

// maxmemory: one limit for the whole keyspace, whatever its keys. Each partition adds what it grew or
// shrank by to one sum, under its lock and only when that is worth telling; so the sum is near the truth,
// and what it may lack is kept free. Room is made BEFORE a command takes its partition, in others, a few
// keys at a time in each: no key goes amid a transaction or a script, and nobody ever waits for a
// partition with another one held.
private align(64) shared long gDataUsed;
private bool tNoRoom; // TLS: over the limit when this thread last looked, and nothing could go
private uint tEvictPart; // TLS

private ulong tellEvery() nothrow @nogc
{
    immutable part = gConfig.maxmemory >> 13;
    return part < 65_536 ? part : 65_536;
}

/// What `p`, which is held, has now.
pragma(inline, false) private void partTell(uint p, bool exactly = false) @trusted nothrow @nogc
{
    import core.atomic : atomicOp;
    import dreads.alloc : keyspaceBytesUsedBy;

    immutable has = keyspaceBytesUsedBy(p);
    immutable more = cast(long)(has - gPartLocks[p].told);
    if (!exactly && (more < 0 ? -more : more) <= tellEvery())
        return;
    gPartLocks[p].told = has;
    atomicOp!"+="(gDataUsed, more);
}

/// (a limit is set: from now on the sum counts)
private void partsTellAll() nothrow
{
    foreach (uint p; 0 .. T_PARTS)
    {
        cast(void) partsWaitScript(1UL << p);
        partBegin(p);
        partTell(p, true);
        partEnd(p);
    }
}

private bool partsFull() nothrow @nogc
{
    immutable limit = gConfig.maxmemory, spare = tellEvery() * T_PARTS;
    return limit != 0 && atomicLoad!(MemoryOrder.raw)(gDataUsed) > cast(long)(limit - spare);
}

/// Before a command, with no partition held. False: no room, and nothing that may go.
pragma(inline, false) private bool partsMakeRoom() nothrow
{
    import core.time : MonoTime;

    if (gReplicator !is null) // what goes, goes by the log (raftRoomInParts)
        return !threadsAreFull();
    if (tOuter != 0 || tInPart || tScriptIn || tUnit != 0)
        return !tNoRoom; // (part of something that began before)
    tNoRoom = false;
    if (!partsFull())
        return true;
    tNoRoom = true;
    if (gConfig.maxmemoryPolicy == "noeviction")
        return false;
    refreshDetClock();
    bool volatileOnly;
    EvictBy by;
    evictionMode(volatileOnly, by);
    MonoTime until;
    uint nothing = 0; // partitions in a row
    for (uint round = 1; nothing < T_PARTS; round++)
    {
        immutable p = (tThread * (T_PARTS / 4 + 1) + tEvictPart++) % T_PARTS;
        nothing++;
        if (atomicLoad!(MemoryOrder.raw)(gScriptHolds) & (1UL << p))
            continue;
        partBegin(p);
        foreach (_; 0 .. 8)
        {
            bool any = false;
            foreach (ref d; myDbSlice())
                any |= evictOneVictim(d, volatileOnly, by);
            if (!any)
                break;
            nothing = 0;
            partTell(p, true);
            if (!partsFull())
                break;
        }
        partEnd(p);
        if (!partsFull())
        {
            tNoRoom = false;
            return true;
        }
        if (round == 128)
            until = MonoTime.currTime + 10.msecs;
        else if (round > 128 && round % 32 == 0 && MonoTime.currTime > until)
            break;
    }
    return false;
}

/// partExec has taken its partition for a command that may be refused, and done nothing yet: let that go
/// while room is made. (So a server without a limit pays nothing for it.)
pragma(inline, false) private void roomAside(ref Conn c) nothrow
{
    import dreads.alloc : gDataSlot;
    import dreads.shard : tShard;

    immutable p = tShard;
    auto db = c.dbp;
    partUnlock(p);
    tAof = &gAofFallback;
    tShard = tThread;
    cast(void) partsMakeRoom();
    afterWait(c);
    c.dbp = db;
    tShard = p;
    gDataSlot = p;
    if (!partTryLock(p))
        partExecWait(p, c);
    if (gAofGroup)
        tAof = &gAofStages[p].a;
}

// Run one pure data command on partition `p`, from whatever thread this is.
// partBegin/partEnd written out, because every cycle under the lock is paid by
// the threads waiting for it: whatever is only this thread's business (the TLS
// context, the kick) happens before the lock is taken or after it is let go.
// A data command neither parks nor publishes (its keyspace events are queued
// for the serve loop), so tInPart is not raised here.
// Never entered with an outer section open.
pragma(inline, true) private bool partExec(uint p, ref Conn c, const ref RVal cmd,
        scope const(ubyte)[] rawCmd, ref ByteBuffer o, ref Arena arena, int opcode) nothrow
{
    import dreads.shard : partKeyspace, tShard;
    import dreads.alloc : gDataSlot;

    import dreads.obj : gBlockedClients;
    import core.atomic : atomicLoad, MemoryOrder;

    auto homeDb = c.dbp;
    c.dbp = partKeyspace(p, cast(uint) homeDb.db);
    tShard = p;
    gDataSlot = p;
    bool kick = false;

    if (expect(!partTryLock(p), false))
        partExecWait(p, c);
    if (gAofGroup)
        tAof = &gAofStages[p].a;
    immutable epoch0 = gWriteEpoch;
    immutable keep = runDataCommand(c, cmd, rawCmd, o, arena, opcode);
    if (gAofGroup)
    {
        aofNote(p);
        tAof = &gAofFallback;
    }
    if (gWriteEpoch != epoch0)
    {
        partBumpEpoch(p);
        // (a client is counted in gBlockedClients before its block reaches the
        // partition: zero means nobody waits here)
        if (atomicLoad!(MemoryOrder.raw)(gBlockedClients) != 0)
            kick = gPartLocks[p].waiters != 0;
        if (expect(gConfig.maxmemory != 0, false))
            partTell(p);
    }
    immutable told = gNotifyGate != 0;
    if (expect(told, false))
        partNotify();
    partUnlock(p);

    c.dbp = homeDb;
    tShard = tThread;
    trackAfterPart();
    kick = kick && partHome(p) != tThread;
    if (kick)
        tKickMask |= 1UL << p;
    if (kick | told)
        partDeferred();
    return keep;
}

/// partExec's events, while it has the partition: its search indexes read the keys that were touched. What is
/// for other threads is sent after.
pragma(inline, false) private void partNotify() nothrow
{
    tInPart = true;
    flushPendingNotify();
    tInPart = false;
}

// The serve loop's walk already hashed the key of the command it is about to
// run: the express lane takes the partition from here instead of hashing the
// key again (TLS; valid only when the pointer matches the routed key).
private const(char)* tOwnerHintKey;
private uint tOwnerHint;

// This thread's copy of the drain handler and of its reply staging (installed
// by shardDrainLoop, which returns at once under the threads policy).
private void function(scope const(ubyte)[], void*, ulong, uint) nothrow tDrainHandle;
private ByteBuffer* tDrainReplies;

private void toMain(scope const(ubyte)[] payload, void* tag, ulong meta, ShardMsgT k, TMsg t) nothrow
{
    if (tThread == 0)
        tDrainHandle(payload, tag, meta, k); // (none of these waits)
    else
        threadSend(0, payload, tag, meta, t);
}

private void replyToThread(uint to, scope const(ubyte)[] data, void* pend) nothrow
{
    if (to == tThread)
        tDrainHandle(data, pend, 0, ShardMsg.reply);
    else
        threadSend(to, data, pend, 0, TMsg.reply);
}

private void inlineEnqueue(uint dst, scope const(ubyte)[] payload, void* tag, ulong meta,
        ShardMsgT k) nothrow
{
    import dreads.shard : ShardMsg;

    if (k == ShardMsg.reply)
    {
        tDrainHandle(payload, tag, 0, cast(uint) k); // fills the pending, same thread
        return;
    }
    if (expect(gReplicator !is null, false) && k != ShardMsg.cmd) // the main thread's
        switch (k)
        {
        case ShardMsg.raftPropose:
            return toMain(payload, tag, meta, k, TMsg.raftPropose);
        case ShardMsg.raftWatch:
            return toMain(payload, tag, meta, k, TMsg.raftWatch);
        case ShardMsg.raftAdmin:
            return toMain(payload, tag, meta, k, TMsg.raftAdmin);
        default:
        }
    if (expect(gConfig.maxmemory != 0, false) && k == ShardMsg.cmd && payload.length >= 20)
    {
        immutable op = *cast(const(uint)*)(payload.ptr + 16) & (HOP_TRACK - 1); // (see appendHopCmd)
        if (op < gCmdCats.length && cmdDenyOomByIdx(op))
            cast(void) partsMakeRoom();
    }
    partBegin(dst);
    tDrainHandle(payload, tag, 0, cast(uint) k); // replies staged for requester 0 = me
    partEnd(dst);
    if (tDrainReplies.length)
    {
        tDrainHandle(tDrainReplies.data, null, 0, cast(uint) ShardMsg.reply);
        tDrainReplies.clear();
    }
}

// Run `fn` once per partition, as that partition, under its lock (maintenance).
private void forEachPartition(scope void delegate() nothrow fn) nothrow
{
    foreach (uint p; 0 .. T_PARTS)
    {
        // (one that a script has waits for the next round)
        if (atomicLoad!(MemoryOrder.raw)(gScriptHolds) & (1UL << p))
            continue;
        partBegin(p);
        fn();
        partEnd(p);
    }
}

private __gshared int[] gThreadCpus; // the cores the process may use, captured at boot

private void pinPolicyThread(uint i) @trusted nothrow @nogc
{
    version (linux)
    {
        import core.sys.linux.sched : cpu_set_t, sched_setaffinity, CPU_SET;

        if (gThreadCpus.length == 0)
            return;
        cpu_set_t one;
        CPU_SET(cast(size_t) gThreadCpus[i % gThreadCpus.length], &one);
        cast(void) sched_setaffinity(0, one.sizeof, &one);
    }
}

/// The AMQP ports of a shard, or a thread, that is not the main one.
private void amqpListenHere(TCPListenOptions sopts) nothrow
{
    import dreads.amqpdry : dryInParts;

    if (gThreadsPolicy && (gConfig.amqpPort != 0 || gConfig.sqsPort != 0 || gConfig.kafkaPort != 0))
        dryInParts();
    if (gConfig.amqpPort != 0)
    {
        import dreads.amqp : serveAmqpClient;

        try
        {
            listenTCP(gConfig.amqpPort, delegate(TCPConnection conn) @trusted nothrow {
                skinServe(conn, () nothrow { if (amqpBackWait()) serveAmqpClient(conn); });
            }, sopts);
            if (gConfig.amqpTlsPort != 0)
                listenTCP(gConfig.amqpTlsPort, delegate(TCPConnection conn) @trusted nothrow {
                    skinServe(conn, () nothrow { if (amqpBackWait()) serveAmqpClient(conn, true); });
                }, sopts);
        }
        catch (Exception)
        {
        }
    }
}

/// The ports of the skins on one more thread, `sid`.
private void skinsListenHere(TCPListenOptions sopts, uint sid) nothrow @trusted
{
    if (gConfig.mqttPort != 0)
    {
        import dreads.mqtt : serveMqttClient;

        try
        {
            listenTCP(gConfig.mqttPort, delegate(TCPConnection conn) @trusted nothrow {
                skinServe(conn, () nothrow { if (mqttLoadWait()) serveMqttClient(conn); });
            }, sopts);
            if (gConfig.mqttTlsPort != 0)
                listenTCP(gConfig.mqttTlsPort, delegate(TCPConnection conn) @trusted nothrow {
                    skinServe(conn, () nothrow { if (mqttLoadWait()) serveMqttClient(conn, true); });
                }, sopts);
            if (gConfig.mqttWsPort != 0)
                listenTCP(gConfig.mqttWsPort, delegate(TCPConnection conn) @trusted nothrow {
                    skinServe(conn, () nothrow { if (mqttLoadWait()) serveMqttClient(conn, false, true); });
                }, sopts);
            if (gConfig.mqttWssPort != 0)
                listenTCP(gConfig.mqttWssPort, delegate(TCPConnection conn) @trusted nothrow {
                    skinServe(conn, () nothrow { if (mqttLoadWait()) serveMqttClient(conn, true, true); });
                }, sopts);
        }
        catch (Exception)
        {
        }
    }
    amqpListenHere(sopts);
    if (gConfig.kafkaPort != 0)
    {
        import dreads.kafka : serveKafkaClient;

        try
        {
            listenTCP(gConfig.kafkaPort, delegate(TCPConnection conn) @trusted nothrow {
                skinServe(conn, () nothrow { serveKafkaClient(conn); }, true);
            }, sopts);
            if (gConfig.kafkaTlsPort != 0)
                listenTCP(gConfig.kafkaTlsPort, delegate(TCPConnection conn) @trusted nothrow {
                    skinServe(conn, () nothrow { serveKafkaClient(conn, true); }, true);
                }, sopts);
            // THIS shard's dedicated port, advertised as node `sid`. The shared
            // base port above still round-robins for clients that cannot route;
            // a partition-aware client comes straight here for the partitions
            // this shard owns, and never makes us hop.
            if (gConfig.kafkaShardPorts && !gThreadsPolicy)
            {
                immutable ushort ps = cast(ushort)(gConfig.kafkaPort + 1 + sid);
                listenTCP(ps, delegate(TCPConnection conn) @trusted nothrow {
                    skinServe(conn, () nothrow { serveKafkaClient(conn); }, true);
                }, TCPListenOptions.reuseAddress);
            }
        }
        catch (Exception)
        {
        }
    }
}

private void policyThreadEntry(uint i, ushort port) nothrow
{
    version (PartWatch)
    {
        import dreads.partwatch : gPartWatch;

        gPartWatch = true;
    }
    import dreads.alloc : gAllocShard, setAllocShard;

    import dreads.shard : tShard;

    // a thread owns NO partition; tShard is only its id (requester slot, home
    // of its connections' default db pointer) and its connection-plane
    // allocator slot
    tShard = i;
    tThread = i;
    gAllocShard = i;
    shardDrainLoop(); // installs this thread's inline handler and returns
    pinPolicyThread(i);
    {
        import dreads.rand : seedRand;
        import dreads.stream : nowMs;

        seedRand(nowMs() ^ (ulong(i) * 0x9E37_79B9_7F4A_7C15UL));
    }
    try
    {
        gKeyActivity = createManualEvent();
        gPauseEvt = createManualEvent();
        aclBootLoad(); // before the first client and the first message
        runTask(() nothrow { threadMsgLoop(); });
        runTask(() nothrow {
            import dreads.scripting : scriptCmdDrain;

            scriptCmdDrain(tThread);
        });
        version (Posix) if (gUnixAdopt.length > i)
            runTask(() nothrow { unixAdoptLoop(); }); // unix-socket clients dealt to this thread
        if (port != 0)
            listenTCP(port, delegate(TCPConnection conn) @trusted nothrow {
                serveClient(conn);
            }, TCPListenOptions.reuseAddress | TCPListenOptions.reusePort);
        if (gConfig.tlsPort != 0)
            listenTCP(gConfig.tlsPort, delegate(TCPConnection conn) @trusted nothrow {
                serveClient(conn, true);
            }, TCPListenOptions.reuseAddress | TCPListenOptions.reusePort);
        skinsListenHere(TCPListenOptions.reuseAddress | TCPListenOptions.reusePort, i);
        if (gConfig.amqpPort != 0)
            cast(void) setTimer(50.msecs, () @trusted nothrow { amqpTtlTick(); }, true);
        if (gConfig.mqttPort != 0)
            cast(void) setTimer(50.msecs, () @trusted nothrow { mqttLoadTick(); }, true);
        if (gConfig.kafkaPort != 0)
            cast(void) setTimer(50.msecs, () @trusted nothrow {
                import dreads.kafkagroup : kgroupSweep;

                kgroupSweep(); // group barriers/evictions on THIS shard
            }, true);
        cast(void) setTimer(1.seconds, () nothrow {
            pubsubTapExpire(nowMs());
            idleTick();
            mqttSecond();
            if (tSkinConns.length && gReplicator !is null && !gReplicator.isLeader)
                skinsDrop();
        }, true);
        version (DreadsDashboard)
            dashShardTimer();
    }
    catch (Exception)
    {
    }
    readyToListen();
}

private void startPolicyThreads(ushort port) nothrow
{
    import vibe.core.taskpool : TaskPool;

    version (linux)
    {
        import core.sys.linux.sched : cpu_set_t, sched_getaffinity, CPU_ISSET;

        cpu_set_t set;
        if (sched_getaffinity(0, set.sizeof, &set) == 0)
            foreach (cpu; 0 .. 1024)
                if (CPU_ISSET(cast(size_t) cpu, &set))
                    gThreadCpus ~= cpu;
    }
    pinPolicyThread(0);
    foreach (uint p; 0 .. T_PARTS)
        partTell(p, true); // what the log had
    {
        import dreads.shard : gInlineEnqueue;

        shardDrainLoop(); // main thread's inline handler
        cast(void) gCmdFirstArgKey; // build the table before any worker reads it
        import dreads.alloc : gPolicyThreads;
        import dreads.commands : gInfoKeyspaceHook;

        gInlineEnqueue = &inlineEnqueue;
        {
            import dreads.shard : gInlineReply;

            gInlineReply = &replyToThread;
        }
        gInfoKeyspaceHook = &threadInfoKeyspace;
        gPolicyThreads = gConfig.threads;
        foreach (_; 0 .. gConfig.threads)
            gThreadIn ~= new ShardInboundT(gConfig.threads);
    }
    aclBootDump();
    gAclFansOut = true;
    runTask(() nothrow { threadMsgLoop(); }); // the main thread is thread 0
    try
        foreach (i; 1 .. gConfig.threads)
        {
            auto pool = new shared TaskPool(1, "thread");
            // (not runTaskH: it waits for the thread, and this one serves clients already. Under
            // load from the first moment it did not come back, and the threads after never ran)
            pool.runTask(&policyThreadEntry, cast(uint) i, port);
            gShardPools ~= pool;
        }
    catch (Exception)
    {
    }
}

// While a script holds this shard its drain keeps running (replies, the skins, the
// script's own hops) but other clients' commands are put aside, in arrival order,
// and replayed when the hold ends. tDeferHops stays set until that replay: what
// arrives in between queues up behind.
import dreads.shard : ShardMsg;

private bool tDeferHops;
private bool tPropHold; // shard 0, sharded raft: only the script may propose
private bool tDrainFiberUp;
private bool tApplyBacklog; // tDeferred holds committed raft entries
private ByteBuffer tDeferred; // [u64 tag][u64 meta][u32 kind][u32 len][payload]...

// True: all of the message was put aside. Else `p` becomes the part that runs now.
// (Many a message is empty, so an empty `p` says nothing.)
private bool deferForScript(scope ref const(ubyte)[] p, void* tag, ulong meta, ShardMsg kind) nothrow @trusted
{
    void put(scope const(ubyte)[] b) nothrow
    {
        ulong[3] h = [cast(ulong) tag, meta, cast(ulong) kind | (cast(ulong) b.length << 32)];
        tDeferred.append((cast(const(ubyte)*) h.ptr)[0 .. 24]);
        tDeferred.append(b);
    }

    if (gThreadsPolicy && kind != ShardMsg.raftPropose) // (a script's partitions keep others out)
        return false;
    // behind an unplayed backlog everything waits, held or not
    immutable backlog = !tDeferred.empty;
    switch (kind)
    {
    case ShardMsg.execBatch:
    case ShardMsg.execWatch:
    case ShardMsg.watch:
        if (!tScriptHold && !backlog)
            return false;
        break;
    case ShardMsg.raftPropose:
        if ((p.length && p[0] & 0x80) || (!tPropHold && !backlog))
            return false;
        break;
    case ShardMsg.raftApply:
    case ShardMsg.raftKeys:
    case ShardMsg.snapLoad:
    case ShardMsg.snapDump: // of everything up to its place in the log
        if (!tHoldApply && !tApplyBacklog)
            return false;
        tApplyBacklog = true; // log order: the next ones queue behind this one
        break;
    case ShardMsg.cmd:
        if (!tScriptHold && !backlog)
            return false;
        // a batch may mix clients' sections with the script's
        static ByteBuffer own; // drain fiber only, consumed before the next message
        own.clear();
        for (size_t pos = 0; p.length - pos >= 16;)
        {
            immutable size_t n = 4 + *cast(const(uint)*)(p.ptr + pos);
            if (n < 20 || n > p.length - pos)
                break; // malformed: decodeHopSection rejects these too
            if (*cast(const(uint)*)(p.ptr + pos + 16) & HOP_SCRIPT)
                own.append(p[pos .. pos + n]);
            else
                put(p[pos .. pos + n]);
            pos += n;
        }
        p = own.data;
        return own.empty;
    default:
        return false;
    }
    put(p);
    return true;
}

private void replayDeferred(scope void function(scope const(ubyte)[], void*, ulong, uint) nothrow handle) nothrow @trusted
{
    import std.algorithm.mutation : swap;

    ByteBuffer b;
    swap(b, tDeferred);
    tApplyBacklog = false;
    tDeferHops = false; // set again if a script comes in: the rest re-queues in order
    auto d = b.data;
    for (size_t pos = 0; pos + 24 <= d.length;)
    {
        ulong[3] h = void;
        (cast(ubyte*) h.ptr)[0 .. 24] = d[pos .. pos + 24];
        immutable size_t n = cast(size_t)(h[2] >> 32);
        handle(d[pos + 24 .. pos + 24 + n], cast(void*) h[0], h[1], cast(uint) h[2]);
        pos += 24 + n;
    }
}

private void wakeForDeferred() nothrow
{
    import dreads.shard : shardEnqueue, shardWake, tShard;

    if (!tDrainFiberUp || tDeferred.empty)
    {
        if (!tScriptHold && !tPropHold)
            tDeferHops = false;
        return;
    }
    if (gThreadsPolicy)
    {
        immutable was = tInDrain; // (what is answered at once must not wait for room)
        tInDrain = true;
        replayDeferred(tDrainHandle);
        tInDrain = was;
        return;
    }
    shardEnqueue(tShard, null, null, 0, ShardMsg.nop);
    shardWake(tShard);
}

// Raft leader: a script begins once all that is in the log is applied (see scriptBegin).
private bool raftSettle() nothrow
{
    import core.time : MonoTime, usecs;
    import vibe.core.core : sleep;

    immutable lim = gReplicator.scriptPatience(gConfig.luaTimeLimitMs > 0 ? gConfig.luaTimeLimitMs : 5000);
    immutable t0 = MonoTime.currTime;
    while (!gReplicator.scriptBegin())
    {
        if ((MonoTime.currTime - t0).total!"msecs" > lim)
        {
            gReplicator.scriptGaveUp();
            return false;
        }
        try
            sleep(100.usecs);
        catch (Exception)
            return false;
    }
    return true;
}

/// The script wrote to these databases here and ends: who waits for data is told.
private void scriptShardDone(ulong dbs) nothrow
{
    wakeKeyActivity();
    if (dbs)
        signalAllDbs(); // (MOVE writes to one more than its own)
    if (gNotifyGate)
        flushPendingNotify();
    if (gReplicator !is null)
    {
        flushTracking(0);
        if (gConfig.maxmemory)
            raftMakeRoom();
    }
    myAof().flush(); // on its way to disk before the script's reply is
}

// What a script hold needs from the server (see dreads.hold), any shard count.
private void installScriptHoldHooks() nothrow
{
    import dreads.hold : gHoldBacklog, gHoldReleased;
    import dreads.scripting : gScriptFence, gScriptHoldBarrier;

    gHoldReleased = () nothrow {
        if (gReplicator !is null && !sharded())
            gReplicator.scriptEnd();
        wakeForDeferred();
    };
    {
        import dreads.scripting : gScriptShardRead;

        gScriptShardRead = (ulong track, const ref RVal cmd) nothrow {
            if (track & TRACK_READS)
            {
                trackRead(track & ~TRACK_READS, cmd.arr);
                flushTracking(track & TRACK_ID);
            }
        };
    }
    if (!sharded())
    {
        import dreads.scripting : gScriptShardWrote, scriptCallerTrack;

        gScriptShardWrote = (const ref RVal cmd) nothrow {
            noteWriteInside(cmd);
            flushTracking(scriptCallerTrack() & TRACK_ID);
            return false; // who waits is woken at the end of the EVAL
        };
    }
    if (gConfig.raftNodeId != 0)
    {
        import dreads.scripting : gScriptCommit, gScriptRunAhead, gScriptShardDone, gScriptUnitCmd,
            scriptCallerTrack;

        gScriptUnitCmd = (const ref RVal cmd) nothrow {
            immutable op = opcodeOf(cmd);
            return op >= 0 && gUnitCmd[op];
        };
        gScriptRunAhead = (const ref RVal cmd, ushort db, ulong clock, ref Arena arena, ref ByteBuffer reply) nothrow {
            import dreads.obj : gApplying;

            if (gThreadsPolicy && !tInPart) // keys of several partitions
            {
                gApplying = true;
                runInParts(cmd, opcodeOf(cmd), db, 0, reply, arena, clock);
                gApplying = false;
                gWriteNoOp = false;
                flushTracking(scriptCallerTrack() & TRACK_ID);
                return;
            }
            gApplying = true;
            cast(void) dispatchWrite(cmd, *(sharded() ? myKeyspace2(db) : &gDbs[db]), reply, arena, clock,
                    opcodeOf(cmd));
            gApplying = false;
            if (!appliedNothing(cmd, reply.data))
                noteWriteInside(cmd);
            propagationOverride.clear();
            gWriteNoOp = false; // (the EVAL's own from here on)
            flushTracking(scriptCallerTrack() & TRACK_ID);
        };
        gScriptCommit = (scope const(ubyte)[] entry, ushort db, ulong clock) nothrow {
            return gReplicator.scriptCommit(entry, clock, db,
                    gConfig.luaTimeLimitMs > 0 ? gConfig.luaTimeLimitMs : 5000);
        };
        gScriptShardDone = &scriptShardDone;
    }
    gHoldBacklog = () nothrow => !tDeferred.empty;
    gScriptHoldBarrier = () nothrow {
        import dreads.shard : shardLaneBarrier, tShard;

        tDeferHops = sharded();
        if (gReplicator is null)
            return true;
        if (!gReplicator.isLeader)
        {
            tHoldApply = true; // the script only reads here: the log can wait
            return true;
        }
        if (!sharded())
            return raftSettle();
        if (tShard != 0)
            shardLaneBarrier(0); // the applies shard 0 fired at us before the fence
        return true;
    };
    if (sharded() && gConfig.raftNodeId != 0)
        gScriptFence = (bool on) nothrow {
            import dreads.hold : tFenced;

            tFenced = on && gReplicator.isLeader;
            if (!on)
            {
                tPropHold = false;
                gReplicator.scriptEnd();
                wakeForDeferred();
                return true;
            }
            if (!gReplicator.isLeader)
                return true;
            tPropHold = true;
            tDeferHops = true;
            return raftSettle();
        };
}

version (DreadsDashboard)
{
    /// This thread's part of the dashboard's numbers, at its interval.
    private void dashShardTimer() nothrow
    {
        import dreads.dashboard : snapshotShard;
        import dreads.alloc : gPolicyThreads;
        import dreads.shard : gShardCount, tShard;
        import dreads.skinview : skinsTell;

        if (!gConfig.dashboard && gConfig.mgmtPort == 0)
            return;
        try
            cast(void) setTimer(gConfig.dashboardIntervalMs.msecs, () nothrow {
                snapshotShard(gPubSub.channelCount(), gPubSub.patternCount(), gThreadsPolicy ? tThread : tShard);
                skinsTell(gThreadsPolicy ? tThread : tShard, gThreadsPolicy ? gPolicyThreads : gShardCount > 1 ? gShardCount : 1);
            }, true);
        catch (Exception)
        {
        }
    }

    /// A command of the dashboard (or the management API) about keys, with shards: it takes
    /// a client's way to their owner, the AOF or the raft log. False: it is not about keys.
    package bool dashShardCommand(const ref RVal cmd, scope const(ubyte)[] raw, ushort db,
            ref ByteBuffer reply, ref Arena arena) nothrow
    {
        import dreads.aclcat : cmdIx;
        import dreads.shard : myKeyspace;

        if (!sharded())
            return false;
        char[32] b = void;
        auto name = cmd.arr[0].str;
        if (name.length > CMD_NAME_MAX) // (as in executeCommand)
            return false;
        foreach (i, ch; name)
            b[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
        auto lname = cast(const(char)[]) b[0 .. name.length];
        immutable op = aclCmdIndex(lname);
        if (op < 0 || isScriptOp(op) || shardOwnerOf(cmd, op, lname) == -1
                && broadcastKindOf(op) == BroadcastKind.none && op != cmdIx!"scan"
                && op != cmdIx!"info" && op != cmdIx!"publish" && op != cmdIx!"spublish"
                && !(op == cmdIx!"pubsub" && cmd.arr.length > 1 && !eqICDebug(cmd.arr[1].str, "TAP")))
            return false;
        Conn cx; // synthetic: as in a transaction, nothing blocks
        cx.authed = true;
        cx.inExec = true;
        cx.dbp = myKeyspace(db);
        if (tScriptHold)
            scriptHoldWait();
        gRespProto = 2;
        cast(void) executeCommand(cx, cmd, raw, reply, arena, op, lname);
        if (cx.shardPendCount > 0)
            flushShardPending(cx, reply);
        if (gNotifyGate)
            flushPendingNotify();
        return true;
    }

    /// Many of them, that only read, each about one key: their owners are asked all at once, as for
    /// a client's pipeline. An answer to each, in order. False: there are no shards.
    package bool dashShardMany(scope const(ubyte)[] raw, ushort db, ref ByteBuffer reply, ref Arena arena) nothrow
    {
        import dreads.shard : myKeyspace;

        if (!sharded())
            return false;
        Conn cx; // (as above)
        cx.authed = true;
        cx.inExec = true;
        cx.dbp = myKeyspace(db);
        if (tScriptHold)
            scriptHoldWait();
        size_t pos;
        while (pos < raw.length)
        {
            RVal cmd;
            immutable at = pos;
            if (parseCommand(raw, pos, arena, cmd) != ParseStatus.ok)
                break;
            char[32] b = void;
            auto name = cmd.arr[0].str;
            foreach (i, ch; name[0 .. name.length < b.length ? name.length : b.length])
                b[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
            auto lname = cast(const(char)[]) b[0 .. name.length < b.length ? name.length : b.length];
            gRespProto = 2; // (a wait lets others run)
            cast(void) executeCommand(cx, cmd, raw[at .. pos], reply, arena, aclCmdIndex(lname), lname);
        }
        if (cx.shardPendCount > 0)
            flushShardPending(cx, reply);
        return true;
    }
}

// Scripts under sharding (see dreads.scripting): route each redis.call like the
// same command from a client.
private void installScriptShardHooks() nothrow
{
    import dreads.scripting : gScriptRoute, gScriptEveryShard, gScriptShardPropose,
        gScriptShardWrote, gScriptShardDone, scriptCallerTrack, SCRIPT_CROSSSLOT, SCRIPT_KEYLESS;

    static assert(SHARD_CROSSSLOT == SCRIPT_CROSSSLOT);

    static const(char)[] lower(scope const(char)[] name, return ref char[32] b)
    {
        if (name.length > b.length)
            return null;
        foreach (i, ch; name)
            b[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
        return b[0 .. name.length];
    }

    gScriptRoute = (const ref RVal cmd) nothrow {
        char[32] b = void;
        auto lname = lower(cmd.arr[0].str, b);
        immutable op = lname.length ? aclCmdIndex(lname) : -1;
        return op < 0 ? SCRIPT_KEYLESS : shardOwnerOf(cmd, op, lname);
    };
    gScriptEveryShard = (const ref RVal cmd, scope const(ubyte)[] raw, ushort db,
            int respLevel, ref ByteBuffer reply, ref Arena arena) nothrow {
        import dreads.aclcat : cmdIx;
        import dreads.shard : myKeyspace;

        char[32] b = void;
        auto lname = lower(cmd.arr[0].str, b);
        immutable op = lname.length ? aclCmdIndex(lname) : -1;
        if (op < 0 || (broadcastKindOf(op) == BroadcastKind.none && op != cmdIx!"scan"
                && op != cmdIx!"info" && op != cmdIx!"publish" && op != cmdIx!"spublish"
                && !(op == cmdIx!"pubsub" && cmd.arr.length > 1 && !eqICDebug(cmd.arr[1].str, "TAP"))))
            return false;
        Conn cx; // synthetic: carries the database and the RESP level
        cx.authed = true;
        cx.scriptCaller = true;
        cx.dbp = myKeyspace(db);
        cx.resp3 = respLevel >= 3;
        // the hop ships argument offsets into `raw`: the arguments must live there
        RVal rc;
        size_t pos = 0;
        if (parseCommand(raw, pos, arena, rc) != ParseStatus.ok)
            return false;
        cast(void) executeCommand(cx, rc, raw, reply, arena, op, lname);
        gRespProto = respLevel; // the wait let other fibers run
        return true;
    };
    gScriptShardPropose = (scope const(ubyte)[] raw, ushort db, ref ByteBuffer reply) nothrow {
        raftWriteViaHop(raw, db, reply, true);
    };
    gScriptShardWrote = (const ref RVal cmd) nothrow {
        import core.atomic : atomicLoad, MemoryOrder;

        noteWriteInside(cmd);
        flushTracking(scriptCallerTrack() & TRACK_ID);
        return (tKeyWaiters & ~(WATCH_BIT | TRACK_BIT)) != 0 || gNotifyGate || myAof().enabled
            || atomicLoad!(MemoryOrder.raw)(gBlockedClients) != 0;
    };
    gScriptShardDone = &scriptShardDone;
}

// Bring the shard fabric up. Main thread becomes shard 0 (its listener is runServer's
// existing listenTCP); shards 1..N-1 get their own worker thread + listener.
private void startShards(ushort port) nothrow
{
    import dreads.shard : gShardCount, tShard, pinShardThread;
    import vibe.core.taskpool : TaskPool;

    tShard = 0;
    if (gConfig.shardPin)
        pinShardThread(0); // shard 0 = the main thread
    aclBootDump();
    gAclFansOut = true;
    runTask(() nothrow { shardDrainLoop(); }); // shard 0's drain fiber (main thread)
    try
        foreach (i; 1 .. gShardCount)
        {
            auto pool = new shared TaskPool(1, "shard");
            // Not runTaskH: it waits for the task to begin, and lets other fibers run.
            // One of them applies the raft log: with the lane of a shard yet to be
            // started full, it spun for room and this loop never went on.
            pool.runTask(&shardThreadEntry, cast(uint) i, port);
            gShardPools ~= pool;
        }
    catch (Exception)
    {
    }
}

// One read chunk under the threads policy (called by serveClient's loop).
// Returns false when the connection must close; `pos` = the bytes consumed.
@hotText
pragma(inline, false) private bool serveThreadsChunk(C)(C c, ref ByteBuffer inb,
        ref ByteBuffer outb, ref Arena arena, ref size_t pos) nothrow
{
    bool keep = true;
    // THREADS policy: the chunk is served in groups — parse a group
    // with NO lock (and prefetch its keys), then take the keyspace
    // lock only to execute it. The lock never covers parsing, the
    // socket, or (mostly) the table's cache misses.
    while (keep)
    {
        enum TGROUP = 64;
        RVal[TGROUP] gcmd = void;
        size_t[TGROUP] gbeg = void, gend = void;
        const(char)*[TGROUP] gkey = void;
        uint[TGROUP] gown = void;
        ulong[TGROUP] ghash = void;
        bool walkedGroup = false;
        size_t gn = 0;
        auto gst = ParseStatus.ok;
        RVal pc;
        size_t cs;
        immutable groupStart = pos;
        while (gn < TGROUP)
        {
            cs = pos;
            pc = RVal.init;
            gst = parseValue(inb.data, pos, arena, pc);
            if (gst != ParseStatus.ok)
                break;
            if (pc.type == RType.Array && pc.arr.length == 0)
                continue; // blank inline line
            gcmd[gn] = pc;
            gbeg[gn] = cs;
            gend[gn] = pos;
            gn++;
        }
        if (gn >= 4 && gBatchPrefetch)
        {
            // each key's table slot, in the partition that owns it,
            // and that partition's lock line (for writing)
            import dreads.shard : shardOfKey, partKeyspace;
            import ldc.intrinsics : llvm_prefetch;

            foreach (gi; 0 .. gn)
            {
                gkey[gi] = null;
                if (gcmd[gi].type != RType.Array || gcmd[gi].arr.length < 2)
                    continue;
                auto ka = &gcmd[gi].arr[1];
                if (ka.type != RType.BulkString || ka.str.length == 0)
                    continue;
                immutable pp = shardOfKey(ka.str);
                auto pks = partKeyspace(pp, cast(uint) c.dbp.db);
                immutable hh = pks.d.hashOf(ka.str);
                pks.d.prefetchHashed(hh);
                llvm_prefetch(cast(void*)&gPartLocks[pp], 1, 3, 1);
                gkey[gi] = ka.str.ptr;
                gown[gi] = pp;
                ghash[gi] = hh;
            }
            // second pass: the slots have landed, so the VALUE's own
            // line can be prefetched too — it needs the slot's
            // content, hence the partition lock, taken only if free
            foreach (gi; 0 .. gn)
            {
                if (gkey[gi] is null || !partTryLock(gown[gi]))
                    continue;
                if (auto v = partKeyspace(gown[gi], cast(uint) c.dbp.db).d.peekHome(ghash[gi]))
                    if (v.type == ObjType.str)
                        v.str.prefetchBytes();
                partUnlock(gown[gi]);
            }
            walkedGroup = true;
        }
        if (gn)
        {
            foreach (gi; 0 .. gn)
            {
                gRespProto = c.resp3 ? 3 : 2;
                c.totNetIn += gend[gi] - gbeg[gi];
                immutable replyPre = outb.length;
                c.replyCmdExempt = false;
                gCmdConn = c;
                gImportSourceActive = c.importSource;
                if (walkedGroup)
                {
                    tOwnerHintKey = gkey[gi];
                    tOwnerHint = gown[gi];
                }
                keep = handleCommandThreads(*c, gcmd[gi], inb.data[gbeg[gi] .. gend[gi]], outb, arena);
                tOwnerHintKey = null;
                gCmdConn = null;
                gImportSourceActive = false;
                postCommand(*c, outb, replyPre);
                flushTracking(c.id);
                if (!keep)
                {
                    pos = gend[gi];
                    break;
                }
            }
        }
        if (gst == ParseStatus.quoted && keep) // (behind those that came before it)
        {
            keep = typedCommand(*c, pc, pos - cs, outb, arena);
            continue;
        }
        arena.reset();
        if (gst == ParseStatus.incomplete)
            break;
        if (gst == ParseStatus.protocolError || gst == ParseStatus.unbalanced)
        {
            if (gst == ParseStatus.unbalanced)
                repError(outb, "ERR Protocol error: unbalanced quotes in request");
            else
                repProtocolError(outb, inb.data[pos .. $]);
            keep = false;
            break;
        }
    }
    if (gAofGroup)
    {
        if (c.shardPendCount > 0)
            flushShardPending(*c, outb);
        import dreads.aof : AofSync, gAofSync;

        if (expect(gAofSync == AofSync.always, false)
                && (tAofMask != 0 || tAofSeen > atomicLoad!(MemoryOrder.acq)(gAofDone)))
            try
                yield(); // (this thread's other connections write theirs first: one sync for all)
            catch (Exception)
            {
            }
        aofBeforeReply();
    }
    else if (gReplicator !is null)
    {
        if (c.shardPendCount > 0) // the writes on their way through the log
            flushShardPending(*c, outb);
        if (gExpireDelPending)
            wakeReaps();
    }
    return keep;
}

// handleCommand under the threads policy: a pure keyed command runs where its
// key lives, right now; everything else takes the full path.
@hotText
private bool handleCommandThreads(ref Conn c, const ref RVal cmd, scope const(ubyte)[] rawCmd,
        ref ByteBuffer o, ref Arena arena) nothrow
{
    if (expressEligible(c, cmd))
    {
        int owner = void;
        if (cmd.arr.length >= 2 && cmd.arr[1].str.ptr is tOwnerHintKey
                && tOwnerHintKey !is null && gCmdFirstArgKey[c.lastOpcode])
            owner = cast(int) tOwnerHint; // the walk routed this very key
        else
            owner = shardOwnerOf(cmd, c.lastOpcode,
                    cast(const(char)[]) c.lastCmdBuf[0 .. c.lastCmdLen]);
        if (owner >= 0)
        {
            c.lastArgLen = 0;
            if (c.shardPendCount > 0)
                flushShardPending(c, o); // inline deliveries staged ahead
            return partExec(cast(uint) owner, c, cmd, rawCmd, o, arena, c.lastOpcode);
        }
    }
    immutable keep = handleCommandFull(c, cmd, rawCmd, o, arena);
    if (gNotifyGate)
        flushPendingNotify();
    return keep;
}

@hotText
private void serveClient(TCPConnection tcp, bool tlsMode = false) nothrow
{
    import dreads.limits : clientCame, clientGone, keepAlive;

    immutable fits = clientCame(gConfig.maxclients);
    scope (exit)
        clientGone();
    if (!fits)
    {
        if (!tlsMode)
            try
                tcp.write("-ERR max number of clients reached\r\n");
            catch (Exception)
            {
            }
        closeQuiet(tcp);
        return;
    }
    keepAlive(cast(int) __traits(getMember, tcp, "m_socket").value, gConfig.tcpKeepalive);
    ByteBuffer inb;
    ByteBuffer outb;
    Arena arena;
    // The connection lives in a refcounted control block; this fiber holds the
    // sole strong ref (`sc`). `c` is a stable pointer into that block, valid for
    // the whole scope. A cross-fiber lock() on the registry's Weak can keep the
    // Conn alive past this fiber's return, so an in-flight delivery never dangles.
    auto sc = Shared!Conn.make();
    Conn* c = &sc.get();
    c.tcp = tcp;
    if (tlsMode)
    {
        c.tls = TlsConn.create(gTlsCtx, true);
        if (c.tls is null)
        {
            closeQuiet(tcp);
            return;
        }
    }
    // Capture the peer + local "ip:port" once, for CLIENT LIST/INFO addr=/laddr=
    // and CLIENT KILL ADDR/LADDR. vibe's toString may throw / GC-allocate; it's a
    // one-time connect cost, copied into the conn's owned buffers.
    try
    {
        import std.socket : AddressFamily;

        if (tcp.localAddress.family == AddressFamily.UNIX)
        {
            // unix-socket clients have no peer name: both show "<path>:0"
            c.addr.put(cast(const(char)[]) gConfig.unixSocket);
            c.addr.put(":0");
            c.laddr.put(cast(const(char)[]) gConfig.unixSocket);
            c.laddr.put(":0");
        }
        else
        {
            auto ra = tcp.remoteAddress.toString();
            c.addr.put(cast(const(char)[]) ra);
            auto la = tcp.localAddress.toString();
            c.laddr.put(cast(const(char)[]) la);
        }
    }
    catch (Exception)
    {
    }
    c.connMs = nowMs(); // for CLIENT LIST age=/idle=
    c.lastActiveMs = c.connMs;
    {
        import core.atomic : atomicFetchAdd;

        c.id = atomicFetchAdd(gClientIds, 1) + 1;
    }
    // sharded: this connection reads/writes THIS thread's shard keyspace (DB-0-only);
    // unsharded: the classic 16-DB gDbs[0]. myKeyspace() reads tShard (thread-local),
    // so a conn served on shard-thread T binds to shard T's data.
    c.dbp = sharded() ? myKeyspace(0) : &gDbs[0]; // default keyspace (db 0)
    // ACL: start as the default user; a nopass default is authenticated at once,
    // a password-protected one (requirepass) must AUTH first. A DISABLED default
    // (`ACL SETUSER default off`) never pre-authenticates — new connections start
    // unauthenticated and get NOAUTH until they AUTH as another user.
    c.user = aclUser("default");
    c.authed = c.user is null || (c.user.enabled && c.user.nopass);
    c.sub.ctx = c; // connSink resolves ctx back to this Conn* (lives in the block)
    c.sub.sink = &connSink;
    c.shardSub.ctx = c;
    c.shardSub.sink = &connSink;
    registerConn(sc);
    scope (exit)
    {
        gPubSub.dropAll(&c.sub); // no further connSink after this
        gShardPubSub.dropAll(&c.shardSub);
        shutdownOutput(*c); // stops the writer fiber; the ring is freed by Conn.~this
        trackDisable(*c); // drop tracking registry membership
        unregisterMonitor(c);
        unregisterConn(c.id);
        if (c.pauseBlocked) // parked on the pause barrier at disconnect — un-count
        {
            import core.atomic : atomicOp;

            atomicOp!"-="(gBlockedClients, 1);
        }
        waitPurgeConn(c); // drop any lingering block-waiter entries (no dangling c)
        if (gCmdConn is c)
            gCmdConn = null;
        if (c.clusterProxy !is null)
        {
            import dreads.cluster : ClientProxy, proxyClose;

            proxyClose(cast(ClientProxy) c.clusterProxy);
            c.clusterProxy = null;
        }
        tlsTeardown(c, tcp); // close_notify + free on the owning thread
        // Close the socket LAST — after shutdownOutput has drained the output
        // queue. Closing earlier would make the writer see a disconnected socket
        // and silently drop the final reply (e.g. QUIT's +OK on a subscriber).
        closeQuiet(tcp);
        // sub/shardSub Dicts, oq ring and clientName are released by Conn.~this,
        // which runs when `sc`'s last strong ref drops (after every registry
        // unlink above, and after any outstanding cross-fiber lock releases) —
        // no manual free() here.
    }
    try
    {
        tcp.tcpNoDelay = true; // small RESP replies must not wait on Nagle
        c.wlock = new TaskMutex;
        bool keep = true;

        // `n` bytes are to be written; it may have no hard limit, a soft one is for what waits.
        void tooMuch(size_t n)
        {
            if (expect(n >= gOutFloor, false) && gConfig.outLimits[0].hard != 0
                    && n >= gConfig.outLimits[0].hard && outOver(c, n))
                throw new Exception("more than may wait for it");
        }

        // Write the accumulated reply buffer (shares the one ordered path with
        // pub/sub messages so a subscribe confirmation never trails a later message).
        // A tracking client's own-key invalidation is staged in pendingInval and
        // enqueued AFTER the reply, so the `invalidate` push always trails it.
        void flushOut()
        {
            if (outb.empty && c.pendingInval.empty)
                return;
            if (c.subMode)
            {
                if (!outb.empty)
                {
                    auto m = rcFromBytes(outb.data);
                    if (c.oq.push!true(m))
                        c.oqEvt.emit();
                    rcRelease(m);
                }
                if (!c.pendingInval.empty)
                {
                    auto pm = rcFromBytes(c.pendingInval.data);
                    outPush(c, pm);
                    rcRelease(pm);
                    c.pendingInval.clear();
                }
                c.totNetOut += outb.length;
                outb.clear();
                while (c.oq.own > OWN_MOST && !c.outCut && c.tcp.connected)
                {
                    immutable ec = c.oqRoom.emitCount;
                    if (c.oq.own > OWN_MOST)
                        c.oqRoom.wait(ec);
                }
                return;
            }
            tooMuch(outb.length);
            if (c.tls !is null)
                tlsSend(c, cast(const(ubyte)[]) outb.data);
            else
            {
                c.wlock.lock();
                scope (exit)
                    c.wlock.unlock();
                tcp.write(outb.data);
            }
            c.totNetOut += outb.length;
            outb.clear();
        }

        // Reap the chunk's shard hops (their replies come last, in order). A reply
        // that arrived as a block of its own goes to the socket from there,
        // behind what `outb` holds, instead of through `outb`.
        void reapShards()
        {
            if (c.subMode || !c.pendingInval.empty)
                return flushShardPending(*c, outb);
            bool gone;
            bool direct(scope const(ubyte)[] r) nothrow
            {
                if (gone)
                    return true; // keep reaping: the slots must go back
                try
                {
                    logBeforeReply(); // durable before the reply ships (`r` may be local)
                    flushOut();
                    tooMuch(r.length);
                    if (c.tls !is null)
                        tlsSend(c, r);
                    else
                    {
                        c.wlock.lock();
                        scope (exit)
                            c.wlock.unlock();
                        tcp.write(r);
                    }
                    c.totNetOut += r.length;
                }
                catch (Exception)
                    gone = true; // peer vanished: the next flushOut says so
                return true;
            }

            flushShardPending(*c, outb, &direct);
            if (gone)
                throw new Exception("peer vanished");
        }

        // Drop this connection's pause-park accounting (see gBlockedClients).
        void pauseUnblock()
        {
            if (c.pauseBlocked)
            {
                import core.atomic : atomicOp;

                c.pauseBlocked = false;
                atomicOp!"-="(gBlockedClients, 1);
            }
        }

        // Replay commands barriered during a CLIENT PAUSE by re-injecting them into
        // the NORMAL command pipeline (handleCommand's own gate). We do NOT clear the
        // pause here: each held command is re-evaluated by the gate, so if a pause is
        // still in force — a *stacked* one, or the window simply not expired yet — it
        // is re-buffered for the next round; only genuinely-lifted commands execute.
        // Stacked pauses thus reorganize themselves with no manual end-time juggling.
        // Snapshot-then-clear so the re-buffering (which appends to pausedBuf) can't
        // race the cursor walking it.
        void replayPaused()
        {
            pauseUnblock();
            // The window that barriered these commands has already lifted (this is
            // only ever called when gPauseUntilMs is 0 or elapsed). Clear it HARD
            // before the drain so the held commands run through a clean gate — and
            // set gReplaying so any CLIENT PAUSE that lands during the drain's IO
            // yields is DEFERRED (gPausePending) rather than re-barriering the very
            // commands it must follow. The deferred pause is applied after the drain.
            setPauseUntil(0);
            immutable outerReplay = !gReplaying; // nested replays shouldn't own the guard
            if (outerReplay)
                gReplaying = true;
            // per-connection scratch (handleCommand may yield to other fibers mid-
            // replay, so this must not be shared TLS)
            immutable outerChunk = c.inChunk;
            c.inChunk = true;
            scope (exit)
                c.inChunk = outerChunk;
            c.pauseReplayBuf.clear();
            c.pauseReplayBuf.append(c.pausedBuf.data);
            heldNoMore(*c);
            auto buf = c.pauseReplayBuf.data;
            size_t p = 0;
            while (keep && p < buf.length)
            {
                RVal cmd;
                immutable start = p;
                if (parseCommand(buf, p, arena, cmd) != ParseStatus.ok)
                    break;
                if (cmd.type == RType.Array && cmd.arr.length == 0)
                    continue;
                gRespProto = c.resp3 ? 3 : 2;
                c.totNetIn += p - start; // count request bytes at read (a blocked cmd still shows them)
                immutable replyPre = outb.length;
                c.replyCmdExempt = false;
                gCmdConn = c; // publish-to-self during this command trails its reply
                gImportSourceActive = c.importSource; // gate expired-key visits
                keep = handleApart(*c, cmd, buf[start .. p], outb, arena);
                gCmdConn = null;
                gImportSourceActive = false;
                postCommand(*c, outb, replyPre);
                if (gNotifyGate)
                    flushPendingNotify();
                flushTracking(c.id); // grouped invalidations for this command
                arena.reset();
            }
            if (c.shardPendCount > 0)
                reapShards();
            if (c.pendingCount > 0)
                flushPending(*c, outb);
            logBeforeReply();
            aofBeforeReply();
            flushOut();
            if (outerReplay)
            {
                gReplaying = false;
                // Apply a CLIENT PAUSE that arrived mid-drain, now that the held
                // commands have all run ahead of it (arrival order preserved).
                if (gPausePending)
                {
                    gPausePending = false;
                    setPauseUntil(gPausePendingEnd);
                    gPauseAll = gPausePendingAll;
                    gPauseIssuer = gPausePendingIssuer;
                    cast(void) gPauseEvt.emit();
                }
            }
        }

        scope (exit)
            heldNoMore(*c);
        while (keep && tcp.connected)
        {
            import core.time : msecs;
            import vibe.core.net : WaitForDataStatus;

            // (the pause may have ended amid what came together: what is held goes first)
            if (c.pausedBuf.length && (gPauseUntilMs == 0 || nowMs() >= gPauseUntilMs))
            {
                replayPaused();
                continue;
            }

            // No separate "park": the socket keeps draining even under a pause, so
            // a flooding client hits the overflow guard in handleCommand (a bounded
            // server-side buffer) instead of piling up in the kernel.
            //
            // Quiet-and-barriered special case: while THIS connection holds commands
            // barriered by an active window and the socket is momentarily idle, wait
            // on the pause event instead of the socket, so CLIENT UNPAUSE (which
            // emits it) wakes us AT ONCE to replay — "unpause replays, then resumes".
            // A short cap bounds the wait so a client that resumes flooding is drained
            // into the server-side buffer (and trips the overflow guard) promptly, and
            // so the window's own timeout still fires. On any wake we loop back: replay
            // if the window has lifted, otherwise drain whatever just arrived.
            if (gPauseUntilMs != 0 && c.pausedBuf.length && !tcp.dataAvailableForRead)
            {
                immutable now = nowMs();
                if (now < gPauseUntilMs)
                {
                    if (!c.pauseBlocked) // count this parked client as blocked (once)
                    {
                        import core.atomic : atomicOp;

                        c.pauseBlocked = true;
                        atomicOp!"+="(gBlockedClients, 1);
                    }
                    immutable rem = gPauseUntilMs - now;
                    immutable cap = rem < PAUSE_POLL_MS ? rem : PAUSE_POLL_MS;
                    immutable ec = gPauseEvt.emitCount;
                    cast(void) gPauseEvt.waitUninterruptible(msecs(cap), ec);
                }
                if (c.pausedBuf.length && (gPauseUntilMs == 0 || nowMs() >= gPauseUntilMs))
                    replayPaused();
                continue;
            }

            // Plain TCP skips the readiness wait: readDirect below waits AND
            // reads in one step, straight into inb (TLS and the
            // DREADS_DIRECT_READ=0 fallback keep vibe's buffered path).
            letOthers(c);
            immutable direct = c.tls is null && gDirectRead;
            immutable ws = direct ? WaitForDataStatus.dataAvailable : tcp.waitForDataEx();
            if (ws == WaitForDataStatus.noMoreData)
                break; // peer disconnected

            // Unbarrier BEFORE handling anything freshly arrived: the held commands
            // arrived earlier, so once the window has lifted (CLIENT UNPAUSE zeroed
            // it) they must replay ahead of this chunk to preserve arrival order.
            if (c.pausedBuf.length && (gPauseUntilMs == 0 || nowMs() >= gPauseUntilMs))
                replayPaused();

            if (ws == WaitForDataStatus.dataAvailable)
            {
                size_t n;
                if (direct)
                {
                    auto space = inb.freeSpace(READ_CHUNK);
                    // (what a big value left room for is not to be filled with small commands: they
                    // are all served before anybody else is)
                    if (space.length > READ_MOST && inb.length < READ_CHUNK)
                        space = space[0 .. READ_MOST];
                    n = readDirect(tcp, space);
                    if (n == 0)
                        break; // peer disconnected
                    inb.grow(n);
                }
                else if (c.tls is null)
                {
                    auto space = inb.freeSpace(READ_CHUNK);
                    n = tcp.read(space, IOMode.once);
                    if (n == 0)
                        break;
                    inb.grow(n);
                }
                else
                {
                    // cipher in → engine → plaintext lands in inb; the parser
                    // below sees exactly the plaintext stream. Handshake output
                    // produced by the feed goes straight back out.
                    auto cs = c.tlsCipherIn.freeSpace(READ_CHUNK);
                    n = tcp.read(cs, IOMode.once);
                    if (n == 0)
                        break;
                    immutable ok = c.tls.feed(cast(const(ubyte)[]) cs[0 .. n])
                        && c.tls.readPlain(inb);
                    tlsSend(c, null); // flush pending handshake cipher, no app data
                    if (!ok)
                        break; // fatal TLS error or close_notify
                }
                // ONE clock read per chunk, amortized over the whole pipeline
                // batch (a per-command gettimeofday was a real hit): primes the
                // coarse cache freezeClock() reads AND stamps activity (idle=).
                import dreads.det : refreshWall;

                c.lastActiveMs = refreshWall();
                c.inChunk = true;

                size_t pos = 0;
                // The pipeline walk starts once the chunk's first command is
                // parsed (a lone command — P1 — never walks): pfHash[j - 1] is
                // the hash of the chunk's command j.
                size_t pfN = 0, cmdNo = 0;
                bool walked = false;
                // THREADS policy: its own loop, out of line — none of its state
                // may weigh on this frame, nor its checks on this path
                if (gThreadsPolicy)
                    keep = serveThreadsChunk(c, inb, outb, arena, pos);
                else
                while (keep)
                {
                    RVal cmd;
                    size_t cmdStart = pos;
                    auto st = parseValue(inb.data, pos, arena, cmd);
                    if (st != ParseStatus.ok)
                    {
                        if (st == ParseStatus.quoted)
                        {
                            keep = typedCommand(*c, cmd, pos - cmdStart, outb, arena);
                            continue;
                        }
                        // Reclaim this parse's speculative allocations. The parser
                        // re-parses the whole buffer from scratch on the next read,
                        // so nothing allocated here is needed. Without this reset a
                        // slowloris feeding an incomplete multibulk (`*1000000\r\n`
                        // + trickle) grows the arena ~MAX_ARRAY RVals (~24MB) PER
                        // read — unbounded, unauthenticated OOM.
                        arena.reset();
                        if (st == ParseStatus.incomplete)
                            break;
                        if (st == ParseStatus.unbalanced)
                            repError(outb, "ERR Protocol error: unbalanced quotes in request");
                        else
                            repProtocolError(outb, inb.data[cmdStart .. $]);
                        keep = false;
                        break;
                    }
                    if (cmd.type == RType.Array && cmd.arr.length == 0)
                        continue; // blank inline line — Redis ignores it silently
                    gRespProto = c.resp3 ? 3 : 2; // reply encoding for this command
                    c.totNetIn += pos - cmdStart; // count request bytes at read (a blocked cmd still shows them)
                    immutable replyPre = outb.length;
                    c.replyCmdExempt = false;
                    gCmdConn = c; // publish-to-self during this command trails its reply
                    gImportSourceActive = c.importSource; // gate expired-key visits
                    if (!walked)
                    {
                        walked = true;
                        // deep pipelines only: the walk re-scans RESP (~140
                        // instr per command), which a short pipeline's overlap
                        // does not repay (A/B at P16: +120 instr/op, rate within
                        // noise); at P64 it is +40%
                        if (inb.data.length - pos >= BATCH_PREFETCH_MIN && gBatchPrefetch
                                && (!sharded() || c.lastChunkLocal))
                            pfN = (() @trusted => prefetchChunkKeys(inb.data[pos .. $], *c.dbp))();
                    }
                    // stage 2: the walk's slot prefetch for the command PF_AHEAD
                    // behind this one has landed by now, so its value's bytes
                    // (their own malloc'd line) are prefetched too
                    if (cmdNo + PF_AHEAD - 1 < pfN)
                        if (auto v = c.dbp.d.peekHome(tPfHash[cmdNo + PF_AHEAD - 1]))
                            if (v.type == ObjType.str)
                                v.str.prefetchBytes();
                    cmdNo++;
                    // (cmdStart <= pos <= inb.length: the parser went from the one to the other)
                    keep = handleCommand(*c, cmd, (() @trusted => inb.data.ptr[cmdStart .. pos])(), outb, arena);
                    gCmdConn = null;
                    gImportSourceActive = false;
                    postCommand(*c, outb, replyPre);
                    if (gNotifyGate)
                        flushPendingNotify(); // publish keyspace events the command queued
                    flushTracking(c.id); // grouped invalidations for this command
                    arena.reset();
                }
                c.lastChunkLocal = c.chunkHops == 0;
                c.chunkHops = 0;
                inb.consume(pos);
                // Reap the chunk's in-flight shard hops + pipelined writes (their
                // replies come last, in order) before flushing the batch to the client.
                if (c.shardPendCount > 0)
                    reapShards();
                if (c.pendingCount > 0)
                    flushPending(*c, outb);
                logBeforeReply();
                flushOut();
                c.inChunk = false;
            }
        }
    }
    catch (Exception)
    {
        // peer vanished mid read/write; just drop the connection
    }
    // NOTE: the socket is closed in the scope(exit) above, AFTER shutdownOutput
    // drains the output queue — so a final reply (QUIT's +OK on a subscriber) is
    // written before the close instead of being dropped against a dead socket.
}

/// A command that does not come from the loop of its policy.
private bool handleApart(ref Conn c, const ref RVal cmd, scope const(ubyte)[] raw, ref ByteBuffer outb, ref Arena arena) nothrow
{
    return gThreadsPolicy ? handleCommandThreads(c, cmd, raw, outb, arena) : handleCommand(c, cmd, raw, outb, arena);
}

/// What the loop above does with a command, for one typed as a line with quotes (apart from it: that loop is
/// what every command pays for). The last item of `cmd` is the same as RESP, which logs and shards get.
pragma(inline, false)
private bool typedCommand(ref Conn c, ref RVal cmd, size_t netIn, ref ByteBuffer outb, ref Arena arena) nothrow
{
    auto raw = cast(const(ubyte)[]) cmd.arr[$ - 1].str;
    cmd.arr = cmd.arr[0 .. $ - 1];
    gRespProto = c.resp3 ? 3 : 2;
    c.totNetIn += netIn;
    immutable replyPre = outb.length;
    c.replyCmdExempt = false;
    gCmdConn = &c;
    gImportSourceActive = c.importSource;
    immutable keep = handleApart(c, cmd, raw, outb, arena);
    gCmdConn = null;
    gImportSourceActive = false;
    postCommand(c, outb, replyPre);
    if (gNotifyGate)
        flushPendingNotify();
    flushTracking(c.id);
    arena.reset();
    return keep;
}

// True when `cmd` is a raft write that may be pipelined (fired without blocking
// and reaped later): replication configured, leader, and not inside a
// transaction. Everything else is a "flush point".
private bool isDeferrableWrite(ref Conn c, const ref RVal cmd) nothrow
{
    if (gReplicator is null || c.inMulti || c.inExec)
        return false;
    if (cmd.type != RType.Array || cmd.arr.length == 0)
        return false;
    auto name = cmd.arr[0].str;
    if (name.length == 0 || name.length > CMD_NAME_MAX)
        return false;
    char[CMD_NAME_MAX] nbuf = void;
    foreach (i, ch; name)
        nbuf[i] = ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch;
    return isWriteCommand(cast(string) nbuf[0 .. name.length]) && gReplicator.isLeader;
}

// Flush a connection's accumulated reply buffer to the socket BEFORE its fiber
// parks in a blocking command. The serve loop only flushes `outb` after the whole
// pipeline batch, but a parked block never returns to that flush — so replies to
// commands that PRECEDED the block in the same pipeline (e.g. the `:1` from the
// LPUSH in `LPUSH k v` + `BLPOP k 0`) would sit unsent while the client waits
// forever to read them. Send them now, then keep waiting on an empty buffer.
private void flushBeforeBlock(ref Conn c, ref ByteBuffer o) nothrow
{
    if (c.remoteBlock)
        return; // synthetic conn: `o` is the hop reply staging, nothing to flush
    if (c.inExec)
        return; // nothing waits in there, and `o` has a part of its reply: no message may come behind that
    if (o.empty && c.pendingInval.empty)
        return;
    try
    {
        if (c.subMode)
        {
            o.append(c.pendingInval.data); // (behind the replies)
            c.pendingInval.clear();
            auto m = rcFromBytes(o.data);
            if (c.oq.push!true(m))
                c.oqEvt.emit();
            rcRelease(m);
        }
        else if (c.tls !is null)
            tlsSend(&c, cast(const(ubyte)[]) o.data);
        else
        {
            c.wlock.lock();
            scope (exit)
                c.wlock.unlock();
            c.tcp.write(o.data);
        }
        c.totNetOut += o.length;
        o.clear();
    }
    catch (Exception)
    {
    }
}

// Reap every in-flight pipelined write, appending its reply in order (so the
// output stays in command order and a following read observes the writes).
private void flushPending(ref Conn c, ref ByteBuffer o) nothrow
{
    foreach (i; 0 .. c.pendingCount)
    {
        immutable h = cast(size_t) c.pendingWrites[i];
        immutable before = o.length;
        scope (exit)
            if (h & PENDING_MUTE)
                o.truncate(before);
        try
        {
            if (!gReplicator.awaitWrite(cast(void*)(h & ~PENDING_MUTE), o))
                repError(o, "READONLY You can't write against a read only replica.");
        }
        catch (Exception)
            repError(o, "ERR replication error");
    }
    c.pendingCount = 0;
}

/// Transaction control plus queueing, then the executor. rawCmd holds the
/// command's original RESP bytes for AOF logging and MULTI queueing.
/// Runs on a vibe worker thread (via `async`): try the plaintext against each
/// (isolated, immutable) Argon2/SHA-256 hash. Free function + immutable args so
/// vibe schedules it off the event loop.
private bool authVerifyJob(string pw, immutable(string)[] hashes) nothrow
{
    import dreads.authpw : verifyPassword;

    foreach (h; hashes)
        if (verifyPassword(pw, h))
            return true;
    return false;
}

// Log a change to server-wide state (users, persisted scripts) in shard 0's file,
// whatever shard the client is on: each file has its own order, and a user
// deleted through one shard must not come back from another one's. Waits until it
// is written.
private void logGlobal(scope const(ubyte)[] raw) nothrow
{
    import dreads.shard : tShard, acquireShardPending, releaseShardPending,
        shardEnqueue, shardWake, ShardMsg;

    if (gAofGroup) // threads policy: one file, appended through a partition's stage
    {
        partBegin(0);
        myAof().append(raw);
        partEnd(0);
        return;
    }
    if (!myAof().enabled)
        return;
    if (tShard == 0)
    {
        myAof().append(raw);
        return;
    }
    auto p = acquireShardPending();
    ByteBuffer hb; // STACK-local (shardEnqueue may yield under backpressure)
    hb.append(raw);
    shardEnqueue(0, hb.data, cast(void*) p, tShard, ShardMsg.aofGlobal);
    shardWake(0);
    while (!p.ready)
    {
        immutable ec = p.done.emitCount;
        if (p.ready)
            break;
        try
            p.done.wait(ec);
        catch (Exception)
        {
        }
    }
    releaseShardPending(p);
}

// --- Users (ACL) --------------------------------------------------------------
// Every thread has its own registry (dreads.acl). Changes are made by the main
// thread, one at a time: work out the user's new state, write it to the log, put it
// in the registry here and pass it on. The client is answered once all have it.

private bool tAclHome; // TLS: this is the main thread
private __gshared bool gAclFansOut; // the other shards are up, set by startShards
private __gshared ByteBuffer gAclBoot; // the users as they were then, for each shard
private bool tAclBusy; // (main thread) a change is under way: it may wait on raft
private LocalManualEvent tAclFree;

// A thread is a shard, or one of the threads policy: there tShard may be naming a
// partition, and messages between threads have rings of their own.
private uint aclThreads() nothrow
{
    import dreads.shard : gShardCount;

    return gThreadsPolicy ? gConfig.threads : gShardCount;
}

private void aclSend(uint to, scope const(ubyte)[] p, void* tag, ulong meta, ShardMsg k) nothrow
{
    import dreads.shard : shardEnqueue, shardWake;

    if (gThreadsPolicy)
    {
        TMsg t;
        switch (k)
        {
        case ShardMsg.aclRun: t = TMsg.aclRun; break;
        case ShardMsg.aclSet: t = TMsg.aclSet; break;
        case ShardMsg.aclLog: t = TMsg.aclLog; break;
        default: t = TMsg.reply;
        }
        threadSend(to, p, tag, meta, t);
        return;
    }
    shardEnqueue(to, p, tag, meta, k);
    shardWake(to);
}

// The receiving side of the three, on any thread.
private void aclMsg(ShardMsg k, scope const(ubyte)[] p, void* tag, ulong meta) nothrow @trusted
{
    if (k == ShardMsg.aclRun)
        runTask(&aclRunTask, p.idup, cast(uint) meta, cast(size_t) tag);
    else if (k == ShardMsg.aclLog)
        aclLogTake(p);
    else
    {
        if (p.length > 8)
            cast(void) aclInstallOwn(p[8 .. $], *cast(const(ulong)*) p.ptr);
        if (tag !is null)
            aclSend(cast(uint) meta, null, tag, 0, ShardMsg.reply);
    }
}

/// ACL SETUSER / DELUSER / LOG from any thread: reply in `o`.
private void aclChange(scope const(ubyte)[] raw, ref ByteBuffer o) nothrow
{
    import dreads.shard : tShard, acquireShardPending, releaseShardPending;

    immutable proto = gRespProto;
    if (tAclHome)
        aclChangeHere(raw, proto, o);
    else
    {
        auto p = acquireShardPending();
        ByteBuffer b; // on the stack: an enqueue may yield
        b.appendByte(cast(char) proto);
        b.append(raw);
        aclSend(0, b.data, cast(void*) p, gThreadsPolicy ? tThread : tShard, ShardMsg.aclRun);
        awaitShardPending(p);
        o.append(p.data);
        releaseShardPending(p);
    }
    gRespProto = proto; // it waited
}

// (main thread) An aclRun: in a fiber of its own, the drain must not wait.
private void aclRunTask(immutable(ubyte)[] msg, uint shard, size_t tag) nothrow
{
    ByteBuffer o;
    aclChangeHere(msg[1 .. $], msg[0], o);
    aclSend(shard, o.data, cast(void*) tag, 0, ShardMsg.reply);
}

private void aclChangeHere(scope const(ubyte)[] raw, int proto, ref ByteBuffer o) nothrow
{
    Arena arena;
    RVal cmd;
    size_t pos = 0;
    if (parseValue(raw, pos, arena, cmd) != ParseStatus.ok || cmd.arr.length < 2)
        return repError(o, "ERR invalid ACL command");
    if (eqICDebug(cmd.arr[1].str, "LOG"))
    {
        // what the others refused before this is behind them in the same queue
        if (gAclFansOut)
            aclEverywhere();
        gRespProto = proto;
        return aclLogCommand(cmd.arr, o);
    }
    immutable del = eqICDebug(cmd.arr[1].str, "DELUSER");
    if (cmd.arr.length < 3)
        return repError(o, del ? "ERR wrong number of arguments for 'acl|deluser' command"
                : "ERR wrong number of arguments for 'acl|setuser' command");
    if (!del)
        foreach (ch; cmd.arr[2].str)
            if (ch == ' ' || ch == '\0')
                return repError(o, "ERR Usernames can't contain spaces or null characters");
    // ACL mutations replicate; a follower can't accept them
    if (gReplicator !is null && !gReplicator.isLeader)
        return repError(o, "READONLY You can't write against a read only replica.");
    if (del)
        foreach (ref a; cmd.arr[2 .. $])
            if (a.str == "default")
                return repError(o, "ERR The 'default' user cannot be removed");

    while (tAclBusy)
        try
            tAclFree.wait();
        catch (Exception)
        {
        }
    tAclBusy = true;
    scope (exit)
    {
        tAclBusy = false;
        tAclFree.emit();
    }
    long gone = 0;
    ByteBuffer canon; // what everybody applies, and the log keeps
    if (del)
    {
        foreach (i, ref a; cmd.arr[2 .. $])
        {
            bool again = false;
            foreach (ref b; cmd.arr[2 .. 2 + i])
                again |= b.str == a.str;
            gone += !again && aclUser(a.str) !is null;
        }
        canon.append(raw);
    }
    else if (!aclNextState(cmd.arr, canon, o))
        return;

    if (gReplicator !is null)
    {
        import dreads.stream : nowMs;

        ByteBuffer ignored;
        try
        {
            // applied by the commit, on this node too (aclApplyLogged)
            if (!gReplicator.proposeWrite(canon.data, nowMs(), 0, ignored))
                return repError(o, "READONLY You can't write against a read only replica.");
        }
        catch (Exception)
            return repError(o, "ERR replication error");
    }
    else
    {
        if (gAofGroup)
        {
            logGlobal(canon.data);
            aofBeforeReply();
        }
        else if (myAof().enabled)
        {
            myAof().append(canon.data); // this thread's file has all the users
            myAof().flush();
        }
        aclInstall(canon.data);
    }
    if (gAclFansOut)
        aclEverywhere();
    if (del)
        repInt(o, gone);
    else
        repSimple(o, "OK");
}

// The whole definition of the user after these rules, hashed: a replay never runs
// the KDF. Works on a copy, so a bad rule changes nothing.
private bool aclNextState(scope const(RVal)[] arr, ref ByteBuffer canon, ref ByteBuffer o) nothrow
{
    auto u = aclNewUser(arr[2].str, 1); // never in the registry: the id is nobody's
    scope (exit)
        aclFreeUser(u);
    const(char)[] err;
    try
    {
        if (auto old = aclUser(arr[2].str))
        {
            ByteBuffer was;
            aclEncodeCanonicalSetuser(old, was);
            Arena a;
            RVal w;
            size_t pos = 0;
            if (parseValue(was.data, pos, a, w) == ParseStatus.ok)
                foreach (ref r; w.arr[3 .. $])
                    cast(void) aclApplyRule(u, r.str, err, true);
        }
        if (!aclApplyRules(u, arr[3 .. $], err))
        {
            repError(o, err); // "ERR Error in ACL SETUSER modifier…"
            return false;
        }
    }
    catch (Exception)
    {
        repError(o, "ERR ACL SETUSER failed to hash a password");
        return false;
    }
    aclEncodeCanonicalSetuser(u, canon);
    return true;
}

/// The command that makes `pass` the password of the user "default"; none lets everybody in.
private void passCommand(ref ByteBuffer b, scope const(char)[] pass) nothrow
{
    repArrayHeader(b, 5);
    foreach (w; ["ACL", "SETUSER", "default", "resetpass"])
        repBulk(b, w);
    if (pass.length == 0)
        return repBulk(b, "nopass");
    ByteBuffer rule;
    rule.appendByte('>');
    rule.append(pass);
    repBulk(b, cast(const(char)[]) rule.data);
}

/// The option `requirepass`, over whatever the log or a snapshot had for the user "default".
private void aclRequirePass() nothrow
{
    if (gConfig.requirePass.length == 0)
        return;
    ByteBuffer b, canon, e;
    passCommand(b, gConfig.requirePass);
    Arena arena;
    RVal cmd;
    size_t pos = 0;
    if (parseValue(b.data, pos, arena, cmd) != ParseStatus.ok || !aclNextState(cmd.arr, canon, e))
        assert(false, "requirepass could not be set"); // (not to go on without it)
    aclInstall(canon.data);
}

private bool gUsersOfSnapshot; // (main thread) while one is loaded: the users it has
private Dict!bool gSnapshotHas;

/// A raft snapshot has all the users: one that is not in it was deleted.
private void snapshotUsers(bool ended) nothrow
{
    import dreads.acl : aclEachUser, AclUser;

    gUsersOfSnapshot = !ended;
    if (!ended)
        return gSnapshotHas.clear();
    scope (exit)
        aclRequirePass();
    if (gSnapshotHas.length == 0) // (it came without users)
        return;
    ByteBuffer gone;
    size_t n = 0;
    cast(void) aclEachUser((AclUser* u) @nogc nothrow {
        if (u.name != "default" && gSnapshotHas.get(u.name) is null)
        {
            repBulk(gone, u.name);
            n++;
        }
        return 0;
    });
    gSnapshotHas.clear();
    if (n == 0)
        return;
    ByteBuffer b;
    repArrayHeader(b, n + 2);
    repBulk(b, "ACL");
    repBulk(b, "DELUSER");
    b.append(gone.data);
    aclInstall(b.data);
}

// From the log: a replay at boot, a raft commit, a snapshot.
private void aclApplyLogged(const(RVal)[] args) nothrow
{
    import dreads.alloc : gAllocShard, gDataSlot, setAllocShard;

    if (!tAclHome)
        return;
    if (gUsersOfSnapshot && args.length > 1)
        gSnapshotHas.set(args[1].str, true);
    ByteBuffer b;
    repArrayHeader(b, args.length + 1);
    repBulk(b, "ACL");
    foreach (ref a; args)
        repBulk(b, a.str);
    // a boot replay works for each shard in turn; the registry is this thread's
    immutable was = gAllocShard, wasData = gDataSlot;
    setAllocShard(0);
    aclInstall(b.data);
    gAllocShard = was;
    gDataSlot = wasData;
}

// (main thread) Put a canonical change in the registry and pass it on.
private void aclInstall(scope const(ubyte)[] canon) nothrow
{
    immutable id = aclInstallOwn(canon, 0);
    if (!gAclFansOut)
        return;
    foreach (uint s; 1 .. aclThreads())
    {
        ByteBuffer b; // on the stack: an enqueue may yield
        b.append((&id)[0 .. 1]);
        b.append(canon);
        aclSend(s, b.data, null, 0, ShardMsg.aclSet);
    }
}

// This thread's registry and connections. Returns the changed user's id.
private ulong aclInstallOwn(scope const(ubyte)[] canon, ulong id) nothrow
{
    scope (exit)
    {
        import dreads.mqtt : mqttRightsChanged;

        mqttRightsChanged(); // (the others ask before each message they hand out)
    }
    Arena arena;
    RVal cmd;
    size_t pos = 0;
    if (parseValue(canon, pos, arena, cmd) != ParseStatus.ok || cmd.arr.length < 3)
        return 0;
    if (auto u = aclApplyCanonical(cmd.arr[1 .. $], id))
    {
        // a channel permission change may revoke a live subscriber's active
        // subscriptions — disconnect those (pardon the rest)
        aclKillRevokedSubscribers(u);
        return u.id;
    }
    // users deleted: disconnect who was logged in as one of them
    Vector!ulong ids;
    snapshotConnIds(ids);
    foreach (cid; ids[])
    {
        auto s = connById(cid);
        if (s.isNull)
            continue;
        auto p = &s.get();
        if (p.user !is null && !p.deletesItself)
            foreach (ref a; cmd.arr[2 .. $])
                if (p.user.name == a.str)
                    killConn(p);
    }
    return 0;
}

// (main thread) Wait until every shard has what was passed on: the lanes are FIFO.
private void aclEverywhere() nothrow
{
    import dreads.shard : acquireShardPending, releaseShardPending;
    import dreads.alloc : MAX_SHARDS;

    ShardPending*[MAX_SHARDS] pend;
    foreach (uint s; 1 .. aclThreads())
    {
        pend[s] = acquireShardPending();
        aclSend(s, null, cast(void*) pend[s], 0, ShardMsg.aclSet);
    }
    foreach (uint s; 1 .. aclThreads())
    {
        awaitShardPending(pend[s]);
        releaseShardPending(pend[s]);
    }
}

// The registry for the shards about to start: [u64 id][u64 length][canonical]...
private void aclBootDump() nothrow
{
    gAclBoot.clear();
    cast(void) aclEachUser((AclUser* u) @nogc nothrow {
        ulong[2] head = [u.id, 0];
        immutable at = gAclBoot.length;
        gAclBoot.append(head[]);
        aclEncodeCanonicalSetuser(u, gAclBoot);
        *(() @trusted => cast(ulong*)(gAclBoot.data.ptr + at + 8))() = gAclBoot.length - at - 16;
        return 0;
    });
}

private void aclBootLoad() nothrow @trusted
{
    immutable active = gAclActive;
    auto d = gAclBoot.data;
    while (d.length >= 16)
    {
        ulong[2] head = void;
        (cast(ubyte*) head.ptr)[0 .. 16] = d[0 .. 16];
        cast(void) aclInstallOwn(d[16 .. 16 + cast(size_t) head[1]], head[0]);
        d = d[16 + cast(size_t) head[1] .. $];
    }
    if (!active) // only the default user: nothing to enforce yet
        gAclActive = false;
}

// A refused command, for the log the main thread keeps.
private bool aclLogSend(string reason, string ctx, scope const(char)[] obj,
        scope const(char)[] user, scope const(char)[] cinfo, long now) nothrow @nogc @trusted
{
    if (tAclHome || !gAclFansOut)
        return false;
    static size_t cut(size_t n) @nogc nothrow => n > 255 ? 255 : n; // the log keeps less
    // reason and ctx are literals: their addresses are good on any thread
    ulong[8] head = [cast(ulong) reason.ptr, reason.length, cast(ulong) ctx.ptr, ctx.length,
        cast(ulong) now, cut(obj.length), cut(user.length), cut(cinfo.length)];
    ubyte[64 + 3 * 255] m = void;
    m[0 .. 64] = (cast(ubyte*) head.ptr)[0 .. 64];
    size_t n = 64;
    const(char)[][3] parts = [obj, user, cinfo];
    foreach (t; parts)
    {
        m[n .. n + cut(t.length)] = cast(const(ubyte)[]) t[0 .. cut(t.length)];
        n += cut(t.length);
    }
    if (gThreadsPolicy && (tInPart || tOuter != 0))
        return true; // a send may yield, which nobody may do in there: not logged
    alias Send = void function(uint, scope const(ubyte)[], void*, ulong, ShardMsg) nothrow @nogc;
    (cast(Send)&aclSend)(0, m[0 .. n], null, 0, ShardMsg.aclLog);
    return true;
}

private void aclLogTake(scope const(ubyte)[] p) nothrow @trusted
{
    if (p.length < 64)
        return;
    ulong[8] h = void;
    (cast(ubyte*) h.ptr)[0 .. 64] = p[0 .. 64];
    auto t = cast(const(char)[]) p[64 .. $];
    aclLogAdd((cast(immutable(char)*) h[0])[0 .. h[1]], (cast(immutable(char)*) h[2])[0 .. h[3]],
            t[0 .. h[5]], t[h[5] .. h[5] + h[6]], t[h[5] + h[6] .. h[5] + h[6] + h[7]], cast(long) h[4]);
}

private void aclLogCommand(scope const(RVal)[] arr, ref ByteBuffer o) nothrow
{
    if (arr.length == 3 && eqICDebug(arr[2].str, "RESET"))
    {
        aclLogReset();
        repSimple(o, "OK");
        return;
    }
    if (arr.length > 3)
    {
        repError(o, "ERR unknown subcommand or wrong number of"
                ~ " arguments for 'LOG'. Try ACL HELP.");
        return;
    }
    long lim = 10; // Valkey's default entry count
    if (arr.length == 3 && !parseLong(arr[2].str, lim))
    {
        repError(o, "ERR value is not an integer or out of range");
        return;
    }
    immutable total = aclLogCount();
    size_t n = (lim < 0 || lim > total) ? total : cast(size_t) lim;
    import dreads.stream : nowMs;

    auto now = nowMs();
    repArrayHeader(o, n);
    static ByteBuffer ab; // TLS for age-seconds
    foreach (i; 0 .. n)
    {
        auto e = aclLogAt(i); // 0 = newest
        repMapHeader(o, 10);
        repBulk(o, "count");
        repInt(o, cast(long) e.count);
        repBulk(o, "reason");
        repBulk(o, e.reason);
        repBulk(o, "context");
        repBulk(o, e.ctx);
        repBulk(o, "object");
        repBulk(o, e.obj);
        repBulk(o, "username");
        repBulk(o, e.user);
        repBulk(o, "age-seconds");
        ab.clear();
        appendAge(ab, now - e.created);
        repBulk(o, cast(const(char)[]) ab.data);
        repBulk(o, "client-info");
        repBulk(o, e.cinfo);
        repBulk(o, "entry-id");
        repInt(o, cast(long) e.id);
        repBulk(o, "timestamp-created");
        repInt(o, e.created);
        repBulk(o, "timestamp-last-updated");
        repInt(o, e.updated);
    }
}

// Record a denied attempt in the ACL LOG with a minimal client-info (the suite
// greps `cmd=<name>`). Context is multi inside a transaction, else toplevel.
private void aclLogViolation(ref Conn c, string reason, scope const(char)[] obj,
        scope const(char)[] cmdName) nothrow
{
    import dreads.stream : nowMs;

    import core.stdc.stdio : snprintf;

    static ByteBuffer ci; // TLS
    ci.clear();
    char[24] idb = void;
    ci.append("id=");
    ci.append(idb[0 .. snprintf(idb.ptr, idb.length, "%llu", c.id)]);
    ci.append(" addr=");
    ci.append(c.addr.length ? cast(const(char)[]) c.addr[] : "?");
    ci.append(" name=");
    if (c.clientName.length)
        ci.append(c.clientName[]);
    // client-info reports the command the CLIENT issued, not the denied object:
    // inside EXEC that is "exec" (the queued command is only the LOG object).
    ci.append(" cmd=");
    ci.append(c.inExec ? "exec" : cmdName);
    // a denial while queuing (inMulti) OR while replaying (inExec) is a "multi"
    // context; only a plain toplevel command is "toplevel".
    aclLogAdd(reason, (c.inMulti || c.inExec) ? "multi" : "toplevel", obj,
            c.user !is null ? c.user.name : "default", cast(const(char)[]) ci.data, nowMs());
}

// Authenticate `c` as user `who` with `pass`. On success sets c.user/c.authed
// and returns true; on failure returns false (the caller emits the error) after
// logging the attempt. Shared by the AUTH command and the HELLO AUTH option.
// Argon2 verify runs on a vibe WORKER THREAD — never inline: the KDF is
// ~15-30 ms and would stall the single event loop (a DoS vector under a flood).
private bool authenticateConn(ref Conn c, scope const(char)[] who, scope const(char)[] pass) @trusted nothrow
{
    import dreads.stream : nowMs;

    auto u = aclUser(who);
    bool ok = false;
    if (u !is null && u.enabled)
    {
        if (u.nopass)
            ok = true;
        else
        {
            try
            {
                import vibe.core.concurrency : async;
                import dreads.acl : aclPasswordHashes;

                auto pw = pass.idup; // isolate for the worker thread
                auto hashes = aclPasswordHashes(u);
                ok = async(&authVerifyJob, pw, hashes).getResult();
            }
            catch (Exception)
                ok = false;
        }
    }
    // re-validate after yielding: the user may have been deleted/disabled
    u = aclUser(who);
    if (!ok || u is null || !u.enabled)
    {
        import core.stdc.stdio : snprintf;

        static ByteBuffer ai; // TLS
        ai.clear();
        char[24] idb = void;
        ai.append("id=");
        ai.append(idb[0 .. snprintf(idb.ptr, idb.length, "%llu", c.id)]);
        ai.append(" addr=");
        ai.append(c.addr.length ? cast(const(char)[]) c.addr[] : "?");
        ai.append(" cmd=auth");
        aclLogAdd("auth", c.inMulti ? "multi" : "toplevel", "AUTH", who,
                cast(const(char)[]) ai.data, nowMs());
        return false;
    }
    c.user = u;
    c.authed = true;
    return true;
}

// ACL enforcement — a single `command ∈ cap_set` test (plus key/channel/db),
// run only while ACL is in use. Returns true if the command is DENIED (having
// emitted the error reply and recorded the ACL LOG violation). Assumes the
// caller already checked `gAclActive && c.user !is null`. Runs at toplevel/queue
// time AND again on EXEC replay — a user's permissions may have been revoked
// after a command was queued, and Valkey re-checks at execution time.
private bool aclDenies(ref Conn c, const ref RVal cmd,
        scope const(char)[] name, ref ByteBuffer o) nothrow
{
    // An all-permissions, already-authed user (default/admin) can't be denied
    // anything — skip the per-command lookup entirely.
    if (c.authed && aclUnrestricted(c.user))
        return false;
    import dreads.acl : aclLogReason, aclTellRefusal, AclRefusal;

    char[CMD_NAME_MAX] lb = void;
    if (name.length > lb.length) // there is none so long
    {
        if (c.authed)
            aclTellRefusal(o, c.user, AclRefusal("unknown", name), cmd.arr);
        else
            repError(o, "NOAUTH Authentication required.");
        return true;
    }
    foreach (i, ch; name)
        lb[i] = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
    auto lname = cast(const(char)[]) lb[0 .. name.length];
    // Permission bit first: an authed user holding this command passes on a
    // single bitset test and short-circuits everything below — the hot path for
    // any real ACL user. `expect(..., false)`: in real traffic a client almost
    // never issues a command it lacks, so the deny path is cold.
    immutable cidx = aclCmdIndex(lname);
    static bool always(int i) @nogc nothrow
    {
        return i == cmdIx!"auth" || i == cmdIx!"hello" || i == cmdIx!"reset" || i == cmdIx!"quit";
    }

    if (!c.authed)
    {
        if (always(cidx))
            return false;
        statRejected(cidx);
        repError(o, "NOAUTH Authentication required.");
        return true;
    }
    const no = aclRefusal(c.user, cidx, lname, cmd.arr, c.dbp.db);
    if (expect(no.kind is null, true) || always(cidx) || no.whenRun && c.inMulti && !c.inExec)
        return false;
    statRejected(cidx);
    if (auto reason = aclLogReason(no.kind))
        aclLogViolation(c, reason, no.what, lname);
    aclTellRefusal(o, c.user, no, cmd.arr);
    return true;
}

// age-seconds as a float string ("0.001"), from a millisecond delta.
private void appendAge(ref ByteBuffer o, long ms) @nogc nothrow
{
    import core.stdc.stdio : snprintf;

    if (ms < 0)
        ms = 0;
    char[32] b = void;
    auto n = snprintf(b.ptr, b.length, "%.3f", cast(double) ms / 1000.0);
    if (n > 0)
        o.append(b[0 .. n]);
}

// Per-command CLIENT bookkeeping, run by the serve loop AFTER handleCommand
// returns (a command blocked in BLPOP completes only when handleCommand returns,
// so tot-cmds ticks at completion for free — no scope(exit) needed). tot-net-in is
// NOT here: input bytes are counted at read time by the serve loop, so a command
// blocked in BLPOP still shows its request bytes while parked (Redis does the same).
// Kept out of handleCommand: a try/finally there pessimizes the hot path.
// `replyPre` is outb.length captured before the command.
// NOTE: do NOT `pragma(inline, true)` this — force-inlining its @safe body into
// serveClient flips serveClient to inferred-@safe, which makes dmd @safe-check
// vibe's waitForDataEx and trips a latent @safe/@system bug in vibe-core 2.14.0.
// LDC inlines it on its own at -O, so the pragma bought nothing anyway.
private void postCommand(ref Conn c, ref ByteBuffer o, size_t replyPre) @nogc nothrow
{
    c.totCmds++;
    // CLIENT REPLY OFF/SKIP roll the reply back; the CLIENT REPLY command itself
    // latched replyCmdExempt so it is never suppressed. SKIP is one-shot.
    if (expect(c.replySkipNext || c.replyOff, false) && !c.replyCmdExempt)
    {
        if (c.replySkipNext)
        {
            o.truncate(replyPre);
            muteLastPending(c);
            c.replySkipNext = false;
        }
        else
        {
            o.truncate(replyPre);
            muteLastPending(c);
        }
    }
}

// The suppressed command's reply may still be on its way (from another shard, or
// from a raft commit). If one is pending the last one is its own: CLIENT REPLY
// itself reaps whatever came before, and under OFF everything since is mute.
pragma(inline, false)
private void muteLastPending(ref Conn c) @nogc nothrow @trusted
{
    if (c.shardPendCount > 0)
        (cast(ShardPending*) c.shardPends[c.shardPendCount - 1]).mute();
    if (c.pendingCount > 0)
        *cast(size_t*)&c.pendingWrites[c.pendingCount - 1] |= PENDING_MUTE;
}

// Set in a c.pendingWrites handle (a pointer): the client does not want the reply.
private enum size_t PENDING_MUTE = 1;

/// MULTI queue-time check: true if the command may be QUEUED; otherwise writes
/// the same error a plain call would get (unknown command / wrong arity) and
/// returns false. Arity comes from dreads.cmdarity (0 = unchecked).
private bool multiQueueable(int opcode, scope const(char)[] uname, scope const(char)[] lname,
        const ref RVal cmd, ref ByteBuffer o) nothrow
{
    import dreads.aclcat : cmdIx;
    import dreads.cmdarity : gCmdArity, UNIMPL;
    import dreads.commands : arityErr, unknownCmd;

    auto name = cmd.arr[0].str;
    immutable argc = cmd.arr.length;
    if (opcode < 0)
    {
        // dreads-native top-level commands that are not in the Valkey table
        if (uname == "RAFT" || uname == "TAP")
            return true;
        unknownCmd(o, name, cmd.arr[1 .. $]);
        return false;
    }
    if (gFormChecked.ofOp(opcode) && refusedForm(opcode, lname, cmd.arr, gConfig.clusterEnabled, true, o))
        return false;
    immutable a = gCmdArity[opcode];
    if (a == UNIMPL)
    {
        unknownCmd(o, name, cmd.arr[1 .. $]);
        return false;
    }
    if ((a > 0 && argc != a) || (a < 0 && argc < -a))
    {
        arityErr(o, lname);
        return false;
    }
    if (opcode == cmdIx!"save" || opcode == cmdIx!"shutdown")
    {
        repError(o, opcode == cmdIx!"save" ? "ERR Command 'save' not allowed inside a transaction"
                : "ERR Command 'shutdown' not allowed inside a transaction");
        return false;
    }
    if (opcode == cmdIx!"acl")
    {
        static immutable subs = ["WHOAMI", "DRYRUN", "GETUSER", "SETUSER", "DELUSER", "USERS",
            "LIST", "CAT", "GENPASS", "LOG", "HELP", "LOAD", "SAVE"];
        foreach (x; subs)
            if (eqICDebug(cmd.arr[1].str, x))
                return true;
        aclNoSuchSub(o, cmd.arr[1].str);
        return false;
    }
    return true;
}

/// Cluster mode: the command's keys are another node's; the client is told which.
private bool clusterMoved(int opcode, scope const(char)[] lname, const ref RVal cmd,
        ref ByteBuffer o) nothrow
{
    import dreads.cluster : redirectIfForeign;

    return gConfig.clusterEnabled && !gConfig.clusterProxy
        && redirectIfForeign(opcode, lname, cmd.arr, o);
}

/// MULTI, DISCARD and WATCH: a wrong number of arguments is an error like any other,
/// and dooms the transaction it is in.
private bool txArgsWrong(ref Conn c, int opcode, scope const(char)[] lname, size_t argc,
        ref ByteBuffer o) nothrow
{
    import dreads.cmdarity : gCmdArity;
    import dreads.commands : arityErr;

    immutable a = gCmdArity[opcode];
    if (a > 0 ? argc == a : argc >= -a)
        return false;
    arityErr(o, lname);
    c.multiDirty |= c.inMulti;
    return true;
}

// The bytes of a 1-8 byte token packed into a word, injective for a given
// length (two overlapping 4-byte loads from 4 up; first/middle/last below).
private ulong rawNameWord(scope const(char)[] s) @trusted pure nothrow @nogc
{
    auto p = cast(const(ubyte)*) s.ptr;
    immutable n = s.length;
    if (n >= 4)
        return *cast(const(uint)*) p | (cast(ulong)*cast(const(uint)*)(p + n - 4) << 32);
    return p[0] | (cast(ulong) p[n >> 1] << 8) | (cast(ulong) p[n - 1] << 16);
}

unittest
{
    assert(rawNameWord("GET") != rawNameWord("SET") && rawNameWord("GET") != rawNameWord("get"));
    assert(rawNameWord("GET") == rawNameWord("GET".idup) && rawNameWord("HGETALL") != rawNameWord("HGETALX"));
    assert(rawNameWord("ab") != rawNameWord("ba") && rawNameWord("INCRBY12") != rawNameWord("INCRBY21"));
}

// Commands the router keys by argument 1 alone (not multi-key, not a
// container): for these, the partition of arg[1] IS the command's partition.
// Built lazily from the router itself, so it can never disagree with it.
private __gshared bool[] gCmdFirstArgKeyTab;

@hotText
private @property const(bool)[] gCmdFirstArgKey() @trusted nothrow
{
    if (gCmdFirstArgKeyTab.length == 0)
    {
        import dreads.acl : commandRouteKeyIx, gCmdMultiKey;

        auto t = new bool[gCmdCats.length];
        RVal[3] probe;
        foreach (ref a; probe)
            a.type = RType.BulkString;
        probe[1].str = "k";
        probe[2].str = "v";
        foreach (i, cc; gCmdCats)
        {
            if (!gPureDispatch[i] || gCmdMultiKey[i] || gCmdIsContainer[i])
                continue;
            probe[0].str = cc.name;
            auto k = commandRouteKeyIx(cast(int) i, cc.name, probe[]);
            t[i] = k.ptr is probe[1].str.ptr;
        }
        gCmdFirstArgKeyTab = t;
    }
    return gCmdFirstArgKeyTab;
}

private __gshared byte gExpressLaneState; // 0 unknown, 1 on, 2 off (DREADS_EXPRESS_LANE=0), 3 off while every command is timed

@hotText
private @property bool gExpressLane() @trusted nothrow @nogc
{
    return gExpressLaneState == 1 || (gExpressLaneState == 0 && laneAsked());
}

pragma(inline, false)
private bool laneAsked() @trusted nothrow @nogc
{
    import core.stdc.stdlib : getenv;

    auto v = getenv("DREADS_EXPRESS_LANE");
    gExpressLaneState = (v !is null && v[0] == '0') ? 2 : 1;
    return gExpressLaneState == 1;
}

/// Which commands are timed, and which of them are told of, may have changed.
private void timingSettle() nothrow
{
    slowlogSettle();
    laneSettle();
}

/// Every second, on the main thread.
private void hotkeysOver() nothrow
{
    if (hotkeysTick())
        timingSettle();
}

/// (`gSlowEvery` or `gHotKeys` may have changed)
private void laneSettle() @trusted nothrow @nogc
{
    import dreads.commands : timeAll;

    immutable every = gSlowEvery || gHotKeys;
    cast(void) gExpressLane; // (known now)
    if (gExpressLaneState != 2)
        gExpressLaneState = every ? 3 : 1;
    timeAll(every);
    foreach (i, ref t; gTimedNow)
        t = every || gTimedHere[i];
}

// THE EXPRESS LANE. True when `cmd` is a pure data command AND every gate that
// handleCommandFull / executeCommand would act on is at rest, i.e. the full
// path would do nothing but reach runDataCommand. It keeps NO state of its
// own: it re-reads the very conditions the full path reads, so there is no
// flag to forget to update — but a NEW gate added to handleCommandFull or
// executeCommand on the way to runDataCommand MUST be required at rest here.
// The gates, in the full path's order:
//   handleCommandFull: tracking-redirect notice, pipelined raft writes to
//     reap, argument types, the name -> opcode resolution (here: only a repeat
//     of the connection's previous token, whose lastCmdBuf/opcode are already
//     right), the arg[1] stash (a pure command is never a container), CLIENT
//     PAUSE and the script hold (tSlowGate), ACL, the connection-command switch (pure => no case), MULTI.
//   executeCommand: sharding (routing, broadcasts, blocking hops, staged hops),
//     cluster, MONITOR, RESP2 subscribe mode, the server-command switch (pure
//     => no case), raft.
@hotText
private bool expressEligible(ref Conn c, const ref RVal cmd) nothrow @nogc
{
    // (shardPendCount is NOT a gate: staged hops only matter to a keyless
    // command, and the sharded lane hands those back to the full path)
    // (nearly always none of them: one jump for several)
    if (c.lastRawLen == 0 || (c.trackRedirBroken | c.inMulti) || (c.pendingCount | c.totalSubs) != 0)
        return false;
    if ((tSlowGate != 0) | gConfig.clusterEnabled | monitored() | (gReplicator !is null))
        return false;
    if (gAclActive && c.user !is null)
        return false;
    if (cmd.type != RType.Array || cmd.arr.length == 0)
        return false;
    foreach (ref a; cmd.arr)
        if (a.type != RType.BulkString) // (what the parser makes of an argument; the full path takes the others)
            return false;
    auto name = cmd.arr[0].str;
    // lastRawLen is 1-8 and its word non-zero whenever it is set
    if (name.length != c.lastRawLen || rawNameWord(name) != c.lastRawW)
        return false;
    return c.lastOpcode >= 0 && gPureDispatch.ofOp(c.lastOpcode) && gExpressLane;
}

// The express lane's table assumptions: a pure command is never a container
// (so its arg[1] is never stashed), never a broadcast and never a blocking hop.
unittest
{
    foreach (i, cc; gCmdCats)
        if (gPureDispatch[i])
        {
            assert(!gCmdIsContainer[i], cc.name);
            assert(!gCmdBlockingHop[i], cc.name);
            assert(broadcastKindOf(cast(int) i) == BroadcastKind.none, cc.name);
            assert(cc.name.length <= CMD_NAME_MAX, cc.name);
        }
}

@hotText
private bool handleCommand(ref Conn c, const ref RVal cmd, scope const(ubyte)[] rawCmd,
        ref ByteBuffer o, ref Arena arena) nothrow
{
    if (expressEligible(c, cmd))
    {
        if (!sharded())
        {
            c.lastArgLen = 0; // what the full path records for a non-container
            return runDataCommand(c, cmd, rawCmd, o, arena, c.lastOpcode);
        }
        // SHARDED lane: route by the key, exactly as executeCommand's routing
        // block does. A keyed pure command goes to its owner (hop), into an
        // ordered ready slot (ours, hops ahead) or straight to the data tail
        // (ours, nothing ahead). Keyless / cross-slot: the full path decides.
        import dreads.shard : tShard;

        immutable owner = shardOwnerOf(cmd, c.lastOpcode,
                cast(const(char)[]) c.lastCmdBuf[0 .. c.lastCmdLen]);
        if (owner >= 0)
        {
            c.lastArgLen = 0;
            if (cast(uint) owner != tShard)
            {
                shardFire(c, owner, c.lastOpcode, cast(uint) c.dbp.db, cmd, rawCmd, o);
                return true;
            }
            if (c.shardPendCount > 0)
            {
                return shardLocalOrdered(c, cmd, rawCmd, o, arena, c.lastOpcode);
            }
            return runDataCommand(c, cmd, rawCmd, o, arena, c.lastOpcode);
        }
    }
    return handleCommandFull(c, cmd, rawCmd, o, arena);
}

/// Those that run on the connection's thread and call others. (dispatch times the rest: where the keys are.)
private immutable bool[gCmdCats.length] gTimedHere = () {
    bool[gCmdCats.length] t;
    foreach (i, c; gCmdCats)
        foreach (name; ["eval", "evalsha", "eval_ro", "evalsha_ro", "fcall", "fcall_ro", "debug"])
            t[i] |= c.name == name;
    return t;
}();

private __gshared bool[gCmdCats.length] gTimedNow = gTimedHere; // or all (see laneSettle)

pragma(inline, false)
private bool handleTimed(ref Conn c, const ref RVal cmd, scope const(ubyte)[] rawCmd, ref ByteBuffer o,
        ref Arena arena, int op, scope const(char)[] execs = null) nothrow // execs: its name, if EXEC runs it
{
    import dreads.aclcat : cmdIx;

    c.timing = true;
    scope (exit)
        c.timing = false;
    immutable own = gTimedHere[op], pend = c.shardPendCount, multi = c.inMulti && execs is null;
    immutable from = ticks(), at = o.length;
    tNoted = null;
    immutable keep = execs is null ? handleCommandFull(c, cmd, rawCmd, o, arena)
        : executeCommand(c, cmd, rawCmd, o, arena, op, execs);
    immutable took = ticks() - from;
    // (not what only queued, waited, went to another shard, or was timed there; nor EXEC: what it ran is noted)
    if (took > gSlowTicks && !gCmdBlockingHop.ofOp(op) && op != cmdIx!"exec" && !(multi && !gAnsweredHere.ofOp(op))
            && c.shardPendCount <= pend && tNoted !is cmd.arr.ptr
            && op != cmdIx!"slowlog" && op != cmdIx!"commandlog" && (own || !sharded() || gAnsweredHere.ofOp(op) || !gUnitCmd[op]))
    {
        slowlogNote(cmd.arr, took, c.addr[], c.clientName[]);
        if (own || gReplicator is null || !cmdWriteByIdx(op) && !raftLogsByIdx(op)) // (others are told of when the log has them)
            hotkeysNote(cmd.arr, took, o.length > at ? o.length - at : 0);
    }
    return keep;
}

private Conn* tSending; // TLS: whose staged commands run in inlineEnqueue

private const(RVal)* tNoted; // TLS: the last one that dispatch found slow

/// See dreads.commands.gSlowHook.
private void slowHere(const(RVal)[] cmd, ulong took, size_t answered) nothrow
{
    import dreads.notify : gNotifyDb;
    import dreads.obj : AMQP_SLOT;

    if (gNotifyDb < AMQP_SLOT) // (not in the database of a skin)
        hotkeysNote(cmd, took, answered);
    tNoted = cmd.ptr;
    auto c = tInDrain ? null : tSending !is null ? tSending : gCmdConn;
    if (c is null || c !is tSending && !c.inExec && (c.lastOpcode < 0 || !isWord(cmd[0].str, gCmdCats[c.lastOpcode].name)))
        slowlogNote(cmd, took, null, null);
    else
        slowlogNote(cmd, took, c.addr[], c.clientName[]);
}

// A command owned by THIS shard while cross-shard replies sit ahead of it in
// the pipeline: execute into an ordered ready slot instead of `o`, so it keeps
// its pipeline position. It runs the SAME data tail as a local command with
// nothing ahead (runDataCommand: maxmemory, stats, WATCH epoch, blocker
// wakes, AOF, tracking) — only the reply's destination differs. A bare
// dispatch here lost every such write from the AOF.
private bool shardLocalOrdered(ref Conn c, const ref RVal cmd, scope const(ubyte)[] rawCmd,
        ref ByteBuffer o, ref Arena arena, int opcode) nothrow
{
    import dreads.shard : acquireShardPending;

    auto p = acquireShardPending();
    immutable keep = runDataCommand(c, cmd, rawCmd, p.local, arena, opcode);
    p.ready = true;
    if (c.shardPendCount == PIPELINE_CAP)
        flushShardPending(c, o);
    c.shardPends[c.shardPendCount++] = cast(void*) p;
    return keep;
}

// What was written to `o` from `at` on answers a command that came after ones
// whose replies are still on their way: give it a place behind them.
private void behindPending(ref Conn c, ref ByteBuffer o, size_t at) nothrow
{
    import dreads.shard : acquireShardPending;

    auto p = acquireShardPending();
    p.local.append(o.data[at .. $]);
    o.truncate(at);
    p.ready = true;
    if (c.shardPendCount == PIPELINE_CAP)
        flushShardPending(c, o);
    c.shardPends[c.shardPendCount++] = cast(void*) p;
}

// opcode -> has a case in handleCommandFull's own switch, before the routing.
private immutable bool[gCmdCats.length] gAnsweredHere = () {
    bool[gCmdCats.length] t;
    foreach (i, c; gCmdCats)
        foreach (name; ["select", "multi", "discard", "watch", "unwatch", "exec",
                "acl", "auth", "readonly", "readwrite", "reset", "publish"])
            if (c.name == name)
                t[i] = true;
    return t;
}();

private bool isScriptOp(int opcode) nothrow @nogc pure @safe
{
    import dreads.aclcat : cmdIx;

    return opcode == cmdIx!"eval" || opcode == cmdIx!"evalsha" || opcode == cmdIx!"eval_ro"
        || opcode == cmdIx!"evalsha_ro" || opcode == cmdIx!"fcall" || opcode == cmdIx!"fcall_ro";
}

// Wait while a script holds this shard, unless the command cannot see or touch
// the script's keys: it belongs to another shard, only queues (MULTI), or is one
// of the few that must keep answering (SCRIPT KILL above all). Another script
// queues at the Lua thread, which runs one at a time.
private void scriptGate(ref Conn c, const ref RVal cmd, int opcode,
        scope const(char)[] lname) nothrow
{
    import dreads.aclcat : cmdIx;
    import dreads.shard : tShard;

    if (c.inMulti && opcode != cmdIx!"exec")
        return;
    switch (opcode)
    {
    case cmdIx!"script", cmdIx!"function", cmdIx!"client", cmdIx!"ping", cmdIx!"echo",
            cmdIx!"time", cmdIx!"info", cmdIx!"hello", cmdIx!"auth", cmdIx!"quit",
            cmdIx!"command", cmdIx!"shutdown":
        return;
    default:
        if (isScriptOp(opcode))
            return;
    }
    if (sharded() && opcode >= 0 && opcode != cmdIx!"exec")
    {
        immutable owner = shardOwnerOf(cmd, opcode, lname);
        if (owner >= 0 && cast(uint) owner != tShard)
            return;
    }
    scriptHoldWait();
    afterWait(c);
}

/// Sends a write to the raft log's shard: `alone`, and waits for its reply, or with
/// the connection's other writes, the replies read at the next flush.
pragma(inline, false)
private void raftWriteStage(ref Conn c, scope const(ubyte)[] rawCmd, bool alone, ref ByteBuffer o) nothrow
{
    if (c.shardPendCount == PIPELINE_CAP || (c.shardPendCount > 0 && (alone || !c.raftStaged)))
    {
        flushShardPending(c, o);
        afterWait(c);
    }
    if (alone)
        return raftWriteViaHop(rawCmd, cast(ushort) c.dbp.db, o, false, raftWriter(c));
    c.shardPends[c.shardPendCount++] = raftWriteSend(rawCmd, cast(ushort) c.dbp.db, false, raftWriter(c));
    c.shardTouch |= 1; // woken once, at the flush
    c.raftStaged = true;
}

/// The writes in flight through the raft log, answered in order.
pragma(inline, false)
private void flushRaftWrites(ref Conn c, ref ByteBuffer o) nothrow
{
    if (c.pendingCount > 0)
        flushPending(c, o);
    if (c.raftStaged)
        flushShardPending(c, o);
    afterWait(c);
}

/// Other fibers ran: put this command's thread-local context back.
private void afterWait(ref Conn c) nothrow
{
    gRespProto = c.resp3 ? 3 : 2;
    gCmdConn = &c;
    gImportSourceActive = c.importSource;
}

/// The commands about the connection itself, or the users: at once, or by EXEC when
/// their turn in the transaction comes. False: the connection is to be closed.
pragma(inline, false)
private bool connCommand(ref Conn c, const ref RVal cmd, scope const(ubyte)[] rawCmd, int opcode,
        ref ByteBuffer o) nothrow
{
    if (gFormChecked.ofOp(opcode) && refusedForm(opcode, gCmdCats[opcode].name, cmd.arr, gConfig.clusterEnabled, false, o))
        return true;
    char[12] ub = void;
    auto cname = gCmdCats[opcode].name;
    foreach (i, ch; cname)
        ub[i] = ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch;
    switch (ub[0 .. cname.length])
    {
    case "SELECT":
        {
            // per-connection database switch — pure connection state, like HELLO
            long n = -1;
            if (cmd.arr.length != 2)
                repError(o, "ERR wrong number of arguments for 'select' command");
            else if (!parseLong(cmd.arr[1].str, n))
                repError(o, "ERR value is not an integer or out of range");
            else if (n < 0 || n >= RESP_DBS) // skin dbs are not selectable
                repError(o, "ERR DB index is out of range");
            else if (sharded())
            {
                // per-shard 16 DBs: SELECT picks the db WITHIN this shard's own
                // partition — never touches another thread's keyspace.
                c.dbp = myKeyspace(cast(uint) n);
                repSimple(o, "OK");
            }
            else
            {
                c.dbp = &gDbs[cast(size_t) n];
                repSimple(o, "OK");
            }
            return true;
        }
    case "UNWATCH":
        c.unwatch();
        repSimple(o, "OK");
        return true;
    case "ACL":
        {
            if (cmd.arr.length < 2)
            {
                repError(o, "ERR wrong number of arguments for 'acl' command");
                return true;
            }
            auto sub = cmd.arr[1].str;
            char[12] sbuf = void;
            const(char)[] su = sub;
            if (sub.length <= sbuf.length)
            {
                foreach (i, ch; sub)
                    sbuf[i] = (ch >= 'a' && ch <= 'z') ? cast(char)(ch - 32) : ch;
                su = sbuf[0 .. sub.length];
            }
            switch (su)
            {
            case "WHOAMI":
                if (cmd.arr.length != 2)
                {
                    repError(o, "ERR wrong number of arguments for 'acl|whoami' command");
                    return true;
                }
                repBulk(o, c.user !is null ? c.user.name : "default");
                return true;
            case "DRYRUN":
                {
                    // ACL DRYRUN <user> <command> [args...] — run the same
                    // command/key/channel check without executing, reply +OK or
                    // the verbose reason (a bulk string, not an error).
                    if (cmd.arr.length < 4)
                    {
                        repError(o,
                            "ERR wrong number of arguments for 'acl|dryrun' command");
                        return true;
                    }
                    auto du = aclUser(cmd.arr[2].str);
                    static ByteBuffer de; // TLS
                    if (du is null)
                    {
                        de.clear();
                        de.append("ERR User '");
                        de.append(cmd.arr[2].str);
                        de.append("' not found");
                        repError(o, cast(const(char)[]) de.data);
                        return true;
                    }
                    auto targ = cmd.arr[3 .. $]; // target command + its args
                    auto tname = targ[0].str;
                    char[32] tlb = void;
                    if (tname.length > tlb.length)
                    {
                        repError(o, "ERR Command not found");
                        return true;
                    }
                    foreach (i, ch; tname)
                        tlb[i] = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
                    auto tlname = cast(const(char)[]) tlb[0 .. tname.length];
                    immutable tci = aclCmdIndex(tlname);
                    if (tci < 0)
                    {
                        de.clear();
                        de.append("ERR Command '");
                        de.append(tname);
                        de.append("' not found");
                        repError(o, cast(const(char)[]) de.data);
                        return true;
                    }
                    import dreads.cmdarity : gCmdArity;
                    import dreads.commands : arityErr;

                    immutable arity = gCmdArity[tci];
                    if (arity > 0 && targ.length != arity || arity < 0 && targ.length < -arity)
                    {
                        arityErr(o, tlname);
                        return true;
                    }
                    char[32] dsb = void;
                    de.clear();
                    if (targ.length >= 2 && aclIsContainer(tlname))
                    {
                        bool known = targ[1].str.length <= dsb.length;
                        if (known)
                        {
                            foreach (i, ch; targ[1].str)
                                dsb[i] = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
                            known = aclSubExists(tlname, dsb[0 .. targ[1].str.length]);
                        }
                        if (!known)
                        {
                            de.append("ERR Command '");
                            de.append(tname);
                            de.append("' not found");
                            repError(o, cast(const(char)[]) de.data);
                            return true;
                        }
                    }
                    const no = aclRefusal(du, tlname, targ, c.dbp.db);
                    import dreads.aclcat : cmdIx;

                    if (no.kind !is null && tci != cmdIx!"auth" && tci != cmdIx!"hello" && tci != cmdIx!"quit" && tci != cmdIx!"reset") // (for everybody)
                    {
                        de.append("User ");
                        de.append(du.name);
                        de.append(no.kind == "command" ? " has no permissions to run the '" : " has no permissions to access the '");
                        de.append(no.what);
                        de.append("' ");
                        de.append(no.whenRun ? "pattern" : no.kind);
                        repBulk(o, cast(const(char)[]) de.data);
                        return true;
                    }
                    repSimple(o, "OK");
                    return true;
                }
            case "GETUSER":
                {
                    if (cmd.arr.length != 3)
                    {
                        repError(o, "ERR wrong number of arguments for 'acl|getuser' command");
                        return true;
                    }
                    auto u = aclUser(cmd.arr[2].str);
                    if (u is null)
                    {
                        repNullBulk(o); // Valkey addReplyNull for an unknown user
                        return true;
                    }
                    static ByteBuffer db; // TLS scratch for describe strings
                    immutable someDbs = aclDbToken(u, db); // (Redis has no such rule: said only of who has it)
                    repMapHeader(o, 6 + someDbs);
                    if (someDbs)
                    {
                        repBulk(o, "databases");
                        repBulk(o, cast(const(char)[]) db.data);
                    }
                    repBulk(o, "flags");
                    repSetHeader(o, 1 + (u.nopass ? 1 : 0));
                    repBulk(o, u.enabled ? "on" : "off");
                    if (u.nopass)
                        repBulk(o, "nopass");
                    repBulk(o, "passwords");
                    repArrayHeader(o, u.passwords.length);
                    foreach (i; 0 .. u.passwords.length)
                        repBulk(o, u.passwords[i]);
                    static void perm(const(AclUser)* u, ref ByteBuffer db, ref ByteBuffer o) nothrow @nogc
                    {
                        repBulk(o, "commands");
                        db.clear();
                        aclDescribeCommands(u, db);
                        repBulk(o, cast(const(char)[]) db.data);
                        repBulk(o, "keys");
                        db.clear();
                        aclDescribeKeys(u, db);
                        repBulk(o, cast(const(char)[]) db.data);
                        repBulk(o, "channels");
                        db.clear();
                        aclDescribeChannels(u, db);
                        repBulk(o, cast(const(char)[]) db.data);
                    }

                    perm(u, db, o);
                    repBulk(o, "selectors");
                    repArrayHeader(o, u.selectors.length);
                    foreach (i; 0 .. u.selectors.length)
                    {
                        auto sel = u.selectors[i];
                        immutable some = aclDbToken(sel, db);
                        repMapHeader(o, 3 + some);
                        if (some)
                        {
                            repBulk(o, "databases");
                            repBulk(o, cast(const(char)[]) db.data);
                        }
                        perm(sel, db, o);
                    }
                    return true;
                }
            case "SETUSER":
                aclChange(rawCmd, o);
                return true;
            case "DELUSER":
                {
                    // a client authed as a to-be-deleted user is disconnected after
                    // this reply (Valkey behaviour); the others, by aclInstall
                    if (c.authed && c.user !is null)
                        foreach (ref a; cmd.arr[2 .. $])
                            if (a.str == c.user.name)
                                c.deletesItself = true;
                    immutable at = o.length;
                    aclChange(rawCmd, o);
                    if (c.deletesItself && o.data[at] != '-')
                    {
                        c.authed = false;
                        return false; // close the connection after the reply flushes
                    }
                    c.deletesItself = false;
                    return true;
                }
            case "USERS":
                {
                    size_t n = 0;
                    aclEachUser((AclUser* u) @nogc nothrow { n++; return 0; });
                    repArrayHeader(o, n);
                    aclEachUser((AclUser* u) @nogc nothrow {
                        repBulk(o, u.name);
                        return 0;
                    });
                    return true;
                }
            case "LIST":
                {
                    // config-file format per user: "user <name> <flags> <keys>
                    // <channels> <commands>" (matches Valkey ACLDescribeUser order)
                    size_t n = 0;
                    aclEachUser((AclUser* u) @nogc nothrow { n++; return 0; });
                    repArrayHeader(o, n);
                    static ByteBuffer lb; // TLS
                    aclEachUser((AclUser* u) @nogc nothrow {
                        lb.clear();
                        lb.append("user ");
                        lb.append(u.name);
                        lb.append(u.enabled ? " on" : " off");
                        if (u.nopass)
                            lb.append(" nopass");
                        foreach (i; 0 .. u.passwords.length)
                        {
                            lb.append(" #");
                            lb.append(u.passwords[i]);
                        }
                        lb.append(" ");
                        aclDescribePerm(u, lb);
                        foreach (i; 0 .. u.selectors.length)
                        {
                            lb.append(" (");
                            aclDescribePerm(u.selectors[i], lb);
                            lb.append(")");
                        }
                        repBulk(o, cast(const(char)[]) lb.data);
                        return 0;
                    });
                    return true;
                }
            case "CAT":
                {
                    if (cmd.arr.length == 2) // no arg: list the categories
                    {
                        repArrayHeader(o, aclCatNames.length);
                        foreach (nm; aclCatNames)
                            repBulk(o, nm);
                        return true;
                    }
                    if (cmd.arr.length == 3) // one arg: list the category's members
                    {
                        import dreads.aclcat : aclCatBit, gCmdCats;
                        import dreads.aclsub : gSubCmds;

                        auto cn = cmd.arr[2].str;
                        char[32] clb = void;
                        uint bit = 0;
                        if (cn.length <= clb.length)
                        {
                            foreach (i, ch; cn)
                                clb[i] = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
                            bit = aclCatBit(clb[0 .. cn.length]);
                        }
                        if (bit == 0)
                        {
                            static ByteBuffer ce; // TLS
                            ce.clear();
                            ce.append("ERR Unknown category '");
                            ce.append(cn.length > 128 ? cn[0 .. 128] : cn);
                            ce.append("'");
                            repError(o, cast(const(char)[]) ce.data);
                            return true;
                        }
                        size_t n = 0;
                        foreach (ref cc; gCmdCats)
                            if (cc.cats & bit)
                                n++;
                        foreach (ref sc; gSubCmds)
                            if (sc.cats & bit)
                                n++;
                        repArrayHeader(o, n);
                        foreach (ref cc; gCmdCats)
                            if (cc.cats & bit)
                                repBulk(o, cc.name);
                        static ByteBuffer sb; // TLS: assemble "container|sub"
                        foreach (ref sc; gSubCmds)
                            if (sc.cats & bit)
                            {
                                sb.clear();
                                sb.append(sc.container);
                                sb.append("|");
                                sb.append(sc.sub);
                                repBulk(o, cast(const(char)[]) sb.data);
                            }
                        return true;
                    }
                    repUnknownSubcommand(o, "ACL", "CAT"); // too many args
                    return true;
                }
            case "GENPASS":
                {
                    import dreads.rand : nextRand;

                    long bits = 256;
                    if (cmd.arr.length >= 3 && !parseLong(cmd.arr[2].str, bits))
                    {
                        repError(o, "ERR value is not an integer or out of range");
                        return true;
                    }
                    if (bits <= 0 || bits > 4096)
                    {
                        repError(o, "ERR ACL GENPASS argument must be the number"
                                ~ " of bits for the output password, a positive number up to 4096");
                        return true;
                    }
                    auto nchars = cast(size_t)((bits + 3) / 4);
                    static immutable hexd = "0123456789abcdef";
                    char[1024] hb = void;
                    foreach (i; 0 .. nchars)
                        hb[i] = hexd[nextRand() & 0xf];
                    repBulk(o, hb[0 .. nchars]);
                    return true;
                }
            case "LOG":
                {
                    aclChange(rawCmd, o);
                    return true;
                }
            case "HELP":
                if (cmd.arr.length > 2)
                {
                    repError(o, "ERR unknown subcommand or wrong number of"
                            ~ " arguments for 'acl|help' command");
                    return true;
                }
                repHelp!"ACL"(o);
                return true;
            case "LOAD":
            case "SAVE":
                // dreads has no ACL file — users persist through the AOF/raft log
                // (ACL SETUSER/DELUSER are logged), not an aclfile. Match Valkey's
                // "no aclfile configured" error.
                repError(o, "ERR This instance is not configured to use an ACL"
                        ~ " file. You may want to specify users via the ACL"
                        ~ " SETUSER command and then issue a CONFIG REWRITE"
                        ~ " (assuming you have a configuration file set) in order"
                        ~ " to store users in the configuration.");
                return true;
            default:
                aclNoSuchSub(o, sub);
                return true;
            }
        }
    case "AUTH":
        {
            const(char)[] who, pass;
            if (cmd.arr.length == 2)
            {
                // AUTH <pass> — the default user; if it has no password set,
                // Redis returns the classic hint rather than WRONGPASS
                auto def = aclUser("default");
                if (def !is null && def.nopass)
                {
                    repError(o, "ERR AUTH <password> called without any password configured for the default user."
                            ~ " Are you sure your configuration is correct?");
                    return true;
                }
                who = "default";
                pass = cmd.arr[1].str;
            }
            else if (cmd.arr.length == 3)
            {
                who = cmd.arr[1].str;
                pass = cmd.arr[2].str;
            }
            else
            {
                repError(o, cmd.arr.length > 3 ? "ERR syntax error"
                        : "ERR wrong number of arguments for 'auth' command");
                return true;
            }
            // getResult() (inside authenticateConn) yields this fiber; the loop
            // keeps serving other clients until the Argon2 worker signals.
            if (!authenticateConn(c, who, pass))
            {
                repError(o, "WRONGPASS invalid username-password pair or user is disabled.");
                return true;
            }
            repSimple(o, "OK");
            return true;
        }
    case "READONLY":
        c.readonlyFlag = true; // cluster read-only mode (flags=r); no-op otherwise
        repSimple(o, "OK");
        return true;
    case "READWRITE":
        c.readonlyFlag = false;
        repSimple(o, "OK");
        return true;
    default:
        assert(false, "not in gConnCommand");
    }
}

// The opcodes connCommand serves.
private immutable bool[gCmdCats.length] gConnCommand = () {
    bool[gCmdCats.length] t;
    foreach (i, c; gCmdCats)
        foreach (name; ["select", "unwatch", "acl", "auth", "readonly", "readwrite"])
            if (c.name == name)
                t[i] = true;
    return t;
}();

private void aclNoSuchSub(ref ByteBuffer o, scope const(char)[] sub) nothrow
{
    static ByteBuffer e; // TLS
    e.clear();
    e.append("ERR unknown subcommand '");
    e.append(sub.length > 128 ? sub[0 .. 128] : sub);
    e.append("'. Try ACL HELP.");
    repError(o, cast(const(char)[]) e.data);
}

private bool handleCommandFull(ref Conn c, const ref RVal cmd, scope const(ubyte)[] rawCmd,
        ref ByteBuffer o, ref Arena arena) nothrow
{
    // NOTE: per-command CLIENT bookkeeping (tot-net-in/tot-cmds, CLIENT REPLY
    // suppression, idle= timestamp) is done by the serve loop around this call, NOT
    // here — a scope(exit) in this hot nothrow function measurably hurt throughput
    // (LDC emits try/finally cleanup that pessimizes the common path).
    // CLIENT TRACKING: the redirect target died while an invalidation was pending.
    // Tell this (RESP3) client once, ahead of its next reply, then drop the dead
    // redirect. It can re-arm with a fresh REDIRECT afterwards.
    if (c.trackRedirBroken && c.resp3)
    {
        o.append(">2\r\n");
        repBulk(o, "tracking-redir-broken");
        repInt(o, cast(long) c.trackRedir);
        c.trackRedirBroken = false;
        c.trackRedir = 0;
    }
    // Pipelining flush point: anything that is not itself a pipelinable write
    // must first reap all in-flight writes, in order.
    if (expect(c.pendingCount > 0 || c.raftStaged, false) && !isDeferrableWrite(c, cmd))
        flushRaftWrites(c, o);
    if (cmd.type != RType.Array || cmd.arr.length == 0)
        return dispatch(cmd, *c.dbp, o, arena);
    foreach (ref a; cmd.arr)
    {
        if (a.type != RType.BulkString && a.type != RType.SimpleString)
            return dispatch(cmd, *c.dbp, o, arena);
    }
    auto name = cmd.arr[0].str;
    // 32 covers every command token (longest is GEORADIUSBYMEMBER_RO, 20) — must
    // NOT be shorter than the longest name, or that command would take the raw
    // `return dispatch` path below and SKIP ACL enforcement (a silent bypass).
    char[32] nbuf = void;
    if (name.length > nbuf.length)
        return dispatch(cmd, *c.dbp, o, arena);
    // The uppercase name, built on first use: only the rare gates below (pause,
    // ACL denial, MULTI queueing) read it, never a pure data command.
    string unameCache = null;
    string uname()
    {
        if (unameCache is null)
        {
            unameCache = cast(string) upperName(nbuf, name);
        }
        return unameCache;
    }

    // record the last command name (lowercase) for CLIENT LIST's cmd= field
    // (name.length <= nbuf.length == lastCmdBuf.length here)
    // IR-1: the bookkeeping lowercases the name — resolve the opcode ONCE from
    // it; the pause/ACL gates and the transaction switch below are all rare (or
    // gated) for a pure data command, which runs straight through to
    // executeCommand with the opcode in hand.
    // A connection mostly repeats its command: when the raw token is byte-equal
    // to the previous one, lastCmdBuf and the opcode are already right.
    immutable rawW = name.length - 1 < 8 ? rawNameWord(name) : 0;
    int opcodeV;
    if (rawW != 0 && name.length == c.lastRawLen && rawW == c.lastRawW)
        opcodeV = c.lastOpcode;
    else
    {
        foreach (i, ch; name)
            c.lastCmdBuf[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
        c.lastCmdLen = cast(ubyte) name.length;
        opcodeV = aclCmdIndex(cast(const(char)[]) c.lastCmdBuf[0 .. c.lastCmdLen]);
        c.lastRawW = rawW;
        c.lastRawLen = rawW != 0 ? cast(ubyte) name.length : 0;
        c.lastOpcode = opcodeV;
    }
    auto lname = cast(const(char)[]) c.lastCmdBuf[0 .. c.lastCmdLen];
    immutable int opcode = opcodeV;
    if (expect(opcode >= 0 && gTimedNow.ofOp(opcode), false) && !c.timing)
        return handleTimed(c, cmd, rawCmd, o, arena, opcode);
    // stash the raw arg[1] token so a container command can render as
    // `container|subcommand` in CLIENT LIST. Only a container's is ever shown
    // (appendConnInfo tests aclIsContainer), so a data command skips the copy;
    // an unknown name keeps it, leaving that verdict to appendConnInfo.
    if (cmd.arr.length >= 2 && (opcode < 0 || gCmdIsContainer.ofOp(opcode)))
    {
        auto sub = cmd.arr[1].str;
        immutable sn = sub.length <= c.lastArgBuf.length ? sub.length : c.lastArgBuf.length;
        foreach (i; 0 .. sn)
        {
            immutable ch = sub[i];
            c.lastArgBuf[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
        }
        c.lastArgLen = cast(ubyte) sn;
    }
    else
        c.lastArgLen = 0;

    if (expect(tSlowGate != 0, false) && tScriptHold)
        scriptGate(c, cmd, opcode, lname);

    // CLIENT PAUSE barrier — before ACL/dispatch/AOF. A matching command (ALL, or a
    // write in WRITE mode) is buffered raw and replayed when the window lifts; CLIENT
    // is exempt so UNPAUSE always lands. Never executed nor logged while barriered.
    // MULTI queuing is NOT barriered (commands still return QUEUED under a pause);
    // the transaction is instead held as a unit at EXEC iff it queued a write.
    // A pause is rare — keep it off the branch predictor's hot path (expect false).
    // What comes behind a command that is held is held too, whatever it is: replies go in the order of the commands.
    if (expect(tSlowGate != 0, false) && c.pausedBuf.length != 0)
        return holdBack(c, rawCmd);
    if (expect(tSlowGate != 0, false) && gPauseUntilMs != 0 && opcode != cmdIx!"client" && c.id != gPauseIssuer)
    {
        if (nowMs() >= gPauseUntilMs)
            setPauseUntil(0); // window elapsed — run normally
        else
        {
            bool barrier;
            if (opcode == cmdIx!"exec")
                barrier = gPauseAll || c.multiHasWrite; // hold the whole txn
            else if (c.inMulti)
                barrier = false; // let MULTI/queued commands reach the queue
            else
                barrier = gPauseAll || heldByWritePause(uname, cmd);
            if (barrier)
                return holdBack(c, rawCmd);
        }
    }

    // ACL enforcement — a single `command ∈ cap_set` test, only while ACL is in
    // use (gAclActive false in the default no-ACL deployment => zero cost). The
    // always-allowed connection commands run regardless so a client can (re)auth.
    // (Key/channel-pattern checks are a follow-up; command-level only for now.)
    if (gAclActive && c.user !is null)
    {
        // (a redis.call inside EVAL/FCALL checks THIS user's permissions again, see scriptIsOf:
        // `+eval -set` can't smuggle a SET through a script)
        immutable at = o.length;
        if (aclDenies(c, cmd, name, o))
        {
            c.multiDirty |= c.inMulti; // (as any command that is refused when it is queued)
            if (c.shardPendCount > 0)
                behindPending(c, o, at);
            return true;
        }
    }

    if (expect(monitored(), false) && (!c.inMulti || opcode == cmdIx!"discard" || opcode == cmdIx!"reset"
            || opcode == cmdIx!"watch"))
        feedMonitors(c, cmd.arr);

    // A command answered right here, while replies of earlier ones are on their
    // way from other shards: those go first. (The keyed ones are put in order
    // further on, without waiting.)
    if (expect(c.shardPendCount > 0, false) && (opcode < 0 || gAnsweredHere.ofOp(opcode)))
    {
        flushShardPending(c, o);
        afterWait(c);
    }
    // IR-1 fast path: a pure data command has no case below.
    if (opcode < 0 || !gPureDispatch.ofOp(opcode))
    switch (uname)
    {
    case "SELECT", "UNWATCH", "ACL", "AUTH", "READONLY", "READWRITE":
        if (c.inMulti)
            break; // queued as any other
        return connCommand(c, cmd, rawCmd, opcode, o);
    case "MULTI":
        if (txArgsWrong(c, opcode, lname, cmd.arr.length, o))
            return true;
        if (c.inMulti)
        {
            // a command rejected at queue time dirties the transaction: EXEC aborts
            c.multiDirty = true;
            repError(o, "ERR Command 'multi' not allowed inside a transaction");
        }
        else
        {
            c.inMulti = true;
            c.multiCount = 0;
            c.multiHasWrite = false;
            c.multiHasScript = false;
            c.multiDirty = false;
            c.multiQueue.clear();
            repSimple(o, "OK");
        }
        return true;
    case "DISCARD":
        if (txArgsWrong(c, opcode, lname, cmd.arr.length, o))
            return true;
        if (!c.inMulti)
            repError(o, "ERR DISCARD without MULTI");
        else
        {
            c.inMulti = false;
            c.multiHasWrite = false;
            c.multiDirty = false;
            c.multiQueue.clear();
            c.unwatch();
            repSimple(o, "OK");
        }
        return true;
    case "WATCH":
        if (txArgsWrong(c, opcode, lname, cmd.arr.length, o))
            return true;
        if (c.inMulti)
        {
            c.multiDirty = true; // queue-time rejection dirties the transaction
            repError(o, "ERR Command 'watch' not allowed inside a transaction");
        }
        else if (!clusterMoved(opcode, lname, cmd, o))
        {
            if (gThreadsPolicy)
            {
                import core.atomic : atomicStore;
                import dreads.shard : shardOfKey;

                if (!c.watching)
                {
                    c.watching = true;
                    c.watchParts = 0;
                    c.watchSum = 0;
                }
                atomicStore(gWatchUsed, true);
                if (c.shardPendCount > 0) // its own writes on their way through the raft log
                    flushShardPending(c, o);
                immutable place = gReplicator is null ? 0 : raftPlace(cmd.arr[1 .. $]); // before the samples
                afterWait(c);
                foreach (ref k; cmd.arr[1 .. $])
                {
                    immutable wp = shardOfKey(k.str);
                    immutable bit = 1UL << wp;
                    putWatched(c.watched, wp, cast(ushort) c.dbp.db, k.str, 0, place);
                    partReap(wp, cast(ushort) c.dbp.db, k.str);
                    if (c.watchParts & bit)
                        continue;
                    c.watchParts |= bit;
                    // sampled under the lock, after the flag: see gWatchUsed
                    partLock(wp);
                    c.watchSum += partEpochSum(bit);
                    partUnlock(wp);
                }
                repSimple(o, "OK");
                return true;
            }
            if (c.pendingCount > 0) // its own writes on their way through the raft log
                flushPending(c, o);
            watchKeys(c, cmd.arr[1 .. $]);
            afterWait(c);
            repSimple(o, "OK");
        }
        return true;
    case "EXEC":
        {
            if (!c.inMulti)
            {
                repError(o, cmd.arr.length != 1 ? "EXECABORT Transaction discarded because of: wrong"
                        ~ " number of arguments for 'exec' command" : "ERR EXEC without MULTI");
                return true;
            }
            // a command errored while being queued -> abort the whole transaction
            immutable argsWrong = cmd.arr.length != 1;
            if (c.multiDirty || argsWrong)
            {
                if (expect(monitored(), false))
                    feedMonitors(c, cmd.arr);
                c.inMulti = false;
                c.multiHasWrite = false;
                c.multiDirty = false;
                c.multiQueue.clear();
                c.unwatch();
                repError(o, argsWrong ? "EXECABORT Transaction discarded because of: wrong"
                        ~ " number of arguments for 'exec' command"
                        : "EXECABORT Transaction discarded because of previous errors.");
                return true;
            }
            c.inMulti = false;
            c.multiHasWrite = false;
            scope (exit)
            {
                c.multiQueue.clear();
                c.unwatch();
            }
            if (c.multiHasScript && !sharded())
            {
                import dreads.scripting : scriptExecAlone;

                scriptExecAlone();
                gRespProto = c.resp3 ? 3 : 2; // it may have waited
                gCmdConn = &c;
            }
            // The shard that will run the whole transaction (-1: not a single other
            // one) also checks its own watched keys, right before running it.
            immutable unitOwner = sharded() ? execUnitOwner(c, arena) : -1;
            immutable outer = tUnit;
            if (unitOwner < 0) // (what goes may be watched: before that is looked at)
                unitRoom();
            scope (exit)
                tUnit = outer;
            if (gThreadsPolicy ? c.watching && partWatchChanged(c)
                    : c.watchedCount && !watchHolds(c, unitOwner))
            {
                gRespProto = c.resp3 ? 3 : 2; // it may have waited
                if (expect(monitored(), false))
                    feedMonitors(c, cmd.arr);
                repNullArray(o); // aborted EXEC: RESP3 null
                return true;
            }
            gRespProto = c.resp3 ? 3 : 2;
            if (expect(monitored(), false))
                feedMonitorsExec(c, cmd, arena);
            // Same-slot transaction whose keys live on a REMOTE owner: ship it
            // as ONE atomic unit (phase 2.5d). Falls through to the per-command
            // replay when it cannot (mixed owners, server-layer commands,
            // restricted ACL) — the documented non-atomic v1 behavior.
            if (unitOwner >= 0)
            {
                shardExecAsUnit(c, o, arena, unitOwner);
                return true;
            }
            if (gReplicator !is null && gReplicator.isLeader && raftExecAsUnit(c, o, arena))
                return true;
            repArrayHeader(o, c.multiCount);
            size_t qpos = 0;
            bool keep = true;
            c.inExec = true; // queued writes stay synchronous inside EXEC
            tExecRunning = true;
            scope (exit)
            {
                c.inExec = false;
                tExecRunning = false;
            }
            foreach (_; 0 .. c.multiCount)
            {
                RVal qcmd;
                size_t qstart = qpos;
                if (parseValue(c.multiQueue.data, qpos, arena, qcmd) != ParseStatus.ok)
                    break; // impossible: queued bytes were already parsed once
                // One CLIENT TRACKING message for the whole EXEC, at its end (the serve
                // loop). But nobody may wait with a change noted, as a command for
                // another shard will.
                if (expect(tTrackPend, false) && sharded() && !gThreadsPolicy)
                {
                    import dreads.shard : here = tShard;

                    immutable to = opcodeOf(qcmd);
                    if (to < 0 || isScriptOp(to) || shardOwnerOf(qcmd, to, gCmdCats[to].name) != cast(int) here)
                        flushTracking(c.id);
                }
                // an earlier hop / commit of this EXEC may have let a script in
                if (tScriptHold)
                    scriptGate(c, qcmd, cmdIx!"exec", null);
                // re-check ACL at execution time: the user's permissions may have
                // been revoked after this command was queued (c.inExec makes the
                // LOG client-info report cmd=exec). A denial becomes this slot's
                // reply in the EXEC array; skip running the command.
                if (gAclActive && c.user !is null && qcmd.type == RType.Array
                        && qcmd.arr.length > 0)
                {
                    immutable at = o.length;
                    if (aclDenies(c, qcmd, qcmd.arr[0].str, o))
                    {
                        if (c.shardPendCount > 0)
                            behindPending(c, o, at);
                        continue;
                    }
                }
                auto qraw = c.multiQueue.data[qstart .. qpos];
                immutable qop = opcodeOf(qcmd);
                if (qop >= 0 && gConnCommand[qop])
                {
                    if (c.shardPendCount > 0) // replies on their way go first
                    {
                        flushShardPending(c, o);
                        afterWait(c);
                    }
                    keep = connCommand(c, qcmd, qraw, qop, o) && keep;
                    afterWait(c); // AUTH and ACL wait
                }
                else
                    keep = executeCommand(c, qcmd, qraw, o, arena) && keep;
            }
            return keep;
        }
    case "RESET":
        {
            if (txArgsWrong(c, opcode, lname, cmd.arr.length, o))
                return true;
            // as a connection just made: whoever lends connections counts on it
            c.dbp = sharded() ? myKeyspace(0) : &gDbs[0];
            c.resp3 = false;
            gRespProto = 2;
            c.replyOff = c.replySkipNext = false;
            c.clientName.clear();
            unregisterMonitor(&c);
            c.noEvict = c.noTouch = c.importSource = false;
            c.inMulti = false;
            c.multiHasWrite = false;
            c.multiDirty = false;
            c.multiQueue.clear();
            c.unwatch();
            c.readonlyFlag = false;
            gPubSub.dropAll(&c.sub);
            gShardPubSub.dropAll(&c.shardSub);
            trackDisable(c); // RESET clears CLIENT TRACKING state too
            c.user = aclUser("default"); // back to the default user
            c.authed = c.user is null || c.user.nopass;
            repSimple(o, "RESET");
            return true;
        }
    default:
        break;
    }

    if (c.inMulti)
    {
        // Queue-time validation (Redis/Valkey parity): an unknown command or a
        // wrong argument count is rejected NOW and poisons the transaction, so
        // EXEC answers EXECABORT and nothing in it runs.
        if (!multiQueueable(opcode, uname, lname, cmd, o))
        {
            c.multiDirty = true;
            return true;
        }
        if (clusterMoved(opcode, lname, cmd, o)) // another node's keys: none of it runs
        {
            c.multiDirty = true;
            return true;
        }
        if (opcode == cmdIx!"quit") // leaves now
            return executeCommand(c, cmd, rawCmd, o, arena, opcode, lname);
        c.multiQueue.append(rawCmd);
        c.multiCount++;
        if (heldByWritePause(uname, cmd)) // remember so EXEC can be held by a WRITE pause
            c.multiHasWrite = true;
        if (isScriptOp(opcode))
            c.multiHasScript = true;
        repSimple(o, "QUEUED");
        return true;
    }
    if (opcode >= 0 && gFormChecked.ofOp(opcode))
    {
        immutable at = o.length;
        if (refusedForm(opcode, lname, cmd.arr, gConfig.clusterEnabled, false, o))
        {
            if (c.shardPendCount > 0)
                behindPending(c, o, at);
            return true;
        }
    }
    return executeCommand(c, cmd, rawCmd, o, arena, opcode, lname);
}

/// How the shards' answers to PUBSUB `args` make one.
private BroadcastKind pubsubKind(scope const(RVal)[] args) @nogc nothrow
{
    if (args.length == 0)
        return BroadcastKind.none;
    auto sub = args[0].str;
    if ((eqICDebug(sub, "CHANNELS") || eqICDebug(sub, "SHARDCHANNELS")) && args.length <= 2)
        return BroadcastKind.unionArr;
    if ((eqICDebug(sub, "NUMSUB") || eqICDebug(sub, "SHARDNUMSUB")) && args.length > 1)
        return BroadcastKind.sumPairs;
    if (eqICDebug(sub, "NUMPAT") && args.length == 1)
        return BroadcastKind.unionCount;
    return BroadcastKind.none;
}

/// Executes one non-transactional command: pub/sub and connection commands
/// (which need the connection identity), scripting, persistence hooks, and
/// the @nogc dispatch for everything else.
private bool executeCommand(ref Conn c, const ref RVal cmd, scope const(ubyte)[] rawCmd,
        ref ByteBuffer o, ref Arena arena, int preOpcode = int.min,
        scope const(char)[] preLname = null) nothrow
{
    auto name = cmd.arr[0].str;
    auto args = cmd.arr[1 .. $];
    char[CMD_NAME_MAX] nbuf = void;
    if (name.length > nbuf.length)
        return dispatch(cmd, *c.dbp, o, arena);
    // IR-1 (bytecode campaign): ONE lowercase pass + ONE hash lookup resolves
    // the opcode for the WHOLE command — routing, hop, dispatch, stats and the
    // write/OOM classification all key off it. handleCommand usually hands both
    // in (resolved off its lastCmdBuf bookkeeping); the EXEC replay and other
    // internal callers let this head resolve them.
    char[CMD_NAME_MAX] lnbuf = void;
    const(char)[] lname;
    int opcode;
    if (preOpcode != int.min)
    {
        opcode = preOpcode;
        lname = preLname;
    }
    else
    {
        foreach (i, ch; name)
            lnbuf[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
        lname = cast(const(char)[]) lnbuf[0 .. name.length];
        opcode = aclCmdIndex(lname);
        if (opcode >= 0 && gFormChecked.ofOp(opcode)
                && refusedForm(opcode, lname, cmd.arr, gConfig.clusterEnabled, false, o))
            return true; // (EXEC's)
        if (opcode >= 0 && gTimedNow.ofOp(opcode) && !c.timing)
            return handleTimed(c, cmd, rawCmd, o, arena, opcode, lname);
    }
    // The uppercase name, built on first use: a pure data command (the hot
    // path) never asks for it, so it no longer pays the copy per command.
    string unameCache = null;
    string uname()
    {
        if (unameCache is null)
        {
            unameCache = cast(string) upperName(nbuf, lname);
        }
        return unameCache;
    }

    if (expect(opcode == cmdIx!"migrate", false))
    {
        if (!clusterMoved(opcode, lname, cmd, o))
            migrateCommand(c, cmd.arr, o); // (it sees to the keys' shards, and the log, itself)
        return true;
    }
    // Sharding: resolve the owning shard of this command's first key up front.
    // owner >= 0 => a keyed data command we DEFER to that shard (fired async below,
    // reaped in order at a flush point). owner < 0 => keyless / runs inline HERE, so
    // its reply must come AFTER any shard hops already in flight — reap them first to
    // keep pipeline order. Free when shards==1.
    int shardOpcode = opcode; // the resolved command index, reused as the hop opcode
    immutable int shardOwner = sharded() ? shardOwnerOf(cmd, opcode, lname) : -1;
    if (gThreadsPolicy)
    {
        if (shardOwner == SHARD_CROSSSLOT)
        {
            if (gReplicator !is null && raftLogsByIdx(opcode) && keyStep(opcode))
            {
                if (gConfig.maxmemory && raftRefuses(opcode, -1))
                {
                    if (c.shardPendCount > 0)
                        flushShardPending(c, o);
                    afterWait(c);
                    repOom(opcode, o);
                }
                else
                    raftWriteStage(c, rawCmd, c.inMulti || c.inExec || c.scriptCaller, o);
                return true;
            }
            if (partMultiKey(c, cmd, opcode, o, arena))
                return true;
        }
    }
    if (shardOwner == SHARD_CROSSSLOT)
    {
        // the error is written HERE, so the hops already in flight for this
        // pipeline must be reaped first — or it would jump ahead of their replies
        if (c.shardPendCount > 0)
            flushShardPending(c, o);
        repError(o, "CROSSSLOT Keys in request don't hash to the same slot");
        return true;
    }
    // BROADCAST: a keyless keyspace-wide command (KEYS/DBSIZE/…) is fired to every
    // shard and its N replies merged — before any local handling.
    if (sharded())
    {
        import dreads.aclcat : cmdIx;

        if (shardOpcode == cmdIx!"scan")
        {
            scanSharded(c, shardOpcode, cast(uint) c.dbp.db, cmd, o, arena);
            return true;
        }
        if (shardOpcode == cmdIx!"ft.profile")
        {
            ftProfileSharded(c, cmd, o, arena);
            return true;
        }
        immutable bk = broadcastKindOf(shardOpcode);
        if (gThreadsPolicy && bk != BroadcastKind.none && !c.inExec && partsWaitScript(ulong.max))
            afterWait(c);
        // (a write that every partition does: one record, if there is a log or it is just being turned on)
        if (gThreadsPolicy && gReplicator is null && raftFansOut(shardOpcode))
        {
            if (c.shardPendCount > 0)
                flushShardPending(c, o);
            partFlush(c, cmd, shardOpcode, rawCmd, o, arena);
            return true;
        }
        // (under raft a keyspace-wide write — FLUSHALL/FLUSHDB, a Search
        // definition change — is replicated: it takes the raft path and the
        // apply fans it out to every shard, instead of a local broadcast that
        // would never reach the followers)
        if (bk != BroadcastKind.none && !(gReplicator !is null && raftFansOut(shardOpcode)))
        {
            // a scattered FT.SEARCH / FT.INFO hops as its internal partial form
            immutable hopOp = bk == BroadcastKind.ftSearch ? cmdIx!"dreads.ftsearchpart"
                : bk == BroadcastKind.ftInfo ? cmdIx!"dreads.ftinfopart"
                : bk == BroadcastKind.ftAggregate ? cmdIx!"dreads.ftaggpart"
                : bk == BroadcastKind.ftHybrid ? cmdIx!"dreads.fthybpart"
                : bk == BroadcastKind.ftSpell ? cmdIx!"dreads.ftspellpart" : shardOpcode;
            broadcastCommand(c, hopOp, cast(uint) c.dbp.db, cmd, rawCmd, bk, o);
            return true;
        }
        // CLIENT UNBLOCK <id> [TIMEOUT|ERROR] (phase 2.5b): the target client's
        // connection lives on ONE router's TLS registry — broadcast so its owner
        // finds it (each shard tries its own registry, sumInt merges the :0/:1s).
        // Only a VALID form is broadcast; malformed falls through to clientCmd
        // for the proper local error.
        if (shardOpcode == cmdIx!"client" && cmd.arr.length >= 3 && cmd.arr.length <= 4
                && eqICDebug(cmd.arr[1].str, "UNBLOCK"))
        {
            import dreads.commands : parseLong;

            long ubId;
            immutable idOk = parseLong(cmd.arr[2].str, ubId);
            immutable modeOk = cmd.arr.length == 3
                || eqICDebug(cmd.arr[3].str, "TIMEOUT") || eqICDebug(cmd.arr[3].str, "ERROR");
            if (idOk && modeOk)
            {
                broadcastCommand(c, shardOpcode, cast(uint) c.dbp.db, cmd, rawCmd,
                        BroadcastKind.sumInt, o);
                return true;
            }
        }
        bool closing; // CLIENT KILL of the one that asks
        if (shardOpcode == cmdIx!"client" && cmd.arr.length >= 2
                && clientEverywhere(c, cmd.arr[1 .. $], o, closing))
            return !closing;
        // PUBLISH / SPUBLISH (phase 2.5c): subscribers register on their OWN
        // router's TLS PubSub, so a publish must reach every shard; each shard
        // delivers locally and replies its receiver count, sumInt merges the
        // total (Redis's contract). Zero subscribers anywhere ⇒ :0 without a
        // hop (the gSubTotal gate). RESP2 subscribe-mode conns fall through to
        // the switch's restriction error, malformed arity to the local error.
        if ((shardOpcode == cmdIx!"publish" || shardOpcode == cmdIx!"spublish")
                && cmd.arr.length == 3 && !(c.totalSubs > 0 && !c.resp3 && !c.inExec)
                && !(gConfig.clusterEnabled && isForeign(opcode, lname, cmd.arr))) // (see below)
        {
            import core.atomic : atomicLoad, MemoryOrder;
            import dreads.pubsub : gPubMessages, gSubTotal;

            gPubMessages++;
            if (atomicLoad!(MemoryOrder.raw)(gSubTotal) == 0)
                repInt(o, 0);
            else
                broadcastCommand(c, shardOpcode, cast(uint) c.dbp.db, cmd, rawCmd,
                        BroadcastKind.sumInt, o);
            return true;
        }
        // PUBSUB introspection (phase 2.5c): subscriber registries are per-router
        // TLS, so CHANNELS/NUMSUB/NUMPAT must aggregate across shards. NUMPAT is
        // a sum of per-shard unique counts (overcounts only when the SAME pattern
        // is subscribed on two routers — acceptable for an introspection probe).
        if (shardOpcode == cmdIx!"pubsub" && cmd.arr.length >= 2)
        {
            immutable pk = pubsubKind(cmd.arr[1 .. $]);
            if (pk != BroadcastKind.none)
            {
                broadcastCommand(c, shardOpcode, cast(uint) c.dbp.db, cmd, rawCmd, pk, o);
                return true;
            }
        }
        if (shardOpcode == cmdIx!"debug" && cmd.arr.length >= 2)
        {
            immutable dk = debugKind(cmd.arr[1 .. $]);
            if (dk != BroadcastKind.none)
            {
                broadcastCommand(c, shardOpcode, cast(uint) c.dbp.db, cmd, rawCmd, dk, o);
                return true;
            }
        }
        // BGREWRITEAOF (phase 2.6): each shard rewrites its OWN file, on its own
        // thread (the rewrite reads that shard's keyspaces). gateOk merges +OK.
        // (the threads policy has one file for all: the switch below rewrites it)
        if (shardOpcode == cmdIx!"bgrewriteaof" && !gThreadsPolicy)
        {
            if (aofRewriting())
            {
                repError(o, "ERR Background append only file rewriting already in progress");
                return true;
            }
            broadcastCommand(c, shardOpcode, cast(uint) c.dbp.db, cmd, rawCmd,
                    BroadcastKind.gateOk, o);
            return true;
        }
        // INFO (phase 2.5c, workstream (d)): stats are TLS per shard — every
        // shard renders its own text (the drain's plain dispatch; its keyspace
        // section iterates that shard's own slice) and the merge sums the
        // per-shard numeric fields. See mergeInfoTexts for the field policy.
        if (shardOpcode == cmdIx!"info")
        {
            broadcastCommand(c, shardOpcode, cast(uint) c.dbp.db, cmd, rawCmd,
                    BroadcastKind.infoMerge, o);
            return true;
        }
        // CONFIG RESETSTAT clears TLS counters — reset every shard's, or the
        // INFO merge keeps resurrecting the other shards' stale counts.
        if (shardOpcode == cmdIx!"config" && cmd.arr.length == 2
                && eqICDebug(cmd.arr[1].str, "RESETSTAT"))
        {
            broadcastCommand(c, shardOpcode, cast(uint) c.dbp.db, cmd, rawCmd,
                    BroadcastKind.gateOk, o);
            return true;
        }
    }
    if (shardOwner < 0 && c.shardPendCount > 0)
    {
        flushShardPending(c, o);
        afterWait(c);
    }

    // cluster (phase 2a): serve CLUSTER, and MOVED-redirect keys this shard
    // doesn't own so a cluster-aware client re-routes.
    if (gConfig.clusterEnabled)
    {
        import dreads.cluster : redirectIfForeign, clusterCommand,
            proxyForeignNode, proxyForward;

        if (uname == "CLUSTER")
            return clusterCommand(cmd.arr, o);
        // cluster-proxy: forward a foreign key to its owner and relay the reply
        // (transparent — works for the skins); else MOVED (cluster-aware client).
        if (gConfig.clusterProxy)
        {
            immutable pnode = proxyForeignNode(opcode, lname, cmd.arr);
            if (pnode >= 0)
            {
                import dreads.cluster : ClientProxy;

                // the proxy appends its reply inline; drain any staged local
                // hops FIRST so the pipeline's reply order is preserved.
                if (c.shardPendCount > 0)
                    flushShardPending(c, o);
                if (c.clusterProxy is null)
                    c.clusterProxy = new ClientProxy;
                proxyForward(cast(ClientProxy) c.clusterProxy, pnode,
                        cast(int) c.dbp.db, rawCmd, o);
                return true;
            }
        }
        else if (redirectIfForeign(opcode, lname, cmd.arr, o))
            return true;
    }

    // A RESP3 client may run ANY command while subscribed (push frames keep
    // messages out-of-band); a RESP2 client is restricted to the pub/sub verbs
    // plus PING/QUIT/RESET/HELLO (HELLO lets it upgrade to RESP3 and escape this).
    if (c.totalSubs > 0 && !c.resp3 && !c.inExec) // (a transaction that subscribes goes on)
    {
        // In RESP2 subscribe mode a bare reply would be ambiguous with a pushed
        // message, so PING answers as a 2-element array ["pong", <arg or "">].
        if (uname == "PING")
        {
            if (cmd.arr.length > 2)
            {
                repError(o, "ERR wrong number of arguments for 'ping' command");
                return true;
            }
            repArrayHeader(o, 2);
            repBulk(o, "pong");
            repBulk(o, cmd.arr.length == 2 ? cmd.arr[1].str : "");
            return true;
        }
        switch (uname)
        {
        case "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE":
        case "SSUBSCRIBE", "SUNSUBSCRIBE", "PING", "QUIT", "RESET", "HELLO":
            break;
        default:
            o.append("-ERR Can't execute '");
            foreach (ch; name)
                o.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
            o.append(
                "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / HELLO / RESET are allowed in this context\r\n");
            return true;
        }
    }

    // BLOCKING command whose keys live on ANOTHER shard (phase 2.5b): hop it
    // there and park THERE. The wake (XADD/LPUSH) fires on the key-owner shard,
    // so the wait must live where the wake is: the owner parks a fiber against
    // its OWN gWaiters/gKeyActivity (FIFO fairness intact — every waiter of a
    // key queues in ONE place) and replies when served/timed-out/cancelled.
    // This conn's fiber waits synchronously (a blocked client cannot pipeline
    // past its block). Inside MULTI/EXEC the hop carries HOP_NOBLOCK: Redis
    // serves the one-shot equivalent (nil when empty) — but it must still be
    // served on the OWNER's keyspace, not this router's.
    if (shardOwner >= 0 && shardOpcode >= 0 && gCmdBlockingHop.ofOp(shardOpcode)
            && isBlockingHopForm(shardOpcode, args))
    {
        import dreads.shard : tShard;

        if (gThreadsPolicy || cast(uint) shardOwner != tShard)
        {
            shardFireBlocking(c, shardOwner, shardOpcode, cast(uint) c.dbp.db, cmd,
                    rawCmd, o, c.inMulti || c.inExec);
            return true;
        }
    }

    // IR-1 fast path: a pure data command has no case below — skip the string
    // switch entirely and fall to the shared routing/dispatch tail.
    if (opcode < 0 || !gPureDispatch.ofOp(opcode))
    switch (uname)
    {
    case "SSUBSCRIBE":
        {
            if (c.inExec)
            {
                repError(o, "ERR SSUBSCRIBE isn't allowed for a DENY BLOCKING client");
                return true;
            }
            if (args.length == 0)
            {
                repError(o, "ERR wrong number of arguments for 'ssubscribe' command");
                return true;
            }
            enterSubMode(c); // async output before any message can be delivered
            c.replyCmdExempt = true; // ssubscribe confirmations bypass CLIENT REPLY OFF/SKIP
            foreach (ref a; args)
            {
                gShardPubSub.subscribe(&c.shardSub, a.str);
                subReply(o, "ssubscribe", a.str, c.shardSub.subCount);
            }
            return true;
        }
    case "SUNSUBSCRIBE":
        {
            c.replyCmdExempt = true; // sunsubscribe confirmations bypass CLIENT REPLY OFF/SKIP
            if (args.length == 0) // all of them
            {
                auto names = arena.allocArray!(const(char)[])(c.shardSub.channels.length);
                size_t n;
                foreach (k, ref u; c.shardSub.channels)
                    names[n++] = arena.dupString(k);
                if (n == 0)
                    subReply(o, "sunsubscribe", null, 0);
                foreach (nm; names[0 .. n])
                {
                    gShardPubSub.unsubscribe(&c.shardSub, nm);
                    subReply(o, "sunsubscribe", nm, c.shardSub.subCount);
                }
                return true;
            }
            foreach (ref a; args)
            {
                gShardPubSub.unsubscribe(&c.shardSub, a.str);
                subReply(o, "sunsubscribe", a.str, c.shardSub.subCount);
            }
            return true;
        }
    case "SPUBLISH":
        {
            if (args.length != 2)
            {
                repError(o, "ERR wrong number of arguments for 'spublish' command");
                return true;
            }
            repInt(o, gShardPubSub.publish(args[0].str, args[1].str, "smessage"));
            return true;
        }
    case "CLIENT":
        {
            return clientCmd(c, args, o); // false ⇒ CLIENT KILL closed this conn
        }
    case "CONFIG":
        {
            immutable was = gConfig.appendonly;
            immutable at = o.length;
            configCmd(args, o);
            afterWait(c); // (for a password)
            if (gConfig.appendonly != was)
                switchAof(c, at, o);
            return true;
        }
    case "HOTKEYS":
        {
            if (hotkeysCommand(args, o))
                timingSettle();
            return true;
        }
    case "RAFT":
        {
            raftCmd(cmd, rawCmd, o);
            return true;
        }
    case "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX", "BLMOVE", "BLMOVEM", "BRPOPLPUSH",
         "XREAD", "XREADGROUP", "BLMPOP", "BZMPOP":
        // Blocking family: served by the shared switch (also entered by
        // remoteBlockServe for hopped blocks — phase 2.5b). False ⇒ not a
        // blocking form (XREAD without BLOCK, XREADGROUP without `>`/BLOCK or
        // in MULTI): fall through to the normal one-shot dispatch path.
        if (serveBlockingSwitch(c, uname, cmd, o, arena))
            return true;
        break;
    case "DREADS":
        if (args.length == 1 && eqICDebug(args[0].str, "SHARDS"))
            shardsCmd(c, o);
        else
            repError(o, "ERR try DREADS SHARDS");
        return true;
    case "HELLO":
        {
            int ver = c.resp3 ? 3 : 2;
            if (args.length >= 1)
            {
                if (args[0].str == "2")
                    ver = 2;
                else if (args[0].str == "3")
                    ver = 3;
                else
                {
                    long n;
                    repError(o, parseLong(args[0].str, n) ? "NOPROTO unsupported protocol version"
                            : "ERR Protocol version is not an integer or out of range");
                    return true;
                }
            }
            // optional [AUTH user pass] [SETNAME name]. Multiple AUTH/SETNAME
            // options are collected with the LAST taking effect (Valkey
            // precedence). Nothing is APPLIED until the whole line is validated:
            // an invalid setname or a failing AUTH leaves the connection's prior
            // name and auth untouched. SETNAME is validated here but only applied
            // AFTER a successful AUTH.
            const(char)[] authWho, authPass, setName;
            bool haveAuth, haveSetname;
            for (size_t i = 1; i < args.length;)
            {
                if (eqICDebug(args[i].str, "AUTH") && i + 2 < args.length)
                {
                    authWho = args[i + 1].str;
                    authPass = args[i + 2].str;
                    haveAuth = true;
                    i += 3;
                }
                else if (eqICDebug(args[i].str, "SETNAME") && i + 1 < args.length)
                {
                    setName = args[i + 1].str;
                    foreach (ch; setName)
                        if (ch == ' ' || ch == '\n' || ch == '\r')
                        {
                            repError(o, "ERR Client names cannot contain spaces,"
                                    ~ " newlines or special characters.");
                            return true;
                        }
                    haveSetname = true;
                    i += 2;
                }
                else
                {
                    o.append("-ERR Syntax error in HELLO option '");
                    foreach (ch; args[i].str)
                        o.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
                    o.append("'\r\n");
                    return true;
                }
            }
            if (haveAuth)
            {
                if (!authenticateConn(c, authWho, authPass))
                {
                    repError(o, "WRONGPASS invalid username-password pair or user is disabled.");
                    return true;
                }
            }
            else if (!c.authed)
            {
                // not authenticated and no AUTH supplied — Valkey requires the
                // client to be authenticated before HELLO can report the info map.
                repError(o, "NOAUTH HELLO must be called with the client already"
                        ~ " authenticated, otherwise the HELLO <proto> AUTH <user> <pass>"
                        ~ " option can be used to authenticate the client and"
                        ~ " select the RESP protocol version at the same time");
                return true;
            }
            // auth (if any) succeeded — now it's safe to apply the client name
            if (haveSetname)
            {
                c.clientName.clear();
                c.clientName.put(setName);
            }
            c.resp3 = ver == 3;
            // A client that was tracking (no redirect) over RESP2 only starts
            // receiving invalidation pushes once it upgrades to RESP3 — engage
            // its async output now so cross-fiber pushes have a queue to land on.
            if (c.resp3 && c.tracking && c.trackRedir == 0)
                enterSubMode(c);
            gRespProto = ver; // the HELLO reply itself is encoded in the new proto
            repMapHeader(o, 7);
            repBulk(o, "server");
            repBulk(o, "redis");
            repBulk(o, "version");
            {
                import dreads.config : redisCompatVersion;

                repBulk(o, redisCompatVersion);
            }
            repBulk(o, "proto");
            repInt(o, ver);
            repBulk(o, "id");
            repInt(o, cast(long) c.id);
            repBulk(o, "mode");
            repBulk(o, gConfig.clusterEnabled ? "cluster" : "standalone");
            repBulk(o, "role");
            {
                import dreads.info : myRole;

                repBulk(o, myRole().replica ? "replica" : "master");
            }
            repBulk(o, "modules");
            {
                import dreads.resp : repModuleList;

                repModuleList(o);
            }
            return true;
        }
    case "SUBSCRIBE":
    case "PSUBSCRIBE":
        {
            bool pattern = uname[0] == 'P';
            if (args.length == 0)
            {
                repError(o, pattern
                        ? "ERR wrong number of arguments for 'psubscribe' command"
                        : "ERR wrong number of arguments for 'subscribe' command");
                return true;
            }
            enterSubMode(c); // async output before any message can be delivered
            c.replyCmdExempt = true; // (un)subscribe confirmations bypass CLIENT REPLY OFF/SKIP
            foreach (ref a; args)
            {
                if (pattern)
                    gPubSub.psubscribe(&c.sub, a.str);
                else
                    gPubSub.subscribe(&c.sub, a.str);
                subReply(o, pattern ? "psubscribe" : "subscribe", a.str, c.sub.subCount);
            }
            return true;
        }
    case "UNSUBSCRIBE":
    case "PUNSUBSCRIBE":
        {
            bool pattern = uname[0] == 'P';
            auto verb = pattern ? "punsubscribe" : "unsubscribe";
            c.replyCmdExempt = true; // (un)subscribe confirmations bypass CLIENT REPLY OFF/SKIP
            if (args.length > 0)
            {
                foreach (ref a; args)
                {
                    if (pattern)
                        gPubSub.punsubscribe(&c.sub, a.str);
                    else
                        gPubSub.unsubscribe(&c.sub, a.str);
                    subReply(o, verb, a.str, c.sub.subCount);
                }
                return true;
            }
            // no args: drop every subscription of this kind
            auto reg = pattern ? &c.sub.patterns : &c.sub.channels;
            auto names = arena.allocArray!(const(char)[])(reg.length);
            size_t n = 0;
            foreach (k, ref u; *reg)
                names[n++] = arena.dupString(k);
            if (n == 0)
            {
                subReply(o, verb, null, c.sub.subCount);
                return true;
            }
            foreach (nm; names[0 .. n])
            {
                if (pattern)
                    gPubSub.punsubscribe(&c.sub, nm);
                else
                    gPubSub.unsubscribe(&c.sub, nm);
                subReply(o, verb, nm, c.sub.subCount);
            }
            return true;
        }
    case "PUBLISH":
        {
            if (args.length != 2)
            {
                repError(o, "ERR wrong number of arguments for 'publish' command");
                return true;
            }
            repInt(o, gPubSub.publish(args[0].str, args[1].str));
            return true;
        }
    case "PUBSUB":
        {
            pubsubIntrospect(args, o);
            return true;
        }
    case "WAITAOF":
        {
            import dreads.commands : parseLong;

            long local;
            if (gReplicator is null && !aofOn && cmd.arr.length > 1 && parseLong(cmd.arr[1].str, local) && local > 0)
            {
                repError(o, "ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.");
                return true;
            }
            myAof().flush();
            myAof().fsyncNow();
            aofSyncAll();
            repArrayHeader(o, 2);
            repInt(o, myAof().enabled || gAofGroup ? 1 : 0);
            repInt(o, 0);
            return true;
        }
    case "BGREWRITEAOF":
        {
            // Durability is Raft's job (see sync-is-noop-raft): a client asking to
            // compact the append-only log is served by the real rewrite when our
            // AOF is enabled, and is a success NO-OP otherwise — never an error
            // (Redis itself allows BGREWRITEAOF regardless of `appendonly`, and the
            // durable state here is the Raft log, not a client-triggered AOF dump).
            if (aofRewriting())
                repError(o, "ERR Background append only file rewriting already in progress");
            else if (aofOn() && !startRewrite())
                repError(o, "ERR AOF rewrite failed");
            else
                repSimple(o, "Background append only file rewriting started");
            return true;
        }
    case "MONITOR":
        {
            if (c.inExec)
            {
                repError(o, "ERR MONITOR isn't allowed for DENY BLOCKING client");
                return true;
            }
            import dreads.monitor : monitorAdd;

            if (gMonitors.get(connIdKey(c.id)) !is null)
                return true; // (once is enough: Redis says nothing the second time)
            bool first;
            monitorHandOut(); // what ran before this is for those who were here already
            if (gMonitors.length >= 64 || !monitorAdd(first))
            {
                repError(o, "ERR too many monitors");
                return true;
            }
            enterSubMode(c); // monitors receive an async stream, like subscribers
            gMonitors.set(connIdKey(c.id), Unit());
            if (first)
                runTask(() nothrow { monitorLoop(); });
            repSimple(o, "OK");
            return true;
        }
    case "SAVE":
    case "BGSAVE":
        {
            // no RDB: durability is the AOF, so force it out
            myAof().flush();
            myAof().fsyncNow();
            aofSyncAll();
            if (uname.length == 4)
                repSimple(o, "OK");
            else
                repSimple(o, "Background saving started");
            return true;
        }
    case "LASTSAVE":
        {
            repInt(o, gAofGroup ? gAofLog.lastFsyncUnix : myAof().lastFsyncUnix);
            return true;
        }
    case "SHUTDOWN":
        {
            import core.stdc.stdlib : exit;

            bool save, nosave;
            foreach (ref a; args)
            {
                save |= eqICDebug(a.str, "SAVE");
                nosave |= eqICDebug(a.str, "NOSAVE");
            }
            if (save && nosave)
            {
                repError(o, "ERR syntax error");
                return true;
            }
            foreach (ref a; args)
                if (eqICDebug(a.str, "ABORT") && args.length == 1)
                {
                    repError(o, "ERR No shutdown in progress.");
                    return true;
                }
                else if (!eqICDebug(a.str, "NOSAVE") && !eqICDebug(a.str, "SAVE")
                        && !eqICDebug(a.str, "NOW") && !eqICDebug(a.str, "FORCE")
                        && !eqICDebug(a.str, "SAFE"))
                {
                    repError(o, "ERR syntax error");
                    return true;
                }
            myAof().flush();
            myAof().fsyncNow();
            aofSyncAll();
            version (Posix) if (gConfig.unixSocket.length)
            {
                import core.sys.posix.unistd : unlink;
                import std.string : toStringz;

                try
                    unlink(gConfig.unixSocket.toStringz); // as Redis: no stale socket left
                catch (Exception)
                {
                }
            }
            exit(0);
        }
    case "DEBUG":
        {
            debugCmd(c, args, o);
            return true;
        }
    case "FCALL":
    case "FCALL_RO":
        // Sharded: a function runs from HERE, like EVAL. It must not hop: the
        // owner's drain fiber would wait for a script that may need that drain.
        if (c.shardPendCount > 0)
            flushShardPending(c, o);
        scriptIsOf(c);
        if (!sharded())
            break;
        {
            immutable fcPrev = gTotalErrorReplies;
            immutable fcOut = o.length;
            immutable fcKeep = dispatch(cmd, *c.dbp, o, arena, 0, opcode);
            immutable fcErr = o.length > fcOut && o.data[fcOut] == '-';
            if (fcErr && gTotalErrorReplies == fcPrev)
                statErrorReply(cast(const(char)[]) o.data[fcOut .. $]);
            statCall(opcode, fcErr);
            propagationOverride.clear();
            return fcKeep;
        }
    case "EVAL":
    case "EVALSHA":
    case "EVAL_RO":
    case "EVALSHA_RO":
        {
            bool bySha = uname == "EVALSHA" || uname == "EVALSHA_RO";
            bool readOnly = uname == "EVAL_RO" || uname == "EVALSHA_RO";
            // effects replication: the EVAL itself NEVER enters the log.
            // Each write the script performs is captured by the redis.call
            // bridge — its propagation form goes to the AOF (sink installed
            // at boot) or through raft consensus, one entry per write. A
            // script that fails halfway keeps its earlier writes in the log,
            // exactly like it keeps them in the dataset.
            import dreads.scripting : scriptLastWrote;

            immutable evalPrev = gTotalErrorReplies;
            immutable evalOut = o.length;
            scriptIsOf(c);
            evalCommand(args, *c.dbp, o, arena, bySha, readOnly);
            immutable wrote = scriptLastWrote();
            propagationOverride.clear();
            // commandstats/errorstats for the EVAL itself: a Lua-level error is a
            // real leaf error; an error propagated from a redis.call already
            // bumped the counter (during the round-trip), so don't re-count it.
            immutable evalErrored = o.length > evalOut && o.data[evalOut] == '-';
            if (evalErrored && gTotalErrorReplies == evalPrev)
                statErrorReply(cast(const(char)[]) o.data[evalOut .. $]);
            {
                char[CMD_NAME_MAX] lc = void;
                foreach (i, ch; name)
                    lc[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
                statCall(aclCmdIndex(cast(const(char)[]) lc[0 .. name.length]), evalErrored);
            }
            if (wrote && !sharded()) // sharded: done where the keys live
            {
                import dreads.scripting : gLuaPoolUp;

                if (!gLuaPoolUp) // (else each write was noted, see gScriptShardWrote)
                    noteWriteAll();
                wakeKeyActivity();
                signalAllDbs();
            }
            return true;
        }
    case "SCRIPT":
        {
            immutable sob = o.length;
            scriptCommand(args, o);
            // upload persistence (config persist-scripts, like
            // aclChange): a successful LOAD/FLUSH is durable global
            // state — proposed through raft when replicating (a failover
            // must not lose the cache: the client never re-EVALs), else
            // appended verbatim to shard 0's AOF. EVAL never enters the
            // log (effects replication above).
            {
                import dreads.scripting : gScriptPersist;

                if (gScriptPersist && args.length >= 1
                        && !(o.length > sob && o.data[sob] == '-'))
                {
                    auto ssub = args[0].str;
                    char[8] sub2 = void;
                    if (ssub.length <= sub2.length)
                    {
                        foreach (i, ch; ssub)
                            sub2[i] = ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch;
                        auto su2 = cast(const(char)[]) sub2[0 .. ssub.length];
                        if (su2 == "LOAD" || su2 == "FLUSH")
                        {
                            if (gReplicator !is null)
                            {
                                // best-effort: the sha reply is already out, a
                                // propose error cannot become a protocol error.
                                // A follower keeps its local (per-node) load.
                                if (gReplicator.isLeader)
                                {
                                    import dreads.stream : nowMs;

                                    ByteBuffer sdiscard;
                                    try
                                        if (sharded()) // the log is the main thread's
                                            raftWriteViaHop(rawCmd, 0, sdiscard);
                                        else
                                            cast(void) gReplicator.proposeWrite(rawCmd,
                                                    nowMs(), 0, sdiscard);
                                    catch (Exception)
                                    {
                                    }
                                }
                            }
                            else
                                logGlobal(rawCmd);
                        }
                    }
                }
            }
            return true;
        }
    case "FUNCTION":
        {
            import dreads.scripting : functionChanges;

            if (!functionChanges(args))
                break;
            return functionChange(c, cmd, rawCmd, o, arena);
        }
    default:
        break;
    }

    // Sharded routing. A keyed data command whose owner is ANOTHER shard is fired
    // there without blocking (reaped in order at the next flush point). A command
    // owned by THIS shard needs no hop:
    //   - nothing queued ahead → fall through to the normal path and run inline on our
    //     own keyspace, at full single-thread speed WITH complete ACL/stats/notify;
    //   - replies queued ahead → run into an in-order ready slot (bare dispatch, like
    //     the drain) so it keeps its pipeline position — still no queue, no wakeup.
    // The SELF-QUEUE fast-path: local traffic (conn-affine, or 1/N of uniform keys)
    // never pays the cross-thread hop. Keyless commands already ran/fell through above.
    if (shardOwner >= 0)
    {
        import dreads.shard : tShard, acquireShardPending;

        // Under raft, a WRITE must NOT take the cross-shard command hop: that
        // dispatches it on the owner shard OUTSIDE the raft log, so the entry
        // never replicates and a follower never sees it. Let raft writes fall
        // through to the raft gate below, which funnels them to shard 0's single
        // log; the apply loop then routes each to its owning shard. GETEX mutates
        // a TTL, so it funnels too. (Reads still hop here at full speed.)
        immutable raftWrite = gReplicator !is null
            && raftLogsByIdx(shardOpcode);
        if (!raftWrite)
        {
            if (gThreadsPolicy || cast(uint) shardOwner != tShard)
            {
                shardFire(c, shardOwner, shardOpcode, cast(uint) c.dbp.db, cmd, rawCmd, o); // remote hop, carries current db
                return true;
            }
            if (c.shardPendCount > 0)
            {
                // self-shard, but cross-shard replies sit ahead of us in the
                // pipeline: execute into an ordered ready slot instead of `o`.
                return shardLocalOrdered(c, cmd, rawCmd, o, arena, shardOpcode);
            }
        }
        // self-shard (or a raft write) with nothing pending → fall through.
    }

    // IR-1: the opcode was resolved ONCE at the top — the whole tail (write/OOM
    // classification, commandstats, dispatch) keys off it. (Key slots are
    // prefetched by serveClient's pipeline walk, a whole pipeline ahead; a
    // per-command prefetch here, ~60 instructions before the lookup, hid little
    // and cost a hash per command.)
    immutable cidx = shardOpcode;
    

    // Raft policy gate — only when replication is configured; standalone
    // (gReplicator is null) falls straight through with zero added cost.
    if (gReplicator !is null)
    {
        // GETEX is not a logged write (a plain GETEX changes nothing and the
        // AOF stays clean via the PEXPIREAT/PERSIST override), but under raft
        // its TTL mutation must still reach followers: propose it and let the
        // injected clock keep the replay deterministic. (HGETEX too.)
        if (raftLogsByIdx(shardOpcode))
        {
            import dreads.stream : nowMs;

            if (gConfig.maxmemory && raftRefuses(shardOpcode, shardOwner))
            {
                if (c.pendingCount > 0) // the replies on their way go first
                    flushPending(c, o);
                if (c.shardPendCount > 0)
                    flushShardPending(c, o);
                afterWait(c);
                repOom(shardOpcode, o);
                return true;
            }
            import dreads.shard : sharded, tShard;

            // Sharded + raft: the single raft group per node lives on shard 0
            // (main thread). EVERY write — from any shard, INCLUDING shard 0 —
            // funnels to it via a ShardPending hop (a self-hop when tShard==0):
            // shard 0 fires the propose into the log, and the OWNING shard delivers
            // the reply straight back to this ShardPending. The apply loop never
            // blocks and no fiber ever parks on a raft slot (the under-load waiter
            // crash). Uniform for shard 0 and workers, so the client-ack path is
            // the proven cross-shard hop everywhere. Staged read hops flush first
            // so a pipelined client's read/write order holds.
            if (sharded())
            {
                // Consecutive writes are in flight together: they stay in order from
                // here to the log and on to the owner. A read takes another way, so
                // neither may start before the other is done.
                immutable alone = c.inMulti || c.inExec || c.scriptCaller;
                raftWriteStage(c, rawCmd, alone, o);
                return true;
            }
            // Inside a transaction keep it synchronous (atomicity + EXEC reply
            // shape); otherwise pipeline: fire without blocking and reap the
            // reply at the next flush point, so a connection's consecutive
            // writes are in flight together instead of one round-trip each.
            if (c.inMulti || c.inExec)
            {
                if (!gReplicator.isLeader)
                    repError(o, "READONLY You can't write against a read only replica.");
                else
                {
                    try
                        gReplicator.proposeWrite(rawCmd, nowMs(), cast(ushort) c.dbp.db, o, raftWriter(c));
                    catch (Exception)
                        repError(o, "ERR replication error");
                }
                return true;
            }
            auto h = gReplicator.proposeAsync(rawCmd, nowMs(), cast(ushort) c.dbp.db, raftWriter(c));
            if (h is null) // lost leadership since the flush-point check
            {
                repError(o, "READONLY You can't write against a read only replica.");
                return true;
            }
            if (c.pendingCount == PIPELINE_CAP)
                flushPending(c, o); // buffer full: reap in order, then continue
            c.pendingWrites[c.pendingCount++] = h;
            return true;
        }
        // reads are served locally (leader or follower); no AOF in raft mode
    }

    if (gThreadsPolicy)
    {
        // keyless: runs on the partition this thread's default db points at,
        // which any other thread may be using
        import dreads.shard : tShard;
        // (not FUNCTION: it has no keys, and it waits for the scripts' thread, which a fiber may
        // not do with a partition)
        if (cidx == cmdIx!"function")
            return runDataCommand(c, cmd, rawCmd, o, arena, cidx);
        return partExec(tShard, c, cmd, rawCmd, o, arena, cidx);
    }
    return runDataCommand(c, cmd, rawCmd, o, arena, cidx);
}

/// A transaction on this thread: 1 room was made before it, -1 there was none, 0 none runs. No key goes
/// while it runs: it may be one that it wrote.
private byte tUnit;

private void unitRoom() nothrow
{
    tUnit = 0;
    if (gConfig.maxmemory != 0 && gReplicator is null)
        tUnit = freeMemoryIfNeeded() ? 1 : -1;
}

/// Room for a write: in a transaction, what there was before it.
private bool roomNow() nothrow
{
    return tUnit != 0 ? tUnit > 0 : freeMemoryIfNeeded();
}

/// The maxmemory gate, on the shard that holds the key: make room, or refuse the
/// command (true: the error is in `o`).
pragma(inline, false)
private bool refusedByMaxmemory(int cidx, ref ByteBuffer o, Conn* c = null) nothrow
{
    import dreads.aclcat : cmdIx;
    import dreads.shard : tShard;

    if (gThreadsPolicy)
    {
        if (!cmdDenyOomByIdx(cidx))
            return false;
        if (c !is null && cidx != cmdIx!"function" && tUnit == 0 && !(tOuter != 0 || tInPart || tScriptIn))
        {
            tNoRoom = false;
            if (partsFull())
                roomAside(*c);
        }
        if (tUnit != 0 ? tUnit > 0 : !tNoRoom)
            return false;
    }
    else if (gReplicator !is null ? !raftRefuses(cidx, tShard) : !cmdDenyOomByIdx(cidx) || roomNow())
        return false;
    repOom(cidx, o);
    return true;
}

private void repOom(int cidx, ref ByteBuffer o) nothrow
{
    // refused before running: a rejected_call (not a call) + a leaf OOM error
    statRejected(cidx);
    enum oom = "OOM command not allowed when used memory > 'maxmemory'.";
    statErrorReply(oom);
    repError(o, oom);
}

/// Raft with threads: over the limit, and nothing that may go.
private bool threadsAreFull() nothrow @nogc
{
    import dreads.shard : gShardRoom;

    return gConfig.maxmemory != 0 && atomicLoad!(MemoryOrder.raw)(gDataUsed) > cast(long) gConfig.maxmemory
        && (gConfig.maxmemoryPolicy == "noeviction" || atomicLoad!(MemoryOrder.raw)(gShardRoom[0].nothingLeft));
}

/// Raft leader: no room for this command on the shard of its keys (-1: no keys). Asked
/// before the write is put in the log; there it is applied on every node.
private bool raftRefuses(int cidx, int owner) nothrow
{
    import dreads.shard : shardIsFull, tShard;

    if (gThreadsPolicy)
        return cmdDenyOomByIdx(cidx) && threadsAreFull() && gReplicator.isLeader;
    return cmdDenyOomByIdx(cidx) && shardIsFull(owner < 0 ? tShard : cast(uint) owner) && gReplicator.isLeader;
}

/// CLIENT TRACKING, after a command: noteWrite noted what changed; a read by a client that
/// tracks is recorded. Out of runDataCommand, which every command runs through.
@hotText pragma(inline, false)
private void trackAfter(ref Conn c, const ref RVal cmd, ref const ByteBuffer o, size_t at, int cidx) nothrow
{
    if (o.length > at && o.data[at] != '-' && !cmdWriteByIdx(cidx) && propagationOverride.empty && c.tracking && !c.trackBcast
            && trackShouldRecord(c))
        trackRead(c.id | cast(ulong) trackHere() << TRACK_SHARD, cmd.arr);
    if (gThreadsPolicy)
        tTrackWriter = c.id; // (its partition is held: see partExec)
    else if (!c.inExec) // (one message for a whole EXEC: see there)
        flushTracking(c.id);
}

/// The data tail every executed command ends in: the maxmemory gate, the @nogc
/// dispatch, commandstats, and — for a write that changed something — WATCH
/// epoch, blocked-reader wakes, AOF and CLIENT TRACKING. ONE implementation,
/// reached from executeCommand and, for a pure data command with nothing
/// special going on, straight from handleCommand's express lane.
@hotText
private bool runDataCommand(ref Conn c, const ref RVal cmd, scope const(ubyte)[] rawCmd,
        ref ByteBuffer o, ref Arena arena, int cidx) nothrow
{
    if (gConfig.maxmemory && refusedByMaxmemory(cidx, o, (() @trusted => &c)()))
        return true;
    immutable errPrev = gTotalErrorReplies; // leaf-vs-propagated guard (see stats.d)
    auto outBefore = o.length;
    gWriteNoOp = false; // a write command may flag itself a no-op (SETBIT/BITFIELD)
    import dreads.aclcat : cmdIx;

    bool keep = cidx == cmdIx!"get" ? dispatchPlain!true(cmd, *c.dbp, o)
        : cidx == cmdIx!"set" ? dispatchPlain!false(cmd, *c.dbp, o)
        : (cidx == cmdIx!"incr" || cidx == cmdIx!"decr") && plainIncr(cmd, *c.dbp, o, cidx);
    if (!keep)
    {
        keep = dispatch(cmd, *c.dbp, o, arena, 0, cidx); // integer dispatch: no re-resolution
        markNothing(cidx, o, outBefore);
    }
    immutable answered = o.length > outBefore; // (behind it alone is its first byte looked at)
    immutable errored = answered && (() @trusted => o.data.ptr[outBefore])() == '-';
    // errorstats/total: only a REAL leaf error (a nested command — e.g. a script's
    // redis.call — that failed already bumped the counter during dispatch, so the
    // outer command must not re-count its propagated error).
    if (errored && gTotalErrorReplies == errPrev)
        statErrorReply(cast(const(char)[]) o.data[outBefore .. $]);
    // INFO commandstats: count the executed data command. Blocking/pubsub/connection
    // commands handled before this point are not counted — see BLACKBOX-TODO.md.
    statCall(cidx, errored);
    // A write that flagged itself a no-op (no data changed) neither dirties, wakes,
    // nor propagates — matches Redis's dirty-delta model (SETBIT/BITFIELD SET only
    // count when the bit/field actually changed).
    if (answered && !errored && !gWriteNoOp
            && (cmdWriteByIdx(cidx) || !propagationOverride.empty)) // one array load
    {
        noteWrite(cmd); // WATCH visibility
        signalWritten(c.dbp.db, *c.dbp, cmd); // wake pop-family fronts
        if (myAof().enabled)
        {
            if (!propagationOverride.empty)
                myAof().append(propagationOverride.data);
            else
                myAof().appendIR(cmd, cidx, rawCmd);
        }
    }
    if (expect(tTrackOn, false))
        trackAfter(c, cmd, o, outBefore, cidx);
    propagationOverride.clear();
    // The one-shot CLIENT CACHING toggle is consumed by the command it preceded.
    if (c.trackCachingYes && (c.trackOptin || c.trackOptout))
        c.trackCachingYes = false;
    return keep;}

/// RAFT STATUS | LEADER | ADDNODE id@host:port | REMOVENODE id
/// Dynamic membership over joint consensus (dreads-specific admin command).
private void raftCmd(const ref RVal cmd, scope const(ubyte)[] raw, ref ByteBuffer o) nothrow
{
    import dreads.shard : tShard, acquireShardPending, releaseShardPending, shardEnqueue,
        shardWake;

    // what the main thread applies, it alone may dump; and it alone feeds the raft thread
    if (gReplicator !is null && sharded() && tShard != 0 && cmd.arr.length > 1
            && !eqICDebug(cmd.arr[1].str, "STATUS") && !eqICDebug(cmd.arr[1].str, "LEADER"))
    {
        auto p = acquireShardPending();
        shardEnqueue(0, raw, cast(void*) p, tShard, ShardMsg.raftAdmin);
        shardWake(0);
        awaitShardPending(p);
        o.append(p.data);
        releaseShardPending(p);
    }
    else
        raftCmdHere(cmd.arr[1 .. $], o);
}

private void raftAdminTask(immutable(ubyte)[] raw, uint to, size_t pend) nothrow
{
    import dreads.shard : shardReply;

    Arena a;
    RVal cmd;
    ByteBuffer o;
    size_t pos = 0;
    if (parseValue(raw, pos, a, cmd) == ParseStatus.ok && cmd.arr.length > 1)
        raftCmdHere(cmd.arr[1 .. $], o);
    shardReply(to, o.data, cast(void*) pend);
}

private void raftCmdHere(const(RVal)[] args, ref ByteBuffer o) nothrow
{
    import core.stdc.stdio : snprintf;
    import std.array : split;
    import std.conv : to;

    import raft.types : NodeId;
    import raft.vibetransport : PeerAddress;

    if (gReplicator is null)
    {
        repError(o, "ERR replication is not enabled (set raft-node-id)");
        return;
    }
    if (args.length == 0)
    {
        repError(o, "ERR wrong number of arguments for 'raft' command");
        return;
    }
    if (eqICDebug(args[0].str, "STATUS"))
    {
        auto ms = gReplicator.members;
        repArrayHeader(o, 6);
        repBulk(o, "role");
        repBulk(o, gReplicator.isLeader ? "leader" : "follower");
        repBulk(o, "leader");
        repInt(o, cast(long) gReplicator.leaderId);
        repBulk(o, "members");
        repArrayHeader(o, ms.length);
        foreach (m; ms)
            repInt(o, cast(long) m);
        return;
    }
    if (eqICDebug(args[0].str, "LEADER"))
    {
        repInt(o, cast(long) gReplicator.leaderId);
        return;
    }
    if (eqICDebug(args[0].str, "COMPACT"))
    {
        try
        {
            gReplicator.forceCompact();
            repSimple(o, "OK");
        }
        catch (Exception)
            repError(o, "ERR compaction failed");
        return;
    }
    if (!gReplicator.isLeader)
    {
        repError(o, "ERR membership changes must go through the leader");
        return;
    }
    if (eqICDebug(args[0].str, "ADDNODE") && args.length == 2)
    {
        // id@host:port
        try
        {
            import dreads.peers : Peer, readPeer;

            Peer given;
            if (!readPeer(args[1].str.idup, given))
            {
                repError(o, "ERR usage: RAFT ADDNODE id@host:port");
                return;
            }
            immutable id = given.id;
            auto p = PeerAddress(id, given.host, given.port);
            NodeId[] target;
            foreach (m; gReplicator.members)
                target ~= m;
            foreach (m; target)
                if (m == id)
                {
                    repError(o, "ERR node already a member");
                    return;
                }
            target ~= id;
            PeerAddress[1] np = [p];
            if (gReplicator.changeMembership(target, np[]))
                repSimple(o, "OK");
            else
                repError(o, "ERR change already in flight");
        }
        catch (Exception)
            repError(o, "ERR usage: RAFT ADDNODE id@host:port");
        return;
    }
    if (eqICDebug(args[0].str, "REMOVENODE") && args.length == 2)
    {
        try
        {
            auto id = (cast(string) args[1].str).to!uint;
            NodeId[] target;
            foreach (m; gReplicator.members)
                if (m != id)
                    target ~= m;
            if (target.length == gReplicator.members.length)
            {
                repError(o, "ERR node is not a member");
                return;
            }
            PeerAddress[0] np;
            if (gReplicator.changeMembership(target, np[]))
                repSimple(o, "OK");
            else
                repError(o, "ERR change already in flight");
        }
        catch (Exception)
            repError(o, "ERR usage: RAFT REMOVENODE id");
        return;
    }
    repError(o, "ERR unknown RAFT subcommand");
}

private void repLong(ref ByteBuffer o, scope char[] buf, long v) nothrow
{
    import core.stdc.stdio : snprintf;

    auto n = snprintf(buf.ptr, buf.length, "%lld", v);
    repBulk(o, buf[0 .. n]);
}

/// How the shards' answers to a DEBUG that all of them run are joined; none: one shard is enough.
private BroadcastKind debugKind(scope const(RVal)[] args) @nogc nothrow
{
    auto sub = args[0].str;
    if (eqICDebug(sub, "DIGEST") || eqICDebug(sub, "DIGEST-VALUE"))
        return BroadcastKind.digests;
    if (eqICDebug(sub, "OBJECT"))
        return BroadcastKind.whoHasIt;
    if (eqICDebug(sub, "RELOAD") || eqICDebug(sub, "LOADAOF") || eqICDebug(sub, "POPULATE"))
        return BroadcastKind.gateOk;
    return BroadcastKind.none;
}

/// DEBUG: developer/test backdoor. Real for the semantics tests rely on
/// (SLEEP freezes the loop, SET-ACTIVE-EXPIRE toggles the reaper,
/// STRINGMATCH-LEN / OBJECT introspect); no-op OK for the benign internals;
/// unknown subcommands still error like Redis.
private void debugCmd(ref Conn c, const(RVal)[] args, ref ByteBuffer o) nothrow
{
    import dreads.commands : globMatch, objEncoding;

    if (args.length == 0)
    {
        repError(o, "ERR wrong number of arguments for 'debug' command");
        return;
    }
    auto sub = args[0].str;
    import dreads.commands : debugKnown;

    if (!debugKnown(sub, args.length))
        repUnknownSubcommand(o, "DEBUG", sub);
    else if (eqICDebug(sub, "SLEEP"))
    {
        // A real, blocking sleep on the event-loop thread — like Redis, the
        // whole server (every fiber) stalls, not just this connection.
        import core.thread : Thread;
        import core.time : usecs;
        import std.conv : to;

        double secs = 0;
        try
            secs = (cast(string) args[1].str).to!double;
        catch (Exception)
        {
        }
        if (secs > 0)
        {
            try
                Thread.sleep(usecs(cast(long)(secs * 1_000_000)));
            catch (Exception)
            {
            }
        }
        repSimple(o, "OK");
    }
    else if (eqICDebug(sub, "SET-ACTIVE-EXPIRE") && args.length >= 2)
    {
        import dreads.obj : gActiveExpire, gSweepExpired;

        gActiveExpire = args[1].str != "0" && gConfig.activeExpire;
        gSweepExpired = args[1].str != "0";
        repSimple(o, "OK");
    }
    else if (eqICDebug(sub, "DIGEST"))
    {
        import dreads.debugops : digestOf;
        import dreads.det : refreshWall;

        auto h = digestOf(myDbSlice(), refreshWall()).hex;
        repSimple(o, h[]);
    }
    else if (eqICDebug(sub, "DIGEST-VALUE"))
    {
        import dreads.debugops : Digest, digestOf;

        repArrayHeader(o, args.length - 1);
        foreach (ref a; args[1 .. $])
        {
            auto obj = (*c.dbp).lookup(a.str);
            auto h = (obj is null ? Digest.init : digestOf(obj)).hex;
            repSimple(o, h[]);
        }
    }
    else if (eqICDebug(sub, "RELOAD"))
    {
        foreach (ref a; args[1 .. $])
            if (!eqICDebug(a.str, "MERGE") && !eqICDebug(a.str, "NOFLUSH") && !eqICDebug(a.str, "NOSAVE"))
            {
                repError(o, "ERR DEBUG RELOAD only supports the MERGE, NOFLUSH and NOSAVE options.");
                return;
            }
        if (debugReload())
            repSimple(o, "OK");
        else
            repError(o, "ERR Error trying to load the RDB dump, check server logs.");
    }
    else if (eqICDebug(sub, "LOADAOF"))
    {
        if (debugLoadAof())
            repSimple(o, "OK");
        else
            repError(o, "ERR Error trying to load the AOF files, check server logs.");
    }
    else if (eqICDebug(sub, "POPULATE"))
    {
        long count, size;
        if (!parseLong(args[1].str, count) || count < 0
                || (args.length == 4 && (!parseLong(args[3].str, size) || size < 0 || size > 512 << 20)))
            repError(o, "ERR value is out of range, must be positive");
        else if (gReplicator !is null)
            repError(o, "ERR DEBUG POPULATE writes past the log, the other nodes would not have the keys");
        else
        {
            debugPopulate(c, count, args.length > 2 ? args[2].str : "key", cast(size_t) size);
            repSimple(o, "OK");
        }
    }
    else if (eqICDebug(sub, "STRINGMATCH-LEN") && args.length >= 3)
        repInt(o, globMatchAny(args[1].str, args[2].str) ? 1 : 0);
    else if (eqICDebug(sub, "OBJECT") && args.length >= 2)
    {
        import core.stdc.stdio : snprintf;

        auto obj = (*c.dbp).lookup(args[1].str);
        if (obj is null)
        {
            repError(o, "ERR no such key");
            return;
        }
        auto enc = objEncoding(obj);
        char[160] b = void;
        auto n = snprintf(b.ptr, b.length,
                "Value at:0x0 refcount:1 encoding:%.*s serializedlength:0 lru:0 lru_seconds_idle:0",
                cast(int) enc.length, enc.ptr);
        repSimple(o, b[0 .. n]);
    }
    else
    {
        // (for tests: what redis has and we have not is OK, and does nothing)
        repSimple(o, "OK");
    }
}

private __gshared char[32] gRunId; // of this process, for DREADS SHARDS

private void setRunId() nothrow // (a constructor of this module would be in a cycle)
{
    import std.random : unpredictableSeed;

    foreach (ref x; gRunId)
        x = "0123456789abcdef"[unpredictableSeed & 15];
}

/// DREADS SHARDS: what a client needs to send a command straight to the shard that owns its key. A map:
/// `id`, of this process, by which the client sees that an address leads to the same server; `slots`,
/// 16384; `shards`, the address of each. Shard s owns the slots (CRC16 of the key as in Redis Cluster)
/// from s * (slots / shards) on, the last one also the rest. No addresses: any connection is as good.
private void shardsCmd(ref Conn c, ref ByteBuffer o) nothrow
{
    import core.stdc.stdio : snprintf;
    import dreads.shard : gShardCount;

    repMapHeader(o, 3);
    repBulk(o, "id");
    repBulk(o, gRunId[]);
    repBulk(o, "slots");
    repInt(o, 16_384);
    repBulk(o, "shards");
    // (the address by which the client came is one that it can reach)
    const(char)[] host = gConfig.shardAnnounceIp;
    if (host.length == 0)
    {
        host = c.laddr[];
        size_t at = host.length;
        while (at > 0 && host[at - 1] != ':')
            at--;
        host = at > 1 && host[0] != '/' ? host[0 .. at - 1] : null;
        enum MAPPED = "[::ffff:"; // IPv4 on a listener of both
        if (host.length > MAPPED.length && host[0 .. MAPPED.length] == MAPPED)
            host = host[MAPPED.length .. $ - 1];
    }
    if (gConfig.shardPortBase == 0 || !sharded() || host.length == 0 || host.length > 255)
    {
        repArrayHeader(o, 0);
        return;
    }
    repArrayHeader(o, gShardCount);
    foreach (s; 0 .. gShardCount)
    {
        char[272] b = void;
        immutable n = snprintf(b.ptr, b.length, "%.*s:%u", cast(int) host.length, host.ptr,
                cast(uint)(gConfig.shardPortBase + s));
        repBulk(o, b[0 .. n]);
    }
}

/// Why CONFIG SET does nothing, with the name to blame.
private void repConfigRefused(ref ByteBuffer o, string name, string value, bool twice, bool fixed) nothrow
{
    import core.stdc.stdio : snprintf;

    o.append("-ERR CONFIG SET failed (possibly related to argument '");
    o.append(name);
    o.append("') - ");
    long v;
    if (twice)
        o.append("duplicate parameter");
    else if (fixed)
        o.append("can't set immutable config");
    else if (name == "maxmemory" || name == "lua-memory-limit" || name == "proto-max-bulk-len"
            || name == "auto-aof-rewrite-min-size" || name == "client-query-buffer-limit" || name == "stream-node-max-bytes")
        o.append("argument must be a memory value");
    else if (name == "maxclients" && parseLong(value, v) && v > 0 && v <= uint.max)
        o.append("The operating system is not able to handle the specified number of clients");
    else if (name == "client-output-buffer-limit")
    {
        import dreads.config : parseOutLimits;

        auto l = gConfig.outLimits;
        immutable why = parseOutLimits(value, l);
        o.append(why == 1 ? "Invalid client class specified in buffer limit configuration."
                : why == 2 ? "Wrong number of arguments in buffer limit configuration."
                : "Error in hard, soft or soft_seconds setting in buffer limit configuration.");
    }
    else if (name == "notify-keyspace-events")
        o.append("Invalid event class character. Use 'Ag$lshzxeKEtmdn'.");
    else
        foreach (ref m; gCfgMeta)
        {
            if (m.name != name)
                continue;
            if (m.values.length)
            {
                o.append("argument(s) must be one of the following: ");
                foreach (i, x; m.values)
                {
                    if (i)
                        o.append(", ");
                    o.append(x);
                }
            }
            else if (m.type == "bool")
                o.append("argument must be 'yes' or 'no'");
            else if (m.hasRange && parseLong(value, v))
            {
                char[96] b = void;
                immutable n = snprintf(b.ptr, b.length, "argument must be between %lld and %lld inclusive", m.lo, m.hi);
                o.append(b[0 .. n]);
            }
            else if (m.hasRange)
                o.append("argument couldn't be parsed into an integer");
            else
                o.append("unable to set the value");
            o.append("\r\n");
            return;
        }
    o.append("\r\n");
}

/// What CONFIG SET changed since the start, for CONFIG REWRITE. (Any shard's client may do either.)
private struct ConfigSet
{
    import core.internal.spinlock : SpinLock;

    private static shared SpinLock lock;
    private __gshared string[] names, values;

    static void put(string name, string value) nothrow @trusted
    {
        lock.lock();
        scope (exit)
            lock.unlock();
        foreach (i, n; names)
            if (n == name)
            {
                values[i] = value;
                return;
            }
        names ~= name;
        values ~= value;
    }

    static string write() nothrow @trusted
    {
        import dreads.config : rewriteConfigFile;

        lock.lock();
        scope (exit)
            lock.unlock();
        return rewriteConfigFile(names, values);
    }
}

private alias gConfigSet = ConfigSet;

/// The value of a directive that is a field of Config, by its name: `raftNodeId` is `raft-node-id`.
private void repConfigField(ref ByteBuffer o, string name) nothrow
{
    import core.stdc.stdio : snprintf;
    import dreads.config : Config;

    static string dashed(string s) pure
    {
        string r;
        foreach (ch; s)
            r ~= ch >= 'A' && ch <= 'Z' ? "-" ~ cast(char)(ch + 32) : [ch];
        return r;
    }

    alias Of(string f) = typeof(__traits(getMember, Config, f));
    switch (name)
    {
        static foreach (f; __traits(allMembers, Config))
            static if (is(Of!f == string) || is(Of!f : long))
            {
    case dashed(f):
                {
                    const v = __traits(getMember, gConfig, f);
                    static if (is(Of!f == bool))
                        return repBulk(o, v ? "yes" : "no");
                    else static if (is(Of!f == string))
                        return repBulk(o, v);
                    else
                    {
                        char[24] b = void;
                        return repBulk(o, b[0 .. snprintf(b.ptr, b.length, "%lld", cast(long) v)]);
                    }
                }
            }
    default:
        repBulk(o, "");
    }
}

/// CONFIG GET pattern | SET name value | REWRITE | RESETSTAT
private void configCmd(const(RVal)[] args, ref ByteBuffer o) nothrow
{
    import core.stdc.stdio : snprintf;

    if (args.length == 0)
    {
        repError(o, "ERR wrong number of arguments for 'config' command");
        return;
    }
    if (eqICDebug(args[0].str, "GET") && args.length >= 2)
    {
        // Iterate the SAME canonical registry CONFIG INFO uses, so the two commands
        // return the same directives in the same order (name, value) pairs.
        import dreads.cmdform : isWord;

        char[64] b = void;
        size_t matches = 0;
        foreach (ref m; gCfgMeta)
        {
            foreach (ref pat; args[1 .. $])
            {
                if (globMatchAny(pat.str, m.name) || isWord(pat.str, m.name))
                {
                    matches++;
                    break;
                }
            }
        }
        repMapHeader(o, matches); // CONFIG GET is a map -> %N in RESP3
        foreach (ref m; gCfgMeta)
        {
            const(char)[] as; // (a name in capitals is answered as it was asked for)
            foreach (ref pat; args[1 .. $])
            {
                if (globMatchAny(pat.str, m.name) || isWord(pat.str, m.name))
                {
                    as = isWord(pat.str, m.name) ? pat.str : m.name;
                    break;
                }
            }
            if (as is null)
                continue;
            immutable nm = m.name;
            repBulk(o, as);
            switch (nm)
            {
            case "port":
                auto n = snprintf(b.ptr, b.length, "%u", cast(uint) gConfig.port);
                repBulk(o, b[0 .. n]);
                break;
            case "appendonly":
                repBulk(o, gConfig.appendonly ? "yes" : "no");
                break;
            case "active-expire":
                repBulk(o, gConfig.activeExpire ? "yes" : gConfig.sweepExpired ? "sweep" : "no");
                break;
            case "active-eviction":
                repBulk(o, gConfig.activeEviction ? "yes" : "no");
                break;
            case "aof-use-rdb-preamble":
                repBulk(o, "no"); // accepted but inert — dreads' AOF is its own format
                break;
            case "appendfsync":
                repBulk(o, gConfig.appendfsync);
                break;
            case "rdb-version-check":
                repBulk(o, gConfig.rdbVersionCheck);
                break;
            case "appendfilename":
                repBulk(o, gConfig.appendfilename);
                break;
            case "dir":
                repBulk(o, gConfig.dir);
                break;
            case "maxmemory":
                auto n = snprintf(b.ptr, b.length, "%llu", gConfig.maxmemory);
                repBulk(o, b[0 .. n]);
                break;
            case "maxmemory-policy":
                repBulk(o, gConfig.maxmemoryPolicy);
                break;
            case "maxmemory-samples":
                repLong(o, b, gConfig.maxmemorySamples);
                break;
            case "lfu-log-factor":
                repLong(o, b, gConfig.lfuLogFactor);
                break;
            case "lfu-decay-time":
                repLong(o, b, gConfig.lfuDecayTime);
                break;
            case "lua-time-limit", "busy-reply-threshold":
                auto n = snprintf(b.ptr, b.length, "%lld", gConfig.luaTimeLimitMs);
                repBulk(o, b[0 .. n]);
                break;
            case "lua-memory-limit":
                auto n = snprintf(b.ptr, b.length, "%llu", gConfig.luaMemoryLimit);
                repBulk(o, b[0 .. n]);
                break;
            case "notify-keyspace-events":
                repBulk(o, gConfig.notifyKeyspaceEvents);
                break;
            case "lazyfree-lazy-server-del":
                repBulk(o, gConfig.lazyfreeLazyServerDel ? "yes" : "no");
                break;
            case "hash-max-listpack-entries", "hash-max-ziplist-entries":
                repLong(o, b, gConfig.hashMaxListpackEntries);
                break;
            case "hash-max-listpack-value", "hash-max-ziplist-value":
                repLong(o, b, gConfig.hashMaxListpackValue);
                break;
            case "list-max-listpack-size", "list-max-ziplist-size":
                repLong(o, b, gConfig.listMaxListpackSize);
                break;
            case "list-compress-depth":
                repLong(o, b, gConfig.listCompressDepth);
                break;
            case "set-max-intset-entries":
                repLong(o, b, gConfig.setMaxIntsetEntries);
                break;
            case "set-max-listpack-entries":
                repLong(o, b, gConfig.setMaxListpackEntries);
                break;
            case "set-max-listpack-value":
                repLong(o, b, gConfig.setMaxListpackValue);
                break;
            case "zset-max-listpack-entries", "zset-max-ziplist-entries":
                repLong(o, b, gConfig.zsetMaxListpackEntries);
                break;
            case "zset-max-listpack-value", "zset-max-ziplist-value":
                repLong(o, b, gConfig.zsetMaxListpackValue);
                break;
            case "tracking-table-max-keys":
                repLong(o, b, gConfig.trackingTableMaxKeys);
                break;
            case "stream-idmp-duration":
                repLong(o, b, gConfig.streamIdmpDuration);
                break;
            case "stream-idmp-maxsize":
                repLong(o, b, gConfig.streamIdmpMaxsize);
                break;
            case "stream-node-max-entries":
                repLong(o, b, gConfig.streamNodeMaxEntries);
                break;
            case "stream-node-max-bytes":
                auto n = snprintf(b.ptr, b.length, "%llu", gConfig.streamNodeMaxBytes);
                repBulk(o, b[0 .. n]);
                break;
            case "slowlog-log-slower-than":
                repLong(o, b, gConfig.slowlogLogSlowerThan);
                break;
            case "slowlog-max-len":
                repLong(o, b, gConfig.slowlogMaxLen);
                break;
            case "slowlog-entry-max-argc":
                repLong(o, b, gConfig.slowlogEntryMaxArgc);
                break;
            case "slowlog-entry-max-string-len":
                repLong(o, b, gConfig.slowlogEntryMaxStringLen);
                break;
            case "auto-aof-rewrite-percentage":
                repLong(o, b, gConfig.autoAofRewritePercentage);
                break;
            case "auto-aof-rewrite-min-size":
                repLong(o, b, gConfig.autoAofRewriteMinSize);
                break;
            case "proto-max-bulk-len":
                auto n = snprintf(b.ptr, b.length, "%llu", gConfig.protoMaxBulkLen);
                repBulk(o, b[0 .. n]);
                break;
            case "client-query-buffer-limit":
                auto n = snprintf(b.ptr, b.length, "%llu", gConfig.clientQueryBufferLimit);
                repBulk(o, b[0 .. n]);
                break;
            case "client-output-buffer-limit":
                ByteBuffer t;
                foreach (i, ref l; gConfig.outLimits)
                {
                    import dreads.config : OUT_CLASSES;

                    immutable k = snprintf(b.ptr, b.length, "%s%s %llu %llu %u", i ? " ".ptr : "".ptr,
                            OUT_CLASSES[i].ptr, l.hard, l.soft, l.seconds);
                    t.append(b[0 .. k]);
                }
                repBulk(o, cast(const(char)[]) t.data);
                break;
            case "acllog-max-len":
                auto n = snprintf(b.ptr, b.length, "%lld", gAclLogMaxLen);
                repBulk(o, b[0 .. n]);
                break;
            // Metadata-carried directives (no gConfig backing) — report stable
            // Redis-shaped values so CONFIG GET matches CONFIG INFO's directive set.
            case "activerehashing":
                repBulk(o, "yes"); // dreads rehashes incrementally, always on
                break;
            case "maxclients":
                repLong(o, b, gConfig.maxclients);
                break;
            case "timeout":
                repLong(o, b, gConfig.timeout);
                break;
            case "tcp-keepalive":
                repLong(o, b, gConfig.tcpKeepalive);
                break;
            case "databases":
                auto n = snprintf(b.ptr, b.length, "%d", cast(int) RESP_DBS);
                repBulk(o, b[0 .. n]);
                break;
            case "repl-diskless-load":
                repBulk(o, "disabled");
                break;
            case "dbfilename":
                repBulk(o, "dump.rdb");
                break;
            case "requirepass":
                repBulk(o, gConfig.requirePass);
                break;
            case "unixsocket":
                repBulk(o, gConfig.unixSocket);
                break;
            case "unixsocketperm":
                repBulk(o, b[0 .. snprintf(b.ptr, b.length, "%o", gConfig.unixSocketPerm)]);
                break;
            case "management-port":
                repLong(o, b, gConfig.mgmtPort);
                break;
            case "daemonize", "protected-mode":
                repBulk(o, "no");
                break;
            case "bind":
                repBulk(o, gConfig.bind.length ? gConfig.bind : "* -::*");
                break;
            case "save", "replicaof", "slaveof":
                repBulk(o, ""); // no scheduled RDB save / no auth / no legacy replicaof
                break;
            default:
                repConfigField(o, nm);
            }
        }
        return;
    }
    // CONFIG SET key value [key value ...] — Redis 7 accepts multiple pairs.
    if (eqICDebug(args[0].str, "SET") && args.length >= 3 && args.length % 2 == 1)
    {
        import std.uni : toLower;

        // apply one directive to `cfg`; 0 = ok, 1 = unknown, 2 = bad value, 3 = only at the start
        int applyOne(string lname, string value, ref typeof(gConfig) cfg, bool trial) nothrow
        {
            if (lname == "acllog-max-len") // maps to the ACL LOG cap, not gConfig
            {
                long v;
                if (parseLong(value, v) && v >= 0)
                {
                    if (!trial)
                        gAclLogMaxLen = v; // no retroactive trim of existing entries
                    return 0;
                }
                return 2;
            }
            if (!isRuntimeSettable(lname))
            {
                // COMPAT MODE: a known Valkey param we don't model returns OK and
                // does nothing (an explicit shim, not real support); a genuinely
                // unknown name is still rejected.
                if (isCompatModeParam(lname))
                    return 0;
                foreach (ref m; gCfgMeta)
                    if (m.name == lname)
                        return 3;
                return 1;
            }
            foreach (ref m; gCfgMeta)
            {
                long v;
                if (m.name == lname && m.hasRange && parseLong(value, v) && (v < m.lo || v > m.hi))
                    return 2;
            }
            if (lname == "notify-keyspace-events")
            {
                import dreads.notify : parseNotifyFlags;

                uint flags;
                if (!parseNotifyFlags(value, flags) && value != `""`)
                    return 2;
            }
            bool ok = false;
            try
                ok = applyDirective(lname, value, cfg);
            catch (Exception)
            {
            }
            if (ok && lname == "maxclients")
            {
                import dreads.limits : filesFor;

                ok = filesFor(cfg.maxclients) >= cfg.maxclients;
            }
            return ok ? 0 : 2;
        }

        import dreads.alloc : gThreadsPolicy;

        // all of it or nothing: first to a copy
        auto trial = gConfig;
        string[] names, values;
        for (size_t i = 1; i + 1 < args.length; i += 2)
        {
            string lname, value;
            try
            {
                lname = (cast(string) args[i].str).idup.toLower;
                value = (cast(string) args[i + 1].str).idup;
            }
            catch (Exception)
            {
            }
            immutable rc = applyOne(lname, value, trial, true);
            if (rc == 1)
            {
                o.append("-ERR Unknown option or number of arguments for CONFIG SET - '");
                foreach (ch; lname)
                    o.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
                o.append("'\r\n");
                return;
            }
            bool twice;
            foreach (n; names)
                twice |= n == lname;
            if (rc >= 2 || twice)
            {
                repConfigRefused(o, lname, value, twice, rc == 3);
                return;
            }
            names ~= lname;
            values ~= value;
        }
        foreach (i, n; names)
            if (n == "requirepass")
            {
                // a change of the user "default", as any other: everywhere, and in the log
                ByteBuffer cmd, reply;
                passCommand(cmd, values[i]);
                aclChange(cmd.data, reply);
                if (reply.length && reply.data[0] == '-')
                    return o.append(reply.data);
            }
        foreach (i, n; names)
        {
            cast(void) applyOne(n, values[i], gConfig, false);
            if (!isCompatModeParam(n))
                gConfigSet.put(n, values[i]);
        }
        accessClock(); // (the policy may count uses now)
        if (gThreadsPolicy && gConfig.maxmemory != 0)
            partsTellAll();
        aofSyncPolicy();
        slowlogSettle();
        laneSettle();
        outLimitsSettle();
        import dreads.notify : parseNotifyFlags, notifyFlagsToString;
        import dreads.obj : gActiveExpire, gActiveEviction, gSweepExpired;

        gActiveExpire = gConfig.activeExpire; // mirror the runtime toggles
        gSweepExpired = gConfig.sweepExpired;
        gActiveEviction = gConfig.activeEviction;
        if (parseNotifyFlags(gConfig.notifyKeyspaceEvents, gNotifyFlags))
        {
            // store back the CANONICAL form so CONFIG GET round-trips normalized
            // (Redis: `KA` -> `AK`, `EA` -> `AE`, class flags in a fixed order).
            char[24] fb = void;
            gConfig.notifyKeyspaceEvents = notifyFlagsToString(gNotifyFlags, fb[]).idup;
        }
        {
            import dreads.notify : syncNotifyGate;

            syncNotifyGate();
        }
        repSimple(o, "OK");
        return;
    }
    if (eqICDebug(args[0].str, "REWRITE"))
    {
        import dreads.config : gConfigFile;

        if (!gConfigFile.length)
            return repError(o, "ERR The server is running without a config file");
        const why = gConfigSet.write();
        if (why is null)
            return repSimple(o, "OK");
        ByteBuffer e;
        e.append("ERR Rewriting config file: ");
        foreach (ch; why)
            e.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
        return repError(o, cast(const(char)[]) e.data);
    }
    if (eqICDebug(args[0].str, "RESETSTAT"))
    {
        if (eqICDebug(args[0].str, "RESETSTAT"))
        {
            import dreads.info : resetInfoStats;
            import dreads.obj : gExpiredKeys, gExpiredFields;

            resetCmdStats(); // clear INFO commandstats counters
            resetErrorStats(); // clear errorstats + total_error_replies
            gExpiredKeys = 0;
            gExpiredFields = 0;
            resetInfoStats();
        }
        repSimple(o, "OK");
        return;
    }
    if (eqICDebug(args[0].str, "HELP"))
    {
        repHelp!"CONFIG"(o);
        return;
    }
    if (eqICDebug(args[0].str, "INFO"))
    {
        configInfo(args[1 .. $], o);
        return;
    }
    repUnknownSubcommand(o, "CONFIG", args.length ? args[0].str : "");
}

// CONFIG INFO metadata: enough shape (name/type/values/range) for tooling and
// the Valkey suite's type probes; not an exhaustive mirror of Valkey's table.
private struct CfgMeta
{
    string name;
    string type; // bool | numeric | string | enum | special
    immutable(string)[] values; // enum choices
    bool hasRange;
    long lo, hi;
    immutable(string)[] flags; // e.g. immutable | sensitive | alias
    string aliasName; // the paired name for aliased directives ("" = none)
}

// Single canonical, ORDERED config registry. BOTH `CONFIG GET` and `CONFIG INFO`
// iterate this one list, so the two commands always return the same directives in
// the same order (the "CONFIG INFO ordering is consistent across calls" contract).
// The `-ziplist-` names are the legacy aliases of the `-listpack-` ones (carried
// as plain numeric entries — CONFIG GET maps them to the same gConfig field).
private static immutable CfgMeta[] gCfgMeta = [
    {"appendonly", "bool"},
    {"appendfsync", "enum", ["always", "everysec", "no"]},
    {"appendfilename", "string"},
    {"aof-use-rdb-preamble", "bool"},
    {"client-output-buffer-limit", "string"},
    {"slowlog-log-slower-than", "numeric", null, true, -1, long.max},
    {"slowlog-max-len", "numeric", null, true, 0, long.max},
    {"slowlog-entry-max-argc", "numeric", null, true, 2, long.max},
    {"slowlog-entry-max-string-len", "numeric", null, true, 0, long.max},
    {"auto-aof-rewrite-percentage", "numeric", null, true, 0, int.max},
    {"auto-aof-rewrite-min-size", "numeric", null, true, 0, long.max},
    {"acllog-max-len", "numeric", null, true, 0, long.max},
    {"active-expire", "bool"},
    {"active-eviction", "bool"},
    {"activerehashing", "bool"},
    {"lazyfree-lazy-server-del", "bool"},
    {"port", "numeric", null, true, 0, 65_535},
    {"maxclients", "numeric", null, true, 1, uint.max},
    {"timeout", "numeric", null, true, 0, int.max},
    {"tcp-keepalive", "numeric", null, true, 0, int.max},
    {"maxmemory", "numeric", null, true, 0, long.max},
    {"maxmemory-policy", "enum", [
        "noeviction", "allkeys-lru", "volatile-lru", "allkeys-lfu", "volatile-lfu", "allkeys-random",
        "volatile-random", "volatile-ttl"
    ]},
    {"maxmemory-samples", "numeric", null, true, 1, 64},
    {"lfu-log-factor", "numeric", null, true, 0, int.max},
    {"lfu-decay-time", "numeric", null, true, 0, int.max},
    {"proto-max-bulk-len", "numeric", null, true, 0, long.max},
    {"client-query-buffer-limit", "numeric", null, true, 0, long.max},
    {"lua-time-limit", "numeric", null, true, 0, long.max},
    {"busy-reply-threshold", "numeric", null, true, 0, long.max},
    {"lua-memory-limit", "numeric", null, true, 0, long.max},
    {"hash-max-listpack-entries", "numeric", null, true, 0, long.max},
    {"hash-max-listpack-value", "numeric", null, true, 0, long.max},
    {"hash-max-ziplist-entries", "numeric", null, true, 0, long.max},
    {"hash-max-ziplist-value", "numeric", null, true, 0, long.max},
    {"list-max-listpack-size", "numeric", null, true, long.min, long.max},
    {"list-max-ziplist-size", "numeric", null, true, long.min, long.max},
    {"list-compress-depth", "numeric", null, true, 0, long.max},
    {"set-max-intset-entries", "numeric", null, true, 0, long.max},
    {"set-max-listpack-entries", "numeric", null, true, 0, long.max},
    {"set-max-listpack-value", "numeric", null, true, 0, long.max},
    {"zset-max-listpack-entries", "numeric", null, true, 0, long.max},
    {"zset-max-listpack-value", "numeric", null, true, 0, long.max},
    {"zset-max-ziplist-entries", "numeric", null, true, 0, long.max},
    {"zset-max-ziplist-value", "numeric", null, true, 0, long.max},
    {"tracking-table-max-keys", "numeric", null, true, 0, long.max},
    {"stream-node-max-entries", "numeric", null, true, 0, long.max},
    {"stream-node-max-bytes", "numeric", null, true, 0, long.max},
    {"stream-idmp-duration", "numeric", null, true, 1, 86_400},
    {"stream-idmp-maxsize", "numeric", null, true, 1, 10_000},
    {"dir", "string"},
    {"dbfilename", "string"},
    {"rdb-version-check", "enum", ["strict", "relaxed"]},
    {"repl-diskless-load", "enum", ["disabled", "on-empty-db", "swapdb"]},
    {"save", "special"},
    {"notify-keyspace-events", "special"},
    {"databases", "numeric", null, true, 1, 65_535, ["immutable"]},
    {"bind", "string", null, false, 0, 0, ["immutable"]},
    {"unixsocket", "string", null, false, 0, 0, ["immutable"]},
    {"unixsocketperm", "string", null, false, 0, 0, ["immutable"]},
    {"daemonize", "bool", null, false, 0, 0, ["immutable"]},
    {"protected-mode", "bool", null, false, 0, 0, ["immutable"]},
    {"logfile", "string", null, false, 0, 0, ["immutable"]},
    {"aclfile", "string", null, false, 0, 0, ["immutable"]},
    {"tls-port", "numeric", null, true, 0, 65_535, ["immutable"]},
    {"tls-cert-file", "string", null, false, 0, 0, ["immutable"]},
    {"tls-key-file", "string", null, false, 0, 0, ["immutable"]},
    {"tls-ca-cert-file", "string", null, false, 0, 0, ["immutable"]},
    {"tls-auth-clients", "enum", ["no", "optional", "yes"], false, 0, 0, ["immutable"]},
    {"cluster-enabled", "bool", null, false, 0, 0, ["immutable"]},
    {"cluster-nodes", "string", null, false, 0, 0, ["immutable"]},
    {"cluster-proxy", "bool", null, false, 0, 0, ["immutable"]},
    {"shards", "numeric", null, false, 0, 0, ["immutable"]},
    {"threads", "numeric", null, false, 0, 0, ["immutable"]},
    {"shard-pin", "bool", null, false, 0, 0, ["immutable"]},
    {"shard-port-base", "numeric", null, false, 0, 0, ["immutable"]},
    {"shard-announce-ip", "string", null, false, 0, 0, ["immutable"]},
    {"synchronous", "enum", ["off", "normal", "full"], false, 0, 0, ["immutable"]},
    {"fsync-backend", "enum", ["threadpool", "io_uring"], false, 0, 0, ["immutable"]},
    {"persist-scripts", "bool", null, false, 0, 0, ["immutable"]},
    {"raft-node-id", "numeric", null, false, 0, 0, ["immutable"]},
    {"raft-peers", "string", null, false, 0, 0, ["immutable"]},
    {"raft-port", "numeric", null, false, 0, 0, ["immutable"]},
    {"raft-compress", "bool", null, false, 0, 0, ["immutable"]},
    {"mqtt-port", "numeric", null, false, 0, 0, ["immutable"]},
    {"mqtt-tls-port", "numeric", null, false, 0, 0, ["immutable"]},
    {"mqtt-ws-port", "numeric", null, false, 0, 0, ["immutable"]},
    {"mqtt-durable-queue", "bool", null, false, 0, 0, ["immutable"]},
    {"amqp-port", "numeric", null, false, 0, 0, ["immutable"]},
    {"amqp-tls-port", "numeric", null, false, 0, 0, ["immutable"]},
    {"amqp-durable-unacked", "bool", null, false, 0, 0, ["immutable"]},
    {"kafka-port", "numeric", null, false, 0, 0, ["immutable"]},
    {"kafka-tls-port", "numeric", null, false, 0, 0, ["immutable"]},
    {"kafka-shard-ports", "bool", null, false, 0, 0, ["immutable"]},
    {"kafka-retention-check-interval-ms", "numeric", null, false, 0, 0, ["immutable"]},
    {"kafka-require-sasl", "bool", null, false, 0, 0, ["immutable"]},
    {"sqs-port", "numeric", null, false, 0, 0, ["immutable"]},
    {"sqs-bind", "string", null, false, 0, 0, ["immutable"]},
    {"management-port", "numeric", null, false, 0, 0, ["immutable"]},
    {"dashboard", "bool", null, false, 0, 0, ["immutable"]},
    {"dashboard-port", "numeric", null, false, 0, 0, ["immutable"]},
    {"requirepass", "string", null, false, 0, 0, ["sensitive"]},
    {"replicaof", "string", null, false, 0, 0, null, "slaveof"},
    {"slaveof", "string", null, false, 0, 0, ["alias"], "replicaof"},
];

/// CONFIG INFO [name-or-glob ...] — array of per-directive metadata maps.
private void configInfo(const(RVal)[] pats, ref ByteBuffer o) nothrow
{
    static bool hit(const(RVal)[] pats, string nm) nothrow
    {
        if (pats.length == 0)
            return true;
        foreach (ref p; pats)
            if (globMatchAny(p.str, nm))
                return true;
        return false;
    }

    size_t matches = 0;
    foreach (ref m; gCfgMeta)
        if (hit(pats, m.name))
            matches++;
    repArrayHeader(o, matches);
    foreach (ref m; gCfgMeta)
    {
        if (!hit(pats, m.name))
            continue;
        // name + type + flags are always present; values/range/alias vary
        auto pairs = 3 + (m.values.length ? 1 : 0) + (m.hasRange ? 1 : 0)
            + (m.aliasName.length ? 1 : 0);
        repMapHeader(o, pairs);
        repBulk(o, "name");
        repBulk(o, m.name);
        repBulk(o, "type");
        repBulk(o, m.type);
        if (m.values.length)
        {
            repBulk(o, "values");
            repArrayHeader(o, m.values.length);
            foreach (v; m.values)
                repBulk(o, v);
        }
        if (m.hasRange)
        {
            repBulk(o, "range");
            repArrayHeader(o, 2);
            repInt(o, m.lo);
            repInt(o, m.hi);
        }
        repBulk(o, "flags");
        repArrayHeader(o, m.flags.length);
        foreach (f; m.flags)
            repBulk(o, f);
        if (m.aliasName.length)
        {
            repBulk(o, "alias");
            repBulk(o, m.aliasName);
        }
    }
}

// ---------------------------------------------------------------------------
// maxmemory / LRU eviction (jemalloc-backed accounting; Linux only)
// ---------------------------------------------------------------------------

import dreads.mem : usedMemory; // jemalloc accounting (shared with INFO)

/// Of the hash `key` some fields have run out: may they go now? Without raft yes, and the log is told. With it
/// as a key does (expireReap): when the log says so. (A node that took them out when it read them lost what an
/// entry it had yet to hear of had renewed, and was no longer like the others.)
private bool fieldsGo(scope const(char)[] key, ref SmallHash h, ulong now, ubyte db) @nogc nothrow
{
    import dreads.obj : tLogLoads;

    if (gReplicator !is null)
        return expireReap(key, db);
    if (tLogLoads || !myAof().enabled)
        return true;
    static ByteBuffer del, names; // TLS
    del.clear();
    names.clear();
    size_t n = 2;
    h.eachDue(now, (scope const(char)[] f) { n++; repBulk(names, f); });
    repArrayHeader(del, n);
    repBulk(del, "HDEL");
    repBulk(del, key);
    del.append(names.data);
    myAof().append(del.data);
    return true;
}

/// A log has been read and is open again: what has run out meanwhile goes, and the log is told.
private void dropOverdue(Keyspace[] dbs, ref Aof log) nothrow
{
    import dreads.det : freezeClock, refreshWall;
    import dreads.notify : gNotifyDb;
    import dreads.obj : gExpireReapHook, gFieldsGoHook;

    auto hook = gExpireReapHook;
    auto fields = gFieldsGoHook;
    auto db = gNotifyDb;
    tAof = &log;
    gExpireReapHook = &expireReap;
    gFieldsGoHook = &fieldsGo;
    freezeClock(refreshWall());
    foreach (ref ks; dbs)
    {
        gNotifyDb = ks.db;
        ks.dropOverdue();
    }
    gNotifyDb = db;
    gExpireReapHook = hook;
    gFieldsGoHook = fields;
    tAof = null;
}

private size_t gEvictCursor; // TLS: eviction walks THIS shard's keyspace only

// Set by raftServerWrite, which wakes nobody (to stay @nogc); the periodic timer
// does it. Avoids waking the raft loop when nothing is pending.
private bool gExpireDelPending; // TLS: per-shard active-expire state

/// Approximate LRU eviction: sample live keys, evict the coldest, repeat.
/// Returns false when memory stays over the limit (noeviction, or nothing
/// evictable under volatile-lru).
// Master-authoritative reap decision — installed as obj.gExpireReapHook. Given an
// expired `key` in db `db`, it propagates the DELETE side effect and returns
// whether the data layer should delete `key` locally NOW. This is what keeps a
// key's death a single agreed truth instead of a per-node clock race.
private bool expireReap(scope const(char)[] key, ubyte db) @nogc nothrow
{
    import dreads.obj : gApplying;

    // Deterministic apply re-execution: every node reaps identically under the
    // entry's injected clock, so delete in place — no fresh DEL to propagate.
    if (gApplying)
        return true;
    if (gReplicator is null)
    {
        // standalone: the DEL is the master's own — log it, then delete locally.
        if (myAof().enabled)
        {
            static ByteBuffer del; // TLS
            del.clear();
            repArrayHeader(del, 2);
            repBulk(del, "DEL");
            repBulk(del, key);
            myAof().append(del.data);
        }
        return true;
    }
    // The leader puts a look at the key in the log. Applied, with the entry's
    // clock, it finds the time is up and removes the key: on every node, at the
    // same point of the log. (Neither a DEL nor removing it here right away would
    // do: a write to the key may be in the log already, before or after this.)
    if (gReplicator.isLeader && !reapAsked(key, db))
    {
        noteExpired(key); // from now on nobody sees it: a change for WATCH
        static ByteBuffer look; // TLS
        look.clear();
        repArrayHeader(look, 2);
        repBulk(look, "EXISTS");
        repBulk(look, key);
        if (raftServerWrite(look.data, db))
            reapsOut(1);
        else
            *tReapLast = 0; // no room: the next access asks again
    }
    return false; // reads as nil meanwhile; a follower waits for the leader
}

// The log is asked once per key and second, however often it is read meanwhile; and again
// once it has answered: a key made anew may run out within that second too, and who
// watches it must be told.
private ulong[256] tReapAsked; // TLS: [hash and db : 44][second : 20]
private __gshared ulong[64][T_PARTS] gReapAsked; // the same with threads: of the partition that is held
private ulong* tReapLast;
private uint tReapsOut; // asked and not yet answered (or never, if another leads now)
private shared int gReapsOut; // the same with threads: whoever asks, the main thread hears the answer

private void reapsOut(int by) @nogc nothrow
{
    import core.atomic : atomicOp;

    if (gThreadsPolicy)
    {
        if (gReplicator.isLeader) // (the others hear of the leader's)
            gReapsOut.atomicOp!"+="(by);
    }
    else if (by > 0 || tReapsOut)
        tReapsOut += by;
}

private ulong* reapSlot(ulong hash) @nogc nothrow @trusted
{
    import dreads.shard : tShard;

    if (!gThreadsPolicy)
        return &tReapAsked[cast(uint)(hash >> 20) & 255];
    assert(tInPart, "whose key is it?");
    return &gReapAsked[tShard][cast(uint)(hash >> 20) & 63];
}

private bool reapAsked(scope const(char)[] key, ubyte db) @nogc nothrow
{
    immutable h = reapHash(key, db);
    immutable mark = (h & ~0xF_FFFFUL) | ((nowMs() >> 10) & 0xF_FFFF);
    tReapLast = reapSlot(h);
    if (*tReapLast == mark)
        return true;
    *tReapLast = mark;
    return false;
}

private void reapAnswered(scope const(char)[] key, ubyte db) @nogc nothrow
{
    reapsOut(-1);
    immutable h = reapHash(key, db);
    auto at = reapSlot(h);
    if (((*at ^ h) & ~0xF_FFFFUL) == 0)
        *at = 0;
}

private ulong reapHash(scope const(char)[] key, ubyte db) @nogc nothrow
{
    return plainHash(key) ^ (ulong(db) * 0x9E37_79B9_7F4A_7C15UL);
}

// Into the raft log, from any thread, without yielding. False: no room.
private bool raftServerWrite(scope const(ubyte)[] cmd, ushort db) @nogc nothrow
{
    import dreads.shard : tShard, shardTryEnqueue;

    gExpireDelPending = true; // the timer wakes the consumer
    if (gThreadsPolicy)
    {
        if (tThread == 0)
            return gReplicator.proposeServerWrite(cmd, db);
        static ByteBuffer t; // TLS
        t.clear();
        t.append((&db)[0 .. 1]);
        t.append(cmd);
        return gThreadIn[0].lanes[tThread].push(t.data, null, 0, TMsg.raftServer);
    }
    if (tShard == 0)
        return gReplicator.proposeServerWrite(cmd, db);
    static ByteBuffer b; // TLS
    b.clear();
    b.append((&db)[0 .. 1]);
    b.append(cmd);
    return shardTryEnqueue(0, b.data, null, 0, ShardMsg.raftServer);
}

/// The clock of the keys' last use, of the kind that the policy needs.
private void accessClock() nothrow
{
    import dreads.commands : isLfuPolicy;
    import dreads.obj : gLfuDecayTime, gLfuLogFactor, setAccessClock;
    import dreads.stream : nowMs;

    gLfuLogFactor = gConfig.lfuLogFactor;
    gLfuDecayTime = gConfig.lfuDecayTime;
    setAccessClock(nowMs(), isLfuPolicy(gConfig.maxmemoryPolicy));
}

/// Which key goes first: the one unused for longest, the least used, the first to expire, or any.
private enum EvictBy
{
    lru,
    lfu,
    ttl,
    random,
}

// volatile-* only touches keys with a TTL
private void evictionMode(out bool volatileOnly, out EvictBy by) nothrow
{
    import std.algorithm.searching : endsWith, startsWith;

    auto p = gConfig.maxmemoryPolicy;
    volatileOnly = p.startsWith("volatile-");
    by = p.endsWith("-random") ? EvictBy.random : p.endsWith("-ttl") ? EvictBy.ttl
        : p.endsWith("-lfu") ? EvictBy.lfu : EvictBy.lru;
}

// Evict one victim from `ks` per the policy: sample some (maxmemory-samples) live keys from a
// rotating cursor, pick by LRU/LFU (or at random), propagate DEL, notify, count.
// Returns false when nothing is evictable (empty, or volatile-only with no TTLs).
private bool evictOneVictim(ref Keyspace ks, bool volatileOnly, EvictBy by) nothrow
{
    bool reaped;
    auto victim = pickVictim(ks, volatileOnly, by, reaped);
    if (reaped)
        return true;
    if (victim is null)
        return false; // nothing evictable
    // Built BEFORE ks.d.del below (victim is a non-owning slice freed by del).
    if (myAof().enabled)
    {
        static ByteBuffer delCmd; // TLS scratch
        delCmd.clear();
        repArrayHeader(delCmd, 2);
        repBulk(delCmd, "DEL");
        repBulk(delCmd, victim);
        myAof().append(delCmd.data);
    }
    noteEvicted(victim);
    if (auto v = ks.d.get(victim))
        ks.disarmExpire(victim, v.expireAtMs);
    noteWriteKey(victim); // (`victim` is the key's own bytes)
    ks.d.del(victim);
    return true;
}

/// The key `victim` is evicted: tell who wants to know. (gNotifyDb: its database.)
private void noteEvicted(scope const(char)[] victim) nothrow
{
    import dreads.notify : notifyKeyspaceEvent, NClass;
    import dreads.obj : gEvictedKeys;

    notifyKeyspaceEvent(NClass.evicted, "evicted", victim);
    if (tTrackOn) // CLIENT TRACKING: an evicted key invalidates cached copies
        trackServerChange(victim);
    gEvictedKeys++;
}

// UNDER RAFT the leader only chooses the keys: they go by a transaction of DELs in
// the log, on every node at the same point. A key that one node dropped by itself
// would be missing there for the entries still on their way (COPY, INCR...).
private struct EvictAsk
{
    ulong first; // hash of its first DEL
    ulong at; // when, ms (0: free)
    uint keys;
}

private EvictAsk[8] tEvictAsks; // TLS: transactions on their way

/// (after an entry was applied, and each second) This shard's memory, for shardIsFull;
/// on the leader, choose what goes when it nears the limit.
pragma(inline, false)
private void raftMakeRoom() nothrow
{
    import core.atomic : atomicStore, MemoryOrder;
    import dreads.shard : gShardRoom, memLimit, tShard;

    enum BATCH = 64;
    immutable used = usedMemory();
    immutable limit = memLimit();
    auto room = &gShardRoom[tShard];
    atomicStore!(MemoryOrder.raw)(room.used, used);
    if (used <= limit)
        atomicStore!(MemoryOrder.raw)(room.nothingLeft, false);
    // a little early: the keys go only once the log has been round the nodes
    immutable goal = limit - limit / 32;
    if (gConfig.maxmemory == 0 || used <= goal || gConfig.maxmemoryPolicy == "noeviction"
            || !gReplicator.isLeader || tScriptHold)
        return;
    immutable now = nowMs();
    size_t asked = 0;
    foreach (ref a; tEvictAsks)
    {
        if (a.at != 0 && now - a.at > 2000)
            a.at = 0; // lost (no room in a queue, another leader)
        if (a.at != 0)
            asked += a.keys;
    }
    size_t keys = 0;
    foreach (ref d; myDbSlice())
        keys += d.length;
    if (keys == 0)
        return atomicStore!(MemoryOrder.raw)(room.nothingLeft, used > limit);
    immutable size_t need = cast(size_t)((used - goal) / (used / keys + 1)) + 1;
    // in batches: not a transaction for each key while it stays at the limit
    if (need <= asked || (asked != 0 && need - asked < BATCH / 4))
        return;
    size_t left = need - asked;
    if (left < BATCH / 4)
        left = keys / 64 < left ? left : keys / 64 < BATCH / 4 ? keys / 64 : BATCH / 4;
    bool volatileOnly;
    EvictBy by;
    evictionMode(volatileOnly, by);
    bool any = asked != 0;
    foreach (ref d; myDbSlice())
        foreach (ref a; tEvictAsks)
        {
            if (left == 0)
                break;
            if (a.at != 0)
                continue;
            ByteBuffer dels;
            uint n = 0;
            ulong first;
            while (n < BATCH && n < left && dels.length < 3000)
            {
                bool reaped;
                auto victim = pickVictim(d, volatileOnly, by, reaped);
                any |= reaped || victim !is null;
                if (victim is null)
                    break; // (reaped: it asked the log by itself)
                ByteBuffer del;
                repArrayHeader(del, 2);
                repBulk(del, "DEL");
                repBulk(del, victim);
                if (n++ == 0)
                    first = plainHash(cast(const(char)[]) del.data);
                repBulk(dels, cast(const(char)[]) del.data);
            }
            if (n == 0)
                break; // the next database
            ByteBuffer unit;
            repArrayHeader(unit, 2 + n);
            repBulk(unit, "MULTI");
            repBulk(unit, ""); // no watched keys
            unit.append(dels.data);
            if (!raftServerWrite(unit.data, cast(ushort) d.db))
                return; // no room in the queue: after the next entry
            a = EvictAsk(first, now, n);
            left -= n;
        }
    atomicStore!(MemoryOrder.raw)(room.nothingLeft, !any && used > limit);
    if (tShard == 0)
        gReplicator.nudgeProposals();
    else
    {
        import dreads.shard : shardWake;

        shardWake(0);
    }
}

/// Is this transaction one raftMakeRoom asked for?
private bool evictionArrived(const ref RVal unit) nothrow
{
    ulong h = 0;
    foreach (ref a; tEvictAsks)
        if (a.at != 0)
        {
            if (h == 0)
                h = plainHash(unit.arr[2].str);
            if (a.first == h)
            {
                a.at = 0;
                return true;
            }
        }
    return false;
}

/// A key to evict: null if there is none, or (`reaped`) one that had expired went.
private const(char)[] pickVictim(ref Keyspace ks, bool volatileOnly, EvictBy by, out bool reaped) nothrow
{
    gNotifyDb = ks.db; // "evicted" fires on the victim db's channel
    auto cap = ks.d.capacity;
    if (cap == 0 || ks.length == 0)
        return null;
    const(char)[] victim;
    ulong lowest = ulong.max;
    import dreads.obj : lfuCount;

    immutable samples = gConfig.maxmemorySamples;
    size_t seen = 0;
    size_t i = gEvictCursor % cap;
    size_t scanned = 0;
    import dreads.det : detNow = now;

    while (seen < samples && scanned < cap)
    {
        if (ks.d.slotLive(i))
        {
            auto obj = ks.d.valAt(i);
            // An already-expired key sampled during the eviction scan is reaped
            // for free — clean the dead before evicting the living (no live data
            // lost). lookup() does the disarm+del+notify+expired-count.
            if (obj.expireAtMs != 0 && detNow() >= obj.expireAtMs)
            {
                cast(void) ks.lookup(ks.d.keyAt(i));
                gEvictCursor = i + 1;
                reaped = true;
                return null;
            }
            if (!volatileOnly || obj.expireAtMs != 0)
            {
                seen++;
                if (by == EvictBy.random)
                {
                    victim = ks.d.keyAt(i);
                    break;
                }
                immutable ulong rank = by == EvictBy.lru ? obj.lruSecs
                    : by == EvictBy.lfu ? lfuCount(obj.lruSecs) : obj.expireAtMs;
                if (rank <= lowest)
                {
                    lowest = rank;
                    victim = ks.d.keyAt(i);
                }
            }
        }
        i = (i + 1) % cap;
        scanned++;
    }
    gEvictCursor = i + 1;
    return victim;
}

// Write path: free memory synchronously before an allocating write. Evicts across
// every database (like Redis samples all dbs); budgeted so one command can't stall.
private bool freeMemoryIfNeeded() nothrow
{
    import core.time : MonoTime;
    import dreads.shard : memLimit;

    if (gThreadsPolicy)
        return partsMakeRoom();
    immutable limit = memLimit();
    if (usedMemory() <= limit)
        return true;
    if (gConfig.maxmemoryPolicy == "noeviction")
        return false;
    // The OOM gate runs before dispatch sets the per-command clock, so refresh it
    // here — evictOneVictim reaps expired keys it samples (against detNow()).
    refreshDetClock();
    bool volatileOnly;
    EvictBy by;
    evictionMode(volatileOnly, by);
    // A key table that doubles jumps by megabytes at once: thousands of keys have to
    // go, so the budget is time, not a count (which refused writes meanwhile).
    MonoTime until;
    for (uint round = 1;; round++)
    {
        // Evict across EVERY database (Redis samples all dbs), not just db 0.
        bool any = false;
        foreach (ref d; myDbSlice())
        {
            if (usedMemory() <= limit)
                return true;
            if (evictOneVictim(d, volatileOnly, by))
                any = true;
        }
        if (!any)
            break; // nothing evictable in any db
        if (round == 128)
            until = MonoTime.currTime + 10.msecs;
        else if (round % 128 == 0 && MonoTime.currTime > until)
            break;
    }
    return usedMemory() <= limit;
}

// Timer path (opt-in `active-eviction`): Redis evicts on a cron too — a key can
// be dropped without a subsequent write. Sweeps every db. CLIENT PAUSE holds it
// back: no eviction while a pause window is open (the effect waits for unpause).
// Active-expire sweep of the databases THIS thread owns (phase 2.5c: every
// shard runs its own maintenance — the main thread's timers only see shard 0's
// slice, so a TTL'd key on shard 2 would otherwise never actively expire and
// its `expired` notification would never fire).
private bool maintExpireTick() @trusted nothrow
{
    import dreads.det : freezeClock, refreshWall;
    import core.time : MonoTime, seconds, usecs;
    import dreads.obj : gActiveExpire, gSweepExpired;

    // Cheap early-out: with active expiry off (the default) this fast timer
    // must do NOTHING — no clock read, no db sweep, no flush.
    if (!gActiveExpire && !gSweepExpired)
        return false;
    // Master-authoritative: ONLY the leader actively reaps and propagates
    // the expiry DELs; a follower applies those from the log and never
    // self-expires (that would fork the truth about a key's life).
    if (gReplicator !is null && !gReplicator.isLeader)
        return false;
    freezeClock(refreshWall()); // this cycle's clock (the cached one stands still while no command comes)
    // A CLIENT PAUSE freezes replicated mutation: active expiry (an expiry
    // is a propagated DEL) is held until the window lifts, like eviction.
    immutable paused = gPauseUntilMs != 0 && nowMs() < gPauseUntilMs;
    if (paused || tScriptHold) // a script must not see keys vanish either
        return false;
    // In raft each key is an entry of the log. No more are asked for than it takes in, or
    // they would keep the leader from its work: the next when most of the last are back.
    enum AT_ONCE = 500;
    static bool more; // TLS
    static MonoTime last;
    immutable begin = MonoTime.currTime, until = begin + (gThreadsPolicy ? 500 / T_PARTS : 500).usecs;
    if (gReplicator !is null && begin - last > 3.seconds) // (those will not come any more)
    {
        tReapsOut = 0;
        atomicStore(gReapsOut, 0);
    }
    int reaps = gThreadsPolicy ? atomicLoad!(MemoryOrder.raw)(gReapsOut) : cast(int) tReapsOut;
    if (reaps < 0) // (answers to who led before)
        reaps = 0;
    immutable sweeps = gSweepExpired && (gReplicator is null || reaps < AT_ONCE / 2);
    if (sweeps)
    {
        more = false;
        last = begin;
    }
    foreach (ref d; myDbSlice()) // drop-soon sweep across every database WE own
    {
        gNotifyDb = d.db; // "expired" fires on THIS db's channel
        d.activeExpireCycle();
        d.activeSubExpireCycle(); // reap due hash-field TTLs (the "path pro resto")
        if (sweeps)
            more |= d.sweepExpired(until, gReplicator is null ? size_t.max : AT_ONCE - reaps);
    }
    wakeReaps();
    flushPendingNotify(); // deliver the "expired"/"hexpired" events queued
    flushTracking(0);
    return gSweepExpired && more;
}

/// What this server is in its raft group.
private Role raftRole() @nogc nothrow
{
    Role r;
    if (gReplicator is null)
        return r;
    r.replica = !gReplicator.isLeader;
    if (r.replica)
        gReplicator.leaderHost(r.host, r.linked);
    else
        r.replicas = gReplicator.answering;
    return r;
}

/// The raft loop is told of what raftServerWrite left for it.
private void wakeReaps() nothrow
{
    import dreads.shard : shardWake, tShard;

    if (!gExpireDelPending || gReplicator is null)
        return;
    gExpireDelPending = false;
    if (gThreadsPolicy)
        tThread == 0 ? gReplicator.nudgeProposals() : gThreadIn[0].wake();
    else if (tShard == 0)
        gReplicator.nudgeProposals();
    else
        shardWake(0);
}

private bool expireSlice() nothrow
{
    import dreads.obj : gActiveExpire, gSweepExpired;

    if (!gThreadsPolicy)
        return maintExpireTick();
    if (!gActiveExpire && !gSweepExpired)
        return false;
    bool more;
    static uint first; // TLS: another begins each time, there may not be room for the keys of all
    foreach (i; 0 .. T_PARTS)
    {
        immutable p = (first + i) % T_PARTS;
        if (atomicLoad!(MemoryOrder.raw)(gScriptHolds) & (1UL << p))
            continue;
        partBegin(p);
        more |= maintExpireTick();
        partEnd(p);
    }
    first++;
    return more;
}

/// The tick of who has a timer: where much has run out it goes on, a quarter of the time.
private void expireTick() nothrow
{
    import core.time : MonoTime, usecs;
    import vibe.core.core : sleepUninterruptible;

    static bool runs; // TLS
    if (runs)
        return;
    runs = true;
    scope (exit)
        runs = false;
    immutable end = MonoTime.currTime + 150.msecs;
    while (expireSlice() && MonoTime.currTime < end)
        sleepUninterruptible(1500.usecs);
}

// Active AMQP x-message-ttl expiry on its own FAST timer (50ms): RabbitMQ
// fires a per-queue timer, so expiry latency is ~TTL + tens of ms — riding the
// 1s eviction tick left 1ms-TTL messages sitting for up to a second. Cheap
// when no TTL queues exist (one pass over this shard's gQueueMeta).
// What consumers had not acknowledged when the server died, or lost the lead, goes back
// to its queues (amqpkept.d): each shard sees to its own, and no AMQP client is served
// before all have, or it would be taken for one of those.
private shared uint gAmqpBackShards;
private bool tAmqpBack, tAmqpBackRuns;
private shared bool gAmqpTopoOld; // somebody saw the lead lost: the shard that has the topology reads it again

private bool amqpHasTopo() nothrow
{
    import dreads.amqp : TOPO_KEY;
    import dreads.shard : shardOfSlot, tShard;
    import dreads.slots : keyToSlot;

    if (gThreadsPolicy)
        return tThread == 0;
    return !sharded() || shardOfSlot(keyToSlot(TOPO_KEY)) == tShard;
}

private void amqpBackTick() nothrow @trusted
{
    import core.atomic : atomicOp;

    immutable leads = gReplicator is null || gReplicator.isLeader;
    if (tAmqpBack && (!leads || amqpHasTopo() && atomicLoad(gAmqpTopoOld)))
    {
        import dreads.amqp : amqpTopoReady;

        tAmqpBack = false;
        atomicOp!"-="(gAmqpBackShards, 1);
        amqpTopoReady = false;
        if (!leads)
            atomicStore(gAmqpTopoOld, true);
    }
    if (!leads || tAmqpBack || tAmqpBackRuns)
        return;
    tAmqpBackRuns = true;
    try
        runTask(() nothrow {
            if (amqpPutBack())
            {
                tAmqpBack = true;
                atomicOp!"+="(gAmqpBackShards, 1);
            }
            tAmqpBackRuns = false;
        });
    catch (Exception)
        tAmqpBackRuns = false;
}

private bool amqpPutBack() nothrow @trusted
{
    import dreads.amqp : amqpSawKey;
    import dreads.amqpkept : keptQueue;
    import dreads.shard : myKeyspace;

    ByteBuffer got;
    try
    {
        if (!raftCaughtUp())
            return false;
        if (amqpHasTopo())
        {
            import dreads.amqp : amqpTopoLoad, TOPO_KEY;

            atomicStore(gAmqpTopoOld, false);
            const(char)[][2] all = ["hgetall", TOPO_KEY];
            amqpDataExec(all[], got);
            const(char)[][] fields;
            const(char)[] h;
            long n;
            size_t at = 0;
            if (!respLine(got.data, at, h) || h.length < 2 || h[0] != '*')
                return false;
            while (respLine(got.data, at, h) && h.length > 1 && parseLong(h[1 .. $], n) && at + n + 2 <= got.length)
            {
                fields ~= cast(const(char)[]) got.data[at .. at + n];
                at += n + 2;
            }
            amqpTopoLoad(fields);
        }
        ByteBuffer names; // each after its length
        void look() nothrow
        {
            foreach (k, ref v; *(sharded() ? myKeyspace(gConfig.amqpDb) : &gDbs[gConfig.amqpDb]))
            {
                if (keptQueue(k) is null && (k.length < 4 || k[$ - 4] != '\x1f'))
                    continue;
                uint n = cast(uint) k.length;
                names.append((cast(const(char)*)&n)[0 .. 4]);
                names.append(k);
            }
        }

        if (gThreadsPolicy)
        {
            foreach (uint p; 0 .. T_PARTS)
                if (partHome(p) == tThread)
                {
                    partBegin(p);
                    look();
                    partEnd(p);
                }
        }
        else
            look();
        for (size_t at = 0; at < names.length;)
        {
            immutable n = *cast(const(uint)*) names.data[at .. at + 4].ptr;
            auto k = cast(const(char)[]) names.data[at + 4 .. at + 4 + n];
            at += 4 + n;
            if (keptQueue(k) is null)
            {
                amqpSawKey(k);
                continue;
            }
            amqpSawKey(keptQueue(k));
            const(char)[][3] b = ["dreads.amqpback", keptQueue(k), k];
            amqpDataExec(b[], got);
            if (got.length == 0 || got.data[0] == '-')
                return false;
        }
    }
    catch (Exception)
        return false;
    return true;
}

private bool amqpBackWait() nothrow
{
    import dreads.amqp : amqpTopoReady;
    import dreads.shard : gShardCount;
    import vibe.core.core : sleep;

    foreach (_; 0 .. 5000)
    {
        if (amqpTopoReady && atomicLoad!(MemoryOrder.raw)(gAmqpBackShards) >= (sharded() ? trackSides() : 1))
            return true;
        try
            sleep(2.msecs);
        catch (Exception)
            return false;
    }
    return false;
}

/// In raft: once this answers, what the last leader logged for this shard is applied.
private bool raftCaughtUp() nothrow @trusted
{
    import dreads.shard : shardOfSlot, tShard;
    import dreads.slots : keyToSlot;
    import std.conv : to;

    if (gReplicator is null)
        return true;
    try
    {
        ByteBuffer got;
        int i;
        while (sharded() && shardOfSlot(keyToSlot(i.to!string)) != tShard)
            i++;
        const(char)[][5] mark = ["dreads.amqpdone", i.to!string, "{" ~ i.to!string ~ "}", "0", "0"];
        amqpDataExec(mark[], got);
        return got.length != 0 && got.data[0] == ':';
    }
    catch (Exception)
        return false;
}

// What MQTT keeps in the keyspace (retained messages, sessions) goes to the memory of every
// shard at start and on taking the lead, before a client is served. Shard 0 says when, each
// reads what is in its part and tells the others (mqtt.d).
private shared ulong gMqttLoad;
private bool tMqttLeads, tMqttLoads;
private ulong tMqttLoad;

private void mqttLoadTick() nothrow @trusted
{
    import core.atomic : atomicOp;
    import dreads.shard : tShard;

    if (gConfig.amqpPort == 0 && skinsStop()) // (or AMQP's tick sees to it)
        return;

    immutable leads = gReplicator is null || gReplicator.isLeader;
    if (tShard == 0)
    {
        if (leads && !tMqttLeads)
            atomicOp!"+="(gMqttLoad, 1);
        tMqttLeads = leads;
    }
    if (!leads || tMqttLoads || tMqttLoad == atomicLoad(gMqttLoad))
        return;
    tMqttLoads = true;
    try
        runTask(() nothrow {
            immutable load = atomicLoad(gMqttLoad);
            if (mqttLoadMine(load))
                tMqttLoad = load;
            tMqttLoads = false;
        });
    catch (Exception)
        tMqttLoads = false;
}

private bool mqttLoadMine(ulong load) nothrow @trusted
{
    import dreads.mqtt : MQTT_RETAINED_PREFIX, MQTT_SESSION_PREFIX, mqttLoadBegin, mqttLoadEnd,
        mqttReplyFields, mqttRetainedLoad, mqttSessionRestore;
    import dreads.shard : myKeyspace, tShard;

    if (!raftCaughtUp())
        return false;
    mqttLoadBegin(load);
    immutable db = cast(int) gConfig.mqttDb;
    static bool begins(scope const(char)[] k, string p) @nogc nothrow
    {
        return k.length > p.length && k[0 .. p.length] == p;
    }

    try
    {
        ByteBuffer names, got; // names: each after its length
        void look(ref Keyspace ks) nothrow
        {
            foreach (k, ref v; ks)
                if (begins(k, MQTT_RETAINED_PREFIX) || begins(k, MQTT_SESSION_PREFIX))
                {
                    uint n = cast(uint) k.length;
                    names.append((cast(const(char)*)&n)[0 .. 4]);
                    names.append(k);
                }
        }

        if (gThreadsPolicy)
            for (uint p = tShard; p < T_PARTS; p += gConfig.threads) // (see partHome)
            {
                partBegin(p);
                look(*myKeyspace(db));
                partEnd(p);
            }
        else
            look(*(sharded() ? myKeyspace(db) : &gDbs[db]));
        for (size_t at = 0; at < names.length;)
        {
            immutable n = *cast(const(uint)*) names.data[at .. at + 4].ptr;
            auto k = cast(const(char)[]) names.data[at + 4 .. at + 4 + n];
            at += 4 + n;
            const(char)[] h;
            long l;
            size_t p = 0;
            if (begins(k, MQTT_RETAINED_PREFIX))
            {
                const(char)[][2] a = ["get", k];
                amqpDataExec(a[], got, db);
                if (respLine(got.data, p, h) && h.length > 1 && h[0] == '$' && parseLong(h[1 .. $], l)
                        && l >= 0 && p + l <= got.length)
                    mqttRetainedLoad(k[MQTT_RETAINED_PREFIX.length .. $], cast(const(char)[]) got.data[p .. p + l]);
                continue;
            }
            const(char)[][2] t = ["pttl", k];
            amqpDataExec(t[], got, db);
            long ttl;
            if (!respLine(got.data, p, h) || h.length < 2 || !parseLong(h[1 .. $], ttl) || ttl == -2)
                continue;
            const(char)[][2] a = ["hgetall", k];
            amqpDataExec(a[], got, db);
            mqttSessionRestore(k[MQTT_SESSION_PREFIX.length .. $], ttl, mqttReplyFields(got.data));
        }
    }
    catch (Exception)
        return false;
    mqttLoadEnd(load);
    return true;
}

private bool mqttLoadWait() nothrow
{
    import dreads.mqtt : mqttLoaded;
    import vibe.core.core : sleep;

    foreach (_; 0 .. 5000)
    {
        if (atomicLoad!(MemoryOrder.raw)(gAmqpStop))
            return false;
        if (mqttLoaded(atomicLoad(gMqttLoad), sharded() ? servingThreads() : 1))
            return true;
        try
            sleep(2.msecs);
        catch (Exception)
            return false;
    }
    return false;
}

private void amqpTtlTick() @trusted nothrow
{
    if (skinsStop())
        return;
    import dreads.det : freezeClock, refreshWall;
    import dreads.amqp : amqpTtlSweep;

    amqpBackTick();
    freezeClock(refreshWall()); // this cycle's clock (the cached one stands still while no command comes)
    amqpTtlSweep();
    flushPendingNotify(); // deliver any events the sweep queued
    flushTracking(0);
}

/// Each second, on every thread that serves clients.
private void mqttSecond() @trusted nothrow
{
    // $SYS/broker/* stats every ~10 ticks (10s), per shard, to its subscribers
    if (gConfig.mqttPort != 0)
    {
        import dreads.mqtt : mqttPublishSys, mqttExpireRetained, mqttReapOfflineConns;

        // reap v5-message-expired retained messages every tick so dead data
        // can't pin the retained caps between SUBSCRIBEs (cheap: no-op when
        // nothing is expired)
        mqttExpireRetained();
        mqttReapOfflineConns(); // reap persistent sessions past their expiry
        static uint sysTick;
        if (++sysTick >= 10)
        {
            sysTick = 0;
            mqttPublishSys();
        }
    }
}

// Eviction tick for the databases THIS thread owns (see maintExpireTick).
private void maintEvictionTick() @trusted nothrow
{
    pubsubTapExpire(nowMs()); // disarm the message tap if polling stopped
    if (tSkinConns.length && !gReplicator.isLeader)
        skinsDrop();
    watchTick();
    trackTick();
    // Pin THIS cycle's clock to wall time. detNow() otherwise returns the
    // last command's frozen gClock (never reset to 0 after dispatch), which
    // is stale here — so a background eviction cycle would compare against a
    // frozen "now".
    import dreads.det : freezeClock, refreshWall;
    freezeClock(refreshWall()); // this cycle's clock (the cached one stands still while no command comes)
    accessClock();
    runEvictionCycle(); // opt-in background maxmemory eviction (skips under pause)
    flushPendingNotify(); // deliver any events the eviction cycle queued
    flushTracking(0);
    // (the AMQP x-message-ttl reaper runs on its own fast 50ms timer —
    // amqpTtlTick — so a 1ms-TTL queue expires promptly, RabbitMQ-style)
    if (!gThreadsPolicy) // (which comes here for every partition)
        mqttSecond();
    // records nobody replied for (an expired key's DEL); the syncer does the rest
    myAof().flush();
}

private void runEvictionCycle() nothrow
{
    import dreads.obj : gActiveEviction;
    import dreads.shard : memLimit;

    if (gReplicator !is null)
    {
        if (!gThreadsPolicy)
            return raftMakeRoom();
        if (!tInPart) // (called again when no partition is held)
            raftRoomInParts();
        return;
    }

    if (!gActiveEviction || gConfig.maxmemory == 0
        || gConfig.maxmemoryPolicy == "noeviction")
        return;
    if (gPauseUntilMs != 0 && nowMs() < gPauseUntilMs)
        return; // eviction is skipped during a client pause
    if (tScriptHold)
        return;
    if (gThreadsPolicy)
        return cast(void) partsMakeRoom(); // (called again when no partition is held)
    bool volatileOnly;
    EvictBy by;
    evictionMode(volatileOnly, by);
    foreach (ref d; myDbSlice())
    {
        size_t budget = 0;
        while (usedMemory() > memLimit() && budget++ < 1024)
            if (!evictOneVictim(d, volatileOnly, by))
                break; // nothing evictable in this db
        if (usedMemory() <= memLimit())
            break;
    }
}

// ---------------------------------------------------------------------------
// MIGRATE: each key is dumped here, restored on the target over a connection that is kept for the next
// call (INFO migrate_cached_sockets), and deleted here once it has arrived. The other clients go on
// meanwhile: a key is WATCHed from before its dump until its DEL, and sent again if somebody wrote it.
// Everything about the keys goes the way of a client's commands, whatever shard or log that is.
// ---------------------------------------------------------------------------
private struct MigrateSock
{
    TCPConnection conn;
    char[128] hp = void; // "host:port"
    size_t hplen;
    ulong auth; // whom it came in as (hash; 0: nobody)
    long db = -1; // SELECTed there
    ulong lastUsed; // nowMs of last use — for idle release
    bool alive, busy;
    size_t at, have; // of `buf`: read and not looked at
    char[2048] buf = void;

    /// Has it been closed there since, or did something come that nobody asked for?
    bool stale() nothrow
    {
        import std.socket : wouldHaveBlocked;

        version (Windows)
            import core.sys.windows.winsock2 : MSG_PEEK, recv;
        else
            import core.sys.posix.sys.socket : MSG_PEEK, recv;

        ubyte[1] b;
        immutable n = recv(cast(int) __traits(getMember, conn, "m_socket").value, b.ptr, 1, MSG_PEEK); // (it never blocks: the event loop's)
        return n >= 0 || !wouldHaveBlocked();
    }

    void drop() nothrow
    {
        if (alive)
            closeQuiet(conn);
        alive = false;
        hplen = at = have = 0;
        db = -1;
    }
}

private MigrateSock[8] gMigrateCache; // TLS: a socket may only be used by its opening thread

private enum ulong MIGRATE_IDLE_MS = 10_000; // release a cached socket after 10s idle

public size_t migrateCachedCount() @nogc nothrow
{
    size_t n = 0;
    foreach (ref m; gMigrateCache)
        if (m.alive)
            n++;
    return n;
}

// Close cached sockets idle longer than MIGRATE_IDLE_MS (called from the 1s timer).
private void releaseIdleMigrateConns() nothrow
{
    immutable now = nowMs();
    foreach (ref m; gMigrateCache)
        if (m.alive && !m.busy && now - m.lastUsed >= MIGRATE_IDLE_MS)
            m.drop();
}

/// A command that waits for the end of CLIENT PAUSE. False: the client is to go, it sent too much.
private bool holdBack(ref Conn c, scope const(ubyte)[] rawCmd) nothrow
{
    import dreads.hold : pauseHolds;

    if (c.pausedBuf.length == 0)
        pauseHolds(true);
    c.pausedBuf.append(rawCmd);
    return c.pausedBuf.length <= gConfig.clientQueryBufferLimit;
}

private void heldNoMore(ref Conn c) nothrow
{
    import dreads.hold : pauseHolds;

    if (c.pausedBuf.length != 0)
        pauseHolds(false);
    c.pausedBuf.clear();
}

/// Commands of the server itself, sent as a client sends them.
private struct InnerConn
{
    Conn c;
    private Arena arena;
    private ByteBuffer raw, reply;

    /// What `parts` is answered; it stays until the next one. CLIENT PAUSE holds it back as it does any client's.
    const(char)[] ask(scope const(char)[][] parts...) nothrow
    {
        for (;;)
        {
            auto r = once(parts);
            if (expect(c.pausedBuf.length == 0, true))
                return r;
            heldNoMore(c);
            immutable now = nowMs();
            immutable ec = gPauseEvt.emitCount;
            if (now < gPauseUntilMs)
                cast(void) gPauseEvt.waitUninterruptible(msecs(gPauseUntilMs - now), ec);
        }
    }

    private const(char)[] once(scope const(char)[][] parts) nothrow
    {
        afterWait(c); // (whoever ran since had another connection)
        raw.clear();
        reply.clear();
        arena.reset();
        repArrayHeader(raw, parts.length);
        foreach (p; parts)
            repBulk(raw, p);
        RVal cmd;
        size_t pos = 0;
        if (parseCommand(raw.data, pos, arena, cmd) != ParseStatus.ok)
            return "-ERR out of memory";
        cast(void) handleCommandFull(c, cmd, raw.data, reply, arena);
        if (c.pendingCount > 0)
            flushPending(c, reply);
        if (c.shardPendCount > 0)
            flushShardPending(c, reply);
        if (gNotifyGate)
            flushPendingNotify();
        return cast(const(char)[]) reply.data;
    }
}

private struct Migration
{
    import core.time : Duration;
    import dreads.dict : fmtLong;

    MigrateSock* to;
    bool copy, replace;
    Duration limit;
    const(char)[] trouble; // of the connection
    ByteBuffer refused; // what the target said, the first time it refused something
    ByteBuffer out_;

    private static struct Key
    {
        const(char)[] name;
        InnerConn own; // it watches this key
        bool sent;
    }

    private Key[8] keys;

    void send(scope const(char)[][] parts...) nothrow
    {
        repArrayHeader(out_, parts.length);
        foreach (p; parts)
            repBulk(out_, p);
    }

    /// Send what is staged. A target that takes nothing is given up after the limit.
    bool flush() nothrow
    {
        version (Windows)
            import core.sys.windows.winsock2 : SHUT_RDWR = SD_BOTH, shutdown;
        else
            import core.sys.posix.sys.socket : SHUT_RDWR, shutdown;
        import vibe.core.core : createTimer;

        scope (exit)
            if (out_.length > 1 << 20)
                out_.release();
            else
                out_.clear();
        try
        {
            immutable fd = cast(int) __traits(getMember, to.conn, "m_socket").value;
            auto t = createTimer(() @trusted nothrow { cast(void) shutdown(fd, SHUT_RDWR); });
            scope (exit)
                t.stop();
            for (auto d = cast(const(ubyte)[]) out_.data; d.length;)
            {
                immutable n = d.length < 1 << 18 ? d.length : 1 << 18;
                t.rearm(limit);
                to.conn.write(d[0 .. n]);
                d = d[n .. $];
            }
            return true;
        }
        catch (Exception)
        {
            trouble = "IOERR error or timeout writing to target instance";
            return false;
        }
    }

    /// The next answer: a line of one of the kinds that OK, an error and DEL's number are.
    bool answer(ref ByteBuffer line) nothrow
    {
        line.clear();
        try
            for (;;)
            {
                while (to.at < to.have)
                {
                    immutable ch = to.buf[to.at++];
                    if (ch == '\n')
                        return line.length > 0;
                    if (ch != '\r' && line.length < 1024)
                        line.appendByte(ch);
                }
                if (!to.conn.waitForData(limit))
                    break;
                to.at = to.have = 0;
                to.have = to.conn.read(cast(ubyte[]) to.buf[], IOMode.once);
                if (to.have == 0)
                    break;
            }
        catch (Exception)
        {
        }
        trouble = "IOERR error or timeout reading to target instance";
        return false;
    }

    /// Did it accept? `ok`: the connection is as it was.
    bool accepted(out bool ok) nothrow
    {
        ByteBuffer line;
        ok = answer(line);
        if (!ok)
            return false;
        if (line.data[0] != '-')
            return true;
        if (refused.length == 0)
            refused.append(line.data[1 .. $]);
        return false;
    }

    /// Stage the key as it is now. False: there is none.
    bool stage(ref Key k, bool over) nothrow
    {
        if (k.own.c.inMulti)
            cast(void) k.own.ask("DISCARD"); // (what a try before this one left)
        cast(void) k.own.ask("UNWATCH");
        if (!copy)
            cast(void) k.own.ask("WATCH", k.name);
        ByteBuffer ttl;
        auto r = k.own.ask("PTTL", k.name);
        if (r.length < 4 || r[0] != ':' || r == ":-2\r\n")
            return false;
        ttl.append(r[1] == '-' ? "0" : r[1 .. $ - 2]);
        r = k.own.ask("DUMP", k.name);
        if (r.length == 0 || r[0] == '-')
            trouble = "ERR DUMP is not supported for this value type";
        size_t at = 1;
        while (at < r.length && r[at] != '\n')
            at++;
        if (r.length < at + 3 || r[0] != '$' || r[1] == '-')
            return false;
        auto value = r[at + 1 .. $ - 2], left = cast(const(char)[]) ttl.data;
        if (over)
            send("RESTORE", k.name, left, value, "REPLACE");
        else
            send("RESTORE", k.name, left, value);
        return true;
    }

    /// The key has arrived: delete it here, if it is still what was sent.
    enum Gone
    {
        yes,
        changed,
        no,
    }

    Gone remove(ref Key k) nothrow
    {
        cast(void) k.own.ask("MULTI");
        cast(void) k.own.ask("DEL", k.name);
        auto r = k.own.ask("EXEC");
        if (r.length > 3 && r[0 .. 2] == "*1")
            return Gone.yes;
        if (r.length > 1 && (r[0] == '*' || r[0] == '_' || r[0] == '$'))
            return Gone.changed;
        trouble = "ERR the key was copied and is still here: it could not be deleted";
        return Gone.no;
    }

    /// Somebody wrote it meanwhile: once more, and after some times with the writes of all held back.
    bool again(ref Key k) nothrow
    {
        InnerConn holds;
        bool held;
        ulong until;
        scope (exit)
            if (held && gPauseUntilMs == until && gPauseIssuer == holds.c.id) // (not somebody's own)
                cast(void) holds.ask("CLIENT", "UNPAUSE");
        foreach (round; 0 .. 8)
        {
            if (round == 3 && gPauseUntilMs <= nowMs())
            {
                char[24] b = void;
                holds.c.dbp = k.own.c.dbp;
                holds.c.id = k.own.c.id;
                holds.c.authed = holds.c.inner = true;
                held = holds.ask("CLIENT", "PAUSE", fmtLong(limit.total!"msecs" * 2, b), "WRITE") == "+OK\r\n";
                until = gPauseUntilMs;
            }
            immutable there = stage(k, true);
            if (trouble !is null)
                return false;
            if (!there) // it is gone here, so it goes there too
                send("DEL", k.name);
            bool ok;
            if (!flush())
                return false;
            immutable took = accepted(ok);
            if (!ok)
                return false;
            if (!there || !took)
                return true;
            final switch (remove(k))
            {
            case Gone.yes:
                return true;
            case Gone.no:
                return false;
            case Gone.changed:
            }
        }
        trouble = "ERR the key was copied and is still here: it is written all the time";
        return false;
    }

    /// These, together. False: the connection is of no use any more (or nothing more can be done).
    bool move(ref Conn c, scope const(char)[] delegate(size_t) nothrow @nogc nameOf, ref size_t next, size_t count, ref size_t found) nothrow
    {
        size_t n = 0;
        while (n < keys.length && next < count && out_.length < 4 << 20)
        {
            auto k = &keys[n];
            k.name = nameOf(next++);
            k.own.c.dbp = c.dbp;
            k.own.c.id = c.id;
            k.own.c.authed = k.own.c.inner = true;
            if (stage(*k, replace))
                n++;
            if (trouble !is null)
                return false;
        }
        if (n == 0)
            return true;
        found += n;
        if (!flush())
            return false;
        foreach (ref k; keys[0 .. n]) // all the answers first: a connection with one left is of no use
        {
            bool ok;
            k.sent = accepted(ok);
            if (!ok)
            {
                foreach (ref j; keys[0 .. n]) // those that did arrive
                {
                    if (&j is &k)
                        break;
                    if (j.sent && !copy)
                        cast(void) remove(j);
                }
                trouble = "IOERR error or timeout reading to target instance";
                return false;
            }
        }
        if (!copy)
            foreach (ref k; keys[0 .. n])
                if (k.sent)
                    final switch (remove(k))
                    {
                    case Gone.yes:
                        break;
                    case Gone.no:
                        return false;
                    case Gone.changed:
                        if (!again(k))
                            return false;
                    }
        return true;
    }
}

/// MIGRATE host port key destdb timeout [COPY] [REPLACE] [AUTH pw|AUTH2 u p] [KEYS k...]
pragma(inline, false)
private void migrateCommand(ref Conn c, const(RVal)[] arr, ref ByteBuffer o) nothrow
{
    import dreads.commands : MigrateArgs, parseMigrateArgs;
    import dreads.dict : fmtLong;

    MigrateArgs ma;
    if (!parseMigrateArgs(arr, ma))
        return repError(o, ma.err);
    if (gReplicator !is null && !gReplicator.isLeader && !ma.copy)
        return repError(o, "READONLY You can't write against a read only replica.");
    if (c.pendingCount > 0)
        flushPending(c, o);
    if (c.shardPendCount > 0)
        flushShardPending(c, o);
    immutable inExec = tExecRunning;
    scope (exit)
    {
        tExecRunning = inExec;
        afterWait(c);
    }

    const(char)[] nameOf(size_t i) nothrow @nogc { return ma.keyList.length ? ma.keyList[i].str : ma.singleKey; }
    immutable count = ma.keyList.length ? ma.keyList.length : 1;

    Migration m;
    m.copy = ma.copy;
    m.replace = ma.replace;
    m.limit = (ma.timeout <= 0 ? 1000 : ma.timeout > 1 << 30 ? 1 << 30 : ma.timeout).msecs;

    size_t found = 0;
    {
        // none of them is here: the target need not even be there
        InnerConn look;
        look.c.dbp = c.dbp;
        look.c.id = c.id;
        look.c.authed = look.c.inner = true;
        bool any = false;
        for (size_t i = 0; i < count && !any; i++)
            any = look.ask("EXISTS", nameOf(i)) == ":1\r\n";
        if (!any)
            return repSimple(o, "NOKEY");
    }

    ByteBuffer hp;
    char[24] nb = void;
    hp.append(ma.host);
    hp.appendByte(':');
    hp.append(fmtLong(ma.port, nb));
    auto where = cast(const(char)[]) hp.data;
    immutable auth = ma.hasAuth ? (plainHash(ma.authUser) * 31 ^ plainHash(ma.authPw)) | 1 : 0;

    MigrateSock alone;
    MigrateSock* s;
    foreach (ref x; gMigrateCache)
        if (x.alive && !x.busy && x.auth == auth && x.hp[0 .. x.hplen] == where)
        {
            s = &x;
            if (!s.stale())
                break;
            s.drop();
            s = null;
        }
    if (s is null)
    {
        foreach (ref x; gMigrateCache) // a free one, or the one unused for longest
            if (!x.busy && (s is null || !x.alive && s.alive || x.alive == s.alive && x.lastUsed < s.lastUsed))
                s = &x;
        if (s is null || where.length > s.hp.length)
            s = &alone;
        s.drop();
    }
    s.busy = true;
    m.to = s;
    scope (exit)
    {
        s.busy = false;
        s.lastUsed = nowMs();
        if (m.trouble !is null || s is &alone)
            s.drop();
    }

    // connected, known there, and in the right database before the first key is sent
    bool ready() nothrow
    {
        if (!s.alive)
        {
            try
            {
                s.conn = connectTCP(ma.host.idup, cast(ushort) ma.port, null, 0, m.limit);
                s.alive = true;
                s.conn.tcpNoDelay = true;
            }
            catch (Exception)
            {
                m.trouble = "IOERR error or timeout connecting to the client";
                return false;
            }
            if (where.length <= s.hp.length)
            {
                s.hplen = where.length;
                s.hp[0 .. where.length] = where;
            }
            s.auth = auth;
            if (ma.hasAuth && ma.authUser.length)
                m.send("AUTH", ma.authUser, ma.authPw);
            else if (ma.hasAuth)
                m.send("AUTH", ma.authPw);
        }
        immutable asked = m.out_.length != 0, select = s.db != ma.destdb;
        if (select)
            m.send("SELECT", fmtLong(ma.destdb, nb));
        if (m.out_.length == 0)
            return true;
        if (!m.flush())
            return false;
        bool ok = true, yes = true;
        if (asked)
            yes = m.accepted(ok);
        if (ok && select)
            yes = m.accepted(ok) && yes;
        if (!ok)
            return false;
        if (!yes)
        {
            m.trouble = "ERR"; // (the target said why)
            return false;
        }
        s.db = ma.destdb;
        return true;
    }

    size_t next = 0;
    if (ready())
        while (next < count && m.move(c, &nameOf, next, count, found))
        {
        }

    if (m.refused.length)
    {
        ByteBuffer e;
        e.append("ERR Target instance replied with error: ");
        e.append(m.refused.data);
        repError(o, cast(const(char)[]) e.data);
    }
    else if (m.trouble !is null)
        repError(o, m.trouble);
    else if (found == 0)
        repSimple(o, "NOKEY");
    else
        repSimple(o, "OK");
}

// ---------------------------------------------------------------------------
// Blocking commands (BLPOP family, XREAD BLOCK)
// ---------------------------------------------------------------------------

/// Redis timeouts are seconds as a double; 0 = block forever.
// Parse a blocking timeout (seconds, float). Returns null on success, else the
// exact Redis error: negative, out of range, or not-a-float.
private string parseTimeout(scope const(char)[] s, out ulong ms) nothrow
{
    import dreads.commands : parseDouble;

    double secs;
    if (!parseDouble(s, secs))
        return "ERR timeout is not a float or out of range";
    if (secs < 0)
        return "ERR timeout is negative";
    if (secs > 1e9) // *1000 + mstime would overflow a long long (Redis)
        return "ERR timeout is out of range";
    ms = cast(ulong)(secs * 1000);
    return null;
}

/// True while the caller should keep waiting (updates the emit count).
// XREAD BLOCK is fan-out (all readers wake and read the same new entries — no
// hand-off), so it stays on the global broadcast event, not the per-key FIFO.
private bool waitForActivity(Conn* c, ref int ec, ref long remainingMs, ulong timeoutMs,
        const(RVal)[] keys, bool group, ulong most = ulong.max) nothrow
{
    import core.time : MonoTime, msecs;

    import dreads.det : freezeClock, refreshWall;
    import dreads.obj : gBlockedClients;

    import core.atomic : atomicOp;

    propagationOverride.clear(); // what this one did is logged: the next command's is its own
    if (timeoutMs != 0 && remainingMs <= 0)
        return false;
    // a synthetic remote-block conn is already counted by its requester's router
    immutable count = c is null || !c.remoteBlock;
    if (count)
        atomicOp!"+="(gBlockedClients, 1);
    else
        inLine(c.remotePend);
    immutable own = c !is null && !c.remoteBlock;
    if (own)
        c.blocked = c.streamWait = true; // (for CLIENT UNBLOCK and streamWatch)
    scope (exit)
    {
        if (count)
            atomicOp!"-="(gBlockedClients, 1);
        if (own)
            c.blocked = c.streamWait = false;
        if (tScriptHold)
            scriptHoldWait(); // woken mid-script: look at the keys after it
        if (c !is null) // restore this conn's reply protocol (see blockWait)
            gRespProto = c.resp3 ? 3 : 2;
    }
    // NB: a remote block (phase 2.5b) waits the FULL slice like a local one —
    // re-waking on a poll tick would RE-REGISTER on gKeyActivity each tick and
    // shuffle the event's FIFO waiter order (fairness: the first-blocked client
    // must be first to re-dispatch on a wake). A requester-side cancel wakes us
    // through ShardMsg.blockKick (the owner's drain emits gKeyActivity).
    long slice = timeoutMs == 0 ? 3_600_000 : remainingMs;
    if (most < slice) // something to look at by then, whoever writes or not
        slice = most == 0 ? 1 : cast(long) most;
    tKeyWaiters++; // gates the write-tail emit (see wakeKeyActivity)
    auto me = StreamWait(null, tStreamWaits, keys, c is null ? 0 : c.dbp.db, group, own ? c.id : 0);
    if (tStreamWaits !is null)
        tStreamWaits.prev = &me;
    tStreamWaits = &me;
    if (own && !tStreamWatch)
        try
        {
            tStreamWatch = true;
            cast(void) runTask(() nothrow { streamWatch(); });
        }
        catch (Exception)
            tStreamWatch = false;
    scope (exit)
    {
        (me.prev is null ? tStreamWaits : me.prev.next) = me.next;
        if (me.next !is null)
            me.next.prev = me.prev;
        tKeyWaiters--;
    }
    auto before = MonoTime.currTime;
    immutable parked = partPark(); // threads policy: never wait with the partition held
    immutable told = ec, parks = gKeyActivity.emitCount == ec;
    tStreamParked += parks;
    ec = gKeyActivity.waitUninterruptible(msecs(slice), ec);
    partUnpark(parked);
    tStreamParked -= parks;
    if (parks && gKeyActivity.emitCount != told) // (partUnpark may have waited too)
        tStreamWoken--;
    freezeClock(refreshWall()); // no command came if it was the time that ran out: what follows looks at ages
    if (timeoutMs != 0)
        remainingMs -= (MonoTime.currTime - before).total!"msecs";
    // (what a group gives to who is gone nobody else gets)
    return !own || (c.unblockReq == 0 && !(group && peerGone(c)));
}

/// The reply of who waited in vain.
private void unparked(ref Conn c, ref ByteBuffer o, scope const(char)[] nilReply) nothrow
{
    if (!handleUnblock(c, o, nilReply))
        o.append(nilReply);
}

// Refresh the deterministic clock to wall time. Blocking commands serve INLINE
// (not through dispatch, which freezes gClock per command), so after a wait real
// time has passed — the lazy-expiry check must see it, or a woken client would
// serve a key that expired while it waited (BZPOPMIN reprocessing).
private void refreshDetClock() @nogc nothrow
{
    import dreads.det : gClock;
    import dreads.stream : nowMs;

    gClock = nowMs();
}

// If a CLIENT UNBLOCK targeted this connection while it was parked, emit the
// unblock reply and return true (the caller returns). ERROR ⇒ -UNBLOCKED;
// TIMEOUT ⇒ the command's normal nil reply.
private bool handleUnblock(ref Conn c, ref ByteBuffer o, scope const(char)[] nilReply) nothrow
{
    if (c.unblockReq == 0)
        return false;
    immutable e = c.unblockReq;
    c.unblockReq = 0;
    if (e == 2)
        repError(o, "UNBLOCKED client unblocked via CLIENT UNBLOCK");
    else
        o.append(nilReply);
    return true;
}

// Lazily create the connection's single-shot wake event (reused each block).
private void ensureBlockEvt(Conn* c) nothrow
{
    if (!c.blockEvtInit)
    {
        c.blockEvt = createManualEvent();
        c.blockEvtInit = true;
    }
}

// Outcome of a blocking wait: the caller re-checks its keys on `ready`, replies
// nil on `timedOut`, and silently returns (peer gone) on `disconnected`.
private enum BlockWake : ubyte
{
    ready,
    timedOut,
    disconnected
}

// A parked blocked fiber isn't reading its socket, so a peer that vanishes while
// the fiber waits would never be noticed (the serve loop only sees EOF at
// waitForData). So the wait POLLS at a bounded interval and checks the connection
// each tick — a dead peer wakes the fiber, which returns `disconnected` and runs
// its own scope(exit) cleanup (decrementing gBlockedClients, unregistering). This
// is what stops a client that BLPOPs with an infinite timeout and then disconnects
// from leaking the blocked-client count forever.
private enum ulong BLOCK_POLL_MS = 100;

// Park the blocked fiber on its own event until signalKey wakes it, the timeout
// fires, or the peer disconnects. `ec` is snapshotted by the caller right before
// this call — there is no yield between waitRegister and here, so no producer can
// interleave (cooperative loop): no lost wakeup. Between polls the blocked-client
// count is held (the ++/-- brackets the WHOLE wait, not each poll tick), so a
// concurrent INFO never samples a transient dip.
private BlockWake blockWait(Conn* c, int ec, ref long remainingMs, ulong timeoutMs) nothrow
{
    import core.time : MonoTime, msecs;

    import dreads.obj : gBlockedClients;

    import core.atomic : atomicOp;

    if (timeoutMs != 0 && remainingMs <= 0)
        return BlockWake.timedOut;
    // a synthetic remote-block conn is already counted by its requester's router
    immutable count = !c.remoteBlock;
    if (count)
        atomicOp!"+="(gBlockedClients, 1); // INFO clients: parked in a blocking wait
    else
        inLine(c.remotePend);
    c.blocked = true; // eligible for CLIENT UNBLOCK while parked here
    scope (exit)
    {
        if (count)
            atomicOp!"-="(gBlockedClients, 1);
        c.blocked = false;
        if (tScriptHold)
            scriptHoldWait(); // woken mid-script: look at the keys after it
        // restore THIS conn's reply protocol: other fibers ran while we were
        // parked and reset the thread-global (RESP3 nil/double forms would
        // otherwise come out in the LAST client's protocol — also a latent
        // single-shard bug, not just a hop one)
        gRespProto = c.resp3 ? 3 : 2;
    }
    // Decrement the caller's `remainingMs` by ACTUAL elapsed per tick — never
    // recompute it from the original timeoutMs, or a re-block (caller re-enters
    // after a spurious wake) would reset the countdown (the BZPOPMIN
    // "reprocessing" contract: the timeout must survive across re-blocks).
    for (;;)
    {
        // slice = the poll tick, capped by any remaining finite timeout
        long slice = cast(long) BLOCK_POLL_MS;
        if (timeoutMs != 0 && remainingMs < slice)
            slice = remainingMs;
        immutable before = MonoTime.currTime;
        immutable parked = partPark(); // threads policy: never wait with the partition held
        immutable n = c.blockEvt.waitUninterruptible(msecs(slice), ec);
        partUnpark(parked);
        if (timeoutMs != 0)
            remainingMs -= (MonoTime.currTime - before).total!"msecs";
        if (n != ec) // genuine signal (emit count advanced) or CLIENT UNBLOCK
            return c.unblockReq == 0 && peerGone(c) ? BlockWake.disconnected : BlockWake.ready;
        if (c.unblockReq != 0)
            return BlockWake.ready;
        if (c.remoteBlock) // remote CLIENT UNBLOCK arrives via the pending's cancel
        {
            import core.atomic : atomicLoad;

            immutable k = atomicLoad(c.remotePend.cancel);
            if (k == 2 || k == 3)
            {
                c.unblockReq = k == 3 ? 2 : 1; // handleUnblock: 2 ⇒ -UNBLOCKED, else nil
                return BlockWake.ready;
            }
        }
        if (peerGone(c)) // peer vanished while we were parked (EOF probe)
            return BlockWake.disconnected;
        if (timeoutMs != 0 && remainingMs <= 0)
            return BlockWake.timedOut;
        // else: poll tick elapsed with no event — loop and wait again
    }
}

// The blocking-command serve switch, shared by executeCommand (a client whose
// keys live on its OWN shard — or single-shard mode) and remoteBlockServe (a
// hopped blocking command parked on this owner shard in its own fiber, phase
// 2.5b). Returns false when the form doesn't block (XREAD without BLOCK,
// XREADGROUP without `>`/BLOCK or inside MULTI) — the caller falls through to
// the plain one-shot dispatch path.
private bool serveBlockingSwitch(ref Conn c, scope const(char)[] uname,
        const ref RVal cmd, ref ByteBuffer o, ref Arena arena) nothrow
{
    () @trusted { c.blockCmd = &cmd; }(); // (it outlives the wait)
    scope (exit)
        c.blockCmd = null;
    if (gReplicator !is null && uname != "XREAD")
        return serveBlockingRaft(c, uname, cmd, o, arena);
    auto args = cmd.arr[1 .. $];
    switch (uname)
    {
    case "BLPOP":
    case "BRPOP":
        {
            immutable eb = gTotalErrorReplies, ob = o.length;
            blockingPop(c, args, uname[1] == 'L', o, arena);
            statBlockingReply(uname, o, ob, eb); // count once when it finally returns
            return true;
        }
    case "BZPOPMIN":
    case "BZPOPMAX":
        {
            immutable eb = gTotalErrorReplies, ob = o.length;
            blockingZPop(c, args, uname == "BZPOPMAX", o, arena);
            statBlockingReply(uname, o, ob, eb);
            return true;
        }
    case "BLMOVE":
    case "BRPOPLPUSH":
        {
            // rewrite into the non-blocking form and retry until data/timeout
            if ((uname == "BLMOVE" && args.length != 5) || (uname == "BRPOPLPUSH"
                    && args.length != 3))
            {
                repError(o, "ERR wrong number of arguments");
                return true;
            }
            ulong timeoutMs;
            if (auto terr = parseTimeout(args[$ - 1].str, timeoutMs))
            {
                repError(o, terr);
                return true;
            }
            immutable eb = gTotalErrorReplies, ob = o.length;
            blockingRetry(c, cmd.arr[0 .. $ - 1], uname == "BLMOVE" ? "LMOVE"
                    : "RPOPLPUSH", "$-1\r\n", timeoutMs, o, arena);
            statBlockingReply(uname, o, ob, eb);
            return true;
        }
    case "BLMOVEM":
        {
            import dreads.listmove : ManyAsked, manyNeeded;

            ManyAsked a; // the sides are looked at before the timeout, the count after it
            ulong timeoutMs;
            string wrong = args.length < 5 ? "ERR wrong number of arguments for 'blmovem' command"
                : a.read(args[2].str, args[3].str, null);
            if (wrong is null)
                wrong = parseTimeout(args[4].str, timeoutMs);
            if (wrong !is null)
            {
                repError(o, wrong);
                return true;
            }
            immutable eb = gTotalErrorReplies, ob = o.length;
            blockingRetry(c, cmd.arr[0 .. 5], "LMOVEM", "*-1\r\n", timeoutMs, o, arena, args[5 .. $], manyNeeded(args));
            statBlockingReply(uname, o, ob, eb);
            return true;
        }
    case "XREAD":
        {
            // only the BLOCK form is handled here; plain XREAD dispatches
            ptrdiff_t blockAt = -1;
            foreach (ref a; args)
                if (eqICDebug(a.str, "BLOCK")) // (most have none; and it may be the name of a stream)
                {
                    cast(void) streamsWord(args, blockAt);
                    break;
                }
            if (blockAt < 0)
                return false;
            import dreads.commands : parseLong;

            long blockMs;
            if (blockAt + 1 >= args.length || !parseLong(args[blockAt + 1].str, blockMs)
                    || blockMs < 0)
            {
                badBlockTime(o, blockMs);
                return true;
            }
            xreadBlock(c, args, cast(size_t) blockAt, cast(ulong) blockMs, o, arena);
            return true;
        }
    case "XREADGROUP":
        {
            // Only the blocking form on a `>` id parks here; history reads
            // (explicit ids from the PEL), the non-BLOCK form, and MULTI/EXEC all
            // fall through to the normal dispatch/raft path (a single attempt).
            import dreads.commands : parseLong;

            ptrdiff_t blockAt;
            immutable streamsAt = streamsWord(args, blockAt);
            // no BLOCK option (blockAt must precede STREAMS to be the keyword),
            // malformed, or inside a transaction ⇒ normal one-shot dispatch
            if (blockAt < 0 || streamsAt < 0 || blockAt > streamsAt
                    || c.inMulti || c.inExec)
                return false;
            auto after = args[streamsAt + 1 .. $];
            if (after.length == 0 || after.length % 2 != 0)
                return false; // let dispatch surface the syntax error
            auto half = after.length / 2;
            bool hasGt = false;
            foreach (ref idTok; after[half .. $])
                if (idTok.str == ">")
                {
                    hasGt = true;
                    break;
                }
            if (!hasGt)
                return false; // only `>` (new messages) can block; explicit ids read now
            long blockMs;
            if (blockAt + 1 >= cast(ptrdiff_t) args.length
                    || !parseLong(args[blockAt + 1].str, blockMs) || blockMs < 0)
            {
                badBlockTime(o, blockMs);
                return true;
            }
            immutable xrgErrPrev = gTotalErrorReplies;
            immutable xrgOutBefore = o.length;
            xreadgroupBlock(c, args, cast(size_t) blockAt, cast(ulong) blockMs, o, arena);
            statBlockingReply("xreadgroup", o, xrgOutBefore, xrgErrPrev);
            return true;
        }
    case "BLMPOP":
    case "BZMPOP":
        {
            // B*MPOP timeout numkeys key [key ...] WHERE -> *MPOP numkeys ...
            if (args.length < 4)
            {
                repError(o, uname == "BLMPOP"
                        ? "ERR wrong number of arguments for 'blmpop' command"
                        : "ERR wrong number of arguments for 'bzmpop' command");
                return true;
            }
            ulong timeoutMs;
            if (auto terr = parseTimeout(args[0].str, timeoutMs))
            {
                repError(o, terr);
                return true;
            }
            immutable eb = gTotalErrorReplies, ob = o.length;
            blockingRetry(c, cmd.arr[1 .. $], uname == "BLMPOP" ? "LMPOP" : "ZMPOP",
                    "*-1\r\n", timeoutMs, o, arena);
            statBlockingReply(uname, o, ob, eb);
            return true;
        }
    default:
        return false;
    }
}

/// Send `cmd` through the raft log, wait for it to be applied, and return its
/// reply in `rep`. For a fiber on the shard that owns the keys.
private void raftServe(ref Conn c, scope const(ubyte)[] cmd, ref ByteBuffer rep) nothrow
{
    import dreads.stream : nowMs;

    immutable db = cast(ushort) c.dbp.db;
    rep.clear();
    gRespProto = c.resp3 ? 3 : 2;
    immutable parked = partPark();
    scope (exit)
        partUnpark(parked);
    if (sharded())
        raftWriteViaHop(cmd, db, rep);
    else
    {
        bool ok = false;
        try
            ok = gReplicator.proposeWrite(cmd, nowMs(), db, rep);
        catch (Exception)
        {
        }
        if (!ok)
        {
            rep.clear();
            repError(rep, "READONLY You can't write against a read only replica.");
        }
    }
    gRespProto = c.resp3 ? 3 : 2; // others ran meanwhile
    if (tScriptHold)
        scriptHoldWait();
}

pragma(inline, false) private void badBlockTime(ref ByteBuffer o, long ms) nothrow
{
    repError(o, ms < 0 ? "ERR timeout is negative" : "ERR timeout is not an integer or out of range");
}

/// Is this XREADGROUP one that waits: BLOCK, only new messages, not in a
/// transaction? Then also for how long, and on which streams.
private bool xreadgroupWaits(ref Conn c, const(RVal)[] args, ulong* timeoutMs = null,
        const(RVal)[]* streams = null, ulong* minIdle = null) nothrow
{
    if (c.inMulti || c.inExec)
        return false;
    ptrdiff_t blockAt;
    immutable streamsAt = streamsWord(args, blockAt);
    if (blockAt < 0 || streamsAt < 0 || blockAt > streamsAt)
        return false;
    auto after = args[streamsAt + 1 .. $];
    long ms;
    if (after.length == 0 || after.length % 2 != 0 || !parseLong(args[blockAt + 1].str, ms) || ms < 0)
        return false;
    foreach (ref id; after[$ / 2 .. $])
        if (id.str != ">")
            return false;
    if (timeoutMs !is null)
        *timeoutMs = cast(ulong) ms;
    if (streams !is null)
        *streams = after[0 .. $ / 2];
    if (minIdle !is null)
        for (size_t i = 3; i < streamsAt; i += eqICDebug(args[i].str, "NOACK") ? 1 : 2)
            if (eqICDebug(args[i].str, "CLAIM") && parseLong(args[i + 1].str, ms) && ms >= 0)
                *minIdle = cast(ulong) ms;
    return true;
}

/// The blocking family under raft (all but XREAD, which changes nothing). What a
/// blocked client takes must be taken on every node: the wait happens here, on the
/// leader, and when there is something to take, the command goes through the log in
/// its one-shot form (the apply never waits). Another client may get there first:
/// then the reply is nil and the wait goes on.
private bool serveBlockingRaft(ref Conn c, scope const(char)[] uname,
        const ref RVal cmd, ref ByteBuffer o, ref Arena arena) nothrow
{
    import dreads.obj : ObjType;
    import dreads.streamops : untilClaimed;

    auto args = cmd.arr[1 .. $];
    if (!c.remoteBlock)
    {
        // a read that does not wait has a faster way: the normal write path
        if (uname == "XREADGROUP" && !xreadgroupWaits(c, args))
            return false;
        // replies to earlier commands of the pipeline come first
        if (c.pendingCount > 0)
            flushPending(c, o);
        if (c.shardPendCount > 0)
            flushShardPending(c, o);
    }
    immutable eb = gTotalErrorReplies, ob = o.length;
    scope (exit)
        statBlockingReply(uname, o, ob, eb);
    if (!gReplicator.isLeader)
    {
        repError(o, "READONLY You can't write against a read only replica.");
        return true;
    }
    immutable isStream = uname == "XREADGROUP";
    immutable leading = uname == "BLMPOP" || uname == "BZMPOP";
    immutable many = uname == "BLMOVEM";
    import dreads.listmove : manyNeeded;

    immutable size_t needed = many ? manyNeeded(args) : 1;
    immutable anyKey = uname == "BLPOP" || uname == "BRPOP" || uname == "BZPOPMIN" || uname == "BZPOPMAX";
    bool oneShot = c.inMulti || c.inExec;
    ulong timeoutMs;
    const(RVal)[] keys; // the ones to wait for
    const(char)[] group;
    ulong minIdle = ulong.max; // of CLAIM
    if (isStream)
    {
        if (!xreadgroupWaits(c, args, &timeoutMs, &keys, &minIdle))
            oneShot = true; // history, or malformed: the apply says how
        group = args.length > 1 ? args[1].str : null;
    }
    else
    {
        immutable size_t least = leading ? 4 : many || uname == "BLMOVE" ? 5 : uname == "BRPOPLPUSH" ? 3 : 2;
        if (args.length < least || (!leading && !anyKey && !many && args.length != least))
        {
            repError(o, uname == "BLMPOP" ? "ERR wrong number of arguments for 'blmpop' command"
                    : uname == "BZMPOP" ? "ERR wrong number of arguments for 'bzmpop' command"
                    : many ? "ERR wrong number of arguments for 'blmovem' command" : "ERR wrong number of arguments");
            return true;
        }
        if (auto terr = parseTimeout(args[leading ? 0 : many ? 4 : args.length - 1].str, timeoutMs))
        {
            repError(o, terr);
            return true;
        }
        long nk;
        if (anyKey)
            keys = args[0 .. $ - 1];
        else if (!leading)
            keys = args[0 .. 1];
        else if (parseLong(args[1].str, nk) && nk > 0 && 2 + nk <= args.length)
            keys = args[2 .. 2 + cast(size_t) nk];
    }
    immutable type = isStream ? ObjType.stream : uname[0 .. 2] == "BZ" ? ObjType.zset : ObjType.list;
    immutable nil = gRespProto >= 3 ? "_\r\n" : !isStream && !anyKey && !leading && !many ? "$-1\r\n" : "*-1\r\n";
    // the client's, when nothing came: BLMOVE has a null array too, but in a transaction
    immutable gone = oneShot ? nil : gRespProto >= 3 ? nil : "*-1\r\n";
    immutable db = c.dbp.db;
    long remaining = cast(long) timeoutMs;
    bool firstPass = true, registered = false;
    ulong seen = 0; // XREADGROUP: what was there when the log last said "nothing new"
    ByteBuffer send, rep; // per call: other fibers run while this one waits
    if (isStream)
        afterTheWoken(c);
    int ec = isStream ? gKeyActivity.emitCount : 0;
    // one who waits from here on, not from waitForActivity on: this fiber also yields between
    // looking and parking (the log, the flush), and what is added then must be told
    if (isStream)
        tKeyWaiters++;
    scope (exit)
        if (isStream)
            tKeyWaiters--;
    scope (exit)
        if (registered)
        {
            waitOver(&c, keys);
        }
    for (;;)
    {
        servePass(c);
        if (isStream && c.remoteBlock && remoteBlockCancelled(c, o, gone))
            return true;
        if (barred(c, o))
            return true;
        if (!isStream && !oneShot)
        {
            // before looking: an apply may land while this fiber waits for the log
            if (!registered)
            {
                ensureBlockEvt(&c);
                waitRegister(db, keys, type, &c, needed);
                registered = true;
            }
            ec = c.blockEvt.emitCount;
        }
        // is there anything to take?
        bool take = false, queued = false;
        const(char)[] from;
        ulong now = 0;
        if (isStream)
        {
            take = oneShot;
            foreach (ref k; keys)
            {
                bool wrong;
                auto obj = c.dbp.lookupTyped(k.str, type, wrong);
                auto g = obj is null ? null : obj.stream.groups.get(group);
                if (g is null || firstPass && !g.consumers.exists(args[2].str)) // (it makes the consumer)
                {
                    take = true; // an error, and the apply words it
                    break;
                }
                if (obj.stream.lastId > g.lastDelivered)
                    now = (now ^ obj.stream.lastId.ms ^ (obj.stream.lastId.seq << 32)
                            ^ (g.lastDelivered.ms << 7) ^ (g.lastDelivered.seq << 39)) * 0x9E3779B97F4A7C15UL | 1;
            }
            // (the entries past the cursor may have been deleted: ask once)
            if (now != 0 && now != seen)
                take = true;
            if (minIdle != ulong.max && !take)
                take = untilClaimed(*c.dbp, keys, group, minIdle) == 0;
        }
        else
        {
            foreach (ref k; keys)
            {
                bool wrong;
                auto obj = c.dbp.lookupTyped(k.str, type, wrong);
                if (wrong && firstPass)
                {
                    repError(o, "WRONGTYPE Operation against a key holding the wrong kind of value");
                    return true;
                }
                if (obj is null || obj.containerLen < needed)
                    continue;
                if ((anyKey || keys.length == 1) && !mayAsk(db, k.str, &c, obj.containerLen))
                {
                    queued = true; // FIFO: earlier-blocked clients are served first
                    continue;
                }
                take = true;
                from = k.str;
                break;
            }
            if (!take && !queued && firstPass)
            {
                // nothing there: run it for its argument errors, it changes nothing
                rep.clear();
                cast(void) dispatch(cmd, *c.dbp, rep, arena);
                propagationOverride.clear();
                auto r = cast(const(char)[]) rep.data;
                if (r.length && r[0] == '-' && !(r.length >= 10 && r[1 .. 10] == "WRONGTYPE"))
                {
                    o.append(rep.data);
                    return true;
                }
            }
        }
        if (take)
        {
            send.clear();
            if (anyKey)
            {
                repArrayHeader(send, 3);
                repBulk(send, uname);
                repBulk(send, from);
                repBulk(send, "0");
            }
            else
            {
                repArrayHeader(send, cmd.arr.length);
                foreach (ref a; cmd.arr)
                    repBulk(send, a.str);
            }
            c.popSent = true;
            if (c.popAwaited)
            {
                c.popAwaited = false;
                foreach (ref k; keys)
                    wakeKey(db, *c.dbp, k.str); // (they go on after this fiber has asked)
            }
            raftServe(c, send.data, rep);
            c.popSent = false;
            if (cast(const(char)[]) rep.data != nil)
            {
                o.append(rep.data);
                return true;
            }
            seen = now;
        }
        firstPass = false;
        if (oneShot)
        {
            o.append(gone);
            return true;
        }
        flushBeforeBlock(c, o);
        if (isStream)
        {
            if (!waitForActivity(&c, ec, remaining, timeoutMs, keys, true,
                    minIdle == ulong.max ? minIdle : untilClaimed(*c.dbp, keys, group, minIdle)))
            {
                unparked(c, o, gone);
                return true;
            }
            continue;
        }
        final switch (blockWait(&c, ec, remaining, timeoutMs))
        {
        case BlockWake.timedOut:
            o.append(gone);
            return true;
        case BlockWake.disconnected:
            return true;
        case BlockWake.ready:
            break;
        }
        if (handleUnblock(c, o, gone))
            return true;
    }
}

// Each pass of a blocking serve starts here. Other commands ran while the client
// was parked: the clock moved, and the ambient db is the last one's. The effects
// below (the pop's log record, an expired key's DEL, their events) go by it.
private void servePass(ref Conn c) nothrow
{
    refreshDetClock();
    gNotifyDb = c.dbp.db;
}

/// Each pass again: who waits may have lost the right to what it asked for, and is told so instead of
/// being served. One of another shard is looked up here, by its id: every shard has all the users.
private bool barred(ref Conn c, ref ByteBuffer o) nothrow
{
    if (!gAclActive || c.blockCmd is null)
        return false;
    if (c.remoteBlock)
    {
        import dreads.acl : aclUserById;

        if (c.remotePend is null || c.remotePend.user == 0)
            return false;
        c.user = aclUserById(c.remotePend.user);
        if (c.user is null) // (deleted: its connection is being closed)
        {
            repError(o, "NOPERM No permissions to access a key");
            return true;
        }
    }
    return c.user !is null && aclDenies(c, *c.blockCmd, c.blockCmd.arr[0].str, o);
}

/// BLPOP / BRPOP: keys..., timeout. Reply *2 [key, value] or nil array.
private void blockingPop(ref Conn c, const(RVal)[] args, bool fromLeft,
        ref ByteBuffer o, ref Arena arena) nothrow
{
    import dreads.obj : ObjType;

    if (args.length < 2)
    {
        repError(o, "ERR wrong number of arguments");
        return;
    }
    ulong timeoutMs;
    if (auto terr = parseTimeout(args[$ - 1].str, timeoutMs))
    {
        repError(o, terr);
        return;
    }
    auto keys = args[0 .. $ - 1];
    immutable db = c.dbp.db;
    long remaining = cast(long) timeoutMs;
    bool firstPass = true;
    bool registered = false;
    // On exit: invalidate this block's deque entries, THEN wake the next front of
    // any still-ready key (self is now stale so the signal advances to the next
    // waiter — this covers the served-key cascade AND the errored/timed-out case).
    scope (exit)
        if (registered)
        {
            waitOver(&c, keys);
        }
    for (;;)
    {
        servePass(c); // real time passed while parked ⇒ observe expiries
        if (barred(c, o))
            return;
        foreach (ref k; keys)
        {
            bool wrong;
            auto obj = c.dbp.lookupTyped(k.str, ObjType.list, wrong);
            if (wrong)
            {
                // once blocked, a wrong-typed key never wakes the client
                if (firstPass)
                {
                    repError(o, "WRONGTYPE Operation against a key holding the wrong kind of value");
                    return;
                }
                continue;
            }
            if (obj is null || obj.list.length == 0)
                continue;
            if (keyHeldByOther(*c.dbp, k.str, ObjType.list, &c))
                continue; // FIFO: an earlier-blocked client serves this key first
            repArrayHeader(o, 2);
            repBulk(o, k.str);
            repBulk(o, fromLeft ? obj.list.front : obj.list.back);
            if (fromLeft)
                obj.list.popFront();
            else
                obj.list.popBack();
            notifyKeyspaceEvent(NClass.list, fromLeft ? "lpop" : "rpop", k.str);
            c.dbp.delIfEmpty(k.str, obj);
            logEffect(fromLeft ? "LPOP" : "RPOP", k.str);
            return; // scope(exit) wakes the next front if the list still has data
        }
        firstPass = false;
        if (c.inMulti || c.inExec)
        {
            repNullArray(o);
            return;
        }
        if (!registered)
        {
            ensureBlockEvt(&c);
            waitRegister(db, keys, ObjType.list, &c);
            registered = true;
        }
        flushBeforeBlock(c, o); // send replies to earlier pipelined cmds before parking
        immutable ec = c.blockEvt.emitCount; // no yield since register ⇒ no lost/spurious wake
        final switch (blockWait(&c, ec, remaining, timeoutMs))
        {
        case BlockWake.timedOut:
            repNullArray(o);
            return;
        case BlockWake.disconnected:
            return; // peer gone; scope(exit) unregisters + drops the blocked count
        case BlockWake.ready:
            break;
        }
        if (handleUnblock(c, o, gRespProto >= 3 ? "_\r\n" : "*-1\r\n"))
            return;
    }
}

/// BZPOPMIN / BZPOPMAX: keys..., timeout. Reply *3 [key, member, score] or nil.
private void blockingZPop(ref Conn c, const(RVal)[] args, bool popMax,
        ref ByteBuffer o, ref Arena arena) nothrow
{
    import dreads.commands : repDouble;
    import dreads.obj : ObjType;

    if (args.length < 2)
    {
        repError(o, "ERR wrong number of arguments");
        return;
    }
    ulong timeoutMs;
    if (auto terr = parseTimeout(args[$ - 1].str, timeoutMs))
    {
        repError(o, terr);
        return;
    }
    auto keys = args[0 .. $ - 1];
    immutable db = c.dbp.db;
    long remaining = cast(long) timeoutMs;
    bool firstPass = true;
    bool registered = false;
    scope (exit)
        if (registered)
        {
            waitOver(&c, keys);
        }
    for (;;)
    {
        servePass(c);
        if (barred(c, o))
            return;
        foreach (ref k; keys)
        {
            bool wrong;
            auto obj = c.dbp.lookupTyped(k.str, ObjType.zset, wrong);
            if (wrong)
            {
                // once blocked, a wrong-typed key never wakes the client
                if (firstPass)
                {
                    repError(o, "WRONGTYPE Operation against a key holding the wrong kind of value");
                    return;
                }
                continue;
            }
            if (obj is null || obj.zset.length == 0)
                continue;
            if (keyHeldByOther(*c.dbp, k.str, ObjType.zset, &c))
                continue; // FIFO: an earlier-blocked client serves this key first
            const(char)[] victim;
            repArrayHeader(o, 3);
            repBulk(o, k.str);
            obj.zset.walkRange(0, 1, popMax, (m, s) {
                repBulk(o, m);
                repDouble(o, s);
                victim = arena.dupString(m);
                return 0;
            });
            obj.zset.remove(victim);
            notifyKeyspaceEvent(NClass.zset, popMax ? "zpopmax" : "zpopmin", k.str);
            c.dbp.delIfEmpty(k.str, obj);
            logEffect(popMax ? "ZPOPMAX" : "ZPOPMIN", k.str);
            return; // scope(exit) wakes the next front if the zset still has data
        }
        firstPass = false;
        if (c.inMulti || c.inExec)
        {
            repNullArray(o);
            return;
        }
        if (!registered)
        {
            ensureBlockEvt(&c);
            waitRegister(db, keys, ObjType.zset, &c);
            registered = true;
        }
        flushBeforeBlock(c, o); // send replies to earlier pipelined cmds before parking
        immutable ec = c.blockEvt.emitCount;
        final switch (blockWait(&c, ec, remaining, timeoutMs))
        {
        case BlockWake.timedOut:
            repNullArray(o);
            return;
        case BlockWake.disconnected:
            return; // peer gone; scope(exit) unregisters + drops the blocked count
        case BlockWake.ready:
            break;
        }
        if (handleUnblock(c, o, gRespProto >= 3 ? "_\r\n" : "*-1\r\n"))
            return;
    }
}

// Classify the blocking source keys: 1 = some key has servable data (right type
// + non-empty), -1 = none has data but some key is wrong-typed, 0 = all empty.
// Blocking commands only SERVE (dispatch) when the source has data; an empty
// source blocks regardless of the destination type (matching Redis) — so a
// wrong-typed dest never surfaces until there's something to move.
private int blockSourceState(ref Conn c, const(RVal)[] keys, ObjType t) nothrow
{
    bool wrongSeen = false;
    foreach (ref k; keys)
    {
        bool wrong;
        auto o = c.dbp.lookupTyped(k.str, t, wrong);
        if (wrong)
            wrongSeen = true;
        else if (o !is null && o.containerLen > 0)
            return 1;
    }
    return wrongSeen ? -1 : 0;
}

/// Generic retry loop: rewrites the blocking command into its non-blocking
/// form (parts = original tokens minus the timeout), dispatches it, and
/// waits when the reply equals nilReply. The effective command is what the
/// AOF sees (via the normal executeCommand path is bypassed here, so log it).
private void blockingRetry(ref Conn c, const(RVal)[] parts, string verb,
        string nilReply, ulong timeoutMs, ref ByteBuffer o, ref Arena arena,
        const(RVal)[] more = null, size_t needed = 1) nothrow
{
    // NOT static: a blocked fiber yields while OTHER fibers run blockingRetry, and
    // a shared TLS buffer would be overwritten with another client's command — the
    // woken fiber would then re-parse someone else's rewritten command. Per-call.
    ByteBuffer synth; // rebuilt command bytes (must survive across the block's yields)
    ByteBuffer attempt; // dispatch reply staging
    synth.clear();
    auto argTokens = parts[1 .. $];
    repArrayHeader(synth, 1 + argTokens.length + more.length); // (`more`: what came after the timeout)
    repBulk(synth, verb);
    foreach (ref p; argTokens)
        repBulk(synth, p.str);
    foreach (ref p; more)
        repBulk(synth, p.str);

    // the blocking key set: LMOVE/RPOPLPUSH block on the source (argTokens[0]);
    // LMPOP/ZMPOP block on the `numkeys` keys after the count (argTokens[1..1+N]).
    const(RVal)[] blockKeys;
    immutable moves = verb == "LMOVE" || verb == "RPOPLPUSH" || verb == "LMOVEM";
    if (moves)
    {
        if (argTokens.length >= 1)
            blockKeys = argTokens[0 .. 1];
    }
    else
    {
        long nk;
        if (argTokens.length >= 2 && parseLong(argTokens[0].str, nk) && nk > 0
                && 1 + nk <= argTokens.length)
            blockKeys = argTokens[1 .. 1 + cast(size_t) nk];
    }

    import dreads.obj : ObjType;

    immutable srcType = verb == "ZMPOP" ? ObjType.zset : ObjType.list;
    immutable db = c.dbp.db;
    long remaining = cast(long) timeoutMs;
    bool firstPass = true;
    bool registered = false;
    scope (exit)
        if (registered)
        {
            waitOver(&c, blockKeys, moves ? argTokens[1].str : null);
        }
    // the rewritten command replies through the connection's protocol, so the
    // "nothing to serve" sentinel is `_` under RESP3
    auto nil = gRespProto >= 3 ? "_\r\n" : nilReply;
    // nothing came: BLMOVE and BRPOPLPUSH say so with a null array, though what they move is
    // a string
    // (in a transaction, where nobody waits, a null string)
    auto gone = gRespProto >= 3 ? nil : c.inMulti || c.inExec ? nil : "*-1\r\n";
    for (;;)
    {
        servePass(c);
        attempt.clear();
        RVal cmd2;
        size_t pos = 0;
        if (parseValue(synth.data, pos, arena, cmd2) != ParseStatus.ok)
        {
            repError(o, "ERR internal blocking rewrite failed");
            return;
        }
        if (barred(c, o))
            return;
        // Dispatch on the FIRST attempt (to validate args / surface a wrong-typed
        // source) and whenever the source has data. An empty source blocks.
        immutable st = blockSourceState(c, blockKeys, srcType);
        // FIFO fairness (single-source BLMOVE/BRPOPLPUSH): if an earlier-blocked
        // client is queued ahead on the source, don't let this one steal the value
        // inline — queue behind it (see keyHeldByOther / blockingPop). Multi-key
        // BLMPOP/BZMPOP is left to dispatch's own first-with-data pick.
        immutable srcHeld = blockKeys.length == 1
            && keyHeldByOther(*c.dbp, blockKeys[0].str, srcType, &c);
        if ((firstPass || st == 1) && !srcHeld)
        {
            dispatch(cmd2, *c.dbp, attempt, arena);
            propagationOverride.clear();
            auto rep = cast(const(char)[]) attempt.data;
            if (rep.length > 0 && rep[0] == '-')
            {
                // Surface real errors; but a WRONGTYPE with an EMPTY source is a
                // destination error we shouldn't raise yet — an empty source must
                // block regardless of the dest type (Redis). Surface a WRONGTYPE
                // only when the source has data (dst error, source intact via
                // lmove's dst-first check) or the source itself is wrong-typed on
                // the first attempt. Non-WRONGTYPE errors (bad numkeys/syntax) are
                // validation and always surface.
                immutable isWrongType = rep.length >= 10 && rep[1 .. 10] == "WRONGTYPE";
                if (!isWrongType || st == 1 || (firstPass && st == -1))
                {
                    o.append(attempt.data);
                    return;
                }
                rep = nil; // WRONGTYPE dst on an empty source ⇒ keep waiting
            }
            if (rep != nil)
            {
                o.append(attempt.data);
                if (myAof().enabled)
                    myAof().append(synth.data);
                noteWrite(cmd2);
                return;
            }
        }
        firstPass = false;
        if (c.inMulti || c.inExec)
        {
            o.append(gone);
            return;
        }
        if (!registered)
        {
            ensureBlockEvt(&c);
            if (blockKeys.length)
                waitRegister(db, blockKeys, srcType, &c, needed);
            registered = true;
        }
        flushBeforeBlock(c, o); // send replies to earlier pipelined cmds before parking
        immutable ec = c.blockEvt.emitCount;
        final switch (blockWait(&c, ec, remaining, timeoutMs))
        {
        case BlockWake.timedOut:
            o.append(gone);
            return;
        case BlockWake.disconnected:
            return; // peer gone; scope(exit) unregisters + drops the blocked count
        case BlockWake.ready:
            break;
        }
        if (handleUnblock(c, o, gone))
            return;
    }
}

/// XREAD ... BLOCK ms ... : strips BLOCK, resolves "$" to each stream's
/// current last id ONCE (Redis semantics), then retries until data/timeout.
private void xreadBlock(ref Conn c, const(RVal)[] args, size_t blockAt,
        ulong timeoutMs, ref ByteBuffer o, ref Arena arena) nothrow
{
    import core.stdc.stdio : snprintf;

    import dreads.obj : ObjType;

    // per-call (NOT static/TLS): a parked fiber yields in waitForActivity while
    // OTHER blocked fibers on this thread run this same function — a shared TLS
    // buffer would be clobbered and the woken fiber would re-parse someone
    // else's rewritten command (same rule blockingRetry documents).
    ByteBuffer synth;
    synth.clear();
    // locate STREAMS to know where ids start
    ptrdiff_t same;
    immutable streamsAt = streamsWord(args, same);
    if (streamsAt < 0 || (args.length - streamsAt - 1) % 2 != 0)
    {
        repError(o, "ERR syntax error");
        return;
    }
    auto half = (args.length - streamsAt - 1) / 2;

    // count synth tokens: original minus the BLOCK pair, plus the verb
    repArrayHeader(synth, args.length - 2 + 1);
    repBulk(synth, "XREAD");
    foreach (i, ref a; args)
    {
        if (i == blockAt || i == blockAt + 1)
            continue;
        bool isIdSlot = i > cast(size_t) streamsAt + half;
        if (isIdSlot && a.str == "$")
        {
            // resolve to the stream's current last id
            auto keyIdx = i - half;
            bool wrong;
            auto obj = c.dbp.lookupTyped(args[keyIdx].str, ObjType.stream, wrong);
            char[48] b = void;
            auto ms = obj is null ? 0 : obj.stream.lastId.ms;
            auto seq = obj is null ? 0 : obj.stream.lastId.seq;
            auto n = snprintf(b.ptr, b.length, "%llu-%llu", ms, seq);
            repBulk(synth, b[0 .. n]);
        }
        else
            repBulk(synth, a.str);
    }

    ByteBuffer attempt; // per-call, same rule as `synth` above
    auto ec = gKeyActivity.emitCount;
    long remaining = cast(long) timeoutMs;
    bool firstPass = true;
    immutable xnil = gRespProto >= 3 ? "_\r\n" : "*-1\r\n"; // XREAD nil per protocol
    for (;;)
    {
        // remote block (phase 2.5b): the requester may have cancelled while we
        // waited — disconnect ⇒ empty reply (discarded), UNBLOCK ⇒ nil/-UNBLOCKED
        if (c.remoteBlock && remoteBlockCancelled(c, o, xnil))
            return;
        attempt.clear();
        RVal cmd2;
        size_t pos = 0;
        if (parseValue(synth.data, pos, arena, cmd2) != ParseStatus.ok)
        {
            repError(o, "ERR internal blocking rewrite failed");
            return;
        }
        if (barred(c, o))
            return;
        dispatch(cmd2, *c.dbp, attempt, arena);
        auto rep = cast(const(char)[]) attempt.data;
        auto nil = xnil;
        // A WRONGTYPE that appears only AFTER blocking means the key changed type
        // while we waited (XADD then DEL then LPUSH): keep waiting, don't wake with
        // an error. On the first attempt a wrong-typed key is a real error.
        immutable isWrongType = rep.length >= 10 && rep[1 .. 10] == "WRONGTYPE";
        if (rep != nil && !(isWrongType && !firstPass))
        {
            o.append(attempt.data);
            return;
        }
        firstPass = false;
        if (c.inMulti || c.inExec || !waitForActivity(&c, ec, remaining, timeoutMs,
                args[streamsAt + 1 .. $][0 .. half], false))
        {
            unparked(c, o, nil);
            return;
        }
    }
}

// A remote block's cancel check (phase 2.5b), shared by the XREAD/XREADGROUP
// retry loops (the pop family handles cancel inside blockWait/peerGone). True ⇒
// the caller must return: disconnect (1) leaves `o` untouched (an empty reply
// completes the pending handshake; the requester's peer is gone), CLIENT
// UNBLOCK maps to the command's nil (2) or -UNBLOCKED (3).
private bool remoteBlockCancelled(ref Conn c, ref ByteBuffer o, scope const(char)[] nilReply) nothrow
{
    import core.atomic : atomicLoad;

    immutable k = atomicLoad(c.remotePend.cancel);
    if (k == 0)
        return false;
    if (k == 2)
        o.append(nilReply);
    else if (k == 3)
        repError(o, "UNBLOCKED client unblocked via CLIENT UNBLOCK");
    return true;
}

/// Count a blocking command's final reply into INFO commandstats/errorstats —
/// blocking serves happen in the server layer and bypass executeCommand's
/// accounting, so a blocked XREADGROUP that wakes with -NOGROUP would otherwise
/// not register (calls/failed_calls/total_error_replies). Mirrors that path.
private void statBlockingReply(scope const(char)[] uname, ref ByteBuffer o,
        size_t outBefore, ulong errPrev) nothrow
{
    immutable errored = o.length > outBefore && o.data[outBefore] == '-';
    if (errored && gTotalErrorReplies == errPrev)
        statErrorReply(cast(const(char)[]) o.data[outBefore .. $]);
    char[CMD_NAME_MAX] lc = void; // aclCmdIndex wants the lowercase name
    immutable n = uname.length <= lc.length ? uname.length : lc.length;
    foreach (i; 0 .. n)
    {
        immutable ch = uname[i];
        lc[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    }
    statCall(aclCmdIndex(cast(const(char)[]) lc[0 .. n]), errored);
}

/// XREADGROUP ... BLOCK ms ... >  : strips the BLOCK pair and retries the group
/// read until a `>` delivers (or timeout). Fan-out like XREAD (all group members
/// wake on any XADD via gKeyActivity — the group's lastDelivered cursor serializes
/// who gets which entry, so no per-key FIFO hand-off is needed). Unlike XREAD it
/// is a WRITE — a served pass advances the cursor and registers the PEL, so it is
/// logged (see logReadAt), exactly as the non-blocking path does.
private void xreadgroupBlock(ref Conn c, const(RVal)[] args, size_t blockAt,
        ulong timeoutMs, ref ByteBuffer o, ref Arena arena) nothrow
{
    // per-call (not TLS): the fiber yields across the block while other fibers
    // run this same function — a shared buffer would be clobbered.
    ByteBuffer synth;
    synth.clear();
    // rewrite XREADGROUP without the BLOCK pair; `>` is kept verbatim (the group
    // cursor, not a resolvable id like XREAD's `$`).
    repArrayHeader(synth, args.length - 2 + 1);
    repBulk(synth, "XREADGROUP");
    foreach (i, ref a; args)
    {
        if (i == blockAt || i == blockAt + 1)
            continue;
        repBulk(synth, a.str);
    }

    const(RVal)[] keys;
    import dreads.streamops : untilClaimed;

    ulong minIdle = ulong.max; // of CLAIM
    cast(void) xreadgroupWaits(c, args, null, &keys, &minIdle);
    ByteBuffer attempt;
    afterTheWoken(c);
    auto ec = gKeyActivity.emitCount;
    long remaining = cast(long) timeoutMs;
    immutable nil = gRespProto >= 3 ? "_\r\n" : "*-1\r\n"; // XREADGROUP empty reply
    for (;;)
    {
        // remote block (phase 2.5b): requester cancelled while we waited
        if (c.remoteBlock && remoteBlockCancelled(c, o, nil))
            return;
        attempt.clear();
        RVal cmd2;
        size_t pos = 0;
        if (parseValue(synth.data, pos, arena, cmd2) != ParseStatus.ok)
        {
            repError(o, "ERR internal blocking rewrite failed");
            return;
        }
        if (barred(c, o))
            return;
        gWriteNoOp = false;
        dispatch(cmd2, *c.dbp, attempt, arena);
        auto rep = cast(const(char)[]) attempt.data;
        if (rep == nil && !gWriteNoOp) // nothing to read, but its consumer is new
        {
            if (myAof().enabled)
                myAof().append(propagationOverride.data);
            noteWriteInside(cmd2); // (it gives the ones who wait nothing to read)
        }
        scope (exit)
            propagationOverride.clear();
        // a real error (NOGROUP, WRONGTYPE, bad id) surfaces immediately
        if (rep.length > 0 && rep[0] == '-')
        {
            o.append(attempt.data);
            return;
        }
        if (rep != nil)
        {
            // served: a `>` delivery advanced the cursor + PEL — reply, log, wake
            o.append(attempt.data);
            if (myAof().enabled)
                myAof().append(propagationOverride.empty ? synth.data : propagationOverride.data);
            noteWrite(cmd2);
            return;
        }
        if (!waitForActivity(&c, ec, remaining, timeoutMs, keys, true,
                minIdle == ulong.max ? minIdle : untilClaimed(*c.dbp, keys, args[1].str, minIdle)))
        {
            unparked(c, o, nil);
            return;
        }
    }
}

/// Logs a single-key effect command (LPOP key / ZPOPMIN key ...) to the AOF.
private void logEffect(string verb, scope const(char)[] key) nothrow
{
    noteWriteKey(key);
    wakeKeyActivity();
    if (!myAof().enabled)
        return;
    static ByteBuffer eff; // TLS
    eff.clear();
    repArrayHeader(eff, 2);
    repBulk(eff, verb);
    repBulk(eff, key);
    myAof().append(eff.data);
}

private void unregisterMonitor(Conn* c) nothrow
{
    import dreads.monitor : monitorRemove;

    if (gMonitors.remove(connIdKey(c.id)))
        monitorRemove();
}

/// `cmd` of `c` is about to run: to whom does MONITOR.
private void feedMonitors(ref Conn c, scope const(RVal)[] cmd) nothrow
{
    import dreads.monitor : monitorFeed;

    if (c.inner)
        return;
    uint db = c.dbp.db;
    long n;
    if (cmd.length == 2 && c.lastOpcode == cmdIx!"select" && parseLong(cmd[1].str, n) && n >= 0 && n < RESP_DBS)
        db = cast(uint) n; // (the new one, as in Redis)
    monitorFeed(db, c.addr.length ? cast(const(char)[]) c.addr[] : "?", cmd);
}

/// EXEC of `c` goes ahead: what it queued, then itself.
private void feedMonitorsExec(ref Conn c, const ref RVal exec, ref Arena arena) nothrow
{
    size_t pos;
    foreach (_; 0 .. c.multiCount)
    {
        RVal q;
        if (parseValue(c.multiQueue.data, pos, arena, q) != ParseStatus.ok)
            break;
        feedMonitors(c, q.arr);
    }
    feedMonitors(c, exec.arr);
}

/// Hands this thread's monitors what they are to see, as long as the thread lives.
private void monitorLoop() nothrow
{
    import dreads.monitor : tMonitorBox;

    int seen = tMonitorBox.event.emitCount;
    for (;;)
        if (!monitorHandOut())
            seen = tMonitorBox.event.waitUninterruptible(seen);
}

/// False: there was nothing.
private bool monitorHandOut() nothrow
{
    import dreads.monitor : tMonitorBox;

    static ByteBuffer lines; // TLS; nothing here yields, so it is empty again before anybody else comes
    if (tMonitorBox is null)
        return false;
    tMonitorBox.take(lines);
    if (lines.length == 0)
        return false;
    auto m = rcFromBytes(lines.data); // shared by them all
    foreach (i; 0 .. gMonitors.capacity)
    {
        if (!gMonitors.slotLive(i))
            continue;
        auto key = gMonitors.keyAt(i);
        auto s = connById(*cast(const(ulong)*) key.ptr);
        if (!s.isNull)
            connSink(cast(void*)&s.get(), m);
    }
    rcRelease(m);
    lines.clear();
    lines.trim(1 << 16);
    return true;
}

/// CLIENT GETNAME/SETNAME/ID/INFO/NO-EVICT/NO-TOUCH/LIST (minimal).
// One CLIENT LIST / CLIENT INFO line for a connection (newline-terminated).
// CLIENT SETINFO <lib-name|lib-ver> <value> — attach a client library identity
// to this connection (surfaced in CLIENT INFO/LIST). The value may not contain
// spaces, newlines or other control characters; RESET does NOT clear it.
private void clientSetInfo(ref Conn c, const(RVal)[] args, ref ByteBuffer o) nothrow
{
    if (args.length != 2)
    {
        repError(o, "ERR wrong number of arguments for 'client|setinfo' command");
        return;
    }
    auto attr = args[0].str;
    auto val = args[1].str;
    foreach (ch; val)
    {
        if (ch == ' ' || ch == '\n' || ch == '\r' || ch < 0x21 || ch == 0x7f)
        {
            repError(o,
                    "ERR lib-name/lib-ver cannot contain spaces, newlines or special characters.");
            return;
        }
    }
    if (eqICDebug(attr, "LIB-NAME")) // eqICDebug compares against UPPER case
    {
        c.libName.clear();
        c.libName.put(val);
    }
    else if (eqICDebug(attr, "LIB-VER"))
    {
        c.libVer.clear();
        c.libVer.put(val);
    }
    else
    {
        repQuotedErr(o, "ERR Unrecognized option ", attr);
        return;
    }
    repSimple(o, "OK");
}

private void appendConnInfo(Conn* c, ref ByteBuffer o) nothrow
{
    import dreads.mem : appendf;

    // Build cmd= lazily (this runs only on CLIENT LIST/INFO, never the hot path):
    // a container command renders as `container|subcommand`.
    char[65] cmdBuf = void;
    const(char)[] lastCmd = "NULL";
    if (c.lastCmdLen)
    {
        auto name = cast(const(char)[]) c.lastCmdBuf[0 .. c.lastCmdLen];
        if (c.lastArgLen && aclIsContainer(name))
        {
            size_t k;
            foreach (ch; name)
                cmdBuf[k++] = ch;
            cmdBuf[k++] = '|';
            foreach (ch; c.lastArgBuf[0 .. c.lastArgLen])
                cmdBuf[k++] = ch;
            lastCmd = cast(const(char)[]) cmdBuf[0 .. k];
        }
        else
            lastCmd = name;
    }
    auto addr = c.addr.length ? cast(const(char)[]) c.addr[] : "?";
    auto laddr = c.laddr.length ? cast(const(char)[]) c.laddr[] : "?";
    auto ln = c.libName.length ? cast(const(char)[]) c.libName[] : "";
    auto lv = c.libVer.length ? cast(const(char)[]) c.libVer[] : "";
    immutable now = nowMs();
    long age = c.connMs ? (now - c.connMs) / 1000 : 0;
    long idle = c.lastActiveMs ? (now - c.lastActiveMs) / 1000 : 0;
    if (idle < 0)
        idle = 0;
    // redir: the tracking redirection target id, 0: none, -1: no tracking.
    long redir = c.tracking ? cast(long) c.trackRedir : -1;
    char[16] fbuf = void;
    auto pf = connFlags(*c, fbuf[]);
    char[17] flagsz = void; // null-terminated for %s
    foreach (k, ch; pf)
        flagsz[k] = ch;
    flagsz[pf.length] = '\0';
    // Per-connection memory/buffer accounting (qbuf*, argv-mem, rbs, obl,
    // tot-mem) is NOT tracked — the input/output buffers live on the serve fiber's
    // stack, not on Conn. Report 0 (honest "not measured") rather than a fabricated
    // plausible number; the introspection globs accept it, and a monitoring client
    // reads 0 as unpopulated instead of trusting a made-up size. fd is likewise not
    // the real socket fd (vibe abstracts it) — report the connection id as a stable,
    // unique per-client handle.
    appendf(o,
            "id=%llu addr=%.*s laddr=%.*s fd=%llu name=%.*s age=%lld idle=%lld flags=%s"
            ~ " capa=%s db=%d sub=%d psub=%d ssub=%d multi=%d watch=%d qbuf=0 qbuf-free=0"
            ~ " argv-mem=0 multi-mem=0 rbs=0 rbp=0 obl=0 oll=%llu omem=%llu tot-mem=0"
            ~ " events=r cmd=%.*s user=%.*s redir=%lld resp=%d lib-name=%.*s lib-ver=%.*s"
            ~ " tot-net-in=%llu tot-net-out=%llu tot-cmds=%llu\n",
            c.id, cast(int) addr.length, addr.ptr, cast(int) laddr.length, laddr.ptr,
            c.id, cast(int) c.clientName.length, c.clientName[].ptr,
            age, idle, flagsz.ptr,
            c.capaRedirect ? "r".ptr : "".ptr,
            c.dbp.db, cast(int) c.sub.channels.length, cast(int) c.sub.patterns.length,
            cast(int) c.shardSub.channels.length,
            c.inMulti ? cast(int) c.multiCount : -1, cast(int) c.watchedCount,
            cast(ulong) c.oq.count, cast(ulong)(c.oq.bytes + c.oq.own),
            cast(int) lastCmd.length, lastCmd.ptr,
            cast(int)(c.user !is null ? c.user.name.length : 7),
            c.user !is null ? c.user.name.ptr : "default".ptr,
            redir, c.resp3 ? 3 : 2,
            cast(int) ln.length, ln.ptr, cast(int) lv.length, lv.ptr,
            c.totNetIn, c.totNetOut, c.totCmds);
}

private bool clientCmd(ref Conn c, const(RVal)[] args, ref ByteBuffer o) nothrow
{
    import core.stdc.stdio : snprintf;

    if (args.length == 0)
    {
        repError(o, "ERR wrong number of arguments for 'client' command");
        return true;
    }
    auto sub = args[0].str;
    if (eqICDebug(sub, "ID"))
        repInt(o, cast(long) c.id);
    else if (eqICDebug(sub, "GETNAME"))
    {
        if (c.clientName.length)
            repBulk(o, c.clientName[]);
        else
            repNullBulk(o);
    }
    else if (eqICDebug(sub, "SETNAME") && args.length == 2)
    {
        foreach (ch; args[1].str)
        {
            if (ch == ' ' || ch == '\n' || ch == '\r')
            {
                repError(o, "ERR Client names cannot contain spaces, newlines or special characters.");
                return true;
            }
        }
        c.clientName.clear();
        c.clientName.put(args[1].str);
        repSimple(o, "OK");
    }
    else if (eqICDebug(sub, "INFO"))
    {
        static ByteBuffer lb; // TLS
        lb.clear();
        appendConnInfo(&c, lb);
        repVerbatim(o, "txt", cast(const(char)[]) lb.data);
    }
    else if (eqICDebug(sub, "LIST"))
        return clientList(c, args[1 .. $], o);
    else if (eqICDebug(sub, "KILL"))
        return clientKill(c, args[1 .. $], o);
    else if (eqICDebug(sub, "UNBLOCK"))
    {
        // CLIENT UNBLOCK <id> [TIMEOUT|ERROR] — wake a client parked in a
        // blocking command: TIMEOUT (default) replies as if it timed out, ERROR
        // replies -UNBLOCKED. :1 if it was blocked and got unblocked, else :0.
        if (args.length < 2 || args.length > 3)
        {
            repError(o, "ERR wrong number of arguments for 'client|unblock' command");
            return true;
        }
        long id;
        if (!parseLong(args[1].str, id))
        {
            repError(o, "ERR value is not an integer or out of range");
            return true;
        }
        ubyte mode = 1; // TIMEOUT
        if (args.length == 3)
        {
            if (eqICDebug(args[2].str, "ERROR"))
                mode = 2;
            else if (!eqICDebug(args[2].str, "TIMEOUT"))
            {
                repError(o, "ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR");
                return true;
            }
        }
        // A CLIENT PAUSE holds blocked clients in place — unblocking one would let
        // it proceed past the barrier, so CLIENT UNBLOCK is a no-op (returns 0)
        // while a window is open; it works again after UNPAUSE.
        immutable paused = gPauseUntilMs != 0 && nowMs() < gPauseUntilMs;
        long unblocked = 0;
        if (!paused)
        {
            auto s = connById(cast(ulong) id); // O(1) id lookup -> strong lock
            auto p = s.isNull ? null : &s.get();
            if (p !is null && p !is &c && p.blocked)
            {
                p.unblockReq = mode;
                if (p.blockEvtInit)
                    p.blockEvt.emit(); // wake it; the block loop honours unblockReq
                if (p.streamWait)
                    wakeStreams();
                unblocked = 1;
            }
        }
        repInt(o, unblocked);
        return true;
    }
    else if (eqICDebug(sub, "IMPORT-SOURCE") && args.length == 2)
    {
        import dreads.obj : gImportMode;

        if (eqICDebug(args[1].str, "ON"))
        {
            if (!gImportMode)
                repError(o, "ERR Server is not in import mode");
            else
            {
                c.importSource = true;
                repSimple(o, "OK");
            }
        }
        else if (eqICDebug(args[1].str, "OFF"))
        {
            c.importSource = false;
            repSimple(o, "OK");
        }
        else
            repError(o, "ERR syntax error");
    }
    else if (eqICDebug(sub, "PAUSE") && (args.length == 2 || args.length == 3))
    {
        import dreads.stream : nowMs;

        long ms;
        if (!parseLong(args[1].str, ms))
            repError(o, "ERR timeout is not an integer or out of range");
        else if (ms < 0)
            repError(o, "ERR timeout is negative");
        else
        {
            bool all = true; // default ALL (matches Valkey)
            bool badMode;
            if (args.length == 3)
            {
                if (eqICDebug(args[2].str, "WRITE"))
                    all = false;
                else if (eqICDebug(args[2].str, "ALL"))
                    all = true;
                else
                    badMode = true;
            }
            if (badMode)
                repError(o, "ERR CLIENT PAUSE mode must be WRITE or ALL");
            else
            {
                pauseHere(cast(ulong) ms, all, c.id);
                repSimple(o, "OK");
            }
        }
    }
    else if (eqICDebug(sub, "UNPAUSE") && args.length == 1)
    {
        setPauseUntil(0); // lift the barrier
        cast(void) gPauseEvt.emit(); // wake parked fibers to replay their held commands
        repSimple(o, "OK");
    }
    else if (eqICDebug(sub, "NO-EVICT") || eqICDebug(sub, "NO-TOUCH"))
    {
        // both take ON|OFF; no-op semantically but the argument is validated.
        if (args.length == 2 && (eqICDebug(args[1].str, "ON") || eqICDebug(args[1].str, "OFF")))
        {
            immutable on = eqICDebug(args[1].str, "ON");
            if (eqICDebug(sub, "NO-EVICT"))
                c.noEvict = on;
            else
                c.noTouch = on;
            repSimple(o, "OK");
        }
        else
            repError(o, "ERR syntax error");
    }
    else if (eqICDebug(sub, "SETINFO"))
        clientSetInfo(c, args[1 .. $], o);
    else if (eqICDebug(sub, "CAPA"))
    {
        // CLIENT CAPA <cap> [cap ...] — advertise client capabilities. Only
        // `redirect` is modelled (surfaces as capa=r); unknown caps are ignored.
        foreach (ref a; args[1 .. $])
            if (eqICDebug(a.str, "REDIRECT"))
                c.capaRedirect = true;
        repSimple(o, "OK");
    }
    else if (eqICDebug(sub, "REPLY") && args.length == 2)
    {
        // CLIENT REPLY ON|OFF|SKIP — control reply delivery for this connection.
        // The REPLY command itself is exempt from suppression (see handleCommand).
        c.replyCmdExempt = true;
        if (eqICDebug(args[1].str, "ON"))
        {
            c.replyOff = false;
            c.replySkipNext = false;
            repSimple(o, "OK");
        }
        else if (eqICDebug(args[1].str, "OFF"))
            c.replyOff = true; // silent from here until ON
        else if (eqICDebug(args[1].str, "SKIP"))
        {
            if (!c.replyOff)
                c.replySkipNext = true; // silence the next command's reply
        }
        else
            repError(o, "ERR syntax error");
    }
    else if (eqICDebug(sub, "TRACKING") && args.length >= 2)
        clientTracking(c, args[1 .. $], o);
    else if (eqICDebug(sub, "CACHING"))
    {
        if (args.length != 2)
            repError(o, "ERR wrong number of arguments for 'client|caching' command");
        else
            clientCaching(c, args[1].str, o);
    }
    else if (eqICDebug(sub, "GETREDIR") && args.length == 1)
        repInt(o, c.tracking ? cast(long) c.trackRedir : -1);
    else if (eqICDebug(sub, "TRACKINGINFO") && args.length == 1)
        clientTrackingInfo(c, o);
    else if (eqICDebug(sub, "HELP"))
        repHelp!"CLIENT"(o);
    else
        repUnknownSubcommand(o, "CLIENT", sub);
    return true;
}

// CLIENT TRACKING <ON|OFF> [REDIRECT id] [PREFIX p ...] [BCAST] [OPTIN] [OPTOUT]
// [NOLOOP] — enable/disable client-side caching invalidation for this connection.
private bool trackOverlap(ref Conn c, scope const(char)[][] prefixes, ref ByteBuffer o) nothrow
{
    static bool overlap(scope const(char)[] a, scope const(char)[] b) @nogc nothrow
    {
        immutable n = a.length < b.length ? a.length : b.length;
        return a[0 .. n] == b[0 .. n];
    }

    bool refuse(scope const(char)[] p, scope const(char)[] with_, scope const(char)[] which) nothrow
    {
        static ByteBuffer e;
        e.clear();
        e.append("ERR Prefix '");
        e.append(p);
        e.append("' overlaps with ");
        e.append(which);
        e.append(" prefix '");
        e.append(with_);
        e.append("'. Prefixes for a single client must not overlap.");
        repError(o, cast(const(char)[]) e.data);
        return true;
    }

    foreach (i, p; prefixes)
    {
        const(char)[] hit;
        foreach (old, ref _; c.trackPrefixes)
            if (hit is null && overlap(p, old))
                hit = old.length ? old : "";
        if (hit !is null)
            return refuse(p, hit, "an existing");
        foreach (q; prefixes[i + 1 .. $])
            if (overlap(p, q))
                return refuse(p, q, "another provided");
    }
    return false;
}

private void clientTracking(ref Conn c, const(RVal)[] opts, ref ByteBuffer o) nothrow
{
    bool on;
    if (eqICDebug(opts[0].str, "ON"))
        on = true;
    else if (eqICDebug(opts[0].str, "OFF"))
        on = false;
    else
    {
        repError(o, "ERR syntax error");
        return;
    }
    bool bcast, optin, optout, noloop, haveRedir;
    long redir = 0;
    Vector!(const(char)[]) prefixes; // applied on success only
    size_t i = 1;
    while (i < opts.length)
    {
        auto a = opts[i].str;
        if (eqICDebug(a, "REDIRECT") && i + 1 < opts.length)
        {
            if (!parseLong(opts[i + 1].str, redir) || redir < 0)
            {
                repError(o, "ERR Invalid client ID");
                return;
            }
            haveRedir = true;
            i += 2;
        }
        else if (eqICDebug(a, "PREFIX") && i + 1 < opts.length)
        {
            prefixes.put(opts[i + 1].str);
            i += 2;
        }
        else if (eqICDebug(a, "BCAST"))
        {
            bcast = true;
            i++;
        }
        else if (eqICDebug(a, "OPTIN"))
        {
            optin = true;
            i++;
        }
        else if (eqICDebug(a, "OPTOUT"))
        {
            optout = true;
            i++;
        }
        else if (eqICDebug(a, "NOLOOP"))
        {
            noloop = true;
            i++;
        }
        else
        {
            repError(o, "ERR syntax error");
            return;
        }
    }
    if (optin && optout)
    {
        repError(o, "ERR You can't specify both OPTIN mode and OPTOUT mode");
        return;
    }
    if (prefixes.length && !bcast)
    {
        repError(o, "ERR PREFIX option requires BCAST mode to be enabled");
        return;
    }
    if (bcast && (optin || optout))
    {
        repError(o, "ERR OPTIN and OPTOUT are not compatible with BCAST");
        return;
    }
    if (!on)
    {
        trackDisable(c);
        repSimple(o, "OK");
        return;
    }
    uint redirShard;
    if (haveRedir && redir != 0)
    {
        redirShard = trackHere();
        if (connById(cast(ulong) redir).isNull)
        {
            immutable at = trackAsk(TrackMsg.find, cast(ulong) redir);
            if (at < 0)
            {
                repError(o, "ERR The client ID you want redirect to does not exist");
                return;
            }
            redirShard = cast(uint) at;
        }
    }
    if (c.tracking && c.trackBcast != bcast)
    {
        repError(o, "ERR You can't switch BCAST mode on/off before disabling tracking for this client, "
                ~ "and then re-enabling it with a different mode.");
        return;
    }
    // prefixes add up over several CLIENT TRACKING, and must not overlap
    if (trackOverlap(c, prefixes[], o))
        return;
    // Can't flip OPTIN<->OPTOUT without disabling tracking first (Valkey guard).
    // Enabling on RESP2 without a redirect is allowed but inert: nothing is
    // delivered until the client switches to RESP3 (which engages async output).
    if (c.tracking && ((c.trackOptin && optout) || (c.trackOptout && optin)))
    {
        repError(o, "ERR You can't switch OPTIN/OPTOUT mode before disabling "
                ~ "tracking for this client, and then re-enabling it with a different mode.");
        return;
    }
    import core.atomic : atomicOp;

    immutable wasTracking = c.tracking;
    if (!wasTracking)
        atomicOp!"+="(gTrackers, 1);
    if (bcast != (wasTracking && c.trackBcast))
        atomicOp!"+="(gBcasters, bcast ? 1 : -1);
    c.tracking = true;
    c.trackRedirShard = redirShard;
    c.trackBcast = bcast;
    c.trackOptin = optin;
    c.trackOptout = optout;
    c.trackNoloop = noloop;
    c.trackRedir = haveRedir ? cast(ulong) redir : 0;
    c.trackRedirBroken = false;
    foreach (p; prefixes[])
        tPrefixesTotal += c.trackPrefixes.set(p, Unit());
    if (bcast && prefixes.length == 0)
        tPrefixesTotal += c.trackPrefixes.set("", Unit());
    trackStart();
    if (bcast)
    {
        gBcastConns.set(connIdKey(c.id), Unit());
        tBcastAny = true;
    }
    else
        gBcastConns.remove(connIdKey(c.id));
    if (bcast || gThreadsPolicy)
        cast(void) trackAsk(TrackMsg.listen, 0); // before the OK: from here on it is told
    // RESP3 self-tracking pushes arrive from other fibers, so its output must be
    // the async (oq) path; a redirect target already engaged it by subscribing.
    if (c.trackRedir == 0 && c.resp3)
        enterSubMode(c);
    repSimple(o, "OK");
}

// CLIENT CACHING <YES|NO> — arm the one-shot per-command caching toggle for the
// next read (only meaningful in OPTIN/OPTOUT mode).
private void clientCaching(ref Conn c, scope const(char)[] yn, ref ByteBuffer o) nothrow
{
    if (!c.tracking || !(c.trackOptin || c.trackOptout))
    {
        repError(o, "ERR CLIENT CACHING can be called only when the client is in "
                ~ "tracking mode with OPTIN or OPTOUT mode enabled");
        return;
    }
    if (eqICDebug(yn, "YES"))
    {
        if (c.trackOptout)
        {
            repError(o, "ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.");
            return;
        }
        c.trackCachingYes = true;
    }
    else if (eqICDebug(yn, "NO"))
    {
        if (c.trackOptin)
        {
            repError(o, "ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.");
            return;
        }
        c.trackCachingYes = true; // one-shot exception armed (mode decides its sense)
    }
    else
    {
        repError(o, "ERR syntax error");
        return;
    }
    repSimple(o, "OK");
}

// CLIENT TRACKINGINFO — a map of this connection's tracking state.
private void clientTrackingInfo(ref Conn c, ref ByteBuffer o) nothrow @trusted
{
    repMapHeader(o, 3);
    // 1) flags — collect the active flag names into a small stack list
    repBulk(o, "flags");
    size_t nf = 0;
    const(char)[][8] flags;
    if (!c.tracking)
        flags[nf++] = "off";
    else
    {
        flags[nf++] = "on";
        if (c.trackBcast)
            flags[nf++] = "bcast";
        if (c.trackOptin)
            flags[nf++] = "optin";
        if (c.trackOptout)
            flags[nf++] = "optout";
        if (c.trackCachingYes && c.trackOptin)
            flags[nf++] = "caching-yes";
        if (c.trackCachingYes && c.trackOptout)
            flags[nf++] = "caching-no";
        if (c.trackNoloop)
            flags[nf++] = "noloop";
        if (c.trackRedirBroken)
            flags[nf++] = "broken_redirect";
    }
    repArrayHeader(o, nf);
    foreach (k; 0 .. nf)
        repBulk(o, flags[k]);
    // 2) redirect
    repBulk(o, "redirect");
    repInt(o, c.tracking ? cast(long) c.trackRedir : -1);
    // 3) prefixes
    repBulk(o, "prefixes");
    repArrayHeader(o, c.trackPrefixes.length);
    foreach (p, ref _; c.trackPrefixes)
        repBulk(o, p);
}

// CLIENT KILL — the operational lever to sever a rogue user/connection so it
// can't take the server down with it (see [[acl-script-enforcement]]). Two forms:
//   CLIENT KILL <addr:port>                      (legacy: +OK / -No such client)
//   CLIENT KILL <FILTER value>...                (new: reply = count killed)
// Filters: ID <id>, USER <name>, ADDR/LADDR <ip:port>, TYPE <t>, SKIPME yes|no
// (default yes). ADDR/LADDR match the peer/local address captured at connect;
// TYPE/MAXAGE are accepted but unmodelled (match nothing). Returns false only when
// the CALLER killed itself (SKIPME no) so the read loop closes it AFTER the reply.
// Client type as CLIENT LIST/KILL's TYPE/NOT-TYPE filter sees it. dreads has no
// replication clients (raft replaces it), so only NORMAL and PUBSUB ever occur;
// MASTER/REPLICA are recognized names that simply match no live connection.
private enum : int
{
    CT_NORMAL = 0,
    CT_REPLICA = 1,
    CT_MASTER = 2,
    CT_PUBSUB = 3,
}

private int connType(ref Conn p) @nogc nothrow
{
    return (p.sub.subCount > 0 || p.shardSub.subCount > 0) ? CT_PUBSUB : CT_NORMAL;
}

private int parseClientType(scope const(char)[] v) @nogc nothrow
{
    if (eqICDebug(v, "NORMAL"))
        return CT_NORMAL;
    if (eqICDebug(v, "MASTER"))
        return CT_MASTER;
    if (eqICDebug(v, "REPLICA") || eqICDebug(v, "SLAVE"))
        return CT_REPLICA;
    if (eqICDebug(v, "PUBSUB"))
        return CT_PUBSUB;
    return -1;
}

// Recognized CLIENT LIST `flags=` letters (used to validate a FLAGS filter).
private enum string VALID_CLIENT_FLAGS = "AbcdeiMNOPrRSTtuUx";

private bool flagKnown(char ch) @nogc nothrow
{
    foreach (v; VALID_CLIENT_FLAGS)
        if (v == ch)
            return true;
    return false;
}

// The IP portion of an "ip:port" string (everything before the last colon).
// For a bracketed IPv6 "[::1]:port" the brackets are stripped too.
private const(char)[] ipOf(scope const(char)[] addr) @nogc nothrow
{
    size_t colon = addr.length;
    foreach (i, ch; addr)
        if (ch == ':')
            colon = i;
    auto ip = colon < addr.length ? addr[0 .. colon] : addr;
    if (ip.length >= 2 && ip[0] == '[' && ip[$ - 1] == ']')
        ip = ip[1 .. $ - 1];
    return ip;
}

/// An error that repeats what the client sent, a piece of it if it is long.
private void repMsgErr(ref ByteBuffer o, scope const(char)[] prefix,
        scope const(char)[] name, scope const(char)[] quote = "") nothrow
{
    ByteBuffer e;
    e.append(prefix);
    e.append(quote);
    e.append(name.length > 128 ? name[0 .. 128] : name);
    e.append(quote);
    repError(o, cast(const(char)[]) e.data);
}

private void repQuotedErr(ref ByteBuffer o, scope const(char)[] prefix,
        scope const(char)[] name) nothrow
{
    repMsgErr(o, prefix, name, "'");
}

// Regression coverage for the pure CLIENT LIST/KILL filter helpers (see the
// Valkey introspection suite: ADDR/IP/TYPE/FLAGS filters and the flag validation).
unittest
{
    // ipOf: strip the trailing :port; unwrap [..] for IPv6.
    assert(ipOf("127.0.0.1:12345") == "127.0.0.1");
    assert(ipOf("[::1]:6379") == "::1");
    assert(ipOf("noport") == "noport");

    // parseClientType is case-insensitive; unknown => -1.
    assert(parseClientType("normal") == CT_NORMAL);
    assert(parseClientType("PubSub") == CT_PUBSUB);
    assert(parseClientType("replica") == CT_REPLICA);
    assert(parseClientType("slave") == CT_REPLICA);
    assert(parseClientType("bogus") == -1);

    // flagKnown accepts documented letters, rejects the rest (FLAGS validation).
    assert(flagKnown('N') && flagKnown('r') && flagKnown('O'));
    assert(!flagKnown('Q') && !flagKnown('Z'));

    // flagsSubset: every requested letter must be present in the client's set.
    assert(flagsSubset("N", "N"));
    assert(!flagsSubset("N", "r"));
    assert(flagsSubset("", "N")); // empty request matches anything
    assert(flagsSubset("Ir", "Ir") && !flagsSubset("Ir", "I"));
}

// CLIENT LIST [ID id...] [TYPE t] [NOT-TYPE t] [ADDR a] [LADDR a] [USER u]
// [NOT-USER u] [SKIPME y/n] [MAXAGE s] [NAME n] [FLAGS f] — one info line per
// connection matching every filter (repeated NOT-TYPE keeps the last one).
private bool flagsSubset(scope const(char)[] need, scope const(char)[] have) @nogc nothrow
{
    foreach (ch; need)
    {
        bool has = false;
        foreach (h; have)
            if (h == ch)
            {
                has = true;
                break;
            }
        if (!has)
            return false;
    }
    return true;
}

// Compose a client's `flags=` string into `buf`. Plain clients are "N"; special
// states add a letter, in the order of Redis. Empty => "N".
private const(char)[] connFlags(ref Conn p, return scope char[] buf) @nogc nothrow
{
    size_t n = 0;
    void on(bool state, char letter)
    {
        if (state)
            buf[n++] = letter;
    }

    on(gMonitors.length && gMonitors.get(connIdKey(p.id)) !is null, 'O');
    on(p.sub.channels.length + p.sub.patterns.length + p.shardSub.channels.length > 0, 'P');
    on(p.inMulti, 'x');
    on(p.blocked, 'b');
    on(p.tracking, 't');
    on(p.tracking && p.trackRedirBroken, 'R');
    on(p.tracking && p.trackBcast, 'B');
    on(p.noEvict, 'e');
    on(p.noTouch, 'T');
    if (p.importSource)
        buf[n++] = 'I';
    if (p.readonlyFlag)
        buf[n++] = 'r';
    if (n == 0)
        buf[n++] = 'N';
    return buf[0 .. n];
}

// Every CLIENT LIST / CLIENT KILL filter, positive and its NOT- negation.
private struct ClientFilter
{
    bool kill; // of CLIENT KILL: the ids are above 0
    Vector!ulong ids, notIds;
    int type = -1, notType = -1;
    long db = -1, notDb = -1, maxage = -1, minIdle = -1;
    const(char)[] addr, laddr, ip, notIp, user, notUser, name, notName,
        flags, notFlags, capa, notCapa, libName, notLibName, libVer, notLibVer;
    bool hasAddr, hasLaddr, hasIp, hasNotIp, hasUser, hasNotUser, hasName, hasNotName,
        hasFlags, hasNotFlags, hasCapa, hasNotCapa, hasLibName, hasNotLibName,
        hasLibVer, hasNotLibVer, skipme;
}

// Consume one ID list into `dst` (>0 each). rc: 0 ok, 1 syntax (no int), 2 range.
private int parseIdList(ref Vector!ulong dst, const(RVal)[] args, ref size_t i, bool kill) nothrow
{
    bool any = false;
    while (i < args.length)
    {
        long v;
        if (!parseLong(args[i].str, v))
            break;
        if (kill && v <= 0)
            return 2;
        dst.put(cast(ulong) v);
        any = true;
        i++;
    }
    return any ? 0 : i < args.length ? 2 : 1;
}

private bool parseNonNeg(scope const(char)[] v, ref long dst, ref ByteBuffer o) nothrow
{
    if (!parseLong(v, dst))
    {
        repError(o, "ERR value is not an integer or out of range");
        return false;
    }
    if (dst < 0)
    {
        repError(o, "ERR value should be greater than 0");
        return false;
    }
    return true;
}

// Parse CLIENT LIST/KILL filter tokens into `fl`. On a bad argument writes the
// error to `o` and returns false. `fl.skipme` should hold the caller's default
// before the call (KILL: true, LIST: false); a SKIPME token overrides it.
private bool parseClientFilter(ref ClientFilter fl, const(RVal)[] args, ref ByteBuffer o) nothrow
{
    size_t i = 0;
    while (i < args.length)
    {
        auto f = args[i].str;
        // ID / NOT-ID take one or more client ids (stop at the next keyword).
        if (eqICDebug(f, "ID") || eqICDebug(f, "NOT-ID"))
        {
            immutable neg = eqICDebug(f, "NOT-ID");
            i++;
            immutable rc = parseIdList(neg ? fl.notIds : fl.ids, args, i, fl.kill);
            if (rc == 1)
            {
                repError(o, "ERR syntax error");
                return false;
            }
            if (rc == 2)
            {
                repError(o, fl.kill ? "ERR client-id should be greater than 0" : "ERR Invalid client ID");
                return false;
            }
            continue;
        }
        if (i + 1 >= args.length)
        {
            repError(o, "ERR syntax error");
            return false;
        }
        auto v = args[i + 1].str;
        if (eqICDebug(f, "TYPE"))
        {
            fl.type = parseClientType(v);
            if (fl.type < 0)
            {
                repQuotedErr(o, "ERR Unknown client type ", v);
                return false;
            }
        }
        else if (eqICDebug(f, "NOT-TYPE"))
        {
            fl.notType = parseClientType(v);
            if (fl.notType < 0)
            {
                repQuotedErr(o, "ERR Unknown client type ", v);
                return false;
            }
        }
        else if (eqICDebug(f, "USER"))
        {
            if (aclUser(v) is null)
            {
                repQuotedErr(o, "ERR No such user ", v);
                return false;
            }
            fl.user = v;
            fl.hasUser = true;
        }
        else if (eqICDebug(f, "NOT-USER"))
        {
            if (aclUser(v) is null)
            {
                repQuotedErr(o, "ERR No such user ", v);
                return false;
            }
            fl.notUser = v;
            fl.hasNotUser = true;
        }
        else if (eqICDebug(f, "FLAGS") || eqICDebug(f, "NOT-FLAGS"))
        {
            foreach (ch; v)
                if (!flagKnown(ch))
                {
                    repMsgErr(o, "ERR Unknown flags found in the provided filter: ", v);
                    return false;
                }
            if (eqICDebug(f, "NOT-FLAGS"))
            {
                fl.notFlags = v;
                fl.hasNotFlags = true;
            }
            else
            {
                fl.flags = v;
                fl.hasFlags = true;
            }
        }
        else if (eqICDebug(f, "ADDR"))
        {
            fl.addr = v;
            fl.hasAddr = true;
        }
        else if (eqICDebug(f, "LADDR"))
        {
            fl.laddr = v;
            fl.hasLaddr = true;
        }
        else if (eqICDebug(f, "IP"))
        {
            fl.ip = v;
            fl.hasIp = true;
        }
        else if (eqICDebug(f, "NOT-IP"))
        {
            fl.notIp = v;
            fl.hasNotIp = true;
        }
        else if (eqICDebug(f, "NAME"))
        {
            fl.name = v;
            fl.hasName = true;
        }
        else if (eqICDebug(f, "NOT-NAME"))
        {
            fl.notName = v;
            fl.hasNotName = true;
        }
        else if (eqICDebug(f, "CAPA"))
        {
            fl.capa = v;
            fl.hasCapa = true;
        }
        else if (eqICDebug(f, "NOT-CAPA"))
        {
            fl.notCapa = v;
            fl.hasNotCapa = true;
        }
        else if (eqICDebug(f, "LIB-NAME"))
        {
            fl.libName = v;
            fl.hasLibName = true;
        }
        else if (eqICDebug(f, "NOT-LIB-NAME"))
        {
            fl.notLibName = v;
            fl.hasNotLibName = true;
        }
        else if (eqICDebug(f, "LIB-VER"))
        {
            fl.libVer = v;
            fl.hasLibVer = true;
        }
        else if (eqICDebug(f, "NOT-LIB-VER"))
        {
            fl.notLibVer = v;
            fl.hasNotLibVer = true;
        }
        else if (eqICDebug(f, "DB"))
        {
            if (!parseNonNeg(v, fl.db, o))
                return false;
        }
        else if (eqICDebug(f, "NOT-DB"))
        {
            if (!parseNonNeg(v, fl.notDb, o))
                return false;
        }
        else if (eqICDebug(f, "MAXAGE"))
        {
            if (!parseLong(v, fl.maxage) || fl.maxage <= 0)
            {
                repError(o, fl.maxage <= 0 && parseLong(v, fl.maxage) ? "ERR maxage should be greater than 0"
                        : "ERR maxage is not an integer or out of range");
                return false;
            }
        }
        else if (eqICDebug(f, "IDLE"))
        {
            if (!parseNonNeg(v, fl.minIdle, o))
                return false;
        }
        else if (eqICDebug(f, "SKIPME"))
        {
            if (eqICDebug(v, "YES"))
                fl.skipme = true;
            else if (eqICDebug(v, "NO"))
                fl.skipme = false;
            else
            {
                repError(o, "ERR syntax error");
                return false;
            }
        }
        else
        {
            repError(o, "ERR syntax error");
            return false;
        }
        i += 2;
    }
    return true;
}

private bool matchesFilter(ref ClientFilter fl, Conn* p, ulong self, long now) @nogc nothrow
{
    if (fl.ids.length)
    {
        bool inSet = false;
        foreach (fid; fl.ids[])
            if (fid == p.id)
            {
                inSet = true;
                break;
            }
        if (!inSet)
            return false;
    }
    foreach (fid; fl.notIds[])
        if (fid == p.id)
            return false;
    immutable pt = connType(*p);
    if (fl.type >= 0 && pt != fl.type)
        return false;
    if (fl.notType >= 0 && pt == fl.notType)
        return false;
    if (fl.hasAddr && p.addr[] != fl.addr)
        return false;
    if (fl.hasLaddr && p.laddr[] != fl.laddr)
        return false;
    if (fl.hasIp && ipOf(p.addr[]) != fl.ip)
        return false;
    if (fl.hasNotIp && ipOf(p.addr[]) == fl.notIp)
        return false;
    if (fl.hasUser && !(p.user !is null && p.user.name == fl.user))
        return false;
    if (fl.hasNotUser && p.user !is null && p.user.name == fl.notUser)
        return false;
    if (fl.hasName && p.clientName[] != fl.name)
        return false;
    if (fl.hasNotName && p.clientName[] == fl.notName)
        return false;
    if (fl.hasLibName && p.libName[] != fl.libName)
        return false;
    if (fl.hasNotLibName && p.libName[] == fl.notLibName)
        return false;
    if (fl.hasLibVer && p.libVer[] != fl.libVer)
        return false;
    if (fl.hasNotLibVer && p.libVer[] == fl.notLibVer)
        return false;
    if (fl.db >= 0 && p.dbp.db != fl.db)
        return false;
    if (fl.notDb >= 0 && p.dbp.db == fl.notDb)
        return false;
    char[16] fbuf = void;
    auto pf = connFlags(*p, fbuf[]);
    if (fl.hasFlags && !flagsSubset(fl.flags, pf))
        return false;
    if (fl.hasNotFlags && flagsSubset(fl.notFlags, pf))
        return false;
    auto pcapa = p.capaRedirect ? "r" : "";
    if (fl.hasCapa && !flagsSubset(fl.capa, pcapa))
        return false;
    if (fl.hasNotCapa && flagsSubset(fl.notCapa, pcapa))
        return false;
    if (fl.maxage >= 0)
    {
        immutable age = p.connMs ? (now - p.connMs) / 1000 : 0;
        if (age < fl.maxage)
            return false;
    }
    if (fl.minIdle >= 0)
    {
        immutable idle = p.lastActiveMs ? (now - p.lastActiveMs) / 1000 : 0;
        if (idle < fl.minIdle)
            return false;
    }
    if (fl.skipme && p.id == self)
        return false;
    return true;
}

private bool clientList(ref Conn c, const(RVal)[] args, ref ByteBuffer o) nothrow
{
    ClientFilter fl; // LIST default: skipme = false (the caller is listed)
    if (!parseClientFilter(fl, args, o))
        return true;
    static ByteBuffer lb; // TLS
    lb.clear();
    immutable now = nowMs();
    Vector!ulong ids;
    snapshotConnIds(ids);
    {
        import std.algorithm.sorting : sort;

        sort(ids[]); // the oldest first
    }
    foreach (id; ids[])
    {
        auto s = connById(id);
        if (s.isNull)
            continue;
        auto p = &s.get();
        if (matchesFilter(fl, p, c.id, now))
            appendConnInfo(p, lb);
    }
    repVerbatim(o, "txt", cast(const(char)[]) lb.data);
    return true;
}

private bool clientKill(ref Conn c, const(RVal)[] args, ref ByteBuffer o) nothrow
{
    if (args.length == 0)
    {
        repError(o, "ERR wrong number of arguments for 'client|kill' command");
        return true;
    }
    // legacy single-argument form: CLIENT KILL addr:port -> +OK / -No such client
    if (args.length == 1)
    {
        auto want = args[0].str;
        Vector!ulong ids;
        snapshotConnIds(ids);
        foreach (id; ids[])
        {
            auto s = connById(id);
            if (s.isNull)
                continue;
            auto p = &s.get();
            if (p.addr[] == want && p !is &c)
            {
                killConn(p);
                repSimple(o, "OK");
                return true;
            }
        }
        repError(o, "ERR No such client");
        return true;
    }
    ClientFilter fl;
    fl.skipme = true; // KILL default: spare the caller unless SKIPME no
    fl.kill = true;
    if (!parseClientFilter(fl, args, o))
        return true;
    long killed = 0;
    bool killSelf = false;
    immutable now = nowMs();
    Vector!ulong ids;
    snapshotConnIds(ids);
    foreach (id; ids[])
    {
        auto s = connById(id);
        if (s.isNull)
            continue;
        auto p = &s.get();
        if (!matchesFilter(fl, p, c.id, now))
            continue;
        killed++;
        if (p is &c)
            killSelf = true; // defer: reply must flush before we close
        else
            killConn(p);
    }
    repInt(o, killed);
    if (killSelf)
    {
        c.user = null;
        c.authed = false;
        return false; // close self after the count reply flushes
    }
    return true;
}

/// CLIENT PAUSE for the clients of this shard (or thread).
private void pauseHere(ulong ms, bool all, ulong issuer) nothrow
{
    immutable now = nowMs();
    immutable newEnd = now + ms;
    if (gReplaying)
    {
        // A drain is in progress on some connection's fiber (we got here
        // via its IO yield). Defer: stacking against whatever is already
        // pending, applied when the drain finishes (see replayPaused).
        gPausePendingAll = all || (gPausePending && gPausePendingAll);
        if (!gPausePending || newEnd > gPausePendingEnd)
            gPausePendingEnd = newEnd;
        gPausePendingIssuer = issuer;
        gPausePending = true;
    }
    else
    {
        // Stacking (Valkey pauseClientsByClient): keep the HIGHER end-time
        // and the MOST RESTRICTIVE action. A new WRITE pause can't
        // downgrade an ALL pause still in force, and a shorter timeout
        // can't cut a longer one — the two overlap as the strictest.
        immutable active = gPauseUntilMs > now;
        gPauseAll = all || (active && gPauseAll); // ALL wins while it lasts
        if (!active || newEnd > gPauseUntilMs)
            setPauseUntil(newEnd); // never shorten a running window
        gPauseIssuer = issuer; // the pauser's own connection is exempt
        cast(void) gPauseEvt.emit(); // re-arm any fiber parked on a prior window
    }
}

/// CLIENT LIST, KILL, PAUSE and UNPAUSE with shards: each sees to its own connections, and the one that asks is
/// dealt with here. False: neither, or in error, which clientCmd says.
private bool clientEverywhere(ref Conn c, const(RVal)[] args, ref ByteBuffer o, out bool closing) nothrow
{
    import dreads.aclcat : cmdIx;
    import dreads.mem : Arena;
    import dreads.resp : parseValue, ParseStatus;
    import dreads.stream : nowMs;

    immutable list = eqICDebug(args[0].str, "LIST");
    long ms;
    immutable lifts = args.length == 1 && eqICDebug(args[0].str, "UNPAUSE");
    immutable pause = lifts || (args.length == 2 || args.length == 3) && eqICDebug(args[0].str, "PAUSE")
        && parseLong(args[1].str, ms) && ms >= 0
        && (args.length == 2 || eqICDebug(args[2].str, "WRITE") || eqICDebug(args[2].str, "ALL"));
    if (!list && !pause && (!eqICDebug(args[0].str, "KILL") || args.length == 1))
        return false;
    immutable byAddr = !list && !pause && args.length == 2;
    ByteBuffer raw, got;
    scope (exit)
    {
        raw.release();
        got.release();
    }
    ClientFilter fl;
    fl.kill = !list;
    fl.skipme = !list;
    if (!byAddr && !pause)
    {
        if (!parseClientFilter(fl, args[1 .. $], got))
            return false;
        closing = !list && matchesFilter(fl, &c, c.id, nowMs());
    }
    char[24] id = void;
    repArrayHeader(raw, 3 + args.length);
    repBulk(raw, "CLIENT");
    repBulk(raw, "PART");
    repBulk(raw, id[0 .. snprintfLong(id[], cast(long) c.id)]);
    foreach (ref a; args)
        repBulk(raw, a.str);
    Arena ar;
    RVal part; // (a hop's arguments must point into its raw bytes)
    size_t pos = 0;
    if (parseValue(raw.data, pos, ar, part) != ParseStatus.ok)
        return closing = false;
    if (c.shardPendCount > 0)
        flushShardPending(c, o); // what was asked before is answered before
    if (pause)
    {
        broadcastCommand(c, cmdIx!"client", cast(uint) c.dbp.db, part, raw.data, BroadcastKind.gateOk, o);
        return true;
    }
    broadcastCommand(c, cmdIx!"client", cast(uint) c.dbp.db, part, raw.data,
            list ? BroadcastKind.clientLines : BroadcastKind.sumInt, got);
    if (list)
        repVerbatim(o, "txt", cast(const(char)[]) got.data);
    else if (!byAddr)
        repInt(o, parseRespInt(got.data) + closing);
    else if (parseRespInt(got.data) > 0)
        repSimple(o, "OK");
    else
        repError(o, "ERR No such client");
    if (closing)
    {
        c.user = null;
        c.authed = false;
    }
    return true;
}

/// This shard's share of it: PART, who asks, then the command. False: something else.
private bool clientPart(const(RVal)[] args, ref ByteBuffer reply) nothrow
{
    import dreads.stream : nowMs;

    if (args.length < 3 || !eqICDebug(args[0].str, "PART"))
        return false;
    long asker;
    cast(void) parseLong(args[1].str, asker);
    immutable list = eqICDebug(args[2].str, "LIST");
    if (eqICDebug(args[2].str, "UNPAUSE") || eqICDebug(args[2].str, "PAUSE"))
    {
        long ms;
        if (args.length > 3 && parseLong(args[3].str, ms))
            pauseHere(cast(ulong) ms, args.length == 4 || eqICDebug(args[4].str, "ALL"), cast(ulong) asker);
        else
        {
            setPauseUntil(0);
            cast(void) gPauseEvt.emit();
        }
        repSimple(reply, "OK");
        return true;
    }
    args = args[3 .. $];
    immutable byAddr = !list && args.length == 1;
    ClientFilter fl;
    fl.skipme = !list;
    if (!byAddr)
        cast(void) parseClientFilter(fl, args, reply); // (it was right where it came from)
    long killed;
    immutable now = nowMs();
    Vector!ulong ids;
    snapshotConnIds(ids);
    foreach (id; ids[])
    {
        auto s = connById(id);
        if (s.isNull)
            continue;
        auto p = &s.get();
        if (byAddr ? p.addr[] != args[0].str : !matchesFilter(fl, p, cast(ulong) asker, now))
            continue;
        if (list)
            appendConnInfo(p, reply);
        else if (p.id != cast(ulong) asker) // (that one closes itself, after its answer)
        {
            killConn(p);
            killed++;
        }
    }
    if (!list)
        repInt(reply, killed);
    return true;
}

/// The oldest connection first, whatever shard it is on.
private void mergeClientLines(ShardPending*[] pend, ref ByteBuffer o) nothrow
{
    import std.algorithm.sorting : sort;

    static struct Line
    {
        long id;
        const(char)[] text;
    }

    Vector!Line lines;
    foreach (p; pend)
    {
        auto d = cast(const(char)[]) p.data;
        size_t at = 0;
        foreach (i, ch; d)
            if (ch == '\n')
            {
                Line l;
                l.text = d[at .. i + 1];
                size_t e = 3; // id=N
                while (e < l.text.length && l.text[e] >= '0' && l.text[e] <= '9')
                    e++;
                if (e > 3)
                    cast(void) parseLong(l.text[3 .. e], l.id);
                lines.put(l);
                at = i + 1;
            }
    }
    sort!((a, b) => a.id < b.id)(lines[]);
    foreach (ref l; lines[])
        o.append(l.text);
}

private bool eqICDebug(scope const(char)[] s, scope const(char)[] upper) @nogc nothrow
{
    if (s.length != upper.length)
        return false;
    foreach (i, c; s)
    {
        auto u = c >= 'a' && c <= 'z' ? cast(char)(c - 32) : c;
        if (u != upper[i])
            return false;
    }
    return true;
}

/// *3 [verb][channel-or-nil][:active-subscription-count]
private void subReply(ref ByteBuffer o, scope const(char)[] verb,
        scope const(char)[] channel, size_t count) @nogc nothrow
{
    repPushHeader(o, 3); // RESP3 delivers (un)subscribe confirmations as pushes
    repBulk(o, verb);
    if (channel is null)
        repNullBulk(o);
    else
        repBulk(o, channel);
    repInt(o, cast(long) count);
}

// package-visible so the dashboard bridge can serve PUBSUB introspection: it is a
// server-layer command (not in the commands.d dispatch executeScriptCommand uses), so
// the bridge intercepts it and calls this directly on the main thread (reads gPubSub).
package void pubsubIntrospect(const(RVal)[] args, ref ByteBuffer o) nothrow
{
    if (args.length == 0)
    {
        repError(o, "ERR wrong number of arguments for 'pubsub' command");
        return;
    }
    auto sub = args[0].str;
    char[16] sbuf = void;
    if (sub.length > sbuf.length)
    {
        repUnknownSubcommand(o, "PUBSUB", sub);
        return;
    }
    foreach (i, ch; sub)
        sbuf[i] = ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch;

    switch (cast(string) sbuf[0 .. sub.length])
    {
    case "CHANNELS":
        {
            if (args.length > 2)
                return repUnknownSubcommand(o, "PUBSUB", sub);
            auto pat = args.length > 1 ? args[1].str : null;
            size_t n = 0;
            gPubSub.eachChannel(pat, (ch, cnt) { n++; return 0; });
            repArrayHeader(o, n);
            gPubSub.eachChannel(pat, (ch, cnt) { repBulk(o, ch); return 0; });
            break;
        }
    case "NUMSUB":
        {
            repArrayHeader(o, (args.length - 1) * 2);
            foreach (ref a; args[1 .. $])
            {
                repBulk(o, a.str);
                repInt(o, cast(long) gPubSub.channelSubCount(a.str));
            }
            break;
        }
    case "NUMPAT":
        {
            repInt(o, cast(long) gPubSub.patternCount);
            break;
        }
    case "SHARDCHANNELS":
        {
            if (args.length > 2)
                return repUnknownSubcommand(o, "PUBSUB", sub);
            auto pat = args.length > 1 ? args[1].str : null;
            size_t n = 0;
            gShardPubSub.eachChannel(pat, (ch, cnt) { n++; return 0; });
            repArrayHeader(o, n);
            gShardPubSub.eachChannel(pat, (ch, cnt) { repBulk(o, ch); return 0; });
            break;
        }
    case "SHARDNUMSUB":
        {
            repArrayHeader(o, (args.length - 1) * 2);
            foreach (ref a; args[1 .. $])
            {
                repBulk(o, a.str);
                repInt(o, cast(long) gShardPubSub.channelSubCount(a.str));
            }
            break;
        }
    case "TAP":
        {
            // dreads-native: dashboard message tail. Arm/refresh the tap and drain
            // everything buffered since the last poll as a flat [ch, msg, …] array.
            // Self-expiring — the 1s cron disarms when polling stops.
            import dreads.stream : nowMs;

            pubsubTapArm(nowMs());
            repArrayHeader(o, pubsubTapPending() * 2);
            pubsubTapDrain((ch, msg) { repBulk(o, ch); repBulk(o, msg); });
            break;
        }
    case "HELP":
        {
            repHelp!"PUBSUB"(o);
            break;
        }
    default:
        repUnknownSubcommand(o, "PUBSUB", sub);
    }
}

// Focused ACL handler for the dashboard bridge. ACL is a server-layer command (not in
// the commands.d dispatch the bridge uses), so it was unreachable via /api/exec. This
// goes through the same aclChange the client path uses — minus the client-session self-delete logic (the dashboard is
// admin, has no ACL session). Gated upstream by dashboard-admin. LIST/GETUSER return
// each user as its canonical "ACL SETUSER …" array (dashboard-friendly, editable).
package void aclDashboardCommand(scope const(RVal)[] arr, scope const(ubyte)[] rawCmd, ref ByteBuffer o) nothrow
{
    if (arr.length < 2)
    {
        repError(o, "ERR wrong number of arguments for 'acl' command");
        return;
    }
    char[12] sbuf = void;
    auto sub = arr[1].str;
    const(char)[] su = sub;
    if (sub.length <= sbuf.length)
    {
        foreach (i, ch; sub)
            sbuf[i] = (ch >= 'a' && ch <= 'z') ? cast(char)(ch - 32) : ch;
        su = sbuf[0 .. sub.length];
    }
    switch (su)
    {
    case "WHOAMI":
        repBulk(o, "default");
        return;
    case "CAT":
        repArrayHeader(o, aclCatNames.length);
        foreach (name; aclCatNames)
            repBulk(o, name);
        return;
    case "USERS":
        size_t nu = 0;
        aclEachUser((u) { nu++; return 0; });
        repArrayHeader(o, nu);
        aclEachUser((u) { repBulk(o, u.name); return 0; });
        return;
    case "LIST":
        size_t nl = 0;
        aclEachUser((u) { nl++; return 0; });
        repArrayHeader(o, nl);
        aclEachUser((u) { aclEncodeCanonicalSetuser(u, o); return 0; });
        return;
    case "GETUSER":
        if (arr.length < 3)
        {
            repError(o, "ERR wrong number of arguments for 'acl|getuser' command");
            return;
        }
        AclUser* found;
        aclEachUser((u) { if (u.name == arr[2].str) { found = u; return 1; } return 0; });
        if (found is null)
            repNullArray(o);
        else
            aclEncodeCanonicalSetuser(found, o);
        return;
    case "SETUSER", "DELUSER":
        aclChange(rawCmd, o);
        return;
    default:
        repError(o, "ERR unknown ACL subcommand or wrong number of arguments");
        return;
    }
}
