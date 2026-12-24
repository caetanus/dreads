module dreads.uringdriver;

// dreads' eventcore driver: TCP stream sockets on io_uring, everything else on
// eventcore's epoll driver.
//
// What moves to the ring (per thread, created on first use):
//   * each connected socket keeps ONE multishot recv armed; the kernel drops
//     arrivals into a provided-buffer pool and `read` copies them out — no
//     recv syscall, no epoll registration for the socket. A socket whose
//     input piles up gets one RECV at a time into the reader's buffer
//     instead, until its reads are small again;
//   * `write` copies into a per-socket output buffer and completes at once;
//     the buffers are flushed as SEND SQEs once per loop turn, so N sockets
//     cost one io_uring_enter instead of N send syscalls. A big write is
//     sent at once from the caller's buffer: there the copy costs more;
//   * listeners keep a multishot accept armed; connect is OP_CONNECT.
//
// What stays on epoll: timers, events (shard wake eventfd), signals, DNS,
// files, pipes, processes, watchers, datagram sockets. The epoll loop remains
// the blocking wait: the ring fd (COOP_TASKRUN ring, so completions are posted
// on any kernel transition) is watched through an eventcore pipe handle when
// the thread is about to sleep. Under load the loop never sleeps and pays one
// io_uring_enter (only if there are SQEs or deferred completions) plus the
// usual epoll_wait(0).
//
// Semantics kept from eventcore's posix driver: a write that completed has
// been accepted (it is flushed in order, and a socket closed with output
// pending is closed only after the output drained); reads return what has
// arrived, `IOMode.all` waits for the whole buffer; EOF → disconnected.

version (linux):

import eventcore.core : NativeEventDriver;
import eventcore.driver;

static if (is(NativeEventDriver == EventDriver)):

import core.stdc.errno;
import core.stdc.stdlib : malloc, realloc, free;
import core.stdc.string : memcpy, memmove;
import core.sys.linux.netinet.tcp : TCP_KEEPIDLE, TCP_KEEPINTVL, TCP_KEEPCNT;
import core.sys.posix.fcntl : fcntl, F_GETFL, F_SETFL, O_NONBLOCK;
import core.sys.posix.netinet.in_ : IPPROTO_TCP, IPPROTO_IP;
import core.sys.posix.netinet.tcp : TCP_NODELAY;
import core.sys.posix.sys.socket;
import core.sys.posix.unistd : close, dup;
import core.time : Duration, MonoTime;
import std.socket : Address;
import eventcore.drivers.posix.epoll : EpollEventDriver;
import eventcore.internal.utils : mallocT, freeT, ChoppedVector;
import dreads.uring;

private enum uint SQ_ENTRIES = 256;
private enum uint CQ_ENTRIES = 1024; // small on purpose: the CQ cycles through L2; overflow is kept by the kernel (FEAT_NODROP)
private enum uint POOL_BUFS = 256; // provided buffers per thread (the whole pool cycles through the cache)
private enum uint POOL_BUF_SIZE = 2048;
private enum ushort POOL_GROUP = 0;
private enum size_t RX_BULK = 16 * 1024; // queued input that moves a socket to direct RECV
private enum uint RX_SMALLS = 64; // small direct RECVs in a row that move it back to the pool
private enum size_t SEND_BIG = 16 * 1024; // a write this big goes out at once, uncopied
private enum size_t OUT_CAP = 4 * 1024 * 1024; // buffered output before a write waits
private enum size_t BUF_KEEP = 64 * 1024; // output buffers above this are freed when drained
private enum int SOCK_CLOEXEC_ = 0x80000;
/// Experiment switch (DREADS_URING_DIRECTSEND=1): send() any size inline when idle.
package __gshared bool gDirectSend;
/// Receive strategy (DREADS_URING_RECV=direct): direct RECV always.
package __gshared bool gDirectRecv;
/// Experiment (DREADS_URING_FLUSH=N): submit queued sends every N sockets.
package __gshared uint gFlushEvery;
/// Experiment (DREADS_URING_TRYRECV=1): direct sockets try recv() inline first.
package __gshared bool gTryRecv;
/// Experiment switch (DREADS_URING_DEFER=1): DEFER_TASKRUN ring.
package __gshared bool gDeferTaskrun;
shared static this()
{
    import core.stdc.stdlib : getenv;
    auto v = getenv("DREADS_URING_DIRECTSEND");
    gDirectSend = v !is null && v[0] == '1';
    auto d = getenv("DREADS_URING_DEFER");
    gDeferTaskrun = d !is null && d[0] == '1';
    import core.stdc.stdlib : atoi;
    auto fe = getenv("DREADS_URING_FLUSH");
    gFlushEvery = fe is null ? 0 : cast(uint) atoi(fe);
    auto tr = getenv("DREADS_URING_TRYRECV");
    gTryRecv = tr !is null && tr[0] == '1';
    auto rv = getenv("DREADS_URING_RECV");
    gDirectRecv = rv !is null && rv[0] == 'd';
}
private enum int MSG_NOSIGNAL_ = 0x4000;
private enum int TCP_USER_TIMEOUT_ = 18;
private enum int IP_TRANSPARENT_ = 19;

// CQE user_data: [op:8][gen:24][fd:32]
private enum : ubyte
{
    U_RECV = 1,
    U_SEND,
    U_ACCEPT,
    U_CONNECT,
    U_CANCEL,
    U_EPOLL,
    U_RECVD, // single-shot recv straight into the reader's buffer
    U_POLLIN, // readiness for waitForData on a direct socket
}

private ulong ud(ubyte op, size_t fd, uint gen) @nogc nothrow pure @safe
{
    return (cast(ulong) op << 56) | (cast(ulong)(gen & 0xFF_FFFF) << 32) | cast(uint) fd;
}

private enum Kind : ubyte
{
    none,
    stream,
    listen,
}

private enum : ushort
{
    F_RECV = 1 << 0, // multishot recv armed (its final CQE not seen yet)
    F_BULK = 1 << 1, // multishot recv cancelled; direct RECV once the queue is empty
    F_EOF = 1 << 2,
    F_CLOSING = 1 << 3, // last reference released; closed once idle
    F_SENDING = 1 << 4, // a SEND is in flight
    F_DIRTY = 1 << 5, // queued for the next flush
    F_SHUTWR = 1 << 6, // SHUT_WR waits for the output to drain
    F_ACCEPT = 1 << 7, // multishot accept armed
    F_CONNECT = 1 << 8, // OP_CONNECT in flight
    F_STARVED = 1 << 9, // recv ended with ENOBUFS; re-armed when buffers return
    F_POLL = 1 << 10, // POLL_ADD in flight (direct socket waitForData)
}

private struct RxEnt
{
    ushort bid;
    uint len;
}

private struct Slot
{
    uint gen = 1;
    uint refs;
    Kind kind;
    ushort flags;
    ConnectionState state;
    int err;

    // input: ring of provided-buffer ids, oldest at rxHead
    RxEnt* rx;
    uint rxCap, rxHead, rxCount, rxOff;
    size_t rxBytes;

    // the one pending read / waitForData
    IOCallback readCb;
    ubyte[] readBuf;
    IOMode readMode;
    size_t readDone;
    bool readWait;

    // output: `outp` accumulates, `fly` is in flight
    ubyte* outp;
    size_t outLen, outCap;
    ubyte* fly;
    size_t flyLen, flyCap, flyDone;
    IOCallback writeCb; // a write waiting for room
    const(ubyte)[] writeBuf;
    IOMode writeMode;

    ConnectCallback connectCb;
    AcceptCallback acceptCb;
    sockaddr_storage peer;
    socklen_t peerLen;

    // receive strategy: false = multishot recv into the shared pool (hot,
    // pipelined sockets), true = one RECV at a time into the reader's own
    // buffer (no pool, no extra copy)
    bool direct;
    uint smalls; // direct RECVs under POOL_BUF_SIZE in a row
    ubyte* dPtr; // where the in-flight / last direct RECV lands
    size_t orphan; // bytes that landed at dPtr after their read was cancelled

    DataInitializer userDataDestructor;
    size_t[16] userData;
}

private struct IntVec
{
    int* p;
    size_t len, cap;

    void push(int v) @nogc nothrow @trusted
    {
        if (len == cap)
        {
            cap = cap ? cap * 2 : 64;
            p = cast(int*) realloc(p, cap * int.sizeof);
            assert(p !is null, "dreads uring: out of memory");
        }
        p[len++] = v;
    }

    void release() @nogc nothrow @trusted
    {
        free(p);
        p = null;
        len = cap = 0;
    }
}

private IOStatus readErrStatus(int err) @nogc nothrow pure @safe
{
    switch (err)
    {
    case EPIPE, ECONNRESET, ENETRESET, ENOTCONN, ETIMEDOUT, ESHUTDOWN:
        return IOStatus.disconnected;
    default:
        return IOStatus.error;
    }
}

private ConnectStatus connectStatus(int err) @nogc nothrow pure @safe
{
    switch (err)
    {
    case 0:
        return ConnectStatus.connected;
    case ECONNREFUSED:
        return ConnectStatus.refused;
    case EPERM, EACCES:
        return ConnectStatus.permissionDenied;
    case EADDRINUSE:
        return ConnectStatus.addressInUse;
    case EADDRNOTAVAIL:
        return ConnectStatus.addressNotAvailable;
    case EINTR:
        return ConnectStatus.interrupted;
    case ENETUNREACH:
        return ConnectStatus.networkUnreachable;
    case EHOSTUNREACH:
        return ConnectStatus.hostUnreachable;
    case ETIMEDOUT:
        return ConnectStatus.timeout;
    default:
        return ConnectStatus.unknownError;
    }
}

private void setBlocking(int fd) @nogc nothrow @trusted
{
    immutable fl = fcntl(fd, F_GETFL);
    if (fl >= 0 && (fl & O_NONBLOCK))
        fcntl(fd, F_SETFL, fl & ~O_NONBLOCK);
}

// ---------------------------------------------------------------------------

final class UringSockets : EventDriverSockets
{
@safe:
nothrow:

    private
    {
        EpollEventDriver m_ep;
        EventDriverSockets m_epSock; // datagrams and descriptors not ours
        ChoppedVector!Slot m_slots;
        Ring m_ring;
        BufPool m_pool;
        bool m_up;
        IntVec m_dirty;
        IntVec m_starved;
        size_t m_waiters; // pending callbacks (reads, waiting writes, connects, listeners)
        size_t m_inflight; // SQEs whose final CQE has not been seen
        size_t m_held; // provided buffers sitting in rx queues
        int m_epollFd = -1; // eventcore's epoll instance, polled from the ring
        bool m_epollArmed;
        bool m_epollReady;
    }

    this(EpollEventDriver ep)
    {
        m_ep = ep;
        m_epSock = ep.sockets;
    }

    // --- ring plumbing ----------------------------------------------------

    private void ensureUp() @trusted
    {
        if (m_up)
            return;
        immutable r = m_ring.setup(SQ_ENTRIES, CQ_ENTRIES, gDeferTaskrun
                ? SETUP_SINGLE_ISSUER | SETUP_DEFER_TASKRUN
                : SETUP_SINGLE_ISSUER | SETUP_COOP_TASKRUN | SETUP_TASKRUN_FLAG);
        if (r < 0)
            assert(false, "dreads uring: io_uring_setup failed");
        immutable pr = m_pool.setup(m_ring, POOL_GROUP, POOL_BUFS, POOL_BUF_SIZE);
        if (pr < 0)
            assert(false, "dreads uring: provided-buffer ring registration failed");
        // the ring becomes the thread's only wait: eventcore's epoll instance
        // (timers aside, everything else lives there) is watched by a
        // multishot poll, and drained only when it fires
        m_epollFd = __traits(getMember, m_ep.core.loop, "m_epoll");
        m_up = true;
        armEpoll();
    }

    private Sqe* sqe() @trusted
    {
        auto e = m_ring.getSqe();
        if (e is null)
        {
            m_ring.submitAndWait(0, -1);
            e = m_ring.getSqe();
            assert(e !is null, "dreads uring: SQ full after submit");
        }
        return e;
    }

    private void cancel(ulong target) @trusted
    {
        auto e = sqe();
        e.opcode = OP_ASYNC_CANCEL;
        e.fd = -1;
        e.addr = target;
        e.flags = SQE_CQE_SKIP_SUCCESS;
        e.userData = ud(U_CANCEL, 0, 0);
    }

    /// Flush queued output, re-arm starved receives, submit, and dispatch
    /// every ready completion. Returns how many completions ran.
    /// `wait` > 0 blocks until that many completions or `timeoutNs` (< 0:
    /// none). Enters the kernel only when there is something to submit, a
    /// deferred completion to run, or a wait.
    package uint pump(uint wait = 0, long timeoutNs = -1) @trusted
    {
        if (!m_up)
            return 0;
        flushDirty();
        retryStarved();
        if (!m_epollArmed)
            armEpoll();
        if (wait || gDeferTaskrun || m_ring.pending() || m_ring.taskrunPending())
            m_ring.submitAndWait(wait, timeoutNs);
        return m_ring.reap(&onCqe);
    }

    private void armEpoll() @trusted
    {
        auto e = sqe();
        e.opcode = OP_POLL_ADD;
        e.fd = m_epollFd;
        e.opFlags = 1; // POLLIN
        e.len = POLL_ADD_MULTI;
        e.userData = ud(U_EPOLL, 0, 0);
        m_epollArmed = true;
    }

    package @property bool up() const @nogc
    {
        return m_up;
    }

    /// The epoll instance signalled (or may still hold) ready events.
    package @property bool epollReady() const @nogc
    {
        return m_epollReady;
    }

    package @property void epollReady(bool v) @nogc
    {
        m_epollReady = v;
    }

    package @property size_t waiters() const @nogc
    {
        return m_waiters;
    }

    // --- slots ----------------------------------------------------------------

    private Slot* mine(SocketFD h) @trusted
    {
        immutable size_t n = h;
        if (n >= m_slots.length)
            return null;
        auto s = &m_slots[n];
        if (s.kind == Kind.none || s.gen != h.validationCounter || (s.flags & F_CLOSING))
            return null;
        return s;
    }

    private const(Slot)* mineConst(SocketFD h) const @trusted @nogc
    {
        immutable size_t n = h;
        if (n >= m_slots.length)
            return null;
        auto s = &m_slots[n];
        if (s.kind == Kind.none || s.gen != h.validationCounter || (s.flags & F_CLOSING))
            return null;
        return s;
    }

    /// True if this driver owns the descriptor number at all (open or closing).
    private bool owns(size_t n) const @trusted @nogc
    {
        return n < m_slots.length && m_slots[n].kind != Kind.none;
    }

    private Slot* initSlot(int fd, Kind kind) @trusted
    {
        auto s = &m_slots[fd];
        assert(s.kind == Kind.none, "dreads uring: descriptor slot in use");
        immutable g = s.gen;
        *s = Slot.init;
        s.gen = g;
        s.kind = kind;
        s.refs = 1;
        s.direct = gDirectRecv;
        return s;
    }

    private static StreamSocketFD streamHandle(size_t fd, const(Slot)* s) @nogc
    {
        return StreamSocketFD(fd, s.gen);
    }

    private void finalize(Slot* s, size_t fd) @trusted
    {
        close(cast(int) fd);
        rxDrop(s);
        free(s.rx);
        free(s.outp);
        free(s.fly);
        uint g = (s.gen + 1) & 0xFF_FFFF;
        if (g == 0)
            g = 1;
        *s = Slot.init;
        s.gen = g;
    }

    private void maybeFinalize(Slot* s, size_t fd) @trusted
    {
        if (!(s.flags & F_CLOSING))
            return;
        if (s.flags & (F_RECV | F_ACCEPT | F_CONNECT | F_SENDING | F_POLL))
            return;
        if (s.outLen && !s.err)
            return; // still to be flushed
        finalize(s, fd);
    }

    private void beginClose(Slot* s, size_t fd) @trusted
    {
        s.flags |= F_CLOSING;
        if (s.readCb !is null)
        {
            s.readCb = null;
            m_waiters--;
        }
        s.readBuf = null;
        if (s.writeCb !is null)
        {
            s.writeCb = null;
            m_waiters--;
        }
        s.writeBuf = null;
        if (s.connectCb !is null)
        {
            s.connectCb = null;
            m_waiters--;
        }
        if (s.acceptCb !is null)
        {
            s.acceptCb = null;
            m_waiters--;
        }
        // a direct RECV writes into the reader's buffer, which the user-data
        // destructor may free: make sure the kernel is done with it first
        if (s.direct && (s.flags & F_RECV))
            m_ring.syncCancel(ud(U_RECVD, fd, s.gen));
        if (s.userDataDestructor !is null)
        {
            s.userDataDestructor(s.userData.ptr);
            s.userDataDestructor = null;
        }
        if ((s.flags & F_RECV) && !s.direct)
            cancel(ud(U_RECV, fd, s.gen));
        if (s.flags & F_POLL)
            cancel(ud(U_POLLIN, fd, s.gen));
        if (s.flags & F_ACCEPT)
            cancel(ud(U_ACCEPT, fd, s.gen));
        if (s.flags & F_CONNECT)
            cancel(ud(U_CONNECT, fd, s.gen));
        rxDrop(s);
        maybeFinalize(s, fd);
    }

    // --- receive ----------------------------------------------------------------

    // --- direct receive strategy ----------------------------------------------

    private size_t takeOrphan(Slot* s, ubyte[] dst) @trusted
    {
        if (!s.orphan || !dst.length)
            return 0;
        immutable k = s.orphan < dst.length ? s.orphan : dst.length;
        if (dst.ptr !is s.dPtr)
            memmove(dst.ptr, s.dPtr, k);
        s.dPtr += k;
        s.orphan -= k;
        return k;
    }

    private void submitRecvDirect(Slot* s, size_t fd) @trusted
    {
        s.dPtr = s.readBuf.ptr + s.readDone;
        immutable rest = s.readBuf.length - s.readDone;
        auto e = sqe();
        e.opcode = OP_RECV;
        e.fd = cast(int) fd;
        e.addr = cast(ulong) s.dPtr;
        e.len = rest > int.max ? int.max : cast(uint) rest;
        e.userData = ud(U_RECVD, fd, s.gen);
        s.flags |= F_RECV;
        m_inflight++;
    }

    private void readDirect(Slot* s, size_t fd, StreamSocketFD socket, ubyte[] buffer,
            IOMode mode, IOCallback cb) @trusted
    {
        size_t n = takeOrphan(s, buffer);
        if (n && (mode != IOMode.all || n == buffer.length))
            return cb(socket, IOStatus.ok, n);
        if (s.flags & F_EOF)
            return cb(socket, IOStatus.disconnected, n);
        if (s.err)
            return cb(socket, readErrStatus(s.err), n);
        if (mode == IOMode.immediate)
        {
            if (!(s.flags & F_RECV))
            {
                immutable r = recv(cast(int) fd, buffer.ptr + n, buffer.length - n, 0x40 /* MSG_DONTWAIT */ );
                if (r > 0)
                    n += r;
                else if (r == 0)
                {
                    s.flags |= F_EOF;
                    s.state = s.state == ConnectionState.activeClose
                        ? ConnectionState.closed : ConnectionState.passiveClose;
                    return cb(socket, IOStatus.disconnected, n);
                }
                else if (errno != EAGAIN)
                {
                    s.err = errno;
                    return cb(socket, readErrStatus(s.err), n);
                }
            }
            return cb(socket, n ? IOStatus.ok : IOStatus.wouldBlock, n);
        }
        if (gTryRecv && !(s.flags & F_RECV))
        {
            immutable r = recv(cast(int) fd, buffer.ptr + n, buffer.length - n, 0x40 /* MSG_DONTWAIT */ );
            if (r > 0)
            {
                n += r;
                if (mode != IOMode.all || n == buffer.length)
                    return cb(socket, IOStatus.ok, n);
            }
            else if (r == 0)
            {
                s.flags |= F_EOF;
                s.state = s.state == ConnectionState.activeClose
                    ? ConnectionState.closed : ConnectionState.passiveClose;
                return cb(socket, IOStatus.disconnected, n);
            }
        }
        s.readCb = cb;
        s.readBuf = buffer;
        s.readMode = mode;
        s.readDone = n;
        s.readWait = false;
        m_waiters++;
        if (!(s.flags & F_RECV))
            submitRecvDirect(s, fd);
    }

    private void onRecvDirect(Slot* s, size_t fd, int res) @trusted
    {
        s.flags &= ~F_RECV;
        if (s.flags & F_CLOSING)
            return maybeFinalize(s, fd);
        if (res > 0)
        {
            s.smalls = res < POOL_BUF_SIZE ? s.smalls + 1 : 0;
            if (s.readCb !is null && !s.readWait && s.readBuf.ptr + s.readDone is s.dPtr)
                s.readDone += res;
            else
                s.orphan += res; // its read was cancelled; kept for the next one
        }
        else if (res == 0)
        {
            s.flags |= F_EOF;
            if (s.state == ConnectionState.activeClose)
                s.state = ConnectionState.closed;
            else if (s.state != ConnectionState.closed)
                s.state = ConnectionState.passiveClose;
        }
        else if (res != -ECANCELED)
        {
            s.err = -res;
            if (readErrStatus(s.err) == IOStatus.disconnected)
                s.state = ConnectionState.closed;
        }
        serviceDirect(s, fd);
    }

    private void serviceDirect(Slot* s, size_t fd) @trusted
    {
        if (s.readCb is null)
            return;
        IOStatus st;
        size_t n;
        if (s.readWait)
        {
            if (s.orphan)
                st = IOStatus.ok;
            else if (s.flags & F_EOF)
                st = IOStatus.disconnected;
            else if (s.err)
                st = readErrStatus(s.err);
            else
                return;
        }
        else
        {
            s.readDone += takeOrphan(s, s.readBuf[s.readDone .. $]);
            n = s.readDone;
            if (n && (s.readMode != IOMode.all || n == s.readBuf.length))
                st = IOStatus.ok;
            else if (s.flags & F_EOF)
                st = IOStatus.disconnected;
            else if (s.err)
                st = readErrStatus(s.err);
            else
            {
                if (!(s.flags & F_RECV))
                    submitRecvDirect(s, fd);
                return;
            }
        }
        auto cb = s.readCb;
        s.readCb = null;
        s.readBuf = null;
        m_waiters--;
        cb(streamHandle(fd, s), st, n);
    }

    private void onPollIn(Slot* s, size_t fd, int res) @trusted
    {
        s.flags &= ~F_POLL;
        if (s.flags & F_CLOSING)
            return maybeFinalize(s, fd);
        if (s.readCb is null || !s.readWait)
            return;
        if (res < 0 && res != -ECANCELED)
            s.err = -res;
        auto cb = s.readCb;
        s.readCb = null;
        m_waiters--;
        cb(streamHandle(fd, s), s.err ? readErrStatus(s.err) : IOStatus.ok, 0);
    }

    private void maybeArm(Slot* s, size_t fd) @trusted
    {
        if (s.direct)
            return;
        if (s.kind != Kind.stream || s.err
                || (s.flags & (F_RECV | F_EOF | F_CLOSING | F_STARVED | F_BULK)))
            return;
        if (s.state != ConnectionState.connected && s.state != ConnectionState.activeClose)
            return;
        auto e = sqe();
        e.opcode = OP_RECV;
        e.fd = cast(int) fd;
        e.ioprio = RECV_MULTISHOT;
        e.flags = SQE_BUFFER_SELECT;
        e.bufGroup = POOL_GROUP;
        e.userData = ud(U_RECV, fd, s.gen);
        s.flags |= F_RECV;
        m_inflight++;
    }

    private void rxPush(Slot* s, ushort bid, uint len) @trusted
    {
        if (s.rxCount == s.rxCap)
        {
            immutable ncap = s.rxCap ? s.rxCap * 2 : 8;
            auto n = cast(RxEnt*) malloc(ncap * RxEnt.sizeof);
            assert(n !is null, "dreads uring: out of memory");
            foreach (i; 0 .. s.rxCount)
                n[i] = s.rx[(s.rxHead + i) & (s.rxCap - 1)];
            free(s.rx);
            s.rx = n;
            s.rxCap = ncap;
            s.rxHead = 0;
        }
        s.rx[(s.rxHead + s.rxCount) & (s.rxCap - 1)] = RxEnt(bid, len);
        s.rxCount++;
        s.rxBytes += len;
        m_held++;
    }

    /// Copy queued input into dst, returning buffers to the pool as they empty.
    private size_t rxCopy(Slot* s, size_t fd, ubyte[] dst) @trusted
    {
        size_t n = 0;
        bool gave = false;
        while (n < dst.length && s.rxCount)
        {
            auto ent = &s.rx[s.rxHead];
            immutable avail = ent.len - s.rxOff;
            immutable k = avail < dst.length - n ? avail : dst.length - n;
            memcpy(dst.ptr + n, m_pool.bufPtr(ent.bid) + s.rxOff, k);
            n += k;
            s.rxOff += cast(uint) k;
            if (s.rxOff == ent.len)
            {
                m_pool.put(ent.bid);
                gave = true;
                s.rxHead = (s.rxHead + 1) & (s.rxCap - 1);
                s.rxCount--;
                s.rxOff = 0;
                m_held--;
            }
        }
        s.rxBytes -= n;
        if (gave)
            m_pool.publish();
        return n;
    }

    private void rxDrop(Slot* s) @trusted
    {
        if (!s.rxCount)
            return;
        while (s.rxCount)
        {
            m_pool.put(s.rx[s.rxHead].bid);
            s.rxHead = (s.rxHead + 1) & (s.rxCap - 1);
            s.rxCount--;
            m_held--;
        }
        m_pool.publish();
        s.rxOff = 0;
        s.rxBytes = 0;
    }

    /// Get input coming for the pending read / waitForData: from the pool, or
    /// straight into the reader's buffer once a bulk socket's queue is empty and
    /// its multishot recv has ended (two receivers would reorder the stream).
    private void arm(Slot* s, size_t fd) @trusted
    {
        if (!toDirect(s))
            return maybeArm(s, fd);
        if (s.readWait)
            submitPoll(s, fd);
        else
            submitRecvDirect(s, fd);
    }

    private bool toDirect(Slot* s) @trusted
    {
        if (!(s.flags & F_BULK) || s.rxCount || s.err || (s.flags & (F_RECV | F_EOF | F_CLOSING)))
            return false;
        s.flags &= ~F_BULK;
        s.direct = true;
        s.smalls = 0;
        return true;
    }

    /// The reads are small again: back to the pool, unless something is in flight.
    private bool backToPool(Slot* s) @trusted
    {
        if (s.smalls < RX_SMALLS || s.orphan || gDirectRecv || (s.flags & (F_RECV | F_POLL)))
            return false;
        s.direct = false;
        return true;
    }

    private void submitPoll(Slot* s, size_t fd) @trusted
    {
        auto e = sqe();
        e.opcode = OP_POLL_ADD;
        e.fd = cast(int) fd;
        e.opFlags = 1; // POLLIN, one shot
        e.userData = ud(U_POLLIN, fd, s.gen);
        s.flags |= F_POLL;
        m_inflight++;
    }

    private void serviceRead(Slot* s, size_t fd) @trusted
    {
        if (s.readCb is null)
            return;
        IOStatus st;
        size_t n;
        if (s.readWait)
        {
            if (s.rxCount)
                st = IOStatus.ok;
            else if (s.flags & F_EOF)
                st = IOStatus.disconnected;
            else if (s.err)
                st = readErrStatus(s.err);
            else
                return arm(s, fd);
        }
        else
        {
            s.readDone += rxCopy(s, fd, s.readBuf[s.readDone .. $]);
            n = s.readDone;
            if (n && (s.readMode != IOMode.all || n == s.readBuf.length))
                st = IOStatus.ok;
            else if (!s.rxCount && (s.flags & F_EOF))
                st = IOStatus.disconnected;
            else if (!s.rxCount && s.err)
                st = readErrStatus(s.err);
            else
            {
                arm(s, fd);
                return;
            }
        }
        auto cb = s.readCb;
        s.readCb = null;
        s.readBuf = null;
        m_waiters--;
        cb(streamHandle(fd, s), st, n);
    }

    // --- send -------------------------------------------------------------------

    private void appendOut(Slot* s, size_t fd, const(ubyte)[] data) @trusted
    {
        immutable need = s.outLen + data.length;
        if (need > s.outCap)
        {
            size_t ncap = s.outCap ? s.outCap : 4096;
            while (ncap < need)
                ncap *= 2;
            s.outp = cast(ubyte*) realloc(s.outp, ncap);
            assert(s.outp !is null, "dreads uring: out of memory");
            s.outCap = ncap;
        }
        memcpy(s.outp + s.outLen, data.ptr, data.length);
        s.outLen = need;
        if (!(s.flags & (F_DIRTY | F_SENDING)))
        {
            s.flags |= F_DIRTY;
            m_dirty.push(cast(int) fd);
            if (gFlushEvery && m_dirty.len >= gFlushEvery)
            {
                flushDirty();
                m_ring.submitAndWait(0, -1);
            }
        }
    }

    private void startSend(Slot* s, size_t fd) @trusted
    {
        // swap: the accumulated buffer goes in flight, the drained one refills
        auto p = s.fly;
        immutable c = s.flyCap;
        s.fly = s.outp;
        s.flyCap = s.outCap;
        s.flyLen = s.outLen;
        s.flyDone = 0;
        s.outp = p;
        s.outCap = c;
        s.outLen = 0;
        s.flags |= F_SENDING;
        submitSend(s, fd);
    }

    private void submitSend(Slot* s, size_t fd) @trusted
    {
        auto e = sqe();
        e.opcode = OP_SEND;
        e.fd = cast(int) fd;
        e.addr = cast(ulong)(s.fly + s.flyDone);
        immutable rest = s.flyLen - s.flyDone;
        e.len = rest > int.max ? int.max : cast(uint) rest;
        e.opFlags = MSG_NOSIGNAL_;
        e.userData = ud(U_SEND, fd, s.gen);
        m_inflight++;
    }

    private void flushDirty() @trusted
    {
        if (!m_dirty.len)
            return;
        // handlers below never push to m_dirty (a socket in flight is not
        // re-queued), but iterate by index anyway
        for (size_t i = 0; i < m_dirty.len; i++)
        {
            immutable fd = m_dirty.p[i];
            auto s = &m_slots[fd];
            s.flags &= ~F_DIRTY;
            if (s.kind == Kind.stream && !(s.flags & F_SENDING) && s.outLen && !s.err)
                startSend(s, fd);
        }
        m_dirty.len = 0;
    }

    private void retryStarved() @trusted
    {
        if (!m_starved.len || m_held >= POOL_BUFS / 2)
            return;
        foreach (i; 0 .. m_starved.len)
        {
            immutable fd = m_starved.p[i];
            auto s = &m_slots[fd];
            if (s.kind != Kind.stream || !(s.flags & F_STARVED))
                continue;
            s.flags &= ~F_STARVED;
            maybeArm(s, fd);
        }
        m_starved.len = 0;
    }

    // --- completions ------------------------------------------------------------

    private void onCqe(ref const Cqe c) nothrow @trusted
    {
        immutable op = cast(ubyte)(c.userData >> 56);
        if (op == U_CANCEL)
            return;
        if (op == U_EPOLL)
        {
            m_epollReady = true;
            if (!(c.flags & CQE_F_MORE))
                m_epollArmed = false; // re-armed by the next pump
            return;
        }
        immutable size_t fd = cast(uint) c.userData;
        immutable gen = cast(uint)((c.userData >> 32) & 0xFF_FFFF);
        Slot* s = fd < m_slots.length ? &m_slots[fd] : null;
        immutable live = s !is null && s.kind != Kind.none && s.gen == gen;
        switch (op)
        {
        case U_RECV:
            onRecv(live ? s : null, fd, c);
            break;
        case U_SEND:
            m_inflight--;
            if (live)
                onSend(s, fd, c.res);
            break;
        case U_ACCEPT:
            if (!(c.flags & CQE_F_MORE))
                m_inflight--;
            onAccept(live ? s : null, fd, c);
            break;
        case U_RECVD:
            m_inflight--;
            if (live)
                onRecvDirect(s, fd, c.res);
            break;
        case U_POLLIN:
            m_inflight--;
            if (live)
                onPollIn(s, fd, c.res);
            break;
        case U_CONNECT:
            m_inflight--;
            if (live)
                onConnect(s, fd, c.res);
            break;
        default:
            break;
        }
    }

    private void onRecv(Slot* s, size_t fd, ref const Cqe c) @trusted
    {
        immutable fin = !(c.flags & CQE_F_MORE);
        immutable hasBuf = (c.flags & CQE_F_BUFFER) != 0;
        immutable bid = cast(ushort)(c.flags >> CQE_BUFFER_SHIFT);
        if (fin)
        {
            m_inflight--;
            if (s !is null)
                s.flags &= ~F_RECV;
        }
        if (s is null || (s.flags & F_CLOSING))
        {
            if (hasBuf)
                m_pool.recycle(bid);
            if (s !is null)
                maybeFinalize(s, fd);
            return;
        }
        if (c.res > 0)
        {
            assert(hasBuf, "dreads uring: recv data without a buffer");
            rxPush(s, bid, cast(uint) c.res);
            if (s.rxBytes > RX_BULK && !(s.flags & F_BULK))
            {
                s.flags |= F_BULK;
                if (s.flags & F_RECV)
                    cancel(ud(U_RECV, fd, s.gen));
            }
        }
        else
        {
            if (hasBuf)
                m_pool.recycle(bid);
            if (c.res == 0)
            {
                s.flags |= F_EOF;
                if (s.state == ConnectionState.activeClose)
                    s.state = ConnectionState.closed;
                else if (s.state != ConnectionState.closed)
                    s.state = ConnectionState.passiveClose;
            }
            else if (c.res == -ENOBUFS)
            {
                if (!(s.flags & F_STARVED))
                {
                    s.flags |= F_STARVED;
                    m_starved.push(cast(int) fd);
                }
            }
            else if (c.res != -ECANCELED)
            {
                s.err = -c.res;
                if (readErrStatus(s.err) == IOStatus.disconnected)
                    s.state = ConnectionState.closed;
            }
        }
        if (fin)
            maybeArm(s, fd);
        serviceRead(s, fd);
    }

    private void onSend(Slot* s, size_t fd, int res) @trusted
    {
        if (res < 0)
        {
            s.flags &= ~F_SENDING;
            s.err = -res;
            s.state = ConnectionState.closed;
            s.outLen = 0;
            s.flags &= ~F_SHUTWR;
            if (s.writeCb !is null)
            {
                auto cb = s.writeCb;
                s.writeCb = null;
                s.writeBuf = null;
                m_waiters--;
                cb(streamHandle(fd, s), readErrStatus(s.err), 0);
            }
            if (s.flags & F_CLOSING)
                maybeFinalize(s, fd);
            else
                serviceRead(s, fd);
            return;
        }
        s.flyDone += res;
        if (s.flyDone < s.flyLen)
        {
            submitSend(s, fd); // short send: the rest, before anything newer
            return;
        }
        s.flags &= ~F_SENDING;
        if (s.flyCap > BUF_KEEP)
        {
            free(s.fly);
            s.fly = null;
            s.flyCap = 0;
        }
        s.flyLen = s.flyDone = 0;
        if (s.writeCb !is null && (s.outLen == 0 || s.outLen + s.writeBuf.length <= OUT_CAP))
        {
            auto cb = s.writeCb;
            auto data = s.writeBuf;
            s.writeCb = null;
            s.writeBuf = null;
            m_waiters--;
            appendOut(s, fd, data);
            cb(streamHandle(fd, s), IOStatus.ok, data.length);
        }
        if (s.outLen && !(s.flags & F_SENDING))
        {
            if (s.flags & F_DIRTY)
            {
                // will be picked up by the next flush; start it now instead
                // so the ordering stays one SEND at a time
                s.flags &= ~F_DIRTY;
            }
            startSend(s, fd);
        }
        else if (!s.outLen && (s.flags & F_SHUTWR))
        {
            s.flags &= ~F_SHUTWR;
            .shutdown(cast(int) fd, SHUT_WR);
        }
        if (s.flags & F_CLOSING)
            maybeFinalize(s, fd);
    }

    private void onAccept(Slot* s, size_t fd, ref const Cqe c) @trusted
    {
        immutable fin = !(c.flags & CQE_F_MORE);
        if (fin && s !is null)
            s.flags &= ~F_ACCEPT;
        if (s is null || (s.flags & F_CLOSING) || s.acceptCb is null)
        {
            if (c.res >= 0)
                close(c.res);
            if (s !is null)
                maybeFinalize(s, fd);
            return;
        }
        immutable gen = s.gen;
        if (c.res >= 0)
        {
            immutable nfd = c.res;
            auto ns = initSlot(nfd, Kind.stream);
            ns.state = ConnectionState.connected;
            auto h = streamHandle(nfd, ns);
            maybeArm(ns, nfd);
            sockaddr_storage ss;
            socklen_t sl = ss.sizeof;
            if (getpeername(nfd, cast(sockaddr*)&ss, &sl) != 0)
                sl = 0;
            scope addr = new RefAddress(cast(sockaddr*)&ss, sl);
            auto cb = s.acceptCb;
            cb(StreamListenSocketFD(fd, gen), h, addr);
        }
        // the callback may have closed the listener
        s = &m_slots[fd];
        if (fin && s.kind == Kind.listen && s.gen == gen && !(s.flags & F_CLOSING)
                && s.acceptCb !is null && c.res != -EINVAL && c.res != -EBADF
                && c.res != -ENOTSOCK && c.res != -EOPNOTSUPP)
            armAccept(s, fd);
    }

    private void onConnect(Slot* s, size_t fd, int res) @trusted
    {
        s.flags &= ~F_CONNECT;
        if (s.flags & F_CLOSING)
        {
            maybeFinalize(s, fd);
            return;
        }
        auto cb = s.connectCb;
        if (cb is null)
        {
            s.state = ConnectionState.closed; // cancelled
            return;
        }
        s.connectCb = null;
        m_waiters--;
        if (res == 0)
        {
            s.state = ConnectionState.connected;
            maybeArm(s, fd);
            cb(streamHandle(fd, s), ConnectStatus.connected);
        }
        else
        {
            s.state = ConnectionState.closed;
            cb(streamHandle(fd, s), connectStatus(-res));
        }
    }

    private void armAccept(Slot* s, size_t fd) @trusted
    {
        auto e = sqe();
        e.opcode = OP_ACCEPT;
        e.fd = cast(int) fd;
        e.ioprio = ACCEPT_MULTISHOT;
        e.opFlags = SOCK_CLOEXEC_;
        e.userData = ud(U_ACCEPT, fd, s.gen);
        s.flags |= F_ACCEPT;
        m_inflight++;
    }

    // --- EventDriverSockets: streams --------------------------------------------

    final override StreamSocketFD connectStream(scope Address peer_address,
            scope Address bind_address, ConnectCallback on_connect) @trusted
    {
        assert(on_connect !is null);
        ensureUp();
        immutable fd = socket(cast(int) peer_address.addressFamily, SOCK_STREAM | SOCK_CLOEXEC_, 0);
        if (fd < 0)
        {
            on_connect(StreamSocketFD.invalid, ConnectStatus.socketCreateFailure);
            return StreamSocketFD.invalid;
        }
        if (bind_address !is null && bind(fd, bind_address.name, bind_address.nameLen) != 0)
        {
            close(fd);
            on_connect(StreamSocketFD.invalid, ConnectStatus.bindFailure);
            return StreamSocketFD.invalid;
        }
        if (peer_address.nameLen > sockaddr_storage.sizeof)
        {
            close(fd);
            on_connect(StreamSocketFD.invalid, ConnectStatus.unknownError);
            return StreamSocketFD.invalid;
        }
        auto s = initSlot(fd, Kind.stream);
        s.state = ConnectionState.connecting;
        memcpy(&s.peer, peer_address.name, peer_address.nameLen);
        s.peerLen = peer_address.nameLen;
        s.connectCb = on_connect;
        m_waiters++;
        auto e = sqe();
        e.opcode = OP_CONNECT;
        e.fd = fd;
        e.addr = cast(ulong)&s.peer;
        e.off = s.peerLen;
        e.userData = ud(U_CONNECT, fd, s.gen);
        s.flags |= F_CONNECT;
        m_inflight++;
        return streamHandle(fd, s);
    }

    final override void cancelConnectStream(StreamSocketFD sock) @trusted
    {
        auto s = mine(sock);
        if (s is null)
            return;
        if (s.connectCb !is null)
        {
            s.connectCb = null;
            m_waiters--;
        }
        s.state = ConnectionState.closed;
        if (s.flags & F_CONNECT)
            cancel(ud(U_CONNECT, cast(size_t) sock, s.gen));
    }

    final override StreamSocketFD adoptStream(int socket) @trusted
    {
        if (socket < 0 || owns(socket))
            return StreamSocketFD.invalid;
        ensureUp();
        setBlocking(socket);
        auto s = initSlot(socket, Kind.stream);
        s.state = ConnectionState.connected;
        maybeArm(s, socket);
        return streamHandle(socket, s);
    }

    alias listenStream = EventDriverSockets.listenStream;

    final override StreamListenSocketFD listenStream(scope Address bind_address,
            StreamListenOptions options, AcceptCallback on_accept) @trusted
    {
        ensureUp();
        immutable fd = socket(cast(int) bind_address.addressFamily, SOCK_STREAM | SOCK_CLOEXEC_, 0);
        if (fd < 0)
            return StreamListenSocketFD.invalid;
        int one = 1;
        bool ok = true;
        if (options & StreamListenOptions.reuseAddress)
            ok = ok && setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, one.sizeof) == 0;
        if (options & StreamListenOptions.reusePort)
            ok = ok && setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, one.sizeof) == 0;
        if (options & StreamListenOptions.ipTransparent)
            ok = ok && setsockopt(fd, IPPROTO_IP, IP_TRANSPARENT_, &one, one.sizeof) == 0;
        ok = ok && bind(fd, bind_address.name, bind_address.nameLen) == 0;
        ok = ok && listen(fd, 4096) == 0; // the kernel clamps to somaxconn
        if (!ok)
        {
            close(fd);
            return StreamListenSocketFD.invalid;
        }
        auto s = initSlot(fd, Kind.listen);
        auto h = StreamListenSocketFD(fd, s.gen);
        if (on_accept !is null)
            waitForConnections(h, on_accept);
        return h;
    }

    final override void waitForConnections(StreamListenSocketFD sock, AcceptCallback on_accept) @trusted
    {
        auto s = mine(sock);
        if (s is null || s.kind != Kind.listen)
            return;
        if (s.acceptCb is null && on_accept !is null)
            m_waiters++;
        else if (s.acceptCb !is null && on_accept is null)
            m_waiters--;
        s.acceptCb = on_accept;
        if (on_accept !is null && !(s.flags & F_ACCEPT))
            armAccept(s, cast(size_t) sock);
    }

    final override ConnectionState getConnectionState(StreamSocketFD sock) @trusted
    {
        auto s = mine(sock);
        if (s is null)
            return ConnectionState.closed;
        return s.state;
    }

    final override bool getLocalAddress(SocketFD sock, scope RefAddress dst) @trusted
    {
        if (!owns(cast(size_t) sock))
            return m_epSock.getLocalAddress(sock, dst);
        if (mine(sock) is null)
            return false;
        socklen_t l = dst.nameLen;
        if (getsockname(cast(int) cast(size_t) sock, dst.name, &l) != 0)
            return false;
        dst.cap(l);
        return true;
    }

    final override bool getRemoteAddress(SocketFD sock, scope RefAddress dst) @trusted
    {
        if (!owns(cast(size_t) sock))
            return m_epSock.getRemoteAddress(sock, dst);
        if (mine(sock) is null)
            return false;
        socklen_t l = dst.nameLen;
        if (getpeername(cast(int) cast(size_t) sock, dst.name, &l) != 0)
            return false;
        dst.cap(l);
        return true;
    }

    private bool setOpt(StreamSocketFD sock, int level, int opt, int val) @trusted
    {
        if (mine(sock) is null)
            return false;
        return setsockopt(cast(int) cast(size_t) sock, level, opt, &val, val.sizeof) == 0;
    }

    final override void setTCPNoDelay(StreamSocketFD socket, bool enable)
    {
        setOpt(socket, IPPROTO_TCP, TCP_NODELAY, enable);
    }

    final override void setKeepAlive(StreamSocketFD socket, bool enable)
    {
        setOpt(socket, SOL_SOCKET, SO_KEEPALIVE, enable);
    }

    final override void setKeepAliveParams(StreamSocketFD socket, Duration idle,
            Duration interval, int probeCount)
    {
        if (!setOpt(socket, SOL_SOCKET, SO_KEEPALIVE, 1))
            return;
        setOpt(socket, IPPROTO_TCP, TCP_KEEPIDLE, cast(int) idle.total!"seconds");
        setOpt(socket, IPPROTO_TCP, TCP_KEEPINTVL, cast(int) interval.total!"seconds");
        setOpt(socket, IPPROTO_TCP, TCP_KEEPCNT, probeCount);
    }

    final override void setUserTimeout(StreamSocketFD socket, Duration timeout)
    {
        setOpt(socket, IPPROTO_TCP, TCP_USER_TIMEOUT_, cast(int) timeout.total!"msecs");
    }

    final override bool setOption(StreamSocketFD socket, StreamSocketOption option, bool enable)
    {
        final switch (option)
        {
        case StreamSocketOption.noDelay:
            return setOpt(socket, IPPROTO_TCP, TCP_NODELAY, enable);
        case StreamSocketOption.keepAlive:
            return setOpt(socket, SOL_SOCKET, SO_KEEPALIVE, enable);
        }
    }

    final override void read(StreamSocketFD socket, ubyte[] buffer, IOMode mode,
            IOCallback on_read_finish) @trusted
    {
        auto s = mine(socket);
        if (s is null || s.kind != Kind.stream)
        {
            on_read_finish(socket, IOStatus.invalidHandle, 0);
            return;
        }
        if (buffer.length == 0)
        {
            on_read_finish(socket, IOStatus.ok, 0);
            return;
        }
        assert(s.readCb is null, "Concurrent reads are not allowed.");
        immutable size_t fd = socket;
        // (an immediate read must see what is in the kernel: the pool has nothing yet)
        if (s.direct && (mode == IOMode.immediate || !backToPool(s)))
            return readDirect(s, fd, socket, buffer, mode, on_read_finish);
        immutable n = rxCopy(s, fd, buffer);
        if (n && (mode != IOMode.all || n == buffer.length))
        {
            on_read_finish(socket, IOStatus.ok, n);
            return;
        }
        if (!s.rxCount && (s.flags & F_EOF))
        {
            on_read_finish(socket, IOStatus.disconnected, n);
            return;
        }
        if (!s.rxCount && s.err)
        {
            on_read_finish(socket, readErrStatus(s.err), n);
            return;
        }
        if (mode == IOMode.immediate)
        {
            if (toDirect(s))
                return readDirect(s, fd, socket, buffer, mode, on_read_finish);
            on_read_finish(socket, IOStatus.wouldBlock, 0); // (with n it returned above)
            return;
        }
        s.readCb = on_read_finish;
        s.readBuf = buffer;
        s.readMode = mode;
        s.readDone = n;
        s.readWait = false;
        m_waiters++;
        arm(s, fd);
    }

    final override void cancelRead(StreamSocketFD socket) @trusted
    {
        auto s = mine(socket);
        if (s is null || s.readCb is null)
            return;
        s.readCb = null;
        s.readBuf = null;
        m_waiters--;
        // the caller may reuse its buffer: a direct RECV must be off it (data
        // that already landed is kept as orphan bytes for the next read)
        if (s.direct && (s.flags & F_RECV))
            m_ring.syncCancel(ud(U_RECVD, cast(size_t) socket, s.gen));
    }

    final override void waitForData(StreamSocketFD socket, IOCallback on_data_available) @trusted
    {
        auto s = mine(socket);
        if (s is null || s.kind != Kind.stream)
        {
            on_data_available(socket, IOStatus.invalidHandle, 0);
            return;
        }
        assert(s.readCb is null, "Concurrent reads are not allowed.");
        if (s.rxCount || s.orphan)
        {
            on_data_available(socket, IOStatus.ok, 0);
            return;
        }
        if (s.flags & F_EOF)
        {
            on_data_available(socket, IOStatus.disconnected, 0);
            return;
        }
        if (s.err)
        {
            on_data_available(socket, readErrStatus(s.err), 0);
            return;
        }
        s.readCb = on_data_available;
        s.readBuf = null;
        s.readWait = true;
        m_waiters++;
        if (s.direct)
        {
            if (!(s.flags & (F_POLL | F_RECV)))
                submitPoll(s, socket);
        }
        else
            arm(s, socket);
    }

    final override void write(StreamSocketFD socket, const(ubyte)[] buffer, IOMode mode,
            IOCallback on_write_finish) @trusted
    {
        auto s = mine(socket);
        if (s is null || s.kind != Kind.stream)
        {
            on_write_finish(socket, IOStatus.invalidHandle, 0);
            return;
        }
        if (buffer.length == 0)
        {
            on_write_finish(socket, IOStatus.ok, 0);
            return;
        }
        if (s.err)
        {
            on_write_finish(socket, readErrStatus(s.err), 0);
            return;
        }
        if (s.state == ConnectionState.closed || s.state == ConnectionState.activeClose
                || (s.flags & F_SHUTWR))
        {
            on_write_finish(socket, IOStatus.disconnected, 0);
            return;
        }
        assert(s.writeCb is null, "Concurrent writes are not allowed.");
        immutable size_t fd = socket;
        if ((buffer.length >= SEND_BIG || gDirectSend) && s.outLen == 0 && !(s.flags & F_SENDING))
        {
            immutable r = .send(cast(int) fd, buffer.ptr, buffer.length, MSG_NOSIGNAL_ | 0x40 /* MSG_DONTWAIT */);
            if (r == buffer.length)
            {
                on_write_finish(socket, IOStatus.ok, buffer.length);
                return;
            }
            if (r > 0)
                buffer = buffer[r .. $];
            else if (errno != EAGAIN && errno != EINTR)
            {
                s.err = errno;
                s.state = ConnectionState.closed;
                on_write_finish(socket, readErrStatus(s.err), 0);
                return;
            }
            appendOut(s, fd, buffer);
            on_write_finish(socket, IOStatus.ok, buffer.length + (r > 0 ? r : 0));
            return;
        }
        if (s.outLen == 0 || s.outLen + buffer.length <= OUT_CAP)
        {
            appendOut(s, fd, buffer);
            on_write_finish(socket, IOStatus.ok, buffer.length);
            return;
        }
        if (mode != IOMode.all)
        {
            immutable room = s.outLen < OUT_CAP ? OUT_CAP - s.outLen : 0;
            if (room)
            {
                appendOut(s, fd, buffer[0 .. room]);
                on_write_finish(socket, IOStatus.ok, room);
                return;
            }
            if (mode == IOMode.immediate)
            {
                on_write_finish(socket, IOStatus.wouldBlock, 0);
                return;
            }
        }
        // wait until the in-flight output drains
        s.writeCb = on_write_finish;
        s.writeBuf = buffer;
        s.writeMode = mode;
        m_waiters++;
    }

    final override void cancelWrite(StreamSocketFD socket) @trusted
    {
        auto s = mine(socket);
        if (s is null || s.writeCb is null)
            return;
        s.writeCb = null;
        s.writeBuf = null;
        m_waiters--;
    }

    final override void shutdown(StreamSocketFD socket, bool shut_read, bool shut_write) @trusted
    {
        auto s = mine(socket);
        if (s is null || s.kind != Kind.stream)
            return;
        immutable int fd = cast(int) cast(size_t) socket;
        bool wrNow = shut_write;
        if (shut_write && (s.outLen || (s.flags & F_SENDING)))
        {
            s.flags |= F_SHUTWR; // after the buffered output went out
            wrNow = false;
        }
        if (shut_read || wrNow)
            .shutdown(fd, shut_read ? (wrNow ? SHUT_RDWR : SHUT_RD) : SHUT_WR);
        immutable st = s.state;
        if (st == ConnectionState.passiveClose)
            shut_read = true;
        if (st == ConnectionState.activeClose)
            shut_write = true;
        s.state = shut_read ? (shut_write ? ConnectionState.closed : ConnectionState.passiveClose)
            : (shut_write ? ConnectionState.activeClose : ConnectionState.connected);
    }

    // --- EventDriverSockets: datagrams (epoll) ----------------------------------

    final override DatagramSocketFD createDatagramSocket(scope Address bind_address,
            scope Address target_address, DatagramCreateOptions options = DatagramCreateOptions.init)
    {
        return m_epSock.createDatagramSocket(bind_address, target_address, options);
    }

    final override DatagramSocketFD adoptDatagramSocket(int socket)
    {
        return m_epSock.adoptDatagramSocket(socket);
    }

    final override void setTargetAddress(DatagramSocketFD socket, scope Address target_address)
    {
        m_epSock.setTargetAddress(socket, target_address);
    }

    final override bool setBroadcast(DatagramSocketFD socket, bool enable)
    {
        return m_epSock.setBroadcast(socket, enable);
    }

    final override bool joinMulticastGroup(DatagramSocketFD socket,
            scope Address multicast_address, uint interface_index = 0)
    {
        return m_epSock.joinMulticastGroup(socket, multicast_address, interface_index);
    }

    final override void receive(DatagramSocketFD socket, ubyte[] buffer, IOMode mode,
            DatagramIOCallback on_receive_finish)
    {
        m_epSock.receive(socket, buffer, mode, on_receive_finish);
    }

    final override void cancelReceive(DatagramSocketFD socket)
    {
        m_epSock.cancelReceive(socket);
    }

    final override void send(DatagramSocketFD socket, const(ubyte)[] buffer, IOMode mode,
            Address target_address, DatagramIOCallback on_send_finish)
    {
        m_epSock.send(socket, buffer, mode, target_address, on_send_finish);
    }

    final override void cancelSend(DatagramSocketFD socket)
    {
        m_epSock.cancelSend(socket);
    }

    final override bool setOption(DatagramSocketFD socket, DatagramSocketOption option, bool enable)
    {
        return m_epSock.setOption(socket, option, enable);
    }

    // --- handles ----------------------------------------------------------------

    final override bool isValid(SocketFD handle) const @nogc
    {
        if (owns(cast(size_t) handle))
            return mineConst(handle) !is null;
        return m_epSock.isValid(handle);
    }

    final override void addRef(SocketFD descriptor) @trusted
    {
        if (!owns(cast(size_t) descriptor))
            return m_epSock.addRef(descriptor);
        auto s = mine(descriptor);
        if (s is null)
            return;
        assert(s.refs > 0, "Adding reference to unreferenced socket FD.");
        s.refs++;
    }

    final override bool releaseRef(SocketFD descriptor) @trusted
    {
        if (!owns(cast(size_t) descriptor))
            return m_epSock.releaseRef(descriptor);
        auto s = mine(descriptor);
        if (s is null)
            return true;
        assert(s.refs > 0, "Releasing reference to unreferenced socket FD.");
        if (--s.refs)
            return true;
        beginClose(s, cast(size_t) descriptor);
        return false;
    }

    private void* slotUserData(Slot* s, size_t size, DataInitializer initialize,
            DataInitializer destroy) @system @nogc
    {
        assert(s.userDataDestructor is null || s.userDataDestructor is destroy,
                "Requesting user data with differing type (destructor).");
        assert(size <= Slot.userData.sizeof, "Requested user data is too large.");
        if (s.userDataDestructor is null)
        {
            initialize(s.userData.ptr);
            s.userDataDestructor = destroy;
        }
        return s.userData.ptr;
    }

    private Slot* mineNogc(SocketFD h) @trusted @nogc
    {
        immutable size_t n = h;
        if (n >= m_slots.length)
            return null;
        auto s = &m_slots[n];
        if (s.kind == Kind.none || s.gen != h.validationCounter || (s.flags & F_CLOSING))
            return null;
        return s;
    }

    final protected override void* rawUserData(StreamSocketFD descriptor, size_t size,
            DataInitializer initialize, DataInitializer destroy) @system @nogc
    {
        if (!owns(cast(size_t) descriptor))
            return __traits(getMember, m_epSock, "rawUserData")(descriptor, size, initialize, destroy);
        auto s = mineNogc(descriptor);
        return s is null ? null : slotUserData(s, size, initialize, destroy);
    }

    final protected override void* rawUserData(StreamListenSocketFD descriptor, size_t size,
            DataInitializer initialize, DataInitializer destroy) @system @nogc
    {
        if (!owns(cast(size_t) descriptor))
            return __traits(getMember, m_epSock, "rawUserData")(descriptor, size, initialize, destroy);
        auto s = mineNogc(descriptor);
        return s is null ? null : slotUserData(s, size, initialize, destroy);
    }

    final protected override void* rawUserData(DatagramSocketFD descriptor, size_t size,
            DataInitializer initialize, DataInitializer destroy) @system @nogc
    {
        return __traits(getMember, m_epSock, "rawUserData")(descriptor, size, initialize, destroy);
    }

    package void* coreUserData(StreamSocketFD descriptor, size_t size,
            DataInitializer initialize, DataInitializer destroy) @system
    {
        return rawUserData(descriptor, size, initialize, destroy);
    }

    package bool ownsStream(StreamSocketFD d) const @nogc
    {
        return owns(cast(size_t) d);
    }

    package void dispose() @trusted
    {
        if (!m_up)
            return;
        // the kernel cancels everything still armed when the ring goes away
        m_ring.teardown();
        m_up = false;
        m_dirty.release();
        m_starved.release();
    }
}

// ---------------------------------------------------------------------------

// eventcore keeps the next-timer query `package`; the ring-as-only-wait needs
// it to bound io_uring_enter. These bind to the two final methods of
// LoopTimeoutTimerDriver by symbol (a changed eventcore fails to link, it
// cannot silently misbehave). Never instantiated: a LoopTimeoutTimerDriver
// is reinterpreted, and only non-virtual calls are made.
private final class TimerPeek
{
    pragma(mangle, "_D9eventcore7drivers5timer22LoopTimeoutTimerDriver12pendingCountMxFNbNdNfZm")
    final @property size_t pendingCount() const @safe nothrow;

    pragma(mangle, "_D9eventcore7drivers5timer22LoopTimeoutTimerDriver14getNextTimeoutMFNbNfS4core4time__T12MonoTimeImplVEQBdQBb9ClockTypei0ZQBjZSQCbQBz8Duration")
    final Duration getNextTimeout(MonoTime time) @safe nothrow;
}

final class UringCore : EventDriverCore
{
@safe:
nothrow:

    private
    {
        EventDriverCore m_ep;
        typeof(EpollEventDriver.init.timers()) m_timers; // LoopTimeoutTimerDriver
        UringSockets m_sockets;
    }

    this(EpollEventDriver ep, UringSockets sockets)
    {
        m_ep = ep.core;
        m_timers = ep.timers;
        m_sockets = sockets;
    }

    final override size_t waiterCount()
    {
        return m_ep.waiterCount + m_sockets.waiters;
    }

    // One kernel entry per turn under load: io_uring_enter submits the
    // turn's SQEs and collects completions; eventcore's epoll instance is
    // polled from the ring and drained (epoll_wait) only when it fired or a
    // timer is due. A thread that never touched a stream socket has no ring
    // and runs eventcore's loop unchanged.
    final override ExitReason processEvents(Duration timeout) @trusted
    {
        if (!m_sockets.up)
            return m_ep.processEvents(timeout);
        bool got = m_sockets.pump() != 0;
        if (m_sockets.epollReady || timerDue())
        {
            immutable r = drainEpoll();
            if (r == ExitReason.exited)
                return r;
            got |= r == ExitReason.idle;
        }
        if (got)
            return ExitReason.idle;
        if (timeout <= Duration.zero)
            return waiterCount ? ExitReason.timeout : ExitReason.outOfWaiters;
        if (!waiterCount)
            return ExitReason.outOfWaiters;

        long ns = timeout == Duration.max ? -1 : timeout.total!"nsecs";
        immutable nt = nextTimer();
        if (nt != Duration.max)
        {
            immutable tn = nt <= Duration.zero ? 0 : nt.total!"nsecs" + 1;
            if (ns < 0 || tn < ns)
                ns = tn;
        }
        got = m_sockets.pump(1, ns) != 0;
        if (m_sockets.epollReady || timerDue())
        {
            immutable r = drainEpoll();
            if (r == ExitReason.exited)
                return r;
            got |= r == ExitReason.idle;
        }
        return got ? ExitReason.idle : ExitReason.timeout;
    }

    private ExitReason drainEpoll() @trusted
    {
        m_sockets.epollReady = false;
        immutable r = m_ep.processEvents(Duration.zero);
        // eventcore takes at most 100 events per epoll_wait: while it keeps
        // finding work, look again next turn (no new poll edge would come)
        if (r == ExitReason.idle)
            m_sockets.epollReady = true;
        return r;
    }

    private Duration nextTimer() @trusted
    {
        auto t = cast(TimerPeek) cast(void*) m_timers;
        if (!t.pendingCount)
            return Duration.max;
        return t.getNextTimeout(MonoTime.currTime);
    }

    private bool timerDue() @trusted
    {
        return nextTimer() <= Duration.zero;
    }

    private static ExitReason busy(ExitReason r) @nogc
    {
        return r == ExitReason.exited ? r : ExitReason.idle;
    }

    final override void exit()
    {
        m_ep.exit();
    }

    final override void clearExitFlag()
    {
        m_ep.clearExitFlag();
    }

    final override void runInOwnerThread(ThreadCallbackGen fun, ref ThreadCallbackGenParams params) shared
    {
        m_ep.runInOwnerThread(fun, params);
    }

    final protected override void* rawUserData(StreamSocketFD descriptor, size_t size,
            DataInitializer initialize, DataInitializer destroy) @system
    {
        if (m_sockets.ownsStream(descriptor))
            return m_sockets.coreUserData(descriptor, size, initialize, destroy);
        try
            return __traits(getMember, m_ep, "rawUserData")(descriptor, size, initialize, destroy);
        catch (Exception)
            return null;
    }

    final protected override void* rawUserData(DatagramSocketFD descriptor, size_t size,
            DataInitializer initialize, DataInitializer destroy) @system
    {
        try
            return __traits(getMember, m_ep, "rawUserData")(descriptor, size, initialize, destroy);
        catch (Exception)
            return null;
    }
}

// ---------------------------------------------------------------------------

final class UringEventDriver : EventDriver
{
@safe:
nothrow:

    private
    {
        EpollEventDriver m_ep;
        UringSockets m_sockets;
        UringCore m_core;
    }

    this() @trusted
    {
        m_ep = mallocT!EpollEventDriver;
        m_sockets = mallocT!UringSockets(m_ep);
        m_core = mallocT!UringCore(m_ep, m_sockets);
    }

    final override @property inout(EventDriverCore) core() inout
    {
        return m_core;
    }

    final override @property shared(inout(EventDriverCore)) core() shared inout
    {
        return m_core;
    }

    final override @property inout(EventDriverTimers) timers() inout
    {
        return m_ep.timers;
    }

    final override @property inout(EventDriverEvents) events() inout
    {
        return m_ep.events;
    }

    final override @property shared(inout(EventDriverEvents)) events() shared inout
    {
        return m_ep.events;
    }

    final override @property inout(EventDriverSignals) signals() inout
    {
        return m_ep.signals;
    }

    final override @property inout(EventDriverSockets) sockets() inout
    {
        return m_sockets;
    }

    final override @property inout(EventDriverDNS) dns() inout
    {
        return m_ep.dns;
    }

    final override @property inout(EventDriverFiles) files() inout
    {
        return m_ep.files;
    }

    final override @property inout(EventDriverWatchers) watchers() inout
    {
        return m_ep.watchers;
    }

    final override @property inout(EventDriverProcesses) processes() inout
    {
        return m_ep.processes;
    }

    final override @property inout(EventDriverPipes) pipes() inout
    {
        return m_ep.pipes;
    }

    final override bool dispose() @trusted
    {
        m_sockets.dispose();
        return m_ep.dispose();
    }
}
