module dreads.uring;

// io_uring, written against the kernel ABI (linux/io_uring.h) with raw
// syscalls — no binding library. This is the low layer of dreads' event
// driver: one ring per thread, the SQ/CQ mapped once, plus a provided-buffer
// ring so a socket can keep ONE multishot recv armed and the kernel picks a
// buffer per arrival.
//
// Single issuer by construction: a ring is created, filled, entered and
// reaped by its own thread only (IORING_SETUP_SINGLE_ISSUER, and
// DEFER_TASKRUN so completions are produced only inside io_uring_enter —
// i.e. batched at the point we ask for them).

version (linux):

import core.atomic : atomicLoad, atomicStore, MemoryOrder;
import core.stdc.errno : errno, EINTR, ETIME, EBUSY;
import core.stdc.string : memset;
import core.sys.posix.sys.mman : mmap, munmap, PROT_READ, PROT_WRITE, MAP_SHARED,
    MAP_FAILED, MAP_PRIVATE, MAP_ANON;
import core.sys.linux.sys.mman : MAP_POPULATE;
import core.sys.linux.sys.mman : madvise;
import core.sys.posix.unistd : close;

// --- ABI ---------------------------------------------------------------------

enum : ubyte
{
    OP_NOP = 0,
    OP_POLL_ADD = 6,
    OP_POLL_REMOVE = 7,
    OP_TIMEOUT = 11,
    OP_ACCEPT = 13,
    OP_ASYNC_CANCEL = 14,
    OP_CONNECT = 16,
    OP_CLOSE = 19,
    OP_SEND = 26,
    OP_RECV = 27,
    OP_SHUTDOWN = 34,
}

enum : ubyte
{
    SQE_FIXED_FILE = 1 << 0,
    SQE_IO_DRAIN = 1 << 1,
    SQE_IO_LINK = 1 << 2,
    SQE_ASYNC = 1 << 4,
    SQE_BUFFER_SELECT = 1 << 5,
    SQE_CQE_SKIP_SUCCESS = 1 << 6,
}

enum : uint
{
    SETUP_CQSIZE = 1 << 3,
    SETUP_CLAMP = 1 << 4,
    SETUP_SUBMIT_ALL = 1 << 7,
    SETUP_COOP_TASKRUN = 1 << 8,
    SETUP_TASKRUN_FLAG = 1 << 9,
    SETUP_SINGLE_ISSUER = 1 << 12,
    SETUP_DEFER_TASKRUN = 1 << 13,
}

enum uint SQ_TASKRUN = 1 << 2; // sq flags: completions wait for a kernel transition

enum : uint
{
    ENTER_GETEVENTS = 1 << 0,
    ENTER_EXT_ARG = 1 << 3,
}

enum : uint
{
    FEAT_SINGLE_MMAP = 1 << 0,
    FEAT_NODROP = 1 << 1,
    FEAT_EXT_ARG = 1 << 8,
}

enum : uint
{
    CQE_F_BUFFER = 1 << 0,
    CQE_F_MORE = 1 << 1,
    CQE_F_SOCK_NONEMPTY = 1 << 2,
}
enum CQE_BUFFER_SHIFT = 16;

enum ushort RECV_MULTISHOT = 1 << 1; // sqe.ioprio for OP_RECV
enum ushort ACCEPT_MULTISHOT = 1 << 0; // sqe.ioprio for OP_ACCEPT
enum uint POLL_ADD_MULTI = 1 << 0; // sqe.len for OP_POLL_ADD
enum uint ASYNC_CANCEL_ALL = 1 << 0;
enum uint ASYNC_CANCEL_FD = 1 << 1;

enum ulong OFF_SQ_RING = 0;
enum ulong OFF_CQ_RING = 0x8000000;
enum ulong OFF_SQES = 0x10000000;

enum uint REGISTER_PBUF_RING = 22;
enum uint REGISTER_SYNC_CANCEL = 24;
enum uint UNREGISTER_PBUF_RING = 23;

private enum long SYS_io_uring_setup = 425;
private enum long SYS_io_uring_enter = 426;
private enum long SYS_io_uring_register = 427;

struct SqringOffsets
{
    uint head, tail, ring_mask, ring_entries, flags, dropped, array, resv1;
    ulong user_addr;
}

struct CqringOffsets
{
    uint head, tail, ring_mask, ring_entries, overflow, cqes, flags, resv1;
    ulong user_addr;
}

struct Params
{
    uint sq_entries, cq_entries, flags, sq_thread_cpu, sq_thread_idle, features, wq_fd;
    uint[3] resv;
    SqringOffsets sq_off;
    CqringOffsets cq_off;
}

/// struct io_uring_sqe (64 bytes). The unions are flattened to the fields
/// dreads uses: `off`/`addr2`, `addr`, `len`, `opFlags` (rw/msg/accept/poll32/
/// cancel/timeout flags), `bufGroup` (buf_index/buf_group).
struct Sqe
{
    ubyte opcode;
    ubyte flags;
    ushort ioprio;
    int fd;
    ulong off;
    ulong addr;
    uint len;
    uint opFlags;
    ulong userData;
    ushort bufGroup;
    ushort personality;
    int spliceFdIn;
    ulong addr3;
    ulong pad2;
}

static assert(Sqe.sizeof == 64);
static assert(Sqe.userData.offsetof == 32);
static assert(Sqe.bufGroup.offsetof == 40);

struct Cqe
{
    ulong userData;
    int res;
    uint flags;
}

static assert(Cqe.sizeof == 16);

struct KernelTimespec
{
    long tv_sec;
    long tv_nsec;
}

struct GeteventsArg
{
    ulong sigmask;
    uint sigmask_sz;
    uint min_wait_usec;
    ulong ts;
}

struct SyncCancelReg
{
    ulong addr;
    int fd;
    uint flags;
    KernelTimespec timeout;
    ubyte opcode;
    ubyte[7] pad;
    ulong[3] pad2;
}

static assert(SyncCancelReg.sizeof == 64);

struct BufReg
{
    ulong ring_addr;
    uint ring_entries;
    ushort bgid;
    ushort flags;
    uint min_left;
    uint[5] resv;
}

/// struct io_uring_buf: one entry of a provided-buffer ring. The ring's tail
/// overlays the `resv` field of entry 0.
struct Buf
{
    ulong addr;
    uint len;
    ushort bid;
    ushort resv;
}

static assert(Buf.sizeof == 16);

extern (C) private long syscall(long number, ...) @nogc nothrow;

private int sysSetup(uint entries, Params* p) @nogc nothrow @system
{
    return cast(int) syscall(SYS_io_uring_setup, entries, p);
}

private int sysEnter(int fd, uint toSubmit, uint minComplete, uint flags, const(void)* arg,
        size_t argSz) @nogc nothrow @system
{
    return cast(int) syscall(SYS_io_uring_enter, fd, toSubmit, minComplete, flags, arg, argSz);
}

private int sysRegister(int fd, uint opcode, const(void)* arg, uint nrArgs) @nogc nothrow @system
{
    return cast(int) syscall(SYS_io_uring_register, fd, opcode, arg, nrArgs);
}

// --- the ring ------------------------------------------------------------------

struct Ring
{
    int fd = -1;
    uint features;

    private
    {
        void* sqMap;
        size_t sqMapLen;
        void* cqMap;
        size_t cqMapLen;
        Sqe* sqes;
        size_t sqesLen;

        shared(uint)* sqHead;
        shared(uint)* sqTail;
        shared(uint)* sqFlags;
        uint sqMask;
        uint sqEntries;
        uint* sqArray;
        uint sqLocalTail; // tail as filled locally, published at submit

        shared(uint)* cqHead;
        shared(uint)* cqTail;
        uint cqMask;
        Cqe* cqes;
    }

    @disable this(this);

    /// Create the ring. Returns 0 or -errno. `mode` picks how completions are
    /// produced: the default defers them to io_uring_enter (the ring fd is
    /// then not a useful poll source); SETUP_COOP_TASKRUN posts them on any
    /// kernel transition, so the ring fd can be watched from epoll.
    int setup(uint entries, uint cqEntries,
            uint mode = SETUP_SINGLE_ISSUER | SETUP_DEFER_TASKRUN) @nogc nothrow @system
    {
        Params p;
        p.flags = SETUP_CQSIZE | SETUP_CLAMP | SETUP_SUBMIT_ALL | mode;
        p.cq_entries = cqEntries;
        int r = sysSetup(entries, &p);
        if (r < 0)
            return -errno;
        fd = r;
        features = p.features;

        sqMapLen = p.sq_off.array + p.sq_entries * uint.sizeof;
        cqMapLen = p.cq_off.cqes + p.cq_entries * Cqe.sizeof;
        if (features & FEAT_SINGLE_MMAP)
        {
            if (cqMapLen > sqMapLen)
                sqMapLen = cqMapLen;
            cqMapLen = sqMapLen;
        }
        sqMap = mmap(null, sqMapLen, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd, OFF_SQ_RING);
        if (sqMap == MAP_FAILED)
            return fail();
        if (features & FEAT_SINGLE_MMAP)
            cqMap = sqMap;
        else
        {
            cqMap = mmap(null, cqMapLen, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd, OFF_CQ_RING);
            if (cqMap == MAP_FAILED)
            {
                cqMap = null;
                return fail();
            }
        }
        sqesLen = p.sq_entries * Sqe.sizeof;
        auto s = mmap(null, sqesLen, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd, OFF_SQES);
        if (s == MAP_FAILED)
            return fail();
        sqes = cast(Sqe*) s;

        auto sb = cast(ubyte*) sqMap;
        sqHead = cast(shared(uint)*)(sb + p.sq_off.head);
        sqTail = cast(shared(uint)*)(sb + p.sq_off.tail);
        sqFlags = cast(shared(uint)*)(sb + p.sq_off.flags);
        sqMask = *cast(uint*)(sb + p.sq_off.ring_mask);
        sqEntries = *cast(uint*)(sb + p.sq_off.ring_entries);
        sqArray = cast(uint*)(sb + p.sq_off.array);
        // identity indirection, set once: SQE i lives at sqes[i]
        foreach (i; 0 .. sqEntries)
            sqArray[i] = i;
        sqLocalTail = atomicLoad!(MemoryOrder.raw)(*sqTail);

        auto cb = cast(ubyte*) cqMap;
        cqHead = cast(shared(uint)*)(cb + p.cq_off.head);
        cqTail = cast(shared(uint)*)(cb + p.cq_off.tail);
        cqMask = *cast(uint*)(cb + p.cq_off.ring_mask);
        cqes = cast(Cqe*)(cb + p.cq_off.cqes);
        return 0;
    }

    private int fail() @nogc nothrow @system
    {
        immutable e = errno;
        teardown();
        return -e;
    }

    void teardown() @nogc nothrow @system
    {
        if (sqes !is null)
            munmap(sqes, sqesLen);
        if (cqMap !is null && cqMap !is sqMap)
            munmap(cqMap, cqMapLen);
        if (sqMap !is null && sqMap != MAP_FAILED)
            munmap(sqMap, sqMapLen);
        sqes = null;
        sqMap = cqMap = null;
        if (fd >= 0)
            close(fd);
        fd = -1;
    }

    /// SQEs filled but not yet handed to the kernel.
    uint pending() const @nogc nothrow @safe
    {
        return sqLocalTail - atomicLoad!(MemoryOrder.raw)(*sqTail);
    }

    /// True when completions are waiting for a kernel transition to be posted
    /// (SETUP_TASKRUN_FLAG rings only).
    bool taskrunPending() const @nogc nothrow @safe
    {
        return (atomicLoad!(MemoryOrder.raw)(*sqFlags) & SQ_TASKRUN) != 0;
    }

    /// Next free SQE, zeroed, or null when the SQ is full (submit, then retry).
    Sqe* getSqe() @nogc nothrow @system
    {
        immutable head = atomicLoad!(MemoryOrder.acq)(*sqHead);
        if (sqLocalTail - head >= sqEntries)
            return null;
        auto e = &sqes[sqLocalTail & sqMask];
        memset(e, 0, Sqe.sizeof);
        sqLocalTail++;
        return e;
    }

    /// Publish every filled SQE and enter: submit them, and (when wait > 0)
    /// block until `wait` completions are ready or `timeoutNs` elapses
    /// (timeoutNs < 0 = no timeout). Returns submitted count or -errno
    /// (-ETIME on a timeout is normal).
    int submitAndWait(uint wait, long timeoutNs) @nogc nothrow @system
    {
        immutable toSubmit = pending();
        atomicStore!(MemoryOrder.rel)(*sqTail, sqLocalTail);
        uint flags = 0;
        const(void)* arg = null;
        size_t argSz = 0;
        GeteventsArg ga;
        KernelTimespec ts;
        // DEFER_TASKRUN: completions are only run inside enter with GETEVENTS,
        // so always ask for them (wait == 0 just doesn't block).
        flags |= ENTER_GETEVENTS;
        if (wait > 0 && timeoutNs >= 0)
        {
            ts.tv_sec = timeoutNs / 1_000_000_000;
            ts.tv_nsec = timeoutNs % 1_000_000_000;
            ga.ts = cast(ulong)&ts;
            flags |= ENTER_EXT_ARG;
            arg = &ga;
            argSz = GeteventsArg.sizeof;
        }
        for (;;)
        {
            immutable r = sysEnter(fd, toSubmit, wait, flags, arg, argSz);
            if (r >= 0)
                return r;
            immutable e = errno;
            if (e == EINTR)
            {
                if (wait == 0)
                    return 0;
                continue;
            }
            return -e;
        }
    }

    /// Call `fn(ref const Cqe)` for every ready completion, then release them.
    /// Returns how many were seen.
    uint reap(scope void delegate(ref const Cqe) nothrow fn) nothrow @system
    {
        uint n = 0;
        uint head = atomicLoad!(MemoryOrder.raw)(*cqHead);
        for (;;)
        {
            immutable tail = atomicLoad!(MemoryOrder.acq)(*cqTail);
            if (head == tail)
                break;
            while (head != tail)
            {
                // copy out first: the handler may submit (and the kernel may
                // reuse this slot once head moves)
                const c = cqes[head & cqMask];
                head++;
                atomicStore!(MemoryOrder.rel)(*cqHead, head);
                fn(c);
                n++;
            }
        }
        return n;
    }

    /// Cancel the request tagged `userData` and return only once it can no
    /// longer touch its buffers. 0 = cancelled, -ENOENT = already completed
    /// (its CQE is or will be in the ring), other -errno = failure.
    int syncCancel(ulong userData) @nogc nothrow @system
    {
        SyncCancelReg reg;
        reg.addr = userData;
        reg.fd = -1;
        reg.timeout.tv_sec = -1;
        reg.timeout.tv_nsec = -1;
        immutable r = sysRegister(fd, REGISTER_SYNC_CANCEL, &reg, 1);
        return r < 0 ? -errno : 0;
    }

    /// Register a provided-buffer ring (group `bgid`) whose memory `ring`
    /// (entries * Buf.sizeof, page aligned) the caller owns. Returns 0/-errno.
    int registerBufRing(void* ring, uint entries, ushort bgid) @nogc nothrow @system
    {
        BufReg reg;
        reg.ring_addr = cast(ulong) ring;
        reg.ring_entries = entries;
        reg.bgid = bgid;
        immutable r = sysRegister(fd, REGISTER_PBUF_RING, &reg, 1);
        return r < 0 ? -errno : 0;
    }
}

// --- provided-buffer pool ------------------------------------------------------

/// A provided-buffer ring plus its backing buffers: `count` buffers of `size`
/// bytes in one mapping. A multishot recv tagged with this group gets a
/// buffer id in each completion; the consumer gives the buffer back with
/// `recycle` once it has copied the bytes out.
struct BufPool
{
    ushort bgid;
    uint count;
    uint size;
    private
    {
        Buf* ring;
        size_t ringLen;
        ubyte* mem;
        size_t memLen;
        uint mask;
        ushort localTail;
    }

    @disable this(this);

    int setup(ref Ring r, ushort group, uint nbufs, uint bufSize) @nogc nothrow @system
    {
        assert(nbufs && (nbufs & (nbufs - 1)) == 0 && nbufs <= 32768, "nbufs: power of two <= 32768");
        bgid = group;
        count = nbufs;
        size = bufSize;
        mask = nbufs - 1;
        ringLen = nbufs * Buf.sizeof;
        auto rm = mmap(null, ringLen, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANON, -1, 0);
        if (rm == MAP_FAILED)
            return -errno;
        ring = cast(Buf*) rm;
        memLen = cast(size_t) nbufs * bufSize;
        auto mm = mmap(null, memLen, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANON, -1, 0);
        if (mm == MAP_FAILED)
        {
            immutable e = errno;
            munmap(ring, ringLen);
            ring = null;
            return -e;
        }
        mem = cast(ubyte*) mm;
        // the kernel fills these and the reader copies out of them right
        // away: on 4K pages every fresh buffer is a dTLB miss, so ask for
        // huge pages (a hint; harmless where THP is off)
        madvise(mm, memLen, 14 /* MADV_HUGEPAGE */);
        immutable rr = r.registerBufRing(ring, nbufs, group);
        if (rr < 0)
        {
            munmap(mem, memLen);
            munmap(ring, ringLen);
            ring = null;
            mem = null;
            return rr;
        }
        localTail = 0;
        foreach (i; 0 .. nbufs)
            put(cast(ushort) i);
        publish();
        return 0;
    }

    /// Bytes of buffer `bid`.
    ubyte* bufPtr(ushort bid) @nogc nothrow @system
    {
        return mem + cast(size_t) bid * size;
    }

    /// Queue buffer `bid` back to the kernel (visible after `publish`).
    void put(ushort bid) @nogc nothrow @system
    {
        auto b = &ring[localTail & mask];
        b.addr = cast(ulong) bufPtr(bid);
        b.len = size;
        b.bid = bid;
        localTail++;
    }

    void publish() @nogc nothrow @system
    {
        // the tail lives in entry 0's `resv` (offset 14)
        auto t = cast(shared(ushort)*)(cast(ubyte*) ring + 14);
        atomicStore!(MemoryOrder.rel)(*t, localTail);
    }

    void recycle(ushort bid) @nogc nothrow @system
    {
        put(bid);
        publish();
    }
}

// --- tests -----------------------------------------------------------------------

version (unittest)
{
    import core.sys.posix.sys.socket : socketpair, AF_UNIX, SOCK_STREAM, send, recv;

    @("uring.nop_roundtrip")
    @system unittest
    {
        Ring r;
        immutable rc = r.setup(64, 256);
        assert(rc == 0, "io_uring_setup failed");
        scope (exit)
            r.teardown();
        foreach (i; 0 .. 10)
        {
            auto e = r.getSqe();
            assert(e !is null);
            e.opcode = OP_NOP;
            e.userData = 100 + i;
        }
        assert(r.submitAndWait(10, -1) == 10);
        ulong sum = 0;
        uint n = r.reap((ref const Cqe c) { sum += c.userData; assert(c.res == 0); });
        assert(n == 10);
        assert(sum == 100 * 10 + 45);
    }

    @("uring.send_recv_and_timeout")
    @system unittest
    {
        Ring r;
        assert(r.setup(64, 256) == 0);
        scope (exit)
            r.teardown();
        int[2] sv;
        assert(socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
        scope (exit)
        {
            close(sv[0]);
            close(sv[1]);
        }
        // nothing ready: a bounded wait must come back with -ETIME
        ubyte[16] rb;
        auto e = r.getSqe();
        e.opcode = OP_RECV;
        e.fd = sv[1];
        e.addr = cast(ulong) rb.ptr;
        e.len = rb.length;
        e.userData = 7;
        immutable w = r.submitAndWait(1, 2_000_000); // 2 ms
        assert(w == -ETIME || w == 1, "bounded wait");
        assert(r.reap((ref const Cqe c) { assert(false, "no data yet"); }) == 0);
        // now send through the ring; both completions arrive
        immutable msg = "hello";
        auto s = r.getSqe();
        s.opcode = OP_SEND;
        s.fd = sv[0];
        s.addr = cast(ulong) msg.ptr;
        s.len = cast(uint) msg.length;
        s.userData = 8;
        r.submitAndWait(2, -1);
        int got = 0;
        r.reap((ref const Cqe c) {
            if (c.userData == 7)
            {
                assert(c.res == msg.length);
                assert(cast(const(char)[]) rb[0 .. c.res] == msg);
            }
            else
                assert(c.userData == 8 && c.res == msg.length);
            got++;
        });
        if (got < 2)
        {
            r.submitAndWait(1, -1);
            r.reap((ref const Cqe c) { got++; });
        }
        assert(got == 2);
    }

    @("uring.multishot_recv_buffer_ring")
    @system unittest
    {
        Ring r;
        assert(r.setup(64, 256) == 0);
        scope (exit)
            r.teardown();
        BufPool pool;
        immutable pr = pool.setup(r, 1, 8, 64);
        assert(pr == 0, "buffer ring registration failed");
        int[2] sv;
        assert(socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
        scope (exit)
        {
            close(sv[0]);
            close(sv[1]);
        }
        auto e = r.getSqe();
        e.opcode = OP_RECV;
        e.fd = sv[1];
        e.ioprio = RECV_MULTISHOT;
        e.flags = SQE_BUFFER_SELECT;
        e.bufGroup = 1;
        e.userData = 42;
        r.submitAndWait(0, -1);
        // three separate arrivals → three CQEs from ONE armed recv
        char[] all;
        foreach (part; ["ab", "cde", "f"])
        {
            assert(send(sv[0], part.ptr, part.length, 0) == part.length);
            r.submitAndWait(1, -1);
            r.reap((ref const Cqe c) {
                assert(c.userData == 42);
                assert(c.res > 0);
                assert(c.flags & CQE_F_BUFFER);
                assert(c.flags & CQE_F_MORE, "multishot stays armed");
                immutable bid = cast(ushort)(c.flags >> CQE_BUFFER_SHIFT);
                all ~= cast(char[]) pool.bufPtr(bid)[0 .. c.res];
                pool.recycle(bid);
            });
        }
        assert(all == "abcdef");
    }
}
