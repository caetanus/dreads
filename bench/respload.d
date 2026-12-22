// respload — pipelined RESP load generator, built so the CLIENT is never the
// cap: each thread drives many connections off one epoll set, requests come
// from pre-built batches (zero per-op formatting), and replies are counted by
// a tiny byte-level state machine (no allocation, no reply objects).
//
//   ldc2 -O3 -release -mcpu=native bench/respload.d -of ~/scratch/dreads/respload
//   respload -p PORT [-h 127.0.0.1] [-t threads] [-c conns/thread] [-P pipeline]
//            [-r keyspace] [-d datasize] [--cmd get|set|incr|lpush|sadd|hset|mix]
//            [-s seconds] [--warmup seconds] [--cpus 8-15,24-31] [--populate]
//            [--shard-base PORT]
//
// --shard-base PORT makes it a SLOT-AWARE client for a sharded dreads started
// with `--shard-port-base PORT`: shard s listens alone on PORT+s. The shard
// count is found by probing PORT, PORT+1, ... until one refuses; every
// connection is tied to one shard and only ever sends keys that shard owns
// (slot = CRC16(key) mod 16384, shard = slot / (16384 / shards)), so no
// command hops between server threads. -p is still used by --populate.
//
// Prints the per-second rate and the median / max over the measured window.
// --populate first SETs every key 0..r-1 once (pipelined), so a GET run hits.
module respload;

import core.stdc.stdio : printf, fprintf, stderr, snprintf;
import core.stdc.stdlib : exit, atoi;
import core.stdc.string : memcpy;
import core.stdc.errno : errno, EAGAIN, EINTR, EINPROGRESS;
import core.sys.posix.sys.socket;
import core.sys.posix.netinet.in_;
import core.sys.posix.netinet.tcp : TCP_NODELAY;
import core.sys.posix.arpa.inet : inet_pton;
import core.sys.posix.unistd : read, write, close;
import core.sys.posix.fcntl : fcntl, F_GETFL, F_SETFL, O_NONBLOCK;
import core.sys.linux.epoll;
import core.sys.linux.sched : cpu_set_t, CPU_SET, sched_setaffinity;
import core.atomic : atomicLoad, atomicStore, atomicOp, MemoryOrder;
import core.thread : Thread;
import core.time : msecs;
import std.datetime.stopwatch : StopWatch, AutoStart;
import std.conv : to;
import std.algorithm : sort;
import std.array : split;
import std.string : toStringz;

enum NBATCH = 256;

struct Cfg
{
    string host = "127.0.0.1";
    ushort port = 6379;
    string unixPath; // -S PATH: dial an AF_UNIX socket instead of TCP
    int threads = 4;
    int conns = 25;
    int pipeline = 16;
    long keyspace = 1_000_000;
    int datasize = 20;
    string cmd = "get";
    int seconds = 5;
    int warmup = 1;
    int[] cpus;
    bool populate;
    ushort shardBase; // --shard-base: slot-aware mode (0 = off)
    int shards = 1; // probed in slot-aware mode
}

__gshared Cfg cfg;
shared bool gStop;
shared ulong gErrors;

struct Counter { align(64) shared ulong n; ubyte[56] pad; }
__gshared Counter[] gCount;

// --- request building -------------------------------------------------------

void putBulk(ref ubyte[] o, const(char)[] s)
{
    char[24] h;
    immutable n = snprintf(h.ptr, h.length, "$%d\r\n", cast(int) s.length);
    o ~= cast(ubyte[]) h[0 .. n];
    o ~= cast(const(ubyte)[]) s;
    o ~= cast(const(ubyte)[]) "\r\n";
}

void putCmd(ref ubyte[] o, const(char[])[] parts)
{
    char[24] h;
    immutable n = snprintf(h.ptr, h.length, "*%d\r\n", cast(int) parts.length);
    o ~= cast(ubyte[]) h[0 .. n];
    foreach (p; parts)
        putBulk(o, p);
}

ulong xorshift(ref ulong s) { s ^= s << 13; s ^= s >> 7; s ^= s << 17; return s; }

void oneCmd(ref ubyte[] o, const(char)[] cmd, long k, const(char)[] val)
{
    char[32] kb;
    immutable kn = snprintf(kb.ptr, kb.length, "key:%012lld", k);
    const key = kb[0 .. kn];
    switch (cmd)
    {
    case "get": putCmd(o, ["GET", key]); break;
    case "set": putCmd(o, ["SET", key, val]); break;
    case "incr": putCmd(o, ["INCR", key]); break;
    case "lpush": putCmd(o, ["LPUSH", "mylist", val]); break;
    case "sadd": putCmd(o, ["SADD", "myset", key]); break;
    case "hset": putCmd(o, ["HSET", "myhash", key, val]); break;
    default: fprintf(stderr, "unknown --cmd\n"); exit(2);
    }
}

// --- slot routing (slot-aware mode) -----------------------------------------

// CRC-16/XMODEM (poly 0x1021, init 0), bit by bit: only used while the batches
// are being built, never on the hot path.
ushort crc16(const(char)[] s)
{
    ushort crc = 0;
    foreach (ch; s)
    {
        crc ^= cast(ushort)(cast(ubyte) ch << 8);
        foreach (_; 0 .. 8)
            crc = cast(ushort)((crc & 0x8000) ? (crc << 1) ^ 0x1021 : crc << 1);
    }
    return crc;
}

// The part of the key that is hashed: the text between the first '{' and the
// next '}' when that text is not empty, else the whole key.
const(char)[] hashPart(const(char)[] key)
{
    foreach (i, ch; key)
        if (ch == '{')
        {
            foreach (j; i + 1 .. key.length)
                if (key[j] == '}')
                    return j > i + 1 ? key[i + 1 .. j] : key;
            break;
        }
    return key;
}

int shardOfKeyNo(long k)
{
    char[32] kb;
    immutable kn = snprintf(kb.ptr, kb.length, "key:%012lld", k);
    immutable slot = crc16(hashPart(kb[0 .. kn])) & 16_383;
    immutable per = 16_384 / cfg.shards;
    immutable s = slot / per;
    return s >= cfg.shards ? cfg.shards - 1 : s;
}

// `shard` < 0: any key. Otherwise only keys that shard owns (rejection
// sampling), and `n` batches instead of NBATCH so that a slot-aware client
// keeps the same total batch memory and key coverage as a plain one.
ubyte[][] buildBatches(ulong seed, int shard = -1, int n = NBATCH)
{
    auto val = new char[cfg.datasize];
    val[] = 'x';
    ubyte[][] bs = new ubyte[][n];
    ulong s = seed | 1;
    foreach (ref b; bs)
        foreach (i; 0 .. cfg.pipeline)
        {
            long k = cast(long)(xorshift(s) % cast(ulong) cfg.keyspace);
            while (shard >= 0 && shardOfKeyNo(k) != shard)
                k = cast(long)(xorshift(s) % cast(ulong) cfg.keyspace);
            // mix = 1 SET per 10 GETs
            const c = cfg.cmd == "mix" ? (xorshift(s) % 10 == 0 ? "set" : "get") : cfg.cmd;
            oneCmd(b, c, k, val);
        }
    return bs;
}

// --- reply counting ---------------------------------------------------------

// `need` = values still owed by the current top-level reply. An array of n
// owes n more (net n-1 for the header itself), a scalar settles one.
struct Parser
{
    int st;        // 0 type byte, 1 skip line, 2 number line, 3 skip bulk body
    char kind;
    long num;
    bool neg;
    long skip;
    long need;

    // Returns the number of complete top-level replies in buf.
    int feed(const(ubyte)[] buf)
    {
        int done;
        size_t i;
        while (i < buf.length)
        {
            final switch (st)
            {
            case 0:
                kind = cast(char) buf[i++];
                if (need == 0)
                    need = 1;
                if (kind == '$' || kind == '*' || kind == '%' || kind == '~' || kind == '=')
                { st = 2; num = 0; neg = false; }
                else
                {
                    if (kind == '-')
                        atomicOp!"+="(gErrors, 1);
                    st = 1;
                }
                break;
            case 1:
                // skip to '\n'
                while (i < buf.length && buf[i] != '\n') ++i;
                if (i < buf.length)
                {
                    ++i; st = 0;
                    if (--need == 0) ++done;
                }
                break;
            case 2:
                while (i < buf.length && buf[i] != '\n')
                {
                    immutable c = buf[i++];
                    if (c == '-') neg = true;
                    else if (c >= '0' && c <= '9') num = num * 10 + (c - '0');
                }
                if (i < buf.length)
                {
                    ++i;
                    if (neg) num = -1;
                    if (kind == '*' || kind == '~')
                    {
                        st = 0;
                        need += (num > 0 ? num : 0) - 1;
                        if (need == 0) ++done;
                    }
                    else if (kind == '%')
                    {
                        st = 0;
                        need += (num > 0 ? 2 * num : 0) - 1;
                        if (need == 0) ++done;
                    }
                    else if (num < 0)
                    {
                        st = 0;
                        if (--need == 0) ++done;
                    }
                    else { skip = num + 2; st = 3; }
                }
                break;
            case 3:
                immutable take = (buf.length - i) < skip ? buf.length - i : cast(size_t) skip;
                i += take;
                skip -= take;
                if (skip == 0)
                {
                    st = 0;
                    if (--need == 0) ++done;
                }
                break;
            }
        }
        return done;
    }
}

// --- connections ------------------------------------------------------------

struct Conn
{
    int fd;
    const(ubyte)[] out_;  // current batch
    size_t sent;
    int pending;
    uint next;
    Parser p;
    ubyte[][] bs; // the batches this connection cycles through
}

// Connect to `port`; with `probe`, a refused connection returns -1 instead of
// ending the program.
int dial(ushort port = cfg.port, bool probe = false)
{
    if (cfg.unixPath.length)
    {
        import core.sys.posix.sys.un : sockaddr_un;

        immutable ufd = socket(AF_UNIX, SOCK_STREAM, 0);
        if (ufd < 0) { fprintf(stderr, "socket failed\n"); exit(1); }
        sockaddr_un u;
        u.sun_family = AF_UNIX;
        foreach (i, ch; cfg.unixPath)
            u.sun_path[i] = cast(byte) ch;
        if (connect(ufd, cast(sockaddr*)&u, u.sizeof) != 0)
        { fprintf(stderr, "connect failed errno=%d\n", errno); exit(1); }
        fcntl(ufd, F_SETFL, fcntl(ufd, F_GETFL) | O_NONBLOCK);
        return ufd;
    }
    immutable fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { fprintf(stderr, "socket failed\n"); exit(1); }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, one.sizeof);
    sockaddr_in a;
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    inet_pton(AF_INET, cfg.host.toStringz, &a.sin_addr);
    if (connect(fd, cast(sockaddr*)&a, a.sizeof) != 0)
    {
        if (probe) { close(fd); return -1; }
        fprintf(stderr, "connect failed errno=%d\n", errno); exit(1);
    }
    fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
    return fd;
}

void pin(int cpu)
{
    cpu_set_t set;
    CPU_SET(cpu, &set);
    sched_setaffinity(0, set.sizeof, &set);
}

// Push as much of the current batch as the socket takes; true = fully sent.
bool flush(ref Conn c, int ep)
{
    while (c.sent < c.out_.length)
    {
        immutable n = write(c.fd, c.out_.ptr + c.sent, c.out_.length - c.sent);
        if (n > 0) { c.sent += n; continue; }
        if (n < 0 && (errno == EAGAIN || errno == EINTR))
        {
            epoll_event ev;
            ev.events = EPOLLIN | EPOLLOUT;
            ev.data.ptr = &c;
            epoll_ctl(ep, EPOLL_CTL_MOD, c.fd, &ev);
            return false;
        }
        fprintf(stderr, "write failed errno=%d\n", errno);
        exit(1);
    }
    return true;
}

void startBatch(ref Conn c, int ep)
{
    c.out_ = c.bs[c.next++ % c.bs.length];
    c.sent = 0;
    c.pending = cfg.pipeline;
    flush(c, ep);
}

void worker(int tid)
{
    if (cfg.cpus.length)
        pin(cfg.cpus[tid % cfg.cpus.length]);
    immutable seed = 0x9E3779B97F4A7C15UL * (tid + 1);
    // plain: one batch set for every connection. Slot-aware: one set per
    // shard, and connection i talks only to shard (tid * conns + i) % shards.
    ubyte[][][] perShard;
    if (cfg.shardBase)
    {
        immutable per = NBATCH / cfg.shards > 0 ? NBATCH / cfg.shards : 1;
        foreach (sh; 0 .. cfg.shards)
            perShard ~= buildBatches(seed + sh, sh, per);
    }
    else
        perShard ~= buildBatches(seed);
    immutable ep = epoll_create1(0);
    auto conns = new Conn[cfg.conns];
    foreach (i, ref c; conns)
    {
        immutable sh = cfg.shardBase ? cast(int)((tid * cfg.conns + i) % cfg.shards) : 0;
        c.fd = cfg.shardBase ? dial(cast(ushort)(cfg.shardBase + sh)) : dial();
        c.bs = perShard[sh];
        c.next = cast(uint)(i * 7);
        epoll_event ev;
        ev.events = EPOLLIN;
        ev.data.ptr = &c;
        epoll_ctl(ep, EPOLL_CTL_ADD, c.fd, &ev);
    }
    foreach (ref c; conns)
        startBatch(c, ep);

    ubyte[] rb = new ubyte[256 * 1024];
    epoll_event[128] evs;
    ulong local;
    while (!atomicLoad!(MemoryOrder.raw)(gStop))
    {
        immutable n = epoll_wait(ep, evs.ptr, evs.length, 100);
        foreach (k; 0 .. n)
        {
            auto c = cast(Conn*) evs[k].data.ptr;
            if (evs[k].events & EPOLLOUT)
            {
                if (flush(*c, ep))
                {
                    epoll_event ev;
                    ev.events = EPOLLIN;
                    ev.data.ptr = c;
                    epoll_ctl(ep, EPOLL_CTL_MOD, c.fd, &ev);
                }
            }
            if (evs[k].events & (EPOLLIN | EPOLLHUP | EPOLLERR))
            {
                for (;;)
                {
                    immutable r = read(c.fd, rb.ptr, rb.length);
                    if (r > 0)
                    {
                        immutable d = c.p.feed(rb[0 .. r]);
                        c.pending -= d;
                        local += d;
                        if (r < rb.length)
                            break;
                        continue;
                    }
                    if (r == 0) { fprintf(stderr, "server closed the connection\n"); exit(1); }
                    if (errno == EAGAIN || errno == EINTR) break;
                    fprintf(stderr, "read failed errno=%d\n", errno);
                    exit(1);
                }
                if (c.pending <= 0)
                    startBatch(*c, ep);
            }
        }
        atomicStore!(MemoryOrder.raw)(gCount[tid].n, local);
    }
    foreach (ref c; conns)
        close(c.fd);
    close(ep);
}

// --- populate ---------------------------------------------------------------

void populate()
{
    immutable fd = dial();
    fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) & ~O_NONBLOCK);
    auto val = new char[cfg.datasize];
    val[] = 'x';
    enum CHUNK = 1000;
    Parser p;
    ubyte[] rb = new ubyte[64 * 1024];
    ubyte[] o;
    for (long base = 0; base < cfg.keyspace; base += CHUNK)
    {
        o.length = 0;
        immutable end = base + CHUNK < cfg.keyspace ? base + CHUNK : cfg.keyspace;
        foreach (k; base .. end)
            oneCmd(o, "set", k, val);
        size_t s;
        while (s < o.length)
        {
            immutable n = write(fd, o.ptr + s, o.length - s);
            if (n <= 0) { fprintf(stderr, "populate write failed\n"); exit(1); }
            s += n;
        }
        long want = end - base;
        while (want > 0)
        {
            immutable r = read(fd, rb.ptr, rb.length);
            if (r <= 0) { fprintf(stderr, "populate read failed\n"); exit(1); }
            want -= p.feed(rb[0 .. r]);
        }
    }
    close(fd);
}

// --- main -------------------------------------------------------------------

int[] parseCpus(string s)
{
    int[] r;
    foreach (part; s.split(","))
    {
        auto ab = part.split("-");
        immutable a = ab[0].to!int, b = ab.length > 1 ? ab[1].to!int : a;
        foreach (c; a .. b + 1)
            r ~= c;
    }
    return r;
}

int main(string[] args)
{
    for (size_t i = 1; i < args.length; ++i)
    {
        string v() { if (i + 1 >= args.length) { fprintf(stderr, "missing value\n"); exit(2); } return args[++i]; }
        switch (args[i])
        {
        case "-h": cfg.host = v(); break;
        case "-p": cfg.port = v().to!ushort; break;
        case "-S": cfg.unixPath = v(); break;
        case "-t": cfg.threads = v().to!int; break;
        case "-c": cfg.conns = v().to!int; break;
        case "-P": cfg.pipeline = v().to!int; break;
        case "-r": cfg.keyspace = v().to!long; break;
        case "-d": cfg.datasize = v().to!int; break;
        case "-s": cfg.seconds = v().to!int; break;
        case "--cmd": cfg.cmd = v(); break;
        case "--warmup": cfg.warmup = v().to!int; break;
        case "--cpus": cfg.cpus = parseCpus(v()); break;
        case "--populate": cfg.populate = true; break;
        case "--shard-base": cfg.shardBase = v().to!ushort; break;
        default: fprintf(stderr, "unknown arg %s\n", args[i].toStringz); return 2;
        }
    }
    if (cfg.populate)
    {
        auto sw = StopWatch(AutoStart.yes);
        populate();
        printf("populated %lld keys in %.2fs\n", cfg.keyspace, sw.peek.total!"msecs" / 1000.0);
    }

    if (cfg.seconds <= 0)
        return 0; // -s 0: populate only

    if (cfg.shardBase)
    {
        // one port per shard, contiguous from the base: count them
        int n;
        for (;; ++n)
        {
            immutable fd = dial(cast(ushort)(cfg.shardBase + n), true);
            if (fd < 0)
                break;
            close(fd);
        }
        if (n == 0) { fprintf(stderr, "no shard port answers at %d\n", cast(int) cfg.shardBase); return 1; }
        cfg.shards = n;
        printf("slot-aware: %d shard port(s) from %d\n", n, cast(int) cfg.shardBase);
    }

    gCount = new Counter[cfg.threads];
    Thread[] ts;
    // A D closure in a loop shares ONE frame: every thread would see the last
    // tid. Build each delegate in its own frame.
    static Thread spawn(int tid) { return new Thread(() { worker(tid); }).start(); }
    foreach (t; 0 .. cfg.threads)
        ts ~= spawn(t);

    ulong sum()
    {
        ulong s;
        foreach (ref c; gCount)
            s += atomicLoad!(MemoryOrder.raw)(c.n);
        return s;
    }

    Thread.sleep((cfg.warmup * 1000).msecs);
    double[] rates;
    auto sw = StopWatch(AutoStart.yes);
    ulong prev = sum();
    immutable first = prev;
    long prevUs = 0;
    foreach (sec; 0 .. cfg.seconds)
    {
        Thread.sleep(1000.msecs);
        immutable now = sum();
        immutable us = sw.peek.total!"usecs";
        immutable rate = (now - prev) * 1e6 / (us - prevUs);
        rates ~= rate;
        printf("  %2d s  %10.0f ops/s\n", sec + 1, rate);
        prev = now;
        prevUs = us;
    }
    immutable total = (prev - first) * 1e6 / prevUs;
    atomicStore(gStop, true);
    foreach (t; ts)
        t.join();
    sort(rates);
    printf("respload %s t=%d c=%d P=%d r=%lld: avg %.0f  median %.0f  max %.0f ops/s  errors %llu\n",
        cfg.cmd.toStringz, cfg.threads, cfg.conns, cfg.pipeline, cfg.keyspace,
        total, rates[$ / 2], rates[$ - 1], atomicLoad(gErrors));
    return 0;
}
