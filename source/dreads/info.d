/// What INFO tells of the process as a whole, the choice of its sections, and what is counted for it
/// that nothing else needs.
module dreads.info;

import core.atomic : atomicLoad, MemoryOrder;
import core.stdc.stdio : snprintf;
import dreads.mem : ByteBuffer;

/// Of the replication, for INFO, ROLE and HELLO. `host`: where the leader is, if it is another and known.
public struct Role
{
    bool replica;
    bool linked; // a replica: there is a leader
    uint replicas; // of a leader: those that answer it
    const(char)[] host;
}

public __gshared Role function() @nogc nothrow gRoleHook;

public Role myRole() @nogc nothrow
{
    return gRoleHook is null ? Role.init : gRoleHook();
}

private __gshared long gStartMs;
private __gshared char[40] gRunId = '0';

/// Since when it runs.
public long infoStarted() @nogc nothrow @trusted
{
    return gStartMs;
}

/// The server starts now.
public void infoStart(long nowMs) nothrow @trusted
{
    import std.random : unpredictableSeed;

    gStartMs = nowMs;
    try
        foreach (ref c; gRunId)
            c = "0123456789abcdef"[unpredictableSeed % 16];
    catch (Exception)
    {
    }
}

// Of this thread, as its counters are.
private ulong tCalls, tPeak;
private uint tPerSec;

/// Each second, on every thread that serves.
public void infoTick() @nogc nothrow
{
    immutable n = callsSoFar();
    tPerSec = cast(uint)(n >= tCalls ? n - tCalls : n); // (less: CONFIG RESETSTAT)
    tCalls = n;
    cast(void) peak();
}

private ulong callsSoFar() @nogc nothrow
{
    import dreads.stats : gCmdStats;

    ulong n;
    foreach (ref s; gCmdStats)
        n += s.calls;
    return n;
}

private ulong peak() @nogc nothrow
{
    import dreads.mem : usedMemory;

    immutable now = usedMemory();
    if (now > tPeak)
        tPeak = now;
    return tPeak;
}

private void line(Args...)(ref ByteBuffer o, const(char)* fmt, Args args) @nogc nothrow @trusted
{
    char[256] b = void;
    immutable n = snprintf(b.ptr, b.length, fmt, args);
    if (n > 0)
        o.append(b[0 .. n < b.length ? n : b.length - 1]);
}

/// 1.50K, 2.00M: as Redis writes them.
public const(char)[] human(ulong n, return scope char[] b) @nogc nothrow @trusted
{
    int w;
    if (n < 1024)
        w = snprintf(b.ptr, b.length, "%lluB", n);
    else
    {
        static immutable string units = "KMGTP";
        double v = n / 1024.0;
        size_t u;
        for (; v >= 1024 && u + 1 < units.length; u++)
            v /= 1024;
        w = snprintf(b.ptr, b.length, "%.2f%c", v, units[u]);
    }
    return b[0 .. w];
}

/// `name:bytes` and `name_human:...`
public void putBytes(ref ByteBuffer o, scope const(char)* name, ulong n) @nogc nothrow @trusted
{
    char[24] h = void;
    auto t = human(n, h[]);
    line(o, "%s:%llu\r\n%s_human:%.*s\r\n", name, n, name, cast(int) t.length, t.ptr);
}

public void putServer(ref ByteBuffer o, long nowMs) @nogc nothrow @trusted
{
    import dreads.config : gConfig;

    o.append(gConfig.clusterEnabled ? "redis_mode:cluster\r\n" : "redis_mode:standalone\r\n");
    int pid;
    version (Posix)
    {
        import core.sys.posix.sys.utsname : uname, utsname;
        import core.sys.posix.unistd : getpid;

        utsname u;
        if (uname(&u) == 0)
            line(o, "os:%.60s %.60s %.60s\r\n", u.sysname.ptr, u.release.ptr, u.machine.ptr);
        pid = getpid();
    }
    else version (Windows)
    {
        import core.sys.windows.winbase : GetCurrentProcessId;

        o.append("os:Windows\r\n");
        pid = GetCurrentProcessId();
    }
    immutable up = nowMs > gStartMs ? (nowMs - gStartMs) / 1000 : 0;
    line(o, "arch_bits:%d\r\nprocess_id:%d\r\nrun_id:%.40s\r\ntcp_port:%u\r\nserver_time_usec:%lld\r\n"
            ~ "uptime_in_seconds:%lld\r\nuptime_in_days:%lld\r\n",
            cast(int)(size_t.sizeof * 8), pid, gRunId.ptr, cast(uint) gConfig.port, nowMs * 1000, up, up / 86_400);
}

/// Bytes of the process in memory, and of the machine's; 0: not known here.
private void rss(out ulong mine, out ulong all) @nogc nothrow @trusted
{
    version (linux)
    {
        import core.stdc.stdio : fclose, fopen, fscanf;
        import core.sys.posix.unistd : sysconf, _SC_PAGESIZE, _SC_PHYS_PAGES;

        immutable page = sysconf(_SC_PAGESIZE);
        all = cast(ulong) sysconf(_SC_PHYS_PAGES) * page;
        if (auto f = fopen("/proc/self/statm", "r"))
        {
            ulong total, resident;
            if (fscanf(f, "%llu %llu", &total, &resident) == 2)
                mine = resident * page;
            fclose(f);
        }
    }
}

/// With `used` bytes of data (see infoMerge: of all the shards), `most` at the most.
public void putMemory(ref ByteBuffer o, ulong used, ulong most) @nogc nothrow @trusted
{
    import dreads.config : gConfig;

    ulong mine, all;
    rss(mine, all);
    putBytes(o, "used_memory", used);
    if (mine)
        putBytes(o, "used_memory_rss", mine);
    putBytes(o, "used_memory_peak", most);
    line(o, "used_memory_peak_perc:%.2f%%\r\n", most ? used * 100.0 / most : 100.0);
    if (all)
        putBytes(o, "total_system_memory", all);
    putBytes(o, "maxmemory", gConfig.maxmemory);
    if (mine)
        line(o, "mem_fragmentation_ratio:%.2f\r\n", used ? cast(double) mine / used : 0.0);
}

public ulong memoryPeak() @nogc nothrow
{
    return peak();
}

public void putStats(ref ByteBuffer o) @nogc nothrow
{
    import dreads.limits : gConnectionsCame;
    import dreads.obj : gKeysFound, gKeysMissed;

    line(o, "total_connections_received:%llu\r\ntotal_commands_processed:%llu\r\ninstantaneous_ops_per_sec:%u\r\n"
            ~ "keyspace_hits:%llu\r\nkeyspace_misses:%llu\r\n",
            atomicLoad!(MemoryOrder.raw)(gConnectionsCame), callsSoFar(), tPerSec, gKeysFound, gKeysMissed);
}

public void resetInfoStats() @nogc nothrow
{
    import core.atomic : atomicStore;
    import dreads.limits : gConnectionsCame;
    import dreads.obj : gKeysFound, gKeysMissed;

    atomicStore(gConnectionsCame, 0UL);
    gKeysFound = gKeysMissed = 0;
    tPeak = 0;
}

public void putReplication(ref ByteBuffer o) @nogc nothrow @trusted
{
    auto r = myRole();
    o.append("# Replication\r\n");
    if (r.replica)
    {
        line(o, "role:slave\r\nmaster_host:%.*s\r\nmaster_link_status:%s\r\nslave_read_only:1\r\n",
                cast(int) r.host.length, r.host.ptr, r.linked ? "up".ptr : "down".ptr);
        o.append("connected_slaves:0\r\n");
    }
    else
        line(o, "role:master\r\nconnected_slaves:%u\r\n", r.replicas);
}

public void putCpu(ref ByteBuffer o) @nogc nothrow @trusted
{
    version (Posix)
    {
        import core.sys.posix.sys.resource : getrusage, rusage, RUSAGE_CHILDREN, RUSAGE_SELF;

        rusage a, b;
        if (getrusage(RUSAGE_SELF, &a) != 0 || getrusage(RUSAGE_CHILDREN, &b) != 0)
            return;
        o.append("# CPU\r\n");
        line(o, "used_cpu_sys:%lld.%06ld\r\nused_cpu_user:%lld.%06ld\r\n"
                ~ "used_cpu_sys_children:%lld.%06ld\r\nused_cpu_user_children:%lld.%06ld\r\n",
                cast(long) a.ru_stime.tv_sec, cast(long) a.ru_stime.tv_usec, cast(long) a.ru_utime.tv_sec,
                cast(long) a.ru_utime.tv_usec, cast(long) b.ru_stime.tv_sec, cast(long) b.ru_stime.tv_usec,
                cast(long) b.ru_utime.tv_sec, cast(long) b.ru_utime.tv_usec);
    }
}

private bool same(scope const(char)[] a, scope const(char)[] lower) @nogc nothrow pure
{
    if (a.length != lower.length)
        return false;
    foreach (i, c; a)
        if ((c >= 'A' && c <= 'Z' ? c + 32 : c) != lower[i])
            return false;
    return true;
}

/// Is `section` (in small letters) wanted by INFO's words? `asked(i)`: the i-th of `n`.
public bool wanted(scope const(char)[] section, size_t n, scope const(char)[] delegate(size_t) @nogc nothrow asked) @nogc nothrow
{
    immutable extra = section == "commandstats"; // not of those one gets without asking
    if (n == 0)
        return !extra;
    foreach (i; 0 .. n)
    {
        auto a = asked(i);
        if (same(a, section) || same(a, "all") || same(a, "everything") || (!extra && same(a, "default")))
            return true;
    }
    return false;
}

/// Leaves in `o`, from `at` on, only the sections that are wanted, with an empty line between them.
public void onlyWanted(ref ByteBuffer o, size_t at, size_t n, scope const(char)[] delegate(size_t) @nogc nothrow asked) @nogc nothrow @trusted
{
    static ByteBuffer all; // TLS
    all.clear();
    all.append(o.data[at .. $]);
    o.truncate(at);
    auto t = cast(const(char)[]) all.data;
    while (t.length)
    {
        size_t e = 1; // where the next section begins
        while (e < t.length && !(t[e] == '#' && t[e - 1] == '\n'))
            e++;
        size_t w = 2;
        while (w < e && t[w] != '\r')
            w++;
        char[24] name = void;
        immutable len = w - 2 < name.length ? w - 2 : name.length;
        foreach (i, c; t[2 .. 2 + len])
            name[i] = c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c;
        if (wanted(name[0 .. len], n, asked))
        {
            if (o.length > at)
                o.append("\r\n");
            o.append(t[0 .. e]);
        }
        t = t[e .. $];
    }
}

unittest
{
    char[24] b;
    assert(human(5, b[]) == "5B" && human(1536, b[]) == "1.50K" && human(3 << 20, b[]) == "3.00M");
    ByteBuffer o;
    o.append("x# Server\r\na:1\r\n# Commandstats\r\nc:#1\r\n# CPU\r\nd:1\r\n");
    auto was = (cast(const(char)[]) o.data).idup;
    static immutable words = ["CPU", "nosuch"];
    onlyWanted(o, 1, 0, (i) => "");
    assert(o.data == "x# Server\r\na:1\r\n\r\n# CPU\r\nd:1\r\n");
    o.clear();
    o.append(was);
    onlyWanted(o, 1, 2, (i) => words[i]);
    assert(o.data == "x# CPU\r\nd:1\r\n");
}
