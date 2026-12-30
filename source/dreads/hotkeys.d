/// HOTKEYS: which keys take the most time and the most traffic, while somebody asks for it. Nothing is
/// counted before START: then every command is timed (as for SLOWLOG with a limit under 1 ms), and told here
/// once, on the thread that has its keys. Each thread counts on its own; GET puts the counts together.
///
/// A thread remembers PLACES keys. When there are more, the one with the least gives its place to the new
/// one, which goes on from that count (the "space saving" way): whoever has more than 1/PLACES of the whole
/// is surely among them. What a key took over is not said to be its own.
module dreads.hotkeys;

import core.stdc.stdlib : calloc, free, malloc;
import core.sync.mutex : Mutex;
import dreads.mem : ByteBuffer;
import dreads.resp : RVal;
import dreads.slots : keyToSlot, SLOTS;

private enum PLACES = 4096;
private enum THREADS = 64;
private enum MAX_KEYS = 64; // COUNT

/// How a session was asked for.
private struct Asked
{
    bool cpu, net, someSlots;
    int count = 10, sample = 1;
    long seconds;
    ulong[SLOTS / 64] slots;
}

private bool has(ref const Asked a, uint slot) nothrow @nogc @safe
{
    return (a.slots[slot / 64] >> (slot % 64) & 1) != 0;
}

/// The keys that weigh the most.
private struct Top
{
    static struct Entry
    {
        char* key;
        size_t len, hash;
        ulong weight, taken; // taken: what it had already when it took the place
        uint at; // in `heap`
    }

    Entry* entries;
    uint* heap; // the entries, none lighter than the one it is under
    uint* table; // 1 + the entry, 0: free
    uint length;
    enum TABLE = PLACES * 2;

    void clear() nothrow @nogc @trusted
    {
        foreach (i; 0 .. length)
            free(entries[i].key);
        free(entries);
        free(heap);
        free(table);
        this = Top.init;
    }

    private bool ready() nothrow @nogc @trusted
    {
        if (entries !is null)
            return true;
        entries = cast(Entry*) calloc(PLACES, Entry.sizeof);
        heap = cast(uint*) calloc(PLACES, uint.sizeof);
        table = cast(uint*) calloc(TABLE, uint.sizeof);
        if (entries !is null && heap !is null && table !is null)
            return true;
        clear();
        return false;
    }

    void add(scope const(char)[] key, size_t hash, ulong weight) nothrow @nogc @trusted
    {
        if (!ready())
            return;
        size_t t = hash % TABLE;
        for (; table[t]; t = (t + 1) % TABLE)
        {
            auto e = &entries[table[t] - 1];
            if (e.hash == hash && e.key[0 .. e.len] == key)
            {
                e.weight += weight;
                return sink(e.at);
            }
        }
        auto copy = cast(char*) malloc(key.length + 1);
        if (copy is null)
            return;
        copy[0 .. key.length] = key[];
        if (length < PLACES)
        {
            immutable n = length++;
            entries[n] = Entry(copy, key.length, hash, weight, 0, n);
            heap[n] = n;
            table[t] = n + 1;
            return rise(n);
        }
        immutable n = heap[0];
        auto e = &entries[n];
        forget(n);
        free(e.key);
        immutable had = e.weight;
        *e = Entry(copy, key.length, hash, had + weight, had, 0);
        t = hash % TABLE; // (what was behind the one that left may have moved)
        while (table[t])
            t = (t + 1) % TABLE;
        table[t] = n + 1;
        sink(0);
    }

    private void forget(uint n) nothrow @nogc @trusted
    {
        size_t t = entries[n].hash % TABLE;
        while (table[t] != n + 1)
            t = (t + 1) % TABLE;
        // no gap may stay before one that was put behind it
        for (size_t next = (t + 1) % TABLE; table[next]; next = (next + 1) % TABLE)
        {
            immutable home = entries[table[next] - 1].hash % TABLE;
            if ((next + TABLE - home) % TABLE >= (next + TABLE - t) % TABLE)
            {
                table[t] = table[next];
                t = next;
            }
        }
        table[t] = 0;
    }

    private void put(uint at, uint n) nothrow @nogc @trusted
    {
        heap[at] = n;
        entries[n].at = at;
    }

    private void rise(uint at) nothrow @nogc @trusted
    {
        immutable n = heap[at];
        while (at > 0 && entries[heap[(at - 1) / 2]].weight > entries[n].weight)
        {
            put(at, heap[(at - 1) / 2]);
            at = (at - 1) / 2;
        }
        put(at, n);
    }

    private void sink(uint at) nothrow @nogc @trusted
    {
        immutable n = heap[at];
        for (uint c = at * 2 + 1; c < length; c = at * 2 + 1)
        {
            if (c + 1 < length && entries[heap[c + 1]].weight < entries[heap[c]].weight)
                c++;
            if (entries[heap[c]].weight >= entries[n].weight)
                break;
            put(at, heap[c]);
            at = c;
        }
        put(at, n);
    }
}

/// What a thread has counted. Its lock is taken by another thread for START, GET and RESET only.
private struct Counts
{
    Mutex lock;
    Top cpu, net;
    ulong[3] ticks, bytes; // of all commands with keys, of those in the slots, of those looked at
    ulong netOfKeys;

    void clear() nothrow @nogc @trusted
    {
        cpu.clear();
        net.clear();
        ticks[] = 0;
        bytes[] = 0;
        netOfKeys = 0;
    }
}

private __gshared Counts[THREADS] gCounts;
private shared uint gThreads;
private uint tMine = uint.max; // TLS
private ulong tRandom; // TLS

/// Above 0 while a command runs others: they are parts of it. TLS
public int tPartOf;

/// Whether commands are to be told.
public __gshared bool gHotKeys;
private __gshared ulong gUntil; // ticks

private __gshared Mutex gLock; // over what follows
private __gshared Asked gAsked;
private __gshared bool gAny; // there is a session, going on or over
private __gshared long gFrom, gTo; // ms; gTo: 0 while it goes on
private __gshared long[2] gCpuFrom, gCpu; // ms in the process and in the system

/// Once, before the first client.
public void hotkeysStart() nothrow @trusted
{
    foreach (ref c; gCounts)
        c.lock = new Mutex;
    gLock = new Mutex;
}

private long nowMs() nothrow @nogc @trusted
{
    import dreads.stream : nowMs;

    return nowMs();
}

private long[2] cpuMs() nothrow @nogc @trusted
{
    version (Posix)
    {
        import core.sys.posix.sys.resource : getrusage, rusage, RUSAGE_SELF;

        rusage r;
        if (getrusage(RUSAGE_SELF, &r) == 0)
            return [r.ru_utime.tv_sec * 1000L + r.ru_utime.tv_usec / 1000, r.ru_stime.tv_sec * 1000L + r.ru_stime.tv_usec / 1000];
    }
    return [0, 0];
}

/// `cmd`, a command that took so many ticks and was answered with so many bytes.
public void hotkeysNote(scope const(RVal)[] cmd, ulong took, size_t answered) nothrow @nogc @trusted
{
    import core.atomic : atomicOp;
    import dreads.aclcat : CMD_NAME_MAX;
    import dreads.cmdinfo : eachKey;
    import dreads.slowlog : ticks;

    if (!gHotKeys || tPartOf || ticks() > gUntil || cmd.length < 2 || cmd[0].str.length > CMD_NAME_MAX)
        return;
    char[CMD_NAME_MAX] room = void;
    foreach (i, ch; cmd[0].str)
        room[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    auto name = cast(const(char)[]) room[0 .. cmd[0].str.length];
    size_t keys;
    uint slot;
    eachKey(name, cmd, (scope const(char)[] key, bool r, bool w) {
        if (keys++ == 0 && gAsked.someSlots)
            slot = keyToSlot(key);
    });
    if (keys == 0)
        return;
    size_t bytes = answered + 3 + digits(cmd.length); // *N
    foreach (ref a; cmd)
        bytes += a.str.length + digits(a.str.length) + 5; // $N and what it is

    if (tMine == uint.max)
    {
        immutable n = atomicOp!"+="(gThreads, 1) - 1;
        tMine = n < THREADS ? n : THREADS - 1; // (the lock lets some share it)
        tRandom = ticks() | 1;
    }
    auto c = &gCounts[tMine];
    c.lock.lock_nothrow();
    scope (exit)
        c.lock.unlock_nothrow();
    if (!gHotKeys)
        return;
    c.ticks[0] += took;
    c.bytes[0] += bytes;
    if (gAsked.someSlots && !gAsked.has(slot))
        return;
    c.ticks[1] += took;
    c.bytes[1] += bytes;
    if (gAsked.sample > 1)
    {
        tRandom ^= tRandom << 13;
        tRandom ^= tRandom >> 7;
        tRandom ^= tRandom << 17;
        if (tRandom % gAsked.sample)
            return;
    }
    c.ticks[2] += took;
    c.bytes[2] += bytes;
    c.netOfKeys += bytes / keys * keys;
    eachKey(name, cmd, (scope const(char)[] key, bool r, bool w) {
        immutable hash = hashOf(key, cast(size_t) gFrom);
        if (gAsked.cpu)
            c.cpu.add(key, hash, took / keys);
        if (gAsked.net)
            c.net.add(key, hash, bytes / keys);
    });
}

private uint digits(size_t n) nothrow @nogc @safe pure
{
    uint d = 1;
    for (; n > 9; n /= 10)
        d++;
    return d;
}

/// (under the lock) At `to` the session is over.
private void finish(long to) nothrow @nogc @trusted
{
    gHotKeys = false;
    gTo = to;
    immutable now = cpuMs();
    gCpu = [now[0] - gCpuFrom[0], now[1] - gCpuFrom[1]];
}

/// Ends a session whose time is over; true if it did, and commands need not be timed any more.
public bool hotkeysTick() nothrow @trusted
{
    if (!gHotKeys)
        return false;
    gLock.lock_nothrow();
    scope (exit)
        gLock.unlock_nothrow();
    immutable end = gFrom + gAsked.seconds * 1000;
    if (!gHotKeys || gAsked.seconds == 0 || nowMs() < end)
        return false;
    finish(end);
    return true;
}

/// HOTKEYS, `args` after it. True: whether commands are to be timed has changed.
public bool hotkeysCommand(scope const(RVal)[] args, ref ByteBuffer o) nothrow @trusted
{
    import dreads.resp : repArrayHeader, repError, repNullBulk, repSimple, repUnknownSubcommand;
    import dreads.slowlog : ticks, ticksOf;
    import dreads.words : is_, wordOf;

    immutable over = hotkeysTick();
    auto word = wordOf(args[0].str);
    if (word.is_!"START")
    {
        Asked asked;
        if (!parse(args[1 .. $], asked, o))
            return over;
        gLock.lock_nothrow();
        scope (exit)
            gLock.unlock_nothrow();
        if (gHotKeys)
        {
            repError(o, "ERR hotkey tracking session already in progress");
            return over;
        }
        forgetCounts();
        gAsked = asked;
        gFrom = nowMs();
        gTo = 0;
        gCpuFrom = cpuMs();
        gUntil = asked.seconds ? ticks() + ticksOf(asked.seconds * 1_000_000) : ulong.max;
        gAny = gHotKeys = true;
        repSimple(o, "OK");
        return true;
    }
    if (args.length != 1)
        repUnknownSubcommand(o, "HOTKEYS", args[0].str);
    else if (word.is_!"STOP")
    {
        gLock.lock_nothrow();
        scope (exit)
            gLock.unlock_nothrow();
        if (!gHotKeys)
        {
            repNullBulk(o);
            return over;
        }
        finish(nowMs());
        repSimple(o, "OK");
        return true;
    }
    else if (word.is_!"RESET")
    {
        gLock.lock_nothrow();
        scope (exit)
            gLock.unlock_nothrow();
        if (gHotKeys)
            repError(o, "ERR hotkey tracking session in progress, stop tracking first");
        else
        {
            forgetCounts();
            gAny = false;
            repSimple(o, "OK");
        }
    }
    else if (word.is_!"GET")
        report(o);
    else if (word.is_!"HELP")
    {
        static immutable string[] lines = [
            "HOTKEYS <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "START METRICS n [CPU] [NET] [COUNT k] [DURATION seconds] [SAMPLE ratio] [SLOTS n slot ...]",
            "    Count from now on which keys take the most time (CPU) and the most traffic (NET).",
            "    COUNT: how many to tell, 10 if not given. DURATION: stop by itself. SAMPLE: look at one",
            "    command of so many. SLOTS: only the keys of these, in a cluster.",
            "STOP", "    Stop counting; GET goes on telling what there was.",
            "GET", "    What has been counted.",
            "RESET", "    Forget it. Only after STOP.",
            "HELP", "    Print this help."];
        repArrayHeader(o, lines.length);
        foreach (l; lines)
            repSimple(o, l);
    }
    else
        repUnknownSubcommand(o, "HOTKEYS", args[0].str);
    return over;
}

private void forgetCounts() nothrow @trusted
{
    foreach (ref c; gCounts)
    {
        c.lock.lock_nothrow();
        c.clear();
        c.lock.unlock_nothrow();
    }
}

private bool parse(scope const(RVal)[] args, ref Asked a, ref ByteBuffer o) nothrow @trusted
{
    import dreads.cluster : ownsSlot;
    import dreads.commands : parseLong;
    import dreads.config : gConfig;
    import dreads.resp : repError;
    import dreads.words : is_, wordOf;

    bool no(const(char)[] why)
    {
        repError(o, why);
        return false;
    }

    // a number from `lo` to `hi` behind word i
    bool number(size_t i, long lo, long hi, out long n)
    {
        return parseLong(args[i + 1].str, n) && n >= lo && n <= hi;
    }

    long n;
    if (args.length < 2 || !wordOf(args[0].str).is_!"METRICS")
        return no("ERR METRICS parameter is required");
    if (!number(0, 1, 2, n))
        return no("ERR METRICS count must be > 0 and <= 2");
    size_t i = 2;
    for (; i < args.length && i < 2 + n; i++)
    {
        auto w = wordOf(args[i].str);
        if (w.is_!"CPU")
        {
            if (a.cpu)
                return no("ERR METRICS CPU defined more than once!");
            a.cpu = true;
        }
        else if (w.is_!"NET")
        {
            if (a.net)
                return no("ERR METRICS NET defined more than once!");
            a.net = true;
        }
        else
            break;
    }
    if (i == 2)
        return no("ERR METRICS no valid metrics passed. Supported: CPU|NET");
    if (i != 2 + n)
        return no("ERR METRICS count does not match number of metric types provided");
    while (i < args.length)
    {
        auto w = wordOf(args[i].str);
        if (i + 1 >= args.length)
            return no("ERR syntax error");
        if (w.is_!"COUNT")
        {
            if (!number(i, 1, MAX_KEYS, n))
                return no("ERR COUNT must be between 1 and 64");
            a.count = cast(int) n;
        }
        else if (w.is_!"DURATION")
        {
            if (!number(i, 1, 1_000_000, n))
                return no("ERR DURATION must be between 1 and 1000000");
            a.seconds = n;
        }
        else if (w.is_!"SAMPLE")
        {
            if (!number(i, 1, int.max, n))
                return no("ERR SAMPLE ratio must be positive");
            a.sample = cast(int) n;
        }
        else if (w.is_!"SLOTS")
        {
            if (!gConfig.clusterEnabled)
                return no("ERR SLOTS parameter cannot be used in non-cluster mode");
            if (a.someSlots)
                return no("ERR syntax error");
            if (!number(i, 1, SLOTS, n))
                return no("ERR SLOTS count must be between 1 and 16384");
            if (args.length - i - 2 < n)
                return no("ERR not enough slot numbers provided");
            a.someSlots = true;
            foreach (ref s; args[i + 2 .. i + 2 + cast(size_t) n])
            {
                long slot;
                if (!parseLong(s.str, slot) || slot < 0 || slot >= SLOTS)
                    return no("ERR Invalid or out of range slot");
                if (!ownsSlot(cast(ushort) slot))
                {
                    import std.conv : to;

                    return no("ERR slot " ~ slot.to!string ~ " not handled by this node");
                }
                if (a.has(cast(uint) slot))
                    return no("ERR duplicate slot number");
                a.slots[cast(size_t) slot / 64] |= 1UL << (slot % 64);
            }
            i += cast(size_t) n;
        }
        else
            return no("ERR syntax error");
        i += 2;
    }
    return true;
}

private struct Weighed
{
    string key;
    ulong weight;
}

/// The heaviest keys of all threads.
private Weighed[] heaviest(bool cpu)(size_t most) nothrow
{
    import std.algorithm.sorting : sort;

    ulong[string] all; // (with threads instead of shards a key is in several)
    foreach (ref c; gCounts)
    {
        c.lock.lock_nothrow();
        scope (exit)
            c.lock.unlock_nothrow();
        auto t = cpu ? &c.cpu : &c.net;
        foreach (ref e; t.entries[0 .. t.length])
            all[e.key[0 .. e.len].idup] += e.weight - e.taken;
    }
    Weighed[] r;
    foreach (k, w; all)
        r ~= Weighed(k, w);
    try
        r.sort!((a, b) => a.weight != b.weight ? a.weight > b.weight : a.key < b.key);
    catch (Exception)
        return null;
    return r.length > most ? r[0 .. most] : r;
}

private void report(ref ByteBuffer o) nothrow @trusted
{
    import dreads.cluster : ownsSlot;
    import dreads.config : gConfig;
    import dreads.resp : repArrayHeader, repBulk, repInt, repMapHeader, repNullBulk;
    import dreads.slowlog : usOf;

    gLock.lock_nothrow();
    scope (exit)
        gLock.unlock_nothrow();
    if (!gAny)
        return repNullBulk(o);

    ulong[3] took, bytes;
    ulong netOfKeys;
    foreach (ref c; gCounts)
    {
        c.lock.lock_nothrow();
        took[] += c.ticks[];
        bytes[] += c.bytes[];
        netOfKeys += c.netOfKeys;
        c.lock.unlock_nothrow();
    }
    immutable some = gAsked.someSlots, sampled = some && gAsked.sample > 1;
    repArrayHeader(o, 1);
    repMapHeader(o, 7 + 2 * some + 2 * sampled + 3 * gAsked.cpu + 2 * gAsked.net);

    void field(string name, long v)
    {
        repBulk(o, name);
        repInt(o, v);
    }

    field("tracking-active", gHotKeys);
    field("sample-ratio", gAsked.sample);
    repBulk(o, "selected-slots");
    uint[2][] ranges;
    foreach (s; 0 .. SLOTS)
        if (some ? gAsked.has(s) : !gConfig.clusterEnabled || ownsSlot(cast(ushort) s))
        {
            if (ranges.length && ranges[$ - 1][1] + 1 == s)
                ranges[$ - 1][1] = s;
            else
                ranges ~= [s, s];
        }
    repArrayHeader(o, ranges.length);
    foreach (ref r; ranges)
    {
        repArrayHeader(o, r[0] == r[1] ? 1 : 2);
        repInt(o, r[0]);
        if (r[0] != r[1])
            repInt(o, r[1]);
    }
    if (sampled)
        field("sampled-commands-selected-slots-us", usOf(took[2]));
    if (some)
        field("all-commands-selected-slots-us", usOf(took[1]));
    field("all-commands-all-slots-us", usOf(took[0]));
    if (sampled)
        field("net-bytes-sampled-commands-selected-slots", bytes[2]);
    if (some)
        field("net-bytes-all-commands-selected-slots", bytes[1]);
    field("net-bytes-all-commands-all-slots", bytes[0]);
    field("collection-start-time-unix-ms", gFrom);
    field("collection-duration-ms", (gHotKeys ? nowMs() : gTo) - gFrom);
    if (gAsked.cpu)
    {
        immutable now = cpuMs();
        field("total-cpu-time-user-ms", gHotKeys ? now[0] - gCpuFrom[0] : gCpu[0]);
        field("total-cpu-time-sys-ms", gHotKeys ? now[1] - gCpuFrom[1] : gCpu[1]);
    }
    if (gAsked.net)
        field("total-net-bytes", netOfKeys);

    void keys(string name, Weighed[] top, bool time)
    {
        size_t n;
        foreach (ref k; top)
        {
            if (time)
                k.weight = usOf(k.weight);
            n += k.weight != 0; // (they are in order)
        }
        repBulk(o, name);
        repArrayHeader(o, n * 2);
        foreach (ref k; top[0 .. n])
        {
            repBulk(o, k.key);
            repInt(o, k.weight);
        }
    }

    if (gAsked.cpu)
        keys("by-cpu-time-us", heaviest!true(gAsked.count), true);
    if (gAsked.net)
        keys("by-net-bytes", heaviest!false(gAsked.count), false);
}

unittest
{
    import std.conv : to;

    // few keys: exact, whatever their order
    Top t;
    foreach (round; 0 .. 50)
        foreach (k; 0 .. 100)
            t.add(k.to!string, hashOf(k.to!string), k + 1);
    assert(t.length == 100);
    ulong[string] seen;
    foreach (ref e; t.entries[0 .. t.length])
        seen[e.key[0 .. e.len].idup] = e.weight - e.taken;
    foreach (k; 0 .. 100)
        assert(seen[k.to!string] == 50 * (k + 1));
    t.clear();

    // more than there are places for: the heavy ones stay, nothing is said to be more than it is
    ulong[string] truth;
    uint rnd = 1;
    foreach (i; 0 .. 200_000)
    {
        rnd = rnd * 1_103_515_245 + 12_345;
        immutable r = rnd >> 8;
        auto k = (r % 4 == 0 ? r / 4 % 10 : 100 + r / 4 % 50_000).to!string;
        t.add(k, hashOf(k), 1 + r % 3);
        truth[k] += 1 + r % 3;
    }
    assert(t.length == PLACES);
    foreach (i; 1 .. t.length)
        assert(t.entries[t.heap[(i - 1) / 2]].weight <= t.entries[t.heap[i]].weight);
    size_t heavy;
    foreach (i, ref e; t.entries[0 .. t.length])
    {
        auto k = e.key[0 .. e.len].idup;
        assert(t.heap[e.at] == i);
        assert(e.weight >= truth[k] && e.weight - e.taken <= truth[k], k);
        heavy += k.length == 1 && e.weight - e.taken > truth[k] * 9 / 10;
    }
    assert(heavy == 10);
    size_t inTable;
    foreach (x; t.table[0 .. Top.TABLE])
        inTable += x != 0;
    assert(inTable == PLACES);
    t.clear();
}
