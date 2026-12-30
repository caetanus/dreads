/// SLOWLOG: the commands that took long. Those that may do so are timed where they run, on the thread that has
/// the keys; only for one that did is anything more done. The entries of all threads are in one list, behind a
/// lock that nobody takes but for such a command and SLOWLOG itself.
module dreads.slowlog;

import core.sync.mutex : Mutex;
import dreads.mem : ByteBuffer;
import dreads.resp : RVal;

/// Longer than this is slow (see `ticks`). Nothing is while we start.
public __gshared ulong gSlowTicks = ulong.max;
/// So little is called slow that every command has to be timed, GET and SET too.
public __gshared bool gSlowEvery;

private __gshared ulong gLogTicks = ulong.max; // longer than this is for the log: more than gSlowTicks while HOTKEYS wants all

private __gshared double gPerUs = 1; // ticks

/// A clock that costs next to nothing to read. Only differences mean something.
pragma(inline, true)
public ulong ticks() @trusted nothrow @nogc
{
    version (X86_64)
    {
        import ldc.intrinsics : llvm_readcyclecounter;

        return llvm_readcyclecounter();
    }
    else
    {
        import core.time : MonoTime;

        return MonoTime.currTime.ticks;
    }
}

/// How fast that clock goes; once, before the first client.
public void slowlogStart() @trusted nothrow
{
    import core.time : MonoTime, msecs;

    immutable from = ticks(), t = MonoTime.currTime;
    auto d = MonoTime.currTime - t;
    while (d < 2.msecs)
        d = MonoTime.currTime - t;
    gPerUs = (ticks() - from) / (d.total!"nsecs" / 1000.0);
    gLock = new Mutex;
    slowlogSettle();
}

public ulong ticksOf(long us) @trusted nothrow @nogc
{
    return cast(ulong)(us * gPerUs);
}

public long usOf(ulong t) @trusted nothrow @nogc
{
    return cast(long)(t / gPerUs);
}

/// The options have changed, or HOTKEYS has begun or ended.
public void slowlogSettle() @trusted nothrow
{
    import dreads.config : gConfig;
    import dreads.hotkeys : gHotKeys;

    immutable us = gConfig.slowlogLogSlowerThan;
    immutable none = us < 0 || gConfig.slowlogMaxLen == 0;
    gSlowEvery = !none && us < 1000;
    gLogTicks = none || us > 1L << 40 ? ulong.max : ticksOf(us);
    gSlowTicks = gHotKeys ? 0 : gLogTicks;
    guarded(() { trim(); });
}

private struct Entry
{
    long id, at, us, argc;
    string[] args;
    string addr, name;
}

private __gshared Entry[] gEntries; // the oldest first
private __gshared long gNext;

private __gshared Mutex gLock;

private void guarded(scope void delegate() nothrow f) @trusted nothrow
{
    if (gLock is null) // (nothing has begun)
        return;
    gLock.lock_nothrow();
    scope (exit) gLock.unlock_nothrow();
    f();
}

/// (under the lock)
private void trim() @trusted nothrow
{
    import dreads.config : gConfig;

    immutable most = cast(size_t) gConfig.slowlogMaxLen;
    if (gEntries.length > most)
    {
        foreach (ref e; gEntries[0 .. $ - most])
            e = Entry.init; // (the array may stay)
        gEntries = gEntries[$ - most .. $];
    }
}

/// `cmd` took so many ticks; that may not be many.
public void slowlogNote(scope const(RVal)[] cmd, ulong took, scope const(char)[] addr, scope const(char)[] name) @trusted nothrow
{
    import core.stdc.time : time;
    import dreads.config : gConfig;
    import std.conv : to;

    if (took <= gLogTicks)
        return;
    Entry e;
    e.at = time(null);
    e.us = usOf(took);
    e.argc = cmd.length;
    immutable most = cast(size_t) gConfig.slowlogEntryMaxArgc, size = cast(size_t) gConfig.slowlogEntryMaxStringLen;
    try
    {
        foreach (i, ref a; cmd)
        {
            if (cmd.length > most && i == most - 1)
            {
                e.args ~= "... (" ~ (cmd.length - i).to!string ~ " more arguments)";
                break;
            }
            e.args ~= secret(cmd, i) ? "(redacted)" : a.str.length <= size ? a.str.idup
                : a.str[0 .. size].idup ~ "... (" ~ (a.str.length - size).to!string ~ " more bytes)";
        }
        e.addr = addr.idup;
        e.name = name.idup;
    }
    catch (Exception)
        return;
    guarded(() {
        e.id = gNext++;
        gEntries ~= e;
        trim();
    });
}

private bool same(scope const(char)[] a, string lower) @safe nothrow @nogc pure
{
    if (a.length != lower.length)
        return false;
    foreach (i, c; a)
        if ((c >= 'A' && c <= 'Z' ? c + 32 : c) != lower[i])
            return false;
    return true;
}

/// Is that argument a password, or about the users?
private bool secret(scope const(RVal)[] cmd, size_t i) @trusted nothrow @nogc
{
    if (i == 0)
        return false;
    auto name = cmd[0].str;
    if (same(name, "auth"))
        return true;
    if (same(name, "acl"))
        return i > 1 && (same(cmd[1].str, "setuser") || same(cmd[1].str, "deluser") || same(cmd[1].str, "getuser"));
    if (same(name, "hello"))
        return i > 1 && (same(cmd[i - 1].str, "auth") || i > 2 && same(cmd[i - 2].str, "auth"));
    if (same(name, "migrate"))
        return i > 5 && (same(cmd[i - 1].str, "auth") || same(cmd[i - 1].str, "auth2") || same(cmd[i - 2].str, "auth2"));
    if (same(name, "config") && i > 2 && i % 2 == 1 && same(cmd[1].str, "set"))
        foreach (s; ["requirepass", "masterauth", "primaryauth", "masteruser", "primaryuser", "tls-key-file-pass",
                "tls-client-key-file-pass"])
            if (same(cmd[i - 1].str, s))
                return true;
    return false;
}

/// SLOWLOG GET: the newest first; all if `most` is negative.
public void slowlogGet(long most, ref ByteBuffer o) @trusted nothrow
{
    import dreads.resp : repArrayHeader, repBulk, repInt;

    Entry[] all;
    guarded(() { all = gEntries.dup; });
    immutable n = most < 0 || most > all.length ? all.length : cast(size_t) most;
    repArrayHeader(o, n);
    foreach_reverse (ref e; all[$ - n .. $])
    {
        repArrayHeader(o, 7);
        repInt(o, e.id);
        repInt(o, e.at);
        repInt(o, e.us);
        repArrayHeader(o, e.args.length);
        foreach (a; e.args)
            repBulk(o, a);
        repBulk(o, e.addr);
        repBulk(o, e.name);
        repInt(o, e.argc);
    }
}

public long slowlogLen() @trusted nothrow
{
    size_t n;
    guarded(() { n = gEntries.length; });
    return n;
}

public void slowlogReset() @trusted nothrow
{
    guarded(() { gEntries = null; });
}

unittest
{
    static RVal[] cmd(string[] w...)
    {
        import dreads.resp : RType;

        RVal[] r;
        foreach (x; w)
        {
            RVal v;
            v.type = RType.BulkString;
            v.str = x;
            r ~= v;
        }
        return r;
    }

    bool[] hidden(string[] w...)
    {
        bool[] r;
        auto c = cmd(w);
        foreach (i; 0 .. c.length)
            r ~= secret(c, i);
        return r;
    }

    assert(hidden("AUTH", "u", "p") == [false, true, true]);
    assert(hidden("hello", "3", "auth", "u", "p", "setname") == [false, false, false, true, true, false]);
    assert(hidden("config", "set", "maxmemory", "1", "requirepass", "x") == [false, false, false, false, false, true]);
    assert(hidden("migrate", "h", "1", "k", "9", "5", "AUTH2", "u", "p") == [false, false, false, false, false, false, false, true, true]);
    assert(hidden("get", "auth") == [false, false]);
}
