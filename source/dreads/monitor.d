/// MONITOR: who does it sees the commands of all clients, whichever thread serves them.
///
/// Whoever runs a command writes its line for every thread that has monitors, and that thread hands it to them:
/// nobody waits, and with no monitor anywhere the cost is one load per command.
module dreads.monitor;

import core.atomic : atomicLoad, atomicOp, atomicStore;
import core.internal.spinlock : SpinLock;
import core.stdc.stdlib : free, realloc;

import dreads.mem : ByteBuffer;
import dreads.resp : RVal;

import vibe.core.sync : createSharedManualEvent, ManualEvent;

/// Of one thread that has, or had, monitors.
public struct MonitorBox
{
    private shared SpinLock lock;
    private char* lines; // since the last `take`; from malloc, as several threads write here
    private size_t length, room;
    private shared uint watchers;
    public shared ManualEvent event; // there are lines

    /// What came since the last time.
    public void take(ref ByteBuffer into) nothrow @trusted
    {
        into.clear();
        lock.lock();
        scope (exit)
            lock.unlock();
        into.append(lines[0 .. length]);
        length = 0;
        if (room > 1 << 16)
        {
            free(lines);
            lines = null;
            room = 0;
        }
    }

    /// True: there was nothing, whoever hands them out may be asleep.
    private bool add(scope const(char)[] line) nothrow @trusted
    {
        lock.lock();
        scope (exit)
            lock.unlock();
        if (length + line.length > room)
        {
            immutable to = (length + line.length) * 2;
            auto p = cast(char*) realloc(lines, to);
            if (p is null)
                return false; // (the line is lost: better than the server)
            lines = p;
            room = to;
        }
        lines[length .. length + line.length] = line[];
        length += line.length;
        return length == line.length;
    }
}

private __gshared MonitorBox*[256] gBoxes; // never freed: a thread keeps its own
private shared uint gBoxCount;
private __gshared uint gWatchers; // over all threads (read for every command: a plain load)
public MonitorBox* tMonitorBox; // TLS

/// Does anybody watch?
pragma(inline, true)
public bool monitored() nothrow @nogc @trusted
{
    return gWatchers != 0;
}

/// This thread has one monitor more. False: no room. `first`: it had none before, ever.
public bool monitorAdd(out bool first) nothrow @trusted
{
    if (tMonitorBox is null)
    {
        static shared SpinLock making;
        auto b = new MonitorBox;
        b.event = createSharedManualEvent();
        making.lock();
        scope (exit)
            making.unlock();
        immutable n = atomicLoad(gBoxCount);
        if (n == gBoxes.length)
            return false;
        gBoxes[n] = b;
        atomicStore(gBoxCount, n + 1);
        tMonitorBox = b;
        first = true;
    }
    atomicOp!"+="(tMonitorBox.watchers, 1);
    atomicOp!"+="(*cast(shared uint*)&gWatchers, 1);
    return true;
}

public void monitorRemove() nothrow @nogc @trusted
{
    atomicOp!"-="(tMonitorBox.watchers, 1);
    atomicOp!"-="(*cast(shared uint*)&gWatchers, 1);
}

/// A command is about to run, in database `db`, for `who` (an address, or "lua").
pragma(inline, false)
public void monitorFeed(uint db, scope const(char)[] who, scope const(RVal)[] cmd) nothrow @trusted
{
    static ByteBuffer line; // TLS
    line.clear();
    if (!monitorLine(line, db, who, cmd))
        return;
    foreach (b; gBoxes[0 .. atomicLoad(gBoxCount)])
        if (atomicLoad(b.watchers) != 0 && b.add(cast(const(char)[]) line.data))
            b.event.emit();
}

/// `+<seconds>.<microseconds> [<db> <who>] "CMD" "arg" ...`. False: it is not to be seen. That is what will be
/// refused (no such command, not so many arguments) and what administers the server; passwords are left out.
private bool monitorLine(ref ByteBuffer o, uint db, scope const(char)[] who, scope const(RVal)[] cmd) nothrow
{
    import core.stdc.stdio : snprintf;
    import std.datetime.systime : Clock;

    import dreads.acl : aclCmdIndex;
    import dreads.aclcat : AclCat, cmdIx, gCmdCats;
    import dreads.aclsub : gSubCmds;
    import dreads.cmdarity : gCmdArity, UNIMPL;

    char[32] nb = void, sb = void;
    static const(char)[] lower(return scope char[] into, scope const(char)[] s) nothrow @nogc
    {
        if (s.length > into.length)
            return null;
        foreach (i, ch; s)
            into[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
        return into[0 .. s.length];
    }

    if (cmd.length == 0)
        return false;
    const name = lower(nb[], cmd[0].str);
    immutable op = name.length ? aclCmdIndex(name) : -1;
    if (op < 0 || gCmdArity[op] == UNIMPL)
        return false;
    immutable a = gCmdArity[op];
    if (a > 0 ? cmd.length != a : cmd.length < -a)
        return false;
    uint cats = gCmdCats[op].cats;
    if (cmd.length > 1)
    {
        const sub = lower(sb[], cmd[1].str);
        foreach (ref s; gSubCmds)
            if (s.container == name && s.sub == sub)
                cats = s.cats;
    }
    if (cats & AclCat.admin)
        return false;

    // what is a password: [from, to)
    size_t from = cmd.length, to = cmd.length;
    if (op == cmdIx!"auth")
        from = 1;
    else if (op == cmdIx!"hello" || op == cmdIx!"migrate")
        foreach (i; op == cmdIx!"hello" ? 2 : 6 .. cmd.length)
        {
            const w = lower(sb[], cmd[i].str);
            if (w == "keys")
                break;
            if (w == "auth" || w == "auth2")
            {
                from = i + 1;
                to = from + (w == "auth" && op == cmdIx!"migrate" ? 1 : 2);
                break;
            }
        }

    long us;
    try
        us = (Clock.currStdTime - 621_355_968_000_000_000L) / 10;
    catch (Exception)
    {
    }
    char[64] h = void;
    o.append(h[0 .. snprintf(h.ptr, h.length, "+%lld.%06lld [%u ", us / 1_000_000, us % 1_000_000, db)]);
    o.append(who);
    o.appendByte(']');
    foreach (i, ref x; cmd)
    {
        if (i >= from && i < to)
        {
            o.append(` "(redacted)"`);
            continue;
        }
        o.append(` "`);
        foreach (ch; x.str)
        {
            immutable e = "\\\"\n\r\t\a\b";
            immutable n = `\"nrtab`;
            size_t k;
            while (k < e.length && e[k] != ch)
                k++;
            if (k < e.length)
            {
                o.appendByte('\\');
                o.appendByte(n[k]);
            }
            else if (ch >= 0x20 && ch < 0x7f)
                o.appendByte(ch);
            else
                o.append(h[0 .. snprintf(h.ptr, h.length, "\\x%02x", cast(uint) cast(ubyte) ch)]);
        }
        o.appendByte('"');
    }
    o.append("\r\n");
    return true;
}

unittest
{
    import std.algorithm : findSplitAfter, map;
    import std.array : array, split;

    import dreads.resp : RType;

    static string seen(string[] words...)
    {
        auto c = words.map!((w) { RVal v; v.type = RType.BulkString; v.str = w; return v; }).array;
        ByteBuffer b;
        return monitorLine(b, 3, "lua", c) ? (cast(string) b.data.idup).findSplitAfter(" ")[1] : "";
    }

    assert(seen("SET", "a", "\"\\\n\r\t\a\b\x01é") == `[3 lua] "SET" "a" "\"\\\n\r\t\a\b\x01\xc3\xa9"` ~ "\r\n");
    assert(seen("auth", "u", "p") == `[3 lua] "auth" "(redacted)" "(redacted)"` ~ "\r\n");
    assert(seen("HELLO", "3", "Auth", "u", "p", "SETNAME", "n")
            == `[3 lua] "HELLO" "3" "Auth" "(redacted)" "(redacted)" "SETNAME" "n"` ~ "\r\n");
    assert(seen("MIGRATE", "h", "1", "", "0", "9", "AUTH", "p", "KEYS", "auth", "k")
            == `[3 lua] "MIGRATE" "h" "1" "" "0" "9" "AUTH" "(redacted)" "KEYS" "auth" "k"` ~ "\r\n");
    foreach (no; ["FOO x", "GET", "CONFIG SET requirepass x", "ACL SETUSER u >p", "SAVE", "MONITOR", "SLOWLOG LEN"])
        assert(seen(no.split(" ")) == "", no);
    foreach (yes; ["ACL WHOAMI", "CLIENT ID", "PING", "COMMAND COUNT"])
        assert(seen(yes.split(" ")) != "", yes);
}
