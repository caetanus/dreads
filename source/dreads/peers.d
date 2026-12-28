/// The addresses that options give: "id@host:port" (raft-peers) and "lo-hi@host:port" (cluster-nodes).
/// Read strictly. A node that goes on without an entry it did not understand is another system: alone in
/// its raft group it takes writes by itself; without the map of a cluster it takes every slot.
module dreads.peers;

import std.algorithm : filter, splitter;
import std.string : indexOf, lastIndexOf;

struct Peer
{
    uint id;
    string host;
    ushort port;
}

struct SlotRange
{
    ushort lo, hi; // both included
    string host;
    ushort port;
}

/// "host:port", or "[v6]:port".
bool readAddress(string s, out string host, out ushort port) @safe pure
{
    immutable colon = s.lastIndexOf(':');
    ulong p;
    if (colon <= 0 || !readNumber(s[colon + 1 .. $], ushort.max, p) || p == 0)
        return false;
    host = s[0 .. colon];
    if (host.length > 2 && host[0] == '[' && host[$ - 1] == ']')
        host = host[1 .. $ - 1];
    else if (host.indexOf(':') >= 0) // (is the last part of it the port?)
        return false;
    port = cast(ushort) p;
    return true;
}

/// "id@host:port"
bool readPeer(string s, out Peer p) @safe pure
{
    immutable at = s.indexOf('@');
    ulong id;
    if (at <= 0 || !readNumber(s[0 .. at], uint.max, id) || id == 0)
        return false;
    p.id = cast(uint) id;
    return readAddress(s[at + 1 .. $], p.host, p.port);
}

/// Those of the whole group; `self`, if it is there, is left out. `wrong`: the entry we refuse.
bool readPeers(string list, uint self, out Peer[] peers, out string wrong) @safe pure
{
    foreach (spec; list.splitter(',').filter!(a => a.length != 0))
    {
        Peer p;
        wrong = spec;
        if (!readPeer(spec, p))
            return false;
        if (p.id == self)
            continue;
        foreach (ref o; peers)
            if (o.id == p.id)
                return false;
        peers ~= p;
    }
    wrong = null;
    return true;
}

/// The map of a cluster: no slot with two owners.
bool readSlots(string list, out SlotRange[] nodes, out string wrong) @safe pure
{
    foreach (spec; list.splitter(',').filter!(a => a.length != 0))
    {
        wrong = spec;
        immutable at = spec.indexOf('@');
        immutable dash = spec.indexOf('-');
        ulong lo, hi;
        SlotRange n;
        if (dash <= 0 || at < dash || !readNumber(spec[0 .. dash], 16_383, lo)
                || !readNumber(spec[dash + 1 .. at], 16_383, hi) || lo > hi
                || !readAddress(spec[at + 1 .. $], n.host, n.port))
            return false;
        n.lo = cast(ushort) lo;
        n.hi = cast(ushort) hi;
        foreach (ref o; nodes)
            if (n.lo <= o.hi && o.lo <= n.hi)
                return false;
        nodes ~= n;
    }
    wrong = null;
    return true;
}

/// Which of `nodes` we are, who listen on `port`: the only one with it; of several (one per machine), the one
/// at `told`, or else the only one whose address is of this machine. -1: cannot tell.
int whichIsUs(const SlotRange[] nodes, ushort port, string told, scope bool delegate(string host) nothrow isHere) nothrow
{
    int us = -1, many;
    foreach (i, ref n; nodes)
        if (n.port == port)
        {
            us = cast(int) i;
            many++;
        }
    if (many <= 1)
        return us;
    us = -1;
    foreach (i, ref n; nodes)
        if (n.port == port && (told.length ? n.host == told : isHere(n.host)))
        {
            if (us >= 0)
                return -1;
            us = cast(int) i;
        }
    return us;
}

/// `host` is an address of this machine: one can be bound to it.
bool isOfThisMachine(string host) nothrow
{
    import std.socket : getAddress, Socket, SocketType, ProtocolType;

    try
        foreach (a; getAddress(host, cast(ushort) 0))
        {
            auto s = new Socket(a.addressFamily, SocketType.DGRAM, ProtocolType.UDP);
            scope (exit)
                s.close();
            try
            {
                s.bind(a);
                return true;
            }
            catch (Exception)
                continue;
        }
    catch (Exception)
    {
    }
    return false;
}

/// Ends a server that was told something it cannot do.
void cannotStart(scope const(char)[] why, scope const(char)[] what = null) @trusted nothrow
{
    import core.stdc.stdio : fflush, fprintf, stderr, stdout;
    import core.stdc.stdlib : _Exit;

    fprintf(stderr, "dreads: %.*s%s%.*s\n", cast(int) why.length, why.ptr, what.length ? ": ".ptr : "".ptr,
            cast(int) what.length, what.ptr);
    fflush(stderr);
    fflush(stdout);
    _Exit(1);
}

private bool readNumber(scope const(char)[] s, ulong max, out ulong n) @safe pure nothrow @nogc
{
    if (s.length == 0 || s.length > 10)
        return false;
    foreach (c; s)
    {
        if (c < '0' || c > '9')
            return false;
        n = n * 10 + (c - '0');
    }
    return n <= max;
}

unittest // peers
{
    Peer[] p;
    string wrong;
    assert(readPeers("2@10.0.0.2:7000,3@[fe80::1]:7001,", 1, p, wrong));
    assert(p == [Peer(2, "10.0.0.2", 7000), Peer(3, "fe80::1", 7001)] && wrong is null);
    assert(readPeers("1@a:1,2@b:1", 1, p, wrong) && p == [Peer(2, "b", 1)]);
    assert(readPeers("", 1, p, wrong) && p.length == 0);
    foreach (bad; ["2@a", "2=a:1", "2a:1", "x@a:1", "2@a:", "2@:1", "2@a:0", "2@a:65536", "0@a:1", "2@fe80::1", "@a:1",
            "-2@a:1", "2@a:1 ", "4294967296@a:1", "3@a:1,3@b:1"])
        assert(!readPeers("9@z:9," ~ bad, 1, p, wrong) && wrong.length, bad);
}

unittest // slots
{
    SlotRange[] n;
    string wrong;
    assert(readSlots("0-8191@10.0.0.1:6379,8192-16383@10.0.0.2:6379", n, wrong));
    assert(n == [SlotRange(0, 8191, "10.0.0.1", 6379), SlotRange(8192, 16_383, "10.0.0.2", 6379)]);
    foreach (bad; ["0-1", "0@a:1", "5-4@a:1", "0-16384@a:1", "a-b@a:1", "0-1@a", "0-1@a-b", "-1@a:1", "0-5@a:1,5-6@b:1"])
        assert(!readSlots(bad, n, wrong) && wrong.length, bad);

    readSlots("0-1@a:1,2-3@b:1,4-5@c:2", n, wrong);
    bool isB(string h) nothrow { return h == "b"; }
    bool all(string h) nothrow { return true; }
    assert(whichIsUs(n, 2, null, &isB) == 2 && whichIsUs(n, 1, null, &isB) == 1);
    assert(whichIsUs(n, 1, "a", &isB) == 0 && whichIsUs(n, 1, "z", &isB) == -1);
    assert(whichIsUs(n, 1, null, &all) == -1 && whichIsUs(n, 3, null, &all) == -1);
    assert(isOfThisMachine("127.0.0.1") && !isOfThisMachine("192.0.2.1")); // (kept for documentation)
}
