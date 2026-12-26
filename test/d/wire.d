/// A TCP connection for checks that look at the bytes themselves: what was asked for is read
/// whole, or it is said that the server closed or did not answer in time.
module wire;

import lib;
import core.time : MonoTime;
import eventcore.driver : IOMode;
import vibe.core.net : connectTCP, TCPConnection, WaitForDataStatus;

/// The server closed the connection.
final class Gone : Exception
{
    this() { super("connection closed"); }
}

/// It did not answer in time.
final class Late : Exception
{
    this() { super("no answer in time"); }
}

/// Big-endian.
string be(long x, int bytes)
{
    string r;
    foreach_reverse (i; 0 .. bytes)
        r ~= cast(char)(x >> 8 * i);
    return r;
}

/// ditto, back (unsigned).
ulong num(const(char)[] s)
{
    ulong x;
    foreach (c; s)
        x = x << 8 | c;
    return x;
}

final class Wire
{
    private TCPConnection sock;
    private char[] buf;

    this(ushort port, string host = "127.0.0.1")
    {
        sock = connectTCP(host, port);
        sock.tcpNoDelay = true;
    }

    void write(const(char)[] s)
    {
        try
            sock.write(cast(const(ubyte)[]) s);
        catch (Exception)
            throw new Gone;
    }

    /// More bytes than there are.
    private void more(MonoTime end)
    {
        immutable left = end - MonoTime.currTime;
        immutable w = left <= Duration.zero ? WaitForDataStatus.timeout : sock.waitForDataEx(left);
        if (w == WaitForDataStatus.timeout)
            throw new Late;
        char[65_536] t = void;
        size_t n;
        try
            n = w == WaitForDataStatus.dataAvailable ? sock.read(cast(ubyte[]) t[], IOMode.once) : 0;
        catch (Exception)
        {
        }
        if (n == 0)
            throw new Gone;
        buf ~= t[0 .. n];
    }

    /// The next `n` bytes.
    string take(size_t n, Duration limit = 10.seconds)
    {
        immutable end = MonoTime.currTime + limit;
        while (buf.length < n)
            more(end);
        auto r = buf[0 .. n].idup;
        buf = buf[n .. $];
        return r;
    }

    /// All up to and with `mark`.
    string until(string mark, Duration limit = 10.seconds)
    {
        immutable end = MonoTime.currTime + limit;
        for (;;)
        {
            immutable i = buf.countUntil(mark);
            if (i >= 0)
                return take(i + mark.length);
            more(end);
        }
    }

    void close() { sock.close(); }
}
