/// Connections for the checks that look at the bytes themselves rather than at replies: TCP, a
/// unix socket or TLS, exact sizes, half-closes and resets. And what a process uses.
module raw;

import lib;
import core.time : MonoTime;
import eventcore.driver : IOMode;
import std.exception : enforce;
import std.file : dirEntries, readText, SpanMode;
import vibe.core.net : connectTCP, TCPConnection, WaitForDataStatus;
import vibe.stream.tls : createTLSContext, createTLSStream, TLSContext, TLSContextKind, TLSPeerValidationMode, TLSStream, TLSVersion;

/// A command, encoded.
string enc(A...)(A args)
{
    auto o = appender!string;
    auto a = q(args);
    o ~= format("*%d\r\n", a.length);
    foreach (x; a)
        o ~= bulk(x);
    return o[];
}

/// A bulk string, encoded.
string bulk(string v)
{
    immutable head = v.length.to!string;
    auto o = appender!string;
    o.reserve(v.length + head.length + 5);
    o ~= "$";
    o ~= head;
    o ~= "\r\n";
    o ~= v;
    o ~= "\r\n";
    return o[];
}

/// `n` random bytes.
string noise(G)(ref G rnd, size_t n)
{
    auto b = new uint[(n + 3) / 4];
    foreach (ref x; b)
    {
        x = rnd.front;
        rnd.popFront();
    }
    return cast(string)(cast(ubyte[]) b)[0 .. n];
}

/// Bytes as text.
private string shown(const(char)[] b)
{
    import std.ascii : isPrintable;
    import std.string : representation;

    return b.representation.map!(x => x == '\r' ? "\\r" : x == '\n' ? "\\n" : isPrintable(x) ? [cast(immutable char) x] : format("\\x%02x", x)).join;
}

/// A connection. One fiber at a time.
final class Raw
{
    TCPConnection sock;
    private TLSStream tls;
    private Duration timeout;
    private ubyte[] buf; // what `take` gives
    private static Raw[] held; // all of them, until the check is over

    this(ushort port, Duration timeout = 20.seconds)
    {
        this(connectTCP("127.0.0.1", port), timeout);
        sock.tcpNoDelay = true;
    }

    /// (a unix socket)
    this(string path, Duration timeout = 20.seconds)
    {
        import core.sys.posix.unistd : getpid;

        // (vibe binds the client too: an abstract name for each, or the second one fails)
        static int serial;
        this(connectTCP(address(path), address(format("\0dtest.%d.%d", getpid, ++serial))), timeout);
    }

    private this(TCPConnection c, Duration timeout)
    {
        sock = c;
        this.timeout = timeout;
        sock.readTimeout = timeout;
        // One that only listens is not looked at again by the check, and would be collected: its connection
        // closed, at any moment, and the server seen to lose a client.
        held ~= this;
    }

    /// Speak TLS from here on: 12, 13 or either.
    Raw secure(int ver = 0)
    {
        static TLSContext[int] made;
        auto c = made.require(ver, context(ver));
        tls = createTLSStream(sock, c);
        if (ver)
            enforce(spoken(tls) == ver, "another version of TLS");
        return this;
    }

    void send(const(char)[] b)
    {
        if (tls)
            tls.write(cast(const(ubyte)[]) b);
        else
            sock.write(cast(const(ubyte)[]) b);
    }

    /// At least one byte, at most `into` holds. 0 at the end of the stream.
    size_t some(ubyte[] into)
    {
        import core.stdc.errno : EAGAIN, errno;
        import core.sys.posix.sys.socket : recv;

        if (tls)
            return tls.read(into, IOMode.once);
        for (;;)
        {
            if (auto p = sock.peek.length)
                return sock.read(into[0 .. min($, p)], IOMode.once);
            // (straight into place: the connection's own buffer is 4 KB)
            immutable n = recv(sock.fd, into.ptr, into.length, 0);
            if (n >= 0)
                return n;
            enforce(errno == EAGAIN, format("connection lost (errno %d)", errno));
            immutable w = sock.waitForDataEx(timeout);
            enforce(w != WaitForDataStatus.timeout, "no answer in time");
            if (w == WaitForDataStatus.noMoreData)
                return 0;
        }
    }

    /// Exactly `n` bytes, good until the next call.
    const(char)[] take(size_t n)
    {
        if (buf.length < n)
            buf = new ubyte[n];
        for (size_t at; at < n;)
        {
            immutable k = some(buf[at .. n]);
            enforce(k, format("closed after %d bytes of %d", at, n));
            at += k;
        }
        return cast(const(char)[]) buf[0 .. n];
    }

    /// Read as many bytes as `want` has; how they differ, "" if they do not.
    string differs(const(char)[] want)
    {
        import std.string : representation;

        const got = take(want.length);
        if (got == want)
            return "";
        immutable at = got.representation.mismatch(want.representation)[1].length;
        immutable i = want.length - at, from = i - min(i, 9);
        return format("byte %d of %d: got %s, want %s", i, want.length, shown(got[from .. min($, i + 30)]), shown(want[from .. min($, i + 30)]));
    }

    /// (an exception if they do)
    void expect(const(char)[] want, lazy string what = "wrong bytes")
    {
        immutable d = differs(want);
        enforce(d.length == 0, what ~ ", " ~ d);
    }

    /// Whether the other side closed, and sent nothing more.
    bool ended()
    {
        ubyte[1] b;
        return some(b[]) == 0;
    }

    /// Nothing more will be sent; what comes is still read.
    void half()
    {
        import core.sys.posix.sys.socket : shutdown, SHUT_WR;

        shutdown(sock.fd, SHUT_WR);
    }

    /// Vanish: a reset.
    void reset()
    {
        import core.sys.posix.sys.socket : AF_UNSPEC, connect, sockaddr;

        sockaddr none;
        none.sa_family = AF_UNSPEC;
        connect(sock.fd, &none, none.sizeof);
        close(false);
    }

    /// Without `farewell` TLS does not say that this is the end.
    void close(bool farewell = true)
    {
        import deimos.openssl.ssl : SSL_set_quiet_shutdown;

        if (tls)
        {
            if (!farewell)
                SSL_set_quiet_shutdown(session(tls), 1);
            tls.finalize(); // (it holds the socket too)
            tls = null;
        }
        sock.close();
    }

    /// Up to the next line end, without it. Byte by byte: for short ones.
    string line()
    {
        string s;
        while (!s.endsWith("\r\n"))
            s ~= take(1);
        return s[0 .. $ - 2];
    }
}

// vibe-stream refers to these two; OpenSSL 4 no longer has them. Nobody here asks for DTLS.
extern (C) const(void)* DTLSv1_client_method() { return null; }
extern (C) const(void)* DTLSv1_server_method() { return null; }

private auto address(string path)
{
    import core.sys.posix.sys.socket : AF_UNIX;
    import vibe.core.net : NetworkAddress;

    NetworkAddress a;
    a.family = AF_UNIX;
    auto to = a.sockAddrUnix;
    enforce(path.length < to.sun_path.length, "too long for a unix socket: " ~ path);
    to.sun_path[] = 0;
    foreach (i, x; path)
        to.sun_path[i] = x;
    return a;
}

private TLSContext context(int ver)
{
    import deimos.openssl.ssl : SSL_CTX_set_max_proto_version, TLS1_2_VERSION;
    import vibe.stream.openssl : OpenSSLContext;

    auto c = createTLSContext(TLSContextKind.client, ver == 13 ? TLSVersion.tls1_3 : TLSVersion.tls1_2);
    c.peerValidationMode = TLSPeerValidationMode.none;
    if (ver == 12) // (vibe only knows "1.2 or later")
        SSL_CTX_set_max_proto_version((cast(OpenSSLContext) c).tupleof[2], TLS1_2_VERSION);
    return c;
}

private auto session(TLSStream s)
{
    import vibe.stream.openssl : OpenSSLStream;

    return (cast(OpenSSLStream) s).tupleof[3];
}

private int spoken(TLSStream s)
{
    import deimos.openssl.ssl : SSL_version, TLS1_3_VERSION;

    return SSL_version(session(s)) == TLS1_3_VERSION ? 13 : 12;
}

/// Empty `dir` and put a new key and certificate there; the server's options for them.
string[] certificate(string dir)
{
    import std.file : exists, mkdirRecurse, rmdirRecurse;
    import std.path : buildPath;
    import std.process : execute;

    if (dir.exists)
        dir.rmdirRecurse;
    dir.mkdirRecurse;
    immutable k = dir.buildPath("k.pem"), c = dir.buildPath("c.pem");
    auto r = execute(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", k, "-out", c, "-days", "2", "-subj", "/CN=localhost"]);
    enforce(r.status == 0, r.output);
    return ["--tls-cert-file", c, "--tls-key-file", k];
}

/// Resident memory of a process in MB, 0 if it is gone.
long rss(int pid)
{
    string s;
    try
        s = readText(format("/proc/%d/status", pid));
    catch (Exception)
        return 0;
    auto f = s.findSplit("VmRSS:")[2].split; // (one that is ending has none)
    return f.length ? f[0].to!long / 1024 : 0;
}

/// CPU used by each thread of a process so far, in ticks of 10 ms.
long[string] cpu(int pid)
{
    import std.path : baseName;

    long[string] r;
    foreach (t; dirEntries(format("/proc/%d/task", pid), SpanMode.shallow))
    {
        auto f = readText(t.name ~ "/stat").findSplitAfter(") ")[1].split;
        r[t.name.baseName] = f[11].to!long + f[12].to!long;
    }
    return r;
}

/// "4" = --shards 4, "t4" or "T4" = --threads 4.
string[] spread(string mode)
{
    return mode.startsWith("t") || mode.startsWith("T") ? ["--threads", mode[1 .. $]] : ["--shards", mode];
}

/// Run `one` for each of the modes in the first argument (or `usual`), one after the other, on
/// ports `apart` from each other. The exit code.
int eachMode(Env e, string[] usual, int apart, void function(Env, string, ushort, Report) one)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : usual)
    {
        auto rep = new Report;
        try
            one(e, mode, cast(ushort)(e.port + apart * i), rep);
        catch (Exception x)
            rep.fail(x.msg);
        Client.closeAll();
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
