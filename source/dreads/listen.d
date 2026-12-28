/// `listenTCP`, with vibe's signatures, for every listener dreads opens: clients
/// that arrive together are accepted together (see acceptInBatches).
module dreads.listen;

import vibe.core.net : TCPConnection, TCPListener, TCPListenOptions, vibeListen = listenTCP;

/// On all addresses, or on those of the option `bind`. A port that cannot be had ends the server.
void listenTCP(ushort port, void delegate(TCPConnection) @trusted nothrow serve,
        TCPListenOptions options = TCPListenOptions.defaults) @trusted
{
    import dreads.config : gConfig;
    import std.algorithm : filter, splitter;

    if (gConfig.bind.length == 0)
    {
        try
            foreach (ref x; vibeListen(port, serve, options))
                batch(x);
        catch (Exception e)
            cannotListen("any address,", port, e);
        return;
    }
    foreach (address; gConfig.bind.splitter!(c => c == ' ' || c == ',').filter!(a => a.length != 0))
    {
        immutable mayMiss = address[0] == '-';
        auto a = mayMiss ? address[1 .. $] : address;
        a = a == "*" ? "0.0.0.0" : a == "::*" ? "::" : a;
        try
        {
            auto l = vibeListen(port, serve, a, options);
            batch(l);
        }
        catch (Exception e)
        {
            if (!mayMiss)
                cannotListen(a, port, e);
        }
    }
}

/// On `address`; likewise.
void listenTCP(ushort port, void delegate(TCPConnection) @trusted nothrow serve, string address) @trusted nothrow
{
    try
    {
        auto l = vibeListen(port, serve, address);
        batch(l);
    }
    catch (Exception e)
        cannotListen(address, port, e);
}

/// Ends the server: nobody would know that a door it was told to open is closed. (At once: an
/// exception out of `main` would wait for all the threads there already are, and those never end.)
void cannotListen(scope const(char)[] address, ushort port, Exception e) @trusted nothrow
{
    import core.stdc.stdio : fflush, fprintf, stderr, stdout;
    import core.stdc.stdlib : _Exit;

    fprintf(stderr, "dreads: cannot listen on %.*s port %u: %.*s\n", cast(int) address.length, address.ptr,
            cast(uint) port, cast(int) e.msg.length, e.msg.ptr);
    fflush(stderr);
    fflush(stdout);
    _Exit(1);
}

/// Where the caller says the address, and what to do if it cannot be had.
auto tryListenTCP(Args...)(Args args) @trusted
{
    auto l = vibeListen(args);
    static if (is(typeof(l) == TCPListener))
        batch(l);
    else // one per address family
        foreach (ref x; l)
            batch(x);
    return l;
}

private void batch(ref TCPListener l) @trusted nothrow
{
    version (linux)
    {
        import eventcore.core : eventDriver;
        import eventcore.drivers.posix.dreadsadopt : acceptInBatches;

        acceptInBatches(cast(Object) eventDriver, __traits(getMember, l, "m_socket"));
    }
}
