/// `listenTCP`, with vibe's signatures, for every listener dreads opens: clients
/// that arrive together are accepted together (see acceptInBatches).
module dreads.listen;

import vibe.core.net : TCPConnection, TCPListener, TCPListenOptions, vibeListen = listenTCP;

/// On all addresses, or on those of the option `bind`.
void listenTCP(ushort port, void delegate(TCPConnection) @trusted nothrow serve,
        TCPListenOptions options = TCPListenOptions.defaults) @trusted
{
    import dreads.config : gConfig;
    import std.algorithm : filter, splitter;

    if (gConfig.bind.length == 0)
    {
        foreach (ref x; vibeListen(port, serve, options))
            batch(x);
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

/// Ends the server: with the port of its clients closed there is nothing for it to do. (At once: an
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

/// Where the caller says the address.
auto listenTCP(Args...)(Args args) @trusted
        if (!is(typeof(args[0]) : ushort) || is(typeof(args[2]) : string))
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
