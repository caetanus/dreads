/// `listenTCP`, with vibe's signatures, for every listener dreads opens: clients
/// that arrive together are accepted together (see acceptInBatches).
module dreads.listen;

import vibe.core.net : TCPConnection, TCPListener, TCPListenOptions, vibeListen = listenTCP;

// The system deals the clients of a port among the threads that listen there at that moment. Of a server that
// starts again they all come back at once: those who came before the last thread did were with the first ones,
// for as long as they stayed. So the ports open when every thread is ready, on all of them together.
private __gshared uint gThreads; // 0: a port opens at once
private shared uint gReady;
private bool tOpen; // this thread's are
private void delegate()[] tLater;

/// (main thread, before its first port) There will be so many threads, this one among them.
void listenTogether(uint threads) nothrow @nogc @trusted
{
    gThreads = threads > 1 ? threads : 0;
    readyToListen();
}

/// This thread has all it needs to serve clients.
void readyToListen() nothrow @nogc @trusted
{
    import core.atomic : atomicOp;

    atomicOp!"+="(gReady, 1);
}

private void openTogether() nothrow
{
    import core.atomic : atomicLoad;
    import core.time : MonoTime, msecs, seconds, usecs;
    import vibe.core.core : sleep;

    immutable end = MonoTime.currTime + 5.seconds; // (better some than none)
    try
        while (atomicLoad(gReady) < gThreads && MonoTime.currTime < end)
            sleep(200.usecs);
    catch (Exception)
    {
    }
    tOpen = true;
    foreach (open; tLater)
        try
            open();
        catch (Exception)
        {
        }
    tLater = null;
}

/// On all addresses, or on those of the option `bind`. A port that cannot be had ends the server.
void listenTCP(ushort port, void delegate(TCPConnection) @trusted nothrow serve,
        TCPListenOptions options = TCPListenOptions.defaults) @trusted
{
    if (gThreads != 0 && !tOpen)
    {
        import vibe.core.core : runTask;

        if (tLater.length == 0)
            runTask(&openTogether);
        tLater ~= () => listenNow(port, serve, options);
        return;
    }
    listenNow(port, serve, options);
}

private void listenNow(ushort port, void delegate(TCPConnection) @trusted nothrow serve, TCPListenOptions options) @trusted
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
