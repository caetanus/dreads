/// `listenTCP`, with vibe's signatures, for every listener dreads opens: clients
/// that arrive together are accepted together (see acceptInBatches).
module dreads.listen;

import vibe.core.net : TCPListener, vibeListen = listenTCP;

auto listenTCP(Args...)(Args args) @trusted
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
