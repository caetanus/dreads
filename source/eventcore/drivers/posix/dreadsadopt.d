/// dreads' own helper (not eventcore code), compiled into eventcore's package
/// namespace ONLY to reach the package-visible fd table. eventcore's
/// `adoptStream` registers an already-connected socket but leaves its slot in
/// `ConnectionState.initialized`, so vibe's `TCPConnection.connected` reports
/// false and a server loop on it exits at once. dreads adopts accepted
/// unix-socket fds on each shard's driver (server.d serveAdopted), and fixes
/// the state here. It also makes listeners accept in batches (dreads.listen).
module eventcore.drivers.posix.dreadsadopt;

version (Posix):

import eventcore.driver : AcceptCallback, ConnectionState, FD, RefAddress,
    StreamListenSocketFD, StreamSocketFD;
import eventcore.drivers.posix.driver : EventType, FDSlotCallback;

version (linux)
    import eventcore.drivers.posix.epoll : ReadinessDriver = EpollEventDriver;
else
    import eventcore.core : ReadinessDriver = NativeEventDriver;

/// Mark `fd` (just returned by eventcore's adoptStream on `drv`) connected.
/// No-op for any other driver (dreads' io_uring driver sets it on adopt).
void markAdoptedConnected(Object drv, StreamSocketFD fd) @trusted nothrow
{
    if (auto d = cast(ReadinessDriver) drv)
        d.core.loop.m_fds[fd].streamSocket.state = ConnectionState.connected;
}

/// eventcore accepts ONE connection per turn of the event loop. A turn under
/// load takes milliseconds, so the last of 170 clients connecting together
/// waited 180 ms. From this call on a turn takes in up to ACCEPTS_PER_TURN of
/// those waiting at `lfd`, each by eventcore's own accept path.
/// No-op for any other driver (dreads' io_uring driver has a multishot accept).
void acceptInBatches(Object drv, StreamListenSocketFD lfd) @trusted nothrow
{
    auto d = cast(ReadinessDriver) drv;
    if (d is null)
        return;
    auto b = new AcceptBatch;
    b.drv = d;
    b.lfd = lfd;
    auto slot = &d.core.loop.m_fds[lfd];
    b.accepted = slot.streamListen.acceptCallback;
    b.acceptOne = slot.common.callback[EventType.read];
    if (b.accepted is null || b.acceptOne is null)
        return;
    tBatches ~= b; // (the slots live in malloc memory, unseen by the GC)
    slot.streamListen.acceptCallback = &b.onAccepted;
    slot.common.callback[EventType.read] = &b.onReadable;
}

private enum ACCEPTS_PER_TURN = 64; // the clients already served must not wait long

private AcceptBatch[] tBatches; // this thread's listeners

private final class AcceptBatch
{
    ReadinessDriver drv;
    StreamListenSocketFD lfd;
    AcceptCallback accepted;
    FDSlotCallback acceptOne;
    bool got;

    void onAccepted(StreamListenSocketFD l, StreamSocketFD s, scope RefAddress a) @safe nothrow
    {
        got = true;
        accepted(l, s, a);
    }

    void onReadable(FD fd) @safe nothrow
    {
        foreach (_; 0 .. ACCEPTS_PER_TURN)
        {
            got = false;
            acceptOne(fd);
            if (!got || !drv.sockets.isValid(lfd)) // nobody left, or no listener
                return;
        }
    }
}
