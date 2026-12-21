/// dreads' own helper (not eventcore code), compiled into eventcore's package
/// namespace ONLY to reach the package-visible fd table. eventcore's
/// `adoptStream` registers an already-connected socket but leaves its slot in
/// `ConnectionState.initialized`, so vibe's `TCPConnection.connected` reports
/// false and a server loop on it exits at once. dreads adopts accepted
/// unix-socket fds on each shard's driver (server.d serveAdopted), and fixes
/// the state here.
module eventcore.drivers.posix.dreadsadopt;

version (linux):

import eventcore.driver : ConnectionState, StreamSocketFD;
import eventcore.drivers.posix.epoll : EpollEventDriver;

/// Mark `fd` (just returned by eventcore's adoptStream on `drv`) connected.
/// No-op for any other driver (dreads' io_uring driver sets it on adopt).
void markAdoptedConnected(Object drv, StreamSocketFD fd) @trusted nothrow
{
    if (auto d = cast(EpollEventDriver) drv)
        d.core.loop.m_fds[fd].streamSocket.state = ConnectionState.connected;
}
