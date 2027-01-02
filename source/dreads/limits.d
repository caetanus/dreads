/// How many clients there can be, and which are let go: maxclients, tcp-keepalive.
module dreads.limits;

import core.atomic : atomicLoad, atomicOp;

private shared ulong gClients; // of RESP, on all threads
public shared ulong gRejectedConnections; // INFO
public shared ulong gConnectionsCame; // INFO
public shared ulong gOutputKills; // INFO: clients let go for all that waited to be sent to them

/// A client has come. False: there are as many as there may be (`clientGone` is due all the same).
bool clientCame(ulong most) @safe nothrow @nogc
{
    atomicOp!"+="(gConnectionsCame, 1);
    if (atomicOp!"+="(gClients, 1) <= most)
        return true;
    atomicOp!"+="(gRejectedConnections, 1);
    return false;
}

/// ditto
void clientGone() @safe nothrow @nogc
{
    atomicOp!"-="(gClients, 1);
}

/// The connection is over for both sides, at once: whoever waits for it on this side gets to know. (Closing it
/// may let other fibers run, this does not.)
void cutSocket(int fd) @trusted nothrow @nogc
{
    version (Posix)
    {
        import core.sys.posix.sys.socket : shutdown, SHUT_RDWR;

        cast(void) shutdown(fd, SHUT_RDWR);
    }
    else
    {
        import core.sys.windows.winsock2 : SD_BOTH, shutdown;

        cast(void) shutdown(fd, SD_BOTH);
    }
}

/// Has the system let us open as many files as `clients` need, with some for ourselves; how many clients fit.
ulong filesFor(ulong clients) @trusted nothrow @nogc
{
    version (Posix)
    {
        import core.sys.posix.sys.resource : getrlimit, rlimit, RLIMIT_NOFILE, setrlimit;

        enum OURS = 256; // logs, listeners, event loops
        rlimit r;
        if (getrlimit(RLIMIT_NOFILE, &r) != 0)
            return clients;
        immutable want = clients > ulong.max / 2 ? clients : clients + OURS;
        if (r.rlim_cur < want)
        {
            auto more = r;
            more.rlim_cur = r.rlim_max < want ? r.rlim_max : cast(typeof(r.rlim_cur)) want;
            if (setrlimit(RLIMIT_NOFILE, &more) == 0)
                r = more;
        }
        // The table of open files grows by doubling, and with threads the system keeps whoever makes it grow waiting
        // for some 10 ms: the one that begins to listen, or the client that is accepted. So it has its size at once.
        {
            import core.sys.posix.fcntl : F_DUPFD, fcntl;
            import core.sys.posix.unistd : close;

            immutable last = (r.rlim_cur < want ? r.rlim_cur : want) - 1;
            immutable fd = fcntl(2, F_DUPFD, cast(int)(last < 65_535 ? last : 65_535));
            if (fd >= 0)
                close(fd);
        }
        if (r.rlim_cur >= want)
            return clients;
        return r.rlim_cur > OURS + 32 ? r.rlim_cur - OURS : 32;
    }
    else
        return clients;
}

/// The system asks a peer that has been silent for `seconds` whether it is there, and drops it if it is not.
void keepAlive(int fd, uint seconds) @trusted nothrow @nogc
{
    version (linux)
    {
        import core.sys.linux.netinet.tcp : TCP_KEEPCNT, TCP_KEEPIDLE, TCP_KEEPINTVL;
        import core.sys.posix.netinet.in_ : IPPROTO_TCP;
        import core.sys.posix.sys.socket : setsockopt, SO_KEEPALIVE, SOL_SOCKET;

        if (seconds == 0)
            return;
        int on = 1, idle = seconds, between = seconds / 3 ? seconds / 3 : 1, times = 3;
        if (setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &on, on.sizeof) != 0)
            return;
        setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, idle.sizeof);
        setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &between, between.sizeof);
        setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &times, times.sizeof);
    }
}

unittest
{
    assert(clientCame(2) && clientCame(2) && !clientCame(2) && atomicLoad(gRejectedConnections) == 1);
    clientGone();
    clientGone();
    assert(clientCame(2) && !clientCame(1));
    clientGone();
    clientGone();
    clientGone();
    assert(atomicLoad(gClients) == 0 && filesFor(10) == 10);
}
