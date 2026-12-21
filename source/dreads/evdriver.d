module dreads.evdriver;

// dreads can install its own eventcore driver on every thread. That needs
// eventcore's `generic` configuration, where `eventDriver` is the
// `EventDriver` interface and each thread must call `setupEventDriver` before
// vibe-core touches it. vibe-core pins eventcore to `epoll` in every one of its
// configurations and a root package cannot override a transitive pin from
// dub.json, so the driver is opt-in at build time:
//
//   dub build -b release --compiler=ldc2 --override-config=eventcore/generic
//
// Without the flag eventcore keeps its native epoll driver and this module
// compiles to nothing. With it, the constructors below install the driver:
// `shared static this` for the main thread (before vibe-core's own process
// setup creates its first event), `static this` for every thread started
// afterwards (shards, worker pools, raft, scripts).
//
// The driver is dreads.uringdriver (TCP on io_uring, the rest on epoll).
// DREADS_URING=0 in the environment installs eventcore's plain epoll driver
// instead, for A/B runs of the same binary.

import eventcore.core : NativeEventDriver;
import eventcore.driver : EventDriver;

/// True when this build installs dreads' own driver (eventcore `generic`).
enum dreadsDriver = is(NativeEventDriver == EventDriver);

static if (dreadsDriver)
{
    import eventcore.core : setupEventDriver, tryGetEventDriver;
    import core.stdc.stdlib : getenv;
    import eventcore.drivers.posix.epoll : EpollEventDriver;
    import eventcore.internal.utils : mallocT;
    import dreads.uringdriver : UringEventDriver;

    private __gshared bool gPlainEpoll;

    /// Install this thread's driver if none is installed yet. Idempotent.
    void installEventDriver() @trusted nothrow
    {
        if (tryGetEventDriver() !is null)
            return;
        try
        {
            if (gPlainEpoll)
                setupEventDriver(mallocT!EpollEventDriver);
            else
                setupEventDriver(mallocT!UringEventDriver);
        }
        catch (Exception e)
            assert(false, "dreads: event driver setup failed");
    }

    shared static this()
    {
        auto v = getenv("DREADS_URING");
        gPlainEpoll = v !is null && v[0] == '0';
        installEventDriver();
    }

    static this()
    {
        installEventDriver();
    }
}
