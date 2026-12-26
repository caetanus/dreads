/// The collector stops a thread with a signal, and the runtime's handler of it ends in sigsuspend, which
/// leaves EINTR in `errno`. Between a system call that failed and the look at why, that turned a "nothing
/// to read yet" into an error: the event loop closed a client's connection. So: the same handler, with
/// `errno` as it was.
module dreads.gcerrno;

version (linux):

import core.stdc.errno : errno;
import core.sys.posix.signal : sigaction, sigaction_t;

private __gshared extern (C) void function(int) nothrow @nogc gStop; // the runtime's

private extern (C) void dreadsGcStop(int sig) nothrow @nogc
{
    immutable e = errno;
    gStop(sig);
    errno = e;
}

shared static this()
{
    import core.thread : thread_getGCSignals;

    int stop, go;
    thread_getGCSignals(stop, go);
    sigaction_t a;
    if (stop == 0 || sigaction(stop, null, &a) != 0 || a.sa_handler is null || a.sa_handler is &dreadsGcStop)
        return;
    gStop = cast(typeof(gStop)) a.sa_handler;
    a.sa_handler = cast(typeof(a.sa_handler))&dreadsGcStop; // (its mask and flags stay)
    sigaction(stop, &a, null);
}

// Threads that find an empty socket, over and over, while the collector runs. (Without the above some 10 a
// second have another reason.)
unittest
{
    import core.atomic : atomicLoad, atomicOp, atomicStore;
    import core.memory : GC;
    import core.stdc.errno : EAGAIN;
    import core.sys.posix.sys.socket : AF_UNIX, recv, SOCK_STREAM, socketpair;
    import core.sys.posix.unistd : close;
    import core.thread : Thread;
    import core.time : MonoTime, seconds;

    enum MSG_DONTWAIT = 0x40; // (Linux)
    shared bool over;
    shared long wrong;
    Thread[] ts;
    foreach (_; 0 .. 4)
        ts ~= new Thread({
            int[2] s;
            assert(socketpair(AF_UNIX, SOCK_STREAM, 0, s) == 0);
            ubyte[64] b;
            while (!atomicLoad(over))
                if (recv(s[0], b.ptr, b.length, MSG_DONTWAIT) < 0 && errno != EAGAIN)
                    atomicOp!"+="(wrong, 1);
            close(s[0]);
            close(s[1]);
        }).start();
    immutable end = MonoTime.currTime + 2.seconds;
    while (MonoTime.currTime < end)
        GC.collect();
    atomicStore(over, true);
    foreach (t; ts)
        t.join();
    assert(wrong == 0);
}
