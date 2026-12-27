/// What the C library has and druntime does not declare: functions of musl, a flag of macOS.
module dreads.posix;

version (Posix):

version (OSX)
    enum O_CLOEXEC = 0x0100_0000;
else
    public import core.sys.posix.fcntl : O_CLOEXEC;

version (CRuntime_Musl)
{
    import core.sys.posix.sys.types : off_t, ssize_t;

extern (C) nothrow @nogc:
    int nice(int);
    ssize_t pread(int, void*, size_t, off_t);
    int truncate(scope const char*, off_t);
    int usleep(uint);
}
else
    public import core.sys.posix.unistd : nice, pread, truncate, usleep;
