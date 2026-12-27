/// Functions of the C library that druntime does not declare for musl, though musl has them.
module dreads.posix;

version (Posix):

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
