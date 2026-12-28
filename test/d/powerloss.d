/// For LD_PRELOAD: notes in $POWERLOSS what would be on the disk if the power went now. Of a
/// file, its bytes as of the last sync of it (in a file named by its identity); of a
/// directory, the names as of its last sync ("names"). power.d reads it.
/// (dub builds it with the tests, see dub.json)
module powerloss;

import core.atomic : atomicOp;
import core.stdc.stdio : FILE, fclose, fopen, fprintf, rename, snprintf;
import core.stdc.stdlib : abort, getenv;
import core.sys.posix.dirent;
import core.sys.posix.fcntl : O_CREAT, O_RDONLY, O_TRUNC, O_WRONLY, open;
import core.sys.posix.unistd : close, getpid, pread, write;

extern (C) nothrow @nogc:

private long syscall(long n, ...);
private enum SYS_fsync = 74, SYS_fdatasync = 75, SYS_statx = 332; // x86-64

private struct Statx // (linux/stat.h)
{
    uint mask, blksize;
    ulong attributes;
    uint nlink, uid, gid;
    ushort mode, pad0;
    ulong ino, size, blocks, attributesMask;
    long asec; uint ansec; int p1;
    long bsec; uint bnsec; int p2;
    ubyte[256] rest;
}

private shared int serial;

int fsync(int fd)
{
    note(fd);
    return cast(int) syscall(SYS_fsync, fd);
}

int fdatasync(int fd)
{
    note(fd);
    return cast(int) syscall(SYS_fdatasync, fd);
}

private bool stat(int dir, const char* name, ref Statx s)
{
    return syscall(SYS_statx, dir, name, 0x1000 /* AT_EMPTY_PATH */, 0xFFF, &s) == 0;
}

private void note(int fd)
{
    auto to = getenv("POWERLOSS");
    Statx s;
    if (to is null || !stat(fd, "", s))
        return;
    char[600] tmp = void, dst = void;
    snprintf(tmp.ptr, tmp.length, "%s/tmp.%d.%d", to, getpid(), atomicOp!"+="(serial, 1)); // (a rewrite forks)
    immutable kind = s.mode & 0xF000;
    if (kind == 0x8000)
    {
        immutable o = open(tmp.ptr, O_WRONLY | O_CREAT | O_TRUNC, 0x1A4);
        char[64] self = void;
        snprintf(self.ptr, self.length, "/proc/self/fd/%d", fd);
        immutable from = open(self.ptr, O_RDONLY); // (the log is open for writing only)
        if (from < 0 || o < 0)
            abort();
        ubyte[16_384] b = void;
        long at;
        for (ptrdiff_t n; (n = pread(from, b.ptr, b.length, at)) > 0; at += n)
            if (write(o, b.ptr, n) != n)
                abort();
        close(o);
        close(from);
        snprintf(dst.ptr, dst.length, "%s/%llu.%lld.%u", to, s.ino, s.bsec, s.bnsec);
    }
    else if (kind == 0x4000)
    {
        char[64] self = void;
        snprintf(self.ptr, self.length, "/proc/self/fd/%d", fd);
        auto d = opendir(self.ptr);
        auto f = fopen(tmp.ptr, "w");
        if (d is null || f is null)
            abort();
        while (auto e = readdir(d))
        {
            Statx t;
            if (stat(fd, e.d_name.ptr, t) && (t.mode & 0xF000) == 0x8000)
                fprintf(f, "%s %llu.%lld.%u\n", e.d_name.ptr, t.ino, t.bsec, t.bnsec);
        }
        closedir(d);
        fclose(f);
        snprintf(dst.ptr, dst.length, "%s/names", to);
    }
    else
        return;
    if (rename(tmp.ptr, dst.ptr) != 0)
        abort();
}
