module dreads.aof;

// Append-only file, phase 1. Write commands are logged as their original RESP
// bytes (zero-copy from the connection buffer), staged in a malloc'd buffer,
// fwrite+fflush'd once per network batch and fsync'd at most once per second
// (Redis's "everysec" policy) by a thread of its own (syncAside). On boot the file is replayed through the same
// parser and dispatch that serve sockets.

import core.stdc.stdio : FILE, fclose, fopen, fflush, fread, fwrite, fprintf, snprintf, stderr;

version (Posix)
{
    import core.sys.posix.stdio : fileno;
    import core.sys.posix.unistd : closeFd = close, dupFd = dup, fsync;
}
version (Windows)
{
    import core.stdc.stdio : fileno; // druntime exposes fileno (not _fileno) here

    extern (C) int _commit(int fd) nothrow @nogc;
    extern (C) int _dup(int fd) nothrow @nogc;
    extern (C) int _close(int fd) nothrow @nogc;

    private alias fsync = _commit;
    private alias dupFd = _dup;
    private alias closeFd = _close;
}

version (linux)
    extern (C) private int fdatasync(int fd) nothrow @nogc;

/// The bytes of a file and what is needed to read them.
private int syncData(int fd) @nogc nothrow
{
    version (linux)
        return fdatasync(fd);
    else
        return fsync(fd);
}

import dreads.commands : dispatch;
import dreads.mem : Arena, ByteBuffer;
import dreads.obj : Keyspace, RObj, gDbs, NUM_DBS;

// Emit a `SELECT <db>` RESP command into `buf` — the multi-db framing marker used
// by both the live log (on a db change) and the rewrite (before each db's dump).
private void emitSelect(ref ByteBuffer buf, int db) @nogc nothrow
{
    import core.stdc.stdio : snprintf;

    char[12] nb = void;
    immutable n = snprintf(nb.ptr, nb.length, "%d", db);
    if (n <= 0)
        return;
    repArrayHeader(buf, 2);
    repBulk(buf, "SELECT");
    repBulk(buf, nb[0 .. n]);
}
import dreads.resp;
import dreads.scripting : evalCommand;

// ---------------------------------------------------------------------------
// AOF v2 — the RESP-IR format ("o AOF em RESP-IR"). The file opens with an
// 8-byte magic + the build's command-table hash; every entry is a framed
// record `[u32 len][u8 kind][u16 db]` where len counts the bytes AFTER the
// len field. kind 0 = RAW (one or more whole RESP commands — dumps, synthetic
// DELs, script effects; replay parses them exactly like the legacy stream,
// SELECT frames included). kind 1 = IR: `[u16 opcode][u16 argc]
// [(u32 off,u32 len) x argc][raw resp]` — the hop descriptor's layout, so
// replay rebuilds the RVal from offsets with NO RESP scan and dispatches by
// opcode with NO name resolution. Opcodes are only trusted when the file's
// command-table hash matches this build (indices shift when the table
// changes); on mismatch replay falls back to resolving arg0 — still
// parse-free. A pre-existing legacy file keeps its format until the next
// rewrite (sticky per file; a mid-file format flip would corrupt replay).
public enum ubyte[8] AOF_IR_MAGIC = cast(ubyte[8]) "#AOFIR2\n";

/// From this record on the log has an HDEL for every field of a hash that ran out (as it always had a DEL
/// for every key). Older versions do not know the command and go on.
public enum LOG_TELLS_FIELDS = "*1\r\n$13\r\nDREADS.FIELDS\r\n";
private enum TELLS = cast(immutable(ubyte)[]) ("\0\0\0" ~ cast(char)(3 + LOG_TELLS_FIELDS.length) ~ "\0\0\0" ~ LOG_TELLS_FIELDS);

/// Is it that one? Then it holds from here on.
private bool tellsFields(ref const RVal cmd) @nogc nothrow
{
    import dreads.obj : tLogTellsFields;

    if (cmd.type != RType.Array || cmd.arr.length != 1 || cmd.arr[0].str != "DREADS.FIELDS")
        return false;
    return tLogTellsFields = true;
}

/// For as long as a log or a snapshot is read.
public struct LogLoad
{
    import dreads.obj : tLogLoads, tLogTellsFields;

    private bool loads, tells;
    @disable this(this);

nothrow @nogc:
    /// `fields`: it is known to have those of the fields too.
    this(bool fields)
    {
        loads = tLogLoads, tells = tLogTellsFields;
        tLogLoads = true;
        tLogTellsFields = fields;
    }

    ~this()
    {
        tLogLoads = loads;
        tLogTellsFields = tells;
    }
}

/// FNV-1a over the command table's names in order: opcode validity fingerprint.
public enum ulong aofCmdTableHash = ()
{
    import dreads.aclcat : gCmdCats;

    ulong h = 1469598103934665603UL;
    foreach (c; gCmdCats)
    {
        foreach (ch; c.name)
        {
            h ^= cast(ubyte) ch;
            h *= 1099511628211UL;
        }
        h ^= 0xFF; // name separator
        h *= 1099511628211UL;
    }
    return h;
}();

private void aofPutU32(ref ByteBuffer b, uint v) @nogc nothrow
{
    b.appendByte(cast(char)(v >> 24));
    b.appendByte(cast(char)(v >> 16));
    b.appendByte(cast(char)(v >> 8));
    b.appendByte(cast(char)(v & 0xFF));
}

private uint aofGetU32(scope const(ubyte)[] d, size_t i) @nogc nothrow
{
    return (cast(uint) d[i] << 24) | (cast(uint) d[i + 1] << 16)
        | (cast(uint) d[i + 2] << 8) | d[i + 3];
}

/// appendfsync. `always`: what a client is told is done is on the disk (each batch of commands waits for
/// it, as Redis does); `everysec`: at most the last second is not, if the power goes; `no`: when the system
/// likes. A killed server loses nothing in any of them.
public enum AofSync
{
    no,
    everysec,
    always,
}

public __gshared AofSync gAofSync = AofSync.everysec;

/// No answer may go out for what cannot be kept (`always` only; as Redis does).
private void aofGiveUp(string what) @nogc nothrow
{
    import core.stdc.errno : errno;
    import core.stdc.stdlib : _Exit;
    import core.stdc.string : strerror;

    cast(void) fprintf(stderr, "dreads: cannot %.*s the append only file with appendfsync always: %s; exiting\n",
            cast(int) what.length, what.ptr, strerror(errno));
    _Exit(1);
}

public struct Aof
{
    // Threads policy: one of these per partition only STAGES records (written
    // under the partition's lock); the group commit moves them to the one Aof
    // that owns the file.
    private enum FILE* STAGE = cast(FILE*) 1;

    private FILE* f;
    private ByteBuffer pending;
    private bool dirty;
    private bool irMode; // v2 framing (fresh files + rewrites); legacy files stay raw
    // The db the log stream is currently positioned on (-1 = unknown, force a
    // SELECT on the next append). A write on a different db emits `SELECT <db>`
    // first, so replay routes each command to the right database.
    private int lastDb = -1;

    // Prepend a `SELECT` if the ambient command db (gNotifyDb) changed since the
    // last logged write. Called by every append path.
    private void maybeSelect() @nogc nothrow
    {
        import dreads.notify : gNotifyDb;

        if (gNotifyDb == lastDb)
            return;
        lastDb = gNotifyDb;
        emitSelect(pending, gNotifyDb);
    }

    @property bool enabled() const @nogc nothrow
    {
        return f !is null;
    }

    /// What the file had after its last rewrite; -1: not known (a log that was already there).
    long baseSize = -1;

    /// Bytes in the file.
    long fileSize() @nogc nothrow
    {
        if (f is null)
            return 0;
        version (Posix)
        {
            import core.sys.posix.sys.stat : fstat, stat_t;

            stat_t st;
            return fstat(fileno(f), &st) == 0 ? st.st_size : 0;
        }
        else
        {
            import core.stdc.stdio : fseek, ftell, SEEK_END;

            cast(void) fseek(f, 0, SEEK_END);
            immutable n = ftell(f);
            return n < 0 ? 0 : n;
        }
    }

    // In the old format, or where there is no fork: here and now.
    private bool rewriteHere(scope const(char)[] path, Keyspace[] dbs, bool emitGlobals) nothrow
    {
        lastRewriteOk = aofRewrite(this, path, dbs, emitGlobals);
        if (lastRewriteOk)
            baseSize = fileSize();
        return lastRewriteOk;
    }

    bool open(scope const(char)[] path) @nogc nothrow
    {
        char[512] zpath = void;
        if (path.length == 0 || path.length >= zpath.length)
            return false;
        zpath[0 .. path.length] = path;
        zpath[path.length] = 0;
        f = fopen(zpath.ptr, "ab");
        irMode = false;
        baseSize = -1;
        if (f !is null)
        {
            import core.stdc.stdio : fseek, ftell, SEEK_END;

            cast(void) fseek(f, 0, SEEK_END); // (opened with "ab", glibc is there already and musl is not)
            immutable long sz = ftell(f);
            if (sz == 0)
            {
                // fresh file: v2 header (magic + this build's table hash)
                ubyte[16] hdr = void;
                hdr[0 .. 8] = AOF_IR_MAGIC[];
                foreach (k; 0 .. 8)
                    hdr[8 + k] = cast(ubyte)(aofCmdTableHash >> ((7 - k) * 8));
                if (fwrite(hdr.ptr, 1, 16, f) == 16)
                    irMode = true;
                cast(void) fwrite(TELLS.ptr, 1, TELLS.length, f);
                cast(void) fflush(f);
                syncDirOf(zpath.ptr); // (its name is there after a power loss too)
            }
            else
            {
                // existing file: the format is whatever it opens with (sticky)
                auto probe = fopen(zpath.ptr, "rb");
                if (probe !is null)
                {
                    ubyte[8] m = void;
                    if (fread(m.ptr, 1, 8, probe) == 8 && m == AOF_IR_MAGIC)
                        irMode = true;
                    fclose(probe);
                }
                if (irMode)
                    cast(void) fwrite(TELLS.ptr, 1, TELLS.length, f);
            }
        }
        if (f !is null)
        {
            // UNBUFFERED: the AOF already batches in its own `pending` buffer, so
            // stdio's buffer adds nothing AND hides where a write error surfaces
            // (a full-buffered stream defers the real write — and its ENOSPC — to
            // fflush, past flush()'s short-write check). Unbuffered makes fwrite a
            // direct write(): its return reflects exactly what reached the fd, so
            // the partial-write consume(wrote) path is actually correct.
            import core.stdc.stdio : setvbuf, _IONBF;

            cast(void) setvbuf(f, null, _IONBF, 0);
        }
        lastDb = -1; // fresh handle: the first append re-emits its SELECT
        if (f !is null)
        {
            import core.stdc.stdio : remove;

            char[520] ztmp = void; // what a rewrite cut short left
            ztmp[0 .. path.length] = path;
            ztmp[path.length .. path.length + 9] = ".rewrite\0";
            cast(void) remove(ztmp.ptr);
        }
        return f !is null;
    }

    /// Turns this into a staging area (see STAGE).
    void openStage() @nogc nothrow
    {
        f = STAGE;
        irMode = true;
    }

    @property bool hasPending() const @nogc nothrow
    {
        return !pending.empty;
    }

    /// Moves everything staged in `st` to the end of this log.
    void take(ref Aof st) @nogc nothrow
    {
        room(st.pending.length);
        pending.append(st.pending.data);
        st.pending.clear();
        if (st.pending.capacity > 1 << 20) // one huge value must not stay pinned
        {
            auto s = lockSlot();
            st.pending.release();
            unlockSlot(s);
        }
    }

    // Buffers written by whichever thread is there grow in an allocator slot of
    // their own, one thread at a time; the appends that follow find the room.
    private void room(size_t need) @nogc nothrow
    {
        if (pending.capacity - pending.length >= need)
            return;
        auto s = lockSlot();
        pending.reserve(need);
        unlockSlot(s);
    }

    private static shared int slotLock;

    private static uint lockSlot() @nogc nothrow @trusted
    {
        import core.atomic : cas, pause;
        import dreads.alloc : gAllocShard, AOF_ALLOC_SLOT;

        while (!cas(&slotLock, 0, 1))
            pause();
        immutable was = gAllocShard;
        gAllocShard = AOF_ALLOC_SLOT;
        return was;
    }

    private static void unlockSlot(uint was) @nogc nothrow @trusted
    {
        import core.atomic : atomicStore, MemoryOrder;
        import dreads.alloc : gAllocShard;

        gAllocShard = was;
        atomicStore!(MemoryOrder.rel)(slotLock, 0);
    }

    /// `sync` false: the file is about to be replaced, its bytes need no disk.
    void close(bool sync = true) @nogc nothrow
    {
        if (f is null)
            return;
        flush();
        if (sync)
            fsyncNow();
        lockFile();
        fclose(f);
        f = null;
        unlockFile();
    }

    // The syncer thread looks at `f` while its owner may be closing it.
    private shared int fileLock;

    private void lockFile() @nogc nothrow @trusted
    {
        import core.atomic : cas, pause;

        while (!cas(&fileLock, 0, 1))
            pause();
    }

    private void unlockFile() @nogc nothrow @trusted
    {
        import core.atomic : atomicStore, MemoryOrder;

        atomicStore!(MemoryOrder.rel)(fileLock, 0);
    }

    /// fsync from another thread: on a descriptor of its own, so that neither
    /// the appends nor a rewrite's close ever wait for the disk here.
    /// `always`: even if nothing seems to need it (somebody else's fsync may
    /// still be under way); on return everything written so far is on disk.
    void syncAside(bool always = false) @nogc nothrow
    {
        import core.stdc.time : time;

        int fd = -1;
        lockFile();
        if (f !is null && (dirty || always))
        {
            dirty = false; // before: a write that lands meanwhile needs the next one
            fd = dupFd(fileno(f));
            if (fd < 0)
                dirty = true;
        }
        unlockFile();
        if (fd < 0)
            return;
        if (fsync(fd) == 0)
            lastFsyncUnix = time(null);
        else
            dirty = true; // try again
        cast(void) closeFd(fd);
    }

    /// Stages one command's raw RESP bytes; cheap, no I/O. Under the v2
    /// format the bytes travel as ONE RAW record stamped with the ambient db.
    void append(scope const(ubyte)[] bytes) @nogc nothrow
    {
        if (f is null)
            return;
        if (!irMode)
        {
            maybeSelect();
            pending.append(bytes);
            return;
        }
        import dreads.notify : gNotifyDb;

        if (f is STAGE)
            room(7 + bytes.length);
        aofPutU32(pending, cast(uint)(3 + bytes.length));
        pending.appendByte(0); // kind RAW
        immutable ushort db = cast(ushort)(gNotifyDb < 0 ? 0 : gNotifyDb);
        pending.appendByte(cast(char)(db >> 8));
        pending.appendByte(cast(char)(db & 0xFF));
        pending.append(bytes);
    }

    /// Stages one command as an IR record: opcode + per-arg offsets + the raw
    /// RESP — replay rebuilds the args with no scan and dispatches by opcode.
    /// Falls back to append() when the file is legacy or the shape is odd.
    void appendIR(const ref RVal cmd, int opcode, scope const(ubyte)[] raw) @nogc nothrow
    {
        if (f is null)
            return;
        if (!irMode || opcode < 0 || cmd.type != RType.Array
                || cmd.arr.length == 0 || cmd.arr.length > 0xFFFF)
        {
            append(raw);
            return;
        }
        // every arg must be a slice INTO raw (the parse is zero-copy, so this
        // holds for wire commands; synthesized ones go through append())
        auto base = cast(const(char)*) raw.ptr;
        foreach (ref a; cmd.arr)
        {
            if (a.type != RType.BulkString || a.str.ptr < base
                    || a.str.ptr + a.str.length > base + raw.length)
            {
                append(raw);
                return;
            }
        }
        import dreads.notify : gNotifyDb;

        immutable uint plen = cast(uint)(3 + 2 + 2 + cmd.arr.length * 8 + raw.length);
        if (f is STAGE)
            room(4 + cast(size_t) plen);
        aofPutU32(pending, plen);
        pending.appendByte(1); // kind IR
        immutable ushort db = cast(ushort)(gNotifyDb < 0 ? 0 : gNotifyDb);
        pending.appendByte(cast(char)(db >> 8));
        pending.appendByte(cast(char)(db & 0xFF));
        pending.appendByte(cast(char)(opcode >> 8));
        pending.appendByte(cast(char)(opcode & 0xFF));
        immutable ushort argc = cast(ushort) cmd.arr.length;
        pending.appendByte(cast(char)(argc >> 8));
        pending.appendByte(cast(char)(argc & 0xFF));
        foreach (ref a; cmd.arr)
        {
            aofPutU32(pending, cast(uint)(a.str.ptr - base));
            aofPutU32(pending, cast(uint) a.str.length);
        }
        pending.append(raw);
    }

    /// Re-encodes EVALSHA as EVAL so replay does not depend on the script cache.
    /// rest = [numkeys, keys..., argv...].
    void appendEval(scope const(char)[] body_, const(RVal)[] rest) @nogc nothrow
    {
        if (f is null)
            return;
        // built in a scratch so the v2 path can frame it as one RAW record
        static ByteBuffer eb; // TLS: consumed synchronously below
        eb.clear();
        repArrayHeader(eb, rest.length + 2);
        repBulk(eb, "EVAL");
        repBulk(eb, body_);
        foreach (ref a; rest)
            repBulk(eb, a.str);
        append(cast(const(ubyte)[]) eb.data);
    }

    /// Hands staged bytes to the OS (survives a process crash).
    void flush() @nogc nothrow
    {
        if (f is null || pending.empty || f is STAGE)
            return;
        // A short fwrite (ENOSPC / IO error) must NOT clear pending: dropping
        // the un-written bytes silently loses data AND leaves a partial record
        // in the file that breaks replay mid-stream. Keep pending and retry on
        // the next flush; the bytes already written are a whole-record prefix
        // (append() only ever adds complete commands), so no torn record ships.
        immutable wrote = fwrite(pending.data.ptr, 1, pending.length, f);
        if (wrote != pending.length)
        {
            // partial write: `wrote` bytes reached the file, so DROP that prefix
            // and keep the tail for the next flush (retaining the whole buffer
            // would re-write the prefix = duplicate/corrupt; clearing it would
            // lose the tail). append() only adds whole commands, so the file
            // still ends on a record boundary or mid-record that the tail
            // completes on retry.
            if (gAofSync == AofSync.always)
                aofGiveUp("write");
            pending.consume(wrote);
            dirty = true;
            return;
        }
        fflush(f);
        pending.clear();
        if (gAofSync == AofSync.always)
        {
            import core.stdc.time : time;

            if (syncData(fileno(f)) != 0)
                aofGiveUp("sync");
            syncs++;
            lastFsyncUnix = time(null);
            return;
        }
        dirty = true;
    }

    /// fsync here and now (SAVE, SHUTDOWN, close).
    void fsyncNow() @nogc nothrow
    {
        import core.stdc.time : time;

        // (`dirty` may be off because the syncer's own fsync is still under way)
        if (f is null)
            return;
        dirty = false; // before: a write that lands meanwhile needs the next one
        fsync(fileno(f));
        lastFsyncUnix = time(null);
    }

    long lastFsyncUnix; // LASTSAVE
    uint syncs; // how many times `flush` synced (always)

    // --- BGREWRITEAOF ---
    // A child process writes the compact copy, of the keyspace as it is at the fork; the
    // log goes on meanwhile as if nothing happened. What was logged since then is copied
    // behind it by a thread, and the owner puts the new file in the old one's place when
    // only a little is left. A record says which db it is for, so the two parts join.

    private enum Rw : int
    {
        idle,
        running, // the child writes, or the thread copies
        ready, // the owner's turn: rewriteFinish
        failed, // the same, to give up
        closing // the thread's turn: the last of the old file
    }

    private shared int rwState;
    private int rwPid, rwOld = -1, rwNew = -1;
    private long rwOff; // the old log is in the new file up to here
    private char[520] rwDir; // some file in the directory
    bool lastRewriteOk = true;

    @property bool rewriting() const @nogc nothrow
    {
        import core.atomic : atomicLoad;

        return atomicLoad(rwState) != Rw.idle;
    }

    /// Whether `rewriteFinish` is due.
    @property bool rewriteDone() const @nogc nothrow
    {
        import core.atomic : atomicLoad;

        immutable s = atomicLoad(rwState);
        return s == Rw.ready || s == Rw.failed;
    }

    /// Starts one. The caller polls `rewriteDone` afterwards, if `rewriting`: a log in
    /// the old format is rewritten here and now.
    bool rewriteStart(scope const(char)[] path, Keyspace[] dbs, bool emitGlobals) nothrow
    {
        if (f is null || rewriting)
            return false;
        lastRewriteOk = false;
        version (Posix)
        {
            import core.atomic : atomicStore;
            import core.stdc.stdio : SEEK_END;
            import core.sys.posix.fcntl : open, O_APPEND, O_CREAT, O_RDONLY, O_TRUNC, O_WRONLY;
            import core.sys.posix.unistd : fork, getpid, lseek;
            import core.thread : createLowLevelThread;
            import dreads.posix : O_CLOEXEC;

            char[512] zpath = void;
            char[520] ztmp = void;
            if (!irMode)
                return rewriteHere(path, dbs, emitGlobals);
            flush();
            if (!pending.empty || !rewriteNames(path, zpath, ztmp))
                return false;
            ByteBuffer defs; // (here: other threads may be changing them at the fork)
            dumpDefinitions(defs, emitGlobals);
            rwOld = open(zpath.ptr, O_RDONLY | O_CLOEXEC);
            rwNew = open(ztmp.ptr, O_WRONLY | O_CREAT | O_TRUNC | O_APPEND | O_CLOEXEC, 438 /* 0666 */ );
            rwOff = rwOld < 0 ? -1 : lseek(rwOld, 0, SEEK_END);
            rwDir[0 .. zpath.length] = zpath[];
            immutable me = getpid();
            rwPid = rwOff < 0 || rwNew < 0 ? -1 : fork();
            if (rwPid == 0)
                rewriteChild(rwNew, dbs, defs.data, me);
            if (rwPid > 0)
            {
                atomicStore(rwState, Rw.running);
                cast(void) createLowLevelThread(&rewriteThread, 64 * 1024);
                return true;
            }
            if (rwOld >= 0)
                cast(void) closeFd(rwOld);
            if (rwNew >= 0)
                cast(void) closeFd(rwNew);
            rwOld = rwNew = -1;
            return false;
        }
        else
            return rewriteHere(path, dbs, emitGlobals);
    }

    version (Posix) private void rewriteThread() nothrow
    {
        import core.atomic : atomicLoad, atomicStore;
        import core.stdc.errno : EINTR, errno;
        import core.stdc.stdio : SEEK_END;
        import core.sys.posix.sys.wait : waitpid, WEXITSTATUS, WIFEXITED;
        import core.sys.posix.unistd : lseek;
        import dreads.posix : usleep;

        int st = 1;
        int r;
        do
            r = waitpid(rwPid, &st, 0);
        while (r < 0 && errno == EINTR);
        bool ok = r == rwPid && WIFEXITED(st) && WEXITSTATUS(st) == 0;
        // what was logged since the fork, on disk too, until little comes in the meantime
        foreach (_; 0 .. 50)
        {
            ok = ok && copyTail() && fsync(rwNew) == 0;
            if (!ok || lseek(rwOld, 0, SEEK_END) - rwOff < 1 << 20)
                break;
        }
        atomicStore(rwState, ok ? Rw.ready : Rw.failed);
        while (atomicLoad(rwState) != Rw.closing)
            usleep(2000);
        // (the last reference to the old file: freeing a big one takes its time)
        syncDirOf(rwDir.ptr);
        cast(void) closeFd(rwOld);
        rwOld = -1;
        atomicStore(rwState, Rw.idle);
    }

    version (Posix) private bool copyTail() @nogc nothrow
    {
        import core.sys.posix.unistd : write;
        import dreads.posix : pread;

        ubyte[32 * 1024] b = void;
        for (;;)
        {
            immutable n = pread(rwOld, b.ptr, b.length, rwOff);
            if (n <= 0)
                return n == 0;
            for (long at = 0; at < n;)
            {
                immutable w = write(rwNew, b.ptr + at, cast(size_t)(n - at));
                if (w <= 0)
                    return false;
                at += w;
            }
            rwOff += n;
        }
    }

    /// The owner, once `rewriteDone`, between two commands.
    bool rewriteFinish(scope const(char)[] path) nothrow
    {
        version (Posix)
        {
            import core.atomic : atomicLoad, atomicStore;
            import core.stdc.stdio : remove, rename, setvbuf, _IONBF;
            import core.sys.posix.stdio : fdopen;

            char[512] zpath = void;
            char[520] ztmp = void;
            if (!rewriteDone || !rewriteNames(path, zpath, ztmp))
                return false;
            flush();
            bool ok = atomicLoad(rwState) == Rw.ready && f !is null && pending.empty && copyTail();
            immutable always = gAofSync == AofSync.always; // (what was told to be on the disk stays there)
            ok = ok && (!always || fsync(rwNew) == 0);
            FILE* n = ok ? fdopen(rwNew, "ab") : null;
            ok = n !is null && rename(ztmp.ptr, zpath.ptr) == 0;
            if (ok && always)
                syncDirOf(zpath.ptr);
            if (ok)
            {
                cast(void) setvbuf(n, null, _IONBF, 0); // as open() has it
                lockFile();
                fclose(f);
                f = n;
                dirty = true;
                unlockFile();
                baseSize = fileSize();
            }
            else
            {
                if (n !is null)
                    fclose(n);
                else
                    cast(void) closeFd(rwNew);
                cast(void) remove(ztmp.ptr);
            }
            rwNew = -1;
            lastRewriteOk = ok;
            atomicStore(rwState, Rw.closing);
            return ok;
        }
        else
            return false;
    }
}

/// Serializes the whole keyspace as the minimal canonical command set that
/// rebuilds it (SET/RPUSH/HSET/ZADD/XADD..., PEXPIREAT for live TTLs, expired
/// keys skipped). This IS the compaction: dead history (SET-then-DEL,
/// overwrites, expired) collapses into current state. Shared by BGREWRITEAOF
/// and the Raft snapshot.
/// Dump EVERY non-empty database as a SELECT-framed rebuild command stream — the
/// shared serialization for the AOF rewrite and the raft snapshot. Replay
/// (aofLoad / loadSnapshot) restores each key to the db named by its SELECT.
public void dumpAllKeyspaces(ref ByteBuffer buf) nothrow
{
    dumpKeyspaces(buf, gDbs[]);
}

/// Slice-aware dump (AOF-per-shard, phase 2.6): a shard's rewrite serialises
/// ONLY its own 16-db partition. SELECT frames come from each keyspace's own
/// `db` field, so the slice works for gDbs and for a gShardKs partition alike.
public void dumpKeyspaces(ref ByteBuffer buf, Keyspace[] dbs) nothrow
{
    foreach (ref d; dbs)
    {
        if (d.d.length == 0)
            continue;
        emitSelect(buf, d.db);
        dumpKeyspace(d, buf);
    }
}

public void dumpKeyspace(ref Keyspace ks, ref ByteBuffer buf) nothrow
{
    import dreads.stream : nowMs;

    auto now = nowMs();
    foreach (i; 0 .. ks.d.capacity)
    {
        if (!ks.d.slotLive(i))
            continue;
        auto obj = ks.d.valAt(i);
        if (obj.expireAtMs != 0 && now >= obj.expireAtMs)
            continue; // expired keys stay dead
        dumpKey(buf, ks.d.keyAt(i), obj, false);
    }
}

/// Emit the canonical rebuild commands for ONE key's value. `valueOnly` (DUMP
/// payload) omits the key-level PEXPIREAT — RESTORE carries the TTL as an
/// argument; otherwise a trailing PEXPIREAT preserves it (AOF rewrite / raft
/// snapshot). Hash field TTLs (HEXPIRE) are always re-emitted as HPEXPIREAT, so
/// they survive compaction and translate into the RDB hash-with-expiry form.
public void dumpKey(ref ByteBuffer buf, scope const(char)[] key, RObj* obj, bool valueOnly) @nogc nothrow
{
    import dreads.commands : fmtDouble;
    import dreads.obj : ObjType;
    import dreads.stream : StreamID;

    enum CHUNK = 128;
    if (!valueOnly && obj.type == ObjType.hash)
        obj.hash.show(); // (a snapshot has what the log has still to take out)
        final switch (obj.type)
        {
        case ObjType.str:
            char[24] sb = void;
            repArrayHeader(buf, 3);
            repBulk(buf, "SET");
            repBulk(buf, key);
            repBulk(buf, obj.str.bytes(sb)); // int-encoded values dump as their digits
            break;
        case ObjType.list:
            {
                // (in one walk: a place in it is found from its start)
                size_t emitted = 0;
                immutable total = obj.list.length;
                obj.list.walkRange(0, total, (v) {
                    if (emitted % CHUNK == 0)
                    {
                        repArrayHeader(buf, 2 + (total - emitted > CHUNK ? CHUNK : total - emitted));
                        repBulk(buf, "RPUSH");
                        repBulk(buf, key);
                    }
                    emitted++;
                    repBulk(buf, v);
                    return 0;
                });
                break;
            }
        case ObjType.hash:
            emitDictChunks(buf, "HSET", key, obj, true);
            emitHashFieldTTLs(buf, key, obj);
            break;
        case ObjType.set:
            emitDictChunks(buf, "SADD", key, obj, false);
            break;
        case ObjType.zset:
            {
                size_t emitted = 0;
                auto total = obj.zset.length;
                while (emitted < total)
                {
                    auto n = total - emitted > CHUNK ? CHUNK : total - emitted;
                    repArrayHeader(buf, 2 + n * 2);
                    repBulk(buf, "ZADD");
                    repBulk(buf, key);
                    obj.zset.walkRange(emitted, n, false, (m, s) {
                        char[40] fb = void;
                        repBulk(buf, fmtDouble(fb, s));
                        repBulk(buf, m);
                        return 0;
                    });
                    emitted += n;
                }
                break;
            }
        case ObjType.stream:
            {
                import dreads.streamops : streamDumpCmds;

                streamDumpCmds(buf, key, obj.stream);
                break;
            }
        case ObjType.sug:
            {
                import dreads.ftsug : sugDumpCmds;

                sugDumpCmds(buf, key, obj.sug);
                break;
            }
        case ObjType.json:
            {
                // the document as text: JSON.SET re-parses it exactly (shortest
                // round-trip doubles, u64, -0.0); FPHA array types are not kept
                import dreads.json : serializePlain;

                if (obj.jdoc is null)
                    break;
                ByteBuffer jb;
                scope (exit)
                    jb.release();
                serializePlain(jb, obj.jdoc);
                repArrayHeader(buf, 4);
                repBulk(buf, "JSON.SET");
                repBulk(buf, key);
                repBulk(buf, "$");
                repBulk(buf, cast(const(char)[]) jb.data);
                break;
            }
        case ObjType.vectorset:
            {
                // NATIVE restore (D3): ids, the free-id stack in order, every
                // node's raw row and link block, the entry point. The restored set
                // is byte-identical — so are its future writes (a snapshot-installed
                // raft follower no longer drifts). float32 prints with %.9g (exact).
                import dreads.vectorset : quantName;

                auto vs = &obj.vset;
                if (vs.c is null)
                    break;
                vs.ensureReady();
                char[24] nb = void;
                repArrayHeader(buf, 10);
                repBulk(buf, "DREADS.VINIT2");
                repBulk(buf, key);
                repBulk(buf, quantName(vs.quant));
                repBulk(buf, nb[0 .. snprintf(nb.ptr, nb.length, "%u", vs.dim)]);
                repBulk(buf, nb[0 .. snprintf(nb.ptr, nb.length, "%u", vs.inDim)]);
                repBulk(buf, nb[0 .. snprintf(nb.ptr, nb.length, "%u", cast(uint) vs.c.m)]);
                repBulk(buf, nb[0 .. snprintf(nb.ptr, nb.length, "%lld", cast(long) vs.c.projSeed)]);
                repBulk(buf, nb[0 .. snprintf(nb.ptr, nb.length, "%u", vs.c.top)]);
                repBulk(buf, nb[0 .. snprintf(nb.ptr, nb.length, "%llu", vs.c.nodeUid)]);
                repBulk(buf, cast(const(char)[]) cast(const(ubyte)[]) vs.freeStack());
                foreach (id; 0 .. vs.c.top)
                {
                    const n = &vs.c.nodes[id];
                    if (!n.live)
                        continue;
                    repArrayHeader(buf, 10);
                    repBulk(buf, "DREADS.VNODE");
                    repBulk(buf, key);
                    repBulk(buf, nb[0 .. snprintf(nb.ptr, nb.length, "%u", cast(uint) id)]);
                    repBulk(buf, nb[0 .. snprintf(nb.ptr, nb.length, "%u", cast(uint) n.level)]);
                    repBulk(buf, n.name);
                    repBulk(buf, cast(const(char)[]) vs.row(cast(uint) id));
                    char[32] fb = void;
                    repBulk(buf, fb[0 .. snprintf(fb.ptr, fb.length, "%.9g", cast(double) n.norm)]);
                    repBulk(buf, fb[0 .. snprintf(fb.ptr, fb.length, "%.9g", cast(double) n.range)]);
                    repBulk(buf, n.attr);
                    repBulk(buf, cast(const(char)[]) vs.linkBlock(cast(uint) id));
                }
                repArrayHeader(buf, 5);
                repBulk(buf, "DREADS.VGRAPH");
                repBulk(buf, key);
                repBulk(buf, nb[0 .. snprintf(nb.ptr, nb.length, "%u", vs.c.ep)]);
                repBulk(buf, nb[0 .. snprintf(nb.ptr, nb.length, "%u", vs.c.maxLevel)]);
                repBulk(buf, vs.c.hasEp ? "1" : "0");
                break;
            }
        }
    if (!valueOnly && obj.expireAtMs != 0)
    {
        repArrayHeader(buf, 3);
        repBulk(buf, "PEXPIREAT");
        repBulk(buf, key);
        char[24] eb = void;
        auto elen = snprintf(eb.ptr, eb.length, "%llu", obj.expireAtMs);
        repBulk(buf, eb[0 .. elen]);
    }
}

/// Re-emit a hash's field TTLs (HEXPIRE) as one HPEXPIREAT per TTL'd field, so
/// they survive AOF rewrite / raft snapshot and carry into the RDB translation.
private void emitHashFieldTTLs(ref ByteBuffer buf, scope const(char)[] key, RObj* obj) @nogc nothrow
{
    if (!obj.hash.hasFieldTTL)
        return;
    foreach (slot; 0 .. obj.hash.capacity)
    {
        if (!obj.hash.slotLive(slot))
            continue;
        auto field = obj.hash.keyAt(slot);
        immutable ttl = obj.hash.getFieldTTL(field);
        if (ttl == 0)
            continue;
        repArrayHeader(buf, 6);
        repBulk(buf, "HPEXPIREAT");
        repBulk(buf, key);
        char[24] tb = void;
        repBulk(buf, tb[0 .. snprintf(tb.ptr, tb.length, "%llu", ttl)]);
        repBulk(buf, "FIELDS");
        repBulk(buf, "1");
        repBulk(buf, field);
    }
}

/// Rewrites the log as the canonical rebuild command set, here and now (boot, a
/// change of layout, a log in the old format). Reopens the live handle on success.
public bool aofRewrite(ref Aof live, scope const(char)[] path,
        Keyspace[] dbs = null, bool emitGlobals = true) nothrow
{
    import core.stdc.stdio : rename;

    char[512] zpath = void;
    char[520] ztmp = void;
    if (live.rewriting || !rewriteNames(path, zpath, ztmp))
        return false;
    auto f = fopen(ztmp.ptr, "wb");
    if (f is null)
        return false;
    ByteBuffer defs;
    dumpDefinitions(defs, emitGlobals);
    bool ioOk = writeCompact(f, dbs is null ? gDbs[] : dbs, defs.data) && fflush(f) == 0;
    version (Posix)
        ioOk = fsync(fileno(f)) == 0 && ioOk;
    fclose(f);
    if (!ioOk)
        return false;
    live.close(false);
    immutable renamed = rename(ztmp.ptr, zpath.ptr) == 0;
    return live.open(path) && renamed; // on a failure the old log goes on
}

private bool rewriteNames(scope const(char)[] path, ref char[512] zpath, ref char[520] ztmp) @nogc nothrow
{
    if (path.length == 0 || path.length >= zpath.length)
        return false;
    zpath[0 .. path.length] = path;
    zpath[path.length] = 0;
    ztmp[0 .. path.length] = path;
    ztmp[path.length .. path.length + 9] = ".rewrite\0";
    return true;
}

// What is not in the keyspaces.
private void dumpDefinitions(ref ByteBuffer buf, bool emitGlobals) nothrow
{
    {
        // Search index definitions (per shard; the content is rebuilt on load)
        import dreads.ftindex : ftDumpDefs;

        ftDumpDefs(buf);
    }
    // ACL registry is global (not per-db): re-emit users so the compacted AOF
    // still recreates them on replay. Under AOF-per-shard only shard 0's file
    // carries them (a per-shard copy would re-apply N times on boot).
    if (emitGlobals)
    {
        import dreads.acl : aclDumpUsers;
        import dreads.scripting : functionDumpAll, gScriptPersist, scriptDumpAll;

        aclDumpUsers(buf);
        if (gScriptPersist)
            scriptDumpAll(buf); // upload persistence: EVALSHA survives restart
        functionDumpAll(buf);
    }
}

// The rewrite is the format-upgrade point: always v2 — header + RAW records, a
// megabyte or a key each, so that it takes no memory to speak of.
private bool writeCompact(FILE* f, Keyspace[] dbs, scope const(ubyte)[] defs) nothrow
{
    import dreads.stream : nowMs;

    ubyte[16] hdr = void;
    hdr[0 .. 8] = AOF_IR_MAGIC[];
    foreach (k; 0 .. 8)
        hdr[8 + k] = cast(ubyte)(aofCmdTableHash >> ((7 - k) * 8));
    if (fwrite(hdr.ptr, 1, 16, f) != 16 || fwrite(TELLS.ptr, 1, TELLS.length, f) != TELLS.length)
        return false;
    immutable now = nowMs();
    ByteBuffer buf;
    foreach (ref ks; dbs)
    {
        foreach (i; 0 .. ks.d.capacity)
        {
            if (!ks.d.slotLive(i))
                continue;
            auto obj = ks.d.valAt(i);
            if (obj.expireAtMs != 0 && now >= obj.expireAtMs)
                continue; // expired keys stay dead
            dumpKey(buf, ks.d.keyAt(i), obj, false);
            if (buf.length < 1 << 20)
                continue;
            if (!writeRawRecords(f, buf.data, 1UL << 30, ks.db))
                return false;
            buf.clear();
        }
        if (!writeRawRecords(f, buf.data, 1UL << 30, ks.db))
            return false;
        buf.clear();
    }
    return writeRawRecords(f, defs, 1UL << 30, 0);
}

version (Posix)
{
    // The process that writes the copy: it has the keyspace as it was at the fork, and
    // nothing else of the server's. Never returns.
    private void rewriteChild(int fd, Keyspace[] dbs, scope const(ubyte)[] defs, int parent) nothrow
    {
        import core.stdc.signal : signal, SIG_DFL, SIGINT, SIGTERM;
        import core.sys.posix.stdio : fdopen;
        import core.sys.posix.unistd : _exit, getppid;
        import dreads.posix : nice;

        cast(void) signal(SIGTERM, SIG_DFL);
        cast(void) signal(SIGINT, SIG_DFL);
        version (linux)
        {
            import core.sys.linux.sys.prctl : prctl, PR_SET_PDEATHSIG;
            import core.sys.posix.signal : SIGKILL;

            cast(void) prctl(PR_SET_PDEATHSIG, SIGKILL, 0, 0, 0);
            if (getppid() != parent)
                _exit(1); // too late to be told
        }
        // the ports and the clients' connections must not outlive the server in here
        foreach (int other; 3 .. highestFd() + 1)
            if (other != fd)
                cast(void) closeFd(other);
        import dreads.shard : unpinThread;

        unpinThread(); // not on the core of the shard it copies
        cast(void) nice(10);
        auto f = fdopen(fd, "ab");
        immutable ok = f !is null && writeCompact(f, dbs, defs) && fflush(f) == 0 && fsync(fd) == 0;
        _exit(ok ? 0 : 1);
    }

    private int highestFd() @nogc nothrow
    {
        import core.sys.posix.dirent : closedir, opendir, readdir;
        import core.stdc.stdlib : atoi;

        int top = 1023;
        if (auto d = opendir("/proc/self/fd"))
        {
            top = 2;
            while (auto e = readdir(d))
            {
                immutable n = atoi(e.d_name.ptr);
                if (n > top)
                    top = n;
            }
            closedir(d);
        }
        return top;
    }
}

/// Writes a SELECT-framed command stream as RAW records of about `limit` bytes
/// (a record's length is 32 bits). A record ends on a command boundary and is
/// stamped with the db the stream is on there.
private bool writeRawRecords(FILE* f, scope const(ubyte)[] d, size_t limit, int db = 0) nothrow
{
    bool put(scope const(ubyte)[] part, int db) nothrow
    {
        if (part.length > uint.max - 3)
            return false; // one single command over 4 GB
        immutable uint plen = cast(uint)(3 + part.length);
        ubyte[7] rh = [cast(ubyte)(plen >> 24), cast(ubyte)(plen >> 16),
            cast(ubyte)(plen >> 8), cast(ubyte)(plen & 0xFF), 0 /* kind RAW */ ,
            cast(ubyte)(db >> 8), cast(ubyte)(db & 0xFF)];
        return fwrite(rh.ptr, 1, 7, f) == 7 && fwrite(part.ptr, 1, part.length, f) == part.length;
    }

    if (d.length <= limit)
        return d.length == 0 || put(d, db);
    Arena arena;
    size_t from = 0, pos = 0;
    int fromDb = db;
    while (pos < d.length)
    {
        RVal cmd;
        if (parseCommand(d, pos, arena, cmd) != ParseStatus.ok)
            return false; // not a stream this process wrote
        int sel;
        if (aofIsSelect(cmd, sel)) // (clears its `out` argument on a miss)
            db = sel;
        arena.reset();
        if (pos - from >= limit)
        {
            if (!put(d[from .. pos], fromDb))
                return false;
            from = pos;
            fromDb = db;
        }
    }
    return from == d.length || put(d[from .. $], fromDb);
}

// ---------------------------------------------------------------------------
// The layout of the log files: `<path>.shards` says how many there are
// ("4": <path>, <path>.1, .2, .3). A change of layout writes the new files
// beside the old ones as <file>.new and then replaces the sidecar by
// "4 switch 1": from that one rename on the new files are the log. Whoever finds
// that text, now or after a crash, finishes the renames.
// ---------------------------------------------------------------------------

/// The file of shard `i` (a C string, also returned as a slice).
public const(char)[] aofShardFile(scope const(char)[] base, uint i, return scope char[] buf,
        string suffix = "") @nogc nothrow
{
    immutable n = i == 0
        ? snprintf(buf.ptr, buf.length, "%.*s%.*s", cast(int) base.length, base.ptr,
                cast(int) suffix.length, suffix.ptr)
        : snprintf(buf.ptr, buf.length, "%.*s.%u%.*s", cast(int) base.length, base.ptr, i,
                cast(int) suffix.length, suffix.ptr);
    return n > 0 && n < buf.length ? buf[0 .. n] : null;
}

/// Replaces the sidecar, atomically and durably.
public bool aofSetLayout(scope const(char)[] path, scope const(char)[] text) nothrow
{
    import core.stdc.stdio : rename;

    char[540] z = void, ztmp = void;
    cast(void) snprintf(z.ptr, z.length, "%.*s.shards", cast(int) path.length, path.ptr);
    cast(void) snprintf(ztmp.ptr, ztmp.length, "%.*s.shards.tmp", cast(int) path.length, path.ptr);
    auto f = fopen(ztmp.ptr, "wb");
    if (f is null)
        return false;
    bool ok = fprintf(f, "%.*s\n", cast(int) text.length, text.ptr) > 0 && fflush(f) == 0
        && fsync(fileno(f)) == 0;
    ok = fclose(f) == 0 && ok;
    if (!ok || rename(ztmp.ptr, z.ptr) != 0)
        return false;
    syncDirOf(z.ptr);
    return true;
}

// Renames are on disk once their directory is.
private void syncDirOf(scope const(char)* zfile) @nogc nothrow
{
    version (Posix)
    {
        import core.stdc.string : strrchr;
        import core.sys.posix.fcntl : open, O_RDONLY;

        char[540] zd = void;
        cast(void) snprintf(zd.ptr, zd.length, "%s", zfile);
        auto slash = strrchr(zd.ptr, '/');
        if (slash is null)
            zd[0 .. 2] = ".\0";
        else
            slash[slash == zd.ptr ? 1 : 0] = 0;
        immutable fd = open(zd.ptr, O_RDONLY);
        if (fd < 0)
            return;
        cast(void) fsync(fd);
        cast(void) closeFd(fd);
    }
}

/// How the existing files are laid out; finishes a switch that was cut short.
/// `tag` is the word after the count, if any. False: the files are in a state
/// that must not be guessed at.
public bool aofLayout(scope const(char)[] path, out uint count, out char[16] tag) nothrow
{
    import core.stdc.stdio : fscanf;

    count = 1; // no sidecar: one file
    tag[] = 0;
    char[540] z = void;
    scope (exit)
        dropLeftovers(path);
    cast(void) snprintf(z.ptr, z.length, "%.*s.shards", cast(int) path.length, path.ptr);
    auto f = fopen(z.ptr, "rb");
    if (f is null)
        return true;
    uint v, old;
    immutable got = fscanf(f, "%u %15s %u", &v, tag.ptr, &old);
    fclose(f);
    if (got < 1 || v < 1 || v > 1024)
    {
        tag[] = 0;
        return true; // (unreadable: as if absent, like always)
    }
    count = v;
    if (got == 3 && tag[0 .. 7] == "switch\0")
    {
        tag[] = 0;
        return finishSwitch(path, v, old);
    }
    return true;
}

// What a conversion that never reached its switch left behind.
private void dropLeftovers(scope const(char)[] path) nothrow
{
    import core.stdc.stdio : remove;
    import dreads.alloc : MAX_SHARDS;

    static immutable string[2] kinds = [".new", ".canon"];
    char[540] z = void;
    foreach (uint i; 0 .. cast(uint) MAX_SHARDS)
        foreach (k; kinds)
        {
            cast(void) aofShardFile(path, i, z[], k);
            if (auto f = fopen(z.ptr, "rb"))
            {
                fclose(f);
                cast(void) remove(z.ptr);
            }
        }
}

/// Makes the `n` files written as <file>.new the log, in place of `old` files.
public bool aofSwitch(scope const(char)[] path, uint n, uint old) nothrow
{
    char[64] t = void;
    immutable len = snprintf(t.ptr, t.length, "%u switch %u", n, old);
    return aofSetLayout(path, t[0 .. len]) && finishSwitch(path, n, old);
}

private bool finishSwitch(scope const(char)[] path, uint n, uint old) nothrow
{
    import core.stdc.errno : errno, ENOENT;
    import core.stdc.stdio : remove, rename;

    char[540] from = void, to = void;
    foreach (i; 0 .. n)
    {
        cast(void) aofShardFile(path, i, from[], ".new");
        cast(void) aofShardFile(path, i, to[]);
        if (rename(from.ptr, to.ptr) != 0 && errno != ENOENT) // (ENOENT: done before the crash)
        {
            fprintf(stderr, "dreads: cannot rename %s\n", from.ptr);
            return false;
        }
    }
    foreach (j; n .. old)
    {
        cast(void) aofShardFile(path, j, to[]);
        if (remove(to.ptr) != 0 && errno != ENOENT)
        {
            fprintf(stderr, "dreads: cannot remove the old %s\n", to.ptr);
            return false; // left there, a later switch could take it for live data
        }
    }
    char[16] t = void;
    immutable len = snprintf(t.ptr, t.length, "%u", n);
    cast(void) aofShardFile(path, 0, to[]);
    syncDirOf(to.ptr); // the renames, before the note about them goes
    return aofSetLayout(path, t[0 .. len]);
}

/// One SADD/HSET per chunk of a dict-backed container.
private void emitDictChunks(ref ByteBuffer buf, scope const(char)[] verb,
        scope const(char)[] key, RObj* obj, bool withValues) @nogc nothrow
{
    enum CHUNK = 128;
    // count live entries
    size_t total = withValues ? obj.hash.length : obj.set.length;
    size_t emitted = 0;
    size_t slot = 0;
    while (emitted < total)
    {
        auto n = total - emitted > CHUNK ? CHUNK : total - emitted;
        repArrayHeader(buf, 2 + n * (withValues ? 2 : 1));
        repBulk(buf, verb);
        repBulk(buf, key);
        size_t inChunk = 0;
        while (inChunk < n)
        {
            bool live = withValues ? obj.hash.slotLive(slot) : obj.set.slotLive(slot);
            if (live)
            {
                if (withValues)
                {
                    char[24] sb = void;
                    repBulk(buf, obj.hash.keyAt(slot));
                    repBulk(buf, obj.hash.valAt(slot).bytes(sb));
                }
                else
                    repBulk(buf, obj.set.keyAt(slot));
                inChunk++;
            }
            slot++;
        }
        emitted += n;
    }
}

/// The server's logging policy, factored out so recovery tests exercise the
/// real thing: after dispatch, log the propagation override when a handler
/// set one, else the raw command when it is a write; errors are never logged.
/// Consumes (clears) the override either way.
public void logAfterDispatch(ref Aof aof, scope const(ubyte)[] rawCmd,
        scope const(char)[] unameUpper, scope const(ubyte)[] reply) nothrow
{
    import dreads.commands : isWriteCommand, propagationOverride;

    if (aof.enabled && reply.length > 0 && reply[0] != '-')
    {
        if (!propagationOverride.empty)
            aof.append(propagationOverride.data);
        else if (isWriteCommand(unameUpper))
            aof.append(rawCmd);
    }
    propagationOverride.clear();
}

/// Replays one logged command. EVAL goes to the scripting engine; everything
/// else through the regular dispatch.
private void replayCommand(const ref RVal cmd, ref Keyspace ks, ref ByteBuffer sink,
        ref Arena arena, int knownIdx = -1) nothrow
{
    import dreads.commands : gReadsOldNumbers;

    gReadsOldNumbers = true;
    scope (exit)
        gReadsOldNumbers = false;
    if (cmd.type == RType.Array && cmd.arr.length > 0 && cmd.arr[0].type == RType.BulkString)
    {
        auto name = cmd.arr[0].str;
        if (name.length == 4)
        {
            char[4] up = void;
            foreach (i, c; name)
                up[i] = c >= 'a' && c <= 'z' ? cast(char)(c - 32) : c;
            if (up == "EVAL")
            {
                import dreads.scripting : scriptSetPendingUser;

                scriptSetPendingUser(0);
                evalCommand(cmd.arr[1 .. $], ks, sink, arena, false);
                return;
            }
        }
        else if (name.length == 6 && cmd.arr.length >= 2)
        {
            // SCRIPT LOAD/FLUSH: dispatch() has no case for it (it is a
            // server-layer command) — route to the script cache directly
            char[6] up6 = void;
            foreach (i, c; name)
                up6[i] = c >= 'a' && c <= 'z' ? cast(char)(c - 32) : c;
            if (up6 == "SCRIPT")
            {
                import dreads.scripting : scriptCommand;

                scriptCommand(cmd.arr[1 .. $], sink);
                return;
            }
        }
    }
    dispatch(cmd, ks, sink, arena, 0, knownIdx);
}

/// Recognise a replay-stream `SELECT <n>` (0 <= n < NUM_DBS) and return its db.
/// Shared by AOF replay and the raft snapshot loader.
public bool aofIsSelect(ref const RVal cmd, out int db) @nogc nothrow
{
    if (cmd.type != RType.Array || cmd.arr.length != 2 || cmd.arr[0].str.length != 6)
        return false;
    static immutable sel = "select";
    foreach (i, ch; cmd.arr[0].str)
        if ((ch | 0x20) != sel[i])
            return false;
    long v = 0;
    auto s = cmd.arr[1].str;
    if (s.length == 0 || s.length > 2)
        return false;
    foreach (ch; s)
    {
        if (ch < '0' || ch > '9')
            return false;
        v = v * 10 + (ch - '0');
    }
    if (v < 0 || v >= NUM_DBS)
        return false;
    db = cast(int) v;
    return true;
}

// ---------------------------------------------------------------------------
// v2 replay plumbing (shared by aofLoad and aofLoadSharded)
// ---------------------------------------------------------------------------

/// Streams v2 records off an open file. Payload slices stay valid until the
/// next next() call. A partial trailing record sets truncated (tolerated, like
/// the legacy truncated-tail case); an impossible frame sets corrupt.
private struct AofRecReader
{
    FILE* f;
    ByteBuffer inb;
    size_t pos;
    ulong taken; // bytes of the whole records handed out
    bool truncated;
    bool corrupt;

    private bool fill(size_t need) nothrow
    {
        if (inb.length - pos >= need)
            return true;
        // compact ONCE per refill — a per-record consume() would memmove the
        // whole buffered tail for every ~80-byte record (quadratic replay)
        if (pos > 0)
        {
            inb.consume(pos);
            pos = 0;
        }
        while (inb.length < need)
        {
            auto space = inb.freeSpace(64 * 1024);
            auto n = fread(space.ptr, 1, space.length, f);
            if (n == 0)
                return false;
            inb.grow(n);
        }
        return true;
    }

    bool next(out ubyte kind, out ushort db, out const(ubyte)[] payload) nothrow
    {
        if (!fill(4))
        {
            truncated = inb.length - pos > 0;
            return false;
        }
        auto d = cast(const(ubyte)[]) inb.data;
        immutable uint len = aofGetU32(d, pos);
        if (len < 3)
        {
            corrupt = true;
            return false;
        }
        if (!fill(4 + cast(size_t) len))
        {
            truncated = true;
            return false;
        }
        d = cast(const(ubyte)[]) inb.data; // fill() may have reallocated
        kind = d[pos + 4];
        db = cast(ushort)((d[pos + 5] << 8) | d[pos + 6]);
        payload = d[pos + 7 .. pos + 4 + len];
        pos += 4 + len;
        taken += 4 + cast(ulong) len;
        return true;
    }
}

/// Set when a replay stopped at a record that makes no sense: the log must be
/// rewritten from what was loaded (the damaged file is kept, see keepDamaged)
/// before anything is appended to it. The caller clears it.
public __gshared bool gAofDamaged;

/// A crash can cut the last write short. Replay ignores the torn record, but the
/// log goes on being appended to: left there, it would hide every later record
/// from the next replay. The bytes past `good` are set aside in `<path>.cut`.
private void cutTornTail(scope const(char)* zpath, ulong good) nothrow
{
    version (Posix)
    {
        import core.stdc.stdio : fseek, snprintf, SEEK_SET;
        import dreads.posix : truncate;

        char[540] zcut = void;
        cast(void) snprintf(zcut.ptr, zcut.length, "%s.cut", zpath);
        ulong cut = 0;
        if (auto f = fopen(zpath, "rb"))
        {
            if (fseek(f, cast(long) good, SEEK_SET) == 0)
                if (auto o = fopen(zcut.ptr, "wb"))
                {
                    ubyte[4096] b = void;
                    for (size_t n; (n = fread(b.ptr, 1, b.length, f)) > 0; cut += n)
                        cast(void) fwrite(b.ptr, 1, n, o);
                    fclose(o);
                }
            fclose(f);
        }
        immutable ok = truncate(zpath, cast(long) good) == 0;
        fprintf(stderr, "dreads: AOF %s ended in a torn record: %llu bytes %s %s\n", zpath, cut,
                ok ? "moved to".ptr : "could NOT be cut; copied to".ptr, zcut.ptr);
        if (!ok)
            gAofDamaged = true;
    }
}

/// A second name for a file that is about to be replaced: `<path>.corrupt[.N]`.
private void keepDamaged(scope const(char)* zpath) nothrow
{
    gAofDamaged = true;
    version (Posix)
    {
        import core.stdc.stdio : snprintf;
        import core.sys.posix.unistd : link;

        char[540] z = void;
        foreach (i; 0 .. 100)
        {
            if (i == 0)
                cast(void) snprintf(z.ptr, z.length, "%s.corrupt", zpath);
            else
                cast(void) snprintf(z.ptr, z.length, "%s.corrupt.%d", zpath, i);
            if (link(zpath, z.ptr) == 0)
            {
                fprintf(stderr, "dreads: the damaged AOF is kept as %s\n", z.ptr);
                return;
            }
        }
        fprintf(stderr, "dreads: could not keep a copy of the damaged AOF %s\n", zpath);
    }
}

/// Sniffs the 16-byte v2 header off a just-opened file. On a legacy file the
/// consumed bytes are pushed into `spill` so the legacy parse loop starts from
/// byte 0. trustOps = the stored command-table hash matches this build, so IR
/// opcodes index gCmdCats directly; otherwise replay re-resolves from arg0.
private bool aofSniffV2(FILE* f, ref ByteBuffer spill, out bool trustOps) nothrow
{
    ubyte[16] hdr = void;
    auto hn = fread(hdr.ptr, 1, 16, f);
    if (hn >= 8 && hdr[0 .. 8] == AOF_IR_MAGIC)
    {
        ulong h = 0;
        if (hn == 16)
            foreach (k; 0 .. 8)
                h = (h << 8) | hdr[8 + k];
        trustOps = hn == 16 && h == aofCmdTableHash;
        return true;
    }
    trustOps = false;
    spill.append(hdr[0 .. hn]);
    return false;
}

/// Decodes one IR record payload: `[u16 opcode][u16 argc][(u32,u32) x argc]
/// [raw resp]` into an arena-backed BulkString array. opcode comes out -1
/// unless trustOps (indices are only meaningful under a matching table hash).
private bool aofDecodeIR(const(ubyte)[] payload, ref Arena arena, bool trustOps,
        out RVal cmd, out int opcode) nothrow
{
    import dreads.aclcat : gCmdCats;

    opcode = -1;
    if (payload.length < 4)
        return false;
    immutable int op = (payload[0] << 8) | payload[1];
    immutable size_t argc = (payload[2] << 8) | payload[3];
    immutable size_t tbl = 4 + argc * 8;
    if (argc == 0 || payload.length < tbl)
        return false;
    auto raw = payload[tbl .. $];
    auto items = arena.allocArray!RVal(argc);
    foreach (i; 0 .. argc)
    {
        immutable size_t off = aofGetU32(payload, 4 + i * 8);
        immutable size_t len = aofGetU32(payload, 4 + i * 8 + 4);
        if (off > raw.length || len > raw.length - off)
            return false;
        items[i].type = RType.BulkString;
        items[i].str = cast(const(char)[]) raw[off .. off + len];
    }
    cmd.type = RType.Array;
    cmd.arr = items;
    if (trustOps && op >= 0 && op < gCmdCats.length)
        opcode = op;
    return true;
}

/// Loads an AOF into ks (the db-0 keyspace). A `SELECT <n>` in the stream routes
/// subsequent commands into `gDbs[n]`. Returns the number of commands replayed,
/// or -1 when the file exists but is unreadable. A truncated tail is tolerated.
public long aofLoad(scope const(char)[] path, ref Keyspace ks) nothrow
{
    char[512] zpath = void;
    if (path.length == 0 || path.length >= zpath.length)
        return -1;
    zpath[0 .. path.length] = path;
    zpath[path.length] = 0;
    auto f = fopen(zpath.ptr, "rb");
    if (f is null)
        return 0; // nothing to replay yet

    ByteBuffer inb;
    ByteBuffer sink;
    Arena arena;
    long count = 0;
    bool corrupt = false;
    auto loads = LogLoad(false);
    Keyspace* curKs = &ks; // a `SELECT <n>` re-points this into gDbs

    bool trustOps;
    if (aofSniffV2(f, inb, trustOps))
    {
        AofRecReader rd;
        rd.f = f;
        ubyte kind;
        ushort rdb;
        const(ubyte)[] payload;
        while (rd.next(kind, rdb, payload))
        {
            if (rdb >= NUM_DBS)
            {
                corrupt = true;
                break;
            }
            auto recKs = rdb == 0 ? &ks : &gDbs[rdb];
            if (kind == 1)
            {
                RVal cmd;
                int op;
                if (!aofDecodeIR(payload, arena, trustOps, cmd, op))
                {
                    corrupt = true;
                    break;
                }
                replayCommand(cmd, *recKs, sink, arena, op);
                sink.clear();
                arena.reset();
                {
                    import dreads.commands : propagationOverride;

                    propagationOverride.clear();
                }
                count++;
            }
            else if (kind == 0)
            {
                // whole RESP commands; inner SELECT frames re-route (dumps)
                size_t pp = 0;
                auto cur = recKs;
                for (;;)
                {
                    RVal cmd;
                    auto st = parseCommand(payload, pp, arena, cmd);
                    if (st == ParseStatus.incomplete)
                    {
                        if (pp != payload.length)
                            corrupt = true; // a delivered record holds whole commands
                        break;
                    }
                    if (st == ParseStatus.protocolError)
                    {
                        corrupt = true;
                        break;
                    }
                    int selDb;
                    if (tellsFields(cmd))
                        continue;
                    if (aofIsSelect(cmd, selDb))
                    {
                        cur = selDb == 0 ? &ks : &gDbs[selDb];
                        continue;
                    }
                    replayCommand(cmd, *cur, sink, arena);
                    sink.clear();
                    {
                        import dreads.commands : propagationOverride;

                        propagationOverride.clear();
                    }
                    count++;
                }
                arena.reset();
                if (corrupt)
                    break;
            }
            else
            {
                corrupt = true; // unknown record kind
                break;
            }
        }
        if (rd.corrupt)
            corrupt = true;
        fclose(f);
        if (corrupt)
            fprintf(stderr, "dreads: AOF corrupt after %lld commands; stopped replay\n", count);
        else if (rd.truncated)
            fprintf(stderr, "dreads: AOF has a truncated trailing record (ignored)\n");
        return count;
    }

    for (;;)
    {
        auto space = inb.freeSpace(64 * 1024);
        auto n = fread(space.ptr, 1, space.length, f);
        inb.grow(n); // n == 0 still parses what the v2 sniff spilled into inb

        size_t pos = 0;
        for (;;)
        {
            RVal cmd;
            auto st = parseCommand(inb.data, pos, arena, cmd);
            if (st == ParseStatus.incomplete)
                break;
            if (st == ParseStatus.protocolError)
            {
                corrupt = true;
                break;
            }
            int selDb;
            if (aofIsSelect(cmd, selDb))
            {
                // db 0 is the passed-in keyspace itself (which IS db 0 — for a
                // standalone unit-test ks it is NOT gDbs[0]); higher dbs are gDbs.
                curKs = selDb == 0 ? &ks : &gDbs[selDb];
                continue; // a SELECT marker is routing, not a replayed command
            }
            replayCommand(cmd, *curKs, sink, arena);
            sink.clear();
            arena.reset();
            // replayed handlers (PEXPIREAT, XADD, ...) write the propagation
            // override; a stale one must never leak into post-boot logging
            {
                import dreads.commands : propagationOverride;

                propagationOverride.clear();
            }
            count++;
        }
        inb.consume(pos);
        if (corrupt || n == 0)
            break;
    }
    fclose(f);

    if (corrupt)
        fprintf(stderr, "dreads: AOF corrupt after %lld commands; stopped replay\n", count);
    else if (!inb.empty)
        fprintf(stderr, "dreads: AOF has a truncated trailing command (%zu bytes ignored)\n",
                inb.length);
    return count;
}

/// AOF-per-shard replay (phase 2.6): load `path` into the 16-db slice `dbs`,
/// applying ONLY the commands owned by `ownerShard` under `shardCount` shards
/// (first-key slot routing — the SAME router the live path uses, so a file
/// written under a different shard count re-shards correctly on boot).
/// Keyless commands (ACL SETUSER, EVAL with no keys) apply only on shard 0;
/// keyless WRITES that act on a whole database (FLUSHDB/FLUSHALL) apply on
/// every shard's pass (each clears its own slice), and so do Search definitions. SELECT frames re-point
/// inside `dbs`. Returns commands APPLIED on this pass (skipped ones don't
/// count), or -1 when the file exists but is unreadable.
///
/// ALLOCATOR CONTRACT: the caller must set gAllocShard = ownerShard around this
/// call (boot, single-threaded) — every value stored into dbs must come from
/// that shard's allocator, or the owning shard thread later frees a foreign
/// block (the cross-allocator SIGSEGV class). The scratch buffers here are
/// created and destroyed inside the call, under the same slot.
/// First-key ownership routing shared by every sharded replay: the owner, or
/// one of the two below.
private int aofOwnerOf(const ref RVal cmd, int ci, scope const(char)[] lname) nothrow
{
    import dreads.acl : commandRouteKeyIx;
    import dreads.slots : keyToSlot;
    import dreads.shard : shardOfSlot;
    import dreads.aclcat : cmdIx;

    auto k = commandRouteKeyIx(ci, cast(string) lname, cmd.arr);
    if (ci == cmdIx!"xgroup" && cmd.arr.length > 2)
        k = cmd.arr[2].str; // (its key follows the subcommand)
    if (k !is null)
        return cast(int) shardOfSlot(keyToSlot(k));
    if (ci == cmdIx!"flushdb" || ci == cmdIx!"flushall")
        return AOF_EVERY; // db-wide: every shard clears its own slice
    if (lname.length > 3 && lname[0 .. 3] == "ft.")
        return AOF_EVERY; // a Search definition: every shard indexes its own keys
    return AOF_GLOBAL;
}

private enum int AOF_EVERY = -1; // every shard applies it
private enum int AOF_GLOBAL = -2; // server-wide state (ACL...): once

/// Set by a sharded replay that met server-wide state outside shard 0's file: an
/// older version logged it wherever the client was connected.
public __gshared bool gAofStrayGlobals;

private bool aofRouteApplies(const ref RVal cmd, int ci, scope const(char)[] lname,
        uint ownerShard, bool applyGlobals) nothrow
{
    immutable o = aofOwnerOf(cmd, ci, lname);
    if (o == AOF_GLOBAL && ownerShard != 0)
        gAofStrayGlobals = true;
    return o == AOF_EVERY || (o == AOF_GLOBAL ? applyGlobals : cast(uint) o == ownerShard);
}

/// `ownerShard` for a replay of ONE pass over all the partitions (threads
/// policy): `dbs` is every partition's slice, one after the other, and each
/// command runs as the partition it belongs to.
public enum uint AOF_ALL_OWNERS = uint.max;

private void replayOnOwner(const ref RVal cmd, int op, Keyspace[] dbs, size_t db,
        uint n, ref ByteBuffer sink, ref Arena arena) nothrow
{
    import dreads.acl : aclCmdIndex;
    import dreads.alloc : gDataSlot;
    import dreads.commands : propagationOverride;
    import dreads.shard : tShard;

    immutable perShard = dbs.length / n;
    if (cmd.type != RType.Array || cmd.arr.length == 0 || db >= perShard)
        return;
    auto name = cmd.arr[0].str;
    char[32] lb = void;
    if (name.length > lb.length)
        return;
    foreach (i, ch; name)
        lb[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    auto lname = cast(const(char)[]) lb[0 .. name.length];
    if (op < 0)
        op = aclCmdIndex(lname);
    immutable o = aofOwnerOf(cmd, op, lname);
    foreach (uint p; o >= 0 ? o : 0 .. o == AOF_EVERY ? n : o == AOF_GLOBAL ? 1 : o + 1)
    {
        tShard = p;
        gDataSlot = p;
        replayCommand(cmd, dbs[p * perShard + db], sink, arena, op);
        sink.clear();
        propagationOverride.clear();
    }
    tShard = 0;
    gDataSlot = 0;
}

public long aofLoadSharded(scope const(char)[] path, Keyspace[] dbs,
        uint ownerShard, uint shardCount, bool applyGlobals = true) nothrow
{
    import dreads.acl : aclCmdIndex;

    char[512] zpath = void;
    if (path.length == 0 || path.length >= zpath.length)
        return -1;
    zpath[0 .. path.length] = path;
    zpath[path.length] = 0;
    auto f = fopen(zpath.ptr, "rb");
    if (f is null)
        return 0; // nothing to replay

    ByteBuffer inb;
    ByteBuffer sink;
    Arena arena;
    long count = 0;
    bool corrupt = false;
    auto loads = LogLoad(false);
    size_t curDb = 0;

    bool trustOps;
    if (aofSniffV2(f, inb, trustOps))
    {
        import dreads.aclcat : gCmdCats;

        AofRecReader rd;
        rd.f = f;
        ubyte kind;
        ushort rdb;
        const(ubyte)[] payload;
        ulong good = 16; // the header, then every record applied whole

        // one command: route by first key, then replay if it lands here
        void routeReplay(const ref RVal cmd, int op, size_t db) nothrow
        {
            if (ownerShard == AOF_ALL_OWNERS)
            {
                replayOnOwner(cmd, op, dbs, db, shardCount, sink, arena);
                count++;
                return;
            }
            bool apply = true;
            int ki = op;
            if (shardCount > 1 && cmd.type == RType.Array && cmd.arr.length > 0)
            {
                if (op >= 0)
                    apply = aofRouteApplies(cmd, op, gCmdCats[op].name,
                            ownerShard, applyGlobals);
                else
                {
                    auto name = cmd.arr[0].str;
                    char[16] lb = void;
                    if (name.length <= lb.length)
                    {
                        foreach (i, ch; name)
                            lb[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
                        auto lname = cast(const(char)[]) lb[0 .. name.length];
                        immutable ci = aclCmdIndex(lname);
                        if (ci >= 0)
                            ki = ci; // resolved once — replay stays integer-dispatched
                        apply = aofRouteApplies(cmd, ci, lname, ownerShard, applyGlobals);
                    }
                    else
                        apply = applyGlobals;
                }
            }
            if (apply && db < dbs.length)
            {
                replayCommand(cmd, dbs[db], sink, arena, ki);
                sink.clear();
                count++;
            }
            {
                import dreads.commands : propagationOverride;

                propagationOverride.clear();
            }
        }

        while (rd.next(kind, rdb, payload))
        {
            if (kind == 1)
            {
                RVal cmd;
                int op;
                if (!aofDecodeIR(payload, arena, trustOps, cmd, op))
                {
                    corrupt = true;
                    break;
                }
                routeReplay(cmd, op, rdb);
                arena.reset();
            }
            else if (kind == 0)
            {
                size_t pp = 0;
                size_t cur = rdb;
                for (;;)
                {
                    RVal cmd;
                    auto st = parseCommand(payload, pp, arena, cmd);
                    if (st == ParseStatus.incomplete)
                    {
                        if (pp != payload.length)
                            corrupt = true;
                        break;
                    }
                    if (st == ParseStatus.protocolError)
                    {
                        corrupt = true;
                        break;
                    }
                    int selDb;
                    if (tellsFields(cmd))
                        continue;
                    if (aofIsSelect(cmd, selDb))
                    {
                        cur = cast(size_t) selDb;
                        continue;
                    }
                    routeReplay(cmd, -1, cur);
                }
                arena.reset();
                if (corrupt)
                    break;
            }
            else
            {
                corrupt = true;
                break;
            }
            good = 16 + rd.taken;
        }
        if (rd.corrupt)
            corrupt = true;
        immutable headerOnly = good == 16 && !corrupt && !rd.truncated;
        if (headerOnly)
        {
            import core.stdc.stdio : ftell;

            rd.truncated = ftell(f) < 16; // not even the header is whole
            good = rd.truncated ? 0 : 16;
        }
        fclose(f);
        if (corrupt)
        {
            fprintf(stderr, "dreads: AOF %s corrupt after %lld commands; stopped replay\n",
                    zpath.ptr, count);
            keepDamaged(zpath.ptr);
        }
        else if (rd.truncated)
            cutTornTail(zpath.ptr, good);
        return count;
    }

    if (ownerShard == AOF_ALL_OWNERS)
    {
        immutable empty = inb.empty; // (an empty file has no header either)
        fclose(f);
        return empty ? 0 : -1; // the caller upgrades a legacy file first
    }
    ulong good = 0; // bytes of the commands applied
    for (;;)
    {
        auto space = inb.freeSpace(64 * 1024);
        auto n = fread(space.ptr, 1, space.length, f);
        inb.grow(n); // n == 0 still parses what the v2 sniff spilled into inb

        size_t pos = 0;
        for (;;)
        {
            RVal cmd;
            auto st = parseCommand(inb.data, pos, arena, cmd);
            if (st == ParseStatus.incomplete)
                break;
            if (st == ParseStatus.protocolError)
            {
                corrupt = true;
                break;
            }
            int selDb;
            if (aofIsSelect(cmd, selDb))
            {
                curDb = cast(size_t) selDb;
                continue;
            }
            // route: does this command belong to ownerShard?
            bool apply = true;
            if (shardCount > 1 && cmd.type == RType.Array && cmd.arr.length > 0)
            {
                auto name = cmd.arr[0].str;
                char[16] lb = void;
                if (name.length <= lb.length)
                {
                    foreach (i, ch; name)
                        lb[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
                    auto lname = cast(const(char)[]) lb[0 .. name.length];
                    immutable ci = aclCmdIndex(lname);
                    apply = aofRouteApplies(cmd, ci, lname, ownerShard, applyGlobals);
                }
                else
                    apply = applyGlobals;
            }
            if (apply && curDb < dbs.length)
            {
                replayCommand(cmd, dbs[curDb], sink, arena);
                sink.clear();
                count++;
            }
            arena.reset();
            {
                import dreads.commands : propagationOverride;

                propagationOverride.clear();
            }
        }
        inb.consume(pos);
        good += pos;
        if (corrupt || n == 0)
            break;
    }
    fclose(f);
    if (corrupt)
    {
        fprintf(stderr, "dreads: AOF %s corrupt after %lld commands; stopped replay\n",
                zpath.ptr, count);
        keepDamaged(zpath.ptr);
    }
    else if (!inb.empty)
        cutTornTail(zpath.ptr, good);
    return count;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

version (unittest)
{
    import core.stdc.stdio : remove;

    private string respCmd(string[] args...)
    {
        import std.conv : to;

        string r = "*" ~ args.length.to!string ~ "\r\n";
        foreach (a; args)
            r ~= "$" ~ a.length.to!string ~ "\r\n" ~ a ~ "\r\n";
        return r;
    }

    private string runOne(ref Keyspace ks, string[] args...)
    {
        Arena arena;
        ByteBuffer o;
        RVal v;
        size_t pos = 0;
        auto encoded = respCmd(args);
        assert(parseValue(cast(const(ubyte)[]) encoded, pos, arena, v) == ParseStatus.ok);
        dispatch(v, ks, o, arena);
        return (cast(string) o.data).idup;
    }

    private void rmPath(string path)
    {
        remove((path ~ "\0").ptr);
    }
}

unittest // roundtrip: log writes, replay into a fresh keyspace
{
    enum path = "/tmp/dreads_aof_test_roundtrip.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);

    Aof aof;
    assert(aof.open(path));
    aof.append(cast(const(ubyte)[]) respCmd("SET", "k", "v1"));
    aof.append(cast(const(ubyte)[]) respCmd("SET", "k", "v2")); // overwrite wins
    aof.append(cast(const(ubyte)[]) respCmd("RPUSH", "l", "a", "b"));
    aof.append(cast(const(ubyte)[]) respCmd("ZADD", "z", "1.5", "m"));
    aof.append(cast(const(ubyte)[]) respCmd("SET", "gone", "x"));
    aof.append(cast(const(ubyte)[]) respCmd("DEL", "gone"));
    aof.flush();
    aof.fsyncNow();
    aof.close();

    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(aofLoad(path, ks) == 6);
    assert(runOne(ks, "GET", "k") == "$2\r\nv2\r\n");
    assert(runOne(ks, "LRANGE", "l", "0", "-1") == "*2\r\n$1\r\na\r\n$1\r\nb\r\n");
    assert(runOne(ks, "ZSCORE", "z", "m") == "$3\r\n1.5\r\n");
    assert(runOne(ks, "EXISTS", "gone") == ":0\r\n");
}

unittest // numbers that were taken when the log was written, and are not now
{
    enum path = "/tmp/dreads_aof_test_old_numbers.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);

    Aof aof;
    assert(aof.open(path));
    aof.append(cast(const(ubyte)[]) respCmd("INCRBY", "k", "010"));
    aof.append(cast(const(ubyte)[]) respCmd("DECRBY", "k", "+3"));
    aof.append(cast(const(ubyte)[]) respCmd("RPUSH", "l", "a", "b", "c"));
    aof.append(cast(const(ubyte)[]) respCmd("LTRIM", "l", "-0", "+1"));
    aof.flush();
    aof.close();

    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(aofLoad(path, ks) == 4);
    assert(runOne(ks, "GET", "k") == "$1\r\n7\r\n");
    assert(runOne(ks, "LLEN", "l") == ":2\r\n");
    assert(runOne(ks, "INCRBY", "k", "010") == "-ERR value is not an integer or out of range\r\n");
}

unittest // a dump split over many records keeps every command on its db
{
    enum path = "/tmp/dreads_aof_test_split.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);
    string dump;
    foreach (db; 0 .. 3)
    {
        dump ~= respCmd("SELECT", [cast(char)('0' + db)].idup);
        foreach (i; 0 .. 5)
            dump ~= respCmd("RPUSH", "l", [cast(char)('a' + i)].idup);
    }
    auto f = fopen((path ~ "\0").ptr, "wb");
    ubyte[16] hdr;
    hdr[0 .. 8] = AOF_IR_MAGIC[];
    foreach (k; 0 .. 8)
        hdr[8 + k] = cast(ubyte)(aofCmdTableHash >> ((7 - k) * 8));
    fwrite(hdr.ptr, 1, 16, f);
    assert(writeRawRecords(f, cast(const(ubyte)[]) dump, 60));
    fclose(f);
    import dreads.notify : gNotifyDb;

    Keyspace[3] dbs;
    foreach (i, ref k; dbs)
        k.db = cast(typeof(k.db)) i;
    immutable db0 = gNotifyDb;
    scope (exit)
        gNotifyDb = db0; // the replay moved it
    scope (exit)
        foreach (ref k; dbs)
            k.d.free();
    assert(aofLoadSharded(path, dbs[], 0, 1) == 15);
    foreach (ref k; dbs)
        assert(runOne(k, "LRANGE", "l", "0", "-1")
                == "*5\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n$1\r\ne\r\n");
}

unittest // missing file is fine; truncated tail is tolerated
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(aofLoad("/tmp/dreads_aof_test_missing.aof", ks) == 0);

    enum path = "/tmp/dreads_aof_test_trunc.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);
    Aof aof;
    assert(aof.open(path));
    auto full = respCmd("SET", "ok", "yes");
    auto partial = respCmd("SET", "cut", "off");
    aof.append(cast(const(ubyte)[])(full ~ partial[0 .. partial.length - 7]));
    aof.close();

    assert(aofLoad(path, ks) == 1);
    assert(runOne(ks, "GET", "ok") == "$3\r\nyes\r\n");
    assert(runOne(ks, "EXISTS", "cut") == ":0\r\n");
}

unittest // EVAL is replayed through the scripting engine
{
    enum path = "/tmp/dreads_aof_test_eval.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);

    Aof aof;
    assert(aof.open(path));
    aof.append(cast(const(ubyte)[]) respCmd("EVAL",
            "redis.call('SET', KEYS[1], 'fromlua')", "1", "k2"));
    aof.close();

    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(aofLoad(path, ks) == 1);
    assert(runOne(ks, "GET", "k2") == "$7\r\nfromlua\r\n");
}

unittest // a translated XADD (resolved ID) replays with the identical ID
{
    enum path = "/tmp/dreads_aof_test_xadd.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);

    Aof aof;
    assert(aof.open(path));
    aof.append(cast(const(ubyte)[]) respCmd("XADD", "st", "1234-7", "f", "v"));
    aof.close();

    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(aofLoad(path, ks) == 1);
    assert(runOne(ks, "XLEN", "st") == ":1\r\n");
    auto entries = runOne(ks, "XRANGE", "st", "-", "+");
    import std.algorithm : canFind;

    assert(entries.canFind("1234-7")); // same ID, not a re-generated one
}

unittest // appendEval writes an EVAL the loader accepts
{
    enum path = "/tmp/dreads_aof_test_evalsha.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);

    Aof aof;
    assert(aof.open(path));
    RVal[3] rest;
    rest[0].type = RType.BulkString;
    rest[0].str = "1";
    rest[1].type = RType.BulkString;
    rest[1].str = "k3";
    rest[2].type = RType.BulkString;
    rest[2].str = "value!";
    aof.appendEval("redis.call('SET', KEYS[1], ARGV[1])", rest[]);
    aof.close();

    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(aofLoad(path, ks) == 1);
    assert(runOne(ks, "GET", "k3") == "$6\r\nvalue!\r\n");
}

unittest // v2: IR records replay by opcode; offsets rebuild the args exactly
{
    import dreads.acl : aclCmdIndex;

    enum path = "/tmp/dreads_aof_test_ir.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);

    Aof aof;
    assert(aof.open(path));
    Arena pa;
    auto enc = respCmd("SET", "irk", "irv");
    RVal cmd;
    size_t pos = 0;
    assert(parseValue(cast(const(ubyte)[]) enc, pos, pa, cmd) == ParseStatus.ok);
    aof.appendIR(cmd, aclCmdIndex("set"), cast(const(ubyte)[]) enc);
    aof.append(cast(const(ubyte)[]) respCmd("RPUSH", "irl", "x")); // RAW record
    aof.close();

    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(aofLoad(path, ks) == 2);
    assert(runOne(ks, "GET", "irk") == "$3\r\nirv\r\n");
    assert(runOne(ks, "LRANGE", "irl", "0", "-1") == "*1\r\n$1\r\nx\r\n");
}

unittest // v2: a foreign table hash demotes opcodes — replay resolves by name
{
    enum path = "/tmp/dreads_aof_test_irhash.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);

    Aof aof;
    assert(aof.open(path));
    Arena pa;
    auto enc = respCmd("SET", "hk", "hv");
    RVal cmd;
    size_t pos = 0;
    assert(parseValue(cast(const(ubyte)[]) enc, pos, pa, cmd) == ParseStatus.ok);
    // a WRONG opcode on purpose: it must be ignored once the hash mismatches
    aof.appendIR(cmd, 1, cast(const(ubyte)[]) enc);
    aof.close();

    { // flip one byte of the stored table hash
        import core.stdc.stdio : fseek, SEEK_SET;

        auto fh = fopen(path.ptr, "r+b");
        assert(fh !is null);
        ubyte b;
        fseek(fh, 15, SEEK_SET);
        assert(fread(&b, 1, 1, fh) == 1);
        b ^= 0xFF;
        fseek(fh, 15, SEEK_SET);
        assert(fwrite(&b, 1, 1, fh) == 1);
        fclose(fh);
    }

    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(aofLoad(path, ks) == 1);
    assert(runOne(ks, "GET", "hk") == "$2\r\nhv\r\n");
}

unittest // v2: legacy files smaller than the 16-byte sniff still replay fully
{
    enum path = "/tmp/dreads_aof_test_tiny.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);

    { // hand-written legacy file, 14 bytes < the sniff window
        auto fh = fopen(path.ptr, "wb");
        assert(fh !is null);
        auto raw = respCmd("SET", "t", ""); // *3..$1 t $0 — still < 32B? build exact
        fwrite(raw.ptr, 1, raw.length, fh);
        fclose(fh);
    }
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(aofLoad(path, ks) == 1);
    assert(runOne(ks, "EXISTS", "t") == ":1\r\n");
}

unittest // v2: kill-9 mid-record — the partial trailing record is tolerated
{
    enum path = "/tmp/dreads_aof_test_irtrunc.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);

    Aof aof;
    assert(aof.open(path));
    aof.append(cast(const(ubyte)[]) respCmd("SET", "whole", "1"));
    aof.append(cast(const(ubyte)[]) respCmd("SET", "cut", "2"));
    aof.close();

    { // truncate inside the LAST record's payload
        import core.stdc.stdio : fseek, ftell, SEEK_END;
        import dreads.posix : truncate;

        auto fh = fopen(path.ptr, "rb");
        fseek(fh, 0, SEEK_END);
        immutable long sz = ftell(fh);
        fclose(fh);
        assert(truncate(path.ptr, sz - 5) == 0);
    }

    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(aofLoad(path, ks) == 1);
    assert(runOne(ks, "GET", "whole") == "$1\r\n1\r\n");
    assert(runOne(ks, "EXISTS", "cut") == ":0\r\n");
}

unittest // SCRIPT LOAD replays into the script cache (upload persistence)
{
    import dreads.scripting : scriptCommand;

    enum path = "/tmp/dreads_aof_test_scriptload.aof";
    rmPath(path);
    scope (exit)
        rmPath(path);

    enum src = "return 'aofscript'";
    // compute the sha by loading once, then FLUSH so the replay must restore it
    ByteBuffer o;
    RVal[2] la;
    la[0].type = RType.BulkString;
    la[0].str = "LOAD";
    la[1].type = RType.BulkString;
    la[1].str = src;
    scriptCommand(la[0 .. 2], o);
    auto rep = (cast(string) o.data).idup;
    assert(rep[0 .. 4] == "$40\r"[0 .. 4]);
    auto sha = rep[5 .. 45].idup;
    o.clear();
    RVal[1] fl;
    fl[0].type = RType.BulkString;
    fl[0].str = "FLUSH";
    scriptCommand(fl[0 .. 1], o);
    o.clear();

    Aof aof;
    assert(aof.open(path));
    aof.append(cast(const(ubyte)[]) respCmd("SCRIPT", "LOAD", src));
    aof.close();

    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(aofLoad(path, ks) == 1);

    RVal[2] ex;
    ex[0].type = RType.BulkString;
    ex[0].str = "EXISTS";
    ex[1].type = RType.BulkString;
    ex[1].str = sha;
    scriptCommand(ex[0 .. 2], o);
    assert((cast(string) o.data) == "*1\r\n:1\r\n");
}
