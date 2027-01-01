/// Does a thread touch only what is in a partition it holds? With --threads the keys, their expiries and the
/// search indexes are divided into partitions, each with a lock, and nothing but this rule keeps two threads
/// out of the same one. Built with `version=PartWatch` (for tests only; otherwise there is nothing of this in
/// the server) every access asks, and who breaks the rule is told on stderr, with where from, once for each
/// place:
///
///     PARTWATCH keyspace: partition 3 is not held
///     PARTWATCH keyspace: partition 3, asked for "x" of partition 7
module dreads.partwatch;

version (PartWatch):

import core.atomic : atomicLoad, cas;
import core.stdc.stdio : fprintf, stderr;
import dreads.obj : Keyspace, NUM_DBS;
import dreads.shard : gShardKs, shardOfKey, tShard;

ulong tHeld; /// TLS: the partitions this thread has locked
shared bool gPartWatch; /// the threads run (what is loaded before is one thread's alone)

private shared size_t[512] gSaid;

void partGone(uint p) @nogc nothrow @trusted
{
    if (!(tHeld & 1UL << p))
        tell("lock", p, null, "let go by who does not have it");
    tHeld &= ~(1UL << p);
}

void partHeld(string what) @nogc nothrow @trusted
{
    if (atomicLoad(gPartWatch) && !(tHeld & 1UL << tShard))
        tell(what, tShard, null, "is not held");
}

/// `ks` is asked for `key` (null: for all it has).
void partTouched(const void* ks, scope const(char)[] key) @nogc nothrow @trusted
{
    if (!atomicLoad(gPartWatch) || gShardKs.length == 0)
        return;
    immutable at = (cast(size_t) ks - cast(size_t) gShardKs.ptr) / Keyspace.sizeof;
    if (cast(size_t) ks < cast(size_t) gShardKs.ptr || at >= 64 * NUM_DBS)
        return; // a keyspace of one's own (a snapshot being read...)
    immutable p = cast(uint)(at / NUM_DBS);
    if (!(tHeld & 1UL << p))
        tell("keyspace", p, key, "is not held");
    else if (key !is null && shardOfKey(key) != p)
        tell("keyspace", p, key, "is not that of the key");
}

private void tell(string what, uint p, scope const(char)[] key, string why) @nogc nothrow @trusted
{
    import core.sys.linux.execinfo : backtrace, backtrace_symbols_fd;

    void*[24] at;
    immutable n = (cast(int function(void**, int) @nogc nothrow)&trace)(at.ptr, cast(int) at.length);
    size_t h = 1;
    foreach (a; at[2 .. n < 9 ? n : 9])
        h = h * 31 + cast(size_t) a;
    foreach (i; 0 .. gSaid.length)
    {
        auto s = &gSaid[(h + i) % $];
        if (atomicLoad(*s) == h)
            return;
        if (cas(s, size_t(0), h))
            break;
    }
    fprintf(stderr, "PARTWATCH %.*s: partition %u %.*s, asked for \"%.*s\"\n", cast(int) what.length, what.ptr, p,
            cast(int) why.length, why.ptr, cast(int)(key.length > 60 ? 60 : key.length), key.ptr);
    (cast(void function(void**, int) @nogc nothrow)&show)(at.ptr, n);
}

private int trace(void** at, int n) nothrow
{
    import core.sys.linux.execinfo : backtrace;

    return backtrace(at, n);
}

private void show(void** at, int n) nothrow
{
    import core.sys.linux.execinfo : backtrace_symbols_fd;

    backtrace_symbols_fd(at, n, 2);
}
