module dreads.ftindex;

// Redis Query Engine (FT.*) — F0, the foundation: the index registry, HASH
// documents, TAG and NUMERIC fields, FT.CREATE / FT.DROPINDEX / FT._LIST /
// FT.INFO / FT.SEARCH (query dialects 1-4 for the TAG/NUMERIC subset).
//
// Clean-room (FT-PLAN.md): semantics from the public redis.io docs; reply
// shapes, option grammar and error texts pinned by comparing against a stock
// redis:8 ON THE WIRE (black box). No RediSearch source was read.
//
// Model. An index is per SHARD: every shard keeps the full DEFINITION (the
// FT.CREATE / FT.DROPINDEX broadcast reaches every shard) and indexes only the
// keys IT owns, exactly like a cluster node. A query runs on every shard
// (scatter) and the router merges the partial answers (gather) — see
// ftSearch's `partial` mode and ftMergeSearch.
//
// Maintenance is extend-only: notify.d queues the key of every keyspace event
// of db 0 (gated: a process without any index pays nothing — the gate is the
// one word the notification points already test, forced inline), and after
// the command flushPendingNotify hands the keys to ftMarkDirty and reindexes
// them (ftFlush).
// A dirty key is simply RE-READ: indexed again if it still matches, dropped if
// not — event-agnostic, so HSET/HDEL/DEL/EXPIRE/expired/RENAME/MOVE/RESTORE all
// work the same way. Index content is DERIVED state: the AOF carries the
// FT.CREATE (re-emitted verbatim by the rewrite) and the documents; after a
// load every index is rebuilt by a scan (ftAfterLoad).
//
// Redis Search indexes database 0 only; so does this.

import core.stdc.stdlib : malloc, calloc, realloc, free;
import core.stdc.string : memcpy, memmove, memcmp, memset;
import emplace.hashmap : HashMap;
import dreads.mem : Arena, ByteBuffer;
import dreads.obj : Keyspace, ObjType, RObj;
import dreads.resp;
import dreads.commands : eqICKeyword, parseDouble, parseLong;

// ------------------------------------------------------------------ basics

/// Minimal malloc'd growable array of POD (index internals: no GC, no
/// allocator indirection, explicit free).
struct MVec(T)
{
    T* p;
    size_t n, cap;

    void reserve(size_t need) @nogc nothrow @trusted
    {
        if (need <= cap)
            return;
        size_t nc = cap ? cap * 2 : 8;
        while (nc < need)
            nc *= 2;
        auto np = cast(T*) realloc(p, nc * T.sizeof);
        assert(np !is null, "out of memory");
        p = np;
        cap = nc;
    }

    void put(T x) @nogc nothrow @trusted
    {
        reserve(n + 1);
        p[n++] = x;
    }

    void insertAt(size_t i, T x) @nogc nothrow @trusted
    {
        reserve(n + 1);
        if (i < n)
            memmove(p + i + 1, p + i, (n - i) * T.sizeof);
        p[i] = x;
        n++;
    }

    void removeAt(size_t i) @nogc nothrow @trusted
    {
        if (i + 1 < n)
            memmove(p + i, p + i + 1, (n - i - 1) * T.sizeof);
        n--;
    }

    inout(T)[] opSlice() inout @nogc nothrow @trusted
    {
        return p is null ? null : p[0 .. n];
    }

    ref inout(T) opIndex(size_t i) inout @nogc nothrow @trusted
    {
        return p[i];
    }

    @property size_t length() const @nogc nothrow
    {
        return n;
    }

    void free() @nogc nothrow @trusted
    {
        if (p !is null)
            .free(p);
        p = null;
        n = cap = 0;
    }
}

/// A TAG value's posting list: the doc ids carrying it, ascending.
struct Posting
{
    MVec!uint ids;

    void free() @nogc nothrow
    {
        ids.free();
    }
}

private const(char)[] sdup(scope const(char)[] s) @nogc nothrow @trusted
{
    if (s.length == 0)
        return "";
    auto p = cast(char*) malloc(s.length);
    assert(p !is null, "out of memory");
    memcpy(p, s.ptr, s.length);
    return p[0 .. s.length];
}

private void sfree(ref const(char)[] s) @nogc nothrow @trusted
{
    if (s.length)
        free(cast(void*) s.ptr);
    s = null;
}

private bool isWs(char c) @nogc nothrow pure @safe
{
    return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f';
}

private char lowerA(char c) @nogc nothrow pure @safe
{
    return c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c;
}

/// Shortest decimal that round-trips (integers without a fraction).
const(char)[] ftFmtNum(return ref char[48] buf, double d) @nogc nothrow @trusted
{
    import core.stdc.stdio : snprintf;
    import core.stdc.stdlib : strtod;

    if (d != d)
        return "nan";
    if (d == double.infinity)
        return "inf";
    if (d == -double.infinity)
        return "-inf";
    if (d == 0)
        return "0";
    if (d == cast(long) d && d > -1e17 && d < 1e17)
    {
        immutable n = snprintf(buf.ptr, buf.length, "%lld", cast(long) d);
        return buf[0 .. n];
    }
    int n;
    foreach (p; 15 .. 18)
    {
        n = snprintf(buf.ptr, buf.length, "%.*g", p, d);
        if (strtod(buf.ptr, null) == d)
            break;
    }
    return buf[0 .. n];
}

/// A number the way the wire carries this field: RESP3 double, RESP2 bulk.
private void repNum(ref ByteBuffer o, double d) @nogc nothrow
{
    char[48] b = void;
    auto s = ftFmtNum(b, d);
    if (gRespProto >= 3)
    {
        o.appendByte(',');
        o.append(s);
        o.append("\r\n");
    }
    else
        repBulk(o, s);
}

/// The error a Search command answers: `-<CODE> <text>`.
private void ftErr(ref ByteBuffer o, scope const(char)[] code, scope const(char)[] a,
        scope const(char)[] b = null, scope const(char)[] c = null) @nogc nothrow
{
    o.appendByte('-');
    o.append(code);
    o.appendByte(' ');
    const(char)[][3] parts = [a, b, c];
    foreach (part; parts)
        foreach (ch; part)
            o.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
    o.append("\r\n");
}

private void ftArity(ref ByteBuffer o, scope const(char)[] cmd) @nogc nothrow
{
    o.append("-ERR wrong number of arguments for '");
    o.append(cmd);
    o.append("' command\r\n");
}

// ------------------------------------------------------------------ schema

enum FtType : ubyte
{
    text,
    tag,
    numeric,
    geo,
    vector,
    geoshape,
}

enum : uint
{
    FF_SORTABLE = 1,
    FF_UNF = 2,
    FF_NOINDEX = 4,
    FF_CASESENS = 8,
    FF_SUFFIXTRIE = 16,
    FF_INDEXEMPTY = 32,
    FF_INDEXMISSING = 64,
}

enum : uint
{
    IO_NOOFFSETS = 1,
    IO_NOHL = 2,
    IO_NOFIELDS = 4,
    IO_NOFREQS = 8,
    IO_MAXTEXTFIELDS = 16,
    IO_SKIPSCAN = 32,
    IO_TEMPORARY = 64,
}

struct FtField
{
    const(char)[] ident; // the hash field the value is read from
    const(char)[] attr; // the name queries use (AS), = ident by default
    FtType type;
    uint flags;
    char sep = ',';
    HashMap!(Posting)* tags; // TAG: normalized value -> posting
    MVec!double* nums; // NUMERIC: value by doc id (NaN = no value)
    ulong failures;
}

struct FtIndex
{
    const(char)[] name;
    const(char)[] createCmd; // the FT.CREATE as RESP (the AOF rewrite re-emits it)
    bool onJson;
    const(char)[][] prefixes;
    const(char)[] filter, lang, langField, scoreField, payloadField, scoreText;
    uint opts;
    const(char)[][] stopwords;
    bool customStop;
    FtField[] fields;

    // documents (this shard's)
    MVec!(const(char)[]) keyOf; // doc id -> owned key; ptr null = free id
    MVec!(ubyte*) tagsOf; // doc id -> serialized TAG values (removal), or null
    MVec!ulong seqOf; // doc id -> global indexing sequence (tie order, see gFtSeq)
    MVec!uint freeIds;
    HashMap!uint byKey;
    ulong numDocs, maxDocId, failures, numRecords, uses;
    ulong[4] dialectUse;
    const(char)[] lastErr, lastErrKey;
    ulong lastErrSeq; // gFtSeq at the failure (the newest across shards wins)

    int fieldByAttr(scope const(char)[] a) const @nogc nothrow
    {
        foreach (i, ref f; fields)
            if (f.attr == a)
                return cast(int) i;
        return -1;
    }

    bool matchesKey(scope const(char)[] key) const @nogc nothrow
    {
        foreach (pf; prefixes)
            if (key.length >= pf.length && key[0 .. pf.length] == pf)
                return true;
        return false;
    }
}

// ------------------------------------------------------------------ registry

/// One shard's Search state. Indexed by tShard (not TLS): the boot-time AOF
/// replay runs on the main thread IMPERSONATING each shard, and what it builds
/// must be the state that shard's thread later serves (the gShardKs rule).
struct FtShard
{
    FtIndex** list;
    size_t n, cap;
    ByteBuffer dirty; // u32 len + key, the keys touched since the last flush
    size_t lastOff; // offset of the last queued key (cheap repeat dedupe)
    bool overflow; // too many dirty keys: rebuild everything instead
}

import dreads.alloc : MAX_SHARDS;

__gshared FtShard[MAX_SHARDS] gFt;
/// Indexes alive across all shards (each shard counts its own copy). Drives the
/// notification gate: > 0 ⇒ every keyspace event reaches ftMarkDirty.
shared long gFtIndexCount;
/// Every (re)indexed document draws the next number: SORTBY ties are ordered by
/// it, which is what redis:8's ever-growing document ids give — across shards
/// too (doc ids here are per shard and recycled, so they cannot serve).
shared ulong gFtSeq;
/// gFtLoading (notify.d): set while the AOF replays — FT.CREATE skips its scan
/// and dirty keys are not tracked; the load ends with a full rebuild.
public import dreads.notify : gFtLoading;

private enum size_t DIRTY_CAP = 64 << 20;

private ref FtShard me() @nogc nothrow @trusted
{
    import dreads.shard : tShard;

    return gFt[tShard];
}

private Keyspace* db0() @nogc nothrow @trusted
{
    import dreads.shard : siblingDb;

    return siblingDb(0);
}

private FtIndex* findIndex(scope const(char)[] name) @nogc nothrow @trusted
{
    auto sh = &me();
    foreach (i; 0 .. sh.n)
        if (sh.list[i].name == name)
            return sh.list[i];
    return null;
}

private void syncGate() @nogc nothrow @trusted
{
    import core.atomic : atomicLoad;
    import dreads.notify : gFtActive, syncNotifyGate;

    long c;
    do
    {
        c = atomicLoad(gFtIndexCount);
        gFtActive = c > 0;
        syncNotifyGate();
    }
    while (atomicLoad(gFtIndexCount) != c);
}

private void registerIndex(FtIndex* ix) @nogc nothrow @trusted
{
    import core.atomic : atomicOp;

    auto sh = &me();
    if (sh.n == sh.cap)
    {
        immutable nc = sh.cap ? sh.cap * 2 : 4;
        auto nl = cast(FtIndex**) realloc(sh.list, nc * (FtIndex*).sizeof);
        assert(nl !is null, "out of memory");
        sh.list = nl;
        sh.cap = nc;
    }
    sh.list[sh.n++] = ix;
    atomicOp!"+="(gFtIndexCount, 1);
    syncGate();
}

private void unregisterIndex(FtIndex* ix) @nogc nothrow @trusted
{
    import core.atomic : atomicOp;

    auto sh = &me();
    foreach (i; 0 .. sh.n)
        if (sh.list[i] is ix)
        {
            sh.list[i] = sh.list[sh.n - 1];
            sh.n--;
            atomicOp!"-="(gFtIndexCount, 1);
            break;
        }
    if (sh.n == 0)
    {
        sh.dirty.clear();
        sh.overflow = false;
    }
    syncGate();
}

// ------------------------------------------------------------------ index data

private void clearDocs(FtIndex* ix) @nogc nothrow @trusted
{
    foreach (i; 0 .. ix.keyOf.n)
    {
        if (ix.keyOf[i].ptr !is null)
            sfree(ix.keyOf[i]);
        if (ix.tagsOf[i] !is null)
            free(ix.tagsOf[i]);
    }
    ix.keyOf.free();
    ix.tagsOf.free();
    ix.seqOf.free();
    ix.freeIds.free();
    ix.byKey.free();
    foreach (ref f; ix.fields)
    {
        if (f.tags !is null)
            f.tags.free();
        if (f.nums !is null)
            f.nums.free();
    }
    ix.numDocs = 0;
    ix.numRecords = 0;
}

private void freeIndex(FtIndex* ix) @nogc nothrow @trusted
{
    clearDocs(ix);
    foreach (ref f; ix.fields)
    {
        if (f.tags !is null)
            free(f.tags);
        if (f.nums !is null)
            free(f.nums);
        sfree(f.ident);
        sfree(f.attr);
    }
    if (ix.fields.ptr !is null)
        free(ix.fields.ptr);
    foreach (ref pf; ix.prefixes)
        sfree(pf);
    if (ix.prefixes.ptr !is null)
        free(ix.prefixes.ptr);
    foreach (ref w; ix.stopwords)
        sfree(w);
    if (ix.stopwords.ptr !is null)
        free(ix.stopwords.ptr);
    sfree(ix.name);
    sfree(ix.createCmd);
    sfree(ix.filter);
    sfree(ix.lang);
    sfree(ix.langField);
    sfree(ix.scoreField);
    sfree(ix.payloadField);
    sfree(ix.scoreText);
    sfree(ix.lastErr);
    sfree(ix.lastErrKey);
    free(ix);
}

private void postingAdd(ref Posting p, uint id) @nogc nothrow
{
    auto a = p.ids[];
    if (a.length == 0 || a[$ - 1] < id)
    {
        p.ids.put(id);
        return;
    }
    size_t lo = 0, hi = a.length;
    while (lo < hi)
    {
        immutable mid = (lo + hi) / 2;
        if (a[mid] < id)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo < a.length && a[lo] == id)
        return;
    p.ids.insertAt(lo, id);
}

private void postingDel(ref Posting p, uint id) @nogc nothrow
{
    auto a = p.ids[];
    size_t lo = 0, hi = a.length;
    while (lo < hi)
    {
        immutable mid = (lo + hi) / 2;
        if (a[mid] < id)
            lo = mid + 1;
        else
            hi = mid;
    }
    if (lo < a.length && a[lo] == id)
        p.ids.removeAt(lo);
}

/// A hash field's value as bytes (int-encoded values rendered into `scratch`).
private const(char)[] hashField(RObj* o, scope const(char)[] field, ref char[24] scratch,
        out bool found) @nogc nothrow @trusted
{
    auto v = o.hash.get(field);
    if (v is null)
        return null;
    found = true;
    return v.bytes(scratch[]);
}

private bool parseNumField(scope const(char)[] s, out double v) @nogc nothrow
{
    return parseDouble(s, v);
}

/// Split a TAG value into normalized tags (trimmed, lowercased unless
/// CASESENSITIVE, empties dropped), calling `sink` for each.
private void eachTag(scope const(char)[] raw, char sep, bool caseSens,
        scope void delegate(scope const(char)[]) @nogc nothrow sink) @nogc nothrow
{
    char[256] small = void;
    size_t i = 0;
    while (i <= raw.length)
    {
        size_t j = i;
        while (j < raw.length && raw[j] != sep)
            j++;
        size_t a = i, b = j;
        while (a < b && isWs(raw[a]))
            a++;
        while (b > a && isWs(raw[b - 1]))
            b--;
        if (b > a)
        {
            auto t = raw[a .. b];
            if (caseSens)
                sink(t);
            else if (t.length <= small.length)
            {
                foreach (k, ch; t)
                    small[k] = lowerA(ch);
                sink(small[0 .. t.length]);
            }
            else
            {
                auto big = cast(char*) malloc(t.length);
                assert(big !is null, "out of memory");
                foreach (k, ch; t)
                    big[k] = lowerA(ch);
                sink(big[0 .. t.length]);
                free(big);
            }
        }
        i = j + 1;
    }
}

private void removeDoc(FtIndex* ix, uint id) @nogc nothrow @trusted
{
    auto blob = ix.tagsOf[id];
    if (blob !is null)
    {
        uint total = *cast(uint*) blob;
        size_t p = 4;
        while (p < total)
        {
            immutable fi = *cast(ushort*)(blob + p);
            immutable len = *cast(uint*)(blob + p + 2);
            auto t = cast(const(char)[])(blob + p + 6)[0 .. len];
            p += 6 + len;
            auto f = &ix.fields[fi];
            if (auto ps = f.tags.get(t))
            {
                postingDel(*ps, id);
                if (ps.ids.n == 0)
                    f.tags.remove(t);
            }
            if (ix.numRecords)
                ix.numRecords--;
        }
        free(blob);
        ix.tagsOf[id] = null;
    }
    foreach (ref f; ix.fields)
        if (f.nums !is null && id < f.nums.n)
        {
            if ((*f.nums)[id] == (*f.nums)[id] && ix.numRecords)
                ix.numRecords--;
            (*f.nums)[id] = double.nan;
        }
    sfree(ix.keyOf[id]);
    ix.freeIds.put(id);
    ix.numDocs--;
}

private void setLastErr(FtIndex* ix, scope const(char)[] msg, scope const(char)[] key) @nogc nothrow
{
    import core.atomic : atomicOp;

    sfree(ix.lastErr);
    sfree(ix.lastErrKey);
    ix.lastErr = sdup(msg);
    ix.lastErrKey = sdup(key);
    ix.lastErrSeq = atomicOp!"+="(gFtSeq, 1);
}

private void addDoc(FtIndex* ix, scope const(char)[] key, RObj* o) @nogc nothrow @trusted
{
    // validate first: a NUMERIC value that does not parse keeps the whole
    // document out of the index (redis:8 counts it in hash_indexing_failures)
    foreach (ref f; ix.fields)
    {
        if (f.type != FtType.numeric)
            continue;
        char[24] sc = void;
        bool found;
        auto raw = hashField(o, f.ident, sc, found);
        double v;
        if (found && !parseNumField(raw, v))
        {
            ix.failures++;
            f.failures++;
            char[160] eb = void;
            size_t en = 0;
            enum pre = "SEARCH_NUMERIC_VALUE_INVALID Invalid numeric value: '";
            eb[0 .. pre.length] = pre;
            en = pre.length;
            foreach (ch; raw[0 .. raw.length < 100 ? raw.length : 100])
                eb[en++] = ch;
            eb[en++] = '\'';
            setLastErr(ix, eb[0 .. en], key);
            return;
        }
    }
    uint id;
    if (ix.freeIds.n)
    {
        id = ix.freeIds[ix.freeIds.n - 1];
        ix.freeIds.n--;
    }
    else
    {
        id = cast(uint) ix.keyOf.n;
        ix.keyOf.put(null);
        ix.tagsOf.put(null);
        ix.seqOf.put(0);
    }
    {
        import core.atomic : atomicOp;

        ix.seqOf[id] = atomicOp!"+="(gFtSeq, 1);
    }
    ix.keyOf[id] = sdup(key);
    if (ix.keyOf[id].ptr is null)
        ix.keyOf[id] = ""; // the empty key: a live slot needs a non-null ptr
    ix.byKey.set(key, id);
    ix.numDocs++;
    ix.maxDocId++;

    ByteBuffer blob;
    blob.append((cast(ubyte*)&id)[0 .. 4]); // placeholder for the total
    foreach (fi, ref f; ix.fields)
    {
        char[24] sc = void;
        bool found;
        auto raw = hashField(o, f.ident, sc, found);
        if (f.type == FtType.numeric)
        {
            auto col = f.nums;
            while (col.n <= id)
                col.put(double.nan);
            double v = double.nan;
            if (found && !(f.flags & FF_NOINDEX))
            {
                cast(void) parseNumField(raw, v);
                ix.numRecords++;
            }
            else if (found)
                cast(void) parseNumField(raw, v); // NOINDEX: kept for SORTBY
            (*col)[id] = v;
        }
        else if (f.type == FtType.tag && found && !(f.flags & FF_NOINDEX))
        {
            auto pf = &f;
            immutable fidx = cast(ushort) fi;
            void addTag(scope const(char)[] t) @nogc nothrow
            {
                // dedupe within the document (a value listed twice is one tag)
                auto bd = blob.data;
                size_t p = 4;
                while (p < bd.length)
                {
                    immutable bfi = *cast(ushort*)(bd.ptr + p);
                    immutable bl = *cast(uint*)(bd.ptr + p + 2);
                    if (bfi == fidx && bl == t.length
                            && memcmp(bd.ptr + p + 6, t.ptr, t.length) == 0)
                        return;
                    p += 6 + bl;
                }
                auto ps = pf.tags.get(t);
                if (ps is null)
                {
                    pf.tags.set(t, Posting.init);
                    ps = pf.tags.get(t);
                }
                postingAdd(*ps, id);
                blob.append((cast(ubyte*)&fidx)[0 .. 2]);
                uint l = cast(uint) t.length;
                blob.append((cast(ubyte*)&l)[0 .. 4]);
                blob.append(t);
                ix.numRecords++;
            }

            if (raw.length == 0 && (f.flags & FF_INDEXEMPTY))
                addTag("");
            else
                eachTag(raw, f.sep, (f.flags & FF_CASESENS) != 0, &addTag);
        }
    }
    if (blob.length > 4)
    {
        uint total = cast(uint) blob.length;
        auto m = cast(ubyte*) malloc(total);
        assert(m !is null, "out of memory");
        memcpy(m, blob.data.ptr, total);
        *cast(uint*) m = total;
        ix.tagsOf[id] = m;
    }
    blob.release();
}

/// Re-read `key` and bring `ix` in line with it (drop, add, or replace).
private void reindexKey(FtIndex* ix, scope const(char)[] key, RObj* o) @nogc nothrow
{
    if (auto old = ix.byKey.get(key))
    {
        removeDoc(ix, *old);
        ix.byKey.remove(key);
    }
    if (o is null || o.type != ObjType.hash || ix.onJson)
        return;
    addDoc(ix, key, o);
}

private RObj* liveObj(Keyspace* ks, scope const(char)[] key) @nogc nothrow
{
    auto o = ks.d.get(key);
    if (o is null || o.expired())
        return null;
    return o;
}

/// Full (re)scan of this shard's db 0 into `ix`.
private void rebuild(FtIndex* ix) @nogc nothrow
{
    clearDocs(ix);
    auto ks = db0();
    foreach (k, ref v; *ks)
    {
        if (!ix.matchesKey(k))
            continue;
        if (v.expired())
            continue;
        if (v.type == ObjType.hash && !ix.onJson)
            addDoc(ix, k, &v);
    }
}

// ------------------------------------------------------------------ hooks

/// notify.d: a keyspace event touched `key` in `db` (gate already open).
void ftMarkDirty(int db, scope const(char)[] key) @nogc nothrow @trusted
{
    if (db != 0 || gFtLoading)
        return;
    auto sh = &me();
    if (sh.n == 0 || sh.overflow)
        return;
    auto d = sh.dirty.data;
    if (d.length >= 4 && sh.lastOff + 4 <= d.length)
    {
        immutable ll = *cast(uint*)(d.ptr + sh.lastOff);
        if (ll == key.length && sh.lastOff + 4 + ll == d.length
                && memcmp(d.ptr + sh.lastOff + 4, key.ptr, ll) == 0)
            return;
    }
    if (d.length > DIRTY_CAP)
    {
        sh.overflow = true;
        sh.dirty.clear();
        return;
    }
    sh.lastOff = d.length;
    uint l = cast(uint) key.length;
    sh.dirty.append((cast(ubyte*)&l)[0 .. 4]);
    sh.dirty.append(key);
}

/// Reindex everything marked dirty on this shard (after a command).
void ftFlush() nothrow @nogc @trusted
{
    auto sh = &me();
    if (sh.n == 0)
        return;
    if (sh.overflow)
    {
        sh.overflow = false;
        sh.dirty.clear();
        foreach (i; 0 .. sh.n)
            rebuild(sh.list[i]);
        return;
    }
    if (sh.dirty.length == 0)
        return;
    auto ks = db0();
    auto d = sh.dirty.data;
    size_t p = 0;
    while (p + 4 <= d.length)
    {
        immutable l = *cast(uint*)(d.ptr + p);
        auto key = cast(const(char)[]) d[p + 4 .. p + 4 + l];
        p += 4 + l;
        RObj* o = null;
        bool looked = false;
        foreach (i; 0 .. sh.n)
        {
            auto ix = sh.list[i];
            if (!ix.matchesKey(key))
                continue;
            if (!looked)
            {
                o = liveObj(ks, key);
                looked = true;
            }
            reindexKey(ix, key, o);
        }
    }
    sh.dirty.clear();
    sh.lastOff = 0;
}

/// FLUSHDB / FLUSHALL emptied this shard's db 0.
void ftOnClear() @nogc nothrow @trusted
{
    auto sh = &me();
    foreach (i; 0 .. sh.n)
        clearDocs(sh.list[i]);
    sh.dirty.clear();
    sh.overflow = false;
}

/// The AOF replay of this shard ended: rebuild every index from the data.
void ftAfterLoad() @nogc nothrow @trusted
{
    auto sh = &me();
    sh.dirty.clear();
    sh.overflow = false;
    foreach (i; 0 .. sh.n)
        rebuild(sh.list[i]);
}

/// A raft snapshot is about to replace this shard's state: forget every index
/// (the snapshot's own FT.CREATE lines bring the definitions back).
void ftDropAllLocal() @nogc nothrow @trusted
{
    auto sh = &me();
    while (sh.n)
    {
        auto ix = sh.list[sh.n - 1];
        unregisterIndex(ix);
        freeIndex(ix);
    }
}

/// AOF rewrite: the FT.CREATE of every index on this shard, verbatim.
void ftDumpDefs(ref ByteBuffer buf) @nogc nothrow @trusted
{
    auto sh = &me();
    foreach (i; 0 .. sh.n)
        buf.append(sh.list[i].createCmd);
}

// ------------------------------------------------------------------ FT.CREATE

private const(char)[][] dupList(const(RVal)[] a) @nogc nothrow @trusted
{
    if (a.length == 0)
        return null;
    auto p = cast(const(char)[]*) calloc(a.length, (const(char)[]).sizeof);
    assert(p !is null, "out of memory");
    foreach (i, ref v; a)
        p[i] = sdup(v.str);
    return p[0 .. a.length];
}

/// FT.CREATE index [ON HASH|JSON] [PREFIX n p...] [FILTER f] [LANGUAGE l]
///   [LANGUAGE_FIELD f] [SCORE s] [SCORE_FIELD f] [PAYLOAD_FIELD f]
///   [MAXTEXTFIELDS] [TEMPORARY secs] [NOOFFSETS] [NOHL] [NOFIELDS] [NOFREQS]
///   [STOPWORDS n w...] [SKIPINITIALSCAN] SCHEMA field [AS a] TYPE [opts]...
void ftCreate(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length < 4)
        return ftArity(o, "FT.CREATE");
    auto name = args[0].str;
    if (findIndex(name) !is null)
        return ftErr(o, "SEARCH_INDEX_EXISTS", "Index already exists");

    bool onJson;
    const(RVal)[] prefixes;
    const(RVal)[] stop;
    bool hasStop;
    const(char)[] filter, lang, langField, scoreField, payloadField, scoreText;
    uint opts;
    size_t i = 1;
    for (;;)
    {
        if (i >= args.length)
            return ftErr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument `",
                    args[$ - 1].str, "`"); // never reached SCHEMA
        auto kw = args[i].str;
        if (eqICKeyword(kw, "SCHEMA"))
        {
            i++;
            break;
        }
        bool need(size_t k)
        {
            return i + k < args.length;
        }

        if (eqICKeyword(kw, "ON") && need(1))
        {
            auto t = args[i + 1].str;
            if (eqICKeyword(t, "HASH"))
                onJson = false;
            else if (eqICKeyword(t, "JSON"))
                onJson = true;
            else
                return ftErr(o, "SEARCH_ADD_ARGS", "Invalid rule type: ", t);
            i += 2;
        }
        else if (eqICKeyword(kw, "PREFIX") && need(1))
        {
            long n;
            if (!parseLong(args[i + 1].str, n) || n < 0 || i + 2 + n > args.length)
                return ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for PREFIX");
            prefixes = args[i + 2 .. i + 2 + cast(size_t) n];
            i += 2 + cast(size_t) n;
        }
        else if (eqICKeyword(kw, "FILTER") && need(1))
        {
            filter = args[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(kw, "LANGUAGE") && need(1))
        {
            lang = args[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(kw, "LANGUAGE_FIELD") && need(1))
        {
            langField = args[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(kw, "SCORE") && need(1))
        {
            double sc;
            if (!parseDouble(args[i + 1].str, sc) || sc < 0 || sc > 1)
                return ftErr(o, "SEARCH_PARSE_ARGS", "Invalid score");
            scoreText = args[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(kw, "SCORE_FIELD") && need(1))
        {
            scoreField = args[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(kw, "PAYLOAD_FIELD") && need(1))
        {
            payloadField = args[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(kw, "MAXTEXTFIELDS"))
        {
            opts |= IO_MAXTEXTFIELDS;
            i++;
        }
        else if (eqICKeyword(kw, "TEMPORARY") && need(1))
        {
            opts |= IO_TEMPORARY;
            i += 2;
        }
        else if (eqICKeyword(kw, "NOOFFSETS"))
        {
            opts |= IO_NOOFFSETS;
            i++;
        }
        else if (eqICKeyword(kw, "NOHL"))
        {
            opts |= IO_NOHL;
            i++;
        }
        else if (eqICKeyword(kw, "NOFIELDS"))
        {
            opts |= IO_NOFIELDS;
            i++;
        }
        else if (eqICKeyword(kw, "NOFREQS"))
        {
            opts |= IO_NOFREQS;
            i++;
        }
        else if (eqICKeyword(kw, "SKIPINITIALSCAN"))
        {
            opts |= IO_SKIPSCAN;
            i++;
        }
        else if (eqICKeyword(kw, "STOPWORDS") && need(1))
        {
            long n;
            if (!parseLong(args[i + 1].str, n) || n < 0 || i + 2 + n > args.length)
                return ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for STOPWORDS");
            stop = args[i + 2 .. i + 2 + cast(size_t) n];
            hasStop = true;
            i += 2 + cast(size_t) n;
        }
        else
            return ftErr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument `", kw, "`");
    }
    if ((opts & IO_MAXTEXTFIELDS) && (opts & IO_NOFIELDS))
        return ftErr(o, "SEARCH_QUERY_BAD", "MAXTEXTFIELDS cannot be used with NOFIELDS");
    if (onJson) // RedisJSON documents arrive with F6 — refuse rather than index nothing
        return ftErr(o, "ERR", "dreads: ON JSON is not supported yet");
    if (i >= args.length)
        return ftArity(o, "FT.CREATE");

    // ---- schema: validate everything before building anything
    FtField[256] tmp = void;
    size_t nf = 0;
    while (i < args.length)
    {
        const(char)[] ident = args[i].str;
        const(char)[] attr = ident;
        i++;
        if (i < args.length && eqICKeyword(args[i].str, "AS"))
        {
            if (i + 1 >= args.length)
                return ftErr(o, "SEARCH_PARSE_ARGS", "Field `", ident, "` does not have a type");
            attr = args[i + 1].str;
            i += 2;
        }
        if (i >= args.length)
            return ftErr(o, "SEARCH_PARSE_ARGS", "Field `", ident, "` does not have a type");
        auto ty = args[i].str;
        i++;
        FtField f;
        f.ident = ident;
        f.attr = attr;
        if (eqICKeyword(ty, "TAG"))
            f.type = FtType.tag;
        else if (eqICKeyword(ty, "NUMERIC"))
            f.type = FtType.numeric;
        else if (eqICKeyword(ty, "TEXT") || eqICKeyword(ty, "GEO")
                || eqICKeyword(ty, "VECTOR") || eqICKeyword(ty, "GEOSHAPE"))
            return ftErr(o, "ERR", "dreads: field type ", ty, " is not supported yet");
        else
            return ftErr(o, "SEARCH_PARSE_ARGS", "Invalid field type for field `", ident, "`");
        if (onJson)
            f.sep = 0;
        // field options
        while (i < args.length)
        {
            auto op = args[i].str;
            if (eqICKeyword(op, "SORTABLE"))
            {
                f.flags |= FF_SORTABLE;
                if (f.type == FtType.numeric)
                    f.flags |= FF_UNF;
                i++;
            }
            else if (eqICKeyword(op, "UNF"))
            {
                f.flags |= FF_UNF;
                i++;
            }
            else if (eqICKeyword(op, "NOINDEX"))
            {
                f.flags |= FF_NOINDEX;
                i++;
            }
            else if (eqICKeyword(op, "INDEXEMPTY"))
            {
                f.flags |= FF_INDEXEMPTY;
                i++;
            }
            else if (eqICKeyword(op, "INDEXMISSING"))
            {
                f.flags |= FF_INDEXMISSING;
                i++;
            }
            else if (f.type == FtType.tag && eqICKeyword(op, "CASESENSITIVE"))
            {
                f.flags |= FF_CASESENS;
                i++;
            }
            else if (f.type == FtType.tag && eqICKeyword(op, "WITHSUFFIXTRIE"))
            {
                f.flags |= FF_SUFFIXTRIE;
                i++;
            }
            else if (f.type == FtType.tag && eqICKeyword(op, "SEPARATOR"))
            {
                if (i + 1 >= args.length)
                    return ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for SEPARATOR");
                auto sv = args[i + 1].str;
                if (sv.length != 1)
                    return ftErr(o, "SEARCH_PARSE_ARGS",
                            "Tag separator must be a single character. Got `%s`", sv);
                f.sep = sv[0];
                i += 2;
            }
            else
                break; // the next field's name
        }
        foreach (k; 0 .. nf)
            if (tmp[k].attr == f.attr)
                return ftErr(o, "SEARCH_QUERY_BAD", "Duplicate field in schema - ", f.attr);
        if (nf == tmp.length)
            return ftErr(o, "SEARCH_LIMIT", "Schema is limited to 256 fields");
        tmp[nf++] = f;
    }

    // ---- build
    auto ix = cast(FtIndex*) calloc(1, FtIndex.sizeof);
    assert(ix !is null, "out of memory");
    ix.name = sdup(name);
    ix.onJson = onJson;
    if (prefixes.length)
        ix.prefixes = dupList(prefixes);
    else
    {
        auto p = cast(const(char)[]*) calloc(1, (const(char)[]).sizeof);
        p[0] = "";
        ix.prefixes = p[0 .. 1];
    }
    ix.filter = sdup(filter);
    ix.lang = sdup(lang);
    ix.langField = sdup(langField);
    ix.scoreField = sdup(scoreField);
    ix.payloadField = sdup(payloadField);
    ix.scoreText = sdup(scoreText);
    ix.opts = opts;
    ix.customStop = hasStop;
    ix.stopwords = dupList(stop);
    auto fl = cast(FtField*) calloc(nf, FtField.sizeof);
    assert(fl !is null, "out of memory");
    foreach (k; 0 .. nf)
    {
        fl[k] = tmp[k];
        fl[k].ident = sdup(tmp[k].ident);
        fl[k].attr = sdup(tmp[k].attr);
        if (fl[k].type == FtType.tag)
            fl[k].tags = cast(HashMap!(Posting)*) calloc(1, HashMap!(Posting).sizeof);
        else if (fl[k].type == FtType.numeric)
            fl[k].nums = cast(MVec!double*) calloc(1, MVec!double.sizeof);
    }
    ix.fields = fl[0 .. nf];
    {
        // the verbatim command, for the AOF rewrite
        ByteBuffer cb;
        cb.append("*");
        appendNum(cb, args.length + 1);
        cb.append("\r\n$9\r\nFT.CREATE\r\n");
        foreach (ref a; args)
        {
            cb.append("$");
            appendNum(cb, a.str.length);
            cb.append("\r\n");
            cb.append(a.str);
            cb.append("\r\n");
        }
        ix.createCmd = sdup(cast(const(char)[]) cb.data);
        cb.release();
    }
    registerIndex(ix);
    if (!gFtLoading && !(opts & IO_SKIPSCAN))
        rebuild(ix);
    repSimple(o, "OK");
}

private void appendNum(ref ByteBuffer b, size_t v) @nogc nothrow
{
    char[24] t = void;
    size_t n = 0;
    do
    {
        t[n++] = cast(char)('0' + v % 10);
        v /= 10;
    }
    while (v);
    while (n)
        b.appendByte(t[--n]);
}

// ------------------------------------------------------------------ DROPINDEX / _LIST

void ftDropIndex(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.notify : notifyKeyspaceEventDb, NClass;

    if (args.length < 1 || args.length > 2)
        return ftArity(o, "FT.DROPINDEX");
    bool dd;
    if (args.length == 2)
    {
        if (!eqICKeyword(args[1].str, "DD"))
            return ftErr(o, "SEARCH_ARG_UNRECOGNIZED", "Unknown argument");
        dd = true;
    }
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    if (dd)
    {
        // the documents to delete are the index's: during an AOF replay the
        // index is not built yet (ftAfterLoad) — build it now, or DD deletes
        // nothing and the documents come back after a restart
        if (gFtLoading)
            rebuild(ix);
        else
        {
            import dreads.notify : ftTakePendingKeys;

            ftTakePendingKeys();
            ftFlush();
        }
    }
    unregisterIndex(ix);
    if (dd)
    {
        // delete the documents (this shard's): each DEL notifies, so the other
        // indexes drop them too at the next flush
        auto k0 = db0();
        foreach (id; 0 .. ix.keyOf.n)
        {
            auto key = ix.keyOf[id];
            if (key.ptr is null)
                continue;
            if (k0.del(key))
                notifyKeyspaceEventDb(0, NClass.generic, "del", key);
        }
    }
    freeIndex(ix);
    repSimple(o, "OK");
}

void ftList(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length != 0)
        return ftArity(o, "FT._LIST");
    auto sh = &me();
    if (gRespProto >= 3)
        repSetHeader(o, sh.n);
    else
        repArrayHeader(o, sh.n);
    foreach (i; 0 .. sh.n)
        kv(o, sh.list[i].name);
}

// ------------------------------------------------------------------ FT.INFO

/// The per-shard counters FT.INFO sums across shards.
struct FtInfoSums
{
    long numDocs, maxDocId, numRecords, failures;
    const(char)[] lastErr, lastErrKey; // the most recent failure on any shard
}

void ftInfo(const(RVal)[] args, ref ByteBuffer o, bool partial) @nogc nothrow @trusted
{
    if (args.length != 1)
        return ftArity(o, "FT.INFO");
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    {
        import dreads.notify : ftTakePendingKeys;

        ftTakePendingKeys();
        ftFlush();
    }
    if (partial)
    {
        repArrayHeader(o, 7);
        repInt(o, cast(long) ix.numDocs);
        repInt(o, cast(long) ix.maxDocId);
        repInt(o, cast(long) ix.numRecords);
        repInt(o, cast(long) ix.failures);
        repInt(o, cast(long) ix.lastErrSeq);
        repBulk(o, ix.lastErr);
        repBulk(o, ix.lastErrKey);
        return;
    }
    FtInfoSums s = FtInfoSums(ix.numDocs, ix.maxDocId, ix.numRecords, ix.failures,
            ix.lastErr, ix.lastErrKey);
    renderInfo(ix, s, o);
}

/// Router side of a sharded FT.INFO: sum the shards' counters, render here.
void ftInfoMerge(const(RVal)[] args, scope const(ubyte)[][] replies, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.resp : parseValue, ParseStatus;

    foreach (r; replies)
        if (r.length && r[0] == '-')
        {
            o.append(r);
            return;
        }
    if (args.length != 1)
        return ftArity(o, "FT.INFO");
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    FtInfoSums s;
    Arena ar;
    long errSeq = 0;
    foreach (r; replies)
    {
        RVal v;
        size_t p = 0;
        if (parseValue(r, p, ar, v) != ParseStatus.ok || v.type != RType.Array || v.arr.length != 7)
            continue;
        s.numDocs += v.arr[0].integer;
        s.maxDocId += v.arr[1].integer;
        s.numRecords += v.arr[2].integer;
        s.failures += v.arr[3].integer;
        if (v.arr[4].integer > errSeq)
        {
            errSeq = v.arr[4].integer;
            s.lastErr = v.arr[5].str;
            s.lastErrKey = v.arr[6].str;
        }
    }
    renderInfo(ix, s, o);
}

private void kv(ref ByteBuffer o, scope const(char)[] k) @nogc nothrow
{
    // Search answers its labels and names as SIMPLE strings (both protocols);
    // a value a simple string cannot carry goes out as a bulk string
    foreach (ch; k)
        if (ch == '\r' || ch == '\n')
        {
            repBulk(o, k);
            return;
        }
    repSimple(o, k);
}

private void renderInfo(FtIndex* ix, ref const FtInfoSums s, ref ByteBuffer o) @nogc nothrow @trusted
{
    immutable r3 = gRespProto >= 3;
    void hdr(size_t pairs)
    {
        if (r3)
            repMapHeader(o, pairs);
        else
            repArrayHeader(o, pairs * 2);
    }

    hdr(34);
    kv(o, "index_name");
    kv(o, ix.name);
    kv(o, "index_options");
    {
        static immutable uint[5] bits = [IO_NOFREQS, IO_NOFIELDS, IO_NOOFFSETS, IO_NOHL,
            IO_MAXTEXTFIELDS];
        size_t n = 0;
        foreach (b; bits)
            if (ix.opts & b)
                n++;
        repArrayHeader(o, n);
        if (ix.opts & IO_NOFREQS)
            kv(o, "NOFREQS");
        if (ix.opts & IO_NOFIELDS)
            kv(o, "NOFIELDS");
        if (ix.opts & IO_NOOFFSETS)
            kv(o, "NOOFFSETS");
        if (ix.opts & IO_NOHL)
            kv(o, "NOHL");
        if (ix.opts & IO_MAXTEXTFIELDS)
            kv(o, "MAXTEXTFIELDS");
    }
    kv(o, "index_definition");
    {
        size_t pairs = 4 + (ix.filter.length ? 1 : 0) + (ix.lang.length ? 1 : 0)
            + (ix.langField.length ? 1 : 0) + (ix.scoreField.length ? 1 : 0)
            + (ix.payloadField.length ? 1 : 0);
        hdr(pairs);
        kv(o, "key_type");
        kv(o, ix.onJson ? "JSON" : "HASH");
        kv(o, "prefixes");
        repArrayHeader(o, ix.prefixes.length);
        foreach (pf; ix.prefixes)
            kv(o, pf);
        if (ix.filter.length)
        {
            kv(o, "filter");
            kv(o, ix.filter);
        }
        if (ix.lang.length)
        {
            kv(o, "default_language");
            kv(o, ix.lang);
        }
        if (ix.langField.length)
        {
            kv(o, "language_field");
            kv(o, ix.langField);
        }
        kv(o, "default_score");
        {
            double sc = 1;
            if (ix.scoreText.length)
                cast(void) parseDouble(ix.scoreText, sc);
            repNum(o, sc);
        }
        if (ix.scoreField.length)
        {
            kv(o, "score_field");
            kv(o, ix.scoreField);
        }
        if (ix.payloadField.length)
        {
            kv(o, "payload_field");
            kv(o, ix.payloadField);
        }
        kv(o, "indexes_all");
        kv(o, "false");
    }
    kv(o, "attributes");
    repArrayHeader(o, ix.fields.length);
    foreach (ref f; ix.fields)
    {
        const(char)[][8] fl;
        size_t nfl = 0;
        if (f.type == FtType.tag)
        {
            if (f.flags & FF_CASESENS)
                fl[nfl++] = "CASESENSITIVE";
            if (f.flags & FF_SORTABLE)
                fl[nfl++] = "SORTABLE";
            if ((f.flags & FF_SORTABLE) && (f.flags & FF_UNF))
                fl[nfl++] = "UNF";
            if (f.flags & FF_SUFFIXTRIE)
                fl[nfl++] = "WITHSUFFIXTRIE";
        }
        else
        {
            if (f.flags & FF_SORTABLE)
                fl[nfl++] = "SORTABLE";
            if ((f.flags & FF_SORTABLE) && (f.flags & FF_UNF))
                fl[nfl++] = "UNF";
        }
        if (f.flags & FF_NOINDEX)
            fl[nfl++] = "NOINDEX";
        if (f.flags & FF_INDEXEMPTY)
            fl[nfl++] = "INDEXEMPTY";
        if (f.flags & FF_INDEXMISSING)
            fl[nfl++] = "INDEXMISSING";
        immutable isTag = f.type == FtType.tag;
        if (r3)
        {
            repMapHeader(o, 3 + (isTag ? 1 : 0) + 1);
            kv(o, "identifier");
            kv(o, f.ident);
            kv(o, "attribute");
            kv(o, f.attr);
            kv(o, "type");
            kv(o, isTag ? "TAG" : "NUMERIC");
            if (isTag)
            {
                kv(o, "SEPARATOR");
                char[1] sb = [f.sep];
                kv(o, f.sep ? sb[] : "");
            }
            kv(o, "flags");
            repArrayHeader(o, nfl);
            foreach (x; fl[0 .. nfl])
                kv(o, x);
        }
        else
        {
            repArrayHeader(o, 6 + (isTag ? 2 : 0) + nfl);
            kv(o, "identifier");
            kv(o, f.ident);
            kv(o, "attribute");
            kv(o, f.attr);
            kv(o, "type");
            kv(o, isTag ? "TAG" : "NUMERIC");
            if (isTag)
            {
                kv(o, "SEPARATOR");
                char[1] sb = [f.sep];
                kv(o, f.sep ? sb[] : "");
            }
            foreach (x; fl[0 .. nfl])
                kv(o, x);
        }
    }
    kv(o, "num_docs");
    repInt(o, s.numDocs);
    kv(o, "max_doc_id");
    repInt(o, s.maxDocId);
    kv(o, "num_terms");
    repInt(o, 0);
    kv(o, "num_records");
    repInt(o, s.numRecords);
    // memory figures: derived estimates (the layout is dreads' own)
    immutable mb = 1.0 / (1024.0 * 1024.0);
    immutable double docTable = cast(double)(s.maxDocId) * 16 * mb;
    immutable double inv = cast(double)(s.numRecords) * 4 * mb;
    kv(o, "inverted_sz_mb");
    repNum(o, inv);
    kv(o, "vector_index_sz_mb");
    repNum(o, 0);
    kv(o, "total_inverted_index_blocks");
    repInt(o, 0);
    kv(o, "offset_vectors_sz_mb");
    repNum(o, 0);
    kv(o, "doc_table_size_mb");
    repNum(o, docTable);
    kv(o, "sortable_values_size_mb");
    repNum(o, 0);
    kv(o, "key_table_size_mb");
    repNum(o, 0);
    kv(o, "tag_overhead_sz_mb");
    repNum(o, 0);
    kv(o, "text_overhead_sz_mb");
    repNum(o, 0);
    kv(o, "total_index_memory_sz_mb");
    repNum(o, inv + docTable);
    kv(o, "geoshapes_sz_mb");
    repNum(o, 0);
    kv(o, "records_per_doc_avg");
    repNum(o, s.numDocs ? cast(double) s.numRecords / s.numDocs : double.nan);
    kv(o, "bytes_per_record_avg");
    repNum(o, s.numRecords ? 4.0 : double.nan);
    kv(o, "offsets_per_term_avg");
    repNum(o, 0);
    kv(o, "offset_bits_per_record_avg");
    repNum(o, double.nan);
    kv(o, "hash_indexing_failures");
    repInt(o, s.failures);
    kv(o, "total_indexing_time");
    repNum(o, 0);
    kv(o, "indexing");
    repInt(o, 0);
    kv(o, "percent_indexed");
    repNum(o, 1);
    kv(o, "number_of_uses");
    repInt(o, cast(long) ix.uses);
    kv(o, "cleaning");
    repInt(o, 0);
    kv(o, "gc_stats");
    hdr(7);
    static immutable string[3] gc1 = ["bytes_collected", "total_ms_run", "total_cycles"];
    static immutable string[3] gc2 = ["last_run_time_ms", "gc_numeric_trees_missed",
        "gc_blocks_denied"];
    foreach (g; gc1)
    {
        kv(o, g);
        repNum(o, 0);
    }
    kv(o, "average_cycle_time_ms");
    repNum(o, double.nan);
    foreach (g; gc2)
    {
        kv(o, g);
        repNum(o, 0);
    }
    kv(o, "cursor_stats");
    hdr(4);
    kv(o, "global_idle");
    repInt(o, 0);
    kv(o, "global_total");
    repInt(o, 0);
    kv(o, "index_capacity");
    repInt(o, 128);
    kv(o, "index_total");
    repInt(o, 0);
    kv(o, "dialect_stats");
    hdr(4);
    foreach (d; 0 .. 4)
    {
        static immutable string[4] dn = ["dialect_1", "dialect_2", "dialect_3", "dialect_4"];
        kv(o, dn[d]);
        repInt(o, ix.dialectUse[d] ? 1 : 0);
    }
    kv(o, "Index Errors");
    indexErrors(o, s.failures, s.lastErr, s.lastErrKey, true);
    kv(o, "field statistics");
    repArrayHeader(o, ix.fields.length);
    foreach (ref f; ix.fields)
    {
        hdr(3);
        kv(o, "identifier");
        kv(o, f.ident);
        kv(o, "attribute");
        kv(o, f.attr);
        kv(o, "Index Errors");
        indexErrors(o, cast(long) f.failures, f.failures ? s.lastErr : null,
                f.failures ? s.lastErrKey : null, false);
    }
}

private void indexErrors(ref ByteBuffer o, long fails, scope const(char)[] err,
        scope const(char)[] key, bool withStatus) @nogc nothrow
{
    immutable r3 = gRespProto >= 3;
    immutable pairs = withStatus ? 4 : 3;
    if (r3)
        repMapHeader(o, pairs);
    else
        repArrayHeader(o, pairs * 2);
    kv(o, "indexing failures");
    repInt(o, fails);
    kv(o, "last indexing error");
    kv(o, err.length ? err : "N/A");
    kv(o, "last indexing error key");
    repBulk(o, key.length ? key : "N/A"); // a key: always a bulk string
    if (withStatus)
    {
        kv(o, "background indexing status");
        kv(o, "OK");
    }
}

// ------------------------------------------------------------------ query AST

enum QK : ubyte
{
    none,
    all,
    tag,
    num,
    and,
    or,
    not,
}

enum TagMode : ubyte
{
    exact,
    prefix,
    suffix,
    infix,
}

struct QTag
{
    const(char)[] s;
    TagMode mode;
}

struct QNode
{
    QK kind;
    int field = -1;
    QTag[] tags;
    double lo, hi;
    bool loEx, hiEx;
    QNode* a, b;
}

private struct QParser
{
    const(char)[] q;
    size_t p;
    int dialect;
    FtIndex* ix;
    Arena* ar;
    const(RVal)[] params; // name, value, name, value ...
    bool failed;
    const(char)[] errCode;
    char[512] emsg;
    size_t elen;
    // The text of the last token that carried one (word, field name, tag,
    // number): redis:8 names it in "near ..." when the offending token is
    // punctuation, which carries no text of its own.
    const(char)[] lastStr;
    bool lastWasTag; // the unary just parsed was a TAG expression (dialect 1 rule)

    QNode* mk(QK k) @nogc nothrow @trusted
    {
        auto n = cast(QNode*) ar.alloc(QNode.sizeof, QNode.alignof);
        *n = QNode.init;
        n.kind = k;
        return n;
    }

    QNode* bin(QK k, QNode* a, QNode* b) @nogc nothrow
    {
        auto n = mk(k);
        n.a = a;
        n.b = b;
        return n;
    }

    void fail(scope const(char)[] code, scope const(char)[] a, scope const(char)[] b = null,
            scope const(char)[] c = null, scope const(char)[] d = null) @nogc nothrow
    {
        if (failed)
            return;
        failed = true;
        errCode = code;
        elen = 0;
        const(char)[][4] parts = [a, b, c, d];
        foreach (part; parts)
            foreach (ch; part)
                if (elen < emsg.length)
                    emsg[elen++] = ch;
    }

    void syntaxAt(size_t off, scope const(char)[] near) @nogc nothrow
    {
        char[24] nb = void;
        import core.stdc.stdio : snprintf;

        immutable n = snprintf(nb.ptr, nb.length, "%d", cast(int) off);
        fail("SEARCH_SYNTAX", "Syntax error at offset ", nb[0 .. n], " near ", near);
    }

    /// What an error at `at` names: the word there, or — for punctuation —
    /// the last token that had text (redis:8's "near").
    const(char)[] nearAt(size_t at) @nogc nothrow
    {
        if (at < q.length && isWordChar(q[at]))
            return tokenAt(at);
        return lastStr;
    }

    /// The token at `at` for an error's "near" (a word, or one char).
    const(char)[] tokenAt(size_t at) @nogc nothrow
    {
        if (at >= q.length)
            return "";
        size_t e = at;
        while (e < q.length && isWordChar(q[e]))
            e++;
        if (e == at)
            e = at + 1;
        return q[at .. e];
    }

    void skipWs() @nogc nothrow
    {
        while (p < q.length && isWs(q[p]))
            p++;
    }

    bool atEnd() @nogc nothrow
    {
        return p >= q.length;
    }

    const(char)[] param(scope const(char)[] name, size_t at) @nogc nothrow
    {
        for (size_t i = 0; i + 1 < params.length; i += 2)
            if (params[i].str == name)
                return params[i + 1].str;
        fail("SEARCH_PARAM_NOT_FOUND", "Parameter not found `", name, "`");
        return null;
    }

    // ---- grammar
    QNode* parseTop() @nogc nothrow
    {
        return dialect >= 2 ? parseUnion() : parseInter1();
    }

    // dialect 2+: AND binds tighter than OR
    QNode* parseUnion() @nogc nothrow
    {
        auto a = parseInter();
        while (!failed)
        {
            skipWs();
            if (atEnd() || q[p] != '|')
                break;
            p++;
            auto b = parseInter();
            a = bin(QK.or, a, b);
        }
        return a;
    }

    QNode* parseInter() @nogc nothrow
    {
        auto a = parseUnary();
        while (!failed)
        {
            skipWs();
            if (atEnd() || q[p] == ')' || q[p] == '|')
                break;
            auto b = parseUnary();
            a = bin(QK.and, a, b);
        }
        return a;
    }

    // dialect 1: OR binds tighter than AND
    QNode* parseInter1() @nogc nothrow
    {
        auto a = parseOr1();
        while (!failed)
        {
            skipWs();
            if (atEnd() || q[p] == ')')
                break;
            auto b = parseOr1();
            a = bin(QK.and, a, b);
        }
        return a;
    }

    QNode* parseOr1() @nogc nothrow
    {
        auto a = parseUnary();
        while (!failed)
        {
            skipWs();
            if (atEnd() || q[p] != '|')
                break;
            immutable afterTag = lastWasTag;
            p++;
            skipWs();
            // dialect 1 (as on the wire): once a TAG expression is followed by
            // `|`, only a plain term may come next
            if (afterTag && !atEnd() && !isWordChar(q[p]))
            {
                if (q[p] == '@')
                {
                    size_t e = p + 1;
                    while (e < q.length && isWordChar(q[e]))
                        e++;
                    syntaxAt(p, q[p + 1 .. e]);
                }
                else
                    syntaxAt(p, lastStr);
                break;
            }
            auto b = parseUnary();
            a = bin(QK.or, a, b);
        }
        return a;
    }

    QNode* parseUnary() @nogc nothrow
    {
        skipWs();
        lastWasTag = false;
        if (atEnd())
        {
            syntaxAt(p, lastStr);
            return mk(QK.none);
        }
        immutable c = q[p];
        if (c == '-')
        {
            p++;
            auto n = parseUnary();
            auto r = mk(QK.not);
            r.a = n;
            return r;
        }
        if (c == '~')
        {
            p++;
            cast(void) parseUnary();
            return mk(QK.all); // optional: never narrows the match set
        }
        if (c == '(')
        {
            immutable at = p;
            p++;
            auto n = parseTop();
            skipWs();
            if (atEnd() || q[p] != ')')
            {
                if (!failed)
                    syntaxAt(atEnd() ? at : p, nearAt(atEnd() ? at : p));
                return n;
            }
            p++;
            return n;
        }
        if (c == '*')
        {
            // `*` stands alone (the whole query; `(*)` from dialect 2) — the
            // caller takes those; anywhere else it is a syntax error
            syntaxAt(p, lastStr);
            return mk(QK.none);
        }
        if (c == '@')
            return parseField();
        if (c == '"')
        {
            // phrase: a TEXT construct — no TEXT field yet, so it matches nothing
            immutable at = p;
            p++;
            while (p < q.length && q[p] != '"')
            {
                if (q[p] == '\\')
                    p++;
                p++;
            }
            if (p >= q.length)
            {
                syntaxAt(at, nearAt(at));
                return mk(QK.none);
            }
            p++;
            return mk(QK.none);
        }
        if (c == '$')
        {
            immutable at = p;
            p++;
            auto nm = readWord();
            if (dialect < 2)
            {
                syntaxAt(at, nm);
                return mk(QK.none);
            }
            cast(void) param(nm, at);
            lastStr = nm;
            return mk(QK.none); // a text term
        }
        if (isWordChar(c) || c == '%' || c == '\\' || c >= 0x80)
        {
            // a TEXT term (also prefix/fuzzy): no TEXT field yet ⇒ no match
            immutable ws = p;
            while (p < q.length && (isWordChar(q[p]) || q[p] == '%' || q[p] == '*'
                    || q[p] >= 0x80 || q[p] == '\\'))
            {
                if (q[p] == '\\')
                    p++;
                p++;
            }
            if (p > q.length)
                p = q.length;
            lastStr = q[ws .. p];
            return mk(QK.none);
        }
        syntaxAt(p, lastStr);
        return mk(QK.none);
    }

    const(char)[] readWord() @nogc nothrow
    {
        immutable s = p;
        while (p < q.length && isWordChar(q[p]))
            p++;
        return q[s .. p];
    }

    QNode* parseField() @nogc nothrow
    {
        immutable at = p;
        p++; // '@'
        // field name: word chars, backslash escapes
        immutable ns = p;
        while (p < q.length && (isWordChar(q[p]) || q[p] == '\\'))
        {
            if (q[p] == '\\')
                p++;
            p++;
        }
        if (p > q.length)
            p = q.length;
        auto rawName = q[ns .. p];
        auto name = unescape(rawName);
        if (name.length == 0)
        {
            syntaxAt(at, lastStr);
            return mk(QK.none);
        }
        lastStr = name;
        immutable fi = ix.fieldByAttr(name);
        if (fi < 0 && dialect >= 2)
        {
            char[24] nb = void;
            import core.stdc.stdio : snprintf;

            immutable n = snprintf(nb.ptr, nb.length, "%d", cast(int) at);
            fail("SEARCH_SYNTAX", "Unknown field at offset ", nb[0 .. n], " near ", name);
            return mk(QK.none);
        }
        skipWs();
        if (atEnd())
        {
            syntaxAt(at, name);
            return mk(QK.none);
        }
        if (q[p] == ':')
        {
            p++;
            skipWs();
            if (atEnd())
            {
                syntaxAt(at, name);
                return mk(QK.none);
            }
            if (q[p] == '{')
            {
                auto n = parseTags(fi);
                if (!failed)
                    typeCheck(fi, FtType.tag, at, name);
                lastWasTag = true;
                return n;
            }
            if (q[p] == '[')
            {
                auto n = parseRange(fi);
                if (!failed)
                    typeCheck(fi, FtType.numeric, at, name);
                return n;
            }
            // @text:term / @text:(...) — TEXT only: nothing to match yet
            auto n = parseUnary();
            if (failed)
                return n;
            return mk(QK.none);
        }
        if (dialect >= 2)
        {
            // numeric comparison: @f > v, >=, <, <=, ==, !=
            int op = 0;
            if (p + 1 < q.length && q[p] == '>' && q[p + 1] == '=')
            {
                op = 2;
                p += 2;
            }
            else if (p + 1 < q.length && q[p] == '<' && q[p + 1] == '=')
            {
                op = 4;
                p += 2;
            }
            else if (p + 1 < q.length && q[p] == '=' && q[p + 1] == '=')
            {
                op = 5;
                p += 2;
            }
            else if (p + 1 < q.length && q[p] == '!' && q[p + 1] == '=')
            {
                op = 6;
                p += 2;
            }
            else if (q[p] == '>')
            {
                op = 1;
                p++;
            }
            else if (q[p] == '<')
            {
                op = 3;
                p++;
            }
            if (op)
            {
                auto t = readTok(false);
                if (failed)
                    return mk(QK.none);
                if (!t.present || !t.isNum)
                {
                    syntaxAt(t.present ? t.at : p, t.present ? t.text : lastStr);
                    return mk(QK.none);
                }
                immutable v = t.val;
                typeCheck(fi, FtType.numeric, at, name);
                if (failed)
                    return mk(QK.none);
                auto n = mk(QK.num);
                n.field = fi;
                n.lo = -double.infinity;
                n.hi = double.infinity;
                final switch (op)
                {
                case 1:
                    n.lo = v;
                    n.loEx = true;
                    break;
                case 2:
                    n.lo = v;
                    break;
                case 3:
                    n.hi = v;
                    n.hiEx = true;
                    break;
                case 4:
                    n.hi = v;
                    break;
                case 5, 6:
                    n.lo = n.hi = v;
                    break;
                }
                if (fi >= 0 && ix.fields[fi].type != FtType.numeric)
                    n.kind = QK.none;
                if (op == 6)
                {
                    auto r = mk(QK.not);
                    r.a = n;
                    return r;
                }
                return n;
            }
        }
        syntaxAt(p, lastStr);
        return mk(QK.none);
    }

    /// From dialect 2 a field used with the wrong kind of expression is an
    /// error (dialect 1 just matches nothing).
    void typeCheck(int fi, FtType want, size_t at, scope const(char)[] name) @nogc nothrow
    {
        if (dialect < 2 || fi < 0 || ix.fields[fi].type == want)
            return;
        char[24] nb = void;
        import core.stdc.stdio : snprintf;

        immutable n = snprintf(nb.ptr, nb.length, "%d", cast(int) at);
        fail("SEARCH_SYNTAX", want == FtType.tag ? "Expected a TAG field at offset "
                : "Expected a NUMERIC field at offset ", nb[0 .. n], " near ", name);
    }

    const(char)[] unescape(const(char)[] s) @nogc nothrow @trusted
    {
        bool any;
        foreach (ch; s)
            if (ch == '\\')
                any = true;
        if (!any)
            return s;
        auto buf = cast(char*) ar.alloc(s.length, 1);
        size_t n = 0;
        for (size_t i = 0; i < s.length; i++)
        {
            if (s[i] == '\\' && i + 1 < s.length)
                i++;
            buf[n++] = s[i];
        }
        return buf[0 .. n];
    }

    QNode* parseTags(int fi) @nogc nothrow @trusted
    {
        immutable open = p;
        p++; // '{'
        QTag[64] tmp = void;
        size_t nt = 0;
        for (;;)
        {
            skipWs();
            if (atEnd())
            {
                if (dialect >= 2)
                {
                    syntaxAt(open, nearAt(open));
                    return mk(QK.none);
                }
                break; // dialect 1 tolerates the missing '}'
            }
            if (q[p] == '}')
            {
                if (nt == 0)
                {
                    syntaxAt(p, nearAt(p));
                    return mk(QK.none);
                }
                p++;
                break;
            }
            QTag t;
            if (dialect >= 2 && q[p] == '"')
            {
                immutable qs = p;
                p++;
                auto buf = cast(char*) ar.alloc(q.length, 1);
                size_t n = 0;
                while (p < q.length && q[p] != '"')
                {
                    if (q[p] == '\\' && p + 1 < q.length)
                        p++;
                    buf[n++] = q[p++];
                }
                if (atEnd())
                {
                    syntaxAt(qs, nearAt(qs));
                    return mk(QK.none);
                }
                p++;
                t.s = buf[0 .. n];
            }
            else if (dialect >= 2 && q[p] == '$')
            {
                immutable at = p;
                p++;
                auto nm = readWord();
                t.s = param(nm, at);
                if (failed)
                    return mk(QK.none);
            }
            else
            {
                auto buf = cast(char*) ar.alloc(q.length + 1, 1);
                size_t n = 0;
                size_t lastLit = 0; // length up to the last escaped char (kept by trim)
                bool lead = false, trail = false;
                if (q[p] == '*')
                {
                    lead = true;
                    p++;
                }
                while (p < q.length && q[p] != '|' && q[p] != '}')
                {
                    if (q[p] == '\\' && p + 1 < q.length)
                    {
                        p++;
                        buf[n++] = q[p++];
                        lastLit = n;
                        continue;
                    }
                    buf[n++] = q[p++];
                }
                // trim trailing blanks (not escaped ones)
                while (n > lastLit && isWs(buf[n - 1]))
                    n--;
                if (n > lastLit && buf[n - 1] == '*')
                {
                    trail = true;
                    n--;
                }
                t.s = buf[0 .. n];
                t.mode = lead && trail ? TagMode.infix : lead ? TagMode.suffix
                    : trail ? TagMode.prefix : TagMode.exact;
                if (n == 0 && !lead && !trail)
                {
                    syntaxAt(p < q.length ? p : open, nearAt(p < q.length ? p : open));
                    return mk(QK.none);
                }
            }
            if (nt < tmp.length)
                tmp[nt++] = t;
            lastStr = t.s;
            skipWs();
            if (!atEnd() && q[p] == '|')
                p++;
        }
        auto n = mk(QK.tag);
        n.field = fi;
        auto arr = cast(QTag*) ar.alloc(QTag.sizeof * (nt ? nt : 1), QTag.alignof);
        arr[0 .. nt] = tmp[0 .. nt];
        n.tags = arr[0 .. nt];
        if (fi < 0 || ix.fields[fi].type != FtType.tag)
            n.kind = QK.none;
        return n;
    }

    /// One value token of a range / comparison: a number, [+-]inf, a `$param`
    /// (dialect 2+), optionally `(`-prefixed (exclusive) inside a range.
    static struct Tok
    {
        bool present; // a token was there at all
        size_t at; // where it starts (the `$` of a param)
        const(char)[] text; // its text (no `(`, no `$`)
        bool isNum, ex, isParam;
        double val;
    }

    Tok readTok(bool allowEx) @nogc nothrow
    {
        Tok t;
        skipWs();
        if (atEnd() || q[p] == ']')
            return t;
        t.present = true;
        if (allowEx && q[p] == '(')
        {
            t.ex = true;
            p++;
        }
        t.at = p;
        const(char)[] v;
        if (p < q.length && q[p] == '$')
        {
            t.isParam = true;
            p++;
            t.text = readWord();
            if (dialect < 2)
                return t; // not a value in dialect 1
            v = param(t.text, t.at);
            if (failed)
                return t;
            if (allowEx && v.length && v[0] == '(')
            {
                t.ex = true;
                v = v[1 .. $];
            }
        }
        else
        {
            immutable s = p;
            while (p < q.length && !isWs(q[p]) && q[p] != ']' && q[p] != ')'
                    && q[p] != '|' && q[p] != '[')
                p++;
            t.text = v = q[s .. p];
        }
        lastStr = t.text;
        if (v.length == 0)
            return t;
        if (eqICKeyword(v, "INF") || eqICKeyword(v, "+INF"))
        {
            t.val = double.infinity;
            t.isNum = true;
        }
        else if (eqICKeyword(v, "-INF"))
        {
            t.val = -double.infinity;
            t.isNum = true;
        }
        else
            t.isNum = parseDouble(v, t.val);
        return t;
    }

    // `[lo hi]` (and `[v]` from dialect 2). The syntax-error offsets follow
    // where redis:8 reports them: dialect 1 rejects a bad bound at the bound;
    // dialect 2 reads a leading word as a term and fails one token later.
    QNode* parseRange(int fi) @nogc nothrow
    {
        p++; // '['
        auto t1 = readTok(true);
        if (failed)
            return mk(QK.none);
        if (!t1.present)
        {
            syntaxAt(p < q.length ? p : (p ? p - 1 : 0), lastStr);
            return mk(QK.none);
        }
        if (!t1.isNum)
        {
            if (dialect < 2 || t1.ex || t1.isParam)
            {
                syntaxAt(t1.at, t1.text);
                return mk(QK.none);
            }
            skipWs();
            if (atEnd() || q[p] == ']')
            {
                syntaxAt(atEnd() ? t1.at : p, t1.text);
                return mk(QK.none);
            }
            auto t2 = readTok(true);
            if (failed)
                return mk(QK.none);
            if (t2.present && t2.isNum)
            {
                skipWs();
                syntaxAt(atEnd() ? t2.at : p, t2.text);
            }
            else
                syntaxAt(t2.present ? t2.at : p, t2.present ? t2.text : lastStr);
            return mk(QK.none);
        }
        skipWs();
        if (!atEnd() && q[p] == ']' && dialect >= 2)
        {
            p++;
            auto n = mk(QK.num);
            n.field = fi;
            n.lo = n.hi = t1.val;
            n.loEx = n.hiEx = t1.ex;
            if (fi < 0 || ix.fields[fi].type != FtType.numeric)
                n.kind = QK.none;
            return n;
        }
        auto t2 = readTok(true);
        if (failed)
            return mk(QK.none);
        if (!t2.present)
        {
            // `]` too early, or the query ended
            syntaxAt(atEnd() ? t1.at : p, atEnd() ? t1.text : lastStr);
            return mk(QK.none);
        }
        if (!t2.isNum)
        {
            syntaxAt(t2.at, t2.text);
            return mk(QK.none);
        }
        skipWs();
        if (atEnd())
        {
            syntaxAt(t2.at, t2.text);
            return mk(QK.none);
        }
        if (q[p] != ']')
        {
            auto t3 = readTok(true);
            syntaxAt(t3.present ? t3.at : p, t3.present ? t3.text : lastStr);
            return mk(QK.none);
        }
        p++;
        auto n = mk(QK.num);
        n.field = fi;
        n.lo = t1.val;
        n.hi = t2.val;
        n.loEx = t1.ex;
        n.hiEx = t2.ex;
        if (fi < 0 || ix.fields[fi].type != FtType.numeric)
            n.kind = QK.none;
        return n;
    }
}

/// The match-all query: `*` alone, or (dialect 2+) `(*)`.
private bool isStarQuery(scope const(char)[] q, int dialect) @nogc nothrow pure @safe
{
    size_t a = 0, b = q.length;
    while (a < b && isWs(q[a]))
        a++;
    while (b > a && isWs(q[b - 1]))
        b--;
    auto t = q[a .. b];
    if (t == "*")
        return true;
    if (dialect >= 2 && t.length >= 3 && t[0] == '(' && t[$ - 1] == ')')
    {
        size_t i = 1, j = t.length - 1;
        while (i < j && isWs(t[i]))
            i++;
        while (j > i && isWs(t[j - 1]))
            j--;
        return t[i .. j] == "*";
    }
    return false;
}

private bool isWordChar(char c) @nogc nothrow pure @safe
{
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
        || c == '_' || c >= 0x80;
}

// ------------------------------------------------------------------ evaluation

/// Sorted, unique doc ids (arena-owned).
private alias IdSet = const(uint)[];

private IdSet allIds(FtIndex* ix, ref Arena ar) @nogc nothrow @trusted
{
    auto out_ = ar.allocArray!uint(ix.numDocs ? cast(size_t) ix.numDocs : 1);
    size_t n = 0;
    foreach (i; 0 .. ix.keyOf.n)
        if (ix.keyOf[i].ptr !is null)
            out_[n++] = cast(uint) i;
    return out_[0 .. n];
}

private IdSet intersect(IdSet a, IdSet b, ref Arena ar) @nogc nothrow @trusted
{
    auto out_ = ar.allocArray!uint((a.length < b.length ? a.length : b.length) + 1);
    size_t i, j, n;
    while (i < a.length && j < b.length)
    {
        if (a[i] < b[j])
            i++;
        else if (a[i] > b[j])
            j++;
        else
        {
            out_[n++] = a[i];
            i++;
            j++;
        }
    }
    return out_[0 .. n];
}

private IdSet unite(IdSet a, IdSet b, ref Arena ar) @nogc nothrow @trusted
{
    if (a.length == 0)
        return b;
    if (b.length == 0)
        return a;
    auto out_ = ar.allocArray!uint(a.length + b.length);
    size_t i, j, n;
    while (i < a.length || j < b.length)
    {
        if (j >= b.length || (i < a.length && a[i] < b[j]))
            out_[n++] = a[i++];
        else if (i >= a.length || b[j] < a[i])
            out_[n++] = b[j++];
        else
        {
            out_[n++] = a[i];
            i++;
            j++;
        }
    }
    return out_[0 .. n];
}

private IdSet minus(IdSet a, IdSet b, ref Arena ar) @nogc nothrow @trusted
{
    auto out_ = ar.allocArray!uint(a.length + 1);
    size_t i, j, n;
    while (i < a.length)
    {
        while (j < b.length && b[j] < a[i])
            j++;
        if (j < b.length && b[j] == a[i])
            i++;
        else
            out_[n++] = a[i++];
    }
    return out_[0 .. n];
}

private bool inRange(double v, double lo, double hi, bool loEx, bool hiEx) @nogc nothrow pure @safe
{
    if (v != v)
        return false;
    if (loEx ? !(v > lo) : !(v >= lo))
        return false;
    if (hiEx ? !(v < hi) : !(v <= hi))
        return false;
    return true;
}

private IdSet numRange(FtIndex* ix, int fi, double lo, double hi, bool loEx, bool hiEx,
        ref Arena ar) @nogc nothrow @trusted
{
    auto f = &ix.fields[fi];
    if (f.nums is null || (f.flags & FF_NOINDEX))
        return null;
    auto col = (*f.nums)[];
    auto out_ = ar.allocArray!uint(col.length + 1);
    size_t n = 0;
    foreach (i, v; col)
        if (inRange(v, lo, hi, loEx, hiEx) && ix.keyOf[i].ptr !is null)
            out_[n++] = cast(uint) i;
    return out_[0 .. n];
}

private IdSet tagSet(FtIndex* ix, ref const QNode nd, ref Arena ar) @nogc nothrow @trusted
{
    auto f = &ix.fields[nd.field];
    IdSet acc;
    immutable cs = (f.flags & FF_CASESENS) != 0;
    foreach (ref t; nd.tags)
    {
        // normalize the query value like the indexed ones (trim + case)
        auto s = t.s;
        char[] norm = ar.allocArray!char(s.length + 1);
        foreach (k, ch; s)
            norm[k] = cs ? ch : lowerA(ch);
        auto key = norm[0 .. s.length];
        if (t.mode == TagMode.exact)
        {
            if (auto ps = f.tags.get(key))
                acc = unite(acc, ps.ids[], ar);
            continue;
        }
        if (t.mode == TagMode.prefix && key.length < 2)
            continue; // below the minimum prefix length (MINPREFIX 2)
        // wildcard: walk the field's tag dictionary
        foreach (tk, ref ps; *f.tags)
        {
            bool hit;
            final switch (t.mode)
            {
            case TagMode.exact:
                break;
            case TagMode.prefix:
                hit = tk.length >= key.length && tk[0 .. key.length] == key;
                break;
            case TagMode.suffix:
                hit = tk.length >= key.length && tk[$ - key.length .. $] == key;
                break;
            case TagMode.infix:
                hit = false;
                if (tk.length >= key.length)
                    foreach (st; 0 .. tk.length - key.length + 1)
                        if (tk[st .. st + key.length] == key)
                        {
                            hit = true;
                            break;
                        }
                break;
            }
            if (hit)
                acc = unite(acc, ps.ids[], ar);
        }
    }
    return acc;
}

private IdSet evalNode(FtIndex* ix, QNode* nd, ref Arena ar, IdSet universe) @nogc nothrow
{
    final switch (nd.kind)
    {
    case QK.none:
        return null;
    case QK.all:
        return universe;
    case QK.tag:
        return tagSet(ix, *nd, ar);
    case QK.num:
        return numRange(ix, nd.field, nd.lo, nd.hi, nd.loEx, nd.hiEx, ar);
    case QK.and:
        {
            auto a = evalNode(ix, nd.a, ar, universe);
            if (a.length == 0)
                return null;
            return intersect(a, evalNode(ix, nd.b, ar, universe), ar);
        }
    case QK.or:
        return unite(evalNode(ix, nd.a, ar, universe), evalNode(ix, nd.b, ar, universe), ar);
    case QK.not:
        return minus(universe, evalNode(ix, nd.a, ar, universe), ar);
    }
}

// ------------------------------------------------------------------ FT.SEARCH

struct SearchOpts
{
    bool nocontent, withscores, withsortkeys, withpayloads, explainscore;
    long offset = 0, num = 10;
    int dialect = 1;
    const(char)[] sortName;
    bool sortSet, sortDesc;
    const(RVal)[] ret; // RETURN specs (name [AS alias])...
    bool hasReturn;
    const(RVal)[] params;
    const(RVal)[] inkeys;
    bool hasInkeys;
    struct Filter
    {
        const(char)[] field;
        double lo, hi;
        bool loEx, hiEx;
    }

    Filter[16] filters;
    size_t nfilters;
}

/// Default DIALECT (FT.CONFIG SET DEFAULT_DIALECT): 1, as on the wire.
__gshared int gFtDefaultDialect = 1;

private bool parseBound(scope const(char)[] s, out double v, out bool ex) @nogc nothrow
{
    if (s.length && s[0] == '(')
    {
        ex = true;
        s = s[1 .. $];
    }
    if (eqICKeyword(s, "INF") || eqICKeyword(s, "+INF"))
    {
        v = double.infinity;
        return true;
    }
    if (eqICKeyword(s, "-INF"))
    {
        v = -double.infinity;
        return true;
    }
    return parseDouble(s, v);
}

/// Parse the FT.SEARCH options after the query. false = error written to `o`.
bool parseSearchOpts(const(RVal)[] a, ref SearchOpts so, ref ByteBuffer o) @nogc nothrow
{
    so.dialect = gFtDefaultDialect;
    size_t i = 0;
    void unknown(size_t at)
    {
        char[24] nb = void;
        import core.stdc.stdio : snprintf;

        immutable n = snprintf(nb.ptr, nb.length, "%d", cast(int)(at + 1));
        o.append("-SEARCH_ARG_UNRECOGNIZED Unknown argument `");
        o.append(a[at].str);
        o.append("` at position ");
        o.append(nb[0 .. n]);
        o.append(" for <main>\r\n");
    }

    bool countList(size_t at, out const(RVal)[] list, scope const(char)[] what)
    {
        long n;
        if (at + 1 >= a.length || !parseLong(a[at + 1].str, n) || n < 0
                || at + 2 + n > a.length)
        {
            ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", what);
            return false;
        }
        list = a[at + 2 .. at + 2 + cast(size_t) n];
        return true;
    }

    while (i < a.length)
    {
        auto kw = a[i].str;
        if (eqICKeyword(kw, "NOCONTENT"))
        {
            so.nocontent = true;
            i++;
        }
        else if (eqICKeyword(kw, "VERBATIM") || eqICKeyword(kw, "NOSTOPWORDS")
                || eqICKeyword(kw, "INORDER"))
            i++;
        else if (eqICKeyword(kw, "WITHSCORES"))
        {
            so.withscores = true;
            i++;
        }
        else if (eqICKeyword(kw, "WITHPAYLOADS"))
        {
            so.withpayloads = true;
            i++;
        }
        else if (eqICKeyword(kw, "WITHSORTKEYS"))
        {
            so.withsortkeys = true;
            i++;
        }
        else if (eqICKeyword(kw, "EXPLAINSCORE"))
        {
            so.explainscore = true;
            i++;
        }
        else if (eqICKeyword(kw, "FILTER"))
        {
            if (i + 3 >= a.length)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for FILTER");
                return false;
            }
            SearchOpts.Filter f;
            f.field = a[i + 1].str;
            if (!parseBound(a[i + 2].str, f.lo, f.loEx) || !parseBound(a[i + 3].str, f.hi, f.hiEx))
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Bad upper range: ", a[i + 3].str);
                return false;
            }
            if (so.nfilters < so.filters.length)
                so.filters[so.nfilters++] = f;
            i += 4;
        }
        else if (eqICKeyword(kw, "GEOFILTER"))
        {
            ftErr(o, "ERR", "dreads: GEOFILTER is not supported yet");
            return false;
        }
        else if (eqICKeyword(kw, "INKEYS"))
        {
            if (!countList(i, so.inkeys, "INKEYS"))
                return false;
            so.hasInkeys = true;
            i += 2 + so.inkeys.length;
        }
        else if (eqICKeyword(kw, "INFIELDS"))
        {
            const(RVal)[] l;
            if (!countList(i, l, "INFIELDS"))
                return false;
            i += 2 + l.length;
        }
        else if (eqICKeyword(kw, "RETURN"))
        {
            if (!countList(i, so.ret, "RETURN"))
                return false;
            so.hasReturn = so.ret.length > 0;
            if (so.ret.length == 0)
                so.nocontent = true; // RETURN 0: ids only
            i += 2 + so.ret.length;
        }
        else if (eqICKeyword(kw, "SUMMARIZE") || eqICKeyword(kw, "HIGHLIGHT"))
        {
            // F2 (TEXT): accepted for grammar, no effect on TAG/NUMERIC fields
            i++;
            while (i < a.length)
            {
                auto s = a[i].str;
                if (eqICKeyword(s, "FIELDS"))
                {
                    long n;
                    if (i + 1 >= a.length || !parseLong(a[i + 1].str, n) || n < 0)
                        break;
                    i += 2 + cast(size_t) n;
                }
                else if (eqICKeyword(s, "FRAGS") || eqICKeyword(s, "LEN")
                        || eqICKeyword(s, "SEPARATOR"))
                    i += 2;
                else if (eqICKeyword(s, "TAGS"))
                    i += 3;
                else
                    break;
            }
            if (i > a.length)
                i = a.length;
        }
        else if (eqICKeyword(kw, "SLOP") || eqICKeyword(kw, "TIMEOUT")
                || eqICKeyword(kw, "LANGUAGE") || eqICKeyword(kw, "EXPANDER")
                || eqICKeyword(kw, "SCORER") || eqICKeyword(kw, "PAYLOAD"))
        {
            if (i + 1 >= a.length)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Bad arguments for ", kw);
                return false;
            }
            i += 2;
        }
        else if (eqICKeyword(kw, "SORTBY"))
        {
            if (so.sortSet)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Multiple SORTBY steps are not allowed");
                return false;
            }
            if (i + 1 >= a.length)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "SORTBY requires a field");
                return false;
            }
            so.sortSet = true;
            so.sortName = a[i + 1].str;
            if (so.sortName.length && so.sortName[0] == '@')
                so.sortName = so.sortName[1 .. $];
            i += 2;
            if (i < a.length && (eqICKeyword(a[i].str, "ASC") || eqICKeyword(a[i].str, "DESC")))
            {
                so.sortDesc = eqICKeyword(a[i].str, "DESC");
                i++;
            }
            if (i < a.length && eqICKeyword(a[i].str, "WITHCOUNT"))
                i++;
        }
        else if (eqICKeyword(kw, "LIMIT"))
        {
            if (i + 2 >= a.length)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "LIMIT requires two arguments");
                return false;
            }
            long off, num;
            if (!parseLong(a[i + 1].str, off) || !parseLong(a[i + 2].str, num) || off < 0 || num < 0)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "LIMIT needs two numeric arguments");
                return false;
            }
            so.offset = off;
            so.num = num;
            i += 3;
        }
        else if (eqICKeyword(kw, "PARAMS"))
        {
            if (!countList(i, so.params, "PARAMS"))
                return false;
            if (so.params.length % 2)
            {
                ftErr(o, "SEARCH_PARSE_ARGS", "Parameters must be name value pairs");
                return false;
            }
            i += 2 + so.params.length;
        }
        else if (eqICKeyword(kw, "DIALECT"))
        {
            long d;
            if (i + 1 >= a.length || !parseLong(a[i + 1].str, d) || d < 1 || d > 4)
            {
                ftErr(o, "SEARCH_PARSE_ARGS",
                        "DIALECT requires a non negative integer >=1 and <= 4");
                return false;
            }
            so.dialect = cast(int) d;
            i += 2;
        }
        else
        {
            unknown(i);
            return false;
        }
    }
    return true;
}

/// One result: its doc id, and the sort key (when SORTBY).
private struct Hit
{
    uint id;
    ulong seq; // tie order
    ubyte kind; // 0 missing, 1 number, 2 string
    double num;
    const(char)[] str; // kind 1 with str set: ordered by number, shown as `$str`
}

private int cmpHit(ref const Hit x, ref const Hit y, bool desc) @nogc nothrow pure @safe
{
    // missing values go last in both directions
    if (x.kind == 0 || y.kind == 0)
        return (x.kind == 0) - (y.kind == 0);
    int c;
    if (x.kind == 1 && y.kind == 1)
        c = x.num < y.num ? -1 : x.num > y.num ? 1 : 0;
    else
    {
        auto a = x.str, b = y.str;
        immutable m = a.length < b.length ? a.length : b.length;
        c = 0;
        foreach (k; 0 .. m)
            if (a[k] != b[k])
            {
                c = cast(ubyte) a[k] < cast(ubyte) b[k] ? -1 : 1;
                break;
            }
        if (c == 0)
            c = a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
    }
    return desc ? -c : c;
}

private void sortHits(Hit[] h, bool desc) @nogc nothrow
{
    import std.algorithm.sorting : sort;

    // ties by doc id — reversed with the direction, as redis:8 orders them
    sort!((a, b) {
        immutable c = cmpHit(a, b, desc);
        return c != 0 ? c < 0 : (desc ? a.seq > b.seq : a.seq < b.seq);
    })(h);
}

/// Sort-key bytes for the wire (WITHSORTKEYS): `#<num>` / `$<str>`.
private void repSortKey(ref ByteBuffer o, ref const Hit h) @nogc nothrow
{
    if (h.kind == 0)
    {
        repNullBulk(o);
        return;
    }
    char[48] b = void;
    if (h.kind == 1 && h.str is null)
    {
        auto s = ftFmtNum(b, h.num);
        o.append("$");
        appendNum(o, s.length + 1);
        o.append("\r\n#");
        o.append(s);
        o.append("\r\n");
    }
    else
    {
        o.append("$");
        appendNum(o, h.str.length + 1);
        o.append("\r\n$");
        o.append(h.str);
        o.append("\r\n");
    }
}

/// Render one document's reply part (key included) in the client protocol.
private void renderDoc(FtIndex* ix, ref const SearchOpts so, ref const Hit h, int sortField,
        Keyspace* ks, ref ByteBuffer o) @nogc nothrow @trusted
{
    auto key = ix.keyOf[h.id];
    auto obj = liveObj(ks, key);
    immutable r3 = gRespProto >= 3;
    // the content fields
    void emitFields()
    {
        if (obj is null || obj.type != ObjType.hash)
        {
            if (r3)
                repMapHeader(o, 0);
            else
                repArrayHeader(o, 0);
            return;
        }
        if (so.hasReturn)
        {
            // RETURN name [AS alias] ... (a schema attribute reads its field)
            size_t pairs = 0;
            ByteBuffer tmp;
            for (size_t i = 0; i < so.ret.length; i++)
            {
                const(char)[] nm = so.ret[i].str;
                const(char)[] outName = nm;
                if (i + 2 < so.ret.length && eqICKeyword(so.ret[i + 1].str, "AS"))
                {
                    outName = so.ret[i + 2].str;
                    i += 2;
                }
                const(char)[] src = nm;
                immutable fi = ix.fieldByAttr(nm);
                if (fi >= 0)
                    src = ix.fields[fi].ident;
                char[24] sc = void;
                bool found;
                auto v = hashField(obj, src, sc, found);
                if (!found)
                    continue;
                char[48] nb = void;
                if (fi >= 0 && ix.fields[fi].type == FtType.numeric
                        && (ix.fields[fi].flags & FF_SORTABLE))
                {
                    // a SORTABLE number comes back normalized (`1e3` -> 1000)
                    double dv;
                    if (parseNumField(v, dv))
                        v = ftFmtNum(nb, dv);
                }
                repBulk(tmp, outName);
                repBulk(tmp, v);
                pairs++;
            }
            if (r3)
                repMapHeader(o, pairs);
            else
                repArrayHeader(o, pairs * 2);
            o.append(tmp.data);
            tmp.release();
            return;
        }
        // every field, in the hash's own order; under SORTBY the sort field first
        const(char)[] first;
        if (sortField >= 0)
        {
            char[24] sc = void;
            bool found;
            cast(void) hashField(obj, ix.fields[sortField].ident, sc, found);
            if (found)
                first = ix.fields[sortField].ident;
        }
        immutable n = obj.hash.length;
        if (r3)
            repMapHeader(o, n);
        else
            repArrayHeader(o, n * 2);
        if (first.length)
        {
            char[24] sc = void;
            bool found;
            repBulk(o, ix.fields[sortField].attr);
            repBulk(o, hashField(obj, first, sc, found));
        }
        foreach (fk, ref fv; obj.hash)
        {
            if (first.length && fk == first)
                continue;
            char[24] sc = void;
            repBulk(o, fk);
            repBulk(o, fv.bytes(sc[]));
        }
    }

    if (r3)
    {
        size_t pairs = 2 + (so.withscores ? 1 : 0) + (so.withsortkeys ? 1 : 0)
            + (so.withpayloads ? 1 : 0) + (so.nocontent ? 0 : 1);
        repMapHeader(o, pairs);
        repSimple(o, "id");
        repBulk(o, key);
        if (so.withscores)
        {
            repSimple(o, "score");
            o.append(",nan\r\n");
        }
        if (so.withpayloads)
        {
            repSimple(o, "payload");
            repNullBulk(o);
        }
        if (so.withsortkeys)
        {
            repSimple(o, "sortkey");
            repSortKey(o, h);
        }
        if (!so.nocontent)
        {
            repSimple(o, "extra_attributes");
            emitFields();
        }
        repSimple(o, "values");
        repArrayHeader(o, 0);
        return;
    }
    repBulk(o, key);
    if (so.withscores)
        repBulk(o, "nan");
    if (so.withpayloads)
        repNullBulk(o);
    if (so.withsortkeys)
        repSortKey(o, h);
    if (!so.nocontent)
        emitFields();
}

private size_t itemsPerDoc(ref const SearchOpts so) @nogc nothrow pure @safe
{
    return 1 + (so.withscores ? 1 : 0) + (so.withpayloads ? 1 : 0)
        + (so.withsortkeys ? 1 : 0) + (so.nocontent ? 0 : 1);
}

private void searchHeader(ref ByteBuffer o, ref const SearchOpts so, long total, size_t n) @nogc nothrow
{
    if (gRespProto >= 3)
    {
        repMapHeader(o, 5);
        repSimple(o, "attributes");
        repArrayHeader(o, 0);
        repSimple(o, "format");
        repSimple(o, "STRING");
        repSimple(o, "results");
        repArrayHeader(o, n);
    }
    else
    {
        repArrayHeader(o, 1 + n * itemsPerDoc(so));
        repInt(o, total);
    }
}

private void searchTrailer(ref ByteBuffer o, long total) @nogc nothrow
{
    if (gRespProto >= 3)
    {
        repSimple(o, "total_results");
        repInt(o, total);
        repSimple(o, "warning");
        repArrayHeader(o, 0);
    }
}

/// FT.SEARCH index query [options]. `partial`: this is one shard's share of a
/// scattered query — answer the internal partial form (see ftMergeSearch).
void ftSearch(const(RVal)[] args, ref ByteBuffer o, ref Arena ar, bool partial) @nogc nothrow @trusted
{
    if (args.length < 2)
        return ftArity(o, "FT.SEARCH");
    auto ix = findIndex(args[0].str);
    if (ix is null)
        return ftErr(o, "SEARCH_INDEX_NOT_FOUND", "Index not found: ", args[0].str);
    SearchOpts so;
    if (!parseSearchOpts(args[2 .. $], so, o))
        return;
    int sortField = -1;
    if (so.sortSet)
    {
        sortField = ix.fieldByAttr(so.sortName);
        if (sortField < 0)
            return ftErr(o, "SEARCH_PROP_NOT_FOUND", "Property `", so.sortName,
                    "` not loaded nor in schema");
    }
    {
        // writes of this very command batch (MULTI, scripts) first
        import dreads.notify : ftTakePendingKeys;

        ftTakePendingKeys();
        ftFlush();
    }

    QParser qp;
    qp.q = args[1].str;
    qp.dialect = so.dialect;
    qp.ix = ix;
    qp.ar = &ar;
    qp.params = so.params;
    QNode* root;
    qp.skipWs();
    if (qp.atEnd())
        root = qp.mk(QK.none);
    else if (isStarQuery(qp.q, so.dialect))
        root = qp.mk(QK.all);
    else if (qp.q[qp.p] == '*')
    {
        // `*` followed by more: the error names the next token
        qp.p++;
        qp.skipWs();
        size_t e = qp.p;
        if (e < qp.q.length && qp.q[e] == '@')
            e++;
        immutable ns = e;
        while (e < qp.q.length && isWordChar(qp.q[e]))
            e++;
        qp.syntaxAt(qp.p, qp.q[ns .. e]);
    }
    else
    {
        root = qp.parseTop();
        qp.skipWs();
        if (!qp.failed && !qp.atEnd())
            qp.syntaxAt(qp.p, qp.nearAt(qp.p));
    }
    if (qp.failed)
        return ftErr(o, qp.errCode, qp.emsg[0 .. qp.elen]);
    ix.uses++;
    ix.dialectUse[so.dialect - 1]++;

    auto universe = allIds(ix, ar);
    IdSet ids = evalNode(ix, root, ar, universe);
    foreach (ref f; so.filters[0 .. so.nfilters])
    {
        immutable fi = ix.fieldByAttr(f.field);
        if (fi < 0 || ix.fields[fi].type != FtType.numeric)
        {
            ids = null;
            break;
        }
        ids = intersect(ids, numRange(ix, fi, f.lo, f.hi, f.loEx, f.hiEx, ar), ar);
    }
    if (so.hasInkeys)
    {
        auto ks = ar.allocArray!uint(so.inkeys.length + 1);
        size_t n = 0;
        foreach (ref k; so.inkeys)
            if (auto id = ix.byKey.get(k.str))
                ks[n++] = *id;
        import std.algorithm.sorting : sort;

        sort(ks[0 .. n]);
        ids = intersect(ids, ks[0 .. n], ar);
    }

    auto ks0 = db0();
    long total = cast(long) ids.length;
    immutable want = so.offset + so.num; // what this shard must contribute
    // hits: sort keys when SORTBY
    Hit[] hits = ar.allocArray!Hit(ids.length + 1)[0 .. ids.length];
    foreach (k, id; ids)
    {
        hits[k] = Hit(id, ix.seqOf[id], 0, 0, null);
        if (sortField < 0)
            continue;
        auto f = &ix.fields[sortField];
        if (f.type == FtType.numeric)
        {
            // ordered by value; a non-SORTABLE field shows its raw text
            immutable v = (*f.nums)[id];
            if (v == v)
            {
                hits[k].kind = 1;
                hits[k].num = v;
                if (!(f.flags & FF_SORTABLE))
                {
                    auto obj = liveObj(ks0, ix.keyOf[id]);
                    char[24] sc = void;
                    bool found;
                    if (obj !is null && obj.type == ObjType.hash)
                        hits[k].str = ar.dupString(hashField(obj, f.ident, sc, found));
                    if (hits[k].str is null)
                        hits[k].str = "";
                }
            }
            continue;
        }
        auto obj = liveObj(ks0, ix.keyOf[id]);
        if (obj is null || obj.type != ObjType.hash)
            continue;
        char[24] sc = void;
        bool found;
        auto raw = hashField(obj, f.ident, sc, found);
        if (!found)
            continue;
        hits[k].kind = 2;
        if (f.type == FtType.tag && (f.flags & FF_SORTABLE) && !(f.flags & FF_UNF))
        {
            auto lw = ar.allocArray!char(raw.length + 1);
            foreach (q, ch; raw)
                lw[q] = lowerA(ch);
            hits[k].str = lw[0 .. raw.length];
        }
        else
            hits[k].str = ar.dupString(raw);
    }
    if (sortField >= 0)
        sortHits(hits, so.sortDesc);

    if (partial)
    {
        // *(2 + 3m) :total :m  then per hit: sortkey-encoding, :seq, rendered doc
        immutable m = cast(size_t)(want < cast(long) hits.length ? want : hits.length);
        repArrayHeader(o, 2 + 3 * m);
        repInt(o, total);
        repInt(o, cast(long) m);
        ByteBuffer one;
        foreach (k; 0 .. m)
        {
            auto h = &hits[k];
            // order key: 'n' + 8 raw bytes of the double | 's' + bytes | '-'
            if (h.kind == 1)
            {
                o.append("$9\r\nn");
                o.append((cast(ubyte*)&h.num)[0 .. 8]);
                o.append("\r\n");
            }
            else if (h.kind == 2)
            {
                o.append("$");
                appendNum(o, h.str.length + 1);
                o.append("\r\ns");
                o.append(h.str);
                o.append("\r\n");
            }
            else
                o.append("$1\r\n-\r\n");
            repInt(o, cast(long) h.seq);
            one.clear();
            renderDoc(ix, so, *h, sortField, ks0, one);
            repBulk(o, cast(const(char)[]) one.data);
        }
        one.release();
        return;
    }

    size_t from = cast(size_t)(so.offset < cast(long) hits.length ? so.offset : hits.length);
    size_t to = cast(size_t)(want < cast(long) hits.length ? want : hits.length);
    searchHeader(o, so, total, to - from);
    foreach (k; from .. to)
        renderDoc(ix, so, hits[k], sortField, ks0, o);
    searchTrailer(o, total);
}

/// Router side of a scattered FT.SEARCH: merge the shards' partial answers.
void ftMergeSearch(const(RVal)[] args, scope const(ubyte)[][] replies, ref ByteBuffer o) @nogc nothrow @trusted
{
    import dreads.resp : parseValue, ParseStatus;

    foreach (r; replies)
        if (r.length && r[0] == '-')
        {
            o.append(r);
            return;
        }
    SearchOpts so;
    {
        ByteBuffer eb;
        if (args.length < 2 || !parseSearchOpts(args[2 .. $], so, eb))
        {
            o.append(eb.data);
            eb.release();
            return;
        }
        eb.release();
    }
    static struct MHit
    {
        ubyte kind;
        double num;
        const(char)[] str;
        const(char)[] doc;
        ulong seq;
    }

    Arena ar;
    long total = 0;
    size_t cnt = 0;
    RVal[64] parsed;
    foreach (si, r; replies)
    {
        size_t p = 0;
        if (parseValue(r, p, ar, parsed[si]) != ParseStatus.ok || parsed[si].type != RType.Array
                || parsed[si].arr.length < 2)
        {
            parsed[si] = RVal.init;
            continue;
        }
        total += parsed[si].arr[0].integer;
        cnt += cast(size_t) parsed[si].arr[1].integer;
    }
    auto hs = ar.allocArray!MHit(cnt + 1);
    size_t n = 0;
    foreach (si; 0 .. replies.length)
    {
        auto v = &parsed[si];
        if (v.type != RType.Array || v.arr.length < 2)
            continue;
        immutable m = cast(size_t) v.arr[1].integer;
        foreach (k; 0 .. m)
        {
            if (2 + 3 * k + 2 >= v.arr.length)
                break;
            auto sk = v.arr[2 + 3 * k].str;
            MHit h;
            if (sk.length == 9 && sk[0] == 'n')
            {
                h.kind = 1;
                memcpy(&h.num, sk.ptr + 1, 8);
            }
            else if (sk.length >= 1 && sk[0] == 's')
            {
                h.kind = 2;
                h.str = sk[1 .. $];
            }
            h.seq = cast(ulong) v.arr[2 + 3 * k + 1].integer;
            h.doc = v.arr[2 + 3 * k + 2].str;
            hs[n++] = h;
        }
    }
    auto hits = hs[0 .. n];
    if (!so.sortSet)
    {
        import std.algorithm.sorting : sort;

        sort!((a, b) => a.seq < b.seq)(hits);
    }
    else
    {
        import std.algorithm.sorting : sort;

        immutable desc = so.sortDesc;
        sort!((a, b) {
            Hit x = Hit(0, a.seq, a.kind, a.num, a.str), y = Hit(0, b.seq, b.kind, b.num, b.str);
            immutable c = cmpHit(x, y, desc);
            if (c != 0)
                return c < 0;
            return desc ? a.seq > b.seq : a.seq < b.seq;
        })(hits);
    }
    immutable want = so.offset + so.num;
    size_t from = cast(size_t)(so.offset < cast(long) n ? so.offset : n);
    size_t to = cast(size_t)(want < cast(long) n ? want : n);
    searchHeader(o, so, total, to - from);
    foreach (k; from .. to)
        o.append(hits[k].doc);
    searchTrailer(o, total);
}
