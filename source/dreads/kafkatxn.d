/// The transactions of Kafka (KIP-98): who may write in one, what it touched, and its end.
///
/// A transactional id has a home thread, which decides (txnApply: one step, nothing in it waits). What it decided is
/// written, by the fiber that asked, before the client hears of it, in the database of Kafka:
///
///     kafka.tx.<id>   a hash. s: "pid epoch timeout since end last"; p<partition>:<topic>: touched; g<group>: a group
///                     whose offsets may come; o<partition>:<topic>\n<group>: "offset epoch -" or "offset epoch =metadata"
///     kafka.txopen    the ids with an open transaction
///     kafka.txseen    there has been one: readers of committed messages have something to look for
///
/// So a start, or the next raft leader, goes on where it was: an open transaction waits for its producer until its time
/// is over, one that was ending is ended. The home thread keeps in memory what it read, for as long as it is used.
module dreads.kafkatxn;

import dreads.kafka : completePartition, gKafkaExec, gKafkaTxnSeen, kgOp, storeTxnOffset;
import dreads.kafkagroup : kgNowMs, KgRd, KGOP_TXN, newProducerId, wI16, wI32, wStr16, wU8;
import dreads.mem : ByteBuffer;
import core.atomic : atomicLoad, atomicStore;

@trusted nothrow:

// What is answered (Kafka's numbers).
public enum short TX_NONE = 0, TX_LOAD_FAILED = 15, TX_FENCED = 47, TX_INVALID_STATE = 48, TX_NO_MAPPING = 49, TX_BAD_TIMEOUT = 50, TX_CONCURRENT = 51;
// What only this server says to itself.
private enum short TX_UNKNOWN = -101; /// the home thread has to be told first
private enum short TX_FINISH = -102; /// whoever asked has to end what there is, and ask again

private enum ubyte LOAD = 1, INIT = 2, ADD = 3, GROUP = 4, OFFSETS = 5, END = 6, DONE = 7, DUE = 8, HAS = 9;

private enum long KEEP_MS = 7 * 24 * 3600 * 1000L; // transactional.id.expiration.ms
private enum int MAX_TIMEOUT_MS = 900_000; // transaction.max.timeout.ms
private enum size_t MAX_PARTS = 1 << 16; // partitions, and offsets, of one transaction
private enum size_t MAX_META = 8 << 20; // bytes of metadata of the offsets of one

public struct TxnPart
{
    string topic;
    int part;
}

public struct TxnOffset
{
    TxnPart of;
    string group;
    long at;
    int epoch = -1;
    string meta;
}

/// An id, at its home thread.
private final class Txn
{
    long pid;
    short epoch = -1;
    int timeout = 60_000;
    long since; /// unix ms; 0: none is open
    ubyte end; /// 1: it is being committed; 2: aborted
    ubyte last; /// how the one before ended, for who asks twice
    bool busy; /// somebody is ending it
    bool fenced; /// the epoch went up for the end: the partitions have to know
    long used;
    bool[TxnPart] parts;
    bool[string] groups;
    TxnOffset[string] offs; /// by field
    size_t metaBytes;

nothrow:
    void clear()
    {
        parts = null;
        groups = null;
        offs = null;
        metaBytes = 0;
        since = 0;
        end = 0;
        fenced = false;
    }
}

private Txn[string] tTxns; // those at home here
private ulong tTerm; // (raft) what is above is of this term

/// (raft) The term in which this node leads, 0 if it does not. null: it is alone.
public __gshared ulong function() nothrow gTxnTerm;

private long unixMs()
{
    import dreads.stream : nowMs;

    return nowMs();
}

/// Forget what another leader may have changed. False: this node is none.
private bool ofThisTerm()
{
    if (gTxnTerm is null)
        return true;
    immutable t = gTxnTerm();
    if (t != tTerm)
    {
        tTxns = null;
        tTerm = t;
    }
    return t != 0;
}

private string stateOf(const Txn t)
{
    import std.conv : text;

    try
        return text(t.pid, ' ', t.epoch, ' ', t.timeout, ' ', t.since, ' ', t.end, ' ', t.last);
    catch (Exception)
        return "";
}

private string fieldOf(const TxnPart p)
{
    import std.conv : text;

    try
        return text(p.part, ':', p.topic);
    catch (Exception)
        return "";
}

private bool partOf(scope const(char)[] s, out TxnPart p)
{
    size_t k;
    for (; k < s.length && s[k] >= '0' && s[k] <= '9' && k < 9; k++)
        p.part = p.part * 10 + (s[k] - '0');
    if (k == 0 || k >= s.length || s[k] != ':')
        return false;
    p.topic = s[k + 1 .. $].idup;
    return true;
}

/// Numbers with a blank between them; what is left begins after the one of the last.
private long number(ref const(char)[] s)
{
    bool neg;
    size_t k;
    if (s.length && s[0] == '-')
    {
        neg = true;
        k = 1;
    }
    long x;
    for (; k < s.length && s[k] >= '0' && s[k] <= '9'; k++)
        x = x * 10 + (s[k] - '0');
    s = s[(k < s.length ? k + 1 : k) .. $];
    return neg ? -x : x;
}

private void wI64(ref ByteBuffer o, long x)
{
    wI32(o, cast(int)(x >> 32));
    wI32(o, cast(int) x);
}

private long i64(ref KgRd r)
{
    immutable hi = r.i32();
    return long(hi) << 32 | cast(uint) r.i32();
}

private void tell(ref ByteBuffer o, const Txn t, short err)
{
    wI16(o, err);
    wStr16(o, stateOf(t));
    wI64(o, t.pid);
    wI16(o, t.epoch);
}

/// What whoever ends it has to do.
private void tellWork(ref ByteBuffer o, Txn t, short err)
{
    t.busy = true;
    tell(o, t, err);
    wU8(o, t.end);
    wU8(o, t.fenced);
    wI32(o, cast(int) t.parts.length);
    foreach (ref const p, _; t.parts)
    {
        wStr16(o, p.topic);
        wI32(o, p.part);
    }
    wI32(o, cast(int) t.groups.length);
    foreach (g, _; t.groups)
        wStr16(o, g);
    wI32(o, cast(int) t.offs.length);
    foreach (ref const x; t.offs)
    {
        wStr16(o, x.of.topic);
        wI32(o, x.of.part);
        wStr16(o, x.group);
        wI64(o, x.at);
        wI32(o, x.epoch);
        wStr16(o, x.meta);
    }
}

/// One step of the transactional id `id`, at its home thread.
public void txnApply(scope const(char)[] id, ref KgRd r, ref ByteBuffer o)
{
    immutable what = r.u8();
    if (!ofThisTerm())
        return wI16(o, TX_LOAD_FAILED);
    auto at = id in tTxns;
    if (what == LOAD)
    {
        if (at !is null) // (somebody else was first)
            return wI16(o, TX_NONE);
        auto t = new Txn;
        const(char)[] s = r.str16();
        if (s.length)
        {
            t.pid = number(s);
            t.epoch = cast(short) number(s);
            t.timeout = cast(int) number(s);
            t.since = number(s);
            t.end = cast(ubyte) number(s);
            t.last = cast(ubyte) number(s);
            t.fenced = t.end == 2; // (not written: the partitions are told once more than they have to be)
        }
        foreach (_; 0 .. r.i32())
        {
            auto f = r.str16();
            auto v = r.str16();
            if (!r.ok)
                break;
            TxnPart p;
            if (!f.length || t.since == 0) // (left over)
                continue;
            if (f[0] == 'p' && partOf(f[1 .. $], p))
                t.parts[p] = true;
            else if (f[0] == 'g')
                t.groups[f[1 .. $].idup] = true;
            else if (f[0] == 'o')
            {
                size_t k = 1;
                while (k < f.length && f[k] != '\n')
                    k++;
                if (k == f.length || !partOf(f[1 .. k], p))
                    continue;
                TxnOffset x = {of: p, group: f[k + 1 .. $].idup};
                const(char)[] n = v;
                x.at = number(n);
                x.epoch = cast(int) number(n);
                x.meta = n.length && n[0] == '=' ? n[1 .. $].idup : null;
                t.metaBytes += x.meta.length;
                t.offs[f.idup] = x;
            }
        }
        if (!r.ok)
            return wI16(o, TX_LOAD_FAILED);
        t.used = kgNowMs();
        tTxns[id.idup] = t;
        return wI16(o, TX_NONE);
    }
    if (at is null)
        return wI16(o, TX_UNKNOWN);
    auto t = *at;
    t.used = kgNowMs();
    if (what == DONE)
    {
        t.busy = false;
        if (r.u8()) // (else the sweep tries again)
        {
            t.last = t.end;
            t.clear();
        }
        return tell(o, t, TX_NONE);
    }
    if (what == DUE) // the sweep: its time is over, or whoever was ending it did not get there
    {
        if (t.busy || !isDue(t))
            return wI16(o, TX_CONCURRENT);
        if (!t.end)
            giveUp(t);
        return tellWork(o, t, TX_FINISH);
    }
    if (what == INIT)
    {
        immutable timeout = r.i32();
        immutable pid = i64(r);
        immutable epoch = r.i16();
        if (t.busy)
            return wI16(o, TX_CONCURRENT);
        if (pid >= 0 && t.epoch >= 0 && (pid != t.pid || epoch != t.epoch))
            return wI16(o, TX_FENCED);
        if (!t.end && t.since)
            giveUp(t); // (what its producer left behind)
        if (t.end)
            return tellWork(o, t, TX_FINISH);
        if (t.epoch < 0 || t.epoch >= short.max - 1)
        {
            t.pid = newProducerId();
            t.epoch = 0;
        }
        else
            t.epoch++; // (a producer that still thinks it is the one is no longer)
        t.timeout = timeout;
        t.last = 0;
        return tell(o, t, TX_NONE);
    }

    immutable pid = i64(r);
    immutable epoch = r.i16();
    if (what == HAS)
    {
        TxnPart p = {topic: r.str16().idup};
        p.part = r.i32();
        return wI16(o, pid != t.pid || epoch < t.epoch ? TX_FENCED : t.end || !t.since || p !in t.parts ? TX_INVALID_STATE : TX_NONE);
    }
    if (t.epoch < 0 || pid != t.pid)
        return wI16(o, TX_NO_MAPPING);
    if (epoch != t.epoch)
        return wI16(o, TX_FENCED);
    if (what == END)
    {
        immutable ubyte how = r.u8() ? 1 : 2;
        if (t.end)
            return t.busy || t.end != how ? wI16(o, t.end != how ? TX_INVALID_STATE : TX_CONCURRENT) : tellWork(o, t, TX_NONE);
        if (!t.since) // (asked again: it is done)
            return wI16(o, t.last == how ? TX_NONE : TX_INVALID_STATE);
        t.end = how;
        return tellWork(o, t, TX_NONE);
    }
    if (t.end)
        return wI16(o, TX_CONCURRENT);
    if (what == OFFSETS)
    {
        auto group = r.str16();
        if (group !in t.groups)
            return wI16(o, TX_INVALID_STATE);
        auto g = group.idup;
        foreach (_; 0 .. r.i32())
        {
            TxnOffset x = {group: g};
            x.of.topic = r.str16().idup;
            x.of.part = r.i32();
            x.at = i64(r);
            x.epoch = r.i32();
            x.meta = r.str16().idup;
            if (!r.ok)
                break;
            immutable f = 'o' ~ fieldOf(x.of) ~ '\n' ~ g;
            if (auto old = f in t.offs)
                t.metaBytes -= old.meta.length;
            else if (t.offs.length >= MAX_PARTS)
                return wI16(o, TX_INVALID_STATE);
            t.metaBytes += x.meta.length;
            if (t.metaBytes > MAX_META)
                return wI16(o, 12); // OFFSET_METADATA_TOO_LARGE
            t.offs[f] = x;
        }
        return tell(o, t, r.ok ? TX_NONE : TX_LOAD_FAILED);
    }
    immutable first = t.since == 0;
    if (what == ADD)
        foreach (_; 0 .. r.i32())
        {
            TxnPart p = {topic: r.str16().idup};
            p.part = r.i32();
            if (!r.ok)
                return wI16(o, TX_LOAD_FAILED);
            if (t.parts.length >= MAX_PARTS)
                return wI16(o, TX_INVALID_STATE);
            t.parts[p] = true;
        }
    else if (what == GROUP)
        t.groups[r.str16().idup] = true;
    else
        return wI16(o, TX_LOAD_FAILED);
    if (first)
        t.since = unixMs();
    tell(o, t, TX_NONE);
    wU8(o, first);
}

private bool isDue(const Txn t)
{
    return t.end || (t.since && unixMs() - t.since >= t.timeout);
}

/// Abort it, and its producer writes no more.
private void giveUp(Txn t)
{
    t.end = 2;
    if (t.epoch < short.max)
        t.epoch++;
    t.fenced = true;
}

/// Every 50 ms, in every thread: those whose time is over; and nobody asked for the others in a while.
public void txnSweep()
{
    import vibe.core.core : runTask;

    if (!tTxns.length || !ofThisTerm())
        return;
    immutable now = kgNowMs();
    string[] idle;
    foreach (id, t; tTxns)
    {
        if (t.busy)
            continue;
        if (isDue(t) && now - t.used >= 50)
        {
            t.used = now + 1000; // (not every 50 ms, where it cannot be written)
            string it = id;
            try
                runTask((string x) nothrow { finishDue(x); }, it);
            catch (Exception)
            {
            }
        }
        else if (!t.since && now - t.used > MAX_TIMEOUT_MS)
            idle ~= id;
    }
    foreach (id; idle)
        tTxns.remove(id);
}

// --- the side of who asks: these wait ---

private bool run(scope const(char)[][] a, ref ByteBuffer rb)
{
    if (gKafkaExec is null)
        return false;
    gKafkaExec(a, rb);
    return rb.length > 0 && rb.data[0] != '-';
}

private bool done(scope const(char)[][] a...)
{
    ByteBuffer rb;
    return run(a, rb);
}

/// The strings of an answer that is a list, or one of them.
public struct Bulks
{
    private const(char)[] d;
    private size_t left;

nothrow:
    this(scope const(ubyte)[] answer) @trusted
    {
        d = cast(const(char)[]) answer;
        if (d.length && d[0] == '$')
            left = 1;
        else if (d.length && (d[0] == '*' || d[0] == '%' || d[0] == '~'))
            left = head() * (answer[0] == '%' ? 2 : 1);
    }

    size_t length() const { return left; }

    private size_t head()
    {
        size_t k = 1, n;
        for (; k < d.length && d[k] >= '0' && d[k] <= '9'; k++)
            n = n * 10 + (d[k] - '0');
        d = k + 2 <= d.length ? d[k + 2 .. $] : null;
        return n;
    }

    bool next(out const(char)[] s) @trusted
    {
        if (!left || d.length < 4 || d[0] != '$' || d[1] == '-')
            return false;
        left--;
        immutable n = head();
        if (n + 2 > d.length)
            return false;
        s = d[0 .. n];
        d = d[n + 2 .. $];
        return true;
    }
}

private string keyOf(scope const(char)[] id) { return "kafka.tx." ~ id.idup; }

/// What the home thread answered, copied.
private struct Said
{
    short err;
    string state;
    long pid;
    short epoch;
    bool first;
    ubyte end;
    bool fenced;
    TxnPart[] parts;
    string[] groups;
    TxnOffset[] offs;
}

private struct Ask
{
    ByteBuffer q;

nothrow:
    this(string id, ubyte what)
    {
        q.appendByte(cast(char) KGOP_TXN);
        wStr16(q, id);
        wU8(q, what);
    }
}

/// Ask its home thread, which gets what is written of it first if it does not know it.
private Said ask(string id, ref Ask a, bool work = false)
{
    Said s;
    foreach (_; 0 .. 3)
    {
        ByteBuffer rep;
        if (!kgOp(id, cast(const(ubyte)[]) a.q.data, rep))
        {
            s.err = TX_LOAD_FAILED;
            return s;
        }
        KgRd r = KgRd(cast(const(ubyte)[]) rep.data);
        s.err = r.i16();
        if (s.err == TX_UNKNOWN)
        {
            if (!load(id))
                break;
            continue;
        }
        if (s.err != TX_NONE && s.err != TX_FINISH)
            return s;
        s.state = r.str16().idup;
        s.pid = i64(r);
        s.epoch = r.i16();
        if (!work && s.err != TX_FINISH)
        {
            s.first = r.ok && r.u8() != 0;
            return s;
        }
        if (!r.ok) // (done long ago)
            return s;
        s.end = r.u8();
        if (!r.ok)
        {
            s.end = 0;
            return s;
        }
        s.fenced = r.u8() != 0;
        foreach (k; 0 .. r.i32())
        {
            TxnPart p = {topic: r.str16().idup};
            p.part = r.i32();
            s.parts ~= p;
        }
        foreach (k; 0 .. r.i32())
            s.groups ~= r.str16().idup;
        foreach (k; 0 .. r.i32())
        {
            TxnOffset x;
            x.of.topic = r.str16().idup;
            x.of.part = r.i32();
            x.group = r.str16().idup;
            x.at = i64(r);
            x.epoch = r.i32();
            x.meta = r.str16().idup;
            s.offs ~= x;
        }
        return s;
    }
    s.err = TX_LOAD_FAILED;
    return s;
}

/// Tell its home thread what is written of it.
private bool load(string id)
{
    ByteBuffer rb;
    const(char)[][2] a = ["hgetall", keyOf(id)];
    if (!run(a[], rb))
        return false;
    string state;
    string[] fs;
    auto all = Bulks(cast(const(ubyte)[]) rb.data);
    const(char)[] f, v;
    while (all.next(f) && all.next(v))
        if (f == "s")
            state = v.idup;
        else
            fs ~= [f.idup, v.idup];
    if (all.length)
        return false;
    auto q = Ask(id, LOAD);
    wStr16(q.q, state);
    wI32(q.q, cast(int)(fs.length / 2));
    foreach (x; fs)
        wStr16(q.q, x);
    ByteBuffer rep;
    if (!kgOp(id, cast(const(ubyte)[]) q.q.data, rep))
        return false;
    KgRd r = KgRd(cast(const(ubyte)[]) rep.data);
    return r.i16() == TX_NONE;
}

/// End what is to be ended. Every step may be done twice: who did it may have been stopped before it was written.
private bool finish(string id, ref Said s)
{
    import dreads.amqp : settled;
    import std.conv : text;

    immutable key = keyOf(id);
    bool good = done("hset", key, "s", s.state);
    settled(); // (what is going to be before what is: each shard has a log of its own)
    if (good)
        foreach (ref p; s.parts)
            if (!completePartition(p.topic, p.part, s.pid, s.epoch, s.end == 1, s.fenced))
            {
                good = false;
                break;
            }
    if (good && s.end == 1)
        foreach (ref x; s.offs)
            if (!storeTxnOffset(x))
            {
                good = false;
                break;
            }
    settled();
    if (good)
    {
        const(char)[][] gone = ["hdel", key];
        foreach (ref p; s.parts)
            gone ~= 'p' ~ fieldOf(p);
        foreach (g; s.groups)
            gone ~= 'g' ~ g;
        foreach (ref x; s.offs)
            gone ~= 'o' ~ fieldOf(x.of) ~ '\n' ~ x.group;
        ByteBuffer rb;
        good = gone.length == 2 || run(gone, rb);
    }
    auto q = Ask(id, DONE);
    if (good)
    {
        // (written first: with the next transaction it would be too late)
        try
            good = done("hset", key, "s", text(s.pid, ' ', s.epoch, ' ', timeoutOf(s.state), " 0 0 ", s.end)) && done("srem", "kafka.txopen", id);
        catch (Exception)
            good = false;
    }
    if (good)
        cast(void) done("pexpire", key, KEEP_TEXT);
    wU8(q.q, good);
    return ask(id, q).err == TX_NONE && good;
}

private enum string KEEP_TEXT = "604800000";
static assert(KEEP_MS == 604_800_000);

private int timeoutOf(string state)
{
    const(char)[] s = state;
    number(s);
    number(s);
    return cast(int) number(s);
}

private void finishDue(string id)
{
    auto q = Ask(id, DUE);
    auto s = ask(id, q, true);
    if (s.err == TX_FINISH)
        cast(void) finish(id, s);
}

/// InitProducerId of a transactional id. `pid` -1: it does not say who it was.
public short txnInit(scope const(char)[] tid, int timeout, long pid, short epoch, out long newPid, out short newEpoch)
{
    newPid = -1;
    newEpoch = -1;
    if (timeout <= 0 || timeout > MAX_TIMEOUT_MS)
        return TX_BAD_TIMEOUT;
    immutable id = tid.idup;
    foreach (_; 0 .. 3)
    {
        auto q = Ask(id, INIT);
        wI32(q.q, timeout);
        wI64(q.q, pid);
        wI16(q.q, epoch);
        auto s = ask(id, q);
        if (s.err == TX_FINISH)
        {
            if (!finish(id, s))
                return TX_CONCURRENT;
            pid = -1; // (it was the one; the epoch went up)
            continue;
        }
        if (s.err != TX_NONE)
            return s.err;
        if (!done("hset", keyOf(id), "s", s.state))
            return TX_LOAD_FAILED;
        cast(void) done("pexpire", keyOf(id), KEEP_TEXT);
        newPid = s.pid;
        newEpoch = s.epoch;
        return TX_NONE;
    }
    return TX_CONCURRENT;
}

private Ask from(string id, ubyte what, long pid, short epoch)
{
    auto q = Ask(id, what);
    wI64(q.q, pid);
    wI16(q.q, epoch);
    return q;
}

/// Write what was added: `fs`, field and value by turns.
private short write(string id, ref Said s, const(char)[][] fs)
{
    if (s.first)
    {
        seen();
        if (!done("sadd", "kafka.txopen", id))
            return TX_LOAD_FAILED;
        fs = cast(const(char)[][])["s", s.state] ~ fs;
    }
    ByteBuffer rb;
    return !fs.length || run(["hset", cast(const(char)[]) keyOf(id)] ~ fs, rb) ? TX_NONE : TX_LOAD_FAILED;
}

/// There is, or was, a transaction: readers have to look.
public void seen()
{
    if (atomicLoad(gKafkaTxnSeen))
        return;
    if (done("set", "kafka.txseen", "1"))
        atomicStore(gKafkaTxnSeen, cast(ubyte) 1);
}

public short txnAdd(scope const(char)[] tid, long pid, short epoch, TxnPart[] parts)
{
    immutable id = tid.idup;
    auto q = from(id, ADD, pid, epoch);
    wI32(q.q, cast(int) parts.length);
    const(char)[][] fs;
    foreach (ref p; parts)
    {
        wStr16(q.q, p.topic);
        wI32(q.q, p.part);
        fs ~= ['p' ~ fieldOf(p), ""];
    }
    auto s = ask(id, q);
    return s.err ? s.err : write(id, s, fs);
}

/// Does it write there now?
public short txnHas(scope const(char)[] tid, long pid, short epoch, TxnPart p)
{
    immutable id = tid.idup;
    auto q = from(id, HAS, pid, epoch);
    wStr16(q.q, p.topic);
    wI32(q.q, p.part);
    return ask(id, q).err;
}

public short txnAddGroup(scope const(char)[] tid, long pid, short epoch, scope const(char)[] group)
{
    immutable id = tid.idup, g = group.idup;
    auto q = from(id, GROUP, pid, epoch);
    wStr16(q.q, g);
    auto s = ask(id, q);
    return s.err ? s.err : write(id, s, ['g' ~ g, ""]);
}

/// Offsets that the group gets if it is committed (all of one group).
public short txnOffsets(scope const(char)[] tid, long pid, short epoch, scope const(char)[] group, TxnOffset[] offs)
{
    import std.conv : text;

    immutable id = tid.idup, g = group.idup;
    auto q = from(id, OFFSETS, pid, epoch);
    wStr16(q.q, g);
    wI32(q.q, cast(int) offs.length);
    const(char)[][] fs;
    foreach (ref x; offs)
    {
        wStr16(q.q, x.of.topic);
        wI32(q.q, x.of.part);
        wI64(q.q, x.at);
        wI32(q.q, x.epoch);
        wStr16(q.q, x.meta);
        try
            fs ~= ['o' ~ fieldOf(x.of) ~ '\n' ~ g, text(x.at, ' ', x.epoch, x.meta.length ? " =" ~ x.meta : " -")];
        catch (Exception)
            return TX_LOAD_FAILED;
    }
    auto s = ask(id, q);
    s.first = false;
    return s.err ? s.err : write(id, s, fs);
}

public short txnEnd(scope const(char)[] tid, long pid, short epoch, bool commit)
{
    immutable id = tid.idup;
    auto q = from(id, END, pid, epoch);
    wU8(q.q, commit);
    auto s = ask(id, q, true);
    if (s.err != TX_NONE || !s.end)
        return s.err;
    return finish(id, s) ? TX_NONE : TX_CONCURRENT; // (asked again, it goes on)
}

/// At the start, and when this node begins to lead: those that are open are known to their home threads, whose sweep
/// ends them in time.
public void txnRecover()
{
    ByteBuffer rb;
    const(char)[][2] a = ["get", "kafka.txseen"];
    if (!run(a[], rb) || rb.data[1] == '-')
        return;
    atomicStore(gKafkaTxnSeen, cast(ubyte) 1);
    const(char)[][2] b = ["smembers", "kafka.txopen"];
    if (!run(b[], rb))
        return;
    string[] ids;
    auto all = Bulks(cast(const(ubyte)[]) rb.data);
    const(char)[] s;
    while (all.next(s))
        ids ~= s.idup;
    foreach (id; ids)
        cast(void) load(id);
}
