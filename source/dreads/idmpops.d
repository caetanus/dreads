module dreads.idmpops;

// The commands of dreads.idmp: XCFGSET, XIDMPRECORD, the options of XADD, and what the log has of it.

import dreads.commands : eqICKeyword, gWriteNoOp, parseLong;
import dreads.idmp : DEFAULT, Idmp, MAX_IDS, MAX_SECONDS;
import dreads.mem : ByteBuffer;
import dreads.obj : Keyspace, ObjType;
import dreads.resp;
import dreads.stream : Stream, StreamID;

@nogc nothrow:

/// IDMP producer id | IDMPAUTO producer, of XADD.
struct Asked
{
nothrow @nogc:
    bool on, auto_;
    const(char)[] producer, name;
    size_t at, words; /// where in the command

    /// `args[p]` is one of the two; false: said what is wrong.
    bool parse(const(RVal)[] args, ref size_t p, ref ByteBuffer o)
    {
        immutable isAuto = args[p].str.length == 8;
        if (args.length - p < (isAuto ? 2 : 3)) // then it is taken for the id of the entry
        {
            repError(o, "ERR Invalid stream ID specified as stream command argument");
            return false;
        }
        if (on)
        {
            repError(o, "ERR syntax error, IDMP/IDMPAUTO specified multiple times");
            return false;
        }
        on = true;
        auto_ = isAuto;
        at = p;
        words = isAuto ? 2 : 3;
        producer = args[p + 1].str;
        if (!auto_)
            name = args[p + 2].str;
        if (producer.length == 0 || !auto_ && name.length == 0)
        {
            repError(o, auto_ ? "ERR syntax error, IDMPAUTO requires a non-empty producer ID"
                    : producer.length == 0 ? "ERR syntax error, IDMP requires a non-empty producer ID"
                    : "ERR syntax error, IDMP requires a non-empty idempotent ID");
            return false;
        }
        p += words;
        return true;
    }
}

/// The start of what the log has of a stream's memory: this many triples of producer, name and entry follow.
void repIdmp(ref ByteBuffer o, scope const(char)[] key, ref const Idmp m, size_t triples)
{
    repIdmp(o, key, m.seconds, m.most, m.added, m.duplicates, triples);
}

void repIdmp(ref ByteBuffer o, scope const(char)[] key, ulong seconds, ulong most, ulong added, ulong duplicates, size_t triples)
{
    import dreads.streamops : repNumber;

    repArrayHeader(o, 6 + 3 * triples);
    repBulk(o, "DREADS.XIDMP");
    repBulk(o, key);
    foreach (n; [seconds, most, added, duplicates].staticArray)
        repNumber(o, n);
}

private T[n] staticArray(T, size_t n)(T[n] a)
{
    return a;
}

/// All that a stream remembers, for the log.
void dumpIdmp(ref ByteBuffer o, scope const(char)[] key, ref Idmp m)
{
    import dreads.streamops : repStreamId;

    enum TOGETHER = 128;
    size_t left;
    foreach (i; 0 .. m.producers.capacity)
        if (m.producers.slotLive(i))
            left += m.producers.valAt(i).line.length;
    if (left == 0)
        repIdmp(o, key, m, 0);
    size_t n;
    foreach (i; 0 .. m.producers.capacity)
    {
        if (!m.producers.slotLive(i))
            continue;
        foreach (ref r; m.producers.valAt(i).line[])
        {
            if (n == 0)
            {
                n = left < TOGETHER ? left : TOGETHER;
                left -= n;
                repIdmp(o, key, m, n);
            }
            n--;
            repBulk(o, m.producers.keyAt(i));
            repBulk(o, r.name);
            repStreamId(o, r.id);
        }
    }
}

/// DREADS.XIDMP key seconds most added duplicates [producer name entry ...]: of the log, where the entries may be gone.
void restoreIdmp(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o)
{
    import dreads.streamops : parseId;

    long[4] n;
    bool wrong;
    auto obj = args.length < 5 ? null : ks.lookupTyped(args[0].str, ObjType.stream, wrong);
    bool ok = obj !is null && (args.length - 5) % 3 == 0;
    foreach (i, ref x; n)
        ok = ok && parseLong(args[1 + i].str, x) && x >= 0;
    ok = ok && n[0] >= 1 && n[0] <= MAX_SECONDS && n[1] >= 1 && n[1] <= MAX_IDS;
    StreamID id;
    for (size_t i = 5; ok && i < args.length; i += 3)
        ok = args[i].str.length && args[i + 1].str.length && parseId(args[i + 2].str, 0, id);
    if (!ok)
    {
        repError(o, "ERR invalid DREADS.XIDMP");
        return;
    }
    auto st = &obj.stream();
    if (st.idmp is null)
        st.idmp = Idmp.make(cast(uint) n[0], cast(uint) n[1]);
    else
        st.idmp.limit(cast(uint) n[0], cast(uint) n[1]);
    for (size_t i = 5; i < args.length; i += 3)
    {
        cast(void) parseId(args[i + 2].str, 0, id);
        st.idmp.put(args[i].str, args[i + 1].str, id);
    }
    st.idmp.added = n[2];
    st.idmp.duplicates = n[3];
    repSimple(o, "OK");
}

/// XCFGSET key [IDMP-DURATION seconds] [IDMP-MAXSIZE ids]
void xcfgset(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o)
{
    if (args.length < 1)
    {
        repError(o, "ERR wrong number of arguments for 'xcfgset' command");
        return;
    }
    auto st = streamOf(ks, args[0].str, o);
    if (st is null)
        return;
    long seconds, most;
    for (size_t i = 1; i < args.length; i += 2)
    {
        immutable ofTime = eqICKeyword(args[i].str, "IDMP-DURATION");
        if (!ofTime && !eqICKeyword(args[i].str, "IDMP-MAXSIZE") || i + 1 == args.length)
        {
            repError(o, "ERR syntax error");
            return;
        }
        auto to = ofTime ? &seconds : &most;
        if (*to)
        {
            repError(o, ofTime ? "ERR IDMP-DURATION specified multiple times" : "ERR IDMP-MAXSIZE specified multiple times");
            return;
        }
        if (!parseLong(args[i + 1].str, *to))
        {
            repError(o, "ERR value is not an integer or out of range");
            return;
        }
        if (*to < 1 || *to > (ofTime ? MAX_SECONDS : MAX_IDS))
        {
            repError(o, ofTime ? "ERR IDMP-DURATION must be between 1 and 86400 seconds"
                    : "ERR IDMP-MAXSIZE must be between 1 and 10000 entries");
            return;
        }
    }
    if (!seconds && !most)
    {
        repError(o, "ERR At least one parameter must be specified");
        return;
    }
    if (st.idmp is null)
        st.idmp = makeDefault();
    gWriteNoOp = !st.idmp.limit(seconds ? cast(uint) seconds : st.idmp.seconds, most ? cast(uint) most : st.idmp.most);
    if (!gWriteNoOp)
        logged(args[0].str, *st.idmp);
    repSimple(o, "OK");
}

/// XIDMPRECORD key producer id entry: as if that entry had come with IDMP.
void xidmprecord(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o)
{
    import dreads.streamops : parseId;

    if (args.length != 4)
    {
        repError(o, "ERR wrong number of arguments for 'xidmprecord' command");
        return;
    }
    StreamID id;
    if (!parseId(args[3].str, 0, id))
    {
        repError(o, "ERR Invalid stream ID specified as stream command argument");
        return;
    }
    if (args[1].str.length == 0 || args[2].str.length == 0)
    {
        repError(o, args[1].str.length == 0 ? "ERR producer ID must be non-empty" : "ERR idempotent ID must be non-empty");
        return;
    }
    auto st = streamOf(ks, args[0].str, o);
    if (st is null)
        return;
    if (st.getEntry(id, (pairs) => 0) < 0)
    {
        repError(o, "ERR No such message in stream");
        return;
    }
    if (st.idmp !is null)
        if (auto p = st.idmp.producers.get(args[1].str))
            if (auto e = p.ids.get(args[2].str))
            {
                gWriteNoOp = true;
                if (*e == id)
                    repSimple(o, "OK");
                else
                    repError(o, "ERR IID already exists for this producer with a different stream ID");
                return;
            }
    if (st.idmp is null)
        st.idmp = makeDefault();
    st.idmp.put(args[1].str, args[2].str, id);
    logged(args[0].str, *st.idmp, args[1].str, args[2].str, id);
    repSimple(o, "OK");
}

private Stream* streamOf(ref Keyspace ks, scope const(char)[] key, ref ByteBuffer o)
{
    bool wrong;
    auto obj = ks.lookupTyped(key, ObjType.stream, wrong);
    if (wrong)
        repError(o, "WRONGTYPE Operation against a key holding the wrong kind of value");
    else if (obj is null)
        repError(o, "ERR no such key");
    return obj is null ? null : &obj.stream();
}

/// With the limits of the server's configuration. In a raft group it is the same on every node: those of all streams.
Idmp* makeDefault()
{
    uint seconds, most;
    defaults(seconds, most);
    return Idmp.make(seconds, most);
}

void defaults(out uint seconds, out uint most) @trusted
{
    import dreads.config : gConfig;

    immutable alone = gConfig.raftNodeId == 0;
    seconds = alone ? cast(uint) gConfig.streamIdmpDuration : DEFAULT;
    most = alone ? cast(uint) gConfig.streamIdmpMaxsize : DEFAULT;
}

private void logged(scope const(char)[] key, ref const Idmp m)
{
    import dreads.commands : propagationOverride;

    propagationOverride.clear();
    repIdmp(propagationOverride, key, m, 0);
}

private void logged(scope const(char)[] key, ref const Idmp m, scope const(char)[] producer, scope const(char)[] name, StreamID id)
{
    import dreads.commands : propagationOverride;

    propagationOverride.clear();
    logMore(key, m, producer, name, id);
}

/// After the XADD that is in the log already.
void logMore(scope const(char)[] key, ref const Idmp m, scope const(char)[] producer, scope const(char)[] name, StreamID id)
{
    import dreads.commands : propagationOverride;
    import dreads.streamops : repStreamId;

    repIdmp(propagationOverride, key, m, 1);
    repBulk(propagationOverride, producer);
    repBulk(propagationOverride, name);
    repStreamId(propagationOverride, id);
}
