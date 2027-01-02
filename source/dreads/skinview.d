/// What the dashboard shows of AMQP, MQTT, Kafka and SQS: what there is, who is connected, and the
/// messages of a queue or a partition, which stay where they are.
///
/// What is in the keyspace is read with commands that only read, as the rest of the dashboard does.
/// What only a thread knows (its connections, what they hold) it writes down itself at the dashboard's
/// interval, and only while somebody is looking: without that there is a comparison twice a second.
module dreads.skinview;

version (DreadsDashboard):

import core.atomic : atomicLoad, atomicStore;
import core.sync.mutex : Mutex;
import core.time : msecs, MonoTime;

import dreads.config : gConfig;
import dreads.dashboard : runCommand, runReads;
import dreads.mem : Arena, ByteBuffer;
import dreads.resp : ParseStatus, parseValue, RType, RVal, repArrayHeader, repBulk;

private enum MAX_THREADS = 64;
private enum LOOKED_MS = 10_000; // so long after the last question it goes on being written down
/// Rows of one kind, at most, in an answer (how many there are is told).
package enum MOST = 500;
private enum MOST_MESSAGES = 50, MOST_BYTES = 1 << 20;

/// What the threads have written down.
private struct Told
{
    ByteBuffer live; // JSON
    ByteBuffer known; // (the first thread's) what is alike in all: JSON
    ByteBuffer names; // ditto: of the AMQP queues, how many priorities each, and its name
}

private __gshared Told[MAX_THREADS] gTold;
private __gshared Mutex gToldLock;
private shared ulong gLookedAt; // when somebody asked, MonoTime ms
private shared ulong[MAX_THREADS] gToldAt;
private shared uint gThreads = 1; // how many there are to tell

/// Before anybody can ask. (Not a module constructor: they would go in a circle.)
package void skinsStart()
{
    if (gToldLock is null)
        gToldLock = new Mutex;
}

private ulong now() @nogc nothrow
{
    return MonoTime.currTime.ticks / (MonoTime.ticksPerSecond / 1000);
}

/// Each thread, at the dashboard's interval: it is the one number `me` of `all`.
package void skinsTell(uint me, uint all) nothrow @trusted
{
    import dreads.amqp : amqpKnown, amqpLive;
    import dreads.mqtt : mqttKnown, mqttLive;
    import dreads.sqs : tSqsFlows;

    if (me == 0)
        atomicStore(gThreads, all < MAX_THREADS ? all : MAX_THREADS);
    immutable asked = atomicLoad(gLookedAt);
    if (asked == 0 || now() - asked > LOOKED_MS || me >= MAX_THREADS)
        return;
    Told mine;
    mine.live.append(`{"amqp":`);
    amqpLive(mine.live);
    mine.live.append(`,"mqtt":`);
    mqttLive(mine.live);
    mine.live.append(`,"sqs":`);
    tSqsFlows.tell(mine.live);
    mine.live.append("}");
    if (me == 0)
    {
        mine.known.append(`{"amqp":`);
        amqpKnown(mine.known, mine.names);
        mine.known.append(`,"mqtt":`);
        mqttKnown(mine.known);
        mine.known.append("}");
    }
    try
        synchronized (gToldLock)
            foreach (i, ref to; gTold[me].tupleof)
            {
                to.clear();
                to.append(mine.tupleof[i].data);
            }
    catch (Exception)
        return;
    atomicStore(gToldAt[me], now());
}

/// Ask the threads, and wait for all of them to have told (a new one to look waits an interval).
private void awaitTold() @trusted
{
    import vibe.core.core : sleep;

    immutable at = now();
    immutable before = atomicLoad(gLookedAt);
    atomicStore(gLookedAt, at);
    immutable fresh = before != 0 && at - before <= LOOKED_MS;
    foreach (_; 0 .. 100)
    {
        bool all = true;
        foreach (ref t; gToldAt[0 .. atomicLoad(gThreads)])
            all = all && (fresh ? atomicLoad(t) != 0 : atomicLoad(t) >= at);
        if (all)
            return;
        sleep(20.msecs);
    }
}

// ---------------------------------------------------------------------------- JSON

/// How long the UTF-8 sequence at `s[i]` is; 0: it is none.
private size_t utf8At(scope const(char)[] s, size_t i) @safe @nogc nothrow pure
{
    immutable ubyte c = s[i];
    if (c < 0x80)
        return 1;
    immutable n = c >= 0xC2 && c < 0xE0 ? 2 : c >= 0xE0 && c < 0xF0 ? 3 : c >= 0xF0 && c < 0xF5 ? 4 : 0;
    if (n == 0 || s.length - i < n)
        return 0;
    foreach (k; 1 .. n)
        if ((s[i + k] & 0xC0) != 0x80)
            return 0;
    immutable ubyte d = s[i + 1];
    if (c == 0xE0 && d < 0xA0 || c == 0xED && d > 0x9F || c == 0xF0 && d < 0x90 || c == 0xF4 && d > 0x8F)
        return 0; // (longer than need be, a surrogate, beyond the last)
    return n;
}

private bool isText(scope const(char)[] s) @safe @nogc nothrow pure
{
    for (size_t i; i < s.length;)
    {
        immutable n = utf8At(s, i);
        if (n == 0 || n == 1 && s[i] < 0x20 && s[i] != '\n' && s[i] != '\t' && s[i] != '\r')
            return false;
        i += n;
    }
    return true;
}

/// `s` as a JSON string, whatever its bytes are.
package void jsonText(ref ByteBuffer o, scope const(char)[] s) nothrow @nogc @trusted
{
    static immutable hex = "0123456789abcdef";
    o.appendByte('"');
    for (size_t i; i < s.length;)
    {
        immutable n = utf8At(s, i);
        immutable c = s[i];
        if (n == 0)
            o.append("\uFFFD");
        else if (n == 1 && (c < 0x20 || c == '"' || c == '\\' || c == 0x7F))
        {
            o.append("\\u00");
            o.appendByte(hex[c >> 4]);
            o.appendByte(hex[c & 15]);
        }
        else
            o.append(s[i .. i + n]);
        i += n ? n : 1;
    }
    o.appendByte('"');
}

/// `"name":`, after a comma unless it is the first.
package void jsonName(ref ByteBuffer o, string name) nothrow @nogc @trusted
{
    const d = o.data;
    if (d.length && d[$ - 1] != '{')
        o.appendByte(',');
    o.appendByte('"');
    o.append(name);
    o.append(`":`);
}

/// A comma, unless the array begins here.
package void jsonNext(ref ByteBuffer o) nothrow @nogc @trusted
{
    const d = o.data;
    if (d.length && d[$ - 1] != '[')
        o.appendByte(',');
}

package void jsonNumber(ref ByteBuffer o, long v) nothrow @nogc @trusted
{
    char[20] b = void;
    size_t at = b.length;
    ulong u = v < 0 ? 0 - cast(ulong) v : v;
    do
        b[--at] = cast(char)('0' + u % 10);
    while (u /= 10);
    if (v < 0)
        b[--at] = '-';
    o.append(b[at .. $]);
}

package void jsonField(ref ByteBuffer o, string name, long v) nothrow @nogc
{
    jsonName(o, name);
    jsonNumber(o, v);
}

/// ditto
package void jsonField(ref ByteBuffer o, string name, scope const(char)[] v) nothrow @nogc
{
    jsonName(o, name);
    jsonText(o, v);
}

/// ditto
package void jsonFlag(ref ByteBuffer o, string name, bool v) nothrow @nogc
{
    jsonName(o, name);
    o.append(v ? "true" : "false");
}

/// What a message carries: its size, and the first of it as text, or in hexadecimal when it is none.
package void jsonBody(ref ByteBuffer o, scope const(char)[] s, size_t most = 4096) nothrow @nogc @trusted
{
    jsonField(o, "size", s.length);
    auto t = s;
    if (t.length > most)
    {
        size_t n = most;
        while (n > 0 && most - n < 4 && (t[n] & 0xC0) == 0x80)
            n--; // (not in the middle of a letter)
        t = t[0 .. n];
    }
    if (isText(t))
    {
        jsonField(o, "body", t);
        return;
    }
    t = t[0 .. t.length > most / 2 ? most / 2 : t.length];
    jsonFlag(o, "hex", true);
    jsonName(o, "body");
    o.appendByte('"');
    foreach (ubyte c; cast(const(ubyte)[]) t)
    {
        o.appendByte("0123456789abcdef"[c >> 4]);
        o.appendByte("0123456789abcdef"[c & 15]);
    }
    o.appendByte('"');
}

unittest
{
    static string js(scope const(char)[] s)
    {
        ByteBuffer o;
        jsonText(o, s);
        return (cast(const(char)[]) o.data).idup;
    }

    assert(js("a\"\\\n\x7F") == `"a\u0022\u005c\u000a\u007f"`);
    assert(js("é€𝄞") == `"é€𝄞"` && js("a\xFFb\xC3") == "\"a\uFFFDb\uFFFD\"");
    assert(js("\xED\xA0\x80") == "\"\uFFFD\uFFFD\uFFFD\"" && js("\xC0\x80") == "\"\uFFFD\uFFFD\"");
    ByteBuffer o;
    o.append("{");
    jsonField(o, "n", long.min);
    jsonBody(o, "\x00\xFF");
    assert(cast(const(char)[]) o.data == `{"n":-9223372036854775808,"size":2,"hex":true,"body":"00ff"`);
    o.clear();
    jsonBody(o, "aé", 2);
    assert(cast(const(char)[]) o.data == `,"size":3,"body":"a"` || cast(const(char)[]) o.data == `"size":3,"body":"a"`);
}

// ---------------------------------------------------------------------------- questions

/// One command's answer.
package struct Answer
{
    ByteBuffer raw;
    Arena arena;
    RVal v;

    @disable this(this);

    /// Ask it in the database of a skin.
    bool of(uint db, scope const(char)[][] args...) nothrow @trusted
    {
        ByteBuffer cmd;
        repArrayHeader(cmd, args.length);
        foreach (a; args)
            repBulk(cmd, a);
        raw.clear();
        return runCommand(cmd.data, cast(ushort) db, raw) && parse();
    }

    private bool parse() nothrow @trusted
    {
        arena.reset();
        v = RVal.init;
        size_t pos;
        return parseValue(raw.data, pos, arena, v) == ParseStatus.ok;
    }

    /// The array, when it is one.
    RVal[] list() nothrow @nogc @trusted
    {
        return v.type == RType.Array ? v.arr : null;
    }

    /// The string; null: there is none.
    const(char)[] text() nothrow @nogc @trusted
    {
        return v.type == RType.BulkString ? v.str : null;
    }

    long number() const nothrow @nogc @trusted
    {
        long n;
        bool any;
        auto s = raw.data;
        size_t i;
        if (s.length && s[0] == '$') // a string of digits
            while (i < s.length && s[i] != '\n')
                i++;
        foreach (c; s[i < s.length ? i + 1 : $ .. $])
        {
            if (c < '0' || c > '9')
                break;
            n = n * 10 + (c - '0');
            any = true;
        }
        return any ? n : 0;
    }
}

private const(char)[] joined(return ref ByteBuffer b, scope const(char)[][] parts...) nothrow @trusted
{
    b.clear();
    foreach (p; parts)
        b.append(p);
    return cast(const(char)[]) b.data;
}

private const(char)[] digits(return ref char[20] b, ulong v) nothrow @nogc @safe
{
    size_t at = b.length;
    do
        b[--at] = cast(char)('0' + v % 10);
    while (v /= 10);
    return b[at .. $];
}

/// Questions that only read, each about one key: asked together, answered in their order.
/// (One by one, each is a trip to the main thread and to the key's shard.)
package struct Reads
{
    ByteBuffer asked;
    ByteBuffer raw;
    Arena arena;
    Answer a; /// the one `next` came to
    uint db, waiting;
    size_t at;

    @disable this(this);

    this(uint db) nothrow
    {
        this.db = db;
    }

    void ask(scope const(char)[][] args...) nothrow @trusted
    {
        repArrayHeader(asked, args.length);
        foreach (a; args)
            repBulk(asked, a);
        if (++waiting == 256) // (the main thread has others to answer)
            send();
    }

    private void send() nothrow
    {
        ByteBuffer got;
        if (waiting && runReads(asked.data, cast(ushort) db, got))
            raw.append(got.data);
        asked.clear();
        waiting = 0;
    }

    /// The next answer, in `a`; nothing in it: there is none.
    ref Answer next() return nothrow @trusted
    {
        send();
        immutable from = at;
        arena.reset();
        a.raw.clear();
        RVal v;
        if (at < raw.length && parseValue(raw.data, at, arena, v) == ParseStatus.ok)
            a.raw.append(raw.data[from .. at]);
        a.parse;
        return a;
    }

    /// The next one, to `QSTATS`: how many are in a list, and how many ever came and went (while
    /// there was one), added to n.
    void nextList(ref long[3] n) nothrow
    {
        auto l = next().list;
        if (l.length == 6)
            foreach (i, to; [5, 1, 3]) // depth, enqueued, dequeued
                n[i] += l[to].integer;
    }
}

/// POST /api/skin: the name of the skin, or it, "peek" and what to look into, with a NUL between them.
package void skinAnswer(scope const(char)[] what, ref ByteBuffer o) @trusted
{
    const(char)[][5] f;
    size_t n, st;
    foreach (i; 0 .. what.length + 1)
        if (i == what.length || what[i] == '\0' && n < f.length - 1)
        {
            f[n++] = what[st .. i];
            st = i + 1;
            if (n == f.length)
                break;
        }
    if (f[1] == "peek")
    {
        o.append(`{"messages":[`);
        switch (f[0])
        {
        case "amqp":
            peekAmqp(f[2], f[3], o);
            break;
        case "kafka":
            peekKafka(f[2], f[3], o);
            break;
        case "sqs":
            peekSqs(f[2], o);
            break;
        default:
        }
        o.append("]}");
        return;
    }
    o.append("{");
    switch (f[0])
    {
    case "amqp":
        jsonField(o, "port", gConfig.amqpPort);
        tellThreads(o);
        amqpCounts(o);
        break;
    case "mqtt":
        jsonField(o, "port", gConfig.mqttPort);
        tellThreads(o);
        break;
    case "kafka":
        jsonField(o, "port", gConfig.kafkaPort);
        tellKafka(o);
        break;
    case "sqs":
        jsonField(o, "port", gConfig.sqsPort);
        tellThreads(o);
        tellSqs(o);
        break;
    default:
    }
    o.append("}");
}

/// What each thread knows alone: `"known":{…},"threads":[…]`.
package void tellThreads(ref ByteBuffer o)
{
    awaitTold();
    synchronized (gToldLock)
    {
        jsonName(o, "known");
        o.append(gTold[0].known.empty ? cast(const(ubyte)[]) "{}" : gTold[0].known.data);
        jsonName(o, "threads");
        o.append("[");
        foreach (ref t; gTold[0 .. atomicLoad(gThreads)])
            if (!t.live.empty)
            {
                jsonNext(o);
                o.append(t.live.data);
            }
        o.append("]");
    }
}

// ---------------------------------------------------------------------------- AMQP

private void amqpKey(ref ByteBuffer k, scope const(char)[] queue, uint level) nothrow
{
    import dreads.amqp : queueKeyPrio;

    queueKeyPrio(queue, level, k);
}

/// How many wait in each queue, in the order of `known`.
private void amqpCounts(ref ByteBuffer o)
{
    ByteBuffer names, k;
    synchronized (gToldLock)
        names.append(gTold[0].names.data);
    jsonName(o, "ready");
    o.append("[");
    auto reads = Reads(gConfig.amqpDb);
    foreach (answers; [false, true])
        for (auto d = cast(const(char)[]) names.data; d.length >= 5;) // its priorities, the length of its name, the name
        {
            immutable uint levels = d[0];
            immutable size_t len = d[1] << 24 | d[2] << 16 | d[3] << 8 | d[4];
            auto q = d[5 .. 5 + len];
            d = d[5 + len .. $];
            long[3] n;
            foreach (l; 0 .. levels + 1)
                if (answers)
                    reads.nextList(n);
                else
                {
                    amqpKey(k, q, l);
                    reads.ask("QSTATS", cast(const(char)[]) k.data);
                }
            if (!answers)
                continue;
            jsonNext(o);
            jsonNumber(o, n[0]);
        }
    o.append("]");
}

private void peekAmqp(scope const(char)[] queue, scope const(char)[] levels, ref ByteBuffer o)
{
    import dreads.amqp : recordExchange, splitRecord;

    ByteBuffer k;
    Answer a;
    size_t n, held;
    uint most;
    foreach (c; levels)
        if (c >= '0' && c <= '9' && most < 256)
            most = most * 10 + (c - '0');
    if (most > 255)
        most = 255;
    char[20] at = void;
    for (int l = most; l >= 0; l--) // the next to be delivered first
    {
        amqpKey(k, queue, l);
        for (uint i; n < MOST_MESSAGES && held < MOST_BYTES; i++, n++)
        {
            if (!a.of(gConfig.amqpDb, "LINDEX", cast(const(char)[]) k.data, digits(at, i)) || a.text is null)
                break;
            held += a.text.length;
            long ms;
            int deaths;
            const(char)[] rkey;
            const(ubyte)[] props, body_;
            splitRecord(cast(const(ubyte)[]) a.text, ms, deaths, rkey, props, body_);
            jsonNext(o);
            o.append("{");
            jsonField(o, "at", ms);
            jsonField(o, "exchange", recordExchange(cast(const(ubyte)[]) a.text));
            jsonField(o, "key", rkey);
            jsonFlag(o, "again", (deaths & 0x80) != 0);
            if (most)
                jsonField(o, "priority", l);
            jsonBody(o, cast(const(char)[]) body_);
            o.append("}");
        }
    }
}

// ---------------------------------------------------------------------------- Kafka

private void tellKafka(ref ByteBuffer o)
{
    Answer all, a;
    ByteBuffer k;
    char[20] no = void;
    immutable db = gConfig.kafkaDb;
    jsonName(o, "topics");
    o.append("[");
    size_t topics, parts;
    if (all.of(db, "HGETALL", "kafka.topics"))
        for (size_t i; i + 1 < all.list.length; i += 2)
        {
            if (++topics > MOST || parts > 4 * MOST)
                continue;
            auto t = all.list[i].str;
            jsonNext(o);
            o.append("{");
            jsonField(o, "name", t);
            jsonName(o, "parts");
            o.append("[");
            uint count;
            foreach (c; all.list[i + 1].str)
                if (c >= '0' && c <= '9' && count < 100_000)
                    count = count * 10 + (c - '0');
            if (count > MOST)
                count = MOST;
            auto reads = Reads(db);
            foreach (p; 0 .. count)
            {
                reads.ask("QSTATS", joined(k, "kafka.t.", t, ".", digits(no, p)));
                reads.ask("GET", joined(k, "kafka.tb.{kafka.t.", t, ".", digits(no, p), "}"));
            }
            foreach (p; 0 .. count)
            {
                parts++;
                long[3] n;
                reads.nextList(n);
                immutable start = reads.next().number;
                jsonNext(o);
                o.append("{");
                jsonField(o, "start", start);
                jsonField(o, "end", start + n[0]);
                jsonField(o, "in", n[1]);
                o.append("}");
            }
            o.append("]}");
        }
    o.append("]");
    jsonField(o, "topicCount", topics);
    jsonName(o, "groups");
    o.append("[");
    size_t groups;
    if (all.of(db, "HGETALL", "kafka.groups"))
        for (size_t i; i + 1 < all.list.length; i += 2)
        {
            if (++groups > MOST)
                continue;
            jsonNext(o);
            o.append("{");
            jsonField(o, "name", all.list[i].str);
            jsonName(o, "offsets"); // topic/partition: the next one it wants
            o.append("{");
            if (a.of(db, "HGETALL", joined(k, "kafka.cg.", all.list[i].str)))
                for (size_t j; j + 1 < a.list.length && j < 2 * MOST; j += 2)
                {
                    long at;
                    foreach (c; a.list[j + 1].str)
                    {
                        if (c < '0' || c > '9')
                            break;
                        at = at * 10 + (c - '0');
                    }
                    if (j)
                        o.append(",");
                    jsonText(o, a.list[j].str);
                    o.append(":");
                    jsonNumber(o, at);
                }
            o.append("}}");
        }
    o.append("]");
    jsonField(o, "groupCount", groups);
}

private void peekKafka(scope const(char)[] topic, scope const(char)[] part, ref ByteBuffer o)
{
    import dreads.kafka : kafkaRecordJson;

    ByteBuffer k;
    Answer a;
    char[20] no = void;
    a.of(gConfig.kafkaDb, "GET", joined(k, "kafka.tb.{kafka.t.", topic, ".", part, "}"));
    immutable start = a.number;
    a.of(gConfig.kafkaDb, "LLEN", joined(k, "kafka.t.", topic, ".", part));
    immutable len = a.number;
    size_t held;
    foreach (i; 0 .. len > MOST_MESSAGES ? MOST_MESSAGES : len) // the newest first
    {
        if (held >= MOST_BYTES || !a.of(gConfig.kafkaDb, "LINDEX", cast(const(char)[]) k.data, digits(no, len - 1 - i))
                || a.text is null)
            break;
        held += a.text.length;
        jsonNext(o);
        o.append("{");
        jsonField(o, "offset", start + len - 1 - i);
        kafkaRecordJson(cast(const(ubyte)[]) a.text, o);
        o.append("}");
    }
}

// ---------------------------------------------------------------------------- SQS

private void tellSqs(ref ByteBuffer o)
{
    Answer all;
    ByteBuffer k;
    immutable db = gConfig.sqsDb;
    jsonName(o, "queues");
    o.append("[");
    size_t n;
    auto reads = Reads(db);
    if (all.of(db, "SMEMBERS", "sqs.queues"))
    {
        foreach (ref q; all.list[0 .. all.list.length < MOST ? $ : MOST])
        {
            reads.ask("QSTATS", joined(k, "sqs.q.", q.str));
            reads.ask("HLEN", joined(k, "sqs.if.", q.str));
            reads.ask("HLEN", joined(k, "sqs.dl.", q.str));
            reads.ask("HGETALL", joined(k, "sqs.at.", q.str));
        }
        foreach (ref q; all.list)
        {
            if (++n > MOST)
                continue;
            jsonNext(o);
            o.append("{");
            jsonField(o, "name", q.str);
            long[3] c;
            reads.nextList(c);
            jsonField(o, "ready", c[0]);
            jsonField(o, "flying", reads.next().number);
            jsonField(o, "delayed", reads.next().number);
            jsonName(o, "attributes");
            o.append("{");
            auto attrs = reads.next().list;
            for (size_t j; j + 1 < attrs.length; j += 2)
            {
                if (j)
                    o.append(",");
                jsonText(o, attrs[j].str);
                o.append(":");
                jsonText(o, attrs[j + 1].str);
            }
            o.append("}}");
        }
    }
    o.append("]");
    jsonField(o, "queueCount", n);
}

private void peekSqs(scope const(char)[] queue, ref ByteBuffer o)
{
    import dreads.sqs : sqsRecordJson;

    ByteBuffer k;
    Answer a;
    char[20] no = void;
    size_t held;
    joined(k, "sqs.q.", queue);
    foreach (i; 0 .. MOST_MESSAGES)
    {
        if (held >= MOST_BYTES || !a.of(gConfig.sqsDb, "LINDEX", cast(const(char)[]) k.data, digits(no, i)) || a.text is null)
            break;
        held += a.text.length;
        jsonNext(o);
        o.append("{");
        sqsRecordJson(a.text, o);
        o.append("}");
    }
}
