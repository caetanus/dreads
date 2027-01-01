/// A Kafka client for the checks: the requests of the 0.10 clients (magic 1), and the pieces to
/// build any other. What comes is taken apart to its last byte: correlation id, lengths, CRCs.
module kafka;

import lib, wire;
import std.digest.crc : crc32Of;
import std.exception : enforce;

enum : short
{
    PRODUCE = 0,
    FETCH = 1,
    LIST_OFFSETS = 2,
    METADATA = 3,
    API_VERSIONS = 18
}

/// A string with its length before it.
string str(string s) { return be(s.length, 2) ~ s; }

/// The header of a request (`flexible`: with tagged fields).
string header(int api, int ver, int corr, string client = "check", bool flexible = false)
{
    return be(api, 2) ~ be(ver, 2) ~ be(corr, 4) ~ str(client) ~ (flexible ? "\0" : "");
}

/// A request or a response with its length before it.
string frame(string s) { return be(s.length, 4) ~ s; }

/// 7 bits a byte.
string uvar(ulong x)
{
    string r;
    for (; x > 127; x >>= 7)
        r ~= cast(char)(x & 127 | 128);
    return r ~ cast(char) x;
}

/// ditto, of a signed number.
string svar(long x) { return uvar(x << 1 ^ x >> 63); }

/// What came. Reading past its end is an error.
struct Reader
{
    string b;

    string take(size_t n)
    {
        enforce(n <= b.length, format("a response is short: %d bytes wanted, %d left", n, b.length));
        auto r = b[0 .. n];
        b = b[n .. $];
        return r;
    }

    byte i8() { return cast(byte) num(take(1)); }
    short i16() { return cast(short) num(take(2)); }
    int i32() { return cast(int) num(take(4)); }
    long i64() { return cast(long) num(take(8)); }

    string text()
    {
        immutable n = i16;
        return n < 0 ? null : take(n);
    }

    /// Nothing is left.
    void end() { enforce(b.length == 0, format("%d bytes too many in a response", b.length)); }
}

struct Broker
{
    int id;
    string host;
    int port;
}

struct Partition
{
    int id, leader;
    short error;
}

/// The answer about one topic.
struct Topic
{
    Broker[] brokers;
    int controller;
    string name;
    short error;
    Partition[] partitions;
}

struct Rec
{
    long offset;
    string value;
}

/// The answer to a fetch, for one partition.
struct Fetched
{
    short error;
    long high; /// the end of the partition
    Rec[] recs;
}

/// One connection.
final class Kafka
{
    private Wire w;
    private int corr;

    this(ushort port, string host = "127.0.0.1") { w = new Wire(port, host); }

    /// Connect to the leader of a partition, as the server at `port` names it.
    static Kafka leader(ushort port, string topic, int part = 0)
    {
        auto first = new Kafka(port);
        scope (exit) first.close();
        Topic t;
        // (a server that creates the topic at the first question may have no leader yet)
        enforce(eventually({ t = first.metadata(topic); return t.error == 0 && t.partitions.any!(p => p.id == part && p.error == 0); }),
                format("no leader for %s/%d", topic, part));
        auto id = t.partitions.find!(p => p.id == part)[0].leader;
        auto b = t.brokers.find!(b => b.id == id);
        enforce(b.length, format("the leader %d is not in the list of brokers", id));
        return new Kafka(cast(ushort) b[0].port, b[0].host);
    }

    void close() { w.close(); }

    /// SASL PLAIN; was it taken?
    bool login(string user, string pass)
    {
        call(17, 1, str("PLAIN"));
        const token = "\0" ~ user ~ "\0" ~ pass;
        return call(36, 0, be(token.length, 4) ~ token).i16 == 0;
    }

    /// Create a topic of one partition; the error.
    int create(string topic)
    {
        auto r = call(19, 0, be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(1, 2) ~ be(0, 4) ~ be(0, 4) ~ be(5000, 4));
        enforce(r.i32 == 1 && r.text == topic, "a response to another request");
        return r.i16;
    }

    /// ditto, delete
    int remove(string topic)
    {
        auto r = call(20, 0, be(1, 4) ~ str(topic) ~ be(5000, 4));
        enforce(r.i32 == 1 && r.text == topic, "a response to another request");
        return r.i16;
    }

    /// Ask and wait; what follows the correlation id.
    Reader call(int api, int ver, string body_)
    {
        w.write(frame(header(api, ver, ++corr) ~ body_));
        immutable n = num(w.take(4));
        enforce(n >= 4 && n <= 64 << 20, format("a response of %d bytes", n));
        auto r = Reader(w.take(cast(size_t) n));
        immutable got = r.i32;
        enforce(got == corr, format("correlation id %d, want %d", got, corr));
        return r;
    }

    Topic metadata(string topic)
    {
        auto r = call(METADATA, 1, be(1, 4) ~ str(topic));
        Topic t;
        foreach (_; 0 .. r.i32)
        {
            Broker b = {r.i32, r.text, r.i32};
            r.text; // rack
            t.brokers ~= b;
        }
        t.controller = r.i32;
        immutable n = r.i32;
        enforce(n == 1, format("metadata of %d topics, want 1", n));
        t.error = r.i16;
        t.name = r.text;
        r.i8; // internal
        foreach (_; 0 .. r.i32)
        {
            Partition p;
            p.error = r.i16;
            p.id = r.i32;
            p.leader = r.i32;
            foreach (list; 0 .. 2) // replicas, those in sync
                foreach (i; 0 .. r.i32)
                    r.i32;
            t.partitions ~= p;
        }
        r.end;
        return t;
    }

    /// Write records of one partition in one request (acks = 1); the offset of the first.
    long produce(string topic, int part, string[] values...)
    {
        string set;
        foreach (i, v; values)
        {
            immutable m = "\x01\0" ~ be(1_700_000_000_000, 8) ~ be(-1, 4) ~ be(v.length, 4) ~ v;
            set ~= be(i, 8) ~ be(m.length + 4, 4) ~ crc(m) ~ m;
        }
        auto r = call(PRODUCE, 2, be(1, 2) ~ be(10_000, 4) ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(part, 4) ~ be(set.length, 4) ~ set);
        enforce(r.i32 == 1 && r.text == topic && r.i32 == 1 && r.i32 == part, "a response to another produce");
        immutable error = r.i16;
        immutable at = r.i64;
        r.i64; // time
        r.i32; // throttle
        r.end;
        enforce(error == 0, format("produce to %s/%d: error %d", topic, part, error));
        return at;
    }

    /// One request for some partitions, each from an offset; what came, by partition.
    Fetched[int] fetch(string topic, long[int] from, int wait = 100, int most = 1 << 20)
    {
        string parts;
        foreach (p, at; from)
            parts ~= be(p, 4) ~ be(at, 8) ~ be(most, 4);
        auto r = call(FETCH, 3, be(-1, 4) ~ be(wait, 4) ~ be(1, 4) ~ be(50 << 20, 4) ~ be(1, 4) ~ str(topic) ~ be(from.length, 4) ~ parts);
        r.i32; // throttle
        enforce(r.i32 == 1 && r.text == topic, "a response to another fetch");
        Fetched[int] all;
        foreach (_; 0 .. r.i32)
        {
            immutable p = r.i32;
            enforce(p in from && p !in all, format("partition %d was not asked for, or comes twice", p));
            Fetched f;
            f.error = r.i16;
            f.high = r.i64;
            f.recs = messages(r.take(r.i32), from[p]);
            all[p] = f;
        }
        r.end;
        enforce(all.length == from.length, "a partition is missing in the response to a fetch");
        return all;
    }

    /// All of a partition from an offset to its end.
    Rec[] drain(string topic, int part, long from = 0)
    {
        Rec[] all;
        foreach (_; 0 .. 1000)
        {
            auto f = fetch(topic, [part: from])[part];
            enforce(f.error == 0, format("fetch of %s/%d at %d: error %d", topic, part, from, f.error));
            all ~= f.recs;
            if (f.recs.length)
                from = f.recs[$ - 1].offset + 1;
            if (from >= f.high)
                return all;
            enforce(f.recs.length, format("nothing at %d, but the partition ends at %d", from, f.high));
        }
        throw new Exception(format("%s/%d has no end", topic, part));
    }

    /// The offset for a time: -2 the first, -1 the end.
    long offset(string topic, int part, long time)
    {
        auto r = call(LIST_OFFSETS, 1, be(-1, 4) ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(part, 4) ~ be(time, 8));
        enforce(r.i32 == 1 && r.text == topic && r.i32 == 1 && r.i32 == part, "a response to another question for offsets");
        immutable error = r.i16;
        r.i64; // time
        immutable at = r.i64;
        r.end;
        enforce(error == 0, format("offsets of %s/%d: error %d", topic, part, error));
        return at;
    }

    long first(string topic, int part = 0) { return offset(topic, part, -2); }
    long end(string topic, int part = 0) { return offset(topic, part, -1); }

    private static Rec[] messages(string s, long from)
    {
        Rec[] all;
        while (s.length >= 12)
        {
            immutable size = cast(size_t) num(s[8 .. 12]);
            if (s.length < 12 + size)
                break; // (the last one may be cut off by the limit)
            auto m = Reader(s[12 .. 12 + size]);
            immutable offset = cast(long) num(s[0 .. 8]);
            s = s[12 + size .. $];
            enforce(m.take(4) == crc(m.b), format("wrong CRC at offset %d", offset));
            immutable magic = m.i8;
            enforce(magic <= 1 && m.i8 == 0, format("magic %d or attributes at offset %d", magic, offset));
            if (magic == 1)
                m.i64; // time
            immutable key = m.i32;
            if (key > 0)
                m.take(key);
            auto value = m.take(m.i32);
            m.end;
            if (offset >= from) // (a compressed set may begin before)
                all ~= Rec(offset, value);
        }
        return all;
    }
}

private string crc(string s)
{
    auto h = crc32Of(s);
    string r;
    foreach_reverse (b; h)
        r ~= cast(char) b;
    return r;
}

/// The probe of the fuzzers: the question every server answers, and whether its answer comes on
/// this connection. Answers to what was sent before go into `seen` (their correlation ids).
/// Throws Gone or Late when it does not come.
void probe(Wire w, ref int[] seen, Duration limit = 5.seconds)
{
    enum MAGIC = 0xABCD;
    w.write(frame(header(API_VERSIONS, 0, MAGIC)));
    for (;;)
    {
        immutable n = num(w.take(4, limit));
        enforce(n >= 4 && n < 10_000_000, format("a response of %d bytes", n));
        auto r = Reader(w.take(cast(size_t) n, limit));
        immutable c = r.i32;
        if (c != MAGIC)
        {
            seen ~= c;
            continue;
        }
        enforce(r.i16 == 0, "ApiVersions: an error");
        r.take(6 * r.i32);
        r.end;
        return;
    }
}

/// The server answers on a new connection.
bool alive(ushort port, string host = "127.0.0.1")
{
    try
    {
        auto w = new Wire(port, host);
        scope (exit) w.close();
        int[] seen;
        probe(w, seen);
        return seen.length == 0;
    }
    catch (Exception)
        return false;
}
