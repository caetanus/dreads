/// A small Kafka client for the checks: one connection, a request at a time. Metadata 1, Produce 3
/// and Fetch 4, with record batches of version 2 (no compression, no groups).
module kafkav2;

import lib;
import mqtt : be, str;
import eventcore.driver : IOMode;
import std.digest.crc : CRC;
import std.exception : enforce;
import vibe.core.net : connectTCP, TCPConnection, WaitForDataStatus;

/// What a Fetch brings.
struct Batch
{
    string[] values;
    long end; /// the offset after the last one of the partition
}

/// A signed number of variable length.
private string var(long n)
{
    ulong x = n << 1 ^ n >> 63;
    string r;
    for (; x > 127; x >>= 7)
        r ~= cast(char)(x & 127 | 128);
    return r ~ cast(char) x;
}

private uint crc32c(string s)
{
    CRC!(32, 0x82F63B78) d;
    d.put(cast(const(ubyte)[]) s);
    immutable b = d.finish;
    return b[0] | b[1] << 8 | b[2] << 16 | b[3] << 24;
}

/// Reads an answer.
private struct In
{
    string p;

    string take(size_t n)
    {
        enforce(p.length >= n, "a Kafka answer is cut short");
        auto r = p[0 .. n];
        p = p[n .. $];
        return r;
    }

    long num(int bytes)
    {
        long x;
        foreach (i, char c; take(bytes))
            x = i ? x << 8 | c : cast(byte) c;
        return x;
    }

    /// (null as "")
    string text()
    {
        immutable n = num(2);
        return n > 0 ? take(cast(size_t) n) : "";
    }

    long var()
    {
        ulong x;
        for (int shift = 0;; shift += 7)
        {
            immutable b = take(1)[0];
            x |= ulong(b & 127) << shift;
            if (b < 128)
                return cast(long)(x >> 1) ^ -cast(long)(x & 1);
        }
    }
}

final class Kafka
{
    private TCPConnection sock;
    private Duration timeout;
    private int last;

    this(ushort port, Duration timeout = 4.seconds)
    {
        sock = connectTCP("127.0.0.1", port);
        sock.tcpNoDelay = true;
        this.timeout = timeout;
    }

    void close() { sock.close(); }

    private string bytes(size_t n)
    {
        auto r = new ubyte[n];
        for (size_t at; at < n;)
        {
            immutable w = sock.waitForDataEx(timeout);
            enforce(w != WaitForDataStatus.timeout, "no Kafka answer in time");
            enforce(w == WaitForDataStatus.dataAvailable, "Kafka connection closed");
            at += sock.read(r[at .. $], IOMode.once);
        }
        return cast(string) r;
    }

    private In ask(int api, int ver, string body_)
    {
        immutable m = be(api, 2) ~ be(ver, 2) ~ be(++last, 4) ~ str("dtest") ~ body_;
        sock.write(cast(const(ubyte)[])(be(m.length, 4) ~ m));
        auto r = In(bytes(cast(size_t) In(bytes(4)).num(4)));
        enforce(r.num(4) == last, "a Kafka answer to another request");
        return r;
    }

    /// How many partitions a topic has (it is made if there is none), by the server's metadata.
    long partitions(string topic)
    {
        auto r = ask(3, 1, be(1, 4) ~ str(topic));
        foreach (_; 0 .. r.num(4)) // brokers
        {
            r.num(4);
            r.text();
            r.num(4);
            r.text();
        }
        r.num(4); // controller
        enforce(r.num(4) == 1, "metadata of another number of topics");
        immutable e = r.num(2);
        enforce(e == 0 && r.text() == topic, format("metadata of %s: error %d", topic, e));
        r.num(1);
        return r.num(4);
    }

    /// Write these, acknowledged by all. The offset of the first.
    long produce(string topic, int partition, string[] values)
    {
        string recs;
        foreach (i, v; values)
        {
            immutable x = "\0" ~ var(0) ~ var(i) ~ var(-1) ~ var(v.length) ~ v ~ var(0);
            recs ~= var(x.length) ~ x;
        }
        immutable none = be(ulong.max, 8);
        immutable time = be(1_700_000_000_000, 8);
        immutable part = be(0, 2) ~ be(values.length - 1, 4) ~ time ~ time ~ none ~ none[0 .. 2] ~ none[0 .. 4] ~ be(values.length, 4) ~ recs;
        immutable batch = be(0, 8) ~ be(part.length + 9, 4) ~ none[0 .. 4] ~ "\2" ~ be(crc32c(part), 4) ~ part;
        auto r = ask(0, 3, none[0 .. 2] ~ none[0 .. 2] ~ be(4000, 4) ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(partition, 4) ~ be(batch.length, 4) ~ batch);
        r.num(4);
        r.text();
        r.num(4);
        r.num(4);
        immutable e = r.num(2);
        enforce(e == 0, format("Produce: error %d", e));
        return r.num(8);
    }

    /// A group's place in a partition is this from now on.
    void commit(string group, string topic, int partition, long offset)
    {
        auto r = ask(8, 2, str(group) ~ be(uint.max, 4) ~ str("") ~ be(ulong.max, 8) ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(partition, 4) ~ be(offset, 8) ~ str(""));
        r.num(4);
        r.text();
        r.num(4);
        r.num(4);
        immutable e = r.num(2);
        enforce(e == 0, format("OffsetCommit: error %d", e));
    }

    /// -1: it has none.
    long committed(string group, string topic, int partition)
    {
        auto r = ask(9, 1, str(group) ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(partition, 4));
        r.num(4);
        r.text();
        r.num(4);
        r.num(4);
        immutable at = r.num(8);
        r.text();
        immutable e = r.num(2);
        enforce(e == 0, format("OffsetFetch: error %d", e));
        return at;
    }

    /// What there is from an offset on (some of it).
    Batch fetch(string topic, int partition, long from)
    {
        auto r = ask(1, 4, be(uint.max, 4) ~ be(100, 4) ~ be(1, 4) ~ be(50 << 20, 4) ~ "\0" ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(partition, 4) ~ be(from, 8)
                ~ be(4 << 20, 4));
        r.num(4);
        r.num(4);
        r.text();
        r.num(4);
        r.num(4);
        immutable e = r.num(2);
        enforce(e == 0, format("Fetch: error %d", e));
        Batch b;
        b.end = r.num(8);
        r.num(8);
        foreach (_; 0 .. max(0, r.num(4))) // aborted transactions
            r.take(16);
        auto all = In(r.take(cast(size_t) max(0, r.num(4))));
        while (all.p.length)
        {
            enforce(all.num(8) == from + b.values.length, "Fetch: a batch at another offset");
            auto x = In(all.take(cast(size_t) all.num(4)));
            x.num(4);
            enforce(x.num(1) == 2, "Fetch: not a batch of version 2");
            immutable sum = cast(uint) x.num(4);
            enforce(crc32c(x.p) == sum, "Fetch: wrong checksum");
            x.take(2 + 4 + 8 + 8 + 8 + 2 + 4);
            foreach (_; 0 .. x.num(4))
            {
                auto rec = In(x.take(cast(size_t) x.var()));
                rec.num(1);
                rec.var();
                rec.var();
                rec.take(cast(size_t) max(0, rec.var())); // key
                b.values ~= rec.take(cast(size_t) max(0, rec.var()));
            }
        }
        return b;
    }
}
