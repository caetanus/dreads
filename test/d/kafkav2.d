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

/// Who writes: nobody in particular, an idempotent producer, or (with an `id`) a transactional one.
struct Producer
{
    string id;
    long pid = -1;
    int epoch = -1;
}

/// What who joins a group is told.
struct Joined
{
    long error, generation, members;
    string leader, member;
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

    long stamp = 1_700_000_000_000; /// the time of what is written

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

    /// Make a topic. The error.
    long create(string topic, int partitions)
    {
        auto r = ask(19, 1, be(1, 4) ~ str(topic) ~ be(partitions, 4) ~ be(1, 2) ~ be(0, 4) ~ be(0, 4) ~ be(4000, 4) ~ "\0");
        r.num(4);
        r.text();
        return r.num(2);
    }

    /// Delete a topic. The error.
    long drop(string topic)
    {
        auto r = ask(20, 1, be(1, 4) ~ str(topic) ~ be(4000, 4));
        r.num(4);
        r.num(4);
        r.text();
        return r.num(2);
    }

    /// Write these, acknowledged by all. The offset of the first.
    long produce(string topic, int partition, string[] values)
    {
        long at;
        immutable e = produceAs(Producer(), topic, partition, 0, values, at);
        enforce(e == 0, format("Produce: error %d", e));
        return at;
    }

    /// The same as a producer with an id, whose first message has the number `seq`. The error; `at`: the offset.
    long produceAs(Producer as, string topic, int partition, int seq, string[] values, out long at)
    {
        string recs;
        foreach (i, v; values)
        {
            immutable x = "\0" ~ var(0) ~ var(i) ~ var(-1) ~ var(v.length) ~ v ~ var(0);
            recs ~= var(x.length) ~ x;
        }
        immutable none = be(ulong.max, 8);
        immutable time = be(stamp, 8);
        immutable who = as.pid < 0 ? none ~ none[0 .. 2] ~ none[0 .. 4] : be(as.pid, 8) ~ be(as.epoch, 2) ~ be(seq, 4);
        immutable part = be(as.id.length ? 16 : 0, 2) ~ be(values.length - 1, 4) ~ time ~ time ~ who ~ be(values.length, 4) ~ recs;
        immutable batch = be(0, 8) ~ be(part.length + 9, 4) ~ none[0 .. 4] ~ "\2" ~ be(crc32c(part), 4) ~ part;
        auto r = ask(0, 3, (as.id.length ? str(as.id) : none[0 .. 2]) ~ none[0 .. 2] ~ be(4000, 4) ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(partition, 4) ~ be(batch.length, 4) ~ batch);
        r.num(4);
        r.text();
        r.num(4);
        r.num(4);
        immutable e = r.num(2);
        at = r.num(8);
        return e;
    }

    /// An id to write with: of a transactional id, whose transactions end after `timeout` ms, or ("") only so that
    /// nothing is stored twice.
    long init(string id, out Producer p, int timeout = 60_000)
    {
        auto r = ask(22, 1, (id.length ? str(id) : be(ushort.max, 2)) ~ be(timeout, 4));
        r.num(4);
        immutable e = r.num(2);
        p = Producer(id, r.num(8), cast(int) r.num(2));
        return e;
    }

    /// Who coordinates this group, or this transactional id (FindCoordinator 1). The error.
    long coordinator(string id, bool transactional)
    {
        auto r = ask(10, 1, str(id) ~ (transactional ? "\1" : "\0"));
        r.num(4);
        return r.num(2);
    }

    private static string head(Producer p) { return str(p.id) ~ be(p.pid, 8) ~ be(p.epoch, 2); }

    /// These partitions of `topic` are written to in the transaction.
    long join(Producer p, string topic, int[] partitions)
    {
        auto r = ask(24, 1, head(p) ~ be(1, 4) ~ str(topic) ~ be(partitions.length, 4) ~ partitions.map!(x => be(x, 4)).join);
        r.num(4);
        r.num(4);
        r.text();
        long e;
        foreach (_; 0 .. r.num(4))
        {
            r.num(4);
            if (immutable x = r.num(2))
                e = x;
        }
        return e;
    }

    /// The place of `group` comes with the transaction.
    long commitWith(Producer p, string group, string topic, int partition, long offset)
    {
        auto r = ask(25, 1, head(p) ~ str(group));
        r.num(4);
        if (immutable e = r.num(2))
            return e;
        r = ask(28, 1, str(p.id) ~ str(group) ~ be(p.pid, 8) ~ be(p.epoch, 2) ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(partition, 4) ~ be(offset, 8) ~ str("meta"));
        r.num(4);
        r.num(4);
        r.text();
        r.num(4);
        r.num(4);
        return r.num(2);
    }

    /// The first message of this time or later (-1: none; -3 as time: the latest of all), and its own time.
    long atTime(string topic, int partition, long time, out long when)
    {
        auto r = ask(2, 1, be(uint.max, 4) ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(partition, 4) ~ be(time, 8));
        r.num(4);
        r.text();
        r.num(4);
        r.num(4);
        immutable e = r.num(2);
        enforce(e == 0, format("ListOffsets: error %d", e));
        when = r.num(8);
        return r.num(8);
    }

    /// Where a partition begins (-2) or ends (-1).
    long offset(string topic, int partition, long which)
    {
        long when;
        return atTime(topic, partition, which, when);
    }

    /// What is before an offset goes (-1: all). Where it begins then; -error.
    long throwAway(string topic, int partition, long before)
    {
        auto r = ask(21, 0, be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(partition, 4) ~ be(before, 8) ~ be(4000, 4));
        r.num(4);
        r.num(4);
        r.text();
        r.num(4);
        r.num(4);
        immutable low = r.num(8), e = r.num(2);
        return e ? -e : low;
    }

    /// Set one configuration of a topic (IncrementalAlterConfigs). The error.
    long configure(string topic, string key, string value)
    {
        auto r = ask(44, 0, be(1, 4) ~ "\2" ~ str(topic) ~ be(1, 4) ~ str(key) ~ "\0" ~ str(value) ~ "\0");
        r.num(4);
        r.num(4);
        return r.num(2);
    }

    /// One configuration of a topic, as the server tells it.
    string configuration(string topic, string key)
    {
        auto r = ask(32, 1, be(1, 4) ~ "\2" ~ str(topic) ~ be(1, 4) ~ str(key) ~ "\0");
        r.num(4);
        r.num(4);
        immutable e = r.num(2);
        enforce(e == 0, format("DescribeConfigs: error %d", e));
        r.text();
        r.num(1);
        r.text();
        enforce(r.num(4) == 1, "DescribeConfigs: not one");
        r.text();
        return r.text();
    }

    /// Join a group (version 5). `protocol` with `meta`; `instance`: of a static member.
    Joined join(string group, string member, string instance, string protocol, string meta, string type = "consumer")
    {
        auto r = ask(11, 5, str(group) ~ be(6000, 4) ~ be(60_000, 4) ~ str(member) ~ (instance.length ? str(instance) : be(ushort.max, 2)) ~ str(type)
                ~ be(1, 4) ~ str(protocol) ~ be(meta.length, 4) ~ meta);
        r.num(4);
        Joined j;
        j.error = r.num(2);
        j.generation = r.num(4);
        r.text();
        j.leader = r.text();
        j.member = r.text();
        j.members = r.num(4);
        return j;
    }

    /// The leader gives `mine` to itself (""): only asks. What this member has to do.
    string share(string group, Joined j, string instance, string mine, out long error)
    {
        auto r = ask(14, 3, str(group) ~ be(j.generation, 4) ~ str(j.member) ~ (instance.length ? str(instance) : be(ushort.max, 2))
                ~ (mine.length ? be(1, 4) ~ str(j.member) ~ be(mine.length, 4) ~ mine : be(0, 4)));
        r.num(4);
        error = r.num(2);
        return r.take(cast(size_t) max(0, r.num(4)));
    }

    long heartbeat(string group, Joined j, string instance = "")
    {
        auto r = ask(12, 3, str(group) ~ be(j.generation, 4) ~ str(j.member) ~ (instance.length ? str(instance) : be(ushort.max, 2)));
        r.num(4);
        return r.num(2);
    }

    /// The error of the member.
    long leave(string group, string member, string instance = "")
    {
        auto r = ask(13, 3, str(group) ~ be(1, 4) ~ str(member) ~ (instance.length ? str(instance) : be(ushort.max, 2)));
        r.num(4);
        if (immutable e = r.num(2))
            return e;
        r.num(4);
        r.text();
        r.text();
        return r.num(2);
    }

    long finish(Producer p, bool commit)
    {
        auto r = ask(26, 1, head(p) ~ (commit ? "\1" : "\0"));
        r.num(4);
        return r.num(2);
    }

    /// All that a reader of committed messages sees.
    string[] committed(string topic, int partition)
    {
        string[] got;
        bool[long] gone; // producers whose messages are of an aborted transaction
        for (long from;;)
        {
            auto r = ask(1, 4, be(uint.max, 4) ~ be(0, 4) ~ be(1, 4) ~ be(50 << 20, 4) ~ "\1" ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(partition, 4)
                    ~ be(from, 8) ~ be(4 << 20, 4));
            r.num(4);
            r.num(4);
            r.text();
            r.num(4);
            r.num(4);
            immutable e = r.num(2);
            enforce(e == 0, format("Fetch: error %d", e));
            r.num(8);
            r.num(8);
            long[][long] aborted; // producers by first offset
            foreach (_; 0 .. max(0, r.num(4)))
            {
                immutable pid = r.num(8);
                aborted[r.num(8)] ~= pid;
            }
            auto all = In(r.take(cast(size_t) max(0, r.num(4))));
            if (!all.p.length)
                return got;
            while (all.p.length)
            {
                immutable base = all.num(8);
                auto x = In(all.take(cast(size_t) all.num(4)));
                x.take(4 + 1 + 4);
                immutable attributes = x.num(2);
                immutable last = base + x.num(4);
                x.take(8 + 8);
                immutable pid = x.num(8);
                x.take(2 + 4);
                foreach (first; aborted.keys)
                    if (first <= last)
                    {
                        foreach (a; aborted[first])
                            gone[a] = true;
                        aborted.remove(first);
                    }
                immutable n = x.num(4);
                if (attributes & 32)
                    gone.remove(pid);
                else if (!(attributes & 16) || pid !in gone)
                    foreach (_; 0 .. n)
                    {
                        auto rec = In(x.take(cast(size_t) x.var()));
                        rec.num(1);
                        rec.var();
                        rec.var();
                        rec.take(cast(size_t) max(0, rec.var())); // key
                        got ~= rec.take(cast(size_t) max(0, rec.var()));
                    }
                from = last + 1;
            }
        }
    }

    /// A group's place in a partition is this from now on.
    void commit(string group, string topic, int partition, long offset)
    {
        Joined nobody;
        nobody.generation = -1;
        immutable e = commitAs(group, nobody, topic, partition, offset);
        enforce(e == 0, format("OffsetCommit: error %d", e));
    }

    /// As a member. The error.
    long commitAs(string group, Joined who, string topic, int partition, long offset)
    {
        auto r = ask(8, 2, str(group) ~ be(who.generation, 4) ~ str(who.member) ~ be(ulong.max, 8) ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(partition, 4) ~ be(offset, 8) ~ str(""));
        r.num(4);
        r.text();
        r.num(4);
        r.num(4);
        return r.num(2);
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
    Batch fetch(string topic, int partition, long from, int most = 4 << 20, int patience = 100, int least = 1)
    {
        auto r = ask(1, 4, be(uint.max, 4) ~ be(patience, 4) ~ be(least, 4) ~ be(50 << 20, 4) ~ "\0" ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(partition, 4) ~ be(from, 8)
                ~ be(most, 4));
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
