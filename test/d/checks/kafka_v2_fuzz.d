/// Broken record batches (magic 2) in a Produce request, with the bounds checks of the build off: each is
/// refused and leaves nothing in the partition, a good one is stored whole, and the server lives on.
module checks.kafka_v2_fuzz;

import lib, kafka, skin, wire;

int run(Env e) { return conform(e, "kafka_v2_fuzz", "kafka", (p, s, r) => all(p, r)); }

/// CRC-32C, reflected.
private uint crc32c(string s)
{
    uint c = uint.max;
    foreach (b; cast(const(ubyte)[]) s)
    {
        c ^= b;
        foreach (_; 0 .. 8)
            c = c & 1 ? c >> 1 ^ 0x82F63B78 : c >> 1;
    }
    return ~c;
}

private string record(int offset, string key, string value, string headers = "\0")
{
    immutable b = "\0" ~ svar(offset) ~ svar(offset) ~ svar(key.length) ~ key ~ svar(value.length) ~ value ~ headers;
    return svar(b.length) ~ b;
}

private struct Batch
{
    string records;
    int count = 1, attributes, magic = 2;
    bool wrongCrc;
    long length = -1; /// what it says, if not the truth

    string bytes() const
    {
        immutable b = be(attributes, 2) ~ be(max(count - 1L, 0L), 4) ~ be(0, 8) ~ be(0, 8) ~ be(-1, 8) ~ be(-1, 2) ~ be(-1, 4) ~ be(count, 4) ~ records;
        immutable tail = be(0, 4) ~ cast(char) magic ~ be(wrongCrc ? ~crc32c(b) : crc32c(b), 4) ~ b;
        return be(0, 8) ~ be(length < 0 ? tail.length : length, 4) ~ tail;
    }
}

private struct Case
{
    string name, set;
    int stored = -1; /// how many records are in the partition then; -1 = none, and it is refused
}

private Case[] cases()
{
    enum MANY = 0x7FFFFFFF;
    immutable good = record(0, "k", "v");
    static string with_(void delegate(ref Batch) change)
    {
        auto b = Batch(record(0, "k", "v"));
        change(b);
        return b.bytes;
    }

    return [
        Case("one record", Batch(good).bytes, 1),
        Case("three records", Batch(record(0, "a", "1") ~ record(1, "b", "2") ~ record(2, "c", "3"), 3).bytes, 3),
        Case("wrong CRC", with_((ref b) { b.wrongCrc = true; })),
        Case("compressed, it says", with_((ref b) { b.attributes = 2; })),
        Case("count 2^31-1", with_((ref b) { b.count = MANY; })),
        Case("count -1", with_((ref b) { b.count = -1; })),
        Case("record of 2^31-1 bytes", Batch(svar(MANY) ~ "\0").bytes),
        Case("key of 2^31-1 bytes", Batch(svar(20) ~ "\0" ~ svar(0) ~ svar(0) ~ svar(MANY) ~ "xx" ~ svar(-1) ~ "\0").bytes),
        Case("2^31-1 headers", Batch(record(0, "k", "v", svar(MANY))).bytes),
        Case("cut short", Batch(good).bytes[0 .. 30]),
        Case("batch of 2^31-1 bytes, it says", with_((ref b) { b.length = MANY; }), 1), // (that length is not used: the request has its own)
        Case("too short", be(0, 8) ~ be(5, 4) ~ "\0\0\0"),
        Case("magic 99", with_((ref b) { b.magic = 99; })),
        Case("no records", ""), // (87, as Kafka 3.7)
    ];
}

private void all(ushort port, Report rep)
{
    foreach (i, c; cases)
    {
        immutable topic = format("v2fuzz_%d", i);
        try
        {
            auto k = new Kafka(port);
            scope (exit) k.close();
            cast(void) k.call(3, 1, be(1, 4) ~ str(topic)); // (asked for, it is made)
            auto r = k.call(PRODUCE, 3, be(-1, 2) ~ be(1, 2) ~ be(1000, 4) ~ be(1, 4) ~ str(topic) ~ be(1, 4) ~ be(0, 4) ~ be(c.set.length, 4) ~ c.set);
            if (r.i32 != 1 || r.text != topic || r.i32 != 1 || r.i32 != 0)
                throw new Exception("a response to another produce");
            immutable error = r.i16;
            r.take(8 + 8 + 4); // base offset, time, throttle
            r.end;
            immutable n = k.end(topic);
            if ((error == 0) != (c.stored >= 0) || n != max(c.stored, 0))
                rep.fail(format("%s: error %d, %d records stored, want %d", c.name, error, n, max(c.stored, 0)));
        }
        catch (Exception x)
        {
            rep.fail(c.name ~ ": " ~ x.msg);
            return; // (what comes after it says nothing)
        }
        if (!alive(port))
        {
            rep.fail("nobody answers after: " ~ c.name);
            return;
        }
    }
}
