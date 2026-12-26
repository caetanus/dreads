/// The compact encoding of the newer Kafka requests (lengths of 7 bits a byte, tagged fields) takes any
/// bytes: each request good, cut at every place, with each byte 00 and FF, with a huge length at every
/// place. The good one gets a whole answer, and the server lives on through all the others.
module checks.kafka_flex_fuzz;

import lib, kafka, skin, wire;

int run(Env e) { return conform(e, "kafka_flex_fuzz", "kafka", (p, s, r) => all(p, r)); }

private enum TAG = "\0"; // no tagged fields
private enum NULL = "\0";
private string text(string s) { return uvar(s.length + 1) ~ s; }
private string list(int n) { return uvar(n + 1); }

private struct Req
{
    string name;
    int api, ver;
    string body_;
}

private Req[] requests()
{
    return [
        Req("Metadata", METADATA, 9, list(1) ~ text("ft") ~ TAG ~ "\0\0\0" ~ TAG),
        Req("FindCoordinator", 10, 3, text("g") ~ "\0" ~ TAG),
        Req("JoinGroup", 11, 7, text("g") ~ be(30_000, 4) ~ be(60_000, 4) ~ text("") ~ NULL ~ text("consumer") ~ list(1)
                ~ text("range") ~ uvar(4) ~ "\0\0\0" ~ TAG ~ TAG),
        Req("SyncGroup", 14, 5, text("g") ~ be(1, 4) ~ text("m") ~ NULL ~ text("consumer") ~ text("range") ~ list(1)
                ~ text("m") ~ uvar(3) ~ "\0\0" ~ TAG ~ TAG),
        Req("Heartbeat", 12, 4, text("g") ~ be(1, 4) ~ text("m") ~ NULL ~ TAG),
        Req("LeaveGroup", 13, 4, text("g") ~ list(1) ~ text("m") ~ NULL ~ TAG ~ TAG),
        Req("OffsetFetch", 9, 7, text("g") ~ list(1) ~ text("ft") ~ list(1) ~ be(0, 4) ~ TAG ~ "\x01" ~ TAG),
        Req("InitProducerId", 22, 3, NULL ~ be(60_000, 4) ~ be(-1, 8) ~ be(-1, 2) ~ TAG),
        Req("TxnOffsetCommit", 28, 3, text("tx") ~ text("g") ~ be(1, 8) ~ be(0, 2) ~ be(1, 4) ~ text("m") ~ NULL ~ list(1) ~ text("ft")
                ~ list(1) ~ be(0, 4) ~ be(5, 8) ~ be(-1, 4) ~ NULL ~ TAG ~ TAG ~ TAG),
    ];
}

private string[] broken(string head, string b)
{
    string[] r;
    foreach (i; 0 .. b.length)
        r ~= [b[0 .. i], b[0 .. i] ~ "\xFF" ~ b[i + 1 .. $], b[0 .. i] ~ "\0" ~ b[i + 1 .. $]];
    for (size_t i = 0; i < b.length; i += 2)
        r ~= b[0 .. i] ~ "\xFF\xFF\xFF\xFF\x7F" ~ b[i .. $];
    r ~= '\x80'.repeat(8).array.idup ~ b;
    return r.map!(x => head ~ x).array;
}

private void all(ushort port, Report rep)
{
    foreach (q; requests)
    {
        immutable head = header(q.api, q.ver, 1, "fz", true);
        auto w = new Wire(port);
        try
        {
            w.write(frame(head ~ q.body_));
            auto r = Reader(w.take(min(num(w.take(4)), 1 << 20)));
            rep.want(q.name ~ ", correlation id", r.i32, 1);
            rep.want(q.name ~ ", tagged fields of the header", r.i8, 0);
            if (r.b.length < 4 || r.b[$ - 1] != 0) // (throttle time or error; it ends in tagged fields)
                rep.fail(format("%s: answered %(%02x %)", q.name, cast(const(ubyte)[]) r.b));
            if (q.api == METADATA && !r.b.canFind(text("ft")))
                rep.fail("Metadata: the topic is not in the answer");
        }
        catch (Exception x)
            rep.fail(q.name ~ ": " ~ x.msg);
        w.close();
        if (!rep.ok)
            return;

        // The others side by side. Each is over when a good request behind it is answered or the
        // server has closed; a group that waits for its members is not waited for.
        auto bad = broken(head, q.body_);
        size_t at, answered;
        void delegate()[] jobs;
        foreach (_; 0 .. 16)
            jobs ~= {
                while (at < bad.length)
                {
                    immutable b = bad[at++];
                    try
                    {
                        auto c = new Wire(port);
                        scope (exit) c.close();
                        int[] seen;
                        c.write(frame(b));
                        probe(c, seen, 500.msecs);
                        answered++;
                    }
                    catch (Exception)
                    {
                    }
                }
            };
        together(rep, jobs);
        note(format("%s: %d broken requests, the good one behind them answered %d times", q.name, bad.length, answered));
        if (!answered)
            rep.fail(q.name ~ ": no answer to any request behind a broken one");
        if (!alive(port))
        {
            rep.fail("nobody answers after the broken " ~ q.name);
            return;
        }
    }
}
