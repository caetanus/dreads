/// The Kafka port takes any bytes, with the bounds checks of the build off: counts and lengths that are
/// negative, huge or a lie, unknown requests, frames cut short. The server lives on, and a good
/// request behind a bad one on the same connection gets its own answer, unless the server closed it.
module checks.kafka_fuzz;

import lib, kafka, skin, wire;

int run(Env e) { return conform(e, "kafka_fuzz", "kafka", (p, s, r) => all(p, r)); }

private string req(int api, int ver) { return header(api, ver, 1); }

private string[2][] corpus()
{
    enum MANY = 0x7FFFFFFF;
    immutable t = be(1, 4) ~ str("t"); // one topic
    return [
        ["unknown request", req(999, 0) ~ "x"],
        ["request -1", req(-1, 0) ~ "x"],
        ["Produce version -1", req(PRODUCE, -1) ~ be(1, 2) ~ be(0, 8)],
        ["Produce version 32767", req(PRODUCE, 0x7FFF) ~ be(1, 2) ~ be(0, 8)],
        ["topics: 2^31-1", req(LIST_OFFSETS, 1) ~ be(-1, 4) ~ be(MANY, 4)],
        ["topics: -5", req(LIST_OFFSETS, 1) ~ be(-1, 4) ~ be(-5, 4)],
        ["Metadata, topics: 2^31-1", req(METADATA, 1) ~ be(MANY, 4)],
        ["Fetch, partitions: 2^31-1", req(FETCH, 3) ~ be(-1, 4) ~ be(100, 4) ~ be(1, 4) ~ be(1, 4) ~ t ~ be(MANY, 4)],
        // (version 3 has the limit in bytes before the topics)
        ["Fetch, partitions: 2^31-1, whole", req(FETCH, 3) ~ be(-1, 4) ~ be(100, 4) ~ be(1, 4) ~ be(1 << 20, 4) ~ t ~ be(MANY, 4)],
        ["a message longer than its set", req(PRODUCE, 2) ~ be(1, 2) ~ be(0, 4) ~ t ~ be(1, 4) ~ be(0, 4) ~ be(12, 4) ~ be(0, 8) ~ be(MANY, 4)],
        ["client id of length -1", be(API_VERSIONS, 2) ~ be(0, 2) ~ be(1, 4) ~ be(-1, 2) ~ "junk"],
        ["Metadata of no topic", req(METADATA, 1) ~ be(0, 4)], // (a good one)
    ];
}

private void all(ushort port, Report rep)
{
    foreach (c; corpus)
    {
        auto w = new Wire(port);
        scope (exit) w.close();
        try
        {
            int[] seen;
            w.write(frame(c[1]));
            probe(w, seen);
            if (seen.any!(x => x != 1))
                rep.fail(format("%s: answers to %s, want 1", c[0], seen));
        }
        catch (Gone) // (its right; but it must be there for the next one)
        {
        }
        catch (Exception x)
        {
            rep.fail(c[0] ~ ": " ~ x.msg);
            return;
        }
        if (!alive(port))
        {
            rep.fail("nobody answers after: " ~ c[0]);
            return;
        }
    }
    // many, each with a frame behind it that is shorter than it says, and the client gone
    void delegate()[] jobs;
    foreach (j; 0 .. 8)
        jobs ~= {
            foreach (i; 0 .. 50)
                try
                {
                    auto w = new Wire(port);
                    scope (exit) w.close();
                    immutable b = corpus[(i + j) % $][1];
                    w.write(frame(b) ~ be(9999, 4) ~ b[0 .. 4]);
                }
                catch (Gone)
                {
                }
        };
    together(rep, jobs);
    if (!alive(port))
        rep.fail("nobody answers after 400 bad requests");
}
