/// What a Kafka client may count on, on 4 shards: the offsets a producer is told are those a
/// consumer sees, without gaps and in the order of sending; partitions are independent of each other;
/// a partition can be read again from any offset, which changes nothing; and the metadata is whole:
/// every partition has a leader that can be reached and answers for its offsets.
module checks.kafka_golib_conformance;

import lib, kafka, skin;

int run(Env e) { return conform(e, "kafka_golib_conformance", "kafka", (p, s, r) => all(p, r)); }

private string[] numbered(string prefix, int n) { return iota(n).map!(i => format("%s%03d", prefix, i)).array; }
private string[] values(Rec[] rs) { return rs.map!(r => r.value).array; }
private long[] offsets(Rec[] rs) { return rs.map!(r => r.offset).array; }
private long[] upTo(long n, long from = 0) { return iota(from, n).array; }

private void all(ushort port, Report rep)
{
    void on(string topic, void delegate(Kafka k, string topic) job)
    {
        try
        {
            auto k = Kafka.leader(port, topic);
            scope (exit) k.close();
            job(k, topic);
        }
        catch (Exception x)
            rep.fail(topic ~ ": " ~ x.msg);
    }

    // one record a request, as a producer does that waits for each; then many in one
    on("offsets", (k, t) {
        auto v = numbered("a", 60);
        auto told = v[0 .. 30].map!(x => k.produce(t, 0, x)).array;
        told ~= k.produce(t, 0, v[30 .. $]);
        rep.want("offsets the producer is told", told, upTo(31));
        auto got = k.drain(t, 0);
        rep.want("offsets the consumer sees", offsets(got), upTo(60));
        rep.want("records in the order of sending", values(got), v);
    });

    on("partitions", (k, t) {
        // (all asked for before anything is written, as a producer keeps the metadata it has)
        auto owners = iota(4).map!(part => Kafka.leader(port, t, part)).array;
        foreach (part, own; owners)
        {
            foreach (x; numbered(format("p%d-", part), 5))
                own.produce(t, cast(int) part, x);
            own.close();
        }
        foreach (part; 0 .. 4)
            rep.want(format("partition %d", part), values(k.drain(t, part)), numbered(format("p%d-", part), 5));
    });

    on("fetch-two", (k, t) {
        k.produce(t, 0, numbered("q0-", 8));
        k.produce(t, 1, numbered("q1-", 8));
        auto f = k.fetch(t, [0: 0L, 1: 0L]);
        foreach (part; 0 .. 2)
        {
            rep.want(format("two partitions in one fetch: error of %d", part), f[part].error, 0);
            rep.want(format("two partitions in one fetch: values of %d", part), values(f[part].recs), numbered(format("q%d-", part), 8));
            rep.want(format("two partitions in one fetch: offsets of %d", part), offsets(f[part].recs), upTo(8));
        }
        // one that is empty does not hold back the other
        f = k.fetch(t, [0: 0L, 2: 0L], 2000);
        rep.want("a fetch that includes an empty partition", values(f[0].recs), numbered("q0-", 8));
        rep.want("the empty one", f[2].recs.length, 0);
    });

    on("again", (k, t) {
        k.produce(t, 0, numbered("r", 20));
        rep.want("the log's bounds", [k.first(t), k.end(t)], [0L, 20L]);
        foreach (from; [7, 5, 0, 0, 19])
        {
            auto got = k.drain(t, 0, from);
            rep.want(format("read from %d, offsets", from), offsets(got), upTo(20, from));
            rep.want(format("read from %d", from), values(got), numbered("r", 20)[from .. $]);
        }
        rep.want("the log's bounds after it was read", [k.first(t), k.end(t)], [0L, 20L]);
        foreach (past; [20, 25])
            rep.want(format("read from %d of 20", past), k.fetch(t, [0: past])[0].recs.length, 0);
    });

    // a topic nobody has written to
    auto k = new Kafka(port);
    auto t = k.metadata("nobody"), again = k.metadata("nobody");
    k.close();
    rep.want("an unknown topic: error, name", format("%d %s", t.error, t.name), "0 nobody");
    rep.want("partitions, asked twice", again.partitions, t.partitions);
    rep.want("partitions are 0, 1...", t.partitions.map!(p => p.id).array.sort.array, iota(cast(int) t.partitions.length).array);
    rep.want("it has partitions", t.partitions.length > 0, true);
    auto ids = t.brokers.map!(b => b.id).array.sort.array;
    rep.want("brokers, each once", ids.uniq.array, ids);
    rep.want("the controller is a broker", ids.canFind(t.controller), true);
    foreach (b; t.brokers)
        if (!b.host.length || b.port < 1 || b.port > 65_535)
            rep.fail(format("broker %d at %s:%d", b.id, b.host, b.port));
        else if (!alive(cast(ushort) b.port, b.host))
            rep.fail(format("nobody answers at %s:%d, broker %d", b.host, b.port, b.id));
    foreach (p; t.partitions)
    {
        if (p.error || !ids.canFind(p.leader))
        {
            rep.fail(format("partition %d: error %d, leader %d", p.id, p.error, p.leader));
            continue;
        }
        auto own = Kafka.leader(port, "nobody", p.id);
        rep.want(format("bounds of partition %d", p.id), [own.first("nobody", p.id), own.end("nobody", p.id)], [0L, 0L]);
        own.close();
    }
}
