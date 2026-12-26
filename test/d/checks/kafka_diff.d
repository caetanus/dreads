/// The same Kafka operations as on another server: offsets, order, content, the log's bounds and a
/// fetch past the end. [PORT] of an Apache Kafka (or any other) on this machine, or the path of
/// another build of ours, which is then started; without it, against what Apache answers, written down
/// here. In the messages of the old clients and in record batches; --batches: only these (Kafka 4 has
/// dropped the others). Partition 0 only: how many a new topic has differs, and is not the protocol's business.
///
/// (the image of Apache Kafka listens on 127.0.0.1:9092 and 9093, which hides a server of ours on
/// *:9092: give them different ports)
module checks.kafka_diff;

import lib, kafka, skin;
static import kafkav2;

private enum N = 20;

private struct Seen
{
    long[] told, offsets;
    string[] values;
    long first, end;
    bool pastEndEmpty;
    int pastEndError;
}

private enum APACHE = Seen(iota(long(N)).array, iota(long(N)).array, iota(N).map!(i => format("msg-%02d", i)).array, 0, N, true, 1);

private Seen look(ushort port, string topic)
{
    auto k = Kafka.leader(port, topic);
    scope (exit) k.close();
    Seen s;
    foreach (i; 0 .. N)
        s.told ~= k.produce(topic, 0, format("msg-%02d", i));
    auto all = k.drain(topic, 0);
    s.offsets = all.map!(r => r.offset).array;
    s.values = all.map!(r => r.value).array;
    s.first = k.first(topic);
    s.end = k.end(topic);
    auto past = k.fetch(topic, [0: s.end + 5])[0];
    s.pastEndEmpty = past.recs.length == 0;
    s.pastEndError = past.error;
    return s;
}

/// The same in record batches: some of one record, then one of all the others.
private Seen lookBatches(ushort port, string topic)
{
    auto k = Kafka.leader(port, topic);
    scope (exit) k.close();
    auto c = new kafkav2.Kafka(port);
    scope (exit) c.close();
    Seen s;
    auto all = iota(N).map!(i => format("msg-%02d", i)).array;
    foreach (i; 0 .. N / 2)
        s.told ~= c.produce(topic, 0, [all[i]]);
    immutable at = c.produce(topic, 0, all[N / 2 .. $]);
    s.told ~= iota(at, at + N - N / 2).array;
    for (long end = 1; s.values.length < end;)
    {
        auto b = c.fetch(topic, 0, s.values.length);
        if (b.values.length == 0)
            break;
        end = b.end;
        s.values ~= b.values;
    }
    s.offsets = iota(long(s.values.length)).array; // (the client has looked at them)
    s.first = k.first(topic);
    s.end = k.end(topic);
    try
        s.pastEndEmpty = c.fetch(topic, 0, s.end + 5).values.length == 0;
    catch (Exception e)
    {
        import std.algorithm.searching : findSplitAfter;

        s.pastEndEmpty = true;
        s.pastEndError = e.msg.findSplitAfter("Fetch: error ")[1].to!int;
    }
    return s;
}

int run(Env e)
{
    import std.datetime.systime : Clock;
    import std.string : isNumeric;

    immutable topic = format("conf_%d", Clock.currTime.stdTime); // (the other server may keep what it had)
    immutable old = !e.args.canFind("--batches");
    Seen[2] other = APACHE;
    void ask(ushort port)
    {
        if (old)
            other[0] = look(port, topic);
        other[1] = lookBatches(port, topic ~ "b");
    }

    auto with_ = e.args.filter!(a => !a.startsWith("--")).array;
    if (with_.length && with_[0].isNumeric)
        ask(with_[0].to!ushort);
    else if (with_.length)
    {
        auto o = new Server(with_[0], e.dir ~ "/kafka_diff-other", cast(ushort)(e.port + 1), "--shards", "4", "--kafka-port", (e.port + 11).to!string);
        scope (exit) o.stop();
        o.start(true).up;
        ask(cast(ushort)(e.port + 11));
    }
    return conform(e, "kafka_diff", "kafka", (p, s, rep) {
        Seen[2] ours = [old ? look(p, topic) : other[0], lookBatches(p, topic ~ "b")];
        foreach (n, how; ["messages", "batches"])
            static foreach (i, name; __traits(allMembers, Seen)[0 .. Seen.tupleof.length])
                rep.want(how ~ " " ~ name, ours[n].tupleof[i], other[n].tupleof[i]);
    });
}
