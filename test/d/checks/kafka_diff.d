/// The same Kafka operations as on another server: offsets, order, content, the log's bounds and a
/// fetch past the end. [PORT] of an Apache Kafka (or any other) on this machine, or the path of
/// another build of ours, which is then started; without it, against what Apache answers, written down
/// here. Partition 0 only: how many a new topic has differs, and is not the protocol's business.
///
/// (the image of Apache Kafka listens on 127.0.0.1:9092 and 9093, which hides a server of ours on
/// *:9092: give them different ports)
module checks.kafka_diff;

import lib, kafka, skin;

private enum N = 20;

private struct Seen
{
    long[] told, offsets;
    string[] values;
    long first, end;
    bool pastEndEmpty;
}

private enum APACHE = Seen(iota(long(N)).array, iota(long(N)).array, iota(N).map!(i => format("msg-%02d", i)).array, 0, N, true);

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
    s.pastEndEmpty = k.fetch(topic, [0: s.end + 5])[0].recs.length == 0;
    return s;
}

int run(Env e)
{
    import std.datetime.systime : Clock;
    import std.string : isNumeric;

    immutable topic = format("conf_%d", Clock.currTime.toUnixTime); // (the other server may keep what it had)
    Seen other = APACHE;
    auto with_ = e.args.filter!(a => !a.startsWith("--")).array;
    if (with_.length && with_[0].isNumeric)
        other = look(with_[0].to!ushort, topic);
    else if (with_.length)
    {
        auto o = new Server(with_[0], e.dir ~ "/kafka_diff-other", cast(ushort)(e.port + 1), "--shards", "4", "--kafka-port", (e.port + 11).to!string);
        scope (exit) o.stop();
        o.start(true).up;
        other = look(cast(ushort)(e.port + 11), topic);
    }
    return conform(e, "kafka_diff", "kafka", (p, s, rep) {
        auto ours = look(p, topic);
        static foreach (i, name; __traits(allMembers, Seen)[0 .. Seen.tupleof.length])
            rep.want(name, ours.tupleof[i], other.tupleof[i]);
    });
}
