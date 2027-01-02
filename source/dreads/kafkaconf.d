/// The configurations of a Kafka topic: which there are, what each may be, and what is told of a wrong one.
/// Nothing here touches the keyspace; who stores them is dreads.kafka (the hash `kafka.tcfg.<topic>`).
module dreads.kafkaconf;

/// As DescribeConfigs names the types.
enum ConfType : ubyte
{
    boolean = 1,
    text = 2,
    int32 = 3,
    int64 = 5,
    real_ = 6,
    list = 7,
}

struct Conf
{
    string name;
    ConfType type;
    string standard;
    string broker; /// the broker's configuration that it comes from; null: none
    long least = long.min;
    immutable(string)[] words; /// of a text or a list: these only
}

/// (retention.ms: here nothing is thrown away unless a topic says so, and that is what is told.)
immutable Conf[] CONFS = [
    Conf("cleanup.policy", ConfType.list, "delete", "log.cleanup.policy", long.min, ["compact", "delete"]),
    Conf("compression.type", ConfType.text, "producer", "compression.type", long.min, [
        "uncompressed", "zstd", "lz4", "snappy", "gzip", "producer"
    ]),
    Conf("delete.retention.ms", ConfType.int64, "86400000", "log.cleaner.delete.retention.ms", 0),
    Conf("file.delete.delay.ms", ConfType.int64, "60000", "log.segment.delete.delay.ms", 0),
    Conf("flush.messages", ConfType.int64, "9223372036854775807", "log.flush.interval.messages", 1),
    Conf("flush.ms", ConfType.int64, "9223372036854775807", null, 0),
    Conf("follower.replication.throttled.replicas", ConfType.list, "", null),
    Conf("index.interval.bytes", ConfType.int32, "4096", "log.index.interval.bytes", 0),
    Conf("leader.replication.throttled.replicas", ConfType.list, "", null),
    Conf("local.retention.bytes", ConfType.int64, "-2", "log.local.retention.bytes", -2),
    Conf("local.retention.ms", ConfType.int64, "-2", "log.local.retention.ms", -2),
    Conf("max.compaction.lag.ms", ConfType.int64, "9223372036854775807", "log.cleaner.max.compaction.lag.ms", 1),
    Conf("max.message.bytes", ConfType.int32, "1048588", "message.max.bytes", 0),
    Conf("message.downconversion.enable", ConfType.boolean, "true", "log.message.downconversion.enable"),
    Conf("message.format.version", ConfType.text, "3.0-IV1", "log.message.format.version"),
    Conf("message.timestamp.after.max.ms", ConfType.int64, "9223372036854775807", "log.message.timestamp.after.max.ms", 0),
    Conf("message.timestamp.before.max.ms", ConfType.int64, "9223372036854775807", "log.message.timestamp.before.max.ms", 0),
    Conf("message.timestamp.difference.max.ms", ConfType.int64, "9223372036854775807", "log.message.timestamp.difference.max.ms", 0),
    Conf("message.timestamp.type", ConfType.text, "CreateTime", "log.message.timestamp.type", long.min, ["CreateTime", "LogAppendTime"]),
    Conf("min.cleanable.dirty.ratio", ConfType.real_, "0.5", "log.cleaner.min.cleanable.ratio", 0),
    Conf("min.compaction.lag.ms", ConfType.int64, "0", "log.cleaner.min.compaction.lag.ms", 0),
    Conf("min.insync.replicas", ConfType.int32, "1", "min.insync.replicas", 1),
    Conf("preallocate", ConfType.boolean, "false", "log.preallocate"),
    Conf("remote.storage.enable", ConfType.boolean, "false", null),
    Conf("retention.bytes", ConfType.int64, "-1", "log.retention.bytes", -1),
    Conf("retention.ms", ConfType.int64, "-1", null, -1),
    Conf("segment.bytes", ConfType.int32, "1073741824", "log.segment.bytes", 14),
    Conf("segment.index.bytes", ConfType.int32, "10485760", "log.index.size.max.bytes", 4),
    Conf("segment.jitter.ms", ConfType.int64, "0", null, 0),
    Conf("segment.ms", ConfType.int64, "604800000", null, 1),
    Conf("unclean.leader.election.enable", ConfType.boolean, "false", "unclean.leader.election.enable"),
];

/// null: there is no such configuration.
immutable(Conf)* confOf(scope const(char)[] name) pure nothrow @nogc @trusted
{
    foreach (ref c; CONFS)
        if (c.name == name)
            return &c;
    return null;
}

/// What is wrong with this value (null: nothing), and how it is stored.
string wrongValue(const ref Conf c, scope const(char)[] given, out string stored) pure nothrow @safe
{
    import std.algorithm.searching : all, canFind, countUntil;
    import std.ascii : isDigit;
    import std.conv : to;
    import std.string : strip, toLower;

    string no(scope const(char)[] what, string why)
    {
        return "Invalid value " ~ what.idup ~ " for configuration " ~ c.name ~ ": " ~ why;
    }

    try
    {
        const v = given.strip;
        stored = v.idup;
        final switch (c.type)
        {
        case ConfType.boolean:
            stored = v.toLower.idup;
            return stored == "true" || stored == "false" ? null : no(v, "Expected value to be either true or false");
        case ConfType.int32:
        case ConfType.int64:
            long n;
            try
            {
                n = v.to!long;
                if (c.type == ConfType.int32 && n != cast(int) n)
                    throw new Exception("");
            }
            catch (Exception)
                return no(v, c.type == ConfType.int32 ? "Not a number of type INT" : "Not a number of type LONG");
            return n < c.least ? no(v, "Value must be at least " ~ c.least.to!string) : null;
        case ConfType.real_:
            double d;
            try
                d = v.to!double;
            catch (Exception)
                return no(v, "Not a number of type DOUBLE");
            return !(d >= c.least) ? no(v, "Value must be at least " ~ c.least.to!string)
                : d > 1 ? no(v, "Value must be no more than 1") : null;
        case ConfType.text:
            if (c.words.length)
                return c.words.canFind(v) ? null : no(v, "String must be one of: " ~ joined(c.words, ", "));
            // (the only one: a version, as 3.0 or 2.8-IV1)
            immutable cut = v.countUntil('.');
            return cut > 0 && v[0 .. cut].all!isDigit && cut + 1 < v.length && v[cut + 1].isDigit ? null
                : no(v, "Version " ~ v.idup ~ " is not a valid version");
        case ConfType.list:
            auto parts = partsOf(v);
            stored = joined(parts);
            if (c.words.length)
            {
                foreach (p; parts)
                    if (!c.words.canFind(p))
                        return no(p, "String must be one of: " ~ joined(c.words, ", "));
                return null;
            }
            if (parts.length == 1 && parts[0] == "*")
                return null;
            foreach (p; parts)
            {
                immutable at = p.countUntil(':');
                if (at <= 0 || at + 1 == p.length || !p[0 .. at].all!isDigit || !p[at + 1 .. $].all!isDigit)
                    return no("[" ~ joined(parts, ", ") ~ "]", c.name ~ " must be the literal '*' or a list of replicas in the following format: "
                            ~ "[partitionId]:[brokerId],[partitionId]:[brokerId],...");
            }
            return null;
        }
    }
    catch (Exception)
        return no(given, "it is not readable");
}

/// The list `had` with `given` put in, or taken out.
string changed(scope const(char)[] had, scope const(char)[] given, bool takeOut) pure nothrow @safe
{
    import std.algorithm.searching : canFind;

    string[] now;
    foreach (p; partsOf(had))
        if (!takeOut || !partsOf(given).canFind(p))
            now ~= p;
    if (!takeOut)
        foreach (p; partsOf(given))
            if (!now.canFind(p))
                now ~= p;
    return joined(now);
}

private string[] partsOf(scope const(char)[] v) pure nothrow @safe
{
    string[] r;
    size_t from;
    foreach (i; 0 .. v.length + 1)
        if (i == v.length || v[i] == ',')
        {
            size_t a = from, b = i;
            while (a < b && v[a] == ' ')
                a++;
            while (b > a && v[b - 1] == ' ')
                b--;
            if (b > a)
                r ~= v[a .. b].idup;
            from = i + 1;
        }
    return r;
}

private string joined(const(string)[] parts, string by = ",") pure nothrow @safe
{
    string r;
    foreach (i, p; parts)
        r ~= i ? by ~ p : p;
    return r;
}

unittest
{
    static string wrong(string name, string value)
    {
        string s;
        return wrongValue(*confOf(name), value, s);
    }

    string s;
    assert(confOf("nope") is null);
    foreach (ref c; CONFS)
        assert(wrongValue(c, c.standard, s) is null && s == c.standard, c.name);
    assert(wrong("retention.ms", "abc") == "Invalid value abc for configuration retention.ms: Not a number of type LONG");
    assert(wrong("retention.ms", "-5") == "Invalid value -5 for configuration retention.ms: Value must be at least -1");
    assert(wrong("segment.bytes", "99999999999") == "Invalid value 99999999999 for configuration segment.bytes: Not a number of type INT");
    assert(wrong("compression.type", "abc")
            == "Invalid value abc for configuration compression.type: String must be one of: uncompressed, zstd, lz4, snappy, gzip, producer");
    assert(wrong("min.cleanable.dirty.ratio", "nan") !is null && wrong("min.cleanable.dirty.ratio", "1.5") !is null);
    assert(wrong("message.format.version", "9") !is null && wrong("leader.replication.throttled.replicas", "z") !is null);
    assert(wrong("leader.replication.throttled.replicas", "0:1,1:1") is null && wrong("cleanup.policy", "compact, zz") !is null);
    assert(wrongValue(*confOf("preallocate"), "TRUE", s) is null && s == "true");
    assert(wrongValue(*confOf("retention.bytes"), " 7 ", s) is null && s == "7");
    assert(wrongValue(*confOf("cleanup.policy"), "compact , delete", s) is null && s == "compact,delete");
    assert(changed("delete", "compact", false) == "delete,compact" && changed("delete,compact", "delete", true) == "compact");
    assert(changed("delete", "delete", false) == "delete" && changed("delete", "delete", true) == "");
}
