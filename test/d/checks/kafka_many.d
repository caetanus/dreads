/// Requests of Kafka that name many things at once: each is done, and answered. A transaction over
/// many partitions ends in all of them, a rule of access counts though there are many. [MODE,...]
module checks.kafka_many;

import lib, kafka, raw, threads, wire;
import std.exception : enforce;

private enum N = 300;

private string arr(string[] a) { return be(a.length, 4) ~ a.join; }
private string name(int i) { return format("many%d", i); }
private string[] names() { return N.iota.map!(i => name(i)).array; }

private enum ANY = 1, TOPIC = 2, CLUSTER = 4, LITERAL = 3, DENY = 2, ALLOW = 3, ALL = 2;

private string rule(int type, string what, int perm, string host = "*", int op = ALL)
{
    return be(type, 1) ~ str(what) ~ be(LITERAL, 1) ~ str("User:*") ~ str(host) ~ be(op, 1) ~ be(perm, 1);
}

/// What is not 0 in the answer, by name.
private void errors(Report rep, string what, Reader r, bool message)
{
    immutable n = r.i32;
    rep.want(what ~ ", answers", n, N);
    size_t bad;
    foreach (_; 0 .. n)
    {
        r.text;
        bad += r.i16 != 0;
        if (message)
            r.text;
    }
    r.end;
    rep.want(what ~ ", errors", bad, 0);
}

private void check(Report rep, ushort port, ushort kport)
{
    auto db = new Client(port);
    db("SELECT", 5);
    auto k = new Kafka(kport);
    scope (exit) k.close();
    long sum(string key, string cmd) { return names.map!(t => db(cmd, format(key, t)).to!string.filter!(c => c >= '0' && c <= '9').to!string.to!long).sum; }

    // topics, with a setting each
    auto setting = arr([str("retention.ms") ~ str("5000")]);
    errors(rep, "CreateTopics", k.call(19, 0, arr(names.map!(t => str(t) ~ be(1, 4) ~ be(1, 2) ~ be(0, 4) ~ setting).array) ~ be(5000, 4)), false);
    rep.want("settings", sum("kafka.tcfg.%s", "HLEN"), N);
    foreach (api; [33, 44]) // AlterConfigs, IncrementalAlterConfigs
    {
        auto one = arr([str(api == 33 ? "segment.ms" : "segment.bytes") ~ (api == 44 ? be(0, 1) : "") ~ str("70000")]);
        auto r = k.call(api, 0, arr(names.map!(t => be(TOPIC, 1) ~ str(t) ~ one).array) ~ be(0, 1));
        r.i32;
        rep.want("alter, answers", r.i32, N);
    }
    rep.want("settings altered", sum("kafka.tcfg.%s", "HLEN"), 2 * N); // (AlterConfigs is all there is then: the first one went)
    {
        auto r = k.call(32, 0, arr(names.map!(t => be(TOPIC, 1) ~ str(t) ~ be(-1, 4)).array));
        r.i32;
        rep.want("DescribeConfigs, answers", r.i32, N);
    }

    // names as long as may be, that differ at their end
    auto a = "a".replicate(240) ~ "x", b = "a".replicate(240) ~ "y";
    k.call(19, 0, arr([a, b].map!(t => str(t) ~ be(1, 4) ~ be(1, 2) ~ be(0, 4) ~ setting).array) ~ be(5000, 4));
    k.call(44, 0, arr([be(TOPIC, 1) ~ str(a) ~ arr([str("segment.ms") ~ be(0, 1) ~ str("1")])]) ~ be(0, 1));
    rep.want("a long name", [a, b].map!(t => db("HLEN", "kafka.tcfg." ~ t).toString).array, [":2", ":1"]);
    k.call(20, 0, arr([str(a)]) ~ be(5000, 4));
    rep.want("a long name, deleted", [a, b].map!(t => db("HLEN", "kafka.tcfg." ~ t).toString).array, [":0", ":1"]);

    // a transaction over all, with offsets of a group in all
    foreach (commit; [true, false])
    {
        immutable tid = commit ? "yes" : "no";
        auto r = k.call(22, 0, str(tid) ~ be(60_000, 4));
        r.i32;
        enforce(r.i16 == 0, "InitProducerId");
        immutable who = str(tid) ~ r.take(10); // id, epoch
        r = k.call(24, 0, who ~ arr(names.map!(t => str(t) ~ arr([be(0, 4)])).array));
        r.i32;
        rep.want("AddPartitionsToTxn, answers", r.i32, N);
        k.call(25, 0, who ~ str("g" ~ tid));
        k.call(28, 0, str(tid) ~ str("g" ~ tid) ~ who[2 + tid.length .. $] ~ arr(names.map!(t => str(t) ~ arr([be(0, 4) ~ be(7, 8) ~ str("m")])).array));
        auto ends = names.map!(t => k.end(t)).array;
        r = k.call(26, 0, who ~ be(commit, 1));
        r.i32;
        rep.want("EndTxn", r.i16, 0);
        rep.want("partitions it ended in", N.iota.count!(i => k.end(name(i)) == ends[i] + 1), N);
        r = k.call(9, 1, str("g" ~ tid) ~ arr(names.map!(t => str(t) ~ arr([be(0, 4)])).array));
        size_t kept;
        foreach (_; 0 .. r.i32)
        {
            r.text;
            foreach (__; 0 .. r.i32)
            {
                r.i32;
                kept += r.i64 == 7;
                r.text;
                r.i16;
            }
        }
        rep.want("offsets it left", kept, commit ? N : 0);
    }

    // groups: all of them, and with v4 what each is doing
    enum GROUPS = 700;
    foreach (i; 0 .. GROUPS)
        k.call(8, 2, str(format("lg%d", i)) ~ be(-1, 4) ~ str("") ~ be(-1, 8) ~ arr([str(name(0)) ~ arr([be(0, 4) ~ be(1, 8) ~ str("")])]));
    auto r = k.call(16, 0, []);
    r.i16;
    rep.want("ListGroups, answers", r.i32, GROUPS + 1);
    foreach (want; ["", "Empty", "Stable", "nosuch"])
    {
        // (compact: a length is one more than it is, in 7 bits a byte; and tags, none, at the end of each thing)
        r = k.call(16, 4, "\0" ~ (want.length ? "\x02" ~ cast(char)(want.length + 1) ~ want : "\x01") ~ "\0");
        uint compact()
        {
            uint n;
            for (int shift = 0;; shift += 7)
            {
                immutable b = r.take(1)[0];
                n |= (b & 0x7F) << shift;
                if (b < 0x80)
                    return n - 1;
            }
        }

        r.take(1), r.i32, r.i16;
        immutable some = want.length == 0 || want == "Empty";
        rep.want("in state " ~ want, compact(), some ? GROUPS + 1 : 0);
        if (some)
        {
            r.take(compact()), r.take(compact());
            rep.want("the state", r.take(compact()), "Empty");
        }
    }

    // members and groups nobody knows
    r = k.call(13, 3, str("nogroup") ~ arr(names.map!(m => str(m) ~ be(-1, 2)).array));
    r.i32, r.i16;
    rep.want("LeaveGroup, answers", r.i32, N);
    r = k.call(15, 0, arr(names.map!(g => str(g)).array));
    rep.want("DescribeGroups, answers", r.i32, N);
    r = k.call(42, 0, arr(names.map!(g => str(g)).array));
    r.i32;
    rep.want("DeleteGroups, answers", r.i32, N);

    // each topic has a rule of its own against everybody; and one for another machine
    auto rules = [rule(CLUSTER, "kafka-cluster", ALLOW), rule(TOPIC, "*", ALLOW), rule(TOPIC, "elsewhere", DENY, "10.9.8.7")];
    r = k.call(30, 1, arr(rules ~ names.map!(t => rule(TOPIC, t, DENY)).array));
    r.i32;
    rep.want("CreateAcls, answers", r.i32, N + rules.length);
    rep.want("topics refused", names.count!(t => k.metadata(t).error == 29), N);
    rep.want("a rule for another machine", k.metadata("elsewhere").error, 0);
    r = k.call(31, 1, arr([be(TOPIC, 1) ~ be(-1, 2) ~ be(ANY, 1) ~ be(-1, 2) ~ be(-1, 2) ~ be(ANY, 1) ~ be(DENY, 1)]));
    r.i32, r.i32, r.i16, r.text;
    rep.want("DeleteAcls, those it says are gone", r.i32, N + 1);
    rep.want("rules left", db("HLEN", "kafka.acls").toString, ":2");
    rep.want("topics refused after", names.count!(t => k.metadata(t).error == 29), 0);
    // (alone: a permission for another machine is none for us)
    k.call(30, 1, arr([rule(TOPIC, "many0", ALLOW, "10.9.8.7")]));
    k.call(31, 1, arr([be(TOPIC, 1) ~ str("*") ~ be(LITERAL, 1) ~ be(-1, 2) ~ be(-1, 2) ~ be(ANY, 1) ~ be(ALLOW, 1)]));
    rep.want("a permission for another machine", k.metadata("many0").error, 29);
    k.call(30, 1, arr([rule(TOPIC, "many0", ALLOW, "127.0.0.1")]));
    rep.want("a permission for this one", k.metadata("many0").error, 0);
    foreach (op; 3 .. 9) // read, write, create, delete, alter, describe: who may do it may see it, but for create
    {
        immutable t = name(op);
        k.call(30, 1, arr([rule(TOPIC, t, ALLOW, "*", op)]));
        rep.want(format("seen with operation %d", op), k.metadata(t).error, op == 5 ? 29 : 0);
    }
    k.call(30, 1, arr([rule(TOPIC, "*", ALLOW)]));

    errors(rep, "DeleteTopics", k.call(20, 0, arr(names.map!(t => str(t)).array) ~ be(5000, 4)), false);
    rep.want("settings after", sum("kafka.tcfg.%s", "HLEN"), 0);
}

int run(Env e)
{
    bool ok = true;
    foreach (i, shards; e.args.length ? e.args[0].split(",") : e.withThreads("1", "4"))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), kport = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/kafka_many%s", e.dir, shards), port, shards.spread ~ ["--kafka-port", kport.to!string, "--test-skins-in-reach", "yes", "--kafka-db", "5"]);
        scope (exit) s.stop();
        try
        {
            s.start(true).up;
            check(rep, port, kport);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(shards) == 0;
        Client.closeAll();
    }
    return !ok;
}
