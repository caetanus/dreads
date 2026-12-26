/// What an MQTT client may count on, on 4 shards: every QoS is delivered as it was published, `#`
/// and `+` match what they should, a retained message waits for who comes later until it is
/// cleared, and a shared subscription gives each message to exactly one member, also when a member
/// leaves; subscribers outside the group get all. A malformed `$share` is refused, not taken.
module checks.mqtt_conformance;

import std.algorithm;
import lib, mqtt, skin;
import wire : Wire;

private enum SETTLE = 250.msecs; // (that nothing MORE comes cannot be observed)

int run(Env e) { return conform(e, "mqtt_conformance", "mqtt", (p, s, r) => all(p, r)); }

private void all(ushort p, Report rep)
{
    How old = {v5: false};
    auto pub = new Mqtt(p, "conf-pub", old), sub = new Mqtt(p, "conf-sub", old);

    /// What came, once `n` messages have and then the one published last, as a barrier.
    string[] topics(size_t n)
    {
        sub.expect(n);
        auto t = sub.got.map!(m => m.topic).array;
        sub.got = null;
        return t;
    }

    foreach (qos; 0 .. 3)
    {
        immutable t = format("conf/q%d", qos);
        sub.sub(t, qos);
        pub.pub(t, "payload", qos);
        sub.expect(1);
        rep.want(format("QoS %d", qos), sub.got.map!(m => format("%s %s %d %s", m.topic, m.payload, m.qos, m.retain)).array,
                [format("%s payload %d false", t, qos)]);
        sub.got = null;
    }

    sub.sub("sensors/#", 1);
    pub.pub("sensors/room1/temp", "21.5").pub("sensors/room2/hum", "55");
    rep.want("'#'", topics(2).sort.array, ["sensors/room1/temp", "sensors/room2/hum"]);
    sub.sub("plus/+/x", 0);
    pub.pub("plus/a/x", "hit", 0).pub("plus/a/b/x", "too deep", 0).pub("plus/last/x", "", 0);
    rep.want("'+'", topics(2), ["plus/a/x", "plus/last/x"]);

    pub.pub("conf/retained", "kept", 1, true).pub("conf/stays", "kept", 1, true);
    auto late = (new Mqtt(p, "conf-late", old)).sub("conf/retained", 1);
    late.expect(1);
    rep.want("retained", late.got.map!(m => format("%s %s", m.payload, m.retain)).array, ["kept true"]);
    pub.pub("conf/retained", "", 1, true);
    auto later = (new Mqtt(p, "conf-late2", old)).sub("conf/retained", 1).sub("conf/stays", 1);
    later.expect(1);
    sleep(SETTLE);
    rep.want("retained and then cleared", later.got.map!(m => m.topic).array, ["conf/stays"]);

    shared_(p, rep);
    malformed(p, rep);
    foreach (c; [pub, sub, late, later])
        c.bye();
}

private void shared_(ushort p, Report rep)
{
    auto pub = new Mqtt(p, "sharePub");
    Mqtt[] group(string id, int n, string filter, int qos)
    {
        return iota(n).map!(i => (new Mqtt(p, format("%s%d", id, i))).sub(filter, qos)).array;
    }

    /// What the members got, together, when `n` came and then no more.
    string[] sum(Mqtt[] ms, size_t n)
    {
        eventually(() => ms.map!(m => m.got.length).sum >= n);
        sleep(SETTLE);
        return ms.map!(m => m.got.map!(g => g.payload)).joiner.array.sort.array;
    }

    auto names(int n) { return iota(n).map!(i => format("m%03d", i)).array; }

    auto two = group("shareA", 2, "$share/g1/conf/share", 0);
    foreach (m; names(40))
        pub.pub("conf/share", m, 0);
    rep.want("a group of two, each message once", sum(two, 40), names(40));
    if (two.any!(m => m.got.length == 0))
        rep.fail("a group of two: one of them got nothing");

    // a subscription outside the group is independent of it
    auto alone = group("shareNormal", 1, "conf/share2", 0), member = group("shareG2", 1, "$share/g2/conf/share2", 0);
    foreach (m; names(10))
        pub.pub("conf/share2", m, 0);
    rep.want("a subscription beside a group", sum(alone, 10), names(10));
    rep.want("the group beside it", sum(member, 10), names(10));

    // members on several shards, one of which leaves: once each and none lost
    auto many = group("shareM", 6, "$share/g3/conf/share3", 1);
    foreach (i, m; names(200))
    {
        pub.pub("conf/share3", m);
        if (i == 100)
            many[0].unsub("$share/g3/conf/share3");
    }
    auto got = sum(many, 200);
    rep.want("a group of six that one leaves: lost", names(200).filter!(m => !got.canFind(m)).array, string[].init);
    rep.want("a group of six that one leaves: twice", std.algorithm.group(got).filter!(g => g[1] > 1).map!(g => g[0]).array, string[].init);
    foreach (c; two ~ alone ~ member ~ many ~ pub)
        c.bye();
}

/// (as bytes: a client library does not even send these)
private void malformed(ushort p, Report rep)
{
    auto w = new Wire(p);
    scope (exit) w.close();
    string packet()
    {
        auto h = w.take(2);
        return h[0] ~ w.take(h[1]);
    }

    void send(char head, string s) { w.write(head ~ len(s.length) ~ s); }

    send(0x10, str("MQTT") ~ "\x05\x02" ~ be(60, 2) ~ "\0" ~ str("malformed"));
    auto ack = packet();
    if (!ack.startsWith("\x20\0\0"))
        rep.fail(format("CONNACK: %(%02x %)", cast(const(ubyte)[]) ack));
    foreach (i, f; ["$share//t", "$share/g/", "$share/g", "$share/+/t", "$share/a#/t", "$share/fine/t"])
    {
        send(0x82, be(i + 1, 2) ~ "\0" ~ str(f) ~ "\x01");
        auto a = packet();
        immutable refused = a[$ - 1] >= 0x80;
        if (a[0] != 0x90 || a[1 .. 3] != be(i + 1, 2) || a.length != 5 || refused != (f != "$share/fine/t"))
            rep.fail(format("SUBSCRIBE %s: answered %(%02x %)", f, cast(const(ubyte)[]) a));
    }
}
