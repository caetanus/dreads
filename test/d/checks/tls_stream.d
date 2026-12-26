/// TLS bytes come out whole and in order, and sessions leave nothing behind. [SHARDS,...]
///
/// TLS 1.2 and 1.3: pipelines with replies of 1 byte to 3 MB, big SETs, a slow reader, pub/sub
/// pushes between replies, MQTT; garbage, clients that leave in the handshake or in the middle of a
/// reply; then memory after thousands of sessions.
module checks.tls_stream;

import lib, raw;
import mqtt : len, str;
import std.exception : enforce;
import std.random : Random, uniform;

private enum WARM = 3000, SESSIONS = 1500, LEAK = 12; // sessions; MB
private enum SIDES = 12; // sessions at a time

private void pipeline(ushort port, int ver)
{
    auto rnd = Random(7);
    auto c = new Raw(port).secure(ver);
    scope (exit) c.close();
    string[] vals;
    foreach (i, n; [1, 100, 16_383, 16_384, 16_385, 70_000, 1 << 20, 3 << 20])
    {
        vals ~= noise(rnd, n);
        c.send(enc("SET", format("v%d", i), vals[i]));
        c.expect("+OK\r\n");
    }
    foreach (lap; 0 .. 4)
    {
        auto ks = iota(20).map!(_ => uniform(0, vals.length, rnd)).array;
        ks[lap] = 7; // (each time a big one)
        c.send(ks.map!(k => enc("GET", format("v%d", k))).join);
        if (lap == 2)
            sleep(300.msecs); // the server meets a full socket
        foreach (k; ks)
            c.expect(bulk(vals[k]));
    }
}

private void pushes(ushort port, Report rep)
{
    enum N = 400;
    auto c = new Raw(port).secure, w = new Raw(port).secure;
    c.send(enc("SUBSCRIBE", "ch"));
    c.expect("*3\r\n" ~ bulk("subscribe") ~ bulk("ch") ~ ":1\r\n");
    immutable body_ = "m".repeat(20_000).join;
    together(rep, {
        foreach (_; 0 .. N)
        {
            w.send(enc("PUBLISH", "ch", body_));
            w.expect(":1\r\n");
        }
    }, {
        foreach (i; 0 .. N)
            c.expect(enc("message", "ch", body_), format("push %d", i));
    });
    c.close();
    w.close();
}

private void mqtt(ushort port)
{
    auto c = new Raw(port).secure;
    c.send("\x10\x0d\x00\x04MQTT\x04\x02\x00\x3c\x00\x01a");
    c.expect("\x20\x02\x00\x00");
    c.send("\x82\x06\x00\x01\x00\x01t\x00");
    enforce(c.take(5).startsWith("\x90\x03"), "no SUBACK");
    auto rnd = Random(3);
    immutable m = str("t") ~ noise(rnd, 100_000), pub = "\x30" ~ len(m.length) ~ m;
    c.send(pub);
    c.expect(pub);
    c.close();
}

private void rude(ushort port)
{
    auto rnd = Random(5);
    foreach (i; 0 .. 300)
    {
        auto s = new Raw(port);
        if (i % 3 == 0)
            s.send(noise(rnd, 300));
        else if (i % 3 == 1)
            s.send("\x16\x03\x01\x02\x00\x01\x00"); // part of a ClientHello
        s.close();
    }
    foreach (i; 0 .. 60)
    {
        auto c = new Raw(port).secure;
        c.send(enc("GET", "v7").repeat(5).join);
        c.take(100);
        c.reset();
    }
    auto c = new Raw(port).secure;
    c.send("PING\r\n");
    c.expect("+PONG\r\n");
    c.close();
}

private void leaks(Server s, Report rep)
{
    long lap(int n)
    {
        void delegate()[] jobs;
        foreach (_; 0 .. SIDES)
            jobs ~= {
                while (n-- > 0)
                {
                    auto c = new Raw(cast(ushort)(s.port + 1)).secure;
                    c.send(enc("GET", "v5"));
                    c.take(70_010);
                    c.close(n % 2 == 0);
                }
            };
        together(rep, jobs);
        if (!eventually(() => ask(s.port, q("INFO", "clients"))[0].s.canFind("connected_clients:1\r")))
            rep.fail("sessions stay after their clients");
        return rss(s.id);
    }

    immutable a = lap(WARM); // (the rings between shards keep a buffer in each place: let them all fill)
    immutable b = lap(SESSIONS);
    note(format("%d MB, %d MB after %d sessions more", a, b, SESSIONS));
    if (b - a >= LEAK)
        rep.fail(format("%d -> %d MB over %d sessions", a, b, SESSIONS));
}

private void one(Env e, string shards, ushort port, Report rep)
{
    immutable dir = format("%s/tlsstream-%d", e.dir, port);
    immutable resp = cast(ushort)(port + 1), mq = cast(ushort)(port + 3);
    auto s = new Server(e.bin, dir, port, ["--shards", shards, "--tls-port", resp.to!string, "--mqtt-port", (port + 2).to!string,
            "--mqtt-tls-port", mq.to!string] ~ certificate(dir));
    scope (exit) s.stop();
    s.start().up;
    foreach (p; [resp, mq])
        enforce(eventually(() { new Raw(p).secure.close(); return true; }), "no TLS");
    void check(string what, scope void delegate() f)
    {
        immutable t = clock;
        try
            f();
        catch (Exception x)
            rep.fail(what ~ ": " ~ x.msg);
        note(format("%s, %s: %.1f s", shards, what, clock - t));
    }

    check("pipeline, TLS 1.3", () => pipeline(resp, 13));
    check("pipeline, TLS 1.2", () => pipeline(resp, 12));
    check("pub/sub pushes", () => pushes(resp, rep));
    check("MQTT over TLS", () => mqtt(mq));
    check("rude clients", () => rude(resp));
    check("memory", () => leaks(s, rep));
    if (!s.stop(15, 10.seconds))
        rep.fail("it does not stop");
    rep.want("exit code", s.code, 0);
}

int run(Env e) { return eachMode(e, ["1", "3"], 4, &one); }
