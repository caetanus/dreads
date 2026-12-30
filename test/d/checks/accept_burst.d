/// Clients that connect together are taken in together, on every listener. [SHARDS,...]
///
/// Every shard is kept busy by 24 clients counting the bits of a big string, so a turn of its
/// event loop takes some ms. 60 clients then connect at once to one port, each says hello and waits
/// for the answer. One accept per turn would take them over 20 rounds of the 24; the limit is 8.
/// Each connection must also know the address of its own client. (tN = --threads N: RESP only)
module checks.accept_burst;

import lib, raw;
import mqtt : be, str;
import std.string : chompPrefix;
import std.exception : enforce;

private enum N = 60, ROUNDS = 8;
private enum HTTP = "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";

private uint slot(string key)
{
    uint crc; // CRC-16/XMODEM
    foreach (ubyte b; cast(const(ubyte)[]) key)
    {
        crc ^= b << 8;
        foreach (_; 0 .. 8)
            crc = (crc << 1 ^ (crc & 0x8000 ? 0x1021 : 0)) & 0xFFFF;
    }
    return crc % 16_384;
}

/// A key of `shard` (see dreads.shard shardOfSlot).
private string ownKey(int shard, int shards)
{
    return iota(9999).map!(i => format("big%d", i)).find!(k => min(slot(k) / (16_384 / shards), shards - 1) == shard).front;
}

/// A listener: its name, how to connect, and what the client numbered so says first.
private struct Port
{
    string name;
    Raw delegate() to;
    string delegate(int) hello;
    bool resp; /// it answers CLIENT INFO, with an address of ours
}

private void one(Env e, string mode, ushort p0, Report rep)
{
    immutable threads = mode.startsWith("t");
    immutable n = mode.chompPrefix("t").to!int, base = p0 + 20;
    immutable dir = format("%s/accept-%d", e.dir, p0), unix = dir ~ "/s";
    auto s = new Server(e.bin, dir, p0, spread(mode) ~ ["--unixsocket", unix] ~ (threads ? [] : [
                "--shard-port-base", base.to!string, "--mqtt-port", (p0 + 1).to!string, "--amqp-port", (p0 + 2).to!string,
                "--kafka-port", (p0 + 10).to!string, "--sqs-port", (p0 + 3).to!string, "--management-port", (p0 + 4).to!string
            ]));
    scope (exit) s.stop();
    s.start(true).up;

    Raw delegate() tcp(int port) { return () => new Raw(cast(ushort) port); }
    string ping(int) { return "PING\r\n"; }
    string http(int) { return HTTP; }
    immutable kafka = be(18, 2) ~ be(0, 2) ~ be(1, 4) ~ str("x"); // ApiVersions
    auto ports = [Port("resp", tcp(p0), &ping, true), Port("unix", () => new Raw(unix), &ping)];
    if (!threads)
    {
        ports ~= [
            Port("mqtt", tcp(p0 + 1), (i) {
                immutable b = str("MQTT") ~ "\x04\x02" ~ be(60, 2) ~ str(format("burst%d", i));
                return "\x10" ~ cast(char) b.length ~ b;
            }), Port("amqp", tcp(p0 + 2), i => "AMQP\x00\x00\x09\x01"),
            Port("kafka", tcp(p0 + 10), i => be(kafka.length, 4) ~ kafka),
            Port("sqs", tcp(p0 + 3), &http), Port("mgmt", tcp(p0 + 4), &http)
        ];
        foreach (i; 0 .. n)
            ports ~= Port(format("shard %d", i), tcp(base + i), &ping, true);
    }
    foreach (p; ports)
        enforce(eventually(() { p.to().close(); return true; }), "nobody listens for " ~ p.name);

    // the load
    bool over;
    auto turns = new long[n];
    string broke;
    void busy(int sh)
    {
        scope (failure)
            broke = "the load ended";
        Raw[] cs;
        scope (exit)
            foreach (c; cs)
                c.close();
        foreach (_; 0 .. 24)
            cs ~= new Raw(cast(ushort)(threads ? p0 : base + sh));
        immutable key = ownKey(sh, n), work = enc("BITCOUNT", key).repeat(4).join;
        cs[0].send(enc("SETBIT", key, 16_000_000, 1));
        cs[0].expect(":0\r\n");
        while (!over)
        {
            foreach (c; cs)
                c.send(work);
            foreach (c; cs)
                c.expect(":1\r\n:1\r\n:1\r\n:1\r\n");
            turns[sh]++;
        }
    }

    Task[] load;
    foreach (i; 0 .. n)
        (int i) { load ~= guard(rep, () => busy(i)); }(i);
    scope (exit)
    {
        over = true;
        foreach (t; load)
            t.join();
    }
    enforce(eventually(() => turns[].all!(t => t > 2)), "the load does not run");
    immutable from = turns[].sum, t0 = clock;
    enforce(eventually(() => turns[].sum >= from + 20 * n || clock > t0 + 6), "no turn");
    immutable turn = (clock - t0) * n / max(1, turns[].sum - from); // one round of the 24
    enforce(turn < .3, format("a round takes %.0f ms", turn * 1e3));

    foreach (p; ports)
    {
        immutable t = clock, turns0 = turns[].sum;
        Raw[] cs;
        foreach (_; 0 .. N)
            cs ~= p.to();
        foreach (i, c; cs)
            c.send(p.hello(cast(int) i));
        int silent, strangers;
        ubyte[4096] b;
        foreach (c; cs)
            try
                silent += c.some(b[]) == 0;
            catch (Exception)
                silent++;
        // the rounds the load had meanwhile: by the clock, who takes the cores from both would count too
        immutable took = clock - t, rounds = double(turns[].sum - turns0) / n;
        if (p.resp && !silent)
            foreach (c; cs)
            {
                c.send("CLIENT INFO\r\n");
                string got;
                while (!got.endsWith("\n\r\n") && got.length < 9999) // (the value ends with a line end of its own)
                {
                    immutable k = c.some(b[]);
                    enforce(k, "closed at CLIENT INFO");
                    got ~= cast(char[]) b[0 .. k];
                }
                got = got.replace("[::ffff:127.0.0.1]", "127.0.0.1").replace("::ffff:", "");
                strangers += !got.canFind(format(" addr=127.0.0.1:%d ", c.sock.localAddress.port));
            }
        foreach (c; cs)
            c.close();
        immutable told = format("%s %s: %d clients in %.1f ms = %.1f rounds (one alone %.1f ms)", mode, p.name, N, took * 1e3, rounds, turn * 1e3);
        note(told);
        if (silent || strangers || rounds >= ROUNDS)
            rep.fail(format("%s; silent %d, wrong address %d", told, silent, strangers));
    }
    if (broke.length)
        rep.fail(broke);
}

int run(Env e) { return eachMode(e, ["1", "3"], 40, &one); }
