/// MQTT inside WebSocket (RFC 6455; MQTT 5, section 6), plain and with TLS: the bytes of the answer
/// to the upgrade, frames cut anywhere, what must be refused, and what a client said before it closed.
/// [MODE,... [PART]]
module checks.mqtt_ws;

import lib, modes, mqtt, raw;
import std.exception : enforce;
import std.typecons : tuple;

private enum KEY = "dGhlIHNhbXBsZSBub25jZQ==", ACCEPT = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="; // (the RFC's own example)
private enum : ubyte { CONT, TEXT, BIN, CLOSE = 8, PING, PONG }

private string ask(string version_ = "13", string offer = "mqtt", string key = KEY)
{
    return "GET /mqtt HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: keep-alive, Upgrade\r\n"
        ~ (key.length ? "Sec-WebSocket-Key: " ~ key ~ "\r\n" : "") ~ "Sec-WebSocket-Version: " ~ version_ ~ "\r\n"
        ~ (offer.length ? "Sec-WebSocket-Protocol: " ~ offer ~ "\r\n" : "") ~ "\r\n";
}

/// A frame of a client. `bits` go over the first byte (0x80 = the last of its message).
private string frame(ubyte kind, string what, ubyte bits = 0x80, bool masked = true)
{
    string r = [cast(char)(bits | kind)];
    immutable m = masked ? 0x80 : 0;
    r ~= what.length < 126 ? be(m | what.length, 1) : what.length < 65_536 ? be(m | 126, 1) ~ be(what.length, 2)
        : be(m | 127, 1) ~ be(what.length, 8);
    if (!masked)
        return r ~ what;
    static immutable ubyte[4] k = [0x9A, 0, 0xFF, 0x31];
    auto b = cast(ubyte[]) what.dup;
    foreach (i, ref x; b)
        x ^= k[i & 3];
    return r ~ cast(string) k[] ~ cast(string) b;
}

private string packet(ubyte head, string body_) { return cast(char) head ~ len(body_.length) ~ body_; }

private string hello(string id, string willTopic = "", bool clean = true)
{
    return packet(0x10, str("MQTT") ~ "\x04" ~ cast(char)((clean ? 2 : 0) | (willTopic.length ? 4 : 0)) ~ be(60, 2)
        ~ str(id) ~ (willTopic.length ? str(willTopic) ~ str("gone") : ""));
}

private final class Ws
{
    Raw c;
    string answer;

    this(ushort port, bool tls, string ask, string more = "")
    {
        c = new Raw(port, 2.seconds);
        if (tls)
            c.secure();
        c.send(ask ~ more);
        while (!answer.endsWith("\r\n\r\n") && !answer.endsWith("\n\n") && answer.length < 4000)
        {
            auto b = bytes(1);
            if (!b.length)
                break;
            answer ~= b;
        }
    }

    /// `n` bytes, or fewer at the end of the stream.
    string bytes(size_t n)
    {
        string r;
        ubyte[4096] b = void;
        while (r.length < n)
        {
            size_t k;
            try
                k = c.some(b[0 .. min(n - r.length, b.length)]);
            catch (Exception)
                break;
            if (!k)
                break;
            r ~= cast(string) b[0 .. k].idup;
        }
        return r;
    }

    /// `n` bytes of MQTT, in as many frames as they come.
    string said(size_t n)
    {
        string r;
        while (r.length < n)
        {
            immutable f = next;
            if (!f.length || f[0] != 0x82)
                break;
            r ~= f[1 .. $];
        }
        return r;
    }

    /// The next frame: its first byte and what it holds. "" when there is none.
    string next()
    {
        auto h = bytes(2);
        if (h.length < 2)
            return "";
        size_t n = h[1];
        if (n >= 126)
        {
            auto l = bytes(n == 126 ? 2 : 8);
            n = 0;
            foreach (x; l)
                n = n << 8 | x;
        }
        return h[0] ~ bytes(n);
    }
}

private void mode(Report rep, string m, Server srv, ushort tcp, string only)
{
    immutable plain = cast(ushort)(tcp + 1), safe = cast(ushort)(tcp + 2);
    enum CONNACK = "\x82\x20\x02\x00\x00";

    foreach (tls; [false, true])
    {
        immutable at = m ~ (tls ? " wss" : " ws"), to = tls ? safe : plain;
        Ws open(string more = "", string offer = "mqtt")
        {
            return new Ws(to, tls, ask("13", offer), more);
        }
        Ws inside(string id, string will = "", bool clean = true)
        {
            auto w = open();
            w.c.send(frame(BIN, hello(id, will, clean)));
            enforce(w.next.length == 5, "no CONNACK");
            return w;
        }

        void part(string what, scope void delegate() dg)
        {
            if (only.length && only != what)
                return;
            try
                dg();
            catch (Exception x)
                rep.fail(at ~ " " ~ what ~ ": " ~ x.msg);
        }

        part("the upgrade", {
            immutable head = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " ~ ACCEPT ~ "\r\n";
            rep.want(at ~ " the answer", open().answer, head ~ "Sec-WebSocket-Protocol: mqtt\r\n\r\n");
            rep.want(at ~ " nothing offered", open("", "").answer, head ~ "\r\n");
            rep.want(at ~ " one of several", open("", "mqttv3.1, mqtt").answer, head ~ "Sec-WebSocket-Protocol: mqtt\r\n\r\n");
            rep.want(at ~ " the old name", open("", "mqttv3.1").answer, head ~ "Sec-WebSocket-Protocol: mqttv3.1\r\n\r\n");
            rep.want(at ~ " a blank after the key", new Ws(to, tls, ask("13", "mqtt", KEY ~ " \t")).answer, head ~ "Sec-WebSocket-Protocol: mqtt\r\n\r\n");
            auto old = new Ws(to, tls, ask("8")).answer;
            rep.want(at ~ " another version", old.startsWith("HTTP/1.1 426 ") && old.canFind("\r\nSec-WebSocket-Version: 13\r\n"), true);
            foreach (k; ["", "short"])
                rep.want(at ~ " the key " ~ k, new Ws(to, tls, ask("13", "mqtt", k)).answer.startsWith("HTTP/1.1 400 "), true);
            rep.want(at ~ " a page", new Ws(to, tls, "GET / HTTP/1.1\r\nHost: x\r\n\r\n").answer.startsWith("HTTP/1.1 400 "), true);
        });

        part("frames", {
            rep.want(at ~ " CONNECT beside the upgrade", open(frame(BIN, hello("a"))).next, CONNACK);

            // A message in pieces, with a ping among them, and everything cut in every place.
            auto h = hello("b");
            immutable wire = frame(BIN, h[0 .. 5], 0) ~ frame(PING, "one") ~ frame(CONT, h[5 .. 5], 0) ~ frame(CONT, h[5 .. $] ~ packet(0xC0, ""));
            auto w = open();
            foreach (x; wire)
            {
                w.c.send([x]);
                sleep(1.msecs);
            }
            rep.want(at ~ " byte by byte", [w.next, w.said(6)], ["\x8Aone", CONNACK[1 .. $] ~ "\xD0\x00"]);

            // Every form of the length.
            auto hear = inside("h"), say = inside("s");
            hear.c.send(frame(BIN, packet(0x82, be(1, 2) ~ str("t/" ~ at) ~ "\0")));
            rep.want(at ~ " SUBACK", hear.next, "\x82\x90\x03\x00\x01\x00");
            foreach (n; [1, 100, 120, 126, 1000, 65_500, 65_536, 200_000])
            {
                immutable p = packet(0x30, str("t/" ~ at) ~ "x".repeat(n).join);
                say.c.send(frame(BIN, p));
                rep.want(format("%s a message of %d", at, n), hear.said(p.length) == p, true);
            }
            immutable most = "p".repeat(125).join;
            say.c.send(frame(PING, most));
            rep.want(at ~ " the longest ping", say.next, "\x8A" ~ most);
            say.c.send(frame(PONG, "nobody asked") ~ frame(PING, ""));
            rep.want(at ~ " a pong is nothing", say.next, "\x8A");
        });

        part("refusals", {
            immutable ping = packet(0xC0, "");
            auto all = [tuple("not masked", frame(BIN, ping, 0x80, false), 1002), tuple("a reserved bit", frame(BIN, ping, 0xC0), 1002),
                    tuple("no such kind", frame(3, ping), 1002), tuple("a long ping", frame(PING, "p".repeat(126).join), 1002),
                    tuple("a very long ping", frame(PING, "p".repeat(70_000).join), 1002),
                    tuple("a ping in pieces", frame(PING, "p", 0), 1002), tuple("the rest of nothing", frame(CONT, ping), 1002),
                    tuple("a new one before the end", frame(BIN, ping[0 .. 1], 0) ~ frame(BIN, ping), 1002),
                    tuple("text", frame(TEXT, ping), 1003)];
            auto ws = all.length.iota.map!(i => inside(format("r%d", i))).array;
            foreach (i, x; all) // (each is heard for half a second more: all at once)
                try
                    ws[i].c.send(x[1]);
                catch (Exception) {}
            foreach (i, x; all)
            {
                rep.want(at ~ " " ~ x[0], ws[i].next, "\x88" ~ be(x[2], 2));
                rep.want(at ~ " " ~ x[0] ~ ", and then", ws[i].next, "");
            }
            auto w = inside("bye");
            w.c.send(frame(CLOSE, be(1000, 2) ~ "bye"));
            rep.want(at ~ " closing", [w.next, w.next], ["\x88" ~ be(1000, 2), ""]);
            w = inside("bye2");
            w.c.send(frame(CLOSE, ""));
            rep.want(at ~ " closing without a word", [w.next, w.next], ["\x88", ""]);
        });

        part("before the login", {
            // One that says it will send 60 MB is not listened to for long.
            immutable was = rss(srv.id);
            Ws[] all;
            immutable some = frame(BIN, "\x30" ~ len(60 << 20) ~ "z".repeat(60 << 20).join)[0 .. 24 << 20];
            foreach (_; 0 .. 4)
            {
                all ~= open();
                try
                    all[$ - 1].c.send(some);
                catch (Exception) {}
            }
            sleep(300.msecs);
            immutable now = rss(srv.id);
            rep.want(format("%s big frames of strangers (%d to %d MB)", at, was, now), now - was < 30, true);
        });

        part("the last words", {
            auto hear = new Mqtt(tcp, "hear-" ~ (tls ? "s" : "p"));
            hear.sub("will/#", 0);
            hear.sub("last/#", 0);
            sleep(200.msecs);
            // DISCONNECT and the close arrive together: it left well, and what it published counts.
            foreach (i; 0 .. 8)
            {
                auto w = inside(format("w%d", i), "will/well");
                w.c.send(frame(BIN, packet(0x30, str("last/word") ~ "x")) ~ frame(BIN, packet(0xE0, "")) ~ frame(CLOSE, be(1000, 2)));
                w.next;
            }
            auto w = inside("polite");
            w.c.send(frame(BIN, packet(0xE0, "")));
            rep.want(at ~ " after DISCONNECT", [w.next, w.next], ["\x88", ""]);
            w = inside("cut", "will/badly");
            w.c.send(frame(CLOSE, be(1001, 2)));
            hear.expect(9, 5.seconds);
            sleep(300.msecs);
            size_t count(string t) { return hear.got.filter!(x => x.topic == t).count; }
            rep.want(at ~ " last words", [count("last/word"), count("will/well"), count("will/badly")], [size_t(8), 0, 1]);
            hear.cut();
        });
    }

    // A session begun in one and gone on with in the other.
    if (!only.length || only == "session")
    try
    {
        auto w = new Ws(plain, false, ask, frame(BIN, hello("both", "", false)) ~ frame(BIN, packet(0x82, be(1, 2) ~ str("both/x") ~ "\x01")));
        rep.want(m ~ " a session begins", w.said(9), CONNACK[1 .. $] ~ "\x90\x03\x00\x01\x01");
        w.c.send(frame(CLOSE, be(1000, 2)));
        w.next;
        sleep(300.msecs);
        auto say = new Raw(tcp, 8.seconds);
        say.send(hello("say") ~ packet(0x32, str("both/x") ~ be(7, 2) ~ "1"));
        say.expect("\x20\x02\x00\x00\x40\x02\x00\x07");
        auto t = new Raw(tcp, 8.seconds);
        t.send(hello("both", "", false));
        t.expect("\x20\x02\x01\x00\x32\x0B" ~ str("both/x"), m ~ " on TCP");
        t.close();
        sleep(300.msecs);
        w = new Ws(safe, true, ask, frame(BIN, hello("both", "", false)));
        // (and what was not acknowledged comes again)
        immutable back = w.next;
        rep.want(m ~ " and back", back.startsWith("\x82\x20\x02\x01\x00"), true);
    }
    catch (Exception x)
        rep.fail(m ~ " one session, two ways: " ~ x.msg);
}

int run(Env e)
{
    immutable tcp = cast(ushort)(e.port + 20);
    return modes.each(e, "mqtt-ws", ALL, (Report rep, string m, ushort, Server srv) { mode(rep, m, srv, tcp, e.args.length > 1 ? e.args[1] : ""); },
        certificate(e.dir ~ "/tls") ~ ["--mqtt-port", tcp.to!string, "--mqtt-ws-port", (tcp + 1).to!string, "--mqtt-wss-port", (tcp + 2).to!string]);
}
