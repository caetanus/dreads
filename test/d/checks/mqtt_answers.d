/// 240 questions of MQTT 3.1.1 and 5, most of them wrong in some way, are answered as the specification
/// asks (see data/mqtt_answers.txt, with what mosquitto says); then shared subscriptions of 3.1.1 clients,
/// ids given by the server, and a QoS 2 message refused. [SHARDS,...], or =PORT to ask any server.
module checks.mqtt_answers;

import lib, raw, threads;
import eventcore.driver : IOMode;
import vibe.core.net : connectTCP, TCPConnection, WaitForDataStatus;

private string be(size_t x) { return [cast(char)(x >> 8), cast(char) x].idup; }
private string str(string s) { return be(s.length) ~ s; }
private string pkt(int head, string b) { assert(b.length < 128); return cast(char) head ~ [cast(char) b.length].idup ~ b; }
private string hello(string id, int v = 4, bool clean = true, string props = "\0")
{
    return pkt(0x10, str("MQTT") ~ [cast(char) v, cast(char)(clean ? 2 : 0)].idup ~ be(60) ~ (v == 5 ? props : "") ~ str(id));
}

private string hex(string s) { return format("%(%02x%)", cast(const(ubyte)[]) s); }

private struct Raw
{
    TCPConnection s;
    ubyte[] buf;

    this(ushort port)
    {
        s = connectTCP("127.0.0.1", port);
        s.tcpNoDelay = true;
    }

    void send(string x)
    {
        try
            s.write(cast(const(ubyte)[]) x);
        catch (Exception) // (it hung up)
        {
        }
    }

    /// The next packet (its first byte, and what follows the length); null when the connection is
    /// closed, "" when nothing comes for so long.
    string next(Duration most = 3.seconds)
    {
        for (;;)
        {
            size_t n, i = 1, shift;
            for (bool more = true; more && i < buf.length; i++, shift += 7)
            {
                n |= size_t(buf[i] & 127) << shift;
                more = buf[i] >= 128;
                if (!more && buf.length > i + n)
                {
                    auto r = cast(string) buf[0 .. 1].idup ~ cast(string) buf[i + 1 .. i + 1 + n].idup;
                    buf = buf[i + 1 + n .. $];
                    return r;
                }
            }
            ubyte[16_384] t = void;
            immutable w = s.waitForDataEx(most);
            if (w == WaitForDataStatus.timeout)
                return "";
            if (w == WaitForDataStatus.noMoreData)
                return null;
            try
                buf ~= t[0 .. s.read(t[], IOMode.once)];
            catch (Exception)
                return null;
        }
    }
}

private string show(string p)
{
    static immutable NAMES = ["0", "CONNECT", "CONNACK", "PUBLISH", "PUBACK", "PUBREC", "PUBREL", "PUBCOMP", "8", "SUBACK", "10",
        "UNSUBACK", "12", "PINGRESP", "DISCONNECT", "AUTH"];
    immutable type = p[0] >> 4;
    auto b = p[1 .. $];
    switch (type)
    {
    case 2: // (properties: the server's own limits)
        return "CONNACK " ~ hex(b[0 .. 2]);
    case 14:
        return "DISCONNECT " ~ hex(b[0 .. 1]);
    case 3:
        immutable q = p[0] >> 1 & 3, l = b[0] << 8 | b[1];
        return format("PUBLISH q%d%s%s %s %s", q, p[0] & 1 ? " retained" : "", p[0] & 8 ? " dup" : "", b[2 .. 2 + l], hex(b[2 + l + (q ? 2 : 0) .. $]));
    default:
        return NAMES[type] ~ (b.length ? " " ~ hex(b) : "");
    }
}

private enum LAST = "\xff\xff"; // the id of the packet sent after the question: with its answer all was answered

private string ask(ushort port, string name, string bytes)
{
    auto c = Raw(port);
    scope (exit)
    {
        c.send("\xe0\0");
        c.s.close();
        if (name.canFind("retain") || name.canFind("ra"))
            sleep(20.msecs); // (it gets to the other shards)
    }
    immutable v5 = name.startsWith("v5");
    string[] r;
    if (!name.canFind("connect:") && !name.canFind("connect props:") && !name.canFind("first is"))
    {
        c.send(hello("ask", v5 ? 5 : 4));
        c.next();
    }
    foreach (i, part; bytes.split(","))
    {
        if (i)
            sleep(50.msecs);
        c.send(cast(string) iota(part.length / 2).map!(k => part[2 * k .. 2 * k + 2].to!ubyte(16)).array.idup);
    }
    c.send(pkt(0xA2, LAST ~ (v5 ? "\0" : "") ~ str("none")));
    for (bool over;;)
    {
        auto p = c.next(over ? 40.msecs : 3.seconds);
        if (p is null)
        {
            r ~= "GONE";
            break;
        }
        if (p.length == 0)
        {
            if (!over)
                r ~= "(silence)";
            break;
        }
        if (p[0] >> 4 == 11 && p[1 .. 3] == LAST)
        {
            if (!r.canFind!(x => x.startsWith("SUBACK")))
                break;
            over = true; // (deliveries go another way: they may be later)
            continue;
        }
        r ~= show(p);
        if (r[$ - 1].startsWith("DISCONNECT"))
            break; // (it closes in a while)
    }
    return r.sort.join(" | ");
}

private void check(ushort port, Report rep, bool ours)
{
    foreach (l; import("mqtt_answers.txt").splitter("\n").filter!(l => l.length && l[0] != '#'))
    {
        auto f = l.split("\t");
        string got;
        try
            got = ask(port, f[0], f[1]);
        catch (Exception x)
            got = x.msg;
        auto want = ours && f.length > 3 ? f[3] : f[2];
        if (got != want && !(!ours && f.length > 3 && f[3] == got))
            rep.fail(format("%s:\n         %s\n       and not\n         %s", f[0], got, want));
    }
}

private string sub(string filter, int qos, bool v5 = false) { return pkt(0x82, be(1) ~ (v5 ? "\0" : "") ~ str(filter) ~ cast(char) qos); }

private void more(Server delegate() again, ushort port, Report rep)
{
    // three members of 3.1.1 in a group and one of 5, wherever they are: each message is for one
    Raw[] m;
    foreach (i; 0 .. 4)
    {
        m ~= Raw(port);
        m[i].send(hello(format("m%d", i), i == 3 ? 5 : 4));
        m[i].next();
        m[i].send(sub("$share/g/work/+", 0, i == 3));
        m[i].next();
    }
    sleep(100.msecs);
    Raw p, last;
    scope (exit)
        foreach (x; m ~ [p, last])
            if (x.s)
                x.s.close();
    p = Raw(port);
    p.send(hello("p"));
    p.next();
    foreach (i; 0 .. 200)
        p.send(pkt(0x30, str(format("work/%d", i)) ~ "x"));
    int[string] seen;
    int[4] each;
    foreach (i, ref c; m)
        for (string x; (x = c.next(300.msecs)).length;)
        {
            seen[x[3 .. 3 + x[2]]]++;
            each[i]++;
        }
    rep.want("messages for a group", format("%d, of them twice %d, for each member some: %s", seen.length, seen.byValue.count!(n => n > 1), each[].all!(n => n > 0)),
            "200, of them twice 0, for each member some: true");

    // the ids the server gives are of nobody else, after a restart too
    string id(bool clean)
    {
        auto c = Raw(port);
        c.send(hello("", 5, clean, "\x05\x11\0\0\x0e\x10"));
        auto a = c.next();
        immutable at = countUntil(cast(immutable(ubyte)[]) a, cast(immutable(ubyte)[]) "\x12\0");
        rep.want("a client without id: refused", a[2], 0);
        c.send(sub("kept", 1, true));
        c.next();
        c.send("\xe0\0");
        c.s.close();
        return at < 0 ? "" : a[at + 3 .. at + 3 + a[at + 2]];
    }

    auto ids = [id(true), id(false), id(true)];
    sleep(200.msecs);
    again();
    ids ~= [id(true), id(false), id(true)];
    rep.want("ids given", ids.filter!(x => x.length > 8).array.sort.uniq.walkLength, 6);
    foreach (x; ids)
    {
        auto c = Raw(port);
        c.send(hello(x, 5, false, "\x05\x11\0\0\0\x05"));
        rep.want("the session of " ~ x ~ " is still there", c.next()[1], 1);
        c.s.close();
    }

    // QoS 2 refused with a reason: it is over, and does not come again
    last = Raw(port);
    alias c = last;
    c.send(hello("no", 5));
    c.next();
    c.send(sub("two", 2, true));
    c.next();
    p.s.close();
    p = Raw(port);
    p.send(hello("p"));
    p.next();
    p.send(pkt(0x34, str("two") ~ be(5) ~ "x"));
    auto got = c.next();
    c.send(pkt(0x50, got[6 .. 8] ~ "\x87"));
    rep.want("after PUBREC with an error", c.next(150.msecs), "");
}

int run(Env e)
{
    if (e.args.length && e.args[0].startsWith("="))
    {
        auto rep = new Report;
        check(e.args[0][1 .. $].to!ushort, rep, false);
        return rep.end(e.args[0]);
    }
    bool ok = true;
    foreach (i, shards; e.args.length ? e.args[0].split(",") : e.withThreads("1", "4"))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/mqtt_answers%s", e.dir, shards), port, shards.spread ~ ["--mqtt-port", at.to!string, "--appendonly", "yes"]);
        scope (exit) s.stop();
        s.start(true).up;
        try
        {
            check(at, rep, true);
            ok &= rep.end(shards) == 0;
            rep = new Report;
            more({ s.stop(); s.start(); s.up; sleep(300.msecs); return s; }, at, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(shards ~ " groups, ids, refused") == 0;
    }
    return !ok;
}
