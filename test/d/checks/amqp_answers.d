/// Two hundred questions of AMQP 0-9-1, most of them wrong in some way, are answered as RabbitMQ does:
/// codes, texts, and what is closed (see data/amqp_answers.txt). [SHARDS,...], or =PORT to ask any server.
module checks.amqp_answers;

import raw : spread;
import lib;
import eventcore.driver : IOMode;
import std.conv : parse;
import vibe.core.net : connectTCP, TCPConnection, WaitForDataStatus;

private enum LAST = 2046; // the channel opened after the question: when it is, all was answered

private string be(ulong x, int bytes)
{
    string r;
    foreach_reverse (i; 0 .. bytes)
        r ~= cast(char)(x >> 8 * i);
    return r;
}

private ulong num(string s)
{
    ulong r;
    foreach (ubyte b; cast(const(ubyte)[]) s)
        r = r << 8 | b;
    return r;
}

private string frame(int type, int channel, string payload) { return cast(char) type ~ be(channel, 2) ~ be(payload.length, 4) ~ payload ~ "\xCE"; }
private string method(int channel, int cls, int mth, string args = "") { return frame(1, channel, be(cls, 2) ~ be(mth, 2) ~ args); }

private struct Raw
{
    TCPConnection s;
    ubyte[] buf;

    this(ushort port)
    {
        s = connectTCP("127.0.0.1", port);
        s.tcpNoDelay = true;
        send("AMQP\0\0\x09\x01");
        next();
        send(method(0, 10, 11, be(0, 4) ~ "\x05PLAIN" ~ be(12, 4) ~ "\0guest\0guest" ~ "\x05en_US"));
        next();
        send(method(0, 10, 31, be(2047, 2) ~ be(131_072, 4) ~ be(0, 2)) ~ method(0, 10, 40, "\x01/\0\0"));
        next();
        foreach (ch; 1 .. 4) // (the first questions use more than one; the others only the first)
            channels ~= method(ch, 20, 10, "\0");
    }

    string[] channels;

    void open(size_t n)
    {
        send(channels[0 .. n].join);
        foreach (_; 0 .. n)
            next();
    }

    void send(string x) { s.write(cast(const(ubyte)[]) x); }

    /// The next frame, null when the connection is closed.
    string next()
    {
        for (;;)
        {
            if (buf.length >= 7)
            {
                immutable n = 8 + num(cast(string) buf[3 .. 7].idup);
                if (buf.length >= n)
                {
                    auto r = cast(string) buf[0 .. n].idup;
                    buf = buf[n .. $];
                    if (r[0] != 8)
                        return r;
                    continue;
                }
            }
            ubyte[16_384] t = void;
            immutable w = s.waitForDataEx(3.seconds);
            if (w == WaitForDataStatus.timeout)
                throw new Exception("no answer");
            if (w == WaitForDataStatus.noMoreData)
                return null;
            try
                buf ~= t[0 .. s.read(t[], IOMode.once)];
            catch (Exception)
                return null;
        }
    }
}

private immutable string[int] NAMES;

shared static this()
{
    NAMES = [
        10 << 16 | 50: "conn.close", 10 << 16 | 51: "conn.close-ok", 20 << 16 | 40: "ch.close", 20 << 16 | 41: "ch.close-ok",
        20 << 16 | 11: "ch.open-ok", 20 << 16 | 21: "flow-ok", 40 << 16 | 11: "ex.declare-ok", 40 << 16 | 21: "ex.delete-ok",
        40 << 16 | 31: "ex.bind-ok", 40 << 16 | 51: "ex.unbind-ok", 50 << 16 | 11: "q.declare-ok", 50 << 16 | 21: "q.bind-ok",
        50 << 16 | 31: "purge-ok", 50 << 16 | 41: "q.delete-ok", 50 << 16 | 51: "q.unbind-ok", 60 << 16 | 11: "qos-ok",
        60 << 16 | 21: "consume-ok", 60 << 16 | 30: "cancel", 60 << 16 | 31: "cancel-ok", 60 << 16 | 50: "return",
        60 << 16 | 60: "deliver", 60 << 16 | 71: "get-ok", 60 << 16 | 72: "get-empty", 60 << 16 | 80: "ack", 60 << 16 | 120: "nack",
        60 << 16 | 111: "recover-ok", 85 << 16 | 11: "select-ok", 90 << 16 | 11: "tx.select-ok", 90 << 16 | 21: "tx.commit-ok",
        90 << 16 | 31: "tx.rollback-ok",
    ];
}

/// A frame as text.
private string show(string f)
{
    auto p = f[7 .. $ - 1];
    if (f[0] == 2)
        return "header";
    if (f[0] == 3)
        return "body:" ~ p;
    immutable cls = cast(int) num(p[0 .. 2]), mth = cast(int) num(p[2 .. 4]);
    auto a = p[4 .. $];
    auto name = NAMES.get(cls << 16 | mth, format("(%d, %d)", cls, mth));
    size_t str(size_t at) { return at + 1 + a[at]; } // the end of the short string there
    switch (name)
    {
    case "conn.close", "ch.close":
        immutable e = str(2);
        return format("%s %d %s ((%d, %d))", name, num(a[0 .. 2]), a[3 .. e], num(a[e .. e + 2]), num(a[e + 2 .. e + 4]));
    case "ack", "nack":
        return format("%s %d %d", name, num(a[0 .. 8]), a[8]);
    case "return":
        return format("return %d %s", num(a[0 .. 2]), a[3 .. str(2)]);
    case "deliver":
        immutable e = str(0);
        return format("deliver %d again=%d", num(a[e .. e + 8]), a[e + 8]);
    case "get-ok":
        return format("get-ok %d again=%d left=%d", num(a[0 .. 8]), a[8], num(a[$ - 4 .. $]));
    case "q.declare-ok":
        immutable e = str(0);
        return format("%s (%d, %d)", name, num(a[e .. e + 4]), num(a[e + 4 .. e + 8]));
    case "purge-ok", "q.delete-ok":
        return format("%s %d", name, num(a[0 .. 4]));
    case "consume-ok", "cancel-ok":
        return name ~ " " ~ (a[1 .. $].startsWith("amq.ctag") ? "(made)" : a[1 .. $]);
    default:
        return name;
    }
}

private void question(ref Raw c, string hex)
{
    foreach (i, part; hex.split(","))
    {
        if (i)
            sleep(100.msecs);
        string b;
        foreach (k; 0 .. part.length / 2)
            b ~= cast(char) part[2 * k .. 2 * k + 2].to!ubyte(16);
        c.send(b);
    }
}

private string ask(ushort port, string hex, bool ours)
{
    auto c = Raw(port);
    string[] r;
    scope (exit)
    {
        c.s.close();
        if (r.canFind!(x => x.startsWith("consume-ok")))
            sleep(30.msecs); // (its consumer leaves, too)
    }
    c.open(1);
    try
    {
        c.question(hex);
        if (!ours)
            sleep(300.msecs); // (RabbitMQ's channels do not wait for one another)
        c.send(method(LAST, 20, 10, "\0"));
    }
    catch (Exception) // (it hung up)
    {
    }
    for (;;)
    {
        auto f = c.next();
        if (f is null)
            return (r.length && r[$ - 1].startsWith("conn.close ") ? r : r ~ "GONE").join(" | ");
        if (num(f[1 .. 3]) == LAST)
        {
            // What it holds goes back before the next question: a channel that is closed has given
            // back when the server says so, a connection that is cut off some time after.
            if (!r.canFind("ch.close-ok"))
                c.send(r.canFind!(x => x.startsWith("ch.close ")) ? method(1, 20, 41) : method(1, 20, 40, "\0\0\0\0\0\0\0"));
            c.send(method(LAST - 1, 20, 10, "\0"));
            for (auto g = c.next(); g !is null && num(g[1 .. 3]) != LAST - 1; g = c.next())
            {
            }
            return r.join(" | ");
        }
        r ~= show(f);
        if (r[$ - 1].startsWith("conn.close "))
            c.send(method(0, 10, 51)); // (and it is closed, with nothing more to come)
    }
}

private void check(ushort port, Report rep, bool ours)
{
    Raw[] held;
    foreach (l; import("amqp_answers.txt").splitter("\n").filter!(l => l.length && l[0] != '#'))
    {
        auto f = l.split("\t");
        switch (f[0])
        {
        case "*setup", "*hold":
            auto c = Raw(port);
            c.open(3);
            c.question(f[1]);
            sleep(200.msecs);
            if (f[0] == "*hold")
                held ~= c;
            else
                c.s.close();
            break;
        case "*close":
            foreach (ref c; held)
                c.s.close();
            break;
        default:
            string got;
            try
                got = ask(port, f[1], ours);
            catch (Exception x)
                got = x.msg;
            auto want = !ours || f.length < 4 ? f[2] : f[3] == "(nothing)" ? "" : f[3];
            if (got != want && !(!ours && f.length > 3 && f[3] == got)) // (4.3 answers some as we do)
                rep.fail(format("%s:\n         %s\n       and not\n         %s", f[0], got, want));
        }
    }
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
    foreach (i, shards; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/amqp_answers%s", e.dir, shards), port, spread(shards) ~ ["--amqp-port", at.to!string]);
        scope (exit) s.stop();
        s.start(true).up;
        try
            check(at, rep, true);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(shards) == 0;
    }
    return !ok;
}
