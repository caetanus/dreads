/// 315 questions of AMQP 1.0, most of them wrong in some way, are answered as RabbitMQ 4 answers them
/// or as data/amqp10_answers.txt says why not; then what is kept when the server starts again, and that
/// consumers that go at once are not counted for ever. [SHARDS,...], or =PORT to print what a server says.
module checks.amqp10_answers;

import raw : spread;
import lib, amqp;
import core.time : MonoTime;
import eventcore.driver : IOMode;
import std.range : chunks, retro;
import std.stdio : writeln;
import vibe.core.net : connectTCP, TCPConnection, WaitForDataStatus;

private string be(size_t x, int n) { return iota(n).retro.map!(i => cast(char)(x >> 8 * i)).array.idup; }

/// A value of AMQP 1.0 as text; what was read is cut off.
private string value(ref string b)
{
    string take(size_t n) { auto r = b[0 .. n]; b = b[n .. $]; return r; }
    size_t num(size_t n) { size_t x; foreach (c; take(n)) x = x << 8 | c; return x; }
    immutable c = num(1);
    switch (c)
    {
    case 0: auto code = value(b); return format("(%s)%s", code, value(b));
    case 0x40: return "-";
    case 0x41: return "T";
    case 0x42: return "F";
    case 0x43, 0x44: return "0";
    case 0x45: return "[]";
    case 0x56: return num(1) ? "T" : "F";
    case 0x50, 0x52, 0x53: return num(1).to!string;
    case 0x51, 0x54, 0x55: return (cast(byte) num(1)).to!string;
    case 0x60: return num(2).to!string;
    case 0x61: return (cast(short) num(2)).to!string;
    case 0x70: return num(4).to!string;
    case 0x71: return (cast(int) num(4)).to!string;
    case 0x80, 0x81, 0x83: return (cast(long) num(8)).to!string;
    case 0x72, 0x82, 0x98: return "x" ~ hex(take(c == 0x72 ? 4 : c == 0x82 ? 8 : 16));
    default:
    }
    immutable wide = c >> 4 & 1 ? 4 : 1;
    auto all = take(num(wide));
    switch (c & 0xEF)
    {
    case 0xA0: return "x" ~ (all.length > 40 ? format("(%d bytes)", all.length) : hex(all));
    case 0xA1: return "'" ~ all ~ "'";
    case 0xA3: return ":" ~ all;
    case 0xC0, 0xC1:
        size_t n;
        foreach (x; all[0 .. wide])
            n = n << 8 | x;
        all = all[wide .. $];
        auto items = iota(n).map!(_ => value(all)).array;
        while (c & 1 ? false : items.length && items[$ - 1] == "-")
            items.length--;
        if (c & 1)
            items = items.chunks(2).map!(p => p.join(": ")).filter!(p => !p.startsWith("'leader'") && !p.startsWith("'replicas'")).array.sort.array;
        return (c & 1 ? "{" : "[") ~ items.join(", ") ~ (c & 1 ? "}" : "]");
    default: return "array";
    }
}

private string unhex(string s) { return cast(string) iota(s.length / 2).map!(k => s[2 * k .. 2 * k + 2].to!ubyte(16)).array.idup; }
private string hex(string s) { return format("%(%02x%)", cast(const(ubyte)[]) s); }

/// What a frame says, a line for each thing.
/// `piece`: what came of a message in several frames.
private string[] show(string f, ref string piece)
{
    immutable type = f[5], channel = f[6] << 8 | f[7];
    auto b = f[4 * f[4] .. $];
    if (b.length == 0)
        return null;
    // (a list of its fields, each as text)
    immutable code = b[2];
    b = b[3 .. $];
    string[] v;
    if (b[0] == 0x45)
        b = b[1 .. $];
    else
    {
        immutable w = b[0] == 0xD0 ? 4 : 1;
        size_t n;
        foreach (x; b[1 + w .. 1 + 2 * w])
            n = n << 8 | x;
        b = b[1 + 2 * w .. $];
        foreach (_; 0 .. n)
            v ~= value(b);
    }
    string at(size_t i) { return i < v.length ? v[i] : "-"; }
    string yes(size_t i) { return at(i) == "T" ? "yes" : "no"; }
    static string first(string s) // the address of a source or target, the condition of an error
    {
        auto p = s.findSplitAfter("[")[1];
        p = p[0 .. p.length - p.find!(c => c == ',' || c == ']').length];
        return s == "-" || p == "" || p == "-" ? "" : " " ~ p;
    }

    string p = channel ? format("[%d] ", channel) : "";
    if (type == 1)
        return [code == 0x40 ? "mechanisms" : "login " ~ at(0)];
    switch (code)
    {
    case 0x10: return ["open"];
    case 0x11: return [p ~ "begin for " ~ at(0)];
    case 0x12: return [format("%sattach %s h%s %s modes %s %s from%s to%s", p, at(0), at(1), yes(2) == "yes" ? "receiver" : "sender", at(3), at(4), first(at(5)), yes(2) == "yes" ? first(at(6)) : "")]; // (its own target is only an echo)
    case 0x13:
        return [at(4) == "-" ? p ~ "flow" : format("%sflow h%s count %s credit %s available %s drain %s", p, at(4), at(5), at(6).length > 1 || at(6) > "1" ? "some" : at(6), at(7), yes(8))];
    case 0x14:
        immutable whole = piece.length == 0 && at(5) != "T";
        piece ~= b;
        if (!whole)
        {
            // (all but the id is the same for every server)
            if (f.length > 512)
                return [format("a frame of %d bytes", f.length)];
            if (at(5) == "T")
                return null;
        }
        string r = whole ? format("%stransfer h%s %s settled %s", p, at(0), at(1), yes(4)) : "in pieces:";
        while (piece.length)
            r ~= " " ~ value(piece);
        return [r];
    case 0x15:
        string[] r;
        immutable from = at(1).to!uint, to = at(2) == "-" ? from : at(2).to!uint;
        foreach (id; from .. to + 1)
            r ~= format("%s%s %d settled %s %s", p, yes(0) == "yes" ? "sent" : "received", id, yes(3),
                    at(4).startsWith("(37)[(29)") ? "(37)" ~ first(at(4)[4 .. $].findSplitAfter("(29)")[1]) : at(4));
        return r;
    case 0x16: return [format("%sdetach h%s closed %s%s", p, at(0), yes(1), first(at(2)))];
    case 0x17: return [p ~ "end" ~ first(at(0))];
    case 0x18: return ["close" ~ first(at(0))];
    default: return [format("%02x", code)];
    }
}

private enum LAST = "\0\0\0\0\2\0\0\x09\0\x53\x11\xD0\0\0\0\x10\0\0\0\4\x40\x43\x70\0\0\1\0\x70\0\0\1\0"; // begin, on channel 9

/// Send, wait where there is a comma, and take what comes until it is `want`, or nothing more does.
private string ask(ushort port, string bytes, string want, scope string delegate() after)
{
    auto s = connectTCP("127.0.0.1", port);
    s.tcpNoDelay = true;
    scope (exit)
        s.close();
    void send(string x)
    {
        try
            s.write(cast(const(ubyte)[]) x);
        catch (Exception) // (it hung up)
        {
        }
    }

    string buf, piece;
    bool gone;
    /// Takes what has come, or comes in `time`.
    WaitForDataStatus take(Duration time)
    {
        auto w = s.waitForDataEx(time);
        if (w == WaitForDataStatus.timeout)
            return w;
        ubyte[8192] t = void;
        try
        {
            immutable n = w == WaitForDataStatus.dataAvailable ? s.read(t[], IOMode.once) : 0;
            gone = n == 0;
            buf ~= cast(string) t[0 .. n];
        }
        catch (Exception)
            gone = true;
        return w;
    }

    enum FLOW = "005313", DISPOSITION = "005315", TRANSFER = "\0\x53\x14";
    bool asked;
    foreach (i, part; bytes.split(","))
    {
        if (i)
            sleep(40.msecs);
        // (what is said of a message has to follow it: a busy machine takes longer to bring it)
        if (asked && part.canFind(DISPOSITION) && want.canFind("transfer h"))
            for (immutable t = MonoTime.currTime; !gone && !buf.canFind(TRANSFER) && MonoTime.currTime - t < 1.seconds;)
                take(100.msecs);
        send(unhex(part));
        asked |= part.canFind(FLOW);
    }
    immutable last = LAST[0 .. 3] ~ cast(char) LAST.length ~ LAST[4 .. $];
    send(last);
    string[] r;
    bool answered;
    string all() { return r.dup.sort.join(" | "); }
    immutable t0 = MonoTime.currTime;
    while (!gone && MonoTime.currTime - t0 < 3.seconds) // (it may send empty frames for ever)
    {
        while (buf.length >= 8)
        {
            if (buf.startsWith("AMQP"))
            {
                r ~= "AMQP" ~ hex(buf[4 .. 8]);
                buf = buf[8 .. $];
                continue;
            }
            immutable n = buf[0] << 24 | buf[1] << 16 | buf[2] << 8 | buf[3];
            if (n < 8 || n > buf.length)
                break;
            foreach (x; show(buf[0 .. n], piece))
                if (x == "[9] begin for 9")
                    answered = true;
                else
                    r ~= x;
            buf = buf[n .. $];
        }
        if (r.length && r[$ - 1].startsWith("close"))
            break; // (it hangs up in a while)
        immutable done = want !is null && all == want.findSplitBefore(" // ")[0];
        if (take(done ? 10.msecs : want is null ? 200.msecs : 1500.msecs) == WaitForDataStatus.timeout)
            break;
    }
    if (gone)
        r ~= "~GONE";
    string x;
    if (after !is null)
        for (;;)
        {
            x = " // " ~ after();
            if (want is null || want.endsWith(x) || MonoTime.currTime - t0 > 4.seconds)
                break;
            sleep(5.msecs);
        }
    return all ~ x;
}

private Amqp prepare(ushort port)
{
    auto c = new Amqp(port);
    c.queue("q");
    c.queue("d");
    c.queue("dl", Decl(true, false, false, false, false, ["x-dead-letter-exchange": Val(""), "x-dead-letter-routing-key": Val("d")]));
    c.queue("ex", Decl(false, true));
    c.queue("one", Decl(true, false, false, false, false, ["x-max-length": Val(1), "x-overflow": Val("reject-publish")]));
    c.queue("a b/c");
    c.queue("qq", Decl(true, false, false, false, false, ["x-queue-type": Val("quorum")]));
    c.queue("st", Decl(true, false, false, false, false, ["x-queue-type": Val("stream")]));
    c.exchange("ax", "direct");
    c.bind("q", "ax", "k");
    c.exchange("ix", "fanout", Decl(false, false, false, false, true));
    c.exchange("hx", "headers", Decl(false));
    c.bind("q", "hx", "", ["a": Val("1")]);
    return c;
}

/// `rep` null: print the answers.
private void check(ushort port, Report rep)
{
    auto c = prepare(port);
    scope (exit)
        c.cut();
    int wrong;
    foreach (l; import("amqp10_answers.txt").splitter("\n").filter!(l => l.length && l[0] != '#'))
    {
        auto f = l.split("\t");
        foreach (q; ["q", "d", "dl", "one", "qq"])
            c.purge(q);
        if (f[1] != "-")
        {
            foreach (i; 0 .. f[1].split(" ")[0].to!int)
                c.post("", f[1].split(" ")[1], format("m%d", i));
            c.sync();
        }
        string after() { return f[2].split(" ").map!(q => format("%s:%d", q, c.queue(q, Decl(true, false, false, true)))).join(" "); }

        string got, want = rep is null ? null : f[$ - 1];
        try
            got = ask(port, f[3], want, f[2] == "-" ? null : &after);
        catch (Exception x)
            got = "?? " ~ x.msg;
        if (got.canFind("transfer") || got.canFind("in pieces"))
        {
            // what the client leaves gets back to its queue, once the server knows that it left
            sleep(30.msecs);
            foreach (q; ["q", "d", "dl", "one", "qq"])
                eventually(() { c.queue(q, Decl(true, false, false, true)); return c.consumers == 0; }, 3.seconds, 5.msecs);
        }
        if (rep is null)
            writeln(f[0], "\t", got);
        else if (got != want && ++wrong > 10)
            return rep.fail("... and it was asked no more");
        else if (got != want)
            rep.fail(format("%s:\n         %s\n       and not\n         %s", f[0], got, want));
    }
}

private string bytesOf(string question)
{
    return import("amqp10_answers.txt").splitter("\n").find!(l => l.startsWith(question ~ "\t")).front.split("\t")[3];
}

private void more(Server s, ushort port, Report rep)
{
    // a consumer whose session is over before it has begun
    foreach (_; 0 .. 20)
    {
        auto s1 = connectTCP("127.0.0.1", port);
        s1.write(cast(const(ubyte)[]) unhex(bytesOf("send: on a receiver")));
        sleep(10.msecs);
        s1.close();
    }
    string got;
    foreach (_; 0 .. 50)
    {
        got = ask(port, bytesOf("mgmt: GET /queues/q"), null, null).findSplitAfter("'consumer_count': ")[1].until(",").to!string;
        if (got == "0")
            break;
    }
    rep.want("consumers of q, all gone", got, "0");

    // what was declared here is durable, unless it says no
    auto c = new Amqp(port);
    c.post("", "m2", "kept");
    c.sync();
    c.cut();
    sleep(100.msecs);
    s.stop();
    s.start();
    s.up;
    sleep(300.msecs);
    c = new Amqp(port);
    scope (exit) c.cut();
    foreach (q; ["m2", "m5"])
        rep.want("there after a restart: " ~ q, c.has(q), true);
    Msg m;
    rep.want("its message too", c.has("m2") && c.get("m2", m) ? m.body_ : "none", "kept");
}

int run(Env e)
{
    if (e.args.length && e.args[0].startsWith("="))
    {
        check(e.args[0][1 .. $].to!ushort, null);
        return 0;
    }
    bool ok = true;
    foreach (i, shards; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), at = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/amqp10_answers%s", e.dir, shards), port, spread(shards) ~ ["--amqp-port", at.to!string, "--appendonly", "yes"]);
        scope (exit) s.stop();
        s.start(true).up;
        try
        {
            check(at, rep);
            more(s, at, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(shards) == 0;
    }
    return !ok;
}
