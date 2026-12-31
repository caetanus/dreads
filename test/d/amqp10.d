/// A small AMQP 1.0 client for the checks: one takes deliveries, and accepts, rejects or releases
/// them when told to; one sends and waits until all is accepted.
module amqp10;

import lib;
import eventcore.driver : IOMode;
import std.utf : byCodeUnit;
import std.exception : enforce;
import vibe.core.net : connectTCP, TCPConnection, WaitForDataStatus;

/// What becomes of a delivery.
enum Outcome : char
{
    accepted = '\x24',
    rejected = '\x25',
    released = '\x26'
}

private enum : string
{
    NULL = "\x40",
    TRUE = "\x41",
    FALSE = "\x42",
    EMPTY = "\x45" // list
}

private string be32(size_t x) { return [cast(char)(x >> 24), cast(char)(x >> 16), cast(char)(x >> 8), cast(char) x].idup; }
private string uint_(size_t x) { return "\x70" ~ be32(x); }
private string text(string s) { return "\xA1" ~ cast(char) s.length ~ s; }
private string symbol(string s) { return "\xA3" ~ cast(char) s.length ~ s; }
private string binary(string s) { return "\xA0" ~ cast(char) s.length ~ s; }

/// A list of a described type (a performative, a source...).
private string list(char code, string[] fields...)
{
    immutable all = fields.join;
    return "\0\x53" ~ code ~ "\xD0" ~ be32(4 + all.length) ~ be32(fields.length) ~ all;
}

private string map(string key, ubyte value)
{
    immutable all = symbol(key) ~ "\x50" ~ cast(char) value;
    return "\xC1" ~ cast(char)(1 + all.length) ~ "\2" ~ all;
}

/// A connection with one session, for one link.
abstract class Link
{
    private TCPConnection sock;
    private ubyte[] buf;

    private this(ushort port, string user = "guest", string pass = "guest")
    {
        sock = connectTCP("127.0.0.1", port);
        sock.tcpNoDelay = true;
        write("AMQP\3\1\0\0");
        take(8);
        frame(); // mechanisms
        send(list('\x41', symbol("PLAIN"), binary("\0" ~ user ~ "\0" ~ pass)), 1);
        enforce(frame().startsWith("\0\x53\x44"), "AMQP 1.0: no outcome of the login");
        write("AMQP\0\1\0\0");
        take(8);
        send(list('\x10', text("check"), NULL, uint_(1 << 20), "\x60\x03\xFF", uint_(0))); // open
        until('\x10');
        send(list('\x11', NULL, uint_(0), uint_(2048), uint_(2048))); // begin
        until('\x11');
    }

    void cut() { sock.close(); }

    private static uint number(string p, ref size_t at)
    {
        immutable kind = p[at++];
        if (kind == 0x43)
            return 0;
        enforce(kind == 0x52 || kind == 0x70, format("AMQP 1.0: %02x is no uint", kind));
        uint x;
        foreach (_; 0 .. kind == 0x52 ? 1 : 4)
            x = x << 8 | p[at++];
        return x;
    }

    private void write(string s) { sock.write(cast(const(ubyte)[]) s); }

    private static string framed(string performative, char type = 0) { return be32(8 + performative.length) ~ "\2" ~ type ~ "\0\0" ~ performative; }

    private void send(string performative, char type = 0) { write(framed(performative, type)); }

    private string take(size_t n)
    {
        while (buf.length < n)
        {
            enforce(sock.waitForDataEx(5.seconds) == WaitForDataStatus.dataAvailable, "AMQP 1.0: nothing comes");
            ubyte[4096] t = void;
            buf ~= t[0 .. sock.read(t[], IOMode.once)];
        }
        auto r = cast(string) buf[0 .. n].idup;
        buf = buf[n .. $];
        return r;
    }

    private string frame()
    {
        auto h = take(8);
        immutable size = h[0] << 24 | h[1] << 16 | h[2] << 8 | h[3];
        return take(size - 8)[h[4] * 4 - 8 .. $];
    }

    /// The next frame with that performative.
    private string until(char code)
    {
        for (;;)
        {
            auto p = frame();
            if (p.length > 2 && p[2] == code)
                return p;
            enforce(p.length < 3 || p[2] < 0x16, format("AMQP 1.0: closed: %s", cut(p)));
        }
    }

    private static string cut(string p) { return p.byCodeUnit.filter!(c => c >= ' ' && c < 127).to!string; }
}

/// One that receives.
final class Receiver : Link
{
    uint[] ids; /// the deliveries that came

    this(ushort port, string queue, uint credit, ubyte priority = 0, string user = "guest", string pass = "guest")
    {
        super(port, user, pass);
        send(list('\x12', text("link"), uint_(0), TRUE, NULL, NULL, list('\x28', text(queue)), NULL,
                NULL, NULL, uint_(0), NULL, NULL, NULL, map("rabbitmq:priority", priority))); // attach
        until('\x12');
        send(list('\x13', uint_(0), uint_(2048), uint_(0), uint_(2048), uint_(0), uint_(0), uint_(credit))); // flow
    }

    /// Wait until the server has said that it knows of our credit (while nothing is on its way to us).
    void ready(uint credit)
    {
        send(list('\x13', uint_(0), uint_(2048), uint_(0), uint_(2048), uint_(0), uint_(cast(uint) ids.length), uint_(credit),
                NULL, FALSE, TRUE)); // flow, to be answered
        until('\x13');
    }

    /// ditto, without an answer
    void credit(uint credit)
    {
        send(list('\x13', uint_(0), uint_(2048), uint_(0), uint_(2048), uint_(0), uint_(cast(uint) ids.length), uint_(credit)));
    }

    /// Wait for one more.
    void next()
    {
        auto p = until('\x14'); // transfer: a list that starts with the handle and the delivery's number
        size_t at = p[3] == 0xD0 ? 12 : 6;
        number(p, at);
        ids ~= number(p, at);
    }

    /// Settle those from `first` to `last` of `ids`.
    void settle(size_t first, size_t last, Outcome o)
    {
        send(list('\x15', TRUE, uint_(ids[first]), uint_(ids[last]), TRUE, "\0\x53" ~ cast(char) o ~ EMPTY));
    }

    /// End the link, or the session, and wait until the server has.
    void detach()
    {
        send(list('\x16', uint_(0), TRUE));
        until('\x16');
    }

    /// ditto
    void end()
    {
        send(list('\x17'));
        until('\x17');
    }
}

/// One that sends.
final class Sender : Link
{
    private uint sent;

    this(ushort port, string queue, string user = "guest", string pass = "guest")
    {
        super(port, user, pass);
        send(list('\x12', text("link"), uint_(0), FALSE, NULL, NULL, list('\x28'), list('\x29', text(queue)),
                NULL, NULL, uint_(0))); // attach
        until('\x13'); // (there is credit)
    }

    /// Send these, and wait until the server has said of each that it has it.
    void confirmed(string[] bodies)
    {
        string all;
        foreach (b; bodies)
            all ~= framed(list('\x14', uint_(0), uint_(sent++), binary("t"), uint_(0), FALSE) ~ "\0\x53\x75" ~ binary(b));
        write(all);
        for (uint left = cast(uint) bodies.length; left;)
        {
            auto p = until('\x15'); // disposition: role, first, last, settled, state
            size_t at = p[3] == 0xD0 ? 13 : 7;
            immutable first = number(p, at), last = number(p, at);
            enforce(p[at + 1 .. $].startsWith("\0\x53\x24"), "AMQP 1.0: not accepted");
            left -= last - first + 1;
        }
    }

    /// Send one; the state the server gives it ('\x24' accepted, '\x25' rejected, '\x26' released) and what it says of it.
    string outcome(string body_)
    {
        write(framed(list('\x14', uint_(0), uint_(sent++), binary("t"), uint_(0), FALSE) ~ "\0\x53\x75" ~ binary(body_)));
        auto p = until('\x15');
        size_t at = p[3] == 0xD0 ? 13 : 7;
        number(p, at);
        if (p[at] == '\x40') // (no last: the one)
            at++;
        else
            number(p, at);
        return p[at + 3 .. $];
    }
}

/// One that declares by way of the management node.
final class Manager : Link
{
    private uint asked;

    this(ushort port, string user = "guest", string pass = "guest")
    {
        super(port, user, pass);
        foreach (n, receives; [FALSE, TRUE])
            send(list('\x12', text("manage"), uint_(n), receives, NULL, NULL, list('\x28', text("/management")),
                    list('\x29', text("/management")), NULL, NULL, uint_(0), NULL, NULL, NULL,
                    "\xC1" ~ cast(char)(1 + 8 + 1) ~ "\2" ~ symbol("paired") ~ TRUE)); // attach
        until('\x12');
        until('\x12');
        send(list('\x13', uint_(0), uint_(2048), uint_(0), uint_(2048), uint_(1), uint_(0), uint_(1_000_000))); // flow
    }

    /// Delete, or look at, what is at this path; the status the server answers.
    string ask(string method, string path) { return ask(method, path, "\x40"); }

    string bind(string source, string queue)
    {
        return ask("POST", "/bindings", fields(text("source"), text(source), text("binding_key"), text("k"), text("destination_queue"), text(queue),
                text("arguments"), fields()));
    }

    /// The status the server answers.
    private string ask(string method, string path, string body_)
    {
        send(list('\x14', uint_(0), uint_(asked), binary(be32(asked)), uint_(0), TRUE) ~ list('\x73', text("n" ~ asked.to!string), NULL,
                text(path), text(method), text("$me")) ~ "\0\x53\x77" ~ body_);
        asked++;
        auto p = until('\x14');
        auto b = cast(immutable(ubyte)[]) p;
        immutable at = b.countUntil(cast(immutable(ubyte)[]) "\0\x53\x73");
        enforce(at >= 0, "AMQP 1.0: an answer without properties");
        foreach (code; ["200", "201", "204", "400", "403", "404", "409"])
            if (b[at .. $].canFind(cast(immutable(ubyte)[]) text(code)))
                return code;
        throw new Exception("AMQP 1.0: what answer is this? " ~ cut(p));
    }

    private static string fields(string[] f...)
    {
        immutable all = f.join;
        return "\xD1" ~ be32(4 + all.length) ~ be32(f.length) ~ all;
    }

    /// Declare a queue; was it taken?
    bool queue(string name, bool durable, bool exclusive, long maxLength = -1)
    {
        immutable r = ask("PUT", "/queues/" ~ name, fields(text("durable"), durable ? TRUE : FALSE, text("exclusive"),
                exclusive ? TRUE : FALSE, text("arguments"), maxLength < 0 ? fields() : fields(text("x-max-length"),
                "\x80\0\0\0\0" ~ be32(cast(size_t) maxLength))));
        return r == "200" || r == "201";
    }

    /// ditto, an exchange
    bool exchange(string name, string type)
    {
        return ask("PUT", "/exchanges/" ~ name, fields(text("type"), text(type), text("durable"), TRUE)) == "204";
    }
}
