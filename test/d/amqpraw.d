/// AMQP 0-9-1 with several channels on one connection, for what the client in amqp.d has no
/// words for: methods are given as they go over the wire.
module amqpraw;

import lib, wire;
import std.exception : enforce;

/// A delivery to a consumer.
struct Delivery
{
    int channel;
    ulong tag;
    string body_;
}

string shortStr(string s) { return cast(char) s.length ~ s; }

/// A table with one field that is true.
string yes(string name) { return be(name.length + 3, 4) ~ shortStr(name) ~ "t\x01"; }

final class AmqpRaw
{
    Delivery[] got; /// what came, on any channel
    private Wire w;

    /// Connect and open channels 1 .. `channels`.
    this(ushort port, int channels = 1)
    {
        w = new Wire(port);
        w.write("AMQP\0\0\x09\x01");
        wait(0, 10, 10);
        method(0, 10, 11, be(0, 4) ~ shortStr("PLAIN") ~ be(12, 4) ~ "\0guest\0guest" ~ shortStr("en_US"));
        auto tune = wait(0, 10, 30);
        method(0, 10, 31, tune[0 .. 6] ~ be(0, 2));
        call(0, 10, 40, shortStr("/") ~ "\0\0", 41);
        foreach (c; 1 .. channels + 1)
            call(c, 20, 10, "\0", 11);
    }

    private void send(int type, int channel, string s) { w.write(cast(char) type ~ be(channel, 2) ~ be(s.length, 4) ~ s ~ "\xCE"); }

    void method(int channel, int cls, int m, string args) { send(1, channel, be(cls, 2) ~ be(m, 2) ~ args); }

    /// Send a method and wait for its answer; the arguments of that.
    string call(int channel, int cls, int m, string args, int answer)
    {
        method(channel, cls, m, args);
        return wait(channel, cls, answer);
    }

    void publish(int channel, string queue, string body_)
    {
        method(channel, 60, 40, be(0, 2) ~ shortStr("") ~ shortStr(queue) ~ "\0");
        send(2, channel, be(60, 2) ~ be(0, 2) ~ be(body_.length, 8) ~ be(0, 2));
        send(3, channel, body_);
    }

    /// Consume with a window.
    void consume(int channel, string queue, int window, string tag)
    {
        call(channel, 60, 10, be(0, 4) ~ be(window, 2) ~ "\0", 11);
        call(channel, 60, 20, be(0, 2) ~ shortStr(queue) ~ shortStr(tag) ~ "\0" ~ be(0, 4), 21);
    }

    void ack(int channel, ulong tag) { method(channel, 60, 80, be(tag, 8) ~ "\0"); }

    /// Take the next delivery (it goes to `got`), or say that none came within `limit`.
    bool more(Duration limit = 5.seconds)
    {
        immutable n = got.length;
        while (got.length == n)
            try
                step(limit);
            catch (Late)
                return false;
        return true;
    }

    /// Say goodbye.
    void bye()
    {
        call(0, 10, 50, be(200, 2) ~ shortStr("") ~ be(0, 4), 51);
        w.close();
    }

    private string wait(int channel, int cls, int m)
    {
        for (;;)
        {
            auto r = step(10.seconds);
            if (r.channel == channel && r.body_.startsWith(be(cls, 2) ~ be(m, 2)))
                return r.body_[4 .. $];
        }
    }

    /// One frame: a method (its bytes in `body_`), or a delivery with its content.
    private Delivery step(Duration limit)
    {
        auto f = read(limit);
        if (f[0] != 1)
            return Delivery.init; // a heartbeat
        immutable channel = cast(int) num(f[1 .. 3]);
        auto p = f[7 .. $ - 1];
        immutable m = p[1] * 1000 + p[3];
        enforce(m != 10_050 && m != 20_040, format("closed: %d %s", num(p[4 .. 6]), p[7 .. min($, 7 + p[6])]));
        if (m == 60_060)
        {
            Delivery d = {channel, num(p[5 + p[4] .. 13 + p[4]])};
            auto head = read(10.seconds);
            enforce(head[0] == 2, "no content after a delivery");
            immutable size = num(head[11 .. 19]);
            while (d.body_.length < size)
            {
                auto b = read(10.seconds);
                enforce(b[0] == 3 && num(b[1 .. 3]) == channel, "content on another channel");
                d.body_ ~= b[7 .. $ - 1];
            }
            got ~= d;
            return Delivery.init;
        }
        return Delivery(channel, 0, p);
    }

    private string read(Duration limit)
    {
        auto head = w.take(7, limit);
        auto r = head ~ w.take(cast(size_t) num(head[3 .. 7]) + 1);
        enforce(r[$ - 1] == 0xCE, "a frame does not end with CE");
        return r;
    }
}
