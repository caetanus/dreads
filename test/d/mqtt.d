/// An MQTT client for the checks (3.1.1 and 5): a fiber reads, and whoever waits is woken by
/// what came. With `acks` off nothing is acknowledged behind the check's back.
module mqtt;

import lib;
import core.sys.posix.sys.socket : shutdown, SHUT_WR;
import core.time : MonoTime;
import eventcore.driver : IOMode;
import std.exception : enforce;
import std.range : chunks;
import vibe.core.core : runTask;
import vibe.core.net : connectTCP, TCPConnection;
import vibe.core.sync : createManualEvent, LocalManualEvent;

/// A message that came.
struct Msg
{
    string topic, payload;
    int qos;
    bool retain, dup;
    ushort id;
    Prop[] props;

    /// A property's value (the first of that kind), "" if it has none.
    string prop(ubyte kind) const
    {
        foreach (p; props)
            if (p.kind == kind)
                return p.value;
        return "";
    }
}

/// A property of version 5: integers in decimal, a pair as "name=value".
struct Prop
{
    ubyte kind;
    string value;
}

enum : ubyte
{
    EXPIRY = 0x02,
    CONTENT = 0x03,
    SUBSCRIPTION = 0x0B,
    SESSION = 0x11,
    WINDOW = 0x21,
    ALIASES = 0x22,
    ALIAS = 0x23,
    USER = 0x26
}

/// How to connect.
struct How
{
    uint keep; /// the session's interval in seconds; 0 = a clean session
    bool v5 = true;
    bool acks = true; /// acknowledge what comes
    ushort window, aliases; /// what is announced, if not 0
    string willTopic, willPayload; /// retained, QoS 1
    string user, pass;
}

/// Big-endian.
string be(ulong x, int bytes)
{
    string r;
    foreach_reverse (i; 0 .. bytes)
        r ~= cast(char)(x >> 8 * i);
    return r;
}

/// A string with its length before it.
string str(string s) { return be(s.length, 2) ~ s; }

/// A length of 1 to 4 bytes.
string len(size_t n)
{
    string r;
    do
    {
        immutable b = n & 127;
        n >>= 7;
        r ~= cast(char)(n ? b | 128 : b);
    }
    while (n);
    return r;
}

/// The properties, encoded, with their length.
string encode(Prop[] ps)
{
    string r;
    foreach (p; ps)
    {
        r ~= cast(char) p.kind;
        switch (p.kind)
        {
        case CONTENT: r ~= str(p.value); break;
        case USER:
            auto kv = p.value.findSplit("=");
            r ~= str(kv[0]) ~ str(kv[2]);
            break;
        case SUBSCRIPTION: r ~= len(p.value.to!size_t); break;
        case WINDOW, ALIASES, ALIAS: r ~= be(p.value.to!ulong, 2); break;
        default: r ~= be(p.value.to!ulong, 4);
        }
    }
    return len(r.length) ~ r;
}

/// One connection.
final class Mqtt
{
    Msg[] got; /// what came
    ushort[] rels; /// the PUBRELs that came
    bool present; /// the server had the session
    private TCPConnection sock;
    private How how;
    private ubyte[] buf;
    private LocalManualEvent evt;
    bool ended; /// the server closed it
    private bool up, pong;
    private int refused;
    private bool[ushort] done, received;
    private bool[ushort] half; // QoS 2 messages that came, until their PUBREL
    private string[ushort] names; // topic aliases
    private ushort last;
    private Task reader;

    /// Connect, again and again until `limit` (the server may be starting).
    this(ushort port, string id, How how = How.init, Duration limit = 15.seconds)
    {
        this.how = how;
        evt = createManualEvent();
        immutable there = eventually({
            sock = connectTCP("127.0.0.1", port);
            sock.tcpNoDelay = true;
            buf = null;
            ended = up = false;
            refused = 0;
            reader = runTask(&read);
            scope (failure) cut(); // (or its fiber would read from the next one)
            send(0x10, hello(how, id));
            enforce(waitFor(() => up || ended, 12.seconds) && up && !refused, "refused");
            return true;
        }, limit, 20.msecs);
        if (!there)
        {
            evt = LocalManualEvent.init; // (what a constructor that throws leaves behind is released twice)
            throw new Exception(format("no MQTT on port %d for %s", port, id));
        }
    }

    /// One that says who it is and does not wait for the answer.
    static TCPConnection hasty(ushort port, string id, How how)
    {
        auto t = connectTCP("127.0.0.1", port);
        immutable b = hello(how, id);
        t.write("\x10" ~ len(b.length) ~ b);
        return t;
    }

    private static string hello(How how, string id)
    {
        immutable flags = (how.keep ? 0 : 2) | (how.willTopic.length ? 0x2C : 0) | (how.user.length ? 0xC0 : 0);
        string b = str("MQTT") ~ cast(char)(how.v5 ? 5 : 4) ~ cast(char) flags ~ be(60, 2);
        if (how.v5)
        {
            Prop[] ps = [Prop(SESSION, how.keep.to!string)];
            if (how.window)
                ps ~= Prop(WINDOW, how.window.to!string);
            if (how.aliases)
                ps ~= Prop(ALIASES, how.aliases.to!string);
            b ~= encode(ps);
        }
        b ~= str(id);
        if (how.willTopic.length)
            b ~= (how.v5 ? "\0" : "") ~ str(how.willTopic) ~ str(how.willPayload);
        if (how.user.length)
            b ~= str(how.user) ~ str(how.pass);
        return b;
    }

    private static string frame(ubyte head, string body_) { return cast(char) head ~ len(body_.length) ~ body_; }

    void send(ubyte head, string body_) { sock.write(cast(const(ubyte)[]) frame(head, body_)); }

    /// Wait until `so`. False if it is not within `limit`.
    bool waitFor(scope bool delegate() so, Duration limit = 10.seconds)
    {
        immutable end = MonoTime.currTime + limit;
        for (;;)
        {
            immutable n = evt.emitCount;
            if (so())
                return true;
            immutable left = end - MonoTime.currTime;
            if (left <= Duration.zero)
                return false;
            evt.wait(left, n);
        }
    }

    /// Wait for `n` messages in all; whether they came.
    bool expect(size_t n, Duration limit = 10.seconds) { return waitFor(() => got.length >= n || ended, limit) && got.length >= n; }

    private ushort next()
    {
        if (++last == 0)
            last = 1;
        done.remove(last);
        received.remove(last);
        return last;
    }

    private void acked(ushort id, string what)
    {
        waitFor(() => (id in done) !is null || ended);
        enforce(id in done, (ended ? "closed instead of an answer to " : "no answer to ") ~ what);
    }

    /// Subscribe; `opts` is the options byte: QoS, 8 = the publisher's retain flag is kept.
    Mqtt sub(string filter, int opts, uint subscription = 0)
    {
        immutable id = next;
        send(0x82, be(id, 2) ~ (how.v5 ? encode(subscription ? [Prop(SUBSCRIPTION, subscription.to!string)] : null) : "") ~ str(filter) ~ cast(char) opts);
        acked(id, "SUBSCRIBE " ~ filter);
        return this;
    }

    Mqtt unsub(string filter)
    {
        immutable id = next;
        send(0xA2, be(id, 2) ~ (how.v5 ? "\0" : "") ~ str(filter));
        acked(id, "UNSUBSCRIBE " ~ filter);
        return this;
    }

    /// Publish and wait until the server has taken it.
    Mqtt pub(string topic, string payload, int qos = 1, bool retain = false, Prop[] props...)
    {
        immutable id = qos ? next : 0;
        sock.write(cast(const(ubyte)[]) publish(topic, payload, qos, retain, props, id));
        if (qos)
            acked(id, "PUBLISH " ~ topic);
        return this;
    }

    private string publish(string topic, string payload, int qos, bool retain, Prop[] props, ushort id)
    {
        return frame(cast(ubyte)(0x30 | qos << 1 | retain), str(topic) ~ (qos ? be(id, 2) : "") ~ (how.v5 ? encode(props) : "") ~ payload);
    }

    /// Publish them all in order, some hundreds on their way at a time.
    Mqtt pubs(string topic, string[] payloads, int qos = 1)
    {
        foreach (part; payloads.chunks(500))
        {
            auto ids = part.map!(_ => next).array;
            auto o = appender!string;
            foreach (i, v; part)
                o ~= publish(topic, v, qos, false, null, ids[i]);
            sock.write(cast(const(ubyte)[]) o[]);
            foreach (id; ids)
                acked(id, "PUBLISH " ~ topic);
        }
        return this;
    }

    void ack(ushort id) { send(0x40, be(id, 2)); }

    /// Acknowledge what came (QoS 1) and, from now on, what comes.
    void ackAll()
    {
        how.acks = true;
        foreach (m; got.dup)
            ack(m.id);
    }

    /// Wait until the server has taken what was sent; what it had to send before that has come.
    void ping()
    {
        pong = false;
        send(0xC0, "");
        enforce(waitFor(() => pong || ended) && pong, "no answer to a ping");
    }

    /// DISCONNECT, and wait until the server has closed. `end` ends the session with it.
    void bye(bool end = false)
    {
        send(0xE0, end && how.v5 ? "\0" ~ encode([Prop(SESSION, "0")]) : "");
        waitFor(() => ended, 2.seconds);
        cut();
    }

    /// Close without a DISCONNECT, and wait until the server has closed too: it knows then.
    void drop()
    {
        shutdown(sock.fd, SHUT_WR);
        enforce(waitFor(() => ended), "the server does not close");
        cut();
    }

    /// Close without a word.
    void cut()
    {
        sock.close();
        reader.join();
    }

    private void read() nothrow
    {
        try
        {
            ubyte[65_536] t = void;
            for (;;)
            {
                immutable n = sock.read(t[], IOMode.once);
                if (n == 0)
                    break;
                buf ~= t[0 .. n];
                size_t at;
                while (packet(at))
                {
                }
                buf = buf[at .. $].dup;
                evt.emit();
            }
        }
        catch (Exception)
        {
        }
        ended = true;
        evt.emit();
    }

    /// Take the packet at `at`, if it is whole.
    private bool packet(ref size_t at)
    {
        size_t n, i = at + 1;
        for (int shift = 0;; shift += 7)
        {
            if (i >= buf.length)
                return false;
            n |= size_t(buf[i] & 127) << shift;
            if (buf[i++] < 128)
                break;
        }
        if (i + n > buf.length)
            return false;
        immutable head = buf[at];
        auto p = cast(string) buf[i .. i + n].idup;
        at = i + n;
        ushort two(size_t k) { return cast(ushort)(p[k] << 8 | p[k + 1]); }

        switch (head >> 4)
        {
        case 2:
            present = p[0] != 0;
            refused = p[1];
            up = true;
            break;
        case 3: message(head, p); break;
        case 4, 7, 9, 11: done[two(0)] = true; break;
        case 5:
            received[two(0)] = true;
            send(0x62, p[0 .. 2]);
            break;
        case 6:
            rels ~= two(0);
            half.remove(two(0));
            if (how.acks)
                send(0x70, p[0 .. 2]);
            break;
        case 13: pong = true; break;
        default:
        }
        return true;
    }

    private void message(ubyte head, string p)
    {
        Msg m;
        m.qos = head >> 1 & 3;
        m.dup = (head & 8) != 0;
        m.retain = (head & 1) != 0;
        size_t k = 2 + (p[0] << 8 | p[1]);
        m.topic = p[2 .. k];
        if (m.qos)
        {
            m.id = cast(ushort)(p[k] << 8 | p[k + 1]);
            k += 2;
        }
        if (how.v5)
            m.props = decode(p, k);
        m.payload = p[k .. $];
        immutable a = m.prop(ALIAS);
        if (a.length && m.topic.length)
            names[a.to!ushort] = m.topic;
        if (how.acks && m.qos)
            send(m.qos == 1 ? 0x40 : 0x50, be(m.id, 2));
        if (m.qos == 2 && how.acks)
        {
            if (m.id in half)
                return; // (sent again)
            half[m.id] = true;
        }
        got ~= m;
    }

    /// The topic, also of a message that has only an alias.
    string topicOf(const Msg m) { return m.topic.length ? m.topic : names.get(m.prop(ALIAS).to!ushort, ""); }

    private static Prop[] decode(string p, ref size_t k)
    {
        ulong num(int bytes)
        {
            ulong x;
            foreach (_; 0 .. bytes)
                x = x << 8 | p[k++];
            return x;
        }

        size_t var()
        {
            size_t x;
            for (int shift = 0;; shift += 7)
            {
                immutable b = p[k++];
                x |= size_t(b & 127) << shift;
                if (b < 128)
                    return x;
            }
        }

        string text()
        {
            immutable n = cast(size_t) num(2);
            k += n;
            return p[k - n .. k];
        }

        Prop[] r;
        immutable n = var();
        for (immutable end = k + n; k < end;)
        {
            immutable kind = cast(ubyte) p[k++];
            string v;
            switch (kind)
            {
            case 0x01: v = num(1).to!string; break;
            case CONTENT, 0x08, 0x09: v = text(); break;
            case SUBSCRIPTION: v = var().to!string; break;
            case ALIAS: v = num(2).to!string; break;
            case EXPIRY: v = num(4).to!string; break;
            case USER: v = text(); v ~= "=" ~ text(); break;
            default: throw new Exception(format("property %02x in a PUBLISH", kind));
            }
            r ~= Prop(kind, v);
        }
        return r;
    }
}
