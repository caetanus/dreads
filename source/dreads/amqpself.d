/// dreads as a client of its own AMQP port: what the management API changes goes the way of any
/// client, as the user who asks, so that there is one set of rules and one of rights.
///
/// One question at a time, on one channel. Not for the hot path: it allocates from the collector.
module dreads.amqpself;

version (DreadsDashboard):

import core.time : Duration, seconds;
import std.json : JSONType, JSONValue;

import vibe.core.net : connectTCP, TCPConnection;
import vibe.core.stream : IOMode;

/// The broker said no: its code and its words.
final class Refused : Exception
{
    int code;

    this(int code, string text) @safe pure nothrow
    {
        super(text);
        this.code = code;
    }
}

/// A message taken from a queue.
struct Taken
{
    ulong tag;
    bool again;
    string exchange, key, body_;
    uint left; /// so many are still there
    JSONValue properties;
}

private enum LIMIT = 20.seconds;
private enum DEEP = 16; // tables in tables

final class Broker
{
    private TCPConnection sock;
    private ubyte[] buf;
    private uint chunk = 4096 - 8;
    ushort localPort; /// (to tell our connections from the clients')

    /// Come in as that user; `known` is told our port before the broker sees us.
    this(ushort port, string user, string pass, scope void delegate(ushort) nothrow known)
    {
        import dreads.config : gConfig;
        import std.algorithm : filter, splitter;

        auto to = "127.0.0.1";
        foreach (a; gConfig.bind.splitter!(c => c == ' ' || c == ',').filter!(a => a.length != 0))
        {
            auto x = a[0] == '-' ? a[1 .. $] : a;
            to = x == "*" || x == "0.0.0.0" ? "127.0.0.1" : x == "::*" || x == "::" ? "::1" : x;
            break;
        }
        sock = connectTCP(to, port, null, 0, LIMIT);
        scope (failure)
            sock.close();
        localPort = sock.localAddress.port;
        known(localPort);
        sock.tcpNoDelay = true;
        sock.write(cast(const(ubyte)[]) "AMQP\0\0\x09\x01");
        await(10, 10);
        frame(1, be(10, 2) ~ be(11, 2) ~ table(JSONValue(string[string].init)) ~ str("PLAIN")
                ~ lstr("\0" ~ user ~ "\0" ~ pass) ~ str("en_US"), 0);
        auto tune = await(10, 30);
        immutable most = tune.length >= 6 ? cast(uint) num(tune[2 .. 6]) : 4096;
        if (most > 8)
            chunk = most - 8;
        frame(1, be(10, 2) ~ be(31, 2) ~ tune[0 .. 6] ~ be(0, 2), 0);
        frame(1, be(10, 2) ~ be(40, 2) ~ str("/") ~ "\0\0", 0);
        await(10, 41);
        call(20, 10, "\0", 11);
    }

    void close() nothrow
    {
        try
        {
            if (sock.connected)
                frame(1, be(10, 2) ~ be(50, 2) ~ be(200, 2) ~ str("") ~ be(0, 4), 0);
            sock.close();
        }
        catch (Exception)
        {
        }
    }

    void declareQueue(string name, bool durable, bool autoDelete, JSONValue args)
    {
        call(50, 10, be(0, 2) ~ str(name) ~ cast(char)(durable << 1 | autoDelete << 3) ~ table(args), 11);
    }

    void deleteQueue(string name, bool ifUnused, bool ifEmpty)
    {
        call(50, 40, be(0, 2) ~ str(name) ~ cast(char)(ifUnused | ifEmpty << 1), 41);
    }

    void purge(string name) { call(50, 30, be(0, 2) ~ str(name) ~ "\0", 31); }

    void declareExchange(string name, string type, bool durable, bool autoDelete, bool internal, JSONValue args)
    {
        call(40, 10, be(0, 2) ~ str(name) ~ str(type) ~ cast(char)(durable << 1 | autoDelete << 2 | internal << 3) ~ table(args), 11);
    }

    void deleteExchange(string name, bool ifUnused) { call(40, 20, be(0, 2) ~ str(name) ~ cast(char) ifUnused, 21); }

    /// `raw`: the arguments as a table that was here before
    void bind(bool toExchange, string source, string to, string key, JSONValue args)
    {
        call(toExchange ? 40 : 50, toExchange ? 30 : 20, be(0, 2) ~ str(to) ~ str(source) ~ str(key) ~ "\0" ~ table(args), toExchange ? 31 : 21);
    }

    /// ditto
    void unbind(bool toExchange, string source, string to, string key, scope const(ubyte)[] raw)
    {
        auto args = be(raw.length, 4) ~ cast(string) raw.idup;
        if (toExchange)
            call(40, 40, be(0, 2) ~ str(to) ~ str(source) ~ str(key) ~ "\0" ~ args, 51);
        else
            call(50, 50, be(0, 2) ~ str(to) ~ str(source) ~ str(key) ~ args, 51);
    }

    /// Whether anybody got it. It is there when this returns.
    bool publish(string exchange, string key, JSONValue properties, string body_)
    {
        call(85, 10, "\0", 11);
        frame(1, be(60, 2) ~ be(40, 2) ~ be(0, 2) ~ str(exchange) ~ str(key) ~ "\1");
        frame(2, be(60, 2) ~ be(0, 2) ~ be(body_.length, 8) ~ propertiesOf(properties));
        for (size_t at; at < body_.length; at += chunk)
            frame(3, body_[at .. at + chunk < body_.length ? at + chunk : $]);
        bool routed = true;
        for (;;)
        {
            ubyte type;
            auto p = next(type);
            if (type != 1)
                continue; // (what comes back with a return)
            immutable m = methodOf(p);
            if (m == [60, 50])
                routed = false;
            else if (m == [60, 80])
            {
                if (routed)
                    call(85, 10, "\0", 11); // (whoever counts next, from whatever shard, finds it)
                return routed;
            }
            else if (m == [60, 120])
                throw new Refused(406, "PRECONDITION_FAILED - refused by a queue that is full");
            else
                refusal(p);
        }
    }

    /// Take one. False: there is none.
    bool get(string queue, out Taken t)
    {
        frame(1, be(60, 2) ~ be(70, 2) ~ be(0, 2) ~ str(queue) ~ "\0");
        auto p = await(60, 71, 72);
        if (p.length < 9) // (empty: a short string)
            return false;
        t.tag = num(p[0 .. 8]);
        t.again = p[8] != 0;
        p = p[9 .. $];
        t.exchange = text(p);
        t.key = text(p);
        t.left = cast(uint) num(p[0 .. 4]);
        ubyte type;
        auto h = next(type);
        while (type != 2)
            h = next(type);
        immutable size = num(h[4 .. 12]);
        t.properties = propertiesFrom(h[12 .. $]);
        while (t.body_.length < size)
        {
            auto b = next(type);
            if (type == 3)
                t.body_ ~= b;
        }
        return true;
    }

    /// Done with all up to `tag`; or not, and then it goes back or is thrown out.
    void settle(ulong tag, bool ack, bool requeue)
    {
        frame(1, be(60, 2) ~ (ack ? be(80, 2) ~ be(tag, 8) ~ "\1" : be(120, 2) ~ be(tag, 8) ~ cast(char)(1 | requeue << 1)));
    }

    /// Wait until the broker has done all that it was told.
    void sync() { call(20, 40, be(200, 2) ~ str("") ~ be(0, 4), 41); }

    private void frame(ubyte type, string payload, ushort channel = 1)
    {
        sock.write(cast(const(ubyte)[])(cast(char) type ~ be(channel, 2) ~ be(payload.length, 4) ~ payload ~ "\xCE"));
    }

    private string call(int cls, int method, string args, int answer)
    {
        frame(1, be(cls, 2) ~ be(method, 2) ~ args);
        return await(cls, answer);
    }

    /// The arguments of the next of those methods.
    private string await(int cls, int[] methods...)
    {
        import std.algorithm : canFind;

        for (;;)
        {
            ubyte type;
            auto p = next(type);
            if (type != 1)
                continue;
            immutable m = methodOf(p);
            if (m[0] == cls && methods.canFind(m[1]))
                return p[4 .. $];
            refusal(p);
        }
    }

    private static int[2] methodOf(string p) { return p.length < 4 ? [0, 0] : [cast(int) num(p[0 .. 2]), cast(int) num(p[2 .. 4])]; }

    /// Throw it, if it is one.
    private void refusal(string p)
    {
        immutable m = methodOf(p);
        if (m != [20, 40] && m != [10, 50])
            return;
        if (m[0] == 10)
            sock.close();
        else
            frame(1, be(20, 2) ~ be(41, 2));
        immutable code = cast(int) num(p[4 .. 6]);
        p = p[6 .. $];
        throw new Refused(code, text(p));
    }

    private string next(out ubyte type)
    {
        for (;;)
        {
            if (buf.length >= 7)
            {
                immutable n = cast(size_t) num(cast(string) buf[3 .. 7]);
                if (buf.length >= n + 8)
                {
                    type = buf[0];
                    auto p = cast(string) buf[7 .. 7 + n].idup;
                    buf = buf[n + 8 .. $];
                    if (type != 8)
                        return p;
                    continue;
                }
            }
            ubyte[8192] t = void;
            if (!sock.waitForData(LIMIT))
                throw new Refused(0, "no answer");
            immutable n = sock.read(t[], IOMode.once);
            if (n == 0)
                throw new Refused(0, "the connection was closed");
            buf ~= t[0 .. n];
        }
    }
}

// ---------------------------------------------------------------------------- bytes

private string be(ulong x, int bytes) pure nothrow @safe
{
    string r;
    foreach_reverse (i; 0 .. bytes)
        r ~= cast(char)(x >> 8 * i & 0xFF);
    return r;
}

private ulong num(scope const(char)[] p) pure nothrow @safe @nogc
{
    ulong x;
    foreach (ubyte c; cast(const(ubyte)[]) p)
        x = x << 8 | c;
    return x;
}

private string str(string s)
{
    if (s.length > 255)
        throw new Refused(400, "more than 255 bytes");
    return cast(char) s.length ~ s;
}

private string lstr(string s) pure nothrow @safe { return be(s.length, 4) ~ s; }

private string text(ref string p)
{
    immutable n = p.length ? cast(ubyte) p[0] : 0;
    if (p.length < 1 + n)
        throw new Refused(0, "an answer cut short");
    auto r = p[1 .. 1 + n];
    p = p[1 + n .. $];
    return r;
}

// ---------------------------------------------------------------------------- tables and JSON

/// An object as a field table.
string table(JSONValue v, int deep = 0)
{
    string r;
    if (v.type == JSONType.object)
        foreach (string k, x; v.objectNoRef)
            r ~= str(k) ~ field(x, deep + 1);
    return lstr(r);
}

private string field(JSONValue x, int deep)
{
    import std.bitmanip : nativeToBigEndian;

    if (deep > DEEP)
        throw new Refused(400, "too deep");
    final switch (x.type)
    {
    case JSONType.null_:
        return "V";
    case JSONType.string:
        return "S" ~ lstr(x.str);
    case JSONType.integer:
        return "l" ~ be(x.integer, 8);
    case JSONType.uinteger:
        return "l" ~ be(x.uinteger, 8);
    case JSONType.float_:
        immutable b = nativeToBigEndian(x.floating);
        return "d" ~ cast(string) b[].idup;
    case JSONType.true_:
        return "t\1";
    case JSONType.false_:
        return "t\0";
    case JSONType.object:
        return "F" ~ table(x, deep);
    case JSONType.array:
        string r;
        foreach (e; x.arrayNoRef)
            r ~= field(e, deep + 1);
        return "A" ~ lstr(r);
    }
}

/// And back; what is cut short ends there.
JSONValue tableJson(scope const(ubyte)[] t, int deep = 0)
{
    JSONValue[string] r;
    while (t.length >= 2)
    {
        immutable n = t[0];
        if (t.length < 2 + n)
            break;
        auto k = jsonString(cast(const(char)[]) t[1 .. 1 + n]);
        t = t[1 + n .. $];
        JSONValue v;
        if (!fieldJson(t, v, deep + 1))
            break;
        r[k] = v;
    }
    return JSONValue(r);
}

private bool fieldJson(ref scope const(ubyte)[] t, out JSONValue v, int deep)
{
    if (t.length == 0 || deep > DEEP)
        return false;
    immutable type = cast(char) t[0];
    t = t[1 .. $];
    const(ubyte)[] take(size_t n)
    {
        auto r = t[0 .. n];
        t = t[n .. $];
        return r;
    }

    size_t size;
    switch (type)
    {
    case 'V': size = 0; break;
    case 't', 'b', 'B': size = 1; break;
    case 's', 'u', 'U': size = 2; break;
    case 'I', 'i', 'f': size = 4; break;
    case 'l', 'L', 'T', 'd': size = 8; break;
    case 'D': size = 5; break;
    case 'S', 'x', 'A', 'F':
        if (t.length < 4)
            return false;
        size = cast(size_t) num(cast(const(char)[]) take(4));
        break;
    default:
        return false;
    }
    if (t.length < size)
        return false;
    auto p = take(size);
    immutable x = size && size <= 8 ? num(cast(const(char)[]) p) : 0;
    switch (type)
    {
    case 'V': v = JSONValue(null); break;
    case 't': v = JSONValue(x != 0); break;
    case 'b': v = JSONValue(cast(byte) x); break;
    case 's', 'U': v = JSONValue(cast(short) x); break;
    case 'I': v = JSONValue(cast(int) x); break;
    case 'l', 'L': v = JSONValue(cast(long) x); break;
    case 'B', 'u', 'i', 'T': v = JSONValue(x); break;
    case 'f':
        immutable n = cast(uint) x;
        v = number(*cast(const(float)*)&n);
        break;
    case 'd': v = number(*cast(const(double)*)&x); break;
    case 'D':
        v = number(cast(int) num(cast(const(char)[]) p[1 .. 5]) / 10.0 ^^ p[0]);
        break;
    case 'A':
        JSONValue[] all;
        for (JSONValue e; p.length && fieldJson(p, e, deep + 1);)
            all ~= e;
        v = JSONValue(all);
        break;
    case 'F': v = tableJson(p, deep); break;
    default: v = JSONValue(jsonString(cast(const(char)[]) p));
    }
    return true;
}

/// (JSON has neither infinities nor what is no number)
private JSONValue number(double d)
{
    import std.math : isFinite;

    return d.isFinite ? JSONValue(d) : JSONValue(null);
}

/// Text that may stand in JSON: what is no UTF-8 becomes U+FFFD.
string jsonString(scope const(char)[] s)
{
    import std.encoding : isValid, sanitize;

    auto r = s.idup;
    return r.isValid ? r : r.sanitize;
}

private static immutable string[14] PROPS = ["content_type", "content_encoding", "headers", "delivery_mode",
    "priority", "correlation_id", "reply_to", "expiration", "message_id", "timestamp", "type", "user_id", "app_id", "cluster_id"];

/// The flags of a content header and what follows them. Names it does not know do not count.
private string propertiesOf(JSONValue v)
{
    uint flags;
    string r;
    if (v.type == JSONType.object)
        foreach (i, name; PROPS)
        {
            auto x = name in v.objectNoRef;
            if (x is null)
                continue;
            flags |= 0x8000 >> i;
            immutable isInt = x.type == JSONType.integer && x.integer >= 0;
            switch (name)
            {
            case "headers":
                if (x.type != JSONType.object)
                    throw new Refused(-1, `["not_a_table","headers"]`);
                r ~= table(*x);
                break;
            case "delivery_mode", "priority":
                if (!isInt || x.integer > 255)
                    throw new Refused(-1, `["not_int","` ~ name ~ `"]`);
                r ~= cast(char) x.integer;
                break;
            case "timestamp":
                if (!isInt)
                    throw new Refused(-1, `["not_int","timestamp"]`);
                r ~= be(x.integer, 8);
                break;
            default:
                if (x.type != JSONType.string)
                    throw new Refused(-1, `["not_string","` ~ name ~ `"]`);
                r ~= str(x.str);
            }
        }
    return be(flags, 2) ~ r;
}

private JSONValue propertiesFrom(string p)
{
    // (as the client that sent it wrote it: nothing says that it is whole)
    void need(size_t n)
    {
        if (p.length < n)
            throw new Refused(0, "properties cut short");
    }

    need(2);
    immutable flags = num(p[0 .. 2]);
    p = p[2 .. $];
    JSONValue[string] r;
    foreach (i, name; PROPS)
    {
        if (!(flags & 0x8000 >> i))
            continue;
        if (i == 2)
            need(4);
        immutable size = i == 2 ? 4 + cast(size_t) num(p[0 .. 4]) : i == 3 || i == 4 ? 1 : i == 9 ? 8 : 0;
        if (size == 0)
            r[name] = JSONValue(jsonString(text(p)));
        else
        {
            need(size);
            r[name] = i == 2 ? tableJson(cast(const(ubyte)[]) p[4 .. size]) : JSONValue(num(p[0 .. size]));
            p = p[size .. $];
        }
    }
    return JSONValue(r);
}

unittest
{
    import std.json : parseJSON;

    auto j = `{"a":-1,"b":"é","c":[1,true,null],"d":{"e":0.5,"f":{}},"g":9223372036854775807}`.parseJSON;
    auto t = table(j);
    assert(tableJson(cast(const(ubyte)[]) t[4 .. $]) == j);
    foreach (n; 4 .. t.length) // cut anywhere: no harm
        cast(void) tableJson(cast(const(ubyte)[]) t[4 .. n]).toString;
    assert(tableJson(cast(const(ubyte)[]) "\1kS\0\0\0\2\xFFx").toString.length);
    assert(tableJson(cast(const(ubyte)[]) "\1kS\xFF\xFF\xFF\xFFx") == parseJSON("{}"));
    auto p = `{"content_type":"text/plain","headers":{"h":1},"delivery_mode":2,"priority":200,"message_id":"m","timestamp":5}`.parseJSON;
    assert(propertiesFrom(propertiesOf(p)) == p);
    assert(propertiesOf(parseJSON(`{"zz":1}`)) == "\0\0");
    auto whole = propertiesOf(p);
    foreach (n; 0 .. whole.length)
        try
            cast(void) propertiesFrom(whole[0 .. n]);
        catch (Refused)
        {
        }
    // as deep as it goes, and no further
    string deep = "1";
    foreach (_; 0 .. 40)
        deep = `{"x":` ~ deep ~ `}`;
    bool refused;
    try
        cast(void) table(parseJSON(deep));
    catch (Refused)
        refused = true;
    assert(refused);
}
