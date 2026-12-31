/// An AMQP 0-9-1 client for the checks: a fiber reads, whoever waits is woken by what came.
/// Nothing is acknowledged unless the check says so.
module amqp;

import lib;
import core.time : MonoTime;
import eventcore.driver : IOMode;
import std.exception : enforce;
import vibe.core.core : runTask;
import vibe.core.net : connectTCP, TCPConnection;
import vibe.core.sync : createManualEvent, LocalManualEvent, TaskMutex;

/// The server closed the channel (`code` 404, 406...).
final class Closed : Exception
{
    int code;

    this(int code, string text)
    {
        super(format("channel closed: %d %s", code, text));
        this.code = code;
    }
}

/// A message that came.
struct Msg
{
    string body_, exchange, key;
    ulong tag;
    bool again; /// marked redelivered
    int priority;
    string about; /// its properties as they came
}

/// The value of a table's field: an integer or a string.
struct Val
{
    string s;
    long n;
    bool isInt, isBool, isWide;
    string[] list; /// an array of strings

    this(string s) { this.s = s; }
    this(long n) { this.n = n; isInt = true; }
    static Val of(string[] list...) { Val v; v.list = list.dup; return v; }
    static Val wide(long n) { auto v = Val(n); v.isWide = true; return v; }
    this(T : bool)(T b) if (is(T == bool)) { n = b; isBool = true; } // (a 1 is no bool)
}

alias Table = Val[string];

/// How to declare a queue or an exchange.
struct Decl
{
    bool durable = true, exclusive, autoDelete, passive, internal;
    Table args;
}

/// What a publication carries.
struct Props
{
    int priority = -1;
    Table headers;
}

private string be(ulong x, int bytes)
{
    string r;
    foreach_reverse (i; 0 .. bytes)
        r ~= cast(char)(x >> 8 * i);
    return r;
}

private string str(string s) { return cast(char) s.length ~ s; }

private string encode(Table t)
{
    string r;
    foreach (k, v; t)
        r ~= str(k) ~ (v.list ? "A" ~ be(v.list.map!(x => x.length + 5).sum, 4) ~ v.list.map!(x => "S" ~ be(x.length, 4) ~ x).join : v.isBool ? "t" ~ cast(char) v.n : v.isWide ? "l" ~ be(v.n, 8) : v.isInt ? "I" ~ be(cast(uint) v.n, 4) : "S" ~ be(v.s.length, 4) ~ v.s);
    return be(r.length, 4) ~ r;
}

/// A connection with one channel.
final class Amqp
{
    Msg[] got; /// what a consumer was given
    bool ended; /// the connection is closed
    private TCPConnection sock;
    private ubyte[] buf;
    private LocalManualEvent evt;
    private TaskMutex writing;
    private Task reader;
    private string[] replies; // methods that came, but deliveries: class, method, arguments
    private Closed closed;
    private Msg coming;
    private size_t missing; // bytes of its body
    private Msg fetched;
    private bool returned;
    private ulong published, confirmed, nacked, seen; // (seen: the tags confirmed, for "all up to")

    /// Connect, again and again until `limit` (the server may be starting).
    this(ushort port, Duration limit = 15.seconds, string user = "guest", string pass = "guest")
    {
        evt = createManualEvent();
        writing = new TaskMutex;
        immutable there = eventually({
            sock = connectTCP("127.0.0.1", port);
            sock.tcpNoDelay = true;
            buf = null;
            replies = null;
            closed = null;
            ended = false;
            reader = runTask(&read);
            scope (failure) cut(); // (or its fiber would read from the next one)
            sock.write(cast(const(ubyte)[]) "AMQP\0\0\x09\x01");
            await(10, 10);
            frame(1, be(10, 2) ~ be(11, 2) ~ be(0, 4) ~ str("PLAIN") ~ be(2 + user.length + pass.length, 4) ~ "\0" ~ user ~ "\0" ~ pass ~ str("en_US"), 0);
            auto tune = await(10, 30);
            frame(1, be(10, 2) ~ be(31, 2) ~ tune[0 .. 6] ~ be(0, 2), 0);
            frame(1, be(10, 2) ~ be(40, 2) ~ str("/") ~ "\0\0", 0);
            await(10, 41);
            call(20, 10, "\0", 11);
            return true;
        }, limit, 20.msecs);
        if (!there)
        {
            evt = LocalManualEvent.init; // (what a constructor that throws leaves behind is released twice)
            throw new Exception(format("no AMQP on port %d for %s", port, user));
        }
    }

    private void frame(ubyte type, string payload, ushort channel = 1)
    {
        // (who publishes may wait to write when the reader has a close to answer)
        writing.lock();
        scope (exit)
            writing.unlock();
        sock.write(cast(const(ubyte)[])(cast(char) type ~ be(channel, 2) ~ be(payload.length, 4) ~ payload ~ "\xCE"));
    }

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

    private string await(int cls, int[] methods...)
    {
        string r;
        auto want = methods.map!(m => be(cls, 2) ~ be(m, 2)).array;
        enforce(waitFor({
            foreach (i, x; replies)
                if (want.canFind(x[0 .. 4]))
                {
                    r = x;
                    replies = replies.remove(i);
                    return true;
                }
            return closed !is null || ended;
        }), "no answer");
        if (r is null)
        {
            if (closed !is null)
                throw closed;
            throw new Exception("connection closed");
        }
        return r[4 .. $];
    }

    /// Send a method and wait for the one that answers it.
    private string call(int cls, int method, string args, int answer)
    {
        frame(1, be(cls, 2) ~ be(method, 2) ~ args);
        return await(cls, answer);
    }

    void closeChannel() { call(20, 40, be(200, 2) ~ str("") ~ be(0, 4), 41); }

    /// A new channel, after the server closed the old one.
    void reopen()
    {
        closed = null;
        replies = null;
        published = confirmed = nacked = 0;
        call(20, 10, "\0", 11);
    }

    uint consumers; /// how many the queue declared last has

    /// How many messages wait in it.
    uint queue(string name, Decl d = Decl.init)
    {
        immutable flags = d.passive | d.durable << 1 | d.exclusive << 2 | d.autoDelete << 3;
        auto r = call(50, 10, be(0, 2) ~ str(name) ~ cast(char) flags ~ encode(d.args), 11);
        r = r[1 + r[0] .. $];
        consumers = r[4] << 24 | r[5] << 16 | r[6] << 8 | r[7];
        return r[0] << 24 | r[1] << 16 | r[2] << 8 | r[3];
    }

    void remove(string queue) { call(50, 40, be(0, 2) ~ str(queue) ~ "\0", 41); }

    void exchange(string name, string type, Decl d = Decl.init)
    {
        call(40, 10, be(0, 2) ~ str(name) ~ str(type) ~ cast(char)(d.passive | d.durable << 1 | d.internal << 3) ~ encode(d.args), 11);
    }

    void bind(string queue, string exchange, string key = "", Table args = null)
    {
        call(50, 20, be(0, 2) ~ str(queue) ~ str(exchange) ~ str(key) ~ "\0" ~ encode(args), 21);
    }

    void unbind(string queue, string exchange, string key)
    {
        call(50, 50, be(0, 2) ~ str(queue) ~ str(exchange) ~ str(key) ~ encode(null), 51);
    }

    /// (from `source` to `exchange`)
    void bindExchange(string exchange, string source, string key)
    {
        call(40, 30, be(0, 2) ~ str(exchange) ~ str(source) ~ str(key) ~ "\0" ~ encode(null), 31);
    }

    void unbindExchange(string exchange, string source, string key)
    {
        call(40, 40, be(0, 2) ~ str(exchange) ~ str(source) ~ str(key) ~ "\0" ~ encode(null), 51);
    }

    /// `flags`: 1 only if unused, 2 only if empty
    void deleteQueue(string name, int flags = 0) { call(50, 40, be(0, 2) ~ str(name) ~ cast(char) flags, 41); }
    void deleteExchange(string name) { call(40, 20, be(0, 2) ~ str(name) ~ "\0", 21); }
    void purge(string name) { call(50, 30, be(0, 2) ~ str(name) ~ "\0", 31); }
    void purgeQuietly(string name) { frame(1, be(50, 2) ~ be(30, 2) ~ be(0, 2) ~ str(name) ~ "\1"); }
    size_t stray() const { return replies.length; } /// answers nobody has asked for

    /// Is there a queue (or exchange) of that name? Asked on a channel that is then replaced.
    bool has(string name, bool isQueue = true)
    {
        Decl d = {passive: true};
        try
        {
            if (isQueue)
                queue(name, d);
            else
                exchange(name, "direct", d);
            return true;
        }
        catch (Closed)
        {
            reopen();
            return false;
        }
    }

    /// Publications are confirmed from now on.
    void confirms() { call(85, 10, "\0", 11); }

    /// Publish without waiting; `settle` does.
    void post(string exchange, string key, string body_, Props p = Props.init, bool mandatory = false)
    {
        if (closed !is null) // (what is sent after we have said that we know is an error of ours)
            throw closed;
        published++;
        string head = be(60, 2) ~ be(0, 2) ~ be(body_.length, 8) ~ be((p.headers.length ? 1 << 13 : 0) | (p.priority >= 0 ? 1 << 11 : 0), 2);
        if (p.headers.length)
            head ~= encode(p.headers);
        if (p.priority >= 0)
            head ~= cast(char) p.priority;
        frame(1, be(60, 2) ~ be(40, 2) ~ be(0, 2) ~ str(exchange) ~ str(key) ~ cast(char) mandatory);
        frame(2, head);
        if (body_.length)
            frame(3, body_);
    }

    /// Wait until all that was published is confirmed. False if some was refused.
    bool settle()
    {
        enforce(waitFor(() => confirmed + nacked >= published || closed !is null || ended), format("%d publications, %d confirmed", published, confirmed + nacked));
        if (closed !is null)
            throw closed;
        enforce(!ended, "connection closed");
        immutable ok = nacked == 0;
        published = confirmed = nacked = 0;
        return ok;
    }


    bool wasReturned() const { return returned; } /// the last one of `publish`

    /// Publish and wait: "ok", "returned" (nobody has it) or "nack".
    string publish(string exchange, string key, string body_, Props p = Props.init)
    {
        returned = false;
        post(exchange, key, body_, p, true);
        return !settle() ? "nack" : returned ? "returned" : "ok";
    }

    /// Consume from it, at most `window` unacknowledged. What comes goes to `got`.
    void consume(string queue, int window, bool exclusive = false)
    {
        call(60, 10, be(0, 4) ~ be(window, 2) ~ "\0", 11);
        auto r = call(60, 20, be(0, 2) ~ str(queue) ~ str("") ~ cast(char)(exclusive << 2) ~ encode(null), 21);
        consumer = r[1 .. 1 + r[0]];
    }

    private string consumer; // the last one's tag

    /// End that one.
    void cancel() { call(60, 30, str(consumer) ~ "\0", 31); }

    /// Wait for `n` messages in all; whether they came.
    bool expect(size_t n, Duration limit = 5.seconds) { return waitFor(() => got.length >= n || ended, limit) && got.length >= n; }

    /// Take one; false if there is none.
    bool get(string queue, out Msg m, bool ack = false)
    {
        frame(1, be(60, 2) ~ be(70, 2) ~ be(0, 2) ~ str(queue) ~ cast(char) ack);
        auto r = await(60, 71, 72);
        if (!r.startsWith("\1"))
            return false;
        m = fetched;
        return true;
    }

    /// Take all that is there.
    Msg[] drain(string queue)
    {
        Msg[] r;
        for (Msg m; get(queue, m, true);)
            r ~= m;
        return r;
    }

    void ack(ulong tag, bool upTo = false) { frame(1, be(60, 2) ~ be(80, 2) ~ be(tag, 8) ~ cast(char) upTo); }
    void nack(ulong tag, bool requeue) { frame(1, be(60, 2) ~ be(120, 2) ~ be(tag, 8) ~ cast(char)(requeue << 1)); }

    /// Wait until the server has seen all that was sent.
    void sync()
    {
        Decl d = {passive: true};
        exchange("amq.direct", "direct", d);
    }

    /// Transactions.
    void select() { call(90, 10, "", 11); }
    void commit() { call(90, 20, "", 21); }
    void rollback() { call(90, 30, "", 31); }

    /// Say goodbye.
    void bye()
    {
        frame(1, be(10, 2) ~ be(50, 2) ~ be(200, 2) ~ str("") ~ be(0, 4), 0);
        waitFor(() => ended, 2.seconds);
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
                while (at + 7 <= buf.length)
                {
                    immutable len = buf[at + 3] << 24 | buf[at + 4] << 16 | buf[at + 5] << 8 | buf[at + 6];
                    if (at + 8 + len > buf.length)
                        break;
                    take(buf[at], cast(string) buf[at + 7 .. at + 7 + len].idup);
                    at += 8 + len;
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

    private static ulong num(ref string p, int bytes)
    {
        ulong x;
        foreach (_; 0 .. bytes)
        {
            x = x << 8 | p[0];
            p = p[1 .. $];
        }
        return x;
    }

    private static string text(ref string p)
    {
        immutable n = cast(size_t) num(p, 1);
        auto r = p[0 .. n];
        p = p[n .. $];
        return r;
    }

    private void take(ubyte type, string p)
    {
        if (type == 2)
        {
            p = p[4 .. $];
            missing = cast(size_t) num(p, 8);
            immutable flags = num(p, 2);
            coming.about = p;
            foreach (bit; [15, 14]) // content type and encoding
                if (flags >> bit & 1)
                    text(p);
            if (flags >> 13 & 1)
            {
                immutable n = cast(size_t) num(p, 4);
                p = p[n .. $];
            }
            if (flags >> 12 & 1)
                num(p, 1);
            coming.priority = flags >> 11 & 1 ? cast(int) num(p, 1) : -1;
            if (missing == 0)
                whole();
            return;
        }
        if (type == 3)
        {
            coming.body_ ~= p;
            missing -= min(missing, p.length);
            if (missing == 0)
                whole();
            return;
        }
        if (type != 1)
            return;
        auto a = p[4 .. $];
        immutable m = p[1] * 1000 + p[3];
        switch (m)
        {
        case 60_060: // deliver
            text(a);
            coming = Msg.init;
            coming.tag = num(a, 8);
            coming.again = num(a, 1) != 0;
            coming.exchange = text(a);
            coming.key = text(a);
            what = 1;
            break;
        case 60_071: // get-ok
            coming = Msg.init;
            coming.tag = num(a, 8);
            coming.again = num(a, 1) != 0;
            coming.exchange = text(a);
            coming.key = text(a);
            what = 2;
            break;
        case 60_072: replies ~= p[0 .. 4] ~ "\0"; break;
        case 60_050: // return
            returned = true;
            coming = Msg.init;
            what = 3;
            break;
        case 60_080, 60_120: // confirms
            immutable tag = num(a, 8);
            immutable n = num(a, 1) & 1 ? tag - seen : 1;
            seen += n;
            (m == 60_080 ? confirmed : nacked) += n;
            break;
        case 20_040: // channel.close
            immutable code = cast(int) num(a, 2);
            closed = new Closed(code, text(a));
            seen = 0;
            frame(1, be(20, 2) ~ be(41, 2));
            break;
        case 10_050: // connection.close
            frame(1, be(10, 2) ~ be(51, 2), 0);
            ended = true;
            break;
        default: replies ~= p;
        }
    }

    private int what; // `coming` is: 1 for a consumer, 2 the answer to a get, 3 returned

    private void whole()
    {
        if (what == 1)
            got ~= coming;
        else if (what == 2)
        {
            fetched = coming;
            replies ~= be(60, 2) ~ be(71, 2) ~ "\1";
        }
        coming = Msg.init;
    }
}
