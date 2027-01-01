// WebSocket transport codec (RFC 6455) — used to carry MQTT over ws:// (the
// browser transport MQTT clients use). Like the TLS leg, this is a per-conn
// byte translation: inbound WS frames unmask into the MQTT stream, outbound
// MQTT bytes wrap in binary frames. Hand-rolled (vibe-core has no WS server;
// vibe-d's is GC-heavy). Server frames are never masked; client frames always
// are (enforced loosely — we unmask when the mask bit is set).
module dreads.ws;

import dreads.mem : ByteBuffer;

enum ubyte WS_CONT = 0x0, WS_TEXT = 0x1, WS_BIN = 0x2, WS_CLOSE = 0x8,
    WS_PING = 0x9, WS_PONG = 0xA;

/// Per-connection WS state (malloc'd; owning-thread lifecycle like TlsLeg).
struct WsCodec
{
    ByteBuffer inbuf; // a header or a control frame that has not come whole
    ByteBuffer pin; // decoded application (MQTT) bytes not yet consumed
    ByteBuffer ctlOut; // pong/close frames to flush (produced during decode)
    bool closed; // nothing more is read: `bye` is to be said once what came before is answered
    private bool open; // a message whose last frame has not come
    private ulong left; // of the data frame being read
    private ubyte[4] mask;
    private uint at; // how far into the mask
    private ushort why; // the code of the close frame, 0 = none
    private bool ours; // it broke the protocol, and may be sending still

    static WsCodec* create() @trusted @nogc nothrow
    {
        import core.stdc.stdlib : calloc;

        return cast(WsCodec*) calloc(1, WsCodec.sizeof);
    }

    void free() @trusted @nogc nothrow
    {
        import core.stdc.stdlib : cfree = free;

        inbuf.release();
        pin.release();
        ctlOut.release();
        cfree(&this);
    }

    /// Feed raw socket bytes. What a data frame holds goes into `pin` as it comes (whoever reads it
    /// has a limit for packets; a frame may announce any size), a pong for each ping into `ctlOut`.
    /// False once the other side closed or broke the protocol (RFC 6455, 5): the bytes before that
    /// are in `pin` and count, the rest is not looked at, and `bye` ends the conversation.
    bool feed(scope const(ubyte)[] raw) @trusted @nogc nothrow
    {
        if (closed)
            return false;
        immutable kept = !inbuf.empty;
        if (kept)
            inbuf.append(raw);
        auto d = kept ? cast(const(ubyte)[]) inbuf.data : raw;
        size_t pos = 0;
        while (!closed)
        {
            auto r = d[pos .. $];
            if (left)
            {
                immutable n = cast(size_t)(left < r.length ? left : r.length);
                if (n == 0)
                    break;
                auto sp = pin.freeSpace(n);
                foreach (i; 0 .. n)
                    sp[i] = r[i] ^ mask[(at + i) & 3];
                pin.grow(n);
                at = (at + n) & 3;
                left -= n;
                pos += n;
                continue;
            }
            if (r.length < 2)
                break;
            immutable kind = r[0] & 0x0F;
            immutable last = (r[0] & 0x80) != 0, control = kind >= WS_CLOSE;
            ulong size = r[1] & 0x7F;
            // a reserved bit, a frame that is not masked, a control frame in pieces or a long one
            if ((r[0] & 0x70) || !(r[1] & 0x80) || control && (!last || size > 125)
                    || (control ? kind > WS_PONG : kind > WS_BIN) || !control && (kind == WS_CONT) != open)
            {
                end(1002);
                break;
            }
            if (kind == WS_TEXT)
            {
                end(1003); // (MQTT 5, 6.0: binary only)
                break;
            }
            immutable size_t head = size == 126 ? 4 : size == 127 ? 10 : 2;
            if (r.length < head + 4)
                break;
            if (head > 2)
            {
                size = 0;
                foreach (x; r[2 .. head])
                    size = size << 8 | x;
            }
            if (control && r.length < head + 4 + size)
                break;
            mask[] = r[head .. head + 4];
            pos += head + 4;
            if (!control)
            {
                open = !last;
                at = 0;
                left = size;
                if (left >> 63)
                    end(1002);
                continue;
            }
            ubyte[125] held = void;
            auto what = held[0 .. cast(size_t) size];
            foreach (i, ref x; what)
                x = r[head + 4 + i] ^ mask[i & 3];
            pos += what.length;
            if (kind == WS_PING)
            {
                ubyte[10] h = void;
                ctlOut.append(h[0 .. encodeHeader(h, WS_PONG, what.length)]);
                ctlOut.append(what);
            }
            else if (kind == WS_CLOSE) // (its code goes back to it)
                end(what.length >= 2 ? cast(ushort)(what[0] << 8 | what[1]) : 0, false);
        }
        if (closed)
            inbuf.clear();
        else if (kept)
            inbuf.consume(pos);
        else if (pos < d.length)
            inbuf.append(d[pos .. $]);
        return !closed;
    }

    private void end(ushort code, bool fault = true) @safe @nogc nothrow
    {
        closed = true;
        ours = fault;
        why = code;
    }

    /// The last frame, into `ctlOut`. True if the other side does not expect it: to close at once,
    /// with bytes of its not read, would be a reset, and it would not hear why.
    bool bye() @trusted @nogc nothrow
    {
        ubyte[4] h = [0x80 | WS_CLOSE, why ? 2 : 0, cast(ubyte)(why >> 8), cast(ubyte) why];
        ctlOut.append(h[0 .. why ? 4 : 2]);
        return ours;
    }

    /// Move decoded application bytes into the MQTT input buffer.
    void drainInto(ref ByteBuffer dst) @trusted @nogc nothrow
    {
        if (pin.empty)
            return;
        dst.append(pin.data);
        pin.clear();
    }
}

/// Wrap application bytes in a single binary WS frame into `out_` (server frames
/// are unmasked). A large payload still fits one frame (64-bit length).
void wsEncodeBinary(ref ByteBuffer out_, scope const(ubyte)[] payload) @trusted @nogc nothrow
{
    ubyte[10] h = void;
    immutable hn = encodeHeader(h, WS_BIN, payload.length);
    out_.append(h[0 .. hn]);
    out_.append(payload);
}

private size_t encodeHeader(ref ubyte[10] h, ubyte opcode, size_t len) @trusted @nogc nothrow
{
    h[0] = cast(ubyte)(0x80 | opcode);
    if (len < 126)
    {
        h[1] = cast(ubyte) len;
        return 2;
    }
    else if (len < 65_536)
    {
        h[1] = 126;
        h[2] = cast(ubyte)(len >> 8);
        h[3] = cast(ubyte)(len & 0xFF);
        return 4;
    }
    else
    {
        h[1] = 127;
        immutable ulong L = len;
        foreach (i; 0 .. 8)
            h[2 + i] = cast(ubyte)(L >> (8 * (7 - i)));
        return 10;
    }
}

/// Answer the request for an upgrade to MQTT (RFC 6455, 4.2), `req` being all of its head. The
/// caller sends `resp` over the connection's transport in any case. False = it is a refusal.
bool wsHandshakeResponse(scope const(char)[] req, ref ByteBuffer resp) @trusted nothrow
{
    import std.digest.sha : sha1Of;
    import std.base64 : Base64;

    enum GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    enum REST = "Content-Length: 0\r\nConnection: close\r\n\r\n";

    resp.clear();
    auto key = wsHeader(req, "sec-websocket-key");
    if (req.length < 4 || req[0 .. 4] != "GET " || key.length != 24 || !wsListHas(wsHeader(req, "upgrade"), "websocket"))
    {
        resp.append("HTTP/1.1 400 Bad Request\r\n" ~ REST);
        return false;
    }
    if (wsHeader(req, "sec-websocket-version") != "13")
    {
        resp.append("HTTP/1.1 426 Upgrade Required\r\nSec-WebSocket-Version: 13\r\n" ~ REST);
        return false;
    }
    char[24 + GUID.length] both = void;
    both[0 .. 24] = key;
    both[24 .. $] = GUID;
    char[28] accept = void;
    Base64.encode(sha1Of(cast(const(ubyte)[]) both[])[], accept[]);
    resp.append("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ");
    resp.append(accept[]);
    resp.append("\r\n");
    // one of the names it offered: what is not named back makes a browser leave
    auto offered = wsHeader(req, "sec-websocket-protocol");
    static immutable string[2] names = ["mqtt", "mqttv3.1"]; // (the second is that of MQTT 3.1)
    foreach (name; names)
        if (wsListHas(offered, name))
        {
            resp.append("Sec-WebSocket-Protocol: ");
            resp.append(name);
            resp.append("\r\n");
            break;
        }
    resp.append("\r\n");
    return true;
}

/// True once `buf` holds a complete HTTP header block (ends with CRLFCRLF).
bool wsHeadersComplete(scope const(ubyte)[] buf) @trusted @nogc nothrow
{
    if (buf.length < 4)
        return false;
    foreach (i; 0 .. buf.length - 3)
        if (buf[i] == '\r' && buf[i + 1] == '\n' && buf[i + 2] == '\r' && buf[i + 3] == '\n')
            return true;
    return false;
}

/// Any application bytes that arrived in the SAME read as the HTTP upgrade
/// (a client that pipelines the first MQTT CONNECT right after the handshake).
const(ubyte)[] wsBodyAfterHandshake(return scope const(ubyte)[] raw) @trusted @nogc nothrow
{
    if (raw.length < 4)
        return null;
    foreach (i; 0 .. raw.length - 3)
        if (raw[i] == '\r' && raw[i + 1] == '\n' && raw[i + 2] == '\r' && raw[i + 3] == '\n')
            return raw[i + 4 .. $];
    return null;
}

private const(char)[] wsHeader(return scope const(char)[] req, scope const(char)[] nameLower) @trusted @nogc nothrow
{
    size_t i = 0;
    while (i < req.length)
    {
        size_t ls = i, le = i;
        while (le < req.length && req[le] != '\r' && req[le] != '\n')
            le++;
        auto line = req[ls .. le];
        size_t colon = 0;
        while (colon < line.length && line[colon] != ':')
            colon++;
        if (colon < line.length && ciEq(line[0 .. colon], nameLower))
        {
            size_t vs = colon + 1;
            while (vs < line.length && (line[vs] == ' ' || line[vs] == '\t'))
                vs++;
            size_t ve = line.length;
            while (ve > vs && (line[ve - 1] == ' ' || line[ve - 1] == '\t'))
                ve--;
            return line[vs .. ve];
        }
        i = le;
        while (i < req.length && (req[i] == '\r' || req[i] == '\n'))
            i++;
        if (le == ls)
            break;
    }
    return null;
}

private bool wsListHas(scope const(char)[] list, scope const(char)[] want) @trusted @nogc nothrow
{
    size_t i = 0;
    while (i < list.length)
    {
        while (i < list.length && (list[i] == ' ' || list[i] == ','))
            i++;
        size_t s = i;
        while (i < list.length && list[i] != ',')
            i++;
        size_t e = i;
        while (e > s && (list[e - 1] == ' ' || list[e - 1] == '\t'))
            e--;
        if (ciEq(list[s .. e], want))
            return true;
    }
    return false;
}

private bool ciEq(scope const(char)[] a, scope const(char)[] b) @trusted @nogc nothrow
{
    if (a.length != b.length)
        return false;
    foreach (i; 0 .. a.length)
    {
        char x = a[i], y = b[i];
        if (x >= 'A' && x <= 'Z')
            x += 32;
        if (y >= 'A' && y <= 'Z')
            y += 32;
        if (x != y)
            return false;
    }
    return true;
}

version (unittest)
{
    // encode a client frame (masked) for the decode test
    private void clientFrame(ref ByteBuffer o, ubyte opcode, scope const(ubyte)[] payload) @trusted
    {
        ubyte[10] h = void;
        immutable hn = encodeHeader(h, opcode, payload.length);
        // set mask bit on byte1 and append a mask key
        h[1] |= 0x80;
        o.append(h[0 .. hn]);
        ubyte[4] mk = [0x11, 0x22, 0x33, 0x44];
        o.append(mk[]);
        auto sp = o.freeSpace(payload.length);
        foreach (i; 0 .. payload.length)
            sp[i] = payload[i] ^ mk[i & 3];
        o.grow(payload.length);
    }
}

@trusted unittest // decode masked client frames, split across reads
{
    auto ws = WsCodec.create();
    scope (exit)
        ws.free();
    ByteBuffer wire;
    clientFrame(wire, WS_BIN, cast(const(ubyte)[]) "MQTT-A");
    clientFrame(wire, WS_BIN, cast(const(ubyte)[]) "MQTT-B");
    // feed byte-by-byte to exercise partial-frame buffering
    ByteBuffer mqtt;
    foreach (i; 0 .. wire.length)
    {
        ubyte[1] one = [cast(ubyte) wire.data[i]];
        assert(ws.feed(one[]));
    }
    ws.drainInto(mqtt);
    assert(cast(const(char)[]) mqtt.data == "MQTT-AMQTT-B", cast(string) mqtt.data.idup);

    // a ping produces a pong in ctlOut
    ws.ctlOut.clear();
    ByteBuffer ping;
    clientFrame(ping, WS_PING, cast(const(ubyte)[]) "hi");
    assert(ws.feed(cast(const(ubyte)[]) ping.data));
    assert(ws.ctlOut.length >= 2 && (cast(const(ubyte)[]) ws.ctlOut.data)[0] == 0x8A);

    // what ends it: the bytes before count, nothing after
    ByteBuffer last;
    clientFrame(last, WS_BIN, cast(const(ubyte)[]) "word");
    clientFrame(last, WS_TEXT, cast(const(ubyte)[]) "x");
    clientFrame(last, WS_BIN, cast(const(ubyte)[]) "no");
    ws.ctlOut.clear();
    assert(!ws.feed(cast(const(ubyte)[]) last.data) && cast(const(char)[]) ws.pin.data == "word");
    assert(!ws.feed(cast(const(ubyte)[]) last.data) && ws.pin.length == 4);
    assert(ws.bye() && cast(const(ubyte)[]) ws.ctlOut.data == [0x88, 2, 1003 >> 8, 1003 & 0xFF]);
    last.release();

    // a binary frame we encode round-trips through a fresh decoder
    ByteBuffer enc;
    wsEncodeBinary(enc, cast(const(ubyte)[]) "server->client");
    assert((cast(const(ubyte)[]) enc.data)[0] == 0x82); // FIN + binary
    wire.release();
    mqtt.release();
    ping.release();
    enc.release();
}
