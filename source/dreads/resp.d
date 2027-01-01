module dreads.resp;

import dreads.hot : hotText;

// RESP2 parser + encoder, fully @nogc.
// The parser is zero-copy: RVal strings are slices into the input buffer,
// valid until the buffer is consumed. Arrays are allocated from an Arena.
// Incomplete input is a status, not an error — the caller waits for more bytes.


import dreads.mem;
import core.stdc.string : memcpy;

public enum RType : ubyte
{
    Null,
    SimpleString,
    Error,
    Integer,
    BulkString,
    Array
}

public struct RVal
{
    RType type;
    union
    {
        long integer;
        const(char)[] str;
        RVal[] arr;
    }
}

public enum ParseStatus : ubyte
{
    ok,
    incomplete,
    protocolError,
    unbalanced, // a quote of an inline command that is not closed, or with something right after it
    quoted, // ok: an inline command with quotes. After its arguments, one more: the same command as RESP, which they are in
}

// Redis's own limits: 512MB per bulk string, 1M elements per multibulk.
private enum MAX_BULK = 512L * 1024 * 1024;
private enum MAX_ARRAY = 1024L * 1024;

private ptrdiff_t findCRLF(scope const(ubyte)[] buf, size_t from) @nogc nothrow
{
    if (buf.length < 2 || from + 1 >= buf.length)
        return -1;
    foreach (i; from .. buf.length - 1)
    {
        if (buf[i] == '\r' && buf[i + 1] == '\n')
            return i;
    }
    return -1;
}

// SINGLE PASS: parse the digits AND find the terminating CRLF in one scan over the
// length header — the old version did a separate findCRLF scan then a second digit
// loop over the same bytes, and this runs ~4x per command (array header + one per
// bulk), part of parseValue's ~6.9% self on the SET path (perf).
private ParseStatus parseLineInt(scope const(ubyte)[] buf, ref size_t pos, out long value) @nogc nothrow
{
    size_t i = pos;
    bool neg = false;
    if (i < buf.length && (buf[i] == '-' || buf[i] == '+'))
    {
        neg = buf[i] == '-';
        i++;
    }
    long v = 0;
    bool anyDigit = false;
    for (; i < buf.length; i++)
    {
        immutable ubyte c = buf[i];
        if (c >= '0' && c <= '9')
        {
            // far above any valid length header; prevents silent wrap-around
            if (v > 100_000_000_000_000_000)
                return ParseStatus.protocolError;
            v = v * 10 + (c - '0');
            anyDigit = true;
        }
        else if (c == '\r')
        {
            if (i + 1 >= buf.length)
                return ParseStatus.incomplete; // partial CRLF: need the '\n'
            if (buf[i + 1] != '\n' || !anyDigit)
                return ParseStatus.protocolError;
            value = neg ? -v : v;
            pos = i + 2;
            return ParseStatus.ok;
        }
        else
            return ParseStatus.protocolError; // non-digit before CRLF
    }
    return ParseStatus.incomplete; // no CRLF yet
}

// The common array element, parsed without the general machinery: a bulk string
// `$<1-9 digits>\r\n<bytes>\r\n` that is wholly in `buf`. On true, `val` is set
// and `pos` is past it. ANYTHING else — a null, a sign, a longer length, a
// missing byte, a bad terminator — returns false with nothing touched, and the
// caller runs the general parser, so every verdict (incomplete / protocol error)
// stays the general parser's.
private bool parseBulkFast(scope const(ubyte)[] buf, ref size_t pos, ref RVal val) @trusted @nogc nothrow pure
{
    enum ushort CRLF = 0x0A0D; // "\r\n" as one little-endian load
    static ushort w16(const(ubyte)* q) @trusted pure nothrow @nogc
    {
        return *cast(const(ushort)*) q;
    }

    immutable len = buf.length;
    const(ubyte)* b = buf.ptr;
    size_t i = pos;
    if (len < 4 || i > len - 4 || b[i] != '$')
        return false;
    size_t n = cast(uint)(b[i + 1] - '0');
    if (n > 9)
        return false;
    i += 2;
    if (w16(b + i) != CRLF) // more than one digit (or junk the checks below decline)
    {
        immutable lim = len - i > 8 ? i + 8 : len;
        while (i < lim)
        {
            immutable d = cast(uint)(b[i] - '0');
            if (d > 9)
                break;
            n = n * 10 + d;
            ++i;
        }
    }
    // the header's CRLF, the payload and its CRLF must all be here
    if (n > MAX_BULK || len - i < n + 4)
        return false;
    if (w16(b + i) != CRLF)
        return false;
    i += 2;
    if (w16(b + i + n) != CRLF)
        return false;
    val.type = RType.BulkString;
    val.str = (cast(const(char)*)(b + i))[0 .. n];
    pos = i + n + 2;
    return true;
}

unittest
{
    static bool fast(string s, ref size_t pos, ref RVal v)
    {
        return parseBulkFast(cast(const(ubyte)[]) s, pos, v);
    }

    RVal v;
    size_t pos = 0;
    assert(fast("$3\r\nGET\r\n$0\r\n\r\n", pos, v) && v.str == "GET" && pos == 9);
    assert(fast("$3\r\nGET\r\n$0\r\n\r\n", pos, v) && v.str == "" && pos == 15);
    pos = 0;
    assert(fast("$012\r\nabcdefghijkl\r\n", pos, v) && v.str == "abcdefghijkl");
    // everything the general parser must rule on is declined, pos untouched
    foreach (bad; ["", "$", "$3", "$3\r", "$3\r\n", "$3\r\nGE", "$3\r\nGET", "$3\r\nGET\r",
            "$3\r\nGETxx", "$-1\r\n", "$+3\r\nGET\r\n", "$3x\r\nGET\r\n", "$3\n\rGET\r\n",
            "$1234567890\r\n", ":3\r\n", "*1\r\n$1\r\na\r\n", "$999999999\r\nab\r\n"])
    {
        pos = 0;
        assert(!fast(bad, pos, v) && pos == 0, bad);
    }
}

/// Parses one RESP value starting at buf[pos]. On ok, advances pos past it.
/// On incomplete/protocolError, pos is left untouched.
// Max nesting for a request. Real commands are a FLAT array of bulk strings
// (depth 1); this bounds the recursion so a crafted deeply-nested multibulk
// (`*1\r\n*1\r\n*1\r\n...`) can neither overflow the native stack nor allocate an
// RVal array per level without limit (an unauthenticated remote DoS). 16 leaves
// ample margin over any legitimate use.
private enum MAX_DEPTH = 16;

/// Is `.str` what it has? (A client may send an argument as `+text`: it is taken, and logged as it came.)
private bool isText(const ref RVal v) @nogc nothrow pure @safe
{
    return v.type == RType.BulkString || v.type == RType.SimpleString || v.type == RType.Error;
}

/// A command, as a log, a snapshot or another shard brings it: a list of strings, at least one. `RVal` is a
/// union: who takes `.str` of what is a number or a list has an address that whoever wrote it chose.
@hotText
public ParseStatus parseCommand(scope const(ubyte)[] buf, ref size_t pos, ref Arena arena, out RVal cmd) @nogc nothrow
{
    if (pos >= buf.length)
        return ParseStatus.incomplete;
    if (buf[pos] == '*')
        return parseArray!true(buf, pos, arena, cmd, 0);
    // a command in a line, as somebody typed it: logs have it as it came. With a quote in it, it is from a
    // version that knew nothing of them (up to 0.13.1; the others write it as RESP): a character like any other
    import std.algorithm.comparison : among;

    immutable st = buf[pos].among('+', '-', ':', '$') ? parseValue(buf, pos, arena, cmd) : parseInline!false(
            buf, pos, arena, cmd);
    return st == ParseStatus.ok && (cmd.type != RType.Array || cmd.arr.length == 0) ? ParseStatus.protocolError : st;
}

@("resp.a_command_is_a_list_of_strings")
unittest
{
    Arena a;
    foreach (t; ["*-1\r\n", "*0\r\n", "$-1\r\n", "+x\r\n", ":1\r\n", "*1\r\n:1\r\n", "*1\r\n*1\r\n$1\r\na\r\n", "*2\r\n$1\r\na\r\n$-1\r\n"])
    {
        RVal c;
        size_t pos;
        assert(parseCommand(cast(const(ubyte)[]) t, pos, a, c) == ParseStatus.protocolError, t);
    }
    RVal c;
    size_t pos;
    assert(parseCommand(cast(const(ubyte)[]) "*2\r\n$1\r\na\r\n$0\r\n\r\n", pos, a, c) == ParseStatus.ok);
    pos = 0;
    assert(parseCommand(cast(const(ubyte)[]) "*3\r\n+SET\r\n-a\r\n+b\r\n", pos, a, c) == ParseStatus.ok && c.arr[2].str == "b");
    pos = 0;
    assert(parseCommand(cast(const(ubyte)[]) "SET a b\r\n", pos, a, c) == ParseStatus.ok && c.arr.length == 3 && c.arr[2].str == "b");
    // what versions without quotes wrote
    foreach (t; [`don't`, `"a`, `"\x41\n"`, `'a'b`, `"`])
    {
        pos = 0;
        assert(parseCommand(cast(const(ubyte)[])("SET a " ~ t ~ "\r\n"), pos, a, c) == ParseStatus.ok && pos == t.length + 8);
        assert(c.arr.length == 3 && c.arr[2].str == t);
    }
}

@hotText
public ParseStatus parseValue(scope const(ubyte)[] buf, ref size_t pos,
        ref Arena arena, out RVal val, int depth = 0) @nogc nothrow
{
    if (pos >= buf.length)
        return ParseStatus.incomplete;
    if (depth > MAX_DEPTH)
        return ParseStatus.protocolError; // nesting bomb: reject, don't recurse

    char t = cast(char) buf[pos];
    switch (t)
    {
    case '+':
    case '-':
        {
            auto end = findCRLF(buf, pos + 1);
            if (end < 0)
                return ParseStatus.incomplete;
            val.type = t == '+' ? RType.SimpleString : RType.Error;
            val.str = cast(const(char)[]) buf[pos + 1 .. end];
            pos = end + 2;
            return ParseStatus.ok;
        }
    case ':':
        {
            size_t p = pos + 1;
            long v;
            auto st = parseLineInt(buf, p, v);
            if (st != ParseStatus.ok)
                return st;
            val.type = RType.Integer;
            val.integer = v;
            pos = p;
            return ParseStatus.ok;
        }
    case '$':
        {
            size_t p = pos + 1;
            long n;
            auto st = parseLineInt(buf, p, n);
            if (st != ParseStatus.ok)
                return st;
            if (n == -1)
            {
                val.type = RType.Null;
                pos = p;
                return ParseStatus.ok;
            }
            if (n < 0 || n > MAX_BULK)
                return ParseStatus.protocolError;
            if (p + n + 2 > buf.length)
                return ParseStatus.incomplete;
            const s = buf.ptr + p; // (n + 2 bytes from there are in `buf`: just looked at)
            if (s[cast(size_t) n] != '\r' || s[cast(size_t) n + 1] != '\n')
                return ParseStatus.protocolError;
            val.type = RType.BulkString;
            val.str = (cast(const(char)*) s)[0 .. cast(size_t) n];
            pos = p + n + 2;
            return ParseStatus.ok;
        }
    case '*':
        return parseArray!false(buf, pos, arena, val, depth);
    default:
        // (a line stands for a whole command, never for an argument of one)
        return depth ? ParseStatus.protocolError : parseInline(buf, pos, arena, val);
    }
}

// The list at `pos`; with `command`, one of strings and nothing else, at least one.
pragma(inline, true)
private ParseStatus parseArray(bool command)(scope const(ubyte)[] buf, ref size_t pos, ref Arena arena, ref RVal val, int depth) @nogc nothrow
{
    size_t p = pos + 1;
    long n;
    ParseStatus st;
    // `*<one digit>\r\n`, nearly every command: no general integer parse
    const b = buf.ptr + pos; // (read behind the look at the length only)
    if (buf.length - pos >= 4 && cast(uint)(b[1] - '0') <= 9 && b[2] == '\r' && b[3] == '\n')
    {
        n = b[1] - '0';
        p = pos + 4;
    }
    else
    {
        st = parseLineInt(buf, p, n);
        if (st != ParseStatus.ok)
            return st;
    }
    static if (command)
        if (n < 1)
            return ParseStatus.protocolError;
    if (n == -1)
    {
        val.type = RType.Null;
        pos = p;
        return ParseStatus.ok;
    }
    if (n < 0 || n > MAX_ARRAY)
        return ParseStatus.protocolError;
    auto items = arena.allocArray!RVal(cast(size_t) n);
    foreach (ref item; items)
    {
        // a command's arguments: complete bulk strings with a plain length
        if (parseBulkFast(buf, p, item))
            continue;
        st = parseValue(buf, p, arena, item, depth + 1);
        if (st != ParseStatus.ok)
            return st;
        static if (command)
            if (!item.isText)
                return ParseStatus.protocolError;
    }
    val.type = RType.Array;
    val.arr = items;
    pos = p;
    return ParseStatus.ok;
}

/// What is wrong with a request that parseValue refused, in Redis' words. `buf` begins with it.
public void repProtocolError(ref ByteBuffer o, scope const(ubyte)[] buf) @nogc nothrow
{
    enum E = "ERR Protocol error: ";
    if (buf.length == 0 || buf[0] != '*')
        return repError(o, buf.length && (buf[0] == '$' || buf[0] == ':') ? "ERR Protocol error" : E ~ "too big inline request");
    size_t p = 1;
    long n;
    if (parseLineInt(buf, p, n) != ParseStatus.ok || n < 0 || n > MAX_ARRAY)
        return repError(o, E ~ "invalid multibulk length");
    foreach (_; 0 .. n)
    {
        if (p >= buf.length)
            break;
        if (buf[p] != '$')
        {
            char[E.length + 21] t = E ~ "expected '$', got '?'";
            t[$ - 2] = buf[p];
            return repError(o, t[]); // (a line end in it becomes a space)
        }
        long len;
        p++;
        if (parseLineInt(buf, p, len) != ParseStatus.ok || len < 0 || len > MAX_BULK)
            return repError(o, E ~ "invalid bulk length");
        p += len + 2;
    }
    repError(o, "ERR Protocol error");
}

// Redis inline commands: a request line that does not start with a RESP marker
// is a plain, whitespace-separated command (e.g. "PING\r\n", "SET k v\r\n").
// Terminated by \n; a preceding \r is trimmed. Zero-copy — each token is a slice
// into the buffer. Capped like Redis to reject an unbounded line with no newline.
private enum MAX_INLINE = 64 * 1024;

private ParseStatus parseInline(bool quotes = true)(scope const(ubyte)[] buf, ref size_t pos,
        ref Arena arena, out RVal val) @nogc nothrow
{
    size_t nl = pos;
    while (nl < buf.length && buf[nl] != '\n')
        nl++;
    if (nl >= buf.length) // no line terminator yet
        return buf.length - pos > MAX_INLINE ? ParseStatus.protocolError : ParseStatus.incomplete;
    size_t stop = nl;
    if (stop > pos && buf[stop - 1] == '\r')
        stop--; // trim the CR of CRLF

    static bool isSpace(ubyte c) @nogc nothrow
    {
        return c == ' ' || c == '\t';
    }

    static if (quotes)
        foreach (c; buf[pos .. stop])
            if (c == '"' || c == '\'')
            {
                immutable st = parseQuoted(buf[pos .. stop], arena, val);
                if (st == ParseStatus.quoted)
                    pos = nl + 1;
                return st;
            }

    size_t count = 0, i = pos;
    while (i < stop) // count whitespace-separated tokens
    {
        while (i < stop && isSpace(buf[i]))
            i++;
        if (i >= stop)
            break;
        count++;
        while (i < stop && !isSpace(buf[i]))
            i++;
    }

    auto items = arena.allocArray!RVal(count);
    size_t idx = 0;
    i = pos;
    while (i < stop && idx < count)
    {
        while (i < stop && isSpace(buf[i]))
            i++;
        if (i >= stop)
            break;
        immutable s = i;
        while (i < stop && !isSpace(buf[i]))
            i++;
        items[idx].type = RType.BulkString;
        items[idx].str = cast(const(char)[]) buf[s .. i];
        idx++;
    }
    val.type = RType.Array;
    val.arr = items;
    pos = nl + 1; // consume through the newline
    return ParseStatus.ok;
}

/// An inline command with quotes. In "" there are \n \r \t \b \a \xHH, and any other character after a \ is
/// itself; in '' only \' is. What a line has thus is not what goes to a log or to another shard: the command
/// is written anew, as RESP (the last item), and its arguments are slices of that.
private ParseStatus parseQuoted(scope const(ubyte)[] line, ref Arena arena, out RVal val) @nogc nothrow
{
    static int hex(ubyte c) @nogc nothrow
    {
        return c >= '0' && c <= '9' ? c - '0' : (c | 0x20) >= 'a' && (c | 0x20) <= 'f' ? (c | 0x20) - 'a' + 10 : -1;
    }

    static bool space(ubyte c) @nogc nothrow
    {
        return c == ' ' || (c >= '\t' && c <= '\r');
    }

    /// The next argument, to `to` (what is not counted only, if null). False: there is none; `bad`: it is wrong.
    static bool next(scope const(ubyte)[] line, ref size_t i, ubyte* to, out size_t n, out bool bad) @nogc nothrow
    {
        while (i < line.length && space(line[i]))
            i++;
        if (i == line.length)
            return false;
        void put(ubyte c)
        {
            if (to !is null)
                to[n] = c;
            n++;
        }

        while (i < line.length && line[i] != ' ' && line[i] != '\t' && line[i] != '\r')
        {
            immutable q = line[i];
            if (q != '"' && q != '\'')
            {
                put(q);
                i++;
                continue;
            }
            for (i++;; i++)
            {
                if (i == line.length)
                {
                    bad = true;
                    return false;
                }
                ubyte c = line[i];
                if (c == q)
                    break;
                if (c == '\\' && i + 1 < line.length && (q == '"' || line[i + 1] == '\''))
                {
                    c = line[++i];
                    if (q == '"' && c == 'x' && i + 2 < line.length && hex(line[i + 1]) >= 0 && hex(line[i + 2]) >= 0)
                    {
                        c = cast(ubyte)(hex(line[i + 1]) << 4 | hex(line[i + 2]));
                        i += 2;
                    }
                    else if (q == '"')
                        c = c == 'n' ? '\n' : c == 'r' ? '\r' : c == 't' ? '\t' : c == 'b' ? '\b' : c == 'a' ? '\a' : c;
                }
                put(c);
            }
            i++;
            if (i < line.length && !space(line[i]))
            {
                bad = true;
                return false;
            }
            return true;
        }
        return true;
    }

    size_t i, n, argc, total;
    bool bad;
    char[20] num = void;
    while (next(line, i, null, n, bad))
    {
        argc++;
        total += n + 5 + num.length - formatLong(num, n);
    }
    if (bad)
        return ParseStatus.unbalanced;
    auto items = arena.allocArray!RVal(argc + 1);
    total += 3 + num.length - formatLong(num, argc);
    auto o = arena.allocArray!ubyte(total);
    size_t at;
    void head(char t, size_t v)
    {
        o[at++] = t;
        immutable from = formatLong(num, v);
        foreach (c; num[from .. $])
            o[at++] = c;
        o[at++] = '\r';
        o[at++] = '\n';
    }

    head('*', argc);
    i = 0;
    foreach (ref it; items[0 .. argc])
    {
        immutable from = i;
        cast(void) next(line, i, null, n, bad);
        head('$', n);
        i = from;
        cast(void) next(line, i, o.ptr + at, n, bad);
        it.type = RType.BulkString;
        it.str = cast(const(char)[]) o[at .. at + n];
        at += n;
        o[at++] = '\r';
        o[at++] = '\n';
    }
    items[argc].type = RType.BulkString;
    items[argc].str = cast(const(char)[]) o;
    val.type = RType.Array;
    val.arr = items;
    return ParseStatus.quoted;
}

// ---------------------------------------------------------------------------
// Encoder: replies are appended to a ByteBuffer.
// ---------------------------------------------------------------------------

/// Decimal digits of `v` written right-aligned into `tmp`; returns the start.
/// Hand-rolled because every reply carries at least one integer (a bulk length,
/// an array header, an INCR result) and libc's vfprintf costs ~3% of a GET.
private size_t formatLong(ref char[20] tmp, long v) @trusted @nogc nothrow pure
{
    size_t i = tmp.length;
    // negate in unsigned space so long.min (no positive twin) is exact
    ulong u = v < 0 ? 0UL - cast(ulong) v : cast(ulong) v;
    do
    {
        tmp.ptr[--i] = cast(char)('0' + u % 10); // (20 places: 19 digits and a sign)
        u /= 10;
    }
    while (u);
    if (v < 0)
        tmp.ptr[--i] = '-';
    return i;
}

@safe @nogc nothrow pure unittest
{
    char[20] t;
    assert(t[formatLong(t, 0) .. $] == "0");
    assert(t[formatLong(t, 7) .. $] == "7");
    assert(t[formatLong(t, -1) .. $] == "-1");
    assert(t[formatLong(t, 1_000_000) .. $] == "1000000");
    assert(t[formatLong(t, long.max) .. $] == "9223372036854775807");
    assert(t[formatLong(t, long.min) .. $] == "-9223372036854775808");
}

private void appendInt(ref ByteBuffer o, long v) @nogc nothrow
{
    char[20] tmp = void;
    immutable i = formatLong(tmp, v);
    o.append((tmp.ptr + i)[0 .. tmp.length - i]); // (i <= 20: formatLong)
}

@hotText
public void repSimple(ref ByteBuffer o, scope const(char)[] s) @nogc nothrow
{
    auto d = o.freeSpace(s.length + 3);
    if (d.length == 0)
        return; // OOM (as in repBulk)
    (() @trusted {
        d.ptr[0] = '+';
        memcpy(d.ptr + 1, s.ptr, s.length);
        d.ptr[s.length + 1] = '\r';
        d.ptr[s.length + 2] = '\n';
    })();
    o.grow(s.length + 3);
}

public void repError(ref ByteBuffer o, scope const(char)[] s) @nogc nothrow
{
    o.appendByte('-');
    appendLine(o, s);
}

/// `s` on one line of the answer: what a client sent may come back in it, and a line break
/// would end the reply there and begin another.
private void appendLine(ref ByteBuffer o, scope const(char)[] s) @nogc nothrow
{
    immutable at = o.length;
    o.append(s);
    foreach (ref ch; o.data[at .. $])
        if (ch == '\r' || ch == '\n')
            ch = ' ';
    o.append("\r\n");
}

/// repSimple of something that is not ours (a name, a text).
public void repSimpleData(ref ByteBuffer o, scope const(char)[] s) @nogc nothrow
{
    o.appendByte('+');
    appendLine(o, s);
}

@hotText
public void repInt(ref ByteBuffer o, long v) @nogc nothrow
{
    enum MOST = 1 + 20 + 2;
    auto d = o.freeSpace(MOST); // (at once, as in repBulk)
    if (d.length == 0)
        return;
    immutable n = (() @trusted {
        auto p = d.ptr;
        *p++ = ':';
        if (cast(ulong) v < 10) // most: how many were new
            *p++ = cast(ubyte)('0' + v);
        else
        {
            char[20] tmp = void;
            immutable i = formatLong(tmp, v);
            memcpy(p, tmp.ptr + i, tmp.length - i);
            p += tmp.length - i;
        }
        *p++ = '\r';
        *p++ = '\n';
        return p - d.ptr;
    })();
    o.grow(n);
}

/// A number as a string, as a command in the log has it.
public void repBulkNum(ref ByteBuffer o, ulong v) @nogc nothrow
{
    char[20] tmp = void;
    size_t i = tmp.length;
    do
    {
        tmp[--i] = cast(char)('0' + v % 10);
        v /= 10;
    }
    while (v);
    repBulk(o, tmp[i .. $]);
}

@hotText
public void repBulk(ref ByteBuffer o, scope const(char)[] s) @nogc nothrow
{
    // One reservation and direct writes — this is every GET's reply, and five
    // separate appends (each a reserve + a memcpy call) cost 3x the instructions.
    // 25 = '$' + up to 20 digits + two CRLFs.
    auto dst = o.freeSpace(s.length + 25);
    if (dst.length == 0)
        return; // OOM (tByteBufferOom set): drop the reply rather than overrun
    immutable n = s.length;
    immutable wrote = (() @trusted {
        ubyte* p = dst.ptr;
        *p++ = '$';
        if (n < 10)
            *p++ = cast(ubyte)('0' + n);
        else if (n < 100)
        {
            *p++ = cast(ubyte)('0' + n / 10);
            *p++ = cast(ubyte)('0' + n % 10);
        }
        else
        {
            char[20] tmp = void;
            immutable i = formatLong(tmp, cast(long) n);
            memcpy(p, tmp.ptr + i, tmp.length - i);
            p += tmp.length - i;
        }
        *p++ = '\r';
        *p++ = '\n';
        if (n)
            memcpy(p, s.ptr, n);
        p += n;
        *p++ = '\r';
        *p++ = '\n';
        return cast(size_t)(p - dst.ptr);
    })();
    o.grow(wrote);
}

unittest
{
    ByteBuffer o;
    repBulk(o, "");
    repBulk(o, "a");
    repBulk(o, "0123456789");
    char[100] c = 'x';
    repBulk(o, c[0 .. 99]);
    repBulk(o, c[]);
    string want = "$0\r\n\r\n$1\r\na\r\n$10\r\n0123456789\r\n$99\r\n";
    foreach (i; 0 .. 99)
        want ~= 'x';
    want ~= "\r\n$100\r\n";
    foreach (i; 0 .. 100)
        want ~= 'x';
    want ~= "\r\n";
    assert(cast(const(char)[]) o.data == want);
}

// Negotiated protocol version of the connection currently being served. The
// event loop is single-threaded, so a global set once per command dispatch is
// race-free (same pattern as the deferred keyspace-notify queue). 2 = RESP2
// (default), 3 = RESP3. Reply builders whose *shape* differs between versions
// consult this; pub/sub delivery to OTHER connections cannot use it (it frames
// per-subscriber — see repPushHeader / connSink).
// THREAD-LOCAL: the main loop, the raft apply thread and the Lua script thread
// each frame replies at their own connection's level without racing. (Was
// __gshared; that broke once scripts ran on a dedicated thread.)
public int gRespProto = 2;

public void repNullBulk(ref ByteBuffer o) @nogc nothrow
{
    o.append(gRespProto >= 3 ? "_\r\n" : "$-1\r\n");
}

/// Null in an array position. RESP2 uses the null *array* `*-1`; RESP3 unifies
/// all nulls to `_`.
public void repNullArray(ref ByteBuffer o) @nogc nothrow
{
    o.append(gRespProto >= 3 ? "_\r\n" : "*-1\r\n");
}

/// Map header: N field/value pairs follow (2N elements). RESP3 `%N`; RESP2
/// degrades to a flat array of 2N elements `*2N`.
public void repMapHeader(ref ByteBuffer o, size_t pairs) @nogc nothrow
{
    o.appendByte(gRespProto >= 3 ? '%' : '*');
    appendInt(o, cast(long)(gRespProto >= 3 ? pairs : pairs * 2));
    o.append("\r\n");
}

/// The module families dreads serves natively, as MODULE LIST and HELLO name
/// them: clients probe these (RedisVL gates on `search`, redis-py JSON on
/// `ReJSON`). Built in, so path and args are empty; vectorset reports 1 as
/// the built-in one does.
private struct ModuleInfo
{
    string name;
    long ver;
}

private immutable ModuleInfo[3] gModules = [
    {"search", 0}, {"ReJSON", 0}, {"vectorset", 1},
];

/// MODULE LIST / HELLO `modules`: an array of {name, ver, path, args} maps.
public void repModuleList(ref ByteBuffer o) @nogc nothrow
{
    import dreads.config : redisCompatVersionNum;

    repArrayHeader(o, gModules.length);
    foreach (ref m; gModules)
    {
        repMapHeader(o, 4);
        repBulk(o, "name");
        repBulk(o, m.name);
        repBulk(o, "ver");
        repInt(o, m.ver ? m.ver : redisCompatVersionNum);
        repBulk(o, "path");
        repBulk(o, "");
        repBulk(o, "args");
        repArrayHeader(o, 0);
    }
}

/// Set header: N unordered elements. RESP3 `~N`; RESP2 degrades to array `*N`.
/// XREAD's reply: a map from stream to entries, which RESP2 shows as pairs.
public void repStreamsHeader(ref ByteBuffer o, size_t streams) @nogc nothrow
{
    if (gRespProto >= 3)
        repMapHeader(o, streams);
    else
        repArrayHeader(o, streams);
}

/// One stream of it: name and number of entries, which follow.
public void repStreamHead(ref ByteBuffer o, scope const(char)[] name, size_t entries) @nogc nothrow
{
    if (gRespProto < 3)
        repArrayHeader(o, 2);
    repBulk(o, name);
    repArrayHeader(o, entries);
}

public void repSetHeader(ref ByteBuffer o, size_t n) @nogc nothrow
{
    o.appendByte(gRespProto >= 3 ? '~' : '*');
    appendInt(o, cast(long) n);
    o.append("\r\n");
}

/// Push header: out-of-band message (pub/sub, invalidation). RESP3 `>N`; RESP2
/// degrades to array `*N`. NOTE: this consults the global proto, so it is only
/// correct for the connection being served synchronously — pub/sub fan-out to
/// other connections frames per-subscriber in connSink, not here.
public void repPushHeader(ref ByteBuffer o, size_t n) @nogc nothrow
{
    o.appendByte(gRespProto >= 3 ? '>' : '*');
    appendInt(o, cast(long) n);
    o.append("\r\n");
}

/// Boolean. RESP3 `#t`/`#f`; RESP2 degrades to integer `:1`/`:0`.
public void repBool(ref ByteBuffer o, bool b) @nogc nothrow
{
    if (gRespProto >= 3)
        o.append(b ? "#t\r\n" : "#f\r\n");
    else
        o.append(b ? ":1\r\n" : ":0\r\n");
}

/// Big number (arbitrary-precision integer as decimal text). RESP3 `(digits`;
/// RESP2 degrades to a bulk string. `s` must be a valid signed decimal.
public void repBigNumber(ref ByteBuffer o, scope const(char)[] s) @nogc nothrow
{
    if (gRespProto >= 3)
    {
        o.appendByte('(');
        o.append(s);
        o.append("\r\n");
    }
    else
        repBulk(o, s);
}

/// Verbatim string with a 3-char format hint (e.g. "txt", "mkd"). RESP3
/// `=len\r\nfmt:payload`; RESP2 degrades to a plain bulk string of the payload.
public void repVerbatim(ref ByteBuffer o, scope const(char)[] fmt3, scope const(char)[] s) @nogc nothrow
{
    if (gRespProto >= 3)
    {
        o.appendByte('=');
        appendInt(o, cast(long)(s.length + 4)); // "fmt:" + payload
        o.append("\r\n");
        o.append(fmt3);
        o.appendByte(':');
        o.append(s);
        o.append("\r\n");
    }
    else
        repBulk(o, s);
}

/// Valkey's canonical container-command error: names the offending subcommand
/// and points at HELP. `parent` is the UPPERCASE command name (e.g. "CLIENT"),
/// `sub` is the subcommand token as the client typed it (truncated to 128, as
/// Valkey does with %.128s). See THIRD_PARTY_NOTICES.md.
public void repUnknownSubcommand(ref ByteBuffer o, scope const(char)[] parent,
        scope const(char)[] sub) @nogc nothrow
{
    o.append("-ERR unknown subcommand or wrong number of arguments for '");
    foreach (ch; sub.length > 128 ? sub[0 .. 128] : sub)
        o.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
    o.append("'. Try ");
    o.append(parent);
    o.append(" HELP.\r\n");
}

/// Minimal "<CMD> HELP" reply: an array of status lines in Valkey's shape.
/// The first line is the one suites pattern-match ("*<CMD> <subcommand> *").
public void repHelp(string cmd)(ref ByteBuffer o) @nogc nothrow
{
    enum header = cmd ~ " <subcommand> [<arg> [value] [opt] ...]. Subcommands are:";
    repArrayHeader(o, 3);
    repSimple(o, header);
    repSimple(o, "HELP");
    repSimple(o, "    Print this help.");
}

public void repArrayHeader(ref ByteBuffer o, size_t n) @nogc nothrow
{
    enum MOST = 1 + 20 + 2;
    auto d = o.freeSpace(MOST); // (at once, as in repBulk)
    if (d.length == 0)
        return;
    immutable wrote = (() @trusted {
        auto p = d.ptr;
        *p++ = '*';
        if (n < 10)
            *p++ = cast(ubyte)('0' + n);
        else
        {
            char[20] tmp = void;
            immutable i = formatLong(tmp, cast(long) n);
            memcpy(p, tmp.ptr + i, tmp.length - i);
            p += tmp.length - i;
        }
        *p++ = '\r';
        *p++ = '\n';
        return p - d.ptr;
    })();
    o.grow(wrote);
}

/// Generic encoder (round-trips parseValue output).
public void encode(ref ByteBuffer o, const ref RVal v) @nogc nothrow
{
    final switch (v.type)
    {
    case RType.Null:
        repNullBulk(o);
        break;
    case RType.SimpleString:
        repSimple(o, v.str);
        break;
    case RType.Error:
        repError(o, v.str);
        break;
    case RType.Integer:
        repInt(o, v.integer);
        break;
    case RType.BulkString:
        repBulk(o, v.str);
        break;
    case RType.Array:
        repArrayHeader(o, v.arr.length);
        foreach (ref e; v.arr)
            encode(o, e);
        break;
    }
}

// ---------------------------------------------------------------------------
// Tests (GC is fine inside unittest blocks; the API under test is @nogc).
// ---------------------------------------------------------------------------

version (unittest)
{
    private RVal parseOne(string input, ref Arena arena, ParseStatus expected = ParseStatus.ok,
            size_t expectedConsumed = size_t.max)
    {
        RVal v;
        size_t pos = 0;
        auto st = parseValue(cast(const(ubyte)[]) input, pos, arena, v);
        assert(st == expected);
        if (expected == ParseStatus.ok || expected == ParseStatus.quoted)
            assert(pos == (expectedConsumed == size_t.max ? input.length : expectedConsumed));
        else
            assert(pos == 0);
        return v;
    }
}

unittest // a line among the arguments of a command, with quotes or without
{
    Arena a;
    foreach (bad; ["*1\r\n\"a\"\r\n", "*2\r\n$1\r\na\r\n'b c'\r\n", "*1\r\nfoo\r\n", "*1\r\n\r\n", "*1\r\n*1\r\nfoo\r\n"])
        parseOne(bad, a, ParseStatus.protocolError);
    static string told(string bad)
    {
        ByteBuffer o;
        scope (exit)
            o.release();
        repProtocolError(o, cast(const(ubyte)[]) bad);
        return (cast(const(char)[]) o.data).idup;
    }

    assert(told("*1\r\n\"a\"\r\n") == "-ERR Protocol error: expected '$', got '\"'\r\n");
    assert(told("*2\r\n$4\r\nPING\r\n\r\n") == "-ERR Protocol error: expected '$', got ' '\r\n");
    assert(told("*x\r\n") == "-ERR Protocol error: invalid multibulk length\r\n");
    assert(told("*1\r\n$x\r\n") == "-ERR Protocol error: invalid bulk length\r\n");
    assert(told("*1\r\n$-7\r\n") == "-ERR Protocol error: invalid bulk length\r\n");
}

unittest // scalars
{
    Arena a;
    auto v = parseOne("+OK\r\n", a);
    assert(v.type == RType.SimpleString && v.str == "OK");

    v = parseOne("-ERR something\r\n", a);
    assert(v.type == RType.Error && v.str == "ERR something");

    v = parseOne(":-12345\r\n", a);
    assert(v.type == RType.Integer && v.integer == -12_345);

    v = parseOne("$5\r\nhello\r\n", a);
    assert(v.type == RType.BulkString && v.str == "hello");

    v = parseOne("$0\r\n\r\n", a);
    assert(v.type == RType.BulkString && v.str == "");

    v = parseOne("$-1\r\n", a);
    assert(v.type == RType.Null);

    // bulk strings are binary-safe: CRLF and NUL inside are data
    v = parseOne("$12\r\nhello\r\nwor\0d\r\n", a);
    assert(v.type == RType.BulkString && v.str == "hello\r\nwor\0d");
}

unittest // arrays
{
    Arena a;
    auto v = parseOne("*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n", a);
    assert(v.type == RType.Array && v.arr.length == 2);
    assert(v.arr[0].str == "foo" && v.arr[1].str == "bar");

    v = parseOne("*0\r\n", a);
    assert(v.type == RType.Array && v.arr.length == 0);

    v = parseOne("*-1\r\n", a);
    assert(v.type == RType.Null);

    // nested with mixed types
    v = parseOne("*3\r\n:1\r\n*2\r\n+a\r\n-e\r\n$-1\r\n", a);
    assert(v.type == RType.Array && v.arr.length == 3);
    assert(v.arr[0].integer == 1);
    assert(v.arr[1].type == RType.Array && v.arr[1].arr[1].type == RType.Error);
    assert(v.arr[2].type == RType.Null);

    // deep nesting (the old "insane" case, with valid CRLF terminators)
    v = parseOne("*1\r\n*1\r\n*1\r\n*1\r\n*2\r\n$6\r\nhello\n\r\n:-1\r\n", a);
    foreach (_; 0 .. 4)
    {
        assert(v.type == RType.Array && v.arr.length == 1);
        v = v.arr[0];
    }
    assert(v.arr.length == 2 && v.arr[0].str == "hello\n" && v.arr[1].integer == -1);

    // Red-team (DoS): nesting past MAX_DEPTH is REJECTED, not recursed — a
    // `*1\r\n*1\r\n...` bomb must never overflow the native stack or allocate an
    // RVal array per level. ~40 levels (well past MAX_DEPTH) + a leaf.
    {
        string bomb;
        foreach (_; 0 .. 40)
            bomb ~= "*1\r\n";
        bomb ~= ":1\r\n";
        cast(void) parseOne(bomb, a, ParseStatus.protocolError);
    }
    // and a legitimately-shallow multibulk (a real command) still parses fine
    v = parseOne("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", a);
    assert(v.type == RType.Array && v.arr.length == 2 && v.arr[0].str == "GET");
}

unittest // inline commands (Redis inline protocol): non-'*' line -> whitespace split
{
    Arena a;
    auto v = parseOne("PING\r\n", a);
    assert(v.type == RType.Array && v.arr.length == 1 && v.arr[0].str == "PING");
    assert(v.arr[0].type == RType.BulkString);

    // args + runs of whitespace collapse
    v = parseOne("  SET   k   v  \r\n", a);
    assert(v.arr.length == 3 && v.arr[0].str == "SET" && v.arr[1].str == "k" && v.arr[2].str == "v");

    // \n-only terminator (no \r), and tab as a separator
    v = parseOne("PING\n", a);
    assert(v.arr.length == 1 && v.arr[0].str == "PING");
    v = parseOne("GET\tfoo\r\n", a);
    assert(v.arr.length == 2 && v.arr[0].str == "GET" && v.arr[1].str == "foo");

    // blank line -> empty array (the server loop skips it, like Redis)
    v = parseOne("\r\n", a);
    assert(v.type == RType.Array && v.arr.length == 0);

    // no terminator yet -> incomplete, not a protocol error
    cast(void) parseOne("SET k v", a, ParseStatus.incomplete);
}

unittest // inline commands with quotes: the arguments, and the same as RESP
{
    Arena a;
    static struct Case
    {
        string line;
        string[] args;
    }

    foreach (c; [
        Case(`SET k "a b"`, ["SET", "k", "a b"]), Case(`SET k ""`, ["SET", "k", ""]),
        Case(`SET 'it\'s' "\x41\n\t\q\"\\"`, ["SET", "it's", "A\n\tq\"\\"]),
        Case(`  "SET"  '\n'  x"y z" `, ["SET", `\n`, "xy z"]), Case(`PING "\xZZ"`, ["PING", "xZZ"]),
    ])
    {
        auto v = parseOne(c.line ~ "\r\n", a, ParseStatus.quoted);
        auto resp = v.arr[$ - 1].str;
        v.arr = v.arr[0 .. $ - 1];
        assert(v.arr.length == c.args.length);
        foreach (i, x; v.arr)
        {
            assert(x.str == c.args[i]);
            assert(x.str.ptr >= resp.ptr && x.str.ptr + x.str.length < resp.ptr + resp.length);
        }
        RVal again;
        size_t pos;
        assert(parseValue(cast(const(ubyte)[]) resp, pos, a, again) == ParseStatus.ok && pos == resp.length);
        foreach (i, x; again.arr)
            assert(x.str == c.args[i]);
    }
    foreach (l; [`SET k "a`, `SET k 'a`, `SET k "a"b`, `SET k "a\"`, `"`])
        cast(void) parseOne(l ~ "\r\n", a, ParseStatus.unbalanced);
}

unittest // pipelined inline commands parse one at a time; inline + RESP interleave
{
    Arena a;
    RVal v;
    auto buf = cast(const(ubyte)[]) "MULTI\r\nSET k v\r\nINCR c\r\nEXEC\r\n";
    size_t pos = 0;
    foreach (w; ["MULTI", "SET", "INCR", "EXEC"])
    {
        assert(parseValue(buf, pos, a, v) == ParseStatus.ok);
        assert(v.type == RType.Array && v.arr[0].str == w);
    }
    assert(pos == buf.length);

    buf = cast(const(ubyte)[]) "PING\r\n*1\r\n$4\r\nPING\r\nPING\r\n";
    pos = 0;
    foreach (_; 0 .. 3)
        assert(parseValue(buf, pos, a, v) == ParseStatus.ok && v.arr[0].str == "PING");
    assert(pos == buf.length);
}

unittest // every proper prefix of a valid message is incomplete, never an error
{
    Arena a;
    string[] vectors = [
        "+OK\r\n", ":-42\r\n", "$5\r\nhello\r\n", "$-1\r\n",
        "*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n",
        "*2\r\n*1\r\n:1\r\n$4\r\nab\r\n\r\n",
    ];
    foreach (full; vectors)
    {
        foreach (cut; 0 .. full.length)
            cast(void) parseOne(full[0 .. cut], a, ParseStatus.incomplete);
        a.reset();
    }
}

unittest // protocol errors
{
    Arena a;
    // a bare non-'*' token with no newline is now an incomplete INLINE command
    // (wait for the line terminator), not a protocol error
    cast(void) parseOne("x", a, ParseStatus.incomplete);
    auto x = parseOne("x\r\n", a);
    assert(x.type == RType.Array && x.arr.length == 1 && x.arr[0].str == "x");
    cast(void) parseOne("$abc\r\n", a, ParseStatus.protocolError);
    cast(void) parseOne(":\r\n", a, ParseStatus.protocolError);
    cast(void) parseOne(":12x\r\n", a, ParseStatus.protocolError);
    cast(void) parseOne("$-2\r\n", a, ParseStatus.protocolError);
    // bulk payload not terminated by CRLF
    cast(void) parseOne("$3\r\nfooxy", a, ParseStatus.protocolError);
}

unittest // pos advances past one value and leaves the rest (pipelining)
{
    Arena a;
    string two = "+OK\r\n:7\r\n";
    RVal v;
    size_t pos = 0;
    assert(parseValue(cast(const(ubyte)[]) two, pos, a, v) == ParseStatus.ok);
    assert(v.str == "OK" && pos == 5);
    assert(parseValue(cast(const(ubyte)[]) two, pos, a, v) == ParseStatus.ok);
    assert(v.integer == 7 && pos == two.length);
}

unittest // encode round-trip
{
    Arena a;
    string[] vectors = [
        "+OK\r\n", "-ERR bad\r\n", ":-42\r\n", ":0\r\n",
        "$5\r\nhello\r\n", "$0\r\n\r\n", "$-1\r\n",
        "*0\r\n", "*3\r\n:1\r\n*2\r\n+a\r\n-e\r\n$12\r\nhello\r\nwor\0d\r\n",
    ];
    foreach (input; vectors)
    {
        auto v = parseOne(input, a);
        ByteBuffer o;
        encode(o, v);
        assert(cast(string) o.data == input);
        a.reset();
    }
}

unittest // reply builders
{
    gRespProto = 2; // repNullBulk reads the global; pin it (parallel test runner)
    scope (exit)
        gRespProto = 2;
    ByteBuffer o;
    repSimple(o, "PONG");
    repInt(o, -3);
    repBulk(o, "hi");
    repNullBulk(o);
    repArrayHeader(o, 2);
    assert(cast(string) o.data == "+PONG\r\n:-3\r\n$2\r\nhi\r\n$-1\r\n*2\r\n");
}

unittest // RESP2 vs RESP3 shape-dependent encoders
{
    scope (exit)
        gRespProto = 2;

    // RESP2 degradations
    gRespProto = 2;
    {
        ByteBuffer o;
        repNullBulk(o);
        repNullArray(o);
        repMapHeader(o, 2); // 2 pairs -> flat *4
        repSetHeader(o, 3);
        repPushHeader(o, 3);
        repBool(o, true);
        repBool(o, false);
        repBigNumber(o, "123");
        repVerbatim(o, "txt", "hello");
        assert(cast(string) o.data ==
                "$-1\r\n" ~ "*-1\r\n" ~ "*4\r\n" ~ "*3\r\n" ~ "*3\r\n" ~
                ":1\r\n" ~ ":0\r\n" ~ "$3\r\n123\r\n" ~ "$5\r\nhello\r\n");
    }

    // RESP3 native types
    gRespProto = 3;
    {
        ByteBuffer o;
        repNullBulk(o);
        repNullArray(o);
        repMapHeader(o, 2);
        repSetHeader(o, 3);
        repPushHeader(o, 3);
        repBool(o, true);
        repBool(o, false);
        repBigNumber(o, "123");
        repVerbatim(o, "txt", "hello");
        assert(cast(string) o.data ==
                "_\r\n" ~ "_\r\n" ~ "%2\r\n" ~ "~3\r\n" ~ ">3\r\n" ~
                "#t\r\n" ~ "#f\r\n" ~ "(123\r\n" ~ "=9\r\ntxt:hello\r\n");
    }
}
