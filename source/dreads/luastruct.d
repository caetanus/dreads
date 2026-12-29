/// `struct.pack`, `struct.unpack` and `struct.size` for scripts: binary formats, as those of Redis.
///
/// `>` `<`: big and little endian; `!N`: alignment, at most N (8); `x`: a zero byte; `bB hH lL T`: integers of
/// 1, 2, 8 and 8 bytes; `iN IN`: of N (4); `f d`; `s`: a string and a zero; `cN`: N characters, `c0` the
/// whole string, or as many as the number before it says.
module dreads.luastruct;

import dreads.lua;
import dreads.mem : ByteBuffer;

public void registerStruct(lua_State* L) nothrow @nogc
{
    lua_createtable(L, 0, 3);
    lua_pushcclosure(L, &structPack, 0);
    lua_setfield(L, -2, "pack");
    lua_pushcclosure(L, &structUnpack, 0);
    lua_setfield(L, -2, "unpack");
    lua_pushcclosure(L, &structSize, 0);
    lua_setfield(L, -2, "size");
    lua_setglobal(L, "struct");
}

private enum MAX_INT = 32; // bytes

private struct Fmt
{
    const(char)[] s;
    size_t at;
    bool big;
    size_t alignment = 1;

    char op;
    size_t size;

    /// The next thing with a value or a size; false at the end.
    bool next(lua_State* L, string fn) nothrow @nogc
    {
        while (at < s.length)
        {
            op = s[at++];
            switch (op)
            {
            case ' ':
                continue;
            case '>':
                big = true;
                continue;
            case '<':
                big = false;
                continue;
            case '!':
                alignment = number(L, 8);
                if (alignment == 0 || (alignment & (alignment - 1)) != 0)
                    luaL_error(L, "alignment %d is not a power of 2", cast(int) alignment);
                continue;
            case 'x', 'b', 'B':
                size = 1;
                return true;
            case 'h', 'H':
                size = 2;
                return true;
            case 'l', 'L', 'T', 'd':
                size = 8;
                return true;
            case 'f':
                size = 4;
                return true;
            case 'i', 'I':
                size = number(L, 4);
                if (size > MAX_INT)
                    luaL_error(L, "integral size %d is larger than limit of %d", cast(int) size, MAX_INT);
                return true;
            case 'c':
                size = number(L, 1);
                return true;
            case 's':
                size = 0;
                return true;
            default:
                luaL_error(L, "bad argument #1 to '%s' (invalid format option '%c')", fn.ptr, cast(int) op);
            }
        }
        return false;
    }

    private size_t number(lua_State* L, size_t usual) nothrow @nogc
    {
        if (at >= s.length || s[at] < '0' || s[at] > '9')
            return usual;
        size_t n;
        for (; at < s.length && s[at] >= '0' && s[at] <= '9'; at++)
        {
            n = n * 10 + (s[at] - '0');
            if (n > int.max)
                luaL_error(L, "integral size overflow");
        }
        return n;
    }

    bool isInt() const nothrow @nogc
    {
        return op != 'x' && op != 'c' && op != 's' && op != 'f' && op != 'd';
    }

    bool signed() const nothrow @nogc
    {
        return op == 'b' || op == 'h' || op == 'l' || op == 'i';
    }

    /// Bytes to leave free at `pos` before this one.
    size_t gap(size_t pos) const nothrow @nogc
    {
        size_t a = op == 'x' || op == 'c' || op == 's' ? 1 : size < alignment ? size : alignment;
        if (a < 2)
            return 0;
        return (a - pos % a) % a;
    }
}

private const(char)[] strArg(lua_State* L, int i, string fn) nothrow @nogc
{
    size_t n;
    auto p = lua_type(L, i) == LUA_TSTRING || lua_type(L, i) == LUA_TNUMBER ? lua_tolstring(L, i, &n) : null;
    if (p is null)
        luaL_error(L, "bad argument #%d to '%s' (string expected, got %s)", i, fn.ptr,
                i > lua_gettop(L) ? "no value".ptr : typeName(L, i));
    return p[0 .. n];
}

private const(char)* typeName(lua_State* L, int i) nothrow @nogc
{
    switch (lua_type(L, i))
    {
    case LUA_TSTRING:
        return "string";
    case LUA_TNUMBER:
        return "number";
    case LUA_TTABLE:
        return "table";
    case LUA_TBOOLEAN:
        return "boolean";
    case LUA_TFUNCTION:
        return "function";
    case LUA_TNIL, -1:
        return "nil";
    default:
        return "userdata";
    }
}

private void needNumber(lua_State* L, int i) nothrow @nogc
{
    int is_;
    cast(void) lua_tonumberx(L, i, &is_);
    if (!is_)
        luaL_error(L, "bad argument #%d to 'pack' (number expected, got %s)", i, typeName(L, i));
}

/// Its low 64 bits: what does not fit goes round.
private ulong wholeOf(lua_State* L, int i) nothrow @nogc @trusted
{
    int is_;
    immutable w = lua_tointegerx(L, i, &is_);
    if (is_)
        return w;
    immutable d = lua_tonumberx(L, i, &is_);
    if (d >= 0x1p63 && d < 0x1p64)
        return cast(ulong) d;
    return d > -0x1p63 && d < 0x1p63 ? cast(long) d : 0;
}

extern (C) private int structPack(lua_State* L) nothrow @nogc @trusted
{
    static ByteBuffer o; // TLS; an error leaves it as it is
    auto f = Fmt(strArg(L, 1, "pack"));
    o.clear();
    int arg = 1;
    while (f.next(L, "pack"))
    {
        foreach (_; 0 .. f.gap(o.length))
            o.appendByte(0);
        if (f.op == 'x')
        {
            o.appendByte(0);
            continue;
        }
        arg++;
        if (f.op == 's' || f.op == 'c')
        {
            auto s = strArg(L, arg, "pack");
            immutable n = f.op == 's' || f.size == 0 ? s.length : f.size;
            if (n > s.length)
                luaL_error(L, "bad argument #%d to 'pack' (string too short)", arg);
            o.append(s[0 .. n]);
            if (f.op == 's')
                o.appendByte(0);
            continue;
        }
        needNumber(L, arg);
        ulong v;
        if (f.isInt)
            v = wholeOf(L, arg);
        else
        {
            int is_;
            immutable d = lua_tonumberx(L, arg, &is_);
            if (f.op == 'd')
                v = *cast(ulong*)&d;
            else
            {
                immutable float s = d;
                v = *cast(uint*)&s;
            }
        }
        immutable ubyte rest = f.isInt && f.signed && cast(long) v < 0 ? 0xFF : 0;
        foreach (i; 0 .. f.size)
        {
            immutable k = f.big ? f.size - 1 - i : i;
            o.appendByte(k < 8 ? cast(ubyte)(v >> 8 * k) : rest);
        }
    }
    lua_pushlstring(L, cast(const(char)*) o.data.ptr, o.length);
    return 1;
}

extern (C) private int structUnpack(lua_State* L) nothrow @nogc @trusted
{
    auto f = Fmt(strArg(L, 1, "unpack"));
    auto d = strArg(L, 2, "unpack");
    size_t pos;
    if (lua_gettop(L) >= 3)
    {
        int is_;
        immutable n = lua_tonumberx(L, 3, &is_);
        if (!is_)
            luaL_error(L, "bad argument #3 to 'unpack' (number expected, got %s)", typeName(L, 3));
        if (n >= 0 && n < 1)
            luaL_error(L, "bad argument #3 to 'unpack' (offset must be 1 or greater)");
        if (!(n >= 1 && n <= 0x1p53))
            tooShort(L);
        pos = cast(size_t) n - 1;
    }
    lua_settop(L, 2);
    int got;
    while (f.next(L, "unpack"))
    {
        pos += f.gap(pos);
        size_t size = f.size;
        if (pos > d.length)
            tooShort(L);
        if (lua_checkstack(L, 4) == 0)
            luaL_error(L, "too many results to unpack");
        if (f.op == 'c' && size == 0)
        {
            int is_;
            immutable n = got ? lua_tonumberx(L, -1, &is_) : 0;
            if (!is_)
                luaL_error(L, "format 'c0' needs a previous size");
            if (!(n >= 0 && n <= d.length))
                tooShort(L);
            size = cast(size_t) n;
            lua_settop(L, -2);
            got--;
        }
        if (size > d.length - pos)
            tooShort(L);
        auto p = d[pos .. pos + size];
        if (f.op == 's')
        {
            import core.stdc.string : memchr;

            auto z = pos < d.length ? cast(const(char)*) memchr(d.ptr + pos, 0, d.length - pos) : null;
            if (z is null)
                luaL_error(L, "unfinished string in data");
            size = z - (d.ptr + pos);
            lua_pushlstring(L, d.ptr + pos, size);
            size++;
        }
        else if (f.op == 'c')
            lua_pushlstring(L, p.ptr, size);
        else if (f.op != 'x')
        {
            ulong v;
            foreach (i; 0 .. size < 8 ? size : 8)
                v |= cast(ulong) cast(ubyte)(f.big ? p[$ - 1 - i] : p[i]) << 8 * i;
            if (f.op == 'd')
                lua_pushnumber(L, *cast(double*)&v);
            else if (f.op == 'f')
            {
                immutable w = cast(uint) v;
                lua_pushnumber(L, *cast(const(float)*)&w);
            }
            else if (f.signed)
            {
                immutable free = size && size < 8 ? 64 - 8 * size : 0;
                lua_pushinteger(L, cast(long)(v << free) >> free);
            }
            else if (v > long.max)
                lua_pushnumber(L, cast(double) v);
            else
                lua_pushinteger(L, cast(long) v);
        }
        pos += size;
        if (f.op != 'x')
            got++;
    }
    lua_pushinteger(L, cast(long) pos + 1);
    return got + 1;
}

private void tooShort(lua_State* L) nothrow @nogc
{
    luaL_error(L, "bad argument #2 to 'unpack' (data string too short)");
}

extern (C) private int structSize(lua_State* L) nothrow @nogc @trusted
{
    auto f = Fmt(strArg(L, 1, "size"));
    size_t n;
    while (f.next(L, "size"))
    {
        if (f.op == 's' || (f.op == 'c' && f.size == 0))
            luaL_error(L, "bad argument #1 to 'size' (option '%s' has no fixed size)", f.op == 's' ? "s".ptr : "c0".ptr);
        n += f.gap(n) + f.size;
    }
    lua_pushinteger(L, cast(long) n);
    return 1;
}
