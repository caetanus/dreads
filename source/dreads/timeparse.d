/// `strptime` and `timegm` for systems whose C library has neither (Windows): UTC, the names in English. On
/// Linux only the tests use this, to compare it with the C library's.
module dreads.timeparse;

import core.stdc.time : tm;

private immutable string[12] MONTHS = ["january", "february", "march", "april", "may", "june", "july", "august",
    "september", "october", "november", "december"];
private immutable string[7] DAYS = ["sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"];

/// Days from 1970-01-01 to a date of the Gregorian calendar; `m` from 1.
private long daysTo(long y, int m, long d) @nogc nothrow pure @safe
{
    y -= m <= 2;
    immutable era = (y >= 0 ? y : y - 399) / 400;
    immutable yoe = y - era * 400; // 0 .. 399
    immutable doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5; // of a year that begins in March
    return era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy + d - 1 - 719_468;
}

/// Seconds from 1970 to `t`, which is UTC. Fields out of their range count on into the next.
long utcSeconds(ref const tm t) @nogc nothrow pure @safe
{
    long y = 1900L + t.tm_year + t.tm_mon / 12;
    int m = t.tm_mon % 12;
    if (m < 0)
    {
        m += 12;
        y--;
    }
    return ((daysTo(y, m + 1, t.tm_mday) * 24 + t.tm_hour) * 60 + t.tm_min) * 60 + t.tm_sec;
}

private bool isSpace(char c) @nogc nothrow pure @safe
{
    return c == ' ' || c >= '\t' && c <= '\r';
}

/// What is left of a text, from the front.
private struct Text
{
    const(char)[] s;

@nogc nothrow pure @safe:

    void spaces() scope
    {
        while (s.length && isSpace(s[0]))
            s = s[1 .. $];
    }

    bool digit() scope const
    {
        return s.length && s[0] >= '0' && s[0] <= '9';
    }

    bool number(int lo, int hi, int digits, out int v) scope
    {
        spaces();
        if (!digit)
            return false;
        do
        {
            v = v * 10 + (s[0] - '0');
            s = s[1 .. $];
        }
        while (--digits > 0 && v * 10 <= hi && digit);
        return v >= lo && v <= hi;
    }

    bool word(scope const(char)[] w) scope
    {
        if (s.length < w.length)
            return false;
        foreach (i, c; w)
            if ((s[i] | 0x20) != c)
                return false;
        s = s[w.length .. $];
        return true;
    }

    /// One of `names`, whole or its first three letters.
    bool name(scope const string[] names, out int which) scope
    {
        foreach (i, n; names)
            if (word(n) || word(n[0 .. 3]))
            {
                which = cast(int) i;
                return true;
            }
        return false;
    }
}

/// What the fields say together, once all are read.
private struct Seen
{
    bool hour12, pm, century, year2, month, day, yearDay;
    int hundreds;
}

private bool parse(scope ref Text t, scope const(char)[] fmt, ref tm r, ref Seen seen) @nogc nothrow pure @safe
{
    int v;
    for (size_t i = 0; i < fmt.length; i++)
    {
        if (isSpace(fmt[i]))
        {
            t.spaces();
            continue;
        }
        if (fmt[i] == '%' && i + 1 == fmt.length)
            return false;
        if (fmt[i] != '%')
        {
            if (!t.s.length || t.s[0] != fmt[i])
                return false;
            t.s = t.s[1 .. $];
            continue;
        }
        switch (fmt[++i])
        {
        case '%':
            if (!t.s.length || t.s[0] != '%')
                return false;
            t.s = t.s[1 .. $];
            break;
        case 'n', 't':
            t.spaces();
            break;
        case 'Y':
            if (!t.number(0, 9999, 4, v))
                return false;
            r.tm_year = v - 1900;
            seen.century = seen.year2 = false;
            break;
        case 'C':
            if (!t.number(0, 99, 2, seen.hundreds))
                return false;
            seen.century = true;
            break;
        case 'y':
            if (!t.number(0, 99, 2, v))
                return false;
            r.tm_year = v >= 69 ? v : v + 100;
            seen.year2 = true;
            break;
        case 'm':
            if (!t.number(1, 12, 2, v))
                return false;
            r.tm_mon = v - 1;
            seen.month = true;
            break;
        case 'b', 'B', 'h':
            if (!t.name(MONTHS[], r.tm_mon))
                return false;
            seen.month = true;
            break;
        case 'a', 'A':
            if (!t.name(DAYS[], r.tm_wday))
                return false;
            break;
        case 'd', 'e':
            if (!t.number(1, 31, 2, r.tm_mday))
                return false;
            seen.day = true;
            break;
        case 'j':
            if (!t.number(1, 366, 3, v))
                return false;
            r.tm_yday = v - 1;
            seen.yearDay = true;
            break;
        case 'H', 'k':
            if (!t.number(0, 23, 2, r.tm_hour))
                return false;
            seen.hour12 = false;
            break;
        case 'I', 'l':
            if (!t.number(1, 12, 2, v))
                return false;
            r.tm_hour = v % 12;
            seen.hour12 = true;
            break;
        case 'M':
            if (!t.number(0, 59, 2, r.tm_min))
                return false;
            break;
        case 'S':
            if (!t.number(0, 61, 2, r.tm_sec))
                return false;
            break;
        case 'p':
            if (t.word("am"))
                seen.pm = false;
            else if (t.word("pm"))
                seen.pm = true;
            else
                return false;
            break;
        case 'D', 'x':
            if (!parse(t, "%m/%d/%y", r, seen))
                return false;
            break;
        case 'F':
            if (!parse(t, "%Y-%m-%d", r, seen))
                return false;
            break;
        case 'T', 'X':
            if (!parse(t, "%H:%M:%S", r, seen))
                return false;
            break;
        case 'R':
            if (!parse(t, "%H:%M", r, seen))
                return false;
            break;
        case 'r':
            if (!parse(t, "%I:%M:%S %p", r, seen))
                return false;
            break;
        case 'c':
            if (!parse(t, "%a %b %e %H:%M:%S %Y", r, seen))
                return false;
            break;
        case 'z': // (read and not used: the result is UTC)
            t.spaces();
            if (t.s.length && t.s[0] == 'Z')
            {
                t.s = t.s[1 .. $];
                break;
            }
            if (!t.s.length || t.s[0] != '+' && t.s[0] != '-')
                return false;
            t.s = t.s[1 .. $];
            int n;
            for (v = 0; n < 4 && t.digit; n++)
            {
                v = v * 10 + (t.s[0] - '0');
                t.s = t.s[1 .. $];
                if (n == 1 && t.s.length > 1 && t.s[0] == ':')
                    t.s = t.s[1 .. $];
            }
            if (n == 2)
                v *= 100;
            else if (n != 4)
                return false;
            if (v % 100 >= 60)
                return false;
            break;
        default:
            return false;
        }
    }
    return true;
}

/// As `strptime`: what is left of `s` after `fmt` begins at `end`; false = it does not have that form. Fields that
/// `fmt` does not name stay as they are in `r`.
bool parseTime(scope const(char)[] s, scope const(char)[] fmt, ref tm r, out size_t end) @nogc nothrow pure @safe
{
    auto t = Text(s);
    Seen seen;
    if (!parse(t, fmt, r, seen))
        return false;
    if (seen.hour12 && seen.pm)
        r.tm_hour += 12;
    if (seen.century)
        r.tm_year = (seen.hundreds - 19) * 100 + (seen.year2 ? r.tm_year % 100 : 0);
    if (seen.yearDay && !(seen.month && seen.day)) // the day of the year says which month and day
    {
        immutable y = 1900L + r.tm_year;
        immutable first = daysTo(y, 1, 1);
        int m = 12;
        while (m > 1 && daysTo(y, m, 1) - first > r.tm_yday)
            m--;
        if (!seen.month)
            r.tm_mon = m - 1;
        if (!seen.day)
            r.tm_mday = cast(int)(r.tm_yday - (daysTo(y, m, 1) - first)) + 1;
    }
    end = s.length - t.s.length;
    return true;
}

// The same as the C library, over texts that are right, almost right, and not.
version (CRuntime_Glibc) version (unittest)
{
    import core.stdc.time : strftime;
    import core.sys.posix.time : gmtime_r;

    private extern (C) char* strptime(const(char)* s, const(char)* fmt, tm* t) @nogc nothrow;
    private extern (C) long timegm(tm* t) @nogc nothrow;
}

version (CRuntime_Glibc) unittest
{
    import std.random : Mt19937, uniform;
    import std.string : fromStringz, toStringz;

    static immutable fmts = ["%Y-%m-%dT%H:%M:%SZ", "%FT%TZ", "%d/%m/%y %I:%M %p", "%a, %d %b %Y %T %z", "%A %B %e %Y %R",
        "%Y %j", "%D %r", "%H%M%S", "%Y%m%d", "%c", "%%%Y%n%m", "%C%y-%m", "%m %j %Y", "%s %Q", "%Y-%m-%d %H:%M:%S%z",
        "%h %d", "%p %I", "%k:%M", "%l %p", "%"];
    auto rnd = Mt19937(7);
    size_t good, bad;
    foreach (round; 0 .. 60_000)
    {
        immutable f = fmts[uniform(0, $, rnd)];
        long at = uniform(-60_000_000_000L, 200_000_000_000L, rnd);
        tm w;
        gmtime_r(&at, &w);
        char[200] buf;
        auto s = buf[0 .. strftime(buf.ptr, buf.length, f.toStringz, &w)].dup;
        if (s.length && uniform(0, 3, rnd) == 0)
        {
            immutable k = uniform(0, s.length, rnd);
            final switch (uniform(0, 4, rnd))
            {
            case 0:
                s[k] = "0123456789 :-/+Zapm"[uniform(0, 19, rnd)];
                break;
            case 1:
                s = s[0 .. k];
                break;
            case 2:
                s = s[0 .. k] ~ ' ' ~ s[k .. $];
                break;
            case 3:
                s = s[0 .. k] ~ s[k + 1 .. $];
                break;
            }
        }
        if (f[0 .. 2 > $ ? $ : 2] == "%s") // (what we do not know is refused; seconds since 1970, too)
            continue;
        tm a, b;
        a.tm_mday = b.tm_mday = 1;
        auto z = s.toStringz;
        auto end = strptime(z, f.toStringz, &a);
        size_t left;
        immutable ok = parseTime(s, f, b, left);
        assert(ok == (end !is null), f ~ " | " ~ s.idup);
        if (!ok)
        {
            bad++;
            continue;
        }
        good++;
        assert(s[left .. $] == end.fromStringz, f ~ " | " ~ s.idup);
        immutable sec = utcSeconds(b);
        assert(sec == timegm(&a), f ~ " | " ~ s.idup);
    }
    assert(good > 20_000 && bad > 3_000);
    foreach (_; 0 .. 20_000) // fields out of range
    {
        tm a;
        a.tm_year = uniform(-3000, 3000, rnd);
        a.tm_mon = uniform(-50, 50, rnd);
        a.tm_mday = uniform(-500, 500, rnd);
        a.tm_hour = uniform(-50, 50, rnd);
        a.tm_min = uniform(-100, 100, rnd);
        a.tm_sec = uniform(-100, 100, rnd);
        immutable sec = utcSeconds(a);
        assert(sec == timegm(&a));
    }
}
