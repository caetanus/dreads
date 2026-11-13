module dreads.ftgeo;

// Query Engine geography: the GEO field's value grammar, its stored point and
// the radius test (F3). Everything here was derived from the public docs and
// from redis:8's observable answers (clean-room — see FT-PLAN.md):
//
// - a GEO value is "lon,lat" or "lon lat": it splits at the FIRST ',' or ' ',
//   each side is trimmed of Unicode white space and must be a complete float
//   literal (sign, digits, '.', exponent, or inf/infinity/nan in any case);
// - coordinates must be finite, |lon| <= 180 and |lat| <= 85.05112878 (the
//   GEO-command limits);
// - the point is stored as its 52-bit geohash, so a radius query measures the
//   haversine distance from the query's exact center to the CELL CENTER of the
//   stored point (verified against redis:8 to the centimetre).

import core.stdc.stdio : snprintf;
import dreads.commands : eqICKeyword;
import dreads.geo : geohashEncode, geohashDecode, haversine;

enum GEO_LAT_LIMIT = 85.05112878;

/// Unicode White_Space at s[i] (UTF-8): its byte length, or 0.
private size_t wsLen(scope const(char)[] s, size_t i) @nogc nothrow pure @safe
{
    immutable c = cast(ubyte) s[i];
    if (c == ' ' || (c >= 0x09 && c <= 0x0d))
        return 1;
    if (c == 0xc2 && i + 1 < s.length)
    {
        immutable d = cast(ubyte) s[i + 1];
        return d == 0x85 || d == 0xa0 ? 2 : 0;
    }
    if (c == 0xe1 && i + 2 < s.length && cast(ubyte) s[i + 1] == 0x9a && cast(ubyte) s[i + 2] == 0x80)
        return 3; // U+1680
    if (c == 0xe2 && i + 2 < s.length)
    {
        immutable d = cast(ubyte) s[i + 1], e = cast(ubyte) s[i + 2];
        if (d == 0x80 && ((e >= 0x80 && e <= 0x8a) || e == 0xa8 || e == 0xa9 || e == 0xaf))
            return 3; // U+2000..200A, 2028, 2029, 202F
        if (d == 0x81 && e == 0x9f)
            return 3; // U+205F
    }
    if (c == 0xe3 && i + 2 < s.length && cast(ubyte) s[i + 1] == 0x80 && cast(ubyte) s[i + 2] == 0x80)
        return 3; // U+3000
    return 0;
}

/// The last code point's start if it is white space, else s.length.
private size_t wsTailStart(scope const(char)[] s) @nogc nothrow pure @safe
{
    if (s.length == 0)
        return 0;
    // walk back to the last code point's first byte
    size_t st = s.length - 1;
    while (st > 0 && (cast(ubyte) s[st] & 0xc0) == 0x80)
        st--;
    return wsLen(s, st) == s.length - st ? st : s.length;
}

/// `s` without leading/trailing Unicode white space.
const(char)[] trimUnicode(return scope const(char)[] s) @nogc nothrow pure @safe
{
    size_t a = 0;
    while (a < s.length)
    {
        immutable l = wsLen(s, a);
        if (l == 0)
            break;
        a += l;
    }
    auto t = s[a .. $];
    for (;;)
    {
        immutable st = wsTailStart(t);
        if (st == t.length)
            break;
        t = t[0 .. st];
    }
    return t;
}

enum FloatErr : ubyte
{
    ok,
    empty,
    invalid,
}

/// A complete float literal (the grammar redis:8's geo strings accept).
FloatErr parseFloatStrict(scope const(char)[] s, out double v) @nogc nothrow @trusted
{
    if (s.length == 0)
        return FloatErr.empty;
    size_t i = 0;
    bool neg;
    if (s[0] == '+' || s[0] == '-')
    {
        neg = s[0] == '-';
        i = 1;
    }
    auto rest = s[i .. $];
    if (eqICKeyword(rest, "INF") || eqICKeyword(rest, "INFINITY"))
    {
        v = neg ? -double.infinity : double.infinity;
        return FloatErr.ok;
    }
    if (eqICKeyword(rest, "NAN"))
    {
        v = double.nan;
        return FloatErr.ok;
    }
    size_t digits = 0;
    while (i < s.length && s[i] >= '0' && s[i] <= '9')
    {
        i++;
        digits++;
    }
    if (i < s.length && s[i] == '.')
    {
        i++;
        while (i < s.length && s[i] >= '0' && s[i] <= '9')
        {
            i++;
            digits++;
        }
    }
    if (digits == 0)
        return FloatErr.invalid;
    if (i < s.length && (s[i] == 'e' || s[i] == 'E'))
    {
        i++;
        if (i < s.length && (s[i] == '+' || s[i] == '-'))
            i++;
        size_t ed = 0;
        while (i < s.length && s[i] >= '0' && s[i] <= '9')
        {
            i++;
            ed++;
        }
        if (ed == 0)
            return FloatErr.invalid;
    }
    if (i != s.length)
        return FloatErr.invalid;
    import core.stdc.stdlib : strtod, malloc, free;

    char[64] small = void;
    char* b = s.length < small.length ? small.ptr : cast(char*) malloc(s.length + 1);
    if (b is null)
        return FloatErr.invalid;
    b[0 .. s.length] = s[];
    b[s.length] = 0;
    v = strtod(b, null);
    if (b !is small.ptr)
        free(b);
    return FloatErr.ok;
}

/// Parse a GEO field value. On failure `msg` holds redis:8's indexing error.
bool parseGeoValue(scope const(char)[] raw, out double lon, out double lat,
        ref char[256] mb, out const(char)[] msg) @nogc nothrow @trusted
{
    return parseGeoPair(raw, lon, lat, mb, msg, true);
}

/// The "lon,lat" / "lon lat" grammar (FT.AGGREGATE's geodistance() too, which
/// skips the range check).
bool parseGeoPair(scope const(char)[] raw, out double lon, out double lat,
        ref char[256] mb, out const(char)[] msg, bool checkRange) @nogc nothrow @trusted
{
    size_t sep = size_t.max;
    foreach (k, ch; raw)
        if (ch == ',' || ch == ' ')
        {
            sep = k;
            break;
        }
    if (sep == size_t.max)
    {
        msg = "SEARCH_PARSE_ARGS Invalid geo string: missing separator";
        return false;
    }
    const(char)[] fail(scope const(char)[] part, FloatErr e)
    {
        enum pre = "SEARCH_PARSE_ARGS Invalid geo string \"";
        size_t n = 0;
        mb[0 .. pre.length] = pre;
        n = pre.length;
        immutable keep = part.length < 120 ? part.length : 120;
        mb[n .. n + keep] = part[0 .. keep];
        n += keep;
        immutable tail = e == FloatErr.empty ? "\": cannot parse float from empty string"
            : "\": invalid float literal";
        mb[n .. n + tail.length] = tail;
        n += tail.length;
        return mb[0 .. n];
    }

    auto ls = trimUnicode(raw[0 .. sep]);
    immutable e1 = parseFloatStrict(ls, lon);
    if (e1 != FloatErr.ok)
    {
        msg = fail(ls, e1);
        return false;
    }
    if (lon != lon || lon == double.infinity || lon == -double.infinity)
    {
        msg = "SEARCH_PARSE_ARGS Geo coordinates must be finite";
        return false;
    }
    auto as = trimUnicode(raw[sep + 1 .. $]);
    immutable e2 = parseFloatStrict(as, lat);
    if (e2 != FloatErr.ok)
    {
        msg = fail(as, e2);
        return false;
    }
    if (lat != lat || lat == double.infinity || lat == -double.infinity)
    {
        msg = "SEARCH_PARSE_ARGS Geo coordinates must be finite";
        return false;
    }
    if (checkRange && (lon < -180 || lon > 180 || lat < -GEO_LAT_LIMIT || lat > GEO_LAT_LIMIT))
    {
        immutable n = snprintf(mb.ptr, mb.length,
                "SEARCH_GEO_COORDINATES_INVALID Invalid geo coordinates: %f, %f", lon, lat);
        msg = mb[0 .. n < mb.length ? n : mb.length - 1];
        return false;
    }
    return true;
}

/// The stored form of a point: the center of its 52-bit geohash cell
/// (clamped to the valid range, as the GEO commands decode).
void geoCellCenter(double lon, double lat, out double clon, out double clat) @nogc nothrow
{
    geohashDecode(geohashEncode(lon, lat), clon, clat);
    if (clon > 180)
        clon = 180;
    if (clon < -180)
        clon = -180;
    if (clat > GEO_LAT_LIMIT)
        clat = GEO_LAT_LIMIT;
    if (clat < -GEO_LAT_LIMIT)
        clat = -GEO_LAT_LIMIT;
}

/// Meters per `unit` (m, km, mi, ft — any case).
bool geoUnitFactor(scope const(char)[] u, out double f) @nogc nothrow
{
    if (eqICKeyword(u, "M"))
        f = 1;
    else if (eqICKeyword(u, "KM"))
        f = 1000;
    else if (eqICKeyword(u, "MI"))
        f = 1609.34;
    else if (eqICKeyword(u, "FT"))
        f = 0.3048;
    else
        return false;
    return true;
}

/// The canonical (lowercase) spelling of a valid unit.
const(char)[] geoUnitName(scope const(char)[] u) @nogc nothrow
{
    if (eqICKeyword(u, "M"))
        return "m";
    if (eqICKeyword(u, "KM"))
        return "km";
    if (eqICKeyword(u, "MI"))
        return "mi";
    return "ft";
}

/// Is the stored point (clon, clat) within `meters` of (lon, lat)?
bool geoWithin(double lon, double lat, double meters, double clon, double clat) @nogc nothrow
{
    return haversine(lon, lat, clon, clat) <= meters;
}

// ======================================================================
// GEOSHAPE (F3): WKT POINT / POLYGON, FLAT (Cartesian) or SPHERICAL (lon/lat
// degrees, edges are great-circle arcs). Relations as redis:8 answers them
// (black box): WITHIN (doc within query), CONTAINS (doc contains query),
// INTERSECTS, DISJOINT; boundaries count for INTERSECTS but not for the
// interior of WITHIN / CONTAINS; a point is never WITHIN / CONTAINS a point.
// ======================================================================

/// A parsed shape: a point, or a polygon (ring 0 the outer one, then holes),
/// every ring closed (last point = first).
struct GShape
{
    bool point;
    bool empty; // POINT EMPTY
    double x = 0, y = 0;
    double[] xs, ys; // all rings' points, back to back
    uint[] ringEnd; // exclusive end of each ring in xs/ys
    double minx, miny, maxx, maxy; // bounding box (FLAT prefilter)

    size_t rings() const @nogc nothrow pure @safe
    {
        return ringEnd.length;
    }

    size_t ringStart(size_t r) const @nogc nothrow pure @safe
    {
        return r == 0 ? 0 : ringEnd[r - 1];
    }

    void free() @nogc nothrow @trusted
    {
        import core.stdc.stdlib : cfree = free;

        if (xs.ptr !is null)
            cfree(cast(void*) xs.ptr);
        if (ys.ptr !is null)
            cfree(cast(void*) ys.ptr);
        if (ringEnd.ptr !is null)
            cfree(cast(void*) ringEnd.ptr);
        xs = null;
        ys = null;
        ringEnd = null;
    }
}

private struct WktTok
{
    const(char)[] s;
    size_t i;
    const(char)[] cur;
    bool have;

    void next() @nogc nothrow @safe
    {
        while (i < s.length && (s[i] == ' ' || s[i] == '\t' || s[i] == '\n' || s[i] == '\r'))
            i++;
        if (i >= s.length)
        {
            have = false;
            cur = null;
            return;
        }
        have = true;
        if (s[i] == '(' || s[i] == ')' || s[i] == ',')
        {
            cur = s[i .. i + 1];
            i++;
            return;
        }
        immutable st = i;
        while (i < s.length && s[i] != ' ' && s[i] != '\t' && s[i] != '\n' && s[i] != '\r'
                && s[i] != '(' && s[i] != ')' && s[i] != ',')
            i++;
        cur = s[st .. i];
    }
}

/// The message buffer of a WKT / validity failure.
struct GErr
{
    char[400] b;
    size_t n;

    void put(scope const(char)[] t) @nogc nothrow @safe
    {
        foreach (ch; t)
            if (n < b.length)
                b[n++] = ch;
    }

    const(char)[] text() const @nogc nothrow @safe return
    {
        return b[0 .. n];
    }
}

/// boost-style lexical_cast<double>: a complete decimal float (inf / nan
/// accepted, overflow refused).
private bool lexDouble(scope const(char)[] t, out double v) @nogc nothrow @trusted
{
    if (parseFloatStrict(t, v) != FloatErr.ok)
        return false;
    // an overflow to infinity is a failed cast; a written inf is not
    size_t k = 0;
    if (k < t.length && (t[k] == '+' || t[k] == '-'))
        k++;
    immutable written = t.length > k && (t[k] == 'i' || t[k] == 'I');
    if ((v == double.infinity || v == -double.infinity) && !written)
        return false;
    return true;
}

private void tokErr(ref GErr e, scope const(char)[] what, ref WktTok tk) @nogc nothrow @safe
{
    e.put(what);
    if (tk.have)
    {
        e.put(" at '");
        e.put(tk.cur);
        e.put("'");
    }
    e.put(" in '");
    e.put(tk.s);
    e.put("'");
}

/// Parse WKT into `sh` (malloc'd arrays; free with sh.free()). On failure
/// `e` holds the message (redis:8's text after "Error indexing geoshape: ").
bool parseWkt(scope const(char)[] s, ref GShape sh, ref GErr e) @nogc nothrow @trusted
{
    import core.stdc.stdlib : malloc, realloc;

    sh = GShape.init;
    immutable isPoint = s.length >= 5 && s[0 .. 5] == "POINT";
    immutable isPoly = s.length >= 7 && s[0 .. 7] == "POLYGON";
    if (!isPoint && !isPoly)
    {
        e.put("unknown geometry type");
        return false;
    }
    WktTok tk;
    tk.s = s;
    tk.next(); // the type word
    if (tk.cur != (isPoint ? "POINT" : "POLYGON"))
    {
        e.put("unknown geometry type");
        return false;
    }
    tk.next();
    if (tk.have && (tk.cur == "Z" || tk.cur == "M" || tk.cur == "ZM"))
    {
        e.put(tk.cur == "M" ? "M only allowed for 3 or more dimensions' in (" : tk.cur == "Z"
                ? "Z only allowed for 3 or more dimensions' in (" : "ZM only allowed for 4 or more dimensions' in (");
        e.put(s);
        e.put(")");
        return false;
    }
    // one coordinate pair: `x [y]` up to ')' or ','
    bool coords(ref double x, ref double y) @nogc nothrow
    {
        x = 0;
        y = 0;
        foreach (d; 0 .. 2)
        {
            if (!tk.have || tk.cur == ")" || tk.cur == ",")
                return true;
            double v;
            if (!lexDouble(tk.cur, v))
            {
                tokErr(e, "bad lexical cast: source type value could not be interpreted as target", tk);
                return false;
            }
            if (d == 0)
                x = v;
            else
                y = v;
            tk.next();
        }
        return true;
    }

    if (isPoint)
    {
        sh.point = true;
        if (tk.have && tk.cur == "EMPTY")
        {
            // redis:8 reads an empty point's coordinates uninitialized (its
            // answers vary run to run): a stored one sits a hair above the
            // origin here, a query's at the origin
            sh.y = double.min_normal * double.epsilon;
            sh.empty = true;
            tk.next();
        }
        else
        {
            if (!tk.have || tk.cur != "(")
            {
                tokErr(e, "Expected '('", tk);
                return false;
            }
            tk.next();
            if (!coords(sh.x, sh.y))
                return false;
            if (!tk.have || tk.cur != ")")
            {
                tokErr(e, "Expected ')'", tk);
                return false;
            }
            tk.next();
        }
        if (tk.have)
        {
            tokErr(e, "Too many tokens", tk);
            return false;
        }
        sh.minx = sh.maxx = sh.x;
        sh.miny = sh.maxy = sh.y;
        return true;
    }
    // POLYGON
    size_t cap = 16, n = 0, nr = 0, rcap = 4;
    auto xs = cast(double*) malloc(cap * double.sizeof);
    auto ys = cast(double*) malloc(cap * double.sizeof);
    auto re = cast(uint*) malloc(rcap * uint.sizeof);
    bool fail()
    {
        import core.stdc.stdlib : cfree = free;

        cfree(xs);
        cfree(ys);
        cfree(re);
        return false;
    }

    void push(double x, double y)
    {
        if (n == cap)
        {
            cap *= 2;
            xs = cast(double*) realloc(xs, cap * double.sizeof);
            ys = cast(double*) realloc(ys, cap * double.sizeof);
        }
        xs[n] = x;
        ys[n] = y;
        n++;
    }

    if (tk.have && tk.cur == "EMPTY")
        tk.next();
    else
    {
        if (!tk.have || tk.cur != "(")
        {
            tokErr(e, "Expected '('", tk);
            return fail();
        }
        tk.next();
        while (tk.have && tk.cur != ")")
        {
            if (tk.cur == ",")
            {
                tk.next();
                continue;
            }
            if (tk.cur != "(")
            {
                tokErr(e, "Expected '('", tk);
                return fail();
            }
            tk.next();
            immutable rs = n;
            for (;;)
            {
                double x, y;
                if (!coords(x, y))
                    return fail();
                push(x, y);
                if (tk.have && tk.cur == ",")
                {
                    tk.next();
                    continue;
                }
                break;
            }
            if (!tk.have || tk.cur != ")")
            {
                tokErr(e, "Expected ')'", tk);
                return fail();
            }
            tk.next();
            // close the ring
            if (n - rs >= 1 && (xs[n - 1] != xs[rs] || ys[n - 1] != ys[rs]))
                push(xs[rs], ys[rs]);
            if (nr == rcap)
            {
                rcap *= 2;
                re = cast(uint*) realloc(re, rcap * uint.sizeof);
            }
            re[nr++] = cast(uint) n;
        }
        if (!tk.have)
        {
            tokErr(e, "Expected ')'", tk);
            return fail();
        }
        tk.next();
    }
    if (tk.have)
    {
        tokErr(e, "Too many tokens", tk);
        return fail();
    }
    sh.xs = xs[0 .. n];
    sh.ys = ys[0 .. n];
    sh.ringEnd = re[0 .. nr];
    sh.minx = sh.miny = double.infinity;
    sh.maxx = sh.maxy = -double.infinity;
    foreach (k; 0 .. n)
    {
        if (xs[k] < sh.minx)
            sh.minx = xs[k];
        if (xs[k] > sh.maxx)
            sh.maxx = xs[k];
        if (ys[k] < sh.miny)
            sh.miny = ys[k];
        if (ys[k] > sh.maxy)
            sh.maxy = ys[k];
    }
    return true;
}

// ---------------------------------------------------------------- planar kernel

private double cross(double ax, double ay, double bx, double by, double cx, double cy) @nogc nothrow pure @safe
{
    return (bx - ax) * (cy - ay) - (by - ay) * (cx - ax);
}

private bool onSegFlat(double px, double py, double ax, double ay, double bx, double by) @nogc nothrow pure @safe
{
    if (cross(ax, ay, bx, by, px, py) != 0)
        return false;
    return px >= (ax < bx ? ax : bx) && px <= (ax < bx ? bx : ax) && py >= (ay < by ? ay : by)
        && py <= (ay < by ? by : ay);
}

/// 1 inside, 0 on the boundary, -1 outside (one closed ring, FLAT).
private int ringSideFlat(ref const GShape s, size_t r, double px, double py) @nogc nothrow @safe
{
    immutable a = s.ringStart(r), b = s.ringEnd[r];
    bool inside;
    foreach (k; a .. b - 1)
    {
        immutable x1 = s.xs[k], y1 = s.ys[k], x2 = s.xs[k + 1], y2 = s.ys[k + 1];
        if (onSegFlat(px, py, x1, y1, x2, y2))
            return 0;
        if ((y1 > py) != (y2 > py))
        {
            immutable xi = x1 + (py - y1) * (x2 - x1) / (y2 - y1);
            if (px < xi)
                inside = !inside;
        }
    }
    return inside ? 1 : -1;
}

// ---------------------------------------------------------------- spherical kernel

private struct V3
{
    double x, y, z;
}

private V3 unitOf(double lon, double lat) @nogc nothrow
{
    import core.stdc.math : cos, sin;

    enum D = 3.141592653589793 / 180.0;
    immutable cl = cos(lat * D);
    return V3(cl * cos(lon * D), cl * sin(lon * D), sin(lat * D));
}

private V3 vcross(V3 a, V3 b) @nogc nothrow pure @safe
{
    return V3(a.y * b.z - a.z * b.y, a.z * b.x - a.x * b.z, a.x * b.y - a.y * b.x);
}

private double vdot(V3 a, V3 b) @nogc nothrow pure @safe
{
    return a.x * b.x + a.y * b.y + a.z * b.z;
}

private enum SPH_EPS = 1e-12;

/// Does unit vector p lie on the minor arc a-b?
private bool onArc(V3 p, V3 a, V3 b) @nogc nothrow
{
    import core.stdc.math : fabs, sqrt;

    auto n = vcross(a, b);
    immutable nl = sqrt(vdot(n, n));
    if (nl < SPH_EPS)
        return fabs(p.x - a.x) < SPH_EPS && fabs(p.y - a.y) < SPH_EPS && fabs(p.z - a.z) < SPH_EPS;
    if (fabs(vdot(p, n)) / nl > SPH_EPS)
        return false;
    // between a and b: p·a >= a·b and p·b >= a·b (within the minor arc)
    immutable ab = vdot(a, b);
    return vdot(p, a) >= ab - SPH_EPS && vdot(p, b) >= ab - SPH_EPS;
}

/// The angle subtended at p by the arc a-b (signed, in p's tangent plane).
private double subtend(V3 p, V3 a, V3 b) @nogc nothrow
{
    import core.stdc.math : atan2;

    return atan2(vdot(p, vcross(a, b)), vdot(a, b) - vdot(p, a) * vdot(p, b));
}

private double winding(ref const GShape s, size_t r, V3 p) @nogc nothrow
{
    immutable a = s.ringStart(r), b = s.ringEnd[r];
    double w = 0;
    foreach (k; a .. b - 1)
        w += subtend(p, unitOf(s.xs[k], s.ys[k]), unitOf(s.xs[k + 1], s.ys[k + 1]));
    return w;
}

/// The ring's interior orientation sign (+1/-1): its smaller region is the
/// interior (redis:8 corrects ring orientation).
private int ringSign(ref const GShape s, size_t r) @nogc nothrow
{
    import core.stdc.math : sqrt, fabs;

    immutable a = s.ringStart(r), b = s.ringEnd[r];
    V3 c = V3(0, 0, 0);
    foreach (k; a .. b - 1)
    {
        auto u = unitOf(s.xs[k], s.ys[k]);
        c.x += u.x;
        c.y += u.y;
        c.z += u.z;
    }
    immutable l = sqrt(vdot(c, c));
    if (l < SPH_EPS)
        return 1;
    auto anti = V3(-c.x / l, -c.y / l, -c.z / l);
    immutable wa = winding(s, r, anti);
    if (fabs(wa) > 3.141592653589793)
        return wa > 0 ? -1 : 1;
    immutable wc = winding(s, r, V3(c.x / l, c.y / l, c.z / l));
    return wc >= 0 ? 1 : -1;
}

/// 1 inside, 0 on the boundary, -1 outside (one ring, SPHERICAL).
private int ringSideSph(ref const GShape s, size_t r, V3 p) @nogc nothrow
{
    import core.stdc.math : fabs;

    immutable a = s.ringStart(r), b = s.ringEnd[r];
    foreach (k; a .. b - 1)
        if (onArc(p, unitOf(s.xs[k], s.ys[k]), unitOf(s.xs[k + 1], s.ys[k + 1])))
            return 0;
    immutable w = winding(s, r, p);
    if (fabs(w) < 3.141592653589793)
        return -1;
    return (w > 0 ? 1 : -1) == ringSign(s, r) ? 1 : -1;
}

/// A point against a polygon: 1 interior, 0 boundary, -1 exterior.
int pointSide(ref const GShape poly, double px, double py, bool sph) @nogc nothrow
{
    immutable V3 p = sph ? unitOf(px, py) : V3(0, 0, 0);
    immutable o = sph ? ringSideSph(poly, 0, p) : ringSideFlat(poly, 0, px, py);
    if (o <= 0)
        return o;
    foreach (h; 1 .. poly.rings())
    {
        immutable hs = sph ? ringSideSph(poly, h, p) : ringSideFlat(poly, h, px, py);
        if (hs == 0)
            return 0;
        if (hs > 0)
            return -1;
    }
    return 1;
}

/// Segment / arc intersection kinds: 0 none, 1 touching (an endpoint or
/// collinear contact), 2 proper crossing.
private int segRel(ref const GShape a, size_t i, ref const GShape b, size_t j, bool sph) @nogc nothrow
{
    immutable ax1 = a.xs[i], ay1 = a.ys[i], ax2 = a.xs[i + 1], ay2 = a.ys[i + 1];
    immutable bx1 = b.xs[j], by1 = b.ys[j], bx2 = b.xs[j + 1], by2 = b.ys[j + 1];
    if (!sph)
    {
        immutable d1 = cross(bx1, by1, bx2, by2, ax1, ay1);
        immutable d2 = cross(bx1, by1, bx2, by2, ax2, ay2);
        immutable d3 = cross(ax1, ay1, ax2, ay2, bx1, by1);
        immutable d4 = cross(ax1, ay1, ax2, ay2, bx2, by2);
        if (((d1 > 0 && d2 < 0) || (d1 < 0 && d2 > 0)) && ((d3 > 0 && d4 < 0) || (d3 < 0 && d4 > 0)))
            return 2;
        if (onSegFlat(ax1, ay1, bx1, by1, bx2, by2) || onSegFlat(ax2, ay2, bx1, by1, bx2, by2)
                || onSegFlat(bx1, by1, ax1, ay1, ax2, ay2) || onSegFlat(bx2, by2, ax1, ay1, ax2, ay2))
            return 1;
        return 0;
    }
    auto A1 = unitOf(ax1, ay1), A2 = unitOf(ax2, ay2), B1 = unitOf(bx1, by1), B2 = unitOf(bx2, by2);
    if (onArc(A1, B1, B2) || onArc(A2, B1, B2) || onArc(B1, A1, A2) || onArc(B2, A1, A2))
        return 1;
    auto na = vcross(A1, A2), nb = vcross(B1, B2);
    immutable s1 = vdot(B1, na), s2 = vdot(B2, na), s3 = vdot(A1, nb), s4 = vdot(A2, nb);
    if (!((s1 > 0 && s2 < 0) || (s1 < 0 && s2 > 0)) || !((s3 > 0 && s4 < 0) || (s3 < 0 && s4 > 0)))
        return 0;
    // the great circles cross at ±x: the crossing must be on both minor arcs
    auto x = vcross(na, nb);
    immutable ab = vdot(A1, A2), bb = vdot(B1, B2);
    foreach (sgn; [1.0, -1.0])
    {
        auto y = V3(x.x * sgn, x.y * sgn, x.z * sgn);
        import core.stdc.math : sqrt;

        immutable l = sqrt(vdot(y, y));
        if (l == 0)
            continue;
        y = V3(y.x / l, y.y / l, y.z / l);
        if (vdot(y, A1) >= ab && vdot(y, A2) >= ab && vdot(y, B1) >= bb && vdot(y, B2) >= bb)
            return 2;
    }
    return 0;
}

/// The most any edge of a meets any edge of b (0 none, 1 touch, 2 cross).
private int edgesMeet(ref const GShape a, ref const GShape b, bool sph) @nogc nothrow
{
    int best = 0;
    foreach (ra; 0 .. a.rings())
        foreach (i; a.ringStart(ra) .. a.ringEnd[ra] - 1)
            foreach (rb; 0 .. b.rings())
                foreach (j; b.ringStart(rb) .. b.ringEnd[rb] - 1)
                {
                    immutable r = segRel(a, i, b, j, sph);
                    if (r == 2)
                        return 2;
                    if (r > best)
                        best = r;
                }
    return best;
}

/// Is polygon a covered by polygon b with a common interior (OGC within)?
private bool polyWithin(ref const GShape a, ref const GShape b, bool sph) @nogc nothrow
{
    if (edgesMeet(a, b, sph) == 2)
        return false;
    bool interior;
    foreach (k; 0 .. a.xs.length)
    {
        immutable s = pointSide(b, a.xs[k], a.ys[k], sph);
        if (s < 0)
            return false;
        if (s > 0)
            interior = true;
    }
    // edge midpoints: a concave b can leave an edge between two boundary points
    foreach (ra; 0 .. a.rings())
        foreach (i; a.ringStart(ra) .. a.ringEnd[ra] - 1)
        {
            double mx = (a.xs[i] + a.xs[i + 1]) / 2, my = (a.ys[i] + a.ys[i + 1]) / 2;
            if (sph)
                arcMid(a.xs[i], a.ys[i], a.xs[i + 1], a.ys[i + 1], mx, my);
            immutable s = pointSide(b, mx, my, sph);
            if (s < 0)
                return false;
            if (s > 0 && ra == 0)
                interior = true;
        }
    // a hole of b inside a leaves part of a outside b
    foreach (h; 1 .. b.rings())
    {
        immutable st = b.ringStart(h);
        if (pointSide(a, b.xs[st], b.ys[st], sph) > 0)
        {
            // the hole's vertex is interior to a: unless a's own hole covers it
            return false;
        }
    }
    if (!interior)
    {
        // every vertex and midpoint on b's boundary (equal shapes, or a
        // shape filling a hole of b): decide by a point inside a
        double ix, iy;
        if (interiorPoint(a, sph, ix, iy))
            interior = pointSide(b, ix, iy, sph) > 0;
    }
    return interior;
}

/// The midpoint of the great-circle arc between two lon/lat points.
private void arcMid(double x1, double y1, double x2, double y2, ref double mx, ref double my) @nogc nothrow
{
    import core.stdc.math : atan2, sqrt;

    auto a = unitOf(x1, y1), b = unitOf(x2, y2);
    auto m = V3(a.x + b.x, a.y + b.y, a.z + b.z);
    immutable l = sqrt(vdot(m, m));
    if (l < SPH_EPS)
        return;
    enum R = 180.0 / 3.141592653589793;
    mx = atan2(m.y, m.x) * R;
    my = atan2(m.z, sqrt(m.x * m.x + m.y * m.y)) * R;
}

/// Some point strictly inside polygon s (fan-triangle centroids tried in turn).
private bool interiorPoint(ref const GShape s, bool sph, out double px, out double py) @nogc nothrow
{
    import core.stdc.math : atan2, sqrt;

    immutable a = s.ringStart(0), b = s.ringEnd[0];
    foreach (k; a + 1 .. b - 2)
    {
        px = (s.xs[a] + s.xs[k] + s.xs[k + 1]) / 3;
        py = (s.ys[a] + s.ys[k] + s.ys[k + 1]) / 3;
        if (sph)
        {
            // the centroid on the sphere
            auto u = unitOf(s.xs[a], s.ys[a]), v = unitOf(s.xs[k], s.ys[k]), w = unitOf(s.xs[k + 1], s.ys[k + 1]);
            auto c = V3(u.x + v.x + w.x, u.y + v.y + w.y, u.z + v.z + w.z);
            enum R = 180.0 / 3.141592653589793;
            px = atan2(c.y, c.x) * R;
            py = atan2(c.z, sqrt(c.x * c.x + c.y * c.y)) * R;
        }
        if (pointSide(s, px, py, sph) > 0)
            return true;
    }
    foreach (k; a .. b - 1)
        foreach (j; k + 2 .. b - 1)
        {
            px = (s.xs[k] + s.xs[j]) / 2;
            py = (s.ys[k] + s.ys[j]) / 2;
            if (pointSide(s, px, py, sph) > 0)
                return true;
        }
    return false;
}

/// SPHERICAL: a coordinate beyond [-180, 180] x [-90, 90] relates to nothing.
private bool sphOutOfRange(ref const GShape s) @nogc nothrow pure @safe
{
    if (s.point)
        return s.x < -180 || s.x > 180 || s.y < -90 || s.y > 90;
    foreach (k; 0 .. s.xs.length)
        if (s.xs[k] < -180 || s.xs[k] > 180 || s.ys[k] < -90 || s.ys[k] > 90)
            return true;
    return false;
}

/// Do two shapes intersect (boundaries included)?
private bool shapesIntersect(ref const GShape a, ref const GShape b, bool sph) @nogc nothrow
{
    if (a.point && b.point)
        return a.x == b.x && a.y == b.y;
    if (a.point)
        return pointSide(b, a.x, a.y, sph) >= 0;
    if (b.point)
        return pointSide(a, b.x, b.y, sph) >= 0;
    if (!sph && (a.maxx < b.minx || b.maxx < a.minx || a.maxy < b.miny || b.maxy < a.miny))
        return false;
    if (edgesMeet(a, b, sph) > 0)
        return true;
    if (pointSide(b, a.xs[0], a.ys[0], sph) >= 0)
        return true;
    if (pointSide(a, b.xs[0], b.ys[0], sph) >= 0)
        return true;
    return false;
}

/// doc WITHIN query.
private bool shapeWithin(ref const GShape d, ref const GShape q, bool sph) @nogc nothrow
{
    if (q.point)
        return false; // nothing but a point fits a point, and redis:8 says no
    if (d.point)
        return pointSide(q, d.x, d.y, sph) > 0;
    if (!sph && (d.minx < q.minx || d.maxx > q.maxx || d.miny < q.miny || d.maxy > q.maxy))
        return false;
    return polyWithin(d, q, sph);
}

enum GPred : ubyte
{
    contains = 1,
    within = 2,
    disjoint = 3,
    intersects = 4,
}

/// Does the stored shape `d` satisfy `pred` against the query shape `q`?
bool shapeRelate(ref const GShape d, ref const GShape q, GPred pred, bool sph) @nogc nothrow
{
    if (sph && (sphOutOfRange(d) || sphOutOfRange(q)))
        return pred == GPred.disjoint;
    final switch (pred)
    {
    case GPred.within:
        return shapeWithin(d, q, sph);
    case GPred.contains:
        return shapeWithin(q, d, sph);
    case GPred.intersects:
        return shapesIntersect(d, q, sph);
    case GPred.disjoint:
        return !shapesIntersect(d, q, sph);
    }
}

// ---------------------------------------------------------------- validity

private double ringArea2Flat(ref const GShape s, size_t r) @nogc nothrow @safe
{
    immutable a = s.ringStart(r), b = s.ringEnd[r];
    double acc = 0;
    foreach (k; a .. b - 1)
        acc += s.xs[k] * s.ys[k + 1] - s.xs[k + 1] * s.ys[k];
    return acc;
}

private void reverseRing(ref GShape s, size_t r) @nogc nothrow @trusted
{
    immutable a = s.ringStart(r), b = s.ringEnd[r];
    auto xs = cast(double[]) s.xs, ys = cast(double[]) s.ys;
    size_t i = a, j = b - 1;
    while (i < j)
    {
        immutable tx = xs[i], ty = ys[i];
        xs[i] = xs[j];
        ys[i] = ys[j];
        xs[j] = tx;
        ys[j] = ty;
        i++;
        j--;
    }
}

private void fmtCoord(ref GErr e, double v) @nogc nothrow @trusted
{
    char[40] nb = void;
    immutable k = snprintf(nb.ptr, nb.length, "%g", v);
    e.put(nb[0 .. k]);
}

/// redis:8's validity checks (in its order: coordinates, too few points,
/// topological dimension, spikes, orientation, holes outside, self
/// intersections). Corrects ring orientation in place (FLAT: outer ring
/// counter-clockwise-agnostic). Returns false with `e` set.
bool validateShape(ref GShape s, bool sph, ref GErr e) @nogc nothrow @trusted
{
    import core.stdc.math : isfinite;

    enum pre = "invalid geometry: ";
    if (s.point)
    {
        if (!isfinite(s.x) || !isfinite(s.y))
        {
            e.put(pre);
            e.put("Geometry has point(s) with invalid coordinate(s)");
            return false;
        }
        return true;
    }
    foreach (k; 0 .. s.xs.length)
        if (!isfinite(s.xs[k]) || !isfinite(s.ys[k]))
        {
            e.put(pre);
            e.put("Geometry has point(s) with invalid coordinate(s)");
            return false;
        }
    if (s.rings() == 0)
    {
        e.put(pre);
        e.put("Geometry has too few points");
        return false;
    }
    foreach (r; 0 .. s.rings())
        if (s.ringEnd[r] - s.ringStart(r) < 4)
        {
            e.put(pre);
            e.put("Geometry has too few points");
            return false;
        }
    foreach (r; 0 .. s.rings())
    {
        // distinct points (consecutive duplicates dropped)
        immutable a = s.ringStart(r), b = s.ringEnd[r];
        size_t distinct = 1;
        foreach (k; a + 1 .. b - 1)
            if (s.xs[k] != s.xs[k - 1] || s.ys[k] != s.ys[k - 1])
                distinct++;
        if (distinct < 3)
        {
            e.put(pre);
            e.put("Geometry has wrong topological dimension");
            return false;
        }
    }
    foreach (r; 0 .. s.rings())
    {
        // spikes: three consecutive distinct vertices, the walk turns back
        immutable a = s.ringStart(r), b = s.ringEnd[r];
        size_t[512] idx = void;
        size_t m = 0;
        foreach (k; a .. b - 1)
            if (m == 0 || s.xs[k] != s.xs[idx[m - 1]] || s.ys[k] != s.ys[idx[m - 1]])
                if (m < idx.length)
                    idx[m++] = k;
        if (m > 1 && s.xs[idx[m - 1]] == s.xs[idx[0]] && s.ys[idx[m - 1]] == s.ys[idx[0]])
            m--;
        foreach (tt; 1 .. m + 1)
        {
            // (the ring's first vertex is checked last, as redis:8 reports)
            immutable t = tt % m;
            immutable p0 = idx[(t + m - 1) % m], p1 = idx[t], p2 = idx[(t + 1) % m];
            immutable cr = cross(s.xs[p0], s.ys[p0], s.xs[p1], s.ys[p1], s.xs[p2], s.ys[p2]);
            immutable dt = (s.xs[p1] - s.xs[p0]) * (s.xs[p2] - s.xs[p1])
                + (s.ys[p1] - s.ys[p0]) * (s.ys[p2] - s.ys[p1]);
            if (cr == 0 && dt < 0)
            {
                e.put(pre);
                e.put("Geometry has spikes. A spike point was found with apex at (");
                fmtCoord(e, s.xs[p1]);
                e.put(", ");
                fmtCoord(e, s.ys[p1]);
                e.put(")");
                return false;
            }
        }
    }
    if (!sph)
    {
        // orientation: rings are corrected (outer and holes); a zero area
        // cannot be
        foreach (r; 0 .. s.rings())
        {
            immutable ar = ringArea2Flat(s, r);
            if (ar == 0)
            {
                e.put(pre);
                e.put("Geometry has wrong orientation");
                return false;
            }
            if (ar > 0)
                reverseRing(s, r); // stored clockwise (any consistent choice works)
        }
    }
    // self intersections: crossing or overlapping edges (rings may touch at
    // a point, a ring may not touch itself away from its own neighbours)
    foreach (ra; 0 .. s.rings())
        foreach (i; s.ringStart(ra) .. s.ringEnd[ra] - 1)
            foreach (rb; ra .. s.rings())
                foreach (j; s.ringStart(rb) .. s.ringEnd[rb] - 1)
                {
                    if (rb == ra && j <= i)
                        continue;
                    immutable rel = segRel(s, i, s, j, sph);
                    if (rel == 0)
                        continue;
                    if (ra == rb)
                    {
                        immutable rs = s.ringStart(ra), rl = s.ringEnd[ra] - 1 - rs;
                        immutable adjacent = j == i + 1 || (i == rs && j == rs + rl - 1);
                        if (adjacent && rel == 1)
                        {
                            // neighbours share their vertex: fine unless they overlap
                            if (!collinearOverlap(s, i, j))
                                continue;
                        }
                        else if (rel == 1 && degenerateEdge(s, i, j))
                            continue;
                    }
                    else if (rel == 1 && !collinearOverlap(s, i, j))
                        continue; // rings touching at a point
                    double px, py;
                    crossPoint(s, i, j, px, py);
                    e.put(pre);
                    e.put("Geometry has invalid self-intersections. A self-intersection point was found at (");
                    fmtCoord(e, px);
                    e.put(", ");
                    fmtCoord(e, py);
                    e.put(")");
                    return false;
                }
    // holes inside the outer ring
    foreach (h; 1 .. s.rings())
    {
        immutable hs = s.ringStart(h), he = s.ringEnd[h];
        bool outside;
        foreach (k; hs .. he - 1)
        {
            GShape outer = s;
            outer.ringEnd = s.ringEnd[0 .. 1];
            if (pointSide(outer, s.xs[k], s.ys[k], sph) < 0)
            {
                outside = true;
                break;
            }
        }
        if (outside)
        {
            e.put(pre);
            e.put("Geometry has interior rings defined outside the outer boundary");
            return false;
        }
    }
    return true;
}

private bool degenerateEdge(ref const GShape s, size_t i, size_t j) @nogc nothrow pure @safe
{
    return (s.xs[i] == s.xs[i + 1] && s.ys[i] == s.ys[i + 1]) || (s.xs[j] == s.xs[j + 1] && s.ys[j] == s.ys[j + 1]);
}

private bool collinearOverlap(ref const GShape s, size_t i, size_t j) @nogc nothrow @safe
{
    if (cross(s.xs[i], s.ys[i], s.xs[i + 1], s.ys[i + 1], s.xs[j], s.ys[j]) != 0
            || cross(s.xs[i], s.ys[i], s.xs[i + 1], s.ys[i + 1], s.xs[j + 1], s.ys[j + 1]) != 0)
        return false;
    // projections overlap on more than a point
    immutable dx = s.xs[i + 1] - s.xs[i], dy = s.ys[i + 1] - s.ys[i];
    double t(double x, double y)
    {
        return (x - s.xs[i]) * dx + (y - s.ys[i]) * dy;
    }

    immutable L = dx * dx + dy * dy;
    double a = t(s.xs[j], s.ys[j]), b = t(s.xs[j + 1], s.ys[j + 1]);
    if (a > b)
    {
        immutable tmp = a;
        a = b;
        b = tmp;
    }
    immutable lo = a > 0 ? a : 0, hi = b < L ? b : L;
    return hi > lo;
}

private void crossPoint(ref const GShape s, size_t i, size_t j, out double px, out double py) @nogc nothrow @safe
{
    immutable x1 = s.xs[i], y1 = s.ys[i], x2 = s.xs[i + 1], y2 = s.ys[i + 1];
    immutable x3 = s.xs[j], y3 = s.ys[j], x4 = s.xs[j + 1], y4 = s.ys[j + 1];
    immutable den = (x1 - x2) * (y3 - y4) - (y1 - y2) * (x3 - x4);
    if (den == 0)
    {
        // collinear / touching: the first shared point
        if (onSegFlat(x3, y3, x1, y1, x2, y2))
        {
            px = x3;
            py = y3;
        }
        else if (onSegFlat(x4, y4, x1, y1, x2, y2))
        {
            px = x4;
            py = y4;
        }
        else
        {
            px = x1;
            py = y1;
        }
        return;
    }
    immutable t = ((x1 - x3) * (y3 - y4) - (y1 - y3) * (x3 - x4)) / den;
    px = x1 + t * (x2 - x1);
    py = y1 + t * (y2 - y1);
}
