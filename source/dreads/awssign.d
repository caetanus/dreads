/// The signature that clients of AWS put on a request ("Signature Version 4"), checked. Whoever signs has a name
/// (the "access key id": here an ACL user) and a secret (a password of theirs), and the secret never comes over.
///
/// What is kept of the secret is what HMAC-SHA256 makes of its key before it sees any message: the secret cannot be
/// had back from it, but it signs as well as the secret does, for this protocol and no other.
module dreads.awssign;

@safe nothrow @nogc:

/// SHA-256 and HMAC-SHA256 are libsodium's.
private struct Sha256
{
    import libsodium.crypto_hash_sha256;

    private crypto_hash_sha256_state st;

@safe nothrow @nogc:
    static Sha256 begin() @trusted
    {
        Sha256 s;
        crypto_hash_sha256_init(&s.st);
        return s;
    }

    void put(scope const(char)[] d) @trusted { crypto_hash_sha256_update(&st, cast(const(ubyte)*) d.ptr, d.length); }

    ubyte[32] finish() @trusted
    {
        ubyte[32] o;
        crypto_hash_sha256_final(&st, o.ptr);
        return o;
    }
}

private struct Hmac
{
    import libsodium.crypto_auth_hmacsha256;

    private crypto_auth_hmacsha256_state st;

@safe nothrow @nogc:
    this(scope const(ubyte)[] key) @trusted { crypto_auth_hmacsha256_init(&st, key.ptr, key.length); }

    void put(scope const(char)[] d) @trusted { crypto_auth_hmacsha256_update(&st, cast(const(ubyte)*) d.ptr, d.length); }

    ubyte[32] finish() @trusted
    {
        ubyte[32] o;
        crypto_auth_hmacsha256_final(&st, o.ptr);
        return o;
    }
}

/// What is kept of a secret.
alias Kept = ubyte[64];

Kept keep(scope const(char)[] secret) @trusted
{
    import libsodium.utils : sodium_memzero;

    // the key is "AWS4" and the secret; one of more than 64 bytes counts as its hash (as HMAC has it)
    ubyte[64] k = 0;
    size_t n = 4 + secret.length;
    if (n > 64)
    {
        auto s = Sha256.begin;
        s.put("AWS4");
        s.put(secret);
        k[0 .. 32] = s.finish[];
        n = 32;
    }
    else
    {
        k[0 .. 4] = cast(const(ubyte)[]) "AWS4";
        k[4 .. n] = cast(const(ubyte)[]) secret;
    }
    auto h = Hmac(k[0 .. n]);
    Kept o;
    foreach (i; 0 .. 32)
    {
        o[i] = cast(ubyte)(h.st.ictx.state[i / 4] >> (24 - 8 * (i % 4)));
        o[32 + i] = cast(ubyte)(h.st.octx.state[i / 4] >> (24 - 8 * (i % 4)));
    }
    sodium_memzero(k.ptr, k.sizeof);
    sodium_memzero(&h, h.sizeof);
    return o;
}

private Hmac begun(ref const Kept k)
{
    Hmac h;
    h.st.ictx.state = h.st.octx.state = 0;
    foreach (i; 0 .. 32)
    {
        h.st.ictx.state[i / 4] |= k[i] << (24 - 8 * (i % 4));
        h.st.octx.state[i / 4] |= k[32 + i] << (24 - 8 * (i % 4));
    }
    h.st.ictx.count = h.st.octx.count = 512; // (bits: one block, of the key)
    return h;
}

/// A request as it says it was signed.
struct Signed
{
    const(char)[] user, scope_, signedHeaders, signature, time;
    private ubyte[32] request; // the hash of what was signed

@safe nothrow @nogc:
    /// By whoever has this secret?
    bool by(ref const Kept k) const
    {
        // scope_: day/region/service/aws4_request
        size_t[4] at;
        size_t n;
        foreach (i, c; scope_)
            if (c == '/' && n < 4)
                at[n++] = i;
        if (n != 3)
            return false;
        auto h = begun(k);
        h.put(scope_[0 .. at[0]]);
        auto key = h.finish;
        void next(scope const(char)[] s)
        {
            auto m = Hmac(key[]);
            m.put(s);
            key = m.finish;
        }

        next(scope_[at[0] + 1 .. at[1]]);
        next(scope_[at[1] + 1 .. at[2]]);
        next(scope_[at[2] + 1 .. $]);
        auto m = Hmac(key[]);
        m.put("AWS4-HMAC-SHA256\n");
        m.put(time);
        m.put("\n");
        m.put(scope_);
        m.put("\n");
        char[64] hx;
        m.put(hex(request, hx));
        const want = hex(m.finish, hx);
        return signature.length == 64 && same(signature, want);
    }
}

private bool same(scope const(char)[] a, scope const(char)[] b) @trusted
{
    import libsodium.utils : sodium_memcmp;

    return a.length == b.length && sodium_memcmp(a.ptr, b.ptr, a.length) == 0;
}

private const(char)[] hex(ubyte[32] b, return ref char[64] o)
{
    foreach (i, x; b)
    {
        o[2 * i] = "0123456789abcdef"[x >> 4];
        o[2 * i + 1] = "0123456789abcdef"[x & 15];
    }
    return o[];
}

/// Read the signature of a request: `head` is its first line and headers, `now` the time in seconds.
/// Null: well, and `r` is to be asked `by` whom. Otherwise what is wrong with it.
string readSigned(const(char)[] head, scope const(char)[] content, long now, out Signed r)
{
    enum ALGO = "AWS4-HMAC-SHA256";
    const auth = headerOf(head, "authorization");
    if (auth.length <= ALGO.length || auth[0 .. ALGO.length] != ALGO)
        return "MissingAuthenticationToken";
    const(char)[] cred;
    size_t i = ALGO.length;
    while (i < auth.length)
    {
        while (i < auth.length && (auth[i] == ' ' || auth[i] == ','))
            i++;
        size_t e = i;
        while (e < auth.length && auth[e] != ',')
            e++;
        auto part = auth[i .. e];
        i = e;
        while (part.length && part[$ - 1] == ' ')
            part = part[0 .. $ - 1];
        static const(char)[] after(return const(char)[] s, scope const(char)[] name)
        {
            return s.length > name.length && s[0 .. name.length] == name ? s[name.length .. $] : null;
        }

        if (auto v = after(part, "Credential="))
            cred = v;
        else if (auto v = after(part, "SignedHeaders="))
            r.signedHeaders = v;
        else if (auto v = after(part, "Signature="))
            r.signature = v;
    }
    // Credential=<name>/<day>/<region>/<service>/aws4_request, and the name may have a / as well
    size_t slashes, cut;
    foreach_reverse (k, c; cred)
        if (c == '/' && ++slashes == 4)
        {
            cut = k;
            break;
        }
    if (slashes != 4 || r.signature.length == 0 || r.signedHeaders.length == 0)
        return "IncompleteSignature";
    r.user = cred[0 .. cut];
    r.scope_ = cred[cut + 1 .. $];
    if (r.scope_.length < 13 + 8 || r.scope_[$ - 13 .. $] != "/aws4_request")
        return "IncompleteSignature";

    // when: 20261230T235959Z, of the day in the credential, and not long ago (nobody sends it again tomorrow)
    r.time = headerOf(head, "x-amz-date");
    long t;
    if (!readTime(r.time, t) || r.scope_[0 .. 8] != r.time[0 .. 8] || r.scope_[8] != '/')
        return "IncompleteSignature";
    if (t < now - 15 * 60 || t > now + 15 * 60)
        return "RequestExpired";

    // what has to be signed, or anybody could change it on the way
    if (!lists(r.signedHeaders, "host") || !lists(r.signedHeaders, "x-amz-date")
            || headerOf(head, "x-amz-target").length && !lists(r.signedHeaders, "x-amz-target"))
        return "IncompleteSignature";

    auto s = Sha256.begin;
    size_t sp1, sp2, eol;
    while (eol < head.length && head[eol] != '\r')
        eol++;
    const line = head[0 .. eol];
    while (sp1 < line.length && line[sp1] != ' ')
        sp1++;
    sp2 = line.length;
    foreach_reverse (k, c; line)
        if (c == ' ')
        {
            sp2 = k;
            break;
        }
    if (sp2 <= sp1)
        return "IncompleteSignature";
    s.put(line[0 .. sp1]);
    s.put("\n");
    const target = line[sp1 + 1 .. sp2];
    // the path, with what is not plain in it told as %XX (what came as %XX is so once more). A query is no part of
    // this protocol, and is not taken.
    foreach (k, c; target)
    {
        if (c == '?')
            return "IncompleteSignature";
        if (c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == '~' || c == '/')
            s.put(target[k .. k + 1]);
        else
        {
            const char[3] x = ['%', "0123456789ABCDEF"[c >> 4], "0123456789ABCDEF"[c & 15]];
            s.put(x[]);
        }
    }
    s.put("\n\n");
    for (size_t a = 0; a < r.signedHeaders.length;)
    {
        size_t e = a;
        while (e < r.signedHeaders.length && r.signedHeaders[e] != ';')
            e++;
        const name = r.signedHeaders[a .. e];
        a = e + 1;
        const v = headerOf(head, name);
        if (v is null)
            return "IncompleteSignature";
        s.put(name);
        s.put(":");
        size_t end = v.length;
        while (end && (v[end - 1] == ' ' || v[end - 1] == '\t'))
            end--;
        foreach (k; 0 .. end) // (spaces that follow one another count as one)
            if (v[k] != ' ' || k == 0 || v[k - 1] != ' ')
                s.put(v[k .. k + 1]);
        s.put("\n");
    }
    s.put("\n");
    s.put(r.signedHeaders);
    s.put("\n");
    auto c = Sha256.begin;
    c.put(content);
    char[64] hx;
    s.put(hex(c.finish, hx));
    r.request = s.finish;
    return null;
}

private bool lists(scope const(char)[] all, scope const(char)[] name)
{
    for (size_t a = 0; a <= all.length;)
    {
        size_t e = a;
        while (e < all.length && all[e] != ';')
            e++;
        if (all[a .. e] == name)
            return true;
        a = e + 1;
    }
    return false;
}

/// The value of a header (`name` in small letters); the first, if there are more. Null: it is not there.
private const(char)[] headerOf(return scope const(char)[] head, scope const(char)[] name)
{
    size_t i;
    while (i < head.length && head[i] != '\n') // (the first line)
        i++;
    i++;
    while (i < head.length)
    {
        size_t e = i;
        while (e < head.length && head[e] != '\r' && head[e] != '\n')
            e++;
        const l = head[i .. e];
        i = e + 1;
        while (i < head.length && head[i] == '\n')
            i++;
        if (l.length <= name.length || l[name.length] != ':')
            continue;
        bool same = true;
        foreach (k, c; l[0 .. name.length])
            same &= (c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c) == name[k];
        if (!same)
            continue;
        size_t v = name.length + 1;
        while (v < l.length && (l[v] == ' ' || l[v] == '\t'))
            v++;
        return l[v .. $];
    }
    return null;
}

private bool readTime(scope const(char)[] s, out long t)
{
    if (s.length != 16 || s[8] != 'T' || s[15] != 'Z')
        return false;
    foreach (i, c; s)
        if (i != 8 && i != 15 && (c < '0' || c > '9'))
            return false;
    int num(size_t from, size_t n)
    {
        int v;
        foreach (c; s[from .. from + n])
            v = v * 10 + (c - '0');
        return v;
    }

    immutable y0 = num(0, 4), m = num(4, 2), d = num(6, 2);
    if (m < 1 || m > 12 || d < 1 || d > 31)
        return false;
    // days since 1970, by years that begin in March
    immutable y = m <= 2 ? y0 - 1 : y0;
    immutable long doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    immutable long days = 365L * y + y / 4 - y / 100 + y / 400 + doy - 719_468;
    t = days * 86_400 + num(9, 2) * 3600 + num(11, 2) * 60 + num(13, 2);
    return true;
}

unittest
{
    long t;
    assert(readTime("20150830T123600Z", t) && t == 1_440_938_160);
    assert(readTime("20240229T000000Z", t) && t == 1_709_164_800);
}

unittest // the documentation's own example, "get-vanilla" of its test suite
{
    enum HEAD = "GET / HTTP/1.1\r\nHost:example.amazonaws.com\r\nX-Amz-Date:20150830T123600Z\r\nAuthorization: AWS4-HMAC-SHA256 "
        ~ "Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, "
        ~ "Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31\r\n\r\n";
    Signed r;
    assert(readSigned(HEAD, "", 1_440_938_160, r) is null);
    assert(r.user == "AKIDEXAMPLE");
    auto k = keep("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"), other = keep("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEy");
    assert(r.by(k) && !r.by(other));
    assert(readSigned(HEAD, "x", 1_440_938_160, r) is null && !r.by(k));
    assert(readSigned(HEAD, "", 1_440_938_160 + 901, r) == "RequestExpired");
    assert(readSigned("GET / HTTP/1.1\r\nHost: x\r\n\r\n", "", 0, r) == "MissingAuthenticationToken");
}
