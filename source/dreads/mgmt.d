/// The HTTP API with which RabbitMQ is managed, for the AMQP side of dreads: what `rabbitmqadmin`,
/// monitoring and operators ask.
///
/// It runs on the main thread. What is there is read where that thread has it; what is changed goes
/// through our own AMQP port as the user who asks (see dreads.amqpself), so that a queue made here is
/// one like any other, under the same rules. There is one virtual host, "/". Users and their rights
/// are those of the ACL: they are shown here, and changed with ACL SETUSER.
///
/// Answers, codes and words are those measured with RabbitMQ 3.13 (test/d/checks/management.d).
module dreads.mgmt;

version (DreadsDashboard):

import core.time : seconds;
import std.utf : UTFException;
import std.json : JSONOptions, JSONType, JSONValue, parseJSON;

import vibe.core.net : TCPConnection;
import vibe.core.stream : IOMode;

import dreads.amqpself : Broker, jsonString, Refused, tableJson, Taken;
import dreads.config : dreadsVersion, gConfig;

private enum NODE = "dreads@localhost";
private enum HEAD_MOST = 64 << 10, BODY_MOST = 64 << 20; // bytes of a request
private enum TAKEN_MOST = 64 << 20; // bytes of messages in an answer

public void startManagement() nothrow
{
    import core.stdc.stdio : printf;
    import dreads.listen : listenTCP;
    import dreads.skinview : skinsStart;

    if (gConfig.mgmtPort == 0)
        return;
    try
    {
        skinsStart();
        listenTCP(gConfig.mgmtPort, delegate(TCPConnection conn) @trusted nothrow { serve(conn); }, gConfig.mgmtBind);
        printf("dreads management API on port %u\n", cast(uint) gConfig.mgmtPort);
    }
    catch (Exception)
    {
    }
}

// ---------------------------------------------------------------------------- questions and answers

private struct Question
{
    string method;
    string[] path; /// decoded, without "api"
    string[string] query;
    string body_;
    string user = "guest", pass = "guest";

    /// The object that was sent; an empty one when there was nothing.
    JSONValue json() const
    {
        if (body_.length == 0)
            return JSONValue((JSONValue[string]).init);
        import std.encoding : isValid;

        JSONValue v;
        try
            v = body_.isValid ? body_.parseJSON(64) : JSONValue(null);
        catch (Exception)
            throw bad("not_json");
        if (v.type != JSONType.object)
            throw bad("not_json");
        return v;
    }

    bool asks(string name) const { return query.get(name, "") == "true"; }
}

private struct Answer
{
    int code = 200;
    JSONValue json;
    bool empty; /// no body
    string location;
}

/// An answer that is an error.
private final class No : Exception
{
    int code;
    JSONValue json;

    this(int code, JSONValue json) @safe pure nothrow
    {
        super("");
        this.code = code;
        this.json = json;
    }
}

private No no(int code, string error, JSONValue reason) @safe
{
    return new No(code, JSONValue(["error": JSONValue(error), "reason": reason]));
}

private No no(int code, string error, string reason) @safe { return no(code, error, JSONValue(reason)); }
private No bad(string reason) @safe { return no(400, "bad_request", reason); }
private No bad(JSONValue[] reason...) @safe { return no(400, "bad_request", JSONValue(reason.dup)); }
private No absent() @safe { return no(404, "Object Not Found", "Not Found"); }
private No notAllowed() @safe { return new No(405, JSONValue(null)); }

private Answer done(int code = 204, string location = null) @safe
{
    Answer a = {code: code, empty: true, location: location};
    return a;
}

private Answer told(JSONValue v) @safe
{
    Answer a = {json: v};
    return a;
}

/// What the broker refused, as the API words it.
private No worded(Refused e)
{
    import std.algorithm : canFind, findSplitAfter, startsWith;

    if (e.code == -1) // (ours, about the properties)
        return no(400, "bad_request", e.msg.parseJSON);
    if (e.code == 0)
        return no(503, "unavailable", e.msg);
    auto words = e.msg.findSplitAfter(" - ");
    auto text = words[1].length ? words[1] : e.msg;
    if (e.code == 403 && !e.msg.canFind("internal exchange"))
        return no(401, "not_authorised", "Access refused.");
    if (e.code == 404)
        return no(404, "not_found", text);
    return no(400, "bad_request", e.code == 403 ? "403 " ~ e.msg : text);
}

private Answer answer(ref Question q)
{
    try
        return route(q);
    catch (Refused e)
        throw worded(e);
}

// ---------------------------------------------------------------------------- the connection

private void serve(TCPConnection conn) nothrow
{
    try
    {
        scope (exit)
            conn.close();
        conn.tcpNoDelay = true;
        string head, rest;
        if (!take(conn, head, rest))
            return;
        Question q;
        string auth, expect;
        size_t size;
        if (!parse(head, q, auth, expect, size))
            return send(conn, 400, `{"error":"bad_request","reason":"no request"}`);
        if (auto e = login(auth, q))
        {
            if (auth.length)
                return send(conn, 401, e);
            return send(conn, 401, "", "WWW-Authenticate: Basic realm=\"dreads\"\r\n");
        }
        if (size > BODY_MOST)
            return send(conn, 413, `{"error":"bad_request","reason":"too much"}`);
        if (expect.length && rest.length < size)
            conn.write(cast(const(ubyte)[]) "HTTP/1.1 100 Continue\r\n\r\n");
        ubyte[] got = cast(ubyte[]) rest.dup;
        ubyte[16_384] t = void;
        while (got.length < size)
        {
            if (!conn.waitForData(10.seconds))
                return;
            immutable n = conn.read(t[], IOMode.once);
            if (n == 0)
                return;
            got ~= t[0 .. n];
        }
        q.body_ = cast(string) got[0 .. size];
        int code;
        string text, more;
        try
        {
            auto a = answer(q);
            code = a.code;
            if (!a.empty)
                text = listed(a.json, q).toString(JSONOptions.doNotEscapeSlashes);
            if (a.location.length)
                more = "Location: " ~ a.location ~ "\r\n";
        }
        catch (No e)
        {
            code = e.code;
            text = e.json.type == JSONType.null_ ? "" : e.json.toString(JSONOptions.doNotEscapeSlashes);
        }
        catch (UTFException)
        {
            code = 400;
            text = `{"error":"bad_request","reason":"no UTF-8"}`;
        }
        catch (Exception e)
        {
            code = 500;
            text = JSONValue(["error": "internal_error", "reason": jsonString(e.msg)]).toString;
        }
        send(conn, code, text, more, q.method == "HEAD");
    }
    catch (Exception)
    {
    }
}

/// Read as far as the end of the head; `rest`: what of the body came with it.
private bool take(TCPConnection conn, out string head, out string rest)
{
    import std.string : indexOf;

    string s;
    ubyte[4096] t = void;
    for (;;)
    {
        if (!conn.waitForData(10.seconds))
            return false;
        immutable n = conn.read(t[], IOMode.once);
        if (n == 0)
            return false;
        immutable from = s.length > 3 ? s.length - 3 : 0;
        s ~= cast(const(char)[]) t[0 .. n];
        foreach (i; from .. s.length < 3 ? 0 : s.length - 3)
            if (s[i .. i + 4] == "\r\n\r\n")
            {
                head = s[0 .. i];
                rest = s[i + 4 .. $];
                return true;
            }
        if (s.length > HEAD_MOST)
            return false;
    }
}

private bool parse(string head, ref Question q, out string auth, out string expect, out size_t size)
{
    import std.algorithm : findSplit, splitter, startsWith;
    import std.ascii : isDigit;
    import std.string : strip;
    import std.uni : icmp;

    if (head.length == 0)
        return false;
    auto lines = head.splitter("\r\n");
    auto first = lines.front.findSplit(" ");
    q.method = first[0];
    auto target = first[2].findSplit(" ")[0].findSplit("?");
    lines.popFront;
    foreach (line; lines)
    {
        auto h = line.findSplit(":");
        bool is_(string name) { return h[0].length == name.length && sameLetters(h[0], name); }
        auto v = h[2].strip!(string);
        if (is_("Authorization"))
            auth = v;
        else if (is_("Expect"))
            expect = v;
        else if (is_("Content-Length"))
        {
            foreach (c; v)
            {
                if (!c.isDigit || size > size_t.max / 16)
                    return false;
                size = size * 10 + (c - '0');
            }
        }
        else if (is_("Transfer-Encoding"))
            return false;
    }
    if (!target[0].startsWith("/"))
        return false;
    bool any;
    foreach (part; target[0][1 .. $].splitter('/'))
    {
        if (any)
            q.path ~= decoded(part, false);
        else if (part != "api")
            return true; // (no path: there is nothing)
        any = true;
    }
    foreach (pair; target[2].splitter('&'))
    {
        auto kv = pair.findSplit("=");
        q.query[decoded(kv[0], true)] = decoded(kv[2], true);
    }
    return true;
}

private bool sameLetters(scope const(char)[] a, scope const(char)[] b) pure nothrow @safe @nogc
{
    import std.ascii : toLower;

    foreach (i, c; a)
        if (c.toLower != b[i].toLower)
            return false;
    return true;
}

private string decoded(scope const(char)[] s, bool plus) pure nothrow @safe
{
    static int hex(char c)
    {
        return c >= '0' && c <= '9' ? c - '0' : (c | 32) >= 'a' && (c | 32) <= 'f' ? (c | 32) - 'a' + 10 : -1;
    }

    string r;
    for (size_t i; i < s.length; i++)
        if (s[i] == '%' && i + 2 < s.length && hex(s[i + 1]) >= 0 && hex(s[i + 2]) >= 0)
        {
            r ~= cast(char)(hex(s[i + 1]) << 4 | hex(s[i + 2]));
            i += 2;
        }
        else
            r ~= plus && s[i] == '+' ? ' ' : s[i];
    return r;
}

private string encoded(scope const(char)[] s, bool plus, string safe = "_.-") pure nothrow @safe
{
    import std.ascii : isAlphaNum;

    string r;
    outer: foreach (c; s)
    {
        if (c < 0x80 && c.isAlphaNum)
        {
            r ~= c;
            continue;
        }
        foreach (x; safe)
            if (x == c)
            {
                r ~= c;
                continue outer;
            }
        r ~= plus && c == ' ' ? "+" : ['%', "0123456789ABCDEF"[c >> 4], "0123456789ABCDEF"[c & 15]].idup;
    }
    return r;
}

/// Null: in. Else what to say. It shows and changes everything there is: only for who may do as much by RESP.
private string login(string header, ref Question q)
{
    import dreads.acl : aclCanRunCmdSub, aclCmdIndex, aclLogin, aclLoginNeeded, AclUser;
    import dreads.tls : b64dec;
    import std.string : indexOf;

    enum NOT = `{"error":"not_authorized","reason":"Not_Authorized"}`;
    ubyte[1024] room = void;
    if (header.length > 6 && sameLetters(header[0 .. 6], "Basic ") && header.length < room.length)
    {
        auto d = cast(const(char)[]) b64dec(header[6 .. $], room[]);
        immutable at = d.indexOf(':');
        if (d is null || at < 0)
            return NOT;
        q.user = d[0 .. at].idup;
        q.pass = d[at + 1 .. $].idup;
    }
    else if (aclLoginNeeded())
        return NOT;
    AclUser* u;
    if (!aclLogin(q.user, q.pass, u) || u !is null && !(u.root.allKeys && aclCanRunCmdSub(u, aclCmdIndex("config"), "set")))
        return NOT;
    return null;
}

private void send(TCPConnection conn, int code, string text, string more = null, bool headOnly = false)
{
    import std.format : format;

    string words;
    switch (code)
    {
    case 200: words = "OK"; break;
    case 201: words = "Created"; break;
    case 204: words = "No Content"; break;
    case 400: words = "Bad Request"; break;
    case 401: words = "Unauthorized"; break;
    case 404: words = "Not Found"; break;
    case 405: words = "Method Not Allowed"; break;
    case 413: words = "Content Too Large"; break;
    case 503: words = "Service Unavailable"; break;
    default: words = "Internal Server Error";
    }
    conn.write(cast(const(ubyte)[]) format("HTTP/1.1 %d %s\r\n%s%sConnection: close\r\n\r\n%s", code, words, more,
            code == 204 ? "" : format("%sContent-Length: %d\r\n", text.length ? "Content-Type: application/json\r\n" : "", text.length), headOnly ? "" : text));
}

// ---------------------------------------------------------------------------- which part of a list

private JSONValue listed(JSONValue v, ref Question q)
{
    import std.algorithm : canFind, filter, map, reverse, SwapStrategy, sort;
    import std.array : array;
    import std.conv : ConvException, to;
    import std.format : format;

    if (v.type == JSONType.array)
    {
        auto all = v.arrayNoRef;
        immutable total = all.length;
        auto page = "page" in q.query;
        if (page !is null)
            if (auto name = "name" in q.query)
                all = all.filter!(x => matches(x, *name, q.asks("use_regex"))).array;
        if (auto by = "sort" in q.query)
        {
            all = all.dup;
            all.sort!((a, b) => less(at(a, *by), at(b, *by)), SwapStrategy.stable);
            if (q.asks("sort_reverse"))
                all.reverse;
        }
        if (page is null)
            return JSONValue(all.map!(x => columns(x, q)).array);
        long no = -1, size = 100;
        auto asked = q.query.get("page_size", "");
        try
        {
            no = (*page).to!long;
            if (asked.length)
                size = asked.to!long;
        }
        catch (ConvException)
            no = -1;
        if (no < 1 || size < 1 || size > 500)
            throw .no(400, "invalid_pagination_parameters", format("Invalid pagination parameters: page number %s, page size %s", *page, asked.length ? asked : "undefined"));
        immutable pages = all.length ? (all.length + size - 1) / size : 1;
        if (no > pages)
            throw .no(400, "page_out_of_range", format("Page out of range, page: %d page size: %d, len: %d", no, size, total));
        immutable from = cast(size_t)((no - 1) * size), to_ = from + size < all.length ? cast(size_t)(from + size) : all.length;
        auto items = all[from .. to_].map!(x => columns(x, q)).array;
        return JSONValue(["filtered_count": JSONValue(all.length), "item_count": JSONValue(items.length), "items": JSONValue(items),
                "page": JSONValue(no), "page_count": JSONValue(pages), "page_size": JSONValue(size), "total_count": JSONValue(total)]);
    }
    return columns(v, q);
}

/// The field `a.b` of it, or null.
private JSONValue at(JSONValue v, string path)
{
    import std.algorithm : splitter;

    foreach (name; path.splitter('.'))
    {
        if (v.type != JSONType.object)
            return JSONValue(null);
        auto x = name in v.objectNoRef;
        if (x is null)
            return JSONValue(null);
        v = *x;
    }
    return v;
}

private bool less(JSONValue a, JSONValue b)
{
    static bool isNumber(JSONValue x) { return x.type == JSONType.integer || x.type == JSONType.uinteger || x.type == JSONType.float_; }
    static double number(JSONValue x) { return x.type == JSONType.integer ? x.integer : x.type == JSONType.uinteger ? x.uinteger : x.floating; }

    if (isNumber(a) && isNumber(b))
        return number(a) < number(b);
    if (a.type == JSONType.string && b.type == JSONType.string)
        return a.str < b.str;
    return a.type != b.type ? a.type < b.type : a.toString < b.toString;
}

private bool matches(JSONValue x, string name, bool regex)
{
    import std.string : indexOf;
    import std.typecons : No;

    auto v = at(x, "name");
    if (v.type != JSONType.string)
        return false;
    if (!regex)
        return v.str.indexOf(name, No.caseSensitive) >= 0;
    import dreads.jregex : compileRegex, regexSearch;
    import dreads.mem : Arena;

    Arena ar;
    auto re = compileRegex(name, ar);
    return regexSearch(re, v.str);
}

private JSONValue columns(JSONValue v, ref Question q)
{
    import std.algorithm : splitter;

    auto want = q.query.get("columns", "");
    if (want.length == 0 || v.type != JSONType.object)
        return v;
    JSONValue r = (JSONValue[string]).init;
    foreach (path; want.splitter(','))
    {
        auto x = at(v, path);
        if (x.type != JSONType.null_)
            put(r, path, x);
    }
    return r;
}

private void put(ref JSONValue to, string path, JSONValue v)
{
    import std.algorithm : findSplit;

    auto p = path.findSplit(".");
    if (p[1].length == 0)
    {
        to.object[path] = v;
        return;
    }
    if (p[0] !in to.object || to.object[p[0]].type != JSONType.object)
        to.object[p[0]] = JSONValue((JSONValue[string]).init);
    put(to.object[p[0]], p[2], v);
}

// ---------------------------------------------------------------------------- what there is

private Answer route(ref Question q)
{
    if (q.path.length == 0)
        throw absent;
    auto p = q.path[1 .. $];
    immutable get = q.method == "GET" || q.method == "HEAD";
    // (what can only be read)
    Answer only(lazy JSONValue v)
    {
        if (!get)
            throw notAllowed;
        return told(v);
    }

    if (p.length && p[$ - 1].length == 0) // (a "/" at the end)
        p = p[0 .. $ - 1];
    switch (q.path[0])
    {
    case "overview":
        if (p.length == 0)
            return only(overview);
        break;
    case "whoami":
        return only(JSONValue(["name": JSONValue(q.user), "tags": JSONValue(["administrator"]), "is_internal_user": JSONValue(true)]));
    case "cluster-name":
        return only(JSONValue(["name": "dreads"]));
    case "nodes":
        if (p.length == 0)
            return only(JSONValue([node]));
        if (p.length == 1 && p[0] == NODE)
            return only(node);
        break;
    case "extensions", "parameters", "global-parameters", "policies", "operator-policies", "vhost-limits", "user-limits", "topic-permissions", "feature-flags":
        if (p.length <= 1)
            return only(JSONValue((JSONValue[]).init)); // (there are none)
        break;
    case "vhosts":
        return vhosts(q, p, get);
    case "users":
        if (p.length == 0)
            return only(JSONValue(users));
        foreach (u; users)
            if (u["name"].str == p[0])
            {
                if (p.length == 1)
                    return !get ? throw acl : told(u);
                if (p.length == 2 && p[1] == "permissions")
                    return only(JSONValue(permissions(p[0])));
                if (p.length == 2 && p[1] == "topic-permissions")
                    return only(JSONValue((JSONValue[]).init));
            }
        if (!get && q.method != "DELETE")
            throw acl;
        break;
    case "permissions":
        if (p.length == 0)
            return only(JSONValue(permissions(null)));
        if (p.length == 2 && p[0] == "/")
        {
            if (!get)
                throw acl;
            foreach (x; permissions(p[1]))
                return told(x);
        }
        break;
    case "aliveness-test":
        if (p.length == 1 && p[0] == "/")
            return get ? alive(q) : throw notAllowed;
        break;
    case "healthchecks":
        return only(ok);
    case "health":
        if (p.length >= 2 && p[0] == "checks" && get)
            return health(p[1 .. $]);
        break;
    case "connections":
        return connections(q, p, get);
    case "channels":
        if (p.length == 0)
            return only(JSONValue(channels(null)));
        foreach (c; get ? channels(null) : null)
            if (p.length == 1 && c["name"].str == p[0])
                return told(c);
        break;
    case "consumers":
        if (p.length == 0 || p.length == 1 && p[0] == "/")
            return only(JSONValue(consumers));
        break;
    case "exchanges":
        return exchanges(q, p, get);
    case "queues":
        return queues(q, p, get);
    case "bindings":
        return bindings(q, p, get);
    case "definitions":
        if (p.length == 0 || p.length == 1 && p[0] == "/")
        {
            if (q.method == "POST")
                return define(q);
            return only(definitions(p.length == 0));
        }
        break;
    default:
    }
    throw absent;
}

/// A message in, and out again. (The queue stays, as RabbitMQ's does.)
private Answer alive(ref Question q)
{
    asClient(q, (b) {
        enum NAME = "aliveness-test";
        Taken t;
        b.declareQueue(NAME, false, false, JSONValue((JSONValue[string]).init));
        if (!b.publish("", NAME, JSONValue(null), "test_message") || !b.get(NAME, t))
            throw no(503, "failed", "the message did not come back");
        b.settle(t.tag, true, false);
        b.sync();
    });
    return told(ok);
}

private JSONValue ok() @safe { return JSONValue(["status": "ok"]); }
private No acl() @safe { return bad("users and permissions are those of the ACL: see ACL SETUSER"); }

private Answer vhosts(ref Question q, string[] p, bool get)
{
    auto one = JSONValue(["name": JSONValue("/"), "tracing": JSONValue(false), "description": JSONValue("Default virtual host"),
            "tags": JSONValue((string[]).init), "default_queue_type": JSONValue("classic")]);
    if (p.length == 0)
        return get ? told(JSONValue([one])) : throw notAllowed;
    if (p[0] != "/")
        throw get || q.method == "DELETE" ? absent : bad("there is one virtual host only: /");
    if (!get)
        throw q.method == "PUT" && p.length == 1 ? bad("there is one virtual host only: /") : notAllowed;
    if (p.length == 1)
        return told(one);
    if (p.length == 2)
        switch (p[1])
        {
        case "permissions": return told(JSONValue(permissions(null)));
        case "topic-permissions": return told(JSONValue((JSONValue[]).init));
        case "connections": return told(JSONValue(connected));
        case "channels": return told(JSONValue(channels(null)));
        default:
        }
    throw absent;
}

private JSONValue[] users()
{
    import dreads.acl : aclEachUser, AclUser;
    import dreads.mem : ByteBuffer;
    import std.algorithm : splitter;

    ByteBuffer list; // (no name has a NUL)
    cast(void) aclEachUser((AclUser* u) @nogc nothrow @trusted {
        list.append(u.name);
        list.appendByte('\0');
        return 0;
    });
    string[] names;
    foreach (n; (cast(const(char)[]) list.data).splitter('\0'))
        if (n.length)
            names ~= jsonString(n);
    JSONValue[] r;
    foreach (n; names)
        r ~= JSONValue(["name": JSONValue(n), "tags": JSONValue(n == "default" ? ["administrator"] : manages(n) ? ["administrator"] : (string[]).init)]);
    return r;
}

private bool manages(scope const(char)[] name)
{
    import dreads.acl : aclCanRunCmdSub, aclCmdIndex, aclUser;

    auto u = aclUser(name);
    return u !is null && u.enabled && u.root.allKeys && aclCanRunCmdSub(u, aclCmdIndex("config"), "set");
}

/// Of who may do everything, which is all that these three patterns can say of an ACL user.
private JSONValue[] permissions(string of)
{
    JSONValue[] r;
    foreach (u; users)
        if ((of is null || u["name"].str == of) && u["tags"].arrayNoRef.length)
            r ~= JSONValue(["user": JSONValue(u["name"].str), "vhost": JSONValue("/"), "configure": JSONValue(".*"),
                    "write": JSONValue(".*"), "read": JSONValue(".*")]);
    return r;
}

private JSONValue node()
{
    import dreads.info : infoStarted;
    import dreads.mem : usedMemory;
    import std.datetime : Clock;
    import std.parallelism : totalCPUs;

    immutable now = (Clock.currStdTime - 621_355_968_000_000_000) / 10_000;
    return JSONValue(["name": JSONValue(NODE), "type": JSONValue("disc"), "running": JSONValue(true),
            "mem_used": JSONValue(usedMemory()), "mem_alarm": JSONValue(false), "disk_free_alarm": JSONValue(false),
            "uptime": JSONValue(now > infoStarted ? now - infoStarted : 0), "processors": JSONValue(totalCPUs),
            "partitions": JSONValue((JSONValue[]).init), "being_drained": JSONValue(false)]);
}

private JSONValue[] listeners()
{
    JSONValue[] r;
    void one(ushort port, string protocol)
    {
        if (port)
            r ~= JSONValue(["node": JSONValue(NODE), "protocol": JSONValue(protocol), "ip_address": JSONValue("::"), "port": JSONValue(port)]);
    }

    one(gConfig.amqpPort, "amqp");
    one(gConfig.amqpTlsPort, "amqp/ssl");
    one(gConfig.mqttPort, "mqtt");
    one(gConfig.mqttWsPort, "http/web-mqtt");
    one(gConfig.mgmtPort, "http");
    return r;
}

private Answer health(string[] p)
{
    import std.algorithm : filter, map;
    import std.array : array;
    import std.conv : ConvException, to;

    auto all = listeners;
    Answer missing(string what, JSONValue which, JSONValue there)
    {
        Answer a = {503, JSONValue(["status": JSONValue("failed"), "reason": JSONValue("No active listener"), "missing": which, what: there])};
        return a;
    }

    switch (p[0])
    {
    case "alarms", "local-alarms", "virtual-hosts", "certificate-expiration", "node-is-mirror-sync-critical", "is-in-service", "ready-to-serve-clients":
        return told(ok);
    case "node-is-quorum-critical":
        return told(JSONValue(["status": "ok", "reason": "single node cluster"]));
    case "port-listener":
        long port;
        try
            port = p.length == 2 ? p[1].to!long : -1;
        catch (ConvException)
            throw bad("not_integer");
        foreach (l; all)
            if (l["port"].get!long == port)
                return told(JSONValue(["status": JSONValue("ok"), "port": JSONValue(port)]));
        return missing("ports", JSONValue(port), JSONValue(all.map!(l => l["port"]).array));
    case "protocol-listener":
        foreach (l; all)
            if (p.length == 2 && l["protocol"].str == p[1])
                return told(JSONValue(["status": "ok", "protocol": p[1]]));
        return missing("protocols", JSONValue(p.length == 2 ? p[1] : ""), JSONValue(all.map!(l => l["protocol"]).array));
    default:
        throw absent;
    }
}

// ---------------------------------------------------------------------------- connections

private bool[ushort] tOurs; // the ports of our own connections: nobody asked about those

/// What each thread knows of its connections, not older than the dashboard's interval.
private JSONValue threads()
{
    import dreads.mem : ByteBuffer;
    import dreads.skinview : tellThreads;

    ByteBuffer o;
    o.append("{");
    tellThreads(o);
    o.append("}");
    return (cast(const(char)[]) o.data).parseJSON(64);
}

private JSONValue[] connected(string user = null)
{
    import dreads.amqp : amqpEachConnection;
    import std.algorithm : findSplitAfter, sort;
    import std.conv : to;

    JSONValue[string] more;
    foreach (t; threads["threads"].array)
        foreach (c; t["amqp"]["conns"].array)
            more[c["name"].str] = c;
    JSONValue[] r;
    void one(string name, string who, long since, JSONValue* m)
    {
        foreach (port, _; tOurs)
            if (name.length > 10 && name[0 .. 4] == "127." && name.findSplitAfter(":")[1] == port.to!string)
                return;
        if (user !is null && who != user)
            return;
        auto x = JSONValue(["name": JSONValue(name), "user": JSONValue(who), "vhost": JSONValue("/"), "node": JSONValue(NODE),
                "state": JSONValue("running"), "type": JSONValue("network"),
                "protocol": JSONValue(m !is null && (*m)["proto"].str == "1.0" ? "AMQP 1.0" : "AMQP 0-9-1"),
                "channels": m is null ? JSONValue(0) : (*m)["channels"]]);
        auto host = name.length;
        while (host > 0 && name[host - 1] != ':')
            host--;
        if (host > 1)
        {
            x["peer_host"] = name[0 .. host - 1];
            x["peer_port"] = name[host .. $];
        }
        if (since)
            x["connected_at"] = since;
        r ~= x;
    }

    amqpEachConnection((string name, string who, long since) {
        name = jsonString(name);
        one(name, jsonString(who), since, name in more);
        more.remove(name);
    });
    foreach (name, ref m; more) // (AMQP 1.0)
        if (m["proto"].str == "1.0")
            one(name, m["user"].str, 0, &m);
    r.sort!((a, b) => a["name"].str < b["name"].str);
    return r;
}

private Answer connections(ref Question q, string[] p, bool get)
{
    import dreads.amqp : amqpKillConnection;

    if (p.length == 0)
        return get ? told(JSONValue(connected)) : throw notAllowed;
    void end(JSONValue[] all)
    {
        foreach (c; all)
            if (amqpKillConnection(c["name"].str) == 0)
                throw bad("connections of AMQP 1.0 cannot be closed from here");
    }

    if (p[0] == "username" && p.length == 2)
    {
        auto all = connected(p[1]);
        if (get)
            return told(JSONValue(all));
        if (q.method != "DELETE")
            throw notAllowed;
        end(all);
        return done;
    }
    foreach (c; connected)
        if (c["name"].str == p[0])
        {
            if (p.length == 2 && p[1] == "channels" && get)
                return told(JSONValue(channels(p[0])));
            if (p.length > 1)
                break;
            if (get)
                return told(c);
            if (q.method != "DELETE")
                throw notAllowed;
            end([c]);
            return done;
        }
    throw absent;
}

private JSONValue[] channels(string of)
{
    import std.algorithm : sort;
    import std.format : format;

    bool[string] there;
    foreach (c; connected)
        there[c["name"].str] = true;
    JSONValue[] r;
    foreach (t; threads["threads"].array)
        foreach (c; t["amqp"]["conns"].array)
        {
            auto name = c["name"].str;
            if (name !in there || of !is null && of != name || "chans" !in c)
                continue;
            foreach (ch; c["chans"].array)
                r ~= JSONValue(["name": JSONValue(format("%s (%d)", name, ch["number"].get!long)), "number": ch["number"],
                        "connection_details": JSONValue(["name": name]), "user": c["user"], "vhost": JSONValue("/"), "node": JSONValue(NODE),
                        "state": JSONValue("running"), "confirm": ch["confirm"], "transactional": ch["transactional"],
                        "prefetch_count": ch["prefetch"], "consumer_count": ch["consumers"], "messages_unacknowledged": ch["unacked"]]);
        }
    r.sort!((a, b) => a["name"].str < b["name"].str);
    return r;
}

/// One for each: of which queue, and its place in the line.
private JSONValue[] consumers()
{
    import dreads.amqp : amqpEachConsumer;

    JSONValue[] r;
    amqpEachConsumer((string queue, int priority, bool active) {
        r ~= JSONValue(["queue": JSONValue(["name": jsonString(queue), "vhost": "/"]), "arguments": JSONValue(["x-priority": priority]),
                "active": JSONValue(active), "activity_status": JSONValue(active ? "up" : "waiting")]);
    });
    return r;
}

// ---------------------------------------------------------------------------- the topology

/// In as who asks; out again when `dg` is through.
private void asClient(ref Question q, scope void delegate(Broker) dg)
{
    if (gConfig.amqpPort == 0)
        throw no(503, "unavailable", "there is no plain AMQP port");
    ushort port;
    scope (exit)
        tOurs.remove(port);
    auto b = new Broker(gConfig.amqpPort, q.user, q.pass, (p) { port = p; tOurs[p] = true; });
    // Not in a scope (exit): `leaves` waits, and what is thrown must be held here meanwhile. Of the
    // exceptions on their way in a thread the runtime shows the collector only the first: with
    // another fiber's under way, ours was collected, and the server died when it went on.
    Exception thrown;
    try
        dg(b);
    catch (Exception e)
        thrown = e;
    b.close();
    leaves(port);
    if (thrown !is null)
        throw thrown;
}

/// Returns when the server, too, has seen our connection end: who asks next is not told of it.
private void leaves(ushort port) @trusted
{
    import core.time : MonoTime, seconds, usecs;
    import dreads.amqp : amqpEachConnection;
    import std.algorithm : endsWith;
    import std.conv : to;
    import vibe.core.core : sleep;

    immutable end = ":" ~ port.to!string, until = MonoTime.currTime + 1.seconds;
    for (;;)
    {
        bool there;
        amqpEachConnection((string name, string who, long since) { there |= name.endsWith(end); });
        if (!there || MonoTime.currTime > until)
            return;
        sleep(100.usecs);
    }
}

private JSONValue[string] queueArgs(scope const(ubyte)[] form)
{
    import dreads.amqp : eachArg;
    import std.conv : ConvException, to;

    JSONValue[string] r;
    eachArg(form, (string name, char type, scope const(char)[] value) {
        try
            r[name] = type == 'S' ? JSONValue(jsonString(value)) : type == 't' ? JSONValue(value == "true") : JSONValue(value.to!long);
        catch (ConvException)
            r[name] = JSONValue(jsonString(value));
    });
    return r;
}

/// All queues, or the one of that name. `counted`: with what is in them.
private JSONValue[] queueList(string only, bool counted = true)
{
    import dreads.amqp : amqpEachQueue, consumersOf, queueKeyPrio;
    import dreads.mem : ByteBuffer;
    import dreads.skinview : Reads;
    import std.algorithm : sort;

    static struct Row
    {
        string name;
        JSONValue json;
        uint levels;
    }

    Row[] rows;
    amqpEachQueue((string name, ubyte flags, scope const(ubyte)[] form) {
        if (only !is null && only != name)
            return;
        auto args = queueArgs(form);
        auto type = "x-queue-type" in args;
        auto levels = "x-max-priority" in args;
        rows ~= Row(name.idup, JSONValue(["name": JSONValue(jsonString(name)), "vhost": JSONValue("/"), "durable": JSONValue((flags & 2) != 0),
                "auto_delete": JSONValue((flags & 8) != 0), "exclusive": JSONValue((flags & 4) != 0),
                "type": type is null ? JSONValue("classic") : *type, "node": JSONValue(NODE), "state": JSONValue("running"),
                "arguments": JSONValue(args)]), levels is null || levels.type != JSONType.integer ? 0 : cast(uint) levels.integer);
    });
    rows.sort!((a, b) => a.name < b.name);
    if (counted && rows.length)
    {
        long[string] held;
        foreach (t; threads["threads"].array)
            foreach (string name, n; t["amqp"]["unacked"].object)
                held[name] += n.integer;
        ByteBuffer k;
        auto reads = Reads(gConfig.amqpDb);
        foreach (ref r; rows)
            foreach (l; 0 .. r.levels + 1)
            {
                queueKeyPrio(r.name, l, k);
                reads.ask("LLEN", cast(const(char)[]) k.data);
            }
        foreach (ref r; rows)
        {
            long n;
            foreach (_; 0 .. r.levels + 1)
                n += reads.next().number;
            immutable out_ = held.get(r.json["name"].str, 0);
            r.json["messages_ready"] = n;
            r.json["messages_unacknowledged"] = out_;
            r.json["messages"] = n + out_;
            r.json["consumers"] = consumersOf(r.name);
        }
    }
    JSONValue[] all;
    foreach (ref r; rows)
        all ~= r.json;
    return all;
}

private JSONValue[] exchangeList(string only = null)
{
    import dreads.amqp : amqpEachExchange;
    import std.algorithm : sort;

    JSONValue[] r;
    bool default_;
    amqpEachExchange((string name, string type, ubyte flags, string other) {
        default_ |= name.length == 0;
        if (only !is null && only != name)
            return;
        auto args = JSONValue((JSONValue[string]).init);
        if (other.length)
            args["alternate-exchange"] = jsonString(other);
        r ~= JSONValue(["name": JSONValue(jsonString(name)), "vhost": JSONValue("/"), "type": JSONValue(type), "durable": JSONValue((flags & 2) != 0),
                "auto_delete": JSONValue((flags & 4) != 0), "internal": JSONValue((flags & 8) != 0), "arguments": args]);
    });
    if (!default_ && (only is null || only.length == 0))
        r ~= JSONValue(["name": JSONValue(""), "vhost": JSONValue("/"), "type": JSONValue("direct"), "durable": JSONValue(true),
                "auto_delete": JSONValue(false), "internal": JSONValue(false), "arguments": JSONValue((JSONValue[string]).init)]);
    r.sort!((a, b) => a["name"].str < b["name"].str);
    return r;
}

/// One of them, and what is not shown.
private struct Bound
{
    string from, to, key;
    bool toExchange;
    immutable(ubyte)[] args;

    /// Its name among those between the same two.
    string props() const
    {
        import dreads.xxh3 : xxh3;
        import std.format : format;

        auto k = encoded(key, true);
        return args.length ? k ~ "~" ~ format("%016x", xxh3(args)) : k.length ? k : "~";
    }

    JSONValue json() const
    {
        return JSONValue(["source": JSONValue(jsonString(from)), "vhost": JSONValue("/"), "destination": JSONValue(jsonString(to)),
                "destination_type": JSONValue(toExchange ? "exchange" : "queue"), "routing_key": JSONValue(jsonString(key)),
                "arguments": tableJson(args), "properties_key": JSONValue(props)]);
    }
}

private Bound[] bound(scope bool delegate(ref const Bound) dg)
{
    import dreads.amqp : amqpEachBinding, amqpEachQueue;
    import std.algorithm : sort;
    import std.typecons : tuple;

    Bound[] r;
    void one(Bound b)
    {
        if (dg is null || dg(b))
            r ~= b;
    }

    amqpEachQueue((string name, ubyte, scope const(ubyte)[]) { one(Bound("", name, name)); });
    amqpEachBinding((string from, string to, bool toExchange, string key, scope const(ubyte)[] args) {
        one(Bound(from, to, key, toExchange, args.idup));
    });
    r.sort!((a, b) => tuple(a.from, a.to, a.toExchange, a.key, a.args) < tuple(b.from, b.to, b.toExchange, b.key, b.args));
    return r;
}

private JSONValue told(Bound[] all)
{
    JSONValue[] r;
    foreach (ref b; all)
        r ~= b.json;
    return JSONValue(r);
}

private JSONValue argsOf(JSONValue v)
{
    auto a = "arguments" in v.objectNoRef;
    if (a is null || a.type == JSONType.array && a.arrayNoRef.length == 0)
        return JSONValue((JSONValue[string]).init);
    if (a.type != JSONType.object)
        throw bad(JSONValue("not_a_table"), *a);
    return *a;
}

private bool flag(JSONValue v, string name)
{
    auto x = name in v.objectNoRef;
    if (x is null || x.type == JSONType.false_)
        return false;
    if (x.type == JSONType.true_)
        return true;
    if (x.type == JSONType.string && (x.str == "true" || x.str == "false"))
        return x.str == "true";
    throw bad(JSONValue("not_boolean"), *x);
}

private string word(JSONValue v, string name, string otherwise)
{
    auto x = name in v.objectNoRef;
    if (x is null)
        return otherwise;
    if (x.type != JSONType.string)
        throw bad(JSONValue("not_string"), *x);
    return x.str;
}

/// The virtual host of a path; `make`: something is to be made there.
private void host(string name, bool make)
{
    if (name != "/")
        throw make ? no(404, "not_found", "vhost_not_found") : absent;
}

/// Its name as the path has it.
private string exchangeName(string s) @safe { return s == "amq.default" ? "" : s; }

/// Those that must be there.
private void needs(JSONValue v, string[] names...)
{
    string missing;
    int n;
    foreach (name; names)
        if (name !in v.objectNoRef)
        {
            missing ~= (n++ ? "," : "") ~ "{key_missing," ~ name ~ "}";
        }
    if (n)
        throw bad("[" ~ missing ~ "]");
}

private Answer queues(ref Question q, string[] p, bool get)
{
    if (p.length == 0 || p.length == 1 && (p[0] == "/" || p[0] == "detailed"))
        return get ? told(JSONValue(queueList(null))) : throw notAllowed;
    host(p[0], q.method == "PUT");
    if (p.length == 1)
        throw absent;
    auto name = p[1];
    if (p.length == 2)
    {
        auto there = queueList(name, get);
        switch (q.method)
        {
        case "GET", "HEAD":
            return there.length ? told(there[0]) : throw absent;
        case "PUT":
            auto v = q.json;
            immutable durable = flag(v, "durable"), autoDelete = flag(v, "auto_delete");
            auto args = argsOf(v);
            asClient(q, (b) { b.declareQueue(name, durable, autoDelete, args); });
            return done(there.length ? 204 : 201);
        case "DELETE":
            if (there.length == 0)
                throw absent;
            asClient(q, (b) { b.deleteQueue(name, q.asks("if-unused"), q.asks("if-empty")); });
            return done;
        default:
            throw notAllowed;
        }
    }
    if (p.length == 3)
        switch (p[2])
        {
        case "bindings":
            return get ? told(told(bound((ref b) => !b.toExchange && b.to == name))) : throw notAllowed;
        case "contents":
            if (q.method != "DELETE")
                throw notAllowed;
            if (queueList(name, false).length == 0)
                throw absent;
            asClient(q, (b) { b.purge(name); });
            return done;
        case "actions":
            auto what = word(q.json, "action", "");
            if (what != "sync" && what != "cancel_sync")
                throw bad(JSONValue("unknown"), JSONValue(what));
            return done;
        case "get":
            if (q.method != "POST")
                throw notAllowed;
            return take(q, name);
        default:
        }
    throw absent;
}

private Answer take(ref Question q, string name)
{
    import std.algorithm : startsWith;
    import std.base64 : Base64;
    import std.encoding : isValid;

    auto v = q.json;
    needs(v, "ackmode", "count", "encoding");
    static long whole(JSONValue x) { return x.type == JSONType.integer ? x.integer : throw bad(JSONValue("not_integer"), x); }
    immutable count = whole(v["count"]);
    immutable most = "truncate" in v ? whole(v["truncate"]) : long.max;
    auto mode = word(v, "ackmode", ""), encoding = word(v, "encoding", "");
    if (mode != "ack_requeue_true" && mode != "reject_requeue_true" && mode != "ack_requeue_false" && mode != "reject_requeue_false")
        throw bad(JSONValue("unknown"), JSONValue(mode));
    if (encoding != "auto" && encoding != "base64")
        throw bad("Unsupported encoding. Please use auto or base64.");
    if (queueList(name, false).length == 0)
        throw no(404, "not_found", "queue_not_found");
    JSONValue[] r;
    asClient(q, (b) {
        Taken t;
        ulong last;
        size_t bytes;
        while ((count < 0 || r.length < count) && bytes < TAKEN_MOST && b.get(name, t))
        {
            last = t.tag;
            bytes += t.body_.length;
            immutable asText = encoding == "auto" && t.body_.isValid;
            auto s = t.body_;
            if (s.length > most)
                s = s[0 .. most < 0 ? 0 : cast(size_t) most];
            immutable text = asText && s.isValid;
            r ~= JSONValue(["exchange": JSONValue(jsonString(t.exchange)), "routing_key": JSONValue(jsonString(t.key)),
                    "redelivered": JSONValue(t.again), "message_count": JSONValue(t.left), "payload_bytes": JSONValue(t.body_.length),
                    "payload": JSONValue(text ? s : cast(string) Base64.encode(cast(const(ubyte)[]) s)),
                    "payload_encoding": JSONValue(text ? "string" : "base64"),
                    "properties": t.properties.objectNoRef.length ? t.properties : JSONValue((JSONValue[]).init)]);
            t = Taken.init;
        }
        if (r.length)
            b.settle(last, mode == "ack_requeue_false", mode == "ack_requeue_true" || mode == "reject_requeue_true");
        b.sync();
    });
    return told(JSONValue(r));
}

private Answer exchanges(ref Question q, string[] p, bool get)
{
    if (p.length == 0 || p.length == 1 && p[0] == "/")
        return get ? told(JSONValue(exchangeList)) : throw notAllowed;
    host(p[0], q.method == "PUT");
    if (p.length == 1)
        throw absent;
    auto name = exchangeName(p[1]);
    if (p.length == 2)
    {
        auto there = exchangeList(name);
        switch (q.method)
        {
        case "GET", "HEAD":
            return there.length ? told(there[0]) : throw absent;
        case "PUT":
            auto v = q.json;
            auto type = word(v, "type", "direct");
            immutable durable = flag(v, "durable"), autoDelete = flag(v, "auto_delete"), internal = flag(v, "internal");
            auto args = argsOf(v);
            asClient(q, (b) { b.declareExchange(name, type, durable, autoDelete, internal, args); });
            return done(there.length ? 204 : 201);
        case "DELETE":
            if (there.length == 0)
                throw absent;
            asClient(q, (b) { b.deleteExchange(name, q.asks("if-unused")); });
            return done;
        default:
            throw notAllowed;
        }
    }
    if (p.length == 4 && p[2] == "bindings" && (p[3] == "source" || p[3] == "destination"))
        return !get ? throw notAllowed : told(told(p[3] == "source" ? bound((ref b) => b.from == name) : bound((ref b) => b.toExchange && b.to == name)));
    if (p.length == 3 && p[2] == "publish")
    {
        import std.base64 : Base64, Base64Exception;

        if (q.method != "POST")
            throw notAllowed;
        auto v = q.json;
        needs(v, "properties", "routing_key", "payload", "payload_encoding");
        if (v["payload"].type != JSONType.string)
            throw bad("payload_not_string");
        auto text = v["payload"].str, encoding = word(v, "payload_encoding", ""), key = word(v, "routing_key", "");
        if (encoding == "base64")
            try
                text = cast(string) Base64.decode(text);
            catch (Base64Exception)
                throw bad(JSONValue("not_base64"), v["payload"]);
        else if (encoding != "string")
            throw bad(JSONValue("unsupported_encoding"), JSONValue(encoding));
        auto about = v["properties"];
        if (about.type != JSONType.object && !(about.type == JSONType.array && about.arrayNoRef.length == 0))
            throw bad(JSONValue("not_a_table"), about);
        if (exchangeList(name).length == 0)
            throw no(404, "not_found", "exchange_not_found");
        bool routed;
        asClient(q, (b) { routed = b.publish(name, key, about, text); });
        return told(JSONValue(["routed": routed]));
    }
    throw absent;
}

private Answer bindings(ref Question q, string[] p, bool get)
{
    if (p.length == 0 || p.length == 1 && p[0] == "/")
        return get ? told(told(bound(null))) : throw notAllowed;
    host(p[0], false);
    if (p.length < 5 || p.length > 6 || p[1] != "e" || p[3] != "q" && p[3] != "e")
        throw absent;
    auto from = exchangeName(p[2]), to = p[4];
    immutable toExchange = p[3] == "e";
    bool between(ref const Bound b) { return b.from == from && b.to == to && b.toExchange == toExchange; }

    if (p.length == 5)
    {
        if (get)
            return told(told(bound(&between)));
        if (q.method != "POST")
            throw notAllowed;
        auto v = q.json;
        auto key = word(v, "routing_key", "");
        auto args = argsOf(v);
        asClient(q, (b) { b.bind(toExchange, from, to, key, args); });
        // which one it is, by what is there now
        string name;
        foreach (ref b; bound(&between))
            if (b.key == key && tableJson(b.args) == args)
                name = b.props;
        return done(201, encoded(to, false) ~ "/" ~ encoded(name, false, "_.-~"));
    }
    // (its name, or the same with "%" and the like not written once more)
    foreach (ref b; bound(&between))
        if (b.props == p[5] || b.args.length == 0 && p[5] == b.key)
        {
            if (get)
                return told(b.json);
            if (q.method != "DELETE")
                throw notAllowed;
            asClient(q, (c) { c.unbind(toExchange, from, to, b.key, b.args); });
            return done;
        }
    throw absent;
}

private JSONValue overview()
{
    import dreads.amqp : amqpMessageStats;

    long ready, held, takes;
    auto qs = queueList(null);
    foreach (q; qs)
    {
        ready += q["messages_ready"].integer;
        held += q["messages_unacknowledged"].integer;
        takes += q["consumers"].get!long;
    }
    ulong sent, back;
    double sentRate, backRate;
    amqpMessageStats(sent, sentRate, back, backRate);
    static JSONValue rate(double r) { return JSONValue(["rate": r >= 0 && r < double.infinity ? r : 0.0]); }
    return JSONValue(["management_version": JSONValue("3.13.0"), "rabbitmq_version": JSONValue("3.13.0"), "erlang_version": JSONValue("26.0"),
            "product_name": JSONValue("dreads"), "product_version": JSONValue(dreadsVersion), "rates_mode": JSONValue("basic"),
            "cluster_name": JSONValue("dreads"), "node": JSONValue(NODE), "listeners": JSONValue(listeners),
            "exchange_types": JSONValue([JSONValue(["name": "direct"]), JSONValue(["name": "fanout"]), JSONValue(["name": "headers"]), JSONValue(["name": "topic"])]),
            "object_totals": JSONValue(["connections": connected.length, "channels": channels(null).length, "exchanges": exchangeList.length,
                "queues": qs.length, "consumers": cast(size_t) takes]),
            "queue_totals": JSONValue(["messages": ready + held, "messages_ready": ready, "messages_unacknowledged": held]),
            "message_stats": JSONValue(["publish": JSONValue(sent), "publish_details": rate(sentRate), "return_unroutable": JSONValue(back),
                "return_unroutable_details": rate(backRate)])]);
}

/// All that was declared and stays, as it can be declared again.
private JSONValue definitions(bool whole)
{
    import std.algorithm : startsWith;

    static JSONValue only(JSONValue v, string[] names...)
    {
        auto r = JSONValue((JSONValue[string]).init);
        foreach (n; names)
            r[n] = v[n];
        return r;
    }

    JSONValue[] qs, xs, bs;
    foreach (q; queueList(null, false))
        if (!q["exclusive"].boolean)
            qs ~= only(q, whole ? ["name", "vhost", "durable", "auto_delete", "arguments"] : ["name", "durable", "auto_delete", "arguments"]);
    foreach (x; exchangeList)
        if (x["name"].str.length && !x["name"].str.startsWith("amq."))
            xs ~= only(x, whole ? ["name", "vhost", "type", "durable", "auto_delete", "internal", "arguments"] : ["name", "type", "durable", "auto_delete", "internal", "arguments"]);
    foreach (ref b; bound((ref b) => b.from.length != 0))
        bs ~= only(b.json, whole ? ["source", "vhost", "destination", "destination_type", "routing_key", "arguments"] : ["source", "destination", "destination_type", "routing_key", "arguments"]);
    auto none = JSONValue((JSONValue[]).init);
    auto r = JSONValue(["rabbit_version": JSONValue("3.13.0"), "rabbitmq_version": JSONValue("3.13.0"), "product_name": JSONValue("dreads"),
            "product_version": JSONValue(dreadsVersion), "queues": JSONValue(qs), "exchanges": JSONValue(xs), "bindings": JSONValue(bs),
            "policies": none, "parameters": none]);
    if (whole)
    {
        r["vhosts"] = JSONValue([JSONValue(["name": "/"])]);
        r["users"] = none; // (theirs is another list: ACL LIST)
        r["permissions"] = none;
        r["topic_permissions"] = none;
        r["global_parameters"] = none;
    }
    return r;
}

/// Declare what such a list has. What is there already, and otherwise, stays as it is.
private Answer define(ref Question q)
{
    auto v = q.json;
    JSONValue[] all(string name)
    {
        auto x = name in v.objectNoRef;
        return x is null || x.type != JSONType.array ? null : x.arrayNoRef;
    }

    foreach (kind; ["exchanges", "queues", "bindings"])
        foreach (x; all(kind))
        {
            if (x.type != JSONType.object)
                throw bad("not_json");
            if (word(x, "vhost", "/") != "/")
                throw bad("there is one virtual host only: /");
        }
    bool[string] queues_, exchanges_;
    foreach (x; queueList(null, false))
        queues_[x["name"].str] = true;
    foreach (x; exchangeList)
        exchanges_[x["name"].str] = true;
    asClient(q, (b) {
        foreach (x; all("exchanges"))
            if (word(x, "name", "") !in exchanges_)
                b.declareExchange(word(x, "name", ""), word(x, "type", "direct"), flag(x, "durable"), flag(x, "auto_delete"), flag(x, "internal"), argsOf(x));
        foreach (x; all("queues"))
            if (word(x, "name", "") !in queues_)
                b.declareQueue(word(x, "name", ""), flag(x, "durable"), flag(x, "auto_delete"), argsOf(x));
        foreach (x; all("bindings"))
            b.bind(word(x, "destination_type", "queue") == "exchange", word(x, "source", ""), word(x, "destination", ""), word(x, "routing_key", ""), argsOf(x));
    });
    return done;
}

unittest
{
    assert(decoded("%2F", false) == "/" && decoded("a+b%zz%4", true) == "a b%zz%4" && decoded("%C3%A9", false) == "é");
    assert(encoded("a/b c~d.é", true) == "a%2Fb+c%7Ed.%C3%A9");
    Question q;
    string auth, expect;
    size_t size;
    assert(parse("GET /api/queues/%2F/a%2Fb?x=1&y=a+b HTTP/1.1\r\ncontent-LENGTH: 12\r\nAuthorization:  Basic eA== ", q, auth, expect, size));
    assert(q.path == ["queues", "/", "a/b"] && q.query["y"] == "a b" && size == 12 && auth == "Basic eA==");
    foreach (s; ["GET", "", "GET  ", "GET x HTTP/1.1", "GET /api HTTP/1.1\r\nContent-Length: -1", "GET /api HTTP/1.1\r\nTransfer-Encoding: chunked"])
        assert(!parse(s, q, auth, expect, size));
    auto v = `{"a":{"b":1,"c":2},"d":3}`.parseJSON;
    q.query = ["columns": "a.b,d,zz.y"];
    assert(columns(v, q) == `{"a":{"b":1},"d":3}`.parseJSON);
    assert(Bound("x", "q", "").props == "~" && Bound("x", "q", "k.#").props == "k.%23");
}
