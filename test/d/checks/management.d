/// The HTTP API with which RabbitMQ is managed: the questions of data/management_answers.txt (measured
/// with RabbitMQ 3.13; where we answer otherwise, its answer stands beside ours), that what it says it
/// did is done, who is connected and what they hold, many at once, and whom it lets in. [MODE,...]
module checks.management;

import lib, modes;
import amqp;
import amqp10 : Receiver;
import std.json : JSONType, JSONValue, parseJSON;
import std.range : chunks;
import std.uri : encodeComponent;
import vibe.core.net : connectTCP;
import eventcore.driver : IOMode;

private struct Reply
{
    int code;
    string head, body_;

    JSONValue json() const { return body_.length ? body_.parseJSON : JSONValue(""); }

    string field(string name) const
    {
        import std.uni : toLower;

        foreach (l; head.splitter("\r\n"))
            if (l.toLower.startsWith(name ~ ":"))
                return l[name.length + 1 .. $].strip!(c => c == ' ');
        return "-";
    }
}

/// `slow`: the head first, and the body in pieces.
private Reply http(ushort port, string method, string path, string body_ = null, string user = "guest:guest", bool slow = false)
{
    import std.base64 : Base64;

    auto s = connectTCP("127.0.0.1", port);
    scope (exit) s.close();
    auto head = format("%s /api%s HTTP/1.1\r\nHost: x\r\n%s%sContent-Length: %d\r\n\r\n", method, path,
            user.length ? "Authorization: Basic " ~ cast(string) Base64.encode(cast(const(ubyte)[]) user) ~ "\r\n" : "",
            slow ? "Expect: 100-continue\r\n" : "", body_.length);
    s.write(cast(const(ubyte)[])(slow ? head : head ~ body_));
    string got;
    bool more()
    {
        ubyte[65_536] t = void;
        if (!s.waitForData(15.seconds))
            return false;
        immutable n = s.read(t[], IOMode.once);
        got ~= cast(const(char)[]) t[0 .. n];
        return n != 0;
    }

    if (slow)
    {
        while (!got.endsWith("\r\n\r\n") && more) {}
        if (!got.startsWith("HTTP/1.1 100"))
            throw new Exception("no 100: " ~ got);
        got = null;
        foreach (part; (cast(const(ubyte)[]) body_).chunks(body_.length / 3 + 1))
        {
            s.write(part);
            sleep(20.msecs);
        }
    }
    while (more) {}
    auto p = got.findSplit("\r\n\r\n");
    if (!got.startsWith("HTTP/1.1 "))
        throw new Exception(format("%s %s: no answer: %s", method, path, got));
    return Reply(got[9 .. 12].to!int, p[0], p[2]);
}

/// Only those fields, in this order: as the table was written.
private JSONValue shaped(JSONValue v, ref JSONValue q)
{
    if (auto keys = "keys" in q.object)
    {
        JSONValue one(JSONValue x)
        {
            if (x.type != JSONType.object)
                return x;
            JSONValue[string] r;
            foreach (k; keys.array)
                r[k.str] = k.str in x.object ? x[k.str] : JSONValue("<none>");
            return JSONValue(r);
        }

        v = v.type == JSONType.array ? JSONValue(v.array.map!one.array) : one(v);
    }
    if (auto by = "sort" in q.object)
        if (v.type == JSONType.array)
        {
            string key(JSONValue x) { return by.array.map!(k => k.str in x.object ? x[k.str].toString : "").join("\0"); }
            v = JSONValue(v.array.dup.sort!((a, b) => key(a) < key(b)).array);
        }
    return v;
}

int run(Env e)
{
    bool bad;
    foreach (i, mode_; e.args.length ? e.args[0].split(",") : PLAIN ~ (e.bin.threaded ? ["T4"] : []))
    {
        auto sub = e;
        sub.port = cast(ushort)(e.port + 10 * i);
        sub.args = [mode_];
        string at(int n) { return (sub.port + n).to!string; }
        bad |= each(sub, "management", [mode_], (Report rep, string mode, ushort port, Server srv) {
            immutable am = cast(ushort)(port + 2), ma = cast(ushort)(port + 6);
            table(rep, am, ma);
            live(rep, am, ma);
            define(rep, am, ma);
            atOnce(rep, am, ma);
            noes(rep, ma);
            rights(rep, port, ma);
        }, ["--amqp-port", at(2), "--management-port", at(6)]) != 0;
    }
    return bad;
}

private void table(Report rep, ushort am, ushort ma)
{
    size_t asked;
    foreach (l; import("management_answers.txt").splitter("\n").filter!(l => l.length && l[0] != '#'))
    {
        auto q = l.replace("@AMQP", am.to!string).replace("@HTTP", ma.to!string).parseJSON;
        auto r = http(ma, q["m"].str, q["path"].str, "body" in q ? q["body"].str : null,
                "user" !in q ? "guest:guest" : q["user"].type == JSONType.null_ ? null : q["user"].str);
        auto what = format("%s %s %s", q["m"].str, q["path"].str, "body" in q ? q["body"].str : "");
        rep.want(what, r.code, q["code"].get!int);
        if (auto h = "head" in q)
            foreach (string name, v; *h)
                rep.want(what ~ " " ~ name, r.field(name), v.str);
        if ("answer" in q)
            rep.want(what, shaped(r.json, q).toString, shaped(q["answer"], q).toString);
        asked++;
    }
    if (asked < 190)
        rep.fail(format("only %d questions", asked));
}

private void live(Report rep, ushort am, ushort ma)
{
    JSONValue get(string path) { return http(ma, "GET", path).json; }

    // what it says it made is there for a client, and what it says it took away is not
    auto c = new Amqp(am);
    rep.want("made", http(ma, "PUT", "/queues/%2F/m1", `{"durable":true,"arguments":{"x-max-priority":9}}`).code, 201);
    rep.want("a client sees it", c.has("m1"), true);
    rep.want("bound", http(ma, "POST", "/bindings/%2F/e/amq.topic/q/m1", `{"routing_key":"a.*"}`).code, 201);
    c.confirms;
    foreach (i; 0 .. 6)
        c.publish("amq.topic", "a.b", format("m%d", i), Props(i));
    auto q = get("/queues/%2F/m1");
    rep.want("levels are not queues", get("/queues?columns=name").array.map!(x => x["name"].str).filter!(n => n.startsWith("m1")).array, ["m1"]);
    rep.want("all levels count", q["messages"].integer, 6);
    // what a client did is seen at once
    c.queue("m2");
    rep.want("an empty queue", http(ma, "GET", "/queues/%2F/m2").code, 200);
    c.deleteQueue("m2");
    rep.want("a queue no more", http(ma, "GET", "/queues/%2F/m2").code, 404);

    // who is there, and what they hold
    auto taker = new Amqp(am);
    taker.consume("m1", 2);
    auto link = new Receiver(am, "m1", 1);
    rep.want("two and one are delivered", taker.expect(2), true);
    rep.want("held", eventually(() => get("/queues/%2F/m1")["messages_unacknowledged"].integer == 3, 5.seconds), true);
    q = get("/queues/%2F/m1");
    rep.want("counts", format("%s %s %s", q["messages"], q["messages_ready"], q["consumers"]), "6 3 2");
    rep.want("connections", get("/connections").array.map!(x => x["protocol"].str).array.sort.join(","), "AMQP 0-9-1,AMQP 0-9-1,AMQP 1.0");
    rep.want("channels", eventually({ // (each thread tells of its own in its turn)
            auto chans = get("/channels").array.map!(x => format("%s %s %s %s", x["consumer_count"], x["messages_unacknowledged"], x["prefetch_count"], x["confirm"])).array;
            return chans.canFind("1 2 2 false") && chans.canFind("0 0 0 true");
        }, 5.seconds), true);
    rep.want("consumers", get("/consumers").array.map!(x => x["queue"]["name"].str).array, ["m1", "m1"]);
    auto totals = get("/overview")["object_totals"];
    rep.want("totals", format("%s %s", totals["connections"], totals["consumers"]), "3 2");
    // in use: not with if-unused; and one of them is sent away
    rep.want("in use", http(ma, "DELETE", "/queues/%2F/m1?if-unused=true").code, 400);
    link.end;
    link.cut;
    auto theirs = get("/channels").array.filter!(x => x["consumer_count"].integer == 1).front["connection_details"]["name"].str;
    rep.want("its connection", http(ma, "GET", "/connections/" ~ theirs.encodeComponent).code, 200);
    rep.want("sent away", http(ma, "DELETE", "/connections/" ~ theirs.encodeComponent).code, 204);
    rep.want("it goes", eventually(() => taker.ended, 5.seconds), true);
    rep.want("and all comes back", eventually(() => get("/queues/%2F/m1")["messages_ready"].integer == 6, 5.seconds), true);
    rep.want("deleted", http(ma, "DELETE", "/queues/%2F/m1").code, 204);
    rep.want("a client does not see it", c.has("m1"), false);
    c.bye;

    // a message as it is, large, and sent slowly
    c = new Amqp(am);
    c.confirms;
    c.queue("big");
    auto text = "é\"\\\n\x01".repeat(60_000).join;
    auto r = http(ma, "POST", "/exchanges/%2F/amq.default/publish",
            JSONValue(["properties": JSONValue(["headers": JSONValue(["n": JSONValue([JSONValue(1), JSONValue("x"), JSONValue(null)])])]),
                    "routing_key": JSONValue("big"), "payload": JSONValue(text), "payload_encoding": JSONValue("string")]).toString, "guest:guest", true);
    rep.want("sent slowly", r.body_, `{"routed":true}`);
    auto m = http(ma, "POST", "/queues/%2F/big/get", `{"count":1,"ackmode":"ack_requeue_true","encoding":"auto"}`).json.array[0];
    rep.want("the same", m["payload"].str == text && m["properties"].toString == `{"headers":{"n":[1,"x",null]}}`, true);
    Msg got;
    rep.want("and for a client", c.get("big", got) && got.body_ == text, true);
    rep.want("no such priority", http(ma, "POST", "/exchanges/%2F/amq.default/publish",
        `{"properties":{"priority":256},"routing_key":"big","payload":"x","payload_encoding":"string"}`).code, 400);
    rep.want("only the head", http(ma, "HEAD", "/queues").body_, "");
    rep.want("no UTF-8 in a question", http(ma, "PUT", "/queues/%2F/u", "{\"a\":\"\xFF\"}").code, 400);
    // what is no UTF-8, in a name and in a message
    c.queue("n\xFF");
    c.publish("", "n\xFF", "\xFE");
    rep.want("no UTF-8", get("/queues").array.any!(x => x["name"].str == "n\uFFFD"), true);
    c.deleteQueue("n\xFF");
    c.deleteQueue("big");
    c.bye;
}

/// What was declared comes out, and in again.
private void define(Report rep, ushort am, ushort ma)
{
    auto c = new Amqp(am);
    c.queue("d1", Decl(args: ["x-message-ttl": Val(60_000), "x-dead-letter-exchange": Val("dx")]));
    c.exchange("dx", "headers", Decl(args: ["alternate-exchange": Val("amq.fanout")]));
    c.exchange("dy", "topic", Decl(durable: false, autoDelete: true));
    c.bind("d1", "dx", "k", ["h": Val("v"), "n": Val(3)]);
    c.bindExchange("dy", "dx", "z");
    auto all = http(ma, "GET", "/definitions").body_;
    rep.want("the arguments of a binding", all.canFind(`"arguments":{"h":"v","n":3}`), true);
    c.deleteQueue("d1");
    c.deleteExchange("dy");
    c.deleteExchange("dx");
    rep.want("gone", http(ma, "GET", "/definitions").body_ != all, true);
    rep.want("in again", http(ma, "POST", "/definitions", all).code, 204);
    rep.want("the same", http(ma, "GET", "/definitions").body_, all);
    rep.want("twice is no harm", http(ma, "POST", "/definitions", all).code, 204);
    c.queue("d1", Decl(args: ["x-message-ttl": Val(60_000), "x-dead-letter-exchange": Val("dx")])); // (406 if it were another)
    c.deleteQueue("d1");
    c.deleteExchange("dy");
    c.deleteExchange("dx");
    c.bye;
}

/// Each gets the answer to its own question.
private void atOnce(Report rep, ushort am, ushort ma)
{
    size_t right;
    Task one(int i)
    {
        return guard(rep, {
            auto name = format("c%d", i), path = "/queues/%2F/" ~ name;
            foreach (_; 0 .. 5)
            {
                immutable made = http(ma, "PUT", path, `{"durable":true}`).code == 201;
                immutable sent = http(ma, "POST", "/exchanges/%2F/amq.default/publish",
                        format(`{"properties":{},"routing_key":"%s","payload":"%s","payload_encoding":"string"}`, name, name)).body_ == `{"routed":true}`;
                auto q = http(ma, "GET", path).json;
                auto m = http(ma, "POST", path ~ "/get", `{"count":9,"ackmode":"ack_requeue_false","encoding":"auto"}`).json;
                auto gone = http(ma, "DELETE", path);
                if (made && sent && q["name"].str == name && q["messages_ready"].integer == 1 && m.array.length == 1
                        && m.array[0]["payload"].str == name && gone.code == 204)
                    right++;
                else
                    rep.fail(format("at once: made %s, sent %s, then %s, taken %s, deleted %d %s", made, sent, q, m, gone.code, gone.body_));
            }
        });
    }

    auto all = 40.iota.map!one.array;
    foreach (t; all)
        t.join;
    rep.want("at once", right, 200);
    rep.want("none is left", http(ma, "GET", "/queues?columns=name").json.array.filter!(x => x["name"].str.startsWith("c")).array.length, 0);
    rep.want("nor a connection", http(ma, "GET", "/connections").body_, "[]");
}

/// Many refused at once, while the server's collector has much to do: each is told why.
private void noes(Report rep, ushort ma)
{
    import core.time : MonoTime;

    immutable end = MonoTime.currTime + 3.seconds;
    size_t told;
    void no(int i)
    {
        immutable name = format("none%d", i);
        while (MonoTime.currTime < end)
        {
            auto r = http(ma, "POST", "/bindings/%2F/e/amq.direct/q/" ~ name, `{"routing_key":"k"}`);
            if (r.code != 404 && r.code != 400)
                return rep.fail(format("a binding of %s: %d %s", name, r.code, r.body_));
            told++;
        }
    }

    void look()
    {
        while (MonoTime.currTime < end)
            http(ma, "GET", "/definitions");
    }

    auto all = 16.iota.map!(i => guard(rep, { no(i); })).array ~ 8.iota.map!(_ => guard(rep, { look(); })).array;
    foreach (t; all)
        t.join;
    rep.want("refused at once, often enough", told > 100, true);
}

/// It changes nothing that who asks may not change.
private void rights(Report rep, ushort port, ushort ma)
{
    ask(port, q("ACL", "SETUSER", "boss", "on", ">b", "~*", "&*", "+@all"), q("ACL", "SETUSER", "low", "on", ">l", "~*", "&*", "+@all", "-config"),
        q("ACL", "SETUSER", "half", "on", ">h", "~*", "&*", "+@all", "-del"), q("ACL", "SETUSER", "default", "resetpass", ">d"));
    rep.want("no name", http(ma, "GET", "/queues", null, null).code, 401);
    rep.want("no password", http(ma, "GET", "/queues", null, "boss:x").code, 401);
    rep.want("may not manage", http(ma, "GET", "/queues", null, "low:l").code, 401);
    rep.want("may", http(ma, "PUT", "/queues/%2F/r1", "{}", "boss:b").code, 201);
    rep.want("who it is", http(ma, "GET", "/whoami", null, "boss:b").json["name"].str, "boss");
    auto r = http(ma, "DELETE", "/queues/%2F/r1", null, "half:h");
    rep.want("may not delete", format("%d %s", r.code, r.json["error"].str), "401 not_authorised");
    rep.want("it is there", http(ma, "GET", "/queues/%2F/r1", null, "boss:b").code, 200);
    rep.want("may delete", http(ma, "DELETE", "/queues/%2F/r1", null, "boss:b").code, 204);
    rep.want("users", http(ma, "GET", "/users", null, "boss:b").json.array.map!(u => format("%s:%d", u["name"].str, u["tags"].array.length)).array.sort.join(" "),
        "boss:1 default:1 half:1 low:0");
}
