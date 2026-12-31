/// A server that asks for a password asks for it on every port: by AMQP (both), MQTT, Kafka, SQS and the management
/// API nobody comes in who would not by RESP. [MODE,...]
module checks.skin_login;

import lib, modes, raw, state;
import std.base64 : Base64;
import std.string : representation, strip, toLower;
import std.datetime : Clock, UTC;
import std.digest.hmac : hmac;
import std.digest.sha : SHA256, sha256Of, toHexString;

private string be(uint v, int n)
{
    string s;
    foreach_reverse (i; 0 .. n)
        s ~= cast(char)(v >> 8 * i & 255);
    return s;
}

private string plain(string u, string p) { return "\0" ~ u ~ "\0" ~ p; }

/// Each tries one protocol with a name and a password ("" and "": says nothing, where that can be done).
private immutable string[] SKINS = ["amqp", "amqp1", "mqtt", "kafka", "sqs", "manage"];

/// The answer to a request signed as AWS has it. `spoil`: what to change after it was signed.
private string sqs(ushort port, string u, string p, string action, string content, string spoil = "", int late = 0)
{
    static string hex(ubyte[32] b) { return b.toHexString.idup.toLower; }

    auto t = Clock.currTime(UTC()) - late.seconds;
    const day = format("%04d%02d%02d", t.year, cast(int) t.month, t.day), time = day ~ format("T%02d%02d%02dZ", t.hour, t.minute, t.second);
    const scope_ = day ~ "/eu-west-1/sqs/aws4_request", signed = "content-type;host;x-amz-date;x-amz-target";
    const heads = ["content-type:application/x-amz-json-1.0", "host:x:1", "x-amz-date:" ~ time, "x-amz-target:AmazonSQS." ~ action];
    const request = "POST\n/\n\n" ~ heads.join("\n") ~ "\n\n" ~ signed ~ "\n" ~ hex(sha256Of(content));
    ubyte[32] mac(const(ubyte)[] key, string m) { return m.representation.hmac!SHA256(key); }

    auto key = mac(("AWS4" ~ p).representation, day);
    foreach (x; ["eu-west-1", "sqs", "aws4_request"])
        key = mac(key[].dup, x);
    auto sig = hex(mac(key[].dup, "AWS4-HMAC-SHA256\n" ~ time ~ "\n" ~ scope_ ~ "\n" ~ hex(sha256Of(request))));
    if (spoil == "signature")
        sig = sig[0 .. $ - 1] ~ (sig[$ - 1] == '0' ? '1' : '0');
    if (spoil == "action")
        action = "CreateQueue";
    if (spoil == "content")
        content = content.replace("mine", "Mine");
    const auth = u.length == 0 ? "" : "Authorization: AWS4-HMAC-SHA256 Credential=" ~ u ~ "/" ~ scope_ ~ ", SignedHeaders="
        ~ (spoil == "headers" ? "content-type;host;x-amz-date" : signed) ~ ", Signature=" ~ sig ~ "\r\n";
    auto r = new Raw(port, 5.seconds);
    scope (exit)
        r.sock.close;
    r.send("POST / HTTP/1.1\r\nHost: x:1\r\nContent-Type:   application/x-amz-json-1.0  \r\nX-Amz-Date: " ~ time ~ "\r\nX-Amz-Target: AmazonSQS."
        ~ action ~ "\r\n" ~ auth ~ format("Content-Length: %d\r\nConnection: close\r\n\r\n", content.length) ~ content);
    ubyte[16384] b;
    return cast(string) b[0 .. r.some(b[])].idup;
}

private bool enters(string skin, ushort port, string u, string p)
{
    auto r = new Raw(cast(ushort)(port + 1 + SKINS.countUntil(skin == "amqp1" ? "amqp" : skin)), 5.seconds);
    scope (exit)
        r.sock.close;
    string some()
    {
        ubyte[8192] b;
        try
            return cast(string) b[0 .. r.some(b[])].idup;
        catch (Exception) // (cut off: refused as well)
            return "";
    }

    string http(string head, string body_ = "")
    {
        const auth = u.length ? "Authorization: Basic " ~ Base64.encode(cast(const(ubyte)[])(u ~ ":" ~ p)).idup ~ "\r\n" : "";
        r.send(head ~ " HTTP/1.1\r\nHost: x\r\n" ~ auth ~ format("Content-Length: %d\r\n", body_.length)
            ~ "Connection: close\r\n\r\n" ~ body_);
        return some;
    }

    final switch (skin)
    {
    case "sqs":
        return sqs(cast(ushort)(port + 5), u, p, "ListQueues", "{}").startsWith("HTTP/1.1 200");
    case "amqp":
        r.send("AMQP\0\0\x09\x01");
        some;
        const how = plain(u, p);
        const m = be(10, 2) ~ be(11, 2) ~ be(0, 4) ~ "\x05PLAIN" ~ be(cast(uint) how.length, 4) ~ how ~ "\x05en_US";
        r.send("\x01\0\0" ~ be(cast(uint) m.length, 4) ~ m ~ "\xce");
        const got = some;
        return got.length > 11 && got[7 .. 11] == be(10, 2) ~ be(30, 2); // tune
    case "amqp1":
        if (u.length == 0) // straight to the protocol, without SASL
        {
            r.send("AMQP\0\x01\0\0");
            return some.startsWith("AMQP\0\x01\0\0");
        }
        r.send("AMQP\x03\x01\0\0");
        some;
        const how = plain(u, p);
        const args = "\xa3\x05PLAIN\xa0" ~ cast(char) how.length ~ how;
        const f = "\x02\x01\0\0\0\x53\x41\xc0" ~ cast(char)(args.length + 1) ~ "\x02" ~ args;
        r.send(be(cast(uint) f.length + 4, 4) ~ f);
        const got = some;
        return got.canFind("\x53\x44") && got.canFind("\x50\0");
    case "mqtt":
        string str(string s) { return be(cast(uint) s.length, 2) ~ s; }

        const v = str("MQTT") ~ "\x04" ~ (u.length ? "\xc2" : "\x02") ~ "\0\x3c" ~ str("c") ~ (u.length ? str(u) ~ str(p) : "");
        r.send("\x10" ~ cast(char) v.length ~ v);
        return some == "\x20\x02\0\0";
    case "kafka":
        string api(int key, int ver, string rest)
        {
            const m = be(key, 2) ~ be(ver, 2) ~ be(7, 4) ~ be(1, 2) ~ "c" ~ rest;
            r.send(be(cast(uint) m.length, 4) ~ m);
            return some;
        }

        if (u.length)
        {
            api(17, 1, be(5, 2) ~ "PLAIN");
            const how = plain(u, p);
            const got = api(36, 0, be(cast(uint) how.length, 4) ~ how);
            if (got.length < 10 || got[8 .. 10] != "\0\0")
                return false;
        }
        return api(3, 1, be(uint.max, 4)).length > 20; // the topics
    case "manage":
        return http("GET /api/queues").startsWith("HTTP/1.1 200");
    }
}

int run(Env e)
{
    bool bad;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : PLAIN ~ (e.bin.threaded ? ["T4"] : []))
    {
        immutable base = cast(ushort)(e.port + 10 * i);
        string at(int n) { return (base + n).to!string; }

        auto one = e;
        one.port = base;
        one.args = [mode];
        bad |= each(one, "skin-login", PLAIN, (Report rep, string mode, ushort port, Server srv) {
        auto c = new Client(port);
        immutable others = mode[0] != 'T'; // (AMQP is all there is with threads)
        void all(string when, string u, string p, string who)
        {
            string got;
            foreach (s; others ? SKINS : SKINS[0 .. 2])
                if (enters(s, port, u, p))
                    got ~= s ~ " ";
            rep.want(format("%s, as %s/%s", when, u, p), got.strip, others ? who : who.split(" ").filter!(s => s.startsWith("amqp")).join(" "));
        }

        enum EVERY = "amqp amqp1 mqtt kafka sqs manage", LOGIN = EVERY;
        all("open", "", "", EVERY);
        all("open", "guest", "guest", "amqp amqp1 kafka sqs manage"); // (MQTT always asked who it is)

        c("CONFIG", "SET", "requirepass", "right");
        c("AUTH", "right");
        all("with a password", "", "", "");
        all("with a password", "guest", "guest", "");
        all("with a password", "default", "wrong", "");
        all("with a password", "default", "", "");
        all("with a password", "default", "right", LOGIN);

        c("ACL", "SETUSER", "bob", "on", ">b", "~mine*", "&*", "+@all");
        c("ACL", "SETUSER", "off", "off", ">b", "~*", "&*", "+@all");
        c("ACL", "SETUSER", "boss", "on", ">b", "~*", "&*", "+@all");
        c("ACL", "SETUSER", "tame", "on", ">b", "~*", "&*", "+@all", "-@dangerous");
        all("a user more", "bob", "b", "amqp amqp1 mqtt kafka sqs"); // (managing is for who may do it by RESP)
        all("a user more", "tame", "b", "amqp amqp1 mqtt kafka sqs");
        all("a user more", "boss", "b", LOGIN);
        all("a user more", "off", "b", "");
        all("a user more", "bob", "right", "");
        all("a user more", "nobody", "b", "");
        all("a user more", "", "", "");
        all("a user more", "guest", "guest", "");

        // SQS: what was signed is what is done, now, to the queues they may use
        immutable q = cast(ushort)(port + 5);
        string ask(string u, string p, string action, string content, string spoil = "", int late = 0)
        {
            const got = sqs(q, u, p, action, content, spoil, late);
            return got.length < 12 ? "cut" : got[9 .. 12] ~ (got.canFind(`"__type":"`) ? " " ~ got.findSplit(`"__type":"`)[2].findSplit(`"`)[0] : "");
        }

        string url(string n) { return format(`{"QueueUrl":"http://x/0/%s"}`, n); }

        enum DENIED = "403 AccessDeniedException", BAD = "403 InvalidSignatureException";
        if (others)
        {
            foreach (x; [["boss", "CreateQueue", `{"QueueName":"other"}`, "200"], ["bob", "CreateQueue", `{"QueueName":"mine1"}`, "200"],
                    ["bob", "CreateQueue", `{"QueueName":"other2"}`, DENIED], ["bob", "GetQueueUrl", `{"QueueName":"other"}`, DENIED],
                    ["bob", "SendMessage", `{"QueueUrl":"http://x/0/mine1","MessageBody":"m"}`, "200"],
                    ["bob", "SendMessage", `{"QueueUrl":"http://x/0/other","MessageBody":"m"}`, DENIED], ["bob", "ReceiveMessage", url("mine1"), "200"],
                    ["bob", "ReceiveMessage", url("other"), DENIED], ["bob", "GetQueueAttributes", url("other"), DENIED],
                    ["bob", "PurgeQueue", url("other"), DENIED], ["bob", "DeleteQueue", url("other"), DENIED],
                    ["bob", "DeleteMessage", url("other"), DENIED], ["bob", "ChangeMessageVisibility", url("other"), DENIED],
                    ["bob", "SendMessageBatch", url("other"), DENIED], ["bob", "DeleteMessageBatch", url("other"), DENIED], ["bob", "Nothing", url("mine1"), DENIED],
                    ["bob", "SetQueueAttributes", `{"QueueUrl":"http://x/0/mine1","Attributes":{"RedrivePolicy":"{\"deadLetterTargetArn\":\"arn:aws:sqs:x:0:other\",\"maxReceiveCount\":2}"}}`,
                        "400 AccessDeniedException"]])
                rep.want(x[0 .. 3].join(" "), ask(x[0], "b", x[1], x[2]), x[3]);
            rep.want("the list of bob", sqs(q, "bob", "b", "ListQueues", "{}").canFind("mine1") && !sqs(q, "bob", "b", "ListQueues", "{}").canFind("other"), true);
            rep.want("another signature", ask("bob", "b", "ListQueues", "{}", "signature"), BAD);
            rep.want("another action", ask("bob", "b", "ListQueues", `{"QueueName":"mine2"}`, "action"), BAD);
            rep.want("another content", ask("bob", "b", "CreateQueue", `{"QueueName":"mine2"}`, "content"), BAD);
            rep.want("the action not signed", ask("bob", "b", "ListQueues", "{}", "headers"), "403 IncompleteSignatureException");
            rep.want("of yesterday", ask("bob", "b", "ListQueues", "{}", "", 86_400), "403 RequestExpired");
            rep.want("of half an hour ago", ask("bob", "b", "ListQueues", "{}", "", 1800), "403 RequestExpired");
            rep.want("of a minute ago", ask("bob", "b", "ListQueues", "{}", "", 60), "200");
        }

        // a password that was taken away opens nothing, whatever it is checked with
        c("ACL", "SETUSER", "turn", "on", ">first", "~*", "&*", "+@all");
        all("one password", "turn", "first", EVERY);
        c("ACL", "SETUSER", "turn", ">second", ">first");
        all("two", "turn", "first", EVERY);
        all("two", "turn", "second", EVERY);
        c("ACL", "SETUSER", "turn", "<first");
        all("the first is gone", "turn", "first", "");
        all("the first is gone", "turn", "second", EVERY);
        c("ACL", "SETUSER", "turn", "resetpass", ">" ~ "long".replicate(17));
        all("reset", "turn", "second", "");
        all("reset", "turn", "long".replicate(17), EVERY);
        srv.stop;
        srv.start(false); // (the password is kept as well)
        rep.want("up again", eventually({
                c = new Client(port);
                c("AUTH", "right");
                return c("SET", "up", "1").toString == "OK";
            }, 20.seconds), true);
        c("CONFIG", "SET", "requirepass", "right");
        all("after a kill", "turn", "second", "");
        all("after a kill", "turn", "long".replicate(17), EVERY);

        c("ACL", "DELUSER", "bob", "off", "boss", "tame", "turn");
        all("they are gone", "bob", "b", "");
        all("they are gone", "guest", "guest", "");
        c("CONFIG", "SET", "requirepass", "");
        all("open again", "", "", EVERY);
        c("ACL", "SETUSER", "default", "off");
        all("default is off", "", "", "");
        all("default is off", "guest", "guest", "");
    }, ["--appendonly", "yes", "--appendfsync", "always", "--amqp-port", at(1)] ~ (mode[0] == 'T' ? []
        : ["--mqtt-port", at(3), "--kafka-port", at(4), "--sqs-port", at(5), "--management-port", at(6)])) != 0;
    }
    return bad;
}
