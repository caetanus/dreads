/// A server that asks for a password asks for it on every port: by AMQP (both), MQTT, Kafka, SQS and the management
/// API nobody comes in who would not by RESP. [MODE,...]
module checks.skin_login;

import lib, modes, raw, state;
import std.base64 : Base64;
import std.string : strip;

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
            ~ "X-Amz-Target: AmazonSQS.ListQueues\r\nConnection: close\r\n\r\n" ~ body_);
        return some;
    }

    final switch (skin)
    {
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
    case "sqs":
        return http("POST /", "{}").startsWith("HTTP/1.1 200");
    case "manage":
        return http("GET /api/queues").startsWith("HTTP/1.1 200");
    }
}

int run(Env e)
{
    bool bad;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : PLAIN)
    {
        immutable base = cast(ushort)(e.port + 10 * i);
        string at(int n) { return (base + n).to!string; }

        auto one = e;
        one.port = base;
        one.args = [mode];
        bad |= each(one, "skin-login", PLAIN, (Report rep, string mode, ushort port, Server srv) {
        auto c = new Client(port);
        void all(string when, string u, string p, string who)
        {
            string got;
            foreach (s; SKINS)
                if (enters(s, port, u, p))
                    got ~= s ~ " ";
            rep.want(format("%s, as %s/%s", when, u, p), got.strip, who);
        }

        enum EVERY = "amqp amqp1 mqtt kafka sqs manage", LOGIN = "amqp amqp1 mqtt kafka manage";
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
        all("a user more", "bob", "b", "amqp amqp1 mqtt kafka"); // (managing is for who may do it by RESP)
        all("a user more", "tame", "b", "amqp amqp1 mqtt kafka");
        all("a user more", "boss", "b", LOGIN);
        all("a user more", "off", "b", "");
        all("a user more", "bob", "right", "");
        all("a user more", "nobody", "b", "");
        all("a user more", "", "", "");
        all("a user more", "guest", "guest", "");

        c("ACL", "DELUSER", "bob", "off", "boss", "tame");
        all("they are gone", "bob", "b", "");
        all("they are gone", "guest", "guest", "");
        c("CONFIG", "SET", "requirepass", "");
        all("open again", "", "", EVERY);
        c("ACL", "SETUSER", "default", "off");
        all("default is off", "", "", "");
        all("default is off", "guest", "guest", "");
    }, "--amqp-port", at(1), "--mqtt-port", at(3), "--kafka-port", at(4), "--sqs-port", at(5), "--management-port", at(6)) != 0;
    }
    return bad;
}
