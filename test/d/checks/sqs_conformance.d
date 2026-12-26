/// What an SQS client may count on, on 4 shards: a message is received as it was sent (body, MD5) and
/// is gone once deleted; while in flight nobody else sees it, and it returns when its time is up;
/// batches, purge and delay; a FIFO queue keeps a group's order and drops what was sent twice.
/// What takes its time also with queues that live on each of the shards (only the first had it).
/// The requests are the bytes of the JSON protocol; the headers of the responses are checked too.
module checks.sqs_conformance;

import lib, skin, wire;
import std.digest : LetterCase, toHexString;
import std.digest.md : md5Of;
import std.exception : enforce;
import std.json;
import std.string : toLower, strip;

int run(Env e) { return conform(e, "sqs_conformance", "sqs", (p, s, r) => all(p, r, true)); }

private string md5(string s) { return md5Of(s).toHexString!(LetterCase.lower).idup; }

private final class Sqs
{
    private ushort port;
    private Report rep;

    this(ushort port, Report rep)
    {
        this.port = port;
        this.rep = rep;
    }

    /// Ask; the status and the body.
    JSONValue call(string op, JSONValue body_, out int status)
    {
        immutable b = body_.toString;
        auto w = new Wire(port); // (the server closes after each response)
        scope (exit) w.close();
        w.write(format("POST / HTTP/1.1\r\nHost: 127.0.0.1:%d\r\nX-Amz-Target: AmazonSQS.%s\r\n"
                ~ "Content-Type: application/x-amz-json-1.0\r\nContent-Length: %d\r\n\r\n%s", port, op, b.length, b));
        auto head = w.until("\r\n\r\n").splitter("\r\n");
        enforce(head.front.startsWith("HTTP/1.1 "), op ~ ": not HTTP: " ~ head.front);
        status = head.front[9 .. 12].to!int;
        long size = -1;
        foreach (h; head.drop(1))
        {
            auto kv = h.findSplit(":");
            if (kv[0].toLower == "content-length")
                size = kv[2].strip.to!long;
            if (kv[0].toLower == "content-type" && kv[2].strip != "application/x-amz-json-1.0")
                rep.fail(op ~ ": answered as " ~ kv[2]);
        }
        enforce(size >= 0, op ~ ": no Content-Length");
        auto r = w.take(cast(size_t) size);
        return r.strip.length ? parseJSON(r) : JSONValue(string[string].init);
    }

    /// ditto, and it must succeed.
    JSONValue ok(string op, JSONValue body_)
    {
        int status;
        auto r = call(op, body_, status);
        enforce(status == 200, format("%s: status %d, %s", op, status, r));
        return r;
    }

    string create(string name, string[string] attributes = null)
    {
        JSONValue b = ["QueueName": name];
        if (attributes.length)
            b["Attributes"] = JSONValue(attributes);
        auto url = ok("CreateQueue", b)["QueueUrl"].str;
        rep.want("the URL of a new queue ends in its name", url.endsWith("/" ~ name), true);
        return url;
    }

    /// Send; `more` are further members.
    void send(string url, string text, JSONValue more = JSONValue((JSONValue[string]).init))
    {
        more["QueueUrl"] = url;
        more["MessageBody"] = text;
        auto r = ok("SendMessage", more);
        rep.want("MD5 of " ~ text, r["MD5OfMessageBody"].str, md5(text));
        rep.want("a message has an id", r["MessageId"].str.length > 0, true);
    }

    /// Receive; `visibility` in seconds, -1 = the queue's.
    JSONValue[] receive(string url, int visibility = -1, int most = 10)
    {
        JSONValue b = ["QueueUrl": url];
        b["MaxNumberOfMessages"] = most;
        if (visibility >= 0)
            b["VisibilityTimeout"] = visibility;
        auto ms = "Messages" in ok("ReceiveMessage", b);
        if (ms is null)
            return null;
        foreach (m; ms.array)
        {
            rep.want("a receipt handle", m["ReceiptHandle"].str.length > 0, true);
            rep.want("MD5 of what came", m["MD5OfBody"].str, md5(m["Body"].str));
        }
        return ms.array.dup;
    }

    void remove(string url, JSONValue m) { ok("DeleteMessage", JSONValue(["QueueUrl": url, "ReceiptHandle": m["ReceiptHandle"].str])); }

    /// Receive and delete until `n` have come and then nothing more does.
    string[] drain(string url, size_t n)
    {
        string[] r;
        eventually({
            auto ms = receive(url);
            foreach (m; ms)
            {
                r ~= m["Body"].str;
                remove(url, m);
            }
            return ms.length == 0 && r.length >= n;
        }, 5.seconds);
        return r;
    }

    string[] list()
    {
        auto r = ok("ListQueues", JSONValue(string[string].init));
        auto l = "QueueUrls" in r;
        return l is null ? null : l.array.map!(u => u.str).array;
    }
}

private string[] bodies(JSONValue[] ms) { return ms.map!(m => m["Body"].str).array; }

/// It is received again, 2 seconds after `t` and not before.
private void comes(Report rep, string what, Sqs c, string url, string text, double t)
{
    JSONValue[] ms;
    eventually({ ms = c.receive(url); return ms.length > 0; }, 5.seconds, 50.msecs);
    rep.want(what, bodies(ms), [text]);
    if (ms.length && clock - t < 1.9)
        rep.fail(format("%s after %.2f s, not 2", what, clock - t));
}

private void all(ushort p, Report rep, bool every)
{
    auto c = new Sqs(p, rep);
    auto url = c.create("conf_q");
    rep.want("GetQueueUrl", c.ok("GetQueueUrl", JSONValue(["QueueName": "conf_q"]))["QueueUrl"].str, url);
    rep.want("ListQueues", c.list, [url]);
    int status;
    auto none = c.call("GetQueueUrl", JSONValue(["QueueName": "nobody"]), status);
    if (status != 400 || "__type" !in none)
        rep.fail(format("GetQueueUrl of no queue: %d %s", status, none));

    c.send(url, "hello sqs");
    auto got = c.receive(url, 1);
    rep.want("received", bodies(got), ["hello sqs"]);
    foreach (m; got)
        c.remove(url, m);
    rep.want("deleted", bodies(c.receive(url)), string[].init);

    // what takes its time, side by side, each on a queue and a connection of its own
    void delegate()[] jobs;
    jobs ~= {
        sleep(2500.msecs); // (the deleted one would be back by now)
        rep.want("deleted for good", bodies((new Sqs(p, rep)).receive(url)), string[].init);
    };
    void timed(string suffix)
    {
        jobs ~= {
            auto v = new Sqs(p, rep);
            auto u = v.create("conf_visible" ~ suffix);
            v.send(u, "vis");
            immutable t = clock;
            rep.want("received for 2 s", bodies(v.receive(u, 2)), ["vis"]);
            rep.want("nobody else sees it", bodies(v.receive(u)), string[].init);
            comes(rep, "it returns to conf_visible" ~ suffix, v, u, "vis", t);
        };
        jobs ~= {
            auto d = new Sqs(p, rep);
            auto u = d.create("conf-late" ~ suffix);
            immutable t = clock;
            d.send(u, "later", JSONValue(["DelaySeconds": 2]));
            rep.want("delayed", bodies(d.receive(u)), string[].init);
            comes(rep, "it comes to conf-late" ~ suffix, d, u, "later", t);
        };
    }

    timed("");
    if (every)
        foreach (i; 0 .. 8)
            timed(i.to!string);
    together(rep, jobs);

    JSONValue batch = ["QueueUrl": url];
    batch["Entries"] = JSONValue(["b1", "b2", "b3"].map!(b => JSONValue(["Id": "id-" ~ b, "MessageBody": b])).array);
    auto sent = c.ok("SendMessageBatch", batch)["Successful"].array;
    rep.want("a batch", sent.map!(x => x["Id"].str ~ x["MD5OfMessageBody"].str).array.sort.array, ["b1", "b2", "b3"].map!(b => "id-" ~ b ~ md5(b)).array);
    rep.want("received from a batch", c.drain(url, 3).sort.array, ["b1", "b2", "b3"]);

    c.send(url, "gone");
    c.ok("PurgeQueue", JSONValue(["QueueUrl": url]));
    rep.want("purged", bodies(c.receive(url)), string[].init);

    auto fifo = c.create("conf.fifo", ["FifoQueue": "true"]);
    foreach (i; 0 .. 3)
        c.send(fifo, format("m%d", i), JSONValue(["MessageGroupId": "g1", "MessageDeduplicationId": format("d%d", i)]));
    rep.want("a group in its order", c.drain(fifo, 3), ["m0", "m1", "m2"]);
    foreach (i; 0 .. 2)
        c.send(fifo, "x", JSONValue(["MessageGroupId": "g2", "MessageDeduplicationId": "dup"]));
    rep.want("sent twice", c.drain(fifo, 1), ["x"]);

    foreach (u; c.list)
        c.ok("DeleteQueue", JSONValue(["QueueUrl": u]));
    rep.want("no queue is left", c.list, string[].init);
}

private import std.range : drop;
