/// What an SQS client may count on, on 4 shards: a message is received as it was sent (body, MD5) and
/// is gone once deleted; while in flight nobody else sees it, and it returns when its time is up;
/// batches, purge and delay; a FIFO queue keeps a group's order and drops what was sent twice.
/// What takes its time also with queues that live on each of the shards (only the first had it).
/// The requests are the bytes of the JSON protocol; the headers of the responses are checked too.
module checks.sqs_conformance;

import lib, skin, wire;
import sqs : inTurn;
import std.digest : LetterCase, toHexString;
import std.digest.md : md5Of;
import std.exception : enforce;
import std.json;
import std.string : toLower, strip;
import vibe.core.core : runTask;

int run(Env e) { return conform(e, "sqs_conformance", "sqs", (p, s, r) => all(p, r, true)); }

private string md5(string s) { return md5Of(s).toHexString!(LetterCase.lower).idup; }

/// An SQS client: each request on a connection of its own, or all on one.
final class Sqs
{
    private ushort port;
    private Report rep;
    private Wire kept;

    this(ushort port, Report rep, bool one = false)
    {
        this.port = port;
        this.rep = rep;
        if (one)
            kept = new Wire(port);
    }

    void cut() { if (kept !is null) kept.close(); }

    /// The bytes that ask it.
    static string request(string op, JSONValue body_, string more = "")
    {
        immutable b = inTurn(body_, JSONOptions.escapeNonAsciiChars); // (as most clients do)
        return format("POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Amz-Target: AmazonSQS.%s\r\n"
                ~ "Content-Type: application/x-amz-json-1.0\r\n%sContent-Length: %d\r\n\r\n%s", op, more, b.length, b);
    }

    /// Ask; the status and the body.
    JSONValue call(string op, JSONValue body_, out int status)
    {
        auto w = kept is null ? new Wire(port) : kept;
        scope (exit) if (kept is null) w.close();
        w.write(request(op, body_, kept is null ? "Connection: close\r\n" : ""));
        return answer(op, w, status);
    }

    /// The next response of `w`.
    JSONValue answer(string op, Wire w, out int status)
    {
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

    // WaitTimeSeconds: an empty queue is waited for, and what comes is there at once
    JSONValue patient(string u, int secs, int visible = 30)
    {
        JSONValue b = ["QueueUrl": u];
        b["WaitTimeSeconds"] = secs;
        b["VisibilityTimeout"] = visible;
        return b;
    }
    string[] had(JSONValue r) { return r["Messages"].array.map!(m => m["Body"].str).array; }
    foreach (i; every ? iota(8).array : [0])
        (int i) {
            jobs ~= {
                auto w = new Sqs(p, rep);
                auto u = w.create(format("conf_patient%d", i));
                auto t = clock;
                rep.want("nothing after 1 s", had(w.ok("ReceiveMessage", patient(u, 1))), string[].init);
                if (clock - t < 0.95 || clock - t > 1.5)
                    rep.fail(format("WaitTimeSeconds 1 took %.2f s", clock - t));
                double sentAt;
                auto sender = runTask(() nothrow {
                    try
                    {
                        sleep(300.msecs);
                        sentAt = clock;
                        (new Sqs(p, rep)).send(u, "at last");
                    }
                    catch (Exception x)
                        rep.fail("a sender: " ~ x.msg);
                });
                rep.want("it came while it was waited for", had(w.ok("ReceiveMessage", patient(u, 10, 1))), ["at last"]);
                if (clock - sentAt > 0.08)
                    rep.fail(format("it was there %.0f ms after it was sent", (clock - sentAt) * 1000));
                sender.join();
                // a client that hangs up while it waits gets nothing: the next one does, at once
                sleep(2500.msecs); // (it is back: its second is over)
                rep.want("back", bodies(w.receive(u, 600)), ["at last"]);
                auto x = new Wire(p);
                x.write(Sqs.request("ReceiveMessage", patient(u, 10, 600)));
                sleep(50.msecs);
                x.close();
                sleep(50.msecs);
                w.send(u, "for the other");
                sleep(150.msecs);
                rep.want("not taken by who is gone", bodies(w.receive(u)), ["for the other"]);
            };
        }(i);
    jobs ~= {
        int st;
        auto w = new Sqs(p, rep);
        auto u = w.create("conf_impatient");
        w.call("ReceiveMessage", patient(u, 21), st);
        rep.want("WaitTimeSeconds 21", st, 400);
        // the group of a FIFO queue is free again once its message is deleted
        auto f = w.create("conf_wait.fifo", ["FifoQueue": "true"]);
        foreach (k; 0 .. 2)
            w.send(f, format("f%d", k), JSONValue(["MessageGroupId": "g", "MessageDeduplicationId": format("w%d", k)]));
        auto one = w.receive(f, 600);
        rep.want("one of the group", bodies(one), ["f0"]);
        runTask(() nothrow {
            try
            {
                sleep(200.msecs);
                (new Sqs(p, rep)).remove(f, one[0]);
            }
            catch (Exception x)
                rep.fail("a deleter: " ~ x.msg);
        });
        rep.want("the next of the group, waited for", had(w.ok("ReceiveMessage", patient(f, 5))), ["f1"]);
    };

    // the attributes of a queue are in force, and a message's time can be changed
    string[string] attributes(Sqs w, string u, string[] names)
    {
        JSONValue b = ["QueueUrl": u];
        b["AttributeNames"] = names;
        string[string] r;
        foreach (k, v; w.ok("GetQueueAttributes", b)["Attributes"].object)
            r[k] = v.str;
        return r;
    }
    JSONValue change(string u, JSONValue m, int secs)
    {
        JSONValue b = ["QueueUrl": u, "ReceiptHandle": m["ReceiptHandle"].str];
        b["VisibilityTimeout"] = secs;
        return b;
    }
    jobs ~= {
        auto w = new Sqs(p, rep);
        auto u = w.create("conf_visible_by_default", ["VisibilityTimeout": "2"]);
        w.send(u, "mine for 2 s");
        immutable t = clock;
        rep.want("received", bodies(w.receive(u)), ["mine for 2 s"]);
        comes(rep, "VisibilityTimeout of the queue", w, u, "mine for 2 s", t);
    };
    jobs ~= {
        auto w = new Sqs(p, rep);
        auto u = w.create("conf_late_by_default", ["DelaySeconds": "2"]);
        immutable t = clock;
        w.send(u, "all are late");
        rep.want("late", bodies(w.receive(u)), string[].init);
        comes(rep, "DelaySeconds of the queue", w, u, "all are late", t);
    };
    jobs ~= {
        auto w = new Sqs(p, rep);
        auto u = w.create("conf_waits_by_default", ["ReceiveMessageWaitTimeSeconds": "1"]);
        immutable t = clock;
        rep.want("nothing", bodies(w.receive(u)), string[].init);
        if (clock - t < 0.95 || clock - t > 1.5)
            rep.fail(format("ReceiveMessageWaitTimeSeconds 1 took %.2f s", clock - t));
    };
    jobs ~= {
        int st;
        auto w = new Sqs(p, rep);
        w.create("conf_attr_dead");
        immutable policy = `{"deadLetterTargetArn":"arn:aws:sqs:dreads:000000000000:conf_attr_dead","maxReceiveCount":"3"}`;
        auto u = w.create("conf_attr", ["VisibilityTimeout": "7", "RedrivePolicy": policy]);
        rep.want("as it was made", attributes(w, u, ["VisibilityTimeout", "RedrivePolicy", "DelaySeconds"]),
            ["VisibilityTimeout": "7", "RedrivePolicy": policy, "DelaySeconds": "0"]);
        rep.want("made again, the same", w.create("conf_attr", ["VisibilityTimeout": "7", "DelaySeconds": "0"]), u);
        rep.want("made again without a word", w.create("conf_attr"), u);
        JSONValue other = ["QueueName": "conf_attr"];
        other["Attributes"] = ["VisibilityTimeout": "8"];
        w.call("CreateQueue", other, st);
        rep.want("made again, not the same", st, 400);
        void set(string name, string value, int want)
        {
            JSONValue b = ["QueueUrl": u];
            b["Attributes"] = [name: value];
            w.call("SetQueueAttributes", b, st);
            rep.want("SetQueueAttributes " ~ name ~ " " ~ value, st, want);
        }
        set("VisibilityTimeout", "43201", 400);
        set("DelaySeconds", "-1", 400);
        set("Nonsense", "1", 400);
        set("RedrivePolicy", `{"deadLetterTargetArn":"arn:aws:sqs:dreads:000000000000:no_such","maxReceiveCount":"3"}`, 400);
        set("RedrivePolicy", `{"deadLetterTargetArn":"arn:aws:sqs:dreads:000000000000:conf_attr_dead"}`, 400);
        set("MaximumMessageSize", "1024", 200);
        auto all = attributes(w, u, ["All"]);
        foreach (k, v; ["VisibilityTimeout": "7", "MaximumMessageSize": "1024", "ApproximateNumberOfMessages": "0", "ApproximateNumberOfMessagesDelayed": "0"])
            rep.want("of All, " ~ k, all.get(k, "none"), v);
        rep.want("CreatedTimestamp", all.get("CreatedTimestamp", "").length, 10);
        w.call("SendMessage", JSONValue(["QueueUrl": u, "MessageBody": "x".replicate(1025)]), st);
        rep.want("longer than MaximumMessageSize", st, 400);
        w.send(u, "x".replicate(1024));
        w.ok("DeleteQueue", JSONValue(["QueueUrl": u]));
        w.create("conf_attr");
        rep.want("a new one of that name", attributes(w, u, ["VisibilityTimeout"]), ["VisibilityTimeout": "30"]);
    };
    foreach (i; every ? iota(8).array : [0])
        (int i) {
            jobs ~= {
                int st;
                auto w = new Sqs(p, rep);
                auto u = w.create(format("conf_change%d", i));
                w.send(u, "mine");
                auto m = w.receive(u, 1);
                rep.want("received", bodies(m), ["mine"]);
                w.ok("ChangeMessageVisibility", change(u, m[0], 600));
                sleep(2500.msecs);
                rep.want("it is away for longer", bodies(w.receive(u)), string[].init);
                w.ok("ChangeMessageVisibility", change(u, m[0], 0));
                auto again = w.receive(u, 600);
                rep.want("0: it is back at once", bodies(again), ["mine"]);
                w.call("ChangeMessageVisibility", change(u, m[0], 5), st);
                rep.want("the old handle", st, 400);
                w.call("ChangeMessageVisibility", change(u, again[0], 43_201), st);
                rep.want("too long", st, 400);
                JSONValue batch = ["QueueUrl": u];
                auto good = change(u, again[0], 0), bad = change(u, m[0], 0);
                good["Id"] = "good";
                bad["Id"] = "bad";
                batch["Entries"] = JSONValue([good, bad]);
                auto r = w.ok("ChangeMessageVisibilityBatch", batch);
                rep.want("of a batch", [r["Successful"][0]["Id"].str, r["Failed"][0]["Id"].str], ["good", "bad"]);
                again = w.receive(u, 600);
                rep.want("back by the batch", bodies(again), ["mine"]);
                w.remove(u, again[0]);
                w.call("ChangeMessageVisibility", change(u, again[0], 0), st);
                rep.want("of what was deleted", st, 400);
                rep.want("it is not back", bodies(w.receive(u)), string[].init);
            };
        }(i);
    jobs ~= {
        // text is text, whatever a client escapes, and its MD5 is of UTF-8
        auto w = new Sqs(p, rep);
        auto u = w.create("conf_text");
        foreach (x; ["ação", "naïve €", "日本語", "😀 𝄞", "\"\\/\t\n", `"`.replicate(100_000)])
        {
            w.send(u, x);
            auto m = w.receive(u);
            rep.want("text", bodies(m), [x]);
            foreach (y; m)
                w.remove(u, y);
        }
    };
    jobs ~= {
        // a FIFO queue in batches, and deduplication by content
        int st;
        auto w = new Sqs(p, rep);
        auto u = w.create("conf_batch.fifo", ["FifoQueue": "true"]);
        JSONValue entry(string id, string dedup, string group)
        {
            JSONValue x = ["Id": id, "MessageBody": id, "MessageDeduplicationId": dedup];
            if (group.length)
                x["MessageGroupId"] = group;
            return x;
        }
        JSONValue batch = ["QueueUrl": u];
        batch["Entries"] = JSONValue([entry("a", "1", "g1"), entry("b", "1", "g2"), entry("c", "2", "g3"), entry("d", "3", "")]);
        auto r = w.ok("SendMessageBatch", batch);
        rep.want("taken", r["Successful"].array.map!(x => x["Id"].str).array, ["a", "b", "c"]);
        rep.want("no group", r["Failed"].array.map!(x => x["Id"].str).array, ["d"]);
        rep.want("sent twice in a batch, there once", bodies(w.receive(u, 600)), ["a", "c"]);
        auto v = w.create("conf_content.fifo", ["FifoQueue": "true", "ContentBasedDeduplication": "true"]);
        foreach (x; ["same", "same", "other"])
            w.send(v, x, JSONValue(["MessageGroupId": x]));
        rep.want("by content", bodies(w.receive(v, 600)), ["same", "other"]);
        JSONValue not = ["QueueName": "conf_not_fifo"];
        not["Attributes"] = ["FifoQueue": "true"];
        w.call("CreateQueue", not, st);
        rep.want("FifoQueue without .fifo", st, 400);
    };

    // a message has attributes, and says how it fared
    JSONValue asked(string u, string[] names, int visible = 0)
    {
        JSONValue b = ["QueueUrl": u];
        b["AttributeNames"] = ["All"];
        b["MessageAttributeNames"] = names;
        b["VisibilityTimeout"] = visible;
        b["WaitTimeSeconds"] = 5;
        return b;
    }
    jobs ~= {
        int st;
        auto w = new Sqs(p, rep);
        auto u = w.create("conf_message_attr");
        // (the digests are of what the documentation says, made here by hand)
        static string digest(string[3][] some) // name, type, value; a type that begins with B is binary
        {
            static string part(string x)
            {
                immutable n = cast(uint) x.length;
                return cast(string) [cast(char)(n >> 24), cast(char)(n >> 16 & 255), cast(char)(n >> 8 & 255), cast(char)(n & 255)] ~ x;
            }
            return md5(some.map!(x => part(x[0]) ~ part(x[1]) ~ (x[1][0] == 'B' ? "\2" : "\1") ~ part(x[2])).join);
        }
        JSONValue attrs = ["zeta": ["DataType": "String", "StringValue": "ação \"x\" 😀"]];
        attrs["app.n"] = ["DataType": "Number.int", "StringValue": "42"];
        attrs["app.raw"] = ["DataType": "Binary", "BinaryValue": "AAH/"];
        JSONValue m = ["QueueUrl": u, "MessageBody": "with attributes"];
        m["MessageAttributes"] = attrs;
        string[3] n = ["app.n", "Number.int", "42"], raw = ["app.raw", "Binary", "\0\1\xff"], z = ["zeta", "String", "ação \"x\" 😀"];
        immutable t = clock;
        rep.want("digest of the attributes", w.ok("SendMessage", m)["MD5OfMessageAttributes"].str, digest([n, raw, z]));
        JSONValue got(string[] names) { return w.ok("ReceiveMessage", asked(u, names))["Messages"][0]; }
        auto a = got(["All"]);
        rep.want("all the attributes", a["MessageAttributes"], attrs);
        rep.want("their digest", a["MD5OfMessageAttributes"].str, digest([n, raw, z]));
        rep.want("received once", a["Attributes"]["ApproximateReceiveCount"].str, "1");
        auto b = got(["app.*"]);
        rep.want("those that begin with app.", b["MessageAttributes"].object.keys.sort.array, ["app.n", "app.raw"]);
        rep.want("the digest of those", b["MD5OfMessageAttributes"].str, digest([n, raw]));
        rep.want("received twice", b["Attributes"]["ApproximateReceiveCount"].str, "2");
        foreach (k; ["SentTimestamp", "ApproximateFirstReceiveTimestamp"])
            rep.want(k, b["Attributes"][k].str, a["Attributes"][k].str);
        rep.want("none asked for", "MessageAttributes" in got([]), null);
        foreach (bad; [`{"DataType":"String"}`, `{"StringValue":"x"}`, `{"DataType":"Binary","BinaryValue":"*"}`, `"x"`])
        {
            m["MessageAttributes"] = JSONValue(["k": parseJSON(bad)]);
            w.call("SendMessage", m, st);
            rep.want("attribute " ~ bad, st, 400);
        }
    };
    foreach (fifo; [false, true])
        (bool fifo) {
            jobs ~= {
                // received twice, and not deleted: to the dead-letter queue, as it was
                immutable end = fifo ? ".fifo" : "";
                auto w = new Sqs(p, rep);
                string[string] kind = fifo ? ["FifoQueue": "true"] : null;
                auto dead = w.create("conf_dead" ~ end, kind);
                kind["RedrivePolicy"] = format(`{"deadLetterTargetArn":"arn:aws:sqs:dreads:000000000000:conf_dead%s","maxReceiveCount":2}`, end);
                auto u = w.create("conf_poison" ~ end, kind);
                JSONValue more = ["MessageAttributes": ["k": ["DataType": "String", "StringValue": "v"]]];
                if (fifo)
                    more["MessageGroupId"] = "g";
                w.send(u, "poison", more);
                foreach (i; 1 .. 3)
                    rep.want(format("received, %d%s", i, end), had(w.ok("ReceiveMessage", asked(u, [], 0))), ["poison"]);
                auto x = asked(u, []);
                x["WaitTimeSeconds"] = 2;
                rep.want("not a third time" ~ end, had(w.ok("ReceiveMessage", x)), string[].init);
                auto d = w.ok("ReceiveMessage", asked(dead, ["All"], 600));
                rep.want("in the dead-letter queue" ~ end, had(d), ["poison"]);
                rep.want("with its attributes" ~ end, d["Messages"][0]["MessageAttributes"]["k"]["StringValue"].str, "v");
                w.send(u, "next", more); // (its group is free)
                rep.want("the next one" ~ end, had(w.ok("ReceiveMessage", asked(u, [], 600))), ["next"]);
            };
        }(fifo);

    foreach (i; every ? iota(4).array : [0])
        (int i) {
            jobs ~= {
                // many at once on a FIFO queue: each message once, each group in its order; and what is
                // sent by many at once with one id is there once
                enum GROUPS = 6, EACH = 30, WHO = 12;
                auto w = new Sqs(p, rep, true);
                scope (exit) w.cut();
                auto u = w.create(format("conf_crowd%d.fifo", i), ["FifoQueue": "true"]);
                foreach (k; 0 .. GROUPS * EACH)
                    w.send(u, format("%d %d", k % GROUPS, k / GROUPS), JSONValue(["MessageGroupId": format("g%d", k % GROUPS)]));
                string[][GROUPS] came;
                int left = GROUPS * EACH, seen;
                immutable t = clock;
                void delegate()[] who;
                foreach (_; 0 .. WHO)
                    who ~= {
                        auto x = new Sqs(p, rep, true);
                        scope (exit) x.cut();
                        while (left > 0 && clock - t < 8)
                            foreach (m; x.receive(u, 600, 3))
                            {
                                if (++seen % 4 == 0) // it comes back, before the others of its group
                                {
                                    x.ok("ChangeMessageVisibility", change(u, m, 0));
                                    continue;
                                }
                                auto f = m["Body"].str.split(" ");
                                came[f[0].to!int] ~= f[1];
                                left--;
                                x.remove(u, m);
                                if (left % 5 == 0)
                                    x.call("DeleteMessage", JSONValue(["QueueUrl": u, "ReceiptHandle": m["ReceiptHandle"].str]), *new int); // (twice)
                            }
                    };
                together(rep, who);
                foreach (g; 0 .. GROUPS)
                    rep.want(format("group %d, by %d at once", g, WHO), came[g], iota(EACH).map!(k => k.to!string).array);
                string[] ids;
                foreach (n; 0 .. 5)
                {
                    who = null;
                    ids = null;
                    foreach (_; 0 .. WHO)
                        who ~= {
                            JSONValue m = ["QueueUrl": u, "MessageBody": format("one %d", n), "MessageGroupId": format("o%d", n), "MessageDeduplicationId": format("d%d", n)];
                            ids ~= (new Sqs(p, rep)).ok("SendMessage", m)["MessageId"].str;
                        };
                    together(rep, who);
                    rep.want("ids of what was sent once", ids.sort.uniq.walkLength, 1);
                }
                rep.want("sent by many at once", w.ok("GetQueueAttributes", JSONValue(["QueueUrl": u]))["Attributes"]["ApproximateNumberOfMessages"].str, "5");
            };
        }(i);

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

    // one connection for many requests: what clients keep open for the next one
    {
        auto w = new Wire(p);
        scope (exit) w.close();
        string send(string text) { return Sqs.request("SendMessage", JSONValue(["QueueUrl": url, "MessageBody": text])); }
        void sent1(string what, string text)
        {
            int st;
            auto a = c.answer(what, w, st);
            rep.want(what, format("%d %s", st, a["MD5OfMessageBody"].str), "200 " ~ md5(text));
        }
        w.write(send("k1"));
        sent1("a first request", "k1");
        w.write(send("k2") ~ send("k3"));
        sent1("two at once, the first", "k2");
        sent1("two at once, the second", "k3");
        immutable part = send("k4"), big = 'b'.repeat(100_000).array.idup;
        foreach (i, at; [0, 20, part.length - 30, part.length - 3])
        {
            w.write(part[at .. i == 3 ? $ : [20, part.length - 30, part.length - 3][i]]);
            sleep(30.msecs);
        }
        sent1("in pieces", "k4");
        w.write(send(big) ~ send("k5"));
        sent1("a big one", big);
        sent1("what came with the end of a big one", "k5");
        w.write(Sqs.request("GetQueueUrl", JSONValue(["QueueName": "nobody"])));
        int st;
        c.answer("GetQueueUrl", w, st);
        rep.want("an error", st, 400);
        w.write(Sqs.request("ListQueues", JSONValue(string[string].init), "Connection: close\r\n"));
        c.answer("ListQueues", w, st);
        rep.want("after an error", st, 200);
        bool over;
        try
            w.take(1);
        catch (Gone)
            over = true;
        rep.want("closed when the client asks for it", over, true);
        rep.want("all of them came once", c.drain(url, 6).sort.array, [big, "k1", "k2", "k3", "k4", "k5"]);
        auto x = new Wire(p); // a body of unknown length: what follows must not be taken for a request
        scope (exit) x.close();
        x.write("POST / HTTP/1.1\r\nX-Amz-Target: AmazonSQS.ListQueues\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n");
        c.answer("chunked", x, st);
        rep.want("a chunked body", st, 411);
    }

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

private import std.range : drop, repeat;
