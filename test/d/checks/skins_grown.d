/// What the brokers hold is there when the server starts again with another number of shards, or with threads,
/// after a kill -9: AMQP's queues, exchanges and bindings, MQTT's sessions with what waits for them and what is
/// retained, the queues of SQS, the topics and offsets of Kafka. And it goes on working. With the append only
/// file and with raft (one node). [FROM-TO ...], each as "aof:1-4" or "raft:1-T4"
module checks.skins_grown;

import lib, amqp, kafkav2, mqtt, sqs;
import core.sys.posix.signal : SIGKILL;
import std.json : JSONValue;

private enum N = 16; // of each kind, so that every shard has some
private enum EACH = 5; // messages

int run(Env e)
{
    int bad;
    foreach (i, x; e.args.length ? e.args : ["aof:1-4", "aof:4-1", "aof:4-T4", "aof:T4-3", "raft:1-4", "raft:4-1", "raft:1-T4", "raft:T4-3", "raft:3-4"])
    {
        auto rep = new Report;
        try
            one(e, x.split(":")[0] == "raft", x.split(":")[1].split("-"), cast(ushort)(e.port + i % 4 * 20), rep);
        catch (Exception why)
            rep.fail(why.msg);
        bad |= rep.end(x);
    }
    return bad;
}

private string n(string what, size_t i) { return format("%s%d", what, i); }

private void one(Env e, bool raft, string[] modes, ushort port, Report rep)
{
    immutable am = cast(ushort)(port + 1), mq = cast(ushort)(port + 2), ka = cast(ushort)(port + 3), sq = cast(ushort)(port + 4);
    auto common = ["--amqp-port", am.to!string, "--mqtt-port", mq.to!string, "--kafka-port", ka.to!string, "--sqs-port", sq.to!string,
        "--mqtt-durable-queue", "yes"] ~ (raft ? ["--raft-node-id", "1", "--raft-port", (port + 10).to!string, "--raft-peers",
            format("1@127.0.0.1:%d", port + 10), "--raft-election-timeout", "20"] : ["--appendonly", "yes", "--appendfsync", "always"]);
    auto s = new Server(e.bin, e.dir ~ format("/grown-%s-%d", raft, port), port);
    scope (exit) s.stop;
    void start(size_t k)
    {
        s.opts = modeOf(modes[k], 0) ~ common;
        s.start(k == 0).up;
        rep.want("it takes writes", eventually(() => ask(port, q("SET", "up", 1))[0] == "OK", 10.seconds), true);
    }

    start(0);
    int parts = fill(am, mq, ka, sq, rep);
    sleep(400.msecs); // (what waits for an MQTT client is written ten times a second)
    s.stop(SIGKILL);
    start(1);
    void part(string what, void delegate() f)
    {
        try
            f();
        catch (Exception why)
            rep.fail(what ~ ": " ~ why.msg);
    }

    part("AMQP", { amqpHas(am, rep); });
    part("MQTT", { mqttHas(mq, rep); });
    part("SQS", { sqsHas(sq, rep); });
    part("Kafka", { kafkaHas(ka, parts, rep); });
}

private How kept() { How h = {keep: 600}; return h; }

private JSONValue fifo(string name) { return JSONValue(["QueueName": JSONValue(name), "Attributes": JSONValue(["FifoQueue": "true"])]); }

private JSONValue url(ushort port, string name) { return sqs.sqs(port, "GetQueueUrl", JSONValue(["QueueName": name]))["QueueUrl"]; }

private int fill(ushort am, ushort mq, ushort ka, ushort sq, Report rep)
{
    auto a = new Amqp(am);
    a.confirms;
    a.exchange("topics", "topic");
    a.exchange("inner", "fanout");
    a.bindExchange("inner", "topics", "all.#");
    foreach (i; 0 .. N)
    {
        Decl d;
        if (i % 4 == 1)
            d.args = ["x-max-priority": Val(5)];
        if (i % 4 == 2)
            d.args = ["x-dead-letter-exchange": Val(""), "x-dead-letter-routing-key": Val("dead")];
        a.queue(n("q", i), d);
        a.bind(n("q", i), "topics", n("k", i) ~ ".*");
        a.bind(n("q", i), "inner");
        foreach (j; 0 .. EACH)
            rep.want("AMQP publishes", a.publish("topics", n("k", i) ~ ".x", format("%d-%d", i, j)), "ok");
        amqp.Msg m;
        rep.want("AMQP gives one", a.get(n("q", i), m), true);
        a.ack(m.tag);
    }
    a.queue("dead");
    a.queue("gone");
    a.remove("gone");
    a.sync;
    a.bye;

    foreach (i; 0 .. N)
    {
        auto c = new Mqtt(mq, n("c", i), kept);
        c.sub(n("m/", i) ~ "/#", 1).sub("every", 2);
        c.drop;
    }
    auto p = new Mqtt(mq, "pub");
    foreach (i; 0 .. N)
    {
        foreach (j; 0 .. EACH)
            p.pub(n("m/", i) ~ "/t", format("%d-%d", i, j));
        p.pub(n("keep/", i), n("kept", i), 1, true);
    }
    p.pub("keep/0", "", 1, true); // (that one is no more)
    p.bye;

    foreach (i; 0 .. N)
    {
        immutable name = n("s", i) ~ (i % 2 ? ".fifo" : "");
        auto u = sqs.sqs(sq, "CreateQueue", i % 2 ? fifo(name) : JSONValue(["QueueName": name]))["QueueUrl"];
        foreach (j; 0 .. EACH)
        {
            auto m = JSONValue(["QueueUrl": u, "MessageBody": JSONValue(format("%d-%d", i, j))]);
            if (i % 2)
                m["MessageGroupId"] = "g", m["MessageDeduplicationId"] = n("d", j);
            rep.want("SQS takes it", "MessageId" in sqs.sqs(sq, "SendMessage", m) ? true : false, true);
        }
        auto r = sqs.sqs(sq, "ReceiveMessage", JSONValue(["QueueUrl": u, "MaxNumberOfMessages": JSONValue(1)]))["Messages"].array;
        cast(void) sqs.sqs(sq, "DeleteMessage", JSONValue(["QueueUrl": u, "ReceiptHandle": r[0]["ReceiptHandle"]]));
    }

    auto k = new Kafka(ka);
    int parts;
    foreach (i; 0 .. N)
    {
        parts = cast(int) k.partitions(n("t", i));
        foreach (x; 0 .. parts)
        {
            rep.want("Kafka: the first offset", k.produce(n("t", i), x, iota(EACH).map!(j => format("%d-%d-%d", i, x, j)).array), 0);
            k.commit(n("g", i), n("t", i), x, x + 1); // (up to v0.13.17: no such topic, it had been asked for in the old form)
        }
    }
    k.close;
    return parts;
}

private string[] left(size_t i) { return iota(1, EACH).map!(j => format("%d-%d", i, j)).array; }

private void amqpHas(ushort port, Report rep)
{
    auto a = new Amqp(port);
    rep.want("a queue that was removed", a.has("gone"), false);
    a.confirms; // (the question closed the channel)
    foreach (i; 0 .. N)
        rep.want(n("AMQP queue ", i), a.drain(n("q", i)).map!(m => m.body_).array, left(i));
    foreach (i; 0 .. N)
        rep.want("AMQP routes", a.publish("topics", n("k", i) ~ ".y", "new"), "ok");
    rep.want("AMQP routes to all", a.publish("topics", "all.x", "inner"), "ok");
    rep.want("AMQP routes to nobody", a.publish("topics", "nobody", "x"), "returned");
    foreach (i; 0 .. N)
    {
        amqp.Msg m;
        rep.want(n("AMQP new in ", i), a.get(n("q", i), m) ? m.body_ : "", "new");
        a.nack(m.tag, false);
        rep.want(n("AMQP by the exchange behind in ", i), a.drain(n("q", i)).map!(m => m.body_).array, ["inner"]);
    }
    a.sync;
    rep.want("AMQP dead letters", eventually(() => a.queue("dead") == N / 4, 3.seconds), true);
    a.bye;
}

private void mqttHas(ushort port, Report rep)
{
    auto p = new Mqtt(port, "pub2");
    foreach (i; 0 .. N)
    {
        auto c = new Mqtt(port, n("c", i), kept);
        rep.want(n("MQTT session ", i), c.present, true);
        immutable all = EACH + i; // (and what those before it were sent, below)
        cast(void) c.expect(all, 3.seconds);
        rep.want(n("MQTT waited for ", i), c.got.map!(m => m.payload).array, iota(EACH).map!(j => format("%d-%d", i, j)).array ~ "both".repeat(i).array);
        p.pub(n("m/", i) ~ "/u", "new");
        p.pub("every", "both", 2);
        cast(void) c.expect(all + 2, 3.seconds);
        rep.want(n("MQTT new for ", i), c.got[min($, all) .. $].map!(m => m.payload).array, ["new", "both"]);
        c.bye(true);
    }
    auto c = new Mqtt(port, "late");
    c.sub("keep/#", 1);
    cast(void) c.expect(N - 1, 3.seconds);
    c.waitFor(() => false, 100.msecs);
    rep.want("MQTT retained", c.got.map!(m => m.payload).array.sort.array, iota(1, N).map!(i => n("kept", i)).array.sort.array);
    c.bye;
    p.bye;
}

private void sqsHas(ushort port, Report rep)
{
    foreach (i; 0 .. N)
    {
        auto u = url(port, n("s", i) ~ (i % 2 ? ".fifo" : ""));
        string[] got;
        for (;;)
        {
            auto r = sqs.sqs(port, "ReceiveMessage", JSONValue(["QueueUrl": u, "MaxNumberOfMessages": JSONValue(10)]));
            if ("Messages" !in r || !r["Messages"].array.length)
                break;
            foreach (m; r["Messages"].array)
            {
                got ~= m["Body"].str;
                cast(void) sqs.sqs(port, "DeleteMessage", JSONValue(["QueueUrl": u, "ReceiptHandle": m["ReceiptHandle"]]));
            }
        }
        rep.want(n("SQS queue ", i), got, left(i));
        if (i % 2) // (sent once more within five minutes: it is the same one)
        {
            cast(void) sqs.sqs(port, "SendMessage", JSONValue(["QueueUrl": u, "MessageBody": JSONValue("again"), "MessageGroupId": JSONValue("g"), "MessageDeduplicationId": JSONValue("d0")]));
            auto r = sqs.sqs(port, "ReceiveMessage", JSONValue(["QueueUrl": u]));
            rep.want(n("SQS a message sent twice, queue ", i), "Messages" in r && r["Messages"].array.length, false);
        }
    }
    rep.want("SQS queues", sqs.sqs(port, "ListQueues", JSONValue.emptyObject)["QueueUrls"].array.length, N);
}

private void kafkaHas(ushort port, int parts, Report rep)
{
    auto k = new Kafka(port);
    foreach (i; 0 .. N)
    {
        rep.want(n("Kafka partitions of ", i), k.partitions(n("t", i)), parts);
        foreach (x; 0 .. parts)
        {
            auto had = iota(EACH).map!(j => format("%d-%d-%d", i, x, j)).array;
            rep.want(format("Kafka topic %d partition %d", i, x), k.fetch(n("t", i), x, 0).values, had);
            rep.want(format("Kafka offset of the group, %d/%d", i, x), k.committed(n("g", i), n("t", i), x), x + 1);
            rep.want(format("Kafka goes on, %d/%d", i, x), k.produce(n("t", i), x, ["new"]), EACH);
        }
    }
    k.close;
}
