/// The dashboard tells what there is in AMQP, MQTT, Kafka and SQS: queues with what waits, comes and
/// goes, exchanges, bindings, who is connected and what they hold, sessions, topics, groups; and shows
/// messages without taking them. [MODE,...]
module checks.dash_skins;

import lib, modes;
import amqp;
import amqp10 : Receiver;
import checks.dash_shards : posted;
import kafka : Kafka, str;
import mqtt : How, Mqtt;
import sqs : sqs;
import std.json : JSONType, JSONValue, parseJSON;
import wire : be;

private JSONValue view(ushort port, string[] what...)
{
    return posted(port, "/api/skin", what.join('\0')).parseJSON;
}

/// The row whose name it is.
private JSONValue row(JSONValue rows, string name, string field = "name")
{
    foreach (r; rows.array)
        if (r[field].str == name)
            return r;
    throw new Exception(format("no %s in %s", name, rows));
}

/// Its fields, as `a=1 b=x`; what is not there as `a=-`.
private string tell(JSONValue r, string fields)
{
    return fields.split(" ").map!((f) {
        auto v = f in r.object;
        return f ~ "=" ~ (v is null ? "-" : v.type == JSONType.string ? v.str : v.toString);
    }).join(" ");
}

int run(Env e)
{
    bool bad;
    foreach (i, mode_; e.args.length ? e.args[0].split(",") : PLAIN ~ (e.bin.threaded ? ["T4"] : []))
    {
        auto sub = e;
        immutable base = cast(ushort)(e.port + 10 * i); // the dashboard is on the next one
        sub.port = base;
        sub.args = [mode_];
        string at(int n) { return (base + n).to!string; }
        ushort on(int n) { return cast(ushort)(base + n); }

        bad |= each(sub, "dash_skins", [mode_], (Report rep, string mode, ushort port, Server srv) {
            check(rep, port, on(2), on(3), on(4), on(5), mode[0] != 'T');
        }, ["--dashboard", "yes", "--dashboard-interval", "100", "--amqp-port", at(2)] ~ (mode_[0] == 'T' ? [] // (AMQP is all there is)
            : ["--mqtt-port", at(3), "--kafka-port", at(4), "--kafka-host", "127.0.0.1", "--sqs-port", at(5)])) != 0;
    }
    return bad;
}

private void check(Report rep, ushort port, ushort am, ushort mq, ushort ka, ushort sq, bool others)
{
    // AMQP
    auto c = new Amqp(am);
    c.confirms;
    c.queue("jobs", Decl(args: ["x-message-ttl": Val(3_600_000)]));
    c.queue("rank", Decl(durable: false, args: ["x-max-priority": Val(5)]));
    c.exchange("news", "topic");
    c.bind("jobs", "news", "a.#");
    foreach (i; 0 .. 5)
        c.publish("news", "a.b", format("m%d", i));
    c.publish("", "jobs", "\x00\xFF\"");
    c.publish("", "rank", "low", Props(1));
    c.publish("", "rank", "high", Props(5));
    auto taker = new Amqp(am);
    taker.consume("jobs", 2);
    rep.want("two are delivered", taker.expect(2), true);
    auto link = new Receiver(am, "rank", 1);

    JSONValue v, q, o;
    long[string] held;
    long[2][string] flow;
    size_t conns;
    void look()
    {
        v = view(port, "amqp");
        held = null;
        flow = null;
        conns = 0;
        foreach (t; v["threads"].array)
        {
            conns += t["amqp"]["count"].integer;
            foreach (n, k; t["amqp"]["unacked"].object)
                held[n] += k.integer;
            foreach (n, k; t["amqp"]["flows"].object)
                foreach (i; 0 .. 2)
                    flow.require(n)[i] += k[i].integer;
        }
    }

    string line(string name)
    {
        foreach (i, r; v["known"]["amqp"]["queues"].array)
            if (r["name"].str == name)
                return tell(r, "durable consumers ttl priorities") ~ " " ~ format("ready=%s flow=%s", v["ready"].array[i], flow.get(name, [0, 0]));
        return "none";
    }

    eventually({ look; return held.get("jobs", 0) == 2 && held.get("rank", 0) == 1 && line("rank").canFind("ready=1"); }, 5.seconds);
    rep.want("jobs", line("jobs"), "durable=true consumers=1 ttl=3600000 priorities=- ready=4 flow=[6, 2]");
    rep.want("rank", line("rank"), "durable=false consumers=1 ttl=- priorities=5 ready=1 flow=[2, 1]");
    rep.want("held", format("%d %d", held.get("jobs", 0), held.get("rank", 0)), "2 1");
    rep.want("connections", conns, 3);
    rep.want("exchange", row(v["known"]["amqp"]["exchanges"], "news").tell("type"), "type=topic");
    rep.want("binding", row(v["known"]["amqp"]["bindings"], "news", "from").tell("to key exchange"), "to=jobs key=a.# exchange=false");
    auto m = view(port, "amqp", "peek", "jobs", "0")["messages"].array;
    rep.want("its messages", m.map!(x => tell(x, "exchange key body hex")).join(", "),
            "exchange=news key=a.b body=m2 hex=-, exchange=news key=a.b body=m3 hex=-, exchange=news key=a.b body=m4 hex=-, exchange= key=jobs body=00ff22 hex=true");
    m = view(port, "amqp", "peek", "rank", "5")["messages"].array;
    rep.want("those with priority", m.map!(x => tell(x, "priority body")).join(", "), "priority=1 body=low");
    look;
    rep.want("nothing was taken", line("jobs"), "durable=true consumers=1 ttl=3600000 priorities=- ready=4 flow=[6, 2]");

    // one connection consumes and sends: what is counted is of the queue, whatever came in after its name
    auto both = new Amqp(am);
    both.confirms;
    both.queue("both");
    both.consume("both", 100);
    foreach (i; 0 .. 20)
        both.publish("", "both", "Z".replicate(1 + i * 7));
    rep.want("twenty are delivered", both.expect(20), true);
    eventually({ look; return flow.get("both", [0, 0]) == [20, 20]; }, 3.seconds);
    rep.want("counted for", flow.keys.sort.map!(n => format("%(%s%)=%s", [n], flow[n])).join(" "), `"both"=[20, 20] "jobs"=[6, 2] "rank"=[2, 1]`);
    both.cut;

    // more queues and priorities than are asked about in one trip: to each its own
    auto lots = new Amqp(am);
    lots.confirms;
    string counts;
    foreach (i; 0 .. 90)
    {
        immutable name = format("lot%02d", i), deep = i % 30 == 7;
        lots.queue(name, deep ? Decl(args: ["x-max-priority": Val(255)]) : Decl.init);
        immutable n = deep ? 5 : i % 4;
        foreach (j; 0 .. n)
            lots.publish("", name, "x", Props(priority: deep ? cast(ubyte)(j * 60) : ubyte(0)));
        counts ~= format("%s=%d ", name, n);
    }
    string told()
    {
        look;
        string t;
        foreach (i; 0 .. 90)
            t ~= format("lot%02d=%s ", i, line(format("lot%02d", i)).findSplitAfter("ready=")[1].until(" "));
        return t;
    }
    eventually({ return told == counts; }, 5.seconds);
    rep.want("many queues", told, counts);
    lots.cut;

    link.cut; // (kept until here, or its connection would be closed)
    taker.cut;

    if (!others)
        return;
    // MQTT
    auto here = new Mqtt(mq, "here").sub("t/#", 1).sub("u/+", 0);
    How kept = {keep: 3600};
    auto away = new Mqtt(mq, "away", kept).sub("t/x", 1);
    away.cut;
    here.pub("t/kept", "last \"word\"", 1, true);
    JSONValue[string] ses;
    bool sessions()
    {
        v = view(port, "mqtt");
        ses = null;
        foreach (t; v["threads"].array)
            foreach (s; t["mqtt"]["sessions"].array)
                ses[s["name"].str] = s;
        // (each thread tells at its own time: one may have told between the two SUBSCRIBEs)
        return "here" in ses && "away" in ses && ses["here"]["filterCount"].integer == 2 && ses["away"]["away"].boolean && v["known"]["mqtt"]["count"].integer == 1;
    }

    eventually(&sessions, 5.seconds);
    rep.want("sessions", ses.length, 2);
    rep.want("one that is here", ses["here"].tell("away filterCount filters"), `away=false filterCount=2 filters=["t\/#","u\/+"]`);
    rep.want("one that is away", ses["away"].tell("away filterCount"), "away=true filterCount=1");
    rep.want("retained", row(v["known"]["mqtt"]["retained"], "t/kept", "topic").tell("qos size body"), `qos=1 size=11 body=last "word"`);

    // Kafka
    auto k = new Kafka(ka);
    k.create("logs");
    foreach (i; 0 .. 60)
        k.produce("logs", 0, format("r%d", i));
    k.call(8, 2, str("readers") ~ be(-1, 4) ~ str("") ~ be(-1, 8) ~ be(1, 4) ~ str("logs") ~ be(1, 4) ~ be(0, 4) ~ be(42, 8) ~ str("")); // OffsetCommit
    v = view(port, "kafka");
    rep.want("group", row(v["groups"], "readers")["offsets"].tell("logs/0"), "logs/0=42");
    rep.want("partition", row(v["topics"], "logs")["parts"].array[0].tell("start end"), "start=0 end=60");
    m = view(port, "kafka", "peek", "logs", "0")["messages"].array;
    rep.want("the newest records", format("%d: %s .. %s", m.length, m[0].tell("offset body"), m[$ - 1].tell("offset body")),
            "50: offset=59 body=r59 .. offset=10 body=r10");

    // SQS
    sqs(sq, "CreateQueue", `{"QueueName":"mail","Attributes":{"VisibilityTimeout":"600"}}`.parseJSON);
    foreach (i; 0 .. 3)
        sqs(sq, "SendMessage", format(`{"QueueUrl":"mail","MessageBody":"b%d"}`, i).parseJSON);
    sqs(sq, "ReceiveMessage", `{"QueueUrl":"mail"}`.parseJSON);
    v = view(port, "sqs");
    q = row(v["queues"], "mail");
    rep.want("queue", q.tell("ready flying delayed") ~ " " ~ q["attributes"].tell("VisibilityTimeout"), "ready=2 flying=1 delayed=0 VisibilityTimeout=600");
    long[2] sent;
    eventually({
        sent = 0;
        foreach (t; view(port, "sqs")["threads"].array)
            if (auto f = "mail" in t["sqs"].object)
                foreach (i; 0 .. 2)
                    sent[i] += (*f)[i].integer;
        return sent == [3, 1];
    }, 5.seconds);
    rep.want("... in and out", sent, [3, 1]);
    m = view(port, "sqs", "peek", "mail")["messages"].array;
    rep.want("its messages", m.map!(x => tell(x, "body times")).join(", "), "body=b1 times=0, body=b2 times=0");
    here.cut;
}
