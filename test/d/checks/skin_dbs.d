/// What the other protocols keep is out of reach of RESP: databases 17 (AMQP), 18 (MQTT), 19 (SQS) and 20 (Kafka)
/// are known by these numbers, no command goes there, and none of what a RESP client may do to all it has
/// touches them. It is there after a restart too, and where the old numbers are still given (16, 17, 18).
/// What an older version kept in database 0 leaves it at start, also if it is killed right after.
/// [MODE,...] [BINARY that writes first]
module checks.skin_dbs;

import lib, raw, threads;
import amqp : Amqp, Decl;
import checks.sqs_conformance : Sqs;
import kafka : Kafka;
import mqtt : Mqtt;
import raw : spread;
import vibe.core.core : runTask;
import std.range : take;
import std.json;

private enum N = 20;

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : e.withThreads("1", "4"))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i);
        ushort at(int k) { return cast(ushort)(port + 10 + k); }
        auto opts = spread(mode) ~ ["--appendonly", "yes", "--notify-keyspace-events", "KEA", "--amqp-port", at(0).to!string, "--mqtt-port",
            at(1).to!string, "--sqs-port", at(2).to!string, "--kafka-port", at(3).to!string];
        auto s = new Server(e.args.length > 1 ? e.args[1] : e.bin, format("%s/skindbs%s", e.dir, mode), port, opts);
        scope (exit) s.stop();
        s.start(true).up;

        string[] seen; // by a client that listens to all there is
        bool over;
        auto ear = new Client(port);
        ear.send(q("PSUBSCRIBE", "*").join);
        auto listens = runTask(() nothrow {
            try
                while (!over)
                    seen ~= ear.read.toString;
            catch (Exception)
            {
            }
        });
        sleep(50.msecs);
        string url;
        void write()
        {
            auto a = new Amqp(at(0));
            a.queue("skin", Decl(durable: true));
            a.confirms;
            auto m = new Mqtt(at(1), "skin");
            auto c = new Sqs(at(2), rep, true);
            url = c.create("skin", null);
            auto k = Kafka.leader(at(3), "skin");
            foreach (n; 0 .. N)
            {
                a.publish("", "skin", n.to!string);
                m.pub(format("skin/%d", n), n.to!string, 1, true);
                c.send(url, n.to!string, JSONValue((JSONValue[string]).init));
                k.produce("skin", 0, n.to!string);
            }
            a.cut();
            m.bye();
            c.cut();
            k.close();
        }
        write();
        // What is there, by protocol. With `take` the messages of AMQP are gone after it.
        void all(string when, bool take = false)
        {
            auto want = iota(N).map!(n => n.to!string).array;
            auto a = new Amqp(at(0));
            rep.want(when ~ ": AMQP", a.queue("skin", Decl(durable: true)), N);
            if (take)
                rep.want(when ~ ": AMQP, in order", a.drain("skin").map!(m => m.body_).array, want);
            a.cut();
            auto m = new Mqtt(at(1), "skin2");
            m.sub("skin/#", 1);
            m.expect(N, 5.seconds);
            rep.want(when ~ ": MQTT", m.got.length, N);
            m.drop();
            auto k = Kafka.leader(at(3), "skin");
            rep.want(when ~ ": Kafka", k.drain("skin", 0).length, N);
            k.close();
            auto c = new Sqs(at(2), rep, true);
            rep.want(when ~ ": SQS", c.ok("GetQueueAttributes", JSONValue(["QueueUrl": url]))["Attributes"]["ApproximateNumberOfMessages"].str, N.to!string);
            c.cut();
        }

        all("written");
        s.stop(15);
        s.bin = e.bin;
        s.start.up;
        all("after a restart");
        auto shown = ask(port, q("INFO", "keyspace"))[0].toString;
        foreach (d; 0 .. 40)
            rep.want(format("INFO shows db%d", d), shown.canFind(format("db%d:", d)), d >= 17 && d <= 20);

        // no way there
        string[] errs;
        ask(port, q("SET", "mine", "1"));
        foreach (d; [16, 17, 18, 19, 20, 21, -1])
            foreach (cmd; [q("SELECT", d), q("MOVE", "mine", d), q("COPY", "mine", "x", "DB", d), q("SWAPDB", 0, d), q("SWAPDB", d, 0),
                    q("EVAL", format("return redis.call('SELECT', %d)", d), 0)])
            {
                auto got = ask(port, cmd)[0].toString;
                if (!got.startsWith("-") && !got.canFind("ERR"))
                    errs ~= format("%s: %s", cmd, got);
            }
        rep.want("commands that go there", errs, (string[]).init);
        foreach (d; 0 .. 16)
        {
            auto got = ask(port, q("SELECT", d), q("KEYS", "*"), q("SCAN", 0, "COUNT", 1000), q("DBSIZE"));
            rep.want(format("db %d has", d), got[3], d ? ":0" : ":1");
        }
        ask(port, q("FLUSHALL"), q("FLUSHDB"), q("SWAPDB", 0, 1), q("FLUSHALL", "ASYNC"));
        ask(port, q("EVAL", "return redis.call('FLUSHALL')", 0));
        all("after FLUSHALL");
        s.stop(9);
        foreach (o; ["--amqp-db", "16", "--mqtt-db", "17", "--kafka-db", "18"])
            s.opts ~= o;
        s.start.up;
        all("with the old numbers", true);
        over = true;

        // all of it in database 0, as it was once
        s.stop;
        string[] zero;
        foreach (k; ["amqp", "mqtt", "sqs", "kafka"])
            zero ~= ["--" ~ k ~ "-db", "0"];
        s.opts = ["--test-skins-in-reach", "yes"] ~ opts ~ zero;
        s.start(true).up;
        write();
        ask(port, q("SET", "amq.q.mine", "1"), q("RPUSH", "amq.q.list", "not of a broker"), q("SET", "user", "1"));
        rep.want("among those of RESP", ["amq.q.skin", "kafka.t.skin.0", "mqtt.retained.skin/1", "sqs.queues"]
                .map!(x => ask(port, q("EXISTS", x))[0].toString).array, [":1", ":1", ":1", ":1"]);
        s.stop(15);
        s.opts = opts ~ zero;
        s.start.up;
        rep.want("left in database 0", ask(port, q("KEYS", "*"))[0].toString, "[user]");
        s.stop(9);
        s.opts = opts;
        s.start.up;
        rep.want("and stays so", ask(port, q("KEYS", "*"))[0].toString, "[user]");
        all("taken from database 0", true);
        ear.close();
        rep.want("events that a RESP client gets", seen.filter!(x => x.canFind("key") && x.canFind("@")).take(5).array, (string[]).init);
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
