/// Who may do what to which queue, exchange, topic: the same matrix (proof/acl) for every protocol. Users with one right
/// each do every operation to things they may and may not touch, and each answer is the one the matrix gives.
module checks.skin_rights;

import lib, modes, state;
import std.exception : enforce;
import vibe.core.core : sleep;
import amqp;
import amqp10 : Manager, Receiver, Sender;
import kafka : Kafka;
import mqtt : How, Mqtt;

private struct Set
{
    string[] may; // of: put take read make drop look
    string names; // what the names begin with
}

private struct Who
{
    string name;
    Set[] sets;
}

private enum WHO = [Who("putter", [Set(["put"], "mine")]), Who("taker", [Set(["take"], "mine")]), Who("reader", [Set(["read"], "mine")]),
    Who("maker", [Set(["make"], "mine")]), Who("dropper", [Set(["drop"], "mine")]), Who("looker", [Set(["look"], "mine")]),
    Who("nobody", [Set([], "mine")]), Who("owner", [Set(["put", "take", "read", "make", "drop", "look"], "mine")]),
    // what one set gives does not go with the names of another
    Who("twofold", [Set(["put", "read"], "mine"), Set(["take", "make", "look", "drop"], "other")])];

private enum COMMAND = ["put": "+rpush", "take": "+lpop", "read": "+xread", "make": "+hset", "drop": "+del", "look": "+exists"];

private struct Need
{
    string right, name;
}

private bool allowed(Who w, Need[] needs...)
{
    return needs.all!(n => w.sets.any!(s => s.may.canFind(n.right) && n.name.startsWith(s.names)));
}

int run(Env e)
{
    bool bad;
    foreach (i, mode_; e.args.length ? e.args[0].split(",") : PLAIN ~ (e.bin.threaded ? ["T4"] : []))
    {
        auto sub = e;
        immutable base = cast(ushort)(e.port + 10 * i);
        sub.port = base;
        sub.args = [mode_];
        string at(int n) { return (base + n).to!string; }

        bad |= each(sub, "skin_rights", [mode_], (Report rep, string mode, ushort port, Server srv) {
            string step;
            scope (failure)
                rep.fail("while: " ~ step);
            auto root = new Client(port, 20.seconds);
            foreach (w; WHO)
            {
                string[] rules = ["ACL", "SETUSER", w.name, "on", ">p"];
                foreach (i, s; w.sets)
                {
                    const r = s.may.map!(m => COMMAND[m]).array ~ ("~" ~ s.names ~ "*");
                    rules ~= i ? ["(" ~ r.join(" ") ~ ")"] : r;
                }
                rep.want("user " ~ w.name, root(rules).toString, "OK");
            }
            rep.want("root", root("ACL", "SETUSER", "root", "on", ">p", "+@all", "~*", "&*").toString, "OK");
            immutable am = cast(ushort)(port + 1), mq = cast(ushort)(port + 2), ka = cast(ushort)(port + 3);
            auto boss = new Amqp(am, 15.seconds, "root", "p");
            boss.confirms;
            int done, refused;

            void judge(Who w, string what, bool well, Need[] needs...)
            {
                done++;
                refused += !well;
                if (well != allowed(w, needs))
                    rep.fail(format("%s: %s %s: %s", w.name, what, needs.map!(n => n.right ~ " " ~ n.name), well ? "done" : "refused"));
            }

            foreach (x; ["minex", "otherx", "minex2", "otherx2"])
                boss.exchange(x, "fanout");
            foreach (w; WHO)
            {
                auto c = new Amqp(am, 15.seconds, w.name, "p");
                c.confirms;
                scope (exit)
                    c.cut;
                bool tried(scope void delegate() dg)
                {
                    try
                    {
                        dg();
                        return true;
                    }
                    catch (Closed x)
                    {
                        if (x.code != 403)
                            rep.fail(format("%s: %s", w.name, x.msg));
                        c.reopen();
                    c.confirms;
                        return false;
                    }
                }

                foreach (n; ["mine", "other"])
                {
                    const q = n ~ "q", x = n ~ "x";
                    Msg m;
                    boss.queue(q);
                    judge(w, "amqp declare", tried({ c.queue(q ~ w.name); }), Need("make", q));
                    judge(w, "amqp declare, passive", tried({ Decl d = {passive: true}; c.queue(q, d); }), Need("look", q));
                    judge(w, "amqp exchange", tried({ c.exchange(x, "fanout"); }), Need("make", x));
                    judge(w, "amqp exchange, passive", tried({ Decl d = {passive: true}; c.exchange(x, "fanout", d); }), Need("look", x));
                    judge(w, "amqp publish", tried({ c.publish("", q, "m"); }), Need("put", q));
                    judge(w, "amqp publish to exchange", tried({ c.publish(x, "k", "m"); }), Need("put", x));
                    judge(w, "amqp publish with CC", tried({ c.publish("", "mineq", "m", Props(-1, ["CC": Val.of(q)])); }), Need("put", "mineq"), Need("put", q));
                    judge(w, "amqp get", tried({ c.get(q, m); }), Need("take", q));
                    judge(w, "amqp consume", tried({ c.consume(q, 1); }), Need("take", q));
                    foreach (o; ["mine", "other"])
                    {
                        const y = o ~ "x2";
                        judge(w, "amqp bind", tried({ c.bind(q, y, "k"); }), Need("make", q), Need("read", y));
                        judge(w, "amqp unbind", tried({ c.unbind(q, y, "k"); }), Need("make", q), Need("read", y));
                        judge(w, "amqp bind exchange", tried({ c.bindExchange(x, y, "k"); }), Need("make", x), Need("read", y));
                        judge(w, "amqp unbind exchange", tried({ c.unbindExchange(x, y, "k"); }), Need("make", x), Need("read", y));
                        Decl d = {args: ["x-dead-letter-exchange": Val(y)]}, r = {args: ["x-dead-letter-exchange": Val(""), "x-dead-letter-routing-key": Val(y)]},
                            a = {args: ["alternate-exchange": Val(y)]};
                        judge(w, "amqp declare with dlx", tried({ c.queue(n ~ "d" ~ o ~ w.name, d); }), Need("make", n), Need("put", y));
                        judge(w, "amqp declare with dlx to a queue", tried({ c.queue(n ~ "r" ~ o ~ w.name, r); }), Need("make", n), Need("put", y));
                        judge(w, "amqp exchange with alternate", tried({ c.exchange(n ~ "a" ~ o ~ w.name, "fanout", a); }), Need("make", n), Need("put", y));
                    }
                    judge(w, "amqp purge", tried({ c.purge(q); }), Need("drop", q));
                    boss.queue(n ~ "gone");
                    judge(w, "amqp delete", tried({ c.deleteQueue(n ~ "gone"); }), Need("drop", n));
                    boss.exchange(n ~ "gonex", "fanout");
                    judge(w, "amqp delete exchange", tried({ c.deleteExchange(n ~ "gonex"); }), Need("drop", n));

                    // AMQP 1.0
                    bool link(scope void delegate() dg)
                    {
                        try
                            dg();
                        catch (Exception x)
                        {
                            if (!x.msg.canFind("unauthorized-access"))
                                rep.fail(format("%s: %s", w.name, x.msg));
                            return false;
                        }
                        return true;
                    }

                    boss.queue(q);
                    judge(w, "amqp 1.0 send", link({ auto s = new Sender(am, q, w.name, "p"); scope (exit) s.cut; s.confirmed(["m"]); }), Need("put", q));
                    judge(w, "amqp 1.0 receive", link({ auto r = new Receiver(am, q, 1, 0, w.name, "p"); scope (exit) r.cut; r.ready(1); }), Need("take", q));
                    auto g = new Manager(am, w.name, "p");
                    scope (exit)
                        g.cut;
                    bool said(string code)
                    {
                        if (!["200", "201", "204", "403"].canFind(code))
                            rep.fail(w.name ~ ": the answer is " ~ code);
                        return code != "403";
                    }

                    boss.queue(n ~ "gone");
                    boss.exchange(n ~ "gonex", "fanout");
                    judge(w, "amqp 1.0 declare", g.queue(n ~ "z" ~ w.name, true, false), Need("make", n));
                    judge(w, "amqp 1.0 exchange", g.exchange(n ~ "zx", "fanout"), Need("make", n));
                    judge(w, "amqp 1.0 look", said(g.ask("GET", "/queues/" ~ q)), Need("look", q));
                    judge(w, "amqp 1.0 bind", said(g.bind("minex2", q)), Need("make", q), Need("read", "minex2"));
                    judge(w, "amqp 1.0 purge", said(g.ask("DELETE", "/queues/" ~ q ~ "/messages")), Need("drop", q));
                    judge(w, "amqp 1.0 delete", said(g.ask("DELETE", "/queues/" ~ n ~ "gone")), Need("drop", n));
                    judge(w, "amqp 1.0 delete exchange", said(g.ask("DELETE", "/exchanges/" ~ n ~ "gonex")), Need("drop", n));
                }
            }
            rep.want("operations of amqp", format("%d, %d refused", done, refused), "630, 554 refused");
            done = refused = 0;

            immutable others = mode[0] != 'T'; // (AMQP is all there is with threads)
            How as(string u) { How h = {user: u, pass: "p"}; return h; }

            if (others)
            {
                step = "kafka";
                auto bk = new Kafka(ka);
                rep.want("kafka: root", bk.login("root", "p"), true);
                foreach (w; WHO)
                {
                    step = "kafka: " ~ w.name;
                    auto k = new Kafka(ka);
                    scope (exit)
                        k.close;
                    rep.want("kafka: " ~ w.name, k.login(w.name, "p"), true);
                    bool tried(scope void delegate() dg)
                    {
                        try
                        {
                            dg();
                            return true;
                        }
                        catch (Exception x)
                        {
                            if (!x.msg.endsWith("error 29") && !x.msg.endsWith("error 31"))
                                rep.fail(format("%s: %s", w.name, x.msg));
                            return false;
                        }
                    }

                    foreach (n; ["mine", "other"])
                    {
                        const t = n ~ ".t", g = n ~ ".gone";
                        bk.create(t);
                        bk.create(g);
                        bk.produce(t, 0, "one");
                        judge(w, "kafka produce", tried({ k.produce(t, 0, "v"); }), Need("put", t));
                        judge(w, "kafka fetch", tried({ const f = k.fetch(t, [0: 0L])[0]; enforce(f.error == 0, format("error %d", f.error)); }), Need("read", t));
                        judge(w, "kafka offsets", tried({ k.end(t); }), Need("look", t));
                        judge(w, "kafka metadata", tried({ const m = k.metadata(t); enforce(m.error == 0, format("error %d", m.error)); }), Need("look", t));
                        judge(w, "kafka create", tried({ const x = k.create(n ~ ".new" ~ w.name); enforce(x == 0, format("error %d", x)); }), Need("make", n));
                        judge(w, "kafka delete", tried({ const x = k.remove(g); enforce(x == 0, format("error %d", x)); }), Need("drop", n));
                    }
                }
                rep.want("operations of kafka", done == WHO.length * 12 && refused > 60 && done - refused > 15, true);

                // MQTT: by the channels, and by the right to PUBLISH and to SUBSCRIBE
                root("ACL", "SETUSER", "pub", "on", ">p", "+publish", "&mine*");
                root("ACL", "SETUSER", "sub", "on", ">p", "+subscribe", "&mine*");
                step = "mqtt";
                auto all = new Mqtt(mq, "all", as("root")).sub("#", 1);
                foreach (i, u; ["pub", "sub", "owner"])
                {
                    auto c = new Mqtt(mq, "c" ~ u, as(u)).sub("mine/" ~ u, 1).sub("other/" ~ u, 1);
                    foreach (n; ["mine", "other"])
                    {
                        all.got = null;
                        c.got = null;
                        c.pub(n ~ "/by", u);
                        all.pub(n ~ "/" ~ u, "to");
                        all.waitFor(() => all.got.length >= 1 + (u == "pub" && n == "mine"), 5.seconds);
                        c.waitFor(() => c.got.length > 0, u == "sub" && n == "mine" ? 5.seconds : 200.msecs);
                        rep.want(format("mqtt: %s publishes to %s", u, n), all.got.any!(m => m.topic == n ~ "/by"), u == "pub" && n == "mine");
                        rep.want(format("mqtt: %s subscribes to %s", u, n), c.got.length > 0, u == "sub" && n == "mine");
                    }
                    c.cut;
                }
                all.cut;
            }

            // what was given can be taken away, while they are at it
        root("ACL", "SETUSER", "gone", "on", ">p", "+lpop", "+subscribe", "+publish", "~mine*", "&mine*");
        foreach (how; [["-lpop", "-subscribe"], ["resetkeys", "resetchannels"], ["delete"]])
        {
            boss.queue("minelive");
            auto live = new Amqp(am, 15.seconds, "gone", "p");
            auto one = new Receiver(am, "minelive1", 10, 0, "root", "p"); // (makes it)
            one.cut;
            auto live1 = new Receiver(am, "minelive1", 10, 0, "gone", "p");
            auto mqtt = others ? new Mqtt(mq, "live", as("gone")).sub("mine/live", 1) : null;
            live.consume("minelive", 10);
            boss.publish("", "minelive", "before");
            rep.want("it consumes", live.expect(1), true);
            if (how[0] == "delete")
                root("ACL", "DELUSER", "gone");
            else
                root(["ACL", "SETUSER", "gone"] ~ how);
            sleep(300.msecs);
            boss.publish("", "minelive", "after");
            boss.publish("", "minelive1", "after");
            if (others)
                new Mqtt(mq, "say", as("root")).pub("mine/live", "after").cut;
            sleep(300.msecs);
            rep.want("after " ~ how[0] ~ ": what it got", live.got.length, 1);
            rep.want("... what is left", boss.queue("minelive", Decl(passive: true)) + boss.queue("minelive1", Decl(passive: true)), 2);
            rep.want("... by mqtt", others ? mqtt.got.length : 0, 0);
            foreach (x; ["minelive", "minelive1"])
                boss.deleteQueue(x);
            live.cut;
            live1.cut;
            if (others)
                mqtt.cut;

            root("ACL", "SETUSER", "gone", "on", ">p", "+lpop", "+subscribe", "+publish", "~mine*", "&mine*");
        }

        if (others)
        {
            // a session is not to be had by whoever knows its name
            How kept = {user: "root", pass: "p", keep: 3600};
            auto hers = new Mqtt(mq, "hers", kept).sub("secret/#", 1);
            hers.cut;
            auto post = new Mqtt(mq, "post", as("root")).pub("secret/x", "for her");
            post.cut;
            How thief = {user: "sub", pass: "p", keep: 3600};
            bool inside = true;
            Mqtt he;
            try
                he = new Mqtt(mq, "hers", thief, 1.msecs);
            catch (Exception)
                inside = false;
            rep.want("another one takes the session up", inside, false);
            he = new Mqtt(mq, "hers", thief);
            rep.want("it begins with nothing", he.present || he.waitFor(() => he.got.length > 0, 300.msecs), false);
            he.cut;
        }
            auto c = new Amqp(am, 15.seconds, "owner", "p");
            step = "owner";
            c.confirms;
            c.publish("", "mineq", "m");
            root("ACL", "SETUSER", "owner", "-rpush");
            rep.want("publish, after the right was taken away", eventually({
                    try
                        c.publish("", "mineq", "m");
                    catch (Closed x)
                        return x.code == 403;
                    return false;
                }, 5.seconds), true);
        }, ["--appendonly", "yes", "--amqp-port", at(1)] ~ (mode_[0] == 'T' ? []
            : ["--mqtt-port", at(2), "--kafka-port", at(3), "--kafka-host", "127.0.0.1"])) != 0;
    }
    return bad;
}
