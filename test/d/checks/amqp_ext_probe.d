/// Which extensions of AMQP 0-9-1 the server has, by what they do: an unknown x- argument is accepted
/// in silence, so that a declaration proves nothing. This server has all but those in
/// `MISSING`; one that comes or goes fails the check.
module checks.amqp_ext_probe;

import lib, amqp, amqpraw, skin;

private enum MISSING = ["x-delayed-message exchange", "x-single-active-consumer"];

int run(Env e) { return conform(e, "amqp_ext_probe", "amqp", (p, s, r) => all(p, r)); }

private void all(ushort p, Report rep)
{
    void probe(string name, bool delegate(Amqp c, out string detail) has)
    {
        string detail;
        bool yes;
        auto c = new Amqp(p);
        try
            yes = has(c, detail);
        catch (Exception x)
            detail = x.msg;
        c.cut();
        note(format("%-28s %-4s %s", name, yes ? "YES" : "no", detail));
        rep.want(name, yes, !MISSING.canFind(name));
    }

    static Decl with_(Table t)
    {
        Decl d = {args: t};
        return d;
    }

    probe("x-max-length-bytes", (Amqp c, out string detail) {
        auto d = with_(["x-max-length-bytes": Val(1000)]);
        c.queue("x-bytes", d);
        c.confirms();
        foreach (i; 0 .. 50)
            c.post("", "x-bytes", 'x'.repeat(100).array.idup);
        c.settle();
        immutable n = c.queue("x-bytes", d);
        detail = format("depth %d of 100 bytes each, limit 1000", n);
        return n <= 12;
    });
    probe("x-overflow reject-publish", (Amqp c, out string detail) {
        c.queue("x-ovf", with_(["x-max-length": Val(2), "x-overflow": Val("reject-publish")]));
        c.confirms();
        auto r = iota(6).map!(i => c.publish("", "x-ovf", "m")).array;
        detail = r.join(" ");
        return r.canFind("nack");
    });
    probe("x-max-priority", (Amqp c, out string detail) {
        c.queue("x-prio", with_(["x-max-priority": Val(10)]));
        c.confirms();
        c.publish("", "x-prio", "low", Props(1));
        c.publish("", "x-prio", "high", Props(9));
        Msg m;
        c.get("x-prio", m, true);
        detail = "first: " ~ m.body_;
        return m.body_ == "high";
    });
    probe("x-single-active-consumer", (Amqp c, out string detail) {
        // (without the argument both must be fed, or the answer means nothing)
        int[3] deliver(string queue, string args)
        {
            auto k = new AmqpRaw(p, 2);
            scope (exit) k.bye();
            k.call(1, 50, 10, be(0, 2) ~ shortStr(queue) ~ "\x02" ~ args, 11);
            foreach (ch; [1, 2])
                k.consume(ch, queue, 1, format("c%d", ch));
            foreach (i; 0 .. 20)
                k.publish(1, queue, "s");
            // nothing is acknowledged: whoever is fed gets one, and the other then has its turn
            while (k.got.length < 2 && k.more(500.msecs))
            {
            }
            int[3] n;
            foreach (d; k.got)
                n[d.channel]++;
            return n;
        }

        immutable one = deliver("x-sac", yes("x-single-active-consumer")), both = deliver("x-nosac", be(0, 4));
        detail = format("the two consumers got %d and %d, without it %d and %d", one[1], one[2], both[1], both[2]);
        // (it was so: one consumer kept up to 64 messages behind its full window)
        rep.want("without x-single-active-consumer", both[1 .. 3], [1, 1]);
        return one[1] + one[2] == 1;
    });
    static foreach (type; ["quorum", "stream"])
        probe("x-queue-type=" ~ type, (Amqp c, out string detail) {
            auto d = with_(["x-queue-type": Val(type)]);
            c.queue("x-qt." ~ type, d);
            c.confirms();
            c.publish("", "x-qt." ~ type, "q");
            detail = format("declared, depth %d", c.queue("x-qt." ~ type, d));
            return true;
        });
    probe("x-delivery-limit", (Amqp c, out string detail) {
        c.queue("x-dl", with_(["x-queue-type": Val("quorum"), "x-delivery-limit": Val(2)]));
        c.confirms();
        c.publish("", "x-dl", "d");
        int n;
        for (Msg m; n < 8 && c.get("x-dl", m); n++)
            c.nack(m.tag, true);
        detail = format("delivered %d times, limit 2", n);
        return n <= 4;
    });
    probe("x-delayed-message exchange", (Amqp c, out string detail) {
        c.exchange("x-dx", "x-delayed-message");
        detail = "declared";
        return true;
    });
}

private import wire : be;
