/// HINCRBY and HINCRBYFLOAT leave a field its deadline, and COPY all of them, as in Redis; after a restart too.
/// (Up to v0.13.16 the first two took it away: what was to run out stayed for ever. And the copy of a hash of
/// more than 128 fields had none.) [MODE,...]
module checks.incr_field_time;

import lib, modes;

int run(Env e)
{
    return each(e, "incr-field-time", ALL, (r, mode, port, srv) {
        void look(string when)
        {
            auto c = new Client(port, 10.seconds);
            foreach (big; [false, true])
                foreach (k; ["a", "b", "c", "d"].map!(x => format("{%s%s}", x, big)))
                    foreach (x; [k, k ~ "copy"])
                    {
                        auto t = c("HPEXPIRETIME", x, "FIELDS", "3", "i", "d", "none").toString;
                        r.want(when ~ " " ~ x, t, format("[:%d, :%d, :-1]", AT, AT + 1));
                        r.want(when ~ " " ~ x ~ ", the values", c("HMGET", x, "i", "d").toString, "[7, 2.75]");
                    }
        }

        auto c = new Client(port, 10.seconds);
        foreach (big; [false, true])
            foreach (k; ["a", "b", "c", "d"].map!(x => format("{%s%s}", x, big)))
            {
                c(["HSET", k, "i", "5", "d", "1.5", "none", "1"] ~ (big ? iota(300).map!(j => [format("x%d", j), "y"]).join : null));
                c("HPEXPIREAT", k, AT.to!string, "FIELDS", "1", "i");
                c("HPEXPIREAT", k, (AT + 1).to!string, "FIELDS", "1", "d");
                if (k[1] == 'b')
                    c("MULTI");
                if (k[1] == 'c')
                    c("EVAL", "redis.call('HINCRBY',KEYS[1],'i',2) return redis.call('HINCRBYFLOAT',KEYS[1],'d','1.25')", "1", k);
                else
                {
                    c("HINCRBY", k, "i", "2");
                    c("HINCRBYFLOAT", k, "d", "1.25");
                }
                c("HINCRBY", k, "none", "1");
                if (k[1] == 'b')
                    c("EXEC");
                r.want("COPY", c("COPY", k, k ~ "copy").toString, ":1");
            }
        look("as it is");
        srv.stop(9 * (mode != "1"));
        srv.start(false).up;
        port.writable;
        look("after a restart");
    }, "--appendonly", "yes", "--appendfsync", "always");
}

private enum long AT = 4_000_000_000_000;
