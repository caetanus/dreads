/// A list of more than 2 GB: it goes on taking and giving at both ends. [MODE,...]
module checks.big_list;

import lib, modes;

int run(Env e)
{
    return each(e, "biglist", PLAIN, (Report rep, string mode, ushort port, Server srv) {
        enum MB = 64, N = 34;
        auto c = new Client(port, 20.seconds);
        auto v = "v".replicate(MB << 20);
        foreach (i; 0 .. N)
            rep.want(format("RPUSH to %d MB", i * MB), c("RPUSH", "big", v).num, i + 1);
        rep.want("LPUSH", c("LPUSH", "big", "first").num, N + 1);
        rep.want("RPUSH", c("RPUSH", "big", "last").num, N + 2);
        rep.want("LLEN", c("LLEN", "big").num, N + 2);
        rep.want("LINDEX 0", c("LINDEX", "big", 0).toString, "first");
        rep.want("LINDEX -1", c("LINDEX", "big", -1).toString, "last");
        rep.want("LRANGE of the last", c("LRANGE", "big", N + 1, -1).toString, "[last]");
        rep.want("LINSERT", c("LINSERT", "big", "BEFORE", "last", "before it").num, N + 3);
        rep.want("LSET", c("LSET", "big", -1, "the last one").toString, "OK");
        rep.want("LRANGE of the last two", c("LRANGE", "big", -2, -1).toString, "[before it, the last one]");
        rep.want("LPOP", c("LPOP", "big").toString, "first");
        rep.want("one in the middle", c("LINDEX", "big", N / 2).toString == v, true);
        rep.want("LREM", c("LREM", "big", 0, v).num, N);
        rep.want("what is left", c("LRANGE", "big", 0, -1).toString, "[before it, the last one]");
    });
}
