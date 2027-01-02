/// A script is of who sent it, whatever the others of the same thread do while it waits for its turn: its
/// permissions (up to v0.13.15 a user without SET could write with those of another), its protocol, and the count
/// of its commands. [MODE,...]
module checks.script_owner;

import lib, modes;
import core.time : MonoTime;

int run(Env e)
{
    return each(e, "script-owner", ALL, (r, mode, port, srv) {
        auto adm = new Client(port, 10.seconds);
        r.want("library", adm("FUNCTION", "LOAD", "#!lua name=l\nredis.register_function('w', function(k, a) return redis.call('SET', k[1], a[1]) end)\n"
            ~ "redis.register_function('t', function() redis.setresp(3) return true end)").toString, "l");
        r.want("low", adm("ACL", "SETUSER", "low", "on", ">p", "~*", "+@read", "+eval", "+fcall", "+hello", "+multi", "+exec", "+client").toString, "OK");
        r.want("boss", adm("ACL", "SETUSER", "boss", "on", ">b", "~*", "&*", "+@all").toString, "OK");
        immutable until = MonoTime.currTime + 3.seconds;
        size_t[2] scripts;
        // (and longer where the disk is slow, which each write of raft waits for)
        bool going() { return MonoTime.currTime < until || (scripts[0] <= 50 || scripts[1] <= 50) && MonoTime.currTime < until + 15.seconds; }
        void client(bool boss, size_t n)
        {
            auto c = new Client(port, 20.seconds);
            immutable three = (n & 1) == 0;
            auto hi = c("HELLO", three ? 3 : 2, "AUTH", boss ? "boss" : "low", boss ? "b" : "p");
            if (hi.err)
                return r.fail(format("HELLO: %s", hi));
            for (size_t i; going && r.ok; i++)
            {
                string[][] q;
                foreach (j; 0 .. 5) // reads of other shards' keys, which the script has to wait for
                {
                    q ~= ["GET", format("k%d", i * 5 + j)];
                    immutable key = format("%s%d:%d", boss ? "b" : "l", n, j);
                    final switch ((i + j) % 4)
                    {
                    case 0: q ~= ["EVAL", "return redis.call('SET', KEYS[1], 1)", "1", key]; break;
                    case 1: q ~= ["FCALL", "w", "1", key, "1"]; break;
                    case 2: q ~= ["EVAL", "redis.setresp(3) return true", "0"]; break;
                    case 3: q ~= ["FCALL", "t", "0"]; break;
                    }
                }
                if (i % 4 == 0)
                    q ~= [["GET", format("x%d", i)], ["MULTI"], ["FCALL", "w", "1", "m", "1"], ["EVAL", "return redis.call('SET', KEYS[1], 1)", "1", "m"], ["EXEC"]];
                foreach (x; q)
                    c.post(x);
                bool right(R a, bool writes)
                {
                    if (writes)
                        return boss ? a.toString == "OK" : a.err && a.toString.canFind("NOPERM");
                    return a.toString == (three ? "t" : ":1");
                }
                foreach (x; q)
                {
                    auto a = c.read;
                    immutable script = x[0] == "EVAL" || x[0] == "FCALL";
                    if (x[0] == "EXEC")
                    {
                        scripts[boss]++;
                        if (a.a.length != 2 || !right(a.a[0], true) || !right(a.a[1], true))
                            r.fail(format("%s, EXEC: %s", boss ? "boss" : "low", a));
                    }
                    else if (script && a.toString != "QUEUED")
                    {
                        scripts[boss]++;
                        if (!right(a, x.canFind("w") || x[1].canFind("SET")))
                            r.fail(format("%s, RESP%d, %s: %s", boss ? "boss" : "low", three ? 3 : 2, x, a));
                    }
                }
            }
        }
        Task[] ts;
        foreach (n; 0 .. 16)
            ts ~= guard(r, () => client(n % 4 < 2, n));
        foreach (t; ts)
            t.join;
        r.want("both ran", scripts[0] > 50 && scripts[1] > 50, true);

        // A's script is at work, B runs a function: each counts its own
        auto a = new Client(port, 20.seconds), b = new Client(port, 20.seconds);
        long count(Client c) { return c("CLIENT", "INFO").toString.findSplitAfter(" tot-cmds=")[1].split[0].to!long; }
        foreach (round; 0 .. 4) // (A and B are not always of the same thread)
        {
            immutable a0 = count(a), b0 = count(b);
            a.post(["EVAL", "local n = 0 for i = 1, 5e6 do n = n + i end return redis.call('GET', 'zz')", "0"]);
            sleep(10.msecs);
            cast(void) b("FCALL", "w", 1, "kk", 1);
            cast(void) a.read;
            r.want("the script's commands", count(a) - a0, 3);
            r.want("the function's commands", count(b) - b0, 3);
        }
        r.want("still there", adm("PING").toString, "PONG");
    });
}
