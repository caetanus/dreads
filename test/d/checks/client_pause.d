/// CLIENT PAUSE holds the clients of every shard (or thread), and they go on when it ends or CLIENT UNPAUSE says so. [MODE,...]
module checks.client_pause;

import lib, modes;
import core.time : MonoTime;

int run(Env e)
{
    return each(e, "client_pause", ALL, (Report rep, string mode, ushort port, Server srv) {
        auto boss = new Client(port);
        Client[] cs;
        foreach (i; 0 .. 32) // (the shards share them out)
            cs ~= new Client(port);
        void writes(string name)
        {
            foreach (i, c; cs)
                c.post([["SET", format("%s%d", name, i), "1"]]);
        }
        void answers(string what)
        {
            foreach (c; cs)
                rep.want(what, c.read.toString, "OK");
        }
        immutable had = boss("DBSIZE").toString;

        rep.want("PAUSE", boss("CLIENT", "PAUSE", 20_000, "WRITE").toString, "OK");
        foreach (c; cs)
            rep.want("a read goes on", c("GET", "nothing").toString, new Client(port)("GET", "nothing").toString);
        writes("a");
        sleep(150.msecs);
        rep.want("no write goes through", boss("DBSIZE").toString, had);
        immutable from = MonoTime.currTime;
        rep.want("UNPAUSE", boss("CLIENT", "UNPAUSE").toString, "OK");
        answers("after UNPAUSE");
        if (MonoTime.currTime - from > 5.seconds)
            rep.fail(format("it took %s after UNPAUSE", MonoTime.currTime - from));
        rep.want("they are there", boss("DBSIZE").toString, ":" ~ (had[1 .. $].to!long + 32).to!string);

        immutable at = MonoTime.currTime;
        boss("CLIENT", "PAUSE", 500);
        foreach (c; cs)
            c.post([["GET", "a1"]]);
        foreach (c; cs)
        {
            rep.want("a read, after the time", c.read.toString, "1");
            if (MonoTime.currTime - at < 450.msecs)
                rep.fail(format("answered after %s", MonoTime.currTime - at));
        }
        rep.want("no such mode", boss("CLIENT", "PAUSE", 500, "SOME").toString, "-ERR CLIENT PAUSE mode must be WRITE or ALL");
        rep.want("no time", boss("CLIENT", "PAUSE", -1).toString, "-ERR timeout is negative");
        rep.want("in a transaction", (() { boss("MULTI"); boss("CLIENT", "PAUSE", 100); boss("CLIENT", "UNPAUSE"); return boss("EXEC").toString; })(), "[OK, OK]");
        writes("b");
        answers("none is held");
        // answers in the order of the commands, also of those that come behind one that is held
        foreach (round; 0 .. 20)
        {
            boss("CLIENT", "PAUSE", 15, round % 2 ? "WRITE" : "ALL");
            foreach (i, c; cs)
                foreach (j; 0 .. 4)
                    c.post([["SET", format("o%d:%d", i, j), "1"], ["ECHO", format("%d.%d", i, j)], ["CLIENT", "GETNAME"]]);
            foreach (i, c; cs)
                foreach (j; 0 .. 4)
                    rep.want("in order", [c.read.toString, c.read.toString, c.read.toString], ["OK", format("%d.%d", i, j), "nil"]);
        }
    });
}
