/// An argument sent as `+text` or `-text`, not as a bulk string, and commands in a line: what is taken is there after a start from the
/// log too, and so is all that came after it. [MODE,...]
module checks.odd_args;

import lib, modes, wire;

int run(Env e)
{
    return each(e, "odd_args", ALL, (Report rep, string mode, ushort port, Server srv) {
        if (srv is null)
            throw new Exception("this one needs a server of its own");
        string[] taken;
        void send(string key, string bytes)
        {
            auto w = new Wire(port);
            w.write(bytes);
            auto t = w.take(1);
            if (t != "-")
                taken ~= key;
        }

        foreach (i, sign; ["+", "-"])
        {
            immutable k = format("k%d", i);
            send(k, format("*3\r\n$3\r\nSET\r\n$2\r\n%s\r\n%stext\r\n", k, sign));
            send(k ~ "l", format("*3\r\n$5\r\nRPUSH\r\n%s%sl\r\n$1\r\na\r\n", sign, k));
            send(k ~ "m", format("*1\r\n$5\r\nMULTI\r\n*3\r\n$3\r\nSET\r\n$3\r\n%sm\r\n%stext\r\n*1\r\n$4\r\nEXEC\r\n", k, sign));
            ask(port, q("SET", format("after%d", i), 1));
        }
        send("line", "SET line typed\r\n");
        send("quoted", "SET quoted \"a b\"\r\n");
        send("linem", "MULTI\r\nSET linem typed\r\nRPUSH linel x 'y z'\r\nEXEC\r\n");
        ask(port, q("SET", "after2", 1));
        sleep(300.msecs);
        string all()
        {
            string s;
            foreach (i; 0 .. 2)
                foreach (k; [format("k%d", i), format("k%dm", i), format("after%d", i)])
                    s ~= format("%s=%s ", k, ask(port, q("GET", k))[0]);
            foreach (k; ["line", "quoted", "linem", "after2"])
                s ~= format("%s=%s ", k, ask(port, q("GET", k))[0]);
            return s ~ format("%s %s %s", ask(port, q("LRANGE", "linel", 0, -1))[0], ask(port, q("LRANGE", "k0l", 0, -1))[0], ask(port, q("LRANGE", "k1l", 0, -1))[0]);
        }

        immutable was = all;
        rep.want("taken", taken.canFind("k0") && ["k0=text", "after1=1", "line=typed", "quoted=a b", "linem=typed", "after2=1"].all!(x => was.canFind(x)), true);
        sleep(1200.msecs);
        srv.stop();
        srv.start(false);
        writable(port);
        eventually(() => all == was, 5.seconds);
        rep.want("after a start", all, was);
    }, "--appendonly", "yes");
}
