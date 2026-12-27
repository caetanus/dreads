/// Thousands of clients at once ask what every thread (or shard) has to answer: all of them get
/// their answers. The threads waited for room in each other's lanes, for ever. [MODE,...]
module checks.crowd_asks;

import lib, wire;
import raw : spread;
import core.sys.posix.sys.resource : getrlimit, rlimit, RLIMIT_NOFILE, setrlimit;
import core.time : MonoTime;
import std.array : replicate;
import vibe.core.core : runTask;

private enum CLIENTS = 4000, AT_ONCE = 32;
private enum FOR = 4.seconds;

int run(Env e)
{
    rlimit l;
    getrlimit(RLIMIT_NOFILE, &l);
    l.rlim_cur = l.rlim_max; // (servers inherit it)
    setrlimit(RLIMIT_NOFILE, &l);
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["4", "t4"])
    {
        auto rep = new Report;
        auto s = new Server(e.bin, format("%s/crowd-%s", e.dir, mode), cast(ushort)(e.port + i), spread(mode));
        scope (exit) s.stop();
        s.start(true).up;
        Wire[] all;
        scope (exit)
            foreach (w; all)
                w.close();
        foreach (_; 0 .. CLIENTS)
            all ~= new Wire(s.port);
        immutable ask = "*2\r\n$6\r\nPUBSUB\r\n$6\r\nNUMPAT\r\n".replicate(AT_ONCE), all1 = ":0\r\n".replicate(AT_ONCE);
        int done;
        ulong answers;
        Task[] tasks;
        immutable t = MonoTime.currTime;
        foreach (w; all)
            tasks ~= runTask((Wire w, MonoTime t) nothrow {
                try
                {
                    while (MonoTime.currTime - t < FOR)
                    {
                        w.write(ask);
                        if (w.take(all1.length) != all1)
                            return;
                        answers += AT_ONCE;
                    }
                    done++;
                }
                catch (Exception)
                {
                }
            }, w, t);
        foreach (x; tasks)
            x.join();
        rep.want("clients that always got an answer", done, CLIENTS);
        ok &= rep.end(format("%s, %d answers", mode, answers)) == 0;
    }
    return !ok;
}
