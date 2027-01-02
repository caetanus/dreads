/// A port opens on all the threads at once. The system deals clients among those that listen at that moment: when a
/// server starts again they all come back together, and up to v0.13.16 those that were quick stayed with the first
/// threads (with 12, for some 50 ms). [MODES ...]
module checks.ports_together;

import lib, raw, state;
import std.file : readText;
import std.path : buildPath;

private int listeners(ushort port)
{
    immutable here = format(":%04X", port);
    return cast(int) readText("/proc/net/tcp").split("\n").map!(l => l.split).filter!(f => f.length > 3 && f[3] == "0A" && f[1].endsWith(here)).count;
}

int run(Env e)
{
    int bad;
    foreach (i, mode; e.args.length ? e.args : e.withMany)
    {
        auto rep = new Report;
        enum TIMES = 7;
        immutable port = cast(ushort)(e.port + i * 10), n = mode.startsWith("T") ? mode[1 .. $].to!int : mode.to!int;
        int[] seen;
        foreach (k; 0 .. TIMES)
        {
            auto s = new Server(e.bin, e.dir.buildPath("together-" ~ mode), port);
            s.opts = spread(mode) ~ ["--mqtt-port", (port + 1).to!string];
            s.start(true);
            rep.want("it listens", eventually(() => listeners(port) != 0, 10.seconds, 1.msecs), true);
            sleep(8.msecs);
            seen ~= min(listeners(port), listeners(cast(ushort)(port + 1)));
            s.up;
            rep.want("in the end", listeners(port), n);
            s.stop;
        }
        // (another program may have the processor once or twice)
        rep.want(format("%s: threads that listen 8 ms after the first one %s: all, most times", mode, seen), seen.count(n) > TIMES / 2, true);
        bad |= rep.end(mode);
    }
    return bad;
}

private string[] withMany(Env e)
{
    import threads : hasThreads;

    return ["12"] ~ (e.bin.hasThreads ? ["T12"] : null);
}
