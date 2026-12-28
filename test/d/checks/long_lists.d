/// What a command does to one element of a list takes no longer than going through the list once: ten times as
/// long a list, no more than some ten times the time (it was a hundred), and what comes out is right.
module checks.long_lists;

import lib, raw, state;
import core.time : MonoTime;
import std.path : buildPath;

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("lists-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port);
    enum N = 40_000;
    foreach (part; 0 .. 40)
        c(["RPUSH", "l"] ~ iota(N / 40).map!(i => format("v%d", part * N / 40 + i)).array);

    void took(string want, string[] args...)
    {
        auto a = args.dup;
        immutable t = MonoTime.currTime;
        rep.want(a[0], c(a).toString, want);
        immutable ms = (MonoTime.currTime - t).total!"msecs";
        if (ms > 250) // (some 1500 when every element was looked for from the start; now below 1)
            rep.fail(format("%-(%s %) took %d ms", a, ms));
    }

    immutable mid = (N / 2).to!string;
    took(":" ~ mid, "LPOS", "l", "v" ~ mid);
    took(":5", "LPOS", "l", "v5", "RANK", "-1");
    took("OK", "LSET", "l", mid, "a longer one");
    took("a longer one", "LINDEX", "l", mid);
    took("OK", "LSET", "l", "-7", "x");
    took(format(":%d", N + 1), "LINSERT", "l", "BEFORE", "a longer one", "before");
    took(format(":%d", N + 2), "LINSERT", "l", "AFTER", "a longer one", "after");
    took("[before, a longer one, after, v20001]", "LRANGE", "l", mid, (N / 2 + 3).to!string);
    took(":1", "LREM", "l", "1", "before");
    took(":1", "LREM", "l", "-1", "after");
    took(":0", "LREM", "l", "0", "nobody");
    took(format("[v%d, x, v%d]", N - 8, N - 6), "LRANGE", "l", "-8", "-6");
    took(format(":%d", N), "LLEN", "l");
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
