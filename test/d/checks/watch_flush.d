/// WATCH and what goes over whole databases: FLUSHALL, FLUSHDB and SWAPDB undo a transaction where the key was
/// there, or is there now; not where it was not. As redis. [MODE,...]
module checks.watch_flush;

import lib, modes;

int run(Env e)
{
    return each(e, "watch-flush", PLAIN, (r, mode, port, srv) {
        auto c = new Client(port, 10.seconds), other = new Client(port, 10.seconds);
        foreach (x; CASES)
        {
            c("FLUSHALL");
            foreach (cmd; x.before)
                c(cmd.split(" "));
            c("WATCH", "k");
            bool swaps = true; // (more than one shard refuses SWAPDB)
            foreach (cmd; x.then)
                swaps &= !other(cmd.split(" ")).toString.startsWith("-ERR SWAPDB is not allowed");
            other("SELECT", 0);
            c("MULTI");
            c("PING");
            immutable went = !c("EXEC").nil;
            // (the threads count writes by partition: they may undo more than they must, never less)
            if ((swaps || mode == "1") && !(mode == "T4" && x.goes))
                r.want(format("%s; WATCH; %s", x.before, x.then), went, x.goes);
        }
    });
}

private struct Case
{
    string[] before, then;
    bool goes;
}

private immutable Case[] CASES = [
    {[], ["FLUSHALL"], true}, {[], ["FLUSHDB"], true}, {["SET a 1"], ["FLUSHALL"], true}, {[], ["SWAPDB 0 1"], true},
    {["SET k 1"], ["FLUSHALL"], false}, {["SET k 1"], ["FLUSHDB"], false}, {["SET k 1"], ["SWAPDB 0 1"], false},
    {["SELECT 1", "SET k 1", "SELECT 0"], ["SWAPDB 0 1"], false}, {["SET k 1"], ["FLUSHALL", "SET k 1"], false},
    {["SET k 1"], ["SWAPDB 0 1", "SWAPDB 0 1"], false}, {[], ["SET k 1", "FLUSHALL"], false}, {[], ["SET k 1", "DEL k"], false},
    {["SET k 1", "PEXPIRE k 1", "DEBUG SLEEP 0.02"], [], true}, {["SET k 1"], ["GET k"], true}, {["SET k 1"], ["DEBUG RELOAD"], false},
];
