/// Builds that have --threads (one keyspace that all threads serve) and those that do not.
module threads;

import lib;

/// Has it --threads?
bool hasThreads(string bin)
{
    import std.mmfile : MmFile;

    scope f = new MmFile(bin);
    return (cast(const(char)[]) f[]).canFind("dreads threads policy:");
}

/// These numbers of shards and, if the server has them, 4 threads ("T4").
string[] withThreads(Env e, string[] shards...) { return shards ~ (e.bin.hasThreads ? ["T4"] : null); }

/// The options of such a mode.
string[] options(string mode) { return mode[0] == 'T' ? ["--threads", mode[1 .. $]] : ["--shards", mode]; }
