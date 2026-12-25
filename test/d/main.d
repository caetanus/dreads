/// dtest NAME BIN DIR PORT [ARGS...]: one of the checks in checks/, against a server binary.
/// To build it (into bin/): dub build --root=test/d --compiler=ldc2 -b tests
module main;

import lib;
import std.stdio : stderr;

/// (a check is a module here with `int run(Env)`, 0 when all is well)
enum names = ["raft_history", "raft_powerloss", "raft_spop", "raft_streams", "raft_tx"];

int main(string[] a)
{
    import std.path : absolutePath;
    import vibe.core.core : exitEventLoop, runEventLoop, runTask;

    if (a.length < 5 || !names.canFind(a[1]))
    {
        stderr.writeln("usage: dtest NAME BIN DIR PORT [ARGS...]\n", names.join(" "));
        return 2;
    }
    auto e = Env(a[2].absolutePath, a[3].absolutePath, a[4].to!ushort, a[5 .. $]);
    int rc = 1;
    runTask(() nothrow {
        try
            rc = check(a[1], e);
        catch (Exception x)
        {
            try
                stderr.writeln("FAIL ", a[1], ": ", x.msg);
            catch (Exception)
            {
            }
        }
        Client.closeAll();
        exitEventLoop();
    });
    runEventLoop();
    return rc;
}

private int check(string name, Env e)
{
    static foreach (n; names)
        if (name == n)
        {
            mixin("static import checks." ~ n ~ ";");
            return mixin("checks." ~ n ~ ".run(e)");
        }
    return 2;
}
