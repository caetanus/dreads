/// dtest NAME BIN DIR PORT [ARGS...]: one of the checks in checks/, against a server binary.
/// To build it: ldc2 -O1 -g -i -Itest/d test/d/main.d -of=OUT/dtest -od=OUT/obj
module main;

import lib;
import std.stdio : stderr;

/// (a check is a module here with `int run(Env)`, 0 when all is well)
enum names = ["raft_spop", "raft_streams", "raft_tx"];

int main(string[] a)
{
    if (a.length >= 5)
    {
        import std.path : absolutePath;

        auto e = Env(a[2].absolutePath, a[3].absolutePath, a[4].to!ushort, a[5 .. $]);
        static foreach (n; names)
            if (a[1] == n)
            {
                mixin("static import checks." ~ n ~ ";");
                try
                    return mixin("checks." ~ n ~ ".run(e)");
                catch (Exception x)
                {
                    import std.stdio : writeln;

                    writeln("FAIL ", n, ": ", x.msg);
                    return 1;
                }
            }
    }
    stderr.writeln("usage: dtest NAME BIN DIR PORT [ARGS...]\n", names.join(" "));
    return 2;
}
