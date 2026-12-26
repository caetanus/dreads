/// A server with 4 shards and one of its protocols, for the checks of what that protocol promises.
module skin;

import lib;
import core.sys.posix.signal : kill, SIGALRM, signal;
import core.sys.posix.unistd : _exit, alarm, write;

private enum LIMIT = 90;
private __gshared int watched; // the server's process

private extern (C) void overdue(int) nothrow @nogc @system
{
    import core.sys.linux.execinfo : backtrace, backtrace_symbols_fd;

    if (watched)
        kill(watched, 9);
    enum text = "FAIL not over in time; it was here:\n";
    write(1, text.ptr, text.length);
    void*[40] at;
    backtrace_symbols_fd(at.ptr, backtrace(at.ptr, 40), 1);
    _exit(1);
}

/// Run `job` against a new server that speaks `protocol` ("mqtt"...) on the port it is given. All is
/// well if the report says so, and the server is alive and has logged nothing FATAL.
/// A check that has not ended after `LIMIT` seconds ends here, wherever it is, and says where that was.
/// Arguments of the check that begin with -- are options of the server.
int conform(Env e, string name, string protocol, scope void delegate(ushort port, Server s, Report r) job, string[] opts...)
{
    import std.file : readText;

    auto rep = new Report;
    immutable at = Shared.on ? Shared.skin(protocol) : cast(ushort)(e.port + 10);
    if (Shared.on)
        e.port = Shared.four;
    auto s = Shared.on ? Server.shared_(e.port, e.dir) : new Server(e.bin, e.dir ~ "/" ~ name, e.port, ["--shards", "4", "--appendonly", "yes",
            "--" ~ protocol ~ "-port", (e.port + 10).to!string] ~ opts ~ e.args.filter!(a => a.startsWith("--")).array);
    scope (exit) s.stop();
    s.start(true);
    watched = Shared.on ? 0 : s.id;
    signal(SIGALRM, &overdue);
    alarm(LIMIT);
    scope (exit) alarm(0);
    s.up;
    try
        job(at, s, rep);
    catch (Exception x)
        rep.fail(x.msg);
    if (!s.running || !eventually(() => ask(e.port, q("PING"))[0] == "PONG", 5.seconds))
        rep.fail("the server is dead");
    if (!Shared.on) // (else it is read once they are all over)
        foreach (l; readText(s.dir ~ "/log").splitter('\n').filter!(l => l.canFind("FATAL")).take(1))
            rep.fail("in its log: " ~ l);
    return rep.end(name);
}

private import std.range : take;
