/// --threads N: TLS clients are spread over the threads and answered right. [THREADS,...]
///
/// 64 TLS connections: INCR of one shared key, SET and GET of their own, and big GETs (the
/// server's cost there is encryption). Every thread must have used CPU.
module checks.threads_tls;

import lib, raw;

private enum CONNS = 64, GETS = 32, BIG = 16_000;
private enum LOAD = 2.0; // seconds
private enum TICKS = 10; // of 10 ms, what each thread must have used at least

private void one(Env e, string threads, ushort port, Report rep)
{
    immutable dir = format("%s/ttls-%d", e.dir, port);
    immutable tls = cast(ushort)(port + 1), n = threads.to!int;
    auto s = new Server(e.bin, dir, port, ["--threads", threads, "--tls-port", tls.to!string] ~ certificate(dir));
    scope (exit) s.stop();
    s.start().up;
    immutable big = "x".repeat(BIG).join, bigs = bulk(big).repeat(GETS).join;
    foreach (i; 0 .. CONNS) // one each: a shared one would measure its partition's lock
        rep.want("SET", ask(port, q("SET", format("big%d", i), big))[0].s, "OK");

    auto before = cpu(s.id);
    long rounds;
    void client(int i)
    {
        auto c = new Raw(tls).secure;
        immutable gets = format("GET big%d\r\n", i).repeat(GETS).join, end = clock + LOAD;
        for (int k = 1; clock < end; k++)
        {
            c.send(format("SET own%d %09d\r\nGET own%d\r\nINCRBY sum 1\r\n", i, k, i) ~ gets);
            c.expect(format("+OK\r\n$9\r\n%09d\r\n:", k));
            c.line; // (the sum)
            c.expect(bigs);
            rounds++;
        }
        c.close();
    }

    void delegate()[] jobs;
    foreach (i; 0 .. CONNS)
        (int i) { jobs ~= () => client(i); }(i);
    together(rep, jobs);
    long[] used;
    foreach (t, x; cpu(s.id))
        used ~= x - before.get(t, 0);
    used = used.sort!"a > b".release[0 .. min($, n)];
    rep.want("sum", ask(port, q("GET", "sum"))[0].toString, rounds.to!string);
    immutable told = format("%.0f K ops/s, CPU per thread %s x 10 ms", rounds * (GETS + 3) / LOAD / 1e3, used);
    note(told);
    if (used.length < n || used[$ - 1] < TICKS)
        rep.fail("not every thread works: " ~ told);
    if (!s.stop(15, 10.seconds))
        rep.fail("it does not stop");
    rep.want("exit code", s.code, 0);
}

int run(Env e) { return eachMode(e, ["4"], 2, &one); }
