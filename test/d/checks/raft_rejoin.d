/// A node that was away while much was written comes back, and the leader goes on leading, and
/// answering: it was busy sending the same again for each append the other refused. [ROUNDS]
module checks.raft_rejoin;

import lib;
import core.time : MonoTime;

private enum CLIENTS = 16, EACH = 500;

int run(Env e)
{
    import std.file : exists, rmdirRecurse;

    // (in memory: a disk that makes a node wait may well cost an election)
    e.dir = format("/dev/shm/dreads-rejoin-%d", e.port);
    scope (exit)
        if (e.dir.exists)
            e.dir.rmdirRecurse;
    immutable rounds = e.args.length ? e.args[0].to!int : 6;
    auto rep = new Report;
    auto r = new Raft(e, "rejoin", e.port, "1");
    scope (exit) r.stopAll();
    int lead = r.leader, lost;
    double longest = 0;
    r.level;
    foreach (round; 0 .. rounds)
    {
        immutable other = (lead + 1 + round % 2) % 3;
        r.nodes[other].stop();
        // one after another, so each is an append of its own to who is away
        void delegate()[] jobs;
        foreach (n; 0 .. CLIENTS)
            (int n) {
                jobs ~= {
                    auto c = new Client(r.nodes[lead].port);
                    foreach (k; 0 .. EACH)
                        c.post(q("SET", format("k%d.%d", n, k), format("%0200d", k))), c.read();
                    c.close();
                };
            }(n);
        together(rep, jobs);
        r.nodes[other].start().up;
        immutable until = MonoTime.currTime + 1500.msecs; // (a node waits 800 ms at most before it asks for votes)
        string said = "OK";
        while (said == "OK" && MonoTime.currTime < until)
        {
            immutable t = clock;
            try
                said = ask(r.nodes[lead].port, q("SET", "k", round))[0].toString;
            catch (Exception x)
                said = x.msg;
            longest = max(longest, clock - t);
            sleep(2.msecs);
        }
        if (said != "OK")
        {
            lost++;
            lead = r.leader;
        }
        r.level;
    }
    rep.want(format("of %d times that a node came back, the leader lost the lead", rounds), lost, 0);
    if (longest > 0.2)
        rep.fail(format("a write waited %.0f ms", longest * 1000));
    return rep.end(format("%d rounds, a write waited %.0f ms at most", rounds, longest * 1000));
}
