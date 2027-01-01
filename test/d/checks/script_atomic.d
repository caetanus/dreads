/// A script is atomic: from its first redis.call on a shard until it ends, no other client's
/// command runs there. [CASE,...]
///
/// 1, 3 and 4 shards, all on one CPU (requests queue instead of being served at once), raft with 1
/// and 4 shards, a follower's reads too. The commands put aside meanwhile keep their order, an
/// endless queue of scripts lets others through, a script that does not end can be killed, one
/// that only computes holds nobody; the same amid transactions, blocked clients and CLIENT PAUSE.
module checks.script_atomic;

import lib, state, threads;

/// Reads every key before and after ARGV[1] more calls; 1: something changed.
private enum SAME = `local a={} for i,k in ipairs(KEYS) do a[i]=redis.call('GET',k) end
for i=1,ARGV[1] do redis.call('GET',KEYS[1+i%#KEYS]) end
for i,k in ipairs(KEYS) do if redis.call('GET',k)~=a[i] then return 1 end end return 0`;
/// The same with writes: every INCR must see the script's previous one.
private enum COUNT = `local v=redis.call('INCR',KEYS[1])
for i=1,ARGV[1] do if redis.call('INCR',KEYS[1])~=v+i then return 1 end end return 0`;
/// Keeps the script going for ARGV[1] calls.
private enum SPIN = "for i=1,ARGV[1] do redis.call('GET',KEYS[1]) end ";
private enum HALF = "redis.call('SET',KEYS[1],'half') while true do redis.call('GET',KEYS[1]) end";
private enum FAIR = 0.25; // seconds behind a queue of scripts

private string[] eval(A...)(string script, string[] keys, A args) { return q("EVAL", script, keys.length, keys, args); }

/// How many of `reps` runs say that something changed.
private long broken(Client c, int reps, string[] cmd)
{
    long n;
    foreach (_; 0 .. reps)
    {
        auto r = c.many(cmd)[0];
        if (r.type != ':')
            throw new Exception("a script was answered " ~ r.toString);
        n += r.num;
    }
    return n;
}

private void isolation(ushort port, int reps, Report rep)
{
    auto c = new Client(port, 20.seconds);
    immutable ks = ["a", "b", "c", "d"];
    c.many(ks.map!(k => q("SET", k, 0)).array);
    auto w = new Busy(port, 6, 8, ks.map!(k => q("INCR", k)).array);
    rep.want("scripts that saw their key change", c.broken(reps, eval(SAME, ["a"], 50)), 0);
    rep.want("long scripts that saw their key change", c.broken(3, eval(SAME, ["a"], 20_000)), 0);
    rep.want("scripts that saw one of four keys change", c.broken(reps, eval(SAME, ks.dup, 50)), 0);
    rep.want("scripts between whose INCRs another came", c.broken(reps, eval(COUNT, ["a"], 20)), 0);
    w.end(rep, "isolation");
}

/// The classic: release a lock only if it is still mine.
private void lock(ushort port, Report rep)
{
    auto c = new Client(port), o = new Client(port);
    c("DEL", "lk");
    int lost;
    bool stop;
    together(rep, {
        while (!stop)
        {
            o("SET", "lk", "me", "PX", 1); // expires at once...
            o("SET", "lk", "you"); // ...and somebody else takes it
            lost += o("GET", "lk") != "you";
            o("DEL", "lk");
        }
    }, {
        scope (exit) stop = true;
        foreach (_; 0 .. 3000)
            c.many(eval("if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0", ["lk"], "me"));
    });
    rep.want("locks deleted by a script that did not own them", lost, 0);
}

/// Commands put aside during a script keep their order within a connection.
private void order(ushort port, Report rep)
{
    immutable end = clock + 1;
    void scripts()
    {
        auto c = new Client(port);
        while (clock < end)
            c.many(eval(SPIN ~ "return 1", ["o1"], 3000));
    }

    void client(int w)
    {
        auto c = new Client(port);
        auto ks = ["o1"] ~ iota(6).map!(i => format("o%d:%d", w, i)).array;
        for (int n = 1; clock < end; n++)
        {
            // (o1 is everybody's: only that it is answered)
            auto got = c.many(ks.map!(k => [q("SET", k, n), q("GET", k), q("INCR", k), q("GET", k)]).join);
            auto want = ["OK", n.to!string, format(":%d", n + 1), (n + 1).to!string];
            foreach (i; 1 .. ks.length)
                if (got[4 * i .. 4 * i + 4].map!(r => r.toString).array != want)
                {
                    rep.want("order in a pipeline", got[4 * i .. 4 * i + 4].map!(r => r.toString).array, want);
                    return;
                }
        }
    }

    void delegate()[] jobs = [&scripts, &scripts];
    foreach (w; 0 .. 6)
        (int w) { jobs ~= () => client(w); }(w);
    together(rep, jobs);
}

/// An endless queue of scripts on a key still lets its other clients through.
private void fairness(Env e, ushort port, Report rep)
{
    auto waits = new Waits(e, true);
    scope (exit) waits.end();
    double worst, disk;
    int slow; // (a computer with much else to do may well make one wait; a queue that lets nobody through, every time)
    foreach (_; 0 .. 8) // a turn in which the disk itself made everybody wait tells nothing
    {
        auto w = new Busy(port, 8, 16, eval("for i=1,20 do redis.call('GET',KEYS[1]) end return 1", ["fair"]));
        sleep(100.msecs); // (until all of them queue)
        immutable t0 = clock;
        Client[4] cs;
        foreach (ref c; cs)
            c = new Client(port);
        worst = 0;
        foreach (i; 0 .. 60)
        {
            immutable t = clock;
            rep.want("SET behind scripts", cs[i % 4]("SET", "fair", i).toString, "OK");
            worst = max(worst, clock - t);
        }
        disk = waits.disks(t0);
        w.end(rep, "fairness");
        if (worst < FAIR || (disk < 0.1 && ++slow == 3))
            break;
        sleep(1.seconds);
    }
    if (worst >= FAIR)
        rep.fail(format("behind a queue of scripts a SET waits %.2f s, three times (the disk %.2f s)", worst, disk));
}

private void standalone(Env e, string name, ushort port, Report rep)
{
    immutable mode = name.endsWith("T4") ? "T4" : name[$ - 1 .. $], shards = mode[$ - 1 .. $].to!int;
    auto s = new Server(e.bin, format("%s/atomic-%s", e.dir, name), port, mode.options ~ ["--appendonly", "yes"]);
    if (name.startsWith("onecpu"))
        s.under = ["taskset", "-c", "0"];
    scope (exit) s.stop();
    s.start(true).up;
    isolation(port, 150, rep);
    lock(port, rep);
    order(port, rep);
    fairness(e, port, rep);
    auto c = new Client(port), k = new Client(port);
    if (name.startsWith("onecpu"))
        turns(port, rep);
    unending(port, shards, c, k, rep);

    // a blocked client never sees what a script pushed and took back
    foreach (i; 0 .. 4)
    {
        auto b = new Client(port);
        b.post(q("BLPOP", format("q%d", i), 0.4));
        eventually(() => k.info("clients", "blocked_clients") == "1", 300.msecs);
        rep.want("the script that takes back", c.many(eval("redis.call('RPUSH',KEYS[1],'x') for i=1,20000 do redis.call('LLEN',KEYS[1]) end return redis.call('LPOP',KEYS[1])",
                [format("q%d", i)]))[0].toString, "x");
        rep.want("BLPOP of what a script took back", b.read.toString, "nil");
    }
    // whole-keyspace commands inside a script, clients hopping meanwhile
    auto w = new Busy(port, 6, 8, iota(16).map!(i => q("SET", format("w%d", i), 1)).array);
    immutable n = c("DBSIZE").num;
    foreach (_; 0 .. 100)
    {
        auto r = c.many(eval("redis.call('GET',KEYS[1]) local n=redis.call('DBSIZE') redis.call('GET',KEYS[2]) return n", ["w1", "w2"]))[0];
        if (r.type != ':' || r.num < n)
            rep.fail(format("DBSIZE in a script: %s, there were %d", r, n));
    }
    w.end(rep, "DBSIZE");
    if (shards == 1) // MULTI/EXEC around a script: one unit
    {
        w = new Busy(port, 6, 8, q("INCR", "m"), eval("return redis.call('INCR',KEYS[1])", ["m"]));
        foreach (_; 0 .. 200)
        {
            auto r = c.atomic(q("GET", "m"), eval(SPIN ~ "return redis.call('GET',KEYS[1])", ["m"], 10), q("GET", "m"));
            if (r.a.length != 3 || r.a[0] != r.a[1] || r.a[0] != r.a[2])
                rep.fail("a transaction around a script saw " ~ r.toString);
        }
        w.end(rep, "MULTI");
    }
    // databases above 15 belong to the other protocols
    rep.want("SELECT 17 in a script", c.many(eval("redis.pcall('SELECT',17) redis.call('SET',KEYS[1],'here') return 1", ["sel"]))[0].toString, ":1");
    rep.want("SELECT 17 changed nothing", c("GET", "sel").toString, "here");
    // CLIENT PAUSE and the hold share the gate
    c("CLIENT", "PAUSE", 200, "WRITE");
    k.post(q("SET", "pz", 1));
    rep.want("a script during a pause", ask(port, eval("return redis.call('GET',KEYS[1])", ["none"]))[0].toString, "nil");
    rep.want("the paused write", k.read.toString, "OK");
    rep.want("PING", c("PING").toString, "PONG");
    if (!s.stop(15, 15.seconds))
        rep.fail("it does not stop");
    else
        rep.want("exit code", s.code, 0);
}

/// ... and not by luck: with one CPU each of them has its turn after a script or two. (With --threads up to
/// v0.13.15 200 SETs took many seconds, for the key was free only for an instant between two scripts.)
private void turns(ushort port, Report rep)
{
    double[] took;
    foreach (_; 0 .. 5)
    {
        auto w = new Busy(port, 8, 16, eval("for i=1,20 do redis.call('GET',KEYS[1]) end return 1", ["fair"]));
        scope (exit) w.end(rep, "turns");
        sleep(100.msecs);
        Client[4] cs;
        foreach (ref c; cs)
            c = new Client(port);
        immutable t = clock;
        foreach (i; 0 .. 200)
            rep.want("SET among scripts", cs[i % 4]("SET", "fair", i).toString, "OK");
        took ~= clock - t;
    }
    if (took.sort[3] > 1.5)
        rep.fail(format("200 SETs, one after the other, among a queue of scripts took %(%.1f, %) s", took));
}

/// A script without end: the server answers PING, holds the key's clients, obeys KILL.
private void unending(ushort port, int shards, Client c, Client k, Report rep)
{
    foreach (i; 0 .. shards * 2)
    {
        immutable key = format("kill%d", i);
        c.post(eval(HALF, [key]));
        auto g = held(port, key);
        immutable t = clock;
        rep.want("PING during a script", k("PING").toString, "PONG");
        if (clock - t >= 0.1)
            rep.fail(format("PING during a script took %.2f s", clock - t));
        g.timeout = 100.msecs; // (that it is not answered)
        try
            rep.fail("a held client was answered " ~ g.read.toString);
        catch (Exception)
        {
        }
        g.timeout = 10.seconds;
        rep.want("SCRIPT KILL", k("SCRIPT", "KILL").toString, "OK");
        auto r = c.read;
        if (!r.err || !r.s.canFind("killed"))
            rep.fail("a killed script answered " ~ r.toString);
        rep.want("the held GET, after the kill", g.read.toString, "half");
        rep.want("GET after the kill", ask(port, q("GET", key))[0].toString, "half");
    }
    if (!k("SCRIPT", "KILL").err)
        rep.fail("SCRIPT KILL without a script is not refused");
    // a pure computation touches no shard and holds nobody
    c.post(eval("while true do end", ["x"]));
    sleep(100.msecs); // (nothing tells that it has begun)
    immutable t = clock;
    foreach (i; 0 .. 20)
        rep.want("SET beside a computing script", k("SET", format("y%d", i), 1).toString, "OK");
    if (clock - t >= 0.5)
        rep.fail(format("20 SETs beside a computing script took %.2f s", clock - t));
    rep.want("SCRIPT KILL of a computing script", k("SCRIPT", "KILL").toString, "OK");
    c.read;
}

private void raft(Env e, string shards, ushort port, Report rep)
{
    auto r = new Raft(e, "atomicr" ~ shards, port, shards);
    scope (exit) r.stopAll();
    immutable lead = r.leader;
    r.level;
    immutable p = r.nodes[lead].port;
    isolation(p, 40, rep);
    order(p, rep);
    fairness(e, p, rep);
    // a follower's script reads one state while the log keeps coming
    auto f = new Client(r.nodes[(lead + 1) % 3].port, 20.seconds);
    auto w = new Busy(p, 6, 8, "abcd".map!(k => q("INCR", k)).array);
    rep.want("a follower's scripts that saw their key change", f.broken(100, eval(SAME, ["a"], 200)), 0);
    rep.want("a follower's long script that saw its key change", f.broken(1, eval(SAME, ["a"], 20_000)), 0);
    w.end(rep, "follower");
    r.level;
    auto get = "abcd".map!(k => q("GET", k)).array;
    rep.want("the follower's keys", f.many(get).to!string, ask(p, get).to!string);
    foreach (n; r.nodes)
        if (!n.stop(15, 15.seconds))
            rep.fail("a node does not stop");
}

int run(Env e)
{
    bool ok = true;
    foreach (i, name; e.args.length ? e.args[0].split(",") : ["alone1", "alone3", "alone4", "onecpu1", "raft1", "raft4"] ~ (e.bin.hasThreads ? ["aloneT4", "onecpuT4", "raftT4"] : null))
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 5 * i), t = clock;
        try
        {
            if (name.startsWith("raft"))
                raft(e, name[4 .. $], port, rep);
            else
                standalone(e, name, port, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(format("%s, %.0f s", name, clock - t)) == 0;
    }
    return !ok;
}
