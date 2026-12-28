/// appendfsync always: what a client was told is done is there after a power loss. [SHARDS,...]
///
/// Clients write single commands, pipelines, transactions, scripts and keys of other shards, while the
/// log is rewritten; then the power goes. Files come back as of their last sync, their names as of the
/// directory's ("synced") or as of now ("live"). Once with the option from the start, once with it and
/// the log itself turned on by CONFIG SET. With `everysec` the same must lose something, or the check
/// sees nothing.
module checks.aof_powerloss;

import lib, power, raw, state;

private void writers(Server s, Report rep, ref string[string] told, bool rewrites)
{
    bool stop;
    Task[] ts;
    foreach (w; 0 .. 6)
        (int w) {
            ts ~= guard(rep, () {
                auto c = new Client(s.port, 20.seconds);
                for (int i; !stop; i++)
                {
                    immutable v = i.to!string;
                    string k(int j) { return format("%d:%d:%d", w, i, j); }
                    string[][] cmds;
                    size_t[] at;
                    if (w % 3 == 0)
                        cmds = [q("SET", k(0), v)];
                    else if (w % 3 == 1)
                        cmds = iota(8).map!(j => q("SET", k(j), v)).array;
                    else
                        cmds = [q("MULTI"), q("SET", k(0), v), q("SET", k(1), v), q("EXEC"), // (T mode has no scripts)
                            s.opts.canFind("--threads") ? q("SET", k(2), v)
                                : q("EVAL", "return redis.call('SET', KEYS[1], ARGV[1])", 1, k(2), v)];
                    foreach (r; c.many(cmds))
                        if (r.err)
                            throw new Exception(r.toString);
                    foreach (j; 0 .. w % 3 == 0 ? 1 : w % 3 == 1 ? 8 : 3)
                        told[k(j)] = v;
                }
            });
        }(w);
    sleep(400.msecs);
    if (rewrites)
        foreach (_; 0 .. 2)
        {
            auto c = new Client(s.port, 20.seconds);
            c("BGREWRITEAOF");
            rep.want("the rewrite", c.rewritten, "ok");
            sleep(200.msecs);
        }
    stop = true;
    foreach (t; ts)
        t.join();
}

private void one(Env e, string mode, ushort port, Report rep)
{
    foreach (k, how; ["synced", "live", "config", "everysec"])
    {
        auto s = new Server(e.bin, format("%s/power-%d-%s", e.dir, port, how), cast(ushort)(port + 10 * k), spread(mode));
        scope (exit) s.stop();
        immutable log = ["--appendonly", "yes"], later = how == "config" && mode[0] != 't';
        if (!later)
            s.opts ~= log ~ ["--appendfsync", how == "everysec" ? how : "always"];
        s.onDisk;
        s.start(true).up;
        auto c = new Client(s.port, 20.seconds);
        if (how == "config")
        {
            rep.want("CONFIG SET", c("CONFIG", "SET", "appendfsync", "ALWAYS").toString, "OK");
            if (later)
                rep.want("CONFIG SET", c("CONFIG", "SET", "appendonly", "yes").toString, "OK");
        }
        rep.want("CONFIG GET", c("CONFIG", "GET", "appendfsync").toString, "[appendfsync, " ~ (how == "everysec" ? how : "always") ~ "]");
        string[string] told;
        writers(s, rep, told, how != "everysec");
        s.stop();
        s.cutPower(how == "live" ? how : "synced");
        s.env = null;
        if (later)
            s.opts ~= log;
        s.start().up;
        auto keys = told.keys;
        auto got = new Client(s.port, 20.seconds).many(keys.map!(k => q("GET", k)).array);
        immutable lost = iota(keys.length).count!(i => got[i].toString != told[keys[i]]);
        note(format("%s %s: %d of %d lost", mode, how, lost, keys.length));
        if (keys.length < 500)
            rep.fail(format("%s: only %d writes", how, keys.length));
        if (how == "everysec" ? lost == 0 : lost != 0)
            rep.fail(format("%s: %d of %d writes lost", how, lost, keys.length));
    }
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
