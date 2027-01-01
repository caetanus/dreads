/// Scripts are kept by their own thread, values by the shards': neither may end up in the other's memory. [MODE,...]
///
/// Scripts are loaded and forgotten while values of the same sizes are written and read back. Meanwhile
/// FUNCTION is asked what there is, which that thread answers, and every key's place is looked at.
module checks.script_beside;

import lib, raw, state, threads;
import std.path : buildPath;

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("beside-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;

    static immutable int[] sizes = [1, 20, 40, 90, 200, 400];
    immutable until = clock + 5;
    long loads, reads;
    Task[] ts;
    foreach (k; 0 .. 2)
        (int k) {
            ts ~= guard(rep, () {
                auto c = new Client(port);
                for (int n; clock < until; n++)
                {
                    auto src = (int i) => format("return '%d-%d-%d%s'", k, n, i, "x".replicate(sizes[(n + i) % $]));
                    auto rs = c.many(iota(50).map!(i => q("SCRIPT", "LOAD", src(i))).array);
                    foreach (r; rs)
                        if (r.s.length != 40)
                            throw new Exception("SCRIPT LOAD answered " ~ r.toString);
                    loads += rs.length;
                    if (n % 10 == 9)
                        c("SCRIPT", "FLUSH");
                }
            });
        }(k);
    foreach (k; 0 .. 4)
        (int k) {
            ts ~= guard(rep, () {
                auto c = new Client(port);
                for (int n; clock < until; n++)
                {
                    auto key = (int i) => format("c%d:%d", k, (n * 60 + i) % 3000);
                    auto val = (int i) => format("%d.%d.%s", k, n, "v".replicate(sizes[(n * 7 + i) % $]));
                    c.many(iota(60).map!(i => q("SET", key(i), val(i))).array);
                    foreach (int i, r; c.many(iota(60).map!(i => q("GET", key(i))).array))
                        if (r.s != val(i))
                            throw new Exception(format("%s holds %s, not %s", key(i), r.toString, val(i)));
                    reads += 60;
                }
            });
        }(k);
    long asked;
    foreach (k; 0 .. 3)
        (int k) {
            ts ~= guard(rep, () {
                auto c = new Client(port);
                while (clock < until)
                {
                    foreach (i, r; c.many([q("FUNCTION", "STATS"), q("FUNCTION", "LIST"), q("FUNCTION", "DUMP"), q("DBSIZE"), q("SCAN", 0)]))
                        if (r.err)
                            throw new Exception(format("%d: %s", i, r));
                    asked++;
                }
            });
        }(k);
    foreach (t; ts)
        t.join;
    rep.want("FUNCTION went on", asked > 50, true);
    note(format("%d scripts loaded, %d values read back", loads, reads));
    rep.want("both went on", loads > 500 && reads > 500, true);
    rep.want("the server is up", new Client(port)("PING").toString.canFind("PONG"), true);
}

int run(Env e) { return eachMode(e, e.withThreads("1", "4"), 1, &one); }
