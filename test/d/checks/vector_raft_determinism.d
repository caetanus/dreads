/// Vector sets under raft: the three nodes have the same rows and the same graph, to the byte. [SHARDS,...]
///
/// The log has the write itself and every node runs it, so VADD and VREM must depend on nothing but
/// what is there and their arguments. A mixed load (q8, f32, bin, REDUCE; updates, removals,
/// attributes) on the leader; then a node that lost everything comes back when the log no longer
/// has it all, and gets the graph with the leader's snapshot; then more writes.
module checks.vector_raft_determinism;

import lib;
import std.math : cos, log, PI, sqrt;
import std.random : Random, uniform, uniform01;

private enum KEYS = ["{v}q8", "{v}f32", "{v}bin", "{v}red"];
private enum DIM = 24, NAMES = 500;

private string fp32(float[] v) { return cast(string) (cast(const(ubyte)[]) v).idup; }

private void load(Client c, int seed, int rounds)
{
    auto rnd = Random(seed);
    float gauss() { return cast(float)(sqrt(-2 * log(1 - uniform01(rnd))) * cos(2 * PI * uniform01(rnd))); }
    string any() { return format("e%d", uniform(0, NAMES, rnd)); }

    string[][] cmds;
    foreach (i; 0 .. rounds)
    {
        foreach (k; KEYS)
        {
            auto v = fp32(iota(DIM).map!(_ => gauss()).array);
            immutable name = format("e%d", i % NAMES); // (some are updates)
            if (k == "{v}red")
                cmds ~= q("VADD", k, "REDUCE", 8, "FP32", v, name, "SETATTR", format(`{"i":%d}`, i));
            else
                cmds ~= q("VADD", k, "FP32", v, name) ~ (k == "{v}f32" ? ["NOQUANT"] : k == "{v}bin" ? ["BIN"] : []) ~ q("M", 8);
            if (i % 4 == 0)
                cmds ~= q("VREM", k, any());
            if (i % 9 == 0)
                cmds ~= q("VSETATTR", k, any(), format(`{"z":%d}`, i));
        }
        if (cmds.length > 2000 || i == rounds - 1)
        {
            foreach (a; c.many(cmds))
                if (a.err)
                    throw new Exception("a write: " ~ a.toString);
            cmds = null;
        }
    }
}

/// All that a node tells of a set: by what was asked.
private string[string] state(ushort port, string key)
{
    auto c = new Client(port, 20.seconds);
    scope (exit) c.close();
    string[string] r;
    auto info = c("VINFO", key).a;
    for (size_t i; i + 1 < info.length; i += 2)
        if (info[i] != "vset-uid")
            r["VINFO " ~ info[i].s] = info[i + 1].toString;
    auto names = c("VRANGE", key, "-", "+", -1).a.map!(n => n.s).array;
    foreach (what; [["VEMB", "RAW"], ["VLINKS", "WITHSCORES"], ["VGETATTR"]])
        foreach (i, a; c.many(names.map!(n => [what[0], key, n] ~ what[1 .. $]).array))
            r[what[0] ~ " " ~ names[i]] = a.toString;
    auto near = fp32(iota(key == "{v}red" ? 8 : DIM).map!(j => .1f * j).array);
    r["VSIM"] = c("VSIM", key, "FP32", near, "COUNT", 25, "WITHSCORES").toString;
    return r;
}

private void equal(Raft r, int lead, string when, Report rep)
{
    r.level(40.seconds);
    foreach (k; KEYS)
    {
        auto want = state(r.nodes[lead].port, k);
        if (want.length < 3 * NAMES / 2)
            rep.fail(format("%s: the leader has little in %s: %d answers", when, k, want.length));
        foreach (i, n; r.nodes)
        {
            if (i == lead)
                continue;
            auto got = state(n.port, k);
            auto wrong = (want.keys ~ got.keys.filter!(x => x !in want).array).filter!(x => got.get(x, "nothing") != want.get(x, "nothing")).array.sort.array;
            if (wrong.length)
                rep.fail(format("%s: node %d, %s: %d of %d answers differ: %-(%s, %)", when, i, k, wrong.length, want.length,
                        wrong.map!(w => w.split(" ")[0]).uniq));
        }
    }
}

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    auto r = new Raft(e, "vraft", port, sh);
    scope (exit) r.stopAll();
    try
    {
        immutable lead = r.leader, victim = (lead + 1) % 3;
        auto c = new Client(r.nodes[lead].port, 20.seconds);
        load(c, 42, NAMES * 5 / 3);
        equal(r, lead, "from the log", rep);
        r.nodes[victim].stop();
        load(c, 7, 300);
        r.compact(lead);
        r.nodes[victim].start(true).up;
        equal(r, lead, "from a snapshot", rep);
        load(c, 99, 200);
        equal(r, lead, "writes after the snapshot", rep);
        rep.want("the leader is still", r.leader, lead);
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(sh ~ " shard(s), rows and graphs of vector sets") == 0;
}

int run(Env e)
{
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"])
        ok &= one(e, s, cast(ushort)(e.port + 10 * i));
    return !ok;
}
