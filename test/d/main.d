/// dtest NAME BIN DIR PORT [ARGS...]: one of the checks in checks/, against a server binary.
/// To build it (into bin/): dub build --root=test/d --compiler=ldc2 -b tests
module main;

import lib;
import std.stdio : stderr;

/// (a check is a module here with `int run(Env)`, 0 when all is well)
enum names = [
    "accept_burst", "acl_shards", "amqp_conformance", "amqp_ext_probe", "amqp10_answers", "amqp_answers", "mqtt_answers", "amqp_churn", "amqp_confirmed", "amqp_delete", "amqp_idle", "amqp_solo", "amqp_redeclare", "amqp_fights", "amqp_same_name", "amqp_seen", "amqp_stop", "amqp_topology", "amqp_tx", "amqp_full", "amqp_unacked",
    "aof_acl_sharded", "aof_crash", "aof_flushall_sharded", "aof_relayout", "aof_relayout_crash", "aof_rewrite", "blocking_many",
    "cluster", "conformance", "cross_keys", "dash_shards", "dash_skins", "management", "effects", "forms", "ft_agg_diff", "ft_beside", "ft_diff", "ft_explain_diff",
    "ft_geo_diff", "ft_hl_diff", "ft_hybcur_diff", "ft_hybrid_diff", "ft_json_diff", "ft_lang_diff", "ft_phon_diff",
    "ft_shape_diff", "ft_stem_diff", "ft_text_diff", "ft_vec_diff", "ft_vec_persist", "function_persist", "glob_diff",
    "json_diff", "kafka_diff", "kafka_flex_fuzz", "kafka_fuzz", "kafka_golib_conformance", "kafka_many", "kafka_cursor", "big_list", "kafka_v2_fuzz",
    "lazyfree_sharded", "migrate", "maxmemory_sharded", "mqtt_conformance", "mqtt_moves", "mqtt_persist", "mqtt_queue", "mqtt_ws",
    "multi_queue", "net_stream", "one_per_port", "wrong_nodes", "client_shards", "key_events", "inline_quotes", "requirepass", "acl_rules", "acl_cats", "acl_reach", "skin_login", "skin_rights", "aof_config", "aof_auto", "client_limits", "client_pause", "slowlog", "slow_readers", "config_rewrite", "monitor", "fair_reads", "long_lists", "big_values", "scan", "huge_numbers", "info_fields", "echoed_names", "cut_short", "bad_bytes", "expiry_sweep", "waiting_gone", "beside_waiter", "digest", "new_commands", "hotkeys", "read_limits", "idmp", "odd_numbers", "stream_trims", "claim_reads", "ft_options", "debug_words", "admin_words", "word_errors", "watch_flush", "deadline_moved", "raft_fields", "raft_grown", "skins_grown", "kafka_txn", "kafka_groups", "kafka_reads", "kafka_cut", "kafka_retention", "kafka_twice", "ports_together", "incr_field_time", "field_times_over", "gone_names", "script_answers", "start_order", "aof_powerloss", "eviction", "ephemeral", "skin_dbs", "raft_port", "odd_args", "raft_bigwrites", "raft_blocking", "raft_cutoff", "raft_election", "raft_rejoin", "raft_expiry", "raft_failover",
    "raft_history", "raft_maxmemory", "raft_mixed", "raft_pipeline", "raft_powerloss", "raft_replay", "raft_script", "raft_skins",
    "raft_slowdisk", "raft_snapdel", "raft_snapshot", "raft_spop", "raft_streams", "raft_tx", "reply_suppress",
    "resp3", "resp_diff", "restore_from", "script_among", "script_atomic", "script_beside", "script_owner", "script_parts", "script_sharded", "script_words", "shard_big_replies", "shard_memory",
    "sqs_conformance", "sqs_confirmed", "sqs_patient", "sqs_retention", "sqs_sweep", "crowd_asks", "kafka_confirmed", "stream_pending", "term_under_load", "threads_memory", "threads_policy", "threads_tls", "tls_stream", "tracking",
    "vector_conformance", "vector_raft_determinism", "vfilter_diff", "watch", "while_script"
];

private extern (C) void late(int) nothrow @nogc @system
{
    import core.sys.linux.execinfo : backtrace, backtrace_symbols_fd;
    import core.sys.posix.unistd : _exit, write;

    enum text = "FAIL not over in time; it was here, ";
    write(1, text.ptr, text.length);
    write(1, doing.ptr, doing.length);
    write(1, "\n".ptr, 1);
    void*[40] at;
    backtrace_symbols_fd(at.ptr, backtrace(at.ptr, 40), 1);
    _exit(1);
}

/// With DTEST_LIMIT=SECONDS in its environment a check that takes longer ends, and says where it was.
int main(string[] a)
{
    import core.sys.posix.signal : SIGALRM, signal;
    import core.sys.posix.unistd : alarm;
    import std.path : absolutePath;
    import std.process : environment;
    import vibe.core.core : exitEventLoop, runEventLoop, runTask;

    if (a.length < 5 || !names.canFind(a[1]))
    {
        stderr.writeln("usage: dtest NAME BIN DIR PORT [ARGS...]\n", names.join(" "));
        return 2;
    }
    auto e = Env(a[2].absolutePath, a[3].absolutePath, a[4].to!ushort, a[5 .. $]);
    Shared.read(environment.get("DTEST_SHARED"));
    signal(SIGALRM, &late);
    alarm(environment.get("DTEST_LIMIT", "0").to!uint);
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
    Server.letGo();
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
