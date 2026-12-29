module dreads.ftconfig;

// FT.CONFIG GET / SET / HELP (F7): the Query Engine's runtime parameters with
// redis:8's names, descriptions and defaults (as FT.CONFIG HELP * shows them on
// the wire — black box). DEFAULT_DIALECT drives the query dialect; the rest
// are kept and echoed (dreads has no fork GC, worker pool or coordinator to
// tune). Process-wide, like redis:8's (the shards share one table).

import core.atomic : cas, atomicStore;
import dreads.commands : appendSanitized;
import dreads.mem : ByteBuffer;
import dreads.resp;
import dreads.commands : eqICKeyword, parseLong;

enum CK : ubyte
{
    ro, // not modifiable at runtime
    uint_, // a non-negative integer
    bool_, // true / false
    scorer, // a scorer name
    ontimeout, // return / fail
    onoom, // return / fail / ignore
    pwd, // shown masked
    excess, // SET answers +EXCESSARGS (as redis:8 does)
    limit, // a count, -1 = unlimited
    dialect, // 1..4
    pos, // a positive integer
}

struct FtConf
{
    string name, desc, defval;
    CK kind;
}

private immutable FtConf[] gConfDefs = [
    FtConf("EXTLOAD", "Load extension scoring/expansion module", null, CK.ro),
    FtConf("NOGC", "Disable garbage collection (for this process)", "false", CK.ro),
    FtConf("MINPREFIX", "Set the minimum prefix for expansions (`*`)", "2", CK.uint_),
    FtConf("MINSTEMLEN", "Set the minimum word length to stem (default 4)", "4", CK.uint_),
    FtConf("FORKGC_SLEEP_BEFORE_EXIT", "set the amount of seconds for the fork GC to sleep before exists, should always be set to 0 (other then on tests).", "0", CK.uint_),
    FtConf("MAXDOCTABLESIZE", "Maximum runtime document table size (for this process)", "1000000", CK.ro),
    FtConf("MAXSEARCHRESULTS", "Maximum number of results from ft.search command", "1000000", CK.limit),
    FtConf("MAXAGGREGATERESULTS", "Maximum number of results from ft.aggregate command", "unlimited", CK.limit),
    FtConf("MAX_AGGREGATE_GROUPS", "Maximum number of GROUPBY groups materialized by ft.aggregate command", "1000000", CK.uint_),
    FtConf("MAXEXPANSIONS", "Maximum prefix expansions to be used in a query", "200", CK.uint_),
    FtConf("MAXPREFIXEXPANSIONS", "Maximum prefix expansions to be used in a query", "200", CK.uint_),
    FtConf("TIMEOUT", "Query (search) timeout", "500", CK.uint_),
    FtConf("_MAX_FOREGROUND_TIMEOUT_LIMIT", "Maximum allowed value (ms) for search-timeout and per-query TIMEOUT when workers are disabled (0 = unlimited)", "60000", CK.uint_),
    FtConf("WORKERS", "Number of worker threads to use for query processing and background tasks. Default is 0. This configuration also affects the number of connections per shard. See CONN_PER_SHARD.", "16", CK.uint_),
    FtConf("MIN_OPERATION_WORKERS", "Number of worker threads to use for background tasks when the server is in an operation event. Default is 4", "4", CK.uint_),
    FtConf("WORKER_THREADS", "Deprecated, see WORKERS and MIN_OPERATION_WORKERS", "0", CK.ro),
    FtConf("MT_MODE", "Deprecated, see WORKERS and MIN_OPERATION_WORKERS", "MT_MODE_OFF", CK.ro),
    FtConf("TIERED_HNSW_BUFFER_LIMIT", "Use for setting the buffer limit threshold for vector similarity tiered HNSW index, so that if we are using WORKERS for indexing, and the number of vectors waiting in the buffer to be indexed exceeds this limit, we insert new vectors directly into HNSW", "1024", CK.ro),
    FtConf("PRIVILEGED_THREADS_NUM", "Deprecated. See `WORKERS_PRIORITY_BIAS_THRESHOLD`", "1", CK.ro),
    FtConf("WORKERS_PRIORITY_BIAS_THRESHOLD", "The number of high priority tasks to be executed at any given time by the worker thread pool, before executing low priority tasks. After this number of high priority tasks are being executed, the worker thread pool will execute high and low priority tasks alternately.", "1", CK.ro),
    FtConf("FRISOINI", "Path to Chinese dictionary configuration file (for Chinese tokenization)", null, CK.ro),
    FtConf("DEFAULT_SCORER", "Default scorer to use when no scorer is specified in queries", "BM25STD", CK.scorer),
    FtConf("ON_TIMEOUT", "Action to perform when search timeout is exceeded (choose RETURN or FAIL)", "return", CK.ontimeout),
    FtConf("GCSCANSIZE", "Scan this many documents at a time during every GC iteration", "100", CK.uint_),
    FtConf("MIN_PHONETIC_TERM_LEN", "Minimum length of term to be considered for phonetic matching", "3", CK.uint_),
    FtConf("GC_POLICY", "gc policy to use (DEFAULT/LEGACY)", "fork", CK.ro),
    FtConf("FORK_GC_RUN_INTERVAL", "interval (in seconds) in which to run the fork gc (relevant only when fork gc is used)", "30", CK.uint_),
    FtConf("FORK_GC_CLEAN_THRESHOLD", "the fork gc will only start to clean when the number of not cleaned document will exceed this threshold", "100", CK.uint_),
    FtConf("FORK_GC_RETRY_INTERVAL", "interval (in seconds) in which to retry running the forkgc after failure.", "5", CK.uint_),
    FtConf("FORK_GC_CLEAN_NUMERIC_EMPTY_NODES", "clean empty nodes from numeric tree", "true", CK.excess),
    FtConf("_FORK_GC_CLEAN_NUMERIC_EMPTY_NODES", "clean empty nodes from numeric tree", "true", CK.bool_),
    FtConf("UNION_ITERATOR_HEAP", "minimum number of iterators in a union from which the iterator willswitch to heap based implementation.", "20", CK.uint_),
    FtConf("CURSOR_MAX_IDLE", "max idle time allowed to be set for cursor, setting it height might cause high memory consumption.", "300000", CK.uint_),
    FtConf("INDEX_CURSOR_LIMIT", "Max number of cursors for a given index that can be opened inside of a shard. Default is 128", "128", CK.uint_),
    FtConf("NO_MEM_POOLS", "Set RediSearch to run without memory pools", "false", CK.ro),
    FtConf("PARTIAL_INDEXED_DOCS", "Enable commands filter which optimize indexing on partial hash updates", "false", CK.ro),
    FtConf("UPGRADE_INDEX", "Relevant only when loading an v1.x rdb, specify argument for upgrading the index.", "Upgrade config for upgrading", CK.ro),
    FtConf("_NUMERIC_COMPRESS", "Enable legacy compression of double to float.", "false", CK.bool_),
    FtConf("_FREE_RESOURCE_ON_THREAD", "Determine whether some index resources are free on a second thread.", "true", CK.bool_),
    FtConf("_PRINT_PROFILE_CLOCK", "Disable print of time for ft.profile. For testing only.", "true", CK.bool_),
    FtConf("RAW_DOCID_ENCODING", "Disable compression for DocID inverted index. Boost CPU performance.", "false", CK.ro),
    FtConf("_NUMERIC_RANGES_PARENTS", "Keep numeric ranges in numeric tree parent nodes of leafs for `x` generations.", "0", CK.uint_),
    FtConf("DEFAULT_DIALECT", "Set RediSearch default dialect version through the lifetime of the server.", "1", CK.dialect),
    FtConf("VSS_MAX_RESIZE", "Set RediSearch vector indexes max resize (in bytes).", "0", CK.uint_),
    FtConf("MULTI_TEXT_SLOP", "Set RediSearch delta used to increase positional offsets between array slots for multi text values.Can control the level of separation between phrases in different array slots (related to the SLOP parameter of ft.search command)", "100", CK.ro),
    FtConf("BG_INDEX_SLEEP_GAP", "The number of iterations to run while performing background indexing before we call usleep(1) (sleep for 1 micro-second) and make sure that we allow redis process other commands.", "100", CK.ro),
    FtConf("_PRIORITIZE_INTERSECT_UNION_CHILDREN", "Intersection iterator orders the children iterators by their relative estimated number of results in ascending order, so that if we see first iterators with a lower count of results we will skip a larger number of results, which translates into faster iteration. If this flag is set, we use this optimization in a way where union iterators are being factorize by the number of their own children, so that we sort by the number of children times the overall estimated number of results instead.", "false", CK.bool_),
    FtConf("ENABLE_UNSTABLE_FEATURES", "Enable unstable features.", "false", CK.bool_),
    FtConf("_BG_INDEX_MEM_PCT_THR", "Set the percentage of memory usage threshold (out of maxmemory) at which background indexing will stop. The default is 100 percent.", "100", CK.uint_),
    FtConf("BM25STD_TANH_FACTOR", "Set the BM25STD.TANH stretch factor. This is an integer value that divides the argument of the tanh function that is used to normalize the score computed by the BM25STD scorer.The default value is 4.", "4", CK.uint_),
    FtConf("_BG_INDEX_OOM_PAUSE_TIME", "Set the time (in seconds) given to the background indexing thread to sleep when it reaches the memory limit, giving time to reallocate memory.The default value is 5 seconds in Redis Enterprise, 0 in Redis OS.", "0", CK.uint_),
    FtConf("INDEXER_YIELD_EVERY_OPS", "The number of operations to perform before yielding to Redis during indexing while loading", "1000", CK.uint_),
    FtConf("BG_INDEX_SLEEP_DURATION_US", "Sleep duration in microseconds during background indexing periodic sleep (max 999999, usleep POSIX limit)", "1", CK.uint_),
    FtConf("ON_OOM", "Action to perform when search OOM is exceeded (choose RETURN, FAIL or IGNORE)", "return", CK.onoom),
    FtConf("_MIN_TRIM_DELAY_MS", "Minimum delay before checking trimming state after slot migration (in milliseconds)", "2000", CK.uint_),
    FtConf("_MAX_TRIM_DELAY_MS", "Maximum delay before enabling trimming after slot migration (in milliseconds)", "5000", CK.uint_),
    FtConf("_TRIMMING_STATE_CHECK_DELAY_MS", "Delay between trimming state checks (in milliseconds)", "100", CK.uint_),
    FtConf("_SIMULATE_IN_FLEX", "Simulate working under Flex conditions. This is used for testing only.", "false", CK.ro),
    FtConf("search-disk-drop-read-cache", "Drop OS read cache after each SpeedB read (yes/no, default no)", "false", CK.ro),
    FtConf("search-disk-use-direct-reads", "Use O_DIRECT for SpeedB reads (yes/no, default no)", "false", CK.ro),
    FtConf("PARTITIONS", "Number of RediSearch partitions to use", "AUTO", CK.ro),
    FtConf("CLUSTER_TIMEOUT", "Cluster synchronization timeout", "0", CK.pos),
    FtConf("OSS_GLOBAL_PASSWORD", "Deprecated, Global oss cluster password that will be used to connect to other shards", "Password: *******", CK.pwd),
    FtConf("CONN_PER_SHARD", "Number of connections to each shard in the cluster. Default to 0. If 0, the number of connections is set to `WORKERS` + 1.", "0", CK.uint_),
    FtConf("CURSOR_REPLY_THRESHOLD", "Maximum number of replies to accumulate before triggering `_FT.CURSOR READ` on the shards", "1", CK.uint_),
    FtConf("SEARCH_THREADS", "Sets the number of search threads in the coordinator thread pool", "20", CK.ro),
    FtConf("SEARCH_IO_THREADS", "Sets the number of I/O threads in the coordinator", "1", CK.ro),
    FtConf("TOPOLOGY_VALIDATION_TIMEOUT", "Sets the timeout for topology validation (in milliseconds). After this timeout, any pending requests will be processed, even if the topology is not fully connected. Default is 30000 (30 seconds). 0 means no timeout.", "30000", CK.uint_),
    FtConf("CONNECT_TIMEOUT", "Sets the per-attempt timeout for inter-shard connection setup (in milliseconds). Bounds the TCP+TLS handshake so a blackholed SYN does not stall a connection indefinitely. Default is 10000 (10 seconds). 0 disables the timeout.", "10000", CK.uint_),
];

/// The current values (null = the default), guarded by a spin flag: FT.CONFIG
/// runs on any shard's thread.
private __gshared const(char)[][gConfDefs.length] gConfVals;
private shared bool gConfLock;

private void lock() @nogc nothrow @trusted
{
    while (!cas(&gConfLock, false, true))
    {
    }
}

private void unlock() @nogc nothrow @trusted
{
    atomicStore(gConfLock, false);
}

private const(char)[] valueAt(size_t i) @nogc nothrow @trusted
{
    auto v = gConfVals[i];
    return v.ptr is null ? gConfDefs[i].defval : v;
}

private ptrdiff_t find(scope const(char)[] name) @nogc nothrow
{
    static char low(char c) @nogc nothrow pure @safe
    {
        return c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c;
    }

    foreach (i, ref c; gConfDefs)
    {
        if (c.name.length != name.length)
            continue;
        bool eq = true;
        foreach (k, ch; name)
            if (low(ch) != low(c.name[k]))
            {
                eq = false;
                break;
            }
        if (eq)
            return cast(ptrdiff_t) i;
    }
    return -1;
}

private void repName(ref ByteBuffer o, scope const(char)[] n) @nogc nothrow
{
    repSimple(o, n);
}

private void repValue(ref ByteBuffer o, scope const(char)[] v) @nogc nothrow
{
    if (v.ptr is null)
        repNullBulk(o);
    else
        repBulk(o, v);
}

/// FT.CONFIG GET|SET|HELP ...
void ftConfig(const(RVal)[] args, ref ByteBuffer o) @nogc nothrow @trusted
{
    if (args.length == 0)
    {
        o.append("-ERR wrong number of arguments for 'FT.CONFIG' command\r\n");
        return;
    }
    auto sub = args[0].str;
    immutable r3 = gRespProto >= 3;
    if (eqICKeyword(sub, "GET") || eqICKeyword(sub, "HELP"))
    {
        immutable help = eqICKeyword(sub, "HELP");
        if (args.length != 2)
        {
            o.append(help ? "-ERR wrong number of arguments for 'FT.CONFIG|HELP' command\r\n"
                    : "-ERR wrong number of arguments for 'FT.CONFIG|GET' command\r\n");
            return;
        }
        immutable all = args[1].str == "*";
        immutable one = all ? -1 : find(args[1].str);
        immutable n = all ? gConfDefs.length : one >= 0 ? 1 : 0;
        if (r3)
            repMapHeader(o, n);
        else
            repArrayHeader(o, n);
        lock();
        scope (exit)
            unlock();
        foreach (i, ref c; gConfDefs)
        {
            if (!all && cast(ptrdiff_t) i != one)
                continue;
            if (!r3)
                repArrayHeader(o, help ? 5 : 2);
            repName(o, c.name);
            if (help)
            {
                if (r3)
                    repMapHeader(o, 2);
                repSimple(o, "Description");
                repSimple(o, c.desc);
                repSimple(o, "Value");
            }
            repValue(o, valueAt(i));
        }
        return;
    }
    if (eqICKeyword(sub, "SET"))
    {
        if (args.length < 3)
        {
            o.append("-SEARCH_PARSE_ARGS Expected an argument, but none provided\r\n");
            return;
        }
        immutable i = find(args[1].str);
        if (i < 0)
        {
            o.append("-SEARCH_OPTION_INVALID Invalid option\r\n");
            return;
        }
        auto c = &gConfDefs[i];
        auto v = args[2].str;
        if (c.kind == CK.ro)
        {
            o.append("-SEARCH_OPTION_BAD Not modifiable at runtime\r\n");
            return;
        }
        if (c.kind == CK.excess || args.length > 3)
        {
            o.append("+EXCESSARGS\r\n");
            return;
        }
        const(char)[] nv = v;
        long n;
        final switch (c.kind)
        {
        case CK.ro, CK.excess:
            break;
        case CK.uint_, CK.pos, CK.dialect, CK.limit:
            if (!parseLong(v, n))
            {
                o.append("-SEARCH_PARSE_ARGS Could not convert argument to expected type\r\n");
                return;
            }
            if (c.kind == CK.limit && n < 0)
                nv = "unlimited";
            else if (c.kind == CK.dialect && n > 4)
            {
                o.append("-SEARCH_VALUE_BAD Default dialect version cannot be higher than 4\r\n");
                return;
            }
            else if (n < 0 || ((c.kind == CK.pos || c.kind == CK.dialect) && n < 1))
            {
                o.append("-SEARCH_PARSE_ARGS Value is outside acceptable bounds\r\n");
                return;
            }
            break;
        case CK.bool_:
            if (eqICKeyword(v, "TRUE"))
                nv = "true";
            else if (eqICKeyword(v, "FALSE"))
                nv = "false";
            else
            {
                o.append("-SEARCH_PARSE_ARGS Could not convert argument to expected type\r\n");
                return;
            }
            break;
        case CK.scorer:
            {
                import dreads.ftindex : ftKnownScorer, Scorer;

                Scorer sc;
                if (!ftKnownScorer(v, sc))
                {
                    o.append("-SEARCH_VALUE_BAD Invalid default scorer value\r\n");
                    return;
                }
                break;
            }
        case CK.ontimeout:
            if (!(eqICKeyword(v, "RETURN") || eqICKeyword(v, "FAIL")))
            {
                o.append("-SEARCH_VALUE_BAD Invalid ON_TIMEOUT value\r\n");
                return;
            }
            break;
        case CK.onoom:
            if (!(eqICKeyword(v, "RETURN") || eqICKeyword(v, "FAIL") || eqICKeyword(v, "IGNORE")))
            {
                o.append("-SEARCH_VALUE_BAD Invalid ON_OOM value\r\n");
                return;
            }
            break;
        case CK.pwd:
            repSimple(o, "OK");
            return; // (always shown masked)
        }
        lock();
        {
            import core.stdc.stdlib : malloc, free;
            import core.stdc.string : memcpy;

            auto old = gConfVals[i];
            auto p = cast(char*) malloc(nv.length + 1);
            assert(p !is null, "out of memory");
            memcpy(p, nv.ptr, nv.length);
            gConfVals[i] = p[0 .. nv.length];
            if (old.ptr !is null)
                free(cast(void*) old.ptr);
            if (c.kind == CK.dialect)
            {
                import dreads.ftindex : gFtDefaultDialect;

                gFtDefaultDialect = cast(int) n;
            }
        }
        unlock();
        repSimple(o, "OK");
        return;
    }
    o.append("-ERR unknown subcommand '");
    appendSanitized(o, sub);
    o.append("'. Try FT.CONFIG HELP.\r\n");
}
