/// What FT.HYBRID and the KNN of FT.SEARCH say to options that are wrong, twice there or do not go together, and
/// how many NOSORT gives, and FT.CREATE's INDEXALL: as redis 8.10.2 answered. [MODE,...]
module checks.ft_options;

import lib, modes;
import std.string : chompPrefix;

private string point(float[2] p) { return (cast(immutable(char)*) p.ptr)[0 .. 8].idup; }

/// An error, or "GIVEN of TOTAL".
private string brief(R)(R r, bool hybrid)
{
    if (r.a.length == 0)
        return r.toString.chompPrefix("-");
    return hybrid ? format("%d of %d", r.a[3].a.length, r.a[1].num) : format("%d of %d", r.a.length - 1, r.a[0].num);
}

private void one(Report rep, ushort port)
{
    auto c = new Client(port, 20.seconds);
    c("FT.CREATE i SCHEMA t TEXT g TAG n NUMERIC v VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2 f VECTOR FLAT 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2".split(" "));
    foreach (k; 1 .. 21)
        c("HSET", format("d%d", k), "t", k % 2 ? "red shoe" : "blue hat", "g", k % 3 ? "x" : "y", "n", k, "v", point([k, 1]), "f", point([k, 2]));
    eventually(() => brief(c("FT.SEARCH", "i", "*", "NOCONTENT", "LIMIT", 0, 100), false) == "20 of 20");
    immutable at = point([3, 1]);
    foreach (x; HYBRID)
        rep.want("FT.HYBRID " ~ x[0], brief(c(q("FT.HYBRID", "i", "SEARCH", "red", "VSIM") ~ x[0].split(" ") ~ q("PARAMS", 2, "q", at)), true), x[1]);
    foreach (n, x; [["INDEXALL ENABLE SCHEMA t TEXT", "true"], ["PREFIX 1 a INDEXALL disable NOHL SCHEMA t TEXT", "false"],
            ["INDEXALL ENABLE INDEXALL DISABLE SCHEMA t TEXT", "false"], ["ON JSON INDEXALL enable SCHEMA $.t AS t TEXT", "true"]])
    {
        rep.want("FT.CREATE " ~ x[0], c(format("FT.CREATE z%d %s", n, x[0]).split(" ")).toString, "OK");
        auto def = c("FT.INFO", format("z%d", n)).a[5].a;
        rep.want("indexes_all, " ~ x[0], format("%s %s", def[$ - 2], def[$ - 1]), "indexes_all " ~ x[1]);
    }
    rep.want("INDEXALL of X", c("FT.CREATE y INDEXALL X SCHEMA t TEXT".split(" ")).toString,
            "-SEARCH_ADD_ARGS Invalid argument for `INDEXALL`, use ENABLE/DISABLE");
    rep.want("INDEXALL of nothing", c("FT.CREATE y PREFIX 1 a INDEXALL".split(" ")).toString,
            "-SEARCH_PARSE_ARGS Bad arguments for INDEXALL: Expected an argument, but none provided");
    foreach (x; SEARCH)
        rep.want("FT.SEARCH " ~ x[0], brief(c("FT.SEARCH", "i", x[0], "NOCONTENT", "PARAMS", 2, "q", at, "DIALECT", 2), false), x[1]);
}

int run(Env e)
{
    if (!e.args.length)
        e.args = ["1,4"]; // (the threads have no Search)
    return each(e, "ft-options", PLAIN, (r, mode, port, srv) => one(r, port));
}

private immutable string[2][] HYBRID = [
    [`@v $q KNN 4 EF_RUNTIME 5 EF_RUNTIME 6`, `SEARCH_PARAM_DUP Duplicate EF_RUNTIME argument`],
    [`@v $q KNN 6 K 3 SHARD_K_RATIO 0.5 SHARD_K_RATIO 0.6`, `SEARCH_PARAM_DUP Duplicate SHARD_K_RATIO argument`],
    [`@v $q KNN 2 SHARD_K_RATIO 0.5`, `SEARCH_PARSE_ARGS Missing required argument K`],
    [`@v $q KNN 4 K 3 SHARD_K_RATIO 0.5`, `10 of 12`],
    [`@v $q KNN 4 K 3 SHARD_K_RATIO 7`, `SEARCH_QUERY_BAD Invalid shard k ratio value: Shard k ratio must be greater than 0 and at most 1 (got 7)`],
    [`@v $q KNN 4 K 3 SHARD_K_RATIO 0`, `SEARCH_QUERY_BAD Invalid shard k ratio value: Shard k ratio must be greater than 0 and at most 1 (got 0)`],
    [`@v $q KNN 4 K 3 SHARD_K_RATIO x`, `SEARCH_QUERY_BAD Invalid shard k ratio value 'x'`],
    [`@v $q KNN 2 EF_RUNTIME 0`, `SEARCH_SYNTAX Invalid EF_RUNTIME value`],
    [`@v $q KNN 2 EF_RUNTIME x`, `SEARCH_SYNTAX Invalid EF_RUNTIME value`],
    [`@v $q KNN 4 K 3 K x`, `SEARCH_PARAM_DUP Duplicate K argument`],
    [`@v $q KNN 4 K x K 3`, `SEARCH_SYNTAX Invalid K value`],
    [`@v $q RANGE 4 RADIUS 5 RADIUS 6`, `SEARCH_PARAM_DUP Duplicate RADIUS argument`],
    [`@v $q RANGE 6 RADIUS 5 EPSILON 0.1 EPSILON 0.2`, `SEARCH_PARAM_DUP Duplicate EPSILON argument`],
    [`@v $q FILTER 5 @g:{x} POLICY ADHOC POLICY BATCHES`, `SEARCH_PARSE_ARGS POLICY: Argument specified multiple times`],
    [`@v $q FILTER 5 @g:{x} BATCH_SIZE 5 POLICY BATCHES`, `10 of 15`],
    [`@v $q FILTER 5 @g:{x} BATCH_SIZE 5 BATCH_SIZE 6`, `SEARCH_PARSE_ARGS BATCH_SIZE: Argument specified multiple times`],
    [`@v $q FILTER 2 @g:{x} BATCH_SIZE`, `SEARCH_PARSE_ARGS BATCH_SIZE: Expected an argument, but none provided`],
    [`@v $q FILTER 2 @g:{x} FOO`, `SEARCH_PARSE_ARGS FOO: Unknown argument`],
    [`@v $q FILTER 3 @g:{x} FOO 1`, `SEARCH_PARSE_ARGS FOO: Unknown argument`],
    [`@v $q FILTER 3 @g:{x} policy batches`, `10 of 15`],
    [`@v $q FILTER 5 @g:{x} POLICY BATCHES BATCH_SIZE -1`, `SEARCH_VALUE_BAD Invalid value was given (Error parsing vector similarity parameters)`],
    [`@v $q FILTER 3 @g:{x} BATCH_SIZE x`, `SEARCH_VALUE_BAD Invalid value was given (Error parsing vector similarity parameters)`],
    [`@v $q FILTER 3 @g:{x} BATCH_SIZE 0`, `SEARCH_VALUE_BAD Invalid value was given (Error parsing vector similarity parameters)`],
    [`@v $q FILTER 3 POLICY ADHOC @g:{x}`, `SEARCH_PARSE_ARGS ADHOC: Unknown argument`],
    [`@v $q FILTER 9 @g:{x}`, `SEARCH_SYNTAX Not enough arguments in FILTER, specified 9 but provided only 5`],
    [`@v $q FILTER -1 @g:{x}`, `SEARCH_PARSE_ARGS @g:{x}: Unknown argument`],
    [`@v $q FILTER 1.5`, `10 of 10`],
    [`@v $q FILTER 2`, `SEARCH_PARSE_ARGS 2: Unknown argument`],
    [`@v $q FILTER @g:{x} BATCH_SIZE 5`, `SEARCH_PARSE_ARGS BATCH_SIZE: Unknown argument`],
    [`@v $q FILTER @g:{x} FOO 5`, `SEARCH_PARSE_ARGS FOO: Unknown argument`],
    [`@v $q FILTER @g:{x} FILTER @g:{x}`, `SEARCH_EXPR Syntax error at offset 4 near 'x'`],
    [`@v $q FILTER 1 @g:{x} FILTER 1 @g:{x}`, `SEARCH_PARSE_ARGS @g:{x}: Unknown argument`],
    [`@v $q FILTER 1 @g:{x} POLICY ADHOC`, `SEARCH_PARSE_ARGS POLICY: Unknown argument`],
    [`@v $q FILTER 3 @g:{x} POLICY ADHOC YIELD_SCORE_AS vs`, `10 of 15`],
    [`@v $q KNN 4 K 3 EF_RUNTIME 10 FILTER 3 @g:{x} POLICY BATCHES`, `10 of 12`],
    [`@v $q KNN 4 K 3 EF_RUNTIME 10 FILTER 5 @g:{x} POLICY ADHOC BATCH_SIZE 5`, `SEARCH_ADHOC_BATCH_SIZE_IRRELEVANT 'batch size' is irrelevant for the selected policy (Error parsing vector similarity parameters)`],
    [`@v $q KNN 4 K 3 EF_RUNTIME 10 FILTER 5 @g:{x} POLICY ADHOC BATCH_SIZE 0`, `SEARCH_VALUE_BAD Invalid value was given (Error parsing vector similarity parameters)`],
    [`@v $q RANGE 2 RADIUS 5 FILTER 3 @g:{x} BATCH_SIZE 5`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`@v $q RANGE 2 RADIUS 5 FILTER 3 @g:{x} BATCH_SIZE 0`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`@v $q RANGE 2 RADIUS 5 FILTER 5 @g:{x} POLICY ADHOC BATCH_SIZE 5`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`@f $q FILTER 5 @g:{x} POLICY ADHOC BATCH_SIZE 5`, `SEARCH_ADHOC_BATCH_SIZE_IRRELEVANT 'batch size' is irrelevant for the selected policy (Error parsing vector similarity parameters)`],
    [`@f $q FILTER 5 @g:{x} POLICY BATCHES BATCH_SIZE 0`, `SEARCH_VALUE_BAD Invalid value was given (Error parsing vector similarity parameters)`],
    [`@f $q KNN 4 K 3 EF_RUNTIME 10`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`@f $q KNN 4 K 3 EF_RUNTIME 10 FILTER 3 @g:{x} POLICY ADHOC`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`@f $q KNN 4 K 3 EF_RUNTIME 10 FILTER 5 @g:{x} POLICY BATCHES BATCH_SIZE 0`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`@v $q NOSORT`, `15 of 15`],
    [`@v $q NOSORT LIMIT 0 3`, `3 of 15`],
    [`@v $q LIMIT 0 3 NOSORT`, `3 of 15`],
    [`@v $q NOSORT NOSORT`, `SEARCH_PARSE_ARGS NOSORT: Argument specified multiple times`],
    [`@v $q NOSORT SORTBY 1 @n`, `SEARCH_PARSE_ARGS NOSORT is not allowed with SORTBY`],
    [`@v $q SORTBY 1 @n`, `10 of 15`],
    [`@v $q SORTBY 1 @n NOSORT`, `SEARCH_PARSE_ARGS NOSORT is not allowed with SORTBY`],
    [`@v $q SORTBY 1 @n LIMIT 0 12`, `12 of 15`],
    [`@v $q NOSORT LOAD 1 @n`, `15 of 15`],
    [`@v $q GROUPBY 1 @n REDUCE COUNT 0 AS c`, `10 of 15`],
    [`@v $q GROUPBY 1 @n REDUCE COUNT 0 AS c NOSORT`, `15 of 15`],
    [`@v $q LOAD 1 @n FILTER @n>0`, `10 of 15`],
    [`@v $q LOAD 1 @n FILTER @n>0 NOSORT`, `15 of 15`],
    [`@v $q KNN 2 K 20 COMBINE RRF 2 WINDOW 20 NOSORT`, `20 of 20`],
    [`@v $q KNN 2 K 20 COMBINE RRF 2 WINDOW 5 NOSORT`, `7 of 7`],
];

private immutable string[2][] SEARCH = [
    [`(@g:{x})=>[KNN 3 @v $q EF_RUNTIME 10 EF_RUNTIME 11]`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q EF_RUNTIME 10 EF_RUNTIME 11]`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q EF_RUNTIME x EF_RUNTIME 11]`, `SEARCH_VALUE_BAD Invalid value was given (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q EF_RUNTIME x EF_RUNTIME 11]`, `SEARCH_VALUE_BAD Invalid value was given (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q EF_RUNTIME 10 EF_RUNTIME x]`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q EF_RUNTIME 10 EF_RUNTIME x]`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q BATCH_SIZE 3 BATCH_SIZE 3]`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q BATCH_SIZE 3 BATCH_SIZE 3]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q BATCH_SIZE 0 BATCH_SIZE 3]`, `SEARCH_VALUE_BAD Invalid value was given (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q BATCH_SIZE 0 BATCH_SIZE 3]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q EF_RUNTIME 10]=>{$EF_RUNTIME: 11}`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q EF_RUNTIME 10]=>{$EF_RUNTIME: 11}`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q HYBRID_POLICY BATCHES]=>{$HYBRID_POLICY: BATCHES}`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q HYBRID_POLICY BATCHES]=>{$HYBRID_POLICY: BATCHES}`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q EF_RUNTIME 10]=>{$HYBRID_POLICY: ADHOC_BF}`, `SEARCH_ADHOC_EF_RUNTIME_IRRELEVANT 'EF_RUNTIME' is irrelevant for the selected policy (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q EF_RUNTIME 10]=>{$HYBRID_POLICY: ADHOC_BF}`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q ]=>{$EF_RUNTIME: 10; $EF_RUNTIME: 10}`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q ]=>{$EF_RUNTIME: 10; $EF_RUNTIME: 10}`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q ]=>{$YIELD_DISTANCE_AS: a; $YIELD_DISTANCE_AS: b}`, `3 of 3`],
    [`*=>[KNN 3 @v $q ]=>{$YIELD_DISTANCE_AS: a; $YIELD_DISTANCE_AS: b}`, `3 of 3`],
    [`(@g:{x})=>[KNN 3 @v $q ]=>{$HYBRID_POLICY: ADHOC_BF; $BATCH_SIZE: 5}`, `SEARCH_ADHOC_BATCH_SIZE_IRRELEVANT 'batch size' is irrelevant for the selected policy (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q ]=>{$HYBRID_POLICY: ADHOC_BF; $BATCH_SIZE: 5}`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q NOPE 1 NOPE 2]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q NOPE 1 NOPE 2]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q EPSILON 1 EPSILON 1]`, `SEARCH_RANGE_ATTR_NON_RANGE range query attributes were sent for a non-range query (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q EPSILON 1 EPSILON 1]`, `SEARCH_RANGE_ATTR_NON_RANGE range query attributes were sent for a non-range query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q NOPE 1 EF_RUNTIME 1 EF_RUNTIME 1]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q NOPE 1 EF_RUNTIME 1 EF_RUNTIME 1]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q HYBRID_POLICY ADHOC_BF EF_RUNTIME 10]`, `SEARCH_ADHOC_EF_RUNTIME_IRRELEVANT 'EF_RUNTIME' is irrelevant for the selected policy (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q HYBRID_POLICY ADHOC_BF EF_RUNTIME 10]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q EF_RUNTIME 10 HYBRID_POLICY ADHOC_BF]`, `SEARCH_ADHOC_EF_RUNTIME_IRRELEVANT 'EF_RUNTIME' is irrelevant for the selected policy (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q EF_RUNTIME 10 HYBRID_POLICY ADHOC_BF]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q HYBRID_POLICY BATCHES EF_RUNTIME 10]`, `3 of 3`],
    [`*=>[KNN 3 @v $q HYBRID_POLICY BATCHES EF_RUNTIME 10]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q HYBRID_POLICY ADHOC_BF EF_RUNTIME 10 BATCH_SIZE 4]`, `SEARCH_ADHOC_BATCH_SIZE_IRRELEVANT 'batch size' is irrelevant for the selected policy (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q HYBRID_POLICY ADHOC_BF EF_RUNTIME 10 BATCH_SIZE 4]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q HYBRID_POLICY BATCHES hybrid_policy BATCHES]`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q HYBRID_POLICY BATCHES hybrid_policy BATCHES]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @v $q HYBRID_POLICY BAD HYBRID_POLICY BATCHES]`, `SEARCH_HYBRID_POLICY_BAD invalid hybrid policy was given (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @v $q HYBRID_POLICY BAD HYBRID_POLICY BATCHES]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q EF_RUNTIME 10 EF_RUNTIME 11]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q EF_RUNTIME 10 EF_RUNTIME 11]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q EF_RUNTIME x EF_RUNTIME 11]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q EF_RUNTIME x EF_RUNTIME 11]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q EF_RUNTIME 10 EF_RUNTIME x]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q EF_RUNTIME 10 EF_RUNTIME x]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q BATCH_SIZE 3 BATCH_SIZE 3]`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q BATCH_SIZE 3 BATCH_SIZE 3]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q BATCH_SIZE 0 BATCH_SIZE 3]`, `SEARCH_VALUE_BAD Invalid value was given (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q BATCH_SIZE 0 BATCH_SIZE 3]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q EF_RUNTIME 10]=>{$EF_RUNTIME: 11}`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q EF_RUNTIME 10]=>{$EF_RUNTIME: 11}`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q HYBRID_POLICY BATCHES]=>{$HYBRID_POLICY: BATCHES}`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q HYBRID_POLICY BATCHES]=>{$HYBRID_POLICY: BATCHES}`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q EF_RUNTIME 10]=>{$HYBRID_POLICY: ADHOC_BF}`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q EF_RUNTIME 10]=>{$HYBRID_POLICY: ADHOC_BF}`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q ]=>{$EF_RUNTIME: 10; $EF_RUNTIME: 10}`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q ]=>{$EF_RUNTIME: 10; $EF_RUNTIME: 10}`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q ]=>{$YIELD_DISTANCE_AS: a; $YIELD_DISTANCE_AS: b}`, `3 of 3`],
    [`*=>[KNN 3 @f $q ]=>{$YIELD_DISTANCE_AS: a; $YIELD_DISTANCE_AS: b}`, `3 of 3`],
    [`(@g:{x})=>[KNN 3 @f $q ]=>{$HYBRID_POLICY: ADHOC_BF; $BATCH_SIZE: 5}`, `SEARCH_ADHOC_BATCH_SIZE_IRRELEVANT 'batch size' is irrelevant for the selected policy (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q ]=>{$HYBRID_POLICY: ADHOC_BF; $BATCH_SIZE: 5}`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q NOPE 1 NOPE 2]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q NOPE 1 NOPE 2]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q EPSILON 1 EPSILON 1]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q EPSILON 1 EPSILON 1]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q NOPE 1 EF_RUNTIME 1 EF_RUNTIME 1]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q NOPE 1 EF_RUNTIME 1 EF_RUNTIME 1]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q HYBRID_POLICY ADHOC_BF EF_RUNTIME 10]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q HYBRID_POLICY ADHOC_BF EF_RUNTIME 10]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q EF_RUNTIME 10 HYBRID_POLICY ADHOC_BF]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q EF_RUNTIME 10 HYBRID_POLICY ADHOC_BF]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q HYBRID_POLICY BATCHES EF_RUNTIME 10]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q HYBRID_POLICY BATCHES EF_RUNTIME 10]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q HYBRID_POLICY ADHOC_BF EF_RUNTIME 10 BATCH_SIZE 4]`, `SEARCH_OPTION_INVALID Invalid option (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q HYBRID_POLICY ADHOC_BF EF_RUNTIME 10 BATCH_SIZE 4]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q HYBRID_POLICY BATCHES hybrid_policy BATCHES]`, `SEARCH_PARAM_DUP Parameter was specified twice (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q HYBRID_POLICY BATCHES hybrid_policy BATCHES]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
    [`(@g:{x})=>[KNN 3 @f $q HYBRID_POLICY BAD HYBRID_POLICY BATCHES]`, `SEARCH_HYBRID_POLICY_BAD invalid hybrid policy was given (Error parsing vector similarity parameters)`],
    [`*=>[KNN 3 @f $q HYBRID_POLICY BAD HYBRID_POLICY BATCHES]`, `SEARCH_HYBRID_ATTR_NON_HYBRID hybrid query attributes were sent for a non-hybrid query (Error parsing vector similarity parameters)`],
];
