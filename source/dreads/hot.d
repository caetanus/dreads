/// Placement of the per-command code path.
module dreads.hot;

/// UDA for the functions every pipelined command runs through. The linker
/// gathers `.text.hot*` into one contiguous run, so together they map to
/// distinct L1i sets. Left to the default order they lie megabytes apart, and
/// whether two of them collide in the 8-way L1i changes with every unrelated
/// edit: the same GET path has measured 0.85 and 2.9 L1i misses per op (3% of
/// the throughput) with 4 instructions of difference.
///
/// Keep the set SMALL (it must fit the 32 KB L1i): only what a perf profile of
/// pipelined GET/SET shows, never a big switch like commands.dispatch.
version (LDC)
{
    version (linux)
    {
        import ldc.attributes : section;

        enum hotText = section(".text.hot");
    }
    else
        enum hotText;
}
else
    enum hotText;
