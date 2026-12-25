/// Placement of the per-command code path.
module dreads.hot;

/// UDA for the functions every pipelined command runs through. The linker
/// gathers `.text.hot*` into one contiguous run instead of leaving them
/// megabytes apart, which cuts L1i conflicts between them (measured 0.85 vs 2.9
/// misses per GET for the same code, laid out two ways).
///
/// NOTHING that runs per command may live outside that run: one function of 20
/// instructions did (Arena.alloc), any change anywhere moved it against the others, and
/// micro-ops decoded per SET went from 90 to 580, 5% of the throughput. To find such a
/// one: a profile by function, and `nm` for the addresses.
///
/// What it does NOT settle for good is the micro-op cache: the path nearly fills it, and
/// how many ops per GET go back through the decoders (90 to 680 measured, ~5%
/// of the throughput) still depends on where each function starts. Only
/// splitting hot from cold code INSIDE the functions fixes that (a PGO build).
/// So: before reading a 3-5% A/B delta as a cost, compare
/// de_dis_uops_from_decoder.decoder_dispatched per op.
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
