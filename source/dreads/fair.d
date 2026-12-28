/// No connection has a thread for itself. A read that finds bytes does not wait, so whoever sends faster than
/// it is served would go on and on, and nobody else of the thread be heard: no other client, no shard, no timer.
module dreads.fair;

import dreads.det : gWallCache;

/// So many reads in a row, or a millisecond of them.
private enum READS = 16;

private const(void)* tWho; // TLS: who read last
private uint tReads;
private ulong tSince;

/// Before each read of the connection `who`. (If another one read in between, the thread went round.)
pragma(inline, true)
public void letOthers(const(void)* who) nothrow @trusted
{
    if (who !is tWho)
    {
        tWho = who;
        tReads = 0;
        tSince = gWallCache;
    }
    else if (++tReads >= READS || gWallCache != tSince)
        goRound(who);
}

pragma(inline, false)
private void goRound(const(void)* who) nothrow @trusted
{
    import vibe.core.core : yield;

    try
        yield();
    catch (Exception)
    {
    }
    tWho = who;
    tReads = 0;
    tSince = gWallCache;
}

unittest
{
    int a, b;
    foreach (i; 0 .. READS - 1)
        letOthers(&a);
    assert(tWho is &a && tReads == READS - 2);
    letOthers(&b); // another one came
    assert(tWho is &b && tReads == 0);
}
