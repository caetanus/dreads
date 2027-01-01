module dreads.hold;

// A running script holds the shards it touches: from its first redis.call on a
// shard until it ends, no other client's command runs there, so a script is
// atomic. Everything here is thread-local, one hold per shard thread (there is
// one Lua thread, hence one script at a time and no lock order to get wrong).
//
// A short script never needs the gate: the shard's thread serves its calls
// without going back to the event loop (see dreads.scripting). Past that budget
// the loop runs again and every path that reaches a client keyspace asks here.

import core.atomic : atomicLoad;
import core.time : MonoTime, msecs;

import vibe.core.sync : createManualEvent, LocalManualEvent;

import dreads.obj : gPauseUntilMs;

public enum ubyte GATE_PAUSE = 1; // CLIENT PAUSE window open
public enum ubyte GATE_SCRIPT = 2; // a script holds this shard
public enum ubyte GATE_HELD = 4; // a connection of this shard has commands held back by a pause

/// Non-zero = commands take the slow path. The ONE word the hot path reads, so
/// the script hold costs a normal command nothing beyond the pause test.
public ubyte tSlowGate;
/// A script holds this shard.
public bool tScriptHold;
/// This thread is replaying a MULTI/EXEC: a script in it must not let anybody in,
/// even before its first call.
public bool tExecRunning;
/// Raft leader with threads: the log stands still for a script, which runs ahead of it.
public bool tFenced;
/// Raft follower: the hold also stops committed entries from being applied.
public bool tHoldApply;

/// The running script waits for the raft log, and nothing it did can be undone any more.
public shared bool gHoldMayEnd;

/// Runs on the shard when its hold ends (the server replays deferred hops).
public __gshared void function() nothrow gHoldReleased;

/// Hops put aside during a hold and not replayed yet (the server's count).
public __gshared bool function() nothrow gHoldBacklog;

/// Threads policy: lets those who have been waiting for the last script go before the next one.
public __gshared void function() nothrow gPartsTurn;

private uint tHoldGen; // which script holds (or last held) this shard
private uint tHoldWaiters; // fibers in scriptHoldWait
private MonoTime tLastTurn;
private LocalManualEvent tHoldEvt;
private bool tHoldEvtInit;
private MonoTime tHoldSince;
private long tHoldMaxMs; // 0 = no cap

/// The only writer of gPauseUntilMs: keeps the gate word in step.
public void setPauseUntil(ulong ms) nothrow @nogc
{
    gPauseUntilMs = ms;
    if (ms != 0)
        tSlowGate |= GATE_PAUSE;
    else
        tSlowGate &= ~cast(int) GATE_PAUSE;
}

/// `maxMs` (0 = none): give the shard back after that long whatever happens. A
/// script is bounded by lua-time-limit, but a write waiting for a lost raft
/// quorum is not, and it must not take the reads down with it. (On a raft leader it
/// goes only while such a write waits: until then what the script wrote may be undone.)
public void scriptHoldBegin(long maxMs, uint gen = 0) nothrow
{
    tHoldGen = gen;
    tScriptHold = true;
    tSlowGate |= GATE_SCRIPT;
    tHoldMaxMs = maxMs;
    if (maxMs != 0)
        tHoldSince = MonoTime.currTime;
}

private uint tHeldConns; // who has commands held back

/// A connection has its first command held back (`more`), or none any more.
public void pauseHolds(bool more) @nogc nothrow @safe
{
    tHeldConns += more ? 1 : -1;
    if (tHeldConns != 0)
        tSlowGate |= GATE_HELD;
    else
        tSlowGate &= ~cast(int) GATE_HELD;
}

public void scriptHoldEnd() nothrow
{
    if (!tScriptHold)
        return;
    tScriptHold = false;
    tHoldApply = false;
    tSlowGate &= ~cast(int) GATE_SCRIPT;
    if (tHoldEvtInit)
        cast(void) tHoldEvt.emit();
    if (gHoldReleased !is null)
        gHoldReleased();
}

/// End the hold of script `gen`, unless a later one has taken over.
public void scriptHoldEndOf(uint gen) nothrow
{
    if (tScriptHold && tHoldGen == gen)
        scriptHoldEnd();
}

/// Between two scripts: whoever waited for the first one goes before the second,
/// and the event loop runs at least once a millisecond. Without this an endless
/// queue of scripts would keep everybody else out for good.
public void scriptHoldTurn() nothrow
{
    import vibe.core.core : yield;

    if (gPartsTurn !is null)
        gPartsTurn();
    scriptHoldEnd(); // its requester may not have run yet
    immutable now = MonoTime.currTime;
    bool backlog = gHoldBacklog !is null && gHoldBacklog();
    if (tHoldWaiters == 0 && !backlog && now - tLastTurn < 1.msecs)
        return;
    tLastTurn = now;
    try
    {
        yield();
        for (int i = 0; i < 1000 && backlog; i++)
        {
            yield(); // the drain fiber replays it
            backlog = gHoldBacklog();
        }
    }
    catch (Exception)
    {
    }
}

/// Park this fiber until the shard is free.
public void scriptHoldWait() nothrow
{
    tHoldWaiters++;
    scope (exit)
        tHoldWaiters--;
    while (tScriptHold)
    {
        if (!tHoldEvtInit)
        {
            tHoldEvt = createManualEvent();
            tHoldEvtInit = true;
        }
        immutable ec = tHoldEvt.emitCount;
        cast(void) tHoldEvt.waitUninterruptible(200.msecs, ec);
        if (tScriptHold && tHoldMaxMs != 0 && (tHoldApply || atomicLoad(gHoldMayEnd))
                && (MonoTime.currTime - tHoldSince).total!"msecs" > tHoldMaxMs)
            scriptHoldEnd();
    }
}

unittest
{
    setPauseUntil(5);
    scriptHoldBegin(0);
    assert(tSlowGate == (GATE_PAUSE | GATE_SCRIPT) && tScriptHold && gPauseUntilMs == 5);
    setPauseUntil(0);
    assert(tSlowGate == GATE_SCRIPT);
    tHoldApply = true;
    scriptHoldEnd();
    assert(tSlowGate == 0 && !tScriptHold && !tHoldApply);
}
