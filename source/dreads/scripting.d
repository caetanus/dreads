module dreads.scripting;

// Lua scripting (EVAL / EVALSHA / SCRIPT). One long-lived lua_State runs on a
// malloc-backed lua_Alloc, so Lua's internal GC never touches the D GC. The
// redis.call/pcall bridge builds an RVal command straight from the Lua stack,
// runs it through the @nogc dispatch, and converts the RESP reply back to Lua
// values using Redis's conversion rules.

import core.stdc.stdio : snprintf;
import core.stdc.stdlib : crealloc = realloc, cfree = free;
import core.sync.mutex : Mutex;

import std.digest.sha : SHA1;

import dreads.monitor : monitored, monitorFeed;
import dreads.commands : dispatch, parseLong;
import dreads.dict : Dict, StrVal;
import dreads.lua;
import dreads.mem : Arena, ByteBuffer;
import dreads.obj : Keyspace;
import dreads.resp;

private __gshared lua_State* gL;
private __gshared Dict!StrVal gScripts; // sha1 (lowercase hex) -> script SOURCE
// sha1 -> compiled BYTECODE (lua_dump of the source). A local fast-reload cache:
// after a state recycle, chunks reload from bytecode (no reparse) instead of
// recompiling the source. Rebuilt from source, never exported — the source is the
// portable/version-independent form for export/import (RDB/replication); Lua
// bytecode is bound to this exact interpreter build.
private __gshared Dict!StrVal gScriptBc;

// The event loop is single-threaded, but the unit-threaded test runner is
// not; serialize every use of the shared Lua state. druntime's Mutex is
// portable (pthreads on POSIX, SRWLOCK on Windows); allocated once at startup.
private __gshared Mutex gLuaLock;

// gLuaLock is held for as long as a script runs, and that script may be waiting for
// a shard to serve its next call: a shard thread that takes gLuaLock (INFO did, for
// one number) stops the server for good. The tables other threads look into have
// this one: held for the lookup alone, never while Lua runs. The Lua thread changes
// them under both, and reads them under the first.
private __gshared Mutex gTablesLock;

private auto withTables(alias fn)()
{
    gTablesLock.lock_nothrow();
    scope (exit)
        gTablesLock.unlock_nothrow();
    return fn();
}

shared static this()
{
    gLuaLock = new Mutex;
    gTablesLock = new Mutex;
    // dispatch reaches Redis Functions (and the script-cache count for INFO)
    // through these hooks (no import cycle)
    import dreads.commands : gFcallHook, gFunctionHook, gScriptCountHook,
        gScriptWritesHook;

    gFunctionHook = &functionCommand;
    gFcallHook = &fcallCommand;
    gScriptCountHook = &cachedScriptCount;
    gScriptWritesHook = &scriptWrites; // WRITE-pause: hold writing scripts only
}

/// WRITE-mode CLIENT PAUSE hook: does this EVAL/EVALSHA/FCALL invocation possibly
/// write? A no-writes shebang (EVAL/EVALSHA) or a function registered `no-writes`
/// (FCALL) is read-only and passes the barrier; a legacy or unflagged script may
/// write and is held. arg[1] is the inline body (EVAL), sha (EVALSHA) or function
/// name (FCALL). Runs on the event-loop thread; only briefly locks for lookups.
private bool scriptWrites(scope const(char)[] uname, const ref RVal cmd) @nogc nothrow
{
    if (cmd.type != RType.Array || cmd.arr.length < 2)
        return true; // malformed — be safe (it will error on run anyway)
    auto a1 = cmd.arr[1].str;
    if (uname == "EVAL")
        return bodyMayWrite(a1);
    if (uname == "EVALSHA")
    {
        char[40] sha = void;
        if (a1.length != sha.length)
            return true;
        foreach (i, c; a1)
            sha[i] = c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c;
        return withTables!(() {
            auto v = gScripts.get(sha[]);
            return v is null || bodyMayWrite(v.rawView()); // uncached => NOSCRIPT later
        });
    }
    // FCALL: the registry stores 'R' (no-writes) or 'W' as the last meta byte.
    return withTables!(() {
        auto meta = gFns.get(a1);
        if (meta is null)
            return true; // unknown function => let it through the gate to error
        auto raw = meta.rawView();
        return raw.length == 0 || raw[$ - 1] != 'R';
    });
}

/// A shebang script is read-only only when its first line carries `no-writes`;
/// a legacy (no-shebang) script may always write.
private bool bodyMayWrite(scope const(char)[] body_) @nogc nothrow
{
    if (body_.length < 2 || body_[0] != '#' || body_[1] != '!')
        return true; // legacy script — may write
    size_t e = 0;
    while (e < body_.length && body_[e] != '\n')
        e++;
    auto line = body_[0 .. e]; // the shebang line
    if (line.length >= 9)
        foreach (i; 0 .. line.length - 8)
            if (line[i .. i + 9] == "no-writes")
                return false;
    return true;
}

/// Per-invocation math.random seed. dreads replicates script EFFECTS, not the
/// RNG, so successive scripts must NOT share a fixed seed (Redis 7+ dropped the
/// deterministic reseed for the same reason) — otherwise every math.random()
/// returns the same value forever. An ever-increasing counter mixed with the
/// wall clock gives each run a distinct seed; an in-script math.randomseed()
/// still overrides it, so explicitly-seeded scripts stay reproducible.
private shared ulong gRandSeedCtr;
private ulong nextScriptRandSeed() nothrow @nogc
{
    import core.atomic : atomicOp;
    import dreads.stream : nowMs;

    return scriptRandSeed(atomicOp!"+="(gRandSeedCtr, 1), nowMs());
}

// (A plain xor gave two scripts in a row one seed when both numbers went up by one.)
private ulong scriptRandSeed(ulong run, ulong ms) nothrow @nogc pure @safe
{
    immutable x = (run * 0x9E37_79B9_7F4A_7C15 ^ ms) * 0xBF58_476D_1CE4_E5B9;
    return x ^ x >> 32;
}

@nogc nothrow pure @safe unittest
{
    foreach (ulong run; 1 .. 200)
        foreach (ulong ms; 1_798_000_000_000 .. 1_798_000_000_100)
            foreach (ulong later; 0 .. 4)
                assert(scriptRandSeed(run, ms) != scriptRandSeed(run + 1, ms + later));
}

/// Deny-oom policy for the script in flight (THREAD-LOCAL, like gPoolMode): the
/// bridge lets writes through only when this is true. Set per run in
/// evalCommand/fcallCommand; read by the deny-OOM gate in executeScriptCommand,
/// which runs on the MAIN thread (a redis.call round-trips there). __gshared and
/// safe because exactly one script runs at a time and the round-trip's cross-
/// thread event orders the write-before-read.
public __gshared bool gScriptAllowOom;

/// The current script is read-only (EVAL_RO/EVALSHA_RO or a no-writes shebang /
/// function). Read by the RO-write gate in executeScriptCommand (main thread),
/// same one-script-at-a-time __gshared reasoning as gScriptAllowOom.
public __gshared bool gScriptReadOnly;

/// Source id of the running script (its sha, or a function name) — appended to a
/// client-facing script error as ` script: <src>, on @user_script:1.`, the way
/// Valkey tags where the error came from. Set per run on the Lua worker.
private __gshared char[64] gScriptSource;
private __gshared size_t gScriptSourceLen;

/// True when the server is over its maxmemory limit (a read-only check: gScriptMakeRoom evicts).
private bool scriptOverMaxmemory() nothrow @nogc
{
    import dreads.config : gConfig;
    import dreads.alloc : gAllocShard, keyspaceBytesUsedBy, LUA_ALLOC_SLOT;
    import dreads.replicator : gReplicator;
    import dreads.shard : memLimit, shardIsFull;

    if (gConfig.maxmemory == 0)
        return false;
    // Asked by the shard that runs a redis.call: its own memory. By the Lua thread,
    // before the script starts: the caller's shard (its own slot holds no keys).
    immutable shard = gAllocShard == LUA_ALLOC_SLOT ? gPoolShard : gAllocShard;
    if (gReplicator !is null)
        return shardIsFull(cast(uint) shard); // it evicts through the log
    return keyspaceBytesUsedBy(shard) > memLimit();
}

/// Makes room for this thread's shard (server.freeMemoryIfNeeded); false: it is still over its limit.
public __gshared bool function() nothrow gScriptMakeRoom;
private bool tScriptNoRoom; // TLS: this shard was full when the script took it, and nothing could go

/// The script takes this shard. Its keys may go only now: what the script has seen stays until its end, and
/// its own writes are then refused, or not, all alike.
private void scriptTakes(ulong forMs, uint gen = 0) nothrow
{
    import dreads.config : gConfig;
    import dreads.replicator : gReplicator;

    scriptHoldBegin(forMs, gen);
    tScriptNoRoom = gConfig.maxmemory != 0 && gReplicator is null && gScriptMakeRoom !is null && !gScriptMakeRoom();
}

/// May a write of the running script put nothing in this shard?
private bool scriptHasNoRoom() nothrow @nogc
{
    import dreads.replicator : gReplicator;

    return (tScriptHold || gScriptInParts !is null) && gReplicator is null ? tScriptNoRoom : scriptOverMaxmemory();
}

/// Number of scripts in the EVAL cache (INFO Memory: number_of_cached_scripts).
public size_t cachedScriptCount() nothrow @nogc
{
    return withTables!(() => gScripts.length);
}

/// Remove one cached script by its (lowercase) sha1 — for the dashboard. Redis
/// only has SCRIPT FLUSH (all); this drops a single entry. Returns true if present.
public bool scriptRemove(scope const(char)[] shaLower) nothrow @nogc
{
    gLuaLock.lock_nothrow();
    scope (exit)
        gLuaLock.unlock_nothrow();
    gScriptBc.remove(shaLower);
    return withTables!(() {
        immutable had = gScripts.get(shaLower) !is null;
        gScripts.remove(shaLower);
        return had;
    });
}

/// Scripts-as-durable-state switch (config `persist-scripts`, default yes):
/// gates the live SCRIPT LOAD/FLUSH log append/raft propose and the
/// rewrite/snapshot re-emission. Replay always ACCEPTS script records — a
/// file that carries them must restore them regardless of the current knob.
public __gshared bool gScriptPersist = true;

/// Re-emit every cached script as a `SCRIPT LOAD <source>` command — the AOF
/// rewrite's globals pass (like aclDumpUsers): upload persistence, so EVALSHA
/// survives a restart. EVAL itself never enters the log (effects replication).
public void scriptDumpAll(ref ByteBuffer buf) nothrow @nogc
{
    import dreads.resp : repArrayHeader, repBulk;

    gTablesLock.lock_nothrow();
    scope (exit)
        gTablesLock.unlock_nothrow();
    foreach (i; 0 .. gScripts.capacity)
    {
        if (!gScripts.slotLive(i))
            continue;
        repArrayHeader(buf, 3);
        repBulk(buf, "SCRIPT");
        repBulk(buf, "LOAD");
        repBulk(buf, cast(const(char)[]) gScripts.valAt(i).rawView());
    }
}

/// Every library as a FUNCTION LOAD, for a rewrite of the AOF and for a raft snapshot.
public void functionDumpAll(ref ByteBuffer buf) nothrow @nogc
{
    import dreads.resp : repArrayHeader, repBulk;

    gTablesLock.lock_nothrow();
    scope (exit)
        gTablesLock.unlock_nothrow();
    foreach (i; 0 .. gLibCode.capacity)
    {
        if (!gLibCode.slotLive(i))
            continue;
        repArrayHeader(buf, 4);
        repBulk(buf, "FUNCTION");
        repBulk(buf, "LOAD");
        repBulk(buf, "REPLACE");
        repBulk(buf, cast(const(char)[]) gLibCode.valAt(i).rawView());
    }
}

/// Append every cached script as a RESP array of [sha1, source] pairs — for the
/// dashboard's "list all scripts" (any thread).
public void appendScriptsResp(ref ByteBuffer o) nothrow @nogc
{
    import core.stdc.stdio : snprintf;

    gTablesLock.lock_nothrow();
    scope (exit)
        gTablesLock.unlock_nothrow();

    char[24] h = void;
    size_t n = 0;
    foreach (i; 0 .. gScripts.capacity)
        if (gScripts.slotLive(i))
            n++;
    int hn = snprintf(h.ptr, h.length, "*%zu\r\n", n);
    o.append(h[0 .. hn]);
    foreach (i; 0 .. gScripts.capacity)
    {
        if (!gScripts.slotLive(i))
            continue;
        auto sha = gScripts.keyAt(i);
        auto src = gScripts.valAt(i).rawView();
        o.append("*2\r\n");
        hn = snprintf(h.ptr, h.length, "$%zu\r\n", sha.length);
        o.append(h[0 .. hn]);
        o.append(sha);
        o.append("\r\n");
        hn = snprintf(h.ptr, h.length, "$%zu\r\n", src.length);
        o.append(h[0 .. hn]);
        o.append(src);
        o.append("\r\n");
    }
}

// Bridge context for the duration of one EVAL. In INLINE mode (unit tests,
// standalone-without-pool) the bridge dispatches directly against `ks`. In
// POOL mode the script runs on the dedicated Lua thread and the bridge
// round-trips each redis.call to the main thread (single keyspace writer),
// carrying `db`/`clock` instead of a keyspace pointer.
private struct BridgeCtx
{
    Keyspace* ks; // inline mode only
    Arena* arena;
    bool readOnly; // EVAL_RO / EVALSHA_RO
    bool viaPool; // true on the Lua worker: round-trip commands to main
    ushort db; // pool mode: which gDbs slot the round-trip targets
    ulong clock; // frozen per-script clock threaded through every round-trip
    ByteBuffer replyBuf; // staging for bridge replies, reused across calls
    ByteBuffer effectBuf; // re-encoded inner command (effect capture / propose)
    ulong userId; // the calling ACL user (0 = unrestricted/no ACL); rides each
    // redis.call to the main thread, which resolves + enforces it
}

// The calling ACL user id for the script about to run — set by the server on
// the main thread right before EVAL/FCALL and captured SYNCHRONOUSLY into the
// pool request (no yield in between), so concurrent scripts never race on it.
// 0 = the common case (unrestricted user / no ACL) => no enforcement.
package ulong gPendingScriptUser;
private ulong gPoolScriptUser; // Lua-thread-local copy, taken from the request

/// Server hook: which user is about to run a script (0 to disable enforcement). To be called right before the
/// script, with no wait in between: another connection of the thread may say its own there.
public void scriptSetPendingUser(ulong userId) nothrow @nogc
{
    gPendingScriptUser = userId;
}

/// Nobody has this id: a script of which it was not said whose it is may do nothing.
public enum ulong SCRIPT_NOBODY = ulong.max;

// Pointer to the EVAL/FCALL caller's tot-cmds counter. Each redis.call a script
// makes is a processed command on the caller (Redis counts it in the client's
// command stats). Set right before the script runs, and taken by it (or it would
// be there for the next, when the Conn may be gone). The Conn outlives the script:
// its fiber is waiting for the reply.
package ulong* gScriptCallerCmds;

/// Server hook: the caller's tot-cmds counter for the script about to run (null off).
public void scriptSetCallerCmds(ulong* p) nothrow @nogc
{
    gScriptCallerCmds = p;
}

/// CLIENT TRACKING of the connection whose script is about to run (0: it does not
/// track), in the server's own form. Taken by the script that starts next.
public ulong gScriptCallerTrack;

/// The same for the redis.call being served on this thread.
public ulong scriptCallerTrack() nothrow @nogc @trusted
{
    return gCmdSlot.callerTrack;
}

/// A read of such a script ran on this shard.
public __gshared void function(ulong track, const ref RVal cmd) nothrow gScriptShardRead;

// Bridge context lives wherever the VM runs: __gshared for inline (main), and
// the same variable on the single Lua thread in pool mode (only one thread
// touches the VM either way, so no sharing hazard).
private __gshared BridgeCtx gCtx;

// --- effects replication (the EVAL itself never enters the log) ---
// Every write a script performs via redis.call is what gets logged: its
// propagation-override form when the command set one (SETEX -> absolute
// time, SPOP -> SREM, XADD * -> resolved id), else the command verbatim.
// Standalone, the server installs a sink that appends to the AOF; under
// raft the bridge PROPOSES each write and the apply loop runs it, so the
// leader's state only ever changes through the log. Random-reply commands
// need no write guard under this model: replicas replay what happened.

/// Threads policy (one keyspace in partitions, any thread runs a command where its key lives).
/// Every call is served by the thread of the client that sent the script, which keeps the
/// partitions it touches until the script ends.
/// Runs one call: the arguments are those of executeScriptCommand.
public __gshared int function(const ref RVal cmd, bool isWrite, ushort db, ulong clock, ulong userId, int resp,
        ref Arena arena, ref ByteBuffer reply, ref ByteBuffer eff) nothrow gScriptInParts;
/// The script ended: log what it did, let its partitions go.
public __gshared void function() nothrow gScriptPartsDone;
/// Nothing is held and the fiber may wait: send what was put aside meanwhile.
public __gshared void function() nothrow gScriptPartsAfter;
/// This thread's share of a command that every thread answers (PUBLISH, INFO...).
public __gshared void function(const ref RVal cmd, ushort db, ref ByteBuffer reply, ref Arena arena) nothrow gScriptShare;
/// All their shares, in order, made into one answer.
public __gshared void function(const ref RVal cmd, scope ByteBuffer[] shares, ref ByteBuffer reply) nothrow gScriptJoin;
/// Must every thread answer it?
public __gshared bool function(int op, const ref RVal cmd) nothrow gScriptAskAll;
/// This thread is inside the partition of the call's key.
public bool tScriptInPart;
/// Did the last call change something? (this thread)
public bool scriptCallWrote() nothrow @nogc => tCallWrote;
/// executeScriptCommand's status: the call is to be asked of every thread.
package enum int SCRIPT_ASK_ALL = 3;

/// Set by the server at boot: receives one RESP-encoded effect to log.
public __gshared void function(scope const(ubyte)[]) @nogc nothrow gScriptEffectSink;

/// True when the RUNNING script performed at least one effective write. The
/// caller asks scriptLastWrote() instead: another script may be running by then.
private __gshared bool gScriptWrote;
private bool tPoolWrote; // TLS: the outcome of this thread's last pool request

/// Did the script this thread just ran write anything? Ask before yielding.
public bool scriptLastWrote() nothrow @nogc
{
    return gLuaPoolUp ? tPoolWrote : gScriptWrote;
}

// --- sharding (hooks the server installs under --shards, null otherwise) ---
// A redis.call runs on the thread of the shard that owns its key, like the same
// command from a client: nobody else may touch that keyspace.

/// Owner shard of a command; SCRIPT_KEYLESS or SCRIPT_CROSSSLOT when it has none.
/// Called on the Lua thread: pure routing, no shard state.
public __gshared int function(const ref RVal cmd) nothrow gScriptRoute;
public enum int SCRIPT_KEYLESS = -1;
public enum int SCRIPT_CROSSSLOT = -2;

/// Serves a keyless command that concerns EVERY shard (DBSIZE, SCAN, FLUSHALL,
/// FT.SEARCH, PUBLISH...). False = not one of those: dispatch it locally.
public __gshared bool function(const ref RVal cmd, scope const(ubyte)[] raw, ushort db,
        int respLevel, ref ByteBuffer reply, ref Arena arena) nothrow gScriptEveryShard;

/// Raft + sharding: propose a write and wait for the owner's reply.
public __gshared void function(scope const(ubyte)[] raw, ushort db, ref ByteBuffer reply) nothrow gScriptShardPropose;

/// Runs on the owner right after a script's write: bump WATCH, and tell whether
/// anybody there needs gScriptShardDone. Asking then is enough: a client that
/// blocks on this shard later has already seen the write.
public __gshared bool function(const ref RVal cmd) nothrow gScriptShardWrote;

/// Runs on the shards that asked for it, once, when the script ends: wake the
/// blocked clients, flush the AOF. `dbs` = bit per written database.
public __gshared void function(ulong dbs) nothrow gScriptShardDone;

/// Raft: called on a shard as a script's hold begins there; returns once every
/// write proposed before it has been applied here. false = that did not happen
/// in time.
public __gshared bool function() nothrow gScriptHoldBarrier;

/// Sharded raft: stop (true) / resume (false) this node's other proposals, on
/// shard 0 where they all pass. Stopping returns like gScriptHoldBarrier.
public __gshared bool function(bool on) nothrow gScriptFence;
/// Raft: may this command go into the log with the script's other writes?
public __gshared bool function(const ref RVal cmd) nothrow gScriptUnitCmd;
/// Raft leader, on the shard of its keys: run it now, as the other nodes will.
public __gshared void function(const ref RVal cmd, ushort db, ulong clock, ref Arena arena,
        ref ByteBuffer reply) nothrow gScriptRunAhead;
/// Raft leader, main thread: log those writes. False: lost, and undone here.
public __gshared bool function(scope const(ubyte)[] entry, ushort db, ulong clock) nothrow gScriptCommit;

// The script's current RESP level (redis.setresp). Thread-local: only the VM
// thread touches it. Controls how redis.call replies convert to Lua AND the
// gRespProto the round-trip runs the command at.
private int gScriptResp = 2;

// --- sandbox: memory accounting and script deadline ---
private __gshared ulong gLuaBytes; // bytes currently allocated by the state
private __gshared long gLuaDeadlineMsecs; // MonoTime as msecs; 0 = no limit

extern (C) private void* luaAllocFn(void* ud, void* ptr, size_t osize, size_t nsize) nothrow @nogc
{
    import dreads.config : gConfig;

    // Lua 5.4: when ptr is null, osize is a type tag, not a size
    auto oldSize = ptr is null ? 0 : osize;
    if (nsize == 0)
    {
        cfree(ptr);
        gLuaBytes -= oldSize;
        return null;
    }
    if (nsize > oldSize && gConfig.luaMemoryLimit != 0
            && gLuaBytes + (nsize - oldSize) > gConfig.luaMemoryLimit)
        return null; // Lua turns this into a clean memory error
    auto p = crealloc(ptr, nsize);
    if (p !is null)
        gLuaBytes += nsize - oldSize;
    return p;
}

private long monoMsecs() nothrow @nogc
{
    import core.time : MonoTime;

    return MonoTime.currTime.ticks / (MonoTime.ticksPerSecond / 1000);
}

// SCRIPT KILL: the main loop bumps this when a `SCRIPT KILL` arrives; the
// per-worker hook (which already polls the time limit) sees it and aborts the
// running script. Thread-shared, checked cheaply between instruction batches.
package shared bool gScriptKillRequested;

// True while the Lua thread is executing a script (SCRIPT KILL -> NOTBUSY when
// clear). Set/cleared by the worker around each run.
package shared bool gScriptRunning;

extern (C) private void luaTimeoutHook(lua_State* L, void* ar) nothrow @nogc
{
    import core.atomic : atomicLoad;

    if (atomicLoad(gScriptKillRequested))
        luaL_error(L, "Script killed by user with SCRIPT KILL...");
    if (gLuaDeadlineMsecs != 0 && monoMsecs() > gLuaDeadlineMsecs)
        luaL_error(L, "script exceeded the lua-time-limit");
}

// Lua 5.1 compatibility: Redis embeds 5.1 and every script in the wild
// targets it; restore the names 5.2+ moved or dropped. Runs before _G is
// protected (these ARE global writes).
private static immutable lua51CompatChunk = "unpack = table.unpack\n"
    ~ "table.getn = function(t) return #t end\n"
    ~ "math.pow = function(x, y) return x ^ y end\n"
    ~ "math.log10 = function(x) return math.log(x, 10) end\n"
    ~ "math.ldexp = function(m, e) return m * 2.0 ^ e end\n"
    ~ "math.mod = math.fmod\n"
    ~ "string.gfind = string.gmatch\n"
    ~ "table.setn = function() error(\"'setn' is obsolete\", 2) end\n"
    ~ "table.maxn = function(t) local m = 0 for k in next, t do if type(k) == 'number' and k > m then m = k end end return m end\n"
    ~ "table.foreach = function(t, f) for k, v in next, t do local r = f(k, v) if r ~= nil then return r end end end\n"
    ~ "table.foreachi = function(t, f) for i = 1, #t do local r = f(i, t[i]) if r ~= nil then return r end end end\n"
    ~ "local count = collectgarbage\n"
    ~ "gcinfo = function() return math.floor(count('count')) end\n"
    ~ "local running = coroutine.running\n"
    ~ "coroutine.running = function() local c, main = running() if not main then return c end end\n"
    ~ "load = function(f, name)\n"
    ~ " if type(f) ~= 'function' then error(\"bad argument #1 to 'load' (function expected, got \" .. type(f) .. ')', 2) end\n"
    ~ " local t = {}\n"
    ~ " for p in f do if p == '' then break end t[#t + 1] = p end\n"
    ~ " return loadstring(table.concat(t), name or '=(load)')\n"
    ~ "end\n"
    ~ "redis.breakpoint = function() return false end\n"
    ~ "redis.debug = function() end\n";

// Scripts run in a curated environment: only base/string/table/math, no
// io/os/package/debug, escape hatches pruned, and _G protected against
// global creation (scripts share one state; globals would leak across them).
// READ shim only: reading an undeclared global raises Valkey's exact error. WRITE
// protection is NOT here anymore — it comes from the VM-level read-only flag
// (lua_enablereadonlytable, applied in D right after this runs), which no Lua-level
// trick (rawset, setmetatable, getmetatable("").__index, ...) can bypass. So this
// chunk only installs the nonexistent-global read behavior on _G.
private static immutable protectGlobalsChunk = q{
    setmetatable(_G, {
        __index = function(t, n)
            error("Script attempted to access nonexistent global variable '" .. tostring(n) .. "'", 2)
        end
    })
};

/// Seal a table (by top-of-stack) read-only via the VM flag, plus its metatable if
/// it has one (the _G/os read shims live in a metatable that a script could reach
/// through getmetatable()). Pops nothing it wasn't given; leaves the stack balanced.
private void sealTable(lua_State* L) nothrow @nogc
{
    if (lua_getmetatable(L, -1)) // pushes the metatable if present
    {
        lua_enablereadonlytable(L, -1, 1);
        lua_pop(L, 1);
    }
    lua_enablereadonlytable(L, -1, 1);
}

/// Mark every shared sandbox table read-only at the VM level. Reads/calls keep
/// working; every write path (assignment, rawset, setmetatable, and the
/// getmetatable("").__index reach into the real string table) is rejected by the
/// interpreter — no Lua-level metatable trick can bypass it. Called once, last in
/// ensureState, after the compat shims and read-shim have done their writes.
private void sealReadonlyTables(lua_State* L) nothrow @nogc
{
    static immutable names = ["_G\0", "string\0", "table\0", "math\0", "redis\0",
        "server\0", "cjson\0", "cmsgpack\0", "bit\0", "os\0", "struct\0", "coroutine\0"];
    foreach (n; names)
    {
        lua_getglobal(L, n.ptr);
        sealTable(L);
        lua_pop(L, 1);
    }
    // string VALUES share a metatable whose __index is the real string table
    // (already sealed via "string"); seal that metatable itself too.
    lua_pushlstring(L, "".ptr, 0);
    if (lua_getmetatable(L, -1))
    {
        lua_enablereadonlytable(L, -1, 1);
        lua_pop(L, 1);
    }
    lua_pop(L, 1);
}

private bool ensureState() nothrow
{
    if (gL !is null)
        return true;
    gL = lua_newstate(&luaAllocFn, null);
    if (gL is null)
        return false;
    // sandbox layer 1: selective libraries
    luaL_requiref(gL, "_G", &luaopen_base, 1);
    luaL_requiref(gL, "string", &luaopen_string, 1);
    luaL_requiref(gL, "table", &luaopen_table, 1);
    luaL_requiref(gL, "math", &luaopen_math, 1);
    luaL_requiref(gL, "coroutine", &luaopen_coroutine, 1); // (each has the hook of who made it)
    lua_settop(gL, 0);
    // sandbox layer 2: prune the escape hatches the base library ships
    foreach (name; ["dofile\0", "loadfile\0", "load\0", "print\0"])
    {
        lua_pushnil(gL);
        lua_setglobal(gL, name.ptr);
    }
    // string.dump serializes a function to bytecode — a bytecode-escape primitive
    // (Redis strips it too), pointless once load/loadstring reject bytecode. Remove
    // it here, before the string table is sealed read-only.
    lua_getglobal(gL, "string");
    lua_pushnil(gL);
    lua_setfield(gL, -2, "dump");
    lua_pop(gL, 1);
    // global `redis` table with the call bridge (before _G gets protected)
    lua_createtable(gL, 0, 4);
    lua_pushcclosure(gL, &luaRedisCall, 0);
    lua_setfield(gL, -2, "call");
    lua_pushcclosure(gL, &luaRedisPcall, 0);
    lua_setfield(gL, -2, "pcall");
    lua_pushcclosure(gL, &luaStatusReply, 0);
    lua_setfield(gL, -2, "status_reply");
    lua_pushcclosure(gL, &luaErrorReply, 0);
    lua_setfield(gL, -2, "error_reply");
    lua_pushcclosure(gL, &luaSha1Hex, 0);
    lua_setfield(gL, -2, "sha1hex");
    lua_pushcclosure(gL, &luaRedisLog, 0);
    lua_setfield(gL, -2, "log");
    lua_pushcclosure(gL, &luaReplicateCommands, 0);
    lua_setfield(gL, -2, "replicate_commands");
    lua_pushcclosure(gL, &luaSetResp, 0);
    lua_setfield(gL, -2, "setresp");
    lua_pushcclosure(gL, &luaSetRepl, 0);
    lua_setfield(gL, -2, "set_repl");
    foreach (i, r; ["REPL_NONE\0", "REPL_AOF\0", "REPL_SLAVE\0",
            "REPL_REPLICA\0", "REPL_ALL\0"])
    {
        lua_pushinteger(gL, cast(long) i);
        lua_setfield(gL, -2, r.ptr);
    }
    lua_pushcclosure(gL, &luaRegisterFunction, 0);
    lua_setfield(gL, -2, "register_function");
    lua_pushcclosure(gL, &luaAclCheckCmd, 0);
    lua_setfield(gL, -2, "acl_check_cmd");
    import dreads.config : redisCompatNumber, redisCompatVersion;

    lua_pushlstring(gL, redisCompatVersion.ptr, redisCompatVersion.length);
    lua_setfield(gL, -2, "REDIS_VERSION");
    lua_pushinteger(gL, redisCompatNumber);
    lua_setfield(gL, -2, "REDIS_VERSION_NUM");
    // redis.log severity constants (scripts pass them as the first argument)
    foreach (i, lvl; ["LOG_DEBUG\0", "LOG_VERBOSE\0", "LOG_NOTICE\0", "LOG_WARNING\0"])
    {
        lua_pushinteger(gL, cast(long) i);
        lua_setfield(gL, -2, lvl.ptr);
    }
    lua_pushvalue(gL, -1); // Valkey aliases the whole API: server == redis
    lua_setglobal(gL, "server");
    lua_setglobal(gL, "redis");
    // helper libraries scripts expect from Redis
    {
        import dreads.cjson : registerCjson;
        import dreads.cmsgpack : registerCmsgpack;
        import dreads.luastruct : registerStruct;

        registerCjson(gL);
        registerCmsgpack(gL);
        registerStruct(gL);
    }
    registerBitLib(gL);
    // restricted os: the real table has only clock, but a metatable __index
    // hands back an error-raising stub for any other field, so os.execute()
    // fails with Valkey's exact "attempt to call field 'execute'" while
    // pairs(os) still enumerates just clock
    lua_createtable(gL, 0, 1);
    lua_pushcclosure(gL, &luaOsClock, 0);
    lua_setfield(gL, -2, "clock");
    lua_createtable(gL, 0, 1);
    lua_pushcclosure(gL, &luaOsForbiddenIndex, 0);
    lua_setfield(gL, -2, "__index");
    lua_setmetatable(gL, -2);
    lua_setglobal(gL, "os");
    // text only: loading dumped bytecode then calling the nil result is Valkey's
    // "attempt to call a nil value"
    lua_pushcclosure(gL, &luaLoadstring, 0);
    lua_setglobal(gL, "loadstring");
    // pre-create KEYS/ARGV so reading them never trips the protection
    lua_createtable(gL, 0, 0);
    lua_setglobal(gL, "KEYS");
    lua_createtable(gL, 0, 0);
    lua_setglobal(gL, "ARGV");
    // Lua 5.1 compat shims (unpack/table.getn/math.pow/...) — scripts target 5.1.
    // MUST run before the tables are sealed read-only below: it writes into them.
    if (luaL_loadbuffer(gL, lua51CompatChunk.ptr, lua51CompatChunk.length,
            "@compat51") != LUA_OK || lua_pcall(gL, 0, 0, 0) != LUA_OK)
    {
        lua_settop(gL, 0);
        return false;
    }
    // install the _G nonexistent-global READ shim
    if (luaL_loadbuffer(gL, protectGlobalsChunk.ptr, protectGlobalsChunk.length,
            "@sandbox") != LUA_OK || lua_pcall(gL, 0, 0, 0) != LUA_OK)
    {
        lua_settop(gL, 0);
        return false;
    }
    // Seal every shared table with the VM read-only flag: reads/calls still work,
    // but ALL writes (=, rawset, setmetatable, getmetatable("").__index, ...) are
    // rejected by the interpreter itself. This replaces the old metatable-proxy +
    // rawset/setmetatable gates. Runs last, after every setup write is done.
    sealReadonlyTables(gL);
    // sandbox layer 4: instruction-count hook enforcing lua-time-limit
    lua_sethook(gL, &luaTimeoutHook, LUA_MASKCOUNT, 100_000);
    // compiled-chunk cache (sha -> function): compiling dominates EVAL cost,
    // so scripts compile once per state lifetime, like Redis
    lua_createtable(gL, 0, 16);
    lua_setfield(gL, LUA_REGISTRYINDEX, "dreads_scripts");
    // Redis Functions: fname -> callback (rebuilt lazily after a recycle
    // from gLibCode, the D-side source of truth)
    lua_createtable(gL, 0, 8);
    lua_setfield(gL, LUA_REGISTRYINDEX, "dreads_functions");
    return true;
}

// ---------------------------------------------------------------------------
// compiled-bytecode cache (sha -> lua_dump): source is the canonical, exportable
// form; bytecode is a local fast-reload cache so a chunk skips the parser after a
// state recycle.
// ---------------------------------------------------------------------------

extern (C) private int luaBcWriter(lua_State* L, const(void)* p, size_t sz, void* ud) nothrow @nogc
{
    (cast(ByteBuffer*) ud).append((cast(const(ubyte)*) p)[0 .. sz]);
    return 0;
}

/// Dump the compiled function on top of the stack into gScriptBc[sha]; the function
/// stays on the stack. Keeps debug info (strip=0) so runtime errors still carry line
/// numbers. Best-effort — a dump failure just leaves the entry unpopulated.
private void captureBytecode(lua_State* L, const(char)[] sha) nothrow
{
    ByteBuffer buf;
    if (lua_dump(L, &luaBcWriter, &buf, 0) == 0)
        gScriptBc.set(sha, StrVal.ofRaw(cast(const(char)[]) buf.data));
}

/// Leave the compiled function for (sha, source) on the stack, or return false on a
/// compile error (nothing pushed). Reloads from the bytecode cache when present (no
/// reparse); otherwise compiles the source as TEXT ONLY — a body that is actually
/// Lua bytecode is refused, closing the untrusted-bytecode load vector — and captures
/// its bytecode for next time.
private bool loadUserChunk(lua_State* L, const(char)[] sha, const(char)[] source,
        const(char)* chunkname) nothrow
{
    if (auto bc = gScriptBc.get(sha))
    {
        auto b = bc.rawView();
        if (luaL_loadbufferx(L, b.ptr, b.length, chunkname, "b") == LUA_OK)
            return true;
        lua_pop(L, 1); // drop the load error; fall back to the source
    }
    if (luaL_loadbufferx(L, source.ptr, source.length, chunkname, "t") != LUA_OK)
        return false;
    if (gScriptBc.get(sha) is null)
        captureBytecode(L, sha);
    return true;
}

// ---------------------------------------------------------------------------
// helper libraries: redis.sha1hex and the LuaJIT-style bit library
// ---------------------------------------------------------------------------

/// _ENV.__newindex: scripts run against a throwaway environment but may not
/// create globals (Valkey forbids it); every assignment to an undeclared
/// global lands here.
extern (C) private int luaReadonlyNewIndex(lua_State* L) nothrow @nogc
{
    return luaL_error(L, "Attempt to modify a readonly table");
}

/// Raise a plain-string error carrying its own code — no "chunk:line:"
/// location (unlike luaL_error), so pcall(err) is exactly msg and a client
/// switching on "-ERR ..." keeps working (issue #3663).
private int raiseErr(lua_State* L, string msg) nothrow @nogc
{
    lua_pushlstring(L, msg.ptr, msg.length);
    return lua_error(L);
}

extern (C) private int luaSha1Hex(lua_State* L) nothrow @nogc
{
    size_t len;
    auto p = lua_tolstring(L, 1, &len);
    if (p is null)
        return luaL_error(L, "wrong number or type of arguments");
    char[40] hex = void;
    sha1Hex(p[0 .. len], hex);
    lua_pushlstring(L, hex.ptr, 40);
    return 1;
}

/// redis.acl_check_cmd(cmd, arg...): true if the CALLER's ACL user may run `cmd`
/// with those args (command + key permissions), false if denied. An unknown
/// command errors. Unrestricted / no-ACL callers always pass.
extern (C) private int luaAclCheckCmd(lua_State* L) nothrow @nogc
{
    import dreads.acl : aclCmdIndex;

    immutable argc = lua_gettop(L);
    if (argc < 1)
        return raiseErr(L, "ERR Please specify at least one argument for this redis lib call");
    size_t clen;
    auto cp = lua_tolstring(L, 1, &clen);
    char[64] lc = void;
    int cidx = -1;
    if (cp !is null && clen && clen <= lc.length)
    {
        foreach (i; 0 .. clen)
            lc[i] = cp[i] >= 'A' && cp[i] <= 'Z' ? cast(char)(cp[i] + 32) : cp[i];
        cidx = aclCmdIndex(cast(const(char)[]) lc[0 .. clen]);
    }
    if (cidx < 0)
        return raiseErr(L, "ERR Invalid command passed to server.acl_check_cmd()");
    RVal[32] argbuf = void;
    size_t n = 0;
    foreach (li; 1 .. argc + 1)
    {
        if (n >= argbuf.length)
            break;
        size_t sl;
        auto sp = lua_tolstring(L, cast(int) li, &sl);
        argbuf[n].type = RType.BulkString;
        argbuf[n].str = sp is null ? "" : cast(string) sp[0 .. sl];
        n++;
    }
    bool allowed;
    if (gCtx.viaPool)
    {
        alias AskFn = bool function(scope const(RVal)[]) @nogc nothrow;
        allowed = (cast(AskFn)&poolAclCheck)(argbuf[0 .. n]);
    }
    else
        allowed = aclAllows(gCtx.userId, argbuf[0 .. n]);
    lua_pushboolean(L, allowed ? 1 : 0);
    return 1;
}

/// May user `id` (0: no ACL in force) run this command, with these keys? On a
/// thread with a registry.
private bool aclAllows(ulong id, scope const(RVal)[] arr) nothrow @nogc
{
    import dreads.acl : aclRefusal, aclUserById, aclUnrestricted;

    if (id == 0)
        return true;
    auto u = aclUserById(id);
    if (u is null || arr.length == 0) // deleted while its script runs
        return false;
    if (aclUnrestricted(u))
        return true;
    char[64] lc = void;
    auto nm = arr[0].str;
    if (nm.length > lc.length)
        return false;
    foreach (i, ch; nm)
        lc[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    auto lname = cast(const(char)[]) lc[0 .. nm.length];
    return aclRefusal(u, lname, arr, -1).kind is null;
}

/// loadstring(text [, name]): the function, or nil and what is wrong. Its globals are the sealed ones.
extern (C) private int luaLoadstring(lua_State* L) nothrow @nogc
{
    size_t len, nlen;
    auto p = lua_tolstring(L, 1, &len);
    if (p is null)
        return luaL_error(L, "bad argument #1 to 'loadstring' (string expected)");
    auto name = lua_type(L, 2) == LUA_TSTRING ? lua_tolstring(L, 2, &nlen) : p;
    if (luaL_loadbufferx(L, p, len, name, "t") == LUA_OK)
        return 1;
    lua_pushnil(L);
    lua_pushvalue(L, -2);
    return 2;
}

/// A number as an argument of a command: all of it (tostring() has 14 digits). A whole one has neither point
/// nor exponent as long as it fits in 64 bits; of the others, the fewest digits that give the same number.
private size_t numText(double d, ref char[40] o) nothrow @nogc @trusted
{
    import core.stdc.stdlib : strtod;

    if (d > -0x1p63 && d < 0x1p63 && cast(double) cast(long) d == d)
        return snprintf(o.ptr, o.length, "%lld", cast(long) d);
    if (d != d || d == double.infinity || d == -double.infinity)
        return snprintf(o.ptr, o.length, "%g", d);
    char[40] b = void; // -D.DDDDe-DDD
    foreach (prec; 14 .. 17)
    {
        snprintf(b.ptr, b.length, "%.*e", prec, d);
        if (strtod(b.ptr, null) == d)
            break;
    }
    char[20] digits = void;
    size_t n, i;
    for (; b[i] != 'e'; i++)
        if (b[i] >= '0' && b[i] <= '9')
            digits[n++] = b[i];
    int exp;
    immutable down = b[i + 1] == '-';
    for (i += 2; b[i] >= '0' && b[i] <= '9'; i++)
        exp = exp * 10 + (b[i] - '0');
    if (down)
        exp = -exp;
    while (n > 1 && digits[n - 1] == '0')
        n--;
    size_t at;
    void put(char c) nothrow @nogc
    {
        o[at++] = c;
    }

    if (d < 0)
        put('-');
    immutable last = exp - cast(int) n + 1; // of the last digit
    if (exp >= 0 && (last < 0 || exp < n + 7))
    {
        foreach (k; 0 .. exp + 1)
            put(k < n ? digits[k] : '0');
        if (last < 0)
            put('.');
        foreach (k; exp + 1 .. cast(int) n)
            put(digits[k]);
        return at;
    }
    if (exp < 0 && (last > -7 || exp > -4))
    {
        put('0');
        put('.');
        foreach (_; 0 .. -exp - 1)
            put('0');
        foreach (c; digits[0 .. n])
            put(c);
        return at;
    }
    put(digits[0]);
    if (n > 1)
        put('.');
    foreach (c; digits[1 .. n])
        put(c);
    return at + snprintf(o.ptr + at, o.length - at, "e%+d", exp);
}

unittest
{
    import std.conv : to;

    static string t(double d)
    {
        char[40] b = void;
        return b[0 .. numText(d, b)].idup;
    }

    assert(t(5) == "5" && t(-0.0) == "0" && t(1e15) == "1000000000000000" && t(1700000000123456.0) == "1700000000123456");
    assert(t(0.30000000000000004) == "0.30000000000000004" && t(1.0 / 3) == "0.3333333333333333" && t(-1.5) == "-1.5");
    assert(t(1e18) == "1000000000000000000" && t(1e25) == "1e+25" && t(1.5e-7) == "1.5e-7" && t(3e-5) == "0.00003");
    assert(t(123456789.123456789) == "123456789.12345679" && t(-1e-7) == "-1e-7");
    assert(t(double.infinity) == "inf" && t(double.max) == "1.7976931348623157e+308" && t(1e20) == "1e+20");
    foreach (d; [1e19, 0x1p63, -0x1p63, 1.234e-4, 12345.6789, 1e-300, 9.999999999999999e22, 0x1p70])
        assert(t(d).to!double == d, t(d));
}

/// os.<missing>: returns a closure that raises "attempt to call field '<f>'"
/// (upvalue 1 = the field name), matching Valkey's sandboxed os.
extern (C) private int luaOsForbiddenCall(lua_State* L) nothrow @nogc
{
    size_t len;
    auto name = lua_tolstring(L, lua_upvalueindex(1), &len);
    static ByteBuffer mb; // TLS
    mb.clear();
    mb.append("attempt to call field '");
    if (name !is null)
        mb.append(cast(const(ubyte)[]) name[0 .. len]);
    mb.append("'");
    lua_pushlstring(L, cast(const(char)*) mb.data.ptr, mb.data.length);
    return lua_error(L);
}

extern (C) private int luaOsForbiddenIndex(lua_State* L) nothrow @nogc
{
    // args: (table, key); return a raiser closure carrying the key name
    lua_pushvalue(L, 2);
    lua_pushcclosure(L, &luaOsForbiddenCall, 1);
    return 1;
}

/// os.clock(): elapsed CPU-ish seconds; scripts use it to measure spans.
extern (C) private int luaOsClock(lua_State* L) nothrow @nogc
{
    lua_pushnumber(L, cast(double) monoMsecs() / 1000.0);
    return 1;
}

/// redis.log(level, message...): accepted and dropped — dreads has no server
/// log file; the call must not error out of a script.
extern (C) private int luaRedisLog(lua_State* L) nothrow @nogc
{
    if (lua_gettop(L) < 2)
        return raiseErr(L, "ERR server.log() requires two arguments or more.");
    int isnum;
    auto lvl = lua_tointegerx(L, 1, &isnum);
    if (isnum == 0 || lvl < 0 || lvl > 3)
        return raiseErr(L, "ERR Invalid log level.");
    return 0;
}

/// redis.set_repl(flags): effects replication is the only mode, so the
/// replication target can't be narrowed; accept a valid arg, ignore it.
extern (C) private int luaSetRepl(lua_State* L) nothrow @nogc
{
    if (lua_gettop(L) < 1)
        return raiseErr(L, "ERR server.set_repl() requires one argument.");
    return 0;
}

/// redis.replicate_commands(): effects replication IS dreads' only mode
/// (each redis.call write is the log entry), so this is truthfully a yes —
/// like Redis 7+, where it also became the only mode.
extern (C) private int luaReplicateCommands(lua_State* L) nothrow @nogc
{
    lua_pushboolean(L, 1);
    return 1;
}

/// redis.setresp(2|3): sets the RESP level redis.call replies convert at.
extern (C) private int luaSetResp(lua_State* L) nothrow @nogc
{
    auto v = lua_tointegerx(L, 1, null);
    if (v != 2 && v != 3)
        return raiseErr(L, "ERR RESP version must be 2 or 3.");
    gScriptResp = cast(int) v;
    return 0;
}

private int bitArg(lua_State* L, int idx) nothrow @nogc
{
    int isnum;
    auto d = lua_tonumberx(L, idx, &isnum);
    if (isnum == 0)
        luaL_error(L, "bad argument to bit operation (number expected)");
    import core.math : rint;

    return cast(int)(cast(long) rint(d) & 0xFFFF_FFFF);
}

extern (C) private int bitBand(lua_State* L) nothrow @nogc
{
    auto acc = bitArg(L, 1);
    foreach (i; 2 .. lua_gettop(L) + 1)
        acc &= bitArg(L, i);
    lua_pushinteger(L, acc);
    return 1;
}

extern (C) private int bitBor(lua_State* L) nothrow @nogc
{
    auto acc = bitArg(L, 1);
    foreach (i; 2 .. lua_gettop(L) + 1)
        acc |= bitArg(L, i);
    lua_pushinteger(L, acc);
    return 1;
}

extern (C) private int bitBxor(lua_State* L) nothrow @nogc
{
    auto acc = bitArg(L, 1);
    foreach (i; 2 .. lua_gettop(L) + 1)
        acc ^= bitArg(L, i);
    lua_pushinteger(L, acc);
    return 1;
}

extern (C) private int bitBnot(lua_State* L) nothrow @nogc
{
    lua_pushinteger(L, ~bitArg(L, 1));
    return 1;
}

extern (C) private int bitLshift(lua_State* L) nothrow @nogc
{
    lua_pushinteger(L, cast(int)(bitArg(L, 1) << (bitArg(L, 2) & 31)));
    return 1;
}

extern (C) private int bitRshift(lua_State* L) nothrow @nogc
{
    lua_pushinteger(L, cast(int)(cast(uint) bitArg(L, 1) >> (bitArg(L, 2) & 31)));
    return 1;
}

extern (C) private int bitArshift(lua_State* L) nothrow @nogc
{
    lua_pushinteger(L, bitArg(L, 1) >> (bitArg(L, 2) & 31));
    return 1;
}

extern (C) private int bitTobit(lua_State* L) nothrow @nogc
{
    lua_pushinteger(L, bitArg(L, 1));
    return 1;
}

extern (C) private int bitTohex(lua_State* L) nothrow @nogc
{
    // LuaBitOp: optional width (default 8); negative width => uppercase, and
    // |width| digits capped at 8
    long width = 8;
    if (lua_gettop(L) >= 2)
    {
        int isnum;
        auto w = lua_tonumberx(L, 2, &isnum);
        if (isnum)
        {
            import core.math : rint;

            width = cast(long) rint(w);
        }
    }
    bool upper = width < 0;
    long digits = width < 0 ? -width : width;
    if (digits > 8)
        digits = 8;
    if (digits == 0)
    {
        lua_pushlstring(L, "".ptr, 0);
        return 1;
    }
    char[16] b = void;
    auto fmt = upper ? "%0*X".ptr : "%0*x".ptr;
    auto n = snprintf(b.ptr, b.length, fmt, cast(int) digits, cast(uint) bitArg(L, 1));
    lua_pushlstring(L, b.ptr, n);
    return 1;
}

extern (C) private int bitRol(lua_State* L) nothrow @nogc
{
    import core.bitop : rol;

    lua_pushinteger(L, cast(int) rol(cast(uint) bitArg(L, 1), bitArg(L, 2) & 31));
    return 1;
}

extern (C) private int bitRor(lua_State* L) nothrow @nogc
{
    import core.bitop : ror;

    lua_pushinteger(L, cast(int) ror(cast(uint) bitArg(L, 1), bitArg(L, 2) & 31));
    return 1;
}

extern (C) private int bitBswap(lua_State* L) nothrow @nogc
{
    import core.bitop : bswap;

    lua_pushinteger(L, cast(int) bswap(cast(uint) bitArg(L, 1)));
    return 1;
}

private void registerBitLib(lua_State* L) nothrow @nogc
{
    lua_createtable(L, 0, 12);
    lua_pushcclosure(L, &bitRol, 0);
    lua_setfield(L, -2, "rol");
    lua_pushcclosure(L, &bitRor, 0);
    lua_setfield(L, -2, "ror");
    lua_pushcclosure(L, &bitBswap, 0);
    lua_setfield(L, -2, "bswap");
    lua_pushcclosure(L, &bitBand, 0);
    lua_setfield(L, -2, "band");
    lua_pushcclosure(L, &bitBor, 0);
    lua_setfield(L, -2, "bor");
    lua_pushcclosure(L, &bitBxor, 0);
    lua_setfield(L, -2, "bxor");
    lua_pushcclosure(L, &bitBnot, 0);
    lua_setfield(L, -2, "bnot");
    lua_pushcclosure(L, &bitLshift, 0);
    lua_setfield(L, -2, "lshift");
    lua_pushcclosure(L, &bitRshift, 0);
    lua_setfield(L, -2, "rshift");
    lua_pushcclosure(L, &bitArshift, 0);
    lua_setfield(L, -2, "arshift");
    lua_pushcclosure(L, &bitTobit, 0);
    lua_setfield(L, -2, "tobit");
    lua_pushcclosure(L, &bitTohex, 0);
    lua_setfield(L, -2, "tohex");
    lua_setglobal(L, "bit");
}

// ---------------------------------------------------------------------------
// redis.call / redis.pcall
// ---------------------------------------------------------------------------

extern (C) private int luaRedisCall(lua_State* L) nothrow @nogc
{
    return redisCallImpl(L, true);
}

extern (C) private int luaRedisPcall(lua_State* L) nothrow @nogc
{
    return redisCallImpl(L, false);
}

/// {ok = <msg>} / {err = <msg>} constructors
extern (C) private int luaStatusReply(lua_State* L) nothrow @nogc
{
    return wrapReply(L, "ok");
}

extern (C) private int luaErrorReply(lua_State* L) nothrow @nogc
{
    return wrapReply(L, "err");
}

private int wrapReply(lua_State* L, const(char)* field) nothrow @nogc
{
    size_t len;
    auto p = lua_tolstring(L, 1, &len);
    if (p is null)
    {
        lua_pushlstring(L, "wrong number or type of arguments".ptr, 33);
        return lua_error(L);
    }
    lua_createtable(L, 0, 1);
    lua_pushlstring(L, p, len);
    lua_setfield(L, -2, field);
    return 1;
}

/// The error `msg`: raised by redis.call, and the answer of redis.pcall.
private int refuse(lua_State* L, bool raise, string msg) nothrow @nogc
{
    lua_createtable(L, 0, 1);
    lua_pushlstring(L, msg.ptr, msg.length);
    lua_setfield(L, -2, "err");
    return raise ? lua_error(L) : 1;
}

private int redisCallImpl(lua_State* L, bool raise) nothrow @nogc
{
    if (gLoadingLib)
    {
        enum msg = "attempt to call a redis command from a function loading context";
        lua_pushlstring(L, msg.ptr, msg.length);
        return lua_error(L);
    }
    auto argc = lua_gettop(L);
    // inline mode needs a bound keyspace; pool mode round-trips (ks is null)
    if (argc == 0 || (!gCtx.viaPool && gCtx.ks is null))
        return refuse(L, raise, "ERR Please specify at least one argument for this redis lib call");
    auto arr = gCtx.arena.allocArray!RVal(argc);
    foreach (i; 0 .. argc)
    {
        auto t = lua_type(L, i + 1);
        if (t != LUA_TSTRING && t != LUA_TNUMBER)
        {
            return refuse(L, raise, "ERR Command arguments must be strings or integers");
        }
        if (t == LUA_TNUMBER && !lua_isinteger(L, i + 1))
        {
            int isnum;
            auto b = gCtx.arena.allocArray!(char[40])(1);
            arr[i].type = RType.BulkString;
            arr[i].str = b[0][0 .. numText(lua_tonumberx(L, i + 1, &isnum), b[0])];
            continue;
        }
        size_t len;
        auto p = lua_tolstring(L, i + 1, &len);
        arr[i].type = RType.BulkString;
        arr[i].str = p[0 .. len];
    }
    RVal cmd;
    cmd.type = RType.Array;
    cmd.arr = arr;

    bool isWrite = false;
    {
        import dreads.commands : isWriteCommand, isPausedByWrite, isDenyOomCommand;

        char[24] up = void;
        auto cname = arr[0].str;
        if (cname.length <= up.length)
        {
            foreach (ci, ch; cname)
                up[ci] = ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch;
            auto uc = up[0 .. cname.length];
            isWrite = isWriteCommand(uc);
            // Those of a connection or of the server itself: not for scripts, as in Redis.
            switch (uc)
            {
            case "ACL", "AUTH", "BGREWRITEAOF", "BGSAVE", "CLIENT", "CLUSTER", "CONFIG", "DEBUG", "DISCARD",
                    "DREADS", "EVAL", "EVALSHA", "EVALSHA_RO", "EVAL_RO", "EXEC", "FAILOVER", "FCALL", "FCALL_RO",
                    "FUNCTION", "HELLO", "HOTKEYS", "LATENCY", "MODULE", "MONITOR", "MULTI", "PSUBSCRIBE", "PSYNC",
                    "PUNSUBSCRIBE", "QUIT", "REPLCONF", "REPLICAOF", "RESET", "ROLE", "SAVE", "SCRIPT", "SHUTDOWN",
                    "SLAVEOF", "SSUBSCRIBE", "SUBSCRIBE", "SUNSUBSCRIBE", "SYNC", "UNSUBSCRIBE", "UNWATCH", "WATCH":
                return refuse(L, raise, "ERR This Redis command is not allowed from script");
            default:
                break;
            }
            // The RO-write refusal (a write / may-replicate command from a
            // read-only script) is enforced at the pipeline top too — see the gate
            // in executeScriptCommand — so it is counted like any command.
            // deny-OOM is enforced at the pipeline top (executeScriptCommand, on
            // the main thread) so the refusal is counted there like any command —
            // see the gate + statRejected in executeScriptCommand.
            // SELECT inside a script switches the db for the rest of THIS script
            // (subsequent redis.call target the new db) without touching the
            // caller's connection db. Update the bridge's db before the command
            // runs; an out-of-range index falls through and the dispatch of
            // SELECT returns the error, leaving the context unchanged.
            if (uc == "SELECT" && argc >= 2)
            {
                import dreads.commands : parseLong;
                import dreads.obj : gDbs, RESP_DBS;

                long dbn;
                if (parseLong(arr[1].str, dbn) && dbn >= 0 && dbn < RESP_DBS)
                {
                    gCtx.db = cast(ushort) dbn;
                    if (!gCtx.viaPool)
                        gCtx.ks = &gDbs[cast(size_t) dbn];
                }
            }
        }
    }

    gCtx.replyBuf.clear();
    int st;
    if (gCtx.viaPool)
    {
        // POOL mode: hand the command to the main thread (single keyspace
        // writer), which executes it, captures the effect and replies. The
        // round-trip parks this Lua-thread fiber on a cross-thread event;
        // the @nogc cast is the same control-plane escape the server uses.
        alias RtFn = int function(scope const(RVal)[], bool, ref ByteBuffer) @nogc nothrow;
        st = (cast(RtFn)&poolRoundTrip)(arr, isWrite, gCtx.replyBuf);
    }
    else
    {
        // INLINE mode: run it right here against the bound keyspace.
        alias ExFn = int function(ref Keyspace, const ref RVal, scope const(RVal)[],
                bool, ulong, ulong, int, ref Arena, ref ByteBuffer, ref ByteBuffer) @nogc nothrow;
        if (gScriptCallerCmds !is null)
            (*gScriptCallerCmds)++;
        if (monitored())
            (cast(void function(uint, scope const(char)[], scope const(RVal)[]) @nogc nothrow)&monitorFeed)(gCtx.ks.db, "lua", arr);
        st = (cast(ExFn)&executeScriptCommand)(*gCtx.ks, cmd, arr, isWrite,
                gCtx.clock, gCtx.userId, gScriptResp, *gCtx.arena, gCtx.replyBuf, gCtx.effectBuf);
    }
    if (st == 1)
        return refuse(L, raise, "READONLY You can't write against a read only replica.");
    if (st == 2)
        return refuse(L, raise, notLogged());

    auto rbytes = cast(const(char)[]) gCtx.replyBuf.data;
    if (rbytes.length == 0)
    {
        lua_pushlstring(L, "internal error decoding command reply".ptr, 37);
        return lua_error(L);
    }
    // top-level error: apply the bridge's wording (scripts/suite match these)
    if (rbytes[0] == '-')
    {
        size_t e = 1;
        while (e < rbytes.length && rbytes[e] != '\r')
            e++;
        auto emsg = rbytes[1 .. e];
        if (emsg.length >= 19 && emsg[0 .. 19] == "ERR unknown command")
            emsg = "Unknown command called from script";
        else
        {
            enum arity = "wrong number of arguments";
            foreach (i; 0 .. emsg.length >= arity.length ? emsg.length - arity.length + 1 : 0)
            {
                if (emsg[i .. i + arity.length] == arity)
                {
                    emsg = "Wrong number of args calling command from script";
                    break;
                }
            }
        }
        static ByteBuffer eb; // TLS: ERR-prefixed error text
        emsg = ensureErrCode(eb, emsg);
        lua_createtable(L, 0, 1);
        lua_pushlstring(L, emsg.ptr, emsg.length);
        lua_setfield(L, -2, "err");
        if (raise)
            return lua_error(L); // longjmp; no D destructors live on this frame
        return 1;
    }
    // non-error: parse the RESP (RESP2 or RESP3, per the script's setresp)
    // straight into a Lua value
    size_t pos = 0;
    respBytesToLua(L, rbytes, pos);
    return 1;
}

/// Parses one RESP value from `b` at `pos` (advancing it) and pushes the Lua
/// equivalent, using Redis's conversion rules AND handling RESP3 types the way
/// a script at `setresp(3)` sees them: map -> {map={...}}, set -> {set={...}},
/// double -> {double=n}, big number -> {big_number="..."}, bool -> true/false,
/// verbatim -> the string, null -> false.
private void respBytesToLua(lua_State* L, scope const(char)[] b, ref size_t pos) nothrow @nogc
{
    import dreads.cjson : roomFor;

    roomFor(L, 6); // (JSON.RESP goes as deep as its document)
    if (pos >= b.length)
    {
        lua_pushboolean(L, 0);
        return;
    }
    char lead = b[pos++];
    auto line = readLine(b, pos); // content up to (not incl) CRLF; advances pos
    switch (lead)
    {
    case '+': // simple string -> {ok=...}
        lua_createtable(L, 0, 1);
        lua_pushlstring(L, line.ptr, line.length);
        lua_setfield(L, -2, "ok");
        break;
    case '-': // error (nested) -> {err=...}
        lua_createtable(L, 0, 1);
        lua_pushlstring(L, line.ptr, line.length);
        lua_setfield(L, -2, "err");
        break;
    case ':': // integer
        lua_pushinteger(L, parseI(line));
        break;
    case ',': // RESP3 double -> {double=n}
        lua_createtable(L, 0, 1);
        lua_pushnumber(L, parseF(line));
        lua_setfield(L, -2, "double");
        break;
    case '(': // RESP3 big number -> {big_number="..."}
        lua_createtable(L, 0, 1);
        lua_pushlstring(L, line.ptr, line.length);
        lua_setfield(L, -2, "big_number");
        break;
    case '#': // RESP3 boolean
        lua_pushboolean(L, line.length && line[0] == 't');
        break;
    case '_': // RESP3 null -> Lua nil (re-emits as the client's null, unlike
        lua_pushnil(L); // a #f boolean which round-trips as #f)
        break;
    case '$': // bulk string ($-1 -> false)
        {
            auto n = parseI(line);
            if (n < 0)
            {
                lua_pushboolean(L, 0);
                break;
            }
            auto s = b[pos .. pos + cast(size_t) n];
            pos += cast(size_t) n + 2; // content + CRLF
            lua_pushlstring(L, s.ptr, s.length);
            break;
        }
    case '=': // RESP3 verbatim -> {format="txt", string="..."} (re-emittable)
        {
            auto n = parseI(line);
            auto s = b[pos .. pos + cast(size_t) n];
            pos += cast(size_t) n + 2;
            const(char)[] fmt = "txt", payload = s;
            if (s.length >= 4 && s[3] == ':')
            {
                fmt = s[0 .. 3];
                payload = s[4 .. $];
            }
            lua_createtable(L, 0, 2);
            lua_pushlstring(L, fmt.ptr, fmt.length);
            lua_setfield(L, -2, "format");
            lua_pushlstring(L, payload.ptr, payload.length);
            lua_setfield(L, -2, "string");
            break;
        }
    case '*': // array (*-1 -> false)
    case '>': // RESP3 push -> array
    case '~': // RESP3 set -> {set={member=true,...}}
        {
            auto n = parseI(line);
            if (n < 0)
            {
                lua_pushboolean(L, 0);
                break;
            }
            if (lead == '~')
            {
                lua_createtable(L, 0, 1);
                lua_createtable(L, 0, cast(int) n); // the set members table
                foreach (_; 0 .. n)
                {
                    respBytesToLua(L, b, pos); // member (key)
                    lua_pushboolean(L, 1);
                    lua_rawset(L, -3);
                }
                lua_setfield(L, -2, "set");
            }
            else
            {
                lua_createtable(L, cast(int) n, 0);
                foreach (i; 0 .. n)
                {
                    respBytesToLua(L, b, pos);
                    lua_rawseti(L, -2, cast(long) i + 1);
                }
            }
            break;
        }
    case '|': // RESP3 attribute -> skipped (not exposed to scripts); the real
        {         // reply follows, so parse and return THAT
            auto n = parseI(line); // pair count
            foreach (_; 0 .. n * 2)
            {
                respBytesToLua(L, b, pos); // parse each attr child...
                lua_settop(L, lua_gettop(L) - 1); // ...and discard it
            }
            respBytesToLua(L, b, pos); // the actual reply
            break;
        }
    case '%': // RESP3 map -> {map={k=v,...}}
        {
            auto n = parseI(line); // pair count
            lua_createtable(L, 0, 1);
            lua_createtable(L, 0, cast(int) n);
            foreach (_; 0 .. n)
            {
                respBytesToLua(L, b, pos); // key
                respBytesToLua(L, b, pos); // value
                lua_rawset(L, -3);
            }
            lua_setfield(L, -2, "map");
            break;
        }
    default:
        lua_pushboolean(L, 0);
        break;
    }
}

private const(char)[] readLine(scope const(char)[] b, ref size_t pos) nothrow @nogc
{
    size_t start = pos;
    while (pos < b.length && b[pos] != '\r')
        pos++;
    auto s = b[start .. pos];
    pos += 2; // skip CRLF
    return s;
}

private long parseI(scope const(char)[] s) nothrow @nogc
{
    long v = 0;
    bool neg = s.length && s[0] == '-';
    foreach (c; s[neg ? 1 : 0 .. $])
        if (c >= '0' && c <= '9')
            v = v * 10 + (c - '0');
    return neg ? -v : v;
}

private double parseF(scope const(char)[] s) nothrow @nogc
{
    import core.stdc.stdlib : strtod;

    char[64] buf = void;
    if (s.length >= buf.length)
        return 0;
    buf[0 .. s.length] = s[];
    buf[s.length] = 0;
    return strtod(buf.ptr, null);
}

/// Issue #3663: every error a script surfaces must carry an error code, so
/// clients switching on `-ERR ...` keep working. A message already starting
/// with an uppercase CODE + space is left alone (WRONGTYPE, READONLY, ...);
/// anything else is prefixed "ERR ". Result is staged in `buf`.
private const(char)[] ensureErrCode(ref ByteBuffer buf, const(char)[] msg) nothrow @nogc
{
    size_t i = 0;
    while (i < msg.length && msg[i] >= 'A' && msg[i] <= 'Z')
        i++;
    if (i > 0 && i < msg.length && msg[i] == ' ')
        return msg; // already coded
    buf.clear();
    buf.append("ERR ");
    buf.append(cast(const(ubyte)[]) msg);
    return cast(const(char)[]) buf.data;
}

/// Re-encodes a command as a RESP array into `dst` (an effect to log verbatim,
/// or a raft entry to propose).
private void encodeCmd(ref ByteBuffer dst, scope const(RVal)[] arr) nothrow @nogc
{
    dst.clear();
    repArrayHeader(dst, arr.length);
    foreach (ref a; arr)
        repBulk(dst, a.str);
}

private void encodeEffect(scope const(RVal)[] arr) nothrow @nogc
{
    encodeCmd(gCtx.effectBuf, arr);
}

private bool tCallWrote; // TLS: the last script command of this thread changed data, not under raft
private bool gRunAhead; // TLS: serveCmdSlot's call goes into the log with the script's others

// (raft) The answer when a script's writes did not make it into the log.
private string notLogged() nothrow @nogc
{
    import dreads.replicator : gReplicator;

    return gReplicator !is null && gReplicator.isLeader
        ? "NOREPLICAS Not enough good replicas to write."
        : "READONLY You can't write against a read only replica.";
}

/// Executes one script bridge command against `ks` at the frozen `clock`:
/// standalone dispatches and captures the effect (AOF sink); under raft
/// PROPOSES the effect through consensus so the leader's state only changes
/// via the log. Reply RESP lands in `reply`. Returns 0 ok, 1 = not the
/// leader, 2 = replication error. Runs on the MAIN thread (the single
/// keyspace writer) — inline for tests/standalone, or the cmd-drain in pool
/// mode. NOT @nogc: the raft path parks the fiber awaiting consensus.
package int executeScriptCommand(ref Keyspace ks, const ref RVal cmd,
        scope const(RVal)[] arr, bool isWrite, ulong clock, ulong userId, int respLevel,
        ref Arena arena, ref ByteBuffer reply, ref ByteBuffer effScratch) nothrow
{
    tCallWrote = false;
    import dreads.resp : gRespProto;

    // ACL: a redis.call must obey the CALLER's permissions, not the fact that
    // the caller was allowed to run EVAL. `userId` rides in from the connection
    // (invisible to Lua) — resolve it here on the writer thread and enforce
    // command/key/channel exactly like the top-level. This is why EVAL/FCALL need
    // no key-spec of their own: each redis.call round-trips here as a real command
    // (SET, GET, …) and is checked transparently, keys and all.
    if (userId != 0 && arr.length > 0)
    {
        import dreads.acl : aclLogAdd, aclLogReason, AclRefusal, aclRefusal, aclTellRefusal, aclUserById, aclUnrestricted;
        import dreads.stream : nowMs;

        auto u = aclUserById(userId);
        if (u is null) // deleted while its script runs
        {
            reply.clear();
            repError(reply, "NOPERM The user of this script no longer exists");
            return 0;
        }
        if (!aclUnrestricted(u))
        {
            // an ACL denial inside a script is logged with the "lua" context and
            // the calling command (eval); the object is the offending command/
            // key/channel from the redis.call.
            static void logDenial(string reason, const(char)[] obj,
                    const(char)[] uname) @trusted nothrow @nogc
            {
                static ByteBuffer ci; // TLS
                ci.clear();
                ci.append("id=0 addr=? name= cmd=eval");
                aclLogAdd(reason, "lua", obj, uname, cast(const(char)[]) ci.data, nowMs());
            }

            auto nm = arr[0].str;
            char[32] lbuf = void;
            AclRefusal no = AclRefusal("unknown", nm); // (there is no name so long)
            if (nm.length <= lbuf.length)
            {
                foreach (i, ch; nm)
                    lbuf[i] = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
                no = aclRefusal(u, cast(const(char)[]) lbuf[0 .. nm.length], arr, ks.db);
            }
            if (no.kind !is null)
            {
                if (auto reason = aclLogReason(no.kind))
                    logDenial(reason, no.what, u.name);
                reply.clear();
                aclTellRefusal(reply, u, no, arr);
                return 0;
            }
        }
    }

    // run the command at the script's RESP level so its reply (e.g. DEBUG
    // PROTOCOL, HGETALL) is framed the way redis.call should see it; restore
    // the client's level right after (dispatch of reads doesn't yield)
    auto savedProto = gRespProto;
    gRespProto = respLevel;
    scope (exit)
        gRespProto = savedProto;

    reply.clear();

    // Pipeline-top stats + deny-OOM for the sub-command, on the MAIN thread (a
    // redis.call round-trips here), so both are counted like any top-level command
    // and the errorstat HashMap is never touched from the Lua worker.
    import dreads.stats : statCall, statRejected, statErrorReply, gTotalErrorReplies;
    import dreads.acl : aclCmdIndex;
    import dreads.commands : isDenyOomCommand, isPausedByWrite;

    int cidx = -1;
    {
        import dreads.aclcat : CMD_NAME_MAX;

        char[CMD_NAME_MAX] up = void, lo = void;
        auto nm = arr.length ? arr[0].str : null;
        if (nm.length && nm.length <= up.length)
        {
            foreach (i, ch; nm)
            {
                up[i] = ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch;
                lo[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
            }
            cidx = aclCmdIndex(cast(const(char)[]) lo[0 .. nm.length]);
            auto ucName = cast(const(char)[]) up[0 .. nm.length];
            // RO-write: a read-only script (EVAL_RO / no-writes) can't run a write
            // or a may-replicate command (PUBLISH/PFCOUNT). Covers reads too, so it
            // sits before the isWrite-gated deny-OOM check.
            if (gScriptReadOnly && isPausedByWrite(ucName))
            {
                enum ro = "ERR Write commands are not allowed from read-only scripts.";
                repError(reply, ro);
                statRejected(cidx);
                statErrorReply(ro);
                return 0;
            }
            if (isWrite && isDenyOomCommand(ucName)
                && !gScriptAllowOom && !gScriptWrote && scriptHasNoRoom())
            {
                enum oom = "OOM command not allowed when used memory > 'maxmemory'.";
                repError(reply, oom);
                statRejected(cidx); // refused before running
                statErrorReply(oom);
                return 0;
            }
        }
    }
    // Count the executed sub-command (a leaf: its error, if any, is the real one).
    immutable subPrev = gTotalErrorReplies;
    scope (exit)
        if (cidx >= 0)
        {
            auto rd = reply.data;
            immutable errored = rd.length > 0 && rd[0] == '-';
            if (errored && gTotalErrorReplies == subPrev)
                statErrorReply(cast(const(char)[]) rd);
            statCall(cidx, errored);
        }

    import dreads.commands : gInScript, raftLogsByIdx;
    import dreads.hotkeys : tPartOf;
    import dreads.replicator : gReplicator;

    if (!isWrite && !raftLogsByIdx(cidx)) // (GETEX: a read that may write)
    {
        if (gScriptEveryShard !is null && !tScriptInPart)
        {
            encodeCmd(effScratch, arr);
            if (gScriptAskAll !is null && gScriptAskAll(cidx, cmd))
                return SCRIPT_ASK_ALL;
            if (gScriptEveryShard(cmd, effScratch.data, cast(ushort) ks.db, respLevel, reply, arena))
                return 0;
        }
        tPartOf++;
        gInScript = true;
        dispatch(cmd, ks, reply, arena, clock);
        gInScript = false;
        tPartOf--;
        return 0;
    }
    import dreads.commands : propagationOverride;
    import dreads.obj : gDbs, NUM_DBS;
    import dreads.replicator : gReplicator;
    import dreads.stream : nowMs;

    if (gReplicator !is null)
    {
        encodeCmd(effScratch, arr);
        if (effScratch.length > gReplicator.MAX_COMMAND - UNIT_MAX - 1024)
        {
            repError(reply, "ERR command too large for the replication log (48 MB at most in a script)");
            return 0;
        }
        auto dbIdx = cast(size_t) ks.db;
        if (dbIdx >= NUM_DBS)
            dbIdx = 0;
        if (gRunAhead)
        {
            if (!gReplicator.isLeader || !(gThreadsPolicy ? tFenced : tScriptHold)) // (the hold was given up)
                return 1;
            gInScript = true;
            gScriptRunAhead(cmd, cast(ushort) dbIdx, clock, arena, reply);
            gInScript = false;
            gCmdSlot.logs = true;
            gScriptWrote = true;
            return 0;
        }
        if (gScriptShardPropose !is null)
        {
            if (!gReplicator.isLeader)
                return 1;
            gScriptShardPropose(effScratch.data, cast(ushort) dbIdx, reply);
            gScriptWrote = true;
            return 0;
        }
        try
        {
            if (!gReplicator.isLeader)
                return 1;
            gReplicator.proposeWrite(effScratch.data, nowMs(), cast(ushort) dbIdx, reply);
        }
        catch (Exception)
            return 2;
        gScriptWrote = true;
        return 0;
    }
    // a write on every shard (FLUSHALL...): each one runs it and logs it itself
    if (gScriptEveryShard !is null && !tScriptInPart)
    {
        encodeCmd(effScratch, arr);
        if (gScriptEveryShard(cmd, effScratch.data, cast(ushort) ks.db, respLevel, reply, arena))
        {
            if (reply.length > 0 && reply.data[0] != '-')
                gScriptWrote = tCallWrote = true;
            return 0;
        }
    }
    // standalone: dispatch with the frozen clock, then log the effect
    import dreads.commands : dispatchWrite, gWriteNoOp;

    tPartOf++;
    gInScript = true;
    dispatchWrite(cmd, ks, reply, arena, clock, cidx);
    gInScript = false;
    tPartOf--;
    auto rd = reply.data;
    if (rd.length > 0 && rd[0] != '-' && (isWrite || !propagationOverride.empty)
            && !gWriteNoOp)
    {
        tCallWrote = true;
        if (gScriptEffectSink !is null)
        {
            if (!propagationOverride.empty)
                gScriptEffectSink(propagationOverride.data);
            else
            {
                encodeCmd(effScratch, arr);
                gScriptEffectSink(effScratch.data);
            }
        }
    }
    if (tCallWrote || isWrite && rd.length > 0 && rd[0] != '-')
        gScriptWrote = true; // (from here on it is not refused for memory, changed or not)
    gWriteNoOp = false; // (the EVAL's own from here on)
    propagationOverride.clear();
    return 0;
}

// ---------------------------------------------------------------------------
// Lua worker thread — scripts run OFF the event loop on one dedicated thread
// (SPSC queues both ways), so a busy script can't stall the main loop and a
// SCRIPT KILL delivered on the main loop reaches the worker's hook. Scripts are
// atomic: see dreads.hold and the mailbox below. The
// keyspace stays single-writer: every redis.call round-trips to the main
// thread, which executes it and replies. Falls back to INLINE execution when
// the pool isn't started (unit tests, standalone-without-pool).
// ---------------------------------------------------------------------------

import core.atomic : atomicFence, atomicLoad, atomicStore, cas, MemoryOrder, pause;
import core.sync.event : Event;
import core.time : MonoTime, msecs;
import vibe.core.core : runTask, sleep, yield;
import vibe.core.sync : createManualEvent, createSharedManualEvent, LocalManualEvent, ManualEvent;
import vibe.core.taskpool : TaskPool;

import dreads.alloc : gThreadsPolicy, MAX_SHARDS;
import dreads.config : gConfig;
import dreads.hold : tFenced, scriptHoldBegin, scriptHoldEnd, scriptHoldEndOf, scriptHoldTurn,
    tExecRunning, tScriptHold;
import dreads.raftq : CrossQueue;
import dreads.shard : gShardCount, sharded, tShard;

public enum LuaReqKind : ubyte
{
    eval,
    fcall,
    function_,
    script
}

private struct ReqSlot
{
    LuaReqKind kind;
    bool bySha, readOnly;
    ushort db;
    ulong clock;
    ulong userId; // the calling ACL user (0 = no enforcement)
    int clientResp; // the client's RESP level (final reply framing on worker)
    uint shard; // the requester's shard: keyless commands run there
    bool noRoom; // --threads: over maxmemory, and nothing could go
    ulong* callerCmds; // the caller's tot-cmds counter (may be null)
    ulong callerTrack; // see gScriptCallerTrack
    uint releaseGen; // outcome: the requester ends this script's hold on its shard
    bool attended; // the requester's thread is serving the mailbox (see gMail)
    bool wrote; // outcome: the script wrote something
    ByteBuffer args; // RESP-encoded arg array (stable across the hand-off)
    ByteBuffer reply; // filled by the Lua thread
    shared(ManualEvent) done;
    bool ready;
    ReqSlot* nextFree;
}

private enum CmdOp : ubyte
{
    call, // one redis.call
    release, // the script ended: finish its writes here, let the clients back in
    aclCheck, // redis.acl_check_cmd: only the shards know the users
    share, // threads policy: this thread's part of a call to all of them
    join, // ditto: the parts made one, by the script's own thread
    fence, // sharded raft: hold the node's other proposals...
    unfence, // ...and let them go
    commit // raft: the script's writes so far, for the log (main thread)
}

private struct CmdSlot
{
    CmdOp op;
    uint gen; // the script's number
    bool begin; // the script's first call on this shard: take the hold
    bool attending; // outcome: this shard keeps serving through the mailbox
    ByteBuffer bytes; // RESP command from the bridge
    ushort db;
    ulong clock;
    ulong userId; // calling ACL user (0 = no enforcement), rides the round-trip
    bool isWrite;
    int resp; // gRespProto to run the command at (script's setresp)
    const(ubyte)[] reply; // in the serving shard's own buffer, until its next call
    int status; // 0 ok / 1 readonly-replica / 2 repl error
    bool needDone; // outcome: call gScriptShardDone on this shard at the end
    bool unit; // raft: run it here, it goes into the log with the script's other writes
    bool logs; // outcome: it did, and may have changed something
    const(ubyte)[] entry; // commit: the entry
    ulong doneDbs; // release: databases written here (see gScriptShardDone)
    ulong* callerCmds;
    ulong callerTrack;
    shared(ManualEvent) done;
    bool ready;
}

private shared TaskPool gLuaPool;
package __gshared bool gLuaPoolUp; // pool started? (server sets it)
private __gshared CrossQueue gReqQ; // main -> lua: execution requests
private __gshared CrossQueue[] gCmdQs; // lua -> each shard: redis.call round-trips
private __gshared CmdSlot gCmdSlot; // reused: the Lua thread runs one call at a time
private __gshared Mutex gReqLock; // gReqQ has ONE producer side; every shard feeds it
private ReqSlot* gReqFree; // per thread (TLS): a slot returns to the shard that took it

// pool-mode signal: THREAD-LOCAL — true only on the Lua worker thread while a
// script runs. Must NOT be __gshared: the main thread has to see false so its
// SCRIPT KILL / routing guards work while the worker is busy.
private bool gPoolMode;
private ushort gPoolDb;
private ulong gPoolClock;
private uint gPoolShard; // the requester's shard
private bool gPoolNoRoom;
private ulong* gPoolCallerCmds;
private ulong gPoolCallerTrack;
private bool gPoolCallerHolds; // unsharded: the requester took the hold itself
private ulong[MAX_SHARDS] gPoolWrote; // per shard, the written databases it must finish
private bool[MAX_SHARDS] gPoolHeld; // the shards this script holds
private uint gPoolGen; // numbers the scripts
// Raft: the running script's writes, not in the log yet (Lua thread).
private ByteBuffer gUnitCmds; // each one a bulk string
private uint gUnitCount;
private ushort gUnitDb, gUnitLastDb;
// Scripts that queued behind it join its entry (the same holds, the same clock, one
// commit): these ended and their clients are not told yet. What the first `gBatchSafe` of
// them wrote is committed already.
private ReqSlot*[64] gBatch;
private size_t gBatchLen, gBatchSafe;
private MonoTime gBatchSince;
private enum BATCH_TIME = 2.msecs; // the shards are held meanwhile
private enum UNIT_MAX = 16 << 20; // then what there is goes first: a frame ends at 64 MB
private bool gPoolFenced; // sharded raft: the node's other proposals are stopped

/// Binds gCtx for the run: inline uses the passed keyspace and the wall clock;
/// pool mode carries the request's db/clock and round-trips instead.
private void bindBridgeContext(Keyspace* ks) nothrow @nogc
{
    import dreads.det : detNow = now;

    if (gPoolMode)
    {
        gCtx.ks = null;
        gCtx.viaPool = true;
        gCtx.db = gPoolDb;
        gCtx.clock = gPoolClock;
        gCtx.userId = gPoolScriptUser;
    }
    else
    {
        gCtx.ks = ks;
        gCtx.viaPool = false;
        gCtx.db = 0;
        gCtx.clock = detNow();
        gCtx.userId = gPendingScriptUser;
    }
}

/// The same question for the requester's shard, from the Lua thread.
private bool poolAclCheck(scope const(RVal)[] arr) nothrow
{
    encodeCmd(gCmdSlot.bytes, arr);
    gCmdSlot.userId = gCtx.userId;
    gCmdSlot.begin = false;
    gCmdSlot.op = CmdOp.aclCheck;
    return cmdSlotRun(gPoolShard) && gCmdSlot.status == 0;
}

/// Bridge (Lua thread): post one command to the thread that owns its key (the
/// main thread when not sharded) and await its reply. Returns the execute
/// status; the RESP reply lands in `reply`.
private int poolRoundTrip(scope const(RVal)[] arr, bool isWrite, ref ByteBuffer reply) nothrow
{
    import dreads.replicator : gReplicator;

    // (threads with raft: all by the main thread, which feeds the log and applies it)
    uint shard = gThreadsPolicy && gReplicator !is null ? 0 : gPoolShard;
    if (gScriptRoute !is null)
    {
        RVal cmd;
        cmd.type = RType.Array;
        cmd.arr = cast(RVal[]) arr;
        immutable owner = gScriptRoute(cmd);
        if (owner == SCRIPT_CROSSSLOT)
        {
            reply.clear();
            repError(reply, "CROSSSLOT Keys in request don't hash to the same slot");
            return 0;
        }
        if (owner >= 0)
            shard = owner;
    }
    bool unit;
    if (gScriptUnitCmd !is null)
    {
        RVal cmd;
        cmd.type = RType.Array;
        cmd.arr = cast(RVal[]) arr;
        unit = gScriptUnitCmd(cmd);
        // one that goes its own way must find in the log what came before it
        if (gUnitCount != 0 && isWrite && !unit && !commitUnit())
            return 2;
        import dreads.hold : gHoldMayEnd;

        atomicStore(gHoldMayEnd, isWrite && !unit);
    }
    scope (exit)
    {
        import dreads.hold : gHoldMayEnd;

        if (gScriptUnitCmd !is null)
            atomicStore(gHoldMayEnd, false);
    }
    encodeCmd(gCmdSlot.bytes, arr);
    gCmdSlot.unit = unit;
    gCmdSlot.logs = false;
    gCmdSlot.db = gCtx.db;
    gCmdSlot.clock = gCtx.clock;
    gCmdSlot.userId = gCtx.userId;
    gCmdSlot.isWrite = isWrite;
    gCmdSlot.resp = gScriptResp;
    gCmdSlot.callerCmds = gPoolCallerCmds;
    gCmdSlot.callerTrack = gPoolCallerTrack;
    reply.clear();
    if (gScriptFence !is null && !gPoolFenced)
    {
        gPoolFenced = true;
        gCmdSlot.op = CmdOp.fence;
        if (!cmdSlotRun(0) || gCmdSlot.status != 0)
            return 2;
    }
    gCmdSlot.op = CmdOp.call;
    gCmdSlot.gen = gPoolGen;
    gCmdSlot.begin = !gPoolHeld[shard] && !gPoolCallerHolds;
    if (gCmdSlot.begin)
        gPoolHeld[shard] = true;
    if (!cmdSlotRun(shard))
    {
        repError(reply, "ERR script command dispatch failed");
        return 0;
    }
    if (gCmdSlot.needDone)
        gPoolWrote[shard] |= 1UL << gCtx.db;
    reply.append(gCmdSlot.reply);
    immutable status = gCmdSlot.status; // gScriptWrote is set by the shard that ran it
    if (status == SCRIPT_ASK_ALL)
        return askAllThreads(shard, reply);
    if (gCmdSlot.logs)
    {
        if (gUnitCount == 0)
            gUnitDb = gUnitLastDb = gCtx.db;
        else if (gUnitLastDb != gCtx.db)
        {
            import core.stdc.stdio : snprintf;

            char[40] b = void;
            char[8] num = void;
            immutable n = snprintf(num.ptr, num.length, "%u", cast(uint) gCtx.db);
            immutable m = snprintf(b.ptr, b.length, "*2\r\n$6\r\nSELECT\r\n$%d\r\n%s\r\n", n, num.ptr);
            repBulk(gUnitCmds, b[0 .. m]);
            gUnitCount++;
            gUnitLastDb = gCtx.db;
        }
        repBulk(gUnitCmds, cast(const(char)[]) gCmdSlot.bytes.data);
        gUnitCount++;
        if (gUnitCmds.length > UNIT_MAX && !commitUnit())
            return 2;
    }
    return status;
}

private __gshared ByteBuffer[] gShares; // the Lua thread's, read by whoever joins them

/// The command in gCmdSlot, asked of each thread in turn.
private int askAllThreads(uint mine, ref ByteBuffer reply) nothrow
{
    if (gShares.length == 0)
        gShares = new ByteBuffer[](gCmdQs.length);
    gCmdSlot.op = CmdOp.share;
    foreach (uint t, ref b; gShares)
    {
        b.clear();
        if (cmdSlotRun(t))
            b.append(gCmdSlot.reply);
    }
    gCmdSlot.op = CmdOp.join;
    reply.clear();
    if (cmdSlotRun(mine))
        reply.append(gCmdSlot.reply);
    return 0;
}

/// The script's writes so far go into the log as one entry. False: they are lost.
private bool commitUnit() nothrow
{
    static ByteBuffer entry;
    entry.clear();
    repArrayHeader(entry, 2 + gUnitCount);
    repBulk(entry, "MULTI");
    repBulk(entry, ""); // no watched keys
    entry.append(gUnitCmds.data);
    gUnitCmds.clear();
    gUnitCount = 0;
    gCmdSlot.op = CmdOp.commit;
    gCmdSlot.entry = entry.data;
    gCmdSlot.db = gUnitDb;
    gCmdSlot.clock = gCtx.clock;
    immutable done = cmdSlotRun(0) && gCmdSlot.status == 0;
    if (!done)
    {
        foreach (slot; gBatch[gBatchSafe .. gBatchLen])
        {
            slot.reply.clear();
            repError(slot.reply, notLogged());
        }
    }
    gBatchSafe = gBatchLen;
    return done;
}

// THE MAILBOXES. While a script is short, the thread of the shard it is working on
// does not go back to its event loop between two redis.calls: it stays here and
// serves gCmdSlot directly. Nothing else can run on that shard, and a round trip
// is two cache-line handoffs instead of two event-loop wakes. One shard at most
// attends at any time (gAttended, the Lua thread's view).
private enum Mail : uint
{
    idle, // the shard is waiting for a call
    posted, // gCmdSlot holds one
    detach, // Lua: go back to your loop
    release, // Lua: the script ended, drop the hold and go back to your loop
    left // the shard is not attending
}

// One box per shard. The shard writes idle (only after it left the previous
// attendance) and left; the Lua thread moves idle to the other three and never
// waits for the shard to notice, except for the outcome of a call.
private struct MailBox
{
    align(64) shared uint word = Mail.left;
    shared bool parked;
    Event ev;
}

private __gshared MailBox[] gMail;
private __gshared Event gLuaEvt; // each side parks after a short spin
private shared bool gLuaParked;
private __gshared int gMailSpin; // 0 when there is no CPU to spare for spinning
private int gAttended = -1; // Lua thread: the shard serving its box
private __gshared bool gAttendedByReq; // Lua thread: the box is served by the EVAL's own fiber
private enum ATTEND_BUDGET = 5.msecs; // then the loop runs again, behind the gate
private enum ATTEND_AGAIN = 1.msecs; // each later turn, for a script that keeps calling
private enum ATTEND_CHECK = 32; // calls between two looks at the clock
private bool tMailBusy; // this shard left its box in the middle of a stream of calls
private bool tServedCall; // this thread ran a redis.call since the flag was cleared
private uint tReqOut; // this thread's requests now with the Lua thread

private bool slotReady() nothrow @nogc
{
    return atomicLoad!(MemoryOrder.acq)(*cast(shared(bool)*)&gCmdSlot.ready);
}

private void unpark(ref shared bool parked, ref Event ev) nothrow @nogc
{
    atomicFence(); // our publish before the load (Dekker with the parking side)
    if (atomicLoad(parked))
        ev.setIfInitialized();
}

/// Shard side: serve this shard's box until told to leave or `until` passes.
private void attendMail(uint shard, MonoTime until) nothrow
{
    auto box = &gMail[shard];
    int spins = 0;
    uint calls = 0;
    tMailBusy = false;
    for (;;)
    {
        immutable m = atomicLoad!(MemoryOrder.acq)(box.word);
        if (m == Mail.posted)
        {
            immutable last = gCmdSlot.op == CmdOp.release;
            serveCmdSlot();
            // A script that calls without a pause never leaves the box idle: the
            // time is up for it too, or this thread's clients wait for luck.
            immutable busy = !last && ++calls % ATTEND_CHECK == 0 && MonoTime.currTime >= until;
            tMailBusy = busy;
            atomicStore!(MemoryOrder.rel)(box.word, last || busy ? Mail.left : Mail.idle);
            atomicStore!(MemoryOrder.rel)(*cast(shared(bool)*)&gCmdSlot.ready, true);
            unpark(gLuaParked, gLuaEvt);
            if (last || busy)
                return;
            spins = 0;
            continue;
        }
        if (m == Mail.detach || m == Mail.release)
        {
            atomicStore!(MemoryOrder.rel)(box.word, Mail.left);
            if (m == Mail.release)
                scriptHoldEnd();
            return;
        }
        if (spins++ < gMailSpin)
        {
            pause();
            continue;
        }
        immutable now = MonoTime.currTime;
        if (now >= until)
        {
            if (cas(&box.word, cast(uint) Mail.idle, cast(uint) Mail.left))
                return;
            continue; // something was just posted
        }
        atomicStore(box.parked, true);
        atomicFence();
        if (atomicLoad(box.word) == Mail.idle)
            cast(void) box.ev.wait(until - now);
        atomicStore(box.parked, false);
    }
}

/// Lua side: tell the attending shard something. false = it is not attending.
private bool mail(Mail what) nothrow
{
    if (gAttended < 0)
        return false;
    auto box = &gMail[gAttended];
    immutable there = cas(&box.word, cast(uint) Mail.idle, cast(uint) what);
    if (there)
        unpark(box.parked, box.ev);
    if (!there || what != Mail.posted)
        gAttended = -1;
    return there;
}

/// Hand gCmdSlot to `shard` and wait until it is served.
private bool cmdSlotRun(uint shard) nothrow
{
    gCmdSlot.ready = false;
    gCmdSlot.status = 0;
    if (gAttended == cast(int) shard)
    {
        if (mail(Mail.posted))
        {
            int spins = 0;
            while (!slotReady())
            {
                if (spins++ < gMailSpin)
                {
                    pause();
                    continue;
                }
                atomicStore(gLuaParked, true);
                atomicFence();
                if (!slotReady())
                    cast(void) gLuaEvt.wait();
                atomicStore(gLuaParked, false);
            }
            if (gCmdSlot.op == CmdOp.release)
                gAttended = -1;
            return true;
        }
    }
    else // a shard that waits in its box must not stall this one
        cast(void) mail(Mail.detach);
    gCmdSlot.attending = false;
    try
    {
        gCmdQs[shard].put(null, cast(void*)&gCmdSlot, 0);
        while (!slotReady())
        {
            auto ec = gCmdSlot.done.emitCount;
            if (slotReady())
                break;
            cast(void) gCmdSlot.done.waitUninterruptible(ec);
        }
    }
    catch (Exception)
        return false;
    if (gCmdSlot.attending)
    {
        gAttended = cast(int) shard;
        gAttendedByReq = false;
    }
    return true;
}

/// The scripts of the batch ended, `gBatch` has them all: every shard they held lets its clients back in. Where there is
/// something to finish (wakes, AOF), it is done before the caller gets its reply.
private void poolScriptDone(ReqSlot* req) nothrow
{
    // before anybody else can see what they wrote
    if (gUnitCount != 0)
        cast(void) commitUnit();
    foreach (i, ref held; gPoolHeld[0 .. gCmdQs.length])
        if (held)
        {
            held = false;
            if (gPoolWrote[i] == 0) // nothing to finish there: no need to wait
            {
                if (gAttended == cast(int) i && mail(Mail.release))
                    continue;
                if (i == gPoolShard) // its fiber is about to be woken anyway
                    req.releaseGen = gPoolGen;
                else
                    gCmdQs[i].put(null, null, gPoolGen);
                continue;
            }
            gCmdSlot.op = CmdOp.release;
            gCmdSlot.doneDbs = gPoolWrote[i];
            gPoolWrote[i] = 0;
            cast(void) cmdSlotRun(cast(uint) i);
        }
    if (gPoolFenced)
    {
        gPoolFenced = false;
        gCmdSlot.op = CmdOp.unfence;
        cast(void) cmdSlotRun(0);
    }
}

/// Start the Lua worker thread and the main-side command drain. Called once at
/// server boot. After this, EVAL/FCALL/FUNCTION/SCRIPT route through the pool.
public void startLuaScriptPool() nothrow
{
    try
    {
        gReqLock = new Mutex;
        gReqQ = new CrossQueue(1024);
        gCmdQs = new CrossQueue[](gThreadsPolicy ? gConfig.threads : sharded() ? gShardCount : 1);
        foreach (ref q; gCmdQs)
            q = new CrossQueue(8); // one call in flight, ever
        gCmdSlot.done = createSharedManualEvent();
        gLuaEvt.initialize(false, false);
        gMail = new MailBox[](gCmdQs.length);
        foreach (ref box; gMail)
            box.ev.initialize(false, false);
        gMailSpin = usableCpus() > gCmdQs.length ? 2000 : 0;
        gLuaPool = new shared TaskPool(1, "lua");
        gLuaPool.runTask(&luaThreadEntry); // not runTaskH: see startShards
        runTask(() nothrow { scriptCmdDrain(0); }); // the other shards start their own
        gLuaPoolUp = true;
    }
    catch (Exception)
    {
    }
}

/// Stop and join the Lua worker thread. The pool's worker is a NON-daemon thread
/// running an infinite drain loop, so without this druntime blocks on it when
/// main() returns — the server appears to hang for seconds on SIGTERM. Call once
/// at shutdown, after the event loop has returned.
public void shutdownLuaScriptPool() nothrow
{
    if (!gLuaPoolUp || gLuaPool is null)
        return;
    gLuaPoolUp = false;
    try
        (cast(TaskPool) gLuaPool).terminate(); // stops the pool loop and joins the thread
    catch (Exception)
    {
    }
}

/// CPUs this process may run on.
private int usableCpus() nothrow @trusted
{
    version (linux)
    {
        import core.sys.linux.sched : CPU_COUNT, cpu_set_t, sched_getaffinity;

        cpu_set_t mask;
        if (sched_getaffinity(0, mask.sizeof, &mask) == 0)
            return CPU_COUNT(&mask);
    }
    return 2;
}

private LocalManualEvent tReqOutEvt; // a request of this thread came back
private bool tReqOutEvtInit;
private uint tExecWaiting; // EXECs parked in scriptExecAlone

private void waitReqOut() nothrow
{
    if (!tReqOutEvtInit)
    {
        tReqOutEvt = createManualEvent();
        tReqOutEvtInit = true;
    }
    immutable ec = tReqOutEvt.emitCount;
    cast(void) tReqOutEvt.waitUninterruptible(50.msecs, ec);
}

/// Unsharded: an EXEC with a script inside waits here until no other script is
/// queued or running. If the caller then does not yield, its scripts run alone.
public void scriptExecAlone() nothrow
{
    if (tReqOut == 0 && !tScriptHold)
        return;
    tExecWaiting++;
    while (tReqOut != 0 || tScriptHold)
        waitReqOut();
    tExecWaiting--;
}

/// Main-side: hand a script request to the Lua thread and await its reply.
public void luaExecOnPool(LuaReqKind kind, scope const(RVal)[] args, bool bySha,
        bool readOnly, ushort db, ulong clock, ulong userId, ref ByteBuffer o) nothrow
{
    import dreads.replicator : gReplicator;

    auto callerCmds = gScriptCallerCmds; // (these first: making room may wait)
    immutable callerTrack = gScriptCallerTrack;
    gScriptCallerCmds = null;
    gScriptCallerTrack = 0;
    if (gScriptInParts !is null)
        tScriptNoRoom = false;
    // (a script with flags is refused as a whole where there is no room)
    if (gConfig.maxmemory != 0 && gReplicator is null && !tScriptHold && gScriptMakeRoom !is null
            && (kind == LuaReqKind.eval || kind == LuaReqKind.fcall))
        tScriptNoRoom = !gScriptMakeRoom();
    auto slot = acquireReqSlot();
    slot.kind = kind;
    slot.bySha = bySha;
    slot.readOnly = readOnly;
    slot.db = db;
    slot.clock = clock;
    slot.userId = userId; // captured here (main thread) before the hand-off
    slot.clientResp = gRespProto; // this thread's TLS: this connection's level
    slot.shard = tShard;
    slot.noRoom = tScriptNoRoom;
    slot.callerCmds = callerCmds;
    slot.callerTrack = callerTrack;
    encodeCmd(slot.args, args);
    slot.ready = false;
    slot.releaseGen = 0;
    // Unsharded and alone: this fiber takes the hold and serves the script's
    // calls itself, from here. No other fiber of the thread runs meanwhile, so
    // an EVAL inside MULTI/EXEC keeps the whole transaction atomic too (EXEC
    // made sure we are alone: scriptExecAlone). With one CPU for both threads,
    // letting requests queue up shares the switches better: only EXEC does it.
    // (Raft needs the loop: a write waits for its commit.)
    while (tExecWaiting != 0 && !tExecRunning)
        waitReqOut(); // an EXEC is waiting for its turn: get in line behind it
    slot.attended = !sharded() && gReplicator is null && tReqOut == 0 && !tScriptHold
        && (gMailSpin != 0 || tExecRunning);
    if (slot.attended)
    {
        scriptTakes(0);
        atomicStore(gMail[0].word, Mail.idle);
    }
    tReqOut++;
    scope (exit)
    {
        tReqOut--;
        if (slot.attended)
            scriptHoldEnd();
        else if (slot.releaseGen != 0)
            scriptHoldEndOf(slot.releaseGen);
        if (tReqOutEvtInit)
            cast(void) tReqOutEvt.emit();
        releaseReqSlot(slot);
    }
    try
    {
        auto ec = slot.done.emitCount;
        // The ring is single-producer and any shard may be here: push under the
        // lock, never yield with it held (full = retry after a tick).
        for (;;)
        {
            gReqLock.lock_nothrow();
            immutable pushed = gReqQ.tryPut(null, cast(void*) slot, 0);
            gReqLock.unlock_nothrow();
            if (pushed)
                break;
            sleep(1.msecs);
        }
        gReqQ.nudge();
        if (slot.attended)
        {
            immutable inExec = tExecRunning;
            tServedCall = false;
            attendMail(0, MonoTime.currTime + ATTEND_BUDGET);
            // still computing and no call yet: it holds nothing (its first call
            // takes the hold again)
            if (!tServedCall && !inExec)
                scriptHoldEnd();
        }
        while (!slot.ready)
        {
            ec = slot.done.emitCount;
            if (slot.ready)
                break;
            slot.done.waitUninterruptible(ec);
        }
    }
    catch (Exception)
    {
        repError(o, "ERR script execution failed");
        return;
    }
    o.append(slot.reply.data);
    tPoolWrote = slot.wrote;
}

private ReqSlot* acquireReqSlot() nothrow
{
    if (gReqFree !is null)
    {
        auto s = gReqFree;
        gReqFree = s.nextFree;
        s.nextFree = null;
        return s;
    }
    auto s = new ReqSlot; // one-time GC as the pool of in-flight EVALs grows
    try
        s.done = createSharedManualEvent();
    catch (Exception)
    {
    }
    return s;
}

private void releaseReqSlot(ReqSlot* s) nothrow
{
    s.nextFree = gReqFree;
    gReqFree = s;
}

/// Routes a script entry through the pool when it's up and we're on the main
/// thread; true = handled (caller returns). On the Lua thread (gPoolMode) it
/// returns false so the real body runs.
private bool routeToPool(LuaReqKind kind, scope const(RVal)[] args, ref Keyspace ks,
        ref ByteBuffer o, bool bySha, bool readOnly) nothrow
{
    if (!gLuaPoolUp || gPoolMode)
        return false;
    import dreads.det : detNow = now;
    import dreads.obj : gDbs, NUM_DBS;

    auto dbi = cast(size_t) ks.db;
    if (dbi >= NUM_DBS)
        dbi = 0;
    immutable user = gPendingScriptUser;
    gPendingScriptUser = SCRIPT_NOBODY; // taken
    luaExecOnPool(kind, args, bySha, readOnly, cast(ushort) dbi, detNow(), user, o);
    return true;
}

/// End the batch: its writes are committed, the shards let go, the clients answered.
private void poolBatchDone() nothrow
{
    import core.atomic : atomicStore;

    if (gBatchLen == 0)
        return;
    poolScriptDone(gBatch[gBatchLen - 1]);
    atomicStore(gScriptRunning, false); // before the clients can ask
    foreach (slot; gBatch[0 .. gBatchLen])
    {
        immutable attended = slot.attended; // the slot is reused once ready
        atomicStore(*cast(shared(bool)*)&slot.ready, true);
        if (attended && mail(Mail.detach) && gAttendedByReq)
        {
        } // it reads slot.ready on its way out
        else // (the box may have passed to the shard's other fiber)
            slot.done.emit();
    }
    gBatchLen = gBatchSafe = 0;
}

/// The Lua worker thread: drain requests, run each script, reply. One request
/// at a time — the VM and its lua_State are affine to this thread.
private static void luaThreadEntry() nothrow
{
    import dreads.alloc : LUA_ALLOC_SLOT, setAllocShard;

    setAllocShard(LUA_ALLOC_SLOT); // never shard 0's freelists (see dreads.alloc)
    static ByteBuffer payload;
    static Arena arena;
    while (true)
    {
        try
        {
            // the next request often comes at once: skip a park and a wake
            for (int i = 0; i < gMailSpin && gReqQ.length == 0; i++)
                pause();
            poolBatchDone(); // (left open only by an exception)
            gReqQ.waitData();
            void* tag;
            ulong meta;
            uint kind;
            while (gReqQ.take(payload, tag, meta, kind))
            {
                auto slot = cast(ReqSlot*) tag;
                if (slot.kind != LuaReqKind.eval && slot.kind != LuaReqKind.fcall)
                    poolBatchDone();
                arena.reset();
                import core.atomic : atomicStore;

                atomicStore(gScriptKillRequested, false); // one that came too late
                atomicStore(gScriptRunning, true);
                scope (exit)
                {
                    atomicStore(gScriptRunning, false);
                    atomicStore(gScriptKillRequested, false); // consume any pending kill
                }
                // reconstruct the arg array from the RESP payload
                RVal cmd;
                size_t pos = 0;
                slot.reply.clear();
                if (parseValue(slot.args.data, pos, arena, cmd) != ParseStatus.ok
                        || cmd.type != RType.Array)
                {
                    repError(slot.reply, "ERR internal script marshalling error");
                }
                else
                {
                    gPoolMode = true;
                    gPoolDb = slot.db;
                    if (gUnitCount == 0)
                        gPoolClock = slot.clock; // else that of the entry it joins
                    gPoolScriptUser = slot.userId;
                    gPoolShard = slot.shard;
                    gPoolNoRoom = slot.noRoom;
                    gPoolCallerCmds = slot.callerCmds;
                    gPoolCallerTrack = slot.callerTrack;
                    gPoolCallerHolds = slot.attended;
                    if (gBatchLen == 0)
                    {
                        if (++gPoolGen == 0)
                            gPoolGen = 1;
                        gAttended = slot.attended ? cast(int) slot.shard : -1;
                        gAttendedByReq = slot.attended;
                    }
                    gScriptWrote = false;
                    gRespProto = slot.clientResp; // frame the final reply here
                    scope (exit)
                        gPoolMode = false;
                    auto a = cmd.arr;
                    // gDbs[0] is a placeholder; pool mode never dereferences ks
                    import dreads.obj : gDbs;

                    final switch (slot.kind)
                    {
                    case LuaReqKind.eval:
                        evalCommand(a, gDbs[0], slot.reply, arena, slot.bySha, slot.readOnly);
                        break;
                    case LuaReqKind.fcall:
                        fcallCommand(a, gDbs[0], slot.reply, arena, slot.readOnly);
                        break;
                    case LuaReqKind.function_:
                        functionCommand(a, gDbs[0], slot.reply, arena);
                        break;
                    case LuaReqKind.script:
                        scriptCommand(a, slot.reply);
                        break;
                    }
                }
                slot.wrote = gScriptWrote;
                if (gBatchLen == 0 && gUnitCount != 0)
                    gBatchSince = MonoTime.currTime;
                gBatch[gBatchLen++] = slot;
                if (gUnitCount == 0 || gBatchLen == gBatch.length || gReqQ.length == 0
                        || MonoTime.currTime - gBatchSince > BATCH_TIME)
                    poolBatchDone();
            }
        }
        catch (Exception)
        {
        }
    }
}

/// A shard's side of the bridge (one fiber per shard; shard 0 = the main thread,
/// the only one when not sharded): execute each round-tripped redis.call on this
/// thread's keyspace, capture the effect, reply to the Lua thread.
public void scriptCmdDrain(uint shard) nothrow
{
    import dreads.replicator : gReplicator;

    if (shard >= gCmdQs.length)
        return; // the pool failed to start
    static ByteBuffer payload;
    static MonoTime until;
    auto q = gCmdQs[shard];
    while (true)
    {
        try
        {
            q.waitData();
            void* tag;
            ulong meta;
            uint kind;
            while (q.take(payload, tag, meta, kind))
            {
                if (tag is null) // the script ended with nothing left to do here
                {
                    scriptHoldEndOf(cast(uint) meta);
                    continue;
                }
                if (gCmdSlot.op == CmdOp.call && gCmdSlot.begin)
                    scriptHoldTurn();
                serveCmdSlot();
                // (one that keeps calling gets the box again after each turn of the loop)
                if (gCmdSlot.op == CmdOp.call && (gCmdSlot.begin || tMailBusy))
                    until = MonoTime.currTime + (gCmdSlot.begin ? ATTEND_BUDGET : ATTEND_AGAIN);
                tMailBusy = false;
                // stay for the next call while the script is young (without a
                // spare CPU: only once it proved to make more than one)
                immutable stay = gCmdSlot.op == CmdOp.call && gReplicator is null
                    && (gMailSpin != 0 || !gCmdSlot.begin) && MonoTime.currTime < until;
                if (stay)
                {
                    atomicStore(gMail[shard].word, Mail.idle);
                    gCmdSlot.attending = true;
                }
                atomicStore(*cast(shared(bool)*)&gCmdSlot.ready, true);
                gCmdSlot.done.emit();
                if (stay)
                    attendMail(shard, until);
                if (gScriptPartsAfter !is null)
                    gScriptPartsAfter();
                if (tMailBusy)
                    yield(); // the next call may be here already: the loop first
            }
        }
        catch (Exception)
        {
        }
    }
}

/// Threads policy: this thread waits, without its event loop, for a partition that a script
/// holds. The script may be waiting for this very thread: serve it. False: it asked nothing.
public bool scriptServeWaiting(uint thread) nothrow
{
    if (gCmdQs.length <= thread || gCmdQs[thread].length == 0)
        return false;
    static ByteBuffer none;
    void* tag;
    ulong meta;
    uint kind;
    if (!gCmdQs[thread].take(none, tag, meta, kind))
        return false;
    if (tag is null)
        return true;
    serveCmdSlot();
    atomicStore(*cast(shared(bool)*)&gCmdSlot.ready, true);
    gCmdSlot.done.emit();
    return true;
}

/// The call that is served writes ahead of the raft log: it goes there with the script's others at its end.
public bool scriptRunsAhead() nothrow @nogc
{
    return gRunAhead;
}

/// Run what gCmdSlot asks for on this shard. The caller publishes `ready`.
private void serveCmdSlot() nothrow
{
    static Arena arena;
    static ByteBuffer eff;
    // One per shard, never one in the slot: a buffer grows in the allocator of the
    // thread that writes it, and the next call may be another shard's.
    static ByteBuffer reply;
    import dreads.obj : NUM_DBS;
    import dreads.replicator : gReplicator;
    import dreads.shard : siblingDb;

    auto slot = &gCmdSlot;
    final switch (slot.op)
    {
    case CmdOp.release:
        if (gScriptPartsDone !is null)
            return gScriptPartsDone();
        if (slot.doneDbs != 0 && gScriptShardDone !is null)
            gScriptShardDone(slot.doneDbs);
        scriptHoldEnd();
        return;
    case CmdOp.aclCheck:
        {
            arena.reset();
            RVal c;
            size_t at = 0;
            slot.status = parseValue(slot.bytes.data, at, arena, c) == ParseStatus.ok
                && aclAllows(slot.userId, c.arr) ? 0 : 1;
            return;
        }
    case CmdOp.fence:
        slot.status = gScriptFence(true) ? 0 : 2;
        return;
    case CmdOp.unfence:
        cast(void) gScriptFence(false);
        return;
    case CmdOp.commit:
        slot.status = gScriptCommit(slot.entry, slot.db, slot.clock) ? 0 : 2;
        return;
    case CmdOp.share:
    case CmdOp.join:
        {
            arena.reset();
            reply.clear();
            RVal c;
            size_t at = 0;
            immutable was = gRespProto;
            gRespProto = slot.resp;
            if (parseValue(slot.bytes.data, at, arena, c) != ParseStatus.ok)
                repError(reply, "ERR internal script command error");
            else if (slot.op == CmdOp.share)
                gScriptShare(c, slot.db, reply, arena);
            else
                gScriptJoin(c, gShares, reply);
            gRespProto = was;
            slot.reply = reply.data;
            return;
        }
    case CmdOp.call:
        break;
    }
    reply.clear();
    slot.reply = null;
    scope (exit)
        slot.reply = reply.data;
    slot.status = 0;
    slot.needDone = tCallWrote = false;
    tServedCall = true;
    if (gScriptInParts is null && (slot.begin || (gReplicator is null && !tScriptHold)))
    {
        immutable lim = gConfig.luaTimeLimitMs > 0 ? gConfig.luaTimeLimitMs : 5000;
        scriptTakes(gReplicator is null ? 0 : lim + 1000, slot.gen);
        if (gScriptHoldBarrier !is null && !gScriptHoldBarrier())
        {
            slot.status = 2;
            return;
        }
    }
    if (slot.callerCmds !is null)
        (*slot.callerCmds)++;
    arena.reset();
    RVal cmd;
    size_t pos = 0;
    if (parseValue(slot.bytes.data, pos, arena, cmd) == ParseStatus.ok
            && cmd.type == RType.Array && cmd.arr.length > 0)
    {
        auto dbi = slot.db < NUM_DBS ? slot.db : 0;
        gRunAhead = slot.unit;
        scope (exit)
            gRunAhead = false;
        if (monitored())
            monitorFeed(dbi, "lua", cmd.arr);
        if (gScriptInParts !is null)
        {
            slot.status = gScriptInParts(cmd, slot.isWrite, cast(ushort) dbi, slot.clock, slot.userId, slot.resp, arena, reply, eff);
            slot.needDone = true; // it may hold a partition now
            if (slot.status == SCRIPT_ASK_ALL)
                return;
        }
        else
            slot.status = executeScriptCommand(*siblingDb(dbi), cmd, cmd.arr,
                    slot.isWrite, slot.clock, slot.userId, slot.resp, arena, reply, eff);
    }
    else
        repError(reply, "ERR internal script command error");
    if (gScriptInParts is null && slot.callerTrack && !slot.isWrite && slot.status == 0 && reply.length && reply.data[0] != '-'
            && gScriptShardRead !is null)
        gScriptShardRead(slot.callerTrack, cmd);
    if (gScriptInParts is null)
        slot.needDone = slot.logs || tCallWrote && gScriptShardWrote !is null && gScriptShardWrote(cmd);
}

/// Lua return value -> RESP reply conversion rules.
private void luaToResp(lua_State* L, int idx, ref ByteBuffer o, int depth = 0) nothrow @nogc
{
    // deep/recursive tables would overflow the C stack; Redis caps the
    // conversion and emits this sentinel (the reply so far is already framed).
    // Each level also pushes onto the Lua stack, which the C API does NOT grow
    // on its own: past the reserved slots lua_rawgeti would write out of bounds
    // and silently corrupt the shared state, so reserve room before descending
    // and treat exhaustion as the same limit.
    if (depth > 1000 || lua_checkstack(L, 4) == 0)
    {
        repError(o, "ERR reached lua stack limit");
        return;
    }
    switch (lua_type(L, idx))
    {
    case LUA_TNIL:
        repNullBulk(o);
        break;
    case LUA_TBOOLEAN:
        // at setresp(3) booleans are real RESP3 booleans (#t/#f, or :1/:0
        // to a RESP2 client); the legacy setresp(2) rule is true->:1, false->nil
        if (gScriptResp >= 3)
            repBool(o, lua_toboolean(L, idx) != 0);
        else if (lua_toboolean(L, idx))
            repInt(o, 1);
        else
            repNullBulk(o);
        break;
    case LUA_TNUMBER:
        {
            int isnum;
            repInt(o, cast(long) lua_tonumberx(L, idx, &isnum)); // Redis truncates
            break;
        }
    case LUA_TSTRING:
        {
            size_t len;
            auto p = lua_tolstring(L, idx, &len);
            repBulk(o, p[0 .. len]);
            break;
        }
    case LUA_TTABLE:
        {
            // {err=...} / {ok=...} win over the array part. RAW gets: this
            // runs outside any pcall, and a table with a throwing __index
            // metamethod (the protected _G, a user metatable) would longjmp
            // straight through the D frames — a hard crash, not an error.
            lua_pushlstring(L, "err".ptr, 3);
            if (lua_rawget(L, idx) == LUA_TSTRING)
            {
                size_t len;
                auto p = lua_tolstring(L, -1, &len);
                auto msg = p[0 .. len];
                // a returned {err=...} without a CODE gets the default ERR
                // (redis.error_reply("") -> "ERR"); a coded one surfaces verbatim
                if (!startsWithCode(msg))
                {
                    static ByteBuffer eb; // TLS scratch
                    eb.clear();
                    eb.append("ERR");
                    if (msg.length)
                    {
                        eb.appendByte(' ');
                        eb.append(msg);
                    }
                    repError(o, cast(const(char)[]) eb.data);
                }
                else
                    repError(o, msg);
                lua_settop(L, lua_gettop(L) - 1);
                break;
            }
            lua_settop(L, lua_gettop(L) - 1);
            lua_pushlstring(L, "ok".ptr, 2);
            if (lua_rawget(L, idx) == LUA_TSTRING)
            {
                size_t len;
                auto p = lua_tolstring(L, -1, &len);
                repSimpleData(o, p[0 .. len]);
                lua_settop(L, lua_gettop(L) - 1);
                break;
            }
            lua_settop(L, lua_gettop(L) - 1);
            // {format="txt", string="..."} -> RESP3 verbatim / RESP2 bulk
            lua_pushlstring(L, "format".ptr, 6);
            if (lua_rawget(L, idx) == LUA_TSTRING)
            {
                size_t fl;
                auto fp = lua_tolstring(L, -1, &fl);
                char[3] fmt = ['t', 'x', 't'];
                if (fl >= 3)
                    fmt[] = fp[0 .. 3];
                lua_settop(L, lua_gettop(L) - 1);
                lua_pushlstring(L, "string".ptr, 6);
                if (lua_rawget(L, idx) == LUA_TSTRING)
                {
                    size_t sl;
                    auto sp = lua_tolstring(L, -1, &sl);
                    repVerbatim(o, fmt[], sp[0 .. sl]);
                    lua_settop(L, lua_gettop(L) - 1);
                    break;
                }
                lua_settop(L, lua_gettop(L) - 1);
            }
            else
                lua_settop(L, lua_gettop(L) - 1);
            // {double=n} -> RESP3 double / RESP2 bulk string
            lua_pushlstring(L, "double".ptr, 6);
            if (lua_rawget(L, idx) == LUA_TNUMBER)
            {
                import dreads.commands : repDouble;

                int isnum;
                repDouble(o, lua_tonumberx(L, -1, &isnum));
                lua_settop(L, lua_gettop(L) - 1);
                break;
            }
            lua_settop(L, lua_gettop(L) - 1);
            // {big_number=str} -> RESP3 big number / RESP2 bulk string
            lua_pushlstring(L, "big_number".ptr, 10);
            if (lua_rawget(L, idx) == LUA_TSTRING)
            {
                size_t bl;
                auto bp = lua_tolstring(L, -1, &bl);
                // a big number is a single logical line: CR/LF in the value
                // (malformed input) is sanitized to spaces, like Redis, so it
                // can't desync the reply stream
                static ByteBuffer bnb; // TLS
                bnb.clear();
                foreach (ch; bp[0 .. bl])
                    bnb.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
                repBigNumber(o, cast(const(char)[]) bnb.data);
                lua_settop(L, lua_gettop(L) - 1);
                break;
            }
            lua_settop(L, lua_gettop(L) - 1);
            // {map={k=v,...}} -> RESP3 map / RESP2 flat array
            lua_pushlstring(L, "map".ptr, 3);
            if (lua_rawget(L, idx) == LUA_TTABLE)
            {
                int mapIdx = lua_gettop(L);
                size_t pairs = 0;
                lua_pushnil(L);
                while (lua_next(L, mapIdx) != 0)
                {
                    pairs++;
                    lua_settop(L, lua_gettop(L) - 1); // drop value, keep key
                }
                repMapHeader(o, pairs);
                lua_pushnil(L);
                while (lua_next(L, mapIdx) != 0)
                {
                    // key at -2, value at -1; emit both, keep key for next
                    luaToResp(L, lua_gettop(L) - 1, o, depth + 1);
                    luaToResp(L, lua_gettop(L), o, depth + 1);
                    lua_settop(L, lua_gettop(L) - 1);
                }
                lua_settop(L, lua_gettop(L) - 1);
                break;
            }
            lua_settop(L, lua_gettop(L) - 1);
            // {set={member=true,...}} -> RESP3 set / RESP2 array
            lua_pushlstring(L, "set".ptr, 3);
            if (lua_rawget(L, idx) == LUA_TTABLE)
            {
                int setIdx = lua_gettop(L);
                size_t members = 0;
                lua_pushnil(L);
                while (lua_next(L, setIdx) != 0)
                {
                    members++;
                    lua_settop(L, lua_gettop(L) - 1);
                }
                repSetHeader(o, members);
                lua_pushnil(L);
                while (lua_next(L, setIdx) != 0)
                {
                    luaToResp(L, lua_gettop(L) - 1, o, depth + 1); // the member key
                    lua_settop(L, lua_gettop(L) - 1);
                }
                lua_settop(L, lua_gettop(L) - 1);
                break;
            }
            lua_settop(L, lua_gettop(L) - 1);
            // array part, stopping at the first nil like Redis
            auto n = cast(long) lua_rawlen(L, idx);
            long count = 0;
            while (count < n)
            {
                if (lua_rawgeti(L, idx, count + 1) == LUA_TNIL)
                {
                    lua_settop(L, lua_gettop(L) - 1);
                    break;
                }
                lua_settop(L, lua_gettop(L) - 1);
                count++;
            }
            repArrayHeader(o, cast(size_t) count);
            foreach (i; 0 .. count)
            {
                lua_rawgeti(L, idx, i + 1);
                luaToResp(L, lua_gettop(L), o, depth + 1);
                lua_settop(L, lua_gettop(L) - 1);
            }
            break;
        }
    default:
        repNullBulk(o); // functions/userdata read as nil
    }
}

// ---------------------------------------------------------------------------
// Commands: EVAL / EVALSHA / SCRIPT
// ---------------------------------------------------------------------------

private void sha1Hex(scope const(char)[] body_, ref char[40] outHex) nothrow @nogc
{
    import dreads.mem : copyTo;

    // a client mostly sends the same script again
    static char[1024] last; // TLS
    static char[40] lastHex;
    static size_t lastLen; // 0: none
    if (body_.length == lastLen && lastLen != 0 && last[0 .. lastLen] == body_)
    {
        outHex = lastHex;
        return;
    }
    static immutable hexDigits = "0123456789abcdef";
    SHA1 sha;
    sha.start();
    sha.put(cast(const(ubyte)[]) body_);
    auto digest = sha.finish();
    foreach (i, b; digest)
    {
        outHex[i * 2] = hexDigits[b >> 4];
        outHex[i * 2 + 1] = hexDigits[b & 0xF];
    }
    if (body_.length > last.length)
        return;
    copyTo(last[], body_);
    lastHex = outHex;
    lastLen = body_.length;
}

unittest // the digest remembered is that of the same script only
{
    char[40] a, b, c, d;
    sha1Hex("return 1", a);
    sha1Hex("return 1", b);
    sha1Hex("return 2", c); // (as long as the one before)
    sha1Hex("return 1", d);
    assert(a == "e0e1f9fabfc9d4800c877a703b823ac0578ff8db" && b == a && d == a && c != a);
    char[2000] big = ' ';
    sha1Hex(big[], b);
    sha1Hex(big[], c);
    sha1Hex(big[0 .. 1999], d);
    assert(b == c && d != b && b != a);
}

/// EVAL script numkeys key [key ...] arg [arg ...]  (bySha: EVALSHA)
public void evalCommand(const(RVal)[] args, ref Keyspace ks, ref ByteBuffer o,
        ref Arena arena, bool bySha, bool readOnly = false) nothrow
{
    // Freeze the clock to wall time at script start: the whole EVAL runs against
    // this instant (in-script TIME is deterministic, relative TTLs resolve to
    // it). EVAL is handled at the server layer, which — unlike dispatch — does
    // not freeze per command, so without this the script would inherit a stale
    // gClock from the previous command and misjudge already-expired keys.
    import dreads.det : freezeClock;

    freezeClock(0);
    if (routeToPool(LuaReqKind.eval, args, ks, o, bySha, readOnly))
        return;
    if (args.length < 2)
    {
        repError(o, bySha ? "ERR wrong number of arguments for 'evalsha' command"
                : "ERR wrong number of arguments for 'eval' command");
        return;
    }
    long numkeys;
    if (!parseLong(args[1].str, numkeys))
    {
        repError(o, "ERR value is not an integer or out of range");
        return;
    }
    if (numkeys < 0)
    {
        repError(o, "ERR Number of keys can't be negative");
        return;
    }
    if (cast(size_t) numkeys > args.length - 2)
    {
        repError(o, "ERR Number of keys can't be greater than number of args");
        return;
    }

    gLuaLock.lock_nothrow();
    scope (exit)
        gLuaLock.unlock_nothrow();

    const(char)[] body_;
    char[40] sha = void;
    if (bySha)
    {
        if (args[0].str.length != 40)
        {
            repError(o, "NOSCRIPT No matching script. Please use EVAL.");
            return;
        }
        foreach (i, c; args[0].str)
            sha[i] = c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c;
        auto cached = gScripts.get(sha[]);
        if (cached is null)
        {
            repError(o, "NOSCRIPT No matching script. Please use EVAL.");
            return;
        }
        body_ = cached.rawView();
    }
    else
    {
        body_ = args[0].str;
        sha1Hex(body_, sha);
        if (gScripts.get(sha[]) is null)
            withTables!(() { gScripts.set(sha[], StrVal.ofRaw(body_)); }); // EVAL populates the cache too
    }
    gScriptSource[0 .. 40] = sha[]; // tag client-facing errors with this source
    gScriptSourceLen = 40;

    // optional `#!lua [flags=...]` shebang: validate + strip before compiling,
    // and honour no-writes (the other flags are accepted for compatibility)
    bool shebangNoWrites, shebangAllowOom, hasShebang;
    if (!parseEvalShebang(body_, o, shebangNoWrites, shebangAllowOom, hasShebang))
        return;
    if (shebangNoWrites)
        readOnly = true;
    // OOM policy for this run: read-only and allow-oom (or no-writes, which
    // implies it) scripts bypass the deny-oom check; the per-command bridge
    // check uses gScriptAllowOom. A script that declares a shebang WITHOUT
    // allow-oom is refused outright while over maxmemory, regardless of its
    // body (Redis's "default flags in OOM" contract); legacy no-shebang
    // scripts still run and only their deny-oom writes fail.
    gScriptAllowOom = shebangAllowOom || shebangNoWrites || readOnly;
    if (hasShebang && !gScriptAllowOom && (gScriptInParts !is null ? gPoolNoRoom : scriptOverMaxmemory()))
    {
        repError(o, "OOM command not allowed when used memory > 'maxmemory'.");
        return;
    }

    if (!ensureState())
    {
        repError(o, "ERR failed to initialize Lua");
        return;
    }

    // KEYS / ARGV globals. _G is sealed read-only, so lift the seal for exactly
    // these two writes (Redis toggles readonly around its KEYS/ARGV setup the same
    // way). The KEYS/ARGV tables themselves are fresh and writable here.
    lua_getglobal(gL, "_G");
    lua_enablereadonlytable(gL, -1, 0);
    lua_pop(gL, 1);
    auto keys = args[2 .. 2 + cast(size_t) numkeys];
    auto argv = args[2 + cast(size_t) numkeys .. $];
    lua_createtable(gL, cast(int) keys.length, 0);
    foreach (i, ref k; keys)
    {
        lua_pushlstring(gL, k.str.ptr, k.str.length);
        lua_rawseti(gL, -2, cast(long) i + 1);
    }
    lua_setglobal(gL, "KEYS");
    lua_createtable(gL, cast(int) argv.length, 0);
    foreach (i, ref a; argv)
    {
        lua_pushlstring(gL, a.str.ptr, a.str.length);
        lua_rawseti(gL, -2, cast(long) i + 1);
    }
    lua_setglobal(gL, "ARGV");
    lua_getglobal(gL, "_G");
    lua_enablereadonlytable(gL, -1, 1);
    lua_pop(gL, 1);

    gCtx.arena = &arena;
    gCtx.readOnly = readOnly;
    gScriptReadOnly = readOnly; // pipeline-top RO-write gate reads this on main
    bindBridgeContext(&ks); // sets ks/viaPool/db/clock for inline or pool mode
    gScriptResp = 2; // redis.setresp default per script
    gScriptWrote = false; // per-EVAL: the server signals WATCH/blocked wakes
    // fresh RNG seed per run: effects replication means the RNG need not be
    // deterministic across runs (see nextScriptRandSeed)
    lua_getglobal(gL, "math");
    lua_getfield(gL, -1, "randomseed");
    lua_pushinteger(gL, cast(long) nextScriptRandSeed());
    lua_pcall(gL, 1, 0, 0);
    lua_settop(gL, 0);
    // arm the script deadline for the timeout hook
    import dreads.config : gConfig;

    gLuaDeadlineMsecs = gConfig.luaTimeLimitMs > 0 ? monoMsecs() + gConfig.luaTimeLimitMs : 0;
    scope (exit)
    {
        gCtx.ks = null;
        gCtx.arena = null;
        gCtx.readOnly = false;
        gLuaDeadlineMsecs = 0;
        lua_settop(gL, 0);
        // recycle: bound long-term growth by rebuilding the state once its
        // heap passes the threshold (cost amortizes to ~zero per script)
        enum RECYCLE_BYTES = 32UL * 1024 * 1024;
        if (gLuaBytes > RECYCLE_BYTES)
        {
            lua_close(gL);
            gL = null;
            gLuaBytes = 0;
        }
    }

    // cached compiled chunk, or compile and cache (compiling dominates EVAL)
    lua_getfield(gL, LUA_REGISTRYINDEX, "dreads_scripts");
    lua_pushlstring(gL, sha.ptr, 40);
    lua_rawget(gL, -2);
    if (lua_type(gL, -1) != LUA_TFUNCTION)
    {
        lua_settop(gL, lua_gettop(gL) - 1); // drop the miss
        // reload from cached bytecode (fast) or compile the source, caching bytecode
        if (!loadUserChunk(gL, sha[], body_, "@user_script"))
        {
            luaErrToResp(o, "ERR Error compiling script (new function): ");
            return;
        }
        lua_pushlstring(gL, sha.ptr, 40);
        lua_pushvalue(gL, -2);
        lua_rawset(gL, -4); // cache[sha] = fn (fn stays on top)
    }
    // per-run _ENV: the script's globals live in a throwaway table chained to
    // the shared base — the cheap equivalent of a fresh interpreter per run
    // (the cache table sitting below the function is harmless to pcall)
    lua_createtable(gL, 0, 8); // env
    lua_createtable(gL, 0, 1); // env metatable
    lua_rawgeti(gL, LUA_REGISTRYINDEX, LUA_RIDX_GLOBALS);
    lua_setfield(gL, -2, "__index");
    lua_pushcclosure(gL, &luaReadonlyNewIndex, 0);
    lua_setfield(gL, -2, "__newindex"); // scripts may not create globals
    lua_setmetatable(gL, -2);
    lua_setupvalue(gL, -2, 1);
    {
        if (lua_pcall(gL, 0, 1, 0) != LUA_OK)
        {
            luaErrToResp(o, "ERR ", true); // client-facing: tag with ` script: <src>`
            return;
        }
    }
    luaToResp(gL, lua_gettop(gL), o);
}

/// -<prefix><lua error message>, CRLF-sanitized. A {err=...} error object
/// (a failing redis.call raised inside the script) surfaces VERBATIM, like
/// Redis: the caller sees the original command error, not a wrapper.
private void luaErrToResp(ref ByteBuffer o, scope const(char)[] prefix,
    bool withSource = false) nothrow
{
    size_t len;
    o.appendByte('-');
    bool wrote = false;
    if (lua_type(gL, -1) == LUA_TTABLE)
    {
        lua_pushlstring(gL, "err".ptr, 3);
        immutable isStr = lua_rawget(gL, -2) == LUA_TSTRING;
        if (isStr)
        {
            auto ep = lua_tolstring(gL, -1, &len);
            auto msg = ep[0 .. len];
            // a value already carrying a CODE ("WRONGTYPE ...", "MY_ERR x")
            // surfaces verbatim; a bare/empty message gets the default ERR code
            if (!startsWithCode(msg))
                o.append("ERR ");
            foreach (c; msg)
                o.appendByte(c == '\r' || c == '\n' ? ' ' : c);
            wrote = true;
        }
        lua_settop(gL, lua_gettop(gL) - 1);
        if (!isStr) // error({}) or an error object without an 'err' string
        {
            o.append("ERR unknown error");
            wrote = true;
        }
    }
    else
    {
        auto p = lua_tolstring(gL, -1, &len);
        if (p !is null && len)
        {
            // an error already carrying a CODE surfaces verbatim; a raw Lua error
            // (e.g. `error('msg')` -> "user_script:1: msg") gets the prefix
            if (!startsWithCode(p[0 .. len]))
                o.append(prefix);
            foreach (c; p[0 .. len])
                o.appendByte(c == '\r' || c == '\n' ? ' ' : c);
            wrote = true;
        }
    }
    if (!wrote)
        o.append("ERR unknown error");
    // tag where a client-facing script error came from (Valkey's ` script: ...`)
    if (withSource && gScriptSourceLen)
    {
        o.append(" script: ");
        o.append(gScriptSource[0 .. gScriptSourceLen]);
        o.append(", on @user_script:1.");
    }
    o.append("\r\n");
}

/// True when the message opens with an uppercase CODE followed by a space.
private bool startsWithCode(scope const(char)[] m) nothrow @nogc
{
    // the code is the first word if it is UPPERCASE (letters/digits/_) and
    // followed by a space, e.g. "WRONGTYPE ...", "MY_ERR_CODE custom msg"
    size_t i = 0;
    while (i < m.length && ((m[i] >= 'A' && m[i] <= 'Z') || m[i] == '_'
            || (m[i] >= '0' && m[i] <= '9')))
        i++;
    return i > 0 && i < m.length && m[i] == ' ';
}

private void repKill(ref ByteBuffer o) nothrow @nogc
{
    import core.atomic : atomicLoad, atomicStore;

    if (!atomicLoad(gScriptRunning))
        return repError(o, "NOTBUSY No scripts in execution right now.");
    atomicStore(gScriptKillRequested, true);
    repSimple(o, "OK");
}

/// SCRIPT LOAD/EXISTS/FLUSH
public void scriptCommand(const(RVal)[] args, ref ByteBuffer o) nothrow
{
    if (args.length == 0)
    {
        repError(o, "ERR wrong number of arguments for 'script' command");
        return;
    }
    // SCRIPT KILL runs on the MAIN thread (never the pool — the Lua thread is
    // busy with the very script we're killing): flag it for the worker's hook.
    if (!gPoolMode && args[0].str.length == 4)
    {
        char[4] k = void;
        foreach (i, c; args[0].str)
            k[i] = c >= 'a' && c <= 'z' ? cast(char)(c - 32) : c;
        if (k == "KILL")
            return repKill(o);
    }
    // everything else runs on the Lua thread when the pool is up
    if (gLuaPoolUp && !gPoolMode)
    {
        import dreads.det : detNow = now;

        luaExecOnPool(LuaReqKind.script, args, false, false, 0, detNow(), gPendingScriptUser, o);
        return;
    }
    gLuaLock.lock_nothrow();
    scope (exit)
        gLuaLock.unlock_nothrow();

    auto sub = args[0].str;
    char[8] sbuf = void;
    if (sub.length > sbuf.length)
    {
        repUnknownSubcommand(o, "SCRIPT", sub);
        return;
    }
    foreach (i, c; sub)
        sbuf[i] = c >= 'a' && c <= 'z' ? cast(char)(c - 32) : c;

    switch (cast(string) sbuf[0 .. sub.length])
    {
    case "LOAD":
        {
            if (args.length != 2)
            {
                repError(o, "ERR wrong number of arguments for 'script load' command");
                return;
            }
            // reject scripts that do not compile, like Redis
            if (!ensureState())
            {
                repError(o, "ERR failed to initialize Lua");
                return;
            }
            // Strip + validate the optional `#!lua` shebang before compiling, exactly
            // as EVAL does. We CACHE the original body (with shebang) so EVALSHA
            // re-parses it identically; only the compile check sees the stripped body.
            const(char)[] body_ = args[1].str;
            bool nw, ao, hs;
            if (!parseEvalShebang(body_, o, nw, ao, hs))
                return; // parseEvalShebang wrote the error reply
            char[40] sha = void;
            sha1Hex(args[1].str, sha);
            // compile (text only) to validate + capture the bytecode for fast reload
            if (!loadUserChunk(gL, sha[], body_, "@user_script"))
            {
                luaErrToResp(o, "ERR Error compiling script (new function): ");
                lua_settop(gL, 0);
                return;
            }
            lua_settop(gL, 0);
            if (gScripts.get(sha[]) is null)
                withTables!(() { gScripts.set(sha[], StrVal.ofRaw(args[1].str)); });
            repBulk(o, sha[]);
            return;
        }
    case "EXISTS":
        {
            repArrayHeader(o, args.length - 1);
            foreach (ref a; args[1 .. $])
            {
                char[40] sha = void;
                bool valid = a.str.length == 40;
                if (valid)
                {
                    foreach (i, c; a.str)
                        sha[i] = c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c;
                }
                repInt(o, valid && gScripts.get(sha[]) !is null ? 1 : 0);
            }
            return;
        }
    case "FLUSH":
        {
            // optional ASYNC/SYNC mode: dreads flushes synchronously either way
            withTables!(() { gScripts.clear(); });
            gScriptBc.clear(); // drop the cached bytecode alongside the source
            if (gL !is null) // drop the compiled-chunk cache too
            {
                lua_createtable(gL, 0, 16);
                lua_setfield(gL, LUA_REGISTRYINDEX, "dreads_scripts");
            }
            repSimple(o, "OK");
            return;
        }
    case "SHOW":
        {
            // SCRIPT SHOW <sha>: return the cached body, or NOSCRIPT when the
            // sha is malformed (not 40 hex chars) or not in the cache
            char[40] sha = void;
            bool valid = args.length == 2 && args[1].str.length == 40;
            if (valid)
            {
                foreach (i, c; args[1].str)
                {
                    char lc = c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c;
                    if (!((lc >= '0' && lc <= '9') || (lc >= 'a' && lc <= 'f')))
                    {
                        valid = false;
                        break;
                    }
                    sha[i] = lc;
                }
            }
            auto v = valid ? gScripts.get(sha[]) : null;
            if (v is null)
            {
                repError(o, "NOSCRIPT No matching script. Please use EVAL.");
                return;
            }
            repBulk(o, v.rawView());
            return;
        }
    default:
        repUnknownSubcommand(o, "SCRIPT", sub);
    }
}

// ---------------------------------------------------------------------------
// Redis Functions: FUNCTION LOAD/DELETE/FLUSH/LIST/STATS + FCALL/FCALL_RO.
// Named callbacks registered by a library script, sharing the EVAL sandbox,
// bridge and effects replication. D side owns the durable state (function ->
// library + flags, library -> source); the Lua-side callback table is a
// cache rebuilt lazily from the source after a state recycle. The server logs
// LOAD/DELETE/FLUSH in the AOF or through raft (functionChange in server.d);
// FCALL replicates by its effects like EVAL.
// ---------------------------------------------------------------------------

private __gshared Dict!StrVal gFns; // fname -> "<lib>\0" ~ ('W'|'R')
private __gshared Dict!StrVal gLibCode; // libname -> full library source
private __gshared bool gLoadingLib; // register_function allowed; redis.call not
private __gshared const(char)[] gLoadingLibName; // valid during one LOAD
private __gshared ByteBuffer gLoadNames; // "\0"-joined fnames this LOAD added
private __gshared ByteBuffer gLoadClash; // the function another library has

/// redis.register_function('name', callback) or
/// redis.register_function{function_name=, callback=, flags={...}}
extern (C) private int luaRegisterFunction(lua_State* L) nothrow @nogc
{
    if (!gLoadingLib)
    {
        enum msg = "redis.register_function can only be called inside a library load";
        lua_pushlstring(L, msg.ptr, msg.length);
        return lua_error(L);
    }
    const(char)[] fname;
    bool noWrites = false;
    size_t len;
    if (lua_type(L, 1) == LUA_TTABLE)
    {
        lua_getfield(L, 1, "function_name");
        auto p = lua_tolstring(L, -1, &len);
        if (p is null)
        {
            enum m1 = "missing function_name";
            lua_pushlstring(L, m1.ptr, m1.length);
            return lua_error(L);
        }
        fname = p[0 .. len];
        // fname stays valid: the string lives in the argument table
        lua_settop(L, 1);
        lua_getfield(L, 1, "flags");
        if (lua_type(L, -1) == LUA_TTABLE)
        {
            foreach (i; 1 .. 17) // flags are few; bounded scan
            {
                lua_rawgeti(L, -1, i);
                auto fp = lua_tolstring(L, -1, &len);
                if (fp is null)
                {
                    lua_settop(L, lua_gettop(L) - 1);
                    break;
                }
                if (fp[0 .. len] == "no-writes")
                    noWrites = true;
                lua_settop(L, lua_gettop(L) - 1);
            }
        }
        lua_settop(L, 1);
        lua_getfield(L, 1, "callback");
    }
    else
    {
        auto p = lua_tolstring(L, 1, &len);
        if (p is null)
        {
            enum m2 = "wrong arguments to register_function";
            lua_pushlstring(L, m2.ptr, m2.length);
            return lua_error(L);
        }
        fname = p[0 .. len];
        lua_pushvalue(L, 2);
    }
    if (lua_type(L, -1) != LUA_TFUNCTION)
    {
        enum m3 = "callback must be a function";
        lua_pushlstring(L, m3.ptr, m3.length);
        return lua_error(L);
    }
    // collision with another library is an error; re-registering within the
    // same library (a lazy reload) just overwrites
    auto meta = gFns.get(fname);
    if (meta !is null)
    {
        auto raw = meta.rawView();
        auto lib = raw[0 .. $ - 2];
        if (lib != gLoadingLibName)
        {
            gLoadClash.clear(); // (the caller says it: not an error of the script)
            gLoadClash.append(fname);
            enum m4 = "Function already exists";
            lua_pushlstring(L, m4.ptr, m4.length);
            return lua_error(L);
        }
    }
    // registry cache: dreads_functions[fname] = callback
    lua_getfield(L, LUA_REGISTRYINDEX, "dreads_functions");
    lua_pushlstring(L, fname.ptr, fname.length);
    lua_pushvalue(L, -3);
    lua_rawset(L, -3);
    lua_settop(L, 0);
    // durable D-side metadata
    static ByteBuffer mv; // TLS scratch: "<lib>\0" ~ flag
    mv.clear();
    mv.append(gLoadingLibName);
    mv.appendByte(0);
    mv.appendByte(noWrites ? 'R' : 'W');
    withTables!(() { gFns.set(fname, StrVal.ofRaw(cast(const(char)[]) mv.data)); });
    gLoadNames.append(fname);
    gLoadNames.appendByte(0);
    return 0;
}

/// Runs a library body in loading mode; false = Lua error (reply written).
private bool runLibraryBody(scope const(char)[] lib, scope const(char)[] body_,
        ref ByteBuffer o, bool emitError) nothrow
{
    gLoadingLib = true;
    gLoadingLibName = lib;
    gLoadNames.clear();
    gLoadClash.clear();
    scope (exit)
    {
        gLoadingLib = false;
        gLoadingLibName = null;
    }
    // the "#!lua name=..." shebang is metadata, not Lua: compile past it
    if (body_.length >= 2 && body_[0] == '#' && body_[1] == '!')
    {
        size_t nl = 0;
        while (nl < body_.length && body_[nl] != '\n')
            nl++;
        body_ = body_[nl .. $]; // (its line end stays: the errors count lines)
    }
    // text only: a FUNCTION library body that is actually Lua bytecode is refused
    if (luaL_loadbufferx(gL, body_.ptr, body_.length, "@user_function", "t") != LUA_OK)
    {
        if (emitError)
            luaErrToResp(o, "ERR Error compiling function: ");
        lua_settop(gL, 0);
        return false;
    }
    // same throwaway _ENV as EVAL, chained to the protected base
    lua_createtable(gL, 0, 8);
    lua_createtable(gL, 0, 1);
    lua_rawgeti(gL, LUA_REGISTRYINDEX, LUA_RIDX_GLOBALS);
    lua_setfield(gL, -2, "__index");
    lua_pushcclosure(gL, &luaReadonlyNewIndex, 0);
    lua_setfield(gL, -2, "__newindex"); // scripts may not create globals
    lua_setmetatable(gL, -2);
    lua_setupvalue(gL, -2, 1);
    if (lua_pcall(gL, 0, 0, 0) != LUA_OK)
    {
        // roll back whatever this load registered
        size_t start = 0;
        auto names = cast(const(char)[]) gLoadNames.data;
        foreach (i, ch; names)
        {
            if (ch == 0)
            {
                withTables!(() { gFns.del(names[start .. i]); });
                start = i + 1;
            }
        }
        if (emitError && !gLoadClash.empty)
        {
            o.append("-ERR Function ");
            o.append(gLoadClash.data);
            o.append(" already exists\r\n");
        }
        else if (emitError)
            luaErrToResp(o, "ERR Error registering functions: ");
        lua_settop(gL, 0);
        return false;
    }
    lua_settop(gL, 0);
    return true;
}

/// The library's name in the first line of `code`, "#!lua name=<lib>", its words quoted as the inline protocol's;
/// null: said no in `o`.
private const(char)[] libraryName(scope const(char)[] code, ref Arena arena, ref ByteBuffer o) nothrow
{
    import dreads.commands : appendSanitized, eqICKeyword;
    import dreads.notify : gFtLoading;
    import dreads.obj : gApplying;

    const(char)[] no(string why, scope const(char)[] what = null, string end = null) nothrow @nogc
    {
        o.append("-ERR ");
        o.append(why);
        appendSanitized(o, what);
        o.append(end);
        o.append("\r\n");
        return null;
    }

    if (gApplying || gFtLoading) // one that was taken, maybe by a version that looked less closely
        if (auto was = parseShebang(code))
            return was;
    if (code.length < 2 || code[0 .. 2] != "#!")
        return no("Missing library metadata");
    size_t eol = 2;
    while (eol < code.length && code[eol] != '\n')
        eol++;
    if (eol == code.length)
        return no("Invalid library metadata");
    ByteBuffer line;
    line.append(code[2 .. eol - (code[eol - 1] == '\r')]);
    line.append("\r\n");
    RVal words;
    size_t pos = 0;
    immutable spaced = eol > 2 && (code[2] == ' ' || code[2] == '\t');
    const(RVal)[] w;
    immutable st = line.data[0] == '*' ? ParseStatus.protocolError : parseValue(line.data, pos, arena, words);
    if (st != ParseStatus.ok && st != ParseStatus.quoted)
        return no("Invalid library metadata");
    if (words.type == RType.Array)
        w = words.arr[0 .. $ - (st == ParseStatus.quoted)]; // (the last of a quoted line is all of it)
    auto engine = spaced || w.length == 0 ? "" : w[0].str;
    const(char)[] name;
    bool named;
    foreach (ref a; w[(spaced || w.length == 0 ? 0 : 1) .. $])
    {
        auto x = a.str;
        if (x.length < 5 || !eqICKeyword(x[0 .. 5], "NAME="))
            return no("Invalid metadata value given: ", x);
        if (named)
            return no("Invalid metadata value, name argument was given multiple times");
        named = true;
        name = x[5 .. $];
    }
    if (!named)
        return no("Library name was not given");
    bool good = name.length != 0;
    foreach (ch; name)
        good &= ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '_';
    if (!good)
        return no("Library names can only contain letters, numbers, or underscores(_) and must be at least one character long");
    if (!eqICKeyword(engine, "LUA"))
        return no("Engine '", engine, "' not found");
    return arena.dupString(name);
}

/// Parses "#!lua name=<lib>" and returns the library name (null = bad).
private const(char)[] parseShebang(scope const(char)[] code) nothrow @nogc
{
    if (code.length < 2 || code[0] != '#' || code[1] != '!')
        return null;
    size_t eol = 0;
    while (eol < code.length && code[eol] != '\n')
        eol++;
    auto line = code[0 .. eol];
    if (line.length < 5 || line[2 .. 5] != "lua")
        return null;
    enum tag = "name=";
    foreach (i; 0 .. line.length)
    {
        if (i + tag.length <= line.length && line[i .. i + tag.length] == tag)
        {
            auto rest = line[i + tag.length .. $];
            size_t end = 0;
            while (end < rest.length && rest[end] != ' ' && rest[end] != '\t'
                    && rest[end] != '\r')
                end++;
            return end == 0 ? null : rest[0 .. end];
        }
    }
    return null;
}

/// EVAL shebang (`#!lua [flags=...]`): validates the engine and flags, strips
/// the line off `body_`, and reports which run flags were set. Returns false and
/// frames the error reply when the shebang is malformed. No shebang => true, no
/// change. Recognized flags: no-writes, allow-oom, allow-stale,
/// allow-cross-slot-keys (only no-writes changes behaviour here; the others are
/// accepted for compatibility).
private bool parseEvalShebang(ref const(char)[] body_, ref ByteBuffer o,
        out bool noWrites, out bool allowOom, out bool hasShebang) nothrow @nogc
{
    noWrites = false;
    allowOom = false;
    hasShebang = false;
    if (body_.length < 2 || body_[0] != '#' || body_[1] != '!')
        return true;
    hasShebang = true;
    size_t eol = 0;
    while (eol < body_.length && body_[eol] != '\n')
        eol++;
    auto line = body_[2 .. eol];
    if (line.length && line[$ - 1] == '\r')
        line = line[0 .. $ - 1];

    size_t p = 0;
    const(char)[] nextTok() nothrow @nogc
    {
        while (p < line.length && (line[p] == ' ' || line[p] == '\t'))
            p++;
        size_t s = p;
        while (p < line.length && line[p] != ' ' && line[p] != '\t')
            p++;
        return line[s .. p];
    }

    static ByteBuffer eb; // TLS: error message scratch
    void fail(string prefix, const(char)[] what, string suffix = "") nothrow @nogc
    {
        eb.clear();
        eb.append("ERR ");
        eb.append(prefix);
        eb.append(what);
        eb.append(suffix);
        repError(o, cast(const(char)[]) eb.data);
    }

    auto engine = nextTok();
    if (engine != "lua")
    {
        fail("Could not find scripting engine named '", engine, "'");
        return false;
    }
    for (;;)
    {
        auto opt = nextTok();
        if (opt.length == 0)
            break;
        size_t eq = 0;
        while (eq < opt.length && opt[eq] != '=')
            eq++;
        if (opt[0 .. eq] != "flags" || eq >= opt.length)
        {
            fail("Unknown lua shebang option: ", opt[0 .. eq]);
            return false;
        }
        auto flags = opt[eq + 1 .. $];
        size_t fs = 0;
        while (fs <= flags.length)
        {
            size_t fe = fs;
            while (fe < flags.length && flags[fe] != ',')
                fe++;
            auto f = flags[fs .. fe];
            if (f.length)
            {
                if (f == "no-writes")
                    noWrites = true;
                else if (f == "allow-oom")
                    allowOom = true;
                else if (f == "allow-stale" || f == "allow-cross-slot-keys")
                {
                    // accepted, no behavioural change here
                }
                else
                {
                    fail("Unexpected flag in script shebang: ", f);
                    return false;
                }
            }
            if (fe >= flags.length)
                break;
            fs = fe + 1;
        }
    }
    body_ = eol < body_.length ? body_[eol + 1 .. $] : body_[$ .. $];
    return true;
}

/// Deletes every function belonging to lib; returns how many were dropped.
private size_t dropLibFunctions(scope const(char)[] lib) nothrow
{
    // collect first (no deleting while iterating), then remove dict + cache
    static ByteBuffer victims; // TLS
    victims.clear();
    foreach (i; 0 .. gFns.capacity)
    {
        if (!gFns.slotLive(i))
            continue;
        auto raw = gFns.valAt(i).rawView();
        if (raw[0 .. $ - 2] == lib)
        {
            victims.append(gFns.keyAt(i));
            victims.appendByte(0);
        }
    }
    size_t n = 0, start = 0;
    auto names = cast(const(char)[]) victims.data;
    foreach (i, ch; names)
    {
        if (ch != 0)
            continue;
        auto fname = names[start .. i];
        withTables!(() { gFns.del(fname); });
        if (gL !is null)
        {
            lua_getfield(gL, LUA_REGISTRYINDEX, "dreads_functions");
            lua_pushlstring(gL, fname.ptr, fname.length);
            lua_pushnil(gL);
            lua_rawset(gL, -3);
            lua_settop(gL, 0);
        }
        n++;
        start = i + 1;
    }
    return n;
}

/// Which of FUNCTION's subcommands change something (the caller logs those).
public bool functionChanges(const(RVal)[] args) nothrow @nogc
{
    import dreads.commands : eqIC = eqICKeyword;

    return args.length > 0 && (eqIC(args[0].str, "LOAD") || eqIC(args[0].str, "DELETE")
            || eqIC(args[0].str, "FLUSH") || eqIC(args[0].str, "RESTORE"));
}

private void dropAllLibraries() nothrow
{
    withTables!(() { gFns.clear(); gLibCode.clear(); });
    if (gL !is null)
    {
        lua_createtable(gL, 0, 8);
        lua_setfield(gL, LUA_REGISTRYINDEX, "dreads_functions");
    }
}

// Loads a library, in the place of the one of that name; if it cannot, says why and
// leaves that one as it was. Under gLuaLock.
private bool loadLibrary(scope const(char)[] lib, scope const(char)[] code, ref ByteBuffer o) nothrow
{
    if (!ensureState())
    {
        repError(o, "ERR failed to initialize Lua");
        return false;
    }
    dropLibFunctions(lib);
    bool ok = runLibraryBody(lib, code, o, true);
    if (ok && gLoadNames.empty)
    {
        repError(o, "ERR No functions registered");
        ok = false;
    }
    if (ok)
        withTables!(() { gLibCode.set(lib, StrVal.ofRaw(code)); });
    else if (auto was = gLibCode.get(lib))
    {
        ByteBuffer sink;
        cast(void) runLibraryBody(lib, was.rawView(), sink, false);
    }
    return ok;
}

// FUNCTION RESTORE payload [FLUSH|APPEND|REPLACE]: all of it or nothing.
private void functionRestore(const(RVal)[] args, ref ByteBuffer o) nothrow
{
    import dreads.commands : eqICKeyword;
    import dreads.rdb : RDB_OPCODE_FUNCTION, RdbReader, verifyFooter;

    if (args.length < 1 || args.length > 2)
        return repError(o, "ERR wrong number of arguments for 'function|restore' command");
    immutable flush = args.length == 2 && eqICKeyword(args[1].str, "FLUSH");
    immutable replace = args.length == 2 && eqICKeyword(args[1].str, "REPLACE");
    if (args.length == 2 && !flush && !replace && !eqICKeyword(args[1].str, "APPEND"))
        return repError(o, "ERR Wrong restore policy given, value should be either FLUSH, APPEND or REPLACE.");
    const(ubyte)[] libs;
    if (!verifyFooter(cast(const(ubyte)[]) args[0].str, libs, false))
        return repError(o, "ERR DUMP payload version or checksum are wrong");
    // what may be refused before anything changes
    for (auto r = RdbReader(libs, 0); r.pos < libs.length;)
    {
        ubyte op;
        const(char)[] code;
        if (!r.u8(op) || op != RDB_OPCODE_FUNCTION)
            return repError(o, "ERR given type is not a function");
        if (!r.loadString(code))
            return repError(o, "ERR Failed loading library data");
        auto lib = parseShebang(code);
        if (lib is null)
            return repError(o, "ERR Missing library metadata");
        if (!flush && !replace && gLibCode.get(lib) !is null)
        {
            o.append("-ERR Library ");
            o.append(lib);
            o.append(" already exists\r\n");
            return;
        }
    }
    ByteBuffer was; // the ones of now, to go back to: name, code, name, code..., each after its length
    void keep(scope const(char)[] s) nothrow @nogc
    {
        ulong n = s.length;
        was.append((cast(const(ubyte)*)&n)[0 .. 8]);
        was.append(s);
    }

    foreach (i; 0 .. gLibCode.capacity)
        if (gLibCode.slotLive(i))
        {
            keep(gLibCode.keyAt(i));
            keep(cast(const(char)[]) gLibCode.valAt(i).rawView());
        }
    if (flush)
        dropAllLibraries();
    else // together: a function may move from one of them to another
        for (auto r = RdbReader(libs, 0); r.pos < libs.length;)
        {
            ubyte op;
            const(char)[] code;
            cast(void) r.u8(op);
            cast(void) r.loadString(code);
            auto lib = parseShebang(code);
            dropLibFunctions(lib);
            withTables!(() { gLibCode.del(lib); });
        }
    for (auto r = RdbReader(libs, 0); r.pos < libs.length;)
    {
        ubyte op;
        const(char)[] code;
        cast(void) r.u8(op);
        cast(void) r.loadString(code);
        if (loadLibrary(parseShebang(code), code, o))
            continue;
        // (the reply has the reason)
        dropAllLibraries();
        ByteBuffer sink;
        auto d = cast(const(char)[]) was.data;
        const(char)[] next() nothrow @nogc
        {
            ulong n;
            (cast(ubyte*)&n)[0 .. 8] = cast(const(ubyte)[]) d[0 .. 8];
            auto s = d[8 .. 8 + cast(size_t) n];
            d = d[8 + cast(size_t) n .. $];
            return s;
        }

        while (d.length)
        {
            auto name = next();
            cast(void) loadLibrary(name, next(), sink);
        }
        return;
    }
    repSimple(o, "OK");
}

/// FUNCTION LOAD [REPLACE] code | DELETE lib | FLUSH | LIST | STATS | HELP
public void functionCommand(const(RVal)[] args, ref Keyspace ks, ref ByteBuffer o,
        ref Arena arena) nothrow
{
    import dreads.commands : appendSanitized, eqICKeyword;

    // (FUNCTION KILL never goes to the Lua thread, which is busy with what it is for)
    if ((args.length == 0 || !eqICKeyword(args[0].str, "KILL"))
            && routeToPool(LuaReqKind.function_, args, ks, o, false, false))
        return;

    if (args.length == 0)
    {
        repError(o, "ERR wrong number of arguments for 'function' command");
        return;
    }
    if (eqICKeyword(args[0].str, "KILL"))
        return repKill(o);
    gLuaLock.lock_nothrow();
    scope (exit)
        gLuaLock.unlock_nothrow();
    auto sub = args[0].str;
    if (eqICKeyword(sub, "HELP"))
    {
        repHelp!"FUNCTION"(o);
        return;
    }
    if (eqICKeyword(sub, "LOAD"))
    {
        if (args.length < 2)
        {
            repError(o, "ERR wrong number of arguments for 'function|load' command");
            return;
        }
        bool replace;
        foreach (ref a; args[1 .. $ - 1])
        {
            if (!eqICKeyword(a.str, "REPLACE"))
            {
                o.append("-ERR Unknown option given: ");
                appendSanitized(o, a.str);
                o.append("\r\n");
                return;
            }
            replace = true;
        }
        auto code = args[$ - 1].str;
        auto lib = libraryName(code, arena, o);
        if (lib is null)
            return;
        if (gLibCode.get(lib) !is null)
        {
            if (!replace)
            {
                o.append("-ERR Library '");
                o.append(lib);
                o.append("' already exists\r\n");
                return;
            }
        }
        if (loadLibrary(lib, code, o))
            repBulk(o, lib);
        return;
    }
    if (eqICKeyword(sub, "DUMP"))
    {
        import dreads.rdb : appendFooter, RDB_OPCODE_FUNCTION, RDB_VERSION_FUNCTIONS, RdbWriter;

        ByteBuffer d;
        {
            auto w = RdbWriter(&d);
            foreach (i; 0 .. gLibCode.capacity)
                if (gLibCode.slotLive(i))
                {
                    w.u8(RDB_OPCODE_FUNCTION);
                    w.saveLen(gLibCode.valAt(i).rawView().length);
                    w.raw(gLibCode.valAt(i).rawView());
                }
        }
        appendFooter(d, RDB_VERSION_FUNCTIONS);
        repBulk(o, cast(const(char)[]) d.data);
        return;
    }
    if (eqICKeyword(sub, "RESTORE"))
        return functionRestore(args[1 .. $], o);
    if (eqICKeyword(sub, "DELETE"))
    {
        if (args.length != 2)
        {
            repError(o, "ERR wrong number of arguments for 'function|delete' command");
            return;
        }
        if (gLibCode.get(args[1].str) is null)
        {
            repError(o, "ERR Library not found");
            return;
        }
        dropLibFunctions(args[1].str);
        withTables!(() { gLibCode.del(args[1].str); });
        repSimple(o, "OK");
        return;
    }
    if (eqICKeyword(sub, "FLUSH"))
    {
        dropAllLibraries();
        repSimple(o, "OK");
        return;
    }
    if (eqICKeyword(sub, "LIST"))
    {
        // array of {library_name, engine, functions:[{name, description, flags}]}
        import dreads.commands : globMatchFull;

        const(char)[] pat;
        bool withCode, hasPat;
        for (size_t i = 1; i < args.length; i++)
        {
            if (!withCode && eqICKeyword(args[i].str, "WITHCODE"))
                withCode = true;
            else if (!hasPat && eqICKeyword(args[i].str, "LIBRARYNAME"))
            {
                if (++i == args.length)
                    return repError(o, "ERR library name argument was not given");
                hasPat = true;
                pat = args[i].str;
            }
            else
            {
                o.append("-ERR Unknown argument ");
                foreach (ch; args[i].str[0 .. args[i].str.length > 128 ? 128 : $])
                    o.appendByte(ch < ' ' ? ' ' : ch);
                o.append("\r\n");
                return;
            }
        }
        bool listed(size_t i) nothrow @nogc
        {
            return gLibCode.slotLive(i) && (!hasPat || globMatchFull(pat, gLibCode.keyAt(i)));
        }

        size_t nlibs = 0;
        foreach (i; 0 .. gLibCode.capacity)
            if (listed(i))
                nlibs++;
        repArrayHeader(o, nlibs);
        foreach (i; 0 .. gLibCode.capacity)
        {
            if (!listed(i))
                continue;
            auto lib = gLibCode.keyAt(i);
            repMapHeader(o, withCode ? 4 : 3);
            repBulk(o, "library_name");
            repBulk(o, lib);
            repBulk(o, "engine");
            repBulk(o, "LUA");
            repBulk(o, "functions");
            size_t nf = 0;
            foreach (j; 0 .. gFns.capacity)
                if (gFns.slotLive(j) && gFns.valAt(j).rawView()[0 .. $ - 2] == lib)
                    nf++;
            repArrayHeader(o, nf);
            foreach (j; 0 .. gFns.capacity)
            {
                if (!gFns.slotLive(j))
                    continue;
                auto raw = gFns.valAt(j).rawView();
                if (raw[0 .. $ - 2] != lib)
                    continue;
                repMapHeader(o, 3);
                repBulk(o, "name");
                repBulk(o, gFns.keyAt(j));
                repBulk(o, "description");
                repNullBulk(o);
                repBulk(o, "flags");
                repSetHeader(o, raw[$ - 1] == 'R' ? 1 : 0);
                if (raw[$ - 1] == 'R')
                    repBulk(o, "no-writes");
            }
            if (withCode)
            {
                repBulk(o, "library_code");
                repBulk(o, cast(const(char)[]) gLibCode.valAt(i).rawView());
            }
        }
        return;
    }
    if (eqICKeyword(sub, "STATS"))
    {
        size_t nlibs = 0, nfns = 0;
        foreach (i; 0 .. gLibCode.capacity)
            if (gLibCode.slotLive(i))
                nlibs++;
        foreach (i; 0 .. gFns.capacity)
            if (gFns.slotLive(i))
                nfns++;
        repMapHeader(o, 2);
        repBulk(o, "running_script");
        repNullBulk(o);
        repBulk(o, "engines");
        repMapHeader(o, 1);
        repBulk(o, "LUA");
        repMapHeader(o, 2);
        repBulk(o, "libraries_count");
        repInt(o, cast(long) nlibs);
        repBulk(o, "functions_count");
        repInt(o, cast(long) nfns);
        return;
    }
    repUnknownSubcommand(o, "FUNCTION", sub);
}

/// FCALL/FCALL_RO name numkeys key [key ...] arg [arg ...]
public void fcallCommand(const(RVal)[] args, ref Keyspace ks, ref ByteBuffer o,
        ref Arena arena, bool readOnly) nothrow
{
    // freeze the clock to wall time at call start (see evalCommand)
    import dreads.det : freezeClock;

    freezeClock(0);
    if (routeToPool(LuaReqKind.fcall, args, ks, o, false, readOnly))
        return;
    if (args.length < 2)
    {
        repError(o, readOnly ? "ERR wrong number of arguments for 'fcall_ro' command"
                : "ERR wrong number of arguments for 'fcall' command");
        return;
    }
    gLuaLock.lock_nothrow();
    scope (exit)
        gLuaLock.unlock_nothrow();
    auto meta = gFns.get(args[0].str);
    if (meta is null)
    {
        repError(o, "ERR Function not found");
        return;
    }
    long numkeys;
    if (!parseLong(args[1].str, numkeys))
    {
        repError(o, "ERR value is not an integer or out of range");
        return;
    }
    if (numkeys < 0)
    {
        repError(o, "ERR Number of keys can't be negative");
        return;
    }
    if (cast(size_t) numkeys > args.length - 2)
    {
        repError(o, "ERR Number of keys can't be greater than number of args");
        return;
    }
    auto raw = meta.rawView();
    if (readOnly && raw[$ - 1] != 'R')
    {
        repError(o, "ERR Can not execute a script with write flag using *_ro command.");
        return;
    }
    if (!ensureState())
    {
        repError(o, "ERR failed to initialize Lua");
        return;
    }
    // fetch the callback; a recycled state rebuilds it from the library source
    bool fetchCallback() nothrow @nogc
    {
        // stash the callback under a fixed registry key so it survives the
        // stack cleanup without lua_remove (not bound)
        lua_getfield(gL, LUA_REGISTRYINDEX, "dreads_functions");
        lua_pushlstring(gL, args[0].str.ptr, args[0].str.length);
        lua_rawget(gL, -2);
        if (lua_type(gL, -1) != LUA_TFUNCTION)
        {
            lua_settop(gL, 0);
            return false;
        }
        lua_setfield(gL, LUA_REGISTRYINDEX, "dreads_current_fn");
        lua_settop(gL, 0);
        return true;
    }

    if (!fetchCallback())
    {
        auto lib = raw[0 .. $ - 2];
        auto src = gLibCode.get(lib);
        if (src is null || !runLibraryBody(lib, src.rawView(), o, false) || !fetchCallback())
        {
            repError(o, "ERR Function not found");
            return;
        }
    }

    gCtx.arena = &arena;
    gCtx.readOnly = readOnly;
    gScriptReadOnly = readOnly; // pipeline-top RO-write gate reads this on main
    bindBridgeContext(&ks);
    gScriptResp = 2;
    gScriptWrote = false;
    gScriptAllowOom = readOnly; // no-writes/RO functions bypass the deny-oom gate
    // fresh RNG seed per run, script deadline, state recycling — the same run
    // discipline as EVAL
    lua_getglobal(gL, "math");
    lua_getfield(gL, -1, "randomseed");
    lua_pushinteger(gL, cast(long) nextScriptRandSeed());
    lua_pcall(gL, 1, 0, 0);
    lua_settop(gL, 0);
    lua_getfield(gL, LUA_REGISTRYINDEX, "dreads_current_fn"); // callback
    import dreads.config : gConfig;

    gLuaDeadlineMsecs = gConfig.luaTimeLimitMs > 0 ? monoMsecs() + gConfig.luaTimeLimitMs : 0;
    scope (exit)
    {
        gCtx.ks = null;
        gCtx.arena = null;
        gCtx.readOnly = false;
        gLuaDeadlineMsecs = 0;
        lua_settop(gL, 0);
        enum RECYCLE_BYTES = 32UL * 1024 * 1024;
        if (gLuaBytes > RECYCLE_BYTES)
        {
            lua_close(gL);
            gL = null;
            gLuaBytes = 0;
        }
    }
    // functions receive KEYS/ARGV as ARGUMENTS (two tables), not globals
    auto keys = args[2 .. 2 + cast(size_t) numkeys];
    auto argv = args[2 + cast(size_t) numkeys .. $];
    lua_createtable(gL, cast(int) keys.length, 0);
    foreach (i, ref k; keys)
    {
        lua_pushlstring(gL, k.str.ptr, k.str.length);
        lua_rawseti(gL, -2, cast(long) i + 1);
    }
    lua_createtable(gL, cast(int) argv.length, 0);
    foreach (i, ref a; argv)
    {
        lua_pushlstring(gL, a.str.ptr, a.str.length);
        lua_rawseti(gL, -2, cast(long) i + 1);
    }
    {
        if (lua_pcall(gL, 2, 1, 0) != LUA_OK)
        {
            luaErrToResp(o, "ERR Error running function: ");
            return;
        }
    }
    luaToResp(gL, lua_gettop(gL), o);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

version (unittest)
{
    /// rest = [numkeys, keys..., args...]; numkeys defaults to "0".
    private string evalRun(ref Keyspace ks, string script, string[] rest...)
    {
        Arena arena;
        ByteBuffer o;
        auto all = [script] ~ (rest.length ? rest : ["0"]);
        auto vals = new RVal[all.length];
        foreach (i, s; all)
        {
            vals[i].type = RType.BulkString;
            vals[i].str = s;
        }
        evalCommand(vals, ks, o, arena, false);
        return (cast(string) o.data).idup;
    }
}

unittest // return type conversions
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(evalRun(ks, "return 1") == ":1\r\n");
    assert(evalRun(ks, "return 3.9") == ":3\r\n"); // truncated like Redis
    assert(evalRun(ks, "return 'hi'") == "$2\r\nhi\r\n");
    assert(evalRun(ks, "return nil") == "$-1\r\n");
    assert(evalRun(ks, "return true") == ":1\r\n");
    assert(evalRun(ks, "return false") == "$-1\r\n");
    assert(evalRun(ks, "return {1, 'two', 3}") == "*3\r\n:1\r\n$3\r\ntwo\r\n:3\r\n");
    assert(evalRun(ks, "return {1, nil, 3}") == "*1\r\n:1\r\n"); // stops at nil
    assert(evalRun(ks, "return redis.status_reply('GOOD')") == "+GOOD\r\n");
    // a returned error without a CODE gets the default ERR prefix (Valkey 7)
    assert(evalRun(ks, "return redis.error_reply('bad thing')") == "-ERR bad thing\r\n");
    assert(evalRun(ks, "return redis.error_reply('WRONGTYPE nope')") == "-WRONGTYPE nope\r\n");
    assert(evalRun(ks, "return {KEYS[1], ARGV[1]}", "1", "k1", "a1") == "*2\r\n$2\r\nk1\r\n$2\r\na1\r\n");
}

unittest // redis.call bridge
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(evalRun(ks, "return redis.call('SET', KEYS[1], ARGV[1])", "1", "k", "v") == "+OK\r\n");
    assert(evalRun(ks, "return redis.call('GET', KEYS[1])", "1", "k") == "$1\r\nv\r\n");
    assert(evalRun(ks, "return redis.call('GET', 'ghost')") == "$-1\r\n"); // nil -> false -> null bulk
    assert(evalRun(ks, "return redis.call('INCR', 'cnt') + 10") == ":11\r\n");
    assert(evalRun(ks, "redis.call('RPUSH','l','a','b'); return redis.call('LRANGE','l',0,-1)")
            == "*2\r\n$1\r\na\r\n$1\r\nb\r\n");
    // redis.call raises on error; pcall returns the error table
    auto raised = evalRun(ks, "return redis.call('INCR', 'k')");
    assert(raised[0] == '-');
    import std.algorithm : canFind;

    auto caught = evalRun(ks, "local e = redis.pcall('INCR', 'k'); return e.err");
    assert(caught[0] == '$' && caught.canFind("not an integer"));
}

unittest // ACL: redis.call obeys the caller's permissions, not just +eval
{
    import dreads.acl : aclInit, aclGetOrCreate, aclApplyRule, aclDelUser;
    import std.algorithm : canFind;

    Keyspace ks;
    scope (exit)
        ks.d.free();

    aclInit();
    auto u = aclGetOrCreate("scripttest");
    const(char)[] err;
    foreach (rule; ["on", "~*", "+eval", "+get"]) // note: NO +set
        assert(aclApplyRule(u, rule, err), rule ~ " => " ~ cast(string) err);

    // inline path reads the pending user; set it for the duration of the calls
    scriptSetPendingUser(u.id);
    scope (exit)
    {
        scriptSetPendingUser(0);
        aclDelUser("scripttest");
    }

    // a permitted command inside the script still works...
    assert(evalRun(ks, "return redis.call('GET', 'k')") == "$-1\r\n");
    // ...but SET is refused even though the user could run EVAL (no leak)
    auto blocked = evalRun(ks, "return redis.call('SET', 'k', 'v')");
    assert(blocked[0] == '-' && blocked.canFind("NOPERM") && blocked.canFind("'set'"), blocked);
    // redis.pcall surfaces the same NOPERM as a Lua error table
    auto viaPcall = evalRun(ks, "local e = redis.pcall('SET','k','v'); return e.err");
    assert(viaPcall.canFind("NOPERM"), viaPcall);
}

unittest // errors
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    import std.algorithm : canFind;

    auto compile = evalRun(ks, "this is not lua");
    assert(compile[0 .. 42] == "-ERR Error compiling script (new function)");
    // a runtime error surfaces as `-ERR <lua msg> script: <src>` (Valkey-style)
    auto runtime = evalRun(ks, "error('boom')");
    assert(runtime[0 .. 5] == "-ERR " && runtime.canFind("boom")
            && runtime.canFind(" script: "), runtime);
}

unittest // sandbox: _G protection, pruned globals, recursion guard
{
    import std.algorithm : canFind;

    Keyspace ks;
    scope (exit)
        ks.d.free();

    // _G is read-only: creating a global, replacing its metatable, or reaching
    // through getmetatable(_G) all raise "Attempt to modify a readonly table".
    // Stock Lua lets setmetatable(_G,{}) succeed, which would also silently
    // wipe the protection for every later script sharing the state — guard it.
    foreach (trick; [
            "x = 1", "_G = {}", "redis = function() return 1 end",
            "setmetatable(_G, {})", "local g = getmetatable(_G); g.__index = {}"
        ])
    {
        auto r = evalRun(ks, trick);
        assert(r[0] == '-' && r.canFind("readonly table"), trick ~ " => " ~ r);
    }
    // the guard must not have broken legitimate setmetatable on a script table
    assert(evalRun(ks,
            "local t = setmetatable({}, {__index=function() return 5 end}); return t.foo")
            == ":5\r\n");
    // and the wipe attempt above must not have poisoned undefined-global reads
    foreach (g; ["loadfile", "dofile", "print"])
    {
        auto r = evalRun(ks, g ~ "('x')");
        assert(r.canFind("nonexistent global variable '" ~ g ~ "'"), g ~ " => " ~ r);
    }

    // deep self-referential tables are capped, not a C-stack overflow, and the
    // capped conversion must leave the shared state intact for the next script
    auto rec = evalRun(ks, "local a = {}; local b = {a}; a[1] = b; return a");
    assert(rec.canFind("ERR reached lua stack limit"), rec);
    assert(evalRun(ks, "return string.upper('ok')") == "$2\r\nOK\r\n");
}

unittest // SCRIPT LOAD/EXISTS/FLUSH + EVALSHA
{
    import std.format : format;

    Keyspace ks;
    scope (exit)
        ks.d.free();
    Arena arena;
    ByteBuffer o;

    RVal[3] loadArgs;
    loadArgs[0].type = RType.BulkString;
    loadArgs[0].str = "LOAD";
    loadArgs[1].type = RType.BulkString;
    loadArgs[1].str = "return 42";
    scriptCommand(loadArgs[0 .. 2], o);
    auto reply = (cast(string) o.data).idup;
    assert(reply[0 .. 4] == "$40\r"[0 .. 4]);
    auto sha = reply[5 .. 45]; // skip "$40\r\n"
    o.clear();

    // EXISTS: known and unknown
    RVal[3] exArgs;
    exArgs[0].type = RType.BulkString;
    exArgs[0].str = "EXISTS";
    exArgs[1].type = RType.BulkString;
    exArgs[1].str = sha;
    exArgs[2].type = RType.BulkString;
    exArgs[2].str = "0000000000000000000000000000000000000000";
    scriptCommand(exArgs[0 .. 3], o);
    assert(cast(string) o.data == "*2\r\n:1\r\n:0\r\n");
    o.clear();

    // EVALSHA runs the cached script
    RVal[2] evArgs;
    evArgs[0].type = RType.BulkString;
    evArgs[0].str = sha;
    evArgs[1].type = RType.BulkString;
    evArgs[1].str = "0";
    evalCommand(evArgs[0 .. 2], ks, o, arena, true);
    assert(cast(string) o.data == ":42\r\n");
    o.clear();

    // FLUSH drops the cache
    RVal[1] flArgs;
    flArgs[0].type = RType.BulkString;
    flArgs[0].str = "FLUSH";
    scriptCommand(flArgs[0 .. 1], o);
    assert(cast(string) o.data == "+OK\r\n");
    o.clear();
    evalCommand(evArgs[0 .. 2], ks, o, arena, true);
    assert((cast(string) o.data)[0 .. 9] == "-NOSCRIPT");
}

unittest // SCRIPT SHOW, cached-script count, EVAL numkeys errors
{
    import std.algorithm : canFind;

    Keyspace ks;
    scope (exit)
        ks.d.free();
    ByteBuffer o;

    static RVal bs(string s)
    {
        RVal v;
        v.type = RType.BulkString;
        v.str = s;
        return v;
    }

    // flush, then a known body -> known sha (matches the blackbox fixture)
    scriptCommand([bs("FLUSH")], o);
    o.clear();
    assert(cachedScriptCount() == 0);
    scriptCommand([bs("LOAD"), bs("return 'dump'")], o);
    auto sha = (cast(string) o.data)[5 .. 45].idup; // skip "$40\r\n"
    o.clear();
    assert(cachedScriptCount() == 1);

    // SHOW returns the body for a cached sha
    scriptCommand([bs("SHOW"), bs(sha)], o);
    assert(cast(string) o.data == "$13\r\nreturn 'dump'\r\n", cast(string) o.data);
    o.clear();
    // NOSCRIPT for a wrong-length sha, an invalid-char sha, and an unknown sha
    foreach (bad; [
            "b534286061d4b06c06015ae8", "ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ",
            "0000000000000000000000000000000000000000"
        ])
    {
        scriptCommand([bs("SHOW"), bs(bad)], o);
        assert((cast(string) o.data)[0 .. 9] == "-NOSCRIPT", cast(string) o.data);
        o.clear();
    }

    // numkeys errors: non-integer vs negative are distinct messages
    Arena arena;
    evalCommand([bs("return 1"), bs("notanint")], ks, o, arena, false);
    assert(cast(string) o.data == "-ERR value is not an integer or out of range\r\n");
    o.clear();
    evalCommand([bs("return 1"), bs("-1")], ks, o, arena, false);
    assert(cast(string) o.data == "-ERR Number of keys can't be negative\r\n");
}

unittest // EVAL shebang: engine + flag validation, no-writes enforcement
{
    import std.algorithm : canFind;

    Keyspace ks;
    scope (exit)
        ks.d.free();
    ByteBuffer o;
    Arena arena;

    static RVal bs(string s)
    {
        RVal v;
        v.type = RType.BulkString;
        v.str = s;
        return v;
    }

    // a valid #!lua shebang is stripped and the body runs
    evalCommand([bs("#!lua\nreturn 1"), bs("0")], ks, o, arena, false);
    assert(cast(string) o.data == ":1\r\n", cast(string) o.data);
    o.clear();
    // wrong engine / unknown option / unknown flag each get their own message
    evalCommand([bs("#!not-lua\nreturn 1"), bs("0")], ks, o, arena, false);
    assert((cast(string) o.data).canFind("Could not find scripting engine"), cast(string) o.data);
    o.clear();
    evalCommand([bs("#!lua badger=data\nreturn 1"), bs("0")], ks, o, arena, false);
    assert((cast(string) o.data).canFind("Unknown lua shebang option"), cast(string) o.data);
    o.clear();
    evalCommand([bs("#!lua flags=allow-oom,what?\nreturn 1"), bs("0")], ks, o, arena, false);
    assert((cast(string) o.data).canFind("Unexpected flag in script shebang"), cast(string) o.data);
    o.clear();
    // no-writes turns the run read-only: a write raises, a read is fine
    evalCommand([bs("#!lua flags=no-writes\nreturn redis.call('set','k','v')"), bs("1"), bs("k")],
            ks, o, arena, false);
    assert((cast(string) o.data).canFind("read-only script"), cast(string) o.data);
    o.clear();
    evalCommand([bs("#!lua flags=no-writes\nreturn 7"), bs("0")], ks, o, arena, false);
    assert(cast(string) o.data == ":7\r\n", cast(string) o.data);
}

unittest // deny-oom enforcement in scripts
{
    import std.algorithm : canFind;
    import dreads.config : gConfig;

    Keyspace ks;
    scope (exit)
        ks.d.free();
    ByteBuffer o;
    Arena arena;

    static RVal bs(string s)
    {
        RVal v;
        v.type = RType.BulkString;
        v.str = s;
        return v;
    }

    auto savedMax = gConfig.maxmemory;
    gConfig.maxmemory = 1; // used_memory is always over 1 byte
    scope (exit)
        gConfig.maxmemory = savedMax;

    // legacy (no shebang): the deny-oom write fails, a read still runs
    evalCommand([bs("return redis.call('set','k','v')"), bs("1"), bs("k")], ks, o, arena, false);
    assert((cast(string) o.data).canFind("OOM command not allowed"), cast(string) o.data);
    o.clear();
    evalCommand([bs("redis.call('get','k'); return 5"), bs("1"), bs("k")], ks, o, arena, false);
    assert(cast(string) o.data == ":5\r\n", cast(string) o.data);
    o.clear();
    // a shebang WITHOUT allow-oom is rejected outright, regardless of body
    evalCommand([bs("#!lua flags=\nreturn 1"), bs("0")], ks, o, arena, false);
    assert((cast(string) o.data).canFind("OOM command not allowed"), cast(string) o.data);
    o.clear();
    // allow-oom lets the write through
    evalCommand([bs("#!lua flags=allow-oom\nreturn redis.call('set','k','v')"), bs("1"), bs("k")],
            ks, o, arena, false);
    assert(cast(string) o.data == "+OK\r\n", cast(string) o.data);
}
