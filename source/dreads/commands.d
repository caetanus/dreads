module dreads.commands;

import dreads.hot : hotText;

// Command dispatch against the typed keyspace. Everything is @nogc: replies
// are written straight into the connection's output ByteBuffer, scratch space
// comes from the per-connection Arena that also holds the parsed command.

import core.checkedint : adds;
import core.stdc.stdio : snprintf;
import core.stdc.stdlib : strtod;
import core.stdc.string : memcpy;

import dreads.dict : canonicalInt, Dict, StrVal, Unit, ValKind;
import dreads.aclcat : gCmdCats, cmdIx;
import dreads.acl : aclCmdIndex;
import dreads.smallset : SmallSet;
import dreads.mem : Arena, ByteBuffer, copyTo, mallocAppend, written;
import dreads.amqpdry : listGrew;
import dreads.hashopts : hashFields, HashForm, HashOpts, hashOpts, hashTime;
import dreads.notify : notifyKeyspaceEvent, notifyKeyspaceEventDb, NClass, gNotifyDb;
import dreads.obj : gKeysFound, gKeysMissed, dbNumber, Keyspace, ObjType, RObj, gDbs, NUM_DBS, RESP_DBS, gExpiredFields, gImportMode,
    gImportSourceActive, tLogLoads, tLogTellsFields;
import dreads.resp;
import dreads.cmdform : flushArgsOk;
import dreads.stream : FieldPair, Refs, Stream, StreamID;
import dreads.words : is_, wordOf;
import dreads.det : detNow = now;
import emplace.vector : Vector;
import dreads.aof : dumpKey;
import dreads.rdb : commandsToRdb, rdbToCommands, appendFooter, verifyFooter;

/// When a command's effect must reach the AOF (and later the Raft log) in a
/// different form than the client sent it — time- or randomness-dependent
/// commands like EXPIRE (relative -> PEXPIREAT absolute) or XADD * (resolved
/// ID) — its handler leaves the translated RESP command here and the server
/// logs it instead of the raw bytes. Thread-local: the event loop is one
/// thread, and the test runner gets one buffer per thread.
public ByteBuffer propagationOverride;

/// HINCRBY and HINCRBYFLOAT leave a field its deadline: the log has it after the command that is in
/// propagationOverride.
private void fieldTimeToLog(scope const(char)[] key, scope const(char)[] field, ulong at) @nogc nothrow
{
    repArrayHeader(propagationOverride, 6);
    repBulk(propagationOverride, "HPEXPIREAT");
    repBulk(propagationOverride, key);
    repBulkNum(propagationOverride, at);
    repBulk(propagationOverride, "FIELDS");
    repBulk(propagationOverride, "1");
    repBulk(propagationOverride, field);
}

/// Set by a write command that turned out to be a NO-OP (changed nothing) so the
/// executor skips the dirty bump, the WATCH/blocked-client wake, and AOF logging —
/// a no-op SETBIT/BITFIELD SET must not increment `rdb_changes_since_last_save`
/// nor propagate. Reset before each dispatch; defaults false (writes dirty).
/// THREAD-LOCAL: set and read around one dispatch on the same thread. As
/// __gshared every shard wrote it on every command — one cache line bouncing
/// between all shard cores (and gApplying, read per command, sat on it) — and
/// a no-op flagged on one shard could be cleared by another before it was read.
public bool gWriteNoOp;

// Most commands need not set it: "0 removed" or "no such key" says it (see gNothing), and
// dispatchWrite does it for them. Then nobody who watches or caches the key is told,
// and the log must not have it: a refused SET NX found its lock free on replay.
private enum : ubyte
{
    ZERO = 1, // an integer that is not above 0
    NIL = 2,
    EMPTY = 4
}

/// dispatch, for whoever then logs, wakes or tells about what was written: afterwards
/// gWriteNoOp says whether nothing was.
public bool dispatchWrite(const ref RVal cmd, ref Keyspace ks, ref ByteBuffer o, ref Arena arena,
        ulong applyTime, int idx) @nogc nothrow
{
    gWriteNoOp = false;
    immutable at = o.length;
    immutable keep = dispatch(cmd, ks, o, arena, applyTime, idx);
    markNothing(idx, o, at);
    return keep;
}

/// Its second half: `idx` answered in `o`, from `at` on.
pragma(inline, true)
public void markNothing(int idx, ref const ByteBuffer o, size_t at) @nogc nothrow
{
    if (idx >= 0 && gNothing[idx] != 0)
        markSlow(idx, o, at);
}

pragma(inline, false)
private void markSlow(int idx, ref const ByteBuffer o, size_t at) @nogc nothrow
{
    if (o.length > at + 1 && saysNothing(gNothing[idx], o.data[at .. $]))
        gWriteNoOp = true;
}

pragma(inline, true)
private bool saysNothing(ubyte means, scope const(ubyte)[] r) @nogc nothrow
{
    switch (r[0])
    {
    case ':':
        return (means & ZERO) && (r[1] == '0' || r[1] == '-');
    case '_':
        return (means & NIL) != 0;
    case '$':
        return (means & NIL) && r[1] == '-';
    case '*', '~', '%':
        return (means & NIL) && r[1] == '-' || (means & EMPTY) && r[1] == '0';
    default:
        return false;
    }
}

/// The conditions of SET and DELEX on the value a key has.
private enum StrCond : ubyte { none, eq, ne, digestEq, digestNe }

private StrCond strCond(scope const(char)[] w) nothrow @nogc
{
    return eqICKeyword(w, "IFEQ") ? StrCond.eq : eqICKeyword(w, "IFNE") ? StrCond.ne
        : eqICKeyword(w, "IFDEQ") ? StrCond.digestEq : eqICKeyword(w, "IFDNE") ? StrCond.digestNe : StrCond.none;
}

/// The digest of a string.
private ulong digestOf(const(RObj)* obj) nothrow @nogc
{
    import dreads.xxh3 : xxh3;

    char[24] sb = void;
    return xxh3(cast(const(ubyte)[]) obj.str.bytes(sb));
}

private bool condHolds(StrCond cond, scope const(char)[] val, const(RObj)* obj) nothrow @nogc
{
    if (cond >= StrCond.digestEq)
    {
        ulong want;
        bool hex = true;
        foreach (c; val)
        {
            immutable l = c | 0x20, d = c >= '0' && c <= '9' ? c - '0' : l >= 'a' && l <= 'f' ? l - 'a' + 10 : 16;
            hex &= d < 16;
            want = want << 4 | d & 15;
        }
        return (hex && want == digestOf(obj)) == (cond == StrCond.digestEq);
    }
    char[24] sb = void;
    return (obj.str.bytes(sb) == val) == (cond == StrCond.eq);
}

private bool badDigest(StrCond cond, scope const(char)[] val, ref ByteBuffer o) nothrow @nogc
{
    if (cond < StrCond.digestEq || val.length == 16)
        return false;
    repError(o, "ERR must be exactly 16 hexadecimal characters");
    return true;
}

/// What each write command answers when it changed nothing. Those that say the same when
/// they did (ZADD: 0 added, one moved) are not here: they set gWriteNoOp.
private immutable ubyte[gCmdCats.length] gNothing = () {
    ubyte[gCmdCats.length] t;
    size_t n;
    void put(ubyte m, scope const(string)[] names...)
    {
        foreach (name; names)
            foreach (i, c; gCmdCats)
                if (c.name == name)
                {
                    t[i] |= m;
                    n++;
                }
        n -= names.length;
    }
    put(ZERO, "del", "unlink", "delex", "delifeq", "setnx", "msetnx", "msetex", "renamenx", "copy", "move",
        "expire", "pexpire", "expireat", "pexpireat", "persist", "lrem", "linsert", "lpushx",
        "rpushx", "hdel", "hsetnx", "hsetex", "sadd", "srem", "smove", "zrem", "zremrangebyrank",
        "zremrangebyscore", "zremrangebylex", "xdel", "xtrim", "xack", "xnack", "pfadd", "json.del",
        "json.forget", "vrem");
    put(NIL, "getdel", "lpop", "rpop", "lmove", "lmovem", "rpoplpush", "lmpop", "zmpop", "spop", "xadd",
        "json.set");
    put(EMPTY, "lpop", "rpop", "spop", "zpopmin", "zpopmax");
    assert(n == 0, "a name above is not a command");
    return t;
}();

/// True while this thread runs a command of a script. Script effects replicate by replay, so
/// commands whose output order is only incidentally stable (SORT BY nosort
/// on a set) must pick the deterministic path when they see this.
public bool gInScript;

// Redis Functions live in dreads.scripting (the Lua engine), which imports
// this module — dispatch reaches them through hooks scripting installs at
// startup instead of an import cycle. They are not @nogc (Lua state, and
// FCALL effects may park the fiber under raft); dispatch calls them through
// a cast, the same control-plane escape the server layer lives in.
public alias FunctionHook = void function(const(RVal)[] args, ref Keyspace ks,
        ref ByteBuffer o, ref Arena arena) nothrow;
public alias FcallHook = void function(const(RVal)[] args, ref Keyspace ks,
        ref ByteBuffer o, ref Arena arena, bool readOnly) nothrow;
public __gshared FunctionHook gFunctionHook;
public __gshared FcallHook gFcallHook;
// ACL mutation on the APPLY path only (AOF replay / raft commit): the log
// carries a canonical "ACL SETUSER … reset …" / "ACL DELUSER …", and this hook
// applies it to the user registry. Clients never reach here — the server layer
// handles ACL before dispatch. Set by dreads.server at boot.
public alias AclApplyHook = void function(const(RVal)[] args) nothrow;
public __gshared AclApplyHook gAclApplyHook;
public __gshared AclApplyHook gWatchLoadHook; /// ditto, for logOrderDump's record

/// Apply-path hook for SCRIPT LOAD/FLUSH entries (raft commit, snapshot load):
/// a client's SCRIPT is fully handled by the server layer before dispatch, so
/// this only fires on replayed/committed entries. Installed at boot
/// (scriptCommand) — same pattern as gAclApplyHook.
public alias ScriptApplyHook = void function(const(RVal)[] args, ref ByteBuffer o) nothrow;
public __gshared ScriptApplyHook gScriptApplyHook;
/// number of scripts in the EVAL cache (INFO Memory); set by the scripting
/// module so commands.d need not import it (would be a cyclic import)
public alias ScriptCountHook = size_t function() nothrow @nogc;
public __gshared ScriptCountHook gScriptCountHook;

/// The bytes of MQTT messages that wait for their clients on this thread: no value of a key, nor
/// room of a connection, so nothing else counts them.
public __gshared ulong function() nothrow @nogc gMqttWaitingHook;

/// How many keys the blocked clients wait for (the server knows).
public __gshared void function(out long total, out long onNoKey) nothrow @nogc gBlockingKeysHook;

/// Redis's proto-max-bulk-len default: 512MB per string value.
private enum MAX_STRING_LEN = 512UL * 1024 * 1024;

/// INCR and DECR (`idx` is one of them) out of the giant switch, whose registers any new case reshuffles.
pragma(inline, false)
public bool plainIncr(const ref RVal cmd, ref Keyspace ks, ref ByteBuffer o, int idx) @nogc nothrow
{
    import dreads.det : freezeClock;

    if (cmd.type != RType.Array || cmd.arr.length != gPlainArgs[1] || cmd.arr[0].type != RType.BulkString
            || cmd.arr[1].type != RType.BulkString)
        return false;
    freezeClock(0);
    gNotifyDb = ks.db;
    immutable up = idx == cmdIx!"incr";
    incrDecr(ks, cmd.arr[1].str, up ? 1 : -1, o);
    return true;
}

/// GET key and SET key value, exactly as `dispatch` serves them. They have a small
/// function of their own among the hot ones: inside that huge switch they moved with
/// every change to it, now and then onto cache sets the rest of the path uses.
/// False: not in that form, nothing was done. (Which of them it is, is the caller's to ask:
/// the others need not come here to be sent back.)
@hotText
public bool dispatchPlain(bool isGet)(const ref RVal cmd, ref Keyspace ks, ref ByteBuffer o) @nogc nothrow
{
    import dreads.det : freezeClock;

    static bool text(ref const RVal a)
    {
        return a.type == RType.BulkString || a.type == RType.SimpleString;
    }

    const w = cmd.arr.ptr; // (2 words of a GET, 3 of a SET: gPlainArgs, or more than any command has)
    if (cmd.type != RType.Array || cmd.arr.length != gPlainArgs[isGet]
            || !text(w[0]) || !text(w[1]) || (!isGet && !text(w[2])))
        return false;
    freezeClock(0);
    gNotifyDb = ks.db;
    auto key = w[1].str;
    static if (isGet)
    {
        bool wrong;
        auto obj = ks.lookTyped(key, ObjType.str, wrong);
        if (wrong)
            repWrongType(o);
        else if (obj is null)
            repNullBulk(o);
        else
            repStrVal(o, obj.str);
    }
    else
    {
        repSimple(o, "OK");
        ulong oldTtl;
        bool isNew;
        auto obj = ks.setStrGet!false(key, w[2].str, oldTtl, isNew);
        if (oldTtl != 0)
            ks.retimeExpire(key, oldTtl, 0);
        obj.expireAtMs = 0;
        notifyKeyspaceEvent(NClass.str, "set", key);
    }
    return true;
}

/// The words of a plain SET, and of GET and INCR. None has as many while every command is timed: dispatch does it.
private __gshared size_t[2] gPlainArgs = [3, 2];

/// Told of a command that took long, how many ticks, and how many bytes it was answered.
public __gshared void function(const(RVal)[] cmd, ulong took, size_t answered) nothrow gSlowHook;

/// The words from which on a command is timed: 0 for those that can take long whatever is asked (on how
/// much data there is it depends), 100 for the others, which take long only for all they are given.
private enum ubyte[gCmdCats.length] TIMED_FROM = () {
    import dreads.aclcat : AclCat;

    ubyte[gCmdCats.length] t;
    foreach (i, c; gCmdCats)
        t[i] = (c.cats & AclCat.slow) != 0 && c.name != "set" ? 0 : 100;
    return t;
}();

public __gshared ubyte[gCmdCats.length] gTimedFrom = TIMED_FROM;

/// Whether every command is to be timed.
public void timeAll(bool all) @trusted @nogc nothrow
{
    static immutable some = TIMED_FROM;
    foreach (i, ref n; gTimedFrom)
        n = all ? 0 : some[i];
    gPlainArgs[0] = all ? size_t.max : 3;
    gPlainArgs[1] = all ? size_t.max : 2;
}

/// `name` in capitals, in `room`; nothing of a name longer than it.
public char[] upperName(size_t N)(return ref char[N] room, scope const(char)[] name) @trusted @nogc nothrow pure
{
    if (name.length > N)
        return null;
    auto to = room.ptr;
    foreach (i, ch; name)
        to[i] = cast(char)(ch - ((cast(ubyte)(ch - 'a') < 26) << 5));
    return to[0 .. name.length];
}

/// What a table with a place for each command says of command `op`, a number that
/// aclCmdIndex gave (and not -1): it numbers the same list that such a table is as long as.
pragma(inline, true)
public auto ofOp(A)(ref const A table, int op) @trusted @nogc nothrow
        if (A.length == gCmdCats.length)
{
    assert(op >= 0 && op < gCmdCats.length);
    return table.ptr[op];
}

/// Executes one client command, appending the reply to o.
/// Returns false when the connection should be closed (QUIT).
/// (Inlined, so that a command that is not timed does not pay for one more call.)
pragma(inline, true)
public bool dispatch(const ref RVal cmd, ref Keyspace ks, ref ByteBuffer o, ref Arena arena,
        ulong applyTime = 0, int knownIdx = -1) @nogc nothrow
{
    import dreads.slowlog : gSlowTicks, ticks;

    version (KeyWatch)
    {
        import dreads.keywatch : keysDone, keysOf;

        keysOf(cmd.type == RType.Array ? cmd.arr : null);
        scope (exit)
            keysDone();
    }
    immutable timed = knownIdx < 0 || cmd.arr.length >= gTimedFrom.ofOp(knownIdx);
    immutable from = timed ? ticks() : 0, at = timed ? o.length : 0;
    immutable keep = dispatchIn(cmd, ks, o, arena, applyTime, knownIdx);
    if (timed)
    {
        immutable took = ticks() - from;
        if (took > gSlowTicks)
            wasSlow(cmd, took, o.length > at ? o.length - at : 0);
    }
    return keep;
}

pragma(inline, false)
public void wasSlow(const ref RVal cmd, ulong took, size_t answered) @nogc nothrow
{
    if (gSlowHook !is null && cmd.type == RType.Array && cmd.arr.length)
        (cast(void function(const(RVal)[], ulong, size_t) nothrow @nogc) gSlowHook)(cmd.arr, took, answered);
}

public bool dispatchIn(const ref RVal cmd, ref Keyspace ks, ref ByteBuffer o, ref Arena arena,
        ulong applyTime, int knownIdx) @nogc nothrow
{
    // freeze the clock for this command: wall time now, or the logged time
    // when replaying a committed raft entry (deterministic apply on replicas)
    import dreads.det : freezeClock;

    freezeClock(applyTime);
    // Shape keyspace-notification channels for THIS command's database, so
    // __keyspace@<db>__ / __keyevent@<db>__ carry the right index (not @0). The db
    // is the keyspace's own identity — no pointer arithmetic (a standalone unit-
    // test Keyspace keeps db 0).
    gNotifyDb = ks.db;
    if (cmd.type != RType.Array || cmd.arr.length == 0)
    {
        repError(o, "ERR empty command");
        return true;
    }
    foreach (ref a; cmd.arr)
    {
        if (a.type != RType.BulkString && a.type != RType.SimpleString)
        {
            repError(o, "ERR Protocol error: expected bulk string");
            return true;
        }
    }

    auto name = cmd.arr[0].str;
    auto args = cmd.arr[1 .. $];

    char[24] unameBuf = void;
    if (name.length > unameBuf.length)
    {
        unknownCmd(o, name, args);
        return true;
    }
    // case-insensitive (UPPER) view for comparisons INSIDE cases ('name' keeps
    // the client's original casing — scripts routinely send lowercase). Built on
    // first use: only a few cases read it, so GET/SET never pay the copy.
    const(char)[] unameCache = null;
    /// One letter of it: for the commands that share a case.
    char letter(size_t i)
    {
        return cast(char)(name[i] & 0xDF);
    }

    const(char)[] uname()
    {
        if (unameCache is null)
        {
            unameCache = upperName(unameBuf, name);
        }
        return unameCache;
    }

    // INTEGER dispatch: the switch below is a jump table on the command's
    // gCmdCats index, not a string switch. A caller that already knows the
    // index passes it (`knownIdx`) and skips the name resolution entirely —
    // the cross-shard hop ships it in the descriptor, so the OWNER never
    // re-resolves the name the requester already resolved (the last piece of
    // the owner re-parse tax). Callers without it pay aclCmdIndex once — the
    // same length-bucketed compile-time switch the string dispatch was.
    int cmdIdx = knownIdx;
    if (cmdIdx < 0)
    {
        char[24] lbuf = void;
        foreach (i, c; name)
            lbuf[i] = c >= 'A' && c <= 'Z' ? cast(char)(c + 32) : c;
        cmdIdx = aclCmdIndex(cast(const(char)[]) lbuf[0 .. name.length]);
    }

    switch (cmdIdx)
    {
        // --- connection / server ---
    case cmdIx!"ping":
        {
            if (args.length == 0)
                repSimple(o, "PONG");
            else if (args.length == 1)
                repBulk(o, args[0].str);
            else
                arityErr(o, "ping");
            break;
        }
    case cmdIx!"echo":
        {
            if (args.length == 1)
                repBulk(o, args[0].str);
            else
                arityErr(o, "echo");
            break;
        }
    case cmdIx!"command":
        {
            import dreads.cmdinfo : commandGetKeys, commandInfo, commandList;

            if (args.length >= 1 && eqICKeyword(args[0].str, "HELP"))
                repHelp!"COMMAND"(o);
            else if (args.length >= 1 && eqICKeyword(args[0].str, "COUNT"))
            {
                import dreads.cmdarity : commandCount;

                repInt(o, commandCount);
            }
            else if (args.length == 0)
                commandInfo(null, o);
            else if (eqICKeyword(args[0].str, "INFO"))
                commandInfo(args[1 .. $], o);
            else if (eqICKeyword(args[0].str, "LIST"))
                commandList(args[1 .. $], o);
            else if (args.length >= 2 && eqICKeyword(args[0].str, "GETKEYS"))
                commandGetKeys!false(args[1 .. $], o);
            else if (args.length >= 2 && eqICKeyword(args[0].str, "GETKEYSANDFLAGS"))
                commandGetKeys!true(args[1 .. $], o);
            else
                repMapHeader(o, 0); // DOCS: we have none (redis-cli brings its own)
            break;
        }
    case cmdIx!"quit":
        {
            repSimple(o, "OK");
            return false;
        }

        // --- keyspace ---
    case cmdIx!"del":
    case cmdIx!"unlink":
        {
            if (args.length == 0)
            {
                arityErr(o, name.length == 3 ? "del" : "unlink");
                break;
            }
            // UNLINK frees a big scattered value off the event loop (lazyfree) when
            // enabled; DEL is always synchronous. Both are identical client-visible.
            immutable lazy_ = name.length == 6; // "UNLINK"
            long n = 0;
            foreach (ref a; args)
                if (lazy_ ? ks.unlink(a.str) : ks.del(a.str))
                {
                    n++;
                    notifyKeyspaceEvent(NClass.generic, "del", a.str);
                }
            repInt(o, n);
            break;
        }
    case cmdIx!"exists":
        {
            if (args.length == 0)
            {
                arityErr(o, "exists");
                break;
            }
            long n = 0;
            foreach (ref a; args)
                n += ks.seen(a.str);
            repInt(o, n);
            break;
        }
    case cmdIx!"type":
        {
            if (args.length != 1)
            {
                arityErr(o, "type");
                break;
            }
            auto obj = ks.look(args[0].str);
            repSimple(o, obj is null ? "none" : obj.typeName);
            break;
        }
    case cmdIx!"keys":
        {
            if (args.length != 1)
            {
                arityErr(o, "keys");
                break;
            }
            auto pat = args[0].str;
            // the matcher is chosen once, outside the per-key loops
            if (globNeedsFull(pat))
                keysReply!true(ks, pat, o);
            else
                keysReply!false(ks, pat, o);
            break;
        }
    case cmdIx!"dbsize":
        {
            if (args.length == 0)
                repInt(o, cast(long) ks.length); // raw count, like Redis (the 1s timer reaps)
            else
                arityErr(o, "dbsize");
            break;
        }
    case cmdIx!"flushdb":
        {
            if (!flushArgsOk(args)) // (from a script; a client's is refused before)
            {
                repError(o, "ERR syntax error");
                break;
            }
            ks.clear(); // current database only
            ftFlushDrop();
            repSimple(o, "OK");
            break;
        }
    case cmdIx!"flushall":
        {
            if (!flushArgsOk(args))
            {
                repError(o, "ERR syntax error");
                break;
            }
            import dreads.shard : sharded, siblingDb;
            import dreads.obj : RESP_DBS;

            if (sharded())
            {
                // SHARE-NOTHING: clear THIS shard's own 16 dbs (siblingDb), never
                // gDbs (the coleguinha's). The broadcast fans FLUSHALL to every
                // shard, so each clears its own partition → the whole keyspace.
                // RESP_DBS, not NUM_DBS: the skin-private dbs are broker
                // state — a client FLUSHALL must not wipe queues/sessions.
                foreach (uint db; 0 .. RESP_DBS)
                    siblingDb(db).clear();
            }
            else
            {
                ks.clear(); // the current db (may be a detached test keyspace)
                foreach (i, ref d; gDbs) // every RESP database (skin dbs spared)
                    if (i < RESP_DBS)
                        d.clear();
            }
            ftFlushDrop();
            repSimple(o, "OK");
            break;
        }
    case cmdIx!"expire":
    case cmdIx!"pexpire":
    case cmdIx!"expireat":
    case cmdIx!"pexpireat":
        {
            // EXPIRE(6)/EXPIREAT(8) take seconds; EXPIRE(6)/PEXPIRE(7) are relative
            bool isSec = name.length == 6 || name.length == 8;
            bool isRel = name.length <= 7;
            auto lname = isRel ? (isSec ? "expire" : "pexpire") : (isSec
                    ? "expireat" : "pexpireat");
            if (args.length < 2)
            {
                arityErr(o, lname);
                break;
            }
            long v;
            if (!parseLong(args[1].str, v))
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            bool fNX, fXX, fGT, fLT, badOpt;
            foreach (ref a; args[2 .. $])
            {
                if (eqICKeyword(a.str, "NX"))
                    fNX = true;
                else if (eqICKeyword(a.str, "XX"))
                    fXX = true;
                else if (eqICKeyword(a.str, "GT"))
                    fGT = true;
                else if (eqICKeyword(a.str, "LT"))
                    fLT = true;
                else
                {
                    o.append("-ERR Unsupported option ");
                    appendSanitized(o, a.str);
                    o.append("\r\n");
                    badOpt = true;
                    break;
                }
            }
            if (badOpt)
                break;
            if (fNX && (fXX || fGT || fLT))
            {
                repError(o, "ERR NX and XX, GT or LT options at the same time are not compatible");
                break;
            }
            if (fGT && fLT)
            {
                repError(o, "ERR GT and LT options at the same time are not compatible");
                break;
            }
            auto obj = ks.lookup(args[0].str);
            if (obj is null)
            {
                repInt(o, 0);
                break;
            }
            long absMs;
            if (!resolveExpireMs(v, isSec, isRel, absMs))
            {
                o.append("-ERR invalid expire time in '");
                o.append(lname);
                o.append("' command\r\n");
                break;
            }
            immutable ulong newAt = absMs <= 0 ? 1 : cast(ulong) absMs;
            // a key without a TTL counts as +infinity for GT/LT
            immutable ulong curAt = obj.expireAtMs;
            if ((fNX && curAt != 0) || (fXX && curAt == 0)
                    || (fGT && (curAt == 0 || newAt <= curAt))
                    || (fLT && curAt != 0 && newAt >= curAt))
            {
                repInt(o, 0);
                break;
            }
            if (absMs <= cast(long) detNow() && !gImportMode && !tLogLoads)
            {
                // already past: Valkey deletes right away and counts the expiry.
                // EXCEPT under import-mode, where a past deadline is STORED (the key
                // is kept for the bulk-load window and reaped only after it lifts).
                import dreads.obj : gExpiredKeys;

                ks.del(args[0].str);
                gExpiredKeys++;
                // a past deadline is an EXPIRY, not a delete: fire `expired`
                // (client-visible); the AOF/replication still propagates a DEL.
                notifyKeyspaceEvent(NClass.expired, "expired", args[0].str);
                propagationOverride.clear();
                repArrayHeader(propagationOverride, 2);
                repBulk(propagationOverride, "DEL");
                repBulk(propagationOverride, args[0].str);
                repInt(o, 1);
                break;
            }
            ks.retimeExpire(args[0].str, curAt, newAt); // re-EXPIRE: drop the old deadline
            obj.expireAtMs = newAt;
            notifyKeyspaceEvent(NClass.generic, "expire", args[0].str);
            propagatePexpireat(args[0].str, obj.expireAtMs);
            repInt(o, 1);
            break;
        }
    case cmdIx!"ttl":
    case cmdIx!"pttl":
        {
            bool inSec = name.length == 3;
            if (args.length != 1)
            {
                arityErr(o, inSec ? "ttl" : "pttl");
                break;
            }
            auto obj = ks.look(args[0].str);
            if (obj is null)
            {
                repInt(o, -2);
                break;
            }
            if (obj.expireAtMs == 0)
            {
                repInt(o, -1);
                break;
            }
            long rem = cast(long)(obj.expireAtMs - detNow());
            if (rem < 0)
                rem = 0;
            repInt(o, inSec ? (rem + 500) / 1000 : rem);
            break;
        }
    case cmdIx!"persist":
        {
            if (args.length != 1)
            {
                arityErr(o, "persist");
                break;
            }
            auto obj = ks.lookup(args[0].str);
            if (obj !is null && obj.expireAtMs != 0)
            {
                ks.retimeExpire(args[0].str, obj.expireAtMs, 0); // PERSIST drops the deadline
                obj.expireAtMs = 0;
                notifyKeyspaceEvent(NClass.generic, "persist", args[0].str);
                repInt(o, 1);
            }
            else
                repInt(o, 0);
            break;
        }
    case cmdIx!"dump":
        {
            // DUMP key -> the RDB serialization of the value (via the compactor's
            // rebuild commands), or nil when the key is missing.
            if (args.length != 1)
            {
                arityErr(o, "dump");
                break;
            }
            auto obj = ks.look(args[0].str);
            if (obj is null)
            {
                repNullBulk(o);
                break;
            }
            ByteBuffer cmds, payload;
            dumpKey(cmds, args[0].str, obj, true); // value-only rebuild commands
            if (!commandsToRdb(cmds.data, arena, payload))
            {
                repError(o, "ERR DUMP is not supported for this value type");
                break;
            }
            appendFooter(payload);
            repBulk(o, cast(const(char)[]) payload.data);
            break;
        }
    case cmdIx!"restore":
        {
            // RESTORE key ttl serialized-value [REPLACE|ABSTTL|IDLETIME n|FREQ n]
            if (args.length < 3)
            {
                arityErr(o, "restore");
                break;
            }
            long ttlMs;
            immutable isNumber = parseLong(args[1].str, ttlMs);
            if (!isNumber || ttlMs < 0)
            {
                repError(o, isNumber ? "ERR Invalid TTL value, must be >= 0" : "ERR value is not an integer or out of range");
                break;
            }
            bool replace, absttl, badOpt;
            long freq = -1; // FREQ n -> seed the LFU counter (OBJECT FREQ reads it)
            long idle = -1; // IDLETIME n -> seed the LRU idle (OBJECT IDLETIME reads it)
            for (size_t i = 3; i < args.length; i++)
            {
                if (eqICKeyword(args[i].str, "REPLACE"))
                    replace = true;
                else if (eqICKeyword(args[i].str, "ABSTTL"))
                    absttl = true;
                else if (eqICKeyword(args[i].str, "IDLETIME"))
                {
                    if (++i >= args.length || !parseLong(args[i].str, idle))
                    {
                        badOpt = true;
                        break;
                    }
                }
                else if (eqICKeyword(args[i].str, "FREQ"))
                {
                    if (++i >= args.length || !parseLong(args[i].str, freq))
                    {
                        badOpt = true;
                        break;
                    }
                }
                else
                {
                    badOpt = true;
                    break;
                }
            }
            if (badOpt)
            {
                repError(o, "ERR syntax error");
                break;
            }
            if (!replace && ks.lookup(args[0].str) !is null)
            {
                repError(o, "BUSYKEY Target key name already exists.");
                break;
            }
            const(ubyte)[] body_;
            import dreads.config : gConfig;

            immutable strictVer = gConfig.rdbVersionCheck != "relaxed";
            if (!verifyFooter(cast(const(ubyte)[]) args[2].str, body_, strictVer))
            {
                repError(o, "ERR DUMP payload version or checksum are wrong");
                break;
            }
            ByteBuffer cmds;
            if (!rdbToCommands(args[0].str, body_, cmds))
            {
                repError(o, "ERR Bad data format");
                break;
            }
            // Rebuild the key from primitives (the "vice-versa"): drop any old
            // value, apply the decoded commands, set the key TTL. The AOF log gets
            // DEL + rebuild commands + PEXPIREAT — deterministic, no RESTORE in the
            // log (see [[aof-is-ours]]).
            ks.del(args[0].str);
            applyRebuild(cmds.data, ks, arena);
            immutable ulong absMs = ttlMs == 0 ? 0
                : (absttl ? cast(ulong) ttlMs : detNow() + cast(ulong) ttlMs);
            if (absMs != 0 || freq >= 0 || idle >= 0)
                if (auto ro = ks.lookup(args[0].str, false))
                {
                    if (absMs != 0)
                    {
                        ks.retimeExpire(args[0].str, ro.expireAtMs, absMs);
                        ro.expireAtMs = absMs;
                    }
                    // LRU and LFU share lruSecs: FREQ seeds the counter directly,
                    // IDLETIME backdates the last-access clock so OBJECT IDLETIME
                    // reports the requested idle seconds.
                    import dreads.obj : gFreshStamp, LFU_STAMPS, lruClock;

                    if (freq >= 0 && lruClock == 0)
                        ro.lruSecs = gFreshStamp & 0xFFFF00 | cast(uint)(freq > 255 ? 255 : freq);
                    else if (idle >= 0 && lruClock != 0)
                        ro.lruSecs = cast(uint)(lruClock > LFU_STAMPS + idle ? lruClock - idle : LFU_STAMPS);
                }
            // propagate: DEL key ; <rebuild commands> ; [PEXPIREAT key absMs]
            propagationOverride.clear();
            repArrayHeader(propagationOverride, 2);
            repBulk(propagationOverride, "DEL");
            repBulk(propagationOverride, args[0].str);
            propagationOverride.append(cmds.data);
            if (absMs != 0)
            {
                repArrayHeader(propagationOverride, 3);
                repBulk(propagationOverride, "PEXPIREAT");
                repBulk(propagationOverride, args[0].str);
                repBulkNum(propagationOverride, absMs);
            }
            repSimple(o, "OK");
            break;
        }

        // --- strings ---
    case cmdIx!"set":
        {
            if (args.length < 2)
            {
                arityErr(o, "set");
                break;
            }
            long absExpire = -1; // resolved absolute ms; -1 = leave untouched
            bool nx, xx, wantGet, keepttl, badSyntax;
            size_t expireAt; // where EX, PX, EXAT or PXAT is
            StrCond cond;
            const(char)[] condVal;
            size_t i = 2;
            while (i < args.length)
            {
                auto opt = args[i].str;
                if (eqICKeyword(opt, "NX"))
                {
                    nx = true;
                    i++;
                }
                else if (eqICKeyword(opt, "XX"))
                {
                    xx = true;
                    i++;
                }
                else if (opt.length >= 4 && strCond(opt) != StrCond.none)
                {
                    // compare-and-set: only if the value, or its digest, is (not) this
                    if (i + 1 >= args.length || (cond != StrCond.none && cond != strCond(opt)))
                    {
                        badSyntax = true;
                        break;
                    }
                    cond = strCond(opt);
                    condVal = args[i + 1].str;
                    i += 2;
                }
                else if (eqICKeyword(opt, "GET"))
                {
                    wantGet = true;
                    i++;
                }
                else if (eqICKeyword(opt, "KEEPTTL"))
                {
                    keepttl = true;
                    i++;
                }
                else if (eqICKeyword(opt, "EX") || eqICKeyword(opt, "PX")
                        || eqICKeyword(opt, "EXAT") || eqICKeyword(opt, "PXAT"))
                {
                    if (expireAt || i + 1 >= args.length)
                    {
                        badSyntax = true;
                        break;
                    }
                    expireAt = i;
                    i += 2;
                }
                else
                {
                    badSyntax = true;
                    break;
                }
            }
            if (badSyntax || (nx && xx) || (keepttl && expireAt)
                    || (cond != StrCond.none && (nx || xx)))
            {
                repError(o, "ERR syntax error");
                break;
            }
            if (expireAt) // (what is no number is said after what is no option)
            {
                auto opt = args[expireAt].str;
                long v;
                if (!parseLong(args[expireAt + 1].str, v))
                {
                    repError(o, "ERR value is not an integer or out of range");
                    break;
                }
                immutable isRel = opt.length == 2;
                immutable isSec = (opt.ptr[0] | 0x20) == 'e';
                if ((isRel && v <= 0) || !resolveExpireMs(v, isSec, isRel, absExpire))
                {
                    repError(o, "ERR invalid expire time in 'set' command");
                    break;
                }
            }
            auto existing = ks.lookup(args[0].str);
            // GET and a condition both require the current value (if any) to be a string
            if ((wantGet || cond != StrCond.none) && existing !is null && existing.type != ObjType.str)
            {
                repWrongType(o);
                break;
            }
            bool condFail;
            if (cond != StrCond.none)
            {
                if (existing !is null && badDigest(cond, condVal, o))
                    break;
                condFail = existing is null ? cond == StrCond.eq || cond == StrCond.digestEq
                    : !condHolds(cond, condVal, existing);
            }
            if (wantGet)
                *(existing is null ? &gKeysMissed : &gKeysFound) += 1;
            if ((nx && existing !is null) || (xx && existing is null) || condFail)
            {
                gWriteNoOp = true;
                if (wantGet && existing !is null)
                    repStrVal(o, existing.str);
                else
                    repNullBulk(o);
                break;
            }
            if (wantGet)
            {
                if (existing !is null)
                    repStrVal(o, existing.str);
                else
                    repNullBulk(o);
            }
            else
                repSimple(o, "OK");
            ulong kept = keepttl && existing !is null ? existing.expireAtMs : 0;
            // ONE hash+probe stores AND returns the slot (`existing` is dead
            // after this — the upsert may grow/rehash the table)
            ulong oldTtl;
            bool isNewKey;
            auto obj = ks.setStrGet(args[0].str, args[1].str, oldTtl, isNewKey);
            ulong newTtl = 0;
            if (absExpire >= 0)
                newTtl = absExpire == 0 ? 1 : cast(ulong) absExpire;
            else if (keepttl)
                newTtl = kept;
            if (oldTtl != 0 || newTtl != 0) // plain SET on a non-volatile key never touches the index
                ks.retimeExpire(args[0].str, oldTtl, newTtl);
            obj.expireAtMs = newTtl;
            notifyKeyspaceEvent(NClass.str, "set", args[0].str);
            if (absExpire >= 0)
                notifyKeyspaceEvent(NClass.generic, "expire", args[0].str);
            if (args.length > 2)
                propagateSet(args[0].str, args[1].str, obj.expireAtMs);
            break;
        }
    case cmdIx!"setex":
    case cmdIx!"psetex":
        {
            bool isSec = name.length == 5;
            if (args.length != 3)
            {
                arityErr(o, isSec ? "setex" : "psetex");
                break;
            }
            long v;
            if (!parseLong(args[1].str, v))
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            long absMs;
            if (v <= 0 || !resolveExpireMs(v, isSec, true, absMs))
            {
                repError(o, isSec ? "ERR invalid expire time in 'setex' command"
                        : "ERR invalid expire time in 'psetex' command");
                break;
            }
            // ONE hash+probe (the old path was lookup + set + a third lookup)
            ulong oldTtl;
            bool isNewKey;
            auto obj = ks.setStrGet(args[0].str, args[2].str, oldTtl, isNewKey);
            ks.retimeExpire(args[0].str, oldTtl, cast(ulong) absMs);
            obj.expireAtMs = cast(ulong) absMs;
            notifyKeyspaceEvent(NClass.str, "set", args[0].str);
            notifyKeyspaceEvent(NClass.generic, "expire", args[0].str);
            propagateSet(args[0].str, args[2].str, obj.expireAtMs);
            repSimple(o, "OK");
            break;
        }
    case cmdIx!"getex":
        {
            if (args.length == 0)
            {
                arityErr(o, "getex");
                break;
            }
            // Validate the options (syntax + integer expire arg) BEFORE the key type
            // check: `getex wrongtypekey exat -abcd` reports the bad-arg error, not
            // WRONGTYPE (the arg is parsed regardless of what the key holds).
            long absMs = -1;
            bool doPersist;
            if (args.length == 2 && eqICKeyword(args[1].str, "PERSIST"))
                doPersist = true;
            else if (args.length == 3)
            {
                auto opt = args[1].str;
                long v;
                bool isRel = opt.length == 2;
                bool isSec = eqICKeyword(opt, "EX") || eqICKeyword(opt, "EXAT");
                if (!(eqICKeyword(opt, "EX") || eqICKeyword(opt, "PX")
                        || eqICKeyword(opt, "EXAT") || eqICKeyword(opt, "PXAT")))
                {
                    repError(o, "ERR syntax error");
                    break;
                }
                if (!parseLong(args[2].str, v))
                {
                    repError(o, "ERR value is not an integer or out of range");
                    break;
                }
                if ((isRel && v <= 0) || !resolveExpireMs(v, isSec, isRel, absMs))
                {
                    repError(o, "ERR invalid expire time in 'getex' command");
                    break;
                }
            }
            else if (args.length != 1)
            {
                repError(o, "ERR syntax error");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.str, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj is null)
            {
                repNullBulk(o);
                break;
            }
            repStrVal(o, obj.str);
            if (doPersist && obj.expireAtMs != 0)
            {
                ks.retimeExpire(args[0].str, obj.expireAtMs, 0);
                obj.expireAtMs = 0;
                notifyKeyspaceEvent(NClass.generic, "persist", args[0].str);
                propagatePersist(args[0].str);
            }
            else if (absMs >= 0)
            {
                immutable ulong newAt = absMs == 0 ? 1 : cast(ulong) absMs;
                if (absMs <= cast(long) detNow() && !gImportMode && !tLogLoads) // as EXPIRE does: it goes now
                {
                    import dreads.obj : gExpiredKeys;

                    ks.del(args[0].str);
                    gExpiredKeys++;
                    notifyKeyspaceEvent(NClass.expired, "expired", args[0].str);
                    propagationOverride.clear();
                    repArrayHeader(propagationOverride, 2);
                    repBulk(propagationOverride, "DEL");
                    repBulk(propagationOverride, args[0].str);
                    break;
                }
                ks.retimeExpire(args[0].str, obj.expireAtMs, newAt);
                obj.expireAtMs = newAt;
                notifyKeyspaceEvent(NClass.generic, "expire", args[0].str);
                propagatePexpireat(args[0].str, obj.expireAtMs);
            }
            break;
        }
    case cmdIx!"getdel":
        {
            if (args.length != 1)
            {
                arityErr(o, "getdel");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.str, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj is null)
            {
                repNullBulk(o);
                break;
            }
            repStrVal(o, obj.str);
            ks.del(args[0].str);
            notifyKeyspaceEvent(NClass.generic, "del", args[0].str);
            break;
        }
    case cmdIx!"digest":
        {
            if (args.length != 1)
            {
                arityErr(o, "digest");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.str, wrong);
            if (wrong)
                repWrongType(o);
            else if (obj is null)
                repNullBulk(o);
            else
            {
                char[16] hex = void;
                ulong h = digestOf(obj);
                foreach_reverse (ref d; hex)
                {
                    d = "0123456789abcdef"[h & 15];
                    h >>= 4;
                }
                repBulk(o, hex[]);
            }
            break;
        }
    case cmdIx!"delex":
        {
            // DELEX key [IFEQ|IFNE|IFDEQ|IFDNE value]: without a condition any key goes, as with DEL
            if (args.length != 1 && args.length != 3)
            {
                arityErr(o, "delex");
                break;
            }
            immutable cond = args.length == 3 ? strCond(args[1].str) : StrCond.none;
            auto obj = ks.lookup(args[0].str);
            if (args.length == 3 && obj !is null)
            {
                if (obj.type != ObjType.str)
                {
                    repError(o, "ERR Key should be of string type if conditions are specified");
                    break;
                }
                if (cond == StrCond.none)
                {
                    repError(o, "ERR Invalid condition. Use IFEQ, IFNE, IFDEQ, or IFDNE");
                    break;
                }
                if (badDigest(cond, args[2].str, o))
                    break;
                if (!condHolds(cond, args[2].str, obj))
                    obj = null;
            }
            if (obj is null)
            {
                repInt(o, 0);
                break;
            }
            ks.del(args[0].str);
            notifyKeyspaceEvent(NClass.generic, "del", args[0].str);
            propagationOverride.clear();
            repArrayHeader(propagationOverride, 2);
            repBulk(propagationOverride, "DEL");
            repBulk(propagationOverride, args[0].str);
            repInt(o, 1);
            break;
        }
    case cmdIx!"delifeq":
        {
            // Valkey compare-and-delete: drop the key only when its current
            // string value equals the comparison; propagate as a plain DEL.
            if (args.length != 2)
            {
                arityErr(o, "delifeq");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.str, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            char[24] sb = void;
            if (obj is null || obj.str.bytes(sb) != args[1].str)
            {
                repInt(o, 0);
                break;
            }
            ks.del(args[0].str);
            notifyKeyspaceEvent(NClass.generic, "del", args[0].str);
            propagationOverride.clear();
            repArrayHeader(propagationOverride, 2);
            repBulk(propagationOverride, "DEL");
            repBulk(propagationOverride, args[0].str);
            repInt(o, 1);
            break;
        }
    case cmdIx!"setnx":
        {
            if (args.length != 2)
            {
                arityErr(o, "setnx");
                break;
            }
            if (ks.exists(args[0].str))
                repInt(o, 0);
            else
            {
                ks.setStr(args[0].str, args[1].str);
                notifyKeyspaceEvent(NClass.str, "set", args[0].str);
                repInt(o, 1);
            }
            break;
        }
    case cmdIx!"get":
        {
            if (args.length != 1)
            {
                arityErr(o, "get");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.str, wrong);
            if (wrong)
                repWrongType(o);
            else if (obj is null)
                repNullBulk(o);
            else
                repStrVal(o, obj.str);
            break;
        }
    case cmdIx!"getset":
        {
            if (args.length != 2)
            {
                arityErr(o, "getset");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.str, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj is null)
                repNullBulk(o);
            else
                repStrVal(o, obj.str);
            ks.setStr(args[0].str, args[1].str);
            notifyKeyspaceEvent(NClass.str, "set", args[0].str);
            break;
        }
    case cmdIx!"append":
        {
            if (args.length != 2)
            {
                arityErr(o, "append");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.str, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj !is null && obj.str.len() + args[1].str.length > MAX_STRING_LEN)
            {
                repError(o, "ERR string exceeds maximum allowed size (proto-max-bulk-len)");
                break;
            }
            if (obj is null)
            {
                ks.setStr(args[0].str, args[1].str);
                repInt(o, cast(long) args[1].str.length);
            }
            else
            {
                obj.str.append(args[1].str);
                repInt(o, cast(long) obj.str.len());
            }
            notifyKeyspaceEvent(NClass.str, "append", args[0].str);
            break;
        }
    case cmdIx!"strlen":
        {
            if (args.length != 1)
            {
                arityErr(o, "strlen");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.str, wrong);
            if (wrong)
                repWrongType(o);
            else
                repInt(o, obj is null ? 0 : cast(long) obj.str.len());
            break;
        }
    case cmdIx!"incr":
        {
            if (args.length != 1)
                arityErr(o, "incr");
            else
                incrDecr(ks, args[0].str, 1, o);
            break;
        }
    case cmdIx!"decr":
        {
            if (args.length != 1)
                arityErr(o, "decr");
            else
                incrDecr(ks, args[0].str, -1, o);
            break;
        }
    case cmdIx!"incrby":
    case cmdIx!"decrby":
        {
            if (args.length != 2)
            {
                arityErr(o, letter(0) == 'I' ? "incrby" : "decrby");
                break;
            }
            long delta;
            if (!parseLong(args[1].str, delta))
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            if (letter(0) != 'I' && delta == long.min) // DECRBY LLONG_MIN: -delta overflows
            {
                repError(o, "ERR decrement would overflow");
                break;
            }
            incrDecr(ks, args[0].str, letter(0) == 'I' ? delta : -delta, o);
            break;
        }
    case cmdIx!"mset":
        {
            if (args.length == 0 || args.length % 2 != 0)
            {
                arityErr(o, "mset");
                break;
            }
            for (size_t i = 0; i < args.length; i += 2)
            {
                ks.setStr(args[i].str, args[i + 1].str);
                notifyKeyspaceEvent(NClass.str, "set", args[i].str);
            }
            repSimple(o, "OK");
            break;
        }
    case cmdIx!"msetex":
        {
            // MSETEX numkeys k v [k v ...] [NX|XX]
            //        [EX s|PX ms|EXAT ts|PXAT ts|KEEPTTL]
            if (args.length < 3)
            {
                arityErr(o, "msetex");
                break;
            }
            long numkeys;
            if (!parseLong(args[0].str, numkeys) || numkeys < 1 || numkeys > int.max)
            {
                repError(o, "ERR invalid numkeys value");
                break;
            }
            auto pairsEnd = 1 + cast(size_t) numkeys * 2;
            if (pairsEnd > args.length)
            {
                repError(o, "ERR wrong number of key-value pairs");
                break;
            }
            long absExpire = -1; // resolved absolute ms; -1 = none given
            bool nx, xx, keepttl, badSyntax, badExpire, badInt, expireGiven;
            size_t i = pairsEnd;
            while (i < args.length)
            {
                auto opt = args[i].str;
                if (eqICKeyword(opt, "NX"))
                {
                    nx = true;
                    i++;
                }
                else if (eqICKeyword(opt, "XX"))
                {
                    xx = true;
                    i++;
                }
                else if (eqICKeyword(opt, "KEEPTTL"))
                {
                    keepttl = true;
                    i++;
                }
                else if (eqICKeyword(opt, "EX") || eqICKeyword(opt, "PX")
                        || eqICKeyword(opt, "EXAT") || eqICKeyword(opt, "PXAT"))
                {
                    if (expireGiven || i + 1 >= args.length)
                    {
                        badSyntax = true;
                        break;
                    }
                    long v;
                    if (!parseLong(args[i + 1].str, v))
                    {
                        badInt = true;
                        break;
                    }
                    expireGiven = true;
                    bool isRel = opt.length == 2;
                    bool isSec = eqICKeyword(opt, "EX") || eqICKeyword(opt, "EXAT");
                    // MSETEX rejects a non-positive time for every option, incl.
                    // absolute EXAT/PXAT (unlike SET, which allows a past EXAT)
                    if (v <= 0 || !resolveExpireMs(v, isSec, isRel, absExpire))
                    {
                        badExpire = true;
                        break;
                    }
                    i += 2;
                }
                else
                {
                    badSyntax = true;
                    break;
                }
            }
            if (badInt)
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            if (badExpire)
            {
                repError(o, "ERR invalid expire time in 'msetex' command");
                break;
            }
            if (badSyntax || (nx && xx) || (keepttl && expireGiven))
            {
                repError(o, "ERR syntax error");
                break;
            }
            if (nx || xx) // all-or-nothing key-level conditions
            {
                bool blocked = false;
                for (size_t j = 1; j < pairsEnd; j += 2)
                {
                    auto existing = ks.lookup(args[j].str);
                    if ((nx && existing !is null) || (xx && existing is null))
                    {
                        blocked = true;
                        break;
                    }
                }
                if (blocked)
                {
                    repInt(o, 0);
                    break;
                }
            }
            for (size_t j = 1; j < pairsEnd; j += 2)
            {
                auto existing = ks.lookup(args[j].str);
                immutable ulong oldTtl = existing !is null ? existing.expireAtMs : 0;
                ulong kept = keepttl ? oldTtl : 0;
                ks.setStr(args[j].str, args[j + 1].str);
                auto obj = ks.lookup(args[j].str);
                ulong newTtl = 0;
                if (absExpire >= 0)
                    newTtl = absExpire == 0 ? 1 : cast(ulong) absExpire;
                else if (keepttl)
                    newTtl = kept;
                if (newTtl != 0)
                    ks.retimeExpire(args[j].str, 0, newTtl); // (setStr has seen to the old one)
                obj.expireAtMs = newTtl;
                notifyKeyspaceEvent(NClass.str, "set", args[j].str);
                if (expireGiven)
                    notifyKeyspaceEvent(NClass.generic, "expire", args[j].str);
            }
            if (expireGiven)
            {
                // propagate the ABSOLUTE deadline (PXAT): a relative EX
                // replayed later would compute a different expiry (Valkey
                // rewrites MSETEX the same way)
                propagationOverride.clear();
                repArrayHeader(propagationOverride,
                        1 + pairsEnd + (nx || xx ? 1 : 0) + 2);
                repBulk(propagationOverride, "MSETEX");
                foreach (j; 0 .. pairsEnd)
                    repBulk(propagationOverride, args[j].str);
                if (nx)
                    repBulk(propagationOverride, "NX");
                else if (xx)
                    repBulk(propagationOverride, "XX");
                repBulk(propagationOverride, "PXAT");
                repBulkNum(propagationOverride, absExpire);
            }
            repInt(o, 1);
            break;
        }
    case cmdIx!"mget":
        {
            if (args.length == 0)
            {
                arityErr(o, "mget");
                break;
            }
            repArrayHeader(o, args.length);
            foreach (ref a; args)
            {
                auto obj = ks.look(a.str);
                if (obj !is null && obj.type == ObjType.str)
                    repStrVal(o, obj.str);
                else
                    repNullBulk(o); // missing or wrong type both read as nil
            }
            break;
        }

        // --- lists ---
    case cmdIx!"lpush":
    case cmdIx!"rpush":
        {
            if (args.length < 2)
            {
                arityErr(o, letter(0) == 'L' ? "lpush" : "rpush");
                break;
            }
            bool wrong;
            auto obj = ks.getOrCreate(args[0].str, ObjType.list, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            foreach (ref a; args[1 .. $])
            {
                if (letter(0) == 'L')
                    obj.list.pushFront(a.str);
                else
                    obj.list.pushBack(a.str);
            }
            notifyKeyspaceEvent(NClass.list, letter(0) == 'L' ? "lpush" : "rpush", args[0].str);
            listGrew(args[0].str);
            repInt(o, cast(long) obj.list.length);
            break;
        }
    case cmdIx!"lpop":
    case cmdIx!"rpop":
        {
            listPop(ks, args, letter(0) == 'L', o);
            break;
        }
    case cmdIx!"llen":
        {
            if (args.length != 1)
            {
                arityErr(o, "llen");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.list, wrong);
            if (wrong)
                repWrongType(o);
            else
                repInt(o, obj is null ? 0 : cast(long) obj.list.length);
            break;
        }
    case cmdIx!"qbytes":
        {
            // dreads-native: a list's live byte size, O(1) (the packed segment
            // tracks it). LLEN answers "how many"; a byte-bounded queue needs
            // "how big", and summing the elements would be O(n) per publish.
            // Separate from qstats so the dashboard's reply shape is untouched.
            // With a bound: of AMQP messages the bodies alone (all of it when that is within the bound).
            long enough = long.max;
            if (args.length == 2 && !parseLong(args[1].str, enough) || args.length < 1 || args.length > 2)
            {
                arityErr(o, "qbytes");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.list, wrong);
            if (wrong)
                repWrongType(o);
            else if (obj is null || obj.list.usedBytes <= enough)
                repInt(o, obj is null ? 0 : cast(long) obj.list.usedBytes);
            else
            {
                import dreads.amqp : bodyBytes;

                repInt(o, bodyBytes(obj.list));
            }
            break;
        }
    case cmdIx!"qstats":
        {
            // dreads-native: per-queue counters for a list — total items ever
            // enqueued/dequeued (push/pop) + current depth. Feeds the dashboard's
            // real incoming/deliver rates (and, later, an AMQP frontend).
            if (args.length != 1)
            {
                arityErr(o, "qstats");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.list, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            repMapHeader(o, 3);
            repBulk(o, "enqueued");
            repInt(o, obj is null ? 0 : cast(long) obj.list.enqueued);
            repBulk(o, "dequeued");
            repInt(o, obj is null ? 0 : cast(long) obj.list.dequeued);
            repBulk(o, "depth");
            repInt(o, obj is null ? 0 : cast(long) obj.list.length);
            break;
        }
    case cmdIx!"lrange":
        {
            if (args.length != 3)
            {
                arityErr(o, "lrange");
                break;
            }
            long start, stop;
            if (!parseLong(args[1].str, start) || !parseLong(args[2].str, stop))
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.list, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            auto len = obj is null ? 0 : cast(long) obj.list.length;
            normalizeRange(start, stop, len);
            if (start > stop)
            {
                repArrayHeader(o, 0);
                break;
            }
            repArrayHeader(o, cast(size_t)(stop - start + 1));
            obj.list.walkRange(start, cast(size_t)(stop - start + 1), (v) {
                repBulk(o, v);
                return 0;
            });
            break;
        }
    case cmdIx!"lindex":
        {
            if (args.length != 2)
            {
                arityErr(o, "lindex");
                break;
            }
            long idx;
            if (!parseLong(args[1].str, idx))
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.list, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            bool ok;
            auto v = obj is null ? null : obj.list.at(idx, ok);
            if (ok)
                repBulk(o, v);
            else
                repNullBulk(o);
            break;
        }
    case cmdIx!"lset":
        {
            if (args.length != 3)
            {
                arityErr(o, "lset");
                break;
            }
            long idx;
            if (!parseLong(args[1].str, idx))
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.list, wrong);
            if (wrong)
                repWrongType(o);
            else if (obj is null)
                repError(o, "ERR no such key");
            else if (obj.list.setAt(idx, args[2].str))
            {
                notifyKeyspaceEvent(NClass.list, "lset", args[0].str);
                repSimple(o, "OK");
            }
            else
                repError(o, "ERR index out of range");
            break;
        }
    case cmdIx!"lrem":
        {
            if (args.length != 3)
            {
                arityErr(o, "lrem");
                break;
            }
            long rcount;
            if (!parseLong(args[1].str, rcount))
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.list, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj is null)
            {
                repInt(o, 0);
                break;
            }
            auto removed = obj.list.remove(rcount, args[2].str);
            if (removed > 0)
                notifyKeyspaceEvent(NClass.list, "lrem", args[0].str);
            ks.delIfEmpty(args[0].str, obj);
            repInt(o, removed);
            break;
        }

        // --- hashes ---
    case cmdIx!"hset":
        {
            if (args.length < 3 || (args.length - 1) % 2 != 0)
            {
                arityErr(o, "hset");
                break;
            }
            bool wrong;
            auto obj = ks.getOrCreate(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            long added = 0;
            for (size_t i = 1; i < args.length; i += 2)
                added += obj.hash.set(args[i].str, StrVal.of(args[i + 1].str)) ? 1 : 0;
            notifyKeyspaceEvent(NClass.hash, "hset", args[0].str);
            repInt(o, added);
            break;
        }
    case cmdIx!"hget":
        {
            if (args.length != 2)
            {
                arityErr(o, "hget");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            auto f = obj is null ? null : obj.hash.get(args[1].str);
            if (f is null)
                repNullBulk(o);
            else
                repStrVal(o, *f);
            break;
        }
    case cmdIx!"hmget":
        {
            if (args.length < 2)
            {
                arityErr(o, "hmget");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            repArrayHeader(o, args.length - 1);
            foreach (ref a; args[1 .. $])
            {
                auto f = obj is null ? null : obj.hash.get(a.str);
                if (f is null)
                    repNullBulk(o);
                else
                    repStrVal(o, *f);
            }
            break;
        }
    case cmdIx!"hdel":
        {
            if (args.length < 2)
            {
                arityErr(o, "hdel");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj is null)
            {
                repInt(o, 0);
                break;
            }
            long n = 0;
            foreach (ref a; args[1 .. $])
                n += obj.hash.del(a.str) ? 1 : 0;
            if (n > 0)
                notifyKeyspaceEvent(NClass.hash, "hdel", args[0].str);
            ks.delIfEmpty(args[0].str, obj);
            repInt(o, n);
            break;
        }
    case cmdIx!"hgetdel":
        {
            // HGETDEL key FIELDS numfields field [field ...] — reply the
            // values (nulls for misses) and delete those fields
            if (args.length < 4)
            {
                arityErr(o, "hgetdel");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            const(RVal)[] fields;
            if (!hashFields(args[1 .. $], fields, o))
                break;
            long deleted = 0;
            repArrayHeader(o, fields.length);
            foreach (ref a; fields)
            {
                auto f = obj is null ? null : obj.hash.get(a.str);
                if (f is null)
                {
                    repNullBulk(o);
                    continue;
                }
                repStrVal(o, *f);
                if (obj.hash.del(a.str))
                    deleted++;
            }
            gWriteNoOp = deleted == 0;
            if (deleted > 0)
            {
                notifyKeyspaceEvent(NClass.hash, "hdel", args[0].str);
                ks.delIfEmpty(args[0].str, obj);
            }
            break;
        }
    case cmdIx!"hexpire":
    case cmdIx!"hpexpire":
    case cmdIx!"hexpireat":
    case cmdIx!"hpexpireat":
        {
            // H*EXPIRE key ttl [NX|XX|GT|LT] FIELDS numfields field [field ...]
            immutable lname = name.length == 7 ? "hexpire" : name.length == 8
                ? "hpexpire" : name.length == 9 ? "hexpireat" : "hpexpireat";
            immutable isSec = name[1] == 'E'; // HEXPIRE/HEXPIREAT are seconds
            immutable isRel = name.length <= 8; // HEXPIRE/HPEXPIRE are relative
            if (args.length < 5)
            {
                arityErr(o, lname);
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            long ttlv, absMs;
            if (!parseLong(args[1].str, ttlv))
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            HashOpts opt;
            if (!hashTime(ttlv, isSec, isRel, lname, absMs, o) || !hashOpts(HashForm.expire, lname, args[2 .. $], opt, o))
                break;
            auto fields = opt.fields;
            immutable now = detNow();
            immutable bool pastTime = absMs <= cast(long) now;
            immutable ulong newAt = absMs <= 0 ? 1 : cast(ulong) absMs;
            Vector!size_t affected; // fields set (HPEXPIREAT) or deleted (HDEL) — for propagation
            repArrayHeader(o, fields.length);
            // import mode pauses the delete: a past field TTL is stored, not reaped
            immutable bool effPast = pastTime && !gImportMode && !tLogTellsFields;
            foreach (idx, ref a; fields)
            {
                auto exist = obj is null ? null : obj.hash.get(a.str);
                if (exist is null)
                {
                    repInt(o, -2); // no such field / key
                    continue;
                }
                // NX/XX/GT/LT are checked FIRST, even for a past deadline: a failed
                // condition means "don't touch" (0), never delete. No TTL = +inf.
                immutable ulong cur = obj.hash.getFieldTTL(a.str);
                if ((opt.nx && cur != 0) || (opt.xx && cur == 0)
                    || (opt.gt && (cur == 0 || newAt <= cur))
                    || (opt.lt && cur != 0 && newAt >= cur))
                {
                    repInt(o, 0); // condition not met
                    continue;
                }
                if (effPast)
                {
                    obj.hash.del(a.str); // past deadline: delete the field now
                    affected.put(idx);
                    gExpiredFields++;
                    repInt(o, 2);
                }
                else
                {
                    obj.hash.setFieldTTL(a.str, newAt);
                    affected.put(idx);
                    repInt(o, 1);
                }
            }
            gWriteNoOp = affected.length == 0;
            if (affected.length > 0)
            {
                propagationOverride.clear();
                if (effPast)
                {
                    // canonical: HDEL key field... (replicas delete the expired fields)
                    notifyKeyspaceEvent(NClass.hash, "hexpired", args[0].str);
                    repArrayHeader(propagationOverride, 2 + affected.length);
                    repBulk(propagationOverride, "HDEL");
                    repBulk(propagationOverride, args[0].str);
                    foreach (ai; affected[])
                        repBulk(propagationOverride, fields[ai].str);
                }
                else
                {
                    // canonical: HPEXPIREAT key absMs FIELDS n field... (absolute, deterministic)
                    notifyKeyspaceEvent(NClass.hash, "hexpire", args[0].str);
                    repArrayHeader(propagationOverride, 5 + affected.length);
                    repBulk(propagationOverride, "HPEXPIREAT");
                    repBulk(propagationOverride, args[0].str);
                    repBulkNum(propagationOverride, newAt);
                    repBulk(propagationOverride, "FIELDS");
                    repBulkNum(propagationOverride, affected.length);
                    foreach (ai; affected[])
                        repBulk(propagationOverride, fields[ai].str);
                }
                if (obj.hash.length == 0)
                    ks.delIfEmpty(args[0].str, obj);
                else
                    ks.retimeSubExpire(args[0].str, ObjType.hash, obj.hash.minFieldTTL());
            }
            break;
        }
    case cmdIx!"httl":
    case cmdIx!"hpttl":
    case cmdIx!"hexpiretime":
    case cmdIx!"hpexpiretime":
        {
            // H* key FIELDS numfields field... — remaining TTL / absolute expiry per field
            immutable lname = name.length == 4 ? "httl" : name.length == 5
                ? "hpttl" : name.length == 11 ? "hexpiretime" : "hpexpiretime";
            immutable isSec = name[1] != 'P'; // HTTL/HEXPIRETIME are seconds
            immutable bool relative = name.length <= 5; // HTTL/HPTTL are relative
            if (args.length < 4)
            {
                arityErr(o, lname);
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            const(RVal)[] fields;
            if (!hashFields(args[1 .. $], fields, o))
                break;
            immutable now = detNow();
            repArrayHeader(o, fields.length);
            foreach (ref a; fields)
            {
                auto exist = obj is null ? null : obj.hash.get(a.str);
                if (exist is null)
                {
                    repInt(o, -2); // no such field / key
                    continue;
                }
                immutable ulong at = obj.hash.getFieldTTL(a.str);
                if (at == 0)
                {
                    repInt(o, -1); // field exists, no TTL
                    continue;
                }
                long result = relative ? cast(long)(at - now) : cast(long) at;
                if (result < 0)
                    result = 0;
                repInt(o, isSec ? (result + 500) / 1000 : result);
            }
            break;
        }
    case cmdIx!"hpersist":
        {
            // HPERSIST key FIELDS numfields field...
            if (args.length < 4)
            {
                arityErr(o, "hpersist");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            const(RVal)[] fields;
            if (!hashFields(args[1 .. $], fields, o))
                break;
            Vector!size_t affected;
            repArrayHeader(o, fields.length);
            foreach (idx, ref a; fields)
            {
                auto exist = obj is null ? null : obj.hash.get(a.str);
                if (exist is null)
                {
                    repInt(o, -2); // no such field / key
                    continue;
                }
                if (obj.hash.clearFieldTTL(a.str))
                {
                    affected.put(idx);
                    repInt(o, 1); // TTL removed
                }
                else
                    repInt(o, -1); // field exists, had no TTL
            }
            gWriteNoOp = affected.length == 0;
            if (affected.length > 0)
            {
                notifyKeyspaceEvent(NClass.hash, "hpersist", args[0].str);
                ks.retimeSubExpire(args[0].str, ObjType.hash, obj.hash.minFieldTTL());
                propagationOverride.clear();
                repArrayHeader(propagationOverride, 4 + affected.length);
                repBulk(propagationOverride, "HPERSIST");
                repBulk(propagationOverride, args[0].str);
                repBulk(propagationOverride, "FIELDS");
                repBulkNum(propagationOverride, affected.length);
                foreach (ai; affected[])
                    repBulk(propagationOverride, fields[ai].str);
            }
            break;
        }
    case cmdIx!"hgetex":
        {
            // HGETEX key [EX s|PX ms|EXAT ts|PXAT ts|PERSIST] FIELDS numfields field...
            if (args.length < 4)
            {
                arityErr(o, "hgetex");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            HashOpts opt;
            if (!hashOpts(HashForm.getex, "hgetex", args[1 .. $], opt, o))
                break;
            immutable op = opt.hasTtl ? 1 : opt.persist ? 2 : 0;
            immutable absMs = opt.absMs;
            auto fields = opt.fields;
            immutable now = detNow();
            // import mode pauses the delete (a past field TTL is stored, not reaped)
            immutable bool pastTime = op == 1 && absMs <= cast(long) now && !gImportMode && !tLogTellsFields;
            immutable ulong newAt = (op == 1 && absMs > 0) ? cast(ulong) absMs : 1;
            // reply: the field values (HMGET-shaped), reaped fields already gone
            repArrayHeader(o, fields.length);
            foreach (ref a; fields)
            {
                auto f = obj is null ? null : obj.hash.get(a.str);
                if (f is null)
                    repNullBulk(o);
                else
                    repStrVal(o, *f);
            }
            if (op != 0 && obj !is null)
            {
                Vector!size_t affected;
                foreach (idx, ref a; fields)
                {
                    if (obj.hash.get(a.str) is null)
                        continue;
                    if (op == 2)
                    {
                        if (obj.hash.clearFieldTTL(a.str))
                            affected.put(idx);
                    }
                    else if (pastTime)
                    {
                        obj.hash.del(a.str);
                        affected.put(idx);
                        gExpiredFields++;
                    }
                    else
                    {
                        obj.hash.setFieldTTL(a.str, newAt);
                        affected.put(idx);
                    }
                }
                if (affected.length > 0)
                {
                    propagationOverride.clear();
                    if (op == 2)
                    {
                        notifyKeyspaceEvent(NClass.hash, "hpersist", args[0].str);
                        repArrayHeader(propagationOverride, 4 + affected.length);
                        repBulk(propagationOverride, "HPERSIST");
                        repBulk(propagationOverride, args[0].str);
                        repBulk(propagationOverride, "FIELDS");
                        repBulkNum(propagationOverride, affected.length);
                        foreach (ai; affected[])
                            repBulk(propagationOverride, fields[ai].str);
                    }
                    else if (pastTime)
                    {
                        notifyKeyspaceEvent(NClass.hash, "hexpired", args[0].str);
                        repArrayHeader(propagationOverride, 2 + affected.length);
                        repBulk(propagationOverride, "HDEL");
                        repBulk(propagationOverride, args[0].str);
                        foreach (ai; affected[])
                            repBulk(propagationOverride, fields[ai].str);
                    }
                    else
                    {
                        notifyKeyspaceEvent(NClass.hash, "hexpire", args[0].str);
                        repArrayHeader(propagationOverride, 5 + affected.length);
                        repBulk(propagationOverride, "HPEXPIREAT");
                        repBulk(propagationOverride, args[0].str);
                        repBulkNum(propagationOverride, newAt);
                        repBulk(propagationOverride, "FIELDS");
                        repBulkNum(propagationOverride, affected.length);
                        foreach (ai; affected[])
                            repBulk(propagationOverride, fields[ai].str);
                    }
                    if (obj.hash.length == 0)
                        ks.delIfEmpty(args[0].str, obj);
                    else
                        ks.retimeSubExpire(args[0].str, ObjType.hash, obj.hash.minFieldTTL());
                }
            }
            break;
        }
    case cmdIx!"hsetex":
        {
            // HSETEX key [FNX|FXX] [EX s|PX ms|EXAT ts|PXAT ts|KEEPTTL] FIELDS n field value...
            if (args.length < 5)
            {
                arityErr(o, "hsetex");
                break;
            }
            HashOpts opt;
            if (!hashOpts(HashForm.setex, "hsetex", args[1 .. $], opt, o))
                break;
            auto pairs = opt.fields;
            immutable now = detNow();
            immutable pastTime = opt.hasTtl && opt.absMs <= cast(long) now && !gImportMode && !tLogTellsFields;
            immutable absMs = opt.absMs <= 0 ? 1 : cast(ulong) opt.absMs;
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            // NX (key must not exist) / XX (key must exist) — key-level condition
            if ((opt.nx && obj !is null) || (opt.xx && obj is null))
            {
                repInt(o, 0);
                break;
            }
            // FNX (no field may exist) / FXX (all fields must exist) — all-or-nothing
            if (opt.fnx || opt.fxx)
            {
                bool condFail = false;
                for (size_t i = 0; i < pairs.length; i += 2)
                {
                    immutable exists = obj !is null && obj.hash.get(pairs[i].str) !is null;
                    if ((opt.fnx && exists) || (opt.fxx && !exists))
                    {
                        condFail = true;
                        break;
                    }
                }
                if (condFail)
                {
                    repInt(o, 0);
                    break;
                }
            }
            if (obj is null)
            {
                bool w2;
                obj = ks.getOrCreate(args[0].str, ObjType.hash, w2);
            }
            // apply value + TTL to each field
            for (size_t i = 0; i < pairs.length; i += 2)
            {
                auto f = pairs[i].str;
                immutable ulong saved = opt.keepTtl ? obj.hash.getFieldTTL(f) : 0;
                obj.hash.set(f, StrVal.of(pairs[i + 1].str)); // set() clears any field TTL
                if (opt.keepTtl)
                {
                    if (saved != 0)
                        obj.hash.setFieldTTL(f, saved);
                }
                else if (opt.hasTtl)
                {
                    if (pastTime)
                    {
                        obj.hash.del(f); // past deadline: field set then immediately expired
                        gExpiredFields++;
                    }
                    else
                        obj.hash.setFieldTTL(f, absMs);
                }
            }
            notifyKeyspaceEvent(NClass.hash, "hset", args[0].str);
            // propagate deterministically: HSET values + HPEXPIREAT per TTL'd field
            propagationOverride.clear();
            if (pastTime)
            {
                // fields were set with a (past) TTL then immediately expired:
                // hset -> hexpire -> hexpired -> del, matching Valkey's sequence
                notifyKeyspaceEvent(NClass.hash, "hexpire", args[0].str);
                notifyKeyspaceEvent(NClass.hash, "hexpired", args[0].str);
                repArrayHeader(propagationOverride, 2 + pairs.length / 2);
                repBulk(propagationOverride, "HDEL");
                repBulk(propagationOverride, args[0].str);
                for (size_t i = 0; i < pairs.length; i += 2)
                    repBulk(propagationOverride, pairs[i].str);
            }
            else
            {
                repArrayHeader(propagationOverride, 2 + pairs.length);
                repBulk(propagationOverride, "HSET");
                repBulk(propagationOverride, args[0].str);
                for (size_t i = 0; i < pairs.length; i += 2)
                {
                    repBulk(propagationOverride, pairs[i].str);
                    repBulk(propagationOverride, pairs[i + 1].str);
                }
                for (size_t i = 0; i < pairs.length; i += 2)
                {
                    immutable ttl = obj.hash.getFieldTTL(pairs[i].str);
                    if (ttl == 0)
                        continue;
                    repArrayHeader(propagationOverride, 6);
                    repBulk(propagationOverride, "HPEXPIREAT");
                    repBulk(propagationOverride, args[0].str);
                    repBulkNum(propagationOverride, ttl);
                    repBulk(propagationOverride, "FIELDS");
                    repBulk(propagationOverride, "1");
                    repBulk(propagationOverride, pairs[i].str);
                }
                if (opt.hasTtl || opt.keepTtl)
                    notifyKeyspaceEvent(NClass.hash, "hexpire", args[0].str);
            }
            if (obj.hash.length == 0)
                ks.delIfEmpty(args[0].str, obj);
            else
                ks.retimeSubExpire(args[0].str, ObjType.hash, obj.hash.minFieldTTL());
            repInt(o, 1);
            break;
        }
    case cmdIx!"hlen":
        {
            if (args.length != 1)
            {
                arityErr(o, "hlen");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
                repWrongType(o);
            else
                repInt(o, obj is null ? 0 : cast(long) obj.hash.length);
            break;
        }
    case cmdIx!"hexists":
        {
            if (args.length != 2)
            {
                arityErr(o, "hexists");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
                repWrongType(o);
            else
                repInt(o, obj !is null && obj.hash.exists(args[1].str) ? 1 : 0);
            break;
        }
    case cmdIx!"hkeys":
    case cmdIx!"hvals":
    case cmdIx!"hgetall":
        {
            if (args.length != 1)
            {
                arityErr(o, letter(1) == 'K' ? "hkeys" : (letter(1) == 'V' ? "hvals" : "hgetall"));
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            auto len = obj is null ? 0 : obj.hash.length;
            bool wantKeys = letter(1) == 'K' || letter(1) == 'G';
            bool wantVals = letter(1) == 'V' || letter(1) == 'G';
            if (wantKeys && wantVals)
            {
                // HGETALL is a map in RESP3 (%N), a flat array in RESP2 — the
                // reply oracle owns that distinction. Lazy: stream the pairs
                // straight from the hash, no materialized tree (zero alloc,
                // ~1x direct emit).
                import dreads.respvariant : lazyMap;

                lazyMap(o, gRespProto, len, (ref oo, p) {
                    if (obj !is null)
                        foreach (k, ref v; obj.hash)
                        {
                            repBulk(oo, k);
                            repStrVal(oo, v);
                        }
                });
            }
            else
            {
                repArrayHeader(o, len);
                if (obj !is null)
                {
                    foreach (k, ref v; obj.hash)
                    {
                        if (wantKeys)
                            repBulk(o, k);
                        if (wantVals)
                            repStrVal(o, v);
                    }
                }
            }
            break;
        }
    case cmdIx!"hincrby":
        {
            if (args.length != 3)
            {
                arityErr(o, "hincrby");
                break;
            }
            long delta;
            if (!parseLong(args[2].str, delta))
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            bool wrong;
            auto obj = ks.getOrCreate(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            long cur = 0;
            auto f = obj.hash.get(args[1].str);
            if (f !is null && !f.asInt(cur)) // int-encoded field: native
            {
                char[24] sb = void;
                if (!canonicalInt(f.bytes(sb), cur))
                {
                    repError(o, "ERR hash value is not an integer");
                    break;
                }
            }
            bool ovf;
            auto nv = adds(cur, delta, ovf);
            if (ovf)
            {
                repError(o, "ERR increment or decrement would overflow");
                break;
            }
            if (f is null)
                obj.hash.set(args[1].str, StrVal.ofInt(nv));
            else // where it is, and it keeps its deadline
            {
                f.free();
                *f = StrVal.ofInt(nv);
            }
            notifyKeyspaceEvent(NClass.hash, "hincrby", args[0].str);
            repInt(o, nv);
            if (f !is null && obj.hash.hasFieldTTL)
            {
                // (a log that has no deadline after it is from a version that took it away: so it is read)
                immutable at = obj.hash.getFieldTTL(args[1].str);
                if (at == 0)
                    break;
                if (tLogLoads)
                {
                    obj.hash.clearFieldTTL(args[1].str);
                    break;
                }
                propagationOverride.clear();
                repArrayHeader(propagationOverride, 4);
                repBulk(propagationOverride, "HINCRBY");
                foreach (ref x; args)
                    repBulk(propagationOverride, x.str);
                fieldTimeToLog(args[0].str, args[1].str, at);
            }
            break;
        }

        // --- sets ---
    case cmdIx!"sadd":
        {
            if (args.length < 2)
            {
                arityErr(o, "sadd");
                break;
            }
            bool wrong;
            auto obj = ks.getOrCreate(args[0].str, ObjType.set, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            long n = 0;
            foreach (ref a; args[1 .. $])
                n += obj.set.set(a.str, Unit()) ? 1 : 0;
            if (n > 0)
                notifyKeyspaceEvent(NClass.set, "sadd", args[0].str);
            repInt(o, n);
            break;
        }
    case cmdIx!"srem":
        {
            if (args.length < 2)
            {
                arityErr(o, "srem");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.set, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj is null)
            {
                repInt(o, 0);
                break;
            }
            long n = 0;
            foreach (ref a; args[1 .. $])
                n += obj.set.del(a.str) ? 1 : 0;
            if (n > 0)
                notifyKeyspaceEvent(NClass.set, "srem", args[0].str);
            ks.delIfEmpty(args[0].str, obj);
            repInt(o, n);
            break;
        }
    case cmdIx!"sismember":
        {
            if (args.length != 2)
            {
                arityErr(o, "sismember");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.set, wrong);
            if (wrong)
                repWrongType(o);
            else
                repInt(o, obj !is null && obj.set.exists(args[1].str) ? 1 : 0);
            break;
        }
    case cmdIx!"scard":
        {
            if (args.length != 1)
            {
                arityErr(o, "scard");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.set, wrong);
            if (wrong)
                repWrongType(o);
            else
                repInt(o, obj is null ? 0 : cast(long) obj.set.length);
            break;
        }
    case cmdIx!"smembers":
        {
            if (args.length != 1)
            {
                arityErr(o, "smembers");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.set, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            repSetHeader(o, obj is null ? 0 : obj.set.length); // ~N in RESP3
            if (obj !is null)
            {
                foreach (m, ref u; obj.set)
                    repBulk(o, m);
            }
            break;
        }
    case cmdIx!"sinter":
    case cmdIx!"sdiff":
        {
            setCombine(ks, args, letter(1) == 'I', o, arena);
            break;
        }
    case cmdIx!"sunion":
        {
            setUnion(ks, args, o);
            break;
        }

        // --- sorted sets ---
    case cmdIx!"zadd":
        {
            import core.stdc.math : isnan;

            if (args.length < 3)
            {
                arityErr(o, "zadd");
                break;
            }
            // leading flags: [NX|XX] [GT|LT] [CH] [INCR], then score/member pairs
            bool nx, xx, gt, lt, ch, incr;
            size_t i = 1;
            for (; i < args.length; i++)
            {
                auto f = args[i].str;
                if (eqICKeyword(f, "NX"))
                    nx = true;
                else if (eqICKeyword(f, "XX"))
                    xx = true;
                else if (eqICKeyword(f, "GT"))
                    gt = true;
                else if (eqICKeyword(f, "LT"))
                    lt = true;
                else if (eqICKeyword(f, "CH"))
                    ch = true;
                else if (eqICKeyword(f, "INCR"))
                    incr = true;
                else
                    break;
            }
            if (nx && xx)
            {
                repError(o, "ERR XX and NX options at the same time are not compatible");
                break;
            }
            if ((gt && lt) || (nx && (gt || lt)))
            {
                repError(o, "ERR GT, LT, and/or NX options at the same time are not compatible");
                break;
            }
            auto pairs = args[i .. $];
            if (pairs.length == 0)
            {
                arityErr(o, "zadd");
                break;
            }
            if (pairs.length % 2 != 0) // dangling score without a member
            {
                repError(o, "ERR syntax error");
                break;
            }
            if (incr && pairs.length != 2)
            {
                repError(o, "ERR INCR option supports a single increment-element pair");
                break;
            }
            // validate every score before touching the keyspace
            for (size_t j = 0; j < pairs.length; j += 2)
            {
                double score;
                if (!parseDouble(pairs[j].str, score))
                {
                    repError(o, "ERR value is not a valid float");
                    return true;
                }
            }
            bool wrong;
            RObj* obj;
            if (xx) // XX never creates the key
            {
                obj = ks.lookupTyped(args[0].str, ObjType.zset, wrong);
                if (wrong)
                {
                    repWrongType(o);
                    break;
                }
                if (obj is null)
                {
                    gWriteNoOp = true;
                    if (incr)
                        repNullBulk(o);
                    else
                        repInt(o, 0);
                    break;
                }
            }
            else
            {
                obj = ks.getOrCreate(args[0].str, ObjType.zset, wrong);
                if (wrong)
                {
                    repWrongType(o);
                    break;
                }
            }
            long added = 0, changed = 0;
            bool incrReplied = false;
            for (size_t j = 0; j < pairs.length; j += 2)
            {
                double score;
                cast(void) parseDouble(pairs[j].str, score);
                auto member = pairs[j + 1].str;
                double cur;
                bool exists = obj.zset.score(member, cur);
                if ((nx && exists) || (xx && !exists))
                {
                    if (incr)
                    {
                        repNullBulk(o);
                        incrReplied = true;
                    }
                    continue;
                }
                double newScore = (incr && exists) ? cur + score : score;
                if (incr && exists && isnan(newScore))
                {
                    repError(o, "ERR resulting score is not a number (NaN)");
                    return true;
                }
                // GT/LT gate updates only (they never block a brand-new member)
                if (exists && ((gt && newScore <= cur) || (lt && newScore >= cur)))
                {
                    if (incr)
                    {
                        repNullBulk(o);
                        incrReplied = true;
                    }
                    continue;
                }
                if (!exists || newScore != cur)
                {
                    obj.zset.add(newScore, member);
                    if (!exists)
                        added++;
                    changed++;
                }
                if (incr)
                {
                    repDouble(o, newScore);
                    incrReplied = true;
                }
            }
            gWriteNoOp = changed == 0; // (an added one counts as changed)
            if (added || changed)
                notifyKeyspaceEvent(NClass.zset, incr ? "zincr" : "zadd", args[0].str);
            // XX may have created no members; drop an empty key it produced
            if (!xx)
                ks.delIfEmpty(args[0].str, obj);
            if (incr)
            {
                if (!incrReplied)
                    repNullBulk(o);
            }
            else
                repInt(o, ch ? changed : added);
            break;
        }
    case cmdIx!"zrem":
        {
            if (args.length < 2)
            {
                arityErr(o, "zrem");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.zset, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj is null)
            {
                repInt(o, 0);
                break;
            }
            long n = 0;
            foreach (ref a; args[1 .. $])
                n += obj.zset.remove(a.str) ? 1 : 0;
            if (n > 0)
                notifyKeyspaceEvent(NClass.zset, "zrem", args[0].str);
            ks.delIfEmpty(args[0].str, obj);
            repInt(o, n);
            break;
        }
    case cmdIx!"zscore":
        {
            if (args.length != 2)
            {
                arityErr(o, "zscore");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.zset, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            double s;
            if (obj !is null && obj.zset.score(args[1].str, s))
                repDouble(o, s);
            else
                repNullBulk(o);
            break;
        }
    case cmdIx!"zincrby":
        {
            if (args.length != 3)
            {
                arityErr(o, "zincrby");
                break;
            }
            double delta;
            if (!parseDouble(args[1].str, delta))
            {
                repError(o, "ERR value is not a valid float");
                break;
            }
            bool wrong;
            auto obj = ks.getOrCreate(args[0].str, ObjType.zset, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            import core.stdc.math : isnan;

            double cur;
            immutable had = obj.zset.score(args[2].str, cur);
            if (!had)
                cur = 0; // absent member starts at 0 (out double leaves NaN in D)
            immutable nv = cur + delta;
            if (isnan(nv)) // inf + -inf
            {
                repError(o, "ERR resulting score is not a number (NaN)");
                ks.delIfEmpty(args[0].str, obj); // drop a key we may have just created
                break;
            }
            gWriteNoOp = had && nv == cur;
            obj.zset.add(nv, args[2].str);
            notifyKeyspaceEvent(NClass.zset, "zincr", args[0].str);
            repDouble(o, nv);
            break;
        }
    case cmdIx!"zcard":
        {
            if (args.length != 1)
            {
                arityErr(o, "zcard");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.zset, wrong);
            if (wrong)
                repWrongType(o);
            else
                repInt(o, obj is null ? 0 : cast(long) obj.zset.length);
            break;
        }
    case cmdIx!"zrank":
    case cmdIx!"zrevrank":
        {
            bool rev = name.length != 5;
            if (args.length < 2 || args.length > 3)
            {
                arityErr(o, rev ? "zrevrank" : "zrank");
                break;
            }
            bool withScore = false;
            if (args.length == 3)
            {
                if (eqICKeyword(args[2].str, "WITHSCORE"))
                    withScore = true;
                else
                {
                    repError(o, "ERR syntax error");
                    break;
                }
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.zset, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            bool ok;
            auto r = obj is null ? 0 : obj.zset.rank(args[1].str, ok);
            if (!ok)
            {
                if (withScore)
                    repNullArray(o); // WITHSCORE not-found is a nil array
                else
                    repNullBulk(o);
                break;
            }
            auto rank = rev ? cast(long)(obj.zset.length - 1 - r) : cast(long) r;
            if (withScore)
            {
                double sc;
                obj.zset.score(args[1].str, sc);
                repArrayHeader(o, 2);
                repInt(o, rank);
                repDouble(o, sc);
            }
            else
                repInt(o, rank);
            break;
        }
    case cmdIx!"zrange":
    case cmdIx!"zrevrange":
        {
            import dreads.zsetops : zrangeGeneric;

            zrangeGeneric(ks, args, o, arena, name.length == 6 ? 0 : 1);
            break;
        }
    case cmdIx!"zrangebyscore":
    case cmdIx!"zrevrangebyscore":
        {
            import dreads.zsetops : zrangeGeneric;

            zrangeGeneric(ks, args, o, arena, name.length == 13 ? 2 : 3);
            break;
        }
    case cmdIx!"zrangebylex":
    case cmdIx!"zrevrangebylex":
        {
            import dreads.zsetops : zrangeGeneric;

            zrangeGeneric(ks, args, o, arena, name.length == 11 ? 4 : 5);
            break;
        }
    case cmdIx!"zrangestore":
        {
            import dreads.zsetops : zrangestore;

            zrangestore(ks, args, o, arena);
            break;
        }
    case cmdIx!"zlexcount":
    case cmdIx!"zremrangebylex":
        {
            import dreads.zsetops : zlexRange;

            zlexRange(ks, args, o, arena, name.length == 14);
            break;
        }
    case cmdIx!"vadd":
        {
            import dreads.vectorsetops : vadd;

            vadd(ks, args, o, arena);
            break;
        }
    case cmdIx!"vsim":
        {
            import dreads.vectorsetops : vsim;

            vsim(ks, args, o, arena);
            break;
        }
    case cmdIx!"vrem":
        {
            import dreads.vectorsetops : vrem;

            if (args.length != 2)
            {
                repError(o, "ERR wrong number of arguments for 'VREM' command");
                break;
            }
            vrem(ks, args, o);
            break;
        }
    case cmdIx!"vcard":
        {
            import dreads.vectorsetops : vcard;

            if (args.length != 1)
            {
                repError(o, "ERR wrong number of arguments for 'VCARD' command");
                break;
            }
            vcard(ks, args, o);
            break;
        }
    case cmdIx!"vdim":
        {
            import dreads.vectorsetops : vdim;

            if (args.length != 1)
            {
                repError(o, "ERR wrong number of arguments for 'VDIM' command");
                break;
            }
            vdim(ks, args, o);
            break;
        }
    case cmdIx!"vemb":
        {
            import dreads.vectorsetops : vemb;

            if (args.length < 2)
            {
                repError(o, "ERR wrong number of arguments for 'VEMB' command");
                break;
            }
            vemb(ks, args, o, arena);
            break;
        }
    case cmdIx!"vinfo":
        {
            import dreads.vectorsetops : vinfo;

            if (args.length != 1)
            {
                repError(o, "ERR wrong number of arguments for 'VINFO' command");
                break;
            }
            vinfo(ks, args, o);
            break;
        }
    case cmdIx!"vlinks":
        {
            import dreads.vectorsetops : vlinks;

            if (args.length < 2)
            {
                repError(o, "ERR wrong number of arguments for 'VLINKS' command");
                break;
            }
            vlinks(ks, args, o);
            break;
        }
    case cmdIx!"vrandmember":
        {
            import dreads.vectorsetops : vrandmember;

            if (args.length < 1)
            {
                repError(o, "ERR wrong number of arguments for 'VRANDMEMBER' command");
                break;
            }
            vrandmember(ks, args, o);
            break;
        }
    case cmdIx!"vrange":
        {
            import dreads.vectorsetops : vrange;

            if (args.length < 3)
            {
                repError(o, "ERR wrong number of arguments for 'VRANGE' command");
                break;
            }
            vrange(ks, args, o, arena);
            break;
        }
    case cmdIx!"vismember":
        {
            import dreads.vectorsetops : vismember;

            if (args.length != 2)
            {
                repError(o, "ERR wrong number of arguments for 'VISMEMBER' command");
                break;
            }
            vismember(ks, args, o);
            break;
        }
    case cmdIx!"vsetattr":
        {
            import dreads.vectorsetops : vsetattr;

            if (args.length != 3)
            {
                repError(o, "ERR wrong number of arguments for 'VSETATTR' command");
                break;
            }
            vsetattr(ks, args, o);
            break;
        }
    case cmdIx!"vgetattr":
        {
            import dreads.vectorsetops : vgetattr;

            if (args.length != 2)
            {
                repError(o, "ERR wrong number of arguments for 'VGETATTR' command");
                break;
            }
            vgetattr(ks, args, o);
            break;
        }
    case cmdIx!"dreads.vinit":
        {
            import dreads.vectorsetops : vinitRaw;

            vinitRaw(ks, args, o);
            break;
        }
    case cmdIx!"dreads.vaddraw":
        {
            import dreads.vectorsetops : vaddRaw;

            vaddRaw(ks, args, o);
            break;
        }
    case cmdIx!"dreads.amqptake":
        {
            import dreads.amqpkept : amqpTake;

            amqpTake(ks, args, o);
            break;
        }
    case cmdIx!"dreads.amqpdone":
        {
            import dreads.amqpkept : amqpDone;

            amqpDone(ks, args, o);
            break;
        }
    case cmdIx!"dreads.amqpback":
        {
            import dreads.amqpkept : amqpBack;

            amqpBack(ks, args, o);
            break;
        }
    case cmdIx!"dreads.vinit2":
        {
            import dreads.vectorsetops : vinit2Raw;

            vinit2Raw(ks, args, o);
            break;
        }
    case cmdIx!"dreads.vnode":
        {
            import dreads.vectorsetops : vnodeRaw;

            vnodeRaw(ks, args, o);
            break;
        }
    case cmdIx!"dreads.vgraph":
        {
            import dreads.vectorsetops : vgraphRaw;

            vgraphRaw(ks, args, o);
            break;
        }
    case cmdIx!"zrandmember":
        {
            import dreads.zsetops : zrandmember;

            zrandmember(ks, args, o, arena);
            break;
        }
    case cmdIx!"zmpop":
        {
            import dreads.zsetops : zmpop;

            zmpop(ks, args, o, arena);
            break;
        }
    case cmdIx!"zunion":
    case cmdIx!"zinter":
    case cmdIx!"zdiff":
        {
            import dreads.zsetops : zsetCombine;

            zsetCombine(ks, args, o, arena, letter(1) == 'U' ? 'U' : (letter(1) == 'I' ? 'I' : 'D'), 0);
            break;
        }
    case cmdIx!"zunionstore":
    case cmdIx!"zinterstore":
    case cmdIx!"zdiffstore":
        {
            import dreads.zsetops : zsetCombine;

            zsetCombine(ks, args, o, arena, letter(1) == 'U' ? 'U' : (letter(1) == 'I' ? 'I' : 'D'), 1);
            break;
        }
    case cmdIx!"zintercard":
        {
            import dreads.zsetops : zsetCombine;

            zsetCombine(ks, args, o, arena, 'I', 2);
            break;
        }

        // --- keyspace extras / server ---
    case cmdIx!"rename":
        {
            if (args.length != 2)
            {
                arityErr(o, "rename");
                break;
            }
            if (ks.rename(args[0].str, args[1].str))
            {
                notifyKeyspaceEvent(NClass.generic, "rename_from", args[0].str);
                notifyKeyspaceEvent(NClass.generic, "rename_to", args[1].str);
                repSimple(o, "OK");
            }
            else
                repError(o, "ERR no such key");
            break;
        }
    case cmdIx!"renamenx":
        {
            if (args.length != 2)
            {
                arityErr(o, "renamenx");
                break;
            }
            if (!ks.exists(args[0].str))
            {
                repError(o, "ERR no such key");
                break;
            }
            if (ks.exists(args[1].str))
            {
                repInt(o, 0);
                break;
            }
            ks.rename(args[0].str, args[1].str);
            notifyKeyspaceEvent(NClass.generic, "rename_from", args[0].str);
            notifyKeyspaceEvent(NClass.generic, "rename_to", args[1].str);
            repInt(o, 1);
            break;
        }
    case cmdIx!"time":
        {
            // (to a script time stands still; the clock commands share is kept by the ms)
            import dreads.stream : nowUs;

            immutable us = gInScript || applyTime ? detNow() * 1000 : nowUs();
            char[24] b = void;
            repArrayHeader(o, 2);
            auto n = snprintf(b.ptr, b.length, "%llu", us / 1_000_000);
            repBulk(o, b[0 .. n]);
            n = snprintf(b.ptr, b.length, "%llu", us % 1_000_000);
            repBulk(o, b[0 .. n]);
            break;
        }
    case cmdIx!"select":
        {
            // the real per-connection db switch happens at the server layer; this
            // path (MULTI replay / apply) only validates the index.
            long n;
            if (args.length == 1 && parseLong(args[0].str, n) && n >= 0 && n < RESP_DBS)
                repSimple(o, "OK");
            else
                repError(o, "ERR DB index is out of range");
            break;
        }
        // CONFIG is handled at the server layer (it owns the live Config)
    case cmdIx!"info":
        {
            import dreads.config : gConfig;
            import dreads.mem : usedMemory;
            import dreads.alloc : connBytesUsed;
            import core.atomic : atomicLoad, MemoryOrder;
            import dreads.obj : blockedInLine, gConnectedClients, gDbs, gExpiredKeys, gExpiredFields,
                gEvictedKeys, gPauseUntilMs, gPauseAll;
            import dreads.info;
            import dreads.limits : gOutputKills, gRejectedConnections;
            import dreads.stream : nowMs;

            static ByteBuffer ib; // TLS scratch: INFO payload
            ib.clear();
            char[1024] b = void;
            {
                import dreads.config : redisCompatVersion;

                ib.append("# Server\r\nredis_version:" ~ redisCompatVersion
                        ~ "\r\nserver_name:dreads\r\n");
                putServer(ib, nowMs());
            }
            // CLIENT PAUSE visibility: reason/actions/remaining-ms (Valkey INFO
            // clients). paused_actions reflects the current (stacked) restriction.
            immutable now = nowMs();
            immutable paused = gPauseUntilMs > now;
            immutable reason = paused ? "client_pause" : "none";
            immutable actions = !paused ? "none" : (gPauseAll ? "all" : "write");
            immutable long premain = paused ? cast(long)(gPauseUntilMs - now) : 0;
            long bkeys, bnokey;
            if (gBlockingKeysHook !is null)
                gBlockingKeysHook(bkeys, bnokey);
            auto n = snprintf(b.ptr, b.length,
                    "# Clients\r\nconnected_clients:%lld\r\nmaxclients:%llu\r\nblocked_clients:%lld\r\npaused_reason:%s\r\n"
                    ~ "paused_actions:%s\r\npaused_timeout_milliseconds:%lld\r\n",
                    gConnectedClients, gConfig.maxclients, blockedInLine,
                    reason.ptr, actions.ptr, premain);
            ib.append(b[0 .. n]);
            n = snprintf(b.ptr, b.length,
                    "total_blocking_keys:%lld\r\ntotal_blocking_keys_on_nokey:%lld\r\n", bkeys, bnokey);
            ib.append(b[0 .. n]);
            ib.append("# Memory\r\n");
            putMemory(ib, usedMemory(), memoryPeak()); // (its place and extent: see mergeInfoTexts)
            n = snprintf(b.ptr, b.length,
                    "mem_clients_normal:%llu\r\nmem_mqtt_waiting:%llu\r\nmaxmemory_policy:%.*s\r\n", connBytesUsed(),
                    gMqttWaitingHook !is null ? gMqttWaitingHook() : 0,
                    cast(int) gConfig.maxmemoryPolicy.length, gConfig.maxmemoryPolicy.ptr);
            ib.append(b[0 .. n]);
            n = snprintf(b.ptr, b.length, "number_of_cached_scripts:%zu\r\n",
                    gScriptCountHook !is null ? gScriptCountHook() : 0);
            ib.append(b[0 .. n]);
            {
                import dreads.stats : gTotalErrorReplies;
                import dreads.server : migrateCachedCount, trackInfo;

                n = snprintf(b.ptr, b.length,
                        "# Stats\r\nexpired_keys:%llu\r\nexpired_fields:%llu\r\nexpired_subkeys:0\r\n"
                        ~ "evicted_keys:%llu\r\ntotal_error_replies:%llu\r\nmigrate_cached_sockets:%zu\r\n"
                        ~ "rejected_connections:%llu\r\nclient_output_buffer_limit_disconnections:%llu\r\n",
                        gExpiredKeys, gExpiredFields, gEvictedKeys, gTotalErrorReplies,
                        migrateCachedCount(), atomicLoad!(MemoryOrder.raw)(gRejectedConnections),
                        atomicLoad!(MemoryOrder.raw)(gOutputKills));
                ib.append(b[0 .. n]);
                putStats(ib);
                long trackers;
                size_t keys, readers, prefixes;
                trackInfo(trackers, keys, readers, prefixes);
                n = snprintf(b.ptr, b.length,
                        "tracking_clients:%lld\r\ntracking_total_keys:%zu\r\n"
                        ~ "tracking_total_items:%zu\r\ntracking_total_prefixes:%zu\r\n",
                        trackers, keys, readers, prefixes);
                ib.append(b[0 .. n]);
            }
            {
                import dreads.acl : gAclDeniedAuth, gAclDeniedCmd, gAclDeniedKey,
                    gAclDeniedChannel;

                n = snprintf(b.ptr, b.length,
                        "acl_access_denied_auth:%llu\r\nacl_access_denied_cmd:%llu\r\n"
                        ~ "acl_access_denied_key:%llu\r\nacl_access_denied_channel:%llu\r\n",
                        gAclDeniedAuth, gAclDeniedCmd, gAclDeniedKey, gAclDeniedChannel);
                ib.append(b[0 .. n]);
            }
            // Persistence: dreads has no RDB, but the common fields tests read
            // via `s <field>` must exist and be numeric. rdb_changes_since_last_
            // save tracks effective writes (monotonic; not Redis's exact
            // per-mutation dirty count — see BLACKBOX-TODO.md).
            {
                import dreads.server : gWriteEpoch;

                ib.append("# Persistence\r\nloading:0\r\n");
                n = snprintf(b.ptr, b.length, "rdb_changes_since_last_save:%llu\r\n",
                        cast(ulong) gWriteEpoch);
                ib.append(b[0 .. n]);
                ib.append("rdb_bgsave_in_progress:0\r\nrdb_last_save_time:0\r\n"
                        ~ "rdb_last_bgsave_status:ok\r\n");
                {
                    import dreads.server : aofInfo;

                    bool on, busy, lastOk;
                    long size, base;
                    aofInfo(on, busy, lastOk, size, base);
                    n = snprintf(b.ptr, b.length, "aof_enabled:%d\r\naof_rewrite_in_progress:%d\r\n"
                            ~ "aof_last_bgrewrite_status:%s\r\naof_last_write_status:ok\r\n",
                            on ? 1 : 0, busy ? 1 : 0, lastOk ? "ok".ptr : "err".ptr);
                    ib.append(b[0 .. n]);
                    if (on)
                    {
                        n = snprintf(b.ptr, b.length, "aof_current_size:%lld\r\naof_base_size:%lld\r\n", size, base);
                        ib.append(b[0 .. n]);
                    }
                }
            }
            putReplication(ib);
            putCpu(ib);
            // Per-command stats. Counters are real (calls/rejected/failed); usec
            // is not tracked (no per-command clock — see BLACKBOX-TODO.md), so it
            // is reported as 0. Only commands with activity are listed.
            {
                import dreads.stats : gCmdStats;
                import dreads.aclcat : gCmdCats;

                ib.append("# Commandstats\r\n");
                foreach (i, ref s; gCmdStats)
                    if (s.calls || s.rejected || s.failed)
                    {
                        n = snprintf(b.ptr, b.length,
                                "cmdstat_%.*s:calls=%llu,usec=%llu,usec_per_call=0.00,"
                                ~ "rejected_calls=%llu,failed_calls=%llu\r\n",
                                cast(int) gCmdCats[i].name.length, gCmdCats[i].name.ptr,
                                s.calls, s.usec, s.rejected, s.failed);
                        ib.append(b[0 .. n]);
                    }
            }
            {
                import dreads.stats : appendErrorstats;

                appendErrorstats(ib); // # Errorstats\r\nerrorstat_<code>:count=N
            }
            ib.append(gConfig.clusterEnabled ? "# Cluster\r\ncluster_enabled:1\r\n" : "# Cluster\r\ncluster_enabled:0\r\n");
            ib.append("# Keyspace\r\n");
            // raw dict count, like Redis/DBSIZE: a logically-expired key that
            // hasn't been reaped yet still counts (the test with active-expire
            // off relies on this). `expires` counts keys carrying a TTL.
            static void dbLine(ref ByteBuffer ib, ref char[1024] b, size_t idx,
                    ref Keyspace db) @nogc nothrow
            {
                immutable live = db.length, volatileKeys = db.withTime, volatileItems = db.withFieldTime;
                if (live == 0)
                    return;
                auto n = snprintf(b.ptr, b.length,
                        "db%zu:keys=%zu,expires=%zu,avg_ttl=0,keys_with_volatile_items=%zu\r\n",
                        cast(size_t) dbNumber(idx), live, volatileKeys, volatileItems);
                ib.append(b[0 .. n]);
            }

            // Under sharding this thread's databases live in its gShardKs slice —
            // iterating gDbs there would report an EMPTY keyspace (phase 2.5c:
            // each shard renders its own INFO; the router merges the sections).
            import dreads.shard : sharded, gShardKs, tShard;

            if (gInfoKeyspaceHook !is null)
                gInfoKeyspaceHook(ib); // threads policy: this thread reports several partitions
            else
            {
                auto dbSlice = sharded()
                    ? gShardKs[tShard * NUM_DBS .. (tShard + 1) * NUM_DBS] : gDbs[];
                bool ksIsGlobal = false;
                foreach (i, ref db; dbSlice)
                {
                    if (&db is &ks)
                        ksIsGlobal = true;
                    dbLine(ib, b, i, db);
                }
                if (!ksIsGlobal) // standalone keyspace (unit tests): report as db0
                    dbLine(ib, b, 0, ks);
            }
            onlyWanted(ib, 0, args.length, (size_t i) => args[i].str);
            repVerbatim(o, "txt", cast(const(char)[]) ib.data); // RESP3 verbatim, RESP2 bulk
            break;
        }

        // --- string extras ---
    case cmdIx!"getrange":
        {
            if (args.length != 3)
            {
                arityErr(o, "getrange");
                break;
            }
            long start, stop;
            if (!parseLong(args[1].str, start) || !parseLong(args[2].str, stop))
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.str, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            char[24] sb = void;
            auto sv = obj is null ? "" : obj.str.bytes(sb);
            auto len = cast(long) sv.length;
            normalizeRange(start, stop, len);
            if (len == 0 || start > stop)
                repBulk(o, "");
            else
                repBulk(o, sv[cast(size_t) start .. cast(size_t) stop + 1]);
            break;
        }
    case cmdIx!"setrange":
        {
            if (args.length != 3)
            {
                arityErr(o, "setrange");
                break;
            }
            long off;
            immutable isNumber = parseLong(args[1].str, off);
            if (!isNumber || off < 0)
            {
                repError(o, isNumber ? "ERR offset is out of range" : "ERR value is not an integer or out of range");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.str, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            auto v = args[2].str;
            char[24] sb = void;
            auto old = obj is null ? "" : obj.str.bytes(sb);
            auto oldLen = old.length;
            if (v.length == 0)
            {
                gWriteNoOp = true;
                repInt(o, cast(long) oldLen);
                break;
            }
            auto newLen = cast(size_t) off + v.length > oldLen ? cast(size_t) off + v.length
                : oldLen;
            if (newLen > MAX_STRING_LEN)
            {
                repError(o, "ERR string exceeds maximum allowed size (proto-max-bulk-len)");
                break;
            }
            if (newLen == oldLen) // all inside of it: in place
            {
                copyTo(obj.str.rawMut()[cast(size_t) off .. $], v);
                notifyKeyspaceEvent(NClass.str, "setrange", args[0].str);
                repInt(o, cast(long) newLen);
                break;
            }
            auto buf = arena.allocArray!char(newLen);
            buf[oldLen .. $] = '\0';
            copyTo(buf, old); // before setRaw frees the old buffer
            copyTo(buf[cast(size_t) off .. $], v);
            if (obj is null)
                ks.setStr(args[0].str, buf);
            else
            {
                import dreads.mem : mallocDup;
                import dreads.alloc : KeyspaceAllocator;

                obj.str.setRaw(mallocDup!KeyspaceAllocator(buf)); // frees old, adopts new
            }
            notifyKeyspaceEvent(NClass.str, "setrange", args[0].str);
            repInt(o, cast(long) newLen);
            break;
        }
    case cmdIx!"increx":
        {
            import dreads.increx : increx;

            increx(ks, args, o);
            break;
        }
    case cmdIx!"incrbyfloat":
        {
            if (args.length != 2)
            {
                arityErr(o, "incrbyfloat");
                break;
            }
            real delta;
            if (!parseReal(args[1].str, delta) || delta != delta)
            {
                repError(o, "ERR value is not a valid float");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.str, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            real cur = 0;
            char[24] sb = void;
            if (obj !is null && !parseReal(obj.str.bytes(sb), cur))
            {
                repError(o, "ERR value is not a valid float");
                break;
            }
            auto nv = cur + delta;
            if (nv != nv || nv == real.infinity || nv == -real.infinity)
            {
                repError(o, "ERR increment would produce NaN or Infinity");
                break;
            }
            RealText b = void;
            auto res = fmtReal(b, nv);
            ulong keptTtl = obj is null ? 0 : obj.expireAtMs;
            if (obj is null)
                ks.setStr(args[0].str, res);
            else
                obj.str.assign(res); // INCRBYFLOAT result is stored as a string (Redis parity)
            notifyKeyspaceEvent(NClass.str, "incrbyfloat", args[0].str);
            repBulk(o, res);
            // float math is logged as its result, never re-derived
            propagateSet(args[0].str, res, keptTtl);
            break;
        }
    case cmdIx!"msetnx":
        {
            if (args.length == 0 || args.length % 2 != 0)
            {
                arityErr(o, "msetnx");
                break;
            }
            bool any;
            for (size_t i = 0; i < args.length; i += 2)
                any = any || ks.exists(args[i].str);
            if (any)
            {
                repInt(o, 0);
                break;
            }
            for (size_t i = 0; i < args.length; i += 2)
            {
                ks.setStr(args[i].str, args[i + 1].str);
                notifyKeyspaceEvent(NClass.str, "set", args[i].str);
            }
            repInt(o, 1);
            break;
        }

        // --- list extras ---
    case cmdIx!"ltrim":
        {
            if (args.length != 3)
            {
                arityErr(o, "ltrim");
                break;
            }
            long start, stop;
            if (!parseLong(args[1].str, start) || !parseLong(args[2].str, stop))
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.list, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj is null)
            {
                gWriteNoOp = true;
                repSimple(o, "OK");
                break;
            }
            auto len = cast(long) obj.list.length;
            normalizeRange(start, stop, len);
            gWriteNoOp = start == 0 && stop == len - 1;
            notifyKeyspaceEvent(NClass.list, "ltrim", args[0].str);
            if (start > stop)
            {
                ks.del(args[0].str);
                notifyKeyspaceEvent(NClass.generic, "del", args[0].str);
            }
            else
            {
                foreach (_; 0 .. start)
                    obj.list.popFront();
                foreach (_; 0 .. len - 1 - stop)
                    obj.list.popBack();
            }
            repSimple(o, "OK");
            break;
        }
    case cmdIx!"linsert":
        {
            if (args.length != 4)
            {
                arityErr(o, "linsert");
                break;
            }
            bool before;
            if (eqICKeyword(args[1].str, "BEFORE"))
                before = true;
            else if (!eqICKeyword(args[1].str, "AFTER"))
            {
                repError(o, "ERR syntax error");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.list, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj is null)
            {
                repInt(o, 0);
                break;
            }
            auto ins = obj.list.insertAround(args[2].str, args[3].str, before);
            if (ins > 0)
                notifyKeyspaceEvent(NClass.list, "linsert", args[0].str);
            repInt(o, ins);
            break;
        }
    case cmdIx!"lmove":
        {
            if (args.length != 4)
            {
                arityErr(o, "lmove");
                break;
            }
            bool fromLeft, toLeft;
            if (!parseSide(args[2].str, fromLeft) || !parseSide(args[3].str, toLeft))
            {
                repError(o, "ERR syntax error");
                break;
            }
            lmove(ks, args[0].str, args[1].str, fromLeft, toLeft, o, arena);
            break;
        }
    case cmdIx!"lmovem":
        {
            import dreads.listmove : lmovem;

            lmovem(ks, args, o, arena);
            break;
        }
    case cmdIx!"rpoplpush":
        {
            if (args.length != 2)
            {
                arityErr(o, "rpoplpush");
                break;
            }
            lmove(ks, args[0].str, args[1].str, false, true, o, arena);
            break;
        }

        // --- hash extras ---
    case cmdIx!"hsetnx":
        {
            if (args.length != 3)
            {
                arityErr(o, "hsetnx");
                break;
            }
            bool wrong;
            auto obj = ks.getOrCreate(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj.hash.exists(args[1].str))
                repInt(o, 0);
            else
            {
                obj.hash.set(args[1].str, StrVal.of(args[2].str));
                notifyKeyspaceEvent(NClass.hash, "hset", args[0].str);
                repInt(o, 1);
            }
            break;
        }
    case cmdIx!"hstrlen":
        {
            if (args.length != 2)
            {
                arityErr(o, "hstrlen");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            auto f = obj is null ? null : obj.hash.get(args[1].str);
            repInt(o, f is null ? 0 : cast(long) f.len());
            break;
        }

        // --- set extras ---
    case cmdIx!"spop":
        {
            spop(ks, args, o, arena);
            break;
        }
    case cmdIx!"srandmember":
        {
            srandmember(ks, args, o, arena);
            break;
        }
    case cmdIx!"smove":
        {
            if (args.length != 3)
            {
                arityErr(o, "smove");
                break;
            }
            bool w1, w2;
            auto src = ks.lookupTyped(args[0].str, ObjType.set, w1);
            ks.lookupTyped(args[1].str, ObjType.set, w2);
            if (w1 || w2)
            {
                repWrongType(o);
                break;
            }
            if (src is null || !src.set.exists(args[2].str))
            {
                repInt(o, 0);
                break;
            }
            if (args[0].str == args[1].str)
            {
                gWriteNoOp = true;
                repInt(o, 1);
                break;
            }
            src.set.del(args[2].str);
            notifyKeyspaceEvent(NClass.set, "srem", args[0].str);
            bool w3;
            auto dst = ks.getOrCreate(args[1].str, ObjType.set, w3); // may rehash: src is stale now
            if (dst.set.set(args[2].str, Unit())) // notify only a real addition
                notifyKeyspaceEvent(NClass.set, "sadd", args[1].str);
            auto src2 = ks.lookup(args[0].str);
            if (src2 !is null)
                ks.delIfEmpty(args[0].str, src2);
            repInt(o, 1);
            break;
        }
    case cmdIx!"smismember":
        {
            if (args.length < 2)
            {
                arityErr(o, "smismember");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.set, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            repArrayHeader(o, args.length - 1);
            foreach (ref a; args[1 .. $])
                repInt(o, obj !is null && obj.set.exists(a.str) ? 1 : 0);
            break;
        }
    case cmdIx!"sintercard":
    case cmdIx!"sunioncard":
    case cmdIx!"sdiffcard":
        {
            setCard(ks, args, letter(1), o, arena);
            break;
        }
    case cmdIx!"sinterstore":
    case cmdIx!"sunionstore":
    case cmdIx!"sdiffstore":
        {
            // letter(1): I(nter) / U(nion) / D(iff)
            setStore(ks, args, letter(1), o, arena);
            break;
        }

        // --- zset extras ---
    case cmdIx!"zcount":
        {
            if (args.length != 3)
            {
                arityErr(o, "zcount");
                break;
            }
            double min, max;
            bool minExcl, maxExcl;
            if (!parseScoreBound(args[1].str, min, minExcl) || !parseScoreBound(args[2].str,
                    max, maxExcl))
            {
                repError(o, "ERR min or max is not a float");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.zset, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            import dreads.zsetops : scoreRanks;

            repInt(o, obj is null ? 0 : scoreRanks(obj.zset, min, minExcl, max, maxExcl).length);
            break;
        }
    case cmdIx!"zpopmin":
    case cmdIx!"zpopmax":
        {
            zpop(ks, args, letter(5) == 'A', o, arena); // ZPOPM[A]X vs ZPOPM[I]N
            break;
        }
    case cmdIx!"zmscore":
        {
            if (args.length < 2)
            {
                arityErr(o, "zmscore");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.zset, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            repArrayHeader(o, args.length - 1);
            foreach (ref a; args[1 .. $])
            {
                double s;
                if (obj !is null && obj.zset.score(a.str, s))
                    repDouble(o, s);
                else
                    repNullBulk(o);
            }
            break;
        }
    case cmdIx!"zremrangebyrank":
    case cmdIx!"zremrangebyscore":
        {
            zremrange(ks, args, name.length == 15, o, arena); // BYRANK is 15 chars
            break;
        }

        // --- streams ---
    case cmdIx!"xadd":
        {
            // XADD key [NOMKSTREAM] [MAXLEN|MINID [~|=] thr [LIMIT n]] [KEEPREF|DELREF|ACKED] [IDMP producer name|IDMPAUTO producer] <id|*> f v ...
            import dreads.idmp : nameOf;
            import dreads.idmpops : Asked, logMore, makeDefault;

            if (args.length < 4)
            {
                arityErr(o, "xadd");
                break;
            }
            bool nomkstream = false;
            TrimSpec trim;
            size_t p = 1; // walks past leading options to the id token
            bool optErr = false;
            Asked idmp;
            while (p < args.length)
            {
                auto tok = args[p].str;
                if (tok.length == 0 || tok[0] <= '9')
                    break; // args[p] is the id
                string e;
                if (trim.parse(args, p, e))
                {
                    optErr = e !is null;
                    if (optErr)
                    {
                        repError(o, e);
                        break;
                    }
                }
                else if (eqICKeyword(tok, "NOMKSTREAM"))
                    nomkstream = true, p++;
                else if (eqICKeyword(tok, "IDMP") || eqICKeyword(tok, "IDMPAUTO"))
                {
                    optErr = !idmp.parse(args, p, o);
                    if (optErr)
                        break;
                }
                else
                    break; // no option, nor an id
            }
            if (optErr)
                break;
            if (auto e = trim.together)
            {
                repError(o, e);
                break;
            }
            immutable odd = p >= args.length || (args.length - p) < 3 || (args.length - p - 1) % 2 != 0;
            if ((odd || idmp.on) && p < args.length && args[p].str != "*" && !xaddId(args[p].str, idmp.on, o))
                break; // (its id is what is wrong first)
            // remaining must be: id + >=1 balanced field/value pair
            if (odd)
            {
                arityErr(o, "xadd");
                break;
            }
            auto idarg = args[p].str;
            bool autoId = idarg == "*";
            bool autoSeq = false; // the `ms-*` form: explicit ms, auto sequence
            ulong seqMs;
            StreamID id;
            if (!autoId)
            {
                if (idarg.length >= 2 && idarg[$ - 1] == '*' && idarg[$ - 2] == '-')
                {
                    if (!parseUlong(idarg[0 .. $ - 2], seqMs))
                    {
                        repError(o,
                                "ERR Invalid stream ID specified as stream command argument");
                        break;
                    }
                    autoSeq = true;
                }
                else
                {
                    if (!parseStreamId(idarg, 0, id))
                    {
                        repError(o,
                                "ERR Invalid stream ID specified as stream command argument");
                        break;
                    }
                    if (id == StreamID(0, 0))
                    {
                        repError(o, "ERR The ID specified in XADD must be greater than 0-0");
                        break;
                    }
                }
            }
            bool wrong;
            // NOMKSTREAM: a missing key is left untouched (nil reply), not created
            auto obj = nomkstream ? ks.lookupTyped(args[0].str, ObjType.stream, wrong)
                : ks.getOrCreate(args[0].str, ObjType.stream, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj is null)
            {
                repNullBulk(o); // NOMKSTREAM and the key does not exist
                break;
            }
            ubyte[16] hashed = void;
            if (idmp.on)
            {
                if (idmp.auto_)
                {
                    auto all = arena.allocArray!FieldPair((args.length - p - 1) / 2);
                    foreach (j, ref f; all)
                        f = FieldPair(args[p + 1 + j * 2].str, args[p + 2 + j * 2].str);
                    nameOf(all, hashed);
                    idmp.name = cast(const(char)[]) hashed[];
                }
                if (auto m = obj.stream.idmp)
                {
                    m.forget(idmp.producer, detNow());
                    if (m.find(idmp.producer, idmp.name, detNow(), id))
                    {
                        m.duplicates++;
                        gWriteNoOp = true;
                        repStreamId(o, id);
                        break;
                    }
                }
            }
            if (autoId)
                id = obj.stream.nextId(detNow());
            else if (autoSeq && !obj.stream.nextSeqForMs(seqMs, id))
            {
                repError(o,
                        "ERR The ID specified in XADD is equal or smaller than the target stream top item");
                break;
            }
            auto np = (args.length - p - 1) / 2;
            auto pairs = arena.allocArray!FieldPair(np);
            foreach (j; 0 .. np)
            {
                pairs[j].field = args[p + 1 + j * 2].str;
                pairs[j].value = args[p + 2 + j * 2].str;
            }
            if (!obj.stream.add(id, pairs))
            {
                repError(o,
                        "ERR The ID specified in XADD is equal or smaller than the target stream top item");
                break;
            }
            immutable trimmed = trim(obj.stream); // optional MAXLEN/MINID after the add
            notifyKeyspaceEvent(NClass.stream, "xadd", args[0].str);
            if (trimmed != 0)
                notifyKeyspaceEvent(NClass.stream, "xtrim", args[0].str);
            immutable at = o.length;
            repStreamId(o, id);
            if (idmp.on)
            {
                auto st = &obj.stream();
                if (st.idmp is null)
                    st.idmp = makeDefault();
                st.idmp.put(idmp.producer, idmp.name, id);
            }
            if (autoId || autoSeq)
            {
                // the log must carry the resolved ID (never "*"/"ms-*"); keep the
                // NOMKSTREAM / trim options verbatim (our trim is deterministic).
                propagationOverride.clear();
                repArrayHeader(propagationOverride, args.length + 1 - idmp.words);
                repBulk(propagationOverride, "XADD");
                foreach (idx, ref a; args)
                {
                    if (idmp.on && idx - idmp.at < idmp.words)
                        continue;
                    if (idx == p)
                        propagationOverride.append(o.data[at .. $]); // as it was answered
                    else
                        repBulk(propagationOverride, a.str);
                }
                if (idmp.on)
                    logMore(args[0].str, *obj.stream.idmp, idmp.producer, idmp.name, id);
            }
            break;
        }
    case cmdIx!"xcfgset":
        {
            import dreads.idmpops : xcfgset;

            xcfgset(ks, args, o);
            break;
        }
    case cmdIx!"xidmprecord":
        {
            import dreads.idmpops : xidmprecord;

            xidmprecord(ks, args, o);
            break;
        }
    case cmdIx!"dreads.xidmp":
        {
            import dreads.idmpops : restoreIdmp;

            restoreIdmp(ks, args, o);
            break;
        }
    case cmdIx!"xlen":
        {
            if (args.length != 1)
            {
                arityErr(o, "xlen");
                break;
            }
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, ObjType.stream, wrong);
            if (wrong)
                repWrongType(o);
            else
                repInt(o, obj is null ? 0 : cast(long) obj.stream.length);
            break;
        }
    case cmdIx!"xrange":
        {
            import dreads.streamops : xrange;

            if (args.length < 3)
                arityErr(o, "xrange");
            else
                xrange(ks, args, false, o);
            break;
        }
    case cmdIx!"xrevrange":
        {
            import dreads.streamops : xrange;

            if (args.length < 3)
                arityErr(o, "xrevrange");
            else
                xrange(ks, args, true, o);
            break;
        }
    case cmdIx!"xread":
        {
            xread(ks, args, o);
            break;
        }
    case cmdIx!"xsetid":
        {
            import dreads.streamops : xsetid;

            xsetid(ks, args, o);
            break;
        }
    case cmdIx!"xinfo":
        {
            import dreads.streamops : xinfo;

            xinfo(ks, args, o, arena);
            break;
        }
    case cmdIx!"xgroup":
        {
            import dreads.streamops : xgroup;

            xgroup(ks, args, o);
            break;
        }
    case cmdIx!"xreadgroup":
        {
            import dreads.streamops : xreadgroup;

            xreadgroup(ks, args, o, arena);
            break;
        }
    case cmdIx!"xack":
        {
            import dreads.streamops : xack;

            xack(ks, args, o);
            break;
        }
    case cmdIx!"xnack":
        {
            import dreads.streamops : xnack;

            xnack(ks, args, o);
            break;
        }
    case cmdIx!"xackdel":
        {
            import dreads.streamops : xdelRefs;

            xdelRefs(ks, args, true, o);
            break;
        }
    case cmdIx!"xdelex":
        {
            import dreads.streamops : xdelRefs;

            xdelRefs(ks, args, false, o);
            break;
        }
    case cmdIx!"xpending":
        {
            import dreads.streamops : xpending;

            xpending(ks, args, o);
            break;
        }
    case cmdIx!"xclaim":
        {
            import dreads.streamops : xclaim;

            xclaim(ks, args, o);
            break;
        }
    case cmdIx!"xautoclaim":
        {
            import dreads.streamops : xautoclaim;

            xautoclaim(ks, args, o, arena);
            break;
        }
    case cmdIx!"memory":
        {
            memoryCmd(ks, args, o);
            break;
        }
    case cmdIx!"xdel":
        {
            if (args.length < 2)
            {
                arityErr(o, "xdel");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.stream, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            long n = 0;
            foreach (ref a; args[1 .. $]) // all, before the first is removed
            {
                StreamID id;
                if (!parseStreamId(a.str, 0, id))
                {
                    repError(o, "ERR Invalid stream ID specified as stream command argument");
                    return true;
                }
            }
            foreach (ref a; args[1 .. $])
            {
                StreamID id;
                cast(void) parseStreamId(a.str, 0, id);
                if (obj !is null && obj.stream.removeId(id))
                    n++;
            }
            if (n > 0)
                notifyKeyspaceEvent(NClass.stream, "xdel", args[0].str);
            repInt(o, n);
            break;
        }
    case cmdIx!"xtrim":
        {
            // XTRIM key MAXLEN|MINID [~|=] threshold [LIMIT n] [KEEPREF|DELREF|ACKED]
            if (args.length < 3)
            {
                arityErr(o, "xtrim");
                break;
            }
            TrimSpec trim;
            string e;
            for (size_t p = 1; p < args.length && e is null;)
                if (!trim.parse(args, p, e))
                    e = "ERR syntax error";
            if (e is null)
                e = trim.together;
            if (e is null && trim.kind == TrimKind.none)
                e = "ERR syntax error";
            if (e !is null)
            {
                repError(o, e);
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.stream, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            auto trimmed = obj is null ? 0 : cast(long) trim(obj.stream);
            if (trimmed > 0)
                notifyKeyspaceEvent(NClass.stream, "xtrim", args[0].str);
            repInt(o, trimmed);
            break;
        }

        // --- generic / server batch ---
    case cmdIx!"touch":
        {
            if (args.length == 0)
            {
                arityErr(o, "touch");
                break;
            }
            long n = 0;
            foreach (ref a; args)
                n += ks.seen(a.str);
            repInt(o, n);
            break;
        }
    case cmdIx!"randomkey":
        {
            import dreads.obj : gPauseUntilMs;
            import dreads.rand : randBelow;

            // Uniformly random live, unexpired slot via rejection sampling (like
            // SRANDMEMBER/HRANDFIELD). Under a CLIENT PAUSE, expiry is held, so a
            // logically-expired key is still present and eligible (the Valkey
            // "no infinite loop during pause" guard — we never spin skipping it).
            auto now = detNow();
            immutable paused = gPauseUntilMs != 0 && now < gPauseUntilMs;
            if (ks.d.length == 0)
            {
                repNullBulk(o);
                break;
            }
            enum maxTries = 100;
            foreach (_; 0 .. maxTries)
            {
                immutable cap = ks.d.capacity;
                if (cap == 0)
                    break;
                immutable i = randBelow(cap);
                if (!ks.d.slotLive(i))
                    continue;
                auto obj = ks.d.valAt(i);
                if (!paused && !gImportSourceActive && obj.expireAtMs != 0 && now >= obj.expireAtMs)
                    continue; // expired: skip (a later access / active cycle reaps it)
                repBulk(o, ks.d.keyAt(i));
                return true;
            }
            // Fallback (all sampled slots were empty/expired): linear scan so we
            // still return a key when a live unexpired one exists.
            foreach (i; 0 .. ks.d.capacity)
            {
                if (!ks.d.slotLive(i))
                    continue;
                auto obj = ks.d.valAt(i);
                if (!paused && !gImportSourceActive && obj.expireAtMs != 0 && now >= obj.expireAtMs)
                    continue;
                repBulk(o, ks.d.keyAt(i));
                return true;
            }
            repNullBulk(o);
            break;
        }
    case cmdIx!"copy":
        {
            if (args.length < 2)
            {
                arityErr(o, "copy");
                break;
            }
            // COPY source destination [DB n] [REPLACE]
            bool replace = false;
            long destDb = -1; // -1 = same as the current db
            for (size_t oi = 2; oi < args.length;)
            {
                if (eqICKeyword(args[oi].str, "REPLACE"))
                {
                    replace = true;
                    oi++;
                }
                else if (eqICKeyword(args[oi].str, "DB") && oi + 1 < args.length)
                {
                    if (!parseLong(args[oi + 1].str, destDb))
                    {
                        repError(o, "ERR value is not an integer or out of range");
                        return true;
                    }
                    if (destDb < 0 || destDb >= RESP_DBS)
                    {
                        repError(o, "ERR DB index is out of range");
                        return true;
                    }
                    oi += 2;
                }
                else
                {
                    repError(o, "ERR syntax error");
                    return true;
                }
            }
            Keyspace* destKs = &ks;
            if (destDb >= 0 && destDb != ks.db)
            {
                import dreads.shard : siblingDb;

                destKs = siblingDb(cast(uint) destDb); // (this shard's own part of it)
            }
            if (destKs is &ks && args[0].str == args[1].str)
            {
                repError(o, "ERR source and destination objects are the same");
                break;
            }
            auto src = ks.look(args[0].str);
            if (src is null || (!replace && destKs.exists(args[1].str)))
            {
                repInt(o, 0);
                break;
            }
            auto copy = src.deepDup(); // src pointer dies on the next line's rehash
            if (replace)
                destKs.del(args[1].str); // free any prior value + its TTL slot
            destKs.put(args[1].str, copy);
            destKs.armExpire(args[1].str, copy.expireAtMs); // the copy keeps the TTL
            notifyKeyspaceEventDb(destKs.db, NClass.generic, "copy_to", args[1].str);
            repInt(o, 1);
            break;
        }
    case cmdIx!"expiretime":
    case cmdIx!"pexpiretime":
        {
            if (args.length != 1)
            {
                arityErr(o, name.length == 10 ? "expiretime" : "pexpiretime");
                break;
            }
            auto obj = ks.look(args[0].str);
            if (obj is null)
                repInt(o, -2);
            else if (obj.expireAtMs == 0)
                repInt(o, -1);
            else
                repInt(o, name.length == 10 ? cast(long)(obj.expireAtMs / 1000)
                        : cast(long) obj.expireAtMs);
            break;
        }
    case cmdIx!"move":
        {
            // MOVE key db [REPLACE] — REPLACE overwrites an existing destination key
            // (and adopts the source's TTL, or clears it if the source has none).
            if (args.length < 2)
            {
                arityErr(o, "move");
                break;
            }
            bool replace = false;
            // Anything past `key db` other than a lone REPLACE is a syntax error
            // (extra tokens included), NOT an arity error.
            if (args.length > 3 || (args.length == 3 && !eqICKeyword(args[2].str, "REPLACE")))
            {
                repError(o, "ERR syntax error");
                break;
            }
            if (args.length == 3)
                replace = true;
            long dst;
            if (!parseLong(args[1].str, dst)) // not an integer at all
            {
                repError(o, "ERR value is not an integer or out of range");
                break;
            }
            if (dst < 0 || dst >= RESP_DBS)
            {
                repError(o, "ERR DB index is out of range");
                break;
            }
            import dreads.shard : siblingDb;

            immutable curIdx = ks.db; // the keyspace knows its own db (works sharded too)
            if (dst == curIdx)
            {
                repError(o, "ERR source and destination objects are the same");
                break;
            }
            // the destination db in the SAME partition (this shard's own, sharded)
            auto destKs = siblingDb(cast(uint) dst);
            auto src = ks.lookup(args[0].str);
            immutable dstExists = destKs.exists(args[0].str);
            if (src is null || (dstExists && !replace))
            {
                repInt(o, 0); // no such key, or the destination already has it (no REPLACE)
                break;
            }
            immutable ttl = src.expireAtMs;
            if (dstExists) // REPLACE: drop the old destination (and its expire index)
            {
                destKs.disarmExpire(args[0].str, destKs.lookup(args[0].str).expireAtMs);
                destKs.d.del(args[0].str);
            }
            ks.disarmExpire(args[0].str, ttl);
            RObj obj;
            ks.d.steal(args[0].str, obj);
            destKs.put(args[0].str, obj);
            destKs.armExpire(args[0].str, ttl);
            // move_from on the source db, move_to on the destination db.
            notifyKeyspaceEventDb(curIdx, NClass.generic, "move_from", args[0].str);
            notifyKeyspaceEventDb(cast(int) dst, NClass.generic, "move_to", args[0].str);
            repInt(o, 1);
            break;
        }
    case cmdIx!"swapdb":
        {
            if (args.length != 2)
            {
                arityErr(o, "swapdb");
                break;
            }
            {
                import dreads.obj : gApplying, tLogLoads;
                import dreads.shard : sharded;

                // (one in the log is of a server with one shard: each shard swaps its own, see raftFansOut)
                if (sharded() && !gApplying && !tLogLoads)
                {
                    repError(o, "ERR SWAPDB is not allowed in cluster mode");
                    break;
                }
            }
            long a, b;
            if (!parseLong(args[0].str, a)) // report which index is malformed
            {
                repError(o, "ERR invalid first DB index");
                break;
            }
            if (!parseLong(args[1].str, b))
            {
                repError(o, "ERR invalid second DB index");
                break;
            }
            if (a < 0 || a >= RESP_DBS || b < 0 || b >= RESP_DBS)
            {
                repError(o, "ERR DB index is out of range");
                break;
            }
            if (a != b)
            {
                import dreads.shard : sharded, siblingDb;
                import std.algorithm.mutation : swap;

                auto x = sharded() ? siblingDb(cast(uint) a) : &gDbs[cast(size_t) a];
                auto y = sharded() ? siblingDb(cast(uint) b) : &gDbs[cast(size_t) b];
                swap(*x, *y);
                // The swap moves CONTENTS between slots; each slot keeps its own
                // identity (so a cached dbp and its .db stay consistent).
                x.db = cast(int) a;
                y.db = cast(int) b;
            }
            repSimple(o, "OK");
            break;
        }
    case cmdIx!"wait":
        {
            repInt(o, 0); // no replicas until Raft lands
            break;
        }
    case cmdIx!"waitaof": // dispatch-level (scripts/replay): the server-layer form
        {           // owns the real fsync; here nothing can be awaited
            repArrayHeader(o, 2);
            repInt(o, 0);
            repInt(o, 0);
            break;
        }
    case cmdIx!"object":
        {
            objectCmd(ks, args, o);
            break;
        }
    case cmdIx!"lolwut":
        {
            repVerbatim(o, "txt", "DREADS ⚡ DREADS Replicated Event-driven Arena Data Store\n");
            break;
        }
    case cmdIx!"role":
        {
            import dreads.info : myRole;

            auto me = myRole();
            if (me.replica)
            {
                repArrayHeader(o, 5);
                repBulk(o, "slave");
                repBulk(o, me.host);
                repInt(o, 0); // (what port it has for clients is not known here)
                repBulk(o, me.linked ? "connected" : "connect");
                repInt(o, 0);
                break;
            }
            repArrayHeader(o, 3);
            repBulk(o, "master");
            repInt(o, 0);
            repArrayHeader(o, 0);
            break;
        }
    case cmdIx!"auth":
        {
            repError(o,
                    "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?");
            break;
        }
    case cmdIx!"debug":
        {
            // Dispatch-level DEBUG: reached from scripts (redis.call('debug',…))
            // and replay. The rich, connection-aware DEBUG lives at the server
            // layer; here we serve PROTOCOL (the test helper that emits each
            // RESP type at the current gRespProto) and accept the benign stubs.
            if (args.length >= 2 && eqICKeyword(args[0].str, "PROTOCOL"))
            {
                auto t = args[1].str;
                if (t == "string")
                    repSimple(o, "Simple status string");
                else if (t == "integer")
                    repInt(o, 12_345);
                else if (t == "double")
                    repDouble(o, 3.141);
                else if (t == "bignum")
                    repBigNumber(o, "1234567999999999999999999999999999999");
                else if (t == "null")
                    repNullBulk(o); // `_` in RESP3, `$-1` in RESP2
                else if (t == "true")
                    repBool(o, true);
                else if (t == "false")
                    repBool(o, false);
                else if (t == "verbatim")
                    repVerbatim(o, "txt", "This is a verbatim\nstring");
                else if (t == "map")
                {
                    repMapHeader(o, 3);
                    foreach (i; 0 .. 3)
                    {
                        repInt(o, i);
                        repBool(o, i == 1);
                    }
                }
                else if (t == "set")
                {
                    repSetHeader(o, 3);
                    foreach (i; 0 .. 3)
                        repInt(o, i);
                }
                else if (t == "attrib")
                {
                    // RESP3 attribute precedes the real reply; RESP2 emits only
                    // the reply
                    if (gRespProto >= 3)
                    {
                        o.append("|1\r\n");
                        repBulk(o, "key-popularity");
                        repArrayHeader(o, 2);
                        repBulk(o, "key:123");
                        repInt(o, 90);
                    }
                    repBulk(o, "Some real reply following the attribute");
                }
                else if (t == "err")
                    repError(o, "An error message");
                else
                    repError(o, "ERR Wrong protocol type name. Please use one of the following: string|integer|double|bignum|null|array|set|map|attrib|verbatim|true|false");
                break;
            }
            // DEBUG SLEEP reaches here when invoked from a script
            // (redis.call('DEBUG','SLEEP',n)); real blocking sleep so wall-clock
            // advances (the script's clock stays frozen, but keys set with short
            // TTLs expire once the script returns and the real clock is restored)
            if (args.length >= 2 && eqICKeyword(args[0].str, "SLEEP"))
            {
                import core.thread : Thread;
                import core.time : usecs;

                // NUL-terminate into a small stack buffer for strtod (@nogc)
                char[64] slbuf = void;
                auto sarg = args[1].str;
                double secs = 0;
                if (sarg.length < slbuf.length)
                {
                    memcpy(slbuf.ptr, sarg.ptr, sarg.length);
                    slbuf[sarg.length] = '\0';
                    secs = strtod(slbuf.ptr, null);
                }
                if (secs > 0)
                {
                    try
                        Thread.sleep(usecs(cast(long)(secs * 1_000_000)));
                    catch (Exception)
                    {
                    }
                }
                repSimple(o, "OK");
                break;
            }
            // benign no-op stubs scripts/tests toggle
            if (args.length && !debugKnown(args[0].str, args.length))
                repUnknownSubcommand(o, "DEBUG", args[0].str);
            else
                repSimple(o, "OK");
            break;
        }
    case cmdIx!"slowlog":
        {
            import dreads.slowlog : slowlogGet, slowlogLen, slowlogReset;

            long most = 10;
            if (args.length >= 1 && eqICKeyword(args[0].str, "RESET"))
            {
                (cast(void function() nothrow @nogc)&slowlogReset)();
                repSimple(o, "OK");
            }
            else if (args.length >= 1 && eqICKeyword(args[0].str, "LEN"))
                repInt(o, (cast(long function() nothrow @nogc)&slowlogLen)());
            else if (args.length >= 1 && eqICKeyword(args[0].str, "HELP"))
                repHelp!"SLOWLOG"(o);
            else if (args.length > 2)
                repUnknownSubcommand(o, "SLOWLOG", args[0].str);
            else if (args.length >= 2 && (!parseLong(args[1].str, most) || most < -1))
                repError(o, "ERR count should be greater than or equal to -1");
            else
                (cast(void function(long, ref ByteBuffer) nothrow @nogc)&slowlogGet)(most, o);
            break;
        }
    case cmdIx!"commandlog": // Valkey 8's: SLOWLOG is its type `slow`; those of big requests and answers are empty
        {
            import dreads.slowlog : slowlogGet, slowlogLen, slowlogReset;

            // GET count type, LEN type, RESET type
            immutable get = args.length == 3 && eqICKeyword(args[0].str, "GET");
            immutable len = args.length == 2 && eqICKeyword(args[0].str, "LEN");
            if (get || len || args.length == 2 && eqICKeyword(args[0].str, "RESET"))
            {
                auto type = args[$ - 1].str;
                immutable slow = eqICKeyword(type, "SLOW");
                long most;
                if (!slow && !eqICKeyword(type, "LARGE-REQUEST") && !eqICKeyword(type, "LARGE-REPLY"))
                    repError(o, "ERR type should be one of the following: slow, large-request, large-reply");
                else if (get && (!parseLong(args[1].str, most) || most < -1))
                    repError(o, "ERR count should be greater than or equal to -1");
                else if (get)
                    (cast(void function(long, ref ByteBuffer) nothrow @nogc)&slowlogGet)(slow ? most : 0, o);
                else if (len)
                    repInt(o, slow ? (cast(long function() nothrow @nogc)&slowlogLen)() : 0);
                else
                {
                    if (slow)
                        (cast(void function() nothrow @nogc)&slowlogReset)();
                    repSimple(o, "OK");
                }
            }
            else if (args.length >= 1 && eqICKeyword(args[0].str, "HELP"))
                repHelp!"COMMANDLOG"(o);
            else
                repUnknownSubcommand(o, "COMMANDLOG", args.length ? args[0].str : "");
            break;
        }
    case cmdIx!"watch":
        // only in a raft snapshot (see logOrderDump); a client's is the server's
        if (gWatchLoadHook !is null)
            (cast(void function(const(RVal)[]) @nogc nothrow) gWatchLoadHook)(args);
        repSimple(o, "OK");
        break;
    case cmdIx!"acl":
        {
            // apply path only (replay/commit): apply the canonical mutation.
            // A client's ACL is fully handled by the server layer before dispatch.
            if (gAclApplyHook !is null)
            {
                alias NoGcFn = void function(const(RVal)[]) @nogc nothrow;
                (cast(NoGcFn) gAclApplyHook)(args);
            }
            repSimple(o, "OK");
            break;
        }
    case cmdIx!"script":
        {
            // apply path only (raft commit/snapshot): live clients are served
            // by the server layer before dispatch ever sees SCRIPT.
            if (gScriptApplyHook !is null)
            {
                alias NoGcFn = void function(const(RVal)[], ref ByteBuffer) @nogc nothrow;
                (cast(NoGcFn) gScriptApplyHook)(args, o);
            }
            else
                repSimple(o, "OK");
            break;
        }
    case cmdIx!"function":
        {
            if (gFunctionHook !is null)
            {
                alias NoGcFn = void function(const(RVal)[], ref Keyspace,
                        ref ByteBuffer, ref Arena) @nogc nothrow;
                (cast(NoGcFn) gFunctionHook)(args, ks, o, arena);
                break;
            }
            // scripting engine absent (stripped builds): empty catalog
            if (args.length >= 1 && eqICKeyword(args[0].str, "HELP"))
                repHelp!"FUNCTION"(o);
            else if (args.length >= 1 && (eqICKeyword(args[0].str, "LIST")
                    || eqICKeyword(args[0].str, "STATS")))
                repArrayHeader(o, 0);
            else
                repUnknownSubcommand(o, "FUNCTION", args.length ? args[0].str : "");
            break;
        }
    case cmdIx!"fcall":
    case cmdIx!"fcall_ro":
        {
            if (gFcallHook is null)
            {
                repError(o, "ERR Function not found");
                break;
            }
            alias NoGcFn = void function(const(RVal)[], ref Keyspace,
                    ref ByteBuffer, ref Arena, bool) @nogc nothrow;
            (cast(NoGcFn) gFcallHook)(args, ks, o, arena, name.length == 8);
            break;
        }
    case cmdIx!"latency":
        {
            if (args.length >= 1 && eqICKeyword(args[0].str, "RESET"))
                repInt(o, 0);
            else if (args.length >= 1 && eqICKeyword(args[0].str, "HELP"))
                repHelp!"LATENCY"(o);
            else if (args.length >= 1 && eqICKeyword(args[0].str, "HISTOGRAM"))
                repMapHeader(o, 0);
            else if (args.length >= 2 && eqICKeyword(args[0].str, "GRAPH"))
            {
                o.append("-ERR No samples available for event '");
                appendSanitized(o, args[1].str);
                o.append("'\r\n");
            }
            else
                repArrayHeader(o, 0); // LATEST / HISTORY
            break;
        }
    case cmdIx!"module":
        {
            if (args.length >= 1 && eqICKeyword(args[0].str, "HELP"))
                repHelp!"MODULE"(o);
            else
                repModuleList(o); // LIST: the natively served module families
            break;
        }
        // --- string extras (batch) ---
    case cmdIx!"substr": // deprecated alias of GETRANGE
        goto case cmdIx!"getrange";
    case cmdIx!"hmset": // deprecated HSET variant replying +OK
        {
            if (args.length < 3 || (args.length - 1) % 2 != 0)
            {
                arityErr(o, "hmset");
                break;
            }
            bool wrong;
            auto obj = ks.getOrCreate(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            for (size_t i = 1; i < args.length; i += 2)
                obj.hash.set(args[i].str, StrVal.of(args[i + 1].str));
            notifyKeyspaceEvent(NClass.hash, "hset", args[0].str); // HMSET == HSET event
            repSimple(o, "OK");
            break;
        }
    case cmdIx!"lpushx":
    case cmdIx!"rpushx":
        {
            if (args.length < 2)
            {
                arityErr(o, letter(0) == 'L' ? "lpushx" : "rpushx");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.list, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            if (obj is null)
            {
                repInt(o, 0);
                break;
            }
            foreach (ref a; args[1 .. $])
            {
                if (letter(0) == 'L')
                    obj.list.pushFront(a.str);
                else
                    obj.list.pushBack(a.str);
            }
            notifyKeyspaceEvent(NClass.list, letter(0) == 'L' ? "lpush" : "rpush", args[0].str);
            listGrew(args[0].str);
            repInt(o, cast(long) obj.list.length);
            break;
        }
    case cmdIx!"hincrbyfloat":
        {
            if (args.length != 3)
            {
                arityErr(o, "hincrbyfloat");
                break;
            }
            real delta;
            if (!parseReal(args[2].str, delta) || delta != delta)
            {
                repError(o, "ERR value is not a valid float");
                break;
            }
            // reject an inf/nan increment BEFORE touching the keyspace (the key
            // must not be created on a bad increment)
            if (delta != delta || delta == real.infinity || delta == -real.infinity)
            {
                repError(o, "ERR value is NaN or Infinity");
                break;
            }
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.hash, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            real cur = 0;
            char[24] hsb = void;
            if (obj !is null)
            {
                auto f = obj.hash.get(args[1].str);
                if (f !is null && !parseReal(f.bytes(hsb), cur))
                {
                    repError(o, "ERR hash value is not a float");
                    break;
                }
            }
            auto nv = cur + delta;
            if (nv != nv || nv == real.infinity || nv == -real.infinity)
            {
                repError(o, "ERR increment would produce NaN or Infinity");
                break;
            }
            RealText b = void;
            auto res = fmtReal(b, nv);
            if (obj is null)
                obj = ks.getOrCreate(args[0].str, ObjType.hash, wrong);
            immutable at = obj.hash.getFieldTTL(args[1].str);
            obj.hash.set(args[1].str, StrVal.of(res));
            notifyKeyspaceEvent(NClass.hash, "hincrbyfloat", args[0].str);
            repBulk(o, res);
            // float math is logged as its result, never re-derived
            propagationOverride.clear();
            repArrayHeader(propagationOverride, 4);
            repBulk(propagationOverride, "HSET");
            repBulk(propagationOverride, args[0].str);
            repBulk(propagationOverride, args[1].str);
            repBulk(propagationOverride, res);
            if (at != 0)
            {
                obj.hash.setFieldTTL(args[1].str, at);
                fieldTimeToLog(args[0].str, args[1].str, at);
            }
            break;
        }

        // --- misc tail: lists, sort, lcs, hash rand, hll ---
    case cmdIx!"lpos":
        {
            import dreads.miscops : lpos;

            lpos(ks, args, o, arena);
            break;
        }
    case cmdIx!"lmpop":
        {
            import dreads.miscops : lmpop;

            lmpop(ks, args, o);
            break;
        }

        // --- blocking family, one-shot form. Real connections block at the
        // server layer and never reach dispatch with these names; here they
        // arrive from scripts, MULTI replay or the raft apply, where waiting
        // is impossible — Redis semantics is one immediate attempt. The
        // effect propagates as the non-blocking command that actually ran.
    case cmdIx!"blpop":
    case cmdIx!"brpop":
        {
            bool fromLeft = letter(1) == 'L';
            if (args.length < 2)
            {
                arityErr(o, fromLeft ? "blpop" : "brpop");
                break;
            }
            double tmo;
            if (!parseDouble(args[$ - 1].str, tmo) || tmo < 0)
            {
                repError(o, "ERR timeout is not a float or out of range");
                break;
            }
            bool served = false;
            foreach (ref k; args[0 .. $ - 1])
            {
                bool wrong;
                auto obj = ks.lookupTyped(k.str, ObjType.list, wrong);
                if (wrong)
                {
                    repWrongType(o);
                    served = true;
                    break;
                }
                if (obj is null || obj.list.length == 0)
                    continue;
                repArrayHeader(o, 2);
                repBulk(o, k.str);
                repBulk(o, fromLeft ? obj.list.front : obj.list.back);
                if (fromLeft)
                    obj.list.popFront();
                else
                    obj.list.popBack();
                ks.delIfEmpty(k.str, obj);
                propagationOverride.clear();
                repArrayHeader(propagationOverride, 2);
                repBulk(propagationOverride, fromLeft ? "LPOP" : "RPOP");
                repBulk(propagationOverride, k.str);
                served = true;
                break;
            }
            if (!served)
                repNullArray(o);
            break;
        }
    case cmdIx!"bzpopmin":
    case cmdIx!"bzpopmax":
        {
            bool popMax = letter(6) == 'A'; // BZPOPM[A]X vs BZPOPM[I]N
            if (args.length < 2)
            {
                arityErr(o, popMax ? "bzpopmax" : "bzpopmin");
                break;
            }
            double tmo;
            if (!parseDouble(args[$ - 1].str, tmo) || tmo < 0)
            {
                repError(o, "ERR timeout is not a float or out of range");
                break;
            }
            bool served = false;
            foreach (ref k; args[0 .. $ - 1])
            {
                bool wrong;
                auto obj = ks.lookupTyped(k.str, ObjType.zset, wrong);
                if (wrong)
                {
                    repWrongType(o);
                    served = true;
                    break;
                }
                if (obj is null || obj.zset.length == 0)
                    continue;
                const(char)[] victim;
                repArrayHeader(o, 3);
                repBulk(o, k.str);
                obj.zset.walkRange(0, 1, popMax, (m, s) {
                    repBulk(o, m);
                    repDouble(o, s);
                    victim = arena.dupString(m);
                    return 0;
                });
                obj.zset.remove(victim);
                ks.delIfEmpty(k.str, obj);
                propagationOverride.clear();
                repArrayHeader(propagationOverride, 2);
                repBulk(propagationOverride, popMax ? "ZPOPMAX" : "ZPOPMIN");
                repBulk(propagationOverride, k.str);
                served = true;
                break;
            }
            if (!served)
                repNullArray(o);
            break;
        }
    case cmdIx!"brpoplpush":
    case cmdIx!"blmove":
    case cmdIx!"blmovem":
    case cmdIx!"blmpop":
    case cmdIx!"bzmpop":
        {
            // rewrite into the non-blocking command and run it in place
            // (BLMPOP/BZMPOP carry the timeout FIRST; the others carry it last)
            bool leading = uname == "BLMPOP" || uname == "BZMPOP";
            immutable many = uname == "BLMOVEM"; // (its timeout is in the middle)
            size_t minArgs = leading ? 4 : (many || uname == "BLMOVE" ? 5 : 3);
            if (args.length < minArgs)
            {
                repError(o, "ERR wrong number of arguments");
                break;
            }
            auto tmoTok = args[leading ? 0 : many ? 4 : args.length - 1].str;
            double tmo;
            if (!parseDouble(tmoTok, tmo) || tmo < 0)
            {
                repError(o, "ERR timeout is not a float or out of range");
                break;
            }
            auto rest = leading ? args[1 .. $] : args[0 .. many ? 4 : args.length - 1];
            auto more = many ? args[5 .. $] : null;
            auto verb = uname == "BRPOPLPUSH" ? "RPOPLPUSH"
                : many ? "LMOVEM" : (uname == "BLMOVE" ? "LMOVE" : (uname == "BLMPOP" ? "LMPOP" : "ZMPOP"));
            auto sub = arena.allocArray!RVal(1 + rest.length + more.length);
            sub[0].type = RType.BulkString;
            sub[0].str = verb;
            foreach (i, ref a; rest)
                sub[1 + i] = a;
            foreach (i, ref a; more)
                sub[1 + rest.length + i] = a;
            RVal cmd2;
            cmd2.type = RType.Array;
            cmd2.arr = sub;
            auto outBefore = o.length;
            import dreads.det : detNow = now;
            import dreads.hotkeys : tPartOf;

            tPartOf++;
            cast(void) dispatch(cmd2, ks, o, arena, detNow());
            tPartOf--;
            // effect = the rewritten command, but only when it did something
            auto rep = cast(const(char)[]) o.data[outBefore .. $];
            if (rep.length > 0 && rep[0] != '-' && rep != "$-1\r\n"
                    && rep != "*-1\r\n" && rep != "_\r\n")
            {
                propagationOverride.clear();
                repArrayHeader(propagationOverride, sub.length);
                foreach (ref a; sub)
                    repBulk(propagationOverride, a.str);
            }
            break;
        }
    case cmdIx!"sort":
    case cmdIx!"sort_ro":
        {
            import dreads.miscops : sortCmd;

            sortCmd(ks, args, o, arena, name.length == 7);
            break;
        }
    case cmdIx!"lcs":
        {
            import dreads.miscops : lcs;

            lcs(ks, args, o, arena);
            break;
        }
    case cmdIx!"hrandfield":
        {
            import dreads.miscops : hrandfield;

            hrandfield(ks, args, o, arena);
            break;
        }
    case cmdIx!"pfadd":
        {
            import dreads.hll : pfadd;

            pfadd(ks, args, o);
            break;
        }
    case cmdIx!"pfcount":
        {
            import dreads.hll : pfcount;

            pfcount(ks, args, o);
            break;
        }
    case cmdIx!"publish", cmdIx!"spublish":
        {
            // Server-layer command reachable here only via a script's redis.call
            // (the normal client path handles it in the server before dispatch).
            // Routes to the pub/sub layer through gPublishHook and returns the
            // receiver count. Never a keyspace write — no propagation.
            import dreads.notify : gPublishHook;

            if (args.length != 2)
            {
                arityErr(o, letter(0) == 'S' ? "spublish" : "publish");
                break;
            }
            immutable shard = letter(0) == 'S';
            if (gPublishHook is null)
                repInt(o, 0);
            else
            {
                // publish() is nothrow but not @nogc (it may grow reply lists); the
                // same control-plane @nogc cast the script round-trip uses.
                alias PubFn = long delegate(scope const(char)[], scope const(char)[],
                    bool) @nogc nothrow;
                repInt(o, (cast(PubFn) gPublishHook)(args[0].str, args[1].str, shard));
            }
            break;
        }
    case cmdIx!"pubsub", cmdIx!"lastsave": // (from a script, as above)
        {
            import dreads.notify : gServerHook;

            alias Fn = void delegate(bool, scope const(RVal)[], ref ByteBuffer) @nogc nothrow;
            if (gServerHook !is null)
                (cast(Fn) gServerHook)(letter(0) == 'L', args, o);
            break;
        }
    case cmdIx!"pfmerge":
        {
            import dreads.hll : pfmerge;

            pfmerge(ks, args, o);
            break;
        }

        // --- bitmaps ---
    case cmdIx!"setbit":
        {
            import dreads.bitmap : setbit;

            setbit(ks, args, o);
            break;
        }
    case cmdIx!"getbit":
        {
            import dreads.bitmap : getbit;

            getbit(ks, args, o);
            break;
        }
    case cmdIx!"bitcount":
        {
            import dreads.bitmap : bitcount;

            bitcount(ks, args, o);
            break;
        }
    case cmdIx!"bitpos":
        {
            import dreads.bitmap : bitpos;

            bitpos(ks, args, o);
            break;
        }
    case cmdIx!"bitop":
        {
            import dreads.bitmap : bitop;

            bitop(ks, args, o, arena);
            break;
        }
    case cmdIx!"bitfield":
    case cmdIx!"bitfield_ro":
        {
            import dreads.bitmap : bitfield;

            bitfield(ks, args, o, arena, name.length == 11);
            break;
        }

        // --- geo ---
    case cmdIx!"geoadd":
        {
            import dreads.geo : geoadd;

            geoadd(ks, args, o);
            break;
        }
    case cmdIx!"geopos":
        {
            import dreads.geo : geopos;

            geopos(ks, args, o);
            break;
        }
    case cmdIx!"geodist":
        {
            import dreads.geo : geodist;

            geodist(ks, args, o);
            break;
        }
    case cmdIx!"geohash":
        {
            import dreads.geo : geohashCmd;

            geohashCmd(ks, args, o);
            break;
        }
    case cmdIx!"geosearch":
        {
            import dreads.geo : geosearch;

            geosearch(ks, args, o, arena);
            break;
        }
    case cmdIx!"geosearchstore":
        {
            import dreads.geo : geosearchstore;

            geosearchstore(ks, args, o, arena);
            break;
        }
    case cmdIx!"georadius":
    case cmdIx!"georadius_ro":
    case cmdIx!"georadiusbymember":
    case cmdIx!"georadiusbymember_ro":
        {
            import dreads.geo : georadius;

            bool byMember = name.length == 17 || name.length == 20;
            bool readOnly = name.length == 12 || name.length == 20;
            georadius(ks, args, o, arena, byMember, readOnly);
            break;
        }

        // --- cursor iteration ---
    case cmdIx!"scan":
        {
            if (args.length == 0)
            {
                arityErr(o, "scan");
                break;
            }
            ulong cursor;
            const(char)[] pat;
            long count;
            const(char)[] typeName;
            if (!parseUlong(args[0].str, cursor))
            {
                repError(o, "ERR invalid cursor");
                break;
            }
            if (auto wrongOpt = parseScanOpts(args[1 .. $], pat, count, false, null, &typeName))
            {
                repError(o, wrongOpt);
                break;
            }
            immutable gfull = globNeedsFull(pat); // the matcher, chosen once
            ObjType wantType;
            bool filterType = typeName.length != 0;
            if (filterType && !typeNameKnown(typeName, wantType))
            {
                repError(o, "ERR unknown type name");
                break;
            }
            auto found = ScanFound(&arena);
            auto now = detNow();
            size_t visited;
            void visit(size_t i) @nogc nothrow
            {
                visited++;
                auto obj = ks.d.valAt(i);
                // a TYPE filter gates the passive expiry: only type-matching
                // expired keys are reaped, a non-matching one is skipped and
                // survives (Redis semantics)
                if (filterType && obj.type != wantType)
                    return;
                auto k = ks.d.keyAt(i);
                if (obj.expireAtMs != 0 && now >= obj.expireAtMs && !gImportSourceActive)
                    ks.lookup(k); // drop it via the lazy-expire path
                else if (pat.length == 0 || (gfull ? globMatchFull(pat, k) : globMatch(pat, k)))
                    found.put(k); // import-source sees expired-but-kept keys
            }

            immutable next = scanSome(cursor, count, visited, (at) => ks.d.scan(at, &visit));
            scanReply(o, next, found.items);
            break;
        }
    case cmdIx!"hscan":
    case cmdIx!"sscan":
        {
            bool isHash = letter(0) == 'H';
            if (args.length < 2)
            {
                arityErr(o, isHash ? "hscan" : "sscan");
                break;
            }
            ulong cursor;
            const(char)[] pat;
            long count;
            bool noValues;
            immutable isCursor = parseUlong(args[1].str, cursor);
            if (auto wrongOpt = isCursor ? parseScanOpts(args[2 .. $], pat, count, isHash, &noValues) : "ERR invalid cursor")
            {
                repError(o, wrongOpt);
                break;
            }
            immutable gfull = globNeedsFull(pat); // the matcher, chosen once
            bool wrong;
            auto obj = ks.lookTyped(args[0].str, isHash ? ObjType.hash : ObjType.set, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            bool withValues = isHash && !noValues;
            auto found = ScanFound(&arena);
            size_t visited;
            void visit(size_t i) @nogc nothrow
            {
                visited++;
                auto k = isHash ? obj.hash.keyAt(i) : obj.set.keyAt(i);
                if (pat.length && !(gfull ? globMatchFull(pat, k) : globMatch(pat, k)))
                    return;
                found.put(k);
                if (withValues) // own scratch per value (they coexist in found)
                    found.put(obj.hash.valAt(i).bytes(arena.allocArray!char(24)));
            }

            immutable next = obj is null ? 0 : scanSome(cursor, count, visited,
                    (at) => isHash ? obj.hash.scan(at, &visit) : obj.set.scan(at, &visit));
            scanReply(o, next, found.items);
            break;
        }
    case cmdIx!"zscan":
        {
            if (args.length < 2)
            {
                arityErr(o, "zscan");
                break;
            }
            ulong cursor;
            const(char)[] pat;
            long count;
            bool noScores;
            immutable isCursor = parseUlong(args[1].str, cursor);
            if (auto wrongOpt = isCursor ? parseScanOpts(args[2 .. $], pat, count, false, &noScores, null, true) : "ERR invalid cursor")
            {
                repError(o, wrongOpt);
                break;
            }
            immutable gfull = globNeedsFull(pat); // the matcher, chosen once
            bool wrong;
            auto obj = ks.lookupTyped(args[0].str, ObjType.zset, wrong);
            if (wrong)
            {
                repWrongType(o);
                break;
            }
            auto found = ScanFound(&arena);
            size_t visited;
            void visit(const(char)[] m, double score) @nogc nothrow
            {
                visited++;
                if (pat.length && !(gfull ? globMatchFull(pat, m) : globMatch(pat, m)))
                    return;
                found.put(m);
                if (!noScores) // text, even where ZSCORE is a number
                {
                    char[40] sb = void;
                    found.put(arena.dupString(fmtDouble(sb, score)));
                }
            }

            immutable next = obj is null ? 0 : scanSome(cursor, count, visited, (at) => obj.zset.scan(at, &visit));
            scanReply(o, next, found.items);
            break;
        }

    default:
        // the Query Engine lives OUTSIDE the hot switch: its cases inside it
        // changed the giant function's codegen (+3 instr/op on INCR, measured)
        if (!dispatchSearch(cmdIdx, ks, args, o, arena))
            unknownCmd(o, name, args);
    }
    return true;
}

/// FT.* (Query Engine) and its internal scatter forms; false = not one of them.
/// FLUSHDB (any db) / FLUSHALL drop every Search index DEFINITION — what
/// redis:8 does on the wire (not just the documents).
pragma(inline, false) private void ftFlushDrop() @nogc nothrow
{
    import dreads.notify : gFtActive;

    if (!gFtActive)
        return;
    import dreads.ftindex : ftDropAllLocal;

    ftDropAllLocal();
}

pragma(inline, false) private bool dispatchSearch(int cmdIdx, ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o,
        ref Arena arena) @nogc nothrow
{
    switch (cmdIdx)
    {
    case cmdIx!"ft.create":
        {
            import dreads.ftindex : ftCreate;

            ftCreate(args, o);
            return true;
        }
    case cmdIx!"ft.search":
        {
            import dreads.ftindex : ftSearch;

            ftSearch(args, o, arena, false);
            return true;
        }
    case cmdIx!"dreads.ftsearchpart":
        {
            // one shard's share of a scattered FT.SEARCH (the router hops the
            // FT.SEARCH under this opcode and merges the partial answers)
            import dreads.ftindex : ftSearch;

            ftSearch(args, o, arena, true);
            return true;
        }
    case cmdIx!"dreads.ftinfopart":
        {
            import dreads.ftindex : ftInfo;

            ftInfo(args, o, true);
            return true;
        }
    case cmdIx!"ft.dropindex":
        {
            import dreads.ftindex : ftDropIndex;

            ftDropIndex(ks, args, o);
            return true;
        }
    case cmdIx!"ft.explain", cmdIx!"ft.explaincli":
        {
            import dreads.ftindex : ftExplain;

            ftExplain(args, o, arena, cmdIdx == cmdIx!"ft.explaincli");
            return true;
        }
    case cmdIx!"ft.aggregate":
        {
            import dreads.ftagg : ftAggregate;

            ftAggregate(args, o, arena, false);
            return true;
        }
    case cmdIx!"ft.alter":
        {
            import dreads.ftindex : ftAlter;

            ftAlter(args, o);
            return true;
        }
    case cmdIx!"ft.aliasadd", cmdIx!"ft.aliasupdate":
        {
            import dreads.ftindex : ftAliasAdd;

            ftAliasAdd(args, o, cmdIdx == cmdIx!"ft.aliasupdate");
            return true;
        }
    case cmdIx!"ft.aliasdel":
        {
            import dreads.ftindex : ftAliasDel;

            ftAliasDel(args, o);
            return true;
        }
    case cmdIx!"ft.aliaslist":
        {
            import dreads.ftindex : ftAliasList;

            ftAliasList(args, o);
            return true;
        }
    case cmdIx!"ft.tagvals":
        {
            import dreads.ftindex : ftTagVals;

            ftTagVals(args, o);
            return true;
        }
    case cmdIx!"ft.dictadd", cmdIx!"ft.dictdel":
        {
            import dreads.ftindex : ftDictAddDel;

            ftDictAddDel(args, o, cmdIdx == cmdIx!"ft.dictdel");
            return true;
        }
    case cmdIx!"ft.dictdump":
        {
            import dreads.ftindex : ftDictDump;

            ftDictDump(args, o);
            return true;
        }
    case cmdIx!"ft.synupdate":
        {
            import dreads.ftindex : ftSynUpdate;

            ftSynUpdate(args, o);
            return true;
        }
    case cmdIx!"ft.syndump":
        {
            import dreads.ftindex : ftSynDump;

            ftSynDump(args, o);
            return true;
        }
    case cmdIx!"ft.synadd":
        o.append("-No longer supported, use FT.SYNUPDATE\r\n");
        return true;
    case cmdIx!"ft.spellcheck", cmdIx!"dreads.ftspellpart":
        {
            import dreads.ftindex : ftSpellCheck;

            ftSpellCheck(args, o, arena, cmdIdx == cmdIx!"dreads.ftspellpart");
            return true;
        }
    case cmdIx!"ft.sugadd":
        {
            import dreads.ftsug : ftSugAdd;

            ftSugAdd(ks, args, o);
            return true;
        }
    case cmdIx!"ft.sugdel":
        {
            import dreads.ftsug : ftSugDel;

            ftSugDel(ks, args, o);
            return true;
        }
    case cmdIx!"ft.suglen":
        {
            import dreads.ftsug : ftSugLen;

            ftSugLen(ks, args, o);
            return true;
        }
    case cmdIx!"ft.sugget":
        {
            import dreads.ftsug : ftSugGet;

            ftSugGet(ks, args, o, arena);
            return true;
        }
    case cmdIx!"ft.add", cmdIx!"ft.safeadd":
        {
            import dreads.ftindex : ftLegacyAdd;

            ftLegacyAdd(ks, args, o);
            return true;
        }
    case cmdIx!"ft.get", cmdIx!"ft.mget":
        {
            import dreads.ftindex : ftLegacyGet;

            ftLegacyGet(ks, args, o, cmdIdx == cmdIx!"ft.mget");
            return true;
        }
    case cmdIx!"ft.del":
        {
            import dreads.ftindex : ftLegacyDel;

            ftLegacyDel(ks, args, o);
            return true;
        }
    case cmdIx!"ft.drop":
        {
            import dreads.ftindex : ftLegacyDrop;

            ftLegacyDrop(ks, args, o);
            return true;
        }
    case cmdIx!"ft.config":
        {
            import dreads.ftconfig : ftConfig;

            ftConfig(args, o);
            return true;
        }
    case cmdIx!"ft.profile":
        {
            // (a sharded server routes FT.PROFILE in server.d: this is the
            // single-shard path)
            import dreads.ftindex : ftProfileInner, ftProfileWrap, ftSearch;
            import dreads.ftagg : ftAggregate, ftHybrid;
            import core.time : MonoTime;

            RVal[] inner;
            if (!ftProfileInner(args, arena, o, inner))
                return true;
            ByteBuffer res;
            scope (exit)
                res.release();
            immutable t0 = MonoTime.currTime;
            if (inner[0].str == "FT.SEARCH")
                ftSearch(inner[1 .. $], res, arena, false);
            else if (inner[0].str == "FT.AGGREGATE")
                ftAggregate(inner[1 .. $], res, arena, false);
            else
                ftHybrid(inner[1 .. $], res, arena, false);
            immutable ms = cast(double)(MonoTime.currTime - t0).total!"usecs" / 1000.0;
            ftProfileWrap(args, res.data, ms, o, arena);
            return true;
        }
    case cmdIx!"ft.hybrid":
        {
            import dreads.ftagg : ftHybrid;

            ftHybrid(args, o, arena, false);
            return true;
        }
    case cmdIx!"dreads.fthybpart":
        {
            // one shard's candidates of a scattered FT.HYBRID (the router fuses
            // them and runs the tail: ftHybridMerge)
            import dreads.ftagg : ftHybrid;

            ftHybrid(args, o, arena, true);
            return true;
        }
    case cmdIx!"dreads.ftaggpart":
        {
            // one shard's rows of a scattered FT.AGGREGATE (the router runs
            // the pipeline over the merged rows: ftAggMerge)
            import dreads.ftagg : ftAggregate;

            ftAggregate(args, o, arena, true);
            return true;
        }
    case cmdIx!"ft.cursor":
        {
            import dreads.ftagg : ftCursor;

            ftCursor(args, o);
            return true;
        }
    case cmdIx!"dreads.ftstatspart":
        {
            import dreads.ftindex : ftStats;

            ftStats(args, o, arena);
            return true;
        }
    case cmdIx!"ft._list":
        {
            import dreads.ftindex : ftList;

            ftList(args, o);
            return true;
        }
    case cmdIx!"ft.info":
        {
            import dreads.ftindex : ftInfo;

            ftInfo(args, o, false);
            return true;
        }
    default:
        return dispatchJson(cmdIdx, ks, args, o, arena);
    }
}

/// JSON.* (RedisJSON, F6); false = not one of them.
pragma(inline, false) private bool dispatchJson(int cmdIdx, ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o,
        ref Arena arena) @nogc nothrow
{
    switch (cmdIdx)
    {
    case cmdIx!"json.arrappend":
        {
            import dreads.jsonops : jsonArrappend;

            jsonArrappend(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.arrindex":
        {
            import dreads.jsonops : jsonArrindex;

            jsonArrindex(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.arrinsert":
        {
            import dreads.jsonops : jsonArrinsert;

            jsonArrinsert(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.arrlen":
        {
            import dreads.jsonops : jsonArrlen;

            jsonArrlen(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.arrpop":
        {
            import dreads.jsonops : jsonArrpop;

            jsonArrpop(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.arrtrim":
        {
            import dreads.jsonops : jsonArrtrim;

            jsonArrtrim(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.clear":
        {
            import dreads.jsonops : jsonClear;

            jsonClear(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.debug":
        {
            import dreads.jsonops : jsonDebug;

            jsonDebug(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.merge":
        {
            import dreads.jsonops : jsonMerge;

            jsonMerge(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.mget":
        {
            import dreads.jsonops : jsonMget;

            jsonMget(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.mset":
        {
            import dreads.jsonops : jsonMset;

            jsonMset(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.numincrby":
        {
            import dreads.jsonops : jsonNumincrby;

            jsonNumincrby(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.nummultby":
        {
            import dreads.jsonops : jsonNummultby;

            jsonNummultby(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.numpowby":
        {
            import dreads.jsonops : jsonNumpowby;

            jsonNumpowby(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.objkeys":
        {
            import dreads.jsonops : jsonObjkeys;

            jsonObjkeys(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.objlen":
        {
            import dreads.jsonops : jsonObjlen;

            jsonObjlen(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.resp":
        {
            import dreads.jsonops : jsonResp;

            jsonResp(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.set":
        {
            import dreads.jsonops : jsonSet;

            jsonSet(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.strappend":
        {
            import dreads.jsonops : jsonStrappend;

            jsonStrappend(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.strlen":
        {
            import dreads.jsonops : jsonStrlen;

            jsonStrlen(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.toggle":
        {
            import dreads.jsonops : jsonToggle;

            jsonToggle(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.type":
        {
            import dreads.jsonops : jsonType;

            jsonType(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.get":
        {
            import dreads.jsonops : jsonGet;

            jsonGet(ks, args, o, arena);
            return true;
        }
    case cmdIx!"json.del":
        {
            import dreads.jsonops : jsonDel;

            jsonDel(ks, args, o, arena, false);
            return true;
        }
    case cmdIx!"json.forget":
        {
            import dreads.jsonops : jsonDel;

            jsonDel(ks, args, o, arena, true);
            return true;
        }
    default:
        return false;
    }
}

// ---------------------------------------------------------------------------
// Command helpers
// ---------------------------------------------------------------------------

private void incrDecr(ref Keyspace ks, scope const(char)[] key, long delta,
        ref ByteBuffer o) @nogc nothrow
{
    bool wrong;
    auto obj = ks.lookupTyped(key, ObjType.str, wrong);
    if (wrong)
    {
        repWrongType(o);
        return;
    }
    long cur = 0;
    if (obj !is null && !obj.str.asInt(cur)) // int-encoded: native, no parse
    {
        char[24] sb = void;
        if (!canonicalInt(obj.str.bytes(sb), cur)) // a string value: strict parse (rejects "007")
        {
            repError(o, "ERR value is not an integer or out of range");
            return;
        }
    }
    bool ovf;
    auto nv = adds(cur, delta, ovf);
    if (ovf)
    {
        repError(o, "ERR increment or decrement would overflow");
        return;
    }
    if (obj !is null)
        obj.str.assignInt(nv); // native int store — no format, no malloc
    else
        ks.setInt(key, nv);
    notifyKeyspaceEvent(NClass.str, "incrby", key); // DECR too, as in Redis
    repInt(o, nv);
}

private void listPop(ref Keyspace ks, const(RVal)[] args, bool fromHead, ref ByteBuffer o) @nogc nothrow
{
    if (args.length < 1 || args.length > 2)
    {
        arityErr(o, fromHead ? "lpop" : "rpop");
        return;
    }
    long howMany = 1;
    bool withCount = args.length == 2;
    if (withCount && (!parseLong(args[1].str, howMany) || howMany < 0))
    {
        repError(o, "ERR value is out of range, must be positive");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.list, wrong);
    if (wrong)
    {
        repWrongType(o);
        return;
    }
    if (obj is null)
    {
        if (withCount)
            repNullArray(o);
        else
            repNullBulk(o);
        return;
    }
    auto n = cast(size_t)(howMany < cast(long) obj.list.length ? howMany : obj.list.length);
    if (withCount)
        repArrayHeader(o, n);
    foreach (_; 0 .. n)
    {
        repBulk(o, fromHead ? obj.list.front : obj.list.back);
        if (fromHead)
            obj.list.popFront();
        else
            obj.list.popBack();
    }
    if (n > 0)
        notifyKeyspaceEvent(NClass.list, fromHead ? "lpop" : "rpop", args[0].str);
    ks.delIfEmpty(args[0].str, obj);
}

package bool parseSide(scope const(char)[] s, out bool left) @nogc nothrow
{
    if (eqICKeyword(s, "LEFT"))
    {
        left = true;
        return true;
    }
    return eqICKeyword(s, "RIGHT");
}

/// LMOVE / RPOPLPUSH. Careful with pointer invalidation: getOrCreate may
/// rehash the keyspace, so the source pointer is not used after it.
private void lmove(ref Keyspace ks, scope const(char)[] src, scope const(char)[] dst,
        bool fromLeft, bool toLeft, ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    bool w1, w2;
    auto s = ks.lookupTyped(src, ObjType.list, w1);
    ks.lookupTyped(dst, ObjType.list, w2);
    if (w1 || w2)
    {
        repWrongType(o);
        return;
    }
    if (s is null)
    {
        repNullBulk(o);
        return;
    }
    auto v = arena.dupString(fromLeft ? s.list.front : s.list.back);
    if (fromLeft)
        s.list.popFront();
    else
        s.list.popBack();
    notifyKeyspaceEvent(NClass.list, fromLeft ? "lpop" : "rpop", src);
    bool w3;
    auto d = ks.getOrCreate(dst, ObjType.list, w3); // s is stale from here on
    if (toLeft)
        d.list.pushFront(v);
    else
        d.list.pushBack(v);
    notifyKeyspaceEvent(NClass.list, toLeft ? "lpush" : "rpush", dst);
    listGrew(dst);
    auto s2 = ks.lookup(src);
    if (s2 !is null)
        ks.delIfEmpty(src, s2);
    repBulk(o, v);
}

/// SPOP: any members, each with the same chance; propagated as SREM of the
/// removed members so the AOF never depends on table layout.
private void spop(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length < 1 || args.length > 2)
    {
        arityErr(o, "spop");
        return;
    }
    long howMany = 1;
    bool withCount = args.length == 2;
    if (withCount && (!parseLong(args[1].str, howMany) || howMany < 0))
    {
        repError(o, "ERR value is out of range, must be positive");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.set, wrong);
    if (wrong)
    {
        repWrongType(o);
        return;
    }
    if (obj is null)
    {
        if (withCount)
            repSetHeader(o, 0);
        else
            repNullBulk(o);
        return;
    }
    auto n = cast(size_t)(howMany < cast(long) obj.set.length ? howMany : obj.set.length);
    auto members = arena.allocArray!(const(char)[])(n);
    size_t got = 0;
    import dreads.obj : gApplying;

    if (gApplying) // raft: the log has the SPOP itself, and the tables of two nodes differ
        foreach (m; obj.set.pick(detNow(), n, arena))
            members[got++] = arena.dupString(m);
    else if (n == obj.set.length)
    {
        foreach (i; 0 .. obj.set.capacity)
            if (obj.set.slotLive(i))
                members[got++] = arena.dupString(obj.set.keyAt(i));
    }
    else
    {
        import dreads.rand : sample;

        foreach (i; sample(n, obj.set.capacity, obj.set.length, (i) => obj.set.slotLive(i), arena))
            members[got++] = arena.dupString(obj.set.keyAt(i));
    }
    if (withCount)
        repSetHeader(o, n);
    foreach (m; members[0 .. n])
        repBulk(o, m);
    propagationOverride.clear();
    repArrayHeader(propagationOverride, n + 2);
    repBulk(propagationOverride, "SREM");
    repBulk(propagationOverride, args[0].str);
    foreach (m; members[0 .. n])
    {
        repBulk(propagationOverride, m);
        obj.set.del(m);
    }
    if (n > 0)
        notifyKeyspaceEvent(NClass.set, "spop", args[0].str);
    ks.delIfEmpty(args[0].str, obj);
}

private void srandmember(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o,
        ref Arena arena) @nogc nothrow
{
    if (args.length < 1 || args.length > 2)
    {
        arityErr(o, "srandmember");
        return;
    }
    long howMany = 1;
    bool withCount = args.length == 2;
    if (withCount && !parseLong(args[1].str, howMany))
    {
        repError(o, "ERR value is not an integer or out of range");
        return;
    }
    if (howMany == long.min) // -howMany would overflow (Redis rejects LLONG_MIN)
    {
        repError(o, "ERR value is out of range");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.set, wrong);
    if (wrong)
    {
        repWrongType(o);
        return;
    }
    if (obj is null || obj.set.length == 0)
    {
        if (withCount)
            repArrayHeader(o, 0);
        else
            repNullBulk(o);
        return;
    }
    import dreads.rand : randBelow, sample;

    // Uniform live slot by REJECTION sampling (re-draw until live). Scanning
    // forward to the next live slot biases toward slots after a run of empties
    // (non-uniform on a sparse hashtable). The set is non-empty (checked above).
    size_t randSlot() @nogc nothrow
    {
        for (;;)
        {
            auto i = randBelow(obj.set.capacity);
            if (obj.set.slotLive(i))
                return i;
        }
    }

    if (!withCount)
    {
        repBulk(o, obj.set.keyAt(randSlot()));
        return;
    }
    // positive count: up to card distinct members; negative: draws with repeats
    bool repeat = howMany < 0;
    auto want = cast(size_t)(repeat ? -howMany : howMany);
    auto n = repeat ? want : (want < obj.set.length ? want : obj.set.length);
    repArrayHeader(o, n);
    if (repeat)
    {
        foreach (_; 0 .. n)
            repBulk(o, obj.set.keyAt(randSlot()));
        return;
    }
    if (n == obj.set.length) // whole set
    {
        foreach (i; 0 .. obj.set.capacity)
            if (obj.set.slotLive(i))
                repBulk(o, obj.set.keyAt(i));
        return;
    }
    foreach (slot; sample(n, obj.set.capacity, obj.set.length, (i) => obj.set.slotLive(i), arena))
        repBulk(o, obj.set.keyAt(slot));
}

/// SINTERCARD, SUNIONCARD, SDIFFCARD (op: 'I', 'U', 'D'). APPROX allows a guess; ours is the number.
private void setCard(ref Keyspace ks, const(RVal)[] args, char op, ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length < 2)
    {
        arityErr(o, op == 'I' ? "sintercard" : op == 'U' ? "sunioncard" : "sdiffcard");
        return;
    }
    long numkeys;
    if (!parseLong(args[0].str, numkeys) || numkeys < 1)
    {
        repError(o, "ERR numkeys should be greater than 0");
        return;
    }
    if (numkeys > args.length - 1)
    {
        repError(o, "ERR Number of keys can't be greater than number of args");
        return;
    }
    long limit = 0;
    auto rest = args[1 + cast(size_t) numkeys .. $];
    for (size_t i = 0; i < rest.length; i++)
    {
        if (op == 'U' && eqICKeyword(rest[i].str, "APPROX"))
            continue;
        if (!eqICKeyword(rest[i].str, "LIMIT") || i + 1 >= rest.length)
        {
            repError(o, "ERR syntax error");
            return;
        }
        if (!parseLong(rest[++i].str, limit) || limit < 0)
        {
            repError(o, "ERR LIMIT can't be negative");
            return;
        }
    }
    auto keys = args[1 .. 1 + cast(size_t) numkeys];
    auto sets = arena.allocArray!(const(SmallSet)*)(keys.length);
    size_t k; // those that are there
    bool empty; // no member can count
    foreach (i, ref a; keys)
    {
        bool wrong;
        auto obj = ks.lookupTyped(a.str, ObjType.set, wrong);
        if (wrong)
        {
            repWrongType(o);
            return;
        }
        if (obj !is null)
            sets[k++] = &obj.set();
        else if (op == 'I' || op == 'D' && i == 0)
            empty = true;
    }
    if (empty || k == 0)
    {
        repInt(o, 0);
        return;
    }
    // of the first set those in all the others, or in none; of a union, of each set those in none before it
    long n = op == 'U' ? cast(long) sets[0].length : 0;
    outer: foreach (of; (op == 'U' ? 1 : 0) .. (op == 'U' ? k : 1))
    {
        auto others = op == 'U' ? sets[0 .. of] : sets[1 .. k];
        if (limit && n >= limit)
            break;
        next: foreach (i; 0 .. sets[of].capacity)
        {
            if (!sets[of].slotLive(i))
                continue;
            auto m = sets[of].keyAt(i);
            foreach (s; others)
                if (s.exists(m) != (op == 'I'))
                    continue next;
            if (++n == limit)
                break outer;
        }
    }
    repInt(o, limit && n > limit ? limit : n);
}

/// SINTERSTORE / SUNIONSTORE / SDIFFSTORE (op: 'I', 'U', 'D').
private void setStore(ref Keyspace ks, const(RVal)[] args, char op,
        ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length < 2)
    {
        arityErr(o, op == 'I' ? "sinterstore" : (op == 'U' ? "sunionstore" : "sdiffstore"));
        return;
    }
    auto srcs = args[1 .. $];
    SmallSet tmp;
    if (op == 'U')
    {
        foreach (ref a; srcs)
        {
            bool wrong;
            auto obj = ks.lookTyped(a.str, ObjType.set, wrong);
            if (wrong)
            {
                tmp.free();
                repWrongType(o);
                return;
            }
            if (obj is null)
                continue;
            foreach (m, ref u; obj.set)
                tmp.set(m, Unit());
        }
    }
    else
    {
        auto others = arena.allocArray!(const(SmallSet)*)(srcs.length - 1);
        const(SmallSet)* base;
        foreach (i, ref a; srcs)
        {
            bool wrong;
            auto obj = ks.lookTyped(a.str, ObjType.set, wrong);
            if (wrong)
            {
                repWrongType(o);
                return;
            }
            auto setp = obj is null ? null : &obj.set();
            if (i == 0)
                base = setp;
            else
                others[i - 1] = setp;
        }
        if (base !is null)
        {
            bool inter = op == 'I';
            outer2: foreach (i; 0 .. base.capacity)
            {
                if (!base.slotLive(i))
                    continue;
                auto m = base.keyAt(i);
                foreach (s; others)
                {
                    bool inOther = s !is null && s.exists(m);
                    if (inter != inOther)
                        continue outer2;
                }
                tmp.set(m, Unit());
            }
        }
    }
    auto card = tmp.length;
    if (card == 0)
    {
        tmp.free();
        if (!ks.del(args[0].str))
            gWriteNoOp = true;
        else
            notifyKeyspaceEvent(NClass.generic, "del", args[0].str);
    }
    else
    {
        RObj obj = RObj.empty(ObjType.set);
        import std.algorithm.mutation : swap;

        swap(obj.set, tmp); // ownership moves into the keyspace
        ks.put(args[0].str, obj);
        notifyKeyspaceEvent(NClass.set,
                op == 'I' ? "sinterstore" : (op == 'U' ? "sunionstore" : "sdiffstore"), args[0].str);
    }
    repInt(o, cast(long) card);
}

/// ZPOPMIN / ZPOPMAX with optional count.
private void zpop(ref Keyspace ks, const(RVal)[] args, bool popMax,
        ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length < 1 || args.length > 2)
    {
        arityErr(o, popMax ? "zpopmax" : "zpopmin");
        return;
    }
    long howMany = 1;
    if (args.length == 2 && (!parseLong(args[1].str, howMany) || howMany < 0))
    {
        repError(o, "ERR value is out of range, must be positive");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.zset, wrong);
    if (wrong)
    {
        repWrongType(o);
        return;
    }
    auto n = obj is null ? 0
        : cast(size_t)(howMany < cast(long) obj.zset.length ? howMany : obj.zset.length);
    // RESP3 nests [member, score] pairs when a count was given; the plain
    // single pop stays a flat [member, score] in both protocols
    bool pairs = gRespProto >= 3 && args.length == 2;
    repArrayHeader(o, pairs ? n : n * 2);
    foreach (_; 0 .. n)
    {
        const(char)[] victim;
        obj.zset.walkRange(0, 1, popMax, (m, s) {
            if (pairs)
                repArrayHeader(o, 2);
            repBulk(o, m);
            repDouble(o, s);
            victim = arena.dupString(m);
            return 0;
        });
        obj.zset.remove(victim);
    }
    if (n > 0)
        notifyKeyspaceEvent(NClass.zset, popMax ? "zpopmax" : "zpopmin", args[0].str);
    if (obj !is null)
        ks.delIfEmpty(args[0].str, obj);
}

/// ZREMRANGEBYRANK (byRank=true) / ZREMRANGEBYSCORE.
private void zremrange(ref Keyspace ks, const(RVal)[] args, bool byRank,
        ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length != 3)
    {
        arityErr(o, byRank ? "zremrangebyrank" : "zremrangebyscore");
        return;
    }
    // validate the range before touching the key (Valkey errors on bad
    // bounds even for a missing key)
    long start, stop;
    double min, max;
    bool minExcl, maxExcl;
    if (byRank)
    {
        if (!parseLong(args[1].str, start) || !parseLong(args[2].str, stop))
        {
            repError(o, "ERR value is not an integer or out of range");
            return;
        }
    }
    else if (!parseScoreBound(args[1].str, min, minExcl)
            || !parseScoreBound(args[2].str, max, maxExcl))
    {
        repError(o, "ERR min or max is not a float");
        return;
    }
    bool wrong;
    auto obj = ks.lookupTyped(args[0].str, ObjType.zset, wrong);
    if (wrong)
    {
        repWrongType(o);
        return;
    }
    if (obj is null)
    {
        repInt(o, 0);
        return;
    }
    import dreads.zsetops : Ranks, scoreRanks;

    Ranks r;
    if (byRank)
    {
        normalizeRange(start, stop, cast(long) obj.zset.length);
        if (start <= stop)
            r = Ranks(cast(size_t) start, cast(size_t) stop + 1);
    }
    else
        r = scoreRanks(obj.zset, min, minExcl, max, maxExcl);
    auto victims = arena.allocArray!(const(char)[])(r.length);
    size_t n = 0;
    obj.zset.walkRange(r.lo, r.length, false, (m, s) {
        victims[n++] = arena.dupString(m);
        return 0;
    });
    foreach (m; victims[0 .. n])
        obj.zset.remove(m);
    if (n > 0)
        notifyKeyspaceEvent(NClass.zset, byRank ? "zremrangebyrank" : "zremrangebyscore", args[0].str);
    ks.delIfEmpty(args[0].str, obj);
    repInt(o, cast(long) n);
}

/// SINTER (inter=true) / SDIFF (inter=false): first set filtered by the rest.
private void setCombine(ref Keyspace ks, const(RVal)[] args, bool inter,
        ref ByteBuffer o, ref Arena arena) @nogc nothrow
{
    if (args.length == 0)
    {
        arityErr(o, inter ? "sinter" : "sdiff");
        return;
    }
    auto others = arena.allocArray!(const(SmallSet)*)(args.length - 1);
    const(SmallSet)* base;
    foreach (i, ref a; args)
    {
        bool wrong;
        auto obj = ks.lookTyped(a.str, ObjType.set, wrong);
        if (wrong)
        {
            repWrongType(o);
            return;
        }
        auto setp = obj is null ? null : &obj.set();
        if (i == 0)
            base = setp;
        else
            others[i - 1] = setp;
    }
    if (base is null)
    {
        repSetHeader(o, 0);
        return;
    }
    bool keepMember(const(char)[] m) @nogc nothrow
    {
        foreach (s; others)
        {
            bool inOther = s !is null && s.exists(m);
            if (inter != inOther)
                return false;
        }
        return true;
    }

    size_t n = 0;
    foreach (i; 0 .. base.capacity)
    {
        if (base.slotLive(i) && keepMember(base.keyAt(i)))
            n++;
    }
    repSetHeader(o, n); // SINTER/SDIFF are sets -> ~N in RESP3
    foreach (i; 0 .. base.capacity)
    {
        if (base.slotLive(i) && keepMember(base.keyAt(i)))
            repBulk(o, base.keyAt(i));
    }
}

private void setUnion(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    if (args.length == 0)
    {
        arityErr(o, "sunion");
        return;
    }
    SmallSet acc;
    scope (exit)
        acc.free();
    foreach (ref a; args)
    {
        bool wrong;
        auto obj = ks.lookTyped(a.str, ObjType.set, wrong);
        if (wrong)
        {
            repWrongType(o);
            return;
        }
        if (obj is null)
            continue;
        if (acc.length == 0)
        {
            acc.free();
            acc = obj.set.dup; // (owned by `acc` alone, freed above)
            continue;
        }
        foreach (m, ref u; obj.set)
            acc.set(m, Unit());
    }
    repSetHeader(o, acc.length); // SUNION is a set -> ~N in RESP3
    foreach (m, ref u; acc)
        repBulk(o, m);
}

// ---------------------------------------------------------------------------
// Stream helpers
// ---------------------------------------------------------------------------

enum TrimKind : ubyte
{
    none,
    maxlen,
    minid
}

/// MAXLEN|MINID [~|=] threshold [LIMIT n] [KEEPREF|DELREF|ACKED], of XADD and XTRIM. The ~ form only
/// allows LIMIT: we always trim exactly.
struct TrimSpec
{
@nogc nothrow:
    TrimKind kind;
    Refs refs;
    bool approx, hasRefs, hasLimit;
    size_t maxlen; // for MAXLEN
    StreamID minid; // for MINID
    size_t limit; // LIMIT n (0 = unlimited)

    /// Whether args[i] is one of these; then i is after it, or `wrong` says what is.
    bool parse(const(RVal)[] args, ref size_t i, out string wrong)
    {
        immutable w = wordOf(args[i].str), last = i + 1 == args.length;
        if (!hasRefs && (w.is_!"KEEPREF" || w.is_!"DELREF" || w.is_!"ACKED"))
        {
            hasRefs = true;
            refs = w.is_!"KEEPREF" ? Refs.keep : w.is_!"DELREF" ? Refs.drop : Refs.acked;
            i++;
            return true;
        }
        if (last)
            return false;
        long n;
        if (w.is_!"LIMIT")
        {
            if (!parseLong(args[i + 1].str, n))
                wrong = "ERR value is not an integer or out of range";
            else if (n < 0)
                wrong = "ERR The LIMIT argument must be >= 0.";
            hasLimit = true;
            limit = cast(size_t) n;
            i += 2;
            return true;
        }
        immutable byLength = w.is_!"MAXLEN";
        if (!byLength && !w.is_!"MINID")
            return false;
        if (kind != TrimKind.none)
        {
            wrong = "ERR syntax error, MAXLEN and MINID options at the same time are not compatible";
            return true;
        }
        kind = byLength ? TrimKind.maxlen : TrimKind.minid;
        i++;
        if (i + 1 < args.length && (args[i].str == "~" || args[i].str == "="))
            approx = args[i++].str == "~";
        if (!byLength)
            wrong = parseStreamId(args[i].str, 0, minid) ? null : "ERR Invalid stream ID specified as stream command argument";
        else if (!parseLong(args[i].str, n))
            wrong = "ERR value is not an integer or out of range";
        else if (n < 0)
            wrong = "ERR The MAXLEN argument must be >= 0.";
        maxlen = cast(size_t) n;
        i++;
        return true;
    }

    /// What is wrong with them together, or null.
    string together() const
    {
        return !hasLimit || approx ? null : kind == TrimKind.none
            ? "ERR syntax error, LIMIT cannot be used without specifying a trimming strategy"
            : "ERR syntax error, LIMIT cannot be used without the special ~ option";
    }

    /// Trims; how many entries went.
    size_t opCall(ref Stream st) const
    {
        final switch (kind)
        {
        case TrimKind.none:
            return 0;
        case TrimKind.maxlen:
            return st.trimMaxLen(maxlen, limit, refs);
        case TrimKind.minid:
            return st.trimMinId(minid, limit, refs);
        }
    }
}

/// "ms" or "ms-seq"; a bare "ms" gets seqDefault.
private bool parseStreamId(scope const(char)[] s, ulong seqDefault, out StreamID id) @nogc nothrow
{
    size_t dash = size_t.max;
    foreach (i, c; s)
    {
        if (c == '-' && i > 0)
        {
            dash = i;
            break;
        }
    }
    ulong ms, seq;
    if (dash == size_t.max)
    {
        if (!parseUlong(s, ms))
            return false;
        id = StreamID(ms, seqDefault);
        return true;
    }
    if (!parseUlong(s[0 .. dash], ms))
        return false;
    if (!parseUlong(s[dash + 1 .. $], seq))
        return false;
    id = StreamID(ms, seq);
    return true;
}

/// XRANGE bounds: "-" and "+" specials; bare "ms" is inclusive on both ends; the
/// `(id` prefix makes the bound exclusive (start: smallest id > A; end: largest
/// id < B — saturating at the min/max sentinels).
private bool parseRangeId(scope const(char)[] s, bool isStart, out StreamID id) @nogc nothrow
{
    if (s.length > 0 && s[0] == '(')
    {
        auto inner = s[1 .. $];
        if (inner == "-" || inner == "+") // the specials can't be made exclusive
            return false;
        StreamID base;
        if (!parseStreamId(inner, isStart ? 0 : ulong.max, base))
            return false;
        if (isStart) // smallest id strictly greater than base
        {
            if (base == StreamID(ulong.max, ulong.max))
                return false; // nothing above the maximum id
            id = base.seq != ulong.max ? StreamID(base.ms, base.seq + 1)
                : StreamID(base.ms + 1, 0);
        }
        else // largest id strictly less than base
        {
            if (base == StreamID(0, 0))
                return false; // nothing below 0-0
            id = base.seq != 0 ? StreamID(base.ms, base.seq - 1)
                : StreamID(base.ms - 1, ulong.max);
        }
        return true;
    }
    if (s == "-")
    {
        id = StreamID.minId;
        return true;
    }
    if (s == "+")
    {
        id = StreamID.maxId;
        return true;
    }
    return parseStreamId(s, isStart ? 0 : ulong.max, id);
}

private import dreads.streamops : repStreamId;

/// *2 [id][*2k f1 v1 ...]
private void repEntry(ref ByteBuffer o, StreamID id, const(FieldPair)[] pairs) @nogc nothrow
{
    repArrayHeader(o, 2);
    repStreamId(o, id);
    repArrayHeader(o, pairs.length * 2);
    foreach (ref p; pairs)
    {
        repBulk(o, p.field);
        repBulk(o, p.value);
    }
}

/// [MATCH pat] [COUNT n] [NOVALUES] tail options of the SCAN family: what is wrong with them, or null.
private string parseScanOpts(const(RVal)[] opts, out const(char)[] pat, out long count,
        bool allowNoValues, bool* noValues = null, const(char)[]* typeOut = null,
        bool allowNoScores = false) @nogc nothrow
{
    count = 10;
    size_t i = 0;
    while (i < opts.length)
    {
        if (eqICKeyword(opts[i].str, "MATCH") && i + 1 < opts.length)
        {
            pat = opts[i + 1].str;
            i += 2;
        }
        else if (eqICKeyword(opts[i].str, "COUNT") && i + 1 < opts.length)
        {
            if (!parseLong(opts[i + 1].str, count))
                return "ERR value is not an integer or out of range";
            if (count < 1)
                return "ERR syntax error";
            i += 2;
        }
        else if (allowNoValues && noValues !is null && eqICKeyword(opts[i].str, "NOVALUES"))
        {
            *noValues = true;
            i++;
        }
        else if (allowNoScores && noValues !is null && eqICKeyword(opts[i].str, "NOSCORES"))
        {
            *noValues = true; // ZSCAN: omit the score column, mirror NOVALUES
            i++;
        }
        else if (typeOut !is null && eqICKeyword(opts[i].str, "TYPE") && i + 1 < opts.length)
        {
            *typeOut = opts[i + 1].str;
            i += 2;
        }
        else
            return "ERR syntax error";
    }
    return null;
}

/// The `TYPE x` filter name matching an object's type, or false for the
/// six type names Redis knows (so an unknown name can be rejected distinctly).
private bool typeNameKnown(scope const(char)[] name, out ObjType t) @nogc nothrow
{
    if (eqICKeyword(name, "STRING")) { t = ObjType.str; return true; }
    if (eqICKeyword(name, "LIST")) { t = ObjType.list; return true; }
    if (eqICKeyword(name, "SET")) { t = ObjType.set; return true; }
    if (eqICKeyword(name, "ZSET")) { t = ObjType.zset; return true; }
    if (eqICKeyword(name, "HASH")) { t = ObjType.hash; return true; }
    if (eqICKeyword(name, "STREAM")) { t = ObjType.stream; return true; }
    if (eqICKeyword(name, "VECTORSET")) { t = ObjType.vectorset; return true; }
    if (name == "ReJSON-RL") { t = ObjType.json; return true; }
    if (name == "trietype0") { t = ObjType.sug; return true; }
    return false;
}

/// What a scan found. As many as there are: COUNT is anything a client likes to send.
private struct ScanFound
{
    private Arena* arena;
    private const(char)[][] room;
    private size_t n;

    void put(const(char)[] s) @nogc nothrow
    {
        if (n == room.length)
            widen();
        (() @trusted => room.ptr[n] = s)(); // (n < room.length: just looked)
        n++;
    }

    pragma(inline, false)
    private void widen() @nogc nothrow
    {
        auto more = arena.allocArray!(const(char)[])(n ? 2 * n : 32);
        more[0 .. n] = room[];
        room = more;
    }

    const(char)[][] items() @nogc nothrow
    {
        return room[0 .. n];
    }
}

/// Calls of `scan` from `cursor` on until about `count` were `visited`. In a table
/// that is nearly empty no more than ten places for each: it would keep the others waiting.
private ulong scanSome(ulong cursor, long count, ref const size_t visited,
        scope ulong delegate(ulong) @nogc nothrow scan) @nogc nothrow
{
    size_t places;
    do
    {
        cursor = scan(cursor);
        places++;
    }
    while (cursor != 0 && visited < count && places / 10 < count);
    return cursor;
}

/// *2 [next-cursor][items...]
private void scanReply(ref ByteBuffer o, ulong nextCursor, const(const(char)[])[] items) @nogc nothrow
{
    repArrayHeader(o, 2);
    repBulkNum(o, nextCursor);
    repArrayHeader(o, items.length);
    foreach (it; items)
        repBulk(o, it);
}

public bool eqICKeyword(scope const(char)[] s, scope const(char)[] upper) @nogc nothrow
{
    if (s.length != upper.length)
        return false;
    foreach (i, c; s)
    {
        auto u = c >= 'a' && c <= 'z' ? cast(char)(c - 32) : c;
        if (u != upper[i])
            return false;
    }
    return true;
}

/// The subcommands of DEBUG that redis or valkey have; most do nothing here and say OK. `n`: how many words
/// with it.
public bool debugKnown(scope const(char)[] sub, size_t n) @nogc nothrow
{
    if (eqICKeyword(sub, "SLEEP"))
        return n == 2;
    if (eqICKeyword(sub, "STRINGMATCH-LEN"))
        return n == 3;
    if (eqICKeyword(sub, "POPULATE"))
        return n >= 2 && n <= 4;
    if (eqICKeyword(sub, "OBJECT"))
        return n == 2;
    if (eqICKeyword(sub, "DIGEST"))
        return n == 1;
    static foreach (k; ["SET-ACTIVE-EXPIRE", "DIGEST-VALUE", "RELOAD", "LOADAOF",
            "SET-SKIP-CHECKSUM-VALIDATION", "QUICKLIST-PACKED-THRESHOLD", "LOG", "PAUSE-CRON", "PAUSE-AFTER-FORK", "PROTOCOL",
            "HTSTATS", "HTSTATS-KEY", "HASHTABLE", "REPLYBUFFER", "REPLYBUFFER-PEAK-RESET-TIME", "SET-DISABLE-DENY-SCRIPTS", "DICT-RESIZING",
            "HASHTABLE-CAN-ABORT-RESIZE", "REPLICATE", "CLIENT-ENFORCE-REPLY-LIST", "CHANGE-REPL-ID", "LISTPACK", "QUICKLIST", "MALLCTL",
            "MALLCTL-STR", "BIO-DRAIN", "BIO-THREAD-ID", "DROP-CLUSTER-PACKET-FILTER", "CLOSE-CLUSTER-LINK-ON-PACKET-DROP",
            "DISABLE-CLUSTER-RECONNECTION", "DISABLE-CLUSTER-RANDOM-PING", "CLUSTERLINK", "CLUSTER-FAILOVER-DELAY", "CLUSTER-REPLICA-PRIORITY",
            "SLOTMIGRATION", "DELAY-RDB-CLIENT-FREE-SECONDS", "DICT-STATS", "STRUCTSIZE", "SCRIPT", "OOM", "ASSERT", "CONFIG-REWRITE-FORCE-ALL",
            "STRINGMATCH", "REPL-PAUSE", "DUPLICATE", "HELP"])
        if (eqICKeyword(sub, k))
            return true;
    return false;
}

/// Whether this can be the id of a new entry (`*` is); else said why not. With IDMP it cannot be chosen.
private bool xaddId(scope const(char)[] s, bool idmp, ref ByteBuffer o) @nogc nothrow
{
    ulong ms;
    StreamID id;
    immutable seqLeft = s.length >= 2 && s[$ - 2 .. $] == "-*";
    if (seqLeft ? !parseUlong(s[0 .. $ - 2], ms) : !parseStreamId(s, 0, id))
        repError(o, "ERR Invalid stream ID specified as stream command argument");
    else if (idmp)
        repError(o, "ERR syntax error, IDMP/IDMPAUTO can be used only with auto-generated IDs");
    else
        return true;
    return false;
}

/// XREAD [COUNT n] [MAXCOUNT n] [MAXSIZE bytes] STREAMS key [key ...] id [id ...] — non-blocking only.
/// Entries strictly greater than the given id; "$" means the stream's lastId.
private void xread(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    import dreads.streamops : ReadLimits;

    size_t i = 0;
    size_t limit = 0;
    ReadLimits lim;
    while (i < args.length && !eqICKeyword(args[i].str, "STREAMS"))
    {
        if (eqICKeyword(args[i].str, "COUNT") && i + 1 < args.length)
        {
            long n;
            if (!parseLong(args[i + 1].str, n))
            {
                repError(o, "ERR value is not an integer or out of range");
                return;
            }
            limit = n < 0 ? 0 : cast(size_t) n; // (0: all)
            i += 2;
        }
        else if (eqICKeyword(args[i].str, "MAXCOUNT") || eqICKeyword(args[i].str, "MAXSIZE"))
        {
            if (!lim.parse(args[i .. $], o))
                return;
            lim.resp3 = gRespProto >= 3;
            i += 2;
        }
        else if (eqICKeyword(args[i].str, "BLOCK") && i + 1 < args.length)
        {
            // dispatch-level XREAD serves scripts and replay, where waiting
            // is impossible: validate the timeout, then one immediate attempt
            long ms;
            if (!parseLong(args[i + 1].str, ms) || ms < 0)
            {
                repError(o, ms < 0 ? "ERR timeout is negative" : "ERR timeout is not an integer or out of range");
                return;
            }
            i += 2;
        }
        else if (eqICKeyword(args[i].str, "CLAIM"))
        {
            repError(o, "ERR The CLAIM option is only supported by XREADGROUP. You called XREAD instead.");
            return;
        }
        else if (eqICKeyword(args[i].str, "NOACK"))
        {
            repError(o, "ERR The NOACK option is only supported by XREADGROUP. You called XREAD instead.");
            return;
        }
        else if (eqICKeyword(args[i].str, "GROUP"))
        {
            repError(o, "ERR The GROUP option is only supported by XREADGROUP. You called XREAD instead.");
            return;
        }
        else
        {
            repError(o, "ERR syntax error");
            return;
        }
    }
    if (i + 1 >= args.length)
    {
        repError(o, "ERR syntax error");
        return;
    }
    auto rest = args[i + 1 .. $];
    if (rest.length % 2 != 0)
    {
        repError(o,
                "ERR Unbalanced 'xread' list of streams: for each stream key an ID, '+', or '$' must be specified.");
        return;
    }
    auto half = rest.length / 2;
    if (!lim.fits(limit, o))
        return;

    const(RObj)* only; // of one stream: it need not be looked for twice

    // resolve the exclusive start id per stream and count streams with data.
    // `lastOnly` (the `+` selector) asks for just the final entry.
    bool startFor(size_t k, out StreamID start, out const(RObj)* obj, out bool lastOnly) @nogc nothrow
    {
        lastOnly = false;
        bool wrong;
        obj = half == 1 ? only : ks.lookupTyped(rest[k].str, ObjType.stream, wrong);
        if (wrong || obj is null)
            return false; // wrong type surfaces below; missing stream has no data
        auto spec = rest[half + k].str;
        if (spec == "+")
        {
            if (obj.stream.length == 0)
                return false;
            start = obj.stream.lastId; // inclusive: the last entry itself
            lastOnly = true;
            return true;
        }
        StreamID after;
        if (spec == "$")
            after = obj.stream.lastId;
        else if (!parseStreamId(spec, 0, after))
            return false;
        // strictly greater: bump to the next possible id
        start = after.seq == ulong.max ? StreamID(after.ms + 1, 0) : StreamID(after.ms,
                after.seq + 1);
        return true;
    }

    // validate every id and stream type upfront (errors beat partial replies)
    foreach (k; 0 .. half)
    {
        auto spec = rest[half + k].str;
        StreamID ignored;
        if (spec == ">")
        {
            repError(o, "ERR The > ID can be specified only when calling XREADGROUP using the GROUP <group> <consumer> option.");
            return;
        }
        if (spec != "$" && spec != "+" && !parseStreamId(spec, 0, ignored))
        {
            repError(o, "ERR Invalid stream ID specified as stream command argument");
            return;
        }
        bool wrong;
        only = ks.lookTyped(rest[k].str, ObjType.stream, wrong);
        if (wrong)
        {
            repWrongType(o);
            return;
        }
    }

    size_t withData = 0;
    foreach (k; 0 .. half)
    {
        StreamID start;
        const(RObj)* obj;
        bool lastOnly;
        if (startFor(k, start, obj, lastOnly) && obj.stream.entriesFrom(start, 1).length)
            withData++;
    }
    if (withData == 0)
    {
        repNullArray(o);
        return;
    }
    if (lim.on)
    {
        ByteBuffer streams; // (how many there are is known after)
        withData = 0;
        foreach (k; 0 .. half)
        {
            if (!lim.room)
                break;
            StreamID start;
            const(RObj)* obj;
            bool lastOnly;
            if (!startFor(k, start, obj, lastOnly))
                continue;
            auto es = obj.stream.entriesFrom(start, lastOnly ? 1 : limit);
            if (es.length == 0)
                continue;
            size_t n;
            lim.open(rest[k].str);
            for (; n < es.length && lim.room; n++)
                lim.took(es[n].id, es[n].pairs[0 .. es[n].npairs]);
            lim.close(n);
            withData++;
            repStreamHead(streams, rest[k].str, n);
            foreach (ref e; es[0 .. n])
                repEntry(streams, e.id, e.pairs[0 .. e.npairs]);
        }
        repStreamsHeader(o, withData);
        o.append(streams.data);
        return;
    }
    repStreamsHeader(o, withData);
    foreach (k; 0 .. half)
    {
        StreamID start;
        const(RObj)* obj;
        bool lastOnly;
        if (!startFor(k, start, obj, lastOnly))
            continue;
        auto es = obj.stream.entriesFrom(start, lastOnly ? 1 : limit); // `+`: only the last entry
        if (es.length == 0)
            continue;
        repStreamHead(o, rest[k].str, es.length);
        foreach (ref e; es)
            repEntry(o, e.id, e.pairs[0 .. e.npairs]);
    }
}

/// MEMORY USAGE key | DOCTOR | STATS (approximate accounting).
private void memoryCmd(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    if (args.length == 0)
    {
        repError(o, "ERR wrong number of arguments for 'memory' command");
        return;
    }
    if (eqICKeyword(args[0].str, "USAGE"))
    {
        if (args.length < 2)
        {
            arityErr(o, "memory usage");
            return;
        }
        long samples; // (all is counted, whatever it says)
        if (args.length > 2 && (args.length != 4 || !eqICKeyword(args[2].str, "SAMPLES")))
        {
            repError(o, "ERR syntax error");
            return;
        }
        if (args.length > 2 && (!parseLong(args[3].str, samples) || samples < 0))
        {
            repError(o, samples < 0 ? "ERR syntax error" : "ERR value is not an integer or out of range");
            return;
        }
        auto obj = ks.lookup(args[1].str);
        if (obj is null)
        {
            repNullBulk(o);
            return;
        }
        // rough estimate: payload bytes + fixed per-entry overheads
        long bytes = cast(long) args[1].str.length + 56;
        final switch (obj.type)
        {
        case ObjType.str:
            bytes += obj.str.len();
            break;
        case ObjType.list:
            foreach (v; obj.list)
                bytes += v.length + 48;
            break;
        case ObjType.hash:
            foreach (i; 0 .. obj.hash.capacity)
            {
                if (obj.hash.slotLive(i))
                    bytes += obj.hash.keyAt(i).length + obj.hash.valAt(i).len() + 64;
            }
            break;
        case ObjType.set:
            foreach (i; 0 .. obj.set.capacity)
            {
                if (obj.set.slotLive(i))
                    bytes += obj.set.keyAt(i).length + 48;
            }
            break;
        case ObjType.zset:
            obj.zset.walkRange(0, obj.zset.length, false, (m, s) {
                bytes += m.length + 80;
                return 0;
            });
            break;
        case ObjType.stream:
            import dreads.stream : StreamID;

            obj.stream.walkRange(StreamID.minId, StreamID.maxId, 0, (id, pairs) {
                bytes += 40;
                foreach (ref p; pairs)
                    bytes += p.field.length + p.value.length + 32;
                return 0;
            });
            break;
        case ObjType.vectorset:
            if (auto c = obj.vset.c)
            {
                import dreads.vectorset : VNode;

                // rows + node table at capacity, the projection matrix, and the
                // live names/attributes plus a name->id map slot each
                bytes += cast(long)(cast(size_t) c.rowCap * obj.vset.stride + c.nodes.length * VNode.sizeof
                        + c.proj.length * float.sizeof + c.freeIds.length * uint.sizeof);
                foreach (ref n; c.nodes[0 .. c.top])
                    if (n.live)
                        bytes += cast(long)(n.name.length + n.attr.length + 48);
            }
            break;
        case ObjType.json:
            {
                import dreads.json : jmemory;

                if (obj.jdoc !is null)
                    bytes += cast(long) jmemory(obj.jdoc);
                break;
            }        case ObjType.sug:
            if (obj.sug !is null)
                bytes += cast(long) obj.sug.memory();
            break;
        }
        repInt(o, bytes);
        return;
    }
    if (eqICKeyword(args[0].str, "DOCTOR"))
    {
        repBulk(o, "Sam, I detected a few issues in this dreads instance memory implants:\n\n * Everything looks fine.\n");
        return;
    }
    if (eqICKeyword(args[0].str, "STATS"))
    {
        repMapHeader(o, 1);
        repBulk(o, "keys.count");
        repInt(o, cast(long) ks.length);
        return;
    }
    if (eqICKeyword(args[0].str, "PURGE")) // (nothing to give back by hand)
    {
        repSimple(o, "OK");
        return;
    }
    if (args.length && eqICKeyword(args[0].str, "HELP"))
    {
        repHelp!"MEMORY"(o);
        return;
    }
    repUnknownSubcommand(o, "MEMORY", args.length ? args[0].str : "");
}

/// The encoding name dreads reports for an object (its real, single encoding
/// per type — not Redis's size-tiered listpack/intset/quicklist tiers).
public const(char)[] objEncoding(const RObj* obj) @nogc nothrow
{
    final switch (obj.type)
    {
    case ObjType.str:
        // real, storage-backed encoding — matches Redis's OBJECT ENCODING: int
        // (long), embstr (fresh short string), raw (long or mutated).
        final switch (obj.str.encoding())
        {
        case ValKind.embstr:
            return "embstr";
        case ValKind.i64:
            return "int";
        case ValKind.raw:
        case ValKind.f64:
        case ValKind.nul:
        case ValKind.big:
            return "raw";
        }
    case ObjType.list:
        {
            // Storage is one DList either way; the reported tier follows
            // Valkey's conversion rule (t_list.c listTypeTryConvertListpack):
            // listpack until quicklistNodeExceedsLimit(fill, lpBytes, count).
            import dreads.config : gConfig;

            size_t lpBytes = 7; // listpack header + terminator
            foreach (v; obj.list)
            {
                auto entry = v.length + (v.length < 64 ? 1 : v.length < 4096 ? 2 : 5);
                entry += entry < 128 ? 1 : entry < 16_384 ? 2 : 5; // backlen
                lpBytes += entry;
            }
            auto fill = gConfig.listMaxListpackSize;
            if (fill == 0)
                fill = 1; // Valkey treats a 0 count-limit as 1
            bool small;
            if (fill >= 0)
            {
                enum sizeSafetyLimit = 8192;
                small = obj.list.length <= cast(ulong) fill && lpBytes <= sizeSafetyLimit;
            }
            else
            {
                static immutable size_t[5] optLevel = [4096, 8192, 16_384, 32_768, 65_536];
                auto idx = cast(size_t)(-fill - 1);
                small = lpBytes <= optLevel[idx > 4 ? 4 : idx];
            }
            return small ? "listpack" : "quicklist";
        }
    case ObjType.hash:
        return obj.hash.encoding(); // listpack | hashtable (real state)
    case ObjType.set:
        return obj.set.encoding(); // intset | listpack | hashtable (real state)
    case ObjType.zset:
        return obj.zset.encoding(); // listpack | skiplist (real state)
    case ObjType.stream:
        return "stream";
    case ObjType.vectorset:
        return "vectorset";
    case ObjType.json, ObjType.sug:
        return "raw"; // (redis:8 reports a module value so)
    }
}

/// Build the DUMP payload (RDB value + version + CRC64 footer) for `key` into
/// `payload`. Returns false if the key is missing or its type can't be
/// serialized. Shared by the DUMP command and MIGRATE (option 2: DUMP->RESTORE).
public bool dumpKeyPayload(ref Keyspace ks, scope const(char)[] key, ref Arena arena,
    ref ByteBuffer payload) @nogc nothrow
{
    auto obj = ks.lookup(key, false); // introspection: don't count as access
    if (obj is null)
        return false;
    static ByteBuffer cmds; // TLS scratch: the value-only rebuild commands
    cmds.clear();
    dumpKey(cmds, key, obj, true);
    payload.clear();
    if (!commandsToRdb(cmds.data, arena, payload))
        return false;
    appendFooter(payload);
    return true;
}

/// Parsed form of a MIGRATE command line. `err` is null on success, else the
/// exact client-facing error string.
public struct MigrateArgs
{
    const(char)[] host;
    long port, destdb, timeout;
    bool copy, replace, hasAuth;
    const(char)[] authUser, authPw;
    const(char)[] singleKey; // single-key form (empty when KEYS is used)
    const(RVal)[] keyList; // multi-key form (empty when single-key)
    string err;
}

/// Parse `MIGRATE host port key destdb timeout [COPY] [REPLACE]
/// [AUTH pw | AUTH2 user pw] [KEYS k...]`. Pure: no I/O, no keyspace access —
/// the DUMP/RESTORE round-trip is the server layer's job. Returns false with
/// `.err` set to the exact client-facing error on any malformed input.
public bool parseMigrateArgs(const(RVal)[] arr, out MigrateArgs m) @nogc nothrow
{
    if (arr.length < 6)
    {
        m.err = "ERR wrong number of arguments for 'migrate' command";
        return false;
    }
    m.host = arr[1].str;
    if (!parseLong(arr[2].str, m.port) || !parseLong(arr[4].str, m.destdb)
        || !parseLong(arr[5].str, m.timeout))
    {
        m.err = "ERR value is not an integer or out of range";
        return false;
    }
    for (size_t i = 6; i < arr.length;)
    {
        auto opt = arr[i].str;
        if (eqICKeyword(opt, "COPY"))
            m.copy = true, i++;
        else if (eqICKeyword(opt, "REPLACE"))
            m.replace = true, i++;
        else if (eqICKeyword(opt, "AUTH") && i + 1 < arr.length)
            m.hasAuth = true, m.authPw = arr[i + 1].str, i += 2;
        else if (eqICKeyword(opt, "AUTH2") && i + 2 < arr.length)
            m.hasAuth = true, m.authUser = arr[i + 1].str, m.authPw = arr[i + 2].str, i += 3;
        else if (eqICKeyword(opt, "KEYS"))
        {
            m.keyList = arr[i + 1 .. $];
            break;
        }
        else
        {
            m.err = "ERR syntax error";
            return false;
        }
    }
    m.singleKey = arr[3].str;
    if (m.keyList.length == 0)
    {
        if (m.singleKey.length == 0)
        {
            m.err = "ERR wrong number of arguments for 'migrate' command";
            return false;
        }
    }
    else if (m.singleKey.length != 0)
    {
        m.err = "ERR When using MIGRATE KEYS option, the key argument"
            ~ " must be set to the empty string";
        return false;
    }
    return true;
}

/// An LFU maxmemory policy ("allkeys-lfu" / "volatile-lfu") tracks access
/// frequency rather than recency.
public bool isLfuPolicy(scope const(char)[] p) @nogc nothrow
{
    return p.length >= 3 && p[$ - 3 .. $] == "lfu";
}

/// OBJECT ENCODING/REFCOUNT/IDLETIME/FREQ (introspection; reports OUR encodings).
private void objectCmd(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o) @nogc nothrow
{
    if (args.length == 1 && eqICKeyword(args[0].str, "HELP"))
    {
        repHelp!"OBJECT"(o);
        return;
    }
    if (args.length != 2)
    {
        repError(o, "ERR wrong number of arguments for 'object' command");
        return;
    }
    auto obj = ks.look(args[1].str, false); // introspection: no access for LRU
    if (obj is null)
    {
        repNullBulk(o);
        return;
    }
    import dreads.config : gConfig;

    // LRU and LFU share obj.lruSecs (mutually exclusive, like Redis's obj->lru):
    // under an LFU policy it holds the access-frequency counter, otherwise the
    // last-access clock. IDLETIME is meaningful only under non-LFU and FREQ only
    // under LFU.
    immutable lfu = isLfuPolicy(gConfig.maxmemoryPolicy);
    auto sub = args[0].str;
    if (eqICKeyword(sub, "ENCODING"))
        repBulk(o, objEncoding(obj));
    else if (eqICKeyword(sub, "REFCOUNT"))
        repInt(o, 1);
    else if (eqICKeyword(sub, "IDLETIME"))
    {
        import dreads.obj : LFU_STAMPS, lruClock;

        if (lfu)
            repError(o, "ERR An LFU maxmemory policy is selected, idle time not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.");
        else
            repInt(o, lruClock >= obj.lruSecs && obj.lruSecs >= LFU_STAMPS ? lruClock - obj.lruSecs : 0);
    }
    else if (eqICKeyword(sub, "FREQ"))
    {
        if (!lfu)
            repError(o, "ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.");
        else
        {
            import dreads.obj : lfuCount;

            repInt(o, lfuCount(obj.lruSecs));
        }
    }
    else
        repUnknownSubcommand(o, "OBJECT", sub);
}

// ---------------------------------------------------------------------------
// Expiry helpers
// ---------------------------------------------------------------------------

/// Resolves an expire argument to absolute epoch ms, checking for overflow.
package bool resolveExpireMs(long v, bool isSec, bool isRel, ref long absMs) @nogc nothrow
{
    import core.checkedint : adds, muls;

    bool ovf;
    long ms = isSec ? muls(v, 1000, ovf) : v;
    if (isRel)
        ms = adds(ms, cast(long) detNow(), ovf);
    if (ovf)
        return false;
    absMs = ms;
    return true;
}

private void propagatePexpireat(scope const(char)[] key, ulong absMs) @nogc nothrow
{
    propagationOverride.clear();
    repArrayHeader(propagationOverride, 3);
    repBulk(propagationOverride, "PEXPIREAT");
    repBulk(propagationOverride, key);
    repBulkNum(propagationOverride, absMs);
}

private void propagatePersist(scope const(char)[] key) @nogc nothrow
{
    propagationOverride.clear();
    repArrayHeader(propagationOverride, 2);
    repBulk(propagationOverride, "PERSIST");
    repBulk(propagationOverride, key);
}

/// SET with any option is logged canonically: SET key val [PXAT absMs].
package void propagateSet(scope const(char)[] key, scope const(char)[] val, ulong absMs) @nogc nothrow
{
    propagationOverride.clear();
    repArrayHeader(propagationOverride, absMs != 0 ? 5 : 3);
    repBulk(propagationOverride, "SET");
    repBulk(propagationOverride, key);
    repBulk(propagationOverride, val);
    if (absMs != 0)
    {
        repBulk(propagationOverride, "PXAT");
        repBulkNum(propagationOverride, absMs);
    }
}

/// Apply a stream of rebuild commands (RESTORE's decoded RDB) against the
/// keyspace, discarding replies. Re-enters `dispatch` per command — single event
/// loop, no yield, so recursion is safe. Sub-command propagation overrides are
/// dropped; RESTORE logs its own canonical DEL+rebuild+PEXPIREAT.
private void applyRebuild(scope const(ubyte)[] cmds, ref Keyspace ks, ref Arena arena) @nogc nothrow
{
    import dreads.hotkeys : tPartOf;

    immutable now = detNow();
    size_t p = 0;
    RVal sub;
    ByteBuffer scratch;
    while (p < cmds.length)
    {
        if (parseValue(cmds, p, arena, sub) != ParseStatus.ok)
            break;
        scratch.clear();
        tPartOf++;
        cast(void) dispatch(sub, ks, scratch, arena, now);
        tPartOf--;
    }
    propagationOverride.clear();
}

// ---------------------------------------------------------------------------
// Small parsing / reply utilities
// ---------------------------------------------------------------------------

/// LRANGE/ZRANGE index normalization: negatives count from the end, then clamp.
public void normalizeRange(ref long start, ref long stop, long len) @nogc nothrow
{
    if (start < 0)
        start += len;
    if (stop < 0)
        stop += len;
    if (start < 0)
        start = 0;
    if (stop >= len)
        stop = len - 1;
}

/// What a log has been given is read as it was then: until v0.13.13 "010", "+10" and "-0" were numbers too.
package bool gReadsOldNumbers;

/// A number, written as one is: "010", "+10" and "-0" are none.
pragma(inline, true)
public bool parseLong(scope const(char)[] s, out long v) @nogc nothrow @trusted
{
    if (s.length == 1) // the most common: an index, how many fields
    {
        immutable digit = cast(uint) s.ptr[0] - '0';
        v = digit;
        return digit <= 9;
    }
    return parseLonger(s, v);
}

pragma(inline, false)
private bool parseLonger(scope const(char)[] s, ref long v) @nogc nothrow @trusted
{
    immutable n = s.length;
    auto p = s.ptr;
    if (n == 0)
        return false;
    immutable neg = p[0] == '-';
    size_t i = neg;
    if (i == n)
        return false;
    immutable first = cast(uint) p[i] - '0';
    if (first - 1 > 8 && !oldNumber(s, i)) // not 1 to 9
        return false;
    if (n > 18)
        return parseLongest(s[i .. $], neg, v);
    ulong acc = 0;
    for (; i < n; i++)
    {
        immutable digit = cast(uint) p[i] - '0';
        if (digit > 9)
            return false;
        acc = acc * 10 + digit;
    }
    v = neg ? -cast(long) acc : cast(long) acc;
    return true;
}

/// Of so many digits that it may be too much.
pragma(inline, false)
private bool parseLongest(scope const(char)[] digits, bool neg, ref long v) @nogc nothrow
{
    ulong acc;
    if (!parseUlong(digits, acc) || acc > cast(ulong) long.max + neg)
        return false;
    v = neg ? cast(long)(0 - acc) : cast(long) acc;
    return true;
}

/// Whether "010", "+10" or "-0" is to be taken: `from` is then where its digits start.
/// In a raft group always: what it has in its log must be the same to every node.
pragma(inline, false)
private bool oldNumber(scope const(char)[] s, ref size_t from) @nogc nothrow
{
    import dreads.config : gConfig;

    if (!gReadsOldNumbers && gConfig.raftNodeId == 0)
        return false;
    if (s[0] == '+')
        from = 1;
    return true;
}

unittest
{
    import std.conv : to;

    long v;
    foreach (s; ["0", "7", "10", "-10", "9223372036854775807", "-9223372036854775808"])
        assert(parseLong(s, v) && v == s.to!long, s);
    foreach (s; ["999999999999999999", "-99999999999999999", "-999999999999999999", "1000000000000000000", "-1000000000000000000"])
        assert(parseLong(s, v) && v == s.to!long, s);
    static immutable OLD = ["010", "+10", "-010", "-0", "00", "+0"];
    foreach (s; OLD ~ ["", "-", "+", "--1", "+-1", "1x", " 1", "1 ", "/1", "9223372036854775808", "-9223372036854775809",
            "18446744073709551616", "99999999999999999999999", "123456789012345678x", "x", "-x"])
        assert(!parseLong(s, v), s);
    gReadsOldNumbers = true;
    scope (exit)
        gReadsOldNumbers = false;
    foreach (s; OLD)
        assert(parseLong(s, v) && v == s.to!long, s);
    foreach (s; ["", "-", "+", "--1", "+-1", "1x", " 1", "/1"])
        assert(!parseLong(s, v), s);
}

/// Parse an unsigned decimal in the full [0, ulong.max] range. Stream IDs are
/// two u64 halves (ms-seq), so `18446744073709551615-18446744073709551615` is a
/// valid id that `parseLong` (signed, capped at long.max) rejects.
public bool parseUlong(scope const(char)[] s, out ulong v) @nogc nothrow
{
    if (s.length == 0)
        return false;
    ulong acc = 0;
    foreach (c; s)
    {
        if (c < '0' || c > '9')
            return false;
        immutable digit = cast(ulong)(c - '0');
        if (acc > (ulong.max - digit) / 10)
            return false; // overflow
        acc = acc * 10 + digit;
    }
    v = acc;
    return true;
}

public bool parseDouble(scope const(char)[] s, out double v) @nogc nothrow @trusted
{
    if (s.length == 0)
        return false;
    // Redis rejects leading whitespace (strtod would silently skip it, so "  11"
    // must NOT parse as 11); trailing garbage is caught by the endp check below.
    switch (s[0])
    {
    case ' ', '\t', '\n', '\r', '\v', '\f':
        return false;
    default:
        break;
    }
    // strtod needs a NUL-terminated copy. The short case (every normal score)
    // stays on the stack; the rare long decimal — e.g. DBL_MAX spelled out to
    // ~325 digits — falls back to a growable TLS buffer, so no fixed length cap
    // rejects a value strtod would accept.
    char[64] tmp = void;
    char* cstr;
    if (s.length < tmp.length)
    {
        tmp[0 .. s.length] = s[];
        tmp[s.length] = 0;
        cstr = tmp.ptr;
    }
    else
    {
        static ByteBuffer big; // TLS scratch, reused across calls
        big.clear();
        big.append(s);
        big.appendByte(0);
        cstr = cast(char*) big.data.ptr;
    }
    char* endp;
    v = strtod(cstr, &endp);
    if (endp !is cstr + s.length)
        return false;
    return v == v; // reject NaN like Redis
}

public bool parseScoreBound(scope const(char)[] s, out double v, out bool excl) @nogc nothrow
{
    if (s.length > 0 && s[0] == '(')
    {
        excl = true;
        s = s[1 .. $];
    }
    return parseDouble(s, v);
}

private bool eqICWithScores(scope const(char)[] s) @nogc nothrow
{
    if (s.length != 10)
        return false;
    static immutable up = "WITHSCORES";
    foreach (i, c; s)
    {
        auto u = c >= 'a' && c <= 'z' ? cast(char)(c - 32) : c;
        if (u != up[i])
            return false;
    }
    return true;
}

/// Redis's double formatting: integers print without decimals.
public const(char)[] fmtDouble(return ref char[40] buf, double d) @nogc nothrow
{
    if (d > -1e17 && d < 1e17 && d == cast(long) d)
    {
        immutable neg = d < 0;
        auto v = cast(ulong)(neg ? -d : d);
        size_t i = buf.length;
        do
        {
            buf.ptr[--i] = cast(char)('0' + v % 10); // (17 digits and a sign, of 40 places)
            v /= 10;
        }
        while (v);
        if (neg)
            buf.ptr[--i] = '-';
        return buf[i .. $];
    }
    return buf[0 .. snprintf(buf.ptr, buf.length, "%.17g", d)];
}

unittest
{
    import std.conv : to;
    import std.format : format;

    char[40] b = void;
    foreach (n; [0L, 1, -1, 9, 10, -10, 12_345, 1L << 53, -(1L << 53), 99_999_999_999_999_984, -99_999_999_999_999_984])
        assert(fmtDouble(b, n) == n.to!string, n.to!string);
    foreach (d; [0.5, -1.25, 1e17, -1e17, 1e300, double.infinity, -double.infinity, double.nan, 3.0000000000000004])
        assert(fmtDouble(b, d) == format("%.17g", d));
    assert(fmtDouble(b, -0.0) == "0");
}

/// Parse a full-string long double (80-bit `real`), for the INCRBYFLOAT family's
/// higher-precision arithmetic. Accepts inf/nan (callers reject them explicitly).
public bool parseReal(scope const(char)[] s, out real v) @nogc nothrow @trusted
{
    import core.stdc.stdlib : strtold;

    if (s.length == 0 || s.length >= RealText.length || s[0] == ' ' || s[0] == '\t')
        return false;
    RealText buf = void;
    buf[0 .. s.length] = s[];
    buf[s.length] = 0;
    char* end;
    v = strtold(buf.ptr, &end);
    return end == buf.ptr + s.length; // the whole string must be consumed
}

/// The largest long double has 4932 digits before the point.
public alias RealText = char[5120];

/// Redis "human" long-double representation (INCRBYFLOAT/HINCRBYFLOAT reply):
/// fixed `%.17Lf`, then strip trailing zeros and a trailing '.'. Long double keeps
/// values like 1.9 exact enough that 17 decimals round cleanly (issue #2846).
public const(char)[] fmtReal(return ref RealText buf, real d) @nogc nothrow
{
    size_t n = written(buf[], snprintf(buf.ptr, buf.length, "%.17Lf", d)).length;
    bool hasDot = false;
    foreach (c; buf[0 .. n])
        if (c == '.')
        {
            hasDot = true;
            break;
        }
    if (hasDot)
    {
        while (n > 0 && buf[n - 1] == '0')
            n--;
        if (n > 0 && buf[n - 1] == '.')
            n--;
    }
    if (n == 2 && buf[0] == '-' && buf[1] == '0') // normalize negative zero
    {
        buf[0] = '0';
        n = 1;
    }
    return buf[0 .. n];
}

public void repDouble(ref ByteBuffer o, double d) @nogc nothrow
{
    char[40] buf = void;
    auto s = fmtDouble(buf, d); // "inf" / "-inf" / "nan" for the extremes
    if (gRespProto >= 3)
    {
        // RESP3 native double: ,<value>\r\n (same text for inf/-inf/nan)
        o.appendByte(',');
        o.append(s);
        o.append("\r\n");
    }
    else
        repBulk(o, s);
}

private void repWrongType(ref ByteBuffer o) @nogc nothrow
{
    repError(o, "WRONGTYPE Operation against a key holding the wrong kind of value");
}

/// Reply with a string value as a bulk, materializing an int-encoded one lazily.
@hotText
private void repStrVal(ref ByteBuffer o, ref StrVal v) @nogc nothrow @trusted
{
    char[24] sb = void;
    repBulk(o, v.bytes(sb));
}

package void arityErr(ref ByteBuffer o, scope const(char)[] cmdLower) @nogc nothrow
{
    o.append("-ERR wrong number of arguments for '");
    // module-style commands (FT.*, JSON.*) are named in upper case on the wire
    if (cmdLower.length > 3 && (cmdLower[0 .. 3] == "ft." || cmdLower[0 .. 3] == "FT."))
        foreach (ch; cmdLower)
            o.appendByte(ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch);
    else
        o.append(cmdLower);
    o.append("' command\r\n");
}

/// With what the arguments begin with, up to 128 bytes of them, as Redis has it.
package void unknownCmd(ref ByteBuffer o, scope const(char)[] name, scope const(RVal)[] args) @nogc nothrow
{
    o.append("-ERR unknown command '");
    appendSanitized(o, name);
    o.appendByte('\'');
    size_t n;
    foreach (i, ref a; args)
    {
        if (n >= 128)
            break;
        o.append(i ? " '" : ", with args beginning with: '");
        auto s = a.str.length > 128 - n ? a.str[0 .. 128 - n] : a.str;
        appendSanitized(o, s);
        o.appendByte('\'');
        n += s.length + 3;
    }
    o.append(args.length ? " \r\n" : "\r\n");
}

/// Client-provided text going into an error reply must not inject CRLF.
package void appendSanitized(ref ByteBuffer o, scope const(char)[] s) @nogc nothrow
{
    if (s.length > 128)
        s = s[0 .. 128];
    foreach (c; s)
        o.appendByte(c == '\r' || c == '\n' ? ' ' : c);
}

/// True when a command mutates the keyspace (drives AOF logging).
/// Takes the already-uppercased name.
public bool isWriteCommand(scope const(char)[] uname) @nogc nothrow
{
    switch (uname)
    {
    case "SET", "SETNX", "GETSET", "APPEND", "INCR", "DECR", "INCRBY", "DECRBY", "MSET":
    case "SETEX", "PSETEX", "GETDEL", "DELEX", "DELIFEQ", "SETRANGE", "INCRBYFLOAT", "INCREX", "MSETNX", "MSETEX":
    case "DEL", "UNLINK", "FLUSHALL", "FLUSHDB", "RENAME", "RENAMENX", "COPY", "RESTORE":
    case "SWAPDB", "MOVE":
    case "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "PERSIST":
    case "LPUSH", "RPUSH", "LPOP", "RPOP", "LSET", "LREM", "LPUSHX", "RPUSHX":
    case "LTRIM", "LINSERT", "LMOVE", "LMOVEM", "RPOPLPUSH":
    case "HSET", "HMSET", "HDEL", "HINCRBY", "HSETNX", "HINCRBYFLOAT", "HGETDEL":
    case "HEXPIRE", "HPEXPIRE", "HEXPIREAT", "HPEXPIREAT", "HPERSIST", "HSETEX":
    case "SADD", "SREM", "SPOP", "SMOVE", "SINTERSTORE", "SUNIONSTORE", "SDIFFSTORE":
    case "ZADD", "ZREM", "ZINCRBY", "ZPOPMIN", "ZPOPMAX", "ZMPOP":
    case "ZREMRANGEBYRANK", "ZREMRANGEBYSCORE", "ZREMRANGEBYLEX", "ZRANGESTORE":
    case "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE":
    case "XCFGSET", "XIDMPRECORD", "DREADS.XIDMP":
    case "XADD", "XDEL", "XTRIM", "XSETID", "XGROUP", "XREADGROUP", "XACK", "XNACK", "XACKDEL", "XDELEX",
        "XCLAIM", "XAUTOCLAIM":
    case "GEOADD", "GEOSEARCHSTORE", "GEORADIUS", "GEORADIUSBYMEMBER":
    case "SETBIT", "BITOP", "BITFIELD":
    case "LMPOP", "SORT", "PFADD", "PFMERGE":
    case "VADD", "VREM", "VSETATTR", "DREADS.VINIT", "DREADS.VADDRAW":
    case "DREADS.AMQPTAKE", "DREADS.AMQPDONE", "DREADS.AMQPBACK":
    case "DREADS.VINIT2", "DREADS.VNODE", "DREADS.VGRAPH":
    case "FT.CREATE", "FT.DROPINDEX": // index definitions are logged state
    case "FT.ALTER", "FT.ALIASADD", "FT.ALIASUPDATE", "FT.ALIASDEL", "FT.DICTADD", "FT.DICTDEL",
        "FT.SYNUPDATE", "FT.SUGADD", "FT.SUGDEL", "FT.ADD", "FT.SAFEADD", "FT.DEL", "FT.DROP":
    case "JSON.SET", "JSON.MSET", "JSON.MERGE", "JSON.DEL", "JSON.FORGET", "JSON.CLEAR":
    case "JSON.TOGGLE", "JSON.STRAPPEND", "JSON.NUMINCRBY", "JSON.NUMMULTBY", "JSON.NUMPOWBY":
    case "JSON.ARRAPPEND", "JSON.ARRINSERT", "JSON.ARRPOP", "JSON.ARRTRIM":
        return true;
    default:
        return false;
    }
}

/// True when a write may ALLOCATE and so must be refused while over maxmemory
/// (Valkey's CMD_DENYOOM). Writes that only FREE or rearrange memory — DEL,
/// EXPIRE, the *POP/*REM family, RENAME — are exempt and run even under OOM (so a
/// script can DEL to make room, and a dirty script isn't stopped mid-way).
public bool isDenyOomCommand(scope const(char)[] uname) @nogc nothrow
{
    if (!isWriteCommand(uname))
        return false;
    switch (uname)
    {
    case "DEL", "UNLINK", "GETDEL", "DELEX", "DELIFEQ", "FLUSHALL", "FLUSHDB", "FT.DROPINDEX":
    case "RENAME", "RENAMENX", "SWAPDB", "MOVE":
    case "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "PERSIST":
    case "LPOP", "RPOP", "LREM", "LTRIM", "LMPOP":
    case "HDEL", "HGETDEL", "HEXPIRE", "HPEXPIRE", "HEXPIREAT", "HPEXPIREAT", "HPERSIST":
    case "SREM", "SPOP", "SMOVE":
    case "ZREM", "ZPOPMIN", "ZPOPMAX", "ZMPOP",
        "ZREMRANGEBYRANK", "ZREMRANGEBYSCORE", "ZREMRANGEBYLEX":
    case "XDEL", "XTRIM", "XSETID", "XCFGSET", "XGROUP", "XREADGROUP", "XACK", "XNACK", "XACKDEL", "XDELEX",
        "XCLAIM", "XAUTOCLAIM":
    case "DREADS.AMQPTAKE", "DREADS.AMQPDONE", "DREADS.AMQPBACK":
    case "VREM", "VSETATTR": // redis:8 flags neither denyoom (VSETATTR: Redis's call)
    case "JSON.DEL", "JSON.FORGET", "JSON.CLEAR", "JSON.ARRPOP", "JSON.ARRTRIM", "FT.ALIASDEL", "FT.DICTDEL",
        "FT.SUGDEL", "FT.DEL", "FT.DROP":
        return false; // frees / neutral — allowed under OOM
    default:
        return true; // allocating write — denied under OOM
    }
}

/// Commands held by a WRITE-mode CLIENT PAUSE: the write set (same classification
/// the AOF logs by) PLUS the "may replicate" commands — PUBLISH/SPUBLISH propagate
/// to the stream, PFCOUNT can rewrite the cached HLL cardinality. Mirrors Valkey's
/// WRITE-pause mask of CMD_WRITE | CMD_MAY_REPLICATE. Scripts (EVAL/EVALSHA/FCALL)
/// are NOT decided here — their write-ness depends on the shebang / function flags,
/// so the caller consults `gScriptWritesHook`; the _RO variants are always reads.
/// EXEC is decided from the queued transaction's contents (Conn.multiHasWrite).
public bool isPausedByWrite(scope const(char)[] uname) @nogc nothrow
{
    if (isWriteCommand(uname))
        return true;
    switch (uname)
    {
    case "PUBLISH", "SPUBLISH", "PFCOUNT":
        return true;
    default:
        return false;
    }
}

// --- index-keyed classification -------------------------------------------------
// Resolve a command name ONCE (aclCmdIndex -> cidx), then look these up by index
// instead of re-running a string-switch on the same name. Both tables are built in
// CTFE FROM the string-switch classifiers above (gCmdCats is the same array that
// defines the index), so they can never drift from them — the 13 cases where
// isWriteCommand differs from AclCat.write are captured for free. One array load
// replaces a binary-searched __switch on every command (reads included).
private bool[gCmdCats.length] buildCmdFlags(alias pred)() @nogc nothrow
{
    bool[gCmdCats.length] t;
    foreach (i, c; gCmdCats)
    {
        char[32] up = void; // longest command name (georadiusbymember_ro) is 20
        foreach (j, ch; c.name)
            up[j] = ch >= 'a' && ch <= 'z' ? cast(char)(ch - 32) : ch;
        t[i] = pred(cast(const(char)[]) up[0 .. c.name.length]);
    }
    return t;
}

private immutable bool[gCmdCats.length] gCmdWriteByIdx = buildCmdFlags!isWriteCommand();
private immutable bool[gCmdCats.length] gCmdDenyOomByIdx = buildCmdFlags!isDenyOomCommand();

/// isWriteCommand keyed by a pre-resolved aclCmdIndex (idx < 0 ⇒ unknown ⇒ false).
public bool cmdWriteByIdx(int idx) @nogc nothrow
{
    return idx >= 0 && gCmdWriteByIdx.ofOp(idx);
}

/// Under raft: must this command go through the log? The writes, and those the write
/// table leaves out because the AOF logs their effect instead: they change a TTL
/// or take an element, and the other nodes have to do it too.
public bool raftLogsByIdx(int idx) @nogc nothrow
{
    return idx >= 0 && gRaftLogsByIdx[idx];
}

private immutable bool[gCmdCats.length] gRaftLogsByIdx = () {
    auto t = buildCmdFlags!isWriteCommand();
    size_t n;
    foreach (i, c; gCmdCats)
        foreach (name; ["getex", "hgetex", "blpop", "brpop", "bzpopmin", "bzpopmax",
                "blmove", "blmovem", "brpoplpush", "blmpop", "bzmpop"])
            if (c.name == name)
            {
                t[i] = true;
                n++;
            }
    assert(n == 11, "a name above is not a command");
    return t;
}();

/// isDenyOomCommand keyed by a pre-resolved aclCmdIndex.
public bool cmdDenyOomByIdx(int idx) @nogc nothrow
{
    return idx >= 0 && gCmdDenyOomByIdx.ofOp(idx);
}

/// Set by the scripting module: true if this EVAL/EVALSHA/FCALL invocation may
/// write (a legacy script, or one whose shebang / registered function lacks the
/// no-writes flag). Lets a WRITE-mode CLIENT PAUSE hold writing scripts while
/// letting read-only ones through. Null until scripting initializes.
public __gshared bool function(scope const(char)[] uname, const ref RVal cmd) @nogc nothrow gScriptWritesHook;

/// Redis-style glob: * matches any run, ? matches one char.
/// KEYS pattern: count, then emit (`full`: the pattern needs globMatchFull).
private void keysReply(bool full)(ref Keyspace ks, scope const(char)[] pat, ref ByteBuffer o) @nogc nothrow
{
    static if (full)
        alias m = globMatchFull;
    else
        alias m = globMatch;
    size_t n = 0;
    foreach (k, ref v; ks)
    {
        // Redis skips logically-expired keys — unless this client is in
        // CLIENT IMPORT-SOURCE ON (then expired-but-kept keys are visible).
        if (v.expired() && !gImportSourceActive)
            continue;
        if (m(pat, k))
            n++;
    }
    repArrayHeader(o, n);
    foreach (k, ref v; ks)
    {
        if (v.expired() && !gImportSourceActive)
            continue;
        if (m(pat, k))
            repBulk(o, k);
    }
}

/// One-off match (a pattern used once, not per key of a loop): picks the
/// matcher itself.
public bool globMatchAny(scope const(char)[] pat, scope const(char)[] s) @nogc nothrow
{
    return globNeedsFull(pat) ? globMatchFull(pat, s) : globMatch(pat, s);
}

/// Does `pat` use the glob syntax beyond `*` / `?` — a `[...]` class or a `\`
/// escape? Callers ask ONCE per pattern (outside their per-key loop) and pick
/// globMatchFull for those; every other pattern keeps the plain globMatch, so
/// the common path is the same code as before.
public bool globNeedsFull(scope const(char)[] pat) @nogc nothrow pure @safe
{
    foreach (c; pat)
        if (c == '[' || c == '\\')
            return true;
    return false;
}

/// The whole Redis glob: `*`, `?`, `[abc]`, `[^abc]`, `[a-z]`, `\x` (a literal
/// x, also inside a class). Each non-star token consumes exactly one byte, so
/// backtracking to the last `*` is complete (linear-ish, no recursion).
public bool globMatchFull(scope const(char)[] pat, scope const(char)[] s) @nogc nothrow pure @safe
{
    size_t p, i;
    size_t starP = size_t.max, starI;
    while (i < s.length)
    {
        if (p < pat.length && pat[p] == '*')
        {
            while (p < pat.length && pat[p] == '*')
                p++;
            starP = p;
            starI = i;
            continue;
        }
        size_t np;
        if (p < pat.length && globOne(pat, p, s[i], np))
        {
            p = np;
            i++;
            continue;
        }
        if (starP == size_t.max)
            return false;
        p = starP;
        i = ++starI;
    }
    while (p < pat.length && pat[p] == '*')
        p++;
    return p == pat.length && (s.length != 0 || pat.length <= 1);
}

/// Match the single-byte token of `pat` at `p` against `c`; `np` = the next token.
private bool globOne(scope const(char)[] pat, size_t p, char c, out size_t np) @nogc nothrow pure @safe
{
    immutable t = pat[p];
    if (t == '?')
    {
        np = p + 1;
        return true;
    }
    if (t == '\\')
    {
        if (p + 1 < pat.length)
        {
            np = p + 2;
            return pat[p + 1] == c;
        }
        np = p + 1;
        return c == '\\';
    }
    if (t != '[')
    {
        np = p + 1;
        return t == c;
    }
    size_t j = p + 1;
    bool neg = false;
    if (j < pat.length && pat[j] == '^')
    {
        neg = true;
        j++;
    }
    bool hit = false;
    while (j < pat.length && pat[j] != ']')
    {
        if (pat[j] == '\\' && j + 1 < pat.length)
        {
            hit |= pat[j + 1] == c;
            j += 2;
        }
        else if (j + 2 < pat.length && pat[j + 1] == '-')
        {
            // range ends compare as SIGNED bytes (pinned on the wire: a byte
            // >= 0x80 sorts below ASCII), reversed ends are swapped
            byte lo = cast(byte) pat[j], hi = cast(byte) pat[j + 2];
            if (lo > hi)
            {
                immutable x = lo;
                lo = hi;
                hi = x;
            }
            immutable byte sc = cast(byte) c;
            hit |= sc >= lo && sc <= hi;
            j += 3;
        }
        else
        {
            hit |= pat[j] == c;
            j++;
        }
    }
    np = j < pat.length ? j + 1 : j; // past the `]` (an unclosed class ends the pattern)
    return hit != neg;
}

public bool globMatch(scope const(char)[] pat, scope const(char)[] s) @nogc nothrow
{
    size_t p, i;
    size_t star = size_t.max, mark;
    while (i < s.length)
    {
        if (p < pat.length)
        {
            immutable c = pat[p];
            // `*` first: a `*` byte in the subject is not a literal match for it
            // (`KEYS *` used to miss every key starting with `*`)
            if (c == '*')
            {
                star = p++;
                mark = i;
                continue;
            }
            if (c == '?' || c == s[i])
            {
                p++;
                i++;
                continue;
            }
        }
        if (star == size_t.max)
            return false;
        p = star + 1;
        i = ++mark;
    }
    while (p < pat.length && pat[p] == '*')
        p++;
    // the empty subject matches only "" and "*" (redis:8: `**` does not)
    return p == pat.length && (s.length != 0 || pat.length <= 1);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

version (unittest)
{
    private string respCmd(string[] args...)
    {
        import std.conv : to;

        string r = "*" ~ args.length.to!string ~ "\r\n";
        foreach (a; args)
            r ~= "$" ~ a.length.to!string ~ "\r\n" ~ a ~ "\r\n";
        return r;
    }

    private string runCmd(ref Keyspace ks, string encoded, bool* keep = null)
    {
        Arena a;
        ByteBuffer o;
        RVal v;
        size_t pos = 0;
        propagationOverride.clear(); // never inherit a previous test's override
        assert(parseValue(cast(const(ubyte)[]) encoded, pos, a, v) == ParseStatus.ok);
        auto k = dispatch(v, ks, o, a);
        if (keep !is null)
            *keep = k;
        return (cast(string) o.data).idup;
    }

    private string run(ref Keyspace ks, string[] args...)
    {
        return runCmd(ks, respCmd(args));
    }
}

unittest // connection basics, unknown, QUIT
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(run(ks, "PING") == "+PONG\r\n");
    assert(run(ks, "ping", "oi") == "$2\r\noi\r\n");
    assert(run(ks, "ECHO", "hello") == "$5\r\nhello\r\n");
    assert(run(ks, "COMMAND", "DOCS") == "*0\r\n");
    assert(run(ks, "NOSUCH") == "-ERR unknown command 'NOSUCH'\r\n");
    assert(run(ks, "NOSUCH", "a", "b\r\nc")
            == "-ERR unknown command 'NOSUCH', with args beginning with: 'a' 'b  c' \r\n");
    bool keep;
    runCmd(ks, respCmd("QUIT"), &keep);
    assert(!keep);
}

unittest // strings
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(run(ks, "SET", "k", "v") == "+OK\r\n");
    assert(run(ks, "GET", "k") == "$1\r\nv\r\n");
    assert(run(ks, "GET", "nope") == "$-1\r\n");
    assert(run(ks, "SETNX", "k", "other") == ":0\r\n");
    assert(run(ks, "SETNX", "k2", "x") == ":1\r\n");
    assert(run(ks, "GETSET", "k", "new") == "$1\r\nv\r\n");
    assert(run(ks, "GET", "k") == "$3\r\nnew\r\n");
    assert(run(ks, "APPEND", "k", "!") == ":4\r\n");
    assert(run(ks, "GET", "k") == "$4\r\nnew!\r\n");
    assert(run(ks, "APPEND", "fresh", "hi") == ":2\r\n");
    assert(run(ks, "STRLEN", "k") == ":4\r\n");
    assert(run(ks, "STRLEN", "nope") == ":0\r\n");
    assert(run(ks, "INCR", "n") == ":1\r\n");
    assert(run(ks, "INCRBY", "n", "41") == ":42\r\n");
    assert(run(ks, "DECR", "n") == ":41\r\n");
    assert(run(ks, "DECRBY", "n", "40") == ":1\r\n");
    assert(run(ks, "INCR", "k") == "-ERR value is not an integer or out of range\r\n");
    assert(run(ks, "SET", "big", "9223372036854775807") == "+OK\r\n");
    assert(run(ks, "INCR", "big") == "-ERR increment or decrement would overflow\r\n");
    assert(run(ks, "MSET", "a", "1", "b", "2") == "+OK\r\n");
    assert(run(ks, "MGET", "a", "b", "ghost") == "*3\r\n$1\r\n1\r\n$1\r\n2\r\n$-1\r\n");
    assert(run(ks, "MSET", "a") == "-ERR wrong number of arguments for 'mset' command\r\n");
}

unittest // lists
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(run(ks, "RPUSH", "l", "b", "c") == ":2\r\n");
    assert(run(ks, "LPUSH", "l", "a") == ":3\r\n");
    assert(run(ks, "LLEN", "l") == ":3\r\n");
    assert(run(ks, "LRANGE", "l", "0", "-1") == "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
    assert(run(ks, "LRANGE", "l", "-2", "-1") == "*2\r\n$1\r\nb\r\n$1\r\nc\r\n");
    assert(run(ks, "LRANGE", "l", "5", "10") == "*0\r\n");
    assert(run(ks, "LINDEX", "l", "1") == "$1\r\nb\r\n");
    assert(run(ks, "LINDEX", "l", "-1") == "$1\r\nc\r\n");
    assert(run(ks, "LINDEX", "l", "9") == "$-1\r\n");
    assert(run(ks, "LSET", "l", "1", "B") == "+OK\r\n");
    assert(run(ks, "LINDEX", "l", "1") == "$1\r\nB\r\n");
    assert(run(ks, "LSET", "l", "9", "x") == "-ERR index out of range\r\n");
    assert(run(ks, "LSET", "ghost", "0", "x") == "-ERR no such key\r\n");
    assert(run(ks, "LPOP", "l") == "$1\r\na\r\n");
    assert(run(ks, "RPOP", "l") == "$1\r\nc\r\n");
    assert(run(ks, "LPOP", "l", "5") == "*1\r\n$1\r\nB\r\n");
    assert(run(ks, "EXISTS", "l") == ":0\r\n"); // emptied lists vanish
    assert(run(ks, "LPOP", "ghost") == "$-1\r\n");
    assert(run(ks, "LPOP", "ghost", "2") == "*-1\r\n");
    run(ks, "RPUSH", "r", "x", "y", "x", "x");
    assert(run(ks, "LREM", "r", "2", "x") == ":2\r\n");
    assert(run(ks, "LRANGE", "r", "0", "-1") == "*2\r\n$1\r\ny\r\n$1\r\nx\r\n");
}

unittest // hashes
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(run(ks, "HSET", "h", "f1", "v1", "f2", "v2") == ":2\r\n");
    assert(run(ks, "HSET", "h", "f1", "changed") == ":0\r\n");
    assert(run(ks, "HGET", "h", "f1") == "$7\r\nchanged\r\n");
    assert(run(ks, "HGET", "h", "nope") == "$-1\r\n");
    assert(run(ks, "HMGET", "h", "f2", "nope") == "*2\r\n$2\r\nv2\r\n$-1\r\n");
    assert(run(ks, "HLEN", "h") == ":2\r\n");
    assert(run(ks, "HEXISTS", "h", "f1") == ":1\r\n");
    assert(run(ks, "HEXISTS", "h", "nah") == ":0\r\n");
    auto all = run(ks, "HGETALL", "h");
    assert(all[0 .. 4] == "*4\r\n");
    import std.algorithm : canFind;

    assert(all.canFind("$2\r\nf1\r\n$7\r\nchanged\r\n"));
    assert(all.canFind("$2\r\nf2\r\n$2\r\nv2\r\n"));
    assert(run(ks, "HKEYS", "h")[0 .. 4] == "*2\r\n");
    assert(run(ks, "HVALS", "h")[0 .. 4] == "*2\r\n");
    assert(run(ks, "HINCRBY", "h", "count", "5") == ":5\r\n");
    assert(run(ks, "HINCRBY", "h", "count", "-2") == ":3\r\n");
    assert(run(ks, "HINCRBY", "h", "f1", "1") == "-ERR hash value is not an integer\r\n");
    assert(run(ks, "HDEL", "h", "f1", "f2", "count") == ":3\r\n");
    assert(run(ks, "EXISTS", "h") == ":0\r\n"); // emptied hashes vanish
}

unittest // sets
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(run(ks, "SADD", "s1", "a", "b", "c", "a") == ":3\r\n");
    assert(run(ks, "SADD", "s2", "b", "c", "d") == ":3\r\n");
    assert(run(ks, "SCARD", "s1") == ":3\r\n");
    assert(run(ks, "SISMEMBER", "s1", "a") == ":1\r\n");
    assert(run(ks, "SISMEMBER", "s1", "z") == ":0\r\n");
    assert(run(ks, "SMEMBERS", "ghost") == "*0\r\n");
    auto inter = run(ks, "SINTER", "s1", "s2");
    assert(inter[0 .. 4] == "*2\r\n"); // b, c
    auto diff = run(ks, "SDIFF", "s1", "s2");
    assert(diff == "*1\r\n$1\r\na\r\n");
    auto uni = run(ks, "SUNION", "s1", "s2");
    assert(uni[0 .. 4] == "*4\r\n"); // a b c d
    assert(run(ks, "SINTER", "s1", "ghost") == "*0\r\n");
    assert(run(ks, "SREM", "s1", "a", "z") == ":1\r\n");
    assert(run(ks, "SREM", "s1", "b", "c") == ":2\r\n");
    assert(run(ks, "EXISTS", "s1") == ":0\r\n"); // emptied sets vanish
}

unittest // sorted sets
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(run(ks, "ZADD", "z", "1", "a", "2", "b", "3", "c") == ":3\r\n");
    assert(run(ks, "ZADD", "z", "10", "b") == ":0\r\n"); // update
    assert(run(ks, "ZCARD", "z") == ":3\r\n");
    assert(run(ks, "ZSCORE", "z", "b") == "$2\r\n10\r\n");
    assert(run(ks, "ZSCORE", "z", "half") == "$-1\r\n");
    run(ks, "ZADD", "z", "0.5", "half");
    assert(run(ks, "ZSCORE", "z", "half") == "$3\r\n0.5\r\n");
    assert(run(ks, "ZRANK", "z", "half") == ":0\r\n");
    assert(run(ks, "ZRANK", "z", "b") == ":3\r\n");
    assert(run(ks, "ZREVRANK", "z", "b") == ":0\r\n");
    assert(run(ks, "ZRANK", "z", "ghost") == "$-1\r\n");
    assert(run(ks, "ZRANGE", "z", "0", "-1") == "*4\r\n$4\r\nhalf\r\n$1\r\na\r\n$1\r\nc\r\n$1\r\nb\r\n");
    assert(run(ks, "ZREVRANGE", "z", "0", "1") == "*2\r\n$1\r\nb\r\n$1\r\nc\r\n");
    assert(run(ks, "ZRANGE", "z", "0", "0", "WITHSCORES") == "*2\r\n$4\r\nhalf\r\n$3\r\n0.5\r\n");
    assert(run(ks, "ZRANGEBYSCORE", "z", "1", "3") == "*2\r\n$1\r\na\r\n$1\r\nc\r\n");
    assert(run(ks, "ZRANGEBYSCORE", "z", "(1", "+inf") == "*2\r\n$1\r\nc\r\n$1\r\nb\r\n");
    assert(run(ks, "ZRANGEBYSCORE", "z", "-inf", "+inf")[0 .. 4] == "*4\r\n");
    assert(run(ks, "ZINCRBY", "z", "2.5", "a") == "$3\r\n3.5\r\n");
    assert(run(ks, "ZADD", "z", "notanumber", "x") == "-ERR value is not a valid float\r\n");
    assert(run(ks, "ZREM", "z", "a", "ghost") == ":1\r\n");
    run(ks, "ZREM", "z", "b", "c", "half");
    assert(run(ks, "EXISTS", "z") == ":0\r\n"); // emptied zsets vanish
}

unittest // TYPE and WRONGTYPE
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    run(ks, "SET", "s", "v");
    run(ks, "RPUSH", "l", "v");
    run(ks, "HSET", "h", "f", "v");
    run(ks, "SADD", "st", "v");
    run(ks, "ZADD", "z", "1", "v");
    assert(run(ks, "TYPE", "s") == "+string\r\n");
    assert(run(ks, "TYPE", "l") == "+list\r\n");
    assert(run(ks, "TYPE", "h") == "+hash\r\n");
    assert(run(ks, "TYPE", "st") == "+set\r\n");
    assert(run(ks, "TYPE", "z") == "+zset\r\n");
    assert(run(ks, "TYPE", "ghost") == "+none\r\n");

    enum wt = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    assert(run(ks, "GET", "l") == wt);
    assert(run(ks, "LPUSH", "s", "x") == wt);
    assert(run(ks, "HGET", "l", "f") == wt);
    assert(run(ks, "SADD", "z", "m") == wt);
    assert(run(ks, "ZADD", "st", "1", "m") == wt);
    assert(run(ks, "INCR", "l") == wt);
    // SET overwrites regardless of type, like Redis
    assert(run(ks, "SET", "l", "now-string") == "+OK\r\n");
    assert(run(ks, "TYPE", "l") == "+string\r\n");
}

unittest // KEYS with glob patterns over the typed keyspace
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    run(ks, "SET", "user:1", "a");
    run(ks, "RPUSH", "user:2", "b");
    run(ks, "SET", "other", "c");
    auto reply = run(ks, "KEYS", "user:*");
    assert(reply[0 .. 4] == "*2\r\n");
    assert(run(ks, "KEYS", "nada*") == "*0\r\n");
    assert(run(ks, "KEYS", "u?er:1")[0 .. 4] == "*1\r\n");
    assert(run(ks, "DBSIZE") == ":3\r\n");
    assert(run(ks, "FLUSHALL") == "+OK\r\n");
    assert(run(ks, "DBSIZE") == ":0\r\n");
}

unittest // TTL / expiry
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    run(ks, "SET", "k", "v");
    assert(run(ks, "TTL", "k") == ":-1\r\n");
    assert(run(ks, "TTL", "ghost") == ":-2\r\n");
    assert(run(ks, "EXPIRE", "k", "100") == ":1\r\n");
    // EXPIRE must be propagated as absolute PEXPIREAT (read before the next
    // command clears the override)
    auto ov = (cast(string) propagationOverride.data).idup;
    assert(ov[0 .. 18] == "*3\r\n$9\r\nPEXPIREAT\r");
    assert(run(ks, "TTL", "k") == ":100\r\n");
    auto pttl = run(ks, "PTTL", "k"); // ~100000ms remaining
    assert(pttl[0 .. 3] == ":99" || pttl[0 .. 4] == ":100");
    assert(run(ks, "PERSIST", "k") == ":1\r\n");
    assert(run(ks, "PERSIST", "k") == ":0\r\n");
    assert(run(ks, "TTL", "k") == ":-1\r\n");
    // expiry in the past: key reads as gone everywhere
    assert(run(ks, "PEXPIREAT", "k", "1") == ":1\r\n");
    assert(run(ks, "GET", "k") == "$-1\r\n");
    assert(run(ks, "EXISTS", "k") == ":0\r\n");
    assert(run(ks, "TTL", "k") == ":-2\r\n");
    assert(run(ks, "DEL", "k") == ":0\r\n"); // already gone
    assert(run(ks, "EXPIRE", "nokey", "10") == ":0\r\n");
}

unittest // SET options, SETEX, GETEX, GETDEL
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(run(ks, "SET", "k", "v1", "NX") == "+OK\r\n");
    assert(run(ks, "SET", "k", "v2", "NX") == "$-1\r\n");
    assert(run(ks, "GET", "k") == "$2\r\nv1\r\n");
    assert(run(ks, "SET", "k", "v3", "XX") == "+OK\r\n");
    assert(run(ks, "SET", "novo", "x", "XX") == "$-1\r\n");
    assert(run(ks, "SET", "k", "v4", "GET") == "$2\r\nv3\r\n");
    assert(run(ks, "SET", "k", "v5", "EX", "100") == "+OK\r\n");
    // SET with options is propagated canonically with PXAT (read before the
    // next command clears the override)
    auto ov = (cast(string) propagationOverride.data).idup;
    import std.algorithm : canFind;

    assert(ov[0 .. 4] == "*5\r\n" && ov.canFind("PXAT"));
    assert(run(ks, "TTL", "k") == ":100\r\n");
    assert(run(ks, "SET", "k", "v6", "KEEPTTL") == "+OK\r\n");
    assert(run(ks, "TTL", "k") == ":100\r\n"); // preserved
    assert(run(ks, "SET", "k", "v7") == "+OK\r\n");
    assert(run(ks, "TTL", "k") == ":-1\r\n"); // plain SET clears TTL
    assert(run(ks, "SET", "k", "v", "EX", "0") == "-ERR invalid expire time in 'set' command\r\n");
    assert(run(ks, "SET", "k", "v", "NX", "XX") == "-ERR syntax error\r\n");
    assert(run(ks, "SET", "k", "v", "BOGUS") == "-ERR syntax error\r\n");

    assert(run(ks, "SETEX", "s", "50", "val") == "+OK\r\n");
    assert(run(ks, "TTL", "s") == ":50\r\n");
    assert(run(ks, "SETEX", "s", "0", "val") == "-ERR invalid expire time in 'setex' command\r\n");

    assert(run(ks, "GETEX", "s") == "$3\r\nval\r\n"); // plain read
    assert(run(ks, "GETEX", "s", "PERSIST") == "$3\r\nval\r\n");
    assert(run(ks, "TTL", "s") == ":-1\r\n");
    assert(run(ks, "GETEX", "s", "EX", "70") == "$3\r\nval\r\n");
    assert(run(ks, "TTL", "s") == ":70\r\n");
    assert(run(ks, "GETEX", "ghost") == "$-1\r\n");

    assert(run(ks, "GETDEL", "s") == "$3\r\nval\r\n");
    assert(run(ks, "EXISTS", "s") == ":0\r\n");
    assert(run(ks, "GETDEL", "s") == "$-1\r\n");
}

unittest // XADD * fills propagationOverride with the resolved ID
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    auto reply = run(ks, "XADD", "st", "*", "f", "v");
    assert(reply[0] == '$');
    auto ov = (cast(string) propagationOverride.data).idup;
    import std.algorithm : canFind;

    assert(ov[0 .. 4] == "*5\r\n");
    assert(ov.canFind("$4\r\nXADD\r\n"));
    assert(!ov.canFind("$1\r\n*\r\n")); // the literal "*" never reaches the log
}

unittest // streams: XADD/XLEN/XRANGE
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    assert(run(ks, "XADD", "s", "1-1", "a", "1") == "$3\r\n1-1\r\n");
    assert(run(ks, "XADD", "s", "1-2", "b", "2") == "$3\r\n1-2\r\n");
    assert(run(ks, "XADD", "s", "5", "c", "3") == "$3\r\n5-0\r\n"); // bare ms
    assert(run(ks, "XADD", "s", "1-1", "d", "4")
            == "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n");
    assert(run(ks, "XADD", "s", "0-0", "d", "4")
            == "-ERR The ID specified in XADD must be greater than 0-0\r\n");
    assert(run(ks, "XADD", "s", "abc", "d", "4")
            == "-ERR Invalid stream ID specified as stream command argument\r\n");
    assert(run(ks, "XLEN", "s") == ":3\r\n");
    assert(run(ks, "XLEN", "ghost") == ":0\r\n");

    // auto id must be strictly increasing and parseable
    auto autoId = run(ks, "XADD", "s", "*", "e", "5");
    assert(autoId[0] == '$');

    assert(run(ks, "XRANGE", "s", "1", "1")
            == "*2\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n*2\r\n$3\r\n1-2\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n");
    assert(run(ks, "XRANGE", "s", "-", "+")[0 .. 4] == "*4\r\n");
    assert(run(ks, "XRANGE", "s", "-", "+", "COUNT", "2")[0 .. 4] == "*2\r\n");
    assert(run(ks, "XRANGE", "ghost", "-", "+") == "*0\r\n");
    assert(run(ks, "TYPE", "s") == "+stream\r\n");

    enum wt = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    run(ks, "SET", "str", "x");
    assert(run(ks, "XADD", "str", "1-1", "a", "b") == wt);
    assert(run(ks, "XRANGE", "str", "-", "+") == wt);
}

unittest // streams: XREAD
{
    Keyspace ks;
    scope (exit)
        ks.d.free();
    run(ks, "XADD", "s1", "1-1", "a", "1");
    run(ks, "XADD", "s1", "2-1", "b", "2");
    run(ks, "XADD", "s2", "9-0", "z", "9");

    // entries strictly after 1-1
    assert(run(ks, "XREAD", "STREAMS", "s1", "1-1")
            == "*1\r\n*2\r\n$2\r\ns1\r\n*1\r\n*2\r\n$3\r\n2-1\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n");
    // nothing after the tip -> nil
    assert(run(ks, "XREAD", "STREAMS", "s1", "2-1") == "*-1\r\n");
    assert(run(ks, "XREAD", "STREAMS", "s1", "$") == "*-1\r\n");
    // two streams, one with data
    auto two = run(ks, "XREAD", "STREAMS", "s1", "s2", "2-1", "0");
    assert(two[0 .. 4] == "*1\r\n");
    import std.algorithm : canFind;

    assert(two.canFind("s2") && two.canFind("9-0"));
    // COUNT limits per stream
    assert(run(ks, "XREAD", "COUNT", "1", "STREAMS", "s1", "0")[0 .. 4] == "*1\r\n");
    assert(run(ks, "XREAD", "STREAMS", "s1") ==
            "-ERR Unbalanced 'xread' list of streams: for each stream key an ID, '+', or '$' must be specified.\r\n");
    assert(run(ks, "XREAD", "s1", "0") == "-ERR syntax error\r\n");
}

unittest // globMatch corners
{
    assert(globMatch("*", ""));
    assert(globMatch("*", "anything"));
    assert(globMatch("a*c", "abc"));
    assert(globMatch("a*c", "ac"));
    assert(!globMatch("a*c", "ab"));
    assert(globMatch("a?c", "abc"));
    assert(!globMatch("a?c", "ac"));
    assert(globMatch("*fim", "no fim"));
    assert(!globMatch("", "x"));
    assert(globMatch("", ""));
    // `*` in the subject is not a literal match for the pattern's `*`
    assert(globMatch("*", "*abc"));
    // the empty subject matches only "" and "*" (as redis:8)
    assert(globMatch("*", "") && !globMatch("**", "") && !globMatchFull("**", ""));
    // the full syntax (pinned by test/d/checks/glob_diff.d against redis:8)
    assert(globNeedsFull("a[bc]") && globNeedsFull("a\\*") && !globNeedsFull("a*?b"));
    assert(globMatchFull("h[ae]llo", "hello") && !globMatchFull("h[ae]llo", "hillo"));
    assert(globMatchFull("h[^e]llo", "hallo") && !globMatchFull("h[^e]llo", "hello"));
    assert(globMatchFull("h[a-c]llo", "hbllo") && globMatchFull("h[c-a]llo", "hbllo"));
    assert(globMatchFull("a\\*b", "a*b") && !globMatchFull("a\\*b", "axb"));
    assert(globMatchFull("[\\]]", "]") && globMatchFull("a\\", "a\\"));
    assert(globMatchFull("*[0-9]", "key7") && !globMatchFull("*[0-9]", "keyx"));
}

/// Threads policy: renders INFO's keyspace lines for the partitions the calling
/// thread reports on (null in every other mode).
package __gshared void function(ref ByteBuffer) @nogc nothrow gInfoKeyspaceHook;
