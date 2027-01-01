/**
 * dreads.acl — ACL data model, rule parsing, and permission checks.
 *
 * Users live in a global registry (single-writer thread, like the keyspace).
 * Command permissions are a per-command bitset over the generated category
 * table (dreads.aclcat); key/channel permissions are glob patterns. Passwords
 * are Argon2id (dreads.authpw); a bare SHA-256 hex is accepted for Valkey
 * interop. See AUTH-ACL-PLAN.md. Control-plane: not on the command hot path
 * except the enforcement predicates (aclCanRunCmd/Key/Channel), which the
 * caller must gate behind "is this the unrestricted default user?".
 */
module dreads.acl;

import dreads.hot : hotText;

import dreads.aclcat : AclCat, gCmdCats, aclCatBit;
import dreads.mem : mallocDup, freeSlice;
import dreads.awssign : Signed;
import dreads.resp : RVal;
import emplace.vector : Vector;

/// All ACL category names (for `ACL CAT`), derived from the generated enum.
public immutable string[] aclCatNames = [__traits(allMembers, AclCat)];

/// True once ACL is in use (any SETUSER, or requirepass). While false — the
/// default deployment with only the unrestricted nopass `default` user — the
/// command loop skips enforcement entirely (one global bool test, zero cost).
public __gshared bool gAclActive;

enum size_t NCMD = gCmdCats.length;
enum size_t NW = (NCMD + 63) / 64;

/// A key pattern with its read/write applicability (%R~ / %W~ / %RW~ / ~).
struct KeyPat
{
    const(char)[] pat; // malloc'd
    bool read = true, write = true;
    bool full; // `[...]` / `\` syntax: globMatchFull (set once, at creation)
}

/// Where the subcommands of each command are in gSubCmds.
private struct Subs
{
    ushort start, count;
}

private immutable Subs[NCMD] gSubsOf = () {
    import dreads.aclsub : gSubCmds;

    Subs[NCMD] t;
    foreach (c, ref cmd; gCmdCats)
        foreach (i, ref s; gSubCmds)
            if (s.container == cmd.name)
            {
                if (t[c].count == 0)
                    t[c].start = cast(ushort) i;
                assert(t[c].start + t[c].count == i, "the subcommands of a command are together");
                t[c].count++;
            }
    return t;
}();

private enum size_t NSW = () {
    import dreads.aclsub : gSubCmds;

    return (gSubCmds.length + 63) / 64;
}();

/// Has the command at `cmd` subcommands?
private bool hasSubs(int cmd) @nogc nothrow @safe
{
    return cmd >= 0 && gSubsOf[cmd].count != 0;
}

/// The place in gSubCmds of subcommand `sub` (lowercase) of the command at `cmd`, or -1.
private int subIndex(int cmd, scope const(char)[] sub) @nogc nothrow @safe
{
    import dreads.aclsub : gSubCmds;

    if (cmd < 0)
        return -1;
    immutable r = gSubsOf[cmd];
    foreach (i; r.start .. r.start + r.count)
        if (gSubCmds[i].sub == sub)
            return i;
    return -1;
}

/// A rule about the first argument of a command that has no subcommands (`-select|0`).
/// Overrides the command's bit; later rules for the same pair win.
struct SubRule
{
    int cmd; // aclCmdIndex of the command
    const(char)[] sub; // malloc'd, lowercase argument
    bool allow;
}

/// One permission set (a user's root, or later an ACL v2 selector).
struct AclPerm
{
    ulong[NW] allowed; // per-command allow bits (index = position in gCmdCats)
    // The same for each subcommand, by its place in gSubCmds: CONFIG SET is of @dangerous, CONFIG is not.
    // A command that has them is asked about by these alone; its own bit is for those that do not exist.
    ulong[NSW] allowedSubs;
    bool allKeys;
    bool allChannels;
    Vector!KeyPat keyPats;
    Vector!(const(char)[]) chanPats; // malloc'd
    // dreads extension: NEGATIVE channel patterns (`&!pattern`). A channel is
    // denied if it matches any of these, even under `allchannels`/`&*` — the
    // only way to express "allow all channels except these". Checked BEFORE the
    // allow set in aclCanAccessChannel. Useful for Redis pub/sub AND MQTT topics.
    Vector!(const(char)[]) denyChanPats; // malloc'd

    // command-rule text, kept verbatim so ACL GETUSER/LIST can echo the rules
    // instead of reverse-engineering the bitset (Valkey's approach — a category
    // grant like "+@read" prints as "+@read", not 40 expanded "+cmd"s).
    bool cmdBaseAll; // base is "+@all" (true) or "-@all" (false, the fresh default)
    Vector!(const(char)[]) cmdRules; // malloc'd delta tokens since the last base
    Vector!SubRule subRules; // about first arguments (+select|0)

    // database permissions (Valkey `db=`/`alldbs`/`resetdbs`). dreads has NUM_DBS
    // (16) databases, so the allowed-db set is a bitmask — zero-alloc. `allDbs`
    // (the default) means every db; when false only bits set in `dbMask` are
    // allowed. See dreads.obj.NUM_DBS.
    bool allDbs = true;
    ushort dbMask;

    ~this() @nogc nothrow @trusted
    {
        foreach (i; 0 .. keyPats.length)
            freeSlice(keyPats[i].pat);
        foreach (i; 0 .. chanPats.length)
            freeSlice(chanPats[i]);
        foreach (i; 0 .. denyChanPats.length)
            freeSlice(denyChanPats[i]);
        foreach (i; 0 .. cmdRules.length)
            freeSlice(cmdRules[i]);
        foreach (i; 0 .. subRules.length)
            freeSlice(subRules[i].sub);
    }

    void reset() @nogc nothrow @trusted
    {
        allowed[] = 0;
        allowedSubs[] = 0;
        allKeys = allChannels = false;
        foreach (i; 0 .. keyPats.length)
            freeSlice(keyPats[i].pat);
        keyPats.clear();
        foreach (i; 0 .. chanPats.length)
            freeSlice(chanPats[i]);
        chanPats.clear();
        foreach (i; 0 .. denyChanPats.length)
            freeSlice(denyChanPats[i]);
        denyChanPats.clear();
        cmdBaseAll = false;
        clearCmdRules();
        clearSubRules();
        allDbs = true;
        dbMask = 0;
    }

    // reset the command-rule text to a base (does NOT touch the bitset)
    void setCmdBase(bool all) @nogc nothrow @trusted
    {
        cmdBaseAll = all;
        clearCmdRules();
        clearSubRules(); // +@all/-@all wipe them too
    }

    void addCmdRule(scope const(char)[] tok) @nogc nothrow @trusted
    {
        cmdRules.put(cast(const(char)[]) mallocDup(tok));
    }

    // Record a +/- command/category rule token, normalized to lowercase (command,
    // category and subcommand names are case-insensitive; GETUSER echoes them
    // lowercased). For categories, drop any prior rule for the same category so a
    // re-added `-@hash` moves to the end (lossless compaction, Valkey semantics).
    // Command/subcommand dedup already happened in applyCmdRule via dropCmdRuleFor.
    void addCmdRuleNorm(scope const(char)[] tok) @nogc nothrow @trusted
    {
        char[256] lb = void;
        if (tok.length < 2 || tok.length > lb.length)
        {
            addCmdRule(tok);
            return;
        }
        lb[0] = tok[0]; // sign (+/-) kept verbatim
        foreach (i; 1 .. tok.length)
        {
            auto ch = tok[i];
            lb[i] = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
        }
        auto ntok = cast(const(char)[]) lb[0 .. tok.length];
        if (tok[1] == '@')
            dropCatRule(ntok[2 .. $]); // dedup by category name (any sign)
        addCmdRule(ntok);
    }

    // Drop any cmdRule that is a category (+@x / -@x) whose name equals catLower.
    void dropCatRule(scope const(char)[] catLower) @nogc nothrow @trusted
    {
        size_t w = 0;
        foreach (r; 0 .. cmdRules.length)
        {
            auto t = cmdRules[r];
            bool isCat = t.length >= 2 && (t[0] == '+' || t[0] == '-') && t[1] == '@';
            if (isCat && eqLower(t[2 .. $], catLower))
                freeSlice(cmdRules[r]);
            else
            {
                cmdRules[w] = cmdRules[r];
                w++;
            }
        }
        while (cmdRules.length > w)
            cmdRules.popBack();
    }

    // Engulf: adding `+memory` collapses a prior `+memory|doctor` so GETUSER
    // shows the whole command, not stale subcommand tokens (Valkey semantics).
    // `whole` drops every rule for the command; else only the exact cmd|sub.
    // Order of surviving tokens is preserved (GETUSER echoes them in order).
    void dropCmdRuleFor(scope const(char)[] cmdLower, scope const(char)[] subLower,
            bool whole) @nogc nothrow @trusted
    {
        size_t w = 0;
        foreach (r; 0 .. cmdRules.length)
        {
            if (cmdRuleMatches(cmdRules[r], cmdLower, subLower, whole))
                freeSlice(cmdRules[r]);
            else
            {
                cmdRules[w] = cmdRules[r];
                w++;
            }
        }
        while (cmdRules.length > w)
            cmdRules.popBack();
    }

    // does rule token `tok` (+cmd / -cmd|sub) target this command (+ sub)?
    private static bool cmdRuleMatches(scope const(char)[] tok, scope const(char)[] cmdLower,
            scope const(char)[] subLower, bool whole) @nogc nothrow @safe
    {
        if (tok.length < 2 || (tok[0] != '+' && tok[0] != '-') || tok[1] == '@')
            return false;
        auto rest = tok[1 .. $];
        size_t bar = rest.length;
        foreach (i, ch; rest)
            if (ch == '|')
            {
                bar = i;
                break;
            }
        if (!eqLower(rest[0 .. bar], cmdLower))
            return false;
        if (whole)
            return true; // whole-command rule engulfs every sub of this command
        auto tsub = bar < rest.length ? rest[bar + 1 .. $] : null;
        return eqLower(tsub, subLower);
    }

    private static bool eqLower(scope const(char)[] a, scope const(char)[] b) @nogc nothrow @safe
    {
        if (a.length != b.length)
            return false;
        foreach (i, ch; a)
        {
            auto x = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
            if (x != b[i])
                return false;
        }
        return true;
    }

    // record a rule about a first argument; drop any earlier one for the same pair
    void setSubRule(int cmd, scope const(char)[] sub, bool allow) @nogc nothrow @trusted
    {
        foreach (i; 0 .. subRules.length)
            if (subRules[i].cmd == cmd && subRules[i].sub == sub)
            {
                subRules[i].allow = allow;
                return;
            }
        subRules.put(SubRule(cmd, cast(const(char)[]) mallocDup(sub), allow));
    }

    // a whole-command rule (+select / -select) supersedes those about its arguments
    void dropSubRules(int cmd) @nogc nothrow @trusted
    {
        for (size_t i = 0; i < subRules.length;)
            if (subRules[i].cmd == cmd)
            {
                freeSlice(subRules[i].sub);
                subRules[i] = subRules[subRules.length - 1];
                subRules.popBack();
            }
            else
                i++;
    }

    private void clearCmdRules() @nogc nothrow @trusted
    {
        foreach (i; 0 .. cmdRules.length)
            freeSlice(cmdRules[i]);
        cmdRules.clear();
    }

    private void clearSubRules() @nogc nothrow @trusted
    {
        foreach (i; 0 .. subRules.length)
            freeSlice(subRules[i].sub);
        subRules.clear();
    }
}

/// Made of a password at `>password`, the only moment it is there to be read.
struct Verifiers
{
    // SCRAM-SHA-256/512 (Kafka): one salt for both
    ubyte[16] scramSalt;
    uint scramIter;
    ubyte[32] scram256Stored, scram256Server;
    ubyte[64] scram512Stored, scram512Server;
    ubyte[64] aws; // signatures of AWS (SQS): dreads.awssign
    bool hasScram, hasAws;
}

/// An ACL user.
struct AclUser
{
    ulong id; // stable, monotonic — lets a script carry "which user" as a scalar
    const(char)[] name; // malloc'd
    bool enabled;
    bool nopass;
    Vector!(const(char)[]) passwords; // malloc'd hashes (Argon2id PHC or sha256 hex)
    // Of each password (at the same place): what checks it where the client does not send it. It goes with it.
    // Null: the password was given as a hash.
    Vector!(Verifiers*) verifiers;
    AclPerm root;
    // `(rules)`: other sets of permissions, each on its own. A command is allowed that the root or one
    // of them allows whole. Each is a user without a name, of whom only `root` counts.
    Vector!(AclUser*) selectors;

    ~this() @nogc nothrow @trusted
    {
        freeSlice(name);
        foreach (i; 0 .. passwords.length)
            freeSlice(passwords[i]);
        foreach (i; 0 .. verifiers.length)
            wipe(verifiers[i]);
        clearSelectors();
    }

    void clearSelectors() @nogc nothrow @trusted
    {
        import core.stdc.stdlib : free;

        foreach (i; 0 .. selectors.length)
        {
            destroy(*selectors[i]);
            free(selectors[i]);
        }
        selectors.clear();
    }
}

// --- bitset helpers ----------------------------------------------------------

private void bitSet(size_t N)(ref ulong[N] bits, size_t i, bool on) @nogc nothrow @safe
{
    if (on)
        bits[i >> 6] |= 1UL << (i & 63);
    else
        bits[i >> 6] &= ~(1UL << (i & 63));
}

private bool bitGet(size_t N)(ref const ulong[N] bits, size_t i) @nogc nothrow @safe
{
    return (bits[i >> 6] & (1UL << (i & 63))) != 0;
}

import dreads.dict : Dict;

/// Command name (lowercase) -> its index in gCmdCats, or -1.
///
/// Compile-time generated, NOT a runtime hash table: a Dict here cost ~11% on the
/// enforcement hot path — its bucket array is touched ONLY by ACL, so it fell cold
/// between commands and every lookup ate a data-cache miss. Everything below
/// lives in the instruction stream (no cold data to miss).
///
/// It was a `static foreach` string switch; druntime lowers that to a binary
/// search of memcmp calls over a length-sorted table, so EVERY command paid
/// ~log2(bucket) libc memcmp calls, and adding a name made its whole length
/// bucket slower (appending the 4-letter vector commands cost INCR +77 instr/op).
/// Now: switch on the LENGTH, then on the name packed into integers. A name of
/// <= 8 bytes packed little-endian into a ulong is exact, so one integer switch
/// decides it with no memcmp at all. Longer names (9..24) switch on a mix of
/// their three packed words — distinct per length, asserted at compile time —
/// then confirm with one comparison.
int aclCmdIndex(scope const(char)[] lower) @trusted nothrow @nogc
{
    immutable len = lower.length;
    if (len == 0 || len > 24)
        return -1;
    immutable ulong w0 = cmdPackWord(lower, 0);
    mixin(genCmdIndexSwitch());
}

/// Little-endian pack of lower[off .. off+8] (zero-padded past the end).
private ulong cmdPackWord(scope const(char)[] s, size_t off) @trusted nothrow @nogc pure
{
    if (off >= s.length)
        return 0;
    immutable n = s.length - off;
    if (n >= 8 && !__ctfe)
        return *cast(const(ulong)*)(s.ptr + off); // x86-64: unaligned load is fine
    ulong w = 0;
    foreach (k; 0 .. (n < 8 ? n : 8))
        w |= cast(ulong) cast(ubyte) s[off + k] << (8 * k);
    return w;
}

private ulong cmdMixWords(ulong w0, ulong w1, ulong w2) @safe nothrow @nogc pure
{
    return w0 ^ (w1 * 0x9E3779B97F4A7C15UL) ^ (w2 * 0xC2B2AE3D27D4EB4FUL);
}

// CTFE: the nested length / packed-word switch body for aclCmdIndex.
private string genCmdIndexSwitch()
{
    import std.conv : to;

    string s = "switch (len)\n{\n";
    foreach (L; 1 .. 25)
    {
        bool any = false;
        foreach (c; gCmdCats)
            if (c.name.length == L)
                any = true;
        if (!any)
            continue;
        s ~= "case " ~ L.to!string ~ ":\n{\n";
        if (L <= 8)
        {
            s ~= "switch (w0)\n{\n";
            foreach (i, c; gCmdCats)
                if (c.name.length == L)
                    s ~= "case " ~ cmdPackWord(c.name, 0).to!string ~ "UL: return "
                        ~ i.to!string ~ ";\n";
        }
        else
        {
            ulong[] seen;
            foreach (i, c; gCmdCats)
                if (c.name.length == L)
                {
                    immutable h = cmdMixWords(cmdPackWord(c.name, 0),
                            cmdPackWord(c.name, 8), cmdPackWord(c.name, 16));
                    foreach (x; seen)
                        assert(x != h, "aclCmdIndex: packed-word mix collision at " ~ c.name);
                    seen ~= h;
                }
            s ~= "immutable ulong h = cmdMixWords(w0, cmdPackWord(lower, 8), cmdPackWord(lower, 16));\n";
            s ~= "switch (h)\n{\n";
            foreach (i, c; gCmdCats)
                if (c.name.length == L)
                    s ~= "case " ~ cmdMixWords(cmdPackWord(c.name, 0), cmdPackWord(c.name, 8),
                            cmdPackWord(c.name, 16)).to!string ~ "UL: return lower == gCmdCats["
                        ~ i.to!string ~ "].name ? " ~ i.to!string ~ " : -1;\n";
        }
        s ~= "default: return -1;\n}\n}\n";
    }
    s ~= "default: return -1;\n}\n";
    return s;
}

unittest
{
    // exhaustive: every table name maps to its own index ...
    foreach (i, c; gCmdCats)
        assert(aclCmdIndex(c.name) == cast(int) i, c.name);
    // ... and near-misses of every name map to -1 or to ANOTHER exact name
    foreach (i, c; gCmdCats)
    {
        char[32] b = void;
        b[0 .. c.name.length] = c.name;
        immutable n = c.name.length;
        int probe(scope const(char)[] s)
        {
            immutable r = aclCmdIndex(s);
            assert(r == -1 || gCmdCats[r].name == s, s);
            return r;
        }
        probe(b[0 .. n - 1]); // prefix
        b[n] = 'x';
        probe(b[0 .. n + 1]); // extended
        b[n - 1] = cast(char)(b[n - 1] ^ 1);
        probe(b[0 .. n]); // last byte flipped
        b[n - 1] = c.name[n - 1];
        b[0] = cast(char)(b[0] ^ 0x20); // uppercased first letter: contract is lowercase
        assert(probe(b[0 .. n]) == -1);
    }
    assert(aclCmdIndex("") == -1);
    assert(aclCmdIndex("averyveryveryverylongcommandname") == -1);
}

private void allowCategory(ref AclPerm p, uint catBit, bool allow) @nogc nothrow @safe
{
    foreach (i, ref c; gCmdCats)
        if (c.cats & catBit)
            bitSet(p.allowed, i, allow);
    import dreads.aclsub : gSubCmds;

    foreach (i, ref s; gSubCmds)
        if (s.cats & catBit)
            bitSet(p.allowedSubs, i, allow);
}

private void allowAll(ref AclPerm p, bool allow) @nogc nothrow @safe
{
    p.allowed[] = allow ? ulong.max : 0;
    p.allowedSubs[] = p.allowed[0];
}

// --- rule parsing ------------------------------------------------------------

private enum NO_SUCH_PASSWORD = "The password you are trying to remove from the user does not exist";
private enum UNKNOWN_COMMAND = "Unknown command or category name in ACL";
private enum BAD_HASH = "The password hash must be exactly 64 characters and contain only lowercase hexadecimal characters";

/// Apply one ACL rule token to a user. Returns false on a rule that is not valid, with the
/// whole error in `err` (good until the next call). `logged`: from a log or a snapshot, where
/// what an older version took has to stay as it was.
bool aclApplyRule(AclUser* u, scope const(char)[] tok, ref const(char)[] err, bool logged = false) @trusted
{
    static ByteBuffer whole; // TLS

    const(char)[] why = "Syntax error";
    if (applyRule(u, tok, why, logged))
        return true;
    whole.clear();
    whole.append("ERR Error in ACL SETUSER modifier '");
    foreach (ch; tok)
        whole.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
    whole.append("': ");
    whole.append(why);
    err = cast(const(char)[]) whole.data;
    return false;
}

/// Argon2id hashing of `>pass` happens here (a control-plane cost, ~tens of ms — SETUSER is an
/// admin command).
private bool applyRule(AclUser* u, scope const(char)[] tok, ref const(char)[] err, bool logged) @trusted
{
    import dreads.authpw : hashPassword, verifyPassword;

    if (tok.length == 0)
        return true;
    char[24] low = void;
    const given = tok;
    if (tok.length <= low.length) // the words, in any case
    {
        foreach (i, ch; tok)
            low[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
        tok = low[0 .. tok.length];
    }
    if (tok == "on") { u.enabled = true; return true; }
    if (tok == "off") { u.enabled = false; return true; }
    if (tok == "nopass") { u.nopass = true; clearPasswords(u); return true; }
    if (tok == "resetpass") { u.nopass = false; clearPasswords(u); return true; }
    if (tok == "reset") { aclResetUser(u); return true; }
    if (tok == "allkeys" || tok == "~*") { u.root.allKeys = true; return true; }
    if (tok == "resetkeys") { u.root.allKeys = false; freeKeyPats(u); return true; }
    if (tok == "allchannels" || tok == "&*") { u.root.allChannels = true; return true; }
    if (tok == "resetchannels" || tok == "nochannels")
    {
        u.root.allChannels = false;
        freeChanPats(u);
        return true;
    }
    if (tok == "alldbs") { u.root.allDbs = true; u.root.dbMask = 0; return true; }
    if (tok == "resetdbs") { u.root.allDbs = false; u.root.dbMask = 0; return true; }
    if (tok.length >= 3 && (tok[0] == 'd' || tok[0] == 'D')
            && (tok[1] == 'b' || tok[1] == 'B') && tok[2] == '=')
        return applyDbRule(u, tok[3 .. $], err);
    if (tok == "allcommands" || tok == "+@all")
    {
        allowAll(u.root, true);
        u.root.setCmdBase(true);
        return true;
    }
    if (tok == "nocommands" || tok == "-@all")
    {
        allowAll(u.root, false);
        u.root.setCmdBase(false);
        return true;
    }
    // accepted no-ops: sanitize-payload is a DUMP-safety flag
    if (tok == "sanitize-payload" || tok == "nosanitize-payload" || tok == "skip-sanitize-payload")
        return true;
    if (tok == "clearselectors")
    {
        u.clearSelectors();
        return true;
    }
    tok = given;

    if (tok.length > 6 && tok[0 .. 6] == "scram=")
    {
        // canonical/replay form: scram=<iter>:<b64 salt>:<b64 st256>:<b64
        // sv256>:<b64 st512>:<b64 sv512> — verifiers verbatim, no re-derive
        import dreads.tls : b64dec;

        auto v = lastVerifiers(u);
        if (v is null)
        {
            err = "malformed";
            return false;
        }

        auto rest = tok[6 .. $];
        const(char)[][6] parts;
        size_t np, st;
        foreach (i, ch; rest)
            if (ch == ':')
            {
                if (np < 5)
                    parts[np++] = rest[st .. i];
                st = i + 1;
            }
        if (np != 5)
        {
            err = "malformed";
            return false;
        }
        parts[np++] = rest[st .. $];
        uint iter;
        foreach (ch; parts[0])
        {
            if (ch < '0' || ch > '9')
            {
                err = "malformed";
                return false;
            }
            iter = iter * 10 + (ch - '0');
        }
        ubyte[80] db = void;
        auto salt = b64dec(parts[1], db[0 .. 24]);
        bool ok = salt !is null && salt.length == 16;
        if (ok)
            v.scramSalt[] = salt[0 .. 16];
        auto s256 = b64dec(parts[2], db[0 .. 48]);
        ok = ok && s256 !is null && s256.length == 32;
        if (ok)
            v.scram256Stored[] = s256[0 .. 32];
        auto v256 = b64dec(parts[3], db[0 .. 48]);
        ok = ok && v256 !is null && v256.length == 32;
        if (ok)
            v.scram256Server[] = v256[0 .. 32];
        auto s512 = b64dec(parts[4], db[0 .. 80]);
        ok = ok && s512 !is null && s512.length == 64;
        if (ok)
            v.scram512Stored[] = s512[0 .. 64];
        auto v512 = b64dec(parts[5], db[0 .. 80]);
        ok = ok && v512 !is null && v512.length == 64;
        if (ok)
            v.scram512Server[] = v512[0 .. 64];
        if (!ok)
        {
            err = "malformed";
            return false;
        }
        v.scramIter = iter;
        v.hasScram = true;
        return true;
    }
    if (tok.length > 5 && tok[0 .. 5] == "aws4=")
    {
        import dreads.tls : b64dec;

        ubyte[96] db = void;
        auto v = lastVerifiers(u);
        auto k = tok.length == 5 + 88 ? b64dec(tok[5 .. $], db[]) : null;
        if (v is null || k is null || k.length != 64)
        {
            err = "malformed";
            return false;
        }
        v.aws[] = k[0 .. 64];
        v.hasAws = true;
        return true;
    }

    switch (tok[0])
    {
    case '(':
        return addSelector(u, tok, err, logged);
    case '>':
        {
            import dreads.awssign : keep;
            import dreads.tls : scramDerive, tlsRandBytes;

            const pass = tok[1 .. $];
            u.nopass = false;
            foreach (i; 0 .. u.passwords.length)
                if (verifyPassword(pass, u.passwords[i]))
                {
                    if (u.verifiers[i] !is null)
                        return true; // it is there already, and once is enough: `<` has to take it away
                    removePasswordAt(u, i);
                    break;
                }
            addPassword(u, hashPassword(pass));
            if (auto v = lastVerifiers(u))
            {
                v.aws = keep(pass);
                v.hasAws = true;
                if (tlsRandBytes(v.scramSalt))
                {
                    v.scramIter = 4096;
                    scramDerive(pass, v.scramSalt, v.scramIter, false, v.scram256Stored, v.scram256Server);
                    scramDerive(pass, v.scramSalt, v.scramIter, true, v.scram512Stored, v.scram512Server);
                    v.hasScram = true;
                }
            }
        }
        return true;
    case '#':
        {
            auto h = tok[1 .. $];
            // A bare SHA-256 hex (Valkey interop) OR a dreads Argon2id PHC string.
            // The latter is what the canonical propagation form carries so the
            // AOF/raft log stores the already-hashed password verbatim (no
            // re-hash on replay — deterministic, and Argon2 is too slow to redo).
            if (!isSha256Hex(h) && !(h.length >= 7 && h[0 .. 7] == "$argon2"))
            {
                err = BAD_HASH;
                return false;
            }
            u.nopass = false;
            foreach (i; 0 .. u.passwords.length)
                if (u.passwords[i] == h)
                    return true;
            addPassword(u, h);
            return true;
        }
    case '<':
        // remove a password by plaintext (verify against each stored hash)
        foreach (i; 0 .. u.passwords.length)
            if (verifyPassword(tok[1 .. $], u.passwords[i]))
            {
                removePasswordAt(u, i);
                return true;
            }
        err = NO_SUCH_PASSWORD;
        return false;
    case '!':
        {
            // remove a password by its hash, as ACL GETUSER tells it
            auto h = tok[1 .. $];
            if (!isSha256Hex(h) && !(h.length >= 7 && h[0 .. 7] == "$argon2"))
            {
                err = BAD_HASH;
                return false;
            }
            foreach (i; 0 .. u.passwords.length)
                if (u.passwords[i] == h)
                {
                    removePasswordAt(u, i);
                    return true;
                }
            err = NO_SUCH_PASSWORD;
            return false;
        }
    case '+':
        if (!applyCmdRule(u, tok[1 .. $], true, err))
            return false;
        u.root.addCmdRuleNorm(tok);
        return true;
    case '-':
        if (!logged && isFirstArgRule(tok[1 .. $]))
        {
            err = UNKNOWN_COMMAND; // (one can be given, not taken: Redis has it so)
            return false;
        }
        if (!applyCmdRule(u, tok[1 .. $], false, err))
            return false;
        u.root.addCmdRuleNorm(tok);
        return true;
    case '~':
        return addKeyPat(u, tok[1 .. $], true, true, err, logged);
    case '%':
        return applyKeyPatWithFlags(u, tok[1 .. $], err, logged);
    case '&':
        // dreads extension: `&!pattern` DENIES a channel (even under allchannels).
        if (tok.length >= 2 && tok[1] == '!')
        {
            foreach (i; 0 .. u.root.denyChanPats.length)
                if (u.root.denyChanPats[i] == tok[2 .. $])
                    return true;
            u.root.denyChanPats.put(cast(const(char)[]) mallocDup(tok[2 .. $]));
        }
        else
        {
            if (u.root.allChannels && !logged)
            {
                err = "Adding a pattern after the * pattern (or the 'allchannels' flag) is not valid and does not have any effect."
                    ~ " Try 'resetchannels' to start with an empty list of channels";
                return false;
            }
            foreach (i; 0 .. u.root.chanPats.length)
                if (u.root.chanPats[i] == tok[1 .. $])
                    return true;
            u.root.chanPats.put(cast(const(char)[]) mallocDup(tok[1 .. $]));
        }
        return true;
    default:
        err = "Syntax error";
        return false;
    }
}

// Parse a `db=<id>[,<id>...]` rule into the allowed-db bitmask. Rejects empty
// lists, leading/trailing/empty tokens (syntax error) and out-of-range ids
// (dreads has NUM_DBS databases). Matches Valkey `db=` semantics.
private bool applyDbRule(AclUser* u, scope const(char)[] list,
        ref const(char)[] err) @trusted
{
    import dreads.obj : NUM_DBS;

    if (list.length == 0 || list[0] == ',' || list[$ - 1] == ',')
    {
        err = "Syntax error";
        return false;
    }
    ushort mask;
    size_t i;
    while (i < list.length)
    {
        size_t j = i;
        while (j < list.length && list[j] != ',')
            j++;
        auto tok = list[i .. j];
        if (tok.length == 0) // empty token between commas
        {
            err = "Syntax error";
            return false;
        }
        long v;
        foreach (ch; tok)
        {
            if (ch < '0' || ch > '9')
            {
                err = "Syntax error";
                return false;
            }
            v = v * 10 + (ch - '0');
            if (v > NUM_DBS) // clamp early — anything past range is rejected
                break;
        }
        if (v >= NUM_DBS)
        {
            err = "The provided database ID is out of range";
            return false;
        }
        mask |= cast(ushort)(1 << cast(uint) v);
        i = (j < list.length) ? j + 1 : j;
    }
    u.root.allDbs = false;
    u.root.dbMask = mask;
    return true;
}

/// Rules as a client gives them: a selector may come in pieces, `(~a` `+get)`.
bool aclApplyRules(AclUser* u, scope const(RVal)[] rules, ref const(char)[] err) @trusted
{
    static ByteBuffer whole, no; // TLS

    for (size_t i = 0; i < rules.length; i++)
    {
        const(char)[] tok = rules[i].str;
        if (tok.length && tok[0] == '(' && tok[$ - 1] != ')')
        {
            whole.clear();
            whole.append(tok);
            do
            {
                if (++i == rules.length)
                {
                    no.clear();
                    no.append("ERR Unmatched parenthesis in acl selector starting at '");
                    foreach (ch; tok)
                        no.appendByte(ch == '\r' || ch == '\n' ? ' ' : ch);
                    no.append("'.");
                    err = cast(const(char)[]) no.data;
                    return false;
                }
                whole.append(" ");
                whole.append(rules[i].str);
            }
            while (rules[i].str.length == 0 || rules[i].str[$ - 1] != ')');
            tok = cast(const(char)[]) whole.data;
        }
        if (!aclApplyRule(u, tok, err))
            return false;
    }
    return true;
}

/// `(rules)`, of the rules that say what is allowed; the others are the user's.
private bool addSelector(AclUser* u, scope const(char)[] tok, ref const(char)[] err, bool logged) @trusted
{
    import core.lifetime : emplace;
    import core.stdc.stdlib : malloc;

    if (tok[$ - 1] != ')')
        return false;
    auto sel = cast(AclUser*) malloc(AclUser.sizeof);
    emplace(sel);
    bool kept = false;
    scope (exit)
        if (!kept)
            aclFreeUser(sel);
    auto rest = tok[1 .. $ - 1];
    while (rest.length)
    {
        size_t n = 0;
        while (n < rest.length && rest[n] != ' ')
            n++;
        if (n && (!isPermRule(rest[0 .. n]) || !applyRule(sel, rest[0 .. n], err, logged)))
            return false;
        rest = rest[n < rest.length ? n + 1 : n .. $];
    }
    u.selectors.put(sel);
    kept = true;
    return true;
}

private bool isPermRule(scope const(char)[] tok) @nogc nothrow @safe
{
    switch (tok[0])
    {
    case '+', '-', '~', '%', '&':
        return true;
    default:
        static foreach (w; ["allkeys", "resetkeys", "allchannels", "resetchannels", "nochannels", "allcommands", "nocommands", "alldbs",
                "resetdbs"])
            if (kwLit(tok, w))
                return true;
        return tok.length > 3 && kwLit(tok[0 .. 3], "db=");
    }
}

private bool applyCmdRule(AclUser* u, scope const(char)[] spec, bool allow,
        ref const(char)[] err) @trusted
{
    if (spec.length == 0)
    {
        err = UNKNOWN_COMMAND;
        return false;
    }
    if (spec[0] == '@')
    {
        // category names are case-insensitive (@HASH == @hash)
        char[64] cb = void;
        auto cat = spec[1 .. $];
        uint bit;
        if (cat.length && cat.length <= cb.length)
        {
            foreach (i, ch; cat)
                cb[i] = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
            bit = aclCatBit(cast(const(char)[]) cb[0 .. cat.length]);
        }
        if (bit == 0)
        {
            err = UNKNOWN_COMMAND;
            return false;
        }
        allowCategory(u.root, bit, allow);
        return true;
    }
    // split an optional |subcommand suffix (+client|id → cmd "client", sub "id")
    auto name = spec;
    const(char)[] sub;
    foreach (i, ch; spec)
        if (ch == '|')
        {
            name = spec[0 .. i];
            sub = spec[i + 1 .. $];
            break;
        }
    char[64] lb = void;
    if (name.length > lb.length)
    {
        err = UNKNOWN_COMMAND;
        return false;
    }
    foreach (i, ch; name)
        lb[i] = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
    auto idx = aclCmdIndex(lb[0 .. name.length]);
    if (idx < 0)
    {
        err = UNKNOWN_COMMAND;
        return false;
    }
    if (sub.length == 0 && name.length < spec.length) // "get|"
        return false;
    if (sub.length)
    {
        // sub may hold a further '|'. First segment = the subcommand/first-arg.
        size_t seg = sub.length;
        foreach (i, ch; sub)
            if (ch == '|')
            {
                seg = i;
                break;
            }
        char[64] sb = void;
        if (seg > sb.length)
            return false;
        foreach (i; 0 .. seg)
            sb[i] = (sub[i] >= 'A' && sub[i] <= 'Z') ? cast(char)(sub[i] + 32) : sub[i];
        auto slow = sb[0 .. seg];
        if (aclIsContainer(lb[0 .. name.length]))
        {
            // container: the segment must be a real subcommand; a further '|'
            // (config|get|appendonly) is an unsupported first-arg of a subcommand
            if (!aclSubExists(lb[0 .. name.length], slow))
            {
                err = UNKNOWN_COMMAND;
                return false;
            }
            if (seg < sub.length)
            {
                err = "Allowing first-arg of a"
                    ~ " subcommand is not supported";
                return false;
            }
        }
        else
        {
            // non-container: `|arg` is a first-arg rule (e.g. select|0). A second
            // '|' would be two first-args — unsupported → "Unknown command…".
            if (seg < sub.length)
            {
                err = UNKNOWN_COMMAND;
                return false;
            }
        }
        // (the rule text is echoed verbatim)
        u.root.dropCmdRuleFor(lb[0 .. name.length], slow, false); // replace same key
        immutable at = subIndex(idx, slow);
        if (at >= 0)
            bitSet(u.root.allowedSubs, at, allow);
        else
            u.root.setSubRule(idx, slow, allow);
        return true;
    }
    // a whole-command rule supersedes (engulfs) its subcommand overrides
    u.root.dropCmdRuleFor(lb[0 .. name.length], null, true);
    u.root.dropSubRules(idx);
    bitSet(u.root.allowed, idx, allow);
    foreach (i; gSubsOf[idx].start .. gSubsOf[idx].start + gSubsOf[idx].count)
        bitSet(u.root.allowedSubs, i, allow);
    return true;
}

/// Is `sub` a real subcommand of container `cmd` (both lowercase)?
bool aclSubExists(scope const(char)[] cmd, scope const(char)[] sub) @trusted nothrow @nogc
{
    import dreads.aclsub : gSubCmds;

    foreach (ref sc; gSubCmds)
        if (sc.container == cmd && sc.sub == sub)
            return true;
    return false;
}

/// Does `cmd` (lowercase) have subcommands (CONFIG, CLIENT, …)? If not, a
/// `cmd|arg` rule is a first-arg restriction (select|0), not a subcommand.
bool aclIsContainer(scope const(char)[] cmd) @trusted nothrow @nogc
{
    import dreads.aclsub : gSubCmds;

    foreach (ref sc; gSubCmds)
        if (sc.container == cmd)
            return true;
    return false;
}

/// `cmd|arg` of a command that has no subcommands (select|0)?
private bool isFirstArgRule(scope const(char)[] spec) @trusted nothrow @nogc
{
    char[32] low = void;
    foreach (i, ch; spec)
    {
        if (ch == '|')
            return !aclIsContainer(low[0 .. i]);
        if (i == low.length)
            break;
        low[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    }
    return false;
}

private bool addKeyPat(AclUser* u, scope const(char)[] pat, bool r, bool w, ref const(char)[] err, bool logged) @trusted
{
    import dreads.commands : globNeedsFull;

    if (u.root.allKeys && r && w && !logged)
    {
        err = "Adding a pattern after the * pattern (or the 'allkeys' flag) is not valid and does not have any effect."
            ~ " Try 'resetkeys' to start with an empty list of patterns";
        return false;
    }
    foreach (i; 0 .. u.root.keyPats.length)
        if (u.root.keyPats[i].pat == pat) // the same again: what it may, added up
        {
            u.root.keyPats[i].read |= r;
            u.root.keyPats[i].write |= w;
            return true;
        }
    u.root.keyPats.put(KeyPat(cast(const(char)[]) mallocDup(pat), r, w, globNeedsFull(pat)));
    return true;
}

private bool applyKeyPatWithFlags(AclUser* u, scope const(char)[] spec,
        ref const(char)[] err, bool logged) @trusted
{
    // %[RW]~pattern
    bool r, w;
    size_t i = 0;
    for (; i < spec.length && spec[i] != '~'; i++)
    {
        if (spec[i] == 'R' || spec[i] == 'r')
            r = true;
        else if (spec[i] == 'W' || spec[i] == 'w')
            w = true;
        else
        {
            err = "Syntax error";
            return false;
        }
    }
    if (!r && !w)
    {
        err = "Syntax error";
        return false;
    }
    return addKeyPat(u, i < spec.length ? spec[i + 1 .. $] : "", r, w, err, logged); // (`%RW` alone: the key with no name)
}

private void clearPasswords(AclUser* u) @nogc nothrow @trusted
{
    foreach (i; 0 .. u.passwords.length)
        freeSlice(u.passwords[i]);
    u.passwords.clear();
    foreach (i; 0 .. u.verifiers.length)
        wipe(u.verifiers[i]);
    u.verifiers.clear();
}

/// What checks a password goes with it: one that was taken away opens no door at all.
private void removePasswordAt(AclUser* u, size_t idx) @nogc nothrow @trusted
{
    freeSlice(u.passwords[idx]);
    wipe(u.verifiers[idx]);
    foreach (i; idx .. u.passwords.length - 1) // (in the order they came: SCRAM is told of the last)
    {
        u.passwords[i] = u.passwords[i + 1];
        u.verifiers[i] = u.verifiers[i + 1];
    }
    u.passwords.popBack();
    u.verifiers.popBack();
}

private void addPassword(AclUser* u, scope const(char)[] hash) @nogc nothrow @trusted
{
    u.passwords.put(cast(const(char)[]) mallocDup(hash));
    u.verifiers.put(cast(Verifiers*) null);
}

/// Those of the last password, made if there are none; null: no password, or no memory.
private Verifiers* lastVerifiers(AclUser* u) @nogc nothrow @trusted
{
    import core.stdc.stdlib : calloc;

    if (u.verifiers.length == 0)
        return null;
    if (u.verifiers[u.verifiers.length - 1] is null)
        u.verifiers[u.verifiers.length - 1] = cast(Verifiers*) calloc(1, Verifiers.sizeof);
    return u.verifiers[u.verifiers.length - 1];
}

private void wipe(Verifiers* v) @nogc nothrow @trusted
{
    import core.stdc.stdlib : free;

    if (v is null)
        return;
    (cast(ubyte*) v)[0 .. Verifiers.sizeof] = 0;
    free(v);
}

/// What SCRAM is to be spoken with: of the last password it can be. Null: of none.
const(Verifiers)* aclScram(const(AclUser)* u) @nogc nothrow @trusted
{
    foreach_reverse (i; 0 .. u.verifiers.length)
        if (u.verifiers[i] !is null && u.verifiers[i].hasScram)
            return u.verifiers[i];
    return null;
}

private void freeKeyPats(AclUser* u) @nogc nothrow @trusted
{
    foreach (i; 0 .. u.root.keyPats.length)
        freeSlice(u.root.keyPats[i].pat);
    u.root.keyPats.clear();
}

private void freeChanPats(AclUser* u) @nogc nothrow @trusted
{
    foreach (i; 0 .. u.root.chanPats.length)
        freeSlice(u.root.chanPats[i]);
    u.root.chanPats.clear();
    foreach (i; 0 .. u.root.denyChanPats.length)
        freeSlice(u.root.denyChanPats[i]);
    u.root.denyChanPats.clear();
}

/// `reset`: back to a fresh, disabled, no-permission user (keeping the name).
void aclResetUser(AclUser* u) @nogc nothrow @trusted
{
    u.enabled = false;
    u.nopass = false;
    clearPasswords(u);
    u.root.reset();
    u.clearSelectors();
}

private bool isSha256Hex(scope const(char)[] s) @nogc nothrow @safe
{
    if (s.length != 64)
        return false;
    foreach (c; s)
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')))
            return false;
    return true;
}

// --- permission checks (enforcement) ----------------------------------------

/// Can this user run the command at `cmdIdx` (aclCmdIndex)? A negative index
/// (command not in the table) is treated as allowed — unknown/new commands are
/// not gated until they are catalogued.
bool aclCanRunCmd(const(AclUser)* u, int cmdIdx) @nogc nothrow @safe
{
    // NOTE: `off` (disabled) is an AUTH-time concern only — it blocks new logins
    // (checked in the AUTH path), but an already-authenticated connection retains
    // its command permissions, and ACL DRYRUN ignores on/off entirely. So the
    // enablement flag must NOT gate command checks here.
    if (cmdIdx < 0)
        return false; // what is not known is not allowed
    return bitGet(u.root.allowed, cast(size_t) cmdIdx);
}

/// Like aclCanRunCmd, of its subcommand `sub` (or first argument; lowercase, empty for none).
bool aclCanRunCmdSub(const(AclUser)* u, int cmdIdx, scope const(char)[] sub) @nogc nothrow @safe
{
    if (sub.length && hasSubs(cmdIdx))
    {
        immutable at = subIndex(cmdIdx, sub);
        if (at >= 0)
            return bitGet(u.root.allowedSubs, at);
    }
    else if (sub.length && u.root.subRules.length)
        foreach (i; 0 .. u.root.subRules.length)
        {
            auto sr = u.root.subRules[i];
            if (sr.cmd == cmdIdx && sr.sub == sub)
                return sr.allow;
        }
    return aclCanRunCmd(u, cmdIdx);
}

/// True if the user has any rule about a first argument of this command — the denial
/// message then names it.
bool aclCmdHasSubRule(const(AclUser)* u, int cmdIdx) @nogc nothrow @safe
{
    foreach (i; 0 .. u.root.subRules.length)
        if (u.root.subRules[i].cmd == cmdIdx)
            return true;
    return false;
}

/// Can this user touch `key` for the required access (read and/or write)?
bool aclCanAccessKey(const(AclUser)* u, scope const(char)[] key, bool needRead,
        bool needWrite) @nogc nothrow @trusted
{
    if (rootMayKey(u, key, needRead, needWrite))
        return true;
    foreach (i; 0 .. u.selectors.length)
        if (rootMayKey(u.selectors[i], key, needRead, needWrite))
            return true;
    return false;
}

private bool rootMayKey(const(AclUser)* u, scope const(char)[] key, bool needRead, bool needWrite) @nogc nothrow @trusted
{
    import dreads.commands : globMatch, globMatchFull;

    if (u.root.allKeys)
        return true;
    foreach (i; 0 .. u.root.keyPats.length)
    {
        auto kp = u.root.keyPats[i];
        if ((needRead && !kp.read) || (needWrite && !kp.write))
            continue;
        if (kp.full ? globMatchFull(kp.pat, key) : globMatch(kp.pat, key))
            return true;
    }
    return false;
}

/// Does the user lack access to any key this command touches? Locates key args
/// via the generated spec tables (dreads.aclkeys): static index+range specs, and
/// numkeys-based ones (ZUNIONSTORE, LMPOP, …), and those that the words of a command tell.
/// EVAL/FCALL are NOT here — their keys are checked transparently as each redis.call
/// round-trips. Neither are the keys SORT makes of what is in the list: see `sortReaches`.
/// `arr` is the full command array (arr[0] = name).
bool aclKeyDenied(const(AclUser)* u, scope const(char)[] name, scope const(RVal)[] arr) @trusted nothrow @nogc
{
    return aclDeniedKey(u, name, arr) !is null;
}

/// One key a command touches, with its access type.
struct KeyRef
{
    const(char)[] key;
    bool needR, needW;
}

// case-insensitive compare of `a` against a lowercase literal `lit`.
private bool kwLit(scope const(char)[] a, scope const(char)[] lit) @nogc nothrow pure @safe
{
    if (a.length != lit.length)
        return false;
    foreach (i, c; a)
        if (((c >= 'A' && c <= 'Z') ? cast(char)(c + 32) : c) != lit[i])
            return false;
    return true;
}

/// SINGLE SOURCE OF COMMAND-KEY TRUTH. Visit every key `name` (LOWERCASE) touches
/// in `arr` (arr[0] = command name), in spec order — static specs, then numkeys
/// specs, then keyword-positioned keys (SORT/GEORADIUS STORE, XREAD STREAMS,
/// MIGRATE KEYS) — calling `fn(key, needR, needW)`. `fn` returns false to stop
/// early. Returns false iff `fn` stopped it. Both ACL enforcement (`aclDeniedKey`)
/// and key discovery (`getCommandKeys` for COMMAND GETKEYS + CLIENT TRACKING) go
/// through this, so there is exactly ONE key-extraction implementation.
// Compile-time index into the key-spec tables, keyed by command index (aclCmdIndex).
// forEachCommandKey used to LINEAR-SCAN all ~215 gCmdKeySpecs (+13 numspecs) by name on
// every call — a real cost on the enforcement / COMMAND GETKEYS / tracking paths (the
// routing hot path already dodges it via `commandRouteKey`). A command's specs are
// CONTIGUOUS in the table, so one [start,count) range per command replaces the scan with
// an aclCmdIndex lookup + a tiny local loop. The contiguity is enforced at COMPILE TIME
// (a CTFE `assert` fires if someone reorders the table so a command's specs get split).
private struct KeySpecRange
{
    ushort start;
    ushort count;
}

private KeySpecRange[gCmdCats.length] buildKeySpecRange()
{
    import dreads.aclkeys : gCmdKeySpecs;

    KeySpecRange[gCmdCats.length] t;
    foreach (i, ref ks; gCmdKeySpecs)
    {
        immutable ci = aclCmdIndex(ks.name);
        if (ci < 0)
            continue;
        if (t[ci].count == 0)
            t[ci].start = cast(ushort) i;
        else
            assert(i == cast(size_t)(t[ci].start + t[ci].count),
                    "gCmdKeySpecs: a command's key specs must be contiguous");
        t[ci].count++;
    }
    return t;
}

private KeySpecRange[gCmdCats.length] buildKeyNumSpecRange()
{
    import dreads.aclkeys : gCmdKeyNumSpecs;

    KeySpecRange[gCmdCats.length] t;
    foreach (i, ref ks; gCmdKeyNumSpecs)
    {
        immutable ci = aclCmdIndex(ks.name);
        if (ci < 0)
            continue;
        if (t[ci].count == 0)
            t[ci].start = cast(ushort) i;
        else
            assert(i == cast(size_t)(t[ci].start + t[ci].count),
                    "gCmdKeyNumSpecs: a command's numkey specs must be contiguous");
        t[ci].count++;
    }
    return t;
}

private immutable KeySpecRange[gCmdCats.length] gKeySpecRange = buildKeySpecRange();
private immutable KeySpecRange[gCmdCats.length] gKeyNumSpecRange = buildKeyNumSpecRange();

package bool forEachCommandKey(alias fn)(scope const(char)[] name, scope const(RVal)[] arr)
        @trusted nothrow @nogc
{
    return forEachCommandKeyIx!fn(aclCmdIndex(name), name, arr); // -1 for keyword-only/unknown
}

/// Where STREAMS and BLOCK are among the arguments of XREAD or XREADGROUP (-1: not there). They are read in order, as
/// the commands do: a group or a consumer may have either word for its name.
package ptrdiff_t streamsWord(scope const(RVal)[] args, out ptrdiff_t blockAt) @trusted nothrow @nogc
{
    import dreads.words : is_, wordOf;

    blockAt = -1;
    immutable n = args.length;
    auto p = args.ptr; // (`i` is below `n` at each use)
    for (size_t i = n && p[0].str.length == 5 && wordOf(p[0].str).is_!"GROUP" ? 3 : 0; i < n;)
    {
        const w = wordOf(p[i].str);
        if (w.is_!"STREAMS")
            return i;
        if (w.is_!"BLOCK")
        {
            if (blockAt < 0)
                blockAt = i;
            i += 2;
        }
        else
            i += w.is_!"COUNT" || w.is_!"CLAIM" || w.is_!"MAXCOUNT" || w.is_!"MAXSIZE" ? 2 : 1;
    }
    return -1;
}

/// Has the command keys that its words tell (the switch below)?
private immutable bool[gCmdCats.length] gKeysByWord = () {
    bool[gCmdCats.length] t;
    foreach (n; ["georadius", "georadiusbymember", "sort", "xread", "xreadgroup", "migrate", "xgroup", "xinfo", "object", "memory"])
        t[aclCmdIndex(n)] = true;
    return t;
}();

/// `ci`: aclCmdIndex(name), for who has it.
private bool forEachCommandKeyIx(alias fn)(int ci, scope const(char)[] name, scope const(RVal)[] arr)
        @trusted nothrow @nogc
{
    import dreads.aclkeys : gCmdKeySpecs, gCmdKeyNumSpecs;

    immutable argc = cast(int) arr.length;
    if (ci >= 0)
    {
        immutable r = gKeySpecRange[ci]; // static index+range specs for THIS command only
        foreach (ref ks; gCmdKeySpecs[r.start .. r.start + r.count])
        {
            immutable last = ks.last >= 0 ? ks.first + ks.last : argc + ks.last;
            for (int idx = ks.first; idx <= last && idx < argc; idx += ks.step)
            {
                if (idx < 1)
                    continue;
                if (!fn(arr[idx].str, ks.needR, ks.needW))
                    return false;
            }
        }
        immutable rn = gKeyNumSpecRange[ci]; // numkeys-based specs for THIS command
        foreach (ref ks; gCmdKeyNumSpecs[rn.start .. rn.start + rn.count])
        {
            immutable numAt = ks.pos + ks.keynumidx;
            if (numAt < 1 || numAt >= argc)
                continue;
            long nk;
            if (!parseKeyCount(arr[numAt].str, nk) || nk <= 0)
                continue;
            immutable first = ks.pos + ks.firstkey;
            for (long i = 0; i < nk; i++)
            {
                immutable idx = first + cast(int) i * ks.step;
                if (idx < 1 || idx >= argc)
                    break;
                if (!fn(arr[idx].str, ks.needR, ks.needW))
                    return false;
            }
        }
    }
    if (ci >= 0 && !gKeysByWord[ci])
        return true;
    // keyword-positioned keys (STORE dests, XREAD STREAMS keys, MIGRATE KEYS)
    switch (name)
    {
    case "georadius", "georadiusbymember", "sort":
        // STORE and STOREDIST are distinct destinations, each LAST-wins (SORT/
        // GEORADIUS only write the last of each) — so a `STORE a STORE b` writes
        // only b, and ACL/GETKEYS must report exactly the written key(s). The words
        // are read in order, as the command does: in `STORE store ALPHA` the key is
        // "store", in `BY store ALPHA` there is none.
        const(char)[] store, storedist;
        bool hasStore, hasDist;
        immutable sorts = name == "sort";
        for (int i = sorts ? 2 : name == "georadius" ? 6 : 5; i + 1 < argc;)
        {
            const w = arr[i].str;
            if (kwLit(w, "store"))
            {
                store = arr[i + 1].str;
                hasStore = true;
                i += 2;
            }
            else if (!sorts && kwLit(w, "storedist"))
            {
                storedist = arr[i + 1].str;
                hasDist = true;
                i += 2;
            }
            else if (sorts ? kwLit(w, "by") || kwLit(w, "get") : kwLit(w, "count"))
                i += 2;
            else if (sorts && kwLit(w, "limit"))
                i += 3;
            else
                i++;
        }
        if (hasStore && !fn(store, false, true))
            return false;
        if (hasDist && !fn(storedist, false, true))
            return false;
        return true;
    case "xread", "xreadgroup":
        ptrdiff_t blockAt;
        immutable at = streamsWord(arr[1 .. $], blockAt);
        if (at >= 0)
        {
            auto after = arr[at + 2 .. $];
            foreach (ref k; after[0 .. $ / 2])
                if (!fn(k.str, true, false))
                    return false;
        }
        return true;
    case "migrate": // host port key database timeout ... KEYS key...: with KEYS the first is empty, and none
        if (argc > 3 && arr[3].str.length && !fn(arr[3].str, true, true))
            return false;
        for (int i = 6; i < argc; i += kwLit(arr[i].str, "auth2") ? 3 : kwLit(arr[i].str, "auth") ? 2 : 1)
            if (kwLit(arr[i].str, "keys"))
            {
                foreach (j; i + 1 .. argc)
                    if (!fn(arr[j].str, true, true))
                        return false;
                break;
            }
        return true;
    // containers: the key follows the subcommand (the tables know subcommands apart)
    case "xgroup", "xinfo", "object", "memory":
        if (argc < 3 || name == "memory" && !kwLit(arr[1].str, "usage"))
            return true;
        return fn(arr[2].str, name != "xgroup", name == "xgroup");
    default:
        return true;
    }
}

/// Collect the keys `name` (LOWERCASE) touches into `buf`, returning the count.
/// Truncates silently at `buf.length` — acceptable for CLIENT TRACKING / COMMAND
/// GETKEYS (ACL calls forEachCommandKey directly and is never truncated).
size_t getCommandKeys(scope const(char)[] name, scope const(RVal)[] arr, scope KeyRef[] buf)
        @trusted nothrow @nogc
{
    size_t n = 0;
    cast(void) forEachCommandKey!((scope const(char)[] key, bool needR, bool needW) {
        if (n < buf.length)
            buf[n++] = KeyRef(key, needR, needW);
        return true;
    })(name, arr);
    return n;
}

// --- fast routing-key lookup (sharding hot path) -----------------------------
// forEachCommandKey linearly scans EVERY key spec by name per call — ~7% of cycles
// under sharded load (perf). Routing only needs the FIRST key, so precompute, per
// command index, the arg position of its first key: a compile-time table indexed by
// aclCmdIndex (a compiler-hashed string switch). O(1) for the common static-single-key
// commands (SET/GET/HSET/...); anything dynamic (numkeys, keyword-positioned) or
// unknown falls back to the full extractor — rare, off the hot path.
private enum int ROUTE_KEYLESS = 0; // command touches no key → runs locally
private enum int ROUTE_FALLBACK = -1; // first key is dynamic → use forEachCommandKey

private immutable int[gCmdCats.length] gRouteFirstKey = buildRouteFirstKey();

private int[gCmdCats.length] buildRouteFirstKey()
{
    import dreads.aclkeys : gCmdKeySpecs, gCmdKeyNumSpecs;

    int[gCmdCats.length] t = ROUTE_KEYLESS;
    foreach (ref ks; gCmdKeySpecs) // static specs: first key at a fixed position
    {
        immutable i = aclCmdIndex(ks.name);
        if (i >= 0)
            t[i] = ks.first >= 1 ? ks.first : ROUTE_KEYLESS;
    }
    foreach (ref ks; gCmdKeyNumSpecs) // numkeys specs: dynamic → fall back
    {
        immutable i = aclCmdIndex(ks.name);
        if (i >= 0)
            t[i] = ROUTE_FALLBACK;
    }
    // keyword-positioned keys (SORT/GEORADIUS/XREAD/MIGRATE) live only in the switch
    // inside forEachCommandKey, not the spec tables → mark them dynamic (fall back).
    foreach (nm; ["sort", "sort_ro", "georadius", "georadiusbymember",
            "xread", "xreadgroup", "migrate"])
    {
        immutable i = aclCmdIndex(nm);
        if (i >= 0)
            t[i] = ROUTE_FALLBACK;
    }
    return t;
}

/// The first routing key of a command (LOWERCASE name), or null if keyless. O(1) for
/// the common static commands; a rare dynamic command falls back to forEachCommandKey.
/// Multi-key commands route by their FIRST key (cross-slot spanning is a later phase).
const(char)[] commandRouteKey(scope const(char)[] lname, scope const(RVal)[] arr) @trusted nothrow @nogc
{
    return commandRouteKeyIx(aclCmdIndex(lname), lname, arr);
}

int routeFirstKeyPos(int i) @trusted nothrow @nogc
{
    return (i >= 0 && i < cast(int) gRouteFirstKey.length) ? gRouteFirstKey[i] : ROUTE_FALLBACK;
}

/// commandRouteKey for a caller that ALREADY resolved the command index (the
/// router resolves it once and reuses it as the hop opcode — see shardOwnerOf).
const(char)[] commandRouteKeyIx(int i, scope const(char)[] lname,
        scope const(RVal)[] arr) @trusted nothrow @nogc
{
    if (i < 0)
        return null; // unknown command → run locally, let dispatch error it
    immutable pos = gRouteFirstKey[i];
    if (pos == ROUTE_KEYLESS)
        return null;
    if (pos >= 1)
        return pos < arr.length ? arr[pos].str : null;
    // ROUTE_FALLBACK: extract the first key the slow-but-rare way
    const(char)[] first = null;
    cast(void) forEachCommandKey!((scope const(char)[] key, bool r, bool w) {
        first = key;
        return false; // stop at the first
    })(lname, arr);
    return first;
}

// CTFE: can command `i` touch MORE THAN ONE key? (variadic spec, step>1, a
// second key-position spec, or a numkeys spec). Single-key commands — the common
// fast path — skip the cross-slot check entirely.
package immutable bool[gCmdCats.length] gCmdMultiKey = buildMultiKey();

private bool[gCmdCats.length] buildMultiKey()
{
    import dreads.aclkeys : gCmdKeySpecs, gCmdKeyNumSpecs;

    bool[gCmdCats.length] t;
    int[gCmdCats.length] seen; // count of static key-position specs per command
    foreach (ref ks; gCmdKeySpecs)
    {
        immutable i = aclCmdIndex(ks.name);
        if (i < 0)
            continue;
        seen[i]++;
        // last<0 = variadic to end; last>0 = that many more (LCS); step>1 = strided (MSET)
        if (ks.last != 0 || ks.step > 1 || seen[i] > 1)
            t[i] = true;
    }
    foreach (ref ks; gCmdKeyNumSpecs) // numkeys N k1..kN
    {
        immutable i = aclCmdIndex(ks.name);
        if (i >= 0)
            t[i] = true;
    }
    // keyword-positioned multi-key commands (extracted in forEachCommandKey)
    foreach (nm; ["sort", "sort_ro", "georadius", "georadiusbymember",
            "xread", "xreadgroup", "migrate"])
    {
        immutable i = aclCmdIndex(nm);
        if (i >= 0)
            t[i] = true;
    }
    return t;
}

// Where the only key of command `i` is, for those that have one and always there; 0: ask further.
private immutable ubyte[gCmdCats.length] gOneKeyAt = () {
    ubyte[gCmdCats.length] t;
    foreach (i, ref c; gCmdCats)
    {
        immutable at = gRouteFirstKey[i];
        if (at >= 1 && at < 256 && !gCmdMultiKey[i] && c.name != "object" && c.name != "memory" && c.name != "xgroup" && c.name != "xinfo")
            t[i] = cast(ubyte) at;
    }
    return t;
}();

/// The routing SLOT of a command, enforcing Redis Cluster's same-slot rule:
///   >=0  the slot every key hashes to (caller maps slot→shard)
///   -1   keyless / single-key-missing → caller runs locally
///   -2   CROSSSLOT — a multi-key command whose keys span slots (caller errors)
/// Single-key commands take the O(1) first-key path; only multi-key commands pay
/// the all-keys scan (they are the minority).
enum int ROUTE_CROSSSLOT = -2;

@hotText
int commandRouteSlot(int i, scope const(char)[] lname, scope const(RVal)[] arr) @trusted nothrow @nogc
{
    import dreads.slots : keyToSlot;
    import dreads.aclcat : cmdIx;

    if (i < 0)
        return -1;
    assert(i < gCmdCats.length); // (a number of aclCmdIndex)
    if (immutable at = gOneKeyAt.ptr[i])
        return at < arr.length ? cast(int) keyToSlot((() @trusted => arr.ptr[at].str)()) : -1;
    // CONTAINER commands whose key sits after the subcommand (arg[2]): OBJECT
    // ENCODING/FREQ/IDLETIME/REFCOUNT and MEMORY USAGE — both supported
    // (DRIFT.md), but the keyspec tables index them by the SUBCOMMAND name so the
    // top-level route table sees them as keyless. Extract the key here → hop to
    // its owner (else they run on the router's shard = "no such key" under shards).
    {
        static bool eqi(scope const(char)[] a, string b) @nogc nothrow
        {
            if (a.length != b.length)
                return false;
            foreach (k, ch; a)
            {
                immutable lc = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
                if (lc != b[k])
                    return false;
            }
            return true;
        }

        bool keyed = false;
        if (i == cmdIx!"object")
            keyed = arr.length >= 3 && (eqi(arr[1].str, "encoding") || eqi(arr[1].str, "freq")
                    || eqi(arr[1].str, "idletime") || eqi(arr[1].str, "refcount"));
        else if (i == cmdIx!"memory")
            keyed = arr.length >= 3 && eqi(arr[1].str, "usage");
        else if (i == cmdIx!"xgroup")
            // XGROUP CREATE|SETID|DESTROY|CREATECONSUMER|DELCONSUMER <key> ...;
            // HELP takes no key (falls through to keyless → runs locally).
            keyed = arr.length >= 3 && (eqi(arr[1].str, "create") || eqi(arr[1].str, "setid")
                    || eqi(arr[1].str, "destroy") || eqi(arr[1].str, "createconsumer")
                    || eqi(arr[1].str, "delconsumer"));
        else if (i == cmdIx!"xinfo")
            // XINFO STREAM|GROUPS|CONSUMERS <key> ...; HELP takes no key.
            keyed = arr.length >= 3 && (eqi(arr[1].str, "stream") || eqi(arr[1].str, "groups")
                    || eqi(arr[1].str, "consumers"));
        // NOTE: DEBUG OBJECT is NOT routed — DEBUG has its own executeCommand
        // handler that runs before the hop (test/dev infra; DRIFT treats DEBUG as
        // stubs). Its cross-shard tests are skipped (blackbox/valkey-shard.skip).
        // XREAD/XREADGROUP need no case here: they're marked multi-key
        // (buildMultiKey) so the block below routes them via forEachCommandKey,
        // which already extracts the post-STREAMS keys and enforces same-slot.
        if (keyed)
            return cast(int) keyToSlot(arr[2].str);
    }
    if (!gCmdMultiKey[i])
    {
        auto k = commandRouteKeyIx(i, lname, arr);
        return k is null ? -1 : cast(int) keyToSlot(k);
    }
    // multi-key: every key must hash to the SAME slot ({hashtag} co-locates)
    int slot = -1;
    bool crossSlot = false;
    cast(void) forEachCommandKey!((scope const(char)[] key, bool r, bool w) {
        immutable sl = keyToSlot(key);
        if (slot < 0)
            slot = sl;
        else if (sl != slot)
        {
            crossSlot = true;
            return false; // stop early
        }
        return true;
    })(lname, arr);
    if (crossSlot)
        return ROUTE_CROSSSLOT;
    return slot; // -1 if no keys found (keyless-in-practice), else the common slot
}

/// What a user has to be allowed on the keys of a command, where the tables of dreads.aclkeys say
/// more than that: they have as read all that depends on the value, and a user is asked for it only
/// where the reply tells something of the value. As in Redis: `%W~k` is enough for SET k v and
/// LPUSH k v, and any of the two for STRLEN k.
private enum KeyUse : ubyte { asListed, read, write, either }

private immutable KeyUse[gCmdCats.length] gKeyUse = () {
    KeyUse[gCmdCats.length] t;
    void all(string[] names, KeyUse use)
    {
        foreach (n; names)
        {
            immutable i = aclCmdIndex(n);
            assert(i >= 0, n);
            t[i] = use;
        }
    }
    all(["append", "setrange", "expire", "pexpire", "expireat", "pexpireat", "persist", "lpush", "rpush", "lpushx", "rpushx",
            "lset", "lrem", "ltrim", "linsert", "sadd", "srem", "hset", "hmset", "hsetnx", "hdel", "hexpire", "hpexpire", "hexpireat",
            "hpexpireat", "hpersist", "hsetex", "zadd", "zrem", "zremrangebyrank", "zremrangebyscore", "zremrangebylex", "geoadd",
            "pfadd", "xadd", "xdel", "xtrim", "xack", "xnack", "xackdel", "xdelex", "xclaim", "xautoclaim", "xsetid", "xcfgset", "xidmprecord", "json.set", "json.del",
            "json.forget", "json.merge", "json.clear", "json.arrappend", "json.arrinsert", "json.arrtrim", "json.strappend"], KeyUse.write);
    all(["strlen", "exists", "touch", "type", "object", "memory", "llen", "scard", "sismember", "hlen", "hexists", "hstrlen", "zcard",
            "xlen", "watch", "json.type", "json.arrlen", "json.objlen", "json.strlen"], KeyUse.either);
    all(["pfcount"], KeyUse.read);
    return t;
}();

private KeyUse keyUse(int i, scope const(RVal)[] arr) @trusted nothrow @nogc
{
    import dreads.aclcat : cmdIx;

    if (i == cmdIx!"set") // (only with GET it says what was there)
    {
        foreach (ref a; arr[arr.length < 3 ? $ : 3 .. $])
            if (kwLit(a.str, "get"))
                return KeyUse.asListed;
        return KeyUse.write;
    }
    if (i == cmdIx!"bitfield") // GET type offset, and nothing else
    {
        for (size_t at = 2; at < arr.length; at += 3)
            if (!kwLit(arr[at].str, "get"))
                return KeyUse.asListed;
        return KeyUse.read;
    }
    return i < 0 ? KeyUse.asListed : gKeyUse[i];
}

/// The first key this command touches that the user CANNOT access, or null if
/// all are allowed (used both for enforcement and for the ACL LOG object name).
const(char)[] aclDeniedKey(const(AclUser)* u, scope const(char)[] name, scope const(RVal)[] arr) @trusted nothrow @nogc
{
    return deniedKeyIx(u, aclCmdIndex(name), name, arr);
}

private const(char)[] deniedKeyIx(const(AclUser)* u, int idx, scope const(char)[] name, scope const(RVal)[] arr) @trusted nothrow @nogc
{
    if (u.root.allKeys)
        return null;
    const(char)[] denied = null;
    immutable uses = keyUse(idx, arr);
    cast(void) forEachCommandKeyIx!((scope const(char)[] key, bool needR, bool needW) {
        if (uses != KeyUse.asListed)
        {
            needR = uses == KeyUse.read;
            needW = uses == KeyUse.write;
        }
        if (!rootMayKey(u, key, needR, needW))
        {
            denied = key;
            return false; // stop at the first denied key
        }
        return true;
    })(idx, name, arr);
    return denied;
}

// --- the other protocols -----------------------------------------------------

/// What an operation of another protocol does to the thing it names (a queue, an exchange, a topic, a group: asked
/// about as a key; what is published to: as a channel). For a right to it, it is the command of the engine that does
/// as much: whoever may not LPOP takes nothing out of a queue either, in no protocol.
enum Does : ubyte
{
    put, take, read, make, drop, look, // of keys
    publish, subscribe // of channels
}

private struct DoesAs
{
    string command;
    bool read, write;
}

private static immutable DoesAs[Does.max + 1] DOES = [
    Does.put: DoesAs("rpush", false, true), Does.take: DoesAs("lpop", true, false), Does.read: DoesAs("xread", true, false),
    Does.make: DoesAs("hset", false, true), Does.drop: DoesAs("del", false, true), Does.look: DoesAs("exists", false, false), // (any of the two)
    Does.publish: DoesAs("publish"), Does.subscribe: DoesAs("subscribe")];

private static immutable int[Does.max + 1] DOES_AT = () {
    int[Does.max + 1] at;
    foreach (i, ref d; DOES)
    {
        at[i] = aclCmdIndex(d.command);
        assert(at[i] >= 0);
    }
    return at;
}();

/// The one place where the other protocols ask. Command and name have to be of ONE set of permissions, as for a
/// command (proof/acl). No user: there are none at all.
pragma(inline, true)
bool aclMayDo(const(AclUser)* u, Does what, scope const(char)[] name, bool pattern = false) @nogc nothrow @trusted
{
    // (most may do anything: no call for them)
    return u is null || bitGet(u.root.allowed, DOES_AT[what])
        && (what < Does.publish ? u.root.allKeys : u.root.allChannels && u.root.denyChanPats.length == 0)
        || aclMayDoThis(u, what, name, pattern);
}

private bool aclMayDoThis(const(AclUser)* u, Does what, scope const(char)[] name, bool pattern) @nogc nothrow @trusted
{
    return mayDo(u, what, name, pattern) || mayDoBySelector(u, what, name, pattern);
}

/// The same of everything there is, whatever its name.
bool aclMayDoToAll(const(AclUser)* u, Does what) @nogc nothrow @trusted
{
    static bool may(const(AclUser)* s, Does what) { return s.root.allKeys && bitGet(s.root.allowed, DOES_AT[what]); }

    if (u is null || may(u, what))
        return true;
    foreach (i; 0 .. u.selectors.length)
        if (may(u.selectors[i], what))
            return true;
    return false;
}

private bool mayDo(const(AclUser)* set, Does what, scope const(char)[] name, bool pattern) @nogc nothrow @trusted
{
    return bitGet(set.root.allowed, DOES_AT[what]) && (what >= Does.publish ? rootMayChannel(set, name, pattern)
        : rootMayKey(set, name, DOES[what].read, DOES[what].write));
}

private bool mayDoBySelector(const(AclUser)* u, Does what, scope const(char)[] name, bool pattern) @nogc nothrow @trusted
{
    foreach (i; 0 .. u.selectors.length)
        if (mayDo(u.selectors[i], what, name, pattern))
            return true;
    return false;
}

/// May they say who has which rights (also those of Kafka's own lists)?
bool aclMayChangeRights(const(AclUser)* u) @nogc nothrow @trusted
{
    return u is null || u.root.allKeys && aclCanRunCmdSub(u, aclCmdIndex("acl"), "setuser");
}

// --- database (db=) permission checks ---------------------------------------

/// Can this user touch database `dbid`? `allDbs` (the default) allows every db;
/// otherwise only the bits set in `dbMask` (dreads has NUM_DBS databases).
bool aclCanAccessDb(const(AclUser)* u, int dbid) @nogc nothrow @safe
{
    import dreads.obj : NUM_DBS;

    if (u.root.allDbs)
        return true;
    if (dbid < 0 || dbid >= NUM_DBS)
        return false;
    return (u.root.dbMask & (1 << dbid)) != 0;
}

/// Enforce db= restrictions for a command. Returns the offending object (the
/// denied db-id argument, or the command name for whole-db / current-db
/// violations) or null when allowed. Mirrors Valkey ACLSelectorCheckCmd's db
/// block: dbid-argument commands (SELECT/MOVE/COPY/SWAPDB), whole-db commands
/// (FLUSHALL), and every keyspace/read/write command against the current db.
/// `cmdLower` is the lowercase command name; `currentDb` is the connection's
/// selected database. Callers gate on `!u.root.allDbs` for the fast path.
const(char)[] aclDeniedDb(const(AclUser)* u, return const(char)[] cmdLower,
        scope const(RVal)[] arr, int currentDb) @trusted nothrow @nogc
{
    if (u.root.allDbs)
        return null;
    immutable argc = cast(int) arr.length;

    // helper: parse a small non-negative db-id argument
    static bool argDb(scope const(char)[] s, out int d) @nogc nothrow @safe
    {
        long v;
        if (!parseKeyCount(s, v) || v > int.max)
            return false;
        d = cast(int) v;
        return true;
    }

    switch (cmdLower)
    {
    case "select":
        if (argc > 1)
        {
            int d;
            if (argDb(arr[1].str, d) && !aclCanAccessDb(u, d))
                return arr[1].str;
        }
        return null;
    case "move": // MOVE key db  → db at arg 2
        if (argc > 2)
        {
            int d;
            if (argDb(arr[2].str, d) && !aclCanAccessDb(u, d))
                return arr[2].str;
        }
        goto default; // (and where it comes from)
    case "swapdb": // SWAPDB idx1 idx2 → both args are db-ids
        foreach (i; 1 .. (argc < 3 ? argc : 3))
        {
            int d;
            if (argDb(arr[i].str, d) && !aclCanAccessDb(u, d))
                return arr[i].str;
        }
        return null;
    case "copy": // COPY src dst [DB dest] [REPLACE] → db after a "DB" token
        for (int i = 3; i + 1 < argc; i++)
        {
            auto t = arr[i].str;
            if (t.length == 2 && (t[0] == 'd' || t[0] == 'D') && (t[1] == 'b' || t[1] == 'B'))
            {
                int d;
                if (argDb(arr[i + 1].str, d) && !aclCanAccessDb(u, d))
                    return arr[i + 1].str;
                break;
            }
        }
        goto default;
    case "flushall": // whole-db command: needs access to EVERY database
        return cmdLower; // object = command name (Valkey uses argv[0])
    default:
        // every keyspace/read/write command is checked against the current db
        auto idx = aclCmdIndex(cmdLower);
        if (idx >= 0)
        {
            immutable cats = gCmdCats[idx].cats;
            enum uint restrict = AclCat.keyspace | AclCat.read | AclCat.write;
            if ((cats & restrict) && !aclCanAccessDb(u, currentDb))
                return cmdLower;
        }
        return null;
    }
}

// small @nogc decimal parse for the numkeys arg (avoids importing the dispatch
// layer into acl.d); accepts a plain non-negative integer, rejects anything else.
private bool parseKeyCount(scope const(char)[] s, out long v) @nogc nothrow @safe
{
    if (s.length == 0 || s.length > 18)
        return false;
    long acc = 0;
    foreach (c; s)
    {
        if (c < '0' || c > '9')
            return false;
        acc = acc * 10 + (c - '0');
    }
    v = acc;
    return true;
}

/// Can this user use pub/sub `channel`? A plain channel (PUBLISH/SUBSCRIBE) is
/// glob-matched against the allowed `&patterns`; a subscribe PATTERN (PSUBSCRIBE)
/// is matched LITERALLY (a client may only subscribe to a pattern the ACL grants
/// verbatim) — mirrors Valkey's ACLCheckChannelAgainstList.
bool aclCanAccessChannel(const(AclUser)* u, scope const(char)[] channel,
        bool isPattern = false) @nogc nothrow @trusted
{
    if (rootMayChannel(u, channel, isPattern))
        return true;
    foreach (i; 0 .. u.selectors.length)
        if (rootMayChannel(u.selectors[i], channel, isPattern))
            return true;
    return false;
}

private bool rootMayChannel(const(AclUser)* u, scope const(char)[] channel, bool isPattern = false) @nogc nothrow @trusted
{
    import dreads.commands : globMatchAny;

    // dreads extension: NEGATIVE patterns deny first — a match here forbids the
    // channel even under allchannels (the only way to say "all except these").
    foreach (i; 0 .. u.root.denyChanPats.length)
    {
        auto pat = u.root.denyChanPats[i];
        if (isPattern ? (pat == channel) : globMatchAny(pat, channel))
            return false;
    }
    if (u.root.allChannels)
        return true;
    foreach (i; 0 .. u.root.chanPats.length)
    {
        auto pat = u.root.chanPats[i];
        if (isPattern ? (pat == channel) : globMatchAny(pat, channel))
            return true;
    }
    return false;
}

// Channel ACL for the pub/sub commands: which args are channels depends on the
// command (PUBLISH/SPUBLISH → arg 1; SUBSCRIBE/SSUBSCRIBE/PSUBSCRIBE → args 1..).
// PSUBSCRIBE patterns match literally, plain channels glob-match. Returns the
// first denied channel (for the ACL LOG object) or null. Called from the
// top-level enforcement block so it also gates a channel at MULTI queue time.
const(char)[] aclCmdDeniedChannel(const(AclUser)* u, scope const(char)[] lname,
        scope const(RVal)[] arr) @trusted nothrow @nogc
{
    if (lname == "publish" || lname == "spublish")
        return (arr.length >= 2 && !rootMayChannel(u, arr[1].str)) ? arr[1].str : null;
    if (lname == "subscribe" || lname == "ssubscribe" || lname == "psubscribe")
    {
        immutable isPat = lname[0] == 'p';
        foreach (i; 1 .. arr.length)
            if (!rootMayChannel(u, arr[i].str, isPat))
                return arr[i].str;
    }
    return null;
}

/// All channels, without one excepted (`&!x`).
bool aclEveryChannel(const(AclUser)* u) @nogc nothrow @safe
{
    return u.root.allChannels && u.root.denyChanPats.length == 0;
}

/// What a command reaches, besides the names its key specs find: what has to be asked before it runs.
/// EVERY command is in exactly one of these, or this does not compile: "it declares no key" must never be
/// how a command nobody thought of gets through.
private enum Reach : ubyte
{
    keys, /// the keys its specs (dreads.aclkeys) or its words tell; they are asked about one by one
    server, /// the server, the connection or nothing: there is no key, the right to the command is all
    space, /// a whole database or all of them: as documented, key patterns do not limit it, the command does
    channels, /// Pub/Sub channels
    asksItself, /// scripts: every call they make is asked about when it is made
    index, /// a search index: all that its prefixes cover
    inner, /// between shards and in the log: never for a client with limits
}

private immutable Reach[gCmdCats.length] gReach = () {
    import dreads.aclkeys : gCmdKeyNumSpecs, gCmdKeySpecs;

    Reach[gCmdCats.length] t;
    bool[gCmdCats.length] told;
    foreach (i, ref c; gCmdCats)
    {
        foreach (ref k; gCmdKeySpecs)
            told[i] |= k.name == c.name;
        foreach (ref k; gCmdKeyNumSpecs)
            told[i] |= k.name == c.name;
    }
    void are(Reach r, string[] names)
    {
        foreach (n; names)
        {
            bool found;
            foreach (i, ref c; gCmdCats)
                if (c.name == n)
                {
                    assert(!told[i], n ~ " is told twice");
                    t[i] = r;
                    told[i] = found = true;
                }
            assert(found, n ~ " is no command");
        }
    }

    are(Reach.keys, ["migrate", "xread", "xreadgroup", "xgroup", "xinfo", "object", "memory"]); // (forEachCommandKeyIx)
    are(Reach.server, ["acl", "asking", "auth", "bgrewriteaof", "bgsave", "client", "cluster", "command", "commandlog",
        "config", "debug", "discard", "dreads", "echo", "exec", "failover", "function", "hello", "hotkeys", "info",
        "lastsave", "latency", "lolwut", "module", "monitor", "multi", "pfselftest", "ping", "psync", "quit",
        "readonly", "readwrite", "replconf", "replicaof", "reset", "role", "save", "script", "select", "sentinel",
        "shutdown", "slaveof", "slowlog", "sync", "time", "unwatch", "wait", "waitaof",
        // the search engine's own words and settings, of no index
        "ft._list", "ft.dictadd", "ft.dictdel", "ft.dictdump", "ft.config"]);
    are(Reach.space, ["dbsize", "flushall", "flushdb", "keys", "randomkey", "scan", "swapdb"]);
    are(Reach.channels, ["psubscribe", "publish", "pubsub", "punsubscribe", "spublish", "ssubscribe", "subscribe",
        "sunsubscribe", "unsubscribe"]);
    are(Reach.asksItself, ["eval", "eval_ro", "evalsha", "evalsha_ro", "fcall", "fcall_ro"]);
    are(Reach.index, ["ft.create", "ft.search", "ft.dropindex", "ft.info", "ft.explain", "ft.explaincli", "ft.aggregate",
        "ft.hybrid", "ft.alter", "ft.aliasadd", "ft.aliasupdate", "ft.aliasdel", "ft.aliaslist", "ft.tagvals",
        "ft.synupdate", "ft.syndump", "ft.synadd", "ft.spellcheck", "ft.drop", "ft.profile", "ft.cursor"]);
    are(Reach.inner, ["dreads.ftsearchpart", "dreads.ftinfopart", "dreads.ftstatspart",
        "dreads.ftspellpart", "dreads.fthybpart", "dreads.ftaggpart"]);
    foreach (i, ref c; gCmdCats)
    {
        assert(told[i], c.name ~ ": say in gReach what it reaches");
        if (c.name.length > 7 && c.name[0 .. 7] == "dreads." || c.name == "qstats" || c.name == "qbytes") // (these have a key, to find its shard)
            t[i] = Reach.inner;
    }
    return t;
}();

/// May the user read (and `write`) every key that begins with `prefix`? Only when a single pattern of theirs has
/// them all: the pattern without its last `*` is the beginning of the prefix, and has nothing else to match.
private bool rootMayPrefix(const(AclUser)* u, scope const(char)[] prefix, bool write) @nogc nothrow @trusted
{
    if (u.root.allKeys)
        return true;
    foreach (i; 0 .. u.root.keyPats.length)
    {
        auto kp = u.root.keyPats[i];
        if (!kp.read || write && !kp.write)
            continue;
        const(char)[] p = kp.pat;
        if (p.length == 0 || p[$ - 1] != '*')
            continue;
        while (p.length && p[$ - 1] == '*')
            p = p[0 .. $ - 1];
        bool plain = p.length <= prefix.length;
        foreach (ch; p)
            plain &= ch != '*' && ch != '?' && ch != '[' && ch != '\\';
        if (plain && prefix[0 .. p.length] == p)
            return true;
    }
    return false;
}

/// The search index a command is about, if the user lacks a key it may have.
private AclRefusal refusedIndex(const(AclUser)* u, int idx, scope return const(char)[] name, scope return const(RVal)[] arr) @trusted nothrow @nogc
{
    import dreads.aclcat : cmdIx;
    import dreads.ftindex : ftNewPrefixes, ftPrefixes;

    // where the index (or an alias of it) is said
    immutable at = idx == cmdIx!"ft.aliasadd" || idx == cmdIx!"ft.aliasupdate" || idx == cmdIx!"ft.cursor" ? 2 : 1;
    if (arr.length <= at)
        return AclRefusal.init; // it will be told the number of its arguments
    const said = arr[at].str;
    // (the documents go too)
    bool write = idx == cmdIx!"ft.drop";
    if (idx == cmdIx!"ft.dropindex")
        foreach (ref a; arr[2 .. $])
            write |= kwLit(a.str, "dd");
    if (idx == cmdIx!"ft.create")
    {
        bool all = true;
        ftNewPrefixes(arr[1 .. $], (scope const(char)[] p) { all &= rootMayPrefix(u, p, false); });
        return all ? AclRefusal.init : AclRefusal("index", said);
    }
    bool all = true;
    if (!ftPrefixes(said, (scope const(char)[] p) { all &= rootMayPrefix(u, p, write); }))
        return AclRefusal("no index", said); // (another shard may have it already: it must not get there)
    return all ? AclRefusal.init : AclRefusal("index", said);
}

/// SORT makes names of keys out of what is in the list (BY and GET), so no list of keys has them: whoever uses these
/// words has to be allowed to read all keys, by the rules that give them the command. The words are read as `sortCmd`
/// (dreads.miscops) does. Null: neither is there, or there is an error and nothing will be read.
private string sortReaches(scope const(RVal)[] arr, out const(char)[] pattern) @trusted nothrow @nogc
{
    static bool star(scope const(char)[] s)
    {
        foreach (ch; s)
            if (ch == '*')
                return true;
        return false;
    }

    string found;
    for (size_t i = 2; i < arr.length;)
    {
        const w = arr[i].str;
        immutable more = arr.length - i - 1;
        if (kwLit(w, "asc") || kwLit(w, "desc") || kwLit(w, "alpha"))
            i++;
        else if (kwLit(w, "limit") && more >= 2)
            i += 3;
        else if (kwLit(w, "store") && more)
            i += 2;
        else if ((kwLit(w, "by") || kwLit(w, "get")) && more)
        {
            immutable by = kwLit(w, "by");
            if (found is null && (!by || star(arr[i + 1].str))) // (BY without a star reads no key; GET is refused as it is)
            {
                found = by ? "BY" : "GET";
                pattern = arr[i + 1].str;
            }
            i += 2;
        }
        else
            return null;
    }
    return found;
}

/// Why a user may not run a command.
struct AclRefusal
{
    // command, key, channel, database or index; null: he may.
    // "unknown" and "no index": there is no such thing, and it is not to be run to find out.
    // "BY" and "GET", of SORT: it may be queued in a transaction, and fails there.
    string kind;
    const(char)[] what; // good until the next call

    bool whenRun() const @safe nothrow @nogc => kind == "BY" || kind == "GET";
}

/// What is answered to who may not. The one place that says it, for connections and for scripts.
void aclTellRefusal(ref ByteBuffer o, const(AclUser)* u, const AclRefusal no, scope const(RVal)[] arr) @trusted nothrow @nogc
{
    import dreads.commands : unknownCmd;
    import dreads.resp : repError, repUnknownSubcommand;

    static ByteBuffer eb; // TLS
    eb.clear();
    switch (no.kind)
    {
    case "unknown":
        return unknownCmd(o, arr[0].str, arr[1 .. $]);
    case "unknown subcommand":
        return repUnknownSubcommand(o, arr[0].str, arr[1].str);
    case "command":
        eb.append("NOPERM User ");
        eb.append(u.name);
        eb.append(" has no permissions to run the '");
        eb.append(no.what);
        eb.append("' command");
        break;
    case "no index":
        eb.append("SEARCH_INDEX_NOT_FOUND Index not found: ");
        eb.append(no.what.length > 128 ? no.what[0 .. 128] : no.what);
        break;
    case "index":
        eb.append("NOPERM User does not have the required permissions to query the index");
        break;
    case "BY", "GET":
        eb.append("ERR ");
        eb.append(no.kind);
        eb.append(" option of SORT denied due to insufficient ACL permissions.");
        break;
    default:
        eb.append(no.kind == "database" ? "NOPERM No permissions to access " : "NOPERM No permissions to access a ");
        eb.append(no.kind);
        break;
    }
    repError(o, cast(const(char)[]) eb.data);
}

/// For the ACL LOG: null, it is no violation of a right.
string aclLogReason(string kind) @safe nothrow @nogc
{
    return kind == "unknown" || kind == "unknown subcommand" || kind == "no index" || kind == "BY" || kind == "GET" ? null : kind == "index" ? "key" : kind;
}

/// All that a user's rules say of a command (`name` LOWERCASE) in database `db` (-1: any).
AclRefusal aclRefusal(const(AclUser)* u, scope return const(char)[] name, scope return const(RVal)[] arr, int db) @trusted nothrow @nogc
{
    return aclRefusal(u, aclCmdIndex(name), name, arr, db);
}

/// `idx`: aclCmdIndex(name), for who has it.
AclRefusal aclRefusal(const(AclUser)* u, int idx, scope return const(char)[] name, scope return const(RVal)[] arr, int db) @trusted nothrow @nogc
{
    char[32] sb = void;
    const(char)[] sub;
    if (arr.length >= 2 && arr[1].str.length <= sb.length && (hasSubs(idx) || u.root.subRules.length || u.selectors.length
            || !aclCanRunCmd(u, idx)))
    {
        foreach (i, ch; arr[1].str)
            sb[i] = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
        sub = sb[0 .. arr[1].str.length];
    }
    auto no = rootRefusal(u, idx, name, sub, arr, db);
    if (no.kind is null || u.selectors.length == 0)
        return no;
    // what is told is where the one got that came furthest
    size_t far(const ref AclRefusal x)
    {
        if (x.kind != "key")
            return x.kind == "command" ? 0 : size_t.max; // (all keys were theirs)
        foreach (i; 1 .. arr.length)
            if (arr[i].str.ptr is x.what.ptr)
                return i;
        return 1;
    }

    foreach (i; 0 .. u.selectors.length)
    {
        auto other = rootRefusal(u.selectors[i], idx, name, sub, arr, db);
        if (other.kind is null)
            return other;
        if (far(other) > far(no))
            no = other;
    }
    return no;
}

private AclRefusal rootRefusal(const(AclUser)* u, int idx, scope return const(char)[] name, scope const(char)[] sub,
        scope return const(RVal)[] arr, int db) @trusted nothrow @nogc
{
    import dreads.aclcat : cmdIx;

    static ByteBuffer obj; // TLS

    if (idx < 0 || gReach[idx] == Reach.inner)
        return AclRefusal("unknown", name);
    if (arr.length >= 2 && hasSubs(idx) && (sub.length == 0 || subIndex(idx, sub) < 0))
        return AclRefusal("unknown subcommand", name);
    if (!aclCanRunCmdSub(u, idx, sub))
    {
        obj.clear();
        obj.append(name);
        if (sub.length && (aclIsContainer(name) || aclCmdHasSubRule(u, idx)))
        {
            obj.append("|");
            obj.append(sub);
        }
        return AclRefusal("command", cast(const(char)[]) obj.data);
    }
    if (auto k = deniedKeyIx(u, idx, name, arr))
        return AclRefusal("key", k);
    if (gReach[idx] == Reach.index && !u.root.allKeys)
    {
        const no = refusedIndex(u, idx, name, arr);
        if (no.kind !is null)
            return no;
    }
    if ((idx == cmdIx!"sort" || idx == cmdIx!"sort_ro") && !u.root.allKeys && !rootMayPrefix(u, "", false))
    {
        const(char)[] pattern;
        if (auto word = sortReaches(arr, pattern))
            return AclRefusal(word, pattern);
    }
    if (gReach[idx] == Reach.channels)
        if (auto ch = aclCmdDeniedChannel(u, name, arr))
            return AclRefusal("channel", ch);
    if (db >= 0 && !u.root.allDbs)
        if (auto d = aclDeniedDb(u, name, arr, db))
            return AclRefusal("database", d);
    return AclRefusal.init;
}

/// The rules of a set of permissions, as ACL LIST has them.
void aclDescribePerm(const(AclUser)* u, ref ByteBuffer o) @trusted nothrow @nogc
{
    static ByteBuffer dbs; // TLS

    if (u.root.allKeys || u.root.keyPats.length)
    {
        aclDescribeKeys(u, o);
        o.append(" ");
    }
    aclDescribeChannels(u, o, true);
    if (aclDbToken(u, dbs))
    {
        o.append(" ");
        o.append(cast(const(char)[]) dbs.data);
    }
    o.append(" ");
    aclDescribeCommands(u, o);
}

/// Snapshot the user's password hashes as isolated immutable strings, so the
/// slow Argon2 verify can run on a worker thread without touching the registry
/// (which the event-loop thread may mutate meanwhile). Empty when nopass.
immutable(string)[] aclPasswordHashes(const(AclUser)* u) @trusted
{
    auto n = u.passwords.length;
    auto arr = new string[n];
    foreach (i; 0 .. n)
        arr[i] = u.passwords[i].idup;
    return cast(immutable(string)[]) arr;
}

// --- rule description (ACL GETUSER / LIST) -----------------------------------

import dreads.mem : ByteBuffer;

/// Append the command-rule string ("-@all +get +set", "+@all", ...) — the base
/// plus the verbatim delta tokens kept at apply time, matching Valkey's output.
void aclDescribeCommands(const(AclUser)* u, ref ByteBuffer o) @trusted nothrow @nogc
{
    o.append(u.root.cmdBaseAll ? "+@all" : "-@all");
    foreach (i; 0 .. u.root.cmdRules.length)
    {
        o.append(" ");
        o.append(u.root.cmdRules[i]);
    }
}

/// Append the key-pattern string: "~*" if allkeys, else space-joined patterns
/// with their read/write qualifier (`~p`, `%R~p`, `%W~p`) as Valkey formats them.
void aclDescribeKeys(const(AclUser)* u, ref ByteBuffer o) @trusted nothrow @nogc
{
    if (u.root.allKeys)
    {
        o.append("~*");
        return;
    }
    foreach (i; 0 .. u.root.keyPats.length)
    {
        if (i)
            o.append(" ");
        auto p = u.root.keyPats[i];
        if (p.read && p.write)
            o.append("~");
        else
        {
            o.append("%");
            if (p.read)
                o.append("R");
            if (p.write)
                o.append("W");
            o.append("~");
        }
        o.append(p.pat);
    }
}

/// Append the channel-pattern string: "&*" if allchannels, else "&p" joined.
/// `withReset` prepends the `resetchannels` token (the ACL LIST / config-file
/// form uses it; the ACL GETUSER `channels` field does not).
void aclDescribeChannels(const(AclUser)* u, ref ByteBuffer o, bool withReset = false) @trusted nothrow @nogc
{
    bool wrote = false;
    if (u.root.allChannels)
    {
        o.append("&*");
        wrote = true;
    }
    else
    {
        if (withReset)
        {
            o.append("resetchannels");
            wrote = true;
        }
        foreach (i; 0 .. u.root.chanPats.length)
        {
            if (wrote)
                o.append(" ");
            o.append("&");
            o.append(u.root.chanPats[i]);
            wrote = true;
        }
    }
    // dreads extension: negative channel patterns echo as `&!pattern`
    foreach (i; 0 .. u.root.denyChanPats.length)
    {
        if (wrote)
            o.append(" ");
        o.append("&!");
        o.append(u.root.denyChanPats[i]);
        wrote = true;
    }
}

/// Fill `tb` with the database-permission token: `db=<id>[,<id>...]` or
/// `resetdbs` (empty set). Returns false when the user is `alldbs` (the default,
/// which Valkey omits from ACL strings for compatibility) — no token to emit.
bool aclDbToken(const(AclUser)* u, ref ByteBuffer tb) @trusted nothrow @nogc
{
    import dreads.obj : NUM_DBS;

    if (u.root.allDbs)
        return false;
    tb.clear();
    if (u.root.dbMask == 0)
    {
        tb.append("resetdbs");
        return true;
    }
    tb.append("db=");
    bool first = true;
    foreach (d; 0 .. NUM_DBS)
        if (u.root.dbMask & (1 << d))
        {
            if (!first)
                tb.append(",");
            first = false;
            char[4] nb = void;
            size_t k = nb.length;
            uint x = d;
            do
            {
                nb[--k] = cast(char)('0' + x % 10);
                x /= 10;
            }
            while (x);
            tb.append(cast(const(char)[]) nb[k .. $]);
        }
    return true;
}

// --- canonical propagation form (AOF / raft log) ----------------------------

import dreads.resp : repArrayHeader, repBulk, RVal;

/// (An older dreads knows but the last scram=, and passes over aws4=.)
private void tellVerifiers(const(Verifiers)* v, ref ByteBuffer o) @trusted nothrow @nogc
{
    import dreads.tls : b64enc;

    static ByteBuffer tb; // TLS
    if (v.hasAws)
    {
        char[96] ab = void;
        tb.clear();
        tb.append("aws4=");
        tb.append(b64enc(v.aws, ab));
        repBulk(o, cast(const(char)[]) tb.data);
    }
    if (v.hasScram)
    {

        char[96] eb = void;
        char[16] ib = void;
        tb.clear();
        tb.append("scram=");
        size_t il = 0;
        uint iv = v.scramIter;
        char[10] tmp = void;
        do
        {
            tmp[il++] = cast(char)('0' + iv % 10);
            iv /= 10;
        }
        while (iv);
        foreach_reverse (k; 0 .. il)
            tb.append(tmp[k .. k + 1]);
        tb.append(":");
        tb.append(b64enc(v.scramSalt, eb));
        tb.append(":");
        tb.append(b64enc(v.scram256Stored, eb));
        tb.append(":");
        tb.append(b64enc(v.scram256Server, eb));
        tb.append(":");
        tb.append(b64enc(v.scram512Stored, eb));
        tb.append(":");
        tb.append(b64enc(v.scram512Server, eb));
        repBulk(o, cast(const(char)[]) tb.data);
    }
}

/// RESP-encode the canonical `ACL SETUSER <name> reset …` that fully rebuilds
/// this user from scratch — the deterministic, idempotent propagation form for
/// the AOF/raft log. Passwords go in verbatim as `#<stored-hash>` (already
/// Argon2id-hashed), so replay never re-hashes and every node converges. Because
/// it is a full-state `reset`, compaction is trivial: the newest one wins.
void aclEncodeCanonicalSetuser(const(AclUser)* u, ref ByteBuffer o) @trusted nothrow @nogc
{
    size_t n = 5; // ACL SETUSER <name> reset <on|off>
    if (u.nopass)
        n++;
    n += u.passwords.length;
    foreach (i; 0 .. u.verifiers.length)
        if (u.verifiers[i] !is null)
            n += u.verifiers[i].hasScram + u.verifiers[i].hasAws;
    n += u.root.allKeys ? 1 : u.root.keyPats.length;
    n += (u.root.allChannels ? 1 : u.root.chanPats.length) + u.root.denyChanPats.length;
    if (!u.root.allDbs)
        n++; // db= / resetdbs token
    n += 1 + u.root.cmdRules.length; // command base + delta tokens
    n += u.selectors.length;

    repArrayHeader(o, n);
    repBulk(o, "ACL");
    repBulk(o, "SETUSER");
    repBulk(o, u.name);
    repBulk(o, "reset");
    repBulk(o, u.enabled ? "on" : "off");
    if (u.nopass)
        repBulk(o, "nopass");

    static ByteBuffer tb; // TLS scratch to assemble prefixed tokens
    foreach (i; 0 .. u.passwords.length)
    {
        tb.clear();
        tb.append("#");
        tb.append(u.passwords[i]);
        repBulk(o, cast(const(char)[]) tb.data);
        if (auto v = u.verifiers[i]) // right after the password they are of
            tellVerifiers(v, o);
    }
    if (u.root.allKeys)
        repBulk(o, "~*");
    else
        foreach (i; 0 .. u.root.keyPats.length)
        {
            tb.clear();
            auto p = u.root.keyPats[i];
            if (p.read && p.write)
                tb.append("~");
            else
            {
                tb.append("%");
                if (p.read)
                    tb.append("R");
                if (p.write)
                    tb.append("W");
                tb.append("~");
            }
            tb.append(p.pat);
            repBulk(o, cast(const(char)[]) tb.data);
        }
    if (u.root.allChannels)
        repBulk(o, "&*");
    else
        foreach (i; 0 .. u.root.chanPats.length)
        {
            tb.clear();
            tb.append("&");
            tb.append(u.root.chanPats[i]);
            repBulk(o, cast(const(char)[]) tb.data);
        }
    foreach (i; 0 .. u.root.denyChanPats.length)
    {
        tb.clear();
        tb.append("&!");
        tb.append(u.root.denyChanPats[i]);
        repBulk(o, cast(const(char)[]) tb.data);
    }
    if (aclDbToken(u, tb))
        repBulk(o, cast(const(char)[]) tb.data);
    repBulk(o, u.root.cmdBaseAll ? "+@all" : "-@all");
    foreach (i; 0 .. u.root.cmdRules.length)
        repBulk(o, u.root.cmdRules[i]);
    foreach (i; 0 .. u.selectors.length)
    {
        tb.clear();
        tb.append("(");
        aclDescribePerm(u.selectors[i], tb);
        tb.append(")");
        repBulk(o, cast(const(char)[]) tb.data);
    }
}

/// Apply a canonical ACL command on the REPLAY / raft-commit path (never a live
/// client — the server layer handles those). `args` is the command minus "ACL":
/// `[SETUSER, name, reset, …]` or `[DELUSER, name, …]`.
/// Returns the changed user (SETUSER), or null.
AclUser* aclApplyCanonical(const(RVal)[] args, ulong id = 0) @trusted nothrow
{
    if (args.length < 2)
        return null;
    static bool eqIC(scope const(char)[] a, scope const(char)[] b) @nogc nothrow @safe
    {
        if (a.length != b.length)
            return false;
        foreach (i, ch; a)
        {
            auto x = (ch >= 'A' && ch <= 'Z') ? cast(char)(ch + 32) : ch;
            auto y = (b[i] >= 'A' && b[i] <= 'Z') ? cast(char)(b[i] + 32) : b[i];
            if (x != y)
                return false;
        }
        return true;
    }

    if (eqIC(args[0].str, "setuser"))
    {
        auto u = aclGetOrCreate(args[1].str, id);
        const(char)[] err;
        foreach (ref r; args[2 .. $])
        {
            try
                cast(void) aclApplyRule(u, r.str, err, true); // canonical never uses `>` (no hashing)
            catch (Exception)
            {
            }
        }
        gAclActive = true;
        return u;
    }
    if (eqIC(args[0].str, "deluser"))
        foreach (ref a; args[1 .. $])
            cast(void) aclDelUser(a.str);
    return null;
}

/// Append a canonical `ACL SETUSER … reset …` for EVERY user — the ACL half of
/// AOF rewrite / raft snapshot, so a compacted log still rebuilds the registry.
/// (default included: its line re-affirms the seeded state, or carries changes.)
void aclDumpUsers(ref ByteBuffer buf) @trusted nothrow @nogc
{
    cast(void) aclEachUser((AclUser* u) @nogc nothrow {
        aclEncodeCanonicalSetuser(u, buf);
        return 0;
    });
}

/// Verify a plaintext password against this user (nopass or any stored hash).
/// Runs Argon2 — call OFF the event loop.
bool aclCheckPassword(const(AclUser)* u, scope const(char)[] pass) @trusted nothrow
{
    import dreads.authpw : verifyPassword;

    if (u.nopass)
        return true;
    foreach (i; 0 .. u.passwords.length)
        if (verifyPassword(pass, u.passwords[i]))
            return true;
    return false;
}

// Who comes in, by whatever protocol. RESP has its own words for it (AUTH, HELLO) and the same rule: a connection
// is of the user `default` for as long as that one asks for no password.

/// Has a client to say who it is? Not while there is nobody but `default`, without a password: then any name and
/// password will do, as the clients of the other protocols always send some.
bool aclLoginNeeded() nothrow @nogc @trusted
{
    return aclUserCount() > 1 || !aclAnonymous();
}

/// May one that says nothing do what `default` may?
bool aclAnonymous() nothrow @nogc @trusted
{
    auto d = aclUser("default");
    return d is null || d.enabled && d.nopass; // (null: there are no users at all, in unit tests)
}

/// False: it does not come in. `u`: whose rights it has from now on.
bool aclLogin(scope const(char)[] user, scope const(char)[] pass, out AclUser* u) nothrow @trusted
{
    if (!aclLoginNeeded())
    {
        u = aclUser("default");
        return true;
    }
    auto x = aclUser(user.length ? user : "default");
    if (x is null || !x.enabled || !aclCheckPassword(x, pass))
        return false;
    u = x;
    return true;
}

/// The user that signed so, if it is one and that is a password of theirs; null: not.
AclUser* aclSigned(ref const Signed r) nothrow @nogc @trusted
{
    auto u = aclUser(r.user);
    if (u !is null && u.enabled)
        foreach (i; 0 .. u.verifiers.length)
            if (u.verifiers[i] !is null && u.verifiers[i].hasAws && r.by(u.verifiers[i].aws))
                return u;
    return null;
}

// --- global registry ---------------------------------------------------------

import dreads.dict : Dict;

// Each thread that serves clients has its own registry (TLS) and reads no other.
// The main thread (shard 0) makes the changes, one at a time, and passes the
// result to the others (aclInstall in server.d): all of them go through the same
// states, and a user has the same id everywhere.
private Dict!(AclUser*) gUsers;

// Under the threads policy a Dict grows in the allocator of the partition being
// executed on. This one belongs to the thread: a slot past the partitions'.
private void onOwnSlot(scope void delegate() @nogc nothrow dg) @nogc nothrow @trusted
{
    import dreads.alloc : gAllocShard, gDataSlot;
    import dreads.config : gConfig;

    if (gConfig.threads <= 1)
        return dg();
    immutable was = gDataSlot;
    gDataSlot = 64 + gAllocShard;
    dg();
    gDataSlot = was;
}

private bool gAclInited;
private ulong gUserSeq; // monotonic user-id source (0 = "no user")

/// Malloc + construct a fresh, disabled, no-permission user with `name`. `id` 0:
/// the next one of this thread.
AclUser* aclNewUser(scope const(char)[] name, ulong id = 0) @trusted nothrow
{
    import core.lifetime : emplace;
    import core.stdc.stdlib : malloc;

    auto u = cast(AclUser*) malloc(AclUser.sizeof);
    emplace(u);
    if (id == 0)
        id = ++gUserSeq;
    else if (id > gUserSeq)
        gUserSeq = id;
    u.id = id;
    u.name = cast(const(char)[]) mallocDup(name);
    return u;
}

/// The user with this stable id, or null (deleted). Linear over the registry —
/// used off the hot path (script redis.call enforcement), few users.
AclUser* aclUserById(ulong id) @nogc nothrow
{
    if (id == 0)
        return null;
    AclUser* found;
    cast(void) aclEachUser((AclUser* u) @nogc nothrow {
        if (u.id == id)
        {
            found = u;
            return 1;
        }
        return 0;
    });
    return found;
}

/// Run ~this (frees name/passwords/patterns) and free the user.
void aclFreeUser(AclUser* u) @trusted nothrow
{
    import core.stdc.stdlib : free;

    destroy(*u);
    free(u);
}

/// Seed the always-present `default` user (`on nopass +@all ~* &*`). Idempotent.
void aclInit() @trusted
{
    if (gAclInited)
        return;
    gAclInited = true;
    auto def = aclNewUser("default");
    def.enabled = true;
    def.nopass = true;
    allowAll(def.root, true);
    def.root.setCmdBase(true); // rule text: "+@all" (matches the full bitset)
    def.root.allKeys = true;
    def.root.allChannels = true;
    onOwnSlot(() { gUsers.set("default", def); });
}

/// The user by name, or null.
AclUser* aclUser(scope const(char)[] name) @nogc nothrow
{
    auto pp = gUsers.get(name);
    return pp ? *pp : null;
}

/// `default`, which is never deleted. Null: there are no users at all.
AclUser* aclDefault() @nogc nothrow
{
    static AclUser* it; // TLS, as they are
    if (it is null)
        it = aclUser("default");
    return it;
}

/// The user, creating a fresh disabled one if absent (ACL SETUSER semantics).
AclUser* aclGetOrCreate(scope const(char)[] name, ulong id = 0) @trusted nothrow
{
    if (auto u = aclUser(name))
        return u;
    auto u = aclNewUser(name, id);
    onOwnSlot(() { gUsers.set(name, u); });
    return u;
}

/// Remove a user (never `default`). Returns true if one was deleted.
bool aclDelUser(scope const(char)[] name) @trusted nothrow
{
    if (name == "default")
        return false;
    auto pp = gUsers.get(name);
    if (pp is null)
        return false;
    auto u = *pp;
    onOwnSlot(() { gUsers.remove(name); });
    // Connections (of any protocol) still point to it. It stays, without a single
    // permission; what it held is freed.
    aclResetUser(u);
    return true;
}

/// Iterate every registered user (ACL LIST/USERS). Delegate returns non-zero to
/// stop early.
int aclEachUser(scope int delegate(AclUser* u) @nogc nothrow dg) @nogc nothrow
{
    return gUsers.opApply((const(char)[], ref AclUser* u) => dg(u));
}

/// Number of registered users.
size_t aclUserCount() @nogc nothrow
{
    return gUsers.length;
}

/// True when `u` is unrestricted (every command ∧ all keys/channels) — the
/// enforcement fast case; such a user passes any `command ∈ cap_set` test.
/// on/off is deliberately NOT consulted (it gates AUTH, not authed perms).
bool aclUnrestricted(const(AclUser)* u) @nogc nothrow @safe
{
    if (!u.root.allKeys || !aclEveryChannel(u) || !u.root.allDbs || u.root.subRules.length)
        return false;
    foreach (w; u.root.allowed)
        if (w != ulong.max)
            return false;
    foreach (w; u.root.allowedSubs)
        if (w != ulong.max)
            return false;
    return true;
}

// --- ACL LOG (denied-attempt log) --------------------------------------------

/// One ACL LOG entry. Similar violations aggregate (count++), keeping the
/// entry-id and created time, refreshing updated. A pure VALUE type — the
/// object/user/client-info live in INLINE fixed buffers, so there is no
/// per-string malloc and nothing to free: the containing `Vector!AclLogEntry`
/// owns the single backing allocation (RAII), and shifting/eviction is plain
/// value assignment. reason/ctx are interned literals. Stored newest-LAST.
struct AclLogEntry
{
    ulong id;
    ulong count;
    long created; // ms
    long updated; // ms
    string reason; // "command" | "key" | "channel" | "auth" (literal)
    string ctx; // "toplevel" | "multi" | "lua" (literal)
    private char[128] objBuf = void;
    private char[64] userBuf = void;
    private char[192] ciBuf = void;
    private ushort objN, userN, ciN;

    void setObj(scope const(char)[] s) @nogc nothrow @trusted
    {
        objN = cast(ushort)(s.length > objBuf.length ? objBuf.length : s.length);
        objBuf[0 .. objN] = s[0 .. objN];
    }

    void setUser(scope const(char)[] s) @nogc nothrow @trusted
    {
        userN = cast(ushort)(s.length > userBuf.length ? userBuf.length : s.length);
        userBuf[0 .. userN] = s[0 .. userN];
    }

    void setCinfo(scope const(char)[] s) @nogc nothrow @trusted
    {
        ciN = cast(ushort)(s.length > ciBuf.length ? ciBuf.length : s.length);
        ciBuf[0 .. ciN] = s[0 .. ciN];
    }

    const(char)[] obj() const @nogc nothrow @trusted return => objBuf[0 .. objN];
    const(char)[] user() const @nogc nothrow @trusted return => userBuf[0 .. userN];
    const(char)[] cinfo() const @nogc nothrow @trusted return => ciBuf[0 .. ciN];
}

// Kept by the main thread; the others send it their entries (gAclLogSend).
private Vector!AclLogEntry gAclLog; // index 0 = oldest, last = newest
private ulong gAclLogSeq;
/// Set by the server: true = the entry went to the thread that keeps the log.
public __gshared bool function(string reason, string ctx, scope const(char)[] obj,
        scope const(char)[] user, scope const(char)[] cinfo, long nowMs) nothrow @nogc gAclLogSend;
public __gshared long gAclLogMaxLen = 128; // CONFIG acllog-max-len

// ACL denial metrics — surfaced by INFO stats (acl_access_denied_*). Bumped on
// every denied attempt, independent of whether the LOG itself is enabled.
public __gshared ulong gAclDeniedAuth, gAclDeniedCmd, gAclDeniedKey,
    gAclDeniedChannel, gAclDeniedDb;

/// Record (or aggregate) a denied attempt. reason/ctx are interned literals.
void aclLogAdd(string reason, string ctx, scope const(char)[] obj,
        scope const(char)[] user, scope const(char)[] cinfo, long nowMs) @trusted nothrow @nogc
{
    if (gAclLogSend !is null && gAclLogSend(reason, ctx, obj, user, cinfo, nowMs))
        return;
    // count the denial for INFO metrics (before the log-enabled gate)
    switch (reason)
    {
    case "auth": gAclDeniedAuth++; break;
    case "command": gAclDeniedCmd++; break;
    case "key": gAclDeniedKey++; break;
    case "channel": gAclDeniedChannel++; break;
    case "database": gAclDeniedDb++; break;
    default: break;
    }
    if (gAclLogMaxLen <= 0)
        return;
    // aggregate a matching recent entry (scan newest-first)
    foreach_reverse (i; 0 .. gAclLog.length)
    {
        auto e = &gAclLog[i];
        if (e.reason == reason && e.ctx == ctx && e.obj == obj && e.user == user)
        {
            e.count++;
            e.updated = nowMs;
            e.setCinfo(cinfo); // refresh to the latest client-info (Valkey does)
            if (i != gAclLog.length - 1) // bubble to the newest slot (the end)
            {
                auto tmp = gAclLog[i];
                foreach (j; i .. gAclLog.length - 1)
                    gAclLog[j] = gAclLog[j + 1];
                gAclLog[gAclLog.length - 1] = tmp;
            }
            return;
        }
    }
    AclLogEntry ne;
    ne.id = ++gAclLogSeq;
    ne.count = 1;
    ne.created = ne.updated = nowMs;
    ne.reason = reason;
    ne.ctx = ctx;
    ne.setObj(obj);
    ne.setUser(user);
    ne.setCinfo(cinfo);
    gAclLog.put(ne);
    if (gAclLog.length > gAclLogMaxLen) // drop the oldest (front), no free needed
    {
        foreach (j; 0 .. gAclLog.length - 1)
            gAclLog[j] = gAclLog[j + 1];
        gAclLog.popBack();
    }
}

void aclLogReset() @trusted nothrow @nogc
{
    gAclLog.clear(); // value entries — nothing to free
}

/// Number of entries currently held.
size_t aclLogCount() @trusted nothrow @nogc
{
    return gAclLog.length;
}

/// The entry at reverse index `ri` (0 = newest), or null if out of range.
const(AclLogEntry)* aclLogAt(size_t ri) @trusted nothrow @nogc
{
    if (ri >= gAclLog.length)
        return null;
    return &gAclLog[gAclLog.length - 1 - ri];
}

// --- tests -------------------------------------------------------------------

version (unittest) private alias freshUser = aclNewUser;
version (unittest) private alias freeUser = aclFreeUser;

unittest // the scripting-ACL scenario: bob = on >123 +@scripting +set ~x*
{
    import dreads.authpw : initAuthPw, configureArgon;

    initAuthPw();
    configureArgon(1, 8192); // fast for the test

    auto bob = freshUser("bob");
    scope (exit)
        freeUser(bob);
    const(char)[] err;
    foreach (rule; ["on", ">123", "+@scripting", "+set", "~x*"])
        assert(aclApplyRule(bob, rule, err), rule ~ " => " ~ err);

    // password
    assert(aclCheckPassword(bob, "123"));
    assert(!aclCheckPassword(bob, "456"));

    auto iSet = aclCmdIndex("set"), iHset = aclCmdIndex("hset"), iEval = aclCmdIndex("eval");
    assert(iSet >= 0 && iHset >= 0 && iEval >= 0);
    // +set and +@scripting granted; hset was not
    assert(aclCanRunCmd(bob, iSet));
    assert(aclCanRunCmd(bob, iEval)); // via @scripting
    assert(!aclCanRunCmd(bob, iHset));
    // keys: ~x* matches xx, not yy
    assert(aclCanAccessKey(bob, "xx", true, true));
    assert(!aclCanAccessKey(bob, "yy", true, true));

    configureArgon(2, 16 * 1024 * 1024);
}

unittest // reset + allkeys/allcommands + %RW flags
{
    auto u = freshUser("u");
    scope (exit)
        freeUser(u);
    const(char)[] err;
    foreach (r; ["on", "+@all", "allkeys", "allchannels"])
        assert(aclApplyRule(u, r, err), err);
    assert(aclCanRunCmd(u, aclCmdIndex("hset")));
    assert(aclCanAccessKey(u, "anything", true, true));
    assert(aclCanAccessChannel(u, "news"));

    assert(aclApplyRule(u, "reset", err));
    assert(!u.enabled);
    assert(!aclCanRunCmd(u, aclCmdIndex("hset")));
    assert(!aclCanAccessKey(u, "anything", true, true));

    // read-only key pattern
    foreach (r; ["on", "+@all", "%R~ro:*"])
        assert(aclApplyRule(u, r, err), err);
    assert(aclCanAccessKey(u, "ro:1", true, false));   // read ok
    assert(!aclCanAccessKey(u, "ro:1", false, true));  // write denied

    // channel access: glob for plain channels, LITERAL for subscribe patterns
    auto cu = freshUser("cu");
    scope (exit)
        freeUser(cu);
    foreach (r; ["on", "+@all", "resetchannels", "&news:*", "&chat"])
        assert(aclApplyRule(cu, r, err), err);
    assert(aclCanAccessChannel(cu, "news:1"));           // glob &news:*
    assert(aclCanAccessChannel(cu, "chat"));
    assert(!aclCanAccessChannel(cu, "secret"));
    assert(aclCanAccessChannel(cu, "news:*", true));     // PSUBSCRIBE: literal == &news:*
    assert(!aclCanAccessChannel(cu, "news:1", true));    // literal: "news:1" != any pattern
    assert(!aclCanAccessChannel(cu, "chat:*", true));

    // key ACL via the static key-spec table (dreads.aclkeys)
    import dreads.resp : RVal, RType;

    static RVal[] mk(string[] toks...)
    {
        auto a = new RVal[toks.length];
        foreach (i, t; toks)
        {
            a[i].type = RType.BulkString;
            a[i].str = t;
        }
        return a;
    }

    auto ku = freshUser("ku");
    scope (exit)
        freeUser(ku);
    foreach (r; ["on", "+@all", "~foo:*", "%R~ro:*"])
        assert(aclApplyRule(ku, r, err), err);
    assert(!aclKeyDenied(ku, "set", mk("SET", "foo:1", "v")));   // write ~foo:*
    assert(aclKeyDenied(ku, "set", mk("SET", "bar:1", "v")));    // key not covered
    assert(aclKeyDenied(ku, "set", mk("SET", "ro:1", "v")));     // ro:* is read-only
    assert(!aclKeyDenied(ku, "get", mk("GET", "ro:1")));         // read ok
    assert(!aclKeyDenied(ku, "mget", mk("MGET", "foo:1", "foo:2")));
    assert(aclKeyDenied(ku, "mset", mk("MSET", "foo:1", "v", "bar:2", "w"))); // 2nd key denied
    assert(!aclKeyDenied(ku, "ping", mk("PING"))); // keyless

    // numkeys-based specs: ZUNIONSTORE dest (static) + srcs (keynum), LMPOP
    assert(!aclKeyDenied(ku, "zunionstore", mk("ZUNIONSTORE", "foo:d", "2", "foo:a", "foo:b")));
    assert(aclKeyDenied(ku, "zunionstore", mk("ZUNIONSTORE", "bar:d", "2", "foo:a", "foo:b"))); // dest
    assert(aclKeyDenied(ku, "zunionstore", mk("ZUNIONSTORE", "foo:d", "2", "foo:a", "bar:b"))); // src
    assert(!aclKeyDenied(ku, "lmpop", mk("LMPOP", "2", "foo:1", "foo:2", "LEFT")));
    assert(aclKeyDenied(ku, "lmpop", mk("LMPOP", "2", "foo:1", "bar:1", "LEFT")));
    assert(aclKeyDenied(ku, "sintercard", mk("SINTERCARD", "2", "foo:a", "bar:b")));

    // keyword-positioned keys: STORE dest, XREAD STREAMS, MIGRATE KEYS
    assert(!aclKeyDenied(ku, "georadius", mk("GEORADIUS", "foo:g", "13", "38", "1", "km", "STORE", "foo:d")));
    assert(aclKeyDenied(ku, "georadius", mk("GEORADIUS", "foo:g", "13", "38", "1", "km", "STORE", "bar:d")));
    assert(!aclKeyDenied(ku, "xread", mk("XREAD", "STREAMS", "foo:a", "foo:b", "0", "0")));
    assert(aclKeyDenied(ku, "xread", mk("XREAD", "STREAMS", "foo:a", "bar:b", "0", "0")));
    assert(!aclKeyDenied(ku, "sort", mk("SORT", "foo:l", "STORE", "foo:d")));
    assert(aclKeyDenied(ku, "sort", mk("SORT", "foo:l", "STORE", "bar:d")));
    assert(aclKeyDenied(ku, "migrate", mk("MIGRATE", "h", "0", "", "0", "5000", "KEYS", "foo:1", "bar:2")));
}

// `off` (disabled) is an AUTH-time concern only — an already-authed connection
// keeps its command permissions, and ACL DRYRUN ignores on/off. Regression for
// the blackbox "ACL GETUSER provides correct results" / self-reset abort where a
// user that reset itself (→ off) was wrongly denied every command.
unittest
{
    auto u = freshUser("u");
    scope (exit)
        freeUser(u);
    const(char)[] err;
    // reset without `on` leaves the user disabled but +@all still grants commands
    foreach (r; ["reset", "+@all", "~*", "-@string", "+incr", "-debug", "+debug|digest"])
        assert(aclApplyRule(u, r, err), err);
    assert(!u.enabled);                                  // reset disabled it
    assert(aclCanRunCmd(u, aclCmdIndex("acl")));         // acl ∈ +@all — allowed
    assert(aclCanRunCmd(u, aclCmdIndex("incr")));        // +incr
    assert(!aclCanRunCmd(u, aclCmdIndex("get")));        // -@string
    assert(aclUnrestricted(u) == false);                // -@string ⇒ not unrestricted
    // a disabled +@all ~* &* user still counts as unrestricted (on/off ignored)
    auto a = freshUser("a");
    scope (exit)
        freeUser(a);
    foreach (r; ["+@all", "allkeys", "allchannels"])    // no `on` → stays off
        assert(aclApplyRule(a, r, err), err);
    assert(!a.enabled);
    assert(aclUnrestricted(a));
}

// ACL GETUSER lossless compaction: categories are case-insensitive and a
// re-added rule (any sign) moves to the end. Regression for the blackbox
// "ACL GETUSER provides correct results" reorder/dedup + `+@HASH` case aborts.
unittest
{
    import dreads.mem : ByteBuffer;

    auto u = freshUser("u");
    scope (exit)
        freeUser(u);
    const(char)[] err;

    static string cmds(const(AclUser)* u) @trusted
    {
        ByteBuffer b;
        aclDescribeCommands(u, b);
        return (cast(const(char)[]) b.data).idup;
    }

    foreach (r; ["+@all", "-@hash", "-@slow", "+hget"])
        assert(aclApplyRule(u, r, err), err);
    assert(cmds(u) == "+@all -@hash -@slow +hget", cmds(u));

    // re-adding -@hash moves it to the end (no duplicate)
    assert(aclApplyRule(u, "-@hash", err), err);
    assert(cmds(u) == "+@all -@slow +hget -@hash", cmds(u));

    // inverting a category replaces the prior one in place-at-end order
    assert(aclApplyRule(u, "+@hash", err), err);
    assert(cmds(u) == "+@all -@slow +hget +@hash", cmds(u));

    // categories are case-insensitive and collapse to one lowercase token
    assert(aclApplyRule(u, "-@all", err), err);
    foreach (r; ["+@HASH", "+@hash", "+@HaSh"])
        assert(aclApplyRule(u, r, err), err);
    assert(cmds(u) == "-@all +@hash", cmds(u));

    // commands are case-insensitive too
    assert(aclApplyRule(u, "-@all", err), err);
    foreach (r; ["+HGET", "+hget", "+hGeT"])
        assert(aclApplyRule(u, r, err), err);
    assert(cmds(u) == "-@all +hget", cmds(u));

    // whole-command rule engulfs subcommand tokens
    assert(aclApplyRule(u, "-@all", err), err);
    foreach (r; ["+config|get", "+config", "-config|set"])
        assert(aclApplyRule(u, r, err), err);
    assert(cmds(u) == "-@all +config -config|set", cmds(u));
}

// database ACL (`db=`): parse into a bitmask, enforce dbid-argument commands
// (SELECT/MOVE/COPY/SWAPDB), whole-db commands (FLUSHALL) and keyspace commands
// against the current db. Regression for the blackbox "log database access
// violations" test.
unittest
{
    import dreads.resp : RVal, RType;

    static RVal[] mk(string[] toks...)
    {
        auto a = new RVal[toks.length];
        foreach (i, t; toks)
        {
            a[i].type = RType.BulkString;
            a[i].str = t;
        }
        return a;
    }

    auto u = freshUser("dbu");
    scope (exit)
        freeUser(u);
    const(char)[] err;

    assert(aclCanAccessDb(u, 5)); // fresh user is alldbs
    foreach (r; ["on", "+@all", "~*", "db=0"])
        assert(aclApplyRule(u, r, err), err);
    assert(!u.root.allDbs);
    assert(aclCanAccessDb(u, 0));
    assert(!aclCanAccessDb(u, 1));

    // dbid-argument commands: object = the offending dbid arg
    assert(aclDeniedDb(u, "select", mk("SELECT", "1"), 0) == "1");
    assert(aclDeniedDb(u, "select", mk("SELECT", "0"), 0) is null);
    assert(aclDeniedDb(u, "swapdb", mk("SWAPDB", "0", "2"), 0) == "2");
    assert(aclDeniedDb(u, "move", mk("MOVE", "k", "3"), 0) == "3");
    assert(aclDeniedDb(u, "copy", mk("COPY", "a", "b", "DB", "4"), 0) == "4");
    // whole-db command: object = command name
    assert(aclDeniedDb(u, "flushall", mk("FLUSHALL"), 0) == "flushall");
    // keyspace command vs current db: allowed on db 0, denied on db 1
    assert(aclDeniedDb(u, "get", mk("GET", "k"), 0) is null);
    assert(aclDeniedDb(u, "get", mk("GET", "k"), 1) == "get");

    // multi-db list + resetdbs + alldbs
    auto v = freshUser("dbv");
    scope (exit)
        freeUser(v);
    assert(aclApplyRule(v, "db=1,3,5", err), err);
    assert(aclCanAccessDb(v, 1) && aclCanAccessDb(v, 3) && aclCanAccessDb(v, 5));
    assert(!aclCanAccessDb(v, 2));
    assert(aclApplyRule(v, "resetdbs", err), err);
    assert(!aclCanAccessDb(v, 1)); // empty set → nothing allowed
    assert(aclApplyRule(v, "alldbs", err), err);
    assert(aclCanAccessDb(v, 9)); // back to all
    // malformed lists are rejected
    assert(!aclApplyRule(v, "db=", err));
    assert(!aclApplyRule(v, "db=1,", err));
    assert(!aclApplyRule(v, "db=1,,2", err));
    assert(!aclApplyRule(v, "db=x", err));
    // what an older version took and has in its log stays as it was
    assert(aclApplyRule(v, "~*", err) && !aclApplyRule(v, "~x", err) && aclApplyRule(v, "~x", err, true));
    assert(!aclApplyRule(v, "-select|0", err) && aclApplyRule(v, "-select|0", err, true));
}

unittest // registry: default user, get/create/del, unrestricted predicate
{
    aclInit();
    auto def = aclUser("default");
    assert(def !is null && aclUnrestricted(def)); // on nopass +@all ~* &*

    const(char)[] err;
    auto alice = aclGetOrCreate("alice");
    assert(alice !is null && aclUser("alice") is alice);
    assert(!aclUnrestricted(alice)); // fresh user is disabled + empty
    foreach (r; ["on", "+@all", "allkeys", "allchannels"])
        cast(void) aclApplyRule(alice, r, err);
    assert(aclUnrestricted(alice)); // now full

    assert(aclDelUser("alice") && aclUser("alice") is null);
    assert(!aclDelUser("default")); // default can't be deleted
}

unittest // per-subcommand ACL: +@all -client +client|id
{
    const(char)[] err;
    auto u = aclGetOrCreate("subtest");
    scope (exit)
        cast(void) aclDelUser("subtest");
    foreach (r; ["on", "+@all", "-client", "+client|id", "+client|setname"])
        assert(aclApplyRule(u, r, err), cast(string) err);

    immutable ci = aclCmdIndex("client");
    assert(!aclCanRunCmd(u, ci)); // base client denied by -client
    assert(aclCanRunCmdSub(u, ci, "id")); // re-allowed subcommand
    assert(aclCanRunCmdSub(u, ci, "setname"));
    assert(!aclCanRunCmdSub(u, ci, "kill")); // no subrule → base (denied)
    // a bare command still works via the base bit (config allowed by +@all)
    assert(aclCanRunCmdSub(u, aclCmdIndex("config"), "get"));

    // a later whole-command rule supersedes the subrules
    assert(aclApplyRule(u, "+client", err));
    assert(aclCanRunCmd(u, ci) && !aclCmdHasSubRule(u, ci));
    assert(aclCanRunCmdSub(u, ci, "kill"));
}

unittest // subcommand catalog: validation + first-arg rules + container check
{
    assert(aclIsContainer("config") && aclIsContainer("client"));
    assert(!aclIsContainer("get") && !aclIsContainer("select"));
    assert(aclSubExists("config", "get") && aclSubExists("function", "list"));
    assert(!aclSubExists("config", "asdf") && !aclSubExists("get", "foo"));

    const(char)[] err;
    auto u = aclGetOrCreate("subval");
    scope (exit)
        cast(void) aclDelUser("subval");
    assert(aclApplyRule(u, "on", err));
    // container: valid subcommand ok; unknown sub / first-arg-of-sub rejected
    assert(aclApplyRule(u, "+config|get", err));
    assert(!aclApplyRule(u, "+config|asdf", err));
    assert(!aclApplyRule(u, "+config|get|appendonly", err)); // first-arg of a sub
    // non-container: `|arg` is a first-arg rule (select|0), enforced via SubRule
    assert(aclApplyRule(u, "-@all", err));
    assert(aclApplyRule(u, "+select|0", err));
    immutable si = aclCmdIndex("select");
    assert(aclCanRunCmdSub(u, si, "0")); // SELECT 0 ok
    assert(!aclCanRunCmdSub(u, si, "1")); // SELECT 1 denied
    assert(!aclApplyRule(u, "+get|k1|k2", err)); // two first-args → rejected
}

unittest // long command names (>16 chars) are catalogued and gated
{
    // Regression: handleCommand uppercased into a char[16] buffer and took a
    // raw-dispatch path for longer names, SKIPPING ACL enforcement. The command
    // table must know these names so the (now char[32]) enforcement path gates
    // them. GEORADIUSBYMEMBER_RO (20 chars) is the longest command token.
    assert(aclCmdIndex("georadiusbymember") >= 0);
    assert(aclCmdIndex("georadiusbymember_ro") >= 0);

    aclInit();
    const(char)[] err;
    auto u = aclGetOrCreate("geotest");
    scope (exit)
        cast(void) aclDelUser("geotest");
    foreach (r; ["on", "~*", "+get", "+geoadd"]) // no geo-read perms
        assert(aclApplyRule(u, r, err), cast(string) err);
    assert(aclCanRunCmd(u, aclCmdIndex("geoadd")));
    assert(!aclCanRunCmd(u, aclCmdIndex("georadiusbymember")));
    assert(!aclCanRunCmd(u, aclCmdIndex("georadiusbymember_ro")));
}

unittest // ACL GETUSER rule description echoes the applied rules (Valkey format)
{
    import dreads.mem : ByteBuffer;

    static string describe(void function(const(AclUser)*, ref ByteBuffer) f, const(AclUser)* u)
    {
        ByteBuffer b;
        f(u, b);
        return (cast(const(char)[]) b.data).idup;
    }
    static string describeCh(const(AclUser)* u, bool reset = false)
    {
        ByteBuffer b;
        aclDescribeChannels(u, b, reset);
        return (cast(const(char)[]) b.data).idup;
    }

    aclInit();
    // default is the seeded unrestricted user: "+@all ~* &*"
    auto def = aclUser("default");
    assert(describe(&aclDescribeCommands, def) == "+@all");
    assert(describe(&aclDescribeKeys, def) == "~*");
    assert(describeCh(def) == "&*");

    const(char)[] err;
    auto u = aclGetOrCreate("descr");
    scope (exit)
        cast(void) aclDelUser("descr");
    foreach (r; ["on", "+@list", "+get", "-lpush", "~k*", "%R~ro:*", "&news"])
        assert(aclApplyRule(u, r, err), cast(string) err);
    // base "-@all" + verbatim delta tokens, in order
    assert(describe(&aclDescribeCommands, u) == "-@all +@list +get -lpush");
    assert(describe(&aclDescribeKeys, u) == "~k* %R~ro:*");
    assert(describeCh(u) == "&news"); // GETUSER form: no resetchannels prefix
    assert(describeCh(u, true) == "resetchannels &news"); // LIST form

    // a later +@all resets the command-rule base and drops earlier deltas
    assert(aclApplyRule(u, "+@all", err));
    assert(describe(&aclDescribeCommands, u) == "+@all");
    assert(aclApplyRule(u, "-del", err));
    assert(describe(&aclDescribeCommands, u) == "+@all -del");
}

unittest // canonical propagation: encode a user, apply it back, state matches
{
    import dreads.mem : ByteBuffer, Arena;
    import dreads.resp : parseValue, ParseStatus, RVal, RType;

    aclInit();
    const(char)[] err;
    auto src = aclGetOrCreate("canon_src");
    scope (exit)
        cast(void) aclDelUser("canon_src");
    // give it a password by hash (no Argon2 in the test), keys, channels, commands
    enum h64 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    foreach (r; ["on", "#" ~ h64, "~app:*", "%R~ro:*", "&news", "+@read", "+set", "-get"])
        assert(aclApplyRule(src, r, err), cast(string) err);

    // encode the canonical ACL SETUSER … and parse it back into an RVal array
    ByteBuffer enc;
    aclEncodeCanonicalSetuser(src, enc);
    Arena arena;
    RVal cmd;
    size_t pos = 0;
    assert(parseValue(enc.data, pos, arena, cmd) == ParseStatus.ok);
    assert(cmd.type == RType.Array && cmd.arr[0].str == "ACL");

    // apply it to a DIFFERENT registry name and confirm the rebuilt user matches
    // (rename the target in the parsed command)
    cast(void) aclDelUser("canon_dst");
    cmd.arr[2].str = "canon_dst";
    aclApplyCanonical(cmd.arr[1 .. $]);
    scope (exit)
        cast(void) aclDelUser("canon_dst");
    auto dst = aclUser("canon_dst");
    assert(dst !is null && dst.enabled);
    assert(aclCanRunCmd(dst, aclCmdIndex("set")) && aclCanRunCmd(dst, aclCmdIndex("mget")));
    assert(!aclCanRunCmd(dst, aclCmdIndex("get"))); // -get after +@read
    assert(!dst.nopass && dst.passwords.length == 1 && dst.passwords[0] == h64);
    assert(dst.root.allKeys == false && dst.root.keyPats.length == 2);
    assert(dst.root.chanPats.length == 1 && dst.root.chanPats[0] == "news");
}

// ACL LOG aggregation refreshes client-info to the latest attempt, and denial
// metrics count every attempt. Regression for the blackbox "transaction context
// (2)" test where an aggregated entry must show the newest cmd=exec client-info.
unittest
{
    aclLogReset();
    auto a0 = gAclDeniedCmd;
    // two denials with the same reason/ctx/object/user but different client-info
    aclLogAdd("command", "toplevel", "incr", "antirez", "id=0 cmd=incr", 1000);
    aclLogAdd("command", "multi", "incr", "antirez", "id=0 cmd=exec", 2000);
    // different ctx ⇒ NOT aggregated (ctx is part of the match key) → 2 entries
    assert(aclLogCount() == 2);
    // same key aggregates and refreshes cinfo + updated time + count
    aclLogAdd("command", "multi", "incr", "antirez", "id=0 cmd=exec2", 3000);
    assert(aclLogCount() == 2);
    auto newest = aclLogAt(0);
    assert(newest !is null);
    assert(newest.count == 2, "aggregated count");
    assert(newest.cinfo == "id=0 cmd=exec2", newest.cinfo); // refreshed to latest
    assert(newest.updated == 3000);
    assert(gAclDeniedCmd == a0 + 3); // every attempt counted for metrics
    aclLogReset();
}

unittest // what checks a password goes with it, and is told in the log with it
{
    import dreads.awssign : keep;
    import dreads.resp : parseValue, ParseStatus;
    import dreads.mem : Arena;

    auto u = aclNewUser("v"), w = aclNewUser("w");
    const(char)[] err;
    void rule(AclUser* x, string r) { assert(aclApplyRule(x, r, err), r); }

    static size_t hasAws(const(AclUser)* x, string pass)
    {
        const k = keep(pass);
        size_t n;
        foreach (i; 0 .. x.verifiers.length)
            n += x.verifiers[i] !is null && x.verifiers[i].hasAws && x.verifiers[i].aws == k;
        return n;
    }

    rule(u, "on");
    rule(u, ">a");
    const first = *aclScram(u);
    rule(u, ">b");
    rule(u, ">a"); // again
    assert(u.passwords.length == 2 && u.verifiers.length == 2 && hasAws(u, "a") == 1 && hasAws(u, "b") == 1);
    const second = *aclScram(u);
    assert(second.scram256Stored != first.scram256Stored);

    ByteBuffer o;
    aclEncodeCanonicalSetuser(u, o);
    Arena ar;
    size_t pos;
    RVal v;
    assert(parseValue(o.data, pos, ar, v) == ParseStatus.ok && pos == o.data.length);
    foreach (ref r; v.arr[3 .. $])
        assert(aclApplyRule(w, r.str, err, true), r.str);
    assert(w.verifiers.length == 2 && hasAws(w, "a") == 1 && hasAws(w, "b") == 1 && aclScram(w).scram512Server == second.scram512Server);

    rule(w, "<b");
    assert(hasAws(w, "b") == 0 && hasAws(w, "a") == 1 && aclScram(w).scram256Stored == first.scram256Stored);
    rule(w, "!" ~ w.passwords[0].idup);
    assert(w.passwords.length == 0 && w.verifiers.length == 0 && aclScram(w) is null);
    rule(u, "resetpass");
    assert(aclScram(u) is null && u.verifiers.length == 0);
    rule(u, ">c");
    rule(u, "nopass");
    assert(aclScram(u) is null);
    aclFreeUser(u);
    aclFreeUser(w);
}
