/// COMMAND: what the server tells about its own commands. Cluster clients read there
/// where the keys of a command are (first, last, step; `movablekeys` when they must ask
/// with COMMAND GETKEYS). Everything comes from the tables the server itself runs by:
/// names and categories (aclcat), arity (cmdarity, cmdform), keys (aclkeys).
module dreads.cmdinfo;

import dreads.aclcat : AclCat, gCmdCats;
import dreads.aclkeys : CmdKeyNumSpec, CmdKeySpec, gCmdKeyNumSpecs, gCmdKeySpecs;
import dreads.aclsub : gSubCmds;
import dreads.cmdarity : gCmdArity, UNIMPL;
import dreads.cmdform : gContainers, isWord;
import dreads.commands : cmdDenyOomByIdx, eqICKeyword, globMatchFull;
import dreads.mem : ByteBuffer;
import dreads.resp;

private bool among(scope const(char)[] s, scope const string[] list...) @safe pure nothrow @nogc
{
    foreach (x; list)
        if (x == s)
            return true;
    return false;
}

private bool listed(size_t i) @safe nothrow @nogc
{
    auto n = gCmdCats[i].name;
    return gCmdArity[i] != UNIMPL && !(n.length > 7 && n[0 .. 7] == "dreads.");
}

private bool isScript(scope const(char)[] n) @safe pure nothrow @nogc
{
    return among(n, "eval", "evalsha", "eval_ro", "evalsha_ro", "fcall", "fcall_ro");
}

private bool isShardChannel(string n) @safe pure nothrow @nogc
{
    return among(n, "spublish", "ssubscribe", "sunsubscribe");
}

// Where a fixed position does not tell the keys: COMMAND GETKEYS does.
private bool movable(string n) @safe nothrow @nogc
{
    foreach (ref k; gCmdKeyNumSpecs)
        if (k.name == n)
            return true;
    return isScript(n) || among(n, "xread", "xreadgroup", "migrate", "sort", "sort_ro",
            "georadius", "georadiusbymember");
}

private void repCats(ref ByteBuffer o, uint cats) nothrow @nogc
{
    static immutable names = [__traits(allMembers, AclCat)];
    static immutable uint[] bits = () {
        uint[] r;
        static foreach (m; __traits(allMembers, AclCat))
            r ~= __traits(getMember, AclCat, m);
        return r;
    }();
    // groups of the documentation, not ACL categories
    cats &= ~(AclCat.generic | AclCat.server | AclCat.cluster | AclCat.sentinel);
    size_t n;
    foreach (b; bits)
        n += (cats & b) != 0;
    repSetHeader(o, n);
    foreach (i, b; bits)
        if (cats & b)
        {
            char[24] t = void;
            t[0] = '@';
            t[1 .. 1 + names[i].length] = names[i];
            repSimple(o, t[0 .. 1 + names[i].length]);
        }
}

private void repFlags(ref ByteBuffer o, uint cats, bool denyoom, bool noscript, bool mov) nothrow @nogc
{
    immutable bool[9] has = [(cats & AclCat.write) != 0, (cats & AclCat.read) != 0, denyoom,
        (cats & AclCat.admin) != 0, (cats & AclCat.pubsub) != 0, noscript,
        (cats & AclCat.blocking) != 0, (cats & AclCat.fast) != 0, mov];
    static immutable string[9] names = ["write", "readonly", "denyoom", "admin", "pubsub",
        "noscript", "blocking", "fast", "movablekeys"];
    size_t n;
    foreach (h; has)
        n += h;
    repSetHeader(o, n);
    foreach (i, h; has)
        if (h)
            repSimple(o, names[i]);
}

// One key spec: how to find where the keys begin, then how to find them.
private void repSpec(ref ByteBuffer o, bool r, bool w, int index, string keyword, int startfrom,
        bool keynum, int a, int b, int c) nothrow @nogc
{
    void num(string k, long v)
    {
        repBulk(o, k);
        repInt(o, v);
    }

    repMapHeader(o, 3);
    repBulk(o, "flags");
    repSetHeader(o, 1 + r + w);
    repSimple(o, r && w ? "RW" : w ? "OW" : r ? "RO" : "not_key");
    if (r)
        repSimple(o, "access");
    if (w)
        repSimple(o, "update");
    repBulk(o, "begin_search");
    repMapHeader(o, 2);
    repBulk(o, "type");
    repBulk(o, keyword ? "keyword" : "index");
    repBulk(o, "spec");
    repMapHeader(o, keyword ? 2 : 1);
    if (keyword)
    {
        repBulk(o, "keyword");
        repBulk(o, keyword);
        num("startfrom", startfrom);
    }
    else
        num("index", index);
    repBulk(o, "find_keys");
    repMapHeader(o, 2);
    repBulk(o, "type");
    repBulk(o, keynum ? "keynum" : "range");
    repBulk(o, "spec");
    repMapHeader(o, 3);
    num(keynum ? "keynumidx" : "lastkey", a);
    num(keynum ? "firstkey" : "keystep", b);
    num(keynum ? "keystep" : "limit", c);
}

private void repSpecs(ref ByteBuffer o, string n) nothrow @nogc
{
    size_t c;
    foreach (ref k; gCmdKeySpecs)
        c += k.name == n;
    foreach (ref k; gCmdKeyNumSpecs)
        c += k.name == n;
    if (isShardChannel(n))
    {
        repArrayHeader(o, 1);
        return repSpec(o, false, false, 1, null, 0, false, n == "spublish" ? 0 : -1, 1, 0);
    }
    immutable stream = among(n, "xread", "xreadgroup"), mig = n == "migrate", scr = isScript(n);
    repArrayHeader(o, c + (stream || mig || scr));
    foreach (ref k; gCmdKeySpecs)
        if (k.name == n)
            repSpec(o, k.needR, k.needW, k.first, null, 0, false, k.last, k.step, 0);
    foreach (ref k; gCmdKeyNumSpecs)
        if (k.name == n)
            repSpec(o, k.needR, k.needW, k.pos, null, 0, true, k.keynumidx, k.firstkey, k.step);
    if (stream)
        repSpec(o, true, false, 0, "STREAMS", n == "xread" ? 1 : 4, false, -1, 1, 2);
    if (mig)
        repSpec(o, true, true, 0, "KEYS", -2, false, -1, 1, 0);
    if (scr)
        repSpec(o, true, !(n.length > 3 && n[$ - 3 .. $] == "_ro"), 2, null, 0, true, 0, 1, 1);
}

// The fixed positions, all specs together: first key, last key (<0: from the end), step.
private int[3] keyRange(string n) @safe nothrow @nogc
{
    int[3] r;
    if (isShardChannel(n)) // a channel, but cluster clients choose the node by it
        return [1, n == "spublish" ? 1 : -1, 1];
    foreach (ref k; gCmdKeySpecs)
        if (k.name == n)
        {
            immutable last = k.last < 0 ? k.last : k.first + k.last;
            if (r[0] == 0)
                r = [k.first, last, k.step];
            else
            {
                if (r[1] >= 0 && (last < 0 || last > r[1]))
                    r[1] = last;
                if (k.first < r[0])
                    r[0] = k.first;
            }
        }
    return r;
}

private void repSub(ref ByteBuffer o, string cont, string sub, int arity) nothrow @nogc
{
    uint cats;
    foreach (ref s; gSubCmds)
        if (s.container == cont && s.sub == sub)
            cats = s.cats;
    immutable keyed = sub != "help" && (among(cont, "object", "xinfo", "xgroup")
            || cont == "memory" && sub == "usage");
    immutable w = (cats & AclCat.write) != 0;
    repArrayHeader(o, 10);
    char[48] t = void;
    t[0 .. cont.length] = cont;
    t[cont.length] = '|';
    t[cont.length + 1 .. cont.length + 1 + sub.length] = sub;
    repBulk(o, t[0 .. cont.length + 1 + sub.length]);
    repInt(o, arity);
    repFlags(o, cats, cont == "xgroup" && among(sub, "create", "createconsumer")
            || cont == "function" && among(sub, "load", "restore"), noScript(cont) && sub != "help", false);
    repInt(o, keyed ? 2 : 0);
    repInt(o, keyed ? 2 : 0);
    repInt(o, keyed ? 1 : 0);
    repCats(o, cats);
    repArrayHeader(o, 0); // tips
    repArrayHeader(o, keyed);
    if (keyed)
        repSpec(o, !w, w, 2, null, 0, false, 0, 1, 0);
    repArrayHeader(o, 0);
}

private bool noScript(string n) @safe pure nothrow @nogc
{
    return isScript(n) || among(n, "acl", "asking", "auth", "bgrewriteaof", "bgsave", "client", "config",
            "debug", "discard", "dreads", "exec", "function", "hello", "latency", "module", "monitor", "multi",
            "psubscribe", "psync", "punsubscribe", "quit", "replicaof", "reset", "role", "save",
            "script", "shutdown", "ssubscribe", "subscribe", "sunsubscribe", "sync",
            "unsubscribe", "unwatch", "watch");
}

private auto subsOf(string cont) @safe nothrow @nogc
{
    foreach (ref k; gContainers)
        if (k.name == cont)
            return k.subs;
    return null;
}

private void repEntry(ref ByteBuffer o, size_t i) nothrow @nogc
{
    auto n = gCmdCats[i].name;
    immutable r = keyRange(n);
    auto subs = subsOf(n);
    repArrayHeader(o, 10);
    repBulk(o, n);
    repInt(o, gCmdArity[i] ? gCmdArity[i] : subs.length ? -2 : -1); // (0: not checked)
    // (the _RO scripts read, but +@read does not allow them)
    immutable ro = among(n, "eval_ro", "evalsha_ro", "fcall_ro") ? AclCat.read : 0;
    repFlags(o, subs.length ? gCmdCats[i].cats & ~(AclCat.write | AclCat.read) : gCmdCats[i].cats | ro,
            cmdDenyOomByIdx(cast(int) i) && !subs.length, noScript(n) && !subs.length, movable(n));
    foreach (x; r)
        repInt(o, x);
    repCats(o, gCmdCats[i].cats);
    repArrayHeader(o, 0); // tips
    repSpecs(o, n);
    repArrayHeader(o, subs.length);
    foreach (ref s; subs)
        repSub(o, n, s.name, s.arity);
}

private void repByName(ref ByteBuffer o, scope const(char)[] name) nothrow @nogc
{
    foreach (i, ref c; gCmdCats)
    {
        if (!listed(i) || name.length < c.name.length)
            continue;
        if (isWord(name, c.name))
            return repEntry(o, i);
        if (name[c.name.length .. $].length > 1 && name[c.name.length] == '|'
                && isWord(name[0 .. c.name.length], c.name))
            foreach (ref k; gContainers)
                if (k.name == c.name)
                    foreach (ref s; k.subs)
                        if (isWord(name[c.name.length + 1 .. $], s.name))
                            return repSub(o, k.name, s.name, s.arity);
    }
    repNullBulk(o);
}

/// COMMAND, COMMAND INFO [name ...].
public void commandInfo(scope const(RVal)[] names, ref ByteBuffer o) nothrow @nogc
{
    import dreads.cmdarity : commandCount;

    if (names.length)
    {
        repArrayHeader(o, names.length);
        foreach (ref a; names)
            repByName(o, a.str);
        return;
    }
    repArrayHeader(o, commandCount);
    foreach (i; 0 .. gCmdCats.length)
        if (listed(i))
            repEntry(o, i);
}

/// COMMAND LIST [FILTERBY MODULE name | ACLCAT category | PATTERN glob].
public void commandList(scope const(RVal)[] args, ref ByteBuffer o) nothrow @nogc
{
    int by; // 0 all, 1 module, 2 category, 3 pattern
    if (args.length == 3 && eqICKeyword(args[0].str, "FILTERBY"))
        by = eqICKeyword(args[1].str, "MODULE") ? 1 : eqICKeyword(args[1].str, "ACLCAT") ? 2
            : eqICKeyword(args[1].str, "PATTERN") ? 3 : 0;
    if (args.length && by == 0)
        return repError(o, "ERR syntax error");
    uint cat;
    if (by == 2)
        static foreach (m; __traits(allMembers, AclCat))
            if (isWord(args[2].str, m))
                cat = __traits(getMember, AclCat, m);

    bool shown(size_t i)
    {
        if (by == 2) // (of one with subcommands it is these)
            foreach (ref k; gContainers)
                if (k.name == gCmdCats[i].name)
                    return false;
        return listed(i) && (by == 0 || by == 2 && (gCmdCats[i].cats & cat)
                || by == 3 && globMatchFull(args[2].str, gCmdCats[i].name));
    }

    // `client|kill` and the like
    char[64] t = void;
    const(char)[] whole(scope const(char)[] cont, scope const(char)[] sub)
    {
        t[0 .. cont.length] = cont;
        t[cont.length] = '|';
        t[cont.length + 1 .. cont.length + 1 + sub.length] = sub;
        return t[0 .. cont.length + 1 + sub.length];
    }

    bool subShown(scope const(char)[] cont, scope const(char)[] sub)
    {
        if (by == 0 || by == 3)
            return by == 0 || globMatchFull(args[2].str, whole(cont, sub));
        foreach (ref s; gSubCmds)
            if (s.container == cont && s.sub == sub)
                return (s.cats & cat) != 0;
        return false;
    }

    size_t n;
    foreach (i; 0 .. gCmdCats.length)
        n += shown(i);
    if (by != 1)
        foreach (ref k; gContainers)
            foreach (ref s; k.subs)
                n += subShown(k.name, s.name);
    repArrayHeader(o, n);
    foreach (i; 0 .. gCmdCats.length)
        if (shown(i))
            repBulk(o, gCmdCats[i].name);
    if (by != 1)
        foreach (ref k; gContainers)
            foreach (ref s; k.subs)
                if (subShown(k.name, s.name))
                    repBulk(o, whole(k.name, s.name));
}

/// The keys of a command, `name` in small letters, those that a script is given too; and whether it reads and writes them.
public void eachKey(scope const(char)[] name, scope const(RVal)[] cmd,
        scope void delegate(scope const(char)[], bool, bool) nothrow @nogc f) nothrow @nogc
{
    import dreads.acl : forEachCommandKey;
    import dreads.commands : parseLong;

    if (name.length > 3 && isScript(name))
    {
        long nk;
        if (cmd.length > 2 && parseLong(cmd[2].str, nk) && nk > 0 && nk <= cmd.length - 3)
            foreach (ref k; cmd[3 .. 3 + cast(size_t) nk])
                f(k.str, true, name[$ - 1] != 'o');
        return;
    }
    cast(void) forEachCommandKey!((scope const(char)[] key, bool r, bool w) {
        f(key, r, w);
        return true;
    })(name, cmd);
}

/// COMMAND GETKEYS / GETKEYSANDFLAGS command [arg ...]: the keys the command would touch.
public void commandGetKeys(bool flags)(scope const(RVal)[] cmd, ref ByteBuffer o) nothrow @nogc
{
    import dreads.acl : aclCmdIndex;

    auto raw = cmd[0].str;
    char[32] lb = void;
    int op = -1;
    if (raw.length <= lb.length)
    {
        foreach (i, ch; raw)
            lb[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
        op = aclCmdIndex(lb[0 .. raw.length]);
    }
    if (op < 0 || !listed(op))
        return repError(o, "ERR Invalid command specified");
    immutable a = gCmdArity[op];
    if (a > 0 ? cmd.length != a : cmd.length < -a)
        return repError(o, "ERR Invalid number of arguments specified for command");
    const name = gCmdCats[op].name;

    // twice: the count comes first
    size_t n;
    void each(scope void delegate(scope const(char)[], bool, bool) nothrow @nogc f)
    {
        eachKey(name, cmd, f);
    }

    each((scope const(char)[] k, bool r, bool w) { n++; });
    if (n == 0 && !isScript(name))
        return repError(o, "ERR The command has no key arguments");
    repArrayHeader(o, n);
    each((scope const(char)[] k, bool r, bool w) {
        static if (flags)
        {
            repArrayHeader(o, 2);
            repBulk(o, k);
            repSetHeader(o, 1 + r + w);
            repSimple(o, r && w ? "RW" : w ? "OW" : "RO");
            if (r)
                repSimple(o, "access");
            if (w)
                repSimple(o, "update");
        }
        else
            repBulk(o, k);
    });
}
