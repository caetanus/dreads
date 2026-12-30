/// LMOVEM and BLMOVEM: many elements from one list to another at once, as redis 8.10.
module dreads.listmove;

import dreads.commands : eqICKeyword, parseLong, parseSide;
import dreads.mem : Arena, ByteBuffer;
import dreads.notify : NClass, notifyKeyspaceEvent;
import dreads.obj : Keyspace, ObjType;
import dreads.resp : repArrayHeader, repBulk, repError, repNullArray, RVal;

nothrow @nogc:

/// What follows the keys (and the timeout): LEFT|RIGHT LEFT|RIGHT [COUNT n|EXACTLY n OBO|BULK].
public struct ManyAsked
{
    size_t count = 1;
    bool fromLeft, toLeft, exact, oneByOne;

nothrow @nogc:
    /// Null, or what is wrong. `how`: the words from COUNT on.
    string read(scope const(char)[] from, scope const(char)[] to, scope const(RVal)[] how)
    {
        if (!parseSide(from, fromLeft) || !parseSide(to, toLeft))
            return "ERR syntax error";
        return readCount(how);
    }

    string readCount(scope const(RVal)[] how)
    {
        enum BAD = "ERR syntax error";
        if (how.length == 0)
            return null;
        exact = eqICKeyword(how[0].str, "EXACTLY");
        if (how.length != 3 || !exact && !eqICKeyword(how[0].str, "COUNT"))
            return BAD;
        long n;
        if (!parseLong(how[1].str, n) || n <= 0)
            return "ERR count should be greater than 0";
        count = cast(size_t) n;
        oneByOne = eqICKeyword(how[2].str, "OBO");
        return oneByOne || eqICKeyword(how[2].str, "BULK") ? null : BAD;
    }
}

/// How many elements the source of a BLMOVEM (without its name) must have before it is served.
public size_t manyNeeded(scope const(RVal)[] args)
{
    ManyAsked a;
    return args.length == 8 && a.readCount(args[5 .. $]) is null && a.exact ? a.count : 1;
}

/// LMOVEM source destination ...
public void lmovem(ref Keyspace ks, const(RVal)[] args, ref ByteBuffer o, ref Arena arena)
{
    if (args.length < 4)
        return repError(o, "ERR wrong number of arguments for 'lmovem' command");
    ManyAsked a;
    if (auto why = a.read(args[2].str, args[3].str, args[4 .. $]))
        return repError(o, why);
    auto src = args[0].str, dst = args[1].str;
    bool wrong, wrongTo;
    auto s = ks.lookupTyped(src, ObjType.list, wrong);
    if (s !is null)
        ks.lookupTyped(dst, ObjType.list, wrongTo);
    if (wrong || wrongTo)
        return repError(o, "WRONGTYPE Operation against a key holding the wrong kind of value");
    if (s is null || a.exact && s.list.length < a.count)
        return repNullArray(o);

    // they leave as a block, and the block keeps the order it had or, when each goes in
    // before the last one, has it turned round
    immutable n = a.count < s.list.length ? a.count : cast(size_t) s.list.length;
    auto block = arena.allocArray!(const(char)[])(n);
    foreach (i; 0 .. n)
    {
        block[a.fromLeft ? i : n - 1 - i] = arena.dupString(a.fromLeft ? s.list.front : s.list.back);
        if (a.fromLeft)
            s.list.popFront();
        else
            s.list.popBack();
    }
    if (a.oneByOne && a.fromLeft == a.toLeft)
        foreach (i; 0 .. n / 2)
        {
            auto v = block[i];
            block[i] = block[n - 1 - i];
            block[n - 1 - i] = v;
        }
    auto d = ks.getOrCreate(dst, ObjType.list, wrongTo); // (`s` is stale from here on)
    foreach (i; 0 .. n)
        if (a.toLeft)
            d.list.pushFront(block[n - 1 - i]);
        else
            d.list.pushBack(block[i]);

    immutable popped = a.fromLeft ? "lpop" : "rpop", pushed = a.toLeft ? "lpush" : "rpush", same = src == dst;
    if (same)
        notifyKeyspaceEvent(NClass.list, popped, src);
    notifyKeyspaceEvent(NClass.list, pushed, dst);
    if (!same)
        notifyKeyspaceEvent(NClass.list, popped, src);
    import dreads.amqpdry : listGrew;

    listGrew(dst);
    if (auto left = ks.lookup(src))
        ks.delIfEmpty(src, left);
    repArrayHeader(o, n);
    foreach (v; block)
        repBulk(o, v);
}
