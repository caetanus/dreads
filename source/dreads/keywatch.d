/// Does a command touch no key but those it is known to have? Access control and the way to the shard both
/// rest on what `forEachCommandKey` says: a key it leaves out is read or written with nobody asked, and on
/// the wrong shard. Built with `version=KeyWatch` (for tests only; otherwise there is nothing of this in the
/// server) every key that the keyspace is asked for while a command runs is looked up among them, and what
/// is not there is told on stderr:
///
///     KEYWATCH georadius touches "x": not one of its keys
///     KEYWATCH georadius writes "x": told to be read only
///     KEYWATCH-SEEN georadius
module dreads.keywatch;

version (KeyWatch):

import core.stdc.stdio : fprintf, stderr;

import dreads.resp : RVal;

private const(RVal)[] tCmd; // TLS: the command that runs, null = none
private uint tDepth; // one command may run others in its name: the first one is who was asked about
private bool[string] tSaid;

/// A command begins (and `keysDone` when it is over).
void keysOf(scope const(RVal)[] arr) @nogc nothrow @trusted
{
    import dreads.notify : tKeyTouched;

    tKeyTouched = &keyTouched;
    if (tDepth++ == 0)
        tCmd = cast(const(RVal)[]) arr;
}

/// ditto
void keysDone() @nogc nothrow @trusted
{
    if (--tDepth == 0)
        tCmd = null;
}

private void say(scope const(char)[] cmd, string what, scope const(char)[] key, string why) nothrow @trusted
{
    auto id = cmd ~ what ~ (what.length ? why : "");
    if (id in tSaid)
        return;
    tSaid[cast(string) id] = true;
    if (what.length == 0)
        fprintf(stderr, "KEYWATCH-SEEN %.*s\n", cast(int) cmd.length, cmd.ptr);
    else
        fprintf(stderr, "KEYWATCH %.*s %.*s \"%.*s\": %.*s\n", cast(int) cmd.length, cmd.ptr, cast(int) what.length, what.ptr,
                cast(int) key.length, key.ptr, cast(int) why.length, why.ptr);
}

private void look(scope const(char)[] key, bool write) nothrow @trusted
{
    import dreads.acl : forEachCommandKey;

    char[32] b = void;
    auto name = tCmd[0].str;
    if (name.length > b.length)
        return;
    foreach (i, ch; name)
        b[i] = ch >= 'A' && ch <= 'Z' ? cast(char)(ch + 32) : ch;
    auto cmd = b[0 .. name.length];
    static bool there, writes; // (TLS: what the closure would have to allocate)
    static const(char)[] sought;
    there = writes = false;
    sought = key;
    cast(void) forEachCommandKey!((scope const(char)[] k, bool needR, bool needW) {
        if (k == sought)
        {
            there = true;
            writes |= needW;
        }
        return true; // (go on)
    })(cmd, tCmd);
    say(cmd, "", null, null);
    if (!there)
        say(cmd, write ? "writes" : "touches", key, "not one of its keys");
    else if (write && !writes)
        say(cmd, "writes", key, "told to be read only");
}

/// The keyspace is asked for a key.
private void keyTouched(scope const(char)[] key, bool write) @nogc nothrow @trusted
{
    if (tCmd.length)
        (cast(void function(scope const(char)[], bool) @nogc nothrow)&look)(key, write);
}
