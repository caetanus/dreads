/// A server whose computer loses power (powerloss.d, preloaded, writes down what was synced).
module power;

import lib;
import std.file;
import std.path : baseName, buildPath, dirName;
import std.process : execute;
import std.string : split, splitLines;

private string disk(Server n) { return n.dir ~ ".disk"; }

/// From its next start on.
void onDisk(Server n)
{
    immutable so = thisExePath.dirName.buildPath("powerloss.so");
    if (!so.exists)
        throw new Exception("no " ~ so);
    if (disk(n).exists)
        disk(n).rmdirRecurse;
    disk(n).mkdirRecurse;
    n.env = ["LD_PRELOAD": so, "POWERLOSS": disk(n)];
}

/// The files of `n`, which has ended, as they come back: each as of its last sync, with the names as of the
/// directory's last sync ("synced"), or as of now ("live").
void cutPower(Server n, string how)
{
    string[string] names;
    if (how == "live")
        foreach (f; dirEntries(n.dir, SpanMode.shallow).filter!(f => f.isFile))
            names[f.name.baseName] = identity(f.name);
    else if (disk(n).buildPath("names").exists)
        foreach (l; disk(n).buildPath("names").readText.splitLines)
            names[l.split(" ")[0]] = l.split(" ")[1];
    n.dir.rmdirRecurse;
    n.dir.mkdirRecurse;
    foreach (name, id; names)
        if (disk(n).buildPath(id).exists)
            copy(disk(n).buildPath(id), n.dir.buildPath(name));
        else
            write(n.dir.buildPath(name), "");
}

/// What powerloss.d calls the file.
private string identity(string f)
{
    // (birth time: GNU stat gives it as seconds with a fraction)
    auto s = execute(["stat", "-c", "%i %.9W", f], ["LC_ALL": "C"]).output.split;
    auto t = s[1].split(".");
    return format("%s.%s.%d", s[0], t[0], t[1].to!uint);
}
