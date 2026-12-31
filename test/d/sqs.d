/// SQS for the checks: a call is an HTTP request of its own.
module sqs;

import lib;
import eventcore.driver : IOMode;
import std.exception : enforce;
import std.json : JSONOptions, JSONValue, parseJSON;
import vibe.core.net : connectTCP, WaitForDataStatus;

/// Call `action`; what it answers. Throws if it is not done.
JSONValue sqs(ushort port, string action, JSONValue args, Duration timeout = 4.seconds)
{
    immutable b = inTurn(args);
    auto s = connectTCP("127.0.0.1", port);
    scope (exit) s.close();
    s.write(cast(const(ubyte)[]) format("POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Amz-Target: AmazonSQS.%s\r\n"
            ~ "Content-Type: application/x-amz-json-1.0\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", action, b.length, b));
    ubyte[] got;
    for (;;)
    {
        immutable w = s.waitForDataEx(timeout);
        enforce(w != WaitForDataStatus.timeout, "no SQS answer in time");
        if (w != WaitForDataStatus.dataAvailable)
            break;
        ubyte[65_536] t = void;
        got ~= t[0 .. s.read(t[], IOMode.once)];
    }
    auto r = (cast(string) got).findSplit("\r\n\r\n");
    enforce(r[0].startsWith("HTTP/1.1 200"), "SQS " ~ action ~ ": " ~ cut(cast(string) got));
    return r[2].length ? parseJSON(r[2]) : JSONValue.emptyObject;
}

/// As JSON, each time in the way of another client library: with no blanks, as Python does, on many lines.
string inTurn(JSONValue j, JSONOptions o = JSONOptions.none)
{
    static uint turn;
    immutable way = turn++ % 3;
    return way == 0 ? j.toString(o) : way == 1 ? spaced(j.toString(o)) : j.toPrettyString(o);
}

/// A blank after each colon and comma that is in no string.
private string spaced(string j)
{
    string r;
    bool inside;
    for (size_t i; i < j.length; i++)
    {
        r ~= j[i];
        if (inside && j[i] == '\\')
            r ~= j[++i];
        else if (j[i] == '"')
            inside = !inside;
        else if (!inside && (j[i] == ':' || j[i] == ','))
            r ~= ' ';
    }
    return r;
}
