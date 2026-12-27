// sqsload — SQS load generator (the redis-benchmark of the SQS skin). Speaks
// the JSON protocol raw. The skin answers `Connection: close`, so every request
// is one TCP connection, from `threads` blocking clients.
//
//   ldc2 -O2 bench/sqsload.d -of sqsload
//   ./sqsload create|send|sendbatch|recv host port queue nmsgs [threads] [payloadLen]
//
// recv = ReceiveMessage (up to 10) + DeleteMessageBatch until n are deleted.
import core.atomic : atomicFetchAdd, atomicLoad, atomicOp;
import core.stdc.stdio : printf;
import core.thread : Thread;
import std.algorithm.searching : countUntil;
import std.array : appender;
import std.conv : text, to;
import std.datetime.stopwatch : AutoStart, StopWatch;
import std.exception : enforce;
import std.socket;
import std.string : indexOf;

__gshared string host; // read by every client thread
__gshared ushort port;

TcpSocket kept; // of this thread, as SDKs keep theirs; opened anew if the server closes it

/// One request. Returns the body; throws unless 200.
const(char)[] call(string op, const(char)[] json, ref char[] buf)
{
    if (kept is null)
    {
        kept = new TcpSocket(new InternetAddress(host, port));
        kept.setOption(SocketOptionLevel.TCP, SocketOption.TCP_NODELAY, true);
    }
    auto req = text("POST / HTTP/1.1\r\nHost: localhost\r\nX-Amz-Target: AmazonSQS.", op,
            "\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: ",
            json.length, "\r\n\r\n", json);
    enforce(kept.send(req) == req.length, "short send");
    size_t n, whole = size_t.max, at;
    while (n < whole)
    {
        if (n == buf.length)
            buf.length *= 2;
        immutable r = kept.receive(buf[n .. $]);
        enforce(r > 0, "receive failed");
        n += r;
        if (whole == size_t.max)
        {
            immutable h = buf[0 .. n].indexOf("\r\n\r\n");
            if (h >= 0)
            {
                enum L = "Content-Length: ";
                at = h + 4;
                auto len = buf[buf[0 .. at].indexOf(L) + L.length .. at];
                whole = at + len[0 .. len.indexOf("\r")].to!size_t;
            }
        }
    }
    if (buf[0 .. at].indexOf("Connection: close") >= 0)
    {
        kept.close();
        kept = null;
    }
    enforce(buf[9 .. 12] == "200", buf[0 .. n].idup);
    return buf[at .. n];
}

int main(string[] args)
{
    if (args.length < 6)
    {
        printf("usage: sqsload create|send|sendbatch|recv host port queue nmsgs [threads] [payloadLen]\n");
        return 2;
    }
    immutable mode = args[1];
    host = args[2];
    port = args[3].to!ushort;
    immutable queue = args[4];
    immutable n = args[5].to!long;
    immutable threads = args.length > 6 ? args[6].to!int : 8;
    immutable plen = args.length > 7 ? args[7].to!size_t : 64;
    immutable url = text("http://localhost:", port, "/000000000000/", queue);
    if (mode == "create")
    {
        auto b = new char[65536];
        call("CreateQueue", text(`{"QueueName":"`, queue, `"}`), b);
        return 0;
    }
    auto payload = new char[plen];
    payload[] = 'x';
    shared long done = 0, claimed = 0;
    shared int failed = 0;

    void send(size_t per)
    {
        auto b = new char[65536];
        string json;
        if (per == 1)
            json = text(`{"QueueUrl":"`, url, `","MessageBody":"`, payload, `"}`);
        else
        {
            auto a = appender!string;
            a ~= text(`{"QueueUrl":"`, url, `","Entries":[`);
            foreach (i; 0 .. per)
                a ~= text(i ? "," : "", `{"Id":"`, i, `","MessageBody":"`, payload, `"}`);
            a ~= "]}";
            json = a[];
        }
        while (atomicFetchAdd(claimed, cast(long) per) < n)
        {
            call(per == 1 ? "SendMessage" : "SendMessageBatch", json, b);
            atomicOp!"+="(done, per);
        }
    }

    void recv()
    {
        auto b = new char[65536];
        auto b2 = new char[65536];
        immutable ask = text(`{"QueueUrl":"`, url, `","MaxNumberOfMessages":10}`);
        int empty = 0;
        while (atomicLoad(done) < n && empty < 50)
        {
            auto r = call("ReceiveMessage", ask, b);
            auto a = appender!string;
            a ~= text(`{"QueueUrl":"`, url, `","Entries":[`);
            int got = 0;
            enum K = `"ReceiptHandle":`;
            for (;;)
            {
                auto i = r.indexOf(K);
                if (i < 0)
                    break;
                r = r[i + K.length .. $];
                r = r[r.indexOf('"') + 1 .. $];
                immutable e = r.indexOf('"');
                a ~= text(got ? "," : "", `{"Id":"`, got, `","ReceiptHandle":"`, r[0 .. e], `"}`);
                r = r[e .. $];
                got++;
            }
            if (got == 0)
            {
                empty++;
                continue;
            }
            empty = 0;
            a ~= "]}";
            call("DeleteMessageBatch", a[], b2);
            atomicOp!"+="(done, got);
        }
    }

    void guarded()
    {
        try
        {
            if (mode == "recv")
                recv();
            else
                send(mode == "send" ? 1 : 10);
        }
        catch (Exception e)
        {
            printf("sqsload: %.*s\n", cast(int) e.msg.length, e.msg.ptr);
            atomicOp!"+="(failed, 1);
        }
    }

    auto sw = StopWatch(AutoStart.yes);
    Thread[] ts;
    foreach (i; 0 .. threads)
        ts ~= new Thread(&guarded).start();
    foreach (t; ts)
        t.join();
    immutable ms = sw.peek.total!"msecs";
    immutable d = atomicLoad(done);
    printf("sqs %.*s: %lld msgs in %lld ms = %lld msg/s\n", cast(int) mode.length,
            mode.ptr, d, ms, ms ? d * 1000 / ms : 0);
    return atomicLoad(failed) || d < n ? 1 : 0;
}
