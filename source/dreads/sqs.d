// Amazon SQS-compatible skin (production parity, SQS-PLAN.md). A hand-rolled
// HTTP/1.1 server speaking the SQS JSON protocol (X-Amz-Target: AmazonSQS.<Op>,
// application/x-amz-json-1.0) that boto3 and aws-cli use. The structural bet of
// the one-ring vision: an SQS queue IS a keyspace list (sqs.q.<name>) — Send is
// RPUSH, Receive is a pop with a visibility timeout, Delete removes the in-flight
// copy. Every data op routes through gSqsExec (amqpDataExec: hops to the key's
// owner shard), so it is correct under sharding and durable via the per-shard
// AOF for free.
module dreads.sqs;

import dreads.stats : Flows;

import dreads.acl : aclMayDo, AclUser, Does;
import dreads.fair : letOthers;
import dreads.amqp : gManyLogs, settled;
import dreads.listen : listenTCP;
import vibe.core.net : TCPConnection, WaitForDataStatus;
import vibe.core.stream : IOMode;
import core.atomic : atomicLoad, atomicOp, atomicStore, cas, MemoryOrder;
import core.time : Duration, msecs, seconds;
import vibe.core.core : sleep, yield;
import std.array : staticArray;
import dreads.mem : ByteBuffer;
import dreads.config : gConfig;
import dreads.tls : md5Hex, randHex;

// Data-plane exec (installed by the server = amqpDataExec bound to the SQS db).
public __gshared void delegate(scope const(char)[][] args, ref ByteBuffer reply) nothrow gSqsExec;

private enum string Q_PREFIX = "sqs.q."; // the message list
private enum string TK_PREFIX = "sqs.tk.{" ~ Q_PREFIX; // list, on the queue's shard ("}" ends it): on their way to be in flight
private enum string IF_PREFIX = "sqs.if."; // in-flight (visibility) hash
private enum string Q_REGISTRY = "sqs.queues"; // set of queue names
private enum string AT_PREFIX = "sqs.at."; // hash of the queue's attributes, as JSON has them
private enum string DD_PREFIX = "sqs.dd."; // FIFO dedup hash: dedupId -> expiry+msgid
private enum string DL_PREFIX = "sqs.dl."; // delayed messages: id -> visibleAt+record
private enum long DEDUP_WINDOW_MS = 5 * 60 * 1000; // AWS FIFO 5-minute dedup window
private enum string GRP_PREFIX = "sqs.grp."; // FIFO locked message-groups (set)
private enum char SEP = '\x1f'; // record field separator (never in JSON body text? escaped)
private enum size_t SQS_MAX_BODY = 262144; // AWS SQS max message body (256 KiB)

// An op may set a specific error (code/type/message) before returning false via
// a per-call `ref SqsErr` (NOT a shared TLS var — an op parks internally, so a
// TLS holder would be contaminated by a sibling fiber); otherwise onConn emits
// the default NonExistentQueue 400.
private struct SqsErr
{
    int code;
    const(char)[] type;
    const(char)[] msg;
    bool set;
}

/// `serve` runs each connection (or ends it at once: see skinServe in server.d).
public void startSqs(void function(TCPConnection, scope void delegate() nothrow) nothrow serve) nothrow
{
    import core.stdc.stdio : printf;

    if (gConfig.sqsPort == 0)
        return;
    try
    {
        listenTCP(gConfig.sqsPort,
            delegate(TCPConnection conn) @trusted nothrow {
                serve(conn, () nothrow { onConn(conn); });
            },
            gConfig.sqsBind);
        printf("dreads SQS skin on port %u\n", cast(uint) gConfig.sqsPort);
    }
    catch (Exception)
    {
    }
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

// headers and body: SQS max message is 256 KiB; 4 MiB gives ample header/attribute
// headroom while bounding single-connection memory.
private enum size_t SQS_MAX_REQUEST = 4 * 1024 * 1024;
private enum IDLE = 75.seconds; // between two requests of a connection
private enum REST = 10.seconds; // for more of a request that has begun

/// One request after another, until the client closes, asks for it, or is idle: opening a
/// connection costs more than what most requests do.
private void onConn(TCPConnection conn) @trusted nothrow
{
    try
    {
        scope (exit)
            conn.close();
        conn.tcpNoDelay = true;
        ubyte[65536] buf = void;
        size_t n; // bytes of buf that were read and not answered yet
        for (;;)
        {
            size_t hend = bodyStart(buf[0 .. n]);
            while (hend == 0)
            {
                if (n == buf.length)
                    return cast(void) writeErr(conn, 431, "InvalidRequest", "The headers are too long.", true);
                letOthers(&conn);
                if (!conn.waitForData(n ? REST : IDLE))
                    return;
                immutable r = conn.read(buf[n .. $], IOMode.once);
                if (r == 0)
                    return;
                immutable from = n < 3 ? 0 : n - 3; // (the blank line may have come in two parts)
                n += r;
                if (immutable at = bodyStart(buf[from .. n]))
                    hend = from + at;
            }
            auto head = cast(const(char)[]) buf[0 .. hend];
            // of a body whose end is not known here, the rest would pass for the next request
            if (header(head, "transfer-encoding").length)
                return cast(void) writeErr(conn, 411, "MissingContentLength",
                    "The request must have a Content-Length.", true);
            immutable clen = header(head, "content-length").toSize;
            if (clen > SQS_MAX_REQUEST)
                return cast(void) writeErr(conn, 413, "AWS.SimpleQueueService.MessageTooLong",
                    "The request body exceeds the maximum allowed size.", true);
            immutable whole = hend + clen;
            if (n < whole && ciEq(header(head, "expect"), "100-continue"))
                conn.write(cast(const(ubyte)[]) "HTTP/1.1 100 Continue\r\n\r\n");

            ByteBuffer big; // a request that does not fit into buf
            if (whole > buf.length)
            {
                big.append(buf[0 .. n]);
                n = 0;
                while (big.length < whole)
                {
                    immutable left = whole - big.length;
                    if (!conn.waitForData(REST))
                        return;
                    immutable r = conn.read(buf[0 .. left < $ ? left : $], IOMode.once);
                    if (r == 0)
                        return;
                    big.append(buf[0 .. r]);
                }
            }
            else
                while (n < whole)
                {
                    if (!conn.waitForData(REST))
                        return;
                    immutable r = conn.read(buf[n .. $], IOMode.once);
                    if (r == 0)
                        return;
                    n += r;
                }
            auto req = whole > buf.length ? cast(const(char)[]) big.data : cast(const(char)[]) buf[0 .. whole];
            head = req[0 .. hend];

            immutable last = ciEq(header(head, "connection"), "close") || isHttp10(head);
            const(AclUser)* who;
            if (auto wrong = comesIn(head, req[hend .. $], who))
                return cast(void) writeErr(conn, 403, wrong, "The request is not signed by a user of this server.", true);
            // action from X-Amz-Target: "AmazonSQS.SendMessage" (JSON protocol)
            auto tgt = header(head, "x-amz-target");
            size_t dot = 0;
            while (dot < tgt.length && tgt[dot] != '.')
                dot++;
            auto action = dot < tgt.length ? tgt[dot + 1 .. $] : tgt;

            ByteBuffer out_;
            SqsErr err;
            immutable ok = dispatch(who, action, req[hend .. $], out_, err,
                () => !conn.connected || conn.waitForDataEx(Duration.zero) == WaitForDataStatus.noMoreData);
            {
                import dreads.amqp : gAmqpAofFlush;

                if (gAmqpAofFlush !is null)
                    gAmqpAofFlush(); // what is answered is in the log
            }
            immutable said = ok ? writeAnswer(conn, 200, "OK", cast(const(char)[]) out_.data, last)
                : err.set ? writeErr(conn, err.code, err.type, err.msg, last)
                : writeErr(conn, 400, "AWS.SimpleQueueService.NonExistentQueue",
                    "The specified queue does not exist.", last);
            if (last || !said)
                return;
            if (whole > buf.length)
                continue; // (exactly it was read: n is 0)
            if (n > whole)
            {
                import core.stdc.string : memmove;

                memmove(buf.ptr, buf.ptr + whole, n - whole);
            }
            n -= whole;
        }
    }
    catch (Exception)
    {
    }
}

private bool isHttp10(scope const(char)[] head) @safe @nogc nothrow
{
    size_t e = 0;
    while (e < head.length && head[e] != '\r')
        e++;
    return e >= 8 && head[e - 8 .. e] == "HTTP/1.0";
}

/// Who sends a request: `who`, whose rights it has. Null: they do; otherwise the name of the error.
private string comesIn(scope const(char)[] head, scope const(char)[] content, out const(AclUser)* who) @trusted nothrow
{
    import core.stdc.time : time;
    import dreads.acl : aclAnonymous, aclLoginNeeded, aclSigned, aclUser;
    import dreads.awssign : readSigned, Signed;

    // Clients always sign, with whatever they have: where nobody has to say who they are it is not looked at.
    if (!aclLoginNeeded() || header(head, "authorization").length == 0 && aclAnonymous())
    {
        who = aclUser("default");
        return null;
    }
    Signed r;
    if (auto wrong = readSigned(head, content, time(null), r))
        return wrong == "MissingAuthenticationToken" ? "MissingAuthenticationTokenException"
            : wrong == "RequestExpired" ? "RequestExpired" : "IncompleteSignatureException";
    who = aclSigned(r);
    return who is null ? "InvalidSignatureException" : null;
}

/// What a request does to the queue it names.
private struct Need
{
    string action;
    Does what;
}

// (one that is not here is refused, for `dispatch` does not know it either)
private static immutable Need[] NEEDS = [
    Need("CreateQueue", Does.make), Need("DeleteQueue", Does.drop), Need("SetQueueAttributes", Does.make), Need("PurgeQueue", Does.drop),
    Need("SendMessage", Does.put), Need("SendMessageBatch", Does.put), Need("ReceiveMessage", Does.take), Need("DeleteMessage", Does.take),
    Need("DeleteMessageBatch", Does.take), Need("ChangeMessageVisibility", Does.take), Need("ChangeMessageVisibilityBatch", Does.take),
    Need("GetQueueUrl", Does.look), Need("GetQueueAttributes", Does.look),
];

private bool mayDo(const(AclUser)* u, scope const(char)[] action, scope const(char)[] b) @trusted
{
    if (u is null || action == "ListQueues") // (which tells of those they may see)
        return true;
    foreach (ref n; NEEDS)
        if (n.action == action)
        {
            auto q = queueFromUrl(jsonStrRaw(b, "QueueUrl"));
            if (action == "CreateQueue" || action == "GetQueueUrl")
                q = jsonStrRaw(b, "QueueName");
            return aclMayDo(u, n.what, q);
        }
    return false;
}

private bool dispatch(const(AclUser)* who, scope const(char)[] action, scope const(char)[] b, ref ByteBuffer o,
        ref SqsErr err, scope bool delegate() gone) @trusted
{
    if (!mayDo(who, action, b))
    {
        err = SqsErr(403, "AccessDeniedException", "The user has no right to do this with this queue.", true);
        return false;
    }
    stepIn();
    scope (exit)
        stepOut();
    if (action == "CreateQueue")
        return opCreateQueue(who, b, o, err);
    if (action == "GetQueueUrl")
        return opGetQueueUrl(b, o);
    if (action == "ListQueues")
        return opListQueues(who, b, o);
    if (action == "DeleteQueue")
        return opDeleteQueue(b, o);
    if (action == "GetQueueAttributes")
        return opGetQueueAttributes(b, o);
    if (action == "SetQueueAttributes")
        return opSetQueueAttributes(who, b, o, err);
    if (action == "ChangeMessageVisibility")
        return opChangeMessageVisibility(b, o, err);
    if (action == "ChangeMessageVisibilityBatch")
        return eachEntry(b, o, (ref const Queue q, scope const(char)[] entry, ref ByteBuffer, ref SqsErr bad)
            => changeVisibility(q, entry, bad));
    if (action == "SendMessage")
        return opSendMessage(b, o, err);
    if (action == "SendMessageBatch")
        return eachEntry(b, o, (ref const Queue q, scope const(char)[] entry, ref ByteBuffer more, ref SqsErr bad) {
            Sent sent;
            if (!sendFrom(q, entry, sent, bad))
                return false;
            more.append(",");
            sent.tell(more);
            return true;
        });
    if (action == "ReceiveMessage")
        return opReceiveMessage(b, o, err, gone);
    if (action == "DeleteMessage")
        return opDeleteMessage(b, o);
    if (action == "DeleteMessageBatch")
        return opDeleteMessageBatch(b, o);
    if (action == "PurgeQueue")
        return opPurgeQueue(b, o);
    return false;
}

// ---------------------------------------------------------------------------
// Operations
// ---------------------------------------------------------------------------

/// A queue as an operation finds it.
private struct Queue
{
    const(char)[] name;
    // its attributes
    long visibility = 30, delay = 0, wait = 0, maxSize = SQS_MAX_BODY;
    bool byContent; // ContentBasedDeduplication
    long retain; // MessageRetentionPeriod, 0: it was never set, and nothing is thrown out for its age
    // RedrivePolicy: a message received `most` times (0: no policy) goes to the queue `dead`
    long most;
    char[80] dead = 0;
    size_t deadLen;

    /// Take a RedrivePolicy: JSON in a JSON string. False: it cannot be.
    bool redrive(scope const(char)[] v) @trusted nothrow
    {
        ByteBuffer in_;
        in_.append(`{"x":"`);
        in_.append(v);
        in_.append(`"}`);
        auto policy = jsonStr(cast(const(char)[]) in_.data, "x");
        auto to = jsonStrRaw(policy, "deadLetterTargetArn");
        foreach_reverse (i, c; to)
            if (c == ':')
            {
                to = to[i + 1 .. $];
                break;
            }
        immutable n = jsonInt(policy, "maxReceiveCount", 0);
        if (!validName(to) || n < 1 || n > 1000)
            return false;
        most = n;
        deadLen = to.length;
        dead[0 .. deadLen] = to[];
        return true;
    }
}

/// The queue of the request's QueueUrl. False: there is none.
private bool openQueue(scope const(char)[] b, out Queue q) @trusted nothrow
{
    static immutable string[8] ASKED = ["CreatedTimestamp", "VisibilityTimeout", "DelaySeconds",
        "ReceiveMessageWaitTimeSeconds", "MaximumMessageSize", "ContentBasedDeduplication", "RedrivePolicy", "MessageRetentionPeriod"];
    q.name = queueFromUrl(jsonStrRaw(b, "QueueUrl"));
    if (q.name.length == 0)
        return false;
    static ByteBuffer rb, key;
    key.clear();
    key.append(AT_PREFIX);
    key.append(q.name);
    const(char)[][2 + ASKED.length] a;
    a[0] = "hmget";
    a[1] = cast(const(char)[]) key.data;
    foreach (i, x; ASKED)
        a[2 + i] = x;
    exec(a[], rb);
    bool known;
    respEachAt(cast(const(char)[]) rb.data, (size_t i, scope const(char)[] v) {
        switch (i)
        {
        case 0: known = true; break;
        case 1: q.visibility = toSize(v); break;
        case 2: q.delay = toSize(v); break;
        case 3: q.wait = toSize(v); break;
        case 4: q.maxSize = toSize(v); break;
        case 5: q.byContent = v == "true"; break;
        case 6: q.redrive(v); break;
        case 7: q.retain = toSize(v); break;
        default: break;
        }
    });
    return known || queueExists(q.name); // (one from before there were attributes has none)
}

private struct Attribute
{
    string name;
    string dflt; // null: absent
    long lo = 0, hi = -1; // of a number
    bool flag; // "true" or "false"
}

/// What a client may set. In force here: the first five (MessageRetentionPeriod only where it was set),
/// ContentBasedDeduplication and RedrivePolicy; the others are kept and told back, no more.
private static immutable Attribute[] ATTRIBUTES = [
    Attribute("VisibilityTimeout", "30", 0, 43_200), Attribute("DelaySeconds", "0", 0, 900),
    Attribute("ReceiveMessageWaitTimeSeconds", "0", 0, 20),
    Attribute("MaximumMessageSize", "262144", 1024, SQS_MAX_BODY),
    Attribute("MessageRetentionPeriod", "345600", 60, 1_209_600),
    Attribute("ContentBasedDeduplication", null, 0, -1, true), Attribute("FifoQueue", null, 0, -1, true),
    Attribute("KmsDataKeyReusePeriodSeconds", null, 60, 86_400), Attribute("SqsManagedSseEnabled", null, 0, -1, true),
    Attribute("Policy"), Attribute("RedrivePolicy"), Attribute("RedriveAllowPolicy"), Attribute("KmsMasterKeyId"),
    Attribute("DeduplicationScope"), Attribute("FifoThroughputLimit"),
];

/// Take the request's Attributes into `args`, name and value in turn. False: one of them cannot be.
private bool attributesOf(const(AclUser)* who, scope const(char)[] b, scope const(char)[] name, ref const(char)[][] args, ref SqsErr err) @trusted
{
    bool good = true;
    void no(string type, string msg)
    {
        good = false;
        err = SqsErr(400, type, msg, true);
    }

    if (!jsonEachField(b, "Attributes", (scope const(char)[] n, scope const(char)[] v) {
            foreach (ref a; ATTRIBUTES)
                if (a.name == n)
                {
                    bool ok = !a.flag || v == "true" || v == "false";
                    if (a.hi >= 0)
                    {
                        ok = v.length > 0 && v.length < 10;
                        foreach (c; v)
                            ok = ok && c >= '0' && c <= '9';
                        ok = ok && toSize(v) >= a.lo && toSize(v) <= a.hi;
                    }
                    if (n == "FifoQueue" && (v == "true") != isFifo(name)
                        || n == "ContentBasedDeduplication" && v == "true" && !isFifo(name))
                        ok = false;
                    if (n == "RedrivePolicy" && v.length) // (empty: none any more)
                    {
                        Queue q;
                        ok = q.redrive(v) && isFifo(q.dead[0 .. q.deadLen]) == isFifo(name) && queueExists(q.dead[0 .. q.deadLen]);
                    }
                    if (n == "RedrivePolicy" && v.length && ok)
                    {
                        // it goes on without them: messages will be put into that queue too
                        Queue q;
                        if (q.redrive(v) && !aclMayDo(who, Does.put, q.dead[0 .. q.deadLen]))
                            return no("AccessDeniedException", "The user has no right to put messages into that queue.");
                    }
                    if (!ok)
                        return no("InvalidAttributeValue", "Invalid value for the parameter " ~ a.name ~ ".");
                    args ~= n;
                    args ~= v;
                    return;
                }
            no("InvalidAttributeName", "Unknown Attribute.");
        }) && good)
        no("InvalidAttributeValue", "Attributes must be an object of strings.");
    return good;
}

private void appendNowSecs(ref ByteBuffer o) @trusted nothrow
{
    import dreads.stream : nowMs;

    appendLong2(o, nowMs() / 1000);
}

private bool opCreateQueue(const(AclUser)* who, scope const(char)[] b, ref ByteBuffer o, ref SqsErr err) @trusted
{
    auto name = jsonStrRaw(b, "QueueName");
    if (name.length == 0 || !validName(name))
        return false;
    ByteBuffer key, now;
    key.append(AT_PREFIX);
    key.append(name);
    appendNowSecs(now);
    const(char)[][] args = ["hset", cast(const(char)[]) key.data];
    if (!attributesOf(who, b, name, args, err))
        return false;
    static ByteBuffer rb;
    const(char)[][3] a = ["sadd", Q_REGISTRY, name];
    exec(a[], rb);
    const(char)[][3] was = ["hget", cast(const(char)[]) key.data, "CreatedTimestamp"];
    exec(was[], rb);
    if (respBulk(cast(const(char)[]) rb.data) is null)
    {
        args ~= ["CreatedTimestamp", cast(const(char)[]) now.data, "LastModifiedTimestamp", cast(const(char)[]) now.data];
        exec(args, rb);
    }
    else
        for (size_t i = 2; i < args.length; i += 2)
        {
            // it is there already: that is well as long as it is the same
            const(char)[][3] has = ["hget", cast(const(char)[]) key.data, args[i]];
            exec(has[], rb);
            const(char)[] v = respBulk(cast(const(char)[]) rb.data);
            if (v is null)
                foreach (ref x; ATTRIBUTES)
                    if (x.name == args[i])
                        v = x.dflt !is null ? x.dflt : x.name == "FifoQueue" && isFifo(name) ? "true" : x.flag ? "false" : "";
            if (v != args[i + 1])
            {
                err = SqsErr(400, "QueueAlreadyExists",
                    "A queue already exists with the same name and a different value for an attribute.", true);
                return false;
            }
        }
    o.append(`{"QueueUrl":"`);
    appendQueueUrl(o, name);
    o.append(`"}`);
    return true;
}

private bool opSetQueueAttributes(const(AclUser)* who, scope const(char)[] b, ref ByteBuffer o, ref SqsErr err) @trusted
{
    Queue q;
    if (!openQueue(b, q))
        return false;
    ByteBuffer key, now;
    key.append(AT_PREFIX);
    key.append(q.name);
    appendNowSecs(now);
    const(char)[][] args = ["hset", cast(const(char)[]) key.data];
    if (!attributesOf(who, b, q.name, args, err))
        return false;
    args ~= ["LastModifiedTimestamp", cast(const(char)[]) now.data];
    static ByteBuffer rb;
    exec(args, rb);
    o.append("{}");
    return true;
}

private void inFlightKey(ref ByteBuffer key, scope const(char)[] name) @trusted nothrow
{
    key.append(IF_PREFIX);
    key.append(name);
}

/// The message of `j`'s ReceiptHandle is away for VisibilityTimeout seconds from now; 0: it is back.
private bool changeVisibility(ref const Queue q, scope const(char)[] j, ref SqsErr err) @trusted
{
    import dreads.stream : nowMs;

    auto handle = jsonStrRaw(j, "ReceiptHandle");
    immutable secs = jsonInt(j, "VisibilityTimeout", -1);
    if (secs < 0 || secs > 43_200)
    {
        err = SqsErr(400, "InvalidParameterValue",
            "The value for parameter VisibilityTimeout is invalid. Reason: Must be >= 0 and <= 43200.", true);
        return false;
    }
    bool gone()
    {
        err = SqsErr(400, "AWS.SimpleQueueService.MessageNotInflight", "The message referred to isn't in flight.", true);
        return false;
    }

    static ByteBuffer rb;
    ByteBuffer key, was, val;
    inFlightKey(key, q.name);
    const(char)[][3] get = ["hget", cast(const(char)[]) key.data, handle];
    exec(get[], rb);
    was.append(respBulk(cast(const(char)[]) rb.data));
    auto rec = cast(const(char)[]) was.data; // deadline, record
    while (rec.length && rec[0] != SEP)
        rec = rec[1 .. $];
    if (rec.length == 0)
        return gone();
    rec = rec[1 .. $];
    if (secs != 0)
    {
        appendLong2(val, nowMs() + secs * 1000);
        val.appendByte(SEP);
        val.append(rec);
        // (only if it is there still: it may have been deleted meanwhile)
        const(char)[][7] set = ["hsetex", cast(const(char)[]) key.data, "FXX", "FIELDS", "1", handle, cast(const(char)[]) val.data];
        exec(set[], rb);
        dueBy(q.name, IN_FLIGHT, nowMs() + secs * 1000);
        return respInt(cast(const(char)[]) rb.data) == 1 || gone();
    }
    comeBack(q.name, handle, rec);
    return true;
}

private bool opChangeMessageVisibility(scope const(char)[] b, ref ByteBuffer o, ref SqsErr err) @trusted
{
    Queue q;
    if (!openQueue(b, q) || !changeVisibility(q, b, err))
        return false;
    o.append("{}");
    return true;
}

/// A batch: `dg` for each of its Entries, which may append to what is said of it, or refuse it.
private bool eachEntry(scope const(char)[] b, ref ByteBuffer o,
    scope bool delegate(ref const Queue, scope const(char)[] entry, ref ByteBuffer more, ref SqsErr) dg) @trusted
{
    Queue q;
    if (!openQueue(b, q))
        return false;
    ByteBuffer failed;
    bool any;
    o.append(`{"Successful":[`);
    jsonEachEntry(b, "Entries", (scope const(char)[] entry) {
        auto id = jsonStrRaw(entry, "Id");
        ByteBuffer more;
        SqsErr err;
        bool ok;
        try
            ok = dg(q, entry, more, err);
        catch (Exception)
            err = SqsErr(500, "InternalError", "It failed.", true);
        if (ok)
        {
            if (any)
                o.append(",");
            any = true;
            o.append(`{"Id":"`);
            appendJsonStr(o, id);
            o.append(`"`);
            o.append(more.data);
            o.append("}");
            return;
        }
        if (failed.data.length)
            failed.append(",");
        failed.append(`{"Id":"`);
        appendJsonStr(failed, id);
        failed.append(err.code < 500 ? `","SenderFault":true,"Code":"` : `","SenderFault":false,"Code":"`);
        failed.append(err.type);
        failed.append(`","Message":"`);
        appendJsonStr(failed, err.msg);
        failed.append(`"}`);
    });
    o.append(`],"Failed":[`);
    o.append(failed.data);
    o.append(`]}`);
    return true;
}

private bool opGetQueueUrl(scope const(char)[] b, ref ByteBuffer o) @trusted
{
    auto name = jsonStrRaw(b, "QueueName");
    if (name.length == 0 || !queueExists(name))
        return false;
    o.append(`{"QueueUrl":"`);
    appendQueueUrl(o, name);
    o.append(`"}`);
    return true;
}

private bool opListQueues(const(AclUser)* who, scope const(char)[] b, ref ByteBuffer o) @trusted
{
    auto prefix = jsonStrRaw(b, "QueueNamePrefix");
    static ByteBuffer rb;
    const(char)[][2] a = ["smembers", Q_REGISTRY];
    exec(a[], rb);
    o.append(`{"QueueUrls":[`);
    bool first = true;
    respEachBulk(cast(const(char)[]) rb.data, (scope const(char)[] name) {
        if (prefix.length && !(name.length >= prefix.length && name[0 .. prefix.length] == prefix))
            return;
        if (!aclMayDo(who, Does.look, name))
            return;
        if (!first)
            o.append(",");
        first = false;
        o.append(`"`);
        appendQueueUrl(o, name);
        o.append(`"`);
    });
    o.append("]}");
    return true;
}

private bool opDeleteQueue(scope const(char)[] b, ref ByteBuffer o) @trusted
{
    auto name = queueFromUrl(jsonStrRaw(b, "QueueUrl"));
    if (name.length == 0)
        return false;
    static ByteBuffer rb, key;
    const(char)[][3] a1 = ["srem", Q_REGISTRY, name];
    exec(a1[], rb);
    key.clear();
    key.append(Q_PREFIX);
    key.append(name);
    const(char)[][2] a2 = ["del", cast(const(char)[]) key.data];
    exec(a2[], rb);
    key.clear();
    key.append(IF_PREFIX);
    key.append(name);
    const(char)[][2] a3 = ["del", cast(const(char)[]) key.data];
    exec(a3[], rb);
    foreach (pfx; [DD_PREFIX, GRP_PREFIX, DL_PREFIX, AT_PREFIX])
    {
        key.clear();
        key.append(pfx);
        key.append(name);
        const(char)[][2] ad = ["del", cast(const(char)[]) key.data];
        exec(ad[], rb);
    }
    key.clear();
    transitKey(key, name);
    const(char)[][2] at = ["del", cast(const(char)[]) key.data];
    exec(at[], rb);
    o.append("{}");
    return true;
}

private bool opGetQueueAttributes(scope const(char)[] b, ref ByteBuffer o) @trusted
{
    Queue q;
    if (!openQueue(b, q))
        return false;
    immutable every = findKey(b, "AttributeNames") < 0 || jsonArrayHas(b, "AttributeNames", "All");
    bool any;
    void put(scope const(char)[] n, scope const(char)[] v) nothrow // `v` as JSON has it
    {
        if (!every && !jsonArrayHas(b, "AttributeNames", n))
            return;
        o.append(any ? `,"` : `"`);
        any = true;
        o.append(n);
        o.append(`":"`);
        o.append(v);
        o.append(`"`);
    }

    static ByteBuffer rb;
    ByteBuffer key;
    o.append(`{"Attributes":{`);
    static immutable string[3][3] COUNTS = [["ApproximateNumberOfMessages", "llen", Q_PREFIX],
        ["ApproximateNumberOfMessagesNotVisible", "hlen", IF_PREFIX], ["ApproximateNumberOfMessagesDelayed", "hlen", DL_PREFIX]];
    foreach (ref c; COUNTS)
    {
        key.clear();
        key.append(c[2]);
        key.append(q.name);
        const(char)[][2] a = [c[1], cast(const(char)[]) key.data];
        exec(a[], rb);
        immutable n = respInt(cast(const(char)[]) rb.data);
        key.clear();
        appendLong2(key, n < 0 ? 0 : n);
        put(c[0], cast(const(char)[]) key.data);
    }
    key.clear();
    key.append("arn:aws:sqs:dreads:000000000000:");
    key.append(q.name);
    put("QueueArn", cast(const(char)[]) key.data);
    key.clear();
    key.append(AT_PREFIX);
    key.append(q.name);
    const(char)[][2] a = ["hgetall", cast(const(char)[]) key.data];
    exec(a[], rb);
    uint seen;
    respEachPair(cast(const(char)[]) rb.data, (scope const(char)[] n, scope const(char)[] v) {
        foreach (i, ref x; ATTRIBUTES)
            if (x.name == n)
                seen |= 1u << i;
        if (n != "FifoQueue")
            put(n, v);
    });
    foreach (i, ref x; ATTRIBUTES)
        if (x.name == "FifoQueue" && isFifo(q.name))
            put(x.name, "true");
        else if (!(seen >> i & 1) && x.dflt !is null)
            put(x.name, x.dflt);
        else if (!(seen >> i & 1) && x.name == "ContentBasedDeduplication" && isFifo(q.name))
            put(x.name, "false");
    o.append("}}");
    return true;
}

private bool opSendMessage(scope const(char)[] b, ref ByteBuffer o, ref SqsErr err) @trusted
{
    Queue q;
    Sent sent;
    if (!openQueue(b, q) || !sendFrom(q, b, sent, err))
        return false;
    o.append("{");
    sent.tell(o);
    o.append("}");
    return true;
}

/// What the sender is told.
private struct Sent
{
    char[32] mid = 0, md5 = 0, attrs = 0; // (attrs: all 0 without attributes)

    void tell(ref ByteBuffer o) nothrow @trusted
    {
        o.append(`"MessageId":"`);
        o.append(mid[]);
        o.append(`","MD5OfMessageBody":"`);
        o.append(md5[]);
        if (attrs[0])
        {
            o.append(`","MD5OfMessageAttributes":"`);
            o.append(attrs[]);
        }
        o.append(`"`);
    }
}

/// The attributes of a message, of the JSON object `all`, that are `wanted`: they are appended to `o`,
/// by name, as members of an object. `md5` is the digest a client compares: of each one the name, the
/// type and the value, with their lengths. False: one of them cannot be.
private bool messageAttributes(scope const(char)[] all, scope bool delegate(scope const(char)[]) nothrow @safe wanted,
    ref ByteBuffer o, ref char[32] md5) @trusted
{
    import std.algorithm.searching : startsWith;
    import std.base64 : Base64;

    static struct One
    {
        const(char)[] name, value;
    }

    One[10] some; // AWS has no more than 10
    size_t n;
    bool good = jsonMembers(all, (scope const(char)[] name, scope const(char)[] value) {
        if (!wanted(name))
            return true;
        if (n == some.length || name.length == 0 || name.length > 256 || value.length == 0 || value[0] != '{')
            return false;
        size_t at = n++;
        for (; at > 0 && some[at - 1].name > name; at--)
            some[at] = some[at - 1];
        some[at] = One(name, value);
        return true;
    });
    if (!good)
        return false;
    ByteBuffer sum;
    void part(scope const(char)[] x)
    {
        foreach_reverse (i; 0 .. 4)
            sum.appendByte(cast(char)(x.length >> (8 * i)));
        sum.append(x);
    }

    foreach (i, ref a; some[0 .. n])
    {
        o.append(i ? `,"` : `"`);
        o.append(a.name);
        o.append(`":`);
        appendDense(o, a.value);
        part(a.name);
        auto type = jsonStrRaw(a.value, "DataType");
        immutable binary = type.startsWith("Binary");
        if (!binary && !type.startsWith("String") && !type.startsWith("Number"))
            return false;
        part(type);
        sum.appendByte(binary ? '\2' : '\1');
        auto v = jsonStr(a.value, binary ? "BinaryValue" : "StringValue");
        if (v.length == 0)
            return false;
        if (binary)
            try
                v = cast(const(char)[]) Base64.decode(v);
            catch (Exception)
                return false;
        part(v);
    }
    md5Hex(sum.data, md5[]);
    return true;
}

/// Send the message that `j` has, a request or an entry of a batch.
private bool sendFrom(ref const Queue q, scope const(char)[] j, ref Sent sent, ref SqsErr err) @trusted
{
    import std.digest.sha : sha256Of, toHexString;

    // copy out of jsonStr's shared TLS ub: dedupSeen()/sendOne() park under
    // sharding and a sibling fiber would refill ub.
    ByteBuffer bodyBuf;
    bodyBuf.append(jsonStr(j, "MessageBody"));
    auto msgBody = cast(const(char)[]) bodyBuf.data;
    ByteBuffer attrs;
    if (auto all = jsonObject(j, "MessageAttributes"))
        if (all.length > 2)
        {
            bool good = messageAttributes(all, (scope const(char)[]) => true, attrs, sent.attrs);
            foreach (c; attrs.data)
                good = good && c >= ' '; // (JSON has none; one of them ends a field of the record)
            if (!good)
            {
                err = SqsErr(400, "InvalidParameterValue", "The message attributes are invalid.", true);
                return false;
            }
            if (attrs.data.length == 0)
                sent.attrs[] = 0;
        }
    if (msgBody.length + attrs.data.length > q.maxSize)
    {
        err = SqsErr(400, "InvalidMessageContents", "The message body exceeds the maximum allowed size.", true);
        return false;
    }
    if (!isFifo(q.name))
    {
        long delay = jsonInt(j, "DelaySeconds", q.delay);
        delay = delay < 0 ? 0 : delay > 900 ? 900 : delay; // AWS cap
        sendOne(q.name, msgBody, jsonStrRaw(j, "MessageGroupId"), delay, cast(const(char)[]) attrs.data, sent.mid, sent.md5);
        return true;
    }
    auto group = jsonStrRaw(j, "MessageGroupId");
    if (group.length == 0)
    {
        err = SqsErr(400, "MissingParameter", "The request must contain the parameter MessageGroupId.", true);
        return false;
    }
    // FIFO dedup: a repeat DeduplicationId within the window is a no-op that
    // returns the original MessageId (exactly-once). Stored in sqs.dd.<name>.
    const(char)[] dedup = jsonStrRaw(j, "MessageDeduplicationId");
    char[64] digest = void;
    if (dedup.length == 0 && q.byContent)
    {
        digest = toHexString(sha256Of(msgBody));
        dedup = digest[];
    }
    if (dedup.length && dedupSeen(q.name, dedup, sent.mid, sent.md5, msgBody))
        return true;
    sendOne(q.name, msgBody, group, 0, cast(const(char)[]) attrs.data, sent.mid, sent.md5); // (a delay would lose the order)
    if (dedup.length)
        dedupStore(q.name, dedup, sent.mid, sent.md5);
    return true;
}

private enum DEDUP_LEASE = "5000"; // ms to send in, for who has claimed

/// (FIFO) True: this DeduplicationId was used already, and the message it was is told. False: it is
/// ours, send. One that is being sent by another at this moment is waited for: with a look and then a
/// store both were sent.
private bool dedupSeen(scope const(char)[] name, scope const(char)[] dedup,
        ref char[32] mid, ref char[32] md5, scope const(char)[] body_) @trusted nothrow
{
    import dreads.stream : nowMs;

    static ByteBuffer rb;
    ByteBuffer key;
    key.append(DD_PREFIX);
    key.append(name);
    foreach (_; 0 .. 1000)
    {
        const(char)[][9] claim = ["hsetex", cast(const(char)[]) key.data, "FNX", "PX", DEDUP_LEASE, "FIELDS", "1", dedup, "0"];
        exec(claim[], rb);
        if (respInt(cast(const(char)[]) rb.data) != 0)
            return false; // (or it cannot be known)
        const(char)[][3] a = ["hget", cast(const(char)[]) key.data, dedup];
        exec(a[], rb);
        auto v = respBulk(cast(const(char)[]) rb.data);
        if (v is null)
            continue; // its time is just up
        if (v == "0")
        {
            try
                sleep(10.msecs);
            catch (Exception)
                return false;
            continue;
        }
        // value = expiryMs  msgid(32)  md5(32)
        const(char)[] fexp, fmid, fmd5, funused;
        splitRecord(v, fexp, fmid, fmd5, funused);
        if (nowMs() > toSize(fexp))
            return false; // (one that an older version stored, without a time to live)
        if (fmid.length == 32)
            mid[0 .. 32] = fmid[0 .. 32];
        else
            randHex(mid[], 16); // never echo uninitialized stack bytes on a malformed value
        if (fmd5.length == 32)
            md5[0 .. 32] = fmd5[0 .. 32];
        else
            md5Hex(cast(const(ubyte)[]) body_, md5[]);
        return true;
    }
    return false;
}

private void dedupStore(scope const(char)[] name, scope const(char)[] dedup,
        ref char[32] mid, ref char[32] md5) @trusted nothrow
{
    import dreads.stream : nowMs;

    static ByteBuffer rb, key, val, ttl;
    key.clear();
    key.append(DD_PREFIX);
    key.append(name);
    val.clear();
    appendLong2(val, nowMs() + DEDUP_WINDOW_MS);
    val.appendByte(SEP);
    val.append(mid[]);
    val.appendByte(SEP);
    val.append(md5[]);
    ttl.clear();
    appendLong2(ttl, DEDUP_WINDOW_MS);
    const(char)[][8] a = ["hsetex", cast(const(char)[]) key.data, "PX", cast(const(char)[]) ttl.data, "FIELDS", "1", dedup,
        cast(const(char)[]) val.data];
    exec(a[], rb);
}

/// With WaitTimeSeconds an empty queue is waited for: what comes in wakes it (see dreads.amqpdry).
/// `gone`: the client has hung up; a message taken for it would be away until its time is up.
private bool opReceiveMessage(scope const(char)[] b, ref ByteBuffer o, ref SqsErr err, scope bool delegate() gone) @trusted
{
    import core.time : MonoTime;
    import dreads.amqpdry : Dry;

    Queue q;
    if (!openQueue(b, q))
        return false;
    auto name = q.name;
    long maxN = jsonInt(b, "MaxNumberOfMessages", 1);
    if (maxN < 1)
        maxN = 1;
    if (maxN > 10)
        maxN = 10; // AWS cap
    long visTimeout = jsonInt(b, "VisibilityTimeout", q.visibility);
    if (visTimeout < 0)
        visTimeout = 0;
    if (visTimeout > 43200)
        visTimeout = 43200; // AWS max (12h); also prevents *1000 long overflow
    immutable patience = jsonInt(b, "WaitTimeSeconds", q.wait);
    if (patience < 0 || patience > 20)
    {
        err = SqsErr(400, "InvalidParameterValue",
            "The value for parameter WaitTimeSeconds is invalid. Reason: Must be >= 0 and <= 20, if provided.", true);
        return false;
    }

    o.append(`{"Messages":[`);
    if (takeMessages(q, b, maxN, visTimeout, o) == 0 && patience > 0)
    {
        immutable until = MonoTime.currTime + patience.seconds;
        ByteBuffer key;
        key.append(Q_PREFIX);
        key.append(name);
        auto dry = new Dry([(cast(const(char)[]) key.data).idup]);
        scope (exit)
            dry.end();
        // Not only when it is told: a notice may be lost.
        bool taken; // a FIFO queue has something, but of groups that are not free (see unlockGroup)
        bool told()
        {
            stepOut(); // (who mends does not wait for this)
            scope (exit)
                stepIn();
            return dry.wait(gConfig.sqsDb, taken) || dry.poked;
        }

        for (uint ticks = 1; MonoTime.currTime < until && !gone(); ticks++)
        {
            immutable came = told();
            if ((came || ticks % 4 == 0) && !gone() && takeMessages(q, b, maxN, visTimeout, o))
                break;
            taken = taken || came;
        }
    }
    o.append("]}");
    return true;
}

private bool tooOld(ref const Meta m, long retain, long now) @safe @nogc nothrow
{
    return retain > 0 && m.sent > 0 && now - m.sent > retain * 1000;
}

private void appendRecord(ref ByteBuffer o, scope const(char)[] mid, Meta meta, scope const(char)[] group,
    scope const(char)[] body_) @trusted nothrow
{
    o.append(mid);
    o.appendByte(SEP);
    appendMeta(o, meta);
    o.appendByte(SEP);
    o.append(group);
    o.appendByte(SEP);
    o.append(body_);
}

/// What the request `b` asks to be told of a message besides its body.
private void tellMore(scope const(char)[] b, ref const Meta meta, scope const(char)[] group, ref ByteBuffer o) @trusted
{
    if (findKey(b, "AttributeNames") >= 0 || findKey(b, "MessageSystemAttributeNames") >= 0)
        tellSystem(b, meta, group, o);
    if (meta.attrs.length == 0 || findKey(b, "MessageAttributeNames") < 0)
        return;
    ByteBuffer all, some;
    char[32] md5 = void;
    all.append("{");
    all.append(meta.attrs);
    all.append("}");
    // (a name, all that begin so, or all)
    if (!messageAttributes(cast(const(char)[]) all.data, (scope const(char)[] n) => jsonArrayAny(b, "MessageAttributeNames",
            (scope const(char)[] x) => x == "All" || x == n || (x.length >= 2 && x[$ - 2 .. $] == ".*"
            && n.length >= x.length - 2 && n[0 .. x.length - 2] == x[0 .. $ - 2])), some, md5) || some.data.length == 0)
        return;
    o.append(`,"MD5OfMessageAttributes":"`);
    o.append(md5[]);
    o.append(`","MessageAttributes":{`);
    o.append(some.data);
    o.append("}");
}

private void tellSystem(scope const(char)[] b, ref const Meta meta, scope const(char)[] group, ref ByteBuffer o) @trusted
{
    bool any;
    void put(string n, scope const(char)[] v)
    {
        bool asked;
        foreach (list; ["AttributeNames", "MessageSystemAttributeNames"].staticArray)
            asked = asked || jsonArrayHas(b, list, "All") || jsonArrayHas(b, list, n);
        if (!asked)
            return;
        o.append(any ? `,"` : `,"Attributes":{"`);
        any = true;
        o.append(n);
        o.append(`":"`);
        o.append(v);
        o.append(`"`);
    }

    void number(string n, long v)
    {
        ByteBuffer x;
        appendLong2(x, v);
        put(n, cast(const(char)[]) x.data);
    }

    number("ApproximateReceiveCount", meta.count);
    number("ApproximateFirstReceiveTimestamp", meta.first);
    if (meta.sent)
        number("SentTimestamp", meta.sent);
    if (group.length)
        put("MessageGroupId", group);
    if (any)
        o.append("}");
}

/// Append up to `maxN` messages, each in flight for `visTimeout` seconds from now. How many.
private long takeMessages(ref const Queue q, scope const(char)[] b, long maxN, long visTimeout, ref ByteBuffer o) @trusted
{
    import dreads.stream : nowMs;

    auto name = q.name;
    long taken;
    static ByteBuffer rb, val;
    // per-call (NOT static): these are re-read to build exec args across many
    // hops/parks; a sibling opReceiveMessage would clobber a shared TLS static
    // during a park -> operations against the wrong queue.
    ByteBuffer qkey, ifkey, grpkey;
    qkey.clear();
    qkey.append(Q_PREFIX);
    qkey.append(name);
    ifkey.clear();
    ifkey.append(IF_PREFIX);
    ifkey.append(name);
    grpkey.clear();
    grpkey.append(GRP_PREFIX);
    grpkey.append(name);
    immutable fifo = isFifo(name);
    // The queue and what is in flight are on different shards. Were a message taken from the one and
    // put into the other, a kill -9 could leave a log with the first and none with the second; with raft
    // the leader could go between the two. So it goes through a list on the queue's shard; see mendQueue.
    immutable transit = !fifo && (gSqsTerm !is null || gManyLogs !is null && gManyLogs());
    ByteBuffer tkey;
    if (transit)
        transitKey(tkey, name);

    // FIFO delivery snapshots the queue once (LRANGE) and picks messages in
    // order, skipping any whose group is locked (has an in-flight message) or
    // already taken in THIS batch — so groups run in parallel but each group is
    // strictly ordered. A picked record is removed with LREM (records are
    // unique by msgid, so it matches exactly one). Standard queues just LPOP.
    static ByteBuffer snap;
    // Own the snapshot per-call: the scan loop below holds slices into it ACROSS
    // exec() parks (sismember/lrem/sadd). A sibling opReceiveMessage would refill
    // the shared static `snap`/`recs` during a park -> cross-queue disclosure.
    ByteBuffer snapCopy;
    size_t scanPos = 0;
    // parse the LRANGE reply lazily via an index cursor over its bulk items
    const(char)[][1024] recs; // per-call: slices point into snapCopy, not a shared static
    const(char)[][1024] groups; // theirs
    bool[1024] passed; // nothing more of its group in this look
    size_t nrecs = 0;

    // A group that was taken when we came to its first message may be free when we come to the next, which
    // is not its first.
    void pass(size_t at)
    {
        foreach (i; at .. nrecs)
            if (groups[i] == groups[at])
                passed[i] = true;
    }

    void look()
    {
        const(char)[][4] lr = ["lrange", cast(const(char)[]) qkey.data, "0", "1023"];
        exec(lr[], snap);
        snapCopy.clear();
        snapCopy.append(snap.data); // copy before any further (parking) exec
        nrecs = scanPos = 0;
        respEachBulk(cast(const(char)[]) snapCopy.data, (scope const(char)[] r) {
            if (nrecs == recs.length)
                return;
            const(char)[] m, d, x;
            splitRecord(r, m, d, groups[nrecs], x);
            passed[nrecs] = false;
            recs[nrecs++] = r;
        });
    }

    // We have looked at the queue before we had the group. `rec` may be gone since (received and deleted),
    // or one may have come back, and it goes before the others of its group: it is at the front then, and
    // none that we know, for it is not as it was: it was received once more.
    enum Now
    {
        there,
        gone,
        changed
    }

    Now now(scope const(char)[] rec)
    {
        const(char)[][3] first = ["lindex", cast(const(char)[]) qkey.data, "0"];
        exec(first[], rb);
        auto x = respBulk(cast(const(char)[]) rb.data);
        if (x is null)
            return Now.gone;
        if (x == rec)
            return Now.there;
        bool known;
        foreach (y; recs[0 .. nrecs])
            known = known || x == y;
        if (!known)
            return Now.changed;
        const(char)[][3] pos = ["lpos", cast(const(char)[]) qkey.data, rec];
        exec(pos[], rb);
        return respInt(cast(const(char)[]) rb.data) >= 0 ? Now.there : Now.gone;
    }

    bool removed(scope const(char)[] rec) // from the queue, or from the way; false: it was not there
    {
        settled();
        const(char)[][4] lrem = ["lrem", cast(const(char)[])(transit ? tkey : qkey).data, "1", rec];
        exec(lrem[], rb);
        return respInt(cast(const(char)[]) rb.data) == 1;
    }

    int looks;
    if (fifo)
        look();
    while (taken < maxN)
    {
        const(char)[] rec;
        if (fifo)
        {
            // find the next deliverable record from scanPos
            rec = null;
            for (; scanPos < nrecs; scanPos++)
            {
                if (passed[scanPos])
                    continue;
                if (gSqsTerm !is null) // (each write is an entry in the log of all: none for nothing)
                {
                    const(char)[][3] has = ["sismember", cast(const(char)[]) grpkey.data, groups[scanPos]];
                    exec(has[], rb);
                    if (respInt(cast(const(char)[]) rb.data) == 1)
                    {
                        pass(scanPos);
                        continue;
                    }
                }
                // Who adds the group has it, until the message is deleted or comes back.
                const(char)[][3] sadd = ["sadd", cast(const(char)[]) grpkey.data, groups[scanPos]];
                exec(sadd[], rb);
                if (respInt(cast(const(char)[]) rb.data) != 1)
                {
                    pass(scanPos);
                    continue;
                }
                immutable is_ = now(recs[scanPos]);
                if (is_ != Now.there)
                    unlockGroup(name, recs[scanPos]);
                if (is_ == Now.gone)
                    continue;
                if (is_ == Now.changed)
                {
                    if (++looks > 20)
                        return taken;
                    look();
                    scanPos--; // (from the first)
                    continue;
                }
                rec = recs[scanPos];
                scanPos++;
                break;
            }
            if (rec is null)
                break; // nothing deliverable
        }
        else
        {
            const(char)[][5] pop = ["lpop", cast(const(char)[]) qkey.data, cast(const(char)[]) tkey.data, "LEFT", "RIGHT"];
            if (transit)
                pop[0] = "lmove";
            exec(pop[0 .. transit ? 5 : 2], rb);
            rec = respBulk(cast(const(char)[]) rb.data);
            if (rec is null)
                break; // queue empty
        }
        // copy the record out of the shared TLS rb/snap: the hset below reuses
        // rb and (under sharding) parks — a sibling fiber refills it, so the
        // response slices must not point into a shared static.
        ByteBuffer recCopy;
        recCopy.append(rec);
        rec = cast(const(char)[]) recCopy.data;
        const(char)[] mid, md5, group, body_;
        splitRecord(rec, mid, md5, group, body_);
        auto meta = metaOf(md5);
        if (tooOld(meta, q.retain, nowMs()))
        {
            if (fifo || transit)
                removed(rec);
            unlockGroup(name, rec);
            continue;
        }
        if (q.most > 0 && meta.count >= q.most && queueExists(q.dead[0 .. q.deadLen]))
        {
            // received often enough: to the dead-letter queue, where it begins again
            ByteBuffer dkey;
            dkey.append(Q_PREFIX);
            dkey.append(q.dead[0 .. q.deadLen]);
            val.clear();
            appendRecord(val, mid, Meta(meta.md5, meta.sent, 0, 0, meta.attrs), group, body_);
            const(char)[][3] push = ["rpush", cast(const(char)[]) dkey.data, cast(const(char)[]) val.data];
            exec(push[], rb);
            if (fifo || transit)
                removed(rec); // (last, so that it is never nowhere)
            unlockGroup(name, rec);
            continue;
        }
        tSqsGot++;
        if (auto f = tSqsFlows.of(name))
            f.went++;
        meta.count++;
        if (meta.first == 0)
            meta.first = nowMs();
        // move to in-flight with a fresh receipt handle + visibility deadline
        char[48] handle = void;
        randHex(handle[], 24);
        immutable deadline = nowMs() + visTimeout * 1000;
        val.clear();
        appendLong2(val, deadline);
        val.appendByte(SEP);
        appendRecord(val, mid, meta, group, body_);
        const(char)[][4] hset = ["hset", cast(const(char)[]) ifkey.data,
            cast(const(char)[]) handle[], cast(const(char)[]) val.data];
        exec(hset[], rb);
        dueBy(name, IN_FLIGHT, deadline);
        if ((fifo || transit) && !removed(rec)) // (last, so that it is never nowhere)
        {
            // (the queue was purged, or mended: we led before, and lead again)
            const(char)[][3] not = ["hdel", cast(const(char)[]) ifkey.data, cast(const(char)[]) handle[]];
            exec(not[], rb);
            unlockGroup(name, rec);
            continue;
        }
        if (fifo)
            pass(scanPos - 1); // (one of a group at a time)
        if (taken++)
            o.append(",");
        o.append(`{"MessageId":"`);
        appendJsonStr(o, mid);
        o.append(`","ReceiptHandle":"`);
        o.append(handle[]);
        o.append(`","MD5OfBody":"`);
        o.append(meta.md5);
        o.append(`","Body":"`);
        appendJsonStr(o, body_);
        o.append(`"`);
        tellMore(b, meta, group, o);
        o.append("}");
    }
    return taken;
}

/// Delete the message of a receipt handle. Its group is free then, once: were it freed by each of two who
/// delete it, or before it is gone, the second would free what another has received meanwhile.
private void deleteMessage(scope const(char)[] name, ref ByteBuffer ifkey, scope const(char)[] handle) @trusted nothrow
{
    static ByteBuffer rb;
    ByteBuffer rec;
    if (isFifo(name))
    {
        const(char)[][3] hg = ["hget", cast(const(char)[]) ifkey.data, handle];
        exec(hg[], rb);
        rec.append(respBulk(cast(const(char)[]) rb.data));
    }
    const(char)[][3] a = ["hdel", cast(const(char)[]) ifkey.data, handle];
    exec(a[], rb);
    if (rec.data.length && respInt(cast(const(char)[]) rb.data) == 1)
        foreach (i, c; cast(const(char)[]) rec.data)
            if (c == SEP) // deadline, record
                return unlockGroup(name, (cast(const(char)[]) rec.data)[i + 1 .. $]);
}

// The group of this record is free: its next message can be received.
private void unlockGroup(scope const(char)[] name, scope const(char)[] rec) @trusted nothrow
{
    if (!isFifo(name))
        return;
    static ByteBuffer rb, grpkey;
    const(char)[] mid2, md52, group2, body2;
    splitRecord(rec, mid2, md52, group2, body2);
    grpkey.clear();
    grpkey.append(GRP_PREFIX);
    grpkey.append(name);
    const(char)[][3] sr = ["srem", cast(const(char)[]) grpkey.data, group2];
    exec(sr[], rb);
    import dreads.amqpdry : wakeAll;

    ByteBuffer key; // who waits for one of this group
    key.append(Q_PREFIX);
    key.append(name);
    wakeAll(cast(const(char)[]) key.data);
}

private bool opDeleteMessage(scope const(char)[] b, ref ByteBuffer o) @trusted
{
    auto name = queueFromUrl(jsonStrRaw(b, "QueueUrl"));
    auto handle = jsonStrRaw(b, "ReceiptHandle");
    if (name.length == 0 || handle.length == 0)
        return false;
    static ByteBuffer rb;
    // ifkey is per-call (NOT static): it is re-read to build the HDEL arg AFTER
    // deleteMessage's exec hop parks; a sibling opDeleteMessage would clobber a
    // shared static -> HDEL against the wrong queue (delete silently no-ops).
    ByteBuffer ifkey;
    ifkey.clear();
    ifkey.append(IF_PREFIX);
    ifkey.append(name);
    deleteMessage(name, ifkey, handle);
    o.append("{}");
    return true;
}

private bool opDeleteMessageBatch(scope const(char)[] b, ref ByteBuffer o) @trusted
{
    auto name = queueFromUrl(jsonStrRaw(b, "QueueUrl"));
    if (name.length == 0)
        return false;
    static ByteBuffer rb;
    // ifkey is per-call (NOT static): each entry re-reads it to build the HDEL
    // arg AFTER earlier entries' exec hops park; a sibling batch
    // would clobber a shared static -> an entry's HDEL hits the wrong queue.
    ByteBuffer ifkey;
    ifkey.clear();
    ifkey.append(IF_PREFIX);
    ifkey.append(name);
    o.append(`{"Successful":[`);
    bool first = true;
    jsonEachEntry(b, "Entries", (scope const(char)[] entry) {
        auto id = jsonStrRaw(entry, "Id");
        auto handle = jsonStrRaw(entry, "ReceiptHandle");
        if (handle.length)
        {
            deleteMessage(name, ifkey, handle);
        }
        if (!first)
            o.append(",");
        first = false;
        o.append(`{"Id":"`);
        appendJsonStr(o, id);
        o.append(`"}`);
    });
    o.append(`],"Failed":[]}`);
    return true;
}

private bool opPurgeQueue(scope const(char)[] b, ref ByteBuffer o) @trusted
{
    auto name = queueFromUrl(jsonStrRaw(b, "QueueUrl"));
    if (name.length == 0)
        return false;
    static ByteBuffer rb, key;
    key.clear();
    key.append(Q_PREFIX);
    key.append(name);
    const(char)[][2] a = ["del", cast(const(char)[]) key.data];
    exec(a[], rb);
    key.clear();
    key.append(IF_PREFIX);
    key.append(name);
    const(char)[][2] a2 = ["del", cast(const(char)[]) key.data];
    exec(a2[], rb);
    // also drop FIFO group locks, the dedup window and delayed messages, else a
    // purged group stays locked forever (mirror opDeleteQueue's key list).
    foreach (pfx; [DD_PREFIX, GRP_PREFIX, DL_PREFIX])
    {
        key.clear();
        key.append(pfx);
        key.append(name);
        const(char)[][2] ad = ["del", cast(const(char)[]) key.data];
        exec(ad[], rb);
    }
    key.clear();
    transitKey(key, name);
    const(char)[][2] at = ["del", cast(const(char)[]) key.data];
    exec(at[], rb);
    o.append("{}");
    return true;
}

// One send: build the record msgid\x1fmd5\x1fgroup\x1fbody. delaySeconds == 0
// RPUSHes to the queue now; > 0 parks it in the delayed hash (sqs.dl.<name>,
// field = a random id, value = visibleAtMs \x1f record) — the visibility sweep
// promotes it to the queue when the delay elapses.
private void sendOne(scope const(char)[] name, scope const(char)[] body_,
        scope const(char)[] group, long delaySeconds, scope const(char)[] attrs, ref char[32] midOut, ref char[32] md5Out) @trusted nothrow
{
    import dreads.stream : nowMs;

    tSqsSent++;
    if (auto f = tSqsFlows.of(name))
        f.came++;
    randHex(midOut[], 16);
    md5Hex(cast(const(ubyte)[]) body_, md5Out[]);
    static ByteBuffer rb, key, rec;
    rec.clear();
    rec.append(midOut[]);
    rec.appendByte(SEP);
    rec.append(md5Out[]);
    appendMeta(rec, Meta(null, nowMs(), 0, 0, attrs));
    rec.appendByte(SEP);
    rec.append(group);
    rec.appendByte(SEP);
    rec.append(body_);
    if (delaySeconds > 0)
    {
        key.clear();
        key.append(DL_PREFIX);
        key.append(name);
        char[48] did = void;
        randHex(did[], 24);
        static ByteBuffer dval;
        dval.clear();
        appendLong2(dval, nowMs() + delaySeconds * 1000);
        dval.appendByte(SEP);
        dval.append(rec.data);
        const(char)[][4] a = ["hset", cast(const(char)[]) key.data,
            cast(const(char)[]) did[], cast(const(char)[]) dval.data];
        exec(a[], rb);
        dueBy(name, DELAYED, nowMs() + delaySeconds * 1000);
        return;
    }
    key.clear();
    key.append(Q_PREFIX);
    key.append(name);
    const(char)[][3] a = ["rpush", cast(const(char)[]) key.data, cast(const(char)[]) rec.data];
    exec(a[], rb);
}

// ---------------------------------------------------------------------------
// Visibility sweep: what was in flight, or delayed, for long enough is in the queue again. Called by a timer
// of one shard, for all queues.
// ---------------------------------------------------------------------------

private enum uint IN_FLIGHT = 0, DELAYED = 1;
private enum uint DUES = 4096;

/// When something may be due in a queue, at the earliest; 0: unknown. The hashes themselves, with all that
/// is in flight, are read only then. Queues that share a place are looked at together.
private shared long[DUES] gDue;

private uint dueAt(scope const(char)[] name, uint kind) @nogc nothrow @safe
{
    uint h = 2_166_136_261 ^ kind;
    foreach (c; name)
        h = (h ^ c) * 16_777_619;
    return (h ^ h >> 15) % DUES;
}

/// To be told after it was written: who sweeps forgets the time first and reads then.
private void dueBy(scope const(char)[] name, uint kind, long ms) @nogc nothrow @trusted
{
    auto at = &gDue[dueAt(name, kind)];
    for (long was = atomicLoad(*at); ms < was;)
        if (cas(at, &was, ms))
            return;
}

/// A message is in its queue again, at the front. If it is not in flight any more (it was deleted meanwhile,
/// or another brought it back) that was one too many.
private void comeBack(scope const(char)[] name, scope const(char)[] handle, scope const(char)[] rec) nothrow @trusted
{
    static ByteBuffer rb;
    ByteBuffer qkey, ifkey;
    qkey.append(Q_PREFIX);
    qkey.append(name);
    ifkey.append(IF_PREFIX);
    ifkey.append(name);
    const(char)[][3] push = ["lpush", cast(const(char)[]) qkey.data, rec];
    exec(push[], rb);
    settled();
    const(char)[][3] del = ["hdel", cast(const(char)[]) ifkey.data, handle];
    exec(del[], rb);
    if (respInt(cast(const(char)[]) rb.data) == 1)
        return unlockGroup(name, rec);
    const(char)[][4] not = ["lrem", cast(const(char)[]) qkey.data, "1", rec];
    exec(not[], rb);
}

/// Go through what is in flight, or delayed, and call `dg` with what is due.
private void eachDue(scope const(char)[] name, uint kind, scope const(char)[] key, long now,
        scope void delegate(scope const(char)[] id, scope const(char)[] rec) nothrow dg) nothrow @trusted
{
    ByteBuffer all, rb;
    const(char)[][2] get = ["hgetall", key];
    exec(get[], all);
    auto d = cast(const(char)[]) all.data;
    if (d.length == 0 || d[0] != '*' && d[0] != '%')
        return dueBy(name, kind, now); // (an error: again in a second)
    long next = long.max;
    uint n;
    static long time(ref scope const(char)[] v) nothrow // `v`: time, record; the record is left
    {
        long t;
        while (v.length && v[0] != SEP)
        {
            t = t * 10 + (v[0] - '0');
            v = v[1 .. $];
        }
        if (v.length)
            v = v[1 .. $];
        return t;
    }

    respEachPair(d, (scope const(char)[] id, scope const(char)[] v) {
        immutable t = time(v);
        if (v.length == 0)
            return;
        if (t > now)
        {
            if (t < next)
                next = t;
            return;
        }
        // (with many it takes a while: it may be gone, or have more time)
        const(char)[][3] again = ["hget", key, id];
        exec(again[], rb);
        auto w = respBulk(cast(const(char)[]) rb.data);
        if (w is null || time(w) != t)
            return; // (who gave it more has told)
        dg(id, v);
        if (++n % 32 == 0)
            try
                yield();
            catch (Exception)
            {
            }
    });
    dueBy(name, kind, next);
}

public void sqsVisibilitySweep() nothrow @trusted
{
    import dreads.stream : nowMs;

    static bool running; // (it yields: it may take longer than until the next one)
    static ulong term; // in which we looked last
    if (gSqsExec is null || running || !atomicLoad(gReady))
        return;
    running = true;
    scope (exit)
        running = false;
    stepIn();
    scope (exit)
        stepOut();
    immutable now = nowMs();
    immutable t = gSqsTerm is null ? 0 : gSqsTerm();
    static bool[DUES] look;
    static uint turn;
    immutable all = turn++ % 60 == 0 || t != term; // (another may have led meanwhile)
    foreach (i, ref l; look) // before the names are read: a queue made later tells its time later
    {
        l = all || atomicLoad(gDue[i]) <= now;
        if (l)
            atomicStore(gDue[i], long.max);
    }
    term = t;
    static ByteBuffer names;
    const(char)[][2] la = ["smembers", Q_REGISTRY];
    exec(la[], names);
    auto d = cast(const(char)[]) names.data;
    if (d.length == 0 || d[0] != '*' && d[0] != '~')
    {
        foreach (i, l; look)
            if (l)
                atomicStore(gDue[i], 0);
        return;
    }
    respEachBulk(d, (scope const(char)[] name) {
        ByteBuffer key, qkey, rb;
        if (look[dueAt(name, IN_FLIGHT)])
        {
            key.append(IF_PREFIX);
            key.append(name);
            eachDue(name, IN_FLIGHT, cast(const(char)[]) key.data, now,
                (scope const(char)[] handle, scope const(char)[] rec) { comeBack(name, handle, rec); });
        }
        throwOutOld(name, now);
        if (look[dueAt(name, DELAYED)])
        {
            key.clear();
            key.append(DL_PREFIX);
            key.append(name);
            qkey.append(Q_PREFIX);
            qkey.append(name);
            eachDue(name, DELAYED, cast(const(char)[]) key.data, now, (scope const(char)[] id, scope const(char)[] rec) {
                const(char)[][3] push = ["rpush", cast(const(char)[]) qkey.data, rec];
                exec(push[], rb);
                settled();
                const(char)[][3] del = ["hdel", cast(const(char)[]) key.data, id];
                exec(del[], rb);
            });
        }
    });
}

private void transitKey(ref ByteBuffer k, scope const(char)[] name) @trusted nothrow
{
    k.append(TK_PREFIX);
    k.append(name);
    k.append("}");
}

private shared bool gReady; // see sqsBegin
/// With raft (else null): the term in which this server leads, 0 if it does not.
public __gshared ulong function() nothrow gSqsTerm;
private shared ulong gMended; // the last term for which it was done
private shared bool gMending;
private shared int gAtIt; // operations that are under way

private void rest() nothrow @trusted
{
    try
        sleep(2.msecs);
    catch (Exception)
    {
    }
}

/// Around whatever goes in several steps. Who mends must not take for a leftover what is under way here:
/// a server may lead, lose that and lead again while an operation goes on.
private void stepIn() nothrow @trusted
{
    for (;;)
    {
        waitMended();
        if (gSqsTerm is null)
            return;
        atomicOp!"+="(gAtIt, 1);
        immutable t = gSqsTerm();
        if (!atomicLoad(gMending) && (t == 0 || t == atomicLoad(gMended)))
            return;
        atomicOp!"-="(gAtIt, 1);
        rest();
    }
}

private void stepOut() nothrow @trusted
{
    if (gSqsTerm !is null)
        atomicOp!"-="(gAtIt, 1);
}

/// Who leads puts right first what the leader before has left half done.
private void waitMended() nothrow @trusted
{
    while (!atomicLoad!(MemoryOrder.acq)(gReady))
        rest();
    if (gSqsTerm is null)
        return;
    for (;;)
    {
        immutable t = gSqsTerm();
        if (t == 0 || t == atomicLoad!(MemoryOrder.acq)(gMended))
            return; // (who does not lead is refused later)
        if (!cas(&gMending, false, true))
        {
            rest();
            continue;
        }
        scope (exit)
            atomicStore!(MemoryOrder.rel)(gMending, false);
        if (t == atomicLoad!(MemoryOrder.acq)(gMended))
            return;
        while (atomicLoad(gAtIt) > 0)
            rest();
        // (a write on each shard: what is read there after it has all that was before it in the log)
        ByteBuffer rb;
        ulong marked;
        foreach (i; 0 .. 4096)
        {
            import core.bitop : popcnt;
            import dreads.shard : gShardCount, shardOfSlot;
            import dreads.slots : keyToSlot;

            if (popcnt(marked) >= gShardCount && i > 0)
                break;
            char[8] k = "sqs.";
            foreach (j; 0 .. 4)
                k[4 + j] = cast(char)('a' + (i >> (4 * j) & 15));
            immutable bit = 1UL << (gShardCount > 1 ? shardOfSlot(keyToSlot(k[])) : 0);
            if (marked & bit)
                continue;
            marked |= bit;
            const(char)[][2] mark = ["del", k[]];
            exec(mark[], rb);
        }
        mendAll();
        if (gSqsTerm() == t)
            atomicStore!(MemoryOrder.rel)(gMended, t);
    }
}

/// Put right what a server that died has left, before anybody is served (`dispatch` waits for it): the
/// keys of a queue are on several shards, each with a log of its own, and one may lack its last lines.
/// `mend`: this server is the one that writes.
public void sqsBegin(bool mend) nothrow @trusted
{
    scope (exit)
        atomicStore(gReady, true);
    if (mend && gSqsExec !is null)
        mendAll();
}

private void mendAll() nothrow @trusted
{
    static ByteBuffer rb;
    ByteBuffer names;
    const(char)[][2] la = ["smembers", Q_REGISTRY];
    exec(la[], rb);
    names.append(rb.data);
    respEachBulk(cast(const(char)[]) names.data, (scope const(char)[] name) { mendQueue(name); });
}

private void mendQueue(scope const(char)[] name) nothrow @trusted
{
    import dreads.stream : nowMs;

    static ByteBuffer rb;
    ByteBuffer dk, gk, ik, qk, tk, ids, groups, away, there;
    static void key(ref ByteBuffer k, string prefix, scope const(char)[] name) nothrow
    {
        k.append(prefix);
        k.append(name);
    }

    static const(char)[] recordOf(return scope const(char)[] v) nothrow // of a message in flight
    {
        foreach (i, c; v)
            if (c == SEP)
                return v[i + 1 .. $];
        return null;
    }

    key(ik, IF_PREFIX, name);
    key(qk, Q_PREFIX, name);
    const(char)[][2] ia = ["hgetall", cast(const(char)[]) ik.data];
    exec(ia[], rb);
    away.append(rb.data);
    // on its way to be in flight: it is, or else nobody was told of it
    transitKey(tk, name);
    const(char)[][4] ta = ["lrange", cast(const(char)[]) tk.data, "0", "-1"];
    exec(ta[], rb);
    there.append(rb.data);
    respEachBulk(cast(const(char)[]) there.data, (scope const(char)[] r) {
        const(char)[] m, d, g, x;
        splitRecord(r, m, d, g, x);
        bool arrived;
        respEachPair(cast(const(char)[]) away.data, (scope const(char)[], scope const(char)[] v) {
            const(char)[] m2, d2, g2, x2;
            splitRecord(recordOf(v), m2, d2, g2, x2);
            arrived = arrived || m2 == m;
        });
        const(char)[][5] back = ["lmove", cast(const(char)[]) tk.data, cast(const(char)[]) qk.data, "LEFT", "LEFT"];
        if (arrived)
            back[0] = "lpop";
        exec(back[0 .. arrived ? 2 : 5], rb); // (it is the first)
    });
    there.clear();
    // In flight and in the queue: it was on its way from one to the other, and nobody was told of it. One
    // of them goes, or it would come back after the other was deleted. (Both ways are at the front.)
    if (away.data.length > 4)
    {
        const(char)[][4] qa = ["lrange", cast(const(char)[]) qk.data, "0", "2047"];
        exec(qa[], rb);
        there.append(rb.data);
        bool[const(char)[]] waiting;
        respEachBulk(cast(const(char)[]) there.data, (scope const(char)[] r) {
            const(char)[] m, d, g, x;
            splitRecord(r, m, d, g, x);
            try
                waiting[m] = true;
            catch (Exception)
            {
            }
        });
        respEachPair(cast(const(char)[]) away.data, (scope const(char)[] handle, scope const(char)[] v) {
            const(char)[] m, d, g, x;
            splitRecord(recordOf(v), m, d, g, x);
            if (m !in waiting)
                return;
            const(char)[][3] del = ["hdel", cast(const(char)[]) ik.data, handle];
            exec(del[], rb);
        });
        const(char)[][2] again = ["hgetall", cast(const(char)[]) ik.data];
        exec(again[], rb);
        away.clear();
        away.append(rb.data);
    }
    if (!isFifo(name))
        return;

    // a group that is taken, with no message in flight, would be taken for ever
    key(gk, GRP_PREFIX, name);
    const(char)[][2] ga = ["smembers", cast(const(char)[]) gk.data];
    exec(ga[], rb);
    groups.append(rb.data);
    respEachBulk(cast(const(char)[]) groups.data, (scope const(char)[] group) {
        bool held;
        respEachPair(cast(const(char)[]) away.data, (scope const(char)[], scope const(char)[] v) {
            const(char)[] m, d, g, x;
            splitRecord(recordOf(v), m, d, g, x);
            held = held || g == group;
        });
        if (held)
            return;
        const(char)[][3] free = ["srem", cast(const(char)[]) gk.data, group];
        exec(free[], rb);
    });
    // and one that is in flight is taken
    respEachPair(cast(const(char)[]) away.data, (scope const(char)[], scope const(char)[] v) {
        const(char)[] m, d, g, x;
        splitRecord(recordOf(v), m, d, g, x);
        const(char)[][3] take = ["sadd", cast(const(char)[]) gk.data, g];
        exec(take[], rb);
    });

    // ids that older versions stored have no time to live
    immutable now = nowMs();
    key(dk, DD_PREFIX, name);
    const(char)[][2] all = ["hgetall", cast(const(char)[]) dk.data];
    exec(all[], rb);
    ids.append(rb.data);
    respEachPair(cast(const(char)[]) ids.data, (scope const(char)[] id, scope const(char)[] v) {
        size_t n;
        while (n < v.length && v[n] != SEP)
            n++;
        if (n == v.length || toSize(v[0 .. n]) >= now)
            return;
        const(char)[][3] del = ["hdel", cast(const(char)[]) dk.data, id];
        exec(del[], rb);
    });
}

/// What is too old goes, from the front, where the oldest are (a receive passes over the others).
private void throwOutOld(scope const(char)[] name, long now) nothrow @trusted
{
    static ByteBuffer rb;
    ByteBuffer key, some;
    key.append(AT_PREFIX);
    key.append(name);
    const(char)[][3] ask = ["hget", cast(const(char)[]) key.data, "MessageRetentionPeriod"];
    exec(ask[], rb);
    immutable retain = cast(long) toSize(respBulk(cast(const(char)[]) rb.data));
    if (retain == 0)
        return;
    key.clear();
    key.append(Q_PREFIX);
    key.append(name);
    foreach (_; 0 .. 100) // (the rest in a second)
    {
        const(char)[][4] look = ["lrange", cast(const(char)[]) key.data, "0", "99"];
        exec(look[], rb);
        some.clear();
        some.append(rb.data);
        size_t old;
        bool young;
        respEachBulk(cast(const(char)[]) some.data, (scope const(char)[] rec) {
            const(char)[] m, d, g, x;
            splitRecord(rec, m, d, g, x);
            auto meta = metaOf(d);
            young = young || !tooOld(meta, retain, now);
            if (young)
                return;
            old++;
            const(char)[][4] go = ["lrem", cast(const(char)[]) key.data, "1", rec];
            exec(go[], rb);
        });
        if (old < 100)
            return;
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

private void exec(scope const(char)[][] args, ref ByteBuffer reply) @trusted nothrow
{
    if (gSqsExec !is null)
        gSqsExec(args, reply);
    else
        reply.clear();
}

private bool queueExists(scope const(char)[] name) @trusted nothrow
{
    static ByteBuffer rb;
    const(char)[][3] a = ["sismember", Q_REGISTRY, name];
    exec(a[], rb);
    return respInt(cast(const(char)[]) rb.data) == 1;
}

private void appendQueueUrl(ref ByteBuffer o, scope const(char)[] name) @trusted nothrow
{
    o.append("http://");
    o.append(gConfig.sqsBind.length ? gConfig.sqsBind : "127.0.0.1");
    o.append(":");
    appendLong(o, gConfig.sqsPort);
    o.append("/000000000000/");
    appendJsonStr(o, name);
}

// The queue name is the last path segment of the URL.
private const(char)[] queueFromUrl(return scope const(char)[] url) @safe @nogc nothrow
{
    if (url.length == 0)
        return null;
    size_t slash = url.length;
    foreach_reverse (i; 0 .. url.length)
        if (url[i] == '/')
        {
            slash = i;
            break;
        }
    return slash < url.length ? url[slash + 1 .. $] : url;
}

private bool validName(scope const(char)[] n) @safe @nogc nothrow
{
    if (n.length == 0 || n.length > 80)
        return false;
    foreach (c; n)
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.'))
            return false;
    return true;
}

private bool isFifo(scope const(char)[] name) @safe @nogc nothrow
{
    return name.length > 5 && name[$ - 5 .. $] == ".fifo";
}

/// What a record has in the place of the MD5: that, when it was sent, how many times it was received and
/// when first, and the members of its attributes' object, with a '|' between them. (Records of before
/// have only the MD5.)
private struct Meta
{
    const(char)[] md5;
    long sent, count, first;
    const(char)[] attrs;
}

private void appendMeta(ref ByteBuffer o, Meta m) @trusted nothrow
{
    o.append(m.md5);
    foreach (x; [m.sent, m.count, m.first].staticArray)
    {
        o.append("|");
        appendLong2(o, x);
    }
    o.append("|");
    o.append(m.attrs);
}

private Meta metaOf(return scope const(char)[] f) @safe @nogc nothrow
{
    Meta m;
    const(char)[] next()
    {
        size_t i;
        while (i < f.length && f[i] != '|')
            i++;
        auto x = f[0 .. i];
        f = f[i < f.length ? i + 1 : i .. $];
        return x;
    }

    m.md5 = next();
    m.sent = toSize(next());
    m.count = toSize(next());
    m.first = toSize(next());
    m.attrs = f;
    return m;
}

// record = msgid  md5  group  body  (group is "" for standard queues)
private void splitRecord(return scope const(char)[] rec, out const(char)[] mid,
        out const(char)[] md5, out const(char)[] group, out const(char)[] body_) @trusted @nogc nothrow
{
    const(char)[][4] f;
    size_t nf, st;
    foreach (i; 0 .. rec.length)
        if (rec[i] == SEP && nf < 3)
        {
            f[nf++] = rec[st .. i];
            st = i + 1;
        }
    f[nf] = rec[st .. $];
    mid = f[0];
    md5 = f[1];
    group = f[2];
    body_ = f[3];
}

version (DreadsDashboard) /// A stored message, for the dashboard.
package void sqsRecordJson(scope const(char)[] rec, ref ByteBuffer o) nothrow @trusted
{
    import dreads.skinview : jsonBody, jsonField;

    const(char)[] mid, md5, group, body_;
    splitRecord(rec, mid, md5, group, body_);
    auto m = metaOf(md5);
    jsonField(o, "id", mid);
    jsonField(o, "at", m.sent);
    jsonField(o, "times", m.count);
    if (group.length)
        jsonField(o, "group", group);
    jsonBody(o, body_);
}

package Flows tSqsFlows;
package ulong tSqsSent, tSqsGot; // messages that came and went, through this thread

// --- tiny JSON field extraction (request bodies are small, flat-ish) --------

// Value of a top-level "key":"string" (returns the RAW, still-escaped slice —
// good enough for names/ids/handles which have no escapes; bodies are passed
// through unescaped on send and re-escaped on receive).
// Raw value slice into `j` (no unescaping, no shared buffer) — safe to hold
// across other extractions. For names/urls/handles/ids (no JSON escapes).
private const(char)[] jsonStrRaw(return scope const(char)[] j, scope const(char)[] key) @safe @nogc nothrow
{
    immutable at = findKey(j, key);
    if (at < 0)
        return null;
    size_t i = at;
    while (i < j.length && j[i] != ':')
        i++;
    i++;
    while (i < j.length && isBlank(j[i]))
        i++;
    if (i >= j.length || j[i] != '"')
        return null;
    i++;
    immutable start = i;
    while (i < j.length && j[i] != '"')
    {
        if (j[i] == '\\' && i + 1 < j.length)
            i++; // skip escaped char (raw slice keeps the backslash form)
        i++;
    }
    return j[start .. i];
}

private const(char)[] jsonStr(return scope const(char)[] j, scope const(char)[] key) @safe @nogc nothrow
{
    immutable at = findKey(j, key);
    if (at < 0)
        return null;
    size_t i = at;
    // skip ws + colon
    while (i < j.length && j[i] != ':')
        i++;
    i++;
    while (i < j.length && isBlank(j[i]))
        i++;
    if (i >= j.length || j[i] != '"')
        return null;
    i++;
    immutable start = i;
    // find the closing quote, honoring backslash escapes (unescape into a TLS buf)
    static char[SQS_MAX_BODY + 4] ub; // (more than the most: then it is too long)
    size_t o = 0;
    while (i < j.length && j[i] != '"')
    {
        if (j[i] == '\\' && i + 1 < j.length)
        {
            i++;
            char c = j[i];
            char dec;
            switch (c)
            {
            case 'n': dec = '\n'; break;
            case 't': dec = '\t'; break;
            case 'r': dec = '\r'; break;
            case '"': dec = '"'; break;
            case '\\': dec = '\\'; break;
            case '/': dec = '/'; break;
            case 'b': dec = '\b'; break;
            case 'f': dec = '\f'; break;
            case 'u':
                // UTF-16: a character beyond the first 65536 takes two of them
                dchar cp = hex4(j, i + 1);
                i += 4;
                if (cp >= 0xD800 && cp < 0xDC00 && i + 6 < j.length && j[i + 1] == '\\' && j[i + 2] == 'u')
                {
                    immutable low = hex4(j, i + 3);
                    if (low >= 0xDC00 && low < 0xE000)
                    {
                        cp = 0x10000 + ((cp - 0xD800) << 10) + (low - 0xDC00);
                        i += 6;
                    }
                }
                if (cp >= 0xD800 && cp < 0xE000)
                    cp = 0xFFFD; // half of a pair
                char[4] u8 = void;
                foreach (x; u8[0 .. utf8Of(cp, u8)])
                    if (o < ub.length)
                        ub[o++] = x;
                i++;
                continue;
            default: dec = c; break;
            }
            if (o < ub.length)
                ub[o++] = dec;
            i++;
        }
        else
        {
            if (o < ub.length)
                ub[o++] = j[i];
            i++;
        }
    }
    return ub[0 .. o];
}

private long jsonInt(scope const(char)[] j, scope const(char)[] key, long dflt) @safe @nogc nothrow
{
    immutable at = findKey(j, key);
    if (at < 0)
        return dflt;
    size_t i = at;
    while (i < j.length && j[i] != ':')
        i++;
    i++;
    while (i < j.length && (isBlank(j[i]) || j[i] == '"'))
        i++;
    bool neg = false;
    if (i < j.length && j[i] == '-')
    {
        neg = true;
        i++;
    }
    if (i >= j.length || j[i] < '0' || j[i] > '9')
        return dflt;
    long v = 0;
    while (i < j.length && j[i] >= '0' && j[i] <= '9')
        v = v * 10 + (j[i++] - '0');
    return neg ? -v : v;
}

// Find `"key"` used as a field name at the TOP LEVEL of the given object (depth
// 1), returning the index just after its closing quote, or -1. Structure-aware:
// tracks brace/bracket depth and string state and requires a ':' after the name,
// so a key-looking substring inside an attacker-controlled value or a nested
// object (e.g. MessageAttributes) cannot spoof a real field.
// (Flat request bodies; nested Entries handled by jsonEachEntry, which passes
// each entry object as `j` so its fields are depth 1 there.)
private long findKey(scope const(char)[] j, scope const(char)[] key) @safe @nogc nothrow
{
    int depth = 0;
    bool inStr = false;
    size_t i = 0;
    while (i < j.length)
    {
        immutable char c = j[i];
        if (inStr)
        {
            if (c == '\\')
            {
                i += 2;
                continue;
            }
            if (c == '"')
                inStr = false;
            i++;
            continue;
        }
        if (c == '"')
        {
            if (depth == 1 && i + 1 + key.length < j.length
                    && j[i + 1 .. i + 1 + key.length] == key
                    && j[i + 1 + key.length] == '"')
            {
                immutable after = i + 1 + key.length + 1;
                size_t k = after;
                while (k < j.length && (j[k] == ' ' || j[k] == '\t'
                        || j[k] == '\n' || j[k] == '\r'))
                    k++;
                if (k < j.length && j[k] == ':')
                    return cast(long) after;
            }
            inStr = true;
            i++;
            continue;
        }
        if (c == '{' || c == '[')
            depth++;
        else if (c == '}' || c == ']')
            depth--;
        i++;
    }
    return -1;
}

// Iterate the objects of an "Entries":[ {...}, {...} ] array, calling dg with
// each object's raw slice (including braces). Shallow brace-matching.
private void jsonEachEntry(scope const(char)[] j, scope const(char)[] key,
        scope void delegate(scope const(char)[]) nothrow dg) @trusted nothrow
{
    immutable at = findKey(j, key);
    if (at < 0)
        return;
    size_t i = at;
    while (i < j.length && j[i] != '[')
        i++;
    if (i >= j.length)
        return;
    i++;
    while (i < j.length)
    {
        while (i < j.length && (j[i] == ' ' || j[i] == ',' || j[i] == '\n'
                || j[i] == '\t' || j[i] == '\r'))
            i++;
        if (i >= j.length || j[i] == ']')
            break;
        if (j[i] != '{')
            break;
        immutable start = i;
        int depth = 0;
        bool inStr = false;
        while (i < j.length)
        {
            char c = j[i];
            if (inStr)
            {
                if (c == '\\')
                {
                    if (i + 1 >= j.length)
                        break; // trailing backslash (unterminated): stop, don't overrun
                    i++;
                }
                else if (c == '"')
                    inStr = false;
            }
            else if (c == '"')
                inStr = true;
            else if (c == '{')
                depth++;
            else if (c == '}')
            {
                depth--;
                if (depth == 0)
                {
                    i++;
                    break;
                }
            }
            i++;
        }
        dg(j[start .. i > j.length ? j.length : i]); // clamp: never slice past end
    }
}

private dchar hex4(scope const(char)[] j, size_t at) @safe @nogc nothrow
{
    uint x;
    foreach (k; at .. at + 4)
        x = x << 4 | (k < j.length ? hexVal(j[k]) : 0);
    return x;
}

private size_t utf8Of(dchar c, ref char[4] o) @safe @nogc nothrow
{
    if (c < 0x80)
    {
        o[0] = cast(char) c;
        return 1;
    }
    immutable n = c < 0x800 ? 2 : c < 0x10000 ? 3 : 4;
    static immutable ubyte[5] LEAD = [0, 0, 0xC0, 0xE0, 0xF0];
    foreach_reverse (i; 1 .. n)
    {
        o[i] = cast(char)(0x80 | (c & 0x3F));
        c >>= 6;
    }
    o[0] = cast(char)(LEAD[n] | c);
    return n;
}

/// `dg` for each "name":"value" of the object `key`, both as JSON has them. False: it is none of strings.
private bool jsonEachField(scope const(char)[] j, scope const(char)[] key,
        scope void delegate(scope const(char)[], scope const(char)[]) dg) @trusted
{
    immutable at = findKey(j, key);
    if (at < 0)
        return true;
    size_t i = at;
    char next() // what is there but blanks
    {
        while (i < j.length && (j[i] == ' ' || j[i] == '\t' || j[i] == '\n' || j[i] == '\r' || j[i] == ',' || j[i] == ':'))
            i++;
        return i < j.length ? j[i] : '\0';
    }
    const(char)[] str()
    {
        if (next() != '"')
            return null;
        immutable start = ++i;
        while (i < j.length && j[i] != '"')
            i += j[i] == '\\' ? 2 : 1;
        return i < j.length ? j[start .. i++] : null;
    }

    if (next() != '{')
        return false;
    for (i++; next() != '}';)
    {
        auto n = str(), v = str();
        if (n is null || v is null)
            return false;
        dg(n, v);
    }
    return true;
}

/// The end of the value that begins at `i`.
private size_t valueEnd(scope const(char)[] j, size_t i) @safe @nogc nothrow
{
    int depth;
    for (; i < j.length; i++)
    {
        immutable c = j[i];
        if (c == '"')
        {
            for (i++; i < j.length && j[i] != '"'; i++)
                if (j[i] == '\\')
                    i++;
            if (depth == 0)
                return i < j.length ? i + 1 : j.length;
        }
        else if (c == '{' || c == '[')
            depth++;
        else if (c == '}' || c == ']')
        {
            if (depth <= 1)
                return depth ? i + 1 : i;
            depth--;
        }
        else if (depth == 0 && c == ',')
            return i;
    }
    return j.length;
}

/// The object `key`, with its braces; null: there is none.
private const(char)[] jsonObject(return scope const(char)[] j, scope const(char)[] key) @safe @nogc nothrow
{
    immutable at = findKey(j, key);
    if (at < 0)
        return null;
    size_t i = at;
    while (i < j.length && (j[i] == ':' || j[i] == ' ' || j[i] == '\t' || j[i] == '\n' || j[i] == '\r'))
        i++;
    return i < j.length && j[i] == '{' ? j[i .. valueEnd(j, i)] : null;
}

private bool isBlank(char c) @safe @nogc nothrow pure
{
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

/// The JSON `j` without the blanks that are in no string.
private void appendDense(ref ByteBuffer o, scope const(char)[] j) nothrow @trusted
{
    bool inside;
    size_t from;
    for (size_t i; i < j.length; i++)
        if (inside && j[i] == '\\')
            i++;
        else if (j[i] == '"')
            inside = !inside;
        else if (!inside && isBlank(j[i]))
        {
            o.append(j[from .. i]);
            from = i + 1;
        }
    o.append(j[from .. $]);
}

/// `dg` for each member of the object `j`, its name and its value as they are written, while it says
/// true. False: it did not, or that is no object.
private bool jsonMembers(scope const(char)[] j, scope bool delegate(scope const(char)[], scope const(char)[]) dg) @trusted
{
    size_t i = 1;
    bool skip(char c) // blanks and one `c`
    {
        bool had;
        for (; i < j.length; i++)
            if (j[i] == c && !had)
                had = true;
            else if (!isBlank(j[i]))
                break;
        return had;
    }

    if (j.length < 2 || j[0] != '{')
        return false;
    for (;;)
    {
        skip(',');
        if (i >= j.length)
            return false;
        if (j[i] == '}')
            return true;
        immutable a = i, b = valueEnd(j, i);
        if (j[a] != '"' || b < a + 2)
            return false;
        i = b;
        if (!skip(':'))
            return false;
        immutable c = i, d = valueEnd(j, i);
        if (d == c || !dg(j[a + 1 .. b - 1], j[c .. d]))
            return false;
        i = d;
    }
}

unittest // blanks wherever JSON takes them, and every way to be cut short, come to an end
{
    static string all(string j)
    {
        string r;
        immutable good = jsonMembers(j, (scope const(char)[] n, scope const(char)[] v) {
            r ~= n ~ "=" ~ v ~ ";";
            return r.length < 200;
        });
        return good ? r : "bad";
    }

    enum SPACED = "{ \"a\" : {\"b\": [1, 2]} ,\r\n\t\"c\"  :  \"d}\" }";
    assert(all(`{"a":1,"b":"x"}`) == `a=1;b="x";`);
    assert(all(SPACED) == `a={"b": [1, 2]};c="d}";`);
    assert(all("{}") == "" && all("{  }") == "" && all("") == "bad" && all(`{"a" 1}`) == "bad");
    foreach (i; 0 .. SPACED.length)
    {
        cast(void) all(SPACED[0 .. i]);
        foreach (x; ["", " ", ":", ",", "\"", "{", "}", "\\"])
            cast(void) all(SPACED[0 .. i] ~ x ~ SPACED[i + 1 .. $]);
    }
    ByteBuffer o;
    appendDense(o, SPACED);
    o.append("|");
    appendDense(o, `{"a \" b" : "x y"` ~ "\n}  ");
    assert(o.data == `{"a":{"b":[1,2]},"c":"d}"}|{"a \" b":"x y"}`);
    enum MANY = "{\n \"s\":\n\"v\", \"n\":\r\n 7 }";
    assert(jsonStr(MANY, "s") == "v" && jsonStrRaw(MANY, "s") == "v" && jsonInt(MANY, "n", 0) == 7);
}

/// Is `x` one of the strings of the array `key`?
private bool jsonArrayHas(scope const(char)[] j, scope const(char)[] key, scope const(char)[] x) @safe nothrow
{
    return jsonArrayAny(j, key, (scope const(char)[] y) => x == y);
}

/// ditto, one that `dg` takes?
private bool jsonArrayAny(scope const(char)[] j, scope const(char)[] key, scope bool delegate(scope const(char)[]) @safe nothrow dg) @safe nothrow
{
    immutable at = findKey(j, key);
    if (at < 0)
        return false;
    for (size_t i = at; i < j.length && j[i] != ']'; i++)
        if (j[i] == '"')
        {
            immutable start = ++i;
            while (i < j.length && j[i] != '"')
                i += j[i] == '\\' ? 2 : 1;
            if (i < j.length && dg(j[start .. i]))
                return true;
        }
    return false;
}

private int hexVal(char c) @safe @nogc nothrow
{
    if (c >= '0' && c <= '9')
        return c - '0';
    if (c >= 'a' && c <= 'f')
        return c - 'a' + 10;
    if (c >= 'A' && c <= 'F')
        return c - 'A' + 10;
    return 0;
}

// --- RESP reply parsing -----------------------------------------------------

private long respInt(scope const(char)[] d) @safe @nogc nothrow
{
    if (d.length < 2 || d[0] != ':')
        return -1;
    long v = 0;
    bool neg = d[1] == '-';
    foreach (c; d[neg ? 2 : 1 .. $])
    {
        if (c == '\r')
            break;
        if (c < '0' || c > '9')
            break;
        v = v * 10 + (c - '0');
    }
    return neg ? -v : v;
}

private const(char)[] respBulk(return scope const(char)[] d) @safe @nogc nothrow
{
    if (d.length < 4 || d[0] != '$')
        return null;
    if (d[1] == '-')
        return null; // nil
    size_t i = 1;
    long n = 0;
    while (i < d.length && d[i] != '\r')
        n = n * 10 + (d[i++] - '0');
    i += 2;
    if (n < 0 || i + n > d.length)
        return null;
    return d[i .. i + cast(size_t) n];
}

private void respEachBulk(scope const(char)[] d, scope void delegate(scope const(char)[]) nothrow dg) @trusted nothrow
{
    respEachAt(d, (size_t, scope const(char)[] s) => dg(s));
}

/// ditto, with which of them it is (a nil is passed over).
private void respEachAt(scope const(char)[] d, scope void delegate(size_t, scope const(char)[]) nothrow dg) @trusted nothrow
{
    if (d.length == 0 || d[0] != '*')
        return;
    size_t i = 1;
    long cnt = 0;
    while (i < d.length && d[i] != '\r')
        cnt = cnt * 10 + (d[i++] - '0');
    i += 2;
    foreach (which; 0 .. cnt)
    {
        if (i >= d.length || d[i] != '$')
            break;
        i++;
        long n = 0;
        bool nil = d[i] == '-';
        while (i < d.length && d[i] != '\r')
        {
            if (d[i] >= '0' && d[i] <= '9')
                n = n * 10 + (d[i] - '0');
            i++;
        }
        i += 2;
        if (nil)
            continue;
        if (i + n > d.length)
            break;
        dg(cast(size_t) which, d[i .. i + cast(size_t) n]);
        i += cast(size_t) n + 2;
    }
}

private void respEachPair(scope const(char)[] d,
        scope void delegate(scope const(char)[], scope const(char)[]) nothrow dg) @trusted nothrow
{
    // HGETALL reply: flat array of field,value,field,value...
    const(char)[] pend;
    bool have = false;
    respEachBulk(d, (scope const(char)[] s) {
        if (!have)
        {
            pend = s;
            have = true;
        }
        else
        {
            dg(pend, s);
            have = false;
        }
    });
}

// --- HTTP helpers -----------------------------------------------------------

private const(char)[] header(return scope const(char)[] req, scope const(char)[] nameLower) @safe @nogc nothrow
{
    size_t i = 0;
    while (i < req.length)
    {
        size_t ls = i, le = i;
        while (le < req.length && req[le] != '\r' && req[le] != '\n')
            le++;
        auto line = req[ls .. le];
        size_t colon = 0;
        while (colon < line.length && line[colon] != ':')
            colon++;
        if (colon < line.length && ciEq(line[0 .. colon], nameLower))
        {
            size_t vs = colon + 1;
            while (vs < line.length && (line[vs] == ' ' || line[vs] == '\t'))
                vs++;
            return line[vs .. $];
        }
        i = le;
        while (i < req.length && (req[i] == '\r' || req[i] == '\n'))
            i++;
        if (le == ls)
            break;
    }
    return null;
}

private size_t bodyStart(scope const(ubyte)[] b) @safe @nogc nothrow
{
    if (b.length < 4)
        return 0;
    foreach (i; 0 .. b.length - 3)
        if (b[i] == '\r' && b[i + 1] == '\n' && b[i + 2] == '\r' && b[i + 3] == '\n')
            return i + 4;
    return 0;
}

private size_t toSize(scope const(char)[] s) @safe @nogc nothrow
{
    size_t v = 0;
    foreach (c; s)
    {
        if (c < '0' || c > '9')
            break;
        immutable d = cast(size_t)(c - '0');
        if (v > (size_t.max - d) / 10)
            return size_t.max; // overflow: saturate so callers reject (not wrap small)
        v = v * 10 + d;
    }
    return v;
}

private bool ciEq(scope const(char)[] a, scope const(char)[] b) @safe @nogc nothrow
{
    if (a.length != b.length)
        return false;
    foreach (i; 0 .. a.length)
    {
        char x = a[i], y = b[i];
        if (x >= 'A' && x <= 'Z')
            x += 32;
        if (y >= 'A' && y <= 'Z')
            y += 32;
        if (x != y)
            return false;
    }
    return true;
}

/// In one write: the client waits for nothing else. False if it is gone.
private bool writeAnswer(TCPConnection conn, int code, string reason, scope const(char)[] json, bool last) @trusted
{
    import core.stdc.stdio : snprintf;

    char[192] hdr = void;
    immutable hn = snprintf(hdr.ptr, hdr.length,
        "HTTP/1.1 %d %s\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: %zu\r\n%s\r\n",
        code, reason.ptr, json.length, last ? "Connection: close\r\n".ptr : "".ptr);
    ByteBuffer o; // per-call: the write can yield
    o.append(hdr[0 .. hn]);
    o.append(json);
    try
        conn.write(o.data);
    catch (Exception)
        return false;
    return true;
}

private bool writeErr(TCPConnection conn, int code, scope const(char)[] type, scope const(char)[] msg, bool last) @trusted
{
    ByteBuffer body_;
    body_.append(`{"__type":"`);
    body_.append(type);
    body_.append(`","message":"`);
    body_.append(msg);
    body_.append(`"}`);
    return writeAnswer(conn, code, "Bad Request", cast(const(char)[]) body_.data, last);
}

private void appendLong(ref ByteBuffer o, long v) @trusted @nogc nothrow
{
    if (v < 0)
    {
        o.appendByte('-');
        v = -v;
    }
    char[20] t = void;
    size_t n;
    if (v == 0)
        t[n++] = '0';
    else
        while (v)
        {
            t[n++] = cast(char)('0' + v % 10);
            v /= 10;
        }
    char[20] r = void;
    foreach (i; 0 .. n)
        r[i] = t[n - 1 - i];
    o.append(r[0 .. n]);
}

private void appendLong2(ref ByteBuffer o, long v) @trusted @nogc nothrow
{
    appendLong(o, v);
}

private void appendJsonStr(ref ByteBuffer o, scope const(char)[] s) @trusted @nogc nothrow
{
    foreach (c; s)
    {
        if (c == '"' || c == '\\')
        {
            o.appendByte('\\');
            o.appendByte(c);
        }
        else if (c == '\n')
            o.append("\\n");
        else if (c == '\r')
            o.append("\\r");
        else if (c == '\t')
            o.append("\\t");
        else if (cast(ubyte) c < 0x20)
        {
            static immutable hx = "0123456789abcdef";
            o.append("\\u00");
            o.appendByte(hx[(c >> 4) & 0xF]);
            o.appendByte(hx[c & 0xF]);
        }
        else
            o.appendByte(c);
    }
}
