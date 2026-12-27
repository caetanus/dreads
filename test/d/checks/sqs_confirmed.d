/// What a server has answered to an SQS client is in its log: a kill -9 at once does not lose a
/// message that was sent, nor bring back one that was deleted. [MODE,...]
module checks.sqs_confirmed;

import lib;
import checks.sqs_conformance : Sqs;
import raw : spread;
import std.json;

private enum N = 200;
private enum ROUNDS = 3;

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable port = cast(ushort)(e.port + 20 * i), p = cast(ushort)(port + 10);
        auto s = new Server(e.bin, format("%s/sqsconf-%s", e.dir, mode), port, spread(mode) ~ ["--appendonly", "yes", "--sqs-port", p.to!string]);
        scope (exit) s.stop();
        s.start(true).up;
        string url;
        foreach (round; 1 .. ROUNDS + 1)
        {
            auto c = new Sqs(p, rep);
            url = c.create("told");
            foreach (k; 0 .. N)
                c.send(url, format("%d-%d", round, k));
            auto got = c.receive(url, 600); // (they are of the first round: the oldest)
            foreach (m; got)
                c.remove(url, m);
            rep.want("received", got.length, 10);
            s.stop();
            s.start().up;
            c = new Sqs(p, rep);
            auto a = c.ok("GetQueueAttributes", JSONValue(["QueueUrl": url]))["Attributes"];
            rep.want(format("killed %d times: there", round), a["ApproximateNumberOfMessages"].str, format("%d", (N - 10) * round));
            rep.want(format("killed %d times: in flight", round), a["ApproximateNumberOfMessagesNotVisible"].str, "0");
        }
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
