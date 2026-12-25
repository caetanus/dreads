#!/usr/bin/env python3
"""BIN DIR PORT. The other protocols under raft: what AMQP, Kafka and SQS confirmed must be
on the next leader when this one is killed amid the writes; without a majority nothing is
confirmed; a consumer of an empty queue does not write to the log; a follower serves none.
PORT..+2 (+100 raft, +10 AMQP, +20 MQTT, +30 Kafka, +40 SQS), 200 apart for 1 and 4 shards."""
import json, logging, os, signal, sys, threading, time, urllib.request
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])
try:
    import pika
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition
except ImportError as e:
    print("ok   skipped:", e)
    sys.exit(0)
logging.disable(logging.CRITICAL)


def amqp(p):
    c = pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", p + 10, socket_timeout=4, blocked_connection_timeout=4))
    ch = c.channel()
    ch.queue_declare("q", durable=True)
    return ch


def sqs(p, act, **b):
    r = urllib.request.Request("http://127.0.0.1:%d/" % (p + 40), json.dumps(b).encode(),
                               {"X-Amz-Target": "AmazonSQS." + act, "Content-Type": "application/x-amz-json-1.0"})
    return json.loads(urllib.request.urlopen(r, timeout=4).read() or b"{}")


def cluster(shards, base):
    ports, ps, bad = [base, base + 1, base + 2], {}, []
    dirs = {p: os.path.join(BASE, "rsk-%d" % p) for p in ports}
    done = {"amqp": set(), "kafka": set(), "sqs": set()}
    stop = []

    def put_amqp(p, tag):
        ch = amqp(p)
        ch.confirm_delivery()
        for i in range(10**9):
            if stop:
                return
            m = "%s%d" % (tag, i)
            ch.basic_publish("", "q", m.encode())
            done["amqp"].add(m)

    def put_kafka(p, tag):
        k = KafkaProducer(bootstrap_servers="127.0.0.1:%d" % (p + 30), acks="all", retries=0, request_timeout_ms=4000, max_block_ms=4000, linger_ms=0)
        for i in range(10**9):
            if stop:
                return
            ms = ["%s%d-%d" % (tag, i, j) for j in range(20)]
            for m, f in [(m, k.send("t", m.encode(), partition=0)) for m in ms]:
                f.get(4)
                done["kafka"].add(m)

    def put_sqs(p, tag):
        u = sqs(p, "CreateQueue", QueueName="s")["QueueUrl"]
        for i in range(10**9):
            if stop:
                return
            m = "%s%d" % (tag, i)
            if sqs(p, "SendMessage", QueueUrl=u, MessageBody=m).get("MessageId"):
                done["sqs"].add(m)

    def quiet(f, *a):
        try:
            f(*a)
        except Exception:
            pass

    def writers(p, tag):
        t = [threading.Thread(target=quiet, args=(f, p, "%s%d." % (tag, n)), daemon=True) for f in (put_amqp, put_kafka, put_sqs) for n in (0, 1)]
        [x.start() for x in t]
        return t

    try:
        for i, p in enumerate(ports):
            shutil.rmtree(dirs[p], ignore_errors=True)
            os.makedirs(dirs[p])
            peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
            ps[p] = subprocess.Popen([BIN, "--port", str(p), "--shards", shards, "--dir", dirs[p], "--raft-node-id", str(i + 1),
                "--raft-port", str(p + 100), "--raft-peers", peers, "--amqp-port", str(p + 10), "--mqtt-port", str(p + 20),
                "--kafka-port", str(p + 30), "--sqs-port", str(p + 40)], stdout=open(dirs[p] + "/log", "w"), stderr=subprocess.STDOUT)
        lead = leader(ports)
        # an idle consumer
        ch = amqp(lead)
        ch.basic_consume("q", lambda *a: None)
        time.sleep(.5)
        st = lambda: [x for x in C(lead)("RAFT", "STATUS") if x[:1] == b":"]
        before = st()
        ch.connection.process_data_events(1)
        if st() != before:
            bad.append("an idle consumer writes to the log: %r, then %r" % (before, st()))
        ch.connection.close()
        for n, f in (("amqp", amqp), ("sqs", lambda p: sqs(p, "ListQueues"))):
            try:
                f([p for p in ports if p != lead][0])
                bad.append("a follower serves " + n)
            except Exception:
                pass
        # without a majority
        t = writers(lead, "a")
        time.sleep(1.5)
        others = [p for p in ports if p != lead]
        [ps[p].send_signal(signal.SIGSTOP) for p in others]
        time.sleep(.3)
        n = {k: len(v) for k, v in done.items()}
        time.sleep(1)
        if {k: len(v) for k, v in done.items()} != n:
            bad.append("confirmed without a majority: %r, then %r" % (n, {k: len(v) for k, v in done.items()}))
        [ps[p].send_signal(signal.SIGCONT) for p in others]
        time.sleep(1)
        ps[lead].kill(), ps[lead].wait()
        [x.join(10) for x in t]
        first = {k: len(v) for k, v in done.items()}
        lead = leader(others)
        t = writers(lead, "b")  # the next leader takes writes at once
        time.sleep(1)
        stop.append(1)
        [x.join(10) for x in t]
        # what is there
        got = {"amqp": set(), "kafka": set(), "sqs": set()}
        ch = amqp(lead)
        ch.basic_qos(prefetch_count=500)
        for m, _, b in ch.consume("q", inactivity_timeout=1):
            if m is None:
                break
            got["amqp"].add(b.decode())
            ch.basic_ack(m.delivery_tag)
        ch.cancel()
        left = ch.queue_declare("q", durable=True).method.message_count
        if left:
            bad.append("%d messages left after all were taken" % left)
        k = KafkaConsumer(bootstrap_servers="127.0.0.1:%d" % (lead + 30), consumer_timeout_ms=1500, auto_offset_reset="earliest")
        k.assign([TopicPartition("t", 0)])
        got["kafka"] = {r.value.decode() for r in k}
        u = sqs(lead, "GetQueueUrl", QueueName="s")["QueueUrl"]
        while True:
            r = sqs(lead, "ReceiveMessage", QueueUrl=u, MaxNumberOfMessages=10, VisibilityTimeout=600).get("Messages")
            if not r:
                break
            got["sqs"] |= {x["Body"] for x in r}
        for n in done:
            lost = done[n] - got[n]
            if lost or first[n] < 20 or len(done[n]) <= first[n]:
                bad.append("%s: %d confirmed (%d by the first leader), %d of them gone: %s" % (n, len(done[n]), first[n], len(lost), sorted(lost)[:3]))
        print("     %s shards, confirmed: %s" % (shards, {k: len(v) for k, v in done.items()}))
        if any(ps[p].poll() is not None for p in others):
            bad.append("a node died")
    finally:
        [p.kill() for p in ps.values()]
        [p.wait() for p in ps.values()]
        [shutil.rmtree(d, ignore_errors=True) for d in dirs.values()]
    for b in bad:
        print("  FAIL %s shards: %s" % (shards, b[:250]))
    print("%s %s shards" % ("FAIL" if bad else "ok  ", shards), flush=True)
    return not bad


if __name__ == "__main__":
    if len(sys.argv) > 4:
        sys.exit(not cluster(sys.argv[4], PORT))
    r = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 200 * i), n]) for i, n in enumerate("14")]
    sys.exit(any([p.wait() for p in r]))
