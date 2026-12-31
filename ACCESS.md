# Who may do what

One list of users (`ACL SETUSER`) and one place that decides, for all protocols. With no user but `default` and no
password, everybody may do everything, whatever name and password their client sends. As soon as there is a
password or a second user, every port for clients asks who is there.

| protocol | who one is |
|---|---|
| RESP | `AUTH`, `HELLO … AUTH` |
| AMQP 0-9-1, AMQP 1.0, MQTT, management API | name and password |
| Kafka | SASL `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` |
| SQS | AWS Signature Version 4: the access key id is the name, the secret key the password |

SCRAM and SQS need something that is made of the password when it is set. It is not there for a password given as a
hash (`#…`); for SQS, neither for one set before 0.13.14: set it again (`ACL SETUSER name >password`).

The port between the nodes of a raft group (`raft-port`) knows no users. What arrives there is written to the log and
carried out on every node, with every right. Give all nodes the same `raft-secret` (each message is then signed, and
one that is not is thrown away with its connection), and let nobody but the nodes reach the port or listen between them: the
messages are not encrypted, and one that was overheard can be sent again. Without a secret the server says so when it starts.

## Rights in the other protocols

An operation asks for the command of the engine that does as much, on the name it is about. Command and name have to
come from the same set of permissions (the user itself, or one selector), as for any command.

| operation | command | name |
|---|---|---|
| publish (AMQP), `SendMessage`, produce | `+rpush` | `%W~`: the exchange; the queue, if published through the default one; the topic; the transactional id |
| consume, get, `ReceiveMessage`, `DeleteMessage`, `ChangeMessageVisibility` | `+lpop` | `%R~` the queue |
| fetch, and use of a consumer group | `+xread` | `%R~` the topic, the group |
| bind and unbind | `+hset` and `+xread` | `%W~` the queue (or exchange) that gets the messages, `%R~` the exchange they come from |
| declare, `CreateQueue`, `SetQueueAttributes`, create a topic or alter it | `+hset` | `%W~` the name; `+rpush` on where it sends messages on to (dead letters, alternate exchange) |
| purge, delete | `+del` | `%W~` the name |
| passive declare, `GetQueueUrl`, `GetQueueAttributes`, metadata, offsets | `+exists` | `~`, `%R~` or `%W~` |
| MQTT publish, last will | `+publish` | `&` the topic |
| MQTT subscribe | `+subscribe` | `&` the filter (one with wildcards has to be there as it is) |
| Kafka: what is of the whole cluster | as above | `~*` |
| Kafka: `CreateAcls`, `DeleteAcls` | `+acl\|setuser` | `~*` |
| management API | `+config\|set` | `~*` |

So a producer and a consumer of the queue `orders`:

    ACL SETUSER shop   on >secret1 ~orders +rpush
    ACL SETUSER worker on >secret2 ~orders +lpop

and one that may do all there is to do to queues whose name begins with `orders`:

    ACL SETUSER admin on >secret3 ~orders* +rpush +lpop +xread +hset +del +exists

Kafka's own lists (`CreateAcls`) take away from these rights, and never add to them. Names are the same for
queues, exchanges, topics and groups, and have nothing to do with the keys of the databases that RESP reaches: what
the other protocols keep is in databases of their own.

What is taken away is gone at once: a consumer that may not take from its queue any more is cancelled, and who is
subscribed to a topic they may not have is disconnected. An MQTT session is taken up again only by who may have all
that it is subscribed to.

## Commands that find their keys in the data

`SORT … BY pattern` and `SORT … GET pattern` make the names of keys out of what is in the list: they need the right
to read all keys (`~*` or `%R~*`), together with the command. Every other command names the keys it touches. That is
tested, too: a server built with `--d-version=KeyWatch` (source/dreads/keywatch.d) tells of each key that a command
reads or writes without having said so, while the test suites run.

## What is proven, and what is tested

[proof/acl/Acl.lean](proof/acl/Acl.lean) proves of the model, in Lean 4: nothing gets through without a rule that
gives the command and every name, from one set of permissions; what is not known is refused; taking a right away
never gives one; `-@category` holds for each subcommand in it; and who may not change rights never gets more than
they had. That the code decides as the model does is tested, not proven: `test/d/checks/skin_rights.d` compares
the answers of the protocols with the same matrix, `acl_reach.d` and `acl_cats.d` those of the commands.
