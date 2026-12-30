/// DIGEST, DELEX and the conditions of SET, as redis 8.4 answers them. [MODE,...]
module checks.digest;

import lib, raw, state;
import std.path : buildPath;

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("digest-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port, 20.seconds);
    void ask(string cmd, string want) { rep.want(cmd, c(cmd.split(" ")).toString, want); }

    // one of each way it is counted, by length (redis 8.10.2's)
    foreach (l, want; DIGESTS)
    {
        c("SET", "d", iota(l).map!(i => cast(char)('a' + i * 7 % 26)).array.idup);
        rep.want(format("DIGEST of %d bytes", l), c("DIGEST", "d").toString, want);
    }
    foreach (l; ANSWERS.splitter('\n').filter!(l => l.length))
    {
        auto p = l.findSplit(" -> ");
        ask(p[0], p[2]);
    }
}

private immutable string[int] DIGESTS;
shared static this() { DIGESTS = [0: "2d06800538d394c2", 1: "e6c632b61e964e1f", 2: "3a6dd033830eea1e", 3: "7ea47a004f34273c", 4: "a02b1fe01d5e8c68", 5: "6ed62fa163828e19", 8: "ae512ee33cb829a3", 9: "8a413b4d39e87b1d", 16: "dfd4b837b7921abf", 17: "93e37276a1b3d25e", 32: "9e944f124f567af0", 33: "1b937113ce5b010a", 64: "bef582cbcf46a82a", 65: "f6d01768d1a2a2f3", 96: "46fba7132d002366", 97: "74a9cee537f1842b", 128: "b2750a05a86bd144", 129: "7944327491a28ad0", 130: "480ed57cd063bbd4", 144: "9bb783fc808b76d2", 160: "145797e2dd25d795", 239: "6fde6bd17317fcdb", 240: "42b550f096408b23", 241: "58129d823c648ff5", 255: "0d36eeabee8768a9", 256: "3a45d5b3ffb636be", 257: "7684b222bb117f2e", 512: "593b8749f4d0a609", 1023: "29c0e0f87507c435", 1024: "62efeb73eb589676", 1025: "8328e4d7340701c7", 1088: "5ab86c1e2cdf67ef", 1089: "7cc87fb91b49dcf0", 2048: "65892e418030a631", 2049: "a1e8b29a3d1dccd7", 5000: "32c29ee8f3d2bd52", 65537: "5abb2ebe88a7e730"]; }

private enum ANSWERS = `
DIGEST none -> nil
RPUSH l 1 -> :1
DIGEST l -> -WRONGTYPE Operation against a key holding the wrong kind of value
DIGEST -> -ERR wrong number of arguments for 'digest' command
DIGEST l x -> -ERR wrong number of arguments for 'digest' command
SET n 12345 -> OK
DIGEST n -> f34099ede96b5581
DELEX n IFDEQ f34099ede96b5581 -> :1
DELEX -> -ERR wrong number of arguments for 'delex' command
SET k hello -> OK
DIGEST k -> 9555e8555c62dcfd
DELEX k IFEQ -> -ERR wrong number of arguments for 'delex' command
DELEX k IFEQ hello x -> -ERR wrong number of arguments for 'delex' command
DELEX k FOO x -> -ERR Invalid condition. Use IFEQ, IFNE, IFDEQ, or IFDNE
DELEX none FOO x -> :0
DELEX l FOO x -> -ERR Key should be of string type if conditions are specified
DELEX k IFEQ x -> :0
DELEX k IFNE hello -> :0
DELEX none IFEQ x -> :0
DELEX none IFNE x -> :0
DELEX l IFEQ x -> -ERR Key should be of string type if conditions are specified
DELEX l IFDEQ zz -> -ERR Key should be of string type if conditions are specified
DELEX l -> :1
DELEX none -> :0
DELEX k IFDNE 9555e8555c62dcfd -> :0
DELEX k IFDEQ zz -> -ERR must be exactly 16 hexadecimal characters
DELEX none IFDEQ zz -> :0
DELEX k IFDEQ 0000000000000000 -> :0
DELEX k IFDEQ xxxxxxxxxxxxxxxx -> :0
DELEX k ifdeq 9555E8555C62DCFD -> :1
EXISTS k -> :0
SET k hello -> OK
DELEX k IFDNE xxxxxxxxxxxxxxxx -> :1
SET k hello -> OK
DELEX k IFNE x -> :1
SET k hello -> OK
DELEX k IFEQ hello -> :1
EXISTS k -> :0
SET k hello -> OK
SET k a IFEQ hello -> OK
SET k b IFEQ hello -> nil
GET k -> a
SET k b IFNE a -> nil
SET k hello ifne zz -> OK
SET k n4 IFDEQ 9555e8555c62dcfd -> OK
SET k n5 IFDEQ 9555e8555c62dcfd -> nil
SET k hello IFDNE 9555e8555c62dcfd -> OK
SET k n7 IFDNE 9555e8555c62dcfd -> nil
GET k -> hello
SET k n7 IFDNE xxxxxxxxxxxxxxxx -> OK
GET k -> n7
SET k hello -> OK
SET k n7 IFDEQ xxxxxxxxxxxxxxxx -> nil
SET k x IFDEQ zz -> -ERR must be exactly 16 hexadecimal characters
SET k x IFDNE zz -> -ERR must be exactly 16 hexadecimal characters
GET k -> hello
SET none 1 IFEQ x -> nil
SET none 1 IFDEQ 0000000000000000 -> nil
SET none 1 IFDEQ zz -> nil
SET none 1 IFDNE zz -> OK
EXISTS none -> :1
SET none 1 IFNE x -> OK
DEL none -> :1
SET none 1 IFDNE 0000000000000000 -> OK
DEL none -> :1
SET none 1 IFNE x GET -> nil
GET none -> 1
DEL none -> :1
SET none 1 IFEQ x GET -> nil
EXISTS none -> :0
SET k v IFEQ hello GET -> hello
SET k w IFEQ zz GET -> v
GET k -> v
SET k w IFEQ v NX -> -ERR syntax error
SET k w XX IFEQ v -> -ERR syntax error
SET k w IFEQ v IFNE z -> -ERR syntax error
SET k w IFEQ v IFEQ v -> OK
SET k w IFEQ -> -ERR syntax error
SET k w IFDEQ -> -ERR syntax error
GET k -> w
RPUSH l 1 -> :1
SET l 1 IFEQ 1 -> -WRONGTYPE Operation against a key holding the wrong kind of value
SET l 1 IFNE 1 -> -WRONGTYPE Operation against a key holding the wrong kind of value
SET l 1 IFDNE 0000000000000000 -> -WRONGTYPE Operation against a key holding the wrong kind of value
SET l 1 IFDEQ zz -> -WRONGTYPE Operation against a key holding the wrong kind of value
SET l 1 IFEQ 1 GET -> -WRONGTYPE Operation against a key holding the wrong kind of value
TYPE l -> list
SET k v -> OK
SET k v2 IFEQ v EX 100 -> OK
TTL k -> :100
SET k v3 IFEQ v2 KEEPTTL -> OK
TTL k -> :100
SET k v4 IFEQ v3 -> OK
TTL k -> :-1
SET k v5 PX 90000 IFEQ zz -> nil
TTL k -> :-1`;

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
