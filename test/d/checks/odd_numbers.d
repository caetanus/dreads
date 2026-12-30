/// A number that is not written as one ("010", "+10", "-0", " 10") is refused in every command as redis 8.10.2 does,
/// and so are the options around it. [MODE,...]
/// (In a raft group the first of them are still taken: what its log has must mean the same to all.)
module checks.odd_numbers;

import lib, modes;

int run(Env e)
{
    return each(e, "odd-numbers", PLAIN, (r, mode, port, srv) {
        auto c = new Client(port, 10.seconds);
        size_t n;
        foreach (l; ANSWERS.splitter('\n'))
        {
            n++;
            if (mode == "T4" && l.startsWith("EVAL") || mode == "4" && (l.startsWith("LMPOP N") || l.startsWith("ZMPOP N"))) // (keys of other shards)
                continue;
            foreach (s; SETUP)
                c(s.split(" "));
            auto p = l.findSplit(" -> ");
            auto at = p[0].findSplit(" @");
            immutable number = at[1].length ? NUMBERS[at[2].to!size_t] : "";
            auto got = c(at[0].split(" ").map!(w => w == "N" ? number : w == "E" ? "" : w).array).toString;
            c("SELECT", 0);
            r.want(format("%s (%s)", at[0], number), got, p[2]);
        }
        r.want("questions asked", n, 873);
    });
}

private immutable string[] NUMBERS = ["010", "+10", "-010", "-0", " 10", "10 ", "10", "-10", "0", "x", ""];
private immutable string[] SETUP = ["FLUSHALL", "SET s abcdefghijklmnop", "SET n 5", "RPUSH l a b c d e f g h i j k l m n o p", "ZADD z 1 a 2 b", "HSET h f 5", "SADD t a", "XADD x 1-1 f v", "XADD x 2-1 f v", "XGROUP CREATE x g 0"];
private immutable string ANSWERS = q"END
INCRBY n N @0 -> -ERR value is not an integer or out of range
INCRBY n N @1 -> -ERR value is not an integer or out of range
INCRBY n N @2 -> -ERR value is not an integer or out of range
INCRBY n N @3 -> -ERR value is not an integer or out of range
INCRBY n N @4 -> -ERR value is not an integer or out of range
INCRBY n N @5 -> -ERR value is not an integer or out of range
INCRBY n N @6 -> :15
INCRBY n N @7 -> :-5
INCRBY n N @8 -> :5
INCRBY n N @9 -> -ERR value is not an integer or out of range
INCRBY n N @10 -> -ERR value is not an integer or out of range
DECRBY n N @0 -> -ERR value is not an integer or out of range
DECRBY n N @1 -> -ERR value is not an integer or out of range
DECRBY n N @2 -> -ERR value is not an integer or out of range
DECRBY n N @3 -> -ERR value is not an integer or out of range
DECRBY n N @4 -> -ERR value is not an integer or out of range
DECRBY n N @5 -> -ERR value is not an integer or out of range
DECRBY n N @6 -> :-5
DECRBY n N @7 -> :15
DECRBY n N @8 -> :5
DECRBY n N @9 -> -ERR value is not an integer or out of range
DECRBY n N @10 -> -ERR value is not an integer or out of range
HINCRBY h f N @0 -> -ERR value is not an integer or out of range
HINCRBY h f N @1 -> -ERR value is not an integer or out of range
HINCRBY h f N @2 -> -ERR value is not an integer or out of range
HINCRBY h f N @3 -> -ERR value is not an integer or out of range
HINCRBY h f N @4 -> -ERR value is not an integer or out of range
HINCRBY h f N @5 -> -ERR value is not an integer or out of range
HINCRBY h f N @6 -> :15
HINCRBY h f N @7 -> :-5
HINCRBY h f N @8 -> :5
HINCRBY h f N @9 -> -ERR value is not an integer or out of range
HINCRBY h f N @10 -> -ERR value is not an integer or out of range
EXPIRE s N @0 -> -ERR value is not an integer or out of range
EXPIRE s N @1 -> -ERR value is not an integer or out of range
EXPIRE s N @2 -> -ERR value is not an integer or out of range
EXPIRE s N @3 -> -ERR value is not an integer or out of range
EXPIRE s N @4 -> -ERR value is not an integer or out of range
EXPIRE s N @5 -> -ERR value is not an integer or out of range
EXPIRE s N @6 -> :1
EXPIRE s N @7 -> :1
EXPIRE s N @8 -> :1
EXPIRE s N @9 -> -ERR value is not an integer or out of range
EXPIRE s N @10 -> -ERR value is not an integer or out of range
PEXPIRE s N @0 -> -ERR value is not an integer or out of range
PEXPIRE s N @1 -> -ERR value is not an integer or out of range
PEXPIRE s N @2 -> -ERR value is not an integer or out of range
PEXPIRE s N @3 -> -ERR value is not an integer or out of range
PEXPIRE s N @4 -> -ERR value is not an integer or out of range
PEXPIRE s N @5 -> -ERR value is not an integer or out of range
PEXPIRE s N @6 -> :1
PEXPIRE s N @7 -> :1
PEXPIRE s N @8 -> :1
PEXPIRE s N @9 -> -ERR value is not an integer or out of range
PEXPIRE s N @10 -> -ERR value is not an integer or out of range
SET s v EX N @0 -> -ERR value is not an integer or out of range
SET s v EX N @1 -> -ERR value is not an integer or out of range
SET s v EX N @2 -> -ERR value is not an integer or out of range
SET s v EX N @3 -> -ERR value is not an integer or out of range
SET s v EX N @4 -> -ERR value is not an integer or out of range
SET s v EX N @5 -> -ERR value is not an integer or out of range
SET s v EX N @6 -> OK
SET s v EX N @7 -> -ERR invalid expire time in 'set' command
SET s v EX N @8 -> -ERR invalid expire time in 'set' command
SET s v EX N @9 -> -ERR value is not an integer or out of range
SET s v EX N @10 -> -ERR value is not an integer or out of range
SET s v PX N @0 -> -ERR value is not an integer or out of range
SET s v PX N @1 -> -ERR value is not an integer or out of range
SET s v PX N @2 -> -ERR value is not an integer or out of range
SET s v PX N @3 -> -ERR value is not an integer or out of range
SET s v PX N @4 -> -ERR value is not an integer or out of range
SET s v PX N @5 -> -ERR value is not an integer or out of range
SET s v PX N @6 -> OK
SET s v PX N @7 -> -ERR invalid expire time in 'set' command
SET s v PX N @8 -> -ERR invalid expire time in 'set' command
SET s v PX N @9 -> -ERR value is not an integer or out of range
SET s v PX N @10 -> -ERR value is not an integer or out of range
SETEX s N v @0 -> -ERR value is not an integer or out of range
SETEX s N v @1 -> -ERR value is not an integer or out of range
SETEX s N v @2 -> -ERR value is not an integer or out of range
SETEX s N v @3 -> -ERR value is not an integer or out of range
SETEX s N v @4 -> -ERR value is not an integer or out of range
SETEX s N v @5 -> -ERR value is not an integer or out of range
SETEX s N v @6 -> OK
SETEX s N v @7 -> -ERR invalid expire time in 'setex' command
SETEX s N v @8 -> -ERR invalid expire time in 'setex' command
SETEX s N v @9 -> -ERR value is not an integer or out of range
SETEX s N v @10 -> -ERR value is not an integer or out of range
GETEX s EX N @0 -> -ERR value is not an integer or out of range
GETEX s EX N @1 -> -ERR value is not an integer or out of range
GETEX s EX N @2 -> -ERR value is not an integer or out of range
GETEX s EX N @3 -> -ERR value is not an integer or out of range
GETEX s EX N @4 -> -ERR value is not an integer or out of range
GETEX s EX N @5 -> -ERR value is not an integer or out of range
GETEX s EX N @6 -> abcdefghijklmnop
GETEX s EX N @7 -> -ERR invalid expire time in 'getex' command
GETEX s EX N @8 -> -ERR invalid expire time in 'getex' command
GETEX s EX N @9 -> -ERR value is not an integer or out of range
GETEX s EX N @10 -> -ERR value is not an integer or out of range
LRANGE l N 11 @0 -> -ERR value is not an integer or out of range
LRANGE l N 11 @1 -> -ERR value is not an integer or out of range
LRANGE l N 11 @2 -> -ERR value is not an integer or out of range
LRANGE l N 11 @3 -> -ERR value is not an integer or out of range
LRANGE l N 11 @4 -> -ERR value is not an integer or out of range
LRANGE l N 11 @5 -> -ERR value is not an integer or out of range
LRANGE l N 11 @6 -> [k, l]
LRANGE l N 11 @7 -> [g, h, i, j, k, l]
LRANGE l N 11 @8 -> [a, b, c, d, e, f, g, h, i, j, k, l]
LRANGE l N 11 @9 -> -ERR value is not an integer or out of range
LRANGE l N 11 @10 -> -ERR value is not an integer or out of range
LRANGE l 0 N @0 -> -ERR value is not an integer or out of range
LRANGE l 0 N @1 -> -ERR value is not an integer or out of range
LRANGE l 0 N @2 -> -ERR value is not an integer or out of range
LRANGE l 0 N @3 -> -ERR value is not an integer or out of range
LRANGE l 0 N @4 -> -ERR value is not an integer or out of range
LRANGE l 0 N @5 -> -ERR value is not an integer or out of range
LRANGE l 0 N @6 -> [a, b, c, d, e, f, g, h, i, j, k]
LRANGE l 0 N @7 -> [a, b, c, d, e, f, g]
LRANGE l 0 N @8 -> [a]
LRANGE l 0 N @9 -> -ERR value is not an integer or out of range
LRANGE l 0 N @10 -> -ERR value is not an integer or out of range
LINDEX l N @0 -> -ERR value is not an integer or out of range
LINDEX l N @1 -> -ERR value is not an integer or out of range
LINDEX l N @2 -> -ERR value is not an integer or out of range
LINDEX l N @3 -> -ERR value is not an integer or out of range
LINDEX l N @4 -> -ERR value is not an integer or out of range
LINDEX l N @5 -> -ERR value is not an integer or out of range
LINDEX l N @6 -> k
LINDEX l N @7 -> g
LINDEX l N @8 -> a
LINDEX l N @9 -> -ERR value is not an integer or out of range
LINDEX l N @10 -> -ERR value is not an integer or out of range
LSET l N q @0 -> -ERR value is not an integer or out of range
LSET l N q @1 -> -ERR value is not an integer or out of range
LSET l N q @2 -> -ERR value is not an integer or out of range
LSET l N q @3 -> -ERR value is not an integer or out of range
LSET l N q @4 -> -ERR value is not an integer or out of range
LSET l N q @5 -> -ERR value is not an integer or out of range
LSET l N q @6 -> OK
LSET l N q @7 -> OK
LSET l N q @8 -> OK
LSET l N q @9 -> -ERR value is not an integer or out of range
LSET l N q @10 -> -ERR value is not an integer or out of range
LTRIM l 0 N @0 -> -ERR value is not an integer or out of range
LTRIM l 0 N @1 -> -ERR value is not an integer or out of range
LTRIM l 0 N @2 -> -ERR value is not an integer or out of range
LTRIM l 0 N @3 -> -ERR value is not an integer or out of range
LTRIM l 0 N @4 -> -ERR value is not an integer or out of range
LTRIM l 0 N @5 -> -ERR value is not an integer or out of range
LTRIM l 0 N @6 -> OK
LTRIM l 0 N @7 -> OK
LTRIM l 0 N @8 -> OK
LTRIM l 0 N @9 -> -ERR value is not an integer or out of range
LTRIM l 0 N @10 -> -ERR value is not an integer or out of range
LREM l N a @0 -> -ERR value is not an integer or out of range
LREM l N a @1 -> -ERR value is not an integer or out of range
LREM l N a @2 -> -ERR value is not an integer or out of range
LREM l N a @3 -> -ERR value is not an integer or out of range
LREM l N a @4 -> -ERR value is not an integer or out of range
LREM l N a @5 -> -ERR value is not an integer or out of range
LREM l N a @6 -> :1
LREM l N a @7 -> :1
LREM l N a @8 -> :1
LREM l N a @9 -> -ERR value is not an integer or out of range
LREM l N a @10 -> -ERR value is not an integer or out of range
LPOP l N @0 -> -ERR value is out of range, must be positive
LPOP l N @1 -> -ERR value is out of range, must be positive
LPOP l N @2 -> -ERR value is out of range, must be positive
LPOP l N @3 -> -ERR value is out of range, must be positive
LPOP l N @4 -> -ERR value is out of range, must be positive
LPOP l N @5 -> -ERR value is out of range, must be positive
LPOP l N @6 -> [a, b, c, d, e, f, g, h, i, j]
LPOP l N @7 -> -ERR value is out of range, must be positive
LPOP l N @8 -> []
LPOP l N @9 -> -ERR value is out of range, must be positive
LPOP l N @10 -> -ERR value is out of range, must be positive
LPOS l a RANK N @0 -> -ERR value is not an integer or out of range
LPOS l a RANK N @1 -> -ERR value is not an integer or out of range
LPOS l a RANK N @2 -> -ERR value is not an integer or out of range
LPOS l a RANK N @3 -> -ERR value is not an integer or out of range
LPOS l a RANK N @4 -> -ERR value is not an integer or out of range
LPOS l a RANK N @5 -> -ERR value is not an integer or out of range
LPOS l a RANK N @6 -> nil
LPOS l a RANK N @7 -> nil
LPOS l a RANK N @8 -> -ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list
LPOS l a RANK N @9 -> -ERR value is not an integer or out of range
LPOS l a RANK N @10 -> -ERR value is not an integer or out of range
LPOS l a COUNT N @0 -> -ERR COUNT can't be negative
LPOS l a COUNT N @1 -> -ERR COUNT can't be negative
LPOS l a COUNT N @2 -> -ERR COUNT can't be negative
LPOS l a COUNT N @3 -> -ERR COUNT can't be negative
LPOS l a COUNT N @4 -> -ERR COUNT can't be negative
LPOS l a COUNT N @5 -> -ERR COUNT can't be negative
LPOS l a COUNT N @6 -> [:0]
LPOS l a COUNT N @7 -> -ERR COUNT can't be negative
LPOS l a COUNT N @8 -> [:0]
LPOS l a COUNT N @9 -> -ERR COUNT can't be negative
LPOS l a COUNT N @10 -> -ERR COUNT can't be negative
LMPOP N l LEFT @0 -> -ERR numkeys should be greater than 0
LMPOP N l LEFT @1 -> -ERR numkeys should be greater than 0
LMPOP N l LEFT @2 -> -ERR numkeys should be greater than 0
LMPOP N l LEFT @3 -> -ERR numkeys should be greater than 0
LMPOP N l LEFT @4 -> -ERR numkeys should be greater than 0
LMPOP N l LEFT @5 -> -ERR numkeys should be greater than 0
LMPOP N l LEFT @6 -> -ERR syntax error
LMPOP N l LEFT @7 -> -ERR numkeys should be greater than 0
LMPOP N l LEFT @8 -> -ERR numkeys should be greater than 0
LMPOP N l LEFT @9 -> -ERR numkeys should be greater than 0
LMPOP N l LEFT @10 -> -ERR numkeys should be greater than 0
LMPOP 1 l LEFT COUNT N @0 -> -ERR count should be greater than 0
LMPOP 1 l LEFT COUNT N @1 -> -ERR count should be greater than 0
LMPOP 1 l LEFT COUNT N @2 -> -ERR count should be greater than 0
LMPOP 1 l LEFT COUNT N @3 -> -ERR count should be greater than 0
LMPOP 1 l LEFT COUNT N @4 -> -ERR count should be greater than 0
LMPOP 1 l LEFT COUNT N @5 -> -ERR count should be greater than 0
LMPOP 1 l LEFT COUNT N @6 -> [l, [a, b, c, d, e, f, g, h, i, j]]
LMPOP 1 l LEFT COUNT N @7 -> -ERR count should be greater than 0
LMPOP 1 l LEFT COUNT N @8 -> -ERR count should be greater than 0
LMPOP 1 l LEFT COUNT N @9 -> -ERR count should be greater than 0
LMPOP 1 l LEFT COUNT N @10 -> -ERR count should be greater than 0
GETRANGE s N 11 @0 -> -ERR value is not an integer or out of range
GETRANGE s N 11 @1 -> -ERR value is not an integer or out of range
GETRANGE s N 11 @2 -> -ERR value is not an integer or out of range
GETRANGE s N 11 @3 -> -ERR value is not an integer or out of range
GETRANGE s N 11 @4 -> -ERR value is not an integer or out of range
GETRANGE s N 11 @5 -> -ERR value is not an integer or out of range
GETRANGE s N 11 @6 -> kl
GETRANGE s N 11 @7 -> ghijkl
GETRANGE s N 11 @8 -> abcdefghijkl
GETRANGE s N 11 @9 -> -ERR value is not an integer or out of range
GETRANGE s N 11 @10 -> -ERR value is not an integer or out of range
SETRANGE s N q @0 -> -ERR value is not an integer or out of range
SETRANGE s N q @1 -> -ERR value is not an integer or out of range
SETRANGE s N q @2 -> -ERR value is not an integer or out of range
SETRANGE s N q @3 -> -ERR value is not an integer or out of range
SETRANGE s N q @4 -> -ERR value is not an integer or out of range
SETRANGE s N q @5 -> -ERR value is not an integer or out of range
SETRANGE s N q @6 -> :16
SETRANGE s N q @7 -> -ERR offset is out of range
SETRANGE s N q @8 -> :16
SETRANGE s N q @9 -> -ERR value is not an integer or out of range
SETRANGE s N q @10 -> -ERR value is not an integer or out of range
SETBIT s N 1 @0 -> -ERR bit offset is not an integer or out of range
SETBIT s N 1 @1 -> -ERR bit offset is not an integer or out of range
SETBIT s N 1 @2 -> -ERR bit offset is not an integer or out of range
SETBIT s N 1 @3 -> -ERR bit offset is not an integer or out of range
SETBIT s N 1 @4 -> -ERR bit offset is not an integer or out of range
SETBIT s N 1 @5 -> -ERR bit offset is not an integer or out of range
SETBIT s N 1 @6 -> :1
SETBIT s N 1 @7 -> -ERR bit offset is not an integer or out of range
SETBIT s N 1 @8 -> :0
SETBIT s N 1 @9 -> -ERR bit offset is not an integer or out of range
SETBIT s N 1 @10 -> -ERR bit offset is not an integer or out of range
GETBIT s N @0 -> -ERR bit offset is not an integer or out of range
GETBIT s N @1 -> -ERR bit offset is not an integer or out of range
GETBIT s N @2 -> -ERR bit offset is not an integer or out of range
GETBIT s N @3 -> -ERR bit offset is not an integer or out of range
GETBIT s N @4 -> -ERR bit offset is not an integer or out of range
GETBIT s N @5 -> -ERR bit offset is not an integer or out of range
GETBIT s N @6 -> :1
GETBIT s N @7 -> -ERR bit offset is not an integer or out of range
GETBIT s N @8 -> :0
GETBIT s N @9 -> -ERR bit offset is not an integer or out of range
GETBIT s N @10 -> -ERR bit offset is not an integer or out of range
BITCOUNT s N 11 @0 -> -ERR value is not an integer or out of range
BITCOUNT s N 11 @1 -> -ERR value is not an integer or out of range
BITCOUNT s N 11 @2 -> -ERR value is not an integer or out of range
BITCOUNT s N 11 @3 -> -ERR value is not an integer or out of range
BITCOUNT s N 11 @4 -> -ERR value is not an integer or out of range
BITCOUNT s N 11 @5 -> -ERR value is not an integer or out of range
BITCOUNT s N 11 @6 -> :9
BITCOUNT s N 11 @7 -> :25
BITCOUNT s N 11 @8 -> :46
BITCOUNT s N 11 @9 -> -ERR value is not an integer or out of range
BITCOUNT s N 11 @10 -> -ERR value is not an integer or out of range
BITPOS s 1 N @0 -> -ERR value is not an integer or out of range
BITPOS s 1 N @1 -> -ERR value is not an integer or out of range
BITPOS s 1 N @2 -> -ERR value is not an integer or out of range
BITPOS s 1 N @3 -> -ERR value is not an integer or out of range
BITPOS s 1 N @4 -> -ERR value is not an integer or out of range
BITPOS s 1 N @5 -> -ERR value is not an integer or out of range
BITPOS s 1 N @6 -> :81
BITPOS s 1 N @7 -> :49
BITPOS s 1 N @8 -> :1
BITPOS s 1 N @9 -> -ERR value is not an integer or out of range
BITPOS s 1 N @10 -> -ERR value is not an integer or out of range
BITFIELD s GET u8 N @0 -> -ERR bit offset is not an integer or out of range
BITFIELD s GET u8 N @1 -> -ERR bit offset is not an integer or out of range
BITFIELD s GET u8 N @2 -> -ERR bit offset is not an integer or out of range
BITFIELD s GET u8 N @3 -> -ERR bit offset is not an integer or out of range
BITFIELD s GET u8 N @4 -> -ERR bit offset is not an integer or out of range
BITFIELD s GET u8 N @5 -> -ERR bit offset is not an integer or out of range
BITFIELD s GET u8 N @6 -> [:137]
BITFIELD s GET u8 N @7 -> -ERR bit offset is not an integer or out of range
BITFIELD s GET u8 N @8 -> [:97]
BITFIELD s GET u8 N @9 -> -ERR bit offset is not an integer or out of range
BITFIELD s GET u8 N @10 -> -ERR bit offset is not an integer or out of range
BITFIELD s INCRBY u8 0 N @0 -> -ERR value is not an integer or out of range
BITFIELD s INCRBY u8 0 N @1 -> -ERR value is not an integer or out of range
BITFIELD s INCRBY u8 0 N @2 -> -ERR value is not an integer or out of range
BITFIELD s INCRBY u8 0 N @3 -> -ERR value is not an integer or out of range
BITFIELD s INCRBY u8 0 N @4 -> -ERR value is not an integer or out of range
BITFIELD s INCRBY u8 0 N @5 -> -ERR value is not an integer or out of range
BITFIELD s INCRBY u8 0 N @6 -> [:107]
BITFIELD s INCRBY u8 0 N @7 -> [:87]
BITFIELD s INCRBY u8 0 N @8 -> [:97]
BITFIELD s INCRBY u8 0 N @9 -> -ERR value is not an integer or out of range
BITFIELD s INCRBY u8 0 N @10 -> -ERR value is not an integer or out of range
ZRANGE z N 11 @0 -> -ERR value is not an integer or out of range
ZRANGE z N 11 @1 -> -ERR value is not an integer or out of range
ZRANGE z N 11 @2 -> -ERR value is not an integer or out of range
ZRANGE z N 11 @3 -> -ERR value is not an integer or out of range
ZRANGE z N 11 @4 -> -ERR value is not an integer or out of range
ZRANGE z N 11 @5 -> -ERR value is not an integer or out of range
ZRANGE z N 11 @6 -> []
ZRANGE z N 11 @7 -> [a, b]
ZRANGE z N 11 @8 -> [a, b]
ZRANGE z N 11 @9 -> -ERR value is not an integer or out of range
ZRANGE z N 11 @10 -> -ERR value is not an integer or out of range
ZREMRANGEBYRANK z N 11 @0 -> -ERR value is not an integer or out of range
ZREMRANGEBYRANK z N 11 @1 -> -ERR value is not an integer or out of range
ZREMRANGEBYRANK z N 11 @2 -> -ERR value is not an integer or out of range
ZREMRANGEBYRANK z N 11 @3 -> -ERR value is not an integer or out of range
ZREMRANGEBYRANK z N 11 @4 -> -ERR value is not an integer or out of range
ZREMRANGEBYRANK z N 11 @5 -> -ERR value is not an integer or out of range
ZREMRANGEBYRANK z N 11 @6 -> :0
ZREMRANGEBYRANK z N 11 @7 -> :2
ZREMRANGEBYRANK z N 11 @8 -> :2
ZREMRANGEBYRANK z N 11 @9 -> -ERR value is not an integer or out of range
ZREMRANGEBYRANK z N 11 @10 -> -ERR value is not an integer or out of range
ZPOPMIN z N @0 -> -ERR value is out of range, must be positive
ZPOPMIN z N @1 -> -ERR value is out of range, must be positive
ZPOPMIN z N @2 -> -ERR value is out of range, must be positive
ZPOPMIN z N @3 -> -ERR value is out of range, must be positive
ZPOPMIN z N @4 -> -ERR value is out of range, must be positive
ZPOPMIN z N @5 -> -ERR value is out of range, must be positive
ZPOPMIN z N @6 -> [a, 1, b, 2]
ZPOPMIN z N @7 -> -ERR value is out of range, must be positive
ZPOPMIN z N @8 -> []
ZPOPMIN z N @9 -> -ERR value is out of range, must be positive
ZPOPMIN z N @10 -> -ERR value is out of range, must be positive
ZRANGEBYSCORE z 0 9 LIMIT 0 N @0 -> -ERR value is not an integer or out of range
ZRANGEBYSCORE z 0 9 LIMIT 0 N @1 -> -ERR value is not an integer or out of range
ZRANGEBYSCORE z 0 9 LIMIT 0 N @2 -> -ERR value is not an integer or out of range
ZRANGEBYSCORE z 0 9 LIMIT 0 N @3 -> -ERR value is not an integer or out of range
ZRANGEBYSCORE z 0 9 LIMIT 0 N @4 -> -ERR value is not an integer or out of range
ZRANGEBYSCORE z 0 9 LIMIT 0 N @5 -> -ERR value is not an integer or out of range
ZRANGEBYSCORE z 0 9 LIMIT 0 N @6 -> [a, b]
ZRANGEBYSCORE z 0 9 LIMIT 0 N @7 -> [a, b]
ZRANGEBYSCORE z 0 9 LIMIT 0 N @8 -> []
ZRANGEBYSCORE z 0 9 LIMIT 0 N @9 -> -ERR value is not an integer or out of range
ZRANGEBYSCORE z 0 9 LIMIT 0 N @10 -> -ERR value is not an integer or out of range
SPOP t N @0 -> -ERR value is out of range, must be positive
SPOP t N @1 -> -ERR value is out of range, must be positive
SPOP t N @2 -> -ERR value is out of range, must be positive
SPOP t N @3 -> -ERR value is out of range, must be positive
SPOP t N @4 -> -ERR value is out of range, must be positive
SPOP t N @5 -> -ERR value is out of range, must be positive
SPOP t N @6 -> [a]
SPOP t N @7 -> -ERR value is out of range, must be positive
SPOP t N @8 -> []
SPOP t N @9 -> -ERR value is out of range, must be positive
SPOP t N @10 -> -ERR value is out of range, must be positive
SRANDMEMBER t N @0 -> -ERR value is not an integer or out of range
SRANDMEMBER t N @1 -> -ERR value is not an integer or out of range
SRANDMEMBER t N @2 -> -ERR value is not an integer or out of range
SRANDMEMBER t N @3 -> -ERR value is not an integer or out of range
SRANDMEMBER t N @4 -> -ERR value is not an integer or out of range
SRANDMEMBER t N @5 -> -ERR value is not an integer or out of range
SRANDMEMBER t N @9 -> -ERR value is not an integer or out of range
SRANDMEMBER t N @10 -> -ERR value is not an integer or out of range
HRANDFIELD h N @0 -> -ERR value is not an integer or out of range
HRANDFIELD h N @1 -> -ERR value is not an integer or out of range
HRANDFIELD h N @2 -> -ERR value is not an integer or out of range
HRANDFIELD h N @3 -> -ERR value is not an integer or out of range
HRANDFIELD h N @4 -> -ERR value is not an integer or out of range
HRANDFIELD h N @5 -> -ERR value is not an integer or out of range
HRANDFIELD h N @9 -> -ERR value is not an integer or out of range
HRANDFIELD h N @10 -> -ERR value is not an integer or out of range
HEXPIRE h N FIELDS 1 f @0 -> -ERR value is not an integer or out of range
HEXPIRE h N FIELDS 1 f @1 -> -ERR value is not an integer or out of range
HEXPIRE h N FIELDS 1 f @2 -> -ERR value is not an integer or out of range
HEXPIRE h N FIELDS 1 f @3 -> -ERR value is not an integer or out of range
HEXPIRE h N FIELDS 1 f @4 -> -ERR value is not an integer or out of range
HEXPIRE h N FIELDS 1 f @5 -> -ERR value is not an integer or out of range
HEXPIRE h N FIELDS 1 f @6 -> [:1]
HEXPIRE h N FIELDS 1 f @7 -> -ERR invalid expire time, must be >= 0
HEXPIRE h N FIELDS 1 f @8 -> [:2]
HEXPIRE h N FIELDS 1 f @9 -> -ERR value is not an integer or out of range
HEXPIRE h N FIELDS 1 f @10 -> -ERR value is not an integer or out of range
HEXPIRE h 100 FIELDS N f @0 -> -ERR Parameter `numFields` should be greater than 0
HEXPIRE h 100 FIELDS N f @1 -> -ERR Parameter `numFields` should be greater than 0
HEXPIRE h 100 FIELDS N f @2 -> -ERR Parameter `numFields` should be greater than 0
HEXPIRE h 100 FIELDS N f @3 -> -ERR Parameter `numFields` should be greater than 0
HEXPIRE h 100 FIELDS N f @4 -> -ERR Parameter `numFields` should be greater than 0
HEXPIRE h 100 FIELDS N f @5 -> -ERR Parameter `numFields` should be greater than 0
HEXPIRE h 100 FIELDS N f @6 -> -ERR wrong number of arguments
HEXPIRE h 100 FIELDS N f @7 -> -ERR Parameter `numFields` should be greater than 0
HEXPIRE h 100 FIELDS N f @8 -> -ERR Parameter `numFields` should be greater than 0
HEXPIRE h 100 FIELDS N f @9 -> -ERR Parameter `numFields` should be greater than 0
HEXPIRE h 100 FIELDS N f @10 -> -ERR Parameter `numFields` should be greater than 0
XREAD COUNT N STREAMS x 0 @0 -> -ERR value is not an integer or out of range
XREAD COUNT N STREAMS x 0 @1 -> -ERR value is not an integer or out of range
XREAD COUNT N STREAMS x 0 @2 -> -ERR value is not an integer or out of range
XREAD COUNT N STREAMS x 0 @3 -> -ERR value is not an integer or out of range
XREAD COUNT N STREAMS x 0 @4 -> -ERR value is not an integer or out of range
XREAD COUNT N STREAMS x 0 @5 -> -ERR value is not an integer or out of range
XREAD COUNT N STREAMS x 0 @6 -> [[x, [[1-1, [f, v]], [2-1, [f, v]]]]]
XREAD COUNT N STREAMS x 0 @7 -> [[x, [[1-1, [f, v]], [2-1, [f, v]]]]]
XREAD COUNT N STREAMS x 0 @8 -> [[x, [[1-1, [f, v]], [2-1, [f, v]]]]]
XREAD COUNT N STREAMS x 0 @9 -> -ERR value is not an integer or out of range
XREAD COUNT N STREAMS x 0 @10 -> -ERR value is not an integer or out of range
XTRIM x MAXLEN N @0 -> -ERR value is not an integer or out of range
XTRIM x MAXLEN N @1 -> -ERR value is not an integer or out of range
XTRIM x MAXLEN N @2 -> -ERR value is not an integer or out of range
XTRIM x MAXLEN N @3 -> -ERR value is not an integer or out of range
XTRIM x MAXLEN N @4 -> -ERR value is not an integer or out of range
XTRIM x MAXLEN N @5 -> -ERR value is not an integer or out of range
XTRIM x MAXLEN N @6 -> :0
XTRIM x MAXLEN N @7 -> -ERR The MAXLEN argument must be >= 0.
XTRIM x MAXLEN N @8 -> :2
XTRIM x MAXLEN N @9 -> -ERR value is not an integer or out of range
XTRIM x MAXLEN N @10 -> -ERR value is not an integer or out of range
XRANGE x - + COUNT N @0 -> -ERR value is not an integer or out of range
XRANGE x - + COUNT N @1 -> -ERR value is not an integer or out of range
XRANGE x - + COUNT N @2 -> -ERR value is not an integer or out of range
XRANGE x - + COUNT N @3 -> -ERR value is not an integer or out of range
XRANGE x - + COUNT N @4 -> -ERR value is not an integer or out of range
XRANGE x - + COUNT N @5 -> -ERR value is not an integer or out of range
XRANGE x - + COUNT N @6 -> [[1-1, [f, v]], [2-1, [f, v]]]
XRANGE x - + COUNT N @7 -> nil
XRANGE x - + COUNT N @8 -> nil
XRANGE x - + COUNT N @9 -> -ERR value is not an integer or out of range
XRANGE x - + COUNT N @10 -> -ERR value is not an integer or out of range
XREADGROUP GROUP g c COUNT N STREAMS x 0 @0 -> -ERR value is not an integer or out of range
XREADGROUP GROUP g c COUNT N STREAMS x 0 @1 -> -ERR value is not an integer or out of range
XREADGROUP GROUP g c COUNT N STREAMS x 0 @2 -> -ERR value is not an integer or out of range
XREADGROUP GROUP g c COUNT N STREAMS x 0 @3 -> -ERR value is not an integer or out of range
XREADGROUP GROUP g c COUNT N STREAMS x 0 @4 -> -ERR value is not an integer or out of range
XREADGROUP GROUP g c COUNT N STREAMS x 0 @5 -> -ERR value is not an integer or out of range
XREADGROUP GROUP g c COUNT N STREAMS x 0 @6 -> [[x, []]]
XREADGROUP GROUP g c COUNT N STREAMS x 0 @7 -> [[x, []]]
XREADGROUP GROUP g c COUNT N STREAMS x 0 @8 -> [[x, []]]
XREADGROUP GROUP g c COUNT N STREAMS x 0 @9 -> -ERR value is not an integer or out of range
XREADGROUP GROUP g c COUNT N STREAMS x 0 @10 -> -ERR value is not an integer or out of range
SELECT N @0 -> -ERR value is not an integer or out of range
SELECT N @1 -> -ERR value is not an integer or out of range
SELECT N @2 -> -ERR value is not an integer or out of range
SELECT N @3 -> -ERR value is not an integer or out of range
SELECT N @4 -> -ERR value is not an integer or out of range
SELECT N @5 -> -ERR value is not an integer or out of range
SELECT N @6 -> OK
SELECT N @7 -> -ERR DB index is out of range
SELECT N @8 -> OK
SELECT N @9 -> -ERR value is not an integer or out of range
SELECT N @10 -> -ERR value is not an integer or out of range
ZUNION N z @0 -> -ERR value is not an integer or out of range
ZUNION N z @1 -> -ERR value is not an integer or out of range
ZUNION N z @2 -> -ERR value is not an integer or out of range
ZUNION N z @3 -> -ERR value is not an integer or out of range
ZUNION N z @4 -> -ERR value is not an integer or out of range
ZUNION N z @5 -> -ERR value is not an integer or out of range
ZUNION N z @6 -> -ERR syntax error
ZUNION N z @7 -> -ERR at least 1 input key is needed for 'zunion' command
ZUNION N z @8 -> -ERR at least 1 input key is needed for 'zunion' command
ZUNION N z @9 -> -ERR value is not an integer or out of range
ZUNION N z @10 -> -ERR value is not an integer or out of range
SINTERCARD N t @0 -> -ERR numkeys should be greater than 0
SINTERCARD N t @1 -> -ERR numkeys should be greater than 0
SINTERCARD N t @2 -> -ERR numkeys should be greater than 0
SINTERCARD N t @3 -> -ERR numkeys should be greater than 0
SINTERCARD N t @4 -> -ERR numkeys should be greater than 0
SINTERCARD N t @5 -> -ERR numkeys should be greater than 0
SINTERCARD N t @6 -> -ERR Number of keys can't be greater than number of args
SINTERCARD N t @7 -> -ERR numkeys should be greater than 0
SINTERCARD N t @8 -> -ERR numkeys should be greater than 0
SINTERCARD N t @9 -> -ERR numkeys should be greater than 0
SINTERCARD N t @10 -> -ERR numkeys should be greater than 0
SINTERCARD 1 t LIMIT N @0 -> -ERR LIMIT can't be negative
SINTERCARD 1 t LIMIT N @1 -> -ERR LIMIT can't be negative
SINTERCARD 1 t LIMIT N @2 -> -ERR LIMIT can't be negative
SINTERCARD 1 t LIMIT N @3 -> -ERR LIMIT can't be negative
SINTERCARD 1 t LIMIT N @4 -> -ERR LIMIT can't be negative
SINTERCARD 1 t LIMIT N @5 -> -ERR LIMIT can't be negative
SINTERCARD 1 t LIMIT N @6 -> :1
SINTERCARD 1 t LIMIT N @7 -> -ERR LIMIT can't be negative
SINTERCARD 1 t LIMIT N @8 -> :1
SINTERCARD 1 t LIMIT N @9 -> -ERR LIMIT can't be negative
SINTERCARD 1 t LIMIT N @10 -> -ERR LIMIT can't be negative
EVAL return(1) N @0 -> -ERR value is not an integer or out of range
EVAL return(1) N @1 -> -ERR value is not an integer or out of range
EVAL return(1) N @2 -> -ERR value is not an integer or out of range
EVAL return(1) N @3 -> -ERR value is not an integer or out of range
EVAL return(1) N @4 -> -ERR value is not an integer or out of range
EVAL return(1) N @5 -> -ERR value is not an integer or out of range
EVAL return(1) N @6 -> -ERR Number of keys can't be greater than number of args
EVAL return(1) N @7 -> -ERR Number of keys can't be negative
EVAL return(1) N @8 -> :1
EVAL return(1) N @9 -> -ERR value is not an integer or out of range
EVAL return(1) N @10 -> -ERR value is not an integer or out of range
OBJECT FREQ s @0 -> -ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.
OBJECT FREQ s @1 -> -ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.
OBJECT FREQ s @2 -> -ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.
OBJECT FREQ s @3 -> -ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.
OBJECT FREQ s @4 -> -ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.
OBJECT FREQ s @5 -> -ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.
OBJECT FREQ s @6 -> -ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.
OBJECT FREQ s @7 -> -ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.
OBJECT FREQ s @8 -> -ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.
OBJECT FREQ s @9 -> -ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.
OBJECT FREQ s @10 -> -ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.
SORT l LIMIT 0 N ALPHA @0 -> -ERR value is not an integer or out of range
SORT l LIMIT 0 N ALPHA @1 -> -ERR value is not an integer or out of range
SORT l LIMIT 0 N ALPHA @2 -> -ERR value is not an integer or out of range
SORT l LIMIT 0 N ALPHA @3 -> -ERR value is not an integer or out of range
SORT l LIMIT 0 N ALPHA @4 -> -ERR value is not an integer or out of range
SORT l LIMIT 0 N ALPHA @5 -> -ERR value is not an integer or out of range
SORT l LIMIT 0 N ALPHA @6 -> [a, b, c, d, e, f, g, h, i, j]
SORT l LIMIT 0 N ALPHA @7 -> [a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p]
SORT l LIMIT 0 N ALPHA @8 -> []
SORT l LIMIT 0 N ALPHA @9 -> -ERR value is not an integer or out of range
SORT l LIMIT 0 N ALPHA @10 -> -ERR value is not an integer or out of range
COPY s {s}2 DB N @0 -> -ERR value is not an integer or out of range
COPY s {s}2 DB N @1 -> -ERR value is not an integer or out of range
COPY s {s}2 DB N @2 -> -ERR value is not an integer or out of range
COPY s {s}2 DB N @3 -> -ERR value is not an integer or out of range
COPY s {s}2 DB N @4 -> -ERR value is not an integer or out of range
COPY s {s}2 DB N @5 -> -ERR value is not an integer or out of range
COPY s {s}2 DB N @6 -> :1
COPY s {s}2 DB N @7 -> -ERR DB index is out of range
COPY s {s}2 DB N @8 -> :1
COPY s {s}2 DB N @9 -> -ERR value is not an integer or out of range
COPY s {s}2 DB N @10 -> -ERR value is not an integer or out of range
RESTORE r N x @0 -> -ERR value is not an integer or out of range
RESTORE r N x @1 -> -ERR value is not an integer or out of range
RESTORE r N x @2 -> -ERR value is not an integer or out of range
RESTORE r N x @3 -> -ERR value is not an integer or out of range
RESTORE r N x @4 -> -ERR value is not an integer or out of range
RESTORE r N x @5 -> -ERR value is not an integer or out of range
RESTORE r N x @6 -> -ERR DUMP payload version or checksum are wrong
RESTORE r N x @7 -> -ERR Invalid TTL value, must be >= 0
RESTORE r N x @8 -> -ERR DUMP payload version or checksum are wrong
RESTORE r N x @9 -> -ERR value is not an integer or out of range
RESTORE r N x @10 -> -ERR value is not an integer or out of range
EXPIREAT s N @0 -> -ERR value is not an integer or out of range
EXPIREAT s N @1 -> -ERR value is not an integer or out of range
EXPIREAT s N @2 -> -ERR value is not an integer or out of range
EXPIREAT s N @3 -> -ERR value is not an integer or out of range
EXPIREAT s N @4 -> -ERR value is not an integer or out of range
EXPIREAT s N @5 -> -ERR value is not an integer or out of range
EXPIREAT s N @6 -> :1
EXPIREAT s N @7 -> :1
EXPIREAT s N @8 -> :1
EXPIREAT s N @9 -> -ERR value is not an integer or out of range
EXPIREAT s N @10 -> -ERR value is not an integer or out of range
PSETEX s N v @0 -> -ERR value is not an integer or out of range
PSETEX s N v @1 -> -ERR value is not an integer or out of range
PSETEX s N v @2 -> -ERR value is not an integer or out of range
PSETEX s N v @3 -> -ERR value is not an integer or out of range
PSETEX s N v @4 -> -ERR value is not an integer or out of range
PSETEX s N v @5 -> -ERR value is not an integer or out of range
PSETEX s N v @6 -> OK
PSETEX s N v @7 -> -ERR invalid expire time in 'psetex' command
PSETEX s N v @8 -> -ERR invalid expire time in 'psetex' command
PSETEX s N v @9 -> -ERR value is not an integer or out of range
PSETEX s N v @10 -> -ERR value is not an integer or out of range
WAIT N 1 @0 -> -ERR value is not an integer or out of range
WAIT N 1 @1 -> -ERR value is not an integer or out of range
WAIT N 1 @2 -> -ERR value is not an integer or out of range
WAIT N 1 @3 -> -ERR value is not an integer or out of range
WAIT N 1 @4 -> -ERR value is not an integer or out of range
WAIT N 1 @5 -> -ERR value is not an integer or out of range
WAIT N 1 @9 -> -ERR value is not an integer or out of range
WAIT N 1 @10 -> -ERR value is not an integer or out of range
GETBIT s N @0 -> -ERR bit offset is not an integer or out of range
GETBIT s N @1 -> -ERR bit offset is not an integer or out of range
GETBIT s N @2 -> -ERR bit offset is not an integer or out of range
GETBIT s N @3 -> -ERR bit offset is not an integer or out of range
GETBIT s N @4 -> -ERR bit offset is not an integer or out of range
GETBIT s N @5 -> -ERR bit offset is not an integer or out of range
GETBIT s N @6 -> :1
GETBIT s N @7 -> -ERR bit offset is not an integer or out of range
GETBIT s N @8 -> :0
GETBIT s N @9 -> -ERR bit offset is not an integer or out of range
GETBIT s N @10 -> -ERR bit offset is not an integer or out of range
MOVE s N @0 -> -ERR value is not an integer or out of range
MOVE s N @1 -> -ERR value is not an integer or out of range
MOVE s N @2 -> -ERR value is not an integer or out of range
MOVE s N @3 -> -ERR value is not an integer or out of range
MOVE s N @4 -> -ERR value is not an integer or out of range
MOVE s N @5 -> -ERR value is not an integer or out of range
MOVE s N @6 -> :1
MOVE s N @7 -> -ERR DB index is out of range
MOVE s N @8 -> -ERR source and destination objects are the same
MOVE s N @9 -> -ERR value is not an integer or out of range
MOVE s N @10 -> -ERR value is not an integer or out of range
XAUTOCLAIM x g c N 0 @0 -> -ERR Invalid min-idle-time argument for XAUTOCLAIM
XAUTOCLAIM x g c N 0 @1 -> -ERR Invalid min-idle-time argument for XAUTOCLAIM
XAUTOCLAIM x g c N 0 @2 -> -ERR Invalid min-idle-time argument for XAUTOCLAIM
XAUTOCLAIM x g c N 0 @3 -> -ERR Invalid min-idle-time argument for XAUTOCLAIM
XAUTOCLAIM x g c N 0 @4 -> -ERR Invalid min-idle-time argument for XAUTOCLAIM
XAUTOCLAIM x g c N 0 @5 -> -ERR Invalid min-idle-time argument for XAUTOCLAIM
XAUTOCLAIM x g c N 0 @6 -> [0-0, [], []]
XAUTOCLAIM x g c N 0 @7 -> [0-0, [], []]
XAUTOCLAIM x g c N 0 @8 -> [0-0, [], []]
XAUTOCLAIM x g c N 0 @9 -> -ERR Invalid min-idle-time argument for XAUTOCLAIM
XAUTOCLAIM x g c N 0 @10 -> -ERR Invalid min-idle-time argument for XAUTOCLAIM
XCLAIM x g c N 1-1 @0 -> -ERR Invalid min-idle-time argument for XCLAIM
XCLAIM x g c N 1-1 @1 -> -ERR Invalid min-idle-time argument for XCLAIM
XCLAIM x g c N 1-1 @2 -> -ERR Invalid min-idle-time argument for XCLAIM
XCLAIM x g c N 1-1 @3 -> -ERR Invalid min-idle-time argument for XCLAIM
XCLAIM x g c N 1-1 @4 -> -ERR Invalid min-idle-time argument for XCLAIM
XCLAIM x g c N 1-1 @5 -> -ERR Invalid min-idle-time argument for XCLAIM
XCLAIM x g c N 1-1 @6 -> []
XCLAIM x g c N 1-1 @7 -> []
XCLAIM x g c N 1-1 @8 -> []
XCLAIM x g c N 1-1 @9 -> -ERR Invalid min-idle-time argument for XCLAIM
XCLAIM x g c N 1-1 @10 -> -ERR Invalid min-idle-time argument for XCLAIM
XSETID x 5-5 ENTRIESADDED N @0 -> -ERR value is not an integer or out of range
XSETID x 5-5 ENTRIESADDED N @1 -> -ERR value is not an integer or out of range
XSETID x 5-5 ENTRIESADDED N @2 -> -ERR value is not an integer or out of range
XSETID x 5-5 ENTRIESADDED N @3 -> -ERR value is not an integer or out of range
XSETID x 5-5 ENTRIESADDED N @4 -> -ERR value is not an integer or out of range
XSETID x 5-5 ENTRIESADDED N @5 -> -ERR value is not an integer or out of range
XSETID x 5-5 ENTRIESADDED N @6 -> OK
XSETID x 5-5 ENTRIESADDED N @7 -> -ERR entries_added must be positive
XSETID x 5-5 ENTRIESADDED N @8 -> -ERR The entries_added specified in XSETID is smaller than the target stream length
XSETID x 5-5 ENTRIESADDED N @9 -> -ERR value is not an integer or out of range
XSETID x 5-5 ENTRIESADDED N @10 -> -ERR value is not an integer or out of range
CLIENT KILL ID N @0 -> -ERR client-id should be greater than 0
CLIENT KILL ID N @1 -> -ERR client-id should be greater than 0
CLIENT KILL ID N @2 -> -ERR client-id should be greater than 0
CLIENT KILL ID N @3 -> -ERR client-id should be greater than 0
CLIENT KILL ID N @4 -> -ERR client-id should be greater than 0
CLIENT KILL ID N @5 -> -ERR client-id should be greater than 0
CLIENT KILL ID N @6 -> :0
CLIENT KILL ID N @7 -> -ERR client-id should be greater than 0
CLIENT KILL ID N @8 -> -ERR client-id should be greater than 0
CLIENT KILL ID N @9 -> -ERR client-id should be greater than 0
CLIENT KILL ID N @10 -> -ERR client-id should be greater than 0
CLIENT UNBLOCK N @0 -> -ERR value is not an integer or out of range
CLIENT UNBLOCK N @1 -> -ERR value is not an integer or out of range
CLIENT UNBLOCK N @2 -> -ERR value is not an integer or out of range
CLIENT UNBLOCK N @3 -> -ERR value is not an integer or out of range
CLIENT UNBLOCK N @4 -> -ERR value is not an integer or out of range
CLIENT UNBLOCK N @5 -> -ERR value is not an integer or out of range
CLIENT UNBLOCK N @6 -> :0
CLIENT UNBLOCK N @7 -> :0
CLIENT UNBLOCK N @8 -> :0
CLIENT UNBLOCK N @9 -> -ERR value is not an integer or out of range
CLIENT UNBLOCK N @10 -> -ERR value is not an integer or out of range
SLOWLOG GET N @0 -> -ERR count should be greater than or equal to -1
SLOWLOG GET N @1 -> -ERR count should be greater than or equal to -1
SLOWLOG GET N @2 -> -ERR count should be greater than or equal to -1
SLOWLOG GET N @3 -> -ERR count should be greater than or equal to -1
SLOWLOG GET N @4 -> -ERR count should be greater than or equal to -1
SLOWLOG GET N @5 -> -ERR count should be greater than or equal to -1
SLOWLOG GET N @6 -> []
SLOWLOG GET N @7 -> -ERR count should be greater than or equal to -1
SLOWLOG GET N @8 -> []
SLOWLOG GET N @9 -> -ERR count should be greater than or equal to -1
SLOWLOG GET N @10 -> -ERR count should be greater than or equal to -1
HPEXPIRE h N FIELDS 1 f @0 -> -ERR value is not an integer or out of range
HPEXPIRE h N FIELDS 1 f @1 -> -ERR value is not an integer or out of range
HPEXPIRE h N FIELDS 1 f @2 -> -ERR value is not an integer or out of range
HPEXPIRE h N FIELDS 1 f @3 -> -ERR value is not an integer or out of range
HPEXPIRE h N FIELDS 1 f @4 -> -ERR value is not an integer or out of range
HPEXPIRE h N FIELDS 1 f @5 -> -ERR value is not an integer or out of range
HPEXPIRE h N FIELDS 1 f @6 -> [:1]
HPEXPIRE h N FIELDS 1 f @7 -> -ERR invalid expire time, must be >= 0
HPEXPIRE h N FIELDS 1 f @8 -> [:2]
HPEXPIRE h N FIELDS 1 f @9 -> -ERR value is not an integer or out of range
HPEXPIRE h N FIELDS 1 f @10 -> -ERR value is not an integer or out of range
ZMPOP N z MIN @0 -> -ERR numkeys should be greater than 0
ZMPOP N z MIN @1 -> -ERR numkeys should be greater than 0
ZMPOP N z MIN @2 -> -ERR numkeys should be greater than 0
ZMPOP N z MIN @3 -> -ERR numkeys should be greater than 0
ZMPOP N z MIN @4 -> -ERR numkeys should be greater than 0
ZMPOP N z MIN @5 -> -ERR numkeys should be greater than 0
ZMPOP N z MIN @6 -> -ERR syntax error
ZMPOP N z MIN @7 -> -ERR numkeys should be greater than 0
ZMPOP N z MIN @8 -> -ERR numkeys should be greater than 0
ZMPOP N z MIN @9 -> -ERR numkeys should be greater than 0
ZMPOP N z MIN @10 -> -ERR numkeys should be greater than 0
ZADD z N m @0 -> :1
ZADD z N m @1 -> :1
ZADD z N m @2 -> :1
ZADD z N m @3 -> :1
ZADD z N m @4 -> -ERR value is not a valid float
ZADD z N m @5 -> -ERR value is not a valid float
ZADD z N m @6 -> :1
ZADD z N m @7 -> :1
ZADD z N m @8 -> :1
ZADD z N m @9 -> -ERR value is not a valid float
ZADD z N m @10 -> -ERR value is not a valid float
INCRBYFLOAT n N @0 -> 15
INCRBYFLOAT n N @1 -> 15
INCRBYFLOAT n N @2 -> -5
INCRBYFLOAT n N @3 -> 5
INCRBYFLOAT n N @4 -> -ERR value is not a valid float
INCRBYFLOAT n N @5 -> -ERR value is not a valid float
INCRBYFLOAT n N @6 -> 15
INCRBYFLOAT n N @7 -> -5
INCRBYFLOAT n N @8 -> 5
INCRBYFLOAT n N @9 -> -ERR value is not a valid float
INCRBYFLOAT n N @10 -> -ERR value is not a valid float
GEORADIUS z N 1 1 m @0 -> []
GEORADIUS z N 1 1 m @1 -> []
GEORADIUS z N 1 1 m @2 -> []
GEORADIUS z N 1 1 m @3 -> []
GEORADIUS z N 1 1 m @4 -> -ERR value is not a valid float
GEORADIUS z N 1 1 m @5 -> -ERR value is not a valid float
GEORADIUS z N 1 1 m @6 -> []
GEORADIUS z N 1 1 m @7 -> []
GEORADIUS z N 1 1 m @8 -> []
GEORADIUS z N 1 1 m @9 -> -ERR value is not a valid float
GEORADIUS z N 1 1 m @10 -> -ERR value is not a valid float
GEOSEARCH z FROMLONLAT 1 1 BYRADIUS N m ASC COUNT N @0 -> -ERR value is not an integer or out of range
GEOSEARCH z FROMLONLAT 1 1 BYRADIUS N m ASC COUNT N @1 -> -ERR value is not an integer or out of range
GEOSEARCH z FROMLONLAT 1 1 BYRADIUS N m ASC COUNT N @2 -> -ERR radius cannot be negative
GEOSEARCH z FROMLONLAT 1 1 BYRADIUS N m ASC COUNT N @3 -> -ERR value is not an integer or out of range
GEOSEARCH z FROMLONLAT 1 1 BYRADIUS N m ASC COUNT N @4 -> -ERR need numeric radius
GEOSEARCH z FROMLONLAT 1 1 BYRADIUS N m ASC COUNT N @5 -> -ERR need numeric radius
GEOSEARCH z FROMLONLAT 1 1 BYRADIUS N m ASC COUNT N @6 -> []
GEOSEARCH z FROMLONLAT 1 1 BYRADIUS N m ASC COUNT N @7 -> -ERR radius cannot be negative
GEOSEARCH z FROMLONLAT 1 1 BYRADIUS N m ASC COUNT N @8 -> -ERR COUNT must be > 0
GEOSEARCH z FROMLONLAT 1 1 BYRADIUS N m ASC COUNT N @9 -> -ERR need numeric radius
GEOSEARCH z FROMLONLAT 1 1 BYRADIUS N m ASC COUNT N @10 -> -ERR need numeric radius
MSETEX N k v @0 -> -ERR invalid numkeys value
MSETEX N k v @1 -> -ERR invalid numkeys value
MSETEX N k v @2 -> -ERR invalid numkeys value
MSETEX N k v @3 -> -ERR invalid numkeys value
MSETEX N k v @4 -> -ERR invalid numkeys value
MSETEX N k v @5 -> -ERR invalid numkeys value
MSETEX N k v @6 -> -ERR wrong number of key-value pairs
MSETEX N k v @7 -> -ERR invalid numkeys value
MSETEX N k v @8 -> -ERR invalid numkeys value
MSETEX N k v @9 -> -ERR invalid numkeys value
MSETEX N k v @10 -> -ERR invalid numkeys value
LCS s s MINMATCHLEN N @0 -> -ERR value is not an integer or out of range
LCS s s MINMATCHLEN N @1 -> -ERR value is not an integer or out of range
LCS s s MINMATCHLEN N @2 -> -ERR value is not an integer or out of range
LCS s s MINMATCHLEN N @3 -> -ERR value is not an integer or out of range
LCS s s MINMATCHLEN N @4 -> -ERR value is not an integer or out of range
LCS s s MINMATCHLEN N @5 -> -ERR value is not an integer or out of range
LCS s s MINMATCHLEN N @6 -> abcdefghijklmnop
LCS s s MINMATCHLEN N @7 -> abcdefghijklmnop
LCS s s MINMATCHLEN N @8 -> abcdefghijklmnop
LCS s s MINMATCHLEN N @9 -> -ERR value is not an integer or out of range
LCS s s MINMATCHLEN N @10 -> -ERR value is not an integer or out of range
DELEX s @0 -> :1
DELEX s @1 -> :1
DELEX s @2 -> :1
DELEX s @3 -> :1
DELEX s @4 -> :1
DELEX s @5 -> :1
DELEX s @6 -> :1
DELEX s @7 -> :1
DELEX s @8 -> :1
DELEX s @9 -> :1
DELEX s @10 -> :1
JSON.GET j @0 -> nil
JSON.GET j @1 -> nil
JSON.GET j @2 -> nil
JSON.GET j @3 -> nil
JSON.GET j @4 -> nil
JSON.GET j @5 -> nil
JSON.GET j @6 -> nil
JSON.GET j @7 -> nil
JSON.GET j @8 -> nil
JSON.GET j @9 -> nil
JSON.GET j @10 -> nil
INCREX n BYINT N @0 -> -ERR Increment is not an integer or out of range
INCREX n BYINT N @1 -> -ERR Increment is not an integer or out of range
INCREX n BYINT N @2 -> -ERR Increment is not an integer or out of range
INCREX n BYINT N @3 -> -ERR Increment is not an integer or out of range
INCREX n BYINT N @4 -> -ERR Increment is not an integer or out of range
INCREX n BYINT N @5 -> -ERR Increment is not an integer or out of range
INCREX n BYINT N @6 -> [:15, :10]
INCREX n BYINT N @7 -> [:-5, :-10]
INCREX n BYINT N @8 -> [:5, :0]
INCREX n BYINT N @9 -> -ERR Increment is not an integer or out of range
INCREX n BYINT N @10 -> -ERR Increment is not an integer or out of range
MEMORY USAGE s SAMPLES N @0 -> -ERR value is not an integer or out of range
MEMORY USAGE s SAMPLES N @1 -> -ERR value is not an integer or out of range
MEMORY USAGE s SAMPLES N @2 -> -ERR value is not an integer or out of range
MEMORY USAGE s SAMPLES N @3 -> -ERR value is not an integer or out of range
MEMORY USAGE s SAMPLES N @4 -> -ERR value is not an integer or out of range
MEMORY USAGE s SAMPLES N @5 -> -ERR value is not an integer or out of range
MEMORY USAGE s SAMPLES N @7 -> -ERR syntax error
MEMORY USAGE s SAMPLES N @9 -> -ERR value is not an integer or out of range
MEMORY USAGE s SAMPLES N @10 -> -ERR value is not an integer or out of range
SCAN 0 COUNT N @0 -> -ERR value is not an integer or out of range
SCAN 0 COUNT N @1 -> -ERR value is not an integer or out of range
SCAN 0 COUNT N @2 -> -ERR value is not an integer or out of range
SCAN 0 COUNT N @3 -> -ERR value is not an integer or out of range
SCAN 0 COUNT N @4 -> -ERR value is not an integer or out of range
SCAN 0 COUNT N @5 -> -ERR value is not an integer or out of range
SCAN 0 COUNT N @7 -> -ERR syntax error
SCAN 0 COUNT N @8 -> -ERR syntax error
SCAN 0 COUNT N @9 -> -ERR value is not an integer or out of range
SCAN 0 COUNT N @10 -> -ERR value is not an integer or out of range
ZRANGESTORE z z 0 9 BYSCORE LIMIT 0 N @0 -> -ERR value is not an integer or out of range
ZRANGESTORE z z 0 9 BYSCORE LIMIT 0 N @1 -> -ERR value is not an integer or out of range
ZRANGESTORE z z 0 9 BYSCORE LIMIT 0 N @2 -> -ERR value is not an integer or out of range
ZRANGESTORE z z 0 9 BYSCORE LIMIT 0 N @3 -> -ERR value is not an integer or out of range
ZRANGESTORE z z 0 9 BYSCORE LIMIT 0 N @4 -> -ERR value is not an integer or out of range
ZRANGESTORE z z 0 9 BYSCORE LIMIT 0 N @5 -> -ERR value is not an integer or out of range
ZRANGESTORE z z 0 9 BYSCORE LIMIT 0 N @6 -> :2
ZRANGESTORE z z 0 9 BYSCORE LIMIT 0 N @7 -> :2
ZRANGESTORE z z 0 9 BYSCORE LIMIT 0 N @8 -> :0
ZRANGESTORE z z 0 9 BYSCORE LIMIT 0 N @9 -> -ERR value is not an integer or out of range
ZRANGESTORE z z 0 9 BYSCORE LIMIT 0 N @10 -> -ERR value is not an integer or out of range
SET s v KEEPTTL EX N @0 -> -ERR syntax error
SET s v KEEPTTL EX N @1 -> -ERR syntax error
SET s v KEEPTTL EX N @2 -> -ERR syntax error
SET s v KEEPTTL EX N @3 -> -ERR syntax error
SET s v KEEPTTL EX N @4 -> -ERR syntax error
SET s v KEEPTTL EX N @5 -> -ERR syntax error
SET s v KEEPTTL EX N @6 -> -ERR syntax error
SET s v KEEPTTL EX N @7 -> -ERR syntax error
SET s v KEEPTTL EX N @8 -> -ERR syntax error
SET s v KEEPTTL EX N @9 -> -ERR syntax error
SET s v KEEPTTL EX N @10 -> -ERR syntax error
SET s v EX N FOO @0 -> -ERR syntax error
SET s v EX N FOO @1 -> -ERR syntax error
SET s v EX N FOO @2 -> -ERR syntax error
SET s v EX N FOO @3 -> -ERR syntax error
SET s v EX N FOO @4 -> -ERR syntax error
SET s v EX N FOO @5 -> -ERR syntax error
SET s v EX N FOO @6 -> -ERR syntax error
SET s v EX N FOO @7 -> -ERR syntax error
SET s v EX N FOO @8 -> -ERR syntax error
SET s v EX N FOO @9 -> -ERR syntax error
SET s v EX N FOO @10 -> -ERR syntax error
SET s v EX 10 PX N @0 -> -ERR syntax error
SET s v EX 10 PX N @1 -> -ERR syntax error
SET s v EX 10 PX N @2 -> -ERR syntax error
SET s v EX 10 PX N @3 -> -ERR syntax error
SET s v EX 10 PX N @4 -> -ERR syntax error
SET s v EX 10 PX N @5 -> -ERR syntax error
SET s v EX 10 PX N @6 -> -ERR syntax error
SET s v EX 10 PX N @7 -> -ERR syntax error
SET s v EX 10 PX N @8 -> -ERR syntax error
SET s v EX 10 PX N @9 -> -ERR syntax error
SET s v EX 10 PX N @10 -> -ERR syntax error
XSETID x 5-5 ENTRIESADDED 7 -> OK
XSETID x 5-5 MAXDELETEDID 2-2 -> OK
XSETID x 5-5 MAXDELETEDID 2-2 ENTRIESADDED 7 -> OK
XSETID x 5-5 ENTRIESADDED 0 -> -ERR The entries_added specified in XSETID is smaller than the target stream length
XSETID x 5-5 ENTRIESADDED -1 -> -ERR entries_added must be positive
XSETID x 5-5 ENTRIESADDED x MAXDELETEDID zz -> -ERR value is not an integer or out of range
XSETID x 5-5 ENTRIESADDED 7 MAXDELETEDID zz -> -ERR Invalid stream ID specified as stream command argument
XSETID x 5-5 ENTRIESADDED 7 MAXDELETEDID 6-6 -> -ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id
XSETID x 5-5 ENTRIESADDED -> -ERR syntax error
XSETID x 5-5 FOO 1 -> -ERR syntax error
XSETID x 5-5 ENTRIESADDED 7 ENTRIESADDED 9 -> OK
XSETID x 0-1 -> -ERR The ID specified in XSETID is smaller than the target stream top item
XSETID x 5-5 ENTRIESADDED 1 MAXDELETEDID 0-0 -> -ERR The entries_added specified in XSETID is smaller than the target stream length
XSETID none 5-5 ENTRIESADDED -1 -> -ERR entries_added must be positive
XSETID none 5-5 -> -ERR no such key
XSETID x 5-5 MAXDELETEDID 6-6 -> -ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id
XSETID x 0-1 ENTRIESADDED 0 -> -ERR The ID specified in XSETID is smaller than the target stream top item
XSETID x 5-5 ENTRIESADDED 2 -> OK
XSETID x zz ENTRIESADDED q -> -ERR Invalid stream ID specified as stream command argument
SCAN 99999999999999999999 -> -ERR invalid cursor
HSCAN h 99999999999999999999 -> -ERR invalid cursor
SCAN 18446744073709551615 -> [0, []]
HSCAN h 18446744073709551615 -> [0, [f, 5]]
SCAN x -> -ERR invalid cursor
HSCAN h x -> -ERR invalid cursor
HSCAN none x -> -ERR invalid cursor
SCAN E -> -ERR invalid cursor
END"[0 .. $ - 1];
