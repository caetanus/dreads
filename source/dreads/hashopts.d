/// The words of the commands on hash fields that expire, in any order, as redis takes them: HEXPIRE and its
/// kin, HGETEX, HSETEX; and the plain FIELDS n f... of HTTL, HPERSIST and HGETDEL.
module dreads.hashopts;

import dreads.commands : appendSanitized, parseLong, resolveExpireMs;
import dreads.mem : ByteBuffer;
import dreads.resp : repError, RVal;
import dreads.words : is_, wordOf;

nothrow @nogc:

enum HashForm
{
    expire,
    getex,
    setex
}

struct HashOpts
{
    bool nx, xx, gt, lt; /// HEXPIRE's conditions; for HSETEX nx and xx are about the key
    bool fnx, fxx; /// HSETEX: about the fields
    bool persist, keepTtl, hasTtl;
    long absMs; /// where there is a time (hasTtl)
    const(RVal)[] fields; /// for HSETEX with their values
}

/// `v` as redis takes a time for `cmd`; false: said no in `o`.
bool hashTime(long v, bool isSec, bool isRel, string cmd, out long absMs, ref ByteBuffer o)
{
    if (v < 0)
    {
        repError(o, "ERR invalid expire time, must be >= 0");
        return false;
    }
    if (resolveExpireMs(v, isSec, isRel, absMs))
        return true;
    o.append("-ERR invalid expire time in '");
    o.append(cmd);
    o.append("' command\r\n");
    return false;
}

private bool no(ref ByteBuffer o, string why)
{
    repError(o, why);
    return false;
}

/// `args`: all that follows the key (and HEXPIRE's time). False: said no in `o`.
bool hashOpts(HashForm form, string cmd, const(RVal)[] args, ref HashOpts r, ref ByteBuffer o)
{
    immutable expire = form == HashForm.expire, setex = form == HashForm.setex;
    bool have;
    bool timed() => r.hasTtl || r.persist || r.keepTtl;
    immutable twice = setex ? "ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified"
        : "ERR Only one of EX, PX, EXAT, PXAT or PERSIST arguments can be specified";
    for (size_t i = 0; i < args.length; i++)
    {
        auto w = args[i].str;
        immutable word = wordOf(w);
        if (word.is_!"FIELDS")
        {
            if (have)
                return no(o, "ERR FIELDS keyword specified multiple times");
            have = true;
            if (expire && i + 2 >= args.length)
                return no(o, "ERR FIELDS requires at least numfields and one field argument");
            long n;
            if (i + 1 >= args.length)
                return no(o, "ERR wrong number of arguments");
            if (!parseLong(args[i + 1].str, n) || n <= 0 || n > int.max)
                return no(o, expire ? "ERR Parameter `numFields` should be greater than 0" : "ERR invalid number of fields");
            immutable size_t most = args.length - i - 2, need = cast(size_t) n * (setex ? 2 : 1);
            if (need > most)
                return no(o, "ERR wrong number of arguments");
            r.fields = args[i + 2 .. i + 2 + need];
            i += 1 + need;
        }
        else if ((expire || setex) && word.is_!"NX")
            r.nx = true;
        else if ((expire || setex) && word.is_!"XX")
            r.xx = true;
        else if (expire && word.is_!"GT")
            r.gt = true;
        else if (expire && word.is_!"LT")
            r.lt = true;
        else if (setex && (word.is_!"FNX" || word.is_!"FXX"))
        {
            if (r.fnx || r.fxx)
                return no(o, "ERR Only one of FXX or FNX arguments can be specified");
            (word.is_!"FNX" ? r.fnx : r.fxx) = true;
        }
        else if (setex ? word.is_!"KEEPTTL" : !expire && word.is_!"PERSIST")
        {
            if (timed)
                return no(o, twice);
            (setex ? r.keepTtl : r.persist) = true;
        }
        else if (!expire && (word.is_!"EX" || word.is_!"PX" || word.is_!"EXAT" || word.is_!"PXAT"))
        {
            if (timed)
                return no(o, twice);
            long v;
            if (i + 1 >= args.length)
                return no(o, "ERR missing expire time");
            if (!parseLong(args[i + 1].str, v))
                return no(o, "ERR value is not an integer or out of range");
            if (!hashTime(v, word.is_!"EX" || word.is_!"EXAT", w.length == 2, cmd, r.absMs, o))
                return false;
            r.hasTtl = true;
            i++;
        }
        else
        {
            o.append("-ERR unknown argument: ");
            appendSanitized(o, w);
            o.append("\r\n");
            return false;
        }
    }
    if (!have)
        return no(o, "ERR missing FIELDS argument");
    if (r.nx + r.xx + r.gt + r.lt > 1)
        return no(o, "ERR Multiple condition flags specified");
    return true;
}

/// FIELDS n f...: all of `args`. False: said no in `o`.
bool hashFields(const(RVal)[] args, ref const(RVal)[] fields, ref ByteBuffer o)
{
    long n;
    if (args.length < 3 || !wordOf(args[0].str).is_!"FIELDS")
        return no(o, "ERR Mandatory argument FIELDS is missing or not at the right position");
    if (!parseLong(args[1].str, n) || n <= 0)
        return no(o, "ERR Number of fields must be a positive integer");
    if (n != args.length - 2)
        return no(o, "ERR The `numfields` parameter must match the number of arguments");
    fields = args[2 .. $];
    return true;
}
