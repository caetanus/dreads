/// A key that is found past its time goes at once, and whoever listens is told its name: by an event, by
/// CLIENT TRACKING, by a WATCH that fails. Also when nobody gave the name but SCAN or the eviction came upon
/// it (they have it from the key itself, which is going). [MODE,...]
module checks.gone_names;

import lib, modes;
import std.range : take;
import std.string : leftJustify;

private enum N = 200;

int run(Env e)
{
    return each(e, "gone-names", PLAIN, (r, mode, port, srv) {
        auto c = new Client(port, 20.seconds);
        c("CONFIG", "SET", "notify-keyspace-events", "Exg");
        c("DEBUG", "SET-ACTIVE-EXPIRE", 0);
        foreach (len; [6, 20, 300]) // (in the table's own room, and out of it)
        {
            string[] names(string by) { return N.iota.map!(i => format("%s%d:%d", by, len, i).leftJustify(len, 'x')).array; }
            void same(string what, string[] told, string[] names)
            {
                sort(told), sort(names);
                if (told != names)
                    r.fail(format("%s, names of %d: %d told of %d, wrong: %s", what, len, told.length, names.length, setDifference(told, names).take(2)));
            }

            // an event
            auto ear = new Client(port, 5.seconds);
            ear("PSUBSCRIBE", "__keyevent@0__:*");
            auto ks = names("e");
            c.many(ks.map!(k => q("SET", k, 1, "PX", 1)).array);
            sleep(5.msecs);
            scan(c);
            string[] told;
            foreach (_; ks)
                told ~= ear.read().a[3].toString;
            same("events", told, ks);
            ear.close();

            // a copy
            ks = names("t");
            auto keeps = new Client(port, 5.seconds);
            keeps("HELLO", 3);
            keeps("CLIENT", "TRACKING", "ON");
            c.many(ks.map!(k => q("SET", k, 1, "PX", 400)).array);
            keeps.many(ks.map!(k => q("GET", k)).array);
            sleep(420.msecs);
            scan(c);
            told = null;
            while (told.length < N)
                told ~= keeps.read().a[1].a.map!(x => x.toString).array;
            same("CLIENT TRACKING", told, ks);
            keeps.close();
        }
        evicted(r, mode, port, c);
    });
}

private void scan(Client c)
{
    string at = "0";
    do
        at = c("SCAN", at, "COUNT", 50).a[0].toString;
    while (at != "0");
}

/// What is evicted undoes the transaction of who watches it.
private void evicted(Report r, string mode, ushort port, Client c)
{
    c("FLUSHALL");
    c("CONFIG", "SET", "maxmemory-policy", "volatile-ttl"); // (only what has a time goes)
    auto w = new Client(port, 10.seconds);
    w("SET", "w", 1, "EX", 1000);
    w("WATCH", "w");
    c("CONFIG", "SET", "maxmemory", 1);
    foreach (i; 0 .. 50) // (a write on the key's own part makes the room)
        c("SET", "{w}more", "x");
    c("CONFIG", "SET", "maxmemory", 0);
    r.want("evicted", c("EXISTS", "w").num, 0);
    r.want("EXEC after the eviction", w.atomic(q("SET", "{w}mine", 1)).nil, true);
}
