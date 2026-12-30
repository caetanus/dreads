/// What the administrative commands say to words that are wrong or missing, as redis 8.10.2 answered; the lists
/// come sorted. [MODE,...]
module checks.admin_words;

import lib, modes;

int run(Env e)
{
    return each(e, "admin-words", PLAIN, (r, mode, port, srv) {
        foreach (x; SAID)
        {
            if (mode == "T4" && x[0].startsWith("FCALL"))
                continue; // (no scripts there)
            auto a = (new Client(port, 5.seconds))(x[0].split(" "));
            r.want(x[0], a.type == '*' ? a.a.map!(y => y.toString).array.sort.join(" ") : a.toString, x[1]);
        }
        auto c = new Client(port, 5.seconds);
        foreach (cmd; ["CONFIG SET import-mode yes", "CLIENT IMPORT-SOURCE ON"])
            r.want(cmd, c(cmd.split(" ")).toString, "OK");
        r.want("its flag", c("CLIENT", "LIST", "ID", c("CLIENT", "ID").num).toString.canFind(" flags=I "), true);
        r.want("RESET", c("RESET").toString, "RESET");
        r.want("its flag after RESET", c("CLIENT", "LIST", "ID", c("CLIENT", "ID").num).toString.canFind(" flags=I "), false);
        c("CONFIG", "SET", "import-mode", "no");
    });
}

private immutable string[2][] SAID = [
    [`EXEC 1`, `-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command`],
    [`MULTI 1`, `-ERR wrong number of arguments for 'multi' command`],
    [`WAITAOF 1 0 1`, `-ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.`],
    [`DEBUG FOO`, `-ERR unknown subcommand or wrong number of arguments for 'FOO'. Try DEBUG HELP.`],
    [`DEBUG SLEEP`, `-ERR unknown subcommand or wrong number of arguments for 'SLEEP'. Try DEBUG HELP.`],
    [`DEBUG STRINGMATCH-LEN a`, `-ERR unknown subcommand or wrong number of arguments for 'STRINGMATCH-LEN'. Try DEBUG HELP.`],
    [`SLOWLOG GET 1 2`, `-ERR unknown subcommand or wrong number of arguments for 'GET'. Try SLOWLOG HELP.`],
    [`SLOWLOG FOO`, `-ERR unknown subcommand 'FOO'. Try SLOWLOG HELP.`],
    [`ACL LOG x`, `-ERR value is not an integer or out of range`],
    [`ACL GENPASS x`, `-ERR value is not an integer or out of range`],
    [`AUTH pw`, `-ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?`],
    [`CLIENT KILL ID x`, `-ERR client-id should be greater than 0`],
    [`CLIENT KILL ID 0`, `-ERR client-id should be greater than 0`],
    [`CLIENT KILL ID -1`, `-ERR client-id should be greater than 0`],
    [`CLIENT LIST ID x`, `-ERR Invalid client ID`],
    [`CLIENT LIST ID 0`, ``],
    [`LATENCY GRAPH ev`, `-ERR No samples available for event 'ev'`],
    [`FCALL nofn x`, `-ERR Function not found`],
    [`FCALL nofn 0`, `-ERR Function not found`],
    [`COMMAND LIST FILTERBY PATTERN client|k*`, `client|kill`],
    [`COMMAND LIST FILTERBY PATTERN xinfo*`, `xinfo xinfo|consumers xinfo|groups xinfo|help xinfo|stream`],
    [`COMMAND LIST FILTERBY PATTERN object*`, `object object|encoding object|freq object|help object|idletime object|refcount`],
    [`CLIENT LIST ID -1`, ``],
    [`COMMAND LIST FILTERBY MODULE none`, ``],
    [`SORT_RO sl STORE other`, `-ERR syntax error`],
    [`SORT_RO sl DESC STORE other`, `-ERR syntax error`],
    [`DEBUG`, `-ERR wrong number of arguments for 'debug' command`],
    [`DEBUG STRINGMATCH-LEN 1 a b`, `-ERR unknown subcommand or wrong number of arguments for 'STRINGMATCH-LEN'. Try DEBUG HELP.`],
];
