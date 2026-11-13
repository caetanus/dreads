// Stem stdin's words (one per line) in a LANGUAGE: the stemmers alone,
// without a server (test/conformance/ft_stem_diff.py compares them to
// redis:8). Build: see ft_stem_diff.py.
import std.stdio : stdin, writeln;
import dreads.ftstem : parseLang, stemFor, Lang;

void main(string[] args)
{
    Lang l;
    if (args.length < 2 || !parseLang(args[1], l))
        return;
    char[2048] buf;
    foreach (line; stdin.byLine)
        writeln(line.length + 8 <= buf.length ? stemFor(l, line, buf[]) : line);
}
