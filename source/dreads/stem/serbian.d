module dreads.stem.serbian;

// The Serbian Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/serbian/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// Outline: Cyrillic is transliterated to Latin; the prelude folds Ijekavian
// spellings to Ekavian (ije/je between consonants -> e) and dj to đ; R1 is
// marked; then Step 1 applies morphological changes, and Step 2 (the main
// suffix list) or, failing that, Step 3 (a short fallback list) removes an
// ending lying in R1. Several rules only apply when the word is written
// without diacritics at all (people often type c for č/ć, s for š, ...).

size_t stemSerbian(dchar[] b, size_t n) @nogc nothrow @safe
{
    n = cyrToLat(b, n);
    n = prelude(b, n);

    // no_diacritics: the word has none of č ć ž š đ.
    bool noDiac = true;
    foreach (c; b[0 .. n])
        if (isSa(c))
        {
            noDiac = false;
            break;
        }

    immutable p1 = markR1(b, n);

    // Step 1: morphological changes (not limited to R1).
    {
        size_t ri, len;
        if (find(b, n, step1Rules, ri, len) && (!step1Rules[ri].plain || noDiac))
            n = put(b, n - len, n, step1Rules[ri].to);
    }

    // Step 2, else Step 3: the ending must lie in R1.
    if (!step23(b, n, p1, noDiac, step2Rules))
        step23(b, n, p1, noDiac, step3Rules);
    return n;
}

private:

// A group of endings sharing one replacement; `plain` rules apply only to
// words written without diacritics.
struct Rule
{
    dstring to;
    bool plain;
    dstring[] from;
}

bool isV(dchar c) @nogc nothrow pure @safe
{
    return c == 'a' || c == 'e' || c == 'i' || c == 'o' || c == 'u';
}

bool isSa(dchar c) @nogc nothrow pure @safe // the letters with diacritics
{
    return c == 'č' || c == 'ć' || c == 'ž' || c == 'š' || c == 'đ';
}

bool isCa(dchar c) @nogc nothrow pure @safe // the consonants
{
    switch (c)
    {
    case 'b', 'v', 'g', 'd', 'z', 'j', 'k', 'l', 'm', 'n', 'p', 'r', 's', 't', 'f', 'h', 'c':
        return true;
    default:
        return isSa(c);
    }
}

// Writes `s` over b[from .. to], shifting the tail; returns the new length.
size_t splice(dchar[] b, size_t n, size_t from, size_t to, dstring s) @nogc nothrow pure @safe
{
    immutable m = n - (to - from) + s.length;
    if (m > b.length)
        return n;
    if (s.length < to - from)
        foreach (i; to .. n)
            b[i - (to - from) + s.length] = b[i];
    else if (s.length > to - from)
        foreach_reverse (i; to .. n)
            b[i - (to - from) + s.length] = b[i];
    b[from .. from + s.length] = s[];
    return m;
}

// Replaces the word's ending b[from .. n] with `s`.
size_t put(dchar[] b, size_t from, size_t n, dstring s) @nogc nothrow pure @safe
{
    return splice(b, n, from, n, s);
}

// Cyrillic -> Latin (љ, њ, џ become two letters).
size_t cyrToLat(dchar[] b, size_t n) @nogc nothrow pure @safe
{
    static immutable dstring cyr = "абвгдђежзијклљмнњопрстћуфхцчџш";
    static immutable dstring[] lat = [
        "a", "b", "v", "g", "d", "đ", "e", "ž", "z", "i", "j", "k", "l", "lj", "m", "n", "nj",
        "o", "p", "r", "s", "t", "ć", "u", "f", "h", "c", "č", "dž", "š",
    ];
    for (size_t i = 0; i < n; i++)
        foreach (k, c; cyr)
            if (b[i] == c)
            {
                n = splice(b, n, i, i + 1, lat[k]);
                i += lat[k].length - 1;
                break;
            }
    return n;
}

// Ijekavian -> Ekavian: consonant + ije/je + consonant keeps just e; then
// dj -> đ. Each pass scans left to right once.
size_t prelude(dchar[] b, size_t n) @nogc nothrow pure @safe
{
    for (size_t p = 0; p + 5 <= n; p++)
        if (isCa(b[p]) && b[p + 1] == 'i' && b[p + 2] == 'j' && b[p + 3] == 'e' && isCa(b[p + 4]))
            n = splice(b, n, p + 1, p + 4, "e");
    for (size_t p = 0; p + 4 <= n; p++)
        if (isCa(b[p]) && b[p + 1] == 'j' && b[p + 2] == 'e' && isCa(b[p + 3]))
            n = splice(b, n, p + 1, p + 3, "e");
    for (size_t p = 0; p + 2 <= n; p++)
        if (b[p] == 'd' && b[p + 1] == 'j')
            n = splice(b, n, p, p + 2, "đ");
    return n;
}

// R1: after the first vowel (or, when that leaves under two letters before
// it, after the following non-vowel); but a syllabic r earlier in the word
// (with at least two letters between it and R1's start) moves R1 to just
// after that r (or after the non-r following a word-initial r).
size_t markR1(const dchar[] b, size_t n) @nogc nothrow pure @safe
{
    size_t p1 = n;
    {
        size_t i = 0;
        while (i < n && !isV(b[i]))
            i++;
        if (i < n)
        {
            p1 = i + 1;
            if (p1 < 2)
            {
                i = p1;
                while (i < n && isV(b[i]))
                    i++;
                if (i < n)
                    p1 = i + 1;
            }
        }
    }
    {
        size_t i = 0;
        while (i < n && b[i] != 'r')
            i++;
        if (i < n)
        {
            size_t c = i + 1;
            bool ok = true;
            if (c < 2)
            {
                while (c < n && b[c] == 'r')
                    c++;
                if (c < n)
                    c++;
                else
                    ok = false;
            }
            if (ok && p1 > c + 1)
                p1 = c;
        }
    }
    return p1;
}

// The longest listed ending of b[0 .. n]: its rule and length.
bool find(const dchar[] b, size_t n, scope const Rule[] rules, out size_t ri, out size_t len) @nogc nothrow pure @safe
{
    if (n == 0)
        return false;
    immutable last = b[n - 1];
    foreach (k, ref r; rules)
        foreach (s; r.from)
            if (s.length > len && s.length <= n && s[$ - 1] == last && b[n - s.length .. n] == s)
            {
                len = s.length;
                ri = k;
            }
    return len > 0;
}

// Steps 2 and 3: replace the longest ending if it lies in R1 (and, for a
// plain rule, the word has no diacritics).
bool step23(dchar[] b, ref size_t n, size_t p1, bool noDiac, scope const Rule[] rules) @nogc nothrow pure @safe
{
    size_t ri, len;
    if (!find(b, n, rules, ri, len) || n - len < p1 || (rules[ri].plain && !noDiac))
        return false;
    n = put(b, n - len, n, rules[ri].to);
    return true;
}

// The rule tables below transcribe the published algorithm's three among
// lists (Step 1, Step 2, Step 3), grouped by replacement.

static immutable Rule[] step1Rules = [
    Rule("loga", false, ["lozi", "lozima"]),
    Rule("peh", false, ["pesi", "pesima"]),
    Rule("vojka", false, ["vojci"]),
    Rule("bojka", false, ["bojci"]),
    Rule("jak", false, ["jaci", "jacima"]),
    Rule("čajni", false, ["čajan"]),
    Rule("cajni", true, ["cajan"]),
    Rule("erni", false, ["eran"]),
    Rule("larni", false, ["laran"]),
    Rule("esni", false, ["esan"]),
    Rule("anjca", false, ["anjac"]),
    Rule("ajca", false, ["ajac", "ajaca"]),
    Rule("ljca", false, ["ljaca", "ljac"]),
    Rule("ejca", false, ["ejac", "ejaca"]),
    Rule("ojca", false, ["ojac", "ojaca"]),
    Rule("ajka", false, ["ajaka"]),
    Rule("ojka", false, ["ojaka"]),
    Rule("šca", false, ["šaca", "šac"]),
    Rule("ing", false, ["inzima", "inzi"]),
    Rule("tvenik", false, ["tvenici"]),
    Rule("tetika", false, ["tetici", "teticima"]),
    Rule("nstva", false, ["nstava"]),
    Rule("nik", false, ["nicima"]),
    Rule("tik", false, ["ticima"]),
    Rule("zik", false, ["zicima"]),
    Rule("snik", false, ["snici"]),
    Rule("kusi", false, ["kuse"]),
    Rule("kusni", false, ["kusan"]),
    Rule("kustva", false, ["kustava"]),
    Rule("dušni", false, ["dušan"]),
    Rule("dusni", true, ["dusan"]),
    Rule("antni", false, ["antan"]),
    Rule("bilni", false, ["bilan"]),
    Rule("tilni", false, ["tilan"]),
    Rule("avilni", false, ["avilan"]),
    Rule("silni", false, ["silan"]),
    Rule("gilni", false, ["gilan"]),
    Rule("rilni", false, ["rilan"]),
    Rule("nilni", false, ["nilan"]),
    Rule("alni", false, ["alan"]),
    Rule("ozni", false, ["ozan"]),
    Rule("ravi", false, ["rave"]),
    Rule("stavni", false, ["stavan"]),
    Rule("pravni", false, ["pravan"]),
    Rule("tivni", false, ["tivan"]),
    Rule("sivni", false, ["sivan"]),
    Rule("atni", false, ["atan"]),
    Rule("enta", false, ["enat"]),
    Rule("tetni", false, ["tetan"]),
    Rule("pletni", false, ["pletan"]),
    Rule("šavi", false, ["šave"]),
    Rule("savi", true, ["save"]),
    Rule("anta", false, ["anata"]),
    Rule("ačka", false, ["ačak", "ačaka"]),
    Rule("acka", true, ["acak", "acaka"]),
    Rule("uška", false, ["ušak"]),
    Rule("uska", true, ["usak"]),
    Rule("atka", false, ["atak", "ataka", "atci", "atcima"]),
    Rule("etka", false, ["etak", "etaka"]),
    Rule("itka", false, ["itak", "itaka", "itci"]),
    Rule("otka", false, ["otak", "otaka"]),
    Rule("utka", false, ["utak", "utaka", "utci", "utcima"]),
    Rule("eskna", false, ["eskan"]),
    Rule("tični", false, ["tičan"]),
    Rule("ticni", true, ["tican"]),
    Rule("ojska", false, ["ojsci"]),
    Rule("esma", false, ["esama"]),
    Rule("metra", false, ["metar", "metara"]),
    Rule("centra", false, ["centar", "centara"]),
    Rule("istra", false, ["istar", "istara"]),
    Rule("osti", false, ["ošću"]),
    Rule("osti", true, ["oscu"]),
    Rule("dba", false, ["daba"]),
    Rule("čka", false, ["čcima", "čci"]),
    Rule("mca", false, ["mac", "maca"]),
    Rule("nca", false, ["naca", "nac"]),
    Rule("voljni", false, ["voljan"]),
    Rule("anki", false, ["anaka"]),
    Rule("vca", false, ["vac", "vaca"]),
    Rule("sca", false, ["saca", "sac"]),
    Rule("rca", false, ["raca", "rac"]),
    Rule("alca", false, ["aoca", "alaca", "alac"]),
    Rule("elca", false, ["elaca", "elac"]),
    Rule("olca", false, ["olaca", "olac", "olce"]),
    Rule("njca", false, ["njac", "njaca"]),
    Rule("ekta", false, ["ekata", "ekat"]),
    Rule("izma", false, ["izam", "izama"]),
    Rule("jebi", false, ["jebe"]),
    Rule("baci", false, ["baci"]),
    Rule("ašni", false, ["ašan"]),
    Rule("asni", true, ["asan"]),
];

static immutable Rule[] step2Rules = [
    Rule("sk", false, ["skijima", "skijega", "skijemu", "skijem", "skega", "skemu", "skem",
        "skijim", "skijih", "skijoj", "skijeg", "skiji", "skije", "skija", "skoga", "skome",
        "skomu", "skima", "skog", "skom", "skim", "skih", "skoj", "ski", "ske", "sko", "ska",
        "sku"]),
    Rule("šk", false, ["škijima", "škijega", "škijemu", "škijem", "škega", "škemu", "škem",
        "škijim", "škijih", "škijoj", "škijeg", "škiji", "škije", "škija", "škoga", "škome",
        "škomu", "škima", "škog", "škom", "škim", "ških", "škoj", "ški", "ške", "ško", "ška",
        "šku"]),
    Rule("stv", false, ["stvima", "stvom", "stvo", "stva", "stvu"]),
    Rule("štv", false, ["štvima", "štvom", "štvo", "štva", "štvu"]),
    Rule("tanij", false, ["tanijama", "tanijima", "tanijom", "tanija", "taniju", "tanije",
        "taniji"]),
    Rule("manij", false, ["manijama", "manijima", "manijom", "manija", "maniju", "manije",
        "maniji"]),
    Rule("panij", false, ["panijama", "panijima", "panijom", "panija", "paniju", "panije",
        "paniji"]),
    Rule("ranij", false, ["ranijama", "ranijima", "ranijom", "ranija", "raniju", "ranije",
        "raniji"]),
    Rule("ganij", false, ["ganijama", "ganijima", "ganijom", "ganija", "ganiju", "ganije",
        "ganiji"]),
    Rule("an", false, ["aninom", "anina", "aninu", "anine", "anima", "anin", "anom", "anu", "ani",
        "ana", "ane"]),
    Rule("in", false, ["inima", "inama", "inom", "ina", "ine", "ini", "inu", "ino"]),
    Rule("on", false, ["onovima", "onova", "onove", "onovi", "onima", "onom", "ona", "one", "oni",
        "onu"]),
    Rule("n", false, ["nijima", "nijega", "nijemu", "nijeg", "nijem", "nega", "nemu", "neg", "nem",
        "nijim", "nijih", "nijoj", "niji", "nije", "nija", "niju", "nima", "nome", "nomu", "noga",
        "noj", "nom", "nih", "nim", "nog", "no", "ne", "na", "nu", "ni"]),
    Rule("ać", false, ["aćoga", "aćome", "aćomu", "aćega", "aćemu", "aćima", "aćoj", "aćih",
        "aćom", "aćeg", "aćem", "aćog", "aćuh", "aćim", "aće", "aća"]),
    Rule("eć", false, ["ećoga", "ećome", "ećomu", "ećega", "ećemu", "ećima", "ećoj", "ećih",
        "ećom", "ećeg", "ećem", "ećog", "ećuh", "ećim", "eće", "eća"]),
    Rule("uć", false, ["ućoga", "ućome", "ućomu", "ućega", "ućemu", "ućima", "ućoj", "ućih",
        "ućom", "ućeg", "ućem", "ućog", "ućuh", "ućim", "uće", "uća"]),
    Rule("ugov", false, ["ugovima", "ugovi", "ugove", "ugova"]),
    Rule("ug", false, ["ugama", "ugom", "uga", "uge", "ugi", "ugu", "ugo"]),
    Rule("log", false, ["logama", "logom", "loga", "logu", "loge"]),
    Rule("g", false, ["govima", "gama", "govi", "gove", "gova", "gom", "ga", "ge", "gi", "gu",
        "go"]),
    Rule("rari", false, ["rarijem", "rarija", "rariju", "rario"]),
    Rule("oti", false, ["otijem", "otija", "otiju", "otio"]),
    Rule("si", false, ["sijem", "sija", "siju", "sio"]),
    Rule("li", false, ["lijem", "lija", "liju", "lio"]),
    Rule("uj", false, ["ujući", "ujemo", "ujete", "ujmo", "ujem", "uješ", "uje", "uju"]),
    Rule("caj", false, ["cajevima", "cajevi", "cajeva", "cajeve", "cajama", "cajima", "cajem",
        "caja", "caje", "caji", "caju"]),
    Rule("čaj", false, ["čajevima", "čajevi", "čajeva", "čajeve", "čajama", "čajima", "čajem",
        "čaja", "čaje", "čaji", "čaju"]),
    Rule("ćaj", false, ["ćajevima", "ćajevi", "ćajeva", "ćajeve", "ćajama", "ćajima", "ćajem",
        "ćaja", "ćaje", "ćaji", "ćaju"]),
    Rule("đaj", false, ["đajevima", "đajevi", "đajeva", "đajeve", "đajama", "đajima", "đajem",
        "đaja", "đaje", "đaji", "đaju"]),
    Rule("laj", false, ["lajevima", "lajevi", "lajeva", "lajeve", "lajama", "lajima", "lajem",
        "laja", "laje", "laji", "laju"]),
    Rule("raj", false, ["rajevima", "rajevi", "rajeva", "rajeve", "rajama", "rajima", "rajem",
        "raja", "raje", "raji", "raju"]),
    Rule("bij", false, ["bijima", "bijama", "bijom", "bija", "bije", "biji", "biju", "bijo"]),
    Rule("cij", false, ["cijima", "cijama", "cijom", "cija", "cije", "ciji", "ciju", "cijo"]),
    Rule("dij", false, ["dijima", "dijama", "dijom", "dija", "dije", "diji", "diju", "dijo"]),
    Rule("lij", false, ["lijima", "lijama", "lijom", "lije", "liji", "lijo"]),
    Rule("nij", false, ["nijama", "nijom", "nijo"]),
    Rule("mij", false, ["mijima", "mijama", "mijom", "mija", "mije", "miji", "miju", "mijo"]),
    Rule("žij", false, ["žijima", "žijama", "žijom", "žija", "žije", "žiji", "žiju", "žijo"]),
    Rule("gij", false, ["gijima", "gijama", "gijom", "gija", "gije", "giji", "giju", "gijo"]),
    Rule("fij", false, ["fijima", "fijama", "fijom", "fija", "fije", "fiji", "fiju", "fijo"]),
    Rule("pij", false, ["pijima", "pijama", "pijom", "pija", "pije", "piji", "piju", "pijo"]),
    Rule("rij", false, ["rijima", "rijama", "rijom", "rija", "rije", "riji", "riju", "rijo"]),
    Rule("sij", false, ["sijima", "sijama", "sijom", "sije", "siji", "sijo"]),
    Rule("tij", false, ["tijima", "tijama", "tijom", "tija", "tije", "tiji", "tiju", "tijo"]),
    Rule("zij", false, ["zijima", "zijama", "zijom", "zija", "zije", "ziji", "ziju", "zijo"]),
    Rule("nal", false, ["nalima", "nalama", "nalom", "nala", "nale", "nali", "nalu", "nalo"]),
    Rule("ijal", false, ["ijalima", "ijalama", "ijalom", "ijala", "ijale", "ijali", "ijalu",
        "ijalo"]),
    Rule("ozil", false, ["ozilima", "ozilom", "ozila", "ozile", "ozilu", "ozili"]),
    Rule("olov", false, ["olovima", "olovi", "olova", "olove"]),
    Rule("ol", false, ["olima", "olom", "ola", "olu", "ole", "oli"]),
    Rule("lem", false, ["lemama", "lemima", "lemom", "lema", "leme", "lemi", "lemu", "lemo"]),
    Rule("ram", false, ["ramama", "ramom", "rama", "rame", "rami", "ramu", "ramo"]),
    Rule("ar", false, ["arama", "arima", "arom", "aru", "ara", "are", "ari"]),
    Rule("dr", false, ["drama", "drima", "drom", "dru", "dra", "dre", "dri"]),
    Rule("er", false, ["erama", "erima", "erom", "eru", "era", "ere", "eri"]),
    Rule("or", false, ["orama", "orima", "orom", "oru", "ora", "ore", "ori"]),
    Rule("es", false, ["esima", "esom", "ese", "esa", "esu"]),
    Rule("is", false, ["isima", "isom", "ise", "isa", "isu"]),
    Rule("taš", false, ["tašama", "tašima", "tašom", "tašem", "taša", "tašu", "taši", "taše"]),
    Rule("naš", false, ["našama", "našima", "našom", "našem", "naša", "našu", "naši", "naše"]),
    Rule("jaš", false, ["jašama", "jašima", "jašom", "jašem", "jaša", "jašu", "jaši", "jaše"]),
    Rule("kaš", false, ["kašama", "kašima", "kašom", "kašem", "kaša", "kašu", "kaši", "kaše"]),
    Rule("baš", false, ["bašama", "bašima", "bašom", "bašem", "baša", "bašu", "baši", "baše"]),
    Rule("gaš", false, ["gašama", "gašima", "gašom", "gašem", "gaša", "gašu", "gaši", "gaše"]),
    Rule("vaš", false, ["vašama", "vašima", "vašom", "vašem", "vaša", "vašu", "vaši", "vaše"]),
    Rule("eš", false, ["ešima", "ešama", "ešom", "ešem", "eši", "eše", "eša", "ešu"]),
    Rule("iš", false, ["išima", "išama", "išom", "išem", "iši", "iše", "iša", "išu"]),
    Rule("ikat", false, ["ikatima", "ikatom", "ikata", "ikate", "ikati", "ikatu", "ikato"]),
    Rule("lat", false, ["latima", "latom", "lata", "late", "lati", "latu", "lato"]),
    Rule("et", false, ["etama", "etima", "etom", "eta", "ete", "eti", "etu", "eto"]),
    Rule("est", false, ["estima", "estama", "estom", "esta", "este", "esti", "estu", "esto"]),
    Rule("ist", false, ["istima", "istama", "istom", "ista", "iste", "isti", "istu", "isto"]),
    Rule("kst", false, ["kstima", "kstama", "kstom", "ksta", "kste", "ksti", "kstu", "ksto"]),
    Rule("ost", false, ["ostima", "ostama", "ostom", "osta", "oste", "osti", "ostu", "osto"]),
    Rule("išt", false, ["ištima", "ištem", "išta", "ište", "ištu"]),
    Rule("ova", false, ["ovasmo", "ovaste", "ovahu", "ovati", "ovaše", "ovali", "ovala", "ovale",
        "ovalo", "ovat", "ovah", "ovao"]),
    Rule("av", false, ["avijemu", "avijima", "avijega", "avijeg", "avijem", "avemu", "avega",
        "aveg", "avem", "avijim", "avijih", "avijoj", "avoga", "avome", "avomu", "avima", "avama",
        "aviji", "avije", "avija", "aviju", "avim", "avih", "avoj", "avom", "avog", "avi", "ava",
        "avu", "ave", "avo"]),
    Rule("ev", false, ["evijemu", "evijima", "evijega", "evijeg", "evijem", "evemu", "evega",
        "eveg", "evem", "evijim", "evijih", "evijoj", "evoga", "evome", "evomu", "evima", "evama",
        "eviji", "evije", "evija", "eviju", "evim", "evih", "evoj", "evom", "evog", "evi", "eva",
        "evu", "eve", "evo"]),
    Rule("iv", false, ["ivijemu", "ivijima", "ivijega", "ivijeg", "ivijem", "ivemu", "ivega",
        "iveg", "ivem", "ivijim", "ivijih", "ivijoj", "ivoga", "ivome", "ivomu", "ivima", "ivama",
        "iviji", "ivije", "ivija", "iviju", "ivim", "ivih", "ivoj", "ivom", "ivog", "ivi", "iva",
        "ivu", "ive", "ivo"]),
    Rule("ov", false, ["ovijemu", "ovijima", "ovijega", "ovijeg", "ovijem", "ovemu", "ovega",
        "oveg", "ovijim", "ovijih", "ovijoj", "ovoga", "ovome", "ovomu", "ovima", "oviji", "ovije",
        "ovija", "oviju", "ovim", "ovih", "ovoj", "ovom", "ovog", "ovi", "ova", "ovu", "ove",
        "ovo"]),
    Rule("mov", false, ["movima", "movom", "mova", "movu", "move", "movi"]),
    Rule("lov", false, ["lovima", "lovom", "lova", "lovu", "love", "lovi"]),
    Rule("el", false, ["elijemu", "elijima", "elijega", "elijeg", "elijem", "elemu", "elega",
        "eleg", "elem", "elijim", "elijih", "elijoj", "eloga", "elome", "elomu", "elima", "eliji",
        "elije", "elija", "eliju", "elim", "elih", "eloj", "elom", "elog", "eli", "ela", "elu",
        "ele", "elo"]),
    Rule("anj", false, ["anjijemu", "anjijima", "anjijega", "anjijeg", "anjijem", "anjemu",
        "anjega", "anjeg", "anjem", "anjijim", "anjijih", "anjijoj", "anjoga", "anjome", "anjomu",
        "anjima", "anjiji", "anjije", "anjija", "anjiju", "anjim", "anjih", "anjoj", "anjom",
        "anjog", "anja", "anje", "anji", "anjo", "anju"]),
    Rule("enj", false, ["enjijemu", "enjijima", "enjijega", "enjijeg", "enjijem", "enjemu",
        "enjega", "enjeg", "enjem", "enjijim", "enjijih", "enjijoj", "enjoga", "enjome", "enjomu",
        "enjima", "enjiji", "enjije", "enjija", "enjiju", "enjim", "enjih", "enjoj", "enjom",
        "enjog", "enja", "enje", "enji", "enjo", "enju"]),
    Rule("šnj", false, ["šnjijemu", "šnjijima", "šnjijega", "šnjijeg", "šnjijem", "šnjemu",
        "šnjega", "šnjeg", "šnjem", "šnjijim", "šnjijih", "šnjijoj", "šnjoga", "šnjome", "šnjomu",
        "šnjima", "šnjiji", "šnjije", "šnjija", "šnjiju", "šnjim", "šnjih", "šnjoj", "šnjom",
        "šnjog", "šnja", "šnje", "šnji", "šnjo", "šnju"]),
    Rule("an", false, ["anemu", "anega", "aneg", "anem"]),
    Rule("en", false, ["enemu", "enega", "eneg", "enem"]),
    Rule("šn", false, ["šnemu", "šnega", "šneg", "šnem"]),
    Rule("čin", false, ["činama", "činome", "činomu", "činoga", "činima", "činog", "činom",
        "činim", "činih", "činoj", "čina", "činu", "čini", "čino", "čine"]),
    Rule("roši", false, ["rošivši", "rošismo", "rošiste", "rošiše", "rošimo", "rošite", "rošiti",
        "rošili", "rošila", "rošilo", "rošile", "rošim", "rošiš", "rošit", "roših", "rošio"]),
    Rule("oš", false, ["ošijemu", "ošijima", "ošijega", "ošijeg", "ošijem", "ošemu", "ošega",
        "ošeg", "ošem", "ošijim", "ošijih", "ošijoj", "ošoga", "ošome", "ošomu", "ošima", "ošiji",
        "ošije", "ošija", "ošiju", "ošim", "oših", "ošoj", "ošom", "ošog", "oši", "oša", "ošu",
        "oše"]),
    Rule("evit", false, ["evitijima", "evitijega", "evitijemu", "evitijem", "evitega", "evitemu",
        "evitem", "evitijim", "evitijih", "evitijoj", "evitijeg", "evitiji", "evitije", "evitija",
        "evitoga", "evitome", "evitomu", "evitima", "evitog", "evitom", "evitim", "evitih",
        "evitoj", "eviti", "evite", "evito", "evita", "evitu"]),
    Rule("ovit", false, ["ovitijima", "ovitijega", "ovitijemu", "ovitijem", "ovitega", "ovitemu",
        "ovitem", "ovitijim", "ovitijih", "ovitijoj", "ovitijeg", "ovitiji", "ovitije", "ovitija",
        "ovitoga", "ovitome", "ovitomu", "ovitima", "ovitog", "ovitom", "ovitim", "ovitih",
        "ovitoj", "oviti", "ovite", "ovito", "ovita", "ovitu"]),
    Rule("ast", false, ["astijima", "astijega", "astijemu", "astijem", "astega", "astemu", "astem",
        "astijim", "astijih", "astijoj", "astijeg", "astiji", "astije", "astija", "astoga",
        "astome", "astomu", "astima", "astog", "astom", "astim", "astih", "astoj", "asti", "aste",
        "asto", "asta", "astu"]),
    Rule("k", false, ["kijemu", "kijima", "kijega", "kijeg", "kijem", "kemu", "kega", "keg", "kem",
        "kijim", "kijih", "kijoj", "koga", "kome", "komu", "kima", "kiji", "kije", "kija", "kiju",
        "kim", "kih", "koj", "kom", "kog", "kov", "ki", "ka", "ku", "ke", "ko"]),
    Rule("eva", false, ["evajući", "evasmo", "evaste", "evajmo", "evajte", "evaju", "evala",
        "evale", "evali", "evalo", "evamo", "evana", "evane", "evani", "evano", "evate", "evati",
        "evaše", "evahu", "evah", "evaj", "evam", "evan", "evao", "evat", "evav", "evaš"]),
    Rule("ava", false, ["avajući", "avasmo", "avaste", "avajmo", "avajte", "avaju", "avala",
        "avale", "avali", "avalo", "avamo", "avana", "avane", "avani", "avano", "avate", "avati",
        "avaše", "avahu", "avah", "avaj", "avam", "avan", "avao", "avat", "avav", "avaš"]),
    Rule("iva", false, ["ivajući", "ivasmo", "ivaste", "ivajmo", "ivajte", "ivaju", "ivala",
        "ivale", "ivali", "ivalo", "ivamo", "ivana", "ivane", "ivani", "ivano", "ivate", "ivati",
        "ivaše", "ivahu", "ivah", "ivaj", "ivam", "ivan", "ivao", "ivat", "ivav", "ivaš"]),
    Rule("uva", false, ["uvajući", "uvasmo", "uvaste", "uvajmo", "uvajte", "uvaju", "uvala",
        "uvale", "uvali", "uvalo", "uvamo", "uvana", "uvane", "uvani", "uvano", "uvate", "uvati",
        "uvaše", "uvahu", "uvah", "uvaj", "uvam", "uvan", "uvao", "uvat", "uvav", "uvaš"]),
    Rule("ir", false, ["irujemo", "irujete", "irujući", "irajući", "irivat", "irujem", "iruješ",
        "irujmo", "irujte", "iravši", "irasmo", "iraste", "irati", "iramo", "irate", "iraju",
        "iraše", "irahu", "irala", "iralo", "irali", "irale", "iruje", "iruju", "iruj", "iral",
        "iran", "iram", "iraš", "irat", "irah", "irao"]),
    Rule("ač", false, ["ačismo", "ačiste", "ačiti", "ačimo", "ačite", "ačiše", "ačeći", "ačila",
        "ačilo", "ačili", "ačile", "ačena", "ačeno", "ačeni", "ačene", "ačio", "ačim", "ačiš",
        "ačit", "ačih", "ačen", "ači", "ače"]),
    Rule("ača", false, ["ačavši", "ačasmo", "ačaste", "ačahu", "ačati", "ačamo", "ačate", "ačaše",
        "ačala", "ačalo", "ačali", "ačale", "ačaju", "ačana", "ačano", "ačani", "ačane", "ačao",
        "ačam", "ačaš", "ačat", "ačah", "ačan"]),
    Rule("n", false, ["nuvši", "nusmo", "nuste", "nući", "nimo", "nite", "nemo", "nete", "nula",
        "nulo", "nule", "nuli", "nuto", "nuti", "nuta", "neš", "nuo", "nut"]),
    Rule("ni", false, ["nivši", "nismo", "niste", "niti", "nila", "nilo", "nile", "nili", "niš",
        "nio"]),
    Rule("a", false, ["ajući", "avši", "asmo", "ajmo", "ajte", "ajem", "aloj", "amo", "ate", "aje",
        "aju", "ati", "aše", "ahu", "ala", "ali", "ale", "alo", "ano", "at", "ah", "ao", "aj",
        "an", "am", "aš"]),
    Rule("ur", false, ["urajući", "urasmo", "uraste", "urajmo", "urajte", "uramo", "urate",
        "uraju", "urati", "uraše", "urahu", "urala", "urali", "urale", "uralo", "urana", "urano",
        "urani", "urane", "ural", "urat", "urah", "urao", "uraj", "uran", "uram", "uraš"]),
    Rule("astaj", false, ["astajasmo", "astajaste", "astajahu", "astajati", "astajemo", "astajete",
        "astajaše", "astajali", "astajući", "astajala", "astajalo", "astajale", "astajmo",
        "astajao", "astajem", "astaješ", "astajat", "astajah", "astajte", "astaje", "astaju"]),
    Rule("istaj", false, ["istajasmo", "istajaste", "istajahu", "istajati", "istajemo", "istajete",
        "istajaše", "istajali", "istajući", "istajala", "istajalo", "istajale", "istajmo",
        "istajao", "istajem", "istaješ", "istajat", "istajah", "istajte", "istaje", "istaju"]),
    Rule("ostaj", false, ["ostajasmo", "ostajaste", "ostajahu", "ostajati", "ostajemo", "ostajete",
        "ostajaše", "ostajali", "ostajući", "ostajala", "ostajalo", "ostajale", "ostajmo",
        "ostajao", "ostajem", "ostaješ", "ostajat", "ostajah", "ostajte", "ostaje", "ostaju"]),
    Rule("a", false, ["alama", "alima", "alom", "alu", "al"]),
    Rule("aj", false, ["ajevima", "ajevi", "ajeva", "ajeve", "ajama", "ajima", "aja", "aji"]),
    Rule("asta", false, ["astadosmo", "astadoste", "astadoše", "astanemo", "astademo", "astanete",
        "astadete", "astanimo", "astanite", "astanila", "astavši", "astanem", "astadem", "astaneš",
        "astadeš", "astadoh", "astade", "astati", "astane", "astanu", "astadu", "astala", "astali",
        "astalo", "astale", "astat", "astao"]),
    Rule("ista", false, ["istadosmo", "istadoste", "istadoše", "istanemo", "istademo", "istanete",
        "istadete", "istanimo", "istanite", "istanila", "istavši", "istanem", "istadem", "istaneš",
        "istadeš", "istadoh", "istade", "istati", "istane", "istanu", "istadu", "istala", "istali",
        "istalo", "istale", "istat", "istao"]),
    Rule("osta", false, ["ostadosmo", "ostadoste", "ostadoše", "ostanemo", "ostademo", "ostanete",
        "ostadete", "ostanimo", "ostanite", "ostanila", "ostavši", "ostanem", "ostadem", "ostaneš",
        "ostadeš", "ostadoh", "ostade", "ostati", "ostane", "ostanu", "ostadu", "ostala", "ostali",
        "ostalo", "ostale", "ostat", "ostao"]),
    Rule("ta", false, ["tasmo", "taste", "tajmo", "tajte", "tavši", "tati", "tamo", "tate", "taju",
        "tala", "talo", "tale", "tali", "tana", "tano", "tani", "tane", "tan", "taj", "tao", "tam",
        "taš", "tat", "tah"]),
    Rule("inj", false, ["injasmo", "injaste", "injati", "injemo", "injete", "injali", "injala",
        "injalo", "injale", "injaše", "injahu", "injem", "inješ", "injat", "injah", "injao"]),
    Rule("as", false, ["astemo", "astete", "astimo", "astite", "astući", "asteš", "asli", "asla",
        "aslo", "asle"]),
    Rule("i", false, ["ivši", "ieći", "ismo", "imo", "ite", "iti", "ili", "ila", "ilo", "ile",
        "im", "iš", "it", "ih", "io"]),
    Rule("i", false, ["ijemo", "ijete", "ijem", "iješ", "ijmo", "ijte", "iju", "ije", "ij", "ilu"]),
    Rule("luč", false, ["lučujete", "lučujući", "lučujemo", "lučujem", "lučuješ", "lučismo",
        "lučiste", "lučujmo", "lučujte", "lučuje", "lučuju", "lučiše", "lučiti", "lučimo",
        "lučite", "lučila", "lučilo", "lučili", "lučile", "lučena", "lučeno", "lučeni", "lučene",
        "lučuj", "lučio", "lučen", "lučim", "lučiš", "lučit", "lučih", "luče", "luči"]),
    Rule("jeti", false, ["jetismo", "jetiste", "jetiše", "jetimo", "jetite", "jetiti", "jetili",
        "jetila", "jetilo", "jetile", "jetim", "jetiš", "jetit", "jetih", "jetio"]),
    Rule("e", false, ["emo", "em", "eš", "elama", "el"]),
    Rule("i", false, ["ilama", "ilima", "ilom", "il"]),
    Rule("at", false, ["atijega", "atijemu", "atijima", "atijeg", "atijem", "atega", "atemu",
        "ateg", "atem", "atijih", "atijim", "atima", "atoga", "atome", "atomu", "atiji", "atije",
        "atija", "atiju", "atoj", "atog", "atom", "atim", "atih", "ata", "atu", "ato"]),
    Rule("et", false, ["etavši", "etući", "etemo", "etimo", "etem", "eteš"]),
    Rule("luc", true, ["lucujuci", "lucujemo", "lucujete", "lucujem", "lucujes", "lucujmo",
        "lucujte", "lucismo", "luciste", "luciti", "lucite", "lucise", "lucuje", "lucuju",
        "lucila", "lucile", "lucili", "lucilo", "lucena", "luceni", "lucene", "luceno", "lucimo",
        "lucim", "lucis", "lucih", "lucit", "lucio", "lucuj", "lucen", "luce", "luci"]),
    Rule("snj", true, ["snjijima", "snjijemu", "snjijega", "snjijim", "snjijih", "snjijeg",
        "snjijoj", "snjiji", "snjija", "snjije", "snjiju", "snjima", "snjemu", "snjomu", "snjome",
        "snjega", "snjoga", "snjih", "snjim", "snjem", "snjom", "snjeg", "snjog", "snjoj", "snja",
        "snje", "snji", "snjo", "snju"]),
    Rule("os", true, ["osijima", "osijemu", "osijega", "snjijem", "osijih", "osijim", "osijem",
        "osijeg", "osijoj", "osima", "osemu", "osomu", "osome", "osega", "osoga", "osija", "osije",
        "osiji", "osiju", "osih", "osim", "osem", "osom", "oseg", "osog", "osoj", "osa", "ose",
        "osi", "osu"]),
    Rule("ac", true, ["acismo", "aciste", "acima", "acimo", "acome", "acomu", "acite", "aciti",
        "acise", "acila", "acile", "acili", "acilo", "acega", "acene", "aceci", "aceni", "acemu",
        "acena", "aceno", "acoga", "acoj", "acih", "acem", "acom", "acen", "acog", "acit", "acio",
        "aceg", "acim", "acuh", "acis", "ace", "aca", "aci"]),
    Rule("ec", true, ["ecome", "ecoga", "ecemu", "ecima", "ecega", "ecomu", "ecoj", "ecuh", "ecom",
        "ecog", "eceg", "ecih", "ecem", "ecim", "eca", "ece"]),
    Rule("uc", true, ["ucomu", "ucome", "ucima", "ucoga", "ucega", "ucemu", "ucih", "ucog", "uceg",
        "ucom", "ucem", "ucim", "ucuh", "ucoj", "uca", "uce"]),
    Rule("rosi", true, ["rosismo", "rosivsi", "rosiste", "rositi", "rosili", "rosise", "rosite",
        "rosilo", "rosimo", "rosile", "rosila", "rosit", "rosis", "rosio", "rosim", "rosih"]),
    Rule("aca", true, ["acavsi", "acaste", "acasmo", "acaju", "acane", "acate", "acali", "acani",
        "acati", "acale", "acahu", "acase", "acano", "acamo", "acalo", "acana", "acala", "acam",
        "acan", "acao", "acas", "acat", "acah"]),
    Rule("jas", true, ["jasima", "jasama", "jasem", "jasom", "jase", "jasi", "jasa", "jasu"]),
    Rule("tas", true, ["tasima", "tasama", "tasem", "tasom", "tase", "tasa", "tasu", "tasi"]),
    Rule("gas", true, ["gasima", "gasama", "gasem", "gasom", "gasi", "gasu", "gase", "gasa"]),
    Rule("nas", true, ["nasama", "nasima", "nasem", "nasom", "nasu", "nasi", "nase", "nasa"]),
    Rule("kas", true, ["kasama", "kasima", "kasom", "kasem", "kasi", "kasu", "kase", "kasa"]),
    Rule("vas", true, ["vasama", "vasima", "vasom", "vasem", "vasi", "vase", "vasa", "vasu"]),
    Rule("bas", true, ["basama", "basima", "basom", "basem", "basi", "base", "basu", "basa"]),
    Rule("as", true, ["astuci", "astes"]),
    Rule("cin", true, ["cinima", "cinome", "cinama", "cinomu", "cinoga", "cinom", "cinih", "cinim",
        "cinog", "cinoj", "cino", "cini", "cinu", "cine", "cina"]),
    Rule("astaj", true, ["astajase", "astajuci", "astajes"]),
    Rule("istaj", true, ["istajase", "istajuci", "istajes"]),
    Rule("ostaj", true, ["ostajase", "ostajuci", "ostajes"]),
    Rule("asta", true, ["astadose", "astades", "astanes", "astavsi"]),
    Rule("ista", true, ["istadose", "istades", "istanes", "istavsi"]),
    Rule("osta", true, ["ostadose", "ostades", "ostanes", "ostavsi"]),
    Rule("ava", true, ["avajuci", "avase", "avas"]),
    Rule("eva", true, ["evajuci", "evase", "evas"]),
    Rule("iva", true, ["ivajuci", "ivase", "ivas"]),
    Rule("uva", true, ["uvajuci", "uvase", "uvas"]),
    Rule("ova", true, ["ovase"]),
    Rule("jeti", true, ["jetise", "jetis"]),
    Rule("inj", true, ["injase", "injes"]),
    Rule("ist", true, ["istem"]),
    Rule("es", true, ["esama", "esem", "esi"]),
    Rule("et", true, ["etavsi", "etuci", "etes"]),
    Rule("is", true, ["isama", "isem", "isi"]),
    Rule("ir", true, ["irajuci", "irujuci", "irujes", "iravsi", "irase", "iras"]),
    Rule("ur", true, ["urajuci", "urase", "uras"]),
    Rule("uj", true, ["ujuci", "ujes"]),
    Rule("ni", true, ["nivsi", "nis"]),
    Rule("sn", true, ["snega", "snemu", "snem", "sneg"]),
    Rule("ta", true, ["tavsi", "tas"]),
    Rule("a", true, ["ajuci", "avsi", "ase", "as"]),
    Rule("i", true, ["ijes", "ivsi", "ieci", "is"]),
    Rule("e", true, ["es"]),
    Rule("n", true, ["nuvsi", "nuci", "nes"]),
];

static immutable Rule[] step3Rules = [
    Rule("", false, ["enom", "enoj", "enog", "enim", "enih", "anoj", "anog", "anim", "anih", "ost",
        "eno", "eni", "oga", "ima", "enu", "ena", "ama", "ano", "ani", "om", "og", "u", "o", "i",
        "e", "a"]),
];
