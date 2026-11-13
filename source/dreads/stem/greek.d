module dreads.stem.greek;

// The Greek Snowball stemmer (F2c), written from the algorithm's published
// description (snowballstem.org/algorithms/greek/stemmer.html) — not from
// generated code. In place over code points: `b[0 .. n]` (with room to grow
// by a few), returns the stem's length.
//
// The algorithm is Ntais (2006) with Saroukos' (2008) improvements: a chain
// of suffix steps, each removing an ending and sometimes restoring part of
// it when the remaining stem is (or ends with) one of a list of exceptions.
// "Whole" below means the remaining stem equals a listed word; "tail" means
// it ends with one.

size_t stemGreek(dchar[] b, size_t n) @nogc nothrow @safe
{
    W w = W(b, n, true);

    // Normalise: drop the tonos/dialytika, fold capitals and final sigma.
    foreach (ref c; w.b[0 .. w.n])
        c = fold(c);
    if (w.n < 3)
        return w.n;

    step1(w);
    stepS1(w);
    stepS2(w);
    stepS3(w);
    stepS4(w);
    stepS5(w);
    stepS6(w);
    stepS7(w);
    stepS8(w);
    stepS9(w);
    stepS10(w);
    step2a(w);
    step2b(w);
    step2c(w);
    step2d(w);
    step3(w);
    step4(w);
    step5a(w);
    step5b(w);
    step5c(w);
    step5d(w);
    step5e(w);
    step5f(w);
    step5g(w);
    step5h(w);
    step5j(w);
    step5i(w);
    step5k(w);
    step5l(w);
    step5m(w);
    step6(w);
    step7(w);
    return w.n;
}

private:

// The word being stemmed; `test1` stays set until some step fires, and only
// then does step 6's generic ending removal run.
struct W
{
    dchar[] b;
    size_t n;
    bool test1;
}

dchar fold(dchar c) @nogc nothrow pure @safe
{
    switch (c)
    {
    case 'ά', 'Ά': return 'α';
    case 'έ', 'Έ': return 'ε';
    case 'ή', 'Ή': return 'η';
    case 'ί', 'Ί', 'Ϊ': return 'ι';
    case 'ϊ', 'ΐ': return 'η'; // sic: the published tolower maps these to eta
    case 'ό', 'Ό': return 'ο';
    case 'ύ', 'Ύ', 'ϋ', 'ΰ', 'Ϋ': return 'υ';
    case 'ώ', 'Ώ': return 'ω';
    case 'ς': return 'σ';
    default:
        // Basic capitals Α..Ω (U+0391..U+03A9, no U+03A2) map down by 0x20.
        if (c >= 'Α' && c <= 'Ω' && c != '\u03A2')
            return cast(dchar)(c + 0x20);
        return c;
    }
}

bool isV(dchar c) @nogc nothrow pure @safe // v: α ε η ι ο υ ω
{
    return c == 'α' || c == 'ε' || c == 'η' || c == 'ι' || c == 'ο' || c == 'υ' || c == 'ω';
}

bool isV2(dchar c) @nogc nothrow pure @safe // v2: v without υ
{
    return c != 'υ' && isV(c);
}

bool ends(ref const W w, dstring s) @nogc nothrow pure @safe
{
    return w.n >= s.length && w.b[w.n - s.length .. w.n] == s;
}

// Length of the longest listed suffix the word ends with (0 if none).
size_t longest(ref const W w, scope const dstring[] list) @nogc nothrow pure @safe
{
    size_t best = 0;
    foreach (s; list)
        if (s.length > best && ends(w, s))
            best = s.length;
    return best;
}

// The stem ends with one of `list`.
bool tail(ref const W w, scope const dstring[] list) @nogc nothrow pure @safe
{
    return longest(w, list) > 0;
}

// The stem is exactly one of `list`.
bool whole(ref const W w, scope const dstring[] list) @nogc nothrow pure @safe
{
    foreach (s; list)
        if (s.length == w.n && w.b[0 .. w.n] == s)
            return true;
    return false;
}

void add(ref W w, dstring s) @nogc nothrow pure @safe
{
    if (w.n + s.length > w.b.length)
        return;
    w.b[w.n .. w.n + s.length] = s[];
    w.n += s.length;
}

// Removes the longest listed ending; when `fire`, the step counts as having
// fired (test1 is cleared).
bool cut(ref W w, scope const dstring[] list, bool fire = true) @nogc nothrow pure @safe
{
    immutable k = longest(w, list);
    if (k == 0)
        return false;
    w.n -= k;
    if (fire)
        w.test1 = false;
    return true;
}

bool cut1(ref W w, dstring s) @nogc nothrow pure @safe
{
    if (!ends(w, s))
        return false;
    w.n -= s.length;
    w.test1 = false;
    return true;
}

// Replaces the longest ending of `from[i]` (over all i) with `to[i]`.
bool replace(ref W w, scope const dstring[][] from, scope const dstring[] to) @nogc nothrow pure @safe
{
    size_t best = 0, which = 0;
    foreach (i, list; from)
    {
        immutable k = longest(w, list);
        if (k > best)
        {
            best = k;
            which = i;
        }
    }
    if (best == 0)
        return false;
    w.n -= best;
    add(w, to[which]);
    return true;
}

// Step 1: irregular plural/genitive families map to a fixed stem.
static immutable dstring[][] s1From = [
    ["φαγια", "φαγιου", "φαγιων"],
    ["σκαγια", "σκαγιου", "σκαγιων"],
    ["ολογιου", "ολογια", "ολογιων"],
    ["σογιου", "σογια", "σογιων"],
    ["τατογια", "τατογιου", "τατογιων"],
    ["κρεασ", "κρεατοσ", "κρεατα", "κρεατων"],
    ["περασ", "περατοσ", "περατη", "περατα", "περατων"],
    ["τερασ", "τερατοσ", "τερατα", "τερατων"],
    ["φωσ", "φωτοσ", "φωτα", "φωτων"],
    ["καθεστωσ", "καθεστωτοσ", "καθεστωτα", "καθεστωτων"],
    ["γεγονοσ", "γεγονοτοσ", "γεγονοτα", "γεγονοτων"],
];
static immutable dstring[] s1To = [
    "φα", "σκα", "ολο", "σο", "τατο", "κρε", "περ",
    "τερ", "φω", "καθεστ", "γεγον",
];

void step1(ref W w) @nogc nothrow pure @safe
{
    if (replace(w, s1From, s1To))
        w.test1 = false;
}

// Steps S1..S10: verb / derivational endings, with exception lists that put
// part of the ending back.

void stepS1(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = [
        "ιζα", "ιζεσ", "ιζε", "ιζαμε", "ιζατε", "ιζαν",
        "ιζανε", "ιζω", "ιζεισ", "ιζει", "ιζουμε",
        "ιζετε", "ιζουν", "ιζουνε",
    ];
    static immutable dstring[] toY = [
        "αναμπα", "εμπα", "επα", "ξαναπα", "πα", "περιπα",
        "αθρο", "συναθρο", "δανε",
    ];
    static immutable dstring[] toYZ = [
        "μαρκ", "κορν", "αμπαρ", "αρρ", "βαθυρι", "βαρκ", "β",
        "βολβορ", "γκρ", "γλυκορ", "γλυκυρ", "ιμπ", "λ", "λου",
        "μαρ", "μ", "πρ", "μπρ", "πολυρ", "π", "ρ", "πιπερορ",
    ];
    if (!cut(w, suf))
        return;
    if (whole(w, toY))
        add(w, "ι");
    else if (whole(w, toYZ))
        add(w, "ιζ");
}

void stepS2(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = [
        "ωθηκα", "ωθηκεσ", "ωθηκε", "ωθηκαμε",
        "ωθηκατε", "ωθηκαν", "ωθηκανε",
    ];
    static immutable dstring[] toOON = [
        "αλ", "βι", "εν", "υψ", "λι", "ζω", "σ", "χ",
    ];
    if (cut(w, suf) && whole(w, toOON))
        add(w, "ων");
}

void stepS3(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = [
        "ισα", "ισεσ", "ισε", "ισαμε", "ισατε", "ισαν",
        "ισανε",
    ];
    static immutable dstring[] toY = [
        "αναμπα", "αθρο", "εμπα", "εσε", "εσωκλε", "επα",
        "ξαναπα", "επε", "περιπα", "συναθρο", "δανε",
        "κλε", "χαρτοπα", "εξαρχα", "μετεπε", "αποκλε",
        "απεκλε", "εκλε", "πε",
    ];
    static immutable dstring[] toYS = [
        "αν", "αφ", "γε", "γιγαντοαφ", "γκε", "δημοκρατ",
        "κομ", "γκ", "μ", "π", "πουκαμ", "ολο", "λαρ",
    ];
    // (The current web revision also maps the bare word ισα to ισ; the
    // revision redis:8 embeds does not, and the word stems to nothing.)
    if (!cut(w, suf))
        return;
    if (whole(w, toY))
        add(w, "ι");
    else if (whole(w, toYS))
        add(w, "ισ");
}

void stepS4(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = [
        "ισω", "ισεισ", "ισει", "ισουμε", "ισετε",
        "ισουν", "ισουνε",
    ];
    static immutable dstring[] toY = [
        "αναμπα", "εμπα", "εσε", "εσωκλε", "επα", "ξαναπα",
        "επε", "περιπα", "αθρο", "συναθρο", "δανε", "κλε",
        "χαρτοπα", "εξαρχα", "μετεπε", "αποκλε",
        "απεκλε", "εκλε", "πε",
    ];
    if (cut(w, suf) && whole(w, toY))
        add(w, "ι");
}

void stepS5(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = [
        "ιστοσ", "ιστου", "ιστο", "ιστε", "ιστοι",
        "ιστων", "ιστουσ", "ιστη", "ιστησ", "ιστα",
        "ιστεσ",
    ];
    static immutable dstring[] toY = [
        "δανε", "συναθρο", "κλε", "σε", "εσωκλε", "ασε",
        "πλε",
    ];
    static immutable dstring[] toYST = [
        "μ", "π", "απ", "αρ", "ηδ", "κτ", "σκ", "σχ", "υψ", "φα", "χρ",
        "χτ", "ακτ", "αορ", "ασχ", "ατα", "αχν", "αχτ", "γεμ",
        "γυρ", "εμπ", "ευπ", "εχθ", "ηφα", "καθ", "κακ", "κυλ",
        "λυγ", "μακ", "μεγ", "ταχ", "φιλ", "χωρ",
    ];
    if (!cut(w, suf))
        return;
    if (whole(w, toY))
        add(w, "ι");
    else if (whole(w, toYST))
        add(w, "ιστ");
}

void stepS6(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = [
        "ισμο", "ισμοι", "ισμοσ", "ισμου", "ισμουσ",
        "ισμων",
    ];
    static immutable dstring[] toYSM = [
        "σε", "μετασε", "μικροσε", "εγκλε", "αποκλε",
    ];
    static immutable dstring[] toY = ["δανε", "αντιδανε"];
    // Otherwise these stem endings lose their adjectival tail.
    static immutable dstring[][] from = [
        ["αγνωστικ"], ["ατομικ"], ["γνωστικ"], ["εθνικ"],
        ["εκλεκτικ"], ["σκεπτικ"], ["τοπικ"],
        ["αλεξανδριν"], ["βυζαντιν"], ["θεατριν"],
    ];
    static immutable dstring[] to = [
        "αγνωστ", "ατομ", "γνωστ", "εθν", "εκλεκτ",
        "σκεπτ", "τοπ", "αλεξανδρ", "βυζαντ", "θεατρ",
    ];
    if (!cut(w, suf))
        return;
    if (whole(w, toYSM))
        add(w, "ισμ");
    else if (whole(w, toY))
        add(w, "ι");
    else
        replace(w, from, to);
}

void stepS7(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = [
        "αρακι", "αρακια", "ουδακι", "ουδακια",
    ];
    static immutable dstring[] toARAK = ["σ", "χ"];
    if (cut(w, suf) && whole(w, toARAK))
        add(w, "αρακ");
}

void stepS8(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = [
        "ακι", "ακια", "ιτσα", "ιτσασ", "ιτσεσ", "ιτσων",
        "αρακι", "αρακια",
    ];
    static immutable dstring[] toAK = [
        "βαμβ", "βρ", "καιμ", "κον", "κορ", "λαβρ", "λουλ",
        "μερ", "μουστ", "ναγκασ", "πλ", "ρ", "ρυ", "σ", "σκ",
        "σοκ", "σπαν", "τζ", "φαρμ", "χ", "καπακ", "αλισφ",
        "αμβρ", "ανθρ", "κ", "φυλ", "κατραπ", "κλιμ", "μαλ",
        "σλοβ", "φ", "σφ", "τσεχοσλοβ",
    ];
    static immutable dstring[] toYTS = [
        "β", "βαλ", "γιαν", "γλ", "ζ", "ηγουμεν", "καρδ",
        "μακρυν", "νυφ", "πατερ", "π", "τοσ", "τριπολ",
    ];
    if (!cut(w, suf))
        return;
    if (whole(w, toAK))
        add(w, "ακ");
    else if (whole(w, toYTS) || ends(w, "κορ"))
        add(w, "ιτσ");
}

void stepS9(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["ιδιο", "ιδια", "ιδιων"];
    static immutable dstring[] wholeYD = ["αιφν", "ιρ", "ολο", "ψαλ"];
    static immutable dstring[] tailYD = ["ε", "παιχν"];
    if (cut(w, suf) && (whole(w, wholeYD) || tail(w, tailYD)))
        add(w, "ιδ");
}

void stepS10(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["ισκοσ", "ισκου", "ισκο", "ισκε"];
    static immutable dstring[] toYSK = [
        "δ", "ιβ", "μην", "ρ", "φραγκ", "λυκ", "οβελ",
    ];
    if (cut(w, suf) && whole(w, toYSK))
        add(w, "ισκ");
}

// Steps 2a..2d: -αδες/-εδες/-ουδες/-εως plurals.

void step2a(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["αδεσ", "αδων"];
    static immutable dstring[] keep = [
        "οκ", "μαμ", "μαν", "μπαμπ", "πατερ", "γιαγι",
        "νταντ", "κυρ", "θει", "πεθερ",
    ];
    if (cut(w, suf, false) && !tail(w, keep))
        add(w, "αδ");
}

void step2b(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["εδεσ", "εδων"];
    static immutable dstring[] toED = [
        "οπ", "ιπ", "εμπ", "υπ", "γηπ", "δαπ", "κρασπ", "μιλ",
    ];
    if (cut(w, suf, false) && tail(w, toED))
        add(w, "εδ");
}

void step2c(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["ουδεσ", "ουδων"];
    static immutable dstring[] toOUD = [
        "αρκ", "καλιακ", "πεταλ", "λιχ", "πλεξ", "σκ", "σ",
        "φλ", "φρ", "βελ", "λουλ", "χν", "σπ", "τραγ", "φε",
    ];
    if (cut(w, suf, false) && tail(w, toOUD))
        add(w, "ουδ");
}

void step2d(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["εωσ", "εων"];
    static immutable dstring[] toE = [
        "θ", "δ", "ελ", "γαλ", "ν", "π", "ιδ", "παρ",
    ];
    if (cut(w, suf) && whole(w, toE))
        add(w, "ε");
}

// Step 3: -ια/-ιου/-ιων (ι restored after a vowel).
void step3(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["ια", "ιου", "ιων"];
    if (cut(w, suf) && w.n > 0 && isV(w.b[w.n - 1]))
        add(w, "ι");
}

// Step 4: -ικα/-ικο/-ικου/-ικων.
void step4(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["ικα", "ικο", "ικου", "ικων"];
    static immutable dstring[] toYK = [
        "αλ", "αδ", "ενδ", "αμαν", "αμμοχαλ", "ηθ", "ανηθ",
        "αντιδ", "φυσ", "βρωμ", "γερ", "εξωδ", "καλπ",
        "καλλιν", "καταδ", "μουλ", "μπαν", "μπαγιατ",
        "μπολ", "μποσ", "νιτ", "ξικ", "συνομηλ", "πετσ",
        "πιτσ", "πικαντ", "πλιατσ", "ποστελν", "πρωτοδ",
        "σερτ", "συναδ", "τσαμ", "υποδ", "φιλον", "φυλοδ",
        "χασ",
    ];
    if (!cut(w, suf))
        return;
    if ((w.n > 0 && isV(w.b[w.n - 1])) || whole(w, toYK))
        add(w, "ικ");
}

// Steps 5a..5m: verb person endings.

void step5a(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] pre = [
        "αγαμε", "ησαμε", "ουσαμε", "ηκαμε", "ηθηκαμε",
    ];
    static immutable dstring[] toAM = [
        "αναπ", "αποθ", "αποκ", "αποστ", "βουβ", "ξεθ",
        "ουλ", "πεθ", "πικρ", "ποτ", "σιχ", "χ",
    ];
    if (w.n == 5 && ends(w, "αγαμε"))
        w.n = 4; // the bare word αγαμε becomes αγαμ
    cut(w, pre);
    if (cut1(w, "αμε") && whole(w, toAM))
        add(w, "αμ");
}

void step5b(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] pre = [
        "αγανε", "ησανε", "ουσανε", "ιοντανε", "ιοτανε",
        "ιουντανε", "οντανε", "οτανε", "ουντανε",
        "ηκανε", "ηθηκανε",
    ];
    static immutable dstring[] toAGAN = ["τρ", "τσ"];
    static immutable dstring[] toAN = [
        "βετερ", "βουλκ", "βραχμ", "γ", "δραδουμ", "θ",
        "καλπουζ", "καστελ", "κορμορ", "λαοπλ",
        "μωαμεθ", "μ", "μουσουλμ", "ν", "ουλ", "π", "πελεκ",
        "πλ", "πολισ", "πορτολ", "σαρακατσ", "σουλτ",
        "τσαρλατ", "ορφ", "τσιγγ", "τσοπ", "φωτοστεφ",
        "χ", "ψυχοπλ", "αγ", "γαλ", "γερ", "δεκ", "διπλ",
        "αμερικαν", "ουρ", "πιθ", "πουριτ", "σ", "ζωντ",
        "ικ", "καστ", "κοπ", "λιχ", "λουθηρ", "μαιντ", "μελ",
        "σιγ", "σπ", "στεγ", "τραγ", "τσαγ", "φ", "ερ", "αδαπ",
        "αθιγγ", "αμηχ", "ανικ", "ανοργ", "απηγ", "απιθ",
        "ατσιγγ", "βασ", "βασκ", "βαθυγαλ", "βιομηχ",
        "βραχυκ", "διατ", "διαφ", "ενοργ", "θυσ",
        "καπνοβιομηχ", "καταγαλ", "κλιβ", "κοιλαρφ",
        "λιβ", "μεγλοβιομηχ", "μικροβιομηχ", "νταβ",
        "ξηροκλιβ", "ολιγοδαμ", "ολογαλ", "πενταρφ",
        "περηφ", "περιτρ", "πλατ", "πολυδαπ", "πολυμηχ",
        "στεφ", "ταβ", "τετ", "υπερηφ", "υποκοπ",
        "χαμηλοδαπ", "ψηλοταβ",
    ];
    if (cut(w, pre) && whole(w, toAGAN))
        add(w, "αγαν");
    if (!cut1(w, "ανε"))
        return;
    if ((w.n > 0 && isV2(w.b[w.n - 1])) || whole(w, toAN))
        add(w, "αν");
}

void step5c(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] tailET = [
        "οδ", "αιρ", "φορ", "ταθ", "διαθ", "σχ", "ενδ", "ευρ",
        "τιθ", "υπερθ", "ραθ", "ενθ", "ροθ", "σθ", "πυρ",
        "αιν", "συνδ", "συν", "συνθ", "χωρ", "πον", "βρ",
        "καθ", "ευθ", "εκθ", "νετ", "ρον", "αρκ", "βαρ", "βολ",
        "ωφελ",
    ];
    static immutable dstring[] wholeET = [
        "αβαρ", "βεν", "εναρ", "αβρ", "αδ", "αθ", "αν", "απλ",
        "βαρον", "ντρ", "σκ", "κοπ", "μπορ", "νιφ", "παγ",
        "παρακαλ", "σερπ", "σκελ", "συρφ", "τοκ", "υ", "δ",
        "εμ", "θαρρ", "θ",
    ];
    cut1(w, "ησετε");
    if (!cut1(w, "ετε"))
        return;
    if ((w.n > 0 && isV2(w.b[w.n - 1])) || tail(w, tailET) || whole(w, wholeET))
        add(w, "ετ");
}

void step5d(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["οντασ", "ωντασ"];
    if (!cut(w, suf))
        return;
    if (w.n == 3 && ends(w, "αρχ"))
        add(w, "οντ");
    else if (ends(w, "κρε"))
        add(w, "ωντ");
}

void step5e(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["ομαστε", "ιομαστε"];
    if (cut(w, suf) && w.n == 2 && ends(w, "ον"))
        add(w, "ομαστ");
}

void step5f(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] first = [
        "π", "απ", "συμπ", "ασυμπ", "ακαταπ", "αμεταμφ",
    ];
    static immutable dstring[] second = [
        "αλ", "αρ", "εκτελ", "ζ", "μ", "ξ", "παρακαλ", "προ", "νισ",
    ];
    if (cut1(w, "ιεστε") && whole(w, first))
        add(w, "ιεστ");
    if (cut1(w, "εστε") && whole(w, second))
        add(w, "ιεστ");
}

void step5g(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] pre = ["ηθηκα", "ηθηκεσ", "ηθηκε"];
    static immutable dstring[] suf = ["ηκα", "ηκεσ", "ηκε"];
    static immutable dstring[] tailIK = [
        "σκωλ", "σκουλ", "ναρθ", "σφ", "οθ", "πιθ",
    ];
    static immutable dstring[] wholeIK = [
        "διαθ", "θ", "παρακαταθ", "προσθ", "συνθ",
    ];
    cut(w, pre);
    if (cut(w, suf) && (tail(w, tailIK) || whole(w, wholeIK)))
        add(w, "ηκ");
}

void step5h(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["ουσα", "ουσεσ", "ουσε"];
    static immutable dstring[] tailOUS = [
        "ποδαρ", "βλεπ", "πανταχ", "φρυδ", "μαντιλ",
        "μαλλ", "κυματ", "λαχ", "ληγ", "φαγ", "ομ", "πρωτ",
    ];
    static immutable dstring[] wholeOUS = [
        "φαρμακ", "χαδ", "αγκ", "αναρρ", "βρομ", "εκλιπ",
        "λαμπιδ", "λεχ", "μ", "πατ", "ρ", "λ", "μεδ", "μεσαζ",
        "υποτειν", "αμ", "αιθ", "ανηκ", "δεσποζ",
        "ενδιαφερ", "δε", "δευτερευ", "καθαρευ", "πλε",
        "τσα",
    ];
    if (cut(w, suf) && (tail(w, tailOUS) || whole(w, wholeOUS)))
        add(w, "ουσ");
}

void step5i(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["αγα", "αγεσ", "αγε"];
    // ψοφ / ναυλοχ match first and keep the stem as it is.
    static immutable dstring[] tailKeep = ["ψοφ", "ναυλοχ"];
    static immutable dstring[] tailAG = [
        "οφ", "πελ", "χορτ", "λλ", "σφ", "ρπ", "φρ", "πρ", "λοχ",
        "σμην",
    ];
    static immutable dstring[] wholeAG = [
        "αβαστ", "πολυφ", "αδηφ", "παμφ", "ρ", "ασπ", "αφ",
        "αμαλ", "αμαλλι", "ανυστ", "απερ", "ασπαρ",
        "αχαρ", "δερβεν", "δροσοπ", "ξεφ", "νεοπ", "νομοτ",
        "ολοπ", "ομοτ", "προστ", "προσωποπ", "συμπ",
        "συντ", "τ", "υποτ", "χαρ", "αειπ", "αιμοστ", "ανυπ",
        "αποτ", "αρτιπ", "διατ", "εν", "επιτ", "κροκαλοπ",
        "σιδηροπ", "λ", "ναυ", "ουλαμ", "ουρ", "π", "τρ", "μ",
    ];
    if (!cut(w, suf))
        return;
    if (ends(w, "κολλ"))
        add(w, "αγ");
    else if (tail(w, tailKeep))
    {
    }
    else if (tail(w, tailAG) || whole(w, wholeAG))
        add(w, "αγ");
}

void step5j(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["ησε", "ησου", "ησα"];
    static immutable dstring[] toIS = [
        "ν", "χερσον", "δωδεκαν", "ερημον", "μεγαλον",
        "επταν",
    ];
    if (cut(w, suf) && whole(w, toIS))
        add(w, "ησ");
}

void step5k(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] toIST = [
        "ασβ", "σβ", "αχρ", "χρ", "απλ", "αειμν", "δυσχρ",
        "ευχρ", "κοινοχρ", "παλιμψ",
    ];
    if (cut1(w, "ηστε") && whole(w, toIST))
        add(w, "ηστ");
}

void step5l(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["ουνε", "ησουνε", "ηθουνε"];
    static immutable dstring[] toOUN = [
        "ν", "ρ", "σπι", "στραβομουτσ", "κακομουτσ",
        "εξων",
    ];
    if (cut(w, suf) && whole(w, toOUN))
        add(w, "ουν");
}

void step5m(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = ["ουμε", "ησουμε", "ηθουμε"];
    static immutable dstring[] toOUM = [
        "παρασουσ", "φ", "χ", "ωριοπλ", "αζ", "αλλοσουσ",
        "ασουσ",
    ];
    if (cut(w, suf) && whole(w, toOUM))
        add(w, "ουμ");
}

// Step 6: -ματα/-ματων/-ματος become -μα; then, if no earlier step fired,
// the generic inflectional endings go.
void step6(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[][] maFrom = [["ματα", "ματων", "ματοσ"]];
    static immutable dstring[] maTo = ["μα"];
    static immutable dstring[] suf = [
        "α", "αγατε", "αγαν", "αει", "αμαι", "αν", "ασ", "ασαι",
        "αται", "αω", "ε", "ει", "εισ", "ειτε", "εσαι", "εσ",
        "εται", "ι", "ιεμαι", "ιεμαστε", "ιεται", "ιεσαι",
        "ιεσαστε", "ιομασταν", "ιομουν", "ιομουνα",
        "ιονταν", "ιοντουσαν", "ιοσασταν", "ιοσαστε",
        "ιοσουν", "ιοσουνα", "ιοταν", "ιουμα", "ιουμαστε",
        "ιουνται", "ιουνταν", "η", "ηδεσ", "ηδων", "ηθει",
        "ηθεισ", "ηθειτε", "ηθηκατε", "ηθηκαν", "ηθουν",
        "ηθω", "ηκατε", "ηκαν", "ησ", "ησαν", "ησατε", "ησει",
        "ησεσ", "ησουν", "ησω", "ο", "οι", "ομαι", "ομασταν",
        "ομουν", "ομουνα", "ονται", "ονταν", "οντουσαν",
        "οσ", "οσασταν", "οσαστε", "οσουν", "οσουνα", "οταν",
        "ου", "ουμαι", "ουμαστε", "ουν", "ουνται", "ουνταν",
        "ουσ", "ουσαν", "ουσατε", "υ", "υσ", "ω", "ων",
    ];
    replace(w, maFrom, maTo);
    if (w.test1)
        cut(w, suf, false);
}

// Step 7: comparative / superlative endings.
void step7(ref W w) @nogc nothrow pure @safe
{
    static immutable dstring[] suf = [
        "εστερ", "εστατ", "οτερ", "οτατ", "υτερ", "υτατ",
        "ωτερ", "ωτατ",
    ];
    cut(w, suf, false);
}
