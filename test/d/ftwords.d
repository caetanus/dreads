/// Words for the stemmers, in every LANGUAGE. No dictionary: real words with their inflections
/// where one gave some, and made-up ones, a few syllables in the language's own letters before one
/// or two of the endings (or after one of the prefixes) that our stemmers know. Those are read out
/// of the stemmers' source at compile time, so that a rule added there is tried here.
module ftwords;

import ftdiff;
import std.string : lineSplitter;
import std.uni : isAlpha, isLower, isMark, toLower, unicode;
import std.utf : validate;

/// The languages, each with some real words.
enum string[string] REAL = [
    "arabic": "الكتاب والكتاب كتابها مدرسة المدارس مدرسون يكتبون سيكتبون كتبت مكتبة المكتبات بالبيت بيوتهم الأولاد استخدام يستخدمون",
    "armenian": "գիրք գրքեր գրքերը մարդիկ մարդկանց երեխաներ երեխաների գնացի գնում եմ քաղաքը քաղաքներից սիրում սիրել տներում",
    "basque": "etxea etxeak etxeetan etxera mendia mendiak mendietatik liburuak liburua gizonak emakumea emakumeari ikaslearen zuhaitzetan",
    "catalan": "casa cases cantar cantava cantaria nacional nacionalitat ràpidament llibre llibres vivien correrà dormint feliçment organitzacions",
    "danish": "huset husene bøger bogen børnene løbende arbejder arbejdet mulighed muligheder venlige venligst kvinderne fortællingen",
    "dutch": "huizen boeken lopende werkelijkheid mogelijkheden kinderen vriendelijk gelopen vrouwen maken gemaakt zekerheid geweldige lichamelijk",
    "english": "running runner generously nationality happily relational conditional hopefulness electricity adjustable dying skies news proceed",
    "finnish": "talo talossa taloissa talojen kirjat kirjoittaa kirjoittanut ystävällisesti kaupungissa kaupungeista lapsille olemme juoksemaan",
    "french": "maisons nationalité heureusement finissaient mangerions continuellement chevaux beautés parlaient organisation vivement grande",
    "german": "häuser freundlichkeit schönsten möglichkeiten arbeitende gelaufen kindern bücher zeitungen verständnis freundlich straßen",
    "greek": "σπίτι σπίτια βιβλία βιβλίων άνθρωποι ανθρώπων έγραφα γράψαμε μεγαλύτερος αγαπούσαμε καλύτερα παιδιά ελληνικός θάλασσες",
    "hindi": "किताब किताबें किताबों लड़का लड़के लड़कियाँ लड़कियों करता करते करूँगा जाएंगे पढ़ना पढ़ाई घरों",
    "hungarian": "házak házakban könyveket könyveim gyerekeknek szépség városból városokhoz barátaimmal olvastam embereknek kertjeinkben",
    "indonesian": "membaca bacaan dibacakan pembacaan bermainlah mainannya perjalanan berjalan penulisnya menuliskan kebersihan terbesar bukuku",
    "irish": "leabhar leabhair leabharlann teach dtithe mbord gcathair fhear buachaillí scoileanna déanamh bheannacht rachaidh éireannach",
    "italian": "case cantare cantavano nazionale nazionalità velocemente libri dormendo parlandogli organizzazione amichevoli finirebbero",
    "lithuanian": "namas namai namuose knyga knygų knygomis žmonės žmonėms einantis dirbame gražiausias miestuose vaikams skaitydamas",
    "nepali": "किताब किताबहरू किताबहरूको घरमा घरहरूबाट मान्छेले गर्छन् गर्दै गरेको जान्छु पढ्नु केटाहरूलाई",
    "norwegian": "huset husene bøkene barna løpende arbeidet mulighetene vennlige kvinnene fortellingen hemmelighet lesere",
    "portuguese": "casas cantar cantávamos nacionalidade rapidamente livros felicidade dormindo organizações amigáveis correram cafés",
    "romanian": "casele cântând naționalitate cărțile frumoasele oamenilor copiilor vorbeau organizațiile fericire mergeam",
    "russian": "книги книгами домов читающий прочитавшись красивейший национальность бегали ездила свободного",
    "serbian": "kuće kućama knjige knjigama lepši radili pevajući nacionalnost књиге књигама радили лепши певајући кућама",
    "spanish": "casas cantar cantábamos nacionalidad rápidamente libros felicidad durmiendo dándoselo organizaciones corrieron amigable",
    "swedish": "huset husen böckerna barnen löpande arbetet möjligheterna vänliga kvinnorna berättelsen hemlighet friskt",
    "tamil": "வீடு வீடுகள் வீட்டில் புத்தகம் புத்தகங்கள் புத்தகங்களை மரங்கள் பள்ளிக்கு செய்கிறான் வந்தார்கள்",
    "turkish": "evler evlerimizde kitaplar kitaplarımı çocuklarının gözlükçü okuyordum güzelmiş arkadaşlarımızdan şehirlerden kitabı",
    "yiddish": "הויז הייזער ביכער קינדער געשריבן געלאפן שיינקייט פריינדלעך ארבעטער מעגלעכקייט באקומען אויפגעשטאנען",
];

/// Endings (for arabic, beginnings too) of those whose stemmers have theirs in another notation.
private enum string[string] ENDS = [
    "arabic": "ال وال بال كال لل و ف ب ل س ها هم هن نا كم كن ه ك ي ون ين ان ات ة ية وا تم ت ن ته تها",
    "hindi": "ों ें ी े ा ो ि ु ू ियाँ ियों ियां ता ते ती ना ने नी कर ाओ ाएगी ाएगा ाऊंगा ेगा ेगी ूंगा ाना ाने ाया ाई ाता ाते ाती ेंगे ुओं ुआ",
    "nepali": "हरू हरूको हरूले को का की ले लाई बाट मा सँग संग देखि पनि छ छन् छु छौं एको एका ने नेछ दै नु न् यो थ्यो एर इन् ला लान् ियो ेको ेका ेर ्नु ्छ ्छन् ्यो ्दै",
    "tamil": "கள் ங்கள் களை களில் ை ில் ுக்கு க்கு ால் ுடன் ிலிருந்து ின் ும் உடைய கிறது கிறான் கிறார்கள் ந்தது ந்தார்கள் த்தது ப்பட்ட ான ாக ோடு வது மை ட்டு ா ே",
];

/// ditto, only the names, always in the same order
string[] languages() { return REAL.keys.sort.array; }

private string source(string lang)
{
    static foreach (l; REAL.keys.sort)
        static if (l != "english")
            if (lang == l)
                return import(l ~ ".d");
    return `"s" "es" "ed" "edly" "ing" "ingly" "ies" "ness" "fulness" "ousness" "iveness" "ational" "tional" "ization" "ation" "ator"
        "alism" "aliti" "ality" "alli" "fully" "ously" "ivity" "bility" "bly" "logi" "logy" "enci" "anci" "izer" "ement" "ment" "ent"
        "ism" "ate" "ive" "ize" "icate" "iciti" "ical" "able" "ible" "ance" "ence" "er" "ic" "al" "ion" "e" "ll" "y" "li"
        'a' 'e' 'i' 'o' 'u' 'y' 'b' 'c' 'd' 'f' 'g' 'h' 'k' 'l' 'm' 'n' 'p' 'r' 's' 't' 'v' 'w' 'x'`;
}

private bool letter(dchar c) { return isAlpha(c) || isMark(c); }

/// `n` words of a language.
string[] vocabulary(ref Rnd r, string lang, int n)
{
    import std.regex : ctRegex, matchAll;

    // The letters: those between single quotes, by code point, or in an ending; the endings:
    // whatever is between double quotes and could be the end of a word.
    enum VOWELS = "aeiouyàáâãäåæèéêëìíîïòóôõöøùúûüőűįųėāēīōūăıаеиоуыэюяєіїαεηιουωάέήίόύώաեէըիոօև"d;
    bool[dchar] vowels, others;
    bool[string] ends;
    immutable latin = !lang.among("arabic", "armenian", "greek", "hindi", "nepali", "russian", "tamil", "yiddish");
    void take(dchar c)
    {
        if (!letter(c) || c != toLower(c) || !latin && c < 0x80)
            return;
        if (VOWELS.canFind(c))
            vowels[c] = true;
        else
            others[c] = true;
    }

    if (auto known = lang in ENDS)
        foreach (w; (*known).split(" "))
        {
            ends[w] = true;
            w.each!take;
        }
    foreach (l; source(lang).lineSplitter)
    {
        if (l.strip!(c => c == ' ').startsWith("//"))
            continue;
        foreach (m; l.matchAll(ctRegex!`'(.)'`))
            take(m[1].front);
        foreach (m; l.matchAll(ctRegex!`(?:0x|\\u)([0-9A-Fa-f]{4})\b`))
            take(cast(dchar) m[1].to!uint(16));
        foreach (m; l.matchAll(ctRegex!`"([^"\\]+)"`))
            if (m[1].all!(c => letter(c) && c == toLower(c)) && (latin || m[1].all!(c => c >= 0x80)))
            {
                ends[m[1]] = true;
                m[1].each!take;
            }
    }
    foreach (c; REAL[lang])
        take(c);
    if (latin)
        "bdfgklmnprstvaeiou".each!take;

    auto v = vowels.keys.sort.array, o = others.keys.sort.array, e = ends.keys.sort.array, real_ = REAL[lang].split(" ");
    string made()
    {
        dstring s;
        foreach (_; 0 .. r.between(1, 3))
        {
            if (o.length)
                s ~= r.one(o);
            if (v.length)
                s ~= r.one(v);
            if (o.length && r.chance(0.4))
                s ~= r.one(o);
        }
        auto w = s.to!string;
        if (e.length)
        {
            w ~= r.one(e) ~ (r.chance(0.3) ? r.one(e) : "");
            if (r.chance(0.1))
                w = r.one(e) ~ w;
        }
        return w;
    }

    auto words = real_;
    // (a real word with one of the endings, or cut short, is another)
    foreach (w; real_)
        foreach (_; 0 .. 2)
            words ~= e.length ? w ~ r.one(e) : w.to!dstring[0 .. $ - 1].to!string;
    while (words.length < n)
        words ~= made();
    return words[0 .. n];
}
