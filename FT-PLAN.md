# Redis Query Engine (FT.*) + RedisJSON — plano (2026-11-11)

Pedido do user: "o redis lançou extensão de vector — queremos que seja
compatível", escopo **Query Engine completo**. O "vetor do Redis" que LangChain,
LlamaIndex e RedisVL usam é `FT.CREATE ... VECTOR` / `FT.SEARCH ... KNN`, e a
novidade recente é o **`FT.HYBRID`** (desde 8.4: busca texto + vetor com fusão
RRF/LINEAR) e o **SQ8** em HNSW (8.12-RC). Os Vector Sets (`VADD`/`VSIM`) já
estão 53/53 (VECTORS.md) e não mudaram.

Superfície (do `COMMAND LIST` do redis:8.10.2, oráculo de wire): **48 `FT.*`**
(+ `FT.CURSOR|*`, `FT.CONFIG|*`) e **25 `JSON.*`**. Os `_FT.*` são internos do
coordenador de cluster do Redis — fora de escopo.

**CLEAN-ROOM ESTRITO** (mesma regra do vetor): RediSearch e RedisJSON são
RSAL/SSPL/AGPL — nenhum código deles é lido, nem testes do servidor. Fontes:
docs públicas do redis.io, papers/algoritmos públicos (BM25, Porter/Snowball
como ALGORITMOS, double metaphone, HNSW, Vamana, geohash), e o `redis:8`
(docker `vt-redis8`, tem os módulos `search` e `ReJSON`) como **caixa-preta**
para respostas exatas. Tudo in-house; "suportar" = protocolo.

## Arquitetura

- **Índice por shard.** Cada shard indexa só as SUAS chaves (como um nó de
  cluster). A DEFINIÇÃO do índice (FT.CREATE/ALTER/DROPINDEX, aliases, dicts,
  sinônimos) é estado de controle replicado em todo shard (broadcast, como o
  `amqpCtl`). Consulta = scatter-gather nos N shards + merge no shard que
  recebeu (top-K por score/distância/sortkey, totais somados, agregações em 2
  fases: parcial por shard + final). Para o cliente o dreads é **standalone**:
  não exige hashtag por índice (diferente do Redis Cluster).
- **Manutenção extend-only.** Gancho no `notifyKeyspaceEventDb` (já cobre todas
  as escritas, ~95 pontos): marca a chave como suja; no fim do comando, cada chave
  suja que casa com o PREFIX/FILTER de algum índice é re-lida e reindexada
  (HSET/HDEL/DEL/EXPIRE/expired/RENAME/MOVE/FLUSH/JSON.*). Gated por um flag TLS
  "este shard tem índice": **custo zero quando não há índice** (critério de
  sempre: instr/op idêntico no RESP).
- **Persistência / raft.** O AOF e o log do raft já carregam os comandos (as
  definições e as escritas dos documentos). Conteúdo de índice é DERIVADO:
  reconstruído no load por varredura (como o RediSearch faz ao carregar RDB);
  snapshot/rewrite emite as definições depois dos dados. Determinismo: a
  reindexação é função pura do documento; vetores HNSW reaproveitam o grafo
  determinístico do vectorset.
- **Reuso interno:** o HNSW/quantização do `vectorset.d` (FLAT = scan exato,
  HNSW, SQ8 ≈ nosso q8; distâncias L2/IP/COSINE e tipos FLOAT32/64/16,
  BFLOAT16, INT8, UINT8 entram no container); o JSON `@nogc` do `vfilter.d` vira
  a base do parser/AST do RedisJSON.

## Incrementos (cada um: diferencial vs redis:8 + bateria verde + A/B instr/op)

- **F0 — fundação**: registro de índices por shard + broadcast de definição;
  gancho de chave suja; varredura inicial (assíncrona, `percent_indexed`,
  SKIPINITIALSCAN); `FT.CREATE` ON HASH (PREFIX, FILTER básico, SCHEMA com AS);
  `FT.DROPINDEX [DD]`, `FT._LIST`, `FT.INFO`; campos **TAG** (SEPARATOR,
  CASESENSITIVE) e **NUMERIC**; `FT.SEARCH` com `*`, `@tag:{a|b}`,
  `@num:[a b]`, AND/OR/NOT/parênteses, `RETURN`, `NOCONTENT`, `LIMIT`,
  `SORTBY` (+SORTABLE/UNF), `PARAMS`, `DIALECT 2`; RESP2 e RESP3; scatter-gather.
- **F1 — VECTOR** (o que os frameworks de IA usam): FLAT/HNSW (+SQ8), métricas
  L2/IP/COSINE, todos os TYPEs, `KNN` (`AS`, `$YIELD_DISTANCE_AS`,
  `EF_RUNTIME`, `HYBRID_POLICY`/`BATCH_SIZE`), `VECTOR_RANGE` (+`$EPSILON`),
  pré-filtro híbrido, `__<campo>_score`. Aceite extra: suítes de integração do
  **RedisVL** e do **LangChain-redis** rodando contra o dreads (clientes MIT,
  caixa-preta) — ver D-FT2.
- **F2 — TEXT/full-text**: tokenizer Unicode, stopwords (default + custom),
  stemming (D-FT1), índice invertido (freq/offsets/field mask, NOOFFSETS/NOFREQS/
  NOFIELDS/NOHL), frases (SLOP/INORDER), prefixo/sufixo/infixo/wildcard
  (`WITHSUFFIXTRIE`), fuzzy `%..%`, `~` opcional, `=>{$weight;...}`,
  scorers (BM25STD padrão, BM25, TFIDF, TFIDF.DOCNORM, DISMAX, DOCSCORE, HAMMING),
  `WITHSCORES`/`EXPLAINSCORE`, `HIGHLIGHT`/`SUMMARIZE`, `VERBATIM`,
  INKEYS/INFIELDS, PHONETIC (double metaphone en/fr/pt/es), INDEXEMPTY/
  INDEXMISSING, dialetos 1–4 completos.
- **F3 — GEO e GEOSHAPE**: raio (`[lon lat r unit]`, GEOFILTER), WKT
  POINT/POLYGON, WITHIN/CONTAINS/INTERSECTS/DISJOINT, FLAT e SPHERICAL.
- **F4 — FT.AGGREGATE**: LOAD, GROUPBY + todos os REDUCE (incl. COLLECT 8.8,
  QUANTILE, COUNT_DISTINCTISH via HLL), APPLY (linguagem de expressões: aritmética,
  string, data/hora, geodistance), FILTER, SORTBY MAX, LIMIT, ADDSCORES,
  `WITHCURSOR` + `FT.CURSOR READ/DEL/GC`; agregação em 2 fases entre shards.
- **F5 — FT.HYBRID**: SEARCH + VSIM (KNN/RANGE, FILTER/POLICY), COMBINE RRF
  (CONSTANT 60, WINDOW 20) e LINEAR (ALPHA/BETA), YIELD_SCORE_AS, LOAD/GROUPBY/
  APPLY/SORTBY/NOSORT/FILTER, EXPLAINSCORE (formato exato), RESP3 com
  `execution_time`/`warnings`.
- **F6 — RedisJSON**: tipo `json` nativo (árvore @nogc, KeyspaceAllocator),
  os 25 `JSON.*`, caminho legado e JSONPath (descida recursiva, slices, uniões,
  filtros `?()` com regex e funções 8.10), FPHA, profundidade 128; e
  `FT.CREATE ON JSON` (multi-valor, arrays de TAG/NUMERIC/VECTOR, DIALECT 3
  devolvendo arrays).
- **F7 — o resto**: FT.ALTER, aliases (ALIASADD/DEL/UPDATE/LIST), SYNUPDATE/
  SYNDUMP/SYNADD, DICTADD/DEL/DUMP, SPELLCHECK, SUGADD/GET/DEL/LEN (fuzzy),
  TAGVALS, EXPLAIN/EXPLAINCLI (texto do plano exato), PROFILE, FT.CONFIG
  GET/SET/HELP, TEMPORARY, LANGUAGE/LANGUAGE_FIELD/SCORE_FIELD/PAYLOAD_FIELD,
  FILTER de índice com a linguagem de expressões, SVS-VAMANA (grafo Vamana
  in-house; COMPRESSION = SQ8 global como no Redis OSS), comandos legados
  (FT.ADD/FT.GET/FT.MGET/FT.DEL/FT.DROP/FT.SAFEADD).
- **F8 — escala**: vecbench/bench de full-text vs redis:8 (QPS, recall,
  memória, build), consultas multi-shard, lazyfree de índices, raft 3 nós.

## Estado

**F0 — feito (2026-11-12).** `source/dreads/ftindex.d` + ganchos em notify/obj/
server/aof/replicator. `test/conformance/ft_diff.py`: **454 checagens, 0 diferenças**
contra o redis:8 em `--shards 1` e `--shards 4` (RESP2 e RESP3, manutenção
após HSET/HDEL/DEL/RENAME/SET/HINCRBY/MULTI, DROPINDEX DD). Persistência: AOF
(restart, DD reaplicado, BGREWRITEAOF re-emite o FT.CREATE literal), raft 3 nós
s1/s4 (réplicas, snapshot instalado em seguidor, restart do cluster).
`source/tests/ftindex_tests.d` (dub test 619/619). A/B instr/op (LDC release,
sem índice): SET 2178→**2150**, GET 2052→2052, INCR 2269→**2245** — o teste do
gate de notificação agora é `pragma(inline, true)` em todo ponto de chamada e o
resto fica fora de linha (antes dependia do inliner, e engordar o corpo custava
+3 no INCR). Bateria: run-conformance (5 skins) PASS, vector 53/53 s1/s4.

Fatos do wire (redis 8.10.2) que o F0 segue:
- Search indexa **só o db 0**.
- Doc com NUMERIC inválido fica FORA do índice (`hash_indexing_failures`,
  `SEARCH_NUMERIC_VALUE_INVALID Invalid numeric value: '<v>'`); hash sem nenhum
  campo do schema ENTRA.
- Dialeto 1: OR liga mais forte que AND; depois de uma expressão TAG, `|` só
  aceita termo (`@t:{a} | @u:{b}` é erro de sintaxe). Dialeto 2+: AND mais forte;
  `@n>1`, `@n == 2`, `@n:[2]`, `$param`, tag entre aspas; campo desconhecido e
  campo do tipo errado são ERRO (no 1: resultado vazio).
- `*` só vale como consulta inteira (no 2+ também `(*)`); prefixo de TAG exige 2
  chars (MINPREFIX); `{ a }` é aparado; dialeto 1 aceita `{` sem fechar.
- "near" dos erros de sintaxe = texto do último token que tinha texto.
- Strings de rótulo/nome em FT.INFO/_LIST são SIMPLE strings (RESP2 também);
  `_LIST` em RESP3 é set; chave de erro sempre bulk.
- SORTBY: ausentes no fim nas duas direções; empate pela ordem de indexação,
  invertida no DESC (dreads: sequência global `gFtSeq`, vale entre shards);
  NUMERIC não-SORTABLE ordena por valor mas WITHSORTKEYS mostra `$<texto>`;
  TAG SORTABLE sem UNF ordena/mostra minúsculo; com SORTBY o campo vem primeiro
  (a ordem dos demais no redis:8 nem é estável).
- WITHSCORES sem TEXT: `nan`. RETURN 0 = NOCONTENT. RETURN de NUMERIC SORTABLE
  devolve o número normalizado (`1e3` → `1000`).

**F1 — feito (2026-11-12).** Campos `VECTOR` (FLAT/HNSW, os 6 TYPEs, L2/IP/COSINE)
sobre o HNSW do `vectorset.d` (o laço quente instanciado por métrica em tempo de
compilação: o caminho dos vector sets não ganhou nenhum teste — VSIM idêntico,
VADD +0,001%). `KNN` (k/$k, EF_RUNTIME, HYBRID_POLICY, BATCH_SIZE, AS,
`=>{$YIELD_DISTANCE_AS}`), `VECTOR_RANGE` (+$EPSILON, YIELD), pré-filtro híbrido
(varre exato quando o filtro é seletivo, senão anda no grafo filtrado — custo
medido), scatter-gather (cada shard manda seus k, o roteador fica com o k global).
`test/conformance/ft_vec_diff.py`: **2412 checagens, 0 diferenças** s1/s4.
Persistência: `test/ft_vec_persist.py` (AOF restart/rewrite, raft réplicas/
snapshot/restart, s1/s4). Bench em VECTORS.md (`bench/vector/ftbench.py`).

Fatos do wire (redis 8.10.2) que o F1 segue:
- KNN sem SORTBY volta em ORDEM DE INDEXAÇÃO em todo dialeto (não por distância);
  `WITHSCORES` = `0`; o campo de distância (`__<campo>_score`, AS, YIELD) vem
  PRIMEIRO, `%.12g`; com SORTBY de outro campo: distância, campo do sort, resto.
- Filtro antes do `=>[`: `*`, um átomo ou um grupo entre parênteses; `A B=>[`,
  `-A=>[` são erro "offset (= +2) near >[". Dialeto 1: KNN é erro.
- Distâncias por TYPE: FLOAT32 em float (COSINE: norma em double, divisão em
  float); FLOAT16/BFLOAT16: normalizado e ARREDONDADO ao tipo (bf16 RNE);
  FLOAT64 todo em double; INT8/UINT8 COSINE = 1 − dot/(|a|·|b|) nos inteiros. A
  ordem de soma do redis:8 é SIMD (8 lanes AVX2 p/ f16) e depende da CPU — o
  dreads soma em ordem (determinístico p/ raft); dígitos iguais até ~8 dims.
- VECTOR_RANGE em HNSW no redis:8 é aproximado (perde docs no raio); FLAT
  rejeita EF_RUNTIME/EPSILON ("Invalid option"); EPSILON 0 é aceito no CREATE.
- **FLUSHDB (qualquer db) e FLUSHALL apagam as DEFINIÇÕES de índice** (o F0
  só esvaziava os documentos — corrigido no F1).

Achados fora do FT (RESP), no aceite com RedisVL:
- `CLIENT SETINFO` sempre respondia "Unrecognized option" (comparação com
  literal minúsculo) — corrigido.
- O glob do dreads só entendia `*` e `?` — implementado o glob completo
  (`[...]`, `[^...]`, faixas, `\`) em `cd238b6`, por decisão do usuário
  (2026-11-12); `test/conformance/glob_diff.py`: 0 diferenças s1/s4.

Aceite D-FT2: RedisVL 0.32 e langchain-redis 0.2.6 rodados contra o dreads —
tudo que depende só de TAG/NUMERIC/VECTOR passa (incl. o uso real da API:
VectorQuery/RangeQuery/filtros, idêntico ao redis:8 salvo os casos acima); o
restante falha por TEXT (F2), ON JSON (F6) e FT.AGGREGATE (F4) — o LangChain
SEMPRE cria um campo TEXT (`content`), então ele só roda a partir do F2.
Depois do F2: nenhuma falha de RedisVL/LangChain vem de TEXT; as restantes são
GEO (F3), FT.AGGREGATE (F4), ON JSON/JSON.* (F6) e FT.ALTER/aliases (F7).

**F2 — núcleo de TEXT feito (2026-11-12).** Campos `TEXT` (WEIGHT, NOSTEM,
SORTABLE/UNF, NOINDEX), tokenizer e minúsculas Unicode, stopwords (padrão e
`STOPWORDS n ...`, `stopwords_list` no FT.INFO), stemmer inglês Porter2 (escrito a
partir da descrição pública do algoritmo; 0 diferenças em 51.184 palavras contra o
`+stem` do FT.EXPLAIN), índice invertido por shard (postings com remoção
preguiçosa por geração + índice direto com posições), consultas de texto nos dois
dialetos (termos e expansão de stem, frases, SLOP/INORDER e `$slop`/`$inorder`,
prefixo/sufixo/infixo, fuzzy 1–3, `~`, `-`, modificadores `@a|b:`, `=>{$weight}`,
VERBATIM, NOSTOPWORDS, INFIELDS), os scorers BM25STD (padrão), BM25STD.NORM,
BM25STD.TANH, TFIDF, TFIDF.DOCNORM, BM25, DISMAX, DOCSCORE (HAMMING = 0: sem
payloads), WITHSCORES no formato exato do redis:8 (Grisu2 próprio, `dtoa.d`: 0
diferenças em 300 mil doubles contra o ZSCORE do redis:8), ordenação por score
(empate = ordem de indexação), FT.EXPLAIN / FT.EXPLAINCLI. Sharded: a busca de texto
faz duas fases (estatísticas globais de cada shard — docs, comprimento, df por
termo e por valor de TAG — e depois a consulta com elas), e o roteador ordena os
campos dos documentos e escreve chave/score. `test/conformance/ft_text_diff.py`
(corpus e consultas aleatórios, ~2.700 checagens por semente, EXPLAIN byte a byte,
ordem e texto exato dos scores): s1 e s4 empatam com o redis:8 salvo as
divergências abaixo; ft_diff 454/0 e ft_vec_diff 2412/0 seguem em s1/s4.

Fatos do wire (redis 8.10.2) que o F2 segue:
- BM25STD: `w·idf·F·(k1+1) / (F + k1·(1 − b + b·len/avg))` avaliado da esquerda
  para a direita, `k1 = 1.2f` (float!), `b = 0.75`, `idf = log(1 + (N−n+0.5)/(n+0.5))`;
  F = Σ ocorrências × WEIGHT (o `+stem` conta ocorrências cruas); comprimento do
  documento = Σ tokens × WEIGHT; **WEIGHT efetivo é inteiro, mínimo 1** (0.5→1,
  2.5→2). N = documentos do índice (com ou sem texto). Sem campo TEXT: média 0 ⇒
  score `nan` (é daí que vinha o `nan` do F0). TAG pontua como termo de F=1;
  NUMERIC é 0 no BM25STD e “frequência 1” nos scorers clássicos; `*` = termo de
  IDF 1. Interseção soma os filhos do menor para o maior (estimativa de
  tamanho) — o último bit depende disso.
- Separadores do documento: TAB, espaço e `!"#$%&'()*+,-./:;<=>?@[]^``{|}~` (não
  `\n`, não `_`); `\` escapa. Minúsculas por code point (`İ`→`i̇`, `ß` fica).
  Stopword não ocupa posição. O documento só grava `+stem` de tokens com ≥ 4
  bytes; a consulta sempre expande (`UNION{w, +stem, stem}`). Posições correm em
  ordem de schema através dos campos (frase atravessa campos).
- Consulta: números `-?d+(.d+)?`/`inf` são um termo (`-3` não é negação; no dialeto
  2 não têm stem); stopwords somem já no parse; no dialeto 1 a precedência é a
  de um parser shift-reduce: `~` < frase < `-` < termo/`(`/`@` < AND < `@f:` < `|`,
  termos consecutivos se agrupam, `=>{}` vale para o operando do topo, e depois de
  `@tag:{..}|` só cabe palavra (que entra na lista da TAG); no dialeto 2 número,
  prefixo, sufixo e fuzzy “grudam” no átomo anterior antes do `-`/`~`, o AND
  absorve o grupo da direita anexando no fim, e uma união de ≥2 membros de texto
  não aceita `@campo` como membro. Modificadores aninhados intersectam (`@NULL:`).
- Frase no dialeto 1: stopword é erro de sintaxe salvo depois de duas palavras
  (aí é descartada); no dialeto 2 fica na frase. Termo repetido pode reusar a
  mesma posição (`"dog dog"` casa um `dog`).
- Expansões (prefixo/sufixo/infixo/fuzzy) pontuam só o PRIMEIRO termo (ordem do
  dicionário) que contém o documento, e uma expansão a um único termo perde o
  `$weight`; fuzzy é Levenshtein por code point e alcança os `+stem`.
- `~` (OPTIONAL) impõe peso 1 ao filho efetivo (após colapsar uniões com um só
  filho não vazio).
- Campos do documento na resposta: um lookup compartilhado pela resposta inteira
  (cada campo entra onde foi visto primeiro, percorrendo os documentos na ordem
  da resposta) — vale também para os docs sem TEXT (o F0 seguia a ordem do hash).
- TFIDF: `Σ w·F·logb(1+N/n) × docscore / maxfreq / slop`; DOCNORM divide pelo
  comprimento; BM25 antigo usa só o comprimento médio (b = 0.5); TANH =
  `tanh(score/4)` na forma expm1 clássica; NORM divide pelo maior score.
- `FT.CREATE ... TEXT WEIGHT` sem valor derruba o redis:8 (bug deles); o dreads
  responde erro.

Divergências conhecidas do F2 (documentadas):
- Termo que pontua numa expansão quando o documento tem vários: o redis:8 segue o
  estado interno do seu iterador (heap) em alguns casos; o dreads usa sempre o
  primeiro do dicionário (resultado e conjunto iguais; só o score desses docs).
- SLOP/INORDER com TAG/NUMERIC na interseção: o redis:8 depende de como sua
  árvore numérica particiona a faixa; o dreads deixa TAG/NUMERIC fora da janela.
- `df` estável: o redis:8 conta documentos apagados até o fork-GC rodar; o dreads
  usa sempre os vivos (= redis:8 depois do GC).
- TFIDF/BM25 legados com ≥3 termos: o "slop" do redis:8 segue o percurso dos
  registros dele; o dreads usa a menor janela.
- Depois de um restart o índice é reconstruído na ordem do keyspace: empates de
  score podem trocar de ordem (o redis:8 reindexa na ordem do AOF).
- `num_terms` do FT.INFO em modo sharded é a soma por shard.
- PHONETIC e LANGUAGE ≠ english: erro explícito (F2b/F2c); HIGHLIGHT/SUMMARIZE e
  EXPLAINSCORE: aceitos/ignorados (F2b).

Achado colateral (RESP, não mudado — pede decisão): o ZSCORE/ZINCRBY do dreads
formata double com `%.17g` (`0.1` → `0.10000000000000001`); o redis:8 usa Grisu2
(`0.1`). O formatador exato agora existe (`dtoa.d`).

Divergências conhecidas (por design / adiado):
- Índice construído de forma síncrona no FT.CREATE (o Redis indexa em background;
  `percent_indexed` é sempre 1).
- Tamanhos de memória do FT.INFO são estimativas do layout próprio.
- Sharded: FT.SEARCH dentro de MULTI/Lua vê só o shard local (o scatter-gather é
  do caminho normal de comando).
- DIALECT 4: o Redis reporta `total` diferente (otimização dele); não emulado.
- Tipos GEO/GEOSHAPE, ON JSON e SVS-VAMANA: recusados com erro explícito
  até F3/F6/F7.
- Build do índice vetorial mais lento que o redis:8 (ele insere no HNSW em
  threads de fundo; o dreads paraleliza por shard) — F8.

## Decisões (user, 2026-11-11)

- **D-FT1 — stemming: os 31 idiomas** da doc, implementados a partir dos
  algoritmos públicos (Porter2 / família Snowball, como ALGORITMOS — sem copiar
  código gerado). Atenção: `chinese` no Redis não é stemming, é SEGMENTAÇÃO de
  palavras (tokenizer Friso), que depende de dicionário — tratado à parte no F2
  (dicionário de domínio público ou do próprio usuário).
- **D-FT2 — sim**: suítes de integração do RedisVL e do langchain-redis (MIT,
  clientes) como aceite, rodando contra o dreads.
- **D-FT3 — transparente**: o dreads responde como standalone (scatter-gather
  interno); nenhuma exigência de hashtag por índice.
- **D-FT4 — DIALECT padrão 1** (como o wire), configurável por
  `FT.CONFIG SET DEFAULT_DIALECT`.

## Fora de escopo

`_FT.*` (protocolo interno do coordenador do Redis Cluster), otimizações
proprietárias da Intel (LVQ/LeanVec reais — o Redis OSS também cai para SQ8),
armazenamento em disco/Flex (`RERANK` é recusado em RAM, como no 8.12).

## Bateria

`dub test`; `test/conformance/ft_diff.py` (diferencial de FT.* contra redis:8:
respostas idênticas, módulo ordenação documentada); `json_diff.py`; RedisVL /
langchain-redis (D-FT2); `vector_conformance.py` e `run-conformance.sh` sem
regressão; A/B instr/op do RESP com e sem índice criado.
