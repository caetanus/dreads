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

**Aceite final pós-F7 (2026-11-20, `143d162`, s1).** Mesma suíte nos dois
servidores, sem test_mcp/test_vectorizers/test_rerankers (APIs externas),
embeddings na CPU (`CUDA_VISIBLE_DEVICES=`):
- RedisVL 0.32.0 (796 testes): **0 falhas no dreads**; 723 passam, o resto é
  skip (chaves de API). No redis:8 falham 32 — quase todas a corrida do
  indexador assíncrono dele (consulta logo após o HSET); todas passam no dreads.
- langchain-redis 0.2.6: **0 falhas só no dreads**; 12 falham só no redis:8; 43
  falham nos dois (fixture da própria suíte: `'dict' object has no attribute
  'index'`).
- Ajuste só do lado do teste (plugin pytest, nada muda no fio): o dreads
  anuncia `redis_version 7.4.0` e responde `MODULE LIST` vazio; o RedisVL exige
  ≥ 8.4 para FT.HYBRID e o módulo `search` ≥ 2.8.10 para SVS-VAMANA. Anunciar
  versão/módulos no fio é mudança de comportamento RESP — decisão do usuário.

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
  registros dele; o dreads usa a menor janela. (F2b: grande parte disso era a
  ORDEM — a interseção percorre os filhos por estimativa — e os filhos sem
  distância; corrigido, ver PHONETIC.)
- Depois de um restart o índice é reconstruído na ordem do keyspace: empates de
  score podem trocar de ordem (o redis:8 reindexa na ordem do AOF).
- `num_terms` do FT.INFO em modo sharded é a soma por shard.
- LANGUAGE: feito no F2c (28 stemmers; chinês sem segmentação — pendente).
  PHONETIC, HIGHLIGHT/SUMMARIZE e EXPLAINSCORE: feitos no F2b.

**F4 — FT.AGGREGATE feito (2026-11-12).** `source/dreads/ftagg.d`:
FT.AGGREGATE (LOAD n/`*`/AS/`@__key`, APPLY, FILTER, GROUPBY com COUNT,
COUNT_DISTINCT, COUNT_DISTINCTISH, SUM, MIN, MAX, AVG, STDDEV, QUANTILE, TOLIST,
FIRST_VALUE [BY], RANDOM_SAMPLE, COLLECT 8.8; SORTBY/MAX, LIMIT, ADDSCORES,
SCORER, WITHSCORES, VERBATIM, PARAMS, DIALECT, KNN/VECTOR_RANGE com distâncias),
a linguagem de expressões inteira (32 funções) e FT.CURSOR READ/DEL/GC. O estágio
de consulta é o do FT.SEARCH (`ftindex.ftAggMatch`); cada valor que o pipeline
vai ler de um documento é extraído na raiz, e o pipeline é uma cadeia de
processadores pull — a forma do redis:8, porque o `total` e as linhas que um erro
deixa passar dependem dela. Sharded: o roteador parseia o mesmo plano, cada shard
extrai suas linhas (`dreads.ftaggpart`), o roteador as junta na ordem da raiz
(sequência de indexação; distância num KNN, que guarda os k globais) e roda o
pipeline uma vez; ADDSCORES usa as estatísticas globais em duas fases (como o
FT.SEARCH de texto). `test/conformance/ft_agg_diff.py`: pipelines aleatórios
(corpus, LOAD/APPLY/FILTER/GROUPBY/SORTBY/LIMIT, cursores, RESP3, erros) —
~700 checagens por semente, 0 a 2 diferenças em s1 e s4, todas dependentes da
ordem de hash dos grupos do redis:8 (ver abaixo). `dub test` 623/623 (teste
`ft.aggregate`), conformidade `--quick` PASS, A/B instr/op RESP SET/GET/INCR
2150/2051/2246 (= F2). RedisVL: nenhuma falha vem de agregação — mas o fixture
dos testes de agregação usa GEO, então eles só rodam com o F3.

Fatos do wire (redis 8.10.2) que o F4 segue:
- `total` (RESP2) = um contador: a raiz soma cada linha, FILTER desconta o que
  descarta, GROUPBY o redefine para o nº de grupos; é lido quando a 1ª linha
  chega à resposta (no fim, se nenhuma chega). RESP3: lido no fim, e o erro que
  encerrou as linhas vira `warning`. Sem LOAD/SORTBY/GROUPBY o total costuma ser 1.
- Um erro de avaliação (propriedade ausente, número inválido, comparar texto com
  número) ENCERRA as linhas; é a resposta só se nenhuma linha saiu. LOAD, SORTBY e
  GROUPBY bufferizam: um erro durante o enchimento perde o lote (vira a resposta).
- LOAD só é estágio se ler o documento (campo SORTABLE NUMERIC/UNF, ou já lido
  antes por GROUPBY/SORTBY/REDUCE, não lê — exceto depois de um `LOAD *`). O 1º
  lote do LOAD tem `off+num` linhas se um LIMIT com offset vem depois; os
  seguintes leem tudo. Cursor: lotes do tamanho de COUNT.
- SORTBY e LIMIT de um mesmo segmento (entre GROUPBYs) viram UM estágio, na
  posição do primeiro; 2 SORTBY = erro; MAX depois de LIMIT troca o `num`;
  `MAX 0` = o default (10); `LIMIT 0 0` = só contar (aí o SORTBY nem é resolvido);
  `LIMIT x 0` com x>0 = SEARCH_LIMIT_OVER. Empate: ordem de chegada, invertida
  quando a ÚLTIMA chave é DESC; ausente vai ao fim nos dois sentidos; NULL é o menor.
- Colunas de uma linha = slots na ordem em que o PLANO os usa (distâncias e
  `__score` primeiro); `LOAD *` cria os campos desconhecidos na ordem em que as
  linhas passam, e troca os valores de campos do documento pelo texto cru.
- Valores: NUMERIC (SORTABLE ou LOAD) vira número; TAG/TEXT SORTABLE sem UNF
  vale o valor normalizado (minúsculo) até um LOAD trazer o texto cru. Números:
  inteiro (cabendo em long) por extenso, senão `%.12g`; nan com sinal (`-nan`).
- Expressões: `||` < `&&` < `!` < comparações (não-associativas) < `+ -` <
  `* / %` < `^` (à direita); `+N`/`-N` colados são LITERAIS (`1+2` é erro);
  `!!x` = x; caracteres desconhecidos são pulados; erro "Syntax error at offset
  N near 'último literal'". Propriedade ausente lida ANTES do LOAD que a lê:
  "...for (null)".
- Reducers: ausentes são ignorados (SUM/AVG de nada = nan; MIN/MAX começam no 1º
  valor, nan gruda); COUNT_DISTINCT ignora NULL, TOLIST não; FIRST_VALUE BY: a
  1ª linha dá o valor, o 1º BY visto só vira referência, depois troca quem tiver
  BY melhor; QUANTILE = rank ceil(q·n) (exato até onde o stream do redis:8 o é).
  Alias padrão `__generated_alias<fn><args>` minúsculo, sem `@`, args por vírgula.
- KNN no aggregate sai por distância (VECTOR_RANGE: ordem de indexação); um KNN
  com filtro de texto pontua o filtro (no FT.SEARCH também: ele dava 0 —
  corrigido no F4, com as estatísticas globais em sharded).
- Cursor: o contador zera a cada READ; um erro adiado sai no READ seguinte.

Divergências conhecidas do F4 (documentadas):
- Ordem de saída dos grupos (e de TOLIST): o redis:8 segue o hash interno dele; o
  dreads, a ordem de chegada. O conjunto é o mesmo; o que depende da ordem também
  diverge (FIRST_VALUE/TOLIST sobre grupos, LIMIT/MAX sobre grupos empatados, qual
  erro aparece primeiro).
- COUNT_DISTINCTISH: o dreads conta exato (o redis:8 estima com HyperLogLog).
  QUANTILE em grupos grandes: exato no dreads (o redis:8 usa um stream aproximado).
- `total` das páginas de cursor com LOAD: o redis:8 dimensiona cada lote pelo que
  aquele READ precisa; as linhas são as mesmas.
- BM25STD.NORM no aggregate: o redis:8 reordena as linhas; o dreads mantém a raiz.
- `geodistance` com 3 argumentos numéricos (geohash): NULL no dreads. (Com texto
  + 2 números, ou separador espaço, segue a gramática do GEO desde o F3.)
- RANDOM_SAMPLE: amostra própria (aleatória nos dois).

**F3 — GEO e GEOSHAPE feitos (2026-11-13).** `source/dreads/ftgeo.d` (gramática
do valor GEO, célula geohash, distância; leitor WKT, validação, predicados planos
e esféricos) + `ftindex.d` (campos GEO/GEOSHAPE, `@f:[lon lat raio unidade]`,
GEOFILTER, `@f:[WITHIN|CONTAINS|INTERSECTS|DISJOINT $wkt]`, `ismissing(@f)`).
Harnesses `test/conformance/ft_geo_diff.py` (989 checagens, 0 diferenças s1/s4;
pontos a centímetros da borda dos círculos) e `ft_shape_diff.py` (970 checagens
por semente, polígonos côncavos com buracos, FLAT e SPHERICAL; 0 diferenças s1/s4
salvo o abaixo). RedisVL: os testes de agregação (fixture com GEO) passam todos;
restam só ON JSON (F6) e FT.ALIASADD (F7).

Fatos do wire (redis 8.10.2) que o F3 segue:
- GEO: o valor parte no PRIMEIRO `,` ou ` `; cada lado sem espaço Unicode nas
  pontas e um float completo (sinal, `.5`, `1e1`, inf/nan → "must be finite");
  |lon| ≤ 180, |lat| ≤ 85.05112878; mensagens exatas (`Invalid geo string "x":
  invalid float literal`, `cannot parse float from empty string`, `missing
  separator`, `Invalid geo coordinates: %f, %f`). Valor inválido (até em NOINDEX)
  tira o documento do índice. Um registro por documento em `num_records`.
- O ponto guardado é o CENTRO da célula geohash de 52 bits; a consulta mede a
  haversine do centro exato da consulta até ele, `<=` raio (verificado ao
  centímetro). Centro com |lat| > 85.05112878 não casa nada; |lat| > 90 ou
  |lon| > 180 → `Invalid GeoFilter lat/lon`; raio ≤ 0 → `radius`; unidade →
  `unit` (nessa ordem: unidade, lat/lon, raio). mi = 1609.34 m, ft = 0.3048 m.
- Sintaxe: `,` separa como espaço dentro de `[...]` (vale para NUMERIC também);
  dialeto 2 aceita unidade entre aspas e número como unidade (inválida);
  `(` (exclusivo) no dialeto 2 transforma o intervalo em numérico; `$param`
  não numérico → `Invalid numeric value (v) for parameter \`p\`` (intervalo
  NUMERIC: `Bad lower/upper range: v`); parâmetros aceitam nan/inf, não hex.
- GEOFILTER: números por strtod inteiro (aceita "" = 0, " 3", hex, nan; recusa
  inf e lixo no fim); unidade checada no parse (`Unknown distance unit`), lat/lon
  e raio na execução, depois da sintaxe da consulta. FILTER e GEOFILTER entram
  como filhos da interseção da consulta (pontuam como o nó correspondente; um
  `*` sai da interseção — BM25STD dá 0 e a ordem vira a de indexação).
- SORTBY num GEO: texto bruto (SORTABLE sem UNF: minúsculo). EXPLAIN:
  `GEO f:{%f,%f --> %f unidade}` (unidade minúscula). Score: como NUMERIC, e o
  `$weight` de NUMERIC/GEO não se aplica.
- Opções de campo em duas fases (todos os tipos): opções do tipo, INDEXEMPTY
  (TAG/TEXT) e INDEXMISSING primeiro; SORTABLE [UNF] e NOINDEX depois — uma
  palavra da 1ª fase depois disso abre o próximo campo; UNF só logo após
  SORTABLE; INDEXMISSING+NOINDEX → erro próprio. VECTOR: INDEXMISSING uma vez.
- `ismissing(@f)` (dialeto 2+; exige INDEXMISSING): pontua 0; EXPLAIN
  `ISMISSING{f}`.
- Dialeto 1: intervalo/tag/geo num campo de OUTRO tipo casa nada (não some da
  interseção); só campo desconhecido some — corrigido também para NUMERIC/TAG.
- Sem campo TEXT o redis:8 pontua mesmo assim (comprimento médio 0: BM25STD de
  TAG/`*` = nan, BM25 de NUMERIC = 0.625...): o dreads devolvia nan para tudo —
  corrigido. IDF do TFIDF/BM25 = logb(1 + (N+1)/n) (era 1 + N/n).
- "Slop" do TFIDF/BM25: filhos com posições em sequência, d = menor distância
  entre cada par consecutivo, slop = ⌊√Σd²⌋ (156/156 casos); vale para AND, OR,
  frase e união de stems. EXPLAINCLI: strings simples e um último elemento vazio.
- GEOSHAPE: `GEOSHAPE [FLAT|SPHERICAL]` (padrão SPHERICAL; FT.INFO
  `coord_system`); WKT só `POINT`/`POLYGON` em maiúsculas sem espaço antes
  (resto: `unknown geometry type`); `POINT (x)` = (x, 0); anéis fechados
  automaticamente; validação na ordem coordenadas → poucos pontos → dimensão →
  espinhos (`apex at (x, y)`, o 1º vértice testado por último) → orientação
  (anéis corrigidos; área 0 = "wrong orientation") → autointerseção → buraco
  fora. Forma inválida conta como falha mas o documento FICA no índice; NOINDEX
  nem valida. Predicados (EXPLAIN `GEOSHAPE{n wkt}`: CONTAINS 1, WITHIN 2,
  DISJOINT 3, INTERSECTS 4): WITHIN = doc dentro da consulta, fronteira não é
  interior; ponto nunca está WITHIN/CONTAINS ponto; INTERSECTS conta fronteira.
  SPHERICAL: arestas são arcos de círculo máximo (o lado menor é o interior).
  Score sempre 0. Só dialeto 2+.

Divergências conhecidas do F3 (documentadas):
- Mensagens de autointerseção do GEOSHAPE: o redis:8 acrescenta detalhes
  internos da biblioteca de geometria dele (`method: i; operations: ...;
  segment IDs ...`) e às vezes outro ponto de cruzamento; o dreads dá o tipo do
  erro e um ponto.
- `POINT EMPTY`: o redis:8 lê coordenadas não inicializadas (a resposta muda de
  uma execução para outra); o dreads usa a origem.
- SPHERICAL polígono×polígono: o redis:8 às vezes aceita como WITHIN/CONTAINS
  formas cujas arestas cruzam a borda (≈1 caso em 500); o dreads responde a
  geometria exata.
- TFIDF/BM25 clássicos com filtros NUMERIC/GEO na interseção: o redis:8 divide
  por um slop que depende da estrutura interna da árvore numérica e das faixas
  de geohash dele (o mesmo `[0 99]` e `[0 0]` dão slops diferentes); o dreads não
  conta filtros sem posição no slop. BM25STD (o padrão) não usa slop: exato.

**F6 — feito (2026-11-13).** RedisJSON in-house: `json.d` (árvore @nogc,
parser com as mensagens do serde — `trailing comma at line L column C` —,
números estreitados, FPHA BF16/FP16/FP32/FP64 em streaming, double no menor
número de dígitos), `jregex.d` (regex de backtracking para `=~`), `jpath.d`
(JSONPath + caminho legado, erros no texto do redis:8), `jsonops.d` (os 25
`JSON.*`, RESP2/RESP3, notificações `json.<cmd>`), tipo `ReJSON-RL` no keyspace
(AOF via JSON.SET, DUMP/RESTORE, MEMORY USAGE, SCAN TYPE, ACL @json).
`FT.CREATE ON JSON` em `ftjson.d` + `ftindex.d`. `test/conformance/json_diff.py`
**3010/0** (s1 e s4, `--tag`), `ft_json_diff.py` **111/0** (seeds 1–5, s1 e s4);
`source/tests/json_tests.d`; RedisVL: só o teste de alias (F7) falha a mais que
no redis:8; langchain-redis: só FT.ALTER (F7). A/B 2151/2052/2247 (=).

Fatos do wire (redis 8.10.2) que o F6 segue:
- Caminho: JSONPath sse `$` sozinho ou `$.` `$[` `$~`; o resto é legado
  (`.x`/`[..]` → `$`+caminho, senão `$.`+caminho). Legado responde o 1º match
  (erro se nenhum); JSONPath responde array por match (nil onde o tipo não
  serve). Funções (`length`, `keys`, `min`, ...) só com uma entrada.
- Valores de campo ON JSON: TEXT/TAG/GEO strings (array de strings/nulls
  achata; TAG aceita booleanos), NUMERIC números (idem), VECTOR array da
  dimensão; outro tipo derruba o documento com a mensagem do redis:8
  (`SEARCH_JSON_TYPE_INVALID ...`). Array vazio num campo SORTABLE →
  `SEARCH_GENERIC Failed to get value from iterator`.
- SORTABLE em ON JSON é sempre UNF (TEXT/TAG também). O valor ordenável é o 1º
  match; de um array, o 1º elemento — e um array ordena ANTES de toda string
  simples (os liderados por null primeiro), comparando só esse elemento. Um
  NUMERIC liderado por não-número vira nil que não se compara com número
  (`Error converting string`).
- RETURN/LOAD: atributo SORTABLE com valor escalar devolve o valor ordenável
  (número formatado como no FT.AGGREGATE: `3.0` → `3`); array devolve o texto
  JSON (no dialeto 2 com SORTBY nesse campo, o 1º elemento). Null: nil no
  dialeto 2 (ausente no 3 e como campo do SORTBY). Dialeto 3: array JSON de
  todos os matches. LOAD de número escalar é número (string contra número no
  SORTBY = `Error converting string`).
- Sort key numérica (`WITHSORTKEYS`) é `#%.17g` — também em HASH (o dreads
  mostrava o menor texto); RETURN de NUMERIC SORTABLE em HASH é `%.12g` como no
  FT.AGGREGATE (era até 17 dígitos) — ambos corrigidos.
- Documento expirado sai do resultado no FT.SEARCH/FT.AGGREGATE (também HASH:
  o dreads devolvia o documento até o próximo acesso à chave).

Divergências conhecidas do F6 (documentadas):
- `JSON.DEBUG MEMORY` / `MEMORY USAGE`: tamanhos do layout próprio.
- JSON.GET com vários caminhos: o redis:8 ordena as chaves do objeto pelo hash
  interno dele; o dreads, na ordem pedida (mesmo conteúdo).
- Respostas de caminho legado com vários matches em alguns comandos de array
  (ARRINSERT) e as listas de "expected one of" de erros de caminho mais raros
  são aproximadas.
- O redis 8.10.2 derruba o processo em alguns comandos (ex.:
  `JSON.SET k 's[0][0]' '{"c":null}'`, `JSON.SET j $[0] '""'` em certos
  documentos); o dreads responde normalmente.

**F5 — feito (2026-11-13).** `FT.HYBRID` em `ftagg.d` sobre o mesmo pipeline
do FT.AGGREGATE: ramo texto (o SEARCH, dialeto 2) e ramo vetor (KNN ou
VECTOR_RANGE sob o FILTER do VSIM) por shard, fusão no roteador (fase 1 de
estatísticas globais como no FT.SEARCH), depois LOAD/APPLY/GROUPBY/SORTBY/
FILTER/LIMIT. `test/conformance/ft_hybrid_diff.py` **656/0** (seeds 1–3, 9–11;
s1 e s4, RESP2 e RESP3); RedisVL `test_hybrid` + `test_sql_redis_hybrid`
28/28 com a checagem de versão contornada no teste (o dreads anuncia
`redis_version` 7.4.0 — não mudado: os clientes só usam FT.HYBRID com ≥ 8.4).
A/B 2151/2052/2247 (=).

Fatos do wire (redis 8.10.2) que o F5 segue:
- RRF: Σ 1/(CONSTANT + posto) dos ramos em que o documento está (padrão 60);
  LINEAR: ALPHA·score do texto + BETA·score do vetor (padrão 0.3 / 0.7; um sem
  o outro → `Missing value for BETA|ALPHA`). Score do vetor: L2/IP 1/(1+d),
  COSINE 1 − d/2. WINDOW (padrão 20) corta os DOIS ramos; KNN K (padrão 10)
  limitado pela janela. Postos 1..n; empates por ordem de documento (também
  no resultado fundido e no SORTBY).
- O ramo texto não pontua TAG (um nó TAG vale 0 em qualquer scorer); SCORER
  leva um nome só; dialeto fixo 2 (`DIALECT` → erro próprio).
- VECTOR_RANGE com FILTER vem em ordem de documento (janela e postos nessa
  ordem); POLICY com RANGE → `SEARCH_HYBRID_ATTR_NON_HYBRID`. FILTER do VSIM:
  `FILTER expr [POLICY ...]` ou `FILTER count expr ...` (8.4.3), logo depois de
  KNN/RANGE; depois do YIELD_SCORE_AS do VSIM um FILTER é o do pós-processamento
  (expressão) e COMBINE pode vir depois dele.
- Linha: sem LOAD, `__key` e `__score`; com LOAD, só o carregado. Ordem dos
  campos: yield do texto, os LOADs (que rodam antes de tudo, onde quer que
  apareçam), yield do vetor, yield do COMBINE (que substitui `__score`). Campos
  SORTABLE não carregados não existem nas linhas (SORTBY/GROUPBY veem nulo;
  APPLY/FILTER → aviso `... (POST PROCESSING)` e nenhuma linha); FILTER, LOAD e
  SORTBY uma vez só; SORTBY sem MAX; LIMIT no fim (padrão 0 10), total = linhas
  antes dele. Erro de expressão: resultados vazios + aviso.
- Resposta: RESP2 `*8` com chaves em string simples (`+total_results`,
  `+results`, `+warnings`, `+execution_time` em bulk); RESP3 mapa de 4 com
  `execution_time` double; cada linha é o mapa (sem `extra_attributes`).
  FORMAT EXPAND: número inteiro → inteiro, demais → menor representação
  (Grisu2; RESP3 double).

Divergências conhecidas do F5 (documentadas):
- `EXPLAINSCORE` é aceito e ignorado (a árvore de explicação veio no F2b, só no FT.SEARCH).
- `WITHCURSOR [COUNT n] [MAXIDLE ms]` (2026-11-14): sem fusão — `{SEARCH: id, VSIM:
  id, warnings: []}`, cada cursor com páginas de FT.AGGREGATE (total na 1ª): o ramo
  de texto é a sua janela por score (o total conta todos os matches), o vetorial
  os min(K, WINDOW) por distância (RANGE: inteiro, a janela não corta); linha =
  YIELD_SCORE_AS do ramo (%.12g; vetor 1/(1+d)) e os campos do LOAD (sem LOAD:
  `__key`); COMBINE/LIMIT/SORTBY não se aplicam. Entre shards o roteador monta os
  cursores (o parcial leva o total do texto). `ft_hybcur_diff.py` 360/0 s1+s4
  (empates de score: o redis:8 não tem ordem fixa — o harness compara multiconjuntos).
- Erro de expressão no pós-processamento: o `total_results` do redis:8 conta as
  linhas que ele percorreu antes de parar (depende da ordem interna dos ramos);
  o dreads dá o total de linhas fundidas.
- `LOAD *`: o redis:8 cria os campos enquanto cada ramo carrega as suas linhas
  (antes da fusão); o dreads, na ordem do resultado fundido — mesmos pares,
  ordem de campos diferente.
- HNSW: vizinhos aproximados são os do grafo de cada motor (o harness usa FLAT).

**F7 (em andamento, 2026-11-13).** F7a: `FT.ALTER` (o índice é refeito a
partir do seu FT.CREATE + os campos novos, na mesma posição e com os mesmos
aliases; rescan com ids novos como no redis:8; `SKIPINITIALSCAN` mantém os
documentos com os campos antigos), `FT.ALIASADD/UPDATE/DEL/LIST` (um nome de
índice vence um alias; DROPINDEX por alias derruba o índice e seus aliases;
o rewrite do AOF emite os aliases depois dos FT.CREATE). Erros no texto do
redis:8 (`ALTER must be followed by SCHEMA`, `Alias does not exist` sem código,
`SEARCH_ALIAS_CONFLICT ...`). Corrigido junto (bug do F6): os JSON.* de
escrita não estavam na classificação de escrita — não iam para o AOF nem para
réplicas/raft; agora vão (e os que liberam memória rodam sob OOM).
A ordem dos documentos depois de um rescan é a do hash de cada motor (no
redis:8 nem é estável entre execuções).

F7b: `FT.TAGVALS` (valores distintos, ordenados, união entre shards),
`FT.DICTADD/DEL/DUMP` (dicionários globais: todo shard guarda todos; o rewrite
os reemite), `FT.SYNUPDATE/SYNDUMP` (um termo de documento que pertence a um
grupo também é indexado como `~grupo` na mesma posição, frequência 1, sem
contar no comprimento; uma palavra da consulta expande para `~grupo`s antes
dos stems — `UNION { hi ~g1(expanded) +hi(expanded) }`; VERBATIM não expande;
sem SKIPINITIALSCAN reindexa; `FT.SYNADD` → `No longer supported, use
FT.SYNUPDATE`), `FT.SPELLCHECK` (palavras da consulta como escritas, stopwords
e TAG incluídas, prefixos não; termos do índice a ≤ DISTANCE edições; score =
df/N em Grisu2; empate por ordem lexicográfica; EXCLUDE só tira a palavra da
consulta, INCLUDE sugere com score 0; merge entre shards somando df e N) e
`FT.SUGADD/SUGGET/SUGDEL/SUGLEN` — um tipo de chave novo (`trietype0`, módulo
`ftsug.d` + `sugdict.d`): entradas distintas por string exata, prefixo sem
caixa; score float = score/√(len(entrada) − len(prefixo) + 1) em caracteres,
FUZZY × e^(−2·edições); AOF/rewrite como FT.SUGADD, DUMP/RESTORE (tipo RDB
privado 0x42), RENAME/COPY/MEMORY USAGE/SCAN TYPE.

F7c: `FT.CONFIG GET/SET/HELP` (`ftconfig.d`: os 69 parâmetros com nomes,
descrições e valores do redis:8 — tabela levantada de `FT.CONFIG HELP *` no
wire; validação por tipo: não alterável em runtime, inteiro ≥ 0, booleano,
scorer, ON_TIMEOUT/ON_OOM, limite com −1 = `unlimited`, DEFAULT_DIALECT 1..4
que comanda o dialeto padrão de fato; o resto é guardado e ecoado), os
legados `FT.ADD/SAFEADD` (sobre HSET: REPLACE apaga antes, PARTIAL mescla;
score ≠ 1 ou PARTIAL → `__score`, LANGUAGE → `__language`, PAYLOAD →
`__payload`, mensagens do redis:8), `FT.GET/MGET` (o hash sem esses campos;
nil fora do índice), `FT.DEL` (apaga a chave), `FT.DROP [KEEPDOCS]` e
`FT.PROFILE SEARCH|AGGREGATE|HYBRID [LIMITED] QUERY ...` com a forma do
redis:8 (resultado + `Shards`/`Coordinator`, árvore de iteradores
TEXT/TAG/NUMERIC/UNION/INTERSECT/NOT/OPTIONAL/WILDCARD/EMPTY, processadores);
num servidor com shards o comando interno roda espalhado e o perfil é montado
no roteador.

Divergências do F7c: FT.PROFILE — tempos são os do dreads, a árvore vem do
índice do shard que roteia e os processadores são aproximados (Index/Scorer/
Sorter/Threadsafe-Loader); FT.MGET com chaves em slots diferentes num
dreads com shards → CROSSSLOT (como no Redis Cluster); FT.CONFIG SET não
persiste (como no redis:8) e é do processo inteiro.

F7d: `SVS-VAMANA` aceito com a gramática e os erros do redis:8 (só FLOAT16/
FLOAT32; GRAPH_MAX_DEGREE, CONSTRUCTION/SEARCH_WINDOW_SIZE, EPSILON,
COMPRESSION LVQ*/LeanVec* → `GlobalSQ8` como no Redis OSS, TRAINING_THRESHOLD
≥ 1024 só com compressão, REDUCE só com LeanVec; FT.INFO com
graph_max_degree/construction_window_size/compression) — servido pelo grafo
HNSW do dreads (M = GRAPH_MAX_DEGREE/2, EF = janelas), `SEARCH_WINDOW_SIZE`
como atributo de KNN. FT.CREATE: `FILTER expr` aplicado (a linguagem de
expressões do FT.AGGREGATE sobre os campos crus do hash, `@__key` incluso;
expressão inválida recusa o FT.CREATE), `SCORE_FIELD` (score por documento
multiplica o do scorer), `PAYLOAD_FIELD` (WITHPAYLOADS), o score/payload do
FT.ADD (tabela de documentos, não os campos `__score`/`__payload` do hash) e
`TEMPORARY n` (o índice ocioso por n segundos some, com seus aliases).

Divergências do F7d: SVS-VAMANA não é um grafo Vamana nem comprime (mesmos
resultados de um HNSW); LANGUAGE_FIELD e LANGUAGE ≠ english esperam o F2c.

Divergências do F7b: SYNDUMP lista na ordem de inserção (o redis:8, na do seu
hash); scores e estatísticas logo depois de um rescan (SYNUPDATE/ALTER) — o
redis:8 mantém as entradas antigas até o GC dele e reindexa preguiçosamente;
FUZZY nas bordas (casamento mais curto que o prefixo, caixa mista) e score ≤ 0
— o redis:8 devolve valores não inicializados ali; empates de SUGGET depois
de uma atualização de score (o redis:8 segue a ordem da trie dele).

**F2b — HIGHLIGHT / SUMMARIZE (2026-11-13).** `fthl.d`. HIGHLIGHT
`[FIELDS n f...] [TAGS open close]`: marca os tokens que o documento casou —
os termos da consulta que têm o documento nos campos do nó (de um padrão
`prefix*`, só a primeira expansão em ordem de dicionário que o tem), e um
token casa por si ou pelo `+stem` com que foi indexado (≥ 4 bytes) — em
todos os campos TEXT pedidos (sem FIELDS: todos), mantendo os bytes e a
caixa do texto; FIELDS listados vêm primeiro no documento.
`test/conformance/ft_hl_diff.py`: HIGHLIGHT **0 diferenças** (s1 e s4).
SUMMARIZE `[FIELDS] [FRAGS n] [LEN n] [SEPARATOR s]` (2026-11-14, levantado
no fio por sondas + ajuste contra ~63 mil campos): matches a ≤ 7 tokens
não-stopword se juntam num fragmento; o contexto é em BYTES — com g = tokens
não-stopword entre os matches e E = par(LEN − g): 3E − 1 antes e 3E depois
(nada se E < 2); a janela encaixa em separadores (começa depois do 1º
separador em ≥ início − antes − 1; termina no último token cujo separador
seguinte ≤ fim + depois), então o 1º e o último token do campo nunca são
contexto; termina num token, mas um fragmento que acaba no próprio match
leva o byte seguinte (se LEN > g); ficam os FRAGS com mais tokens casados
DISTINTOS (minúsculas; empate: o anterior), em ordem de texto, e só os
escolhidos limitam os vizinhos (um fragmento só pode passar por cima do
match seguinte); HIGHLIGHT junto marca só os matches do próprio fragmento.
Campo sem match: texto até 6·LEN·FRAGS + 5 bytes (último token que termina
dentro, mais o que segue até o próximo token, no máximo 1 byte além, sem
brancos finais; o último token do campo só com pontuação depois); com
HIGHLIGHT no campo, inteiro. Campos: uma cláusula com FIELDS vale para eles;
sem FIELDS, para os campos que a query nomeia (RETURN e os dois FIELDS) ou,
se não nomeia nenhum, para todos os devolvidos (NUMERIC, TAG, fora do
schema também). `ft_hl_diff.py`: **0 diferenças**, SUMMARIZE incluso (5
seeds, s1 e s4).

Divergência do F2b: FRAGS 0 devolve restos estranhos no redis:8.

**F2b — EXPLAINSCORE (2026-11-13).** `ftindex.d` (seção EXPLAINSCORE). A
árvore de explicação de cada scorer, linha a linha como o redis:8 no fio:
folhas BM25STD/TFIDF/BM25/DISMAX com seus números, nós internos (`children
BM25`, `total children TFIDF`, `children DISMAX`), embrulhos finais (`Final
BM25`, `Final Normalized BM25 : tanh(...)`, `Final BM25STD.NORM: ... / Max
Score`, `/ norm / slop`, DOCSCORE, HAMMING), registros virtuais (NOT:
frequência 0; OPTIONAL não casado: peso 0 e frequência 1). A ordem dos filhos
de um AND segue a estimativa de tamanho do redis:8 (df do termo, soma na
união, OPTIONAL = índice inteiro, NOT = complemento, NUMERIC com ≤16 valores
distintos = folha única com todas as entradas); união com um só filho
existente colapsa nele. Sharded: estimativas e colapso pelas stats GLOBAIS
(df de termo e de tag somados nos shards), o shard manda a explicação como 8º
elemento do hit parcial. Corrigido junto: o slop de uma raiz OPTIONAL casada
(`~hello world`) é o do seu agregado (TFIDF/BM25 davam slop 1). Harness
`test/conformance/ft_explain_diff.py`: 433/0 em s1 e s4 (seeds 1–9).
Divergências: NUMERIC em árvore com >16 valores distintos — o redis:8 estima
pelas folhas da sua árvore, nós usamos a contagem exata (só muda a ORDEM das
linhas da explicação); raro: ordem dos filhos de uma união num doc específico
(seed 10, 1 doc de 23) sem padrão observável de fora.

**F8 — escala (2026-11-13).** `bench/fulltext/ftsbench.py` +
`bench/fulltext/RESULTS-2026-11-13.md` (o bench vetorial é o do F1,
`bench/vector/ftbench.py`). 200k docs: build 19–22k docs/s (redis:8 15k);
latência de query pesada 2–9× menor em s8; FT.AGGREGATE 5× a vazão; o redis:8
(16 workers em 32 cores) ainda serve mais queries leves/s que o s8 em 8 cores.
Corrigidos: expansão de prefixo (índice ordenado de termos), score de padrão
(primeiro termo por doc no evalNode), score/posições de termo (cursor na
posting), stats globais (ordenadas uma vez por query). Memória (RSS; o
`used_memory` do dreads não conta o índice — o "+58%" anterior estava errado):
corpus do bench s1 726 → 372 MB vs redis:8 238 (índice 323 → 160 vs 105;
documentos 245 → 214 vs 104). Feito: entrada de posting sem geração, blob
direto 6 bytes/termo, postings em blocos por coluna (deltas bit-packed, mask
única, freq u8; cauda plana; decodificadas uma vez por query), RObj 168 → 64
bytes com containers numa caixa (slot 208 → 104), HashMap começa com 4 slots,
FT.DROPINDEX libera o índice numa thread (s1 18,5 → 3,0 ms). Desempenho por
contadores no RESULTS-2026-11-13.md.

**F2c — LANGUAGE (2026-11-13).** `ftstem.d` (Lang, parseLang, stemFor) +
`source/dreads/stem/<idioma>.d`: os 27 stemmers Snowball além do inglês
(árabe, armênio, basco, catalão, dinamarquês, holandês, finlandês, francês,
alemão, grego, híndi, húngaro, indonésio, irlandês, italiano, lituano, nepali,
norueguês, português, romeno, russo, sérvio, espanhol, sueco, tâmil, turco,
iídiche), escritos a partir das descrições publicadas em snowballstem.org
(prosa + definição Snowball do algoritmo; nunca código gerado, nunca os
arquivos de saída esperada). O redis:8 embute uma revisão PRÉ-3.0 do Snowball:
várias regras novas das páginas atuais não existem lá (sueco et/ets, norueguês
ers, finlandês illativos, francês elisões, húngaro dígrafos no R1, lituano
-er-, romeno cedilha ş/ţ, holandês original e não Kraaij-Pohlmann…) — o oráculo
decidiu, cada arquivo diz qual forma segue. Validação: `test/stem_driver.d` +
`test/conformance/ft_stem_diff.py` (compara com o `+stem` do FT.EXPLAIN do
redis:8) sobre os vocabulários de teste do Snowball (só entradas): **28
idiomas, 1.485.900 palavras, 0 diferenças**. Integração: LANGUAGE do índice
(FT.INFO `default_language` em minúsculas, omitido se english), LANGUAGE_FIELD
por documento (case-insensitive; inválido/vazio → padrão; sem `__language`
implícito), `FT.SEARCH … LANGUAGE x` (inválido → `SEARCH_QUERY_BAD No such
language`), HIGHLIGHT no idioma da query; regra dos ≥4 bytes no índice vale
para todos. Harness `test/conformance/ft_lang_diff.py`: 0 diffs s1+s4 (seeds
1, 3).
Pendente (decisão do usuário): `chinese` no redis:8 é SEGMENTAÇÃO Friso por
dicionário (`我爱北京天安门` → `我 爱 北京 天安门`; a query vira INTERSECT dos
segmentos) — exige um léxico chinês (D-FT1: domínio público ou do usuário);
hoje o dreads não segmenta nem stemiza o chinês.
Divergência colateral (lexer, não idioma): no dialeto 1 o redis:8 lê
`-infrastruktúráját` como o número `-inf` seguido de `rastrukt…`.

**F2b — PHONETIC (2026-11-13).** `ftphon.d` (Double Metaphone, escrito a
partir das regras públicas do algoritmo de Lawrence Philips — validado contra o
redis:8 pelo FT.EXPLAIN em 50.031 palavras do dicionário: só divergem as 32
stopwords, que o redis nem expande) + `ftindex.d`. Fatos do fio (caixa-preta):
- só o código PRIMÁRIO (≤4), como termo `<CODE`; `dm:en|fr|pt|es` = o mesmo
  algoritmo; FT.INFO não mostra PHONETIC;
- índice: token ≥3 bytes (MIN_PHONETIC_TERM_LEN) gera `<CODE` com o peso do
  campo, na posição do token, fora do doc len; token mais curto (não-stopword)
  REINDEXA o código anterior do mesmo campo (`abbey x` → `<AP` TF 2); código
  vazio zera;
- query: termo num campo fonético que também stemiza expande `palavra,
  ~sinônimo, <CODE, +stem, stem` (VERBATIM, frase, prefixo e campo NOSTEM não
  expandem — nem sinônimo); `$phonetic: false` desliga; `$phonetic` num termo
  cujos campos não são fonéticos, ou num índice sem campo fonético →
  `SEARCH_QUERY_BAD field does not support phonetics` (termo que some — stopword,
  campo inexistente, VERBATIM — não reclama); valor inválido → `SEARCH_SYNTAX
  Invalid value (x) for `phonetic`` só se o termo expande.
Corrigidos junto (achados pelo harness): sinônimo não levava o peso do campo;
slop: interseção percorre os filhos na ordem de estimativa; sem par com
distância > 0 o slop é (filhos do registro − 1), contando NOT/OPTIONAL
virtuais e TAG/NUMERIC; filho de união que não casa o doc não entra nas
posições; NOT/OPTIONAL de algo que o índice não tem some da interseção
(explicação e slop); termo nunca indexado nos campos da query = iterador vazio
(máscara de campos por posting); NOT/OPTIONAL estimam o índice inteiro;
prefixo com várias expansões embrulha a folha. ft_text_diff caiu de 45/53 para
35/44 diferenças. Harness `test/conformance/ft_phon_diff.py` (0 diffs seeds
1,4,5,7–10,13 em s1).
Divergências: com muitas expansões o redis:8 usa um heap no iterador de união —
a ordem dos filhos na explicação e, num doc com várias expansões de um
prefixo, qual delas pontua (BM25/TFIDF) seguem esse heap; sharded, a máscara
de campos do termo é a do shard.

**F2b — FT.HYBRID EXPLAINSCORE (2026-11-13).** `ftagg.d` hybExplain +
`ftindex.d` ftHybTextExplain. A linha `score` abre a linha do resultado com
[score, árvore]: `final score: …` (RRF `1 / (constant C + rank r)`, LINEAR
`alpha * t`, `0 [text: no match]`, `= %.17g`) → `Hybrid score (RRF: window=,
constant=)` / `(LINEAR: alpha=, beta=, window=)` → `text rank = r` /
`text contribution = a * t = x` → `Text scorer: X` (LINEAR: `normalized text
score`) → a árvore do FT.SEARCH (BM25STD.NORM sob `Final BM25STD.NORM: … /
Max Score`); `vector branch (KNN)` / `(RANGE: radius=)` → `matched within
radius = true|false`, `vector rank` / `vector contribution` + `normalized
vector score`. TAG no ramo de texto: folha de peso 0. Sharded: a explicação do
texto viaja no candidato (`\0ex`). Corrigidos junto: (1) FT.HYBRID com SCORER
BM25STD.NORM não normalizava o score de texto (redis:8: sobre o melhor);
(2) o stats phase do FT.HYBRID sharded não resolvia `$param` (rodava em
dialeto 1) — df local; (3) FT.SEARCH dialeto 1: `$param` dentro de tag é erro
de sintaxe no redis:8 (offset/near como ele), `a$` descarta o `$`, `a$*` é erro
em todo dialeto. Harness `ft_hybrid_diff.py` sorteia EXPLAINSCORE e os scorers
NORM/TANH: 656/0 s1+s4.
Divergência: range NUMERIC que cruza mais de uma folha da árvore numérica do
redis:8 (campo com >16 valores distintos) vira união lá — um nó a mais na
explicação (FT.SEARCH e FT.HYBRID; scores idênticos). O harness compara esses
casos sem EXPLAINSCORE e conta à parte. A mesma união explica o resto do
`ft_text_diff` (35/44): o TFIDF/BM25/DOCNORM de uma união numérica pontua
diferente, e SLOP/INORDER só deixam passar um NUMERIC de iterador único (um
range que toca duas folhas zera a interseção). Sondado (2026-11-14, FT.PROFILE
mostra as folhas: `Term '0 - 10'`): uma folha divide na mediana ponderada por
documento quando a cardinalidade passa de ~16 — mas o momento depende dos
VALORES (ascendente divide no 16º distinto, descendente no 17º), sinal de um
estimador aproximado (tipo HLL) cujo hash não se infere de fora; e as folhas
filhas não voltam a dividir com 50+ valores. Sem esse estimador a partição
não se reproduz exata — não emulado.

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
- SVS-VAMANA: recusado com erro explícito até o F7.
- `FT.SEARCH ... "@t:{"` (tag vazia sem `}`) no dialeto 1 respondia 0 docs; o
  redis:8 dá erro de sintaxe — corrigido no F4.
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
