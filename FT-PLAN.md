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
