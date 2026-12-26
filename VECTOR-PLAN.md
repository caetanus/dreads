# Vector Sets — plano (2026-10-15)

Tipo novo no core: o **vectorset** do Redis 8 (`VADD`/`VSIM`/…), com o mesmo
wire, para drop-in de clientes existentes (redis-py, Jedis, go-redis…).
Extend-only: tipo + comandos novos, nada muda no comportamento RESP existente.

**CLEAN-ROOM ESTRITO.** Nenhum código do Redis é aberto — nem implementação
nem testes. Fontes permitidas: docs públicas do redis.io (semântica/sintaxe/
respostas), paper do HNSW (Malkov & Yashunin 2016), literatura de quantização,
e o `redis:8` como **caixa-preta** no wire (diferencial). Tudo inhouse.

Critério de aceite já existe: `test/d/checks/vector_conformance.d`
(53 testes, 53/53 no redis 8.10.2, hoje 2/53 no dreads) e
`bench/vector/vecbench.py` (Redis / pgvector / sqlite-vec / dreads).

## Por que (resumo da pesquisa)

Vetor virou item obrigatório no mundo Redis (Redis 8 core, valkey-search,
Dragonfly). Não é diferencial sozinho; o diferencial é (a) o ingest pelas
outras faces (Kafka/MQTT → vectorset → VSIM por RESP) e (b) ganhar onde o
bench mostrou fraqueza do Redis: teto de recall do q8 (0.926 a 100k×384, EF
não ajuda) e busca filtrada (QPS cai 4–5×).

## Modelo de dados — `source/dreads/vectorset.d` (container, `@nogc`)

- Um vectorset = **um grafo HNSW por chave**. Uma chave mora num shard →
  zero cross-shard; paralelismo vem de chaves diferentes em shards diferentes.
- Memória TODA via `KeyspaceAllocator` (conta em used_memory/maxmemory/
  eviction; liberada pelo próprio shard). Nunca ponteiro GC dentro.
- Nós num array contíguo indexado por **id u32**; vizinhos são listas de ids
  u32 (não ponteiros de 8B) → metade da memória de links. Free-list de ids.
- `element → id`: `HashMap!(…, KeyspaceAllocator)`; ordem lexicográfica para
  `VRANGE` mantida à parte (estrutura ordenada; decidir na implementação).
- Por nó: vetor quantizado + metadados de reconstrução (norma L2 pré-
  normalização; range do q8), nível, listas por camada (camada 0 = 2·M,
  demais = M), atributos JSON crus (string, sem validação — como a doc diz).
- Quantização por set (fixada no 1º VADD): **q8** (default), **f32**
  (NOQUANT), **bin**. Vetores normalizados na inserção (cosseno = produto
  interno). Score do wire = (1 + cos) / 2 (bate com os exemplos da doc).
- `REDUCE dim`: projeção aleatória por set, matriz persistida com o set.

## Determinismo (raft) — requisito de design, não detalhe

Raft loga o comando cru ANTES de executar e toda réplica re-executa via
`dispatch` (`replicator.d`). Logo o VADD tem que ser função pura de
(estado, args, `det.now()`):

- **Nível do nó** = derivado de `hash(chave, elemento)` (distribuição
  geométrica pelos bits do hash) — nunca `rand.d`.
- Seleção de vizinhos e desempates por **id** — ordem total, sem dependência
  de endereço/iteração de hash map.
- **Matriz do REDUCE** semeada por um seed determinístico guardado no set.
- Ponto flutuante: mesmo binário (`-mcpu=x86-64-v3`) ⇒ bit-idêntico entre
  réplicas. Cluster misto de arquitetura (x86/ARM) pode divergir no grafo —
  documentar (afeta só qual vizinho aproximado, nunca o conjunto de elementos).
- Leituras (`VSIM`, `VRANDMEMBER`, `VLINKS`) podem usar aleatoriedade.
- Teste: 3 nós, mesma carga → `VLINKS` idêntico em todas as réplicas.

## Comandos (wire do Redis 8, 13)

`VADD VSIM VREM VCARD VDIM VEMB VINFO VLINKS VRANDMEMBER VRANGE VISMEMBER
VSETATTR VGETATTR` — RESP2 e RESP3 conforme a doc (bool/map/double em RESP3).
`TYPE` → `vectorset`; WRONGTYPE nos dois sentidos; último VREM apaga a chave.
`CAS` e `NOTHREAD` aceitos (execução síncrona no shard é semanticamente igual).

## Filtro — `.campo`, aritmética, comparação, `and/or/not`, `in`

Parser de JSON `@nogc` próprio (não existe um no repo; os extratores do
`sqs.d` são só flat) + compilador da expressão para bytecode pequeno,
avaliado por candidato. Campo ausente/JSON inválido ⇒ não casa, sem erro.
Só campos de topo. `FILTER-EF` default `COUNT * 100`.

## Integração no core (pontos exatos)

- `obj.d`: `ObjType.vectorset`, payload no union do `RObj`, e os `final
  switch`: `free`, `containerLen`, `deepDup`, `typeName`, sub-expire,
  `delIfEmpty` (apaga vazio, como o Redis), `lazyFreeable`/`gatherBlocks`
  (o grafo qualifica para lazyfree).
- `commands.d`: `case cmdIx!"v…"` → `vectorsetops.d`; `isWriteCommand`
  (VADD/VREM/VSETATTR), `isDenyOomCommand` (VREM libera), `typeNameKnown`
  (SCAN TYPE), `MEMORY USAGE`, `OBJECT ENCODING`.
- Tabelas: `aclcat.d` (append no fim — índices acima não mudam; categorias
  iguais às que o redis:8 reporta no `COMMAND INFO`), `cmdarity.d`,
  `aclkeys.d` (key spec → roteamento por shard e ACL de chave).
- `aof.d dumpKey`: rewrite / snapshot do raft. `rdb.d`: DUMP/RESTORE.

## Persistência

- **AOF**: é log de comando — VADD/VREM/VSETATTR já entram de graça
  (determinismo acima garante replay idêntico).
- **Rewrite / snapshot raft (`dumpKey`)**: v1 emite VADD por elemento com o
  vetor armazenado (FP32 blob) + opções (quantização, M, SETATTR). Exige
  teste de **idempotência da requantização** (q8 de um vetor dequantizado
  tem que dar os mesmos bytes). Problema conhecido do v1: o grafo
  reconstruído por re-inserção não é o mesmo grafo incremental (VREMs
  passados, ordem) e rebuild de milhões é CPU-pesado no boot → **v2:
  serialização nativa do grafo** (record privado). Ver decisão D3.
- **DUMP/RESTORE**: tipo RDB privado do dreads (o Redis usa tipo de módulo
  com payload interno — clean-room não reproduz). DUMP de Redis real não
  restaura no dreads e vice-versa — documentar.

## Estado

- **V0 FEITO (2026-10-15)** — `vectorset.d` (container) + `vectorsetops.d`
  (13 comandos). Conformance 43/53 em s1 e s4 (faltam só FILTER ×8 → V2,
  VLINKS real → V1, DUMP → V3). Recall@10 0.996 (scan exato sobre q8).
  AOF replay e rewrite com restauração EXATA (fingerprint idêntico s1/s4/4→2).
  Adiantado do V3: `dumpKey` emite os comandos internos `DREADS.VINIT` +
  `DREADS.VADDRAW` (linha crua + norma + range) — re-rodar VADD não é exato
  (re-quantização q8) e não recria a matriz do REDUCE. Ainda falta DUMP/RESTORE.
  Decidido: D1 = seguir o wire do Redis 8; D5 = redis-server como caixa-preta.
  Wire do REDUCE (observado): VADD **sem** REDUCE num set reduzido espera o
  vetor JÁ reduzido; VSIM aceita as duas dimensões.
- **V1 FEITO (2026-10-15)** — HNSW in-house (paper Malkov & Yashunin):
  nível determinístico = hash(semente do set, elemento); grafo SIMÉTRICO por
  construção (VREM exato, sem tombstone, vizinhos religados); heurística
  Alg. 4 + keepPruned; desempate por id; VLINKS top-down; `TRUTH` = scan exato.
  Conformance 44/53 (falta FILTER ×8 → V2, DUMP → V3). Invariantes do grafo
  verificados sob churn (M=4, q8/f32/bin) e determinismo (mesmo fluxo ⇒ VLINKS
  idêntico). Vetores em array SEGMENTADO (nunca copia ao crescer; folga ≤ ~1MB);
  produtos escalares `@fastmath` (AVX2 FMA, determinístico por binário) +
  prefetch das linhas vizinhas. vecbench 100k×384 vs redis:8, recall igual:
  q8 4928 vs 2400 QPS, build 21.9 vs 27.5s, 70 vs 112MB; NOQUANT 4402 vs 2148,
  27.6 vs 37.1s, 180 vs 222MB; BIN 6788 vs 2630, 39 vs 80MB. D3 continua
  aberto: o rewrite reconstrói o grafo por re-inserção (pode diferir do
  incremental; resultados de busca conferem no teste de persistência).
- **V2 FEITO (2026-10-15)** — `vfilter.d`: JSON `@nogc` próprio (só os campos
  de topo citados, uma passada) + compilador recursive-descent → bytecode +
  avaliador de pilha. Semântica levantada no wire (caixa-preta) e travada por
  `test/d/checks/vfilter_diff.d` (151 expressões + 15 escapes, 0 diferenças
  vs redis:8). Peculiaridades seguidas (D1): sem `true`/`false` literais; `-`
  só em literal; expoente sem sinal; `not` uma vez só; `in`/comparações no mesmo
  nível; campo ausente ou objeto ⇒ falso sem curto-circuito; array vale 0 em
  comparação (`[1,2]==[2,1]`); string→número só se TODA numérica; no JSON só
  `\n \t \r` são escapes de controle (`\u0041` → `u0041`); na expressão a barra
  fica literal. Busca filtrada: o filtro não guia a navegação; FILTER-EF conta
  nós EXPANDIDOS (contar avaliações dava recall 0.62 a 1%). vecbench 100k×384,
  recall igual ao Redis: q8 10% 960 vs 526 QPS, 1% 741 vs 428; NOQUANT 1% 592 vs
  377; BIN 1% 741 vs 387. Conformance 52/53 (falta DUMP → V3).
- **V3 FEITO (2026-10-15)** — DUMP/RESTORE via tipo RDB PRIVADO 0x40 (a lista
  de comandos de restauração exata; o decoder aceita SÓ `DREADS.VINIT` +
  `DREADS.VADDRAW`, então um payload forjado não injeta comandos). DUMP de
  Redis real não cruza (lá é tipo de módulo opaco) — documentado. Lazyfree:
  `gatherBlocks` espelha `free()` (vectorset ≥512 elementos sai do loop);
  `test/d/checks/lazyfree_sharded.d` cobre vectorsets em s1/s4/s8 com memória
  voltando exatamente. **Conformance 53/53 em s1 e s4.**
- **V4 FEITO (2026-10-15)** — `test/d/checks/vector_raft_determinism.d`: cluster raft de
  3 nós, carga mista (q8/f32/bin/REDUCE, updates, VREM, VSETATTR) no líder; as
  3 réplicas ficam BYTE-IDÊNTICAS (linhas, VLINKS WITHSCORES, atributos, VSIM)
  em `--shards 1` e `4`, build debug (DMD) e release (LDC @fastmath).
  **D3 FECHADO (2026-10-16):** dumpKey (rewrite do AOF, snapshot do raft, DUMP)
  emite o GRAFO NATIVO — `DREADS.VINIT2` (ids, pilha de ids livres na ordem,
  nodeUid) + `DREADS.VNODE` por nó (linha crua + bloco de links) +
  `DREADS.VGRAPH` (entry point) — validado inteiro antes de valer (payload
  forjado ⇒ rebuild, nunca memória inválida). Follower que instala snapshot
  fica byte-idêntico e continua idêntico sob escritas (sem o D3: DIFFER).
  O teste do D3 expôs 3 bugs de perda de dados no raft (`89db1a4`).
- **D4 FECHADO (2026-10-16) como `F16`, não re-rank:** re-rank do q8 exigiria
  guardar o vetor f32 completo — MAIS memória que o próprio NOQUANT, que aqui
  já faz recall 1.0 a 2× o QPS do Redis. Em vez disso, extensão `VADD … F16`
  (meia precisão IEEE, 2 B/dim; `quant-type f16`): produto escalar com
  `vcvtph2ps` (F16C) via `fpext` em IR, conversão de escrita por software RNE
  (todos os builds idênticos). 100k×384: recall 0.995, 4725 QPS, 108 MB —
  vs NOQUANT do Redis (1.000, 2148 QPS, 222 MB). Nome escolhido para não
  confundir com `FP32` (formato de entrada).
- **VRANGE** com índice ordenado preguiçoso (`c679f97`): paginação 61× mais
  rápida em 100k.
- Custo zero no RESP: o V0 expôs que o lookup do nome de comando ficava mais
  caro a cada nome novo (memcmp em busca binária) — trocado por switch de
  inteiros (`29d3f84`: −5..−10% instr/op em SET/GET/INCR). Com o V0 por cima:
  instr/op idêntico.

## Incrementos (cada um: testes + bateria verde + A/B sem regressão RESP)

1. **V0 esqueleto correto** — tipo, VADD NOQUANT/VALUES/FP32, VCARD, VDIM,
   VEMB, VREM, VISMEMBER, VRANDMEMBER, VRANGE, VGETATTR/VSETATTR, TYPE/
   WRONGTYPE; `VSIM` por força bruta (o caminho TRUTH). Correção antes de
   velocidade.
2. **V1 HNSW** — inserção/remoção com reparo de vizinhos (VREM devolve a
   memória na hora, sem tombstone, como a doc), EF/M, VSIM aproximado,
   EPSILON, VLINKS, VINFO, q8/bin + VEMB RAW, REDUCE.
3. **V2 filtro** — JSON `@nogc`, expressão, FILTER / FILTER-EF.
4. **V3 persistência** — dumpKey, DUMP/RESTORE, lazyfree, MEMORY USAGE,
   deepDup, testes de recovery (AOF round-trip byte-idêntico).
5. **V4 raft** — determinismo provado em 3 nós; snapshot.
6. **V5 desempenho** — distância SIMD (AVX2: int8 dot para q8, popcount
   para bin), layout de cache; metas abaixo.
7. **V6 além da paridade** (extensões, decisão D4) — q8 + re-rank,
   filtro mais eficiente, ingest cross-skin.

## Metas (vecbench, 100k×384, mesmo hardware)

Recall@10 ≥ Redis em cada variante (q8 0.926, NOQUANT 1.000); QPS
single-client ≥ Redis; memória ≤ Redis (links u32 devem dar folga); build
comparável. RESP existente: instr/op idêntico (critério de sempre).
Conformance: 53/53.

## Decisões pendentes (do user)

- **D1 — divergências doc × wire do Redis 8**: `NOQUANT BIN` juntos (doc:
  exclusivos; wire: último vence), `FILTER-EF 0` (doc: ilimitado; wire:
  erro). Padrão proposto: seguir o **wire** (drop-in).
- **D2 — COPY**: o Redis recusa em vectorset; nós temos `deepDup` de graça.
  Suportar = extensão (a suíte aceita os dois).
- ~~D3~~ fechado (grafo nativo). ~~D4~~ fechado (F16; risco residual: um
  futuro Redis pode definir uma opção `F16` com outra semântica).
- **D5 — diferencial com o `redis-server` como caixa-preta**: permitido só
  rodar e comparar respostas (já usado para escrever a suíte).

## Fora de escopo

`FT.*` (RediSearch / valkey-search: índices sobre hashes, scatter-gather
entre shards) — fase separada, se houver demanda. Vetores esparsos, métricas
além de cosseno (o Vector Sets do Redis só tem cosseno).

## Bateria

`dub test` (incl. `source/tests/vectorset_tests.d`), `vector_conformance.d`
contra dreads s1 e s4, `test/run-conformance.sh` (todas as skins), `resp_diff.d`,
vecbench vs redis:8, A/B RESP intercalado (instr/op), `pkill -9 -x dreads`.
