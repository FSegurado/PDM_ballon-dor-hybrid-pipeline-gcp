# Pessoa 1 — textos e avisos para o grupo

## Para a Pessoa 3 — README

### 1. Parágrafo novo do F2 (fluxo contínuo)

> **Fluxo guiado pelas atualizações da fonte.** O FBref só atualiza as estatísticas depois de cada rodada, então não existe um "evento por segundo" de verdade nessa fonte. O pipeline reage a cada atualização dela. O crawler sobe um snapshot novo para o Cloud Storage. O Airflow (DAG `ingestao_e_gold`) confere a cada 15 min se o arquivo mudou e, só nesse caso, dispara o job que publica 1 evento por jogador. O Dataflow guarda o último conteúdo de cada jogador · clube e só deixa passar o que **mudou**. Assim, cada linha nova da Silver representa uma mudança real ("o jogador X jogou e os números dele mudaram"), e só ela é pontuada pela API. Um snapshot republicado sem mudança gera 0 linhas novas e só aumenta o contador `silver/sem_mudanca`.

### 2. Substituir o item "Deduplicação em duas camadas" (seção de decisões, hoje fala do `record_key`)

> **Deduplicação por mudança.** O Pub/Sub entrega cada mensagem pelo menos uma vez, e o mesmo snapshot pode ser publicado de novo. O Dataflow guarda, para cada `entity_key` (jogador, clube e temporada), o último `content_key` emitido (a `entity_key` mais os números e a idade). Ele só emite o evento quando o `content_key` mudou. Nenhuma das duas chaves usa a data da coleta, então um snapshot igual com outra data também é descartado. O estado fica numa janela global, e um timer renovado a cada evento apaga a chave depois de 30 dias sem eventos dela. Os contadores `silver/sem_mudanca` e `silver/mudancas_emitidas` aparecem no painel do job. Prova: nenhum `content_key` se repete na Silver. Limite: drenar o job zera o estado, e o próximo job deixa passar o snapshot inteiro uma vez.

## Para a Pessoa 4 — roteiro (`roteiro_demo_streaming.md`)

### Ligar o Dataflow (Pessoa 1)

Pré-requisitos:

- A API está publicada. O `infra/02` lê a URL do `ballon-dor-api` e para com erro se ela não existir.
- As colunas do C1 estão aplicadas (`sql/09`). Sem elas, toda linha vai para a dead-letter com `error_stage = bigquery`.

Passos:

1. De 10 a 15 min antes da apresentação, rode `bash infra/02_run_pipeline.sh`. O passo 1.1 do roteiro atual, que descarta a fila antes, continua valendo.
2. Abra **Dataflow → Jobs → `ballon-dor-streaming`** e espere o status "Running" (de 3 a 5 min).
3. No grafo, confira as caixas `LePubSub`, `1-3 ParseTipagemNomes`, `4 Deduplicacao`, `5 InferenciaCloudRun` e `GravaSilverBQ`. No painel de métricas do job, em contadores personalizados, aparecem `eventos_validos`, `sem_mudanca` e `mudancas_emitidas`, mais `predicoes_ok` e `falhas_api` (da Pessoa 2).
4. O que esperar: um job novo começa com o estado vazio, então o primeiro snapshot passa inteiro e `mudancas_emitidas` fica perto do número de jogadores com minutos. Um segundo envio do mesmo snapshot só aumenta `sem_mudanca`.

### Desligar (Pessoa 1)

1. Rode `bash infra/03_drain.sh`.
2. Em alguns minutos, **Dataflow → Jobs** mostra o status "Drained" (print da etapa 13).
3. Se o `02` recusar porque já existe um job com esse nome, drene e espere ele sair da lista de ativos.

## Avisos para os donos dos contratos

- **Pessoa 3 (C1 e C6):**
  - Aplique o `sql/09` antes de alguém subir o pipeline novo, pelo motivo dos pré-requisitos acima.
  - O pipeline parou de preencher `business_key` e `record_key`. As colunas podem ficar no `sql/01` (vêm nulas nas linhas novas) ou sair.
  - A **prova de duplicatas** (`content_key` com `COUNT(*) > 1`) não pode olhar a tabela inteira. Cada job novo (drain + `infra/02`) começa com o estado vazio e grava de novo o snapshot inteiro, e o roteiro faz isso em toda demo. Limite a prova ao período do job atual, por exemplo `ingest_ts` maior ou igual ao início do job, ou só a partição de hoje se o job for ligado uma vez por dia.
- **Pessoa 2 (C2):** o grafo chama `ScoreWithApi(args.api_url)`, com a URL como primeiro argumento posicional. No teste local, a URL é `None`, e a versão real precisa devolver `score_status = 'sem_api'` nesse caso (isso já está no `docs/contratos.md`). O `tests/test_pipeline.py` confere isso.
- **Todos:** o `content_key` inclui a `entity_key` (diferente do plano, que dizia "só números e idade"). Sem ela, dois reservas com os mesmos números (ex.: 1 jogo, 12 min, 0 gol, mesma idade) teriam o mesmo `content_key` e a prova de duplicatas daria falso positivo.
