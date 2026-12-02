# Preditor Ballon d'Or · Arquitetura Híbrida Batch + Streaming + ML Serving + Orquestração no GCP

Evolução completa da solução de dados do Ballon d'Or em produção no Google Cloud Platform (GCP): temporadas encerradas entram por **batch** (Trabalho 1 + `2025-26`), a temporada em andamento (`2026-27`) entra por **streaming** (Pub/Sub → Dataflow) com **inferência em tempo real** via API REST no **Cloud Run** (modelo BQML registrado no **Vertex AI**), e todo o ciclo de vida (ingestão, Gold híbrida e monitoramento de saúde com alertas) é orquestrado pelo **Apache Airflow**.

| | |
|---|---|
| **Projeto GCP** | `trabalho-pdm-joao-fut` · Dataflow, Cloud Run, Vertex AI e VM Airflow em `us-central1` · BigQuery em `US` |
| **Roteiro de teste/demo** | [`roteiro_demo_streaming.md`](roteiro_demo_streaming.md) |
| **Contratos de integração** | [`docs/contratos.md`](docs/contratos.md) |
| `ballon_common/preprocessing.py` | Regras da Silver do T1 (tipagem, nomes, `entity_key` e `content_key` para deduplicação por mudança). |
| `ballon_common/gcp.py` | `get_project_id()`: descobre o projeto GCP automaticamente (sem ID fixo no código). |
| `pipeline/streaming_pipeline.py` | Job Apache Beam no Dataflow: Bronze bruta, parse, dedup por mudança (F1), inferência HTTP no Cloud Run (`5 InferenciaCloudRun`), Silver enriquecida e dead-letter. |
| `pipeline/scoring.py` | Passo 5 do pipeline (`build_instance` e `ScoreWithApi`): chamadas em lote ao `/predict` com token de identidade e tolerância a falhas (`erro_api`). |
| `dags/` | DAGs do Apache Airflow (`ingestao_e_gold.py`, `saude_servicos.py` e `comum.py`). |
| `sql/` | Scripts Medallion (`01` a `09`), enriquecimento C1, view híbrida batch-first, views em tempo real/qualidade e consultas da demo. |
| `infra/*.sh` | Scripts para o Cloud Shell: configuração, setup, Dataflow, produtor, deploy Job/API/Vertex AI e VM do Airflow. |
| `tests/` | Testes unitários (regras, grafo do Beam, job, scoring, API e DAGs). |
| `notebooks_t1/` | Notebooks do T1 (ingestão, Silver e Gold/treino do modelo) com detecção automática de projeto. |

---

## 1. Evolução da Arquitetura (T1 → T2 → Entrega Final)

| Componente | Trabalho 1 (Batch) | Trabalho 2 (Híbrido) | Entrega Final (Integrada + MLOps) |
|---|---|---|---|
| **Ingestão** | CSVs históricos carregados por notebook | Batch (`2017–26`) + Streaming (`2026-27`) | Fluxo guiado por atualização de snapshot no GCS + detecção pelo Airflow |
| **Processamento** | Notebooks Bronze → Silver → Gold | Dataflow (Beam) gravando na Silver | Dataflow com **dedup por mudança** (`entity_key`/`content_key`) + **inferência HTTP em tempo real** (`5 InferenciaCloudRun`) |
| **Persistência** | Tabelas Medallion no BigQuery | View híbrida `silver.player_season_hybrid` | Silver enriquecida (`predicted_score`, `scored_at`, `score_status`), `gold.ranking_tempo_real` e `gold.qualidade_streaming` |
| **ML Serving** | BQML `BOOSTED_TREE_REGRESSOR` | Export para Vertex AI + API Cloud Run | Dataflow consome `POST /predict` autenticado durante o streaming e anexa score ao evento |
| **Orquestração** | Execução manual | Cloud Scheduler + Scheduled Query | **Apache Airflow** em VM (`ingestao_e_gold` + `saude_servicos` com alerta por e-mail) |

---

## 2. Arquitetura Ponta a Ponta

```mermaid
flowchart LR
    subgraph Fonte["Fonte Externa"]
        C["Crawler FBref<br/>(máquina local)"]
    end

    subgraph GCS["Cloud Storage (gs://${DATA_BUCKET})"]
        SNAP["cache/players_stats_2627.csv"]
        MOD["models/ballon_dor_btree/v1/"]
    end

    subgraph Batch["Batch (Temporadas Encerradas)"]
        NB["Notebooks T1 + sql/05<br/>(2017-18 a 2025-26)"]
        SILB["silver.player_season"]
        NB --> SILB
    end

    subgraph Airflow["Orquestração · Airflow (VM e2-medium)"]
        DAG1["DAG ingestao_e_gold<br/>(*/15 min: checa generation)"]
        DAG2["DAG saude_servicos<br/>(*/15 min: API, Job, Dataflow, BQ)"]
    end

    subgraph Stream["Streaming + Inferência em Tempo Real"]
        JOB["Cloud Run Job<br/>producer-fbref"]
        PS["Pub/Sub<br/>fbref-player-stats-stream"]
        DF["Dataflow<br/>ballon-dor-streaming<br/>(Parse → Dedup F1 → Batch)"]
        API["Cloud Run API (privada)<br/>ballon-dor-api (/predict, /health)"]
        VAI["Vertex AI Model Registry<br/>ballon-dor-btree"]
    end

    subgraph BQ["BigQuery (Bronze / Silver / Gold)"]
        BR["bronze.player_stats_stream_raw<br/>bronze.player_stats_stream_errors"]
        SILS["silver.player_stats_stream<br/>(enriquecida com predicted_score)"]
        HYB["silver.player_season_hybrid<br/>(batch + streaming)"]
        GOLD["gold.player_season_features<br/>gold.ranking_parcial_2027<br/>gold.ranking_tempo_real<br/>gold.qualidade_streaming"]
    end

    C -->|gcloud storage cp| SNAP
    SNAP -->|lê generation| DAG1
    DAG1 -->|1. executa| JOB
    JOB -->|lê snapshot| SNAP
    JOB -->|publica JSON| PS
    PS --> DF
    DF -->|bruto e dead-letter| BR
    DF <-->|POST /predict + OIDC| API
    VAI -->|artefato XGBoost| API
    MOD --> VAI
    DF -->|evento enriquecido| SILS
    SILS --> HYB
    SILB --> HYB
    DAG1 -->|2. CALL sp_ranking_parcial_2027| GOLD
    HYB --> GOLD
    GOLD -->|exporta stats/ref| MOD

    DAG2 -.->|GET /health| API
    DAG2 -.->|status execuções| JOB
    DAG2 -.->|status ativo| DF
    DAG2 -.->|BigQueryCheckOperator| GOLD
```

```
 (1) STREAMING + INFERÊNCIA · temporada 2026-27             (2) BATCH · temporadas encerradas
 ───────────────────────────────────────────────            ────────────────────────────────
 Crawler FBref (máquina local, soccerdata)                  CSVs FBref 2017–2025 (T1) + 2025-26
   │ gcloud storage cp                                        │ notebooks T1 + sql/05 (transação)
   ▼                                                          ▼
 gs://${DATA_BUCKET}/cache/players_stats_2627.csv           silver.player_season (2017-18 a 2025-26)
   │                                                          │
   │ ──► Airflow DAG ingestao_e_gold (*/15 min)               │
   │       1) snapshot_novo (generation mudou?)               │
   │       2) Cloud Run Job producer-fbref                    │
   │            │ 1 evento JSON por jogador                   │
   │            ▼                                             │
   │          Pub/Sub fbref-player-stats-stream               │
   │            │ subscription fbref-player-stats-dataflow    │
   │            ▼                                             │
   │       3) Dataflow ballon-dor-streaming (Apache Beam)     │
   │            ├─[A] evento bruto ──► bronze.player_stats_stream_raw
   │            ├─ 1-3 parse, tipagem, nomes + entity/content_key
   │            ├─ 4 deduplicação por mudança (F1)            │
   │            ├─ 5 InferenciaCloudRun ◄══ HTTP POST /predict + token OIDC ══► Cloud Run ballon-dor-api
   │            │      (anexa predicted_score, model_version, scored_at, score_status)   ▲
   │            ├─► silver.player_stats_stream                │                          │ artefato XGBoost
   │            └─► bronze.player_stats_stream_errors         │                Vertex AI: ballon-dor-btree
   │                       │                                  │                          ▲
   │            views: player_season_stream / gold.ranking_tempo_real                    │
   │                       ▼                                  ▼                          │
   │            silver.player_season_hybrid (batch tem prioridade: A2)                   │
   │                       │                                                             │
   │       4) CALL gold.sp_ranking_parcial_2027()                                        │
   │                       ▼                                                             │
   │            gold.player_season_features ─ ML.PREDICT ─► gold.ranking_parcial_2027    │
   │                       └─► EXPORT DATA (stats/ref) ──► gs://${DATA_BUCKET}/models/ ──┘
   │
   └──► Airflow DAG saude_servicos (*/15 min, em paralelo, alerta por e-mail)
          ├─ api_health      (GET /health com token OIDC)
          ├─ job_producer    (última execução de producer-fbref sem falha)
          ├─ dataflow        (job ballon-dor-streaming rodando? desligado = pula a qualidade)
          └─ qualidade_dados (BigQueryCheckOperator em gold.qualidade_streaming; só com o Dataflow ligado)
```

### Papel de cada componente

| # | Componente | Serviço GCP | O que faz |
|---|---|---|---|
| 1 | Crawler | Fora da nuvem | Coleta a tabela "standard" do FBref (Big 5) com o `soccerdata` e grava um CSV. Roda localmente porque o FBref bloqueia IPs de nuvem. |
| 2 | Orquestrador | Compute Engine (`e2-medium`) + Apache Airflow | Executa `ingestao_e_gold` (detecta novo snapshot no GCS, dispara `producer-fbref`, aguarda e chama `sp_ranking_parcial_2027`) e `saude_servicos` (vigia API, Job, Dataflow e qualidade no BigQuery com alerta por e-mail). |
| 3 | Produtor | Cloud Run Job (`producer-fbref`) | Lê o snapshot no GCS e publica 1 evento JSON por jogador no Pub/Sub, sem alterar valores. |
| 4 | Fila | Pub/Sub | Desacopla produtor e Dataflow. Entrega pelo menos uma vez e retém mensagens por 1 dia. |
| 5 | Streaming + Inferência | Dataflow (`ballon-dor-streaming`) | Grava o bruto, valida/tipa, deduplica por mudança (`entity_key`/`content_key`), envia lotes para `POST /predict` na API do Cloud Run e grava na Silver enriquecida (ou dead-letter em caso de erro). |
| 6 | Armazenamento e Gold | BigQuery | Camadas Bronze, Silver e Gold. Consolida o ranking em tempo real (`gold.ranking_tempo_real`), qualidade (`gold.qualidade_streaming`), view híbrida e ranking parcial via `ML.PREDICT`. |
| 7 | Registro e API ML | Vertex AI Model Registry + Cloud Run (`ballon-dor-api`) | Registra o modelo XGBoost exportado do BQML e serve `GET /health`, `GET /model` e `POST /predict` com autenticação IAM privada. |

---

## 3. Tabelas e views no BigQuery

| Camada | Objeto | Origem | Criado por |
|---|---|---|---|
| Bronze | `player_stats_stream_raw` | Streaming | `sql/01_tables.sql` (gravado pelo Dataflow) |
| Bronze | `player_stats_stream_errors` | Streaming (dead-letter) | `sql/01_tables.sql` |
| Bronze | `players_stats_2526_raw`, `ballon_dor_2026_raw` | Batch | `sql/05_batch_2526.sql` |
| Silver | `player_stats_stream` | Streaming (enriquecida, C1) | `sql/01_tables.sql` + `sql/09_enriquecimento.sql` |
| Silver | `player_season_stream_all`, `player_season_stream` (views) | Streaming | `sql/02_views.sql` |
| Silver | `player_season` | Batch (T1 + `2025-26`) | Notebooks do T1 + `sql/05_batch_2526.sql` |
| Silver | `player_season_hybrid` (view) | **Batch + Streaming** | `sql/04_hybrid_view.sql` (prioridade para o batch) |
| Gold | `player_season_features`, `ranking_parcial_2027`, `sp_ranking_parcial_2027` | Híbrida | `sql/06_gold_hibrida.sql` |
| Gold | `ranking_tempo_real` (view) | Streaming (tempo real) | `sql/09_enriquecimento.sql` |
| Gold | `qualidade_streaming` (view, C6) | Qualidade (3 booleanos) | `sql/09_enriquecimento.sql` |
| Gold | `predictions_2526`, `top30_2026`, `indicados_2026_vs_previsto`, `top3_2026_congelado` | Batch | `sql/07_top30_2026.sql` |
| Gold | `model_btree_ballon_dor` | Treinado no T1 | `notebooks_t1/gold_ballon_dor.ipynb` |

As tabelas de streaming são **particionadas por dia de ingestão**. A Silver de streaming é **clusterizada por liga e jogador**.

---

## 4. Estrutura do repositório

| Pasta / arquivo | O que tem |
|---|---|
| `producer/publisher.py` | Produtor local: replay do CSV do crawler para o Pub/Sub (`--loop`, `--limit`, `--dry-run`). |
| `producer/crawlerlimpezaalemacompleto_corrigido.py` | Crawler do FBref (roda fora da nuvem). |
| `job/` | Cloud Run Job do produtor: `run_job.py` (`CACHE_BUCKET` obrigatório), `Dockerfile`, `requirements.txt`, `cloudbuild.yaml`. |
| `pipeline/` | `streaming_pipeline.py` (pipeline Beam) e `scoring.py` (chamada em lote à API no Cloud Run). |
| `ballon_common/` | Regras compartilhadas da Silver (`preprocessing.py`, chaves F1) e detecção de projeto (`gcp.py`). |
| `api/` | API REST: `main.py` (FastAPI), `Dockerfile`, `requirements.txt`, `cloudbuild.yaml`, `validate.py`. |
| `dags/` | DAGs do Airflow: `comum.py` (alerta e `default_args`), `ingestao_e_gold.py` e `saude_servicos.py`. |
| `sql/01` a `04` | Tabelas e views de streaming, consultas da demo (incluindo métricas e prova de dedup) e view híbrida. |
| `sql/05` a `09` | Batch `2025-26` (em transação), Gold híbrida, Top 30 de 2026, export do modelo e enriquecimento/views em tempo real e qualidade (`09`). |
| `infra/` | Scripts Cloud Shell: `00_config.sh`, `01_setup.sh`, `02_run_pipeline.sh`, `03_drain.sh`, `04_run_producer.sh`, `05_deploy_partes_3_4.sh` e `06_airflow.sh`. |
| `notebooks_t1/` | Notebooks do T1 (`ingerindobronzev2.ipynb`, `silver_ballon_dor.ipynb`, `gold_ballon_dor.ipynb`) com `get_project_id()`. |
| `tests/` | Testes automatizados (CI no GitHub Actions: `.github/workflows/tests.yml`). |
| `docs/contratos.md` | Contratos de integração entre os componentes. |
| `roteiro_demo_streaming.md` | Passo a passo para teste e demonstração ao vivo. |

---

## 5. Pré-requisitos e Configuração (sem IDs fixos)

- Projeto GCP com faturamento ativo.
- **Cloud Shell** (com `gcloud`, `bq`, Cloud Build e Python 3).
- Batch do T1 já carregado pelos notebooks em `notebooks_t1/`: `silver.player_season`, `gold.player_season_features` e `gold.model_btree_ballon_dor`.
- Bucket GCS com os CSVs do T1 e cache do crawler.

```bash
git clone https://github.com/FSegurado/PDM_ballon-dor-hybrid-pipeline-gcp && cd PDM_ballon-dor-hybrid-pipeline-gcp
gcloud config set project trabalho-pdm-joao-fut   # ou o seu projeto
export DATA_BUCKET=futdados                       # ou o seu bucket (lido pelo infra/00_config.sh)
```

> **Projeto e bucket não ficam fixos no código (F4 / C7).**
> - No shell e nos scripts SQL: `infra/00_config.sh` lê o projeto ativo do `gcloud` e a variável `DATA_BUCKET`. Os arquivos em `sql/` usam o marcador explícito `gs://${DATA_BUCKET}/`, e a função `run_sql` substitui `${DATA_BUCKET}` antes de enviar ao `bq`.
> - No Cloud Run Job (`job/run_job.py`): a variável `CACHE_BUCKET` é obrigatória (definida no deploy pelo `infra/05_deploy_partes_3_4.sh`).
> - Nos notebooks do T1 (`notebooks_t1/`): todos possuem `get_project_id()` e o bucket pode ser passado via `DATA_BUCKET`.
> - No Airflow (`dags/`): projeto, bucket, controle de snapshot e e-mail de alerta são lidos exclusivamente de **Airflow Variables** (`project_id`, `data_bucket`, `ultimo_snapshot`, `alerta_email`).

---

## 6. Como executar, do zero

Todos os comandos rodam no Cloud Shell, na raiz do repositório. A ordem importa.

### 6.1 Streaming: infraestrutura e evolução de schema (uma vez)

```bash
source infra/00_config.sh
bash infra/01_setup.sh
run_sql sql/09_enriquecimento.sql   # garante as 6 colunas C1 em projetos existentes + views gold.ranking_tempo_real e gold.qualidade_streaming
```

> A subscription do Pub/Sub precisa existir **antes** do produtor publicar. Mensagens publicadas antes dela se perdem.

### 6.2 Batch 2025-26 e Gold híbrida (uma vez)

```bash
source infra/00_config.sh
gcloud storage cp players_stats_2526.csv "gs://${DATA_BUCKET}/bronze/"

run_sql sql/05_batch_2526.sql   # Bronze + Silver 2025-26 (em transação) + resultado 2026
run_sql sql/06_gold_hibrida.sql # procedure + Gold híbrida + ranking 2027 + estatísticas da API
run_sql sql/07_top30_2026.sql   # Top 30 / Top 3 de 2026 x indicados reais
```

### 6.3 Modelo no Vertex AI, produtor no Cloud Run Job e API no Cloud Run (uma vez)

```bash
source infra/00_config.sh
gcloud storage cp players_stats_final.csv "gs://${DATA_BUCKET}/cache/players_stats_2627.csv" \
  --custom-metadata=snapshot_date=$(date +%F)

bash infra/05_deploy_partes_3_4.sh
```

O script `infra/05_deploy_partes_3_4.sh` cria/atualiza: Artifact Registry (`ballon-dor`), contas de serviço (`producer-job` e `ballon-dor-api`), exportação e registro do modelo `ballon-dor-btree` no Vertex AI Model Registry, build das imagens via Cloud Build, deploy do Cloud Run Job `producer-fbref` e da API privada `ballon-dor-api`. O agendamento periódico fica inteiramente a cargo do Airflow.

### 6.4 Orquestrador Apache Airflow na VM (uma vez)

```bash
bash infra/06_airflow.sh
```

Cria a conta `airflow-orquestrador` com privilégios mínimos (`run.developer`, `run.invoker` apenas em `ballon-dor-api`, `bigquery.*`, `dataflow.viewer`, `storage.objectViewer`), provisiona a VM `airflow` (`e2-medium`, sem IP público) com Airflow standalone via `systemd`, configura o SMTP de alertas por e-mail e sincroniza `dags/`.

Para acessar a interface web do Airflow com segurança via túnel IAP:

```bash
gcloud compute ssh airflow --tunnel-through-iap -- -L 8080:localhost:8080
```

Depois abra `http://localhost:8080` no navegador. Na interface do Airflow:
- **Trigger `ingestao_e_gold`**: verifica se o `generation` do CSV no GCS mudou (`snapshot_novo`), executa o job `producer-fbref`, aguarda o Dataflow esvaziar a fila, roda `CALL gold.sp_ranking_parcial_2027()` e atualiza `ultimo_snapshot`.
- **Grid `saude_servicos`**: roda a cada 15 min verificando `api_health`, `job_producer`, `dataflow` e `qualidade_dados` (`gold.qualidade_streaming`). Com o Dataflow desligado (fora da demo), a `qualidade_dados` fica **skipped** (rosa), e não manda alerta.

### 6.5 Ligar o Dataflow para testes ou demonstração

```bash
bash infra/02_run_pipeline.sh    # sobe o Dataflow já apontando --api_url para ballon-dor-api (3 a 5 min até "Running")
```

Acompanhe pelo grafo em **Dataflow → Jobs → ballon-dor-streaming** (`LePubSub` → `1-3 ParseTipagemNomes` → `4 Deduplicacao` → `5 InferenciaCloudRun` → `GravaSilverBQ`) e pelas consultas de `sql/03_demo_queries.sql` (eventos por minuto, funil, Top 10 em tempo real, prova de dedup = 0, taxa de `erro_api` e latência p50/p95).

### 6.6 Desligar ao terminar (economizar créditos)

```bash
bash infra/03_drain.sh
gcloud dataflow jobs list --region us-central1 --status active   # até "Listed 0 items"
gcloud compute instances stop airflow                           # para a VM fora de testes/demos (cobra só o disco)
```

---

## 7. Chamar a API

A API é **privada** (`--no-allow-unauthenticated`): só responde a quem tem `roles/run.invoker` no serviço `ballon-dor-api` com token de identidade do Google. Sem o token, retorna **403 Forbidden**.

```bash
URL=$(gcloud run services describe ballon-dor-api --region us-central1 --format 'value(status.url)')
TOKEN=$(gcloud auth print-identity-token)

curl -H "Authorization: Bearer $TOKEN" "$URL/health"     # {"status":"ok"}
curl -H "Authorization: Bearer $TOKEN" "$URL/model"      # modelo do Vertex AI, features e temporadas

curl -X POST "$URL/predict" -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"instances":[{"season":2526,"league":"ENG-Premier League","pos_primary":"FW",
                     "minutes":2900,"age":25,"goals_per90":0.95,"assists_per90":0.15}]}'
```

**Validação contra o BigQuery:** `python3 api/validate.py "$URL"` compara as respostas da API com o `ML.PREDICT` na amostra exportada a cada `CALL gold.sp_ranking_parcial_2027()`.

---

## 8. Teste local (sem GCP)

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m pytest -q          # regras, grafo do Beam, scoring, job e API

# pipeline inteiro na máquina, a partir do CSV real (sem API: score_status = 'sem_api')
python producer/publisher.py --cache players_stats_final.csv --only-season 2627 --dry-run mensagens.jsonl
python pipeline/streaming_pipeline.py --input_file mensagens.jsonl --output_dir saida_local
# saida_local/bronze_raw.jsonl · silver.jsonl · errors.jsonl
```

Para rodar os testes de DAGs do Airflow (`tests/test_dags.py`), utilize um ambiente separado `.venv-airflow` com `apache-airflow[google]` e o arquivo oficial de *constraints*, evitando conflito de dependências com o Apache Beam.

---

## 9. Decisões técnicas

**Streaming, Inferência e Qualidade**
- **O crawler roda fora da nuvem; o produtor, dentro.** O FBref bloqueia acessos automatizados vindos de IPs de nuvem. O crawler grava um snapshot no GCS, e o Cloud Run Job (`producer-fbref`) publica no Pub/Sub.
- **Fluxo guiado pelas atualizações da fonte (F2).** O FBref só atualiza as estatísticas depois de cada rodada, então não existe um "evento por segundo" de verdade nessa fonte. O pipeline reage a cada atualização dela. O crawler sobe um snapshot novo para o Cloud Storage. O Airflow (DAG `ingestao_e_gold`) confere a cada 15 min se o arquivo mudou e, só nesse caso, dispara o job que publica 1 evento por jogador. O Dataflow guarda o último conteúdo de cada jogador · clube e só deixa passar o que **mudou**. Assim, cada linha nova da Silver representa uma mudança real ("o jogador X jogou e os números dele mudaram"), e só ela é pontuada pela API. Um snapshot republicado sem mudança gera 0 linhas novas e só aumenta o contador `silver/sem_mudanca`.
- **Deduplicação por mudança (F1).** O Pub/Sub entrega cada mensagem pelo menos uma vez, e o mesmo snapshot pode ser publicado de novo. O Dataflow guarda, para cada `entity_key` (jogador, clube e temporada), o último `content_key` emitido (a `entity_key` mais os números e a idade). Ele só emite o evento quando o `content_key` mudou. Nenhuma das duas chaves usa a data da coleta, então um snapshot igual com outra data também é descartado. O estado fica numa janela global, e um timer renovado a cada evento apaga a chave depois de 30 dias sem eventos dela. Os contadores `silver/sem_mudanca` e `silver/mudancas_emitidas` aparecem no painel do job. Prova: nenhum `content_key` se repete na Silver dentro da janela do job ativo. Limite: drenar o job zera o estado, e o próximo job deixa passar o snapshot inteiro uma vez.
- **Inferência em tempo real dentro do Dataflow (`5 InferenciaCloudRun`).** Após a deduplicação, o pipeline agrupa eventos com `BatchElements(1..50)` e chama `POST /predict` na API privada do Cloud Run com token OIDC da conta `dataflow-streaming`, timeout de 10 s e até 3 tentativas. Em caso de falha na API, a linha não é perdida: segue para a Silver com `predicted_score = NULL` e `score_status = 'erro_api'`, incrementando `inferencia/falhas_api`.
- **Dead-letter em tabela.** JSON quebrado, campo obrigatório vazio, texto em campo numérico, valor negativo, temporada inválida e linhas recusadas pelo BigQuery vão para `bronze.player_stats_stream_errors` com a etapa e o motivo.
- **Particionamento por dia de ingestão e clusterização por liga e jogador.** Consultas de demo e monitoramento (`gold.qualidade_streaming`) leem apenas a partição do dia (`DATE(ingest_ts) = CURRENT_DATE()`).

**Batch, Gold, Serving e Orquestração**
- **Batch tem prioridade na view híbrida (A2) e carga em transação (A5).** `silver.player_season_hybrid` filtra no streaming as temporadas ausentes no batch, garantindo que temporadas encerradas nunca sejam sobrescritas pelo streaming. A atualização de `2025-26` no batch usa `BEGIN TRANSACTION ... COMMIT TRANSACTION`.
- **O modelo não foi retreinado.** Treinado no T1 apenas com temporadas encerradas (`2017-18` a `2021-22` em treino, `2022-23` e `2023-24` em teste). O z-score é calculado por temporada.
- **Orquestrador único no Airflow (F3).** Cloud Scheduler e Scheduled Query foram removidos do `infra/05_deploy_partes_3_4.sh`; o DAG `ingestao_e_gold` coordena disparo do produtor + atualização da Gold (`CALL gold.sp_ranking_parcial_2027()`), e o DAG `saude_servicos` monitora API, Job, Dataflow e qualidade de dados com alerta por e-mail via SMTP.
- **Vertex AI sem endpoint + Cloud Run escala a zero.** O modelo fica registrado sem custo por hora e a API escala a 0 instâncias quando ociosa.

---

## 10. Evidências

- **API x BigQuery (03/11/2026):** em 45 jogadores de `2023-24`, `2025-26` e `2026-27`, a maior diferença entre a API e o `ML.PREDICT` foi de `0,00005` (`api/validate.py`).
- **Streaming x lógica do T1:** a view de streaming reproduz os `1.597` jogadores de `2025-26` da Silver pandas do T1.
- **Ballon d'Or 2026:** `gold.top30_2026` e `gold.indicados_2026_vs_previsto` comparam o Top 30 previsto com os 30 indicados reais. O `gold.top3_2026_congelado` foi gerado em `03/11/2026`, depois da cerimônia de `26/10` (teste retrospectivo).

---

## 11. Limitações conhecidas

1. **O crawler traz só a tabela "standard" do FBref** (minutos, gols, assistências, pênaltis e cartões). Métricas avançadas (xG, chutes, passes, defesa e `Team Success_PPM`) ficam nulas em `2025-26` e `2026-27` e recebem a média do treino.
2. **Sem contexto de time** (`team_rank_proxy`, `is_*_proxy`) nas temporadas do crawler, pelo mesmo motivo.
3. **Idade no formato "anos-dias"** (`29-008` -> `29`).
4. **Campanha em seleções** (Copa do Mundo) fica fora do modelo.
5. **Crawler fora da nuvem** devido ao bloqueio do FBref a IPs de datacenter.

---

## 12. Custos

| Recurso | Cobrança |
|---|---|
| Dataflow (1 worker `e2-standard-2`, Streaming Engine) | Por hora enquanto ligado. **Ligue só para testes ou demo e execute `infra/03_drain.sh`.** |
| VM Airflow (`e2-medium`, sem IP público) | ~US$ 25–30/mês se ligada 24h; **desligue fora de testes/demos (`gcloud compute instances stop airflow`)** para pagar apenas o disco. |
| Pub/Sub, streaming inserts, BigQuery | Centavos neste volume (~2 mil eventos por varredura). |
| Cloud Run (API `min-instances 0`, Job) | Apenas durante requisições ou execuções. |
| Vertex AI Model Registry (sem endpoint) | Sem custo por hora; apenas armazenamento no GCS. |
