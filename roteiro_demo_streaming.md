# Roteiro da demo: fluxo completo orquestrado pelo Airflow

Preditor Ballon d'Or · Batch (T1) + Streaming + Inferência no Dataflow + Vertex AI + API REST + Airflow
Projeto GCP: `trabalho-pdm-joao-fut` · Região: `us-central1` · BigQuery: `US`

```
crawler FBref (fora da nuvem) ─► gs://futdados/cache/players_stats_2627.csv
                                          │  a cada 15 min: o `generation` do arquivo mudou?
                          Airflow (VM `airflow`, túnel IAP) ── DAG ingestao_e_gold
                            │ snapshot_novo ► Cloud Run Job producer-fbref ► espera 3 min ► CALL gold.sp_ranking_parcial_2027() ► marca_snapshot
                            │ DAG saude_servicos (a cada 15 min): API, job, Dataflow e qualidade dos dados ─► e-mail se falhar
                            ▼
                  Pub/Sub fbref-player-stats-stream ─► Dataflow ballon-dor-streaming
                                                         ├─► bronze.player_stats_stream_raw
                                                         ├─► dedup por mudança ─► 5 InferenciaCloudRun ⇄ Cloud Run ballon-dor-api ─► silver.player_stats_stream
                                                         └─► bronze.player_stats_stream_errors (dead-letter)
                  silver.player_season_hybrid (batch + streaming) ─► CALL ─► gold.* ─► gold.ranking_parcial_2027 / ranking_tempo_real
                  Vertex AI Model Registry: ballon-dor-btree ◄─ gs://futdados/models/ballon_dor_btree/v1/
```

Quem dispara é **só o Airflow**: o Cloud Scheduler `producer-fbref-diario` e a scheduled query `gold-hibrida-diaria` ficam desligados (F3), para não haver execução dupla.

Duração do teste completo: ~40 min (15 deles esperando o Dataflow subir). A demo cronometrada tem 10 min no máximo (meta de 8 min no ensaio).

---

## 1. Pré-requisitos (Pessoa 4)

No Cloud Shell (ou na sua máquina com o `gcloud` instalado):

```bash
git clone https://github.com/FSegurado/PDM_ballon-dor-hybrid-pipeline-gcp.git && cd PDM_ballon-dor-hybrid-pipeline-gcp
git checkout main && git pull
gcloud auth login                       # no Cloud Shell já vem logado
gcloud config set project trabalho-pdm-joao-fut
gcloud billing projects describe trabalho-pdm-joao-fut --format 'value(billingEnabled)'   # tem que ser True
python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
pytest -q                               # tem que passar
```

Os testes dos DAGs (`tests/test_dags.py`) só rodam num segundo venv com Airflow, porque o Airflow e o Apache Beam brigam nas dependências (no `.venv` normal eles são pulados):

```bash
python3 -m venv .venv-airflow
PY=$(.venv-airflow/bin/python -c 'import sys;print(f"{sys.version_info.major}.{sys.version_info.minor}")')
.venv-airflow/bin/pip install "apache-airflow[google]==2.11.2" pytest \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.11.2/constraints-${PY}.txt"
.venv-airflow/bin/python -m pytest tests/test_dags.py -q
```

Sua conta precisa de permissão para o túnel IAP (`roles/iap.tunnelResourceAccessor`; o owner do projeto já tem).

---

## 2. Subir do zero, em ordem

| # | Passo | Quem escreve | Comando |
|---|---|---|---|
| 1 | Configuração e tabelas do BigQuery | Pessoa 3 | `source infra/00_config.sh` e os SQL `sql/01` a `sql/09` na ordem do README |
| 2 | Pub/Sub, IAM do Dataflow e API | Pessoa 2 | `bash infra/01_setup.sh` e a parte da API de `bash infra/05_deploy_partes_3_4.sh` |
| 3 | Job `producer-fbref` e Model Registry | Pessoa 3 | `bash infra/05_deploy_partes_3_4.sh` |
| 4 | **Airflow: conta, rede, VM e DAGs** | Pessoa 4 | `ALERTA_EMAIL=<quem recebe> SMTP_USER=<gmail que envia> bash infra/06_airflow.sh` |
| 5 | **Senha de app do Gmail** (só na VM, nunca no Git) | Pessoa 4 | `bash infra/06_airflow.sh smtp` (a senha é digitada sem eco) |

O passo 4 leva de 10 a 15 min (instalação do Airflow na VM). Ele cria: conta `airflow-orquestrador` (sem chave JSON), Cloud NAT (a VM não tem IP público), a VM `airflow` (e2-medium, Debian 12, Airflow 2.11.2 com o arquivo de constraints oficial, em venv próprio, Postgres local) e o serviço `systemd`. Os DAGs vêm do `git pull` da `main` (a VM puxa sozinha a cada 5 min). As Variables `project_id`, `data_bucket`, `ultimo_snapshot` e `alerta_email` são criadas na instalação.

Conferir:

```bash
bash infra/06_airflow.sh status                      # VM RUNNING, airflow e postgresql active
bash infra/06_airflow.sh af dags list                # ingestao_e_gold, saude_servicos, teste_alerta
bash infra/06_airflow.sh af variables list           # as 4 Variables
```

---

## 3. Antes da demo (T-20 min)

### 3.1 Ligar a VM e abrir o túnel (Pessoa 4)

```bash
bash infra/06_airflow.sh ligar          # a VM leva ~1 min; o Airflow volta sozinho (systemd), mais ~1 min
bash infra/06_airflow.sh tunel          # deixe aberto; a interface fica em http://localhost:8080
```

No Cloud Shell, use **Visualização na Web → Mudar a porta → 8080**. Usuário `admin`; a senha:

```bash
gcloud compute ssh airflow --zone us-central1-a --tunnel-through-iap \
  --command 'sudo cat /opt/airflow/home/standalone_admin_password.txt'
```

Na interface, ligue os DAGs `ingestao_e_gold` e `saude_servicos` (chave "pausado"). Para a demo disparar de verdade, **zere a Variable**, senão o `snapshot_novo` vê o mesmo arquivo e pula tudo (isso também é um teste: "snapshot sem novidade"). **Zere só na hora do Trigger (seção 4):** se o ciclo automático de 15 min rodar antes, ele publica o snapshot completo (~20 min) e o seu Trigger fica na fila.

```bash
bash infra/06_airflow.sh af variables set ultimo_snapshot ""
```

### 3.2 Limpar a fila do Pub/Sub (importante)

Se houve execuções antes, as mensagens ficam esperando na subscription. Se o Dataflow subir com essa fila cheia, ele trata tudo de uma vez e a deduplicação descarta o replay ao vivo. Descarte a fila antes de ligar o job:

```bash
gcloud pubsub subscriptions seek fbref-player-stats-dataflow \
  --time="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
```

### 3.3 Ligar o Dataflow (Pessoa 1)

Pré-requisitos: a API está publicada (o `infra/02` lê a URL do `ballon-dor-api` e para com erro se ela não existir) e as colunas do C1 estão aplicadas (`sql/09`); sem elas, toda linha vai para a dead-letter.

1. De 10 a 15 min antes da apresentação: `bash infra/02_run_pipeline.sh`.
2. **Dataflow → Jobs → `ballon-dor-streaming`**: espere "Running" (3 a 5 min).
3. No grafo, confira `LePubSub`, `1-3 ParseTipagemNomes`, `4 Deduplicacao`, `5 InferenciaCloudRun` e `GravaSilverBQ`. Nas métricas do job aparecem `eventos_validos`, `sem_mudanca`, `mudancas_emitidas`, `predicoes_ok` e `falhas_api`.
4. Um job novo começa com o estado vazio: o primeiro snapshot passa inteiro e `mudancas_emitidas` fica perto do número de jogadores com minutos. Um segundo envio do mesmo snapshot só aumenta `sem_mudanca`.

### 3.4 Aquecer a API (evita o cold start)

```bash
URL=$(gcloud run services describe ballon-dor-api --region us-central1 --format 'value(status.url)')
curl -s -H "Authorization: Bearer $(gcloud auth print-identity-token)" "$URL/health"     # {"status":"ok"}
```

Para não arriscar na apresentação: `gcloud run services update ballon-dor-api --region us-central1 --min-instances 1` (cobra enquanto ligado; volte a 0 no passo 6).

### 3.5 Abas abertas

Airflow (`ingestao_e_gold` → Graph), Cloud Run → Jobs → `producer-fbref`, Dataflow → `ballon-dor-streaming`, BigQuery (consultas do `sql/03`), Pub/Sub → Assinaturas, e a aba dos slides com os prints (plano B).

---

## 4. Rodar

**Trigger do `ingestao_e_gold`** (Pessoa 4), com `limite` e `delay` para caber na demo:

1. Zere a Variable: `bash infra/06_airflow.sh af variables set ultimo_snapshot ""`.
2. Logo em seguida, na interface do Airflow, botão ▶ **Trigger DAG** (ou **Trigger DAG w/ config**). No formulário, preencha `limite` = `300` e `delay` = `0.1` e confirme. Depois abra o **Graph**.

Pelo terminal, o mesmo disparo:

```bash
bash infra/06_airflow.sh af dags trigger ingestao_e_gold --conf '{"limite":"300","delay":"0.1"}'
```

| Parâmetro | O que faz | Na demo | Se ficar no padrão |
|---|---|---|---|
| `limite` | máximo de eventos que o job publica (`LIMIT`) | `300` | vazio = snapshot completo |
| `delay` | segundos entre eventos (`DELAY`) | `0.1` | `0.5` (completo leva ~20 min) |

Os dois valem só para essa execução; o ciclo automático usa o padrão. Com `limite`, o `marca_snapshot` marca o snapshot como processado mesmo publicando só uma parte. Para publicar o resto depois, zere a `ultimo_snapshot` e dispare sem `limite`.

| Tarefa | O que acontece | ✅ Esperado |
|---|---|---|
| `snapshot_novo` | Compara o `generation` do CSV com a Variable `ultimo_snapshot` | Verde, e o log diz `NOVO`. Se o arquivo não mudou, ela fica **skipped** e as outras também (não é erro) |
| `job_producer_fbref` | Executa o Cloud Run Job e espera ele terminar | Verde; em **Cloud Run → Jobs → producer-fbref → Execuções** aparece uma execução nova |
| `espera_dataflow` | Espera fixa de 3 min para o Dataflow esvaziar a fila | Verde depois de 3 min |
| `gold_call` | `CALL gold.sp_ranking_parcial_2027()` | Verde; **BigQuery → Histórico de jobs** mostra o `CALL` rodado pela conta `airflow-orquestrador` |
| `marca_snapshot` | Grava o `generation` na Variable `ultimo_snapshot` | Verde. Um novo Trigger agora vira tudo **skipped** |

O tempo do job depende do `limite` e do `delay`; depois dele vêm os 3 min fixos do `espera_dataflow`. Ensaie com os valores da demo e cronometre; se o Graph não ficar verde a tempo, mostre o Trigger e passe para o print do Graph verde.

**Alerta por e-mail** (Pessoa 4/3): Trigger do DAG `teste_alerta`. A tarefa falha de propósito, tenta de novo uma vez e, na falha final, chega um e-mail em `alerta_email`. Esse e-mail é o print da etapa 12 (junto com o Grid do `saude_servicos`).

---

## 5. Onde abrir no GCP (13 etapas e donos dos prints)

| # | Etapa | Dono do print | Onde abrir no GCP |
|---|---|---|---|
| 1 | Snapshot novo no bucket | Pessoa 1 | Cloud Storage → `futdados/cache/players_stats_2627.csv` (data do objeto) |
| 2 | Airflow detecta e dispara | **Pessoa 4** | Compute Engine → VM `airflow` (Em execução, sem IP externo) + Airflow (túnel) → `ingestao_e_gold` → Graph |
| 3 | Job publica os eventos | **Pessoa 4** | Cloud Run → Jobs → `producer-fbref` → Execuções → Logs (`"msg":"fim"`) |
| 4 | Fila esvaziando | Pessoa 1 | Pub/Sub → Assinaturas → `fbref-player-stats-dataflow` → Métricas |
| 5 | Evento bruto | Pessoa 3 | BigQuery → `bronze.player_stats_stream_raw` |
| 6 | Validação e dedup por mudança | Pessoa 1 | Dataflow → `ballon-dor-streaming` → grafo e contadores `sem_mudanca` e `mudancas_emitidas` |
| 7 | Inferência via Cloud Run | Pessoa 2 | Dataflow → passo `5 InferenciaCloudRun` + Cloud Run → `ballon-dor-api` → Métricas e Logs |
| 8 | Silver enriquecida | Pessoa 2 | BigQuery → `silver.player_stats_stream` → Visualizar (`predicted_score`) |
| 9 | Rejeitados com motivo | Pessoa 3 | BigQuery → `bronze.player_stats_stream_errors` |
| 10 | Gold atualizada pelo DAG | **Pessoa 4** | BigQuery → Histórico de jobs (o `CALL` da conta do Airflow) + `gold.ranking_parcial_2027` (`gerado_em`) e `gold.ranking_tempo_real` |
| 11 | Modelo registrado | Pessoa 2 | Vertex AI → Model Registry → `ballon-dor-btree` |
| 12 | Saúde e alerta | Pessoa 3 | Airflow → `saude_servicos` → Grid + e-mail de alerta recebido |
| 13 | Desligar | Pessoa 1 | Dataflow → Jobs → status "Drained" |

### Prints da Pessoa 4 (tirar no ensaio, com o horário visível)

1. **Etapa 2a**: Compute Engine → Instâncias de VM: `airflow`, "Em execução", IP externo vazio.
2. **Etapa 2b**: Airflow → `ingestao_e_gold` → **Graph** com as 5 tarefas verdes (e o botão Trigger visível, em outro print, se couber).
3. **Etapa 2c**: o log do `snapshot_novo` com `generation ... NOVO` (prova de que o Airflow detectou o snapshot).
4. **Etapa 3**: Cloud Run → Jobs → `producer-fbref` → Execuções (a execução criada pelo Airflow) e os Registros com `inicio`, `progresso` e `fim`.
5. **Etapa 10a**: BigQuery → Histórico de jobs (do projeto): o `CALL gold.sp_ranking_parcial_2027` rodado pela conta `airflow-orquestrador`.
6. **Etapa 10b**: `SELECT MAX(gerado_em) FROM gold.ranking_parcial_2027` (e o top 10) logo depois do `CALL`.
7. **Alerta**: o e-mail de falha recebido (assunto `Airflow alert: ...teste_alerta...`) e o Graph do `teste_alerta` com a tarefa vermelha.
8. Extra para os slides: Logs Explorer com o filtro `protoPayload.authenticationInfo.principalEmail="airflow-orquestrador@trabalho-pdm-joao-fut.iam.gserviceaccount.com"`.

---

## 6. Depois: desligar

```bash
bash infra/03_drain.sh                                           # Pessoa 1
gcloud dataflow jobs list --region us-central1 --status active   # repita até "Listed 0 items"
bash infra/06_airflow.sh parar                                   # PARA a VM: parada, só o disco cobra
gcloud run services update ballon-dor-api --region us-central1 --min-instances 0   # só se subiu para 1 no 3.4
```

> **Crédito:** a VM ligada custa ~US$ 0,04/h (≈ US$ 27 por mês). Ligue só para testar ou apresentar e pare sempre depois. O Dataflow cobra por hora enquanto estiver ligado, mesmo sem mensagens. O Cloud Run Job, a API com 0 instâncias e o modelo sem endpoint custam centavos.

---

## 7. Se der errado

| Sintoma | Solução |
|---|---|
| Interface do Airflow não abre | `bash infra/06_airflow.sh status`. Se a VM está `TERMINATED`, `bash infra/06_airflow.sh ligar` e espere ~2 min. Se o `airflow` não está `active`: `gcloud compute ssh airflow --zone us-central1-a --tunnel-through-iap --command 'sudo systemctl restart airflow'` |
| Túnel recusa conexão (`failed to connect to backend`) | A VM ainda está subindo, ou falta `roles/iap.tunnelResourceAccessor`. Espere 1 min e tente de novo |
| `snapshot_novo` ficou verde, o resto **skipped** | O snapshot é o mesmo do último ciclo. Para forçar: `bash infra/06_airflow.sh af variables set ultimo_snapshot ""` e novo Trigger |
| O Trigger fica em **queued** | Já há uma execução do `ingestao_e_gold` rodando (só roda uma por vez). Espere terminar ou, no **Graph** dela, marque como falha; depois zere a `ultimo_snapshot` e dispare de novo |
| Uma tarefa falhou | Clique nela → **Logs**, ou `bash infra/06_airflow.sh logs ingestao_e_gold <tarefa>`. Se for `job_producer_fbref`, veja os Registros do job (`snapshot não encontrado` = suba o CSV para `gs://futdados/cache/players_stats_2627.csv`) |
| `403` em `gold_call` ou `job_producer_fbref` | Falta papel na conta `airflow-orquestrador`: rode de novo `bash infra/06_airflow.sh` (é idempotente) |
| E-mail de alerta não chega | `bash infra/06_airflow.sh smtp` (senha de app do Gmail na VM), confira a Variable `alerta_email` e a caixa de spam. O GCP bloqueia a porta 25: o SMTP usa 587 |
| `Billing account ... is not open` | O crédito acabou. Não dá para resolver na hora: use o plano B |
| `02_run_pipeline.sh` recusa: job com esse nome já existe | Há um job ativo. Use esse, ou rode `03_drain.sh` e espere ele sair da lista |
| `tratados` não cresce, `brutos` sim | A deduplicação descartou um replay (a fila não foi limpa no 3.2, ou o job já tinha recebido o snapshot). É o esperado: explique, ou drene e ligue o job de novo |
| Consultas com `CURRENT_DATE()` vazias à noite | O BigQuery usa UTC: depois das 21h em Brasília já é o dia seguinte. Use `DATE(ingest_ts) >= CURRENT_DATE() - 1` |
| API responde 403 com token | `TOKEN=$(gcloud auth print-identity-token)` de novo; sua conta precisa de `roles/run.invoker` (owner já tem) |
| `/predict` devolve 422 `temporada ... sem estatísticas` | Use uma temporada exportada (veja `temporadas_com_estatisticas` no `/model`) |
| Primeira chamada à API demorada | Cold start. Faça o 3.4 antes |

**Plano B (Airflow fora do ar):** rode o job direto, `gcloud run jobs execute producer-fbref --region us-central1 --wait`, depois o `CALL` no BigQuery, e mostre o print do Graph verde do ensaio.
**Plano B (produtor):** se o Cloud Run Job falhar, use o produtor local no Cloud Shell: `bash infra/04_run_producer.sh players_stats_final.csv --delay 0.3 --limit 300`.
**Plano B (GCP fora do ar):** abra a aba dos slides com os prints das 13 etapas.

---

## Na apresentação (10 min): quem mostra o quê

| Tempo | O que mostra | Quem |
|---|---|---|
| 0:00–1:30 | Diagrama da arquitetura (1 slide) | Pessoa 3 |
| 1:30–3:00 | Trigger do `ingestao_e_gold` e o Graph ficando verde | Pessoa 4 |
| 3:00–4:00 | Dataflow: dedup por mudança (contadores no grafo) | Pessoa 1 |
| 4:00–6:30 | Inferência: a API recebendo as chamadas, Silver enriquecida e ranking em tempo real | Pessoa 2 |
| 6:30–7:30 | Gold atualizada pelo DAG (tarefa do `CALL` verde) | Pessoa 4 |
| 7:30–8:30 | Saúde e e-mail de alerta | Pessoa 3 |
| 8:30–10:00 | Prova de dedup = 0 e encerramento | Pessoa 1 |

Deixe a VM ligada e o túnel aberto, o Dataflow Running, a fila limpa (3.2), e a API aquecida (3.4) antes de começar. A `ultimo_snapshot` é zerada só na hora do Trigger (seção 4). Se uma etapa não responder em 30 s, passe para o print dela.

---

# Anexos: detalhe por componente

Os passos abaixo continuam valendo; o produtor e o `CALL` agora são disparados pelo Airflow (seções 3 e 4), e os comandos manuais ficam como plano B e para testes isolados.

## A. Batch: o histórico já está no BigQuery

No BigQuery Studio, consulta 7 do `sql/03_demo_queries.sql`:

```sql
SELECT origem, season_label, COUNT(*) AS jogadores, ROUND(AVG(goals_per90), 3) AS media_gols_90
FROM silver.player_season_hybrid
GROUP BY origem, season_label
ORDER BY season_label;
```

✅ Esperado: `batch` de 2017-18 até **2025-26** (a 2025-26 veio do `sql/05`) e `streaming` em **2026-27** (se já houve teste antes).

O que falar: o batch cuida das temporadas encerradas; o streaming, da temporada em andamento. As duas se encontram nesta view, com o mesmo schema.

---

## B. Streaming: produtor → Pub/Sub → Dataflow → BigQuery

### B.1 Disparar o produtor (Cloud Run Job)

Execução manual (plano B), a mesma que o Airflow faz na tarefa `job_producer_fbref`. No teste completo, publique tudo, mais rápido que o padrão:

```bash
gcloud run jobs execute producer-fbref --region us-central1 --update-env-vars DELAY=0.1
#  ~2 mil jogadores × 0,1 s ≈ 3 a 4 min
#  na apresentação, mais curto:  --update-env-vars LIMIT=300,DELAY=0.2   (≈ 1 min)
```

Acompanhe em **Cloud Run → Jobs → producer-fbref → Execuções → Registros**: linhas `inicio`, `progresso` e `fim`.

### B.2 Grafo do Dataflow

Clique nas caixas `LePubSub`, `1-3 ParseTipagemNomes`, `4 Deduplicacao` e `GravaSilverBQ`. Os contadores de elementos sobem.

### B.3 Consultas no BigQuery (`sql/03_demo_queries.sql`)

| # | O que mostrar | ✅ Esperado |
|---|---|---|
| 1 | Eventos por minuto. Rode duas vezes. | O número do minuto atual cresce. |
| 3 | Funil bruto → tratado → rejeitado. | `brutos ≈ tratados` na primeira execução do dia. |
| 4 | Dead-letter. | Normalmente vazia: o produtor não injeta erros. A validação está ativa, e os casos de erro estão nos `tests/`. |
| 2 | Latência Pub/Sub → Silver. | Poucos segundos. |
| 5 | Top G+A por 90 na Silver de streaming (view). | Jogadores da 2026-27 já qualificados. |
| 6 | Corte proporcional de minutos por liga. | `corte_minutos` < 900, proporcional às rodadas. |

### B.4 Teste da deduplicação (opcional, 1 min)

Publique de novo uma parte do mesmo snapshot:

```bash
gcloud run jobs execute producer-fbref --region us-central1 --update-env-vars LIMIT=50,DELAY=0.1 --wait
```

Rode a consulta 3 de novo. ✅ `brutos` sobe 50, `tratados` não muda. O Bronze guarda tudo; a Silver descarta a repetição.

> O Dataflow lembra cada chave por 30 dias, então o mesmo snapshot republicado amanhã (pelo Airflow) também é descartado. O que zera o estado é drenar o job e ligar de novo; nesse caso a view continua pegando só a última coleta.

---

## C. Gold: batch + streaming no mesmo modelo

### C.1 Ranking parcial 2027 (o Airflow roda o `CALL`; aqui, na hora)

A tarefa `gold_call` do `ingestao_e_gold` já roda isto depois do job. Para uma conferência avulsa, rode na hora:

```sql
CALL `gold.sp_ranking_parcial_2027`();

SELECT origem, split, season_label, COUNT(*) AS jogadores
FROM gold.player_season_features
GROUP BY origem, split, season_label
ORDER BY season_label;

SELECT posicao_prevista, player, club_main, league, minutes, score_previsto,
       rodadas_jogadas, rodadas_total, ultima_coleta
FROM gold.ranking_parcial_2027
ORDER BY posicao_prevista
LIMIT 10;
```

✅ Esperado: Gold com `train`/`test` no histórico e `inference` em 2025-26 e 2026-27 (`origem = streaming`), e o top 10 parcial da 2026-27 com `gerado_em` de agora.

### C.2 Ballon d'Or 2026: previsto x real

```sql
SELECT * FROM gold.top3_2026_congelado ORDER BY posicao_prevista;

SELECT posicao_prevista, player, club_main, score_previsto, indicado_real, rank_real
FROM gold.top30_2026 ORDER BY posicao_prevista;

SELECT rank_real, jogador_real, previsto.posicao_prevista, previsto.player, status_casamento
FROM gold.indicados_2026_vs_previsto ORDER BY rank_real;
```

O que falar: quantos dos 30 indicados reais o modelo pôs no top 30 (consulta de conferência no fim do `sql/07`). O modelo foi treinado só com o histórico, então não viu o resultado de 2026. Mas o Top 3 foi "congelado" em 03/11, depois da cerimônia: apresente como teste retrospectivo, não como previsão feita antes.

---

## D. MLOps: Vertex AI + API REST no Cloud Run

### D.1 Modelo no Vertex AI Model Registry

```bash
gcloud ai models list --region us-central1 --filter displayName=ballon-dor-btree
```

No console: **Vertex AI → Model Registry → ballon-dor-btree** (artefato em `gs://futdados/models/ballon_dor_btree/v1/model/`, sem endpoint, então não cobra por hora).

### D.2 API: privada, saúde e origem do modelo

```bash
URL=$(gcloud run services describe ballon-dor-api --region us-central1 --format 'value(status.url)')
TOKEN=$(gcloud auth print-identity-token)

curl -s -o /dev/null -w 'sem token: HTTP %{http_code}\n' "$URL/health"     # ✅ 403: API privada
curl -s -H "Authorization: Bearer $TOKEN" "$URL/health"                     # ✅ {"status":"ok"}
curl -s -H "Authorization: Bearer $TOKEN" "$URL/model" | python3 -m json.tool | head -15
#  ✅ registro_vertex.name = projects/.../models/...  → a API carregou o modelo pelo Vertex AI
```

### D.3 Predição em tempo real, com latência

```bash
curl -s -w '\n⏱  %{time_total}s\n' -X POST "$URL/predict" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"instances":[
        {"season":2526,"league":"ENG-Premier League","pos_primary":"FW","minutes":2900,"age":25,"goals_per90":0.95,"assists_per90":0.15},
        {"season":2526,"league":"ESP-La Liga","pos_primary":"DF","minutes":3000,"age":28,"goals_per90":0.05,"assists_per90":0.10}
      ]}'
```

✅ Esperado: JSON com `predicoes` (o atacante com score bem maior que o zagueiro) e tempo bem abaixo de 1 s com a API aquecida.

**Postman:** POST em `$URL/predict`, aba Authorization → Bearer Token → cole a saída de `gcloud auth print-identity-token` (vale 1 h), e o mesmo corpo JSON.

### D.4 Jogadores reais do streaming pela API (opcional)

```bash
bq query --use_legacy_sql=false --format=json \
  'SELECT player, league, pos_primary, minutes, age, goals_per90, assists_per90
   FROM silver.player_season_stream ORDER BY ga_per90 DESC LIMIT 3' > top3.json

python3 - <<'EOF' > pedido.json
import json
rows = json.load(open("top3.json"))
txt = ("player", "league", "pos_primary")
print(json.dumps({"instances": [{"season": 2627, **{k: (v if k in txt else float(v))
                  for k, v in r.items() if v is not None}} for r in rows]}))
EOF

curl -s -X POST "$URL/predict" -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" -d @pedido.json | python3 -m json.tool
```

As predições vêm na mesma ordem dos jogadores do `top3.json`. O score bate com o `gold.ranking_parcial_2027` quando a API subiu depois do último `CALL` (cada `CALL` exporta a média e o desvio que a API lê na subida). Se a API já estava ligada antes do `CALL`, ela ainda usa os números antigos até a próxima subida.

### D.5 API x BigQuery (evidência para os slides)

```bash
python3 api/validate.py "$URL"
```

✅ Esperado: `45 jogadores | maior diferença API x ML.PREDICT = 0.0000x` e saída 0.

---
