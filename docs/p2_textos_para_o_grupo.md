# Pessoa 2 — textos e avisos para o grupo

## Para a Pessoa 4 — roteiro (`roteiro_demo_streaming.md`)

### 1. Configurar IAM do Dataflow e publicar a API (Pessoa 2)

Pré-requisitos:

- Projeto ativo no Cloud Shell (`gcloud config set project trabalho-pdm-joao-fut`).
- Estatísticas da temporada atual (`2627`) já exportadas no GCS pelo `CALL gold.sp_ranking_parcial_2027()` (sem a temporada atual, a API recusa subir — A11).

**Publicar a API em revisão de teste (sem derrubar a versão em produção):**

```bash
source infra/00_config.sh
AR_REPO="ballon-dor"
TAG="$(date +%Y%m%d-%H%M%S)"
API_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/ballon-dor-api:${TAG}"
SA_API="ballon-dor-api@${PROJECT_ID}.iam.gserviceaccount.com"

gcloud builds submit --config api/cloudbuild.yaml --substitutions "_IMAGE=${API_IMAGE}" .

gcloud run deploy ballon-dor-api \
  --region "${REGION}" \
  --image "${API_IMAGE}" \
  --service-account "${SA_API}" \
  --no-allow-unauthenticated \
  --memory 1Gi --min-instances 0 --max-instances 2 \
  --set-env-vars "GOOGLE_CLOUD_PROJECT=${PROJECT_ID},VERTEX_REGION=${REGION},VERTEX_MODEL=ballon-dor-btree" \
  --no-traffic --tag teste
```

**Testar a revisão `teste` com `curl` autenticado:**

```bash
TEST_URL="$(gcloud run services describe ballon-dor-api --region us-central1 --format json \
  | python3 -c "import json,sys; s=json.load(sys.stdin); print(next(t['url'] for t in s['status']['traffic'] if t.get('tag')=='teste'))")"
TOKEN="$(gcloud auth print-identity-token)"

# 1) Saúde (tem que responder {"status":"ok"})
curl -s -H "Authorization: Bearer ${TOKEN}" "${TEST_URL}/health"
echo

# 2) Predição em lote de 2 jogadores (conferir o campo estável "score")
curl -s -w '\n⏱  %{time_total}s\n' -X POST "${TEST_URL}/predict" \
  -H "Authorization: Bearer ${TOKEN}" -H "Content-Type: application/json" \
  -d '{"instances":[
        {"season":2627,"league":"ESP-La Liga","pos_primary":"FW","minutes":1200,"age":19,"goals_per90":0.85,"assists_per90":0.40},
        {"season":2627,"league":"ENG-Premier League","pos_primary":"DF","minutes":1500,"age":27,"goals_per90":0.05,"assists_per90":0.10}
      ]}'

# 3) Validação API x ML.PREDICT
python3 api/validate.py "${TEST_URL}"
```

**Promover a nova revisão para 100% do tráfego (no CP1) e garantir o IAM (A4 / C8):**

```bash
gcloud run services update-traffic ballon-dor-api --region us-central1 --to-latest
bash infra/01_setup.sh
```

> O `infra/01_setup.sh` restringe `roles/storage.objectAdmin` da conta `dataflow-streaming` apenas ao bucket do Dataflow (`${BUCKET}`) e concede `roles/run.invoker` apenas no serviço `ballon-dor-api`.

### 2. Testes negativos (CP2 — comandados pela Pessoa 2)

1. **Queda / falha da API (`erro_api` + alerta por e-mail):**
   - Simule falha de permissão removendo temporariamente `roles/run.invoker` de `dataflow-streaming` em `ballon-dor-api` (ou apontando para URL inválida num teste controlado) e dispare eventos novos.
   - Confira na Silver (`silver.player_stats_stream`) que **nenhuma linha se perdeu**: os eventos chegam com `predicted_score IS NULL` e `score_status = 'erro_api'`, e o contador `inferencia/falhas_api` sobe no Dataflow.
   - Em paralelo, se o serviço ficar indisponível/sem permissão para o Airflow, o DAG `saude_servicos` falha na tarefa `api_health` e dispara o e-mail de alerta.
   - Restaure em seguida com `bash infra/01_setup.sh`.
2. **Deduplicação por mudança (mesmo snapshot 2x):**
   - Execute o produtor duas vezes com o mesmo snapshot.
   - Na 2ª vez, confira `silver/sem_mudanca` subindo no Dataflow e **0 linhas novas** na Silver (`COUNT(*)` inalterado).
3. **Orquestração idempotente (`ingestao_e_gold` sem snapshot novo):**
   - Sem subir novo CSV no bucket, acione o `ingestao_e_gold`.
   - Confira no Airflow que `snapshot_novo` encerra o fluxo e as tarefas seguintes ficam marcadas como **skipped**.

## Avisos para os donos dos contratos

- **Pessoa 1 (C2 + empacotamento Dataflow):**
  - `pipeline/scoring.py` mantém a assinatura exata `build_instance(row)` e `ScoreWithApi(api_url, post_fn=None)`. Quando `api_url` é `None` (teste local), as linhas seguem com `score_status = 'sem_api'`.
  - **Atenção ao `setup.py`:** hoje `setup.py` só inclui `packages=setuptools.find_packages(include=["ballon_common", "ballon_common.*"])`, e `streaming_pipeline.py` usa `save_main_session = False`. Para o worker remoto do Dataflow importar `pipeline.scoring`, vale incluir `"pipeline", "pipeline.*"` no `setup.py` (no PR da Pessoa 1 que liga o passo no grafo).
- **Pessoa 3 (C3):**
  - Cada item de `predicoes` em `POST /predict` agora traz `"score"` (campo estável do C3) mantendo `"predicted_ballon_dor_score"`.
  - A API recarrega automaticamente `feature_stats_*` do GCS a cada 1 h (`STATS_TTL_SECONDS=3600`) e falha na subida se a temporada atual (`CURRENT_SEASON=2627`) não estiver presente (A11).
- **Pessoa 4 (C8):**
  - `infra/01_setup.sh` concede `roles/run.invoker` no serviço `ballon-dor-api` para `dataflow-streaming`. A permissão equivalente para `airflow-orquestrador` fica em `infra/06_airflow.sh`.

