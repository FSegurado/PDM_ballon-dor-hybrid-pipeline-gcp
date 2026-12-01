# Contratos de integração

Cada pessoa programa contra estes contratos, não contra o código do outro. Eles só mudam com aviso aos 4.

| # | Contrato | Quem produz | Quem consome | Definição |
| --- | --- | --- | --- | --- |
| C1 | Schema da Silver enriquecida (`silver.player_stats_stream`) | Pessoa 3 (cria no BQ) | Pessoas 1 e 2 (gravam) | Colunas novas: `entity_key STRING`, `content_key STRING`, `predicted_score FLOAT64`, `model_version STRING`, `scored_at TIMESTAMP`, `score_status STRING` (`ok`, `erro_api` ou `sem_api`). `entity_key` = hash(temporada, liga, clube, `player_key`); `content_key` = hash(`entity_key`, números, idade). Nenhuma das duas usa a data da coleta |
| C2 | Interface do passo de inferência | Pessoa 2 | Pessoa 1 | `pipeline/scoring.py` exporta `build_instance(row) -> dict` e `ScoreWithApi(api_url, post_fn=None)`. Entrada: lista de linhas da Silver (saída do `BatchElements`). Saída: cada linha com as 4 colunas de score. Sem `api_url` (teste local com `--input_file`), as linhas seguem com `score_status = 'sem_api'` |
| C3 | API REST | Pessoa 2 | Pessoas 1 e 3 | `POST /predict` com `{"instances": [...]}`; `predicoes` volta **na mesma ordem** dos `instances`, cada item com `score`. `GET /health` = `{"status":"ok"}`. Autenticação por token de identidade |
| C4 | Contadores do Beam | Pessoas 1 e 2 | Demo e slides | `silver/eventos_validos`, `silver/sem_mudanca`, `silver/mudancas_emitidas`, `inferencia/predicoes_ok`, `inferencia/falhas_api` |
| C5 | Nomes no GCP | Todos | Todos | Job `producer-fbref`, serviço `ballon-dor-api`, Dataflow `ballon-dor-streaming`, região `us-central1`, snapshot em `gs://${DATA_BUCKET}/cache/players_stats_2627.csv`, contas `dataflow-streaming` e `airflow-orquestrador` |
| C6 | Consulta de qualidade | Pessoa 3 | DAG `saude_servicos` (Pessoa 3) | View `gold.qualidade_streaming` com 1 linha e 3 booleanos: `sem_duplicatas`, `rejeitados_ok`, `dados_recentes` |
| C7 | Configuração | Pessoa 3 (`infra/00`) e Pessoa 4 (Variables) | Todos | Projeto e bucket só pelo `infra/00_config.sh` no shell e pelas Airflow Variables (`project_id`, `data_bucket`, `ultimo_snapshot`, `alerta_email`) no Airflow. Nada escrito à mão em SQL ou Python |
| C8 | IAM | Pessoa 2 (`infra/01`) e Pessoa 4 (`infra/06`) | Todos | `run.invoker` concedido só no serviço `ballon-dor-api`, para as contas `dataflow-streaming` e `airflow-orquestrador` |
| C9 | Base comum dos DAGs | Pessoa 4 | Pessoa 3 | `dags/comum.py` exporta `default_args` (`retries=1`, `email_on_failure=True`, e-mail da Variable `alerta_email`). Os dois DAGs importam dele, nenhum define o próprio alerta |

**Regra de ouro:** enquanto a parte do outro não está pronta, use uma versão falsa que respeita o contrato (API falsa via `post_fn`, tabela de teste com as colunas do C1).
