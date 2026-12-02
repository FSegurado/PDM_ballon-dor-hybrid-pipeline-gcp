# Experimento: retreino do modelo da Bola de Ouro

Retreino com dados do [openfootball](https://github.com/openfootball) (CC0) e da [Wikipedia](https://en.wikipedia.org/wiki/Ballon_d%27Or) (CC BY-SA). **É um experimento:** o modelo oficial (`gold.model_btree_ballon_dor`), a API e o Airflow não usam nada desta pasta. A decisão D7 do grupo é "sem retreino do modelo".

## O que há aqui

| Arquivo | Para quê |
|---|---|
| [relatorio_retreino.md](relatorio_retreino.md) | resultado do retreino e a cópia no BigQuery |
| [relatorio_experimento_modelo.md](relatorio_experimento_modelo.md) | primeiro experimento (só liga e Champions) |
| `retreino.py` | treina e compara as versões A a H; usa `producer/fontes_externas.py` |
| `preparar_bq.py` | junta os 25 treinos em um modelo e gera a tabela de atributos e o SQL |
| `requirements.txt`, `requirements-bq.txt` | versões das bibliotecas de cada passo |
| `criar.sql` | importa o modelo no BigQuery e gera o top 30 de 2026 |
| `experimento.py` | primeiro experimento (versões 0 a 11) |
| `testar_modelo.py` | bateria de testes antes de publicar o modelo; resultado em `resultados/testes_modelo.csv` |
| `achar_data.py`, `exportar_testes.sh` | data que os dados de 2026-27 cobrem; consultas (só leitura) que a bateria usa |
| `conferir.py`, `conferir_gancho.py` | conferências do leitor das fontes e do crawler |
| `resultados/` | tabelas de acertos, saída do retreino e listas de top 30 |
| `modelos/modelo_bigquery.json` | o modelo importado no BigQuery (sem treinar no prêmio de 2026) |
| `modelos/modelos_finais.tar.gz` | os 25 + 25 modelos finais (ordenação e regressão), treinados com todas as temporadas |

Os dados do BigQuery **não** vêm no repositório (ele é público). Eles são exportados do projeto, como abaixo.

## Como repetir

Todos os comandos a partir da raiz do repositório. Use **dois ambientes**: o retreino usa o XGBoost 3.4.1 e o preparo para o BigQuery usa o 3.1.0.

```bash
python -m venv experimento/.venv-exp && experimento/.venv-exp/bin/pip install -r experimento/requirements.txt
python -m venv experimento/.venv-bq  && experimento/.venv-bq/bin/pip  install -r experimento/requirements-bq.txt
mkdir -p experimento/dados
```

No Cloud Shell, com acesso ao projeto, gere os três CSV e coloque-os em `experimento/dados/`:

```bash
bq head -n 30000 --format=csv gold.player_season_features > g.csv
bq head -n 30000 --selected_fields=season,player_key,nation --format=csv silver.player_season > n.csv
bq head -n 40 --format=csv bronze.ballon_dor_2026_raw > b.csv
```

Depois:

```bash
experimento/.venv-exp/bin/python experimento/retreino.py experimento     # baixa as fontes e guarda em experimento/fontes/cache
experimento/.venv-bq/bin/python  experimento/preparar_bq.py experimento  # gera experimento/bq/
```

A tabela `gold.player_season_features` é refeita pela DAG e as fontes abertas são atualizadas, então os números podem mudar um pouco.

## Testar antes de publicar

No Cloud Shell, `bash exportar_testes.sh` gera quatro CSV em `~/exp/testes/`; coloque-os em `experimento/testes/export/`. Depois do retreino e do preparo:

```bash
experimento/.venv-bq/bin/python experimento/achar_data.py experimento producer 2026-10-09,2026-10-12
experimento/.venv-bq/bin/python experimento/testar_modelo.py experimento producer 2026-10-12
```

Em 02/12: 13 testes aprovados e 1 reprovado (o vencedor de 2026 fica em 5º no modelo novo e em 3º no oficial). Os números de 2026-27 que estão no projeto cobrem os jogos até cerca de 12/10, embora a carga seja de 21/11.

## Recriar a cópia no BigQuery

Cria objetos no projeto (custo pequeno, mas combine antes com o grupo). Na pasta `experimento/bq/`, no Cloud Shell:

```bash
gcloud storage cp modelo.json gs://futdados/experimento/modelo_v2/modelo.json
bq --location=US mk --dataset experimento
bq load --source_format=CSV --skip_leading_rows=1 experimento.atributos_v2 atributos.csv esquema.json
cat criar.sql | bq query --use_legacy_sql=false
```

## Primeiro experimento

`experimento.py` espera, além dos CSV, estas fontes baixadas à mão em `experimento/fontes/`:

- `fj/`: clone de `openfootball/football.json`;
- `cl/`: clone de `openfootball/champions-league`;
- `bd2017.wiki` e `bd2025.wiki`: texto das páginas `2017_Ballon_d'Or` e `2025_Ballon_d'Or` da Wikipedia (`action=raw`).

`conferir.py` usa ainda as páginas de 2018 a 2026, os clones `wc/` e `euro/` e os textos `copa_2021.txt` e `copa_2024.txt`.
