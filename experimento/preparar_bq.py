"""Prepara a cópia do modelo de ordenação (versão G) para importar no BigQuery ML.

Treina com XGBoost 3.1.0 (versão que o BigQuery carrega), junta os 25 treinos em um único modelo
(média das margens) e grava a tabela de atributos. Não escreve nada no GCP.

Uso: python -I preparar_bq.py <pasta experimento>
"""
import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import xgboost as xgb

W = Path(sys.argv[1])
OUT = W / "bq"
OUT.mkdir(exist_ok=True)
HIST = [1718, 1819, 2021, 2122, 2223, 2324]
SEEDS = range(25)

d = pd.read_csv(W / "dados" / "base_retreino.csv")
cols = json.loads((W / "modelo" / "ordenacao_atributos.json").read_text(encoding="utf-8"))["atributos"]


def nome_bq(c):
    return re.sub(r"_+", "_", re.sub(r"[^A-Za-z0-9]+", "_", c)).strip("_").lower()


novos = [("f_" + nome_bq(c)) for c in cols]
assert len(set(novos)) == len(novos), "nomes repetidos"


def treinar_conjunto(treino):
    tr = d[d.season.isin(treino)].sort_values("season").copy()
    media = tr[cols].mean()
    X = tr[cols].fillna(media)
    X.columns = novos
    rel = np.select([tr.rank_real == 1, tr.rank_real <= 3, tr.rank_real <= 10, tr.rank_real <= 30], [4, 3, 2, 1], 0)
    modelos = [xgb.train({"max_depth": 3, "eta": 0.05, "subsample": 0.85, "reg_lambda": 1.0, "seed": s, "nthread": 4,
                          "objective": "rank:ndcg", "lambdarank_pair_method": "topk",
                          "lambdarank_num_pair_per_sample": 30},
                         xgb.DMatrix(X, label=rel, qid=tr.season), 150) for s in SEEDS]
    return modelos, media


def juntar(modelos):
    """Um booster com as árvores de todos; folhas divididas por n, então a saída é a média das margens."""
    docs = [json.loads(bytes(m.save_raw("json"))) for m in modelos]
    bases = {x["learner"]["learner_model_param"]["base_score"] for x in docs}
    assert len(bases) == 1, bases
    n, arvores = len(docs), []
    for doc in docs:
        for t in doc["learner"]["gradient_booster"]["model"]["trees"]:
            folha = [e == -1 for e in t["left_children"]]
            t["split_conditions"] = [v / n if f else v for v, f in zip(t["split_conditions"], folha)]
            t["base_weights"] = [v / n for v in t["base_weights"]]
            t["id"] = len(arvores)
            arvores.append(t)
    final = docs[0]
    gb = final["learner"]["gradient_booster"]["model"]
    gb["trees"] = arvores
    gb["tree_info"] = [0] * len(arvores)
    gb["gbtree_model_param"]["num_trees"] = str(len(arvores))
    gb["iteration_indptr"] = list(range(len(arvores) + 1))
    b = xgb.Booster()
    b.load_model(bytearray(json.dumps(final).encode()))
    b.feature_names, b.feature_types = novos, ["float"] * len(novos)
    return b


def atributos(linhas, media):
    X = linhas[cols].fillna(media).astype(float)
    X.columns = novos
    return X


def avaliar(treino, teste):
    modelos, media = treinar_conjunto(treino)
    junto = juntar(modelos)
    te = d[d.season == teste]
    dm = xgb.DMatrix(atributos(te, media))
    margens = np.mean([m.predict(dm, output_margin=True) for m in modelos], axis=0)
    p = junto.predict(dm, output_margin=True)
    base = junto.predict(dm)
    dif = float(np.max(np.abs((p - p.mean()) - (margens - margens.mean()))))
    r = te.assign(pred=base).sort_values("pred", ascending=False).reset_index(drop=True)
    venc = r.index[r.rank_real == 1]
    res = (int((r.head(10).rank_real <= 10).sum()), int((r.head(30).rank_real <= 30).sum()),
           int(venc[0]) + 1 if len(venc) else None)
    return res, dif, junto, media, r


print("xgboost", xgb.__version__)
loso, difs = [], []
for s in HIST:
    res, dif, *_ = avaliar([x for x in HIST if x != s], s)
    loso.append(res)
    difs.append(dif)
print("média 6 temporadas: top10 %.2f top30 %.2f" % tuple(np.mean([x[:2] for x in loso], axis=0)))

res, dif, junto, media, r = avaliar(HIST + [2425], 2526)
difs.append(dif)
print("2026 (sem treinar no prêmio de 2026): top10 %d top30 %d vencedor em %s" % res)
print("maior diferença entre o modelo único e a média das 25 margens: %.2g" % max(difs))

junto.save_model(OUT / "modelo.json")
tabela = d[["season", "player_key", "player", "club_main", "league", "rank_real"]].copy()
tabela["rank_real"] = tabela.rank_real.where(tabela.rank_real <= 30).astype("Int64")
tabela = pd.concat([tabela, atributos(d, media)], axis=1)
tabela.to_csv(OUT / "atributos.csv", index=False)
r.head(30)[["player", "club_main", "rank_real", "pred"]].to_csv(OUT / "top30_local.csv", index=False)
esquema = [("season", "INT64"), ("player_key", "STRING"), ("player", "STRING"), ("club_main", "STRING"),
           ("league", "STRING"), ("rank_real", "INT64")] + [(c, "FLOAT64") for c in novos]
(OUT / "esquema.json").write_text(json.dumps([{"name": n, "type": t.replace("INT64", "INTEGER").replace("FLOAT64", "FLOAT")}
                                              for n, t in esquema]), encoding="utf-8")
(OUT / "criar.sql").write_text("""-- Cópia experimental do modelo de ordenação. Só cria objetos no dataset `experimento`.
CREATE OR REPLACE MODEL `experimento.modelo_ordenacao_v2`
OPTIONS (model_type = 'XGBOOST', model_path = 'gs://futdados/experimento/modelo_v2/modelo.json');

CREATE OR REPLACE TABLE `experimento.top30_2026_v2`
OPTIONS (description = 'Experimento: top 30 de 2026 do modelo de ordenacao (openfootball e Wikipedia). Nao e o modelo oficial.')
AS
SELECT RANK() OVER (ORDER BY predicted_label DESC) AS posicao_prevista,
       player, club_main, league, rank_real, predicted_label AS nota_ordenacao
FROM ML.PREDICT(MODEL `experimento.modelo_ordenacao_v2`,
                (SELECT * FROM `experimento.atributos_v2` WHERE season = 2526))
QUALIFY posicao_prevista <= 30;

SELECT COUNTIF(posicao_prevista <= 10 AND rank_real <= 10) AS acertos_top10,
       COUNTIF(rank_real IS NOT NULL) AS acertos_top30
FROM `experimento.top30_2026_v2`;
""", encoding="utf-8")
for f in OUT.iterdir():
    print(f.name, f.stat().st_size)
print("linhas:", len(tabela), "| atributos:", len(novos))
