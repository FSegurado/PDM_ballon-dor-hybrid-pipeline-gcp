"""Bateria de testes do modelo de ordenação antes do deploy. Só lê arquivos locais e fontes abertas.

Uso (XGBoost 3.1.0): python experimento/testar_modelo.py experimento producer AAAA-MM-DD
A data é a que os números dos jogadores cobrem (ver achar_data.py), não a data de carga.
Os critérios (APROVADO/REPROVADO) estão fixos aqui, antes de ver os números.
"""
import hashlib
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import xgboost as xgb

W, PRODUCER = Path(sys.argv[1]), Path(sys.argv[2])
sys.path.insert(0, str(PRODUCER))
import fontes_externas as fx  # noqa: E402

EXP, T = W / "testes" / "export", W / "testes"
HIST = [1718, 1819, 2021, 2122, 2223, 2324]
SEEDS = range(25)
resultados = []


def teste(nome, ok, detalhe):
    resultados.append((nome, "APROVADO" if ok else "REPROVADO", detalhe))
    print(f"[{'APROVADO' if ok else 'REPROVADO'}] {nome}: {detalhe}", flush=True)


d = pd.read_csv(W / "dados" / "base_retreino.csv")
cols = json.loads((W / "modelo" / "ordenacao_atributos.json").read_text(encoding="utf-8"))["atributos"]
tab = pd.read_csv(W / "bq" / "atributos.csv")
novos = [c for c in tab.columns if c.startswith("f_")]
bq_model = xgb.Booster(model_file=str(W / "bq" / "modelo.json"))

# ---- 1. integridade da tabela de atributos
dup = int(tab.duplicated(["season", "player_key"]).sum())
nulos = int(tab[novos].isna().sum().sum())
teste("integridade dos atributos", dup == 0 and nulos == 0 and len(tab) == 12939 and len(novos) == len(cols),
      f"{len(tab)} linhas, {len(novos)} atributos, {dup} chaves repetidas, {nulos} nulos")

# ---- 2. paridade BigQuery x local, todas as linhas
par = pd.read_csv(EXP / "paridade.csv")
local = tab[["season", "player_key"]].assign(local=bq_model.predict(xgb.DMatrix(tab[novos])))
j = local.merge(par, on=["season", "player_key"], how="outer")
dif = float((j.local - j.predicted_label).abs().max())
teste("paridade BigQuery x local", len(j) == len(tab) and j.notna().all(axis=None) and dif < 1e-4,
      f"{len(j)} linhas comparadas, maior diferença {dif:.2g}")


def treinar(treino):
    tr = d[d.season.isin(treino)].sort_values("season").copy()
    media = tr[cols].mean()
    X = tr[cols].fillna(media)
    X.columns = novos
    rel = np.select([tr.rank_real == 1, tr.rank_real <= 3, tr.rank_real <= 10, tr.rank_real <= 30], [4, 3, 2, 1], 0)
    ms = [xgb.train({"max_depth": 3, "eta": 0.05, "subsample": 0.85, "reg_lambda": 1.0, "seed": s, "nthread": 4,
                     "objective": "rank:ndcg", "lambdarank_pair_method": "topk",
                     "lambdarank_num_pair_per_sample": 30}, xgb.DMatrix(X, label=rel, qid=tr.season), 150)
          for s in SEEDS]
    return ms, media


def juntar(modelos):
    docs = [json.loads(bytes(m.save_raw("json"))) for m in modelos]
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
    gb["trees"], gb["tree_info"] = arvores, [0] * len(arvores)
    gb["gbtree_model_param"]["num_trees"] = str(len(arvores))
    gb["iteration_indptr"] = list(range(len(arvores) + 1))
    b = xgb.Booster()
    b.load_model(bytearray(json.dumps(final).encode()))
    b.feature_names, b.feature_types = novos, ["float"] * len(novos)
    return b


def entrada(linhas, media):
    X = linhas[cols].fillna(media).astype(float)
    X.columns = novos
    return xgb.DMatrix(X)


def ordenar(modelo, media, linhas):
    return linhas.assign(pred=modelo.predict(entrada(linhas, media))).sort_values("pred", ascending=False).reset_index(drop=True)


def acertos(r):
    v = r.index[r.rank_real == 1]
    return int((r.head(10).rank_real <= 10).sum()), int((r.head(30).rank_real <= 30).sum()), int(v[0]) + 1 if len(v) else None


# ---- 3. prêmio de 2026 contra o oficial, mesmos rótulos
ofi = pd.read_csv(EXP / "oficial_2526.csv")
b = d[d.season == 2526]
ofi = ofi.merge(b[["player", "club_main", "rank_real"]], on=["player", "club_main"], how="left")
o10, o30, ov = acertos(ofi.reset_index(drop=True))
ms, media = treinar(HIST + [2425])
n10, n30, nv = acertos(ordenar(juntar(ms), media, b))
teste("2026: top 10 e top 30 não piores que o oficial", n10 >= o10 and n30 >= o30,
      f"novo {n10}/{n30}, oficial {o10}/{o30}")
teste("2026: posição prevista do vencedor não pior que o oficial", ov is None or nv <= ov,
      f"vencedor em {nv}º no novo, {ov if ov else 'fora do top 200'}º no oficial")
sem = []
for m in ms:
    m.feature_names = novos
    sem.append(acertos(ordenar(m, media, b)))
s10, s30 = np.array([x[0] for x in sem]), np.array([x[1] for x in sem])
teste("estabilidade entre as 25 sementes (2026)", s30.min() > o30 and np.median(s10) >= o10,
      f"top10 de {s10.min()} a {s10.max()}, top30 de {s30.min()} a {s30.max()}")

# ---- 4. mesmo corte temporal do modelo oficial: treina até 2021-22, testa 2022-23 e 2023-24
ms, media = treinar(HIST[:4])
m = juntar(ms)
t23, t24 = acertos(ordenar(m, media, d[d.season == 2223])), acertos(ordenar(m, media, d[d.season == 2324]))
teste("corte temporal do oficial (2022-23 e 2023-24)", t23[0] >= 2 and t23[1] >= 10 and t24[0] >= 3 and t24[1] >= 11,
      f"novo {t23[0]}/{t23[1]} e {t24[0]}/{t24[1]}; oficial 2/10 e 3/11")

# ---- 5. temporada em andamento 2026-27 (o que o deploy publicaria)
g = pd.read_csv(EXP / "gold_2627.csv")
rank_of = pd.read_csv(EXP / "oficial_2627.csv")
coleta = str(rank_of.ultima_coleta.max())[:10]          # data de carga do snapshot
DADOS_ATE = sys.argv[3]                                   # data que os números dos jogadores cobrem (achar_data.py)
CACHE = W / "fontes" / "cache"
CACHE.mkdir(parents=True, exist_ok=True)


def baixa(url):
    arq = CACHE / hashlib.sha1(url.encode()).hexdigest()
    if not arq.exists():
        time.sleep(5)
        texto = fx.baixar(url)
        if texto is None:
            return None
        arq.write_text(texto, encoding="utf-8")
    return arq.read_text(encoding="utf-8")


ctx = fx.montar_contexto(g.assign(team=g.club_main, nation=""), baixa, ate=DADOS_ATE)
for c in fx.COLUNAS:
    g[c] = ctx[c].values if c == "liga_atualizada_ate" else pd.to_numeric(ctx[c], errors="coerce").values
cob = float(g.ppg.notna().mean())
sem_par = sorted(g[g.ppg.isna()].club_main.unique())
teste("2026-27: campanha de liga para todos os jogadores", cob == 1.0, f"{100*cob:.1f}% cobertos; sem par: {sem_par}")
ate = str(g.liga_atualizada_ate.dropna().max())
atrasada = g.groupby("league").liga_atualizada_ate.max()
atraso = max((pd.Timestamp(DADOS_ATE) - pd.Timestamp(x)).days for x in atrasada)
teste("2026-27: fonte de liga em dia com os dados do FBref (até 14 dias)", atraso <= 14,
      f"pior liga até {atrasada.min()}, dados dos jogadores até {DADOS_ATE} (carga em {coleta}): {max(atraso, 0)} dias")
por_clube = g.assign(gm=g.goals_per90 * g.minutes / 90).groupby(["league", "club_main"]).agg(
    gm=("gm", "sum"), clube=("gols_time_liga", "first"))
total = (por_clube.groupby("league").gm.sum() / por_clube.groupby("league").clube.sum())
teste("2026-27: gols dos jogadores batem com gols dos clubes (0,80 a 0,95; no treino 0,87 a 0,91)",
      bool(total.between(0.80, 0.95).all()), ", ".join(f"{k.split('-')[0]} {v:.2f}" for k, v in total.items()))
teste("2026-27: dados da Champions disponíveis", g.cl_fase.notna().any(),
      f"{g[g.cl_fase > 0].club_main.nunique()} clubes, até {int(g.cl_jogos.max())} jogos" if g.cl_fase.notna().any()
      else "nenhuma fonte publicou 2026-27")

g["voto_ant_pts"] = (31 - g.bd_posicao_anterior).fillna(0)
g["gols"] = g.goals_per90 * g.minutes / 90
g["assist"] = g.assists_per90 * g.minutes / 90
g["ga_tot"] = g.gols + g.assist
for c in ("gols", "assist", "ga_tot"):
    g[c + "_z"] = (g[c] - g[c].mean()) / g[c].std()
soma = g.groupby(["league", "club_main"]).gols.transform("sum").replace(0, np.nan)
g["fatia_gols"], g["fatia_ga"] = g.gols / soma, g.ga_tot / soma
g["fatia_gols_of"] = g.gols / g.gols_time_liga
for c in cols:
    if "=" in c:
        col, v = c.split("=", 1)
        g[c] = (g[col] == v).astype(int)
faltam = [c for c in cols if c not in g.columns]
teste("2026-27: todos os atributos do modelo podem ser montados", not faltam, f"faltando: {faltam}" if faltam else "33 de 33 colunas")

ms, media = treinar(HIST + [2425, 2526])     # modelo que iria para produção: todas as temporadas rotuladas
final = juntar(ms)
final.save_model(T / "modelo_producao.json")
r = ordenar(final, media, g)
r0 = ordenar(final, media, g.assign(cl_fase=0.0, cl_jogos=0.0, cl_campeao=0.0))
comum = len(set(r.head(30).player_key) & set(r0.head(30).player_key))
teste("2026-27: top 30 não depende de como a Champions ausente é preenchida (27 de 30)", comum >= 27,
      f"{comum} de 30 iguais entre preencher com a média e com zero")
clube = r.head(30).club_main.value_counts()
teste("2026-27: nenhum clube com mais de 8 dos 30", clube.max() <= 8, f"{clube.index[0]}: {int(clube.max())}")
poucos = int((r.head(30).minutes < 270).sum())
teste("2026-27: top 30 sem excesso de pouca minutagem (até 5 com menos de 270 min)", poucos <= 5, f"{poucos} jogadores")
no_of = len(set(r.head(30).player) & set(rank_of.head(30).player))
print(f"informativo: {no_of} jogadores em comum entre o top 30 novo e o oficial parcial")
r.head(30)[["player", "club_main", "minutes", "voto_ant_pts", "pred"]].to_csv(T / "top30_2627_novo.csv", index=False)
print(r.head(30)[["player", "club_main", "minutes", "bd_posicao_anterior"]].to_string(index=False))
print("oficial parcial, top 10:", rank_of.head(10).player.tolist())

pd.DataFrame(resultados, columns=["teste", "resultado", "detalhe"]).to_csv(T / "resultado_testes.csv", index=False)
print(f"\n{sum(x[1] == 'APROVADO' for x in resultados)} aprovados, {sum(x[1] == 'REPROVADO' for x in resultados)} reprovados")
