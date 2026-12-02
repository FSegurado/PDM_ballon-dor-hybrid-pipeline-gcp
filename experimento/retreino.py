"""Retreino local com as fontes novas (openfootball + Wikipedia), usando o mesmo módulo do crawler.

Uso: python experimento/retreino.py experimento      (não escreve nada no GCP)
"""
import hashlib
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import xgboost as xgb

W = Path(sys.argv[1])
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "producer"))
import fontes_externas as fx  # noqa: E402

HIST = [1718, 1819, 2021, 2122, 2223, 2324]
SEEDS = range(25)
CACHE = W / "fontes" / "cache"
CACHE.mkdir(parents=True, exist_ok=True)


def baixa(url):
    arq = CACHE / hashlib.sha1(url.encode()).hexdigest()
    if not arq.exists():
        texto = fx.baixar(url)
        if texto is None:
            return None
        arq.write_text(texto, encoding="utf-8")
    return arq.read_text(encoding="utf-8")


d = pd.read_csv(W / "dados" / "g.csv")
n = pd.read_csv(W / "dados" / "n.csv").drop_duplicates(["season", "player_key"])
d = d[d.season.isin(HIST + [2425, 2526])].merge(n, on=["season", "player_key"], how="left").reset_index(drop=True)
print("jogadores sem nacionalidade:", int(d.nation.isna().sum()), "de", len(d))

ctx = fx.montar_contexto(d.assign(team=d.club_main), baixa)
for c in fx.COLUNAS:
    d[c] = ctx[c] if c == "liga_atualizada_ate" else pd.to_numeric(ctx[c], errors="coerce")

# rótulos: histórico do projeto; 2024-25 da Wikipedia; 2025-26 da tabela bronze do projeto
d["nome"] = d.player.map(fx.norm)
d["minutos"] = d.minutes
d["rank_real"] = np.where(d.season.isin(HIST), d.bd_rank, np.nan)
b = pd.read_csv(W / "dados" / "b.csv")
premios = {2425: fx.ranking_bola_de_ouro(baixa(fx.WIKI.format("2025_Ballon_d%27Or"))),
           2526: list(zip(b["rank"], b.player))}
for temporada, lista in premios.items():
    for posicao, nome in lista:
        d.loc[fx.mesmo_jogador(nome, d[d.season == temporada]), "rank_real"] = posicao
curva = d[d.season.isin(HIST) & d.bd_rank.notna()].groupby("bd_rank").ballon_dor_score.median()
curva = curva.reindex(range(1, 31)).interpolate().bfill().ffill()
d["alvo"] = np.where(d.season.isin(HIST), d.ballon_dor_score, d.rank_real.map(curva).fillna(0))
print("rotulados por temporada:", d[d.rank_real <= 30].groupby("season").size().to_dict())

d["voto_ant_pts"] = (31 - d.bd_posicao_anterior).fillna(0)
d["gols"] = d.goals_per90 * d.minutes / 90
d["assist"] = d.assists_per90 * d.minutes / 90
d["ga_tot"] = d.gols + d.assist
for c in ("gols", "assist", "ga_tot"):
    g = d.groupby("season")[c]
    d[c + "_z"] = (d[c] - g.transform("mean")) / g.transform("std")
soma = d.groupby(["season", "league", "club_main"]).gols.transform("sum").replace(0, np.nan)
d["fatia_gols"], d["fatia_ga"] = d.gols / soma, d.ga_tot / soma
d["fatia_gols_of"] = d.gols / d.gols_time_liga
for col in ("pos_primary", "league"):
    for v in sorted(d[col].dropna().unique()):
        d[f"{col}={v}"] = (d[col] == v).astype(int)
print("cobertura: liga %.1f%%, Champions %d jogadores-temporada, gols em seleção %d, voto anterior %d" % (
    100 * d.ppg.notna().mean(), (d.cl_fase > 0).sum(), (d.sel_gols > 0).sum(), d.bd_posicao_anterior.notna().sum()))
top = d[d.season == 2526].nlargest(8, "sel_gols")[["player", "nation", "sel_gols", "sel_fase"]]
print("conferência Copa 2026:\n", top.to_string(index=False))
d.to_csv(W / "dados" / "base_retreino.csv", index=False)

CAT = [c for c in d.columns if c.startswith(("pos_primary=", "league="))] + ["is_gk"]
ZALL = [c for c in d.columns if c.endswith("_z") and c not in ("gols_z", "assist_z", "ga_tot_z")]
ATUAL = ZALL + ["is_league_champion_proxy", "is_ucl_spot_proxy", "is_europe_spot_proxy"] + CAT
TOTAIS = ["goals_per90_z", "npg_per90_z", "assists_per90_z", "ga_per90_z", "minutes_z", "age_z",
          "gols_z", "assist_z", "ga_tot_z", "fatia_gols", "fatia_ga"] + CAT
VOTO = TOTAIS + ["voto_ant_pts"]
CLUBE = ["ppg", "saldo_por_jogo", "posicao_liga", "campeao_liga", "fatia_gols_of", "cl_fase", "cl_jogos", "cl_campeao"]
SEL = ["sel_fase", "sel_campeao", "sel_gols"]

VARIANTES = [
    ("A. Atual (cópia local)", ATUAL, "reg"),
    ("B. Sem fonte nova: totais", TOTAIS, "reg"),
    ("C. + voto anterior (Wikipedia)", VOTO, "reg"),
    ("D. C + liga e Champions", VOTO + CLUBE, "reg"),
    ("E. D com ordenação", VOTO + CLUBE, "rank"),
    ("F. D + seleções", VOTO + CLUBE + SEL, "reg"),
    ("G. F com ordenação", VOTO + CLUBE + SEL, "rank"),
    ("H. G sem voto anterior", TOTAIS + CLUBE + SEL, "rank"),
]


def treinar(cols, tipo, tr, seed):
    base = dict(max_depth=6, eta=0.08, subsample=0.85, reg_lambda=1.0, seed=seed, nthread=4)
    if tipo == "reg":
        return xgb.train({**base, "objective": "reg:squarederror", "base_score": 0.5},
                         xgb.DMatrix(tr[cols], label=tr.alvo), 60)
    rel = np.select([tr.rank_real == 1, tr.rank_real <= 3, tr.rank_real <= 10, tr.rank_real <= 30], [4, 3, 2, 1], 0)
    return xgb.train({**base, "objective": "rank:ndcg", "max_depth": 3, "eta": 0.05,
                      "lambdarank_pair_method": "topk", "lambdarank_num_pair_per_sample": 30},
                     xgb.DMatrix(tr[cols], label=rel, qid=tr.season), 150)


def prever(cols, tipo, treino, teste):
    tr = d[d.season.isin(treino)].sort_values("season").copy()
    te = d[d.season == teste].copy()
    media = tr[cols].mean()
    tr[cols], te[cols] = tr[cols].fillna(media), te[cols].fillna(media)
    soma = np.zeros(len(te))
    for seed in SEEDS:
        p = treinar(cols, tipo, tr, seed).predict(xgb.DMatrix(te[cols]))
        soma += pd.Series(p).rank(pct=True).values if tipo == "rank" else p
    return te.assign(pred=soma / len(SEEDS)).sort_values("pred", ascending=False)


def acertos(r):
    pos = r.reset_index(drop=True).index[r.reset_index(drop=True).rank_real == 1]
    return (int((r.head(10).rank_real <= 10).sum()), int((r.head(30).rank_real <= 30).sum()),
            int(pos[0]) + 1 if len(pos) else None)


res, tops = [], {}
for nome, cols, tipo in VARIANTES:
    loso = [acertos(prever(cols, tipo, [x for x in HIST if x != s], s)) for s in HIST]
    a = prever(cols, tipo, HIST, 2526)
    b2 = prever(cols, tipo, HIST + [2425], 2526)
    tops[nome[0]] = b2.head(30)[["player", "club_main", "rank_real"]]
    res.append(dict(variante=nome, media10=round(np.mean([x[0] for x in loso]), 2),
                    media30=round(np.mean([x[1] for x in loso]), 2), a2026=f"{acertos(a)[0]}/{acertos(a)[1]}",
                    venc=acertos(a)[2], a2026_com2025=f"{acertos(b2)[0]}/{acertos(b2)[1]}", venc_b=acertos(b2)[2]))
out = pd.DataFrame(res)
out.to_csv(W / "dados" / "resultados_retreino.csv", index=False)
print(out.to_string(index=False))

# escolha pela média das 6 temporadas (top 30, depois top 10), sem olhar 2026
cand = out[out.variante.str[0].isin(list("DEFG"))].sort_values(["media30", "media10"], ascending=False)
letra = cand.variante.iloc[0][0]
nome, cols, tipo = next(v for v in VARIANTES if v[0][0] == letra)
print("escolhida:", nome)
print(tops[letra].to_string(index=False))

# modelo final: mesma receita treinada com todas as temporadas rotuladas (inclui os prêmios de 2025 e 2026)
mod = W / "modelo"
mod.mkdir(exist_ok=True)
for rotulo, v in (("ordenacao", next(v for v in VARIANTES if v[0][0] == "G")),
                  ("regressao", next(v for v in VARIANTES if v[0][0] == "F"))):
    _, c, t = v
    tr = d.sort_values("season").copy()
    media = tr[c].mean()
    tr[c] = tr[c].fillna(media)
    for seed in SEEDS:
        treinar(c, t, tr, seed).save_model(mod / f"{rotulo}_{seed:02d}.json")
    (mod / f"{rotulo}_atributos.json").write_text(json.dumps(
        {"atributos": c, "media_treino": media.to_dict(), "temporadas": sorted(map(int, tr.season.unique()))},
        ensure_ascii=False, indent=1), encoding="utf-8")
print("modelos salvos em", mod)
