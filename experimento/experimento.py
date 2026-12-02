"""Experimento local: o que melhora o top 10 / top 30 do modelo do Ballon d'Or.

Uso: python -I experimento.py <pasta experimento>
Não escreve nada no GCP nem no repositório.
"""
import difflib
import json
import re
import sys
import unicodedata
from pathlib import Path

import numpy as np
import pandas as pd
import xgboost as xgb

W = Path(sys.argv[1])
LEAGUES = {"ENG-Premier League": ("en", "ENG"), "ESP-La Liga": ("es", "ESP"), "ITA-Serie A": ("it", "ITA"),
           "GER-Bundesliga": ("de", "GER"), "FRA-Ligue 1": ("fr", "FRA")}
HIST = [1718, 1819, 2021, 2122, 2223, 2324]
SEEDS = range(25)


def norm(s):
    s = str(s).lower()
    for a, b in {"ø": "o", "ð": "d", "ł": "l", "đ": "d", "æ": "ae", "ß": "ss", "ı": "i"}.items():
        s = s.replace(a, b)
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", re.sub(r"[^a-z\s]", " ", s)).strip()


# ---------------------------------------------------------------- jogadores
d = pd.read_csv(W / "dados" / "g.csv")
d["nome"] = d.player.map(norm)


def casa(season, nomes_reais):
    """nome real -> índice da linha (mesma regra do sql/07: exato, ou nome do FBref começando pelo da premiação)."""
    sub = d[d.season == season]
    out = {}
    for rank, nome in nomes_reais:
        n = norm(nome)
        c = sub[(sub.nome == n) | sub.nome.str.startswith(n + " ")]
        if len(c):
            c = c.assign(ex=(c.nome != n)).sort_values(["ex", "minutes"], ascending=[True, False])
            out[c.index[0]] = rank
    return out


def wiki(ano):
    txt = (W / "fontes" / f"bd{ano}.wiki").read_text(encoding="utf-8")
    ini = txt.index("==Rankings==") if "==Rankings==" in txt else txt.index("==Ballon d'Or==")
    tab = txt[txt.index("{|", ini):]
    tab = tab[:tab.index("\n|}")]
    out = []
    for row in re.split(r"\n\|-", tab)[1:]:
        m = re.search(r"\n[!|](?:[^|\n]*\|)?\s*'*(\d{1,2})", row)
        p = re.search(r"\[\[([^\]]+)\]\]", row)
        if m and p:
            nome = p.group(1).split("|")[-1]
            out.append((int(m.group(1)), re.sub(r"\s*\(.*\)", "", nome)))
    return out


b26 = pd.read_csv(W / "dados" / "b.csv")
oficial = {2018: None}
premios = {2017: wiki(2017), 2025: wiki(2025), 2026: list(zip(b26["rank"], b26.player))}
for ano, lst in premios.items():
    print(f"premio {ano}: {len(lst)} nomes lidos")

d["rank_real"] = np.where(d.season.isin(HIST), d.bd_rank, np.nan)
for season, ano in ((2526, 2026), (2425, 2025)):
    m = casa(season, premios[ano])
    d.loc[list(m), "rank_real"] = list(m.values())
    print(f"premio {ano}: {len(m)} casados com jogadores da base")

# score de treino das temporadas sem pontos: mediana histórica do score por posição no ranking
curva = d[d.season.isin(HIST) & d.bd_rank.notna()].groupby("bd_rank").ballon_dor_score.median()
curva = curva.reindex(range(1, 31)).interpolate().bfill().ffill()
d["alvo"] = np.where(d.season.isin(HIST), d.ballon_dor_score, d.rank_real.map(curva).fillna(0))

# voto do ano anterior (award_year-1; 2020 não teve prêmio -> 2019)
votos = {}
for ano in (2018, 2019, 2021, 2022, 2023, 2024):
    s = d[(d.award_year == ano) & d.rank_real.notna()]
    votos[ano] = {norm(p): r for p, r in zip(s.player, s.rank_real)}
for ano in (2017, 2025, 2026):
    votos[ano] = {norm(n): r for r, n in premios[ano]}


def voto_ant(row):
    ano = row.award_year - 1
    if ano == 2020:
        ano = 2019
    tab = votos.get(ano, {})
    if row.nome in tab:
        return tab[row.nome]
    for n, r in tab.items():
        if row.nome.startswith(n + " "):
            return r
    return np.nan


d["voto_ant"] = d.apply(voto_ant, axis=1)
d["voto_ant_pts"] = (31 - d.voto_ant).fillna(0)

# ---------------------------------------------------------------- totais e fatia de gols
d["gols"] = d.goals_per90 * d.minutes / 90
d["assist"] = d.assists_per90 * d.minutes / 90
d["ga_tot"] = d.gols + d.assist
for c in ("gols", "assist", "ga_tot"):
    g = d.groupby("season")[c]
    d[c + "_z"] = (d[c] - g.transform("mean")) / g.transform("std")
time = d.groupby(["season", "league", "club_main"])
d["fatia_gols"] = d.gols / time.gols.transform("sum").replace(0, np.nan)
d["fatia_ga"] = d.ga_tot / time.gols.transform("sum").replace(0, np.nan)

# ---------------------------------------------------------------- openfootball: liga
ALIAS = {
    "paris s g": "paris saint germain", "paris sg": "paris saint germain", "manchester utd": "manchester united",
    "newcastle utd": "newcastle united", "newcastle": "newcastle united", "sheffield utd": "sheffield united",
    "nott ham forest": "nottingham forest", "nottingham": "nottingham forest", "eint frankfurt": "eintracht frankfurt",
    "frankfurt": "eintracht frankfurt", "gladbach": "borussia monchengladbach", "m gladbach": "borussia monchengladbach",
    "leverkusen": "bayer leverkusen", "dortmund": "borussia dortmund", "inter": "internazionale milano",
    "milan": "ac milan", "betis": "real betis", "wolves": "wolverhampton wanderers", "lyon": "olympique lyonnais",
    "marseille": "olympique marseille", "rennes": "stade rennais", "brest": "stade brestois", "koln": "koln",
    "bayern munich": "bayern munchen", "west brom": "west bromwich albion", "west ham": "west ham united",
    "paris fc": "paris fc", "saint etienne": "saint etienne", "st etienne": "saint etienne",
    "monaco": "monaco", "roma": "roma", "napoli": "napoli", "la coruna": "deportivo la coruna",
    "celta vigo": "celta vigo", "alaves": "deportivo alaves", "mainz": "mainz", "mainz 05": "mainz",
    "hamburg": "hamburger", "hamburger sv": "hamburger", "athletic club": "athletic bilbao",
}
LIXO = {"fc", "cf", "ac", "sc", "ssc", "as", "us", "rc", "ud", "cd", "sv", "vfb", "vfl", "tsg", "afc", "ca", "sd",
        "club", "de", "futbol", "calcio", "bc", "cfc", "acf", "uc", "ss", "rcd", "ogc", "losc", "aj", "sco", "ol"}


def limpa(n):
    t = [x for x in norm(n).split() if x not in LIXO]
    return " ".join(t) or norm(n)


def parecido(a, b):
    a2 = limpa(ALIAS.get(norm(a), a))
    b2 = limpa(ALIAS.get(norm(b), b))
    if norm(a) in ("athletic club",):
        a2 = "athletic"
    ta, tb = set(a2.split()), set(b2.split())
    cont = len(ta & tb) / len(ta) if ta else 0
    return 0.65 * cont + 0.35 * difflib.SequenceMatcher(None, a2, b2).ratio()


def atribui(fbref, outros):
    """casamento um-para-um guloso pelo nome mais parecido."""
    pares = sorted(((parecido(a, b), a, b) for a in fbref for b in outros), reverse=True)
    m, usados = {}, set()
    for s, a, b in pares:
        if a not in m and b not in usados and s >= 0.45:
            m[a] = (b, s)
            usados.add(b)
    return m


def placar(x):
    sc = x.get("score")
    if isinstance(sc, dict):
        sc = sc.get("ft")
    return sc


linhas, fracos, sem = [], [], []
for season in HIST + [2425, 2526]:
    pasta = f"20{season // 100:02d}-{season % 100:02d}"
    for league, (cod, _) in LEAGUES.items():
        tab = {}
        for x in json.loads((W / "fontes" / "fj" / pasta / f"{cod}.1.json").read_text(encoding="utf-8"))["matches"]:
            sc = placar(x)
            if not sc:
                continue
            for t, gf, ga in ((x["team1"], sc[0], sc[1]), (x["team2"], sc[1], sc[0])):
                r = tab.setdefault(t, [0, 0, 0, 0])
                r[0] += 1
                r[1] += 3 if gf > ga else 1 if gf == ga else 0
                r[2] += gf
                r[3] += ga
        t = pd.DataFrame([(k, v[1] / v[0], (v[2] - v[3]) / v[0], v[2]) for k, v in tab.items()],
                         columns=["of", "ppg", "saldo", "gols_time"])
        t = t.sort_values(["ppg", "saldo"], ascending=False).reset_index(drop=True)
        t["posicao"] = t.index + 1
        clubes = d[(d.season == season) & (d.league == league)].club_main.unique()
        m = atribui(clubes, list(t["of"]))
        for c in clubes:
            if c not in m:
                sem.append((season, c))
                continue
            of, s = m[c]
            if s < 0.75:
                fracos.append((c, of))
            r = t[t["of"] == of].iloc[0]
            linhas.append((season, league, c, r.ppg, r.saldo, r.gols_time, r.posicao, int(r.posicao == 1)))
print("pares milan/inter:", sorted({(l[0], l[2]) for l in linhas if l[2] in ("Milan", "Inter")})[:4])
liga = pd.DataFrame(linhas, columns=["season", "league", "club_main", "ppg", "saldo", "gols_time", "posicao", "campeao"])
d = d.merge(liga, on=["season", "league", "club_main"], how="left")
d["fatia_gols_of"] = d.gols / d.gols_time
print("clubes sem par na liga:", sem)
print("pares de liga com baixa similaridade (conferir):", sorted(set(fracos)))

# ---------------------------------------------------------------- openfootball: Champions
cl_rows, cl_log = [], []
jogo = re.compile(r"^\s*(?:\d{1,2}[.:]\d{2}\s+)?(.+?)\s+\((\w{3})\)\s+v\s+(.+?)\s+\((\w{3})\)\s+(.*)$")
for season in HIST + [2425, 2526]:
    pasta = f"20{season // 100:02d}-{season % 100:02d}"
    fase, melhor, jogos, campeao = 0, {}, {}, None
    for ln in (W / "fontes" / "cl" / pasta / "cl.txt").read_text(encoding="utf-8").splitlines():
        if ln.startswith(("▪", "»")) or ln.startswith("=="):
            h = ln.lower()
            fase = (3 if "quarter" in h else 4 if "semi" in h else 2 if ("16" in h) else
                    5 if re.search(r"\bfinal\b", h) else 1)
            continue
        m = jogo.match(ln)
        if not m or fase == 0:
            continue
        t1, p1, t2, p2, resto = m.groups()
        for k in ((t1.strip(), p1), (t2.strip(), p2)):
            melhor[k] = max(melhor.get(k, 0), fase)
            jogos[k] = jogos.get(k, 0) + 1
        if fase == 5:
            sc = re.match(r"(\d+)-(\d+)", resto)
            if sc:
                campeao = (t1.strip(), p1) if int(sc[1]) > int(sc[2]) else (t2.strip(), p2)
    if campeao:
        melhor[campeao] = 6
    cl_log.append((season, campeao[0] if campeao else None, len(melhor)))
    for league, (_, pais) in LEAGUES.items():
        paises = {pais, "MCO"} if pais == "FRA" else {pais}
        part = {k[0]: k for k in melhor if k[1] in paises}
        clubes = d[(d.season == season) & (d.league == league)].club_main.unique()
        m = atribui(clubes, list(part))
        faltou = set(part) - {v[0] for v in m.values()}
        if faltou:
            print("Champions sem par:", season, faltou)
        for c, (nome, s) in m.items():
            cl_rows.append((season, league, c, melhor[part[nome]], jogos[part[nome]], int(melhor[part[nome]] == 6)))
print("Champions (temporada, campeao, clubes):", cl_log)
cl = pd.DataFrame(cl_rows, columns=["season", "league", "club_main", "cl_fase", "cl_jogos", "cl_campeao"])
d = d.merge(cl, on=["season", "league", "club_main"], how="left")
for c in ("cl_fase", "cl_jogos", "cl_campeao"):
    d[c] = d[c].fillna(0)
d.to_csv(W / "dados" / "base_enriquecida.csv", index=False)

# ---------------------------------------------------------------- variantes
for c in ("pos_primary", "league"):
    for v in sorted(d[c].dropna().unique()):
        d[f"{c}={v}"] = (d[c] == v).astype(int)
CAT = [c for c in d.columns if c.startswith(("pos_primary=", "league="))] + ["is_gk"]
ZALL = [c for c in d.columns if c.endswith("_z") and c not in ("gols_z", "assist_z", "ga_tot_z")]
ATUAL = ZALL + ["is_league_champion_proxy", "is_ucl_spot_proxy", "is_europe_spot_proxy"] + CAT
ENXUTO = ["goals_per90_z", "npg_per90_z", "assists_per90_z", "ga_per90_z", "minutes_z", "age_z"] + CAT
TOTAIS = ENXUTO + ["gols_z", "assist_z", "ga_tot_z", "fatia_gols", "fatia_ga"]
VOTO = TOTAIS + ["voto_ant_pts"]
LIGA = ["ppg", "saldo", "posicao", "campeao", "fatia_gols_of"]
CL = ["cl_fase", "cl_jogos", "cl_campeao"]

VARIANTES = [
    ("0. Atual (reproduzido local)", ATUAL, "reg"),
    ("1. Enxuto", ENXUTO, "reg"),
    ("2. + totais e fatia de gols", TOTAIS, "reg"),
    ("3. + voto do ano anterior", VOTO, "reg"),
    ("4. = 3 com modelo de ordenacao", VOTO, "rank"),
    ("5. 3 + liga (openfootball)", VOTO + LIGA, "reg"),
    ("6. 3 + liga + Champions", VOTO + LIGA + CL, "reg"),
    ("7. = 6 com modelo de ordenacao", VOTO + LIGA + CL, "rank"),
    ("8. 2 + liga + Champions (sem voto)", TOTAIS + LIGA + CL, "reg"),
    ("9. = 8 com modelo de ordenacao", TOTAIS + LIGA + CL, "rank"),
    ("10. = 8 com arvores rasas (sem ordenacao)", TOTAIS + LIGA + CL, "raso"),
    ("11. = 2 com modelo de ordenacao (sem fonte nova)", TOTAIS, "rank"),
]


def prever(cols, tipo, treino, teste):
    tr = d[d.season.isin(treino)].sort_values("season").copy()
    te = d[d.season == teste].copy()
    media = tr[cols].mean()  # igual ao BQML: NULL numérico -> média do treino
    tr[cols] = tr[cols].fillna(media)
    te[cols] = te[cols].fillna(media)
    soma = np.zeros(len(te))
    for seed in SEEDS:
        base = dict(max_depth=6, eta=0.08, subsample=0.85, reg_lambda=1.0, seed=seed, nthread=4)
        if tipo == "raso":
            m = xgb.train({**base, "objective": "reg:squarederror", "base_score": 0.5, "max_depth": 3, "eta": 0.05},
                          xgb.DMatrix(tr[cols], label=tr.alvo), 150)
        elif tipo == "reg":
            m = xgb.train({**base, "objective": "reg:squarederror", "base_score": 0.5},
                          xgb.DMatrix(tr[cols], label=tr.alvo), 60)
        else:
            rel = np.select([tr.rank_real == 1, tr.rank_real <= 3, tr.rank_real <= 10, tr.rank_real <= 30],
                            [4, 3, 2, 1], 0)
            m = xgb.train({**base, "objective": "rank:ndcg", "max_depth": 3, "eta": 0.05, "min_child_weight": 1,
                           "lambdarank_pair_method": "topk", "lambdarank_num_pair_per_sample": 30},
                          xgb.DMatrix(tr[cols], label=rel, qid=tr.season), 150)
        p = m.predict(xgb.DMatrix(te[cols]))
        soma += pd.Series(p).rank(pct=True).values if tipo == "rank" else p
    return te.assign(pred=soma / len(SEEDS)).sort_values("pred", ascending=False)


def acertos(r):
    t10, t30 = r.head(10), r.head(30)
    v = r.reset_index(drop=True)
    pos = v.index[v.rank_real == 1]
    return int((t10.rank_real <= 10).sum()), int((t30.rank_real <= 30).sum()), (int(pos[0]) + 1 if len(pos) else None)


res = []
for nome, cols, tipo in VARIANTES:
    t1 = {s: acertos(prever(cols, tipo, [1718, 1819, 2021, 2122], s)) for s in (2223, 2324)}
    loso = [acertos(prever(cols, tipo, [x for x in HIST if x != s], s)) for s in HIST]
    r26 = prever(cols, tipo, HIST, 2526)
    r26b = prever(cols, tipo, HIST + [2425], 2526)
    res.append(dict(variante=nome,
                    t2223=f"{t1[2223][0]} / {t1[2223][1]}", t2324=f"{t1[2324][0]} / {t1[2324][1]}",
                    loso10=round(np.mean([a[0] for a in loso]), 2), loso30=round(np.mean([a[1] for a in loso]), 2),
                    loso_det=" ".join(f"{a[0]}/{a[1]}" for a in loso),
                    a2026=f"{acertos(r26)[0]} / {acertos(r26)[1]}", vencedor26=acertos(r26)[2],
                    a2026_mais2025=f"{acertos(r26b)[0]} / {acertos(r26b)[1]}", vencedor26b=acertos(r26b)[2]))
    if nome.startswith(("7.", "9.")):
        r26b.head(30)[["player", "club_main", "rank_real"]].to_csv(W / "dados" / f"top30_2026_v{nome[0]}.csv", index=False)
out = pd.DataFrame(res)
out.to_csv(W / "dados" / "resultados.csv", index=False)
with pd.option_context("display.width", 250, "display.max_columns", 20):
    print(out.to_string(index=False))
print("rotulados na base por temporada:", d[d.rank_real <= 30].groupby("season").size().to_dict())
