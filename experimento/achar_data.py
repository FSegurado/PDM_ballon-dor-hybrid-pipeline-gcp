"""Estima até que dia vão os números da temporada 2026-27, comparando com as tabelas da Wikipedia.

Uso: python experimento/achar_data.py experimento producer 2026-10-09,2026-10-12
Na data certa, os gols dos jogadores dão de 0,85 a 0,91 dos gols dos clubes (como no treino)
e nenhum jogador tem mais minutos do que o clube jogou.
"""
import hashlib, sys, time
from pathlib import Path
import numpy as np, pandas as pd
W, PRODUCER = Path(sys.argv[1]), Path(sys.argv[2])
sys.path.insert(0, str(PRODUCER))
import fontes_externas as fx
CACHE = W/"fontes"/"cache"
CACHE.mkdir(parents=True, exist_ok=True)
def baixa(url):
    arq = CACHE / hashlib.sha1(url.encode()).hexdigest()
    if not arq.exists():
        time.sleep(8)
        t = fx.baixar(url)
        if t is None: return None
        arq.write_text(t, encoding="utf-8")
    return arq.read_text(encoding="utf-8")
g = pd.read_csv(W/"testes"/"export"/"gold_2627.csv")
g["gols"] = g.goals_per90*g.minutes/90
c = g.groupby(["league","club_main"]).agg(gols=("gols","sum"), soma=("minutes","sum"), mx=("minutes","max"))
c["impl"] = c.soma/990/0.90
res = []
for liga in fx.LIGAS:
    clubes = c.loc[liga]
    for d in sys.argv[3].split(","):
        t = fx.liga_wiki(2627, liga, baixa, d)
        if t is None: res.append((liga,d,None)); continue
        t = t.set_index("time"); m = fx.casar_times(list(clubes.index), list(t.index))
        j = np.array([t.at[m[k],"jogos_liga"] for k in clubes.index if k in m], float)
        gf = np.array([t.at[m[k],"gols_time_liga"] for k in clubes.index if k in m], float)
        k_ = [k for k in clubes.index if k in m]
        imp = clubes.loc[k_,"impl"].to_numpy(); mx = clubes.loc[k_,"mx"].to_numpy()
        res.append((liga, d, len(k_), round(float(np.median(j)),1), round(float(np.median(imp)),1), round(float(np.mean(np.abs(j-imp))),2),
                    round(float(clubes.loc[k_,"gols"].sum()/gf.sum()),2), int((mx > j*90+1).sum())))
r = pd.DataFrame(res, columns=["liga","data","clubes","jogos_wiki","jogos_implicitos","erro_medio","gols_fbref/fonte","clubes_impossiveis"])
print(r.to_string(index=False))
