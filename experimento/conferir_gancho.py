"""Roda o crawler do repositório do começo ao fim, com um soccerdata falso alimentado pelo CSV real.

Uso: python -I conferir_gancho.py <pasta producer do repo> <csv do crawler> <pasta de saída>
"""
import runpy
import sys
import types
from pathlib import Path

import pandas as pd

producer, csv, saida = (Path(a).resolve() for a in sys.argv[1:4])
saida.mkdir(parents=True, exist_ok=True)
original = pd.read_csv(csv, sep=";")


class FBref:
    def __init__(self, **_):
        pass

    def read_player_season_stats(self, **_):
        d = original.rename(columns={"nation_": "nation", "pos_": "pos", "age_": "age", "born_": "born"})
        cols = [tuple(c.split("_", 1)) if "_" in c else (c, "") for c in d.columns]
        d.columns = pd.MultiIndex.from_tuples(cols)
        return d.set_index([("league", ""), ("season", ""), ("team", ""), ("player", "")]).rename_axis(
            ["league", "season", "team", "player"])


sys.modules["soccerdata"] = types.SimpleNamespace(FBref=FBref)
sys.path.insert(0, str(producer))
sys.dont_write_bytecode = True
crawler = runpy.run_path(str(producer / "crawlerlimpezaalemacompleto_corrigido.py"))
destino = saida / "players_stats_final.csv"
crawler["extrair_e_limpar_fbref"](output_path=str(destino))

principal = pd.read_csv(destino, sep=";")
contexto = pd.read_csv(saida / "players_stats_final_contexto.csv", sep=";")
print("linhas:", len(original), len(principal), len(contexto))
print("colunas do CSV principal iguais às do original:", list(principal.columns) == list(original.columns))
print("preenchido (%):", (100 * contexto.notna().mean()).round(1).to_dict())
print("liga até:", contexto.liga_atualizada_ate.dropna().max(),
      "| com voto anterior:", int(contexto.bd_posicao_anterior.notna().sum()),
      "| nacionalidade vazia:", int(principal.nation_.isna().sum()))
