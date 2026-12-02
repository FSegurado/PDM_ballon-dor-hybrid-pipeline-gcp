"""Fontes externas do crawler (openfootball e Wikipedia): leitura e casamento, sem rede."""
import json
import os
import sys

import pandas as pd
import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "producer")))
import fontes_externas as fx  # noqa: E402

RANKING = """
==Ballon d'Or==
{| class="wikitable sortable"
! Rank !! Player !! Points
|- style="background-color:#FFF68F"
! scope="row" |1
|{{sortname|Karim|Benzema}}
|549
|-
|rowspan=2|2
|{{flagicon|SEN}} [[Sadio Mané]]
|rowspan=2|0
|-
|{{flagicon|ESP}} [[Rodri (footballer, born 1996)|Rodri]]
|-
!scope="row" | 4
|{{sortname|Vitinha|}}
|0
|}
"""

JOGOS = json.dumps({"matches": [
    {"date": "2026-05-01", "team1": "FC Bayern München", "team2": "Real Madrid CF", "score": {"ft": [3, 0]}},
    {"date": "2026-05-08", "team1": "Real Madrid CF", "team2": "FC Bayern München", "score": [1, 1]},
    {"date": "2026-05-15", "team1": "Real Madrid CF", "team2": "FC Bayern München"},   # ainda não jogado
]})

CHAMPIONS = """= UEFA Champions League
▪ Finals, Semifinals
    21:00  Real Madrid CF (ESP)    v FC Bayern München (GER)  2-1 (0-0)
▪ Finals, Final
    18:00  FC Bayern München (GER) v Arsenal FC (ENG)         3-4 pen. 1-1 a.e.t. (1-1, 0-1)
"""

COPA = """= Copa América
▪ Group A
Thu Jun 20 20:00 UTC-4   Peru   0-1   Canada    @ Estadio A
                  (David 74')
Tue Jun 25 20:00 UTC-4   Ecuador   2-1   Jamaica   @ Estadio B
                  (Palmer 13' (o.g.) Páez 45+4' (pen.); Antonio 54')
▪ Final
Sat Jul 14 20:00 UTC-4   Canada 4-2 pen. (1-1) Ecuador   @ Estadio C    # nota
                  (David 10';
                   Páez 20')
"""

MUNDO = json.dumps({"matches": [
    {"round": "Matchday 1", "team1": "England", "team2": "France", "score": {"ft": [1, 1]},
     "goals1": [{"name": "Kane"}], "goals2": [{"name": "Stones", "owngoal": True}]},
    {"round": "Final", "team1": "England", "team2": "France", "score": {"ft": [0, 0], "p": [5, 4]},
     "goals1": [], "goals2": []},
]})


def test_ranking_com_empate_e_nome_unico():
    assert fx.ranking_bola_de_ouro(RANKING) == [(1, "Karim Benzema"), (2, "Sadio Mané"), (2, "Rodri"), (4, "Vitinha")]


def test_campanha_liga_ignora_jogo_sem_placar():
    t = fx.campanha_liga(JOGOS).set_index("time")
    assert t.at["FC Bayern München", "posicao_liga"] == 1
    assert t.at["FC Bayern München", "ppg"] == pytest.approx(2.0)
    assert t.at["Real Madrid CF", "jogos_liga"] == 2
    assert t.at["Real Madrid CF", "liga_atualizada_ate"] == "2026-05-08"


def test_campeao_da_champions_nos_penaltis():
    c = fx.campanha_champions(CHAMPIONS)
    assert c[("Arsenal FC", "ENG")] == (6, 1)
    assert c[("FC Bayern München", "GER")] == (5, 2)
    assert c[("Real Madrid CF", "ESP")] == (4, 1)


def test_copa_america_em_texto():
    fases, gols = fx.torneio_texto(COPA)
    assert fases["Canada"] == 7 and fases["Ecuador"] == 6 and fases["Peru"] == 1
    assert gols[("Canada", "David")] == 2
    assert gols[("Ecuador", "Páez")] == 2
    assert gols[("Jamaica", "Antonio")] == 1
    assert ("Ecuador", "Palmer") not in gols          # gol contra não conta


def test_copa_do_mundo_em_json():
    fases, gols = fx.torneio_json(MUNDO)
    assert fases == {"England": 7, "France": 6}
    assert gols == {("England", "Kane"): 1}


def test_mesmo_jogador_sobrenome_inicial_e_homonimo():
    j = pd.DataFrame({"player": ["Lautaro Martínez", "Lisandro Martínez", "Vitinha", "Vitinha"],
                      "minutos": [3000, 2000, 400, 600], "forca": [2.0, 1.5, 0.2, 1.6]})
    j["nome"] = j.player.map(fx.norm)
    assert list(fx.mesmo_jogador("La. Martínez", j)) == [0]
    assert list(fx.mesmo_jogador("Martínez", j)) == [0]
    assert list(fx.mesmo_jogador("Vitinha", j)) == [3]          # time mais forte
    assert list(fx.mesmo_jogador("Messi", j)) == []


def test_ano_do_premio_anterior_pula_2020():
    assert fx.ano_do_premio_anterior(2627) == 2026
    assert fx.ano_do_premio_anterior(2021) == 2019


def test_montar_contexto_sem_rede():
    def baixa(url):
        if "champions-league" in url:
            return None                                          # temporada ainda sem Champions
        if "football.json" in url:
            return JOGOS
        if "worldcup" in url:
            return MUNDO
        return RANKING

    df = pd.DataFrame({"league": ["GER-Bundesliga", "ESP-La Liga"], "season": ["2526", "2526"],
                       "team": ["Bayern Munich", "Real Madrid"], "player": ["Harry Kane", "Rodri"],
                       "nation": ["ENG", "ESP"], "minutes": [2000, 1500]})
    c = fx.montar_contexto(df, baixa).set_index("player")
    assert set(fx.COLUNAS) <= set(c.columns)
    assert c.at["Harry Kane", "sel_gols"] == 1 and c.at["Harry Kane", "sel_campeao"] == 1
    assert c.at["Rodri", "bd_posicao_anterior"] == 2
    assert pd.isna(c.at["Harry Kane", "cl_fase"])


TABELA = """{{#invoke:Sports table|main
|name_MÖN=[[Borussia Mönchengladbach]] <!--nota-->
|name_BAY={{fbaicon|GER}} [[FC Bayern Munich|Bayern Munich]]
|name_RMA ={{fbaicon|ESP}} [[Real Madrid CF|Real Madrid]]
|adjust_points_BAY = −2
|update=11 October 2026<ref>{{cite web|url=x}}</ref>
|match_BAY_MÖN=[[Der Klassiker|3–0]]
| match_MÖN_BAY = 1–1{{efn|nota 9–9}}
|match_RMA_BAY=[[El 2026–27 clásico|a]]
|match_BAY_RMA=
}}"""


def test_placares_da_wikipedia():
    times, jogos, ajustes, data = fx.placares_wiki(TABELA)
    assert times["MÖN"] == ("Borussia Mönchengladbach", "")
    assert times["BAY"] == ("Bayern Munich", "GER")
    assert sorted(jogos) == [("BAY", "MÖN", 3, 0), ("MÖN", "BAY", 1, 1)]     # sem placar fica de fora
    assert ajustes == {"BAY": -2} and data == "2026-10-11"


def _baixa_em_andamento(pedidas):
    def baixa(url):
        pedidas.append(url)
        if "champions-league" in url:
            return None
        if "football.json" in url:
            return json.dumps({"matches": []})                   # openfootball sem jogos: atrasado
        if "api.php" in url:
            pagina = {"revisions": [{"slots": {"main": {"content": TABELA}}}]}
            return json.dumps({"query": {"pages": [pagina]}})
        return RANKING if "Ballon" in url else None
    return baixa


DF_2627 = pd.DataFrame({"league": ["GER-Bundesliga"], "season": ["2627"], "team": ["Bayern Munich"],
                        "player": ["Harry Kane"], "nation": ["ENG"], "minutes": [500]})


def test_temporada_em_andamento_usa_a_wikipedia():
    pedidas = []
    c = fx.montar_contexto(DF_2627, _baixa_em_andamento(pedidas), ate="2026-10-12").iloc[0]
    assert c.jogos_liga == 2 and c.ppg == pytest.approx(1.0)     # 4 pontos menos 2, em 2 jogos
    assert c.gols_time_liga == 4 and c.liga_atualizada_ate == "2026-10-11"
    assert c.cl_fase == 1 and c.cl_jogos == 2
    assert all("rvstart=2026-10-12" in u for u in pedidas if "api.php" in u)


def test_temporada_encerrada_nao_le_tabelas_da_wikipedia():
    assert fx.em_andamento(2627, "2027-06-30") and not fx.em_andamento(2627, "2027-07-01")
    pedidas = []
    fx.montar_contexto(DF_2627, _baixa_em_andamento(pedidas), ate="2027-08-01")
    assert not any("api.php" in u for u in pedidas)


def test_wikipedia_fora_do_ar_nao_derruba_a_coleta():
    def baixa(url):
        raise OSError("sem rede")
    assert fx.liga_wiki(2627, "ESP-La Liga", baixa) is None
    assert fx.champions_wiki(2627, baixa) == {}
