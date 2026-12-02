"""
Fontes externas do crawler: openfootball (CC0) e Wikipedia (CC BY-SA).

Para cada linha do CSV do crawler (liga, temporada, time, jogador) acrescenta o contexto que a
tabela "standard" do FBref não traz:

  * campanha do clube na liga e na Champions (openfootball);
  * gols do jogador e campanha da seleção em Copa do Mundo, Eurocopa e Copa América (openfootball);
  * posição do jogador na Bola de Ouro anterior (Wikipedia).

Na temporada em andamento o openfootball costuma atrasar: os placares das ligas e da fase de liga da
Champions na Wikipedia são lidos também, e vale a fonte com mais jogos. Temporadas encerradas usam
só o openfootball. O mata-mata da Champions também só vem do openfootball.

O resultado vai para um arquivo próprio (`<csv>_contexto.csv`): o CSV principal, que é o contrato
com o pipeline, não muda. Uso sem o FBref:  python producer/fontes_externas.py players_stats_final.csv
"""
from __future__ import annotations

import difflib
import json
import re
import sys
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from datetime import date

import pandas as pd

RAW = "https://raw.githubusercontent.com/openfootball"
WIKI = "https://en.wikipedia.org/w/index.php?title={}&action=raw"
WIKI_NA_DATA = ("https://en.wikipedia.org/w/api.php?action=query&prop=revisions&titles={}&rvlimit=1&rvdir=older"
                "&rvstart={}T23:59:59Z&rvprop=content&rvslots=main&format=json&formatversion=2")
USER_AGENT = "pdm-ballon-dor-research/1.0"

LIGAS = {"ENG-Premier League": ("en", "ENG"), "ESP-La Liga": ("es", "ESP"), "ITA-Serie A": ("it", "ITA"),
         "GER-Bundesliga": ("de", "GER"), "FRA-Ligue 1": ("fr", "FRA")}

# temporada do FBref -> torneios de seleções disputados dentro dela
TORNEIOS = {
    1718: [("copa_do_mundo", "worldcup.json/master/2018/worldcup.json")],
    1819: [],   # a Copa América 2019 não está no openfootball
    2021: [("euro", "euro.json/master/2020/euro.json"), ("copa_america", "copa-america/master/2021--brazil/copa.txt")],
    2223: [("copa_do_mundo", "worldcup.json/master/2022/worldcup.json")],
    2324: [("euro", "euro.json/master/2024/euro.json"), ("copa_america", "copa-america/master/2024--usa/copa.txt")],
    2526: [("copa_do_mundo", "worldcup.json/master/2026/worldcup.json")],
}

# código de nacionalidade do FBref -> nomes usados no openfootball
NACOES = {
    "ALB": ["Albania"], "ALG": ["Algeria"], "ARG": ["Argentina"], "AUS": ["Australia"], "AUT": ["Austria"],
    "BEL": ["Belgium"], "BIH": ["Bosnia & Herzegovina", "Bosnia and Herzegovina", "Bosnia-Herzegovina"],
    "BOL": ["Bolivia"], "BRA": ["Brazil"], "CAN": ["Canada"], "CHI": ["Chile"], "CIV": ["Ivory Coast", "Côte d'Ivoire"],
    "CMR": ["Cameroon"], "COD": ["DR Congo", "Congo DR"], "COL": ["Colombia"], "CPV": ["Cape Verde", "Cabo Verde"],
    "CRC": ["Costa Rica"], "CRO": ["Croatia"], "CUW": ["Curaçao"], "CZE": ["Czech Republic", "Czechia"],
    "DEN": ["Denmark"], "ECU": ["Ecuador"], "EGY": ["Egypt"], "ENG": ["England"], "ESP": ["Spain"],
    "FIN": ["Finland"], "FRA": ["France"], "GEO": ["Georgia"], "GER": ["Germany"], "GHA": ["Ghana"],
    "HAI": ["Haiti"], "HUN": ["Hungary"], "IRN": ["Iran"], "IRQ": ["Iraq"], "ISL": ["Iceland"], "ITA": ["Italy"],
    "JAM": ["Jamaica"], "JOR": ["Jordan"], "JPN": ["Japan"], "KOR": ["South Korea"], "KSA": ["Saudi Arabia"],
    "MAR": ["Morocco"], "MEX": ["Mexico"], "MKD": ["North Macedonia"], "NED": ["Netherlands"],
    "NGA": ["Nigeria"], "NOR": ["Norway"], "NZL": ["New Zealand"], "PAN": ["Panama"], "PAR": ["Paraguay"],
    "PER": ["Peru"], "POL": ["Poland"], "POR": ["Portugal"], "QAT": ["Qatar"], "ROU": ["Romania"],
    "RSA": ["South Africa"], "RUS": ["Russia"], "SCO": ["Scotland"], "SEN": ["Senegal"], "SRB": ["Serbia"],
    "SUI": ["Switzerland"], "SVK": ["Slovakia"], "SVN": ["Slovenia"], "SWE": ["Sweden"], "TUN": ["Tunisia"],
    "TUR": ["Turkey", "Türkiye"], "UKR": ["Ukraine"], "URU": ["Uruguay"], "USA": ["United States", "USA"],
    "UZB": ["Uzbekistan"], "VEN": ["Venezuela"], "WAL": ["Wales"],
}

ALIAS = {
    "paris s g": "paris saint germain", "paris sg": "paris saint germain", "manchester utd": "manchester united",
    "newcastle utd": "newcastle united", "newcastle": "newcastle united", "sheffield utd": "sheffield united",
    "nott ham forest": "nottingham forest", "nottingham": "nottingham forest", "eint frankfurt": "eintracht frankfurt",
    "frankfurt": "eintracht frankfurt", "gladbach": "borussia monchengladbach", "m gladbach": "borussia monchengladbach",
    "leverkusen": "bayer leverkusen", "dortmund": "borussia dortmund", "inter": "internazionale milano",
    "milan": "ac milan", "betis": "real betis", "wolves": "wolverhampton wanderers", "lyon": "olympique lyonnais",
    "marseille": "olympique marseille", "rennes": "stade rennais", "brest": "stade brestois",
    "bayern munich": "bayern munchen", "west brom": "west bromwich albion", "west ham": "west ham united",
    "st etienne": "saint etienne", "mainz 05": "mainz", "hamburg": "hamburger", "hamburger sv": "hamburger",
    "athletic club": "athletic", "inter milan": "internazionale milano",
}
LIXO = {"fc", "cf", "ac", "sc", "ssc", "as", "us", "rc", "ud", "cd", "sv", "vfb", "vfl", "tsg", "afc", "ca", "sd",
        "club", "de", "futbol", "calcio", "bc", "cfc", "acf", "uc", "ss", "rcd", "ogc", "losc", "aj", "sco", "ol"}


# ------------------------------------------------------------------ utilidades
def norm(s) -> str:
    s = str(s).lower()
    for a, b in {"ø": "o", "ð": "d", "ł": "l", "đ": "d", "æ": "ae", "ß": "ss", "ı": "i"}.items():
        s = s.replace(a, b)
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", re.sub(r"[^a-z\s]", " ", s)).strip()


def baixar(url: str) -> str | None:
    """Texto da URL, ou None se o arquivo ainda não existe (404)."""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    for tentativa in range(4):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                print(f"[!] fonte ainda não publicada: {url}")
                return None
            if e.code != 429 or tentativa == 3:          # 429: pedidos demais; espera o que o site pedir
                raise
            pedido = e.headers.get("Retry-After", "") if e.headers else ""
            time.sleep(min(int(pedido), 120) if pedido.isdigit() else 15 * (tentativa + 1))


def _limpa(n: str) -> str:
    n = norm(n)
    n = ALIAS.get(n, n)
    return " ".join(t for t in n.split() if t not in LIXO) or n


def casar_times(fbref, outros) -> dict:
    """Casamento um-para-um (nome do FBref -> nome da outra fonte), do par mais parecido para o menos."""
    def nota(a, b):
        a2, b2 = _limpa(a), _limpa(b)
        ta, tb = set(a2.split()), set(b2.split())
        contido = len(ta & tb) / len(ta) if ta else 0
        return 0.65 * contido + 0.35 * difflib.SequenceMatcher(None, a2, b2).ratio()

    pares = sorted(((nota(a, b), a, b) for a in fbref for b in outros), reverse=True)
    m, usados = {}, set()
    for s, a, b in pares:
        if s >= 0.45 and a not in m and b not in usados:
            m[a] = b
            usados.add(b)
    return m


# ------------------------------------------------------------------ leitura das fontes
def _tabela_liga(jogos, ultima: str, ajustes=None) -> pd.DataFrame:
    """Campanha de cada time a partir de [(time1, time2, gols1, gols2)]. ajustes: pontos tirados ou dados."""
    tab = {}
    for t1, t2, g1, g2 in jogos:
        for t, gf, gc in ((t1, g1, g2), (t2, g2, g1)):
            r = tab.setdefault(t, [0, 0, 0, 0])
            r[0] += 1
            r[1] += 3 if gf > gc else 1 if gf == gc else 0
            r[2] += gf
            r[3] += gc
    for t, pontos in (ajustes or {}).items():
        if t in tab:
            tab[t][1] += pontos
    t = pd.DataFrame([(k, v[0], v[1] / v[0], (v[2] - v[3]) / v[0], v[2]) for k, v in tab.items()],
                     columns=["time", "jogos_liga", "ppg", "saldo_por_jogo", "gols_time_liga"])
    t = t.sort_values(["ppg", "saldo_por_jogo"], ascending=False).reset_index(drop=True)
    t["posicao_liga"] = t.index + 1
    terminou = len(tab) > 0 and t.jogos_liga.min() >= 2 * (len(tab) - 1) - 12   # 2019-20 da França parou antes
    t["campeao_liga"] = ((t.posicao_liga == 1) & terminou).astype(int)
    t["liga_atualizada_ate"] = ultima
    return t


def campanha_liga(texto: str) -> pd.DataFrame:
    jogos, ultima = [], ""
    for x in json.loads(texto)["matches"]:
        sc = x.get("score")
        if isinstance(sc, dict):
            sc = sc.get("ft")
        if not sc:
            continue
        ultima = max(ultima, x.get("date", ""))
        jogos.append((x["team1"], x["team2"], sc[0], sc[1]))
    return _tabela_liga(jogos, ultima)


def campanha_champions(texto: str):
    """{(time, país): (fase, jogos)}. Fase: 1 grupos, 2 oitavas, 3 quartas, 4 semi, 5 final, 6 campeão."""
    jogo = re.compile(r"^\s*(?:\d{1,2}[.:]\d{2}\s+)?(.+?)\s+\((\w{3})\)\s+v\s+(.+?)\s+\((\w{3})\)\s+(.*)$")
    fase, melhor, jogos, campeao = 0, {}, {}, None
    for ln in texto.splitlines():
        if ln.startswith(("▪", "»", "==")):
            h = ln.lower()
            fase = (3 if "quarter" in h else 4 if "semi" in h else 2 if "16" in h
                    else 5 if re.search(r"\bfinal\b", h) else 1)
            continue
        m = jogo.match(ln)
        if not m or fase == 0:
            continue
        t1, p1, t2, p2, resto = m.groups()
        for k in ((t1.strip(), p1), (t2.strip(), p2)):
            melhor[k] = max(melhor.get(k, 0), fase)
            jogos[k] = jogos.get(k, 0) + 1
        placar = re.match(r"(\d+)-(\d+)", resto)
        if fase == 5 and placar:
            campeao = (t1.strip(), p1) if int(placar[1]) > int(placar[2]) else (t2.strip(), p2)
    if campeao:
        melhor[campeao] = 6
    return {k: (v, jogos[k]) for k, v in melhor.items()}


def _fase_torneio(rodada: str) -> int:
    r = rodada.lower()
    if "third" in r:
        return 5
    if "32" in r:
        return 2
    if "16" in r:
        return 3
    if "quarter" in r:
        return 4
    if "semi" in r:
        return 5
    if re.search(r"\bfinal\b", r):
        return 6
    return 1


def torneio_json(texto: str):
    """(fase por seleção, gols por (seleção, artilheiro)). Fase 7 = campeão. Gol contra não conta."""
    fases, gols = {}, {}
    for x in json.loads(texto)["matches"]:
        fase = _fase_torneio(str(x.get("round", "")))
        t1, t2 = x["team1"], x["team2"]
        for t in (t1, t2):
            fases[t] = max(fases.get(t, 0), fase)
        for t, lista in ((t1, x.get("goals1") or []), (t2, x.get("goals2") or [])):
            for g in lista:
                if not g.get("owngoal"):
                    gols[(t, g["name"])] = gols.get((t, g["name"]), 0) + 1
        sc = x.get("score") or {}
        if str(x.get("round", "")).strip().lower() == "final":
            final = sc.get("p") or sc.get("et") or sc.get("ft")
            if final:
                fases[t1 if final[0] > final[1] else t2] = 7
    return fases, gols


def torneio_texto(texto: str):
    """Mesmo retorno de torneio_json, para o formato football.txt (Copa América)."""
    jogo = re.compile(r"UTC[+-]\d+\s+(?P<t1>.+?)\s+(?P<a>\d+)-(?P<b>\d+)(?P<pen>\s+pen\.)?(?:\s+a\.e\.t\.)?"
                      r"(?:\s+\((?P<c>\d+)-(?P<d>\d+)[^)]*\))?\s+(?P<t2>[^@]+?)\s+@")
    blocos, fase, rodada = [], 1, ""
    for ln in texto.splitlines():
        s = ln.split("#")[0].rstrip()
        if s.startswith("▪"):
            rodada = s.lstrip("▪ ").split("|")[0].strip()
            fase = _fase_torneio(rodada)
            continue
        m = jogo.search(s)
        if m:
            blocos.append(dict(m.groupdict(), fase=fase, rodada=rodada, autores=""))
        elif blocos and (s.strip().startswith("(") or (blocos[-1]["autores"].count("(") >
                                                       blocos[-1]["autores"].count(")"))):
            blocos[-1]["autores"] += " " + s.strip()
    fases, gols = {}, {}
    minuto = r"\d+(?:\+\d+)?'(?:\s*\((?:pen\.|o\.g\.)\))?"
    autor = re.compile(rf"([^\d,';]+?)\s*({minuto}(?:\s*,\s*{minuto})*)")
    for b in blocos:
        t1, t2 = b["t1"].strip(), b["t2"].strip()
        for t in (t1, t2):
            fases[t] = max(fases.get(t, 0), b["fase"])
        g1, g2 = int(b["a"]), int(b["b"])
        if b["rodada"].lower() == "final":
            fases[t1 if g1 > g2 else t2] = 7
        if b["pen"] and b["c"]:                       # o primeiro placar é o dos pênaltis
            g1, g2 = int(b["c"]), int(b["d"])
        dentro = b["autores"].strip()[1:-1]
        if not dentro:
            continue
        partes = dentro.split(";") if ";" in dentro else ([dentro, ""] if g2 == 0 else ["", dentro])
        for time, parte in zip((t1, t2), partes):
            for nome, minutos in autor.findall(parte):
                nome = nome.replace("(o.g.)", "").replace("(pen.)", "").strip(" ()")
                n = len(re.findall(r"\d+(?:\+\d+)?'", minutos)) - minutos.count("(o.g.)")
                if nome and n > 0:
                    gols[(time, nome)] = gols.get((time, nome), 0) + n
    return fases, gols


def _celulas(linha: str) -> list[str]:
    """Células de uma linha de tabela wiki, sem os atributos (style, scope, rowspan)."""
    partes = re.split(r"\n(?=[|!])|\|\||!!", "\n" + linha.partition("\n")[2])
    celulas = []
    for c in partes:
        c = c.strip().lstrip("|!").strip()
        c = re.sub(r"^[^\[\{|<]*=[^\[\{|<]*\|", "", c).strip()
        if c:
            celulas.append(c)
    return celulas


def ranking_bola_de_ouro(texto: str) -> list[tuple[int, str]]:
    """[(posição, jogador)] da primeira tabela do prêmio masculino na página da Wikipedia.

    Posições empatadas usam rowspan: a linha sem número herda a posição da anterior.
    """
    m = re.search(r"^==\s*(?:Rankings|Ballon d'Or)\s*==\s*$", texto, re.M)
    if not m:
        raise ValueError("seção do ranking não encontrada")
    tabela = texto[texto.index("{|", m.end()):]
    tabela = tabela[:tabela.index("\n|}")]
    saida, posicao = [], None
    for linha in re.split(r"\n\|-", tabela)[1:]:
        celulas = _celulas(linha)
        if not celulas:
            continue
        numero = re.match(r"'*(\d{1,2})(?:st|nd|rd|th)?=?'*\s*(?:<|\{\{|$)", celulas[0])
        if numero:
            posicao, celulas = int(numero[1]), celulas[1:]
        if posicao is None or not celulas:
            continue
        jogador = celulas[0]
        sortname = re.search(r"\{\{sortname\|([^|}]+)\|([^|}]*)", jogador, re.I)
        link = re.search(r"\[\[(?!File:)([^\]]+)\]\]", jogador)
        if sortname:
            nome = f"{sortname[1]} {sortname[2]}".strip()
        elif link:
            nome = re.sub(r"\s*\(.*\)", "", link[1].split("|")[-1])
        else:
            continue
        saida.append((posicao, nome.strip("' ")))
    return saida


# ------------------------------------------------------------------ temporada em andamento (Wikipedia)
def placares_wiki(texto: str):
    """Lê uma tabela "Sports table" da Wikipedia.

    Retorna ({sigla: (nome, país)}, [(sigla1, sigla2, gols1, gols2)], {sigla: ajuste de pontos}, data).
    Jogos sem placar (vazios ou só com nota) ficam de fora. O país só existe na tabela da Champions.
    """
    s = re.sub(r"<!--.*?-->", "", texto, flags=re.S)
    s = re.sub(r"<ref[^>]*/>|<ref[^>]*>.*?</ref>", "", s, flags=re.S)
    s = re.sub(r"\[\[(?:[^\[\]|]*\|)?([^\[\]|]*)\]\]", r"\1", s)
    times = {}
    for sigla, valor in re.findall(r"\|[ \t]*name_(\w+?)[ \t]*=([^\n]*)", s):
        pais = re.search(r"\{\{\s*fbaicon\s*\|\s*(\w{3})", valor)
        nome = re.sub(r"\{\{[^{}]*\}\}", "", valor).split("|")[0].strip()
        if nome:
            times[sigla] = (nome, pais[1] if pais else "")
    jogos = {}
    for a, b, valor in re.findall(r"\|[ \t]*match_([^\W_]+)_([^\W_]+)[ \t]*=([^\n|]*)", s):
        placar = re.match(r"[ \t']*(\d{1,2})[ \t]*[–−-][ \t]*(\d{1,2})", valor)
        if placar and a in times and b in times:
            jogos[(a, b)] = (a, b, int(placar[1]), int(placar[2]))
    ajustes = {k: int(v.replace("−", "-"))
               for k, v in re.findall(r"\|[ \t]*adjust_points_(\w+?)[ \t]*=[ \t]*([-−+]?\d+)", s)}
    m = re.search(r"\|[ \t]*update[ \t]*=[ \t]*(\d{1,2} [A-Za-z]+ \d{4})", s)
    data = pd.to_datetime(m[1], format="%d %B %Y").strftime("%Y-%m-%d") if m else ""
    return times, list(jogos.values()), ajustes, data


def pagina_wiki(titulo: str, baixa=baixar, ate: str | None = None) -> str | None:
    """Texto wiki da página: a versão atual, ou a que valia no fim do dia `ate` (AAAA-MM-DD)."""
    nome = urllib.parse.quote(titulo.replace(" ", "_"))
    if ate is None:
        return baixa(WIKI.format(nome))
    resposta = baixa(WIKI_NA_DATA.format(nome, ate))
    if not resposta:
        return None
    versoes = json.loads(resposta)["query"]["pages"][0].get("revisions")
    return versoes[0]["slots"]["main"]["content"] if versoes else None


def _tabela_wiki(titulos, baixa, ate):
    """Primeira das páginas que tiver placares; None se nenhuma tiver ou se a Wikipedia falhar."""
    for titulo in titulos:
        try:
            texto = pagina_wiki(titulo, baixa, ate)
        except (OSError, ValueError) as e:      # sem a reserva, a coleta segue só com o openfootball
            print(f"[!] não consegui ler a Wikipedia ({titulo}): {e}")
            continue
        if texto:
            lida = placares_wiki(texto)
            if lida[1]:
                return lida
    return None


def liga_wiki(temporada: int, liga: str, baixa=baixar, ate: str | None = None) -> pd.DataFrame | None:
    nome = f"20{temporada // 100:02d}–{temporada % 100:02d} {liga.split('-', 1)[1]}"
    lida = _tabela_wiki([f"Template:{nome} table", nome], baixa, ate)
    if not lida:
        return None
    times, jogos, ajustes, data = lida
    return _tabela_liga([(times[a][0], times[b][0], x, y) for a, b, x, y in jogos], data,
                        {times[k][0]: v for k, v in ajustes.items() if k in times})


def champions_wiki(temporada: int, baixa=baixar, ate: str | None = None) -> dict:
    """Fase de liga da Champions no formato de campanha_champions (fase 1)."""
    nome = f"20{temporada // 100:02d}–{temporada % 100:02d} UEFA Champions League league phase"
    lida = _tabela_wiki([f"Template:{nome} table"], baixa, ate)
    if not lida:
        return {}
    times, jogos, _, _ = lida
    n = {}
    for a, b, _x, _y in jogos:
        for sigla in (a, b):
            n[times[sigla]] = n.get(times[sigla], 0) + 1
    return {time: (1, total) for time, total in n.items()}


def em_andamento(temporada: int, ate: str | None = None) -> bool:
    """A temporada 2627 vai até 30/06/2027; ate (AAAA-MM-DD) substitui a data de hoje."""
    return (ate or date.today().isoformat()) < f"20{temporada % 100:02d}-07-01"


# ------------------------------------------------------------------ casamento de jogadores
def mesmo_jogador(nome_fonte: str, jogadores: pd.DataFrame) -> pd.Index:
    """Linha de `jogadores` (colunas nome, minutos e, se houver, forca) que corresponde ao nome da fonte.

    Aceita nome completo, sobrenome ("Wirtz") e inicial abreviada ("La. Martínez"). Com mais de um
    candidato (homônimos), fica o do time mais forte (forca) e, no empate, o de mais minutos.
    """
    alvo = norm(nome_fonte)
    if not alvo or jogadores.empty:
        return jogadores.index[:0]
    c = jogadores[(jogadores.nome == alvo) | jogadores.nome.str.startswith(alvo + " ")]
    if c.empty:
        partes = alvo.split()
        sobrenome, iniciais = partes[-1], partes[:-1]

        def bate(n):
            t = n.split()
            return sobrenome in t and all(any(x.startswith(i) for x in t if x != sobrenome) for i in iniciais)

        c = jogadores[jogadores.nome.map(bate)]
    if c.empty:
        return c.index
    ordem = [col for col in ("forca", "minutos") if col in c.columns]
    return c.sort_values(ordem, ascending=False).index[:1]


# ------------------------------------------------------------------ montagem
COLUNAS = ["jogos_liga", "ppg", "saldo_por_jogo", "gols_time_liga", "posicao_liga", "campeao_liga",
           "liga_atualizada_ate", "cl_fase", "cl_jogos", "cl_campeao", "sel_fase", "sel_campeao", "sel_gols",
           "bd_posicao_anterior"]


def ano_do_premio_anterior(temporada: int) -> int:
    ano = 2000 + temporada // 100          # o prêmio da temporada 2627 é o de 2027; o anterior, 2026
    return 2019 if ano == 2020 else ano    # não houve Bola de Ouro em 2020


def montar_contexto(df: pd.DataFrame, baixa=baixar, ate: str | None = None) -> pd.DataFrame:
    """Recebe linhas com league, season, team, player, nation, minutes e devolve o contexto de cada uma.

    ate (AAAA-MM-DD) pede as tabelas da Wikipedia como estavam naquele dia, para casar com uma coleta antiga.
    """
    base = pd.DataFrame({
        "league": df["league"], "season": df["season"].astype(int), "team": df["team"], "player": df["player"],
        "nation": df["nation"].astype(str).str.strip().str[-3:].str.upper(),
        "minutos": pd.to_numeric(df["minutes"], errors="coerce").fillna(0),
    }, index=df.index)
    base["nome"] = base.player.map(norm)
    out = base[["league", "season", "team", "player"]].copy()
    for c in COLUNAS:
        out[c] = pd.NA
    for c in ("cl_fase", "cl_jogos", "cl_campeao", "sel_fase", "sel_campeao", "sel_gols"):
        out[c] = 0

    for temporada, doano in base.groupby("season"):
        pasta = f"20{temporada // 100:02d}-{temporada % 100:02d}"
        cl_txt = baixa(f"{RAW}/champions-league/master/{pasta}/cl.txt")
        cl = campanha_champions(cl_txt) if cl_txt else {}
        if em_andamento(int(temporada), ate):
            reserva = champions_wiki(int(temporada), baixa, ate)
            if sum(j for _, j in reserva.values()) > sum(j for _, j in cl.values()):
                cl = reserva
        if not cl:
            out.loc[doano.index, ["cl_fase", "cl_jogos", "cl_campeao"]] = pd.NA
        for liga, grupo in doano.groupby("league"):
            if liga not in LIGAS:
                continue
            codigo, pais = LIGAS[liga]
            clubes = list(grupo.team.dropna().unique())
            texto = baixa(f"{RAW}/football.json/master/{pasta}/{codigo}.1.json")
            t = campanha_liga(texto) if texto else None
            if em_andamento(int(temporada), ate):
                reserva = liga_wiki(int(temporada), liga, baixa, ate)
                if reserva is not None and (t is None or reserva.jogos_liga.sum() > t.jogos_liga.sum()):
                    t = reserva
            if t is not None and not t.empty:
                t = t.set_index("time")
                pares = casar_times(clubes, list(t.index))
                for clube in clubes:
                    if clube not in pares:
                        print(f"[!] sem par na liga: {temporada} {clube}")
                        continue
                    for col in t.columns:
                        out.loc[grupo.index[grupo.team == clube], col] = t.at[pares[clube], col]
            paises = {pais, "MCO"} if pais == "FRA" else {pais}
            participantes = {nome: (nome, p) for nome, p in cl if p in paises}
            for clube, nome in casar_times(clubes, list(participantes)).items():
                fase, jogos = cl[participantes[nome]]
                out.loc[grupo.index[grupo.team == clube], ["cl_fase", "cl_jogos", "cl_campeao"]] = \
                    [fase, jogos, int(fase == 6)]

        doano = doano.assign(forca=pd.to_numeric(out.loc[doano.index, "ppg"], errors="coerce").fillna(0))
        for _, caminho in TORNEIOS.get(temporada, []):
            texto = baixa(f"{RAW}/{caminho}")
            if not texto:
                continue
            fases, gols = (torneio_json if caminho.endswith(".json") else torneio_texto)(texto)
            codigo_de = {n: c for c, nomes in NACOES.items() for n in nomes}
            sem_codigo = sorted(t for t in fases if t not in codigo_de)
            if sem_codigo:
                print(f"[!] seleções sem código do FBref em {caminho}: {sem_codigo}")
            for selecao, fase in fases.items():
                idx = doano.index[doano.nation == codigo_de.get(selecao)]
                out.loc[idx, "sel_fase"] = out.loc[idx, "sel_fase"].clip(lower=fase)
                if fase == 7:
                    out.loc[idx, "sel_campeao"] = 1
            for (selecao, autor), n in gols.items():
                achados = mesmo_jogador(autor, doano[doano.nation == codigo_de.get(selecao)])
                out.loc[achados, "sel_gols"] += n

        ano = ano_do_premio_anterior(temporada)
        wiki = baixa(WIKI.format(urllib.parse.quote(f"{ano}_Ballon_d'Or")))
        if wiki:
            for posicao, nome in ranking_bola_de_ouro(wiki):
                out.loc[mesmo_jogador(nome, doano), "bd_posicao_anterior"] = posicao
    return out


def salvar_contexto(df_crawler: pd.DataFrame, caminho: str) -> str:
    """Gancho do crawler: DataFrame no formato do CSV do FBref -> arquivo de contexto (separador ';')."""
    df = df_crawler.rename(columns={"nation_": "nation", "Playing Time_Min": "minutes"}).reset_index(drop=True)
    montar_contexto(df).to_csv(caminho, sep=";", index=False)
    print(f"[+] Contexto (openfootball + Wikipedia) guardado como '{caminho}'.")
    return caminho


if __name__ == "__main__":
    entrada = sys.argv[1] if len(sys.argv) > 1 else "players_stats_final.csv"
    salvar_contexto(pd.read_csv(entrada, sep=";"), re.sub(r"\.csv$", "", entrada) + "_contexto.csv")
