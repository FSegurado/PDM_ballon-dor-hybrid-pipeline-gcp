import pandas as pd
import soccerdata as sd

CHAVES = {"league", "season", "team", "player"}

def extrair_e_limpar_fbref(seasons=["2627"], output_path="players_stats_final.csv"):
    # 1. Extrair dados via soccerdata (mantém o processo oculto de navegação)
    print(f"[*] A extrair dados da(s) temporada(s) {seasons}...")
    fbref = sd.FBref(leagues="Big 5 European Leagues Combined", seasons=seasons)
    df_raw = fbref.read_player_season_stats(stat_type="standard").reset_index()
    print(f"[*] Foram extraídos {len(df_raw)} registos.")

    # 2. Achatar o MultiIndex das colunas num formato limpo
    # O reset_index() transforma as chaves (league, season, team, player) em tuplos ('league', '')
    novas_colunas = []
    for col in df_raw.columns:
        if isinstance(col, tuple):
            grupo, metrica = col[0].strip(), str(col[1]).strip()
            if metrica == "":
                # chaves (league, season, team, player): sem sufixo. Versões novas do soccerdata
                # também trazem nation/pos/age/born assim, ("nation", ""): esses levam o "_"
                # que o pipeline espera (sem ele, nation_/pos_/age_/born_ chegavam nulos).
                novas_colunas.append(grupo if grupo in CHAVES else f"{grupo}_")
            elif grupo == "" or grupo.startswith("Unnamed"):
                # colunas sem grupo (nation, pos, age, born, ...): sufixo "_" para
                # bater com o esquema usado pelo resto do pipeline (ballon_common/
                # preprocessing.py e os dados do Trabalho 1 esperam "nation_",
                # "pos_", "age_", "born_" — sem o "_" esses campos chegam nulos
                # na Silver, mesmo sem dar erro)
                novas_colunas.append(f"{metrica}_")
            else:
                novas_colunas.append(f"{grupo}_{metrica}")
        else:
            novas_colunas.append(col)

    df_clean = df_raw.copy()
    df_clean.columns = novas_colunas

    # Garantir nomes padronizados para as colunas de identificação
    rename_map = {"league": "league", "season": "season", "team": "team", "player": "player"}
    df_clean = df_clean.rename(columns=rename_map)

    # 3. Corrigir a liga alemã (Bundesliga) que o soccerdata perde
    bundesliga_teams = [
        "Augsburg", "Bayern Munich", "Dortmund", "Frankfurt", "Freiburg",
        "Gladbach", "Hamburger SV", "Heidenheim", "Hoffenheim", "Köln",
        "Leverkusen", "Mainz 05", "RB Leipzig", "St Pauli", "Stuttgart",
        "Union Berlin", "Werder Bremen", "Wolfsburg", "Bochum", "Darmstadt",
        "Kiel", "St. Pauli", "Bremen"
    ]

    mask = df_clean["league"].isna() & df_clean["team"].isin(bundesliga_teams)
    df_clean.loc[mask, "league"] = "GER-Bundesliga"
    # Sem forward fill: um time fora da lista ficaria com a liga da linha anterior, sem erro.
    # Com a liga vazia, o evento cai na dead-letter do Dataflow, onde o problema fica visível.

    # 4. Guardar o ficheiro final com separador ';'
    df_clean.to_csv(output_path, sep=";", index=False)
    print(f"[+] Sucesso! Ficheiro final unificado guardado como '{output_path}'.")
    print("Ligas finais presentes no ficheiro:", df_clean["league"].unique())

    # 5. Contexto de fontes externas (openfootball e Wikipedia), em arquivo separado:
    # o CSV principal é o contrato com o pipeline e não muda.
    try:
        from fontes_externas import salvar_contexto
        salvar_contexto(df_clean, output_path.removesuffix(".csv") + "_contexto.csv")
    except Exception as e:  # o CSV principal já está salvo; sem contexto, a coleta continua valendo
        print(f"[!] Não consegui gerar o contexto externo: {e}")

if __name__ == "__main__":
    extrair_e_limpar_fbref()
