import sys
sys.path.insert(0, sys.argv[1])
import fontes_externas as f
for y in [2017,2018,2019,2021,2022,2023,2024,2025,2026]:
    try:
        r = f.ranking_bola_de_ouro(open(f"fontes/bd{y}.wiki", encoding="utf-8").read())
        print(y, len(r), r[:3], r[-1:])
    except Exception as e:
        print(y, "ERRO", type(e).__name__, e)
for nome, fn, arq in [("wc2026", f.torneio_json, "fontes/wc/2026/worldcup.json"), ("euro2024", f.torneio_json, "fontes/euro/2024/euro.json"),
                      ("copa2024", f.torneio_texto, "fontes/copa_2024.txt"), ("copa2021", f.torneio_texto, "fontes/copa_2021.txt")]:
    fases, gols = fn(open(arq, encoding="utf-8").read())
    camp = [t for t, v in fases.items() if v == 7]
    print(nome, len(fases), "campeao", camp, "gols atribuidos", sum(gols.values()), sorted(gols.items(), key=lambda x: -x[1])[:4])
    codigos = {n for v in f.NACOES.values() for n in v}
    print("  sem codigo:", sorted(set(fases) - codigos))
