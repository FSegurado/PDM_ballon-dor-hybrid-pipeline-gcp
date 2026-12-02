# Retreino com openfootball e Wikipedia

02/12. Avaliação rodada localmente (XGBoost). Depois, uma cópia experimental foi criada no BigQuery (ver o fim). O modelo oficial e a API não mudaram.

## Fontes usadas

- [openfootball](https://github.com/openfootball) (CC0): ligas, Champions, Copa do Mundo, Eurocopa e Copa América.
- [Wikipedia, Bola de Ouro](https://en.wikipedia.org/wiki/Ballon_d%27Or) (CC BY-SA): votação anual, incluindo 2025.
- Tabelas do projeto no BigQuery (só leitura): estatísticas, nacionalidade e prêmio de 2026.

## Resultados

Acertos no top 10 / top 30. "Média" treina em 5 temporadas e testa na que ficou de fora. "2026" prevê o prêmio de 2026 (máximo no top 30: 27). "Vencedor" é a posição prevista para quem ganhou.

| Versão | Média | 2026 | Vencedor | 2026 treinando também com 2025 | Vencedor |
|---|---|---|---|---|---|
| A. Atual, cópia local | 3,83 / 9,67 | 5 / 10 | 2º | 5 / 10 | 1º |
| B. Sem fonte nova: totais | 3,83 / 10,83 | 5 / 10 | 1º | 2 / 10 | 1º |
| C. + voto anterior | 4,33 / 11,50 | 4 / 14 | 11º | 3 / 13 | 17º |
| D. C + liga e Champions | 4,67 / 14,33 | 6 / 16 | 6º | 5 / 16 | 12º |
| E. D com ordenação | 5,00 / 15,33 | 6 / 17 | 5º | 6 / 18 | 5º |
| F. D + seleções (regressão) | 5,67 / 15,50 | 5 / 17 | 7º | 5 / 17 | 8º |
| **G. F com ordenação (escolhida)** | **5,00 / 15,83** | **6 / 17** | **5º** | **6 / 17** | **5º** |
| H. G sem voto anterior | 5,00 / 15,17 | 6 / 15 | 1º | 6 / 16 | 2º |

Modelo oficial no BigQuery para o prêmio de 2026: 5 / 9.

## Top 30 de 2026 na versão G (treinada também com 2025)

Entre parênteses, a posição real; "fora" quer dizer que não ficou no top 30.

Yamal (3), Mbappé (2), Dembélé (7), Haaland (8), Kane (1), Lautaro Martínez (22), Vinicius Júnior (17), Raphinha (fora), Luis Díaz (24), Olise (9), Nuno Mendes (23), Zaïre-Emery (fora), Ferran Torres (16), Barcola (fora), Doué (fora), Hakimi (13), Kvaratskhelia (6), Rice (15), Fabián Ruiz (10), Gyökeres (fora), Zabarnyi (fora), João Neves (19), Mayulu (fora), Gonçalo Ramos (fora), Lewandowski (fora), Dimarco (fora), Lee Kang-in (fora), Pacho (20), Lucas Hernández (fora), Pedri (fora).

## Leitura

- O maior ganho vem da liga e da Champions (top 30 médio de 11,5 para 14,3).
- As seleções somam pouco: média do top 30 de 15,33 para 15,83.
- O vencedor cai de 1º/2º no modelo atual para 5º na versão G. Ganha-se na lista e perde-se no primeiro lugar.
- A lista ainda exagera nos jogadores do PSG.

## Limites

- São 6 temporadas: diferença de cerca de 1 acerto pode ser acaso.
- Escolhi entre D e G pela média, mas desenhei as versões já tendo visto 2026. Em um ano novo o ganho tende a ser menor.
- Na média, o treino usa anos posteriores ao testado, e as versões com voto anterior têm um pequeno vazamento.
- Seleção é inferida pela nacionalidade, não pela convocação. A Copa América 2019 falta no openfootball.
- O modelo de ordenação foi treinado fora do BigQuery e importado.
- O modelo final salvo em `modelo/` foi treinado com todas as temporadas, inclusive 2025 e 2026; os números acima são das versões de avaliação.
- A decisão D7 do grupo é "sem retreino do modelo". Levar este resultado ao projeto precisa do acordo do grupo.

## Como repetir

Ver [README.md](README.md).

## Cópia experimental no BigQuery (criada em 02/12)

- Dataset novo `experimento`: tabela `atributos_v2` (12.939 linhas), modelo `modelo_ordenacao_v2` (XGBoost importado) e tabela `top30_2026_v2`.
- Arquivo do modelo em `gs://futdados/experimento/modelo_v2/modelo.json`.
- Modelo: versão G com os 25 treinos juntados em um só (média das saídas), XGBoost 3.1.0, **sem treinar no prêmio de 2026**.
- Conferido no BigQuery: 6 no top 10, 17 no top 30, Kane (vencedor) em 5º; as notas do top 10 batem com as deste PC.
- Média das 6 temporadas com o modelo juntado (medida local): 5,50 / 15,67.
- Só prevê 2025-26. Os atributos de 2026-27 não foram preparados. API e Airflow não usam a cópia.
- Código: `experimento/preparar_bq.py` (gera o modelo, a tabela e o SQL em `bq/`).
