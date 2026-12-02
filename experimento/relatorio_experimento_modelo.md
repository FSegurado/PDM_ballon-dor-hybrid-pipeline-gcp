# Experimento: melhorar o top 10 e o top 30 do modelo da Bola de Ouro

02/12. Rodado localmente (XGBoost). Nada foi alterado no GCP nem no repositório.

## Dados

- `gold.player_season_features` (15.928 linhas) e `bronze.ballon_dor_2026_raw`, lidos do BigQuery.
- [openfootball/football.json](https://github.com/openfootball/football.json): resultados das 5 grandes ligas (licença CC0).
- [openfootball/champions-league](https://github.com/openfootball/champions-league): Champions (licença CC0).
- Votação de 2017 e 2025, que faltava para o "voto do ano anterior": Wikipedia ([2017](https://en.wikipedia.org/wiki/2017_Ballon_d%27Or), [2025](https://en.wikipedia.org/wiki/2025_Ballon_d%27Or), licença CC BY-SA).

## Como medi

- **Acertos no top 10 / top 30:** quantos jogadores do top previsto estão no top real.
- **Média das 6 temporadas:** treina em 5 temporadas e testa na que ficou de fora (2017-18, 2018-19, 2020-21 a 2023-24).
- **2026:** treina nas 6 temporadas e prevê a 2025-26. Máximo possível no top 30: 27 (3 indicados não estão na base).
- Cada número é a combinação de 25 treinos com sementes diferentes. Valores ausentes recebem a média do treino, como no BigQuery ML.

## Referência oficial (modelo atual no BigQuery)

| Temporada | Top 10 | Top 30 |
|---|---|---|
| 2022-23 (notebook do T1) | 2 | 10 |
| 2023-24 (notebook do T1) | 3 | 11 |
| 2025-26, prêmio de 2026 (`gold.top30_2026`) | 5 | 9 |

## Resultados

| Versão | Média top 10 | Média top 30 | 2026 top 10 | 2026 top 30 |
|---|---|---|---|---|
| 0. Atual, cópia local | 3,83 | 9,67 | 5 | 10 |
| 1. Enxuto (só o que o crawler traz) | 3,33 | 9,33 | 4 | 9 |
| 2. + totais e fatia de gols | 3,83 | 11,00 | 4 | 10 |
| 3. + voto do ano anterior | 4,67 | 11,33 | 3 | 13 |
| 4. = 3 com modelo de ordenação | 4,83 | 12,00 | 6 | 12 |
| 5. 3 + liga (openfootball) | 4,50 | 12,67 | 5 | 14 |
| 6. 3 + liga + Champions | 4,67 | 14,17 | 5 | 16 |
| 7. = 6 com modelo de ordenação | 5,00 | 15,50 | 6 | 18 |
| 8. 2 + liga + Champions (sem voto) | 4,67 | 14,33 | 4 | 10 |
| 9. = 8 com modelo de ordenação | 5,17 | 14,50 | 6 | 15 |
| 10. = 8 com árvores rasas, sem ordenação | 5,00 | 13,67 | 7 | 13 |
| 11. = 2 com modelo de ordenação (sem fonte nova) | 4,00 | 12,17 | 5 | 11 |

A cópia local fica perto do modelo oficial (2022-23: 1/11; 2023-24: 4/12; 2026: 5/10).

Acrescentar 2024-25 (prêmio de 2025) ao treino não trouxe ganho consistente em 2026.

## Leitura

- A fonte nova é o que mais sobe o top 30: com ordenação, de cerca de 12 (versões 4 e 11) para 14,5 a 15,5 (versões 9 e 7).
- O modelo enxuto sozinho **não** melhorou, ao contrário do que eu tinha sugerido.
- A versão 7 teve o melhor top 30. A versão 6 usa regressão, o mesmo tipo de modelo de hoje, e seria a mais fácil de levar ao BigQuery ML (não testei lá).
- As listas com dados de time exageram nos jogadores de clubes campeões (na versão 7, vários reservas e coadjuvantes do PSG entram no top 30).

## Limites

- São 6 temporadas: diferenças de cerca de 1 acerto podem ser acaso.
- Escolhi as versões depois de ver todas, inclusive 2026. O ganho real em um ano novo tende a ser menor.
- Na média das 6 temporadas o treino usa anos posteriores ao testado. Nas versões com voto anterior há ainda um pequeno vazamento (o resultado do ano testado aparece como atributo do ano seguinte, no treino). As versões 8 a 11 não têm esse segundo problema.
- Não testei no ranking parcial 2026-27: o openfootball só vai até 20/09/2026 e a Champions do ano não terminou.
- Copa do Mundo de 2026 e ligas fora das 5 grandes ficaram de fora.

## Erro de escala confirmado nos dados atuais

Nas temporadas históricas, o xG por 90 min tem média 1,19 contra 0,126 de gols por 90 min. O erro não é uniforme: Mbappé em 2023-24 aparece com xG 0,88 e xG sem pênaltis 6,05. As versões 1 a 11 não usam essas colunas.

## Como repetir

`python experimento/experimento.py experimento` com a pasta `dados` (CSV do BigQuery) e `fontes` (openfootball e Wikipedia).

## Sofascore

Não fiz coleta. Os [termos](https://www.sofascore.com/terms-and-conditions) (itens 2.8 e 2.9, atualizados em 23/10/2026) proíbem extração e raspagem sem consentimento expresso, salvo o que a lei permitir. Um pedido de autorização foi rascunhado e não foi enviado.
