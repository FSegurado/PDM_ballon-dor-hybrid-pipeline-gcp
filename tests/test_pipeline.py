"""Testa o grafo do Beam (etapas 1 a 5 e o dead-letter) com o DirectRunner, sem GCP."""
import json

import apache_beam as beam
import pytest
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from pipeline.streaming_pipeline import (ERRORS_TAG, Deduplicate, ParseEvent, build,
                                         failed_insert_to_error, parse_args, to_message)


def mensagem(player, gols="7.0", msg_id="m", coleta="2026-10-20"):
    data = json.dumps({"event_id": msg_id, "snapshot_date": coleta, "payload": {
        "league": "ESP-La Liga", "season": "2627", "team": "Barcelona", "player": player,
        "born_": "2007.0", "Playing Time_Min": "669.0", "Performance_Gls": gols}})
    return json.dumps({"data": data, "message_id": msg_id, "attributes": {}})


def roda_local(tmp_path, linhas):
    """Roda o build() no modo local (--input_file) e devolve a Silver gravada e os contadores."""
    entrada = tmp_path / "mensagens.jsonl"
    entrada.write_text("\n".join(linhas), encoding="utf-8")
    args, _ = parse_args(["--input_file", str(entrada), "--output_dir", str(tmp_path)])
    p = TestPipeline()
    build(p, args)
    result = p.run()
    result.wait_until_finish()
    silver = [json.loads(linha) for linha in
              (tmp_path / "silver.jsonl").read_text(encoding="utf-8").splitlines()]
    contadores = {f"{c.key.metric.namespace}/{c.key.metric.name}": c.committed
                  for c in result.metrics().query()["counters"]}
    return silver, contadores


def test_pipeline_valida_deduplica_e_separa_erros():
    entrada = [
        mensagem("Lamine Yamal", msg_id="1"),
        mensagem("Lamine Yamal", msg_id="2"),            # reentrega/replay: duplicata
        mensagem("Lamine Yamal", gols="8.0", msg_id="3"),  # dado novo: não é duplicata
        mensagem("Raphinha", msg_id="4"),
        json.dumps({"data": "{quebrado", "message_id": "5", "attributes": {}}),
    ]
    with TestPipeline() as p:
        # sem reshuffle: a dedup por mudança depende da ordem de chegada
        msgs = p | beam.Create(entrada, reshuffle=False) | beam.Map(to_message)
        parsed = msgs | beam.ParDo(ParseEvent()).with_outputs(ERRORS_TAG, main="valid")
        silver = parsed.valid | Deduplicate()

        assert_that(silver | "Gols" >> beam.Map(lambda r: (r["player"], r["goals"])),
                    equal_to([("Lamine Yamal", 7.0), ("Lamine Yamal", 8.0), ("Raphinha", 7.0)]),
                    label="silver")
        assert_that(parsed[ERRORS_TAG] | beam.Map(lambda r: (r["message_id"], r["error_stage"])),
                    equal_to([("5", "parse")]), label="dead_letter")


def test_mesmo_snapshot_enviado_2_vezes_gera_0_linhas_novas(tmp_path):
    def snapshot(dia, coleta, gols_lamine="7.0"):
        return [mensagem("Lamine Yamal", gols_lamine, f"{dia}-lamine", coleta),
                mensagem("Raphinha", "5.0", f"{dia}-raphinha", coleta)]

    silver, contadores = roda_local(tmp_path, snapshot("d1", "2026-10-20")
                                    + snapshot("d2", "2026-10-21")                    # sem mudança
                                    + snapshot("d3", "2026-10-27", gols_lamine="8.0"))  # Lamine marcou
    assert sorted(r["message_id"] for r in silver) == ["d1-lamine", "d1-raphinha", "d3-lamine"]
    assert contadores["silver/sem_mudanca"] == 3 and contadores["silver/mudancas_emitidas"] == 3
    # passo 5 ligado: toda linha sai com as 6 colunas do contrato C1 (sem --api_url: sem_api)
    c1 = {"entity_key", "content_key", "predicted_score", "model_version", "scored_at", "score_status"}
    assert all(c1 <= r.keys() and r["score_status"] == "sem_api" for r in silver)


def test_dataflow_sem_api_url_e_recusado():
    with pytest.raises(SystemExit):
        parse_args(["--subscription", "x"])


def test_linha_recusada_pelo_bigquery_vai_para_o_dead_letter():
    tabela, linha = "p:silver.player_stats_stream", {"message_id": "m1", "player": "Lamine Yamal"}
    erro = failed_insert_to_error((tabela, linha, [{"reason": "invalid"}]))
    assert (erro["error_stage"], erro["message_id"]) == ("bigquery", "m1")
    assert json.loads(erro["raw_data"]) == linha and "invalid" in erro["error_message"]
    assert failed_insert_to_error((tabela, linha))["message_id"] == "m1"  # formato sem os erros
