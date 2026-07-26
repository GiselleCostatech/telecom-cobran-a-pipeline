# Testes de qualidade - Great Expectations
# Roda na camada Bronze antes do dbt. Se falhar, o Airflow trava o pipeline
# (evita subir dado ruim pra Silver/Gold). Isso e o que previne cobranca indevida em escala.

import great_expectations as gx
import duckdb

DB = "telecom.duckdb"


def run_quality_checks():
    con = duckdb.connect(DB)
    # expectativas basicas de integridade do CDR
    checks = {
        "cdr_nao_vazio": "select count(*) from raw_cdr",
        "msisdn_sem_nulos": "select count(*) from raw_cdr where msisdn is null",
        "valor_nao_negativo": "select count(*) from raw_cdr where amount_charged_cents < 0",
        "record_type_valido": "select count(*) from raw_cdr where record_type not in ('DATA','VOICE','SMS','MMS')",
        "duracao_coerente": "select count(*) from raw_cdr where duration_s < 0",
    }
    results = {}
    for nome, q in checks.items():
        val = con.execute(q).fetchone()[0]
        results[nome] = val
    con.close()

    # regras de negocio: essas NUNCA podem passar
    assert results["msisdn_sem_nulos"] == 0, "MSISDN nulo no CDR - abortar ingestao"
    assert results["valor_nao_negativo"] == 0, "Valor negativo - possivel cobranca indevida"
    assert results["record_type_valido"] == 0, "record_type fora do dominio"
    assert results["duracao_coerente"] == 0, "duracao negativa"
    print("QUALIDADE OK:", results)
    return results


if __name__ == "__main__":
    run_quality_checks()
