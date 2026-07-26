import duckdb
DB = "C:/Users/giselle.casanova.3/AppData/Local/hermes/cache/documents/telecom-cobranca-pipeline/telecom.duckdb"
con = duckdb.connect(DB)
con.execute("""
CREATE OR REPLACE TABLE staging_stg_cdr AS
SELECT c.cdr_id, c.msisdn AS msisdn, c.service_code, c.amount_charged_cents, c.record_type,
  CASE WHEN k.msisdn IS NULL THEN TRUE ELSE FALSE END AS risk_uncontracted_service,
  CASE WHEN t.service_code IS NULL THEN TRUE ELSE FALSE END AS risk_unknown_tariff
FROM bronze.raw_cdr c
LEFT JOIN bronze.contracted_services k
  ON c.msisdn = k.msisdn AND c.service_code = k.service_code
  AND c.start_ts::date BETWEEN k.contract_start AND COALESCE(CAST(k.contract_end AS DATE), CURRENT_DATE)
LEFT JOIN bronze.tarif_catalog t
  ON c.service_code = t.service_code
  AND c.amount_charged_cents BETWEEN t.min_value_cents AND t.max_value_cents
WHERE c.record_type IN ('DATA','VOICE','SMS','MMS');
""")
print("=== Silver: CDRs com flag de risco ===")
for r in con.execute("SELECT cdr_id, msisdn, service_code, amount_charged_cents, risk_uncontracted_service, risk_unknown_tariff FROM staging_stg_cdr ORDER BY cdr_id").fetchall():
    print(r)

print("\n=== Gold: mart_risco_cobranca ===")
q = """
SELECT msisdn, total_cdrs, cdrs_uncontracted, cdrs_unknown_tariff,
  ROUND(total_charged_cents/100.0,2) AS total_brl,
  ROUND(value_at_risk_cents/100.0,2) AS value_at_risk_brl, decision
FROM (
  SELECT msisdn, COUNT(*) total_cdrs,
    SUM(CASE WHEN risk_uncontracted_service THEN 1 ELSE 0 END) cdrs_uncontracted,
    SUM(CASE WHEN risk_unknown_tariff THEN 1 ELSE 0 END) cdrs_unknown_tariff,
    SUM(amount_charged_cents) total_charged_cents,
    SUM(CASE WHEN risk_uncontracted_service OR risk_unknown_tariff THEN amount_charged_cents ELSE 0 END) value_at_risk_cents,
    CASE WHEN SUM(CASE WHEN risk_uncontracted_service OR risk_unknown_tariff THEN 1 ELSE 0 END) > 0
         THEN 'BLOQUEAR_FATURAMENTO' ELSE 'OK' END decision
  FROM staging_stg_cdr GROUP BY msisdn
) ORDER BY msisdn;
"""
for r in con.execute(q).fetchall():
    print(r)
con.close()
