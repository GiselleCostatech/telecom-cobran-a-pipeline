"""
Ingestão Bronze - gera dados sintéticos que reproduzem o cenário do problema:
- CDR com servicos NAO contratados (causa raiz da cobranca indevida tipo TIM 2026)
- CDR com tarifa fora do catálogo
- CDR limpo (controle)
Em produção, troca a geracao sintetica pela leitura do parser/arquivo real.
"""
import duckdb, random

DB = "telecom.duckdb"
random.seed(42)
con = duckdb.connect(DB)
con.execute("CREATE SCHEMA IF NOT EXISTS bronze;")

# tabela de contratos (o que o cliente REALMENTE contratou)
con.execute("""
CREATE OR REPLACE TABLE bronze.contracted_services AS
SELECT * FROM (VALUES
  ('5511999000001','DATA', DATE '2024-01-01', NULL),
  ('5511999000002','VOICE', DATE '2024-03-15', NULL),
  ('5511999000003','SMS',   DATE '2024-06-01', NULL)
) AS t(msisdn, service_code, contract_start, contract_end);
""")

# catálogo de tarifas vigentes
con.execute("""
CREATE OR REPLACE TABLE bronze.tarif_catalog AS
SELECT * FROM (VALUES
  ('DATA', 0, 5000),     -- ate R$ 50,00
  ('VOICE', 0, 3000),
  ('SMS', 0, 500)
) AS t(service_code, min_value_cents, max_value_cents);
""")

# clientes (Telco Churn simplificado)
con.execute("""
CREATE OR REPLACE TABLE bronze.dim_customer AS
SELECT * FROM (VALUES
  ('5511999000001', 0, 8,  'Month-to-month', 70.5, 'Electronic check'),
  ('5511999000002', 1, 30, 'Two year',       55.0, 'Mailed check'),
  ('5511999000003', 0, 4,  'Month-to-month', 48.0, 'Bank transfer')
) AS t(customerid, churn, tenure_months, contract, monthlycharges, paymentmethod);
""")

# CDR bruto - 3 primeiros de CADA cliente = servico CONTRATADO (controle limpo)
# mapeamento de contrato: 001->DATA, 002->VOICE, 003->SMS
rows = []
cdr_id = 1
contratado = {'5511999000001':'DATA','5511999000002':'VOICE','5511999000003':'SMS'}
for msisdn, svc in contratado.items():
    for _ in range(3):
        rows.append((cdr_id, msisdn, svc,
                     '2026-07-01 12:00:00', '2026-07-01 12:05:00',
                     random.randint(10,300), random.randint(1000,90000),
                     random.randint(50,4000), svc))
        cdr_id += 1
# CASO DE RISCO 1: servico NAO contratado (cobrou VOICE p/ quem so tem DATA)
rows.append((cdr_id, '5511999000001', 'VOICE',
             '2026-07-02 09:00:00', '2026-07-02 09:03:00',
             180, 50000, 2500, 'VOICE')); cdr_id += 1
# CASO DE RISCO 2: tarifa fora do catalogo (R$ 80,00 num servico que max e R$ 50,00)
rows.append((cdr_id, '5511999000002', 'DATA',
             '2026-07-02 10:00:00', '2026-07-02 10:08:00',
             480, 120000, 8000, 'DATA')); cdr_id += 1

# formata como literais SQL seguros
def sql_lit(v):
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    return str(v)

vals = ", ".join("(" + ", ".join(sql_lit(x) for x in r) + ")" for r in rows)
con.execute(f"""
CREATE OR REPLACE TABLE bronze.raw_cdr AS
SELECT * FROM (VALUES {vals}) AS t(cdr_id, msisdn, service_code, start_ts, end_ts,
                              duration_s, bytes, amount_charged_cents, record_type);
""")

print("Bronze carregado. CDRs:", len(rows))
con.close()
