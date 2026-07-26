"""
GOLD - mart_risco_cobranca (Delta/Snowflake) + ACAO CORRETIVA (Reverse ETL + RCA + Ticket).
Modela o fechamento do ciclo: nao so aponta risco, age.
"""
from pyspark.sql import functions as F

# ---- GOLD: valor em risco por MSISDN ----
silver = spark.read.table("silver.cdr_scored")

gold = (silver
    .groupBy("msisdn")
    .agg(
        F.count("*").alias("total_cdrs"),
        F.sum(F.when(F.col("decision") == "BLOQUEAR", 1).otherwise(0)).alias("cdrs_risco"),
        F.sum(F.when(F.col("flag_anomalia"), 1).otherwise(0)).alias("cdrs_anomalia"),
        F.sum(F.when(F.col("decision") == "BLOQUEAR", F.col("amount_cents")).otherwise(0)
              ).alias("value_at_risk_cents"),
        F.max(F.col("z_score")).alias("z_max")
    )
    .withColumn("value_at_risk_brl", F.col("value_at_risk_cents")/100.0)
    .withColumn("decision",
        F.when(F.col("value_at_risk_cents") > 0, "BLOQUEAR_FATURAMENTO").otherwise("OK")))

gold.write.mode("merge").option("mergeSchema","true").saveAsTable("marts.mart_risco_cobranca")

# ---- ACAO CORRETIVA 1: Reverse ETL -> barrar fatura no Billing (Amdocs/Netcracker) ----
# Gera payload de webhook/API para o sistema de billing nao emitir a linha.
block_payload = (gold.filter(F.col("decision") == "BLOQUEAR_FATURAMENTO")
    .select(
        F.lit("BLOCK_INVOICE_LINE").alias("action"),
        F.col("msisdn"),
        F.col("value_at_risk_brl").cast("string").alias("amount_blocked_brl"),
        F.current_timestamp().alias("ts")
    ))

# Em produção: reverse ETL (ex: Census/Hightouch) ou POST direto na API do Amdocs.
block_payload.write.mode("append").format("delta").saveAsTable("actions.billing_block_cmd")

# ---- ACAO CORRETIVA 2: RCA Engine (causa raiz) ----
# Mapeia de onde veio o erro: rede (antena), CRM dessinc (contrato) ou tarifador legado.
rca = (silver.filter(F.col("decision") == "BLOQUEAR")
    .withColumn("root_cause",
        F.when(F.col("msisdn").startswith("PENDING"), "PROVISIONING_PENDENTE")
        .when(F.col("reason") == "SERVICO_NAO_CONTRATADO", "CRM_DESSINCRONIZADO")
        .when(F.col("reason") == "TARIFA_FORA_CATALOGO", "TARIFADOR_LEGADO")
        .otherwise("REDE_CDR_DIVERGENTE"))
    .groupBy("root_cause").count())

# ---- ACAO CORRETIVA 3: Ticket automatico (API IT/Provisioning) ----
# Abre chamado via API (ex: Jira/ServiceNow) para a equipe corrigir a causa raiz.
ticket = (rca.select(
        F.lit("OPEN").alias("status"),
        F.col("root_cause"),
        F.concat(F.lit("RA: "), F.col("root_cause"), F.lit(" - "), F.col("count").cast("string"), F.lit(" CDRs em risco"))
    ).alias("summary"))
ticket.write.mode("append").saveAsTable("actions.rca_tickets")
# Em produção: ticket.write...toJdbc(url_jira_api) ou chamada REST no DAG Airflow.
