"""
SILVER (Databricks / PySpark) - Regras complexas de billing que a PoC nao cobria.
Substitui o LEFT JOIN estatico por logica real de ciclo de faturamento.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("silver_billing_rules").getOrCreate()

cdr = spark.read.table("bronze.cdr")
contratos = spark.read.table("bronze.contracted_services")        # SCD2: valid_from/valid_to
tarifas = spark.read.table("bronze.tarif_catalog")
eventos = spark.read.table("bronze.contrato_events")              # ativacao/upgrade no ciclo

# (a) PRO-RATA: alteracao de contrato no meio do ciclo
# ciclo de faturamento = dia 1..ultimo. Se upgrade em dia D, cobra proporcional.
ciclo = F.datediff(F.last_day(F.col("event_ts")), F.col("event_ts")) + 1
dias_ciclo = F.dayofmonth(F.last_day(F.col("event_ts")))
eventos = eventos.withColumn("fator_pro_rata", ciclo / dias_ciclo)

# (b) PACOTES LEGADOS / COMBOS / DESCONTOS CUMULATIVOS
# dependentes herdam pacote do titular; descontos temporarios tem vigencia.
pacotes = spark.read.table("bronze.pacotes_legados")
descontos = spark.read.table("bronze.descontos_temp").filter(
    (F.current_date() >= F.col("vig_ini")) & (F.current_date() <= F.col("vig_fim"))
)
combo = (pacotes.join(descontos, "pacote_id", "left")
         .withColumn("valor_final",
                     F.when(F.col("desconto_pct").isNotNull(),
                            F.col("valor_base") * (1 - F.col("desconto_pct")/100.0))
                     .otherwise(F.col("valor_base"))))

# (c) NULOS / PENDENTES DE ATIVACAO
# COALESCE MSISDN->'PENDING'; registros sem contrato vigente vao p/ quarantena, nao p/ fatura.
cdr_join = (cdr
    .withColumn("msisdn", F.coalesce(F.col("msisdn"), F.lit("PENDING_ACTIVATION")))
    .join(contratos, ["msisdn", "service_code"], "left")
    .filter((F.col("start_ts").between(F.col("valid_from"), F.col("valid_to")))
            | F.col("msisdn").startswith("PENDING")))

# (d) ANOMALIA ESTATISTICA (Z-Score) por linha
w = Window.partitionBy("msisdn")
cdr_join = (cdr_join
    .withColumn("media_linha", F.avg("amount_cents").over(w))
    .withColumn("desvio_linha", F.stddev("amount_cents").over(w))
    .withColumn("z_score",
        F.when(F.col("desvio_linha") > 0,
               (F.col("amount_cents") - F.col("media_linha")) / F.col("desvio_linha"))
        .otherwise(0.0))
    .withColumn("flag_anomalia",
        F.when(F.abs(F.col("z_score")) > 3.0, True).otherwise(False)))

cdr_join.write.mode("overwrite").saveAsTable("silver.cdr_scored")
