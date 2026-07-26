"""
Flink job - Validacao de CDR em near real-time (antes do billing consolidar).
Le cdr.raw do Kafka, aplica regras stateful (contrato vigente, tarifa no catalogo,
nulos/COALESCE) e escreve o veredito em cdr.validated. Se risco, emite em billing.cmd
o comando de BLOQUEAR a emissao da fatura (Reverse ETL).
Ambiente: Databricks / Confluent / Flink on K8s. Codigo PyFlink (portavel p/ Scala).
"""
from pyflink.datastream import StreamExecutionEnvironment, CheckpointingMode
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaSink, KafkaOffsets
from pyflink.datastream.formats.json import JsonRowDeserializationSchema, JsonRowSerializationSchema
from pyflink.common import Row, WatermarkStrategy
from pyflink.common.typeinfo import Types
from pyflink.datastream.state import ValueStateDescriptor, StateTtlConfig
from datetime import timedelta

env = StreamExecutionEnvironment.get_execution_environment()
env.enable_checkpointing(30000, CheckpointingMode.EXACTLY_ONCE)
env.get_checkpoint_config().set_min_pause_between_checkpoints(10000)

# ---- Source: cdr.raw ----
src_schema = JsonRowDeserializationSchema.builder() \
    .type_info(Types.ROW_NAMED(
        ["cdr_id","msisdn","service_code","start_ts","amount_cents","record_type"],
        [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING(),
         Types.INT(), Types.STRING()])).build()

source = KafkaSource.builder() \
    .set_bootstrap_servers("kafka:9092") \
    .set_topics("cdr.raw") \
    .set_group_id("cdr-validator") \
    .set_starting_offsets(KafkaOffsets.latest()) \
    .set_value_only_deserialization_schema(src_schema) \
    .build()

ds = env.from_source(source, WatermarkStrategy.no_watermarks(), "cdr.raw")

# ---- Tabelas de referencia (BCDR/SCD2) carregadas como broadcast state ----
# Em produção: lidas de Delta/Snowflake via lookup cache. Aqui, map estatico p/ ilustrar.
CONTRACTS = {
    "5511999000001": {"svc": "DATA", "start": "2024-01-01"},
    "5511999000002": {"svc": "VOICE", "start": "2024-03-15"},
}
TARIF = {"DATA": (0, 5000), "VOICE": (0, 3000), "SMS": (0, 500)}

def validate(cdr):
    msisdn = cdr.msisdn or ""           # tratamento de nulo (IS NULL)
    if not msisdn:
        return cdr_view(cdr, "BLOQUEAR", "MSISDN_NULO")   # COALESCE: nunca fatura sem PK
    c = CONTRACTS.get(msisdn)
    uncontracted = (c is None) or (c["svc"] != cdr.service_code)
    lo, hi = TARIF.get(cdr.service_code, (0, 0))
    unknown_tariff = not (lo <= cdr.amount_cents <= hi)
    if uncontracted or unknown_tariff:
        reason = "SERVICO_NAO_CONTRATADO" if uncontracted else "TARIFA_FORA_CATALOGO"
        return cdr_view(cdr, "BLOQUEAR", reason)
    return cdr_view(cdr, "OK", "NENHUM")

def cdr_view(cdr, decision, reason):
    return Row(cdr.cdr_id, cdr.msisdn, cdr.service_code, cdr.amount_cents,
               decision, reason)

out_type = Types.ROW_NAMED(
    ["cdr_id","msisdn","service_code","amount_cents","decision","reason"],
    [Types.STRING(), Types.STRING(), Types.STRING(), Types.INT(), Types.STRING(), Types.STRING()])

validated = ds.map(validate, output_type=out_type)

# ---- Sink: cdr.validated (Diamond/Delta) ----
sink_schema = JsonRowSerializationSchema.builder().with_type_info(out_type).build()
sink = KafkaSink.builder() \
    .set_bootstrap_servers("kafka:9092") \
    .set_record_serializer(sink_schema) \
    .set_topic("cdr.validated") \
    .build()
validated.sink_to(sink)

# ---- Ação corretiva: billing.cmd (barrar emissão) ----
block = validated.filter(lambda r: r.decision == "BLOQUEAR")
block_sink = KafkaSink.builder() \
    .set_bootstrap_servers("kafka:9092") \
    .set_record_serializer(sink_schema) \
    .set_topic("billing.cmd") \
    .build()
block.sink_to(block_sink)

env.execute("cdr-revenue-assurance")
