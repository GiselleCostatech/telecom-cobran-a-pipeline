# Arquitetura Enterprise — Orquestrador de Governanca, Auditabilidade de Receita e Anti-Billing

Evolucao da PoC (DuckDB local) para arquitetura de producao para operadora do porte da TIM
(bilhoes de CDR/dia, regras de billing legadas, auditabilidade regulatoria Anatel).

## 1. Por que sair do DuckDB
A PoC provou o conceito (CDR -> LEFT JOIN contrato/tarifa -> BLOQUEAR_FATURAMENTO). Mas nao escala:
- DuckDB e single-node; TIM processa bilhoes de CDR/dia.
- LEFT JOIN estatico nao cobre pro-rata, combos, descontos, nulos de ativacao.
- Nada acontece depois do mart: a fatura indevida ainda sai.

## 2. Arquitetura (6 camadas)
1. FONTES: Rede (PGW/SMF/AMF), CRM/Provisioning, Tarifador legado (mainframe), Billing (Amdocs/Netcracker), Eventos (webhooks).
2. KAFKA: topicos cdr.raw / contrato.events / tarifa.events / billing.cmd. Particionado por MSISDN (ordering), Schema Registry (Avro), retencao p/ replay.
3. STREAM (Flink/Spark Streaming): valida o CDR NO MOMENTO da geracao, antes do billing consolidar. Stateful: mantem estado de contrato vigente por MSISDN.
4. LAKEHOUSE (Delta Lake / Databricks ou Snowflake): BRONZE (append-only, SCD2) -> SILVER (regras complexas em PySpark) -> GOLD (marts de risco + churn).
5. GOVERNANCA: Great Expectations/Deequ (quality gates por topico), assertions versionadas, catalogo de metadados com linhagem CDR->Fatura.
6. ACAO CORRETIVA: Reverse ETL barrando a fatura no Billing + RCA Engine + abertura automatica de ticket + dashboard RA/Compliance.

## 3. Casos de borda modelados (SILVER, PySpark)
- (a) PRO-RATA: fator = dias_restantes / dias_ciclo quando ha upgrade no meio do ciclo.
- (b) PACOTES LEGADOS / COMBOS / DESCONTOS: dependentes herdam titular; descontos temporais tem vigencia (vig_ini/vig_fim).
- (c) NULOS / PENDENTES: COALESCE MSISDN -> 'PENDING_ACTIVATION'; registro sem contrato vigente vai a quarantena (nao p/ fatura).
- (d) ANOMALIA (Z-Score): particao por MSISDN, z = (valor - media)/desvio; |z|>3 => flag_anomalia.

## 4. Fechamento do ciclo (GOLD -> acao)
- Reverse ETL: payload BLOCK_INVOICE_LINE para a API do Billing (Amdocs/Netcracker) -> fatura nao emite a linha indevida.
- RCA Engine: classifica causa raiz em PROVISIONING_PENDENTE / CRM_DESSINCRONIZADO / TARIFADOR_LEGADO / REDE_CDR_DIVERGENTE.
- Ticket automatico: abre chamado na equipe de IT/Provisioning via API (Jira/ServiceNow) com o resumo da causa.

## 5. Auditabilidade (defesa p/ Anatel)
Cada CDR tem linhagem imutavel do gerador (antena) ate a fatura. Logs de qualidade e decisoees ficam em store append-only (nao sobrescreve) — e a base de devolucao em dobro da Anatel (MCom 2026) e atendida automaticamente quando o risco e confirmado.

## 6. Resultado de negocio
- Cobranca indevida barrada ANTES da emissao (ao contrario do caso TIM 2026: R$ 60 mi/5 anos pos-facto).
- Escala: bilhoes de CDR/dia em Delta + Flink.
- Menos queixas (Anatel tem 900 mil so de cobranca indevida) => menos custo de ouvidoria e risco regulatório.

## Fontes do caso (mesmas da PoC)
- Convergencia Digital — TIM R$ 60 mi indevido 4G: https://convergenciadigital.com.br/telecom/anatel-perdoa-cobranca-indevida-da-tim-que-gerou-receitas-de-r-60-milhoes-no-4g/
- O Globo — 900 mil queixas cobranca indevida Anatel: https://oglobo.globo.com/economia/defesa-do-consumidor/anatel-tem-mais-de-900-mil-queixas-por-cobranca-indevida-em-servicos-de-telecomunicacoes-22172787
- Teletime — reclamações +6,91% 2025: https://teletime.com.br/19/03/2026/reclamacoes-anatel-2025/
- Anatel — devolucao em dobro: https://www.gov.br/mcom/pt-br/noticias/anatel-divulga-informacoes-relativas-a-base-de-dados-do-controle-das-devolucoes-de-cobranca-indevida-aos-consumidores-1
