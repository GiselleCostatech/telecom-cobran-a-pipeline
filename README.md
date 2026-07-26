# Pipeline de Risco de Cobrança Indevida em Telecom (BR)

Pipeline de dados que detecta, antes da fatura sair, cobrança de serviço não contratado ou com tarifa fora do catálogo. Construído em DuckDB + dbt + Airflow + Great Expectations.

## Por que esse projeto existe

Em março de 2026 a Anatel absolveu a TIM de multa por **cobrança indevida de R$ 60 milhões no 4G praticada por 5 anos** ([Convergência Digital](https://convergenciadigital.com.br/telecom/anatel-perdoa-cobranca-indevida-da-tim-que-gerou-receitas-de-r-60-milhoes-no-4g/)). O cenário do setor é pior: a Anatel acumulava **mais de 900 mil queixas por cobrança indevida** em telecom, boa parte por "fatura difícil de decifrar" ([O Globo](https://oglobo.globo.com/economia/defesa-do-consumidor/anatel-tem-mais-de-900-mil-queixas-por-cobranca-indevida-em-servicos-de-telecomunicacoes-22172787)). E as reclamações totais subiram 6,91% em 2025, com o pós-pago puxando a alta ([Teletime](https://teletime.com.br/19/03/2026/reclamacoes-anatel-2025/)).

Esse tipo de erro não é "SAC lento". É **dado de uso mal processado**: o CDR passa por parser → rating → fatura, e se ninguém valida se o serviço foi contratado ou se a tarifa está no catálogo, a cobrança sai errada em escala. Foi o que aconteceu na TIM.

O que resolve não é IA nem chatbot. É **governança de dados na camada de engenharia**: catalogar o CDR, cruzar com o contrato e o catálogo de tarifas, e bloquear a fatura quando o risco existe.

## Como esse pipeline resolve

```
CDR bruto (Bronze)
   │  great_expectations (gate: MSISDN nao nulo, valor >=0, duracao >=0)
   ▼
stg_cdr (Silver)  ── cruza CDR x contrato x tarif_catalog
   │  marca risk_uncontracted_service / risk_unknown_tariff
   ▼
mart_risco_cobranca (Gold)  ── soma value_at_risk, decide BLOQUEAR_FATURAMENTO
mart_churn_risk (Gold)      ── liga risco de cobranca ao sinal de churn
```

A diferença do caso TIM: aqui o CDR **não vira fatura sozinho**. Ele passa por um `LEFT JOIN` com a base de contratos e com o catálogo de tarifas. Se o serviço não foi contratado, ou a tarifa está fora da faixa, o registro recebe flag de risco e o mart decide `BLOQUEAR_FATURAMENTO`. Nada de R$ 60 mi por 5 anos sem ninguém ver.

## Como rodar

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python src/ingest.py        # gera o Bronze (dados sintéticos do cenário)
python tests/quality_cdr.py # valida antes de subir
cd dbt && dbt deps && dbt run && dbt test
```

O `dbt run` cria `mart_risco_cobranca` e `mart_churn_risk` no `telecom.duckdb`.
O Airflow (`dags/cobranca_pipeline_dag.py`) orquestra os mesmos passos em produção, com o quality check como gate.

## O que ele entrega (Gold)

- `mart_risco_cobranca`: por MSISDN, total de CDRs em risco, valor em risco (R$) e a decisão `BLOQUEAR_FATURAMENTO` / `OK`.
- `mart_churn_risk`: cruza o risco de cobrança com os atributos de churn (Telco Customer Churn, Kaggle) e classifica `ALTO` / `MEDIO` / `BAIXO`.

## Dados

Os dados são **sintéticos** (não há CDR aberto de operadora real por sigilo). Usei dois datasets públicos como proxy:
- CDR sintético com casos de risco injetados ([Telecom-CDR-Dataset, GitHub](https://github.com/jamesrawlins1000/Telecom-CDR-Dataset-)).
- Clientes/churn ([Telco Customer Churn, Kaggle](https://www.kaggle.com/datasets/blastchar/telco-customer-churn)).

O código é agnóstico à origem: em produção, `src/ingest.py` lê o parser real e `profiles.yml` aponta para Postgres/BigQuery.

## Resultado esperado no demo

O CDR de risco 1 (VOICE cobrado p/ quem só tem DATA) e o risco 2 (tarifa R$ 80 fora do teto) aparecem no mart com `decision = BLOQUEAR_FATURAMENTO` e `value_at_risk_brl > 0`. É exatamente o que a TIM não tinha visibilidade para pegar.

## Fontes

- Convergência Digital — Anatel perdoa cobrança indevida da TIM (R$ 60 mi, 4G, 5 anos): https://convergenciadigital.com.br/telecom/anatel-perdoa-cobranca-indevida-da-tim-que-gerou-receitas-de-r-60-milhoes-no-4g/
- O Globo — Anatel tem mais de 900 mil queixas por cobrança indevida: https://oglobo.globo.com/economia/defesa-do-consumidor/anatel-tem-mais-de-900-mil-queixas-por-cobranca-indevida-em-servicos-de-telecomunicacoes-22172787
- Teletime — Reclamações da Anatel sobem 6,91% em 2025 (pós-pago +14,8%): https://teletime.com.br/19/03/2026/reclamacoes-anatel-2025/
- Anatel — Base de controle de devoluções por cobrança indevida: https://www.gov.br/mcom/pt-br/noticias/anatel-divulga-informacoes-relativas-a-base-de-dados-do-controle-das-devolucoes-de-cobranca-indevida-aos-consumidores-1
- Kaggle — Telco Customer Churn: https://www.kaggle.com/datasets/blastchar/telco-customer-churn
- GitHub — Telecom-CDR-Dataset: https://github.com/jamesrawlins1000/Telecom-CDR-Dataset-
