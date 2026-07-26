{{ config(materialized='table') }}

/*
  MART_RISCO_COBRANCA - o "painel de conformidade" que a TIM nao tinha.
  Responde: "se eu faturar esse CDR hoje, estou cobrando algo indevido?"
  Soma o valor em risco e classifica o cliente.
*/

with cdr_risco as (
    select * from {{ ref('stg_cdr') }}
),

agg as (
    select
        msisdn,
        count(*) as total_cdrs,
        sum(case when risk_uncontracted_service then 1 else 0 end) as cdrs_uncontracted,
        sum(case when risk_unknown_tariff then 1 else 0 end) as cdrs_unknown_tariff,
        sum(amount_charged_cents) as total_charged_cents,
        sum(case when risk_uncontracted_service or risk_unknown_tariff
                 then amount_charged_cents else 0 end) as value_at_risk_cents
    from cdr_risco
    group by msisdn
)

select
    msisdn,
    total_cdrs,
    cdrs_uncontracted,
    cdrs_unknown_tariff,
    total_charged_cents / 100.0 as total_charged_brl,
    value_at_risk_cents / 100.0 as value_at_risk_brl,
    case
        when value_at_risk_cents > 0 then 'BLOQUEAR_FATURAMENTO'
        else 'OK'
    end as decision
from agg
