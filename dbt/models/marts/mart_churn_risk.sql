{{ config(materialized='table') }}

/*
  MART_CHURN_RISK - sinal de churn alimentado por uso + risco de cobranca.
  Cliente com cobranca indevida recorrente tende a cancelar (ver Procon/Anatel).
*/

with risco as (
    select * from {{ ref('mart_risco_cobranca') }}
),

cli as (
    select
        customerid,
        churn,
        tenure_months,
        contract,
        monthlycharges,
        paymentmethod
    from {{ source('bronze', 'dim_customer') }}
)

select
    r.msisdn,
    c.customerid,
    c.churn,
    c.tenure_months,
    c.contract,
    r.cdrs_uncontracted,
    r.cdrs_unknown_tariff,
    r.value_at_risk_brl,
    case
        when r.value_at_risk_brl > 0 and c.tenure_months < 12 then 'ALTO'
        when r.value_at_risk_brl > 0 then 'MEDIO'
        else 'BAIXO'
    end as churn_risk_level
from risco r
left join cli c on r.msisdn = c.customerid
