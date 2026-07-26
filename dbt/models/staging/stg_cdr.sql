{{ config(materialized='view') }}

/*
  STG_CDR - Bronze vira Silver.
  Aqui aplicamos a "regra de ouro" que faltou no caso TIM:
  o CDR sozinho NAO prove que o cliente contratou o serviço.
  Cruzamos com a base de contratos antes de qualquer rating.
*/

with cdr as (
    select
        cdr_id,
        msisdn,
        -- normaliza pra texto (MSISDN pode vir como int em dumps reais)
        cast(msisdn as varchar) as msisdn_txt,
        service_code,
        start_ts,
        end_ts,
        duration_s,
        bytes,
        amount_charged_cents,
        record_type
    from {{ source('bronze', 'raw_cdr') }}
),

contracts as (
    select
        msisdn,
        service_code,
        contract_start,
        contract_end
    from {{ source('bronze', 'contracted_services') }}
)

select
    c.cdr_id,
    c.msisdn_txt as msisdn,
    c.service_code,
    c.start_ts,
    c.end_ts,
    c.duration_s,
    c.bytes,
    c.amount_charged_cents,
    c.record_type,
    -- FLAG DE RISCO: serviço cobrado sem contrato vigente
    case
        when k.msisdn is null then true
        else false
    end as risk_uncontracted_service,
    -- FLAG DE RISCO: tarifa fora do catálogo vigente
    case
        when t.service_code is null then true
        else false
    end as risk_unknown_tariff
from cdr c
left join contracts k
    on c.msisdn_txt = k.msisdn
   and c.service_code = k.contracted_service
   and c.start_ts::date between k.contract_start and coalesce(k.contract_end, current_date)
left join {{ source('bronze', 'tarif_catalog') }} t
    on c.service_code = t.service_code
   and c.amount_charged_cents between t.min_value_cents and t.max_value_cents
where c.record_type in ('DATA','VOICE','SMS','MMS')
