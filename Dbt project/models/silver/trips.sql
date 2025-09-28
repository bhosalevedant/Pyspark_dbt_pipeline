{{
    config(
        materialized= 'incremental',
        unique_key= 'trip_id'
    )
}}

{% set cols = ['trip_id','driver_id','customer_id','vehicle_id','trip_start_time','trip_end_time','distance_km','last_updated_timestamp'] %}

{% if is_incremental() %}
with max_checkpoint as (
    select coalesce(max(last_updated_timestamp), cast('1900-01-01' as timestamp)) as max_ts
    from {{ this }}
)
{% endif %}

select
    {% for col in cols %}
        {{ col }}{% if not loop.last %},{% endif %}
    {% endfor %}
from {{ source("source_bronze","trips") }} s
{% if is_incremental() %}
cross join max_checkpoint m
where s.last_updated_timestamp >= m.max_ts
{% endif %}
