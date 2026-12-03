-- Singular test: KPI percentages and duration metrics must stay within valid bounds.
select 'on_time_delivery' as source_mart, cast(delivery_month as {{ dbt.type_string() }}) as record_key
from {{ ref('mart_on_time_delivery') }}
where on_time_delivery_pct < 0
   or on_time_delivery_pct > 100
   or on_time_shipments > delivered_shipments

union all

select 'port_dwell_time' as source_mart, origin_port_id as record_key
from {{ ref('mart_port_dwell_time') }}
where avg_port_dwell_hours < 0
   or min_port_dwell_hours > max_port_dwell_hours

union all

select 'customs_time' as source_mart, origin_port_id as record_key
from {{ ref('mart_customs_time') }}
where avg_customs_hours < 0
   or min_customs_hours > max_customs_hours

union all

select 'carrier_scorecards' as source_mart, {{ dbt.concat(["carrier_id", "'|'", "lane"]) }} as record_key
from {{ ref('mart_carrier_scorecards') }}
where (on_time_delivery_pct is not null and (on_time_delivery_pct < 0 or on_time_delivery_pct > 100))
   or on_time_shipments > delivered_shipments
   or (avg_transit_hours is not null and avg_transit_hours < 0)
