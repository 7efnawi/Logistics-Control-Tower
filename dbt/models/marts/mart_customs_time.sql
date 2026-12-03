with customs_events as (

    select
        customs_exit_month,
        origin_port_id,
        origin_port_name,
        customs_hours
    from {{ ref('int_shipment_milestones') }}
    where customs_hours is not null
      and customs_exit_month is not null

)

select
    customs_exit_month as customs_month,
    origin_port_id,
    origin_port_name,
    count(*) as shipments_cleared_customs,
    cast(round(avg(customs_hours), 2) as decimal(10, 2)) as avg_customs_hours,
    cast(round(min(customs_hours), 2) as decimal(10, 2)) as min_customs_hours,
    cast(round(max(customs_hours), 2) as decimal(10, 2)) as max_customs_hours
from customs_events
group by
    customs_exit_month,
    origin_port_id,
    origin_port_name
