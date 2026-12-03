with port_events as (

    select
        port_exit_month,
        origin_port_id,
        origin_port_name,
        port_dwell_hours
    from {{ ref('int_shipment_milestones') }}
    where port_dwell_hours is not null
      and port_exit_month is not null

)

select
    port_exit_month as port_month,
    origin_port_id,
    origin_port_name,
    count(*) as shipments_cleared_port,
    cast(round(avg(port_dwell_hours), 2) as decimal(10, 2)) as avg_port_dwell_hours,
    cast(round(min(port_dwell_hours), 2) as decimal(10, 2)) as min_port_dwell_hours,
    cast(round(max(port_dwell_hours), 2) as decimal(10, 2)) as max_port_dwell_hours
from port_events
group by
    port_exit_month,
    origin_port_id,
    origin_port_name
