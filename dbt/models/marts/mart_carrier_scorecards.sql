with milestones as (

    select
        pickup_month,
        carrier_id,
        carrier_name,
        lane,
        is_delivered,
        is_on_time,
        port_dwell_hours,
        customs_hours,
        total_transit_hours
    from {{ ref('int_shipment_milestones') }}
    where pickup_month is not null

)

select
    pickup_month as scorecard_month,
    carrier_id,
    carrier_name,
    lane,
    count(*) as total_shipments,
    sum(is_delivered) as delivered_shipments,
    sum(coalesce(is_on_time, 0)) as on_time_shipments,
    cast(
        round(
            sum(coalesce(is_on_time, 0)) * 100.0 / nullif(sum(is_delivered), 0),
            2
        ) as decimal(5, 2)
    ) as on_time_delivery_pct,
    cast(round(avg(port_dwell_hours), 2) as decimal(10, 2)) as avg_port_dwell_hours,
    cast(round(avg(customs_hours), 2) as decimal(10, 2)) as avg_customs_hours,
    cast(round(avg(total_transit_hours), 2) as decimal(10, 2)) as avg_transit_hours
from milestones
group by
    pickup_month,
    carrier_id,
    carrier_name,
    lane
