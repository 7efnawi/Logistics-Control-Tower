with delivered as (

    select
        delivery_month,
        is_on_time,
        delay_hours
    from {{ ref('int_shipment_milestones') }}
    where is_delivered = 1
      and delivery_month is not null
      and is_on_time is not null

)

select
    delivery_month,
    count(*) as delivered_shipments,
    sum(is_on_time) as on_time_shipments,
    sum(case when is_on_time = 0 then 1 else 0 end) as late_shipments,
    cast(
        round(sum(is_on_time) * 100.0 / nullif(count(*), 0), 2)
        as decimal(5, 2)
    ) as on_time_delivery_pct,
    cast(
        round(avg(case when is_on_time = 0 then delay_hours else null end), 2)
        as decimal(10, 2)
    ) as avg_delay_hours_when_late
from delivered
group by delivery_month
