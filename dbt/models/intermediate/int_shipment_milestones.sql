with facts as (

    select * from {{ ref('stg_daily_shipment_facts') }}

),

carriers as (

    select * from {{ ref('stg_carriers') }}

),

ports as (

    select * from {{ ref('stg_ports') }}

),

enriched as (

    select
        f.shipment_id,
        f.fact_date,
        f.carrier_id,
        c.carrier_name,
        f.origin_port_id,
        coalesce(p.port_name, f.origin_port_name) as origin_port_name,
        f.destination_city,
        f.lane,
        f.current_status,
        f.is_delivered,

        f.scheduled_pickup_at,
        f.promised_at,
        f.picked_up_at,
        f.at_port_at,
        f.customs_at,
        f.out_for_delivery_at,
        f.delivered_at,

        {{ month_start('f.scheduled_pickup_at') }} as pickup_month,
        case
            when f.delivered_at is not null then {{ month_start('f.delivered_at') }}
            else null
        end as delivery_month,
        case
            when f.customs_at is not null then {{ month_start('f.customs_at') }}
            else null
        end as port_exit_month,
        case
            when f.out_for_delivery_at is not null then {{ month_start('f.out_for_delivery_at') }}
            else null
        end as customs_exit_month,

        case
            when f.at_port_at is not null
             and f.customs_at is not null
             and f.customs_at >= f.at_port_at
                then {{ hours_between('f.at_port_at', 'f.customs_at') }}
            else null
        end as port_dwell_hours,

        case
            when f.customs_at is not null
             and f.out_for_delivery_at is not null
             and f.out_for_delivery_at >= f.customs_at
                then {{ hours_between('f.customs_at', 'f.out_for_delivery_at') }}
            else null
        end as customs_hours,

        case
            when f.picked_up_at is not null
             and f.delivered_at is not null
             and f.delivered_at >= f.picked_up_at
                then {{ hours_between('f.picked_up_at', 'f.delivered_at') }}
            else null
        end as total_transit_hours,

        case
            when f.is_delivered = 1
             and f.delivered_at is not null
             and f.promised_at is not null
                then case when f.delivered_at <= f.promised_at then 1 else 0 end
            else null
        end as is_on_time,

        case
            when f.is_delivered = 1
             and f.delivered_at is not null
             and f.promised_at is not null
                then case
                    when f.delivered_at > f.promised_at
                        then {{ hours_between('f.promised_at', 'f.delivered_at') }}
                    else 0.0
                end
            else null
        end as delay_hours

    from facts as f
    left join carriers as c
        on f.carrier_id = c.carrier_id
    left join ports as p
        on f.origin_port_id = p.port_id

)

select * from enriched
