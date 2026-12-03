with source as (

    select * from {{ source('lct_raw', 'daily_shipment_facts') }}

),

cleaned as (

    select
        cast(shipment_id as {{ dbt.type_string() }}) as shipment_id,
        cast(fact_date as date) as fact_date,
        cast(carrier_id as {{ dbt.type_string() }}) as carrier_id,
        cast(origin_port_id as {{ dbt.type_string() }}) as origin_port_id,
        cast(origin as {{ dbt.type_string() }}) as origin_port_name,
        cast(destination as {{ dbt.type_string() }}) as destination_city,
        cast(lane as {{ dbt.type_string() }}) as lane,
        cast(pickup_time as {{ dbt.type_timestamp() }}) as scheduled_pickup_at,
        cast(promised_date as {{ dbt.type_timestamp() }}) as promised_at,
        cast(picked_up_at as {{ dbt.type_timestamp() }}) as picked_up_at,
        cast(at_port_at as {{ dbt.type_timestamp() }}) as at_port_at,
        cast(customs_at as {{ dbt.type_timestamp() }}) as customs_at,
        cast(out_for_delivery_at as {{ dbt.type_timestamp() }}) as out_for_delivery_at,
        cast(delivered_at as {{ dbt.type_timestamp() }}) as delivered_at,
        cast(current_status as {{ dbt.type_string() }}) as current_status,
        cast(is_delivered as integer) as is_delivered

    from source

)

select * from cleaned
