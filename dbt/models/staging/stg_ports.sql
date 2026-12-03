with source as (

    select * from {{ source('lct_raw', 'ports') }}

),

renamed as (

    select
        cast(port_id as {{ dbt.type_string() }}) as port_id,
        cast(name as {{ dbt.type_string() }}) as port_name,
        cast(country as {{ dbt.type_string() }}) as country_code,
        cast(lat as {{ dbt.type_float() }}) as port_lat,
        cast(lon as {{ dbt.type_float() }}) as port_lon

    from source

)

select * from renamed
