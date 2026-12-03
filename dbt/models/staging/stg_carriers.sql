with source as (

    select * from {{ source('lct_raw', 'carriers') }}

),

renamed as (

    select
        cast(carrier_id as {{ dbt.type_string() }}) as carrier_id,
        cast(name as {{ dbt.type_string() }}) as carrier_name

    from source

)

select * from renamed
