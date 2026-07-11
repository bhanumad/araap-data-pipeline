with source as (
    select * from {{ source('landing', 'victorian_crash') }}
),
renamed as (
    select
        accident_no, cast(accident_date as date) as accident_date,
        accident_time, accident_type, day_of_week, light_condition,
        road_geometry, cast(severity as integer) as severity,
        speed_zone, coalesce(road_name, 'Unknown') as road_name,
        coalesce(road_type, 'Unknown') as road_type, lga_name,
        dtp_region, cast(latitude as float) as latitude, cast(longitude as float) as longitude,
        cast(total_persons as integer) as total_persons,
        cast(fatality as integer) as fatality,
        cast(seriousinjury as integer) as seriousinjury,
        cast(no_of_vehicles as integer) as no_of_vehicles, deg_urban_name,
        coalesce(rma, 'Unknown') as rma
    from source
)
select * from renamed
