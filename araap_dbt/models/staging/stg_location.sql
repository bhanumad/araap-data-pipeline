with source as (
	select * from {{ source('landing', 'accident_location') }}

),
renamed as (
    select
        accident_no,
        cast(node_id as integer)          as node_id,
        road_route_1,
        coalesce(road_name, 'Unknown')    as road_name,
        coalesce(road_type, 'Unknown')    as road_type,
        road_name_int,
        road_type_int,
        direction_location
    from source
)
select * from renamed
