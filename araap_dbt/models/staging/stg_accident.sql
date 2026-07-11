with source as (select * from {{ source('landing', 'accident')}}),

renamed as (
        select accident_no, cast(accident_date as date) as accident_date, accident_time,
                accident_type, accident_type_desc, day_of_week, day_week_desc, dca_code, dca_desc,
                light_condition,
                case light_condition
                    when '1' then 'Day'
                    when '2' then 'Dusk/Dawn'
                    when '3' then 'Dark - street lights on'
                    when '4' then 'Dark - street lights off'
                    when '5' then 'Dark - no street lights'
                    when '6' then 'Dark - lights unknown'
                    else 'Unknown'
                end as light_condition_desc,
                cast(node_id as integer) as node_id,
                cast(no_of_vehicles as integer) as no_of_vehicles,
                cast(no_persons_killed as integer) as no_persons_killed,
                cast(no_persons_inj_2 as integer) as no_persons_inj_2,
                cast(no_persons_inj_3 as integer) as no_persons_inj_3,
                cast(no_persons_not_inj as integer) as no_persons_not_inj,
                cast(no_persons as integer) as no_persons, police_attend, road_geometry,
                road_geometry_desc, cast(severity as integer) as severity, speed_zone,
                case when rma is null or rma = 'NaN' then 'Unknown' else rma end as rma
        from source)

select * from renamed
