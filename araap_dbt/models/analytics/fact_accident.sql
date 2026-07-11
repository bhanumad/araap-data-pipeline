-- depends_on: {{ ref('stg_accident') }}
-- depends_on: {{ ref('stg_location') }}
-- depends_on: {{ ref('stg_surface') }}
-- depends_on: {{ ref('stg_victorian') }}

{{ config(materialized='table', schema='analytics') }}
with accidents as (select * from {{ ref('stg_accident') }}),
locations as (select * from {{ ref('stg_location') }}),
surfaces as (select * from {{ ref('stg_surface') }}),
victorian as (select * from {{ ref('stg_victorian') }}),
joined as (
    select
        a.accident_no, a.accident_date, a.accident_time, a.accident_type_desc, a.day_week_desc,
        a.light_condition, a.light_condition_desc, a.road_geometry_desc, a.severity, a.speed_zone, a.no_of_vehicles,
        a.no_persons, a.no_persons_killed, a.rma, l.road_name,
        l.road_type, s.surface_cond_desc,v.latitude, v.longitude, v.lga_name, v.dtp_region
    from accidents a
    left join locations l on a.accident_no = l.accident_no
    left join surfaces  s on a.accident_no = s.accident_no
    left join victorian v on a.accident_no = v.accident_no
)
select * from joined
