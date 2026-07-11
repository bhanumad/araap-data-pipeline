with source as (
	select * from {{ source('landing', 'road_surface_cond') }}
),
deduplicated as (
	select
		accident_no, surface_cond, surface_cond_desc,
		cast(surface_cond_seq as integer) as surface_cond_seq
	from source where surface_cond_seq = '1')
select * from deduplicated
