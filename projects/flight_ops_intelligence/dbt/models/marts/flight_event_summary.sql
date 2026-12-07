{{ config(tags=["onprem", "flight-operations"]) }}

select
    date_trunc('hour', cast(event_time as timestamp)) as event_hour,
    count(*) as event_count,
    count(distinct icao24) as distinct_aircraft,
    round(avg(altitude_ft), 2) as average_altitude_ft
from read_json_auto(
    's3://{{ env_var("MINIO_BUCKET", "flight-lakehouse") }}/silver/flight_events/*.json'
)
group by 1
