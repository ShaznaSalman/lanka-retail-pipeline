select
    city,
    weather_date,
    temp_max_c,
    temp_min_c,
    precipitation_mm,
    rain_hours,
    case
        when precipitation_mm is null then 'unknown'
        when precipitation_mm < 1 then 'dry'
        when precipitation_mm < 10 then 'light rain'
        when precipitation_mm < 30 then 'heavy rain'
        else 'very heavy rain'
    end                     as rain_band,
    source,
    fetched_at
from {{ source('bronze', 'weather_daily') }}
