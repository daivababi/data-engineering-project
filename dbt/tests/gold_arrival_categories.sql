SELECT *
FROM {{ ref('stop_arrival_stats') }}
WHERE total_arrivals <= 0
   OR total_arrivals <> (
       on_time_arrivals
       + moderate_delay_arrivals
       + severe_delay_arrivals
   )