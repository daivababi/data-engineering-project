SELECT line_no, stop_id, date, hour_of_day
FROM {{ ref('stop_arrival_stats') }}
GROUP BY line_no, stop_id, date, hour_of_day
HAVING COUNT(*) > 1