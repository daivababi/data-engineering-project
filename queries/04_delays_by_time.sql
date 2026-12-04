-- Business Question 4:
-- At what time of the day and day of the week are delays most frequent?

SELECT
    CASE EXTRACT(ISODOW FROM s.date)::integer
        WHEN 1 THEN 'Monday'
        WHEN 2 THEN 'Tuesday'
        WHEN 3 THEN 'Wednesday'
        WHEN 4 THEN 'Thursday'
        WHEN 5 THEN 'Friday'
        WHEN 6 THEN 'Saturday'
        WHEN 7 THEN 'Sunday'
    END AS day_of_week,
    s.hour_of_day AS scheduled_hour_of_day,
    SUM(s.total_arrivals) AS total_arrivals,
    ROUND(
        100.0 * SUM(s.total_arrivals - s.on_time_arrivals)
            / NULLIF(SUM(s.total_arrivals), 0),
        2
    ) AS delay_percentage
FROM gold.stop_arrival_stats s
GROUP BY EXTRACT(ISODOW FROM s.date), s.hour_of_day
ORDER BY delay_percentage DESC
LIMIT 20;
