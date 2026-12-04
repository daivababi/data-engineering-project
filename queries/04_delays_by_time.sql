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
    s.hour_of_day,
    s.line_no,
    s.stop_name,
    SUM(s.total_arrivals) AS total_arrivals,
    ROUND(
        SUM(s.total_arrivals * (100.0 - s.on_time_pct))
            / NULLIF(SUM(s.total_arrivals), 0),
        2
    ) AS delay_percentage
FROM gold.stop_arrival_stats s
GROUP BY
    CASE EXTRACT(ISODOW FROM s.date)::integer
        WHEN 1 THEN 'Monday'
        WHEN 2 THEN 'Tuesday'
        WHEN 3 THEN 'Wednesday'
        WHEN 4 THEN 'Thursday'
        WHEN 5 THEN 'Friday'
        WHEN 6 THEN 'Saturday'
        WHEN 7 THEN 'Sunday'
    END,
    s.hour_of_day,
    s.line_no,
    s.stop_name
HAVING SUM(s.total_arrivals) > 0
ORDER BY delay_percentage DESC
LIMIT 20;