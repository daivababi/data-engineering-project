-- Business Question 1:
-- What percentage of arrivals to a stop are either on time (up to 1 min delay),
--  moderately delayed (2-5 min) or severely delayed (6+ min)?

WITH totals AS (
    SELECT
        SUM(total_arrivals) AS grand_total,
        SUM(on_time_arrivals) AS on_time_arrivals,
        SUM(moderate_delay_arrivals) AS moderate_delay_arrivals,
        SUM(severe_delay_arrivals) AS severe_delay_arrivals
    FROM gold.stop_arrival_stats
)
SELECT 'on_time' AS delay_severity,
       ROUND(100.0 * on_time_arrivals / grand_total, 2) AS percentage
FROM totals
UNION ALL
SELECT 'moderate',
       ROUND(100.0 * moderate_delay_arrivals / grand_total, 2)
FROM totals
UNION ALL
SELECT 'severe',
       ROUND(100.0 * severe_delay_arrivals / grand_total, 2)
FROM totals
ORDER BY percentage DESC;
