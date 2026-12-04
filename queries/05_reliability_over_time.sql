-- Business Question 5:
-- How does the reliability of the service change over time?
-- Monthly trend with all three delay categories.

SELECT
    EXTRACT(YEAR  FROM date) AS year,
    EXTRACT(MONTH FROM date) AS month,
    SUM(total_arrivals) AS total_arrivals,
    ROUND(
        SUM(total_delay_minutes)::numeric / SUM(total_arrivals),
        2
    ) AS avg_delay_minutes,
    ROUND(
        100.0 * SUM(on_time_arrivals) / SUM(total_arrivals),
        2
    ) AS on_time_pct,
    ROUND(
        100.0 * SUM(moderate_delay_arrivals) / SUM(total_arrivals),
        2
    ) AS moderate_delay_pct,
    ROUND(
        100.0 * SUM(severe_delay_arrivals) / SUM(total_arrivals),
        2
    ) AS severe_delay_pct
FROM gold.stop_arrival_stats
GROUP BY EXTRACT(YEAR FROM date), EXTRACT(MONTH FROM date)
ORDER BY year, month;
