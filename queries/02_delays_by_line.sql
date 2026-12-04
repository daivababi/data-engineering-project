-- Business Question 2:
-- Which bus lines have the highest proportion of delays?

SELECT
    line_no,
    SUM(total_arrivals) AS total_arrivals,
    ROUND(
        100.0 * SUM(total_arrivals - on_time_arrivals) / SUM(total_arrivals),
        2
    ) AS delay_percentage
FROM gold.stop_arrival_stats
GROUP BY line_no
HAVING SUM(total_arrivals) > 10
ORDER BY delay_percentage DESC;
