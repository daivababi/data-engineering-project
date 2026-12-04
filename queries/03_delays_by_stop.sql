-- Business Question 3:
-- Which bus stops have the highest proportion of delays?

SELECT
    stop_name,
    SUM(total_arrivals) AS total_arrivals,
    ROUND(
        100.0 * SUM(total_arrivals - on_time_arrivals) / SUM(total_arrivals),
        2
    ) AS delay_percentage
FROM gold.stop_arrival_stats
GROUP BY stop_name
HAVING SUM(total_arrivals) > 20
ORDER BY delay_percentage DESC
LIMIT 20;
