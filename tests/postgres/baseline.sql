-- 2025-06 UTC: 北坡=30, 谷地=7; total=37.
SELECT site_name,SUM(visitors) AS total_visitors
FROM conservation.reservation
WHERE event_day >= DATE '2025-06-01' AND event_day < DATE '2025-07-01'
GROUP BY site_name
ORDER BY site_name;
