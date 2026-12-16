-- 2025-06 UTC: L1=27.50, L2=8.25; total=35.75.
SET SESSION time_zone = '+00:00';
SELECT lab_code, SUM(amount) AS total_amount
FROM fixture_observations.sample_record
WHERE measured_at >= '2025-06-01' AND measured_at < '2025-07-01'
GROUP BY lab_code
ORDER BY lab_code;
