-- Q6: Resumen de rendimiento de los últimos 24h por pipeline
SELECT
    job_name,
    COUNT(*)                                                        AS num_batches,
    ROUND(AVG(duration_ms) / 1000.0, 1)                            AS avg_duration_s,
    ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_ms) / 1000.0, 1)
                                                                    AS p95_duration_s,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END)             AS failed_batches,
    ROUND(AVG(processing_lag_ms) / 1000.0, 1)                      AS avg_lag_s,
    SUM(rows_dropped:watermark::INTEGER)                            AS total_watermark_drops
FROM LINEAGE.LINEAGE_EVENTS
WHERE event_time >= DATEADD(hour, -24, CURRENT_TIMESTAMP())
GROUP BY job_name
ORDER BY avg_duration_s DESC;
