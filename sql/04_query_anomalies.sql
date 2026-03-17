-- =============================================================================
-- 04_query_anomalies.sql
--
-- Ad-hoc SELECT to inspect detected anomalies from the sink table.
-- Run this after 03_anomaly_detection.sql has been executing for a while.
-- Returns only rows where an anomaly was flagged.
-- =============================================================================

SELECT
    sensor_id,
    window_start,
    window_end,
    avg_temperature,
    anomaly.actual_value    AS actual_value,
    anomaly.forecast_value  AS forecast_value,
    anomaly.lower_bound     AS lower_bound,
    anomaly.upper_bound     AS upper_bound,
    anomaly.is_anomaly      AS is_anomaly,
    anomaly.rmse            AS rmse,
    anomaly.aic             AS aic
FROM temperature_anomalies
WHERE anomaly.is_anomaly = TRUE;
