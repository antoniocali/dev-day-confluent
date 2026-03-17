-- =============================================================================
-- 02_healthy_readings_table.sql
--
-- Create a table that filters out unhealthy sensor readings.
-- Only healthy=TRUE messages are considered for anomaly detection to avoid
-- noise from known-bad sensor states polluting the ARIMA model.
-- =============================================================================

CREATE TABLE IF NOT EXISTS healthy_temperature_readings
    DISTRIBUTED INTO 1 BUCKETS
AS
SELECT
    sensor_id,
    temperature,
    event_time
FROM temperature_sensors
WHERE healthy = TRUE;


ALTER TABLE `default`.`cluster_0`.`healthy_temperature_readings` MODIFY (
        WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
);