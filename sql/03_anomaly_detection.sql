-- =============================================================================
-- 03_anomaly_detection.sql
--
-- Apply ML_DETECT_ANOMALIES on healthy temperature readings per sensor.
--
-- Strategy:
--   • Pre-aggregate with a 1-second tumbling window per sensor to produce
--     one row per (sensor_id, window) with a uniform event_time — required
--     for the OVER (ORDER BY ...) clause used by ML_DETECT_ANOMALIES.
--   • Filter healthy=TRUE upstream (via the view from step 02).
--   • Apply ML_DETECT_ANOMALIES with auto-ARIMA (no explicit p/d/q) and a
--     lowered minTrainingSize so anomalies can be flagged earlier in the
--     stream once enough history is available.
--
-- Output columns:
--   sensor_id        - which sensor
--   window_start     - tumbling window start timestamp
--   window_end       - tumbling window end timestamp
--   avg_temperature  - average temperature in that window
--   anomaly          - full ML_DETECT_ANOMALIES result row:
--       .actual_value    DOUBLE
--       .forecast_value  DOUBLE
--       .lower_bound     DOUBLE
--       .upper_bound     DOUBLE
--       .is_anomaly      BOOLEAN
--       .rmse            DOUBLE
--       .aic             DOUBLE
-- =============================================================================

CREATE TABLE IF NOT EXISTS temperature_anomalies
    DISTRIBUTED INTO 1 BUCKETS
AS
WITH windowed AS (
    SELECT
        sensor_id,
        window_start,
        window_end,
        window_time,
        AVG(temperature) AS avg_temperature
    FROM TUMBLE(
        TABLE healthy_temperature_readings,
        DESCRIPTOR(event_time),
        INTERVAL '1' SECOND
    )
    GROUP BY
        sensor_id,
        window_start,
        window_end,
        window_time
)
SELECT
    sensor_id,
    window_start,
    window_end,
    avg_temperature,
    ML_DETECT_ANOMALIES(
        avg_temperature,
        window_time,
        JSON_OBJECT(
            'minTrainingSize'      VALUE 30,
            'maxTrainingSize'      VALUE 512,
            'confidencePercentage' VALUE 99.0,
            'enableStl'            VALUE false,
            'updateInterval'       VALUE 5,
            'horizon'              VALUE 5
        )
    ) OVER (
        PARTITION BY sensor_id
        ORDER BY window_time
        RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS anomaly
FROM windowed;
