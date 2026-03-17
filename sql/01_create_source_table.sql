-- =============================================================================
-- 01_create_source_table.sql
--
-- Step 1: Register the Kafka topic as a Flink source table (physical columns only).
-- Step 2: Add the derived event_time computed column via ALTER TABLE.
-- Step 3: Add the watermark strategy on event_time via ALTER TABLE.
-- =============================================================================

-- Step 1: create the table with only the physical columns present in the Kafka message
CREATE TABLE IF NOT EXISTS temperature_sensors (
    sensor_id   STRING,
    temperature DOUBLE,
    healthy     BOOLEAN,
    `timestamp` BIGINT          -- Unix epoch milliseconds sent by the producer
) WITH (
    'connector'                      = 'confluent',
    'kafka.topic'                    = 'temperature_sensors',
    'scan.startup.mode'              = 'earliest-offset',
    'value.format'                   = 'json',
    'value.json.ignore-parse-errors' = 'true'
);

-- Step 2: add the derived event_time column from the epoch milliseconds field
ALTER TABLE temperature_sensors
    ADD (
        event_time AS TO_TIMESTAMP_LTZ(`timestamp`, 3)
    );

-- Step 3: add the watermark strategy (5-second out-of-orderness tolerance)
ALTER TABLE temperature_sensors
    MODIFY (
        WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
    );
