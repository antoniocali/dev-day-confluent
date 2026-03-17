# dev-day-confluent

A Python project that simulates IoT temperature sensors producing messages to a Kafka topic, paired with Flink SQL scripts that detect anomalies using Confluent Cloud's built-in `ML_DETECT_ANOMALIES` function.

---

## Project structure

```
.
├── main.py                          # Entrypoint
├── pyproject.toml                   # Dependencies
├── .env.example                     # All configurable environment variables
├── producer/
│   └── sensor_producer.py          # Sensor simulation + Kafka producer
└── sql/
    ├── 01_create_source_table.sql  # Register the Kafka topic as a Flink table
    ├── 02_healthy_readings_table.sql # Filter healthy=TRUE readings into a table
    ├── 03_anomaly_detection.sql    # Apply ML_DETECT_ANOMALIES per sensor
    └── 04_query_anomalies.sql      # Ad-hoc query to inspect flagged anomalies
```

---

## Message schema

Each Kafka message is a JSON payload. The message **key** is the `sensor_id` (UTF-8 string), ensuring all readings from the same sensor land on the same partition.

| Field | Type | Description |
|---|---|---|
| `sensor_id` | `string` | Unique sensor identifier (e.g. `sensor-1`) |
| `temperature` | `float` | Temperature reading in °C, rounded to 4 decimal places |
| `healthy` | `boolean` | `false` with ~1% probability to simulate a faulty sensor state |
| `timestamp` | `integer` | Unix epoch **milliseconds** (e.g. `1709384400123`) |

Example messages from the `temperature_sensors` topic:

```json
[
  {
    "sensor_id": "sensor-1",
    "temperature": 25.5362,
    "healthy": false,
    "timestamp": 1773735297277
  },
  {
    "sensor_id": "sensor-3",
    "temperature": 24.9421,
    "healthy": true,
    "timestamp": 1773735297075
  }
]
```

---

## Simulation behaviour

Each sensor runs in its own thread and goes through the following phases:

### Phase 0 — Stable (first 50 messages)
- Temperature: `25.0°C ± 1.0°C` (uniform random noise)
- Timestamps are **artificial** — spaced `~0.5s ± 0.05s` apart, anchored so the last stable message arrives close to "now". This seeds the ARIMA model with historical data immediately.
- Messages are emitted quickly (no real wait); the artificial timestamps carry the time semantics.

### Phase 1 — Ramp up (20 messages)
- Temperature rises gradually from `~25°C` to `~40°C` using a smooth sine-eased curve with ±0.3°C noise.

### Phase 2 — Hold (5–7 seconds)
- Temperature stays at `~40.0°C ± 0.5°C` for a random duration between 5 and 7 seconds.

### Phase 3 — Ramp down (20 messages)
- Temperature eases back down from `~40°C` to `~25°C` with the same smooth curve.

### Phase 4 — Post-spike stable
- Returns to `25.0°C ± 1.0°C` indefinitely (or until `TOTAL_MESSAGES` is reached).

---

## Getting started

### 1. Install dependencies

```bash
uv sync
```

### 2. Configure

```bash
cp .env.example .env
```

Edit `.env` and fill in your Confluent Cloud credentials:

```env
KAFKA_BOOTSTRAP_SERVERS=pkc-xxxxxx.region.provider.confluent.cloud:9092
KAFKA_API_KEY=YOUR_API_KEY
KAFKA_API_SECRET=YOUR_API_SECRET
KAFKA_TOPIC=temperature_sensors
SENSOR_IDS=sensor-1,sensor-2,sensor-3
```

If `KAFKA_API_KEY` / `KAFKA_API_SECRET` are not set, the producer connects without authentication (useful for a local broker).

### 3. Run

```bash
uv run main.py
```

All sensors start concurrently. Progress is printed every 10 messages per sensor, showing the current phase and temperature.

---

## Data lineage

The diagram below shows the full data lineage of the Flink processing flow — from the raw Kafka topic through filtering, windowed aggregation, and anomaly detection to the final sink table.

![Flink data lineage](static/sensor-linage.png)

---

## Flink SQL — Anomaly detection

Run the scripts in order from the Confluent Cloud Flink SQL editor.

### `01_create_source_table.sql`

Registers the `temperature_sensors` Kafka topic as a Flink table. The `timestamp` field (epoch milliseconds, `BIGINT`) is used to derive a watermarked `event_time` column via `TO_TIMESTAMP_LTZ`.

### `02_healthy_readings_table.sql`

Creates a table that filters out messages where `healthy = FALSE`. Unhealthy readings are excluded to avoid polluting the ARIMA training data with known-bad sensor states. The `timestamp` field is dropped in favour of the derived `event_time` column.

Example record from the `healthy_temperature_readings` table:

```json
[
  {
    "sensor_id": "sensor-2",
    "temperature": 24.7308,
    "event_time": {
      "long": 1773735295031
    }
  }
]
```

> `event_time` is serialised as an Avro-wrapped long (epoch milliseconds) by Confluent's Flink connector.

### `03_anomaly_detection.sql`

Core anomaly detection pipeline:

1. Aggregates healthy readings into **1-second tumbling windows** per `sensor_id`, computing `AVG(temperature)`.
2. Applies `ML_DETECT_ANOMALIES` with `PARTITION BY sensor_id` so each sensor has its own independent ARIMA model.
3. Writes results to a `temperature_anomalies` sink table.

Key parameters used:

| Parameter | Value | Reason |
|---|---|---|
| `minTrainingSize` | `30` | Start detecting after 30 windowed samples (~30s of data) |
| `maxTrainingSize` | `512` | Cap training window to keep the model responsive |
| `confidencePercentage` | `99.0` | Wide confidence interval — flag only clear outliers |
| `enableStl` | `false` | No seasonality expected in temperature readings |
| `updateInterval` | `5` | Retrain every 5 new samples |
| `horizon` | `5` | Forecast 5 steps ahead |

Output row fields from `anomaly`:

| Field | Type | Description |
|---|---|---|
| `actual_value` | `DOUBLE` | The observed average temperature |
| `forecast_value` | `DOUBLE` | ARIMA model's predicted value |
| `lower_bound` | `DOUBLE` | Lower confidence interval bound |
| `upper_bound` | `DOUBLE` | Upper confidence interval bound |
| `is_anomaly` | `BOOLEAN` | `TRUE` when actual falls outside the confidence interval |
| `rmse` | `DOUBLE` | Root Mean Square Error of recent predictions |
| `aic` | `DOUBLE` | Akaike Information Criterion (model fit quality) |

Example record from the `temperature_anomalies` table:

```json
{
  "sensor_id": "sensor-1",
  "window_start": 1773735296000000,
  "window_end": 1773735297000000,
  "avg_temperature": 24.815150000000003,
  "anomaly": {
    "org.apache.flink.avro.generated.record.temperature_anomalies_value_anomaly": {
      "timestamp": { "long": 1773735296999000 },
      "actual_value": { "double": 24.815150000000003 },
      "forecast_value": { "double": 24.275555008008965 },
      "lower_bound": { "double": 22.426888390849154 },
      "upper_bound": { "double": 26.124221625168776 },
      "is_anomaly": { "boolean": false },
      "rmse": null,
      "aic": null
    }
  }
}
```

> All scalar fields inside `anomaly` are Avro-wrapped (`{ "double": ... }`, `{ "boolean": ... }`). `rmse` and `aic` are `null` until the model has accumulated enough history to compute them.

### `04_query_anomalies.sql`

Ad-hoc `SELECT` to inspect rows where `is_anomaly = TRUE`, useful for validating that the temperature spike is correctly detected.

---

## Configuration reference

All values can be set via environment variables or `.env`:

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_API_KEY` | — | Confluent Cloud API key (SASL/PLAIN) |
| `KAFKA_API_SECRET` | — | Confluent Cloud API secret |
| `KAFKA_TOPIC` | `temperature_sensors` | Target topic |
| `SENSOR_IDS` | `sensor-1,sensor-2,sensor-3` | Comma-separated sensor IDs |
| `TOTAL_MESSAGES` | `200` | Messages per sensor (`0` = infinite) |
| `STABLE_MESSAGE_COUNT` | `50` | Messages in the artificial stable phase |
| `STABLE_INTERVAL_S` | `0.5` | Seconds between stable-phase timestamps |
| `STABLE_INTERVAL_JITTER_S` | `0.05` | ± jitter on stable-phase timestamps |
| `UNHEALTHY_PROBABILITY` | `0.01` | Probability a message has `healthy=false` |
| `BASE_TEMP` | `25.0` | Stable baseline temperature (°C) |
| `BASE_TEMP_NOISE` | `1.0` | Max ± deviation around base temp |
| `SPIKE_PEAK_TEMP` | `40.0` | Peak temperature during spike (°C) |
| `SPIKE_RAMP_MESSAGES` | `20` | Messages for rise and fall ramps |
| `SPIKE_HOLD_MIN_S` | `5.0` | Minimum hold duration at peak (seconds) |
| `SPIKE_HOLD_MAX_S` | `7.0` | Maximum hold duration at peak (seconds) |
| `LIVE_INTERVAL_S` | `0.5` | Seconds between live (post-stable) messages |
