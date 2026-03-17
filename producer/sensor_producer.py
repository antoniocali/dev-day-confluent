"""
Temperature Sensor Producer

Simulates multiple temperature sensors sending readings to a Kafka topic.

Behaviour per sensor:
  - First 50 messages: stable temperature ~25.00°C (±1.00°C noise), timestamps
    artificially spaced ~0.5s apart with small jitter.
  - After message 50: temperature gradually rises to ~40°C (spike phase),
    holds for 5–7 seconds, then gradually returns to ~25°C.
  - Any message can randomly be marked healthy=False (1% chance).
  - The Kafka message key is the sensor_id (bytes).
"""

import json
import math
import os
import random
import threading
import time
from dataclasses import dataclass
from typing import Optional

from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "temperature_sensors")

KAFKA_CONFIG: dict[str, str | int | float | bool] = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
}

# Confluent Cloud requires SASL – only added when the env vars are present.
KAFKA_API_KEY = os.getenv("KAFKA_API_KEY")
KAFKA_API_SECRET = os.getenv("KAFKA_API_SECRET")

if KAFKA_API_KEY and KAFKA_API_SECRET:
    KAFKA_CONFIG.update(
        {
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": KAFKA_API_KEY,
            "sasl.password": KAFKA_API_SECRET,
        }
    )

# Sensor identifiers to simulate
SENSOR_IDS: list[str] = os.getenv("SENSOR_IDS", "sensor-1,sensor-2,sensor-3").split(",")

# Probability that a message is marked unhealthy
UNHEALTHY_PROBABILITY: float = float(os.getenv("UNHEALTHY_PROBABILITY", "0.01"))

# Stable phase: number of messages before the spike
STABLE_MESSAGE_COUNT: int = int(os.getenv("STABLE_MESSAGE_COUNT", "50"))

# Artificial timestamp spacing during the stable phase (seconds)
STABLE_INTERVAL_S: float = float(os.getenv("STABLE_INTERVAL_S", "0.5"))
STABLE_INTERVAL_JITTER_S: float = float(os.getenv("STABLE_INTERVAL_JITTER_S", "0.05"))

# Base / peak temperatures
BASE_TEMP: float = float(os.getenv("BASE_TEMP", "25.0"))
BASE_TEMP_NOISE: float = float(os.getenv("BASE_TEMP_NOISE", "1.0"))  # ±
SPIKE_PEAK_TEMP: float = float(os.getenv("SPIKE_PEAK_TEMP", "40.0"))

# How many messages to use for the rise and fall ramps
SPIKE_RAMP_MESSAGES: int = int(os.getenv("SPIKE_RAMP_MESSAGES", "20"))

# How long (real seconds) the spike is held at peak temperature
SPIKE_HOLD_MIN_S: float = float(os.getenv("SPIKE_HOLD_MIN_S", "5.0"))
SPIKE_HOLD_MAX_S: float = float(os.getenv("SPIKE_HOLD_MAX_S", "7.0"))

# Interval between messages during the live (post-stable) phase
LIVE_INTERVAL_S: float = float(os.getenv("LIVE_INTERVAL_S", "0.5"))

# Total messages to send per sensor (0 = infinite)
TOTAL_MESSAGES: int = int(os.getenv("TOTAL_MESSAGES", "200"))


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------


@dataclass
class SensorReading:
    sensor_id: str
    temperature: float
    healthy: bool
    timestamp: int  # Unix epoch milliseconds (integer)

    def to_json(self) -> str:
        return json.dumps(
            {
                "sensor_id": self.sensor_id,
                "temperature": round(self.temperature, 4),
                "healthy": self.healthy,
                "timestamp": self.timestamp,
            }
        )


# ---------------------------------------------------------------------------
# Temperature simulation
# ---------------------------------------------------------------------------


class SensorSimulator:
    """
    Generates a sequence of temperature readings for a single sensor.

    Phase 0 (stable):  messages 1–STABLE_MESSAGE_COUNT
        - temperature: BASE_TEMP ± BASE_TEMP_NOISE  (uniform noise)
        - timestamps:  artificial, spaced STABLE_INTERVAL_S ± jitter
                       starting from (now - total_stable_duration) so the
                       last stable message timestamp is close to "now".

    Phase 1 (ramp-up): SPIKE_RAMP_MESSAGES messages rising to SPIKE_PEAK_TEMP
    Phase 2 (hold):    messages at ~SPIKE_PEAK_TEMP for SPIKE_HOLD_MIN–MAX s
    Phase 3 (ramp-down): SPIKE_RAMP_MESSAGES messages returning to BASE_TEMP
    Phase 4 (stable again): returns to base noise
    """

    def __init__(self, sensor_id: str):
        self.sensor_id = sensor_id
        self._msg_count = 0
        self._phase = "stable"

        # For spike tracking
        self._spike_ramp_index = 0
        self._spike_hold_end_time: Optional[float] = None
        self._spike_hold_messages = 0

        # Build the artificial starting timestamp for the stable phase.
        # We space messages STABLE_INTERVAL_S apart with no jitter for the
        # anchor calculation – individual timestamps add jitter on top.
        total_stable_s = STABLE_MESSAGE_COUNT * STABLE_INTERVAL_S
        self._next_ts: float = time.time() - total_stable_s

    def _stable_temperature(self) -> float:
        return BASE_TEMP + random.uniform(-BASE_TEMP_NOISE, BASE_TEMP_NOISE)

    def _ramp_temperature(self, index: int, total: int, rising: bool) -> float:
        """Smooth sinusoidal ramp between BASE_TEMP and SPIKE_PEAK_TEMP."""
        # Use a sine easing: 0 → 1 over the ramp
        t = index / total  # 0.0 … 1.0
        ease = (1 - math.cos(math.pi * t)) / 2  # smooth ease-in/out
        delta = SPIKE_PEAK_TEMP - BASE_TEMP
        if rising:
            temp = BASE_TEMP + ease * delta
        else:
            temp = SPIKE_PEAK_TEMP - ease * delta
        noise = random.uniform(-0.3, 0.3)
        return temp + noise

    def next_reading(self) -> SensorReading:
        """Return the next SensorReading and advance internal state."""
        self._msg_count += 1

        # ---- Determine timestamp ----
        if self._msg_count <= STABLE_MESSAGE_COUNT:
            # Artificial timestamp: stable phase
            jitter = random.uniform(-STABLE_INTERVAL_JITTER_S, STABLE_INTERVAL_JITTER_S)
            ts = self._next_ts + jitter
            self._next_ts += STABLE_INTERVAL_S
        else:
            # Live: use current wall clock
            ts = time.time()

        # ---- Determine temperature based on phase ----
        temperature = self._compute_temperature(ts)

        # ---- Random unhealthy flag ----
        healthy = random.random() >= UNHEALTHY_PROBABILITY

        return SensorReading(
            sensor_id=self.sensor_id,
            temperature=temperature,
            healthy=healthy,
            timestamp=int(ts * 1000),  # epoch milliseconds as integer
        )

    def _compute_temperature(self, ts: float) -> float:
        if self._msg_count <= STABLE_MESSAGE_COUNT:
            return self._stable_temperature()

        # Post-stable: manage spike phases
        if self._phase == "stable":
            # Transition to ramp-up after stable phase ends
            self._phase = "ramp_up"
            self._spike_ramp_index = 0

        if self._phase == "ramp_up":
            self._spike_ramp_index += 1
            temp = self._ramp_temperature(
                self._spike_ramp_index, SPIKE_RAMP_MESSAGES, rising=True
            )
            if self._spike_ramp_index >= SPIKE_RAMP_MESSAGES:
                self._phase = "hold"
                hold_duration = random.uniform(SPIKE_HOLD_MIN_S, SPIKE_HOLD_MAX_S)
                self._spike_hold_end_time = ts + hold_duration
                self._spike_hold_messages = 0
            return temp

        if self._phase == "hold":
            self._spike_hold_messages += 1
            temp = SPIKE_PEAK_TEMP + random.uniform(-0.5, 0.5)
            if (
                self._spike_hold_end_time is not None
                and ts >= self._spike_hold_end_time
            ):
                self._phase = "ramp_down"
                self._spike_ramp_index = 0
            return temp

        if self._phase == "ramp_down":
            self._spike_ramp_index += 1
            temp = self._ramp_temperature(
                self._spike_ramp_index, SPIKE_RAMP_MESSAGES, rising=False
            )
            if self._spike_ramp_index >= SPIKE_RAMP_MESSAGES:
                self._phase = "post_spike"
            return temp

        # post_spike: back to stable noise
        return self._stable_temperature()


# ---------------------------------------------------------------------------
# Kafka producer helpers
# ---------------------------------------------------------------------------


def delivery_report(err, msg):
    if err is not None:
        print(f"[ERROR] Delivery failed for {msg.key()}: {err}")
    else:
        print(
            f"[OK] {msg.key().decode()} -> {msg.topic()} "
            f"[partition={msg.partition()}, offset={msg.offset()}]"
        )


def run_sensor(sensor_id: str, producer: Producer) -> None:
    """Run a single sensor simulation loop in its own thread."""
    simulator = SensorSimulator(sensor_id)
    count = 0

    print(f"[{sensor_id}] Starting – stable phase ({STABLE_MESSAGE_COUNT} messages)…")

    while TOTAL_MESSAGES == 0 or count < TOTAL_MESSAGES:
        reading = simulator.next_reading()
        count += 1

        payload = reading.to_json().encode("utf-8")
        key = sensor_id.encode("utf-8")

        producer.produce(
            topic=KAFKA_TOPIC,
            key=key,
            value=payload,
            callback=delivery_report,
        )
        # Trigger delivery callbacks without blocking
        producer.poll(0)

        if count <= STABLE_MESSAGE_COUNT:
            # During stable phase we emit quickly (timestamps are artificial)
            # but add a tiny sleep to avoid flooding the broker
            time.sleep(0.01)
        else:
            time.sleep(LIVE_INTERVAL_S + random.uniform(-0.05, 0.05))

        if count % 10 == 0:
            phase = simulator._phase
            print(
                f"[{sensor_id}] msg={count} phase={phase} "
                f"temp={reading.temperature:.2f}°C healthy={reading.healthy}"
            )

    print(f"[{sensor_id}] Done – sent {count} messages.")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def main() -> None:
    print(f"Kafka topic  : {KAFKA_TOPIC}")
    print(f"Bootstrap    : {KAFKA_CONFIG['bootstrap.servers']}")
    print(f"Sensors      : {SENSOR_IDS}")
    print(f"Auth         : {'SASL/PLAIN' if KAFKA_API_KEY else 'none (plaintext)'}")
    print()

    producer = Producer(KAFKA_CONFIG)

    threads = [
        threading.Thread(target=run_sensor, args=(sid, producer), daemon=True)
        for sid in SENSOR_IDS
    ]

    for t in threads:
        t.start()

    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        print("\nInterrupted – flushing producer…")
    finally:
        producer.flush(timeout=10)
        print("Producer flushed. Goodbye.")


if __name__ == "__main__":
    main()
