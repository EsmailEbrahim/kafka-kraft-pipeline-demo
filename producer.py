#!/usr/bin/env python3
"""
IoT Sensor Data Producer
Simulates high-frequency temperature/pressure/vibration readings
from industrial sensors, demonstrating:
  - Partition key guarantees (sensor_id as key)
  - Idempotent producer configuration
  - Batch production with linger
  - Delivery callbacks for observability
"""

import json
import time
import random
import signal
import sys
import logging
from datetime import datetime, timezone
from confluent_kafka import Producer, KafkaException

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(message)s',
    datefmt='%H:%M:%S'
)
log = logging.getLogger(__name__)

# ─── Kafka Producer Configuration ───────────────────────────────────────────
KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092,localhost:9094,localhost:9095',

    # Idempotence: safe retries, exactly-once delivery to broker
    'enable.idempotence': True,

    # With idempotence=True, acks must be 'all'
    'acks': 'all',

    # Retry aggressively — idempotence makes retries safe
    'retries': 2147483647,
    'max.in.flight.requests.per.connection': 5,  # Max with idempotence

    # Batching: wait up to 10ms to accumulate messages before sending
    # Increases throughput, adds minimal latency
    'linger.ms': 10,
    'batch.size': 65536,  # 64KB batch size

    # Compression: Snappy is fast CPU-wise, good ratio for JSON
    'compression.type': 'snappy',

    # Delivery timeout
    'delivery.timeout.ms': 120000,  # 2 minutes
    'request.timeout.ms': 30000,

    # Client ID for monitoring/debugging
    'client.id': 'iot-sensor-producer-v1',
}

TOPIC = 'iot.sensor.readings.v1'

# ─── Sensor Simulation Config ────────────────────────────────────────────────
NUM_SENSORS = 20
SENSOR_IDS = [f"SENSOR-{i:03d}" for i in range(1, NUM_SENSORS + 1)]

# Sensor baseline values (realistic industrial ranges)
SENSOR_BASELINES = {
    sensor_id: {
        'temperature': random.uniform(60.0, 90.0),   # Celsius, industrial
        'pressure':    random.uniform(1.0, 5.0),      # Bar
        'vibration':   random.uniform(0.1, 0.5),      # m/s²
        'rpm':         random.uniform(1000, 3000),    # Rotations per minute
        # 5% of sensors are pre-configured to drift anomalously
        'anomaly_prone': random.random() < 0.05
    }
    for sensor_id in SENSOR_IDS
}


def generate_sensor_reading(sensor_id: str) -> dict:
    """
    Generate a realistic sensor reading with occasional anomalies.
    Anomaly = sensor reading deviates significantly from its baseline.
    """
    baseline = SENSOR_BASELINES[sensor_id]
    is_anomaly = baseline['anomaly_prone'] and random.random() < 0.15

    if is_anomaly:
        # Simulate a real fault: temperature spike + vibration increase
        temp_delta = random.uniform(15.0, 40.0)   # Significant spike
        vib_delta = random.uniform(1.0, 3.0)       # Dangerous vibration
        anomaly_type = random.choice(['OVERHEAT', 'HIGH_VIBRATION', 'PRESSURE_DROP'])
    else:
        temp_delta = random.gauss(0, 0.5)  # Normal Gaussian noise
        vib_delta = random.gauss(0, 0.02)
        anomaly_type = None

    reading = {
        # Message metadata
        'message_id': f"{sensor_id}-{int(time.time_ns())}",  # Unique ID for idempotent downstream writes
        'sensor_id': sensor_id,
        'timestamp_utc': datetime.now(timezone.utc).isoformat(),
        'event_time_ms': int(time.time() * 1000),

        # Sensor measurements
        'temperature_c': round(baseline['temperature'] + temp_delta, 3),
        'pressure_bar':  round(baseline['pressure'] + random.gauss(0, 0.05), 3),
        'vibration_ms2': round(baseline['vibration'] + abs(vib_delta), 3),
        'rpm':           round(baseline['rpm'] + random.gauss(0, 20), 1),

        # Fault injection metadata (in real system this would NOT be in message)
        '_is_injected_anomaly': is_anomaly,
        '_anomaly_type': anomaly_type,

        # Schema versioning — critical for production
        'schema_version': '1.0',
    }
    return reading


def delivery_callback(err, msg):
    """
    Called by librdkafka for every message after broker acknowledgment.
    In production: send to metrics, structured log, or dead-letter topic on failure.
    """
    if err is not None:
        log.error(
            f"DELIVERY FAILED | topic={msg.topic()} "
            f"partition={msg.partition()} | error={err}"
        )
    else:
        # Log anomalies only to keep output readable
        value = json.loads(msg.value().decode('utf-8'))
        if value.get('_is_injected_anomaly'):
            log.warning(
                f"ANOMALY PRODUCED | sensor={value['sensor_id']} "
                f"type={value['_anomaly_type']} "
                f"→ partition={msg.partition()} offset={msg.offset()}"
            )


def run_producer(messages_per_second: int = 100, duration_seconds: int = 300):
    """
    Main producer loop.
    Produces sensor readings at specified rate with controlled sleep intervals.
    """
    producer = Producer(KAFKA_CONFIG)

    # Graceful shutdown handler
    shutdown_flag = [False]
    def signal_handler(sig, frame):
        log.info("Shutdown signal received — flushing remaining messages...")
        shutdown_flag[0] = True
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    log.info(f"Producer started | topic={TOPIC} | sensors={NUM_SENSORS} | rate={messages_per_second} msg/s")
    log.info(f"Bootstrap servers: {KAFKA_CONFIG['bootstrap.servers']}")

    total_produced = 0
    start_time = time.time()
    interval = 1.0 / messages_per_second

    try:
        while not shutdown_flag[0]:
            loop_start = time.perf_counter()

            # Cycle through all sensors in each "tick"
            sensor_id = random.choice(SENSOR_IDS)
            reading = generate_sensor_reading(sensor_id)

            # Serialize payload
            key = sensor_id.encode('utf-8')         # Partition key = sensor ID
            value = json.dumps(reading).encode('utf-8')

            # Non-blocking produce — delivery_callback called asynchronously
            try:
                producer.produce(
                    topic=TOPIC,
                    key=key,
                    value=value,
                    on_delivery=delivery_callback,
                    # Headers: useful for routing, schema version, tracing
                    headers={
                        'content-type': 'application/json',
                        'schema-version': '1.0',
                        'source': 'iot-gateway-simulator',
                    }
                )
                total_produced += 1
            except BufferError:
                # Producer internal queue full — back off slightly
                log.warning("Producer queue full — calling poll to flush")
                producer.poll(0.1)

            # Poll for delivery callbacks (non-blocking)
            producer.poll(0)

            # Progress logging
            if total_produced % 1000 == 0:
                elapsed = time.time() - start_time
                actual_rate = total_produced / elapsed
                log.info(f"Produced: {total_produced:,} | Elapsed: {elapsed:.1f}s | Rate: {actual_rate:.0f} msg/s")

            # Rate limiting
            elapsed_loop = time.perf_counter() - loop_start
            sleep_time = interval - elapsed_loop
            if sleep_time > 0:
                time.sleep(sleep_time)

            # Duration check
            if time.time() - start_time > duration_seconds:
                log.info(f"Duration limit reached ({duration_seconds}s). Stopping.")
                break

    finally:
        # CRITICAL: flush() blocks until all queued messages are delivered
        log.info(f"Flushing {producer.flush(30)} remaining messages...")
        log.info(f"Producer done. Total produced: {total_produced:,}")


if __name__ == '__main__':
    run_producer(
        messages_per_second=50,   # Adjust for demo — 50/s = clearly visible
        duration_seconds=600       # Run for 10 minutes
    )
