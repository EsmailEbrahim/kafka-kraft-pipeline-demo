#!/usr/bin/env python3
"""
AI Anomaly Detection Consumer
Reads IoT sensor stream from Kafka, processes batches through
a mock ML anomaly detection model, and saves alerts.

Demonstrates:
  - Manual offset commit (after successful processing)
  - Batch processing for model inference efficiency
  - Consumer group mechanics
  - Graceful rebalance handling via ConsumerRebalanceListener
  - Consumer lag awareness
  - Exactly-once-semantics pattern (process → write → commit)
"""

import json
import time
import signal
import logging
import sqlite3
import os
from datetime import datetime, timezone
from typing import Optional
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(message)s',
    datefmt='%H:%M:%S'
)
log = logging.getLogger(__name__)

ALERT_TOPIC = "iot.alerts.v1"

# ─── Kafka Consumer Configuration ───────────────────────────────────────────
KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092,localhost:9094,localhost:9095',
    'group.id': 'anomaly-detection-service-v1',
    'client.id': f'anomaly-detector-{os.getpid()}',

    # CRITICAL: Disable auto-commit — we commit manually after processing
    # Auto-commit = at-most-once semantics (data loss on crash)
    'enable.auto.commit': False,

    # What to do when this consumer group has no committed offsets
    # 'earliest': replay from beginning (good for initial deployment)
    # 'latest': only new messages (good for production scale-out)
    'auto.offset.reset': 'earliest',

    # Fetch configuration — tuned for batch processing
    'fetch.min.bytes': 1024,           # Wait for at least 1KB before returning
    'fetch.wait.max.ms': 500,          # Or wait max 500ms
    # 'max.poll.records': 50,            # Max messages per poll call

    # CRITICAL for AI workloads: set higher than model inference time
    # Default 300000ms (5 min). If model takes 30s/batch, set to 120000ms+
    'max.poll.interval.ms': 120000,    # 2 minutes — adjust to your model's P99 latency

    # Session timeout: how long broker waits for heartbeat before considering consumer dead
    'session.timeout.ms': 45000,
    'heartbeat.interval.ms': 15000,

    # Isolation level: read_committed ensures we don't read uncommitted transactional messages
    'isolation.level': 'read_committed',
}

TOPIC = 'iot.sensor.readings.v1'
ALERTS_DB = 'kafka_ai_alerts.db'

# ─── Anomaly Detection Thresholds ────────────────────────────────────────────
# In production: these come from a feature store or model config service
THRESHOLDS = {
    'temperature_c': {'warning': 95.0, 'critical': 110.0},
    'vibration_ms2': {'warning': 1.5,  'critical': 2.5},
    'pressure_bar':  {'warning': 6.0,  'critical': 7.5},
}


# ─── Mock AI Model ────────────────────────────────────────────────────────────
class AnomalyDetectionModel:
    """
    Mock ML anomaly detection model.
    In production: this would be a loaded ONNX/TensorRT/PyTorch model,
    or a call to a model serving endpoint (Triton, TorchServe).

    Demonstrates batch inference pattern — process N records at once
    for GPU utilization efficiency.
    """

    def __init__(self, model_version: str = "v2.3.1"):
        self.model_version = model_version
        self.inference_count = 0
        self.anomaly_count = 0
        log.info(f"Model loaded: {model_version} | Thresholds: {THRESHOLDS}")

    def predict_batch(self, readings: list[dict]) -> list[dict]:
        """
        Batch inference: process multiple sensor readings at once.
        Returns list of alert dicts for anomalous readings only.

        In production: readings → model.forward() → threshold post-processing
        """
        # Simulate model inference latency (realistic: 10-50ms per batch)
        time.sleep(0.01 + (len(readings) * 0.0005))  # ~10ms base + 0.5ms per record

        alerts = []
        for reading in readings:
            self.inference_count += 1
            alert = self._classify_reading(reading)
            if alert:
                alerts.append(alert)
                self.anomaly_count += 1

        return alerts

    def _classify_reading(self, reading: dict) -> Optional[dict]:
        """Multi-variate threshold classification (simplified isolation forest analog)."""
        violations = []
        severity = 'NORMAL'

        for metric, thresholds in THRESHOLDS.items():
            value = reading.get(metric)
            if value is None:
                continue

            if value >= thresholds['critical']:
                violations.append({
                    'metric': metric,
                    'value': value,
                    'threshold': thresholds['critical'],
                    'level': 'CRITICAL'
                })
                severity = 'CRITICAL'
            elif value >= thresholds['warning'] and severity != 'CRITICAL':
                violations.append({
                    'metric': metric,
                    'value': value,
                    'threshold': thresholds['warning'],
                    'level': 'WARNING'
                })
                severity = 'WARNING'

        if not violations:
            return None

        return {
            'alert_id': f"ALT-{reading['sensor_id']}-{reading['event_time_ms']}",
            'sensor_id': reading['sensor_id'],
            'severity': severity,
            'violations': violations,
            'source_message_id': reading['message_id'],
            'source_timestamp_utc': reading['timestamp_utc'],
            'alert_timestamp_utc': datetime.now(timezone.utc).isoformat(),
            'model_version': self.model_version,
            'raw_reading': reading,
        }

    def stats(self) -> dict:
        rate = (self.anomaly_count / self.inference_count * 100) if self.inference_count else 0
        return {
            'total_inferences': self.inference_count,
            'total_anomalies': self.anomaly_count,
            'anomaly_rate_pct': round(rate, 2),
        }


# ─── Alert Storage ─────────────────────────────────────────────────────────────
class AlertStore:
    """
    SQLite-backed alert store for local demo.
    In production: Elasticsearch, PostgreSQL, or a downstream Kafka topic.
    Write is idempotent on alert_id — safe for at-least-once semantics.
    """

    def __init__(self, db_path: str):
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self._init_schema()
        log.info(f"Alert store initialized: {db_path}")

    def _init_schema(self):
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS alerts (
                alert_id TEXT PRIMARY KEY,
                sensor_id TEXT NOT NULL,
                severity TEXT NOT NULL,
                violations TEXT NOT NULL,
                source_message_id TEXT NOT NULL,
                source_timestamp_utc TEXT NOT NULL,
                alert_timestamp_utc TEXT NOT NULL,
                model_version TEXT NOT NULL,
                raw_reading TEXT NOT NULL,
                kafka_partition INTEGER,
                kafka_offset INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_sensor ON alerts(sensor_id)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_severity ON alerts(severity)")
        self.conn.commit()

    def save_alerts_batch(self, alerts: list[dict], partition: int, offset: int) -> int:
        """
        Upsert alerts — idempotent on alert_id.
        If consumer reprocesses a message (at-least-once), duplicate write is safe.
        Returns number of new alerts inserted.
        """
        inserted = 0
        for alert in alerts:
            try:
                self.conn.execute("""
                    INSERT OR IGNORE INTO alerts
                    (alert_id, sensor_id, severity, violations, source_message_id,
                     source_timestamp_utc, alert_timestamp_utc, model_version,
                     raw_reading, kafka_partition, kafka_offset)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    alert['alert_id'],
                    alert['sensor_id'],
                    alert['severity'],
                    json.dumps(alert['violations']),
                    alert['source_message_id'],
                    alert['source_timestamp_utc'],
                    alert['alert_timestamp_utc'],
                    alert['model_version'],
                    json.dumps(alert['raw_reading']),
                    partition,
                    offset,
                ))
                if self.conn.execute("SELECT changes()").fetchone()[0] > 0:
                    inserted += 1
            except sqlite3.Error as e:
                log.error(f"DB write error for alert {alert['alert_id']}: {e}")
        self.conn.commit()
        return inserted

    def recent_alerts(self, limit: int = 5) -> list:
        return self.conn.execute("""
            SELECT alert_id, sensor_id, severity, violations, alert_timestamp_utc
            FROM alerts ORDER BY created_at DESC LIMIT ?
        """, (limit,)).fetchall()


# ─── Rebalance Listener ──────────────────────────────────────────────────────
class RebalanceHandler:
    """
    Handles partition assignment/revocation events.
    Critical for manual offset commit pattern — must commit on revocation
    to avoid reprocessing already-handled messages.
    """

    def __init__(self, consumer, store: AlertStore):
        self.consumer = consumer
        self.store = store
        self._pending_commits = {}

    def on_assign(self, consumer, partitions):
        log.info(f"REBALANCE: Partitions assigned: {[f'P{p.partition}' for p in partitions]}")
        # Log partition assignment for monitoring
        for p in partitions:
            committed = consumer.committed([p])
            offset_info = committed[0].offset if committed[0].offset >= 0 else 'NONE'
            log.info(f"  Partition {p.partition} → committed offset: {offset_info}")

    def on_revoke(self, consumer, partitions):
        log.info(f"REBALANCE: Partitions revoked: {[f'P{p.partition}' for p in partitions]}")
        # CRITICAL: Commit current offsets before partitions are taken away
        # Without this, new owner of partition reprocesses our already-handled messages
        try:
            consumer.commit(asynchronous=False)
            log.info("Offsets committed before partition revocation")
        except KafkaException as e:
            log.error(f"Failed to commit on revoke: {e}")


# ─── Main Consumer Loop ──────────────────────────────────────────────────────
def run_consumer():
    consumer = Consumer(KAFKA_CONFIG)

    alert_producer = Producer({
        'bootstrap.servers': 'localhost:9092,localhost:9094,localhost:9095',
        'enable.idempotence': True,
        'acks': 'all'
    })
    
    model = AnomalyDetectionModel()
    store = AlertStore(ALERTS_DB)
    rebalance_handler = RebalanceHandler(consumer, store)

    consumer.subscribe(
        [TOPIC],
        on_assign=rebalance_handler.on_assign,
        on_revoke=rebalance_handler.on_revoke,
    )

    # Graceful shutdown
    shutdown_flag = [False]
    def signal_handler(sig, frame):
        log.info("Shutdown signal — committing offsets and closing...")
        shutdown_flag[0] = True
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    log.info(f"Consumer started | group={KAFKA_CONFIG['group.id']} | topic={TOPIC}")
    log.info(f"Alert store: {ALERTS_DB}")

    # Metrics
    total_messages = 0
    total_alerts = 0
    batch_count = 0
    last_stats_time = time.time()

    try:
        while not shutdown_flag[0]:
            # Poll for a batch of messages (blocks up to 1 second)
            messages = consumer.consume(num_messages=50, timeout=1.0)

            if not messages:
                continue

            # Filter errors
            valid_messages = []
            for msg in messages:
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # End of partition — normal, not an error
                        log.debug(f"Reached end of partition {msg.partition()} at offset {msg.offset()}")
                    else:
                        log.error(f"Consumer error: {msg.error()}")
                    continue
                valid_messages.append(msg)

            if not valid_messages:
                continue

            # ─── PROCESSING PIPELINE ─────────────────────────────────────
            # Step 1: Deserialize
            readings = []
            for msg in valid_messages:
                try:
                    reading = json.loads(msg.value().decode('utf-8'))
                    reading['_kafka_partition'] = msg.partition()
                    reading['_kafka_offset'] = msg.offset()
                    readings.append(reading)
                except (json.JSONDecodeError, UnicodeDecodeError) as e:
                    log.error(f"Deserialization error at P{msg.partition()}:{msg.offset()}: {e}")

            # Step 2: Batch inference
            inference_start = time.perf_counter()
            alerts = model.predict_batch(readings)
            inference_ms = (time.perf_counter() - inference_start) * 1000

            # Step 3: Write results to store (idempotent upsert)
            if alerts:
                last_msg = valid_messages[-1]
                new_alerts = store.save_alerts_batch(
                    alerts,
                    partition=last_msg.partition(),
                    offset=last_msg.offset()
                )

                for alert in alerts:
                    alert_producer.produce(
                        ALERT_TOPIC,
                        key=alert["sensor_id"],
                        value=json.dumps(alert).encode("utf-8")
                    )

                alert_producer.flush()

                total_alerts += new_alerts

                for alert in alerts:
                    severity_icon = "🔴" if alert['severity'] == 'CRITICAL' else "🟡"
                    log.warning(
                        f"{severity_icon} ALERT | sensor={alert['sensor_id']} "
                        f"severity={alert['severity']} "
                        f"violations={len(alert['violations'])}"
                    )

            # Step 4: Commit offsets AFTER successful write
            # This is the at-least-once guarantee: if step 3 succeeds but
            # commit fails, we reprocess and the idempotent upsert handles duplicates
            consumer.commit(asynchronous=False)

            total_messages += len(valid_messages)
            batch_count += 1

            # ─── STATS LOGGING ─────────────────────────────────────────
            now = time.time()
            if now - last_stats_time >= 10.0:
                model_stats = model.stats()
                log.info(
                    f"STATS | Batches: {batch_count} | "
                    f"Messages: {total_messages:,} | "
                    f"Alerts: {total_alerts} | "
                    f"Anomaly rate: {model_stats['anomaly_rate_pct']}% | "
                    f"Last batch inference: {inference_ms:.1f}ms"
                )

                # Show recent alerts
                recent = store.recent_alerts(3)
                if recent:
                    log.info("Recent alerts:")
                    for row in recent:
                        log.info(f"  [{row[2]}] {row[1]} | {row[4]}")

                last_stats_time = now

    except KafkaException as e:
        log.error(f"Fatal Kafka exception: {e}")
        raise
    finally:
        log.info("Committing final offsets...")
        try:
            consumer.commit(asynchronous=False)
        except Exception as e:
            log.error(f"Final commit failed: {e}")

        try:
            alert_producer.flush(10)
        except Exception as e:
            log.error(f"Alert producer flush failed: {e}")

        consumer.close()

        log.info(f"Consumer closed. Final stats: {model.stats()}")


if __name__ == '__main__':
    run_consumer()
