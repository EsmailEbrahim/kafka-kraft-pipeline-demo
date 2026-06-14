# Kafka IoT Anomaly Detection Demo

![Python](https://img.shields.io/badge/Python-3.10+-blue)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3%20Brokers-orange)
![License](https://img.shields.io/badge/License-MIT-green)
![Status](https://img.shields.io/badge/Status-Demo%20Project-success)

A production-inspired Kafka streaming demo that simulates industrial IoT sensors, streams telemetry through a highly available Kafka cluster, performs anomaly detection using a mock AI model, and stores generated alerts in a local SQLite database.

This project demonstrates Kafka reliability patterns commonly used in real-world event-driven and machine learning systems, including:

* Idempotent producers
* Consumer groups
* Manual offset management
* At-least-once processing
* Batch inference
* Rebalance handling
* High-availability Kafka clusters
* Idempotent downstream writes

---

## Project Information

This project demonstrates enterprise-grade event streaming concepts including Kafka clustering, fault-tolerant message processing, manual offset management, idempotent producers, consumer group coordination, and streaming anomaly detection pipelines.

**Author:** Esmail Ebrahim Hamza

This project was designed and implemented as a demonstration of Kafka-based event streaming, IoT telemetry processing, and AI-powered anomaly detection patterns. It showcases production-oriented concepts including idempotent producers, consumer groups, manual offset management, batch inference, and fault-tolerant stream processing.

---

## Technologies Used

* Apache Kafka (KRaft Mode)
* Python 3.10+
* Confluent Kafka Python Client
* Docker & Docker Compose
* SQLite
* Kafka UI

---

## Architecture

```text
                    ┌─────────────────────┐
                    │ producer.py         │
                    └──────────┬──────────┘
                               │
                               ▼
             Topic: iot.sensor.readings.v1
                               │
                               ▼
                    ┌─────────────────────┐
                    │ consumer_ai.py      │
                    │ AI Detection        │
                    └──────────┬──────────┘
                               │
                ┌──────────────┴──────────────┐
                │                             │
                ▼                             ▼
        SQLite Alert Store        Topic: iot.alerts.v1
                                              │
                     ┌────────────────────────┴────────────────────────┐
                     │                                                 │
                     ▼                                                 ▼
         consumer_notifications.py             consumer_dashboard.py
         Alert Notifications                   Real-Time Dashboard
```

```text
Alert Topic: iot.alerts.v1

Produced By:
  consumer_ai.py

Consumed By:
  consumer_dashboard.py
  consumer_notifications.py
```

---

## Repository Structure

```text
.
├── producer.py
├── consumer_ai.py
├── consumer_dashboard.py
├── consumer_notifications.py
├── docker-compose.yml
├── requirements.txt
├── README.md
├── LICENSE
└── .gitignore
```

---

### Fan-Out Architecture

```text
Kafka allows multiple independent services to consume the same event stream.

In this demo:

consumer_ai.py publishes alerts to:

  iot.alerts.v1

The alert topic is then consumed by:

  • consumer_dashboard.py
  • consumer_notifications.py

Because they belong to different consumer groups, both services receive every alert independently.
```

---

### Consumer Groups

| Service       | Consumer Group               |
| ------------- | ---------------------------- |
| AI Detection  | anomaly-detection-service-v1 |
| Dashboard     | dashboard-service-v1         |
| Notifications | notification-service-v1      |

Explanation:

```text
The Dashboard and Notification services consume the same topic but use different consumer groups, allowing both applications to receive all alert events.
```

---

## Components

### producer.py

Simulates industrial sensor telemetry.

Features:

* 20 virtual sensors
* Temperature, pressure, vibration, and RPM metrics
* Fault injection for anomaly simulation
* Sensor-based partition keys
* Idempotent producer configuration
* Snappy compression
* Delivery callbacks

Example event:

```json
{
  "message_id": "SENSOR-001-1710000000000",
  "sensor_id": "SENSOR-001",
  "temperature_c": 84.3,
  "pressure_bar": 3.2,
  "vibration_ms2": 0.4,
  "rpm": 2300.0,
  "timestamp_utc": "2026-01-01T12:00:00Z"
}
```

---

### consumer_ai.py

Consumes sensor events and performs anomaly detection.

Features:

* Batch message processing
* Manual offset commits
* Consumer group coordination
* Rebalance handling
* Alert persistence
* Idempotent writes
* Graceful shutdown

Processing flow:

```text
Consume Messages
        │
        ▼
Deserialize JSON
        │
        ▼
Batch Inference
        │
        ▼
Generate Alerts
        │
        ▼
Save to Database
        │
        ▼
Commit Kafka Offset
```

---

### docker-compose.yml

Creates:

* 3-node Kafka cluster
* KRaft mode (no ZooKeeper)
* Kafka UI dashboard
* Replicated topic support
* Persistent broker storage

Cluster topology:

```text
Broker 1 → localhost:9092
Broker 2 → localhost:9094
Broker 3 → localhost:9095
```

Kafka UI:

```text
http://localhost:8080
```

---

## Kafka Topic

Topic name:

```text
iot.sensor.readings.v1
```

Producer key:

```text
sensor_id
```

Using the sensor ID as the message key guarantees that readings from the same sensor always land on the same partition and remain ordered.

Example:

```text
SENSOR-001
    └── Partition 2

SENSOR-001 readings:
  Offset 100
  Offset 101
  Offset 102
```

Ordering is preserved within the partition.

---

## Anomaly Detection

The included model is intentionally simple and uses threshold-based classification.

### Thresholds

| Metric           | Warning | Critical |
| ---------------- | ------- | -------- |
| Temperature (°C) | 95.0    | 110.0    |
| Vibration (m/s²) | 1.5     | 2.5      |
| Pressure (bar)   | 6.0     | 7.5      |

Example:

```json
{
  "temperature_c": 120,
  "vibration_ms2": 3.0
}
```

Produces:

```json
{
  "severity": "CRITICAL"
}
```

The model class is structured to make replacing the mock implementation with:

* PyTorch
* ONNX Runtime
* TensorRT
* Triton Inference Server

straightforward.

---

## Reliability Patterns Demonstrated

### Idempotent Producer

```python
enable.idempotence = True
```

Prevents duplicate records caused by retries.

---

### Manual Offset Commit

```python
enable.auto.commit = False
```

Offsets are committed only after processing succeeds.

```text
Consume
   ↓
Process
   ↓
Write Alert
   ↓
Commit Offset
```

This prevents message loss.

---

### At-Least-Once Processing

If processing succeeds but offset commit fails:

```text
Message Reprocessed
```

The consumer may see the same message again.

This is intentional and safe because alert storage is idempotent.

---

### Idempotent Alert Storage

Alerts are written using:

```sql
INSERT OR IGNORE
```

with:

```sql
alert_id PRIMARY KEY
```

Duplicate processing does not create duplicate alerts.

---

### Rebalance Handling

The consumer registers:

```python
on_assign()
on_revoke()
```

When partitions are revoked:

```python
consumer.commit()
```

is executed before ownership changes.

This minimizes duplicate processing during consumer group rebalancing.

---

## Consumer Group Scaling

Start multiple consumer instances:

```bash
python consumer_ai.py
```

in separate terminals.

Kafka automatically distributes partitions:

```text
Consumer A:
  P0 P1 P2

Consumer B:
  P3 P4 P5
```

Each partition is consumed by only one consumer within the group.

---

## Setup

### Prerequisites

* Docker
* Docker Compose
* Python 3.10+
* pip

---

### 1. Start Kafka Cluster

```bash
docker compose up -d
```

Verify:

```bash
docker ps
```

Open Kafka UI:

```text
http://localhost:8080
```

---

### 2. Install Python Dependencies

```bash
pip install -r requirements.txt
```

---

### 3. Start Consumers

Terminal 1:
```bash
python consumer_ai.py
```

Expected output:

```text
Consumer started
Model loaded: v2.3.1
Alert store initialized
```

Terminal 2:
```bash
python consumer_notifications.py
```

Terminal 3:
```bash
python consumer_dashboard.py
```

---

### 4. Start Producer

```bash
python producer.py
```

Expected output:

```text
Producer started
Produced: 1000
Produced: 2000
```

When anomalies occur:

```text
ANOMALY PRODUCED | sensor=SENSOR-007
```

---

### 5. Watch Consumer Lag

```bash
docker exec kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:29092 --describe --all-groups
```

---

## Viewing Alerts

Alerts are stored in:

```text
kafka_ai_alerts.db
```

Open the database:

```bash
sqlite3 kafka_ai_alerts.db
```

or:
```bash
python -c "import sqlite3; conn=sqlite3.connect('kafka_ai_alerts.db'); print(conn.execute('SELECT COUNT(*) FROM alerts').fetchone())"
```

and:
```bash
python -c "import sqlite3; conn=sqlite3.connect('kafka_ai_alerts.db'); print(conn.execute('PRAGMA table_info(alerts)').fetchall())"
```

View recent alerts:

```sql
SELECT *
FROM alerts
ORDER BY created_at DESC
LIMIT 10;
```

---

## Example Alert

```json
{
  "alert_id": "ALT-SENSOR-007-1710000000",
  "sensor_id": "SENSOR-007",
  "severity": "CRITICAL",
  "model_version": "v2.3.1",
  "violations": [
    {
      "metric": "temperature_c",
      "value": 115.4,
      "threshold": 110.0,
      "level": "CRITICAL"
    }
  ]
}
```

---

## Learning Objectives

This project is useful for understanding:

### Kafka

* Topics
* Partitions
* Replication
* Consumer groups
* Offsets
* Rebalancing
* Idempotent producers

### Event Streaming

* High-throughput ingestion
* Batch processing
* Ordering guarantees
* Fault tolerance

### Machine Learning Systems

* Streaming inference
* Batch prediction
* Alert generation
* Model versioning

### Reliability Engineering

* At-least-once delivery
* Idempotent writes
* Graceful shutdown
* Recovery after failure

---

## Future Enhancements

Potential production-grade improvements:

* Schema Registry and Avro/Protobuf
* Kafka transactions
* Dead-letter queues (DLQs)
* Prometheus metrics
* Grafana dashboards
* PostgreSQL or Elasticsearch storage
* Real ML models (PyTorch, ONNX, TensorRT)
* Kubernetes deployment
* OpenTelemetry tracing
* Feature store integration
* Model serving via Triton or TorchServe

---

## License

This project is licensed under the MIT License.

---

## Maintainer

Created by **Esmail Ebrahim Hamza** • GitHub: @EsmailEbrahim

If you have questions, suggestions, or would like to contribute, please open an issue or submit a pull request.
