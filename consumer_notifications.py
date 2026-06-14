#!/usr/bin/env python3

import json
import logging
import signal
from confluent_kafka import Consumer

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(message)s'
)

TOPIC = "iot.alerts.v1"

shutdown = False

def signal_handler(sig, frame):
    global shutdown
    shutdown = True

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

consumer = Consumer({
    'bootstrap.servers':
        'localhost:9092,localhost:9094,localhost:9095',

    'group.id':
        'notification-service-v1',

    'auto.offset.reset':
        'earliest'
})

consumer.subscribe([TOPIC])

print("Notification Consumer Started")

try:
    while not shutdown:
        msg = consumer.poll(1)

        if msg is None:
            continue

        if msg.error():
            print(msg.error())
            continue

        alert = json.loads(msg.value().decode("utf-8"))

        if alert["severity"] == "CRITICAL":
            print(
                f"🚨 EMAIL/SMS ALERT | "
                f"{alert['sensor_id']} | "
                f"{alert['severity']}"
            )

finally:
    consumer.close()
    print("Notification Consumer Stopped")
