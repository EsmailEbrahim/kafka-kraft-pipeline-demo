#!/usr/bin/env python3

import json
import time
import signal
from collections import Counter
from confluent_kafka import Consumer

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
        'dashboard-service-v1',

    'auto.offset.reset':
        'earliest'
})

consumer.subscribe([TOPIC])
alerts = Counter()
last_print = time.time()

print("Dashboard Consumer Started")

try:
    while not shutdown:
        msg = consumer.poll(1)

        if msg is None:
            continue

        if msg.error():
            continue

        alert = json.loads(msg.value().decode("utf-8"))

        alerts[alert["severity"]] += 1

        if time.time() - last_print > 5:
            print("\n=== DASHBOARD ===")
            print(
                f"Critical: {alerts['CRITICAL']} | "
                f"Warning: {alerts['WARNING']}"
            )
            last_print = time.time()

finally:
    consumer.close()
    print("Dashboard Consumer Stopped")
