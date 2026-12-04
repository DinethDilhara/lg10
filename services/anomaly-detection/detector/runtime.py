import json
import logging
import os
from pathlib import Path
import signal
import time
from datetime import datetime, timezone
from confluent_kafka import Consumer, Producer, KafkaException
from .model import Model
from .store import Store, connect

LOG = logging.getLogger(__name__)

def deliver(producer, event):
    errors = []
    completed = []
    def ack(err, message):
        if err: errors.append(str(err))
        completed.append(True)
    producer.produce("framework.anomalies.v1", key=event["anomaly_id"], value=json.dumps(event, allow_nan=False).encode(), on_delivery=ack)
    remaining = producer.flush(15)
    if remaining or errors or not completed:
        raise RuntimeError("anomaly publication not acknowledged; outbox retained")

def caught_up(consumer):
    assignments = consumer.assignment()
    if not assignments:
        return False
    for position in consumer.position(assignments):
        _, end = consumer.get_watermark_offsets(position, timeout=5, cached=False)
        if position.offset < 0 or position.offset < end:
            return False
    return True

def run():
    model = Model(os.environ.get("MODEL_DIR", "/models/detector"))
    grace = int(os.environ.get("ALLOWED_LATENESS_SECONDS", "35"))
    if not 0 <= grace <= 3600:
        raise ValueError("allowed lateness must be 0..3600 seconds")
    conn = connect()
    store = Store(conn, model)
    broker = os.environ.get("KAFKA_BROKERS", "kafka:9092")
    consumer = Consumer({"bootstrap.servers":broker, "group.id":os.environ.get("DETECTOR_GROUP", "detector-"+store.version),
                         "auto.offset.reset":"earliest", "enable.auto.commit":False, "enable.auto.offset.store":False,
                         "max.poll.interval.ms":300000})
    producer = Producer({"bootstrap.servers":broker, "enable.idempotence":True, "acks":"all", "delivery.timeout.ms":10000})
    stopping = False
    def stop(*_):
        nonlocal stopping
        stopping = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    consumer.subscribe(["framework.logs.v1"])
    heartbeat = Path("/tmp/detector-health")
    next_check = 0
    try:
        while not stopping:
            message = consumer.poll(0.5)
            if message is not None:
                if message.error():
                    raise KafkaException(message.error())
                event = json.loads(message.value())
                store.ingest(event)  # Durable buffering BEFORE committing input.
                consumer.commit(message=message, asynchronous=False)
            if time.monotonic() >= next_check:
                # Never finalize historical windows while Kafka still has a backlog.
                if caught_up(consumer):
                    store.finalize(datetime.now(timezone.utc), grace)
                for identifier, event in store.pending():
                    deliver(producer, event)
                    store.published(identifier)
                conn.execute("SELECT 1")
                heartbeat.write_text(str(time.time()))
                next_check = time.monotonic() + 2
    finally:
        heartbeat.unlink(missing_ok=True)
        consumer.close()
        conn.close()
