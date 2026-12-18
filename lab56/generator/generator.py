from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.serialization import StringSerializer, SerializationContext, MessageField
import datetime as dt
import os
import random
import signal
import time
import uuid

schema_str = """
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "SensorEvent",
  "type": "object",
  "required": ["event_id", "sequence", "sensor_id", "time", "temperature"],
  "properties": {
    "event_id": {
        "type": "string",
        "format": "uuid",
        "minLength": 36
    },
    "sequence": {
        "type": "integer",
        "minimum": 1
    },
    "sensor_id": {
        "type": "integer",
        "minimum": 0
    },
    "time": {
        "type": "string",
        "format": "date-time",
        "minLength": 20
    },
    "temperature": {
        "type": "number",
        "minimum": -273.15,
        "maximum": 1000
    }
  }
}
"""

schema_registry_client = SchemaRegistryClient(
    {'url': os.environ.get('SCHEMA_REGISTRY_URL', 'http://schema-registry:8081')}
)
json_serializer = JSONSerializer(schema_str, schema_registry_client,
                                conf={"validate": True, "auto.register.schemas": True})
string_serializer = StringSerializer('utf_8')

p = Producer({
    'bootstrap.servers': os.environ.get(
        'BOOTSTRAP_SERVERS', 'kafka-1:9092,kafka-2:9092,kafka-3:9092'
    ),
    'acks': 'all',
    'enable.idempotence': True,
    'linger.ms': 5,
    'message.timeout.ms': 30000,
})

SENSOR_AMOUNT = 5
INTERVAL_SECONDS = float(os.environ.get('GENERATOR_INTERVAL', '0.2'))
SUMMARY_INTERVAL_SECONDS = float(os.environ.get('SUMMARY_INTERVAL', '2'))

sent_total = 0
delivered_total = 0
delivery_failures = 0
last_sequence = 0
last_summary_at = 0.0


def delivery_report(err, msg):
    """Called once for each message produced to indicate delivery result.
    Triggered by poll() or flush()."""
    global delivered_total, delivery_failures
    if err is not None:
        delivery_failures += 1
        print(f'Message delivery failed: {err}')
    else:
        delivered_total += 1


def log_summary(force: bool = False):
    global last_summary_at
    now = time.monotonic()
    if not force and (now - last_summary_at) < SUMMARY_INTERVAL_SECONDS:
        return
    last_summary_at = now
    print(
        f'Sent total={sent_total} delivered={delivered_total} '
        f'failed={delivery_failures} last_sequence={last_sequence}',
        flush=True,
    )


def sensor_generator(sensor_amount: int = SENSOR_AMOUNT):
    global last_sequence
    sensor_data = []
    for sensor_id in range(sensor_amount):
        last_sequence += 1
        sensor_data.append({
            "event_id": str(uuid.uuid4()),
            "sequence": last_sequence,
            "sensor_id": sensor_id,
            "time": dt.datetime.now(dt.timezone.utc).isoformat(),
            "temperature": random.randint(50, 85),
        })
    return sensor_data


def produce_sensor(sensor: dict):
    global sent_total
    key = string_serializer(str(sensor["sensor_id"]))
    value = json_serializer(sensor, SerializationContext('events', MessageField.VALUE))
    while True:
        try:
            p.produce(
                topic='events',
                key=key,
                value=value,
                callback=delivery_report,
            )
            sent_total += 1
            return
        except BufferError:
            p.poll(0.1)


def handle_shutdown(signum, frame):
    raise KeyboardInterrupt


signal.signal(signal.SIGTERM, handle_shutdown)
signal.signal(signal.SIGINT, handle_shutdown)

try:
    while True:
        for sensor in sensor_generator():
            # Trigger any available delivery report callbacks from previous produce() calls
            p.poll(0)
            produce_sensor(sensor)

        # Wait for any outstanding messages to be delivered and report failures.
        pending = p.flush(timeout=30)
        if pending:
            raise RuntimeError(f'{pending} message(s) still pending after flush timeout')
        if delivery_failures:
            raise RuntimeError(f'{delivery_failures} message(s) failed during delivery')
        log_summary()
        time.sleep(INTERVAL_SECONDS)
except KeyboardInterrupt:
    print('Shutting down producer...')
finally:
    pending = p.flush(timeout=30)
    if pending:
        print(f'Warning: {pending} message(s) still pending on shutdown')
    log_summary(force=True)
