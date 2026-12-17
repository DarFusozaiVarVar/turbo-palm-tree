"""Send an intentionally invalid event to the `events` topic (poison pill)."""
import os

from confluent_kafka import Producer

p = Producer({
    'bootstrap.servers': os.environ.get(
        'BOOTSTRAP_SERVERS', 'kafka-1:9092,kafka-2:9092,kafka-3:9092'
    )
})


def delivery_report(err, msg):
    if err is not None:
        print(f'Poison message delivery failed: {err}')
    else:
        print(f'Poison message delivered to {msg.topic()} [{msg.partition()}]')


# Violates the Sensor schema (negative sensor_id, bad time, out-of-range temperature)
p.produce(
    topic='events',
    key=b'poison',
    value=b'{"sensor_id": -1, "time": "not-a-timestamp", "temperature": 99999}',
    callback=delivery_report,
)
p.flush()
