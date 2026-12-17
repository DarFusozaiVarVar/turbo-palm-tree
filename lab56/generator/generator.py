from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.serialization import StringSerializer, SerializationContext, MessageField
import random
import datetime as dt
import os
import time

schema_str = """
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "Sensor",
  "type": "object",
  "properties": {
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

# The schema is registered and validated automatically on produce.
schema_registry_client = SchemaRegistryClient(
    {'url': os.environ.get('SCHEMA_REGISTRY_URL', 'http://schema-registry:8081')}
)
json_serializer = JSONSerializer(schema_str, schema_registry_client,
                                conf={"validate": True, "auto.register.schemas": True})
string_serializer = StringSerializer('utf_8')

p = Producer({
    'bootstrap.servers': os.environ.get(
        'BOOTSTRAP_SERVERS', 'kafka-1:9092,kafka-2:9092,kafka-3:9092'
    )
})


def delivery_report(err, msg):
    """Called once for each message produced to indicate delivery result.
    Triggered by poll() or flush()."""
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

def sensor_generator(sensor_amount: int = 5):
    sensor_data = []
    for i in range(sensor_amount):
        sensor_data.append({
        "sensor_id": i,
        "time": dt.datetime.now(dt.timezone.utc).isoformat(),
        "temperature": random.randint(50, 85)
        }   )
    return sensor_data

INTERVAL_SECONDS = float(os.environ.get('GENERATOR_INTERVAL', '5'))

try:
    while True:
        sensor_data = sensor_generator()
        for sensor in sensor_data:
            # Trigger any available delivery report callbacks from previous produce() calls
            p.poll(0)

            # Asynchronously produce a message. The delivery report callback will
            # be triggered from the call to poll() above, or flush() below, when the
            # message has been successfully delivered or failed permanently.
            p.produce(
                topic='events',
                key=string_serializer(str(sensor["sensor_id"])),
                value=json_serializer(sensor, SerializationContext('events', MessageField.VALUE)),
                callback=delivery_report,
            )

        # Wait for any outstanding messages to be delivered and delivery report
        # callbacks to be triggered.
        p.flush()
        time.sleep(INTERVAL_SECONDS)
except KeyboardInterrupt:
    p.flush()