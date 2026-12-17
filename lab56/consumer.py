import json
import logging
import os
import signal
import time
from datetime import datetime

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("consumer")

BOOTSTRAP = os.environ.get(
    "BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"
)
SOURCE_TOPIC = os.environ.get("SOURCE_TOPIC", "events")
DLQ_TOPIC = os.environ.get("DLQ_TOPIC", "events.dlq")
GROUP_ID = os.environ.get("GROUP_ID", "processor")
BATCH_SIZE = max(1, int(os.environ.get("BATCH_SIZE", "100")))
POLL_TIMEOUT = float(os.environ.get("POLL_TIMEOUT", "1.0"))

DB_CONFIG = {
    "host": os.environ.get("POSTGRES_HOST", "processor"),
    "port": int(os.environ.get("POSTGRES_PORT", "5432")),
    "dbname": os.environ.get("POSTGRES_DB", "demo_db"),
    "user": os.environ.get("POSTGRES_USER", "admin"),
    "password": os.environ.get("POSTGRES_PASSWORD", "secretpassword"),
}

MAGIC_BYTE = 0
HEADER_LEN = 5  # magic byte + 4-byte schema id (Confluent wire format)


class TransientError(Exception):
    pass


class PoisonPillError(Exception):
    pass


dlq_producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "acks": "all",
    "enable.idempotence": True,
})

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "enable.auto.commit": False,  # фиксируем смещения вручную
    "auto.offset.reset": "earliest",
})


def decode_payload(raw_bytes: bytes) -> dict:
    """Strip Confluent Schema Registry header (if present) and parse JSON."""
    if not raw_bytes:
        raise PoisonPillError("Empty payload")

    payload = raw_bytes
    if len(payload) > HEADER_LEN and payload[0] == MAGIC_BYTE:
        payload = payload[HEADER_LEN:]

    try:
        data = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PoisonPillError(f"Malformed JSON: {exc}") from exc

    if not isinstance(data, dict):
        raise PoisonPillError("Payload must be a JSON object")
    return data


def validate(raw_bytes: bytes) -> dict:
    data = decode_payload(raw_bytes)

    sensor_id = data.get("sensor_id")
    if (
        not isinstance(sensor_id, int)
        or isinstance(sensor_id, bool)
        or sensor_id < 0
    ):
        raise PoisonPillError("Invalid sensor_id")

    event_time = data.get("time")
    if not isinstance(event_time, str) or len(event_time) < 20:
        raise PoisonPillError("Invalid time")
    try:
        parsed_time = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
    except ValueError as exc:
        raise PoisonPillError(f"Invalid time format: {exc}") from exc

    temperature = data.get("temperature")
    if (
        not isinstance(temperature, (int, float))
        or isinstance(temperature, bool)
        or not (-273.15 <= temperature <= 1000)
    ):
        raise PoisonPillError("Invalid temperature")

    return {
        "sensor_id": sensor_id,
        "time": parsed_time,
        "temperature": float(temperature),
    }


def to_dlq(msg, err: Exception):
    delivery_failed = None

    def on_delivery(delivery_err, _msg):
        nonlocal delivery_failed
        if delivery_err is not None:
            delivery_failed = KafkaException(f"DLQ write failed: {delivery_err}")

    headers = list(msg.headers() or [])
    headers.extend([
        ("dlq.error.message", str(err).encode("utf-8")),
        ("dlq.error.type", type(err).__name__.encode("utf-8")),
        ("dlq.source.topic", msg.topic().encode("utf-8")),
        ("dlq.source.partition", str(msg.partition()).encode("utf-8")),
        ("dlq.source.offset", str(msg.offset()).encode("utf-8")),
    ])

    dlq_producer.produce(
        topic=DLQ_TOPIC,
        key=msg.key(),      # Preserve original raw bytes
        value=msg.value(),  # Preserve original raw bytes
        headers=headers,
        on_delivery=on_delivery,
    )
    remaining = dlq_producer.flush(timeout=10)

    if delivery_failed:
        raise delivery_failed  # Не коммитим offset, если запись в DLQ не удалась
    if remaining > 0:
        raise KafkaException(f"DLQ flush timed out, {remaining} message(s) pending")


def parse_sensor_key(raw_key):
    """Kafka key is the sensor id as UTF-8 text (see generator.py)."""
    if raw_key is None:
        raise PoisonPillError("Missing Kafka key")
    try:
        return int(raw_key.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise PoisonPillError(f"Invalid Kafka key: {raw_key!r}") from exc


def update_cumulative_sensor_info(cur, event: dict):
    """Increment event count and running average for one sensor (by key)."""
    cur.execute(
        """
        INSERT INTO sensor_cumulative (
            sensor_id, measurement_amount, temperature_average, updated_at
        )
        VALUES (%s, 1, %s, NOW())
        ON CONFLICT (sensor_id) DO UPDATE SET
            measurement_amount = sensor_cumulative.measurement_amount + 1,
            temperature_average = sensor_cumulative.temperature_average
                + (EXCLUDED.temperature_average - sensor_cumulative.temperature_average)
                  / (sensor_cumulative.measurement_amount + 1),
            updated_at = NOW()
        RETURNING measurement_amount, temperature_average
        """,
        (event["sensor_id"], event["temperature"]),
    )
    return cur.fetchone()


def write_to_sink(event: dict, msg):
    try:
        with psycopg.connect(**DB_CONFIG) as conn, conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO sensor_events (
                        sensor_id, event_time, temperature,
                        kafka_topic, kafka_partition, kafka_offset
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (kafka_topic, kafka_partition, kafka_offset)
                    DO NOTHING
                    RETURNING id
                    """,
                (
                    event["sensor_id"],
                    event["time"],
                    event["temperature"],
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                ),
            )
            inserted = cur.fetchone()
            if inserted is None:
                # Redelivered Kafka record: event was already stored and counted.
                return None
            return update_cumulative_sensor_info(cur, event)
    except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
        raise TransientError(f"Postgres unavailable: {exc}") from exc
    except psycopg.DataError as exc:
        raise PoisonPillError(f"Invalid data for sink: {exc}") from exc


def commit_offsets(offsets: dict):
    """Commit next offsets for all partitions after a batch is processed."""
    if not offsets:
        return
    topic_partitions = [
        TopicPartition(topic, partition, next_offset)
        for (topic, partition), next_offset in offsets.items()
    ]
    for attempt in range(3):
        try:
            consumer.commit(offsets=topic_partitions, asynchronous=False)
            return
        except KafkaException as exc:
            log.error("Commit failed (attempt %d/3): %s", attempt + 1, exc)
            if attempt < 2:
                time.sleep(0.5 * (attempt + 1))


def process_batch(messages):
    offsets = {}
    for msg in messages:
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            log.error("Consumer error: %s", msg.error())
            continue

        try:
            event = validate(msg.value())
            key_sensor_id = parse_sensor_key(msg.key())
            if key_sensor_id != event["sensor_id"]:
                raise PoisonPillError(
                    f"Kafka key sensor_id={key_sensor_id} does not match "
                    f"payload sensor_id={event['sensor_id']}"
                )
        except PoisonPillError as exc:
            log.warning("Poison message %s[%s]@%s -> DLQ: %s",
                        msg.topic(), msg.partition(), msg.offset(), exc)
            to_dlq(msg, exc)
            offsets[(msg.topic(), msg.partition())] = msg.offset() + 1
            continue

        for attempt in range(3):
            try:
                aggregate = write_to_sink(event, msg)
                if aggregate is not None:
                    count, average = aggregate
                    log.info(
                        "Sensor %s: events=%s, avg_temperature=%.2f",
                        key_sensor_id, count, average,
                    )
                break
            except PoisonPillError as exc:
                log.warning("Permanent sink error %s[%s]@%s -> DLQ: %s",
                            msg.topic(), msg.partition(), msg.offset(), exc)
                to_dlq(msg, exc)
                break
            except TransientError as exc:
                if attempt == 2:
                    log.error("Sink unavailable %s[%s]@%s -> DLQ: %s",
                              msg.topic(), msg.partition(), msg.offset(), exc)
                    to_dlq(msg, exc)
                else:
                    time.sleep(0.1 * (2 ** attempt))
        offsets[(msg.topic(), msg.partition())] = msg.offset() + 1

    commit_offsets(offsets)


def handle_sigterm(signum, frame):
    raise KeyboardInterrupt


signal.signal(signal.SIGTERM, handle_sigterm)

consumer.subscribe([SOURCE_TOPIC])

try:
    while True:
        messages = consumer.consume(
            num_messages=BATCH_SIZE,
            timeout=POLL_TIMEOUT,
        )
        if not messages:
            continue
        process_batch(messages)
except KeyboardInterrupt:
    log.info("Shutting down consumer")
finally:
    dlq_producer.flush()
    consumer.close()
