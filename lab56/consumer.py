import json
import logging
import os
import signal
import time
import uuid
from datetime import datetime

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("processor")

BOOTSTRAP = os.environ.get(
    "BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"
)
SOURCE_TOPIC = os.environ.get("SOURCE_TOPIC", "events")
DLQ_TOPIC = os.environ.get("DLQ_TOPIC", "events.dlq")
GROUP_ID = os.environ.get("GROUP_ID", "processor")
BATCH_SIZE = max(1, int(os.environ.get("BATCH_SIZE", "100")))
POLL_TIMEOUT = float(os.environ.get("POLL_TIMEOUT", "1.0"))
MAX_RETRIES = max(0, int(os.environ.get("MAX_RETRIES", "3")))
RETRY_BASE_DELAY = float(os.environ.get("RETRY_BASE_DELAY", "0.1"))
STATS_INTERVAL = float(os.environ.get("STATS_INTERVAL", "5"))

DB_CONFIG = {
    "host": os.environ.get("POSTGRES_HOST", "postgres"),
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


stats = {
    "received": 0,
    "unique_processed": 0,
    "duplicates_suppressed": 0,
    "dlq": 0,
    "transient_retries": 0,
}
last_stats_at = 0.0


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
    "session.timeout.ms": int(os.environ.get("SESSION_TIMEOUT_MS", "6000")),
    "heartbeat.interval.ms": int(os.environ.get("HEARTBEAT_INTERVAL_MS", "2000")),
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

    event_id = data.get("event_id")
    if not isinstance(event_id, str):
        raise PoisonPillError("Missing or invalid event_id")
    try:
        uuid.UUID(event_id)
    except (ValueError, AttributeError, TypeError) as exc:
        raise PoisonPillError(f"Invalid event_id: {exc}") from exc

    sequence = data.get("sequence")
    if (
        not isinstance(sequence, int)
        or isinstance(sequence, bool)
        or sequence < 1
    ):
        raise PoisonPillError("Invalid sequence")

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
        "event_id": event_id,
        "sequence": sequence,
        "sensor_id": sensor_id,
        "time": parsed_time,
        "temperature": float(temperature),
    }


def to_dlq(msg, err: Exception, attempts: int):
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
        ("dlq.attempts", str(attempts).encode("utf-8")),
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


def bump_accounting(cur, name: str, delta: int = 1):
    cur.execute(
        """
        UPDATE pipeline_accounting
        SET value = value + %s, updated_at = NOW()
        WHERE name = %s
        """,
        (delta, name),
    )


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
    """Insert event idempotently; return (inserted, aggregate)."""
    try:
        with psycopg.connect(**DB_CONFIG) as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO sensor_events (
                    event_id, sequence, sensor_id, event_time, temperature,
                    kafka_topic, kafka_partition, kafka_offset
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                RETURNING id
                """,
                (
                    event["event_id"],
                    event["sequence"],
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
                bump_accounting(cur, "duplicates_suppressed")
                return False, None

            aggregate = update_cumulative_sensor_info(cur, event)
            bump_accounting(cur, "unique_processed")
            return True, aggregate
    except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
        raise TransientError(f"Postgres unavailable: {exc}") from exc
    except psycopg.DataError as exc:
        raise PoisonPillError(f"Invalid data for sink: {exc}") from exc


def record_dlq_accounting():
    try:
        with psycopg.connect(**DB_CONFIG) as conn, conn.cursor() as cur:
            bump_accounting(cur, "dlq_messages")
    except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
        log.warning("Could not persist DLQ counter: %s", exc)


def log_stats(force: bool = False):
    global last_stats_at
    now = time.monotonic()
    if not force and (now - last_stats_at) < STATS_INTERVAL:
        return
    last_stats_at = now
    log.info(
        "Stats: received=%d unique_processed=%d duplicates_suppressed=%d "
        "dlq=%d transient_retries=%d",
        stats["received"],
        stats["unique_processed"],
        stats["duplicates_suppressed"],
        stats["dlq"],
        stats["transient_retries"],
    )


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


def send_to_dlq(msg, err: Exception, attempts: int):
    to_dlq(msg, err, attempts)
    stats["dlq"] += 1
    record_dlq_accounting()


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

        stats["received"] += 1
        try:
            event = validate(msg.value())
            key_sensor_id = parse_sensor_key(msg.key())
            if key_sensor_id != event["sensor_id"]:
                raise PoisonPillError(
                    f"Kafka key sensor_id={key_sensor_id} does not match "
                    f"payload sensor_id={event['sensor_id']}"
                )
        except PoisonPillError as exc:
            log.warning(
                "Poison message %s[%s]@%s -> DLQ (attempts=1): %s",
                msg.topic(), msg.partition(), msg.offset(), exc,
            )
            send_to_dlq(msg, exc, attempts=1)
            offsets[(msg.topic(), msg.partition())] = msg.offset() + 1
            continue

        for attempt in range(MAX_RETRIES + 1):
            attempts_used = attempt + 1
            try:
                inserted, _aggregate = write_to_sink(event, msg)
                if inserted:
                    stats["unique_processed"] += 1
                else:
                    # Redelivered record/event_id already stored: do not count twice.
                    stats["duplicates_suppressed"] += 1
                break
            except PoisonPillError as exc:
                log.warning(
                    "Permanent sink error %s[%s]@%s -> DLQ (attempts=%d): %s",
                    msg.topic(), msg.partition(), msg.offset(),
                    attempts_used, exc,
                )
                send_to_dlq(msg, exc, attempts=attempts_used)
                break
            except TransientError as exc:
                if attempt < MAX_RETRIES:
                    stats["transient_retries"] += 1
                    delay = RETRY_BASE_DELAY * (2 ** attempt)
                    log.warning(
                        "Transient sink error %s[%s]@%s "
                        "(attempt %d/%d, retry in %.2fs): %s",
                        msg.topic(), msg.partition(), msg.offset(),
                        attempts_used, MAX_RETRIES + 1, delay, exc,
                    )
                    time.sleep(delay)
                else:
                    log.error(
                        "Sink unavailable %s[%s]@%s -> DLQ "
                        "(attempts=%d): %s",
                        msg.topic(), msg.partition(), msg.offset(),
                        attempts_used, exc,
                    )
                    send_to_dlq(msg, exc, attempts=attempts_used)

        offsets[(msg.topic(), msg.partition())] = msg.offset() + 1
        log_stats()

    commit_offsets(offsets)


def handle_sigterm(signum, frame):
    raise KeyboardInterrupt


signal.signal(signal.SIGTERM, handle_sigterm)
signal.signal(signal.SIGINT, handle_sigterm)

consumer.subscribe([SOURCE_TOPIC])

try:
    while True:
        messages = consumer.consume(
            num_messages=BATCH_SIZE,
            timeout=POLL_TIMEOUT,
        )
        if not messages:
            log_stats()
            continue
        process_batch(messages)
except KeyboardInterrupt:
    log.info("Shutting down processor")
finally:
    log_stats(force=True)
    dlq_producer.flush()
    consumer.close()
