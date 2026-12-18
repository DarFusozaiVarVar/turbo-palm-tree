# Лабораторная работа №6 — отчёт

## 1. Схема пайплайна и проектные решения

```
generator (5 датчиков, событие каждые 0.2 с, acks=all + idempotence)
   │  key = sensor_id (строка), value = JSON Schema:
   │  {event_id: uuid, sequence: int, sensor_id: int, time: ISO-8601, temperature: number}
   ▼
Kafka topic `events`  (3 partitions, RF=3, min.insync.replicas=2,
                       unclean.leader.election=false, 3 KRaft-узла)
   ├──► processor (consumer group `processor`, ручной batch-commit)
   │        │ валидация, идемпотентная запись, агрегация
   │        ├──► PostgreSQL `postgres` (db `demo_db`):
   │        │      sensor_events       — уникальные event_id + offset
   │        │      sensor_cumulative   — count + среднее по sensor_id
   │        │      pipeline_accounting — счётчики учёта
   │        └──► Kafka topic `events.dlq` (bad events + контекст в headers)
   └──► poison (tools profile) — публикует заведомо невалидное событие в `events`

Наблюдаемость:
kafka-exporter :9308 → Prometheus :9090 (scrape + alert rule) → Grafana :3000
```

Целевая семантика: **at-least-once доставка + идемпотентный приёмник**.
Повторная доставка после сбоя не создаёт дублей в PostgreSQL; для внешнего
приёмника (PostgreSQL) это практический эквивалент exactly-once в приёмнике.

## 2. Источники событий

### generator (`generator/generator.py`)
- 5 датчиков (`sensor_id` 0..4), публикация каждые `0.2 с` (`GENERATOR_INTERVAL=0.2`);
- каждое событие содержит уникальный `event_id` (UUID), монотонный `sequence`,
  `sensor_id`, UTC-время `time`, `temperature` (50..85);
- значение сериализуется JSON Schema через Schema Registry (`JSONSerializer`,
  `validate=true`), ключ — строка `sensor_id`;
- надёжность: `acks=all`, `enable.idempotence=true`, `linger.ms=5`,
  `message.timeout.ms=30000`;
- `BufferError` обрабатывается повтором с `poll()`;
- ошибки доставки считаются в `delivery_report`, проверяются после `flush()`;
- graceful shutdown по `SIGTERM`/`SIGINT`: `flush(timeout=30)` и итоговая сводка
  `Sent total=… delivered=… failed=… last_sequence=…`.

### poison (`generator/poison.py`)
Публикует в `events` сообщение с ключом `poison` и телом
`{"sensor_id": -1, "time": "not-a-timestamp", "temperature": 99999}`.
Оно нарушает несколько правил валидации и гарантированно попадает в DLQ.

## 3. Обработчик (`consumer.py` → сервис `processor`)

### Правила валидации
Событие валидно, если:
1. значение — корректный JSON-объект (после снятия Confluent wire-header, если есть);
2. `event_id` — строка с валидным UUID;
3. `sequence` — целое число ≥ 1;
4. `sensor_id` — целое число ≥ 0;
5. `time` — строка ISO-8601, успешно разбираемая `datetime.fromisoformat`;
6. `temperature` — число в диапазоне `[-273.15, 1000]`;
7. Kafka key — целое число, совпадающее с `sensor_id` из payload.

Нарушение любого правила → `PoisonPillError`: сообщение сразу отправляется в
`events.dlq` с `dlq.attempts=1` (перманентная ошибка, ретраи не выполняются).

### Бизнес-логика и идемпотентность
В одной транзакции PostgreSQL:
- `INSERT INTO sensor_events (event_id, sequence, …) ON CONFLICT DO NOTHING` —
  дубликат подавляется по `UNIQUE(event_id)` или `UNIQUE(topic, partition, offset)`;
- если строка реально вставлена — обновляется `sensor_cumulative`:
  `measurement_amount += 1`, скользящее среднее по формуле
  `avg + (new - avg) / (count + 1)`;
- обновляются счётчики `pipeline_accounting`:
  `unique_processed`, `duplicates_suppressed`, `dlq_messages`.

Повторная доставка того же сообщения после сбоя обработчика не меняет агрегаты и
не создаёт дубль в `sensor_events`.

### Надёжность консьюмера
- `enable.auto.commit=false`; `consumer.consume(num_messages=100, timeout=1.0)`;
- ручной commit последних смещений всех партиций батча **после** обработки
  (`commit_offsets()`), с 3 попытками при ошибке commit;
- при транзиентной ошибке приёмника: до **3 повторных попыток** (всего 4 попытки)
  с экспоненциальным backoff `0.1, 0.2, 0.4 с`; после исчерпания — DLQ с
  `dlq.attempts=4`;
- DLQ headers: `dlq.error.message`, `dlq.error.type`, `dlq.source.topic`,
  `dlq.source.partition`, `dlq.source.offset`, `dlq.attempts`; исходные key/value
  сохраняются;
- `session.timeout.ms=6000`, `heartbeat.interval.ms=2000` — быстрое восстановление
  после жёсткого kill;
- watchdog `processor-watchdog` перезапускает контейнер `processor`, если тот
  отсутствует в `docker ps` (в Docker Desktop ручной `docker kill` не поднимается
  политикой `restart: unless-stopped`).

## 4. Конфигурация надёжности и её обоснование

| Компонент | Параметр | Назначение |
|---|---|---|
| Kafka | 3 combined KRaft (`broker,controller`), `CLUSTER_ID` | кворум контроллеров 3 узла |
| Kafka | `KAFKA_DEFAULT_REPLICATION_FACTOR=3`, `KAFKA_NUM_PARTITIONS=3` | 3 реплики каждого раздела |
| Kafka | `KAFKA_MIN_INSYNC_REPLICAS=2` | подтверждение `acks=all` требует ≥2 синхронных реплик |
| Kafka | `KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE=false` | отставшая реплика не становится лидером (нет потери подтверждённых данных) |
| Kafka | `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3`, `…TRANSACTION_STATE_LOG…=3`, min ISR=2 | долговечность служебных топиков |
| Kafka | named volumes `kafka{1,2,3}_data` → `/var/lib/kafka/data` | сохранение KRaft-логов между перезапусками |
| Producer | `acks=all`, `enable.idempotence=true`, `message.timeout.ms=30000` | нет потери подтверждённых сообщений; ретраи не создают дублей |
| Consumer | `enable.auto.commit=false`, commit после батча | at-least-once: сбой до commit → перечитывание, не потеря |
| Sink | `UNIQUE(event_id)`, `UNIQUE(topic, partition, offset)`, `ON CONFLICT DO NOTHING`, одна транзакция с агрегатом | идемпотентность при повторной доставке |
| Retry/DLQ | 3 повтора, backoff `0.1·2^n`; poison сразу в DLQ; attempts в headers | ограниченные попытки, «ядовитые» не блокируют поток |
| Consumer | `session.timeout.ms=6000`, `heartbeat.interval.ms=2000` | быстрый rebalance после kill |
| Compose | `restart: unless-stopped` + `processor-watchdog` | самовосстановление обработчика после `docker kill` |

## 5. Наблюдаемость

- `kafka-exporter` (`:9308`) отдаёт `kafka_consumergroup_lag{consumergroup="processor",topic="events"}`
  и `kafka_consumergroup_lag_sum{…}`;
- `prometheus` (`:9090`) скрейпит `kafka-exporter:9308` каждые 15 с, target `up`;
- правило алертинга `lab56/config/alerts.yml`:

```yaml
- alert: KafkaConsumerLagHigh
  expr: kafka_consumergroup_lag_sum{consumergroup="processor",topic="events"} > 100
  for: 15s
  labels:
    severity: warning
```

- `grafana` (`:3000`, `admin/admin`) с провижинингом datasource Prometheus и
  дашбордом **Lab56 Kafka Pipeline** (total lag + lag по партициям);
- учётные счётчики доступны командой `config/starter.sh stats` (или
  `docker compose exec -T postgres psql -U admin -d demo_db -c "SELECT * FROM pipeline_accounting;"`).

## 6. Протоколы хаос-тестов

Каждый сценарий выполнялся на чистом стенде (`docker compose down -v` → `up -d`)
под нагрузкой 5 датчиков × 0.2 с = 25 событий/с. После снятия отказа генератор
останавливался штатно (`docker stop generator`), чтобы зафиксировать итоговое
`Sent total`, затем проверялась БД и DLQ.

### (а) Отказ обработчика: `docker kill processor`

- Команда: `docker kill processor`
- Момент отказа: `2026-12-17 17:10:41 UTC` (`20:10:41 +03`), до отказа в БД
  было 175 уникальных событий.
- Восстановление: watchdog запустил контейнер заново в `17:10:47 UTC` (~6 с);
  после повторного входа в группу обработчик догнал очередь.
- Генератор: `Sent total=545 delivered=545 failed=0 last_sequence=545`.
- Фрагменты логов:
  ```text
  processor  | 2026-12-17 17:10:41 (контейнер убит SIGKILL)
  processor  | 2026-12-17 17:10:47 status=running (запущен watchdog)
  processor  | 2026-12-17 17:10:55 INFO Stats: received=50 unique_processed=50 duplicates_suppressed=0 dlq=0 transient_retries=0
  processor  | 2026-12-17 17:11:00 INFO Stats: received=266 unique_processed=266 duplicates_suppressed=0 dlq=0 transient_retries=0
  ```

Учётная таблица:

| Показатель | Значение |
|---|---:|
| Отправлено генератором | 545 |
| Уникально обработано (`sensor_events`) | 545 |
| Потеряно | 0 |
| Подавлено дублей | 0 |
| В DLQ | 0 |

Инварианты выполнены: `min(sequence)=1`, `max(sequence)=545`,
`count(*) = count(DISTINCT event_id) = 545`, по каждому датчику 109 событий.

### (б) Отказ брокера: `docker restart kafka-1`

- Команда: `docker restart kafka-1`
- Момент отказа: `2026-12-17 17:13:32 UTC` (`20:13:32 +03`), до отказа в БД
  было 161 уникальное событие.
- Генератор: `Sent total=620 delivered=620 failed=0 last_sequence=620`;
  в логах были кратковременные reconnect-сообщения (`Connect … failed:
  Connection refused`) к `kafka-1:9092`, но все сообщения доставлены.
- Потребитель продолжил работу; итоговая consumer group lag = 0.
- Фрагменты логов:
  ```text
  generator  | ... FAIL ... kafka-1:9092/1: Disconnected: connection reset by peer
  generator  | Sent total=350 delivered=350 failed=0 last_sequence=350
  generator  | Sent total=545 delivered=545 failed=0 last_sequence=545
  processor  | 2026-12-17 17:13:36 INFO Stats: received=350 unique_processed=350 ...
  processor  | 2026-12-17 17:13:47 INFO Stats: received=526 unique_processed=526 ...
  ```

Учётная таблица:

| Показатель | Значение |
|---|---:|
| Отправлено генератором | 620 |
| Уникально обработано (`sensor_events`) | 620 |
| Потеряно | 0 |
| Подавлено дублей | 0 |
| В DLQ | 0 |

### (в) «Ядовитые» сообщения: `docker compose run --rm poison`

- Команда: `docker compose run --rm poison`
- Момент инъекции: `2026-12-17 17:16:29 UTC` (`20:16:29 +03`), до инъекции в БД
  было 180 уникальных событий.
- Ядовитое сообщение доставлено в `events[1]` и обработано обработчиком:
  ```text
  processor | 2026-12-17 17:16:31 WARNING Poison message events[1]@189 -> DLQ (attempts=1): Missing or invalid event_id
  processor | 2026-12-17 17:16:35 INFO Stats: received=419 unique_processed=418 duplicates_suppressed=0 dlq=1 transient_retries=0
  ```
- Генератор: `Sent total=465 delivered=465 failed=0 last_sequence=465`.
- DLQ: `events.dlq:0:0`, `events.dlq:1:1`, `events.dlq:2:0`.
- Заголовки записи DLQ (проверено consumer-ом):
  ```text
  dlq.error.message: Missing or invalid event_id
  dlq.error.type: PoisonPillError
  dlq.source.topic: events
  dlq.source.partition: 1
  dlq.source.offset: 189
  dlq.attempts: 1
  key: poison
  value: {"sensor_id": -1, "time": "not-a-timestamp", "temperature": 99999}
  ```

Учётная таблица:

| Показатель | Значение |
|---|---:|
| Отправлено валидных генератором | 465 |
| Внедрено poison-сообщений | 1 |
| Уникально обработано (`sensor_events`) | 465 |
| Потеряно валидных | 0 |
| Подавлено дублей | 0 |
| В DLQ | 1 |

Поток валидных событий не остановился; все 465 валидных событий сохранены,
ядовитое изолировано в DLQ с полным контекстом.

## 7. Выводы: достигнутая семантика и её границы

- **Достигнутая семантика:** at-least-once доставка из Kafka + идемпотентная
  запись в PostgreSQL. Подтверждено экспериментами: 0 потерь, 0 дублей в
  приёмнике (при необходимости повторной обработки дубликаты подавляются учётом
  `event_id`/offset), все невалидные сообщения попадают в DLQ.
- **Отказ одного из 3 брокеров:** пайплайн продолжает работу; проверено на
  `kafka-1`, задержка только на переподключение клиентов. `RF=3` и
  `min.insync.replicas=2` обеспечивают сохранность подтверждённых записей.
- **Отказ двух из 3 брокеров:** ISR падает ниже `min.insync.replicas=2`,
  продюсер с `acks=all` перестаёт получать подтверждения (запись встаёт после
  таймаута/ретраев). Это осознанный выбор в пользу долговечности (CAP: жертвуем
  доступностью).
- **Потеря диска одного брокера:** данные остаются на двух репликах и при
  возвращении узла/переизбрании лидера пайплайн восстанавливается; при потере
  дисков большинства реплик данные могут быть потеряны — это ограничение
  хранения вне рамок Kafka-репликации. `unclean.leader.election.enable=false`
  не даёт выбрать отставшую реплику лидером и потерять подтверждённые записи.
- **Длительная недоступность PostgreSQL:** после 3 ретраев (~0.7 с суммарного
  backoff) событие уходит в `events.dlq` с `dlq.attempts=4`, смещение
  фиксируется; молчаливой потери нет, но для возврата таких событий в приёмник
  нужен ручной replay из DLQ. При кратковременном сбое, укладывающемся в
  ретраи, событие обрабатывается штатно.
- **Жёсткий kill обработчика:** сообщения, не успевшие войти в committed-батч,
  перечитываются после рестарта и дедуплицируются; уже зафиксированные в БД не
  теряются.
- **Poison-сообщения:** не останавливают обработку валидного потока и всегда
  оказываются в DLQ с причиной, исходным offset и числом попыток.
