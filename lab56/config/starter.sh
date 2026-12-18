#!/usr/bin/env bash

set -Eeuo pipefail
export LC_ALL=C

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/docker-compose.yaml"
SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
KAFKA_EXPORTER_URL="${KAFKA_EXPORTER_URL:-http://localhost:9308/metrics}"
PROMETHEUS_URL="${PROMETHEUS_URL:-http://localhost:9090}"
GRAFANA_URL="${GRAFANA_URL:-http://localhost:3000}"
POSTGRES_PORT="${POSTGRES_PORT:-5432}"
POSTGRES_DB="${POSTGRES_DB:-demo_db}"
POSTGRES_USER="${POSTGRES_USER:-admin}"
GROUP_ID="${GROUP_ID:-processor}"
SOURCE_TOPIC="${SOURCE_TOPIC:-events}"
ARTIFACTS_DIR="${ARTIFACTS_DIR:-$ROOT_DIR/artifacts}"
LOG_FILE=""

dc(){
    docker compose -f "$COMPOSE_FILE" "$@"
}

# Container paths like /opt/kafka/... must not be rewritten by Git Bash/MSYS.
# Do NOT use MSYS_NO_PATHCONV: it also disables conversion of the -f compose path.
dc_kafka(){
    MSYS2_ARG_CONV_EXCL='/opt/kafka/' dc exec -T kafka-1 "$@"
}

# Mirror the complete output of every command to lab56/artifacts/<timestamp>_<command>.log.
# The file copy has ANSI color codes stripped; the console keeps colors.
start_artifact_log() {
    local command="$1" safe ts
    shift || true
    safe="$(printf '%s' "$command" | tr -c 'A-Za-z0-9_.-' '_')"
    ts="$(date +%Y%m%d-%H%M%S)"
    if mkdir -p "$ARTIFACTS_DIR" 2>/dev/null; then
        LOG_FILE="$ARTIFACTS_DIR/${ts}_${safe}.log"
        exec > >(tee >(sed -u $'s/\x1b\\[[0-9;]*m//g' >> "$LOG_FILE")) 2>&1
        printf '\n===== %s | command: %s %s =====\n' \
            "$(date '+%Y-%m-%d %H:%M:%S')" "$command" "$*"
        printf 'Artifact log: %s\n' "$LOG_FILE"
    else
        warn "Could not create artifacts directory: $ARTIFACTS_DIR (continuing without file logging)"
    fi
}

log()  { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
ok()   { printf '\033[1;32m[OK]\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[WARN]\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31m[FAIL]\033[0m %s\n' "$*" >&2; }

need() {
    command -v "$1" >/dev/null 2>&1 || {
        fail "Required command '$1' is not installed."
        exit 1
    }
}

check_docker() {
    need docker
    if ! docker info >/dev/null 2>&1; then
        fail "Docker daemon is not running."
        exit 1
    fi
    if ! docker compose version >/dev/null 2>&1; then
        fail "Docker Compose v2 is required ('docker compose')."
        exit 1
    fi
}

print_endpoints() {
    cat <<EOF

  Schema Registry   : $SCHEMA_REGISTRY_URL
  Kafka Exporter    : $KAFKA_EXPORTER_URL
  Prometheus        : $PROMETHEUS_URL
  Grafana           : $GRAFANA_URL  (admin / admin)
  Postgres          : localhost:$POSTGRES_PORT  (db=$POSTGRES_DB, user=$POSTGRES_USER)
  Kafka (host)      : localhost:29092, localhost:39092, localhost:49092
  Kafka (internal)  : kafka-1:9092,kafka-2:9092,kafka-3:9092
  Source topic      : events (key = sensor_id, JSON with event_id + sequence)
  DLQ topic         : events.dlq
EOF
}

service_status() {
    local svc="$1" cid status
    cid="$(dc ps -q "$svc" 2>/dev/null || true)"
    if [ -z "$cid" ]; then
        echo "not-created"
        return
    fi
    status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null || echo unknown)"
    echo "$status"
}

wait_for_container_restart() {
    local name="$1" before="$2" timeout="${3:-30}" deadline state started
    deadline=$((SECONDS + timeout))
    while (( SECONDS < deadline )); do
        state="$(docker inspect -f '{{.State.Status}}' "$name" 2>/dev/null || echo missing)"
        started="$(docker inspect -f '{{.State.StartedAt}}' "$name" 2>/dev/null || true)"
        if [ "$state" = "running" ] && [ -n "$started" ] && [ "$started" != "$before" ]; then
            ok "$name is running again (started at $started)"
            return 0
        fi
        sleep 1
    done
    fail "$name did not restart within ${timeout}s (state: $state)"
    return 1
}

wait_for_health() {
    local svc="$1" timeout="${2:-120}" deadline status
    deadline=$((SECONDS + timeout))
    log "Waiting for $svc to become healthy..."
    while (( SECONDS < deadline )); do
        status="$(service_status "$svc")"
        case "$status" in
            healthy|running)
                ok "$svc is $status"
                return 0
                ;;
        esac
        sleep 2
    done
    fail "$svc did not become healthy within ${timeout}s (status: $(service_status "$svc"))"
    return 1
}

wait_for_cluster() {
    local timeout="${1:-300}" deadline
    deadline=$((SECONDS + timeout))
    log "Waiting for the Kafka broker cluster..."
    while (( SECONDS < deadline )); do
        if dc_kafka /opt/kafka/bin/kafka-broker-api-versions.sh \
            --bootstrap-server kafka-1:9092 >/dev/null 2>&1; then
            ok "Kafka cluster is ready"
            return 0
        fi
        sleep 2
    done
    fail "Kafka cluster did not become ready within ${timeout}s"
    return 1
}

db_value() {
    dc exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc "$1" 2>/dev/null || true
}

topic_total_offsets() {
    local topic="$1" raw total
    raw="$(dc_kafka /opt/kafka/bin/kafka-get-offsets.sh \
        --bootstrap-server kafka-1:9092 --topic "$topic" 2>/dev/null || true)"
    total="$(printf '%s\n' "$raw" | awk -F: 'NF >= 3 { s += $3 } END { print s + 0 }')"
    printf '%s' "$total"
}

show_consumer_group() {
    local group="${1:-$GROUP_ID}"
    log "Consumer group '$group' — state"
    dc_kafka /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server kafka-1:9092 --describe --group "$group" --state || true
    log "Consumer group '$group' — members"
    dc_kafka /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server kafka-1:9092 --describe --group "$group" --members --verbose || true
    log "Consumer group '$group' — offsets & lag"
    dc_kafka /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server kafka-1:9092 --describe --group "$group" || true
}

usage() {
    cat <<EOF
Usage: $(basename "$0") <command> [args]

Commands:
  up|init|start                 Build and start the lab56 stack
  status|ps                     Show container status
  logs [service...]             Follow container logs
  stats|accounting              Show pipeline accounting from PostgreSQL
  poison|send_poison|sp         Send a poison message to events

  --- Minimal demonstration commands ---
  producer-start                Start the generator (producer)
  producer-stop                 Gracefully stop the generator (producer)
  consumer-start                Start the processor consumer (group processor)
  consumer-stop                 Stop the processor consumer
  stream [seconds]              Show live message flow and aggregates (default 10s)
  aggregates | aggr             Show per-sensor aggregates and pipeline accounting
  consumer-restart              Restart the consumer in the same consumer group
  consumer-extra [N]            Start N extra consumer instance(s) in group processor
  consumer-extra-stop           Stop extra consumer instances

  processorkill|prockill|prk    Kill the processor (handler) container
  brokerkill|brokerrestart|brk [kafka-N]
                                Restart a Kafka broker under load (default: kafka-1)
  down|stop                     Stop the stack (keeps volumes)
  reset|clean                   Stop the stack and delete volumes
  help|-h|--help                Show this help
EOF
}

# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------

cmd_up() {
    check_docker
    log "Building images"
    dc build

    log "Starting the stack"
    dc up -d

    wait_for_cluster 300

    wait_for_health schema-registry 120
    wait_for_health postgres 120

    log "Cluster status"
    dc ps
    print_endpoints
    ok "Lab 56 stand is up"
}

cmd_status() {
    check_docker
    log "Cluster status"
    dc --profile extra ps
}

cmd_logs() {
    check_docker
    if [ "$#" -gt 0 ]; then
        dc logs -f "$@"
    else
        dc logs -f
    fi
}

cmd_stats() {
    check_docker
    log "Pipeline accounting (PostgreSQL)"
    dc exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
        "SELECT name, value FROM pipeline_accounting ORDER BY name;"
    dc exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
        "SELECT count(*) AS total_rows, count(DISTINCT event_id) AS unique_event_ids, min(sequence) AS min_sequence, max(sequence) AS max_sequence FROM sensor_events;"
    log "DLQ offsets"
    local topics
    topics="$(dc_kafka /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server kafka-1:9092 --list 2>/dev/null || true)"
    if printf '%s\n' "$topics" | grep -Fxq "events.dlq"; then
        dc_kafka /opt/kafka/bin/kafka-get-offsets.sh \
            --bootstrap-server kafka-1:9092 --topic events.dlq
    else
        warn "Topic events.dlq does not exist yet (no DLQ messages so far)"
    fi
}

cmd_producer_start() {
    check_docker
    log "Starting producer (generator) -> topic $SOURCE_TOPIC"
    dc up -d generator
    sleep 2
    dc logs --tail 4 generator || true
    ok "Producer is running: 5 sensors every 0.2s"
}

cmd_producer_stop() {
    check_docker
    log "Stopping producer (generator) gracefully"
    dc stop generator
    dc logs --tail 4 generator || true
    ok "Producer stopped"
}

cmd_consumer_start() {
    check_docker
    log "Starting consumer (processor, group $GROUP_ID)"
    dc up -d --no-deps processor processor-watchdog
    wait_for_health processor 60
    sleep 3
    show_consumer_group "$GROUP_ID"
    ok "Consumer is running in group '$GROUP_ID'"
}

cmd_consumer_stop() {
    check_docker
    log "Stopping consumer (processor + watchdog)"
    dc stop processor-watchdog
    dc stop processor
    ok "Consumer stopped — producer keeps publishing to topic $SOURCE_TOPIC, DB aggregates stop changing"
}

cmd_consumer_restart() {
    check_docker
    log "Consumer group '$GROUP_ID' BEFORE restart"
    show_consumer_group "$GROUP_ID"
    log "Restarting consumer container processor (graceful stop/start in the same group)"
    docker restart processor
    dc up -d --no-deps processor-watchdog
    sleep 4
    log "Consumer group '$GROUP_ID' AFTER restart"
    show_consumer_group "$GROUP_ID"
    ok "Consumer restarted inside the same consumer group '$GROUP_ID'"
}

cmd_consumer_extra() {
    check_docker
    local count="${1:-1}"
    case "$count" in
        ''|*[!0-9]*)
            fail "Invalid instance count '$count' (expected integer >= 1)"
            exit 2
            ;;
    esac
    if (( count < 1 )); then
        fail "Invalid instance count '$count' (expected integer >= 1)"
        exit 2
    fi
    log "Starting $count additional consumer instance(s) in group $GROUP_ID"
    dc --profile extra up -d --no-deps --scale processor-extra="$count" processor-extra
    sleep 6
    show_consumer_group "$GROUP_ID"
    ok "Additional consumer(s) joined group '$GROUP_ID' — partitions were rebalanced"
}

cmd_consumer_extra_stop() {
    check_docker
    log "Stopping additional consumer instance(s)"
    dc --profile extra rm -sf processor-extra
    sleep 4
    show_consumer_group "$GROUP_ID"
    ok "Additional consumer(s) removed — group '$GROUP_ID' is back to the base consumer(s)"
}

cmd_aggregates() {
    check_docker
    log "Per-sensor aggregates (PostgreSQL sensor_cumulative)"
    dc exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
        "SELECT sensor_id, measurement_amount AS events, round(temperature_average::numeric, 2) AS avg_temperature, updated_at FROM sensor_cumulative ORDER BY sensor_id;"
    cmd_stats
}

cmd_stream() {
    check_docker
    local seconds="${1:-10}"
    case "$seconds" in
        ''|*[!0-9]*)
            fail "Invalid duration '$seconds' (expected integer seconds >= 1)"
            exit 2
            ;;
    esac
    if (( seconds < 1 )); then
        fail "Invalid duration '$seconds' (expected integer seconds >= 1)"
        exit 2
    fi
    log "Live message flow for ${seconds}s (Kafka offsets/lag vs PostgreSQL)"
    local prev_ev prev_rows ev lag rows unique dlq dups sample
    local delta_ev delta_rows deadline now metrics_url="$KAFKA_EXPORTER_URL"
    metrics_url="${metrics_url%/metrics}/metrics"

    prev_ev="$(curl -fsS --max-time 5 "$metrics_url" 2>/dev/null \
        | awk '/^kafka_topic_partition_current_offset\{/ && /topic="events"/ { s += $NF } END { print s + 0 }')"
    prev_ev="${prev_ev:-0}"
    sample="$(docker exec postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -F'|' -c \
        "SELECT (SELECT count(*) FROM sensor_events), (SELECT value FROM pipeline_accounting WHERE name='unique_processed'), (SELECT value FROM pipeline_accounting WHERE name='dlq_messages'), (SELECT value FROM pipeline_accounting WHERE name='duplicates_suppressed');" 2>/dev/null || true)"
    IFS='|' read -r rows unique dlq dups <<< "$sample" || true
    prev_rows="${rows:-0}"

    deadline=$((SECONDS + seconds))
    printf '%-19s %10s %7s %9s %7s %9s %8s %5s %5s\n' \
        "time" "events_end" "+ev" "db_rows" "+rows" "unique" "dups" "dlq" "lag"
    while (( SECONDS < deadline )); do
        sleep 2
        now="$(date '+%Y-%m-%d %H:%M:%S')"
        read -r ev lag < <(curl -fsS --max-time 5 "$metrics_url" 2>/dev/null | awk '
            /^kafka_topic_partition_current_offset\{/ && /topic="events"/ { ev += $NF }
            /^kafka_consumergroup_lag_sum\{/ && /consumergroup="processor"/ && /topic="events"/ { lag = $NF }
            END { print ev + 0, lag + 0 }') || true
        ev="${ev:-0}"; ev="${ev%.*}"; lag="${lag:-0}"; lag="${lag%.*}"
        sample="$(docker exec postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -F'|' -c \
            "SELECT (SELECT count(*) FROM sensor_events), (SELECT value FROM pipeline_accounting WHERE name='unique_processed'), (SELECT value FROM pipeline_accounting WHERE name='dlq_messages'), (SELECT value FROM pipeline_accounting WHERE name='duplicates_suppressed');" 2>/dev/null || true)"
        IFS='|' read -r rows unique dlq dups <<< "$sample" || true
        rows="${rows:-0}"; unique="${unique:-0}"; dlq="${dlq:-0}"; dups="${dups:-0}"
        delta_ev=$((ev - prev_ev))
        delta_rows=$((rows - prev_rows))
        printf '%-19s %10s %+7s %9s %+7s %9s %8s %5s %5s\n' \
            "$now" "$ev" "$delta_ev" "$rows" "$delta_rows" "$unique" "$dups" "$dlq" "$lag"
        prev_ev="$ev"
        prev_rows="$rows"
    done
    log "Latest events (PostgreSQL)"
    docker exec postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
        "SELECT event_time, sensor_id, temperature, sequence FROM sensor_events ORDER BY id DESC LIMIT 5;" 2>/dev/null || true
    log "Per-sensor aggregates"
    docker exec postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
        "SELECT sensor_id, measurement_amount AS events, round(temperature_average::numeric, 2) AS avg_temperature FROM sensor_cumulative ORDER BY sensor_id;" 2>/dev/null || true
    log "Pipeline accounting"
    docker exec postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c \
        "SELECT name, value FROM pipeline_accounting ORDER BY name;" 2>/dev/null || true
}

cmd_poison() {
    check_docker
    log "Sending poison message to events"
    dc --profile tools run --rm --build poison
    ok "Poison message sent (check processor logs and events.dlq)"
    sleep 4
    cmd_stats
}

cmd_processorkill() {
    check_docker
    local started_before
    started_before="$(docker inspect -f '{{.State.StartedAt}}' processor 2>/dev/null || true)"
    log "Killing processor (handler) container"
    docker kill processor
    ok "processor killed — watchdog restarts it; offsets are committed only after processing"
    wait_for_container_restart processor "$started_before" 30
    sleep 3
    cmd_stats
}

cmd_brokerkill() {
    check_docker
    local broker="${1:-kafka-1}"
    case "$broker" in
        kafka-1|kafka-2|kafka-3) ;;
        *)
            fail "Unknown broker '$broker'. Use kafka-1, kafka-2 or kafka-3."
            exit 2
            ;;
    esac
    log "Restarting Kafka broker $broker under load"
    docker restart "$broker"
    wait_for_cluster 60
    ok "$broker restarted — the remaining 2 brokers keep the KRaft quorum and ISR alive"
    sleep 2
    cmd_stats
}

cmd_down() {
    check_docker
    log "Stopping the stack"
    dc --profile extra down
    ok "Stack stopped"
}

cmd_reset() {
    check_docker
    log "Removing containers and volumes"
    dc --profile extra down -v --remove-orphans
    ok "Stack and volumes removed"
}

main() {
    local command="${1:-up}"
    shift || true

    if [ "$command" != "help" ] && [ "$command" != "-h" ] && [ "$command" != "--help" ]; then
        start_artifact_log "$command" "$@"
    fi

    case "$command" in
        up|init|start)             cmd_up "$@" ;;
        status|ps)                 cmd_status "$@" ;;
        logs)                      cmd_logs "$@" ;;
        stats|accounting)          cmd_stats "$@" ;;
        producer-start|producerstart) cmd_producer_start "$@" ;;
        producer-stop|producerstop)   cmd_producer_stop "$@" ;;
        consumer-start|consumerstart) cmd_consumer_start "$@" ;;
        consumer-stop|consumerstop)   cmd_consumer_stop "$@" ;;
        stream)                    cmd_stream "$@" ;;
        aggregates|aggr)           cmd_aggregates "$@" ;;
        consumer-restart|consumerrestart|restart-consumer) cmd_consumer_restart "$@" ;;
        consumer-extra|consumerextra|extra-consumer) cmd_consumer_extra "$@" ;;
        consumer-extra-stop|consumerextrastop|stop-extra-consumer) cmd_consumer_extra_stop "$@" ;;
        poison|send_poison|sp)     cmd_poison "$@" ;;
        processorkill|prockill|prk) cmd_processorkill "$@" ;;
        brokerkill|brokerrestart|brk) cmd_brokerkill "$@" ;;
        down|stop)                 cmd_down "$@" ;;
        reset|clean)               cmd_reset "$@" ;;
        help|-h|--help)            usage ;;
        *)
            fail "Unknown command: $command"
            usage
            exit 2
            ;;
    esac
}

main "$@"
