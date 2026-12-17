#!/usr/bin/env bash

set -Eeuo pipefail
export LC_ALL=C

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/docker-compose.yaml"
SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
KAFKA_EXPORTER_URL="${KAFKA_EXPORTER_URL:-http://localhost:9308/metrics}"
POSTGRES_PORT="${POSTGRES_PORT:-5432}"
POSTGRES_DB="${POSTGRES_DB:-demo_db}"
POSTGRES_USER="${POSTGRES_USER:-admin}"

dc(){
    docker compose -f "$COMPOSE_FILE" "$@"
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
  Postgres          : localhost:$POSTGRES_PORT  (db=$POSTGRES_DB, user=$POSTGRES_USER)
  Kafka brokers     : kafka-1:9092,kafka-2:9092,kafka-3:9092 (inside compose network)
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
        if dc exec -T kafka-1 /opt/kafka/bin/kafka-broker-api-versions.sh \
            --bootstrap-server kafka-1:9092 >/dev/null 2>&1; then
            ok "Kafka cluster is ready"
            wait_for_health schema-registry "$timeout"
            wait_for_health processor "$timeout"
            return 0
        fi
        sleep 2
    done
    fail "Kafka cluster did not become ready within ${timeout}s"
    return 1
}

usage() {
    cat <<EOF
Usage: $(basename "$0") <command> [args]

Commands:
  up|init|start                 Build and start the lab56 stack
  status|ps                     Show container status
  logs [service...]             Follow container logs
  poison|send_poison|sp         Send a poison message to events
  processorkill|prockill|prk    Kill the Postgres processor container
  brokerkill|brk [kafka-N]      Kill a Kafka broker (default: kafka-1)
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

    log "Waiting for the kafka broker cluster"
    wait_for_cluster 300

    wait_for_health schema-registry 120
    wait_for_health processor 120

    log "Cluster status"
    dc ps
    print_endpoints
    ok "Lab 56 stand is up"
}

cmd_status() {
    check_docker
    log "Cluster status"
    dc ps
}

cmd_logs() {
    check_docker
    if [ "$#" -gt 0 ]; then
        dc logs -f "$@"
    else
        dc logs -f
    fi
}

cmd_poison() {
    check_docker
    log "Sending poison message to events"
    dc --profile tools run --rm --build poison
    ok "Poison message sent (check consumer logs and events.dlq)"
}

cmd_processorkill() {
    check_docker
    log "Killing processor (Postgres) container"
    dc kill processor
    ok "processor killed — restart policy will bring it back"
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
    log "Killing Kafka broker $broker"
    dc kill "$broker"
    ok "$broker killed — the remaining 2 brokers keep the KRaft quorum alive"
}

cmd_down() {
    check_docker
    log "Stopping the stack"
    dc down
    ok "Stack stopped"
}

cmd_reset() {
    check_docker
    log "Removing containers and volumes"
    dc down -v --remove-orphans
    ok "Stack and volumes removed"
}

main() {
    local command="${1:-up}"
    shift || true

    case "$command" in
        up|init|start)             cmd_up "$@" ;;
        status|ps)                 cmd_status "$@" ;;
        logs)                      cmd_logs "$@" ;;
        poison|send_poison|sp)     cmd_poison "$@" ;;
        processorkill|prockill|prk) cmd_processorkill "$@" ;;
        brokerkill|brk)            cmd_brokerkill "$@" ;;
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
