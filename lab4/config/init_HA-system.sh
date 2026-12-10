#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Lab 4 - HA PostgreSQL cluster (Patroni + etcd + HAProxy) initialisation.
#
# Usage:
#   ./config/init_HA-system.sh              # build + start + init + smoke test
#   ./config/init_HA-system.sh up
#   ./config/init_HA-system.sh status
#   ./config/init_HA-system.sh write "Ada" ada@example.com
#   ./config/init_HA-system.sh read
#   ./config/init_HA-system.sh failover     # hard leader failure, timed
#   ./config/init_HA-system.sh switchover   # planned leader switch, timed
#   ./config/init_HA-system.sh logs [node]
#   ./config/init_HA-system.sh down
#   ./config/init_HA-system.sh reset        # down + delete all volumes
# ---------------------------------------------------------------------------

set -Eeuo pipefail
export LC_ALL=C

# Git Bash on Windows rewrites arguments that look like Unix paths before they
# reach docker.  Only the Patroni config path must stay intact (it is a path
# inside the container); host paths such as the compose file still need the
# normal conversion.
export MSYS2_ARG_CONV_EXCL='/etc/patroni'

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.yml"
APP_URL="${APP_URL:-http://localhost:8000}"

cd "$SCRIPT_DIR"

dc() {
    docker compose -f "$COMPOSE_FILE" "$@"
}

log()  { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
ok()   { printf '\033[1;32m[OK]\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m[WARN]\033[0m %s\n' "$*"; }
fail() { printf '\033[1;31m[FAIL]\033[0m %s\n' "$*" >&2; }

now() {
    if [ -n "${EPOCHREALTIME:-}" ]; then
        printf '%s' "$EPOCHREALTIME"
    else
        date +%s
    fi
}

elapsed() {
    awk -v start="$1" -v end="$2" 'BEGIN { printf "%.2f", end - start }'
}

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

# ---------------------------------------------------------------------------
# Cluster helpers
# ---------------------------------------------------------------------------

python_bin() {
    if command -v python3 >/dev/null 2>&1; then
        command -v python3
    elif command -v python >/dev/null 2>&1; then
        command -v python
    else
        return 1
    fi
}

service_running() {
    local ids
    ids="$(dc ps --status running -q "$1" 2>/dev/null || true)"
    [ -n "$ids" ]
}

# Print `patronictl list --format json` from any running Patroni node.
patronictl_json() {
    local node output
    for node in patroni-1 patroni-2 patroni-3; do
        if service_running "$node"; then
            if output="$(dc exec -T "$node" patronictl -c /etc/patroni/patroni.yml list --format json 2>/dev/null)"; then
                if [ -n "$output" ]; then
                    printf '%s' "$output"
                    return 0
                fi
            fi
        fi
    done
    return 1
}

# Run an arbitrary patronictl command on any running node.
run_patronictl() {
    local node
    for node in patroni-1 patroni-2 patroni-3; do
        if service_running "$node"; then
            if dc exec -T "$node" patronictl -c /etc/patroni/patroni.yml "$@"; then
                return 0
            fi
        fi
    done
    return 1
}

py_parse_rows() {
    local expr="$1"
    "$PY" -c "import json,sys
rows = json.load(sys.stdin)
if isinstance(rows, dict):
    rows = rows.get('members', rows.get('cluster', []))
$expr"
}

get_leader() {
    local rows
    rows="$(patronictl_json)" || return 1
    printf '%s' "$rows" | py_parse_rows '
for row in rows:
    role = str(row.get("Role", "")).lower()
    if role in ("leader", "master"):
        print(row.get("Member", ""))
        break
'
}

get_replica() {
    local rows
    rows="$(patronictl_json)" || return 1
    printf '%s' "$rows" | py_parse_rows '
for row in rows:
    role = str(row.get("Role", "")).lower()
    state = str(row.get("State", "")).lower()
    if role in ("replica", "sync_standby") and state in ("running", "streaming"):
        print(row.get("Member", ""))
        break
'
}

count_running_replicas() {
    local rows
    rows="$(patronictl_json)" || { echo 0; return 0; }
    printf '%s' "$rows" | py_parse_rows '
count = 0
for row in rows:
    role = str(row.get("Role", "")).lower()
    state = str(row.get("State", "")).lower()
    if role in ("replica", "sync_standby") and state in ("running", "streaming"):
        count += 1
print(count)
'
}

member_state() {
    local member="$1" rows
    rows="$(patronictl_json)" || return 1
    printf '%s' "$rows" | MEMBER="$member" "$PY" -c 'import json, os, sys
rows = json.load(sys.stdin)
if isinstance(rows, dict):
    rows = rows.get("members", rows.get("cluster", []))
member = os.environ["MEMBER"]
for row in rows:
    if row.get("Member") == member:
        print(str(row.get("Role", "?")) + "/" + str(row.get("State", "?")))
        break
'
}

wait_for_cluster() {
    local timeout="${1:-240}" deadline leader replicas
    deadline=$((SECONDS + timeout))
    while [ "$SECONDS" -lt "$deadline" ]; do
        leader="$(get_leader 2>/dev/null || true)"
        replicas="$(count_running_replicas 2>/dev/null || echo 0)"
        if [ -n "$leader" ] && [ "$replicas" -ge 2 ]; then
            ok "Cluster is ready: leader=$leader, running replicas=$replicas"
            return 0
        fi
        sleep 2
    done
    fail "Cluster did not become ready in ${timeout}s"
    run_patronictl list || true
    return 1
}

wait_for_leader_change() {
    local old_leader="$1" timeout="${2:-180}" deadline current
    deadline=$((SECONDS + timeout))
    while [ "$SECONDS" -lt "$deadline" ]; do
        current="$(get_leader 2>/dev/null || true)"
        if [ -n "$current" ] && [ "$current" != "$old_leader" ]; then
            printf '%s' "$current"
            return 0
        fi
        sleep 1
    done
    return 1
}

wait_for_node() {
    local member="$1" timeout="${2:-180}" deadline state
    deadline=$((SECONDS + timeout))
    while [ "$SECONDS" -lt "$deadline" ]; do
        state="$(member_state "$member" 2>/dev/null || true)"
        case "$state" in
            Replica/running|replica/running|Replica/streaming|replica/streaming|Sync\ Standby/running|sync_standby/running|Sync\ Standby/streaming|sync_standby/streaming)
                printf '%s' "$state"
                return 0
                ;;
        esac
        sleep 2
    done
    return 1
}

# ---------------------------------------------------------------------------
# Application helpers
# ---------------------------------------------------------------------------

wait_for_app() {
    local timeout="${1:-180}" deadline
    deadline=$((SECONDS + timeout))
    while [ "$SECONDS" -lt "$deadline" ]; do
        if curl -fsS --max-time 3 "$APP_URL/health" >/dev/null 2>&1; then
            ok "Application is healthy: $APP_URL"
            return 0
        fi
        sleep 1
    done
    fail "Application did not become healthy: $APP_URL/health"
    dc logs --tail=40 app || true
    return 1
}

create_user() {
    local name="$1" email="$2"
    curl -fsS --max-time 15 -X POST "$APP_URL/api/users" \
        -H 'Content-Type: application/json' \
        --data "$(printf '{"name":"%s","email":"%s"}' "$name" "$email")"
}

wait_for_read_marker() {
    local marker="$1" timeout="${2:-90}" deadline body
    deadline=$((SECONDS + timeout))
    while [ "$SECONDS" -lt "$deadline" ]; do
        body="$(curl -fsS --max-time 10 "$APP_URL/api/users?limit=1000" 2>/dev/null || true)"
        case "$body" in
            *"$marker"*) return 0 ;;
        esac
        sleep 1
    done
    return 1
}

# Poll writes until a POST succeeds again.  Used to measure recovery time.
wait_for_write() {
    local timeout="${1:-180}" deadline marker
    deadline=$((SECONDS + timeout))
    while [ "$SECONDS" -lt "$deadline" ]; do
        marker="probe-$(date +%s)-$RANDOM"
        if create_user "$marker" "$marker@example.com" >/dev/null 2>&1; then
            printf '%s' "$marker"
            return 0
        fi
        sleep 1
    done
    return 1
}

# Temporarily disable the Docker restart policy so that `docker compose kill`
# is a real crash and the container does not come back by itself.
detach_restart_policy() {
    local node="$1" cid
    cid="$(dc ps -q "$node" 2>/dev/null || true)"
    [ -n "$cid" ] || return 1
    if docker update --restart=no "$cid" >/dev/null 2>&1; then
        printf '%s' "$cid"
        return 0
    fi
    return 1
}

apply_sql() {
    local leader
    leader="$(get_leader)" || {
        fail "Cannot find the leader to apply init.sql"
        return 1
    }
    log "Applying config/init.sql on leader $leader"
    PGPASSWORD="${POSTGRES_PASSWORD:-postgres}" \
        dc exec -T -e PGPASSWORD="${POSTGRES_PASSWORD:-postgres}" "$leader" \
        psql -h 127.0.0.1 -U "${POSTGRES_USER:-postgres}" -d "${POSTGRES_DB:-postgres}" \
        -v ON_ERROR_STOP=1 < "$SCRIPT_DIR/init.sql"
    ok "Schema and seed data are ready"
}

print_endpoints() {
    cat <<EOF

  Web UI            : $APP_URL
  API docs          : $APP_URL/docs
  Write endpoint    : $APP_URL/api/users        (POST, goes to primary)
  Read endpoint     : $APP_URL/api/users        (GET, goes to replica)
  DB write listener : localhost:5432            (HAProxy -> Patroni primary)
  DB read listener  : localhost:5433            (HAProxy -> Patroni replicas)
  HAProxy stats     : http://localhost:7000/
  Patroni REST      : http://localhost:8008/ , :8009/ , :8010/

EOF
}

# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------

cmd_up() {
    check_docker
    log "Building images (PostgreSQL 16.2 + Patroni 4.1.5, FastAPI app)"
    dc build

    log "Starting 3x etcd, 3x Patroni/PostgreSQL, HAProxy and the application"
    dc up -d --remove-orphans

    log "Waiting for the Patroni cluster"
    wait_for_cluster 300

    apply_sql

    log "Waiting for the application"
    wait_for_app 180

    if ! wait_for_read_marker "seed@example.com" 90; then
        warn "Seed row has not reached a replica yet; replication may still be catching up."
    fi

    log "Cluster status"
    run_patronictl list || true
    print_endpoints
    ok "Lab 4 stand is up"
}

cmd_status() {
    check_docker
    log "Containers"
    dc ps
    log "Patroni cluster"
    run_patronictl list || true
    log "Application health"
    curl -fsS "$APP_URL/health" | "$PY" -m json.tool 2>/dev/null || curl -sS "$APP_URL/health" || true
    log "HAProxy backends (from stats CSV)"
    curl -fsS "http://localhost:7000/;csv" 2>/dev/null | awk -F, 'NR>1 && $1=="primary" || NR>1 && $1=="replicas" {printf "%-10s %-22s %s\n", $1, $2, $18}' || true
}

cmd_write() {
    local name="${1:-test user}" email="${2:-test-$(date +%s)@example.com}"
    log "Writing through HAProxy :5432"
    create_user "$name" "$email" | "$PY" -m json.tool
    ok "Write completed"
}

cmd_read() {
    log "Reading through HAProxy :5433"
    curl -fsS "$APP_URL/api/users?limit=100" | "$PY" -m json.tool
}

cmd_smoke() {
    check_docker
    local marker="smoke-$(date +%s)"
    log "Smoke test: write to primary, read from replica"
    create_user "$marker" "$marker@example.com" | "$PY" -m json.tool
    if wait_for_read_marker "$marker" 60; then
        ok "Marker '$marker' is visible through the replica"
    else
        fail "Marker '$marker' did not reach a replica"
        return 1
    fi
    curl -fsS "$APP_URL/api/dbinfo" | "$PY" -m json.tool
}

open_demo_log() {
    local name="$1"
    mkdir -p "$ROOT_DIR/artifacts"
    local log_file="$ROOT_DIR/artifacts/${name}-$(date +%Y%m%d-%H%M%S).log"
    # Duplicate all demo output to a file, so the measurements can be shown
    # and attached to the report.
    exec > >(tee -a "$log_file") 2>&1
    log "Demo output is also saved to $log_file"
}

cmd_failover() {
    check_docker
    open_demo_log "failover"

    wait_for_cluster 180
    local old_leader candidate marker before_marker start old_cid
    old_leader="$(get_leader)"
    candidate="$(get_replica)"
    marker="before-failover-$(date +%s)"

    log "Current leader: $old_leader; replica candidate: $candidate"
    log "Writing a marker row before the failure: $marker"
    create_user "$marker" "$marker@example.com" >/dev/null
    if wait_for_read_marker "$marker" 60; then
        ok "Marker is present on a replica before the failure"
    else
        warn "Marker did not reach a replica in time; continuing"
    fi
    before_marker="$marker"

    log "Simulating a hard leader failure: docker compose kill $old_leader"
    # Docker would restart the killed container because of the
    # "unless-stopped" policy, so disable it for the duration of the test.
    old_cid="$(detach_restart_policy "$old_leader" || true)"
    if [ -n "$old_cid" ]; then
        ok "Docker restart policy temporarily disabled for $old_leader"
    else
        warn "Could not disable the restart policy; the node may restart automatically"
    fi
    start="$(now)"
    dc kill "$old_leader" >/dev/null

    local new_leader leader_time write_marker write_time
    if new_leader="$(wait_for_leader_change "$old_leader" 180)"; then
        leader_time="$(elapsed "$start" "$(now)")"
        ok "New leader: $new_leader (Patroni elected it in ${leader_time}s)"
    else
        fail "Patroni did not elect a new leader"
        return 1
    fi

    if write_marker="$(wait_for_write 180)"; then
        write_time="$(elapsed "$start" "$(now)")"
        ok "Write capability restored in ${write_time}s (probe row: $write_marker)"
    else
        fail "Writes did not recover"
        return 1
    fi

    log "Verifying data written before the failure"
    if wait_for_read_marker "$before_marker" 120; then
        ok "Data '$before_marker' written before the failure is still readable"
    else
        fail "Pre-failure data is not readable"
        return 1
    fi

    log "Starting the failed node again: docker compose start $old_leader"
    dc start "$old_leader" >/dev/null
    if [ -n "$old_cid" ]; then
        docker update --restart=unless-stopped "$old_cid" >/dev/null 2>&1 || true
        ok "Docker restart policy restored for $old_leader"
    fi
    if wait_for_node "$old_leader" 240; then
        ok "Node $old_leader is back as a replica and streaming"
    else
        warn "Node $old_leader has not reached the streaming replica state yet"
    fi

    log "Patroni log of the returned node (rejoin / rewind / running)"
    dc logs --tail=160 "$old_leader" 2>&1 \
        | grep -Ei 'rejoin|rewind|running|replica|leader|bootstrap|lock owner|promot|demot' \
        | tail -n 40 || true

    log "Final cluster state"
    run_patronictl list || true

    cat <<EOF

  RESULT (failover)
  ----------------
  old leader          : $old_leader
  new leader          : $new_leader
  election time       : ${leader_time}s
  write recovery time : ${write_time}s (measured from the kill)
  pre-failure row     : $before_marker (still readable)
  log file            : see the path printed above

EOF
}

cmd_switchover() {
    check_docker
    open_demo_log "switchover"

    wait_for_cluster 180
    local old_leader candidate marker start switch_time write_marker write_time new_leader
    old_leader="$(get_leader)"
    candidate="$(get_replica)"
    marker="before-switchover-$(date +%s)"

    if [ -z "$candidate" ]; then
        fail "No running replica is available for switchover"
        return 1
    fi

    log "Current leader: $old_leader; switchover candidate: $candidate"
    log "Writing a marker row before the switchover: $marker"
    create_user "$marker" "$marker@example.com" >/dev/null
    wait_for_read_marker "$marker" 60 && ok "Marker is present on a replica" || warn "Marker replication is still in progress"

    log "Planned switchover: patronictl switchover --leader $old_leader --candidate $candidate --force"
    start="$(now)"
    if ! dc exec -T "$old_leader" patronictl -c /etc/patroni/patroni.yml \
        switchover --leader "$old_leader" --candidate "$candidate" --force; then
        warn "Retrying switchover with the legacy --master option"
        dc exec -T "$old_leader" patronictl -c /etc/patroni/patroni.yml \
            switchover --master "$old_leader" --candidate "$candidate" --force
    fi

    new_leader="$(get_leader)"
    switch_time="$(elapsed "$start" "$(now)")"
    if [ "$new_leader" = "$candidate" ]; then
        ok "Switchover completed: new leader $new_leader in ${switch_time}s"
    else
        warn "Patronictl returned; current leader is $new_leader"
    fi

    if write_marker="$(wait_for_write 120)"; then
        write_time="$(elapsed "$start" "$(now)")"
        ok "Write capability confirmed in ${write_time}s (probe row: $write_marker)"
    else
        fail "Writes did not recover after switchover"
        return 1
    fi

    if wait_for_read_marker "$marker" 120; then
        ok "Data '$marker' written before switchover is still readable"
    else
        fail "Pre-switchover data is not readable"
        return 1
    fi

    log "Final cluster state"
    run_patronictl list || true

    cat <<EOF

  RESULT (switchover)
  -------------------
  old leader          : $old_leader
  new leader          : $new_leader
  switchover time     : ${switch_time}s
  write confirmation  : ${write_time}s (writes are not interrupted by design)
  pre-switchover row  : $marker (still readable)
  log file            : see the path printed above

EOF
}

cmd_logs() {
    local node="${1:-}"
    if [ -n "$node" ]; then
        dc logs --tail=200 -f "$node"
    else
        dc logs --tail=120
    fi
}

cmd_down() {
    check_docker
    log "Stopping the stand (volumes are kept)"
    dc down --remove-orphans
    ok "Stopped. Use 'reset' to delete volumes as well."
}

cmd_reset() {
    check_docker
    warn "This deletes all PostgreSQL and etcd volumes."
    dc down --remove-orphans --volumes
    ok "All containers and volumes were removed."
}

usage() {
    sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'
}

main() {
    local command="${1:-up}"
    shift || true

    PY="$(python_bin)" || {
        fail "Python 3 is required on the host to parse patronictl JSON."
        exit 1
    }

    case "$command" in
        up|init|start)   cmd_up "$@" ;;
        status|ps)       cmd_status "$@" ;;
        write|add)       cmd_write "$@" ;;
        read|list)       cmd_read "$@" ;;
        smoke|test)      cmd_smoke "$@" ;;
        failover)        cmd_failover "$@" ;;
        switchover)      cmd_switchover "$@" ;;
        logs)            cmd_logs "$@" ;;
        down|stop)       cmd_down "$@" ;;
        reset|clean)     cmd_reset "$@" ;;
        help|-h|--help)  usage ;;
        *)
            fail "Unknown command: $command"
            usage
            exit 2
            ;;
    esac
}

main "$@"
