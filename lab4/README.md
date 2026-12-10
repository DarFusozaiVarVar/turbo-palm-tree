# Lab 4 — PostgreSQL replication and automatic failover

The stand implements the task from `lab4 (3).pdf`:

* a PostgreSQL cluster of **3 nodes** managed by **Patroni**;
* **etcd 3.7** as the DCS (3 members, Raft quorum);
* **HAProxy** as the single database entry point:
  * `localhost:5432` — writes, only the current primary;
  * `localhost:5433` — reads, only streaming replicas;
  * `http://localhost:7000/` — HAProxy statistics;
* a FastAPI application with **separate read and write endpoints**:
  * `POST /api/users` writes through `haproxy:5432` (primary);
  * `GET /api/users` and `GET /api/users/{id}` read through `haproxy:5433` (replica);
  * `GET /health` and `GET /api/dbinfo` show which physical node serves each pool.

## Architecture

```
                    ┌──────────────────────────────┐
  browser / curl ──▶│  FastAPI app  :8000          │
                    │  write pool    read pool     │
                    └───────┬────────────┬─────────┘
                            │            │
                    :5432   ▼            ▼  :5433
                    ┌──────────────────────────────┐
                    │  HAProxy                     │
                    │  /primary 200 -> write       │
                    │  /replica 200 -> read        │
                    └───┬──────────┬──────────┬────┘
                        │          │          │
                  ┌─────▼───┐ ┌────▼────┐ ┌───▼─────┐
                  │Patroni-1│ │Patroni-2│ │Patroni-3│
                  │  PG 16  │ │  PG 16  │ │  PG 16  │
                  └────┬────┘ └────┬────┘ └────┬────┘
                       │  streaming replication │
                       └──────────┬─────────────┘
                                  │ leader lease
                       ┌──────────▼───────────┐
                       │ etcd-1  etcd-2  etcd-3│
                       │   Raft DCS quorum     │
                       └───────────────────────┘
```

Only one Patroni node holds the leader lease in etcd and accepts writes. The
other two stream WAL from it and serve reads. HAProxy never needs to be
reconfigured after a failover: it keeps polling Patroni's REST API and routes
new connections to whichever node currently answers `/primary` or `/replica`.

## Compatible component versions

| Component | Version | Why |
|---|---|---|
| PostgreSQL | `16.2` (portable `pgserver` build) | supported by Patroni 4.1 |
| Patroni | `4.1.5` | supports PostgreSQL 16 and etcd v3 API |
| etcd | `3.7.1` | v3 API, 3-member quorum |
| HAProxy | `3.4.4` | `option httpchk` + `on-marked-down shutdown-sessions` |
| Python | `3.14` (local `turbo-palm-tree-http-server-1` base image) | matches the application requirements |
| FastAPI / SQLAlchemy / asyncpg | `0.141.1` / `2.1.6` / `0.31.0` | pinned in `requirements.txt` |

## Initialisation

Everything is started and initialised by `config/init_HA-system.sh`:

```bash
# from Git Bash / WSL / Linux
cd lab4
./config/init_HA-system.sh            # same as: ./config/init_HA-system.sh up
```

The script:

1. checks Docker and Docker Compose v2;
2. builds the Patroni image (`PostgreSQL 16.2 + Patroni 4.1.5`) and the app image;
3. starts etcd-1/2/3, patroni-1/2/3, HAProxy and the FastAPI app;
4. waits until Patroni reports a leader **and two running replicas**;
5. applies `config/init.sql` (table + seed row) to the current leader;
6. waits for the application health check;
7. prints the endpoints and cluster state.

## Application endpoints

| Method | Path | Database path |
|---|---|---|
| `POST` | `/api/users` | HAProxy `:5432` → current primary |
| `GET` | `/api/users` | HAProxy `:5433` → streaming replica |
| `GET` | `/api/users/{id}` | HAProxy `:5433` → streaming replica |
| `GET` | `/health` | probes both pools |
| `GET` | `/api/dbinfo` | role/server of both pools |
| `GET` | `/` | web UI (form + table) |

Example:

```bash
curl -s -X POST http://localhost:8000/api/users \
  -H 'Content-Type: application/json' \
  -d '{"name":"Ada","email":"ada@example.com"}'

curl -s http://localhost:8000/api/users | python -m json.tool
```

The read response contains `"source": "replica"`, `"is_replica": true` and the
IP of the replica that answered, which proves that reads are not served by the
primary.

## Demonstrating failover and switchover

The script performs the measurements required by the task and stores the
output in `lab4/artifacts/`.

### Hard failover (leader crash)

```bash
./config/init_HA-system.sh failover
```

What it does:

1. writes a marker row and waits until it is visible through a replica;
2. records the current leader and sends `docker compose kill <leader>` (SIGKILL,
   equivalent to a node crash);
3. measures how long Patroni needs to elect a new leader;
4. measures how long until `POST /api/users` succeeds again (write capability
   restored);
5. reads the pre-failure marker back through a replica;
6. starts the killed node again and waits until it rejoins as a streaming replica;
7. prints the relevant Patroni log lines of the returned node.

With the lab configuration (`ttl=20`, `loop_wait=5`) the election usually
takes one or two HA cycles; write recovery is typically in the range of tens of
seconds. The exact numbers are printed in the `RESULT (failover)` block and
saved to the log file.

### Planned switchover

```bash
./config/init_HA-system.sh switchover
```

This runs `patronictl switchover --leader ... --candidate ... --force`, measures
the switchover time, confirms that writes still succeed, and verifies the
pre-switchover marker row.

### Verifying logs manually

```bash
./config/init_HA-system.sh logs patroni-1   # follow one node
./config/init_HA-system.sh status           # containers + patronictl list + HAProxy stats
```

Look for the returned node in Patroni logs: `replicate from leader`, `pg_rewind`,
`postgresql: running`, and the new `Lock owner` in the final cluster state.

## Other commands

```bash
./config/init_HA-system.sh up          # build, start, apply schema, smoke test
./config/init_HA-system.sh status      # cluster and HAProxy state
./config/init_HA-system.sh write "Bob" bob@example.com
./config/init_HA-system.sh read
./config/init_HA-system.sh smoke
./config/init_HA-system.sh down        # stop, keep volumes
./config/init_HA-system.sh reset       # stop and delete all volumes
```

`/health` returns HTTP 503 while either the primary or a replica is
unavailable (for example during a failover), and HTTP 200 when both pools work.

## Notes

* Replication is **asynchronous** (as in the lab description), so a hard
  failover can lose the last transactions that had not reached the promoted
  replica. The demo waits for the marker row to reach a replica *before*
  killing the leader, so the demonstration checks durability of acknowledged
  data that was already replicated.
* PostgreSQL is managed only by Patroni. Do not run `pg_ctl` or start a second
  PostgreSQL process in these containers.
* `config/patroni.yml` uses per-container `PATRONI_*` environment variables for
  the unique node name and the addresses visible to other nodes.
* Ports used on the host: `8000` (app), `5432` (write), `5433` (read), `7000`
  (HAProxy stats), `12371-12373` (etcd), `8008-8010` (Patroni REST).

## Offline / reproducible build

The lab images are built without downloading anything from Docker Hub or the
OS package repositories:

* both images start from the locally available
  `turbo-palm-tree-http-server-1:latest` base (Python 3.14 with FastAPI,
  SQLAlchemy, asyncpg and uvicorn already installed);
* Patroni and its dependencies are installed from the wheels and source
  archives vendored in `config/patroni/vendor/`;
* PostgreSQL 16.2 comes from the `pgserver` wheel, unpacked to
  `/opt/pgserver/pgserver/pginstall`.

The only externally pulled images are `quay.io/coreos/etcd:v3.7.1` and
`haproxy:3.4.4`, which are already present in the local Docker image cache.

## Measured results (this machine)

The commands were executed end-to-end and the full output is stored in
`lab4/artifacts/`:

| Scenario | Old leader | New leader | Leader election / switchover | Write recovery |
|---|---|---|---|---|
| Hard failover (`failover`) | `patroni-3` | `patroni-1` | 26.10 s | 26.47 s |
| Planned switchover (`switchover`) | `patroni-1` | `patroni-2` | 4.86 s | 7.69 s |

In both cases the row written before the event was read back through a replica
afterwards, and the Patroni log of the killed node shows `pg_rewind` and
`following a leader (patroni-1)` when it returns.

