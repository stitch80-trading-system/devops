# DevOps — Trading Data Platform Infrastructure

Centralized infrastructure configurations for the trading data platform ecosystem:

- **binance-kafka-producer** — real-time Binance WebSocket to Kafka
- **trading-data-processing-core** — Kafka Streams enrichment pipeline
- **binance-historical-data-loader** — backfill historical klines via REST API

## Which stack?

| | file | use |
|---|---|---|
| **Dev / research** | `docker/full-stack.yaml` | Local work: 3-node Kafka, Conduktor, backtest replay, historical loaders |
| **Production** | `docker/prod.yaml` | Single-node Kafka, no Conduktor, no replay, capped heaps, loopback-only ports |

Production deployment is documented separately in **[PRODUCTION.md](PRODUCTION.md)**.

## Docker (dev stack)

### Quick Start

```bash
cd docker

# Create .env from template and fill in your credentials
cp .env.example .env

# alertmanager.yml is git-ignored and full-stack.yaml bind-mounts it read-only, so it must
# exist before `up -d` — otherwise Docker creates a directory at that path and Alertmanager
# restart-loops, and the stray directory then blocks this cp too (see PRODUCTION.md for the
# same trap in prod). bot_token / chat_id should be a separate, operator-only Telegram bot
# and chat — never the one notification-service uses for trading signals.
cp alertmanager/alertmanager.yml.example alertmanager/alertmanager.yml

# Start the full stack
docker compose -f full-stack.yaml up -d

# Register the JDBC Sink connector (after kafka-connect is healthy)
./connect/register-sink.sh
```

### Services

| Service | Port | Description |
|---------|------|-------------|
| Kafka (x3) | 9092, 9094, 9096 | KRaft cluster (no Zookeeper) |
| Schema Registry | 8081 | Confluent Avro schema registry |
| Kafka Connect | 8083 | JDBC Sink — enriched.klines to TimescaleDB |
| TimescaleDB | 5432 | PostgreSQL + time-series (trading_data) |
| Conduktor | 8088 | Kafka management UI |
| Prometheus | 9090 | Metrics collection |
| Grafana | 3000 | Dashboards (credentials in .env) |
| Alertmanager | 9093 | Alert routing to Telegram (operator-only chat) |
| node-exporter | 9100 (in-network only) | Host CPU/memory/disk/network metrics |
| cAdvisor | 8080 (in-network only) | Per-container CPU/memory/network metrics |
| kafka-exporter | 9308 (in-network only) | Kafka broker + consumer-group lag metrics |
| postgres-exporter | 9187 (in-network only) | TimescaleDB connection/transaction metrics |

### Kafka Connect

The JDBC Sink connector can be registered via:

- **Shell:** `./connect/register-sink.sh` — reads credentials from `.env` automatically
- **Postman:** Import `connect/enriched-klines-sink.json` and POST to `http://localhost:8083/connectors`. Set `TIMESCALEDB_USER`, `TIMESCALEDB_PASSWORD`, `TIMESCALEDB_DB` in your Postman environment.

### Known limitations on Docker Desktop for Mac

Verified by running the stack on 2026-09-04. Neither is a configuration defect — both are
Docker Desktop artifacts, and both are expected to work on the Linux production host.

| Affected | Why |
|---|---|
| **Monitoring — Containers** (all panels) and the `ContainerNearMemoryLimit` alert | cAdvisor resolves container names through the Docker socket. Inside the VM `/var/run/docker.sock` is a symlink to a macOS host path that does not exist there, so cAdvisor emits only raw cgroup `id` labels and every `{name!=""}` selector matches nothing. Mounting the socket explicitly does not help — it is the symlink target that is missing. |
| Disk panels on **Monitoring — Host** and the `DiskSpaceLow` alert | node-exporter sees the LinuxKit VM's filesystems, which have no `/` mountpoint; the data disk appears as `/var/lib` on `/dev/vda1`. The `/` selector is correct for the Linux production host and deliberately matches the alert rule. |

Everything else — host CPU, memory and network, Postgres health, Kafka lag, the application
dashboards, alert-rule loading and Alertmanager delivery — works in both stacks.

### Grafana Dashboards

Grafana is monitoring-only — infrastructure and application health, nothing else. Candle,
indicator, and signal charts live in a separate frontend application, not in Grafana.

Pre-provisioned dashboards (auto-loaded on startup):

- **Binance Kafka Producer** — application metrics, JVM, WebSocket stats
- **Notification Service** — signal delivery, Telegram API, JVM
- **Monitoring — Host** — node-exporter: CPU, memory, disk, network, load
- **Monitoring — Containers** — cAdvisor: per-container CPU, memory, network, limits
- **Monitoring — Applications** — per-service up/down, JVM heap & GC, error counters
- **Monitoring — Pipeline** — Kafka consumer lag, candle/signal throughput, Postgres health

### Directory Structure

```
docker/
├── full-stack.yaml                         # 3-node Kafka cluster + full pipeline
├── .env.example                            # Environment template (committed to git)
├── .env                                    # Real credentials (git-ignored)
├── connect/
│   ├── register-sink.sh                    # Shell script to register connector
│   └── enriched-klines-sink.json           # Connector config (for Postman)
├── init-scripts/
│   └── 001-schema.sql                      # TimescaleDB enriched_klines schema
├── prometheus/
│   ├── prometheus.yml                      # Scrape targets — dev (full-stack.yaml)
│   ├── prometheus.prod.yml                 # Scrape targets — prod (prod.yaml)
│   └── rules/
│       └── alerts.yml                      # Alert rules (DiskSpaceLow, ServiceDown, ...)
├── alertmanager/
│   └── alertmanager.yml.example            # Alertmanager config template (committed to git)
└── grafana/
    ├── dashboards/
    │   ├── binance-producer.json           # Producer metrics dashboard
    │   ├── notification-service.json       # Notification service dashboard
    │   ├── host.json                       # Monitoring — Host (node-exporter)
    │   ├── containers.json                 # Monitoring — Containers (cAdvisor)
    │   ├── applications.json               # Monitoring — Applications (per-service JVM/health)
    │   └── pipeline.json                   # Monitoring — Pipeline (Kafka/Postgres)
    └── provisioning/
        ├── dashboards/
        │   └── dashboard.yaml              # Auto-load dashboards
        └── datasources/
            └── prometheus.yaml             # Prometheus datasource
```

### Applying a migration to a running stack

Init scripts `001`–`005` run only on an empty volume. From `006` onward, scripts are
additive and idempotent, and are applied by hand so the volume's data survives:

    docker exec -i timescaledb psql -U trading -d trading_data < docker/init-scripts/006-instrument-registry.sql

`docker compose down -v` destroys the backfill (640,826 rows as of Phase 5) and is not
a migration strategy. Every script from `006` on must be safe to run twice.

## Kubernetes

_Coming soon._
