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

### Kafka Connect

The JDBC Sink connector can be registered via:

- **Shell:** `./connect/register-sink.sh` — reads credentials from `.env` automatically
- **Postman:** Import `connect/enriched-klines-sink.json` and POST to `http://localhost:8083/connectors`. Set `TIMESCALEDB_USER`, `TIMESCALEDB_PASSWORD`, `TIMESCALEDB_DB` in your Postman environment.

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
│   └── prometheus.yml                      # Scrape targets for all applications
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

## Kubernetes

_Coming soon._
