# DevOps — Trading Data Platform Infrastructure

[![CI](https://github.com/stitch80-trading-system/devops/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/stitch80-trading-system/devops/actions/workflows/ci.yml)

> [!WARNING]
> **Portfolio project. Not for real trading.**
> This repository is part of a trading system built as a systems-engineering example.
> It is not financial advice and must not be used to trade real money. The strategy it
> implements was reviewed and **failed** its own pre-registered test
> ([review](https://github.com/stitch80-trading-system/docs/blob/main/reports/2026-12-22-ema-wave-go-no-go-review.md)).
> The system only generates signals; it contains no order-execution code. It is provided
> as is, with no warranty, and the author accepts no liability for any use of it.

Infrastructure and operations for the trading system: Kafka producers and historical
loaders feed a Kafka Streams signal engine, which writes to TimescaleDB for a backtest
analyzer, a chart viewer and a Telegram notification service. The services live in their
own repositories. This one holds:

- Docker Compose stacks for development and for a single-host production setup
- the TimescaleDB schema as ordered SQL migrations
- Prometheus, Alertmanager and Grafana configuration
- Kafka Connect JDBC sink definitions
- Python operational scripts (instrument registry, backfill, backtest sweeps) with tests

System architecture and design decisions are in the
[docs repository](https://github.com/stitch80-trading-system/docs).

## Compose stacks

| File | Starts |
|---|---|
| `docker/full-stack.yaml` | Development and research: 3 KRaft Kafka brokers, Schema Registry, TimescaleDB, Kafka Connect, Conduktor Console with its Postgres and monitoring containers, Prometheus, Alertmanager, Grafana, and node, cAdvisor, Kafka and Postgres exporters. The chart viewer starts only with `--profile frontend` and is built from a sibling `trading-frontend` checkout. |
| `docker/prod.yaml` | Single host: 1 Kafka broker, Schema Registry, TimescaleDB, Kafka Connect, Prometheus, Alertmanager, Grafana and the four exporters. Capped JVM heaps, container memory limits, ports bound to `127.0.0.1`. |
| `docker/conduktor-local.yaml` | Historical: a local Conduktor Console with its Postgres and a `socat` relay, used to inspect the decommissioned server's Kafka over an SSH tunnel. |

The JVM services (producers, signal engine, notification service) are not containers in
these stacks. They run on the host and Prometheus scrapes them there.

The production server has been decommissioned. [PRODUCTION.md](PRODUCTION.md) is kept as
a historical runbook; `prod/` holds its systemd unit and environment templates.

## Running the development stack

```bash
cd docker

# Environment file: replace the placeholder values
cp .env.example .env

# Git-ignored and bind-mounted by the stack, so it must exist before `up`. Otherwise
# Docker creates a directory at that path and Alertmanager restart-loops.
cp alertmanager/alertmanager.yml.example alertmanager/alertmanager.yml

docker compose -f full-stack.yaml up -d

# After kafka-connect is healthy
./connect/register-sink.sh

# Stop (volumes are kept)
docker compose -f full-stack.yaml down
```

`down -v` also deletes the volumes, including all loaded market data.

`docker/full-stack.yaml` publishes Kafka and Postgres on all interfaces, Kafka without
authentication. It is meant for a trusted local machine only.

The values in `.env.example` that need attention are `KAFKA_KRAFT_CLUSTER_ID`,
`TIMESCALEDB_USER`, `TIMESCALEDB_PASSWORD`, `CDK_POSTGRES_USER`, `CDK_POSTGRES_PASSWORD`
and `GRAFANA_ADMIN_PASSWORD`. The Telegram variables are needed only for notifications
and alerts. The alert bot token and chat id go into `alertmanager/alertmanager.yml`,
because Alertmanager does not substitute environment variables.

The single-host stack uses `.env.prod.example` in the same way:

```bash
cp .env.prod.example .env.prod
docker compose --env-file .env.prod -f prod.yaml up -d
./connect/register-sink-prod.sh
docker compose --env-file .env.prod -f prod.yaml down
```

| Service (development stack) | Port |
|---|---|
| Kafka brokers | 9092, 9094, 9096 |
| Schema Registry | 8081 |
| Kafka Connect | 8083 |
| TimescaleDB | 5432 |
| Conduktor | 8088 |
| Prometheus | 9090 |
| Alertmanager | 9093 |
| Grafana | 3000 |
| Chart viewer (profile `frontend`) | 3001 |

## Known limitations

- The Compose files pin only some images. Kafka, TimescaleDB in the development and
  single-host stacks, Conduktor, Prometheus, Alertmanager, Grafana and the exporters float
  on `latest` or have no tag, so a later pull can bring a different version.

## Schema migrations

`docker/init-scripts/`:

| Script | Purpose |
|---|---|
| `001-schema.sql` | `enriched_klines` and `enriched_klines_backtest` hypertables, indexes, compression |
| `002-notification-schema.sql` | Notification users and the delivery log used to prevent duplicate messages |
| `003-ema-wave-columns.sql` | EMA Wave indicator, signal and stop-price columns |
| `004-remove-divergence-momentum-columns.sql` | Drops the columns of the removed Divergence+Momentum strategy |
| `005-add-data-source.sql` | `data_source` label separating venue data from proxy data |
| `006-instrument-registry.sql` | Instrument registry: instruments, listings, screener runs, versioned universes |
| `007-backtest-results.sql` | Backtest runs, result matrix and selected configurations |
| `008-best-config-series-count.sql` | Number of series behind each selected configuration |
| `009-best-config-concentration.sql` | Share of each pooled result carried by one series |

Postgres runs these automatically on an empty volume only. Scripts from `006` on are
written to be safe to run twice and are applied by hand to an existing database:

```bash
docker exec -i timescaledb psql -U trading -d trading_data < docker/init-scripts/006-instrument-registry.sql
```

## Kafka Connect sinks

`docker/connect/` defines two JDBC sink connectors: `enriched-klines-sink.json`
(`enriched.klines` to `enriched_klines`) and `enriched-klines-backtest-sink.json`
(`enriched.klines.backtest` to `enriched_klines_backtest`). The JSON files are templates
with credential placeholders, and are the single source of the connector configuration.
`register-sink.sh` registers both; `register-sink-prod.sh` registers only the live one.

## Monitoring

- `docker/prometheus/`: scrape configuration for each stack and alert rules
  (`DiskSpaceLow`, `ServiceDown`, `ContainerNearMemoryLimit`, `KafkaConsumerLagGrowing`,
  `NoCandlesIngested`).
- `docker/alertmanager/`: Telegram routing template and message format. Operational
  alerts use a bot separate from the one that sends trading signals, so that a failed
  notification service cannot silence its own alert.
- `docker/grafana/`: provisioned Prometheus datasource and dashboards for the Binance
  producer, Hyperliquid producer, signal engine, notification service, host, containers
  and pipeline. Grafana covers monitoring only; charts belong to the frontend.

On Docker Desktop for Mac, the container and root-disk panels and their alerts show no
data: cAdvisor cannot resolve container names and node-exporter sees the Linux VM's
filesystems.

## Scripts

`scripts/` expects the sibling repositories (`backtest-analyzer`, `docs`,
`data-downloader`, `trading-data-processing-core`) checked out next to this one.

| Script | Purpose |
|---|---|
| `registry_seed.py` | Seeds the instrument registry from the universe and coverage CSVs |
| `registry_publish.py` | Publishes the active registry version to the compacted topic `config.instruments` |
| `registry_db.py` | Shared Postgres access for the registry scripts |
| `screener.py` | Screens Binance and Hyperliquid candidates and can draft a new universe version |
| `backfill_universe.py` | Drives the historical data loaders over the universe, one job at a time, resumable |
| `coverage_report.py` | Reports bar coverage, gaps and evidence tier for each series |
| `replay_sweep.py` | Replays history through the signal engine once per configuration and exports the results |
| `run_sweep.py` | Runs the analyzer sweep over the exports into the results tables |
| `run_selection.py` | Selects configurations from a sweep and records out-of-sample evidence |
| `granularity_ladder.py` | Portfolio-level out-of-sample comparison of configuration granularity levels |
| `stop_swap_ladder.py` | The shipped configuration with only the stop strategy swapped, at portfolio level |
| `publish_best_config.py` | Writes selected per-instrument overrides to the registry (dry run by default) |
| `results_db.py` | Shared Postgres access for the results tables |

## Tests

```bash
pip install -r scripts/requirements.txt
python -m pytest scripts/tests
```

Without `REGISTRY_ADMIN_DSN`, the tests that need a database are skipped. To run all of
them, start the development stack and set the variable to a role that may create
databases; each test module works in a throwaway database:

```bash
export REGISTRY_ADMIN_DSN="postgresql://<TIMESCALEDB_USER>:<TIMESCALEDB_PASSWORD>@localhost:5432/trading_data"
```

`test_registry_publish.py` also needs the stack's Kafka broker and Schema Registry. CI
runs the compose validation and every test except `test_registry_publish.py`, against a
throwaway TimescaleDB container.

References to `docs/plans/...` and "Phase N" in code comments point to the engineering log
in the [docs repository](https://github.com/stitch80-trading-system/docs).

## Demo

[demo/](demo/) is a small self-contained stack: the chart viewer and research pages over
pre-computed sample data, without Kafka or the engine. With `trading-frontend` checked out
next to this repository, run `docker compose -f demo/compose.yaml up --build` and open
<http://localhost:3100/charts>.

## License

[MIT](LICENSE)
