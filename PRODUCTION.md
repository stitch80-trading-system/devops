# Production Deployment

> [!NOTE]
> Historical. The server this runbook describes was decommissioned in 2026 and the deploy workflow was removed. The document is kept as a record of how the single-host production stack was built and operated.

Target: a single Hetzner box — currently `hz1`, 8 vCPU / 15 GiB / 150 GB, Ubuntu 26.04.
Signal-only — no live execution, no historical replay, no backtesting.

`full-stack.yaml` remains the dev/research stack and is unchanged. Production uses
`prod.yaml`, which is a different compose project (`trading-prod`), so the two never
share volumes or container names.

## What is different from dev

| | dev (`full-stack.yaml`) | prod (`prod.yaml`) |
|---|---|---|
| Kafka | 3 brokers, RF=3 for internal topics | 1 broker, RF=1 everywhere |
| Conduktor + Cortex + its Postgres | yes (~4.1 GB) | no — tunnel a local Conduktor instead |
| JVM heaps | unset (25% of host RAM each) | explicit `-Xmx` on all seven JVMs |
| Container memory limits | none | `deploy.resources.limits` on every service |
| Ports | published on all interfaces | bound to `127.0.0.1` only |
| Backtest branch | on | off (`KAFKA_BACKTEST_BRANCH_ENABLED=false`) |
| Backtest JDBC sink | registered | not registered |
| Prometheus | 5s scrape, 7d retention | 30s scrape, 30d retention |
| Historical data loaders | run on demand | not deployed |


## Single-broker requirements

Four broker settings default to 3 or 2 and make topic creation fail on one node.
`prod.yaml` sets all of them, but the one that matters most is the transaction state log:
the Signal Engine runs `processing-guarantee = exactly_once_v2`, and if
`__transaction_state` cannot be created, **Kafka Streams never starts**.

```
KAFKA_CFG_OFFSETS_TOPIC_REPLICATION_FACTOR=1
KAFKA_CFG_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1
KAFKA_CFG_TRANSACTION_STATE_LOG_MIN_ISR=1
KAFKA_CFG_DEFAULT_REPLICATION_FACTOR=1
```

Schema Registry (`_schemas`) and Kafka Connect (its three internal topics) default to
RF=3 too and are set to 1 in the same file. The host JVMs create their own topics and
read `KAFKA_REPLICATION_FACTOR` from the environment — that must be `1` as well.

## Host preparation

One-time, as root. Idempotent enough to re-run.

```bash
# Non-root deploy user — the deploy workflow (since removed, see git history) used this;
# it needs docker, not sudo
adduser --disabled-password --gecos "" deploy
install -d -m 700 -o deploy -g deploy /home/deploy/.ssh
cp /root/.ssh/authorized_keys /home/deploy/.ssh/authorized_keys
chown deploy:deploy /home/deploy/.ssh/authorized_keys
chmod 600 /home/deploy/.ssh/authorized_keys

# Swap — a producer REST warmup is the spikiest moment on the box
fallocate -l 4G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
echo '/swapfile none swap sw 0 0' >> /etc/fstab
echo 'vm.swappiness=10' > /etc/sysctl.d/99-swap.conf && sysctl -p /etc/sysctl.d/99-swap.conf

# Docker Engine + Compose plugin
apt-get update && apt-get install -y ca-certificates curl
install -m 0755 -d /etc/apt/keyrings
curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] \
  https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo $VERSION_CODENAME) stable" \
  > /etc/apt/sources.list.d/docker.list
apt-get update && apt-get install -y docker-ce docker-ce-cli containerd.io \
  docker-buildx-plugin docker-compose-plugin
usermod -aG docker deploy

# Firewall — every stack port is loopback-bound, so only SSH needs to be open
ufw default deny incoming && ufw default allow outgoing
ufw allow 22/tcp && ufw --force enable

# Layout
mkdir -p /opt/trading /etc/trading /var/lib/trading/kafka-streams
chown -R deploy:deploy /opt/trading /var/lib/trading && chmod 750 /etc/trading
```

Confirm `ssh deploy@<server> docker ps` works before going further. When enabling `ufw`
over SSH, arm a rollback first so a mistake cannot lock you out:

```bash
nohup sh -c "sleep 120; ufw --force disable" >/dev/null 2>&1 &   # cancel with kill <pid>
```

Once verified, consider `PermitRootLogin no` in `/etc/ssh/sshd_config`.

## First deploy

Prerequisites on the box: Docker Engine + Compose V2, JDK 21, and a `deploy` user in the `docker` group (see Host preparation above).

```bash
# 0. Copy the stack up, from devops/ on your workstation. Bootstrapping by rsync
#    rather than git clone keeps GitHub credentials off the server entirely.
#    /opt/trading/devops must exist first — rsync only creates the last path component.
ssh deploy@<server> 'mkdir -p /opt/trading/devops'
rsync -az --delete \
  --exclude '.env' --exclude '.env.prod' --exclude '.DS_Store' --exclude '.idea' \
  docker/ deploy@<server>:/opt/trading/devops/docker/
rsync -az --delete --exclude '.DS_Store' --exclude '.idea' \
  prod/ deploy@<server>:/opt/trading/devops/prod/

# 1. Infrastructure — on the server
cd /opt/trading/devops/docker
cp .env.prod.example .env.prod && chmod 600 .env.prod
# alertmanager.yml is git-ignored and prod.yaml bind-mounts it read-only, so it must
# exist before `up -d` — otherwise Docker creates a directory at that path and
# Alertmanager restart-loops. bot_token / chat_id must be a separate, operator-only
# Telegram bot and chat — never the one notification-service uses for trading signals.
cp alertmanager/alertmanager.yml.example alertmanager/alertmanager.yml && chmod 600 alertmanager/alertmanager.yml
docker run --rm bitnamilegacy/kafka:latest kafka-storage.sh random-uuid   # KAFKA_KRAFT_CLUSTER_ID
$EDITOR .env.prod
$EDITOR alertmanager/alertmanager.yml
docker compose --env-file .env.prod -f prod.yaml up -d
docker compose --env-file .env.prod -f prod.yaml ps

# 2. JDBC sink (live only — the backtest connector is deliberately absent)
./connect/register-sink-prod.sh

# 3. Host services (/etc/trading and /var/lib/trading exist from Host preparation)
sudo cp ../prod/host-services.env.example /etc/trading/host-services.env
sudo chmod 600 /etc/trading/host-services.env
$EDITOR /etc/trading/host-services.env

# 4. Build and install each JVM service
cd <module> && ./gradlew installDist
sudo cp -r build/install/<module> /opt/trading/
sudo cp ../devops/prod/trading-signal-engine.service.example \
        /etc/systemd/system/trading-signal-engine.service
sudo systemctl daemon-reload && sudo systemctl enable --now trading-signal-engine
```

Repeat step 4 for `binance-kafka-producer`, `hyperliquid-kafka-producer` and
`notification-service`.

On first start the producers run a REST warmup (150 days for Binance, 50 for
Hyperliquid) to fill the indicator buffers. That is a few minutes of REST paging, then
the pipeline settles to its normal ~400 records/day.

## Access — everything is loopback-bound

No service is reachable from the internet. Reach them over SSH:

```bash
# Grafana, Prometheus, Kafka Connect, Alertmanager (open http://localhost:9093 once the
# tunnel is up to silence a flapping alert mid-incident)
ssh -L 3000:localhost:3000 -L 9090:localhost:9090 -L 8083:localhost:8083 -L 9093:localhost:9093 deploy@<server>

# Kafka, for a local Conduktor
ssh -L 9092:localhost:9092 -L 8081:localhost:8081 deploy@<server>
```

**The Kafka tunnel must be `9092:localhost:9092` — same port on both ends.** The broker
advertises its EXTERNAL listener as `localhost:9092` (that is what `HOST_EXTERNAL=localhost`
means), so a client that dials `localhost:19092` gets handed `localhost:9092` on the
metadata response and then fails to connect. The port has to match.

Point your local Conduktor at `localhost:9092` with Schema Registry `http://localhost:8081`
while the tunnel is up.

If you later want direct access, put Kafka behind a firewall allowlist and change
`HOST_EXTERNAL` to the reachable address — but note the broker is PLAINTEXT with no
authentication, so it must never be exposed to the open internet.

## Memory budget

Ceilings, not expected usage. Steady state should sit well under each.

| | limit |
|---|---|
| kafka-1 (`-Xmx1g`) | 1750 M |
| timescaledb (`shared_buffers=1GB`) | 2048 M |
| kafka-connect (`-Xmx768m`) | 1536 M |
| prometheus | 1024 M |
| schema-registry (`-Xmx384m`) | 768 M |
| grafana | 512 M |
| node-exporter | 128 M |
| cadvisor | 256 M |
| kafka-exporter | 128 M |
| postgres-exporter | 64 M |
| alertmanager | 256 M |
| **containers** | **≈ 8.3 GB** |
| Signal Engine (`-Xmx768m` + RocksDB, 3 tasks) | ~1.2 G |
| 2 producers + notifier (`-Xmx256m` each) | ~1.4 G |
| **host JVMs** | **≈ 2.6 GB** |
| OS + Docker daemon | ~1 GB |
| **total ceiling** | **≈ 11.9 GB of 15 GiB** |

Disabling the backtest branch drops the engine from 4 stream tasks to 3, which is one
fewer RocksDB instance (50 MB block cache + write buffers) off-heap.

## Re-auditing the hardware later

node-exporter and 30-day Prometheus retention exist for this. After a few weeks:

```promql
# Peak host memory actually used
max_over_time((node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes)[30d:])

# Host CPU, 95th percentile
quantile_over_time(0.95, (1 - rate(node_cpu_seconds_total{mode="idle"}[5m]))[30d:])

# JVM heap headroom per service — are the -Xmx caps too tight or too generous?
max by (app) (max_over_time(jvm_memory_used_bytes{area="heap"}[30d]))

# Disk growth rate
predict_linear(node_filesystem_avail_bytes{mountpoint="/",fstype!~"tmpfs|overlay"}[7d], 86400 * 90)
```

If peak host memory stays under ~7 GB and p95 CPU under ~25%, an 8 GB box is viable
and you can halve the bill. If heap gauges sit near their caps, raise the specific
`-Xmx` rather than the whole machine.

Also worth checking: `docker stats --no-stream` during a producer warmup (restart one
producer to trigger it) — that burst, not the idle number, is the real peak.
