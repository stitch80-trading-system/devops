#!/bin/bash
# Register JDBC Sink Connectors to pipe enriched klines from Kafka to TimescaleDB.
# Registers both the real-time and backtest connectors.
# Run this ONCE after kafka-connect container is healthy.
#
# Usage: ./register-sink.sh [CONNECT_HOST]
#   CONNECT_HOST defaults to localhost:8083
#
# Reads TimescaleDB credentials from ../.env (or expects them as environment variables):
#   TIMESCALEDB_USER, TIMESCALEDB_PASSWORD, TIMESCALEDB_DB

CONNECT_HOST="${1:-localhost:8083}"

# Load .env if present
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${SCRIPT_DIR}/../.env"
if [ -f "$ENV_FILE" ]; then
  set -a
  # shellcheck source=/dev/null
  source "$ENV_FILE"
  set +a
fi

: "${TIMESCALEDB_USER:?TIMESCALEDB_USER is not set. Export it or add to .env}"
: "${TIMESCALEDB_PASSWORD:?TIMESCALEDB_PASSWORD is not set. Export it or add to .env}"
: "${TIMESCALEDB_DB:?TIMESCALEDB_DB is not set. Export it or add to .env}"

echo "Waiting for Kafka Connect to be ready..."
until curl -s -o /dev/null -w "%{http_code}" "http://${CONNECT_HOST}/connectors" | grep -q "200"; do
    echo "  Kafka Connect not ready yet, retrying in 5s..."
    sleep 5
done
echo "Kafka Connect is ready."

# Register from the JSON templates beside this script — they are the single
# source of truth. The connector config used to be inlined here as well, which
# drifted: the templates gained the six ew_sl_{atr,swing,ribbon}_* renames while
# this script kept the stale list, so the sink task died with
# "Table is missing fields ... and auto-evolution is disabled".
#
# Secrets are piped in on stdin (--data @-) rather than passed as an argument,
# so the password never reaches the process list or this script's stdout.
register_connector() {
  local file="$1"
  local name="$2"
  echo "Registering ${name} connector..."
  sed -e "s|{{TIMESCALEDB_DB}}|${TIMESCALEDB_DB}|g" \
      -e "s|{{TIMESCALEDB_USER}}|${TIMESCALEDB_USER}|g" \
      -e "s|{{TIMESCALEDB_PASSWORD}}|${TIMESCALEDB_PASSWORD}|g" \
      "${SCRIPT_DIR}/${file}" \
    | curl -sS -o /dev/null -w "  HTTP %{http_code}\n" \
        -X POST "http://${CONNECT_HOST}/connectors" \
        -H "Content-Type: application/json" \
        --data @-
  echo ""
}

register_connector "enriched-klines-sink.json"          "enriched-klines-sink"
register_connector "enriched-klines-backtest-sink.json" "enriched-klines-backtest-sink"

echo "Checking connector status..."
sleep 2

echo "=== enriched-klines-sink ==="
curl -s "http://${CONNECT_HOST}/connectors/enriched-klines-sink/status" | python3 -m json.tool 2>/dev/null || \
curl -s "http://${CONNECT_HOST}/connectors/enriched-klines-sink/status"

echo ""
echo "=== enriched-klines-backtest-sink ==="
curl -s "http://${CONNECT_HOST}/connectors/enriched-klines-backtest-sink/status" | python3 -m json.tool 2>/dev/null || \
curl -s "http://${CONNECT_HOST}/connectors/enriched-klines-backtest-sink/status"

echo ""
echo "Done. Both connectors registered."
