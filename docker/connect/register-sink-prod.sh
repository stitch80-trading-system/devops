#!/bin/bash
# Register the live JDBC Sink connector on production.
#
# Unlike register-sink.sh, this registers ONLY enriched-klines-sink. The backtest
# connector is deliberately absent: production never replays history, so nothing
# publishes to enriched.klines.backtest.
#
# Usage: ./register-sink-prod.sh [CONNECT_HOST]
#   CONNECT_HOST defaults to localhost:8083
#
# Reads TimescaleDB credentials from ../.env.prod (or expects them in the environment):
#   TIMESCALEDB_USER, TIMESCALEDB_PASSWORD, TIMESCALEDB_DB

set -euo pipefail

CONNECT_HOST="${1:-localhost:8083}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${SCRIPT_DIR}/../.env.prod"
if [ -f "$ENV_FILE" ]; then
  set -a
  # shellcheck disable=SC1090
  source "$ENV_FILE"
  set +a
fi

: "${TIMESCALEDB_USER:?TIMESCALEDB_USER is not set. Export it or add to .env.prod}"
: "${TIMESCALEDB_PASSWORD:?TIMESCALEDB_PASSWORD is not set. Export it or add to .env.prod}"
: "${TIMESCALEDB_DB:?TIMESCALEDB_DB is not set. Export it or add to .env.prod}"

echo "Waiting for Kafka Connect to be ready..."
until curl -s -o /dev/null -w "%{http_code}" "http://${CONNECT_HOST}/connectors" | grep -q "200"; do
    echo "  Kafka Connect not ready yet, retrying in 5s..."
    sleep 5
done
echo "Kafka Connect is ready."

# Register from enriched-klines-sink.json beside this script — the same template
# register-sink.sh uses, and the single source of truth for this connector's config.
#
# This config used to be inlined here, and drifted exactly the way the sibling
# script's comment warns about: it was missing the six ew_sl_{atr,swing,ribbon}_*
# renames and, later, dataSource:data_source, while still renaming the columns that
# init-scripts/004-remove-divergence-momentum-columns.sql had already dropped. A
# missing rename does not fail loudly — the sink task dies with "Table is missing
# fields ... and auto-evolution is disabled", which stops every row, not just the
# new column. Adding a field to enriched_klines must touch two JSON templates and
# nothing else.
#
# The template body is {"name": ..., "config": {...}} but this script PUTs to
# /connectors/<name>/config, which takes the inner config object alone. That
# endpoint is create-or-update, so re-running stays safe; POST /connectors would
# 409 on an existing connector.
TEMPLATE="${SCRIPT_DIR}/enriched-klines-sink.json"
[ -f "$TEMPLATE" ] || { echo "Template not found: ${TEMPLATE}" >&2; exit 1; }
command -v python3 >/dev/null 2>&1 || {
  echo "python3 is required to extract the connector config from the template." >&2
  exit 1
}

# The placeholders are substituted with sed, so a secret containing sed's
# replacement metacharacters would corrupt the config silently — '&' expands to the
# whole match. Fail loudly instead.
if [[ "${TIMESCALEDB_PASSWORD}${TIMESCALEDB_USER}${TIMESCALEDB_DB}" == *[\\\|\&]* ]]; then
  echo "TimescaleDB credentials contain one of  | & \\  which breaks sed substitution." >&2
  echo "Change the credential, or switch this script to an env-based substitution." >&2
  exit 1
fi

echo "Registering enriched-klines-sink connector..."

# Secrets go over stdin (--data @-) rather than in curl's argv, so the password
# stays out of the process list. The response body is discarded on purpose: PUT
# /config echoes the full config back, connection.password included.
http_code=$(
  sed -e "s|{{TIMESCALEDB_DB}}|${TIMESCALEDB_DB}|g" \
      -e "s|{{TIMESCALEDB_USER}}|${TIMESCALEDB_USER}|g" \
      -e "s|{{TIMESCALEDB_PASSWORD}}|${TIMESCALEDB_PASSWORD}|g" \
      "$TEMPLATE" \
    | python3 -c 'import json,sys; json.dump(json.load(sys.stdin)["config"], sys.stdout)' \
    | curl -sS -o /dev/null -w "%{http_code}" \
        -X PUT "http://${CONNECT_HOST}/connectors/enriched-klines-sink/config" \
        -H "Content-Type: application/json" \
        --data @-
)
echo "  HTTP ${http_code}"
case "$http_code" in
  2*) ;;
  *)  echo "Registration failed (HTTP ${http_code})." >&2; exit 1 ;;
esac

echo ""
echo "Checking connector status..."
sleep 2
curl -s "http://${CONNECT_HOST}/connectors/enriched-klines-sink/status" | python3 -m json.tool 2>/dev/null || \
curl -s "http://${CONNECT_HOST}/connectors/enriched-klines-sink/status"

echo ""
echo "Done. Live sink registered (backtest sink intentionally not registered)."
