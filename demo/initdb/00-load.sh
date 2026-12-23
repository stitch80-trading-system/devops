#!/bin/bash
# Runs once, when the demo database volume is empty: applies the repository's
# migrations in order, then loads the sample data from /data.
set -euo pipefail

run() { psql -v ON_ERROR_STOP=1 -q -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"; }

for migration in /migrations/*.sql; do
  run -f "$migration"
done

# The header line names the columns, so loading does not depend on column order.
load() {
  local table="$1" file="$2" columns
  columns=$(gzip -dc "$file" | sed -n '1p')
  gzip -dc "$file" | run -c "\\copy $table ($columns) from stdin with (format csv, header)"
}

# Parents before children (foreign keys).
for table in screener_run universe_version instrument listing universe_member \
             backtest_run backtest_result instrument_best_config; do
  load "$table" "/data/$table.csv.gz"
done

for file in /data/enriched_klines_backtest_*.csv.gz; do
  load enriched_klines_backtest "$file"
done

run -c "analyze"

# Last step: the db healthcheck requires this table. If the seed is interrupted it
# never appears, so the half-loaded database is not reported as healthy.
run -c "create table demo_seed_complete as select now() as completed_at"
