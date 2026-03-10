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

echo "Registering enriched-klines-sink connector..."

curl -X POST "http://${CONNECT_HOST}/connectors" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "enriched-klines-sink",
    "config": {
      "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
      "tasks.max": "1",

      "topics": "enriched.klines",

      "connection.url": "jdbc:postgresql://timescaledb:5432/'"${TIMESCALEDB_DB}"'",
      "connection.user": "'"${TIMESCALEDB_USER}"'",
      "connection.password": "'"${TIMESCALEDB_PASSWORD}"'",

      "table.name.format": "enriched_klines",

      "pk.mode": "record_value",
      "pk.fields": "symbol,open_time,interval",

      "insert.mode": "upsert",
      "auto.create": "false",
      "auto.evolve": "false",

      "key.converter": "org.apache.kafka.connect.storage.StringConverter",
      "value.converter": "io.confluent.connect.avro.AvroConverter",
      "value.converter.schema.registry.url": "http://schema-registry:8081",

      "transforms": "castNumeric,convertOpenTime,convertCloseTime,convertProcessingTime,renameFields",

      "transforms.castNumeric.type": "org.apache.kafka.connect.transforms.Cast$Value",
      "transforms.castNumeric.spec": "open:float64,high:float64,low:float64,close:float64,baseVolume:float64,quoteVolume:float64",

      "transforms.convertOpenTime.type": "org.apache.kafka.connect.transforms.TimestampConverter$Value",
      "transforms.convertOpenTime.field": "openTime",
      "transforms.convertOpenTime.target.type": "Timestamp",
      "transforms.convertOpenTime.unix.precision": "milliseconds",

      "transforms.convertCloseTime.type": "org.apache.kafka.connect.transforms.TimestampConverter$Value",
      "transforms.convertCloseTime.field": "closeTime",
      "transforms.convertCloseTime.target.type": "Timestamp",
      "transforms.convertCloseTime.unix.precision": "milliseconds",

      "transforms.convertProcessingTime.type": "org.apache.kafka.connect.transforms.TimestampConverter$Value",
      "transforms.convertProcessingTime.field": "processingTime",
      "transforms.convertProcessingTime.target.type": "Timestamp",
      "transforms.convertProcessingTime.unix.precision": "milliseconds",

      "transforms.renameFields.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
      "transforms.renameFields.renames": "openTime:open_time,closeTime:close_time,baseVolume:base_volume,quoteVolume:quote_volume,numberOfTrades:number_of_trades,stochK:stoch_k,stochD:stoch_d,ema20:ema_20,ema50:ema_50,signalType:signal_type,slStrategy:sl_strategy,slPct:sl_pct,slPrice:sl_price,tp1Price:tp1_price,tp2Price:tp2_price,tp3Price:tp3_price,bullishDivergence:bullish_divergence,bearishDivergence:bearish_divergence,hiddenBullishDivergence:hidden_bullish_divergence,hiddenBearishDivergence:hidden_bearish_divergence,processingTime:processing_time,ema34High:ema_34_high,ema34Close:ema_34_close,ema34Low:ema_34_low,ema8:ema_8,ema21:ema_21,ewSignal:ew_signal,ewSignalType:ew_signal_type,ewSlStrategy:ew_sl_strategy,ewSlPct:ew_sl_pct,ewSlPrice:ew_sl_price,ewTp1Price:ew_tp1_price,ewTp2Price:ew_tp2_price,ewTp3Price:ew_tp3_price"
    }
  }'

echo ""
echo ""

echo "Registering enriched-klines-backtest-sink connector..."

curl -X POST "http://${CONNECT_HOST}/connectors" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "enriched-klines-backtest-sink",
    "config": {
      "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
      "tasks.max": "1",

      "topics": "enriched.klines.backtest",

      "connection.url": "jdbc:postgresql://timescaledb:5432/'"${TIMESCALEDB_DB}"'",
      "connection.user": "'"${TIMESCALEDB_USER}"'",
      "connection.password": "'"${TIMESCALEDB_PASSWORD}"'",

      "table.name.format": "enriched_klines_backtest",

      "pk.mode": "record_value",
      "pk.fields": "symbol,open_time,interval",

      "insert.mode": "upsert",
      "auto.create": "false",
      "auto.evolve": "false",

      "key.converter": "org.apache.kafka.connect.storage.StringConverter",
      "value.converter": "io.confluent.connect.avro.AvroConverter",
      "value.converter.schema.registry.url": "http://schema-registry:8081",

      "transforms": "castNumeric,convertOpenTime,convertCloseTime,convertProcessingTime,renameFields",

      "transforms.castNumeric.type": "org.apache.kafka.connect.transforms.Cast$Value",
      "transforms.castNumeric.spec": "open:float64,high:float64,low:float64,close:float64,baseVolume:float64,quoteVolume:float64",

      "transforms.convertOpenTime.type": "org.apache.kafka.connect.transforms.TimestampConverter$Value",
      "transforms.convertOpenTime.field": "openTime",
      "transforms.convertOpenTime.target.type": "Timestamp",
      "transforms.convertOpenTime.unix.precision": "milliseconds",

      "transforms.convertCloseTime.type": "org.apache.kafka.connect.transforms.TimestampConverter$Value",
      "transforms.convertCloseTime.field": "closeTime",
      "transforms.convertCloseTime.target.type": "Timestamp",
      "transforms.convertCloseTime.unix.precision": "milliseconds",

      "transforms.convertProcessingTime.type": "org.apache.kafka.connect.transforms.TimestampConverter$Value",
      "transforms.convertProcessingTime.field": "processingTime",
      "transforms.convertProcessingTime.target.type": "Timestamp",
      "transforms.convertProcessingTime.unix.precision": "milliseconds",

      "transforms.renameFields.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
      "transforms.renameFields.renames": "openTime:open_time,closeTime:close_time,baseVolume:base_volume,quoteVolume:quote_volume,numberOfTrades:number_of_trades,stochK:stoch_k,stochD:stoch_d,ema20:ema_20,ema50:ema_50,signalType:signal_type,slStrategy:sl_strategy,slPct:sl_pct,slPrice:sl_price,tp1Price:tp1_price,tp2Price:tp2_price,tp3Price:tp3_price,bullishDivergence:bullish_divergence,bearishDivergence:bearish_divergence,hiddenBullishDivergence:hidden_bullish_divergence,hiddenBearishDivergence:hidden_bearish_divergence,processingTime:processing_time,ema34High:ema_34_high,ema34Close:ema_34_close,ema34Low:ema_34_low,ema8:ema_8,ema21:ema_21,ewSignal:ew_signal,ewSignalType:ew_signal_type,ewSlStrategy:ew_sl_strategy,ewSlPct:ew_sl_pct,ewSlPrice:ew_sl_price,ewTp1Price:ew_tp1_price,ewTp2Price:ew_tp2_price,ewTp3Price:ew_tp3_price"
    }
  }'

echo ""
echo ""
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
