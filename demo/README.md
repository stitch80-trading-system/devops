# Demo

The chart viewer and the research pages over a small, pre-computed sample of the system's
data. It does not run Kafka, the producers or the signal engine; nothing is computed while
it runs. For the full pipeline use [`docker/full-stack.yaml`](../docker/full-stack.yaml).

## Run

The frontend is built from a sibling checkout, so both repositories must be side by side:

```
parent/
├── devops/
└── trading-frontend/
```

From `devops/`:

```bash
docker compose -f demo/compose.yaml up --build
```

Then open <http://localhost:3100/charts>. The first run needs network access to pull the
images and build the frontend. Later runs start from the local images.

If the first start was interrupted, the database stays unhealthy: run the `down -v`
command below and start again.

To stop and delete the demo database:

```bash
docker compose -f demo/compose.yaml down -v
```

The stack publishes only port 3100, on `127.0.0.1`, and uses its own volume, so it does
not touch the development stack or its data.

## What is in the sample

| Data | Content |
|---|---|
| Candles | BTCUSDT, ETHUSDT and SOLUSDT, `1d` and `4h`, from listing to 2026-09-06, with indicators and signals. These six series are the ones the chart viewer lists. |
| Registry | The whole universe (222 series), with every series except these six disabled |
| Backtests | One run (`phase7-20260910-d`). For the six series: train and test figures for every configuration. For all other series: train and test figures for the shipped and the selected configurations only. For every series: per-signal-type figures for the shipped settings. |

What the backtest pages show:

- The Backtests page pools a configuration across instruments. For the shipped and the
  selected configurations it covers the same series as the full database, so the selection
  table's pooled and concentration figures are recomputed from real rows. Choosing any
  other configuration in the form pools only the three sample symbols.
- A series page for one of the six sample series lists every configuration.
- A series page for any other series (reached from the instrument or selection tables)
  lists only the shipped and selected configurations, although its heading says "every".
  These are all `V1-SL`, so choosing another exit variant there shows no configuration
  rows. Its "Open chart" link reports that the series is not in the registry, because the
  demo holds no candles for it.

The files are in `data/` (about 9 MB), one gzipped CSV per table (candles one per series).
On first start `initdb/00-load.sh` applies the migrations from `docker/init-scripts/` and
loads them.

## Provenance and limits

The six candle files are Binance USD-M futures public kline data. The registry and the
backtest results cover 222 series from three venues: Binance, Hyperliquid and Yahoo
Finance. The Yahoo series are proxy data, marked `data_source=proxy` with evidence tier
B. The candles of the series outside the six are not included.

Indicators, signals and stop prices were computed by the signal engine, and the backtest
figures by the backtest analyzer. It is a sample for demonstration and is not for trading.
The strategy behind the signals failed its out-of-sample test
([review](https://github.com/stitch80-trading-system/docs/blob/main/reports/2026-12-22-ema-wave-go-no-go-review.md)).

## Screenshots

Chart viewer, BTCUSDT 1d:

![Chart viewer showing BTCUSDT daily candles with EMA ribbon and signal markers](screenshots/charts.png)

Backtests:

![Backtests page showing the run header, reading rules and train and test figures pooled over 33 series](screenshots/backtests.png)
