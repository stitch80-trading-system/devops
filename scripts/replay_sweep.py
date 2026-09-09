"""
Drives the Phase 7 engine replays.

Stage A measured one replay at 69 s over 719,510 input messages, so 89 remaining
replays come to roughly 2.4 hours sequentially. The existing 640,826-row dataset
is already the NONE x E,M,R cell.

Each replay writes to its OWN throwaway topic. Both sink connectors bind exact
topic names (enriched.klines, enriched.klines.backtest) rather than regexes, so
a throwaway topic is never consumed and the real table cannot be polluted.

Per replay: run, wait for completion, export signals, delete the topic. 89
topics at ~642k records each would be tens of GB against 67 GB free, so the
topic goes as soon as its signals are out. Candles are identical across replays
-- the input never changes -- so they are exported ONCE, via the Step 6 bash
recipe (docker exec psql \\COPY), not through this module.

Config override mechanism -- verified against
trading-data-processing-core/src/main/resources/application.conf and the
generated start script before writing replay_env:

  - kafka.* and health/metrics ports DO carry ${?ENV_VAR} substitution, so
    KAFKA_APP_ID, KAFKA_STATE_DIR, KAFKA_BACKTEST_OUTPUT_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS, SCHEMA_REGISTRY_URL, HEALTH_PORT, METRICS_PORT and
    EMA_WAVE_FORWARD_SIGNALS reach the engine as plain environment variables.
  - ema-wave.entry.* and ema-wave.regime-filter.* carry NO ${?...} lines. The
    only override path for those is JVM system properties: AppConfig.load()
    calls ConfigFactory.load() (AppConfig.kt:41), which layers
    ConfigFactory.systemProperties() over application.conf, and the Gradle
    start script (build/install/.../bin/trading-data-processing-core) splices
    $JAVA_OPTS into the java invocation as individual -D arguments. So the four
    entry toggles and the regime-filter mode/threshold travel as
    "-Dapp.ema-wave.entry.reversal-candle=false" style properties inside
    JAVA_OPTS instead.

Do not add ${?...} lines to application.conf for these -- that would be an
engine change, which this plan forbids.
"""
import argparse
import itertools
import json
import os
import pathlib
import subprocess
import time

TOGGLES = ('R', 'M', 'E', 'V')

# Letter -> the HOCON property each toggle sets, reached via a JAVA_OPTS -D
# property rather than an env var (see module docstring).
TOGGLE_PROP = {
    'R': 'app.ema-wave.entry.reversal-candle',
    'M': 'app.ema-wave.entry.ribbon-midpoint',
    'E': 'app.ema-wave.entry.ema21-confluence',
    'V': 'app.ema-wave.entry.volume-confirmation',
}

ENGINE = ('/Users/stitch80/TradingSystem/trading-data-processing-core/build/install/'
          'trading-data-processing-core/bin/trading-data-processing-core')
BOOT = 'kafka-1:9090'                  # bootstrap as seen FROM INSIDE containers
CONNECT_HOST = 'localhost:8083'        # Kafka Connect REST API, from the host

# Step 5 (Option A): clone this connector's config for each replay's staging
# sink rather than reimplementing its Avro field-rename map by hand.
SOURCE_SINK = 'enriched-klines-backtest-sink'
STAGING_TABLE = 'enriched_klines_backtest_staging'
PSQL_BASE = ('docker', 'exec', 'timescaledb', 'psql', '-U', 'trading', '-d', 'trading_data')

# Exact column order the OVERRIDE requires: two leading columns (symbol,
# interval) beyond the ten the brief listed, because one signals.csv holds all
# 222 series for a config and later tasks group by symbol and interval.
# load_signals (Task 2) reads columns by name via csv.DictReader, so the extra
# leading columns are ignored by it and break nothing.
SIGNAL_SELECT = (
    "symbol, interval, open_time, "
    "ew_signal AS signal, ew_signal_type AS signal_type, close, "
    "ew_sl_strategy AS sl_strategy, ew_sl_pct AS sl_pct, ew_sl_price AS sl_price, "
    "ew_sl_atr_price AS sl_atr_price, ew_sl_swing_price AS sl_swing_price, "
    "ew_sl_ribbon_price AS sl_ribbon_price"
)


def entry_subsets():
    """Every non-empty subset of the four entry toggles, canonically sorted."""
    out = []
    for r in range(1, len(TOGGLES) + 1):
        for combo in itertools.combinations(sorted(TOGGLES), r):
            out.append(','.join(sorted(combo)))
    return out


def filter_configs():
    return [('NONE', None), ('ADX', 15.0), ('ADX', 20.0),
            ('ADX', 25.0), ('ADX', 30.0), ('ATR', None)]


def config_key(mode, threshold, toggles):
    thr = 'x' if threshold is None else str(threshold).replace('.', 'p')
    return f'{mode}-{thr}__{toggles.replace(",", "")}'


def parse_config_key(key):
    left, toggles = key.split('__')
    mode, thr = left.split('-', 1)
    return mode, (None if thr == 'x' else float(thr.replace('p', '.'))), \
        ','.join(sorted(toggles))


def replay_env(app_id, state_dir, out_topic, filter_mode, threshold, toggles):
    """
    Two mechanisms (see module docstring): env vars for the keys application.conf
    substitutes with ${?...}, and JAVA_OPTS -D properties for entry.* and
    regime-filter.*, which carry no such substitution.
    """
    env = dict(os.environ)
    env.update({
        'KAFKA_BOOTSTRAP_SERVERS': 'localhost:9092',
        'SCHEMA_REGISTRY_URL': 'http://localhost:8081',
        'KAFKA_APP_ID': app_id,
        'KAFKA_STATE_DIR': state_dir,
        'KAFKA_BACKTEST_OUTPUT_TOPIC': out_topic,
        'HEALTH_PORT': '8181',
        'METRICS_PORT': '9191',
        # Never emit to the signals topic, and thence to Telegram.
        'EMA_WAVE_FORWARD_SIGNALS': 'false',
    })

    on = set(toggles.split(','))
    props = {var: ('true' if letter in on else 'false')
             for letter, var in TOGGLE_PROP.items()}
    props['app.ema-wave.regime-filter.mode'] = filter_mode
    if threshold is not None:
        props['app.ema-wave.regime-filter.adx-threshold'] = str(threshold)

    new_opts = ' '.join(f'-D{key}={value}' for key, value in props.items())
    # Preserve any JAVA_OPTS already in the inherited environment (e.g. a heap
    # size) rather than clobbering it -- the start script combines
    # DEFAULT_JVM_OPTS, JAVA_OPTS and TRADING_DATA_PROCESSING_CORE_OPTS, so
    # dropping an inherited value here would silently discard it.
    inherited = env.get('JAVA_OPTS', '')
    env['JAVA_OPTS'] = f'{inherited} {new_opts}'.strip()
    return env


def _kafka(*args):
    return subprocess.run(('docker', 'exec', 'kafka-connect') + args,
                          capture_output=True, text=True).stdout


def lag_total(group_id):
    """LAG is column 6. Column 5 is LOG-END-OFFSET -- summing it yields a
    'lag' equal to the whole log that never falls.

    group_id is a Kafka consumer group name. Used both for a replay's own
    Kafka Streams application (group id == app_id) and, in wait_for_sink, for
    a staging sink connector's consumer group (group id == connect-<name>) --
    the same LAG-is-column-6 hazard applies to both.
    """
    out = _kafka('kafka-consumer-groups', '--bootstrap-server', BOOT,
                 '--describe', '--group', group_id)
    total = 0
    for line in out.splitlines()[1:]:
        parts = line.split()
        if len(parts) >= 6 and parts[5].isdigit():
            total += int(parts[5])
    return total


def topic_offset(topic):
    out = _kafka('kafka-get-offsets', '--bootstrap-server', BOOT, '--topic', topic)
    return sum(int(l.rsplit(':', 1)[1]) for l in out.splitlines() if ':' in l)


def wait_for_replay(proc, app_id, out_topic, poll=5, ceiling=1800):
    """
    Completion is lag zero AND a stable output offset. Lag zero alone means the
    INPUT is consumed, not that the output is flushed: two Stage A runs over
    identical input gave 642,217 and 642,199 records, the short one stopped 15 s
    after lag hit zero with 18 records still in the producer pipeline.
    """
    start = time.time()
    stable, last = 0, -1
    while time.time() - start < ceiling:
        time.sleep(poll)
        if proc.poll() is not None:
            raise RuntimeError(f'engine exited early, rc={proc.returncode}')
        off = topic_offset(out_topic)
        if lag_total(app_id) == 0 and off > 0 and off == last:
            stable += 1
            if stable >= 3:
                return time.time() - start, off
        else:
            stable = 0
        last = off
    raise TimeoutError(f'{app_id} did not settle within {ceiling}s')


def shutdown(proc):
    """SIGTERM and let Kafka Streams flush. Stage A lost 18 records to a
    kill -9 five seconds behind a SIGTERM."""
    proc.terminate()
    try:
        proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        proc.kill()


def cleanup_topics(app_id, out_topic):
    """
    Delete the replay's output topic AND every internal topic Kafka Streams
    created for it. A Streams app creates its own topics too -- at minimum
    {app_id}-indicator-state-backtest-changelog for the indicator state store
    -- named by prefixing the application id, not just the one topic this
    driver chose. Two from an earlier Stage A timing run
    (phase7-stageA-timing[2]-indicator-state-backtest-changelog) were found
    still sitting in the cluster while this driver was being built, leaked
    exactly because nothing ever deleted anything but the named out_topic.
    Best-effort: a topic that no longer exists is not an error here.
    """
    listing = _kafka('kafka-topics', '--bootstrap-server', BOOT, '--list')
    names = {out_topic}
    names.update(name for name in listing.splitlines() if name.startswith(f'{app_id}-'))
    for name in names:
        _kafka('kafka-topics', '--bootstrap-server', BOOT, '--delete', '--topic', name)


def _psql(sql, check=True):
    result = subprocess.run(PSQL_BASE + ('-t', '-A', '-c', sql),
                            capture_output=True, text=True)
    if check and result.returncode != 0:
        raise RuntimeError(f'psql failed: {result.stderr.strip()}')
    return result.stdout


def _table_count(table):
    out = _psql(f'SELECT count(*) FROM {table}')
    return int(out.strip() or 0)


def ensure_staging_table():
    """
    A plain (non-hypertable) table matching enriched_klines_backtest's own
    columns and primary key -- auto.create/auto.evolve are false on the cloned
    sink config (matching the source connector), so this table must already
    exist with the exact column set the Avro rename transform produces, or the
    sink task dies with "Table is missing fields ... auto-evolution is
    disabled" (see devops/docker/connect/register-sink.sh's own note on this).
    Idempotent -- safe to call before every replay.
    """
    _psql(
        f'CREATE TABLE IF NOT EXISTS {STAGING_TABLE} ('
        'symbol text NOT NULL, interval text NOT NULL, '
        'open_time timestamptz NOT NULL, close_time timestamptz NOT NULL, '
        'open numeric NOT NULL, high numeric NOT NULL, low numeric NOT NULL, '
        'close numeric NOT NULL, base_volume numeric, quote_volume numeric, '
        'number_of_trades bigint, atr double precision, '
        'processing_time timestamptz NOT NULL, '
        'ema_34_high double precision, ema_34_close double precision, '
        'ema_34_low double precision, ema_8 double precision, ema_21 double precision, '
        'adx double precision, ew_signal text, ew_signal_type text, '
        'ew_sl_strategy text, ew_sl_pct double precision, ew_sl_price double precision, '
        'ew_sl_atr_price double precision, ew_sl_atr_pct double precision, '
        'ew_sl_swing_price double precision, ew_sl_swing_pct double precision, '
        'ew_sl_ribbon_price double precision, ew_sl_ribbon_pct double precision, '
        'ew_tp1_price double precision, ew_tp2_price double precision, '
        'ew_tp3_price double precision, data_source text, '
        'PRIMARY KEY (symbol, interval, open_time))'
    )


def _connect_get(path):
    """Returns the parsed JSON body, or None if Connect isn't ready to answer yet
    (used only for polling status -- registration failures use _connect_put_config,
    which raises)."""
    result = subprocess.run(['curl', '-sS', '-f', f'http://{CONNECT_HOST}{path}'],
                            capture_output=True, text=True)
    if result.returncode != 0 or not result.stdout.strip():
        return None
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError:
        return None


def _connect_put_config(name, config):
    """
    Registers/updates a connector. The config (which carries connection.password)
    is sent on stdin (-d @-), never as an argument, so it never reaches the
    process list or any log -- the same convention
    devops/docker/connect/register-sink.sh already uses for this exact secret.
    """
    payload = json.dumps(config)
    result = subprocess.run(
        ['curl', '-sS', '-f', '-X', 'PUT', f'http://{CONNECT_HOST}/connectors/{name}/config',
         '-H', 'Content-Type: application/json', '-d', '@-'],
        input=payload, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f'failed to register connector {name}: {result.stderr.strip()}')


def _connect_delete(name):
    """Best-effort: called from a finally block, must never raise."""
    subprocess.run(['curl', '-sS', '-X', 'DELETE', f'http://{CONNECT_HOST}/connectors/{name}'],
                   capture_output=True, text=True, check=False)


def _wait_for_connector_gone(name, poll=2, ceiling=30):
    """
    Blocks until /connectors/{name}/status 404s. DELETE returns once the config
    change is recorded, which is not necessarily the same moment the task has
    actually stopped consuming -- and the next replay in a full sweep reuses the
    same staging table. In practice the next replay doesn't touch that table
    for another ~70s+ (it has to run wait_for_replay first), which already
    dwarfs a normal Connect rebalance, but this closes the gap outright instead
    of relying on that pacing. Best-effort: swallows a timeout rather than
    raising, since this only runs from a finally block.
    """
    start = time.time()
    while time.time() - start < ceiling:
        if _connect_get(f'/connectors/{name}/status') is None:
            return
        time.sleep(poll)


def wait_for_sink(connector_name, expected_rows, poll=5, ceiling=600):
    """
    Same two-part completion PHILOSOPHY as wait_for_replay -- lag zero is not
    enough on its own -- but NOT the same target. This was tried as an exact
    match first (row count == expected_rows, the topic's settled offset) and
    it is wrong: a live smoke run showed the sink's consumer lag fall to 3
    while the staging table's row count had already been sitting still across
    two manual checks -- not stuck, converged. Kafka Streams re-emits a
    corrected value for the same (symbol, interval, open_time) key more than
    once over a run (that run's topic settled at 642,528 messages; the sink
    upserted them into 640,818 unique rows), so the sink's final row count is
    expected to be LESS than expected_rows, not equal to it -- asserting
    equality spins until the ceiling on every real replay, not just a broken
    one.

    So: lag zero AND the row count stable across repeated polls (this is the
    part that still matters -- lag zero alone means the sink has CONSUMED
    everything, not that the last batch has been WRITTEN yet). expected_rows
    is kept only as a sanity ceiling: under upsert semantics the row count can
    never exceed it, and if it ever did that would be a different, real bug.
    """
    group = f'connect-{connector_name}'
    start = time.time()
    stable, last = 0, -1
    while time.time() - start < ceiling:
        time.sleep(poll)
        status = _connect_get(f'/connectors/{connector_name}/status')
        if status:
            if status.get('connector', {}).get('state') == 'FAILED':
                raise RuntimeError(f'{connector_name} connector failed to start')
            for task in status.get('tasks', []):
                if task.get('state') == 'FAILED':
                    raise RuntimeError(
                        f'{connector_name} task failed: {task.get("trace", "")[:500]}')
        n = _table_count(STAGING_TABLE)
        if n > expected_rows:
            raise RuntimeError(
                f'{connector_name} staging table has {n} rows, more than the '
                f'{expected_rows} the topic ever received -- should be '
                f'impossible under upsert semantics')
        if lag_total(group) == 0 and n > 0 and n == last:
            stable += 1
            if stable >= 3:
                return n
        else:
            stable = 0
        last = n
    raise TimeoutError(
        f'{connector_name} sink did not settle within {ceiling}s '
        f'(last count {last}, topic offset was {expected_rows})')


def export_signals(topic, dest_path, key, expected_rows):
    """
    Option A: register a JDBC sink onto the throwaway topic, writing into a
    staging table, \\COPY it out, then delete the connector (always, even on
    failure) and truncate the table.

    consumer.override.auto.offset.reset is forced to "earliest": this
    connector's consumer group is brand new every time, with no committed
    offset, and it is registered onto a topic that is already fully written --
    the engine has already shut down by the time this runs. The Kafka Connect
    worker here sets no consumer.auto.offset.reset override (verified via
    `docker inspect kafka-connect`), so the framework default of "latest"
    would apply, and a fresh consumer group defaulting to "latest" against a
    static topic reads nothing: lag would read 0 on the very first poll and
    wait_for_sink would report a false "done" with an empty staging table --
    the identical looks-like-success failure the JAVA_OPTS mechanism above is
    guarded against.
    """
    ensure_staging_table()
    _psql(f'TRUNCATE {STAGING_TABLE}')

    base = _connect_get(f'/connectors/{SOURCE_SINK}/config')
    if base is None:
        raise RuntimeError(f'could not fetch config for {SOURCE_SINK} -- is Connect up?')
    name = f'phase7-sink-{key}'
    config = dict(base)
    config['topics'] = topic
    config['table.name.format'] = STAGING_TABLE
    config['name'] = name
    config['consumer.override.auto.offset.reset'] = 'earliest'
    # base may carry a stale "name" from the fetched connector; the PUT URL's
    # name is authoritative but keep the body's name field consistent with it.

    try:
        _connect_put_config(name, config)
        wait_for_sink(name, expected_rows)

        tmp = f'/tmp/p7_signals_{name}.csv'
        _psql(
            f"\\copy (SELECT {SIGNAL_SELECT} FROM {STAGING_TABLE} "
            f"WHERE ew_signal IS NOT NULL ORDER BY symbol, interval, open_time) "
            f"TO '{tmp}' CSV HEADER"
        )
        subprocess.run(['docker', 'cp', f'timescaledb:{tmp}', str(dest_path)], check=True)
        subprocess.run(['docker', 'exec', 'timescaledb', 'rm', '-f', tmp], check=False)
    finally:
        _connect_delete(name)
        _wait_for_connector_gone(name)
        _psql(f'TRUNCATE {STAGING_TABLE}', check=False)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-dir', required=True)
    ap.add_argument('--only', help='a single config_key, for a smoke run')
    ap.add_argument('--skip-baseline', action='store_true',
                    help='skip NONE-x__EMR, already in enriched_klines_backtest')
    args = ap.parse_args()

    out_root = pathlib.Path(args.out_dir)
    out_root.mkdir(parents=True, exist_ok=True)

    keys = [config_key(m, t, s)
            for (m, t) in filter_configs() for s in entry_subsets()]
    if args.only:
        keys = [args.only]
    elif args.skip_baseline:
        keys = [k for k in keys if k != config_key('NONE', None, 'E,M,R')]

    for n, key in enumerate(keys, 1):
        mode, thr, toggles = parse_config_key(key)
        dest = out_root / key
        if (dest / 'signals.csv').exists():
            print(f'[{n}/{len(keys)}] {key} already exported, skipping', flush=True)
            continue
        app_id = f'phase7-{key}'
        state_dir = f'/tmp/ks-phase7-{key}'
        out_topic = f'enriched.klines.backtest.p7.{key}'
        subprocess.run(['rm', '-rf', state_dir], check=False)

        # flush=True on every progress line below -- stdout is fully
        # block-buffered when redirected to a file/pipe (confirmed while
        # smoke-testing: a killed run's log had none of these lines even
        # though it had been running for minutes), and a live 89-replay sweep
        # over ~2.4 hours needs its progress visible as it happens, not only
        # once the whole thing exits or crashes.
        print(f'[{n}/{len(keys)}] {key} — starting', flush=True)
        env = replay_env(app_id, state_dir, out_topic, mode, thr, toggles)
        # Captured to a file, not DEVNULL: while building this driver, a replay
        # sat idle for 5+ minutes with input lag at 0 but nothing on the output
        # topic (turned out to be a stale port bind from an unrelated leftover
        # process, not this driver's bug -- but with stdout/stderr on DEVNULL
        # there was no way to tell from the outside, and it cost real time to
        # diagnose blind). One log per config key; not cleaned up automatically
        # since each is cheap next to a 642k-record replay and useful later.
        engine_log_path = out_root / f'{key}.engine.log'
        with open(engine_log_path, 'w') as engine_log:
            proc = subprocess.Popen([ENGINE], env=env,
                                    stdout=engine_log, stderr=subprocess.STDOUT)
        # Everything from here on must run even if a replay or its export
        # fails -- a leaked connector or topic would corrupt the next replay,
        # and 89 leaked topics at ~642k records each would exhaust local disk.
        try:
            # records is the settled TOPIC offset -- every message the engine
            # produced, including any same-key re-emits. It is passed to
            # export_signals as a sanity ceiling for the sink's deduplicated
            # row count, not as the row count's target (see wait_for_sink).
            secs, records = wait_for_replay(proc, app_id, out_topic)
            print(f'    settled in {secs:.0f}s, {records} records', flush=True)
            dest.mkdir(parents=True, exist_ok=True)
            export_signals(out_topic, dest / 'signals.csv', key, records)
            print(f'    exported {dest / "signals.csv"}', flush=True)
        finally:
            shutdown(proc)
            cleanup_topics(app_id, out_topic)
            subprocess.run(['rm', '-rf', state_dir], check=False)


if __name__ == '__main__':
    main()
