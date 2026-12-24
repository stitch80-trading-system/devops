"""
Drives the Phase 7 engine replays.

The full grid is 90 config keys (6 regime-filter configs x 15 non-empty entry
subsets), so a default run is 90 sequential replays; --skip-baseline drops the
NONE-x__EMR cell (already materialised as the 640,826-row
enriched_klines_backtest dataset) and runs the remaining 89.

Budget ~3.5 minutes per key, so ~5 hours for a full sweep -- NOT the ~2.4 hours
an earlier 69 s replay timing implied, because it covered only the first half.
Measured end to end on ATR-x__EMR: 113 s for the engine to consume all 719,510
input messages and settle its output topic, then ~78 s more for the sink to load
640,818 staging rows, export them and tear itself down.

Each replay writes to its OWN throwaway topic. Both sink connectors bind exact
topic names (enriched.klines, enriched.klines.backtest) rather than regexes, so
a throwaway topic is never consumed and the real table cannot be polluted.

Per replay: clean the identity, run, wait for completion, export signals, delete
the topic. 90 topics at ~642k records each would be tens of GB against 67 GB
free, so the topic goes as soon as its signals are out. Candles are identical
across replays -- the input never changes -- so they are exported ONCE, with a
manual docker exec psql \\COPY, not through this module.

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

WHY THIS FILE IS SO DEFENSIVE
-----------------------------
Every downstream Phase 7 task reads these exports, and each replay's output
topic is DELETED once exported: a short or missing export is unrecoverable
without a 90-minute-plus re-run, and would not surface until the whole analysis
already rested on it. Two failure modes make "looks like it worked" the default
rather than the exception, and both are guarded against explicitly:

  1. Kafka Streams uses application.id AS its consumer group id, and those
     committed offsets live BROKER-side in __consumer_offsets, on the INPUT
     topics. They survive `rm -rf` of the state dir (local RocksDB only), they
     survive cleanup_topics (which deletes the OUTPUT topic and {app_id}-*
     internal topics), and they survive deleting and recreating the output
     topic. A restart under an application.id whose group sits at end-of-log
     resumes at end-of-log, reads nothing, and produces nothing -- while LAG
     correctly reads 0, because the group genuinely IS caught up. Worse, this
     is self-inflicted and self-reinforcing: the driver's own shutdown() sends
     SIGTERM, which COMMITS, so every failure path poisons the exact identity
     it just failed on, and the resume logic re-runs exactly those keys. Hence
     delete_consumer_group, called before AND after every replay, and a
     startup hygiene pass over anything left behind by a hard kill.

  2. LAG == 0 cannot distinguish "consumed everything" from "had nothing to
     consume" or from "has only been assigned some of the 222 input topics"
     (the subscription is a regex, and topics are discovered on a metadata
     refresh). Every completion check here therefore asserts a FLOOR against a
     total measured at runtime, never a ceiling alone: see group_consumed_all,
     wait_for_sink's row floor, and check_export.
"""
import argparse
import collections
import csv
import itertools
import json
import os
import pathlib
import subprocess
import time
import typing

TOGGLES = ('R', 'M', 'E', 'V')

# Letter -> the HOCON property each toggle sets, reached via a JAVA_OPTS -D
# property rather than an env var (see module docstring).
TOGGLE_PROP = {
    'R': 'app.ema-wave.entry.reversal-candle',
    'M': 'app.ema-wave.entry.ribbon-midpoint',
    'E': 'app.ema-wave.entry.ema21-confluence',
    'V': 'app.ema-wave.entry.volume-confirmation',
}

# The engine repo is expected to be checked out next to this one.
ENGINE = str(pathlib.Path(__file__).resolve().parents[2]
             / 'trading-data-processing-core' / 'build' / 'install'
             / 'trading-data-processing-core' / 'bin' / 'trading-data-processing-core')
BOOT = 'kafka-1:9090'                  # bootstrap as seen FROM INSIDE containers
CONNECT_HOST = 'localhost:8083'        # Kafka Connect REST API, from the host

# Clone this connector's config for each replay's staging
# sink rather than reimplementing its Avro field-rename map by hand.
SOURCE_SINK = 'enriched-klines-backtest-sink'
STAGING_TABLE = 'enriched_klines_backtest_staging'
REAL_TABLE = 'enriched_klines_backtest'
PSQL_BASE = ('docker', 'exec', 'timescaledb', 'psql', '-U', 'trading', '-d', 'trading_data')

# The backtest flow's input topics, mirroring kafka.backtest-topic-patterns in
# trading-data-processing-core/src/main/resources/application.conf. The dots are
# escaped here (the conf's own patterns leave them as regex-any, which is
# harmless there but sloppy to copy). The TOTAL number of input messages is
# summed from these at runtime by input_total() rather than hardcoded: the input
# happens to be fixed at 719,510 today, but a hardcoded constant would silently
# become wrong the moment anyone backfills more history, and every floor check
# in this file is derived from that total.
INPUT_TOPIC_PATTERNS = (r'hist\.binance\.klines\..*',
                        r'hist\.hyperliquid\.klines\..*',
                        r'proxy\.yahoo\.klines\..*')

# Topics and consumer groups this driver owns and may delete. The output-topic
# prefix carries a '.p7.' segment precisely so that the real topics
# (enriched.klines, enriched.klines.backtest) can never match it; the 'phase7-'
# prefix covers Kafka Streams' internal topics, which it names by prefixing the
# application id.
SWEEP_TOPIC_PREFIXES = ('phase7-', 'enriched.klines.backtest.p7.')
SWEEP_GROUP_PREFIXES = ('phase7-', 'connect-phase7-sink-')

# Every input candle that clears the engine's indicator warmup produces exactly
# one output row, and warmup depends on indicator periods, not on which entry
# toggles are on -- only the ew_signal_* columns vary with the config. Two
# independent full replays converged on 640,818 deduplicated rows and the real
# table holds 640,826, both against 719,510 input messages: 89.1%. The floor is
# set at 80% so that warmup differences between configs cannot trip it, while a
# materially short run (a resume from mid-input, a partial topic assignment)
# lands far below it. A ceiling exists too -- the row count can never exceed the
# topic's message count under upsert semantics -- but a ceiling alone is what
# let a short-but-plausible export pass as success.
SINK_ROW_FLOOR_FRACTION = 0.80

# The engine writes its output topic with a TRANSACTIONAL producer, so every
# partition's log ends with a COMMIT control batch. A control batch occupies an
# offset but is never handed to a consumer, so a sink that has genuinely read
# every record still commits one short of the log end: LAG sits at exactly 1 per
# partition and never falls. Measured on the ATR-x__EMR verification replay --
# p0 256750/256751, p1 168377/168378, p2 217621/217622, every LAG 1, with the
# staging table already converged. (An earlier run saw the same thing,
# "the sink's consumer lag fall to 3", and read it as noise.)
#
# sink_consumed_all spends this as `expected_partitions * SINK_CONTROL_SLACK_PER_PARTITION`
# against the SUMMED lag across all partitions -- a pooled budget, not a
# per-partition cap. Worst case, one partition could sit the WHOLE pool behind
# while every other partition is exactly caught up, and still pass: on the
# 3-partition case that pool is six offsets against ~642k messages, which still
# cannot hide a short read, and the ROW FLOOR is what actually guards against
# one regardless of how the slack is spent.
#
# The engine's own INPUT group needs no such slack and is given none: the hist.*
# and proxy.* topics are written by the plain, non-transactional loaders, and
# that group settles at current == log-end exactly (719,510 over 222 partitions,
# LAG 0, measured).
SINK_CONTROL_SLACK_PER_PARTITION = 2

# Exact column order of the export: two leading columns (symbol,
# interval) beyond the ten analyzer columns, because one signals.csv holds all
# 222 series for a config and later steps group by symbol and interval.
# load_signals (backtest-analyzer) reads columns by name via csv.DictReader, so the extra
# leading columns are ignored by it and break nothing.
EXPORT_COLUMNS = ('symbol', 'interval', 'open_time', 'signal', 'signal_type',
                  'close', 'sl_strategy', 'sl_pct', 'sl_price', 'sl_atr_price',
                  'sl_swing_price', 'sl_ribbon_price')

SIGNAL_SELECT = (
    "symbol, interval, open_time, "
    "ew_signal AS signal, ew_signal_type AS signal_type, close, "
    "ew_sl_strategy AS sl_strategy, ew_sl_pct AS sl_pct, ew_sl_price AS sl_price, "
    "ew_sl_atr_price AS sl_atr_price, ew_sl_swing_price AS sl_swing_price, "
    "ew_sl_ribbon_price AS sl_ribbon_price"
)

# One input topic == one series, so a full export covers up to 222 distinct
# symbol||interval pairs. The floor is deliberately loose: it is here to catch
# gross breakage (an empty or one-series export, a staging table truncated
# mid-\copy), NOT to police how selective a config is -- a false failure here
# would abort a 90-replay sweep, and the exact floors (group CURRENT-OFFSET vs
# input_total, sink CURRENT-OFFSET vs topic total, the sink row floor) are the
# checks doing the real work. The ADX-25 x E,M smoke run covered 219 of 222.
MIN_EXPORT_SERIES_FRACTION = 0.45

# 90 engine logs in one out_dir is unbounded growth for something read only when
# a replay misbehaves. A SUCCESSFUL replay's log is trimmed to its tail (which
# carries startup, the last processing lines and the shutdown); a FAILED
# replay's log is left whole, because that is the one anybody will actually read.
ENGINE_LOG_KEEP_LINES = 400


# A poll loop makes ~18 CLI calls per replay and there are 90 replays, so a
# single transient `docker exec` hiccup must not abort a ~5-hour sweep. It must
# also never be read as a number -- so a failed probe resets the stability
# counter and retries, and three CONSECUTIVE failures raise.
TOLERATED_POLL_FAILURES = 3


class KafkaCommandError(RuntimeError):
    """A Kafka CLI invocation failed, or answered something unparseable.

    Exists so that a failure can never be mistaken for a number. The original
    _kafka() discarded both the return code and stderr, which made every
    failure indistinguishable from a legitimate zero -- a docker exec failure,
    a restarted kafka-connect or a broker hiccup all summed to lag 0, i.e. to
    'consumed everything'.
    """


class PsqlError(RuntimeError):
    """A psql invocation failed. Distinct from the RuntimeErrors wait_for_sink
    raises for a genuinely broken connector, which must never be retried away."""


class ExportInvalid(RuntimeError):
    """An exported signals.csv failed validation and must not be trusted."""


class GroupProgress(typing.NamedTuple):
    """A consumer group's committed position, summed across its partitions.

    complete is False when any partition showed '-' for CURRENT-OFFSET or LAG
    (no committed offset yet, or a rebalance in flight). Unknown is unknown --
    treating it as zero is what turned a rebalance into a false 'caught up'.
    """
    partitions: int
    current: int
    lag: int
    complete: bool


class ExportFacts(typing.NamedTuple):
    header: tuple
    data_rows: int
    series: int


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


def all_config_keys():
    """The 90 keys the sweep generates, in run order."""
    return [config_key(m, t, s)
            for (m, t) in filter_configs() for s in entry_subsets()]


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


# ---------------------------------------------------------------- Kafka CLI --

def _kafka_run(*args):
    """Raw runner. Callers that must inspect the return code and the message --
    deleting something that may legitimately not exist -- use this directly."""
    return subprocess.run(('docker', 'exec', 'kafka-connect') + args,
                          capture_output=True, text=True)


def _kafka(*args):
    """Run a Kafka CLI inside kafka-connect and return stdout, raising on failure.

    Only the return code is checked here -- a dead container or a bad argument
    both come back non-zero. This function does NOT scan stdout for an embedded
    error message. kafka-consumer-groups is known to exit 0 while printing
    "Error: Consumer group 'x' does not exist." to STDOUT (verified against
    this cluster), but that class of problem is each caller's own job:
    parse_group_describe marks a '-' field incomplete rather than reading it as
    zero, and parse_get_offsets raises on a line it cannot parse as
    topic:partition:offset. A caller that must read an "expected" message off
    stdout itself -- delete_consumer_group, delete_topic -- uses _kafka_run
    directly instead of this function.
    """
    result = _kafka_run(*args)
    if result.returncode != 0:
        raise KafkaCommandError(
            f'{args[0]} failed (rc={result.returncode}): '
            f'{(result.stderr or result.stdout).strip()[:400]}')
    return result.stdout


_REGEX_META = set(r'.^$|()[]{}*+?\\')


def literal_topic_regex(topic):
    """Escape a topic name for kafka-get-offsets' --topic, which takes a REGEX.

    Every topic name here is full of '.', which in a regex matches any
    character -- an unescaped name would happily match a sibling topic and
    inflate the total it is supposed to measure. Only the characters Java's
    Pattern treats as special are escaped; Python's re.escape also escapes '-'
    and '#', which Java tolerates but which makes the argument harder to read
    in a log.
    """
    return ''.join('\\' + c if c in _REGEX_META else c for c in topic)


def parse_group_describe(out):
    """Parse `kafka-consumer-groups --describe` output into a GroupProgress.

    Columns are GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG
    CONSUMER-ID HOST CLIENT-ID -- CURRENT-OFFSET is index 3 and LAG is index 5,
    zero-indexed. Index 4 is LOG-END-OFFSET; summing that as 'lag' yields a
    number equal to the whole log, which never falls.

    Returns None when the group does not exist or has no assigned partitions.
    None means "no answer yet", and callers must treat it as such -- never as
    zero lag.
    """
    if 'does not exist' in out:
        return None
    partitions = current = lag = 0
    complete = True
    for line in out.splitlines():
        parts = line.split()
        if len(parts) < 6 or parts[0] == 'GROUP' or not parts[2].isdigit():
            continue                       # banner, header, or blank line
        partitions += 1
        cur, lg = parts[3], parts[5]
        if cur.isdigit() and lg.isdigit():
            current += int(cur)
            lag += int(lg)
        else:
            complete = False               # '-' during a rebalance: unknown
    if partitions == 0:
        return None
    return GroupProgress(partitions, current, lag, complete)


def describe_group(group_id):
    """GroupProgress for a consumer group, or None if it does not exist yet."""
    return parse_group_describe(
        _kafka('kafka-consumer-groups', '--bootstrap-server', BOOT,
               '--describe', '--group', group_id))


def parse_get_offsets(out):
    """`topic:partition:offset` lines -> (total, partitions).

    Raises on a malformed line rather than skipping it: a truncated or
    error-laden output must not read as a smaller-but-plausible total, since
    that total is the floor every other check is measured against.
    """
    total = partitions = 0
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.rsplit(':', 2)
        if len(parts) != 3 or not parts[2].isdigit():
            raise KafkaCommandError(f'unparseable kafka-get-offsets line: {line!r}')
        total += int(parts[2])
        partitions += 1
    return total, partitions


def topic_offsets(topic):
    """(total messages, partitions) for one topic. (0, 0) if it does not exist."""
    return parse_get_offsets(
        _kafka('kafka-get-offsets', '--bootstrap-server', BOOT,
               '--topic', literal_topic_regex(topic)))


def input_total():
    """(total messages, partitions) across every backtest input topic.

    Measured at runtime, deliberately -- see INPUT_TOPIC_PATTERNS. Raises if
    nothing matched, because a zero total would turn every floor derived from
    it into a check that always passes.
    """
    total, partitions = parse_get_offsets(
        _kafka('kafka-get-offsets', '--bootstrap-server', BOOT,
               '--topic', '|'.join(INPUT_TOPIC_PATTERNS)))
    if partitions == 0:
        raise KafkaCommandError(
            f'no input topics matched {INPUT_TOPIC_PATTERNS} -- refusing to run '
            f'with a zero input total, which would make every floor vacuous')
    return total, partitions


def group_consumed_all(progress, expected_total, expected_partitions):
    """True only when the group's broker-side position is fully caught up:
    assigned exactly expected_partitions partitions, complete (no '-' fields),
    summed CURRENT-OFFSET equal to expected_total, and summed LAG zero.

    LAG == 0 alone is not sufficient. It cannot rule out "has only been
    assigned some of the input topics" -- the engine subscribes by regex and
    discovers topics on a metadata refresh, so an early settle can show lag 0
    over a partial assignment. Requiring progress.partitions ==
    expected_partitions and current == expected_total closes that gap.

    What this predicate does NOT guarantee, despite appearances: CURRENT-OFFSET
    is an absolute, broker-side committed position, not a count of what THIS
    run consumed. A group that resumed from an already-advanced commit and read
    only the remaining tail -- or one restarting on committed offsets that
    already sat at end-of-log, exactly what a SIGTERM'd previous attempt leaves
    behind, and so read nothing at all this run -- reaches the very same
    (current == expected_total, lag == 0) state as a group that read everything
    from scratch. This function cannot tell those apart. The zero-new-output
    extreme is caught by the caller's `off > 0` guard in wait_for_replay; a
    resume that produces SOME but not all of the expected output is caught by
    the sink row floor in wait_for_sink, which is sized off input_total() --
    the full input, measured independently -- rather than off this run's
    possibly-short output topic. progress is None (group absent) => False,
    never "caught up".
    """
    return (progress is not None
            and progress.complete
            and progress.partitions == expected_partitions
            and progress.current == expected_total
            and progress.lag == 0)


def sink_consumed_all(progress, topic_total, expected_partitions):
    """group_consumed_all, tolerant of the trailing transaction control batch.

    Same job -- the sink must have read the WHOLE topic before its row count is
    believed -- but the output topic is transactional and its last offset on
    each partition is a control batch a consumer never sees, so exact equality
    can never be reached. See SINK_CONTROL_SLACK_PER_PARTITION for the measured
    behaviour this tolerates and why the slack cannot hide a short read.

    Everything else is unchanged, and deliberately so: a sink group that read
    nothing sits at LAG == topic_total and is rejected here; a sink group that
    was reset to 'latest' and read nothing sits at LAG 0 with an EMPTY table and
    is rejected by the row floor in wait_for_sink. Both halves are needed.
    """
    if progress is None or not progress.complete:
        return False
    slack = expected_partitions * SINK_CONTROL_SLACK_PER_PARTITION
    return (progress.partitions == expected_partitions
            and progress.lag <= slack
            and progress.current >= topic_total - slack)


def delete_consumer_group(group_id):
    """Delete a consumer group's broker-side committed offsets. Idempotent.

    This is the single most important line in the file; see the module
    docstring's point 1. Returns True if a group was deleted, False if there
    was nothing to delete (the normal first-run case).

    Note that kafka-consumer-groups --delete exits 0 even when the group did
    not exist, printing GroupIdNotFoundException to stdout, so the outcome has
    to be read out of the message rather than the return code. Anything that is
    neither success nor not-found raises: a --delete that silently failed would
    hand the next replay a poisoned identity, which is the failure this whole
    mechanism exists to prevent.
    """
    result = _kafka_run('kafka-consumer-groups', '--bootstrap-server', BOOT,
                        '--delete', '--group', group_id)
    out = (result.stdout or '') + (result.stderr or '')
    if 'GroupIdNotFoundException' in out or 'does not exist' in out:
        return False
    if result.returncode != 0 or 'could not be deleted' in out or 'Error' in out:
        raise KafkaCommandError(
            f'failed to delete consumer group {group_id}: {out.strip()[:400]}')
    return True


def best_effort(label, fn, *args, **kwargs):
    """Run a cleanup call from a finally block without letting it mask the real
    exception, but say loudly that it failed rather than swallowing it.

    Cleanup here is strict by design -- a --delete that quietly failed hands the
    next attempt a poisoned identity -- and strictness inside a finally would
    replace the actual failure with a cleanup error. Every strict call is also
    made again, non-best-effort, before the next replay of that key, and
    startup_hygiene sweeps whatever is still standing at the next invocation.
    """
    try:
        return fn(*args, **kwargs)
    except Exception as exc:                                # noqa: BLE001
        print(f'    WARNING: {label} failed: {exc}', flush=True)
        return None


def retry_once(label, fn, *args, **kwargs):
    """Run fn(*args, **kwargs); if it raises, retry it ONE more time before
    giving up.

    For a strict, non-best-effort call sitting on the critical path, where a
    persistent failure must still abort the run but a single transient
    `docker exec` hiccup, controller move or TimeoutException must not --
    matching the tolerance TOLERATED_POLL_FAILURES already gives the poll
    loops below. Used on cleanup_topics' pre-replay call in main(): unlike the
    finally block's cleanup, that call is not best_effort, and until this fix
    had no tolerance at all -- a single transient failure at key 60 of 89
    would have killed an unattended ~5-hour sweep. Only one retry: a SECOND
    consecutive failure is left to raise, on the view that a cluster still
    failing after a retry is genuinely unusable and the run should stop.
    """
    try:
        return fn(*args, **kwargs)
    except Exception as exc:                                # noqa: BLE001
        print(f'    WARNING: {label} failed, retrying once: {exc}', flush=True)
        return fn(*args, **kwargs)


def is_sweep_topic(name):
    """True for a topic this driver owns and may delete.

    Guards the real topics by construction: 'enriched.klines' and
    'enriched.klines.backtest' do not start with either prefix, and the
    comparison is a prefix match, not a substring one.
    """
    return any(name.startswith(p) for p in SWEEP_TOPIC_PREFIXES)


def is_sweep_group(name):
    """True for a consumer group this driver owns and may delete.

    Must not match the live 'trading-data-processing-core' group nor the real
    sinks' 'connect-enriched-klines-sink' / 'connect-enriched-klines-backtest-sink'.
    """
    return any(name.startswith(p) for p in SWEEP_GROUP_PREFIXES)


def list_topics():
    return [n.strip() for n in
            _kafka('kafka-topics', '--bootstrap-server', BOOT, '--list').splitlines()
            if n.strip()]


def list_groups():
    return [n.strip() for n in
            _kafka('kafka-consumer-groups', '--bootstrap-server', BOOT,
                   '--list').splitlines() if n.strip()]


def delete_topic(name):
    """Delete one topic. Idempotent; a topic that no longer exists is not an
    error, but any OTHER failure is -- a silently failed delete leaks a ~642k
    record topic against 67 GB of free disk, ninety times over."""
    result = _kafka_run('kafka-topics', '--bootstrap-server', BOOT,
                        '--delete', '--topic', name)
    out = (result.stdout or '') + (result.stderr or '')
    if result.returncode == 0:
        return True
    if 'does not exist' in out or 'UnknownTopicOrPartition' in out:
        return False
    raise KafkaCommandError(f'failed to delete topic {name}: {out.strip()[:400]}')


def _wait_for_topics_gone(names, poll=2, ceiling=60):
    """Kafka's topic deletion is asynchronous -- the CLI returns once the
    deletion is queued, not once the partitions are gone. This driver now
    deletes a replay's topics BEFORE the replay as well as after (so a retry of
    a failed key starts genuinely clean), and recreating a topic while its
    predecessor is still being deleted is a real race. Bounded and
    best-effort: past the ceiling we let the engine's own create-topic retry
    deal with it rather than aborting the sweep."""
    wanted = set(names)
    start = time.time()
    while time.time() - start < ceiling:
        if not wanted & set(list_topics()):
            return True
        time.sleep(poll)
    return False


def cleanup_topics(app_id, out_topic, wait_gone=False):
    """
    Reset a replay identity completely: its output topic, every internal topic
    Kafka Streams created for it, and its consumer group.

    Topics are deleted BEFORE the group, and every deletion this call can
    attempt IS attempted, even when an earlier one raises. Topic deletion is
    what reclaims the disk -- a leaked output topic runs ~2-3 GB at ~642k
    records -- so it must never sit gated behind the group delete. A
    GroupNotEmptyException out of delete_consumer_group is realistic here:
    after proc.kill() a group member lingers until the session timeout, and
    that alone must not skip every topic delete the way it used to. Failures
    from any step are collected and re-raised TOGETHER, once everything that
    could be attempted has been; a persistent failure anywhere -- including the
    group, still the poisoned-identity defect the module docstring's point 1
    describes -- still raises. This is tolerance for ordering and for one-off
    transients (see retry_once, used on the pre-replay call in main()), not a
    return to swallowing errors.

    Kafka Streams uses application.id as its consumer group id, and those
    offsets live broker-side on the INPUT topics -- so they survive `rm -rf` of
    the state dir, survive deleting the output topic, and survive this
    function's other topic deletes. See the module docstring's point 1.

    A Streams app also creates its own topics -- at minimum
    {app_id}-indicator-state-backtest-changelog for the indicator state store
    -- named by prefixing the application id, not just the one topic this
    driver chose. Two from an earlier timing run
    (phase7-stageA-timing[2]-indicator-state-backtest-changelog) were found
    still sitting in the cluster while this driver was being built, leaked
    exactly because nothing ever deleted anything but the named out_topic.

    Called BEFORE every replay (wait_gone=True, so the engine never races a
    still-deleting topic) and again in the finally, best-effort there.
    """
    errors = []

    names = {out_topic}
    try:
        names.update(n for n in list_topics() if n.startswith(f'{app_id}-'))
    except Exception as exc:                                # noqa: BLE001
        errors.append(exc)

    gone = []
    for name in sorted(names):
        try:
            if delete_topic(name):
                gone.append(name)
        except Exception as exc:                            # noqa: BLE001
            errors.append(exc)

    if wait_gone and gone:
        try:
            _wait_for_topics_gone(gone)
        except Exception as exc:                            # noqa: BLE001
            errors.append(exc)

    deleted = False
    try:
        deleted = delete_consumer_group(app_id)
    except Exception as exc:                                # noqa: BLE001
        errors.append(exc)

    if errors:
        raise KafkaCommandError(
            f'cleanup_topics({app_id!r}) hit {len(errors)} failure(s) -- every '
            f'attemptable deletion was still attempted: ' +
            '; '.join(str(e) for e in errors)[:800])

    return deleted, gone


def startup_hygiene():
    """Remove anything a previously hard-killed driver left behind. Returns a
    summary dict of what was removed.

    main()'s finally covers exceptions and Ctrl-C. It does NOT cover SIGTERM or
    SIGKILL of the driver itself, and death between _connect_put_config and its
    finally leaves phase7-sink-<key> bound to the shared staging table: the next
    replay truncates that table and registers a SECOND sink onto it, so two
    writers race and the row-stability check reads both. Ports 8181/9191 are
    reused by every replay too, and a BindException on 8181 has already cost
    this project real time once.

    So: before the first replay, sweep every sink connector, topic and consumer
    group this driver owns, and say what was found. Deliberately verbose --
    finding leftovers here is a signal that the previous run died badly.
    """
    removed = {'connectors': [], 'topics': [], 'groups': []}

    for name in (_connect_get('/connectors') or []):
        if name.startswith('phase7-sink-'):
            _connect_delete(name)
            _wait_for_connector_gone(name)
            removed['connectors'].append(name)

    stale_topics = sorted(n for n in list_topics() if is_sweep_topic(n))
    for name in stale_topics:
        if delete_topic(name):
            removed['topics'].append(name)
    if removed['topics']:
        _wait_for_topics_gone(removed['topics'])

    for name in sorted(list_groups()):
        if is_sweep_group(name) and delete_consumer_group(name):
            removed['groups'].append(name)

    return removed


# ------------------------------------------------------------------ Postgres --

def _psql(sql, check=True):
    result = subprocess.run(PSQL_BASE + ('-t', '-A', '-c', sql),
                            capture_output=True, text=True)
    if check and result.returncode != 0:
        raise PsqlError(f'psql failed: {result.stderr.strip()}')
    return result.stdout


def _table_count(table):
    out = _psql(f'SELECT count(*) FROM {table}')
    return int(out.strip() or 0)


def reset_staging_table():
    """(Re)create the staging table as an exact structural copy of the real one.

    LIKE, not a hand-written column list: the previous 34-column DDL duplicated
    enriched_klines_backtest's definition, so any column added to the real table
    would leave this one silently behind and the sink -- which runs with
    auto.create=false / auto.evolve=false, matching the source connector -- would
    die with "Table is missing fields ... auto-evolution is disabled" (see
    devops/docker/connect/register-sink.sh's note on this).

    Not INCLUDING ALL, though it was the obvious candidate: the real table
    carries three secondary indexes beyond its primary key, and INCLUDING ALL
    copies all of them (verified against this database), which would be
    maintained across ~642k upserts on every one of 90 replays for no benefit --
    nothing queries this table except one full scan at the end. INCLUDING
    DEFAULTS INCLUDING CONSTRAINTS takes the exact column set, types and NOT
    NULLs from the real table, and the explicit three-column primary key is the
    one index the sink's upsert mode actually requires.

    DROP-then-CREATE rather than CREATE IF NOT EXISTS, so a table left over from
    an older schema is replaced instead of silently reused. Safe here: this runs
    at the top of export_signals, after the previous replay's connector has been
    deleted and confirmed gone, and after startup_hygiene has removed any leak.
    """
    _psql(f'DROP TABLE IF EXISTS {STAGING_TABLE}')
    _psql(staging_table_ddl())


def staging_table_ddl():
    """The CREATE statement reset_staging_table runs. Split out so a test can
    assert it carries no column list of its own."""
    return (f'CREATE TABLE {STAGING_TABLE} ('
            f'LIKE {REAL_TABLE} INCLUDING DEFAULTS INCLUDING CONSTRAINTS, '
            f'PRIMARY KEY (symbol, interval, open_time))')


# ------------------------------------------------------------ Kafka Connect --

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


# ------------------------------------------------------------------ replays --

def wait_for_replay(proc, app_id, out_topic, in_total, in_partitions,
                    poll=5, ceiling=1800):
    """
    Completion is: the input FULLY consumed, AND a stable output offset.

    "Fully consumed" is group_consumed_all, not lag zero -- lag zero alone means
    the group is caught up with whatever it was assigned and wherever it
    started, which a poisoned or partially-assigned group also satisfies while
    producing nothing.

    Stability is separate and still necessary: lag zero means the INPUT is
    consumed, not that the output is flushed. Two earlier runs over identical
    input gave 642,217 and 642,199 records; the short one stopped 15 s after lag
    hit zero with 18 records still in the producer pipeline.

    Returns (seconds, output topic message total, output topic partitions).
    """
    start = time.time()
    stable, last, misses, progress = 0, -1, 0, None
    while time.time() - start < ceiling:
        time.sleep(poll)
        if proc.poll() is not None:
            raise RuntimeError(f'engine exited early, rc={proc.returncode}')
        try:
            off, parts = topic_offsets(out_topic)
            progress = describe_group(app_id)
        except KafkaCommandError:
            misses += 1
            if misses >= TOLERATED_POLL_FAILURES:
                raise
            stable = 0
            continue
        misses = 0
        if group_consumed_all(progress, in_total, in_partitions) and off > 0 and off == last:
            stable += 1
            if stable >= 3:
                return time.time() - start, off, parts
        else:
            stable = 0
        last = off
    raise TimeoutError(
        f'{app_id} did not settle within {ceiling}s -- last output offset {last}, '
        f'group {progress} against {in_total} messages over {in_partitions} '
        f'input partitions')


def shutdown(proc):
    """SIGTERM and let Kafka Streams flush. An earlier run lost 18 records to a
    kill -9 five seconds behind a SIGTERM.

    Idempotent -- safe to call twice, which matters now that the happy path
    shuts the engine down before the export and the finally shuts it down again.
    The kill is followed by wait(): without it the driver would move on to the
    next replay without confirming the JVM is dead, and every replay rebinds the
    same HEALTH_PORT 8181 and METRICS_PORT 9191.
    """
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=30)


def wait_for_sink(connector_name, topic_total, topic_partitions, row_floor,
                  poll=5, ceiling=600):
    """
    Three conditions, where the original had one and a half.

    1. The sink's consumer group has consumed the WHOLE output topic --
       sink_consumed_all against the settled topic offset, not lag zero. A
       fresh sink group that read nothing also reports lag zero.
    2. The staging table's row count is stable across repeated polls. Lag zero
       means the sink has CONSUMED everything, not that the last batch has been
       WRITTEN.
    3. The row count sits between a FLOOR and a ceiling. The ceiling was
       already here and is nearly free: under upsert semantics the row count can
       never exceed the topic's message count, because Kafka Streams re-emits a
       corrected value for the same (symbol, interval, open_time) key more than
       once over a run (one run's topic settled at 642,528 messages, which the
       sink upserted into 640,818 unique rows -- so asserting EQUALITY here
       spins until the ceiling on every healthy replay, which is why it is a
       ceiling and not a target).

       The FLOOR is the new part and the one that matters: a ceiling is
       satisfied by any smaller number, so a partial replay produced a
       short-but-plausible table, passed every check, and was exported and
       recorded as success. See SINK_ROW_FLOOR_FRACTION for where the floor
       comes from.
    """
    group = f'connect-{connector_name}'
    start = time.time()
    stable, last, misses = 0, -1, 0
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
        try:
            n = _table_count(STAGING_TABLE)
            progress = describe_group(group)
        except (KafkaCommandError, PsqlError):
            misses += 1
            if misses >= TOLERATED_POLL_FAILURES:
                raise
            stable = 0
            continue
        misses = 0
        if n > topic_total:
            raise RuntimeError(
                f'{connector_name} staging table has {n} rows, more than the '
                f'{topic_total} the topic ever received -- should be '
                f'impossible under upsert semantics')
        if sink_consumed_all(progress, topic_total, topic_partitions) and n > 0 and n == last:
            stable += 1
            if stable >= 3:
                if n < row_floor:
                    raise RuntimeError(
                        f'{connector_name} settled at {n} staging rows, below the '
                        f'{row_floor} floor -- the replay was short, not complete')
                return n
        else:
            stable = 0
        last = n
    raise TimeoutError(
        f'{connector_name} sink did not settle within {ceiling}s '
        f'(last count {last}, topic held {topic_total} messages over '
        f'{topic_partitions} partitions)')


# ------------------------------------------------------------------ exports --

def read_export(path):
    """Read an exported signals.csv into the facts check_export judges."""
    with open(path, newline='') as fh:
        reader = csv.reader(fh)
        try:
            header = tuple(next(reader))
        except StopIteration:
            return ExportFacts((), 0, 0)
        series, rows = set(), 0
        for row in reader:
            if not row:
                continue
            rows += 1
            if len(row) >= 2:
                series.add((row[0], row[1]))
    return ExportFacts(header, rows, len(series))


def check_export(facts, max_series):
    """Raise ExportInvalid unless the export looks like a real, full export.

    The resume logic keys off a file's existence, and the output topic is
    deleted straight after the export, so an export that is short but
    syntactically fine is the worst possible outcome: it is skipped forever and
    every downstream number rests on it. Header, row floor and series coverage
    are all checked; see MIN_EXPORT_SERIES_FRACTION on why the coverage floor is
    loose rather than tight.
    """
    if facts.header != EXPORT_COLUMNS:
        raise ExportInvalid(
            f'export header is {facts.header!r}, expected {EXPORT_COLUMNS!r}')
    if facts.data_rows < 1:
        raise ExportInvalid('export has a header and no data rows')
    floor = max(1, int(max_series * MIN_EXPORT_SERIES_FRACTION))
    if facts.series < floor:
        raise ExportInvalid(
            f'export covers {facts.series} symbol||interval series, below the '
            f'{floor} floor ({max_series} exist)')
    if facts.series > max_series:
        raise ExportInvalid(
            f'export covers {facts.series} series, more than the {max_series} '
            f'input topics -- the staging table held rows from somewhere else')
    return facts


def finalize_export(host_tmp, dest_path, max_series):
    """Validate a freshly copied export and move it into place atomically.

    os.replace is atomic within a directory, so a crash leaves either no
    signals.csv or a complete, validated one -- never a partial file that the
    resume logic's exists() check would skip over forever. A file that fails
    validation is deleted rather than left as debris for a later run to trust.
    """
    try:
        facts = check_export(read_export(host_tmp), max_series)
    except BaseException:
        host_tmp.unlink(missing_ok=True)
        raise
    os.replace(host_tmp, dest_path)
    return facts


def export_is_valid(path, max_series):
    """Non-raising form, for deciding whether an existing export may be trusted
    on resume. A bare Path.exists() would trust a file this function rejects."""
    try:
        check_export(read_export(path), max_series)
        return True
    except (OSError, ExportInvalid, csv.Error):
        return False


def export_signals(topic, dest_path, key, topic_total, topic_partitions,
                   row_floor, max_series):
    """
    Option A: register a JDBC sink onto the throwaway topic, writing into a
    staging table, \\COPY it out, validate it, and only then move it into place.
    The connector is always deleted afterwards, even on failure.

    consumer.override.auto.offset.reset is forced to "earliest": this
    connector's consumer group is deleted just below and is therefore brand new
    every time, with no committed offset, and it is registered onto a topic
    that is already fully written -- main() shuts the engine down before
    calling this. The Kafka Connect worker here sets no
    consumer.auto.offset.reset override (verified via `docker inspect
    kafka-connect`), so the framework default of "latest" would apply, and a
    fresh consumer group defaulting to "latest" against a static topic reads
    nothing: lag would read 0 on the very first poll and the sink would report a
    false "done" with an empty staging table.

    The sink's own consumer group is deleted first, for the same reason the
    engine's is: Kafka Connect does NOT delete a sink connector's consumer group
    when the connector is deleted, so a retry of the same key would find
    connect-phase7-sink-<key> already committed at end-of-log and read nothing,
    with earliest having no effect (auto.offset.reset only applies when there is
    no committed offset).

    The file is written to signals.csv.tmp, validated there, and moved into
    place with os.replace, which is atomic within a directory. A crash at any
    point therefore leaves either no file or a complete, validated one -- never
    a partial file that the resume logic would skip over forever.
    """
    reset_staging_table()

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

    delete_consumer_group(f'connect-{name}')
    host_tmp = dest_path.with_name(dest_path.name + '.tmp')
    try:
        _connect_put_config(name, config)
        rows = wait_for_sink(name, topic_total, topic_partitions, row_floor)

        container_tmp = f'/tmp/p7_signals_{name}.csv'
        try:
            _psql(
                f"\\copy (SELECT {SIGNAL_SELECT} FROM {STAGING_TABLE} "
                f"WHERE ew_signal IS NOT NULL ORDER BY symbol, interval, open_time) "
                f"TO '{container_tmp}' CSV HEADER"
            )
            subprocess.run(['docker', 'cp', f'timescaledb:{container_tmp}',
                            str(host_tmp)], check=True)
            facts = finalize_export(host_tmp, dest_path, max_series)
        except BaseException:
            host_tmp.unlink(missing_ok=True)
            raise
        finally:
            subprocess.run(['docker', 'exec', 'timescaledb', 'rm', '-f', container_tmp],
                           check=False)
        return rows, facts
    finally:
        _connect_delete(name)
        _wait_for_connector_gone(name)
        best_effort(f'delete consumer group connect-{name}',
                    delete_consumer_group, f'connect-{name}')
        _psql(f'DROP TABLE IF EXISTS {STAGING_TABLE}', check=False)


def trim_engine_log(path, keep=ENGINE_LOG_KEEP_LINES):
    """Trim a successful replay's engine log to its tail. Streams the file
    through a bounded deque rather than reading it whole -- these can run to
    hundreds of thousands of lines."""
    try:
        with open(path, errors='replace') as fh:
            tail = collections.deque(fh, maxlen=keep)
        if len(tail) < keep:
            return
        with open(path, 'w') as fh:
            fh.write(f'[trimmed to the last {keep} lines by replay_sweep]\n')
            fh.writelines(tail)
    except OSError:
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-dir', required=True)
    ap.add_argument('--only', help='a single config_key, for a smoke run')
    ap.add_argument('--skip-baseline', action='store_true',
                    help='skip NONE-x__EMR, already in enriched_klines_backtest')
    args = ap.parse_args()

    out_root = pathlib.Path(args.out_dir)
    out_root.mkdir(parents=True, exist_ok=True)

    keys = all_config_keys()
    if args.only:
        # Validated against the keys the driver would itself generate. An
        # unvalidated --only accepts e.g. NONE-x__ME, which parses to a
        # perfectly usable config but writes to a non-canonical directory that
        # a later full sweep neither finds nor replaces -- a stranded cell.
        if args.only not in set(keys):
            ap.error(f'--only {args.only!r} is not a config key this driver '
                     f'generates (e.g. {keys[0]}, {keys[-1]})')
        keys = [args.only]
    elif args.skip_baseline:
        keys = [k for k in keys if k != config_key('NONE', None, 'E,M,R')]

    removed = startup_hygiene()
    if any(removed.values()):
        print(f'startup hygiene removed: '
              f'{len(removed["connectors"])} connector(s) {removed["connectors"]}, '
              f'{len(removed["topics"])} topic(s), '
              f'{len(removed["groups"])} consumer group(s) {removed["groups"]}',
              flush=True)
    else:
        print('startup hygiene: nothing left over', flush=True)

    in_total, in_partitions = input_total()
    row_floor = int(in_total * SINK_ROW_FLOOR_FRACTION)
    print(f'input: {in_total} messages over {in_partitions} partitions; '
          f'staging row floor {row_floor}', flush=True)

    for n, key in enumerate(keys, 1):
        mode, thr, toggles = parse_config_key(key)
        dest = out_root / key
        signals = dest / 'signals.csv'
        if signals.exists():
            if export_is_valid(signals, in_partitions):
                print(f'[{n}/{len(keys)}] {key} already exported, skipping', flush=True)
                continue
            print(f'[{n}/{len(keys)}] {key} has an export that fails validation '
                  f'-- re-running it', flush=True)

        now_total, now_partitions = input_total()
        if (now_total, now_partitions) != (in_total, in_partitions):
            raise RuntimeError(
                f'input changed mid-sweep: {in_total} messages over {in_partitions} '
                f'partitions at start, {now_total} over {now_partitions} now -- '
                f'exports produced before and after would not be comparable')

        app_id = f'phase7-{key}'
        state_dir = f'/tmp/ks-phase7-{key}'
        out_topic = f'enriched.klines.backtest.p7.{key}'
        # Before, not just after. cleanup_topics deletes this identity's
        # broker-side consumer group as well as its topics, which is what makes
        # a retry of a failed key actually idempotent -- without it the retry
        # resumes at end-of-log, reads nothing, and burns the full 1800s
        # ceiling, forever. Not best_effort, unlike the finally block's cleanup
        # below -- a leftover identity here would poison this key's replay
        # before it even starts -- but retry_once gives it one retry so a
        # single transient CLI failure costs a retry, not the whole unattended
        # sweep. See retry_once's docstring.
        retry_once(f'cleanup_topics({app_id!r})', cleanup_topics, app_id, out_topic,
                   wait_gone=True)
        subprocess.run(['rm', '-rf', state_dir], check=False)

        # flush=True on every progress line below -- stdout is fully
        # block-buffered when redirected to a file/pipe (confirmed while
        # smoke-testing: a killed run's log had none of these lines even
        # though it had been running for minutes), and a live 90-replay sweep
        # over ~5 hours needs its progress visible as it happens, not only
        # once the whole thing exits or crashes.
        print(f'[{n}/{len(keys)}] {key} — starting', flush=True)
        env = replay_env(app_id, state_dir, out_topic, mode, thr, toggles)
        # Captured to a file, not DEVNULL: while building this driver, a replay
        # sat idle for 5+ minutes with input lag at 0 but nothing on the output
        # topic, and with stdout/stderr on DEVNULL there was no way to tell
        # from the outside. One log per config key, trimmed to its tail once
        # the replay succeeds (see trim_engine_log) and left whole if it fails.
        engine_log_path = out_root / f'{key}.engine.log'
        with open(engine_log_path, 'w') as engine_log:
            proc = subprocess.Popen([ENGINE], env=env,
                                    stdout=engine_log, stderr=subprocess.STDOUT)
        # Everything from here on must run even if a replay or its export
        # fails -- a leaked connector or topic would corrupt the next replay,
        # 90 leaked topics at ~642k records each would exhaust local disk, and
        # a surviving consumer group would poison this key's next attempt.
        try:
            # records is the settled TOPIC offset -- every message the engine
            # produced, including any same-key re-emits. It is the sink's
            # consumption target and the sanity ceiling for its deduplicated
            # row count, not that row count's target (see wait_for_sink).
            secs, records, parts = wait_for_replay(
                proc, app_id, out_topic, in_total, in_partitions)
            print(f'    settled in {secs:.0f}s, {records} records', flush=True)
            # Shut down BEFORE exporting: it releases HEALTH_PORT 8181 and
            # METRICS_PORT 9191 and drops this identity's group membership
            # before a multi-second export, and it freezes the output topic so
            # the sink's consumption target cannot move under it.
            shutdown(proc)
            dest.mkdir(parents=True, exist_ok=True)
            rows, facts = export_signals(out_topic, signals, key, records, parts,
                                         row_floor, in_partitions)
            print(f'    exported {signals}: {facts.data_rows} signals over '
                  f'{facts.series} series, from {rows} staging rows', flush=True)
            trim_engine_log(engine_log_path)
        finally:
            shutdown(proc)
            best_effort(f'cleanup of {app_id}', cleanup_topics, app_id, out_topic)
            subprocess.run(['rm', '-rf', state_dir], check=False)


if __name__ == '__main__':
    main()
