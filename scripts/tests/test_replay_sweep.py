"""
The replay sweep driver.

The pure parts -- which configs exist, what env a replay needs, and every
predicate that decides whether a replay or an export may be believed -- are
tested here. The replays themselves are I/O and are exercised by running the
thing.

The second half of this file exists because of two Critical review findings, and
the tests there are the ones that matter most: a driver that runs 90 sequential
replays and DELETES each output topic after exporting it has exactly one chance
to notice that a replay came up short. Every "must raise" test below stands in
for a silently short export that nobody would have found until the whole
analysis rested on it.
"""

import subprocess

import pytest

import replay_sweep


def test_fifteen_entry_subsets():
    """Four toggles, non-empty subsets: 2**4 - 1."""
    assert len(replay_sweep.entry_subsets()) == 15


def test_subsets_are_canonical_and_unique():
    subs = replay_sweep.entry_subsets()
    assert len(set(subs)) == 15
    for s in subs:
        letters = s.split(',')
        assert letters == sorted(letters), f'{s} is not sorted'
        assert set(letters) <= {'R', 'M', 'E', 'V'}


def test_shipped_default_is_present():
    """{reversal-candle, ribbon-midpoint, ema21-confluence} with volume off."""
    assert 'E,M,R' in replay_sweep.entry_subsets()


def test_six_filter_configs():
    fc = replay_sweep.filter_configs()
    assert fc == [('NONE', None), ('ADX', 15.0), ('ADX', 20.0),
                  ('ADX', 25.0), ('ADX', 30.0), ('ATR', None)]


def test_ninety_config_keys_total():
    n = len(replay_sweep.entry_subsets()) * len(replay_sweep.filter_configs())
    assert n == 90
    assert len(replay_sweep.all_config_keys()) == 90
    assert len(set(replay_sweep.all_config_keys())) == 90


# -- replay_env --
#
# entry.* and regime-filter.* carry no ${?ENV_VAR} substitution in
# application.conf (verified directly against
# trading-data-processing-core/src/main/resources/application.conf: the `entry {`
# and `regime-filter {` blocks have no `${?...}` lines), so they cannot reach the
# engine as environment variables. AppConfig.load() calls ConfigFactory.load()
# (AppConfig.kt:41), which layers JVM system properties over the file -- and the
# generated start script (build/install/.../bin/trading-data-processing-core)
# splices $JAVA_OPTS into the java invocation as individual -D arguments. So
# these four toggles and the regime-filter mode/threshold travel as -D
# properties inside JAVA_OPTS instead of as plain env vars. The brief's own
# draft assumed env vars for these (APP_EMA_WAVE_ENTRY_REVERSAL_CANDLE etc.);
# per the Step 3 resolution, these tests check JAVA_OPTS instead, keeping the
# same intent -- each toggle set individually, ADX threshold reaching the
# engine, forward-signals always false, output isolated to the throwaway topic.

def test_env_sets_toggles_individually():
    env = replay_sweep.replay_env('app', '/tmp/s', 'topic', 'NONE', None, 'E,M')
    opts = env['JAVA_OPTS']
    assert '-Dapp.ema-wave.entry.reversal-candle=false' in opts
    assert '-Dapp.ema-wave.entry.ribbon-midpoint=true' in opts
    assert '-Dapp.ema-wave.entry.ema21-confluence=true' in opts
    assert '-Dapp.ema-wave.entry.volume-confirmation=false' in opts


def test_env_isolates_output_so_the_real_table_is_untouchable():
    env = replay_sweep.replay_env('app', '/tmp/s', 'throwaway.topic', 'NONE', None, 'E,M,R')
    assert env['KAFKA_BACKTEST_OUTPUT_TOPIC'] == 'throwaway.topic'
    assert env['KAFKA_APP_ID'] == 'app'
    assert env['KAFKA_STATE_DIR'] == '/tmp/s'


def test_adx_threshold_reaches_the_engine():
    env = replay_sweep.replay_env('a', '/tmp/s', 't', 'ADX', 25.0, 'E,M,R')
    opts = env['JAVA_OPTS']
    assert '-Dapp.ema-wave.regime-filter.mode=ADX' in opts
    assert '-Dapp.ema-wave.regime-filter.adx-threshold=25.0' in opts


def test_no_adx_threshold_property_when_mode_has_no_threshold():
    """NONE and ATR pass threshold=None -- the property must be absent, not '-Dfoo=None'."""
    env = replay_sweep.replay_env('a', '/tmp/s', 't', 'NONE', None, 'E,M,R')
    assert 'regime-filter.adx-threshold' not in env['JAVA_OPTS']


def test_forward_signals_is_always_false():
    """A sweep must never emit to the signals topic and thence to Telegram."""
    env = replay_sweep.replay_env('a', '/tmp/s', 't', 'NONE', None, 'E,M,R')
    assert env['EMA_WAVE_FORWARD_SIGNALS'] == 'false'


def test_java_opts_preserves_any_inherited_value(monkeypatch):
    """The start script combines DEFAULT_JVM_OPTS, JAVA_OPTS and
    TRADING_DATA_PROCESSING_CORE_OPTS -- clobbering an inherited JAVA_OPTS would
    silently drop whatever the calling shell already had set (e.g. a heap size)."""
    monkeypatch.setenv('JAVA_OPTS', '-Xmx2g')
    env = replay_sweep.replay_env('a', '/tmp/s', 't', 'NONE', None, 'E,M,R')
    assert '-Xmx2g' in env['JAVA_OPTS']
    assert '-Dapp.ema-wave.regime-filter.mode=NONE' in env['JAVA_OPTS']


def test_config_key_round_trips():
    key = replay_sweep.config_key('ADX', 25.0, 'E,M,R')
    assert replay_sweep.parse_config_key(key) == ('ADX', 25.0, 'E,M,R')


# ---------------------------------------------------------------------------
# Parsing Kafka CLI output. A failure must never be readable as a number.
# ---------------------------------------------------------------------------

# Real shape, taken verbatim from this cluster (three partitions elided).
DESCRIBE_OUT = """Consumer group 'phase7-ADX-25p0__EM' has no active members.

GROUP               TOPIC                            PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
phase7-ADX-25p0__EM hist.binance.klines.nearusdt.1d  0          2153            2153            0               -               -               -
phase7-ADX-25p0__EM hist.binance.klines.btcusdt.4h   0          3000            3010            10              -               -               -
"""


def test_parse_group_describe_reads_current_offset_and_lag_from_the_right_columns():
    """CURRENT-OFFSET is index 3 and LAG is index 5. Index 4 is LOG-END-OFFSET;
    summing that as 'lag' yields a number equal to the whole log that never falls."""
    p = replay_sweep.parse_group_describe(DESCRIBE_OUT)
    assert p.partitions == 2
    assert p.current == 2153 + 3000
    assert p.lag == 10
    assert p.complete is True


def test_parse_group_describe_returns_none_for_a_missing_group():
    """kafka-consumer-groups --describe EXITS 0 for a group that does not exist,
    printing the error to stdout. Reading that as an empty, zero-lag result is
    how a nonexistent group came to look like 'caught up'."""
    out = "\nError: Consumer group 'no-such-group' does not exist.\n"
    assert replay_sweep.parse_group_describe(out) is None


def test_parse_group_describe_returns_none_when_no_partitions_are_assigned():
    header = DESCRIBE_OUT.splitlines()[2] + '\n'
    assert replay_sweep.parse_group_describe(header) is None


def test_parse_group_describe_marks_a_dash_as_unknown_not_zero():
    """A '-' LAG during a rebalance contributed 0 to the old sum, which reads as
    'nothing left to do'. Unknown must stay unknown."""
    out = (DESCRIBE_OUT.splitlines()[2] + '\n'
           + 'g hist.binance.klines.btcusdt.4h 0 - - - - - -\n')
    p = replay_sweep.parse_group_describe(out)
    assert p.partitions == 1
    assert p.complete is False


def test_parse_get_offsets_sums_and_counts():
    out = 'a.b:0:10\na.b:1:5\nc.d:0:1\n'
    assert replay_sweep.parse_get_offsets(out) == (16, 3)


def test_parse_get_offsets_of_a_missing_topic_is_zero_partitions():
    assert replay_sweep.parse_get_offsets('') == (0, 0)


def test_parse_get_offsets_raises_on_a_malformed_line():
    """Skipping an unparseable line would quietly produce a smaller-but-plausible
    total -- and that total is the floor every other check is measured against."""
    with pytest.raises(replay_sweep.KafkaCommandError):
        replay_sweep.parse_get_offsets('a.b:0:10\nERROR something went wrong\n')


def test_kafka_raises_on_a_nonzero_return_code(monkeypatch):
    """The original discarded the return code and stderr, so a docker exec
    failure, a restarted kafka-connect or a broker hiccup all summed to 0."""
    monkeypatch.setattr(replay_sweep, '_kafka_run', lambda *a: subprocess.CompletedProcess(
        a, 1, stdout='', stderr='Error: connection refused'))
    with pytest.raises(replay_sweep.KafkaCommandError):
        replay_sweep._kafka('kafka-topics', '--list')


def test_literal_topic_regex_escapes_dots():
    """kafka-get-offsets' --topic takes a REGEX; an unescaped '.' matches any
    character, so a literal name could match a sibling topic and inflate the
    total it is supposed to measure."""
    assert replay_sweep.literal_topic_regex('enriched.klines.backtest.p7.ATR-x__EMR') \
        == r'enriched\.klines\.backtest\.p7\.ATR-x__EMR'


# ---------------------------------------------------------------------------
# CRITICAL-1: the consumer group is broker-side state and must be deleted.
# ---------------------------------------------------------------------------

def _fake_run(monkeypatch, rc=0, stdout='', stderr=''):
    calls = []

    def run(*args):
        calls.append(args)
        return subprocess.CompletedProcess(args, rc, stdout=stdout, stderr=stderr)

    monkeypatch.setattr(replay_sweep, '_kafka_run', run)
    return calls


def test_delete_consumer_group_tolerates_a_missing_group(monkeypatch):
    """The normal first-run case. --delete exits 0 for a missing group, so the
    outcome has to come out of the message, not the return code."""
    _fake_run(monkeypatch, rc=0, stdout=(
        "Error: Deletion of some consumer groups failed:\n* Group 'g' could not be "
        "deleted due to: java.util.concurrent.ExecutionException: "
        "org.apache.kafka.common.errors.GroupIdNotFoundException: The group id does not exist."))
    assert replay_sweep.delete_consumer_group('g') is False


def test_delete_consumer_group_reports_a_real_deletion(monkeypatch):
    _fake_run(monkeypatch, rc=0,
              stdout="Deletion of requested consumer groups ('g') was successful.")
    assert replay_sweep.delete_consumer_group('g') is True


def test_delete_consumer_group_raises_on_any_other_failure(monkeypatch):
    """A --delete that quietly failed hands the next attempt an identity still
    committed at end-of-log: it reads nothing, produces nothing, and reports
    lag 0. That is the defect this whole mechanism exists to prevent."""
    _fake_run(monkeypatch, rc=0, stdout=(
        "Error: Deletion of some consumer groups failed:\n* Group 'g' could not be "
        "deleted due to: GroupNotEmptyException: The group is not empty."))
    with pytest.raises(replay_sweep.KafkaCommandError):
        replay_sweep.delete_consumer_group('g')


def test_delete_topic_tolerates_a_missing_topic(monkeypatch):
    _fake_run(monkeypatch, rc=1,
              stderr="Topic 'x' does not exist as expected")
    assert replay_sweep.delete_topic('x') is False


def test_delete_topic_raises_on_any_other_failure(monkeypatch):
    """A silently failed delete leaks a ~642k record topic, ninety times over."""
    _fake_run(monkeypatch, rc=1, stderr='Error while executing topic command : timed out')
    with pytest.raises(replay_sweep.KafkaCommandError):
        replay_sweep.delete_topic('x')


def test_cleanup_topics_deletes_the_consumer_group(monkeypatch):
    """The offsets live broker-side on the INPUT topics: they survive rm -rf of
    the state dir, and they survive deleting every topic this function deletes."""
    deleted_groups, deleted_topics = [], []
    monkeypatch.setattr(replay_sweep, 'delete_consumer_group',
                        lambda g: deleted_groups.append(g) or True)
    monkeypatch.setattr(replay_sweep, 'list_topics', lambda: [
        'enriched.klines.backtest.p7.K',
        'phase7-K-indicator-state-backtest-changelog',
        'enriched.klines.backtest'])
    monkeypatch.setattr(replay_sweep, 'delete_topic',
                        lambda t: deleted_topics.append(t) or True)
    replay_sweep.cleanup_topics('phase7-K', 'enriched.klines.backtest.p7.K')
    assert deleted_groups == ['phase7-K']
    assert set(deleted_topics) == {'enriched.klines.backtest.p7.K',
                                   'phase7-K-indicator-state-backtest-changelog'}
    assert 'enriched.klines.backtest' not in deleted_topics


# ---------------------------------------------------------------------------
# IMPORTANT (fix round 2): cleanup_topics must not gate topic deletion behind
# the group delete, and one failure must not skip every other deletion.
# ---------------------------------------------------------------------------

def test_cleanup_topics_deletes_topics_before_the_group(monkeypatch):
    """Topic deletion is what reclaims the disk -- a leaked output topic is
    ~2-3 GB at ~642k records -- so it must run before, not behind, the group
    delete, which is realistically the one that raises (GroupNotEmptyException
    right after proc.kill(), while a member lingers to its session timeout)."""
    order = []
    monkeypatch.setattr(replay_sweep, 'list_topics', lambda: [
        'phase7-K-indicator-state-backtest-changelog'])
    monkeypatch.setattr(replay_sweep, 'delete_topic',
                        lambda t: order.append(('topic', t)) or True)
    monkeypatch.setattr(replay_sweep, 'delete_consumer_group',
                        lambda g: order.append(('group', g)) or True)
    monkeypatch.setattr(replay_sweep, '_wait_for_topics_gone', lambda n, **k: True)

    replay_sweep.cleanup_topics('phase7-K', 'enriched.klines.backtest.p7.K', wait_gone=True)

    assert [kind for kind, _ in order] == ['topic', 'topic', 'group']


def test_cleanup_topics_attempts_topic_deletes_even_when_the_group_delete_fails(monkeypatch):
    """The bug this closes: delete_consumer_group ran FIRST and raised, so the
    topic deletes -- the ones that actually reclaim disk -- were skipped
    entirely. A persistent group failure must still raise (it is the
    poisoned-identity defect the module docstring's point 1 describes), but
    every topic that CAN be deleted must be attempted first."""
    deleted_topics = []
    monkeypatch.setattr(replay_sweep, 'list_topics', lambda: [
        'phase7-K-indicator-state-backtest-changelog'])
    monkeypatch.setattr(replay_sweep, 'delete_topic',
                        lambda t: deleted_topics.append(t) or True)

    def raise_group_not_empty(g):
        raise replay_sweep.KafkaCommandError(f'GroupNotEmptyException: {g}')

    monkeypatch.setattr(replay_sweep, 'delete_consumer_group', raise_group_not_empty)

    with pytest.raises(replay_sweep.KafkaCommandError):
        replay_sweep.cleanup_topics('phase7-K', 'enriched.klines.backtest.p7.K')

    assert set(deleted_topics) == {'enriched.klines.backtest.p7.K',
                                   'phase7-K-indicator-state-backtest-changelog'}


def test_cleanup_topics_attempts_every_topic_delete_even_when_one_fails(monkeypatch):
    """Symmetric case: the OLD code's `[n for n in sorted(names) if
    delete_topic(n)]` list comprehension aborted at the first failing delete,
    so a single bad topic delete skipped every remaining topic AND the group.
    Every deletion that can be attempted must still be attempted."""
    attempted_topics, deleted_groups = [], []
    monkeypatch.setattr(replay_sweep, 'list_topics', lambda: [
        'phase7-K-indicator-state-backtest-changelog'])

    def flaky_delete_topic(name):
        attempted_topics.append(name)
        if name == 'enriched.klines.backtest.p7.K':
            raise replay_sweep.KafkaCommandError(f'timed out deleting {name}')
        return True

    monkeypatch.setattr(replay_sweep, 'delete_topic', flaky_delete_topic)
    monkeypatch.setattr(replay_sweep, 'delete_consumer_group',
                        lambda g: deleted_groups.append(g) or True)

    with pytest.raises(replay_sweep.KafkaCommandError):
        replay_sweep.cleanup_topics('phase7-K', 'enriched.klines.backtest.p7.K')

    assert set(attempted_topics) == {'enriched.klines.backtest.p7.K',
                                     'phase7-K-indicator-state-backtest-changelog'}
    assert deleted_groups == ['phase7-K']


def test_retry_once_tolerates_a_single_transient_failure():
    """The pre-replay cleanup_topics call in main() is not best_effort, so a
    single transient docker exec hiccup must cost this call a retry, not the
    whole unattended ~5-hour sweep."""
    calls = []

    def flaky(app_id):
        calls.append(app_id)
        if len(calls) == 1:
            raise replay_sweep.KafkaCommandError('transient docker exec hiccup')
        return 'ok'

    assert replay_sweep.retry_once('cleanup', flaky, 'phase7-K') == 'ok'
    assert calls == ['phase7-K', 'phase7-K']


def test_retry_once_raises_after_a_persistent_failure():
    """A cluster still failing after one retry is genuinely unusable -- the
    run must abort, not retry forever."""
    calls = []

    def always_fails(app_id):
        calls.append(app_id)
        raise replay_sweep.KafkaCommandError('cluster is unusable')

    with pytest.raises(replay_sweep.KafkaCommandError):
        replay_sweep.retry_once('cleanup', always_fails, 'phase7-K')
    assert calls == ['phase7-K', 'phase7-K']


def test_retry_once_lets_a_transient_cleanup_topics_failure_succeed_on_retry(monkeypatch):
    """The composed case, matching exactly how main() calls this on the
    pre-replay path: a transient failure inside cleanup_topics itself (which
    still raises -- it does not swallow) costs the call one retry via
    retry_once, and the second attempt's success is what main() sees."""
    list_topics_calls = []

    def flaky_list_topics():
        list_topics_calls.append(1)
        if len(list_topics_calls) == 1:
            raise replay_sweep.KafkaCommandError('docker exec: connection reset')
        return []

    monkeypatch.setattr(replay_sweep, 'list_topics', flaky_list_topics)
    monkeypatch.setattr(replay_sweep, 'delete_topic', lambda t: True)
    monkeypatch.setattr(replay_sweep, 'delete_consumer_group', lambda g: True)
    monkeypatch.setattr(replay_sweep, '_wait_for_topics_gone', lambda n, **k: True)

    deleted, gone = replay_sweep.retry_once(
        'cleanup_topics', replay_sweep.cleanup_topics, 'phase7-K',
        'enriched.klines.backtest.p7.K', wait_gone=True)

    assert deleted is True
    assert gone == ['enriched.klines.backtest.p7.K']
    assert len(list_topics_calls) == 2


def test_sweep_topic_predicate_never_matches_the_real_topics():
    assert not replay_sweep.is_sweep_topic('enriched.klines')
    assert not replay_sweep.is_sweep_topic('enriched.klines.backtest')
    assert not replay_sweep.is_sweep_topic('hist.binance.klines.btcusdt.4h')
    assert replay_sweep.is_sweep_topic('enriched.klines.backtest.p7.ATR-x__EMR')
    assert replay_sweep.is_sweep_topic('phase7-ATR-x__EMR-indicator-state-backtest-changelog')


def test_sweep_group_predicate_never_matches_the_live_groups():
    assert not replay_sweep.is_sweep_group('trading-data-processing-core')
    assert not replay_sweep.is_sweep_group('connect-enriched-klines-sink')
    assert not replay_sweep.is_sweep_group('connect-enriched-klines-backtest-sink')
    assert replay_sweep.is_sweep_group('phase7-ADX-25p0__EM')
    assert replay_sweep.is_sweep_group('connect-phase7-sink-ADX-25p0__EM')


def test_startup_hygiene_removes_only_this_drivers_leftovers(monkeypatch):
    """A hard kill of the driver leaves phase7-sink-<key> bound to the shared
    staging table; the next replay would register a SECOND sink onto it."""
    monkeypatch.setattr(replay_sweep, '_connect_get',
                        lambda p: ['enriched-klines-sink', 'phase7-sink-ADX-25p0__EM'])
    monkeypatch.setattr(replay_sweep, '_connect_delete', lambda n: None)
    monkeypatch.setattr(replay_sweep, '_wait_for_connector_gone', lambda n, **k: None)
    monkeypatch.setattr(replay_sweep, 'list_topics',
                        lambda: ['enriched.klines.backtest', 'phase7-x-changelog'])
    monkeypatch.setattr(replay_sweep, 'delete_topic', lambda t: True)
    monkeypatch.setattr(replay_sweep, '_wait_for_topics_gone', lambda n, **k: True)
    monkeypatch.setattr(replay_sweep, 'list_groups',
                        lambda: ['trading-data-processing-core', 'phase7-ADX-25p0__EM'])
    monkeypatch.setattr(replay_sweep, 'delete_consumer_group', lambda g: True)

    removed = replay_sweep.startup_hygiene()
    assert removed == {'connectors': ['phase7-sink-ADX-25p0__EM'],
                       'topics': ['phase7-x-changelog'],
                       'groups': ['phase7-ADX-25p0__EM']}


# ---------------------------------------------------------------------------
# CRITICAL-2: floors. A ceiling is satisfied by any smaller number.
# ---------------------------------------------------------------------------

def test_group_consumed_all_rejects_a_short_consumption():
    """The whole point. LAG == 0 is true both of 'consumed everything' and of
    'resumed at end-of-log with nothing to consume'; only the summed
    CURRENT-OFFSET tells them apart."""
    short = replay_sweep.GroupProgress(partitions=222, current=400000, lag=0, complete=True)
    assert not replay_sweep.group_consumed_all(short, 719510, 222)


def test_group_consumed_all_rejects_a_partial_topic_assignment():
    """The engine subscribes by regex and discovers topics on a metadata
    refresh, so an early settle can show lag 0 over fewer than 222 partitions."""
    partial = replay_sweep.GroupProgress(partitions=150, current=719510, lag=0, complete=True)
    assert not replay_sweep.group_consumed_all(partial, 719510, 222)


def test_group_consumed_all_rejects_an_absent_group():
    assert not replay_sweep.group_consumed_all(None, 719510, 222)


def test_group_consumed_all_rejects_an_incomplete_read():
    unknown = replay_sweep.GroupProgress(partitions=222, current=719510, lag=0, complete=False)
    assert not replay_sweep.group_consumed_all(unknown, 719510, 222)


def test_group_consumed_all_accepts_a_full_consumption():
    full = replay_sweep.GroupProgress(partitions=222, current=719510, lag=0, complete=True)
    assert replay_sweep.group_consumed_all(full, 719510, 222)


def test_sink_consumed_all_tolerates_the_trailing_control_batch():
    """Measured on the ATR-x__EMR verification replay: the output topic is
    written transactionally, so every partition's log ends with a COMMIT control
    batch that a consumer never sees. The sink settled at

        p0 256750/256751  p1 168377/168378  p2 217621/217622   -- LAG 1 each

    with the staging table already converged. Exact equality can never be
    reached there, and requiring it timed out a real, correct replay."""
    settled = replay_sweep.GroupProgress(partitions=3, current=642748, lag=3,
                                         complete=True)
    assert replay_sweep.sink_consumed_all(settled, 642751, 3)


def test_sink_consumed_all_rejects_a_sink_that_is_genuinely_behind():
    """The slack is six offsets against ~642k messages -- it cannot hide a
    short read."""
    behind = replay_sweep.GroupProgress(partitions=3, current=500000, lag=142751,
                                        complete=True)
    assert not replay_sweep.sink_consumed_all(behind, 642751, 3)


def test_sink_consumed_all_rejects_an_absent_or_incomplete_group():
    assert not replay_sweep.sink_consumed_all(None, 642751, 3)
    assert not replay_sweep.sink_consumed_all(
        replay_sweep.GroupProgress(3, 642748, 3, complete=False), 642751, 3)


def test_input_group_gets_no_control_batch_slack():
    """The hist.*/proxy.* topics are written by the plain, non-transactional
    loaders, and that group settles at current == log-end exactly. Slack there
    would be slack in the one check that has to be exact."""
    one_short = replay_sweep.GroupProgress(partitions=222, current=719509, lag=1,
                                           complete=True)
    assert not replay_sweep.group_consumed_all(one_short, 719510, 222)


class _FakeProc:
    returncode = None

    def poll(self):
        return None


def test_wait_for_replay_never_settles_on_a_short_consumption(monkeypatch):
    """Fabricated: the output topic is stable and non-empty and LAG is 0, which
    is every condition the original checked -- but only 400k of 719,510 input
    messages were consumed. It must time out, not return."""
    monkeypatch.setattr(replay_sweep, 'topic_offsets', lambda t: (642310, 3))
    monkeypatch.setattr(replay_sweep, 'describe_group', lambda g: replay_sweep.GroupProgress(
        partitions=222, current=400000, lag=0, complete=True))
    with pytest.raises(TimeoutError):
        replay_sweep.wait_for_replay(_FakeProc(), 'app', 'topic', 719510, 222,
                                     poll=0.01, ceiling=0.2)


def test_wait_for_replay_settles_on_a_full_consumption(monkeypatch):
    monkeypatch.setattr(replay_sweep, 'topic_offsets', lambda t: (642310, 3))
    monkeypatch.setattr(replay_sweep, 'describe_group', lambda g: replay_sweep.GroupProgress(
        partitions=222, current=719510, lag=0, complete=True))
    secs, records, parts = replay_sweep.wait_for_replay(
        _FakeProc(), 'app', 'topic', 719510, 222, poll=0.01, ceiling=10)
    assert (records, parts) == (642310, 3)


def test_wait_for_sink_raises_on_a_short_but_plausible_row_count(monkeypatch):
    """The failure this is here to stop: a smaller count satisfies a ceiling, so
    a partial replay produced a short-but-plausible staging table, passed every
    check, was exported, and was recorded as success."""
    monkeypatch.setattr(replay_sweep, '_connect_get', lambda p: None)
    monkeypatch.setattr(replay_sweep, '_table_count', lambda t: 120000)
    monkeypatch.setattr(replay_sweep, 'describe_group', lambda g: replay_sweep.GroupProgress(
        partitions=3, current=642310, lag=0, complete=True))
    with pytest.raises(RuntimeError, match='below the'):
        replay_sweep.wait_for_sink('c', 642310, 3, row_floor=575608,
                                   poll=0.01, ceiling=10)


def test_wait_for_sink_accepts_a_full_row_count(monkeypatch):
    monkeypatch.setattr(replay_sweep, '_connect_get', lambda p: None)
    monkeypatch.setattr(replay_sweep, '_table_count', lambda t: 640818)
    monkeypatch.setattr(replay_sweep, 'describe_group', lambda g: replay_sweep.GroupProgress(
        partitions=3, current=642310, lag=0, complete=True))
    assert replay_sweep.wait_for_sink('c', 642310, 3, row_floor=575608,
                                      poll=0.01, ceiling=10) == 640818


def test_wait_for_sink_still_rejects_more_rows_than_messages(monkeypatch):
    monkeypatch.setattr(replay_sweep, '_connect_get', lambda p: None)
    monkeypatch.setattr(replay_sweep, '_table_count', lambda t: 700000)
    monkeypatch.setattr(replay_sweep, 'describe_group', lambda g: None)
    with pytest.raises(RuntimeError, match='impossible under upsert'):
        replay_sweep.wait_for_sink('c', 642310, 3, row_floor=1, poll=0.01, ceiling=10)


def test_wait_for_sink_does_not_settle_while_the_sink_is_behind(monkeypatch):
    """Lag zero on a brand-new sink group that read nothing looks identical to
    lag zero on one that read the whole topic."""
    monkeypatch.setattr(replay_sweep, '_connect_get', lambda p: None)
    monkeypatch.setattr(replay_sweep, '_table_count', lambda t: 640818)
    monkeypatch.setattr(replay_sweep, 'describe_group', lambda g: replay_sweep.GroupProgress(
        partitions=3, current=1000, lag=0, complete=True))
    with pytest.raises(TimeoutError):
        replay_sweep.wait_for_sink('c', 642310, 3, row_floor=1, poll=0.01, ceiling=0.2)


# ---------------------------------------------------------------------------
# CRITICAL-2: the export itself.
# ---------------------------------------------------------------------------

HEADER = ','.join(replay_sweep.EXPORT_COLUMNS)


def _write_export(path, series=200, rows_per_series=2, header=HEADER):
    lines = [header]
    for i in range(series):
        for j in range(rows_per_series):
            lines.append(f'SYM{i},4h,2024-01-0{j + 1}T00:00:00Z,BUY,EMA21_CONFLUENCE,'
                         f'100,ATR,1.5,98.5,98.5,97,99')
    path.write_text('\n'.join(lines) + '\n')
    return path


def test_read_export_counts_rows_and_distinct_series(tmp_path):
    facts = replay_sweep.read_export(_write_export(tmp_path / 's.csv', series=5))
    assert facts.header == replay_sweep.EXPORT_COLUMNS
    assert facts.data_rows == 10
    assert facts.series == 5


def test_check_export_accepts_a_full_export(tmp_path):
    facts = replay_sweep.read_export(_write_export(tmp_path / 's.csv', series=219))
    assert replay_sweep.check_export(facts, 222) is facts


def test_check_export_rejects_a_wrong_header(tmp_path):
    bad = _write_export(tmp_path / 's.csv', header='symbol,interval,open_time')
    with pytest.raises(replay_sweep.ExportInvalid, match='header'):
        replay_sweep.check_export(replay_sweep.read_export(bad), 222)


def test_check_export_rejects_a_header_only_file(tmp_path):
    (tmp_path / 's.csv').write_text(HEADER + '\n')
    with pytest.raises(replay_sweep.ExportInvalid, match='no data rows'):
        replay_sweep.check_export(replay_sweep.read_export(tmp_path / 's.csv'), 222)


def test_check_export_rejects_an_export_covering_too_few_series(tmp_path):
    facts = replay_sweep.read_export(_write_export(tmp_path / 's.csv', series=3))
    with pytest.raises(replay_sweep.ExportInvalid, match='series'):
        replay_sweep.check_export(facts, 222)


def test_check_export_rejects_more_series_than_input_topics(tmp_path):
    """More series than input topics means the staging table held rows from
    somewhere other than this replay."""
    facts = replay_sweep.read_export(_write_export(tmp_path / 's.csv', series=230))
    with pytest.raises(replay_sweep.ExportInvalid, match='more than'):
        replay_sweep.check_export(facts, 222)


def test_export_is_valid_is_false_for_a_missing_file(tmp_path):
    assert replay_sweep.export_is_valid(tmp_path / 'nope.csv', 222) is False


def test_export_is_valid_is_false_for_a_truncated_file(tmp_path):
    """The resume logic used a bare exists(). This is the file it would have
    trusted and skipped forever."""
    p = tmp_path / 's.csv'
    p.write_text(HEADER + '\nSYM0,4h,2024-01-01T00:00:00Z,BUY\n')
    assert replay_sweep.export_is_valid(p, 222) is False


def test_finalize_export_moves_a_valid_file_into_place(tmp_path):
    tmp = _write_export(tmp_path / 'signals.csv.tmp', series=200)
    dest = tmp_path / 'signals.csv'
    replay_sweep.finalize_export(tmp, dest, 222)
    assert dest.exists() and not tmp.exists()
    assert replay_sweep.export_is_valid(dest, 222)


def test_finalize_export_leaves_no_file_at_all_when_validation_fails(tmp_path):
    """Atomicity is the point: a crash or a bad export must leave either no
    signals.csv or a complete one -- never a partial file the resume logic
    would skip over forever."""
    tmp = _write_export(tmp_path / 'signals.csv.tmp', series=2)
    dest = tmp_path / 'signals.csv'
    with pytest.raises(replay_sweep.ExportInvalid):
        replay_sweep.finalize_export(tmp, dest, 222)
    assert not dest.exists()
    assert not tmp.exists()


# ---------------------------------------------------------------------------
# Minors.
# ---------------------------------------------------------------------------

def test_only_rejects_a_non_canonical_key(monkeypatch, tmp_path):
    """--only NONE-x__ME parses to a usable config but writes a directory a
    later full sweep neither finds nor replaces -- a stranded cell."""
    monkeypatch.setattr('sys.argv', ['replay_sweep.py', '--out-dir', str(tmp_path),
                                     '--only', 'NONE-x__ME'])
    with pytest.raises(SystemExit):
        replay_sweep.main()


def test_only_accepts_a_canonical_key():
    assert 'NONE-x__EM' in set(replay_sweep.all_config_keys())
    assert 'NONE-x__ME' not in set(replay_sweep.all_config_keys())


def test_trim_engine_log_keeps_the_tail(tmp_path):
    log = tmp_path / 'k.engine.log'
    log.write_text('\n'.join(f'line {i}' for i in range(1000)) + '\n')
    replay_sweep.trim_engine_log(log, keep=10)
    lines = log.read_text().splitlines()
    assert lines[0].startswith('[trimmed')
    assert lines[-1] == 'line 999'
    assert len(lines) == 11


def test_trim_engine_log_leaves_a_short_log_alone(tmp_path):
    log = tmp_path / 'k.engine.log'
    log.write_text('one\ntwo\n')
    replay_sweep.trim_engine_log(log, keep=10)
    assert log.read_text() == 'one\ntwo\n'


def test_shutdown_is_idempotent_on_an_already_dead_process():
    """main() now shuts the engine down before the export AND again in the
    finally, so a second call must be a no-op rather than an error."""
    proc = subprocess.Popen(['true'])
    proc.wait()
    replay_sweep.shutdown(proc)
    replay_sweep.shutdown(proc)


def test_module_docstring_matches_the_default_run_size():
    """The default CLI runs 90; --skip-baseline is opt-in and runs 89."""
    doc = replay_sweep.__doc__
    assert '90 sequential replays' in doc
    assert '--skip-baseline' in doc


def test_staging_table_ddl_is_derived_from_the_real_table():
    """A hand-written 34-column DDL duplicating enriched_klines_backtest drifts
    the moment a column is added to the real table."""
    ddl = replay_sweep.staging_table_ddl()
    assert f'LIKE {replay_sweep.REAL_TABLE}' in ddl
    assert 'double precision' not in ddl and 'timestamptz' not in ddl
    # Not INCLUDING ALL: that copies the real table's three secondary indexes
    # too, maintained across ~642k upserts on every one of 90 replays for a
    # table nothing queries but once.
    assert 'INCLUDING ALL' not in ddl
    assert 'PRIMARY KEY (symbol, interval, open_time)' in ddl
