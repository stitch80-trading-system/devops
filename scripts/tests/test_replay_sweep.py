"""
The replay sweep driver.

The pure parts -- which configs exist, and what env a replay needs -- are tested
here. The replays themselves are I/O and are exercised by running the thing.
"""
import os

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
