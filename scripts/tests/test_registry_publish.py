"""
Tests registry_publish.py against a real (throwaway) Postgres database -- see
scratch_db/clean in conftest.py -- and a real, uniquely-named Kafka topic on the
local broker. Not a Postgres or Kafka double: the tombstone path exists entirely
because the publisher reads the topic's CURRENT key set before producing, and a
mocked Kafka could never exercise whether that read actually works against a
real prior publish.

Seeds the SAME real 2026-09-02 universe inputs test_registry_seed.py uses,
rather than a hand-built fixture, deliberately: for a key-format/colon-splitting
bug, "does this behave correctly against the real registry" is exactly the
question worth asking, and a synthetic ten-row fixture answers a different,
easier one. XYZ:GOLD:1d is real data -- one of the six seeded ADX overrides, and
the only colon-bearing symbol among them. XYZ:COPPER:1d is also real: another of
the six overrides, used below as the member that leaves the universe.
"""
import dataclasses
import json
import pathlib
import urllib.error
import urllib.request
import uuid
from unittest import mock

import pytest
from confluent_kafka.admin import AdminClient

import registry_publish
import registry_seed

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
RESOLVED_CSV = REPO_ROOT / 'docs' / 'data' / 'universe-2026-09-02-resolved.csv'
COVERAGE_CSV = REPO_ROOT / 'docs' / 'reports' / '2026-09-06-phase5-coverage.csv'
INSTRUMENTS_PY = REPO_ROOT / 'data-downloader' / 'instruments.py'

BOOTSTRAP_SERVERS = 'localhost:9092'
SCHEMA_REGISTRY_URL = 'http://localhost:8081'


@pytest.fixture(scope='module')
def seed_data():
    return registry_seed.load_seed_rows(RESOLVED_CSV, COVERAGE_CSV, INSTRUMENTS_PY)


def _delete_schema_registry_subject(subject: str) -> None:
    """DELETE /subjects/<subject> (soft delete) then the same URL with
    ?permanent=true (hard delete), so re-running the suite never accumulates
    another version under a subject Schema Registry still considers alive.
    Unlike a leaked Kafka topic, a leaked subject is NOT harmless clutter --
    it lives in a Schema Registry shared with the live pipeline -- so this is
    called unconditionally from topic-fixture teardown, never skipped. A 404
    (subject already gone, or never registered because the test never
    reached a --write publish) is tolerated on either call; any other failure
    propagates rather than being swallowed into a silent, permanent leak."""
    for query in ('', '?permanent=true'):
        req = urllib.request.Request(
            f'{SCHEMA_REGISTRY_URL}/subjects/{subject}{query}', method='DELETE')
        try:
            urllib.request.urlopen(req, timeout=15.0)
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise


def _delete_test_topic(name: str) -> None:
    """Best-effort Kafka topic delete (a leaked test topic is harmless
    clutter, not a fixture failure) plus its Schema Registry subject delete,
    which is not best-effort in the same way -- see
    _delete_schema_registry_subject."""
    try:
        AdminClient({'bootstrap.servers': BOOTSTRAP_SERVERS}).delete_topics([name])
    except Exception:
        pass
    _delete_schema_registry_subject(f'{name}-value')


@pytest.fixture(scope='module')
def test_topic():
    """A throwaway compacted topic, unique per test run -- never the real
    config.instruments. Deletes both the Kafka topic and its Schema Registry
    subject once this module's tests finish -- see _delete_test_topic."""
    name = f'test.config.instruments.{uuid.uuid4().hex[:12]}'
    yield name
    _delete_test_topic(name)


@pytest.fixture
def fresh_topic():
    """Like test_topic, but function-scoped and never shared: the two
    mechanism tests at the bottom of this file
    (test_read_current_keys_is_*) each need a topic whose
    just-created/already-existed state they fully control, independent of
    the module-scoped test_topic the narrative fixtures above already
    published to."""
    name = f'test.config.instruments.{uuid.uuid4().hex[:12]}'
    yield name
    _delete_test_topic(name)


@pytest.fixture(scope='module')
def seeded_and_published(scratch_db, seed_data, test_topic):
    """Seeds the real 222-member universe as v1 (active) and publishes it for
    real (--write, against test_topic, never config.instruments). Module-scoped:
    every test below reads this one publish rather than re-running it."""
    registry_seed.seed(scratch_db, seed_data, 'sr_2026_09_02', activate=True)
    return registry_publish.publish(
        scratch_db, BOOTSTRAP_SERVERS, SCHEMA_REGISTRY_URL, test_topic, write=True,
    )


@pytest.fixture(scope='module')
def republished_after_removal(scratch_db, seeded_and_published, seed_data, test_topic):
    """
    Depends on the seeded_and_published FIXTURE (not just seed_data), so v1 is
    guaranteed to already be seeded, active, and published to test_topic before
    this fixture's own body runs -- the tombstone path only fires when the topic
    already carries a real prior publish to diff the new, smaller version against.

    Retires v1 and activates a second version with the same 222 members minus
    ('XYZ:COPPER', '1d') -- one of the six real seeded overrides, so this also
    proves removal isn't somehow special-cased around the six override rows --
    then republishes to the SAME topic.
    """
    with scratch_db.cursor() as cur:
        cur.execute("UPDATE universe_version SET status = 'retired' WHERE status = 'active'")

    smaller_members = [
        m for m in seed_data.members
        if (m['storage_symbol'], m['interval']) != ('XYZ:COPPER', '1d')
    ]
    # Fixture sanity: the row actually existed to remove -- a fixture that filtered
    # nothing would make the tombstone assertion below pass for the wrong reason.
    assert len(smaller_members) == len(seed_data.members) - 1
    smaller_seed_data = dataclasses.replace(seed_data, members=smaller_members)
    registry_seed.seed(scratch_db, smaller_seed_data, 'sr_2026_09_02_minus_copper', activate=True)

    return registry_publish.publish(
        scratch_db, BOOTSTRAP_SERVERS, SCHEMA_REGISTRY_URL, test_topic, write=True,
    )


def test_publishes_one_record_per_active_member(seeded_and_published):
    """222 members -> 222 records. Not 94, not 128 -- the unit is (listing, interval)."""
    assert len(seeded_and_published.records) == 222


def test_key_format_matches_the_engine_override_key(seeded_and_published):
    """The engine builds "$symbol:$interval" in AppConfig.emaWaveConfigFor. If the
    publisher's key differs by so much as case, every lookup misses and every
    instrument silently falls back to defaults."""
    keys = {r.key for r in seeded_and_published.records}
    assert 'BTCUSDT:1d' in keys
    assert 'XYZ:GOLD:1d' in keys   # a symbol that itself contains a colon


def test_symbols_containing_colons_round_trip(seeded_and_published):
    """
    HIP-3 symbols carry a colon, so "XYZ:GOLD:1d" has three segments. The engine
    splits on the LAST colon. A test using only BTCUSDT would be degenerate in
    exactly this dimension.
    """
    rec = seeded_and_published.by_key['XYZ:GOLD:1d']
    assert rec.value['storageSymbol'] == 'XYZ:GOLD'
    assert rec.value['interval'] == '1d'


def test_may_gate_capital_is_published_as_derived_never_recomputed(seeded_and_published):
    for r in seeded_and_published.records:
        assert r.value['mayGateCapital'] == (r.value['tier'] == 'A' and r.value['costsModelled'])


def test_the_six_overrides_publish_as_parseable_json(seeded_and_published):
    rec = seeded_and_published.by_key['XYZ:GOLD:1d']
    assert json.loads(rec.value['strategyOverrides']) == {'regime_filter': {'mode': 'ADX'}}
    assert rec.value['overridesVerified'] is False


def test_every_published_strategy_overrides_parses_as_a_json_object(seeded_and_published):
    """The single override-bearing row above (XYZ:GOLD:1d) is not the whole story: the
    other 216 records are only correct today because 006-instrument-registry.sql:136
    defaults strategy_overrides to '{}'::jsonb. Assert across the WHOLE published set,
    not one row, so a schema change that relaxed that default -- or any other bug
    producing a non-object payload -- would be caught here, not downstream in the
    engine's HOCON parser."""
    empty_count = 0
    for r in seeded_and_published.records:
        raw = r.value['strategyOverrides']
        assert isinstance(raw, str) and raw, f'{r.key}: strategyOverrides must be a non-empty string'
        parsed = json.loads(raw)
        assert isinstance(parsed, dict), f'{r.key}: strategyOverrides must parse to a JSON object'
        if parsed == {}:
            empty_count += 1
    assert empty_count == 216  # 222 members - the 6 seeded ADX overrides


def test_build_record_raises_on_null_strategy_overrides():
    """Constructed directly against _build_record, not by relaxing the database's NOT
    NULL DEFAULT '{}'::jsonb constraint that -- per the test above -- is the only reason
    the other 216 records are safe today. Without this guard, json.dumps(None) would
    silently produce the string "null" instead of raising."""
    row = {
        'version_id': 1,
        'storage_symbol': 'BTCUSDT',
        'interval': '4h',
        'api_symbol': 'BTCUSDT',
        'venue': 'binance',
        'underlying': 'BTC',
        'family': 'crypto',
        'cluster_id': 'cluster-btc',
        'contract_type': 'PERPETUAL',
        'tier': 'A',
        'bar_count': 1000,
        'fee_bps': None,
        'funding_apr': None,
        'funding_sd': None,
        'costs_modelled': True,
        'may_gate_capital': True,
        'enabled': True,
        'strategy_overrides': None,
        'overrides_verified': False,
    }
    with pytest.raises(ValueError, match='BTCUSDT:4h'):
        registry_publish._build_record(row)


def test_members_absent_from_the_new_version_are_tombstoned(republished_after_removal):
    """
    A compacted topic keeps a key forever unless tombstoned. Publishing version
    N+1 without tombstoning what N had leaves retired instruments live in the
    engine's global store -- the exact failure the registry exists to prevent.
    """
    assert republished_after_removal.tombstones == ['XYZ:COPPER:1d']


def test_read_current_keys_is_not_called_when_topic_was_just_created(
        scratch_db, seeded_and_published, fresh_topic, monkeypatch):
    """
    Regression test for the metadata-lag race documented on
    _ensure_compacted_topic: a fresh Kafka client's own metadata cache can lag its own
    create_topics() call, so publish() must not read a topic back at all when it just
    created it. Every existing test's topic happens to be fresh on its first publish,
    which is exactly how the prior bug shipped with a fully green suite -- none of
    those tests asserted on the mechanism, only the outcome. Spies on the real
    _read_current_keys (wraps=, not a stand-in) so this stays a real publish against a
    real topic; only the call count is faked. seeded_and_published is depended on only
    to guarantee scratch_db already has an active universe to read -- its return value
    is unused. See the sibling test below for the complementary already-existed branch
    -- without it, a publish() that never reads under any circumstance would also pass
    this one.
    """
    spy = mock.Mock(wraps=registry_publish._read_current_keys)
    monkeypatch.setattr(registry_publish, '_read_current_keys', spy)

    registry_publish.publish(
        scratch_db, BOOTSTRAP_SERVERS, SCHEMA_REGISTRY_URL, fresh_topic, write=True,
    )

    spy.assert_not_called()


def test_read_current_keys_is_called_when_topic_already_existed(
        scratch_db, seeded_and_published, fresh_topic, monkeypatch):
    """Complementary to the test above. fresh_topic is created by this first, unmocked
    publish; the spy is only installed for the second publish against the
    now-already-existing topic, which must read the current key set back -- otherwise
    nothing would ever get tombstoned on a real republish."""
    registry_publish.publish(
        scratch_db, BOOTSTRAP_SERVERS, SCHEMA_REGISTRY_URL, fresh_topic, write=True,
    )

    spy = mock.Mock(wraps=registry_publish._read_current_keys)
    monkeypatch.setattr(registry_publish, '_read_current_keys', spy)
    registry_publish.publish(
        scratch_db, BOOTSTRAP_SERVERS, SCHEMA_REGISTRY_URL, fresh_topic, write=True,
    )

    spy.assert_called_once()
