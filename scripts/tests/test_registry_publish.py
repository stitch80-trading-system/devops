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
import uuid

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


@pytest.fixture(scope='module')
def test_topic():
    """A throwaway compacted topic, unique per test run -- never the real
    config.instruments. Best-effort deleted once this module's tests finish; a
    leaked test topic is harmless clutter, not a fixture failure."""
    name = f'test.config.instruments.{uuid.uuid4().hex[:12]}'
    yield name
    try:
        AdminClient({'bootstrap.servers': BOOTSTRAP_SERVERS}).delete_topics([name])
    except Exception:
        pass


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


def test_members_absent_from_the_new_version_are_tombstoned(republished_after_removal):
    """
    A compacted topic keeps a key forever unless tombstoned. Publishing version
    N+1 without tombstoning what N had leaves retired instruments live in the
    engine's global store -- the exact failure the registry exists to prevent.
    """
    assert republished_after_removal.tombstones == ['XYZ:COPPER:1d']
