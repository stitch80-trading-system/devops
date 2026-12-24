"""
Publishes the active instrument-registry version to the compacted Kafka topic
`config.instruments`, so the Kotlin Signal Engine (trading-data-processing-core) can build its
per-symbol EMA Wave overrides straight from the registry instead of from
application.conf. Stdlib + psycopg2 + confluent-kafka + fastavro only, mirroring
data-downloader/load_to_kafka.py's house pattern for Avro over Schema Registry
(a plain dict schema parsed by fastavro, wire-format bytes built by hand with
struct.pack, schema registered with a raw HTTP POST) rather than
confluent_kafka.avro/AvroProducer, which nothing else in this project uses.

One record per row of the `active_universe` view (migration 006) -- one per (listing,
interval), NOT one per listing: XYZ:GOLD is Tier A at 4h and Tier C at 1d, and
both are separate records with separate tier/bar_count/overrides. Key is
"<storage_symbol>:<interval>", a plain string -- byte-for-byte what
AppConfig.emaWaveConfigFor(symbol, interval) builds on the Kotlin side, so Task
7's lookup needs no translation. strategyOverrides is published as a JSON
*string*, not a nested Avro record: the engine parses it with
ConfigFactory.parseString and layers it through the identical withFallback
chain the HOCON overrides already use, so a schema change is never needed for a
new strategy parameter.

Tombstones -- the step a naive publisher omits: config.instruments is compacted,
so a key it has ever seen stays alive in every consumer's global store forever
unless a `null`-valued record (a tombstone) is produced for that same key. Before
producing anything, this module reads the topic's CURRENT key set (see
_read_current_keys) and produces a tombstone for every key present there but
absent from the new active version. Without this, retiring an instrument from
the registry would not retire it from the engine.

Refuses to publish an empty active version (zero rows from active_universe):
producing nothing while the topic already holds a full universe would tombstone
every key in it on the very next real publish, since "current minus new" would
be "everything". See EmptyActiveUniverse.

Default is --dry-run: reads the database and (if the topic already exists)
Kafka's current key set, and reports what a real publish would do, without
creating the topic, registering the schema, or producing anything. --write is
required to actually publish.
"""
import argparse
import io
import json
import os
import struct
import sys
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass

import fastavro
import psycopg2.extras
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

import registry_db

HTTP_TIMEOUT_S = 15.0
FLUSH_TIMEOUT_S = 30.0
# How long _read_current_keys will wait, in total, to read back every message
# already in the topic before giving up. Generous for a local broker and a
# universe in the hundreds of records, not the thousands.
READ_CURRENT_KEYS_TIMEOUT_S = 30.0

DEFAULT_BOOTSTRAP_SERVERS = 'localhost:9092'
DEFAULT_SCHEMA_REGISTRY_URL = 'http://localhost:8081'
DEFAULT_TOPIC = 'config.instruments'
DEFAULT_PARTITIONS = 1

# Must stay byte-for-byte in sync with
# trading-data-processing-core/src/main/resources/avro/InstrumentConfig.avsc --
# there is no shared schema file between the two repos (the same duplication
# load_to_kafka.py already accepts for HistoricalKlineEvent/AVRO_SCHEMA_DICT),
# so a field added on one side and not the other is a schema-registry
# incompatibility caught at registration time, not silently ignored.
INSTRUMENT_CONFIG_SCHEMA = {
    "namespace": "com.stitch80.processing.avro",
    "type": "record",
    "name": "InstrumentConfig",
    "doc": "One (listing, interval) of the active universe version. Published to the "
           "compacted topic config.instruments; a null value is a tombstone meaning "
           "the member left the universe.",
    "fields": [
        {"name": "versionId", "type": "int",
         "doc": "universe_version.id this record was published from -- every backtest records it"},
        {"name": "storageSymbol", "type": "string",
         "doc": "As it appears in enriched_klines.symbol: BTCUSDT, XYZ:CL, GOLD"},
        {"name": "interval", "type": "string", "doc": "4h or 1d"},
        {"name": "apiSymbol", "type": "string",
         "doc": "What the venue API expects: BTCUSDT, lowercase xyz:CL, GC=F"},
        {"name": "venue", "type": "string", "doc": "binance | hyperliquid | yahoo"},
        {"name": "underlying", "type": "string", "doc": "Venue-normalised asset: BTC, XAU, NVDA"},
        {"name": "family", "type": "string", "doc": "crypto | equity | commodity | index"},
        {"name": "clusterId", "type": "string", "doc": "Correlation group at rho >= 0.7"},
        {"name": "contractType", "type": ["null", "string"], "default": None,
         "doc": "PERPETUAL | TRADIFI_PERPETUAL | HIP3_PERP | HL_PERP; null for yahoo"},
        {"name": "tier", "type": "string",
         "doc": "A | B | C -- a property of (listing, interval), not of the listing"},
        {"name": "barCount", "type": "int",
         "doc": "From the coverage report, stored rather than derived, so the tier is auditable"},
        {"name": "feeBps", "type": ["null", "double"], "default": None,
         "doc": "Round trip; null when costs are not modelled"},
        {"name": "fundingApr", "type": ["null", "double"], "default": None,
         "doc": "Annualised percent; null when costs are not modelled"},
        {"name": "fundingSd", "type": ["null", "double"], "default": None},
        {"name": "costsModelled", "type": "boolean", "doc": "False for every yahoo listing, unconditionally"},
        {"name": "mayGateCapital", "type": "boolean",
         "doc": "Derived: tier == A AND costsModelled. Never asserted independently"},
        {"name": "enabled", "type": "boolean",
         "doc": "False means present in the universe but not to be processed"},
        {"name": "strategyOverrides", "type": "string",
         "doc": "JSON object of engine-default overrides, {} when none. Parsed as HOCON and "
                "layered over the ema-wave defaults by the same withFallback merge HOCON "
                "overrides use"},
        {"name": "overridesVerified", "type": "boolean",
         "doc": "False means the overrides are carried without current supporting evidence"},
    ],
}
PARSED_SCHEMA = fastavro.parse_schema(INSTRUMENT_CONFIG_SCHEMA)


class EmptyActiveUniverse(Exception):
    """active_universe has zero rows for the current active version. Publishing
    nothing would tombstone every key already in the topic on the next real
    run (current minus new == current minus {} == current) -- refused before
    any Kafka call is made, the same "refuse before writing" precedent
    registry_seed's collision guard and screener's unwritable-run guard both
    already set."""


@dataclass(frozen=True)
class PublishedRecord:
    key: str
    value: dict


@dataclass(frozen=True)
class PublishResult:
    published: int    # records produced with a real (non-tombstone) value this run
    tombstoned: int    # keys produced with a null value this run
    unchanged: int      # keys present both before and after this run
    records: list        # PublishedRecord, one per active_universe row
    tombstones: list      # keys tombstoned this run, sorted
    dry_run: bool

    @property
    def by_key(self) -> dict:
        return {r.key: r for r in self.records}


def _key_for(row: dict) -> str:
    """"<storage_symbol>:<interval>" -- exactly what AppConfig.emaWaveConfigFor
    builds on the Kotlin side (see that function's own 3-level override-chain
    comment). storage_symbol itself may contain colons (XYZ:GOLD); the engine
    splits on the LAST colon (OverrideKeyValidator), so this f-string producing
    "XYZ:GOLD:1d" is correct, not an accidental double-colon."""
    return f"{row['storage_symbol']}:{row['interval']}"


def _build_record(row: dict) -> dict:
    """Maps one active_universe row to an InstrumentConfig-shaped dict.
    fee_bps/funding_apr/funding_sd come back from psycopg2 as Decimal (NUMERIC
    columns) or None; fastavro's "double" writer wants float or None, never
    Decimal, hence the explicit casts. strategy_overrides comes back already
    decoded as a dict (psycopg2's default jsonb cast) and is re-encoded to a
    JSON string here -- see the module docstring for why that's a string field,
    not a nested record.

    strategy_overrides is guarded against SQL NULL explicitly, rather than
    trusting 006-instrument-registry.sql:136's NOT NULL DEFAULT '{}'::jsonb to
    always hold: json.dumps(None) would otherwise silently produce the string
    "null" instead of raising, which is valid JSON but not a JSON object, and
    the engine's HOCON parser would choke on it. This guard is what keeps every
    no-override record's "{}" correct independently of that schema
    constraint, not the constraint itself."""
    if row['strategy_overrides'] is None:
        raise ValueError(
            f'strategy_overrides is SQL NULL for {_key_for(row)} -- refusing to '
            'publish json.dumps(None) == "null" as strategyOverrides.'
        )
    return {
        'versionId': row['version_id'],
        'storageSymbol': row['storage_symbol'],
        'interval': row['interval'],
        'apiSymbol': row['api_symbol'],
        'venue': row['venue'],
        'underlying': row['underlying'],
        'family': row['family'],
        'clusterId': row['cluster_id'],
        'contractType': row['contract_type'],
        'tier': row['tier'],
        'barCount': row['bar_count'],
        'feeBps': float(row['fee_bps']) if row['fee_bps'] is not None else None,
        'fundingApr': float(row['funding_apr']) if row['funding_apr'] is not None else None,
        'fundingSd': float(row['funding_sd']) if row['funding_sd'] is not None else None,
        'costsModelled': row['costs_modelled'],
        'mayGateCapital': row['may_gate_capital'],
        'enabled': row['enabled'],
        'strategyOverrides': json.dumps(row['strategy_overrides']),
        'overridesVerified': row['overrides_verified'],
    }


def read_active_members(conn) -> list:
    """
    Read-only: one row per (listing, interval) of whichever universe_version
    currently has status='active' (active_universe already restricts to that;
    see 006-instrument-registry.sql). Raises EmptyActiveUniverse if there are
    zero rows -- see that exception's own docstring.
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            'SELECT version_id, storage_symbol, interval, api_symbol, venue, underlying, '
            '       family, cluster_id, contract_type, tier, bar_count, fee_bps, '
            '       funding_apr, funding_sd, costs_modelled, may_gate_capital, enabled, '
            '       strategy_overrides, overrides_verified '
            'FROM active_universe '
            'ORDER BY storage_symbol, interval'
        )
        rows = [dict(r) for r in cur.fetchall()]

    if not rows:
        raise EmptyActiveUniverse(
            'active_universe has zero rows -- refusing to publish. An empty publish '
            'would tombstone every key already in the topic on the next real run, '
            "deleting the entire universe from the engine's global store."
        )
    return rows


# ─────────────────────────────────────────────────────────────────────────────
# Schema Registry + Avro wire format -- same shape as load_to_kafka.py.
# ─────────────────────────────────────────────────────────────────────────────

def _register_schema(schema_registry_url: str, topic: str) -> int:
    """Registers INSTRUMENT_CONFIG_SCHEMA under "<topic>-value" and returns its
    schema id. Idempotent: re-registering the same schema against the same
    subject returns the existing id rather than creating a new version."""
    subject = f'{topic}-value'
    url = f'{schema_registry_url}/subjects/{subject}/versions'
    payload = json.dumps({'schema': json.dumps(INSTRUMENT_CONFIG_SCHEMA)}).encode('utf-8')
    req = urllib.request.Request(
        url, data=payload,
        headers={'Content-Type': 'application/vnd.schemaregistry.v1+json'},
        method='POST',
    )
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
            return json.loads(resp.read())['id']
    except urllib.error.HTTPError as e:
        body = e.read().decode('utf-8')
        raise RuntimeError(f'Schema registration failed for {subject}: {e.code} {body}') from e


def _serialize_avro(record: dict, schema_id: int) -> bytes:
    """Confluent wire format: magic byte (0) + 4-byte big-endian schema id + Avro binary."""
    buf = io.BytesIO()
    buf.write(struct.pack('>bI', 0, schema_id))
    fastavro.schemaless_writer(buf, PARSED_SCHEMA, record)
    return buf.getvalue()


# ─────────────────────────────────────────────────────────────────────────────
# Topic management + the tombstone read.
# ─────────────────────────────────────────────────────────────────────────────

def _topic_exists(admin: AdminClient, topic: str) -> bool:
    return topic in admin.list_topics(timeout=10).topics


def _ensure_compacted_topic(admin: AdminClient, topic: str, partitions: int) -> bool:
    """
    Creates `topic` with cleanup.policy=compact and NO retention.ms at all (not
    even an explicit "unlimited") if it doesn't already exist. retention.ms and
    compaction interact -- a retention on a compacted topic still deletes
    tombstoned keys early -- so it is omitted entirely, never set to a value.

    Both this publisher and the engine's TopicManager.compactedTopicSpec (Kotlin)
    can create config.instruments, and whichever runs first wins: an AdminClient
    create_topics call is a no-op (well, TOPIC_ALREADY_EXISTS) against an
    existing topic. The two configs must therefore be identical -- 1 partition,
    compact, no retention.ms -- which is why this function's shape mirrors
    compactedTopicSpec's exactly.

    Returns True iff THIS call created the topic. That matters to the caller
    beyond logging: a brand-new AdminClient/Consumer's cached metadata can lag
    a create_topics() that just succeeded (observed live: a fresh Consumer's
    get_watermark_offsets() right after creation raised _UNKNOWN_PARTITION,
    even though the create had already completed) -- so publish() skips
    reading the topic back at all when it just created it, rather than reading
    a definite empty set the racy way.
    """
    if _topic_exists(admin, topic):
        return False
    new_topic = NewTopic(
        topic,
        num_partitions=partitions,
        replication_factor=1,
        config={'cleanup.policy': 'compact'},
    )
    futures = admin.create_topics([new_topic])
    try:
        futures[topic].result()
        print(f'Created compacted topic: {topic} (partitions={partitions}, cleanup.policy=compact)')
        return True
    except KafkaException as e:
        if e.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
            return False  # harmless race with another creator (e.g. the engine)
        else:
            raise RuntimeError(f"Failed to create topic '{topic}': {e}") from e


def _read_current_keys(bootstrap_servers: str, topic: str,
                        timeout_s: float = READ_CURRENT_KEYS_TIMEOUT_S) -> set:
    """
    Reads every message currently in `topic` (config.instruments is created with
    exactly one partition -- see _ensure_compacted_topic) and reduces it to the
    set of keys whose LAST message has a non-null value. This is the same
    reduction any fresh consumer of a compacted topic performs when it
    populates its own store, done here in Python rather than assumed already
    done on the broker: log compaction runs lazily in the background and may
    not have physically run at all yet, so reading the raw, uncompacted history
    and reducing it ourselves is the only way to get the CURRENT key set
    correctly regardless of whether the broker has compacted anything.

    Returns an empty set for a topic with no messages. Bounded by `timeout_s`
    total (not per-call) so a broken broker connection fails loudly rather than
    hanging -- see the module's "never launch a background job and poll it"
    constraint, which applies just as much to a blocking read like this one.
    """
    consumer = Consumer({
        'bootstrap.servers': bootstrap_servers,
        'group.id': f'registry-publish-scan-{uuid.uuid4().hex}',
        'enable.auto.commit': False,
        'auto.offset.reset': 'earliest',
    })
    try:
        tp = TopicPartition(topic, 0)
        low, high = consumer.get_watermark_offsets(tp, timeout=timeout_s, cached=False)
        if high <= low:
            return set()

        consumer.assign([TopicPartition(topic, 0, low)])
        last_value_by_key = {}
        seen = 0
        expected = high - low
        deadline = time.monotonic() + timeout_s
        while seen < expected and time.monotonic() < deadline:
            msg = consumer.poll(timeout=5.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            last_value_by_key[msg.key().decode('utf-8')] = msg.value()
            seen += 1

        if seen < expected:
            raise RuntimeError(
                f'Timed out reading {topic}: expected {expected} message(s) between '
                f'offsets {low} and {high}, only saw {seen} after {timeout_s}s.'
            )
        return {k for k, v in last_value_by_key.items() if v is not None}
    finally:
        consumer.close()


# ─────────────────────────────────────────────────────────────────────────────
# publish() -- the one function that touches Postgres for a read and Kafka for
# (optionally) a write.
# ─────────────────────────────────────────────────────────────────────────────

def publish(conn, bootstrap_servers: str, schema_registry_url: str, topic: str, write: bool,
            partitions: int = DEFAULT_PARTITIONS) -> PublishResult:
    """
    Reads active_universe, ensures the topic exists (only when write=True --
    a dry run creates nothing), reads the topic's current key set, and (when
    write=True) produces one real record per active_universe row plus one
    tombstone per key the topic already carried that the new version does not.

    A dry run against a topic that does not exist yet treats the current key
    set as empty -- there is nothing to read, and nothing would be tombstoned
    on a genuine first publish either. Same for --write against a topic this
    very call just created: definitely empty, and not yet safe to read back
    (see _ensure_compacted_topic's docstring for the metadata-lag race that
    makes reading it back right away unreliable).
    """
    rows = read_active_members(conn)
    records = [PublishedRecord(key=_key_for(row), value=_build_record(row)) for row in rows]

    admin = AdminClient({'bootstrap.servers': bootstrap_servers})
    just_created = False
    if write:
        just_created = _ensure_compacted_topic(admin, topic, partitions)

    if just_created:
        current_keys = set()
    elif _topic_exists(admin, topic):
        current_keys = _read_current_keys(bootstrap_servers, topic)
    else:
        current_keys = set()
    new_keys = {r.key for r in records}
    tombstone_keys = sorted(current_keys - new_keys)
    unchanged_keys = current_keys & new_keys

    if write:
        schema_id = _register_schema(schema_registry_url, topic)
        producer = Producer({
            'bootstrap.servers': bootstrap_servers,
            'acks': 'all',
            'enable.idempotence': True,
        })
        delivery_errors = []

        def _delivery(err, _msg):
            if err is not None:
                delivery_errors.append(err)

        for r in records:
            producer.produce(topic, key=r.key.encode('utf-8'),
                              value=_serialize_avro(r.value, schema_id), callback=_delivery)
        for k in tombstone_keys:
            producer.produce(topic, key=k.encode('utf-8'), value=None, callback=_delivery)

        remaining = producer.flush(FLUSH_TIMEOUT_S)
        if remaining > 0:
            raise RuntimeError(f'{remaining} message(s) still in queue after {FLUSH_TIMEOUT_S}s flush timeout')
        if delivery_errors:
            raise RuntimeError(f'{len(delivery_errors)} message(s) failed to deliver: {delivery_errors[:5]}')

    return PublishResult(
        published=len(records),
        tombstoned=len(tombstone_keys),
        unchanged=len(unchanged_keys),
        records=records,
        tombstones=tombstone_keys,
        dry_run=not write,
    )


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────

def _print_summary(result: PublishResult, topic: str) -> None:
    mode = 'DRY RUN' if result.dry_run else 'WRITE'
    print(f'\n=== registry publish summary ({mode}) -- topic {topic} ===')
    print(f'published  : {result.published}')
    print(f'tombstoned : {result.tombstoned}')
    print(f'unchanged  : {result.unchanged}')
    if result.tombstones:
        print(f'tombstoned keys ({len(result.tombstones)}):')
        for k in result.tombstones:
            print(f'  - {k}')


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dsn', default=None, help='Postgres DSN; defaults to REGISTRY_DSN')
    parser.add_argument('--bootstrap', default=DEFAULT_BOOTSTRAP_SERVERS,
                         help=f'Kafka bootstrap servers (default: {DEFAULT_BOOTSTRAP_SERVERS})')
    parser.add_argument('--schema-registry', default=None,
                         help='Schema Registry URL (default: $SCHEMA_REGISTRY_URL or '
                              f'{DEFAULT_SCHEMA_REGISTRY_URL})')
    parser.add_argument('--topic', default=DEFAULT_TOPIC,
                         help=f'Compacted topic to publish to (default: {DEFAULT_TOPIC})')
    parser.add_argument('--dry-run', action='store_true',
                         help='Report what would be published; write nothing. This is the '
                              'default behaviour even without the flag.')
    parser.add_argument('--write', action='store_true',
                         help='Actually publish to Kafka. Ignored (dry-run wins) if --dry-run '
                              'is also given.')
    args = parser.parse_args(argv)

    write = args.write and not args.dry_run
    if args.write and args.dry_run:
        print('WARNING: both --write and --dry-run given; --dry-run wins, nothing will be written.',
              file=sys.stderr)

    schema_registry_url = (
        args.schema_registry
        or os.environ.get('SCHEMA_REGISTRY_URL')
        or DEFAULT_SCHEMA_REGISTRY_URL
    )

    conn = registry_db.connect(args.dsn)
    try:
        result = publish(conn, args.bootstrap, schema_registry_url, args.topic, write=write)
    finally:
        conn.close()

    _print_summary(result, args.topic)
    if not write:
        print('\nDRY RUN -- nothing written. Pass --write (without --dry-run) to publish for real.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
