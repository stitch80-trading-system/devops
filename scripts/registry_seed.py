"""
Seeds the instrument registry from the 2026-09-02 universe: the resolved venue
CSV (94 listings), the Phase 5 coverage report (222 symbol:interval rows), and
instruments.py's Yahoo proxy mapping (34 entries). Stdlib + psycopg2 only.

Run as a script to seed the live database (see the CLI at the bottom), or import
load_seed_rows()/seed() to drive it from a test.
"""
import argparse
import csv
import datetime as dt
import importlib.util
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

from psycopg2.extras import Json

import registry_db

REPO_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_RESOLVED_CSV = REPO_ROOT / 'docs' / 'data' / 'universe-2026-09-02-resolved.csv'
DEFAULT_COVERAGE_CSV = REPO_ROOT / 'docs' / 'reports' / '2026-09-06-phase5-coverage.csv'
DEFAULT_INSTRUMENTS_PY = REPO_ROOT / 'data-downloader' / 'instruments.py'
# Not a load_seed_rows() parameter or a CLI flag -- overrides come from the live
# engine config, not from research data the operator would ever want to swap out.
DEFAULT_APP_CONF = REPO_ROOT / 'trading-data-processing-core' / 'src' / 'main' / 'resources' / 'application.conf'

SCREENER_RUN_ID = 'sr_2026_09_02'
SCREENER_RUN_AT = '2026-09-02T00:00:00Z'
SCREENER_SCREENED = 254
SCREENER_PASSED = 94
SCREENER_FILTERS = {
    "min_oi_usd": 10000000, "min_history_days": 120, "max_abs_funding_apr": 12,
    "min_efficiency_ratio": 0.20, "min_vol_usd_24h": 10000000, "max_funding_sd": 35,
    "max_ann_vol_pct": 160, "exclude_hourly_funding": True,
}

# instruments.py category -> instrument.family. Proxy family MUST come from here,
# never from the coverage report: its family column is the empty string on all 34
# proxy rows, which would trip instrument_family_ck (or worse, insert silently if
# the constraint were ever loosened).
CATEGORY_TO_FAMILY = {
    'stock': 'equity',
    'index': 'index',
    'commodity': 'commodity',
    'forex': 'forex',
}

EXPECTED_OVERRIDE_KEY_COUNT = 11
UNIVERSE_VERSION_NOTES = (
    "Seeded from the 2026-09-02 universe research and the 2026-09-06 Phase 5 "
    "coverage report. See docs/plans/2026-09-02-universe-scale-up-plan.md."
)


class AlreadySeeded(Exception):
    """A screener_run with this id has already been seeded. Pass force=True to
    replace its universe_version (and cascade its members), or pick a new id."""


class StorageSymbolCollision(Exception):
    """Two listings in one seed would share a storage_symbol. Two listings can never
    share one: enriched_klines keeps data_source OUTSIDE its primary key, so two
    listings writing the same storage_symbol would overwrite each other's bars, and
    listing_storage_symbol_uq exists to refuse exactly this at the database level.
    seed()'s own ON CONFLICT (storage_symbol) DO UPDATE (needed to make a --force
    re-seed of the SAME data idempotent) would silently pick a winner instead of
    raising, so this must be caught before either row is ever written."""


@dataclass(frozen=True)
class SeedData:
    instruments: list  # dicts: underlying, family, cluster_id, display_name, synthesised
    listings: list      # dicts: instrument_underlying, venue, seed_symbol, api_symbol,
                         #        storage_symbol, contract_type, hip3_dex, fee_bps,
                         #        funding_apr, funding_sd, is_primary, costs_modelled
    members: list        # dicts: storage_symbol, interval, tier, bar_count,
                          #        first_bar_at, signal_count, enabled
    overrides: dict      # {(storage_symbol, interval): {strategy_overrides, overrides_verified}}
    # Bonus field beyond the four named in the plan: the override keys that parsed
    # out of application.conf but matched no seeded member. seed() needs this to
    # populate SeedResult.skipped_overrides without re-parsing HOCON a second time.
    skipped_overrides: list = field(default_factory=list)


@dataclass(frozen=True)
class SeedResult:
    version_id: int
    counts: dict
    skipped_overrides: list
    synthesised_instruments: list


def _load_instruments_module(instruments_py: Path):
    """importlib, not a copy of INSTRUMENTS -- a copy is failure shape #1 from the
    Phase 6 handoff section 7: two lists that quietly drift apart."""
    spec = importlib.util.spec_from_file_location('instruments', instruments_py)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _parse_override_keys(app_conf_path: Path) -> list:
    """
    HOCON is not JSON and there is no HOCON parser in this environment, but the
    overrides block is regular enough for two regexes: the first isolates the
    block by matching braces at the same indent, the second pulls each quoted key
    that opens a nested object.
    """
    txt = app_conf_path.read_text()
    m = re.search(r'\n(\s*)overrides\s*\{\n(.*?)\n\1\}', txt, re.S)
    keys = re.findall(r'^\s*"([^"]+)"\s*\{', m.group(2), re.M) if m else []
    if len(keys) != EXPECTED_OVERRIDE_KEY_COUNT:
        raise ValueError(
            f'Expected {EXPECTED_OVERRIDE_KEY_COUNT} override keys in {app_conf_path}, '
            f'found {len(keys)}: {keys}. The extraction regex may no longer match the '
            'overrides block -- a silent zero would seed zero overrides and look like '
            'a successful run.'
        )
    return keys


def load_seed_rows(resolved_csv: Path, coverage_csv: Path, instruments_py: Path) -> SeedData:
    instruments_mod = _load_instruments_module(instruments_py)
    by_hl_coin = instruments_mod.BY_HL_COIN  # keys already hl_coin.upper()

    with open(resolved_csv, newline='') as f:
        resolved_rows = list(csv.DictReader(f))

    # ── instrument rows: one per distinct underlying in the resolved CSV ──
    instruments_by_underlying = {}
    storage_symbol_to_underlying = {}
    for row in resolved_rows:
        underlying = row['underlying']
        storage_symbol_to_underlying[row['storage_symbol']] = underlying
        if underlying not in instruments_by_underlying:
            entry = by_hl_coin.get(underlying.upper())
            display_name = entry['description'] if entry else underlying
            instruments_by_underlying[underlying] = {
                'underlying': underlying,
                'family': row['family'],
                'cluster_id': row['cluster'],
                'display_name': display_name,
                'synthesised': False,
            }

    # ── listing rows: 94 venue, from the resolved CSV directly ──
    listings = []
    for row in resolved_rows:
        listings.append({
            'instrument_underlying': row['underlying'],
            'venue': row['venue'].lower(),
            'seed_symbol': row['seed_wire_symbol'],
            'api_symbol': row['api_symbol'],
            'storage_symbol': row['storage_symbol'],
            'contract_type': row['contract_type'] or None,
            'hip3_dex': row['hip3_dex'] or None,
            'fee_bps': float(row['fee_bps_roundtrip']),
            'funding_apr': float(row['funding_apr_pct']),
            'funding_sd': float(row['funding_sd']),
            'is_primary': row['is_primary'] == 'True',
            'costs_modelled': True,
        })

    # ── listing rows: 34 yahoo, from the coverage report's proxy symbols ──
    with open(coverage_csv, newline='') as f:
        coverage_rows = list(csv.DictReader(f))

    proxy_symbols = sorted({r['symbol'] for r in coverage_rows if r['data_source'] == 'proxy'})

    synthesised_instruments = []
    for hl_coin in proxy_symbols:
        entry = by_hl_coin.get(hl_coin.upper())
        if entry is None:
            raise ValueError(f'Proxy symbol {hl_coin!r} has no entry in instruments.py')

        # Documented path: 19 of 34 resolve because XYZ:<hl_coin> (a Hyperliquid
        # HIP-3 listing) or <hl_coin> is itself a known storage_symbol.
        xyz_candidate = f'XYZ:{hl_coin}'
        if xyz_candidate in storage_symbol_to_underlying:
            underlying = storage_symbol_to_underlying[xyz_candidate]
        elif hl_coin in storage_symbol_to_underlying:
            underlying = storage_symbol_to_underlying[hl_coin]
        elif hl_coin in instruments_by_underlying:
            # Not reachable via the storage_symbol check above, but the underlying
            # already exists: four proxy symbols (COIN, CRCL, MSFT, NATGAS) also
            # have a Binance TRADIFI_PERPETUAL listing whose storage_symbol is
            # "<hl_coin>USDT" -- the Binance tokenised-stock/commodity naming
            # convention, not the Hyperliquid HIP-3 bare/XYZ: one. Attaching the
            # Yahoo listing to that same instrument is correct (it is the same
            # underlying asset priced two ways) and mandatory: instrument.underlying
            # is UNIQUE, so inserting a second "MSFT" row would raise UniqueViolation.
            underlying = hl_coin
        else:
            family = CATEGORY_TO_FAMILY[entry['category']]
            instruments_by_underlying[hl_coin] = {
                'underlying': hl_coin,
                'family': family,
                'cluster_id': f'standalone:{hl_coin}',
                'display_name': entry['description'],
                'synthesised': True,
            }
            synthesised_instruments.append(hl_coin)
            underlying = hl_coin

        listings.append({
            'instrument_underlying': underlying,
            'venue': 'yahoo',
            'seed_symbol': None,
            'api_symbol': entry['yfinance'],
            'storage_symbol': hl_coin,
            'contract_type': None,
            'hip3_dex': None,
            'fee_bps': None,
            'funding_apr': None,
            'funding_sd': None,
            'is_primary': False,
            'costs_modelled': False,
        })

    # ── universe_member rows: one per coverage row, 222 total ──
    members = []
    for row in coverage_rows:
        members.append({
            'storage_symbol': row['symbol'],
            'interval': row['interval'],
            'tier': row['tier'].removeprefix('Tier '),
            'bar_count': int(row['bars']),
            'first_bar_at': dt.datetime.fromisoformat(row['first_bar']),
            'signal_count': int(row['signals']),
            'enabled': True,
        })

    known_members = {(m['storage_symbol'], m['interval']) for m in members}

    # ── overrides: parsed out of the live application.conf, not hardcoded ──
    override_keys = _parse_override_keys(DEFAULT_APP_CONF)
    overrides = {}
    skipped_overrides = []
    for key in override_keys:
        storage_symbol, interval = key.rsplit(':', 1)
        if (storage_symbol, interval) in known_members:
            overrides[(storage_symbol, interval)] = {
                'strategy_overrides': {'regime_filter': {'mode': 'ADX'}},
                'overrides_verified': False,
            }
        else:
            skipped_overrides.append(key)

    if skipped_overrides:
        print(
            f'WARNING: {len(skipped_overrides)} override key(s) from application.conf '
            'match no seeded universe_member (no listing in the 94-name universe and '
            'no bars anywhere for them), so they are not carried into the registry:',
            file=sys.stderr,
        )
        for key in skipped_overrides:
            print(f'  - {key}', file=sys.stderr)

    return SeedData(
        instruments=list(instruments_by_underlying.values()),
        listings=listings,
        members=members,
        overrides=overrides,
        skipped_overrides=skipped_overrides,
    )


def _check_no_storage_symbol_collisions(listings: list) -> None:
    """
    Guards against the latent corruption path a prior review caught: a Yahoo proxy
    symbol whose bare hl_coin happens to equal an existing venue listing's
    storage_symbol (load_seed_rows()'s `elif hl_coin in storage_symbol_to_underlying`
    branch resolves the right underlying but still appends a listing with that same
    storage_symbol). Runs before seed() touches the connection at all, so a
    collision is refused with zero statements executed -- never resolved by writing.
    """
    by_storage_symbol = {}
    for lst in listings:
        prior = by_storage_symbol.get(lst['storage_symbol'])
        if prior is not None:
            raise StorageSymbolCollision(
                f"storage_symbol {lst['storage_symbol']!r} is claimed by two listings: "
                f"({prior['venue']}, api_symbol={prior['api_symbol']!r}, "
                f"fee_bps={prior['fee_bps']!r}, funding_apr={prior['funding_apr']!r}, "
                f"funding_sd={prior['funding_sd']!r}) and "
                f"({lst['venue']}, api_symbol={lst['api_symbol']!r}, "
                f"fee_bps={lst['fee_bps']!r}, funding_apr={lst['funding_apr']!r}, "
                f"funding_sd={lst['funding_sd']!r}). Refusing to seed either -- two "
                "listings can never share a storage_symbol; rename the colliding "
                "symbol upstream instead."
            )
        by_storage_symbol[lst['storage_symbol']] = lst


def seed(conn, data: SeedData, screener_run_id: str, activate: bool, force: bool = False) -> SeedResult:
    """
    One transaction: a half-seeded universe version is worse than none, because
    the publisher would read it and the engine would act on it. Every statement
    below runs on the connection's existing (autocommit-off) transaction; the
    whole thing commits once at the end, or rolls back on any exception.
    """
    _check_no_storage_symbol_collisions(data.listings)

    cur = conn.cursor()
    try:
        cur.execute('SELECT 1 FROM screener_run WHERE id = %s', (screener_run_id,))
        already_exists = cur.fetchone() is not None
        if already_exists:
            cur.execute('SELECT id FROM universe_version WHERE screener_run_id = %s', (screener_run_id,))
            row = cur.fetchone()
            existing_version_id = row[0] if row else None
            if not force:
                raise AlreadySeeded(
                    f"screener_run '{screener_run_id}' already exists "
                    f"(universe_version.id = {existing_version_id}). Pass --force to "
                    "delete that version (and its members, by cascade) and re-seed."
                )
            if existing_version_id is not None:
                cur.execute('DELETE FROM universe_version WHERE id = %s', (existing_version_id,))
            cur.execute('DELETE FROM screener_run WHERE id = %s', (screener_run_id,))

        cur.execute(
            'INSERT INTO screener_run (id, run_at, filters, screened, passed) '
            'VALUES (%s, %s, %s, %s, %s)',
            (screener_run_id, SCREENER_RUN_AT, Json(SCREENER_FILTERS), SCREENER_SCREENED, SCREENER_PASSED),
        )

        status = 'active' if activate else 'draft'
        cur.execute(
            'INSERT INTO universe_version (screener_run_id, status, notes) '
            'VALUES (%s, %s, %s) RETURNING id',
            (screener_run_id, status, UNIVERSE_VERSION_NOTES),
        )
        version_id = cur.fetchone()[0]

        instrument_id_by_underlying = {}
        for inst in data.instruments:
            cur.execute(
                'INSERT INTO instrument (underlying, family, cluster_id, display_name) '
                'VALUES (%s, %s, %s, %s) '
                'ON CONFLICT (underlying) DO UPDATE SET '
                '  family = EXCLUDED.family, cluster_id = EXCLUDED.cluster_id, '
                '  display_name = EXCLUDED.display_name '
                'RETURNING id',
                (inst['underlying'], inst['family'], inst['cluster_id'], inst['display_name']),
            )
            instrument_id_by_underlying[inst['underlying']] = cur.fetchone()[0]

        # ON CONFLICT (storage_symbol) DO UPDATE below exists only for --force: a
        # re-seed with the SAME (or refreshed) source CSVs re-inserts the same 128
        # storage_symbols and must update them in place rather than raise. It is
        # NOT what protects against two DIFFERENT listings colliding on one
        # storage_symbol -- that is refused up front by
        # _check_no_storage_symbol_collisions(), before this loop or any other
        # statement in seed() runs, so a real collision can never reach this UPDATE.
        listing_id_by_storage_symbol = {}
        for lst in data.listings:
            instrument_id = instrument_id_by_underlying[lst['instrument_underlying']]
            cur.execute(
                'INSERT INTO listing (instrument_id, venue, seed_symbol, api_symbol, '
                '  storage_symbol, contract_type, hip3_dex, fee_bps, funding_apr, '
                '  funding_sd, is_primary, costs_modelled) '
                'VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) '
                'ON CONFLICT (storage_symbol) DO UPDATE SET '
                '  instrument_id = EXCLUDED.instrument_id, venue = EXCLUDED.venue, '
                '  seed_symbol = EXCLUDED.seed_symbol, api_symbol = EXCLUDED.api_symbol, '
                '  contract_type = EXCLUDED.contract_type, hip3_dex = EXCLUDED.hip3_dex, '
                '  fee_bps = EXCLUDED.fee_bps, funding_apr = EXCLUDED.funding_apr, '
                '  funding_sd = EXCLUDED.funding_sd, is_primary = EXCLUDED.is_primary, '
                '  costs_modelled = EXCLUDED.costs_modelled '
                'RETURNING id',
                (instrument_id, lst['venue'], lst['seed_symbol'], lst['api_symbol'],
                 lst['storage_symbol'], lst['contract_type'], lst['hip3_dex'], lst['fee_bps'],
                 lst['funding_apr'], lst['funding_sd'], lst['is_primary'], lst['costs_modelled']),
            )
            listing_id_by_storage_symbol[lst['storage_symbol']] = cur.fetchone()[0]

        missing = sorted({
            (m['storage_symbol'], m['interval']) for m in data.members
            if m['storage_symbol'] not in listing_id_by_storage_symbol
        })
        if missing:
            raise ValueError(
                f'{len(missing)} coverage row(s) failed to map to a listing -- refusing '
                f'to skip them silently: {missing}'
            )

        for mem in data.members:
            listing_id = listing_id_by_storage_symbol[mem['storage_symbol']]
            override = data.overrides.get((mem['storage_symbol'], mem['interval']))
            strategy_overrides = override['strategy_overrides'] if override else {}
            overrides_verified = override['overrides_verified'] if override else False
            cur.execute(
                'INSERT INTO universe_member (version_id, listing_id, interval, tier, '
                '  bar_count, first_bar_at, signal_count, strategy_overrides, '
                '  overrides_verified, enabled) '
                'VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)',
                (version_id, listing_id, mem['interval'], mem['tier'], mem['bar_count'],
                 mem['first_bar_at'], mem['signal_count'], Json(strategy_overrides),
                 overrides_verified, mem['enabled']),
            )

        cur.execute('SELECT count(*) FROM instrument')
        instrument_count = cur.fetchone()[0]
        cur.execute('SELECT count(*) FROM listing')
        listing_count = cur.fetchone()[0]
        cur.execute('SELECT count(*) FROM universe_member WHERE version_id = %s', (version_id,))
        member_count = cur.fetchone()[0]

        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return SeedResult(
        version_id=version_id,
        counts={
            'instrument': instrument_count,
            'listing': listing_count,
            'universe_member': member_count,
        },
        skipped_overrides=data.skipped_overrides,
        synthesised_instruments=[i['underlying'] for i in data.instruments if i['synthesised']],
    )


def _print_summary(result: SeedResult) -> None:
    print('\n=== registry seed summary ===')
    print(f'universe_version.id: {result.version_id}')
    print('counts:')
    for table, n in result.counts.items():
        print(f'  {table:16s} {n}')
    print(f'synthesised instruments ({len(result.synthesised_instruments)}):')
    for u in result.synthesised_instruments:
        print(f'  - {u}')
    print(f'skipped overrides ({len(result.skipped_overrides)}):')
    for key in result.skipped_overrides:
        print(f'  - {key}  (no listing/bars in the universe)')


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dsn', default=None, help='Postgres DSN; defaults to REGISTRY_DSN')
    parser.add_argument('--resolved-csv', type=Path, default=DEFAULT_RESOLVED_CSV)
    parser.add_argument('--coverage-csv', type=Path, default=DEFAULT_COVERAGE_CSV)
    parser.add_argument('--instruments-py', type=Path, default=DEFAULT_INSTRUMENTS_PY)
    parser.add_argument('--draft', action='store_true', help='Seed as draft instead of active')
    parser.add_argument('--force', action='store_true', help='Replace an existing seed of the same screener_run_id')
    args = parser.parse_args(argv)

    data = load_seed_rows(args.resolved_csv, args.coverage_csv, args.instruments_py)
    conn = registry_db.connect(args.dsn)
    try:
        result = seed(conn, data, SCREENER_RUN_ID, activate=not args.draft, force=args.force)
    finally:
        conn.close()

    _print_summary(result)
    return 0


if __name__ == '__main__':
    sys.exit(main())
