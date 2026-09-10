"""
Publishes Phase 7's instrument_best_config L5 selections (Task 12b/13) to
universe_member.strategy_overrides, one row per capital-eligible symbol that
earned its own per-instrument config. Stdlib + psycopg2 only, mirroring
registry_publish.py's --dry-run (default) / --write convention.

READ THIS FIRST -- what this script is actually for
-----------------------------------------------------
task-14-brief.md was written expecting per-instrument configuration to be an
upgrade worth shipping. Task 13's portfolio ladder, out of sample across 40
seeded admission orderings, found otherwise: L5's p25 test PF (1.034) is a
statistical dead heat with L0's (1.066) -- the config already shipping -- and
neither clears the PF >= 1.5 gate. See docs/reports/2026-09-10-phase7-
granularity-ladder.md.

So this script is not a deployment step. It exists to (1) prove the
publication chain works end to end through the kebab-case trap below --
selection -> jsonb -> kebab-case -> RegistryConfigResolver -> engine -- which
nothing has ever exercised as a whole, and (2) record each config and its
honest verification status for a future phase with more data. Nothing here
is a recommendation to flip registry.enabled; see application.conf, which
this script never touches.

The kebab-case trap (Phase 4, silent by construction)
-------------------------------------------------------
universe_member.strategy_overrides is layered onto HOCON by
RegistryConfigResolver.parseOverrides (trading-data-processing-core), which
already lower-cases every override key's underscores to hyphens
(kebabizeKeys) before the withFallback merge -- so a document with snake_case
keys like "regime_filter" would NOT silently no-op today; Phase 4 already
added that guard, and the six XYZ:*:1d overrides it seeded rely on it being
correct (they are stored as literal "regime_filter" in universe_member right
now -- see this script's own dry-run output against the real database).

This script still emits kebab-case directly rather than leaning on that one
guard: two independent layers catching the same class of typo is cheaper
than one, and a document that already matches the real HOCON path names
("regime-filter", not "regime_filter") is legible on its own, without
reading RegistryConfigResolver's KDoc to know it will be silently rewritten
before use. See build_override_doc.

Why every one of the four entry toggles is always written explicitly
------------------------------------------------------------------------
An override document is merged over the full HOCON fallback chain with
Config.withFallback, which only shadows a key that is PRESENT on the
override side. Omitting "volume-confirmation" from a row whose selection
turned it off would not turn it off in the engine -- it would silently
inherit whatever application.conf (or a symbol:interval HOCON override)
says, which is True for three of the shipped default's four toggles. See
build_override_doc and TOGGLE_KEYS.

regime-filter.adx-threshold
------------------------------
Only meaningful when mode == "ADX" -- EmaWaveRegimeFilterConfig.adxThreshold
is read unconditionally once a config is built, but nothing consults it
unless the regime filter itself is in ADX mode. instrument_best_config's own
filter_threshold is NULL whenever filter_mode isn't ADX (the column comment
says so), so this script simply follows that: adx-threshold is emitted iff
filter_mode == 'ADX', never a leftover number that looks like tuning but is
never read. See build_override_doc.

Never touches a universe_member row instrument_best_config has no L5 row
for. The six XYZ:*:1d overrides Phase 4 seeded are Tier C at 1d and
therefore not capital_eligible -- no L5 row selects them, so publish() never
resolves a target for them and they are left exactly as they were. See
plan_publish / fetch_member_target.
"""
import argparse
import sys
from dataclasses import dataclass

import psycopg2.extras

import registry_db

# Letter -> the kebab-case entry-toggle key EmaWaveEntryConfig.from reads
# (trading-data-processing-core/src/main/kotlin/.../config/AppConfig.kt).
# Mirrors replay_sweep.TOGGLE_PROP's letters and targets exactly -- that
# module maps a letter to the JAVA_OPTS property path used to drive a sweep
# replay; this maps the same letter to the bare HOCON key one level below
# "entry", which is what a registry override document actually needs.
TOGGLE_KEYS = {
    'R': 'reversal-candle',
    'M': 'ribbon-midpoint',
    'E': 'ema21-confluence',
    'V': 'volume-confirmation',
}


def build_override_doc(row: dict) -> dict:
    """
    Builds one strategy_overrides document from an instrument_best_config row.

    `row` needs exactly: filter_mode, filter_threshold, stop_strategy,
    entry_toggles -- instrument_best_config's own column names, snake_case,
    unchanged as dict keys on the way IN. Only the returned document's OWN
    keys are kebab-case ("entry", "regime-filter", "stop-loss", and the four
    entry sub-keys); the VALUES are copied verbatim, never rewritten --
    "ATR_OFFSET" must reach EmaWaveStopLossConfig.from's
    getString("strategy") exactly as stored, not "ATR-OFFSET". See module
    docstring for why every one of the four toggles is always present, and
    why adx-threshold is conditional.
    """
    on = set(row['entry_toggles'].split(','))
    doc = {
        'entry': {kebab: (letter in on) for letter, kebab in TOGGLE_KEYS.items()},
        'regime-filter': {'mode': row['filter_mode']},
        'stop-loss': {'strategy': row['stop_strategy']},
    }
    if row['filter_mode'] == 'ADX':
        doc['regime-filter']['adx-threshold'] = row['filter_threshold']
    return doc


def fetch_run_id(conn, run_uid: str) -> int:
    with conn.cursor() as cur:
        cur.execute('SELECT id FROM backtest_run WHERE run_uid = %s', (run_uid,))
        row = cur.fetchone()
        if row is None:
            raise LookupError(f'no backtest_run with run_uid={run_uid!r}')
        return row[0]


def fetch_l5_rows(conn, run_id: int) -> list:
    """instrument_best_config's L5 rows for this run -- one per capital-eligible
    symbol that cleared min_trades on its own config, distinct from a symbol
    that fell back to an L4/L3/L1 scope (those rows exist at their own
    granularity_level, not L5, and this script never reads them -- L5 is the
    only level with a per-SYMBOL scope, and the only one this script
    publishes). symbol/interval are non-NULL only at L5 per the schema
    CHECK's own comment; asserted here rather than trusted silently, since a
    NULL of either would make fetch_member_target's lookup match nothing (or
    worse, everything) instead of raising cleanly."""
    sql = """
        SELECT symbol, "interval", scope_key, variant, stop_strategy, filter_mode,
               filter_threshold, entry_toggles, overrides_verified,
               test_profit_factor, test_trades
        FROM instrument_best_config
        WHERE run_id = %s AND granularity_level = 'L5'
        ORDER BY symbol, "interval"
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, (run_id,))
        rows = [dict(r) for r in cur.fetchall()]
    bad = [r['scope_key'] for r in rows if r['symbol'] is None or r['interval'] is None]
    if bad:
        raise ValueError(f'L5 row(s) with a NULL symbol/interval: {bad!r} -- the schema '
                          f'promises non-NULL symbol/interval only at L5')
    return rows


def fetch_member_target(conn, symbol: str, interval: str):
    """(version_id, listing_id) of the ACTIVE universe_member for (symbol,
    interval), read through active_universe (006-instrument-registry.sql) so
    "the active version" is resolved in exactly the one place that view
    already defines it, not reimplemented here. None when there is no such
    member -- the caller decides whether that is fatal (plan_publish does:
    see its own docstring)."""
    with conn.cursor() as cur:
        cur.execute(
            'SELECT version_id, listing_id FROM active_universe '
            'WHERE storage_symbol = %s AND interval = %s',
            (symbol, interval))
        return cur.fetchone()


@dataclass(frozen=True)
class PublishPlan:
    symbol: str
    interval: str
    version_id: int
    listing_id: int
    doc: dict
    overrides_verified: bool
    test_profit_factor: float
    test_trades: int


def plan_publish(conn, run_id: int) -> list:
    """
    Resolves every L5 row to its universe_member target and the override
    document it would write -- read-only, regardless of whether the caller
    ultimately writes. Both publish(write=True) and publish(write=False)
    call this SAME function, so a dry run reports exactly what a real run
    would do; there is no second code path that could drift from it.

    Raises LookupError on any L5 symbol with no active universe_member,
    rather than silently skipping it -- every one of the 27 real L5 rows is
    capital_eligible, which already implies registry membership (see module
    docstring), so a miss here means the registry and the sweep have
    disagreed about the universe since the sweep ran, which is worth
    stopping for rather than quietly publishing 26 of 27.
    """
    rows = fetch_l5_rows(conn, run_id)
    plans = []
    for row in rows:
        target = fetch_member_target(conn, row['symbol'], row['interval'])
        if target is None:
            raise LookupError(
                f"L5 row for {row['symbol']}:{row['interval']} (scope_key="
                f"{row['scope_key']!r}) has no active universe_member -- "
                f"capital-eligible symbols are expected to already be registry "
                f"members; refusing to publish blind")
        version_id, listing_id = target
        plans.append(PublishPlan(
            symbol=row['symbol'], interval=row['interval'],
            version_id=version_id, listing_id=listing_id,
            doc=build_override_doc(row),
            overrides_verified=row['overrides_verified'],
            test_profit_factor=row['test_profit_factor'],
            test_trades=row['test_trades'],
        ))
    return plans


def publish(conn, run_id: int, write: bool) -> list:
    """
    Plans every L5 row (see plan_publish) and, when write=True, applies each
    plan as one UPDATE against the (version_id, listing_id, interval) primary
    key -- never an INSERT: every target already exists as a universe_member
    row (it is capital_eligible), so an UPDATE that touches zero rows means
    the plan and the database have disagreed since plan_publish read it, and
    is raised rather than swallowed. overrides_verified is written from each
    plan's own field, copied from instrument_best_config's own row -- never
    hardcoded True or False; see build_override_doc's caller, plan_publish.

    A dry run (write=False) executes no UPDATE at all -- plan_publish's reads
    are the only queries run -- and the connection is rolled back explicitly
    before returning, belt-and-suspenders against a future change to
    plan_publish that reads through a cursor with side effects.
    """
    plans = plan_publish(conn, run_id)
    if write:
        with conn.cursor() as cur:
            for p in plans:
                cur.execute(
                    'UPDATE universe_member '
                    'SET strategy_overrides = %s, overrides_verified = %s '
                    'WHERE version_id = %s AND listing_id = %s AND interval = %s',
                    (psycopg2.extras.Json(p.doc), p.overrides_verified,
                     p.version_id, p.listing_id, p.interval))
                if cur.rowcount != 1:
                    raise RuntimeError(
                        f'UPDATE for {p.symbol}:{p.interval} touched {cur.rowcount} '
                        f'row(s), expected exactly 1 -- aborting rather than committing '
                        f'a partial publish')
        conn.commit()
    else:
        conn.rollback()
    return plans


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────

def _print_summary(plans: list, write: bool) -> None:
    mode = 'WRITE' if write else 'DRY RUN'
    verified = sum(1 for p in plans if p.overrides_verified)
    print(f'\n=== publish_best_config summary ({mode}) ===')
    print(f'L5 rows found      : {len(plans)}')
    print(f'overrides_verified=true : {verified}')
    print(f'overrides_verified=false: {len(plans) - verified}')
    for p in sorted(plans, key=lambda p: (p.symbol, p.interval)):
        flag = 'verified' if p.overrides_verified else 'unverified'
        pf = 'n/a' if p.test_profit_factor is None else f'{p.test_profit_factor:.3f}'
        print(f'  {p.symbol}:{p.interval:>3}  {flag:>10}  test_pf={pf:>6}  '
              f'test_trades={p.test_trades:<4}  {p.doc}')


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--run-uid', required=True,
                        help='backtest_run.run_uid whose L5 selections to publish '
                             '(must already exist -- this script never creates a run).')
    parser.add_argument('--dsn', default=None, help='Postgres DSN; defaults to REGISTRY_DSN')
    parser.add_argument('--dry-run', action='store_true',
                        help='Report what would be published; write nothing. This is the '
                             'default behaviour even without the flag.')
    parser.add_argument('--write', action='store_true',
                        help='Actually publish to universe_member. Ignored (dry-run wins) '
                             'if --dry-run is also given.')
    args = parser.parse_args(argv)

    write = args.write and not args.dry_run
    if args.write and args.dry_run:
        print('WARNING: both --write and --dry-run given; --dry-run wins, nothing will '
              'be written.', file=sys.stderr)

    conn = registry_db.connect(args.dsn)
    try:
        run_id = fetch_run_id(conn, args.run_uid)
        print(f'run_id = {run_id} (run_uid={args.run_uid!r})', file=sys.stderr)
        plans = publish(conn, run_id, write=write)
    finally:
        conn.close()

    _print_summary(plans, write)
    if write:
        print('\nNext: run `registry_publish.py --write`. The engine reads the '
              '`config.instruments` Kafka topic, not Postgres -- without this step '
              'it will keep using the previously published overrides, and will not '
              'warn you.')
    else:
        print('\nDRY RUN -- nothing written. Pass --write (without --dry-run) to publish '
              'for real.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
