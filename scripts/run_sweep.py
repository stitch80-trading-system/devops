#!/usr/bin/env python3
"""
Phase 7 sweep runner: drives ema_wave.sweep.sweep_one over every exported
replay and writes the result to backtest_result.

Each of the (up to 89) directories under --exports is one config key (e.g.
ADX-15p0__EMR -- see replay_sweep.py's config_key/parse_config_key), holding
one signals.csv with ALL 222 instrument-interval series merged together
(symbol,interval as its first two columns, then the ten analyzer columns --
analyze.load_signals reads by column name via csv.DictReader and ignores the
two extra ones). Candles are exported once, shared across every config key, as
one CSV per series under --exports/candles/<symbol>_<interval>.csv.

For each export: parse the config key, split its merged signals.csv into 222
per-series temp files grouped by their own symbol/interval columns, run
sweep_one per series, stamp run_id/filter_mode/filter_threshold/entry_toggles
(constant for the whole export) onto every returned row, then delete any
previous attempt's rows for that export and insert the fresh ones inside one
transaction.

Resumability (see results_db.py's module docstring for the DB half):
  - open_run is idempotent by --run-uid: re-invoking with the same --run-uid
    resumes the same backtest_run row rather than starting a parallel one.
  - A local progress file (one config key per line, fsync'd after every
    append) records which exports have already been committed. On restart,
    any export already listed is skipped WITHOUT recomputation -- this is
    what makes resuming after a crash at export 60/89 cheap rather than just
    non-duplicating: the 356,000 analyzer runs already done are not redone.
  - Each export's DB write is delete_export_rows + insert_results inside one
    commit, so a crash mid-export leaves either the previous complete state
    or nothing for that export under this run_id -- never a partial one a
    resume's skip logic could be fooled by. The one gap this leaves is a
    crash between that commit and the progress-file append: the next run
    would recompute that one export needlessly (safe -- delete-then-insert
    is idempotent -- just wasted CPU for at most one export).

registry_store is checked and printed at startup: without REGISTRY_DSN
exported, registry.lookup() and active_universe both fall back to the seed
CSV, and the resulting numbers are indistinguishable from registry-backed
ones (see registry.py's store_provenance docstring). This script does not
refuse to run CSV-backed -- some uses (a smoke test, --only against one
config) may want that -- but it prints the store loudly and records it on
backtest_run.registry_store either way, so nothing has to guess after the
fact which one produced a given run.
"""
import argparse
import csv
import os
import subprocess
import sys
import tempfile
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

DEVOPS_SCRIPTS_DIR = Path(__file__).resolve().parent
DEVOPS_ROOT = DEVOPS_SCRIPTS_DIR.parent
BACKTEST_ANALYZER_ROOT = DEVOPS_ROOT.parent / 'backtest-analyzer'
EMA_WAVE_DIR = BACKTEST_ANALYZER_ROOT / 'ema_wave'

# Bare-module imports throughout this project's ema_wave/ and devops/scripts/
# (see ema_wave/sweep.py's own docstring) -- both directories are added to
# sys.path and every cross-module import below is a plain `import x` /
# `from x import y`, never a package-qualified one. This is the "real load
# path" ema_wave/sweep.py's docstring refers to: sweep.py's own
# `from analyze import ...` only works if `analyze` (and, transitively,
# `windows`, `registry`, ...) are importable as bare top-level modules, which
# requires ema_wave/ itself -- not backtest-analyzer/ -- on sys.path.
for _p in (str(DEVOPS_SCRIPTS_DIR), str(EMA_WAVE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import registry_db  # noqa: E402
import replay_sweep  # noqa: E402
import results_db  # noqa: E402

import registry  # noqa: E402  -- backtest-analyzer/ema_wave/registry.py
from sweep import sweep_one  # noqa: E402  -- backtest-analyzer/ema_wave/sweep.py

CANDLES_DIRNAME = 'candles'
SIGNALS_FILENAME = 'signals.csv'


def data_source_for_venue(venue: str) -> str:
    """
    Re-exports registry.data_source_for_venue -- see its docstring for the
    rule ('proxy' for yahoo, 'venue' otherwise) and for why it lives there
    now (task-11-brief.md m-2). Kept as a name in THIS module, rather than
    every call site importing registry directly, only because
    load_series_registry below already calls it as a bare name and
    test_run_sweep.py already pins that contract; the classification itself
    is written in exactly one place, so this and ema_wave.sweep._row's
    'data_source' column can no longer independently drift apart.
    """
    return registry.data_source_for_venue(venue)


def load_series_registry(conn) -> dict:
    """
    {(symbol, interval): (tier, Listing)} for every active_universe row,
    resolved ONCE per run rather than once per (export, series) -- the latter
    would be 89 x 222 = 19,758 registry.lookup() calls, each opening and
    closing its own short-lived Postgres connection (registry_store.py's
    PostgresStore.rows() connects fresh every call, by design, so a live
    registry edit takes effect on the very next lookup -- fine for a few
    hundred calls, needlessly expensive and hard on the DB at nearly 20,000).

    tier genuinely varies by interval for one symbol (e.g. 1000BONKUSDT is
    Tier C at 1d, Tier A at 4h -- registry_publish.py's own docstring gives
    the canonical example, XYZ:GOLD). Listing does not (fee/funding/venue are
    properties of the listing, not the interval), but this cache is keyed by
    (symbol, interval) uniformly anyway for one simple shape rather than
    splitting tier and Listing into two differently-keyed caches.
    """
    with conn.cursor() as cur:
        cur.execute('SELECT storage_symbol, interval, tier, venue FROM active_universe')
        rows = cur.fetchall()

    info = {}
    for symbol, interval, tier, venue in rows:
        listing = registry.lookup(symbol, data_source_for_venue(venue))
        info[(symbol, interval)] = (tier, listing)
    return info


def discover_exports(exports_root: Path):
    """
    Every subdirectory of `exports_root` holding a signals.csv, EXCEPT
    candles/ itself (which holds per-series candle CSVs, not a signals
    export) -- sorted for a deterministic, resumable processing order.
    Returns (list_of_export_dirs, candles_dir).
    """
    candles_dir = exports_root / CANDLES_DIRNAME
    export_dirs = sorted(
        p for p in exports_root.iterdir()
        if p.is_dir() and p.name != CANDLES_DIRNAME and (p / SIGNALS_FILENAME).exists()
    )
    return export_dirs, candles_dir


def filename_safe_symbol(symbol: str) -> str:
    """
    Some storage_symbols carry a colon -- XYZ:AAPL, XYZ:GOLD, XYZ:XYZ100, 19 of
    the 222 series in the live registry -- valid in the `symbol` CSV column and
    in active_universe.storage_symbol verbatim, but not in the exported candle
    FILENAMES: /tmp/p7-exports/candles/ carries XYZ_AAPL_1d.csv, not
    XYZ:AAPL_1d.csv (verified against the real Phase 7 export -- the engine
    sweep's own export step already applies this substitution when naming
    files, though not when writing the symbol column's data). This mirrors
    that convention for candle-path lookups and for this module's own
    per-series signal temp files, so a series' (symbol, interval) key -- used
    for the registry cache, for DB rows, everywhere except an actual path on
    disk -- always keeps the real, unmodified symbol.
    """
    return symbol.replace(':', '_')


def split_signals_by_series(signals_csv_path, out_dir: Path) -> dict:
    """
    Groups one export's merged signals.csv by its own symbol/interval columns,
    writing one per-series CSV into `out_dir` per group -- ema_wave.sweep.
    sweep_one (via analyze.load_signals) takes a per-series file PATH, not
    rows in memory, so this is what turns one 222-series export into 222
    sweep_one calls. The full original header (symbol, interval, plus the ten
    analyzer columns) is preserved in each per-series file; load_signals reads
    by column name via csv.DictReader, so the two extra columns are simply
    ignored downstream rather than needing to be stripped here.

    Returns {(symbol, interval): path_str}, keyed by the real (unmodified)
    symbol -- see filename_safe_symbol for why the FILE on disk may differ.
    """
    with open(signals_csv_path, newline='') as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames
        by_series = defaultdict(list)
        for row in reader:
            by_series[(row['symbol'], row['interval'])].append(row)

    paths = {}
    for (symbol, interval), rows in by_series.items():
        out_path = out_dir / f'{filename_safe_symbol(symbol)}_{interval}.csv'
        with open(out_path, 'w', newline='') as out:
            writer = csv.DictWriter(out, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
        paths[(symbol, interval)] = str(out_path)
    return paths


def stamp_export_fields(rows, run_id, filter_mode, filter_threshold, entry_toggles):
    """
    Adds the four columns constant for a whole export (run_id and the three
    parsed out of the config key) onto every row sweep_one returned. sweep_one
    does not set these itself -- see its own docstring for why (it would mean
    parsing the same config key 222 times for no benefit). Mutates and returns
    `rows`; each dict came fresh out of sweep_one/_row for this call, so
    nothing else holds a reference to alias.
    """
    for r in rows:
        r['run_id'] = run_id
        r['filter_mode'] = filter_mode
        r['filter_threshold'] = filter_threshold
        r['entry_toggles'] = entry_toggles
    return rows


def process_export(conn, run_id, export_dir: Path, candles_dir: Path,
                   series_registry: dict, split_date: datetime) -> int:
    """
    One export directory -> every backtest_result row for its 222 series,
    written as one delete-then-insert transaction. Returns the row count
    inserted (0 if the export legitimately yields none, which should not
    happen against real data but is not this function's job to rule out).

    Raises RuntimeError if a series present in the export's signals.csv has
    no active_universe entry -- registry and export out of sync is exactly
    the kind of silent-default situation this project's guards elsewhere
    (UnknownListing, EmptyActiveUniverse) exist to refuse rather than paper
    over with a guessed tier.
    """
    config_key = export_dir.name
    filter_mode, filter_threshold, entry_toggles = replay_sweep.parse_config_key(config_key)
    signals_csv = export_dir / SIGNALS_FILENAME

    with tempfile.TemporaryDirectory(prefix=f'p7-sweep-{config_key}-') as tmp_dir:
        series_paths = split_signals_by_series(signals_csv, Path(tmp_dir))

        all_rows = []
        for (symbol, interval), signals_path in series_paths.items():
            resolved = series_registry.get((symbol, interval))
            if resolved is None:
                raise RuntimeError(
                    f'{config_key}: {symbol}/{interval} has signals but no active_universe '
                    f'row -- registry and export are out of sync.'
                )
            tier, listing = resolved
            candles_path = candles_dir / f'{filename_safe_symbol(symbol)}_{interval}.csv'
            rows = sweep_one(signals_path, str(candles_path), symbol, interval,
                             listing, split_date, tier)
            all_rows.extend(rows)

        stamp_export_fields(all_rows, run_id, filter_mode, filter_threshold, entry_toggles)
        results_db.delete_export_rows(conn, run_id, filter_mode, filter_threshold, entry_toggles)
        n = results_db.insert_results(conn, run_id, all_rows)
        conn.commit()
    return n


def load_progress(path: Path) -> set:
    if not path.exists():
        return set()
    return {line.strip() for line in path.read_text().splitlines() if line.strip()}


def mark_done(path: Path, config_key: str) -> None:
    """Appends and fsyncs immediately -- the progress file must survive a
    crash the instant after this call returns, since it is what a resume
    trusts to skip recomputing an already-committed export."""
    with open(path, 'a') as f:
        f.write(config_key + '\n')
        f.flush()
        os.fsync(f.fileno())


def parse_split_date(value: str) -> datetime:
    """
    YYYY-MM-DD -> a naive datetime at midnight -- the same shape
    analyze.parse_time produces for every real trade/signal/candle timestamp
    (task 11's override #4). windows.split_trades compares `t['time'] >=
    split_date` directly; handing it a string instead of a datetime raises
    TypeError deep inside window_stats, not here, so this parse happens once,
    at the CLI boundary, before split_date reaches anything else.
    """
    return datetime.strptime(value, '%Y-%m-%d')


def git_sha(repo_dir: Path):
    """Short HEAD sha for `repo_dir`, or None if it can't be resolved (not a
    git repo, git not on PATH, etc.) -- provenance is best-effort, never worth
    failing the whole run over."""
    try:
        result = subprocess.run(['git', 'rev-parse', '--short', 'HEAD'], cwd=str(repo_dir),
                                capture_output=True, text=True, check=True)
        return result.stdout.strip()
    except Exception:
        return None


def is_dirty(repo_dir: Path) -> bool:
    """
    True if `repo_dir` has uncommitted changes -- `git status --porcelain`
    non-empty. Tracked, staged, AND untracked changes all count: any of them
    means the code that actually ran is not exactly what git_sha(repo_dir)
    names. False, never a guess, if the check itself can't run (not a git
    repo, git not on PATH, etc.) -- mirrors git_sha's own best-effort stance
    (task-11-brief.md m-3): provenance is best-effort, never worth failing
    the whole run over.
    """
    try:
        result = subprocess.run(['git', 'status', '--porcelain'], cwd=str(repo_dir),
                                capture_output=True, text=True, check=True)
        return bool(result.stdout.strip())
    except Exception:
        return False


def build_git_sha() -> str:
    """Combines both repos' HEAD shas into one descriptive string --
    backtest_run.git_sha is a single free-text column, and Phase 7's numbers
    depend on code in BOTH repos (the analyzer logic in backtest-analyzer,
    the orchestration/DB layer here), so recording only one would leave the
    other's version to guesswork.

    Each sha carries a '-dirty' suffix when that repo has uncommitted changes
    (is_dirty) -- task-11-brief.md m-3: before this, a run against
    uncommitted code recorded a git_sha indistinguishable from a run against
    the commit it names, so backtest_run had no way to flag it. git_sha()
    itself is left alone (still a plain short hex sha -- its own tests, and
    any other caller, depend on that shape); dirtiness is folded in only
    here, at the one call site that builds the free-text provenance column.
    """
    a = git_sha(BACKTEST_ANALYZER_ROOT) or 'unknown'
    if is_dirty(BACKTEST_ANALYZER_ROOT):
        a += '-dirty'
    d = git_sha(DEVOPS_ROOT) or 'unknown'
    if is_dirty(DEVOPS_ROOT):
        d += '-dirty'
    return f'analyzer={a} devops={d}'


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--exports', required=True,
                        help='Directory holding the config-key export dirs plus candles/')
    parser.add_argument('--split-date', required=True,
                        help='YYYY-MM-DD. Parsed to a naive datetime here -- trade `time` '
                             'values are naive datetimes (analyze.parse_time), and comparing '
                             'one to a string raises TypeError deep inside window_stats.')
    parser.add_argument('--run-uid', required=True,
                        help='backtest_run.run_uid. Reusing the same value resumes that run '
                             '(open_run is idempotent by run_uid) rather than starting a new one.')
    parser.add_argument('--progress-file', default=None,
                        help='Defaults to <exports>/.sweep-progress-<run-uid>.txt')
    parser.add_argument('--only', action='append', default=None, metavar='CONFIG_KEY',
                        help='Restrict to this config key (repeatable). For timing/smoke runs; '
                             'never marks the run finished (see main()).')
    parser.add_argument('--dsn', default=None, help='Defaults to REGISTRY_DSN')
    return parser.parse_args(argv)


def check_run_complete(expected_keys, actual_keys) -> None:
    """
    Raises RuntimeError, loudly, unless `actual_keys` (results_db.
    distinct_export_keys' return for this run) exactly matches
    `expected_keys` (parse_config_key applied to every export
    discover_exports found on disk). A no-op when they match -- the caller
    then proceeds to close_run.

    task-11-brief.md IMPORTANT: close_run used to fire whenever main()'s loop
    exited without --only, regardless of how many exports were actually
    discovered or how many rows actually landed. The progress file
    (mark_done/load_progress) is a SECOND source of truth, decoupled from the
    DB, that only proves an export's commit was attempted and its fsync
    returned -- never that backtest_result agrees. A run could be stamped
    finished while silently missing an export (a crash between commit and
    mark_done, a bug that raised partway through one export's processing, a
    stray manual DELETE). This makes the DB -- queried fresh by the caller via
    distinct_export_keys, never trusted from a file -- the one thing that may
    decide whether the run gets closed, at the cost of one query.

    Symmetric, not one-directional: `missing` (expected but absent from the
    DB -- the failure mode above) is checked, but so is `unexpected`
    (present in the DB under this run_id but not among the exports just
    discovered -- e.g. a stale row left by a since-renamed or since-removed
    config key). A run carrying rows discover_exports can no longer account
    for is just as much "not what was verified complete" as a missing one.
    """
    if actual_keys == expected_keys:
        return
    missing = expected_keys - actual_keys
    unexpected = actual_keys - expected_keys
    raise RuntimeError(
        'refusing to close the run: backtest_result does not match the '
        f'{len(expected_keys)} discovered exports -- missing={sorted(missing)!r} '
        f'unexpected={sorted(unexpected)!r}. The DB is the source of truth for '
        'completeness; investigate the gap and re-run before closing.'
    )


def main(argv=None) -> int:
    args = parse_args(argv)
    exports_root = Path(args.exports).resolve()
    split_date = parse_split_date(args.split_date)
    progress_path = (Path(args.progress_file) if args.progress_file
                     else exports_root / f'.sweep-progress-{args.run_uid}.txt')

    provenance = registry.store_provenance()
    print(f'registry_store = {provenance["store"]!r} '
          f'(universe_version_id={provenance["universe_version_id"]})', file=sys.stderr)
    if provenance['store'] != 'postgres':
        print('WARNING: not registry-backed -- REGISTRY_DSN is unset or TRADING_REGISTRY_CSV '
              'forces the seed CSV. These results will be indistinguishable from '
              'registry-backed ones once written. Export REGISTRY_DSN and re-run if that '
              "wasn't intended.", file=sys.stderr)

    conn = registry_db.connect(args.dsn)
    try:
        run_id = results_db.open_run(
            conn, args.run_uid, registry_store=provenance['store'],
            split_date=split_date.date(), git_sha=build_git_sha(),
            universe_version_id=provenance['universe_version_id'],
        )
        print(f'run_id = {run_id}', file=sys.stderr)

        series_registry = load_series_registry(conn)
        print(f'{len(series_registry)} series resolved from active_universe', file=sys.stderr)

        export_dirs, candles_dir = discover_exports(exports_root)
        if args.only:
            wanted = set(args.only)
            export_dirs = [d for d in export_dirs if d.name in wanted]
            missing = wanted - {d.name for d in export_dirs}
            if missing:
                raise RuntimeError(f'--only named config key(s) not found under {exports_root}: '
                                   f'{sorted(missing)}')

        done = load_progress(progress_path)
        total_rows = 0
        for i, export_dir in enumerate(export_dirs, 1):
            config_key = export_dir.name
            if config_key in done:
                print(f'[{i}/{len(export_dirs)}] {config_key}: already done, skipping',
                      file=sys.stderr)
                continue
            t0 = time.monotonic()
            n = process_export(conn, run_id, export_dir, candles_dir, series_registry,
                               split_date)
            elapsed = time.monotonic() - t0
            total_rows += n
            print(f'[{i}/{len(export_dirs)}] {config_key}: {n} rows in {elapsed:.1f}s',
                  file=sys.stderr)
            mark_done(progress_path, config_key)

        if not args.only:
            # An --only-restricted invocation is explicitly partial (a timing
            # or smoke run over a subset) and must never mark the run as
            # finished -- only a pass over the full discovered export set does.
            # Before stamping finished_at, verify against the DB itself
            # (never the progress file) that every discovered export actually
            # landed rows under this run -- see check_run_complete.
            expected_keys = {replay_sweep.parse_config_key(d.name) for d in export_dirs}
            actual_keys = results_db.distinct_export_keys(conn, run_id)
            check_run_complete(expected_keys, actual_keys)
            results_db.close_run(conn, run_id)
            print('run marked finished', file=sys.stderr)

        print(f'DONE: {total_rows} rows written this invocation (run_id={run_id})',
              file=sys.stderr)
    finally:
        conn.close()
    return 0


if __name__ == '__main__':
    sys.exit(main())
