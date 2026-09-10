"""
Shared Postgres access for the Phase 7 sweep's results tables
(docker/init-scripts/007-backtest-results.sql: backtest_run, backtest_result).
Stdlib + psycopg2 only, mirroring registry_db.py's house style: no default
DSN (the caller resolves REGISTRY_DSN/REGISTRY_ADMIN_DSN itself and passes an
open connection in -- see registry_db.connect()), and every function here
leaves transaction control to the caller, with one documented exception
(open_run commits immediately; see its docstring for why).

run_sweep.py is the only caller. Its resumability strategy, in full:
  - open_run is idempotent by run_uid (a resume lands on the same run_id).
  - Each of the 89 exports is processed as delete_export_rows(...) then
    insert_results(...) inside ONE transaction (run_sweep.py's own commit
    call, after both), so an export's rows are always either fully absent or
    fully present under a given run_id -- never partial. Re-processing an
    export (crash-interrupted or deliberately re-run) is always safe: delete
    whatever is there for that export's key, then insert the freshly computed
    rows. insert_results itself never upserts or skips a duplicate; it is a
    dumb batch insert that raises UniqueViolation on collision by design (see
    its own docstring), so callers that need idempotency get it from
    delete-then-insert, not from insert_results silently tolerating repeats.
"""
import math

import psycopg2.extras

_RESULT_COLUMNS = (
    'run_id', 'symbol', 'interval', 'variant', 'stop_strategy', 'filter_mode',
    'filter_threshold', 'entry_toggles', 'eval_window', 'signal_type', 'tier',
    'data_source', 'may_gate_capital', 'capital_eligible', 'filter_fidelity',
    'costs_modelled', 'signals', 'metrics',
)

_INSERT_SQL = f"INSERT INTO backtest_result ({', '.join(_RESULT_COLUMNS)}) VALUES %s"


def _json_safe(value):
    """
    Recursively replaces non-finite floats (inf, -inf, nan) with None; every
    other value passes through unchanged.

    analyze.compute_stats legitimately returns profit_factor=float('inf')
    whenever a slice has zero losing trades (gross_loss == 0) -- a correct
    analyzer answer, not a bug. The problem is purely at the JSON boundary:
    json.dumps (what psycopg2.extras.Json uses) happily emits the bare token
    `Infinity` -- valid Python/JavaScript, NOT valid JSON per RFC 8259 -- and
    Postgres's jsonb input parser rejects it outright
    (InvalidTextRepresentation: Token "Infinity" is invalid). This is not a
    hypothetical: it is what the very first real config in the Phase 7 sweep
    (ADX-25p0__ERV) hit on its first insert.

    None, not a text-token sentinel ('Infinity' / '-Infinity' / 'NaN') --
    this module's own first fix at this function, corrected here
    (task-11-brief.md CRITICAL). A string-typed profit_factor round-trips
    out of Postgres as the Python str 'Infinity', and
    ema_wave.selection._survives_guards' `math.isfinite(pf)` raises
    TypeError on a str -- it was written expecting a float or None, never a
    string, because nothing upstream of it was supposed to produce one. The
    ~1M rows this sweep produces were not readable by that consumer already
    in the tree: in one V1-SL/ATR_OFFSET slice alone, 3,345 of 67,407 rows
    (4.7%) carried the string.

    None is also the RIGHT answer, not just the safe one: report_json.py's
    _sanitize -- this project's OTHER JSON-boundary sanitizer, applied to the
    same compute_stats output on its way into a report instead of a row --
    already maps non-finite floats to None, and its own docstring records why
    that choice was made deliberately (task-5-6-findings-r1.md I2):
    allow_nan=False would turn a legitimate no-losing-trades variant into a
    hard write failure "instead of the honest 'undefined profit factor' that
    null is." This function now matches that convention rather than
    inventing a second, incompatible one. selection._survives_guards' own
    `pf is None` branch exists precisely to consume it: metrics.profit_factor
    = null reads as "undefined", which is exactly what an all-winners slice's
    profit factor is.

    This is a different null than metrics = null (the whole JSONB document,
    already this schema's convention for "zero trades in this window" -- see
    insert_results' own docstring): a caller excludes that case first, before
    ever indexing into metrics (selection.py's own `metrics is None` guard
    runs before its `total`/`profit_factor` guards), so the two nulls are
    never conflated by anything that reads this column. No information is
    lost by mapping to None either -- the rows this replaces are exactly the
    gross_loss == 0 rows (verified 3,345 of 3,345 in that same slice), and
    gross_loss is stored, as a real finite number, right alongside
    profit_factor in the same metrics object -- "infinitely good" stays
    recoverable from there for any caller that needs it.
    """
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        return value
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_json_safe(v) for v in value]
    return value


def open_run(conn, run_uid, registry_store, split_date, git_sha, universe_version_id) -> int:
    """
    Returns backtest_run.id for `run_uid`, creating the row on first call.

    Idempotent by run_uid -- the resumability hinge (see module docstring): a
    second call with the same run_uid returns the SAME id without touching
    registry_store/split_date/git_sha/universe_version_id again, even if the
    caller passes different values the second time. That is deliberate: these
    columns describe how the run STARTED, and re-stating them on every resume
    (potentially with a different git_sha, if code changed between attempts)
    would silently rewrite the provenance of rows already inserted under the
    original id. A run that must change identity needs a new --run-uid.

    Commits immediately, unlike every other function in this module: a crash
    before this commits must not leave a run row a later resume attempt could
    find, because run_sweep.py's resumability depends on the run's identity
    outliving any one process, while the per-export RESULT rows are what's
    cheap to lose and redo (delete_export_rows makes redoing them safe). The
    run row itself is never touched by delete_export_rows, so it has to be
    right -- durably -- the moment it exists at all.
    """
    with conn.cursor() as cur:
        cur.execute('SELECT id FROM backtest_run WHERE run_uid = %s', (run_uid,))
        existing = cur.fetchone()
        if existing is not None:
            run_id = existing[0]
        else:
            cur.execute(
                'INSERT INTO backtest_run '
                '(run_uid, registry_store, split_date, git_sha, universe_version_id) '
                'VALUES (%s, %s, %s, %s, %s) RETURNING id',
                (run_uid, registry_store, split_date, git_sha, universe_version_id),
            )
            run_id = cur.fetchone()[0]
    conn.commit()
    return run_id


def close_run(conn, run_id) -> None:
    """
    Stamps finished_at = now(). Not in the brief's own two-function interface
    list, but a small, obviously-scoped addition: without it, a run that
    finished cleanly and one still in progress (or one that died) are
    indistinguishable from backtest_run alone. Commits immediately, matching
    open_run -- this is the other endpoint of the same run-identity record.
    """
    with conn.cursor() as cur:
        cur.execute('UPDATE backtest_run SET finished_at = now() WHERE id = %s', (run_id,))
    conn.commit()


def distinct_export_keys(conn, run_id) -> set:
    """
    The set of (filter_mode, filter_threshold, entry_toggles) tuples actually
    present in backtest_result for `run_id` -- the DB's own ground truth for
    which exports landed rows under this run (task-11-brief.md IMPORTANT).

    run_sweep.py's progress file (mark_done/load_progress) is a SECOND source
    of truth, decoupled from the DB: it only proves an export's commit was
    attempted and its fsync returned, never that backtest_result agrees. A
    crash between that commit and the progress-file append, a bug that raised
    partway through one export, or a stray manual edit could each leave the
    two disagreeing while the progress file alone still looks complete.
    run_sweep.py's main() calls this fresh (never trusts a cached value) and
    compares it against every export discover_exports found on disk
    (parse_config_key applied to each) before calling close_run -- see
    check_run_complete there. Every tuple here matches parse_config_key's
    return shape and order (mode, threshold, toggles) exactly, so the two
    sets are directly comparable with no reshaping at either call site.
    """
    with conn.cursor() as cur:
        cur.execute(
            'SELECT DISTINCT filter_mode, filter_threshold, entry_toggles '
            'FROM backtest_result WHERE run_id = %s',
            (run_id,),
        )
        return set(cur.fetchall())


def insert_results(conn, run_id, rows, page_size=1000) -> int:
    """
    Batches `rows` into backtest_result via one execute_values call. Each row
    is a dict shaped like ema_wave.sweep.sweep_one's return value, plus
    run_id/filter_mode/filter_threshold/entry_toggles -- the four columns
    constant for a whole export, which sweep_one does not set (see its own
    docstring) and which the caller (run_sweep.py) stamps onto every row
    before calling this. `run_id` here is the source of truth for the
    inserted rows' run_id column -- if a row dict already carries a 'run_id'
    key it is overwritten, not trusted, so a caller can stamp everything else
    onto sweep_one's rows in one dict-merge without having to special-case
    run_id.

    Does not commit -- the caller controls the transaction (run_sweep.py
    wraps delete_export_rows + insert_results for one export in a single
    commit; see module docstring). Returns len(rows) (0 for an empty list,
    which is a no-op: execute_values on an empty argslist would build a
    syntactically invalid "VALUES " with nothing after it).

    Raises psycopg2.errors.UniqueViolation, uncaught, on any row colliding
    with backtest_result_cell_uq. This function never upserts or skips a
    duplicate silently -- see the module docstring for where idempotency
    actually lives.

    metrics is run through _json_safe (non-finite floats -> None, matching
    report_json._sanitize's convention; see that function's docstring for why
    compute_stats' profit_factor=inf is real, correct output that needs this)
    and then wrapped in psycopg2.extras.Json(...) for every row, including
    when it is None:
    Json(None) encodes to the SQL string literal 'null', which Postgres casts
    to the JSONB scalar `null` -- a real, non-NULL jsonb value, not a SQL
    NULL. That is what lets a window with zero trades (compute_stats' "no
    data" None, passed through by sweep_one) satisfy metrics's NOT NULL
    constraint while still recording "no data" rather than a fabricated
    zero-shaped dict.

    page_size defaults to 1000, not to execute_values' own default of 100:
    at ~12,000 rows per export (89 exports averaging roughly 1.08M aggregate
    rows total, per the design doc), 100-row pages would mean well over 100
    round trips per export for no benefit -- Postgres has no practical
    difficulty with a several-thousand-row single INSERT statement, and one
    execute() call per page is exactly the round-trip cost this batches away
    (see execute_values' own implementation: one cur.execute() per page).
    """
    if not rows:
        return 0
    values = [
        tuple(psycopg2.extras.Json(_json_safe(row['metrics'])) if col == 'metrics'
              else (run_id if col == 'run_id' else row[col])
              for col in _RESULT_COLUMNS)
        for row in rows
    ]
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, _INSERT_SQL, values, page_size=page_size)
    return len(rows)


def delete_export_rows(conn, run_id, filter_mode, filter_threshold, entry_toggles) -> int:
    """
    Deletes every backtest_result row for one export (one filter_mode /
    filter_threshold / entry_toggles combination) under `run_id`, across every
    series / variant / stop strategy / window / signal_type -- i.e. every row
    a single sweep_one-driven pass over that export could have written.
    Returns the number of rows deleted (0 if the export was never
    attempted -- not an error, just nothing to remove).

    This is the resumability primitive: reprocessing an export -- whether it
    was never attempted, died halfway through, or is a deliberate manual
    redo -- is always delete-then-reinsert (run_sweep.py calls this, then
    insert_results, then commits both together), never an in-place upsert or
    a per-row existence check. That keeps a resumed export idempotent
    regardless of how far a previous attempt got, at the cost of redoing that
    one export's computation. In practice run_sweep.py's progress file
    already skips this call entirely for an export it recorded as committed;
    this function is the safety net for the narrow window between a commit
    and that record being written, and for an intentional manual re-run.

    filter_threshold is matched with IS NOT DISTINCT FROM, not =: SQL NULL =
    NULL evaluates to NULL (never true), so an ordinary equality would match
    (and delete) zero rows for the NONE and ATR filters, which store NULL
    there -- exactly the two filters where a naive query would silently leak
    a stale attempt's rows on every resume.
    """
    with conn.cursor() as cur:
        cur.execute(
            'DELETE FROM backtest_result '
            'WHERE run_id = %s AND filter_mode = %s '
            'AND filter_threshold IS NOT DISTINCT FROM %s '
            'AND entry_toggles = %s',
            (run_id, filter_mode, filter_threshold, entry_toggles),
        )
        return cur.rowcount
