#!/usr/bin/env python3
"""
Phase 7 selection CLI (task 12b): turns one sweep's backtest_result rows into
instrument_best_config, at six granularities.

selection.py (backtest-analyzer/ema_wave/selection.py) owns every guard and the
ranking itself -- see its own module docstring for the GUARDS and POOLING ACROSS
SERIES sections. This module's job is narrower: feed it the right rows, then turn
its answer (plus SHIPPED_CONFIG for L0, which selection.py never selects) into
stored evidence -- train figures, a test-window lookup, the train/test gap, and
the overrides_verified gate -- without re-deciding anything selection.py already
decided.

To keep that boundary real rather than aspirational, every guard/pooling/scope
question this module answers reuses selection's own functions VERBATIM
(selection._survives_guards, selection._pool, selection._scope_key,
selection._CONFIG_FIELDS) rather than re-expressing the same rule a second time.
This mirrors an existing precedent in this codebase: scripts/tests/test_results_db.py
already calls selection._survives_guards directly across this same repo boundary.
The one thing selection.select_best alone can do -- and the one thing this module
never tries to replicate -- is decide WHICH config wins a scope; everything else
(which rows fed that answer, what they scored out of sample, whether the answer
clears the publish gate) is evidence-gathering about an already-made decision.

PIPELINE
--------
1. load_rows: one query joins backtest_result to active_universe (for family/
   cluster_id) and pulls every aggregate (signal_type IS NULL) train+test row for
   the run. This is the ONLY row set built; both selection and the test-window
   lookup read from it, so there is no second query that could disagree with the
   first about what the run contains.
2. select_best(train-only rows, level) decides the winner at L1-L5; SHIPPED_CONFIG
   is used as-is for L0 (never selected -- see selection.py's own module docstring).
3. evidence_for reconstructs, for each (level, scope, winning config): the exact
   row group that fed the winning training figure (contributors_for, via
   selection._survives_guards + selection._scope_key + selection._CONFIG_FIELDS),
   the SAME series' test-window counterparts (matched_test_rows, an identity
   lookup -- never a guard, since selection._survives_guards' first check
   (eval_window == 'train') would reject every test row outright, by design: test
   data is never filtered by a selection guard, only matched by identity to a
   config that was already chosen on train alone), and pools each side with
   selection._pool -- the same ratio-of-summed-gross-dollars rule select_best
   itself ranks by, not an average of per-series ratios (see selection.py's
   POOLING ACROSS SERIES section for why that distinction matters).
4. overrides_verified is set true only where test_profit_factor >= TEST_PF_GATE
   AND independent_trades >= MIN_TEST_TRADES; never true by default (the schema's
   own default is false -- see docker/init-scripts/007-backtest-results.sql).
5. persist deletes this run's existing instrument_best_config rows and re-inserts
   the freshly computed ones, in ONE transaction -- exactly run_sweep.py's
   delete-then-insert-per-commit idempotency pattern (see results_db.py's module
   docstring), so re-running for the same --run-uid is always safe. With
   --dry-run this step is replaced by a printed diff against the stored rows.

WHY test rows are matched by identity, never by a guard
---------------------------------------------------------
selection._survives_guards' first line is `if row['eval_window'] != 'train': return
False` -- calling it on a test row always returns False, by design (guard 1 is
exactly the line that makes the holdout mean anything; see selection.py's module
docstring). So contributors_for (which reuses that guard) can only ever identify
TRAIN contributors; the matching test-window rows are found by matching the same
(symbol, interval) + 5-field config identity via test_rows_index/matched_test_rows,
never by asking whether a test row would itself "survive" a guard built for
training data. This keeps "which series' evidence counts" identical between the
train and test sides for a given winner -- the same book, both windows -- rather
than letting the test side draw from a broader or narrower population than the one
that actually produced the winning training figure.

WHY return_pct is pooled by a plain mean, unlike profit_factor
------------------------------------------------------------------
profit_factor's numerator (gross_profit) and denominator (gross_loss) both vary in
dollar scale across series, which is exactly why averaging per-series ratios is
wrong (see selection.py's POOLING ACROSS SERIES section) and why pooling sums them
first. return_pct is different: analyze.compute_stats defines it as
`(final_equity - INITIAL_DEPOSIT) / INITIAL_DEPOSIT * 100` for every series, off
the SAME fixed INITIAL_DEPOSIT constant (analyze.py) -- so a plain mean of
return_pct across a group of series is already mathematically identical to
pooling each series' total_pnl over the group's combined (count * INITIAL_DEPOSIT)
capital base; there is no separate "naive mean" failure mode to avoid here, and no
need to import INITIAL_DEPOSIT or read total_pnl to get the pooled figure. This
equivalence relies on every series' backtest sharing one fixed initial deposit,
which is this codebase's actual, current convention (analyze.py, single module
constant) -- not a portfolio capital-allocation claim (an operator would not
actually deploy count * INITIAL_DEPOSIT of real capital across every contributing
series at once).
"""
import argparse
import math
import statistics
import sys
from pathlib import Path

import psycopg2.extras

DEVOPS_SCRIPTS_DIR = Path(__file__).resolve().parent
DEVOPS_ROOT = DEVOPS_SCRIPTS_DIR.parent
BACKTEST_ANALYZER_ROOT = DEVOPS_ROOT.parent / 'backtest-analyzer'
EMA_WAVE_DIR = BACKTEST_ANALYZER_ROOT / 'ema_wave'

# Bare-module cross-repo imports, matching run_sweep.py's own sys.path setup
# exactly (see its module docstring for why: ema_wave/selection.py's own imports,
# if it had any, would need to resolve the same way).
for _p in (str(DEVOPS_SCRIPTS_DIR), str(EMA_WAVE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import registry_db  # noqa: E402
import selection  # noqa: E402  -- backtest-analyzer/ema_wave/selection.py

# Mirrors selection.select_best's own min_trades default. Kept as a separate
# constant (rather than left implicit) because this module calls
# selection._survives_guards directly -- unlike select_best, it has no default of
# its own to fall back on, so the value has to live somewhere on this side of the
# boundary. If selection.select_best's default ever changes, this must change with
# it; test_evidence_for_no_test_data_leaves_test_figures_null_and_gate_closed and
# the rest of tests/test_run_selection.py's contributors_for coverage would start
# failing long before that drift reached production.
MIN_TRADES = 20

# The publish gate (spec, task 12b): overrides_verified needs the TEST-window pooled
# profit factor to clear this AND MIN_TEST_TRADES independent test trades. Never
# applied to train figures -- a config's own training score never gates its own
# publication, only its out-of-sample score does.
TEST_PF_GATE = 1.5
MIN_TEST_TRADES = 20

CONCENTRATION_SIDES = ('train', 'test')
CONCENTRATION_FIELDS = ('top_series', 'top_series_share', 'ex_top_profit_factor')
CONCENTRATION_COLUMNS = tuple(f'{side}_{field}' for side in CONCENTRATION_SIDES
                              for field in CONCENTRATION_FIELDS)

SELECTED_LEVELS = ('L1', 'L2', 'L3', 'L4', 'L5')
ALL_LEVELS = ('L0',) + SELECTED_LEVELS


# ── loading ──────────────────────────────────────────────────────────────

def load_rows(conn, run_id):
    """
    Every aggregate (signal_type IS NULL) train+test backtest_result row for
    `run_id`, joined to active_universe for underlying (independent_trades) and
    family/cluster_id -- the two fields selection.select_best needs that
    backtest_result does not itself carry (see devops/scripts/run_sweep.py's load_series_registry for the same join key:
    active_universe.storage_symbol/interval to backtest_result.symbol/interval).

    signal_type IS NULL and eval_window IN ('train', 'test') are applied here, in
    SQL, as a pure data-volume reduction, not a guard: every row this excludes is
    one that NOTHING downstream ever reads -- selection._survives_guards' own
    guard 2 rejects every signal_type-attribution row unconditionally, and
    'full'-window rows are read by neither select_best (guard 1: eval_window==
    'train' only) nor the test-window lookup (matched by eval_window=='test'
    identity). capital_eligible and variant, by contrast, are NOT filtered here
    even though they are also guards select_best applies (guards 3 and 4) --
    those stay guards, decided once, inside selection.py; this query does not
    pre-decide them a second time.

    One query for the whole pipeline (not two, one per window): selection.py's
    winner and this module's test-window lookup both read from the SAME loaded
    row set, so there is no risk of the two seeing different snapshots of
    backtest_result, and 'never let a test-window row influence the choice' (the
    task's own words) is enforced by filtering to eval_window=='train' BEFORE
    ever calling select_best (see build_evidence_rows), not by trusting that
    select_best's own guard 1 will do it if test rows were handed in too.

    ORDER BY symbol, interval, stop_strategy, filter_mode, filter_threshold,
    entry_toggles -- without it, the row order this function returns is
    whatever Postgres' query planner happened to produce (physical row order,
    a parallel sequential scan, index order after a re-sweep re-populated the
    table) and is not guaranteed stable between two runs over the identical
    data. select_best's own tie-break cascade (selection.py) resolves an exact
    pooled-profit-factor tie deterministically regardless of input order, but
    a config's pooled profit_factor ITSELF is a sum of floats (_pool), and
    floating-point addition is not associative -- a different summation order
    can, in principle, differ in its last bit. Sorting here, once, pins that
    order so 'run this twice over the same backtest_result rows' is guaranteed
    byte-identical, not just usually identical.

    Raises RuntimeError if any matched-by-run_id row has no active_universe
    counterpart at its (symbol, interval) -- the same "registry and results are
    out of sync" hazard run_sweep.process_export already guards against for the
    write side; an INNER JOIN would otherwise silently drop such a row rather
    than surfacing the drift.
    """
    query = (
        'SELECT br.symbol, br.interval, br.variant, br.stop_strategy, br.filter_mode, '
        'br.filter_threshold, br.entry_toggles, br.eval_window, br.signal_type, '
        'br.capital_eligible, br.signals, br.metrics, au.family, au.cluster_id, au.underlying '
        'FROM backtest_result br '
        'JOIN active_universe au ON au.storage_symbol = br.symbol AND au.interval = br.interval '
        "WHERE br.run_id = %s AND br.signal_type IS NULL AND br.eval_window IN ('train', 'test') "
        'ORDER BY br.symbol, br.interval, br.stop_strategy, br.filter_mode, '
        'br.filter_threshold, br.entry_toggles'
    )
    with conn.cursor() as cur:
        cur.execute(query, (run_id,))
        columns = [d[0] for d in cur.description]
        rows = [dict(zip(columns, record)) for record in cur.fetchall()]

    with conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM backtest_result WHERE run_id = %s "
            "AND signal_type IS NULL AND eval_window IN ('train', 'test')",
            (run_id,))
        expected = cur.fetchone()[0]
    if len(rows) != expected:
        raise RuntimeError(
            f'{expected - len(rows)} backtest_result row(s) for run_id={run_id} have no '
            'matching active_universe (storage_symbol, interval) row -- registry and '
            'results are out of sync. Investigate before selecting from this run.'
        )
    return rows


def resolve_run_id(conn, run_uid):
    """backtest_run.id for `run_uid`, or a loud RuntimeError -- run_selection.py
    never creates a backtest_run (unlike results_db.open_run, which run_sweep.py
    uses to start one); selecting from a run that does not exist is a caller
    mistake worth surfacing immediately, not an empty result set."""
    with conn.cursor() as cur:
        cur.execute('SELECT id FROM backtest_run WHERE run_uid = %s', (run_uid,))
        row = cur.fetchone()
    if row is None:
        raise RuntimeError(f'no backtest_run with run_uid={run_uid!r}')
    return row[0]


# ── pure evidence-building logic ────────────────────────────────────────

def _config_identity(d):
    """The 5-field tuple identifying a configuration, in selection._CONFIG_FIELDS'
    own order -- reused directly so this can never silently drift from what
    selection.py itself treats as "the same configuration" (see selection.py's own
    _CONFIG_FIELDS docstring)."""
    return tuple(d[field] for field in selection._CONFIG_FIELDS)


def _scope_matches(row, level, scope_key):
    """Whether `row` belongs to the scope named by (level, scope_key).
    selection._scope_key is reused directly for L2-L5 -- never re-expressed --
    including for its L5 behaviour (an f-string, not a split, so a colon inside a
    real storage_symbol like XYZ:AAPL is handled correctly). L0 and L1 both use
    scope_key='*' (per the task spec), which always matches; L0 is handled here
    explicitly (short-circuited before ever calling selection._scope_key) because
    that function only recognises 'L1'..'L5' and raises KeyError on 'L0' via its
    _SCOPE_FIELD_BY_LEVEL lookup."""
    if level in ('L0', 'L1'):
        return True
    return selection._scope_key(row, level) == scope_key


def contributors_for(train_rows, level, scope_key, config):
    """
    The TRAIN rows that fed -- or, for L0's SHIPPED_CONFIG, would have fed --
    `config`'s pooled training figure at this (level, scope_key): guard survivors
    (selection._survives_guards, reused verbatim -- never reimplemented) narrowed
    to this scope and to this exact 5-field configuration identity.

    For a winner selection.select_best actually returned (L1-L5), this is
    PROVABLY the same row group selection._pool summed internally to produce that
    winner's own profit_factor/total_trades: select_best builds by_scope via
    _scope_key and by_config via _CONFIG_FIELDS from the same `survivors` list
    this function filters with the same _survives_guards call, on the same input
    rows (build_evidence_rows passes select_best and this function the identical
    train_rows list). tests/test_run_selection.py's
    test_pooled_pf_and_trades_matches_selection_pool_directly-adjacent coverage
    cross-checks this equivalence directly rather than assuming it.

    Used for three things downstream: train_signals (sum of raw `signals`,
    something select_best's pooled-scalar return never exposes),
    train_return_pct (see module docstring for why a plain mean over this exact
    group is the right pooled figure), and -- the reason this returns full row
    dicts rather than just a count -- identifying exactly which (symbol,
    interval) series' TEST-window rows are this winner's out-of-sample evidence.
    """
    identity = _config_identity(config)
    return [row for row in train_rows
            if selection._survives_guards(row, MIN_TRADES)
            and _scope_matches(row, level, scope_key)
            and _config_identity(row) == identity]


def pooled_pf_and_trades(rows_with_metrics):
    """
    (profit_factor, total_trades) for a group of rows that all have non-None
    metrics, pooled via selection._pool (reused directly -- the ratio of summed
    gross_profit to summed gross_loss, never an average of per-row ratios; see
    selection.py's POOLING ACROSS SERIES section).

    An empty group is "no data": (None, 0), distinct from a real-but-infinite pool
    (some rows, zero combined losses) which returns (None, total_trades) instead
    -- selection._pool itself returns float('inf') for a zero pooled gross_loss
    (mirroring guard 6's per-row isfinite check, applied again after pooling; see
    _pool's own docstring), and this function maps that non-finite result to None,
    the same convention used everywhere else at a JSON/SQL boundary in this
    codebase for an undefined ratio (results_db._json_safe, report_json._sanitize)
    -- required here specifically so overrides_verified's `test_pf >= TEST_PF_GATE`
    comparison cannot be accidentally satisfied by Python's own inf >= 1.5 rather
    than a real, gated number.
    """
    if not rows_with_metrics:
        return None, 0
    pf, trades = selection._pool(rows_with_metrics)
    return (pf if math.isfinite(pf) else None), trades


def pooled_return_pct(rows_with_metrics):
    """Mean of metrics['return_pct'] across the group -- see this module's
    docstring for why a plain mean is the correct pooled figure for return_pct
    specifically (not the naive-averaging trap profit_factor pooling avoids).
    None for an empty group (statistics.mean would raise)."""
    if not rows_with_metrics:
        return None
    return statistics.mean(row['metrics']['return_pct'] for row in rows_with_metrics)


def independent_trades(rows_with_metrics):
    """Per underlying, the largest trade count among its series, summed. Two
    listings (or two intervals) of one underlying see the same moves, so they do
    not add evidence."""
    largest = {}
    for row in rows_with_metrics:
        key = row['underlying']
        largest[key] = max(largest.get(key, 0), row['metrics']['total'])
    return sum(largest.values())


def _finite_or_none(value):
    return value if value is not None and math.isfinite(value) else None


def concentration_columns(side, rows_with_metrics):
    """The three {side}_* concentration columns, all None for an empty group
    (selection.pool_stats raises on one)."""
    if rows_with_metrics:
        stats = selection.pool_stats(rows_with_metrics)
        values = (stats['max_share_series'], stats['max_series_gross_profit_share'],
                  _finite_or_none(stats['ex_top_profit_factor']))
    else:
        values = (None, None, None)
    return {f'{side}_{field}': value for field, value in zip(CONCENTRATION_FIELDS, values)}


def test_rows_index(rows):
    """{(symbol, interval) + 5-field config identity: row} for every eval_window=='test'
    row in `rows`. An identity index, not a guard -- see this module's docstring
    for why test rows are matched, never guarded."""
    index = {}
    for row in rows:
        if row['eval_window'] != 'test':
            continue
        index[(row['symbol'], row['interval']) + _config_identity(row)] = row
    return index


def matched_test_rows(test_index, contributors, config):
    """Each contributor's own (symbol, interval) test-window counterpart for
    `config`, wherever one exists in `test_index`. A contributor with no matching
    test row is simply absent from the result -- not an error; a config can
    legitimately have zero signals for one series inside a shorter test window
    while still having traded enough on the longer train window to contribute
    there."""
    identity = _config_identity(config)
    matched = []
    for c in contributors:
        row = test_index.get((c['symbol'], c['interval']) + identity)
        if row is not None:
            matched.append(row)
    return matched


def evidence_for(level, scope_key, config, candidates_considered, train_rows, test_index):
    """
    One instrument_best_config row's worth of evidence for `config` at
    (level, scope_key): train figures (from contributors_for + pooled_pf_and_trades
    + pooled_return_pct), the matching test-window figures (matched_test_rows +
    the same pooling), train_test_gap (train_profit_factor - test_profit_factor;
    positive means training performance was not fully realised out of sample,
    matching the "fell to X out of sample" framing in the task's own controller-
    level example), and overrides_verified (test_profit_factor >= TEST_PF_GATE
    and independent_trades >= MIN_TEST_TRADES, never true by default). The
    concentration columns come from concentration_columns over the same rows.

    train_series_count/test_series_count: how many distinct symbol:interval
    series were actually pooled into train_profit_factor/test_profit_factor --
    the field that lets a reader see a winner's concentration (L0's 1.763 pools
    27 series; L1's 5.887 pools 9) without going back to backtest_result and
    reconstructing contributors_for's own grouping by hand. train_series_count
    is len(contributors) -- every contributor already cleared _survives_guards,
    which requires non-None, finite-PF metrics (see selection._survives_guards),
    so every contributor is real, poolable data, never a placeholder. This is
    the SAME count select_best itself computes as `series_count` for L1-L5
    winners (both count guard survivors matching one scope and one exact config
    identity out of the same train_rows -- see _assert_winner_matches_evidence,
    which checks the two never disagree); L0 has no select_best winner to check
    against, so this is L0's only source for the figure. test_series_count is
    len(matched_test_with_metrics) -- the subset of matched_test that actually
    has usable metrics, i.e. exactly the rows pooled_pf_and_trades pools for the
    test side; it can be less than train_series_count (a series can clear
    min_trades on the longer train window while having too few, or zero,
    signals in the shorter test window) but never more, since matched_test
    itself is built only from contributors' own (symbol, interval) pairs.

    `candidates_considered` is taken as given, not recomputed: for L1-L5 it is
    literally select_best's own returned field (len(scope_rows) -- every guard
    survivor in that scope, across every candidate configuration, independent of
    which one won); for L0, build_evidence_rows computes it the same way
    (guard survivors in scope '*') since select_best never runs for L0.

    symbol/interval are populated ONLY at level=='L5', and are read off the one
    contributing row itself -- never parsed out of scope_key (a naive
    scope_key.split(':') breaks on a storage_symbol that itself contains a colon,
    e.g. XYZ:AAPL; see selection.py's own L5 scope_key construction, an f-string,
    for the forward direction of the same fact). Raises RuntimeError if an L5
    scope somehow resolves to other than exactly one contributor -- real interval
    values never contain ':', so this cannot happen against real data, but a
    silent wrong-symbol write is exactly the kind of error this table cannot
    afford (see the task's own "this table decides which configuration goes live
    on real money").
    """
    contributors = contributors_for(train_rows, level, scope_key, config)

    symbol = interval = None
    if level == 'L5':
        if len(contributors) != 1:
            raise RuntimeError(
                f'L5 scope {scope_key!r} expected exactly 1 contributing series, '
                f'found {len(contributors)} -- refusing to guess symbol/interval.'
            )
        symbol = contributors[0]['symbol']
        interval = contributors[0]['interval']

    train_pf, train_trades = pooled_pf_and_trades(contributors)
    train_signals = sum(row['signals'] for row in contributors)
    train_return_pct = pooled_return_pct(contributors)
    train_series_count = len(contributors)

    matched_test = matched_test_rows(test_index, contributors, config)
    matched_test_with_metrics = [row for row in matched_test if row['metrics'] is not None]
    test_pf, test_trades = pooled_pf_and_trades(matched_test_with_metrics)
    test_signals = sum(row['signals'] for row in matched_test)
    test_return_pct = pooled_return_pct(matched_test_with_metrics)
    test_series_count = len(matched_test_with_metrics)

    gap = (train_pf - test_pf) if (train_pf is not None and test_pf is not None) else None
    overrides_verified = (test_pf is not None and test_pf >= TEST_PF_GATE
                          and independent_trades(matched_test_with_metrics) >= MIN_TEST_TRADES)

    return {
        'granularity_level': level,
        'scope_key': scope_key,
        'symbol': symbol,
        'interval': interval,
        'variant': config['variant'],
        'stop_strategy': config['stop_strategy'],
        'filter_mode': config['filter_mode'],
        'filter_threshold': config['filter_threshold'],
        'entry_toggles': config['entry_toggles'],
        'train_signals': train_signals,
        'train_trades': train_trades,
        'train_profit_factor': train_pf,
        'train_return_pct': train_return_pct,
        'train_series_count': train_series_count,
        'test_signals': test_signals,
        'test_trades': test_trades,
        'test_profit_factor': test_pf,
        'test_return_pct': test_return_pct,
        'test_series_count': test_series_count,
        'train_test_gap': gap,
        'candidates_considered': candidates_considered,
        'overrides_verified': overrides_verified,
        **concentration_columns('train', contributors),
        **concentration_columns('test', matched_test_with_metrics),
    }


def _assert_winner_matches_evidence(level, scope_key, winner, evidence_row):
    """
    The self-proof (Important 2): selection.select_best's own winner already
    carries profit_factor/total_trades/series_count -- the exact figures that
    won this scope. evidence_row recomputes the train side of the SAME three
    figures completely independently (contributors_for + pooled_pf_and_trades,
    reusing selection._survives_guards/_scope_key/_pool -- never select_best's
    own internals; see evidence_for's own docstring). If those two
    computations ever disagree, the published train_profit_factor/
    train_trades/train_series_count would not actually be the figures that won
    -- exactly how a MIN_TRADES drift between this module and selection.py's
    own default would surface (see MIN_TRADES above), and exactly the class of
    bug a docstring claim ("the published evidence is the same book that won")
    cannot catch but a runtime check, run on every winner on every run, does.

    Raises RuntimeError rather than using a bare `assert` -- `python -O`
    strips assert statements, which would silently turn this back into the
    same docstring-only claim it exists to replace.
    """
    mismatches = []
    if winner['profit_factor'] != evidence_row['train_profit_factor']:
        mismatches.append(f"profit_factor: select_best={winner['profit_factor']!r} "
                           f"vs evidence_for={evidence_row['train_profit_factor']!r}")
    if winner['total_trades'] != evidence_row['train_trades']:
        mismatches.append(f"total_trades: select_best={winner['total_trades']!r} "
                           f"vs evidence_for={evidence_row['train_trades']!r}")
    if winner['series_count'] != evidence_row['train_series_count']:
        mismatches.append(f"series_count: select_best={winner['series_count']!r} "
                           f"vs evidence_for={evidence_row['train_series_count']!r}")
    for winner_field, column in (('max_share_series', 'train_top_series'),
                                 ('max_series_gross_profit_share', 'train_top_series_share'),
                                 ('ex_top_profit_factor', 'train_ex_top_profit_factor')):
        expected = winner[winner_field]
        if winner_field == 'ex_top_profit_factor':
            expected = _finite_or_none(expected)
        if expected != evidence_row[column]:
            mismatches.append(f"{column}: select_best={expected!r} "
                              f"vs evidence_for={evidence_row[column]!r}")
    if mismatches:
        raise RuntimeError(
            f'{level} {scope_key!r}: select_best winner disagrees with its own independently '
            f'recomputed evidence -- the published figures would not be the book that won. '
            + '; '.join(mismatches)
        )


def build_evidence_rows(conn, run_id):
    """
    Every instrument_best_config row for `run_id`: L0 (selection.SHIPPED_CONFIG,
    never selected) plus L1-L5 (selection.select_best's own winners). Loads rows
    exactly once (load_rows) and filters to eval_window=='train' BEFORE ever
    calling select_best -- belt-and-suspenders on top of select_best's own guard
    1, so test-window rows are structurally absent from the selection call, not
    merely filtered out inside it (see load_rows' own docstring).

    select_best is called with MIN_TRADES passed explicitly (Important 1) --
    never relying on selection.select_best's own min_trades=20 default -- so
    the pool that chooses a winner and the pool contributors_for (via
    evidence_for) recomputes that winner's published evidence from can never
    silently drift onto two different min_trades thresholds even if
    selection.py's own default ever changes. Every L1-L5 winner is then
    cross-checked against its own recomputed evidence before being accepted
    (_assert_winner_matches_evidence, Important 2) -- turning "passing
    MIN_TRADES explicitly is enough" from an assumption back into a fact
    checked on every winner, on every run, including this one catching a
    reintroduced Important 1 automatically (a diverged min_trades pools a
    different set of contributors than the one that actually won, so
    profit_factor/total_trades/series_count would disagree).
    """
    rows = load_rows(conn, run_id)
    train_rows = [row for row in rows if row['eval_window'] == 'train']
    test_index = test_rows_index(rows)

    results = []

    l0_candidates = len([row for row in train_rows if selection._survives_guards(row, MIN_TRADES)])
    results.append(evidence_for('L0', '*', selection.SHIPPED_CONFIG, l0_candidates,
                                 train_rows, test_index))

    for level in SELECTED_LEVELS:
        winners = selection.select_best(train_rows, level, MIN_TRADES)
        for scope_key, winner in winners.items():
            evidence_row = evidence_for(level, scope_key, winner, winner['candidates_considered'],
                                         train_rows, test_index)
            _assert_winner_matches_evidence(level, scope_key, winner, evidence_row)
            results.append(evidence_row)

    return results


# ── persistence ──────────────────────────────────────────────────────────

_INSERT_COLUMNS = (
    'run_id', 'granularity_level', 'scope_key', 'symbol', 'interval',
    'variant', 'stop_strategy', 'filter_mode', 'filter_threshold', 'entry_toggles',
    'train_signals', 'train_trades', 'train_profit_factor', 'train_return_pct',
    'train_series_count',
    'test_signals', 'test_trades', 'test_profit_factor', 'test_return_pct',
    'test_series_count',
    'train_test_gap', 'candidates_considered', 'overrides_verified',
    *CONCENTRATION_COLUMNS,
)

_INSERT_SQL = f"INSERT INTO instrument_best_config ({', '.join(_INSERT_COLUMNS)}) VALUES %s"


def delete_run_rows(conn, run_id):
    """Deletes every instrument_best_config row for `run_id`. The resumability
    primitive for this table, mirroring results_db.delete_export_rows exactly
    (see its own docstring): re-running selection for a run is always
    delete-then-reinsert, never an in-place upsert or a per-scope existence
    check. Returns the number of rows deleted (0 on a first run)."""
    with conn.cursor() as cur:
        cur.execute('DELETE FROM instrument_best_config WHERE run_id = %s', (run_id,))
        return cur.rowcount


def insert_evidence_rows(conn, run_id, evidence_rows, page_size=1000):
    """Batches `evidence_rows` into instrument_best_config via one execute_values
    call, mirroring results_db.insert_results' own shape (page_size=1000 for the
    same reason: a handful of round trips beats one per row). `run_id` here is
    authoritative for every inserted row's run_id column, matching
    results_db.insert_results' own convention. Does not commit -- see persist."""
    if not evidence_rows:
        return 0
    values = [tuple(run_id if col == 'run_id' else row[col] for col in _INSERT_COLUMNS)
              for row in evidence_rows]
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, _INSERT_SQL, values, page_size=page_size)
    return len(evidence_rows)


def persist(conn, run_id, evidence_rows):
    """delete_run_rows then insert_evidence_rows, committed together as ONE
    transaction -- exactly run_sweep.process_export's delete-then-insert-then-
    commit pattern (see results_db.py's module docstring), so re-running
    run_selection.py for the same --run-uid is always safe: this run's rows are
    always either fully the previous attempt's or fully the new one, never a mix,
    and the UNIQUE(run_id, granularity_level, scope_key) index is never at risk
    of a collision from a stale row an aborted previous attempt left behind."""
    delete_run_rows(conn, run_id)
    n = insert_evidence_rows(conn, run_id, evidence_rows)
    conn.commit()
    return n


# ── dry run ──────────────────────────────────────────────────────────────

_DIFF_IGNORED = ('id', 'run_id', 'published_at', 'granularity_level', 'scope_key')


def load_stored_rows(conn, run_id):
    """SELECT * so it also works on a table that predates the newest columns."""
    with conn.cursor() as cur:
        cur.execute('SELECT * FROM instrument_best_config WHERE run_id = %s', (run_id,))
        columns = [d[0] for d in cur.description]
        return [dict(zip(columns, record)) for record in cur.fetchall()]


def _same(old, new):
    if old is not None and new is not None and float in (type(old), type(new)):
        return math.isclose(old, new, rel_tol=1e-9)
    return old == new


def diff_rows(old_rows, new_rows):
    """One entry per (granularity_level, scope_key), sorted: status is 'added',
    'removed', 'changed' or 'unchanged'. A column the old row does not have, or a
    concentration column on a row stored before migration 009 filled them, goes to
    newly_recorded and does not make the row 'changed'."""
    old_by_key = {(r['granularity_level'], r['scope_key']): r for r in old_rows}
    new_by_key = {(r['granularity_level'], r['scope_key']): r for r in new_rows}
    diff = []
    for key in sorted(old_by_key.keys() | new_by_key.keys()):
        old, new = old_by_key.get(key), new_by_key.get(key)
        changed, newly_recorded = {}, {}
        if old is None:
            status = 'added'
        elif new is None:
            status = 'removed'
        else:
            unrecorded = {c for c in CONCENTRATION_COLUMNS if old.get('train_top_series') is None}
            for field, value in new.items():
                if field in _DIFF_IGNORED:
                    continue
                if field not in old or field in unrecorded:
                    newly_recorded[field] = value
                elif not _same(old[field], value):
                    changed[field] = (old[field], value)
            status = 'changed' if changed else 'unchanged'
        diff.append({'granularity_level': key[0], 'scope_key': key[1], 'status': status,
                     'changed': changed, 'newly_recorded': newly_recorded})
    return diff


def _compact(row, side):
    top, share, ex_top = (row[f'{side}_{field}'] for field in CONCENTRATION_FIELDS)
    if top is None:
        return '-'
    ex = '-' if ex_top is None else f'{ex_top:.3f}'
    return f'{top} share={share:.2f} ex-top={ex}'


def print_dry_run(old_rows, new_rows):
    diff = diff_rows(old_rows, new_rows)
    for d in diff:
        print(f"{d['granularity_level']} {d['scope_key']} {d['status']}")
        for field, (old, new) in d['changed'].items():
            print(f'    {field}: {old} -> {new}')

    newly = sorted({field for d in diff for field in d['newly_recorded']})
    if newly:
        print(f"newly recorded (not in the stored rows): {', '.join(newly)}")

    print('concentration:')
    for row in sorted(new_rows, key=lambda r: (r['granularity_level'], r['scope_key'])):
        print(f"  {row['granularity_level']} {row['scope_key']}: "
              f"train {_compact(row, 'train')} | test {_compact(row, 'test')}")

    print(', '.join(f"{status}: {sum(d['status'] == status for d in diff)}"
                    for status in ('added', 'removed', 'changed', 'unchanged')))
    before, after = (sum(bool(r['overrides_verified']) for r in rows)
                     for rows in (old_rows, new_rows))
    print(f'overrides_verified: {before} before, {after} after')
    print('dry run: nothing was written')


# ── CLI ──────────────────────────────────────────────────────────────────

def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--run-uid', required=True,
                        help='backtest_run.run_uid to select from (must already exist -- '
                             'this script never creates a run).')
    parser.add_argument('--dsn', default=None, help='Defaults to REGISTRY_DSN')
    parser.add_argument('--dry-run', action='store_true',
                        help='Write nothing; print how the stored rows of this run would change.')
    return parser.parse_args(argv)


def _print_summary(evidence_rows):
    for level in ALL_LEVELS:
        level_rows = [row for row in evidence_rows if row['granularity_level'] == level]
        cleared = sum(1 for row in level_rows if row['overrides_verified'])
        print(f'  {level}: {len(level_rows)} config(s) published, {cleared} cleared the gate '
              f'(test PF>={TEST_PF_GATE} and >={MIN_TEST_TRADES} independent test trades)',
              file=sys.stderr)


def main(argv=None) -> int:
    args = parse_args(argv)
    conn = registry_db.connect(args.dsn)
    try:
        if args.dry_run:
            conn.set_session(readonly=True)   # before any query: a write is impossible
        run_id = resolve_run_id(conn, args.run_uid)
        print(f'run_id = {run_id} (run_uid={args.run_uid!r})', file=sys.stderr)

        evidence_rows = build_evidence_rows(conn, run_id)
        if args.dry_run:
            print_dry_run(load_stored_rows(conn, run_id), evidence_rows)
            return 0
        n = persist(conn, run_id, evidence_rows)

        print(f'DONE: {n} instrument_best_config rows written for run_id={run_id}',
              file=sys.stderr)
        _print_summary(evidence_rows)
    finally:
        conn.close()
    return 0


if __name__ == '__main__':
    sys.exit(main())
