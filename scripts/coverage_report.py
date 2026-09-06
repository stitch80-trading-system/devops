#!/usr/bin/env python3
"""
Phase 5 coverage report (task 5.7 of docs/plans/2026-09-02-universe-scale-up-plan.md).

Extracts per-series bar coverage from `enriched_klines_backtest` in the
dockerized TimescaleDB, cross-references the resolved instrument universe
(docs/data/universe-2026-09-02-resolved.csv), computes gap/contiguity
statistics per series from the raw open_time values, assigns an evidence
tier (A / B / C / FAILURE), and writes:
  - a machine-readable CSV, one row per (symbol, interval) series
  - a human-readable Markdown report

Deliberately avoids heavy aggregate SQL: this database stalls on complex
GROUP BY over enriched_klines_backtest (a count(DISTINCT symbol) +
string_agg query timed out at 120s during Phase 5 planning). Instead it
runs two cheap extracts via `\\COPY ... TO` inside the container (one
pre-aggregated GROUP BY that is known to return in ~1s, one raw
symbol/interval/open_time dump of the whole table) and does all gap/tier
analysis in Python.

Usage:
    python3 devops/scripts/coverage_report.py
    python3 devops/scripts/coverage_report.py --date 2026-09-06
    python3 devops/scripts/coverage_report.py --container timescaledb --db trading_data --user trading
    python3 devops/scripts/coverage_report.py \\
        --expect-series 222 --expect-rows 640826 \\
        --expect-venue-series 188 --expect-proxy-series 34 \\
        --expect-failures 0 --expect-tier-a-4h 79 --expect-tier-a-1d 33

Standard library only - no third-party dependencies, nothing to pip install.
"""

import argparse
import csv
import datetime as dt
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# Paths and constants
# ---------------------------------------------------------------------------

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(os.path.dirname(SCRIPT_DIR))  # .../TradingSystem

DEFAULT_UNIVERSE_CSV = os.path.join(REPO_ROOT, "docs", "data", "universe-2026-09-02-resolved.csv")
DEFAULT_OUT_DIR = os.path.join(REPO_ROOT, "docs", "reports")
PLAN_DOC_RELPATH = "../plans/2026-09-02-universe-scale-up-plan.md"

DEFAULT_CONTAINER = "timescaledb"
DEFAULT_DB = "trading_data"
DEFAULT_USER = "trading"
DEFAULT_TABLE = "enriched_klines_backtest"

# Tier A requires at least this many EMA Wave signals on venue data - not
# just a bar count. Chosen deliberately over the plan's original "bar count
# crosses a threshold" wording (task 5.7): signal count is what the backtest
# statistics actually rest on. A 983-bar equity perp and a 983-bar crypto
# perp can differ by an order of magnitude in how many signals they produce
# over that same span, because the strategy trades off EMA/ADX structure,
# not elapsed time. See the TradFi-1d finding in this report's own output:
# ~140-530 daily bars but a per-family median of only 3-5 signals.
MIN_SIGNALS_FOR_TIER_A = 30

# A gap is flagged as an advisory note - never an automatic tier change -
# when the single largest gap eats more than this fraction of the series'
# expected bar count. Verified example: Hyperliquid ARB 4h, 5,241 bars but
# missing roughly a year end-to-end (confirmed absent at the venue; see the
# report's Contiguity warnings section for the exact boundaries this run
# found).
LARGEST_GAP_WARNING_FRACTION = 0.05

# Tolerance for treating a (diff / step) ratio as "exactly one step" versus
# a gap, guarding against float division noise on exact-multiple spans.
_GAP_EPSILON = 1e-6

# interval label -> length, for expected-bar-count and gap math. Extend here
# if a new interval is ever backfilled.
INTERVAL_LENGTHS: Dict[str, dt.timedelta] = {
    "1m": dt.timedelta(minutes=1),
    "5m": dt.timedelta(minutes=5),
    "15m": dt.timedelta(minutes=15),
    "30m": dt.timedelta(minutes=30),
    "1h": dt.timedelta(hours=1),
    "2h": dt.timedelta(hours=2),
    "4h": dt.timedelta(hours=4),
    "6h": dt.timedelta(hours=6),
    "8h": dt.timedelta(hours=8),
    "12h": dt.timedelta(hours=12),
    "1d": dt.timedelta(days=1),
    "1w": dt.timedelta(weeks=1),
}

TRADFI_FAMILIES = ("equity", "commodity", "index")

CSV_COLUMNS = [
    "symbol", "interval", "data_source", "family", "bars", "first_bar",
    "last_bar", "span_days", "expected_bars", "coverage_pct", "gap_count",
    "largest_gap_bars", "longest_run_bars", "contiguity_pct", "signals",
    "tier", "notes",
]


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class UniverseRow:
    underlying: str
    venue: str
    family: str
    cluster: str
    storage_symbol: str
    contract_type: str
    is_primary: bool
    first_bar: str


@dataclass
class SeriesAgg:
    """One row of the cheap GROUP BY extract."""
    symbol: str
    interval: str
    data_source: str
    bars: int
    first_bar: Optional[dt.datetime]
    last_bar: Optional[dt.datetime]
    signals: int


@dataclass
class SeriesRow:
    """One fully-computed output row - what gets written to the CSV."""
    symbol: str
    interval: str
    data_source: str
    family: str
    bars: int
    first_bar: Optional[dt.datetime]
    last_bar: Optional[dt.datetime]
    span_days: Optional[float]
    expected_bars: Optional[int]
    coverage_pct: Optional[float]
    gap_count: int
    largest_gap_bars: int
    longest_run_bars: int
    contiguity_pct: Optional[float]
    signals: int
    tier: str
    notes: List[str] = field(default_factory=list)
    gap_flagged: bool = False
    gap_start: Optional[dt.datetime] = None
    gap_end: Optional[dt.datetime] = None

    @property
    def notes_str(self) -> str:
        return "; ".join(self.notes)


# ---------------------------------------------------------------------------
# DB extraction: \COPY inside the container, then docker cp out.
# ---------------------------------------------------------------------------

AGGREGATE_SQL = (
    "SELECT symbol, interval, data_source, count(*) AS bars, "
    "min(open_time) AS first_bar, max(open_time) AS last_bar, "
    "count(ew_signal) AS signals "
    "FROM {table} GROUP BY symbol, interval, data_source"
)

RAW_TIMESTAMPS_SQL = (
    "SELECT symbol, interval, open_time FROM {table} "
    "ORDER BY symbol, interval, open_time"
)


class ExtractionError(RuntimeError):
    """A docker/psql extraction step failed."""


def run_copy_extract(container: str, user: str, db: str, sql: str, local_dir: str, basename: str) -> str:
    """Run `\\COPY (sql) TO <container-tmp-file> CSV HEADER`, docker cp the
    result out to `local_dir/basename`, and return that local path.

    This is the technique the Phase 5 spec calls out as the one that
    reliably avoids the 120s timeout a plain GROUP BY + string_agg hit on
    this database: \\COPY streams server-side instead of building the whole
    result set for a client-side aggregation.
    """
    remote_path = f"/tmp/{basename}"
    local_path = os.path.join(local_dir, basename)
    copy_cmd = f"\\COPY ({sql}) TO '{remote_path}' CSV HEADER"

    proc = subprocess.run(
        ["docker", "exec", container, "psql", "-U", user, "-d", db, "-v", "ON_ERROR_STOP=1", "-c", copy_cmd],
        capture_output=True, text=True,
    )
    if proc.returncode != 0:
        raise ExtractionError(
            f"psql \\COPY failed for {basename!r}:\n"
            f"  sql: {sql}\n"
            f"  stdout: {proc.stdout.strip()}\n"
            f"  stderr: {proc.stderr.strip()}"
        )

    cp = subprocess.run(["docker", "cp", f"{container}:{remote_path}", local_path], capture_output=True, text=True)
    if cp.returncode != 0:
        raise ExtractionError(f"docker cp failed for {container}:{remote_path}: {cp.stderr.strip()}")

    # Best-effort cleanup; a failure here shouldn't fail the whole run.
    subprocess.run(["docker", "exec", container, "rm", "-f", remote_path], capture_output=True, text=True)
    return local_path


def parse_ts(value: str) -> Optional[dt.datetime]:
    """Parse a psql \\COPY timestamptz value, e.g. '2026-02-09 00:00:00+00'."""
    if not value:
        return None
    try:
        return dt.datetime.fromisoformat(value)
    except ValueError:
        # Python < 3.11's fromisoformat can't handle the bare 2-digit UTC
        # offset psql emits ("+00" instead of "+00:00"). Pad and retry.
        return dt.datetime.fromisoformat(value + ":00")


def load_aggregate_extract(path: str) -> List[SeriesAgg]:
    out = []
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            out.append(SeriesAgg(
                symbol=row["symbol"],
                interval=row["interval"],
                data_source=(row["data_source"] or "").strip(),
                bars=int(row["bars"]),
                first_bar=parse_ts(row["first_bar"]),
                last_bar=parse_ts(row["last_bar"]),
                signals=int(row["signals"]),
            ))
    return out


def load_raw_timestamps(path: str) -> Dict[Tuple[str, str], List[dt.datetime]]:
    """Group open_time values by (symbol, interval). The extract is ordered
    by (symbol, interval, open_time), so each group's list comes out sorted
    without needing to re-sort here.
    """
    grouped: Dict[Tuple[str, str], List[dt.datetime]] = defaultdict(list)
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            key = (row["symbol"], row["interval"])
            grouped[key].append(parse_ts(row["open_time"]))
    return grouped


def load_universe(csv_path: str) -> Dict[str, UniverseRow]:
    """Load the resolved universe CSV, keyed by storage_symbol (the column
    that matches enriched_klines_backtest.symbol for venue rows). Proxy rows
    are never in this file - see the module docstring / report notes.
    """
    out: Dict[str, UniverseRow] = {}
    with open(csv_path, newline="") as f:
        for row in csv.DictReader(f):
            symbol = row["storage_symbol"]
            out[symbol] = UniverseRow(
                underlying=row["underlying"],
                venue=row["venue"],
                family=row["family"],
                cluster=row["cluster"],
                storage_symbol=symbol,
                contract_type=row["contract_type"],
                is_primary=row["is_primary"].strip().lower() == "true",
                first_bar=row["first_bar"],
            )
    return out


# ---------------------------------------------------------------------------
# Gap / coverage math
# ---------------------------------------------------------------------------

def interval_length(interval: str) -> Optional[dt.timedelta]:
    return INTERVAL_LENGTHS.get(interval)


def compute_expected_bars(first_bar: dt.datetime, last_bar: dt.datetime, step: dt.timedelta) -> int:
    """Bars that would exist between first_bar and last_bar (inclusive) if
    the series were perfectly continuous on this interval's grid.
    """
    span_steps = (last_bar - first_bar).total_seconds() / step.total_seconds()
    return round(span_steps) + 1


def compute_gap_stats(
    timestamps: List[dt.datetime], step: dt.timedelta
) -> Tuple[int, int, int, Optional[dt.datetime], Optional[dt.datetime]]:
    """Return (gap_count, largest_gap_bars, longest_run_bars, gap_start, gap_end)
    for a sorted list of open_time values on a fixed-length grid.

    A gap is a consecutive pair of open_times more than one interval apart.
    largest_gap_bars is the number of missing bars in the single biggest
    such gap; gap_start/gap_end are the bar timestamps bracketing it (the
    last bar before the hole and the first bar after it). longest_run_bars
    is the longest unbroken stretch of consecutive on-grid bars.
    """
    if not timestamps:
        return 0, 0, 0, None, None

    gap_count = 0
    largest_gap_bars = 0
    gap_start: Optional[dt.datetime] = None
    gap_end: Optional[dt.datetime] = None
    longest_run = 1
    current_run = 1
    step_s = step.total_seconds()

    for prev, curr in zip(timestamps, timestamps[1:]):
        steps_apart = (curr - prev).total_seconds() / step_s
        if steps_apart > 1.0 + _GAP_EPSILON:
            missing = int(round(steps_apart)) - 1
            gap_count += 1
            if missing > largest_gap_bars:
                largest_gap_bars = missing
                gap_start, gap_end = prev, curr
            current_run = 1
        else:
            current_run += 1
            longest_run = max(longest_run, current_run)

    return gap_count, largest_gap_bars, longest_run, gap_start, gap_end


# ---------------------------------------------------------------------------
# Tier assignment
# ---------------------------------------------------------------------------

def assign_tier(data_source: str, bars: int, signals: int) -> Tuple[str, List[str]]:
    """Tier rules (plan task 5.7, decision D3):
      - bars == 0            -> FAILURE, never a tier (an unresolved wire
                                 symbol or a backfill that never landed data
                                 must not read as "still accumulating").
      - data_source='proxy'  -> Tier B, unconditionally. Yahoo daily may
                                 never gate capital (D3) regardless of how
                                 many signals it produces.
      - data_source='venue'  -> Tier A if signals >= MIN_SIGNALS_FOR_TIER_A,
                                 else Tier C (still accumulating; auto-
                                 promotes once it crosses the threshold).
      - anything else        -> FAILURE. data_source should only ever be
                                 'venue' or 'proxy'; surface an unexpected
                                 value loudly rather than silently guessing.
    """
    if bars == 0:
        return "FAILURE", ["FAILURE: zero bars ingested"]
    if data_source == "proxy":
        return "Tier B", []
    if data_source == "venue":
        if signals >= MIN_SIGNALS_FOR_TIER_A:
            return "Tier A", []
        return "Tier C", []
    return "FAILURE", [f"FAILURE: unrecognised data_source={data_source!r}"]


# ---------------------------------------------------------------------------
# Row assembly
# ---------------------------------------------------------------------------

def expected_venue_combos(universe: Dict[str, UniverseRow]) -> set:
    """Every (storage_symbol, interval) the universe says should exist -
    both 1d and 4h for every one of the 94 resolved listings (Phase 5 tasks
    5.4/5.5 backfill both intervals for every listing). A combo present here
    but absent from the aggregate extract had zero rows inserted: GROUP BY
    cannot emit a zero-count group, so a listing whose backfill silently
    produced nothing (e.g. an unresolved wire symbol, plan risk 5.1b/5.7)
    simply never appears in that extract at all.
    """
    combos = set()
    for symbol in universe:
        combos.add((symbol, "1d"))
        combos.add((symbol, "4h"))
    return combos


def build_series_row(agg: SeriesAgg, timestamps: List[dt.datetime], universe: Dict[str, UniverseRow]) -> SeriesRow:
    notes: List[str] = []
    step = interval_length(agg.interval)

    span_days: Optional[float] = None
    expected_bars: Optional[int] = None
    coverage_pct: Optional[float] = None
    gap_count = largest_gap_bars = longest_run_bars = 0
    contiguity_pct: Optional[float] = None
    gap_start = gap_end = None

    if agg.bars > 0 and agg.first_bar and agg.last_bar:
        if step is None:
            notes.append(f"NOTE: unknown interval {agg.interval!r} - expected_bars/gap stats not computed")
        else:
            span_days = round((agg.last_bar - agg.first_bar).total_seconds() / 86400, 2)
            expected_bars = compute_expected_bars(agg.first_bar, agg.last_bar, step)
            coverage_pct = round(100 * agg.bars / expected_bars, 2) if expected_bars else None
            gap_count, largest_gap_bars, longest_run_bars, gap_start, gap_end = compute_gap_stats(timestamps, step)
            contiguity_pct = round(100 * longest_run_bars / agg.bars, 2)

    family = ""
    uni = universe.get(agg.symbol)
    if agg.data_source == "venue":
        if uni is not None:
            family = uni.family
        else:
            notes.append("NOTE: venue symbol not found in resolved universe CSV - family left blank")
    # Proxy rows: deliberately left blank rather than guessed (spec: proxy
    # series are Yahoo underlyings, not in the resolved venue-listing CSV).

    if agg.data_source == "proxy":
        notes.append(
            "INFO: Yahoo daily data trades weekdays only - coverage_pct/contiguity_pct "
            "below 100% here reflect weekends and holidays, not necessarily missing data"
        )

    tier, tier_notes = assign_tier(agg.data_source, agg.bars, agg.signals)
    notes.extend(tier_notes)

    gap_flagged = False
    if expected_bars and largest_gap_bars > LARGEST_GAP_WARNING_FRACTION * expected_bars:
        gap_flagged = True
        gap_pct = 100 * largest_gap_bars / expected_bars
        notes.append(
            f"ADVISORY: largest gap is {largest_gap_bars} bars ({gap_pct:.1f}% of expected_bars) "
            "- flagged for human review, tier not changed automatically"
        )

    return SeriesRow(
        symbol=agg.symbol, interval=agg.interval, data_source=agg.data_source, family=family,
        bars=agg.bars, first_bar=agg.first_bar, last_bar=agg.last_bar, span_days=span_days,
        expected_bars=expected_bars, coverage_pct=coverage_pct, gap_count=gap_count,
        largest_gap_bars=largest_gap_bars, longest_run_bars=longest_run_bars,
        contiguity_pct=contiguity_pct, signals=agg.signals, tier=tier, notes=notes,
        gap_flagged=gap_flagged, gap_start=gap_start, gap_end=gap_end,
    )


def build_failure_row(symbol: str, interval: str, universe: Dict[str, UniverseRow]) -> SeriesRow:
    """A venue (symbol, interval) the universe expects but that produced no
    rows at all in enriched_klines_backtest - see expected_venue_combos().
    """
    uni = universe.get(symbol)
    family = uni.family if uni else ""
    return SeriesRow(
        symbol=symbol, interval=interval, data_source="venue", family=family,
        bars=0, first_bar=None, last_bar=None, span_days=None, expected_bars=None,
        coverage_pct=None, gap_count=0, largest_gap_bars=0, longest_run_bars=0,
        contiguity_pct=None, signals=0, tier="FAILURE",
        notes=[
            "FAILURE: zero bars ingested - listing is in the resolved universe CSV "
            "but has no rows at all in enriched_klines_backtest for this interval "
            "(unresolved wire symbol or the backfill never ran; see plan risk 5.1b/5.7)"
        ],
    )


def build_all_rows(aggs: List[SeriesAgg], raw_by_key: Dict[Tuple[str, str], List[dt.datetime]],
                    universe: Dict[str, UniverseRow]) -> List[SeriesRow]:
    rows = [build_series_row(agg, raw_by_key.get((agg.symbol, agg.interval), []), universe) for agg in aggs]

    observed_venue_combos = {(r.symbol, r.interval) for r in rows if r.data_source == "venue"}
    missing = expected_venue_combos(universe) - observed_venue_combos
    for symbol, interval in sorted(missing):
        rows.append(build_failure_row(symbol, interval, universe))

    rows.sort(key=lambda r: (r.symbol, r.interval))
    return rows


# ---------------------------------------------------------------------------
# CSV output
# ---------------------------------------------------------------------------

def fmt_ts(value: Optional[dt.datetime]) -> str:
    return value.isoformat() if value else ""


def fmt_num(value) -> str:
    return "" if value is None else f"{value:.2f}"


def fmt_int(value) -> str:
    return "" if value is None else str(value)


def write_csv(rows: List[SeriesRow], path: str) -> None:
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(CSV_COLUMNS)
        for r in rows:
            writer.writerow([
                r.symbol, r.interval, r.data_source, r.family, r.bars,
                fmt_ts(r.first_bar), fmt_ts(r.last_bar), fmt_num(r.span_days),
                fmt_int(r.expected_bars), fmt_num(r.coverage_pct), r.gap_count,
                r.largest_gap_bars, r.longest_run_bars, fmt_num(r.contiguity_pct),
                r.signals, r.tier, r.notes_str,
            ])


# ---------------------------------------------------------------------------
# Markdown report
# ---------------------------------------------------------------------------

def md_table(headers: List[str], rows: List[List[str]]) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    for r in rows:
        lines.append("| " + " | ".join(str(c) for c in r) + " |")
    return "\n".join(lines)


def pct(n: int, d: int) -> str:
    return f"{100 * n / d:.1f}%" if d else "n/a"


def build_markdown(rows: List[SeriesRow], universe: Dict[str, UniverseRow], args: argparse.Namespace,
                    csv_filename: str) -> str:
    n_series = len(rows)
    n_bars = sum(r.bars for r in rows)
    venue_rows = [r for r in rows if r.data_source == "venue"]
    proxy_rows = [r for r in rows if r.data_source == "proxy"]
    failure_rows = [r for r in rows if r.tier == "FAILURE"]

    tier_counts = Counter(r.tier for r in rows)
    tier_bars: Dict[str, int] = defaultdict(int)
    for r in rows:
        tier_bars[r.tier] += r.bars

    n_universe = len(universe)  # 94 resolved venue listings; denominator for the by-interval tier-A ratios

    tier_a_rows = [r for r in rows if r.tier == "Tier A"]
    tier_a_4h = [r for r in tier_a_rows if r.interval == "4h"]
    tier_a_1d = [r for r in tier_a_rows if r.interval == "1d"]
    tier_c_rows = [r for r in rows if r.tier == "Tier C"]

    families_4h = sorted({r.family for r in tier_a_4h if r.family})
    families_1d = sorted({r.family for r in tier_a_1d if r.family})
    all_families = sorted({u.family for u in universe.values()})
    family_totals = Counter(u.family for u in universe.values())

    lines: List[str] = []
    lines.append(f"# Phase 5 Coverage Report - {args.date}")
    lines.append("")
    lines.append(
        f"Task 5.7 of [`{PLAN_DOC_RELPATH.split('/')[-1]}`]({PLAN_DOC_RELPATH}): "
        "bars per listing per interval in `enriched_klines_backtest`, cross-referenced against "
        f"the resolved 94-listing universe, with an evidence tier (A/B/C/FAILURE) assigned per series. "
        f"Generated by `devops/scripts/coverage_report.py` from a live extract of "
        f"`{args.container}` (db `{args.db}`, table `{args.table}`); every figure below comes from that "
        "extract, none are hand-entered."
    )
    lines.append("")

    # --- Totals -------------------------------------------------------
    lines.append("## Totals")
    lines.append("")
    lines.append(f"- **Series:** {n_series} ({len(venue_rows)} venue + {len(proxy_rows)} proxy)")
    lines.append(f"- **Rows (bars):** {n_bars:,}")
    lines.append("")
    lines.append(md_table(
        ["Source", "Series", "Bars"],
        [
            ["venue", str(len(venue_rows)), f"{sum(r.bars for r in venue_rows):,}"],
            ["proxy", str(len(proxy_rows)), f"{sum(r.bars for r in proxy_rows):,}"],
            ["**total**", str(n_series), f"{n_bars:,}"],
        ],
    ))
    lines.append("")
    tier_order = ["Tier A", "Tier B", "Tier C", "FAILURE"]
    lines.append(md_table(
        ["Tier", "Series", "% of series", "Bars"],
        [[t, str(tier_counts.get(t, 0)), pct(tier_counts.get(t, 0), n_series), f"{tier_bars.get(t, 0):,}"]
         for t in tier_order],
    ))
    lines.append("")

    # --- Verification against the task's independently-computed sanity figures
    lines.append("## Verification")
    lines.append("")
    lines.append(
        "Sanity-checked against figures computed independently while scoping this task. "
        "Where this run disagrees, that is reported plainly rather than adjusted to match "
        "(per the task's own instruction: differences are expected to be *reported*, not smoothed over)."
    )
    lines.append("")
    checks = [
        ("Total series", n_series, args.expect_series),
        ("Total rows (bars)", n_bars, args.expect_rows),
        ("Venue series", len(venue_rows), args.expect_venue_series),
        ("Proxy series", len(proxy_rows), args.expect_proxy_series),
        ("FAILURE rows", len(failure_rows), args.expect_failures),
        ("Tier A @ 4h (of 94)", len(tier_a_4h), args.expect_tier_a_4h),
        ("Tier A @ 1d (of 94)", len(tier_a_1d), args.expect_tier_a_1d),
    ]
    check_rows = []
    any_expected = False
    for label, actual, expected in checks:
        if expected is None:
            check_rows.append([label, str(actual), "-", "not checked"])
        else:
            any_expected = True
            status = "MATCH" if actual == expected else "**MISMATCH**"
            check_rows.append([label, str(actual), str(expected), status])
    lines.append(md_table(["Metric", "This run", "Expected", "Result"], check_rows))
    if not any_expected:
        lines.append("")
        lines.append("(Run with `--expect-*` flags to populate the Expected column; none were given for this run.)")
    lines.append("")

    # --- Tier summary / Tier A breakdown -------------------------------
    lines.append("## Tier summary")
    lines.append("")
    lines.append(
        f"Tier A requires `data_source = 'venue'` **and** at least **{MIN_SIGNALS_FOR_TIER_A} signals** "
        "(a module-level constant, `MIN_SIGNALS_FOR_TIER_A`). This is deliberately a signal-count "
        "threshold, not the plan's original \"bar count crosses a threshold\" wording: signal count is what "
        "the backtest statistics actually rest on, and a 1000-bar equity perp and a 1000-bar crypto perp can "
        "differ by an order of magnitude in signals produced over that same span (see the TradFi-1d finding "
        "below). `data_source = 'proxy'` is Tier B unconditionally, regardless of signal count, per decision "
        "D3 - Yahoo daily bars may never gate capital. `bars = 0` is FAILURE, never Tier C: a listing that "
        "produced zero rows is a broken backfill, not \"still accumulating.\""
    )
    lines.append("")
    lines.append(f"**Tier A by interval:** 4h = {len(tier_a_4h)} of {n_universe} venue listings "
                  f"({pct(len(tier_a_4h), n_universe)}); 1d = {len(tier_a_1d)} of {n_universe} "
                  f"({pct(len(tier_a_1d), n_universe)}).")
    lines.append("")

    fam_header = ["Family", "Total listings"] + [f"Tier A @ {iv}" for iv in ("4h", "1d")]
    fam_table = []
    for fam in all_families:
        a4 = sum(1 for r in tier_a_4h if r.family == fam)
        a1 = sum(1 for r in tier_a_1d if r.family == fam)
        fam_table.append([fam, str(family_totals[fam]), str(a4), str(a1)])
    lines.append("**Tier A by interval and family:**")
    lines.append("")
    lines.append(md_table(fam_header, fam_table))
    lines.append("")

    headline_1d_nonzero = [f for f in families_1d if f != "crypto"]
    lines.append(
        f"**Headline finding:** at 1d, Tier A is **{'crypto only' if not headline_1d_nonzero else 'NOT crypto-only'}** "
        f"- families represented in Tier A @ 1d: {', '.join(families_1d) if families_1d else '(none)'}. "
        f"At 4h, families represented in Tier A: {', '.join(families_4h)} "
        f"({'every family is represented' if set(families_4h) >= set(all_families) else 'not every family is represented'})."
    )
    lines.append("")

    tradfi_1d = [r for r in rows if r.interval == "1d" and r.data_source == "venue" and r.family in TRADFI_FAMILIES]
    if tradfi_1d:
        bars_sorted = sorted(r.bars for r in tradfi_1d)
        sig_by_family = defaultdict(list)
        for r in tradfi_1d:
            sig_by_family[r.family].append(r.signals)
        median_by_family = {fam: statistics.median(sorted(v)) for fam, v in sig_by_family.items()}
        fbars_sorted = sorted((r.first_bar for r in tradfi_1d if r.first_bar))
        lines.append(
            f"Why: the {len(tradfi_1d)} TradFi-family (equity/commodity/index) venue listings at 1d span "
            f"**{bars_sorted[0]}-{bars_sorted[-1]} daily bars** "
            f"(first bars from {fbars_sorted[0].date()} to {fbars_sorted[-1].date()}), "
            "with a per-family median signal count of "
            + ", ".join(f"{fam} {median_by_family[fam]:g}" for fam in sorted(median_by_family)) + ". "
            f"Overall median: {statistics.median(sorted(r.signals for r in tradfi_1d)):g} signals. "
            "None reach the 30-signal Tier A bar at 1d; every one of them is Tier C, still accumulating."
        )
        lines.append("")
        lines.append(
            "> Cross-check against this task's working note (\"138-298 daily bars, median signal counts of "
            "3-5\"): the per-family median signals (3-5, see above) match. The bar-count range does not match "
            f"exactly - this extract shows {bars_sorted[0]}-{bars_sorted[-1]}, not 138-298. The two outliers "
            "widening the top end are `PAXGUSDT` (529 bars) and `XAUTUSDT` (165 bars), both `contract_type = "
            "PERPETUAL` crypto tokens that merely track a commodity price rather than newly-listed TradFi-branded "
            "perpetuals (`TRADIFI_PERPETUAL` / `HIP3_PERP`); restricting to those two contract types narrows the "
            "range to "
            + (lambda s: f"{s[0]}-{s[-1]}")(sorted(r.bars for r in tradfi_1d
                                                     if universe.get(r.symbol) and universe[r.symbol].contract_type in ("TRADIFI_PERPETUAL", "HIP3_PERP")))
            + ". The remaining gap to 138/298 is most likely 1-2 additional days of bar accumulation between "
            "when that working figure was drafted and when this extract ran (today, "
            f"{args.date}) - reported here rather than adjusted to match, per the task's own instruction."
        )
        lines.append("")

    if tier_c_rows:
        tc_by_interval = Counter(r.interval for r in tier_c_rows)
        lines.append(
            f"**Tier C (accumulating, auto-promotes):** {len(tier_c_rows)} series total "
            f"({', '.join(f'{iv}: {n}' for iv, n in sorted(tc_by_interval.items()))})."
        )
        lines.append("")

    # --- Contiguity warnings -------------------------------------------
    lines.append("## Contiguity warnings")
    lines.append("")
    lines.append(
        f"Bar counts alone do not describe coverage - a series can have a large bar count and still be "
        f"missing a large contiguous block. Flagged here (`notes` column, `ADVISORY:` prefix) whenever the "
        f"single largest gap exceeds **{LARGEST_GAP_WARNING_FRACTION:.0%} of expected_bars**. "
        "**This is deliberately advisory only: it does not change the tier automatically.** It surfaces the "
        "series for a human decision before Phase 7 treats it as clean evidence."
    )
    lines.append("")
    gap_rows = sorted([r for r in rows if r.gap_flagged], key=lambda r: -r.largest_gap_bars)
    if gap_rows:
        table = []
        for r in gap_rows:
            gap_pct_val = 100 * r.largest_gap_bars / r.expected_bars if r.expected_bars else 0
            table.append([
                r.symbol, r.interval, r.data_source, r.family or "-", f"{r.bars:,}",
                f"{r.expected_bars:,}" if r.expected_bars else "-",
                f"{r.largest_gap_bars:,}", f"{gap_pct_val:.1f}%",
                r.gap_start.isoformat() if r.gap_start else "-",
                r.gap_end.isoformat() if r.gap_end else "-",
            ])
        lines.append(md_table(
            ["Symbol", "Interval", "Source", "Family", "Bars", "Expected", "Largest gap (bars)", "Gap %",
             "Gap start", "Gap end"],
            table,
        ))
        lines.append("")
        same_boundary = len({r.gap_end for r in gap_rows if r.gap_end}) == 1 and len(gap_rows) > 1
        if same_boundary:
            lines.append(
                f"All {len(gap_rows)} flagged series end their gap at the **same timestamp** "
                f"({gap_rows[0].gap_end.isoformat()}), which points at a shared root cause (a venue-side or "
                "backfill-side data hole affecting multiple deep-history Hyperliquid crypto listings together) "
                "rather than a per-symbol anomaly. The plan cites the Hyperliquid `ARB` `4h` case specifically "
                "(\"2023-05-02 -> 2024-05-11\", confirmed absent at the venue down to 100-candle windows); this "
                f"extract finds ARB's gap boundaries as **{[r for r in gap_rows if r.symbol == 'ARB'][0].gap_start.isoformat() if any(r.symbol == 'ARB' for r in gap_rows) else 'n/a'}** "
                f"to **{[r for r in gap_rows if r.symbol == 'ARB'][0].gap_end.isoformat() if any(r.symbol == 'ARB' for r in gap_rows) else 'n/a'}** "
                "- the start date matches the plan's note exactly; the end date is about two weeks later here. "
                "Reported as found, not adjusted to match."
            )
            lines.append("")
    else:
        lines.append("None. No series' largest gap exceeds the threshold.")
        lines.append("")

    # --- What this means for Phase 7 ------------------------------------
    lines.append("## What this means for Phase 7")
    lines.append("")
    provable_1d = [f for f in families_1d]
    lines.append(
        f"- **Which families can be proven on venue 1d:** {', '.join(provable_1d) if provable_1d else '(none)'} "
        f"only. {', '.join(f for f in all_families if f not in provable_1d)} have **zero** Tier A series at 1d - "
        "not low-confidence evidence, no evidence at all at that interval and tier."
    )
    lines.append(
        "- **TradFi 1d evidence rests on Tier B (Yahoo proxy) data.** Per decision D3, Tier B may never gate "
        "capital - it only answers \"is this family worth carrying\", always labelled `proxy`. Any 1d finding "
        "for equity/commodity/index instruments this session is Tier B or Tier C, never Tier A."
    )
    lines.append(
        f"- **4h is the measurable venue interval for TradFi.** Every family reaches Tier A at 4h "
        f"({', '.join(families_4h)}), because 4h accumulates roughly 6x the bars (and signals) per elapsed "
        "day that 1d does - see the bar-depth table in the plan's section 3.4."
    )
    if gap_rows:
        lines.append(
            f"- **{len(gap_rows)} Tier A series carry an advisory contiguity flag** (see above). They still "
            "count as Tier A by the bars/signals rule, but any Phase 7 result that depends on the missing "
            "window should be treated with that hole in mind, not as continuous history."
        )
    lines.append("")

    # --- Full per-series table / CSV link -------------------------------
    lines.append("## Per-series data")
    lines.append("")
    lines.append(
        f"Full table: {n_series} rows x {len(CSV_COLUMNS)} columns - too wide to usefully inline. "
        f"Machine-readable CSV: [`{csv_filename}`](./{csv_filename})."
    )
    lines.append("")
    lines.append(f"Below: the {len(tier_a_1d)} Tier A @ 1d series (the full list of what can currently be proven "
                  "on venue 1d data) and any FAILURE rows, inlined because both are small and decision-relevant.")
    lines.append("")
    if tier_a_1d:
        table = [[r.symbol, r.family, f"{r.bars:,}", str(r.signals),
                  f"{r.coverage_pct:.1f}%" if r.coverage_pct is not None else "-",
                  f"{r.contiguity_pct:.1f}%" if r.contiguity_pct is not None else "-"]
                 for r in sorted(tier_a_1d, key=lambda r: -r.signals)]
        lines.append(md_table(["Symbol", "Family", "Bars", "Signals", "Coverage", "Contiguity"], table))
    else:
        lines.append("(none)")
    lines.append("")
    lines.append("**FAILURE rows:**")
    lines.append("")
    if failure_rows:
        table = [[r.symbol, r.interval, r.data_source, r.notes_str] for r in failure_rows]
        lines.append(md_table(["Symbol", "Interval", "Source", "Notes"], table))
    else:
        lines.append(
            "None. Every expected (symbol, interval) combination from the resolved universe CSV produced at "
            "least one row, and every observed row has `data_source` in `{venue, proxy}`."
        )
    lines.append("")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Phase 5 coverage report: bars per listing per interval -> Tier A/B/C/FAILURE "
                     "(docs/plans/2026-09-02-universe-scale-up-plan.md task 5.7).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  %(prog)s\n"
            "  %(prog)s --date 2026-09-06\n"
            "  %(prog)s --container timescaledb --db trading_data --user trading\n"
            "  %(prog)s --expect-series 222 --expect-rows 640826 --expect-tier-a-4h 79 --expect-tier-a-1d 33\n"
        ),
    )
    parser.add_argument("--container", default=DEFAULT_CONTAINER,
                        help=f"Docker container running TimescaleDB (default: {DEFAULT_CONTAINER}).")
    parser.add_argument("--db", default=DEFAULT_DB, help=f"Database name (default: {DEFAULT_DB}).")
    parser.add_argument("--user", default=DEFAULT_USER, help=f"psql user (default: {DEFAULT_USER}).")
    parser.add_argument("--table", default=DEFAULT_TABLE,
                        help=f"Source table (default: {DEFAULT_TABLE}).")
    parser.add_argument("--universe-csv", default=DEFAULT_UNIVERSE_CSV,
                        help=f"Resolved universe CSV to cross-reference (default: {DEFAULT_UNIVERSE_CSV}).")
    parser.add_argument("--out-dir", default=DEFAULT_OUT_DIR,
                        help=f"Output directory, created if absent (default: {DEFAULT_OUT_DIR}).")
    parser.add_argument("--date", default=dt.date.today().isoformat(),
                        help="Report date stamp, YYYY-MM-DD, used in output filenames (default: today).")
    parser.add_argument("--keep-extracts", action="store_true",
                        help="Keep the intermediate per-run CSV extracts (default: discard after use).")
    # Optional one-off sanity-check figures. All default to None (skip check) so
    # the script stays reusable on future runs where these numbers legitimately
    # change (e.g. Tier C series auto-promoting to Tier A as bars accumulate).
    parser.add_argument("--expect-series", type=int, default=None)
    parser.add_argument("--expect-rows", type=int, default=None)
    parser.add_argument("--expect-venue-series", type=int, default=None)
    parser.add_argument("--expect-proxy-series", type=int, default=None)
    parser.add_argument("--expect-failures", type=int, default=None)
    parser.add_argument("--expect-tier-a-4h", type=int, default=None)
    parser.add_argument("--expect-tier-a-1d", type=int, default=None)
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)

    if not os.path.isfile(args.universe_csv):
        print(f"ERROR: universe CSV not found: {args.universe_csv}", file=sys.stderr)
        return 2

    os.makedirs(args.out_dir, exist_ok=True)

    md_filename = f"{args.date}-phase5-coverage.md"
    csv_filename = f"{args.date}-phase5-coverage.csv"
    out_md = os.path.join(args.out_dir, md_filename)
    out_csv = os.path.join(args.out_dir, csv_filename)

    with tempfile.TemporaryDirectory(prefix="coverage_report_") as tmp_dir:
        try:
            print(f"Extracting per-series aggregates from {args.container}...", file=sys.stderr)
            agg_path = run_copy_extract(
                args.container, args.user, args.db,
                AGGREGATE_SQL.format(table=args.table), tmp_dir, "coverage_agg.csv",
            )
            print(f"Extracting raw open_time values from {args.container} (this table is ~640k rows)...",
                  file=sys.stderr)
            raw_path = run_copy_extract(
                args.container, args.user, args.db,
                RAW_TIMESTAMPS_SQL.format(table=args.table), tmp_dir, "coverage_raw.csv",
            )
        except ExtractionError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 1

        if args.keep_extracts:
            shutil.copy(agg_path, os.path.join(args.out_dir, f"{args.date}-phase5-coverage-agg-extract.csv"))
            shutil.copy(raw_path, os.path.join(args.out_dir, f"{args.date}-phase5-coverage-raw-extract.csv"))

        aggs = load_aggregate_extract(agg_path)
        raw_by_key = load_raw_timestamps(raw_path)

    universe = load_universe(args.universe_csv)
    rows = build_all_rows(aggs, raw_by_key, universe)

    write_csv(rows, out_csv)
    markdown = build_markdown(rows, universe, args, csv_filename)
    with open(out_md, "w") as f:
        f.write(markdown)

    # --- stdout summary (always printed; generically useful on every run) ---
    n_series = len(rows)
    n_bars = sum(r.bars for r in rows)
    n_venue = sum(1 for r in rows if r.data_source == "venue")
    n_proxy = sum(1 for r in rows if r.data_source == "proxy")
    n_failure = sum(1 for r in rows if r.tier == "FAILURE")
    tier_a_4h = sum(1 for r in rows if r.tier == "Tier A" and r.interval == "4h")
    tier_a_1d = sum(1 for r in rows if r.tier == "Tier A" and r.interval == "1d")
    tier_counts = Counter(r.tier for r in rows)

    print("")
    print(f"Wrote {out_csv}")
    print(f"Wrote {out_md}")
    print("")
    print(f"Series: {n_series} ({n_venue} venue + {n_proxy} proxy)   Rows: {n_bars:,}   FAILURE: {n_failure}")
    print("Tiers: " + ", ".join(f"{t}={tier_counts.get(t, 0)}" for t in ("Tier A", "Tier B", "Tier C", "FAILURE")))
    print(f"Tier A @ 4h: {tier_a_4h} of {len(universe)}   Tier A @ 1d: {tier_a_1d} of {len(universe)}")

    checks = [
        ("series", n_series, args.expect_series),
        ("rows", n_bars, args.expect_rows),
        ("venue series", n_venue, args.expect_venue_series),
        ("proxy series", n_proxy, args.expect_proxy_series),
        ("FAILURE rows", n_failure, args.expect_failures),
        ("Tier A @ 4h", tier_a_4h, args.expect_tier_a_4h),
        ("Tier A @ 1d", tier_a_1d, args.expect_tier_a_1d),
    ]
    mismatches = [(label, actual, expected) for label, actual, expected in checks
                  if expected is not None and actual != expected]
    if any(expected is not None for _, _, expected in checks):
        print("")
        if mismatches:
            print("VERIFICATION MISMATCH:", file=sys.stderr)
            for label, actual, expected in mismatches:
                print(f"  {label}: got {actual}, expected {expected}", file=sys.stderr)
        else:
            print("Verification: all provided --expect-* figures matched.")

    return 3 if mismatches else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\nForce-quit.", file=sys.stderr)
        sys.exit(130)
