#!/usr/bin/env python3
"""
Backfill driver for tasks 5.4/5.5 of docs/plans/2026-09-02-universe-scale-up-plan.md
- drives the Binance and Hyperliquid
historical-data-loader HTTP APIs to backfill the 94-listing universe
(docs/data/universe-2026-09-02-resolved.csv), one job at a time.

Key behaviours (see that plan for the full Phase 5 spec):
  - Strictly serial: one job in flight at a time, across BOTH loaders combined.
    Job submission itself is not rate-limited by either loader, so N concurrent
    jobs multiply the venue-facing request rate by N - see the NEVER-BATCH note
    below for why that matters concretely.
  - Max depth: startTime = first_bar 00:00 UTC minus 1 day; endTime = now.
  - Resume: finished jobs are appended to a JSONL progress file; a prior
    COMPLETED-with-data job is skipped on the next run unless --force is given.
  - Zero rows is a FAILURE: a loader can report COMPLETED with recordsLoaded=0
    (e.g. an unresolved symbol) - this script records that as EMPTY and counts
    it as a failure, never as a quiet success.
  - Expected-vs-actual: each completed job's recordsLoaded is compared against
    a bar count expected from first_bar/interval math (NOT the CSV's
    bars_1d/bars_4h_est - see expected_bar_count()) and flagged SHORT if under
    90%, without failing the run.
  - Ctrl-C finishes writing the in-flight job's progress line, prints the
    summary so far, and exits 130.

Usage:
    python3 backfill_universe.py --dry-run
    python3 backfill_universe.py --dry-run --venue binance
    python3 backfill_universe.py --dry-run --only BTCUSDT,xyz:GOLD
    python3 backfill_universe.py --venue hyperliquid --intervals 4h
    python3 backfill_universe.py --force --timeout-min 45

Standard library only - no third-party dependencies, nothing to pip install.
"""

import argparse
import csv
import json
import os
import signal
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

# --------------------------------------------------------------------------
# Paths and constants
# --------------------------------------------------------------------------

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(os.path.dirname(SCRIPT_DIR))  # .../TradingSystem

DEFAULT_CSV_PATH = os.path.join(REPO_ROOT, "docs", "data", "universe-2026-09-02-resolved.csv")
DEFAULT_PROGRESS_FILE = os.path.join(SCRIPT_DIR, ".backfill-progress.jsonl")

DEFAULT_BINANCE_URL = "http://localhost:8090"
DEFAULT_HYPERLIQUID_URL = "http://localhost:8092"

VALID_INTERVALS = ("4h", "1d")
INTERVAL_MS = {"4h": 4 * 60 * 60 * 1000, "1d": 24 * 60 * 60 * 1000}
ONE_DAY_MS = 24 * 60 * 60 * 1000

POLL_INTERVAL_S = 2.0
HTTP_TIMEOUT_S = 15.0
SHORT_THRESHOLD_PCT = 90.0

REQUIRED_CSV_COLUMNS = {"underlying", "venue", "api_symbol", "first_bar"}

BAD_STATUSES = ("FAILED", "EMPTY", "TIMEOUT", "INTERRUPTED")


@dataclass(frozen=True)
class LoaderConfig:
    venue_label: str   # exactly matches the CSV's `venue` column: "Binance" | "Hyperliquid"
    field_name: str    # JSON field the loader expects the symbol under: "symbol" | "coin"
    repo_dir: str       # sibling repo directory, for the preflight "start it" message
    port: int


# NEVER call Hyperliquid's POST /api/v1/jobs/klines/batch from this script (or
# re-add it later as an "optimisation" - it looks tempting for 24 coins).
#
# hyperliquid-historical-data-loader's JobService.submitBatchJobs() maps over
# the coin list and calls submitJob() for each one, which launches a background
# coroutine per coin (jobScope.launch { executeJob(...) }) and returns
# immediately - so all N coroutines start pumping requests at effectively the
# same time. Each coroutine paces its OWN paginated calls via
# HyperliquidProperties.requestDelayMs (1100ms, see application.yml) to respect
# Hyperliquid's candleSnapshot budget (20 weight/call, 1200 weight/min => ~60
# req/min - see HyperliquidKlineClient). That budget holds for ONE coroutine.
# For 24 coins running concurrently it's roughly 24 * (60_000 / 1100) =~ 1,309
# req/min against a ~60/min budget - over 20x - a fast way to get this box
# throttled or IP-banned by Hyperliquid.
#
# Submitting exactly one job at a time (this script's whole design) is what
# keeps aggregate call volume inside the budget. Do not parallelise job
# submission for either loader.
LOADERS: Dict[str, LoaderConfig] = {
    "binance": LoaderConfig(
        venue_label="Binance",
        field_name="symbol",
        repo_dir="binance-historical-data-loader",
        port=8090,
    ),
    "hyperliquid": LoaderConfig(
        venue_label="Hyperliquid",
        field_name="coin",
        repo_dir="hyperliquid-historical-data-loader",
        port=8092,
    ),
}


def resolve_base_url(venue_key: str, args: argparse.Namespace) -> str:
    if venue_key == "binance":
        return args.binance_url.rstrip("/")
    return args.hyperliquid_url.rstrip("/")


# --------------------------------------------------------------------------
# Data model
# --------------------------------------------------------------------------

@dataclass(frozen=True)
class Listing:
    underlying: str
    venue: str        # as read from the CSV, e.g. "Binance" / "Hyperliquid"
    api_symbol: str    # exactly what goes on the wire to the loader
    first_bar: str     # "YYYY-MM-DD"


@dataclass(frozen=True)
class JobSpec:
    venue_key: str     # "binance" | "hyperliquid" (lowercase LOADERS key)
    listing: Listing
    interval: str      # "4h" | "1d"


@dataclass
class JobResult:
    venue: str
    api_symbol: str
    interval: str
    job_id: Optional[str]
    topic: Optional[str]
    status: str  # COMPLETED | EMPTY | FAILED | TIMEOUT | INTERRUPTED (loader's own PENDING/RUNNING never persist here)
    records_loaded: int
    total_api_calls: Optional[int]
    start_time_ms: int
    end_time_ms: int
    elapsed_s: float
    error_message: Optional[str]
    expected_bars: int
    pct_of_expected: Optional[float]
    timestamp: str
    source: str = "run"  # "run" (executed this invocation) | "skipped" (resumed from a prior one)

    @property
    def is_short(self) -> bool:
        return (
            self.status == "COMPLETED"
            and self.pct_of_expected is not None
            and self.pct_of_expected < SHORT_THRESHOLD_PCT
        )


# --------------------------------------------------------------------------
# Date/time helpers
# --------------------------------------------------------------------------

def parse_date_to_epoch_ms_utc(date_str: str) -> int:
    """Parse a 'YYYY-MM-DD' date as UTC midnight and return epoch milliseconds."""
    dt = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def now_ms() -> int:
    return int(time.time() * 1000)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def expected_bar_count(first_bar_ms: int, end_ms: int, interval: str) -> int:
    """Rough expected candle count from first_bar (inclusive) through end_ms.

    Deliberately derived from first_bar/interval math, NOT from the CSV's
    bars_1d/bars_4h_est columns: bars_4h_est is explicitly "unverified" for
    several Hyperliquid HIP-3 rows in the resolved universe CSV, so it cannot
    be trusted as the denominator for the expected-vs-actual check.
    """
    span_ms = end_ms - first_bar_ms
    if span_ms <= 0:
        return 0
    return span_ms // INTERVAL_MS[interval]


# --------------------------------------------------------------------------
# HTTP helpers (stdlib urllib only)
# --------------------------------------------------------------------------

class LoaderHTTPError(Exception):
    """A loader responded with a non-2xx HTTP status."""

    def __init__(self, status: int, body: Dict[str, Any]):
        self.status = status
        self.body = body
        message = body.get("errorMessage") or body.get("message") or body
        super().__init__(f"HTTP {status}: {message}")


def _http_json(
    url: str,
    method: str = "GET",
    payload: Optional[Dict[str, Any]] = None,
    timeout: float = HTTP_TIMEOUT_S,
) -> Tuple[int, Dict[str, Any]]:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            body = json.loads(raw.decode("utf-8")) if raw else {}
            return resp.status, body
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            body = json.loads(raw.decode("utf-8")) if raw else {}
        except (ValueError, UnicodeDecodeError):
            body = {"errorMessage": raw.decode("utf-8", "replace") if raw else str(exc)}
        raise LoaderHTTPError(exc.code, body) from exc


def preflight_check(venue_key: str, args: argparse.Namespace) -> Tuple[bool, Optional[str]]:
    """GET /api/v1/jobs on the loader. Any HTTP response (even a 4xx/5xx) means
    the process is up and reachable; only a connection-level failure (refused,
    DNS, timeout) counts as unreachable."""
    base_url = resolve_base_url(venue_key, args)
    url = f"{base_url}/api/v1/jobs"
    try:
        _http_json(url, method="GET", timeout=5)
        return True, None
    except LoaderHTTPError:
        return True, None
    except Exception as exc:  # noqa: BLE001 - deliberately broad: any of these means "unreachable"
        return False, str(exc)


def print_unreachable_error(venue_key: str, args: argparse.Namespace, err: str) -> None:
    cfg = LOADERS[venue_key]
    base_url = resolve_base_url(venue_key, args)
    repo_path = os.path.join(REPO_ROOT, cfg.repo_dir)
    print(f"ERROR: {cfg.venue_label} loader is not reachable at {base_url} ({err}).", file=sys.stderr)
    print("Start it with:", file=sys.stderr)
    print(
        f"  cd {repo_path} && export JAVA_HOME=$(/usr/libexec/java_home -v 21) && ./gradlew bootRun",
        file=sys.stderr,
    )
    print(f"(it should end up listening on port {cfg.port})", file=sys.stderr)


# --------------------------------------------------------------------------
# Universe CSV
# --------------------------------------------------------------------------

def load_universe(csv_path: str) -> List[Listing]:
    """Read the resolved universe CSV and return one Listing per usable row.

    Only the columns this script needs are extracted; the many other columns
    (fees, funding, cluster, dual_listed, bars_1d/bars_4h_est, hip3_dex, ...)
    belong to other consumers of this CSV and are ignored here.
    """
    if not os.path.isfile(csv_path):
        raise SystemExit(f"universe CSV not found: {csv_path}")

    listings: List[Listing] = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        missing = REQUIRED_CSV_COLUMNS - set(reader.fieldnames or [])
        if missing:
            raise SystemExit(f"universe CSV {csv_path} is missing required column(s): {sorted(missing)}")

        for lineno, row in enumerate(reader, start=2):  # header is line 1
            venue = (row.get("venue") or "").strip()
            api_symbol = (row.get("api_symbol") or "").strip()
            first_bar = (row.get("first_bar") or "").strip()
            underlying = (row.get("underlying") or "").strip()
            if not (venue and api_symbol and first_bar):
                print(
                    f"WARNING: {csv_path}:{lineno}: skipping row with a blank "
                    f"venue/api_symbol/first_bar ({row})",
                    file=sys.stderr,
                )
                continue
            listings.append(Listing(underlying=underlying, venue=venue, api_symbol=api_symbol, first_bar=first_bar))
    return listings


def parse_intervals(raw: str) -> List[str]:
    parts = [p.strip().lower() for p in raw.split(",") if p.strip()]
    if not parts:
        raise ValueError("--intervals must name at least one interval")
    seen: List[str] = []
    for p in parts:
        if p not in VALID_INTERVALS:
            raise ValueError(f"invalid --intervals value {p!r}; must be one of {VALID_INTERVALS}")
        if p not in seen:
            seen.append(p)
    return seen


def build_job_list(
    listings: List[Listing],
    venue_filter: str,
    intervals: List[str],
    only: Optional[str],
) -> List[JobSpec]:
    only_set = None
    if only:
        only_set = {s.strip().lower() for s in only.split(",") if s.strip()}

    jobs: List[JobSpec] = []
    for listing in listings:
        venue_key = listing.venue.lower()
        if venue_key not in LOADERS:
            print(
                f"WARNING: skipping {listing.api_symbol!r} - unknown venue {listing.venue!r} "
                f"(expected Binance or Hyperliquid)",
                file=sys.stderr,
            )
            continue
        if venue_filter != "all" and venue_key != venue_filter:
            continue
        if only_set is not None and listing.api_symbol.lower() not in only_set:
            continue
        for interval in intervals:
            jobs.append(JobSpec(venue_key=venue_key, listing=listing, interval=interval))
    return jobs


# --------------------------------------------------------------------------
# Progress file (resume support)
# --------------------------------------------------------------------------

def load_progress(progress_path: str) -> List[Dict[str, Any]]:
    if not os.path.isfile(progress_path):
        return []
    records: List[Dict[str, Any]] = []
    with open(progress_path, "r", encoding="utf-8") as f:
        for lineno, line in enumerate(f, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError as exc:
                print(
                    f"WARNING: {progress_path}:{lineno}: skipping unparseable progress line ({exc})",
                    file=sys.stderr,
                )
    return records


def completed_keys_map(
    records: List[Dict[str, Any]]
) -> Tuple[set, Dict[Tuple[str, str, str], Dict[str, Any]]]:
    """(venue, api_symbol, interval) keys already COMPLETED with data, per spec's resume rule."""
    keys: set = set()
    latest: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    for rec in records:
        if rec.get("status") == "COMPLETED" and (rec.get("records_loaded") or 0) > 0:
            key = (rec.get("venue"), rec.get("api_symbol"), rec.get("interval"))
            keys.add(key)
            latest[key] = rec  # progress file is append-only; the last write for a key wins
    return keys, latest


def append_progress_line(path: str, result: JobResult) -> None:
    record = {
        "venue": result.venue,
        "api_symbol": result.api_symbol,
        "interval": result.interval,
        "job_id": result.job_id,
        "topic": result.topic,
        "status": result.status,
        "records_loaded": result.records_loaded,
        "total_api_calls": result.total_api_calls,
        "start_time_ms": result.start_time_ms,
        "end_time_ms": result.end_time_ms,
        "elapsed_s": round(result.elapsed_s, 3),
        "error_message": result.error_message,
        "expected_bars": result.expected_bars,
        "pct_of_expected": round(result.pct_of_expected, 2) if result.pct_of_expected is not None else None,
        "timestamp": result.timestamp,
    }
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")
        f.flush()
        os.fsync(f.fileno())


def result_from_record(record: Dict[str, Any], venue_label: str) -> JobResult:
    """Rebuild a JobResult for a job resume is skipping, so it still shows up
    (as COMPLETED, or SHORT) in this run's summary using its originally
    recorded expected/pct values rather than being silently dropped."""
    return JobResult(
        venue=venue_label,
        api_symbol=record.get("api_symbol", "?"),
        interval=record.get("interval", "?"),
        job_id=record.get("job_id"),
        topic=record.get("topic"),
        status=record.get("status", "COMPLETED"),
        records_loaded=record.get("records_loaded") or 0,
        total_api_calls=record.get("total_api_calls"),
        start_time_ms=record.get("start_time_ms") or 0,
        end_time_ms=record.get("end_time_ms") or 0,
        elapsed_s=record.get("elapsed_s") or 0.0,
        error_message=record.get("error_message"),
        expected_bars=record.get("expected_bars") or 0,
        pct_of_expected=record.get("pct_of_expected"),
        timestamp=record.get("timestamp", ""),
        source="skipped",
    )


# --------------------------------------------------------------------------
# Ctrl-C handling
# --------------------------------------------------------------------------

_interrupted = False


def _sigint_handler(signum, frame) -> None:  # noqa: ANN001 - signal handler signature
    global _interrupted
    if _interrupted:
        # Second Ctrl-C: stop being polite, restore the default handler and
        # raise immediately so the process can be force-quit.
        signal.signal(signal.SIGINT, signal.default_int_handler)
        raise KeyboardInterrupt()
    _interrupted = True
    print(
        "\nCtrl-C received - finishing the in-flight job and writing its progress "
        "line, then stopping (press Ctrl-C again to quit immediately)...",
        file=sys.stderr,
    )


def install_sigint_handler() -> None:
    signal.signal(signal.SIGINT, _sigint_handler)


# --------------------------------------------------------------------------
# Job execution
# --------------------------------------------------------------------------

def execute_job(job: JobSpec, args: argparse.Namespace) -> JobResult:
    cfg = LOADERS[job.venue_key]
    base_url = resolve_base_url(job.venue_key, args)
    jobs_url = f"{base_url}/api/v1/jobs"

    first_bar_ms = parse_date_to_epoch_ms_utc(job.listing.first_bar)
    start_ms = first_bar_ms - ONE_DAY_MS
    end_ms = now_ms()
    expected = expected_bar_count(first_bar_ms, end_ms, job.interval)
    payload = {
        cfg.field_name: job.listing.api_symbol,
        "interval": job.interval,
        "startTime": start_ms,
        "endTime": end_ms,
    }

    t0 = time.monotonic()

    def _result(
        status: str,
        *,
        job_id: Optional[str] = None,
        topic: Optional[str] = None,
        records_loaded: int = 0,
        total_api_calls: Optional[int] = None,
        error_message: Optional[str] = None,
    ) -> JobResult:
        return JobResult(
            venue=cfg.venue_label,
            api_symbol=job.listing.api_symbol,
            interval=job.interval,
            job_id=job_id,
            topic=topic,
            status=status,
            records_loaded=records_loaded,
            total_api_calls=total_api_calls,
            start_time_ms=start_ms,
            end_time_ms=end_ms,
            elapsed_s=time.monotonic() - t0,
            error_message=error_message,
            expected_bars=expected,
            pct_of_expected=(records_loaded / expected * 100.0) if expected > 0 else None,
            timestamp=utc_now_iso(),
            source="run",
        )

    try:
        _, resp = _http_json(f"{jobs_url}/klines", method="POST", payload=payload)
    except Exception as exc:
        return _result("FAILED", error_message=f"job submission failed: {exc}")

    job_id = resp.get("id")
    if not job_id:
        return _result("FAILED", topic=resp.get("topic"), error_message=f"loader response had no job id: {resp}")

    final: Dict[str, Any] = resp
    timed_out = False
    timeout_s = args.timeout_min * 60.0
    poll_error: Optional[str] = None

    while True:
        if _interrupted:
            break
        try:
            _, final = _http_json(f"{jobs_url}/{job_id}")
            poll_error = None
        except Exception as exc:
            poll_error = f"poll error: {exc}"

        status = final.get("status")
        if status in ("COMPLETED", "FAILED"):
            break
        if time.monotonic() - t0 > timeout_s:
            timed_out = True
            break
        time.sleep(POLL_INTERVAL_S)

    status = final.get("status")
    records_loaded = int(final.get("recordsLoaded") or 0)
    total_api_calls = final.get("totalApiCalls")
    topic = final.get("topic")
    loader_error = final.get("errorMessage")

    if _interrupted and status not in ("COMPLETED", "FAILED"):
        return _result(
            "INTERRUPTED",
            job_id=job_id,
            topic=topic,
            records_loaded=records_loaded,
            total_api_calls=total_api_calls,
            error_message="interrupted by user (Ctrl-C) while polling; the loader-side job may still be running",
        )
    if timed_out:
        msg = loader_error or poll_error or (
            f"did not reach a terminal status within {args.timeout_min:.0f} min (last loader status: {status!r})"
        )
        return _result(
            "TIMEOUT", job_id=job_id, topic=topic, records_loaded=records_loaded,
            total_api_calls=total_api_calls, error_message=msg,
        )
    if status == "FAILED":
        return _result(
            "FAILED", job_id=job_id, topic=topic, records_loaded=records_loaded,
            total_api_calls=total_api_calls, error_message=loader_error or "loader reported FAILED",
        )
    if status == "COMPLETED" and records_loaded == 0:
        return _result(
            "EMPTY", job_id=job_id, topic=topic, records_loaded=0, total_api_calls=total_api_calls,
            error_message=loader_error or "loader reported COMPLETED but recordsLoaded == 0",
        )
    if status == "COMPLETED":
        return _result(
            "COMPLETED", job_id=job_id, topic=topic, records_loaded=records_loaded,
            total_api_calls=total_api_calls, error_message=loader_error,
        )

    return _result(
        "FAILED", job_id=job_id, topic=topic, records_loaded=records_loaded, total_api_calls=total_api_calls,
        error_message=poll_error or f"unexpected terminal loader status: {status!r}",
    )


# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------

def format_progress_line(index: int, total: int, r: JobResult) -> str:
    pct = f"{r.pct_of_expected:5.1f}%" if r.pct_of_expected is not None else "  n/a"
    flag = " [SHORT]" if r.is_short else ""
    return (
        f"[{index:>4}/{total}] {r.venue:<11} {r.api_symbol:<14} {r.interval:<3} "
        f"{r.status:<11} records={r.records_loaded:<9} expected~{r.expected_bars:<9} "
        f"{pct} elapsed={r.elapsed_s:7.1f}s{flag}"
    )


def print_dry_run(to_run: List[JobSpec], skipped: List[JobResult], args: argparse.Namespace) -> None:
    total = len(to_run) + len(skipped)
    filt_bits = [f"venue={args.venue}", f"intervals={','.join(args.intervals)}"]
    if args.only:
        filt_bits.append(f"only={args.only}")
    print(f"DRY RUN - {total} job(s) match filters ({', '.join(filt_bits)})")
    if skipped and not args.force:
        print(
            f"  {len(skipped)} already COMPLETED with data in {args.progress_file} "
            f"-> would be skipped (pass --force to redo them)"
        )
    print(f"  {len(to_run)} would actually be submitted, strictly one at a time, by venue:")
    by_venue = Counter(LOADERS[j.venue_key].venue_label for j in to_run)
    for label, count in sorted(by_venue.items()):
        print(f"    {label:<11}: {count}")
    print()

    total_run = len(to_run)
    for i, job in enumerate(to_run, start=1):
        cfg = LOADERS[job.venue_key]
        base_url = resolve_base_url(job.venue_key, args)
        first_bar_ms = parse_date_to_epoch_ms_utc(job.listing.first_bar)
        start_ms = first_bar_ms - ONE_DAY_MS
        end_ms = now_ms()
        expected = expected_bar_count(first_bar_ms, end_ms, job.interval)
        payload = {
            cfg.field_name: job.listing.api_symbol,
            "interval": job.interval,
            "startTime": start_ms,
            "endTime": end_ms,
        }
        print(
            f"[{i}/{total_run}] POST {base_url}/api/v1/jobs/klines  payload={json.dumps(payload)}  "
            f"(first_bar={job.listing.first_bar}, expected~{expected} bars)"
        )


def summarize(all_results: List[JobResult], run_count: int, skipped_count: int) -> bool:
    print("\n" + "=" * 78)
    print("SUMMARY")
    print("=" * 78)
    print(f"Total jobs considered : {len(all_results)}")
    print(f"  Skipped (resumed)   : {skipped_count}")
    print(f"  Run this session    : {run_count}")

    counts: Counter = Counter()
    for r in all_results:
        counts["SHORT" if r.is_short else r.status] += 1
    for status in ("COMPLETED", "SHORT", "EMPTY", "FAILED", "TIMEOUT", "INTERRUPTED"):
        if counts.get(status):
            print(f"    {status:<12}: {counts[status]}")

    def _print_group(title: str, items: List[JobResult]) -> None:
        if not items:
            return
        print(f"\n--- {title} ({len(items)}) ---")
        for r in items:
            pct = f"{r.pct_of_expected:.1f}%" if r.pct_of_expected is not None else "n/a"
            print(
                f"  {r.venue:<11} {r.api_symbol:<14} {r.interval:<3} "
                f"records={r.records_loaded} expected~{r.expected_bars} ({pct})  {r.error_message or ''}"
            )

    _print_group("SHORT (<90% of expected)", [r for r in all_results if r.is_short])
    _print_group("EMPTY", [r for r in all_results if r.status == "EMPTY"])
    _print_group("FAILED", [r for r in all_results if r.status == "FAILED"])
    _print_group("TIMEOUT", [r for r in all_results if r.status == "TIMEOUT"])
    _print_group("INTERRUPTED", [r for r in all_results if r.status == "INTERRUPTED"])

    ok = not any(r.status in BAD_STATUSES for r in all_results)
    print()
    print(
        "RESULT: "
        + ("OK - every job completed with data" if ok else "FAILED - see FAILED/EMPTY/TIMEOUT/INTERRUPTED entries above")
    )
    return ok


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Serially backfill the crypto/HIP-3 universe via the Binance and "
                     "Hyperliquid historical-data-loader HTTP APIs, one job at a time, with resume support.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  %(prog)s --dry-run\n"
            "  %(prog)s --dry-run --venue binance\n"
            "  %(prog)s --dry-run --only BTCUSDT,xyz:GOLD\n"
            "  %(prog)s --venue hyperliquid --intervals 4h\n"
            "  %(prog)s --force --timeout-min 45\n"
        ),
    )
    parser.add_argument("--venue", choices=["binance", "hyperliquid", "all"], default="all",
                        help="Which loader(s) to drive (default: all).")
    parser.add_argument("--intervals", default="4h,1d",
                        help="Comma-separated intervals to backfill (default: 4h,1d).")
    parser.add_argument("--only", default=None,
                        help="Comma-separated api_symbol values to restrict to (case-insensitive), "
                             "e.g. BTCUSDT or xyz:GOLD.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print the exact job list and payloads; submit nothing.")
    parser.add_argument("--force", action="store_true",
                        help="Ignore the progress file and re-run every job.")
    parser.add_argument("--progress-file", default=DEFAULT_PROGRESS_FILE,
                        help=f"Path to the resume/progress JSONL file (default: {DEFAULT_PROGRESS_FILE}).")
    parser.add_argument("--binance-url", default=DEFAULT_BINANCE_URL,
                        help=f"Base URL of the Binance historical-data-loader (default: {DEFAULT_BINANCE_URL}).")
    parser.add_argument("--hyperliquid-url", default=DEFAULT_HYPERLIQUID_URL,
                        help=f"Base URL of the Hyperliquid historical-data-loader "
                             f"(default: {DEFAULT_HYPERLIQUID_URL}).")
    parser.add_argument("--timeout-min", type=float, default=30.0,
                        help="Per-job polling timeout in minutes (default: 30).")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)

    try:
        args.intervals = parse_intervals(args.intervals)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    listings = load_universe(DEFAULT_CSV_PATH)
    all_jobs = build_job_list(listings, args.venue, args.intervals, args.only)
    if not all_jobs:
        only_bit = f" --only={args.only}" if args.only else ""
        print(
            f"No jobs matched --venue={args.venue} --intervals={','.join(args.intervals)}{only_bit}.",
            file=sys.stderr,
        )
        return 1

    progress_records = load_progress(args.progress_file)
    if args.force:
        skip_keys, skip_records = set(), {}
    else:
        skip_keys, skip_records = completed_keys_map(progress_records)

    to_run: List[JobSpec] = []
    skipped: List[JobResult] = []
    for job in all_jobs:
        cfg = LOADERS[job.venue_key]
        key = (cfg.venue_label, job.listing.api_symbol, job.interval)
        if key in skip_keys:
            skipped.append(result_from_record(skip_records[key], cfg.venue_label))
        else:
            to_run.append(job)

    if args.dry_run:
        print_dry_run(to_run, skipped, args)
        return 0

    # Preflight: fail fast, before submitting anything, if a loader we need isn't up.
    venues_in_play = sorted({job.venue_key for job in all_jobs})
    for venue_key in venues_in_play:
        ok, err = preflight_check(venue_key, args)
        if not ok:
            print_unreachable_error(venue_key, args, err)
            return 1

    install_sigint_handler()

    if skipped:
        print(
            f"Resuming: {len(skipped)} job(s) already COMPLETED with data in "
            f"{args.progress_file}; skipping them (use --force to redo everything)."
        )
    print(
        f"Running {len(to_run)} job(s) strictly one at a time "
        f"(poll every {POLL_INTERVAL_S:.0f}s, {args.timeout_min:.0f} min timeout/job)...\n"
    )

    run_results: List[JobResult] = []
    total = len(to_run)
    for i, job in enumerate(to_run, start=1):
        if _interrupted:
            break
        result = execute_job(job, args)
        append_progress_line(args.progress_file, result)
        print(format_progress_line(i, total, result))
        run_results.append(result)
        if _interrupted:
            break

    all_results = skipped + run_results
    ok = summarize(all_results, run_count=len(run_results), skipped_count=len(skipped))

    if _interrupted:
        print("\nStopped early: Ctrl-C.", file=sys.stderr)
        return 130
    return 0 if ok else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\nForce-quit.", file=sys.stderr)
        sys.exit(130)
