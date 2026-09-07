"""
Monthly screener job: fetches USDT-M Binance and Hyperliquid (main dex) candidates,
applies the eight thresholds seeded into `screener_run.filters` by Task 3
(SCREENER_FILTERS, reused from registry_seed rather than re-typed here), and can
write a new `draft` universe_version from whichever passing candidates already
have a `listing` row.

The central design: screen() is a PURE function. It takes already-fetched
candidates and a Filters instance and returns a ScreenResult -- no network call,
no database access. fetch_binance()/fetch_hyperliquid() do the I/O and nothing
else. This is what makes all eight thresholds testable without a venue, including
on their exact boundaries: boundary correctness silently changes which instruments
end up in the universe.

Candidate dict contract (what fetch_binance()/fetch_hyperliquid() must produce,
and all screen() ever reads):
    symbol             str    storage_symbol convention (e.g. 'BTCUSDT', or the
                                bare coin name on Hyperliquid's main dex)
    venue              str    'binance' | 'hyperliquid'
    oi_usd             float  open interest, USD notional
    vol_usd_24h        float  24h traded volume, USD notional
    history_days       float  days of trading history
    funding_apr        float  annualised funding rate, percent (may be negative)
    funding_sd         float  standard deviation of the funding rate, annualised percent
    ann_vol_pct        float  annualised volatility, percent
    efficiency_ratio   float  0..1 trend-efficiency measure
    is_hourly_funding  bool   True if funding settles on an interval that is
                                anomalously short FOR THAT VENUE

Endpoint scope and what it means for fetch accuracy (verified live 2026-09-07):
Binance is limited to exactly three endpoints per the task brief -- exchangeInfo,
the bulk (no ?symbol=) ticker/24hr, and the bulk premiumIndex -- none of which
carry open interest, funding-rate history, multi-day price history, or the
`fundingIntervalHours` flag (/fapi/v1/fundingInfo, out of scope). Hyperliquid is
limited to one call, metaAndAssetCtxs, scoped to the main perp dex only (the
brief's documented payload carries no `dex` parameter, so HIP-3 sub-dexes like
`xyz:*` are not enumerated here). Where the specified calls cannot supply a real
number, fetch_binance()/_binance_candidate() and fetch_hyperliquid()/
_hyperliquid_candidate() use a clearly-commented, honest proxy or placeholder
rather than a fabricated one -- see the comments at each field below. None of this
affects screen()'s own correctness: every filter's boundary is proven by the unit
tests directly, using constructed candidates, independent of what a live fetch can
or cannot measure.

write_draft() never inserts or updates `listing` or `instrument`: a passing
candidate whose storage_symbol has no existing listing is reported, not created --
creating one here would bypass the wire-symbol resolution that task 5.1b exists to
do, and a wrong wire symbol fails as an empty backfill rather than an error. It
also never touches an existing listing's row, so it cannot reproduce the
storage_symbol collision hole Task 3's review found in registry_seed (that hole
was in code that inserts/updates `listing`; this code only ever SELECTs from it).
"""
import argparse
import datetime as dt
import json
import math
import sys
import time
import urllib.request
from dataclasses import asdict, dataclass

from psycopg2.extras import Json

import registry_db
import registry_seed

HTTP_TIMEOUT_S = 15.0

BINANCE_BASE_URL = 'https://fapi.binance.com'
# Futures weight budget is 2400/min, not spot's 6000 (verified Phase 5). Three bulk
# calls are nowhere near that ceiling, but the brief asks for spacing regardless.
BINANCE_SLEEP_S = 0.15

HYPERLIQUID_URL = 'https://api.hyperliquid.xyz/info'
# metaAndAssetCtxs carries no listing-date field and no history endpoint is in this
# call's scope -- a generous constant, comfortably clear of min_history_days, stands
# in until a real listing-date source exists for Hyperliquid.
HYPERLIQUID_ASSUMED_HISTORY_DAYS = 1000.0
# No same-day OHLC in scope either (assetCtxs has markPx/midPx/prevDayPx/oraclePx,
# no high/low) -- a neutral constant stands in for a real trend-efficiency measurement.
HYPERLIQUID_ASSUMED_EFFICIENCY_RATIO = 0.5

# Canonical order, matching the table in the task brief. Used both for the order in
# which screen() checks a candidate and for stable report printing.
FILTER_NAMES = (
    'min_oi_usd',
    'min_history_days',
    'max_abs_funding_apr',
    'min_efficiency_ratio',
    'min_vol_usd_24h',
    'max_funding_sd',
    'max_ann_vol_pct',
    'exclude_hourly_funding',
)

DRAFT_INTERVALS = ('4h', '1d')
# Not the screener's to compute -- a draft is a candidate set, not an evidence set.
# Real tier/bar_count come from the Phase 5 coverage report (see registry_seed.py).
DRAFT_MEMBER_TIER = 'C'
DRAFT_MEMBER_BAR_COUNT = 0


@dataclass(frozen=True)
class Filters:
    min_oi_usd: float
    min_history_days: float
    max_abs_funding_apr: float
    min_efficiency_ratio: float
    min_vol_usd_24h: float
    max_funding_sd: float
    max_ann_vol_pct: float
    exclude_hourly_funding: bool


@dataclass(frozen=True)
class ScreenResult:
    passed: list
    rejected_by: dict          # filter name -> [symbol, ...], in candidate-input order
    screened_count: int
    filters: Filters            # carried through so write_draft() can record accurate
                                 # provenance in screener_run.filters without a second
                                 # parameter that could drift from what actually ran


@dataclass(frozen=True)
class WriteDraftResult:
    version_id: int
    screener_run_id: str
    member_count: int
    matched_listing_count: int
    unmatched_symbols: list     # passed the screen, but storage_symbol has no listing row


# ─────────────────────────────────────────────────────────────────────────────
# HTTP (stdlib urllib only)
# ─────────────────────────────────────────────────────────────────────────────

def _http_get_json(url: str):
    req = urllib.request.Request(url, headers={'Accept': 'application/json'})
    with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
        return json.loads(resp.read().decode('utf-8'))


def _http_post_json(url: str, payload: dict):
    data = json.dumps(payload).encode('utf-8')
    req = urllib.request.Request(
        url, data=data, method='POST',
        headers={'Accept': 'application/json', 'Content-Type': 'application/json'},
    )
    with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
        return json.loads(resp.read().decode('utf-8'))


# ─────────────────────────────────────────────────────────────────────────────
# Binance -- exchangeInfo + bulk ticker/24hr + bulk premiumIndex. Fetch does I/O
# and shape-mapping only; every filter decision lives in screen().
# ─────────────────────────────────────────────────────────────────────────────

def fetch_binance() -> list:
    """
    Three calls: exchangeInfo for the USDT-M perpetual contract list, then the
    bulk (no ?symbol=) ticker/24hr and premiumIndex calls for the whole exchange
    at once -- not one call per symbol. Spaced by BINANCE_SLEEP_S per the brief.
    """
    exchange_info = _http_get_json(f'{BINANCE_BASE_URL}/fapi/v1/exchangeInfo')
    time.sleep(BINANCE_SLEEP_S)
    tickers = _http_get_json(f'{BINANCE_BASE_URL}/fapi/v1/ticker/24hr')
    time.sleep(BINANCE_SLEEP_S)
    premiums = _http_get_json(f'{BINANCE_BASE_URL}/fapi/v1/premiumIndex')

    ticker_by_symbol = {t['symbol']: t for t in tickers}
    premium_by_symbol = {p['symbol']: p for p in premiums}

    now_ms = time.time() * 1000.0
    candidates = []
    for s in exchange_info.get('symbols', []):
        if (s.get('contractType') != 'PERPETUAL' or s.get('status') != 'TRADING'
                or s.get('quoteAsset') != 'USDT'):
            continue
        ticker = ticker_by_symbol.get(s['symbol'])
        premium = premium_by_symbol.get(s['symbol'])
        if ticker is None or premium is None:
            continue  # exchangeInfo lists it but the other two calls don't -- can't screen it
        candidates.append(_binance_candidate(s, ticker, premium, now_ms))
    return candidates


def _binance_candidate(symbol_info: dict, ticker: dict, premium: dict, now_ms: float) -> dict:
    symbol = symbol_info['symbol']
    onboard_ms = float(symbol_info.get('onboardDate') or 0)
    history_days = max(0.0, (now_ms - onboard_ms) / 86_400_000.0) if onboard_ms else 0.0

    high = float(ticker['highPrice'])
    low = float(ticker['lowPrice'])
    last = float(ticker['lastPrice'])
    open_ = float(ticker['openPrice'])
    day_range = high - low
    quote_volume = float(ticker.get('quoteVolume') or 0.0)

    funding_rate = float(premium.get('lastFundingRate') or 0.0)

    return {
        'symbol': symbol,
        'venue': 'binance',
        # No open-interest endpoint in this call's three-endpoint scope (see module
        # docstring) -- 24h quote volume doubles as the liquidity signal for both
        # min_oi_usd and min_vol_usd_24h on Binance candidates. Documented, not hidden.
        'oi_usd': quote_volume,
        'vol_usd_24h': quote_volume,
        'history_days': history_days,
        # premiumIndex has no fundingIntervalHours field (that's /fapi/v1/fundingInfo,
        # out of scope) -- annualised assuming the platform-default 8h/3-per-day interval.
        'funding_apr': funding_rate * 3 * 365 * 100.0,
        # A single current-point funding rate has no dispersion to measure -- no
        # history endpoint in this call's scope. Documented placeholder, not a
        # measurement; see the module docstring for why this doesn't weaken
        # max_funding_sd's own correctness (proven directly against synthetic data).
        'funding_sd': 0.0,
        # No price history in scope either: a same-day Parkinson-style range proxy,
        # annualised, stands in for a real multi-day realised-vol calculation.
        'ann_vol_pct': (day_range / last * 100.0 * math.sqrt(365)) if last else 0.0,
        # Single-bar analogue of Kaufman's efficiency ratio: net move over the day's
        # full range. |close-open| <= high-low always, so this is naturally in [0, 1].
        'efficiency_ratio': (abs(last - open_) / day_range) if day_range > 0 else 0.0,
        # /fapi/v1/fundingInfo (which flags the minority of symbols on a shortened
        # interval) is out of scope; every Binance candidate is conservatively assumed
        # to be on the platform default (non-hourly) interval.
        'is_hourly_funding': False,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Hyperliquid -- one call, main dex only.
# ─────────────────────────────────────────────────────────────────────────────

def fetch_hyperliquid() -> list:
    """
    One call, scoped to the main perp dex (the brief's one documented payload
    carries no `dex` field) -- HIP-3 sub-dexes such as `xyz:*` are not enumerated
    by this fetch; see the module docstring. Do NOT add submitBatchJobs-style
    per-asset calls here: a single metaAndAssetCtxs call already returns every
    main-dex asset's context in one response.
    """
    meta, asset_ctxs = _http_post_json(HYPERLIQUID_URL, {'type': 'metaAndAssetCtxs'})
    return [_hyperliquid_candidate(asset, ctx) for asset, ctx in zip(meta['universe'], asset_ctxs)]


def _hyperliquid_candidate(asset: dict, ctx: dict) -> dict:
    mark_px = float(ctx['markPx'])
    prev_day_px = float(ctx.get('prevDayPx') or mark_px)
    day_move_pct = (abs(mark_px - prev_day_px) / prev_day_px * 100.0) if prev_day_px else 0.0
    funding_hourly = float(ctx.get('funding') or 0.0)

    return {
        'symbol': asset['name'],
        'venue': 'hyperliquid',
        # openInterest is coin-denominated on this endpoint; markPx converts it to USD.
        'oi_usd': float(ctx.get('openInterest') or 0.0) * mark_px,
        'vol_usd_24h': float(ctx.get('dayNtlVlm') or 0.0),
        'history_days': HYPERLIQUID_ASSUMED_HISTORY_DAYS,
        # Hyperliquid funding settles hourly -- this rate already IS the per-hour rate.
        'funding_apr': funding_hourly * 24 * 365 * 100.0,
        'funding_sd': 0.0,  # one point in time; see fetch_binance's identical note above.
        # markPx vs prevDayPx is one real day-over-day move -- noisier than a proper
        # multi-day series would be, but genuine data, not a placeholder.
        'ann_vol_pct': day_move_pct * math.sqrt(365),
        'efficiency_ratio': HYPERLIQUID_ASSUMED_EFFICIENCY_RATIO,
        # Hourly settlement is Hyperliquid's platform-wide norm, not a per-symbol risk
        # flag the way Binance's minority-of-symbols shortened interval is: flagging
        # every Hyperliquid candidate here would exclude the whole venue whenever
        # exclude_hourly_funding is true, including the HIP-3 listings already in the
        # active universe. This filter means "anomalously short for THIS candidate's
        # own venue", which main-dex Hyperliquid categorically is not.
        'is_hourly_funding': False,
    }


# ─────────────────────────────────────────────────────────────────────────────
# screen() -- pure. No network, no database. See the module docstring for the
# candidate dict contract this function reads.
# ─────────────────────────────────────────────────────────────────────────────

def _failing_filters(candidate: dict, filters: Filters) -> list:
    """Every one of the eight checks below, in FILTER_NAMES order. A candidate can
    fail more than one; all of them are returned; report_by lists the candidate
    under every filter it actually failed, not just the first."""
    failing = []
    if candidate['oi_usd'] < filters.min_oi_usd:
        failing.append('min_oi_usd')
    if candidate['history_days'] < filters.min_history_days:
        failing.append('min_history_days')
    if abs(candidate['funding_apr']) > filters.max_abs_funding_apr:
        failing.append('max_abs_funding_apr')
    if candidate['efficiency_ratio'] < filters.min_efficiency_ratio:
        failing.append('min_efficiency_ratio')
    if candidate['vol_usd_24h'] < filters.min_vol_usd_24h:
        failing.append('min_vol_usd_24h')
    if candidate['funding_sd'] > filters.max_funding_sd:
        failing.append('max_funding_sd')
    if candidate['ann_vol_pct'] > filters.max_ann_vol_pct:
        failing.append('max_ann_vol_pct')
    if filters.exclude_hourly_funding and candidate['is_hourly_funding']:
        failing.append('exclude_hourly_funding')
    return failing


def screen(candidates: list, filters: Filters) -> ScreenResult:
    """
    Pure: makes no network call and touches no database. min_* thresholds are
    inclusive (candidate value == threshold passes); max_* thresholds are
    inclusive the same way. exclude_hourly_funding is a switch, not a threshold:
    when True, a candidate with is_hourly_funding=True is rejected; when False,
    is_hourly_funding is never even inspected.
    """
    passed = []
    rejected_by = {}
    for candidate in candidates:
        failing = _failing_filters(candidate, filters)
        if failing:
            for name in failing:
                rejected_by.setdefault(name, []).append(candidate['symbol'])
        else:
            passed.append(candidate)
    return ScreenResult(passed=passed, rejected_by=rejected_by, screened_count=len(candidates), filters=filters)


# ─────────────────────────────────────────────────────────────────────────────
# write_draft() -- the only function in this module that touches the database
# for anything but a read.
# ─────────────────────────────────────────────────────────────────────────────

def write_draft(conn, result: ScreenResult, run_id: str) -> WriteDraftResult:
    """
    Inserts a screener_run row, a draft universe_version, and universe_member rows
    at both DRAFT_INTERVALS for every passing candidate whose storage_symbol
    already has a `listing` row -- one transaction, mirroring registry_seed.seed():
    a half-written draft is worse than none, since a version can be read directly
    by id even before it is ever promoted to active.

    Never inserts or updates `listing` or `instrument`: this function only ever
    SELECTs from `listing` (to find the id to attach a member to). A passing
    candidate with no existing listing is collected into unmatched_symbols and
    reported, never created -- creating one here would bypass the wire-symbol
    resolution that task 5.1b exists to do, and a wrong wire symbol fails as an
    empty backfill rather than an error. Because it never writes `listing`, it
    cannot reproduce the storage_symbol collision hole Task 3's review found in
    registry_seed (that hole is in code that INSERTs/UPDATEs `listing`; there is
    no such statement anywhere in this function).
    """
    cur = conn.cursor()
    try:
        cur.execute(
            'INSERT INTO screener_run (id, run_at, filters, screened, passed) '
            'VALUES (%s, %s, %s, %s, %s)',
            (run_id, dt.datetime.now(dt.timezone.utc), Json(asdict(result.filters)),
             result.screened_count, len(result.passed)),
        )

        notes = (
            f"Draft from screener_run '{run_id}'. tier='{DRAFT_MEMBER_TIER}' and "
            f"bar_count={DRAFT_MEMBER_BAR_COUNT} for every member below: a draft is a "
            "candidate set, not an evidence set -- real tier/bar_count come from the "
            "Phase 5 coverage report, not from this screener."
        )
        cur.execute(
            "INSERT INTO universe_version (screener_run_id, status, notes) "
            "VALUES (%s, 'draft', %s) RETURNING id",
            (run_id, notes),
        )
        version_id = cur.fetchone()[0]

        symbols = [c['symbol'] for c in result.passed]
        listing_id_by_symbol = {}
        if symbols:
            cur.execute('SELECT storage_symbol, id FROM listing WHERE storage_symbol = ANY(%s)', (symbols,))
            listing_id_by_symbol = dict(cur.fetchall())

        unmatched_symbols = sorted(s for s in symbols if s not in listing_id_by_symbol)

        member_count = 0
        for listing_id in listing_id_by_symbol.values():
            for interval in DRAFT_INTERVALS:
                cur.execute(
                    'INSERT INTO universe_member (version_id, listing_id, interval, tier, '
                    '  bar_count, first_bar_at, signal_count, strategy_overrides, '
                    '  overrides_verified, enabled) '
                    'VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)',
                    (version_id, listing_id, interval, DRAFT_MEMBER_TIER, DRAFT_MEMBER_BAR_COUNT,
                     None, None, Json({}), False, True),
                )
                member_count += 1

        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return WriteDraftResult(
        version_id=version_id,
        screener_run_id=run_id,
        member_count=member_count,
        matched_listing_count=len(listing_id_by_symbol),
        unmatched_symbols=unmatched_symbols,
    )


# ─────────────────────────────────────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────────────────────────────────────

def _default_run_id() -> str:
    return f'sr_{dt.date.today():%Y_%m_%d}'


def _active_universe_symbols(conn) -> set:
    """Read-only: used for the dry-run's symmetric-difference report, never for a
    write decision."""
    with conn.cursor() as cur:
        cur.execute('SELECT DISTINCT storage_symbol FROM active_universe')
        return {row[0] for row in cur.fetchall()}


def _print_screen_report(result: ScreenResult) -> None:
    print(f'\nscreened : {result.screened_count}')
    print(f'passed   : {len(result.passed)}')
    print('\nrejected by filter:')
    any_rejections = False
    for name in FILTER_NAMES:
        symbols = result.rejected_by.get(name, [])
        if symbols:
            any_rejections = True
            print(f'  {name:<24s} {len(symbols):>4d}  {", ".join(symbols)}')
    if not any_rejections:
        print('  (none)')


def _print_symmetric_difference(passed_symbols: set, active_symbols: set) -> None:
    newly_passing = sorted(passed_symbols - active_symbols)
    no_longer_passing = sorted(active_symbols - passed_symbols)
    print(f'\nactive_universe symbols : {len(active_symbols)}')
    print("symmetric difference vs this run's passed set:")
    print(f'  in this run, not in active_universe ({len(newly_passing)}): {", ".join(newly_passing) or "(none)"}')
    print(f'  in active_universe, not in this run ({len(no_longer_passing)}): {", ".join(no_longer_passing) or "(none)"}')


def _print_write_summary(draft: WriteDraftResult) -> None:
    print(f"\n=== draft universe_version {draft.version_id} (screener_run '{draft.screener_run_id}') ===")
    print(f'listings matched : {draft.matched_listing_count}')
    print(f'members written  : {draft.member_count}  ({len(DRAFT_INTERVALS)} intervals x {draft.matched_listing_count} listings)')
    if draft.unmatched_symbols:
        print(f'\n{len(draft.unmatched_symbols)} symbol(s) passed screening but not in the registry; add via a resolved seed:')
        for s in draft.unmatched_symbols:
            print(f'  - {s}')


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dsn', default=None, help='Postgres DSN; defaults to REGISTRY_DSN')
    parser.add_argument('--dry-run', action='store_true',
                         help='Print the pass/reject report and the symmetric difference; write '
                              'nothing. This is the default behaviour even without the flag.')
    parser.add_argument('--write', action='store_true',
                         help='Write a draft universe_version. Ignored (dry-run wins) if --dry-run is also given.')
    parser.add_argument('--run-id', default=None, help='screener_run id (default: sr_<today>, e.g. sr_2026_09_07)')
    args = parser.parse_args(argv)

    run_id = args.run_id or _default_run_id()
    filters = Filters(**registry_seed.SCREENER_FILTERS)

    write = args.write
    if args.write and args.dry_run:
        print('WARNING: both --write and --dry-run given; --dry-run wins, nothing will be written.', file=sys.stderr)
        write = False

    print('Fetching Binance candidates (exchangeInfo, ticker/24hr, premiumIndex)...')
    binance = fetch_binance()
    print(f'  {len(binance)} Binance USDT-M perpetual candidates')

    print('Fetching Hyperliquid candidates (metaAndAssetCtxs, main dex)...')
    hyperliquid = fetch_hyperliquid()
    print(f'  {len(hyperliquid)} Hyperliquid candidates')

    result = screen(binance + hyperliquid, filters)
    _print_screen_report(result)

    conn = registry_db.connect(args.dsn)
    try:
        active_symbols = _active_universe_symbols(conn)
        passed_symbols = {c['symbol'] for c in result.passed}
        _print_symmetric_difference(passed_symbols, active_symbols)

        if not write:
            print('\nDRY RUN -- nothing written. Pass --write (without --dry-run) to create a draft universe_version.')
            return 0

        draft = write_draft(conn, result, run_id)
    finally:
        conn.close()

    _print_write_summary(draft)
    return 0


if __name__ == '__main__':
    sys.exit(main())
