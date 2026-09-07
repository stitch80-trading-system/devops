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
    symbol             str          storage_symbol convention (e.g. 'BTCUSDT', or
                                       the bare coin name on Hyperliquid's main dex)
    venue              str          'binance' | 'hyperliquid'
    oi_usd             float|None   open interest, USD notional
    vol_usd_24h        float        24h traded volume, USD notional
    history_days       float|None   days of trading history
    funding_apr        float|None   annualised funding rate, percent (may be negative)
    funding_sd         float|None   standard deviation of the funding rate, annualised percent
    ann_vol_pct        float|None   annualised volatility, percent
    efficiency_ratio   float|None   0..1 trend-efficiency measure
    is_hourly_funding  bool|None    True if funding settles on an interval that is
                                       anomalously short for a standard perpetual
    funding_interval_hours float|None  the real settlement interval, in hours,
                                       that is_hourly_funding above is derived
                                       from (fix round 4); None only when
                                       genuinely unavailable -- never a guessed
                                       default
    contract_type      str          Binance's raw exchangeInfo contractType
                                       ('PERPETUAL' | 'TRADIFI_PERPETUAL', fix
                                       round 3) or the constant 'PERPETUAL' for
                                       every Hyperliquid main-dex candidate (see
                                       fetch_hyperliquid()). Never read by
                                       screen() -- carried through so a reader of
                                       the output can tell a tokenised-equity/
                                       commodity/index perpetual from an ordinary
                                       crypto one.

None on any field other than symbol/venue/vol_usd_24h/contract_type means "not
measured for this candidate" -- see "Unscreenable", below. It is never a
guessed number.

Endpoint scope (fix round 1, verified live 2026-09-08): fetch_binance() now makes
three bulk calls (exchangeInfo, ticker/24hr, premiumIndex), a fourth bulk call
(fundingInfo, the per-symbol funding-interval override list), and three PER-SYMBOL
calls for every surviving USDT-M perpetual candidate -- openInterest, a funding-rate
history, and a BINANCE_KLINES_LIMIT-day klines window (see BINANCE_SLEEP_S,
CORRELATION_WINDOW_DAYS and EFFICIENCY_RATIO_WINDOW_DAYS below for the rate-limit
and window-size reasoning -- one klines call is fetched per symbol and sliced two
different ways, not fetched twice).
fetch_hyperliquid() is still exactly the one call from the original task brief,
metaAndAssetCtxs, main dex only (its documented payload carries no `dex` parameter,
so HIP-3 sub-dexes such as `xyz:*` are not enumerated here).

Round 0 (commit 6ae22b7) scoped fetch_binance() to three bulk calls only, per that
round's dispatch. That scope carried no open interest, funding-rate history,
multi-day price history, or per-symbol funding-interval flag, so oi_usd, funding_sd,
ann_vol_pct, efficiency_ratio and is_hourly_funding were built from placeholders
that silently disabled five of the eight filters -- see task-5-report.md's "Fix
round 1" section for the full accounting of what was broken and why. This round
fetches the real thing instead, wherever a venue call for it exists. Where none
does -- Hyperliquid has no per-symbol listing-date, funding-history, or reliable
multi-day price-series endpoint in this round's scope (candleSnapshot's windowing
is documented as "not characterizable" by the Phase 5 handoff: deterministic, but
with no coherent rule, and the window size is load-bearing rather than a
performance knob) -- the candidate's field is None. Never a fabricated number
either way: this is the rule for this round, "measure, or refuse."

Fix round 2 (verified live 2026-09-08): round 1 reused CORRELATION_WINDOW_DAYS (136
days) as the window for BOTH ann_vol_pct and efficiency_ratio, on a mistaken
justification that reusing correlation clustering's window kept the screener
"asking the same question" as that research. It does not -- correlation gets MORE
stable over a longer lookback, but Kaufman's Efficiency Ratio is a SHORT-horizon
trend measure that decays roughly as 1/sqrt(N) over any round-tripping path, so a
136-day window drove it toward zero for almost anything that wasn't monotonically
trending for four and a half months. Live evidence: BTCUSDT measured
efficiency_ratio = 0.0119 over 136 days against the 0.20 threshold, versus
0.29-0.40 over 20/30/50 days -- and min_efficiency_ratio was the sole reason
BTCUSDT, and 483 of 528 Binance candidates overall (91.6%), failed the full sweep.
Fixed by giving efficiency_ratio its own EFFICIENCY_RATIO_WINDOW_DAYS constant --
see that constant's own comment for why 30, and for the honest admission that the
original research's efficiency-ratio window (if it used one at all) is not
recorded anywhere in this project, unlike CORRELATION_WINDOW_DAYS. See
task-5-report.md's "Fix round 2" section for the full accounting, including why
the number was chosen for stated statistical reasons rather than tuned to
reproduce any particular pass count.

Fix round 3 (verified live 2026-09-08): fetch_binance()'s exchangeInfo filter
accepted only contractType == 'PERPETUAL', silently excluding every Binance
TRADIFI_PERPETUAL listing -- the tokenised equity/commodity/index perpetuals
(AAPLUSDT, TSLAUSDT, SPYUSDT, XAUUSDT, and 186 more TRADING+USDT contracts live
on the venue today, verified live). Every equity, commodity and index listing in
the seeded universe is one of these; the exclusion was total, not partial, and
invisible to every filter report because an excluded candidate never reaches
screen() at all -- it is not rejected, not unscreenable, simply never looked at.
Fixed by accepting both contractType values (BINANCE_ACCEPTED_CONTRACT_TYPES
below, status == 'TRADING' still required); the raw contractType is now also
carried onto the candidate as contract_type so a reader of the output can tell
the two apart.

Checked live rather than assumed, per this round's own dispatch: the bulk
(ticker/24hr, premiumIndex, fundingInfo) and per-symbol (openInterest,
fundingRate, klines) endpoints all return the same shape for TRADIFI_PERPETUAL
symbols as for ordinary PERPETUAL ones, including for a same-day-onboarded
symbol (HK0992USDT: 1 kline, 21 funding records at check time, no error) -- the
existing len(closes) < 2 / len(rates) < 2 None-guards already handle that
short-history case correctly with no change needed. TRADIFI klines do NOT gap or
flatten on non-trading days: a 30-day inspection of XAUUSDT/TSLAUSDT/AAPLUSDT
daily bars found real, non-flat OHLC movement on every single calendar day
including weekends -- weekend volume is real but consistently thinner (mean
weekday vs. mean weekend quote-volume ratio: XAUUSDT 8.9x, TSLAUSDT 9.3x,
AAPLUSDT 7.4x), never zero, never frozen. This is the same "continuous, merely
thin" shape the Phase 5 handoff already documented for Hyperliquid's HIP-3
tokenised assets, not a frozen real-world cash-market close. So ann_vol_pct/
efficiency_ratio computed from TRADIFI klines are left here as real, measured
values, not forced to None -- live evidence gave no reason to trust them less
than any other candidate's.

Found, not fixed -- out of this round's dispatched scope, flagged here the same
way round 1 flagged funding_apr's hourly gap before round 2 fixed it:
is_hourly_funding's periods_per_year (see _binance_candidate()) is a binary --
24*365 if hourly, else 3*365 (i.e. assumed 8h) -- that no longer matches live
reality for most candidates. fundingInfo today lists an explicit interval for
EVERY TRADING+USDT contract on the venue (0 absences observed, TRADIFI and
ordinary alike -- the "absent means default 8h" branch is live-dormant today,
not dead: still the documented fallback, so it stays). Of those real intervals:
24 of 190 TRADIFI_PERPETUAL contracts AND 417 of 528 ordinary PERPETUAL
contracts settle every 4 hours, not 1 or 8 -- collapsed into the "not hourly"
branch, this understates their annualised funding_apr/funding_sd by 2x. This
predates and is independent of the TRADIFI fix above -- it already affected the
majority of plain crypto candidates before this round touched anything -- so it
is reported here rather than fixed as a drive-by.

Fix round 4 (verified live 2026-09-08): is_hourly_funding's periods_per_year --
flagged, not fixed, at the end of round 3 above -- was a binary (24*365 if
hourly else 3*365, i.e. assumed 8h) even though fundingInfo lists a real,
explicit interval for every TRADING+USDT symbol on the venue today (0 absences
observed, TRADIFI and ordinary alike -- reconfirmed this round). Of 528 live
ordinary PERPETUAL contracts, 417 settle every 4 hours, not 8; of 190
TRADIFI_PERPETUAL contracts, 24 do. Collapsed into the "not hourly" branch,
every one of those 441 candidates had funding_apr and funding_sd understated by
exactly 2x -- e.g. AEROUSDT's live lastFundingRate (0.00005) annualised to
5.475% under the old assumed-8h path versus the correct 10.95% at its real 4h
interval, misjudging it against max_abs_funding_apr and max_funding_sd
(thresholds 12 and 35 -- see registry_seed.SCREENER_FILTERS) on a number that
was never the real one.

Fixed by carrying the real interval on the candidate (funding_interval_hours,
new this round) and computing periods_per_year directly from it -- 24 /
interval_hours * 365, see _funding_periods_per_year() -- as the one shared
value funding_apr and funding_sd both read, the same sharing round 2 already
established between them; only the formula behind that shared value has
changed. is_hourly_funding is now purely a derived view of the interval (== 1),
kept only because exclude_hourly_funding needs a boolean, not an hours value --
it is no longer itself an independently stored fact, on either venue (see
_hyperliquid_candidate()). fetch_binance()'s "absent from fundingInfo means the
platform default" fallback (see its own comment) is unchanged and still
applies -- live-dormant today, not dead, per the 0 absences above. A symbol
whose interval is present but genuinely unusable (never observed live, but not
a shape ruled out by fundingInfo's own documentation) resolves to None rather
than being defaulted -- exactly like any other missing input in this module: it
makes the candidate unscreenable for max_abs_funding_apr, max_funding_sd, and
(while the switch is active) exclude_hourly_funding, never silently treated as
an 8h symbol.

Unscreenable: screen() now has a third outcome besides passed and rejected. A
candidate whose field for some ACTIVE filter is None cannot be judged against
that filter, and a partial judgement is not a judgement -- so it is judged
against none of them. It is reported via ScreenResult.unscreenable_by (keyed by
the filter whose input was missing, symmetric with rejected_by) and appears in
neither passed nor rejected_by. exclude_hourly_funding is the one filter that is
sometimes inactive; a None is_hourly_funding never makes a candidate unscreenable
while exclude_hourly_funding is False, the same short-circuit _failing_filters()
itself already uses for that switch. write_draft() refuses to run at all -- before
any WRITE statement -- while any candidate is unscreenable, while the run
screened zero candidates, or while any active-universe listing went unevaluated
(a different condition entirely, about candidates that never existed for
screen() to classify at all -- see "Unevaluated", directly below): see
UnscreenableRun.

Unevaluated (fix round 3): a fourth outcome, but not one screen() itself
produces -- it describes a listing that never reached screen() as a candidate
at all, so it cannot appear in passed, rejected_by, or unscreenable_by no matter
how those are defined. contractType != 'PERPETUAL' silently excluding every
Binance TRADIFI_PERPETUAL listing (see "Fix round 3" above) was one concrete way
this happened; the general form -- comparing the active universe against what
actually got fetched, rather than trusting a fetch filter to have returned
everything it should have -- catches the next one too, whatever shape it takes
(a new contract type, a delisted symbol, a venue rename), without being told
about it individually. _unevaluated_symbols() computes it: the active-universe
symbols for SCREENED_VENUES (the venues this module's main() always fetches --
not Yahoo, which no fetch here has ever covered, a disclosed and separate scope
gap) minus every symbol screen() actually classified. write_draft() refuses
outright, before any write statement, while this set is non-empty -- the same
precedent as the unscreenable guard, and deliberately not softened for the two
conditions already known to make it non-empty today (233 unscreenable
Hyperliquid candidates already block --write regardless; the 19 XYZ:* HIP-3
sub-dex listings, a pre-existing and separately disclosed fetch_hyperliquid()
scope gap, sit on a covered venue and so are correctly "unevaluated" too, not
exempted just because that particular gap is already documented elsewhere).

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
import statistics
import sys
import time
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass

from psycopg2.extras import Json

import registry_db
import registry_seed

HTTP_TIMEOUT_S = 15.0

BINANCE_BASE_URL = 'https://fapi.binance.com'
# Futures weight budget is 2400/min, not spot's 6000 (verified Phase 5). Spacing
# every call -- bulk and per-symbol alike -- by this keeps the three per-symbol
# calls this round adds nowhere near that ceiling even across ~500+ symbols.
BINANCE_SLEEP_S = 0.15
# /fapi/v1/fundingRate's own max; 1000 records at the default 8h interval is
# ~333 days of history, comfortably more than one funding cycle's worth of
# dispersion to measure a standard deviation from.
BINANCE_FUNDING_HISTORY_LIMIT = 1000
# Binance's documented platform default (Get Funding Rate Info): a symbol absent
# from the bulk fundingInfo response is on this interval -- a verified venue
# semantic, not a guess (see fetch_binance()'s own comment for the citation).
# Fix round 4: used to actually resolve that absence to a real number so
# periods_per_year can be computed the same way regardless of whether a symbol's
# interval came from fundingInfo directly or from this fallback -- see
# _binance_candidate() and the module docstring's "Fix round 4" paragraph.
BINANCE_DEFAULT_FUNDING_INTERVAL_HOURS = 8
# The correlation window docs/CONTEXT.md's Cluster entry defines: "A correlation
# group at rho >= 0.7 over 136 days of returns" (also 006-instrument-registry.sql's
# instrument.cluster_id comment). This screener does not itself compute a
# correlation -- it reuses this number as ann_vol_pct's window (see
# _ann_vol_and_efficiency() below), because an annualised-volatility estimate is a
# spread that gets MORE reliable with more daily observations, so asking it over
# the same long window correlation clustering already uses is a defensible reuse,
# not a re-decision. Fix round 1 also reused this number as efficiency_ratio's
# window; fix round 2 undid that -- see EFFICIENCY_RATIO_WINDOW_DAYS below and the
# module docstring's "Fix round 2" paragraph for why that reuse was wrong.
CORRELATION_WINDOW_DAYS = 136
# Kaufman's Efficiency Ratio is a SHORT-horizon trend measure, not a spread: for a
# path that isn't monotonically trending, ER decays roughly as 1/sqrt(N) as the
# window N grows, because a chopping price's total path length grows roughly with
# N while its net displacement does not. Reusing CORRELATION_WINDOW_DAYS (136 days)
# here was fix round 1's defect -- see the module docstring's "Fix round 2"
# paragraph for the live BTCUSDT numbers and the full-sweep rejection count that
# exposed it.
#
# 30 is a deliberate choice for this round, not a recovered fact: unlike
# CORRELATION_WINDOW_DAYS (cited verbatim in docs/CONTEXT.md's Cluster entry), no
# artifact in this project records what window, if any, the original 2026-09-02
# research used for an efficiency-ratio-shaped filter. 30 trading days is a
# conventional short-to-medium trend-following lookback (on the order of a monthly
# moving-average window), chosen for that statistical reason -- not by searching
# for whatever window best reproduces this round's or any prior round's pass
# count, which would fit the screener to its own output rather than measure
# anything. See task-5-report.md's "Fix round 2" section for the reasoning and for
# what this window actually produces against the seeded universe, reported
# as-measured rather than tuned.
EFFICIENCY_RATIO_WINDOW_DAYS = 30
# fetch_binance() makes exactly one klines call per symbol; it must not become two
# just because ann_vol_pct and efficiency_ratio now read two different windows off
# it. Fetching the longer of the two and slicing the shorter one out of it
# afterward (see _ann_vol_and_efficiency()) keeps the per-symbol call count at
# three, unchanged from fix round 1.
BINANCE_KLINES_LIMIT = max(CORRELATION_WINDOW_DAYS, EFFICIENCY_RATIO_WINDOW_DAYS)

# Binance lists two contract types shaped like a USDT-margined perpetual:
# 'PERPETUAL' (crypto) and 'TRADIFI_PERPETUAL' (tokenised equities/commodities/
# indices -- AAPLUSDT, TSLAUSDT, SPYUSDT, XAUUSDT, and 186 more live on the venue
# today, verified 2026-09-08). Fix round 3: fetch_binance() accepted only the
# first for two rounds, silently excluding the second in its entirety -- every
# equity/commodity/index listing in the seeded universe is one of these. See the
# module docstring's "Fix round 3" paragraph.
BINANCE_ACCEPTED_CONTRACT_TYPES = ('PERPETUAL', 'TRADIFI_PERPETUAL')

HYPERLIQUID_URL = 'https://api.hyperliquid.xyz/info'
# Confirmed against Hyperliquid's own docs (fetched 2026-09-08):
# https://hyperliquid.gitbook.io/hyperliquid-docs/trading/funding --
# "The funding rate on Hyperliquid is paid every hour ... funding is paid every
# hour at one eighth of the computed rate for each hour." This also corroborates
# _hyperliquid_candidate()'s funding_apr math below, which has annualised
# ctx['funding'] as an hourly rate (x24x365) since round 0. A real, venue-wide
# measurement of the settlement interval, not a per-symbol guess -- see rule 2 of
# the fix-round brief. Fix round 4: is_hourly_funding is derived from this
# (== 1) rather than stored as its own independent fact, the same "carry the
# interval, derive the boolean" shape the Binance side now has -- see
# _hyperliquid_candidate() and _binance_candidate().
HYPERLIQUID_FUNDING_INTERVAL_HOURS = 1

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

# The two venues main() unconditionally fetches every run -- there is no flag to
# screen only one. Fix round 3's general guard (see _unevaluated_symbols() and
# the module docstring's "Unevaluated" paragraph) compares the active universe
# against what was actually evaluated, scoped to these venues: a Yahoo listing
# (no fetch in this module has ever covered that venue, a disclosed and separate
# scope gap) is out of scope entirely, not "unevaluated" in this guard's sense.
SCREENED_VENUES = ('binance', 'hyperliquid')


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
    unscreenable_by: dict      # filter name -> [symbol, ...], the input that was None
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


class UnscreenableRun(Exception):
    """write_draft refuses to run while any candidate is unscreenable, or while the
    run screened zero candidates: a draft universe_version must never record a
    threshold in screener_run.filters that was not genuinely applied to every
    candidate the run counted as screened."""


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
# Binance -- exchangeInfo + bulk ticker/24hr + bulk premiumIndex + bulk fundingInfo,
# then three PER-SYMBOL calls per surviving candidate. Fetch does I/O and
# shape-mapping only; every filter decision lives in screen().
# ─────────────────────────────────────────────────────────────────────────────

def fetch_binance(limit: int | None = None) -> list:
    """
    Four bulk calls (no ?symbol=) for the whole exchange at once, then three
    PER-SYMBOL calls (openInterest, fundingRate history, klines) for every
    candidate that survives the bulk filtering -- capped to the first `limit` of
    them when given, so a smoke test doesn't have to pay for the full sweep.
    Every call, bulk or per-symbol, is spaced by BINANCE_SLEEP_S.
    """
    exchange_info = _http_get_json(f'{BINANCE_BASE_URL}/fapi/v1/exchangeInfo')
    time.sleep(BINANCE_SLEEP_S)
    tickers = _http_get_json(f'{BINANCE_BASE_URL}/fapi/v1/ticker/24hr')
    time.sleep(BINANCE_SLEEP_S)
    premiums = _http_get_json(f'{BINANCE_BASE_URL}/fapi/v1/premiumIndex')
    time.sleep(BINANCE_SLEEP_S)
    # Bulk, no ?symbol= -- Binance's documented semantic (Get Funding Rate Info):
    # this lists ONLY symbols with a non-default fundingIntervalHours. A symbol
    # absent here is on the platform default (BINANCE_DEFAULT_FUNDING_INTERVAL_HOURS,
    # today 8h) -- that is a documented venue semantic, not a placeholder, applied
    # below via the funding_interval_hours_by_symbol.get(symbol, ...) default.
    # Verified live (fix round 3, reconfirmed fix round 4): every TRADING+USDT
    # symbol on the venue today, TRADIFI_PERPETUAL and ordinary PERPETUAL alike,
    # is actually present here (0 absences observed) -- this branch is
    # live-dormant, not dead: it is still the documented fallback if that ever
    # changes, so it stays. See the module docstring's "Fix round 4" paragraph
    # for what the real, present intervals are and how they are now used.
    funding_info = _http_get_json(f'{BINANCE_BASE_URL}/fapi/v1/fundingInfo')
    time.sleep(BINANCE_SLEEP_S)

    ticker_by_symbol = {t['symbol']: t for t in tickers}
    premium_by_symbol = {p['symbol']: p for p in premiums}
    funding_interval_hours_by_symbol = {f['symbol']: f['fundingIntervalHours'] for f in funding_info}

    now_ms = time.time() * 1000.0
    to_fetch = []
    for s in exchange_info.get('symbols', []):
        if (s.get('contractType') not in BINANCE_ACCEPTED_CONTRACT_TYPES
                or s.get('status') != 'TRADING' or s.get('quoteAsset') != 'USDT'):
            continue
        ticker = ticker_by_symbol.get(s['symbol'])
        premium = premium_by_symbol.get(s['symbol'])
        if ticker is None or premium is None:
            continue  # exchangeInfo lists it but the other two calls don't -- can't screen it
        to_fetch.append((s, ticker, premium))

    if limit is not None:
        to_fetch = to_fetch[:limit]

    candidates = []
    for symbol_info, ticker, premium in to_fetch:
        symbol = symbol_info['symbol']
        # Fix round 4: resolved to the real value right here, not left as a raw
        # maybe-None for _binance_candidate() to interpret -- absence from
        # fundingInfo means the documented platform default (see the comment on
        # the fundingInfo call above), applied with a plain dict-.get() default so
        # "absent" can never be confused with "present but unusable"
        # (_binance_candidate()'s concern -- a different, genuinely unavailable
        # case; see its own comment).
        funding_interval_hours = funding_interval_hours_by_symbol.get(
            symbol, BINANCE_DEFAULT_FUNDING_INTERVAL_HOURS)
        # A handful of real, currently-live Binance perpetuals carry non-ASCII
        # symbol names (e.g. the CN-market memecoins seen in round 0's live output:
        # "币安人生USDT", "牛来USDT") -- quote() percent-encodes
        # them so http.client's request-line ASCII encode doesn't raise. The three
        # bulk calls above never hit this because none of them puts a symbol in a URL.
        symbol_qs = urllib.parse.quote(symbol, safe='')

        oi_raw = _http_get_json(f'{BINANCE_BASE_URL}/fapi/v1/openInterest?symbol={symbol_qs}')
        time.sleep(BINANCE_SLEEP_S)
        funding_history_raw = _http_get_json(
            f'{BINANCE_BASE_URL}/fapi/v1/fundingRate?symbol={symbol_qs}&limit={BINANCE_FUNDING_HISTORY_LIMIT}')
        time.sleep(BINANCE_SLEEP_S)
        klines_raw = _http_get_json(
            f'{BINANCE_BASE_URL}/fapi/v1/klines?symbol={symbol_qs}&interval=1d&limit={BINANCE_KLINES_LIMIT}')
        time.sleep(BINANCE_SLEEP_S)

        candidates.append(_binance_candidate(
            symbol_info, ticker, premium, now_ms, oi_raw, funding_history_raw,
            klines_raw, funding_interval_hours))
    return candidates


def _funding_periods_per_year(interval_hours):
    """
    The number of funding periods in a year for a real settlement interval, in
    hours: 24 / interval_hours periods per day, times 365 days. Fix round 4:
    shared by funding_apr and funding_sd in _binance_candidate() -- computed
    here once, in one place, so the two can never drift by deriving it two
    different ways (the same single-variable sharing round 2 already
    established between them; only the formula behind that shared value has
    changed). Replaces a binary that assumed every non-hourly symbol settled on
    the 8h platform default -- see the module docstring's "Fix round 4"
    paragraph for the live distribution that made that assumption wrong for
    most candidates (417 of 528 ordinary PERPETUAL contracts, 24 of 190
    TRADIFI_PERPETUAL, settle every 4h, not 8h).

    None in, None out: an interval that could not be measured (see
    _binance_candidate()) yields no periods_per_year -- never a guessed one.
    """
    if interval_hours is None:
        return None
    return 24.0 / interval_hours * 365.0


def _annualised_funding_sd(rates: list, periods_per_year: float):
    """
    Population standard deviation of a real per-period funding-rate series (raw
    decimals straight from /fapi/v1/fundingRate, e.g. 0.0001 for 0.01%), expressed
    as an annualised percentage. A standard deviation is a spread, not a mean, so
    it is annualised by sqrt(periods) -- the same convention _ann_vol_and_efficiency
    below uses for ann_vol_pct -- and NOT funding_apr's linear periods-per-year
    scaling, which is correct for a mean rate but would overstate a spread.

    None with fewer than two rates: a standard deviation needs at least two points
    to mean anything, and a guessed number here is exactly what this fix round
    exists to remove. This is what max_funding_sd was always meant to measure.
    None periods_per_year (fix round 4: a genuinely unavailable funding interval,
    never substituted -- see _binance_candidate()) also yields None, for the same
    reason: no real periods_per_year means no real annualisation.
    """
    if len(rates) < 2 or periods_per_year is None:
        return None
    return statistics.pstdev(rates) * 100.0 * math.sqrt(periods_per_year)


def _ann_vol_and_efficiency(closes: list):
    """
    From a real daily-close series (Binance /fapi/v1/klines, up to
    BINANCE_KLINES_LIMIT bars -- fewer for a recently-listed symbol). The two
    statistics deliberately read two different windows off this one series -- see
    CORRELATION_WINDOW_DAYS's and EFFICIENCY_RATIO_WINDOW_DAYS's own comments, and
    the module docstring's "Fix round 2" paragraph, for why they must not share one.

    ann_vol_pct is the population standard deviation of daily returns over the
    FULL series passed in, annualised by sqrt(365) -- the same sqrt(365) convention
    the single-day Parkinson-style proxy this replaces already used. A standard
    deviation is a spread estimate that only gets more reliable with more
    observations, so it is deliberately NOT cut down to efficiency_ratio's shorter
    window.

    efficiency_ratio is Kaufman's Efficiency Ratio: |net price change| over the
    sum of every day's absolute price change, computed over only the TRAILING
    EFFICIENCY_RATIO_WINDOW_DAYS closes of the series passed in (whatever is
    available, if the series is shorter than that -- the same "measure over
    however much real data exists" behaviour every other field in this module
    already has for a young symbol; the len(closes) < 2 guard below still applies
    to that shorter slice). Naturally in [0, 1], because the total path length can
    never be less than the net displacement -- the same property the single-bar
    |close-open|/(high-low) proxy round 0 used had.

    (None, None) with fewer than two closes: no return, and therefore no
    measurement, can be taken from a single price.
    """
    if len(closes) < 2:
        return None, None
    returns = [(closes[i] - closes[i - 1]) / closes[i - 1] for i in range(1, len(closes))]
    ann_vol_pct = statistics.pstdev(returns) * 100.0 * math.sqrt(365)

    er_closes = closes[-EFFICIENCY_RATIO_WINDOW_DAYS:]
    price_diffs = [er_closes[i] - er_closes[i - 1] for i in range(1, len(er_closes))]
    total_path = sum(abs(d) for d in price_diffs)
    net_move = abs(er_closes[-1] - er_closes[0])
    efficiency_ratio = (net_move / total_path) if total_path > 0 else 0.0

    return ann_vol_pct, efficiency_ratio


def _binance_candidate(symbol_info: dict, ticker: dict, premium: dict, now_ms: float,
                        oi_raw: dict, funding_history_raw: list, klines_raw: list,
                        funding_interval_hours) -> dict:
    symbol = symbol_info['symbol']
    onboard_ms = float(symbol_info.get('onboardDate') or 0)
    history_days = max(0.0, (now_ms - onboard_ms) / 86_400_000.0) if onboard_ms else 0.0

    quote_volume = float(ticker.get('quoteVolume') or 0.0)
    mark_price = float(premium['markPrice'])
    funding_rate = float(premium.get('lastFundingRate') or 0.0)

    # Fix round 4: funding_interval_hours is the real settlement interval, in
    # hours, not a binary. fetch_binance() has already resolved "absent from
    # fundingInfo" to BINANCE_DEFAULT_FUNDING_INTERVAL_HOURS before calling this
    # function (see its own comment for the citation) -- so a None reaching this
    # point means the value handed to this call is genuinely unusable, not merely
    # absent. A non-positive value (never observed live, but not a shape
    # fundingInfo's own documentation rules out) is treated the same defensive
    # way. Either case is never substituted with the platform default, which
    # specifically means "absent from the list" -- see the module docstring's
    # "Fix round 4" paragraph.
    if funding_interval_hours is not None and funding_interval_hours <= 0:
        funding_interval_hours = None
    # One periods_per_year, shared by funding_apr and funding_sd below, so the two
    # can never drift by deriving it two different ways -- see
    # _funding_periods_per_year().
    periods_per_year = _funding_periods_per_year(funding_interval_hours)
    # Derived from the interval, not stored independently: exclude_hourly_funding
    # is the only filter that reads this, and it needs a boolean, not an hours
    # value -- see _failing_filters()/_missing_inputs(). None (genuinely
    # unavailable), not False, so an unmeasured interval is never silently read
    # as "confirmed not hourly".
    is_hourly_funding = None if funding_interval_hours is None else funding_interval_hours == 1

    oi_qty = oi_raw.get('openInterest') if oi_raw else None
    oi_usd = float(oi_qty) * mark_price if oi_qty is not None else None

    funding_rates = [float(r['fundingRate']) for r in (funding_history_raw or [])]
    funding_sd = _annualised_funding_sd(funding_rates, periods_per_year)

    closes = [float(k[4]) for k in (klines_raw or [])]
    ann_vol_pct, efficiency_ratio = _ann_vol_and_efficiency(closes)

    return {
        'symbol': symbol,
        'venue': 'binance',
        'oi_usd': oi_usd,
        'vol_usd_24h': quote_volume,
        'history_days': history_days,
        # Fix round 2 first made this share funding_sd's periods_per_year instead
        # of hardcoding the platform-default 8h/3-per-day interval regardless of
        # is_hourly_funding. Fix round 4: that shared periods_per_year is now
        # itself derived from the real interval (see _funding_periods_per_year())
        # rather than a hardcoded hourly/8h binary -- None exactly when
        # funding_interval_hours is (a genuinely unavailable interval, never
        # substituted), so funding_apr is unmeasured, not guessed, in that case.
        'funding_apr': funding_rate * periods_per_year * 100.0 if periods_per_year is not None else None,
        'funding_sd': funding_sd,
        'ann_vol_pct': ann_vol_pct,
        'efficiency_ratio': efficiency_ratio,
        'is_hourly_funding': is_hourly_funding,
        # Fix round 3: the raw exchangeInfo contract type, now that both
        # 'PERPETUAL' and 'TRADIFI_PERPETUAL' are accepted (see
        # BINANCE_ACCEPTED_CONTRACT_TYPES) -- carried through so a reader of the
        # output, or a future filter, can tell them apart. Never read by
        # screen() itself.
        'contract_type': symbol_info['contractType'],
        # Fix round 4: the real settlement interval, in hours, that
        # is_hourly_funding and periods_per_year both derive from -- carried
        # through so a reader of the output can see the real number instead of
        # just the hourly/not-hourly binary. See the module docstring's
        # "Fix round 4" paragraph.
        'funding_interval_hours': funding_interval_hours,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Hyperliquid -- one call, main dex only.
# ─────────────────────────────────────────────────────────────────────────────

def fetch_hyperliquid(limit: int | None = None) -> list:
    """
    One call, scoped to the main perp dex (the brief's one documented payload
    carries no `dex` field) -- HIP-3 sub-dexes such as `xyz:*` are not enumerated
    by this fetch; see the module docstring. Do NOT add submitBatchJobs-style
    per-asset calls here: a single metaAndAssetCtxs call already returns every
    main-dex asset's context in one response, and submitBatchJobs is a documented
    rate-limit trap (one un-throttled coroutine per coin against a ~60/min budget --
    Phase 5 handoff). `limit` truncates the already-fetched universe list, purely
    for a fast smoke test; it costs no extra calls either way.
    """
    meta, asset_ctxs = _http_post_json(HYPERLIQUID_URL, {'type': 'metaAndAssetCtxs'})
    pairs = list(zip(meta['universe'], asset_ctxs))
    if limit is not None:
        pairs = pairs[:limit]
    return [_hyperliquid_candidate(asset, ctx) for asset, ctx in pairs]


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
        # No listing-date field on this endpoint, and no other endpoint is in this
        # round's authorised scope for Hyperliquid -- refused (None), not round 0's
        # "generous constant" (1000 days, comfortably clear of min_history_days for
        # every candidate, every run: a guess dressed as data, exactly what "measure,
        # or refuse" exists to remove).
        'history_days': None,
        'funding_apr': funding_hourly * 24 * 365 * 100.0,
        # One point in time, same limitation Binance's premiumIndex-only funding_apr
        # has -- but Binance now has a real fundingRate-history call in scope to
        # measure a real funding_sd from (see _binance_candidate). No equivalent
        # per-symbol funding-history endpoint is in this round's authorised scope
        # for Hyperliquid, so this stays refused (None), not round 0's hardcoded 0.0.
        'funding_sd': None,
        # Real, not a placeholder: an actual day-over-day markPx/prevDayPx move,
        # annualised. This needs no candle series, so it is unaffected by
        # candleSnapshot's uncharacterizable windowing (Phase 5 handoff) and stays
        # exactly as round 0 computed it.
        'ann_vol_pct': day_move_pct * math.sqrt(365),
        # Kaufman's Efficiency Ratio needs a real multi-day price series. The only
        # candidate source is candleSnapshot, whose windowing the Phase 5 handoff
        # documents as "not characterizable" -- deterministic, but with no coherent
        # rule, and load-bearing rather than a performance knob. Refused (None), not
        # round 0's HYPERLIQUID_ASSUMED_EFFICIENCY_RATIO=0.5 constant, which passed
        # or rejected all 233 candidates identically and was one of the five
        # filters this fix round exists to repair.
        'efficiency_ratio': None,
        # Fix round 4: derived from the interval (== 1), not stored independently
        # -- the same "carry the interval, derive the boolean" shape the Binance
        # side now has (see _binance_candidate()). Confirmed hourly settlement --
        # see HYPERLIQUID_FUNDING_INTERVAL_HOURS above for the citation. A real,
        # venue-wide measurement, not a per-symbol guess.
        'is_hourly_funding': HYPERLIQUID_FUNDING_INTERVAL_HOURS == 1,
        # Fix round 3: a cited, venue-wide fact, not a per-candidate guess or a
        # live fetch -- same category as HYPERLIQUID_FUNDING_INTERVAL_HOURS above.
        # This fetch is main-dex only (see this function's own docstring), and
        # Hyperliquid's main dex lists nothing but standard linear crypto
        # perpetuals; no contract-type field exists on this endpoint to read
        # instead. A TRADIFI-shaped contract on this venue, if one existed, would
        # live on a HIP-3 sub-dex, already out of this fetch's scope entirely.
        'contract_type': 'PERPETUAL',
        # Fix round 4: the same cited fact as HYPERLIQUID_FUNDING_INTERVAL_HOURS
        # above, carried through as its own candidate field now that
        # funding_interval_hours exists in the shared candidate contract (see
        # _binance_candidate()) -- reads the same module constant is_hourly_
        # funding above does, never stored as two independent facts that could
        # drift apart.
        'funding_interval_hours': HYPERLIQUID_FUNDING_INTERVAL_HOURS,
    }


# ─────────────────────────────────────────────────────────────────────────────
# screen() -- pure. No network, no database. See the module docstring for the
# candidate dict contract this function reads.
# ─────────────────────────────────────────────────────────────────────────────

def _failing_filters(candidate: dict, filters: Filters) -> list:
    """Every one of the eight checks below, in FILTER_NAMES order. A candidate can
    fail more than one; all of them are returned; rejected_by lists the candidate
    under every filter it actually failed, not just the first. Only ever called
    on a candidate that _missing_inputs() found nothing missing for -- every field
    read below is guaranteed not None by the time screen() gets here."""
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


def _missing_inputs(candidate: dict, filters: Filters) -> list:
    """Which of the eight filters are ACTIVE but cannot be evaluated because their
    field on this candidate is None. Checked before _failing_filters(): a candidate
    that cannot be evaluated against every active filter can be neither passed nor
    rejected -- a partial judgement is not a judgement (see screen()).
    exclude_hourly_funding is the one filter that is sometimes inactive; when
    filters.exclude_hourly_funding is False, is_hourly_funding is never even
    inspected, missing or not -- the same short-circuit _failing_filters() uses."""
    missing = []
    if candidate['oi_usd'] is None:
        missing.append('min_oi_usd')
    if candidate['history_days'] is None:
        missing.append('min_history_days')
    if candidate['funding_apr'] is None:
        missing.append('max_abs_funding_apr')
    if candidate['efficiency_ratio'] is None:
        missing.append('min_efficiency_ratio')
    if candidate['vol_usd_24h'] is None:
        missing.append('min_vol_usd_24h')
    if candidate['funding_sd'] is None:
        missing.append('max_funding_sd')
    if candidate['ann_vol_pct'] is None:
        missing.append('max_ann_vol_pct')
    if filters.exclude_hourly_funding and candidate['is_hourly_funding'] is None:
        missing.append('exclude_hourly_funding')
    return missing


def _unscreenable_symbols(result: ScreenResult) -> set:
    """Distinct candidates behind result.unscreenable_by -- one candidate can be
    missing more than one filter's input and must still be counted once."""
    return {symbol for symbols in result.unscreenable_by.values() for symbol in symbols}


def _evaluated_symbols(result: ScreenResult) -> set:
    """Fix round 3: every symbol screen() actually classified, across all three
    of its outcomes. screen() partitions each input candidate into exactly one
    of passed/rejected_by/unscreenable_by (see screen()'s own docstring), so this
    union already excludes overlap by construction -- pinned directly by
    test_passed_rejected_unscreenable_and_unevaluated_are_pairwise_disjoint
    rather than re-asserted here. This is the population _unevaluated_symbols()
    below is defined as falling OUTSIDE of; it is not a fourth bucket screen()
    itself produces."""
    evaluated = {c['symbol'] for c in result.passed}
    for symbols in result.rejected_by.values():
        evaluated.update(symbols)
    for symbols in result.unscreenable_by.values():
        evaluated.update(symbols)
    return evaluated


def _unevaluated_symbols(result: ScreenResult, active_symbols: set) -> set:
    """Fix round 3's general guard: active-universe listings (`active_symbols`,
    scoped by the caller to SCREENED_VENUES) that never appeared as a candidate
    at all -- the fourth, worse outcome, distinct from both rejected (screen()
    saw it and a threshold failed) and unscreenable (screen() saw it but a
    required input was missing). contractType != 'PERPETUAL' silently excluding
    every Binance TRADIFI_PERPETUAL listing was one concrete way this happened
    (see BINANCE_ACCEPTED_CONTRACT_TYPES); comparing against the active universe
    itself, rather than against one specific filter condition, catches the next
    one too -- a new contract type, a delisted symbol, a venue rename -- without
    being told about it individually. See the module docstring's "Unevaluated"
    paragraph."""
    return active_symbols - _evaluated_symbols(result)


def screen(candidates: list, filters: Filters) -> ScreenResult:
    """
    Pure: makes no network call and touches no database. min_* thresholds are
    inclusive (candidate value == threshold passes); max_* thresholds are
    inclusive the same way. exclude_hourly_funding is a switch, not a threshold:
    when True, a candidate with is_hourly_funding=True is rejected; when False,
    is_hourly_funding is never even inspected.

    A candidate missing (None) the input for any ACTIVE filter is unscreenable
    instead of passed or rejected -- checked first, and exclusive of both: a
    candidate can be missing one input and also fail some other, fully-measured
    filter, and it is still reported only as unscreenable, never additionally as
    rejected, because a partial judgement is not a judgement.
    """
    passed = []
    rejected_by = {}
    unscreenable_by = {}
    for candidate in candidates:
        missing = _missing_inputs(candidate, filters)
        if missing:
            for name in missing:
                unscreenable_by.setdefault(name, []).append(candidate['symbol'])
            continue
        failing = _failing_filters(candidate, filters)
        if failing:
            for name in failing:
                rejected_by.setdefault(name, []).append(candidate['symbol'])
        else:
            passed.append(candidate)
    return ScreenResult(passed=passed, rejected_by=rejected_by, unscreenable_by=unscreenable_by,
                         screened_count=len(candidates), filters=filters)


# ─────────────────────────────────────────────────────────────────────────────
# write_draft() -- the only function in this module that touches the database
# for anything but a read.
# ─────────────────────────────────────────────────────────────────────────────

def _raise_if_unwritable(result: ScreenResult, unevaluated: set) -> None:
    """Refuses before write_draft() runs its first WRITE statement -- the same
    precedent registry_seed.py's _check_no_storage_symbol_collisions() sets: a
    correctness problem found before any statement runs is refused outright,
    never resolved by writing partial or misleading data. (write_draft() does run
    one read before this -- against active_universe, to compute `unevaluated` --
    the same "a read is fine, a write is not" allowance the rest of write_draft()
    already relies on for its own `listing` lookup.)"""
    if result.screened_count == 0:
        raise UnscreenableRun(
            'Refusing to write a draft: 0 candidates were screened this run, so '
            f'none of the {len(FILTER_NAMES)} filters in screener_run.filters were '
            'actually applied to anything.'
        )
    if result.unscreenable_by:
        symbols = _unscreenable_symbols(result)
        per_filter = ', '.join(
            f'{name} ({len(result.unscreenable_by[name])})'
            for name in FILTER_NAMES if name in result.unscreenable_by
        )
        raise UnscreenableRun(
            f'Refusing to write a draft: {len(symbols)} candidate(s) are unscreenable -- '
            f'missing input for {per_filter}. A draft universe_version must never record '
            'a threshold that was not actually applied to every candidate it claims to cover.'
        )
    if unevaluated:
        raise UnscreenableRun(
            f'Refusing to write a draft: {len(unevaluated)} active-universe listing(s) were '
            'never evaluated at all this run -- absent from every fetched candidate, not '
            'rejected by any filter and not unscreenable for a missing input (three '
            'different outcomes; this is a fourth): ' + ', '.join(sorted(unevaluated)) + '. '
            'A draft universe_version must never silently drop a listing that this run '
            'never even looked at.'
        )


def write_draft(conn, result: ScreenResult, run_id: str) -> WriteDraftResult:
    """
    Inserts a screener_run row, a draft universe_version, and universe_member rows
    at both DRAFT_INTERVALS for every passing candidate whose storage_symbol
    already has a `listing` row -- one transaction, mirroring registry_seed.seed():
    a half-written draft is worse than none, since a version can be read directly
    by id even before it is ever promoted to active.

    Refuses outright (UnscreenableRun), before any WRITE statement runs, if any
    candidate in `result` is unscreenable, if `result.screened_count` is 0, or if
    any active-universe listing (for SCREENED_VENUES) was never evaluated at all
    this run -- see _raise_if_unwritable(), _unevaluated_symbols(), and the
    module docstring's "Unscreenable"/"Unevaluated" paragraphs.

    Never inserts or updates `listing` or `instrument`: this function only ever
    SELECTs from `listing` (to find the id to attach a member to). A passing
    candidate with no existing listing is collected into unmatched_symbols and
    reported, never created -- creating one here would bypass the wire-symbol
    resolution that task 5.1b exists to do, and a wrong wire symbol fails as an
    empty backfill rather than an error. Because it never writes `listing`, it
    cannot reproduce the storage_symbol collision hole Task 3's review found in
    registry_seed (that hole is in code that inserts/updates `listing`; there is
    no such statement anywhere in this function).
    """
    active_symbols = _active_universe_symbols(conn, venues=SCREENED_VENUES)
    unevaluated = _unevaluated_symbols(result, active_symbols)
    _raise_if_unwritable(result, unevaluated)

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


def _active_universe_symbols(conn, venues: tuple | None = None) -> set:
    """Read-only. With `venues=None` (the default), every active_universe symbol
    regardless of venue -- used for the dry-run's broad symmetric-difference
    report, which deliberately still shows Yahoo and HIP-3 sub-dex listings as
    "not in this run" even though nothing in this module ever fetches them: a
    disclosed, structural scope gap, not what the `venues` form below exists to
    catch. With `venues` given, restricted to WHERE venue = ANY(venues) -- fix
    round 3's write_draft() guard calls this with SCREENED_VENUES so a listing on
    a venue this module's fetches never cover at all (Yahoo; any future venue) is
    correctly treated as out of scope rather than reported as a silent omission
    -- see _unevaluated_symbols()."""
    query = 'SELECT DISTINCT storage_symbol FROM active_universe'
    params = ()
    if venues is not None:
        query += ' WHERE venue = ANY(%s)'
        params = (list(venues),)
    with conn.cursor() as cur:
        cur.execute(query, params)
        return {row[0] for row in cur.fetchall()}


def _print_screen_report(result: ScreenResult) -> None:
    unscreenable = _unscreenable_symbols(result)
    print(f'\nscreened     : {result.screened_count}')
    print(f'passed       : {len(result.passed)}')
    print(f'unscreenable : {len(unscreenable)}')

    print('\nrejected by filter:')
    any_rejections = False
    for name in FILTER_NAMES:
        symbols = result.rejected_by.get(name, [])
        if symbols:
            any_rejections = True
            print(f'  {name:<24s} {len(symbols):>4d}  {", ".join(symbols)}')
    if not any_rejections:
        print('  (none)')

    print('\nunscreenable by missing input:')
    any_unscreenable = False
    for name in FILTER_NAMES:
        symbols = result.unscreenable_by.get(name, [])
        if symbols:
            any_unscreenable = True
            print(f'  {name:<24s} {len(symbols):>4d}  {", ".join(symbols)}')
    if not any_unscreenable:
        print('  (none)')


def _print_symmetric_difference(passed_symbols: set, active_symbols: set) -> None:
    newly_passing = sorted(passed_symbols - active_symbols)
    no_longer_passing = sorted(active_symbols - passed_symbols)
    print(f'\nactive_universe symbols : {len(active_symbols)}')
    print("symmetric difference vs this run's passed set:")
    print(f'  in this run, not in active_universe ({len(newly_passing)}): {", ".join(newly_passing) or "(none)"}')
    print(f'  in active_universe, not in this run ({len(no_longer_passing)}): {", ".join(no_longer_passing) or "(none)"}')


def _print_unevaluated_report(unevaluated: set) -> None:
    """Fix round 3's fourth outcome, distinct from both 'rejected' (screen() saw
    the candidate and a threshold failed) and 'unscreenable' (screen() saw the
    candidate but a required input was missing): an active-universe listing, for
    SCREENED_VENUES, that never became a candidate at all. See
    _unevaluated_symbols() and the module docstring's "Unevaluated" paragraph.
    write_draft() refuses outright while this is non-empty -- this print exists
    so a --dry-run shows why, before anyone tries --write."""
    venues = ', '.join(SCREENED_VENUES)
    print(f'\nunevaluated  : {len(unevaluated)}  (active-universe listings on {venues} never fetched as a candidate at all)')
    if unevaluated:
        print(f'  {", ".join(sorted(unevaluated))}')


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
    parser.add_argument('--limit', type=int, default=None,
                         help='Cap how many symbols EACH venue fetches. fetch_binance() now makes '
                              'three extra per-symbol calls (openInterest, fundingRate, klines) per '
                              'candidate, so a full sweep takes several minutes; --limit makes the '
                              'whole path testable quickly. Never combine with --write in a real run: '
                              'a draft written from a truncated candidate set would misrepresent which '
                              'symbols were actually considered.')
    args = parser.parse_args(argv)

    run_id = args.run_id or _default_run_id()
    filters = Filters(**registry_seed.SCREENER_FILTERS)

    write = args.write
    if args.write and args.dry_run:
        print('WARNING: both --write and --dry-run given; --dry-run wins, nothing will be written.', file=sys.stderr)
        write = False

    print('Fetching Binance candidates (exchangeInfo, ticker/24hr, premiumIndex, fundingInfo, '
          'then per-symbol openInterest/fundingRate/klines)...')
    binance = fetch_binance(limit=args.limit)
    print(f'  {len(binance)} Binance USDT-M perpetual candidates')

    print('Fetching Hyperliquid candidates (metaAndAssetCtxs, main dex)...')
    hyperliquid = fetch_hyperliquid(limit=args.limit)
    print(f'  {len(hyperliquid)} Hyperliquid candidates')

    result = screen(binance + hyperliquid, filters)
    _print_screen_report(result)

    conn = registry_db.connect(args.dsn)
    try:
        active_symbols = _active_universe_symbols(conn)
        passed_symbols = {c['symbol'] for c in result.passed}
        _print_symmetric_difference(passed_symbols, active_symbols)

        screened_active_symbols = _active_universe_symbols(conn, venues=SCREENED_VENUES)
        unevaluated = _unevaluated_symbols(result, screened_active_symbols)
        _print_unevaluated_report(unevaluated)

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
