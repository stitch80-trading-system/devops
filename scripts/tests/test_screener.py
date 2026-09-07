"""
screener.screen() is a pure function -- these tests build candidate dicts by hand
and never touch a venue or a database for that part of the suite. One test per
filter (a candidate failing exactly that filter, everything else baseline-passing,
per BASELINE/_candidate() below), then one boundary test per numeric threshold
(min_* inclusive, max_* inclusive -- an off-by-one here silently changes the
universe), then the shared baseline's own passing test and the purity test, both
given verbatim in the task brief. exclude_hourly_funding is a switch, not a
numeric threshold, so it gets a negative test but no boundary test.

Fix round 1 adds a third screen() outcome, unscreenable, for a candidate missing
(None) an active filter's input -- one test per field that can now be None
(oi_usd, funding_sd, ann_vol_pct, efficiency_ratio, history_days), each built from
the SAME passing BASELINE with exactly that one field overridden to None, so a
pass on every other filter can't mask the None causing the refusal. Plus: the
exclude_hourly_funding on/off pair proving an INACTIVE filter never demands its
own input (the case a naive "any None => refuse" implementation gets wrong), a
multiple-missing-inputs test, and a priority test proving unscreenable pre-empts
a real rejection on some other filter rather than co-existing with one.

_annualised_funding_sd() and _ann_vol_and_efficiency() -- the two new pure
computations fix round 1 adds -- each get a test against a hand-derived expected
value (not against the function's own output) from a small, symmetric synthetic
series where the population standard deviation is obvious by inspection.

fetch_binance()/fetch_hyperliquid() get parsing tests against a response shape
verified live (see screener.py's module docstring) -- cheap insurance against a
KeyError before a real live run spends API calls. Fix round 1 adds: the four new
Binance calls (fundingInfo, openInterest, fundingRate, klines) to the existing
parsing test, a second Binance test pinning the fundingInfo "symbol present ->
hourly" branch (the first test's canned response covers "absent -> not hourly"),
a --limit test per venue proving the cap is applied BEFORE Binance's expensive
per-symbol calls (the canned-response dict deliberately has no entry for the
excluded symbol's per-symbol URLs, so a bug that fetches it anyway KeyErrors
instead of silently passing), and a non-ASCII-symbol test: the first full live
run of this round's fetch_binance() crashed with UnicodeEncodeError on a real,
currently-live Binance perpetual whose symbol contains CJK characters, because
the per-symbol URLs interpolated the raw symbol instead of percent-encoding it.
That test's canned-response dict is keyed by the PERCENT-ENCODED url, so a
regression back to the raw symbol KeyErrors instead of silently passing.

write_draft() is tested against scratch_db/clean from conftest.py (shared with
test_migration_006.py and test_registry_seed.py), with its own minimal
_instrument()/_listing() helpers -- not imported from test_migration_006.py,
which keeps them module-private the same way that file does; conftest.py itself
is not touched, per the task's constraints. Fix round 1 adds three tests for the
new upfront UnscreenableRun guard: one candidate unscreenable, several candidates
unscreenable across different filters (the message must name each filter and its
own count), and zero candidates screened.

Fix round 2 corrects a defect in round 1's own instructions, not in its code
structure: efficiency_ratio and ann_vol_pct shared one CORRELATION_WINDOW_DAYS
(136-day) window, which crushed efficiency_ratio toward zero for almost every real
symbol (Kaufman's ER decays roughly as 1/sqrt(N) over a long enough window unless a
symbol trends monotonically the whole time). New tests: efficiency_ratio's
algebraic extremes computed by hand -- a monotonic ramp is exactly 1.0, a
round-trip back to the start is exactly 0.0 -- a test proving efficiency_ratio and
ann_vol_pct are sliced from their own, independent window constants (built so the
two windows give provably different answers, so re-merging the constants in either
direction fails it), and a test proving funding_apr's annualisation now honours
is_hourly_funding the same way funding_sd's already did.

Fix round 3 fixes the defect it flagged at the end of round 2 (fetch_binance()
silently excluding every Binance TRADIFI_PERPETUAL listing -- every equity/
commodity/index listing in the seeded universe) and then generalises it: a new
outcome, unevaluated, for an active-universe listing that never became a
candidate at all, distinct from rejected and from unscreenable. New tests:
one proving a TRADIFI_PERPETUAL symbol is now admitted by fetch_binance() (built
alongside a PERPETUAL and a non-TRADING symbol in the SAME fixture, so it cannot
pass under a filter that accepts everything or one that still excludes
TRADIFI_PERPETUAL); a pure test of _unevaluated_symbols() proving an
active-universe symbol absent from the candidate list is reported as
unevaluated and appears in none of passed/rejected_by/unscreenable_by; a
disjointness test with one candidate in each of the four outcomes; and a
write_draft() test proving it refuses, naming the listing, while one is
unevaluated -- the same shape as the pre-existing unscreenable refusal.

Fix round 4 fixes the defect round 3 flagged but explicitly left out of its own
scope: is_hourly_funding's periods_per_year was a binary (24*365 if hourly else
3*365, i.e. assumed 8h) even though fundingInfo reports a real, explicit
interval for every TRADING+USDT symbol on the venue -- collapsing every
4h-funding symbol (417 of 528 live ordinary PERPETUAL contracts, 24 of 190
TRADIFI_PERPETUAL) into the 8h branch and understating its funding_apr/
funding_sd by exactly 2x. New tests: _funding_periods_per_year() against
hand-computed values for 1h/4h/8h (8760/2190/1095 -- a fixture using only 8h
would pass under the old binary unchanged); a fetch_binance() test pinning that
a 4h symbol's funding_apr is exactly double what the same raw rate produced
under the old assumed-8h path; a test proving exclude_hourly_funding still
rejects only a genuinely-hourly candidate among real 1h/4h/8h candidates, not
anything merely shorter than 8h (a fixture using only 1h/8h cannot tell "==1"
apart from "<8"); and a test proving a candidate whose funding interval is
present but unusable resolves to None and is unscreenable for every filter
that needs it, never silently defaulted to 8h.
"""
import json
import math
import statistics
import urllib.parse

import psycopg2
import psycopg2.extras
import pytest
from dataclasses import asdict, replace

import screener

FILTERS = screener.Filters(
    min_oi_usd=10_000_000,
    min_history_days=120,
    max_abs_funding_apr=12,
    min_efficiency_ratio=0.20,
    min_vol_usd_24h=10_000_000,
    max_funding_sd=35,
    max_ann_vol_pct=160,
    exclude_hourly_funding=True,
)


def _candidate(symbol, **overrides):
    """A candidate that passes every one of the eight filters in FILTERS, with
    comfortable margin, unless overridden. Every negative fixture below is built
    from this SAME baseline shape via keyword overrides so it differs from a
    passing candidate in exactly the one dimension its test means to pin --
    hand-editing eight separate dict literals invites exactly the kind of
    accidental cross-contamination this project's fixture rule warns about."""
    base = {
        'symbol': symbol,
        'venue': 'binance',
        'oi_usd': 50_000_000,
        'vol_usd_24h': 50_000_000,
        'history_days': 400,
        'funding_apr': 8.0,
        'funding_sd': 10.0,
        'ann_vol_pct': 60.0,
        'efficiency_ratio': 0.45,
        'is_hourly_funding': False,
        # Fix round 3: never read by screen() itself (see FILTER_NAMES), but part
        # of the candidate dict contract now that fetch_binance()/
        # fetch_hyperliquid() both always set it -- kept here too so
        # set(c) == set(BASELINE) in the fetch-parsing tests stays meaningful.
        'contract_type': 'PERPETUAL',
        # Fix round 4: likewise never read by screen() itself -- is_hourly_funding
        # above is what the eight filters see -- but part of the candidate dict
        # contract now that fetch_binance()/fetch_hyperliquid() both always set
        # it. 8.0 (not hourly), consistent with is_hourly_funding=False above.
        'funding_interval_hours': 8.0,
    }
    base.update(overrides)
    return base


BASELINE = _candidate('BASE')
LOW_OI = _candidate('LOWOI', oi_usd=9_999_999)
SHORT_HISTORY = _candidate('SHORTHIST', history_days=119)
HIGH_FUNDING_APR = _candidate('HIGHFAPR', funding_apr=12.01)
LOW_EFFICIENCY = _candidate('LOWEFF', efficiency_ratio=0.19)
LOW_VOLUME = _candidate('LOWVOL', vol_usd_24h=9_999_999)
HIGH_FUNDING_SD = _candidate('HIGHFSD', funding_sd=35.01)
HIGH_ANN_VOL = _candidate('HIGHVOL', ann_vol_pct=160.01)
HOURLY_FUNDING = _candidate('HOURLY', is_hourly_funding=True)

# Fix round 1: one None fixture per field that can now be unmeasured, each built
# from the same passing BASELINE shape via a single override -- see _candidate()'s
# own docstring for why that matters here too.
NO_OI = _candidate('NOOI', oi_usd=None)
NO_HISTORY = _candidate('NOHIST', history_days=None)
NO_FUNDING_SD = _candidate('NOFSD', funding_sd=None)
NO_ANN_VOL = _candidate('NOAVOL', ann_vol_pct=None)
NO_EFFICIENCY = _candidate('NOEFF', efficiency_ratio=None)
NO_HOURLY_FLAG = _candidate('NOHOURLY', is_hourly_funding=None)


def _explode(*args, **kwargs):
    raise AssertionError('screen() must never call urlopen -- it is supposed to be pure')


# ── Given verbatim in the task brief ──────────────────────────────────────────

def test_a_passing_candidate_passes_all_seven():
    """The negative tests below all share one passing baseline; if the baseline
    itself were rejected they would pass vacuously."""
    assert screener.screen([BASELINE], FILTERS).passed == [BASELINE]


def test_rejections_are_reported_per_filter_not_just_counted():
    result = screener.screen([BASELINE, LOW_OI, HOURLY_FUNDING], FILTERS)
    assert result.rejected_by == {'min_oi_usd': ['LOWOI'], 'exclude_hourly_funding': ['HOURLY']}


def test_screen_is_pure_and_makes_no_network_call(monkeypatch):
    monkeypatch.setattr(screener.urllib.request, 'urlopen', _explode)
    screener.screen([BASELINE], FILTERS)


# ── One negative test per filter ──────────────────────────────────────────────

def test_min_oi_usd_filter_rejects_low_open_interest():
    result = screener.screen([LOW_OI], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {'min_oi_usd': ['LOWOI']}


def test_min_history_days_filter_rejects_short_history():
    result = screener.screen([SHORT_HISTORY], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {'min_history_days': ['SHORTHIST']}


def test_max_abs_funding_apr_filter_rejects_high_funding_apr():
    result = screener.screen([HIGH_FUNDING_APR], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {'max_abs_funding_apr': ['HIGHFAPR']}


def test_min_efficiency_ratio_filter_rejects_low_efficiency():
    result = screener.screen([LOW_EFFICIENCY], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {'min_efficiency_ratio': ['LOWEFF']}


def test_min_vol_usd_24h_filter_rejects_low_volume():
    result = screener.screen([LOW_VOLUME], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {'min_vol_usd_24h': ['LOWVOL']}


def test_max_funding_sd_filter_rejects_high_funding_sd():
    result = screener.screen([HIGH_FUNDING_SD], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {'max_funding_sd': ['HIGHFSD']}


def test_max_ann_vol_pct_filter_rejects_high_annualised_volatility():
    result = screener.screen([HIGH_ANN_VOL], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {'max_ann_vol_pct': ['HIGHVOL']}


def test_exclude_hourly_funding_filter_rejects_hourly_funding():
    result = screener.screen([HOURLY_FUNDING], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {'exclude_hourly_funding': ['HOURLY']}


# ── One boundary test per numeric threshold: exactly-at-threshold passes AND
# just-past-threshold fails, in the same test -- a test that only checked the
# exact value would pass vacuously if the check were missing entirely. ─────────

def test_min_oi_usd_boundary_is_inclusive_at_the_threshold():
    at_threshold = _candidate('ATOI', oi_usd=10_000_000)
    below_threshold = _candidate('BELOWOI', oi_usd=9_999_999)
    result = screener.screen([at_threshold, below_threshold], FILTERS)
    assert result.passed == [at_threshold]
    assert result.rejected_by == {'min_oi_usd': ['BELOWOI']}


def test_min_history_days_boundary_is_inclusive_at_the_threshold():
    at_threshold = _candidate('ATHIST', history_days=120)
    below_threshold = _candidate('BELOWHIST', history_days=119)
    result = screener.screen([at_threshold, below_threshold], FILTERS)
    assert result.passed == [at_threshold]
    assert result.rejected_by == {'min_history_days': ['BELOWHIST']}


def test_max_abs_funding_apr_boundary_is_inclusive_at_the_threshold():
    at_threshold = _candidate('ATFAPR', funding_apr=12.0)
    above_threshold = _candidate('ABOVEFAPR', funding_apr=12.01)
    result = screener.screen([at_threshold, above_threshold], FILTERS)
    assert result.passed == [at_threshold]
    assert result.rejected_by == {'max_abs_funding_apr': ['ABOVEFAPR']}


def test_min_efficiency_ratio_boundary_is_inclusive_at_the_threshold():
    at_threshold = _candidate('ATEFF', efficiency_ratio=0.20)
    below_threshold = _candidate('BELOWEFF', efficiency_ratio=0.19)
    result = screener.screen([at_threshold, below_threshold], FILTERS)
    assert result.passed == [at_threshold]
    assert result.rejected_by == {'min_efficiency_ratio': ['BELOWEFF']}


def test_min_vol_usd_24h_boundary_is_inclusive_at_the_threshold():
    at_threshold = _candidate('ATVOL', vol_usd_24h=10_000_000)
    below_threshold = _candidate('BELOWVOL', vol_usd_24h=9_999_999)
    result = screener.screen([at_threshold, below_threshold], FILTERS)
    assert result.passed == [at_threshold]
    assert result.rejected_by == {'min_vol_usd_24h': ['BELOWVOL']}


def test_max_funding_sd_boundary_is_inclusive_at_the_threshold():
    at_threshold = _candidate('ATFSD', funding_sd=35.0)
    above_threshold = _candidate('ABOVEFSD', funding_sd=35.01)
    result = screener.screen([at_threshold, above_threshold], FILTERS)
    assert result.passed == [at_threshold]
    assert result.rejected_by == {'max_funding_sd': ['ABOVEFSD']}


def test_max_ann_vol_pct_boundary_is_inclusive_at_the_threshold():
    at_threshold = _candidate('ATAVOL', ann_vol_pct=160.0)
    above_threshold = _candidate('ABOVEAVOL', ann_vol_pct=160.01)
    result = screener.screen([at_threshold, above_threshold], FILTERS)
    assert result.passed == [at_threshold]
    assert result.rejected_by == {'max_ann_vol_pct': ['ABOVEAVOL']}


# ── Extra correctness tests, beyond what the brief lists explicitly ──────────

def test_max_abs_funding_apr_rejects_a_large_negative_value_too():
    """abs() must actually be applied: a naive `funding_apr <= max` check (no abs())
    would silently PASS a large negative funding_apr, the opposite of correct."""
    result = screener.screen([_candidate('NEGFAPR', funding_apr=-13.0)], FILTERS)
    assert result.rejected_by == {'max_abs_funding_apr': ['NEGFAPR']}


def test_exclude_hourly_funding_off_lets_an_hourly_candidate_pass():
    """Proves the switch is genuinely read from `filters`, not hardcoded True
    inside screen() -- HOURLY_FUNDING is rejected under FILTERS above but must
    pass once the switch itself is off."""
    filters_off = replace(FILTERS, exclude_hourly_funding=False)
    result = screener.screen([HOURLY_FUNDING], filters_off)
    assert result.passed == [HOURLY_FUNDING]
    assert result.rejected_by == {}


def test_a_candidate_failing_two_filters_is_named_in_both_buckets():
    both_bad = _candidate('DOUBLEBAD', oi_usd=1, vol_usd_24h=1)
    result = screener.screen([both_bad], FILTERS)
    assert result.rejected_by == {'min_oi_usd': ['DOUBLEBAD'], 'min_vol_usd_24h': ['DOUBLEBAD']}


def test_screened_count_counts_every_candidate_not_just_the_passing_ones():
    result = screener.screen([BASELINE, LOW_OI], FILTERS)
    assert result.screened_count == 2
    assert len(result.passed) == 1


# ── Fix round 1: unscreenable -- a candidate missing an ACTIVE filter's input is
# neither passed nor rejected. One test per field that can now be None, each
# built from the passing BASELINE with exactly that field overridden, so a pass
# on every other filter can't mask the None causing the refusal. ─────────────

def test_screen_returns_unscreenable_for_a_candidate_with_no_open_interest_measurement():
    result = screener.screen([NO_OI], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {}
    assert result.unscreenable_by == {'min_oi_usd': ['NOOI']}


def test_screen_returns_unscreenable_for_a_candidate_with_no_history_days_measurement():
    result = screener.screen([NO_HISTORY], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {}
    assert result.unscreenable_by == {'min_history_days': ['NOHIST']}


def test_screen_returns_unscreenable_for_a_candidate_with_no_funding_sd_measurement():
    result = screener.screen([NO_FUNDING_SD], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {}
    assert result.unscreenable_by == {'max_funding_sd': ['NOFSD']}


def test_screen_returns_unscreenable_for_a_candidate_with_no_ann_vol_measurement():
    result = screener.screen([NO_ANN_VOL], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {}
    assert result.unscreenable_by == {'max_ann_vol_pct': ['NOAVOL']}


def test_screen_returns_unscreenable_for_a_candidate_with_no_efficiency_ratio_measurement():
    result = screener.screen([NO_EFFICIENCY], FILTERS)
    assert result.passed == []
    assert result.rejected_by == {}
    assert result.unscreenable_by == {'min_efficiency_ratio': ['NOEFF']}


def test_exclude_hourly_funding_off_does_not_require_is_hourly_funding_to_be_known():
    """The case a naive 'any None => refuse' implementation gets wrong: when the
    switch itself is off, is_hourly_funding is never inspected, so a None there
    must not make the candidate unscreenable -- it must pass like any other
    fully-measured baseline candidate."""
    filters_off = replace(FILTERS, exclude_hourly_funding=False)
    result = screener.screen([NO_HOURLY_FLAG], filters_off)
    assert result.passed == [NO_HOURLY_FLAG]
    assert result.unscreenable_by == {}
    assert result.rejected_by == {}


def test_exclude_hourly_funding_on_makes_a_none_is_hourly_funding_unscreenable():
    result = screener.screen([NO_HOURLY_FLAG], FILTERS)  # FILTERS has exclude_hourly_funding=True
    assert result.passed == []
    assert result.unscreenable_by == {'exclude_hourly_funding': ['NOHOURLY']}


def test_a_candidate_missing_two_inputs_is_named_in_both_unscreenable_buckets():
    both_missing = _candidate('NOMULTI', oi_usd=None, funding_sd=None)
    result = screener.screen([both_missing], FILTERS)
    assert result.unscreenable_by == {'min_oi_usd': ['NOMULTI'], 'max_funding_sd': ['NOMULTI']}
    assert result.rejected_by == {}
    assert result.passed == []


def test_unscreenable_pre_empts_a_real_rejection_on_another_filter():
    """A candidate missing one input AND genuinely failing a different, fully
    measured filter is still reported only as unscreenable -- never additionally
    as rejected. A partial judgement is not a judgement."""
    candidate = _candidate('NOOIBUTALSO', oi_usd=None, vol_usd_24h=1)  # would also fail min_vol_usd_24h
    result = screener.screen([candidate], FILTERS)
    assert result.rejected_by == {}
    assert result.unscreenable_by == {'min_oi_usd': ['NOOIBUTALSO']}


def test_screened_count_includes_unscreenable_candidates():
    result = screener.screen([BASELINE, NO_OI], FILTERS)
    assert result.screened_count == 2
    assert len(result.passed) == 1


# ── Fix round 3: unevaluated -- a fourth outcome, but not one screen() itself
# produces. It describes an active-universe listing that never reached screen()
# as a candidate at all, so _unevaluated_symbols() is tested directly here
# against a hand-built active_symbols set, not via a live fetch. ────────────

def test_an_active_universe_listing_never_fetched_is_reported_as_unevaluated():
    """'ZZZGHOST' is in the (hand-built) active universe but was never in the
    list screen() was given -- not rejected, not unscreenable, simply absent.
    Asserted against all four sets, per this round's own fixture-degeneracy
    rule, so a future edit cannot quietly reclassify it into one of the other
    three instead of leaving it as unevaluated."""
    result = screener.screen([BASELINE, LOW_OI, NO_OI], FILTERS)
    active_symbols = {BASELINE['symbol'], LOW_OI['symbol'], NO_OI['symbol'], 'ZZZGHOST'}

    unevaluated = screener._unevaluated_symbols(result, active_symbols)

    assert unevaluated == {'ZZZGHOST'}
    assert 'ZZZGHOST' not in {c['symbol'] for c in result.passed}
    assert 'ZZZGHOST' not in {s for syms in result.rejected_by.values() for s in syms}
    assert 'ZZZGHOST' not in {s for syms in result.unscreenable_by.values() for s in syms}


def test_passed_rejected_unscreenable_and_unevaluated_are_pairwise_disjoint():
    """The three outcomes screen() itself produces, plus unevaluated, must never
    overlap -- a symbol counted in one must never also appear in another, or
    'screened' stops meaning what it claims to. One candidate per outcome,
    non-degenerate: if any two of the four sets were computed identically (e.g.
    unevaluated wrongly including a passed or rejected symbol), this fails."""
    passing = _candidate('ZZZPASS')
    rejected = _candidate('ZZZREJECT', oi_usd=1)
    unscreenable = _candidate('ZZZUNSCREENABLE', oi_usd=None)
    result = screener.screen([passing, rejected, unscreenable], FILTERS)
    active_symbols = {'ZZZPASS', 'ZZZREJECT', 'ZZZUNSCREENABLE', 'ZZZUNEVALUATED'}

    unevaluated = screener._unevaluated_symbols(result, active_symbols)

    passed_symbols = {c['symbol'] for c in result.passed}
    rejected_symbols = {s for syms in result.rejected_by.values() for s in syms}
    unscreenable_symbols = {s for syms in result.unscreenable_by.values() for s in syms}

    assert passed_symbols == {'ZZZPASS'}
    assert rejected_symbols == {'ZZZREJECT'}
    assert unscreenable_symbols == {'ZZZUNSCREENABLE'}
    assert unevaluated == {'ZZZUNEVALUATED'}

    all_sets = [passed_symbols, rejected_symbols, unscreenable_symbols, unevaluated]
    for i in range(len(all_sets)):
        for j in range(i + 1, len(all_sets)):
            assert all_sets[i].isdisjoint(all_sets[j]), (all_sets[i], all_sets[j])


# ── Fix round 1: the two new pure computations, each checked against a
# hand-derived expected value -- not against the function's own output. Fix round
# 2 adds efficiency_ratio's algebraic extremes, a test pinning that it and
# ann_vol_pct read their own independent window constants, and a funding_apr
# annualisation test below in the fetch_binance() section. ───────────────────────

def test_annualised_funding_sd_matches_a_hand_computed_value():
    """Two funding events, rates 1% and 3% (0.01 and 0.03, as Binance reports
    them). A symmetric two-point series has a population standard deviation of
    exactly half its range -- (0.03-0.01)/2 = 0.01, i.e. 1 percentage point --
    derived here by hand, not by calling statistics.pstdev, so this checks the
    helper against an independently-derived number rather than its own logic."""
    rates = [0.01, 0.03]
    periods_per_year = 3 * 365  # the platform-default 8h interval
    hand_derived_pct_stdev = 1.0  # (0.03 - 0.01) / 2 * 100
    expected = hand_derived_pct_stdev * math.sqrt(periods_per_year)
    assert screener._annualised_funding_sd(rates, periods_per_year) == pytest.approx(expected)


def test_annualised_funding_sd_is_none_with_fewer_than_two_rates():
    assert screener._annualised_funding_sd([0.01], 1095) is None
    assert screener._annualised_funding_sd([], 1095) is None


def test_ann_vol_and_efficiency_matches_hand_computed_values():
    """100 -> 110 (+10%) -> 99 (110*0.9, exactly -10%): returns are +0.10/-0.10, a
    symmetric pair whose population standard deviation is exactly 0.10 (10
    percentage points) by the same hand-derivation as the funding_sd test above.
    Kaufman efficiency ratio: net |99-100|=1 over total path |110-100|+|99-110|=21."""
    closes = [100.0, 110.0, 99.0]
    ann_vol_pct, efficiency_ratio = screener._ann_vol_and_efficiency(closes)
    assert ann_vol_pct == pytest.approx(10.0 * math.sqrt(365))
    assert efficiency_ratio == pytest.approx(1 / 21)


def test_ann_vol_and_efficiency_is_none_with_fewer_than_two_closes():
    assert screener._ann_vol_and_efficiency([100.0]) == (None, None)
    assert screener._ann_vol_and_efficiency([]) == (None, None)


# ── Fix round 2: efficiency_ratio's algebraic extremes, computed by hand from its
# definition (net displacement over total path), and independent of any window
# constant since both series below are far shorter than EFFICIENCY_RATIO_WINDOW_DAYS. ──

def test_efficiency_ratio_of_a_monotonic_ramp_is_exactly_one():
    """A price that moves the same direction every single day has net displacement
    exactly equal to total path length by construction -- ER's algebraic maximum,
    exactly 1.0, not merely close to it."""
    closes = [100.0 + i for i in range(10)]  # 100, 101, ..., 109: strictly increasing
    _, efficiency_ratio = screener._ann_vol_and_efficiency(closes)
    assert efficiency_ratio == pytest.approx(1.0)


def test_efficiency_ratio_of_a_round_trip_is_exactly_zero():
    """A price that ends exactly where it started has net displacement exactly 0,
    no matter how much it moved in between -- ER's algebraic minimum, exactly 0.0."""
    closes = [100.0, 110.0, 95.0, 105.0, 100.0]  # ends back at its own starting price
    _, efficiency_ratio = screener._ann_vol_and_efficiency(closes)
    assert efficiency_ratio == pytest.approx(0.0)


def _hand_efficiency_ratio(closes):
    """A second, independent reimplementation of Kaufman's ER used only to build
    this test's expected values -- deliberately not calling anything in screener.py,
    so the window-constant test below does not validate the function against its
    own logic, only against its own PAST answer for a differently-windowed slice."""
    diffs = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    total_path = sum(abs(d) for d in diffs)
    net_move = abs(closes[-1] - closes[0])
    return (net_move / total_path) if total_path > 0 else 0.0


def test_efficiency_ratio_and_volatility_use_their_own_window_constants():
    """Guards against re-merging ann_vol_pct's and efficiency_ratio's windows back
    into one shared constant -- fix round 1's actual defect (see the module
    docstring's "Fix round 2" paragraph). Built at CORRELATION_WINDOW_DAYS's real
    length with a shape where the TRAILING EFFICIENCY_RATIO_WINDOW_DAYS days are
    themselves a clean monotonic ramp (hand ER = 1.0) while the FULL window is a
    choppy sawtooth for most of its length (hand ER far below 1.0) -- so the two
    windows are made to disagree by a wide, easily-checked margin, and a reversion
    to one shared window (whichever one) fails this test."""
    window = screener.CORRELATION_WINDOW_DAYS
    tail = screener.EFFICIENCY_RATIO_WINDOW_DAYS
    assert tail < window, 'this test assumes the ER window is strictly the shorter one'

    head_len = window - tail
    # Head: alternates +1/-1 every day, so its net displacement stays near 0 while
    # its path length grows with every day -- low ER if it dominates the window.
    head = [100.0 + (i % 2) for i in range(head_len)]
    # Tail: a clean, monotonic ramp continuing on from the head's last value.
    tail_closes = [head[-1] + i for i in range(1, tail + 1)]
    closes = head + tail_closes

    expected_tail_only_er = _hand_efficiency_ratio(closes[-tail:])
    expected_full_window_er = _hand_efficiency_ratio(closes)
    # Sanity-check the fixture itself is non-degenerate before trusting it to pin
    # anything -- a fixture where both windows happen to agree would pass either way.
    assert expected_tail_only_er == pytest.approx(1.0)
    assert expected_full_window_er < 0.5
    assert expected_tail_only_er != pytest.approx(expected_full_window_er)

    full_returns = [(closes[i] - closes[i - 1]) / closes[i - 1] for i in range(1, len(closes))]
    expected_ann_vol_pct = statistics.pstdev(full_returns) * 100.0 * math.sqrt(365)
    tail_returns = [(tail_closes[i] - tail_closes[i - 1]) / tail_closes[i - 1]
                    for i in range(1, len(tail_closes))]
    expected_ann_vol_pct_if_wrongly_narrowed = (
        statistics.pstdev(tail_returns) * 100.0 * math.sqrt(365))
    assert expected_ann_vol_pct != pytest.approx(expected_ann_vol_pct_if_wrongly_narrowed)

    ann_vol_pct, efficiency_ratio = screener._ann_vol_and_efficiency(closes)

    # efficiency_ratio must come from the TRAILING window, not the full one.
    assert efficiency_ratio == pytest.approx(expected_tail_only_er)
    assert efficiency_ratio != pytest.approx(expected_full_window_er)
    # ann_vol_pct must come from the FULL window, not silently narrowed to match
    # efficiency_ratio's.
    assert ann_vol_pct == pytest.approx(expected_ann_vol_pct)
    assert ann_vol_pct != pytest.approx(expected_ann_vol_pct_if_wrongly_narrowed)


# ── Fix round 4: periods_per_year, a third pure computation, checked the same
# way as the two above -- against hand-derived values, not the function's own
# output. A fixture using only 1h and 8h would already pass under the binary
# this replaces (24*365 if hourly else 3*365 happens to equal the correct
# answer at exactly those two points); 4h is the value that tells them apart. ──

def test_funding_periods_per_year_matches_hand_computed_values_for_1h_4h_and_8h():
    """24 / interval_hours * 365, hand-computed: 24/1*365 = 8760, 24/4*365 =
    2190, 24/8*365 = 1095."""
    assert screener._funding_periods_per_year(1) == pytest.approx(8760)
    assert screener._funding_periods_per_year(4) == pytest.approx(2190)
    assert screener._funding_periods_per_year(8) == pytest.approx(1095)


def test_funding_periods_per_year_is_none_when_the_interval_is_none():
    """No real interval means no real periods_per_year -- never a guessed one."""
    assert screener._funding_periods_per_year(None) is None


# ── fetch_binance()/fetch_hyperliquid(): parsing/shape only, against canned
# responses shaped like the real ones (verified live, see screener.py's module
# docstring) -- not live calls, so these run every time, not just at Step 5. ──

class _FakeHTTPResponse:
    def __init__(self, payload):
        self._body = json.dumps(payload).encode('utf-8')

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def read(self):
        return self._body


def _binance_canned_responses(funding_info):
    """Shared canned-response fixture for one surviving symbol, BTCUSDT, plus one
    COIN-M contract that must be filtered out. `funding_info` is the caller's to
    vary -- it is the only piece that changes between the 'absent -> not hourly'
    and 'present -> hourly' parsing tests below."""
    exchange_info = {'symbols': [
        {'symbol': 'BTCUSDT', 'contractType': 'PERPETUAL', 'status': 'TRADING',
         'quoteAsset': 'USDT', 'onboardDate': 1567965300000},
        # COIN-M margined contract -- must be filtered out (quoteAsset != 'USDT').
        {'symbol': 'BTCUSD_PERP', 'contractType': 'PERPETUAL', 'status': 'TRADING',
         'quoteAsset': 'USD', 'onboardDate': 1567965300000},
    ]}
    tickers = [
        {'symbol': 'BTCUSDT', 'highPrice': '51000', 'lowPrice': '49000',
         'lastPrice': '50500', 'openPrice': '49500', 'quoteVolume': '50000000'},
    ]
    premiums = [{'symbol': 'BTCUSDT', 'lastFundingRate': '0.0001', 'markPrice': '50600'}]
    open_interest = {'symbol': 'BTCUSDT', 'openInterest': '1000', 'time': 1700000000000}
    funding_rate_history = [
        {'symbol': 'BTCUSDT', 'fundingTime': 1, 'fundingRate': '0.0001'},
        {'symbol': 'BTCUSDT', 'fundingTime': 2, 'fundingRate': '0.0003'},
    ]
    klines = [
        [0, '100', '105', '95', '100', '0', 0, '0', 0, '0', '0', '0'],
        [0, '100', '112', '99', '110', '0', 0, '0', 0, '0', '0', '0'],
        [0, '110', '115', '104', '108', '0', 0, '0', 0, '0', '0', '0'],
    ]
    return {
        f'{screener.BINANCE_BASE_URL}/fapi/v1/exchangeInfo': exchange_info,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/ticker/24hr': tickers,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/premiumIndex': premiums,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/fundingInfo': funding_info,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/openInterest?symbol=BTCUSDT': open_interest,
        (f'{screener.BINANCE_BASE_URL}/fapi/v1/fundingRate?symbol=BTCUSDT'
         f'&limit={screener.BINANCE_FUNDING_HISTORY_LIMIT}'): funding_rate_history,
        (f'{screener.BINANCE_BASE_URL}/fapi/v1/klines?symbol=BTCUSDT'
         f'&interval=1d&limit={screener.CORRELATION_WINDOW_DAYS}'): klines,
    }


def test_fetch_binance_parses_a_minimal_canned_response_into_a_well_formed_candidate(monkeypatch):
    # BTCUSDT absent from fundingInfo -> Binance's documented "default interval"
    # semantic -> not hourly.
    responses = _binance_canned_responses(funding_info=[])

    def _fake_urlopen(req, timeout=None):
        return _FakeHTTPResponse(responses[req.full_url])

    monkeypatch.setattr(screener.urllib.request, 'urlopen', _fake_urlopen)
    monkeypatch.setattr(screener.time, 'sleep', lambda s: None)

    candidates = screener.fetch_binance()

    assert len(candidates) == 1  # the COIN-M contract is filtered out
    [c] = candidates
    assert c['symbol'] == 'BTCUSDT'
    assert c['venue'] == 'binance'
    assert set(c) == set(BASELINE)
    assert c['vol_usd_24h'] == 50_000_000.0
    assert c['history_days'] > 0
    assert c['oi_usd'] == 1000.0 * 50600.0  # openInterest qty x markPrice -- no longer == quoteVolume
    assert c['funding_sd'] == pytest.approx(
        screener._annualised_funding_sd([0.0001, 0.0003], 3 * 365))
    # lastFundingRate 0.0001 at the platform-default 8h/3-per-day interval, hand-
    # computed: 0.0001 * 3 * 365 * 100 = 10.95.
    assert c['funding_apr'] == pytest.approx(10.95)
    assert c['ann_vol_pct'] is not None
    assert c['efficiency_ratio'] is not None
    assert c['is_hourly_funding'] is False


def test_fetch_binance_marks_is_hourly_funding_true_when_fundinginfo_lists_the_symbol(monkeypatch):
    """fundingInfo lists a symbol only when it has a NON-default interval (Binance's
    documented semantic -- see screener.py's module docstring); this pins that
    'present' branch, complementing the 'absent' branch the test above covers. A
    hourly interval also changes funding_sd's own periods-per-year, so that
    coupling is pinned here too."""
    responses = _binance_canned_responses(funding_info=[
        {'symbol': 'BTCUSDT', 'fundingIntervalHours': 1, 'adjustedFundingRateCap': '0.03',
         'adjustedFundingRateFloor': '-0.03', 'disclaimer': False},
    ])

    def _fake_urlopen(req, timeout=None):
        return _FakeHTTPResponse(responses[req.full_url])

    monkeypatch.setattr(screener.urllib.request, 'urlopen', _fake_urlopen)
    monkeypatch.setattr(screener.time, 'sleep', lambda s: None)

    [c] = screener.fetch_binance()

    assert c['is_hourly_funding'] is True
    assert c['funding_sd'] == pytest.approx(
        screener._annualised_funding_sd([0.0001, 0.0003], 24 * 365))
    # Fix round 2: funding_apr must also honour is_hourly_funding, the same way
    # funding_sd's periods_per_year just above already does. Hand-computed:
    # lastFundingRate 0.0001 settling hourly annualises to 0.0001*24*365*100 = 87.6.
    assert c['funding_apr'] == pytest.approx(87.6)


def test_funding_apr_annualisation_differs_eightfold_between_hourly_and_8h_funding(monkeypatch):
    """The same lastFundingRate, annualised two different ways depending only on
    is_hourly_funding -- isolates fix round 2's fix (funding_apr now uses
    periods_per_year, not a hardcoded 3*365) from funding_sd's pre-existing,
    already-correct handling of the same flag. Both expected values are
    hand-computed from the formula, not from calling any screener function."""
    last_funding_rate = 0.0001  # matches _binance_canned_responses()'s premiums fixture

    def _fake_urlopen_for(responses):
        def _fake_urlopen(req, timeout=None):
            return _FakeHTTPResponse(responses[req.full_url])
        return _fake_urlopen

    monkeypatch.setattr(screener.time, 'sleep', lambda s: None)

    monkeypatch.setattr(screener.urllib.request, 'urlopen', _fake_urlopen_for(
        _binance_canned_responses(funding_info=[])))  # absent -> default 8h
    [eight_hour_candidate] = screener.fetch_binance()

    monkeypatch.setattr(screener.urllib.request, 'urlopen', _fake_urlopen_for(
        _binance_canned_responses(funding_info=[
            {'symbol': 'BTCUSDT', 'fundingIntervalHours': 1, 'adjustedFundingRateCap': '0.03',
             'adjustedFundingRateFloor': '-0.03', 'disclaimer': False},
        ])))
    [hourly_candidate] = screener.fetch_binance()

    assert eight_hour_candidate['funding_apr'] == pytest.approx(last_funding_rate * 3 * 365 * 100.0)
    assert hourly_candidate['funding_apr'] == pytest.approx(last_funding_rate * 24 * 365 * 100.0)
    # Same input rate, exactly 8x apart purely from the interval flag -- this is
    # the trap fix round 2 closes (round 1 would have shown 1x here, not 8x).
    assert hourly_candidate['funding_apr'] == pytest.approx(eight_hour_candidate['funding_apr'] * 8)


# ── Fix round 4: the real interval, not a binary. is_hourly_funding's
# periods_per_year was still 24*365-if-hourly-else-3*365 (i.e. assumed 8h) even
# though fundingInfo reports a real interval for every symbol -- live evidence
# found 417 of 528 ordinary PERPETUAL contracts actually settle every 4h, not
# 8h (see the module docstring's "Fix round 4" paragraph). The eightfold test
# above only ever exercises 1h and 8h, both of which the old binary happened to
# get right; every test below specifically exercises 4h, the value that
# exposes it. ──────────────────────────────────────────────────────────────

def test_fetch_binance_funding_apr_at_4h_is_exactly_double_the_old_assumed_8h_value(monkeypatch):
    """This is the regression that motivated the fix, pinned directly: the same
    raw lastFundingRate, reported at a real 4h interval, must annualise to
    exactly 2x what the OLD code's assumed-8h path produced from that same
    rate -- not a coincidental value, the specific 2x that periods_per_year
    going from 1095 (3*365, assumed 8h) to 2190 (24/4*365, the real 4h) implies.
    A fixture using only 1h/8h (the eightfold test above) exercises neither the
    real formula nor this defect."""
    last_funding_rate = 0.0001  # matches _binance_canned_responses()'s premiums fixture

    def _fake_urlopen_for(responses):
        def _fake_urlopen(req, timeout=None):
            return _FakeHTTPResponse(responses[req.full_url])
        return _fake_urlopen

    monkeypatch.setattr(screener.time, 'sleep', lambda s: None)

    monkeypatch.setattr(screener.urllib.request, 'urlopen', _fake_urlopen_for(
        _binance_canned_responses(funding_info=[])))  # absent -> old code's "8h" default
    [eight_hour_candidate] = screener.fetch_binance()

    monkeypatch.setattr(screener.urllib.request, 'urlopen', _fake_urlopen_for(
        _binance_canned_responses(funding_info=[
            {'symbol': 'BTCUSDT', 'fundingIntervalHours': 4, 'adjustedFundingRateCap': '0.03',
             'adjustedFundingRateFloor': '-0.03', 'disclaimer': False},
        ])))
    [four_hour_candidate] = screener.fetch_binance()

    assert eight_hour_candidate['funding_apr'] == pytest.approx(10.95)  # 0.0001 * 1095 * 100
    # Hand-computed against the real 4h interval: 0.0001 * (24/4*365) * 100 = 21.9.
    assert four_hour_candidate['funding_apr'] == pytest.approx(21.9)
    assert four_hour_candidate['funding_apr'] == pytest.approx(eight_hour_candidate['funding_apr'] * 2)
    assert four_hour_candidate['funding_interval_hours'] == 4
    assert four_hour_candidate['is_hourly_funding'] is False


def _binance_candidate_for_interval(symbol, funding_interval_hours):
    """A single Binance candidate, built directly via _binance_candidate() rather
    than through fetch_binance()'s HTTP-mocked pipeline, that clears every one of
    FILTERS' eight thresholds by a comfortable margin regardless of which
    funding_interval_hours it is given -- the funding rate (0.00001) is small
    enough that even the hourly case's funding_apr (0.00001*8760*100 = 8.76)
    stays under max_abs_funding_apr (12), so exclude_hourly_funding specifically,
    not funding_apr's magnitude, is what the tests below isolate."""
    onboard_ms = 1567965300000
    symbol_info = {'symbol': symbol, 'contractType': 'PERPETUAL', 'status': 'TRADING',
                   'quoteAsset': 'USDT', 'onboardDate': onboard_ms}
    ticker = {'quoteVolume': '50000000'}
    premium = {'markPrice': '50600', 'lastFundingRate': '0.00001'}
    now_ms = onboard_ms + 400 * 86_400_000  # 400 days of history, comfortably > 120
    oi_raw = {'openInterest': '1000'}  # * markPrice = 50,600,000 USD, comfortably > 10,000,000
    funding_history_raw = [{'fundingRate': '0.00001'}, {'fundingRate': '0.00002'}]
    # A clean 30-day monotonic ramp: efficiency_ratio == 1.0 (comfortably > 0.20),
    # ann_vol_pct small (comfortably < 160). Only close (index 4) is read.
    klines_raw = [[0, '0', '0', '0', str(100.0 + i), '0', 0, '0', 0, '0', '0', '0']
                  for i in range(30)]
    return screener._binance_candidate(
        symbol_info, ticker, premium, now_ms, oi_raw, funding_history_raw,
        klines_raw, funding_interval_hours)


def test_binance_candidate_derives_is_hourly_funding_from_the_real_interval_not_a_below_8h_check():
    """is_hourly_funding must mean 'settles exactly hourly', not 'settles more
    often than the 8h default' -- a fixture using only 1h and 8h would pass
    under either definition; 4h is the value that tells them apart. If a future
    change widened the check to interval_hours < 8, this fails on the 4h case."""
    hourly = _binance_candidate_for_interval('ONEHOUR', 1)
    four_hour = _binance_candidate_for_interval('FOURHOUR', 4)
    eight_hour = _binance_candidate_for_interval('EIGHTHOUR', 8)

    assert hourly['is_hourly_funding'] is True
    assert four_hour['is_hourly_funding'] is False
    assert eight_hour['is_hourly_funding'] is False


def test_exclude_hourly_funding_rejects_only_the_hourly_one_of_1h_4h_and_8h_candidates():
    """The switch itself, exercised against real, differently-metered candidates
    rather than hand-set booleans: a 1h candidate is rejected, a 4h and an 8h
    candidate are both admitted outright, with every other FILTERS threshold
    comfortably cleared by construction (see _binance_candidate_for_interval()).
    The switch must not silently widen to 'anything shorter than 8h'."""
    hourly = _binance_candidate_for_interval('ONEHOUR', 1)
    four_hour = _binance_candidate_for_interval('FOURHOUR', 4)
    eight_hour = _binance_candidate_for_interval('EIGHTHOUR', 8)

    result = screener.screen([hourly, four_hour, eight_hour], FILTERS)

    assert result.rejected_by == {'exclude_hourly_funding': ['ONEHOUR']}
    assert {c['symbol'] for c in result.passed} == {'FOURHOUR', 'EIGHTHOUR'}


def test_a_binance_candidate_with_no_available_funding_interval_is_unscreenable_not_silently_8h():
    """A symbol whose fundingIntervalHours is present but not a usable positive
    number (never observed live, but not a shape fundingInfo's own docs rule
    out) is a genuinely different case from mere absence, which has a documented
    meaning (see fetch_binance()'s own comment for the citation) -- it must
    resolve to None and make the candidate unscreenable for every filter that
    needs a real interval, never silently substituted with
    BINANCE_DEFAULT_FUNDING_INTERVAL_HOURS or any other guessed value."""
    candidate = _binance_candidate_for_interval('BADINTERVAL', 0)
    assert candidate['funding_interval_hours'] is None
    assert candidate['funding_apr'] is None
    assert candidate['funding_sd'] is None
    assert candidate['is_hourly_funding'] is None

    result = screener.screen([candidate], FILTERS)

    assert result.passed == []
    assert result.rejected_by == {}
    assert set(result.unscreenable_by) == {'max_abs_funding_apr', 'max_funding_sd', 'exclude_hourly_funding'}
    for filter_name in result.unscreenable_by:
        assert result.unscreenable_by[filter_name] == ['BADINTERVAL']


def test_fetch_binance_limit_caps_which_symbols_get_the_expensive_per_symbol_calls(monkeypatch):
    """--limit must be applied to the candidate list BEFORE fetch_binance() makes
    any per-symbol call. `responses` deliberately has no entries for ETHUSDT's
    openInterest/fundingRate/klines URLs, so a bug that fetches the excluded
    symbol anyway KeyErrors here instead of silently passing."""
    exchange_info = {'symbols': [
        {'symbol': 'BTCUSDT', 'contractType': 'PERPETUAL', 'status': 'TRADING',
         'quoteAsset': 'USDT', 'onboardDate': 1567965300000},
        {'symbol': 'ETHUSDT', 'contractType': 'PERPETUAL', 'status': 'TRADING',
         'quoteAsset': 'USDT', 'onboardDate': 1567965300000},
    ]}
    tickers = [
        {'symbol': 'BTCUSDT', 'highPrice': '51000', 'lowPrice': '49000',
         'lastPrice': '50500', 'openPrice': '49500', 'quoteVolume': '50000000'},
        {'symbol': 'ETHUSDT', 'highPrice': '3000', 'lowPrice': '2900',
         'lastPrice': '2950', 'openPrice': '2920', 'quoteVolume': '40000000'},
    ]
    premiums = [
        {'symbol': 'BTCUSDT', 'lastFundingRate': '0.0001', 'markPrice': '50600'},
        {'symbol': 'ETHUSDT', 'lastFundingRate': '0.0001', 'markPrice': '2950'},
    ]
    responses = {
        f'{screener.BINANCE_BASE_URL}/fapi/v1/exchangeInfo': exchange_info,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/ticker/24hr': tickers,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/premiumIndex': premiums,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/fundingInfo': [],
        f'{screener.BINANCE_BASE_URL}/fapi/v1/openInterest?symbol=BTCUSDT':
            {'symbol': 'BTCUSDT', 'openInterest': '1000', 'time': 1},
        (f'{screener.BINANCE_BASE_URL}/fapi/v1/fundingRate?symbol=BTCUSDT'
         f'&limit={screener.BINANCE_FUNDING_HISTORY_LIMIT}'):
            [{'symbol': 'BTCUSDT', 'fundingTime': 1, 'fundingRate': '0.0001'}],
        (f'{screener.BINANCE_BASE_URL}/fapi/v1/klines?symbol=BTCUSDT'
         f'&interval=1d&limit={screener.CORRELATION_WINDOW_DAYS}'):
            [[0, '100', '105', '95', '100', '0', 0, '0', 0, '0', '0', '0'],
             [0, '100', '112', '99', '110', '0', 0, '0', 0, '0', '0', '0']],
    }

    def _fake_urlopen(req, timeout=None):
        return _FakeHTTPResponse(responses[req.full_url])

    monkeypatch.setattr(screener.urllib.request, 'urlopen', _fake_urlopen)
    monkeypatch.setattr(screener.time, 'sleep', lambda s: None)

    candidates = screener.fetch_binance(limit=1)

    assert [c['symbol'] for c in candidates] == ['BTCUSDT']


def test_fetch_binance_percent_encodes_non_ascii_symbols_in_per_symbol_urls(monkeypatch):
    """A real, currently-live Binance perpetual carries this exact CJK symbol (seen
    in round 0's live-run output). Interpolating it raw into a URL crashes
    http.client's ASCII request-line encode with UnicodeEncodeError -- the first
    full live run of this round's fetch_binance() hit exactly this. The
    canned-response dict below is keyed by the PERCENT-ENCODED url, so a
    regression back to the raw symbol KeyErrors here instead of silently passing."""
    exotic_symbol = '币安人生USDT'
    encoded = urllib.parse.quote(exotic_symbol, safe='')
    exchange_info = {'symbols': [
        {'symbol': exotic_symbol, 'contractType': 'PERPETUAL', 'status': 'TRADING',
         'quoteAsset': 'USDT', 'onboardDate': 1567965300000},
    ]}
    tickers = [{'symbol': exotic_symbol, 'highPrice': '2', 'lowPrice': '1',
                'lastPrice': '1.5', 'openPrice': '1', 'quoteVolume': '50000000'}]
    premiums = [{'symbol': exotic_symbol, 'lastFundingRate': '0.0001', 'markPrice': '1.5'}]
    responses = {
        f'{screener.BINANCE_BASE_URL}/fapi/v1/exchangeInfo': exchange_info,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/ticker/24hr': tickers,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/premiumIndex': premiums,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/fundingInfo': [],
        f'{screener.BINANCE_BASE_URL}/fapi/v1/openInterest?symbol={encoded}':
            {'symbol': exotic_symbol, 'openInterest': '1', 'time': 1},
        (f'{screener.BINANCE_BASE_URL}/fapi/v1/fundingRate?symbol={encoded}'
         f'&limit={screener.BINANCE_FUNDING_HISTORY_LIMIT}'):
            [{'symbol': exotic_symbol, 'fundingTime': 1, 'fundingRate': '0.0001'}],
        (f'{screener.BINANCE_BASE_URL}/fapi/v1/klines?symbol={encoded}'
         f'&interval=1d&limit={screener.CORRELATION_WINDOW_DAYS}'):
            [[0, '1', '1.1', '0.9', '1', '0', 0, '0', 0, '0', '0', '0'],
             [0, '1', '1.1', '0.9', '1.05', '0', 0, '0', 0, '0', '0', '0']],
    }

    def _fake_urlopen(req, timeout=None):
        return _FakeHTTPResponse(responses[req.full_url])

    monkeypatch.setattr(screener.urllib.request, 'urlopen', _fake_urlopen)
    monkeypatch.setattr(screener.time, 'sleep', lambda s: None)

    [c] = screener.fetch_binance()

    assert c['symbol'] == exotic_symbol


def test_fetch_binance_includes_tradifi_perpetual_contracts(monkeypatch):
    """Fix round 3's own defect: fetch_binance() accepted only
    contractType == 'PERPETUAL', silently excluding every Binance
    TRADIFI_PERPETUAL listing (tokenised equities/commodities/indices, e.g.
    AAPLUSDT) -- every equity/commodity/index listing in the seeded universe is
    one of these. Non-degenerate fixture, per this round's own rule: alongside
    the TRADIFI_PERPETUAL symbol (AAPLUSDT, must now be admitted) it also carries
    an ordinary PERPETUAL symbol (BTCUSDT, must still be admitted) and a
    TRADIFI_PERPETUAL symbol that is NOT status='TRADING' (MSFTUSDT, must still
    be excluded) -- a fixture with only the TRADIFI row would pass under a
    filter that accepts everything, and one that dropped the status check while
    adding the new contract type would wrongly admit MSFTUSDT. MSFTUSDT's
    per-symbol URLs are deliberately absent from `responses`, so wrongly
    fetching it KeyErrors here instead of silently passing (the same trick
    test_fetch_binance_limit_caps_which_symbols_get_the_expensive_per_symbol_calls
    already uses)."""
    exchange_info = {'symbols': [
        {'symbol': 'BTCUSDT', 'contractType': 'PERPETUAL', 'status': 'TRADING',
         'quoteAsset': 'USDT', 'onboardDate': 1567965300000},
        {'symbol': 'AAPLUSDT', 'contractType': 'TRADIFI_PERPETUAL', 'status': 'TRADING',
         'quoteAsset': 'USDT', 'onboardDate': 1786320087535},
        {'symbol': 'MSFTUSDT', 'contractType': 'TRADIFI_PERPETUAL', 'status': 'BREAK',
         'quoteAsset': 'USDT', 'onboardDate': 1786320087535},
    ]}
    tickers = [
        {'symbol': 'BTCUSDT', 'highPrice': '51000', 'lowPrice': '49000',
         'lastPrice': '50500', 'openPrice': '49500', 'quoteVolume': '50000000'},
        {'symbol': 'AAPLUSDT', 'highPrice': '330', 'lowPrice': '300',
         'lastPrice': '320', 'openPrice': '310', 'quoteVolume': '20000000'},
    ]
    premiums = [
        {'symbol': 'BTCUSDT', 'lastFundingRate': '0.0001', 'markPrice': '50600'},
        {'symbol': 'AAPLUSDT', 'lastFundingRate': '0.0001', 'markPrice': '320'},
    ]
    responses = {
        f'{screener.BINANCE_BASE_URL}/fapi/v1/exchangeInfo': exchange_info,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/ticker/24hr': tickers,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/premiumIndex': premiums,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/fundingInfo': [],
        f'{screener.BINANCE_BASE_URL}/fapi/v1/openInterest?symbol=BTCUSDT':
            {'symbol': 'BTCUSDT', 'openInterest': '1000', 'time': 1},
        f'{screener.BINANCE_BASE_URL}/fapi/v1/openInterest?symbol=AAPLUSDT':
            {'symbol': 'AAPLUSDT', 'openInterest': '500', 'time': 1},
        (f'{screener.BINANCE_BASE_URL}/fapi/v1/fundingRate?symbol=BTCUSDT'
         f'&limit={screener.BINANCE_FUNDING_HISTORY_LIMIT}'):
            [{'symbol': 'BTCUSDT', 'fundingTime': 1, 'fundingRate': '0.0001'}],
        (f'{screener.BINANCE_BASE_URL}/fapi/v1/fundingRate?symbol=AAPLUSDT'
         f'&limit={screener.BINANCE_FUNDING_HISTORY_LIMIT}'):
            [{'symbol': 'AAPLUSDT', 'fundingTime': 1, 'fundingRate': '0.0001'}],
        (f'{screener.BINANCE_BASE_URL}/fapi/v1/klines?symbol=BTCUSDT'
         f'&interval=1d&limit={screener.BINANCE_KLINES_LIMIT}'):
            [[0, '100', '105', '95', '100', '0', 0, '0', 0, '0', '0', '0'],
             [0, '100', '112', '99', '110', '0', 0, '0', 0, '0', '0', '0']],
        (f'{screener.BINANCE_BASE_URL}/fapi/v1/klines?symbol=AAPLUSDT'
         f'&interval=1d&limit={screener.BINANCE_KLINES_LIMIT}'):
            [[0, '300', '305', '295', '300', '0', 0, '0', 0, '0', '0', '0'],
             [0, '300', '312', '299', '310', '0', 0, '0', 0, '0', '0', '0']],
        # Deliberately NO entries for MSFTUSDT's per-symbol URLs.
    }

    def _fake_urlopen(req, timeout=None):
        return _FakeHTTPResponse(responses[req.full_url])

    monkeypatch.setattr(screener.urllib.request, 'urlopen', _fake_urlopen)
    monkeypatch.setattr(screener.time, 'sleep', lambda s: None)

    candidates = screener.fetch_binance()

    assert {c['symbol'] for c in candidates} == {'BTCUSDT', 'AAPLUSDT'}
    contract_type_by_symbol = {c['symbol']: c['contract_type'] for c in candidates}
    assert contract_type_by_symbol == {'BTCUSDT': 'PERPETUAL', 'AAPLUSDT': 'TRADIFI_PERPETUAL'}


def test_fetch_hyperliquid_parses_a_minimal_canned_response_into_a_well_formed_candidate(monkeypatch):
    payload = [
        {'universe': [{'name': 'BTC', 'szDecimals': 5, 'maxLeverage': 40}]},
        [{'dayNtlVlm': '80000000', 'funding': '0.0000125', 'markPx': '51000',
          'openInterest': '1200', 'prevDayPx': '50000'}],
    ]

    def _fake_urlopen(req, timeout=None):
        return _FakeHTTPResponse(payload)

    monkeypatch.setattr(screener.urllib.request, 'urlopen', _fake_urlopen)

    candidates = screener.fetch_hyperliquid()

    assert len(candidates) == 1
    [c] = candidates
    assert c['symbol'] == 'BTC'
    assert c['venue'] == 'hyperliquid'
    assert set(c) == set(BASELINE)
    assert c['oi_usd'] == 1200 * 51000.0
    assert c['vol_usd_24h'] == 80_000_000.0
    # No per-symbol price-history endpoint is in scope (Hyperliquid's candleSnapshot
    # windowing "is not characterizable" -- Phase 5 handoff) and no funding-history
    # endpoint either (a single current-rate snapshot has no dispersion to measure):
    # both refused (None), never a guessed constant.
    assert c['history_days'] is None
    assert c['efficiency_ratio'] is None
    assert c['funding_sd'] is None
    # Confirmed hourly settlement, official docs (see screener.py's module
    # docstring for the citation) -- a real measurement, not a placeholder.
    assert c['is_hourly_funding'] is True
    # Fix round 4: the interval is_hourly_funding above is derived from (== 1),
    # not stored independently -- see HYPERLIQUID_FUNDING_INTERVAL_HOURS.
    assert c['funding_interval_hours'] == 1
    # Fix round 3: a cited, venue-wide fact (main dex lists only standard linear
    # crypto perpetuals), not a per-candidate guess -- see _hyperliquid_candidate().
    assert c['contract_type'] == 'PERPETUAL'


def test_fetch_hyperliquid_limit_caps_how_many_candidates_are_returned(monkeypatch):
    payload = [
        {'universe': [{'name': 'BTC'}, {'name': 'ETH'}]},
        [{'dayNtlVlm': '1', 'funding': '0.00001', 'markPx': '1', 'openInterest': '1', 'prevDayPx': '1'},
         {'dayNtlVlm': '1', 'funding': '0.00001', 'markPx': '1', 'openInterest': '1', 'prevDayPx': '1'}],
    ]

    def _fake_urlopen(req, timeout=None):
        return _FakeHTTPResponse(payload)

    monkeypatch.setattr(screener.urllib.request, 'urlopen', _fake_urlopen)

    candidates = screener.fetch_hyperliquid(limit=1)

    assert [c['symbol'] for c in candidates] == ['BTC']


# ── write_draft(): against scratch_db/clean from conftest.py. Local _instrument()/
# _listing() helpers mirror test_migration_006.py's (module-private there too, not
# exported via conftest, so duplicating the same ~10-line shape is the established
# pattern rather than a new one). ─────────────────────────────────────────────

def _instrument(conn, underlying, family='crypto'):
    with conn.cursor() as cur:
        cur.execute(
            'INSERT INTO instrument (underlying, family, cluster_id, display_name) '
            'VALUES (%s, %s, %s, %s) RETURNING id',
            (underlying, family, 'crypto-complex', underlying),
        )
        return cur.fetchone()[0]


def _listing(conn, instrument_id, storage_symbol, venue='binance'):
    with conn.cursor() as cur:
        cur.execute(
            'INSERT INTO listing (instrument_id, venue, seed_symbol, api_symbol, '
            'storage_symbol, contract_type, fee_bps, funding_apr, funding_sd, '
            'is_primary, costs_modelled) '
            'VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id',
            (instrument_id, venue, storage_symbol, storage_symbol, storage_symbol,
             'PERPETUAL', 10, 9.3, 2, True, True),
        )
        return cur.fetchone()[0]


def _screen_result_for(symbols, filters=FILTERS):
    return screener.screen([_candidate(s) for s in symbols], filters)


def test_write_draft_creates_a_draft_version_with_members_at_both_intervals(clean):
    btc = _instrument(clean, 'ZZZBTC')
    _listing(clean, btc, 'ZZZBTCUSDT')
    result = _screen_result_for(['ZZZBTCUSDT'])

    draft = screener.write_draft(clean, result, 'sr_test_draft_basic')

    with clean.cursor() as cur:
        cur.execute('SELECT status FROM universe_version WHERE id = %s', (draft.version_id,))
        assert cur.fetchone()[0] == 'draft'
        cur.execute(
            'SELECT interval, tier, bar_count, enabled FROM universe_member '
            'WHERE version_id = %s ORDER BY interval',
            (draft.version_id,),
        )
        assert cur.fetchall() == [('1d', 'C', 0, True), ('4h', 'C', 0, True)]
    assert draft.member_count == 2
    assert draft.matched_listing_count == 1
    assert draft.unmatched_symbols == []


def test_write_draft_records_screener_run_with_filters_and_counts(clean):
    btc = _instrument(clean, 'ZZZBTC')
    _listing(clean, btc, 'ZZZBTCUSDT')
    candidates = [_candidate('ZZZBTCUSDT'), _candidate('ZZZREJECTED', oi_usd=1)]
    result = screener.screen(candidates, FILTERS)

    screener.write_draft(clean, result, 'sr_test_run_row')

    with clean.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute('SELECT * FROM screener_run WHERE id = %s', ('sr_test_run_row',))
        row = cur.fetchone()
    assert row['screened'] == 2
    assert row['passed'] == 1
    assert row['filters'] == asdict(FILTERS)


def test_write_draft_never_writes_a_listing_or_instrument_row(clean):
    """The carried-forward finding from Task 3's review: registry_seed's
    storage_symbol collision hole is in the code that INSERTs/UPDATEs `listing`.
    write_draft has no such statement anywhere -- it only ever SELECTs from
    `listing` to find an id to attach a member to. This candidate's storage_symbol
    deliberately matches no listing, so a correct write_draft must report it, not
    create one."""
    with clean.cursor() as cur:
        cur.execute('SELECT count(*) FROM instrument')
        instruments_before = cur.fetchone()[0]
        cur.execute('SELECT count(*) FROM listing')
        listings_before = cur.fetchone()[0]

    result = _screen_result_for(['ZZZNOTINREGISTRY'])
    draft = screener.write_draft(clean, result, 'sr_test_no_new_listing')

    with clean.cursor() as cur:
        cur.execute('SELECT count(*) FROM instrument')
        assert cur.fetchone()[0] == instruments_before
        cur.execute('SELECT count(*) FROM listing')
        assert cur.fetchone()[0] == listings_before

    assert draft.unmatched_symbols == ['ZZZNOTINREGISTRY']
    assert draft.member_count == 0
    assert draft.matched_listing_count == 0


def test_write_draft_matches_some_and_reports_others_in_the_same_run(clean):
    btc = _instrument(clean, 'ZZZBTC')
    _listing(clean, btc, 'ZZZBTCUSDT')
    result = _screen_result_for(['ZZZBTCUSDT', 'ZZZGHOST'])

    draft = screener.write_draft(clean, result, 'sr_test_mixed')

    assert draft.matched_listing_count == 1
    assert draft.member_count == 2
    assert draft.unmatched_symbols == ['ZZZGHOST']


def test_write_draft_leaves_no_partial_state_when_the_run_id_already_exists(clean):
    """A duplicate id fails on write_draft's very first statement (the screener_run
    insert), before the draft universe_version or any member is written -- so a
    correct implementation leaves exactly the first call's one version behind,
    never a second one."""
    btc = _instrument(clean, 'ZZZBTC')
    _listing(clean, btc, 'ZZZBTCUSDT')
    result = _screen_result_for(['ZZZBTCUSDT'])
    screener.write_draft(clean, result, 'sr_test_dup')

    with pytest.raises(psycopg2.errors.UniqueViolation):
        screener.write_draft(clean, result, 'sr_test_dup')

    with clean.cursor() as cur:
        cur.execute("SELECT count(*) FROM universe_version WHERE screener_run_id = 'sr_test_dup'")
        assert cur.fetchone()[0] == 1


# ── Fix round 1: write_draft() refuses outright, before touching the connection,
# while any candidate is unscreenable or while nothing was screened at all. ──

def test_write_draft_raises_when_a_candidate_is_unscreenable(clean):
    result = screener.screen([_candidate('ZZZNOOI', oi_usd=None)], FILTERS)

    with pytest.raises(screener.UnscreenableRun) as exc_info:
        screener.write_draft(clean, result, 'sr_test_unscreenable')

    message = str(exc_info.value)
    assert 'min_oi_usd' in message
    assert '1' in message
    with clean.cursor() as cur:
        cur.execute('SELECT count(*) FROM screener_run')
        assert cur.fetchone()[0] == 0
        cur.execute('SELECT count(*) FROM universe_version')
        assert cur.fetchone()[0] == 0


def test_write_draft_raises_naming_every_missing_filter_and_its_own_count(clean):
    candidates = [
        _candidate('ZZZA', oi_usd=None),
        _candidate('ZZZB', oi_usd=None),
        _candidate('ZZZC', funding_sd=None),
    ]
    result = screener.screen(candidates, FILTERS)

    with pytest.raises(screener.UnscreenableRun) as exc_info:
        screener.write_draft(clean, result, 'sr_test_unscreenable_multi')

    message = str(exc_info.value)
    assert 'min_oi_usd' in message and '2' in message
    assert 'max_funding_sd' in message and '1' in message


def test_write_draft_raises_when_zero_candidates_were_screened(clean):
    result = screener.screen([], FILTERS)

    with pytest.raises(screener.UnscreenableRun):
        screener.write_draft(clean, result, 'sr_test_zero_screened')

    with clean.cursor() as cur:
        cur.execute('SELECT count(*) FROM screener_run')
        assert cur.fetchone()[0] == 0


# ── Fix round 3: the general guard -- write_draft() refuses outright, before any
# write statement, while any active-universe listing (for SCREENED_VENUES) was
# never evaluated at all. Same shape as the unscreenable guard above, but a
# genuinely different condition: no candidate here is unscreenable, so the
# pre-existing guard cannot be what fires. ────────────────────────────────

def test_write_draft_raises_when_an_active_universe_listing_is_unevaluated(clean):
    """'ZZZBTCUSDT' is seeded into an ACTIVE universe_version/universe_member
    (venue='binance', one of SCREENED_VENUES) but the run's own candidate list
    only ever contains 'ZZZOTHER' -- a passing, fully-measured candidate, so the
    pre-existing unscreenable guard has nothing to fire on. Only the new
    unevaluated guard can raise here."""
    btc = _instrument(clean, 'ZZZBTC')
    listing_id = _listing(clean, btc, 'ZZZBTCUSDT')
    with clean.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('active') RETURNING id")
        version_id = cur.fetchone()[0]
        cur.execute(
            'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count) '
            'VALUES (%s, %s, %s, %s, %s)',
            (version_id, listing_id, '4h', 'C', 0),
        )

    result = _screen_result_for(['ZZZOTHER'])
    assert result.unscreenable_by == {}  # isolates the new guard from the old one

    with pytest.raises(screener.UnscreenableRun) as exc_info:
        screener.write_draft(clean, result, 'sr_test_unevaluated')

    message = str(exc_info.value)
    assert 'ZZZBTCUSDT' in message
    assert '1' in message
    with clean.cursor() as cur:
        cur.execute('SELECT count(*) FROM screener_run')
        assert cur.fetchone()[0] == 0
        # Only the one pre-existing active version (this test's own fixture) --
        # no second, draft version was written by the failed call.
        cur.execute('SELECT count(*) FROM universe_version')
        assert cur.fetchone()[0] == 1
