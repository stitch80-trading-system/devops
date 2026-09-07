"""
screener.screen() is a pure function -- these tests build candidate dicts by hand
and never touch a venue or a database for that part of the suite. One test per
filter (a candidate failing exactly that filter, everything else baseline-passing,
per BASELINE/_candidate() below), then one boundary test per numeric threshold
(min_* inclusive, max_* inclusive -- an off-by-one here silently changes the
universe), then the shared baseline's own passing test and the purity test, both
given verbatim in the task brief. exclude_hourly_funding is a switch, not a
numeric threshold, so it gets a negative test but no boundary test.

fetch_binance()/fetch_hyperliquid() get one parsing test each, against a response
shape verified live on 2026-09-07 (see screener.py's module docstring) -- cheap
insurance against a KeyError before the real Step 5 live run spends API calls.

write_draft() is tested against scratch_db/clean from conftest.py (shared with
test_migration_006.py and test_registry_seed.py), with its own minimal
_instrument()/_listing() helpers -- not imported from test_migration_006.py,
which keeps them module-private the same way that file does; conftest.py itself
is not touched, per the task's constraints.
"""
import json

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


# ── fetch_binance()/fetch_hyperliquid(): parsing/shape only, against canned
# responses shaped like the real ones (verified live 2026-09-07, see screener.py's
# module docstring) -- not live calls, so these run every time, not just at
# Step 5. ──────────────────────────────────────────────────────────────────────

class _FakeHTTPResponse:
    def __init__(self, payload):
        self._body = json.dumps(payload).encode('utf-8')

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def read(self):
        return self._body


def test_fetch_binance_parses_a_minimal_canned_response_into_a_well_formed_candidate(monkeypatch):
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
    premiums = [{'symbol': 'BTCUSDT', 'lastFundingRate': '0.0001'}]
    responses = {
        f'{screener.BINANCE_BASE_URL}/fapi/v1/exchangeInfo': exchange_info,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/ticker/24hr': tickers,
        f'{screener.BINANCE_BASE_URL}/fapi/v1/premiumIndex': premiums,
    }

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
