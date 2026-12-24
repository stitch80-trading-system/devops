"""
Shared fixtures for the registry test suite.

scratch_db and clean used to be defined once per test module. A second module needed the
same throwaway-database fixture, and copying it into a
second file would have been the "same rule written twice" failure this project
has hit four times (see the Phase 6 handoff, section 7). So it lives here once,
and every test module in this directory picks it up automatically.
"""
import os
import pathlib
import sys
import uuid

import psycopg2
import pytest

# scripts/ (the parent of this tests/ directory) holds registry_db.py and
# registry_seed.py as plain modules, not a package -- put it on sys.path so
# test_registry_seed.py can `import registry_seed` regardless of where pytest
# is invoked from.
SCRIPTS_DIR = pathlib.Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

# backtest-analyzer/ema_wave -- a sibling repo's plain-module directory (same
# "not a package" shape as SCRIPTS_DIR above) -- on sys.path too, mirroring
# run_sweep.py's own two-directory sys.path setup exactly (see its module
# docstring). Added here, once, rather than as an import-order-dependent side
# effect of some test module happening to `import run_sweep` first (which
# would make a cross-repo import in, say, test_results_db.py silently depend
# on pytest's collection order): the results_db/selection boundary test needs
# `import selection` (backtest-analyzer/ema_wave/selection.py) from
# test_results_db.py, which otherwise has no reason to load anything
# analyzer-side.
EMA_WAVE_DIR = pathlib.Path(__file__).resolve().parents[3] / 'backtest-analyzer' / 'ema_wave'
if str(EMA_WAVE_DIR) not in sys.path:
    sys.path.insert(0, str(EMA_WAVE_DIR))

_INIT = pathlib.Path(__file__).resolve().parents[2] / 'docker' / 'init-scripts'
# Applied in order: 007 references universe_version(id), so 006 must exist first;
# 008 and 009 ALTER the table 007 creates, so 007 must exist before they run.
MIGRATIONS = [_INIT / '006-instrument-registry.sql',
              _INIT / '007-backtest-results.sql',
              _INIT / '008-best-config-series-count.sql',
              _INIT / '009-best-config-concentration.sql']
MIGRATION = MIGRATIONS[0]      # kept: test_migration_006 reads this name

# No default DSN, ever -- the real password lives in
# docker/.env (TIMESCALEDB_PASSWORD), which is git-ignored precisely so it is never
# committed. A hardcoded fallback here would be a second place for that password to
# leak from. Build the DSN in your shell instead:
#   export REGISTRY_ADMIN_DSN="postgresql://trading:$(grep -E '^TIMESCALEDB_PASSWORD=' docker/.env | cut -d= -f2-)@localhost:5432/trading_data"
# Without it, only the tests that request a database are skipped (see scratch_db).
ADMIN_DSN = os.environ.get('REGISTRY_ADMIN_DSN')


@pytest.fixture(scope='module')
def scratch_db():
    """A fresh database per test module. Never touches trading_data's own tables."""
    if not ADMIN_DSN:
        pytest.skip(
            "REGISTRY_ADMIN_DSN is not set -- there is no default. Construct it from the "
            "real password in docker/.env (TIMESCALEDB_PASSWORD), e.g.:\n"
            "  export REGISTRY_ADMIN_DSN=\"postgresql://trading:"
            "$(grep -E '^TIMESCALEDB_PASSWORD=' docker/.env | cut -d= -f2-)"
            "@localhost:5432/trading_data\""
        )
    name = f'registry_test_{uuid.uuid4().hex[:12]}'
    admin = psycopg2.connect(ADMIN_DSN)
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f'CREATE DATABASE {name}')
    dsn = ADMIN_DSN.rsplit('/', 1)[0] + '/' + name
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    with conn.cursor() as cur:
        for m in MIGRATIONS:
            cur.execute(m.read_text())
    yield conn
    conn.close()
    with admin.cursor() as cur:
        cur.execute(f'DROP DATABASE {name}')
    admin.close()


@pytest.fixture
def clean(scratch_db):
    with scratch_db.cursor() as cur:
        cur.execute('TRUNCATE universe_member, universe_version, screener_run, listing, instrument RESTART IDENTITY CASCADE')
    return scratch_db
