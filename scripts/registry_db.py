"""Shared Postgres access for the registry scripts. Stdlib + psycopg2 only."""
import os

import psycopg2


def connect(dsn: str | None = None):
    """
    Opens a connection with autocommit OFF: every registry write is a transaction,
    because a half-seeded universe version is worse than none -- the publisher
    would read it and the engine would act on it.

    No default DSN, ever. The real password is a 20-character secret in the
    git-ignored devops/docker/.env (TIMESCALEDB_PASSWORD); a hardcoded fallback
    here would be a second place for it to leak from. Build REGISTRY_DSN yourself:
      export REGISTRY_DSN="postgresql://trading:$(grep -E '^TIMESCALEDB_PASSWORD=' docker/.env | cut -d= -f2-)@localhost:5432/trading_data"
    """
    resolved = dsn or os.environ.get('REGISTRY_DSN')
    if not resolved:
        raise RuntimeError(
            "REGISTRY_DSN is not set -- there is no default. Construct it from the "
            "real password in docker/.env (TIMESCALEDB_PASSWORD), e.g.:\n"
            "  export REGISTRY_DSN=\"postgresql://trading:"
            "$(grep -E '^TIMESCALEDB_PASSWORD=' docker/.env | cut -d= -f2-)"
            "@localhost:5432/trading_data\""
        )
    return psycopg2.connect(resolved)
