"""PostgreSQL pool and schema migrations."""
from __future__ import annotations

import logging
from contextlib import contextmanager
from typing import Any, Iterator

from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool

log = logging.getLogger("swenax.database")

SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS swenax_members (
        guild_id BIGINT NOT NULL,
        user_id BIGINT NOT NULL,
        xp BIGINT NOT NULL DEFAULT 0 CHECK (xp >= 0),
        level INTEGER NOT NULL DEFAULT 1 CHECK (level >= 1),
        messages BIGINT NOT NULL DEFAULT 0 CHECK (messages >= 0),
        last_message_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (guild_id, user_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS swenax_members_rank_idx ON swenax_members (guild_id, level DESC, xp DESC)",
    """
    CREATE TABLE IF NOT EXISTS swenax_voice_totals (
        guild_id BIGINT NOT NULL,
        user_id BIGINT NOT NULL,
        total_seconds BIGINT NOT NULL DEFAULT 0 CHECK (total_seconds >= 0),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (guild_id, user_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS swenax_voice_totals_rank_idx ON swenax_voice_totals (guild_id, total_seconds DESC)",
    """
    CREATE TABLE IF NOT EXISTS swenax_giveaways (
        message_id BIGINT PRIMARY KEY,
        guild_id BIGINT NOT NULL,
        channel_id BIGINT NOT NULL,
        host_id BIGINT NOT NULL,
        prize TEXT NOT NULL,
        winner_count INTEGER NOT NULL CHECK (winner_count >= 1),
        ends_at TIMESTAMPTZ NOT NULL,
        ended BOOLEAN NOT NULL DEFAULT FALSE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    "CREATE INDEX IF NOT EXISTS swenax_giveaways_active_idx ON swenax_giveaways (ended, ends_at)",
    """
    CREATE TABLE IF NOT EXISTS swenax_giveaway_entries (
        message_id BIGINT NOT NULL REFERENCES swenax_giveaways (message_id) ON DELETE CASCADE,
        user_id BIGINT NOT NULL,
        joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (message_id, user_id)
    )
    """,
)


class Database:
    def __init__(self, dsn: str, min_conn: int = 1, max_conn: int = 8, sslmode: str = "require"):
        self.dsn = dsn
        self.min_conn = min_conn
        self.max_conn = max_conn
        self.sslmode = sslmode
        self._pool: ThreadedConnectionPool | None = None

    def open(self) -> None:
        if self._pool is None:
            self._pool = ThreadedConnectionPool(
                self.min_conn,
                self.max_conn,
                self.dsn,
                sslmode=self.sslmode,
                connect_timeout=10,
            )
        self.migrate()

    def close(self) -> None:
        if self._pool is not None:
            self._pool.closeall()
            self._pool = None

    @contextmanager
    def connection(self) -> Iterator[Any]:
        if self._pool is None:
            raise RuntimeError("Database pool is not initialized")
        conn = self._pool.getconn()
        broken = False
        try:
            yield conn
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                broken = True
            else:
                broken = bool(conn.closed)
            raise
        finally:
            self._pool.putconn(conn, close=broken)

    @contextmanager
    def cursor(self) -> Iterator[Any]:
        with self.connection() as conn:
            cur = conn.cursor(cursor_factory=RealDictCursor)
            try:
                yield cur
            finally:
                cur.close()

    def migrate(self) -> None:
        with self.cursor() as cur:
            for statement in SCHEMA_STATEMENTS:
                cur.execute(statement)
        log.info("Database schema verified.")

    def health(self) -> bool:
        with self.cursor() as cur:
            cur.execute("SELECT 1 AS ok")
            row = cur.fetchone()
            return bool(row and row["ok"] == 1)
