"""PostgreSQL pool and schema migrations."""
from __future__ import annotations
from contextlib import contextmanager
from typing import Iterator, Any
import logging
from psycopg2.pool import ThreadedConnectionPool
from psycopg2.extras import RealDictCursor
log=logging.getLogger("swenax.database")
class Database:
    def __init__(self,dsn:str,min_conn:int=1,max_conn:int=8,sslmode:str="require"):
        self.dsn,self.min_conn,self.max_conn,self.sslmode=dsn,min_conn,max_conn,sslmode
        self._pool:ThreadedConnectionPool|None=None
    def open(self)->None:
        if self._pool is None: self._pool=ThreadedConnectionPool(self.min_conn,self.max_conn,self.dsn,sslmode=self.sslmode,connect_timeout=10)
        self.migrate()
    def close(self)->None:
        if self._pool is not None: self._pool.closeall(); self._pool=None
    @contextmanager
    def connection(self)->Iterator[Any]:
        if self._pool is None: raise RuntimeError("Database pool is not initialized")
        conn=self._pool.getconn(); broken=False
        try: yield conn; conn.commit()
        except Exception: conn.rollback(); broken=bool(conn.closed); raise
        finally: self._pool.putconn(conn,close=broken)
    @contextmanager
    def cursor(self)->Iterator[Any]:
        with self.connection() as conn:
            cur=conn.cursor(cursor_factory=RealDictCursor)
            try: yield cur
            finally: cur.close()
    def migrate(self)->None:
        sql=[
        """CREATE TABLE IF NOT EXISTS swenax_members(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,xp BIGINT NOT NULL DEFAULT 0 CHECK(xp>=0),level INTEGER NOT NULL DEFAULT 1 CHECK(level>=1),messages BIGINT NOT NULL DEFAULT 0 CHECK(messages>=0),last_message_at TIMESTAMPTZ,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(guild_id,user_id))""",
        "CREATE INDEX IF NOT EXISTS swenax_members_rank_idx ON swenax_members(guild_id,level DESC,xp DESC)",
        """CREATE TABLE IF NOT EXISTS swenax_voice_totals(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,total_seconds BIGINT NOT NULL DEFAULT 0 CHECK(total_seconds>=0),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(guild_id,user_id))""",
        """CREATE TABLE IF NOT EXISTS swenax_wallets(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,balance BIGINT NOT NULL DEFAULT 0 CHECK(balance>=0),daily_claimed_at TIMESTAMPTZ,PRIMARY KEY(guild_id,user_id))"""]
        with self.cursor() as cur:
            for statement in sql: cur.execute(statement)
        log.info("Database schema verified.")
    def health(self)->bool:
        with self.cursor() as cur: cur.execute("SELECT 1 AS ok"); return cur.fetchone()["ok"]==1
