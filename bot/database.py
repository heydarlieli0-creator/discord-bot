import logging
from contextlib import contextmanager
import psycopg2
from psycopg2.extras import RealDictCursor
from .config import settings

log = logging.getLogger(__name__)
SCHEMA = '''
CREATE TABLE IF NOT EXISTS swenax_levels (
 guild_id BIGINT NOT NULL, user_id BIGINT NOT NULL,
 xp BIGINT NOT NULL DEFAULT 0, level INTEGER NOT NULL DEFAULT 1,
 messages BIGINT NOT NULL DEFAULT 0, last_xp_at DOUBLE PRECISION NOT NULL DEFAULT 0,
 PRIMARY KEY(guild_id,user_id));
CREATE INDEX IF NOT EXISTS swenax_levels_rank ON swenax_levels(guild_id,level DESC,xp DESC);
'''

def available(): return bool(settings.database_url)

@contextmanager
def connection():
    if not available(): raise RuntimeError('DATABASE_URL ortam değişkeni ayarlanmamış.')
    conn = psycopg2.connect(settings.database_url, connect_timeout=8)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally: conn.close()

def initialize():
    if not available():
        log.warning('DATABASE_URL yok; veritabanı özellikleri devre dışı.')
        return
    with connection() as conn:
        with conn.cursor() as cur: cur.execute(SCHEMA)
    log.info('Veritabanı şeması hazır.')

def add_message_xp(guild_id,user_id,xp):
    with connection() as conn, conn.cursor() as cur:
        cur.execute('''INSERT INTO swenax_levels(guild_id,user_id,xp,messages,last_xp_at) VALUES(%s,%s,%s,1,EXTRACT(EPOCH FROM NOW())) ON CONFLICT(guild_id,user_id) DO UPDATE SET xp=swenax_levels.xp+EXCLUDED.xp,messages=swenax_levels.messages+1,last_xp_at=EXCLUDED.last_xp_at''',(guild_id,user_id,xp))
        cur.execute('''UPDATE swenax_levels SET level=1+FLOOR((SQRT(1+8*GREATEST(xp,0)/300.0)-1)/2)::int WHERE guild_id=%s AND user_id=%s''',(guild_id,user_id))

def leaderboard(guild_id,limit=10):
    with connection() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute('SELECT user_id,xp,level,messages FROM swenax_levels WHERE guild_id=%s ORDER BY level DESC,xp DESC LIMIT %s',(guild_id,max(1,min(25,limit))))
        return cur.fetchall()

def member_stats(guild_id,user_id):
    with connection() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute('SELECT user_id,xp,level,messages FROM swenax_levels WHERE guild_id=%s AND user_id=%s',(guild_id,user_id))
        return cur.fetchone()
