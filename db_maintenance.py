"""Safe database maintenance and retention helpers."""
from datetime import datetime,timezone
import logging

logger=logging.getLogger("discord_bot.database")

MAINTENANCE_DDL="""
CREATE TABLE IF NOT EXISTS bot_maintenance_runs(
 id BIGSERIAL PRIMARY KEY,task TEXT NOT NULL,started_at TIMESTAMPTZ NOT NULL,
 finished_at TIMESTAMPTZ,deleted_rows BIGINT NOT NULL DEFAULT 0,
 status TEXT NOT NULL,detail TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS bot_maintenance_started ON bot_maintenance_runs(started_at DESC);
"""

def ensure_maintenance_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(MAINTENANCE_DDL)

def record_run(db_cursor,task,status,deleted_rows=0,detail=""):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO bot_maintenance_runs(task,started_at,finished_at,deleted_rows,status,detail) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(task,datetime.now(timezone.utc),datetime.now(timezone.utc),int(deleted_rows),status,str(detail)[:500]))
        return cur.fetchone()[0]

def cleanup_old_reminders(db_cursor,days=90,dry_run=True):
    days=max(1,min(3650,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT COUNT(*) FROM mt_reminders WHERE sent=TRUE AND due_at<NOW()-(%s * INTERVAL '1 day')",(days,))
        count=cur.fetchone()[0]
        if not dry_run:
            cur.execute("DELETE FROM mt_reminders WHERE sent=TRUE AND due_at<NOW()-(%s * INTERVAL '1 day')",(days,))
            count=cur.rowcount
    return int(count)

def cleanup_old_suggestions(db_cursor,days=365,dry_run=True):
    days=max(30,min(3650,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT COUNT(*) FROM ce_suggestions WHERE status IN ('accepted','rejected') AND created_at<NOW()-(%s * INTERVAL '1 day')",(days,))
        count=cur.fetchone()[0]
        if not dry_run:
            cur.execute("DELETE FROM ce_suggestions WHERE status IN ('accepted','rejected') AND created_at<NOW()-(%s * INTERVAL '1 day')",(days,))
            count=cur.rowcount
    return int(count)

def cleanup_expired_sessions(db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("DELETE FROM gc_sessions WHERE expires_at<NOW()")
        return cur.rowcount

def vacuum_analyze_recommended_tables(db_cursor):
    # VACUUM cannot run inside the transactional db_cursor context. Return
    # maintenance guidance rather than issuing an unsafe command here.
    return ["hub_wallets","hub_inventory","ce_votes","ce_suggestions","mt_reminders","gc_scores"]

def get_maintenance_history(db_cursor,limit=20):
    limit=max(1,min(100,int(limit)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT id,task,started_at,finished_at,deleted_rows,status,detail FROM bot_maintenance_runs ORDER BY id DESC LIMIT %s",(limit,))
        return cur.fetchall()

def run_retention_cleanup(db_cursor,dry_run=True):
    ensure_maintenance_schema(db_cursor)
    results={}
    jobs=(("reminders",cleanup_old_reminders),("suggestions",cleanup_old_suggestions),("game_sessions",cleanup_expired_sessions))
    for name,job in jobs:
        started=datetime.now(timezone.utc)
        try:
            deleted=job(db_cursor,dry_run=dry_run) if name!="game_sessions" else (0 if dry_run else job(db_cursor))
            status="preview" if dry_run else "completed"
            record_run(db_cursor,name,status,deleted,"dry-run" if dry_run else "retention policy")
            results[name]={"deleted":deleted,"status":status}
        except Exception as exc:
            logger.exception("Retention task failed: %s",name)
            record_run(db_cursor,name,"failed",0,type(exc).__name__)
            results[name]={"deleted":0,"status":"failed","error":type(exc).__name__}
    return results

def format_maintenance_report(results):
    lines=[]
    for name,result in results.items():
        lines.append(f"{name}: {result.get('status')} · {result.get('deleted',0)} kayıt")
    return "\n".join(lines) or "Bakım görevi yok."

def register_maintenance(client,db_cursor,interval_hours=24):
    import asyncio
    ensure_maintenance_schema(db_cursor)
    @client.listen("on_ready")
    async def _start_maintenance():
        if getattr(client,"_maintenance_started",False): return
        client._maintenance_started=True
        async def loop():
            await client.wait_until_ready()
            while not client.is_closed():
                try:
                    await asyncio.to_thread(run_retention_cleanup,db_cursor,False)
                    await asyncio.sleep(max(1,int(interval_hours))*3600)
                except asyncio.CancelledError: raise
                except Exception:
                    logger.exception("Database maintenance loop failed")
                    await asyncio.sleep(3600)
        client.loop.create_task(loop())
    return True
