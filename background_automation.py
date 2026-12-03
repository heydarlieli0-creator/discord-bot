"""Background delivery service for scheduled reminders and calendar events."""
from __future__ import annotations
import asyncio
from datetime import datetime, timezone
import discord

DDL="""
CREATE TABLE IF NOT EXISTS ba_delivery_log(id BIGSERIAL PRIMARY KEY,kind TEXT NOT NULL,object_id BIGINT NOT NULL,delivered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),UNIQUE(kind,object_id));
CREATE INDEX IF NOT EXISTS ba_pending_reminders ON mt_reminders(due_at) WHERE sent=FALSE;
CREATE INDEX IF NOT EXISTS ba_pending_events ON ce_events(starts_at);
"""
def register_background_automation(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    async def deliver_due():
        await client.wait_until_ready()
        while not client.is_closed():
            try:
                with db_cursor() as (_,cur):
                    cur.execute("SELECT id,guild_id,user_id,channel_id,body FROM mt_reminders WHERE sent=FALSE AND due_at<=NOW() ORDER BY due_at LIMIT 30 FOR UPDATE SKIP LOCKED")
                    reminders=cur.fetchall()
                    for row in reminders:
                        cur.execute("UPDATE mt_reminders SET sent=TRUE WHERE id=%s",(row[0],))
                        cur.execute("INSERT INTO ba_delivery_log(kind,object_id) VALUES('reminder',%s) ON CONFLICT DO NOTHING",(row[0],))
                for rid,gid,uid,cid,body in reminders:
                    channel=client.get_channel(cid)
                    if channel:
                        try: await channel.send(f"⏰ <@{uid}> hatırlatıcın: {body}",allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
                        except (discord.Forbidden,discord.HTTPException): pass
                await asyncio.sleep(20)
            except asyncio.CancelledError: raise
            except Exception as exc:
                print(f"[automation] reminder delivery error: {exc}")
                await asyncio.sleep(30)
    async def announce_upcoming():
        await client.wait_until_ready()
        while not client.is_closed():
            try:
                with db_cursor() as (_,cur):
                    cur.execute("SELECT e.id,e.guild_id,e.channel_id,e.title,e.details,e.starts_at FROM ce_events e LEFT JOIN ba_delivery_log d ON d.kind='event' AND d.object_id=e.id WHERE d.id IS NULL AND e.starts_at<=NOW()+INTERVAL '15 minutes' AND e.starts_at>NOW()-INTERVAL '5 minutes' ORDER BY e.starts_at LIMIT 20 FOR UPDATE OF e SKIP LOCKED")
                    rows=cur.fetchall()
                    for row in rows:
                        cur.execute("INSERT INTO ba_delivery_log(kind,object_id) VALUES('event',%s) ON CONFLICT DO NOTHING",(row[0],))
                for eid,gid,cid,title,details,starts in rows:
                    channel=client.get_channel(cid)
                    if channel:
                        embed=discord.Embed(title="📅 Etkinlik başlıyor",description=f"**{title}**\n{details or ''}",color=discord.Color.green())
                        embed.add_field(name="Başlangıç",value=discord.utils.format_dt(starts,style="R"))
                        try: await channel.send(embed=embed)
                        except (discord.Forbidden,discord.HTTPException): pass
                await asyncio.sleep(60)
            except asyncio.CancelledError: raise
            except Exception as exc:
                print(f"[automation] event delivery error: {exc}")
                await asyncio.sleep(60)
    @client.listen("on_ready")
    async def start_automation():
        if not getattr(client,"_background_automation_started",False):
            client._background_automation_started=True
            client.loop.create_task(deliver_due())
            client.loop.create_task(announce_upcoming())
    return True
