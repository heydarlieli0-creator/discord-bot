"""Daily birthday announcements using opt-in birthday records."""
import asyncio
from datetime import datetime,timezone
import discord
DDL="""
CREATE TABLE IF NOT EXISTS gba_config(guild_id BIGINT PRIMARY KEY,channel_id BIGINT NOT NULL,enabled BOOLEAN NOT NULL DEFAULT TRUE);
CREATE TABLE IF NOT EXISTS gba_sent(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,year INTEGER NOT NULL,sent_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,user_id,year));
"""
def register_birthday_announcer(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @client.listen("on_ready")
    async def _birthday_worker_start():
        if getattr(client,"_birthday_worker_started",False): return
        client._birthday_worker_started=True
        async def worker():
            await client.wait_until_ready()
            last_run=None
            while not client.is_closed():
                now=datetime.now(timezone.utc)
                if now.hour==9 and (last_run is None or last_run.date()!=now.date()):
                    last_run=now
                    try:
                        with db_cursor() as (_,cur):
                            cur.execute("SELECT b.guild_id,b.user_id,c.channel_id,b.year FROM ce_birthdays b JOIN gba_config c ON c.guild_id=b.guild_id AND c.enabled=TRUE LEFT JOIN gba_sent s ON s.guild_id=b.guild_id AND s.user_id=b.user_id AND s.year=%s WHERE b.month=%s AND b.day=%s AND s.user_id IS NULL",(now.year,now.month,now.day))
                            rows=cur.fetchall()
                            for guild_id,user_id,channel_id,year in rows:
                                cur.execute("INSERT INTO gba_sent(guild_id,user_id,year) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",(guild_id,user_id,year))
                        for guild_id,user_id,channel_id,year in rows:
                            channel=client.get_channel(channel_id)
                            if channel:
                                try: await channel.send(f"🎂 <@{user_id}> doğum günün kutlu olsun!",allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
                                except (discord.Forbidden,discord.HTTPException): pass
                    except Exception as exc:
                        print(f"[birthday] announcement error: {type(exc).__name__}")
                await asyncio.sleep(60)
        client.loop.create_task(worker())
    return True
