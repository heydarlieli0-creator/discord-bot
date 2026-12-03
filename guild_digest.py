"""Daily community digest data collection and optional channel delivery."""
import asyncio
from datetime import datetime,timezone
import discord
DDL="""
CREATE TABLE IF NOT EXISTS gd_config(guild_id BIGINT PRIMARY KEY,channel_id BIGINT NOT NULL,enabled BOOLEAN NOT NULL DEFAULT TRUE,hour_utc INTEGER NOT NULL DEFAULT 8);
CREATE TABLE IF NOT EXISTS gd_sent(guild_id BIGINT NOT NULL,day DATE NOT NULL,message_id BIGINT,PRIMARY KEY(guild_id,day));
"""
def register_guild_digest(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @client.listen("on_ready")
    async def _start_digest():
        if getattr(client,"_guild_digest_started",False): return
        client._guild_digest_started=True
        async def worker():
            await client.wait_until_ready()
            while not client.is_closed():
                now=datetime.now(timezone.utc)
                if now.minute==0:
                    with db_cursor() as (_,cur):
                        cur.execute("SELECT guild_id,channel_id FROM gd_config WHERE enabled=TRUE AND hour_utc=%s",(now.hour,))
                        configs=cur.fetchall()
                    for guild_id,channel_id in configs:
                        with db_cursor() as (_,cur):
                            cur.execute("INSERT INTO gd_sent(guild_id,day) VALUES(%s,CURRENT_DATE) ON CONFLICT DO NOTHING RETURNING guild_id",(guild_id,))
                            claim=cur.fetchone()
                        if not claim: continue
                        guild=client.get_guild(guild_id)
                        channel=client.get_channel(channel_id)
                        if not guild or not channel: continue
                        with db_cursor() as (_,cur):
                            cur.execute("SELECT COALESCE(SUM(message_count),0),COUNT(DISTINCT user_id) FROM si_message_daily WHERE guild_id=%s AND day=CURRENT_DATE-1",(guild_id,))
                            messages,active=cur.fetchone()
                            cur.execute("SELECT COUNT(*) FROM ce_events WHERE guild_id=%s AND starts_at>=NOW() AND starts_at<NOW()+INTERVAL '24 hours'",(guild_id,))
                            events=cur.fetchone()[0]
                        embed=discord.Embed(title=f"📰 {guild.name} günlük özeti",color=discord.Color.blurple())
                        embed.add_field(name="Dünkü mesaj",value=str(messages))
                        embed.add_field(name="Aktif üye",value=str(active))
                        embed.add_field(name="Yaklaşan etkinlik",value=str(events))
                        try:
                            sent=await channel.send(embed=embed)
                            with db_cursor() as (_,cur): cur.execute("UPDATE gd_sent SET message_id=%s WHERE guild_id=%s AND day=CURRENT_DATE",(sent.id,guild_id))
                        except (discord.Forbidden,discord.HTTPException): pass
                await asyncio.sleep(60)
        client.loop.create_task(worker())
    return True
def configure_digest(db_cursor,guild_id,channel_id,enabled=True,hour_utc=8):
    hour=max(0,min(23,int(hour_utc)))
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO gd_config(guild_id,channel_id,enabled,hour_utc) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id) DO UPDATE SET channel_id=EXCLUDED.channel_id,enabled=EXCLUDED.enabled,hour_utc=EXCLUDED.hour_utc",(guild_id,channel_id,bool(enabled),hour))
def get_digest_config(db_cursor,guild_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT channel_id,enabled,hour_utc FROM gd_config WHERE guild_id=%s",(guild_id,))
        return cur.fetchone()
