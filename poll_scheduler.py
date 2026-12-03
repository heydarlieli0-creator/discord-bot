"""Automatic poll closing and final result publishing."""
import asyncio
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ps_close_log(poll_id BIGINT PRIMARY KEY,closed_at TIMESTAMPTZ DEFAULT NOW(),result_message_id BIGINT);
"""
def register_poll_scheduler(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @client.listen("on_ready")
    async def _start_poll_scheduler():
        if getattr(client,"_poll_scheduler_started",False): return
        client._poll_scheduler_started=True
        async def worker():
            await client.wait_until_ready()
            while not client.is_closed():
                try:
                    with db_cursor() as (_,cur):
                        cur.execute("SELECT p.id,p.guild_id,p.channel_id,p.message_id,p.question,p.options FROM ce_polls p LEFT JOIN ps_close_log l ON l.poll_id=p.id WHERE p.closed=FALSE AND p.closes_at IS NOT NULL AND p.closes_at<=NOW() AND l.poll_id IS NULL ORDER BY p.closes_at LIMIT 25 FOR UPDATE OF p SKIP LOCKED")
                        rows=cur.fetchall()
                        for row in rows:
                            cur.execute("UPDATE ce_polls SET closed=TRUE WHERE id=%s",(row[0],))
                            cur.execute("INSERT INTO ps_close_log(poll_id) VALUES(%s) ON CONFLICT DO NOTHING",(row[0],))
                    for pid,gid,cid,mid,question,options in rows:
                        channel=client.get_channel(cid)
                        if channel is None: continue
                        with db_cursor() as (_,cur):
                            cur.execute("SELECT option_index,COUNT(*) FROM ce_votes WHERE poll_id=%s GROUP BY option_index",(pid,))
                            counts=dict(cur.fetchall())
                        total=sum(counts.values())
                        lines=[f"{index+1}. {option}: {counts.get(index,0)} oy" for index,option in enumerate(options)]
                        embed=discord.Embed(title=f"📊 Anket sona erdi: {question}",description="\n".join(lines),color=discord.Color.gold())
                        embed.set_footer(text=f"Toplam {total} oy")
                        try:
                            message=await channel.send(embed=embed)
                            with db_cursor() as (_,cur): cur.execute("UPDATE ps_close_log SET result_message_id=%s WHERE poll_id=%s",(message.id,pid))
                        except (discord.Forbidden,discord.HTTPException): pass
                    await asyncio.sleep(30)
                except asyncio.CancelledError: raise
                except Exception as exc:
                    print(f"[poll scheduler] {type(exc).__name__}")
                    await asyncio.sleep(30)
        client.loop.create_task(worker())
    return True
