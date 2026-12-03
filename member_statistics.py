"""Reusable aggregate queries for member activity."""
def message_totals(db_cursor,guild_id,user_id,days=30):
    days=max(1,min(3650,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT COALESCE(SUM(message_count),0),COUNT(*) FILTER(WHERE message_count>0),COALESCE(MAX(message_count),0) FROM si_message_daily WHERE guild_id=%s AND user_id=%s AND day>=CURRENT_DATE-(%s * INTERVAL '1 day')",(guild_id,user_id,days))
        return cur.fetchone()
def voice_totals(db_cursor,guild_id,user_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT total_seconds,sessions,last_seen FROM vr_totals WHERE guild_id=%s AND user_id=%s",(guild_id,user_id))
        return cur.fetchone() or (0,0,None)
def activity_rank(db_cursor,guild_id,user_id,days=30):
    days=max(1,min(3650,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("WITH ranked AS (SELECT user_id,SUM(message_count) AS total,RANK() OVER(ORDER BY SUM(message_count) DESC) AS position FROM si_message_daily WHERE guild_id=%s AND day>=CURRENT_DATE-(%s * INTERVAL '1 day') GROUP BY user_id) SELECT position,total FROM ranked WHERE user_id=%s",(guild_id,days,user_id))
        return cur.fetchone()
def daily_activity(db_cursor,guild_id,user_id,days=7):
    days=max(1,min(90,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT day,message_count FROM si_message_daily WHERE guild_id=%s AND user_id=%s AND day>=CURRENT_DATE-(%s * INTERVAL '1 day') ORDER BY day",(guild_id,user_id,days))
        return cur.fetchall()
def top_message_members(db_cursor,guild_id,days=7,limit=10):
    days=max(1,min(365,int(days))); limit=max(1,min(25,int(limit)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT user_id,SUM(message_count) AS total FROM si_message_daily WHERE guild_id=%s AND day>=CURRENT_DATE-(%s * INTERVAL '1 day') GROUP BY user_id ORDER BY total DESC LIMIT %s",(guild_id,days,limit))
        return cur.fetchall()
def top_voice_members(db_cursor,guild_id,limit=10):
    limit=max(1,min(25,int(limit)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT user_id,total_seconds,sessions FROM vr_totals WHERE guild_id=%s ORDER BY total_seconds DESC LIMIT %s",(guild_id,limit))
        return cur.fetchall()
def activity_summary(db_cursor,guild_id,days=7):
    days=max(1,min(365,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT COALESCE(SUM(message_count),0),COUNT(DISTINCT user_id),COUNT(DISTINCT day) FROM si_message_daily WHERE guild_id=%s AND day>=CURRENT_DATE-(%s * INTERVAL '1 day')",(guild_id,days))
        messages,users,active_days=cur.fetchone()
        cur.execute("SELECT COALESCE(SUM(total_seconds),0),COUNT(*) FROM vr_totals WHERE guild_id=%s",(guild_id,))
        voice_seconds,voice_users=cur.fetchone()
    return {"messages":messages,"active_users":users,"active_days":active_days,"voice_seconds":voice_seconds,"voice_users":voice_users}
def activity_summary_embed(guild,summary):
    import discord
    embed=discord.Embed(title=f"{guild.name} aktivite özeti",color=discord.Color.blurple())
    for key,value in summary.items():
        embed.add_field(name=key.replace("_"," ").title(),value=f"{value:,}".replace(",","."),inline=True)
    return embed
