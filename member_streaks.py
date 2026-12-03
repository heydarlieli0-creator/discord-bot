"""Daily participation streak tracking."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ms_streaks(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,current_streak INTEGER NOT NULL DEFAULT 0,best_streak INTEGER NOT NULL DEFAULT 0,last_day DATE,active_days BIGINT NOT NULL DEFAULT 0,PRIMARY KEY(guild_id,user_id));
CREATE INDEX IF NOT EXISTS ms_streak_rank ON ms_streaks(guild_id,current_streak DESC);
"""
def register_member_streaks(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @client.listen("on_message")
    async def _streak_message(message):
        if not message.guild or message.author.bot: return
        with db_cursor() as (_,cur):
            cur.execute("""
            INSERT INTO ms_streaks(guild_id,user_id,current_streak,best_streak,last_day,active_days)
            VALUES(%s,%s,1,1,CURRENT_DATE,1)
            ON CONFLICT(guild_id,user_id) DO UPDATE SET
              current_streak=CASE
                WHEN ms_streaks.last_day=CURRENT_DATE THEN ms_streaks.current_streak
                WHEN ms_streaks.last_day=CURRENT_DATE-1 THEN ms_streaks.current_streak+1
                ELSE 1 END,
              best_streak=GREATEST(ms_streaks.best_streak,CASE
                WHEN ms_streaks.last_day=CURRENT_DATE THEN ms_streaks.current_streak
                WHEN ms_streaks.last_day=CURRENT_DATE-1 THEN ms_streaks.current_streak+1
                ELSE 1 END),
              active_days=CASE WHEN ms_streaks.last_day=CURRENT_DATE THEN ms_streaks.active_days ELSE ms_streaks.active_days+1 END,
              last_day=CURRENT_DATE
            """,(message.guild.id,message.author.id))
    return True
def get_streak(db_cursor,guild_id,user_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT current_streak,best_streak,active_days,last_day FROM ms_streaks WHERE guild_id=%s AND user_id=%s",(guild_id,user_id))
        return cur.fetchone()
def get_streak_leaderboard(db_cursor,guild_id,limit=10):
    limit=max(1,min(25,int(limit)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT user_id,current_streak,best_streak,active_days FROM ms_streaks WHERE guild_id=%s ORDER BY current_streak DESC,best_streak DESC LIMIT %s",(guild_id,limit))
        return cur.fetchall()
