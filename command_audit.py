"""Application command usage audit with privacy-conscious fields."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ca_command_usage(id BIGSERIAL PRIMARY KEY,guild_id BIGINT,user_id BIGINT NOT NULL,command_name TEXT NOT NULL,success BOOLEAN NOT NULL DEFAULT TRUE,executed_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS ca_command_time ON ca_command_usage(guild_id,executed_at DESC);
CREATE INDEX IF NOT EXISTS ca_command_name ON ca_command_usage(guild_id,command_name);
"""
def register_command_audit(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @client.listen("on_app_command_completion")
    async def _command_complete(interaction,command):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO ca_command_usage(guild_id,user_id,command_name,success) VALUES(%s,%s,%s,TRUE)",(interaction.guild_id,interaction.user.id,command.qualified_name[:100]))
    @client.listen("on_app_command_error")
    async def _command_error(interaction,error):
        command=getattr(interaction,"command",None)
        name=getattr(command,"qualified_name","unknown")
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO ca_command_usage(guild_id,user_id,command_name,success) VALUES(%s,%s,%s,FALSE)",(interaction.guild_id,interaction.user.id,str(name)[:100]))
    return True
def command_usage_summary(db_cursor,guild_id,days=7):
    days=max(1,min(365,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT COUNT(*),COUNT(DISTINCT user_id),COUNT(*) FILTER(WHERE success=FALSE) FROM ca_command_usage WHERE guild_id=%s AND executed_at>=NOW()-(%s * INTERVAL '1 day')",(guild_id,days))
        totals=cur.fetchone()
        cur.execute("SELECT command_name,COUNT(*) FROM ca_command_usage WHERE guild_id=%s AND executed_at>=NOW()-(%s * INTERVAL '1 day') GROUP BY command_name ORDER BY COUNT(*) DESC LIMIT 15",(guild_id,days))
        commands=cur.fetchall()
    return {"total":totals[0],"unique_users":totals[1],"errors":totals[2],"commands":commands}
def command_usage_by_user(db_cursor,guild_id,limit=10):
    with db_cursor() as (_,cur):
        cur.execute("SELECT user_id,COUNT(*) FROM ca_command_usage WHERE guild_id=%s AND executed_at>=NOW()-INTERVAL '7 days' GROUP BY user_id ORDER BY COUNT(*) DESC LIMIT %s",(guild_id,max(1,min(25,int(limit)))))
        return cur.fetchall()
