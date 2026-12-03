"""Automatic milestone announcements for levels and community tenure."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS mm_milestones(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,milestone_key TEXT NOT NULL,announced_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,user_id,milestone_key));
CREATE TABLE IF NOT EXISTS mm_config(guild_id BIGINT PRIMARY KEY,channel_id BIGINT,enabled BOOLEAN NOT NULL DEFAULT TRUE);
"""
MILESTONES=(7,30,100,365)
def register_member_milestones(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @client.listen("on_member_join")
    async def _check_join_milestone(member):
        days=max(0,(discord.utils.utcnow()-member.created_at).days)
        if days<365: return
        key="account_365"
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mm_milestones(guild_id,user_id,milestone_key) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING user_id",(member.guild.id,member.id,key))
            created=cur.fetchone()
            cur.execute("SELECT channel_id,enabled FROM mm_config WHERE guild_id=%s",(member.guild.id,))
            config=cur.fetchone()
        if not created or not config or not config[1] or not config[0]: return
        channel=client.get_channel(config[0])
        if channel:
            try: await channel.send(f"🎉 {member.mention} hesabı bir yaşını doldurdu!",allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
            except (discord.Forbidden,discord.HTTPException): pass
    return True
def record_milestone(db_cursor,guild_id,user_id,key):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO mm_milestones(guild_id,user_id,milestone_key) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING user_id",(guild_id,user_id,str(key)[:60]))
        return cur.fetchone() is not None
def get_milestones(db_cursor,guild_id,user_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT milestone_key,announced_at FROM mm_milestones WHERE guild_id=%s AND user_id=%s ORDER BY announced_at",(guild_id,user_id))
        return cur.fetchall()
