"""Configurable welcome and farewell announcements."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ws_config(guild_id BIGINT PRIMARY KEY,welcome_channel_id BIGINT,farewell_channel_id BIGINT,welcome_enabled BOOLEAN NOT NULL DEFAULT FALSE,farewell_enabled BOOLEAN NOT NULL DEFAULT FALSE,welcome_text TEXT NOT NULL DEFAULT 'Hoş geldin {user}!',farewell_text TEXT NOT NULL DEFAULT 'Görüşürüz {user}.');
CREATE TABLE IF NOT EXISTS ws_join_history(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(guild_id,user_id));
"""
def register_welcome_system(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @client.listen("on_member_join")
    async def _welcome_member(member):
        with db_cursor() as (_,cur):
            cur.execute("SELECT welcome_channel_id,welcome_enabled,welcome_text FROM ws_config WHERE guild_id=%s",(member.guild.id,))
            config=cur.fetchone()
            cur.execute("INSERT INTO ws_join_history(guild_id,user_id) VALUES(%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET joined_at=NOW()",(member.guild.id,member.id))
        if not config or not config[1] or not config[0]: return
        channel=client.get_channel(config[0])
        if channel is None: return
        message=(config[2] or "Hoş geldin {user}!").replace("{user}",member.mention).replace("{server}",member.guild.name[:100]).replace("{count}",str(member.guild.member_count or 0))
        embed=discord.Embed(description=message[:1800],color=discord.Color.green())
        embed.set_thumbnail(url=member.display_avatar.url)
        try: await channel.send(embed=embed,allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
        except (discord.Forbidden,discord.HTTPException): pass
    @client.listen("on_member_remove")
    async def _farewell_member(member):
        with db_cursor() as (_,cur):
            cur.execute("SELECT farewell_channel_id,farewell_enabled,farewell_text FROM ws_config WHERE guild_id=%s",(member.guild.id,))
            config=cur.fetchone()
        if not config or not config[1] or not config[0]: return
        channel=client.get_channel(config[0])
        if channel is None: return
        message=(config[2] or "Görüşürüz {user}.").replace("{user}",member.display_name[:80]).replace("{server}",member.guild.name[:100]).replace("{count}",str(member.guild.member_count or 0))
        try: await channel.send(message,allowed_mentions=discord.AllowedMentions.none())
        except (discord.Forbidden,discord.HTTPException): pass
    return True
def set_welcome_config(db_cursor,guild_id,channel_id,enabled,message=None):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO ws_config(guild_id,welcome_channel_id,welcome_enabled,welcome_text) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id) DO UPDATE SET welcome_channel_id=EXCLUDED.welcome_channel_id,welcome_enabled=EXCLUDED.welcome_enabled,welcome_text=EXCLUDED.welcome_text",(guild_id,channel_id,bool(enabled),(message or "Hoş geldin {user}!")[:1800]))
def set_farewell_config(db_cursor,guild_id,channel_id,enabled,message=None):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO ws_config(guild_id,farewell_channel_id,farewell_enabled,farewell_text) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id) DO UPDATE SET farewell_channel_id=EXCLUDED.farewell_channel_id,farewell_enabled=EXCLUDED.farewell_enabled,farewell_text=EXCLUDED.farewell_text",(guild_id,channel_id,bool(enabled),(message or "Görüşürüz {user}.")[:1800]))
def get_welcome_config(db_cursor,guild_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT welcome_channel_id,farewell_channel_id,welcome_enabled,farewell_enabled,welcome_text,farewell_text FROM ws_config WHERE guild_id=%s",(guild_id,))
        return cur.fetchone()
