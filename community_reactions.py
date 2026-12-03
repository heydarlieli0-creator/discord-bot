"""Starboard and appreciation reactions with per-guild configuration."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS cr_starboard_config(guild_id BIGINT PRIMARY KEY,channel_id BIGINT NOT NULL,emoji TEXT NOT NULL DEFAULT '⭐',threshold INTEGER NOT NULL DEFAULT 3);
CREATE TABLE IF NOT EXISTS cr_starboard_posts(guild_id BIGINT NOT NULL,source_message_id BIGINT NOT NULL,starboard_message_id BIGINT NOT NULL,stars INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(guild_id,source_message_id));
CREATE TABLE IF NOT EXISTS cr_thanks(guild_id BIGINT NOT NULL,message_id BIGINT NOT NULL,user_id BIGINT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,message_id,user_id));
"""
def register_community_reactions(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @client.listen("on_raw_reaction_add")
    async def _starboard_add(payload):
        if not payload.guild_id or payload.member and payload.member.bot: return
        guild=client.get_guild(payload.guild_id)
        if guild is None: return
        with db_cursor() as (_,cur):
            cur.execute("SELECT channel_id,emoji,threshold FROM cr_starboard_config WHERE guild_id=%s",(payload.guild_id,))
            config=cur.fetchone()
        if not config: return
        channel_id,emoji,threshold=config
        if str(payload.emoji)!=emoji: return
        source_channel=client.get_channel(payload.channel_id)
        target=client.get_channel(channel_id)
        if source_channel is None or target is None: return
        try: message=await source_channel.fetch_message(payload.message_id)
        except (discord.NotFound,discord.Forbidden,discord.HTTPException): return
        if message.author.bot: return
        reaction=discord.utils.get(message.reactions,emoji=payload.emoji)
        count=reaction.count if reaction else 0
        if count<threshold: return
        with db_cursor() as (_,cur):
            cur.execute("SELECT starboard_message_id FROM cr_starboard_posts WHERE guild_id=%s AND source_message_id=%s",(payload.guild_id,message.id))
            old=cur.fetchone()
        embed=discord.Embed(description=message.content[:3500] or "Metin içermeyen mesaj",color=discord.Color.gold(),timestamp=message.created_at)
        embed.set_author(name=message.author.display_name,icon_url=message.author.display_avatar.url)
        embed.add_field(name="Kaynak",value=f"[Mesaja git]({message.jump_url})")
        embed.set_footer(text=f"{emoji} {count} tepki")
        if message.attachments:
            first=message.attachments[0]
            if first.content_type and first.content_type.startswith("image/"): embed.set_image(url=first.url)
        try:
            if old:
                posted=await target.fetch_message(old[0])
                await posted.edit(embed=embed)
            else:
                posted=await target.send(embed=embed,allowed_mentions=discord.AllowedMentions.none())
                with db_cursor() as (_,cur):
                    cur.execute("INSERT INTO cr_starboard_posts(guild_id,source_message_id,starboard_message_id,stars) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id,source_message_id) DO UPDATE SET starboard_message_id=EXCLUDED.starboard_message_id,stars=EXCLUDED.stars",(payload.guild_id,message.id,posted.id,count))
        except discord.HTTPException: return
    @client.listen("on_message")
    async def _thanks_listener(message):
        if not message.guild or message.author.bot: return
        if message.content.strip().lower() not in {"teşekkürler","tesekkurler","thanks","sağ ol","sagol"}: return
        if message.reference is None: return
        try: source=await message.channel.fetch_message(message.reference.message_id)
        except (discord.NotFound,discord.HTTPException): return
        if source.author.bot or source.author.id==message.author.id: return
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO cr_thanks(guild_id,message_id,user_id) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",(message.guild.id,source.id,message.author.id))
    return True
