"""Member kudos and community reputation ledger."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS rep_points(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,points BIGINT NOT NULL DEFAULT 0,received BIGINT NOT NULL DEFAULT 0,given BIGINT NOT NULL DEFAULT 0,PRIMARY KEY(guild_id,user_id));
CREATE TABLE IF NOT EXISTS rep_gifts(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,sender_id BIGINT NOT NULL,receiver_id BIGINT NOT NULL,amount INTEGER NOT NULL,message TEXT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE TABLE IF NOT EXISTS rep_daily(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,day DATE NOT NULL,PRIMARY KEY(guild_id,user_id,day));
CREATE INDEX IF NOT EXISTS rep_rank_idx ON rep_points(guild_id,points DESC);
"""
def register_community_reputation(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="itibar",description="Üyelere teşekkür ve topluluk itibarı")
    @group.command(name="ver",description="Bir üyeye teşekkür puanı ver.")
    async def give(interaction:discord.Interaction,uye:discord.Member,mesaj:str="Teşekkürler!"):
        if uye.bot or uye.id==interaction.user.id: return await interaction.response.send_message("Kendine veya botlara puan veremezsin.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO rep_daily(guild_id,user_id,day) VALUES(%s,%s,CURRENT_DATE) ON CONFLICT DO NOTHING RETURNING user_id",(interaction.guild_id,interaction.user.id))
            if not cur.fetchone(): return await interaction.response.send_message("Günde yalnızca bir teşekkür puanı verebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO rep_points(guild_id,user_id,points,received) VALUES(%s,%s,1,1) ON CONFLICT(guild_id,user_id) DO UPDATE SET points=rep_points.points+1,received=rep_points.received+1",(interaction.guild_id,uye.id))
            cur.execute("INSERT INTO rep_points(guild_id,user_id,given) VALUES(%s,%s,1) ON CONFLICT(guild_id,user_id) DO UPDATE SET given=rep_points.given+1",(interaction.guild_id,interaction.user.id))
            cur.execute("INSERT INTO rep_gifts(guild_id,sender_id,receiver_id,amount,message) VALUES(%s,%s,%s,1,%s)",(interaction.guild_id,interaction.user.id,uye.id,mesaj[:250]))
        await interaction.response.send_message(f"🌟 {uye.mention} için teşekkür puanı bıraktın: {mesaj[:250]}")
    @group.command(name="profil",description="Bir üyenin itibar bilgilerini göster.")
    async def profile(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT points,received,given FROM rep_points WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,target.id))
            row=cur.fetchone()
        points,received,given=row if row else (0,0,0)
        embed=discord.Embed(title=f"🌟 {target.display_name} itibarı",color=discord.Color.gold())
        embed.add_field(name="Toplam puan",value=str(points))
        embed.add_field(name="Alınan teşekkür",value=str(received))
        embed.add_field(name="Verilen teşekkür",value=str(given))
        embed.set_thumbnail(url=target.display_avatar.url)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="siralama",description="En yüksek itibara sahip üyeleri göster.")
    async def ranking(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,points FROM rep_points WHERE guild_id=%s ORDER BY points DESC LIMIT 10",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz itibar puanı yok.",ephemeral=True)
        lines=[]
        for pos,(uid,points) in enumerate(rows,1):
            member=interaction.guild.get_member(uid)
            lines.append(f"{pos}. {member.display_name if member else uid} — {points} puan")
        await interaction.response.send_message("🏆 **İtibar sıralaması**\n"+"\n".join(lines))
    @group.command(name="gecmis",description="Aldığın son teşekkürleri görüntüle.")
    async def history(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT sender_id,message,created_at FROM rep_gifts WHERE guild_id=%s AND receiver_id=%s ORDER BY id DESC LIMIT 10",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz teşekkür almadın.",ephemeral=True)
        lines=[f"• <@{uid}> — {msg} ({when:%d.%m})" for uid,msg,when in rows]
        await interaction.response.send_message("💬 **Teşekkür geçmişin**\n"+"\n".join(lines),ephemeral=True)
    tree.add_command(group)
    return True
