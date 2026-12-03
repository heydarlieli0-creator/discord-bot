"""Interest clubs with membership lists and leaderboards."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS cc_clubs(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,name TEXT NOT NULL,description TEXT NOT NULL,owner_id BIGINT NOT NULL,active BOOLEAN NOT NULL DEFAULT TRUE,created_at TIMESTAMPTZ DEFAULT NOW(),UNIQUE(guild_id,name));
CREATE TABLE IF NOT EXISTS cc_members(club_id BIGINT NOT NULL REFERENCES cc_clubs(id) ON DELETE CASCADE,user_id BIGINT NOT NULL,joined_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(club_id,user_id));
"""
def ensure_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
def register_community_clubs(tree,client,db_cursor):
    ensure_schema(db_cursor)
    group=tree.get_command("itibar")
    if group is None: raise RuntimeError("itibar grubu bulunamadı")
    @group.command(name="kulup_olustur",description="Bir ilgi alanı kulübü oluştur.")
    async def create(interaction:discord.Interaction,ad:str,aciklama:str):
        name=ad.strip()[:60]
        if len(name)<3: return await interaction.response.send_message("Kulüp adı en az 3 karakter olmalı.",ephemeral=True)
        try:
            with db_cursor() as (_,cur):
                cur.execute("INSERT INTO cc_clubs(guild_id,name,description,owner_id) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,name,aciklama[:500],interaction.user.id))
                club_id=cur.fetchone()[0]
                cur.execute("INSERT INTO cc_members(club_id,user_id) VALUES(%s,%s)",(club_id,interaction.user.id))
        except Exception:
            return await interaction.response.send_message("Bu isimde bir kulüp zaten var veya kayıt oluşturulamadı.",ephemeral=True)
        await interaction.response.send_message(f"🎉 **{name}** kulübü oluşturuldu. ID: #{club_id}")
    @group.command(name="kulup_liste",description="Sunucudaki aktif kulüpleri göster.")
    async def list_clubs(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT c.id,c.name,c.description,c.owner_id,COUNT(m.user_id) FROM cc_clubs c LEFT JOIN cc_members m ON m.club_id=c.id WHERE c.guild_id=%s AND c.active=TRUE GROUP BY c.id ORDER BY COUNT(m.user_id) DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz kulüp yok.",ephemeral=True)
        embed=discord.Embed(title="👥 Topluluk kulüpleri",color=discord.Color.blurple())
        for cid,name,description,owner,count in rows:
            embed.add_field(name=f"#{cid} {name} · {count} üye",value=f"{description}\nKurucu: <@{owner}>",inline=False)
        await interaction.response.send_message(embed=embed)
    @group.command(name="kulup_katil",description="Bir kulübe katıl.")
    async def join(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO cc_members(club_id,user_id) SELECT id,%s FROM cc_clubs WHERE id=%s AND guild_id=%s AND active=TRUE ON CONFLICT DO NOTHING RETURNING club_id",(interaction.user.id,kulup_id,interaction.guild_id))
            row=cur.fetchone()
        await interaction.response.send_message("Kulübe katıldın." if row else "Kulüp bulunamadı veya zaten üyesin.",ephemeral=True)
    @group.command(name="kulup_ayril",description="Üyesi olduğun bir kulüpten ayrıl.")
    async def leave(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM cc_members WHERE club_id=%s AND user_id=%s AND EXISTS(SELECT 1 FROM cc_clubs WHERE id=%s AND guild_id=%s AND owner_id<>%s) RETURNING club_id",(kulup_id,interaction.user.id,kulup_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Kulüpten ayrıldın." if row else "Kulüp bulunamadı veya kurucu kulüpten ayrılamaz.",ephemeral=True)
    @group.command(name="kulup_uyeleri",description="Bir kulübün üyelerini listeler.")
    async def members(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT c.name,m.user_id FROM cc_clubs c JOIN cc_members m ON m.club_id=c.id WHERE c.id=%s AND c.guild_id=%s ORDER BY m.joined_at LIMIT 50",(kulup_id,interaction.guild_id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Kulüp veya üye bulunamadı.",ephemeral=True)
        await interaction.response.send_message(f"**{rows[0][0]} üyeleri**\n"+"\n".join(f"• <@{uid}>" for _,uid in rows),ephemeral=True)
    return True
