"""Member-level language, timezone and notification preferences."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS mp_preferences(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,locale TEXT NOT NULL DEFAULT 'tr',timezone TEXT NOT NULL DEFAULT 'UTC',notifications BOOLEAN NOT NULL DEFAULT TRUE,private_profile BOOLEAN NOT NULL DEFAULT FALSE,updated_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,user_id));
"""
def register_member_preferences(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("arsivim")
    if group is None: raise RuntimeError("arsivim grubu bulunamadı")
    @group.command(name="tercihlerim",description="Kişisel dil ve bildirim tercihlerini göster.")
    async def preferences(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT locale,timezone,notifications,private_profile FROM mp_preferences WHERE guild_id=%s AND user_id=%s",(interaction.guild_id or 0,interaction.user.id))
            row=cur.fetchone()
        locale,zone,notifications,private=row if row else ("tr","UTC",True,False)
        embed=discord.Embed(title="⚙️ Kişisel tercihler",color=discord.Color.blurple())
        embed.add_field(name="Dil",value=locale)
        embed.add_field(name="Saat dilimi",value=zone)
        embed.add_field(name="Bildirimler",value="Açık" if notifications else "Kapalı")
        embed.add_field(name="Profil",value="Gizli" if private else "Açık")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="dil",description="Kişisel yanıt dilini ayarla.")
    async def set_language(interaction:discord.Interaction,dil:str):
        if dil not in {"tr","az","en"}: return await interaction.response.send_message("Dil tr, az veya en olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mp_preferences(guild_id,user_id,locale) VALUES(%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET locale=EXCLUDED.locale,updated_at=NOW()",(interaction.guild_id or 0,interaction.user.id,dil))
        await interaction.response.send_message(f"Dil tercihin {dil} olarak kaydedildi.",ephemeral=True)
    @group.command(name="bildirim",description="Kişisel bildirimleri aç veya kapat.")
    async def set_notifications(interaction:discord.Interaction,durum:bool):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mp_preferences(guild_id,user_id,notifications) VALUES(%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET notifications=EXCLUDED.notifications,updated_at=NOW()",(interaction.guild_id or 0,interaction.user.id,durum))
        await interaction.response.send_message("Bildirim tercihin güncellendi.",ephemeral=True)
    @group.command(name="profil_gizlilik",description="Kişisel profilini gizle veya herkese aç.")
    async def set_privacy(interaction:discord.Interaction,gizli:bool):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mp_preferences(guild_id,user_id,private_profile) VALUES(%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET private_profile=EXCLUDED.private_profile,updated_at=NOW()",(interaction.guild_id or 0,interaction.user.id,gizli))
        await interaction.response.send_message("Profil gizlilik tercihin güncellendi.",ephemeral=True)
    return True
