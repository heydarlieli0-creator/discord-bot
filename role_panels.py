"""Persistent self-service role panel management."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS rp_panels(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,channel_id BIGINT NOT NULL,message_id BIGINT,title TEXT NOT NULL,description TEXT NOT NULL,created_by BIGINT NOT NULL,active BOOLEAN NOT NULL DEFAULT TRUE,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE TABLE IF NOT EXISTS rp_options(panel_id BIGINT NOT NULL REFERENCES rp_panels(id) ON DELETE CASCADE,role_id BIGINT NOT NULL,label TEXT NOT NULL,emoji TEXT,PRIMARY KEY(panel_id,role_id));
"""
def register_role_panels(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("ozelrol")
    if group is None: raise RuntimeError("ozelrol grubu bulunamadı")
    @group.command(name="panel_olustur",description="Seçilebilir roller için kalıcı panel oluştur.")
    @app_commands.checks.has_permissions(manage_roles=True)
    async def create_panel(interaction:discord.Interaction,kanal:discord.TextChannel,baslik:str,aciklama:str):
        if not kanal.permissions_for(interaction.guild.me).send_messages:
            return await interaction.response.send_message("Botun bu kanala mesaj gönderme izni yok.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO rp_panels(guild_id,channel_id,title,description,created_by) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,kanal.id,baslik[:100],aciklama[:800],interaction.user.id))
            panel_id=cur.fetchone()[0]
        embed=discord.Embed(title=baslik[:100],description=aciklama[:800],color=discord.Color.blurple())
        embed.set_footer(text=f"Rol paneli #{panel_id} • Yönetici rol ekleyebilir")
        message=await kanal.send(embed=embed)
        with db_cursor() as (_,cur): cur.execute("UPDATE rp_panels SET message_id=%s WHERE id=%s",(message.id,panel_id))
        await interaction.response.send_message(f"Panel oluşturuldu: #{panel_id}",ephemeral=True)
    @group.command(name="panel_rol_ekle",description="Bir panele seçilebilir rol ekle.")
    @app_commands.checks.has_permissions(manage_roles=True)
    async def add_panel_role(interaction:discord.Interaction,panel_id:int,rol:discord.Role,etiket:str,emoji:str=""):
        if not rol_is_assignable(interaction.guild,rol):
            return await interaction.response.send_message("Bot bu rolü yönetemiyor.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id FROM rp_panels WHERE id=%s AND guild_id=%s AND active=TRUE",(panel_id,interaction.guild_id))
            if not cur.fetchone(): return await interaction.response.send_message("Panel bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO rp_options(panel_id,role_id,label,emoji) VALUES(%s,%s,%s,%s) ON CONFLICT(panel_id,role_id) DO UPDATE SET label=EXCLUDED.label,emoji=EXCLUDED.emoji",(panel_id,rol.id,etiket[:80],emoji[:20] or None))
        await interaction.response.send_message("Rol panele eklendi.",ephemeral=True)
    @group.command(name="panel_yenile",description="Paneli rol seçenekleriyle güncelle.")
    @app_commands.checks.has_permissions(manage_roles=True)
    async def refresh_panel(interaction:discord.Interaction,panel_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT channel_id,message_id,title,description FROM rp_panels WHERE id=%s AND guild_id=%s AND active=TRUE",(panel_id,interaction.guild_id))
            panel=cur.fetchone()
            cur.execute("SELECT role_id,label,emoji FROM rp_options WHERE panel_id=%s ORDER BY label",(panel_id,))
            options=cur.fetchall()
        if not panel: return await interaction.response.send_message("Panel bulunamadı.",ephemeral=True)
        channel_id,message_id,title,description=panel
        channel=client.get_channel(channel_id)
        if not channel: return await interaction.response.send_message("Panel kanalı bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=title,description=description,color=discord.Color.blurple())
        for role_id,label,emoji in options:
            role=interaction.guild.get_role(role_id)
            embed.add_field(name=f"{emoji or '🎨'} {label}",value=role.mention if role else "Rol artık mevcut değil.",inline=True)
        try:
            message=await channel.fetch_message(message_id)
            await message.edit(embed=embed)
        except discord.HTTPException:
            return await interaction.response.send_message("Panel mesajı güncellenemedi.",ephemeral=True)
        await interaction.response.send_message("Panel güncellendi.",ephemeral=True)
    return True

def rol_is_assignable(guild,role):
    me=guild.me
    return bool(me and me.guild_permissions.manage_roles and role<me.top_role and not role.managed and not role.is_default())
