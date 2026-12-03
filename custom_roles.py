"""Self-service cosmetic roles with hierarchy checks."""
import discord
from discord import app_commands
DDL="CREATE TABLE IF NOT EXISTS cr_catalog(guild_id BIGINT NOT NULL,role_id BIGINT NOT NULL,label TEXT NOT NULL,enabled BOOLEAN NOT NULL DEFAULT TRUE,PRIMARY KEY(guild_id,role_id));"
def register_custom_roles(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="ozelrol",description="Üyelerin seçebildiği kozmetik roller")
    @group.command(name="liste",description="Seçilebilir kozmetik rolleri göster.")
    async def list_roles(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT role_id,label FROM cr_catalog WHERE guild_id=%s AND enabled=TRUE ORDER BY label",(interaction.guild_id,))
            rows=cur.fetchall()
        lines=[]
        for rid,label in rows:
            role=interaction.guild.get_role(rid)
            if role: lines.append(f"• {role.mention} — {label}")
        await interaction.response.send_message("\n".join(lines) if lines else "Seçilebilir rol yok.",ephemeral=True)
    @group.command(name="al",description="Katalogdaki kozmetik rolü al.")
    async def take_role(interaction:discord.Interaction,rol:discord.Role):
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM cr_catalog WHERE guild_id=%s AND role_id=%s AND enabled=TRUE",(interaction.guild_id,rol.id))
            allowed=cur.fetchone()
        me=interaction.guild.me
        if not allowed: return await interaction.response.send_message("Bu rol katalogda yok.",ephemeral=True)
        if not me or not me.guild_permissions.manage_roles or rol>=me.top_role: return await interaction.response.send_message("Botun rol hiyerarşisi uygun değil.",ephemeral=True)
        if rol in interaction.user.roles: return await interaction.response.send_message("Bu role zaten sahipsin.",ephemeral=True)
        await interaction.user.add_roles(rol,reason="Self-service cosmetic role")
        await interaction.response.send_message(f"{rol.mention} rolünü aldın.",ephemeral=True)
    @group.command(name="birak",description="Katalogdan aldığın kozmetik rolü bırak.")
    async def leave_role(interaction:discord.Interaction,rol:discord.Role):
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM cr_catalog WHERE guild_id=%s AND role_id=%s",(interaction.guild_id,rol.id))
            allowed=cur.fetchone()
        if not allowed or rol not in interaction.user.roles: return await interaction.response.send_message("Bu katalog rolüne sahip değilsin.",ephemeral=True)
        me=interaction.guild.me
        if not me or rol>=me.top_role: return await interaction.response.send_message("Bot rol hiyerarşisi uygun değil.",ephemeral=True)
        await interaction.user.remove_roles(rol,reason="Self-service cosmetic role removal")
        await interaction.response.send_message(f"{rol.name} rolünü bıraktın.",ephemeral=True)
    @group.command(name="ekle",description="Kozmetik rol kataloğuna rol ekle.")
    @app_commands.checks.has_permissions(manage_roles=True)
    async def add_role(interaction:discord.Interaction,rol:discord.Role,etiket:str):
        me=interaction.guild.me
        if not me or rol>=me.top_role: return await interaction.response.send_message("Botun en üst rolünden aşağıda bir rol seç.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO cr_catalog(guild_id,role_id,label) VALUES(%s,%s,%s) ON CONFLICT(guild_id,role_id) DO UPDATE SET label=EXCLUDED.label,enabled=TRUE",(interaction.guild_id,rol.id,etiket[:60]))
        await interaction.response.send_message(f"{rol.mention} kataloğa eklendi.",ephemeral=True)
    @group.command(name="kaldir",description="Rolü katalogdan çıkar.")
    @app_commands.checks.has_permissions(manage_roles=True)
    async def remove_role(interaction:discord.Interaction,rol:discord.Role):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE cr_catalog SET enabled=FALSE WHERE guild_id=%s AND role_id=%s RETURNING role_id",(interaction.guild_id,rol.id))
            row=cur.fetchone()
        await interaction.response.send_message("Rol katalogdan çıkarıldı." if row else "Katalog kaydı yok.",ephemeral=True)
    tree.add_command(group)
    return True
