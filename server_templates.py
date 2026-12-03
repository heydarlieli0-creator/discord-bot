"""Reusable server message templates and announcement composer."""
import discord
from discord import app_commands
DDL="CREATE TABLE IF NOT EXISTS st_templates(guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,template_key TEXT NOT NULL,title TEXT NOT NULL,body TEXT NOT NULL,updated_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,owner_id,template_key));"
def register_server_templates(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="sablon",description="Tekrar kullanılabilir mesaj şablonları")
    @group.command(name="kaydet",description="Mesaj şablonu kaydet.")
    async def save(interaction:discord.Interaction,anahtar:str,baslik:str,metin:str):
        key=anahtar.strip().lower()
        if not key.replace("_","").isalnum() or len(key)>30: return await interaction.response.send_message("Anahtar harf, rakam ve alt çizgiden oluşmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO st_templates(guild_id,owner_id,template_key,title,body) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(guild_id,owner_id,template_key) DO UPDATE SET title=EXCLUDED.title,body=EXCLUDED.body,updated_at=NOW()",(interaction.guild_id or 0,interaction.user.id,key,baslik[:120],metin[:3000]))
        await interaction.response.send_message(f"Şablon {key} kaydedildi.",ephemeral=True)
    @group.command(name="liste",description="Kayıtlı mesaj şablonlarını listele.")
    async def list_templates(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT template_key,title FROM st_templates WHERE guild_id=%s AND owner_id=%s ORDER BY template_key",(interaction.guild_id or 0,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Kayıtlı şablon yok.",ephemeral=True)
        await interaction.response.send_message("Şablonların\n"+"\n".join(f"• {k} — {t}" for k,t in rows),ephemeral=True)
    @group.command(name="goster",description="Şablon içeriğini göster.")
    async def show_template(interaction:discord.Interaction,anahtar:str):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,body FROM st_templates WHERE guild_id=%s AND owner_id=%s AND template_key=%s",(interaction.guild_id or 0,interaction.user.id,anahtar.lower()))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Şablon bulunamadı.",ephemeral=True)
        await interaction.response.send_message(f"**{row[0]}**\n{row[1]}",ephemeral=True)
    @group.command(name="sil",description="Bir mesaj şablonunu sil.")
    async def delete_template(interaction:discord.Interaction,anahtar:str):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM st_templates WHERE guild_id=%s AND owner_id=%s AND template_key=%s RETURNING template_key",(interaction.guild_id or 0,interaction.user.id,anahtar.lower()))
            row=cur.fetchone()
        await interaction.response.send_message("Şablon silindi." if row else "Şablon bulunamadı.",ephemeral=True)
    @group.command(name="duyuru",description="Bir kanala embed duyurusu gönder.")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def announce(interaction:discord.Interaction,kanal:discord.TextChannel,baslik:str,metin:str):
        perms=kanal.permissions_for(interaction.guild.me)
        if not perms.send_messages or not perms.embed_links: return await interaction.response.send_message("Botun bu kanalda mesaj ve embed izni yok.",ephemeral=True)
        embed=discord.Embed(title=baslik[:256],description=metin[:4000],color=discord.Color.blurple())
        embed.set_footer(text=f"{interaction.guild.name} • Duyuru")
        await kanal.send(embed=embed,allowed_mentions=discord.AllowedMentions.none())
        await interaction.response.send_message(f"Duyuru {kanal.mention} kanalına gönderildi.",ephemeral=True)
    tree.add_command(group)
    return True
