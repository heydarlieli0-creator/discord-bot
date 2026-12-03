"""Shared resource directory for useful server links and documents."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS sr_resources(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,title TEXT NOT NULL,url TEXT NOT NULL,description TEXT NOT NULL DEFAULT '',category TEXT NOT NULL DEFAULT 'Genel',created_by BIGINT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS sr_resources_category ON sr_resources(guild_id,category);
"""
def register_server_resources(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("sablon")
    if group is None: raise RuntimeError("sablon grubu bulunamadı")
    @group.command(name="kaynak_ekle",description="Sunucunun ortak kaynak listesine bağlantı ekle.")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def add(interaction:discord.Interaction,baslik:str,url:str,kategori:str="Genel",aciklama:str=""):
        if not url.startswith(("https://","http://")): return await interaction.response.send_message("Geçerli bir URL gir.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO sr_resources(guild_id,title,url,description,category,created_by) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,baslik[:100],url[:1000],aciklama[:300],kategori[:40],interaction.user.id))
            rid=cur.fetchone()[0]
        await interaction.response.send_message(f"Kaynak eklendi: #{rid}",ephemeral=True)
    @group.command(name="kaynaklar",description="Ortak kaynak listesini görüntüle.")
    async def list_resources(interaction:discord.Interaction,kategori:str=""):
        with db_cursor() as (_,cur):
            if kategori:
                cur.execute("SELECT id,title,url,description,category FROM sr_resources WHERE guild_id=%s AND category ILIKE %s ORDER BY id DESC LIMIT 20",(interaction.guild_id,"%"+kategori[:40]+"%"))
            else:
                cur.execute("SELECT id,title,url,description,category FROM sr_resources WHERE guild_id=%s ORDER BY category,title LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Kaynak bulunamadı.",ephemeral=True)
        embed=discord.Embed(title="📚 Sunucu kaynakları",color=discord.Color.blurple())
        for rid,title,url,desc,cat in rows: embed.add_field(name=f"#{rid} {title} · {cat}",value=f"{desc}\n{url}",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    return True
