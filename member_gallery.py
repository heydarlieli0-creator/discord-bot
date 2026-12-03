"""Member-owned gallery of safe external image links."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS mg_gallery_items(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,title TEXT NOT NULL,url TEXT NOT NULL,caption TEXT NOT NULL DEFAULT '',created_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS mg_gallery_owner ON mg_gallery_items(guild_id,user_id,id DESC);
"""
def register_member_gallery(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("arsivim")
    if group is None: raise RuntimeError("arsivim grubu bulunamadı")
    @group.command(name="galeri_ekle",description="Kişisel galerine görsel bağlantısı ekle.")
    async def add(interaction:discord.Interaction,baslik:str,url:str,aciklama:str=""):
        if not url.startswith(("https://","http://")): return await interaction.response.send_message("Görsel URL'si http veya https olmalı.",ephemeral=True)
        if len(url)>1000: return await interaction.response.send_message("URL çok uzun.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mg_gallery_items(guild_id,user_id,title,url,caption) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id or 0,interaction.user.id,baslik[:80],url,aciklama[:250]))
            item_id=cur.fetchone()[0]
        await interaction.response.send_message(f"Görsel galerine eklendi: #{item_id}",ephemeral=True)
    @group.command(name="galerim",description="Kişisel galerindeki görselleri göster.")
    async def gallery(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,url,caption FROM mg_gallery_items WHERE guild_id=%s AND user_id=%s ORDER BY id DESC LIMIT 10",(interaction.guild_id or 0,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Galerin boş.",ephemeral=True)
        embed=discord.Embed(title=f"🖼️ {interaction.user.display_name} galerisi",color=discord.Color.blurple())
        for item_id,title,url,caption in rows:
            embed.add_field(name=f"#{item_id} {title}",value=f"{caption}\n{url}",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="galeri_sil",description="Galerindeki bir görseli sil.")
    async def delete(interaction:discord.Interaction,gorsel_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM mg_gallery_items WHERE id=%s AND guild_id=%s AND user_id=%s RETURNING id",(gorsel_id,interaction.guild_id or 0,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Görsel silindi." if row else "Görsel bulunamadı.",ephemeral=True)
    return True
