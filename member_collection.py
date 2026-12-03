"""Personal bookmarks and reusable text snippets."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS mc_bookmarks(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,label TEXT NOT NULL,url TEXT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE TABLE IF NOT EXISTS mc_snippets(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,shortcut TEXT NOT NULL,body TEXT NOT NULL,updated_at TIMESTAMPTZ DEFAULT NOW(),UNIQUE(guild_id,user_id,shortcut));
CREATE INDEX IF NOT EXISTS mc_bookmarks_owner ON mc_bookmarks(guild_id,user_id,id DESC);
"""
def register_member_collection(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="arsivim",description="Kişisel bağlantı ve metin arşivin")
    @group.command(name="baglanti_ekle",description="Arşivine bağlantı kaydet.")
    async def add_link(interaction:discord.Interaction,ad:str,url:str):
        if not url.startswith(("https://","http://")): return await interaction.response.send_message("Geçerli bir http veya https bağlantısı gir.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mc_bookmarks(guild_id,user_id,label,url) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id or 0,interaction.user.id,ad[:80],url[:1000]))
            bid=cur.fetchone()[0]
        await interaction.response.send_message(f"Bağlantı kaydedildi: #{bid}",ephemeral=True)
    @group.command(name="baglantilar",description="Kaydettiğin bağlantıları listeler.")
    async def links(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,label,url FROM mc_bookmarks WHERE guild_id=%s AND user_id=%s ORDER BY id DESC LIMIT 15",(interaction.guild_id or 0,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Arşivinde bağlantı yok.",ephemeral=True)
        await interaction.response.send_message("🔖 Arşivin\n"+"\n".join(f"#{i} {label}\n<{url}>" for i,label,url in rows),ephemeral=True)
    @group.command(name="baglanti_sil",description="Arşivindeki bağlantıyı sil.")
    async def delete_link(interaction:discord.Interaction,baglanti_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM mc_bookmarks WHERE id=%s AND user_id=%s AND guild_id=%s RETURNING id",(baglanti_id,interaction.user.id,interaction.guild_id or 0))
            row=cur.fetchone()
        await interaction.response.send_message("Bağlantı silindi." if row else "Bağlantı bulunamadı.",ephemeral=True)
    @group.command(name="kisayol_kaydet",description="Tekrar kullanmak için metin kısayolu kaydet.")
    async def shortcut_save(interaction:discord.Interaction,kisayol:str,metin:str):
        key=kisayol.strip().lower()
        if not key.replace("_","").isalnum() or len(key)>32: return await interaction.response.send_message("Kısayol harf, rakam ve alt çizgiden oluşmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mc_snippets(guild_id,user_id,shortcut,body) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id,user_id,shortcut) DO UPDATE SET body=EXCLUDED.body,updated_at=NOW()",(interaction.guild_id or 0,interaction.user.id,key,metin[:1800]))
        await interaction.response.send_message(f"Kısayol {key} kaydedildi.",ephemeral=True)
    @group.command(name="kisayol",description="Kayıtlı metin kısayolunu görüntüle.")
    async def shortcut_read(interaction:discord.Interaction,kisayol:str):
        with db_cursor() as (_,cur):
            cur.execute("SELECT body FROM mc_snippets WHERE guild_id=%s AND user_id=%s AND shortcut=%s",(interaction.guild_id or 0,interaction.user.id,kisayol.lower()))
            row=cur.fetchone()
        await interaction.response.send_message(row[0] if row else "Kısayol bulunamadı.",ephemeral=True)
    @group.command(name="kisayollar",description="Kayıtlı metin kısayollarını listeler.")
    async def shortcut_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT shortcut,updated_at FROM mc_snippets WHERE guild_id=%s AND user_id=%s ORDER BY shortcut LIMIT 30",(interaction.guild_id or 0,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Kısayolun yok.",ephemeral=True)
        await interaction.response.send_message("Kısayolların\n"+"\n".join(f"• {k} · {d:%d.%m.%Y}" for k,d in rows),ephemeral=True)
    tree.add_command(group)
    return True
