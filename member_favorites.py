"""Member favorite lists and pinned profile items."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS mf_favorites(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,item_type TEXT NOT NULL,item_key TEXT NOT NULL,label TEXT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,user_id,item_type,item_key));
"""
def register_member_favorites(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("arsivim")
    if group is None: raise RuntimeError("arsivim grubu bulunamadı")
    @group.command(name="favori_ekle",description="Kişisel favori listene öğe ekle.")
    async def add(interaction:discord.Interaction,tur:str,kod:str,ad:str):
        if tur not in {"oyun","etkinlik","baglanti","diger"}: return await interaction.response.send_message("Tür oyun, etkinlik, baglanti veya diger olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mf_favorites(guild_id,user_id,item_type,item_key,label) VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING item_key",(interaction.guild_id or 0,interaction.user.id,tur,kod[:60],ad[:80]))
            row=cur.fetchone()
        await interaction.response.send_message("Favorilere eklendi." if row else "Bu öğe zaten favorilerinde.",ephemeral=True)
    @group.command(name="favorilerim",description="Kişisel favori listeni göster.")
    async def list_favorites(interaction:discord.Interaction,tur:str=""):
        with db_cursor() as (_,cur):
            if tur:
                cur.execute("SELECT item_type,item_key,label FROM mf_favorites WHERE guild_id=%s AND user_id=%s AND item_type=%s ORDER BY created_at DESC LIMIT 30",(interaction.guild_id or 0,interaction.user.id,tur))
            else:
                cur.execute("SELECT item_type,item_key,label FROM mf_favorites WHERE guild_id=%s AND user_id=%s ORDER BY created_at DESC LIMIT 30",(interaction.guild_id or 0,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Favori listen boş.",ephemeral=True)
        await interaction.response.send_message("\n".join(f"• [{kind}] {label} ({key})" for kind,key,label in rows),ephemeral=True)
    @group.command(name="favori_sil",description="Favorilerinden bir öğeyi sil.")
    async def delete_favorite(interaction:discord.Interaction,tur:str,kod:str):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM mf_favorites WHERE guild_id=%s AND user_id=%s AND item_type=%s AND item_key=%s RETURNING item_key",(interaction.guild_id or 0,interaction.user.id,tur,kod))
            row=cur.fetchone()
        await interaction.response.send_message("Favori silindi." if row else "Favori bulunamadı.",ephemeral=True)
    return True
