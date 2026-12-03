"""Extra personal archive utilities."""
import discord
def register_archive_extensions(tree,client,db_cursor):
    group=tree.get_command("arsivim")
    if group is None: raise RuntimeError("arsivim grubu bulunamadı")
    @group.command(name="arama",description="Arşivinde başlığa göre bağlantı ara.")
    async def search_links(interaction:discord.Interaction,kelime:str):
        term="%"+kelime.strip().replace("%","").replace("_","")[:60]+"%"
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,label,url FROM mc_bookmarks WHERE guild_id=%s AND user_id=%s AND label ILIKE %s ORDER BY id DESC LIMIT 10",(interaction.guild_id or 0,interaction.user.id,term))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen bağlantı yok.",ephemeral=True)
        await interaction.response.send_message("\n".join(f"#{i} {label}\n<{url}>" for i,label,url in rows),ephemeral=True)
    @group.command(name="kisayol_sil",description="Kayıtlı bir metin kısayolunu sil.")
    async def delete_shortcut(interaction:discord.Interaction,kisayol:str):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM mc_snippets WHERE guild_id=%s AND user_id=%s AND shortcut=%s RETURNING id",(interaction.guild_id or 0,interaction.user.id,kisayol.lower()))
            row=cur.fetchone()
        await interaction.response.send_message("Kısayol silindi." if row else "Kısayol bulunamadı.",ephemeral=True)
    return True
