"""Extra event calendar utilities."""
import discord
from discord import app_commands
def register_event_tools_extensions(tree,client,db_cursor):
    group=tree.get_command("etkinlik")
    if group is None: raise RuntimeError("etkinlik grubu bulunamadı")
    @group.command(name="sil",description="Kendi oluşturduğun etkinliği sil.")
    async def delete_event(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM ce_events WHERE id=%s AND guild_id=%s AND (owner_id=%s OR %s=TRUE) RETURNING title",(etkinlik_id,interaction.guild_id,interaction.user.id,interaction.user.guild_permissions.manage_guild))
            row=cur.fetchone()
        await interaction.response.send_message(f"{row[0]} etkinliği silindi." if row else "Etkinlik bulunamadı veya yetkin yok.",ephemeral=True)
    @group.command(name="duzenle",description="Kendi etkinliğinin açıklamasını güncelle.")
    async def edit_event(interaction:discord.Interaction,etkinlik_id:int,aciklama:str):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE ce_events SET details=%s WHERE id=%s AND guild_id=%s AND (owner_id=%s OR %s=TRUE) AND starts_at>NOW() RETURNING title",(aciklama[:1000],etkinlik_id,interaction.guild_id,interaction.user.id,interaction.user.guild_permissions.manage_guild))
            row=cur.fetchone()
        await interaction.response.send_message(f"{row[0]} etkinliği güncellendi." if row else "Etkinlik bulunamadı veya düzenleme yetkin yok.",ephemeral=True)
    @group.command(name="yaklasan",description="Önümüzdeki 30 gün içindeki etkinlikleri listeler.")
    async def upcoming(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,starts_at FROM ce_events WHERE guild_id=%s AND starts_at BETWEEN NOW() AND NOW()+INTERVAL '30 days' ORDER BY starts_at LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Önümüzdeki 30 günde etkinlik yok.",ephemeral=True)
        lines=[f"#{i} **{title}** — {discord.utils.format_dt(starts,style='R')}" for i,title,starts in rows]
        await interaction.response.send_message("📅 **Yaklaşan etkinlikler**\n"+"\n".join(lines),ephemeral=True)
    return True
