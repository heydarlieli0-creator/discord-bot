"""Extra poll management subcommands for the existing poll group."""
import discord
from discord import app_commands
def register_poll_admin(tree,client,db_cursor):
    group=tree.get_command("anket")
    if group is None: raise RuntimeError("anket komut grubu bulunamadı")
    @group.command(name="oyum",description="Bir anketteki mevcut oyunu göster.")
    async def my_vote(interaction:discord.Interaction,anket_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT v.option_index,p.options,p.question FROM ce_votes v JOIN ce_polls p ON p.id=v.poll_id WHERE v.poll_id=%s AND v.user_id=%s AND p.guild_id=%s",(anket_id,interaction.user.id,interaction.guild_id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Bu ankette henüz oyun yok.",ephemeral=True)
        await interaction.response.send_message(f"**{row[2]}**\nOyun: {row[1][row[0]]}",ephemeral=True)
    @group.command(name="sil",description="Kendi anketini sil.")
    async def delete_poll(interaction:discord.Interaction,anket_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM ce_polls WHERE id=%s AND guild_id=%s AND (owner_id=%s OR %s=TRUE) RETURNING id",(anket_id,interaction.guild_id,interaction.user.id,interaction.user.guild_permissions.manage_guild))
            row=cur.fetchone()
        await interaction.response.send_message("Anket silindi." if row else "Anket bulunamadı veya yetkin yok.",ephemeral=True)
    @group.command(name="oylarim",description="Bir anketteki toplam oy sayını göster.")
    async def vote_count(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM ce_votes v JOIN ce_polls p ON p.id=v.poll_id WHERE p.guild_id=%s AND v.user_id=%s",(interaction.guild_id,interaction.user.id))
            count=cur.fetchone()[0]
        await interaction.response.send_message(f"Bu sunucuda toplam **{count}** anket oyun var.",ephemeral=True)
    return True
