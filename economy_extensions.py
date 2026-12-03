"""Economy convenience subcommands attached to the reputation group."""
import discord
from discord import app_commands
def register_economy_extensions(tree,client,db_cursor):
    group=tree.get_command("itibar")
    if group is None: raise RuntimeError("itibar grubu bulunamadı")
    @group.command(name="jetonhediye",description="Bir üyeye küçük bir jeton hediyesi gönder.")
    async def gift(interaction:discord.Interaction,uye:discord.Member,miktar:app_commands.Range[int,1,500],mesaj:str=""):
        if uye.bot or uye.id==interaction.user.id: return await interaction.response.send_message("Kendine veya botlara hediye gönderemezsin.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE hub_wallets SET coins=coins-%s WHERE guild_id=%s AND user_id=%s AND coins >= %s RETURNING coins",(miktar,interaction.guild_id,interaction.user.id,miktar))
            sender=cur.fetchone()
            if not sender: return await interaction.response.send_message("Yeterli jetonun yok.",ephemeral=True)
            cur.execute("INSERT INTO hub_wallets(guild_id,user_id,coins,total_earned) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET coins=hub_wallets.coins+EXCLUDED.coins,total_earned=hub_wallets.total_earned+EXCLUDED.total_earned",(interaction.guild_id,uye.id,miktar,miktar))
        await interaction.response.send_message(f"🎁 {uye.mention} kullanıcısına {miktar} jeton hediye ettin. {mesaj[:120]}",allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
    @group.command(name="jetongecmis",description="Son jeton transferlerini göster.")
    async def transfers(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT sender_id,receiver_id,amount,created_at FROM hub_transfers WHERE guild_id=%s AND (sender_id=%s OR receiver_id=%s) ORDER BY id DESC LIMIT 10",(interaction.guild_id,interaction.user.id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Transfer geçmişin boş.",ephemeral=True)
        lines=[]
        for sender,receiver,amount,created in rows:
            direction="Gönderdin" if sender==interaction.user.id else "Aldın"
            lines.append(f"• {direction}: {amount} jeton · {created:%d.%m.%Y}")
        await interaction.response.send_message("💸 **Transfer geçmişi**\n"+"\n".join(lines),ephemeral=True)
    return True
