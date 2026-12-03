"""Interactive dashboard summaries built from existing bot data."""
import discord
from discord import app_commands
def register_server_dashboard(tree,client,db_cursor):
    group=tree.get_command("istatistik")
    if group is None: raise RuntimeError("istatistik komut grubu bulunamadı")
    @group.command(name="ozet",description="Sunucu etkinlik ve ekonomi özetini göster.")
    async def overview(interaction:discord.Interaction):
        guild=interaction.guild
        if guild is None: return await interaction.response.send_message("Sunucuda kullanılabilir.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COALESCE(SUM(message_count),0) FROM si_message_daily WHERE guild_id=%s AND day>=CURRENT_DATE-6",(guild.id,))
            msg_count,weekly_messages=cur.fetchone()
            cur.execute("SELECT COUNT(*),COALESCE(SUM(total_seconds),0) FROM vr_totals WHERE guild_id=%s",(guild.id,))
            voice_users,voice_seconds=cur.fetchone()
            cur.execute("SELECT COUNT(*) FROM hub_wallets WHERE guild_id=%s",(guild.id,))
            wallet_users=cur.fetchone()[0]
            cur.execute("SELECT COALESCE(SUM(coins),0) FROM hub_wallets WHERE guild_id=%s",(guild.id,))
            total_coins=cur.fetchone()[0]
        embed=discord.Embed(title=f"📊 {guild.name} topluluk özeti",color=discord.Color.blurple())
        embed.add_field(name="Üye",value=str(guild.member_count or len(guild.members)),inline=True)
        embed.add_field(name="Son 7 gün mesaj",value=f"{weekly_messages:,}".replace(",","."),inline=True)
        embed.add_field(name="Ses kaydı olan üye",value=str(voice_users),inline=True)
        embed.add_field(name="Toplam kayıtlı ses",value=f"{voice_seconds//3600} saat",inline=True)
        embed.add_field(name="Ekonomi kullanıcısı",value=str(wallet_users),inline=True)
        embed.add_field(name="Dolaşımdaki jeton",value=f"{total_coins:,}".replace(",","."),inline=True)
        embed.set_thumbnail(url=guild.icon.url if guild.icon else interaction.client.user.display_avatar.url)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="komutlar",description="Botun kayıtlı üst seviye komutlarını listeler.")
    async def command_catalog(interaction:discord.Interaction):
        commands=sorted(interaction.client.tree.get_commands(),key=lambda command:command.name)
        lines=[]
        for command in commands:
            description=getattr(command,"description","") or "Açıklama yok"
            lines.append(f"• /{command.name} — {description[:90]}")
        embed=discord.Embed(title=f"🤖 Komut kataloğu ({len(commands)})",description="\n".join(lines[:50]),color=discord.Color.blurple())
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="botdurum",description="Bot bağlantı ve veritabanı durumunu göster.")
    async def bot_status(interaction:discord.Interaction):
        import time
        started=time.perf_counter()
        try:
            with db_cursor() as (_,cur): cur.execute("SELECT 1")
            db_ok=True
        except Exception: db_ok=False
        db_ms=(time.perf_counter()-started)*1000
        embed=discord.Embed(title="🩺 Bot durum raporu",color=discord.Color.green() if db_ok else discord.Color.red())
        embed.add_field(name="Gateway",value="Hazır" if client.is_ready() else "Bağlanıyor")
        embed.add_field(name="Gecikme",value=f"{client.latency*1000:.0f} ms")
        embed.add_field(name="Veritabanı",value="Bağlı" if db_ok else "Hata")
        embed.add_field(name="DB sorgusu",value=f"{db_ms:.1f} ms")
        embed.add_field(name="Sunucu sayısı",value=str(len(client.guilds)))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    return True
