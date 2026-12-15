"""Economy system: balances, daily rewards, transfers and rankings."""
from __future__ import annotations
import asyncio
from datetime import timedelta
import discord
from discord import app_commands
from discord.ext import commands

DAILY_AMOUNT = 250
DAILY_COOLDOWN_HOURS = 24

class Economy(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    def _ensure_wallet(self, guild_id: int, user_id: int):
        with self.bot.db.cursor() as cur:
            cur.execute(
                "INSERT INTO swenax_wallets(guild_id,user_id,balance) VALUES(%s,%s,0) ON CONFLICT DO NOTHING",
                (guild_id, user_id),
            )
            cur.execute(
                "SELECT balance,daily_claimed_at FROM swenax_wallets WHERE guild_id=%s AND user_id=%s",
                (guild_id, user_id),
            )
            return cur.fetchone()

    @app_commands.command(name="bakiye", description="Cüzdanındaki Swenaxin parasını gösterir.")
    async def balance(self, interaction: discord.Interaction, uye: discord.Member | None = None):
        if interaction.guild_id is None:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        member = uye or interaction.user
        row = await asyncio.to_thread(self._ensure_wallet, interaction.guild_id, member.id)
        embed = discord.Embed(title=f"{member.display_name} • Cüzdan", color=discord.Color.gold())
        embed.set_thumbnail(url=member.display_avatar.url)
        embed.add_field(name="Bakiye", value=f"🪙 {int(row['balance']):,} Swenaxin")
        await interaction.response.send_message(embed=embed, ephemeral=(uye is None))

    @app_commands.command(name="gunluk", description="24 saatte bir günlük ödülünü al.")
    async def daily(self, interaction: discord.Interaction):
        if interaction.guild_id is None:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        def claim():
            with self.bot.db.cursor() as cur:
                cur.execute("INSERT INTO swenax_wallets(guild_id,user_id,balance) VALUES(%s,%s,0) ON CONFLICT DO NOTHING",
                            (interaction.guild_id, interaction.user.id))
                cur.execute("""UPDATE swenax_wallets SET balance=balance+%s,daily_claimed_at=NOW()
                    WHERE guild_id=%s AND user_id=%s
                    AND (daily_claimed_at IS NULL OR daily_claimed_at <= NOW() - INTERVAL '24 hours')
                    RETURNING balance""", (DAILY_AMOUNT, interaction.guild_id, interaction.user.id))
                return cur.fetchone()
        row = await asyncio.to_thread(claim)
        if row is None:
            return await interaction.response.send_message("Günlük ödülünü zaten aldın. 24 saat sonra tekrar gel.", ephemeral=True)
        await interaction.response.send_message(f"🎁 Günlük ödülün: **{DAILY_AMOUNT:,}** Swenaxin. Yeni bakiyen: **{int(row['balance']):,}**.")

    @app_commands.command(name="gonder", description="Bir üyeye para gönder.")
    @app_commands.describe(uye="Parayı göndereceğin üye", miktar="Gönderilecek miktar")
    async def transfer(self, interaction: discord.Interaction, uye: discord.Member, miktar: app_commands.Range[int, 1, 1000000]):
        if interaction.guild_id is None:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        if uye.bot or uye.id == interaction.user.id:
            return await interaction.response.send_message("Kendine veya botlara para gönderemezsin.", ephemeral=True)
        def move():
            with self.bot.db.cursor() as cur:
                cur.execute("INSERT INTO swenax_wallets(guild_id,user_id,balance) VALUES(%s,%s,0) ON CONFLICT DO NOTHING",
                            (interaction.guild_id, interaction.user.id))
                cur.execute("INSERT INTO swenax_wallets(guild_id,user_id,balance) VALUES(%s,%s,0) ON CONFLICT DO NOTHING",
                            (interaction.guild_id, uye.id))
                # Lock both wallets in stable ID order to prevent concurrent transfer races.
                cur.execute("SELECT user_id,balance FROM swenax_wallets WHERE guild_id=%s AND user_id IN (%s,%s) ORDER BY user_id FOR UPDATE",
                            (interaction.guild_id, interaction.user.id, uye.id))
                rows = cur.fetchall()
                balances = {int(r["user_id"]): int(r["balance"]) for r in rows}
                if balances.get(interaction.user.id, 0) < miktar:
                    return None
                cur.execute("UPDATE swenax_wallets SET balance=balance-%s WHERE guild_id=%s AND user_id=%s",
                            (miktar, interaction.guild_id, interaction.user.id))
                cur.execute("UPDATE swenax_wallets SET balance=balance+%s WHERE guild_id=%s AND user_id=%s",
                            (miktar, interaction.guild_id, uye.id))
                return balances[interaction.user.id] - miktar
        remaining = await asyncio.to_thread(move)
        if remaining is None:
            return await interaction.response.send_message("Bu transfer için yeterli bakiyen yok.", ephemeral=True)
        await interaction.response.send_message(f"💸 {uye.mention} kullanıcısına **{miktar:,}** Swenaxin gönderdin. Kalan bakiye: **{remaining:,}**.")

    @app_commands.command(name="parasıralama", description="Sunucunun en zengin üyelerini gösterir.")
    async def ranking(self, interaction: discord.Interaction):
        if interaction.guild_id is None:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        await interaction.response.defer()
        def read():
            with self.bot.db.cursor() as cur:
                cur.execute("SELECT user_id,balance FROM swenax_wallets WHERE guild_id=%s ORDER BY balance DESC LIMIT 10", (interaction.guild_id,))
                return cur.fetchall()
        rows = await asyncio.to_thread(read)
        if not rows:
            return await interaction.followup.send("Henüz cüzdan kaydı yok.")
        lines = [f"**{i+1}.** <@{r['user_id']}> — 🪙 **{int(r['balance']):,}**" for i, r in enumerate(rows)]
        await interaction.followup.send("💰 **SUNUCU EKONOMİ SIRALAMASI**\n\n" + "\n".join(lines),
                                        allowed_mentions=discord.AllowedMentions.none())

async def setup(bot: commands.Bot):
    await bot.add_cog(Economy(bot))
