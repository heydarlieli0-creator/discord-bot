"""Lightweight, server-scoped mini-games with no external dependencies."""
from __future__ import annotations
import random
import discord
from discord import app_commands
from discord.ext import commands

class Games(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    @app_commands.command(name="yazitura", description="Yazı-tura at.")
    async def coin(self, interaction: discord.Interaction):
        side = random.choice(("Yazı", "Tura"))
        embed = discord.Embed(title="🪙 Yazı Tura", description=f"Sonuç: **{side}**", color=discord.Color.gold())
        await interaction.response.send_message(embed=embed)

    @app_commands.command(name="tas_kagit_makas", description="Botla taş-kâğıt-makas oyna.")
    @app_commands.choices(secim=[
        app_commands.Choice(name="Taş", value="taş"),
        app_commands.Choice(name="Kâğıt", value="kağıt"),
        app_commands.Choice(name="Makas", value="makas"),
    ])
    async def rps(self, interaction: discord.Interaction, secim: app_commands.Choice[str]):
        options = ("taş", "kağıt", "makas")
        bot_choice = random.choice(options)
        player = secim.value
        if player == bot_choice:
            outcome = "Berabere!"
        elif (player, bot_choice) in {("taş", "makas"), ("kağıt", "taş"), ("makas", "kağıt")}:
            outcome = "Kazandın!"
        else:
            outcome = "Bu turu bot kazandı."
        embed = discord.Embed(title="✊ Taş • Kâğıt • Makas", description=outcome, color=discord.Color.blurple())
        embed.add_field(name="Sen", value=player.title())
        embed.add_field(name="Swenaxin", value=bot_choice.title())
        await interaction.response.send_message(embed=embed)

    @app_commands.command(name="sayi_tahmin", description="1 ile 20 arasında bir sayı tahmin et.")
    async def guess(self, interaction: discord.Interaction, tahmin: app_commands.Range[int, 1, 20]):
        answer = random.randint(1, 20)
        if tahmin == answer:
            message = f"🎉 Doğru tahmin! Sayı **{answer}**."
        else:
            message = f"Bu sefer olmadı. Sayı **{answer}** idi."
        await interaction.response.send_message(message, ephemeral=True)

async def setup(bot: commands.Bot):
    await bot.add_cog(Games(bot))
