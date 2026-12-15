"""Community tools: polls and simple reminders."""
from __future__ import annotations
import asyncio
from datetime import timedelta
import discord
from discord import app_commands
from discord.ext import commands

class PollView(discord.ui.View):
    def __init__(self, options: list[str]):
        super().__init__(timeout=86400)
        self.counts = [0] * len(options)
        self.voters: dict[int, int] = {}
        for index, option in enumerate(options):
            button = discord.ui.Button(label=option[:80], style=discord.ButtonStyle.secondary, custom_id=f"swenax_poll_{index}")
            button.callback = self._callback(index)
            self.add_item(button)
    def _callback(self, index: int):
        async def callback(interaction: discord.Interaction):
            previous = self.voters.get(interaction.user.id)
            if previous == index:
                return await interaction.response.send_message("Bu seçeneğe zaten oy verdin.", ephemeral=True)
            if previous is not None:
                self.counts[previous] -= 1
            self.voters[interaction.user.id] = index
            self.counts[index] += 1
            await interaction.response.send_message("Oyun kaydedildi.", ephemeral=True)
            message = interaction.message
            if message:
                embed = message.embeds[0]
                for i, field in enumerate(embed.fields):
                    embed.set_field_at(i, name=field.name, value=f"{self.counts[i]} oy", inline=True)
                await message.edit(embed=embed, view=self)
        return callback

class Community(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    @app_commands.command(name="anket", description="Sunucuda seçenekli anket oluştur.")
    @app_commands.describe(soru="Anket sorusu", secenek1="İlk seçenek", secenek2="İkinci seçenek",
                           secenek3="İsteğe bağlı üçüncü seçenek", secenek4="İsteğe bağlı dördüncü seçenek")
    async def poll(self, interaction: discord.Interaction, soru: app_commands.Range[str, 1, 180],
                   secenek1: app_commands.Range[str, 1, 80], secenek2: app_commands.Range[str, 1, 80],
                   secenek3: app_commands.Range[str, 1, 80] | None = None,
                   secenek4: app_commands.Range[str, 1, 80] | None = None):
        options = [x for x in (secenek1, secenek2, secenek3, secenek4) if x]
        if len({x.casefold() for x in options}) != len(options):
            return await interaction.response.send_message("Anket seçenekleri birbirinden farklı olmalı.", ephemeral=True)
        embed = discord.Embed(title="📊 " + soru, color=discord.Color.blurple(),
                              description="Oy vermek için aşağıdaki seçeneklerden birine bas.")
        for option in options:
            embed.add_field(name=option, value="0 oy", inline=True)
        await interaction.response.send_message(embed=embed, view=PollView(options))

async def setup(bot: commands.Bot):
    await bot.add_cog(Community(bot))
