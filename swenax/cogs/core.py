"""Core server, help, and utility commands."""
from __future__ import annotations

import asyncio

import discord
from discord import app_commands
from discord.ext import commands


class Core(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot

    @app_commands.command(name="help", description="Swenaxin komutlarının listesini gösterir.")
    async def help_command(self, it: discord.Interaction):
        embed = discord.Embed(
            title="Swenaxin • Komut Rehberi",
            description="Kullanılabilir slash komutları aşağıda kategorilere göre listelenmiştir.",
            color=discord.Color.blurple(),
        )
        embed.add_field(
            name="Genel",
            value="`/help` `/ping` `/sunucu` `/avatar`",
            inline=False,
        )
        embed.add_field(
            name="Seviye & Ses",
            value="`/seviye` `/siralama` `/ses` `/sesıralama`",
            inline=False,
        )
        embed.add_field(
            name="Ekonomi",
            value="`/bakiye` `/gunluk` `/gonder` `/parasıralama`",
            inline=False,
        )
        embed.add_field(
            name="Oyunlar & Topluluk",
            value="`/yazitura` `/tas_kagit_makas` `/sayi_tahmin` `/anket`",
            inline=False,
        )
        embed.add_field(
            name="Yapay Zekâ",
            value="`/ask`",
            inline=False,
        )
        await it.response.send_message(embed=embed, ephemeral=True)

    @app_commands.command(name="ping", description="Bot ve veritabanı bağlantısını kontrol eder.")
    async def ping(self, it: discord.Interaction):
        embed = discord.Embed(title="Swenaxin • Durum", color=discord.Color.blurple())
        embed.add_field(name="Discord", value=f"{round(self.bot.latency * 1000)} ms")
        try:
            ok = await asyncio.to_thread(self.bot.db.health)
            db_status = "Çevrimiçi" if ok else "Yanıt yok"
        except Exception:
            db_status = "Bağlantı hatası"
        embed.add_field(name="PostgreSQL", value=db_status)
        await it.response.send_message(embed=embed, ephemeral=True)

    @app_commands.command(name="sunucu", description="Sunucunun özetini gösterir.")
    async def server(self, it: discord.Interaction):
        guild = it.guild
        if guild is None:
            return await it.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        embed = discord.Embed(title=guild.name, color=discord.Color.blurple())
        embed.add_field(name="Üyeler", value=str(guild.member_count or 0))
        embed.add_field(name="Kanallar", value=str(len(guild.channels)))
        embed.add_field(name="Roller", value=str(max(0, len(guild.roles) - 1)))
        if guild.icon:
            embed.set_thumbnail(url=guild.icon.url)
        await it.response.send_message(embed=embed)

    @app_commands.command(name="avatar", description="Bir üyenin avatarını gösterir.")
    async def avatar(self, it: discord.Interaction, uye: discord.Member | None = None):
        user = uye or it.user
        embed = discord.Embed(title=f"{user.display_name} • Avatar", color=discord.Color.blurple())
        embed.set_image(url=user.display_avatar.url)
        await it.response.send_message(embed=embed)


async def setup(bot: commands.Bot):
    await bot.add_cog(Core(bot))
