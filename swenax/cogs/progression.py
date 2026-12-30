"""XP, level, and ranking features."""
from __future__ import annotations

import asyncio
import logging
import random
import time

import discord
from discord import app_commands
from discord.ext import commands

log = logging.getLogger("swenax.progression")

COOLDOWN_SECONDS = 60
PRUNE_INTERVAL = 250


def xp_for_level(level: int) -> int:
    return 100 + max(0, level - 1) * 50


class Progression(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self.cooldowns: dict[tuple[int, int], float] = {}
        self._writes_since_prune = 0

    def _prune_cooldowns(self, now: float) -> None:
        cutoff = now - COOLDOWN_SECONDS
        expired = [key for key, ts in self.cooldowns.items() if ts <= cutoff]
        for key in expired:
            del self.cooldowns[key]

    @commands.Cog.listener()
    async def on_message(self, msg: discord.Message):
        if msg.author.bot or msg.guild is None:
            return
        key = (msg.guild.id, msg.author.id)
        now = time.monotonic()
        if now - self.cooldowns.get(key, -COOLDOWN_SECONDS) < COOLDOWN_SECONDS:
            return
        self.cooldowns[key] = now

        self._writes_since_prune += 1
        if self._writes_since_prune >= PRUNE_INTERVAL:
            self._writes_since_prune = 0
            self._prune_cooldowns(now)

        try:
            new_level, leveled_up = await asyncio.to_thread(
                self.add_xp,
                msg.guild.id,
                msg.author.id,
                random.randint(12, 22),
            )
            if leveled_up:
                await self._announce_level_up(msg, new_level)
        except Exception:
            log.exception("XP update failed")

    async def _announce_level_up(self, msg: discord.Message, new_level: int) -> None:
        target = msg.channel
        channel_id = self.bot.settings.level_channel_id
        if channel_id is not None and msg.guild is not None:
            configured = msg.guild.get_channel_or_thread(channel_id)
            if configured is None:
                try:
                    configured = await self.bot.fetch_channel(channel_id)
                except discord.HTTPException:
                    log.warning("Could not fetch configured level-up channel %s", channel_id)
                    return
            configured_guild = getattr(configured, "guild", None)
            if configured_guild is not None and configured_guild.id != msg.guild.id:
                return
            if isinstance(configured, discord.abc.Messageable):
                target = configured
            else:
                log.warning("Configured level-up channel %s is not messageable", channel_id)
                return
        try:
            await target.send(
                f"🎉 Tebrikler {msg.author.mention}, **Seviye {new_level}** oldun!",
                allowed_mentions=discord.AllowedMentions(users=True),
            )
        except discord.HTTPException:
            log.warning("Could not send level-up message in channel %s", getattr(target, "id", None))

    def add_xp(self, gid: int, uid: int, amount: int) -> tuple[int, bool]:
        with self.bot.db.cursor() as cur:
            cur.execute(
                """
                INSERT INTO swenax_members (guild_id, user_id, xp, messages, last_message_at)
                VALUES (%s, %s, %s, 1, NOW())
                ON CONFLICT (guild_id, user_id) DO UPDATE SET
                    xp = swenax_members.xp + EXCLUDED.xp,
                    messages = swenax_members.messages + 1,
                    last_message_at = NOW(),
                    updated_at = NOW()
                RETURNING xp, level
                """,
                (gid, uid, amount),
            )
            row = cur.fetchone()
            xp = int(row["xp"])
            old_level = int(row["level"])
            level = old_level
            while xp >= xp_for_level(level):
                xp -= xp_for_level(level)
                level += 1
            cur.execute(
                "UPDATE swenax_members SET xp = %s, level = %s, updated_at = NOW() WHERE guild_id = %s AND user_id = %s",
                (xp, level, gid, uid),
            )
            return level, level > old_level

    @app_commands.command(name="seviye", description="Seviyeni ve XP ilerlemeni gösterir.")
    async def level(self, it: discord.Interaction, uye: discord.Member | None = None):
        if it.guild_id is None:
            return await it.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        member = uye or it.user

        def read():
            with self.bot.db.cursor() as cur:
                cur.execute(
                    "SELECT xp, level, messages FROM swenax_members WHERE guild_id = %s AND user_id = %s",
                    (it.guild_id, member.id),
                )
                return cur.fetchone()

        row = await asyncio.to_thread(read)
        if not row:
            return await it.response.send_message("Henüz XP kaydın yok. Mesaj yazarak başlayabilirsin.")

        embed = discord.Embed(title=f"{member.display_name} • Seviye", color=discord.Color.blurple())
        embed.set_thumbnail(url=member.display_avatar.url)
        embed.add_field(name="Seviye", value=str(row["level"]))
        embed.add_field(name="XP", value=f"{row['xp']}/{xp_for_level(row['level'])}")
        embed.add_field(name="Mesaj", value=f"{row['messages']:,}")
        await it.response.send_message(embed=embed)

    @app_commands.command(name="siralama", description="Sunucunun ilk 10 seviye üyesini gösterir.")
    async def leaderboard(self, it: discord.Interaction):
        if it.guild_id is None:
            return await it.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        await it.response.defer()

        def read():
            with self.bot.db.cursor() as cur:
                cur.execute(
                    """
                    SELECT user_id, level, xp, messages
                    FROM swenax_members
                    WHERE guild_id = %s
                    ORDER BY level DESC, xp DESC, messages DESC
                    LIMIT 10
                    """,
                    (it.guild_id,),
                )
                return cur.fetchall()

        rows = await asyncio.to_thread(read)
        if not rows:
            return await it.followup.send("Henüz sıralama verisi yok.")

        medals = ("🥇", "🥈", "🥉")
        lines = [
            f"{medals[i] if i < 3 else f'{i + 1}.'} <@{r['user_id']}> — Seviye **{r['level']}** · {r['xp']} XP · {r['messages']} mesaj"
            for i, r in enumerate(rows)
        ]
        await it.followup.send(
            "🏆 **SEVİYE SIRALAMASI**\n\n" + "\n".join(lines),
            allowed_mentions=discord.AllowedMentions.none(),
        )


async def setup(bot: commands.Bot):
    await bot.add_cog(Progression(bot))
