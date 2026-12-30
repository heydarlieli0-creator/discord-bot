"""Persistent PostgreSQL-backed giveaway system."""
from __future__ import annotations

import asyncio
import logging
import random
from datetime import datetime, timedelta, timezone

import discord
from discord import app_commands
from discord.ext import commands, tasks

log = logging.getLogger("swenax.giveaway")

JOIN_CUSTOM_ID = "swenax_giveaway_join"


def format_duration(seconds: int) -> str:
    days, rem = divmod(max(0, seconds), 86400)
    hours, rem = divmod(rem, 3600)
    minutes = rem // 60
    parts: list[str] = []
    if days:
        parts.append(f"{days} gün")
    if hours:
        parts.append(f"{hours} saat")
    if minutes or not parts:
        parts.append(f"{minutes} dakika")
    return " ".join(parts)


class GiveawayJoinView(discord.ui.View):
    def __init__(self, cog: "Giveaway", *, disabled: bool = False):
        super().__init__(timeout=None)
        self.cog = cog
        button = discord.ui.Button(
            label="🎉 Katıl",
            style=discord.ButtonStyle.success,
            custom_id=JOIN_CUSTOM_ID,
            disabled=disabled,
        )
        button.callback = self._on_join
        self.add_item(button)

    async def _on_join(self, interaction: discord.Interaction) -> None:
        if interaction.message is None:
            return await interaction.response.send_message("Çekiliş mesajı bulunamadı.", ephemeral=True)
        await self.cog.handle_join(interaction, interaction.message)


class Giveaway(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self._persistent_view = GiveawayJoinView(self)

    async def cog_load(self) -> None:
        self.bot.add_view(self._persistent_view)
        if not self.poll_expired.is_running():
            self.poll_expired.start()

    async def cog_unload(self) -> None:
        if self.poll_expired.is_running():
            self.poll_expired.cancel()

    @tasks.loop(seconds=15)
    async def poll_expired(self) -> None:
        if getattr(self.bot.db, "_pool", None) is None:
            return
        try:
            due_ids = await asyncio.to_thread(self._get_due_giveaways)
        except Exception:
            log.exception("Failed to query expired giveaways")
            return
        for message_id in due_ids:
            try:
                await self.finish_giveaway(message_id, early=False)
            except Exception:
                log.exception("Failed to finish giveaway %s", message_id)

    @poll_expired.before_loop
    async def _before_poll_expired(self) -> None:
        await self.bot.wait_until_ready()

    def _get_due_giveaways(self) -> list[int]:
        with self.bot.db.cursor() as cur:
            cur.execute(
                """
                SELECT message_id
                FROM swenax_giveaways
                WHERE ended = FALSE AND ends_at <= NOW()
                ORDER BY ends_at ASC
                LIMIT 20
                """
            )
            return [int(row["message_id"]) for row in cur.fetchall()]

    def _create_giveaway(
        self,
        message_id: int,
        guild_id: int,
        channel_id: int,
        host_id: int,
        prize: str,
        winner_count: int,
        ends_at: datetime,
    ) -> None:
        with self.bot.db.cursor() as cur:
            cur.execute(
                """
                INSERT INTO swenax_giveaways (message_id, guild_id, channel_id, host_id, prize, winner_count, ends_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (message_id, guild_id, channel_id, host_id, prize, winner_count, ends_at),
            )

    def _toggle_entry(self, message_id: int, user_id: int) -> tuple[str, int]:
        with self.bot.db.cursor() as cur:
            cur.execute(
                "SELECT ended, ends_at FROM swenax_giveaways WHERE message_id = %s",
                (message_id,),
            )
            giveaway = cur.fetchone()
            if not giveaway:
                return "missing", 0
            if giveaway["ended"] or giveaway["ends_at"] <= datetime.now(timezone.utc):
                return "ended", 0

            cur.execute(
                """
                INSERT INTO swenax_giveaway_entries (message_id, user_id)
                VALUES (%s, %s)
                ON CONFLICT (message_id, user_id) DO NOTHING
                RETURNING user_id
                """,
                (message_id, user_id),
            )
            inserted = cur.fetchone() is not None
            if not inserted:
                cur.execute(
                    "DELETE FROM swenax_giveaway_entries WHERE message_id = %s AND user_id = %s",
                    (message_id, user_id),
                )
            cur.execute(
                "SELECT COUNT(*) AS total FROM swenax_giveaway_entries WHERE message_id = %s",
                (message_id,),
            )
            total = int(cur.fetchone()["total"])
            return ("joined" if inserted else "left"), total

    def _claim_finish(self, message_id: int, guild_id: int | None = None) -> tuple[dict, list[int]] | None:
        with self.bot.db.cursor() as cur:
            if guild_id is not None:
                cur.execute(
                    """
                    UPDATE swenax_giveaways
                    SET ended = TRUE
                    WHERE message_id = %s AND guild_id = %s AND ended = FALSE
                    RETURNING message_id, guild_id, channel_id, host_id, prize, winner_count, ends_at
                    """,
                    (message_id, guild_id),
                )
            else:
                cur.execute(
                    """
                    UPDATE swenax_giveaways
                    SET ended = TRUE
                    WHERE message_id = %s AND ended = FALSE
                    RETURNING message_id, guild_id, channel_id, host_id, prize, winner_count, ends_at
                    """,
                    (message_id,),
                )
            row = cur.fetchone()
            if not row:
                return None
            cur.execute(
                "SELECT user_id FROM swenax_giveaway_entries WHERE message_id = %s",
                (message_id,),
            )
            entries = [int(r["user_id"]) for r in cur.fetchall()]
            return dict(row), entries

    def _get_active_giveaway(self, message_id: int, guild_id: int) -> dict | None:
        with self.bot.db.cursor() as cur:
            cur.execute(
                """
                SELECT message_id, guild_id, channel_id, host_id, prize, winner_count, ends_at, ended
                FROM swenax_giveaways
                WHERE message_id = %s AND guild_id = %s
                """,
                (message_id, guild_id),
            )
            row = cur.fetchone()
            return dict(row) if row else None

    def _list_active(self, guild_id: int) -> list[dict]:
        with self.bot.db.cursor() as cur:
            cur.execute(
                """
                SELECT g.message_id, g.channel_id, g.prize, g.winner_count, g.ends_at,
                       COUNT(e.user_id) AS participants
                FROM swenax_giveaways g
                LEFT JOIN swenax_giveaway_entries e ON e.message_id = g.message_id
                WHERE g.guild_id = %s AND g.ended = FALSE
                GROUP BY g.message_id
                ORDER BY g.ends_at ASC
                LIMIT 10
                """,
                (guild_id,),
            )
            return [dict(r) for r in cur.fetchall()]

    async def handle_join(self, interaction: discord.Interaction, message: discord.Message) -> None:
        status, count = await asyncio.to_thread(self._toggle_entry, message.id, interaction.user.id)
        if status == "missing":
            return await interaction.response.send_message("Bu çekiliş kaydı bulunamadı.", ephemeral=True)
        if status == "ended":
            return await interaction.response.send_message("Bu çekiliş sona erdi.", ephemeral=True)

        reply = "🎉 Çekilişe katıldın!" if status == "joined" else "Çekilişten ayrıldın."
        await interaction.response.send_message(reply, ephemeral=True)

        if message.embeds:
            embed = message.embeds[0]
            for i, field in enumerate(embed.fields):
                if field.name == "👥 Katılımcı":
                    embed.set_field_at(i, name=field.name, value=str(count), inline=True)
                    break
            try:
                await message.edit(embed=embed)
            except discord.HTTPException:
                log.warning("Could not update participant count for giveaway %s", message.id)

    async def finish_giveaway(self, message_id: int, *, early: bool, guild_id: int | None = None) -> bool:
        claimed = await asyncio.to_thread(self._claim_finish, message_id, guild_id)
        if claimed is None:
            return False

        data, entries = claimed
        winner_count = int(data["winner_count"])
        winners = random.sample(entries, k=min(winner_count, len(entries))) if entries else []

        channel = self.bot.get_channel(int(data["channel_id"]))
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(int(data["channel_id"]))
            except discord.HTTPException:
                channel = None

        message = None
        if isinstance(channel, discord.abc.Messageable):
            try:
                message = await channel.fetch_message(message_id)
            except discord.HTTPException:
                message = None

        if winners:
            mentions = ", ".join(f"<@{uid}>" for uid in winners)
            result_text = f"🎉 **Kazananlar:** {mentions}"
        else:
            mentions = ""
            result_text = "😢 Kimse katılmadığı için kazanan yok."

        reason = "erken bitirildi" if early else "süresi doldu"
        embed = discord.Embed(
            title="🎊 Çekiliş Sona Erdi!",
            description=f"**Ödül:** {data['prize']}\n**Durum:** {reason}\n\n{result_text}",
            color=discord.Color.red(),
        )
        embed.add_field(name="👥 Toplam Katılımcı", value=str(len(entries)), inline=True)
        embed.add_field(name="🏆 Kazanan Sayısı", value=str(winner_count), inline=True)
        embed.set_footer(text=f"Çekiliş ID: {message_id}")

        disabled_view = GiveawayJoinView(self, disabled=True)
        if message is not None:
            try:
                await message.edit(embed=embed, view=disabled_view)
            except discord.HTTPException:
                if isinstance(channel, discord.abc.Messageable):
                    await channel.send(embed=embed)
        elif isinstance(channel, discord.abc.Messageable):
            await channel.send(embed=embed)

        if isinstance(channel, discord.abc.Messageable) and winners:
            await channel.send(
                f"🎊 Tebrikler {mentions}! **{data['prize']}** ödülünü kazandınız!",
                allowed_mentions=discord.AllowedMentions(users=True),
            )
        return True

    @app_commands.command(name="cekilis", description="Yeni bir çekiliş başlatır.")
    @app_commands.describe(
        odul="Verilecek ödül",
        sure_dakika="Kaç dakika sürecek (1-10080)",
        kazanan="Kaç kişi kazanacak (1-20)",
    )
    async def giveaway_start(
        self,
        interaction: discord.Interaction,
        odul: app_commands.Range[str, 1, 200],
        sure_dakika: app_commands.Range[int, 1, 10080] = 60,
        kazanan: app_commands.Range[int, 1, 20] = 1,
    ):
        if interaction.guild_id is None or interaction.channel_id is None:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)

        await interaction.response.defer()
        ends_at = datetime.now(timezone.utc) + timedelta(minutes=sure_dakika)
        ends_ts = discord.utils.format_dt(ends_at, "R")

        embed = discord.Embed(
            title="🎉 ÇEKİLİŞ BAŞLADI!",
            description=(
                f"**Ödül:** {odul}\n"
                f"**Kazanan sayısı:** {kazanan}\n"
                f"**Bitiş:** {ends_ts}\n\n"
                "Katılmak (veya ayrılmak) için aşağıdaki **🎉 Katıl** butonuna bas!"
            ),
            color=discord.Color.green(),
        )
        embed.add_field(name="👥 Katılımcı", value="0", inline=True)
        embed.add_field(name="⏱️ Süre", value=format_duration(sure_dakika * 60), inline=True)
        embed.set_footer(text=f"Başlatan: {interaction.user.display_name}")

        message = await interaction.followup.send(embed=embed, view=self._persistent_view, wait=True)
        embed.set_footer(text=f"Başlatan: {interaction.user.display_name} • ID: {message.id}")
        try:
            await message.edit(embed=embed)
        except discord.HTTPException:
            pass

        await asyncio.to_thread(
            self._create_giveaway,
            message.id,
            interaction.guild_id,
            interaction.channel_id,
            interaction.user.id,
            odul,
            kazanan,
            ends_at,
        )

    @app_commands.command(name="cekilisbitir", description="Aktif bir çekilişi erken bitirir.")
    @app_commands.describe(mesaj_id="Bitirmek istediğin çekiliş mesajının ID'si")
    async def giveaway_end(self, interaction: discord.Interaction, mesaj_id: str):
        if interaction.guild_id is None:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)

        raw = mesaj_id.strip()
        if not raw.isdigit():
            return await interaction.response.send_message("Geçersiz mesaj ID.", ephemeral=True)
        mid = int(raw)

        giveaway = await asyncio.to_thread(self._get_active_giveaway, mid, interaction.guild_id)
        if not giveaway or giveaway["ended"]:
            return await interaction.response.send_message("Bu ID ile aktif bir çekiliş bulunamadı.", ephemeral=True)

        is_host = int(giveaway["host_id"]) == interaction.user.id
        can_manage = isinstance(interaction.user, discord.Member) and interaction.user.guild_permissions.manage_guild
        if not (is_host or can_manage):
            return await interaction.response.send_message(
                "Bu çekilişi yalnızca başlatan kişi veya Sunucuyu Yönet yetkisi olanlar bitirebilir.",
                ephemeral=True,
            )

        await interaction.response.defer(ephemeral=True)
        finished = await self.finish_giveaway(mid, early=True, guild_id=interaction.guild_id)
        if not finished:
            return await interaction.followup.send("Bu çekiliş zaten sona ermiş.", ephemeral=True)
        await interaction.followup.send("✅ Çekiliş erken bitirildi.", ephemeral=True)

    @app_commands.command(name="cekilisler", description="Aktif çekilişleri listeler.")
    async def giveaway_list(self, interaction: discord.Interaction):
        if interaction.guild_id is None:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)

        rows = await asyncio.to_thread(self._list_active, interaction.guild_id)
        if not rows:
            return await interaction.response.send_message("Şu an aktif çekiliş yok.", ephemeral=True)

        embed = discord.Embed(title="🎉 Aktif Çekilişler", color=discord.Color.blurple())
        for row in rows:
            ends_ts = discord.utils.format_dt(row["ends_at"], "R")
            embed.add_field(
                name=row["prize"][:256],
                value=(
                    f"Kanal: <#{row['channel_id']}> • Kazanan: **{row['winner_count']}** • "
                    f"Katılımcı: **{row['participants']}**\n"
                    f"Bitiş: {ends_ts} • ID: `{row['message_id']}`"
                ),
                inline=False,
            )
        await interaction.response.send_message(embed=embed, ephemeral=True)


async def setup(bot: commands.Bot):
    await bot.add_cog(Giveaway(bot))
