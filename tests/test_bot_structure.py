from __future__ import annotations

import asyncio
import os
import unittest
from pathlib import Path
from unittest import mock

from swenax.bot import EXTENSIONS, SwenaxBot
from swenax.cogs.ai import format_gemini_error
from swenax.cogs.giveaway import format_duration
from swenax.cogs.progression import xp_for_level
from swenax.config import Settings
from swenax.database import SCHEMA_STATEMENTS

REPO_ROOT = Path(__file__).resolve().parent.parent


class ConfigTests(unittest.TestCase):
    def test_from_env_parses_defaults_and_legacy_token(self) -> None:
        env = {
            "Discord_Token": "test-token",
            "DATABASE_URL": "postgresql://postgres:postgres@localhost:5432/discordbot",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            settings = Settings.from_env()
            settings.validate()
            self.assertEqual(settings.discord_token, "test-token")
            self.assertEqual(settings.gemini_model, "gemini-3.5-flash-lite")
            self.assertEqual(settings.level_channel_id, 1533423499505307698)
            self.assertEqual(settings.port, 8080)
            self.assertTrue(settings.sync_commands)
            self.assertIsNone(settings.sync_guild_id)

    def test_invalid_port_rejected(self) -> None:
        env = {
            "DISCORD_TOKEN": "test-token",
            "DATABASE_URL": "postgresql://postgres:postgres@localhost:5432/discordbot",
            "PORT": "99999",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            settings = Settings.from_env()
            with self.assertRaises(RuntimeError):
                settings.validate()

    def test_invalid_db_pool_bounds_rejected(self) -> None:
        env = {
            "DISCORD_TOKEN": "test-token",
            "DATABASE_URL": "postgresql://postgres:postgres@localhost:5432/discordbot",
            "DB_MIN_CONN": "10",
            "DB_MAX_CONN": "5",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            settings = Settings.from_env()
            with self.assertRaises(RuntimeError):
                settings.validate()

    def test_invalid_level_channel_id_raises(self) -> None:
        env = {
            "DISCORD_TOKEN": "test-token",
            "DATABASE_URL": "postgresql://postgres:postgres@localhost:5432/discordbot",
            "SEVIYE_KANAL_ID": "not-an-id",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            with self.assertRaises(RuntimeError):
                Settings.from_env()


class HelperTests(unittest.TestCase):
    def test_xp_curve_is_positive_and_increasing(self) -> None:
        self.assertEqual(xp_for_level(1), 100)
        self.assertEqual(xp_for_level(2), 150)
        self.assertLess(xp_for_level(3), xp_for_level(4))

    def test_giveaway_duration_formatting(self) -> None:
        self.assertEqual(format_duration(0), "0 dakika")
        self.assertEqual(format_duration(3600), "1 saat")
        self.assertEqual(format_duration(90060), "1 gün 1 saat 1 dakika")

    def test_gemini_error_formatting(self) -> None:
        from google.genai import errors as genai_errors

        err_404 = genai_errors.APIError(404, {"error": {"code": 404, "message": "not found", "status": "NOT_FOUND"}})
        self.assertIn("404 NOT_FOUND", format_gemini_error(err_404, "gemini-2.5-flash"))
        err_403 = genai_errors.APIError(403, {"error": {"code": 403, "message": "denied", "status": "PERMISSION_DENIED"}})
        self.assertIn("403 PERMISSION_DENIED", format_gemini_error(err_403, "gemini-3.5-flash-lite"))
        err_429 = genai_errors.APIError(429, {"error": {"code": 429, "message": "quota", "status": "RESOURCE_EXHAUSTED"}})
        self.assertIn("429 RESOURCE_EXHAUSTED", format_gemini_error(err_429, "gemini-3.5-flash-lite"))


class ArchitectureAndCommandTests(unittest.TestCase):
    def test_no_monolithic_legacy_file(self) -> None:
        self.assertFalse((REPO_ROOT / "bot_app.py").exists())
        main_lines = (REPO_ROOT / "main.py").read_text(encoding="utf-8").splitlines()
        self.assertLess(len(main_lines), 500)

    def test_schema_includes_active_tables_and_indexes(self) -> None:
        joined = "\n".join(SCHEMA_STATEMENTS)
        for name in (
            "swenax_members",
            "swenax_members_rank_idx",
            "swenax_voice_totals",
            "swenax_voice_totals_rank_idx",
            "swenax_giveaways",
            "swenax_giveaways_active_idx",
            "swenax_giveaway_entries",
        ):
            self.assertIn(name, joined)

    def test_all_extensions_load_without_duplicate_or_removed_commands(self) -> None:
        env = {
            "DISCORD_TOKEN": "audit-placeholder-token",
            "DATABASE_URL": "postgresql://postgres:postgres@localhost:5432/discordbot",
            "DB_SSLMODE": "disable",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            settings = Settings.from_env()

        async def load_and_check() -> list[str]:
            bot = SwenaxBot(settings)
            try:
                for extension in EXTENSIONS:
                    await bot.load_extension(extension)
                return [cmd.name for cmd in bot.tree.get_commands()]
            finally:
                await bot.close()

        names = asyncio.run(load_and_check())
        self.assertEqual(len(names), len(set(names)), f"Duplicate command names: {names}")
        expected = {
            "help",
            "ping",
            "sunucu",
            "avatar",
            "seviye",
            "siralama",
            "ses",
            "sesıralama",
            "anket",
            "cekilis",
            "cekilisbitir",
            "cekilisler",
            "ask",
        }
        removed = {
            "bakiye",
            "gunluk",
            "gonder",
            "parasıralama",
            "yazitura",
            "tas_kagit_makas",
            "sayi_tahmin",
        }
        self.assertEqual(set(names), expected)
        self.assertFalse(removed & set(names))
        self.assertLessEqual(len(names), 100)


if __name__ == "__main__":
    unittest.main()
