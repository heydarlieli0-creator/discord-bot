"""Environment configuration. Existing Discord/Aiven variable names stay compatible."""
from __future__ import annotations

import os
from dataclasses import dataclass


def _parse_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _parse_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError as exc:
        raise RuntimeError(f"{name} geçerli bir tam sayı olmalı (alınan: {raw!r}).") from exc


def _parse_optional_int(name: str) -> int | None:
    raw = os.getenv(name, "").strip()
    if not raw:
        return None
    if not raw.isdigit():
        raise RuntimeError(f"{name} geçerli bir Discord ID (sayı) olmalı (alınan: {raw!r}).")
    return int(raw)


DEFAULT_LEVEL_CHANNEL_ID = 1533423499505307698


@dataclass(frozen=True, slots=True)
class Settings:
    discord_token: str
    database_url: str
    gemini_api_key: str | None
    gemini_model: str
    port: int
    disable_web_server: bool
    level_channel_id: int | None
    db_min_conn: int
    db_max_conn: int
    db_sslmode: str
    sync_commands: bool = True
    sync_guild_id: int | None = None

    @classmethod
    def from_env(cls) -> "Settings":
        token = (os.getenv("Discord_Token") or os.getenv("DISCORD_TOKEN") or "").strip()
        db_url = os.getenv("DATABASE_URL", "").strip()
        gemini_key = "".join((os.getenv("GEMINI_API_KEY") or "").split()) or None
        gemini_model = (os.getenv("GEMINI_MODEL") or "gemini-3.5-flash-lite").strip() or "gemini-3.5-flash-lite"
        level_channel_id = _parse_optional_int("SEVIYE_KANAL_ID")
        if level_channel_id is None:
            level_channel_id = DEFAULT_LEVEL_CHANNEL_ID
        db_min = max(1, _parse_int("DB_MIN_CONN", 1))
        db_max = max(2, _parse_int("DB_MAX_CONN", 8))

        return cls(
            discord_token=token,
            database_url=db_url,
            gemini_api_key=gemini_key,
            gemini_model=gemini_model,
            port=_parse_int("PORT", 8080),
            disable_web_server=_parse_bool("DISABLE_WEB_SERVER", False),
            level_channel_id=level_channel_id,
            db_min_conn=db_min,
            db_max_conn=db_max,
            db_sslmode=(os.getenv("DB_SSLMODE") or "require").strip() or "require",
            sync_commands=_parse_bool("SYNC_COMMANDS", True),
            sync_guild_id=_parse_optional_int("SYNC_GUILD_ID"),
        )

    def validate(self) -> None:
        if not self.discord_token:
            raise RuntimeError("Discord_Token veya DISCORD_TOKEN tanımlı değil.")
        if not self.database_url:
            raise RuntimeError("DATABASE_URL tanımlı değil; Aiven PostgreSQL bağlantısı gerekli.")
        if not (1 <= self.port <= 65535):
            raise RuntimeError(f"PORT 1 ile 65535 arasında olmalı (alınan: {self.port}).")
        if self.db_min_conn > self.db_max_conn:
            raise RuntimeError(
                f"DB_MIN_CONN ({self.db_min_conn}) değerinden büyük DB_MAX_CONN ({self.db_max_conn}) olmalı."
            )
