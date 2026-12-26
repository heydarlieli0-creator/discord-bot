"""Environment configuration. Existing Discord/Aiven variable names stay compatible."""
from __future__ import annotations
import os
from dataclasses import dataclass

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

    @classmethod
    def from_env(cls) -> "Settings":
        token = os.getenv("Discord_Token") or os.getenv("DISCORD_TOKEN") or ""
        db_url = os.getenv("DATABASE_URL", "").strip()
        level_channel = os.getenv("SEVIYE_KANAL_ID", "").strip()
        return cls(
            token,
            db_url,
            os.getenv("GEMINI_API_KEY") or None,
            os.getenv("GEMINI_MODEL", "gemini-2.5-flash"),
            int(os.getenv("PORT", "8080")),
            os.getenv("DISABLE_WEB_SERVER", "").lower() in {"1", "true", "yes", "on"},
            int(level_channel) if level_channel.isdigit() else None,
            max(1, int(os.getenv("DB_MIN_CONN", "1"))),
            max(2, int(os.getenv("DB_MAX_CONN", "8"))),
            os.getenv("DB_SSLMODE", "require"),
        )

    def validate(self) -> None:
        if not self.discord_token:
            raise RuntimeError("Discord_Token veya DISCORD_TOKEN tanımlı değil.")
        if not self.database_url:
            raise RuntimeError("DATABASE_URL tanımlı değil; Aiven PostgreSQL bağlantısı gerekli.")
