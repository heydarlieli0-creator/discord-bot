import os
from dataclasses import dataclass

@dataclass(frozen=True)
class Settings:
    discord_token: str = os.getenv('DISCORD_TOKEN', os.getenv('TOKEN', ''))
    database_url: str = os.getenv('DATABASE_URL', '')
    log_level: str = os.getenv('LOG_LEVEL', 'INFO')
    xp_min: int = int(os.getenv('XP_MIN', '15'))
    xp_max: int = int(os.getenv('XP_MAX', '25'))
    xp_cooldown: int = int(os.getenv('XP_COOLDOWN', '60'))

settings = Settings()
