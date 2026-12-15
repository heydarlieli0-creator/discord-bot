from bot.app import create_bot
from bot.config import settings

def main():
    create_bot().run(settings.discord_token, log_handler=None)

if __name__ == '__main__':
    main()
