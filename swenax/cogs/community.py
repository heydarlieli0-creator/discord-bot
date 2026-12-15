"""Community feature extension — implementation scheduled in the feature rebuild."""
from discord.ext import commands
class Community(commands.Cog):
    def __init__(self, bot: commands.Bot): self.bot = bot
async def setup(bot: commands.Bot): await bot.add_cog(Community(bot))
