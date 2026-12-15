"""
Swenaxin Discord Bot — entry point.

The legacy application has been restored in bot_app.py without changing
Discord, Groq, or PostgreSQL environment-variable names. Keeping the
entry point small makes it possible to split features into cogs/modules
incrementally without changing the Render start command (python main.py).
"""

from bot_app import run


if __name__ == "__main__":
    run()
