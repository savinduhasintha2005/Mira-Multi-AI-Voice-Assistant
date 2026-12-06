import os

# Settings need these to import. Real values come from .env when you run the app.
os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://app:app@localhost:5432/voice")
os.environ.setdefault("REDIS_URL", "redis://localhost:6379/0")
os.environ.setdefault("JWT_SECRET", "test-secret")
os.environ.setdefault("PROVIDER", "fake")
