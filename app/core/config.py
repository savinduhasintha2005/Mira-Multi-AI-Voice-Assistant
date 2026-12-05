from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    APP_MODE: str = "all"               # api | realtime | all
    DATABASE_URL: str
    REDIS_URL: str
    JWT_SECRET: str
    JWT_ALGORITHM: str = "HS256"
    ACCESS_TOKEN_MINUTES: int = 15
    REFRESH_TOKEN_DAYS: int = 14

    MAX_SESSION_SECONDS: int = 1800     # hard cap per WebSocket session
    START_TIMEOUT_SECONDS: int = 10     # session.start must arrive within this
    IDLE_TIMEOUT_SECONDS: int = 30      # no audio for this long -> close
    VAD_AGGRESSIVENESS: int = 2         # 0 (lenient) .. 3 (strict)

settings = Settings()