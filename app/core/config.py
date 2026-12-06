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

    # --- Day 2: realtime ---
    MAX_SESSION_SECONDS: int = 1800
    START_TIMEOUT_SECONDS: int = 10
    IDLE_TIMEOUT_SECONDS: int = 30
    VAD_AGGRESSIVENESS: int = 2

    # --- Day 3: providers and pipeline ---
    PROVIDER: str = "fake"              # fake | azure   (fake needs no keys)
    AZURE_SPEECH_KEY: str = ""
    AZURE_SPEECH_REGION: str = ""       # e.g. southeastasia
    AZURE_TRANSLATOR_KEY: str = ""
    AZURE_TRANSLATOR_REGION: str = ""   # e.g. southeastasia (or "global")
    AZURE_TRANSLATOR_ENDPOINT: str = "https://api.cognitive.microsofttranslator.com"

    STT_SILENCE_FLUSH_MS: int = 600     # silence appended after each utterance to force a final result
    PROVIDER_TIMEOUT_SECONDS: float = 8.0
    PIPELINE_DRAIN_SECONDS: int = 15    # max wait for in-flight work when a session ends
    TTS_CHUNK_BYTES: int = 8192         # must be even (PCM16)


settings = Settings()
