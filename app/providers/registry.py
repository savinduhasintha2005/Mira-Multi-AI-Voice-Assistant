from dataclasses import dataclass
from functools import lru_cache

from app.core.config import settings
from app.providers.base import STTProvider, TranslationProvider, TTSProvider


@dataclass(frozen=True)
class Providers:
    stt: STTProvider
    translation: TranslationProvider
    tts: TTSProvider


def validate_provider_config() -> None:
    """Fail fast at startup with a clear message, not on the first user's first sentence."""
    if settings.PROVIDER == "fake":
        return
    if settings.PROVIDER != "azure":
        raise RuntimeError(f"Unknown PROVIDER '{settings.PROVIDER}' (use 'fake' or 'azure')")
    missing = [
        name
        for name in (
            "AZURE_SPEECH_KEY",
            "AZURE_SPEECH_REGION",
            "AZURE_TRANSLATOR_KEY",
            "AZURE_TRANSLATOR_REGION",
        )
        if not getattr(settings, name)
    ]
    if missing:
        raise RuntimeError(f"PROVIDER=azure but these .env values are empty: {', '.join(missing)}")


@lru_cache
def get_providers() -> Providers:
    if settings.PROVIDER == "azure":
        # Imported here so the Azure SDK is only needed when you actually use Azure.
        from app.providers.azure_stt import AzureSTT
        from app.providers.azure_translation import AzureTranslation
        from app.providers.azure_tts import AzureTTS

        return Providers(stt=AzureSTT(), translation=AzureTranslation(), tts=AzureTTS())

    from app.providers.fake import FakeSTT, FakeTranslation, FakeTTS

    return Providers(stt=FakeSTT(), translation=FakeTranslation(), tts=FakeTTS())
