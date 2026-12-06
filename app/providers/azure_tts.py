"""Azure Text-to-Speech over REST with a streamed response: audio starts before synthesis finishes."""
from typing import AsyncIterator
from xml.sax.saxutils import escape

import httpx

from app.core.config import settings
from app.providers import languages
from app.providers.base import ProviderError
from app.providers.http import get_client


class AzureTTS:
    sample_rate = 16000

    async def synthesize(self, text: str, lang: str) -> AsyncIterator[bytes]:
        locale = languages.locale(lang)
        ssml = (
            f"<speak version='1.0' xml:lang='{locale}'>"
            f"<voice name='{languages.voice(lang)}'>{escape(text)}</voice></speak>"
        )
        url = f"https://{settings.AZURE_SPEECH_REGION}.tts.speech.microsoft.com/cognitiveservices/v1"
        headers = {
            "Ocp-Apim-Subscription-Key": settings.AZURE_SPEECH_KEY,
            "Content-Type": "application/ssml+xml",
            "X-Microsoft-OutputFormat": "raw-16khz-16bit-mono-pcm",
            "User-Agent": "voice-translator",
        }
        try:
            async with get_client().stream("POST", url, headers=headers, content=ssml.encode("utf-8")) as r:
                if r.status_code in (429, 500, 502, 503, 504):
                    raise ProviderError(f"TTS busy ({r.status_code})", retryable=True, code="busy")
                if r.status_code != 200:
                    body = (await r.aread())[:200]
                    raise ProviderError(f"TTS error {r.status_code}: {body!r}", code="tts_error")
                async for chunk in r.aiter_bytes(4096):
                    if chunk:
                        yield chunk
        except httpx.TransportError as exc:
            raise ProviderError(f"TTS network error: {exc}", retryable=True, code="network") from exc
