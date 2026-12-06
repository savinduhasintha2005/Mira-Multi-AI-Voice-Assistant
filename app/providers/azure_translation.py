"""Azure Translator (REST v3). A SEPARATE Azure resource from Speech, with its own key."""
import httpx

from app.core.config import settings
from app.providers.base import ProviderError
from app.providers.http import get_client


class AzureTranslation:
    async def translate(self, text: str, src: str, tgt: str) -> str:
        if src == tgt:
            return text
        headers = {
            "Ocp-Apim-Subscription-Key": settings.AZURE_TRANSLATOR_KEY,
            "Ocp-Apim-Subscription-Region": settings.AZURE_TRANSLATOR_REGION,
            "Content-Type": "application/json",
        }
        url = f"{settings.AZURE_TRANSLATOR_ENDPOINT.rstrip('/')}/translate"
        params = {"api-version": "3.0", "from": src, "to": tgt}
        try:
            r = await get_client().post(url, params=params, headers=headers, json=[{"Text": text}])
        except httpx.TransportError as exc:
            raise ProviderError(f"Translator network error: {exc}", retryable=True, code="network") from exc

        if r.status_code in (429, 500, 502, 503, 504):
            raise ProviderError(f"Translator busy ({r.status_code})", retryable=True, code="busy")
        if r.status_code != 200:
            raise ProviderError(f"Translator error {r.status_code}: {r.text[:200]}", code="translator_error")
        try:
            return r.json()[0]["translations"][0]["text"]
        except (KeyError, IndexError, ValueError) as exc:
            raise ProviderError("Unexpected Translator response", code="bad_response") from exc
